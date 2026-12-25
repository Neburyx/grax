//! The first `RemoteBackend` -- a second [`crate::backend::Backend`] implementation identified by
//! `grax connect <url>`. Phase 6 Slice 5, sub-slice 5b, Story 6 landed the first real HTTP I/O:
//! [`Backend::execute_idle_statement`] sends exactly one non-redirected request to `POST /query`, with
//! the response bounded before it can grow unboundedly, decoded, and accepted only if it classifies as
//! an outcome matching the request's own mode (Story 6 accepted only a read-row outcome; sub-slice 5c
//! widened acceptance to `Write`/`Ddl`/`Committed` for a `Write`-mode request, Stories 8-10 -- a
//! post-dispatch transport loss before any complete response exists is instead a CLI-owned
//! `StatementFailure::OutcomeUnknown`, never a decoded response outcome, Story 12). The request is a
//! hand-rolled HTTP/1.1
//! exchange over a plain `std::net::TcpStream` -- no external HTTP client dependency -- since the
//! actual surface needed (`Connection: close`, `Content-Length`-framed request/response bodies, no
//! redirects/retries/cookies/compression) is small and both ends of the exchange are this project's
//! own code (this client, and `grax-server`'s own HTTP handlers). This also keeps Stories 8/9
//! (transport-level dispatch observation, in-flight abort) simple: they hook directly into this same
//! socket code rather than needing to bypass a third-party client's own built-in transport.
//! Cluster 6 (Stories 17-19) reused this same socket code for the three administration commands
//! (`:schema`/`:indexes`/`:index-job`, each one bounded `GET`); transaction control
//! (`:begin`/`:commit`/`:rollback`) and active-transaction statement execution return the typed,
//! non-panicking `BackendError::Unsupported` outcome without opening a request; a remote transaction
//! boundary is out of every sub-slice 5b story's scope entirely (5c+).
//! [`Backend::admit_statement`]'s client-side mutation classification (Story 5) rejected a
//! `Write`/`Ddl` statement (literal or synthesized index-DDL sugar) before it could ever reach this
//! HTTP path, so no earlier story could accidentally let a mutation leave this connection while its
//! own safety mechanisms (the mutation-outcome taxonomy, the compute-before-publish arbiter, the
//! post-terminal race absorption, and the three-way exit-status mechanism) were still test-only.
//! Sub-slice 5c, Story 7 generalized the driver itself (renamed `run_read` to `run_statement`) into a
//! class-aware statement dispatcher -- it already sent whichever request Story 5's `build_request`
//! classifies, `Read` or `Write`. **Story 17 lifted `admit_statement`'s gate**: it now admits every
//! statement unconditionally, so `execute_idle_statement` (the sole production caller, via
//! `dispatch_line`) genuinely dispatches a classified write or DDL statement in production, not only
//! in this file's own direct tests.

use grax::CancellationToken;
use grax_query::StatementClass;
use grax_wire::{WireIndexJob, WireIndexList, WireSchemaResponse};

use crate::backend::{Backend, BackendError, RenderedStatement};
use crate::embedded_backend::WorkerOutcome;
use crate::presentation::ResultText;
use crate::statement_control::{CancelAction, ControlRegistry, Generation};
use crate::{
    FormatSelection, PresentationOptions, RemoteMutationFailure, StatementDiagnostic,
    StatementFailure,
};

/// The largest response body the client reads, for `POST /query` and the administration `GET`s
/// alike: the default of `grax-server`'s `HttpConfig::max_response_bytes`, which bounds the whole
/// body, envelope included. A server configured above its default can send more; such a body is
/// refused from its declared length.
const MAX_RESPONSE_BYTES: u64 = 10 * 1024 * 1024;
/// How much of a refused write answer is still read: enough for the envelope's opening, up to the
/// body's kind.
const REFUSED_BODY_PREFIX_BYTES: usize = 256;
/// How long that reading may take in all.
const REFUSED_BODY_PREFIX_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);
const QUERY_HANDLE_BYTES: usize = 16;

#[cfg(test)]
thread_local! {
    static QUERY_HANDLE_ENTROPY_FOR_TEST:
        std::cell::RefCell<Option<Result<[u8; QUERY_HANDLE_BYTES], ()>>> =
        const { std::cell::RefCell::new(None) };
}

fn fill_query_handle_entropy(bytes: &mut [u8; QUERY_HANDLE_BYTES]) -> Result<(), ()> {
    #[cfg(test)]
    if let Some(result) = QUERY_HANDLE_ENTROPY_FOR_TEST.with(|slot| slot.borrow_mut().take()) {
        return result.map(|injected| *bytes = injected);
    }
    getrandom::getrandom(bytes).map_err(|_| ())
}

#[cfg(test)]
fn set_query_handle_entropy_for_test(result: Result<[u8; QUERY_HANDLE_BYTES], ()>) {
    QUERY_HANDLE_ENTROPY_FOR_TEST.with(|slot| *slot.borrow_mut() = Some(result));
}

/// Phase 6 Slice 5, sub-slice 5e, Story 1b: the worst-case bound on `run_statement`'s own connect
/// phase. Never a CLI flag, environment variable, or config surface. This bounds a peer that accepts
/// no data at the TCP layer at all (a filtered/blackholed destination with no ICMP response) -- any
/// successful real connect completes in low tens of milliseconds, so 10 seconds is generous enough to
/// tolerate a slow/loaded network path while still bounding the worst case to a small,
/// human-noticeable-but-not-agonizing wait, rather than the OS's own default (commonly 60-130+
/// seconds, platform-dependent).
const CONNECT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

#[cfg(test)]
thread_local! {
    static CONNECT_TIMEOUT_OVERRIDE_FOR_TEST: std::cell::Cell<Option<std::time::Duration>> =
        const { std::cell::Cell::new(None) };
}

/// Test-only hook (Phase 6 Slice 5, sub-slice 5e, Story 1b): lets a test prove
/// [`connect_with_bounded_timeout`] genuinely enforces *some* bound, rather than the OS default,
/// without waiting out the real 10-second production value. Compiled out entirely outside `cfg(test)`
/// -- a release build always uses [`CONNECT_TIMEOUT`] unconditionally.
#[cfg(test)]
fn set_connect_timeout_override_for_test(duration: Option<std::time::Duration>) {
    CONNECT_TIMEOUT_OVERRIDE_FOR_TEST.with(|cell| cell.set(duration));
}

/// The bound [`connect_with_bounded_timeout`] actually uses: the test override when one is armed on
/// this thread, else the fixed production [`CONNECT_TIMEOUT`].
fn connect_timeout_bound() -> std::time::Duration {
    #[cfg(test)]
    {
        if let Some(overridden) = CONNECT_TIMEOUT_OVERRIDE_FOR_TEST.with(std::cell::Cell::get) {
            return overridden;
        }
    }
    CONNECT_TIMEOUT
}

/// Resolve `host` and attempt a connect against each resolved candidate in turn, returning the first
/// success or the last candidate's own error -- the same multi-candidate iteration
/// `TcpStream::connect` already performs internally, but with the WHOLE phase bounded by
/// [`connect_timeout_bound`] instead of relying on the OS's own (much longer, platform-dependent)
/// default.
///
/// **The bound is a total budget for the whole phase, not a per-attempt one** (sub-slice 5e holistic
/// review). It previously applied `connect_timeout_bound()` to each candidate independently, so a
/// host resolving to N addresses -- all blackholed -- could block for N x 10s while a Ctrl-C had
/// already claimed the generation and the shell was synchronously joining that worker, blowing AC2's
/// bounded-prompt-recovery claim wide open. Resolution and every candidate attempt now share one
/// deadline: the phase returns within `connect_timeout_bound()` regardless of how many addresses
/// `host` resolves to.
///
/// **Resolution is bounded too, and it needed to be.** `to_socket_addrs()` has no timeout, so it runs
/// on a helper thread whose result is awaited with `recv_timeout`. The previous version left it
/// unbounded, justified by "every real and every currently tested target is an IP-literal `host:port`
/// string" -- but nothing ENFORCED that: `authority()` only checks the `http://` prefix, so
/// `grax connect http://example.com:7687` was accepted and reached a live, unbounded resolver.
/// (`localhost` is likewise a hostname, so rejecting non-literals instead was not an option.)
///
/// **Accepted residual:** on a resolution timeout the helper thread is abandoned rather than killed --
/// std offers no way to cancel a blocked `getaddrinfo`. It holds no lock and no shell state, touches
/// nothing the shell owns, and exits on its own when the OS resolver gives up, so it cannot block
/// prompt recovery, shutdown, or a target switch; the process simply may briefly outlive one such
/// thread per timed-out attempt.
fn connect_with_bounded_timeout(host: &str) -> std::io::Result<std::net::TcpStream> {
    connect_with_bounded_timeout_via(host, std::net::TcpStream::connect_timeout)
}

/// [`connect_with_bounded_timeout`] with the per-candidate connect call injected, so a test can stand in
/// a target that never answers on any host. Production always passes `TcpStream::connect_timeout`.
fn connect_with_bounded_timeout_via(
    host: &str,
    attempt: impl FnMut(
        &std::net::SocketAddr,
        std::time::Duration,
    ) -> std::io::Result<std::net::TcpStream>,
) -> std::io::Result<std::net::TcpStream> {
    let bound = connect_timeout_bound();
    let deadline = std::time::Instant::now() + bound;
    // Resolution spends from the same budget as the attempts, so the phase as a whole is bounded.
    let addrs = resolve_within(host, deadline)?;
    connect_candidates_within(host, &addrs, bound, deadline, attempt)
}

/// The most resolver threads that may be alive at once (see [`resolve_within`]).
///
/// A blocked `getaddrinfo` cannot be cancelled, so a timed-out resolution leaves its helper thread
/// running. Without a cap that is unbounded orphan work: one leaked thread per timed-out attempt, which
/// AC3's "repeated cancel/recover cycles do not leak workers" forbids, and which can eventually make
/// even an ordinary `thread::spawn` fail. Four is arbitrary but generous -- the shell runs one statement
/// at a time, so reaching even two means resolutions are already wedging.
const MAX_LIVE_RESOLVERS: usize = 4;

/// How many resolver threads are alive right now. Only ever touched by [`resolve_within`] and its own
/// decrement guard.
static LIVE_RESOLVERS: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

/// The candidate addresses `host` denotes if it is already an IP-literal `host:port` string, or `None`
/// if resolving it needs a real resolver.
///
/// This is the fast path and it matters for more than speed (sub-slice 5e holistic-review round 2): an
/// IP literal is a pure syntactic parse with no network I/O, so it needs no timeout, no helper thread,
/// and can leak nothing. Every target this project actually exercises is an IP literal, so the
/// thread-spawning path below is reached only by a genuine hostname.
fn resolve_socket_addr_literal(host: &str) -> Option<Vec<std::net::SocketAddr>> {
    host.parse::<std::net::SocketAddr>()
        .ok()
        .map(|addr| vec![addr])
}

/// Resolve `host` to its candidate addresses without ever blocking past `deadline`.
///
/// An IP literal is parsed directly. Anything else needs `to_socket_addrs`, which is synchronous and
/// uncancellable, so it runs on a helper thread and the caller waits on a channel. A timeout is reported
/// as `ErrorKind::TimedOut` so it is indistinguishable -- to every caller -- from a connect attempt that
/// ran out of budget.
///
/// The deadline is passed in rather than a duration so that thread creation itself is inside the budget
/// (round-2 review finding: taking a `budget` and starting `recv_timeout(budget)` only after `spawn`
/// returned meant a slow spawn could push the phase past its advertised bound).
fn resolve_within(
    host: &str,
    deadline: std::time::Instant,
) -> std::io::Result<Vec<std::net::SocketAddr>> {
    use std::net::ToSocketAddrs as _;
    use std::sync::atomic::Ordering;

    if let Some(literal) = resolve_socket_addr_literal(host) {
        return Ok(literal);
    }

    // Claim a resolver slot, or refuse. Refusing is the correct outcome, not a fallback: reaching the
    // cap means earlier resolutions are still wedged, so a fresh one would very likely wedge too.
    if LIVE_RESOLVERS
        .try_update(Ordering::AcqRel, Ordering::Acquire, |live| {
            (live < MAX_LIVE_RESOLVERS).then_some(live + 1)
        })
        .is_err()
    {
        return Err(std::io::Error::new(
            std::io::ErrorKind::TimedOut,
            format!(
                "refusing to resolve {host}: {MAX_LIVE_RESOLVERS} earlier name resolutions are still \
                 outstanding, so this one is very likely to hang too"
            ),
        ));
    }

    let owned = host.to_string();
    let (tx, rx) = std::sync::mpsc::channel();
    let spawned = std::thread::Builder::new()
        // Named for the benefit of anyone reading a thread dump while diagnosing a hung resolver.
        .name("grax-resolve".to_string())
        .spawn(move || {
            /// Decrements the live count however the thread ends, including on a panic inside
            /// `to_socket_addrs` -- otherwise one panicking resolver would permanently consume a slot.
            struct ReleaseSlot;
            impl Drop for ReleaseSlot {
                fn drop(&mut self) {
                    LIVE_RESOLVERS.fetch_sub(1, Ordering::AcqRel);
                }
            }
            let _release = ReleaseSlot;
            // A send failure means the caller already gave up on us; there is nothing to do about it
            // and nothing to report to, so it is deliberately ignored.
            let _ = tx.send(
                owned
                    .to_socket_addrs()
                    .map(|addrs| addrs.collect::<Vec<_>>()),
            );
        });
    if let Err(error) = spawned {
        // The slot was claimed but no thread will ever release it.
        LIVE_RESOLVERS.fetch_sub(1, Ordering::AcqRel);
        return Err(std::io::Error::new(
            error.kind(),
            format!("could not start a name resolver for {host}: {error}"),
        ));
    }

    match rx.recv_timeout(deadline.saturating_duration_since(std::time::Instant::now())) {
        Ok(resolved) => resolved,
        Err(std::sync::mpsc::RecvTimeoutError::Timeout) => Err(std::io::Error::new(
            std::io::ErrorKind::TimedOut,
            format!("resolving {host} exceeded the connect budget"),
        )),
        // The helper thread panicked (or otherwise dropped its sender) without sending. Report it as a
        // resolution failure rather than unwrapping: a panic here must not take the shell down.
        Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => Err(std::io::Error::other(
            format!("resolving {host} failed unexpectedly"),
        )),
    }
}

/// Try each candidate in turn against a shared `deadline`, giving each attempt whatever remains of the
/// budget rather than a fresh copy of it.
///
/// Split out from [`connect_with_bounded_timeout`] purely for testability (sub-slice 5e holistic
/// review): the shared-budget property is about behaviour across N candidates, and a test cannot choose
/// how many addresses a host resolves to. The landed test that was supposed to cover the bound used
/// `127.0.0.1:1`, which resolves to exactly one address, so it could not have detected the
/// per-candidate multiplication this exists to prevent. With the candidate list injected, N is the
/// test's to choose.
fn connect_candidates_within(
    host: &str,
    addrs: &[std::net::SocketAddr],
    bound: std::time::Duration,
    deadline: std::time::Instant,
    mut attempt: impl FnMut(
        &std::net::SocketAddr,
        std::time::Duration,
    ) -> std::io::Result<std::net::TcpStream>,
) -> std::io::Result<std::net::TcpStream> {
    let mut last_error: Option<std::io::Error> = None;
    for addr in addrs {
        let remaining = deadline.saturating_duration_since(std::time::Instant::now());
        if remaining.is_zero() {
            // Also the guard that keeps us from ever handing a zero `Duration` to
            // `TcpStream::connect_timeout`, which explicitly rejects one.
            return Err(last_error.unwrap_or_else(|| {
                std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    format!("connecting to {host} exceeded the {bound:?} connect budget"),
                )
            }));
        }
        match attempt(addr, remaining) {
            Ok(stream) => return Ok(stream),
            Err(error) => last_error = Some(error),
        }
    }
    Err(last_error.unwrap_or_else(|| {
        std::io::Error::new(
            std::io::ErrorKind::AddrNotAvailable,
            format!("{host} resolved to no addresses"),
        )
    }))
}

/// How long one administration `GET` may take after it has connected.
const ADMIN_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

#[cfg(test)]
thread_local! {
    static ADMIN_TIMEOUT_OVERRIDE_FOR_TEST: std::cell::Cell<Option<std::time::Duration>> =
        const { std::cell::Cell::new(None) };
}

/// [`ADMIN_TIMEOUT`], or the override a test armed on this thread.
fn admin_timeout_bound() -> std::time::Duration {
    #[cfg(test)]
    if let Some(overridden) = ADMIN_TIMEOUT_OVERRIDE_FOR_TEST.with(std::cell::Cell::get) {
        return overridden;
    }
    ADMIN_TIMEOUT
}

pub(crate) struct RemoteBackend {
    url: String,
    /// The shell's cancel registry, so that Ctrl-C reaches an administration request.
    control: std::sync::OnceLock<ControlRegistry>,
}

impl RemoteBackend {
    /// Validate `url` synchronously (Phase 6 Slice 5, sub-slice 5d, Story 3) by reusing `authority`'s
    /// own scheme check -- the exact same rule its two existing lazy call sites
    /// (`run_statement`/`run_get`) already apply immediately before dialing -- before ever
    /// constructing a `RemoteBackend` a caller could admit into the shell. Performs no I/O: `authority`
    /// is a pure string check, so a rejected candidate never opens a socket, spawns a scheduler, or
    /// otherwise creates remote request state.
    pub(crate) fn new(url: String) -> Result<Self, String> {
        authority(&url)?;
        Ok(Self {
            url,
            control: std::sync::OnceLock::new(),
        })
    }

    /// One administration `GET`, registered in the cancel registry like a statement while it is in
    /// flight. All of them only read, so a failed one has changed nothing.
    fn admin_get(&self, path: &str) -> Result<(u16, Vec<u8>), BackendError> {
        let owner = std::sync::Arc::new(RemoteRequestOwner::new(RequestAttempt::new()));
        let Some(control) = self.control.get() else {
            return run_get(&self.url, path, &owner);
        };
        let interrupted = || {
            BackendError::Remote(format!(
                "interrupted before {} answered; nothing was changed",
                self.url
            ))
        };
        let (generation, _) = control.publish_pending();
        let action = std::sync::Arc::clone(&owner) as std::sync::Arc<dyn CancelAction>;
        let Ok(displaced) = control.begin_running_with_replacement(generation, action) else {
            control.clear(generation);
            return Err(interrupted());
        };
        drop(displaced);
        let response = run_get(&self.url, path, &owner);
        let cancelled = !control.publish_terminal(generation);
        control.clear(generation);
        match response {
            Err(_) if cancelled => Err(interrupted()),
            response => response,
        }
    }

    /// One `BackendError::Unsupported` value naming both the operation and this connection's own
    /// target, so a user running multiple `grax connect` sessions (or reading a saved log) can tell
    /// which connection reported it.
    fn unsupported(&self, what: &str) -> BackendError {
        BackendError::Unsupported(format!(
            "remote operation {what:?} has no request path for {}",
            self.url
        ))
    }
}

/// The `host:port` authority to connect to for `url` (`grax connect <url>`'s own base), stripping
/// the `http://` scheme and any trailing slash -- `std::net::TcpStream::connect` accepts a bare
/// `"host:port"` string directly via its `ToSocketAddrs` impl, so nothing further needs parsing.
/// This endpoint uses plain HTTP. An `https://` URL, or one with no recognized scheme, returns a
/// typed error before dialing rather than silently downgrading to plaintext or panicking.
/// Returns a plain reason string, not a caller-specific error type, so both `run_statement`'s own
/// `StatementFailure::Remote` and Cluster 6's `run_get`'s own `BackendError::Remote` can map it into
/// their own error type at their own call site -- this one URL-prefix check stays a single source of
/// truth instead of being duplicated for the administration GET path.
fn authority(url: &str) -> Result<&str, String> {
    url.strip_prefix("http://")
        .map(|rest| rest.trim_end_matches('/'))
        .ok_or_else(|| {
            format!("connect URL {url:?} must start with \"http://\"; no TLS dialing path exists")
        })
}

/// Write one `POST /query HTTP/1.1` request with a `Content-Length`-framed JSON body and
/// `Connection: close` (so the server-observed end of the response is unambiguous without needing
/// chunked-transfer-encoding support on either side).
fn write_request(stream: &mut std::net::TcpStream, host: &str, body: &str) -> std::io::Result<()> {
    use std::io::Write as _;

    write!(
        stream,
        "POST /query HTTP/1.1\r\nHost: {host}\r\nContent-Type: application/json\r\n\
         Content-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    )?;
    stream.write_all(body.as_bytes())?;
    stream.flush()
}

/// Write one bodyless `GET <path> HTTP/1.1` request (Phase 6 Slice 5, sub-slice 5b, Cluster 6 --
/// `:schema`/`:indexes`/`:index-job`). A separate function from `write_request`, not a generalized
/// one: a POST-with-body and a GET-without-one differ enough in shape (no `Content-Type`/
/// `Content-Length`/body write at all) that threading an `Option<&str>` body parameter through
/// `write_request`'s own existing, already-tested call site would buy nothing.
fn write_get_request(
    stream: &mut std::net::TcpStream,
    host: &str,
    path: &str,
) -> std::io::Result<()> {
    use std::io::Write as _;

    write!(
        stream,
        "GET {path} HTTP/1.1\r\nHost: {host}\r\nConnection: close\r\n\r\n"
    )?;
    stream.flush()
}

/// A `read_response` failure, distinguishing an interrupted receipt from a complete receipt that
/// produced invalid content (Phase 6 Slice 5, sub-slice 5c, Story 3, AC9's own prerequisite). This
/// matters once a mutation-dispatch story (Story 12) exists: `Transport` after dispatch is exactly
/// the "the request may have reached the server, but we can't know its outcome" case `OutcomeUnknown`
/// exists for; `Protocol` never is, regardless of dispatch state, because it means a complete
/// response DID arrive and simply wasn't valid.
///
/// The distinction is drawn per line/read, not per parsing stage, via [`read_complete_line`] for
/// `read_line`-based reads and directly for `read_exact` -- see that function's own doc comment for
/// the precise rule (round-1 review correction: a naive "any `Err` is `Transport`, any `Ok` is
/// `Protocol`-eligible" rule is wrong on two counts, both fixed here: `read_line`'s own non-UTF-8
/// `Err(InvalidData)` is a content defect on FULLY received bytes, not an interruption, so it must
/// be `Protocol`; and `Ok(0)`/a missing trailing newline from `read_line` is EOF-shaped, not a real
/// zero-length or malformed line, so it must be `Transport`, never silently mistaken for the
/// legitimate empty header-terminator line).
#[derive(Debug)]
enum ReceiptError {
    /// An interrupted receipt: a real socket-level I/O failure, or `read_line`/`read_exact` returning
    /// less than what a complete response requires (EOF before a line's own terminating newline, EOF
    /// with zero bytes where more was expected, or `read_exact`'s own `UnexpectedEof`).
    Transport(std::io::Error),
    /// A complete read whose content does not parse as valid HTTP/1.1 response framing (including a
    /// line whose bytes are not valid UTF-8, since those bytes WERE fully received).
    Protocol(String),
    /// A validly-parsed declared body size exceeding the cap. `prefix` holds at most
    /// [`REFUSED_BODY_PREFIX_BYTES`] of the body of a 2xx response whose opening was asked for,
    /// fewer if the connection ended or the time ran out first; otherwise it is empty.
    TooLarge {
        declared: u64,
        cap: u64,
        prefix: Vec<u8>,
    },
}

impl std::fmt::Display for ReceiptError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ReceiptError::Transport(error) => write!(f, "{error}"),
            ReceiptError::Protocol(message) => write!(f, "{message}"),
            ReceiptError::TooLarge { declared, cap, .. } => write!(
                f,
                "response declares {declared} bytes, exceeding the {cap} byte cap"
            ),
        }
    }
}

/// Read one line, returning it only if it is a genuinely COMPLETE line (its own trailing `\n` was
/// actually received) -- otherwise classifying why not. Deliberately built on the byte-oriented
/// `BufRead::read_until`, NOT `BufRead::read_line`: round-2 review found that `read_line` conflates
/// two independent questions -- "did the line terminate" and "is it valid UTF-8" -- into one `Err`,
/// so a line that is BOTH truncated by EOF AND contains invalid UTF-8 bytes would report
/// `Err(InvalidData)`, indistinguishable from a genuinely complete-but-invalid-UTF-8 line. Splitting
/// completeness (a byte-level, termination-only question) from content validity (checked only once
/// completeness is already established) removes the ambiguity entirely:
///
/// 1. `read_until(b'\n', ..)` reads raw bytes with no UTF-8 involvement at all. A real `Err` here is
///    always a genuine socket-level failure -- `Transport`.
/// 2. `Ok(0)` (true EOF, nothing read) or `Ok(n)` where the last byte read isn't `\n` (EOF arrived
///    mid-line, after some bytes but before its terminator) -- `Transport`: the connection ended
///    before this piece of the response was fully sent, regardless of what those partial bytes
///    contain. (Round-1 finding: the previous `read_line`-based version treated `Ok(0)` identically
///    to a real blank header-terminator line, so a response truncated between header lines, or
///    before the never-sent blank terminator, was silently accepted as complete -- this could even
///    manufacture a fabricated empty-body success for a `Content-Length: 0` response that never
///    finished. Round-2 finding: that same version also treated an EOF-truncated line CONTAINING
///    invalid UTF-8 as `Protocol`, when it's equally EOF-shaped and must be `Transport` too.)
/// 3. Only once the bytes are confirmed complete (ends in `\n`) is UTF-8 validity even checked --
///    `String::from_utf8` failing at this point means the bytes WERE fully received and simply
///    aren't valid text, a content defect, not an interruption -- `Protocol`.
fn read_complete_line(reader: &mut impl std::io::BufRead) -> Result<String, ReceiptError> {
    let mut raw = Vec::new();
    let n = reader
        .read_until(b'\n', &mut raw)
        .map_err(ReceiptError::Transport)?;
    if n == 0 || raw.last() != Some(&b'\n') {
        return Err(ReceiptError::Transport(std::io::Error::new(
            std::io::ErrorKind::UnexpectedEof,
            "connection closed before the response was complete",
        )));
    }
    String::from_utf8(raw).map_err(|error| {
        ReceiptError::Protocol(format!("response line is not valid UTF-8: {error}"))
    })
}

/// Up to [`REFUSED_BODY_PREFIX_BYTES`] of a body, within [`REFUSED_BODY_PREFIX_TIMEOUT`]. A failed
/// or late read leaves it short, which proves nothing about the answer.
fn read_opening(
    reader: &mut std::io::BufReader<&mut std::net::TcpStream>,
    content_length: u64,
) -> Vec<u8> {
    use std::io::BufRead as _;

    let wanted = usize::try_from(content_length).map_or(REFUSED_BODY_PREFIX_BYTES, |length| {
        length.min(REFUSED_BODY_PREFIX_BYTES)
    });
    let deadline = std::time::Instant::now() + REFUSED_BODY_PREFIX_TIMEOUT;
    let mut opening = Vec::with_capacity(wanted);
    while opening.len() < wanted {
        let left = deadline.saturating_duration_since(std::time::Instant::now());
        // A zero timeout is refused, which also ends the reading at the deadline.
        if reader.get_ref().set_read_timeout(Some(left)).is_err() {
            break;
        }
        let taken = match reader.fill_buf() {
            Ok(bytes) if !bytes.is_empty() => {
                let taken = bytes.len().min(wanted - opening.len());
                opening.extend_from_slice(&bytes[..taken]);
                taken
            }
            _ => break,
        };
        reader.consume(taken);
    }
    opening
}

/// Read one HTTP/1.1 response's status code and `Content-Length`-framed body, rejecting a response
/// whose declared length exceeds `cap` without reading its body --
/// bounding the response "before growth", not after an unbounded read. A response with no (or an unparseable)
/// `Content-Length` header is rejected outright rather than read until the peer closes the
/// connection, which would be an unbounded read for a misbehaving or malicious server despite
/// `Connection: close` being requested.
fn read_response(
    stream: &mut std::net::TcpStream,
    cap: u64,
) -> Result<(u16, Vec<u8>), ReceiptError> {
    read_response_keeping_opening(stream, cap, false)
}

/// [`read_response`], which with `keep_opening` also reads the start of the body of a 2xx response
/// refused for its size.
fn read_response_keeping_opening(
    stream: &mut std::net::TcpStream,
    cap: u64,
    keep_opening: bool,
) -> Result<(u16, Vec<u8>), ReceiptError> {
    use std::io::Read as _;

    let mut reader = std::io::BufReader::new(stream);
    let status_line = read_complete_line(&mut reader)?;
    let status: u16 = status_line
        .split_whitespace()
        .nth(1)
        .and_then(|code| code.parse().ok())
        .ok_or_else(|| ReceiptError::Protocol(format!("malformed status line: {status_line:?}")))?;

    let mut content_length: Option<u64> = None;
    loop {
        let line = read_complete_line(&mut reader)?;
        let trimmed = line.trim_end_matches(['\r', '\n']);
        if trimmed.is_empty() {
            break;
        }
        if let Some((name, value)) = trimmed.split_once(':') {
            if name.eq_ignore_ascii_case("content-length") {
                content_length = value.trim().parse().ok();
            }
        }
    }
    let content_length = content_length.ok_or_else(|| {
        ReceiptError::Protocol("response has no Content-Length header".to_string())
    })?;
    if content_length > cap {
        let prefix = if keep_opening && (200..300).contains(&status) {
            read_opening(&mut reader, content_length)
        } else {
            Vec::new()
        };
        return Err(ReceiptError::TooLarge {
            declared: content_length,
            cap,
            prefix,
        });
    }

    // Phase 6 Slice 5, sub-slice 5e, Story 3 (round-3 review finding): the body read is split into
    // "the first byte" and "the rest" unconditionally (not only under `cfg(test)`) so the two calls
    // are provably, structurally equivalent to one `read_exact(&mut body)` in every build: same total
    // bytes requested, same `BufReader`, same error type surfaced on any I/O failure at any point (an
    // empty body -- `split_first_mut` returning `None` -- skips both calls entirely, exactly as a
    // single `read_exact` over an empty slice would trivially succeed with no I/O). This split exists
    // solely so the test-only hook below can fire at a point that proves GENUINE forward progress into
    // the body -- a real byte already read from the socket -- rather than merely "about to attempt"
    // it, which a round-3 review finding correctly identified as unproven by firing before any
    // `read_exact` call at all.
    let mut body = vec![0u8; content_length as usize];
    if let Some((first_byte, rest)) = body.split_first_mut() {
        reader
            .read_exact(std::slice::from_mut(first_byte))
            .map_err(ReceiptError::Transport)?;
        #[cfg(test)]
        fire_after_first_body_byte_hook_for_test();
        #[cfg(test)]
        fire_after_first_body_byte_hook_for_test_cross_thread();
        reader.read_exact(rest).map_err(ReceiptError::Transport)?;
    }
    Ok((status, body))
}

/// Test-only guard returned by every `set_*_hook_for_test` function below (Phase 6 Slice 5, sub-slice
/// 5e, Story 4b, round-2 review finding): clears its own hook slot on drop, so a test that panics or
/// returns before its own hook ever fires cannot leave it armed to be consumed by an unrelated later
/// test sharing the same process (`cargo test`'s own single-process `--test-threads=1` run, this
/// crate's own established gate command). A caller must bind the returned guard to a named variable
/// (`let _guard = set_..._hook_for_test(...)`) so it stays alive for the whole test -- binding to `_`
/// would drop it immediately and clear the hook before it ever fires.
#[cfg(test)]
#[must_use = "binding to `_` drops this guard immediately and clears the hook before it can fire"]
struct TestHookGuard(&'static std::sync::Mutex<Option<Box<dyn FnOnce() + Send>>>);

#[cfg(test)]
impl Drop for TestHookGuard {
    fn drop(&mut self) {
        self.0.lock().unwrap().take();
    }
}

#[cfg(test)]
thread_local! {
    static AFTER_FIRST_BODY_BYTE_HOOK_FOR_TEST: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
}

/// Test-only rendezvous hook (Phase 6 Slice 5, sub-slice 5e, Story 3, round-3 review finding). Fires
/// exactly once, synchronously, immediately after [`read_response`] has already read the FIRST real
/// byte of the response body from the socket (a genuine, syscall-confirmed positive body-read, not
/// merely "about to attempt one") and before it reads any of the remaining, possibly-never-sent bytes.
/// Gives a test a deterministic way to prove a client-initiated abort genuinely lands during body
/// decode -- after real forward progress into the body, not merely after headers -- rather than
/// inferring it from elapsed wall-clock time or from a hook that fires before any body I/O at all
/// (both rejected by successive review rounds: a fixed `sleep` cannot rule out an abort landing during
/// header parsing, which produces the identical `Transport` error this hook's own caller test is
/// trying to distinguish from; a pre-`read_exact` hook cannot rule out the abort completing before the
/// body read ever starts). Compiled out entirely outside `cfg(test)` -- never a production rendezvous
/// point. Same-thread only (armed and fired from the same call, e.g. `run_statement` invoked directly
/// on the test's own thread) -- see [`set_after_first_body_byte_hook_for_test_cross_thread`] for the
/// cross-thread sibling Story 4b needs.
#[cfg(test)]
fn set_after_first_body_byte_hook_for_test(hook: impl FnOnce() + 'static) {
    AFTER_FIRST_BODY_BYTE_HOOK_FOR_TEST.with(|cell| *cell.borrow_mut() = Some(Box::new(hook)));
}

#[cfg(test)]
fn fire_after_first_body_byte_hook_for_test() {
    let hook = AFTER_FIRST_BODY_BYTE_HOOK_FOR_TEST.with(|cell| cell.borrow_mut().take());
    if let Some(hook) = hook {
        hook();
    }
}

/// Phase 6 Slice 5, sub-slice 5e, Story 4b: this hook and the two below are armed on a test's own main
/// thread but fire on the real `execute_idle_statement` worker thread `RemoteBackend` spawns -- a
/// `thread_local!` would be invisible across that boundary, so these are genuine cross-thread global
/// statics instead, still `#[cfg(test)]`-gated and never a production rendezvous point.
#[cfg(test)]
static AFTER_FIRST_BODY_BYTE_HOOK_FOR_TEST_CROSS_THREAD: std::sync::Mutex<
    Option<Box<dyn FnOnce() + Send>>,
> = std::sync::Mutex::new(None);

/// Cross-thread sibling of [`set_after_first_body_byte_hook_for_test`], fired at the identical call
/// site immediately after the same genuine, syscall-confirmed first-body-byte read. Story 4b's own
/// cancellation tests need this fired from a worker `execute_idle_statement` spawns onto its own OS
/// thread, which a `thread_local!` cannot reach (round-2 review finding: a hook firing merely "before
/// `read_response` is called" cannot rule out cancellation racing ahead of the worker's own blocking
/// read call, reintroducing the exact ambiguity Story 3's own round-3 finding already ruled out for the
/// same-thread case above -- this fixes that by reusing the SAME genuine-forward-progress point, not a
/// weaker one).
#[cfg(test)]
fn set_after_first_body_byte_hook_for_test_cross_thread(
    hook: impl FnOnce() + Send + 'static,
) -> TestHookGuard {
    *AFTER_FIRST_BODY_BYTE_HOOK_FOR_TEST_CROSS_THREAD
        .lock()
        .unwrap() = Some(Box::new(hook));
    TestHookGuard(&AFTER_FIRST_BODY_BYTE_HOOK_FOR_TEST_CROSS_THREAD)
}

#[cfg(test)]
fn fire_after_first_body_byte_hook_for_test_cross_thread() {
    let hook = AFTER_FIRST_BODY_BYTE_HOOK_FOR_TEST_CROSS_THREAD
        .lock()
        .unwrap()
        .take();
    if let Some(hook) = hook {
        hook();
    }
}

/// Test-only rendezvous hook (Phase 6 Slice 5, sub-slice 5e, Story 5). Fires exactly once,
/// synchronously, immediately after [`RemoteRequestOwner::attach`] succeeds and strictly before
/// [`RequestAttempt::mark_dispatched`] is called -- the narrow window a genuine pre-dispatch
/// abandonment must land in. Fires for EVERY `run_statement_with_owner` invocation.
#[cfg(test)]
static BEFORE_MARK_DISPATCHED_HOOK_FOR_TEST: std::sync::Mutex<Option<Box<dyn FnOnce() + Send>>> =
    std::sync::Mutex::new(None);

#[cfg(test)]
fn set_before_mark_dispatched_hook_for_test(hook: impl FnOnce() + Send + 'static) -> TestHookGuard {
    *BEFORE_MARK_DISPATCHED_HOOK_FOR_TEST.lock().unwrap() = Some(Box::new(hook));
    TestHookGuard(&BEFORE_MARK_DISPATCHED_HOOK_FOR_TEST)
}

#[cfg(test)]
fn fire_before_mark_dispatched_hook_for_test() {
    let hook = BEFORE_MARK_DISPATCHED_HOOK_FOR_TEST.lock().unwrap().take();
    if let Some(hook) = hook {
        hook();
    }
}

/// Test-only rendezvous hook. Fires exactly once, synchronously, immediately before
/// [`run_statement_with_owner`] calls [`read_response`] -- i.e. immediately after the full request has
/// been written to the socket, right at the point the worker is about to enter its (possibly
/// indefinitely) blocking read of the response. Fires for EVERY `run_statement_with_owner` invocation,
/// including a private, unregistered owner (e.g. a mutation dispatched through the plain
/// `run_statement` wrapper) -- a test that wants to gate a mutation's own worker "mid-flight, after the
/// request is sent, before any response byte is consumed" uses this same hook. Not a proof of a
/// genuinely BLOCKED read by itself (see [`set_after_first_body_byte_hook_for_test_cross_thread`] for
/// that stronger claim) -- only that dispatch has completed and the response has not yet been touched.
#[cfg(test)]
static BEFORE_READ_RESPONSE_HOOK_FOR_TEST: std::sync::Mutex<Option<Box<dyn FnOnce() + Send>>> =
    std::sync::Mutex::new(None);

#[cfg(test)]
fn set_before_read_response_hook_for_test(hook: impl FnOnce() + Send + 'static) -> TestHookGuard {
    *BEFORE_READ_RESPONSE_HOOK_FOR_TEST.lock().unwrap() = Some(Box::new(hook));
    TestHookGuard(&BEFORE_READ_RESPONSE_HOOK_FOR_TEST)
}

#[cfg(test)]
fn fire_before_read_response_hook_for_test() {
    let hook = BEFORE_READ_RESPONSE_HOOK_FOR_TEST.lock().unwrap().take();
    if let Some(hook) = hook {
        hook();
    }
}

/// Test-only rendezvous between a non-transport receipt and its authoritative attempt transition.
/// A cancellation that claims first must be reconciled once the complete receipt is recorded.
#[cfg(test)]
static BEFORE_COMPLETE_RECEIPT_CLAIM_HOOK_FOR_TEST: std::sync::Mutex<
    Option<Box<dyn FnOnce() + Send>>,
> = std::sync::Mutex::new(None);

#[cfg(test)]
fn set_before_complete_receipt_claim_hook_for_test(
    hook: impl FnOnce() + Send + 'static,
) -> TestHookGuard {
    *BEFORE_COMPLETE_RECEIPT_CLAIM_HOOK_FOR_TEST.lock().unwrap() = Some(Box::new(hook));
    TestHookGuard(&BEFORE_COMPLETE_RECEIPT_CLAIM_HOOK_FOR_TEST)
}

#[cfg(test)]
fn fire_before_complete_receipt_claim_hook_for_test() {
    let hook = BEFORE_COMPLETE_RECEIPT_CLAIM_HOOK_FOR_TEST
        .lock()
        .unwrap()
        .take();
    if let Some(hook) = hook {
        hook();
    }
}

/// Test-only rendezvous after receipt classification but before returning its result. A cancellation
/// injected here must lose because a complete response already owns the request attempt.
#[cfg(test)]
static BEFORE_COMPLETE_RECEIPT_RETURN_HOOK_FOR_TEST: std::sync::Mutex<
    Option<Box<dyn FnOnce() + Send>>,
> = std::sync::Mutex::new(None);

#[cfg(test)]
fn set_before_complete_receipt_return_hook_for_test(
    hook: impl FnOnce() + Send + 'static,
) -> TestHookGuard {
    *BEFORE_COMPLETE_RECEIPT_RETURN_HOOK_FOR_TEST.lock().unwrap() = Some(Box::new(hook));
    TestHookGuard(&BEFORE_COMPLETE_RECEIPT_RETURN_HOOK_FOR_TEST)
}

#[cfg(test)]
fn fire_before_complete_receipt_return_hook_for_test() {
    let hook = BEFORE_COMPLETE_RECEIPT_RETURN_HOOK_FOR_TEST
        .lock()
        .unwrap()
        .take();
    if let Some(hook) = hook {
        hook();
    }
}

/// Test-only rendezvous hook. Fires exactly once, synchronously, inside `execute_idle_statement`'s
/// shared `Ok` arm (every statement class), immediately after a fully decoded, successfully rendered
/// outcome is computed but strictly before `control.publish_terminal_authoritative(generation)` is
/// called -- the exact window Story 4b's read-race policy legislates ("a definitive result outranks a
/// late cancellation"), which Phase 6 Slice 5, sub-slice 5e, Story 5 also relies on for a mutation's
/// own `Ok` arm. Gives a test a deterministic way to prove a `cancel_running()` call landing in that
/// window still loses to the authoritative publication, mirroring the embedded worker's own analogous
/// `durable_write_success_wins_late_sigint_once` proof technique (`statement_worker.rs`).
#[cfg(test)]
static BEFORE_AUTHORITATIVE_PUBLISH_HOOK_FOR_TEST: std::sync::Mutex<
    Option<Box<dyn FnOnce() + Send>>,
> = std::sync::Mutex::new(None);

#[cfg(test)]
fn set_before_authoritative_publish_hook_for_test(
    hook: impl FnOnce() + Send + 'static,
) -> TestHookGuard {
    *BEFORE_AUTHORITATIVE_PUBLISH_HOOK_FOR_TEST.lock().unwrap() = Some(Box::new(hook));
    TestHookGuard(&BEFORE_AUTHORITATIVE_PUBLISH_HOOK_FOR_TEST)
}

#[cfg(test)]
fn fire_before_authoritative_publish_hook_for_test() {
    let hook = BEFORE_AUTHORITATIVE_PUBLISH_HOOK_FOR_TEST
        .lock()
        .unwrap()
        .take();
    if let Some(hook) = hook {
        hook();
    }
}

/// Phase 6 Slice 5, sub-slice 5e, Story 11: pause INSIDE [`RemoteRequestOwner::cancel`], before it
/// attempts either ordinary abandonment claim, so a test can create the one ordering AC6 asks for
/// that is otherwise unreachable: **client abandonment enters first, and the server's own definitive
/// response still wins the arbitration.**
///
/// Distinct from every existing seam, deliberately:
/// - [`set_before_authoritative_publish_hook_for_test`] above fires in `execute_idle_statement`'s
///   `Ok` arm, AFTER the complete receipt has already been recorded, so a cancellation injected
///   there necessarily arrives second at the receipt-completion boundary.
/// - `TestPauseHandshake` (see [`RemoteRequestOwner::new_with_test_pause_handshake`]) fires after BOTH
///   `try_win` calls and after the slot has already been replaced with `ClonedStreamSlot::Cancelled`,
///   so by then the winner is already decided. Retrofitting it earlier would change what its own
///   Story 4a consumer proves, so this is a separate hook rather than a moved one.
///
/// **Deadlock-freedom (load-bearing).** A hook parked here holds no lock the worker needs:
/// `ControlRegistry::cancel_running` sets `Phase::TerminalCancelled` under the registry mutex and
/// then RELEASES it before invoking `cancel()`, and this fire site precedes `cancel()`'s own
/// `self.slot.lock()`. So the worker thread is free to record receipt completion and
/// `publish_terminal_authoritative` while the canceller waits here -- which is precisely the race.
#[cfg(test)]
static BEFORE_CANCEL_ABANDONMENT_HOOK_FOR_TEST: std::sync::Mutex<Option<Box<dyn FnOnce() + Send>>> =
    std::sync::Mutex::new(None);

#[cfg(test)]
fn set_before_cancel_abandonment_hook_for_test(
    hook: impl FnOnce() + Send + 'static,
) -> TestHookGuard {
    *BEFORE_CANCEL_ABANDONMENT_HOOK_FOR_TEST.lock().unwrap() = Some(Box::new(hook));
    TestHookGuard(&BEFORE_CANCEL_ABANDONMENT_HOOK_FOR_TEST)
}

#[cfg(test)]
fn fire_before_cancel_abandonment_hook_for_test() {
    let hook = BEFORE_CANCEL_ABANDONMENT_HOOK_FOR_TEST
        .lock()
        .unwrap()
        .take();
    if let Some(hook) = hook {
        hook();
    }
}

/// Phase 6 Slice 5, sub-slice 5e, Story 13: a drop probe, not a rendezvous. Publishes a `Weak` to the
/// per-request [`RemoteRequestOwner`] the instant `execute_idle_statement` creates it, so a cleanup
/// test can later assert the owner really was dropped -- and with it the cloned `TcpStream` held in
/// its own `slot` field, which is AC3's client-side file-descriptor half.
///
/// A `Weak` rather than a real `Drop` impl on the owner: `Drop` would be production surface with real
/// semantics (and would immediately raise whether it ought to `shutdown()`), whereas this observes the
/// same fact -- the owner is gone, therefore its socket field is closed -- with no production behavior
/// and no release-build cost.
///
/// Note where the last strong reference actually dies: after registration the count is 2 (the worker's
/// own `owner` plus the registry's `Arc<dyn CancelAction>` clone). The worker's reference dies when
/// its closure returns, but the LAST one dies inside `ControlRegistry::clear`, on the shell thread.
/// So a test must look after the dispatcher's clear, not merely after the join.
#[cfg(test)]
static OWNER_WEAK_FOR_TEST: std::sync::Mutex<Option<std::sync::Weak<RemoteRequestOwner>>> =
    std::sync::Mutex::new(None);

#[cfg(test)]
fn publish_owner_weak_for_test(weak: std::sync::Weak<RemoteRequestOwner>) {
    *OWNER_WEAK_FOR_TEST.lock().unwrap() = Some(weak);
}

#[cfg(test)]
fn take_owner_weak_for_test() -> Option<std::sync::Weak<RemoteRequestOwner>> {
    OWNER_WEAK_FOR_TEST.lock().unwrap().take()
}

/// The dispatch lifecycle of one remote request attempt (Phase 6 Slice 5, sub-slice 5c, Story 4,
/// AC8's own exactly-once-arbitration prerequisite). Constructed fresh, as stack-local state, for
/// EVERY dispatched request -- never a `RemoteBackend` field (AC2's "no cross-request state"
/// requirement is satisfied by construction, not by convention or a later audit). Starts `LocalOnly`;
/// `mark_dispatched()` transitions to `Dispatched` immediately before the earliest call that may put a
/// request byte on the wire. From there, ordinary terminal claims are one-shot atomic transitions.
/// Post-dispatch abandonment is intentionally provisional until the receipt is known: a complete
/// response reconciles it to `TERMINAL_COMPLETE_RECEIPT`; only an interrupted transport receipt
/// retains its abandonment outcome. Phase 6 Slice 5, sub-slice 5e, Story 3 tags worker completion
/// and abandonment separately: worker completion and post-dispatch abandonment require
/// `Dispatched`, while pre-dispatch abandonment reaches its own tag directly from `LocalOnly`.
struct RequestAttempt {
    state: std::sync::atomic::AtomicU8,
}

const LOCAL_ONLY: u8 = 0;
const DISPATCHED: u8 = 1;
const TERMINAL_WORKER_COMPLETION: u8 = 2;
const TERMINAL_ABANDONED_BEFORE_DISPATCH: u8 = 3;
const TERMINAL_ABANDONED_AFTER_DISPATCH: u8 = 4;
const TERMINAL_COMPLETE_RECEIPT: u8 = 5;

/// The ordinary terminal candidates for a [`RequestAttempt`]. Story 3 introduced this three-way
/// tagging; `record_complete_receipt` later reconciles the provisional post-dispatch abandonment
/// state when the client does finish receiving a complete response.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TerminalWinner {
    WorkerCompletion,
    /// Phase 6 Slice 5, sub-slice 5e, Story 5: won by [`RemoteRequestOwner::cancel`], unconditionally,
    /// for every statement class -- a pre-dispatch abandonment.
    AbandonedBeforeDispatch,
    /// Phase 6 Slice 5, sub-slice 5e, Story 5: won by [`RemoteRequestOwner::cancel`], unconditionally,
    /// for every statement class -- a post-dispatch abandonment. It remains terminal only for an
    /// interrupted transport receipt; `record_complete_receipt` reconciles it when a full response
    /// becomes available.
    AbandonedAfterDispatch,
}

impl RequestAttempt {
    fn new() -> Self {
        Self {
            state: std::sync::atomic::AtomicU8::new(LOCAL_ONLY),
        }
    }

    /// Mark this attempt dispatched -- called exactly once, immediately before `write_request`. Uses
    /// a checked `LocalOnly -> Dispatched` transition, not an unconditional store (round-1 review
    /// finding): the state machine refuses every non-`LocalOnly` state structurally, not merely by
    /// caller convention -- an unconditional store would let a second, contract-violating call
    /// silently revert a completed or abandoned attempt back to `Dispatched`, after which a new
    /// terminal candidate could incorrectly win again. Returns `true`
    /// if this call performed the transition, `false` if the attempt was already dispatched or had
    /// already reached a terminal tag -- reported, not panicked on, mirroring `try_win`'s own style,
    /// so a caller (or a test deliberately proving the invariant holds under contract violation)
    /// decides what to do with a failed transition rather than this method assuming it is always a
    /// bug. (Phase 6 Slice 5, sub-slice 5e, Story 3: this also fails if `AbandonedBeforeDispatch` has
    /// already won directly from `LocalOnly` -- the one new way this transition can lose that the
    /// undifferentiated two-state predecessor never had.)
    fn mark_dispatched(&self) -> bool {
        self.state
            .compare_exchange(
                LOCAL_ONLY,
                DISPATCHED,
                std::sync::atomic::Ordering::Release,
                std::sync::atomic::Ordering::Relaxed,
            )
            .is_ok()
    }

    /// Attempt an ordinary one-shot terminal transition as `winner`. Returns `true` if this call won;
    /// an ordinary losing outcome must be discarded. `record_complete_receipt` is the sole exception:
    /// it reconciles `AbandonedAfterDispatch` when a complete receipt proves that abandonment was not
    /// an interrupted transport outcome.
    ///
    /// Each `winner` has its own required source state: `WorkerCompletion` and
    /// `AbandonedAfterDispatch` both require `Dispatched` (set by a prior successful
    /// `mark_dispatched()`); `AbandonedBeforeDispatch` requires `LocalOnly` directly -- it is the one
    /// winner that does NOT require dispatch to have happened first, since its entire purpose is to
    /// win the race against `mark_dispatched()` ever running at all.
    fn try_win(&self, winner: TerminalWinner) -> bool {
        let (expected, target) = match winner {
            TerminalWinner::WorkerCompletion => (DISPATCHED, TERMINAL_WORKER_COMPLETION),
            TerminalWinner::AbandonedBeforeDispatch => {
                (LOCAL_ONLY, TERMINAL_ABANDONED_BEFORE_DISPATCH)
            }
            TerminalWinner::AbandonedAfterDispatch => {
                (DISPATCHED, TERMINAL_ABANDONED_AFTER_DISPATCH)
            }
        };
        self.state
            .compare_exchange(
                expected,
                target,
                std::sync::atomic::Ordering::AcqRel,
                std::sync::atomic::Ordering::Acquire,
            )
            .is_ok()
    }

    /// Record a complete server receipt as authoritative. A post-dispatch abandonment is provisional:
    /// it wins only when the client never finishes receiving a response. If a complete response is
    /// already available, its concrete server/protocol outcome supersedes that abandonment rather than
    /// becoming the generic `OutcomeUnknown` transport result.
    fn record_complete_receipt(&self) {
        let mut observed = self.state.load(std::sync::atomic::Ordering::Acquire);
        loop {
            match observed {
                DISPATCHED | TERMINAL_ABANDONED_AFTER_DISPATCH => {
                    match self.state.compare_exchange(
                        observed,
                        TERMINAL_COMPLETE_RECEIPT,
                        std::sync::atomic::Ordering::AcqRel,
                        std::sync::atomic::Ordering::Acquire,
                    ) {
                        Ok(_) | Err(TERMINAL_COMPLETE_RECEIPT) => return,
                        Err(next) => observed = next,
                    }
                }
                TERMINAL_COMPLETE_RECEIPT
                | TERMINAL_WORKER_COMPLETION
                | TERMINAL_ABANDONED_BEFORE_DISPATCH
                | LOCAL_ONLY => return,
                _ => unreachable!("RequestAttempt state is exhaustive"),
            }
        }
    }

    /// Test-only, read-only introspection of the raw state value (Phase 6 Slice 5, sub-slice 5e,
    /// Story 3, round-1 review finding): a test that only inspects `try_win`'s own `bool` return
    /// cannot distinguish "the winner I called for is genuinely what got stored" from "some other
    /// winner with a coincidentally-identical `(expected, target)` outcome shape got stored instead" --
    /// the two new terminal constants (`TERMINAL_ABANDONED_BEFORE_DISPATCH`/
    /// `TERMINAL_ABANDONED_AFTER_DISPATCH`) could in principle alias an existing value under a future
    /// editing mistake, and every boolean-only assertion in this file would still pass, since a later
    /// CAS's own rejection depends only on the `expected` state matching, never on which specific
    /// target value is currently stored. This gives a direct value comparison against the exact
    /// `TERMINAL_*` constant, closing that gap.
    #[cfg(test)]
    fn current_state_for_test(&self) -> u8 {
        self.state.load(std::sync::atomic::Ordering::Acquire)
    }
}

/// The synchronized slot [`RemoteRequestOwner`] protects. `Cancelled` is a third, absorbing state
/// distinct from `Empty`: after [`RemoteRequestOwner::cancel`] extracts an `Attached` clone, a plain
/// `Option<TcpStream>` would look identical to "nothing was ever attached," letting a late
/// [`RemoteRequestOwner::attach`] after cancellation silently install a clone no `cancel()` call will
/// ever come back to shut down.
enum ClonedStreamSlot {
    Empty,
    Attached(std::net::TcpStream),
    Cancelled,
}

/// Test-only rendezvous installed via [`RemoteRequestOwner::new_with_test_pause_handshake`]. `cancel()`
/// waits on `reached` immediately after releasing the slot guard, then on `release` immediately before
/// calling `shutdown()` -- giving a test a window, bracketed on both sides, in which to prove the guard
/// is absent up to the moment `shutdown()` is called.
#[cfg(test)]
struct TestPauseHandshake {
    reached: std::sync::Arc<std::sync::Barrier>,
    release: std::sync::Arc<std::sync::Barrier>,
}

/// The production `CancelAction` a real remote request registers with the shell's `ControlRegistry` so
/// a SIGINT can abandon an in-flight request. Owns Story 3's [`RequestAttempt`] directly (not
/// `Arc`-wrapped -- the real caller wraps the whole owner in one `Arc`) plus a synchronized, owned
/// optional cloned `TcpStream`. Registered for every statement class -- `Read`, `Write`, and `Ddl`
/// alike -- dispatched through `RemoteBackend::execute_idle_statement` (Story 4b wired this for reads
/// only; Phase 6 Slice 5, sub-slice 5e, Story 5 deleted the temporary branch that kept `Write`/`Ddl` on
/// the pre-5e, never-cancellable path).
struct RemoteRequestOwner {
    attempt: RequestAttempt,
    slot: std::sync::Mutex<ClonedStreamSlot>,
    #[cfg(test)]
    shutdown_call_count_for_test: std::sync::atomic::AtomicUsize,
    #[cfg(test)]
    test_pause: std::sync::Mutex<Option<TestPauseHandshake>>,
}

impl RemoteRequestOwner {
    fn new(attempt: RequestAttempt) -> Self {
        Self {
            attempt,
            slot: std::sync::Mutex::new(ClonedStreamSlot::Empty),
            #[cfg(test)]
            shutdown_call_count_for_test: std::sync::atomic::AtomicUsize::new(0),
            #[cfg(test)]
            test_pause: std::sync::Mutex::new(None),
        }
    }

    #[cfg(test)]
    fn new_with_test_pause_handshake(
        attempt: RequestAttempt,
        reached: std::sync::Arc<std::sync::Barrier>,
        release: std::sync::Arc<std::sync::Barrier>,
    ) -> Self {
        Self {
            attempt,
            slot: std::sync::Mutex::new(ClonedStreamSlot::Empty),
            shutdown_call_count_for_test: std::sync::atomic::AtomicUsize::new(0),
            test_pause: std::sync::Mutex::new(Some(TestPauseHandshake { reached, release })),
        }
    }

    /// Attach a freshly connected clone once a live `TcpStream` exists. Refused -- the clone handed
    /// back in `Err`, never silently dropped -- once this owner already holds one (`Attached`) or has
    /// already been cancelled (`Cancelled`): a second `attach` call is already a contract violation
    /// (the real caller attaches at most once per owner), and silently overwriting an already-attached
    /// clone would leak the first one's own shutdown responsibility.
    fn attach(&self, clone: std::net::TcpStream) -> Result<(), std::net::TcpStream> {
        let mut guard = self.slot.lock().unwrap();
        match &*guard {
            ClonedStreamSlot::Empty => {
                *guard = ClonedStreamSlot::Attached(clone);
                Ok(())
            }
            ClonedStreamSlot::Attached(_) | ClonedStreamSlot::Cancelled => Err(clone),
        }
    }

    #[cfg(test)]
    fn is_cancelled_for_test(&self) -> bool {
        matches!(*self.slot.lock().unwrap(), ClonedStreamSlot::Cancelled)
    }

    #[cfg(test)]
    fn shutdown_call_count_for_test(&self) -> usize {
        self.shutdown_call_count_for_test
            .load(std::sync::atomic::Ordering::SeqCst)
    }
}

impl CancelAction for RemoteRequestOwner {
    /// Phase 6 Slice 5, sub-slice 5e, Story 5: first attempt both of this attempt's abandonment
    /// terminal winners, unconditionally and for every statement class -- `AbandonedBeforeDispatch`
    /// (wins only if still `LocalOnly`) then `AbandonedAfterDispatch` (wins only if already
    /// `Dispatched`). Their source states are mutually exclusive at any instant, so at most one call
    /// ever succeeds; attempting the one whose precondition does not currently hold is a harmless,
    /// non-blocking CAS failure. Then take the clone, drop the guard, issue exactly one
    /// `shutdown(Both)` syscall, and nothing else besides those two `try_win` attempts -- never a
    /// blocking read/write, DNS resolution, join, or rendering/prompt work. Combined with Story 1's
    /// own registry-mutex discipline, this establishes that no guard in this sub-slice is ever live
    /// across blocking or panicking work.
    fn cancel(&self) {
        // Story 11's rendezvous: fired before EITHER `try_win` below, so a test can park here with the
        // registry already claimed (`cancel_running` transitions to `TerminalCancelled` before it
        // invokes this method) while the worker races ahead to win the attempt with a real decoded
        // response. Holds no lock -- see the hook's own doc comment for why that is load-bearing.
        #[cfg(test)]
        fire_before_cancel_abandonment_hook_for_test();
        self.attempt
            .try_win(TerminalWinner::AbandonedBeforeDispatch);
        self.attempt.try_win(TerminalWinner::AbandonedAfterDispatch);

        let taken = {
            let mut guard = self.slot.lock().unwrap();
            std::mem::replace(&mut *guard, ClonedStreamSlot::Cancelled)
        };
        // `handshake` is a plain owned value here, not a mutex-guard expression, so matching it below
        // extends no guard's lifetime -- the lock above is already released by the time this runs.
        #[cfg(test)]
        let handshake = self.test_pause.lock().unwrap().take();
        if let ClonedStreamSlot::Attached(stream) = taken {
            // The barrier release immediately below is the LAST statement before the real syscall --
            // deliberately with no intervening check or counter update of any kind. A test observing
            // this barrier release, then performing its own concurrent `attach()` call, is therefore
            // observing the mutex in the identical state the real syscall below will see it in, with
            // nothing able to intervene. `handshake.as_ref()`, not `handshake` by value: matching by
            // value would move (and, at the arm's end, drop) the `TestPauseHandshake` before reaching
            // the syscall -- harmless to `self.slot`, but it would contradict this exact invariant by
            // putting `Drop` code in that window. Matching by reference keeps it alive, untouched,
            // until after `cancel()` returns.
            #[cfg(test)]
            if let Some(handshake) = handshake.as_ref() {
                handshake.reached.wait();
                handshake.release.wait();
            }
            let _ = stream.shutdown(std::net::Shutdown::Both);
            #[cfg(test)]
            self.shutdown_call_count_for_test
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
    }
}

/// A decoded statement's column-aligned wire rows plus the client-observed round-trip duration -- a
/// read's own `ConsumerOutcome::Rows`, or (Phase 6 Slice 5, sub-slice 5c, Story 8) a write's own
/// `ConsumerOutcome::Write`; both carry the identical shape.
type StatementRows = (
    Vec<String>,
    Vec<Vec<grax_wire::WireCell>>,
    std::time::Duration,
);

/// A decoded statement's own successful outcome shape -- either tabular rows (a read's own
/// `ConsumerOutcome::Rows`, or a write's own `ConsumerOutcome::Write`, both already unified as
/// `StatementRows` by Story 8), a DDL registration (Story 9), presented via the shared
/// `grax_cli::DdlPresentation` the embedded path already uses, the payload-free durable-commit
/// acknowledgement (`ConsumerOutcome::Committed`, Story 10), or (Phase 6 Slice 6b, Story 1) a
/// structured plan document, presented via 6a's shared plan renderers. `run_statement` returns this
/// instead of a bare `StatementRows` now that a classified write's own successful response can be
/// any of `Rows`/`Ddl`/`Committed`, or (Story 7) a write-classified `PROFILE`'s own `Plan`. `Plan` is
/// admitted for exactly three shapes: a read-class `EXPLAIN` statement (`is_explain_admitted`, Story
/// 1/5), a read-class `PROFILE` statement (`is_profile_read`, Story 6), or a write-class `PROFILE`
/// statement (`is_profile_write`, Story 7) -- never for an unmodified statement or a `PROFILE`-wrapped
/// DDL statement (`is_profile_ddl`, holistic-review finding: DDL never has a legitimate success shape
/// of any kind, since the server permanently rejects it before execution).
enum DecodedOutcome {
    Rows(StatementRows),
    Ddl(grax_cli::DdlPresentation),
    Committed,
    Plan(StatementPlan),
}

/// A decoded PROFILE/EXPLAIN plan document, its client-observed round-trip duration, and which
/// summary kind it is (Phase 6 Slice 6, sub-slice 6c, Story 3) -- determined by which admission arm
/// constructed it (the EXPLAIN arm always `Planning`, the PROFILE arm always `Profile`), never by
/// inspecting the document's own per-node profile data.
type StatementPlan = (
    grax_wire::WirePlanDocument,
    std::time::Duration,
    grax_cli::PlanSummaryKind,
);

/// Whether `executable` is an `EXPLAIN`-modified statement of a shape this pass admits a remote
/// `ConsumerOutcome::Plan` for (Phase 6 Slice 6b, Story 1: originally query-only; widened by Story 5
/// to also admit DDL). Re-parses `executable`: `build_request` already parses it once internally but
/// returns only the derived `WireRequest`, discarding modifier/statement-kind -- a second,
/// side-effect-free parse of the same immutable source text is the minimal change that answers this
/// one call site's own question without widening `build_request`'s own tested public shape.
/// `grax_query::parse_statement` is a pure function with no meaningful cost at CLI-statement scale.
///
/// Every admitted statement kind here still classifies `Read` by construction
/// (`ParsedStatement::class()`: `EXPLAIN` overrides to `Read` regardless of what it wraps), so
/// `build_request`'s independently-computed `request.mode` can never disagree. Any `PROFILE` modifier,
/// however shaped, is deliberately excluded here -- see `is_profile_read`/`is_profile_write` for
/// those admissions, and `is_profile_ddl` for the one `PROFILE` shape that is never admitted at all.
fn is_explain_admitted(executable: &str) -> bool {
    matches!(
        grax_query::parse_statement(executable),
        Ok(grax_query::ParsedStatement {
            modifier: Some(grax_query::StatementModifier::Explain),
            statement: grax_query::Statement::Query(_)
                | grax_query::Statement::CreateIndex(_)
                | grax_query::Statement::DropIndex(_),
            ..
        })
    )
}

/// Whether `plan` is the UNPROFILED shape an `EXPLAIN` response must have (Phase 6 Slice 6b, Story
/// 1). `grax_wire::consume_json_response`'s own `check_plan` already rejects any MIXED document
/// (`ConsumerError::MixedPlanProfiles`) before a `ConsumerOutcome::Plan` value can exist at all, so
/// checking one representative node reads an already-enforced consequence rather than
/// re-implementing that validation. An empty `segments` document has no node to check and is treated
/// as unprofiled (vacuously true).
fn plan_is_unprofiled(plan: &grax_wire::WirePlanDocument) -> bool {
    plan.segments
        .first()
        .is_none_or(|segment| segment.profile.is_none())
}

/// Whether `executable` is a `PROFILE`-modified statement whose own [`grax_query::StatementClass`] is
/// `Read` (Phase 6 Slice 6b, Story 6) -- one of two shapes this pass admits a remote, PROFILED
/// `ConsumerOutcome::Plan` for (the other is `is_profile_write`, Story 7). `PROFILE` inherits the
/// wrapped statement's own class rather than overriding it the way `EXPLAIN` does
/// (`ParsedStatement::class()`), so this needs an actual `class()` check, not a structural match
/// alone: a `PROFILE`-wrapped write-shaped query classifies `Write` (`is_profile_write`'s own
/// admission) and `PROFILE`-wrapped DDL classifies `Ddl` (already rejected server-side by ADR-064's
/// `profile_on_ddl_is_failed`) -- `class() == Read` is false for both, so this predicate excludes
/// them without naming them explicitly.
fn is_profile_read(executable: &str) -> bool {
    let Ok(parsed) = grax_query::parse_statement(executable) else {
        return false;
    };
    matches!(
        parsed.modifier,
        Some(grax_query::StatementModifier::Profile)
    ) && matches!(parsed.statement, grax_query::Statement::Query(_))
        && parsed.class() == StatementClass::Read
}

/// Whether `executable` is a `PROFILE`-modified statement whose own [`grax_query::StatementClass`] is
/// `Write` (Phase 6 Slice 6b, Story 7) -- the write-classified counterpart to `is_profile_read`.
/// Excludes `PROFILE`-wrapped DDL (`class() == Ddl`, already rejected server-side) the identical way
/// `is_profile_read` does, and excludes a `PROFILE`-wrapped read (`class() == Read`, `is_profile_read`'s
/// own admission).
fn is_profile_write(executable: &str) -> bool {
    let Ok(parsed) = grax_query::parse_statement(executable) else {
        return false;
    };
    matches!(
        parsed.modifier,
        Some(grax_query::StatementModifier::Profile)
    ) && matches!(parsed.statement, grax_query::Statement::Query(_))
        && parsed.class() == StatementClass::Write
}

/// Whether `executable` is a `PROFILE`-modified DDL statement (`CREATE INDEX`/`DROP INDEX`) --
/// holistic-review finding: the server already, permanently rejects this shape via the existing
/// `ServerFailure` path (Pass P3's own `ErrorCode::UnsupportedStatement`), so it must never reach a
/// SUCCESS outcome at all. Unlike `is_profile_read`/`is_profile_write`, this predicate identifies a
/// shape that should be excluded from every success arm (`Rows`/`Write`/`Ddl`/`Committed`), not
/// admitted into a new one -- there is no legitimate `Plan` (or any other) success shape for it.
fn is_profile_ddl(executable: &str) -> bool {
    let Ok(parsed) = grax_query::parse_statement(executable) else {
        return false;
    };
    matches!(
        parsed.modifier,
        Some(grax_query::StatementModifier::Profile)
    ) && matches!(
        parsed.statement,
        grax_query::Statement::CreateIndex(_) | grax_query::Statement::DropIndex(_)
    )
}

/// Build the one versioned request for `executable`, choosing its wire execution mode from
/// `grax_query`'s own authoritative statement classification -- the single point Story 7 reuses to
/// send a classified mutation through the same bounded exchange (Phase 6 Slice 5, sub-slice 5c,
/// Story 5, AC1's own mutation request-shape prerequisite). An unparseable statement conservatively
/// falls back to `Read` -- the server, not this client, supplies the definitive parse/lane-mismatch
/// diagnosis for anything this client cannot itself prove is a mutation. `grax-wire` has no `Ddl`
/// execution mode: both `Write` and `Ddl` statement classes select `WireExecutionMode::Write`, and
/// the server classifies DDL from the statement text itself.
fn build_request(executable: &str) -> Result<grax_wire::WireRequest, grax_wire::WireExecutionMode> {
    let mode = request_mode(executable);
    let mut entropy = [0; QUERY_HANDLE_BYTES];
    fill_query_handle_entropy(&mut entropy).map_err(|()| mode)?;
    Ok(grax_wire::WireRequest {
        query_handle: grax_wire::WireQueryHandle::from_bytes(entropy),
        requested_deadline: None,
        statement: executable.to_string(),
        params: std::collections::BTreeMap::new(),
        mode,
        framing: grax_wire::WireFramingPreference::Json,
        format_version: grax_wire::WireVersion::CURRENT,
    })
}

fn request_mode(executable: &str) -> grax_wire::WireExecutionMode {
    let class = grax_query::parse_statement(executable)
        .map(|parsed| parsed.class())
        .unwrap_or(StatementClass::Read);
    match class {
        StatementClass::Read => grax_wire::WireExecutionMode::Read,
        StatementClass::Write | StatementClass::Ddl => grax_wire::WireExecutionMode::Write,
    }
}

/// Thin wrapper over [`run_statement_with_owner`] for every call site that does not need real
/// cancellation wiring: constructs a private, never-registered [`RemoteRequestOwner`] so the
/// underlying logic has exactly one implementation. Phase 6 Slice 5, sub-slice 5e, Story 5 deleted
/// this function's last production call site (`execute_idle_statement`'s own temporary reads-only
/// statement-class branch, per the division's own note there) -- every remaining caller is one of
/// this module's own existing tests, so this is now `#[cfg(test)]`-only, avoiding rewriting them to
/// construct a `RemoteRequestOwner` manually just to exercise behavior that does not concern
/// cancellation at all.
#[cfg(test)]
fn run_statement(url: &str, executable: &str) -> Result<DecodedOutcome, StatementFailure> {
    let owner = RemoteRequestOwner::new(RequestAttempt::new());
    run_statement_with_owner(url, executable, &owner)
}

/// The real HTTP round trip: one non-redirected, non-retried POST, response capped before it can
/// grow unboundedly, decoded, and classified. Class-aware in what it *sends* -- `build_request`
/// selects `Read` or `Write` from the statement's own classification (Phase 6 Slice 5, sub-slice 5c,
/// Story 7) -- and class-aware in what it *accepts* as success too (Stories 8-10): a `Read` request
/// accepts only `ConsumerOutcome::Rows`; a `Write` request accepts `ConsumerOutcome::Write` (Story 8),
/// `ConsumerOutcome::Ddl` (Story 9), or `ConsumerOutcome::Committed` (Story 10), yielding a
/// `DecodedOutcome::Rows`/`Ddl`/`Committed` respectively. `ConsumerOutcome::Plan` is admitted for a
/// statement this client itself parsed as `EXPLAIN`-modified over a query or DDL statement (Phase 6
/// Slice 6b, Story 1, widened by Story 5), or as `PROFILE`-modified over a `Read`- or
/// `Write`-classified query (Stories 6-7), yielding `DecodedOutcome::Plan`. A `PROFILE`-wrapped DDL
/// statement is never admitted at all -- the server already, permanently rejects it (ADR-064's
/// `profile_on_ddl_is_failed`), so this client never needs to accept a `Plan` for it. Every other
/// pairing (a mismatched kind for the request's own mode, an unadmitted `Plan`, or a
/// profiled/unprofiled plan mismatching its own EXPLAIN/PROFILE request) becomes
/// `complete_but_invalid_response`: `StatementFailure::Remote` for a `Read`-mode request,
/// `RemoteMutation(ProtocolOrConsumer(..))` for a `Write`-mode one.
/// A decoded, well-formed server failure and every pre/post-dispatch failure are mapped into the
/// Story 6 taxonomy (`RemoteMutationFailure::{DefinitiveServer, DefinitelyNotApplied}`,
/// `StatementFailure::OutcomeUnknown`) for a classified write; a read keeps the existing plain
/// `StatementFailure::Remote` throughout (Stories 10-12; a fully received but invalid/malformed
/// response remains Story 13's own scope). Every current production caller (`execute_idle_statement`,
/// for every statement class as of Phase 6 Slice 5, sub-slice 5e, Story 5) now genuinely supplies
/// whichever class the user dispatches -- `admit_statement` admits every statement unconditionally
/// (Story 17 lifted its earlier `Write`/`Ddl` rejection). Runs on the worker thread
/// `execute_idle_statement` spawns, exactly like the embedded path's own engine call. A free function
/// (not a `RemoteBackend` method): the spawned thread only ever has an owned `url: String` available
/// (a `std::thread::spawn` closure cannot capture `&self`, which is not `'static`), so there is
/// nothing for a method receiver to add. Never follows a redirect and never retries: a non-2xx status
/// is reported as a failure outright, and no reconnect-and-resend occurs after a connect failure --
/// Phase 6 Slice 5, sub-slice 5e, Story 1b's own `connect_with_bounded_timeout` may try more than one
/// resolved address for one `host:port` string, each bounded by the same timeout, but this remains
/// exactly one connection attempt per resolved candidate, never a retry of the request itself.
/// Phase 6 Slice 5, sub-slice 5e, Story 4b: attaches a live connection to `owner` -- registered by the
/// caller with the shell's `ControlRegistry` -- so a SIGINT can abandon this request via a real socket
/// `shutdown()`.
fn run_statement_with_owner(
    url: &str,
    executable: &str,
    owner: &RemoteRequestOwner,
) -> Result<DecodedOutcome, StatementFailure> {
    // `build_request` runs before `authority` (Phase 6 Slice 5, sub-slice 5c, Story 11): every
    // failure path below, including URL validation, needs `request.mode` to classify itself --
    // `authority`/`build_request` are independent of each other (`url`/`executable` share no state),
    // so this ordering is free.
    let request = build_request(executable).map_err(|mode| {
        pre_dispatch_failure(
            mode,
            format!("failed to obtain query-handle entropy for {url}"),
        )
    })?;
    // Phase 6 Slice 6b, Story 1 (widened by Stories 5-7, plus a holistic-review fix): retained
    // alongside `request` for the later admission checks that need them -- see
    // `is_explain_admitted`'s, `is_profile_read`'s, `is_profile_write`'s, and `is_profile_ddl`'s own
    // docs for why this re-parses rather than widening `build_request`'s return shape.
    let explain_admitted = is_explain_admitted(executable);
    let profile_read = is_profile_read(executable);
    let profile_write = is_profile_write(executable);
    let profile_ddl = is_profile_ddl(executable);
    let host = authority(url).map_err(|reason| pre_dispatch_failure(request.mode, reason))?;
    let body = grax_wire::to_json(&request).map_err(|error| {
        pre_dispatch_failure(
            request.mode,
            format!("failed to encode the request to {url}: {error}"),
        )
    })?;

    let attempt = &owner.attempt;
    let started = std::time::Instant::now();
    let mut stream = connect_with_bounded_timeout(host).map_err(|error| {
        pre_dispatch_failure(request.mode, format!("failed to connect to {url}: {error}"))
    })?;
    #[cfg(test)]
    if take_injected_pre_dispatch_fault() {
        return Err(pre_dispatch_failure(
            request.mode,
            format!("test-injected fault before dispatch for {url}"),
        ));
    }
    // Attach a clone before dispatch, exactly per Story 4a's own contract: a live connection must
    // exist before `owner` can be registered to abort it. Both failure arms here are pre-dispatch
    // (`mark_dispatched()` has not run yet), so they reuse the existing pre-dispatch taxonomy rather
    // than inventing a new one.
    let clone = stream.try_clone().map_err(|error| {
        pre_dispatch_failure(
            request.mode,
            format!("failed to prepare {url} for cancellation: {error}"),
        )
    })?;
    if owner.attach(clone).is_err() {
        return Err(pre_dispatch_failure(
            request.mode,
            format!("request to {url} was already cancelled"),
        ));
    }
    #[cfg(test)]
    fire_before_mark_dispatched_hook_for_test();
    // Phase 6 Slice 5, sub-slice 5e, Story 5: a real second actor now exists
    // (`RemoteRequestOwner::cancel`, registered for every statement class), so `mark_dispatched`
    // genuinely can lose this race -- to `TerminalWinner::AbandonedBeforeDispatch`, the only other
    // transition `LocalOnly` admits. A lost race means NOTHING may ever be sent: return immediately,
    // strictly before `write_request` is reachable, which is the literal mechanism that makes
    // "definitely not applied" true rather than merely assumed.
    if !attempt.mark_dispatched() {
        return Err(pre_dispatch_failure(
            request.mode,
            format!("request to {url} was cancelled before dispatch"),
        ));
    }
    // Send failures and interrupted receipts use the ordinary one-shot arbiter. A complete receipt
    // instead records its authoritative terminal state below, reconciling a provisional
    // post-dispatch abandonment. `RemoteRequestOwner::cancel` remains a genuine second actor for
    // every statement class.
    if let Err(error) = write_request(&mut stream, host, &body) {
        // The candidate is computed BEFORE `try_win()`, matching the same compute-then-publish
        // contract the read tail below now follows (round-2 review finding: an earlier fix corrected
        // the read tail's own ordering but missed this identical bug on the write-failure path).
        let outcome = post_dispatch_transport_loss(
            request.mode,
            format!("failed to send the request to {url}: {error}"),
        );
        if attempt.try_win(TerminalWinner::WorkerCompletion) {
            return Err(outcome);
        }
        // Lost to a concurrent post-dispatch abandonment (Story 5): `outcome` must be discarded per
        // `try_win`'s own documented contract ("the caller's own outcome must be discarded, never
        // observed") -- report the abandonment's own outcome instead of the one just computed.
        return Err(post_dispatch_transport_loss(
            request.mode,
            format!("request to {url} was abandoned after dispatch"),
        ));
    }
    #[cfg(test)]
    fire_before_read_response_hook_for_test();
    let read_result = read_response_keeping_opening(
        &mut stream,
        MAX_RESPONSE_BYTES,
        request.mode == grax_wire::WireExecutionMode::Write,
    );
    let elapsed = started.elapsed();
    // Every outcome except a transport-interrupted body is a complete receipt. It reconciles any
    // post-dispatch abandonment before classification, so a server/protocol terminal never becomes
    // generic OutcomeUnknown merely because cancellation arrived in the final race window.
    let receipt_complete = !matches!(&read_result, Err(ReceiptError::Transport(_)));
    if receipt_complete {
        #[cfg(test)]
        fire_before_complete_receipt_claim_hook_for_test();
        attempt.record_complete_receipt();
    }
    // A receipt whose complete boundary won above is classified only after it owns the attempt. An
    // interrupted read remains a transport-loss candidate and races with cancellation at the tail.
    let outcome: Result<DecodedOutcome, StatementFailure> = match read_result {
        // `ReceiptError` (Story 3) already distinguishes an interrupted receipt from a complete-but-
        // invalid one -- `Transport` is a genuine incomplete read (post-dispatch transport loss);
        // `Protocol` is a fully-received response whose framing is invalid (a bad status line or a
        // missing `Content-Length`), which is a definitive PROTOCOL diagnosis -- but note that says nothing about the mutation's own
        // application state: the request was already dispatched, so the commit status is genuinely
        // unknown, which is why `ProtocolOrConsumer` contributes `RecoverableFailure::OutcomeUnknown`
        // (sub-slice 5e holistic review; an earlier version of this comment said "never uncertain",
        // conflating the two). This arm
        // performs no `ErrorKind` discrimination, so a client-initiated `shutdown(Both)` landing
        // mid-body-decode reaches it identically to any other post-dispatch transport loss -- proven
        // directly by `a_client_initiated_shutdown_mid_body_decode_is_a_transport_failure_not_a_
        // protocol_failure` (Phase 6 Slice 5, sub-slice 5e, Story 3).
        Err(ReceiptError::Transport(error)) => Err(post_dispatch_transport_loss(
            request.mode,
            format!("failed to read the response from {url}: {error}"),
        )),
        Err(ReceiptError::Protocol(reason)) => Err(complete_but_invalid_response(
            request.mode,
            format!("response from {url} could not be interpreted: {reason}"),
        )),
        Err(ReceiptError::TooLarge {
            declared,
            cap,
            prefix,
        }) => {
            let size = format!(
                "the answer from {url} is too large: {declared} bytes, and this client accepts at \
                 most {cap} bytes"
            );
            if request.mode != grax_wire::WireExecutionMode::Write {
                Err(StatementFailure::Remote(format!(
                    "{size}; return fewer rows with LIMIT"
                )))
            } else if is_answer_to(
                &prefix,
                &request.query_handle,
                // The kinds that the arms below admit for this statement.
                match (profile_write, profile_ddl) {
                    (_, true) => &[],
                    (true, false) => &["plan", "committed"],
                    (false, false) => &["write", "ddl", "committed"],
                },
            ) {
                // Such a success body is sent only once the write has been applied.
                Err(StatementFailure::RemoteMutation(
                    RemoteMutationFailure::CommittedNotShown(format!(
                        "{size}; do not run the write again. To see values, read them with a \
                         query that uses LIMIT"
                    )),
                ))
            } else {
                Err(complete_but_invalid_response(
                    request.mode,
                    format!("{size}; check what was written with a read that uses LIMIT"),
                ))
            }
        }
        Ok((status, response_body)) => {
            match classify_response(status, &response_body) {
                ResponseClassification::Success(outcome) => match outcome {
                    // Holistic-review finding: these four generic success arms originally checked
                    // only `request.mode`, which every EXPLAIN/PROFILE-modified statement ALSO
                    // carries (a modifier never changes `WireExecutionMode`) -- so a malformed or
                    // adversarial server answering, say, an `EXPLAIN` request with an ordinary
                    // `Rows` outcome (instead of the `Plan` it must return) was silently admitted
                    // and rendered as an ordinary table, never caught as the protocol mismatch it
                    // is. Each arm below now also excludes every modifier shape that has its own,
                    // narrower admission arm (or, for `is_profile_ddl`, no legitimate success shape
                    // at all) -- exactly the same "only what this shape is actually for" discipline
                    // the `Plan` arms below already apply in the other direction.
                    grax_wire::ConsumerOutcome::Rows { columns, rows, .. }
                        if request.mode == grax_wire::WireExecutionMode::Read
                            && !(explain_admitted || profile_read) =>
                    {
                        Ok(DecodedOutcome::Rows((columns, rows, elapsed)))
                    }
                    grax_wire::ConsumerOutcome::Write { columns, rows, .. }
                        if request.mode == grax_wire::WireExecutionMode::Write
                            && !(profile_write || profile_ddl) =>
                    {
                        Ok(DecodedOutcome::Rows((columns, rows, elapsed)))
                    }
                    grax_wire::ConsumerOutcome::Ddl {
                        job_id,
                        index_id,
                        generation,
                        state,
                    } if request.mode == grax_wire::WireExecutionMode::Write
                        && !(profile_write || profile_ddl) =>
                    {
                        Ok(DecodedOutcome::Ddl(grax_cli::DdlPresentation {
                            job_id,
                            index_id,
                            generation,
                            state,
                        }))
                    }
                    // `Committed` stays admitted for `profile_write` (ADR-037's own fallback for a
                    // profiled write whose full response couldn't be encoded, established generic
                    // and unconditional since Slice 5c) -- only `profile_ddl` is excluded here, since
                    // a PROFILE-wrapped DDL statement never durably commits anything at all (it is
                    // rejected server-side before any execution, Pass P3's own `ServerFailure` path).
                    grax_wire::ConsumerOutcome::Committed
                        if request.mode == grax_wire::WireExecutionMode::Write && !profile_ddl =>
                    {
                        Ok(DecodedOutcome::Committed)
                    }
                    // Phase 6 Slice 6b, Story 1/5 (AC8/AC6): admit a plan ONLY for the statement this
                    // client itself marked `EXPLAIN`-modified (query or DDL) -- `explain_admitted`
                    // already implies `request.mode == Read` by construction (`ParsedStatement::
                    // class()`'s own contract: EXPLAIN is read-class regardless of what it wraps), so
                    // no separate mode guard is added here; one would only restate that invariant,
                    // never change behavior. A `PROFILE`-modified statement's own
                    // `ConsumerOutcome::Plan` is untouched by this arm (`explain_admitted` is false
                    // for it) and falls to the next arm or the catch-all below.
                    grax_wire::ConsumerOutcome::Plan { plan } if explain_admitted => {
                        if plan_is_unprofiled(&plan) {
                            Ok(DecodedOutcome::Plan((
                                plan,
                                elapsed,
                                grax_cli::PlanSummaryKind::Planning,
                            )))
                        } else {
                            Err(complete_but_invalid_response(
                            request.mode,
                            format!("server returned a profiled plan for an EXPLAIN request to {url}"),
                        ))
                        }
                    }
                    // Phase 6 Slice 6b, Story 6/7 (AC2/AC3): the mirror image of the arm above, with
                    // reversed polarity -- `PROFILE` requires a genuinely profiled plan; an unprofiled
                    // one answering it is a protocol mismatch. `profile_read`/`profile_write` are
                    // mutually exclusive (one requires `class() == Read`, the other `class() ==
                    // Write`) and share identical accept/reject logic, so one arm covers both. Each
                    // already implies its own `request.mode` by construction (checked directly inside
                    // its own predicate), so no separate mode guard is needed here. A `PROFILE`-wrapped
                    // DDL statement's own `ConsumerOutcome::Plan` is untouched by this arm (both
                    // predicates are false for it, since DDL classifies `Ddl`, never `Read`/`Write`)
                    // and falls to the catch-all below.
                    grax_wire::ConsumerOutcome::Plan { plan } if profile_read || profile_write => {
                        if plan_is_unprofiled(&plan) {
                            Err(complete_but_invalid_response(
                                request.mode,
                                format!(
                                    "server returned an unprofiled plan for a PROFILE request to {url}"
                                ),
                            ))
                        } else {
                            Ok(DecodedOutcome::Plan((
                                plan,
                                elapsed,
                                grax_cli::PlanSummaryKind::Profile,
                            )))
                        }
                    }
                    other => Err(complete_but_invalid_response(
                        request.mode,
                        format!(
                            "server returned a {} result for a {} request to {url}",
                            consumer_outcome_kind(&other),
                            execution_mode_word(request.mode)
                        ),
                    )),
                },
                ResponseClassification::ServerFailure(failure) => {
                    // Phase 6 Slice 6b, Story 9 (AC7, round-1 review finding): `decode_failure_fields`
                    // (grax-wire) only enforces STRUCTURAL validity (depth, uniform profiled-or-
                    // unprofiled, canonical durations) -- it has no way to know whether the ORIGINAL
                    // request was even a `PROFILE`, and a uniformly UNPROFILED document (the shape an
                    // `EXPLAIN` plan has) passes its uniformity check just as validly as a genuinely
                    // profiled one. So a well-formed-but-wrong-shaped `partial_plan` (attached to an
                    // ordinary, non-`PROFILE` failure, or itself unprofiled) is NOT ruled out
                    // upstream -- this is the client's own admission boundary responsibility, exactly
                    // like `is_profile_read`/`is_profile_write`/`plan_is_unprofiled` already gate the
                    // SUCCESS path (Stories 6/7). A `partial_plan` only counts as a genuine partial
                    // profile here when the request was itself a `PROFILE` (`profile_read` or
                    // `profile_write`) AND the carried plan is genuinely profiled -- otherwise it is
                    // dropped, never rendered as if genuine (AC7's own "never masquerades" clause).
                    let genuine_partial_plan = failure.partial_plan.as_ref().filter(|plan| {
                        (profile_read || profile_write) && !plan_is_unprofiled(plan)
                    });
                    if request.mode == grax_wire::WireExecutionMode::Write {
                        let carried = if genuine_partial_plan.is_some() {
                            failure
                        } else {
                            grax_wire::ConsumerFailure {
                                partial_plan: None,
                                ..failure
                            }
                        };
                        Err(StatementFailure::RemoteMutation(
                            RemoteMutationFailure::DefinitiveServer(carried, elapsed),
                        ))
                    } else if let Some(plan) = genuine_partial_plan.cloned() {
                        Err(StatementFailure::RemotePartialProfile {
                            message: format!(
                                "request to {url} failed: {} ({:?})",
                                failure.message, failure.code
                            ),
                            partial_plan: plan,
                            elapsed,
                        })
                    } else {
                        let advice = match failure.code {
                            grax_wire::WireErrorCode::ResponseBufferOverflow => {
                                "; return fewer rows with LIMIT, or smaller values"
                            }
                            _ => "",
                        };
                        Err(StatementFailure::Remote(format!(
                            "request to {url} failed: {} ({:?}){advice}",
                            failure.message, failure.code
                        )))
                    }
                }
                ResponseClassification::TerminalReason(grax_wire::ConsumerTerminal::Reason {
                    reason,
                    ..
                }) => definitive_terminal_reason(request.mode, reason, url),
                ResponseClassification::TerminalReason(grax_wire::ConsumerTerminal::Clean {
                    ..
                }) => Err(complete_but_invalid_response(
                    request.mode,
                    format!("response from {url} carried a terminal-only clean completion"),
                )),
                ResponseClassification::StatusBodyMismatch { status } => {
                    Err(complete_but_invalid_response(
                        request.mode,
                        format!(
                        "response from {url} carried a status/body mismatch: HTTP {status} paired \
                         with a differently-shaped envelope"
                    ),
                    ))
                }
                ResponseClassification::Malformed(reason) => Err(complete_but_invalid_response(
                    request.mode,
                    format!("response from {url} could not be interpreted: {reason}"),
                )),
                ResponseClassification::Redirect { status } => Err(complete_but_invalid_response(
                    request.mode,
                    format!(
                        "response from {url} was a redirect (HTTP {status}); redirects are never \
                     followed"
                    ),
                )),
            }
        }
    };
    if receipt_complete {
        #[cfg(test)]
        fire_before_complete_receipt_return_hook_for_test();
        return outcome;
    } else if attempt.try_win(TerminalWinner::WorkerCompletion) {
        return outcome;
    }
    // Lost to a concurrent post-dispatch abandonment: discard the candidate outcome and report the
    // abandonment outcome instead.
    Err(post_dispatch_transport_loss(
        request.mode,
        format!("request to {url} was abandoned after dispatch"),
    ))
}

/// Whether `prefix` opens a success envelope that carries this request's own query handle and a
/// body of one of `kinds`, which shows that a body too large to read is the server's result for this
/// request. A failure's terminal envelope opens with the same members up to the body's kind.
fn is_answer_to(prefix: &[u8], handle: &grax_wire::WireQueryHandle, kinds: &[&str]) -> bool {
    let (Ok(version), Ok(handle)) = (
        grax_wire::to_json(&grax_wire::WireVersion::CURRENT),
        grax_wire::to_json(handle),
    ) else {
        return false;
    };
    let head =
        format!("{{\"format_version\":{version},\"handle\":{handle},\"effective_deadline\":");
    let Some(rest) = prefix.strip_prefix(head.as_bytes()) else {
        return false;
    };
    // The deadline is `null` or an object with no object inside it.
    let body = rest.strip_prefix(b"null").or_else(|| {
        let end = rest.iter().position(|&byte| byte == b'}')?;
        rest.starts_with(b"{").then(|| &rest[end + 1..])
    });
    let Some(kind) = body.and_then(|body| body.strip_prefix(b",\"body\":{\"kind\":\"")) else {
        return false;
    };
    kinds.iter().any(|wanted| {
        kind.strip_prefix(wanted.as_bytes())
            .is_some_and(|after| after.starts_with(b"\""))
    })
}

fn consumer_outcome_kind(outcome: &grax_wire::ConsumerOutcome) -> &'static str {
    match outcome {
        grax_wire::ConsumerOutcome::Rows { .. } => "rows",
        grax_wire::ConsumerOutcome::Write { .. } => "write",
        grax_wire::ConsumerOutcome::Ddl { .. } => "ddl",
        grax_wire::ConsumerOutcome::Plan { .. } => "plan",
        grax_wire::ConsumerOutcome::Committed => "committed",
    }
}

/// Map every server-declared terminal reason without confusing durable truth with receipt failure.
/// `Disconnect` cannot be received over a live connection, so it is a complete protocol violation.
fn definitive_terminal_reason(
    mode: grax_wire::WireExecutionMode,
    reason: grax_wire::WireTerminalReason,
    url: &str,
) -> Result<DecodedOutcome, StatementFailure> {
    let message = format!("request to {url} ended with terminal reason {reason:?}");
    match reason {
        grax_wire::WireTerminalReason::Deadline
        | grax_wire::WireTerminalReason::Cancelled
        | grax_wire::WireTerminalReason::AdministrativeTermination => {
            if mode == grax_wire::WireExecutionMode::Write {
                Err(StatementFailure::RemoteMutation(
                    RemoteMutationFailure::DefinitelyNotApplied(message),
                ))
            } else {
                Err(StatementFailure::Remote(message))
            }
        }
        grax_wire::WireTerminalReason::CommitCritical => {
            if mode == grax_wire::WireExecutionMode::Write {
                Ok(DecodedOutcome::Committed)
            } else {
                Err(complete_but_invalid_response(
                    mode,
                    format!("{message}; a read cannot commit"),
                ))
            }
        }
        grax_wire::WireTerminalReason::Disconnect => Err(complete_but_invalid_response(
            mode,
            format!("{message}; disconnect cannot be delivered to a live client"),
        )),
    }
}

/// A `WireExecutionMode`'s own descriptive word, for a mismatch message naming which request mode a
/// classification failed to satisfy (Phase 6 Slice 5, sub-slice 5c, Story 8). `build_request` never
/// produces `Auto` (it always resolves a definite `Read`/`Write` from the statement's own
/// classification), but this match stays exhaustive without a wildcard, matching this file's own
/// established no-silent-wildcard convention.
fn execution_mode_word(mode: grax_wire::WireExecutionMode) -> &'static str {
    match mode {
        grax_wire::WireExecutionMode::Auto => "auto",
        grax_wire::WireExecutionMode::Read => "read",
        grax_wire::WireExecutionMode::Write => "write",
    }
}

/// A pre-dispatch failure (URL validation, request serialization, connect, or Story 11's own
/// injected-before-dispatch-marker fault) is `RemoteMutationFailure::DefinitelyNotApplied` for a
/// classified mutation, and the existing plain `StatementFailure::Remote` for a read -- the taxonomy
/// is mutation-only (Phase 6 Slice 5, sub-slice 5c, Story 11).
fn pre_dispatch_failure(mode: grax_wire::WireExecutionMode, reason: String) -> StatementFailure {
    if mode == grax_wire::WireExecutionMode::Write {
        StatementFailure::RemoteMutation(RemoteMutationFailure::DefinitelyNotApplied(reason))
    } else {
        StatementFailure::Remote(reason)
    }
}

/// A post-dispatch transport failure (a failed send, or a failed/incomplete receive) before any
/// complete response body existed is `StatementFailure::OutcomeUnknown` for a classified mutation --
/// carrying no payload, per Story 6's own "OutcomeUnknown carries no payload" design -- and the
/// existing plain `StatementFailure::Remote(reason)` for a read (Phase 6 Slice 5, sub-slice 5c,
/// Story 12).
fn post_dispatch_transport_loss(
    mode: grax_wire::WireExecutionMode,
    reason: String,
) -> StatementFailure {
    if mode == grax_wire::WireExecutionMode::Write {
        StatementFailure::OutcomeUnknown
    } else {
        StatementFailure::Remote(reason)
    }
}

/// A complete-but-invalid response (a `ReceiptError::Protocol`, a status/body mismatch, a malformed/
/// unsupported envelope, or a redirect -- all fully received, never truncated) is
/// `RemoteMutationFailure::ProtocolOrConsumer` for a classified mutation, and the existing plain
/// `StatementFailure::Remote` for a read (Phase 6 Slice 5, sub-slice 5c, Story 13).
fn complete_but_invalid_response(
    mode: grax_wire::WireExecutionMode,
    reason: String,
) -> StatementFailure {
    if mode == grax_wire::WireExecutionMode::Write {
        StatementFailure::RemoteMutation(RemoteMutationFailure::ProtocolOrConsumer(reason))
    } else {
        StatementFailure::Remote(reason)
    }
}

#[cfg(test)]
thread_local! {
    static INJECT_PRE_DISPATCH_FAULT: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Test-only hook (Phase 6 Slice 5, sub-slice 5c, Story 11): when set, `run_statement` treats an
/// otherwise-successful `TcpStream::connect` as a pre-dispatch failure in the narrow window strictly
/// before `RequestAttempt::mark_dispatched` -- proving even a fault landing there is still
/// `DefinitelyNotApplied`, never `OutcomeUnknown`. Thread-local: the standard Rust test harness spawns
/// one OS thread per test, so each test's own setting is isolated from every other's. Compiled out
/// entirely outside `cfg(test)` -- never a production fault switch.
#[cfg(test)]
fn inject_pre_dispatch_fault_for_test(inject: bool) {
    INJECT_PRE_DISPATCH_FAULT.with(|cell| cell.set(inject));
}

#[cfg(test)]
fn take_injected_pre_dispatch_fault() -> bool {
    INJECT_PRE_DISPATCH_FAULT.with(|cell| cell.replace(false))
}

/// The exhaustive classification of a within-cap HTTP status/body pair against AC5's remote failure
/// taxonomy (Phase 6 Slice 5, sub-slice 5b, Story 11). `read_response`'s own cap rejection (a
/// `std::io::Error` surfaced before this function is ever reached, since an over-cap response is
/// rejected before its body is even read) realizes the taxonomy's "body-limit failure" bucket --
/// deliberately not re-implemented here: body-read/cap failures remain the surrounding request
/// driver's job, not duplicated in this pure function.
#[derive(Debug, PartialEq)]
enum ResponseClassification {
    /// A 2xx status whose body decoded and validated as a well-formed [`grax_wire::ConsumerOutcome`].
    Success(grax_wire::ConsumerOutcome),
    /// A non-2xx status whose body decoded and validated as a well-formed, definitive
    /// [`grax_wire::ConsumerFailure`] -- the server executed, failed, and reported a sanitized error.
    ServerFailure(grax_wire::ConsumerFailure),
    /// A complete admitted terminal carrying a non-error reason. This is a definitive server
    /// decision, never a missing-response transport loss.
    TerminalReason(grax_wire::ConsumerTerminal),
    /// The status and the envelope kind the body actually decoded as disagree: a 2xx status paired
    /// with a body that decodes as a `WireErrorResponse` (not a `WireResponse`), or a non-2xx status
    /// paired with a body that decodes as a `WireResponse` (not a `WireErrorResponse`).
    StatusBodyMismatch { status: u16 },
    /// The body could not be interpreted as a well-formed envelope of EITHER kind, or decoded as the
    /// envelope kind its status promised but failed that kind's own consumer validation (an
    /// unsupported version, a malformed cell/plan, a message/code mismatch, etc.) -- a decode/
    /// consumer failure from `grax-wire`'s own [`grax_wire::ConsumerError`], carried through, never
    /// silently reclassified as a definitive server failure.
    Malformed(String),
    /// A 3xx status -- classified explicitly, before any JSON-decode attempt, rather than by
    /// accidental fallthrough into `Malformed` (Phase 6 Slice 5, sub-slice 5c, Story 14). This
    /// project's own `grax-server` never emits a redirect; a real 3xx can only come from an
    /// intermediary (a proxy or load balancer), whose body is almost certainly not this project's own
    /// JSON envelope shape at all.
    Redirect { status: u16 },
}

/// Decode `body` as a [`grax_wire::WireErrorResponse`], version-first, via `grax-wire`'s own
/// dedicated [`grax_wire::decode_error_response`] (Stage S3a, sub-slice S3a-a, Story 6a) — closing
/// the gap this function used to paper over with a non-version-gated [`grax_wire::from_json`] hand-roll.
fn decode_error_response(body: &[u8]) -> Result<grax_wire::WireErrorResponse, String> {
    grax_wire::decode_error_response(body).map_err(|error| error.to_string())
}

/// Decode an admitted buffered terminal through grax-wire's single logical consumer fold. A
/// structurally decodable terminal with an invalid code/message pair remains malformed.
fn decode_terminal_response(body: &[u8]) -> Result<grax_wire::TerminalFoldOutcome, String> {
    grax_wire::decode_terminal_envelope(body)
        .map_err(|error| error.to_string())
        .and_then(|terminal| {
            grax_wire::fold_terminal_envelope(terminal).map_err(|error| error.to_string())
        })
}

/// Classify a within-cap HTTP status/body pair against every case in [`ResponseClassification`].
/// Uses only `grax-wire`'s own `decode_response`/`consume_json_response`/`consume_json_failure` --
/// no second DTO decoder, so this function can never disagree with `grax-wire`'s own rules about
/// what a well-formed envelope is.
fn classify_response(status: u16, body: &[u8]) -> ResponseClassification {
    if (300..400).contains(&status) {
        return ResponseClassification::Redirect { status };
    }
    if (200..300).contains(&status) {
        match grax_wire::decode_response(body) {
            Ok(response) => match grax_wire::consume_json_response(response) {
                Ok(outcome) => ResponseClassification::Success(outcome),
                Err(error) => ResponseClassification::Malformed(error.to_string()),
            },
            // A 2xx status whose body doesn't decode as a success envelope is a mismatch ONLY if
            // the alternate (failure) envelope is itself fully well-formed -- decodes AND passes
            // `consume_json_failure`'s own consumer validation. An envelope that merely decodes
            // structurally but fails consumer validation (an unsupported version, a message/code
            // mismatch, etc.) is `Malformed`, never a mismatch: Story 11's own requirement that a
            // malformed envelope is never reclassified as something else, regardless of status.
            Err(decode_error) => match decode_error_response(body) {
                Ok(error_response) => match grax_wire::consume_json_failure(error_response) {
                    Ok(_) => ResponseClassification::StatusBodyMismatch { status },
                    Err(_) => ResponseClassification::Malformed(decode_error.to_string()),
                },
                Err(_) => match decode_terminal_response(body) {
                    Ok(_) => ResponseClassification::StatusBodyMismatch { status },
                    Err(_) => ResponseClassification::Malformed(decode_error.to_string()),
                },
            },
        }
    } else {
        match decode_error_response(body) {
            Ok(response) => match grax_wire::consume_json_failure(response) {
                Ok(failure) => ResponseClassification::ServerFailure(failure),
                Err(error) => ResponseClassification::Malformed(error.to_string()),
            },
            Err(decode_error) => match decode_terminal_response(body) {
                Ok(grax_wire::TerminalFoldOutcome::Failure(failure)) => {
                    ResponseClassification::ServerFailure(failure)
                }
                Ok(grax_wire::TerminalFoldOutcome::Terminal(terminal)) => {
                    ResponseClassification::TerminalReason(terminal)
                }
                // Symmetric with the 2xx branch above: a non-2xx status whose body isn't a
                // well-formed failure or terminal envelope is a mismatch ONLY if the alternate
                // success envelope both decodes AND passes `consume_json_response`.
                Err(_) => match grax_wire::decode_response(body) {
                    Ok(alternate) => match grax_wire::consume_json_response(alternate) {
                        Ok(_) => ResponseClassification::StatusBodyMismatch { status },
                        Err(_) => ResponseClassification::Malformed(decode_error),
                    },
                    Err(_) => ResponseClassification::Malformed(decode_error),
                },
            },
        }
    }
}

/// The real HTTP round trip for a bounded administration `GET` request (Phase 6 Slice 5, sub-slice
/// 5b, Cluster 6): one non-redirected, non-retried request, response capped before it can grow
/// unboundedly. Mirrors `run_statement`'s own connect/write/read prologue but issues `GET <path>` with no
/// body instead of `POST /query`, and returns the raw `(status, body)` pair for
/// `classify_admin_response` to interpret, rather than decoding here -- the three admin methods each
/// decode into a different success DTO, so decoding does not belong in this shared plumbing.
fn run_get(
    url: &str,
    path: &str,
    owner: &RemoteRequestOwner,
) -> Result<(u16, Vec<u8>), BackendError> {
    let host = authority(url).map_err(BackendError::Remote)?;
    let mut stream = connect_with_bounded_timeout(host)
        .map_err(|error| BackendError::Remote(format!("failed to connect to {url}: {error}")))?;
    let cannot_prepare = |error: std::io::Error| {
        BackendError::Remote(format!("failed to prepare the request to {url}: {error}"))
    };
    if owner
        .attach(stream.try_clone().map_err(cannot_prepare)?)
        .is_err()
    {
        return Err(BackendError::Remote(format!(
            "the request to {url} was cancelled; nothing was changed"
        )));
    }
    // One deadline for the whole exchange: a socket timeout would restart with every byte received.
    // The watchdog ends a blocked call the way Ctrl-C does, by shutting the socket down.
    let watched = stream.try_clone().map_err(cannot_prepare)?;
    let bound = admin_timeout_bound();
    let expired = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let (done, waiting) = std::sync::mpsc::channel::<()>();
    let fired = std::sync::Arc::clone(&expired);
    let watchdog = std::thread::Builder::new()
        .name("grax-admin-deadline".into())
        .spawn(move || {
            if waiting.recv_timeout(bound) == Err(std::sync::mpsc::RecvTimeoutError::Timeout) {
                fired.store(true, std::sync::atomic::Ordering::SeqCst);
                let _ = watched.shutdown(std::net::Shutdown::Both);
            }
        })
        .map_err(cannot_prepare)?;
    let response = write_get_request(&mut stream, host, path)
        .map_err(|error| format!("failed to send the request to {url}{path}: {error}"))
        .and_then(|()| {
            read_response(&mut stream, MAX_RESPONSE_BYTES)
                .map_err(|error| format!("failed to read the response from {url}{path}: {error}"))
        });
    drop(done);
    // The watchdog only waits and shuts down a socket, so it has no panic to pass on.
    let _ = watchdog.join();
    response.map_err(|error| {
        BackendError::Remote(if expired.load(std::sync::atomic::Ordering::SeqCst) {
            format!(
                "no complete answer from {url} within {} s; nothing was changed",
                bound.as_secs()
            )
        } else {
            error
        })
    })
}

/// The exhaustive classification of a within-cap HTTP status/body pair for one administration GET
/// endpoint (Phase 6 Slice 5, sub-slice 5b, Cluster 6). Reuses Story 11's own established SHAPE of
/// proof (decode the expected success envelope on 2xx; on non-2xx, decode as a `WireErrorResponse`
/// and validate it via `consume_json_failure`; anything that fails its own decode is `Malformed`,
/// never silently reclassified as something else) -- but generic over the success payload type,
/// since `schema`/`indexes`/`index_job` each have their own distinct success DTO, unlike `POST
/// /query`'s single `WireResponse` envelope covering every outcome kind. A single admin GET endpoint
/// has exactly one legitimate success shape, so there is no analogous "success envelope arrived
/// under a failure status" ambiguity `ResponseClassification::StatusBodyMismatch` exists to catch for
/// the general read case -- a decode failure on either side is simply `Malformed`.
#[derive(Debug, PartialEq)]
enum AdminClassification<T> {
    /// A 2xx status whose body decoded and validated as the expected success DTO.
    Success(T),
    /// A non-2xx status whose body decoded and validated as a well-formed, definitive
    /// [`grax_wire::ConsumerFailure`] -- the server executed, failed, and reported a sanitized error.
    ServerFailure(grax_wire::ConsumerFailure),
    /// The body could not be interpreted as a well-formed envelope of the shape its status promised.
    Malformed(String),
}

fn classify_admin_response<T>(
    status: u16,
    body: &[u8],
    decode: impl FnOnce(&[u8]) -> Result<T, grax_wire::WireError>,
) -> AdminClassification<T> {
    if (200..300).contains(&status) {
        match decode(body) {
            Ok(value) => AdminClassification::Success(value),
            Err(error) => AdminClassification::Malformed(error.to_string()),
        }
    } else {
        match decode_error_response(body) {
            Ok(error_response) => match grax_wire::consume_json_failure(error_response) {
                Ok(failure) => AdminClassification::ServerFailure(failure),
                Err(error) => AdminClassification::Malformed(error.to_string()),
            },
            Err(decode_error) => AdminClassification::Malformed(decode_error),
        }
    }
}

/// Build a [`grax_cli::TablePresentation`] from a decoded statement's wire rows -- a read's own
/// `ConsumerOutcome::Rows`, or (Phase 6 Slice 5, sub-slice 5c, Story 8) a write's own
/// `ConsumerOutcome::Write`; both share this one renderer, since neither carries a "kind" this
/// function needs. There is no existing wire-rows-to-table-text helper (Story 1's
/// `wire_cell_table_text` renders one already-resolved cell at a time); this glues that per-cell
/// renderer into the same table shape 5a's embedded path produces, so both paths share
/// `render_table`'s own final formatting.
fn render_wire_table(
    columns: Vec<String>,
    rows: Vec<Vec<grax_wire::WireCell>>,
    elapsed: std::time::Duration,
    timing: grax_cli::TimingSelection,
) -> Result<ResultText, StatementFailure> {
    let mut presented_rows = Vec::with_capacity(rows.len());
    for row in rows {
        let mut presented_row = Vec::with_capacity(row.len());
        for cell in row {
            let text = grax_cli::wire_cell_table_text(&cell)
                .map_err(|error| StatementFailure::Rendering(grax_cli::RenderError::from(error)))?;
            presented_row.push(grax_cli::PresentedCell { text, wire: cell });
        }
        presented_rows.push(presented_row);
    }
    Ok(ResultText::table(
        grax_cli::TablePresentation {
            columns,
            rows: presented_rows,
            elapsed,
        },
        timing,
    ))
}

/// Used by `execute_idle_statement`'s one unified path (every statement class, since Phase 6 Slice 5,
/// sub-slice 5e, Story 5): renders a decoded outcome in the requested format
/// (`run_statement_with_owner`'s own classification already restricts which shape a given request's
/// response may legally decode to; this function only renders whichever shape survived that
/// classification). `Ddl`/`Committed` are `Write`-mode-only shapes; a `Write`-mode request can decode
/// to `Rows` (an ordinary write's own returned rows, `ConsumerOutcome::Write`), `Ddl`, `Committed`, or
/// `Plan` (a write-class `PROFILE`), while a `Read`-mode request can only decode to `Rows` or `Plan`
/// (an `EXPLAIN`, or a read-class `PROFILE`) -- never `Ddl`/`Committed`. `Plan` itself (Phase 6 Slice
/// 6b, Story 1, widened by Stories 5-7) is narrower still: `run_statement_with_owner` only ever
/// produces it for a read-class `EXPLAIN` (query or DDL) or a `PROFILE` query classified `Read` or
/// `Write` -- never for a classified DDL statement (`is_profile_ddl`, holistic-review finding: DDL has
/// no legitimate success shape at all).
fn render_decoded_outcome(
    decoded: DecodedOutcome,
    presentation: PresentationOptions,
    tap: &crate::ObservationTap,
) -> Result<ResultText, StatementFailure> {
    let PresentationOptions { format, timing } = presentation;
    match decoded {
        DecodedOutcome::Rows((columns, rows, elapsed)) => {
            tap.observe_rows(&columns, &rows);
            match format {
                FormatSelection::Table => render_wire_table(columns, rows, elapsed, timing),
                FormatSelection::Json => grax_cli::render_json(&columns, &rows)
                    .map(ResultText::from)
                    .map_err(|error| StatementFailure::Rendering(error.into())),
                FormatSelection::Ndjson => grax_cli::render_ndjson(&columns, &rows)
                    .map(ResultText::from)
                    .map_err(|error| StatementFailure::Rendering(error.into())),
            }
        }
        DecodedOutcome::Ddl(presentation) => match format {
            FormatSelection::Table => Ok(grax_cli::render_ddl_table(&presentation).into()),
            FormatSelection::Json => grax_cli::render_ddl_json(&presentation)
                .map(ResultText::from)
                .map_err(|error| StatementFailure::Rendering(error.into())),
            FormatSelection::Ndjson => grax_cli::render_ddl_ndjson(&presentation)
                .map(ResultText::from)
                .map_err(|error| StatementFailure::Rendering(error.into())),
        },
        DecodedOutcome::Committed => match format {
            FormatSelection::Table => Ok(grax_cli::render_committed_table().into()),
            FormatSelection::Json => grax_cli::render_committed_json()
                .map(ResultText::from)
                .map_err(|error| StatementFailure::Rendering(error.into())),
            FormatSelection::Ndjson => grax_cli::render_committed_ndjson()
                .map(ResultText::from)
                .map_err(|error| StatementFailure::Rendering(error.into())),
        },
        DecodedOutcome::Plan((plan, elapsed, kind)) => match format {
            FormatSelection::Table => {
                let summary = (timing == grax_cli::TimingSelection::On)
                    .then_some(grax_cli::PlanSummary { kind, elapsed });
                Ok(grax_cli::render_plan_table_timed(&plan, summary).into())
            }
            FormatSelection::Json => grax_cli::render_plan_json(&plan)
                .map(ResultText::from)
                .map_err(|error| StatementFailure::Rendering(error.into())),
            FormatSelection::Ndjson => grax_cli::render_plan_ndjson(&plan)
                .map(ResultText::from)
                .map_err(|error| StatementFailure::Rendering(error.into())),
        },
    }
}

impl Backend for RemoteBackend {
    fn interrupt_admin_through(&self, control: &ControlRegistry) {
        self.control.get_or_init(|| control.clone());
    }

    fn execute_idle_statement(
        &self,
        executable: String,
        _cancel: CancellationToken,
        control: &ControlRegistry,
        generation: Generation,
        presentation: PresentationOptions,
        tap: crate::ObservationTap,
    ) -> std::thread::JoinHandle<WorkerOutcome> {
        let url = self.url.clone();
        let control = control.clone();
        crate::spawn_statement_thread(move || {
            // Phase 6 Slice 5, sub-slice 5e, Story 5: every statement class -- `Read`, `Write`, and
            // `Ddl` alike -- now registers a `RemoteRequestOwner` and flows through the same
            // cancellable path. Story 4b's own temporary reads-only branch (which routed `Write`/`Ddl`
            // through the plain, never-cancellable `run_statement`) is deleted whole, not generalized.
            let is_mutation = request_mode(&executable) == grax_wire::WireExecutionMode::Write;

            let owner = std::sync::Arc::new(RemoteRequestOwner::new(RequestAttempt::new()));
            // Story 13's drop probe: published before registration so a cleanup test can observe this
            // exact owner's eventual drop (see `publish_owner_weak_for_test`).
            #[cfg(test)]
            publish_owner_weak_for_test(std::sync::Arc::downgrade(&owner));
            // Register `owner` as this generation's cancellation action, swapping out the generic
            // token `publish_pending` installed. A rejection means a SIGINT already claimed
            // `TerminalCancelled` in the publish-to-spawn gap: `owner` was never registered (nothing
            // will ever call its `cancel()`), so it is simply dropped, and no HTTP request is ever
            // attempted for an already-doomed generation.
            //
            // Phase 6 Slice 5, sub-slice 5e, Story 9 (AC4): the two statement classes must report
            // that differently, for the same reason the post-handoff `Err` arm below already
            // distinguishes them. A READ keeps the bare `CancellationWon`: the user pressed Ctrl-C
            // and there is no durable question left to answer, so `main.rs` deliberately prints
            // nothing. A MUTATION cannot be left silent -- nothing was dispatched (no socket was
            // ever opened on this path), so the truthful, reportable answer is
            // `DefinitelyNotApplied`, and AC4 requires it be REPORTED, not merely be true. Before
            // this story that arm returned `CancellationWon` unconditionally, which meant cancelling
            // a remote `CREATE` in this window told the user neither "not applied" nor "outcome
            // unknown" -- exactly the silent-generic-cancellation outcome the comment block below
            // says must never happen to a classified mutation. Reconciliation mirrors that arm too:
            // authoritatively, which Story 2 generalized to be permitted from `TerminalCancelled`,
            // so the mutation's own classification wins over the registry's cancellation claim.
            let displaced = match control.begin_running_with_replacement(
                generation,
                std::sync::Arc::clone(&owner) as std::sync::Arc<dyn CancelAction>,
            ) {
                Ok(displaced) => displaced,
                Err(_unused_owner) => {
                    if !is_mutation {
                        return WorkerOutcome::CancellationWon;
                    }
                    return if control.publish_terminal_authoritative(generation) {
                        WorkerOutcome::Failed(StatementDiagnostic {
                            failure: pre_dispatch_failure(
                                grax_wire::WireExecutionMode::Write,
                                "cancelled before dispatch (the statement's generation was already \
                                 cancelled when its worker started, so no request was ever sent)"
                                    .to_string(),
                            ),
                            source: executable,
                            // No request was ever sent -- no round-trip elapsed to carry, and none
                            // is ever consulted for this case (never a partial-plan variant).
                            elapsed: std::time::Duration::ZERO,
                        })
                    } else {
                        WorkerOutcome::CancellationWon
                    };
                }
            };
            drop(displaced);

            let outcome = run_statement_with_owner(&url, &executable, &owner)
                .and_then(|decoded| render_decoded_outcome(decoded, presentation, &tap));
            // The read-race policy Story 4b legislates: a successful, fully-decoded result must render
            // even if the registry already claimed `TerminalCancelled` (the SAME "a definitive result
            // outranks a late cancellation" precedent Story 2 already established for durable embedded
            // writes), so success reconciles via the authoritative override for every statement class.
            // An ordinary READ failure (including one directly caused by `owner.cancel()`'s own socket
            // shutdown) must never override a cancellation claim -- reads have no durability stake, so
            // it reconciles via the plain, non-overriding claim, exactly as Story 4b already shipped.
            // A MUTATION failure (Story 5) is different: `DefinitelyNotApplied`, `OutcomeUnknown`, and
            // a definitive server failure are themselves the truthful, reportable answer -- the
            // `RequestAttempt`-level race already decided the correct classification, and a `Ctrl-C`
            // claim at the `ControlRegistry` level must never silently replace it with a generic
            // `CancellationWon`. So a mutation's `Err` arm also uses the authoritative override.
            match outcome {
                Ok(rendered) => {
                    #[cfg(test)]
                    fire_before_authoritative_publish_hook_for_test();
                    if control.publish_terminal_authoritative(generation) {
                        // No remote diagnostic decoding exists yet (sub-slice 2d's job) -- an empty
                        // collection here is a real, not-yet-implemented absence, never a lossy drop.
                        WorkerOutcome::Rendered(RenderedStatement::new(rendered))
                    } else {
                        WorkerOutcome::CancellationWon
                    }
                }
                Err(failure) => {
                    let won = if is_mutation {
                        control.publish_terminal_authoritative(generation)
                    } else {
                        control.publish_terminal(generation)
                    };
                    if won {
                        WorkerOutcome::Failed(StatementDiagnostic {
                            failure,
                            source: executable,
                            // A remote failure's own elapsed (if any) already travels on the
                            // `StatementFailure` value itself (`RemotePartialProfile`/
                            // `DefinitiveServer`, both widened by this pass) -- `StatementDiagnostic
                            // .elapsed` is consulted only for the embedded `Execution` variant, so
                            // this placeholder is never read for a remote failure.
                            elapsed: std::time::Duration::ZERO,
                        })
                    } else {
                        WorkerOutcome::CancellationWon
                    }
                }
            }
        })
    }

    fn begin_transaction(&self) -> Result<(), BackendError> {
        Err(self.unsupported("starting a transaction"))
    }

    fn transaction_is_active(&self) -> bool {
        false
    }

    fn transaction_capable(&self) -> bool {
        false
    }

    fn commit_transaction(&self) -> Result<(), BackendError> {
        Err(self.unsupported("committing a transaction"))
    }

    fn rollback_transaction(&self) {}

    fn admit_statement(&self, _executable: &str) -> Result<(), String> {
        Ok(())
    }

    fn execute_active_statement(
        &self,
        _executable: &str,
        _cancel: &CancellationToken,
        _presentation: PresentationOptions,
        _tap: &crate::ObservationTap,
    ) -> Result<RenderedStatement, StatementFailure> {
        Err(StatementFailure::Execution(grax::Error::Unsupported(
            "statement execution over a remote connection",
        )))
    }

    fn schema(&self) -> Result<WireSchemaResponse, BackendError> {
        let (status, body) = self.admin_get("/schema")?;
        match classify_admin_response(status, &body, grax_wire::decode_schema_response) {
            AdminClassification::Success(schema) => Ok(schema),
            AdminClassification::ServerFailure(failure) => Err(BackendError::Remote(format!(
                "request to {} failed: {} ({:?})",
                self.url, failure.message, failure.code
            ))),
            AdminClassification::Malformed(reason) => Err(BackendError::Remote(format!(
                "response from {} could not be interpreted: {reason}",
                self.url
            ))),
        }
    }

    fn indexes(&self) -> Result<WireIndexList, BackendError> {
        let (status, body) = self.admin_get("/indexes")?;
        match classify_admin_response(status, &body, grax_wire::decode_index_list) {
            AdminClassification::Success(indexes) => Ok(indexes),
            AdminClassification::ServerFailure(failure) => Err(BackendError::Remote(format!(
                "request to {} failed: {} ({:?})",
                self.url, failure.message, failure.code
            ))),
            AdminClassification::Malformed(reason) => Err(BackendError::Remote(format!(
                "response from {} could not be interpreted: {reason}",
                self.url
            ))),
        }
    }

    fn index_job(&self, job_id: u32) -> Result<Option<WireIndexJob>, BackendError> {
        let (status, body) = self.admin_get(&format!("/index-jobs/{job_id}"))?;
        match classify_admin_response(status, &body, grax_wire::decode_index_job) {
            AdminClassification::Success(job) => Ok(Some(job)),
            // Only a definitive, well-formed `IndexJobNotFound` failure maps to `Ok(None)` --
            // matching the `Backend` trait's own `Option<WireIndexJob>` contract for "no such job"
            // (Story 19's own explicit "map only a definitive well-formed IndexJobNotFound response"
            // wording). Any other well-formed failure code is still a genuine `Err`.
            AdminClassification::ServerFailure(failure)
                if failure.code == grax_wire::WireErrorCode::IndexJobNotFound =>
            {
                Ok(None)
            }
            AdminClassification::ServerFailure(failure) => Err(BackendError::Remote(format!(
                "request to {} failed: {} ({:?})",
                self.url, failure.message, failure.code
            ))),
            AdminClassification::Malformed(reason) => Err(BackendError::Remote(format!(
                "response from {} could not be interpreted: {reason}",
                self.url
            ))),
        }
    }

    fn shutdown(&self) -> Result<(), BackendError> {
        Ok(())
    }
}

/// Phase 6 Slice 5, sub-slice 5e, Story 16 (**completes AC8**): the cancellation mechanism's own
/// primitives genuinely cross threads -- the SIGINT-handler thread invokes `cancel()` on the very
/// `Arc<dyn CancelAction>` the remote worker thread is racing -- so a regression that made any of them
/// non-`Send`/`Sync`/`'static` must fail the BUILD here, in every profile, rather than at some first
/// use site. Follows the idiom already established at `grax-server`'s `lifecycle.rs`/`http.rs`/`grpc.rs`.
///
/// The three subjects are not equally informative, and the difference is worth stating:
/// - `RequestAttempt` and `RemoteRequestOwner` have **no explicit thread-safety impl** -- theirs is
///   derived structurally from their fields (`AtomicU8`; `Mutex<ClonedStreamSlot>` + `AtomicUsize`).
///   These two assertions are therefore real structural checks: introducing an `Rc`, a `Cell`, or a raw
///   pointer into either type breaks the build right here.
/// - `Arc<dyn CancelAction>` is `Send + Sync` because `CancelAction` *declares* `: Send + Sync`
///   (`statement_control.rs`). That assertion locks the declaration rather than discovering anything --
///   which is precisely its value: dropping either supertrait, which would otherwise be a quiet
///   one-line edit in another module, fails here instead.
const _: fn() = || {
    fn assert_send_sync_static<T: Send + Sync + 'static>() {}
    assert_send_sync_static::<RequestAttempt>();
    assert_send_sync_static::<RemoteRequestOwner>();
    assert_send_sync_static::<std::sync::Arc<dyn crate::statement_control::CancelAction>>();
};

#[cfg(test)]
mod tests {
    /// A fresh no-op observation tap for tests with no observation-behavior of their own to assert
    /// (Phase 6 Slice 7, sub-slice 7a, Story 4).
    fn discard_tap() -> grax_cli::ObservationTap {
        grax_cli::ObservationTap::new(grax_cli::DiscardObservation)
    }

    /// A local capturing [`crate::OutputSink`] so this module's own tests drive the shared
    /// dispatcher without real stdio (Phase 6 Slice 7, sub-slice 7a, Story 1a).
    #[derive(Default)]
    struct TestOutput {
        out: String,
        err: String,
    }

    impl crate::OutputSink for TestOutput {
        fn write_line_out(&mut self, text: &str) -> std::io::Result<()> {
            self.out.push_str(text);
            self.out.push('\n');
            Ok(())
        }

        fn write_line_err(&mut self, text: &str) {
            self.err.push_str(text);
            self.err.push('\n');
        }

        fn write_err_raw(&mut self, text: &str) {
            self.err.push_str(text);
        }
    }
    use super::{
        authority, build_request, classify_response, connect_candidates_within,
        connect_with_bounded_timeout, connect_with_bounded_timeout_via,
        inject_pre_dispatch_fault_for_test, read_response, render_decoded_outcome,
        resolve_socket_addr_literal, resolve_within, run_get, run_statement,
        run_statement_with_owner, set_after_first_body_byte_hook_for_test,
        set_after_first_body_byte_hook_for_test_cross_thread,
        set_before_authoritative_publish_hook_for_test,
        set_before_cancel_abandonment_hook_for_test,
        set_before_complete_receipt_claim_hook_for_test,
        set_before_complete_receipt_return_hook_for_test, set_before_mark_dispatched_hook_for_test,
        set_before_read_response_hook_for_test, set_connect_timeout_override_for_test,
        set_query_handle_entropy_for_test, take_owner_weak_for_test, write_request, DecodedOutcome,
        ReceiptError, RemoteBackend, RemoteRequestOwner, RequestAttempt, ResponseClassification,
        TerminalWinner, TestHookGuard, CONNECT_TIMEOUT, DISPATCHED, LIVE_RESOLVERS, LOCAL_ONLY,
        MAX_LIVE_RESOLVERS, MAX_RESPONSE_BYTES, QUERY_HANDLE_BYTES,
        TERMINAL_ABANDONED_AFTER_DISPATCH, TERMINAL_ABANDONED_BEFORE_DISPATCH,
        TERMINAL_COMPLETE_RECEIPT, TERMINAL_WORKER_COMPLETION,
    };
    use crate::backend::{Backend, BackendError, RenderedStatement};
    use crate::embedded_backend::WorkerOutcome;
    use crate::shell_state::{PersistentShellState, ShellSession};
    use crate::statement_control::CancelAction;
    use crate::statement_control::ControlRegistry;
    use crate::{
        dispatch_line, LeaveReason, LineOutcome, PresentationOptions, RecoverableFailure,
        RemoteMutationFailure, SourceContext, StatementFailure,
    };
    use grax_cli::TimingSelection;

    fn remote() -> RemoteBackend {
        RemoteBackend::new("http://example.invalid:9999".to_string()).unwrap()
    }

    /// Phase 6 Slice 5, sub-slice 5c, Story 5 (AC1): `build_request` selects `Read` for a read
    /// statement, `Write` for both a direct write and direct DDL, and `Write` for both index-sugar
    /// forms' own exact synthesized literal text -- the same fixture strings
    /// `admit_statement_admits_every_statement_including_writes_ddl_sugar_and_unparseable_text` below
    /// uses, unmodified.
    #[test]
    fn build_request_selects_write_for_every_mutation_shape_and_read_otherwise() {
        assert_eq!(
            build_request("RETURN 1").unwrap().mode,
            grax_wire::WireExecutionMode::Read
        );
        assert_eq!(
            build_request("CREATE (n:Person) RETURN n").unwrap().mode,
            grax_wire::WireExecutionMode::Write
        );
        assert_eq!(
            build_request("CREATE INDEX ON :Person(name)").unwrap().mode,
            grax_wire::WireExecutionMode::Write
        );
        assert_eq!(
            build_request("DROP INDEX ON :Person(name)").unwrap().mode,
            grax_wire::WireExecutionMode::Write
        );
    }

    /// Phase 6 Slice 5, sub-slice 5c, Story 5 (AC1): a statement `grax_query::parse_statement`
    /// cannot parse at all conservatively falls back to `Read` -- `build_request` only ever selects
    /// `Write` when it can PROVE the statement is a mutation; anything else defers to the server's own
    /// definitive diagnosis.
    #[test]
    fn build_request_falls_back_to_read_for_unparseable_input() {
        assert_eq!(
            build_request("this is not a valid statement at all @#$%")
                .unwrap()
                .mode,
            grax_wire::WireExecutionMode::Read
        );
    }

    /// Phase 6 Slice 5, sub-slice 5c, Story 5 (AC1): every built request is current-version,
    /// empty-parameter, and JSON-framed -- the exact shape `run_statement`'s own already-live
    /// production request always used, now produced by the shared builder for every statement class.
    #[test]
    fn build_request_produces_the_exact_current_version_empty_params_json_framed_shape() {
        let request = build_request("RETURN 1").unwrap();
        assert_eq!(request.format_version, grax_wire::WireVersion::CURRENT);
        assert!(request.params.is_empty());
        assert_eq!(request.framing, grax_wire::WireFramingPreference::Json);
    }

    #[test]
    fn build_request_supplies_query_handle_and_no_product_deadline() {
        let request = build_request("RETURN 1").unwrap();
        let json = serde_json::to_value(&request).expect("WireRequest always serializes");
        let keys: std::collections::BTreeSet<&str> = json
            .as_object()
            .expect("a JSON object")
            .keys()
            .map(String::as_str)
            .collect();
        assert_eq!(
            keys,
            std::collections::BTreeSet::from([
                "query_handle",
                "requested_deadline",
                "statement",
                "params",
                "mode",
                "framing",
                "format_version",
            ]),
            "the final request shape carries handle and optional deadline"
        );
        assert!(request.requested_deadline.is_none());
        assert_eq!(json["requested_deadline"], serde_json::Value::Null);
    }

    #[test]
    fn cli_entropy_failure_prevents_dispatch_and_is_never_outcome_unknown() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind loopback listener");
        listener
            .set_nonblocking(true)
            .expect("set listener nonblocking");
        let url = format!("http://{}/v1/query", listener.local_addr().unwrap());

        set_query_handle_entropy_for_test(Err(()));
        let result = run_statement(&url, "CREATE (n)");

        assert!(matches!(
            result,
            Err(StatementFailure::RemoteMutation(
                RemoteMutationFailure::DefinitelyNotApplied(_)
            ))
        ));
        assert!(
            matches!(listener.accept(), Err(error) if error.kind() == std::io::ErrorKind::WouldBlock),
            "entropy failure must occur before connecting or writing any request bytes"
        );

        set_query_handle_entropy_for_test(Ok([0; QUERY_HANDLE_BYTES]));
        assert_eq!(
            build_request("RETURN 1")
                .expect("injected entropy succeeds")
                .query_handle
                .as_str(),
            "AAAAAAAAAAAAAAAAAAAAAA"
        );
    }

    /// Phase 6 Slice 5, sub-slice 5c, Story 17 (AC1): `admit_statement` now admits every statement
    /// unconditionally -- a read, a direct write, a direct DDL statement, both index-DDL sugar forms'
    /// own exact synthesized literal text, and an unparseable statement all return `Ok(())`. Renamed
    /// and widened from the pre-Story-17
    /// `admit_statement_admits_read_and_rejects_write_and_ddl_including_both_sugar_forms`, which
    /// proved the now-removed rejection behavior this story eliminates.
    #[test]
    fn admit_statement_admits_every_statement_including_writes_ddl_sugar_and_unparseable_text() {
        let backend = remote();

        assert_eq!(backend.admit_statement("RETURN 1"), Ok(()));
        assert_eq!(
            backend.admit_statement("CREATE (n:Person) RETURN n"),
            Ok(())
        );
        assert_eq!(
            backend.admit_statement("CREATE INDEX ON :Person(name)"),
            Ok(())
        );
        assert_eq!(
            backend.admit_statement("DROP INDEX ON :Person(name)"),
            Ok(())
        );
        assert_eq!(
            backend.admit_statement("this is not grax syntax :::"),
            Ok(())
        );
    }

    #[test]
    fn transaction_methods_report_unsupported_or_absent_without_panicking() {
        let backend = remote();

        assert!(!backend.transaction_capable());
        assert!(!backend.transaction_is_active());
        backend.rollback_transaction(); // must not panic

        let begin_err = backend.begin_transaction().unwrap_err();
        assert!(matches!(begin_err, BackendError::Unsupported(ref message)
            if message.contains("starting a transaction")
                && message.contains("http://example.invalid:9999")));

        let commit_err = backend.commit_transaction().unwrap_err();
        assert!(matches!(commit_err, BackendError::Unsupported(ref message)
            if message.contains("committing a transaction")));
    }

    #[test]
    fn administration_methods_report_a_remote_failure_without_panicking() {
        // `remote()`'s own URL (`example.invalid`, RFC 2606-reserved to never resolve) has nothing
        // listening -- Phase 6 Slice 5, sub-slice 5b, Cluster 6 landed real production GET requests
        // for all three administration methods, so a connection failure now surfaces as
        // `BackendError::Remote`, not the pre-Cluster-6 `Unsupported` placeholder.
        let backend = remote();

        let schema_err = backend.schema().unwrap_err();
        assert!(matches!(schema_err, BackendError::Remote(_)));

        let indexes_err = backend.indexes().unwrap_err();
        assert!(matches!(indexes_err, BackendError::Remote(_)));

        let index_job_err = backend.index_job(1).unwrap_err();
        assert!(matches!(index_job_err, BackendError::Remote(_)));
    }

    #[test]
    fn shutdown_is_a_clean_no_op() {
        assert!(remote().shutdown().is_ok());
    }

    /// Phase 6b Slice 4, sub-slice 4i, Story 2: `RemoteBackend` inherits `Backend`'s default
    /// `execute_unwind_rows` unmodified -- the exact fixed, payload-free `BackendError::Unsupported`
    /// message (never the row values or consumer clause, even when they look secret), returned
    /// before any worker is spawned or connection attempted. `LoopbackServer::start_as_trap` is the
    /// one constructor that can positively prove ZERO connections (it polls a bounded window and
    /// terminates even if never visited -- every blocking-accept constructor would instead hang in
    /// `Drop`'s own join for a call that, by contract, never dials at all).
    #[test]
    fn default_execute_unwind_rows_is_unsupported_before_any_worker_or_network_activity() {
        let server = LoopbackServer::start_as_trap();
        let accepted = server.accepted_connections_handle();
        let backend = RemoteBackend::new(server.url.clone()).unwrap();

        let control = ControlRegistry::new();
        let (generation, cancel) = control.publish_pending();
        let result = backend.execute_unwind_rows(
            vec![grax_core::Value::Str("TOP-SECRET-ROW-VALUE".to_string())],
            "CREATE (:Person {key: r, note: 'TOP-SECRET-CLAUSE'})".to_string(),
            cancel,
            &control,
            generation,
            PresentationOptions::new(crate::FormatSelection::Table),
            discard_tap(),
        );
        match result {
            Err(BackendError::Unsupported(message)) => {
                assert_eq!(
                    message, "this backend does not provide row-list UNWIND convenience execution",
                    "the exact fixed message must not vary, and must not echo the row payload or \
                     consumer clause"
                );
                assert!(
                    !message.contains("SECRET"),
                    "the message must never carry a row value or consumer-clause fragment"
                );
            }
            other => panic!("expected the default Unsupported outcome, got {other:?}"),
        }

        // Read the count only AFTER `no_request_was_received` has joined the handler, so the trap's
        // full polling window has genuinely elapsed rather than being sampled before it started.
        server.no_request_was_received();
        assert_eq!(
            accepted.load(std::sync::atomic::Ordering::SeqCst),
            0,
            "the default implementation must never open a connection at all"
        );
    }

    /// One request/response recorded by [`LoopbackServer`].
    struct RecordedRequest {
        method: String,
        path: String,
        body: Vec<u8>,
        /// The `Connection` header's own trimmed value, if present (Phase 6 Slice 5, sub-slice 5c,
        /// Story 18) -- every production request sends `Connection: close` (`write_request`); this
        /// lets a test assert that directly instead of assuming it.
        connection_header: Option<String>,
    }

    /// A minimal loopback HTTP/1.1 server, so `RemoteBackend`'s own request/decode/render behavior can
    /// be proven without a real `grax-server` instance -- this story proves the *client's* own
    /// behavior, not server correctness. Every constructor accepts one initial connection and
    /// *attempts* to record its request (via `read_http_request`, which yields `None` -- recording
    /// nothing -- on immediate EOF with zero bytes, exactly the scenario
    /// [`LoopbackServer::no_request_was_received`] covers); a request is only actually recorded if the
    /// client sends one. What happens next varies by constructor and by design --
    /// [`LoopbackServer::start`] replies with the configured status line and body via
    /// `write_http_response`, [`LoopbackServer::start_with_raw_response`] writes
    /// deliberately unframed raw bytes instead, and [`LoopbackServer::start_and_hang`]/
    /// [`LoopbackServer::start_and_close_immediately`] never reply at all (a genuine hang or an
    /// immediate close, respectively). Every constructor above accepts exactly that one connection and
    /// nothing more. [`LoopbackServer::start_counting`] and
    /// [`LoopbackServer::start_counting_and_close_immediately`] are the two exceptions: each behaves
    /// like its own non-counting counterpart (`start`/`start_and_close_immediately` respectively), but
    /// its handler thread then additionally keeps polling for a bounded window afterward, so it may
    /// accept a second (or further) connection during that window -- which is precisely the point:
    /// each alone can positively prove a would-be second connection never arrived (Phase 6 Slice 5,
    /// sub-slice 5c, Stories 7 and 12's own "no second connection" proofs), because it actually keeps
    /// listening long enough to notice one. `accepted` counts every connection ever accepted by any
    /// constructor (not just the first) -- populated by every constructor, so the field is never
    /// misleadingly always-zero.
    struct LoopbackServer {
        url: String,
        request: std::sync::mpsc::Receiver<RecordedRequest>,
        handle: Option<std::thread::JoinHandle<()>>,
        accepted: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    }

    impl LoopbackServer {
        /// Accepts one connection, records its request, and replies with the configured status line
        /// and body via `write_http_response`.
        fn start(status_line: &'static str, response_body: Vec<u8>) -> Self {
            let listener =
                std::net::TcpListener::bind("127.0.0.1:0").expect("bind loopback listener");
            let addr = listener.local_addr().expect("read loopback local addr");
            let (tx, rx) = std::sync::mpsc::channel();
            let accepted = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let accepted_thread = std::sync::Arc::clone(&accepted);
            let handle = std::thread::spawn(move || {
                let Ok((mut stream, _)) = listener.accept() else {
                    return;
                };
                accepted_thread.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                if let Some(request) = read_http_request(&mut stream) {
                    let _ = tx.send(request);
                }
                let _ = write_http_response(&mut stream, status_line, &response_body);
            });
            Self {
                url: format!("http://{addr}"),
                request: rx,
                handle: Some(handle),
                accepted,
            }
        }

        /// How long [`LoopbackServer::start_counting`] keeps polling for an additional connection
        /// after responding to the first one -- generous relative to `run_statement`'s own fully
        /// synchronous, single-`connect()`-call round trip (which returns to its caller well within
        /// this window on any local loopback connection), so a genuine retry attempted immediately
        /// after the first response is reliably observed rather than raced.
        const EXTRA_ACCEPT_WINDOW: std::time::Duration = std::time::Duration::from_millis(200);

        /// Polls `listener` (already set non-blocking) for [`LoopbackServer::EXTRA_ACCEPT_WINDOW`],
        /// incrementing `accepted` for every surplus connection observed (immediately dropping it,
        /// never answering it), plus one final drain -- the shared "no hidden retries" observation
        /// window every counting-style constructor uses after serving its own primary exchange(s).
        /// Extracted (post-sub-slice-5c holistic review) after this exact ~15-line loop was found
        /// duplicated verbatim across four separate constructors: a real drift risk, since a future
        /// fix to this window's own logic in one copy and not the others would silently reintroduce
        /// the very bug this window exists to catch. [`LoopbackServer::start_as_trap`] does not use
        /// this helper: unlike every other constructor, its own window loop also forwards each
        /// accepted connection's request onto the channel (a trap must still be able to report what
        /// connected to it), not just count and drop it.
        fn drain_extra_accepts(
            listener: &std::net::TcpListener,
            accepted: &std::sync::Arc<std::sync::atomic::AtomicUsize>,
        ) {
            listener
                .set_nonblocking(true)
                .expect("set loopback listener non-blocking for the extra accept window");
            let deadline = std::time::Instant::now() + Self::EXTRA_ACCEPT_WINDOW;
            while std::time::Instant::now() < deadline {
                if let Ok((extra, _)) = listener.accept() {
                    accepted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    drop(extra);
                }
                std::thread::sleep(std::time::Duration::from_millis(10));
            }
            // Final drain: a connection arriving during the loop's last `sleep` (after its final
            // in-window `accept()` but before `deadline`) would otherwise go uncounted.
            if let Ok((extra, _)) = listener.accept() {
                accepted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                drop(extra);
            }
        }

        /// Like [`LoopbackServer::start`], but the handler thread keeps polling (non-blocking) for
        /// [`LoopbackServer::EXTRA_ACCEPT_WINDOW`] after writing the first response, counting any
        /// further connection accepted in that window -- so
        /// [`LoopbackServer::accepted_connections_handle`] is a genuine runtime proof that no retry
        /// connection was ever attempted, not merely an inference from `run_statement`'s own single,
        /// un-looped `connect()` call site (Phase 6 Slice 5, sub-slice 5c, Story 7, round-1 review
        /// finding). Round-2 review finding: the polling loop's own deadline check runs *before* each
        /// iteration's `sleep`, so a connection arriving during the final sleep -- after the last
        /// in-window `accept()` but before the deadline elapses -- would exit the loop uncounted; one
        /// final non-blocking `accept()` after the loop closes that gap.
        fn start_counting(status_line: &'static str, response_body: Vec<u8>) -> Self {
            let listener =
                std::net::TcpListener::bind("127.0.0.1:0").expect("bind loopback listener");
            let addr = listener.local_addr().expect("read loopback local addr");
            let (tx, rx) = std::sync::mpsc::channel();
            let accepted = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let accepted_thread = std::sync::Arc::clone(&accepted);
            let handle = std::thread::spawn(move || {
                let Ok((mut stream, _)) = listener.accept() else {
                    return;
                };
                accepted_thread.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                if let Some(request) = read_http_request(&mut stream) {
                    let _ = tx.send(request);
                }
                let _ = write_http_response(&mut stream, status_line, &response_body);
                drop(stream);

                Self::drain_extra_accepts(&listener, &accepted_thread);
            });
            Self {
                url: format!("http://{addr}"),
                request: rx,
                handle: Some(handle),
                accepted,
            }
        }

        /// A cheap, cloned handle onto the running total of accepted connections -- since
        /// [`LoopbackServer::recorded_request`] consumes `self` (joining the handler thread as part
        /// of doing so), a caller must clone this handle *before* calling `recorded_request`, then
        /// read it afterward: only then has [`LoopbackServer::start_counting`]'s full
        /// [`LoopbackServer::EXTRA_ACCEPT_WINDOW`] polling window actually elapsed, making the count a
        /// genuine "no retry" proof rather than a snapshot taken before the window even started.
        fn accepted_connections_handle(&self) -> std::sync::Arc<std::sync::atomic::AtomicUsize> {
            std::sync::Arc::clone(&self.accepted)
        }

        /// Accepts one connection, records its request, then deliberately never responds -- for
        /// proving an in-flight read can be aborted (Phase 6 Slice 5, sub-slice 5b, Story 9). The
        /// handler thread's own subsequent blocking read (ignored beyond letting it observe EOF/an
        /// error) is what lets it notice the client side closing the connection and exit, rather than
        /// hanging forever with nothing left to do.
        fn start_and_hang() -> Self {
            let listener =
                std::net::TcpListener::bind("127.0.0.1:0").expect("bind loopback listener");
            let addr = listener.local_addr().expect("read loopback local addr");
            let (tx, rx) = std::sync::mpsc::channel();
            let accepted = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let accepted_thread = std::sync::Arc::clone(&accepted);
            let handle = std::thread::spawn(move || {
                let Ok((mut stream, _)) = listener.accept() else {
                    return;
                };
                accepted_thread.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                if let Some(request) = read_http_request(&mut stream) {
                    let _ = tx.send(request);
                }
                // Never call `write_http_response`. Block on a further read instead: this returns
                // (an error or `Ok(0)`) once the client side closes, letting this thread -- and thus
                // `recorded_request`'s own `join` -- complete instead of hanging indefinitely.
                use std::io::Read as _;
                let mut probe = [0u8; 1];
                let _ = stream.read(&mut probe);
            });
            Self {
                url: format!("http://{addr}"),
                request: rx,
                handle: Some(handle),
                accepted,
            }
        }

        /// Like [`LoopbackServer::start_and_hang`], but first writes `raw_prefix` (expected to be a
        /// complete, valid status line plus headers -- including a `Content-Length` declaring MORE
        /// bytes than `raw_prefix` itself actually carries in its body portion -- so a client's own
        /// `read_response` call has already fully parsed the headers and is genuinely blocked inside
        /// `read_exact` waiting for the remaining, never-sent body bytes) before hanging exactly as
        /// `start_and_hang` does. Phase 6 Slice 5, sub-slice 5e, Story 3 (round-1 review finding): this
        /// exists specifically to let a test land a client-initiated abort while decode is genuinely
        /// in progress mid-body, not merely mid-header or before any bytes were ever sent.
        fn start_with_raw_prefix_then_hang(raw_prefix: &'static [u8]) -> Self {
            let listener =
                std::net::TcpListener::bind("127.0.0.1:0").expect("bind loopback listener");
            let addr = listener.local_addr().expect("read loopback local addr");
            let (tx, rx) = std::sync::mpsc::channel();
            let accepted = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let accepted_thread = std::sync::Arc::clone(&accepted);
            let handle = std::thread::spawn(move || {
                let Ok((mut stream, _)) = listener.accept() else {
                    return;
                };
                accepted_thread.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                if let Some(request) = read_http_request(&mut stream) {
                    let _ = tx.send(request);
                }
                use std::io::Write as _;
                // Round-2 review finding: an ignored write/flush failure here would let the fixture
                // silently degrade into "the server never even sent the headers," which would let a
                // caller's abort land during header parsing rather than body decode and still produce
                // the same `Transport` error -- a false-positive path this fixture must not permit.
                stream
                    .write_all(raw_prefix)
                    .expect("write the raw prefix to the client");
                stream.flush().expect("flush the raw prefix to the client");
                // Never send the rest of the declared body, and never close. Block on a further read
                // instead, exactly like `start_and_hang` -- this returns once the client side closes
                // (or, for this fixture's own purpose, once a client-initiated `shutdown()` on a
                // cloned handle unblocks it).
                use std::io::Read as _;
                let mut probe = [0u8; 1];
                let _ = stream.read(&mut probe);
            });
            Self {
                url: format!("http://{addr}"),
                request: rx,
                handle: Some(handle),
                accepted,
            }
        }

        /// Accepts one connection, records its request, then closes the connection immediately
        /// without writing any response -- a genuine transport/protocol failure for the client to
        /// observe (Phase 6 Slice 5, sub-slice 5b, Story 8's own "timeout/error classification"
        /// scenario), distinct from [`LoopbackServer::start_and_hang`]'s indefinite hang.
        fn start_and_close_immediately() -> Self {
            let listener =
                std::net::TcpListener::bind("127.0.0.1:0").expect("bind loopback listener");
            let addr = listener.local_addr().expect("read loopback local addr");
            let (tx, rx) = std::sync::mpsc::channel();
            let accepted = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let accepted_thread = std::sync::Arc::clone(&accepted);
            let handle = std::thread::spawn(move || {
                let Ok((mut stream, _)) = listener.accept() else {
                    return;
                };
                accepted_thread.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                if let Some(request) = read_http_request(&mut stream) {
                    let _ = tx.send(request);
                }
                // `stream` drops here, closing the connection with no response written at all.
            });
            Self {
                url: format!("http://{addr}"),
                request: rx,
                handle: Some(handle),
                accepted,
            }
        }

        /// Like [`LoopbackServer::start_and_close_immediately`], but -- like
        /// [`LoopbackServer::start_counting`] -- the handler thread keeps polling (non-blocking) for
        /// [`LoopbackServer::EXTRA_ACCEPT_WINDOW`] after closing, so
        /// [`LoopbackServer::accepted_connections_handle`] is a genuine "no retry" proof rather than
        /// an inference (Phase 6 Slice 5, sub-slice 5c, Story 12).
        fn start_counting_and_close_immediately() -> Self {
            let listener =
                std::net::TcpListener::bind("127.0.0.1:0").expect("bind loopback listener");
            let addr = listener.local_addr().expect("read loopback local addr");
            let (tx, rx) = std::sync::mpsc::channel();
            let accepted = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let accepted_thread = std::sync::Arc::clone(&accepted);
            let handle = std::thread::spawn(move || {
                let Ok((mut stream, _)) = listener.accept() else {
                    return;
                };
                accepted_thread.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                if let Some(request) = read_http_request(&mut stream) {
                    let _ = tx.send(request);
                }
                drop(stream);

                Self::drain_extra_accepts(&listener, &accepted_thread);
            });
            Self {
                url: format!("http://{addr}"),
                request: rx,
                handle: Some(handle),
                accepted,
            }
        }

        /// Accepts one connection, records its request, writes exactly `raw` (bypassing
        /// `write_http_response`'s own correct framing entirely), then closes -- for constructing a
        /// deliberately incomplete or malformed response byte-for-byte (Phase 6 Slice 5, sub-slice
        /// 5c, Story 3's own receipt-boundary tests: a declared `Content-Length` exceeding the bytes
        /// actually sent, a response with no `Content-Length` header at all, or one declaring more
        /// than a test-supplied cap).
        fn start_with_raw_response(raw: &'static [u8]) -> Self {
            let listener =
                std::net::TcpListener::bind("127.0.0.1:0").expect("bind loopback listener");
            let addr = listener.local_addr().expect("read loopback local addr");
            let (tx, rx) = std::sync::mpsc::channel();
            let accepted = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let accepted_thread = std::sync::Arc::clone(&accepted);
            let handle = std::thread::spawn(move || {
                let Ok((mut stream, _)) = listener.accept() else {
                    return;
                };
                accepted_thread.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                if let Some(request) = read_http_request(&mut stream) {
                    let _ = tx.send(request);
                }
                use std::io::Write as _;
                let _ = stream.write_all(raw);
                let _ = stream.flush();
                // `stream` drops here, closing the connection -- deliberately short of whatever
                // `raw` itself declared, when `raw` under-delivers relative to its own header.
            });
            Self {
                url: format!("http://{addr}"),
                request: rx,
                handle: Some(handle),
                accepted,
            }
        }

        /// Like [`LoopbackServer::start_with_raw_response`], but -- like
        /// [`LoopbackServer::start_counting`] -- the handler thread keeps polling (non-blocking) for
        /// [`LoopbackServer::EXTRA_ACCEPT_WINDOW`] after writing, so
        /// [`LoopbackServer::accepted_connections_handle`] is a genuine "no retry" proof (Phase 6
        /// Slice 5, sub-slice 5c, Story 14) for a fixture that needs raw, hand-authored response bytes
        /// (a redirect's own `Location` header, which `write_http_response` cannot produce).
        fn start_counting_with_raw_response(raw: &'static [u8]) -> Self {
            let listener =
                std::net::TcpListener::bind("127.0.0.1:0").expect("bind loopback listener");
            let addr = listener.local_addr().expect("read loopback local addr");
            let (tx, rx) = std::sync::mpsc::channel();
            let accepted = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let accepted_thread = std::sync::Arc::clone(&accepted);
            let handle = std::thread::spawn(move || {
                let Ok((mut stream, _)) = listener.accept() else {
                    return;
                };
                accepted_thread.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                if let Some(request) = read_http_request(&mut stream) {
                    let _ = tx.send(request);
                }
                use std::io::Write as _;
                let _ = stream.write_all(raw);
                let _ = stream.flush();
                drop(stream);

                Self::drain_extra_accepts(&listener, &accepted_thread);
            });
            Self {
                url: format!("http://{addr}"),
                request: rx,
                handle: Some(handle),
                accepted,
            }
        }

        /// A bounded trap listener (Phase 6 Slice 5, sub-slice 5c, Story 14): binds but expects to
        /// NEVER be connected to, proving a redirect response's own `Location` was never followed.
        /// Polls non-blocking for [`LoopbackServer::EXTRA_ACCEPT_WINDOW`] -- the same bounded window
        /// every other counting constructor uses, so a correctly-never-visited trap does not hang
        /// `Drop`'s own `join` -- recording any connection that does arrive (a genuine "redirect was
        /// followed" bug is then observable via [`LoopbackServer::no_request_was_received`]'s own
        /// assertion failing, or `accepted_connections_handle()` reading nonzero).
        fn start_as_trap() -> Self {
            let listener =
                std::net::TcpListener::bind("127.0.0.1:0").expect("bind loopback listener");
            let addr = listener.local_addr().expect("read loopback local addr");
            listener
                .set_nonblocking(true)
                .expect("set trap listener non-blocking");
            let (tx, rx) = std::sync::mpsc::channel();
            let accepted = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let accepted_thread = std::sync::Arc::clone(&accepted);
            let handle = std::thread::spawn(move || {
                let deadline = std::time::Instant::now() + Self::EXTRA_ACCEPT_WINDOW;
                while std::time::Instant::now() < deadline {
                    if let Ok((mut stream, _)) = listener.accept() {
                        accepted_thread.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                        if let Some(request) = read_http_request(&mut stream) {
                            let _ = tx.send(request);
                        }
                    }
                    std::thread::sleep(std::time::Duration::from_millis(10));
                }
                // Final drain (round-1 review finding, matching `start_counting`'s own established
                // fix for the identical gap): a connection arriving during the loop's last `sleep`
                // (after its final in-window `accept()` but before `deadline`) would otherwise go
                // uncounted, falsely reporting zero connections.
                if let Ok((mut stream, _)) = listener.accept() {
                    accepted_thread.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    if let Some(request) = read_http_request(&mut stream) {
                        let _ = tx.send(request);
                    }
                }
            });
            Self {
                url: format!("http://{addr}"),
                request: rx,
                handle: Some(handle),
                accepted,
            }
        }

        /// Serves a fixed SEQUENCE of real request/response round trips, one per accepted connection,
        /// in order (Phase 6 Slice 5, sub-slice 5c, Story 18) -- unlike every constructor above, which
        /// serves exactly one primary exchange. Needed because `write_request` always sends
        /// `Connection: close` and `run_statement` opens a fresh connection on every call, so proving
        /// several statements dispatched in sequence over one live shell session requires a listener
        /// that keeps answering across that session's successive connections. After the scripted
        /// sequence completes, keeps polling for `EXTRA_ACCEPT_WINDOW` (plus a final drain) exactly
        /// like [`LoopbackServer::start_counting`] -- round-1 review finding: without this, `accepted
        /// == scripts.len()` would be a structural upper bound (the listener stops being polled at
        /// all once the script ends), not an observational proof that no retry occurred.
        fn start_scripted(scripts: Vec<(&'static str, Vec<u8>)>) -> Self {
            let listener =
                std::net::TcpListener::bind("127.0.0.1:0").expect("bind loopback listener");
            let addr = listener.local_addr().expect("read loopback local addr");
            let (tx, rx) = std::sync::mpsc::channel();
            let accepted = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let accepted_thread = std::sync::Arc::clone(&accepted);
            let handle = std::thread::spawn(move || {
                for (status_line, body) in scripts {
                    let Ok((mut stream, _)) = listener.accept() else {
                        return;
                    };
                    accepted_thread.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    if let Some(request) = read_http_request(&mut stream) {
                        let _ = tx.send(request);
                    }
                    let _ = write_http_response(&mut stream, status_line, &body);
                }

                Self::drain_extra_accepts(&listener, &accepted_thread);
            });
            Self {
                url: format!("http://{addr}"),
                request: rx,
                handle: Some(handle),
                accepted,
            }
        }

        /// The single request the server received, waiting for the handler thread to finish.
        fn recorded_request(mut self) -> RecordedRequest {
            let request = self
                .request
                .recv()
                .expect("loopback server must receive exactly one request");
            self.handle
                .take()
                .expect("start always sets handle")
                .join()
                .expect("loopback server thread must not panic");
            request
        }

        /// Drains exactly `n` recorded requests in arrival order, waiting for the handler thread to
        /// finish -- the multi-request analogue of [`LoopbackServer::recorded_request`], for
        /// [`LoopbackServer::start_scripted`] (Phase 6 Slice 5, sub-slice 5c, Story 18).
        fn recorded_requests(mut self, n: usize) -> Vec<RecordedRequest> {
            let mut requests = Vec::with_capacity(n);
            for _ in 0..n {
                requests.push(
                    self.request
                        .recv()
                        .expect("loopback server must receive this request"),
                );
            }
            self.handle
                .take()
                .expect("start always sets handle")
                .join()
                .expect("loopback server thread must not panic");
            requests
        }

        /// Confirms the handler thread finished having parsed zero request bytes -- the client
        /// connected (and was accepted) but returned before ever writing anything, so
        /// `read_http_request` observed immediate EOF and never sent on the channel at all (Phase 6
        /// Slice 5, sub-slice 5c, Story 11). Distinct from [`LoopbackServer::recorded_request`], which
        /// would panic waiting for a message that never arrives in this scenario.
        fn no_request_was_received(mut self) {
            self.handle
                .take()
                .expect("start always sets handle")
                .join()
                .expect("loopback server thread must not panic");
            assert!(
                self.request.try_recv().is_err(),
                "expected no request to have been received"
            );
        }
    }

    impl Drop for LoopbackServer {
        fn drop(&mut self) {
            if let Some(handle) = self.handle.take() {
                let _ = handle.join();
            }
        }
    }

    fn read_http_request(stream: &mut std::net::TcpStream) -> Option<RecordedRequest> {
        use std::io::{BufRead as _, Read as _};

        let mut reader = std::io::BufReader::new(&mut *stream);
        let mut request_line = String::new();
        reader.read_line(&mut request_line).ok()?;
        let mut parts = request_line.split_whitespace();
        let method = parts.next()?.to_string();
        let path = parts.next()?.to_string();

        let mut content_length = 0usize;
        let mut connection_header = None;
        loop {
            let mut line = String::new();
            reader.read_line(&mut line).ok()?;
            let trimmed = line.trim_end_matches(['\r', '\n']);
            if trimmed.is_empty() {
                break;
            }
            if let Some((name, value)) = trimmed.split_once(':') {
                if name.eq_ignore_ascii_case("content-length") {
                    content_length = value.trim().parse().ok()?;
                } else if name.eq_ignore_ascii_case("connection") {
                    connection_header = Some(value.trim().to_string());
                }
            }
        }

        let mut body = vec![0u8; content_length];
        reader.read_exact(&mut body).ok()?;
        Some(RecordedRequest {
            method,
            path,
            body,
            connection_header,
        })
    }

    fn write_http_response(
        stream: &mut std::net::TcpStream,
        status_line: &str,
        body: &[u8],
    ) -> std::io::Result<()> {
        use std::io::Write as _;

        write!(
            stream,
            "{status_line}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            body.len()
        )?;
        stream.write_all(body)?;
        stream.flush()
    }

    fn dispatch_idle_statement(backend: &RemoteBackend, executable: &str) -> WorkerOutcome {
        dispatch_idle_statement_with_format(backend, executable, crate::FormatSelection::Table)
    }

    /// Phase 6 Slice 5, sub-slice 5b, Stories 13-14: like [`dispatch_idle_statement`], but with an
    /// explicit format selection, so a test can prove the JSON/NDJSON dispatch arms without
    /// duplicating the control-registry/generation setup.
    fn dispatch_idle_statement_with_format(
        backend: &RemoteBackend,
        executable: &str,
        format: crate::FormatSelection,
    ) -> WorkerOutcome {
        dispatch_idle_statement_with_presentation(
            backend,
            executable,
            PresentationOptions::new(format),
        )
    }

    /// Phase 6 Slice 6, sub-slice 6c, Story 1: like [`dispatch_idle_statement_with_format`], but with
    /// an explicit full `PresentationOptions` (format and timing both), so a test can prove the
    /// timing-gated dispatch arms without duplicating the control-registry/generation setup.
    fn dispatch_idle_statement_with_presentation(
        backend: &RemoteBackend,
        executable: &str,
        presentation: PresentationOptions,
    ) -> WorkerOutcome {
        let control = ControlRegistry::new();
        let (generation, cancel) = control.publish_pending();
        let handle = backend.execute_idle_statement(
            executable.to_string(),
            cancel,
            &control,
            generation,
            presentation,
            discard_tap(),
        );
        handle.join().expect("worker thread must not panic")
    }

    #[test]
    fn execute_idle_statement_sends_exactly_one_normalized_read_request() {
        let response = grax_wire::WireResponse {
            handle: None,
            effective_deadline: None,
            format_version: grax_wire::WireVersion::CURRENT,
            body: grax_wire::WireResponseBody::Rows {
                columns: vec!["n".to_string()],
                rows: vec![vec![grax_wire::WireCell::Int(1)]],
                stats: grax_wire::WireStats { rows_returned: 1 },
            },
        };
        let server = LoopbackServer::start(
            "HTTP/1.1 200 OK",
            serde_json::to_vec(&response).expect("encode response"),
        );
        let backend = RemoteBackend::new(server.url.clone()).unwrap();

        let outcome = dispatch_idle_statement(&backend, "RETURN 1");
        let WorkerOutcome::Rendered(RenderedStatement { rendered, .. }) = outcome else {
            panic!("expected WorkerOutcome::Rendered");
        };
        let expected_cell_text = grax_cli::wire_cell_table_text(&grax_wire::WireCell::Int(1))
            .expect("render a plain Int cell");
        assert!(
            rendered.contains(&expected_cell_text),
            "rendered table {rendered:?} must contain the decoded cell's own rendered text \
             {expected_cell_text:?}, never the raw JSON body"
        );
        assert!(
            !rendered.contains("\"kind\""),
            "must never print the raw response body"
        );

        let request = server.recorded_request();
        assert_eq!(request.method, "POST");
        assert_eq!(request.path, "/query");
        let decoded: grax_wire::WireRequest =
            serde_json::from_slice(&request.body).expect("request body must be a WireRequest");
        assert_eq!(decoded.statement, "RETURN 1");
        assert_eq!(decoded.mode, grax_wire::WireExecutionMode::Read);
        assert!(decoded.params.is_empty());
        assert_eq!(decoded.framing, grax_wire::WireFramingPreference::Json);
        assert_eq!(decoded.format_version, grax_wire::WireVersion::CURRENT);
    }

    // ============================================================================================
    // Core-P6B Slice 2, sub-slice 2b, Story 4: a real remote success carries no diagnostics
    // ============================================================================================

    /// Core-P6B R05: a genuine remote idle success -- decoded through the real HTTP round trip,
    /// not a canned `TestBackend` fixture -- carries an empty `RenderedStatement.diagnostics`.
    /// Sub-slice 2b's own scope explicitly excludes remote diagnostic decoding (that is sub-slice
    /// 2d's job); this pins that the *carrier* genuinely reflects that today, by construction, not
    /// merely by omission.
    #[test]
    fn execute_idle_statement_carries_no_diagnostics_for_a_real_remote_success() {
        let response = grax_wire::WireResponse {
            handle: None,
            effective_deadline: None,
            format_version: grax_wire::WireVersion::CURRENT,
            body: grax_wire::WireResponseBody::Rows {
                columns: vec!["n".to_string()],
                rows: vec![vec![grax_wire::WireCell::Int(1)]],
                stats: grax_wire::WireStats { rows_returned: 1 },
            },
        };
        let server = LoopbackServer::start(
            "HTTP/1.1 200 OK",
            serde_json::to_vec(&response).expect("encode response"),
        );
        let backend = RemoteBackend::new(server.url.clone()).unwrap();

        let outcome = dispatch_idle_statement(&backend, "RETURN 1");
        let WorkerOutcome::Rendered(RenderedStatement { diagnostics, .. }) = outcome else {
            panic!("expected WorkerOutcome::Rendered");
        };
        assert!(
            diagnostics.is_empty(),
            "a real remote success must carry no diagnostic (2d's job, not yet landed), got: \
             {diagnostics:?}"
        );
    }

    // ============================================================================================
    // Phase 6 Slice 6, sub-slice 6c, Story 1: remote timing on/off end to end
    // ============================================================================================

    #[test]
    fn remote_timing_off_omits_elapsed_from_a_rendered_row_but_timing_on_keeps_it() {
        let response = grax_wire::WireResponse {
            handle: None,
            effective_deadline: None,
            format_version: grax_wire::WireVersion::CURRENT,
            body: grax_wire::WireResponseBody::Rows {
                columns: vec!["n".to_string()],
                rows: vec![vec![grax_wire::WireCell::Int(1)]],
                stats: grax_wire::WireStats { rows_returned: 1 },
            },
        };
        let encoded = serde_json::to_vec(&response).expect("encode response");

        let off_server = LoopbackServer::start("HTTP/1.1 200 OK", encoded.clone());
        let off_backend = RemoteBackend::new(off_server.url.clone()).unwrap();
        let off_outcome = dispatch_idle_statement_with_presentation(
            &off_backend,
            "RETURN 1",
            PresentationOptions {
                format: crate::FormatSelection::Table,
                timing: TimingSelection::Off,
            },
        );
        let WorkerOutcome::Rendered(RenderedStatement {
            rendered: rendered_off,
            ..
        }) = off_outcome
        else {
            panic!("expected WorkerOutcome::Rendered for timing off");
        };
        assert!(
            !rendered_off.contains("Elapsed"),
            "timing off must omit the elapsed component, got: {rendered_off:?}"
        );
        assert!(
            rendered_off.contains("Rows: 1"),
            "timing off must still keep the row count, got: {rendered_off:?}"
        );

        let on_server = LoopbackServer::start("HTTP/1.1 200 OK", encoded);
        let on_backend = RemoteBackend::new(on_server.url.clone()).unwrap();
        let on_outcome = dispatch_idle_statement_with_presentation(
            &on_backend,
            "RETURN 1",
            PresentationOptions {
                format: crate::FormatSelection::Table,
                timing: TimingSelection::On,
            },
        );
        let WorkerOutcome::Rendered(RenderedStatement {
            rendered: rendered_on,
            ..
        }) = on_outcome
        else {
            panic!("expected WorkerOutcome::Rendered for timing on");
        };
        assert!(
            rendered_on.contains("Elapsed"),
            "timing on must keep the existing elapsed component, got: {rendered_on:?}"
        );
    }

    /// Phase 6 Slice 6, sub-slice 6c, Story 1 (AC3): `Ddl`/`Committed` rendering is proven identical
    /// under both `TimingSelection` values -- neither renderer reads timing at all.
    #[test]
    fn remote_ddl_and_committed_rendering_is_identical_regardless_of_timing() {
        let ddl_response = grax_wire::WireResponse {
            handle: None,
            effective_deadline: None,
            format_version: grax_wire::WireVersion::CURRENT,
            body: grax_wire::WireResponseBody::Ddl {
                job_id: 1,
                index_id: 2,
                generation: 3,
                state: grax_wire::WireIndexJobState::Building,
            },
        };
        let ddl_encoded = serde_json::to_vec(&ddl_response).expect("encode response");
        for timing in [TimingSelection::On, TimingSelection::Off] {
            let server = LoopbackServer::start("HTTP/1.1 200 OK", ddl_encoded.clone());
            let backend = RemoteBackend::new(server.url.clone()).unwrap();
            let outcome = dispatch_idle_statement_with_presentation(
                &backend,
                "CREATE INDEX ON :Person(name)",
                PresentationOptions {
                    format: crate::FormatSelection::Table,
                    timing,
                },
            );
            let WorkerOutcome::Rendered(RenderedStatement { rendered, .. }) = outcome else {
                panic!("expected WorkerOutcome::Rendered for {timing:?}");
            };
            assert_eq!(
                rendered, "Job 1: index_id=2 generation=3 state=BUILDING",
                "Ddl rendering must be identical regardless of timing, got: {rendered:?} for \
                 {timing:?}"
            );
        }

        let committed_response = grax_wire::WireResponse {
            handle: None,
            effective_deadline: None,
            format_version: grax_wire::WireVersion::CURRENT,
            body: grax_wire::WireResponseBody::Committed,
        };
        let committed_encoded = serde_json::to_vec(&committed_response).expect("encode response");
        for timing in [TimingSelection::On, TimingSelection::Off] {
            let server = LoopbackServer::start("HTTP/1.1 200 OK", committed_encoded.clone());
            let backend = RemoteBackend::new(server.url.clone()).unwrap();
            let outcome = dispatch_idle_statement_with_presentation(
                &backend,
                "CREATE (n:Person) RETURN n",
                PresentationOptions {
                    format: crate::FormatSelection::Table,
                    timing,
                },
            );
            let WorkerOutcome::Rendered(RenderedStatement { rendered, .. }) = outcome else {
                panic!("expected WorkerOutcome::Rendered for {timing:?}");
            };
            assert_eq!(
                rendered,
                grax_cli::render_committed_table(),
                "Committed rendering must be identical regardless of timing, got: {rendered:?} for \
                 {timing:?}"
            );
        }
    }

    /// Phase 6 Slice 6, sub-slice 6c, Story 3 (AC1): a remote EXPLAIN's summary shows "Planning
    /// elapsed" only when timing is on.
    #[test]
    fn remote_explain_summary_appears_only_when_timing_is_on() {
        let plan = unprofiled_plan_fixture();
        let encoded = serde_json::to_vec(&plan_response(plan)).expect("encode response");
        for (timing, expect_summary) in [
            (grax_cli::TimingSelection::Off, false),
            (grax_cli::TimingSelection::On, true),
        ] {
            let server = LoopbackServer::start("HTTP/1.1 200 OK", encoded.clone());
            let backend = RemoteBackend::new(server.url.clone()).unwrap();
            let outcome = dispatch_idle_statement_with_presentation(
                &backend,
                "EXPLAIN MATCH (n) RETURN n",
                PresentationOptions {
                    format: crate::FormatSelection::Table,
                    timing,
                },
            );
            let WorkerOutcome::Rendered(RenderedStatement { rendered, .. }) = outcome else {
                panic!("expected WorkerOutcome::Rendered for {timing:?}");
            };
            assert_eq!(
                rendered.contains("Planning elapsed"),
                expect_summary,
                "unexpected Planning elapsed presence for {timing:?}, got: {rendered:?}"
            );
        }
    }

    /// Phase 6 Slice 6, sub-slice 6c, Story 3 (AC1): a remote PROFILE's summary shows "PROFILE
    /// elapsed" only when timing is on, and per-node metrics remain visible in both states.
    #[test]
    fn remote_profile_summary_appears_only_when_timing_is_on() {
        let plan = profiled_plan_fixture();
        let encoded = serde_json::to_vec(&plan_response(plan)).expect("encode response");
        for (timing, expect_summary) in [
            (grax_cli::TimingSelection::Off, false),
            (grax_cli::TimingSelection::On, true),
        ] {
            let server = LoopbackServer::start("HTTP/1.1 200 OK", encoded.clone());
            let backend = RemoteBackend::new(server.url.clone()).unwrap();
            let outcome = dispatch_idle_statement_with_presentation(
                &backend,
                "PROFILE MATCH (n) RETURN n",
                PresentationOptions {
                    format: crate::FormatSelection::Table,
                    timing,
                },
            );
            let WorkerOutcome::Rendered(RenderedStatement { rendered, .. }) = outcome else {
                panic!("expected WorkerOutcome::Rendered for {timing:?}");
            };
            assert_eq!(
                rendered.contains("PROFILE elapsed"),
                expect_summary,
                "unexpected PROFILE elapsed presence for {timing:?}, got: {rendered:?}"
            );
            for marker in ["rows=", "work=", "time="] {
                assert!(
                    rendered.contains(marker),
                    "per-node metrics must remain visible for {timing:?}, got: {rendered:?}"
                );
            }
        }
    }

    // ============================================================================================
    // Phase 6 Slice 6b, Story 1 (AC8): remote EXPLAIN-query plan presentation
    // ============================================================================================

    fn leaf_plan_node(id: u64, name: &str, profiled: bool) -> grax_wire::WirePlanNode {
        grax_wire::WirePlanNode {
            id,
            name: name.to_string(),
            args: Vec::new(),
            children: Vec::new(),
            profile: profiled.then(|| grax_wire::WirePlanProfile {
                rows: 1,
                work: 1,
                time_coarse: "1".to_string(),
            }),
        }
    }

    /// A two-node unprofiled fixture -- the shape a real `EXPLAIN` response has.
    fn unprofiled_plan_fixture() -> grax_wire::WirePlanDocument {
        grax_wire::WirePlanDocument {
            segments: vec![grax_wire::WirePlanNode {
                children: vec![leaf_plan_node(1, "NodeScan", false)],
                ..leaf_plan_node(0, "Projection", false)
            }],
        }
    }

    /// A two-node profiled fixture -- the shape a real `PROFILE` response has (every node carries a
    /// `WirePlanProfile`, per `check_plan`'s own uniformity guarantee; the hand-authored `rows`/`work`/
    /// `time_coarse` values are a placeholder shape, not server-measured metrics -- these tests prove
    /// admission and shared rendering, never a real profiler's own numbers). Reused across this
    /// module's own tests for several purposes: proving a genuinely profiled document is correctly
    /// *admitted* for a `PROFILE` query classified `Read` (Story 6) or `Write` (Story 7), correctly
    /// *rejected* for an unmodified/EXPLAIN-modified statement (not merely rejected because it happens
    /// to look like an EXPLAIN response), and correctly distinguishable from `unprofiled_plan_fixture`
    /// for the protocol-mismatch tests in both directions.
    fn profiled_plan_fixture() -> grax_wire::WirePlanDocument {
        grax_wire::WirePlanDocument {
            segments: vec![grax_wire::WirePlanNode {
                children: vec![leaf_plan_node(1, "NodeScan", true)],
                ..leaf_plan_node(0, "Projection", true)
            }],
        }
    }

    fn plan_response(plan: grax_wire::WirePlanDocument) -> grax_wire::WireResponse {
        grax_wire::WireResponse {
            handle: None,
            effective_deadline: None,
            format_version: grax_wire::WireVersion::CURRENT,
            body: grax_wire::WireResponseBody::Plan { plan },
        }
    }

    #[test]
    fn remote_explain_of_a_read_renders_the_shared_plan_table() {
        let plan = unprofiled_plan_fixture();
        let server = LoopbackServer::start(
            "HTTP/1.1 200 OK",
            serde_json::to_vec(&plan_response(plan.clone())).expect("encode response"),
        );
        let backend = RemoteBackend::new(server.url.clone()).unwrap();

        // Timing off: this test's own scope is the plan CONTENT (rendered through the shared
        // renderer), not the Story 3 summary line, which has its own dedicated tests.
        let outcome = dispatch_idle_statement_with_presentation(
            &backend,
            "EXPLAIN MATCH (n) RETURN n",
            PresentationOptions {
                format: crate::FormatSelection::Table,
                timing: grax_cli::TimingSelection::Off,
            },
        );
        let WorkerOutcome::Rendered(RenderedStatement { rendered, .. }) = outcome else {
            panic!("expected WorkerOutcome::Rendered, got a different outcome");
        };
        assert_eq!(
            rendered,
            grax_cli::render_plan_table(&plan),
            "a remote EXPLAIN must render through 6a's own shared plan table renderer"
        );
        for marker in ["rows=", "work=", "time="] {
            assert!(
                !rendered.contains(marker),
                "an EXPLAIN plan must carry no profile block, got: {rendered:?}"
            );
        }
    }

    #[test]
    fn remote_explain_json_and_ndjson_preserve_the_structured_plan_document() {
        let plan = unprofiled_plan_fixture();

        let json_server = LoopbackServer::start(
            "HTTP/1.1 200 OK",
            serde_json::to_vec(&plan_response(plan.clone())).expect("encode response"),
        );
        let json_backend = RemoteBackend::new(json_server.url.clone()).unwrap();
        let json_outcome = dispatch_idle_statement_with_format(
            &json_backend,
            "EXPLAIN MATCH (n) RETURN n",
            crate::FormatSelection::Json,
        );
        let WorkerOutcome::Rendered(RenderedStatement {
            rendered: json_rendered,
            ..
        }) = json_outcome
        else {
            panic!("expected WorkerOutcome::Rendered for Json, got a different outcome");
        };
        let decoded: grax_wire::WireResponse =
            grax_wire::from_json(&json_rendered).expect("rendered JSON must decode");
        match decoded.body {
            grax_wire::WireResponseBody::Plan { plan: decoded_plan } => {
                assert_eq!(
                    decoded_plan, plan,
                    "the plan must round-trip structurally exactly"
                );
            }
            other => panic!("expected WireResponseBody::Plan, got {other:?}"),
        }

        let ndjson_server = LoopbackServer::start(
            "HTTP/1.1 200 OK",
            serde_json::to_vec(&plan_response(plan)).expect("encode response"),
        );
        let ndjson_backend = RemoteBackend::new(ndjson_server.url.clone()).unwrap();
        let ndjson_outcome = dispatch_idle_statement_with_format(
            &ndjson_backend,
            "EXPLAIN MATCH (n) RETURN n",
            crate::FormatSelection::Ndjson,
        );
        let WorkerOutcome::Rendered(RenderedStatement {
            rendered: ndjson_rendered,
            ..
        }) = ndjson_outcome
        else {
            panic!("expected WorkerOutcome::Rendered for Ndjson, got a different outcome");
        };
        assert_eq!(
            ndjson_rendered, json_rendered,
            "a plan has no rows to stream, so NDJSON must render the identical single-line \
             document JSON does"
        );
    }

    #[test]
    fn remote_explain_of_a_write_shaped_query_still_renders_the_plan_table() {
        let plan = unprofiled_plan_fixture();
        let server = LoopbackServer::start(
            "HTTP/1.1 200 OK",
            serde_json::to_vec(&plan_response(plan.clone())).expect("encode response"),
        );
        let backend = RemoteBackend::new(server.url.clone()).unwrap();

        // A write-shaped query still classifies Read under EXPLAIN (ParsedStatement::class()'s own
        // contract), so the server sees a Read-mode request and this must render identically to the
        // read case above. Timing off: this test's own scope is the plan content, not Story 3's
        // summary line.
        let outcome = dispatch_idle_statement_with_presentation(
            &backend,
            "EXPLAIN CREATE (:Person)",
            PresentationOptions {
                format: crate::FormatSelection::Table,
                timing: grax_cli::TimingSelection::Off,
            },
        );
        let WorkerOutcome::Rendered(RenderedStatement { rendered, .. }) = outcome else {
            panic!("expected WorkerOutcome::Rendered, got a different outcome");
        };
        assert_eq!(rendered, grax_cli::render_plan_table(&plan));

        let request = server.recorded_request();
        let decoded: grax_wire::WireRequest =
            serde_json::from_slice(&request.body).expect("request body must be a WireRequest");
        assert_eq!(
            decoded.mode,
            grax_wire::WireExecutionMode::Read,
            "EXPLAIN over a write-shaped query must still request Read mode"
        );
    }

    #[test]
    fn remote_explain_rejects_a_profiled_plan_as_a_protocol_mismatch() {
        let profiled = grax_wire::WirePlanDocument {
            segments: vec![leaf_plan_node(0, "Projection", true)],
        };
        let server = LoopbackServer::start(
            "HTTP/1.1 200 OK",
            serde_json::to_vec(&plan_response(profiled)).expect("encode response"),
        );
        let backend = RemoteBackend::new(server.url.clone()).unwrap();

        let outcome = dispatch_idle_statement(&backend, "EXPLAIN MATCH (n) RETURN n");
        let WorkerOutcome::Failed(diagnostic) = outcome else {
            panic!("expected WorkerOutcome::Failed for a profiled EXPLAIN response");
        };
        assert!(
            matches!(
                diagnostic.failure,
                StatementFailure::Remote(ref msg) if msg.contains("profiled plan")
            ),
            "expected a Remote failure naming the profiled-plan mismatch"
        );
    }

    /// Phase 6 Slice 6b, Story 5 (AC6): renamed/flipped from Pass P1's own
    /// `remote_explain_of_index_ddl_is_not_yet_admitted` -- this pass's own widening of
    /// `is_explain_admitted` makes exactly this scenario the success case.
    #[test]
    fn remote_explain_of_index_ddl_renders_the_shared_plan_table() {
        for ddl in [
            "EXPLAIN CREATE INDEX ON :Person(name)",
            "EXPLAIN DROP INDEX ON :Person(name)",
        ] {
            let plan = unprofiled_plan_fixture();
            let server = LoopbackServer::start(
                "HTTP/1.1 200 OK",
                serde_json::to_vec(&plan_response(plan.clone())).expect("encode response"),
            );
            let backend = RemoteBackend::new(server.url.clone()).unwrap();

            // Timing off: this test's own scope is the plan content, not Story 3's summary line.
            let outcome = dispatch_idle_statement_with_presentation(
                &backend,
                ddl,
                PresentationOptions {
                    format: crate::FormatSelection::Table,
                    timing: grax_cli::TimingSelection::Off,
                },
            );
            let WorkerOutcome::Rendered(RenderedStatement { rendered, .. }) = outcome else {
                panic!("expected {ddl:?} to return a rendered plan, got a different outcome");
            };
            assert_eq!(rendered, grax_cli::render_plan_table(&plan));

            let request = server.recorded_request();
            let decoded: grax_wire::WireRequest =
                serde_json::from_slice(&request.body).expect("request body must be a WireRequest");
            assert_eq!(
                decoded.mode,
                grax_wire::WireExecutionMode::Read,
                "{ddl} must still request Read mode"
            );
        }
    }

    /// Phase 6 Slice 6b, Story 5 (AC6): a `PROFILE`-wrapped DDL statement dispatched idle (not inside
    /// an active `:begin` block -- that is `DdlRequiresAutoCommit`'s own, distinct case) is an
    /// ordinary `Write`-mode request the server already rejects as `ExecError::Unsupported`
    /// (`dispatch.rs`'s own `DDL_VIA_NON_DDL_ENTRYPOINT`, mapping to `ErrorCode::UnsupportedStatement`
    /// -- ADR-064's `profile_on_ddl_is_failed`) before any plan is ever constructed -- this reaches the
    /// pre-existing generic `ServerFailure` arm unchanged, proving client-side classification; the
    /// server never registering a job for it is already proven by `grax-server`'s own real-HTTP test.
    #[test]
    fn remote_profile_of_ddl_is_rejected_via_the_existing_server_failure_path() {
        let failure = grax_wire::WireErrorResponse {
            format_version: grax_wire::WireVersion::CURRENT,
            code: grax_wire::WireErrorCode::UnsupportedStatement,
            message: grax_core::ErrorCode::from(grax_wire::WireErrorCode::UnsupportedStatement)
                .public_message()
                .to_string(),
            partial_plan: None,
        };
        let server = LoopbackServer::start(
            "HTTP/1.1 400 Bad Request",
            serde_json::to_vec(&failure).expect("encode response"),
        );

        let outcome = run_statement(&server.url, "PROFILE CREATE INDEX ON :Person(name)");
        let Err(StatementFailure::RemoteMutation(RemoteMutationFailure::DefinitiveServer(
            decoded_failure,
            _elapsed,
        ))) = outcome
        else {
            panic!("expected RemoteMutation(DefinitiveServer(..)), got a different outcome");
        };
        assert_eq!(
            decoded_failure.code,
            grax_wire::WireErrorCode::UnsupportedStatement
        );
    }

    /// Phase 6 Slice 6b, Story 6 (AC2): renamed/flipped from Pass P1's own
    /// `remote_profile_plan_is_not_yet_admitted` -- this pass's own `is_profile_read` admission makes
    /// exactly this scenario (a plain, `Read`-classified `PROFILE` query answered by a genuinely
    /// profiled plan) the success case.
    #[test]
    fn remote_profile_of_a_read_renders_the_shared_plan_table_with_real_operator_metrics() {
        let plan = profiled_plan_fixture();
        let server = LoopbackServer::start(
            "HTTP/1.1 200 OK",
            serde_json::to_vec(&plan_response(plan.clone())).expect("encode response"),
        );
        let backend = RemoteBackend::new(server.url.clone()).unwrap();

        // Timing off: this test's own scope is the plan content, not Story 3's summary line.
        let outcome = dispatch_idle_statement_with_presentation(
            &backend,
            "PROFILE MATCH (n) RETURN n",
            PresentationOptions {
                format: crate::FormatSelection::Table,
                timing: grax_cli::TimingSelection::Off,
            },
        );
        let WorkerOutcome::Rendered(RenderedStatement { rendered, .. }) = outcome else {
            panic!("expected a rendered profiled plan, got a different outcome");
        };
        assert_eq!(rendered, grax_cli::render_plan_table(&plan));
        for marker in ["rows=", "work=", "time="] {
            assert!(
                rendered.contains(marker),
                "a PROFILE plan must carry rows/work/time for every operator, got: {rendered:?}"
            );
        }

        let request = server.recorded_request();
        let decoded: grax_wire::WireRequest =
            serde_json::from_slice(&request.body).expect("request body must be a WireRequest");
        assert_eq!(decoded.mode, grax_wire::WireExecutionMode::Read);
    }

    /// Phase 6 Slice 6b, Story 6 (AC2): the mirror image of Pass P1's own
    /// `remote_explain_rejects_a_profiled_plan_as_a_protocol_mismatch`, with reversed polarity -- an
    /// *unprofiled* plan answering a `PROFILE` request is the protocol mismatch here.
    #[test]
    fn remote_profile_rejects_an_unprofiled_plan_as_a_protocol_mismatch() {
        let plan = unprofiled_plan_fixture();
        let server = LoopbackServer::start(
            "HTTP/1.1 200 OK",
            serde_json::to_vec(&plan_response(plan)).expect("encode response"),
        );
        let backend = RemoteBackend::new(server.url.clone()).unwrap();

        let outcome = dispatch_idle_statement(&backend, "PROFILE MATCH (n) RETURN n");
        let WorkerOutcome::Failed(diagnostic) = outcome else {
            panic!("expected WorkerOutcome::Failed for an unprofiled PROFILE response");
        };
        assert!(
            matches!(
                diagnostic.failure,
                StatementFailure::Remote(ref msg) if msg.contains("unprofiled plan")
            ),
            "expected a Remote failure naming the unprofiled-plan mismatch"
        );
    }

    /// Phase 6 Slice 6b, Story 7 (AC3): renamed/flipped from Pass P3's own
    /// `remote_profile_of_a_write_shaped_query_is_not_yet_admitted` -- this pass's own `is_profile_write`
    /// admission makes exactly this scenario the success case. Uses `LoopbackServer::start_counting` +
    /// `accepted_connections_handle` (Slice 5c Story 7's own established "no retry" proof), **not**
    /// the plain `start`/`dispatch_idle_statement` pairing -- `start`'s own one-`accept()` constructor
    /// only proves the client didn't *need* a second connection to succeed, not that it never
    /// *attempted* one; only the counting variant's bounded extra-accept window can positively rule
    /// that out, which is what AC3's own "exactly one write request and no retry" clause requires
    /// (round-1 review finding: the original version of this test used the non-counting fixture and
    /// so never actually proved the no-retry half of its own claim).
    #[test]
    fn remote_profile_of_a_write_shaped_query_renders_the_shared_plan_table_with_profile_fields() {
        let plan = profiled_plan_fixture();
        let server = LoopbackServer::start_counting(
            "HTTP/1.1 200 OK",
            serde_json::to_vec(&plan_response(plan.clone())).expect("encode response"),
        );

        let outcome = run_statement(&server.url, "PROFILE CREATE (n:Person) RETURN n");
        let Ok(DecodedOutcome::Plan((decoded_plan, _elapsed, kind))) = outcome else {
            panic!("expected Ok(DecodedOutcome::Plan) for a profiled write-classified PROFILE");
        };
        assert_eq!(decoded_plan, plan);
        assert_eq!(kind, grax_cli::PlanSummaryKind::Profile);
        // Timing off here: this test's own scope is the plan CONTENT (rows/work/time markers), not
        // the Story 3 summary line, which has its own dedicated tests.
        let Ok(rendered) = render_decoded_outcome(
            DecodedOutcome::Plan((decoded_plan, _elapsed, kind)),
            PresentationOptions {
                format: crate::FormatSelection::Table,
                timing: grax_cli::TimingSelection::Off,
            },
            &discard_tap(),
        ) else {
            panic!("expected the plan table to render successfully");
        };
        assert_eq!(rendered, grax_cli::render_plan_table(&plan));
        for marker in ["rows=", "work=", "time="] {
            assert!(
                rendered.contains(marker),
                "a PROFILE plan must carry rows/work/time for every operator, got: {rendered:?}"
            );
        }

        // Cloned before `recorded_request` consumes `server` -- the count is only meaningful after
        // that call's own `.join()` has let the full `EXTRA_ACCEPT_WINDOW` polling window elapse.
        let accepted = server.accepted_connections_handle();
        let request = server.recorded_request();
        let decoded: grax_wire::WireRequest =
            serde_json::from_slice(&request.body).expect("request body must be a WireRequest");
        assert_eq!(decoded.mode, grax_wire::WireExecutionMode::Write);
        assert_eq!(
            accepted.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "a PROFILE-write must never attempt a second connection (no retry)"
        );
    }

    /// Phase 6 Slice 6b, Story 7 (AC3): the write-classified mirror of Story 6's own
    /// `remote_profile_rejects_an_unprofiled_plan_as_a_protocol_mismatch` -- an *unprofiled* plan
    /// answering a write-classified `PROFILE` request is a protocol mismatch here too, but for a
    /// `Write`-mode request `complete_but_invalid_response` produces
    /// `RemoteMutation(ProtocolOrConsumer(..))`, not the plain `Remote` shape the read-side mirror
    /// test uses.
    #[test]
    fn remote_profile_of_a_write_rejects_an_unprofiled_plan_as_a_protocol_mismatch() {
        let plan = unprofiled_plan_fixture();
        let server = LoopbackServer::start(
            "HTTP/1.1 200 OK",
            serde_json::to_vec(&plan_response(plan)).expect("encode response"),
        );
        let backend = RemoteBackend::new(server.url.clone()).unwrap();

        let outcome = dispatch_idle_statement(&backend, "PROFILE CREATE (n:Person) RETURN n");
        let WorkerOutcome::Failed(diagnostic) = outcome else {
            panic!("expected WorkerOutcome::Failed for an unprofiled PROFILE-write response");
        };
        assert!(
            matches!(
                diagnostic.failure,
                StatementFailure::RemoteMutation(RemoteMutationFailure::ProtocolOrConsumer(
                    ref msg
                )) if msg.contains("unprofiled plan")
            ),
            "expected a RemoteMutation(ProtocolOrConsumer(..)) naming the unprofiled-plan mismatch"
        );
    }

    /// Phase 6 Slice 6b, Story 7 (AC3): ADR-037's own pre-existing commit-truthfulness fallback --
    /// already unconditional for any `Write`-mode request -- reached by a `PROFILE`-write whose full
    /// response the server could not encode. No fabricated `Plan`/metrics; the payload-free
    /// `Committed` acknowledgement renders exactly like it already does for a plain `CREATE`.
    #[test]
    fn remote_profile_write_falls_back_to_committed_without_fabricated_metrics() {
        let response = grax_wire::WireResponse {
            handle: None,
            effective_deadline: None,
            format_version: grax_wire::WireVersion::CURRENT,
            body: grax_wire::WireResponseBody::Committed,
        };
        let server = LoopbackServer::start(
            "HTTP/1.1 200 OK",
            serde_json::to_vec(&response).expect("encode response"),
        );
        let backend = RemoteBackend::new(server.url.clone()).unwrap();

        let outcome = dispatch_idle_statement(&backend, "PROFILE CREATE (n:Person) RETURN n");
        let WorkerOutcome::Rendered(RenderedStatement { rendered, .. }) = outcome else {
            panic!("expected a rendered Committed acknowledgement, got a different outcome");
        };
        assert_eq!(rendered, grax_cli::render_committed_table());
    }

    #[test]
    fn remote_plan_for_an_unmodified_statement_is_still_rejected() {
        let plan = unprofiled_plan_fixture();
        let server = LoopbackServer::start(
            "HTTP/1.1 200 OK",
            serde_json::to_vec(&plan_response(plan)).expect("encode response"),
        );
        let backend = RemoteBackend::new(server.url.clone()).unwrap();

        // A hypothetical protocol-violating server returns a Plan for a plain statement -- must
        // still take the protocol-mismatch path, proving the `explain_admitted`/`profile_read` guards are
        // genuinely selective rather than accidentally admitting every Plan response.
        let outcome = dispatch_idle_statement(&backend, "RETURN 1");
        assert!(
            matches!(outcome, WorkerOutcome::Failed(_)),
            "a Plan answering an unmodified statement must take the protocol-mismatch path"
        );
    }

    #[test]
    fn execute_idle_statement_normalizes_a_trailing_slash_on_the_connect_url() {
        let response = grax_wire::WireResponse {
            handle: None,
            effective_deadline: None,
            format_version: grax_wire::WireVersion::CURRENT,
            body: grax_wire::WireResponseBody::Rows {
                columns: vec![],
                rows: vec![],
                stats: grax_wire::WireStats { rows_returned: 0 },
            },
        };
        let server = LoopbackServer::start(
            "HTTP/1.1 200 OK",
            serde_json::to_vec(&response).expect("encode response"),
        );
        let backend = RemoteBackend::new(format!("{}/", server.url)).unwrap();

        let outcome = dispatch_idle_statement(&backend, "RETURN 1");
        assert!(matches!(outcome, WorkerOutcome::Rendered(_)));

        let request = server.recorded_request();
        assert_eq!(request.path, "/query", "must never produce a double slash");
    }

    #[test]
    fn execute_idle_statement_rejects_a_response_exceeding_the_byte_cap_without_panicking() {
        let oversized_body = vec![b' '; super::MAX_RESPONSE_BYTES as usize + 1];
        let server = LoopbackServer::start("HTTP/1.1 200 OK", oversized_body);
        let backend = RemoteBackend::new(server.url.clone()).unwrap();

        let outcome = dispatch_idle_statement(&backend, "RETURN 1");
        let WorkerOutcome::Failed(diagnostic) = outcome else {
            panic!("expected WorkerOutcome::Failed");
        };
        let StatementFailure::Remote(message) = diagnostic.failure else {
            panic!("expected StatementFailure::Remote");
        };
        assert!(message.contains(&super::MAX_RESPONSE_BYTES.to_string()));
    }

    #[test]
    fn execute_idle_statement_rejects_a_non_rows_outcome() {
        let response = grax_wire::WireResponse {
            handle: None,
            effective_deadline: None,
            format_version: grax_wire::WireVersion::CURRENT,
            body: grax_wire::WireResponseBody::Committed,
        };
        let server = LoopbackServer::start(
            "HTTP/1.1 200 OK",
            serde_json::to_vec(&response).expect("encode response"),
        );
        let backend = RemoteBackend::new(server.url.clone()).unwrap();

        let outcome = dispatch_idle_statement(&backend, "RETURN 1");
        let WorkerOutcome::Failed(diagnostic) = outcome else {
            panic!("expected WorkerOutcome::Failed");
        };
        let StatementFailure::Remote(message) = diagnostic.failure else {
            panic!("expected StatementFailure::Remote");
        };
        assert!(message.contains("committed"));
    }

    /// Phase 6 Slice 5, sub-slice 5b, Story 11 (AC5): `classify_response` is the single truth table
    /// for every case a within-cap HTTP status/body pair can fall into. Each row constructs a
    /// realistic status/body pair independently of `classify_response` itself (never by calling the
    /// same `grax-wire` decoders under test to build its own "expected" value), so the assertions
    /// prove the function's own branching, not a tautology.
    #[test]
    fn classify_response_covers_every_taxonomy_case() {
        use grax_wire::{
            WireErrorCode, WireErrorResponse, WireResponse, WireResponseBody, WireStats,
            WireTerminalBody, WireTerminalEnvelope, WireTerminalReason, WireTerminalStats,
            WireVersion,
        };

        let rows_body = WireResponse {
            handle: None,
            effective_deadline: None,
            format_version: WireVersion::CURRENT,
            body: WireResponseBody::Rows {
                columns: vec!["n".to_string()],
                rows: vec![vec![grax_wire::WireCell::Int(1)]],
                stats: WireStats { rows_returned: 1 },
            },
        };
        let write_body = WireResponse {
            handle: None,
            effective_deadline: None,
            format_version: WireVersion::CURRENT,
            body: WireResponseBody::Write {
                columns: vec!["n".to_string()],
                rows: vec![vec![grax_wire::WireCell::Int(1)]],
                stats: WireStats { rows_returned: 1 },
            },
        };
        let well_formed_failure = WireErrorResponse {
            format_version: WireVersion::CURRENT,
            code: WireErrorCode::InvalidQuery,
            message: grax_core::ErrorCode::from(WireErrorCode::InvalidQuery)
                .public_message()
                .to_string(),
            partial_plan: None,
        };
        let mismatched_message_failure = WireErrorResponse {
            format_version: WireVersion::CURRENT,
            code: WireErrorCode::InvalidQuery,
            message: "not the canonical public message".to_string(),
            partial_plan: None,
        };
        // `WireResponse`'s own `Serialize` impl always encodes the CURRENT version regardless of the
        // in-memory field value (`crates/grax-wire/src/dto.rs`'s own documented guarantee), so a
        // future/unsupported version can't be produced by serializing a `WireResponse` value -- the
        // established pattern elsewhere in this codebase
        // (`grax-wire/tests/phase5_wire.rs::wire_admin_decoders_reject_unsupported_version_before_malformed_payload`)
        // is a hand-crafted raw JSON string instead. `decode_response`'s version probe rejects on the
        // `format_version` field alone before the `body` field is ever structurally parsed, so `body`
        // need not be well-formed here.
        let future_version_response_json =
            format!(r#"{{"format_version":{},"body":null}}"#, u32::MAX);
        let future_version_failure = WireErrorResponse {
            format_version: WireVersion(u32::MAX),
            code: WireErrorCode::InvalidQuery,
            message: grax_core::ErrorCode::from(WireErrorCode::InvalidQuery)
                .public_message()
                .to_string(),
            partial_plan: None,
        };
        let previous = WireVersion::CURRENT.0 - 1;
        let previous_version_response_json =
            format!(r#"{{"format_version":{previous},"body":null}}"#);
        let previous_version_failure = WireErrorResponse {
            format_version: WireVersion(previous),
            ..future_version_failure.clone()
        };
        // A declared row count that disagrees with the delivered rows -- `ConsumerError::
        // RowCountMismatch`: structurally decodable as a `WireResponse`, but consumer-invalid.
        let consumer_shape_failure_body = WireResponse {
            handle: None,
            effective_deadline: None,
            format_version: WireVersion::CURRENT,
            body: WireResponseBody::Rows {
                columns: vec!["n".to_string()],
                rows: vec![vec![grax_wire::WireCell::Int(1)]],
                stats: WireStats { rows_returned: 5 },
            },
        };
        let admitted_terminal_error = WireTerminalEnvelope {
            format_version: WireVersion::CURRENT,
            handle: None,
            effective_deadline: None,
            body: WireTerminalBody::Error {
                code: WireErrorCode::DeadlineExceeded,
                message: grax_core::ErrorCode::DeadlineExceeded
                    .public_message()
                    .to_owned(),
            },
        };
        let admitted_terminal_reason = WireTerminalEnvelope {
            format_version: WireVersion::CURRENT,
            handle: None,
            effective_deadline: None,
            body: WireTerminalBody::Reason {
                reason: WireTerminalReason::AdministrativeTermination,
                stats: WireTerminalStats { rows_returned: 0 },
            },
        };
        let malformed_terminal = WireTerminalEnvelope {
            format_version: WireVersion::CURRENT,
            handle: None,
            effective_deadline: None,
            body: WireTerminalBody::Error {
                code: WireErrorCode::DeadlineExceeded,
                message: "not the canonical public message".to_owned(),
            },
        };

        // (label, status, body, assertion over the produced classification)
        type Case = (
            &'static str,
            u16,
            Vec<u8>,
            fn(&ResponseClassification) -> bool,
        );
        let cases: Vec<Case> = vec![
            (
                "read success",
                200,
                serde_json::to_vec(&rows_body).unwrap(),
                |c| {
                    matches!(
                        c,
                        ResponseClassification::Success(grax_wire::ConsumerOutcome::Rows { .. })
                    )
                },
            ),
            (
                "wrong outcome kind is still Success (caller's job to reject)",
                200,
                serde_json::to_vec(&write_body).unwrap(),
                |c| {
                    matches!(
                        c,
                        ResponseClassification::Success(grax_wire::ConsumerOutcome::Write { .. })
                    )
                },
            ),
            (
                "well-formed server failure",
                500,
                serde_json::to_vec(&well_formed_failure).unwrap(),
                |c| {
                    matches!(
                        c,
                        ResponseClassification::ServerFailure(f) if f.code == WireErrorCode::InvalidQuery
                    )
                },
            ),
            (
                "admitted buffered error terminal is a definitive server failure",
                504,
                serde_json::to_vec(&admitted_terminal_error).unwrap(),
                |c| {
                    matches!(
                        c,
                        ResponseClassification::ServerFailure(f)
                            if f.code == WireErrorCode::DeadlineExceeded
                    )
                },
            ),
            (
                "admitted buffered reason terminal is a definitive reason",
                503,
                serde_json::to_vec(&admitted_terminal_reason).unwrap(),
                |c| {
                    matches!(
                        c,
                        ResponseClassification::TerminalReason(
                            grax_wire::ConsumerTerminal::Reason {
                                reason: WireTerminalReason::AdministrativeTermination,
                                ..
                            }
                        )
                    )
                },
            ),
            (
                "a malformed admitted terminal is never a definitive server failure",
                504,
                serde_json::to_vec(&malformed_terminal).unwrap(),
                |c| matches!(c, ResponseClassification::Malformed(_)),
            ),
            (
                "status/body mismatch: success shape on a failure status",
                500,
                serde_json::to_vec(&rows_body).unwrap(),
                |c| {
                    matches!(
                        c,
                        ResponseClassification::StatusBodyMismatch { status: 500 }
                    )
                },
            ),
            (
                "status/body mismatch: failure shape on a success status",
                200,
                serde_json::to_vec(&well_formed_failure).unwrap(),
                |c| {
                    matches!(
                        c,
                        ResponseClassification::StatusBodyMismatch { status: 200 }
                    )
                },
            ),
            ("malformed json, 2xx", 200, b"not json".to_vec(), |c| {
                matches!(c, ResponseClassification::Malformed(_))
            }),
            ("malformed json, non-2xx", 500, b"not json".to_vec(), |c| {
                matches!(c, ResponseClassification::Malformed(_))
            }),
            (
                "unsupported version, success shape",
                200,
                future_version_response_json.clone().into_bytes(),
                |c| matches!(c, ResponseClassification::Malformed(_)),
            ),
            (
                "unsupported version, failure shape",
                500,
                serde_json::to_vec(&future_version_failure).unwrap(),
                |c| matches!(c, ResponseClassification::Malformed(_)),
            ),
            (
                "previous version, success shape",
                200,
                previous_version_response_json.into_bytes(),
                |c| matches!(c, ResponseClassification::Malformed(_)),
            ),
            (
                "previous version, failure shape",
                500,
                serde_json::to_vec(&previous_version_failure).unwrap(),
                |c| matches!(c, ResponseClassification::Malformed(_)),
            ),
            (
                "message/code mismatch is Malformed, never a definitive ServerFailure",
                500,
                serde_json::to_vec(&mismatched_message_failure).unwrap(),
                |c| matches!(c, ResponseClassification::Malformed(_)),
            ),
            (
                "consumer-shape failure (row count mismatch) is Malformed",
                200,
                serde_json::to_vec(&consumer_shape_failure_body).unwrap(),
                |c| matches!(c, ResponseClassification::Malformed(_)),
            ),
            (
                "cross-status: a 2xx status whose alternate-envelope probe decodes but fails its \
                 own consumer validation (unsupported version) must stay Malformed, never a \
                 StatusBodyMismatch",
                200,
                serde_json::to_vec(&future_version_failure).unwrap(),
                |c| matches!(c, ResponseClassification::Malformed(_)),
            ),
            (
                "cross-status: a non-2xx status whose alternate-envelope probe decodes but fails \
                 its own consumer validation (row count mismatch) must stay Malformed, never a \
                 StatusBodyMismatch",
                500,
                serde_json::to_vec(&consumer_shape_failure_body).unwrap(),
                |c| matches!(c, ResponseClassification::Malformed(_)),
            ),
            (
                "a 3xx status is Redirect regardless of body shape, checked before any JSON decode \
                 (Phase 6 Slice 5, sub-slice 5c, Story 14)",
                302,
                b"".to_vec(),
                |c| matches!(c, ResponseClassification::Redirect { status: 302 }),
            ),
        ];

        for (label, status, body, assertion) in cases {
            let actual = classify_response(status, &body);
            assert!(
                assertion(&actual),
                "case {label:?}: unexpected classification {actual:?}"
            );
        }
    }

    /// Phase 6 Slice 5, sub-slice 5b, Story 11 (AC5): `run_statement` maps a representative subset of
    /// `ResponseClassification`'s own cases (the exhaustive case-by-case proof belongs to
    /// `classify_response_covers_every_taxonomy_case` above) to distinguishable
    /// `StatementFailure::Remote` messages -- in particular, a well-formed server failure now
    /// surfaces the server's own real sanitized message/code instead of Story 6's original generic
    /// "server returned status N" text.
    #[test]
    fn run_statement_maps_each_classification_case_to_a_distinguishable_message() {
        let failure = grax_wire::WireErrorResponse {
            format_version: grax_wire::WireVersion::CURRENT,
            code: grax_wire::WireErrorCode::InvalidQuery,
            message: grax_core::ErrorCode::from(grax_wire::WireErrorCode::InvalidQuery)
                .public_message()
                .to_string(),
            partial_plan: None,
        };
        let server = LoopbackServer::start(
            "HTTP/1.1 400 Bad Request",
            serde_json::to_vec(&failure).unwrap(),
        );
        let backend = RemoteBackend::new(server.url.clone()).unwrap();

        let outcome = dispatch_idle_statement(&backend, "RETURN 1");
        let WorkerOutcome::Failed(diagnostic) = outcome else {
            panic!("expected WorkerOutcome::Failed");
        };
        let StatementFailure::Remote(message) = diagnostic.failure else {
            panic!("expected StatementFailure::Remote");
        };
        assert!(message.contains(&failure.message));
        assert!(message.contains("InvalidQuery"));
    }

    /// Phase 6 Slice 5, sub-slice 5c, Story 10 (AC7): a decoded, well-formed server failure for a
    /// classified write is always `RemoteMutation(DefinitiveServer(..))` -- a matrix over
    /// `Busy`/`Cancelled`/`DeadlineExceeded` (representative queue/admission/pre-commit decisions)
    /// each preserves the server's own real code/message and, critically, is never
    /// `StatementFailure::OutcomeUnknown` -- a definitive server decision must never be relabeled
    /// uncertain (AC7's own explicit requirement).
    #[test]
    fn run_statement_maps_a_server_failure_matrix_to_definitive_server_never_outcome_unknown() {
        for code in [
            grax_wire::WireErrorCode::Busy,
            grax_wire::WireErrorCode::Cancelled,
            grax_wire::WireErrorCode::DeadlineExceeded,
        ] {
            let failure = grax_wire::WireErrorResponse {
                format_version: grax_wire::WireVersion::CURRENT,
                code,
                message: grax_core::ErrorCode::from(code)
                    .public_message()
                    .to_string(),
                partial_plan: None,
            };
            let server = LoopbackServer::start(
                "HTTP/1.1 503 Service Unavailable",
                serde_json::to_vec(&failure).unwrap(),
            );
            let outcome = run_statement(&server.url, "CREATE (n:Person) RETURN n");
            let Err(StatementFailure::RemoteMutation(RemoteMutationFailure::DefinitiveServer(
                decoded_failure,
                _elapsed,
            ))) = outcome
            else {
                panic!("expected {code:?} to be Err(RemoteMutation(DefinitiveServer)), not OutcomeUnknown or anything else");
            };
            assert_eq!(decoded_failure.message, failure.message);
            assert_eq!(decoded_failure.code, code);
        }
    }

    /// S3a-c Story 18: Pass 10's admitted buffered terminal is a complete server decision. An Error
    /// terminal reaches the exact same production `ConsumerFailure` path as a legacy error envelope,
    /// never the mutation-only transport-loss `OutcomeUnknown` path.
    #[test]
    fn admitted_buffered_error_terminal_is_a_definitive_mutation_failure() {
        let terminal = grax_wire::WireTerminalEnvelope {
            format_version: grax_wire::WireVersion::CURRENT,
            handle: Some(grax_wire::WireQueryHandle::from_bytes(
                [42; QUERY_HANDLE_BYTES],
            )),
            effective_deadline: Some(grax_wire::WireEffectiveDeadline {
                timeout_ms: 30_000,
                clamped: false,
            }),
            body: grax_wire::WireTerminalBody::Error {
                code: grax_wire::WireErrorCode::DeadlineExceeded,
                message: grax_core::ErrorCode::DeadlineExceeded
                    .public_message()
                    .to_owned(),
            },
        };
        let server = LoopbackServer::start(
            "HTTP/1.1 504 Gateway Timeout",
            serde_json::to_vec(&terminal).expect("encode terminal"),
        );

        let outcome = run_statement(&server.url, "CREATE (n:Person) RETURN n");
        let Err(StatementFailure::RemoteMutation(RemoteMutationFailure::DefinitiveServer(
            failure,
            _,
        ))) = outcome
        else {
            panic!("a complete error terminal must be a definitive mutation failure");
        };
        assert_eq!(failure.code, grax_wire::WireErrorCode::DeadlineExceeded);
        assert_eq!(
            failure.message,
            grax_core::ErrorCode::DeadlineExceeded.public_message()
        );
    }

    /// A complete reason-bearing terminal is likewise a server decision rather than receipt
    /// truncation. Its reason has no `ConsumerFailure` code, so a mutation reports the already
    /// established definitive-not-applied classification instead.
    #[test]
    fn admitted_buffered_reason_terminal_is_definitively_not_applied() {
        let terminal = grax_wire::WireTerminalEnvelope {
            format_version: grax_wire::WireVersion::CURRENT,
            handle: Some(grax_wire::WireQueryHandle::from_bytes(
                [43; QUERY_HANDLE_BYTES],
            )),
            effective_deadline: Some(grax_wire::WireEffectiveDeadline {
                timeout_ms: 30_000,
                clamped: false,
            }),
            body: grax_wire::WireTerminalBody::Reason {
                reason: grax_wire::WireTerminalReason::AdministrativeTermination,
                stats: grax_wire::WireTerminalStats { rows_returned: 0 },
            },
        };
        let server = LoopbackServer::start(
            "HTTP/1.1 503 Service Unavailable",
            serde_json::to_vec(&terminal).expect("encode terminal"),
        );

        let outcome = run_statement(&server.url, "CREATE (n:Person) RETURN n");
        let Err(StatementFailure::RemoteMutation(RemoteMutationFailure::DefinitelyNotApplied(
            message,
        ))) = outcome
        else {
            panic!("a complete reason terminal must not be OutcomeUnknown");
        };
        assert!(message.contains("AdministrativeTermination"));
    }

    /// Every terminal reason has a distinct, exhaustive client classification. In particular,
    /// CommitCritical is durable success, while Disconnect cannot be a response received by a live
    /// client and is therefore a protocol/consumer failure.
    #[test]
    fn admitted_buffered_reason_terminals_preserve_commit_and_disconnect_truth() {
        for reason in [
            grax_wire::WireTerminalReason::Deadline,
            grax_wire::WireTerminalReason::Cancelled,
            grax_wire::WireTerminalReason::AdministrativeTermination,
        ] {
            let terminal = grax_wire::WireTerminalEnvelope {
                format_version: grax_wire::WireVersion::CURRENT,
                handle: None,
                effective_deadline: None,
                body: grax_wire::WireTerminalBody::Reason {
                    reason,
                    stats: grax_wire::WireTerminalStats { rows_returned: 0 },
                },
            };
            let server = LoopbackServer::start(
                "HTTP/1.1 500 Internal Server Error",
                serde_json::to_vec(&terminal).expect("encode terminal"),
            );
            assert!(
                matches!(
                    run_statement(&server.url, "CREATE (n:Person) RETURN n"),
                    Err(StatementFailure::RemoteMutation(
                        RemoteMutationFailure::DefinitelyNotApplied(_)
                    ))
                ),
                "{reason:?} is a definitive pre-commit write outcome"
            );
        }

        let commit_critical = grax_wire::WireTerminalEnvelope {
            format_version: grax_wire::WireVersion::CURRENT,
            handle: None,
            effective_deadline: None,
            body: grax_wire::WireTerminalBody::Reason {
                reason: grax_wire::WireTerminalReason::CommitCritical,
                stats: grax_wire::WireTerminalStats { rows_returned: 0 },
            },
        };
        let server = LoopbackServer::start(
            "HTTP/1.1 500 Internal Server Error",
            serde_json::to_vec(&commit_critical).expect("encode terminal"),
        );
        assert!(
            matches!(
                run_statement(&server.url, "CREATE (n:Person) RETURN n"),
                Ok(DecodedOutcome::Committed)
            ),
            "CommitCritical acknowledges an already durable write"
        );

        let disconnect = grax_wire::WireTerminalEnvelope {
            format_version: grax_wire::WireVersion::CURRENT,
            handle: None,
            effective_deadline: None,
            body: grax_wire::WireTerminalBody::Reason {
                reason: grax_wire::WireTerminalReason::Disconnect,
                stats: grax_wire::WireTerminalStats { rows_returned: 0 },
            },
        };
        let server = LoopbackServer::start(
            "HTTP/1.1 500 Internal Server Error",
            serde_json::to_vec(&disconnect).expect("encode terminal"),
        );
        assert!(
            matches!(
                run_statement(&server.url, "CREATE (n:Person) RETURN n"),
                Err(StatementFailure::RemoteMutation(
                    RemoteMutationFailure::ProtocolOrConsumer(_)
                ))
            ),
            "a delivered Disconnect terminal is a protocol violation"
        );

        let clean = grax_wire::WireTerminalEnvelope {
            format_version: grax_wire::WireVersion::CURRENT,
            handle: None,
            effective_deadline: None,
            body: grax_wire::WireTerminalBody::Clean {
                stats: grax_wire::WireTerminalStats { rows_returned: 0 },
            },
        };
        let server = LoopbackServer::start(
            "HTTP/1.1 200 OK",
            serde_json::to_vec(&clean).expect("encode terminal"),
        );
        assert!(
            matches!(
                run_statement(&server.url, "CREATE (n:Person) RETURN n"),
                Err(StatementFailure::RemoteMutation(
                    RemoteMutationFailure::ProtocolOrConsumer(_)
                ))
            ),
            "a terminal-only Clean response is complete but invalid"
        );
    }

    #[test]
    fn admitted_buffered_malformed_terminal_is_a_complete_protocol_failure() {
        let malformed_terminal = grax_wire::WireTerminalEnvelope {
            format_version: grax_wire::WireVersion::CURRENT,
            handle: None,
            effective_deadline: None,
            body: grax_wire::WireTerminalBody::Error {
                code: grax_wire::WireErrorCode::DeadlineExceeded,
                message: "not the canonical public message".to_owned(),
            },
        };
        let server = LoopbackServer::start(
            "HTTP/1.1 500 Internal Server Error",
            serde_json::to_vec(&malformed_terminal).expect("encode malformed terminal"),
        );
        assert!(
            matches!(
                run_statement(&server.url, "CREATE (n:Person) RETURN n"),
                Err(StatementFailure::RemoteMutation(
                    RemoteMutationFailure::ProtocolOrConsumer(_)
                ))
            ),
            "a complete malformed terminal is never OutcomeUnknown"
        );
    }

    #[test]
    fn a_complete_terminal_receipt_outranks_late_owner_cancellation() {
        let terminal = grax_wire::WireTerminalEnvelope {
            format_version: grax_wire::WireVersion::CURRENT,
            handle: None,
            effective_deadline: None,
            body: grax_wire::WireTerminalBody::Error {
                code: grax_wire::WireErrorCode::DeadlineExceeded,
                message: grax_core::ErrorCode::DeadlineExceeded
                    .public_message()
                    .to_owned(),
            },
        };
        let server = LoopbackServer::start(
            "HTTP/1.1 504 Gateway Timeout",
            serde_json::to_vec(&terminal).expect("encode terminal"),
        );
        let owner = std::sync::Arc::new(RemoteRequestOwner::new(RequestAttempt::new()));
        let (reached_tx, reached_rx) = std::sync::mpsc::channel();
        let (resume_tx, resume_rx) = std::sync::mpsc::channel();
        let _hook_guard = set_before_complete_receipt_return_hook_for_test(move || {
            reached_tx
                .send(())
                .expect("test observes the complete receipt boundary");
            resume_rx
                .recv()
                .expect("test releases the completed receipt");
        });

        let worker_owner = std::sync::Arc::clone(&owner);
        let url = server.url.clone();
        let worker = std::thread::spawn(move || {
            run_statement_with_owner(&url, "CREATE (n:Person) RETURN n", &worker_owner)
        });
        reached_rx
            .recv_timeout(std::time::Duration::from_secs(10))
            .expect("the terminal was fully received and classified");
        owner.cancel();
        assert!(
            owner.is_cancelled_for_test(),
            "the late cancellation reached the real owner"
        );
        resume_tx
            .send(())
            .expect("release the completed receipt return");

        let outcome = worker.join().expect("worker does not panic");
        assert!(
            matches!(
                outcome,
                Err(StatementFailure::RemoteMutation(
                    RemoteMutationFailure::DefinitiveServer(_, _)
                ))
            ),
            "a late cancellation cannot replace a complete terminal with OutcomeUnknown"
        );
    }

    #[test]
    fn a_complete_protocol_receipt_reconciles_a_prior_owner_cancellation() {
        let server = LoopbackServer::start_with_raw_response(
            b"HTTP/1.1 200 OK\r\nContent-Length: 999999999\r\n\r\n",
        );
        let owner = std::sync::Arc::new(RemoteRequestOwner::new(RequestAttempt::new()));
        let (reached_tx, reached_rx) = std::sync::mpsc::channel();
        let (resume_tx, resume_rx) = std::sync::mpsc::channel();
        let _hook_guard = set_before_complete_receipt_claim_hook_for_test(move || {
            reached_tx
                .send(())
                .expect("test observes the complete protocol receipt");
            resume_rx
                .recv()
                .expect("test releases the receipt transition");
        });

        let worker_owner = std::sync::Arc::clone(&owner);
        let url = server.url.clone();
        let worker = std::thread::spawn(move || {
            run_statement_with_owner(&url, "CREATE (n:Person) RETURN n", &worker_owner)
        });
        reached_rx
            .recv_timeout(std::time::Duration::from_secs(10))
            .expect("the full protocol receipt reached its transition");
        owner.cancel();
        assert_eq!(
            owner.attempt.current_state_for_test(),
            TERMINAL_ABANDONED_AFTER_DISPATCH,
            "the cancellation claims the provisional post-dispatch state first"
        );
        resume_tx
            .send(())
            .expect("record the complete protocol receipt");

        let outcome = worker.join().expect("worker does not panic");
        assert!(
            matches!(
                outcome,
                Err(StatementFailure::RemoteMutation(
                    RemoteMutationFailure::ProtocolOrConsumer(_)
                ))
            ),
            "a complete protocol receipt cannot be reclassified as OutcomeUnknown"
        );
        assert_eq!(
            owner.attempt.current_state_for_test(),
            TERMINAL_COMPLETE_RECEIPT,
            "the complete receipt reconciles the provisional cancellation"
        );
    }

    /// Phase 6 Slice 6b, Story 9 (AC7): a `Read`-mode server failure that carries a genuine partial
    /// profiled plan is no longer discarded into a bare `Remote(String)` -- it is carried as
    /// `RemotePartialProfile`, structurally preserving the plan `decode_failure_fields` (grax-wire)
    /// already validated before this value could exist.
    #[test]
    fn remote_read_server_failure_with_a_partial_plan_is_carried_not_discarded() {
        let partial_plan = profiled_plan_fixture();
        let failure = grax_wire::WireErrorResponse {
            format_version: grax_wire::WireVersion::CURRENT,
            code: grax_wire::WireErrorCode::Busy,
            message: grax_core::ErrorCode::from(grax_wire::WireErrorCode::Busy)
                .public_message()
                .to_string(),
            partial_plan: Some(partial_plan.clone()),
        };
        let server = LoopbackServer::start(
            "HTTP/1.1 503 Service Unavailable",
            serde_json::to_vec(&failure).unwrap(),
        );

        let outcome = run_statement(&server.url, "PROFILE MATCH (n) RETURN n");
        let Err(StatementFailure::RemotePartialProfile {
            message,
            partial_plan: decoded_plan,
            elapsed,
        }) = outcome
        else {
            panic!("expected Err(StatementFailure::RemotePartialProfile), got a different outcome");
        };
        assert_eq!(decoded_plan, partial_plan);
        assert_eq!(
            message,
            format!(
                "request to {} failed: {} (Busy)",
                server.url, failure.message
            )
        );
        // Phase 6 Slice 6, sub-slice 6c, Story 4 (AC2): `elapsed` is a real round-trip measurement
        // carried on the value itself, not a placeholder -- round-1 review finding: a bare
        // "the summary line contains the text" check would still pass for `Duration::ZERO`, so this
        // asserts the carried value is genuinely nonzero (a real `connect`+`write`+`read` round trip
        // through a live TCP loopback socket always takes measurable wall time) before also
        // confirming it drives the summary line correctly.
        assert!(
            elapsed > std::time::Duration::ZERO,
            "expected a genuine nonzero round-trip measurement, not a placeholder"
        );
        let rendered_on = grax_cli::render_plan_table_timed(
            &decoded_plan,
            Some(grax_cli::PlanSummary {
                kind: grax_cli::PlanSummaryKind::Profile,
                elapsed,
            }),
        );
        assert!(
            rendered_on.contains("PROFILE elapsed"),
            "expected the carried elapsed to produce a summary line, got: {rendered_on:?}"
        );
        let rendered_off = grax_cli::render_plan_table_timed(&decoded_plan, None);
        assert!(!rendered_off.contains("PROFILE elapsed"));
    }

    /// Phase 6 Slice 6b, Story 9 (AC7 regression): the ordinary case -- a `Read`-mode server failure
    /// with no partial plan -- is completely unaffected by Story 9's own new branch; it still
    /// constructs the exact same `Remote(String)` message the pre-existing code always produced
    /// (round-1 review finding: strengthened from a `.contains` check to the full exact string, since
    /// the two production format expressions are visibly byte-identical and the test should prove
    /// that, not merely gesture at it).
    #[test]
    fn remote_read_server_failure_without_a_partial_plan_still_constructs_remote() {
        let failure = grax_wire::WireErrorResponse {
            format_version: grax_wire::WireVersion::CURRENT,
            code: grax_wire::WireErrorCode::Busy,
            message: grax_core::ErrorCode::from(grax_wire::WireErrorCode::Busy)
                .public_message()
                .to_string(),
            partial_plan: None,
        };
        let server = LoopbackServer::start(
            "HTTP/1.1 503 Service Unavailable",
            serde_json::to_vec(&failure).unwrap(),
        );

        let outcome = run_statement(&server.url, "PROFILE MATCH (n) RETURN n");
        let Err(StatementFailure::Remote(message)) = outcome else {
            panic!("expected Err(StatementFailure::Remote), got a different outcome");
        };
        assert_eq!(
            message,
            format!(
                "request to {} failed: {} (Busy)",
                server.url, failure.message
            )
        );
    }

    /// Phase 6 Slice 6b, Story 9 (AC7, round-1 review finding): a genuinely profiled plan attached to
    /// a server failure for a statement that was NOT itself `PROFILE`-modified must never masquerade
    /// as a partial profile -- `check_plan` has no way to know the original request's own modifier,
    /// so this client-side admission check is the only place that can catch it.
    #[test]
    fn remote_read_server_failure_with_a_plan_for_a_non_profile_statement_does_not_masquerade() {
        let failure = grax_wire::WireErrorResponse {
            format_version: grax_wire::WireVersion::CURRENT,
            code: grax_wire::WireErrorCode::Busy,
            message: grax_core::ErrorCode::from(grax_wire::WireErrorCode::Busy)
                .public_message()
                .to_string(),
            partial_plan: Some(profiled_plan_fixture()),
        };
        let server = LoopbackServer::start(
            "HTTP/1.1 503 Service Unavailable",
            serde_json::to_vec(&failure).unwrap(),
        );

        let outcome = run_statement(&server.url, "RETURN 1");
        let Err(StatementFailure::Remote(message)) = outcome else {
            panic!(
                "expected the unrelated plan to be dropped, yielding Err(StatementFailure::Remote), \
                 got a different outcome"
            );
        };
        assert_eq!(
            message,
            format!(
                "request to {} failed: {} (Busy)",
                server.url, failure.message
            )
        );
    }

    /// Phase 6 Slice 6b, Story 9 (AC7, round-1 review finding): a well-formed but UNPROFILED plan
    /// (the shape `check_plan` accepts just as validly as a profiled one, since it only enforces
    /// uniformity, not "must be profiled") attached to a `PROFILE` statement's own failure must not
    /// masquerade as a genuine partial profile either -- ADR-064's own contract requires every node
    /// of a real partial `PROFILE` tree to be profiled.
    #[test]
    fn remote_read_server_failure_with_an_unprofiled_plan_for_a_profile_statement_does_not_masquerade(
    ) {
        let failure = grax_wire::WireErrorResponse {
            format_version: grax_wire::WireVersion::CURRENT,
            code: grax_wire::WireErrorCode::Busy,
            message: grax_core::ErrorCode::from(grax_wire::WireErrorCode::Busy)
                .public_message()
                .to_string(),
            partial_plan: Some(unprofiled_plan_fixture()),
        };
        let server = LoopbackServer::start(
            "HTTP/1.1 503 Service Unavailable",
            serde_json::to_vec(&failure).unwrap(),
        );

        let outcome = run_statement(&server.url, "PROFILE MATCH (n) RETURN n");
        let Err(StatementFailure::Remote(message)) = outcome else {
            panic!(
                "expected the unprofiled plan to be dropped, yielding Err(StatementFailure::Remote), \
                 got a different outcome"
            );
        };
        assert_eq!(
            message,
            format!(
                "request to {} failed: {} (Busy)",
                server.url, failure.message
            )
        );
    }

    /// Phase 6 Slice 6b, Story 9 (AC7, round-1 review finding): the write-mode mirror of the
    /// non-profile-statement masquerade test above -- a genuinely profiled plan attached to an
    /// ordinary write's own failure must be stripped before `RemoteMutationFailure::DefinitiveServer`
    /// wraps it, not carried verbatim.
    #[test]
    fn remote_write_server_failure_with_a_plan_for_a_non_profile_statement_does_not_masquerade() {
        let failure = grax_wire::WireErrorResponse {
            format_version: grax_wire::WireVersion::CURRENT,
            code: grax_wire::WireErrorCode::Busy,
            message: grax_core::ErrorCode::from(grax_wire::WireErrorCode::Busy)
                .public_message()
                .to_string(),
            partial_plan: Some(profiled_plan_fixture()),
        };
        let server = LoopbackServer::start(
            "HTTP/1.1 503 Service Unavailable",
            serde_json::to_vec(&failure).unwrap(),
        );

        let outcome = run_statement(&server.url, "CREATE (n:Person) RETURN n");
        let Err(StatementFailure::RemoteMutation(RemoteMutationFailure::DefinitiveServer(
            decoded_failure,
            _elapsed,
        ))) = outcome
        else {
            panic!("expected Err(RemoteMutation(DefinitiveServer(..))), got a different outcome");
        };
        assert_eq!(
            decoded_failure.partial_plan, None,
            "an unrelated plan attached to an ordinary write's failure must be stripped, not carried"
        );
    }

    /// Phase 6 Slice 6b, Story 9 (AC7, round-1 review finding): the write-mode mirror of the
    /// unprofiled-plan masquerade test above.
    #[test]
    fn remote_write_server_failure_with_an_unprofiled_plan_for_a_profile_write_does_not_masquerade()
    {
        let failure = grax_wire::WireErrorResponse {
            format_version: grax_wire::WireVersion::CURRENT,
            code: grax_wire::WireErrorCode::Busy,
            message: grax_core::ErrorCode::from(grax_wire::WireErrorCode::Busy)
                .public_message()
                .to_string(),
            partial_plan: Some(unprofiled_plan_fixture()),
        };
        let server = LoopbackServer::start(
            "HTTP/1.1 503 Service Unavailable",
            serde_json::to_vec(&failure).unwrap(),
        );

        let outcome = run_statement(&server.url, "PROFILE CREATE (n:Person) RETURN n");
        let Err(StatementFailure::RemoteMutation(RemoteMutationFailure::DefinitiveServer(
            decoded_failure,
            _elapsed,
        ))) = outcome
        else {
            panic!("expected Err(RemoteMutation(DefinitiveServer(..))), got a different outcome");
        };
        assert_eq!(
            decoded_failure.partial_plan, None,
            "an unprofiled plan attached to a PROFILE-write's own failure must be stripped, not \
             carried"
        );
    }

    /// Phase 6 Slice 6b, Story 9 (AC7, round-2 review finding): a positive production-path proof
    /// that a genuine `PROFILE`-write's own partial plan survives `genuine_partial_plan`'s admission
    /// gate through the real `run_statement_with_owner` construction site -- the four masquerade
    /// tests above only prove the gate rejects a mismatch, which alone could not distinguish a gate
    /// that rejects EVERYTHING (a bug that also drops every valid write plan) from one that correctly
    /// discriminates. This is the write-mode counterpart to
    /// `remote_read_server_failure_with_a_partial_plan_is_carried_not_discarded`.
    #[test]
    fn remote_write_server_failure_with_a_genuinely_profiled_plan_survives_the_admission_gate() {
        let partial_plan = profiled_plan_fixture();
        let failure = grax_wire::WireErrorResponse {
            format_version: grax_wire::WireVersion::CURRENT,
            code: grax_wire::WireErrorCode::Busy,
            message: grax_core::ErrorCode::from(grax_wire::WireErrorCode::Busy)
                .public_message()
                .to_string(),
            partial_plan: Some(partial_plan.clone()),
        };
        let server = LoopbackServer::start(
            "HTTP/1.1 503 Service Unavailable",
            serde_json::to_vec(&failure).unwrap(),
        );

        let outcome = run_statement(&server.url, "PROFILE CREATE (n:Person) RETURN n");
        let Err(StatementFailure::RemoteMutation(RemoteMutationFailure::DefinitiveServer(
            decoded_failure,
            elapsed,
        ))) = outcome
        else {
            panic!("expected Err(RemoteMutation(DefinitiveServer(..))), got a different outcome");
        };
        assert_eq!(decoded_failure.partial_plan, Some(partial_plan.clone()));
        // Phase 6 Slice 6, sub-slice 6c, Story 4 (AC2): the write-classified mirror of the read-side
        // elapsed proof -- confirmed genuinely nonzero (round-1 review finding), then confirmed to
        // drive the summary line.
        assert!(
            elapsed > std::time::Duration::ZERO,
            "expected a genuine nonzero round-trip measurement, not a placeholder"
        );
        let rendered_on = grax_cli::render_plan_table_timed(
            &partial_plan,
            Some(grax_cli::PlanSummary {
                kind: grax_cli::PlanSummaryKind::Profile,
                elapsed,
            }),
        );
        assert!(rendered_on.contains("PROFILE elapsed"));
    }

    /// Phase 6 Slice 6b, holistic-review finding: the generic `Rows` admission arm originally
    /// checked only `request.mode`, which an `EXPLAIN`-modified read ALSO carries (a modifier never
    /// changes `WireExecutionMode`) -- so a server answering an `EXPLAIN` request with an ordinary
    /// `Rows` outcome (instead of the `Plan` it must return) was silently admitted and rendered as a
    /// table, never caught as the protocol mismatch it is. This is the mirror image of
    /// `remote_explain_rejects_a_profiled_plan_as_a_protocol_mismatch` (which proves the *other*
    /// direction: `Plan` rejected when malformed) -- this proves `Rows` is rejected when an `EXPLAIN`
    /// request receives it instead of the `Plan` it must.
    #[test]
    fn remote_explain_rejects_a_rows_outcome_as_a_protocol_mismatch() {
        let response = grax_wire::WireResponse {
            handle: None,
            effective_deadline: None,
            format_version: grax_wire::WireVersion::CURRENT,
            body: grax_wire::WireResponseBody::Rows {
                columns: vec!["n".to_string()],
                rows: vec![vec![grax_wire::WireCell::Int(1)]],
                stats: grax_wire::WireStats { rows_returned: 1 },
            },
        };
        let server =
            LoopbackServer::start("HTTP/1.1 200 OK", serde_json::to_vec(&response).unwrap());

        let outcome = run_statement(&server.url, "EXPLAIN MATCH (n) RETURN n");
        assert!(
            matches!(outcome, Err(StatementFailure::Remote(_))),
            "an EXPLAIN request receiving Rows instead of Plan must be rejected, not rendered as a \
             table"
        );
    }

    /// Phase 6 Slice 6b, holistic-review finding: the `PROFILE`-read mirror of the `EXPLAIN` test
    /// above -- a read-class `PROFILE` receiving an ordinary `Rows` outcome (with no profile
    /// annotations at all) must be rejected, not silently rendered as a plain table missing the
    /// rows/work/coarse-time AC2 requires.
    #[test]
    fn remote_profile_of_a_read_rejects_a_rows_outcome_as_a_protocol_mismatch() {
        let response = grax_wire::WireResponse {
            handle: None,
            effective_deadline: None,
            format_version: grax_wire::WireVersion::CURRENT,
            body: grax_wire::WireResponseBody::Rows {
                columns: vec!["n".to_string()],
                rows: vec![vec![grax_wire::WireCell::Int(1)]],
                stats: grax_wire::WireStats { rows_returned: 1 },
            },
        };
        let server =
            LoopbackServer::start("HTTP/1.1 200 OK", serde_json::to_vec(&response).unwrap());

        let outcome = run_statement(&server.url, "PROFILE MATCH (n) RETURN n");
        assert!(
            matches!(outcome, Err(StatementFailure::Remote(_))),
            "a PROFILE read receiving Rows instead of a profiled Plan must be rejected, not \
             rendered as a table"
        );
    }

    /// Phase 6 Slice 6b, holistic-review finding: the write-mode mirror above -- a `PROFILE`-write
    /// receiving an ordinary `Write` outcome (instead of the profiled `Plan` or the ADR-037
    /// `Committed` fallback it must return) must be rejected, not silently admitted as an
    /// unprofiled success.
    #[test]
    fn remote_profile_of_a_write_rejects_a_write_outcome_as_a_protocol_mismatch() {
        let response = grax_wire::WireResponse {
            handle: None,
            effective_deadline: None,
            format_version: grax_wire::WireVersion::CURRENT,
            body: grax_wire::WireResponseBody::Write {
                columns: vec!["n".to_string()],
                rows: vec![vec![grax_wire::WireCell::Int(1)]],
                stats: grax_wire::WireStats { rows_returned: 1 },
            },
        };
        let server =
            LoopbackServer::start("HTTP/1.1 200 OK", serde_json::to_vec(&response).unwrap());

        let outcome = run_statement(&server.url, "PROFILE CREATE (n:Person) RETURN n");
        assert!(
            matches!(
                outcome,
                Err(StatementFailure::RemoteMutation(
                    RemoteMutationFailure::ProtocolOrConsumer(_)
                ))
            ),
            "a PROFILE-write receiving Write instead of Plan/Committed must be rejected, not \
             silently admitted"
        );
    }

    /// Phase 6 Slice 6b, holistic-review finding (the most severe of the batch): a `PROFILE`-wrapped
    /// DDL statement ALWAYS returns the server's `ErrorCode::UnsupportedStatement` path -- it never
    /// durably commits or registers anything, so it has NO legitimate success
    /// shape at all. Before this fix, a malformed/adversarial response using any of `Write`/`Ddl`/
    /// `Committed` was silently admitted anyway; a `Ddl` response in particular would have rendered
    /// a fabricated job registration for a statement AC6 requires to register none.
    #[test]
    fn remote_profile_of_ddl_rejects_every_success_outcome_as_a_protocol_mismatch() {
        let bodies = [
            grax_wire::WireResponseBody::Write {
                columns: vec!["n".to_string()],
                rows: vec![vec![grax_wire::WireCell::Int(1)]],
                stats: grax_wire::WireStats { rows_returned: 1 },
            },
            grax_wire::WireResponseBody::Ddl {
                job_id: 1,
                index_id: 1,
                generation: 1,
                state: grax_wire::WireIndexJobState::Online,
            },
            grax_wire::WireResponseBody::Committed,
        ];
        for body in bodies {
            let response = grax_wire::WireResponse {
                handle: None,
                effective_deadline: None,
                format_version: grax_wire::WireVersion::CURRENT,
                body,
            };
            let server =
                LoopbackServer::start("HTTP/1.1 200 OK", serde_json::to_vec(&response).unwrap());

            let outcome = run_statement(&server.url, "PROFILE CREATE INDEX ON :Person(name)");
            assert!(
                matches!(
                    outcome,
                    Err(StatementFailure::RemoteMutation(
                        RemoteMutationFailure::ProtocolOrConsumer(_)
                    ))
                ),
                "a PROFILE-wrapped DDL statement has no legitimate success shape and must be \
                 rejected regardless of which success kind a malformed response uses"
            );
        }
    }

    /// Phase 6 Slice 5, sub-slice 5c, Story 10 (AC7): `Committed` is decoded success for either a
    /// write or a direct DDL statement, rendered through the exact same shared renderers
    /// (`grax_cli::render_committed_table/_json/_ndjson`) Story 2 already landed -- exact-string
    /// equality for all three formats, since `Committed` rendering embeds no timing at all.
    #[test]
    fn execute_idle_statement_renders_committed_as_success_for_write_and_ddl_in_every_format() {
        let response = grax_wire::WireResponse {
            handle: None,
            effective_deadline: None,
            format_version: grax_wire::WireVersion::CURRENT,
            body: grax_wire::WireResponseBody::Committed,
        };
        let encoded = serde_json::to_vec(&response).expect("encode response");

        for (label, statement) in [
            ("write", "CREATE (n:Person) RETURN n"),
            ("direct DDL", "CREATE INDEX ON :Person(name)"),
        ] {
            for format in [
                crate::FormatSelection::Table,
                crate::FormatSelection::Json,
                crate::FormatSelection::Ndjson,
            ] {
                let server = LoopbackServer::start("HTTP/1.1 200 OK", encoded.clone());
                let backend = RemoteBackend::new(server.url.clone()).unwrap();
                let outcome = dispatch_idle_statement_with_format(&backend, statement, format);
                let WorkerOutcome::Rendered(RenderedStatement { rendered, .. }) = outcome else {
                    panic!("expected WorkerOutcome::Rendered for {label} in {format:?}");
                };
                let expected = match format {
                    crate::FormatSelection::Table => grax_cli::render_committed_table(),
                    crate::FormatSelection::Json => {
                        grax_cli::render_committed_json().expect("render committed JSON")
                    }
                    crate::FormatSelection::Ndjson => {
                        grax_cli::render_committed_ndjson().expect("render committed NDJSON")
                    }
                };
                assert_eq!(
                    rendered, expected,
                    "{label} in {format:?} must exactly match the canonical Committed renderer's \
                     own output"
                );
            }
        }
    }

    /// Phase 6 Slice 5, sub-slice 5c, Story 11 (AC3): URL validation and connect failures for a
    /// classified write are `RemoteMutation(DefinitelyNotApplied(..))`, not the generic `Remote`
    /// error a read would still get. The request-serialization failure path
    /// (`grax_wire::to_json`) shares the identical `pre_dispatch_failure` classifier (see the plan
    /// document's own "Current state" section for why it has no dedicated fixture: `WireRequest`'s
    /// own fields give `serde_json` no realistic failure mode to trigger).
    #[test]
    fn run_statement_classifies_url_and_connect_failures_as_definitely_not_applied_for_a_write() {
        let outcome = run_statement("ftp://example.invalid", "CREATE (n:Person) RETURN n");
        let Err(StatementFailure::RemoteMutation(RemoteMutationFailure::DefinitelyNotApplied(
            reason,
        ))) = outcome
        else {
            panic!("expected an unrecognized URL scheme to be DefinitelyNotApplied");
        };
        assert!(
            reason.contains("ftp://example.invalid") && reason.contains("http://"),
            "expected the preserved reason to name the rejected URL and the required scheme, got: \
             {reason:?}"
        );

        // A `TcpListener` bound then immediately dropped frees its ephemeral port back to the OS
        // without anything ever listening on it again, giving a real, deterministic connection
        // refusal -- no bytes are ever exchanged, and no long-lived resource is held open.
        let listener =
            std::net::TcpListener::bind("127.0.0.1:0").expect("bind a throwaway listener");
        let addr = listener
            .local_addr()
            .expect("read the throwaway listener's local addr");
        drop(listener);
        let url = format!("http://{addr}");
        let outcome = run_statement(&url, "CREATE (n:Person) RETURN n");
        let Err(StatementFailure::RemoteMutation(RemoteMutationFailure::DefinitelyNotApplied(
            reason,
        ))) = outcome
        else {
            panic!("expected a refused connection to be DefinitelyNotApplied");
        };
        assert!(
            reason.contains(&url),
            "expected the preserved reason to name the connect target, got: {reason:?}"
        );
    }

    /// Phase 6 Slice 5, sub-slice 5e, Story 1b: the production bound is exactly 10 seconds -- a
    /// direct assertion, since no behavioral test can affordably exercise that real value end-to-end.
    #[test]
    fn connect_timeout_is_exactly_ten_seconds() {
        assert_eq!(CONNECT_TIMEOUT, std::time::Duration::from_secs(10));
    }

    /// Phase 6 Slice 5, sub-slice 5e, Story 1b: an ordinary fast local connect through the new
    /// helper is unaffected -- it succeeds, and well under even a short overridden bound, proving no
    /// regression for the common case.
    #[test]
    fn connect_with_bounded_timeout_succeeds_for_an_ordinary_fast_local_connect() {
        struct ResetOverrideOnDrop;
        impl Drop for ResetOverrideOnDrop {
            fn drop(&mut self) {
                set_connect_timeout_override_for_test(None);
            }
        }
        let _reset_guard = ResetOverrideOnDrop;
        set_connect_timeout_override_for_test(Some(std::time::Duration::from_millis(300)));

        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind a real listener");
        let addr = listener
            .local_addr()
            .expect("read the listener's local addr");
        let accept_thread = std::thread::spawn(move || listener.accept());

        let started = std::time::Instant::now();
        let stream = connect_with_bounded_timeout(&addr.to_string())
            .expect("an ordinary local connect must succeed");
        assert!(
            started.elapsed() < std::time::Duration::from_millis(300),
            "an ordinary successful connect must not be slowed down by the bounding mechanism"
        );
        drop(stream);
        accept_thread
            .join()
            .expect("the accepting thread must not panic")
            .expect("the server side must observe the accepted connection");
    }

    /// Phase 6 Slice 5, sub-slice 5e, Story 1b (round-1 review finding), REWRITTEN by 5e's holistic
    /// review: the PRIMARY, fully deterministic proof that the current bound reaches the connect
    /// attempts -- zero network I/O, zero dependency on real routing or firewall behaviour.
    ///
    /// The previous version passed `"127.0.0.1:1"` to the whole resolve-then-connect helper and asserted
    /// each attempt received the FULL bound. Two problems, both found by the holistic review: that host
    /// resolves to exactly one address, so the test could not observe multi-candidate behaviour at all;
    /// and "each attempt receives the full bound" was the actual defect, not the property -- N blackholed
    /// addresses meant N x 10s while a Ctrl-C had already claimed the generation.
    ///
    /// This drives `connect_candidates_within` with an injected candidate list, so the number of
    /// candidates is this test's to choose, and asserts the budget is SHARED: the first attempt gets
    /// (essentially) the whole bound, each subsequent attempt gets strictly less than its predecessor,
    /// and no attempt ever gets more than what remains.
    #[test]
    fn connect_candidates_within_shares_one_budget_across_every_resolved_candidate() {
        let bound = std::time::Duration::from_millis(300);
        let slice = bound / 6;
        let addrs: Vec<std::net::SocketAddr> = vec![
            "127.0.0.1:1".parse().unwrap(),
            "127.0.0.2:1".parse().unwrap(),
            "127.0.0.3:1".parse().unwrap(),
        ];

        let mut observed = Vec::new();
        let started = std::time::Instant::now();
        let result = connect_candidates_within(
            "synthetic-host:1",
            &addrs,
            bound,
            started + bound,
            |_addr, remaining| {
                observed.push(remaining);
                // Consume a real slice of the shared budget, so the NEXT candidate must observe less.
                std::thread::sleep(slice);
                Err(std::io::Error::other("synthetic, no real I/O"))
            },
        );

        assert!(result.is_err(), "the synthetic attempt always fails");
        assert_eq!(
            observed.len(),
            addrs.len(),
            "every candidate must be attempted while budget remains"
        );
        assert!(
            observed[0] <= bound,
            "no attempt may ever be given more than the bound, got {:?}",
            observed[0]
        );
        for pair in observed.windows(2) {
            assert!(
                pair[1] < pair[0],
                "each candidate must see strictly LESS remaining budget than its predecessor -- a \
                 per-candidate bound would hand every one the same value: {observed:?}"
            );
        }
        // The whole phase, not each attempt, is what the bound governs. Generous slack: this asserts
        // the absence of N x bound multiplication, not scheduler precision.
        assert!(
            started.elapsed() < bound * 2,
            "three candidates must share one budget rather than each taking a fresh one, took {:?}",
            started.elapsed()
        );
    }

    /// The other half of the shared budget: once it is exhausted, remaining candidates are not
    /// attempted at all. Without this, "shares one budget" could be satisfied by a version that still
    /// walked every candidate with a zero-ish duration -- and `TcpStream::connect_timeout` explicitly
    /// rejects a zero `Duration`, so that version would also be a real bug.
    #[test]
    fn connect_candidates_within_stops_attempting_once_the_budget_is_exhausted() {
        let bound = std::time::Duration::from_millis(120);
        let addrs: Vec<std::net::SocketAddr> = vec![
            "127.0.0.1:1".parse().unwrap(),
            "127.0.0.2:1".parse().unwrap(),
            "127.0.0.3:1".parse().unwrap(),
        ];

        let mut observed = 0usize;
        // An ALREADY-EXPIRED deadline: the first candidate must not be attempted at all.
        let expired = std::time::Instant::now() - std::time::Duration::from_secs(1);
        let result =
            connect_candidates_within("synthetic-host:1", &addrs, bound, expired, |_a, _r| {
                observed += 1;
                Err(std::io::Error::other("synthetic, no real I/O"))
            });

        assert_eq!(
            observed, 0,
            "an exhausted budget must attempt no candidate at all"
        );
        let error = result.expect_err("an exhausted budget cannot produce a connection");
        assert_eq!(
            error.kind(),
            std::io::ErrorKind::TimedOut,
            "an exhausted budget with no prior attempt must report a timeout"
        );
    }

    /// Resolution spends from the same budget as the attempts. An IP literal takes the fast path: a pure
    /// syntactic parse, so it needs no timeout, spawns no thread, and can leak nothing. Asserted with a
    /// ZERO budget precisely to prove no waiting is involved -- with a helper thread this would have been
    /// a race (round-2 review finding: the previous version of this test used a zero budget against the
    /// threaded path, where `recv_timeout` checks for an already-buffered message before checking the
    /// expired deadline, so a fast resolver thread could legally make it return `Ok`).
    #[test]
    fn resolve_within_parses_an_ip_literal_without_waiting_or_spawning() {
        let before = LIVE_RESOLVERS.load(std::sync::atomic::Ordering::Acquire);
        let resolved = resolve_within("127.0.0.1:1", std::time::Instant::now())
            .expect("an IP literal must resolve with no budget at all");
        assert_eq!(
            resolved,
            vec!["127.0.0.1:1".parse::<std::net::SocketAddr>().unwrap()]
        );
        assert_eq!(
            LIVE_RESOLVERS.load(std::sync::atomic::Ordering::Acquire),
            before,
            "the IP-literal fast path must not spawn a resolver thread at all"
        );
    }

    /// Both IPv4 and IPv6 literal forms take the fast path -- an IPv6 authority is bracketed, and getting
    /// that wrong would silently push every IPv6 target onto the threaded resolver.
    #[test]
    fn resolve_socket_addr_literal_recognizes_both_literal_families_and_rejects_hostnames() {
        assert!(resolve_socket_addr_literal("127.0.0.1:7687").is_some());
        assert!(resolve_socket_addr_literal("[::1]:7687").is_some());
        // Hostnames need a real resolver, including `localhost` -- which is exactly why refusing
        // non-literals outright was never an option.
        assert!(resolve_socket_addr_literal("localhost:7687").is_none());
        assert!(resolve_socket_addr_literal("example.com:7687").is_none());
    }

    /// The bound that makes a wedged resolver survivable (round-2 review finding): a blocked
    /// `getaddrinfo` cannot be cancelled, so a timed-out resolution leaves its thread running. Once
    /// `MAX_LIVE_RESOLVERS` are outstanding, a further hostname resolution is REFUSED immediately rather
    /// than spawning thread N+1 -- which is what keeps repeated cancel/recover cycles from leaking
    /// unboundedly, as AC3 requires.
    ///
    /// Saturates the counter directly rather than by wedging real resolutions, so the test is
    /// deterministic and does no DNS: the refusal happens before any resolver work is attempted.
    #[test]
    fn resolve_within_refuses_to_spawn_past_the_live_resolver_cap() {
        use std::sync::atomic::Ordering;

        struct RestoreCount(usize);
        impl Drop for RestoreCount {
            fn drop(&mut self) {
                LIVE_RESOLVERS.store(self.0, Ordering::Release);
            }
        }
        let _restore = RestoreCount(LIVE_RESOLVERS.load(Ordering::Acquire));
        LIVE_RESOLVERS.store(MAX_LIVE_RESOLVERS, Ordering::Release);

        // A generous deadline: the point is that it returns IMMEDIATELY regardless, without waiting.
        let started = std::time::Instant::now();
        let error = resolve_within(
            "a-hostname-that-is-never-resolved.invalid:1",
            std::time::Instant::now() + std::time::Duration::from_secs(30),
        )
        .expect_err("a saturated resolver cap must refuse");

        assert_eq!(
            error.kind(),
            std::io::ErrorKind::TimedOut,
            "a refusal must be indistinguishable from a budget-exhausted attempt, so no caller has to \
             special-case it"
        );
        assert!(
            started.elapsed() < std::time::Duration::from_secs(1),
            "the refusal must be immediate, not a wait: {:?}",
            started.elapsed()
        );
        assert_eq!(
            LIVE_RESOLVERS.load(Ordering::Acquire),
            MAX_LIVE_RESOLVERS,
            "a refused resolution must not have claimed a slot it never released"
        );
    }

    /// The counter is released however the resolver ends, so a slot is never permanently consumed. Drives
    /// a real hostname resolution to completion (the `.invalid` TLD is reserved by RFC 2606, so this
    /// fails rather than reaching any real host) and asserts the count returns to where it started.
    #[test]
    fn a_completed_resolution_releases_its_resolver_slot() {
        use std::sync::atomic::Ordering;

        let before = LIVE_RESOLVERS.load(Ordering::Acquire);
        // Result deliberately unasserted: whether a stub resolver answers NXDOMAIN quickly or the
        // resolution times out is environment-dependent, and the SLOT accounting is what this pins.
        let _ = resolve_within(
            "a-hostname-that-is-never-resolved.invalid:1",
            std::time::Instant::now() + std::time::Duration::from_secs(5),
        );
        // The helper thread releases its slot as it exits, which may trail the `recv_timeout` return.
        for _ in 0..200 {
            if LIVE_RESOLVERS.load(Ordering::Acquire) == before {
                return;
            }
            std::thread::sleep(std::time::Duration::from_millis(25));
        }
        panic!(
            "a resolver slot was never released: {} outstanding, expected {before}",
            LIVE_RESOLVERS.load(Ordering::Acquire)
        );
    }

    /// A target that never answers is bounded by the (overridden, for this test) timeout rather than blocking for the OS's own default, through the
    /// crate's whole bounding path (resolve, then the candidate loop) with real wall-clock time.
    ///
    /// The silent target is a stand-in connect call that blocks for exactly the time it is allowed and
    /// then reports a timeout, as `TcpStream::connect_timeout` does against a host that drops the SYN.
    /// It runs on every host and its assertions never depend on the network: the earlier version aimed
    /// the real call at an unrouted address (TEST-NET-1) and returned early, without its timeout
    /// assertions, on any network that answered or refused that address quickly. A loopback listener
    /// with a full accept queue was tried as a real-OS alternative; it is not portable (this
    /// platform's kernel answers the overflow with a reset rather than leaving it unanswered), so it
    /// could not run its assertions everywhere either.
    ///
    /// What this loses: the real `TcpStream::connect_timeout` is no longer shown timing out against a
    /// silent peer, and the test bypasses the production wrapper's choice of connect call. That choice
    /// is pinned instead by `production_connects_only_through_the_bounded_timeout_wrapper`, which fails
    /// if the wrapper stops passing `TcpStream::connect_timeout` or any production path connects without
    /// it; `run_get_bounds_its_connect_by_the_same_budget_as_the_statement_path` covers the admin GET
    /// path. The crate's own part is asserted on every host: computing the budget, handing
    /// the remaining time to each attempt, and returning at the bound; and
    /// `connect_with_bounded_timeout_succeeds_for_an_ordinary_fast_local_connect` still runs the real
    /// call through the same path with the override armed. A real silent-peer check needs a controlled
    /// network (for example an isolated Linux network namespace that drops SYNs), which is
    /// platform-specific setup and not part of the portable suite.
    #[test]
    fn connect_with_bounded_timeout_bounds_a_non_responsive_target_instead_of_blocking_for_the_os_default(
    ) {
        struct ResetOverrideOnDrop;
        impl Drop for ResetOverrideOnDrop {
            fn drop(&mut self) {
                set_connect_timeout_override_for_test(None);
            }
        }
        let _reset_guard = ResetOverrideOnDrop;
        let short_bound = std::time::Duration::from_millis(300);
        set_connect_timeout_override_for_test(Some(short_bound));

        let mut allowed = Vec::new();
        let started = std::time::Instant::now();
        let result = connect_with_bounded_timeout_via("192.0.2.1:80", |_addr, remaining| {
            allowed.push(remaining);
            // A silent peer: nothing answers, so the call returns only when its own timeout expires.
            std::thread::sleep(remaining);
            Err(std::io::Error::from(std::io::ErrorKind::TimedOut))
        });
        let elapsed = started.elapsed();

        let error = result.expect_err("a non-responsive target must not succeed");
        assert_eq!(
            error.kind(),
            std::io::ErrorKind::TimedOut,
            "the bound must surface as a timeout, got {error}"
        );
        assert_eq!(allowed.len(), 1, "one candidate, one attempt");
        assert!(
            !allowed[0].is_zero() && allowed[0] <= short_bound,
            "the attempt must be handed the remaining budget, at most the overridden bound \
             ({short_bound:?}), got {:?}",
            allowed[0]
        );
        let plausible_lower_bound =
            short_bound.saturating_sub(std::time::Duration::from_millis(50));
        assert!(
            elapsed >= plausible_lower_bound,
            "the call returned implausibly fast ({elapsed:?} against a {short_bound:?} bound)"
        );
        assert!(
            elapsed < short_bound + std::time::Duration::from_secs(5),
            "the call must return close to the short overridden bound ({short_bound:?}), not the OS's \
             own much longer default; took {elapsed:?}"
        );
    }

    /// Run `:schema`'s request under a one-second bound against a peer that reads the request and
    /// then does `answer`, and return the failure.
    fn bounded_schema_failure(answer: fn(std::net::TcpStream)) -> String {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind loopback listener");
        let url = format!(
            "http://{}",
            listener.local_addr().expect("loopback address")
        );
        std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().expect("accept the request");
            read_http_request(&mut stream);
            answer(stream);
        });
        let (done, result) = std::sync::mpsc::channel();
        let target = url.clone();
        std::thread::spawn(move || {
            super::ADMIN_TIMEOUT_OVERRIDE_FOR_TEST
                .with(|cell| cell.set(Some(std::time::Duration::from_secs(1))));
            let _ = done.send(RemoteBackend::new(target).unwrap().schema());
        });
        let failure = result
            .recv_timeout(std::time::Duration::from_secs(8))
            .expect("the request must end at its bound")
            .expect_err("no complete answer was sent");
        failure.to_string().replace(&url, "URL")
    }

    /// The bound covers the whole exchange: a peer that keeps every single read alive does not
    /// extend it.
    #[test]
    fn administration_request_ends_at_its_bound_when_the_answer_trickles() {
        let failure = bounded_schema_failure(|mut stream| {
            use std::io::Write as _;
            for byte in b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\n"
                .iter()
                .chain([b' '; 100].iter())
            {
                if stream.write_all(&[*byte]).is_err() {
                    break;
                }
                std::thread::sleep(std::time::Duration::from_millis(100));
            }
        });
        assert_eq!(
            failure,
            "no complete answer from URL within 1 s; nothing was changed"
        );
    }

    /// An invalid answer is reported as what it is, not as a timeout.
    #[test]
    fn administration_request_reports_an_invalid_answer_as_itself() {
        let failure = bounded_schema_failure(|mut stream| {
            use std::io::Write as _;
            let _ = stream.write_all(b"not an HTTP status line\r\n\r\n");
        });
        assert!(
            failure.starts_with("failed to read the response from URL/schema: "),
            "got {failure:?}"
        );
    }

    /// An administration `GET` goes through the same bounded connect as a statement. The override is
    /// armed at zero, so the budget is spent before the first attempt: a bounded connect fails without
    /// dialing, on every host and instantly, while an unbounded one would reach the listener.
    ///
    /// The target is a real listener that never answers, standing in for a silent peer. This shows the
    /// shared bound governs the admin path and that an exhausted budget fails fast with the
    /// statement path's message shape; it does not show a real SYN-dropping peer timing out (not
    /// portable; see the test above for the same limit).
    #[test]
    fn run_get_bounds_its_connect_by_the_same_budget_as_the_statement_path() {
        struct ResetOverrideOnDrop;
        impl Drop for ResetOverrideOnDrop {
            fn drop(&mut self) {
                set_connect_timeout_override_for_test(None);
            }
        }
        let _reset_guard = ResetOverrideOnDrop;
        set_connect_timeout_override_for_test(Some(std::time::Duration::ZERO));

        let silent = LoopbackServer::start_as_trap();
        let accepted = silent.accepted_connections_handle();
        let started = std::time::Instant::now();
        let owner = RemoteRequestOwner::new(RequestAttempt::new());
        let result = run_get(&silent.url, "/schema", &owner);
        let elapsed = started.elapsed();

        let Err(BackendError::Remote(message)) = result else {
            panic!("an exhausted connect budget must fail the admin GET as a remote error");
        };
        let expected_prefix = format!("failed to connect to {}:", silent.url);
        assert!(
            message.starts_with(&expected_prefix),
            "the failure must keep the statement path's connect message, got {message:?}"
        );
        assert!(
            message.contains("connect budget"),
            "the failure must come from the bounded connect, got {message:?}"
        );
        assert!(
            elapsed < std::time::Duration::from_secs(5),
            "the admin GET must fail within the bound, took {elapsed:?}"
        );
        silent.no_request_was_received();
        assert_eq!(
            accepted.load(std::sync::atomic::Ordering::SeqCst),
            0,
            "a spent budget must not dial the target at all"
        );
    }

    fn is_ident_char(c: char) -> bool {
        c.is_alphanumeric() || c == '_'
    }

    /// Appends `text` to `out`, first putting back one space if whitespace or a comment separated two
    /// identifier characters (so `fn run_get` and `let mut` keep their token boundary).
    fn emit_token(out: &mut String, gap: &mut bool, text: &str) {
        if *gap
            && out.chars().last().is_some_and(is_ident_char)
            && text.chars().next().is_some_and(is_ident_char)
        {
            out.push(' ');
        }
        *gap = false;
        out.push_str(text);
    }

    /// If a string literal (plain, raw with any number of `#`, byte, raw byte, or C) starts at
    /// `start`, the index just past it.
    fn string_literal_end(chars: &[char], start: usize) -> Option<usize> {
        let prefix_allowed = start == 0 || !is_ident_char(chars[start - 1]);
        let mut j = start;
        if prefix_allowed && matches!(chars.get(j), Some(&'b') | Some(&'c')) {
            j += 1;
        }
        let raw = prefix_allowed && chars.get(j) == Some(&'r');
        let mut hashes = 0;
        if raw {
            j += 1;
            while chars.get(j) == Some(&'#') {
                hashes += 1;
                j += 1;
            }
        }
        if chars.get(j) != Some(&'"') {
            return None;
        }
        j += 1;
        if raw {
            // No escapes in a raw string: it ends at a quote followed by the same number of `#`.
            while j < chars.len() {
                if chars[j] == '"'
                    && chars[j + 1..]
                        .iter()
                        .take(hashes)
                        .filter(|c| **c == '#')
                        .count()
                        == hashes
                {
                    return Some(j + 1 + hashes);
                }
                j += 1;
            }
            Some(chars.len())
        } else {
            while j < chars.len() && chars[j] != '"' {
                j += if chars[j] == '\\' { 2 } else { 1 };
            }
            Some((j + 1).min(chars.len()))
        }
    }

    /// If the quote at `start` opens a char literal (not a lifetime), the index just past it.
    fn char_literal_end(chars: &[char], start: usize) -> Option<usize> {
        match chars.get(start + 1) {
            Some(&'\\') => {
                // Skip the quote, the backslash and the escaped character, then run to the closer.
                let mut j = start + 3;
                while j < chars.len() && chars[j] != '\'' {
                    j += 1;
                }
                Some((j + 1).min(chars.len()))
            }
            Some(_) if chars.get(start + 2) == Some(&'\'') => Some(start + 3),
            _ => None,
        }
    }

    /// `source` reduced to its code tokens: comments (nested block comments included) are dropped,
    /// string, raw string, byte string and char literal contents are blanked (so braces or `//` inside a
    /// literal cannot confuse a scan), and whitespace is collapsed to a single space only where it
    /// separates two identifier characters. `TcpStream :: connect (` and `TcpStream::connect(` therefore
    /// reduce to the same text, while `fn run_get` keeps its boundary.
    fn code_tokens_only(source: &str) -> String {
        let chars: Vec<char> = source.chars().collect();
        let mut out = String::with_capacity(source.len());
        let mut gap = false;
        let mut i = 0;
        while i < chars.len() {
            let c = chars[i];
            let next = chars.get(i + 1).copied();
            if c.is_whitespace() {
                gap = true;
                i += 1;
            } else if c == '/' && next == Some('/') {
                while i < chars.len() && chars[i] != '\n' {
                    i += 1;
                }
                gap = true;
            } else if c == '/' && next == Some('*') {
                let mut depth = 0;
                while i < chars.len() {
                    if chars[i] == '/' && chars.get(i + 1) == Some(&'*') {
                        depth += 1;
                        i += 2;
                    } else if chars[i] == '*' && chars.get(i + 1) == Some(&'/') {
                        depth -= 1;
                        i += 2;
                        if depth == 0 {
                            break;
                        }
                    } else {
                        i += 1;
                    }
                }
                gap = true;
            } else if let Some(end) = string_literal_end(&chars, i) {
                emit_token(&mut out, &mut gap, "\"\"");
                i = end;
            } else if c == '\'' {
                if let Some(end) = char_literal_end(&chars, i) {
                    emit_token(&mut out, &mut gap, "''");
                    i = end;
                } else {
                    emit_token(&mut out, &mut gap, "'");
                    i += 1;
                }
            } else {
                emit_token(&mut out, &mut gap, c.encode_utf8(&mut [0; 4]));
                i += 1;
            }
        }
        out
    }

    /// `code` with the `r#` prefix removed from raw identifiers (`r#connect` becomes `connect`), so
    /// a raw spelling of a name matches the plain one. Raw strings are already blanked by
    /// `code_tokens_only`, so an `r#` followed by an identifier start is always a raw identifier.
    fn without_raw_identifier_prefixes(code: &str) -> String {
        let chars: Vec<char> = code.chars().collect();
        let mut out = String::with_capacity(code.len());
        let mut i = 0;
        while i < chars.len() {
            let at_token_start = i == 0 || !is_ident_char(chars[i - 1]);
            if at_token_start
                && chars[i] == 'r'
                && chars.get(i + 1) == Some(&'#')
                && chars
                    .get(i + 2)
                    .is_some_and(|c| c.is_alphabetic() || *c == '_')
            {
                i += 2;
            } else {
                out.push(chars[i]);
                i += 1;
            }
        }
        out
    }

    /// Whether `code` (from `code_tokens_only`) names the unbounded `TcpStream::connect` path as
    /// complete identifier tokens: a call, a spaced or turbofish call, the function used as a value,
    /// a raw-identifier spelling, or the type-qualified `<std::net::TcpStream>::connect`.
    /// `connect_timeout` and a longer type name that merely ends in `TcpStream` do not count.
    /// Aliased imports and `<T as Trait>::connect` are not followed.
    fn mentions_unbounded_connect(code: &str) -> bool {
        const PATH: &str = "TcpStream::connect";
        const QUALIFIED: &str = "TcpStream>::connect";
        let whole_token = |code: &str, at: usize, len: usize| {
            !code[..at].chars().next_back().is_some_and(is_ident_char)
                && !code[at + len..].chars().next().is_some_and(is_ident_char)
        };
        // The `<` that opens a type path ending at `end`, when it starts a qualified path. A `<`
        // right after `::` is a turbofish (`Client::<TcpStream>::connect`), where `connect`
        // belongs to another type. A single `:` (a struct field's `connect: <TcpStream>::connect`)
        // is not a turbofish.
        let qualified_path_opens = |code: &str, end: usize| {
            let head = &code[..end];
            let path_start = head.trim_end_matches(|c: char| is_ident_char(c) || c == ':');
            path_start.ends_with('<') && !path_start[..path_start.len() - 1].ends_with("::")
        };
        let code = without_raw_identifier_prefixes(code);
        code.match_indices(PATH)
            .any(|(at, _)| whole_token(&code, at, PATH.len()))
            || code.match_indices(QUALIFIED).any(|(at, _)| {
                // `at` is the start of `TcpStream`; the type path may begin earlier.
                whole_token(&code, at, QUALIFIED.len())
                    && qualified_path_opens(&code, at + "TcpStream".len())
            })
    }

    /// The index just past the `}` that closes the `{` at `open` in `code`.
    fn balanced_block_end(code: &str, open: usize) -> usize {
        let mut depth = 0usize;
        for (offset, c) in code[open..].char_indices() {
            match c {
                '{' => depth += 1,
                '}' => {
                    depth -= 1;
                    if depth == 0 {
                        return open + offset + 1;
                    }
                }
                _ => {}
            }
        }
        panic!("unbalanced braces");
    }

    /// The brace-balanced body of the first function whose signature (in `code_tokens_only` form, for
    /// example `fn run_get(`) starts with `signature_start`.
    fn function_body<'a>(code: &'a str, signature_start: &str) -> &'a str {
        let start = code
            .find(signature_start)
            .unwrap_or_else(|| panic!("no function starting with {signature_start} found"));
        let open = start + code[start..].find('{').expect("function has a body");
        &code[open..balanced_block_end(code, open)]
    }

    /// `code` (from `code_tokens_only`, so comments and literals are already masked) with every
    /// top-level inline test module (`#[cfg(test)] mod name { ... }`, at nesting depth zero across
    /// parentheses, brackets and braces, so a marker inside a macro's arguments is left alone) cut
    /// out. An out-of-line
    /// `#[cfg(test)] mod name;` owns no body and is left in place, and scanning continues past it.
    /// Returns the remaining text, the number of modules cut, and whether the last cut module is
    /// the end of the file (true when none was cut). Test-only items outside such a module stay in
    /// the returned text, which only makes a scan stricter.
    fn without_inline_test_modules(code: &str) -> (String, usize, bool) {
        const MARKER: &str = "#[cfg(test)]mod ";
        let mut out = String::with_capacity(code.len());
        // Nesting across (), [] and {}: a marker inside a macro's arguments is not a module item.
        let (mut depth, mut cut, mut last_ends_file) = (0usize, 0usize, true);
        let mut i = 0;
        while i < code.len() {
            let rest = &code[i..];
            if depth == 0 && rest.starts_with(MARKER) {
                let after = &rest[MARKER.len()..];
                let name_len = after.find(|c| !is_ident_char(c)).unwrap_or(after.len());
                if name_len > 0 && after[name_len..].starts_with('{') {
                    let end = balanced_block_end(code, i + MARKER.len() + name_len);
                    cut += 1;
                    last_ends_file = end == code.len();
                    i = end;
                    continue;
                }
            }
            let c = rest.chars().next().expect("index is inside the text");
            match c {
                '{' | '(' | '[' => depth += 1,
                '}' | ')' | ']' => depth = depth.saturating_sub(1),
                _ => {}
            }
            out.push(c);
            i += c.len_utf8();
        }
        (out, cut, last_ends_file)
    }

    fn rust_sources_under(dir: &std::path::Path, found: &mut Vec<std::path::PathBuf>) {
        for entry in std::fs::read_dir(dir).expect("source directory is readable") {
            let path = entry.expect("directory entry is readable").path();
            if path.is_dir() {
                rust_sources_under(&path, found);
            } else if path.extension().is_some_and(|ext| ext == "rs") {
                found.push(path);
            }
        }
    }

    #[test]
    fn code_tokens_only_blanks_literals_and_comments_exactly() {
        // Raw strings may hold quotes, comment openers and path text.
        assert_eq!(
            code_tokens_only(r####"let s = r#"say "hi" // TcpStream::connect("#; go();"####),
            "let s=\"\";go();"
        );
        assert_eq!(
            code_tokens_only(r###"let s = r##"a "# b"##; x"###),
            "let s=\"\";x"
        );
        // A raw string ending in a backslash does not swallow what follows.
        assert_eq!(code_tokens_only(r#"r"a\"; z"#), "\"\";z");
        // Byte and raw byte strings.
        assert_eq!(
            code_tokens_only(r####"b"a\"b"; br#"c"d"#; y"####),
            "\"\";\"\";y"
        );
        // Char literals, including an escaped apostrophe, an escaped backslash and a double quote.
        assert_eq!(
            code_tokens_only(r#"let a = '\''; let b = '\\'; let c = '"'; ok"#),
            "let a='';let b='';let c='';ok"
        );
        // Lifetimes are not char literals.
        assert_eq!(
            code_tokens_only("fn f<'a>(x: &'a str) -> &'static str { x }"),
            "fn f<'a>(x:&'a str)->&'static str{x}"
        );
        // Nested block comments, and a comment still separates two identifiers.
        assert_eq!(
            code_tokens_only("a /* x /* TcpStream::connect( */ still comment */ b"),
            "a b"
        );
        assert_eq!(code_tokens_only("let/**/x // tail\n"), "let x");
    }

    #[test]
    fn unbounded_connect_scan_sees_every_spelling_and_no_lookalike() {
        for spelling in [
            "let s = std::net::TcpStream::connect(addr);",
            "let s = std::net::TcpStream :: connect (addr);",
            "let s = TcpStream::\n    connect(addr);",
            "let s = TcpStream::connect::<&str>(addr);",
            "let make = std::net::TcpStream::connect;",
            "let s = TcpStream::/* gap */connect(addr);",
            "let s = std::net::TcpStream::r#connect(addr);",
            "let s = r#TcpStream::r#connect(addr);",
            "let make = TcpStream::r#connect;",
            "let s = <std::net::TcpStream>::connect(host);",
            "let s = <TcpStream>::connect(host);",
            "let s = < std::net::TcpStream > :: connect (host);",
            "let make = <TcpStream>::connect;",
            "let d = Dialer { connect: <TcpStream>::connect::<SocketAddr> };",
            "let d = Dialer { connect: <std::net::TcpStream>::connect };",
        ] {
            assert!(
                mentions_unbounded_connect(&code_tokens_only(spelling)),
                "must be flagged: {spelling}"
            );
        }
        for lookalike in [
            "let s = std::net::TcpStream::connect_timeout(&a, d);",
            "let f = std::net::TcpStream::connect_timeout;",
            "// TcpStream::connect(addr)",
            "let s = \"TcpStream::connect(addr)\";",
            "let s = r#\"TcpStream::connect(addr)\"#;",
            "/* TcpStream::connect(addr) */",
            "let s = OtherTcpStream::connect(addr);",
            "let s = my_TcpStream::connect(addr);",
            "let s = std::net::TcpStream::r#connect_timeout(&a, d);",
            "let s = <std::net::TcpStream>::connect_timeout(&a, d);",
            "let s = <OtherTcpStream>::connect(host);",
            "let s = <my_TcpStream>::connect(host);",
            "let s = Client::<TcpStream>::connect(host);",
            "let s = Client::<std::net::TcpStream>::connect(h);",
            "let s = foo::<TcpStream>::connect();",
        ] {
            assert!(
                !mentions_unbounded_connect(&code_tokens_only(lookalike)),
                "must not be flagged: {lookalike}"
            );
        }
    }

    #[test]
    fn test_module_cut_follows_real_inline_modules_only() {
        let scan = |source: &str| {
            let (code, cut, last_ends_file) =
                without_inline_test_modules(&code_tokens_only(source));
            (mentions_unbounded_connect(&code), cut, last_ends_file)
        };
        // An unbounded call after an out-of-line test module is production text and is flagged,
        // even when that function is the last item in the file.
        assert_eq!(
            scan("fn a() {}\n#[cfg(test)]\nmod tests;\nfn late(h: &str) { TcpStream::connect(h); }\n"),
            (true, 0, true)
        );
        // A call inside a real inline test module is cut out and not flagged.
        assert_eq!(
            scan("fn a() {}\n#[cfg(test)]\nmod tests { fn t() { TcpStream::connect(\"x\"); } }\n"),
            (false, 1, true)
        );
        // Marker text inside a block comment or a raw string is not a module: the production call
        // that follows stays visible.
        assert_eq!(
            scan("/* #[cfg(test)]\nmod tests { */\nfn p(h: &str) { TcpStream::connect(h); }\n"),
            (true, 0, true)
        );
        assert_eq!(
            scan("const M: &str = r#\"#[cfg(test)]\nmod tests {\"#;\nfn p(h: &str) { TcpStream::connect(h); }\n"),
            (true, 0, true)
        );
        // A marker inside a top-level macro's arguments is not a module: nothing is cut, nothing is
        // reported as trailing, and a production call after it stays visible.
        assert_eq!(
            scan("const S: &str = stringify!(#[cfg(test)] mod example {});\nfn after() {}\n"),
            (false, 0, true)
        );
        assert_eq!(
            scan("macro_rules! m { () => {} }\nm![#[cfg(test)] mod example {}];\nfn p(h: &str) { TcpStream::connect(h); }\n"),
            (true, 0, true)
        );
        // Something after an inline test module is reported rather than hidden.
        assert_eq!(
            scan("#[cfg(test)]\nmod tests { fn t() {} }\nfn after() {}\n"),
            (false, 1, false)
        );
    }

    /// Every real connect in this crate's production code goes through the bounded wrapper. The
    /// timeout behaviour tests above reach the wrapper by other routes, so none of them notices a
    /// production path (or the wrapper itself) quietly going back to an unbounded connect; this lexical
    /// check closes that gap. It has two parts. First, for this file, function-level wiring: the
    /// wrapper passes the bounded std call, and the statement path and the administration `GET` path
    /// each take their stream from the wrapper. Second, a crate-wide scan: every Rust file under `src`
    /// is read from disk and reduced to code tokens (comments and literal contents masked, whitespace
    /// collapsed), every top-level inline test module (`#[cfg(test)] mod name { ... }`, found only after
    /// that masking) is cut out, and the rest, which includes test-only items outside such a module and
    /// anything after an out-of-line `mod name;`, must not name `TcpStream::connect` as complete
    /// identifier tokens: a call, a spaced or turbofish call, a function value or a raw-identifier
    /// spelling are all caught, while `connect_timeout` and a longer type name ending in `TcpStream`
    /// are not. The last inline test module must also end its file. Limits: a lexical trip-wire for
    /// good-faith regressions, not adversarial-proof; an aliased import, a re-exported name, or a
    /// macro-built call would evade it. The behaviour tests are
    /// `connect_with_bounded_timeout_bounds_a_non_responsive_target_instead_of_blocking_for_the_os_default`
    /// (the shared connect logic) and `run_get_bounds_its_connect_by_the_same_budget_as_the_statement_path`,
    /// which also catches the administration path reverting to an unbounded connect.
    #[test]
    fn production_connects_only_through_the_bounded_timeout_wrapper() {
        let src = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
        let mut files = Vec::new();
        rust_sources_under(&src, &mut files);
        files.sort();
        for expected in ["remote_backend.rs", "application.rs", "presentation.rs"] {
            assert!(
                files.iter().any(|path| path.ends_with(expected)),
                "the crate-wide scan must cover {expected}; the file walk is wrong"
            );
        }

        for path in &files {
            let source = std::fs::read_to_string(path).expect("source file is readable");
            let (code, cut, last_ends_file) =
                without_inline_test_modules(&code_tokens_only(&source));
            assert!(
                !mentions_unbounded_connect(&code),
                "{} must not call an unbounded connect; only the bounded wrapper may dial",
                path.display()
            );
            assert!(
                last_ends_file,
                "{} has items after its test module; keep the test module last",
                path.display()
            );

            if path.ends_with("remote_backend.rs") {
                assert!(
                    cut == 1 && code.contains("fn run_get("),
                    "the production text must hold the request paths and one cut test module"
                );
                let wrapper = function_body(&code, "fn connect_with_bounded_timeout(");
                assert!(
                    wrapper.contains(
                        "connect_with_bounded_timeout_via(host,std::net::TcpStream::connect_timeout)"
                    ),
                    "the wrapper must hand the bounded std connect to the shared path, got {wrapper}"
                );
                for name in ["fn run_statement_with_owner(", "fn run_get("] {
                    let body = function_body(&code, name);
                    assert!(
                        body.contains("stream=connect_with_bounded_timeout(host)"),
                        "{name} must take its stream from the bounded wrapper"
                    );
                }
            }
        }
    }

    /// Phase 6 Slice 5, sub-slice 5c, Story 11 (AC3's own "after connect" case): the `cfg(test)`
    /// injected-fault hook proves even a fault landing strictly between a successful
    /// `TcpStream::connect` and `RequestAttempt::mark_dispatched` is still classified
    /// `DefinitelyNotApplied` -- against a REAL `LoopbackServer::start_counting` fixture, so a
    /// genuine TCP accept occurs (`accepted_connections_handle()` reads `1`), while the server's own
    /// request channel receives nothing at all (zero request bytes parsed, so zero mutation requests
    /// were ever sent) -- proving AC3's own exact wording. The injected flag is always cleared
    /// afterward (even on an early panic, via a drop guard) so it can never leak into a later test
    /// reusing the same OS thread.
    #[test]
    fn run_statement_treats_an_injected_pre_dispatch_fault_as_definitely_not_applied_with_zero_request_bytes(
    ) {
        struct ResetInjectedFaultOnDrop;
        impl Drop for ResetInjectedFaultOnDrop {
            fn drop(&mut self) {
                inject_pre_dispatch_fault_for_test(false);
            }
        }
        let _reset_guard = ResetInjectedFaultOnDrop;

        let server = LoopbackServer::start_counting("HTTP/1.1 200 OK", Vec::new());
        inject_pre_dispatch_fault_for_test(true);
        let outcome = run_statement(&server.url, "CREATE (n:Person) RETURN n");
        let Err(StatementFailure::RemoteMutation(RemoteMutationFailure::DefinitelyNotApplied(_))) =
            outcome
        else {
            panic!("expected the injected pre-dispatch fault to be DefinitelyNotApplied");
        };

        let accepted = server.accepted_connections_handle();
        // The client returned before writing anything and dropped its `TcpStream`, closing the
        // connection; the server's handler thread observes EOF with zero bytes read and never sends
        // on its own `mpsc` channel, so `no_request_was_received` -- not `recorded_request`, which
        // would panic waiting for a message that never arrives -- is the correct accessor here.
        server.no_request_was_received();
        assert_eq!(
            accepted.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "a real TCP accept must still have occurred even though no bytes were ever sent"
        );
    }

    // Phase 6 Slice 5, sub-slice 5c, Story 15 (AC8) -- `run_statement_absorbs_a_post_terminal_race_
    // after_a_decoded_success` was REMOVED here by 5e's holistic review, together with the
    // `SIMULATE_POST_TERMINAL_RACE` hook it needed. AC8's property (once a decoded success is the
    // published terminal state, a later independent candidate can never win) is now owned by strictly
    // stronger landed tests, so no coverage is lost:
    //
    // - `a_response_first_mutation_completion_survives_a_cancellation_claimed_just_before_
    //   authoritative_publication` (5e Story 5) proves it through the REAL cancellation path: the
    //   worker has already recorded its complete receipt, and a genuine `cancel_running()` claim
    //   lands afterward via the `set_before_authoritative_publish_hook_for_test` rendezvous.
    // - `worker_completion_makes_a_later_post_dispatch_abandonment_inert` and
    //   `a_single_terminal_winner_absorbs_and_every_later_attempt_of_any_kind_loses` prove the
    //   ordinary one-shot-claim property; complete-receipt reconciliation is covered separately.
    //
    // The removed test injected a second `try_win` candidate itself rather than reaching it through
    // `cancel()`, so it could pass while the real cancellation path was broken -- which is why it was
    // retired in favour of the above rather than kept as a third route.

    /// Phase 6 Slice 5, sub-slice 5c, Story 12 (AC4): a post-dispatch transport loss -- the peer
    /// accepts and completely reads the one mutation request, then closes before any response --
    /// produces the literal `StatementFailure::OutcomeUnknown` for a classified write, with exactly
    /// one dispatch, one connection, and no retry. AC4's own wording ("after one mutation dispatch
    /// and before a response") is satisfied by this read-side transport loss; a write-side transport
    /// loss (the peer resetting mid-send) has no clean, non-flaky construction over a plain
    /// accept-then-close loopback fixture and is not attempted here (see the plan document's own
    /// Design item 11 note).
    #[test]
    fn run_statement_publishes_outcome_unknown_for_a_post_dispatch_read_failure() {
        let server = LoopbackServer::start_counting_and_close_immediately();
        let outcome = run_statement(&server.url, "CREATE (n:Person) RETURN n");
        let Err(failure @ StatementFailure::OutcomeUnknown) = &outcome else {
            panic!("expected a post-dispatch, pre-response transport loss to be OutcomeUnknown");
        };
        // The typed branch alone is not the story's own full requirement -- "the literal
        // presentation classification" (Story 12's own "Change/proof" text) means the real
        // production reporter's own text, not merely the variant, must begin with "OutcomeUnknown"
        // (round-1 review finding).
        let presented = crate::diagnostic_message(failure);
        assert!(
            presented.starts_with("OutcomeUnknown"),
            "expected the presented text to begin with the literal word OutcomeUnknown, got: \
             {presented:?}"
        );

        let accepted = server.accepted_connections_handle();
        let request = server.recorded_request();
        assert_eq!(request.method, "POST");
        assert_eq!(request.path, "/query");
        let decoded: grax_wire::WireRequest =
            serde_json::from_slice(&request.body).expect("request body must be a WireRequest");
        assert_eq!(decoded.mode, grax_wire::WireExecutionMode::Write);
        assert_eq!(
            accepted.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "must never attempt a second connection (no retry)"
        );
    }

    /// Phase 6 Slice 5, sub-slice 5c, Story 13 (AC9): every complete-but-invalid response shape --
    /// `ReceiptError::Protocol` (an over-cap declared `Content-Length`, still a fully-received status/
    /// header framing), a status/body mismatch, and a malformed (non-JSON) body -- is
    /// `RemoteMutation(ProtocolOrConsumer(..))` for a classified write -- the variant, that is, never
    /// the `StatementFailure::OutcomeUnknown` variant. Note what that does and does not mean after
    /// sub-slice 5e's holistic review: the CLASSIFICATION is unchanged (naming the specific protocol
    /// defect is more useful than a generic message), but `ProtocolOrConsumer` now contributes
    /// `RecoverableFailure::OutcomeUnknown`, because a request that was already dispatched and whose
    /// response could not be interpreted leaves the commit status genuinely unknown.
    #[test]
    fn run_statement_maps_complete_malformed_responses_to_protocol_or_consumer_for_a_write() {
        // `ReceiptError::TooLarge`: the status/header framing is fully received and well-formed; only
        // the declared body size is invalid (exceeds `MAX_RESPONSE_BYTES`), and no body follows to
        // show what it answers -- mirroring Story 3's own established
        // `a_content_length_exceeding_the_cap_is_refused_from_the_declared_length`
        // fixture shape.
        {
            let raw: &'static [u8] = b"HTTP/1.1 200 OK\r\nContent-Length: 999999999\r\n\r\n";
            let server = LoopbackServer::start_with_raw_response(raw);
            let outcome = run_statement(&server.url, "CREATE (n:Person) RETURN n");
            assert!(
                matches!(
                    outcome,
                    Err(StatementFailure::RemoteMutation(
                        RemoteMutationFailure::ProtocolOrConsumer(_)
                    ))
                ),
                "expected an over-cap declared Content-Length to be ProtocolOrConsumer"
            );
            // Sub-slice 5e holistic review: the load-bearing half. The classification alone says
            // nothing about what a caller is told, and this server response is rejected without its
            // body showing that it is the result of this request, so this mutation may well have
            // committed. Asserting the exit contribution HERE, on a failure produced by the real
            // production path rather than a hand-built variant, is what ties "over-cap response" to
            // "the run reports uncertainty (exit 2)" instead of a definitive failure (exit 1).
            // `let`-else rather than `expect_err`: `DecodedOutcome` has no `Debug`, and adding one to
            // production purely for this assertion is not warranted.
            let Err(failure) = outcome else {
                panic!("the over-cap response must be a failure");
            };
            assert_eq!(
                crate::recoverable_failure_for(&failure),
                crate::RecoverableFailure::OutcomeUnknown,
                "an over-cap response to a DISPATCHED mutation leaves its commit status unknown, so \
                 it must contribute OutcomeUnknown -- reporting a definitive failure here would tell \
                 a script the write did not happen when the client cannot know that"
            );
        }

        // Status/body mismatch: a success-shaped body on a failure status.
        {
            let response = grax_wire::WireResponse {
                handle: None,
                effective_deadline: None,
                format_version: grax_wire::WireVersion::CURRENT,
                body: grax_wire::WireResponseBody::Write {
                    columns: vec!["n".to_string()],
                    rows: vec![vec![grax_wire::WireCell::Int(1)]],
                    stats: grax_wire::WireStats { rows_returned: 1 },
                },
            };
            let server = LoopbackServer::start(
                "HTTP/1.1 500 Internal Server Error",
                serde_json::to_vec(&response).expect("encode response"),
            );
            let outcome = run_statement(&server.url, "CREATE (n:Person) RETURN n");
            assert!(
                matches!(
                    outcome,
                    Err(StatementFailure::RemoteMutation(
                        RemoteMutationFailure::ProtocolOrConsumer(_)
                    ))
                ),
                "expected a status/body mismatch to be ProtocolOrConsumer"
            );
        }

        // Malformed: a non-JSON body.
        {
            let server = LoopbackServer::start("HTTP/1.1 200 OK", b"not json".to_vec());
            let outcome = run_statement(&server.url, "CREATE (n:Person) RETURN n");
            assert!(
                matches!(
                    outcome,
                    Err(StatementFailure::RemoteMutation(
                        RemoteMutationFailure::ProtocolOrConsumer(_)
                    ))
                ),
                "expected a malformed body to be ProtocolOrConsumer"
            );
        }
    }

    /// Phase 6 Slice 5, sub-slice 5c, Story 13 (AC9's own "paired fixtures" requirement): the SAME
    /// malformed JSON byte prefix, sent as either a fully-declared, fully-delivered body (a complete
    /// receipt -- `ProtocolOrConsumer`) or with a declared `Content-Length` exceeding what is actually
    /// sent (a genuinely truncated receipt -- `OutcomeUnknown`), proving the complete/incomplete
    /// distinction is about receipt completeness alone, never payload content.
    #[test]
    fn run_statement_distinguishes_a_complete_malformed_body_from_an_incomplete_one_for_the_same_write(
    ) {
        let malformed_prefix = b"{\"format_version\":1,\"kind\":\"nonsense\"".to_vec();
        let prefix_text =
            String::from_utf8(malformed_prefix.clone()).expect("prefix is valid UTF-8");

        {
            let raw: &'static [u8] = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n{prefix_text}",
                malformed_prefix.len()
            )
            .into_bytes()
            .leak();
            let server = LoopbackServer::start_with_raw_response(raw);
            let outcome = run_statement(&server.url, "CREATE (n:Person) RETURN n");
            assert!(
                matches!(
                    outcome,
                    Err(StatementFailure::RemoteMutation(
                        RemoteMutationFailure::ProtocolOrConsumer(_)
                    ))
                ),
                "expected the fully-declared, fully-delivered malformed body to be \
                 ProtocolOrConsumer"
            );
        }

        {
            let raw: &'static [u8] = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n{prefix_text}",
                malformed_prefix.len() + 100
            )
            .into_bytes()
            .leak();
            let server = LoopbackServer::start_with_raw_response(raw);
            let outcome = run_statement(&server.url, "CREATE (n:Person) RETURN n");
            assert!(
                matches!(outcome, Err(StatementFailure::OutcomeUnknown)),
                "expected the SAME prefix, declared longer than actually delivered, to be \
                 OutcomeUnknown"
            );
        }
    }

    /// Phase 6 Slice 5, sub-slice 5c, Story 14 (AC5): a redirect-class (3xx) response for a
    /// classified write or direct DDL statement is `RemoteMutation(ProtocolOrConsumer(..))`, never
    /// followed -- the source listener observes exactly one request and one connection (no retry),
    /// and a second "trap" listener named in the redirect's own `Location` header observes zero
    /// connections and zero requests.
    #[test]
    fn run_statement_classifies_a_redirect_as_protocol_or_consumer_for_a_write_and_never_follows_it(
    ) {
        for (label, statement) in [
            ("write", "CREATE (n:Person) RETURN n"),
            ("direct DDL", "CREATE INDEX ON :Person(name)"),
        ] {
            let trap = LoopbackServer::start_as_trap();
            let raw: &'static [u8] = format!(
                "HTTP/1.1 302 Found\r\nLocation: {}/query\r\nContent-Length: 0\r\n\r\n",
                trap.url
            )
            .into_bytes()
            .leak();
            let source = LoopbackServer::start_counting_with_raw_response(raw);

            let outcome = run_statement(&source.url, statement);
            assert!(
                matches!(
                    outcome,
                    Err(StatementFailure::RemoteMutation(
                        RemoteMutationFailure::ProtocolOrConsumer(_)
                    ))
                ),
                "expected {label}'s redirect response to be ProtocolOrConsumer"
            );

            let source_accepted = source.accepted_connections_handle();
            let request = source.recorded_request();
            assert_eq!(request.method, "POST");
            assert_eq!(request.path, "/query");
            assert_eq!(
                source_accepted.load(std::sync::atomic::Ordering::SeqCst),
                1,
                "{label}: the source must never observe a second connection (no retry)"
            );

            let trap_accepted = trap.accepted_connections_handle();
            trap.no_request_was_received();
            assert_eq!(
                trap_accepted.load(std::sync::atomic::Ordering::SeqCst),
                0,
                "{label}: the trap named in Location must never be connected to"
            );
        }
    }

    /// Phase 6 Slice 5, sub-slice 5c, Story 7 (AC1's own first-mutation transport half), updated by
    /// Cluster 4's own Story 10: `run_statement` dispatches a `Write`-classified statement through
    /// the exact same bounded exchange and `RequestAttempt` lifecycle the read path already uses --
    /// called directly here, bypassing `admit_statement`/`execute_idle_statement` entirely, to isolate
    /// `run_statement`'s own driver-level behavior from the shell dispatch layer around it (Story 17
    /// later proved the same behavior reachable through the real shell path too, via
    /// `dispatch_line_dispatches_every_mutation_form_exactly_once_to_post_query_with_write_mode`). The
    /// fixture returns a complete, well-formed server failure, now mapped into the
    /// Story 6 taxonomy as `RemoteMutation(DefinitiveServer(..))` (originally, before Story 10, this
    /// test asserted the generic, pre-taxonomy `StatementFailure::Remote` the `ServerFailure` branch
    /// used to produce for every request mode alike). Deliberately a *different* status/code
    /// (`503 Service Unavailable` / `Busy`) than the sibling
    /// `run_statement_maps_each_classification_case_to_a_distinguishable_message` test's
    /// `400`/`InvalidQuery` fixture (round-1 review finding: record every deliberate deviation from
    /// "mirrors the existing pattern") -- `Busy` previews the exact queue/admission failure shape
    /// Cluster 4's own server-failure matrix test also covers. Uses
    /// [`LoopbackServer::start_counting`], not the plain [`LoopbackServer::start`], so
    /// [`LoopbackServer::accepted_connections_handle`] is a genuine runtime proof that no retry
    /// connection was ever attempted (round-1 review finding: the plain server's single un-looped
    /// `accept()` cannot itself observe a second connection attempt).
    #[test]
    fn run_statement_dispatches_a_classified_write_exactly_once_and_surfaces_the_definitive_failure(
    ) {
        let failure = grax_wire::WireErrorResponse {
            format_version: grax_wire::WireVersion::CURRENT,
            code: grax_wire::WireErrorCode::Busy,
            message: grax_core::ErrorCode::from(grax_wire::WireErrorCode::Busy)
                .public_message()
                .to_string(),
            partial_plan: None,
        };
        let server = LoopbackServer::start_counting(
            "HTTP/1.1 503 Service Unavailable",
            serde_json::to_vec(&failure).unwrap(),
        );

        let outcome = run_statement(&server.url, "CREATE (n:Person) RETURN n");
        // Phase 6 Slice 5, sub-slice 5c, Cluster 4 (Story 10): a decoded server failure for a
        // classified write is now `RemoteMutation(DefinitiveServer(..))`, not the generic `Remote`
        // this test originally asserted -- this is exactly what Story 10 changes, not a regression.
        let Err(StatementFailure::RemoteMutation(RemoteMutationFailure::DefinitiveServer(
            decoded_failure,
            _elapsed,
        ))) = outcome
        else {
            panic!("expected Err(StatementFailure::RemoteMutation(DefinitiveServer))");
        };
        assert_eq!(decoded_failure.message, failure.message);
        assert_eq!(decoded_failure.code, failure.code);

        // Cloned before `recorded_request` consumes `server` -- the count is only meaningful after
        // that call's own `.join()` has let the full `EXTRA_ACCEPT_WINDOW` polling window elapse.
        let accepted = server.accepted_connections_handle();
        let request = server.recorded_request();
        assert_eq!(request.method, "POST");
        assert_eq!(request.path, "/query");
        let decoded: grax_wire::WireRequest =
            serde_json::from_slice(&request.body).expect("request body must be a WireRequest");
        assert_eq!(decoded.statement, "CREATE (n:Person) RETURN n");
        assert_eq!(decoded.mode, grax_wire::WireExecutionMode::Write);
        assert!(decoded.params.is_empty());
        assert_eq!(decoded.framing, grax_wire::WireFramingPreference::Json);
        assert_eq!(decoded.format_version, grax_wire::WireVersion::CURRENT);
        assert_eq!(
            accepted.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "run_statement must never attempt a second connection (no retry)"
        );
    }

    /// Phase 6 Slice 5, sub-slice 5c, Story 8 (AC1's own write-success adaptation), corrected by a
    /// post-sub-slice holistic review: `run_statement` accepts a `ConsumerOutcome::Write` for a
    /// classified write request, and rejects any other kind (`Rows`, `Plan`) as a kind mismatch --
    /// never silently accepting the wrong lane's own outcome shape. A kind mismatch on a classified
    /// write is a complete-but-invalid response exactly like a status/body mismatch or a malformed
    /// envelope (Story 13's own taxonomy), so it now routes through `complete_but_invalid_response`
    /// into `RemoteMutationFailure::ProtocolOrConsumer` -- not a mode-blind, untaxonomized
    /// `StatementFailure::Remote` (the holistic review's own finding: this one case was carried over
    /// from Story 8 and never revisited when Cluster 4/5 later built out the full mutation taxonomy).
    /// The accepting case additionally proves one-request cardinality via `LoopbackServer::
    /// start_counting` (Story 7's own established pattern); the mismatch cases share identical
    /// dispatch mechanics, so re-proving cardinality for each would be redundant.
    #[test]
    fn run_statement_accepts_a_write_outcome_for_a_write_request_and_rejects_mismatched_kinds() {
        let write_body = grax_wire::WireResponseBody::Write {
            columns: vec!["n".to_string()],
            rows: vec![vec![grax_wire::WireCell::Int(1)]],
            stats: grax_wire::WireStats { rows_returned: 1 },
        };
        {
            let response = grax_wire::WireResponse {
                handle: None,
                effective_deadline: None,
                format_version: grax_wire::WireVersion::CURRENT,
                body: write_body,
            };
            let server = LoopbackServer::start_counting(
                "HTTP/1.1 200 OK",
                serde_json::to_vec(&response).expect("encode response"),
            );
            let outcome = run_statement(&server.url, "CREATE (n:Person) RETURN n");
            let Ok(DecodedOutcome::Rows((columns, rows, _elapsed))) = outcome else {
                panic!("expected Ok(DecodedOutcome::Rows) for a Write outcome answering a Write request");
            };
            assert_eq!(columns, vec!["n".to_string()]);
            assert_eq!(rows, vec![vec![grax_wire::WireCell::Int(1)]]);

            // Cloned before `recorded_request` consumes `server` -- see the Story 7 test above for why.
            let accepted = server.accepted_connections_handle();
            server.recorded_request();
            assert_eq!(
                accepted.load(std::sync::atomic::Ordering::SeqCst),
                1,
                "run_statement must never attempt a second connection (no retry)"
            );
        }

        let rows_body = grax_wire::WireResponseBody::Rows {
            columns: vec!["n".to_string()],
            rows: vec![vec![grax_wire::WireCell::Int(1)]],
            stats: grax_wire::WireStats { rows_returned: 1 },
        };
        let plan_body = grax_wire::WireResponseBody::Plan {
            plan: grax_wire::WirePlanDocument {
                segments: Vec::new(),
            },
        };
        for (label, body) in [("Rows", rows_body), ("Plan", plan_body)] {
            let response = grax_wire::WireResponse {
                handle: None,
                effective_deadline: None,
                format_version: grax_wire::WireVersion::CURRENT,
                body,
            };
            let server = LoopbackServer::start(
                "HTTP/1.1 200 OK",
                serde_json::to_vec(&response).expect("encode response"),
            );
            let outcome = run_statement(&server.url, "CREATE (n:Person) RETURN n");
            let Err(StatementFailure::RemoteMutation(RemoteMutationFailure::ProtocolOrConsumer(
                message,
            ))) = outcome
            else {
                panic!(
                    "expected {label} to be rejected as ProtocolOrConsumer for a write request, not \
                     a mode-blind StatementFailure::Remote"
                );
            };
            assert!(
                message.contains("write request"),
                "expected {label}'s mismatch message to name the write request, got: {message:?}"
            );
        }
    }

    /// Phase 6 Slice 5, sub-slice 5c, Story 20 (AC10, crate-boundary half): a single, consolidated,
    /// no-wildcard audit over all five `ConsumerOutcome` variants -- `grax-wire/src/consumer.rs`'s own
    /// module-level doctrine table is the authoritative mandate: "transport loss | the request's fate
    /// is genuinely unknown | Phase 6 only", and its own explicit sentence "Nothing named or behaving
    /// like `OutcomeUnknown` exists here" (ADR-049). Distinct from (and citing) the already-existing
    /// per-variant acceptance tests from Stories 8-10 and
    /// `run_statement_accepts_a_write_outcome_for_a_write_request_and_rejects_mismatched_kinds` above,
    /// which prove each variant's own real classification; this test's own value is naming all five
    /// together in one locus and asserting NONE of them, decoded from a real response, ever produces
    /// `StatementFailure::OutcomeUnknown` -- which `run_statement`'s own structure (`OutcomeUnknown` is
    /// constructed exclusively by `post_dispatch_transport_loss`, called only from the sibling
    /// `Err(ReceiptError::Transport(..))` arm, strictly BEFORE any response is ever decoded) makes
    /// impossible by construction, proven here at the observable-behavior level. The first half below
    /// is a REAL, no-wildcard, compile-checked `match` directly over `grax_wire::ConsumerOutcome`
    /// itself (round-1 review finding: a `Vec<WireResponseBody>` table alone does not force a
    /// compile-time update if a sixth variant is ever added -- this `match` does).
    #[test]
    fn consumer_outcome_classification_is_exhaustive_over_all_five_variants_and_never_produces_outcome_unknown(
    ) {
        fn label_for(outcome: &grax_wire::ConsumerOutcome) -> &'static str {
            match outcome {
                grax_wire::ConsumerOutcome::Rows { .. } => "Rows",
                grax_wire::ConsumerOutcome::Write { .. } => "Write",
                grax_wire::ConsumerOutcome::Ddl { .. } => "Ddl",
                grax_wire::ConsumerOutcome::Plan { .. } => "Plan",
                grax_wire::ConsumerOutcome::Committed => "Committed",
            }
        }
        let outcomes = [
            grax_wire::ConsumerOutcome::Rows {
                columns: vec!["n".to_string()],
                rows: vec![vec![grax_wire::WireCell::Int(1)]],
                rows_returned: 1,
            },
            grax_wire::ConsumerOutcome::Write {
                columns: vec!["n".to_string()],
                rows: vec![vec![grax_wire::WireCell::Int(1)]],
                rows_returned: 1,
            },
            grax_wire::ConsumerOutcome::Ddl {
                job_id: 1,
                index_id: 1,
                generation: 1,
                state: grax_wire::WireIndexJobState::Online,
            },
            grax_wire::ConsumerOutcome::Plan {
                plan: grax_wire::WirePlanDocument {
                    segments: Vec::new(),
                },
            },
            grax_wire::ConsumerOutcome::Committed,
        ];
        assert_eq!(
            outcomes.iter().map(label_for).collect::<Vec<_>>(),
            vec!["Rows", "Write", "Ddl", "Plan", "Committed"],
            "expected exactly these five labels from the exhaustive, no-wildcard match, in order"
        );

        let cases: Vec<(&str, grax_wire::WireResponseBody)> = vec![
            (
                "Rows",
                grax_wire::WireResponseBody::Rows {
                    columns: vec!["n".to_string()],
                    rows: vec![vec![grax_wire::WireCell::Int(1)]],
                    stats: grax_wire::WireStats { rows_returned: 1 },
                },
            ),
            (
                "Write",
                grax_wire::WireResponseBody::Write {
                    columns: vec!["n".to_string()],
                    rows: vec![vec![grax_wire::WireCell::Int(1)]],
                    stats: grax_wire::WireStats { rows_returned: 1 },
                },
            ),
            (
                "Ddl",
                grax_wire::WireResponseBody::Ddl {
                    job_id: 1,
                    index_id: 1,
                    generation: 1,
                    state: grax_wire::WireIndexJobState::Online,
                },
            ),
            (
                "Plan",
                grax_wire::WireResponseBody::Plan {
                    plan: grax_wire::WirePlanDocument {
                        segments: Vec::new(),
                    },
                },
            ),
            ("Committed", grax_wire::WireResponseBody::Committed),
        ];
        for (label, body) in cases {
            let response = grax_wire::WireResponse {
                handle: None,
                effective_deadline: None,
                format_version: grax_wire::WireVersion::CURRENT,
                body,
            };
            let server = LoopbackServer::start(
                "HTTP/1.1 200 OK",
                serde_json::to_vec(&response).expect("encode response"),
            );
            let outcome = run_statement(&server.url, "CREATE (n:Person) RETURN n");
            assert!(
                !matches!(outcome, Err(StatementFailure::OutcomeUnknown)),
                "{label}: a decoded response must never produce StatementFailure::OutcomeUnknown"
            );
        }
    }

    /// One case of a request/success/failure envelope, asserted to encode to the exact expected JSON
    /// `Value` (order-independent) and to contain neither `"OutcomeUnknown"` nor `"unknown"`
    /// (case-insensitive) anywhere in its raw encoded text -- mirroring
    /// `grax-wire/tests/phase5_consumer.rs`'s own established `FORBIDDEN_SPELLINGS` pattern (Phase 6
    /// Slice 5, sub-slice 5c, Story 20, AC10).
    fn assert_golden_envelope(label: &str, encoded: &[u8], expected: serde_json::Value) {
        let text = std::str::from_utf8(encoded).expect("encoded envelope must be valid UTF-8");
        let actual: serde_json::Value =
            serde_json::from_str(text).expect("encoded envelope must be valid JSON");
        assert_eq!(actual, expected, "{label}: unexpected envelope shape");
        let lowercase = text.to_ascii_lowercase();
        for forbidden in ["outcomeunknown", "unknown"] {
            assert!(
                !lowercase.contains(forbidden),
                "{label}: envelope must never encode {forbidden:?}, got: {text}"
            );
        }
    }

    /// Phase 6 Slice 5, sub-slice 5c, Story 20 (AC10): the golden current-version request envelope
    /// `build_request` produces for a classified write -- exact shape, and no uncertain-outcome
    /// spelling anywhere in it.
    #[test]
    fn golden_current_version_write_request_envelope_never_encodes_an_uncertain_shape() {
        let request = build_request("CREATE (n:Person) RETURN n").unwrap();
        let query_handle = request.query_handle.as_str().to_owned();
        let encoded = serde_json::to_vec(&request).expect("encode request");
        assert_golden_envelope(
            "write request",
            &encoded,
            serde_json::json!({
                "query_handle": query_handle,
                "requested_deadline": null,
                "statement": "CREATE (n:Person) RETURN n",
                "params": {},
                "mode": "write",
                "framing": "json",
                "format_version": grax_wire::WireVersion::CURRENT.0,
            }),
        );
    }

    /// Phase 6 Slice 5, sub-slice 5c, Story 20 (AC10): the golden current-version success envelope
    /// (the payload-free durable-commit acknowledgement) -- exact shape, and no uncertain-outcome
    /// spelling anywhere in it.
    #[test]
    fn golden_current_version_success_envelope_never_encodes_an_uncertain_shape() {
        let response = grax_wire::WireResponse {
            handle: None,
            effective_deadline: None,
            format_version: grax_wire::WireVersion::CURRENT,
            body: grax_wire::WireResponseBody::Committed,
        };
        let encoded = serde_json::to_vec(&response).expect("encode response");
        assert_golden_envelope(
            "success",
            &encoded,
            serde_json::json!({
                "format_version": grax_wire::WireVersion::CURRENT.0,
                "handle": null,
                "effective_deadline": null,
                "body": { "kind": "committed" },
            }),
        );
    }

    /// Phase 6 Slice 5, sub-slice 5c, Story 20 (AC10): the golden current-version failure envelope (a
    /// well-formed, decoded server failure) -- exact shape (`partial_plan` entirely absent, per its own
    /// `skip_serializing_if`), and no uncertain-outcome spelling anywhere in it.
    #[test]
    fn golden_current_version_failure_envelope_never_encodes_an_uncertain_shape() {
        let message = grax_core::ErrorCode::from(grax_wire::WireErrorCode::InvalidQuery)
            .public_message()
            .to_string();
        let failure = grax_wire::WireErrorResponse {
            format_version: grax_wire::WireVersion::CURRENT,
            code: grax_wire::WireErrorCode::InvalidQuery,
            message: message.clone(),
            partial_plan: None,
        };
        let encoded = serde_json::to_vec(&failure).expect("encode failure");
        assert_golden_envelope(
            "failure",
            &encoded,
            serde_json::json!({
                "format_version": grax_wire::WireVersion::CURRENT.0,
                "code": "INVALID_QUERY",
                "message": message,
            }),
        );
    }

    /// Phase 6 Slice 5, sub-slice 5c, Story 9 (AC1's own DDL-success adaptation): `run_statement`
    /// accepts a `ConsumerOutcome::Ddl` for a classified write request -- direct DDL is `Write`-mode,
    /// per `build_request`'s own established fallback (`grax-wire` has no dedicated DDL mode) -- and
    /// rejects the SAME `Ddl` fixture as a kind mismatch when it answers a `Read`-mode request,
    /// exactly like the mode guard already applies to `Rows`/`Write` (Story 8).
    #[test]
    fn run_statement_accepts_a_ddl_outcome_for_a_write_request_and_rejects_it_for_a_read_request() {
        let ddl_body = grax_wire::WireResponseBody::Ddl {
            job_id: 7,
            index_id: 3,
            generation: 2,
            state: grax_wire::WireIndexJobState::Building,
        };
        let response = grax_wire::WireResponse {
            handle: None,
            effective_deadline: None,
            format_version: grax_wire::WireVersion::CURRENT,
            body: ddl_body.clone(),
        };
        let server = LoopbackServer::start_counting(
            "HTTP/1.1 200 OK",
            serde_json::to_vec(&response).expect("encode response"),
        );
        let outcome = run_statement(&server.url, "CREATE INDEX ON :Person(name)");
        let Ok(DecodedOutcome::Ddl(presentation)) = outcome else {
            panic!("expected Ok(DecodedOutcome::Ddl) for a Ddl outcome answering a Write request");
        };
        assert_eq!(presentation.job_id, 7);
        assert_eq!(presentation.index_id, 3);
        assert_eq!(presentation.generation, 2);
        assert_eq!(presentation.state, grax_wire::WireIndexJobState::Building);
        let accepted = server.accepted_connections_handle();
        server.recorded_request();
        assert_eq!(
            accepted.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "run_statement must never attempt a second connection (no retry)"
        );

        let response = grax_wire::WireResponse {
            handle: None,
            effective_deadline: None,
            format_version: grax_wire::WireVersion::CURRENT,
            body: ddl_body,
        };
        let server = LoopbackServer::start(
            "HTTP/1.1 200 OK",
            serde_json::to_vec(&response).expect("encode response"),
        );
        let outcome = run_statement(&server.url, "RETURN 1");
        let Err(StatementFailure::Remote(message)) = outcome else {
            panic!("expected a Ddl outcome answering a Read request to be a kind mismatch");
        };
        assert!(
            message.contains("read request"),
            "expected the mismatch message to name the read request, got: {message:?}"
        );
    }

    /// Phase 6 Slice 5, sub-slice 5c, Story 9 (AC1's own DDL-success adaptation): a decoded DDL
    /// registration renders through the shared `DdlPresentation` renderers for both the direct
    /// literal and the exact sugar-synthesized-then-framing-stripped literal
    /// (`synthesize_index_ddl_sugar_statement`'s own output always carries a trailing `;`, which
    /// `grax_query::parse_statement` rejects outright -- the real shell strips it via
    /// `grax_cli::frame_statement` before any `Backend` method ever sees the string, so this test
    /// reproduces that exact stripping rather than hand-typing a plausible-looking literal). Each
    /// case proves one dispatched `POST /query` request with `mode: Write` (via
    /// `LoopbackServer::start_counting`) and exact-string equality against `render_ddl_table`/`_json`/
    /// `_ndjson` called independently on the same known `DdlPresentation` -- unlike Story 8's own
    /// table-row case, `render_ddl_table` embeds no non-deterministic timing, so exact comparison is
    /// achievable for all three formats here.
    #[test]
    fn execute_idle_statement_renders_ddl_through_the_shared_ddl_renderers_for_direct_and_sugared_forms(
    ) {
        let sugar_create =
            crate::synthesize_index_ddl_sugar_statement("CREATE INDEX ON", "Person name")
                .expect("synthesize the CREATE sugar statement");
        let grax_cli::FramedStatement::Complete {
            executable: sugar_create,
            ..
        } = grax_cli::frame_statement(&sugar_create)
        else {
            panic!("expected the synthesized CREATE sugar statement to frame as Complete");
        };
        let sugar_drop =
            crate::synthesize_index_ddl_sugar_statement("DROP INDEX ON", "Person name")
                .expect("synthesize the DROP sugar statement");
        let grax_cli::FramedStatement::Complete {
            executable: sugar_drop,
            ..
        } = grax_cli::frame_statement(&sugar_drop)
        else {
            panic!("expected the synthesized DROP sugar statement to frame as Complete");
        };

        let cases = [
            ("direct CREATE", "CREATE INDEX ON :Person(name)".to_string()),
            ("direct DROP", "DROP INDEX ON :Person(name)".to_string()),
            ("sugared CREATE", sugar_create),
            ("sugared DROP", sugar_drop),
        ];

        let presentation = grax_cli::DdlPresentation {
            job_id: 11,
            index_id: 4,
            generation: 1,
            state: grax_wire::WireIndexJobState::Online,
        };
        let response = grax_wire::WireResponse {
            handle: None,
            effective_deadline: None,
            format_version: grax_wire::WireVersion::CURRENT,
            body: grax_wire::WireResponseBody::Ddl {
                job_id: presentation.job_id,
                index_id: presentation.index_id,
                generation: presentation.generation,
                state: presentation.state,
            },
        };
        let encoded = serde_json::to_vec(&response).expect("encode response");

        for (label, statement) in cases {
            for format in [
                crate::FormatSelection::Table,
                crate::FormatSelection::Json,
                crate::FormatSelection::Ndjson,
            ] {
                let server = LoopbackServer::start_counting("HTTP/1.1 200 OK", encoded.clone());
                let backend = RemoteBackend::new(server.url.clone()).unwrap();
                let outcome = dispatch_idle_statement_with_format(&backend, &statement, format);
                let WorkerOutcome::Rendered(RenderedStatement { rendered, .. }) = outcome else {
                    panic!("expected WorkerOutcome::Rendered for {label} in {format:?}");
                };
                let expected = match format {
                    crate::FormatSelection::Table => grax_cli::render_ddl_table(&presentation),
                    crate::FormatSelection::Json => grax_cli::render_ddl_json(&presentation)
                        .expect("render the canonical DDL JSON output"),
                    crate::FormatSelection::Ndjson => grax_cli::render_ddl_ndjson(&presentation)
                        .expect("render the canonical DDL NDJSON output"),
                };
                assert_eq!(
                    rendered, expected,
                    "{label} in {format:?} must exactly match the canonical DDL renderer's own \
                     output for the same DdlPresentation"
                );

                let accepted = server.accepted_connections_handle();
                let request = server.recorded_request();
                assert_eq!(request.method, "POST");
                assert_eq!(request.path, "/query");
                let decoded: grax_wire::WireRequest = serde_json::from_slice(&request.body)
                    .expect("request body must be a WireRequest");
                assert_eq!(decoded.mode, grax_wire::WireExecutionMode::Write);
                assert_eq!(
                    accepted.load(std::sync::atomic::Ordering::SeqCst),
                    1,
                    "{label} in {format:?} must never attempt a second connection (no retry)"
                );
            }
        }
    }

    /// Phase 6 Slice 5, sub-slice 5c, Story 8 (AC1's own write-success adaptation, and the story's own
    /// "format-matrix fixture supplies reordered/whitespace-varied JSON... proves canonical rendering
    /// plus one-request cardinality" requirement): a decoded write's rows render through the exact
    /// same table/JSON/NDJSON seams `execute_idle_statement` already uses for a read -- these
    /// renderers take only raw `columns`/`rows`, never a "kind", so this story requires no renderer
    /// change; only `run_statement`'s own acceptance logic needed to widen.
    ///
    /// The SAME fixture drives all three format cases: raw, hand-authored JSON whose outer `body`
    /// object fields are ordered differently from the struct's own declared field order
    /// (`rows`/`kind`/`stats`/`columns` instead of `kind`/`columns`/`rows`/`stats`), with extra
    /// whitespace inserted between tokens -- built from independently `serde_json`-serialized inner
    /// fragments (`columns_json`/`rows_json`/`stats_json`), so this test never has to hand-encode
    /// `WireCell`'s own tagging scheme, only control the outer field order/whitespace. This proves
    /// decoding is genuinely order/whitespace-insensitive (round-1 review finding: a prior version of
    /// this test proved that in isolation, never through the real rendering path or a counting
    /// server). Each case uses `LoopbackServer::start_counting`, proving one-request cardinality for
    /// this exact reordered/whitespace-varied fixture (round-1 review finding: a prior version proved
    /// cardinality only for the canonical `serde_json::to_vec` fixture, never this one). JSON and
    /// NDJSON assert *exact* string equality against `grax_cli::render_json`/`render_ndjson` called
    /// independently on the same known `columns`/`rows` (round-1 review finding: a prior version only
    /// checked decoded structure, which would miss e.g. a stats-formatting regression); the table case
    /// cannot be compared for exact equality, since `render_wire_table` embeds the real, non-
    /// deterministic round-trip `elapsed` duration in its own output.
    #[test]
    fn execute_idle_statement_renders_a_write_outcome_from_reordered_and_whitespace_varied_json_in_every_format(
    ) {
        let columns = vec!["n".to_string()];
        let rows = vec![vec![grax_wire::WireCell::Int(1)]];
        let stats = grax_wire::WireStats { rows_returned: 1 };
        let columns_json = serde_json::to_string(&columns).expect("encode columns");
        let rows_json = serde_json::to_string(&rows).expect("encode rows");
        let stats_json = serde_json::to_string(&stats).expect("encode stats");
        let version = grax_wire::WireVersion::CURRENT.0;
        let raw = format!(
            "{{\n  \"format_version\"   :   {version},\n  \"body\":   {{\n    \"rows\" :  {rows_json} ,\n    \
             \"kind\":\"write\",\n\"stats\":{stats_json},\n      \"columns\"  : {columns_json}\n  }}\n}}"
        );

        {
            let server =
                LoopbackServer::start_counting("HTTP/1.1 200 OK", raw.clone().into_bytes());
            let backend = RemoteBackend::new(server.url.clone()).unwrap();
            let outcome = dispatch_idle_statement(&backend, "CREATE (n:Person) RETURN n");
            let WorkerOutcome::Rendered(RenderedStatement { rendered, .. }) = outcome else {
                panic!("expected WorkerOutcome::Rendered for reordered/whitespace-varied JSON");
            };
            let expected_cell_text = grax_cli::wire_cell_table_text(&grax_wire::WireCell::Int(1))
                .expect("render a plain Int cell");
            assert!(
                rendered.contains(&expected_cell_text),
                "rendered table {rendered:?} must contain the decoded write row's own rendered text"
            );
            assert!(
                !rendered.contains("\"kind\""),
                "must never print the raw response body"
            );
            let accepted = server.accepted_connections_handle();
            server.recorded_request();
            assert_eq!(
                accepted.load(std::sync::atomic::Ordering::SeqCst),
                1,
                "must never attempt a second connection (no retry)"
            );
        }

        {
            let server =
                LoopbackServer::start_counting("HTTP/1.1 200 OK", raw.clone().into_bytes());
            let backend = RemoteBackend::new(server.url.clone()).unwrap();
            let outcome = dispatch_idle_statement_with_format(
                &backend,
                "CREATE (n:Person) RETURN n",
                crate::FormatSelection::Json,
            );
            let WorkerOutcome::Rendered(RenderedStatement { rendered, .. }) = outcome else {
                panic!("expected WorkerOutcome::Rendered for reordered/whitespace-varied JSON");
            };
            let expected =
                grax_cli::render_json(&columns, &rows).expect("render the canonical JSON output");
            assert_eq!(
                rendered, expected,
                "JSON output for reordered/whitespace-varied input must exactly match the canonical \
                 renderer's own output for the same columns/rows"
            );
            let accepted = server.accepted_connections_handle();
            server.recorded_request();
            assert_eq!(
                accepted.load(std::sync::atomic::Ordering::SeqCst),
                1,
                "must never attempt a second connection (no retry)"
            );
        }

        {
            let server = LoopbackServer::start_counting("HTTP/1.1 200 OK", raw.into_bytes());
            let backend = RemoteBackend::new(server.url.clone()).unwrap();
            let outcome = dispatch_idle_statement_with_format(
                &backend,
                "CREATE (n:Person) RETURN n",
                crate::FormatSelection::Ndjson,
            );
            let WorkerOutcome::Rendered(RenderedStatement { rendered, .. }) = outcome else {
                panic!("expected WorkerOutcome::Rendered for reordered/whitespace-varied JSON");
            };
            let expected = grax_cli::render_ndjson(&columns, &rows)
                .expect("render the canonical NDJSON output");
            assert_eq!(
                rendered, expected,
                "NDJSON output for reordered/whitespace-varied input must exactly match the \
                 canonical renderer's own output for the same columns/rows"
            );
            let accepted = server.accepted_connections_handle();
            server.recorded_request();
            assert_eq!(
                accepted.load(std::sync::atomic::Ordering::SeqCst),
                1,
                "must never attempt a second connection (no retry)"
            );
        }
    }

    /// Phase 6 Slice 5, sub-slice 5b, Story 13 (AC1): `FormatSelection::Json` renders through
    /// `grax_cli::render_json` -- proven by round-tripping the rendered string back through
    /// `grax_wire::from_json` (the same decode-and-check style
    /// `format_selection_changes_output_per_format` already uses for the embedded path), not by
    /// string-matching `render_wire_table`'s own table shape.
    #[test]
    fn execute_idle_statement_with_json_format_renders_through_render_json() {
        let response = grax_wire::WireResponse {
            handle: None,
            effective_deadline: None,
            format_version: grax_wire::WireVersion::CURRENT,
            body: grax_wire::WireResponseBody::Rows {
                columns: vec!["n".to_string()],
                rows: vec![vec![grax_wire::WireCell::Int(1)]],
                stats: grax_wire::WireStats { rows_returned: 1 },
            },
        };
        let server = LoopbackServer::start(
            "HTTP/1.1 200 OK",
            serde_json::to_vec(&response).expect("encode response"),
        );
        let backend = RemoteBackend::new(server.url.clone()).unwrap();

        let outcome =
            dispatch_idle_statement_with_format(&backend, "RETURN 1", crate::FormatSelection::Json);
        let WorkerOutcome::Rendered(RenderedStatement { rendered, .. }) = outcome else {
            panic!("expected WorkerOutcome::Rendered");
        };
        let decoded: grax_wire::WireResponse = grax_wire::from_json(&rendered)
            .expect("JSON format output must decode as a WireResponse");
        match decoded.body {
            grax_wire::WireResponseBody::Rows { columns, rows, .. } => {
                assert_eq!(columns, vec!["n".to_string()]);
                assert_eq!(rows, vec![vec![grax_wire::WireCell::Int(1)]]);
            }
            other => panic!("expected WireResponseBody::Rows, got {other:?}"),
        }
    }

    /// Phase 6 Slice 5, sub-slice 5b, Story 14 (AC1): `FormatSelection::Ndjson` renders through
    /// `grax_cli::render_ndjson` -- the exact Header/Row/Terminal record shape, in that order.
    #[test]
    fn execute_idle_statement_with_ndjson_format_renders_header_row_terminal_in_order() {
        let response = grax_wire::WireResponse {
            handle: None,
            effective_deadline: None,
            format_version: grax_wire::WireVersion::CURRENT,
            body: grax_wire::WireResponseBody::Rows {
                columns: vec!["n".to_string()],
                rows: vec![vec![grax_wire::WireCell::Int(1)]],
                stats: grax_wire::WireStats { rows_returned: 1 },
            },
        };
        let server = LoopbackServer::start(
            "HTTP/1.1 200 OK",
            serde_json::to_vec(&response).expect("encode response"),
        );
        let backend = RemoteBackend::new(server.url.clone()).unwrap();

        let outcome = dispatch_idle_statement_with_format(
            &backend,
            "RETURN 1",
            crate::FormatSelection::Ndjson,
        );
        let WorkerOutcome::Rendered(RenderedStatement { rendered, .. }) = outcome else {
            panic!("expected WorkerOutcome::Rendered");
        };
        let mut lines = rendered.lines();
        let header: grax_wire::WireNdjsonRecord =
            grax_wire::from_json(lines.next().expect("expected a header line"))
                .expect("the NDJSON header line must decode");
        match header {
            grax_wire::WireNdjsonRecord::Header(header) => {
                assert_eq!(header.columns, vec!["n".to_string()]);
            }
            other => panic!("expected WireNdjsonRecord::Header, got {other:?}"),
        }
        let row: grax_wire::WireNdjsonRecord =
            grax_wire::from_json(lines.next().expect("expected a row line"))
                .expect("the NDJSON row line must decode");
        match row {
            grax_wire::WireNdjsonRecord::Row(row) => {
                assert_eq!(row.values, vec![grax_wire::WireCell::Int(1)]);
            }
            other => panic!("expected WireNdjsonRecord::Row, got {other:?}"),
        }
        let terminal: grax_wire::WireNdjsonRecord =
            grax_wire::from_json(lines.next().expect("expected a terminal line"))
                .expect("the NDJSON terminal line must decode");
        match terminal {
            grax_wire::WireNdjsonRecord::Terminal(envelope) => match envelope.body {
                grax_wire::WireTerminalBody::Clean { stats } => {
                    assert_eq!(stats.rows_returned, 1);
                }
                other => panic!("expected a Clean terminal body, got {other:?}"),
            },
            other => panic!("expected WireNdjsonRecord::Terminal, got {other:?}"),
        }
        assert!(
            lines.next().is_none(),
            "expected exactly three NDJSON records"
        );
    }

    /// A recording [`grax_cli::ObservationSink`] behind an `Arc<Mutex<..>>` so a test can inspect
    /// what it recorded after the worker thread has joined (Phase 6 Slice 7, sub-slice 7a, Story 4).
    #[derive(Default)]
    struct RecordingSink {
        observed: Vec<(Vec<String>, Vec<Vec<grax_wire::WireCell>>)>,
    }
    struct RecordingSinkHandle(std::sync::Arc<std::sync::Mutex<RecordingSink>>);
    impl grax_cli::ObservationSink for RecordingSinkHandle {
        fn observe_table(&mut self, _presentation: &grax_cli::TablePresentation) {
            panic!("the remote tabular path must never call observe_table");
        }
        fn observe_rows(&mut self, columns: &[String], rows: &[Vec<grax_wire::WireCell>]) {
            let mut inner = self.0.lock().unwrap();
            inner.observed.push((columns.to_vec(), rows.to_vec()));
        }
    }

    /// Phase 6 Slice 7, sub-slice 7a, Story 4 (AC3): remote tabular publication observes the
    /// already-decoded canonical columns/wire rows -- the complete row payload, not merely a row
    /// count, so a corrupted or substituted cell value would fail this test -- before its existing
    /// per-format render branch, exactly once, regardless of which of the three formats is
    /// ultimately rendered.
    #[test]
    fn execute_idle_statement_observes_decoded_rows_exactly_once_before_rendering_in_every_format()
    {
        for format in [
            crate::FormatSelection::Table,
            crate::FormatSelection::Json,
            crate::FormatSelection::Ndjson,
        ] {
            let response = grax_wire::WireResponse {
                handle: None,
                effective_deadline: None,
                format_version: grax_wire::WireVersion::CURRENT,
                body: grax_wire::WireResponseBody::Rows {
                    columns: vec!["n".to_string(), "s".to_string()],
                    rows: vec![
                        vec![
                            grax_wire::WireCell::Int(1),
                            grax_wire::WireCell::Str("first".to_string()),
                        ],
                        vec![
                            grax_wire::WireCell::Int(2),
                            grax_wire::WireCell::Str("second".to_string()),
                        ],
                    ],
                    stats: grax_wire::WireStats { rows_returned: 2 },
                },
            };
            let server = LoopbackServer::start(
                "HTTP/1.1 200 OK",
                serde_json::to_vec(&response).expect("encode response"),
            );
            let backend = RemoteBackend::new(server.url.clone()).unwrap();
            let control = ControlRegistry::new();
            let (generation, cancel) = control.publish_pending();
            let sink = std::sync::Arc::new(std::sync::Mutex::new(RecordingSink::default()));
            let tap = grax_cli::ObservationTap::new(RecordingSinkHandle(sink.clone()));
            let handle = backend.execute_idle_statement(
                "RETURN 1".to_string(),
                cancel,
                &control,
                generation,
                PresentationOptions::new(format),
                tap,
            );
            let outcome = handle.join().expect("worker thread must not panic");
            assert!(
                matches!(outcome, WorkerOutcome::Rendered(_)),
                "{format:?}: expected WorkerOutcome::Rendered"
            );

            let observed = sink.lock().unwrap();
            assert_eq!(
                observed.observed.len(),
                1,
                "{format:?}: the tap must fire exactly once"
            );
            let (columns, rows) = &observed.observed[0];
            assert_eq!(columns, &vec!["n".to_string(), "s".to_string()]);
            assert_eq!(
                rows,
                &vec![
                    vec![
                        grax_wire::WireCell::Int(1),
                        grax_wire::WireCell::Str("first".to_string()),
                    ],
                    vec![
                        grax_wire::WireCell::Int(2),
                        grax_wire::WireCell::Str("second".to_string()),
                    ],
                ],
                "{format:?}: the tap must observe the complete, correct row payload"
            );
        }
    }

    /// An `OutputSink` that shares one ordered event log with an `ObservationSink`, so a test can
    /// prove real causal ordering between the tap firing and the shell writing rendered text to its
    /// output channel -- not merely that both eventually happened somewhere during the call.
    struct OrderLoggingOutput {
        log: std::sync::Arc<std::sync::Mutex<Vec<&'static str>>>,
        out: String,
    }
    impl crate::OutputSink for OrderLoggingOutput {
        fn write_line_out(&mut self, text: &str) -> std::io::Result<()> {
            self.log.lock().unwrap().push("output");
            self.out.push_str(text);
            self.out.push('\n');
            Ok(())
        }
        fn write_line_err(&mut self, _text: &str) {}
        fn write_err_raw(&mut self, _text: &str) {}
    }
    struct OrderLoggingSink {
        log: std::sync::Arc<std::sync::Mutex<Vec<&'static str>>>,
    }
    impl grax_cli::ObservationSink for OrderLoggingSink {
        fn observe_table(&mut self, _presentation: &grax_cli::TablePresentation) {
            self.log.lock().unwrap().push("observe");
        }
        fn observe_rows(&mut self, _columns: &[String], _rows: &[Vec<grax_wire::WireCell>]) {
            self.log.lock().unwrap().push("observe");
        }
    }

    /// Phase 6 Slice 7, sub-slice 7a, Story 4 (AC3), round-1 review finding 1: proves genuine causal
    /// ordering (not merely "both eventually fired") between the tap and the shell's own output
    /// channel, for the remote path, through the real, unmodified `dispatch_line`/`ShellSession`
    /// production entry point -- across all three formats. Since observation and output are two
    /// distinct production boundaries (the tap fires inside `render_decoded_outcome`, strictly before
    /// its return value is later handed to `out.write_line_out` by the shared dispatcher), a shared
    /// ordered log recording both proves the tap cannot have been reordered to after publication.
    #[test]
    fn dispatch_line_observes_decoded_rows_before_writing_them_to_the_output_channel_in_every_format(
    ) {
        for format in [
            crate::FormatSelection::Table,
            crate::FormatSelection::Json,
            crate::FormatSelection::Ndjson,
        ] {
            let response = grax_wire::WireResponse {
                handle: None,
                effective_deadline: None,
                format_version: grax_wire::WireVersion::CURRENT,
                body: grax_wire::WireResponseBody::Rows {
                    columns: vec!["n".to_string()],
                    rows: vec![vec![grax_wire::WireCell::Int(1)]],
                    stats: grax_wire::WireStats { rows_returned: 1 },
                },
            };
            let server = LoopbackServer::start(
                "HTTP/1.1 200 OK",
                serde_json::to_vec(&response).expect("encode response"),
            );
            let backend = RemoteBackend::new(server.url.clone()).unwrap();
            let control = ControlRegistry::new();
            let mut state = PersistentShellState::new();
            state.presentation = PresentationOptions::new(format);
            let log = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
            let tap = grax_cli::ObservationTap::new(OrderLoggingSink { log: log.clone() });
            let mut out = OrderLoggingOutput {
                log: log.clone(),
                out: String::new(),
            };
            let mut session = ShellSession::new(&control, &backend, &mut state, &mut out, &tap);

            let outcome =
                dispatch_line(&mut session, SourceContext::TOP_LEVEL, "RETURN 1;", |_| {});
            assert!(
                matches!(outcome, LineOutcome::Continue(RecoverableFailure::None)),
                "{format:?}: expected a clean, successful dispatch"
            );

            let recorded = log.lock().unwrap();
            assert_eq!(
                *recorded,
                vec!["observe", "output"],
                "{format:?}: the tap must fire strictly before the rendered text reaches the \
                 output channel"
            );
        }
    }

    #[test]
    fn execute_active_statement_reports_unsupported() {
        let backend = remote();
        let control = ControlRegistry::new();
        let (_generation, cancel) = control.publish_pending();
        let result = backend.execute_active_statement(
            "RETURN 1",
            &cancel,
            PresentationOptions::new(crate::FormatSelection::Table),
            &discard_tap(),
        );
        let Err(StatementFailure::Execution(grax::Error::Unsupported(message))) = result else {
            panic!("expected Err(StatementFailure::Execution(Unsupported))");
        };
        assert_eq!(message, "statement execution over a remote connection");
    }

    /// Phase 6 Slice 5, sub-slice 5c, Story 17 (AC1): replaces the pre-Story-17
    /// `admission_rejection_never_opens_any_connection_for_a_write_or_either_ddl_sugar_form` -- since
    /// `admit_statement` no longer rejects anything, this proves the opposite: an ordinary write, a
    /// direct DDL statement, and both index-DDL sugar forms all genuinely dispatch through the real,
    /// unmodified `dispatch_line`/`ShellSession` production entry point, each producing exactly one
    /// `POST /query` request with `mode: Write` and no other endpoint -- proving "no `/indexes`
    /// mutation endpoint is ever hit" simply because the single request each fixture ever receives is
    /// confirmed to be `POST /query`. Each case's own response fixture reuses the identical
    /// `WireResponseBody::Write`/`WireResponseBody::Ddl` shapes
    /// `execute_idle_statement_renders_a_write_outcome_from_reordered_and_whitespace_varied_json_in_every_format`/
    /// `execute_idle_statement_renders_ddl_through_the_shared_ddl_renderers_for_direct_and_sugared_forms`
    /// already prove render exactly via the shared renderers -- "expected shared rendering" is proven
    /// by construction (the identical decoded shape, through the identical unmodified rendering code)
    /// plus this test's own `LineOutcome::Continue(RecoverableFailure::None)` proof that no error of
    /// any kind (admission, dispatch, decode, accept, render, or the stdout write) occurred when driven
    /// through the real `dispatch_line` entry point `admit_statement` used to block -- not by
    /// re-capturing `dispatch_line`'s own stdout bytes, which this codebase has no seam to do without
    /// `unsafe` fd redirection (forbidden by `#![forbid(unsafe_code)]`).
    #[test]
    fn dispatch_line_dispatches_every_mutation_form_exactly_once_to_post_query_with_write_mode() {
        let mut captured_out = TestOutput::default();
        let write_response = grax_wire::WireResponse {
            handle: None,
            effective_deadline: None,
            format_version: grax_wire::WireVersion::CURRENT,
            body: grax_wire::WireResponseBody::Write {
                columns: vec!["n".to_string()],
                rows: vec![vec![grax_wire::WireCell::Int(1)]],
                stats: grax_wire::WireStats { rows_returned: 1 },
            },
        };
        let ddl_response = grax_wire::WireResponse {
            handle: None,
            effective_deadline: None,
            format_version: grax_wire::WireVersion::CURRENT,
            body: grax_wire::WireResponseBody::Ddl {
                job_id: 11,
                index_id: 4,
                generation: 1,
                state: grax_wire::WireIndexJobState::Online,
            },
        };

        let cases = [
            (
                "ordinary write",
                "CREATE (n:Person) RETURN n;",
                serde_json::to_vec(&write_response).expect("encode write response"),
            ),
            (
                "direct DDL",
                "CREATE INDEX ON :Person(name);",
                serde_json::to_vec(&ddl_response).expect("encode ddl response"),
            ),
            (
                "create-index sugar",
                ":create-index Person name",
                serde_json::to_vec(&ddl_response).expect("encode ddl response"),
            ),
            (
                "drop-index sugar",
                ":drop-index Person name",
                serde_json::to_vec(&ddl_response).expect("encode ddl response"),
            ),
        ];

        for (label, statement, encoded_response) in cases {
            let server = LoopbackServer::start_counting("HTTP/1.1 200 OK", encoded_response);
            let backend = RemoteBackend::new(server.url.clone()).unwrap();
            let control = ControlRegistry::new();
            let mut state = PersistentShellState::new();
            let tap = discard_tap();
            let mut session =
                ShellSession::new(&control, &backend, &mut state, &mut captured_out, &tap);

            let outcome = dispatch_line(&mut session, SourceContext::TOP_LEVEL, statement, |_| {});
            assert!(
                matches!(outcome, LineOutcome::Continue(RecoverableFailure::None)),
                "{label} ({statement:?}) must dispatch and render successfully now that the \
                 admission gate is lifted"
            );

            let accepted = server.accepted_connections_handle();
            let request = server.recorded_request();
            assert_eq!(request.method, "POST", "{label}: expected a POST request");
            assert_eq!(
                request.path, "/query",
                "{label}: expected the only endpoint ever hit to be /query, never /indexes"
            );
            let decoded: grax_wire::WireRequest =
                serde_json::from_slice(&request.body).expect("request body must be a WireRequest");
            assert_eq!(
                decoded.mode,
                grax_wire::WireExecutionMode::Write,
                "{label}: expected mode Write"
            );
            assert_eq!(
                accepted.load(std::sync::atomic::Ordering::SeqCst),
                1,
                "{label}: must dispatch exactly once (no retry)"
            );
        }
    }

    /// Phase 6 Slice 5, sub-slice 5c, Story 18 (AC2): three write statements, dispatched in sequence
    /// through one shared `RemoteBackend`/`ShellSession`, remain fully independent -- a definitive
    /// middle failure neither poisons nor blocks the final statement, each opens its own connection
    /// (`Connection: close`, no retry, no pooling), and `transaction_is_active` never apparently
    /// changes around any of them (a remote connection has no transaction state at all; Story 3). The
    /// middle statement's own response is the identical `WireErrorResponse` shape
    /// `run_statement_maps_a_server_failure_matrix_to_definitive_server_never_outcome_unknown` already
    /// proves decodes as `RemoteMutationFailure::DefinitiveServer` (not just `Occurred` in the
    /// abstract) -- proven by construction rather than re-derived here, since `LineOutcome` itself
    /// carries only the coarse `RecoverableFailure`, not the underlying `StatementFailure`.
    #[test]
    fn dispatch_line_keeps_consecutive_remote_writes_independent_across_success_failure_success() {
        let mut captured_out = TestOutput::default();
        let committed_response = {
            let response = grax_wire::WireResponse {
                handle: None,
                effective_deadline: None,
                format_version: grax_wire::WireVersion::CURRENT,
                body: grax_wire::WireResponseBody::Committed,
            };
            serde_json::to_vec(&response).expect("encode committed response")
        };
        let definitive_failure_response = {
            let failure = grax_wire::WireErrorResponse {
                format_version: grax_wire::WireVersion::CURRENT,
                code: grax_wire::WireErrorCode::InvalidQuery,
                message: grax_core::ErrorCode::from(grax_wire::WireErrorCode::InvalidQuery)
                    .public_message()
                    .to_string(),
                partial_plan: None,
            };
            serde_json::to_vec(&failure).expect("encode failure response")
        };

        let server = LoopbackServer::start_scripted(vec![
            ("HTTP/1.1 200 OK", committed_response.clone()),
            (
                "HTTP/1.1 500 Internal Server Error",
                definitive_failure_response,
            ),
            ("HTTP/1.1 200 OK", committed_response),
        ]);
        let backend = RemoteBackend::new(server.url.clone()).unwrap();
        let control = ControlRegistry::new();
        let mut state = PersistentShellState::new();
        let tap = discard_tap();
        let mut session =
            ShellSession::new(&control, &backend, &mut state, &mut captured_out, &tap);

        assert!(
            !backend.transaction_is_active(),
            "expected no apparent transaction state before the first dispatch"
        );

        let first = dispatch_line(
            &mut session,
            SourceContext::TOP_LEVEL,
            "CREATE (n:Person {seq: 1}) RETURN n;",
            |_| {},
        );
        assert!(
            matches!(first, LineOutcome::Continue(RecoverableFailure::None)),
            "expected the first write to succeed"
        );
        assert!(
            !backend.transaction_is_active(),
            "expected no apparent transaction state after the first dispatch"
        );

        let second = dispatch_line(
            &mut session,
            SourceContext::TOP_LEVEL,
            "CREATE (n:Person {seq: 2}) RETURN n;",
            |_| {},
        );
        assert!(
            matches!(second, LineOutcome::Continue(RecoverableFailure::Occurred)),
            "expected the second write to fail"
        );
        assert!(
            !backend.transaction_is_active(),
            "expected no apparent transaction state after the second (failing) dispatch"
        );

        let third = dispatch_line(
            &mut session,
            SourceContext::TOP_LEVEL,
            "CREATE (n:Person {seq: 3}) RETURN n;",
            |_| {},
        );
        assert!(
            matches!(third, LineOutcome::Continue(RecoverableFailure::None)),
            "expected the third write to succeed despite the second write's own failure"
        );
        assert!(
            !backend.transaction_is_active(),
            "expected no apparent transaction state after the third dispatch"
        );

        let accepted = server.accepted_connections_handle();
        let requests = server.recorded_requests(3);
        assert_eq!(
            accepted.load(std::sync::atomic::Ordering::SeqCst),
            3,
            "expected exactly three separately accepted connections, no retry"
        );
        for (index, request) in requests.iter().enumerate() {
            assert_eq!(
                request.method, "POST",
                "request {index}: expected a POST request"
            );
            assert_eq!(
                request.path, "/query",
                "request {index}: expected the only endpoint ever hit to be /query"
            );
            assert_eq!(
                request.connection_header.as_deref(),
                Some("close"),
                "request {index}: expected Connection: close"
            );
        }
    }

    /// Phase 6 Slice 5, sub-slice 5e, Story 4b: a real remote read, genuinely blocked mid-body-decode
    /// against a server that sent valid headers plus a truncated body then never sends the rest, is
    /// cancelled through `ControlRegistry::cancel_running` -- the same entry point a real SIGINT
    /// handler uses. Drives `RemoteBackend::execute_idle_statement` directly (mirroring
    /// `statement_worker.rs`'s own
    /// `fresh_pending_sigint_precancels_before_worker_entry_and_shell_recovers` precedent for the
    /// embedded worker) rather than through `dispatch_line`, so the joined `WorkerOutcome` can be
    /// inspected directly and unambiguously -- `LineOutcome` alone cannot distinguish
    /// `CancellationWon` from an incorrectly-published failure, since both fold into the same
    /// `RecoverableFailure::Occurred`.
    ///
    /// Round-2 review finding: a hook firing merely "before `read_response` is called" cannot rule out
    /// cancellation racing ahead of the worker's own blocking read call, which would only prove "an
    /// already-shutdown socket fails fast," not "a genuinely blocked read was unblocked." Fixed by
    /// reusing `LoopbackServer::start_with_raw_prefix_then_hang` and
    /// `set_after_first_body_byte_hook_for_test_cross_thread` -- the SAME genuine, syscall-confirmed
    /// forward-progress point Story 3's own round-3 finding already established for the same-thread
    /// case -- so this test cancels only once the worker has read a real first body byte and is
    /// genuinely blocked in `read_exact` waiting for the remaining, never-sent bytes.
    ///
    /// Round-2 review finding: the worker's own bounded join must run BEFORE the server's own join, not
    /// after -- an unbounded server-side join performed first would hang forever on a `cancel()`
    /// regression that never actually calls `shutdown()`, defeating the whole point of a bound. Both
    /// joins are bounded here, worker first.
    #[test]
    fn execute_idle_statement_read_is_cancelled_through_the_registry_and_joins_promptly() {
        const RAW_PREFIX: &[u8] = b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\nX";
        let mut server = LoopbackServer::start_with_raw_prefix_then_hang(RAW_PREFIX);
        // Taken out immediately, before any fallible rendezvous below (round-3 review finding): a plain
        // `JoinHandle` left un-joined on drop (e.g. a panic unwinding through this test) simply detaches
        // the thread, whereas `LoopbackServer`'s own `Drop` impl performs an UNBOUNDED `handle.join()`
        // on whatever is still in its `handle` field -- leaving it there until after the worker's own
        // bounded wait would let a genuine `cancel()` shutdown regression (which panics at that bounded
        // wait) hang the test forever during unwind instead of failing fast.
        let server_handle = server
            .handle
            .take()
            .expect("start_with_raw_prefix_then_hang always sets handle");
        let backend = RemoteBackend::new(server.url.clone()).unwrap();
        let control = ControlRegistry::new();
        let (generation, cancel) = control.publish_pending();

        let (blocked_tx, blocked_rx) = std::sync::mpsc::sync_channel::<()>(0);
        let _hook_guard = set_after_first_body_byte_hook_for_test_cross_thread(move || {
            let _ = blocked_tx.send(());
        });

        let handle = backend.execute_idle_statement(
            "RETURN 1;".to_string(),
            cancel,
            &control,
            generation,
            PresentationOptions::new(crate::FormatSelection::Table),
            discard_tap(),
        );

        // Proves `connect`/`mark_dispatched`/`write_request` genuinely completed AND the worker has
        // already read a real first body byte and is now genuinely blocked in `read_exact` waiting for
        // the rest, before this thread ever cancels.
        server
            .request
            .recv()
            .expect("must receive the dispatched request before cancelling");
        blocked_rx
            .recv_timeout(std::time::Duration::from_secs(5))
            .expect("the worker must read a real first body byte (genuinely blocked) within 5s");

        assert!(
            control.cancel_running(),
            "cancel_running must claim the Running generation"
        );

        // A bounded join FIRST, not nextest's own much longer slow-timeout and not an unbounded server
        // join: proves the blocking read was genuinely unblocked promptly, not merely detached and
        // leaked, and fails fast (rather than hanging forever) if `cancel()`'s own shutdown regressed.
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let _ = done_tx.send(handle.join().expect("worker must not panic"));
        });
        let outcome = done_rx
            .recv_timeout(std::time::Duration::from_secs(5))
            .expect("the worker must join within 5s of cancellation");

        match outcome {
            WorkerOutcome::CancellationWon => {}
            WorkerOutcome::Rendered(RenderedStatement { rendered, .. }) => {
                panic!("expected CancellationWon, not a rendered result: {rendered:?}")
            }
            WorkerOutcome::Failed(diagnostic) => panic!(
                "expected CancellationWon, not a failure: {}",
                crate::diagnostic_message(&diagnostic.failure)
            ),
        }
        assert!(control.clear(generation));
        assert!(
            control.is_idle(),
            "the registry must be idle once this generation is cleared"
        );

        // The server observes the closure too, now bounded the same way: by this point the worker's
        // own join already confirmed `cancel()`'s `shutdown()` syscall genuinely ran (synchronously, on
        // this test's own thread, inside the `cancel_running()` call above), so the server's own
        // blocked peer read should unblock essentially immediately -- bounded here anyway rather than
        // assumed.
        let (server_done_tx, server_done_rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let _ = server_done_tx.send(server_handle.join());
        });
        server_done_rx
            .recv_timeout(std::time::Duration::from_secs(5))
            .expect("the server thread must observe the closure within 5s")
            .expect("server thread must not panic");
    }

    /// Phase 6 Slice 5, sub-slice 5e, Story 4b: a cancellation claimed in the publish-to-spawn gap --
    /// before `execute_idle_statement`'s own worker ever registers `RemoteRequestOwner` with the
    /// registry -- prevents any connection from ever being attempted. Pre-cancels the generation via
    /// `publish_pending` then `cancel_running` (mirroring
    /// `fresh_pending_sigint_precancels_before_worker_entry_and_shell_recovers`'s own precedent in
    /// `statement_worker.rs`) before ever calling `execute_idle_statement`, then joins the returned
    /// handle directly to inspect the exact `WorkerOutcome`.
    ///
    /// Deliberately does NOT use `LoopbackServer` here: this test's own claim is that NO connection is
    /// EVER attempted, so any `LoopbackServer` variant's own handler thread would block forever inside
    /// `listener.accept()` (nothing will ever connect to unblock it), and `LoopbackServer`'s `Drop`
    /// impl joining that handle would hang the test. A bare, non-blocking listener -- never handed off
    /// to any background thread -- lets this test check "was anything ever queued to accept" with one
    /// direct, immediate call, with nothing to join or leak.
    #[test]
    fn a_cancellation_in_the_publish_to_spawn_gap_prevents_any_remote_connection() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind loopback listener");
        listener
            .set_nonblocking(true)
            .expect("set the listener non-blocking");
        let addr = listener.local_addr().expect("read loopback local addr");
        let backend = RemoteBackend::new(format!("http://{addr}")).unwrap();
        let control = ControlRegistry::new();
        let (generation, cancel) = control.publish_pending();
        assert!(
            control.cancel_running(),
            "cancel_running must claim the Pending generation in the publish-to-spawn gap"
        );

        let handle = backend.execute_idle_statement(
            "RETURN 1;".to_string(),
            cancel,
            &control,
            generation,
            PresentationOptions::new(crate::FormatSelection::Table),
            discard_tap(),
        );
        match handle.join().expect("worker must not panic") {
            WorkerOutcome::CancellationWon => {}
            WorkerOutcome::Rendered(RenderedStatement { rendered, .. }) => {
                panic!("expected CancellationWon, not a rendered result: {rendered:?}")
            }
            WorkerOutcome::Failed(diagnostic) => panic!(
                "expected CancellationWon, not a failure: {}",
                crate::diagnostic_message(&diagnostic.failure)
            ),
        }
        match listener.accept() {
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {}
            other => panic!(
                "expected zero connection attempts once cancellation claimed the generation before \
                 the worker could register its own owner, but the listener's own backlog was not \
                 empty: {other:?}"
            ),
        }
    }

    /// Phase 6 Slice 5, sub-slice 5e, Story 9 (AC4), variant-level half: the MUTATION counterpart of
    /// `a_cancellation_in_the_publish_to_spawn_gap_prevents_any_remote_connection` directly above.
    /// Same window and same pre-cancellation; the only behavioral delta is the statement class, which
    /// is exactly the difference this story introduces. Uses `LoopbackServer::start_as_trap` rather
    /// than that sibling's hand-rolled bare listener: the trap is the purpose-built fixture for a
    /// zero-connection expectation and additionally proves zero PARSED REQUESTS via
    /// `no_request_was_received`, which a single non-blocking `accept()` poll cannot show.
    ///
    /// A read is silently `CancellationWon` (correct: the user pressed Ctrl-C and no durable question
    /// remains). A mutation must NOT be: nothing was dispatched -- this asserts zero connection
    /// attempts, so the request-level `mark_dispatched()` marker was certainly never crossed -- so the
    /// truthful answer is `DefinitelyNotApplied`, and AC4 requires it be *reported*, not merely be
    /// true. Before this story the rejected-handoff arm returned `CancellationWon` for every statement
    /// class, and `main.rs` prints nothing at all for that outcome, so cancelling a remote `CREATE`
    /// here told the user neither "not applied" nor "outcome unknown".
    ///
    /// Asserts the exact `StatementFailure` variant, which is the assertion `dispatch_line`'s own
    /// coarse `LineOutcome` structurally cannot make (`recoverable_failure_for` collapses every
    /// `RemoteMutation(_)` to `RecoverableFailure::Occurred`); the dispatcher-level rendezvous half
    /// lives in the test immediately below.
    #[test]
    fn a_pending_cancellation_reports_a_mutation_as_definitely_not_applied_with_no_connection_attempted(
    ) {
        let server = LoopbackServer::start_as_trap();
        let accepted = server.accepted_connections_handle();
        let backend = RemoteBackend::new(server.url.clone()).unwrap();
        let control = ControlRegistry::new();
        let (generation, cancel) = control.publish_pending();
        assert!(
            control.cancel_running(),
            "cancel_running must claim the Pending generation in the publish-to-spawn gap"
        );

        // No trailing `;`: `build_request` classifies via `grax_query::parse_statement`, which does
        // not accept the terminator, and falls back to `Read` when parsing fails -- which would make
        // this test silently exercise the READ path instead of the mutation path it is about. The
        // shell never passes one here either (`dispatch_line` frames statements without it).
        let handle = backend.execute_idle_statement(
            "CREATE (n:Person) RETURN n".to_string(),
            cancel,
            &control,
            generation,
            PresentationOptions::new(crate::FormatSelection::Table),
            discard_tap(),
        );
        match handle.join().expect("worker must not panic") {
            WorkerOutcome::Failed(diagnostic) => match diagnostic.failure {
                StatementFailure::RemoteMutation(RemoteMutationFailure::DefinitelyNotApplied(
                    reason,
                )) => {
                    assert!(
                        reason.contains("cancelled before dispatch"),
                        "expected the reported reason to name the cause, got: {reason:?}"
                    );
                }
                other => panic!(
                    "expected DefinitelyNotApplied, got: {}",
                    crate::diagnostic_message(&other)
                ),
            },
            WorkerOutcome::CancellationWon => panic!(
                "a cancelled-before-dispatch MUTATION must be reported as DefinitelyNotApplied, not \
                 silently discarded as CancellationWon -- AC4 requires it be reported, and the user \
                 would otherwise learn nothing about whether their write applied"
            ),
            WorkerOutcome::Rendered(RenderedStatement { rendered, .. }) => {
                panic!("expected DefinitelyNotApplied, not a rendered result: {rendered:?}")
            }
        }
        // `start_as_trap` is the only `LoopbackServer` constructor that can positively prove ZERO
        // connections: it binds non-blocking and polls a bounded window, so a never-visited trap
        // still terminates (every blocking-accept variant would deadlock in `Drop`'s own join). Read
        // the count only AFTER `no_request_was_received` has joined the handler, so the trap's full
        // polling window has genuinely elapsed rather than being sampled before it started.
        server.no_request_was_received();
        assert_eq!(
            accepted.load(std::sync::atomic::Ordering::SeqCst),
            0,
            "a mutation cancelled before dispatch must never open a connection at all"
        );
    }

    /// Phase 6 Slice 5, sub-slice 5e, Story 9 (AC4), dispatcher-level half: reaches the SAME window
    /// through the real production rendezvous rather than by pre-cancelling by hand. `dispatch_line`
    /// calls its `record_dispatched` hook strictly after `publish_pending()` and strictly before
    /// `execute_idle_statement(..)`, so firing `cancel_running()` inside that hook lands
    /// deterministically in the Pending phase with no timing inference -- the same idiom
    /// `dispatch_line_active_transaction_publish_pending_precedes_record_dispatched_hook` established
    /// in `main.rs`. `cancel_running()` returning `true` from inside the hook is itself the proof the
    /// slot really was `Pending` when the claim landed.
    ///
    /// Note the two distinct markers this story is about: `record_dispatched` (dispatcher-level, where
    /// cancellation is fired from) and `RequestAttempt::mark_dispatched()` (request-level, what the
    /// abandonment classification is built on). The proof is that a claim via the former stops the
    /// attempt from ever reaching the latter -- here, from ever opening a socket at all.
    ///
    /// **What this test does and does not discriminate.** `LineOutcome` carries only the coarse class,
    /// and `recoverable_failure_for` maps every `RemoteMutation(_)` to `RecoverableFailure::Occurred`
    /// -- as does `WorkerOutcome::CancellationWon`. So the `Occurred` assertion below deliberately
    /// does NOT distinguish this story's own fix (`DefinitelyNotApplied`) from the pre-fix silent
    /// `CancellationWon`; it distinguishes both from `RecoverableFailure::OutcomeUnknown`, which is
    /// the AC4-vs-AC5 boundary, at the layer the shell actually consumes. Pinning the exact variant
    /// is the sibling test's job, and only its job. What this test uniquely establishes is the part
    /// the sibling cannot: that the REAL production dispatcher rendezvous lands the claim in the
    /// Pending phase, and that nothing is dispatched when it does.
    #[test]
    fn the_dispatcher_rendezvous_cancels_a_pending_mutation_without_ever_dispatching_it() {
        let mut captured_out = TestOutput::default();
        let server = LoopbackServer::start_as_trap();
        let accepted = server.accepted_connections_handle();
        let backend = RemoteBackend::new(server.url.clone()).unwrap();
        let control = ControlRegistry::new();
        let mut state = PersistentShellState::new();
        let tap = discard_tap();
        let mut session =
            ShellSession::new(&control, &backend, &mut state, &mut captured_out, &tap);

        let claimed = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let claimed_hook = std::sync::Arc::clone(&claimed);
        let control_hook = control.clone();

        let outcome = dispatch_line(
            &mut session,
            SourceContext::TOP_LEVEL,
            "CREATE (n:Person) RETURN n;",
            |_statement: &str| {
                claimed_hook.store(
                    control_hook.cancel_running(),
                    std::sync::atomic::Ordering::SeqCst,
                );
            },
        );

        assert!(
            claimed.load(std::sync::atomic::Ordering::SeqCst),
            "cancel_running must return true from inside record_dispatched, proving the claim \
             genuinely landed on a Pending generation rather than being inferred from timing"
        );
        assert!(
            matches!(
                outcome,
                LineOutcome::Continue(RecoverableFailure::Occurred)
            ),
            "a mutation cancelled while Pending must land in the definitely-not-applied class \
             (Occurred), never in the uncertain class (OutcomeUnknown) -- that boundary is what AC4 \
             and AC5 divide between"
        );
        // Zero accepts AND zero parsed requests: the attempt never reached `mark_dispatched()` --
        // indeed never opened a socket. Counted via the purpose-built trap (see the sibling test
        // above for why only `start_as_trap` can prove zero connections), read after its own polling
        // window has elapsed.
        server.no_request_was_received();
        assert_eq!(
            accepted.load(std::sync::atomic::Ordering::SeqCst),
            0,
            "a claim landing in the Pending phase must prevent the request from ever being dispatched"
        );
    }

    /// Phase 6 Slice 5, sub-slice 5e, Story 4b: a fully decoded, successfully rendered read still wins
    /// even if `cancel_running` claims `TerminalCancelled` after the outcome is computed but before
    /// `publish_terminal_authoritative` runs -- this story's own legislated read-race policy, exercised
    /// as a genuine race rather than inferred from the absence of a failure. Mirrors
    /// `durable_write_success_wins_late_sigint_once`'s own gate-based proof technique in
    /// `statement_worker.rs`: `set_before_authoritative_publish_hook_for_test` pauses the worker in the
    /// exact window between computing the rendered result and publishing it, letting this test cancel
    /// there deterministically before releasing the worker to finish the race.
    #[test]
    fn a_successful_read_survives_a_cancellation_claimed_just_before_authoritative_publication() {
        let response = grax_wire::WireResponse {
            handle: None,
            effective_deadline: None,
            format_version: grax_wire::WireVersion::CURRENT,
            body: grax_wire::WireResponseBody::Rows {
                columns: vec!["n".to_string()],
                rows: vec![vec![grax_wire::WireCell::Int(1)]],
                stats: grax_wire::WireStats { rows_returned: 1 },
            },
        };
        let server = LoopbackServer::start(
            "HTTP/1.1 200 OK",
            serde_json::to_vec(&response).expect("encode response"),
        );
        let backend = RemoteBackend::new(server.url.clone()).unwrap();
        let control = ControlRegistry::new();
        let (generation, cancel) = control.publish_pending();

        struct Gate {
            entered: bool,
            released: bool,
        }
        let gate = std::sync::Arc::new((
            std::sync::Mutex::new(Gate {
                entered: false,
                released: false,
            }),
            std::sync::Condvar::new(),
        ));
        let gate_for_hook = std::sync::Arc::clone(&gate);
        let _hook_guard = set_before_authoritative_publish_hook_for_test(move || {
            let (lock, cvar) = &*gate_for_hook;
            let mut state = lock.lock().unwrap();
            state.entered = true;
            cvar.notify_all();
            let _state = cvar.wait_while(state, |s| !s.released).unwrap();
        });

        let handle = backend.execute_idle_statement(
            "RETURN 1;".to_string(),
            cancel,
            &control,
            generation,
            PresentationOptions::new(crate::FormatSelection::Table),
            discard_tap(),
        );

        // Wait for the hook: the result is fully computed, the worker is paused before publication.
        let (lock, cvar) = &*gate;
        let entered = lock.lock().unwrap();
        let mut state = cvar.wait_while(entered, |s| !s.entered).unwrap();

        assert!(
            control.cancel_running(),
            "cancel_running must claim TerminalCancelled while the worker is paused pre-publication"
        );

        // Release: publish_terminal_authoritative overrides TerminalCancelled -> Terminal.
        state.released = true;
        cvar.notify_all();
        drop(state);

        match handle.join().expect("worker must not panic") {
            WorkerOutcome::Rendered(RenderedStatement { rendered, .. }) => {
                let expected_cell_text =
                    grax_cli::wire_cell_table_text(&grax_wire::WireCell::Int(1))
                        .expect("render a plain Int cell");
                assert!(
                    rendered.contains(&expected_cell_text),
                    "expected the real rendered result to win, got: {rendered:?}"
                );
            }
            WorkerOutcome::CancellationWon => {
                panic!("expected Rendered (a definitive result outranks a late cancellation)")
            }
            WorkerOutcome::Failed(diagnostic) => panic!(
                "expected Rendered, not a failure: {}",
                crate::diagnostic_message(&diagnostic.failure)
            ),
        }
        assert!(control.clear(generation));
    }

    /// Phase 6 Slice 5, sub-slice 5e, Story 5: a mutation cancelled genuinely BEFORE the dispatch
    /// marker (between `RemoteRequestOwner::attach` succeeding and
    /// `RequestAttempt::mark_dispatched` running) is `DefinitelyNotApplied`, and the fixture
    /// observes a real TCP accept but zero request bytes -- nothing was ever sent, not merely
    /// "reported as if nothing was sent." Uses the new `set_before_mark_dispatched_hook_for_test`
    /// rendezvous to land deterministically in that narrow window rather than inferring it from
    /// timing.
    #[test]
    fn a_mutation_cancelled_before_the_marker_is_definitely_not_applied_with_zero_bytes_sent() {
        let server = LoopbackServer::start_counting("HTTP/1.1 200 OK", Vec::new());
        let backend = RemoteBackend::new(server.url.clone()).unwrap();
        let control = ControlRegistry::new();
        let (generation, cancel) = control.publish_pending();

        struct Gate {
            entered: bool,
            released: bool,
        }
        let gate = std::sync::Arc::new((
            std::sync::Mutex::new(Gate {
                entered: false,
                released: false,
            }),
            std::sync::Condvar::new(),
        ));
        let gate_for_hook = std::sync::Arc::clone(&gate);
        let _hook_guard = set_before_mark_dispatched_hook_for_test(move || {
            let (lock, cvar) = &*gate_for_hook;
            let mut state = lock.lock().unwrap();
            state.entered = true;
            cvar.notify_all();
            let _state = cvar.wait_while(state, |s| !s.released).unwrap();
        });

        let handle = backend.execute_idle_statement(
            "CREATE (n:Person) RETURN n".to_string(),
            cancel,
            &control,
            generation,
            PresentationOptions::new(crate::FormatSelection::Table),
            discard_tap(),
        );

        // Wait for the hook: a live connection is attached, but dispatch has not yet been claimed.
        let (lock, cvar) = &*gate;
        let entered = lock.lock().unwrap();
        let mut state = cvar.wait_while(entered, |s| !s.entered).unwrap();

        assert!(
            control.cancel_running(),
            "cancel_running must claim the generation while genuinely paused before the marker"
        );

        state.released = true;
        cvar.notify_all();
        drop(state);

        match handle.join().expect("worker must not panic") {
            WorkerOutcome::Failed(diagnostic) => match diagnostic.failure {
                StatementFailure::RemoteMutation(RemoteMutationFailure::DefinitelyNotApplied(
                    reason,
                )) => {
                    assert!(
                        reason.contains("cancelled before dispatch"),
                        "expected the preserved reason to name the cause, got: {reason:?}"
                    );
                }
                other => panic!(
                    "expected DefinitelyNotApplied, got: {}",
                    crate::diagnostic_message(&other)
                ),
            },
            WorkerOutcome::Rendered(_) => {
                panic!("expected DefinitelyNotApplied, not a rendered success")
            }
            WorkerOutcome::CancellationWon => panic!(
                "a mutation's own DefinitelyNotApplied failure must never be silently discarded as \
                 CancellationWon"
            ),
        }
        let accepted = server.accepted_connections_handle();
        server.no_request_was_received();
        assert_eq!(
            accepted.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "a real TCP accept must still have occurred even though no bytes were ever sent"
        );
    }

    /// Splits a rendered single-row table into its exact `(header, row)` body lines, discarding the
    /// nondeterministic `Rows: N | Elapsed: ...` footer. Lets a row assert STRUCTURE -- that the
    /// column name is on the header line and the cell value on the row line, with exactly one row --
    /// rather than merely that both strings appear somewhere, which a header/cell swap would satisfy.
    /// Trims each line because `render_table` pads both to the same column width.
    fn single_row_table_body(rendered: &str) -> (String, String) {
        let (body, _footer) = rendered
            .split_once("\n\nRows: ")
            .unwrap_or_else(|| panic!("a rendered table must carry its footer, got: {rendered:?}"));
        let lines: Vec<&str> = body.lines().collect();
        assert_eq!(
            lines.len(),
            2,
            "expected exactly a header line and a single row line, got: {body:?}"
        );
        (lines[0].trim().to_string(), lines[1].trim().to_string())
    }

    /// Phase 6 Slice 5, sub-slice 5e, Story 13 (COMPLETES AC3): a consolidated cleanup sweep proving
    /// that on EVERY terminal path the request owner is dropped -- and with it the cloned `TcpStream`
    /// held in its own `slot` field, which is AC3's client-side file-descriptor half -- while the
    /// `WorkerSlot` and `ControlRegistry` both end idle and a later Ctrl-C stays callable and inert.
    /// (AC3's server-observed half is already landed in Story 8's repeated-cycle PTY proof.)
    ///
    /// **Drives the real `dispatch_line`, not `execute_idle_statement`.** The change-proof is about the
    /// state "after each join and dispatcher clear", so each row exercises production's own deliberate
    /// `take_and_join()`-then-`clear()` ordering (`main.rs`, which sequences the clear BEFORE matching
    /// on the joined result precisely so the panic branch still clears exactly once) rather than a
    /// test-local imitation of it. Driving the dispatcher also means the test never needs the
    /// generation: `is_idle()` is the unambiguous registry check, since `clear`'s own `false` cannot
    /// distinguish "empty" from "someone else's registration".
    ///
    /// **Where the owner's last reference actually dies.** After registration the strong count is 2 --
    /// the worker's own `owner` plus the registry's `Arc<dyn CancelAction>` clone. The worker's
    /// reference dies when its closure returns; the LAST one dies inside `ControlRegistry::clear`, on
    /// the shell thread. So "dropped" is caused by the dispatcher's clear, not by the join, and every
    /// assertion below is made after `dispatch_line` has returned.
    ///
    /// **Why the drop assertion is not vacuous.** A probe pointing at an already-dead owner would also
    /// report `strong_count() == 0`. Each row's own asserted `LineOutcome` rules that out -- the
    /// statement demonstrably ran through a registered owner -- and the abandonment row additionally
    /// has `cancel_running()` returning `true` from inside the worker's parked hook, which is only
    /// possible while the registry still holds that owner.
    ///
    /// **The panic row's mutex-poisoning safety is a citation, not a new decision.** Story 1's
    /// registry-mutex invariant (no user code, panicking operation, or I/O -- including a displaced
    /// action's own `Drop` -- ever runs under the registry guard, via its take-then-drop swap
    /// discipline) and Story 4a's slot-mutex invariant (`cancel()` takes the clone and drops the guard
    /// before any I/O) together mean a panic cannot occur *inside* either critical section, so neither
    /// mutex can be poisoned by one. No poisoning-recovery logic is added here.
    fn assert_every_terminal_path_clears_the_remote_owner(
        label: &str,
        statement: &str,
        server: LoopbackServer,
        install_hooks: impl FnOnce(&ControlRegistry) -> Vec<TestHookGuard>,
        assert_outcome: impl FnOnce(&str, LineOutcome),
    ) {
        let mut captured_out = TestOutput::default();
        let backend = RemoteBackend::new(server.url.clone()).unwrap();
        let control = ControlRegistry::new();
        let _hook_guards = install_hooks(&control);

        let mut state = PersistentShellState::new();
        let outcome = {
            let tap = discard_tap();
            let mut session =
                ShellSession::new(&control, &backend, &mut state, &mut captured_out, &tap);
            dispatch_line(&mut session, SourceContext::TOP_LEVEL, statement, |_| {})
        };

        assert_outcome(label, outcome);

        // The probe was published when `execute_idle_statement` created this request's owner.
        let weak = take_owner_weak_for_test()
            .unwrap_or_else(|| panic!("{label}: the worker must have created a request owner"));

        assert!(
            control.is_idle(),
            "{label}: the registry must be genuinely empty after the dispatcher's own clear"
        );
        assert!(
            state.slot.take_and_join().is_none(),
            "{label}: the worker slot must be empty -- the dispatcher already joined the worker"
        );
        assert_eq!(
            weak.strong_count(),
            0,
            "{label}: the request owner must be dropped, which is what closes its cloned socket \
             (AC3's client-side file-descriptor half)"
        );
        assert!(
            weak.upgrade().is_none(),
            "{label}: no strong reference to the request owner may survive"
        );
        assert!(
            !control.cancel_running(),
            "{label}: a later Ctrl-C must remain callable and inert -- no stranded cancellation \
             action, and no poisoned mutex, may survive this path"
        );
    }

    /// Phase 6 Slice 5, sub-slice 5e, Story 13 (COMPLETES AC3): the five-row sweep. See
    /// `assert_every_terminal_path_clears_the_remote_owner` for the shared assertions and rationale.
    #[test]
    fn every_terminal_path_clears_the_remote_owner_and_its_cloned_socket() {
        // Row 1 -- rendered success.
        assert_every_terminal_path_clears_the_remote_owner(
            "rendered success",
            "RETURN 1;",
            LoopbackServer::start(
                "HTTP/1.1 200 OK",
                serde_json::to_vec(&grax_wire::WireResponse {
                    handle: None,
                    effective_deadline: None,
                    format_version: grax_wire::WireVersion::CURRENT,
                    body: grax_wire::WireResponseBody::Rows {
                        columns: vec!["n".to_string()],
                        rows: vec![vec![grax_wire::WireCell::Int(1)]],
                        stats: grax_wire::WireStats { rows_returned: 1 },
                    },
                })
                .expect("encode a rows response"),
            ),
            |_control| Vec::new(),
            |label, outcome| {
                assert!(
                    matches!(outcome, LineOutcome::Continue(RecoverableFailure::None)),
                    "{label}: a fully rendered read must report no failure"
                );
            },
        );

        // Row 2 -- a definitive server failure on a mutation.
        assert_every_terminal_path_clears_the_remote_owner(
            "definitive server failure",
            "CREATE (n:Person) RETURN n;",
            LoopbackServer::start(
                "HTTP/1.1 503 Service Unavailable",
                serde_json::to_vec(&well_formed_failure(grax_wire::WireErrorCode::Busy))
                    .expect("encode a well-formed Busy failure"),
            ),
            |_control| Vec::new(),
            |label, outcome| {
                assert!(
                    matches!(outcome, LineOutcome::Continue(RecoverableFailure::Occurred)),
                    "{label}: a definitive server failure is a recoverable failure, not uncertainty"
                );
            },
        );

        // Row 3 -- client abandonment, genuinely mid-flight (post-dispatch). The hook parks the worker
        // after `write_request` and cancels from that same thread: `cancel_running` releases the
        // registry mutex before invoking `cancel()`, so there is no self-deadlock, and this reaches the
        // identical production abandonment path without needing a second rendezvous. Cancelling from
        // the TEST thread is impossible here -- that thread is blocked inside `dispatch_line`.
        assert_every_terminal_path_clears_the_remote_owner(
            "client abandonment mid-flight",
            "RETURN 1;",
            LoopbackServer::start_and_hang(),
            |control| {
                let control_for_hook = control.clone();
                vec![set_before_read_response_hook_for_test(move || {
                    assert!(
                        control_for_hook.cancel_running(),
                        "the registry must still hold this request's owner when abandonment lands"
                    );
                })]
            },
            |label, outcome| {
                assert!(
                    matches!(outcome, LineOutcome::Continue(RecoverableFailure::Occurred)),
                    "{label}: an abandoned read reports a recoverable failure"
                );
            },
        );

        // Row 4 -- transport failure: the server accepts, records, then closes without responding, so
        // the worker's own read fails with no cancellation involved at all.
        assert_every_terminal_path_clears_the_remote_owner(
            "transport failure",
            "RETURN 1;",
            LoopbackServer::start_and_close_immediately(),
            |_control| Vec::new(),
            |label, outcome| {
                assert!(
                    matches!(outcome, LineOutcome::Continue(RecoverableFailure::Occurred)),
                    "{label}: a failed read is a recoverable failure"
                );
            },
        );

        // Row 5 -- worker panic, at the maximal-cleanup-burden point: registration is done and the
        // clone is already `Attached`, but nothing has been dispatched or published. Expect noisy
        // stderr (the panic message plus the dispatcher's own `error: execution worker panicked: ..`)
        // -- that is the production behavior, not a failure.
        assert_every_terminal_path_clears_the_remote_owner(
            "worker panic after registration",
            "RETURN 1;",
            LoopbackServer::start_and_hang(),
            |_control| {
                vec![set_before_mark_dispatched_hook_for_test(|| {
                    panic!("Story 13: simulated worker panic after owner registration")
                })]
            },
            |label, outcome| {
                assert!(
                    matches!(outcome, LineOutcome::Leave(LeaveReason::Other, _, _)),
                    "{label}: a worker panic must end the shell, not be swallowed as recoverable"
                );
            },
        );
    }

    /// Phase 6 Slice 5, sub-slice 5e, Story 11's rendezvous harness (AC6), reused verbatim by Story
    /// 12′'s table. Forces the one ordering AC6 asks for that nothing else in this file can reach:
    /// **client abandonment enters `RemoteRequestOwner::cancel()` FIRST, and the server's own
    /// definitive response still wins the arbitration.**
    ///
    /// The two landed race tests above inject their cancellation through
    /// `set_before_authoritative_publish_hook_for_test`, which fires only after the complete receipt
    /// was recorded -- so their cancellation necessarily arrives second. This harness inverts that
    /// with two independent hooks:
    ///
    /// 1. `set_before_read_response_hook_for_test` parks the WORKER after `write_request` succeeded
    ///    (so the request is genuinely dispatched -- past `mark_dispatched()`) and before it decodes.
    /// 2. `set_before_cancel_abandonment_hook_for_test` (Story 11's own new hook) parks the CANCELLER
    ///    inside `cancel()` before either `try_win`, with the registry already `TerminalCancelled`.
    ///
    /// With the canceller provably parked, the worker is released and runs to completion: it decodes,
    /// records the complete receipt, and reconciles the registry. Only then is the canceller
    /// released, so its ordinary abandonment claims cannot replace the completed receipt.
    ///
    /// **How "the abandonment attempt ran and LOST" is proven.** Not by a shutdown counter -- the
    /// owner lives inside `execute_idle_statement` and is unreachable from here. It is proven by the
    /// outcome, and the losing shape differs by statement class, so each row rejects the right one:
    /// - **Mutations:** had cancellation interrupted the receipt before it completed,
    ///   `run_statement_with_owner` would return `post_dispatch_transport_loss` ->
    ///   `StatementFailure::OutcomeUnknown`, and the authoritative publish would surface
    ///   `WorkerOutcome::Failed(OutcomeUnknown)`.
    /// - **Reads:** the same loss yields `post_dispatch_transport_loss` -> `StatementFailure::Remote`,
    ///   which then reconciles through the NON-authoritative `publish_terminal`, loses to the
    ///   canceller's `TerminalCancelled`, and surfaces as `WorkerOutcome::CancellationWon`.
    ///
    /// So a mutation row asserting its exact shape while rejecting `OutcomeUnknown`, and the read row
    /// asserting its shape while rejecting `CancellationWon`, are each the proof that the later
    /// abandonment lost on that path.
    ///
    /// **What is NOT claimed:** that the losing abandonment performed no shutdown. `cancel()` takes
    /// the attached clone and calls `shutdown(Both)` unconditionally, regardless of either `try_win`
    /// result. What these rows prove is that the late shutdown is HARMLESS -- the response bytes were
    /// already read and decoded before it ran -- not that it was skipped.
    ///
    /// Deadlock-freedom: `cancel_running` releases the registry mutex before invoking `cancel()`, and
    /// the new hook fires before `cancel()` takes its slot mutex, so the parked canceller holds
    /// nothing the worker needs (registry mutex included -- the worker's own
    /// `publish_terminal_authoritative` requires it).
    fn assert_definitive_response_survives_a_cancellation_that_entered_first(
        label: &str,
        statement: &str,
        status_line: &'static str,
        encoded_body: Vec<u8>,
        assert_outcome: impl FnOnce(&str, WorkerOutcome),
    ) {
        struct Gate {
            entered: bool,
            released: bool,
        }
        fn new_gate() -> std::sync::Arc<(std::sync::Mutex<Gate>, std::sync::Condvar)> {
            std::sync::Arc::new((
                std::sync::Mutex::new(Gate {
                    entered: false,
                    released: false,
                }),
                std::sync::Condvar::new(),
            ))
        }
        fn park(gate: &std::sync::Arc<(std::sync::Mutex<Gate>, std::sync::Condvar)>) {
            let (lock, cvar) = &**gate;
            let mut state = lock.lock().unwrap();
            state.entered = true;
            cvar.notify_all();
            let _state = cvar.wait_while(state, |s| !s.released).unwrap();
        }
        // Waits UNTIL `entered` becomes true, so the predicate is `!s.entered`: `wait_while` blocks
        // while its predicate holds. (Writing `|s| s.entered` here inverts the wait -- it returns
        // immediately before the other thread has parked, and then blocks forever once it has.)
        fn await_entered(gate: &std::sync::Arc<(std::sync::Mutex<Gate>, std::sync::Condvar)>) {
            let (lock, cvar) = &**gate;
            let entered = lock.lock().unwrap();
            let _state = cvar.wait_while(entered, |s| !s.entered).unwrap();
        }
        fn release(gate: &std::sync::Arc<(std::sync::Mutex<Gate>, std::sync::Condvar)>) {
            let (lock, cvar) = &**gate;
            let mut state = lock.lock().unwrap();
            state.released = true;
            cvar.notify_all();
        }

        // `start_counting`, not `start`: `start` accepts exactly one connection and then returns, so
        // an `accepted == 1` assertion against it could never fail and would prove nothing about
        // retries. `start_counting` behaves identically but then keeps draining accepts for its own
        // bounded window, so the count below is a genuine "no retry" proof. The handle must be cloned
        // BEFORE `recorded_request()` (which consumes `server` and joins the handler) and read AFTER,
        // so the drain window has actually elapsed.
        let server = LoopbackServer::start_counting(status_line, encoded_body);
        let accepted = server.accepted_connections_handle();
        let backend = RemoteBackend::new(server.url.clone()).unwrap();
        let control = ControlRegistry::new();
        let (generation, cancel) = control.publish_pending();

        let worker_gate = new_gate();
        let cancel_gate = new_gate();
        let worker_gate_for_hook = std::sync::Arc::clone(&worker_gate);
        let cancel_gate_for_hook = std::sync::Arc::clone(&cancel_gate);

        let _worker_hook = set_before_read_response_hook_for_test(move || {
            park(&worker_gate_for_hook);
        });
        let _cancel_hook = set_before_cancel_abandonment_hook_for_test(move || {
            park(&cancel_gate_for_hook);
        });

        let handle = backend.execute_idle_statement(
            statement.to_string(),
            cancel,
            &control,
            generation,
            PresentationOptions::new(crate::FormatSelection::Table),
            discard_tap(),
        );

        // The worker is now dispatched (past `mark_dispatched()`) and parked before decoding.
        await_entered(&worker_gate);

        // Cancel from another thread: `cancel_running()` invokes `cancel()` synchronously, which will
        // park at Story 11's hook, so the calling thread blocks -- it cannot be this one.
        let canceller_control = control.clone();
        let canceller = std::thread::spawn(move || canceller_control.cancel_running());

        // Abandonment has genuinely ENTERED `cancel()` -- registry already `TerminalCancelled` -- and
        // has not yet attempted either `try_win`.
        await_entered(&cancel_gate);

        // Let the worker decode and win the attempt unopposed, then fully finish.
        release(&worker_gate);
        let outcome = handle.join().expect("worker must not panic");

        // Only now let the abandonment proceed; both its `try_win` calls must lose.
        release(&cancel_gate);
        assert!(
            canceller.join().expect("canceller thread must not panic"),
            "{label}: cancel_running must have claimed the generation -- otherwise this row never \
             raced anything"
        );

        assert_outcome(label, outcome);

        // Non-vacuous proof that authoritative publication really did reconcile the registry: from
        // `Terminal`, `publish_terminal_authoritative` returns false (it permits only
        // `Running | TerminalCancelled -> Terminal`). So a SECOND call failing here proves the phase
        // is now `Terminal` -- not still the `TerminalCancelled` the canceller claimed, and not
        // `Running`. `clear()` alone could not show this: it is phase-blind.
        assert!(
            !control.publish_terminal_authoritative(generation),
            "{label}: the generation must already be Terminal, proving the worker's authoritative \
             publication reconciled the canceller's TerminalCancelled claim"
        );
        assert!(
            control.clear(generation),
            "{label}: the reconciled generation must still be clearable by the shell"
        );

        let recorded = server.recorded_request();
        assert_eq!(
            recorded.method, "POST",
            "{label}: the statement must have been dispatched exactly once, as a POST"
        );
        assert_eq!(
            accepted.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "{label}: exactly one connection -- a definitive response that won must never be retried"
        );
    }

    /// Phase 6 Slice 5, sub-slice 5e, Story 11 (advances AC6, its strongest server-cancellation
    /// race): a well-formed server `Cancelled` response stays the typed
    /// `RemoteMutation(DefinitiveServer(..))` even though client abandonment entered `cancel()` FIRST.
    /// Under the server's own pre-commit contract a `Cancelled` response is definitive not-applied, so
    /// relabeling it `OutcomeUnknown` because the user also pressed Ctrl-C would replace a known truth
    /// with manufactured uncertainty. See
    /// `assert_definitive_response_survives_a_cancellation_that_entered_first` for the harness.
    #[test]
    fn a_server_cancelled_response_survives_a_cancellation_that_entered_first() {
        assert_definitive_response_survives_a_cancellation_that_entered_first(
            "server Cancelled",
            "CREATE (n:Person) RETURN n",
            "HTTP/1.1 503 Service Unavailable",
            serde_json::to_vec(&well_formed_failure(grax_wire::WireErrorCode::Cancelled))
                .expect("encode a well-formed Cancelled failure"),
            |label, outcome| match outcome {
                WorkerOutcome::Failed(diagnostic) => match diagnostic.failure {
                    StatementFailure::RemoteMutation(RemoteMutationFailure::DefinitiveServer(
                        failure,
                        _,
                    )) => {
                        assert_eq!(
                            failure.code,
                            grax_wire::WireErrorCode::Cancelled,
                            "{label}: the server's own definitive code must survive verbatim"
                        );
                    }
                    other => panic!(
                        "{label}: expected DefinitiveServer(Cancelled), got: {}",
                        crate::diagnostic_message(&other)
                    ),
                },
                WorkerOutcome::Rendered(_) => {
                    panic!("{label}: a server failure must not render as success")
                }
                WorkerOutcome::CancellationWon => panic!(
                    "{label}: a definitive server response must never be replaced by a generic \
                     CancellationWon, even when abandonment entered first"
                ),
            },
        );
    }

    /// Phase 6 Slice 5, sub-slice 5e, Story 12′ (COMPLETES AC6): every other definitive response
    /// winner survives the same cancel-first ordering Story 11 established, through one shared
    /// harness with a per-row assertion closure -- five rows, one code path.
    ///
    /// The `Rows` and `Committed` rows are NOT duplicates of the two landed race tests above. Those
    /// prove the *response-first* ordering (cancellation injected only after the complete receipt
    /// was recorded); these prove the *cancel-first* ordering, which no test reached before Story
    /// 11's hook existed. Same shapes, genuinely different race -- and including them is what makes
    /// this a uniform five-row matrix rather than three rows plus two differently-shaped one-offs.
    /// The landed tests are left untouched as their own stories' proofs.
    ///
    /// A per-row assertion closure (rather than one hard-coded expectation) is the deliberate
    /// resolution of the division's own pre-authorized contingency: `DdlPresentation`'s
    /// job/index/generation/state surface is genuinely unlike a rows table, so a single shared
    /// expectation would have forced the DDL row out into its own story. A closure keeps one harness.
    #[test]
    fn every_definitive_response_winner_survives_a_cancellation_that_entered_first() {
        // Distinctive string sentinels, NOT `Int(1)`: every one-row table already renders the footer
        // `Rows: 1`, so asserting on "1" would pass even if the renderer dropped or corrupted the cell
        // entirely. Asserting a unique column name AND a unique cell value proves the decoded payload
        // itself survived, structure included.
        const READ_COLUMN: &str = "p3_read_col";
        const READ_CELL: &str = "p3_read_cell_sentinel";
        const WRITE_COLUMN: &str = "p3_write_col";
        const WRITE_CELL: &str = "p3_write_cell_sentinel";

        let rows_body = serde_json::to_vec(&grax_wire::WireResponse {
            handle: None,
            effective_deadline: None,
            format_version: grax_wire::WireVersion::CURRENT,
            body: grax_wire::WireResponseBody::Rows {
                columns: vec![READ_COLUMN.to_string()],
                rows: vec![vec![grax_wire::WireCell::Str(READ_CELL.to_string())]],
                stats: grax_wire::WireStats { rows_returned: 1 },
            },
        })
        .expect("encode a rows response");
        let write_body = serde_json::to_vec(&grax_wire::WireResponse {
            handle: None,
            effective_deadline: None,
            format_version: grax_wire::WireVersion::CURRENT,
            body: grax_wire::WireResponseBody::Write {
                columns: vec![WRITE_COLUMN.to_string()],
                rows: vec![vec![grax_wire::WireCell::Str(WRITE_CELL.to_string())]],
                stats: grax_wire::WireStats { rows_returned: 1 },
            },
        })
        .expect("encode a write response");
        let ddl_body = serde_json::to_vec(&grax_wire::WireResponse {
            handle: None,
            effective_deadline: None,
            format_version: grax_wire::WireVersion::CURRENT,
            body: grax_wire::WireResponseBody::Ddl {
                job_id: 11,
                index_id: 4,
                generation: 1,
                state: grax_wire::WireIndexJobState::Online,
            },
        })
        .expect("encode a ddl response");
        let committed_body = serde_json::to_vec(&grax_wire::WireResponse {
            handle: None,
            effective_deadline: None,
            format_version: grax_wire::WireVersion::CURRENT,
            body: grax_wire::WireResponseBody::Committed,
        })
        .expect("encode a committed response");

        // Row 1 -- an ordinary (non-`Cancelled`) definitive server failure. Deliberately a different
        // code from Story 11's row, so this proves the taxonomy, not one special-cased value.
        assert_definitive_response_survives_a_cancellation_that_entered_first(
            "ordinary server failure (Busy)",
            "CREATE (n:Person) RETURN n",
            "HTTP/1.1 503 Service Unavailable",
            serde_json::to_vec(&well_formed_failure(grax_wire::WireErrorCode::Busy))
                .expect("encode a well-formed Busy failure"),
            |label, outcome| match outcome {
                WorkerOutcome::Failed(diagnostic) => match diagnostic.failure {
                    StatementFailure::RemoteMutation(RemoteMutationFailure::DefinitiveServer(
                        failure,
                        _,
                    )) => assert_eq!(
                        failure.code,
                        grax_wire::WireErrorCode::Busy,
                        "{label}: the server's own code must survive verbatim"
                    ),
                    other => panic!(
                        "{label}: expected DefinitiveServer(Busy), got: {}",
                        crate::diagnostic_message(&other)
                    ),
                },
                WorkerOutcome::Rendered(_) => panic!("{label}: must not render as success"),
                WorkerOutcome::CancellationWon => {
                    panic!("{label}: must never be replaced by CancellationWon")
                }
            },
        );

        // Row 2 -- a valid `Rows` READ response (read statement: the success arms are mode-gated).
        assert_definitive_response_survives_a_cancellation_that_entered_first(
            "rows read",
            "RETURN 1",
            "HTTP/1.1 200 OK",
            rows_body,
            |label, outcome| {
                match outcome {
                WorkerOutcome::Rendered(RenderedStatement { rendered, .. }) => {
                    let (header, row) = single_row_table_body(&rendered);
                    assert_eq!(
                        header, READ_COLUMN,
                        "{label}: the decoded column name must render as the header"
                    );
                    // Compare against the canonical per-cell renderer rather than the raw sentinel:
                    // a `Str` cell renders quoted, and asserting the production spelling is stronger
                    // than hardcoding quotes here.
                    let expected_cell = grax_cli::wire_cell_table_text(&grax_wire::WireCell::Str(
                        READ_CELL.to_string(),
                    ))
                    .expect("render a Str cell");
                    assert_eq!(
                        row, expected_cell,
                        "{label}: the decoded cell must render as the row -- a header/cell swap or a \
                         dropped cell must fail here"
                    );
                }
                WorkerOutcome::Failed(diagnostic) => panic!(
                    "{label}: a fully decoded read must not fail: {}",
                    crate::diagnostic_message(&diagnostic.failure)
                ),
                WorkerOutcome::CancellationWon => panic!(
                    "{label}: a fully decoded read that won the attempt must still render -- this is \
                     Story 4b's own legislated read-race policy"
                ),
            }
            },
        );

        // Row 3 -- a detailed `Write` outcome (rows on the write lane).
        assert_definitive_response_survives_a_cancellation_that_entered_first(
            "detailed write",
            "CREATE (n:Person) RETURN n",
            "HTTP/1.1 200 OK",
            write_body,
            |label, outcome| match outcome {
                WorkerOutcome::Rendered(RenderedStatement { rendered, .. }) => {
                    let (header, row) = single_row_table_body(&rendered);
                    assert_eq!(
                        header, WRITE_COLUMN,
                        "{label}: the decoded column name must render as the header"
                    );
                    let expected_cell = grax_cli::wire_cell_table_text(&grax_wire::WireCell::Str(
                        WRITE_CELL.to_string(),
                    ))
                    .expect("render a Str cell");
                    assert_eq!(
                        row, expected_cell,
                        "{label}: the decoded write cell must render as the row -- a header/cell swap \
                         or a dropped cell must fail here"
                    );
                }
                WorkerOutcome::Failed(diagnostic) => panic!(
                    "{label}: a fully decoded write must not fail: {}",
                    crate::diagnostic_message(&diagnostic.failure)
                ),
                WorkerOutcome::CancellationWon => {
                    panic!("{label}: a durable write's own detail must never be suppressed")
                }
            },
        );

        // Row 4 -- a detailed `Ddl` outcome. Its assertion surface (job/index/generation/state) is why
        // the harness takes a closure rather than one shared expectation.
        assert_definitive_response_survives_a_cancellation_that_entered_first(
            "detailed ddl",
            "CREATE INDEX ON :Person(name)",
            "HTTP/1.1 200 OK",
            ddl_body,
            |label, outcome| match outcome {
                WorkerOutcome::Rendered(RenderedStatement { rendered, .. }) => {
                    // Every field of `DdlPresentation` must survive, not just the row's existence --
                    // this is the "detailed DDL success" half of AC6. `state` renders through
                    // `WireIndexJobState`'s own uppercase wire spelling (`ONLINE`), not the Rust
                    // variant name.
                    for expected in ["Job 11", "index_id=4", "generation=1", "state=ONLINE"] {
                        assert!(
                            rendered.contains(expected),
                            "{label}: the DDL detail {expected:?} must still be rendered, got: \
                             {rendered:?}"
                        );
                    }
                }
                WorkerOutcome::Failed(diagnostic) => panic!(
                    "{label}: a fully decoded DDL must not fail: {}",
                    crate::diagnostic_message(&diagnostic.failure)
                ),
                WorkerOutcome::CancellationWon => {
                    panic!("{label}: a registered DDL's own detail must never be suppressed")
                }
            },
        );

        // Row 5 -- `Committed`: the durable-success answer with no payload to inspect, so the proof is
        // that it renders at all rather than collapsing into cancellation or uncertainty.
        assert_definitive_response_survives_a_cancellation_that_entered_first(
            "committed",
            "CREATE (n:Person) RETURN n",
            "HTTP/1.1 200 OK",
            committed_body,
            |label, outcome| {
                match outcome {
                WorkerOutcome::Rendered(RenderedStatement { rendered, .. }) => assert_eq!(
                    rendered.trim(),
                    grax_cli::render_committed_table(),
                    "{label}: must render exactly the canonical Committed acknowledgement, proving it \
                     was not relabeled into some other rendered shape"
                ),
                WorkerOutcome::Failed(diagnostic) => panic!(
                    "{label}: a decoded Committed must not fail: {}",
                    crate::diagnostic_message(&diagnostic.failure)
                ),
                WorkerOutcome::CancellationWon => panic!(
                    "{label}: a durable commit must never be reported as a mere cancellation"
                ),
            }
            },
        );
    }

    /// Phase 6 Slice 5, sub-slice 5e, Story 5 (division change-proof, second of the minimum safety
    /// table -- replaces the pre-Story-5 `a_remote_write_still_reports_its_true_computed_outcome_
    /// even_if_cancelled_mid_flight`, whose premise -- "the pre-5e path is not cancellable" -- is now
    /// false): a mutation cancelled genuinely AFTER the dispatch marker, before any response byte is
    /// read, is `OutcomeUnknown`, with exactly one request dispatched and no retry.
    #[test]
    fn a_mutation_cancelled_after_the_marker_is_outcome_unknown_with_exactly_one_dispatch() {
        // The fixture must not send a complete response: even a malformed empty `200` is a complete
        // protocol receipt if it reaches the socket before cancellation, and complete receipt
        // intentionally outranks abandonment. Closing without a response makes the post-release
        // read deterministically incomplete while retaining `start_counting`'s no-retry proof.
        let server = LoopbackServer::start_counting_and_close_immediately();
        let backend = RemoteBackend::new(server.url.clone()).unwrap();
        let control = ControlRegistry::new();
        let (generation, cancel) = control.publish_pending();

        struct Gate {
            entered: bool,
            released: bool,
        }
        let gate = std::sync::Arc::new((
            std::sync::Mutex::new(Gate {
                entered: false,
                released: false,
            }),
            std::sync::Condvar::new(),
        ));
        let gate_for_hook = std::sync::Arc::clone(&gate);
        let _hook_guard = set_before_read_response_hook_for_test(move || {
            let (lock, cvar) = &*gate_for_hook;
            let mut state = lock.lock().unwrap();
            state.entered = true;
            cvar.notify_all();
            let _state = cvar.wait_while(state, |s| !s.released).unwrap();
        });

        let handle = backend.execute_idle_statement(
            "CREATE (n:Person) RETURN n".to_string(),
            cancel,
            &control,
            generation,
            PresentationOptions::new(crate::FormatSelection::Table),
            discard_tap(),
        );

        // Wait for the hook: the mutation has genuinely been sent (`write_request` completed), and the
        // worker is paused before consuming any response byte -- i.e. genuinely mid-flight.
        let (lock, cvar) = &*gate;
        let entered = lock.lock().unwrap();
        let mut state = cvar.wait_while(entered, |s| !s.entered).unwrap();

        assert!(
            control.cancel_running(),
            "cancel_running must claim the generation while the mutation is genuinely mid-flight"
        );

        state.released = true;
        cvar.notify_all();
        drop(state);

        match handle.join().expect("worker must not panic") {
            WorkerOutcome::Failed(diagnostic) => {
                assert!(
                    matches!(diagnostic.failure, StatementFailure::OutcomeUnknown),
                    "expected OutcomeUnknown, got: {}",
                    crate::diagnostic_message(&diagnostic.failure)
                );
            }
            WorkerOutcome::Rendered(_) => panic!("expected OutcomeUnknown, not a rendered success"),
            WorkerOutcome::CancellationWon => panic!(
                "a mutation's own OutcomeUnknown failure must never be silently discarded as \
                 CancellationWon"
            ),
        }
        let accepted = server.accepted_connections_handle();
        let request = server.recorded_request();
        assert_eq!(
            request.method, "POST",
            "the mutation must have been dispatched exactly once, with no retry"
        );
        assert_eq!(
            accepted.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "exactly one connection must have been accepted -- `recorded_request` alone cannot rule \
             out a second, unread accepted connection from a hidden retry"
        );
    }

    /// Phase 6 Slice 5, sub-slice 5e, Story 5 (division change-proof, third of the minimum safety
    /// table): a mutation whose complete response records the `RequestAttempt` receipt state FIRST
    /// still renders its true computed outcome even if a `Ctrl-C` claim lands immediately afterward,
    /// mirroring Story 4b's own analogous read proof
    /// (`a_successful_read_survives_a_cancellation_claimed_just_before_authoritative_publication`)
    /// with a mutation-shaped `Committed` response through the identical
    /// `set_before_authoritative_publish_hook_for_test` rendezvous, which fires only after
    /// `run_statement_with_owner` has already returned -- i.e. after it recorded the complete
    /// receipt state.
    #[test]
    fn a_response_first_mutation_completion_survives_a_cancellation_claimed_just_before_authoritative_publication(
    ) {
        let server = LoopbackServer::start(
            "HTTP/1.1 200 OK",
            serde_json::to_vec(&grax_wire::WireResponse {
                handle: None,
                effective_deadline: None,
                format_version: grax_wire::WireVersion::CURRENT,
                body: grax_wire::WireResponseBody::Committed,
            })
            .expect("encode a committed response"),
        );
        let backend = RemoteBackend::new(server.url.clone()).unwrap();
        let control = ControlRegistry::new();
        let (generation, cancel) = control.publish_pending();

        struct Gate {
            entered: bool,
            released: bool,
        }
        let gate = std::sync::Arc::new((
            std::sync::Mutex::new(Gate {
                entered: false,
                released: false,
            }),
            std::sync::Condvar::new(),
        ));
        let gate_for_hook = std::sync::Arc::clone(&gate);
        let _hook_guard = set_before_authoritative_publish_hook_for_test(move || {
            let (lock, cvar) = &*gate_for_hook;
            let mut state = lock.lock().unwrap();
            state.entered = true;
            cvar.notify_all();
            let _state = cvar.wait_while(state, |s| !s.released).unwrap();
        });

        let handle = backend.execute_idle_statement(
            "CREATE (n:Person) RETURN n".to_string(),
            cancel,
            &control,
            generation,
            PresentationOptions::new(crate::FormatSelection::Table),
            discard_tap(),
        );

        // Wait for the hook: the response is fully decoded and its complete receipt was recorded;
        // the worker is paused before the registry's own authoritative publish.
        let (lock, cvar) = &*gate;
        let entered = lock.lock().unwrap();
        let mut state = cvar.wait_while(entered, |s| !s.entered).unwrap();

        assert!(
            control.cancel_running(),
            "cancel_running must claim TerminalCancelled while the worker is paused pre-publication"
        );

        state.released = true;
        cvar.notify_all();
        drop(state);

        match handle.join().expect("worker must not panic") {
            WorkerOutcome::Rendered(_) => {}
            WorkerOutcome::CancellationWon => panic!(
                "expected Rendered (a definitive result outranks a late cancellation), got \
                 CancellationWon"
            ),
            WorkerOutcome::Failed(diagnostic) => panic!(
                "expected Rendered, not a failure: {}",
                crate::diagnostic_message(&diagnostic.failure)
            ),
        }
        let request = server.recorded_request();
        assert_eq!(
            request.method, "POST",
            "the mutation must have been dispatched exactly once"
        );
    }

    /// Phase 6 Slice 5, sub-slice 5e, Story 5: a focused `RequestAttempt`-level unit test (no HTTP or
    /// registry involved) proving the two ordinary abandonment claims remain mutually exclusive when
    /// both are attempted unconditionally in sequence -- exactly what `RemoteRequestOwner::cancel`
    /// does -- regardless of their ordering relative to `mark_dispatched`/`try_win(WorkerCompletion)`.
    /// A complete receipt can later reconcile only the post-dispatch abandonment state.
    #[test]
    fn cancel_action_attempting_both_abandonment_winners_unconditionally_stays_mutually_exclusive()
    {
        // Ordering A: cancel() runs before dispatch. AbandonedBeforeDispatch wins;
        // AbandonedAfterDispatch is a no-op (state is already terminal, not Dispatched); a later
        // mark_dispatched()/try_win(WorkerCompletion) both then correctly lose.
        {
            let attempt = RequestAttempt::new();
            assert!(attempt.try_win(TerminalWinner::AbandonedBeforeDispatch));
            assert!(!attempt.try_win(TerminalWinner::AbandonedAfterDispatch));
            assert_eq!(
                attempt.current_state_for_test(),
                TERMINAL_ABANDONED_BEFORE_DISPATCH
            );
            assert!(!attempt.mark_dispatched());
            assert!(!attempt.try_win(TerminalWinner::WorkerCompletion));
        }

        // Ordering B: dispatch happens first, then cancel() runs. AbandonedBeforeDispatch is a no-op
        // (state is no longer LocalOnly); AbandonedAfterDispatch wins the ordinary claim; a later
        // try_win(WorkerCompletion) correctly loses. record_complete_receipt is deliberately not
        // invoked in this ordinary-claim unit test.
        {
            let attempt = RequestAttempt::new();
            assert!(attempt.mark_dispatched());
            assert!(!attempt.try_win(TerminalWinner::AbandonedBeforeDispatch));
            assert!(attempt.try_win(TerminalWinner::AbandonedAfterDispatch));
            assert_eq!(
                attempt.current_state_for_test(),
                TERMINAL_ABANDONED_AFTER_DISPATCH
            );
            assert!(!attempt.try_win(TerminalWinner::WorkerCompletion));
        }

        // Ordering C: the worker completes first, then cancel() runs (the "response-first" case).
        // Both of cancel()'s own attempts are harmless no-ops against an already-absorbed terminal
        // state.
        {
            let attempt = RequestAttempt::new();
            assert!(attempt.mark_dispatched());
            assert!(attempt.try_win(TerminalWinner::WorkerCompletion));
            assert!(!attempt.try_win(TerminalWinner::AbandonedBeforeDispatch));
            assert!(!attempt.try_win(TerminalWinner::AbandonedAfterDispatch));
            assert_eq!(attempt.current_state_for_test(), TERMINAL_WORKER_COMPLETION);
        }
    }

    /// A real local `TcpStream` pair (no `LoopbackServer`/HTTP framing) for the `RemoteRequestOwner`
    /// tests below, matching this story's "proven in isolation" scope.
    fn real_local_stream_pair() -> (std::net::TcpStream, std::net::TcpStream) {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind loopback listener");
        let addr = listener.local_addr().expect("read loopback local addr");
        let client = std::net::TcpStream::connect(addr).expect("connect loopback client");
        let (server, _) = listener.accept().expect("accept loopback connection");
        (server, client)
    }

    /// Change-proof, "cancel-wins": once a clone is attached, `cancel()` shuts it down -- proven by a
    /// direct shutdown-call counter, not merely inferred from I/O behavior -- and a concurrently
    /// blocked read on the original client-side handle returns; the server-side peer observes a clean
    /// EOF too, while an EXTRA client-side clone is kept alive throughout so the peer's closure can
    /// only be explained by a real `shutdown()` syscall, never by every client handle eventually being
    /// dropped.
    #[test]
    fn cancel_after_attach_shuts_down_the_clone_and_the_peer_observes_closure() {
        let (mut server_side, client_side) = real_local_stream_pair();
        let held_alive_clone = client_side.try_clone().expect("try_clone to hold alive");
        let attached_clone = client_side.try_clone().expect("try_clone to attach");
        let owner = RemoteRequestOwner::new(RequestAttempt::new());
        owner
            .attach(attached_clone)
            .expect("attach must succeed from Empty");

        let mut reader_clone = client_side
            .try_clone()
            .expect("try_clone for the reader thread");
        let (about_to_block_tx, about_to_block_rx) = std::sync::mpsc::channel::<()>();
        let blocked_read = std::thread::spawn(move || {
            use std::io::Read as _;
            let _ = about_to_block_tx.send(());
            let mut probe = [0u8; 1];
            reader_clone.read(&mut probe)
        });
        about_to_block_rx
            .recv()
            .expect("must observe the about-to-block signal before cancelling");

        owner.cancel();

        let read_result = blocked_read
            .join()
            .expect("blocked-read thread must not panic");
        assert!(
            matches!(read_result, Ok(0) | Err(_)),
            "the blocked read must observe closure once cancel() shuts down the attached clone, got \
             {read_result:?}"
        );
        assert_eq!(
            owner.shutdown_call_count_for_test(),
            1,
            "cancel() must issue exactly one shutdown() call"
        );

        use std::io::Read as _;
        let mut probe = [0u8; 1];
        // A real `shutdown(Write)`/`shutdown(Both)` sends a FIN, which this peer observes as a clean
        // `Ok(0)` EOF, not merely "some error or EOF" (a looser check would also accept an unrelated
        // failure as if it were the proof). Retries on `Interrupted` alone for portability; any other
        // error is a genuine failure.
        let server_read = loop {
            match server_side.read(&mut probe) {
                Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
                other => break other,
            }
        };
        assert!(
            matches!(server_read, Ok(0)),
            "the server-side peer must observe a clean EOF while an extra client-side clone is still \
             alive, got {server_read:?}"
        );
        drop(held_alive_clone);
    }

    /// Change-proof, "worker-wins"/nothing attached: `cancel()` with an `Empty` slot is inert -- the
    /// shutdown-call counter stays zero, proving no `shutdown()` was attempted.
    #[test]
    fn cancel_with_nothing_attached_is_inert() {
        let owner = RemoteRequestOwner::new(RequestAttempt::new());
        owner.cancel();
        assert!(owner.is_cancelled_for_test());
        assert_eq!(
            owner.shutdown_call_count_for_test(),
            0,
            "no shutdown() may be attempted when nothing was ever attached"
        );
    }

    /// Change-proof: an `attach` call after `cancel()` has already run is refused -- proven by `Err`
    /// alone. `attach`'s own source directly returns `Err(clone)` on this path with no intervening
    /// clone/drop, so no separate runtime "clone identity" check is attempted here.
    #[test]
    fn attach_after_cancel_is_refused() {
        let (_server_side, client_side) = real_local_stream_pair();
        let clone = client_side.try_clone().expect("try_clone the client side");
        let owner = RemoteRequestOwner::new(RequestAttempt::new());
        owner.cancel();

        assert!(
            owner.attach(clone).is_err(),
            "attach must be refused after cancel()"
        );
    }

    /// Change-proof, "the slot never yields the same clone twice": a second `cancel()` call is a
    /// no-op -- the shutdown-call counter stays at exactly one, proving no second `shutdown()` attempt
    /// occurred.
    #[test]
    fn a_second_cancel_call_is_a_no_op_and_does_not_reshutdown() {
        let (_server_side, client_side) = real_local_stream_pair();
        let clone = client_side.try_clone().expect("try_clone the client side");
        let owner = RemoteRequestOwner::new(RequestAttempt::new());
        owner.attach(clone).expect("attach must succeed from Empty");

        owner.cancel();
        assert_eq!(owner.shutdown_call_count_for_test(), 1);
        owner.cancel();
        assert_eq!(
            owner.shutdown_call_count_for_test(),
            1,
            "a second cancel() call must not attempt a second shutdown()"
        );
    }

    /// Leak-safety beyond the division's literal wording: a second `attach` call after an
    /// already-successful one is refused, rather than silently overwriting the first (which would leak
    /// the first clone's own shutdown responsibility).
    #[test]
    fn a_second_attach_after_a_successful_one_is_refused() {
        let (_server_side, client_side) = real_local_stream_pair();
        let first = client_side.try_clone().expect("try_clone #1");
        let second = client_side.try_clone().expect("try_clone #2");
        let owner = RemoteRequestOwner::new(RequestAttempt::new());
        owner
            .attach(first)
            .expect("the first attach must succeed from Empty");

        assert!(
            owner.attach(second).is_err(),
            "a second attach must be refused once Attached"
        );
    }

    /// Change-proof: a genuinely concurrent `attach()` call from a second thread does not deadlock
    /// against `cancel()`, proven as a DEADLOCK hazard (mirroring Story 1's own reentrant-drop
    /// technique) rather than a timing bound. `cancel()` waits on `reached` immediately after releasing
    /// the slot guard; this thread waits on `reached` first (a `Barrier` only releases once both
    /// parties arrive, so this call returning is itself the proof `cancel()` got there), only then
    /// performs its own `attach()` call (needing the identical mutex), and only then waits on
    /// `release`. `cancel()`'s own `release.wait()` is the LAST statement before its real `shutdown()`
    /// call (no intervening check of any kind -- see `cancel()`'s own comment), so this thread's
    /// `attach()` call observes the mutex in the exact state the real syscall will see it in. If
    /// `cancel()` held its guard across `reached.wait()`, this thread's `attach()` call would block
    /// forever, and `cancel()` could never reach `release.wait()` either -- an unconditional deadlock,
    /// needing no wall-clock bound to detect.
    #[test]
    fn a_concurrent_attach_does_not_deadlock_with_cancel_paused_between_guard_release_and_shutdown()
    {
        let (_server_side, client_side) = real_local_stream_pair();
        let first_clone = client_side.try_clone().expect("try_clone #1");
        let reached = std::sync::Arc::new(std::sync::Barrier::new(2));
        let release = std::sync::Arc::new(std::sync::Barrier::new(2));
        let owner = std::sync::Arc::new(RemoteRequestOwner::new_with_test_pause_handshake(
            RequestAttempt::new(),
            std::sync::Arc::clone(&reached),
            std::sync::Arc::clone(&release),
        ));
        owner
            .attach(first_clone)
            .expect("attach must succeed from Empty");

        let owner_for_cancel = std::sync::Arc::clone(&owner);
        let cancel_handle = std::thread::spawn(move || {
            owner_for_cancel.cancel();
        });

        reached.wait();
        let second_clone = client_side.try_clone().expect("try_clone #2");
        let refused = owner.attach(second_clone);
        release.wait();

        assert!(
            refused.is_err(),
            "the slot is already Cancelled by the time this runs (proven by the reached-barrier \
             rendezvous), so a concurrent attach must be refused"
        );

        cancel_handle.join().expect("cancel thread must not panic");
        assert_eq!(owner.shutdown_call_count_for_test(), 1);
    }

    /// Phase 6 Slice 5, sub-slice 5e, Story 3 (round-2 review finding): every `current_state_for_test()`
    /// comparison throughout this module's own tests compares the stored value against a NAMED
    /// constant -- which proves nothing about aliasing if two of those constants were ever equal (an
    /// editing mistake that made, say, `TERMINAL_ABANDONED_AFTER_DISPATCH` equal
    /// `TERMINAL_WORKER_COMPLETION` would make every one of those comparisons pass regardless of which
    /// winner actually won). This test closes that gap directly and exhaustively: all six raw state
    /// values this module defines are pairwise distinct, pinned to the exact literal array the module
    /// itself is documented to use.
    #[test]
    fn the_six_state_constants_are_pairwise_distinct() {
        assert_eq!(
            [
                LOCAL_ONLY,
                DISPATCHED,
                TERMINAL_WORKER_COMPLETION,
                TERMINAL_ABANDONED_BEFORE_DISPATCH,
                TERMINAL_ABANDONED_AFTER_DISPATCH,
                TERMINAL_COMPLETE_RECEIPT,
            ],
            [0, 1, 2, 3, 4, 5],
            "the six RequestAttempt state constants must be pairwise distinct, pinned to these exact \
             literal values -- every other test's own current_state_for_test() comparison against a \
             named constant depends on this holding"
        );
    }

    /// Phase 6 Slice 5, sub-slice 5c, Story 4 (AC8, round-1 review finding): a terminal claim
    /// attempted BEFORE `mark_dispatched` has ever run must fail, not silently succeed from
    /// `LocalOnly` -- `WorkerCompletion`'s own compare-and-set only ever transitions from
    /// `Dispatched`.
    #[test]
    fn a_terminal_publication_attempt_before_dispatch_fails() {
        let attempt = RequestAttempt::new();
        assert!(
            !attempt.try_win(TerminalWinner::WorkerCompletion),
            "a WorkerCompletion claim before mark_dispatched must fail, not silently succeed from \
             LocalOnly"
        );
    }

    /// Phase 6 Slice 5, sub-slice 5c, Story 4 (AC8, round-1 review finding): a terminal attempt
    /// cannot be "redispatched" -- `mark_dispatched`'s own checked `LocalOnly -> Dispatched`
    /// transition must reject a call made after the attempt left `LocalOnly`, so an attempt cannot
    /// be silently redispatched. (The original, buggy `mark_dispatched` used an unconditional store,
    /// which would have silently reverted the terminal tag back to `Dispatched`, letting a further
    /// terminal claim incorrectly win a second time.)
    #[test]
    fn a_terminal_attempt_cannot_be_redispatched() {
        let attempt = RequestAttempt::new();
        assert!(
            attempt.mark_dispatched(),
            "the first mark_dispatched call must transition from LocalOnly"
        );
        assert!(
            attempt.try_win(TerminalWinner::WorkerCompletion),
            "the first claim must win"
        );

        assert!(
            !attempt.mark_dispatched(),
            "a second mark_dispatched call after the attempt already reached a terminal tag must \
             fail, not silently revert it back to Dispatched"
        );
        assert!(
            !attempt.try_win(TerminalWinner::WorkerCompletion),
            "a terminal attempt must stay terminal even after a further mark_dispatched call, not \
             become reachable from Dispatched again"
        );
    }

    /// Phase 6 Slice 5, sub-slice 5c, Story 4 (AC8); strengthened by Phase 6 Slice 5, sub-slice 5e,
    /// Story 3: a `RequestAttempt` called once (after `mark_dispatched`) wins as `WorkerCompletion`,
    /// and a SECOND call of the SAME tag -- simulating a later candidate that arrives after the first
    /// has already won -- always loses, as does a later call of a DIFFERENT tag
    /// (`AbandonedAfterDispatch`) -- something the undifferentiated predecessor could not express at
    /// all, since it had only one terminal tag to offer a later candidate. Proves the ordinary
    /// one-shot-claim property directly and deterministically; complete-receipt reconciliation has
    /// its own tests.
    #[test]
    fn a_single_terminal_winner_absorbs_and_every_later_attempt_of_any_kind_loses() {
        let attempt = RequestAttempt::new();
        attempt.mark_dispatched();

        assert!(
            attempt.try_win(TerminalWinner::WorkerCompletion),
            "the first terminal claim must win"
        );
        assert_eq!(
            attempt.current_state_for_test(),
            TERMINAL_WORKER_COMPLETION,
            "the stored tag must be exactly WorkerCompletion's own constant, not merely \"some \
             terminal value\""
        );
        assert!(
            !attempt.try_win(TerminalWinner::WorkerCompletion),
            "a second attempt of the SAME tag, after the first already won, must lose"
        );
        assert_eq!(
            attempt.current_state_for_test(),
            TERMINAL_WORKER_COMPLETION,
            "the stored tag must remain WorkerCompletion's own constant after the first losing \
             attempt (round-2 review finding: checked after EACH loss, not only at the end)"
        );
        assert!(
            !attempt.try_win(TerminalWinner::AbandonedAfterDispatch),
            "a later ordinary attempt of a DIFFERENT tag must also lose once WorkerCompletion is set"
        );
        assert_eq!(
            attempt.current_state_for_test(),
            TERMINAL_WORKER_COMPLETION,
            "the stored tag must remain WorkerCompletion's own constant after the second losing \
             attempt too, never having been overwritten by AbandonedAfterDispatch's own constant"
        );
    }

    /// Phase 6 Slice 5, sub-slice 5c, Story 4 (AC8); Phase 6 Slice 5, sub-slice 5e, Story 3 upgrades
    /// this from two indistinguishable calls to the SAME generic method into a genuine race between
    /// two DIFFERENT tags: a `std::sync::Barrier`-controlled race between `WorkerCompletion` and
    /// `AbandonedAfterDispatch`, both attempting `try_win()` on the SAME shared `RequestAttempt` as
    /// close to simultaneously as the barrier can force. Exactly one of the two calls must win; the
    /// other must lose; a later, third ordinary claim (from this test's own thread, after both
    /// spawned threads join) must also lose. Complete-receipt reconciliation is outside this
    /// ordinary-claim race.
    #[test]
    fn exactly_one_of_a_racing_worker_completion_and_post_dispatch_abandonment_wins() {
        let attempt = std::sync::Arc::new(RequestAttempt::new());
        attempt.mark_dispatched();
        let barrier = std::sync::Arc::new(std::sync::Barrier::new(2));

        let completion = {
            let attempt = std::sync::Arc::clone(&attempt);
            let barrier = std::sync::Arc::clone(&barrier);
            std::thread::spawn(move || {
                barrier.wait();
                attempt.try_win(TerminalWinner::WorkerCompletion)
            })
        };
        let abandonment = {
            let attempt = std::sync::Arc::clone(&attempt);
            let barrier = std::sync::Arc::clone(&barrier);
            std::thread::spawn(move || {
                barrier.wait();
                attempt.try_win(TerminalWinner::AbandonedAfterDispatch)
            })
        };

        let completion_won = completion.join().expect("completion thread must not panic");
        let abandonment_won = abandonment
            .join()
            .expect("abandonment thread must not panic");

        assert_ne!(
            completion_won, abandonment_won,
            "exactly one of the two genuinely racing candidates must win, got completion={completion_won} \
             abandonment={abandonment_won}"
        );
        // Round-1 review finding: the two booleans above prove one-shot exclusion, but not WHICH tag
        // is actually stored -- a bug that made both winners write the same target value would still
        // pass every assertion so far. This reads the raw state directly and requires it to match
        // whichever side's own boolean was `true`.
        let expected_tag = if completion_won {
            TERMINAL_WORKER_COMPLETION
        } else {
            TERMINAL_ABANDONED_AFTER_DISPATCH
        };
        assert_eq!(
            attempt.current_state_for_test(),
            expected_tag,
            "the stored tag must match whichever side's own try_win() call actually returned true"
        );
        assert!(
            !attempt.try_win(TerminalWinner::WorkerCompletion),
            "a later attempt, after the race already resolved, must also lose"
        );
        assert_eq!(
            attempt.current_state_for_test(),
            expected_tag,
            "the stored tag must remain unchanged after the first further losing attempt (round-2 \
             review finding: checked after EACH loss, not only at the end)"
        );
        assert!(
            !attempt.try_win(TerminalWinner::AbandonedAfterDispatch),
            "a later attempt of the OTHER tag, after the race already resolved, must also lose"
        );
        assert_eq!(
            attempt.current_state_for_test(),
            expected_tag,
            "the stored tag must remain unchanged after the second further losing attempt too"
        );
    }

    /// Phase 6 Slice 5, sub-slice 5e, Story 3: a pre-dispatch abandonment that wins directly from
    /// `LocalOnly` prevents `mark_dispatched` from ever succeeding -- the one new absorbing path this
    /// story's state machine adds that does not require dispatch to have happened first.
    #[test]
    fn pre_dispatch_abandonment_prevents_a_later_mark_dispatched() {
        let attempt = RequestAttempt::new();

        assert!(
            attempt.try_win(TerminalWinner::AbandonedBeforeDispatch),
            "a pre-dispatch abandonment must win directly from LocalOnly"
        );
        assert_eq!(
            attempt.current_state_for_test(),
            TERMINAL_ABANDONED_BEFORE_DISPATCH,
            "the stored tag must be exactly AbandonedBeforeDispatch's own constant"
        );
        assert!(
            !attempt.mark_dispatched(),
            "mark_dispatched must fail once pre-dispatch abandonment has already won"
        );
        assert_eq!(
            attempt.current_state_for_test(),
            TERMINAL_ABANDONED_BEFORE_DISPATCH,
            "the stored tag must remain unchanged after the failed mark_dispatched call"
        );
    }

    /// Phase 6 Slice 5, sub-slice 5e, Story 3: a post-dispatch abandonment that wins from `Dispatched`
    /// prevents a later ordinary worker-completion claim from winning. A complete receipt can still
    /// reconcile this provisional state through `record_complete_receipt`.
    #[test]
    fn post_dispatch_abandonment_prevents_a_later_worker_completion() {
        let attempt = RequestAttempt::new();
        assert!(attempt.mark_dispatched());

        assert!(
            attempt.try_win(TerminalWinner::AbandonedAfterDispatch),
            "a post-dispatch abandonment must win from Dispatched"
        );
        assert_eq!(
            attempt.current_state_for_test(),
            TERMINAL_ABANDONED_AFTER_DISPATCH,
            "the stored tag must be exactly AbandonedAfterDispatch's own constant"
        );
        assert!(
            !attempt.try_win(TerminalWinner::WorkerCompletion),
            "a later worker-completion claim must lose once post-dispatch abandonment has already won"
        );
        assert_eq!(
            attempt.current_state_for_test(),
            TERMINAL_ABANDONED_AFTER_DISPATCH,
            "the stored tag must remain unchanged after the failed worker-completion attempt, never \
             overwritten by WorkerCompletion's own constant"
        );
    }

    /// Phase 6 Slice 5, sub-slice 5e, Story 3: the mirror image of the previous test -- a worker
    /// completion that wins first makes a later post-dispatch abandonment inert.
    #[test]
    fn worker_completion_makes_a_later_post_dispatch_abandonment_inert() {
        let attempt = RequestAttempt::new();
        assert!(attempt.mark_dispatched());

        assert!(
            attempt.try_win(TerminalWinner::WorkerCompletion),
            "a worker-completion claim must win from Dispatched"
        );
        assert_eq!(
            attempt.current_state_for_test(),
            TERMINAL_WORKER_COMPLETION,
            "the stored tag must be exactly WorkerCompletion's own constant"
        );
        assert!(
            !attempt.try_win(TerminalWinner::AbandonedAfterDispatch),
            "a later post-dispatch abandonment must lose once worker completion has already won"
        );
        assert_eq!(
            attempt.current_state_for_test(),
            TERMINAL_WORKER_COMPLETION,
            "the stored tag must remain unchanged after the failed abandonment attempt, never \
             overwritten by AbandonedAfterDispatch's own constant"
        );
    }

    /// Phase 6 Slice 5, sub-slice 5e, Story 3: a `std::sync::Barrier`-controlled race between
    /// `mark_dispatched()` and a pre-dispatch abandonment -- the ONE new race this story's state
    /// machine introduces that was structurally impossible before (both share `LocalOnly` as their
    /// sole starting point, but lead to different results: `Dispatched` vs. an absorbing terminal
    /// tag). Exactly one must win; if abandonment wins, `mark_dispatched` permanently fails afterward
    /// (proving the winner's own tag never changes); if `mark_dispatched` wins, the abandonment
    /// attempt itself must have lost (proving dispatch, once real, is never silently overridden by a
    /// same-generation abandonment that arrives too late to matter).
    #[test]
    fn concurrent_mark_dispatched_and_pre_dispatch_abandonment_race_has_exactly_one_winner() {
        let attempt = std::sync::Arc::new(RequestAttempt::new());
        let barrier = std::sync::Arc::new(std::sync::Barrier::new(2));

        let dispatch = {
            let attempt = std::sync::Arc::clone(&attempt);
            let barrier = std::sync::Arc::clone(&barrier);
            std::thread::spawn(move || {
                barrier.wait();
                attempt.mark_dispatched()
            })
        };
        let abandonment = {
            let attempt = std::sync::Arc::clone(&attempt);
            let barrier = std::sync::Arc::clone(&barrier);
            std::thread::spawn(move || {
                barrier.wait();
                attempt.try_win(TerminalWinner::AbandonedBeforeDispatch)
            })
        };

        let dispatch_won = dispatch.join().expect("dispatch thread must not panic");
        let abandonment_won = abandonment
            .join()
            .expect("abandonment thread must not panic");

        assert_ne!(
            dispatch_won, abandonment_won,
            "exactly one of mark_dispatched and pre-dispatch abandonment must win, got \
             dispatch={dispatch_won} abandonment={abandonment_won}"
        );
        // Round-1 review finding: confirm the raw stored value directly, not merely which side's own
        // boolean was true -- the two outcomes here lead to genuinely different underlying values
        // (`Dispatched` vs. `TerminalAbandonedBeforeDispatch`), so this also proves `mark_dispatched`
        // never silently wrote a terminal-shaped value or vice versa.
        let expected_state = if abandonment_won {
            TERMINAL_ABANDONED_BEFORE_DISPATCH
        } else {
            DISPATCHED
        };
        assert_eq!(
            attempt.current_state_for_test(),
            expected_state,
            "the stored state must match whichever side's own call actually returned true"
        );
        if abandonment_won {
            assert!(
                !attempt.mark_dispatched(),
                "once pre-dispatch abandonment has won, a later mark_dispatched must still fail"
            );
            assert_eq!(
                attempt.current_state_for_test(),
                TERMINAL_ABANDONED_BEFORE_DISPATCH,
                "the stored tag must remain unchanged after the failed mark_dispatched call"
            );
        } else {
            assert!(
                !attempt.try_win(TerminalWinner::AbandonedBeforeDispatch),
                "once mark_dispatched has won, a later pre-dispatch abandonment must fail -- the \
                 attempt is now Dispatched, not LocalOnly"
            );
            assert_eq!(
                attempt.current_state_for_test(),
                DISPATCHED,
                "the stored state must remain Dispatched after the failed abandonment attempt"
            );
        }
    }

    /// Phase 6 Slice 5, sub-slice 5b, Story 9 (AC7): a `TcpStream::try_clone()` + `.shutdown(Both)`
    /// on the clone unblocks a concurrent blocking read on the original handle -- a plain standard-
    /// library guarantee, demonstrated directly against a server that deliberately never responds.
    #[test]
    fn a_cloned_stream_can_abort_an_in_flight_read_and_the_server_observes_the_closure() {
        let server = LoopbackServer::start_and_hang();
        let host = authority(&server.url).unwrap_or_else(|_| panic!("http:// prefix"));
        let mut stream = std::net::TcpStream::connect(host).expect("connect");
        write_request(&mut stream, host, "{}").expect("write_request must succeed");
        let clone = stream.try_clone().expect("try_clone");

        let abort_handle = std::thread::spawn(move || {
            std::thread::sleep(std::time::Duration::from_millis(50));
            clone
                .shutdown(std::net::Shutdown::Both)
                .expect("shutdown the clone");
        });

        let started = std::time::Instant::now();
        let result = read_response(&mut stream, MAX_RESPONSE_BYTES);
        let elapsed = started.elapsed();

        assert!(
            result.is_err(),
            "the aborted read must return an error, not a response"
        );
        assert!(
            elapsed < std::time::Duration::from_secs(5),
            "the read must unblock promptly after the abort, not hang: took {elapsed:?}"
        );
        abort_handle.join().expect("abort thread must not panic");
        // The server side observing the closure: `recorded_request` below joins the server's own
        // handler thread, which only completes once its own blocked read notices the client closed
        // the connection -- a server stuck on a connection that never closes would instead hang this
        // join, so a clean return here is itself the proof.
        let request = server.recorded_request();
        assert_eq!(request.method, "POST");
    }

    /// Phase 6 Slice 5, sub-slice 5e, Story 3 (round-1 review finding, strengthened at rounds 2-3): the
    /// specific scenario the division's own change-proof names -- cancellation landing MID-DECODE (a
    /// client-initiated `shutdown(Both)` on a cloned stream, landing genuinely AFTER real forward
    /// progress into the body -- at least one real body byte already read from the socket -- while
    /// `read_exact` is blocked on the remainder of a declared-but-undelivered body) -- is a `Transport`
    /// failure, never a `Protocol` one. The pre-existing
    /// `a_body_shorter_than_its_own_declared_content_length_is_a_transport_failure` test below proves
    /// the identical downstream error variant for a SERVER-initiated early close; this test proves the
    /// CLIENT-initiated live-shutdown half directly against `read_response` -- the exact function
    /// `run_statement` calls -- reusing the same `try_clone()`/`shutdown(Both)` idiom as
    /// `a_cloned_stream_can_abort_an_in_flight_read_and_the_server_observes_the_closure` above, but
    /// against a fixture that has already sent valid headers plus a body prefix (not zero bytes).
    /// Round-2 finding: a fixed `sleep` alone cannot prove the abort landed during body decode
    /// specifically rather than during header parsing (both surface as the identical `Transport`
    /// variant). Round-3 finding: a rendezvous firing merely BEFORE the body's own `read_exact` call
    /// proves headers were parsed, but not that any body byte was ever actually read -- the abort could
    /// still complete before body reading ever begins. This now uses
    /// `set_after_first_body_byte_hook_for_test`, which fires only after `read_response` has already
    /// read the FIRST real byte of the body from the socket (see that hook's own doc comment), so the
    /// abort thread's `shutdown()` call can only ever land after genuine forward progress into the
    /// body, never before. Round-3 also required consuming `server` via `recorded_request()` rather
    /// than `drop`, so a panic inside the fixture's own handler thread (e.g. a failed prefix
    /// write/flush) propagates as a test failure instead of being silently swallowed by `Drop`.
    #[test]
    fn a_client_initiated_shutdown_mid_body_decode_is_a_transport_failure_not_a_protocol_failure() {
        let server = LoopbackServer::start_with_raw_prefix_then_hang(
            b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\nshort_prefix",
        );
        let host = authority(&server.url).unwrap_or_else(|_| panic!("http:// prefix"));
        let mut stream = std::net::TcpStream::connect(host).expect("connect");
        write_request(&mut stream, host, "{}").expect("write_request must succeed");
        let clone = stream.try_clone().expect("try_clone");

        let (ready_tx, ready_rx) = std::sync::mpsc::channel::<()>();
        set_after_first_body_byte_hook_for_test(move || {
            let _ = ready_tx.send(());
        });

        let abort_handle = std::thread::spawn(move || {
            // Blocks until `read_response` has already read the first real byte of the body from the
            // socket -- the hook fires strictly after that read succeeds, so `shutdown()` here can
            // only ever land after genuine forward progress into body decode, never before.
            ready_rx
                .recv()
                .expect("must observe the after-first-body-byte signal before aborting");
            clone
                .shutdown(std::net::Shutdown::Both)
                .expect("shutdown the clone");
        });

        let result = read_response(&mut stream, MAX_RESPONSE_BYTES);
        abort_handle.join().expect("abort thread must not panic");

        assert!(
            matches!(result, Err(ReceiptError::Transport(_))),
            "a client-initiated shutdown landing mid-body-decode must be a Transport failure, never \
             Protocol, got {result:?}"
        );

        // Consumes (not merely drops) the fixture: joins the handler thread through a path that
        // propagates its own panic (a failed prefix write/flush would otherwise be silently swallowed
        // by `Drop`, letting an unrelated fixture failure masquerade as this test's own proof).
        server.recorded_request();
    }

    /// Phase 6 Slice 5, sub-slice 5c, Story 3 (AC9): a response declaring more `Content-Length`
    /// bytes than the server actually sends, then closing, is exactly the `read_exact`-mid-body case
    /// this story's own text calls out as the one genuine `Transport` failure -- `read_exact`'s own
    /// contract turns the short read into `ErrorKind::UnexpectedEof`, not a silent truncated success.
    #[test]
    fn a_body_shorter_than_its_own_declared_content_length_is_a_transport_failure() {
        let server = LoopbackServer::start_with_raw_response(
            b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\nshort",
        );
        let host = authority(&server.url).unwrap_or_else(|_| panic!("http:// prefix"));
        let mut stream = std::net::TcpStream::connect(host).expect("connect");
        write_request(&mut stream, host, "{}").expect("write_request must succeed");

        let result = read_response(&mut stream, MAX_RESPONSE_BYTES);
        assert!(
            matches!(result, Err(ReceiptError::Transport(_))),
            "expected a Transport failure for a body shorter than its own declared Content-Length, \
             got {result:?}"
        );

        drop(server);
    }

    /// Phase 6 Slice 5, sub-slice 5c, Story 3 (AC9): a complete, well-formed response with no
    /// `Content-Length` header at all is a `Protocol` diagnosis -- the response WAS fully received
    /// (the header block terminates normally via the blank line), it just doesn't carry what this
    /// client needs to know how much body to read. Preserves the exact pre-existing message text.
    #[test]
    fn a_response_with_no_content_length_header_is_a_protocol_failure_with_the_existing_message() {
        let server = LoopbackServer::start_with_raw_response(
            b"HTTP/1.1 200 OK\r\nConnection: close\r\n\r\n",
        );
        let host = authority(&server.url).unwrap_or_else(|_| panic!("http:// prefix"));
        let mut stream = std::net::TcpStream::connect(host).expect("connect");
        write_request(&mut stream, host, "{}").expect("write_request must succeed");

        let result = read_response(&mut stream, MAX_RESPONSE_BYTES);
        match result {
            Err(ReceiptError::Protocol(message)) => {
                assert_eq!(message, "response has no Content-Length header");
            }
            other => {
                panic!("expected a Protocol failure with the exact existing message, got {other:?}")
            }
        }

        drop(server);
    }

    /// Phase 6 Slice 5, sub-slice 5c, Story 3 (AC9): a declared `Content-Length` exceeding the cap is
    /// refused from the header, without waiting for the body -- this is a value-level
    /// rejection of a header the client DID fully receive, not a transport interruption.
    #[test]
    fn a_content_length_exceeding_the_cap_is_refused_from_the_declared_length() {
        let server = LoopbackServer::start_with_raw_response(
            b"HTTP/1.1 200 OK\r\nContent-Length: 999\r\n\r\n",
        );
        let host = authority(&server.url).unwrap_or_else(|_| panic!("http:// prefix"));
        let mut stream = std::net::TcpStream::connect(host).expect("connect");
        write_request(&mut stream, host, "{}").expect("write_request must succeed");

        let result = read_response(&mut stream, 10);
        match result {
            Err(error @ ReceiptError::TooLarge { .. }) => {
                assert_eq!(
                    error.to_string(),
                    "response declares 999 bytes, exceeding the 10 byte cap"
                );
            }
            other => panic!("expected a TooLarge failure, got {other:?}"),
        }

        drop(server);
    }

    /// Phase 6 Slice 5, sub-slice 5c, Story 3 (AC9): a connection closed with zero response bytes at
    /// all is a `Transport` failure -- `read_complete_line` treats `read_line`'s own `Ok(0)` (true
    /// EOF) as an interrupted receipt, never as if it were a real, empty, blank-terminator line.
    /// (Round-1 review finding: an earlier version of this function conflated the two, so this exact
    /// scenario was misclassified as `Protocol`; this test's own expectation is corrected to match.)
    #[test]
    fn a_connection_closed_before_any_response_bytes_is_a_transport_failure() {
        let server = LoopbackServer::start_and_close_immediately();
        let host = authority(&server.url).unwrap_or_else(|_| panic!("http:// prefix"));
        let mut stream = std::net::TcpStream::connect(host).expect("connect");
        write_request(&mut stream, host, "{}").expect("write_request must succeed");

        let result = read_response(&mut stream, MAX_RESPONSE_BYTES);
        assert!(
            matches!(result, Err(ReceiptError::Transport(_))),
            "expected a Transport failure for an immediate zero-byte close, got {result:?}"
        );

        server.recorded_request();
    }

    /// Phase 6 Slice 5, sub-slice 5c, Story 3 (AC9): a response that sends a real, complete
    /// `Content-Length` header line, then closes before ever sending the blank header-terminator
    /// line, is a `Transport` failure -- the round-1 review's own example of the conflation bug this
    /// story's `read_complete_line` fixes: `read_line`'s `Ok(0)` on the next attempt must not be
    /// mistaken for the legitimate empty terminator line, which would otherwise let a response that
    /// never finished sending its headers be silently treated as complete.
    #[test]
    fn headers_truncated_after_a_real_content_length_line_is_a_transport_failure() {
        let server =
            LoopbackServer::start_with_raw_response(b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\n");
        let host = authority(&server.url).unwrap_or_else(|_| panic!("http:// prefix"));
        let mut stream = std::net::TcpStream::connect(host).expect("connect");
        write_request(&mut stream, host, "{}").expect("write_request must succeed");

        let result = read_response(&mut stream, MAX_RESPONSE_BYTES);
        assert!(
            matches!(result, Err(ReceiptError::Transport(_))),
            "expected a Transport failure for headers truncated before the blank terminator line, \
             got {result:?}"
        );

        drop(server);
    }

    /// Phase 6 Slice 5, sub-slice 5c, Story 3 (AC9): a genuinely malformed but COMPLETELY received
    /// status line (it has its own trailing newline -- the connection did not merely die mid-line) is
    /// a `Protocol` failure, distinct from the missing-Content-Length case tested above -- exercises
    /// the "malformed status line" branch specifically.
    #[test]
    fn a_complete_but_unparseable_status_line_is_a_protocol_failure() {
        let server = LoopbackServer::start_with_raw_response(
            b"not a valid http status line\r\nConnection: close\r\n\r\n",
        );
        let host = authority(&server.url).unwrap_or_else(|_| panic!("http:// prefix"));
        let mut stream = std::net::TcpStream::connect(host).expect("connect");
        write_request(&mut stream, host, "{}").expect("write_request must succeed");

        let result = read_response(&mut stream, MAX_RESPONSE_BYTES);
        match result {
            Err(ReceiptError::Protocol(message)) => {
                assert!(
                    message.starts_with("malformed status line: "),
                    "expected the existing 'malformed status line' diagnosis, got: {message:?}"
                );
            }
            other => panic!("expected a Protocol failure, got {other:?}"),
        }

        drop(server);
    }

    /// Phase 6 Slice 5, sub-slice 5c, Story 3 (AC9, round-1 review finding): a status line containing
    /// invalid UTF-8 bytes -- but otherwise completely received, with its own trailing newline -- is
    /// a `Protocol` failure, not `Transport`. The bytes WERE fully received; `read_line` refusing to
    /// build a `String` from non-UTF-8 content is a content defect, not an interrupted transfer.
    #[test]
    fn a_status_line_with_invalid_utf8_is_a_protocol_failure_not_transport() {
        let server = LoopbackServer::start_with_raw_response(
            b"HTTP/1.1 200 OK \xff\xfe\r\nConnection: close\r\n\r\n",
        );
        let host = authority(&server.url).unwrap_or_else(|_| panic!("http:// prefix"));
        let mut stream = std::net::TcpStream::connect(host).expect("connect");
        write_request(&mut stream, host, "{}").expect("write_request must succeed");

        let result = read_response(&mut stream, MAX_RESPONSE_BYTES);
        assert!(
            matches!(result, Err(ReceiptError::Protocol(_))),
            "expected a Protocol failure for a completely-received but non-UTF-8 status line, not \
             Transport, got {result:?}"
        );

        drop(server);
    }

    /// Phase 6 Slice 5, sub-slice 5c, Story 3 (AC9, round-2 review finding): invalid UTF-8 bytes that
    /// are ALSO truncated before their own line terminator (the connection closes before `\n` ever
    /// arrives) must be `Transport`, not `Protocol` -- `read_complete_line` checks completeness
    /// (`read_until`'s own byte-level termination) strictly before it ever attempts UTF-8 validation,
    /// so a line that is both incomplete AND non-UTF-8 is classified by its incompleteness alone.
    /// This is the exact gap round-2 review found in the round-1 fix (which used `read_line`,
    /// conflating "did it terminate" with "is it valid UTF-8" into one ambiguous `Err`).
    #[test]
    fn invalid_utf8_bytes_truncated_before_their_terminator_is_a_transport_failure() {
        let server = LoopbackServer::start_with_raw_response(b"HTTP/1.1 200 OK \xff\xfe");
        let host = authority(&server.url).unwrap_or_else(|_| panic!("http:// prefix"));
        let mut stream = std::net::TcpStream::connect(host).expect("connect");
        write_request(&mut stream, host, "{}").expect("write_request must succeed");

        let result = read_response(&mut stream, MAX_RESPONSE_BYTES);
        assert!(
            matches!(result, Err(ReceiptError::Transport(_))),
            "expected a Transport failure for invalid UTF-8 truncated before its own terminator, not \
             Protocol, got {result:?}"
        );

        drop(server);
    }

    /// Phase 6 Slice 5, sub-slice 5c, Story 3: both `run_statement`'s and `run_get`'s own outward
    /// diagnostic text is unchanged by `ReceiptError`'s introduction -- `ReceiptError`'s `Display`
    /// reproduces the exact same text the pre-existing `std::io::Error` wrapping produced, for both a
    /// `Transport` case and a `Protocol` case, proven end to end through the real backend methods
    /// rather than trusting `Display`'s implementation by inspection alone.
    #[test]
    fn existing_outward_diagnostic_text_is_unchanged_for_both_receipt_failure_kinds() {
        // Two independent servers with byte-identical raw responses: one exercised directly through
        // `read_response` to capture the raw inner `io::Error`'s OWN `Display` (bypassing
        // `ReceiptError::Display` entirely, deliberately) as the "expected" text; one exercised
        // through the real, full production path, which DOES go through `ReceiptError::Display` (via
        // `StatementFailure::Remote`'s own `{error}` interpolation). Comparing production output
        // against the inner error directly -- not against `ReceiptError`'s own `Display` output, as
        // an earlier version of this test did -- is what actually exercises `ReceiptError::Display`'s
        // own correctness: round-2 review found that deriving "expected" through `ReceiptError`'s own
        // `Display` and then comparing production (which also goes through that same `Display`) would
        // let both sides drift together silently if `Display` itself were buggy, since neither side
        // would then depend on anything independent of it.
        let probe_server = LoopbackServer::start_with_raw_response(
            b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\nshort",
        );
        let probe_host = authority(&probe_server.url).unwrap_or_else(|_| panic!("http:// prefix"));
        let mut probe_stream = std::net::TcpStream::connect(probe_host).expect("connect");
        write_request(&mut probe_stream, probe_host, "{}").expect("write_request must succeed");
        let probe_result = read_response(&mut probe_stream, MAX_RESPONSE_BYTES)
            .expect_err("the probe fixture must fail receipt");
        let ReceiptError::Transport(inner_error) = probe_result else {
            panic!("expected the probe fixture to fail with ReceiptError::Transport");
        };
        drop(probe_server);

        let transport_server = LoopbackServer::start_with_raw_response(
            b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\nshort",
        );
        let transport_url = transport_server.url.clone();
        let backend = RemoteBackend::new(transport_url.clone()).unwrap();
        let outcome = dispatch_idle_statement(&backend, "RETURN 1;");
        let WorkerOutcome::Failed(diagnostic) = outcome else {
            panic!("expected WorkerOutcome::Failed");
        };
        let StatementFailure::Remote(message) = diagnostic.failure else {
            panic!("expected StatementFailure::Remote");
        };
        assert_eq!(
            message,
            format!("failed to read the response from {transport_url}: {inner_error}")
        );
        drop(transport_server);

        let protocol_server = LoopbackServer::start_with_raw_response(
            b"HTTP/1.1 200 OK\r\nConnection: close\r\n\r\n",
        );
        let protocol_url = protocol_server.url.clone();
        let admin_backend = RemoteBackend::new(protocol_url.clone()).unwrap();
        let schema_err = admin_backend.schema().unwrap_err();
        match schema_err {
            BackendError::Remote(message) => {
                assert_eq!(
                    message,
                    format!(
                        "failed to read the response from {protocol_url}/schema: response has no \
                         Content-Length header"
                    )
                );
            }
            other => panic!("expected BackendError::Remote, got {other:?}"),
        }
        drop(protocol_server);
    }

    /// A canonical, well-formed `WireErrorResponse` for a given code, with the message set to that
    /// code's own real sanitized public message -- `consume_json_failure` rejects any other message
    /// as a code/message mismatch, so tests must use this rather than an arbitrary string.
    fn well_formed_failure(code: grax_wire::WireErrorCode) -> grax_wire::WireErrorResponse {
        grax_wire::WireErrorResponse {
            format_version: grax_wire::WireVersion::CURRENT,
            code,
            message: grax_core::ErrorCode::from(code)
                .public_message()
                .to_string(),
            partial_plan: None,
        }
    }

    /// Phase 6 Slice 5, sub-slice 5b, Story 17 (AC2): `RemoteBackend::schema` issues one bounded
    /// `GET /schema` and returns the decoded response unchanged, covering all three name lists.
    #[test]
    fn schema_returns_the_decoded_response_unchanged() {
        let response = grax_wire::WireSchemaResponse {
            format_version: grax_wire::WireVersion::CURRENT,
            labels: vec!["Person".to_string(), "Company".to_string()],
            relationship_types: vec!["KNOWS".to_string()],
            property_keys: vec!["name".to_string(), "age".to_string()],
        };
        let server = LoopbackServer::start(
            "HTTP/1.1 200 OK",
            serde_json::to_vec(&response).expect("encode response"),
        );
        let backend = RemoteBackend::new(server.url.clone()).unwrap();

        let result = backend.schema().expect("expected Ok");
        assert_eq!(result, response);

        let request = server.recorded_request();
        assert_eq!(request.method, "GET");
        assert_eq!(request.path, "/schema");
    }

    #[test]
    fn schema_reports_a_well_formed_server_failure() {
        let failure = well_formed_failure(grax_wire::WireErrorCode::InvalidQuery);
        let server = LoopbackServer::start(
            "HTTP/1.1 500 Internal Server Error",
            serde_json::to_vec(&failure).expect("encode failure"),
        );
        let backend = RemoteBackend::new(server.url.clone()).unwrap();

        let BackendError::Remote(message) = backend.schema().unwrap_err() else {
            panic!("expected BackendError::Remote");
        };
        assert!(message.contains(&failure.message));
        assert!(message.contains("InvalidQuery"));
    }

    #[test]
    fn schema_reports_a_malformed_response_without_panicking() {
        let server = LoopbackServer::start("HTTP/1.1 200 OK", b"not json".to_vec());
        let backend = RemoteBackend::new(server.url.clone()).unwrap();

        assert!(matches!(backend.schema(), Err(BackendError::Remote(_))));
    }

    /// Phase 6 Slice 5, sub-slice 5b, Story 18 (AC2): `RemoteBackend::indexes` issues one bounded
    /// `GET /indexes` and returns the decoded list unchanged, across every `WireIndexState`.
    #[test]
    fn indexes_returns_the_decoded_list_unchanged_across_every_state() {
        use grax_wire::{WireIndexDescriptor, WireIndexState};

        let response = grax_wire::WireIndexList {
            format_version: grax_wire::WireVersion::CURRENT,
            indexes: vec![
                WireIndexDescriptor {
                    label: "Person".to_string(),
                    property: "name".to_string(),
                    index_id: 1,
                    generation: 1,
                    state: WireIndexState::Building,
                },
                WireIndexDescriptor {
                    label: "Person".to_string(),
                    property: "age".to_string(),
                    index_id: 2,
                    generation: 1,
                    state: WireIndexState::Online,
                },
                WireIndexDescriptor {
                    label: "Company".to_string(),
                    property: "name".to_string(),
                    index_id: 3,
                    generation: 2,
                    state: WireIndexState::Failed,
                },
                WireIndexDescriptor {
                    label: "Company".to_string(),
                    property: "founded".to_string(),
                    index_id: 4,
                    generation: 3,
                    state: WireIndexState::Dropping,
                },
            ],
        };
        let server = LoopbackServer::start(
            "HTTP/1.1 200 OK",
            serde_json::to_vec(&response).expect("encode response"),
        );
        let backend = RemoteBackend::new(server.url.clone()).unwrap();

        let result = backend.indexes().expect("expected Ok");
        assert_eq!(result, response);

        let request = server.recorded_request();
        assert_eq!(request.method, "GET");
        assert_eq!(request.path, "/indexes");
    }

    #[test]
    fn indexes_reports_a_malformed_response_without_panicking() {
        let server = LoopbackServer::start("HTTP/1.1 200 OK", b"not json".to_vec());
        let backend = RemoteBackend::new(server.url.clone()).unwrap();

        assert!(matches!(backend.indexes(), Err(BackendError::Remote(_))));
    }

    /// Phase 6 Slice 5, sub-slice 5b, Story 19 (AC2): `RemoteBackend::index_job` issues one bounded
    /// `GET /index-jobs/{id}` and returns the decoded job unchanged, including `error`/`progress`.
    #[test]
    fn index_job_returns_the_decoded_job_unchanged_including_error_and_progress() {
        let response = grax_wire::WireIndexJob {
            format_version: grax_wire::WireVersion::CURRENT,
            job_id: 42,
            kind: grax_wire::WireJobKind::Create,
            index_id: 7,
            generation: 3,
            label: "Person".to_string(),
            property: "name".to_string(),
            state: grax_wire::WireIndexJobState::Failed,
            error: Some("build failed: disk full".to_string()),
            progress: Some("123456789012345".to_string()),
        };
        let server = LoopbackServer::start(
            "HTTP/1.1 200 OK",
            serde_json::to_vec(&response).expect("encode response"),
        );
        let backend = RemoteBackend::new(server.url.clone()).unwrap();

        let result = backend
            .index_job(42)
            .expect("expected Ok")
            .expect("expected Some");
        assert_eq!(result, response);

        let request = server.recorded_request();
        assert_eq!(request.method, "GET");
        assert_eq!(request.path, "/index-jobs/42");
    }

    #[test]
    fn index_job_not_found_failure_maps_to_ok_none() {
        let failure = well_formed_failure(grax_wire::WireErrorCode::IndexJobNotFound);
        let server = LoopbackServer::start(
            "HTTP/1.1 404 Not Found",
            serde_json::to_vec(&failure).expect("encode failure"),
        );
        let backend = RemoteBackend::new(server.url.clone()).unwrap();

        assert_eq!(backend.index_job(999).expect("expected Ok"), None);
    }

    #[test]
    fn index_job_other_failure_code_stays_a_genuine_err_not_none() {
        let failure = well_formed_failure(grax_wire::WireErrorCode::InvalidQuery);
        let server = LoopbackServer::start(
            "HTTP/1.1 500 Internal Server Error",
            serde_json::to_vec(&failure).expect("encode failure"),
        );
        let backend = RemoteBackend::new(server.url.clone()).unwrap();

        let BackendError::Remote(message) = backend.index_job(1).unwrap_err() else {
            panic!("expected BackendError::Remote, not Ok(None)");
        };
        assert!(message.contains(&failure.message));
        assert!(message.contains("InvalidQuery"));
    }

    #[test]
    fn index_job_malformed_response_stays_a_genuine_err_not_none() {
        let server = LoopbackServer::start("HTTP/1.1 200 OK", b"not json".to_vec());
        let backend = RemoteBackend::new(server.url.clone()).unwrap();

        assert!(matches!(backend.index_job(1), Err(BackendError::Remote(_))));
    }

    /// Round-1 Codex review finding: the pre-existing `index_job_malformed_response_stays_a_genuine_
    /// err_not_none` test used a 2xx status with non-JSON garbage, which only exercises
    /// `classify_admin_response`'s success-decode branch -- it never proves a NON-2xx body that
    /// structurally decodes as `WireErrorResponse` with `code == IndexJobNotFound` but fails its own
    /// `consume_json_failure` validation (here: a message that doesn't match the code's canonical
    /// text) is *still* `Malformed`/`Err`, never silently treated as "the job doesn't exist". A bug
    /// that checked the RAW decoded `code` field before consumer validation ran (rather than only
    /// the fully-validated `ConsumerFailure`'s own `code`) would pass every other test in this module
    /// but fail this one.
    #[test]
    fn index_job_not_found_shaped_but_consumer_invalid_failure_stays_a_genuine_err_not_none() {
        let malformed_failure = grax_wire::WireErrorResponse {
            format_version: grax_wire::WireVersion::CURRENT,
            code: grax_wire::WireErrorCode::IndexJobNotFound,
            message: "not the canonical public message".to_string(),
            partial_plan: None,
        };
        let server = LoopbackServer::start(
            "HTTP/1.1 404 Not Found",
            serde_json::to_vec(&malformed_failure).expect("encode failure"),
        );
        let backend = RemoteBackend::new(server.url.clone()).unwrap();

        assert!(matches!(backend.index_job(1), Err(BackendError::Remote(_))));
    }

    /// Phase 6 Slice 5, sub-slice 5e, Story 14 (advances AC7): the ONE cross-action claim AC7's
    /// "through the same registry" wording demands and that no landed test covers -- a spent remote
    /// cancellation action cannot reach the *successor* local generation's token, and cannot be
    /// re-entered by the successor's own cancellation.
    ///
    /// **Registry-level, not PTY, on purpose.** A PTY test can only see the shell's output, which
    /// cannot distinguish "the successor's own local token was cancelled" from "a stale remote action
    /// was invoked as well". `active_action_is` (`Arc::ptr_eq` identity), `Arc::strong_count`, the
    /// owner's own `RequestAttempt` tag, and `set_before_cancel_abandonment_hook_for_test` observe all
    /// of that directly. Every user-visible AC7 clause stays owned by its landed test, unchanged.
    ///
    /// **Set up through the REAL production sequence** (round-1 review finding): `publish_pending()`
    /// then `begin_running_with_replacement(remote, owner)` is exactly how a remote worker installs
    /// its owner, because the owner cannot exist until a live `TcpStream` does. Using
    /// `publish_pending_with_action` instead would both skip that production path and miss
    /// `begin_running_with_replacement` itself -- which is the one stale-generation entry point capable
    /// of *replacing* the successor's action with a stale remote owner, i.e. precisely the interception
    /// this test is named for.
    ///
    /// The remote generation is driven through a REAL cancellation, not merely registered and cleared:
    /// the successor must face a *spent* remote action, which is the actual post-abandonment state
    /// Story 15 then exercises end to end over a PTY.
    #[test]
    fn a_cancelled_remote_generation_cannot_intercept_its_local_successor() {
        let control = ControlRegistry::new();
        let owner = std::sync::Arc::new(RemoteRequestOwner::new(RequestAttempt::new()));
        let action: std::sync::Arc<dyn CancelAction> = owner.clone();
        // Two live handles (`owner` and `action`) before any registration, so the counts below are a
        // meaningful baseline rather than magic numbers.
        let unregistered_count = std::sync::Arc::strong_count(&owner);
        assert_eq!(unregistered_count, 2);

        // 1. The real production install sequence: a local Pending generation, then the remote worker
        //    swapping its own owner in as it goes Running.
        let (remote, remote_local_token) = control.publish_pending();
        // `Arc<dyn CancelAction>` is not `Debug`, so the error arm cannot be unwrapped; match instead.
        let Ok(displaced) =
            control.begin_running_with_replacement(remote, std::sync::Arc::clone(&action))
        else {
            panic!("installing the remote owner over its own Pending generation must succeed");
        };
        drop(displaced);
        assert!(
            control.active_action_is(&action),
            "the remote request owner must be the registry's installed action"
        );
        assert_eq!(
            std::sync::Arc::strong_count(&owner),
            unregistered_count + 1,
            "the registry must hold its own strong reference while the remote generation is active"
        );

        // 2. A genuine remote cancellation -- `cancel_running` invokes the owner's own `cancel()`,
        //    which claims the attempt. The stored tag is what proves the cancellation actually reached
        //    the REMOTE action rather than being a registry-only phase flip: an untouched attempt would
        //    still read `LOCAL_ONLY`. The displaced local token must NOT fire: it was replaced.
        assert!(
            control.cancel_running(),
            "the remote generation must cancel"
        );
        assert_eq!(
            owner.attempt.current_state_for_test(),
            TERMINAL_ABANDONED_BEFORE_DISPATCH,
            "cancel_running must have run the remote owner's own cancel(), claiming its attempt"
        );
        assert!(
            !remote_local_token.is_cancelled(),
            "the token displaced by the replacement must never fire -- it is no longer installed"
        );

        // 3. Cleared, and the registry has released the remote action entirely -- it is not merely
        //    unreachable by policy, it is gone.
        assert!(control.clear(remote));
        assert!(control.is_idle());
        assert_eq!(
            std::sync::Arc::strong_count(&owner),
            unregistered_count,
            "clear must drop the registry's reference to the spent remote owner"
        );

        // 4. A fresh LOCAL successor gets its own generation and an uncancelled token.
        let (local, local_token) = control.publish_pending();
        assert_ne!(
            local, remote,
            "the successor must get a fresh generation, never a reused one"
        );
        assert!(
            !local_token.is_cancelled(),
            "the successor's token must not inherit the predecessor's cancellation"
        );
        assert!(
            !control.active_action_is(&action),
            "the spent remote action must not be installed against the successor"
        );

        // 5. Stale-generation isolation: EVERY registry entry point rejects the dead remote
        //    generation. Exhaustive on purpose -- one unguarded entry point would be enough for a late
        //    signal or a late worker to reach across into the successor.
        //    `begin_running_with_replacement` is the one that matters most and the one a naive version
        //    of this test would omit: it is the only operation that can *replace* the successor's
        //    installed action, so an unguarded version would let the stale remote owner take the
        //    successor's slot outright.
        assert!(control
            .begin_running_with_replacement(remote, std::sync::Arc::clone(&action))
            .is_err());
        assert!(!control.begin_running(remote));
        assert!(!control.publish_terminal(remote));
        assert!(!control.publish_terminal_authoritative(remote));
        assert!(!control.clear(remote));
        // ...and none of that disturbed the successor: its own local action is still installed and its
        // token is still live.
        assert!(!control.is_idle());
        assert!(!control.active_action_is(&action));
        assert!(!local_token.is_cancelled());

        // 6. The successor's own lifecycle is intact, and a Ctrl-C now reaches the LOCAL token -- and
        //    ONLY it. Reading the owner's attempt tag afterward cannot prove this on its own (round-1
        //    review finding): the retired attempt cannot contribute to the successor's behavior, so a
        //    spurious second `cancel()` could leave its tag unchanged and pass. The hook fires as the
        //    FIRST statement of
        //    `RemoteRequestOwner::cancel()`, before either one-shot CAS, so it detects a re-entry the
        //    tag cannot. Installed only now, so step 2's own legitimate cancellation cannot consume it.
        let reentered = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let reentered_hook = std::sync::Arc::clone(&reentered);
        let _guard = set_before_cancel_abandonment_hook_for_test(move || {
            reentered_hook.store(true, std::sync::atomic::Ordering::SeqCst);
        });

        assert!(control.begin_running(local));
        assert!(control.cancel_running());
        assert!(
            local_token.is_cancelled(),
            "the successor's own local token must be what a later cancellation fires"
        );
        assert!(
            !reentered.load(std::sync::atomic::Ordering::SeqCst),
            "the successor's cancellation must not have re-entered the spent remote action at all"
        );
        assert!(control.clear(local));

        // 7. And the registry is still ordinarily usable afterward: a third generation completes
        //    normally, proving the two cancellations left no absorbing residue behind.
        let (third, third_token) = control.publish_pending();
        assert!(control.begin_running(third));
        assert!(
            control.publish_terminal(third),
            "an uncancelled successor must still be able to publish a normal terminal outcome"
        );
        assert!(!third_token.is_cancelled());
        assert!(control.clear(third));
        assert!(control.is_idle());
    }
}
