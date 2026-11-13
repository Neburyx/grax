//! Shared scripted loopback HTTP server for Phase 6 CLI integration tests, extracted from the
//! byte-identical implementation `remote_full_surface.rs` already carried (see that file's
//! module doc comment for why no shared module previously existed).
//!
//! Phase 6 Slice 8, sub-slice 8b, Story 3. Pre-`support/mod.rs` (Story 7 adds the facade); each
//! consumer path-includes this file directly.
#![forbid(unsafe_code)]
#![allow(dead_code)]

use std::io::{BufRead as _, Read as _, Write as _};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc::{channel, Receiver};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// One request recorded by [`start_scripted_loopback_server`]: the real method and path of an
/// accepted connection, in arrival order.
pub struct RecordedRequest {
    pub method: String,
    pub path: String,
}

/// After the scripted sequence completes, how long to keep polling the still-open listener for a
/// surplus (retry) connection before giving up -- so `accepted == script.len()` is a genuine
/// observational "no hidden retries" proof rather than a structural tautology. `pub` because
/// `remote_full_surface.rs`'s own one-off `start_stateful_profile_server` fixture (not itself
/// extracted here) reuses the exact same window for its own audit loop.
pub const EXTRA_ACCEPT_WINDOW: Duration = Duration::from_millis(200);

/// How long to wait for each SCRIPTED (expected) connection before giving up -- generous relative
/// to a real local dispatch's own round trip (well under a second), but bounded so a missing
/// dispatch fails this fixture's own thread (and hence the test, via [`drain_requests`]'s
/// closed-channel `recv` error) promptly instead of hanging indefinitely. Same value and rationale
/// as `remote_full_surface.rs`'s own pre-existing `start_stateful_profile_server` fixture.
const ACCEPT_TIMEOUT: Duration = Duration::from_secs(5);

/// Accept one connection within `timeout`, restoring blocking I/O on both the listener and the
/// accepted socket before returning it.
///
/// macOS (like the BSDs it derives from) lets an accepted socket inherit `O_NONBLOCK` from a
/// non-blocking listener, which POSIX does not require and Linux does not do. Left inherited,
/// every `read_line`/`read_exact` on that socket would return `WouldBlock` the moment the
/// client's bytes have not landed yet; since those reads discard their error (`let _ =
/// reader.read_line(...)`), the caller would silently parse an empty method/path/body instead of
/// failing loudly. Explicitly restoring blocking mode on the accepted socket, not just the
/// listener, avoids that class of flake (previously measured at 3 failures in 25 runs under CPU
/// load in the file this fixture was extracted from, before that fix landed there).
fn accept_bounded(
    listener: &std::net::TcpListener,
    timeout: Duration,
) -> Option<std::net::TcpStream> {
    listener
        .set_nonblocking(true)
        .expect("set loopback listener non-blocking for a bounded accept");
    let deadline = Instant::now() + timeout;
    loop {
        match listener.accept() {
            Ok((stream, _)) => {
                let _ = listener.set_nonblocking(false);
                stream
                    .set_nonblocking(false)
                    .expect("accepted connections are handled with ordinary blocking I/O");
                return Some(stream);
            }
            Err(_) if Instant::now() < deadline => {
                std::thread::sleep(Duration::from_millis(10));
            }
            Err(_) => return None,
        }
    }
}

/// A loopback server that accepts a fixed SEQUENCE of connections, replying to each with the next
/// `(status_line, body)` entry of `script` in order, recording every accepted connection's real
/// method and path onto the returned channel in arrival order. After the scripted sequence
/// completes, keeps polling for [`EXTRA_ACCEPT_WINDOW`] (plus a final drain) so a surplus
/// connection has somewhere to land and be counted. Each scripted connection is itself bounded by
/// [`ACCEPT_TIMEOUT`] -- a missing dispatch fails this fixture's own thread (and, via
/// [`drain_requests`]'s closed-channel `recv` error, the test) promptly rather than hanging.
pub fn start_scripted_loopback_server(
    script: Vec<(&'static str, Vec<u8>)>,
) -> (
    String,
    Receiver<RecordedRequest>,
    Arc<AtomicUsize>,
    std::thread::JoinHandle<()>,
) {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind loopback listener");
    let addr = listener.local_addr().expect("read loopback local addr");
    let (tx, rx) = channel();
    let accepted = Arc::new(AtomicUsize::new(0));
    let accepted_thread = Arc::clone(&accepted);
    let handle = std::thread::spawn(move || {
        for (status_line, body) in script {
            let Some(mut stream) = accept_bounded(&listener, ACCEPT_TIMEOUT) else {
                return;
            };
            accepted_thread.fetch_add(1, Ordering::SeqCst);
            let mut reader = std::io::BufReader::new(&mut stream);
            let mut request_line = String::new();
            let _ = reader.read_line(&mut request_line);
            let mut parts = request_line.split_whitespace();
            let method = parts.next().unwrap_or("").to_string();
            let path = parts.next().unwrap_or("").to_string();

            let mut content_length = 0usize;
            loop {
                let mut line = String::new();
                if reader.read_line(&mut line).is_err()
                    || line.trim_end_matches(['\r', '\n']).is_empty()
                {
                    break;
                }
                if let Some((name, value)) = line.trim_end_matches(['\r', '\n']).split_once(':') {
                    if name.eq_ignore_ascii_case("content-length") {
                        content_length = value.trim().parse().unwrap_or(0);
                    }
                }
            }
            let mut request_body = vec![0u8; content_length];
            let _ = reader.read_exact(&mut request_body);

            let _ = tx.send(RecordedRequest { method, path });

            let _ = write!(
                stream,
                "{status_line}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\
                 Connection: close\r\n\r\n",
                body.len()
            );
            let _ = stream.write_all(&body);
            let _ = stream.flush();
        }

        listener
            .set_nonblocking(true)
            .expect("set loopback listener non-blocking for the extra accept window");
        let deadline = Instant::now() + EXTRA_ACCEPT_WINDOW;
        while Instant::now() < deadline {
            if let Ok((extra, _)) = listener.accept() {
                accepted_thread.fetch_add(1, Ordering::SeqCst);
                drop(extra);
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        // Final drain: a connection arriving during the loop's last `sleep` (after its final
        // in-window `accept()` but before `deadline`) would otherwise go uncounted.
        if let Ok((extra, _)) = listener.accept() {
            accepted_thread.fetch_add(1, Ordering::SeqCst);
            drop(extra);
        }
    });
    (format!("http://{addr}"), rx, accepted, handle)
}

/// Drains exactly `n` recorded requests in arrival order from `rx`, then joins `handle` -- which
/// does not return until the extra-accept-window has fully elapsed, making a subsequent
/// `accepted.load()` check a genuine "no hidden retries" proof.
pub fn drain_requests(
    rx: Receiver<RecordedRequest>,
    handle: std::thread::JoinHandle<()>,
    n: usize,
) -> Vec<RecordedRequest> {
    let mut requests = Vec::with_capacity(n);
    for _ in 0..n {
        requests.push(
            rx.recv()
                .expect("loopback server must receive this request"),
        );
    }
    handle.join().expect("server thread must not panic");
    requests
}

pub fn assert_request_log(
    requests: &[RecordedRequest],
    expected: &[(&str, &str)],
    accepted: &Arc<AtomicUsize>,
) {
    let actual: Vec<(&str, &str)> = requests
        .iter()
        .map(|r| (r.method.as_str(), r.path.as_str()))
        .collect();
    assert_eq!(actual, expected, "unexpected request log");
    assert_eq!(
        accepted.load(Ordering::SeqCst),
        expected.len(),
        "expected exactly {} accepted connections, no hidden retries",
        expected.len()
    );
}

/// How often the audit thread in [`assert_no_remote_request_during`] polls its non-blocking
/// listener while waiting for either a connection or the shutdown signal -- short enough that
/// teardown never adds a perceptible delay, long enough not to spin.
const AUDIT_POLL_INTERVAL: Duration = Duration::from_millis(10);

/// Binds a fresh loopback listener, hands its URL to `run` (which spawns the real CLI subprocess
/// and returns its complete output), and proves no connection ever arrived while `run` was
/// executing.
///
/// Round-4 review finding: an earlier draft of this pass briefly generalized this function's
/// return type to a plain generic `T`, anticipating that Story 10's PTY-driven
/// `tab_completion_is_schema_free` would reuse it around a longer, interactive session. That test
/// was redesigned instead around a real, one-entry `start_scripted_loopback_server` target (so
/// the Tab-completion sentinel is target-provided rather than vacuous -- see
/// `plan/v1/6/stories/8b-p5-boundary-exclusion-witnesses.md` §6's own round-2 entry), and never
/// ended up calling this function at all. With both of this function's only two real callers
/// (`phase6_gate::txn_embedded_only`, `local_open_dispatch::bolt_is_rejected_before_io`) returning
/// `std::process::Output` specifically, the generic `T` was reverted back to the concrete type it
/// started as -- the audit logic itself never changed either way.
///
/// Phase 6 Slice 8, sub-slice 8b, Story 6 (promoted to this shared facade in Story 8, once a
/// second consumer needed the identical zero-remote-I/O proof rather than a second copy of this
/// hardened, concurrency-critical logic). Went through five review rounds in Story 6 to reach this
/// design; see `plan/v1/6/stories/8b-p4-remaining-canonical-rows-and-support-facade.md` §6 for the
/// full history of what was tried and rejected.
///
/// An empty scripted-server fixture ([`start_scripted_loopback_server`] called with `Vec::new()`)
/// cannot prove this on its own: with zero script entries its accept loop never runs at all, and
/// its fixed [`EXTRA_ACCEPT_WINDOW`] starts -- and can fully elapse, closing the listener -- before
/// the CLI subprocess has even been spawned by the caller, since the fixture's own thread starts
/// running the instant it's created, not synchronized with the subprocess's own lifetime. A later
/// stray connection attempt would then find nobody listening (connection refused, not accepted),
/// leaving `accepted == 0` vacuously true regardless of whether the CLI ever tried to connect.
///
/// The audit thread instead polls a non-blocking listener on [`AUDIT_POLL_INTERVAL`], stopping
/// only once an in-process `AtomicBool` shutdown flag (set by the caller thread, unconditionally,
/// after `run` has returned OR panicked) is observed with no connection ever accepted -- so
/// termination depends on nothing but this process's own flag and a bounded sleep, never on a
/// second network round trip. Any connection arriving before shutdown is itself proof of a
/// violation (nothing else is ever expected to dial this port), so the audit thread panics
/// immediately on `accept()` succeeding, without reading anything from the stream -- acceptance
/// alone is the proof, and reading a request body would only reintroduce an unbounded-teardown
/// risk from a slow or silent peer. After observing `shutdown`, one final non-blocking `accept()`
/// is attempted before returning: a connection that completed its TCP handshake between the
/// loop's most recent `WouldBlock` and this observation of `shutdown` is still sitting in the OS
/// accept backlog (a peer disconnecting afterward does not remove it) and must not be missed. Any
/// `accept()` error other than `WouldBlock` fails closed (panics) rather than being silently
/// treated the same as "no connection yet."
pub fn assert_no_remote_request_during<F>(run: F) -> std::process::Output
where
    F: FnOnce(&str) -> std::process::Output,
{
    fn poll_once(listener: &std::net::TcpListener) {
        match listener.accept() {
            Ok((stream, _)) => {
                drop(stream);
                panic!(
                    "a connection reached the audit listener while the rejection window was \
                     still open -- a real request was sent (acceptance alone is proof; no \
                     request body is read)"
                );
            }
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {}
            Err(error) => panic!(
                "the audit listener's accept() failed unexpectedly (not WouldBlock): {error}"
            ),
        }
    }

    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind audit listener");
    listener
        .set_nonblocking(true)
        .expect("set audit listener non-blocking");
    let addr = listener.local_addr().expect("read audit listener addr");
    let url = format!("http://{addr}");
    let shutdown = Arc::new(AtomicBool::new(false));
    let shutdown_thread = Arc::clone(&shutdown);
    let handle = std::thread::spawn(move || loop {
        poll_once(&listener);
        if shutdown_thread.load(Ordering::SeqCst) {
            poll_once(&listener);
            return;
        }
        std::thread::sleep(AUDIT_POLL_INTERVAL);
    });

    // If `run` itself panics (a genuinely failing assertion inside it), the audit thread must
    // still be released and joined unconditionally -- otherwise it would stay polling forever.
    // `catch_unwind` lets teardown run either way; the original panic (if any) is what ultimately
    // propagates below, never a teardown error.
    let run_outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| run(&url)));

    // Unconditionally signal shutdown, regardless of whether `run` panicked: the audit thread's
    // own bounded poll loop (not a second network round trip) is what guarantees this returns
    // promptly either way.
    shutdown.store(true, Ordering::SeqCst);
    let join_outcome = handle.join();

    match run_outcome {
        Err(panic_payload) => std::panic::resume_unwind(panic_payload),
        Ok(output) => {
            join_outcome.expect("audit thread observed an unexpected connection");
            output
        }
    }
}
