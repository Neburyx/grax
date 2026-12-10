//! Phase RESTORE, sub-slice S5 (SC8): the process-level `POST /query` proof.
//!
//! One test, two modes. Run normally it is the **parent**: the external HTTP client. It re-executes
//! this test binary as a **child** server process (selected by [`CHILD_DB_ENV`]) that starts the
//! production [`ExecutionService`] over a private on-disk database, binds the public
//! [`bind_listener`] on loopback port zero, and serves the public [`router`] through `axum::serve` on
//! that same retained listener — the composition `phase6_gate`'s `Phase6Server` uses in-thread.
//!
//! The parent drives an explicit write and an explicit read over a raw HTTP/1.1 socket, validates the
//! documented v2 JSON responses byte-for-byte and through the public decoder, requests a controlled
//! stop (listener drained and joined, public shutdown reaching `Stopped`, child exit 0), and only
//! after the child is reaped reopens the database and observes the written value again.
//!
//! A single function serves both modes so the focused selector stays fail-on-empty and the server
//! suite gains no always-passing child-entry test.

use std::collections::HashMap;
use std::io::{BufRead as _, BufReader, Read as _, Write as _};
use std::net::{SocketAddr, TcpStream};
use std::path::Path;
use std::process::{ChildStdin, Command, Stdio};
use std::sync::{mpsc, Arc, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use grax_server::{
    bind_listener, router, ExecutionService, HttpConfig, ServerConfig, ShutdownStatus,
};
use grax_testkit::{
    OwnedTemporaryDatabase, RunningTemporaryProcess, TemporaryCleanupAuthority,
    TemporaryDatabaseTarget, TemporaryProcessWaitTimeoutError,
};
use grax_wire::{
    decode_response, to_json, WireCell, WireEffectiveDeadline, WireExecutionMode,
    WireFramingPreference, WireQueryHandle, WireRequest, WireResponseBody, WIRE_VERSION,
};

const TEST_NAME: &str = "restore_post_query_process";
/// Present only in the child; its value is the database path the parent reserved.
const CHILD_DB_ENV: &str = "GRAX_RESTORE_S5_CHILD_DB";

const READY_TOKEN: &str = "GRAX_S5_READY";
const STOPPED_TOKEN: &str = "GRAX_S5_STOPPED";
const ERROR_TOKEN: &str = "GRAX_S5_ERROR";
const STOP_REQUEST: &str = "STOP";

const VALUE: &str = "restore-s5-persisted";
const WRITE_STATEMENT: &str = "CREATE (n:S5Probe {v: 'restore-s5-persisted'}) RETURN n.v AS v";
const READ_STATEMENT: &str = "MATCH (n:S5Probe) RETURN n.v AS v";

// Deadlock failsafes, not performance budgets: each phase normally takes well under a second. A
// trip means something never arrived, so find the cause rather than raising these.
const READY_DEADLINE: Duration = Duration::from_secs(30);
const SOCKET_TIMEOUT: Duration = Duration::from_secs(10);
const EXIT_DEADLINE: Duration = Duration::from_secs(30);

/// `ServerConfig::default()`'s 30 s deadline, admitted unclamped (`spec/wire-format.md`).
const EXPECTED_DEADLINE: WireEffectiveDeadline = WireEffectiveDeadline {
    timeout_ms: 30_000,
    clamped: false,
};

#[test]
fn restore_post_query_process() {
    match std::env::var_os(CHILD_DB_ENV) {
        Some(path) => child_main(Path::new(&path)),
        None => parent_main(),
    }
}

// ---- Child: the server process ------------------------------------------------------------------

#[derive(Clone, Copy, Debug)]
enum StopKind {
    Controlled,
    ParentGone,
}

/// Write one control token to stdout. The leading newline matters: under `--nocapture` libtest may
/// have left `test restore_post_query_process ... ` unterminated on the current line.
fn announce(token_line: &str) {
    let mut out = std::io::stdout().lock();
    let _ = write!(out, "\n{token_line}\n");
    let _ = out.flush();
}

fn child_main(path: &Path) {
    match child_serve(path) {
        Ok(()) => announce(STOPPED_TOKEN),
        Err(message) => {
            announce(&format!("{ERROR_TOKEN} {message}"));
            panic!("{message}");
        }
    }
}

fn child_serve(path: &Path) -> Result<(), String> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|e| format!("build the current-thread runtime: {e}"))?;
    let db = grax::Database::create(path).map_err(|e| format!("create the database: {e}"))?;
    let service = ExecutionService::start(db, ServerConfig::default())
        .map_err(|e| format!("start the execution service: {e}"))?;

    // Once the service exists every outcome below runs the public shutdown before reporting.
    let served = runtime.block_on(serve(Arc::clone(&service)));
    let shutdown = match runtime.block_on(grax_server::shutdown(service)) {
        Err(join_error) => Err(format!("the shutdown task failed: {join_error}")),
        Ok(report)
            if report.status() != ShutdownStatus::Stopped || report.failed_step().is_some() =>
        {
            Err(format!(
                "service shutdown did not reach Stopped: status={:?} failed_step={:?} barriers={:?}",
                report.status(),
                report.failed_step(),
                report.barrier_steps()
            ))
        }
        Ok(_) => Ok(()),
    };

    match (served, shutdown) {
        (Ok(StopKind::Controlled), Ok(())) => Ok(()),
        (Ok(StopKind::ParentGone), Ok(())) => {
            Err("stdin closed without a STOP request; not a controlled stop".to_owned())
        }
        (Ok(_), Err(shutdown)) => Err(shutdown),
        (Err(serve), Ok(())) => Err(serve),
        (Err(serve), Err(shutdown)) => Err(format!("{serve}; additionally {shutdown}")),
    }
}

async fn serve(service: Arc<ExecutionService>) -> Result<StopKind, String> {
    let cfg = HttpConfig::default();
    let (listener, addr) = bind_listener(&cfg)
        .await
        .map_err(|e| format!("bind_listener: {e}"))?;
    let local = listener
        .local_addr()
        .map_err(|e| format!("local_addr of the bound listener: {e}"))?;
    if local != addr {
        return Err(format!(
            "bind_listener returned {addr} but the listener is bound to {local}"
        ));
    }

    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<StopKind>();
    std::thread::Builder::new()
        .name("restore-s5-stop-reader".to_owned())
        .spawn(move || {
            let _ = stop_tx.send(read_stop_request());
        })
        .map_err(|e| format!("spawn the stdin stop reader: {e}"))?;

    // Readiness only after a successful bind, naming the retained listener's own address.
    announce(&format!(
        "{READY_TOKEN} pid={} addr={addr}",
        std::process::id()
    ));

    let observed = Arc::new(Mutex::new(None));
    let observed_in_signal = Arc::clone(&observed);
    axum::serve(listener, router(service, cfg.max_response_bytes))
        .with_graceful_shutdown(async move {
            let kind = stop_rx.await.unwrap_or(StopKind::ParentGone);
            *observed_in_signal.lock().expect("stop slot") = Some(kind);
        })
        .await
        .map_err(|e| format!("axum::serve: {e}"))?;

    let kind = observed.lock().expect("stop slot").take();
    kind.ok_or_else(|| "axum::serve returned without a stop request".to_owned())
}

/// Blocks on stdin until the parent's stop request. EOF or a read error first means the parent is
/// gone, which still stops serving but is never counted as the controlled stop.
fn read_stop_request() -> StopKind {
    for line in std::io::stdin().lock().lines() {
        match line {
            Ok(line) if line.trim() == STOP_REQUEST => return StopKind::Controlled,
            Ok(_) => continue,
            Err(_) => break,
        }
    }
    StopKind::ParentGone
}

// ---- Parent: the external client ----------------------------------------------------------------

struct ChildServer {
    running: Option<RunningTemporaryProcess>,
    pid: u32,
    stdin: Option<ChildStdin>,
    stdout_lines: mpsc::Receiver<String>,
    stdout_reader: Option<JoinHandle<()>>,
    stderr_reader: Option<JoinHandle<String>>,
}

impl ChildServer {
    fn spawn(authority: &TemporaryCleanupAuthority) -> ChildServer {
        let exe = std::env::current_exe().expect("locate the test executable");
        let mut pipes = None;
        let running = RunningTemporaryProcess::spawn(authority, |path| {
            let mut command = Command::new(&exe);
            command
                .args(["--exact", TEST_NAME, "--nocapture", "--test-threads=1"])
                .env(CHILD_DB_ENV, path)
                // A panicking child would otherwise symbolize a backtrace by scanning the large
                // build directory (see `src/phase5_gate.rs` `PanicHookChildBinary`).
                .env("RUST_BACKTRACE", "0")
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped());
            for (key, _) in std::env::vars_os() {
                let key_lossy = key.to_string_lossy();
                if key_lossy == "NEXTEST"
                    || key_lossy.starts_with("NEXTEST_")
                    || key_lossy.starts_with("__NEXTEST_")
                {
                    command.env_remove(key);
                }
            }
            let mut child = command.spawn()?;
            pipes = Some((
                child.id(),
                child.stdin.take(),
                child.stdout.take(),
                child.stderr.take(),
            ));
            Ok::<_, std::io::Error>(child)
        })
        .unwrap_or_else(|e| panic!("spawn the child server process: {e}"));

        let (pid, stdin, stdout, stderr) = pipes.expect("the spawn closure ran");
        let stdout = stdout.expect("child stdout is piped");
        let stderr = stderr.expect("child stderr is piped");
        let (line_tx, stdout_lines) = mpsc::channel();
        let stdout_reader = std::thread::spawn(move || {
            for line in BufReader::new(stdout).lines() {
                let Ok(line) = line else { break };
                if line_tx.send(line).is_err() {
                    break;
                }
            }
        });
        // Drained continuously so a full pipe can never stall the child.
        let stderr_reader = std::thread::spawn(move || {
            let mut text = String::new();
            let _ = BufReader::new(stderr).read_to_string(&mut text);
            text
        });

        ChildServer {
            running: Some(running),
            pid,
            stdin,
            stdout_lines,
            stdout_reader: Some(stdout_reader),
            stderr_reader: Some(stderr_reader),
        }
    }

    /// Forced cleanup is only ever a failure path: kill, reap, and panic with the child's stderr.
    fn fail(&mut self, message: &str) -> ! {
        drop(self.stdin.take());
        let (status, stderr) = match self.running.take().map(|running| running.kill_and_wait()) {
            Some(Ok(terminated)) => (format!("{:?}", terminated.status()), self.join_readers()),
            // A child that survived the kill still holds its pipes, so joining the readers would
            // block until the runner's own termination; report without them.
            Some(Err(e)) => (
                format!("kill failed: {e:?}"),
                "<unavailable: the child may still hold its pipes>".to_owned(),
            ),
            None => ("already reaped".to_owned(), self.join_readers()),
        };
        panic!("{message}\nchild status after forced cleanup: {status}\nchild stderr:\n{stderr}");
    }

    fn join_readers(&mut self) -> String {
        if let Some(reader) = self.stdout_reader.take() {
            let _ = reader.join();
        }
        self.stderr_reader
            .take()
            .map(|reader| reader.join().unwrap_or_default())
            .unwrap_or_default()
    }

    /// The announced endpoint, read from the control channel after the child's bind succeeded.
    fn wait_ready(&mut self) -> (u32, SocketAddr) {
        let deadline = Instant::now() + READY_DEADLINE;
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            let line = match self.stdout_lines.recv_timeout(remaining) {
                Ok(line) => line,
                Err(mpsc::RecvTimeoutError::Timeout) => {
                    self.fail("the child did not announce readiness before the failsafe deadline")
                }
                Err(mpsc::RecvTimeoutError::Disconnected) => {
                    self.fail("the child closed stdout before announcing readiness")
                }
            };
            if let Some(at) = line.find(ERROR_TOKEN) {
                let message = format!("the child reported a startup failure: {}", &line[at..]);
                self.fail(&message);
            }
            if let Some(at) = line.find(READY_TOKEN) {
                match parse_ready(&line[at + READY_TOKEN.len()..]) {
                    Some(ready) => return ready,
                    None => {
                        let message = format!("malformed readiness line: {line:?}");
                        self.fail(&message);
                    }
                }
            }
        }
    }

    /// The controlled stop: request it, then require a reaped exit with status 0 and the child's
    /// own confirmation that the listener drained and the service reached `Stopped`.
    fn stop(mut self) -> TemporaryCleanupAuthority {
        let mut stdin = self.stdin.take().expect("child stdin is piped");
        if let Err(e) = writeln!(stdin, "{STOP_REQUEST}").and_then(|()| stdin.flush()) {
            let message = format!("send the stop request: {e}");
            self.fail(&message);
        }
        drop(stdin);

        let running = self.running.take().expect("the child is still owned");
        let terminated = match running.wait_timeout(EXIT_DEADLINE) {
            Ok(terminated) => terminated,
            Err(TemporaryProcessWaitTimeoutError::TimedOut(running)) => {
                self.running = Some(running);
                self.fail("the child did not exit before the failsafe deadline after STOP")
            }
            Err(TemporaryProcessWaitTimeoutError::Wait(error)) => {
                let message = format!("wait for the child: {}", error.source());
                self.running = Some(error.into_running());
                self.fail(&message)
            }
        };

        let stderr = self.join_readers();
        let remaining: Vec<String> = self.stdout_lines.try_iter().collect();
        assert!(
            terminated.status().success(),
            "the child must exit 0 after a controlled stop, got {:?}\nstdout tail: {remaining:?}\n\
             child stderr:\n{stderr}",
            terminated.status()
        );
        assert!(
            remaining.iter().any(|line| line.contains(STOPPED_TOKEN)),
            "the child exited 0 without confirming its drain and Stopped shutdown; stdout tail: \
             {remaining:?}"
        );
        terminated.into_authority()
    }
}

fn parse_ready(rest: &str) -> Option<(u32, SocketAddr)> {
    let mut pid = None;
    let mut addr = None;
    for field in rest.split_whitespace() {
        if let Some(value) = field.strip_prefix("pid=") {
            pid = value.parse().ok();
        } else if let Some(value) = field.strip_prefix("addr=") {
            addr = value.parse().ok();
        }
    }
    Some((pid?, addr?))
}

fn parent_main() {
    assert_eq!(WIRE_VERSION.0, 2, "SC8 validates the v2 wire contract");
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("restore-s5")
            .expect("reserve the private database target"),
    );

    let mut child = ChildServer::spawn(&authority);
    let (announced_pid, addr) = child.wait_ready();
    let spawned_pid = child.pid;

    // Any client-side failure terminates the child before the panic propagates, so a forced
    // termination is reported as the failure it is rather than left to a destructor.
    let client = std::panic::catch_unwind(|| {
        assert_eq!(
            announced_pid, spawned_pid,
            "the endpoint must be announced by the spawned child itself"
        );
        assert!(
            addr.ip().is_loopback() && addr.port() != 0,
            "the announced endpoint must be an OS-assigned loopback port, got {addr}"
        );
        let write = query_request(WRITE_STATEMENT, WireExecutionMode::Write);
        check_response(&post_query(addr, &write), &write, "write");
        let read = query_request(READ_STATEMENT, WireExecutionMode::Read);
        check_response(&post_query(addr, &read), &read, "rows");
    });
    if let Err(payload) = client {
        let message = payload
            .downcast_ref::<String>()
            .map(String::as_str)
            .or_else(|| payload.downcast_ref::<&str>().copied())
            .unwrap_or("non-string panic payload");
        let message = format!("client phase failed: {message}");
        child.fail(&message);
    }

    // Reopen only from the reaped terminal: the child was the database's sole owner until now.
    let authority = child.stop();
    let reopened = OwnedTemporaryDatabase::create(&authority, |path| grax::Database::open(path))
        .expect("reopen the database the child created");
    let result = reopened
        .handle()
        .session()
        .run(READ_STATEMENT, HashMap::new())
        .expect("read the persisted value after reopen");
    assert_eq!(result.columns, vec!["v".to_owned()]);
    // `ResultCell` has no `PartialEq`, so the one expected cell is matched structurally.
    let persisted = matches!(
        result.rows.as_slice(),
        [row] if matches!(
            row.as_slice(),
            [grax::ResultCell::Value(grax::Value::Str(value))] if value == VALUE
        )
    );
    assert!(
        persisted,
        "the value written over HTTP must persist across the server process's exit, got {:?}",
        result.rows
    );
    reopened
        .close()
        .expect("close the reopened database")
        .checked_cleanup()
        .expect("clean up the private database target");
}

fn query_request(statement: &str, mode: WireExecutionMode) -> WireRequest {
    let mut bytes = [0u8; 16];
    getrandom::getrandom(&mut bytes).expect("draw a query handle from the OS CSPRNG");
    WireRequest {
        query_handle: WireQueryHandle::from_bytes(bytes),
        requested_deadline: None,
        statement: statement.to_owned(),
        params: Default::default(),
        mode,
        framing: WireFramingPreference::Json,
        format_version: WIRE_VERSION,
    }
}

struct HttpReply {
    status_line: String,
    /// Header names lowercased.
    headers: Vec<(String, String)>,
    body: Vec<u8>,
}

impl HttpReply {
    fn header_values(&self, name: &str) -> Vec<&str> {
        self.headers
            .iter()
            .filter(|(n, _)| n == name)
            .map(|(_, v)| v.as_str())
            .collect()
    }
}

/// One `POST /query` over a fresh loopback connection. No retry: the child announced the endpoint
/// only after its listener was bound, so the first connect must succeed.
fn post_query(addr: SocketAddr, request: &WireRequest) -> HttpReply {
    let body = to_json(request).expect("encode the request");
    let mut stream = TcpStream::connect(addr)
        .unwrap_or_else(|e| panic!("connect to the announced endpoint {addr}: {e}"));
    stream
        .set_read_timeout(Some(SOCKET_TIMEOUT))
        .expect("set the read timeout");
    stream
        .set_write_timeout(Some(SOCKET_TIMEOUT))
        .expect("set the write timeout");
    write!(
        stream,
        "POST /query HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\n\
         Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )
    .expect("send the request");
    stream.flush().expect("flush the request");

    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).expect("read the response");
    let split = raw
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .unwrap_or_else(|| panic!("response has no header terminator: {raw:?}"));
    let head = std::str::from_utf8(&raw[..split]).expect("response head is UTF-8");
    let mut lines = head.split("\r\n");
    let status_line = lines.next().unwrap_or_default().to_owned();
    let headers = lines
        .map(|line| {
            let (name, value) = line
                .split_once(':')
                .unwrap_or_else(|| panic!("malformed response header {line:?}"));
            (name.trim().to_ascii_lowercase(), value.trim().to_owned())
        })
        .collect();
    HttpReply {
        status_line,
        headers,
        body: raw[split + 4..].to_vec(),
    }
}

/// The documented buffered JSON response (`spec/wire-format.md`), checked as exact bytes and then
/// through the public strict decoder.
fn check_response(reply: &HttpReply, request: &WireRequest, kind: &str) {
    let body_text = String::from_utf8_lossy(&reply.body);
    assert_eq!(
        reply.status_line, "HTTP/1.1 200 OK",
        "{kind}: unexpected status; body: {body_text}"
    );
    assert_eq!(
        reply.header_values("content-type"),
        vec!["application/json"],
        "{kind}: exactly one JSON content type"
    );
    assert!(
        reply.header_values("transfer-encoding").is_empty(),
        "{kind}: the buffered JSON response must not be chunked"
    );
    assert_eq!(
        reply.header_values("content-length"),
        vec![reply.body.len().to_string().as_str()],
        "{kind}: Content-Length must frame the whole body"
    );

    let handle = request.query_handle.as_str();
    let expected = format!(
        r#"{{"format_version":{version},"handle":"{handle}","effective_deadline":{{"timeout_ms":30000,"clamped":false}},"body":{{"kind":"{kind}","columns":["v"],"rows":[["{VALUE}"]],"stats":{{"rows_returned":1}}}}}}"#,
        version = WIRE_VERSION.0
    );
    assert_eq!(body_text, expected, "{kind}: documented response bytes");

    let response = decode_response(&reply.body).expect("strict decode of the response");
    assert_eq!(response.format_version, WIRE_VERSION);
    assert_eq!(response.handle.as_ref(), Some(&request.query_handle));
    assert_eq!(response.effective_deadline, Some(EXPECTED_DEADLINE));
    let (columns, rows, stats) = match (kind, response.body) {
        (
            "write",
            WireResponseBody::Write {
                columns,
                rows,
                stats,
            },
        )
        | (
            "rows",
            WireResponseBody::Rows {
                columns,
                rows,
                stats,
            },
        ) => (columns, rows, stats),
        (_, other) => {
            panic!("{kind}: wrong response body (a committed fallback included): {other:?}")
        }
    };
    assert_eq!(columns, vec!["v".to_owned()]);
    assert_eq!(rows.len(), 1, "{kind}: one row");
    assert_eq!(rows, vec![vec![WireCell::Str(VALUE.to_owned())]]);
    assert_eq!(stats.rows_returned, 1, "{kind}: stats.rows_returned");
}
