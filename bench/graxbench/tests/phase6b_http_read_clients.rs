//! Regression coverage for the benchmark clients' strict v2 buffered-read boundary.
#![forbid(unsafe_code)]

use grax_testkit::{
    OwnedTemporaryDatabase, RunningTemporaryProcess, TemporaryCleanupAuthority,
    TemporaryDatabaseTarget,
};
use graxbench::{build_index, create_db, intern, load_bulk, load_limits, Budget, EdgeOrder, Spec};
use std::{
    convert::Infallible,
    net::{TcpListener, TcpStream},
    path::{Path, PathBuf},
    process::{Command, Stdio},
    sync::atomic::{AtomicU64, Ordering},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

static NEXT: AtomicU64 = AtomicU64::new(0);

struct TempFile(PathBuf);

impl Drop for TempFile {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

fn temp_file(stem: &str, extension: &str) -> TempFile {
    let ordinal = NEXT.fetch_add(1, Ordering::Relaxed);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock")
        .as_nanos();
    TempFile(std::env::temp_dir().join(format!(
        "grax-http-read-{stem}-{}-{nanos}-{ordinal}.{extension}",
        std::process::id()
    )))
}

fn python_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../py")
}

fn fixture() -> TemporaryCleanupAuthority {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("grax-http-read-fixture").unwrap(),
    );
    let database = OwnedTemporaryDatabase::create(&authority, |path| {
        Ok::<_, Infallible>(create_db(
            path.to_str().expect("UTF-8 path"),
            Budget {
                ceiling_mib: 2_048,
                cache_mib: 512,
            },
            load_limits(1_000_000, 256),
        ))
    })
    .unwrap();
    let dict = intern(database.handle());
    load_bulk(
        database.handle(),
        &dict,
        &Spec::new(2_000, 1),
        2_000,
        2_000,
        false,
        EdgeOrder::AsWritten,
    );
    build_index(database.handle(), &dict);
    drop(database);
    authority
}

fn unused_port() -> u16 {
    let listener = TcpListener::bind(("127.0.0.1", 0)).expect("reserve port");
    listener.local_addr().unwrap().port()
}

fn start_server(authority: &TemporaryCleanupAuthority, port: u16) -> RunningTemporaryProcess {
    let log = temp_file("server", "log");
    let server = RunningTemporaryProcess::spawn(authority, |db| {
        Command::new(env!("CARGO_BIN_EXE_grax-serve"))
            .args([
                "--db",
                db.to_str().unwrap(),
                "--port",
                &port.to_string(),
                "--ceiling-mib",
                "2048",
                "--cache-mib",
                "512",
                "--read-concurrency",
                "2",
                "--max-inflight-reads",
                "8192",
            ])
            .stdout(Stdio::null())
            .stderr(std::fs::File::create(&log.0).expect("create server log"))
            .spawn()
    })
    .expect("spawn real HTTP server");
    let deadline = Instant::now() + Duration::from_secs(20);
    while Instant::now() < deadline {
        if TcpStream::connect(("127.0.0.1", port)).is_ok() {
            return server;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    let state = match server.wait_timeout(Duration::ZERO) {
        Ok(exited) => format!("exited: {}", exited.status()),
        Err(error) => format!("not exited: {error}"),
    };
    panic!(
        "real HTTP server did not bind; {state}\nerror output:\n{}",
        String::from_utf8_lossy(&std::fs::read(&log.0).unwrap_or_default())
    );
}

#[test]
fn canonical_timed_read_client_succeeds_against_real_v2_server() {
    let authority = fixture();
    let report = temp_file("report", "json");
    let port = unused_port();
    let server = start_server(&authority, port);
    let output = Command::new("python3")
        .arg(python_dir().join("run_http.py"))
        .args([
            "--port",
            &port.to_string(),
            "--nodes",
            "2000",
            "--ops",
            "2000",
            "--threads",
            "1",
            "--deadline-ms",
            "300000",
            "--workloads",
            "point_lookup",
            "--out",
            report.0.to_str().unwrap(),
        ])
        .output()
        .expect("run canonical HTTP read client");
    assert!(
        output.status.success(),
        "HTTP read failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let result: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&report.0).unwrap()).unwrap();
    assert_eq!(result["workloads"]["point_lookup"]["ops"], 2000);
    assert_eq!(result["workloads"]["point_lookup"]["rows_total"], 2000);

    let invalid = Command::new("python3")
        .arg(python_dir().join("run_http.py"))
        .args([
            "--port",
            &port.to_string(),
            "--nodes",
            "2000",
            "--ops",
            "1",
            "--threads",
            "1",
            "--deadline-ms",
            "0",
            "--workloads",
            "point_lookup",
        ])
        .output()
        .expect("run invalid-deadline HTTP read client");
    assert!(!invalid.status.success(), "zero deadline was accepted");

    let terminated = server
        .kill_and_wait()
        .expect("stop and reap real HTTP server");
    let cleanup = terminated.into_authority();
    cleanup.checked_cleanup().unwrap();
}

const HELPER_PROBE: &str = r#"
import base64, json, sys
sys.path.insert(0, sys.argv[1])
import grax_http_v2

class Response:
    status = 200
    def __init__(self, raw): self.raw = raw
    def read(self): return self.raw

class Connection:
    def __init__(self, case): self.case, self.handles, self.deadlines = case, [], []
    def request(self, method, path, body, headers):
        request = json.loads(body)
        assert method == "POST" and path == "/query"
        assert set(request) == {"query_handle", "requested_deadline", "statement", "params",
                                "mode", "framing", "format_version"}
        handle = request["query_handle"]
        assert len(handle) == 22 and "=" not in handle
        assert len(base64.urlsafe_b64decode(handle + "==")) == 16
        explicit = self.case.startswith("explicit_")
        expected = {"timeout_ms": 300000} if explicit else None
        assert request["requested_deadline"] == expected
        assert request["mode"] == "read" and request["framing"] == "json"
        assert request["format_version"] == 2
        self.handles.append(handle)
        self.deadlines.append(request["requested_deadline"])
    def getresponse(self):
        handle = self.handles[-1]
        requested = self.deadlines[-1]
        timeout_ms = 30000 if requested is None else requested["timeout_ms"]
        deadline = {"timeout_ms": timeout_ms, "clamped": False}
        body = {"kind": "rows", "columns": ["n"], "rows": [[1]],
                "stats": {"rows_returned": 1}}
        document = {"format_version": 2, "handle": handle,
                    "effective_deadline": deadline, "body": body}
        if self.case == "handle": document["handle"] = "AAAAAAAAAAAAAAAAAAAAAA"
        if self.case == "deadline": document["effective_deadline"] = {"timeout_ms": 0,
                                                                        "clamped": False}
        if self.case == "explicit_mismatch": document["effective_deadline"]["timeout_ms"] -= 1
        if self.case == "explicit_clamped": document["effective_deadline"]["clamped"] = True
        if self.case == "body": document["body"].pop("columns")
        if self.case == "column": document["body"]["columns"] = [1]
        if self.case == "row": document["body"]["rows"] = [1]
        if self.case == "alignment": document["body"]["rows"] = [[]]
        if self.case == "stats": document["body"]["stats"]["rows_returned"] = 2
        return Response(json.dumps(document).encode())

connection = Connection(sys.argv[2])
if sys.argv[2] == "explicit_bool":
    grax_http_v2.read(connection, "RETURN 1", requested_deadline_ms=True)
elif sys.argv[2] == "explicit_zero":
    grax_http_v2.read(connection, "RETURN 1", requested_deadline_ms=0)
elif sys.argv[2] == "explicit_string":
    grax_http_v2.read(connection, "RETURN 1", requested_deadline_ms="300000")
elif sys.argv[2].startswith("explicit_"):
    grax_http_v2.read(connection, "RETURN 1", requested_deadline_ms=300000)
else:
    grax_http_v2.read(connection, "RETURN 1")
    grax_http_v2.read(connection, "RETURN 1")
    assert connection.handles[0] != connection.handles[1]
"#;

fn helper_probe(case: &str) -> std::process::Output {
    Command::new("python3")
        .args(["-c", HELPER_PROBE, python_dir().to_str().unwrap(), case])
        .output()
        .expect("probe shared v2 helper")
}

const RUNNER_FAILURE_PROBE: &str = r#"
import sys, threading
sys.path.insert(0, sys.argv[1])
import runner

counter = [0]
lock = threading.Lock()

def execute(_statement, _params):
    with lock:
        call = counter[0]
        counter[0] += 1
    if call == 25:
        raise RuntimeError("synthetic measured-request failure")
    return 1

try:
    runner.run_workload(execute, "point_lookup", "grax_literal", list(range(100)), 4)
except RuntimeError as error:
    assert str(error) == "measured workload worker failed"
    assert isinstance(error.__cause__, RuntimeError)
else:
    raise AssertionError("a measured worker failure returned a partial successful report")
"#;

#[test]
fn shared_helper_emits_fresh_canonical_handles_and_rejects_bad_successes() {
    let valid = helper_probe("valid");
    assert!(
        valid.status.success(),
        "valid envelope rejected: {}",
        String::from_utf8_lossy(&valid.stderr)
    );
    let explicit = helper_probe("explicit_valid");
    assert!(
        explicit.status.success(),
        "explicit deadline rejected: {}",
        String::from_utf8_lossy(&explicit.stderr)
    );
    for case in [
        "handle",
        "deadline",
        "body",
        "column",
        "row",
        "alignment",
        "stats",
        "explicit_mismatch",
        "explicit_clamped",
        "explicit_bool",
        "explicit_zero",
        "explicit_string",
    ] {
        let invalid = helper_probe(case);
        assert!(!invalid.status.success(), "{case} response was accepted");
    }
}

#[test]
fn multithreaded_measured_request_failure_is_fatal() {
    let output = Command::new("python3")
        .args(["-c", RUNNER_FAILURE_PROBE, python_dir().to_str().unwrap()])
        .output()
        .expect("probe multithreaded runner failure");
    assert!(
        output.status.success(),
        "runner accepted a partial report: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn both_canonical_read_consumers_are_wired_only_through_shared_helper() {
    for name in ["run_http.py", "parity.py"] {
        let source = std::fs::read_to_string(python_dir().join(name)).unwrap();
        assert!(source.contains("import grax_http_v2"), "{name}");
        assert!(source.contains("grax_http_v2.read("), "{name}");
        assert!(
            !source.contains(".request("),
            "{name} bypasses shared helper"
        );
    }
    let timed = std::fs::read_to_string(python_dir().join("run_http.py")).unwrap();
    assert!(timed.contains("deadline = extra.get(\"deadline_ms\")"));
    assert!(timed.contains("requested_deadline_ms=deadline_ms"));
    let parity = std::fs::read_to_string(python_dir().join("parity.py")).unwrap();
    assert!(parity.contains("PARITY_DEADLINE_MS = 300_000"));
    assert!(parity.contains("requested_deadline_ms=PARITY_DEADLINE_MS"));

    let orchestrator =
        std::fs::read_to_string(Path::new(env!("CARGO_MANIFEST_DIR")).join("../run-all.sh"))
            .unwrap();
    assert!(orchestrator.contains("--read-concurrency 16 --max-inflight-reads 8192"));
    assert!(orchestrator.contains("--deadline-ms 300000"));
}
