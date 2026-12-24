//! Real Grax R16 producer proof: embedded and HTTP generate identical frozen rows, execute the exact
//! two-correlated-anchor statement, and publish only after durable completion.
#![forbid(unsafe_code)]

use grax::{params, ResultCell, Value};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use graxbench::{
    build_index, create_db, edge_weight, intern, node_age, node_country, node_name, open_db,
    r16_anchors, r16_relationship_rows, Budget, R16_DESTINATION_START, R16_ROWS, R16_SEED,
    R16_SOURCE_START,
};
use serde_json::Value as Json;
use std::{
    io::{Read, Write},
    net::{TcpListener, TcpStream},
    path::{Path, PathBuf},
    process::{Child, Command, Output, Stdio},
    sync::atomic::{AtomicU64, Ordering},
    thread::JoinHandle,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

const FROZEN_STATEMENT: &str = "UNWIND $rows AS r MATCH (a:Person {key: r.s}) MATCH (b:Person {key: r.d}) CREATE (a)-[:KNOWS {weight: r.w}]->(b)";
const EXPECTED_STATEMENT_ID: &str = "r16.relationship_create.v1";
static NEXT: AtomicU64 = AtomicU64::new(0);

struct TempFile(PathBuf);

impl Drop for TempFile {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

struct ChildGuard(Child);

impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn temp_file(stem: &str, extension: &str) -> TempFile {
    let ordinal = NEXT.fetch_add(1, Ordering::Relaxed);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock")
        .as_nanos();
    TempFile(std::env::temp_dir().join(format!(
        "grax-r16-{stem}-{}-{nanos}-{ordinal}.{extension}",
        std::process::id()
    )))
}

fn budget() -> Budget {
    Budget {
        ceiling_mib: 2_048,
        cache_mib: 512,
    }
}

fn fixture(stem: &str) -> TemporaryCleanupAuthority {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve(&format!("grax-r16-{stem}"))
            .expect("reserve R16 database target"),
    );
    let database = OwnedTemporaryDatabase::create(&authority, |path| {
        Ok::<_, std::convert::Infallible>(create_db(
            path.to_str().expect("UTF-8 path"),
            budget(),
            graxbench::load_limits(1_000_000, 256),
        ))
    })
    .expect("create R16 database");
    let db = database.handle();
    let dict = intern(db);
    build_index(db, &dict);
    drop(database);
    authority
}

fn close_fixture(authority: TemporaryCleanupAuthority) {
    authority
        .checked_cleanup()
        .expect("close R16 database fixture");
}

fn embedded(db: &Path, report: &Path, ops: usize, batch: usize) -> Output {
    Command::new(env!("CARGO_BIN_EXE_grax-write"))
        .args([
            "--db",
            db.to_str().unwrap(),
            "--ops",
            &ops.to_string(),
            "--batch",
            &batch.to_string(),
            "--ceiling-mib",
            "2048",
            "--cache-mib",
            "512",
            "--legs",
            "relationship_create",
            "--out",
            report.to_str().unwrap(),
        ])
        .output()
        .expect("run embedded R16 producer")
}

fn embedded_mode(db: &Path, report: &Path, mode: &str, extra: &[&str]) -> Output {
    let mut command = Command::new(env!("CARGO_BIN_EXE_grax-write"));
    command
        .args([
            "--db",
            db.to_str().unwrap(),
            "--ops",
            "1000",
            "--batch",
            "1000",
            "--ceiling-mib",
            "2048",
            "--cache-mib",
            "512",
            "--legs",
            "relationship_create",
            "--out",
            report.to_str().unwrap(),
            mode,
        ])
        .args(extra)
        .output()
        .expect("run split embedded R16 producer")
}

fn python_runner() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../py/run_writes.py")
}

fn assert_report(path: &Path, transport: &str, db_path: &Path) -> Json {
    let raw = std::fs::read_to_string(path).expect("read R16 report");
    assert!(!raw.contains("UNWIND $rows"), "raw statement leaked");
    assert!(
        !raw.contains(db_path.to_str().unwrap()),
        "database path leaked"
    );
    assert!(!raw.to_ascii_lowercase().contains("password"));
    let report: Json = serde_json::from_str(&raw).expect("valid report JSON");
    assert_eq!(report["engine"], "grax");
    assert_eq!(report["transport"], transport);
    assert_eq!(report["batch"], R16_ROWS);
    let leg = &report["legs"]["relationship_create"];
    assert_eq!(leg["ops"], 1);
    assert_eq!(leg["rows_total"], R16_ROWS);
    for metric in [
        "wall_secs",
        "ops_per_sec",
        "mean_ms",
        "p50_ms",
        "p90_ms",
        "p99_ms",
        "max_ms",
    ] {
        assert!(
            leg[metric].as_f64().is_some_and(f64::is_finite),
            "nonfinite {metric}"
        );
    }
    assert!(
        (leg["ops_per_sec"].as_f64().unwrap() - 1.0 / leg["wall_secs"].as_f64().unwrap()).abs()
            < 1e-9
    );
    let producer = &leg["producer"];
    assert_eq!(producer["schema_version"], 1);
    assert_eq!(producer["statement_id"], EXPECTED_STATEMENT_ID);
    assert_eq!(producer["seed"], "0x5EED000000000016");
    assert_eq!(producer["source_start"], R16_SOURCE_START);
    assert_eq!(producer["destination_start"], R16_DESTINATION_START);
    assert_eq!(producer["anchors"], 2 * R16_ROWS);
    assert_eq!(producer["rows_per_statement"], R16_ROWS);
    assert_eq!(producer["statements"], 1);
    report
}

fn assert_durable_relationships(db_path: &Path) {
    let db = open_db(db_path.to_str().unwrap(), budget());
    let sess = db.session();
    for row in r16_relationship_rows(R16_ROWS) {
        let result = sess
            .run(
                &format!(
                    "MATCH (a:Person {{key: {}}})-[e:KNOWS]->(b:Person {{key: {}}}) RETURN e.weight AS weight",
                    row.source, row.destination
                ),
                params! {},
            )
            .expect("read durable R16 relationship");
        assert_eq!(
            result.rows.len(),
            1,
            "pair {} -> {}",
            row.source,
            row.destination
        );
        match &result.rows[0][0] {
            ResultCell::Value(Value::Int(actual)) => assert_eq!(*actual, row.weight),
            other => panic!("expected integer weight, got {other:?}"),
        }
    }
    for key in [
        R16_SOURCE_START,
        R16_SOURCE_START + R16_ROWS as u64 - 1,
        R16_DESTINATION_START,
        R16_DESTINATION_START + R16_ROWS as u64 - 1,
    ] {
        let result = sess
            .run(
                &format!("MATCH (n:Person {{key: {key}}}) RETURN n.name, n.age, n.country"),
                params! {},
            )
            .expect("read durable R16 anchor");
        assert_eq!(result.rows.len(), 1);
        match &result.rows[0][0] {
            ResultCell::Value(Value::Str(actual)) => assert_eq!(actual, &node_name(key)),
            other => panic!("expected anchor name, got {other:?}"),
        }
        match &result.rows[0][1] {
            ResultCell::Value(Value::Int(actual)) => {
                assert_eq!(*actual, node_age(R16_SEED, key));
            }
            other => panic!("expected anchor age, got {other:?}"),
        }
        match &result.rows[0][2] {
            ResultCell::Value(Value::Str(actual)) => {
                assert_eq!(actual, node_country(R16_SEED, key));
            }
            other => panic!("expected anchor country, got {other:?}"),
        }
    }
}

fn unused_port() -> u16 {
    let listener = TcpListener::bind(("127.0.0.1", 0)).expect("reserve port");
    listener.local_addr().unwrap().port()
}

fn start_server(db: &Path, port: u16) -> ChildGuard {
    let log = temp_file("server", "log");
    let child = Command::new(env!("CARGO_BIN_EXE_grax-serve"))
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
        ])
        .stdout(Stdio::null())
        .stderr(std::fs::File::create(&log.0).expect("create server log"))
        .spawn()
        .expect("spawn real HTTP server");
    let mut guard = ChildGuard(child);
    let deadline = Instant::now() + Duration::from_secs(20);
    while Instant::now() < deadline {
        if TcpStream::connect(("127.0.0.1", port)).is_ok() {
            return guard;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    let state = guard.0.try_wait();
    panic!(
        "real HTTP server did not bind; exit state (None is still running): {state:?}\nerror output:\n{}",
        String::from_utf8_lossy(&std::fs::read(&log.0).unwrap_or_default())
    );
}

fn fake_http_once(body: &'static str) -> (u16, JoinHandle<()>) {
    let listener = TcpListener::bind(("127.0.0.1", 0)).expect("bind fake HTTP server");
    let port = listener.local_addr().unwrap().port();
    let handle = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().expect("accept producer request");
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let mut request = Vec::new();
        let mut expected = None;
        while expected.is_none_or(|size| request.len() < size) {
            let mut chunk = [0_u8; 4096];
            let read = stream.read(&mut chunk).expect("read request");
            if read == 0 {
                break;
            }
            request.extend_from_slice(&chunk[..read]);
            if expected.is_none() {
                if let Some(header_end) = request.windows(4).position(|w| w == b"\r\n\r\n") {
                    let headers = String::from_utf8_lossy(&request[..header_end]);
                    let content_length = headers
                        .lines()
                        .find_map(|line| {
                            line.to_ascii_lowercase()
                                .strip_prefix("content-length:")
                                .map(str::trim)
                                .and_then(|value| value.parse::<usize>().ok())
                        })
                        .expect("content length");
                    expected = Some(header_end + 4 + content_length);
                }
            }
        }
        let response = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            body.len(), body
        );
        stream
            .write_all(response.as_bytes())
            .expect("write response");
    });
    (port, handle)
}

#[test]
fn rust_and_python_generators_match_every_frozen_value() {
    let python_dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("../py");
    let output = Command::new("python3")
        .current_dir(python_dir)
        .args([
            "-c",
            "import json,graxbench_spec as s; print(json.dumps({'anchors':s.r16_anchors(),'rows':s.r16_relationship_rows()}))",
        ])
        .output()
        .expect("run Python R16 generator");
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let actual: Json = serde_json::from_slice(&output.stdout).expect("Python generator JSON");
    let anchors = r16_anchors();
    assert_eq!(actual["anchors"].as_array().unwrap().len(), anchors.len());
    for (actual, expected) in actual["anchors"].as_array().unwrap().iter().zip(anchors) {
        assert_eq!(actual["key"], expected.key);
        assert_eq!(actual["name"], expected.name);
        assert_eq!(actual["age"], expected.age);
        assert_eq!(actual["country"], expected.country);
    }
    let rows = r16_relationship_rows(R16_ROWS);
    assert_eq!(actual["rows"].as_array().unwrap().len(), rows.len());
    for (actual, expected) in actual["rows"].as_array().unwrap().iter().zip(rows) {
        assert_eq!(actual["s"], expected.source);
        assert_eq!(actual["d"], expected.destination);
        assert_eq!(actual["w"], expected.weight);
        assert_eq!(expected.weight, edge_weight(R16_SEED, expected.source, 0));
    }
}

#[test]
fn real_embedded_and_http_producers_publish_one_sample_and_reopen_exactly() {
    let embedded_db = fixture("embedded");
    let embedded_db_path = embedded_db.path().expect("embedded database path");
    let embedded_report = temp_file("embedded-report", "json");
    let output = embedded(&embedded_db_path, &embedded_report.0, R16_ROWS, R16_ROWS);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let embedded_json = assert_report(&embedded_report.0, "embedded", &embedded_db_path);
    assert_durable_relationships(&embedded_db_path);

    let http_db = fixture("http");
    let http_db_path = http_db.path().expect("HTTP database path");
    let http_report = temp_file("http-report", "json");
    let port = unused_port();
    let server = start_server(&http_db_path, port);
    let output = Command::new("python3")
        .arg(python_runner())
        .args([
            "--engine",
            "http",
            "--host",
            "127.0.0.1",
            "--port",
            &port.to_string(),
            "--ops",
            "1000",
            "--batch",
            "1000",
            "--legs",
            "relationship_create",
            "--out",
            http_report.0.to_str().unwrap(),
        ])
        .output()
        .expect("run HTTP R16 producer");
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let http_json = assert_report(&http_report.0, "http", &http_db_path);
    assert_eq!(
        embedded_json["legs"]["relationship_create"]["producer"],
        http_json["legs"]["relationship_create"]["producer"]
    );
    drop(server);
    assert_durable_relationships(&http_db_path);
    close_fixture(http_db);
    close_fixture(embedded_db);
}

#[test]
fn real_split_modes_create_anchors_untimed_then_measure_after_reopen() {
    let embedded_db = fixture("embedded-split");
    let embedded_db_path = embedded_db.path().expect("embedded database path");
    let embedded_report = temp_file("embedded-split-report", "json");
    std::fs::write(&embedded_report.0, "stale").unwrap();
    let embedded_plan = temp_file("embedded-plan", "json");
    let setup = embedded_mode(
        &embedded_db_path,
        &embedded_report.0,
        "--r16-setup-only",
        &[
            "--r16-plan-out",
            embedded_plan.0.to_str().unwrap(),
            "--r16-run-id",
            "real-plan-test",
        ],
    );
    assert!(
        setup.status.success(),
        "{}",
        String::from_utf8_lossy(&setup.stderr)
    );
    assert!(!embedded_report.0.exists(), "setup published a sample");
    let embedded_plan_json: Json =
        serde_json::from_slice(&std::fs::read(&embedded_plan.0).unwrap()).unwrap();
    assert_eq!(embedded_plan_json["run_id"], "real-plan-test");
    assert_eq!(embedded_plan_json["cell"], "embedded");
    let measured = embedded_mode(
        &embedded_db_path,
        &embedded_report.0,
        "--r16-measure-only",
        &[],
    );
    assert!(
        measured.status.success(),
        "{}",
        String::from_utf8_lossy(&measured.stderr)
    );
    assert_report(&embedded_report.0, "embedded", &embedded_db_path);
    assert_durable_relationships(&embedded_db_path);

    let http_db = fixture("http-split");
    let http_db_path = http_db.path().expect("HTTP database path");
    let http_report = temp_file("http-split-report", "json");
    let port = unused_port();
    let server = start_server(&http_db_path, port);
    let base_args = [
        "--engine",
        "http",
        "--host",
        "127.0.0.1",
        "--port",
        &port.to_string(),
        "--ops",
        "1000",
        "--batch",
        "1000",
        "--legs",
        "relationship_create",
        "--out",
        http_report.0.to_str().unwrap(),
    ];
    std::fs::write(&http_report.0, "stale").unwrap();
    let setup = Command::new("python3")
        .arg(python_runner())
        .args(base_args)
        .arg("--r16-setup-only")
        .output()
        .expect("run split HTTP setup");
    assert!(
        setup.status.success(),
        "{}",
        String::from_utf8_lossy(&setup.stderr)
    );
    assert!(!http_report.0.exists(), "setup published a sample");
    let http_plan = temp_file("http-plan", "json");
    let plan_output = Command::new("python3")
        .arg(Path::new(env!("CARGO_MANIFEST_DIR")).join("../py/r16_plan_http.py"))
        .args([
            "--host",
            "127.0.0.1",
            "--port",
            &port.to_string(),
            "--run-id",
            "real-plan-test",
            "--out",
            http_plan.0.to_str().unwrap(),
        ])
        .output()
        .expect("capture real HTTP R16 plan");
    assert!(
        plan_output.status.success(),
        "{}",
        String::from_utf8_lossy(&plan_output.stderr)
    );
    let http_plan_json: Json =
        serde_json::from_slice(&std::fs::read(&http_plan.0).unwrap()).unwrap();
    assert_eq!(http_plan_json["run_id"], "real-plan-test");
    assert_eq!(http_plan_json["cell"], "http");
    assert_eq!(embedded_plan_json["plan"], http_plan_json["plan"]);
    for (cell, transport, path) in [
        ("embedded", "embedded", &embedded_plan.0),
        ("http", "http", &http_plan.0),
    ] {
        let validation = Command::new("python3")
            .current_dir(Path::new(env!("CARGO_MANIFEST_DIR")).join("../py"))
            .args([
                "-c",
                "import json,sys,r16_parity as p; p.plan(json.load(open(sys.argv[1])), 'real-plan-test', sys.argv[2], sys.argv[3])",
                path.to_str().unwrap(),
                cell,
                transport,
            ])
            .output()
            .expect("validate real R16 plan");
        assert!(
            validation.status.success(),
            "{cell}: {}",
            String::from_utf8_lossy(&validation.stderr)
        );
    }
    drop(server);

    let server = start_server(&http_db_path, port);
    let measured = Command::new("python3")
        .arg(python_runner())
        .args(base_args)
        .arg("--r16-measure-only")
        .output()
        .expect("run split HTTP measurement");
    assert!(
        measured.status.success(),
        "{}",
        String::from_utf8_lossy(&measured.stderr)
    );
    assert_report(&http_report.0, "http", &http_db_path);
    drop(server);
    let server = start_server(&http_db_path, port);
    let capture = temp_file("http-capture", "json");
    let captured = Command::new("python3")
        .arg(Path::new(env!("CARGO_MANIFEST_DIR")).join("../py/r16_capture.py"))
        .args([
            "--engine",
            "http",
            "--host",
            "127.0.0.1",
            "--port",
            &port.to_string(),
            "--run-id",
            "real-capture-test",
            "--cell",
            "http",
            "--out",
            capture.0.to_str().unwrap(),
        ])
        .output()
        .expect("run real post-reopen R16 capture");
    assert!(
        captured.status.success(),
        "{}",
        String::from_utf8_lossy(&captured.stderr)
    );
    let captured: Json = serde_json::from_slice(&std::fs::read(&capture.0).unwrap()).unwrap();
    assert_eq!(captured["count"], R16_ROWS);
    let expected = r16_relationship_rows(R16_ROWS)
        .into_iter()
        .map(|row| serde_json::json!([row.source, row.destination, row.weight]))
        .collect::<Vec<_>>();
    assert_eq!(captured["triples"], serde_json::json!(expected));
    drop(server);
    assert_durable_relationships(&http_db_path);
    close_fixture(http_db);
    close_fixture(embedded_db);
}

#[test]
fn failed_or_nonfrozen_attempts_remove_stale_output() {
    let missing_db = temp_file("missing", "db");
    let embedded_report = temp_file("embedded-stale", "json");
    std::fs::write(&embedded_report.0, "stale").unwrap();
    let failed = embedded(&missing_db.0, &embedded_report.0, R16_ROWS, R16_ROWS);
    assert!(!failed.status.success());
    assert!(!embedded_report.0.exists());

    let stale_plan = temp_file("embedded-stale-plan", "json");
    std::fs::write(&stale_plan.0, "stale").unwrap();
    let failed = embedded_mode(
        &missing_db.0,
        &embedded_report.0,
        "--r16-setup-only",
        &[
            "--r16-plan-out",
            stale_plan.0.to_str().unwrap(),
            "--r16-run-id",
            "failed-plan-test",
        ],
    );
    assert!(!failed.status.success());
    assert!(!stale_plan.0.exists(), "failed setup retained a stale plan");

    for (ops, batch) in [(999, 1000), (1000, 999)] {
        let report = temp_file("nonfrozen-stale", "json");
        std::fs::write(&report.0, "stale").unwrap();
        let rejected = embedded(&missing_db.0, &report.0, ops, batch);
        assert!(!rejected.status.success());
        assert!(!report.0.exists());
    }

    let malformed_report = temp_file("http-malformed-stale", "json");
    std::fs::write(&malformed_report.0, "stale").unwrap();
    let (port, server) = fake_http_once("{}");
    let malformed = Command::new("python3")
        .arg(python_runner())
        .args([
            "--engine",
            "http",
            "--port",
            &port.to_string(),
            "--ops",
            "1000",
            "--batch",
            "1000",
            "--legs",
            "relationship_create",
            "--out",
            malformed_report.0.to_str().unwrap(),
        ])
        .output()
        .expect("run against malformed HTTP success");
    server.join().expect("fake server");
    assert!(!malformed.status.success());
    assert!(!malformed_report.0.exists());

    let bolt_report = temp_file("bolt-stale", "json");
    std::fs::write(&bolt_report.0, "stale").unwrap();
    let bolt = Command::new("python3")
        .arg(python_runner())
        .args([
            "--engine",
            "bolt",
            "--legs",
            "relationship_create",
            "--out",
            bolt_report.0.to_str().unwrap(),
        ])
        .output()
        .expect("run excluded Bolt R16 producer");
    assert!(!bolt.status.success());
    assert!(!bolt_report.0.exists());
}

#[test]
fn shipped_producers_lock_the_exact_timed_statement() {
    let rust = std::fs::read_to_string(
        Path::new(env!("CARGO_MANIFEST_DIR")).join("src/bin/grax-write.rs"),
    )
    .unwrap();
    let python =
        std::fs::read_to_string(Path::new(env!("CARGO_MANIFEST_DIR")).join("../py/run_writes.py"))
            .unwrap();
    assert!(rust.contains(FROZEN_STATEMENT));
    assert!(python
        .contains("UNWIND $rows AS r MATCH (a:Person {key: r.s}) MATCH (b:Person {key: r.d})"));
    assert!(python.contains("CREATE (a)-[:KNOWS {weight: r.w}]->(b)"));
    assert!(!rust.contains("R16_SEED, row.destination"));
    assert!(!python.contains("edge_weight(R16_DESTINATION_START"));
}
