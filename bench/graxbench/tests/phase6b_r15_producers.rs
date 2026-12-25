//! Real producer proof for Phase 6b R15: the embedded binary and HTTP client execute the exact
//! update-unwind shape, publish matching bounded descriptors, and durably update real indexed data.
#![forbid(unsafe_code)]

use grax::{params, CancellationToken, ResultCell, Value};
use grax_core::StatementOutcome;
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use graxbench::{
    build_index, create_db, intern, load_bulk, load_limits, open_db, query_keys, Budget, EdgeOrder,
    Spec,
};
use serde_json::Value as Json;
use std::{
    collections::BTreeMap,
    io::{Read, Write},
    net::{TcpListener, TcpStream},
    path::{Path, PathBuf},
    process::{Child, Command, Output, Stdio},
    sync::atomic::{AtomicU64, Ordering},
    thread::JoinHandle,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

const NODES: u64 = 2_000;
const OPS: usize = 1_000;
const EXPECTED_STATEMENT_ID: &str = "r15.update_unwind.v1";
const FROZEN_STATEMENT: &str = "UNWIND $rows AS r MATCH (n:Person {key: r.key}) SET n.age = r.age";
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
        "grax-r15-{stem}-{}-{nanos}-{ordinal}.{extension}",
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
        TemporaryDatabaseTarget::reserve(&format!("grax-r15-{stem}"))
            .expect("reserve R15 database target"),
    );
    let spec = Spec::new(NODES, 1);
    let database = OwnedTemporaryDatabase::create(&authority, |path| {
        Ok::<_, std::convert::Infallible>(create_db(
            path.to_str().expect("UTF-8 path"),
            budget(),
            load_limits(1_000_000, 256),
        ))
    })
    .expect("create R15 database");
    let db = database.handle();
    let dict = intern(db);
    load_bulk(db, &dict, &spec, 2_000, 2_000, false, EdgeOrder::AsWritten);
    build_index(db, &dict);
    assert_frozen_plan(db);
    drop(database);
    authority
}

fn close_fixture(authority: TemporaryCleanupAuthority) {
    authority
        .checked_cleanup()
        .expect("close R15 database fixture");
}

fn frozen_rows() -> Value {
    Value::List(
        query_keys(&Spec::new(NODES, 1), 3, OPS)
            .into_iter()
            .enumerate()
            .map(|(index, key)| {
                Value::Map(BTreeMap::from([
                    ("age".to_owned(), Value::Int((20 + index % 60) as i64)),
                    ("key".to_owned(), Value::Int(key as i64)),
                ]))
            })
            .collect(),
    )
}

fn plan_names(nodes: &[grax_core::PublicPlanNode], names: &mut Vec<String>) {
    for node in nodes {
        names.push(node.name.clone());
        plan_names(&node.children, names);
    }
}

fn find_plan<'a>(
    nodes: &'a [grax_core::PublicPlanNode],
    name: &str,
) -> Option<&'a grax_core::PublicPlanNode> {
    nodes.iter().find_map(|node| {
        (node.name == name)
            .then_some(node)
            .or_else(|| find_plan(&node.children, name))
    })
}

fn assert_frozen_plan(db: &grax::Database) {
    let explain = db
        .session()
        .run_statement_controlled(
            &format!("EXPLAIN {FROZEN_STATEMENT}"),
            params! { "rows" => frozen_rows() },
            &CancellationToken::new(),
            None,
        )
        .expect("frozen producer must plan");
    let StatementOutcome::Plan { plan } = explain else {
        panic!("EXPLAIN must return a plan")
    };
    let mut names = Vec::new();
    plan_names(&plan.segments, &mut names);
    assert!(names.iter().any(|name| name == "ApplyUnwind"), "{names:?}");
    assert!(names.iter().any(|name| name == "ApplySeek"), "{names:?}");
    assert!(!names.iter().any(|name| name == "Unsupported"), "{names:?}");
    assert!(
        !names.iter().any(|name| name == "AllNodesScan"),
        "{names:?}"
    );
    let seek = find_plan(&plan.segments, "ApplySeek").expect("correlated seek");
    assert!(
        seek.args
            .iter()
            .any(|arg| { arg.name == "applied_kind" && arg.value == "\"IndexSeekScan\"" }),
        "unexpected ApplySeek arguments: {:?}",
        seek.args
    );
    assert!(seek.args.iter().any(|arg| {
        arg.name == "applied_predicate" && arg.value.contains("Correlated(OtherField")
    }));

    // An unrelated UNWIND must not activate a pre-existing carried-slot R23 anchor; see
    // `cap.a3.plan_shape.value_anchored_seeding` and `cap.a4.unwind.subset`. This is the
    // narrowness regression for the composition rule, not another executable producer shape.
    let unrelated = db
        .session()
        .run_statement_controlled(
            "EXPLAIN MATCH (d:Person {key: 1}) WITH d UNWIND $rows AS r \
             MATCH (n:Person {key: d.key}) RETURN n, r",
            params! { "rows" => Value::List(vec![Value::Int(7)]) },
            &CancellationToken::new(),
            None,
        )
        .expect("unrelated shape must remain an explainable refusal");
    let StatementOutcome::Plan { plan } = unrelated else {
        panic!("EXPLAIN must return a plan")
    };
    let mut names = Vec::new();
    plan_names(&plan.segments, &mut names);
    assert!(names.iter().any(|name| name == "Unsupported"), "{names:?}");
}

fn embedded(db: &Path, report: &Path) -> Output {
    Command::new(env!("CARGO_BIN_EXE_grax-write"))
        .args([
            "--db",
            db.to_str().unwrap(),
            "--nodes",
            &NODES.to_string(),
            "--ops",
            &OPS.to_string(),
            "--batch",
            &OPS.to_string(),
            "--ceiling-mib",
            "2048",
            "--cache-mib",
            "512",
            "--legs",
            "update_unwind",
            "--out",
            report.to_str().unwrap(),
        ])
        .output()
        .expect("run embedded producer")
}

fn producer(report: &Json) -> &Json {
    &report["legs"]["update_unwind"]["producer"]
}

fn assert_report(path: &Path, transport: &str, db_path: &Path) -> Json {
    let raw = std::fs::read_to_string(path).expect("read producer report");
    assert!(!raw.contains("UNWIND $rows"), "raw statement leaked");
    assert!(
        !raw.contains(db_path.to_str().unwrap()),
        "database path leaked"
    );
    assert!(!raw.contains("password"), "credential-shaped field leaked");
    let report: Json = serde_json::from_str(&raw).expect("valid report JSON");
    assert_eq!(report["engine"], "grax");
    assert_eq!(report["transport"], transport);
    let leg = &report["legs"]["update_unwind"];
    assert_eq!(leg["ops"], 1);
    assert_eq!(leg["rows_total"], OPS);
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
    assert_eq!(producer(&report)["schema_version"], 1);
    assert_eq!(producer(&report)["statement_id"], EXPECTED_STATEMENT_ID);
    assert_eq!(producer(&report)["row_stream"], 3);
    assert_eq!(producer(&report)["age_base"], 20);
    assert_eq!(producer(&report)["age_modulus"], 60);
    assert_eq!(producer(&report)["rows_per_statement"], OPS);
    assert_eq!(producer(&report)["statements"], 1);
    report
}

fn expected_ages() -> BTreeMap<u64, i64> {
    query_keys(&Spec::new(NODES, 1), 3, OPS)
        .into_iter()
        .enumerate()
        .map(|(index, key)| (key, (20 + index % 60) as i64))
        .collect()
}

fn assert_durable_ages(db_path: &Path) {
    let db = open_db(db_path.to_str().unwrap(), budget());
    let expected = expected_ages();
    assert!(
        expected.len() < OPS,
        "fixture must exercise duplicate-key last-write behavior"
    );
    for (key, age) in expected {
        let result = db
            .session()
            .run(
                &format!("MATCH (n:Person {{key: {key}}}) RETURN n.age AS age"),
                params! {},
            )
            .expect("read durable age");
        assert_eq!(result.rows.len(), 1, "one node for key {key}");
        match &result.rows[0][0] {
            ResultCell::Value(Value::Int(actual)) => assert_eq!(*actual, age, "age for key {key}"),
            other => panic!("expected integer age, got {other:?}"),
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

fn python_runner() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../py/run_writes.py")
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
fn real_embedded_and_http_producers_match_and_commit_exact_rows() {
    let embedded_db = fixture("embedded");
    let embedded_db_path = embedded_db.path().expect("embedded database path");
    let embedded_report = temp_file("embedded-report", "json");
    let output = embedded(&embedded_db_path, &embedded_report.0);
    assert!(
        output.status.success(),
        "embedded failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let embedded_json = assert_report(&embedded_report.0, "embedded", &embedded_db_path);
    assert_durable_ages(&embedded_db_path);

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
            "--nodes",
            &NODES.to_string(),
            "--ops",
            &OPS.to_string(),
            "--batch",
            &OPS.to_string(),
            "--legs",
            "update_unwind",
            "--out",
            http_report.0.to_str().unwrap(),
        ])
        .output()
        .expect("run HTTP producer");
    assert!(
        output.status.success(),
        "HTTP failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let http_json = assert_report(&http_report.0, "http", &http_db_path);
    assert_eq!(producer(&embedded_json), producer(&http_json));
    drop(server);
    assert_durable_ages(&http_db_path);
    close_fixture(http_db);
    close_fixture(embedded_db);
}

#[test]
fn excluded_or_failed_producers_never_leave_stale_output() {
    let bolt_report = temp_file("bolt-stale", "json");
    std::fs::write(&bolt_report.0, "stale").unwrap();
    let bolt = Command::new("python3")
        .arg(python_runner())
        .args([
            "--engine",
            "bolt",
            "--uri",
            "bolt://127.0.0.1:1",
            "--legs",
            "update_unwind",
            "--out",
            bolt_report.0.to_str().unwrap(),
        ])
        .output()
        .expect("run excluded Bolt producer");
    assert!(!bolt.status.success());
    assert!(!bolt_report.0.exists(), "Bolt rejection retained output");

    let missing_db = temp_file("missing", "db");
    let embedded_report = temp_file("embedded-stale", "json");
    std::fs::write(&embedded_report.0, "stale").unwrap();
    let failed = embedded(&missing_db.0, &embedded_report.0);
    assert!(!failed.status.success());
    assert!(
        !embedded_report.0.exists(),
        "failed embedded producer retained output"
    );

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
            "--nodes",
            &NODES.to_string(),
            "--ops",
            "1",
            "--batch",
            "1",
            "--legs",
            "update_unwind",
            "--out",
            malformed_report.0.to_str().unwrap(),
        ])
        .output()
        .expect("run against malformed HTTP success");
    server.join().expect("fake server");
    assert!(!malformed.status.success());
    assert!(
        !malformed_report.0.exists(),
        "malformed HTTP success retained output"
    );
}

#[test]
fn canonical_harness_orders_each_baseline_reload_before_its_bulk_reload() {
    let source =
        std::fs::read_to_string(Path::new(env!("CARGO_MANIFEST_DIR")).join("../run-all.sh"))
            .unwrap();
    for transport in ["http", "embedded"] {
        let baseline = source
            .find(&format!("R15_{transport}_baseline_reload.json"))
            .expect("baseline reload");
        let bulk = source
            .find(&format!("R15_{transport}_bulk_reload.json"))
            .expect("bulk reload");
        assert!(baseline < bulk, "{transport} baseline must precede bulk");
        assert!(source.contains(&format!("R15_{transport}_bulk_resource.json")));
    }
    assert!(!source.contains("--engine bolt --legs update_unwind"));
}
