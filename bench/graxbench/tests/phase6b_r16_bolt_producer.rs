//! Dedicated R16 Bolt producer contract. A recording Neo4j driver double proves client/session
//! behavior in the ordinary gate; authoritative engine values remain the dedicated-host evidence.
#![forbid(unsafe_code)]

use graxbench::{r16_anchors, r16_relationship_rows, R16_ROWS};
use serde_json::Value as Json;
use std::{
    path::{Path, PathBuf},
    process::{Command, Output},
    sync::atomic::{AtomicU64, Ordering},
    time::{SystemTime, UNIX_EPOCH},
};

const FROZEN_STATEMENT: &str = "UNWIND $rows AS r MATCH (a:Person {key: r.s}) MATCH (b:Person {key: r.d}) CREATE (a)-[:KNOWS {weight: r.w}]->(b)";
static NEXT: AtomicU64 = AtomicU64::new(0);

struct TempDir(PathBuf);

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn temp_dir(stem: &str) -> TempDir {
    let ordinal = NEXT.fetch_add(1, Ordering::Relaxed);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock")
        .as_nanos();
    let path = std::env::temp_dir().join(format!(
        "grax-r16-bolt-{stem}-{}-{nanos}-{ordinal}",
        std::process::id()
    ));
    std::fs::create_dir(&path).unwrap();
    TempDir(path)
}

fn runner() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../py/run_bolt.py")
}

fn install_fake_neo4j(dir: &Path) {
    std::fs::write(
        dir.join("neo4j.py"),
        r#"import json
import os
from types import SimpleNamespace

def record(kind, **fields):
    with open(os.environ['FAKE_NEO4J_LOG'], 'a', encoding='utf-8') as handle:
        handle.write(json.dumps({'kind': kind, **fields}) + '\n')

class Result:
    def __init__(self, statement, params):
        self.statement = statement
        self.params = params
    def __iter__(self):
        return iter([{}])
    def consume(self):
        record('consume', statement=self.statement, params=self.params)
        if os.environ.get('FAKE_NEO4J_FAIL') == 'timed_consume' and 'MATCH (a:Person' in self.statement:
            raise RuntimeError('injected timed consume failure')
        return SimpleNamespace()

class Session:
    def run(self, statement, **params):
        record('run', statement=statement, params=params)
        return Result(statement, params)
    def close(self):
        record('session_close')
        if os.environ.get('FAKE_NEO4J_FAIL') == 'session_close':
            raise RuntimeError('injected session close failure')

class Driver:
    def verify_connectivity(self):
        record('verify_connectivity')
    def get_server_info(self):
        record('server_info')
        return SimpleNamespace(agent='Neo4j/5.26.0')
    def session(self, **kwargs):
        record('session', options=kwargs)
        return Session()
    def close(self):
        record('driver_close')
        if os.environ.get('FAKE_NEO4J_FAIL') == 'driver_close':
            raise RuntimeError('injected driver close failure')

class GraphDatabase:
    @staticmethod
    def driver(uri, **kwargs):
        record('driver', uri=uri, auth_user=kwargs['auth'][0], auth_password=kwargs['auth'][1])
        return Driver()
"#,
    )
    .unwrap();
}

fn run(fake: &Path, log: &Path, report: &Path, extra: &[&str]) -> Output {
    let mut command = Command::new("python3");
    command
        .arg(runner())
        .arg("--r16-write")
        .args(extra)
        .args(["--out", report.to_str().unwrap()])
        .env("PYTHONPATH", fake)
        .env("FAKE_NEO4J_LOG", log);
    command.output().expect("run dedicated Bolt producer")
}

fn events(path: &Path) -> Vec<Json> {
    std::fs::read_to_string(path)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

#[test]
fn dedicated_bolt_producer_consumes_exact_payload_and_closes_before_publishing() {
    let dir = temp_dir("success");
    install_fake_neo4j(&dir.0);
    let log = dir.0.join("driver.jsonl");
    let report = dir.0.join("report.json");
    let output = run(
        &dir.0,
        &log,
        &report,
        &[
            "--ops",
            "1000",
            "--batch",
            "1000",
            "--password",
            "secret-value",
        ],
    );
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );

    let events = events(&log);
    let kinds: Vec<_> = events
        .iter()
        .map(|event| event["kind"].as_str().unwrap())
        .collect();
    assert_eq!(
        kinds,
        [
            "driver",
            "verify_connectivity",
            "server_info",
            "session",
            "run",
            "consume",
            "run",
            "consume",
            "session_close",
            "driver_close"
        ]
    );
    assert_eq!(events[3]["options"]["database"], "neo4j");
    assert_eq!(events[4]["statement"], "UNWIND $rows AS r CREATE (:Person {key: r.key, name: r.name, age: r.age, country: r.country})");
    assert_eq!(events[6]["statement"], FROZEN_STATEMENT);

    let actual_anchors = events[5]["params"]["rows"].as_array().unwrap();
    let expected_anchors = r16_anchors();
    assert_eq!(actual_anchors.len(), expected_anchors.len());
    for (actual, expected) in actual_anchors.iter().zip(expected_anchors) {
        assert_eq!(actual["key"], expected.key);
        assert_eq!(actual["name"], expected.name);
        assert_eq!(actual["age"], expected.age);
        assert_eq!(actual["country"], expected.country);
    }
    let actual_rows = events[7]["params"]["rows"].as_array().unwrap();
    let expected_rows = r16_relationship_rows(R16_ROWS);
    assert_eq!(actual_rows.len(), expected_rows.len());
    for (actual, expected) in actual_rows.iter().zip(expected_rows) {
        assert_eq!(actual["s"], expected.source);
        assert_eq!(actual["d"], expected.destination);
        assert_eq!(actual["w"], expected.weight);
    }

    let raw = std::fs::read_to_string(&report).unwrap();
    assert!(!raw.contains("secret-value"));
    assert!(!raw.contains("UNWIND $rows"));
    assert!(!raw.contains("\"s\":"));
    let report: Json = serde_json::from_str(&raw).unwrap();
    assert_eq!(report["engine"], "neo4j");
    assert_eq!(report["transport"], "bolt");
    assert_eq!(report["batch"], 1_000);
    assert_eq!(report["meta"]["server"], "Neo4j/5.26.0");
    let leg = &report["legs"]["relationship_create"];
    assert_eq!(leg["ops"], 1);
    assert_eq!(leg["rows_total"], 1_000);
    assert_eq!(
        leg["producer"]["statement_id"],
        "r16.relationship_create.v1"
    );
    assert_eq!(leg["producer"]["seed"], "0x5EED000000000016");
    assert_eq!(leg["producer"]["anchors"], 2_000);
    assert_eq!(leg["producer"]["rows_per_statement"], 1_000);
    assert_eq!(leg["producer"]["statements"], 1);
    for metric in [
        "wall_secs",
        "ops_per_sec",
        "mean_ms",
        "p50_ms",
        "p90_ms",
        "p99_ms",
        "max_ms",
    ] {
        assert!(leg[metric].as_f64().is_some_and(f64::is_finite));
    }
    assert!(
        (leg["ops_per_sec"].as_f64().unwrap() - 1.0 / leg["wall_secs"].as_f64().unwrap()).abs()
            < 1e-9
    );
}

#[test]
fn failures_and_nonfrozen_samples_never_retain_a_report() {
    for failure in ["timed_consume", "session_close", "driver_close"] {
        let dir = temp_dir(failure);
        install_fake_neo4j(&dir.0);
        let log = dir.0.join("driver.jsonl");
        let report = dir.0.join("report.json");
        std::fs::write(&report, "stale").unwrap();
        let output = Command::new("python3")
            .arg(runner())
            .args([
                "--r16-write",
                "--ops",
                "1000",
                "--batch",
                "1000",
                "--out",
                report.to_str().unwrap(),
            ])
            .env("PYTHONPATH", &dir.0)
            .env("FAKE_NEO4J_LOG", &log)
            .env("FAKE_NEO4J_FAIL", failure)
            .output()
            .unwrap();
        assert!(!output.status.success(), "{failure}");
        assert!(!report.exists(), "{failure} retained a report");
        let events = events(&log);
        assert_eq!(events[events.len() - 2]["kind"], "session_close");
        assert_eq!(events[events.len() - 1]["kind"], "driver_close");
    }

    for (ops, batch) in [(999, 1000), (1000, 999)] {
        let dir = temp_dir("nonfrozen");
        install_fake_neo4j(&dir.0);
        let log = dir.0.join("driver.jsonl");
        let report = dir.0.join("report.json");
        std::fs::write(&report, "stale").unwrap();
        let output = run(
            &dir.0,
            &log,
            &report,
            &["--ops", &ops.to_string(), "--batch", &batch.to_string()],
        );
        assert!(!output.status.success());
        assert!(!report.exists());
        assert!(!log.exists(), "validation must precede connecting");
    }
}

#[test]
fn existing_read_mode_remains_and_no_parallel_bolt_r16_path_exists() {
    let bolt = std::fs::read_to_string(runner()).unwrap();
    let writes =
        std::fs::read_to_string(Path::new(env!("CARGO_MANIFEST_DIR")).join("../py/run_writes.py"))
            .unwrap();
    assert!(bolt.contains("runner.main(\"neo4j\", \"bolt\", make_execute"));
    assert!(bolt.contains("if \"--r16-write\" in sys.argv[1:]"));
    assert!(
        bolt.contains("UNWIND $rows AS r MATCH (a:Person {key: r.s}) MATCH (b:Person {key: r.d})")
    );
    assert!(bolt.contains("CREATE (a)-[:KNOWS {weight: r.w}]->(b)"));
    assert!(writes.contains("the dedicated R16 Bolt producer belongs to Pass C"));
    assert!(!writes.contains("elif leg == \"relationship_create\":\n                    n,"));
}
