//! R16's fail-closed fresh-reload, untimed-anchor, close/reopen, and capture lifecycle.
#![forbid(unsafe_code)]

use grax_testkit::{TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use graxbench::{r16_relationship_rows, R16_ROWS};
use serde_json::{json, Value};
use std::{
    path::{Path, PathBuf},
    process::Command,
    sync::atomic::{AtomicU64, Ordering},
};

const RUN_ID: &str = "r16-lifecycle-test";
static NEXT: AtomicU64 = AtomicU64::new(0);

fn root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .parent()
        .unwrap()
        .to_path_buf()
}

fn kinds() -> Vec<String> {
    let mut out = vec!["reads_and_parity_complete".to_string()];
    for cell in ["embedded", "http", "bolt"] {
        for phase in [
            "fresh_reload",
            "anchors_created",
            "mutation",
            "closed",
            "reopened",
            "captured",
        ] {
            out.push(format!("{phase}_{cell}"));
        }
    }
    out.push("run_sealed".to_string());
    out
}

fn ledger(kinds: &[String]) -> Value {
    json!({"schema_version":1,"run_id":RUN_ID,"events":kinds.iter().map(|kind|
        if kind.starts_with("fresh_reload_") {
            json!({"kind":kind,"run_id":RUN_ID,"ok":true,"artifact_sha256":"a".repeat(64)})
        } else { json!({"kind":kind,"run_id":RUN_ID,"ok":true}) }).collect::<Vec<_>>()})
}

fn validate(document: &Value) -> bool {
    let path = std::env::temp_dir().join(format!(
        "r16-ledger-{}-{}.json",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::write(&path, serde_json::to_vec(document).unwrap()).unwrap();
    let status = Command::new("python3")
        .arg(root().join("bench/py/r16_isolation.py"))
        .args(["--validate", path.to_str().unwrap()])
        .status()
        .unwrap();
    let _ = std::fs::remove_file(path);
    status.success()
}

fn line(source: &str, needle: &str) -> usize {
    let found: Vec<_> = source
        .lines()
        .enumerate()
        .filter(|(_, text)| !text.trim().starts_with('#') && text.contains(needle))
        .collect();
    assert_eq!(found.len(), 1, "{needle:?}: {found:?}");
    found[0].0
}

#[test]
fn exact_lifecycle_is_accepted_and_every_splice_or_reorder_fails() {
    let good = kinds();
    assert_eq!(good.len(), 20);
    assert!(validate(&ledger(&good)));
    let mut cases = Vec::new();
    for index in [0, 1, 2, 6, 7, 12, 18, 19] {
        let mut missing = good.clone();
        missing.remove(index);
        cases.push(ledger(&missing));
    }
    let mut reordered = good.clone();
    reordered.swap(2, 3);
    cases.push(ledger(&reordered));
    let mut duplicate = good.clone();
    duplicate[8] = duplicate[7].clone();
    cases.push(ledger(&duplicate));
    let mut spliced = ledger(&good);
    spliced["events"][10]["run_id"] = json!("other");
    cases.push(spliced);
    let mut failed = ledger(&good);
    failed["events"][9]["ok"] = json!(false);
    cases.push(failed);
    let mut extra = ledger(&good);
    extra["events"][4]["elapsed"] = json!(1);
    cases.push(extra);
    let mut missing_reload_digest = ledger(&good);
    missing_reload_digest["events"][1]
        .as_object_mut()
        .unwrap()
        .remove("artifact_sha256");
    cases.push(missing_reload_digest);
    let mut malformed_reload_digest = ledger(&good);
    malformed_reload_digest["events"][7]["artifact_sha256"] = json!("A".repeat(64));
    cases.push(malformed_reload_digest);
    let mut old = ledger(&good);
    old["schema_version"] = json!(0);
    cases.push(old);
    let mut oversized = ledger(&good);
    oversized["run_id"] = json!("x".repeat(9000));
    cases.push(oversized);
    for case in cases {
        assert!(!validate(&case), "accepted {case}");
    }
}

#[test]
fn ledger_builder_seals_only_the_complete_single_run_sequence() {
    let dir = std::env::temp_dir().join(format!(
        "r16-ledger-build-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir(&dir).unwrap();
    let path = dir.join("ledger.json");
    let artifact = dir.join("reload.json");
    std::fs::write(&artifact, b"{}\n").unwrap();
    for kind in kinds() {
        let mut command = Command::new("python3");
        command.arg(root().join("bench/py/r16_ledger.py")).args([
            "--ledger",
            path.to_str().unwrap(),
            "--run-id",
            RUN_ID,
            "--event",
            &kind,
        ]);
        if kind.starts_with("fresh_reload_") {
            command.args(["--artifact", artifact.to_str().unwrap()]);
        }
        let status = command.status().unwrap();
        assert!(status.success(), "{kind}");
    }
    let document: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    assert!(validate(&document));
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn canonical_shell_orders_all_three_fresh_reload_close_reopen_capture_cells_before_r15() {
    let source = std::fs::read_to_string(root().join("bench/run-all.sh")).unwrap();
    let checkpoint = line(&source, "r16_event reads_and_parity_complete");
    let r15 = line(&source, "step \"W indexed-update pairs: run last\"");
    for prerequisite in [
        "step \"P cross-engine parity",
        "step \"R reads: Grax embedded",
        "step \"R reads: Grax over HTTP",
        "step \"R reads: Neo4j over Bolt",
    ] {
        assert!(line(&source, prerequisite) < checkpoint, "{prerequisite}");
    }
    for cell in ["embedded", "http", "bolt"] {
        let reload = line(&source, &format!("r16_event fresh_reload_{cell} \"$RES/"));
        let anchors = line(&source, &format!("r16_event anchors_created_{cell}"));
        let mutation = line(&source, &format!("r16_event mutation_{cell}"));
        let closed = line(&source, &format!("r16_event closed_{cell}"));
        let reopened = line(&source, &format!("r16_event reopened_{cell}"));
        let captured = line(&source, &format!("r16_event captured_{cell}"));
        assert!(
            checkpoint < reload
                && reload < anchors
                && anchors < mutation
                && mutation < closed
                && closed < reopened
                && reopened < captured
                && captured < r15
        );
    }
    assert!(
        line(&source, "r16_event captured_embedded") < line(&source, "r16_event fresh_reload_http")
    );
    assert!(
        line(&source, "r16_event captured_http") < line(&source, "r16_event fresh_reload_bolt")
    );
    assert!(line(&source, "r16_event run_sealed") < r15);
    assert!(source.contains("--r16-setup-only"));
    assert!(source.contains("--r16-measure-only"));
    assert!(source.contains("--r16-only) RUN_R16_ONLY=1"));
    assert!(source.contains("--r15-only) RUN_R15_ONLY=1"));
    assert!(source.contains("--skip-optional) SKIP_OPTIONAL=1"));
    assert!(source.contains("usage: $0 [--r15-only] [--r16-only] [--skip-optional]"));
    // A skipped L1/L5/L6/L7 must not leave a stale prior run's own output file behind for
    // supplemental_facts() to silently pick up as if it were this run's own real number.
    assert!(source.contains(concat!(
        "if (( SKIP_OPTIONAL || RUN_R15_ONLY || RUN_R16_ONLY )); then\n",
        "  rm -f \"$RES/L1_grax_nodes_stmt.json\" \"$RES/L1_neo4j_nodes_stmt.json\" \\\n",
        "    \"$RES/L5_neo4j_edges_by_id.json\" \"$RES/L6_grax_tuned.json\" \\\n",
        "    \"$RES/L7_neo4j_offline_import.json\"\n",
        "fi",
    )));
    let invalid = Command::new("bash")
        .args([
            root().join("bench/run-all.sh").to_str().unwrap(),
            "--not-a-scope",
        ])
        .output()
        .unwrap();
    assert_eq!(invalid.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&invalid.stderr).contains("usage:"));
    let contradictory = Command::new("bash")
        .args([
            root().join("bench/run-all.sh").to_str().unwrap(),
            "--r15-only",
            "--r16-only",
        ])
        .output()
        .unwrap();
    assert_eq!(contradictory.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&contradictory.stderr).contains("mutually exclusive"));
    assert!(source.contains("r16_reset_guard.py"));
    assert!(source.contains("[[ \"$GRAXDB\" == \"$DATA/grax.db\""));
    assert!(source.contains("GRAX_SERVE_PID=$!"));
    assert!(source.contains("kill -TERM -- \"-$GRAX_SERVE_PID\""));
    assert!(!source.contains("pkill -x grax-serve"));
    assert!(!source.contains("rm -rf \"$HOME\""));
    assert!(!source.contains("rm -rf /"));
}

#[test]
fn preflight_requires_full_shape_and_reset_guard_rejects_symlink_escape() {
    let preflight = root().join("bench/py/r16_isolation.py");
    let run = |nodes: &str, epn: &str| {
        Command::new("python3")
            .arg(&preflight)
            .args(["--preflight", "--nodes", nodes, "--edges-per-node", epn])
            .status()
            .unwrap()
            .success()
    };
    assert!(run("10000000", "4"));
    assert!(!run("1000000", "5"));
    assert!(!run("10000000", "5"));

    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("r16-reset-guard").unwrap(),
    );
    let target = authority.path().unwrap();
    let data = target.parent().unwrap().to_path_buf();
    let base = data.parent().unwrap().to_path_buf();
    std::fs::create_dir(&target).unwrap();
    let guard = root().join("bench/py/r16_reset_guard.py");
    let accepts = |candidate: &Path| {
        Command::new("python3")
            .arg(&guard)
            .args([
                "--target",
                candidate.to_str().unwrap(),
                "--expected",
                target.to_str().unwrap(),
                "--data-root",
                data.to_str().unwrap(),
            ])
            .status()
            .unwrap()
            .success()
    };
    assert!(accepts(&target));
    std::fs::remove_dir(&target).unwrap();
    #[cfg(unix)]
    std::os::unix::fs::symlink("/", &target).unwrap();
    assert!(!accepts(&target));
    assert!(!accepts(&base));
    std::fs::remove_file(&target).unwrap();
    authority.checked_cleanup().unwrap();
}

#[test]
fn capture_and_producer_modes_are_bounded_and_separate() {
    let capture = std::fs::read_to_string(root().join("bench/py/r16_capture.py")).unwrap();
    assert!(capture.contains("WHERE a.key >= 101000000 AND a.key < 101001000"));
    assert!(capture.contains("ORDER BY a.key, b.key, weight"));
    assert!(capture.contains("RETURN count(*) AS n"));
    assert_eq!(
        capture
            .matches("grax_http_v2.read(connection, CAPTURE_QUERY)")
            .count(),
        1
    );
    assert_eq!(capture.matches("session.run(CAPTURE_QUERY)").count(), 1);
    assert_eq!(
        capture
            .matches("grax_http_v2.read(connection, COUNT_QUERY)")
            .count(),
        1
    );
    assert_eq!(capture.matches("session.run(COUNT_QUERY)").count(), 1);
    assert!(!capture.contains("for source in range"));
    assert!(capture.contains("len(payload) > 128 * 1024"));
    assert!(capture.contains("connection.close()"));
    assert!(capture.contains("session.close()"));
    assert!(capture.contains("driver.close()"));
    for file in [
        "bench/graxbench/src/bin/grax-write.rs",
        "bench/py/run_writes.py",
        "bench/py/run_bolt.py",
    ] {
        let source = std::fs::read_to_string(root().join(file)).unwrap();
        assert!(source.contains("r16_setup_only"), "{file}");
        assert!(source.contains("r16_measure_only"), "{file}");
    }
    assert!(Command::new("bash")
        .args(["-n", root().join("bench/run-all.sh").to_str().unwrap()])
        .status()
        .unwrap()
        .success());
}

#[test]
fn recording_bolt_capture_executes_both_literal_queries_and_consumes_all_rows() {
    let dir = std::env::temp_dir().join(format!(
        "r16-bolt-capture-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir(&dir).unwrap();
    let fake = r#"import os
import graxbench_spec as spec
MULTI='MATCH (a:Person)-[e:KNOWS]->(b:Person) WHERE a.key >= 101000000 AND a.key < 101001000 RETURN a.key AS src, b.key AS dst, e.weight AS weight ORDER BY a.key, b.key, weight'
COUNT='MATCH (a:Person)-[e:KNOWS]->(b:Person) WHERE a.key >= 101000000 AND a.key < 101001000 RETURN count(*) AS n'
class Result:
    def __init__(self, query): self.query=query
    def __iter__(self):
        if self.query == MULTI:
            for row in spec.r16_relationship_rows():
                yield {'src':row['s'],'dst':row['d'],'weight':row['w']}
        elif self.query == COUNT: yield {'n':1000}
        else: raise AssertionError(self.query)
        with open(os.environ['CAPTURE_LOG'],'a') as log: log.write(self.query+'\n')
class Session:
    def run(self, query): return Result(query)
    def close(self): pass
class Driver:
    def verify_connectivity(self): pass
    def session(self, database): assert database == 'neo4j'; return Session()
    def close(self): pass
class GraphDatabase:
    @staticmethod
    def driver(uri, auth): return Driver()
"#;
    std::fs::write(dir.join("neo4j.py"), fake).unwrap();
    let output_path = dir.join("capture.json");
    let log = dir.join("capture.log");
    let python_path = format!("{}:{}", dir.display(), root().join("bench/py").display());
    let output = Command::new("python3")
        .arg(root().join("bench/py/r16_capture.py"))
        .args([
            "--engine",
            "bolt",
            "--run-id",
            RUN_ID,
            "--cell",
            "bolt",
            "--out",
            output_path.to_str().unwrap(),
        ])
        .env("PYTHONPATH", python_path)
        .env("CAPTURE_LOG", &log)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let captured: Value = serde_json::from_slice(&std::fs::read(&output_path).unwrap()).unwrap();
    assert_eq!(captured["count"], R16_ROWS);
    let expected = r16_relationship_rows(R16_ROWS)
        .into_iter()
        .map(|row| json!([row.source, row.destination, row.weight]))
        .collect::<Vec<_>>();
    assert_eq!(captured["triples"], json!(expected));
    let queries = std::fs::read_to_string(log).unwrap();
    assert_eq!(queries.lines().count(), 2);
    assert!(queries
        .lines()
        .next()
        .unwrap()
        .ends_with("ORDER BY a.key, b.key, weight"));
    assert!(queries
        .lines()
        .nth(1)
        .unwrap()
        .ends_with("RETURN count(*) AS n"));
    std::fs::remove_dir_all(dir).unwrap();
}
