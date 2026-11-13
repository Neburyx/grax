//! R15's bounded producer provenance and exact cell-binding validator.
#![forbid(unsafe_code)]

use serde_json::{json, Value};
use std::{
    path::{Path, PathBuf},
    process::Command,
    sync::atomic::{AtomicU64, Ordering},
};

static NEXT: AtomicU64 = AtomicU64::new(0);
type EvidenceMutation = Box<dyn Fn(&mut Value, &mut Value, &mut Value)>;

fn root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .parent()
        .unwrap()
        .to_path_buf()
}

struct TempDir(PathBuf);
impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn temp_dir() -> TempDir {
    let path = std::env::temp_dir().join(format!(
        "grax-r15-evidence-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir(&path).unwrap();
    TempDir(path)
}

fn common() -> Value {
    json!({
        "schema_version": 1, "run_id": "r15-0123456789abcdef0123456789abcdef",
        "commit_id": "0123456789abcdef0123456789abcdef01234567", "hostname": "bench-host",
        "cpu_ram_spec": {"architecture": "x86_64", "cpu_model": "fixture_cpu", "logical_cpus": 16, "ram_bytes": 68719476736u64},
        "toolchain": {"rustc": "rustc_1.90.0", "cargo": "cargo_1.90.0", "python": "3.13.5"},
        "storage_medium": "nvme", "dedicated_host_ack": true, "storage_medium_verified": true,
        "host_equivalence": {"instance_type": "c7i.4xlarge", "kernel_version": "6.8.0", "mount_options": "rw,noatime"},
        "durability": {"grax_mode": "Immediate"},
        "dataset_config": {"nodes": 10_000_000, "edges_per_node": 4, "seed": 6840143425043995324u64},
        "grax_artifact": {"commit_id": "0123456789abcdef0123456789abcdef01234567", "binaries": {
            "grax_write_sha256": "a".repeat(64), "grax_serve_sha256": "b".repeat(64)}},
    })
}

fn resource() -> Value {
    json!({"schema_version": 1, "platform": "linux", "architecture": "x86_64",
        "memory_max_bytes": 12884901888u64, "memory_swap_max_bytes": 0,
        "memory_accounting": true, "cpu_quota_micros_per_sec": 16000000,
        "cpu_quota_cores": 16, "cpu_accounting": true})
}

fn report(transport: &str, leg: &str) -> Value {
    let bulk = leg == "update_unwind";
    let mut provenance = json!({"common": common(), "resource_envelope": {
        "os": resource(), "application": {"ceiling_mib": 11264, "cache_mib": 4096}},
        "write_caps": {"max_mutations": 1_000_000, "max_write_mib": 256},
        "sample_ops": if bulk { 1 } else { 1000 }});
    if transport == "http" {
        provenance["http_byte_caps"] =
            json!({"max_request_bytes": 4194304, "max_response_bytes": 67108864});
    }
    if bulk {
        provenance["unwind_caps"] =
            json!({"max_unwind_list_len": 1_000_000, "max_rows": 1_000_000});
    }
    let mut measurement = json!({"ops": if bulk { 1 } else { 1000 }, "wall_secs": 1.0,
        "ops_per_sec": if bulk { 1.0 } else { 1000.0 }, "mean_ms": 1.0, "p50_ms": 1.0,
        "p90_ms": 1.0, "p99_ms": 1.0, "max_ms": 1.0, "rows_total": 1000,
        "provenance": provenance});
    if bulk {
        measurement["producer"] = json!({"schema_version": 1, "statement_id": "r15.update_unwind.v1",
        "row_stream": 3, "age_base": 20, "age_modulus": 60, "rows_per_statement": 1000, "statements": 1});
    }
    json!({"engine": "grax", "transport": transport, "phase": "write", "batch": 1000,
        "legs": {leg: measurement}})
}

fn ledger() -> Value {
    let kinds = [
        "reads_and_parity_complete",
        "fresh_grax_reload",
        "update_http",
        "fresh_grax_reload",
        "update_unwind_http",
        "fresh_grax_reload",
        "update_embedded",
        "fresh_grax_reload",
        "update_unwind_embedded",
        "run_sealed",
    ];
    json!({"schema_version": 1, "run_id": common()["run_id"], "events": kinds.into_iter().map(|kind|
        json!({"kind": kind, "run_id": common()["run_id"], "ok": true})).collect::<Vec<_>>()})
}

fn health() -> Value {
    let entries = [
        "cap.a4.unwind.subset",
        "cap.a4.unwind.limits",
        "cap.a4.plan_shape.unwind_generator",
    ]
    .into_iter()
    .map(|id| json!({"id": id, "metadata": {"reserved": {"status": "supported"}}}))
    .collect::<Vec<_>>();
    json!({"format_version": 2, "state": "running", "capabilities": {"format_version": 2, "entries": entries}})
}

fn write(path: &Path, value: &Value) {
    std::fs::write(path, serde_json::to_vec(value).unwrap()).unwrap();
}

fn run(
    dir: &Path,
    reports: [&Value; 4],
    isolation: &Value,
    advertised: &Value,
) -> std::process::Output {
    let names = ["eb.json", "eu.json", "hb.json", "hu.json"];
    for (name, report) in names.iter().zip(reports) {
        write(&dir.join(name), report);
    }
    write(&dir.join("isolation.json"), isolation);
    write(&dir.join("health.json"), advertised);
    Command::new("python3")
        .arg(root().join("bench/py/r15_evidence.py"))
        .args([
            "--embedded-baseline",
            dir.join(names[0]).to_str().unwrap(),
            "--embedded-bulk",
            dir.join(names[1]).to_str().unwrap(),
            "--http-baseline",
            dir.join(names[2]).to_str().unwrap(),
            "--http-bulk",
            dir.join(names[3]).to_str().unwrap(),
            "--isolation",
            dir.join("isolation.json").to_str().unwrap(),
            "--health",
            dir.join("health.json").to_str().unwrap(),
            "--out",
            dir.join("out.json").to_str().unwrap(),
        ])
        .output()
        .unwrap()
}

#[test]
fn exact_four_cells_bind_to_metrics_caps_matrix_and_one_identity() {
    let dir = temp_dir();
    let eb = report("embedded", "update");
    let eu = report("embedded", "update_unwind");
    let hb = report("http", "update");
    let hu = report("http", "update_unwind");
    let output = run(&dir.0, [&eb, &eu, &hb, &hu], &ledger(), &health());
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let handoff: Value =
        serde_json::from_slice(&std::fs::read(dir.0.join("out.json")).unwrap()).unwrap();
    assert_eq!(handoff["rows"].as_array().unwrap().len(), 32);
    assert_eq!(
        handoff["excluded_cells"],
        json!([{"cell_id": "cell.write.update_unwind_bolt",
        "classification": "excluded", "exclusion_reason": "dimension-inapplicable"}])
    );
    assert!(handoff["rows"]
        .as_array()
        .unwrap()
        .iter()
        .all(|row| row["qualifiers"] == json!({})));
}

#[test]
fn fewer_or_more_than_four_reports_fail_closed_on_the_host_python() {
    let dir = temp_dir();
    let reports = json!([
        report("embedded", "update"),
        report("embedded", "update_unwind"),
        report("http", "update"),
        report("http", "update_unwind"),
    ]);
    write(&dir.0.join("reports.json"), &reports);
    write(&dir.0.join("isolation.json"), &ledger());
    write(&dir.0.join("health.json"), &health());
    let script = format!(
        "import json, sys; sys.path.insert(0, {:?}); import r15_evidence as evidence; \
         reports=json.load(open({:?})); isolation=json.load(open({:?})); \
         health=json.load(open({:?})); \
         invalid=(reports[:3], reports + [reports[0]]); \
         [(lambda candidate: assert_cardinality(evidence, candidate, isolation, health))(candidate) \
          for candidate in invalid]",
        root().join("bench/py").to_str().unwrap(),
        dir.0.join("reports.json").to_str().unwrap(),
        dir.0.join("isolation.json").to_str().unwrap(),
        dir.0.join("health.json").to_str().unwrap(),
    );
    let helper = "def assert_cardinality(evidence, reports, isolation, health):\n\
                  \x20   try:\n\
                  \x20       evidence.assemble(reports, isolation, health)\n\
                  \x20   except evidence.EvidenceError as error:\n\
                  \x20       assert str(error) == 'exactly four R15 producer reports are required'\n\
                  \x20   else:\n\
                  \x20       raise AssertionError('invalid report cardinality was accepted')\n";
    let status = Command::new("python3")
        .args(["-c", &format!("{helper}\n{script}")])
        .status()
        .unwrap();
    assert!(status.success());
}

#[test]
fn spliced_malformed_or_unadvertised_evidence_fails_without_output() {
    let mutations: Vec<EvidenceMutation> = vec![
        Box::new(|hu, _, _| {
            hu["legs"]["update_unwind"]["provenance"]["common"]["hostname"] = json!("other-host")
        }),
        Box::new(|hu, _, _| {
            hu["legs"]["update_unwind"]["provenance"]["common"]["run_id"] =
                json!("r15-ffffffffffffffffffffffffffffffff")
        }),
        Box::new(|hu, _, _| {
            hu["legs"]["update_unwind"]["provenance"]["resource_envelope"]["os"]["architecture"] =
                json!("aarch64")
        }),
        Box::new(|hu, _, _| hu["legs"]["update_unwind"]["wall_secs"] = json!(0)),
        Box::new(|hu, _, _| {
            hu["legs"]["update_unwind"]["provenance"]["unwind_caps"]["max_rows"] = json!(999)
        }),
        Box::new(|_, isolation, _| isolation["events"][3]["kind"] = json!("update_http")),
        Box::new(|_, _, health| {
            health["capabilities"]["entries"]
                .as_array_mut()
                .unwrap()
                .pop();
        }),
    ];
    for mutate in mutations {
        let dir = temp_dir();
        let eb = report("embedded", "update");
        let eu = report("embedded", "update_unwind");
        let hb = report("http", "update");
        let mut hu = report("http", "update_unwind");
        let mut isolation = ledger();
        let mut advertised = health();
        mutate(&mut hu, &mut isolation, &mut advertised);
        let output = run(&dir.0, [&eb, &eu, &hb, &hu], &isolation, &advertised);
        assert!(!output.status.success());
        assert!(!dir.0.join("out.json").exists());
    }
}

#[test]
fn canonical_script_collects_once_and_never_publishes_a_bolt_bulk_metric() {
    let source = std::fs::read_to_string(root().join("bench/run-all.sh")).unwrap();
    assert_eq!(source.matches("r15_provenance.py").count(), 1);
    assert!(source.contains("r15_event run_sealed"));
    assert!(source.contains("r15_evidence.py"));
    assert!(!source.contains("--engine bolt --legs update_unwind"));
    let clear = source.find("r15_clear_acceptance\n").unwrap();
    let build = source.find("cargo build --release").unwrap();
    assert!(
        clear < build,
        "stale acceptance data must be cleared before build"
    );
    assert!(source.contains("--repo-root \"$ROOT\""));
    assert!(source.contains("--ceiling-mib \"$CEIL\""));
    assert!(source.contains("--cache-mib \"$CACHE\""));
}

#[test]
fn otherwise_identical_runs_receive_distinct_bounded_ids() {
    let script = format!(
        "import sys; sys.path.insert(0, {:?}); import r15_provenance as p; \
         a=p.new_run_id(); b=p.new_run_id(); assert a != b; \
         assert len(a) == 36 and a.startswith('r15-') and all(c in '0123456789abcdef' for c in a[4:])",
        root().join("bench/py").to_str().unwrap()
    );
    let status = Command::new("python3")
        .args(["-c", &script])
        .status()
        .unwrap();
    assert!(status.success());
}

#[test]
fn nested_storage_path_is_resolved_as_a_findmnt_target() {
    let script = format!(
        "import sys; from pathlib import Path; sys.path.insert(0, {:?}); import r15_provenance as p; \
         calls=[]; p.bounded_command=lambda command: calls.append(command) or \
         ('rw,noatime' if 'OPTIONS' in command else 'xfs'); \
         assert p.mount_facts(Path('/instance-store/checkout/data')) == ('rw,noatime', 'xfs'); \
         assert calls == [\
           ['findmnt','--noheadings','--output','OPTIONS','--target','/instance-store/checkout/data'],\
           ['findmnt','--noheadings','--output','FSTYPE','--target','/instance-store/checkout/data']]",
        root().join("bench/py").to_str().unwrap()
    );
    let status = Command::new("python3")
        .args(["-c", &script])
        .status()
        .unwrap();
    assert!(status.success());
}
