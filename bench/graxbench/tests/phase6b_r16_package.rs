//! Proof-only R16 dedicated-host package boundary.
#![forbid(unsafe_code)]

use graxbench::{r16_relationship_rows, R16_ROWS};
use serde_json::{json, Value};
use std::{
    path::{Path, PathBuf},
    process::Command,
    sync::atomic::{AtomicU64, Ordering},
};

#[test]
fn packaging_allowlist_covers_the_executed_terminal_prompt_fix() {
    let output = Command::new("python3")
        .args([
            "-c",
            r#"
import sys
sys.path.insert(0,sys.argv[1]); import r16_package as p
assert 'crates/grax-cli/tests/terminal_shell.rs' in p.RECOVERY_CHANGED_ALLOWLIST
"#,
            root().join("bench/py").to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

static NEXT: AtomicU64 = AtomicU64::new(0);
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
    let system_temp = std::fs::canonicalize(std::env::temp_dir()).unwrap();
    let path = system_temp.join(format!(
        "grax-r16-package-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir(&path).unwrap();
    TempDir(path)
}

const COMMIT: &str = "0123456789abcdef0123456789abcdef01234567";
const RUN_ID: &str = "r15-0123456789abcdef0123456789abcdef";

fn common() -> Value {
    json!({"schema_version":1,"run_id":RUN_ID,"commit_id":COMMIT,"hostname":"bench-host",
      "cpu_ram_spec":{"architecture":"x86_64","cpu_model":"fixture_cpu","logical_cpus":16,"ram_bytes":68719476736u64},
      "toolchain":{"rustc":"rustc_1.90.0","cargo":"cargo_1.90.0","python":"3.13.5"},
      "storage_medium":"nvme","dedicated_host_ack":true,"storage_medium_verified":true,
      "host_equivalence":{"instance_type":"c7i.4xlarge","kernel_version":"6.8.0","mount_options":"rw,noatime"},
      "durability":{"grax_mode":"Immediate"},
      "dataset_config":{"nodes":10_000_000,"edges_per_node":4,"seed":6840143425043995324u64},
      "grax_artifact":{"commit_id":COMMIT,"binaries":{"grax_write_sha256":"a".repeat(64),"grax_serve_sha256":"b".repeat(64)}}})
}

fn os_resource() -> Value {
    json!({"schema_version":1,"platform":"linux","architecture":"x86_64",
      "memory_max_bytes":12884901888u64,"memory_swap_max_bytes":0,"memory_accounting":true,
      "cpu_quota_micros_per_sec":16000000,"cpu_quota_cores":16,"cpu_accounting":true})
}

fn resource() -> Value {
    json!({"os":os_resource(),"application":{"ceiling_mib":11264,"cache_mib":4096}})
}

fn neo4j() -> Value {
    json!({"schema_version":1,"run_id":RUN_ID,"commit_id":COMMIT,"engine":"neo4j","transport":"bolt",
      "dataset_config":common()["dataset_config"],"host_identity":{"hostname":"bench-host",
      "cpu_ram_spec":common()["cpu_ram_spec"],"toolchain":common()["toolchain"],"storage_medium":"nvme",
      "dedicated_host_ack":true,"storage_medium_verified":true,"host_equivalence":common()["host_equivalence"]},
      "resource_envelope":{"docker":{"memory_bytes":12884901888u64,"memory_swap_bytes":12884901888u64,"cpus":16}},
      "neo4j_image":{"tag":"neo4j:5.26-community","registry_digest":format!("neo4j@sha256:{}","c".repeat(64)),
      "pulled_local_image_id":format!("sha256:{}","d".repeat(64)),"container_image_id":format!("sha256:{}","d".repeat(64))},
      "transport_identity":{"uri_scheme":"bolt","driver_version":"6.0.2","server_agent":"Neo4j/5.26.0"},
      "durability":{"neo4j_settings":[{"name":"db.tx_log.rotation.retention_policy","value":"2 days",
      "startupValue":"2 days","isExplicitlySet":false}]}})
}

fn report(engine: &str, transport: &str) -> Value {
    let provenance = if engine == "grax" {
        let mut value = json!({"common":common(),"resource_envelope":resource(),"write_caps":{
          "max_mutations":1000000,"max_write_mib":256},"unwind_caps":{
          "max_unwind_list_len":1000000,"max_rows":1000000},"sample_ops":1});
        if transport == "http" {
            value["http_byte_caps"] =
                json!({"max_request_bytes":4194304,"max_response_bytes":67108864});
        }
        value
    } else {
        json!({"common_run_id":RUN_ID,"neo4j":neo4j(),"sample_ops":1})
    };
    json!({"engine":engine,"transport":transport,"phase":"write","batch":1000,"legs":{
      "relationship_create":{"ops":1,"wall_secs":1.0,"ops_per_sec":1.0,"mean_ms":1000.0,
      "p50_ms":1000.0,"p90_ms":1000.0,"p99_ms":1000.0,"max_ms":1000.0,"rows_total":1000,
      "producer":{"schema_version":1,"statement_id":"r16.relationship_create.v1","seed":"0x5EED000000000016",
      "source_start":101000000,"destination_start":101001000,"anchors":2000,
      "rows_per_statement":1000,"statements":1},"provenance":provenance}}})
}

fn digest(path: &Path) -> String {
    let output = Command::new("python3")
        .args([
            "-c",
            "import hashlib,sys;print(hashlib.sha256(open(sys.argv[1],'rb').read()).hexdigest())",
            path.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(output.status.success());
    String::from_utf8(output.stdout).unwrap().trim().to_string()
}

fn ledger(results: &Path) -> Value {
    let mut kinds = vec!["reads_and_parity_complete".to_string()];
    for cell in ["embedded", "http", "bolt"] {
        for event in [
            "fresh_reload",
            "anchors_created",
            "mutation",
            "closed",
            "reopened",
            "captured",
        ] {
            kinds.push(format!("{event}_{cell}"));
        }
    }
    kinds.push("run_sealed".into());
    json!({"schema_version":1,"run_id":RUN_ID,"events":kinds.into_iter().map(|kind|
      if let Some(cell) = kind.strip_prefix("fresh_reload_") {
        json!({"kind":kind,"run_id":RUN_ID,"ok":true,"artifact_sha256":
          digest(&results.join(format!("R16_{}_reload.json", if cell == "bolt" { "bolt" } else { cell })) )})
      } else { json!({"kind":kind,"run_id":RUN_ID,"ok":true}) }).collect::<Vec<_>>()})
}

fn health() -> Value {
    let entries = [
        "cap.a4.unwind.subset",
        "cap.a4.unwind.limits",
        "cap.a4.plan_shape.unwind_generator",
    ]
    .into_iter()
    .map(|id| json!({"id":id,"metadata":{"reserved":{"status":"supported"}}}))
    .collect::<Vec<_>>();
    json!({"format_version":2,"capabilities":{"format_version":2,"entries":entries}})
}

fn capture(cell: &str) -> Value {
    let triples = r16_relationship_rows(R16_ROWS)
        .into_iter()
        .map(|row| json!([row.source, row.destination, row.weight]))
        .collect::<Vec<_>>();
    json!({"schema_version":1,"run_id":RUN_ID,"cell":cell,"rows":1000,
      "count":1000,"triples":triples})
}

fn plan_node(name: &str, args: Value, children: Value, id: u64) -> Value {
    let args = args
        .as_object()
        .unwrap()
        .iter()
        .map(|(name, value)| json!({"name":name,"value":value.as_str().unwrap()}))
        .collect::<Vec<_>>();
    json!({"id":id,"name":name,"args":args,"children":children})
}

fn plan(cell: &str) -> Value {
    let unwind = plan_node(
        "ApplyUnwind",
        json!({"slot":"Slot(0)","source":"$rows"}),
        json!([]),
        4,
    );
    let inner = plan_node(
        "ApplySeek",
        json!({"applied_kind":"\"IndexSeekScan\"","applied_slot":"Slot(1)",
      "applied_key":"IndexKey { label: LabelId(0), prop: PropKeyId(0) }",
      "applied_predicate":"Conjuncts([Eq(Correlated(OtherField { slot: Slot(0), field: \"s\" }))])"}),
        json!([unwind]),
        3,
    );
    let outer = plan_node(
        "ApplySeek",
        json!({"applied_kind":"\"IndexSeekScan\"","applied_slot":"Slot(2)",
      "applied_key":"IndexKey { label: LabelId(0), prop: PropKeyId(0) }",
      "applied_predicate":"Conjuncts([Eq(Correlated(OtherField { slot: Slot(0), field: \"d\" }))])"}),
        json!([inner]),
        2,
    );
    json!({"schema_version":1,"run_id":RUN_ID,"cell":cell,"transport":cell,
      "plan":{"segments":[plan_node("Create",json!({}),json!([outer]),1)]}})
}

fn reload(engine: &str) -> Value {
    if engine == "grax" {
        json!({"engine":"grax","phase":"load","node_mode":"batch","phases":"all",
          "edge_mode":"ingest-batch (no query-language path exists)","spec":{"nodes":10000000,
          "edges":40000000,"edges_per_node":4,"seed":"0x5eed123456789abc"},"batch":10000,
          "edge_batch":10000,"write_caps":{"max_mutations":16000000,"max_write_mib":2048},
          "memory":{"ceiling_mib":11264,"store_cache_mib":4096},"node_secs":1.0,"index_secs":1.0,
          "edge_secs":1.0,"id_recovery_secs":0.0,"total_secs":3.0,"node_rate_per_sec":10000000.0,
          "edge_rate_per_sec":40000000.0,"store_physical_bytes":1,"store_logical_bytes":1,
          "stored_bytes_per_element":1.0,"verified":{"nodes":10000000,"edges":40000000}})
    } else {
        json!({"engine":"neo4j","phase":"load","node_mode":"unwind","edge_mode":"unwind-key",
          "phases":"all","spec":{"nodes":10000000,"edges":40000000,"edges_per_node":4},
          "batch":10000,"node_secs":1.0,"index_secs":1.0,"edge_secs":1.0,"total_secs":3.0,
          "node_rate_per_sec":10000000.0,"edge_rate_per_sec":40000000.0,"store_bytes":1,
          "tx_log_bytes":0,"verified":{"nodes":10000000,"edges":40000000}})
    }
}

fn write_json(path: &Path, value: &Value) {
    std::fs::write(path, serde_json::to_vec(value).unwrap()).unwrap();
}

fn run_python(args: &[&str]) {
    let output = Command::new("python3").args(args).output().unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

fn coherent_fixture(results: &Path) -> PathBuf {
    std::fs::create_dir(results).unwrap();
    for (name, value) in [
        ("R15_common_provenance.json", common()),
        ("R15_health.json", health()),
        ("R16_neo4j_provenance.json", neo4j()),
        ("R16_grax_embedded.json", report("grax", "embedded")),
        ("R16_grax_http.json", report("grax", "http")),
        ("R16_neo4j_bolt.json", report("neo4j", "bolt")),
        ("R16_grax_embedded_capture.json", capture("embedded")),
        ("R16_grax_http_capture.json", capture("http")),
        ("R16_neo4j_bolt_capture.json", capture("bolt")),
        ("R16_grax_embedded_plan.json", plan("embedded")),
        ("R16_grax_http_plan.json", plan("http")),
        ("R16_embedded_resource.json", os_resource()),
        ("R16_http_resource.json", os_resource()),
        ("R16_embedded_reload.json", reload("grax")),
        ("R16_http_reload.json", reload("grax")),
        ("R16_bolt_reload.json", reload("neo4j")),
    ] {
        write_json(&results.join(name), &value);
    }
    write_json(&results.join("R16_isolation.json"), &ledger(results));
    let py = root().join("bench/py");
    let path = |name: &str| results.join(name);
    run_python(&[
        py.join("r16_parity.py").to_str().unwrap(),
        "--embedded-capture",
        path("R16_grax_embedded_capture.json").to_str().unwrap(),
        "--http-capture",
        path("R16_grax_http_capture.json").to_str().unwrap(),
        "--bolt-capture",
        path("R16_neo4j_bolt_capture.json").to_str().unwrap(),
        "--embedded-plan",
        path("R16_grax_embedded_plan.json").to_str().unwrap(),
        "--http-plan",
        path("R16_grax_http_plan.json").to_str().unwrap(),
        "--isolation",
        path("R16_isolation.json").to_str().unwrap(),
        "--out",
        path("R16_plan_and_parity.json").to_str().unwrap(),
    ]);
    run_python(&[
        py.join("r16_evidence.py").to_str().unwrap(),
        "--embedded-report",
        path("R16_grax_embedded.json").to_str().unwrap(),
        "--http-report",
        path("R16_grax_http.json").to_str().unwrap(),
        "--bolt-report",
        path("R16_neo4j_bolt.json").to_str().unwrap(),
        "--common",
        path("R15_common_provenance.json").to_str().unwrap(),
        "--neo4j-provenance",
        path("R16_neo4j_provenance.json").to_str().unwrap(),
        "--isolation",
        path("R16_isolation.json").to_str().unwrap(),
        "--parity",
        path("R16_plan_and_parity.json").to_str().unwrap(),
        "--health",
        path("R15_health.json").to_str().unwrap(),
        "--embedded-reload",
        path("R16_embedded_reload.json").to_str().unwrap(),
        "--http-reload",
        path("R16_http_reload.json").to_str().unwrap(),
        "--bolt-reload",
        path("R16_bolt_reload.json").to_str().unwrap(),
        "--out",
        path("R16_validated_cells.json").to_str().unwrap(),
    ]);
    run_python(&[
        py.join("r16_accept.py").to_str().unwrap(),
        "--validated-cells",
        path("R16_validated_cells.json").to_str().unwrap(),
        "--parity",
        path("R16_plan_and_parity.json").to_str().unwrap(),
        "--isolation",
        path("R16_isolation.json").to_str().unwrap(),
        "--out",
        path("R16_acceptance_handoff.json").to_str().unwrap(),
    ]);
    let transcript = results.parent().unwrap().join("run.log");
    std::fs::write(&transcript, format!(
        "R16_AUTHORITATIVE_BEGIN commit={COMMIT}\nR16_GATE_OK commit={COMMIT}\nR16_HARNESS_OK commit={COMMIT}\nR16_AUTHORITATIVE_COMPLETE commit={COMMIT}\n"
    )).unwrap();
    transcript
}

#[test]
fn package_publish_is_new_path_atomic_commit_bound_and_checksummed() {
    let dir = temp_dir();
    let destination = dir.0.join("4f-r16");
    let script = r#"import json, pathlib, sys
sys.path.insert(0,sys.argv[1]); import r16_package as p
dest=pathlib.Path(sys.argv[2]); commit='a'*40
p.publish(dest,{'R16_acceptance_handoff.json':b'{"ok":true}\n'},b'safe transcript\n',commit,'r15-0123456789abcdef0123456789abcdef')
manifest=json.loads(next(dest.glob('R16_package_manifest-*.json')).read_text())
assert manifest['producer_commit']==commit and len(manifest['files'])==2
sums=next(dest.glob('SHA256SUMS-*.txt')).read_text().splitlines()
assert len(sums)==3 and all(len(line.split()[0])==64 for line in sums)
try: p.publish(dest,{},b'safe',commit,'same')
except p.PackageError: pass
else: raise AssertionError('existing destination accepted')
"#;
    let output = Command::new("python3")
        .args([
            "-c",
            script,
            root().join("bench/py").to_str().unwrap(),
            destination.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn recovered_package_replays_complete_evidence_and_publishes_both_commit_lineages() {
    let dir = temp_dir();
    let results = dir.0.join("results");
    let _ordinary = coherent_fixture(&results);
    let script = r#"import hashlib,json,pathlib,sys
sys.path.insert(0,sys.argv[1]); import r16_package as p
results=pathlib.Path(sys.argv[2]); transcript=pathlib.Path(sys.argv[3])
lineage_path=pathlib.Path(sys.argv[4]); destination=pathlib.Path(sys.argv[5])
producer=sys.argv[6]; recovery=sys.argv[7]
run=json.loads((results/'R15_common_provenance.json').read_text())['run_id']
isolation=json.loads((results/'R16_isolation.json').read_text())
prefix={'schema_version':1,'run_id':run,'events':isolation['events'][:14]}
preserved=['R15_common_provenance.json','R15_health.json','R16_isolation.json',
'R16_grax_embedded.json','R16_grax_http.json','R16_grax_embedded_capture.json',
'R16_grax_http_capture.json','R16_grax_embedded_plan.json','R16_grax_http_plan.json',
'R16_embedded_resource.json','R16_http_resource.json','R16_embedded_reload.json',
'R16_http_reload.json','R16_bolt_reload.json']
preserved_sha={}
for name in preserved:
    preserved_sha[name]=p.sha(p.canonical(prefix)) if name=='R16_isolation.json' else p.sha((results/name).read_bytes())
neo_sha=p.sha((results/'R16_neo4j_provenance.json').read_bytes())
lineage={'schema_version':2,'kind':'r16_bolt_resume_lineage','run_id':run,
'producer_commit':producer,'recovery_commit':recovery,'resume_after':'fresh_reload_bolt',
'boundary_proof':p.RECOVERY_BOUNDARY_PROOF,'preserved_sha256':preserved_sha,
'ledger_prefix':prefix,'unchanged_source_sha256':{name:'b'*64 for name in p.RECOVERY_UNCHANGED_SOURCES},
'live_neo4j':{'nodes':10000000,'edges':40000000,'reserved_anchors':0,
'reserved_relationships':0,'person_key_online':True,'sampled_nodes':3,'sampled_relationships':8,
'container_mounts_verified':True},'neo4j_provenance_preview_sha256':neo_sha}
lineage_path.write_bytes(p.canonical(lineage))
transcript.write_text('\n'.join([
f'R16_RECOVERY_BEGIN producer_commit={producer} recovery_commit={recovery}',
f'R16_RECOVERY_GATE_OK recovery_commit={recovery}',
f'R16_RECOVERY_PREFLIGHT_OK producer_commit={producer}',
f'R16_RECOVERY_HARNESS_OK producer_commit={producer}',
f'R16_RECOVERY_COMPLETE producer_commit={producer} recovery_commit={recovery}','']))
raws,transcript_raw,run_id=p.verify(results,transcript,producer,lineage_path=lineage_path,
    recovery_commit=recovery)
assert run_id==run and 'R16_resume_lineage.json' in raws and 'R16_failed_transcript.log' not in raws
p.publish(destination,raws,transcript_raw,producer,run,recovery)
manifest=json.loads(next(destination.glob('R16_package_manifest-*.json')).read_text())
assert manifest['schema_version']==2 and manifest['producer_commit']==producer
assert manifest['recovery_commit']==recovery and manifest['kind']=='r16_recovered_authoritative_evidence_package'
assert manifest['recovery_basis']=='state_attested_post_load_boundary'
names={row['name'] for row in manifest['files']}
assert any(name.startswith('R16_resume_lineage-') for name in names)
assert not any(name.startswith('R16_failed_transcript-') for name in names)
good=transcript.read_text()
transcript.write_text(good+f'R16_AUTHORITATIVE_BEGIN commit={producer}\n')
try: p.verify(results,transcript,producer,lineage_path=lineage_path,recovery_commit=recovery)
except p.PackageError: pass
else: raise AssertionError('fabricated original marker accepted')
bad=good.replace(recovery,'f'*40,1); transcript.write_text(bad)
try: p.verify(results,transcript,producer,lineage_path=lineage_path,recovery_commit=recovery)
except p.PackageError: pass
else: raise AssertionError('spliced recovery transcript accepted')
"#;
    let transcript = dir.0.join("resume.log");
    let lineage = dir.0.join("lineage.json");
    let destination = dir.0.join("package");
    let recovery = "89abcdef0123456789abcdef0123456789abcdef";
    let output = Command::new("python3")
        .args([
            "-c",
            script,
            root().join("bench/py").to_str().unwrap(),
            results.to_str().unwrap(),
            transcript.to_str().unwrap(),
            lineage.to_str().unwrap(),
            destination.to_str().unwrap(),
            COMMIT,
            recovery,
        ])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn package_cli_rejects_missing_or_credential_bearing_inputs_without_destination() {
    let dir = temp_dir();
    let results = dir.0.join("results");
    std::fs::create_dir(&results).unwrap();
    let transcript = dir.0.join("run.log");
    std::fs::write(&transcript, "--password secret\n").unwrap();
    let destination = dir.0.join("evidence");
    let output = Command::new("python3")
        .arg(root().join("bench/py/r16_package.py"))
        .args([
            "--results",
            results.to_str().unwrap(),
            "--transcript",
            transcript.to_str().unwrap(),
            "--repo-root",
            root().to_str().unwrap(),
            "--destination",
            destination.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(!destination.exists());
}

#[test]
fn coherent_package_verifies_and_reload_resource_or_symlink_splices_fail_closed() {
    let dir = temp_dir();
    let results = dir.0.join("results");
    let transcript = coherent_fixture(&results);
    let verify = |directory: &Path| {
        Command::new("python3").args(["-c",
          "import pathlib,sys;sys.path.insert(0,sys.argv[1]);import r16_package as p;p.verify(pathlib.Path(sys.argv[2]),pathlib.Path(sys.argv[3]),sys.argv[4])",
          root().join("bench/py").to_str().unwrap(), directory.to_str().unwrap(),
          transcript.to_str().unwrap(), COMMIT]).output().unwrap()
    };
    let output = verify(&results);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );

    let original_transcript = std::fs::read(&transcript).unwrap();
    std::fs::write(
        &transcript,
        format!("R16_AUTHORITATIVE_BEGIN commit={COMMIT}\nR16_GATE_OK commit={COMMIT}\n"),
    )
    .unwrap();
    assert!(!verify(&results).status.success());
    std::fs::write(&transcript, original_transcript).unwrap();

    let reload_path = results.join("R16_embedded_reload.json");
    let original_reload = std::fs::read(&reload_path).unwrap();
    let mut changed: Value = serde_json::from_slice(&original_reload).unwrap();
    changed["verified"]["edges"] = json!(39_999_999);
    write_json(&reload_path, &changed);
    assert!(!verify(&results).status.success());
    std::fs::write(&reload_path, original_reload).unwrap();

    let original_reload = std::fs::read(&reload_path).unwrap();
    let mut valid_but_spliced: Value = serde_json::from_slice(&original_reload).unwrap();
    valid_but_spliced["node_secs"] = json!(2.0);
    write_json(&reload_path, &valid_but_spliced);
    assert!(!verify(&results).status.success());
    std::fs::write(&reload_path, original_reload).unwrap();

    let resource_path = results.join("R16_http_resource.json");
    let original_resource = std::fs::read(&resource_path).unwrap();
    let mut changed: Value = serde_json::from_slice(&original_resource).unwrap();
    changed["cpu_quota_cores"] = json!(15);
    write_json(&resource_path, &changed);
    assert!(!verify(&results).status.success());
    std::fs::write(&resource_path, original_resource).unwrap();

    #[cfg(unix)]
    {
        use std::os::unix::fs::symlink;
        let link = dir.0.join("results-link");
        symlink(&results, &link).unwrap();
        assert!(!verify(&link).status.success());
    }
}

#[test]
fn clean_worktree_validator_rejects_dirty_untracked_and_wrong_commits() {
    let dir = temp_dir();
    let repo = dir.0.join("repo");
    std::fs::create_dir(&repo).unwrap();
    for args in [
        vec!["init", "-q"],
        vec!["config", "user.email", "r16@example.invalid"],
        vec!["config", "user.name", "R16 Test"],
    ] {
        assert!(Command::new("git")
            .args(args)
            .current_dir(&repo)
            .status()
            .unwrap()
            .success());
    }
    std::fs::write(repo.join("tracked"), "clean\n").unwrap();
    assert!(Command::new("git")
        .args(["add", "tracked"])
        .current_dir(&repo)
        .status()
        .unwrap()
        .success());
    assert!(Command::new("git")
        .args(["commit", "-qm", "fixture"])
        .current_dir(&repo)
        .status()
        .unwrap()
        .success());
    let commit = String::from_utf8(
        Command::new("git")
            .args(["rev-parse", "HEAD"])
            .current_dir(&repo)
            .output()
            .unwrap()
            .stdout,
    )
    .unwrap()
    .trim()
    .to_string();
    let validate = |expected: &str| {
        Command::new("python3")
            .arg(root().join("bench/py/r16_worktree.py"))
            .args([
                "--repo-root",
                repo.to_str().unwrap(),
                "--expected-commit",
                expected,
            ])
            .output()
            .unwrap()
    };
    assert!(validate(&commit).status.success());
    std::fs::write(repo.join("untracked"), "dirty\n").unwrap();
    assert!(!validate(&commit).status.success());
    std::fs::remove_file(repo.join("untracked")).unwrap();
    assert!(!validate(&"f".repeat(40)).status.success());
}

#[test]
fn package_source_replays_every_validator_and_published_evidence_is_sealed() {
    let source = std::fs::read_to_string(root().join("bench/py/r16_package.py")).unwrap();
    for needle in [
        "r16_parity.assemble(",
        "r16_evidence.assemble(",
        "r16_accept.seal(",
        "canonical(regenerated_parity)",
        "canonical(regenerated_cells)",
        "canonical(regenerated_handoff)",
        "os.replace(temporary, destination)",
        "SHA256SUMS-",
        "validate_transcript(transcript, commit)",
        "r16_worktree.validate(repo)",
    ] {
        assert!(source.contains(needle), "missing {needle}");
    }
    let evidence = root().join("plan/v1/6b/evidence/4f-r16");
    let published = Command::new("python3")
        .args([
            "-c",
            r#"
import hashlib,json,pathlib,sys
p=pathlib.Path(sys.argv[1]); producer='55434ae4fb3149229976347315d5582250bba4ac'; recovery='5e49ef1abdf3baf1e3a5bd32b23fb94d45ed8a90'
assert p.is_dir() and not p.is_symlink()
manifest_path=p/f'R16_package_manifest-{producer}.json'; sums_path=p/f'SHA256SUMS-{producer}.txt'
manifest=json.loads(manifest_path.read_bytes()); lineage=json.loads((p/f'R16_resume_lineage-{producer}.json').read_bytes())
assert hashlib.sha256(sums_path.read_bytes()).hexdigest()=='b1b62cd7e2f26a56753abb594f86c10e5dc72e10bbb6a683936d51d8ffe27fcc'
assert manifest['schema_version']==2 and manifest['kind']=='r16_recovered_authoritative_evidence_package'
assert manifest['producer_commit']==producer and manifest['recovery_commit']==recovery
assert manifest['recovery_basis']=='state_attested_post_load_boundary'
assert lineage['producer_commit']==producer and lineage['recovery_commit']==recovery
assert lineage['run_id']==manifest['run_id'] and lineage['boundary_proof']['ledger_prefix_events']==14
entries={row['name']:row['sha256'] for row in manifest['files']}
assert len(entries)==len(manifest['files'])==22
regular={x.name for x in p.iterdir() if x.is_file() and not x.is_symlink()}
assert regular==set(entries)|{manifest_path.name,sums_path.name}
for name,digest in entries.items(): assert hashlib.sha256((p/name).read_bytes()).hexdigest()==digest
sum_rows=[line.split('  ',1) for line in sums_path.read_text().splitlines()]
assert len(sum_rows)==23
sums={name:digest for digest,name in sum_rows}
assert len(sums)==23
assert set(sums)==regular-{sums_path.name}
for name,digest in sums.items(): assert hashlib.sha256((p/name).read_bytes()).hexdigest()==digest
"#,
            evidence.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(
        published.status.success(),
        "{}",
        String::from_utf8_lossy(&published.stderr)
    );
    let wrapper = std::fs::read_to_string(root().join("bench/run-r16-authoritative.sh")).unwrap();
    for needle in [
        "NODES=10000000 EPN=4 BATCH=10000",
        "MEM=12G CPUS=16 CEIL=11264 CACHE=4096 NEO4J_MEM=12g",
        "cargo run --manifest-path \"$ROOT/Cargo.toml\" -p xtask -- gate all",
        "bash \"$ROOT/bench/run-all.sh\" --r16-only",
        "R16_AUTHORITATIVE_COMPLETE commit=$EXPECTED_COMMIT",
        "r16_worktree.py",
    ] {
        assert!(
            wrapper.contains(needle),
            "missing wrapper contract: {needle}"
        );
    }
}

/// Phase R Slice 8j-C2: the reload validator accepts each RD-014 result field under its canonical
/// name, its legacy name, or both with the identical value, and rejects conflicts, missing facts,
/// and unknown keys. The two sealed legacy-only R16 reload artifacts still validate unmodified.
#[test]
fn reload_validator_accepts_bounded_legacy_aliases_and_rejects_conflicts() {
    let driver = r#"
import copy, json, pathlib, sys
sys.path.insert(0, sys.argv[1])
import r16_package as p
canonical = json.loads(sys.argv[2])
fields = p.RESULT_FIELD_ALIASES
cache = p.MEMORY_CACHE_ALIAS

def with_legacy(document, pair, keep_canonical):
    changed = copy.deepcopy(document)
    target = changed["memory"] if pair == cache else changed
    target[pair[1]] = target[pair[0]]
    if not keep_canonical:
        del target[pair[0]]
    return changed

def accepted(document):
    p.validate_reload(document, "grax")

def rejected(document):
    try:
        p.validate_reload(document, "grax")
    except p.PackageError:
        return
    raise AssertionError("invalid reload accepted: " + json.dumps(document, sort_keys=True))

accepted(canonical)
for pair in (*fields, cache):
    accepted(with_legacy(canonical, pair, keep_canonical=False))
    accepted(with_legacy(canonical, pair, keep_canonical=True))
    # A different value, then the same value as a float, then as a bool (1 == 1.0 == True).
    for conflict in ((4097, 4096.0, True) if pair == cache else (2, 1.0, True)):
        changed = with_legacy(canonical, pair, keep_canonical=True)
        (changed["memory"] if pair == cache else changed)[pair[1]] = conflict
        rejected(changed)
    absent = copy.deepcopy(canonical)
    del (absent["memory"] if pair == cache else absent)[pair[0]]
    rejected(absent)
emitted = with_legacy(with_legacy(canonical, cache, True), fields[0], True)
accepted(emitted)
unknown = copy.deepcopy(canonical); unknown["store_unknown_bytes"] = 1; rejected(unknown)
unknown_memory = copy.deepcopy(canonical); unknown_memory["memory"]["other_mib"] = 1
rejected(unknown_memory)
evidence = pathlib.Path(sys.argv[3])
for transport in ("embedded", "http"):
    historical = json.loads((evidence / (
        "R16_" + transport + "_reload-55434ae4fb3149229976347315d5582250bba4ac.json")).read_text())
    assert all(pair[0] not in historical for pair in fields)
    accepted(historical)
"#;
    let output = Command::new("python3")
        .args([
            "-c",
            driver,
            root().join("bench/py").to_str().unwrap(),
            &reload("grax").to_string(),
            root().join("plan/v1/6b/evidence/4f-r16").to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}
