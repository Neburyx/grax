//! R16's exact three-cell evidence binding, provenance, and dependency separation.
#![forbid(unsafe_code)]

use serde_json::{json, Value};
use std::{
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    process::Command,
    sync::atomic::{AtomicU64, Ordering},
};

static NEXT: AtomicU64 = AtomicU64::new(0);
type Mutation = Box<dyn Fn(&mut [Value; 3], &mut Value, &mut Value, &mut Value)>;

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
        "grax-r16-evidence-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir(&path).unwrap();
    TempDir(path)
}

fn common() -> Value {
    json!({"schema_version":1,"run_id":"r15-0123456789abcdef0123456789abcdef",
      "commit_id":"0123456789abcdef0123456789abcdef01234567","hostname":"bench-host",
      "cpu_ram_spec":{"architecture":"x86_64","cpu_model":"fixture_cpu","logical_cpus":16,"ram_bytes":68719476736u64},
      "toolchain":{"rustc":"rustc_1.90.0","cargo":"cargo_1.90.0","python":"3.13.5"},
      "storage_medium":"nvme","dedicated_host_ack":true,"storage_medium_verified":true,
      "host_equivalence":{"instance_type":"c7i.4xlarge","kernel_version":"6.8.0","mount_options":"rw,noatime"},
      "durability":{"grax_mode":"Immediate"},
      "dataset_config":{"nodes":10_000_000,"edges_per_node":4,"seed":6840143425043995324u64},
      "grax_artifact":{"commit_id":"0123456789abcdef0123456789abcdef01234567","binaries":{
        "grax_write_sha256":"a".repeat(64),"grax_serve_sha256":"b".repeat(64)}}})
}

fn neo4j() -> Value {
    json!({"schema_version":1,"run_id":common()["run_id"],"commit_id":common()["commit_id"],
      "engine":"neo4j","transport":"bolt","dataset_config":common()["dataset_config"],
      "host_identity":{"hostname":common()["hostname"],"cpu_ram_spec":common()["cpu_ram_spec"],
        "toolchain":common()["toolchain"],"storage_medium":common()["storage_medium"],
        "dedicated_host_ack":true,"storage_medium_verified":true,"host_equivalence":common()["host_equivalence"]},
      "resource_envelope":{"docker":{"memory_bytes":12884901888u64,"memory_swap_bytes":12884901888u64,"cpus":16}},
      "neo4j_image":{"tag":"neo4j:5.26-community",
        "registry_digest":format!("neo4j@sha256:{}", "c".repeat(64)),
        "pulled_local_image_id":format!("sha256:{}", "d".repeat(64)),
        "container_image_id":format!("sha256:{}", "d".repeat(64))},
      "transport_identity":{"uri_scheme":"bolt","driver_version":"6.0.2","server_agent":"Neo4j/5.26.0"},
      "durability":{"neo4j_settings":[{"name":"db.tx_log.rotation.retention_policy","value":"2 days",
        "startupValue":"2 days","isExplicitlySet":false}]}})
}

fn resource() -> Value {
    json!({"os":{"schema_version":1,"platform":"linux","architecture":"x86_64",
      "memory_max_bytes":12884901888u64,"memory_swap_max_bytes":0,"memory_accounting":true,
      "cpu_quota_micros_per_sec":16000000,"cpu_quota_cores":16,"cpu_accounting":true},
      "application":{"ceiling_mib":11264,"cache_mib":4096}})
}

fn producer() -> Value {
    json!({"schema_version":1,"statement_id":"r16.relationship_create.v1","seed":"0x5EED000000000016",
      "source_start":101000000,"destination_start":101001000,"anchors":2000,
      "rows_per_statement":1000,"statements":1})
}

fn report(engine: &str, transport: &str) -> Value {
    let provenance = if engine == "grax" {
        let mut p = json!({"common":common(),"resource_envelope":resource(),
          "write_caps":{"max_mutations":1000000,"max_write_mib":256},
          "unwind_caps":{"max_unwind_list_len":1000000,"max_rows":1000000},"sample_ops":1});
        if transport == "http" {
            p["http_byte_caps"] =
                json!({"max_request_bytes":4194304,"max_response_bytes":67108864});
        }
        p
    } else {
        json!({"common_run_id":common()["run_id"],"neo4j":neo4j(),"sample_ops":1})
    };
    json!({"engine":engine,"transport":transport,"phase":"write","batch":1000,"legs":{
      "relationship_create":{"ops":1,"wall_secs":1.0,"ops_per_sec":1.0,"mean_ms":1000.0,
        "p50_ms":1000.0,"p90_ms":1000.0,"p99_ms":1000.0,"max_ms":1000.0,"rows_total":1000,
        "producer":producer(),"provenance":provenance}}})
}

fn ledger() -> Value {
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
    json!({"schema_version":1,"run_id":common()["run_id"],"events":kinds.into_iter().map(|kind|
      if kind.starts_with("fresh_reload_") {
        json!({"kind":kind,"run_id":common()["run_id"],"ok":true,"artifact_sha256":"a".repeat(64)})
      } else { json!({"kind":kind,"run_id":common()["run_id"],"ok":true}) }).collect::<Vec<_>>()})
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

fn write(path: &Path, value: &Value) {
    std::fs::write(path, serde_json::to_vec(value).unwrap()).unwrap();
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
    String::from_utf8(output.stdout).unwrap().trim().to_string()
}
fn parity(isolation_digest: &str) -> Value {
    let plans = ["embedded", "http"]
        .into_iter()
        .map(|cell| {
            json!({"cell":cell,"apply_unwind":1,
      "apply_seek":2,"applied_kinds":["IndexSeekScan","IndexSeekScan"],"accepted":true})
        })
        .collect::<Vec<_>>();
    let mut comparisons = ["embedded", "http", "bolt"].into_iter().map(|cell|
        json!({"name":format!("r16_edges/generator/{cell}"),"left":cell,"right":"generator_oracle",
          "rows_left":1000,"rows_right":1000,"equal":true})).collect::<Vec<_>>();
    comparisons.extend(["embedded", "http"].into_iter().map(|cell| {
        json!({"name":format!("r16_edges/{cell}/bolt"),"left":cell,"right":"bolt",
          "rows_left":1000,"rows_right":1000,"equal":true})
    }));
    let mut counts = ["embedded", "http", "bolt"].into_iter().map(|cell|
        json!({"name":format!("r16_count/expected/{cell}"),"left":cell,"right":"literal_expected",
          "left_count":1000,"right_count":1000,"equal":true})).collect::<Vec<_>>();
    counts.extend(["embedded", "http"].into_iter().map(|cell| {
        json!({"name":format!("r16_count/{cell}/bolt"),"left":cell,"right":"bolt",
          "left_count":1000,"right_count":1000,"equal":true})
    }));
    json!({"schema_version":1,"kind":"r16_plan_and_parity","run_id":common()["run_id"],
      "oracle":{"source":"frozen_generator","rows":1000},"plans":plans,"comparisons":comparisons,
      "count_comparisons":counts,"input_sha256":{"embedded_capture":"a".repeat(64),
      "http_capture":"b".repeat(64),"bolt_capture":"c".repeat(64),"embedded_plan":"d".repeat(64),
      "http_plan":"e".repeat(64),"isolation":isolation_digest}})
}

fn run(
    dir: &Path,
    reports: &[Value; 3],
    neo: &Value,
    isolation: &Value,
    advertised: &Value,
) -> std::process::Output {
    for (name, value) in ["embedded.json", "http.json", "bolt.json"]
        .iter()
        .zip(reports)
    {
        write(&dir.join(name), value);
    }
    write(&dir.join("common.json"), &common());
    write(&dir.join("neo.json"), neo);
    for name in [
        "embedded-reload.json",
        "http-reload.json",
        "bolt-reload.json",
    ] {
        write(&dir.join(name), &json!({"fixture":"reload"}));
    }
    let mut isolation = isolation.clone();
    for (cell, index) in [("embedded", 1usize), ("http", 7), ("bolt", 13)] {
        if isolation["events"][index]["artifact_sha256"] == json!("a".repeat(64)) {
            isolation["events"][index]["artifact_sha256"] =
                json!(digest(&dir.join(format!("{cell}-reload.json"))));
        }
    }
    write(&dir.join("isolation.json"), &isolation);
    write(&dir.join("health.json"), advertised);
    write(
        &dir.join("parity.json"),
        &parity(&digest(&dir.join("isolation.json"))),
    );
    Command::new("python3")
        .arg(root().join("bench/py/r16_evidence.py"))
        .args([
            "--embedded-report",
            dir.join("embedded.json").to_str().unwrap(),
            "--http-report",
            dir.join("http.json").to_str().unwrap(),
            "--bolt-report",
            dir.join("bolt.json").to_str().unwrap(),
            "--common",
            dir.join("common.json").to_str().unwrap(),
            "--neo4j-provenance",
            dir.join("neo.json").to_str().unwrap(),
            "--isolation",
            dir.join("isolation.json").to_str().unwrap(),
            "--parity",
            dir.join("parity.json").to_str().unwrap(),
            "--health",
            dir.join("health.json").to_str().unwrap(),
            "--embedded-reload",
            dir.join("embedded-reload.json").to_str().unwrap(),
            "--http-reload",
            dir.join("http-reload.json").to_str().unwrap(),
            "--bolt-reload",
            dir.join("bolt-reload.json").to_str().unwrap(),
            "--out",
            dir.join("out.json").to_str().unwrap(),
        ])
        .output()
        .unwrap()
}

fn accept(dir: &Path) -> std::process::Output {
    Command::new("python3")
        .arg(root().join("bench/py/r16_accept.py"))
        .args([
            "--validated-cells",
            dir.join("out.json").to_str().unwrap(),
            "--parity",
            dir.join("parity.json").to_str().unwrap(),
            "--isolation",
            dir.join("isolation.json").to_str().unwrap(),
            "--out",
            dir.join("acceptance.json").to_str().unwrap(),
        ])
        .output()
        .unwrap()
}

#[test]
fn exact_three_cells_bind_metrics_provenance_and_separate_dependencies() {
    let dir = temp_dir();
    let reports = [
        report("grax", "embedded"),
        report("grax", "http"),
        report("neo4j", "bolt"),
    ];
    let output = run(&dir.0, &reports, &neo4j(), &ledger(), &health());
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let value: Value =
        serde_json::from_slice(&std::fs::read(dir.0.join("out.json")).unwrap()).unwrap();
    let rows = value["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 24);
    assert!(rows[..16]
        .iter()
        .all(
            |row| row["requires_capabilities"].as_array().unwrap().len() == 7
                && row["semantic_dependencies"].as_array().unwrap().len() == 2
        ));
    assert!(rows[16..]
        .iter()
        .all(|row| row["requires_capabilities"] == json!([])
            && row["semantic_dependencies"] == json!([])));
    let accepted = accept(&dir.0);
    assert!(
        accepted.status.success(),
        "{}",
        String::from_utf8_lossy(&accepted.stderr)
    );
    let handoff: Value =
        serde_json::from_slice(&std::fs::read(dir.0.join("acceptance.json")).unwrap()).unwrap();
    assert_eq!(handoff["numeric_rows"].as_array().unwrap().len(), 24);
    assert_eq!(handoff["accepted_plans"].as_array().unwrap().len(), 2);
    assert_eq!(handoff["multiset_findings"].as_array().unwrap().len(), 5);
    assert_eq!(handoff["count_findings"].as_array().unwrap().len(), 5);
    assert_eq!(
        handoff["sample"],
        json!({"cli_ops":1000,"batch":1000,
        "timed_statements_per_cell":1,"rows_per_statement":1000})
    );
}

#[test]
fn acceptance_rejects_tampering_splicing_and_failed_parity_without_output() {
    for mode in [
        "duplicate",
        "flatten",
        "caps",
        "parity",
        "isolation",
        "reload",
    ] {
        let dir = temp_dir();
        let reports = [
            report("grax", "embedded"),
            report("grax", "http"),
            report("neo4j", "bolt"),
        ];
        assert!(run(&dir.0, &reports, &neo4j(), &ledger(), &health())
            .status
            .success());
        match mode {
            "duplicate" => {
                let mut cells: Value =
                    serde_json::from_slice(&std::fs::read(dir.0.join("out.json")).unwrap())
                        .unwrap();
                cells["rows"][23] = cells["rows"][0].clone();
                write(&dir.0.join("out.json"), &cells);
            }
            "flatten" => {
                let mut cells: Value =
                    serde_json::from_slice(&std::fs::read(dir.0.join("out.json")).unwrap())
                        .unwrap();
                cells["rows"][0]["semantic_dependencies"] =
                    cells["rows"][0]["requires_capabilities"].clone();
                write(&dir.0.join("out.json"), &cells);
            }
            "caps" => {
                let mut cells: Value =
                    serde_json::from_slice(&std::fs::read(dir.0.join("out.json")).unwrap())
                        .unwrap();
                cells["rows"][0]["provenance"]["write_caps"]["max_mutations"] = json!(999);
                write(&dir.0.join("out.json"), &cells);
            }
            "parity" => {
                let mut value: Value =
                    serde_json::from_slice(&std::fs::read(dir.0.join("parity.json")).unwrap())
                        .unwrap();
                value["comparisons"][0]["equal"] = json!(false);
                write(&dir.0.join("parity.json"), &value);
            }
            "isolation" => {
                let mut value: Value =
                    serde_json::from_slice(&std::fs::read(dir.0.join("isolation.json")).unwrap())
                        .unwrap();
                value["events"][2]["run_id"] = json!("r15-ffffffffffffffffffffffffffffffff");
                write(&dir.0.join("isolation.json"), &value);
            }
            "reload" => {
                let mut cells: Value =
                    serde_json::from_slice(&std::fs::read(dir.0.join("out.json")).unwrap())
                        .unwrap();
                cells["reload_sha256"]["http"] = json!("f".repeat(64));
                write(&dir.0.join("out.json"), &cells);
            }
            _ => unreachable!(),
        }
        let accepted = accept(&dir.0);
        assert!(!accepted.status.success(), "accepted {mode}");
        assert!(!dir.0.join("acceptance.json").exists());
    }
}

#[test]
fn malformed_spliced_or_incomplete_evidence_fails_closed() {
    let mutations: Vec<Mutation> = vec![
        Box::new(|r, _, _, _| r[0]["legs"]["relationship_create"]["ops"] = json!(1000)),
        Box::new(|r, _, _, _| {
            r[1]["legs"]["relationship_create"]["provenance"]["unwind_caps"]["max_rows"] =
                json!(999)
        }),
        Box::new(|r, _, _, _| {
            r[2]["legs"]["relationship_create"]["provenance"]["neo4j"]["host_identity"]
                ["hostname"] = json!("spliced-host")
        }),
        Box::new(|r, _, _, _| {
            r[2]["legs"]["relationship_create"]["provenance"]["neo4j"]["run_id"] =
                json!("r15-ffffffffffffffffffffffffffffffff")
        }),
        Box::new(|_, n, _, _| {
            n["neo4j_image"]["container_image_id"] = json!(format!("sha256:{}", "e".repeat(64)))
        }),
        Box::new(|_, _, l, _| l["events"][3]["kind"] = json!("mutation_http")),
        Box::new(|_, _, l, _| l["events"][1]["artifact_sha256"] = json!("b".repeat(64))),
        Box::new(|_, _, _, h| {
            h["capabilities"]["entries"].as_array_mut().unwrap().pop();
        }),
    ];
    for mutate in mutations {
        let dir = temp_dir();
        let mut reports = [
            report("grax", "embedded"),
            report("grax", "http"),
            report("neo4j", "bolt"),
        ];
        let mut neo = neo4j();
        let mut isolation = ledger();
        let mut advertised = health();
        mutate(&mut reports, &mut neo, &mut isolation, &mut advertised);
        let output = run(&dir.0, &reports, &neo, &isolation, &advertised);
        assert!(!output.status.success());
        assert!(!dir.0.join("out.json").exists());
    }
}

#[test]
fn canonical_script_captures_and_validates_all_r16_provenance() {
    let source = std::fs::read_to_string(root().join("bench/run-all.sh")).unwrap();
    assert_eq!(source.matches("r16_neo4j_provenance.py").count(), 1);
    assert_eq!(source.matches("r16_evidence.py").count(), 1);
    assert_eq!(source.matches("r16_accept.py").count(), 1);
    assert!(source.contains("docker pull neo4j:5.26-community"));
    assert!(source.contains("--provenance \"$R16_NEO4J_PROVENANCE\""));
    assert!(source.contains("r16_event run_sealed"));
}

#[test]
fn neo4j_collector_binds_running_image_resources_settings_and_transport() {
    let dir = temp_dir();
    write(&dir.0.join("common.json"), &common());
    let docker = dir.0.join("docker");
    std::fs::write(
        &docker,
        format!(
            r#"#!/usr/bin/env python3
import sys
a=' '.join(sys.argv[1:])
if 'RepoDigests' in a: print('neo4j@sha256:{}')
elif a.startswith('image inspect'): print('sha256:{}')
elif '{{{{.Image}}}}' in a: print('sha256:{}')
elif 'MemorySwap' in a: print(12884901888)
elif 'Memory' in a: print(12884901888)
elif 'NanoCpus' in a: print(16000000000)
else: raise SystemExit(2)
"#,
            "c".repeat(64),
            "d".repeat(64),
            "d".repeat(64)
        ),
    )
    .unwrap();
    std::fs::set_permissions(&docker, std::fs::Permissions::from_mode(0o755)).unwrap();
    std::fs::write(dir.0.join("neo4j.py"), r#"__version__='6.0.2'
import os
class Result:
    def __iter__(self):
        count=int(os.environ.get('SETTING_COUNT','1'))
        mode=os.environ.get('SETTING_MODE','valid')
        rows=[{'name':f'db.setting.{i:05d}','value':'2 days','startupValue':'2 days','isExplicitlySet':False} for i in range(count)]
        if mode == 'empty-null':
            rows=[{'name':'db.setting.00000','value':'','startupValue':None,'isExplicitlySet':False}]
        elif mode == 'multiline-unicode':
            rows=[{'name':'server.jvm.additional','value':'-XX:+UseG1GC\n--enable-native-access=ALL-UNNAMED\tΩ','startupValue':'起動\n値','isExplicitlySet':True}]
        elif mode == 'utf8-boundary':
            rows=[{'name':'db.setting.00000','value':'é'*2048,'startupValue':None,'isExplicitlySet':False}]
        elif mode == 'unordered':
            rows=[{'name':'db.setting.00001','value':'x','startupValue':'x','isExplicitlySet':False},
                  {'name':'db.setting.00000','value':'x','startupValue':'x','isExplicitlySet':False}]
        elif mode == 'duplicate':
            rows=[{'name':'db.setting.00000','value':'x','startupValue':'x','isExplicitlySet':False},
                  {'name':'db.setting.00000','value':'y','startupValue':'y','isExplicitlySet':False}]
        elif mode == 'bad-name':
            rows=[{'name':'db.setting.\n00000','value':'x','startupValue':'x','isExplicitlySet':False}]
        elif mode == 'bad-type':
            rows=[{'name':'db.setting.00000','value':42,'startupValue':'x','isExplicitlySet':False}]
        elif mode == 'bad-bool':
            rows=[{'name':'db.setting.00000','value':True,'startupValue':'x','isExplicitlySet':False}]
        elif mode == 'bad-list':
            rows=[{'name':'db.setting.00000','value':['x'],'startupValue':'x','isExplicitlySet':False}]
        elif mode == 'bad-object':
            rows=[{'name':'db.setting.00000','value':{'x':'y'},'startupValue':'x','isExplicitlySet':False}]
        elif mode == 'overlong':
            rows=[{'name':'db.setting.00000','value':'é'*2049,'startupValue':'x','isExplicitlySet':False}]
        elif mode == 'surrogate':
            rows=[{'name':'db.setting.00000','value':'\ud800','startupValue':'x','isExplicitlySet':False}]
        return iter(rows)
class Session:
    def run(self, query):
        assert query == 'SHOW SETTINGS YIELD name, value, startupValue, isExplicitlySet ORDER BY name'
        return Result()
    def close(self): open(os.environ['CLOSE_LOG'],'a').write('session\n')
class Driver:
    def verify_connectivity(self): pass
    def get_server_info(self): return type('Info',(),{'agent':'Neo4j/5.26.0'})()
    def session(self, database): assert database == 'system'; return Session()
    def close(self): open(os.environ['CLOSE_LOG'],'a').write('driver\n')
class GraphDatabase:
    @staticmethod
    def driver(uri, auth): assert uri.startswith('bolt://'); return Driver()
"#).unwrap();
    let existing_path = std::env::var("PATH").unwrap();
    let output = Command::new("python3")
        .arg(root().join("bench/py/r16_neo4j_provenance.py"))
        .args([
            "--common",
            dir.0.join("common.json").to_str().unwrap(),
            "--out",
            dir.0.join("neo-out.json").to_str().unwrap(),
        ])
        .env("PATH", format!("{}:{existing_path}", dir.0.display()))
        .env("PYTHONPATH", &dir.0)
        .env("CLOSE_LOG", dir.0.join("closed.log"))
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let value: Value =
        serde_json::from_slice(&std::fs::read(dir.0.join("neo-out.json")).unwrap()).unwrap();
    assert_eq!(
        value["transport_identity"]["server_agent"],
        json!("Neo4j/5.26.0")
    );
    assert_eq!(value["resource_envelope"]["docker"]["cpus"], json!(16));
    assert_eq!(
        std::fs::read_to_string(dir.0.join("closed.log")).unwrap(),
        "session\ndriver\n"
    );
    assert!(!String::from_utf8_lossy(&output.stdout).contains("graxbench123"));

    let nullable = Command::new("python3")
        .arg(root().join("bench/py/r16_neo4j_provenance.py"))
        .args([
            "--common",
            dir.0.join("common.json").to_str().unwrap(),
            "--out",
            dir.0.join("nullable.json").to_str().unwrap(),
        ])
        .env("PATH", format!("{}:{existing_path}", dir.0.display()))
        .env("PYTHONPATH", &dir.0)
        .env("CLOSE_LOG", dir.0.join("closed.log"))
        .env("SETTING_MODE", "empty-null")
        .output()
        .unwrap();
    assert!(
        nullable.status.success(),
        "{}",
        String::from_utf8_lossy(&nullable.stderr)
    );
    let nullable_value: Value =
        serde_json::from_slice(&std::fs::read(dir.0.join("nullable.json")).unwrap()).unwrap();
    let setting = &nullable_value["durability"]["neo4j_settings"][0];
    assert_eq!(setting["value"], json!(""));
    assert_eq!(setting["startupValue"], Value::Null);

    let multiline = Command::new("python3")
        .arg(root().join("bench/py/r16_neo4j_provenance.py"))
        .args([
            "--common",
            dir.0.join("common.json").to_str().unwrap(),
            "--out",
            dir.0.join("multiline.json").to_str().unwrap(),
        ])
        .env("PATH", format!("{}:{existing_path}", dir.0.display()))
        .env("PYTHONPATH", &dir.0)
        .env("CLOSE_LOG", dir.0.join("closed.log"))
        .env("SETTING_MODE", "multiline-unicode")
        .output()
        .unwrap();
    assert!(
        multiline.status.success(),
        "{}",
        String::from_utf8_lossy(&multiline.stderr)
    );
    let multiline_value: Value =
        serde_json::from_slice(&std::fs::read(dir.0.join("multiline.json")).unwrap()).unwrap();
    let setting = &multiline_value["durability"]["neo4j_settings"][0];
    assert_eq!(
        setting["value"],
        json!("-XX:+UseG1GC\n--enable-native-access=ALL-UNNAMED\tΩ")
    );
    assert_eq!(setting["startupValue"], json!("起動\n値"));

    let boundary = Command::new("python3")
        .arg(root().join("bench/py/r16_neo4j_provenance.py"))
        .args([
            "--common",
            dir.0.join("common.json").to_str().unwrap(),
            "--out",
            dir.0.join("boundary.json").to_str().unwrap(),
        ])
        .env("PATH", format!("{}:{existing_path}", dir.0.display()))
        .env("PYTHONPATH", &dir.0)
        .env("CLOSE_LOG", dir.0.join("closed.log"))
        .env("SETTING_MODE", "utf8-boundary")
        .output()
        .unwrap();
    assert!(
        boundary.status.success(),
        "{}",
        String::from_utf8_lossy(&boundary.stderr)
    );
    let boundary_value: Value =
        serde_json::from_slice(&std::fs::read(dir.0.join("boundary.json")).unwrap()).unwrap();
    assert_eq!(
        boundary_value["durability"]["neo4j_settings"][0]["value"]
            .as_str()
            .unwrap()
            .len(),
        4096
    );

    for mode in [
        "unordered",
        "duplicate",
        "bad-name",
        "bad-type",
        "bad-bool",
        "bad-list",
        "bad-object",
        "overlong",
        "surrogate",
    ] {
        let rejected = Command::new("python3")
            .arg(root().join("bench/py/r16_neo4j_provenance.py"))
            .args([
                "--common",
                dir.0.join("common.json").to_str().unwrap(),
                "--out",
                dir.0.join(format!("{mode}.json")).to_str().unwrap(),
            ])
            .env("PATH", format!("{}:{existing_path}", dir.0.display()))
            .env("PYTHONPATH", &dir.0)
            .env("CLOSE_LOG", dir.0.join("closed.log"))
            .env("SETTING_MODE", mode)
            .output()
            .unwrap();
        assert!(!rejected.status.success(), "accepted {mode}");
        assert!(!String::from_utf8_lossy(&rejected.stderr).contains("2 days"));
    }

    let rejected = Command::new("python3")
        .arg(root().join("bench/py/r16_neo4j_provenance.py"))
        .args([
            "--common",
            dir.0.join("common.json").to_str().unwrap(),
            "--out",
            dir.0.join("oversized.json").to_str().unwrap(),
        ])
        .env("PATH", format!("{}:{existing_path}", dir.0.display()))
        .env("PYTHONPATH", &dir.0)
        .env("CLOSE_LOG", dir.0.join("closed.log"))
        .env("SETTING_COUNT", "4097")
        .output()
        .unwrap();
    assert!(!rejected.status.success());
    assert!(!dir.0.join("oversized.json").exists());
    assert_eq!(
        std::fs::read_to_string(dir.0.join("closed.log")).unwrap(),
        "session\ndriver\n".repeat(14)
    );
}
