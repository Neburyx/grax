//! The structured report artifact's typed row contract, derived complement, and structural floor.
#![forbid(unsafe_code)]

use serde_json::{json, Value};
use std::{
    path::{Path, PathBuf},
    process::Command,
    sync::atomic::{AtomicU64, Ordering},
};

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
    let path = std::env::temp_dir().join(format!(
        "grax-report-artifact-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir(&path).unwrap();
    TempDir(path)
}

fn common() -> Value {
    json!({
        "schema_version": 1, "run_id": "rep-0123456789abcdef0123456789abcdef",
        "commit_id": "0123456789abcdef0123456789abcdef01234567", "hostname": "bench-host",
        "cpu_ram_spec": {"architecture": "x86_64", "cpu_model": "fixture_cpu",
            "logical_cpus": 16, "ram_bytes": 68719476736u64},
        "toolchain": {"rustc": "rustc_1.90.0", "cargo": "cargo_1.90.0", "python": "3.13.5"},
        "storage_medium": "nvme", "dedicated_host_ack": true, "storage_medium_verified": true,
        "host_equivalence": {"instance_type": "c7i.4xlarge", "kernel_version": "6.8.0",
            "mount_options": "rw,noatime"},
        "durability": {"grax_mode": "Immediate"},
        "dataset_config": {"nodes": 10_000_000, "edges_per_node": 4, "seed": 6840143425043995324u64},
        "grax_artifact": {"commit_id": "0123456789abcdef0123456789abcdef01234567", "binaries": {
            "grax_write_sha256": "a".repeat(64), "grax_serve_sha256": "b".repeat(64)}},
    })
}

/// Manifest section 10's frozen outer envelope: 12 GiB, no additional swap, 16 cores.
fn os_envelope() -> Value {
    json!({"schema_version": 1, "platform": "linux", "architecture": "x86_64",
        "memory_max_bytes": 12884901888u64, "memory_swap_max_bytes": 0,
        "memory_accounting": true, "cpu_quota_micros_per_sec": 16000000,
        "cpu_quota_cores": 16, "cpu_accounting": true})
}

fn provenance() -> Value {
    json!({"common": common(), "resource_envelope": {
        "os": os_envelope(), "application": {"ceiling_mib": 11264, "cache_mib": 4096}},
        "write_caps": {"max_mutations": 1_000_000, "max_write_mib": 256},
        "sample_ops": 1000})
}

fn write_tuple() -> Value {
    json!({"engine": "grax", "transport": "embedded", "dialect": Value::Null, "leg": "update",
        "batch_size": Value::Null, "workload": Value::Null, "concurrency": Value::Null})
}

/// The eight statistical metrics of `cell.write.update_embedded`, one row each.
fn rows() -> Vec<Value> {
    [
        "ops_per_sec",
        "mean_ms",
        "p50_ms",
        "p90_ms",
        "p99_ms",
        "max_ms",
        "rows_total",
        "wall_secs",
    ]
    .into_iter()
    .map(|metric| {
        json!({"cell_id": "cell.write.update_embedded", "tuple": write_tuple(),
            "qualifiers": {}, "metric_id": format!("metric.{metric}"), "value": 1.0,
            "provenance": provenance()})
    })
    .collect()
}

fn neo4j_common() -> Value {
    let mut common = common();
    let object = common.as_object_mut().unwrap();
    object.remove("grax_artifact");
    object.insert(
        "neo4j_image".into(),
        json!({"tag": "neo4j:5.26-community", "registry_digest": format!("sha256:{}", "c".repeat(64)),
            "pulled_local_image_id": format!("sha256:{}", "d".repeat(64)),
            "container_image_id": format!("sha256:{}", "d".repeat(64))}),
    );
    object.insert(
        "durability".into(),
        json!({"grax_mode": "Immediate", "neo4j_settings": [
            {"name": "db.tx_log.rotation.size", "value": "256M", "startupValue": "256M",
             "isExplicitlySet": false},
            {"name": "server.memory.heap.max_size", "value": "8G", "startupValue": "8G",
             "isExplicitlySet": true}]}),
    );
    common
}

/// `sample_ops` is manifest section 5's pinned count for the coordinate: 2,000 for a warm full-sweep
/// non-scan read, 200 for a cold read.
fn read_row(cell_id: &str, cache_state: &str, dialect: &str, common: Value, http: bool) -> Value {
    let engine = if cell_id.contains("neo4j") {
        "neo4j"
    } else {
        "grax"
    };
    let transport = if cell_id.contains("neo4j") {
        "bolt"
    } else if http {
        "http"
    } else {
        "embedded"
    };
    let sample_ops = if cache_state == "cold" { 200 } else { 2000 };
    // Section 5.2 lets the Grax HTTP path record each OS-level ceiling as an explicit null when its
    // own accounting finds none; the fields stay present. Neo4j reports Docker's own values instead.
    let (os, application) = if engine == "neo4j" {
        (
            json!({"schema_version": 1, "platform": "linux", "architecture": "x86_64",
                "memory_bytes": 12884901888u64, "memory_swap_bytes": 12884901888u64, "cpus": 16}),
            json!({"page_cache_gib": 8, "heap_gib": 3}),
        )
    } else if http {
        let mut record = os_envelope();
        for field in [
            "memory_max_bytes",
            "memory_swap_max_bytes",
            "memory_accounting",
            "cpu_quota_micros_per_sec",
            "cpu_quota_cores",
            "cpu_accounting",
        ] {
            record[field] = Value::Null;
        }
        (record, json!({"ceiling_mib": 11264, "cache_mib": 4096}))
    } else {
        (
            os_envelope(),
            json!({"ceiling_mib": 11264, "cache_mib": 4096}),
        )
    };
    let mut provenance = json!({"common": common,
        "resource_envelope": {"os": os, "application": application},
        "sample_ops": sample_ops});
    if http {
        provenance["http_byte_caps"] =
            json!({"max_request_bytes": 4194304, "max_response_bytes": 67108864});
    }
    json!({"cell_id": cell_id, "tuple": {"engine": engine, "transport": transport,
        "dialect": dialect, "leg": Value::Null, "batch_size": Value::Null,
        "workload": "point_lookup", "concurrency": 1},
        "qualifiers": {"cache_state": cache_state}, "metric_id": "metric.p99_ms", "value": 1.0,
        "provenance": provenance})
}

/// A mixed-engine artifact: the Grax write cell, a warm Grax HTTP read, a cold Grax embedded read,
/// and a warm Neo4j Bolt read — the four provenance-applicability shapes the seam must tell apart.
fn mixed_rows() -> Vec<Value> {
    let mut rows = rows();
    rows.push(read_row(
        "cell.read.grax_http_literal",
        "warm",
        "grax_literal",
        common(),
        true,
    ));
    rows.push(read_row(
        "cell.read.grax_embedded_literal",
        "cold",
        "literal",
        common(),
        false,
    ));
    rows.push(read_row(
        "cell.read.neo4j_bolt_param",
        "warm",
        "neo4j_param",
        neo4j_common(),
        false,
    ));
    rows
}

fn complement() -> Value {
    json!([
        {"cell_id": "cell.write.adjacency_large_batch_neo4j", "classification": "excluded",
         "exclusion_reason": "dimension-inapplicable"},
        {"cell_id": "cell.write.adjacency_small_batch_neo4j", "classification": "excluded",
         "exclusion_reason": "dimension-inapplicable"},
        {"cell_id": "cell.write.batch_txn_http", "classification": "excluded",
         "exclusion_reason": "out-of-scope-capability"},
        {"cell_id": "cell.write.update_unwind_bolt", "classification": "excluded",
         "exclusion_reason": "dimension-inapplicable"},
    ])
}

fn capability_matrix() -> Value {
    Value::Array(
        grax_query::production_capability_matrix()
            .unwrap()
            .entries()
            .iter()
            .map(|entry| {
                json!({"id": entry.id().as_str(), "metadata": entry.metadata().entries().iter()
                    .map(|(key, value)| json!({"key": key, "value": value}))
                    .collect::<Vec<_>>()})
            })
            .collect(),
    )
}

fn supplemental() -> Value {
    const FACTS: [&str; 29] = [
        "load.l1.grax.node_rate_per_sec",
        "load.l1.grax.node_secs",
        "load.l1.neo4j.node_rate_per_sec",
        "load.l1.neo4j.node_secs",
        "load.l2.grax.node_rate_per_sec",
        "load.l2.grax.node_secs",
        "load.l2.neo4j.node_rate_per_sec",
        "load.l2.neo4j.node_secs",
        "load.l3.grax.index_secs",
        "load.l3.neo4j.index_secs",
        "load.l4.grax.edge_rate_per_sec",
        "load.l4.grax.edge_secs",
        "load.l4.neo4j.edge_rate_per_sec",
        "load.l4.neo4j.edge_secs",
        "load.l5.neo4j.edge_rate_per_sec",
        "load.l5.neo4j.edge_secs",
        "load.l6.grax.edge_rate_per_sec",
        "load.l6.grax.edge_secs",
        "load.l7.neo4j.import_secs",
        "load.l7.neo4j.index_secs",
        "load.total.grax_secs",
        "load.total.neo4j_secs",
        "parity.checks",
        "parity.failures",
        "storage.grax.bytes_per_element",
        "storage.grax.logical_bytes",
        "storage.grax.physical_bytes",
        "storage.neo4j.live_bytes",
        "storage.neo4j.tx_log_bytes",
    ];
    Value::Array(
        FACTS
            .into_iter()
            .map(|fact_id| {
                let value = match fact_id {
                    "parity.checks" => json!(10),
                    "parity.failures" => json!(0),
                    _ => Value::Null,
                };
                json!({"fact_id": fact_id, "value": value})
            })
            .collect(),
    )
}

fn artifact() -> Value {
    json!({"schema_version": 1, "kind": "benchmark_report_artifact", "rows": mixed_rows(),
        "adjacency_candidates": [], "excluded_cells": complement(), "supplemental": supplemental(),
        "capability_matrix": capability_matrix()})
}

/// Run the validator over `document`; returns the exit status and the emitted artifact, if any.
fn validate(document: &Value) -> (bool, Option<Value>, String) {
    let dir = temp_dir();
    let input = dir.0.join("in.json");
    let out = dir.0.join("out.json");
    std::fs::write(&input, serde_json::to_vec(document).unwrap()).unwrap();
    let output = Command::new("python3")
        .arg(root().join("bench/py/report_artifact.py"))
        .arg("--artifact")
        .arg(&input)
        .arg("--out")
        .arg(&out)
        .output()
        .unwrap();
    let emitted = std::fs::read(&out)
        .ok()
        .map(|raw| serde_json::from_slice(&raw).unwrap());
    (
        output.status.success(),
        emitted,
        String::from_utf8_lossy(&output.stderr).into_owned(),
    )
}

fn rejects(label: &str, mutate: impl Fn(&mut Value)) {
    let mut document = artifact();
    mutate(&mut document);
    let (ok, emitted, stderr) = validate(&document);
    assert!(!ok, "{label} was accepted; stderr: {stderr}");
    assert!(emitted.is_none(), "{label} left an output artifact behind");
}

#[test]
fn every_row_round_trips_through_cell_tuple_qualifier_metric_and_provenance() {
    let (ok, emitted, stderr) = validate(&artifact());
    assert!(ok, "{stderr}");
    let emitted = emitted.expect("an accepted artifact must be written");
    assert_eq!(emitted["kind"], "benchmark_report_artifact");
    assert_eq!(emitted["rows"].as_array().unwrap().len(), 11);
    assert_eq!(
        emitted["rows"].as_array().unwrap().len(),
        mixed_rows().len()
    );
    assert!(emitted["producer_readiness"].as_array().unwrap().len() > 20);

    rejects("an unknown cell identity", |doc| {
        doc["rows"][0]["cell_id"] = json!("cell.write.not_a_cell");
    });
    rejects("a cache-state qualifier on a write cell", |doc| {
        doc["rows"][0]["qualifiers"] = json!({"cache_state": "warm"});
    });
    rejects("an unfrozen qualifier key", |doc| {
        doc["rows"][0]["qualifiers"] = json!({"warmth": "warm"});
    });
    rejects("a tuple missing one of the seven dimensions", |doc| {
        doc["rows"][0]["tuple"]
            .as_object_mut()
            .unwrap()
            .remove("dialect");
    });
    rejects("a tuple outside the cell's declared coordinates", |doc| {
        doc["rows"][0]["tuple"]["transport"] = json!("http");
    });
    rejects("a metric that does not belong to the cell", |doc| {
        doc["rows"][0]["metric_id"] = json!("metric.speedup_ratio");
    });
    rejects("a non-positive metric value", |doc| {
        doc["rows"][0]["value"] = json!(0);
    });
    rejects("a missing applicable provenance key", |doc| {
        doc["rows"][0]["provenance"]
            .as_object_mut()
            .unwrap()
            .remove("write_caps");
    });
    rejects("an inapplicable provenance key", |doc| {
        doc["rows"][0]["provenance"]["http_byte_caps"] =
            json!({"max_request_bytes": 4194304, "max_response_bytes": 67108864});
    });
    rejects("an inapplicable engine identity field", |doc| {
        doc["rows"][0]["provenance"]["common"]["neo4j_image"] = json!({"tag": "neo4j:5",
            "registry_digest": "sha256:0", "pulled_local_image_id": "sha256:1",
            "container_image_id": "sha256:1"});
    });
    rejects("an oversized artifact input", |doc| {
        let one = doc["rows"][0].clone();
        let rows = doc["rows"].as_array_mut().unwrap();
        while rows.len() < 400 {
            rows.push(one.clone());
        }
    });
    rejects("a duplicate measurement-row identity", |doc| {
        let duplicate = doc["rows"][0].clone();
        doc["rows"].as_array_mut().unwrap().push(duplicate);
    });
    rejects("a spliced producer identity", |doc| {
        doc["rows"][1]["provenance"]["common"]["hostname"] = json!("other-host");
    });
    rejects("an excluded cell publishing a measurement", |doc| {
        doc["rows"] = json!([{"cell_id": "cell.write.update_unwind_bolt", "tuple": {
            "engine": "neo4j", "transport": "bolt", "dialect": "cypher", "leg": "update_unwind",
            "batch_size": 1000, "workload": Value::Null, "concurrency": Value::Null},
            "qualifiers": {}, "metric_id": "metric.wall_secs", "value": 1.0,
            "provenance": provenance()}]);
    });
    rejects(
        "an unclaimed adjacency cell publishing a measurement row",
        |doc| {
            doc["rows"] = json!([{"cell_id": "cell.write.adjacency_small_batch_grax_embedded",
            "tuple": {"engine": "grax", "transport": "embedded", "dialect": Value::Null,
                "leg": "adjacency_small_batch", "batch_size": 100, "workload": Value::Null,
                "concurrency": Value::Null},
            "qualifiers": {}, "metric_id": "metric.wall_secs", "value": 1.0,
            "provenance": provenance()}]);
        },
    );
    rejects("a non-integer sample size", |doc| {
        doc["rows"][0]["provenance"]["sample_ops"] = json!(1000.0);
    });
    rejects("a short write sample", |doc| {
        for index in 0..8 {
            doc["rows"][index]["provenance"]["sample_ops"] = json!(500);
        }
    });
    rejects("a warm read run at the cold sample size", |doc| {
        doc["rows"][8]["provenance"]["sample_ops"] = json!(200);
    });
    rejects("a cold read run at the full-sweep sample size", |doc| {
        doc["rows"][9]["provenance"]["sample_ops"] = json!(2000);
    });
    rejects("one instance reporting conflicting provenance", |doc| {
        doc["rows"][1]["provenance"]["write_caps"]["max_write_mib"] = json!(512);
    });
    rejects("a free-form key inside the resource envelope", |doc| {
        doc["rows"][0]["provenance"]["resource_envelope"]["notes"] = json!("ran on my laptop");
    });
    rejects("an unfrozen application envelope", |doc| {
        doc["rows"][0]["provenance"]["resource_envelope"]["application"]["cache_mib"] = json!(8192);
    });
    rejects("an unverified outer envelope", |doc| {
        doc["rows"][0]["provenance"]["resource_envelope"]["os"]["memory_max_bytes"] =
            json!(68719476736u64);
    });
    rejects("a reported-but-unfrozen HTTP ceiling", |doc| {
        doc["rows"][8]["provenance"]["resource_envelope"]["os"]["cpu_quota_cores"] = json!(32);
    });
    rejects(
        "an envelope architecture disagreeing with the identity",
        |doc| {
            doc["rows"][0]["provenance"]["resource_envelope"]["os"]["architecture"] =
                json!("aarch64");
        },
    );
    rejects("a wholly absent OS envelope record", |doc| {
        doc["rows"][8]["provenance"]["resource_envelope"]["os"] = Value::Null;
    });
    rejects(
        "an absent OS ceiling on a path that always has one",
        |doc| {
            doc["rows"][0]["provenance"]["resource_envelope"]["os"]["memory_max_bytes"] =
                Value::Null;
        },
    );
    rejects("an omitted rather than nulled OS field", |doc| {
        doc["rows"][8]["provenance"]["resource_envelope"]["os"]
            .as_object_mut()
            .unwrap()
            .remove("cpu_accounting");
    });
    rejects("a systemd-shaped Neo4j envelope", |doc| {
        doc["rows"][10]["provenance"]["resource_envelope"]["os"] = os_envelope();
    });
    rejects("a Docker-shaped Grax envelope", |doc| {
        doc["rows"][0]["provenance"]["resource_envelope"]["os"] = json!({"schema_version": 1, "platform": "linux", "architecture": "x86_64",
                "memory_bytes": 12884901888u64, "memory_swap_bytes": 12884901888u64, "cpus": 16});
    });
    rejects(
        "a Neo4j envelope claiming swap beyond its memory ceiling",
        |doc| {
            doc["rows"][10]["provenance"]["resource_envelope"]["os"]["memory_swap_bytes"] =
                json!(25769803776u64);
        },
    );
    rejects("Grax's application envelope on a Neo4j cell", |doc| {
        doc["rows"][10]["provenance"]["resource_envelope"]["application"] =
            json!({"ceiling_mib": 11264, "cache_mib": 4096});
    });
    rejects("unfrozen write caps", |doc| {
        doc["rows"][0]["provenance"]["write_caps"]["max_mutations"] = json!(2_000_000);
    });
    rejects("unfrozen HTTP byte caps", |doc| {
        doc["rows"][8]["provenance"]["http_byte_caps"]["max_response_bytes"] = json!(1024);
    });
    rejects("a non-boolean Neo4j setting explicitness", |doc| {
        doc["rows"][10]["provenance"]["common"]["durability"]["neo4j_settings"][0]
            ["isExplicitlySet"] = json!(1);
    });
    rejects("a same-engine spliced Grax artifact", |doc| {
        doc["rows"][8]["provenance"]["common"]["grax_artifact"]["binaries"]["grax_serve_sha256"] =
            json!("c".repeat(64));
    });
    rejects("an unpinned Neo4j comparison image", |doc| {
        doc["rows"][10]["provenance"]["common"]["neo4j_image"]["tag"] =
            json!("neo4j:5.27-community");
    });
    rejects("a malformed Neo4j image digest", |doc| {
        doc["rows"][10]["provenance"]["common"]["neo4j_image"]["registry_digest"] = json!("latest");
    });
    rejects(
        "a Neo4j image pulled and run under different identities",
        |doc| {
            doc["rows"][10]["provenance"]["common"]["neo4j_image"]["container_image_id"] =
                json!(format!("sha256:{}", "e".repeat(64)));
        },
    );
    rejects("a missing Neo4j durability capture", |doc| {
        doc["rows"][10]["provenance"]["common"]["durability"] = json!({"grax_mode": "Immediate"});
    });
    rejects("a re-projected Neo4j durability capture", |doc| {
        doc["rows"][10]["provenance"]["common"]["durability"]["neo4j_settings"][0]
            .as_object_mut()
            .unwrap()
            .remove("startupValue");
    });
    rejects("a resorted Neo4j durability capture", |doc| {
        let settings = doc["rows"][10]["provenance"]["common"]["durability"]["neo4j_settings"]
            .as_array_mut()
            .unwrap();
        settings.reverse();
    });
    rejects("a Grax row carrying the Neo4j durability capture", |doc| {
        doc["rows"][0]["provenance"]["common"]["durability"]["neo4j_settings"] = json!([]);
    });
}

#[test]
fn the_complement_is_derived_from_the_typed_relation_and_only_its_three_reasons() {
    let (ok, emitted, stderr) = validate(&artifact());
    assert!(ok, "{stderr}");
    assert_eq!(emitted.unwrap()["excluded_cells"], complement());

    rejects("a dropped exclusion", |doc| {
        doc["excluded_cells"].as_array_mut().unwrap().pop();
    });
    rejects("a publishable cell smuggled into the complement", |doc| {
        doc["excluded_cells"].as_array_mut().unwrap().push(
            json!({"cell_id": "cell.write.update_embedded", "classification": "excluded",
                "exclusion_reason": "out-of-scope-capability"}),
        );
    });
    rejects(
        "an unclaimed adjacency cell reclassified as excluded",
        |doc| {
            doc["excluded_cells"].as_array_mut().unwrap().push(
                json!({"cell_id": "cell.write.adjacency_small_batch_grax_embedded",
                "classification": "excluded", "exclusion_reason": "dimension-inapplicable"}),
            );
        },
    );
    rejects("the harness-gap exclusion reason", |doc| {
        doc["excluded_cells"][0]["exclusion_reason"] = json!("harness-gap");
    });
    rejects("the producer-not-implemented exclusion reason", |doc| {
        doc["excluded_cells"][0]["exclusion_reason"] = json!("producer-not-implemented");
    });
    rejects("a legal reason applied to the wrong rule", |doc| {
        doc["excluded_cells"][3]["exclusion_reason"] = json!("engine-asymmetry");
    });
    rejects("a reason outside the closed set", |doc| {
        doc["excluded_cells"][0]["exclusion_reason"] = json!("not-measured-yet");
    });
    rejects("a complement entry naming no known cell", |doc| {
        doc["excluded_cells"][0]["cell_id"] = json!("cell.write.not_a_cell");
    });
    rejects("an entry for a cell rule W3 never mints", |doc| {
        doc["excluded_cells"][0]["cell_id"] = json!("cell.write.adjacency_small_batch_grax_http");
    });
    rejects("a duplicated complement entry", |doc| {
        let duplicate = doc["excluded_cells"][0].clone();
        doc["excluded_cells"]
            .as_array_mut()
            .unwrap()
            .push(duplicate);
    });
    rejects("a complement entry with inexact fields", |doc| {
        doc["excluded_cells"][0]["note"] = json!("deferred");
    });

    // The derivation must evaluate W1-W3 over every family, not just the ones already marked
    // excluded, or a mis-marked coordinate would silently vanish from the complement.
    let output = rule("good");
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(String::from_utf8_lossy(&output.stdout).trim(), "4");
    for mode in [
        "w2_marked_publishable",
        "admissible_marked_excluded",
        "wrong_rule_recorded",
        "w3_family_minted",
    ] {
        assert!(
            !rule(mode).status.success(),
            "a {mode} registry was accepted"
        );
    }
}

/// Drive the derivation directly so a mis-classified registry entry can be rejected.
const RULE_DRIVER: &str = r#"
import sys
sys.path.insert(0, sys.argv[1])
import report_artifact as ra, report_surface as rs
mode = sys.argv[2]
def rekey(key, **fields):
  rs.FAMILIES[key] = rs.FAMILIES[key]._replace(**fields)
if mode == "good":
  print(len(ra.derive_complement()))
  raise SystemExit(0)
if mode == "w2_marked_publishable":
  rekey(("cell.write.update_unwind_bolt", None), classification="publishable",
        exclusion_reason=None, exclusion_rule=None)
elif mode == "admissible_marked_excluded":
  rekey(("cell.write.update_embedded", None), classification="excluded",
        exclusion_reason="dimension-inapplicable", exclusion_rule="W2")
elif mode == "wrong_rule_recorded":
  rekey(("cell.write.batch_txn_http", None), exclusion_rule="W2")
elif mode == "w3_family_minted":
  family = rs.FAMILIES[("cell.write.adjacency_small_batch_grax_embedded", None)]
  rs.FAMILIES[("cell.write.adjacency_small_batch_grax_http", None)] = family._replace(
      cell_id="cell.write.adjacency_small_batch_grax_http", transport="http")
try:
  ra.derive_complement()
except ra.ArtifactError:
  raise SystemExit(1)
raise SystemExit(0)
"#;

fn rule(mode: &str) -> std::process::Output {
    Command::new("python3")
        .args([
            "-c",
            RULE_DRIVER,
            root().join("bench/py").to_str().unwrap(),
            mode,
        ])
        .output()
        .unwrap()
}

/// Drive `validate_minimum` directly so a mutated floor can be rejected without a whole artifact.
const FLOOR_DRIVER: &str = r#"
import sys
sys.path.insert(0, sys.argv[1])
import report_artifact as ra, report_surface as rs
mode = sys.argv[2]
if mode == "good":
  floor = rs.MINIMUM_PUBLISHABLE_SET
  assert floor, "floor is empty"
  print(len(floor), len(rs.minimum_coordinates()))
  raise SystemExit(0 if ra.validate_minimum(ra.derive_complement()) == floor else 1)
if mode == "empty":
  rs.MINIMUM_PUBLISHABLE_SET = ()
elif mode == "unknown":
  rs.MINIMUM_PUBLISHABLE_SET = (("cell.read.not_a_cell", "warm"),)
elif mode == "excluded":
  rs.MINIMUM_PUBLISHABLE_SET = (("cell.write.update_unwind_bolt", None),)
elif mode == "cold":
  rs.MINIMUM_PUBLISHABLE_SET = (("cell.read.grax_embedded_literal", "cold"),)
try:
  ra.validate_minimum(ra.derive_complement())
except ra.ArtifactError:
  raise SystemExit(1)
raise SystemExit(0)
"#;

fn floor(mode: &str) -> std::process::Output {
    Command::new("python3")
        .args([
            "-c",
            FLOOR_DRIVER,
            root().join("bench/py").to_str().unwrap(),
            mode,
        ])
        .output()
        .unwrap()
}

#[test]
fn the_minimum_publishable_set_is_structural_and_not_vacuously_satisfiable() {
    let output = floor("good");
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(String::from_utf8_lossy(&output.stdout).trim(), "6 66");

    for mode in ["empty", "unknown", "excluded", "cold"] {
        assert!(
            !floor(mode).status.success(),
            "a {mode} minimum publishable set was accepted"
        );
    }
}

/// Build complete artifacts from the typed Python registry itself. The Rust fixture supplies only
/// already-validated provenance exemplars; no cell or readiness inventory is duplicated here.
const P2_DRIVER: &str = r#"
import copy, json, pathlib, sys, tempfile
sys.path.insert(0, sys.argv[1])
import report_artifact as ra, report_surface as rs, summarize

seed = json.loads(pathlib.Path(sys.argv[2]).read_text())
mode = sys.argv[3]
seed_rows = seed["rows"]

def template(family):
  if family.engine == "neo4j":
    row = seed_rows[10]
  elif family.transport == "http":
    row = seed_rows[8]
  elif family.kind == "read":
    row = seed_rows[9]
  else:
    row = seed_rows[0]
  provenance = copy.deepcopy(row["provenance"])
  if family.engine == "grax" and family.kind == "write":
    provenance["write_caps"] = copy.deepcopy(seed_rows[0]["provenance"]["write_caps"])
    if family.leg == "adjacency_ingest_large_batch":
      provenance["write_caps"]["max_mutations"] = 1200000
  else:
    provenance.pop("write_caps", None)
  if family.transport == "http":
    provenance["http_byte_caps"] = {
      "max_request_bytes": 4194304, "max_response_bytes": 67108864}
  else:
    provenance.pop("http_byte_caps", None)
  if family.leg in rs.UNWIND_LEGS and family.engine == "grax":
    provenance["unwind_caps"] = {
      "max_unwind_list_len": 1000000, "max_rows": 1000000}
  else:
    provenance.pop("unwind_caps", None)
  provenance.pop("baseline_id", None)
  return provenance

def complete_rows():
  rows = []
  for family in rs.FAMILIES.values():
    if family.classification != "publishable" or family.producer_readiness != "ready":
      continue
    if family.leg in rs.ADJACENCY_LEGS:
      continue
    qualifiers = {} if family.cache_state is None else {"cache_state": family.cache_state}
    for coordinate in rs.coordinates(family):
      provenance = template(family)
      provenance["sample_ops"] = rs.expected_sample_ops(family, coordinate)
      for metric in family.metrics:
        rows.append({"cell_id": family.cell_id, "tuple": copy.deepcopy(coordinate),
          "qualifiers": copy.deepcopy(qualifiers), "metric_id": metric, "value": 1.25,
          "provenance": copy.deepcopy(provenance)})
  return rows

def candidate(family, kind="baseline"):
  provenance = template(family)
  provenance.pop("sample_ops", None)
  provenance["baseline_id"] = ra.ADJACENCY_BASELINE_ID
  values = [100.0, 120.0, 110.0]
  repetitions = [
    {"attempt_index": i + 1, "valid": True, "invalidity_reason": None,
     "decile_10_value": value, "provenance": copy.deepcopy(provenance)}
    for i, value in enumerate(values)
  ]
  return {"candidate_kind": kind, "cell_id": family.cell_id,
    "tuple": copy.deepcopy(rs.coordinates(family)[0]), "qualifiers": {},
    "metric_id": family.metrics[0], "repetitions": repetitions,
    "reported_value": 110.0, "provenance": provenance}

def document(candidates=None):
  return {"schema_version": 1, "kind": "benchmark_report_artifact",
    "rows": complete_rows(), "adjacency_candidates": candidates or [],
    "excluded_cells": copy.deepcopy(seed["excluded_cells"]),
    "capability_matrix": copy.deepcopy(seed["capability_matrix"]),
    "supplemental": [
      {"fact_id": fact_id, "value": (
        10 if fact_id == "parity.checks" else
        0 if fact_id == "parity.failures" else None)}
      for fact_id in ra.SUPPLEMENTAL_FACTS]}

def rejected(fn):
  try:
    fn()
  except (ra.ArtifactError, OSError):
    return
  raise AssertionError("invalid artifact was accepted")

if mode == "complete":
  doc = document()
  canonical = ra.validate_publication(doc)
  # sub-slice 4h, Story 6 promoted R15's own two update_unwind cells from qualified-unclaimed to
  # ready -- no family uses that state any more, so the sibling assertion this line once made
  # (any(state == "qualified-unclaimed")) is now vacuously false and was removed.
  assert any(e["state"] == "not-ready" for e in canonical["producer_readiness"])
  print(len(canonical["rows"]))
elif mode == "supplemental_registry":
  canonical = ra.validate_publication(document())
  assert [entry["fact_id"] for entry in canonical["supplemental"]] == sorted(
    ra.SUPPLEMENTAL_FACTS)
  assert all(set(entry) == {"fact_id", "value", "section", "label", "unit", "note",
    "value_kind", "nullable", "render_template"} for entry in canonical["supplemental"])
  assert ra.validate_publication(canonical) == canonical
  mutations = []
  missing = document(); missing["supplemental"].pop(); mutations.append(missing)
  duplicate = document(); duplicate["supplemental"][-1] = copy.deepcopy(
    duplicate["supplemental"][0]); mutations.append(duplicate)
  unknown = document(); unknown["supplemental"][0]["fact_id"] = "load.unknown"; mutations.append(unknown)
  for field, value in (
      ("section", "load"), ("label", "Grax supports MERGE"), ("unit", "/private/token"),
      ("note", "password=secret"), ("raw_query", "MATCH (n) RETURN n")):
    changed = document(); changed["supplemental"][0][field] = value; mutations.append(changed)
  for fact_id, value in (
      ("parity.checks", None), ("parity.checks", 1.5), ("parity.checks", True),
      ("parity.failures", -1), ("load.l1.grax.node_secs", -0.1),
      ("load.l1.grax.node_secs", float("inf"))):
    changed = document()
    next(entry for entry in changed["supplemental"] if entry["fact_id"] == fact_id)["value"] = value
    mutations.append(changed)
  canonical_override = canonical
  canonical_override = copy.deepcopy(canonical_override)
  canonical_override["supplemental"][0]["label"] = "template drift"
  mutations.append(canonical_override)
  # Phase R Slice 8j-C3: a legacy ID normalizes to its canonical fact -- raw, or carrying the
  # presentation it was published with -- and an equal dual pair is one fact, never two.
  def entry_for(doc, fact_id):
    return next(entry for entry in doc["supplemental"] if entry["fact_id"] == fact_id)
  for legacy_id, (canonical_id, presentation) in ra.LEGACY_SUPPLEMENTAL_FACTS.items():
    legacy_raw = document(); entry_for(legacy_raw, canonical_id)["fact_id"] = legacy_id
    assert ra.validate_publication(legacy_raw) == canonical
    legacy_published = copy.deepcopy(canonical)
    entry = entry_for(legacy_published, canonical_id)
    entry["fact_id"] = legacy_id; entry.update(presentation)
    assert ra.validate_publication(legacy_published) == canonical
    dual = document(); dual["supplemental"].append({"fact_id": legacy_id, "value": None})
    assert ra.validate_publication(dual) == canonical
    conflict = document(); entry_for(conflict, canonical_id)["value"] = 7
    conflict["supplemental"].append({"fact_id": legacy_id, "value": 8})
    mutations.append(conflict)
    drifted = copy.deepcopy(canonical); entry_for(drifted, canonical_id)["fact_id"] = legacy_id
    mutations.append(drifted)
    repeated = document(); entry_for(repeated, canonical_id)["fact_id"] = legacy_id
    repeated["supplemental"].append({"fact_id": legacy_id, "value": None})
    mutations.append(repeated)
  all_duals = document()
  all_duals["supplemental"].extend(
    {"fact_id": legacy_id, "value": None} for legacy_id in ra.LEGACY_SUPPLEMENTAL_FACTS)
  assert len(all_duals["supplemental"]) == len(ra.SUPPLEMENTAL_FACTS) + 2
  assert ra.validate_publication(all_duals) == canonical
  for changed in mutations:
    rejected(lambda changed=changed: ra.validate_publication(changed))
elif mode == "missing":
  doc = document()
  doc["rows"].pop()
  rejected(lambda: ra.validate_publication(doc))
elif mode == "excluded":
  doc = document()
  row = copy.deepcopy(doc["rows"][0])
  row["cell_id"] = "cell.write.batch_txn_http"
  row["tuple"] = {"engine":"grax","transport":"http","leg":"batch_txn","workload":None,
    "dialect":None,"concurrency":None,"batch_size":1000}
  row["qualifiers"] = {}
  doc["rows"].append(row)
  rejected(lambda: ra.validate_publication(doc))
elif mode == "tuple_bool":
  doc = document()
  assert doc["rows"][0]["tuple"]["concurrency"] == 1
  doc["rows"][0]["tuple"]["concurrency"] = True
  rejected(lambda: ra.validate_publication(doc))
elif mode == "integer_contracts":
  base = document()
  grax_write_index = next(i for i, row in enumerate(base["rows"])
    if row["tuple"]["engine"] == "grax" and row["tuple"]["leg"] is not None)
  neo_index = next(i for i, row in enumerate(base["rows"])
    if row["tuple"]["engine"] == "neo4j")
  mutations = [
    lambda doc: doc.update(schema_version=True),
    lambda doc: doc["rows"][0]["provenance"]["common"].update(schema_version=True),
    lambda doc: doc["rows"][0]["provenance"]["common"]["dataset_config"].update(nodes=10000000.0),
    lambda doc: doc["rows"][0]["provenance"]["resource_envelope"]["os"].update(schema_version=True),
    lambda doc: doc["rows"][0]["provenance"]["resource_envelope"]["application"].update(
      ceiling_mib=11264.0),
    lambda doc: doc["rows"][grax_write_index]["provenance"]["write_caps"].update(
      max_mutations=True),
  ]
  mutations.append(lambda doc: doc["rows"][neo_index]["provenance"]["resource_envelope"]["os"].update(
    cpus=16.0))
  for mutate in mutations:
    doc = document()
    mutate(doc)
    rejected(lambda doc=doc: ra.validate_publication(doc))
elif mode == "full_settings":
  settings = [
    {"name": "setting.%04d" % i, "value": "x" * 96, "startupValue": "x" * 96,
     "isExplicitlySet": i % 2 == 0}
    for i in range(500)
  ]
  seed_rows[10]["provenance"]["common"]["durability"]["neo4j_settings"] = settings
  doc = document()
  encoded = json.dumps(doc, sort_keys=True, separators=(",", ":")).encode()
  assert len(encoded) > 2 * 1024 * 1024
  assert len(encoded) < ra.MAX_INPUT
  ra.validate_publication(doc)
elif mode.startswith("adjacency"):
  keys = [
    ("cell.write.adjacency_small_batch_grax_embedded", None),
    ("cell.write.adjacency_large_batch_grax_embedded", None),
  ]
  family = rs.FAMILIES[keys[0]]
  if mode == "adjacency_current":
    assert ra.validate_publication(document())["adjacency_candidates"] == []
  elif mode == "adjacency_early":
    rejected(lambda: ra.validate_publication(document([candidate(family)])))
  else:
    for key in keys:
      rs.FAMILIES[key] = rs.FAMILIES[key]._replace(producer_readiness="ready")
    candidate_row = candidate(rs.FAMILIES[keys[0]])
    candidates = [candidate_row, candidate(rs.FAMILIES[keys[1]])]
    doc = document(candidates)
    if mode == "adjacency_future":
      accepted = ra.validate_publication(doc)["adjacency_candidates"]
      assert len(accepted) == 2
      large = next(row for row in accepted if "large_batch" in row["cell_id"])
      assert large["provenance"]["write_caps"]["max_mutations"] == 1200000
    elif mode == "adjacency_large_default_cap":
      doc["adjacency_candidates"][1]["provenance"]["write_caps"]["max_mutations"] = 1000000
      for repetition in doc["adjacency_candidates"][1]["repetitions"]:
        repetition["provenance"]["write_caps"]["max_mutations"] = 1000000
      rejected(lambda: ra.validate_publication(doc))
    elif mode == "adjacency_history":
      for reason in ("incomplete_run", "calibration_failure"):
        doc["adjacency_candidates"][0]["repetitions"].append({
          "attempt_index": len(doc["adjacency_candidates"][0]["repetitions"]) + 1,
          "valid": False, "invalidity_reason": reason, "decile_10_value": None,
          "provenance": copy.deepcopy(candidate_row["provenance"])})
      accepted = ra.validate_publication(doc)["adjacency_candidates"]
      small = next(row for row in accepted if "small_batch" in row["cell_id"])
      assert len(small["repetitions"]) == 5
    elif mode == "adjacency_null":
      doc["adjacency_candidates"][0]["reported_value"] = None
      rejected(lambda: ra.validate_publication(doc))
    elif mode == "adjacency_short":
      doc["adjacency_candidates"][0]["repetitions"].pop()
      rejected(lambda: ra.validate_publication(doc))
    elif mode == "adjacency_gap":
      doc["adjacency_candidates"][0]["repetitions"][1]["attempt_index"] = 3
      rejected(lambda: ra.validate_publication(doc))
    elif mode == "adjacency_bool_ordinal":
      doc["adjacency_candidates"][0]["repetitions"][0]["attempt_index"] = True
      rejected(lambda: ra.validate_publication(doc))
    elif mode == "adjacency_float_ordinal":
      doc["adjacency_candidates"][0]["repetitions"][0]["attempt_index"] = 1.0
      rejected(lambda: ra.validate_publication(doc))
    elif mode == "adjacency_bool_batch":
      doc["adjacency_candidates"][0]["tuple"]["batch_size"] = True
      rejected(lambda: ra.validate_publication(doc))
    elif mode == "adjacency_median":
      doc["adjacency_candidates"][0]["reported_value"] = 111.0
      rejected(lambda: ra.validate_publication(doc))
    elif mode == "adjacency_reason":
      repetition = doc["adjacency_candidates"][0]["repetitions"][0]
      repetition.update(valid=False, invalidity_reason="skipped", decile_10_value=None)
      rejected(lambda: ra.validate_publication(doc))
    elif mode == "adjacency_provenance":
      doc["adjacency_candidates"][0]["repetitions"][0]["provenance"]["baseline_id"] = "other"
      rejected(lambda: ra.validate_publication(doc))
    elif mode == "adjacency_splice":
      changed = doc["adjacency_candidates"][1]["provenance"]["common"]
      changed["hostname"] = "other-host"
      for repetition in doc["adjacency_candidates"][1]["repetitions"]:
        repetition["provenance"]["common"]["hostname"] = "other-host"
      rejected(lambda: ra.validate_publication(doc))
    elif mode == "adjacency_duplicate":
      doc["adjacency_candidates"].append(copy.deepcopy(candidate_row))
      rejected(lambda: ra.validate_publication(doc))
    elif mode == "adjacency_mixed_kind":
      doc["adjacency_candidates"][1]["candidate_kind"] = "prototype"
      rejected(lambda: ra.validate_publication(doc))
    elif mode == "adjacency_single_leg":
      doc["adjacency_candidates"].pop()
      rejected(lambda: ra.validate_publication(doc))
    elif mode == "adjacency_prototype_bundle":
      doc["adjacency_candidates"].extend([
        candidate(rs.FAMILIES[keys[0]], "prototype"),
        candidate(rs.FAMILIES[keys[1]], "prototype"),
      ])
      assert len(ra.validate_publication(doc)["adjacency_candidates"]) == 4
elif mode == "projection":
  doc = document()
  with tempfile.TemporaryDirectory() as tmp:
    tmp = pathlib.Path(tmp)
    source = tmp / "artifact.json"
    source.write_text(json.dumps(doc))
    outputs = []
    for suffix, payload in (("a", doc), ("b", {
        **doc, "rows": list(reversed(doc["rows"])),
        "supplemental": list(reversed(doc["supplemental"]))})):
      source.write_text(json.dumps(payload))
      paths = (tmp / (suffix + ".json"), tmp / (suffix + ".md"), tmp / (suffix + ".seal"))
      summarize.publish(source, *paths)
      summarize.validate_seal(*paths)
      outputs.append(tuple(path.read_bytes() for path in paths))
    assert outputs[0] == outputs[1]
    json_path, markdown_path, seal_path = (
      tmp / "a.json", tmp / "a.md", tmp / "a.seal")
    markdown_path.write_text(markdown_path.read_text() + "hand edit\n")
    rejected(lambda: summarize.validate_seal(json_path, markdown_path, seal_path))
    markdown_path.unlink()
    rejected(lambda: summarize.validate_seal(json_path, markdown_path, seal_path))
    assert b"| Grax logical bytes | - | bytes |" in outputs[0][1]
    assert b"unsupported" not in outputs[0][1]
    for path, content in zip((json_path, markdown_path, seal_path), (b"old", b"old", b"old")):
      path.write_bytes(content)
    source.write_text("{}")
    rejected(lambda: summarize.publish(source, json_path, markdown_path, seal_path))
    assert not json_path.exists() and not markdown_path.exists() and not seal_path.exists()
elif mode == "bounded_read":
  import io
  class Oversized:
    def __init__(self): self.requested = None
    def open(self, ignored):
      owner = self
      class Stream:
        def __enter__(self): return self
        def __exit__(self, *args): pass
        def read(self, amount):
          owner.requested = amount
          return b"x" * amount
      return Stream()
  source = Oversized()
  rejected(lambda: ra.read_json(source))
  assert source.requested == ra.MAX_INPUT + 1
elif mode == "failure_cleanup":
  import subprocess
  with tempfile.TemporaryDirectory() as tmp:
    tmp = pathlib.Path(tmp)
    bad = tmp / "bad.json"
    out = tmp / "out.json"
    bad.write_text("{}")
    out.write_text("stale")
    result = subprocess.run([sys.executable, str(pathlib.Path(sys.argv[1]) / "report_artifact.py"),
      "--artifact", str(bad), "--out", str(out)], capture_output=True)
    assert result.returncode != 0 and not out.exists()
    source = tmp / "good.json"
    source.write_text(json.dumps(document()))
    finals = (tmp / "report.json", tmp / "report.md", tmp / "report.seal")
    original = summarize._stage
    created = []
    def fail_second(path, payload):
      if created:
        raise OSError("synthetic stage failure")
      staged = original(path, payload)
      created.append(staged)
      return staged
    summarize._stage = fail_second
    rejected(lambda: summarize.publish(source, *finals))
    assert created and not created[0].exists()
    assert not any(path.exists() for path in finals)
elif mode == "seal_types":
  with tempfile.TemporaryDirectory() as tmp:
    tmp = pathlib.Path(tmp)
    source = tmp / "artifact.json"
    paths = (tmp / "report.json", tmp / "report.md", tmp / "report.seal")
    source.write_text(json.dumps(document()))
    summarize.publish(source, *paths)
    seal = json.loads(paths[2].read_text())
    seal["schema_version"] = True
    paths[2].write_text(json.dumps(seal))
    rejected(lambda: summarize.validate_seal(*paths))
elif mode == "matrix":
  canonical = ra.validate_publication(document())
  assert [claim["capability_id"] for claim in canonical["claims"]] == [
    entry["id"] for entry in canonical["capability_matrix"]]
  statuses = {entry["id"]: next(pair["value"] for pair in entry["metadata"]
    if pair["key"] == "status") for entry in canonical["capability_matrix"]}
  assert all(claim["status"] == statuses[claim["capability_id"]]
    for claim in canonical["claims"])
  assert all("supported" not in text.lower() and "unsupported" not in text.lower()
    for text in ra.CLAIM_TEMPLATES.values())
  assert canonical["guidance"]["claim_surface_id"] == "cap.a4.claim_surface.completeness"
elif mode.startswith("matrix_bad_"):
  doc = document()
  if mode == "matrix_bad_missing":
    doc["capability_matrix"].pop()
  elif mode == "matrix_bad_duplicate":
    doc["capability_matrix"].append(copy.deepcopy(doc["capability_matrix"][0]))
  elif mode == "matrix_bad_extra":
    doc["capability_matrix"].append({"id":"cap.a4.unwind.invented",
      "metadata":[{"key":"status","value":"supported"}]})
  elif mode == "matrix_bad_status":
    pair = next(pair for pair in doc["capability_matrix"][0]["metadata"]
      if pair["key"] == "status")
    pair["value"] = ""
  elif mode == "matrix_bad_order":
    doc["capability_matrix"][1], doc["capability_matrix"][2] = (
      doc["capability_matrix"][2], doc["capability_matrix"][1])
  elif mode == "matrix_bad_limit":
    entry = next(entry for entry in doc["capability_matrix"]
      if entry["id"] == "cap.a4.unwind.limits")
    next(pair for pair in entry["metadata"] if pair["key"] == "max_rows")["value"] = "1000001"
  elif mode == "matrix_bad_exclusion":
    next(pair for pair in doc["capability_matrix"][0]["metadata"]
      if pair["key"] == "exclusions")["value"] = "merge,bolt"
  elif mode == "matrix_bad_metadata_add":
    doc["capability_matrix"][1]["metadata"].append({"key":"zzz","value":"extra"})
  elif mode == "matrix_bad_metadata_remove":
    doc["capability_matrix"][1]["metadata"].pop(0)
  elif mode == "matrix_bad_metadata_change":
    doc["capability_matrix"][1]["metadata"][0]["value"] = "wrong"
  elif mode == "matrix_bad_claim":
    canonical = ra.validate_publication(doc)
    canonical["claims"][0]["status"] += "-contradiction"
    rejected(lambda: ra.validate_publication(canonical))
    raise SystemExit(0)
  elif mode == "matrix_bad_guidance":
    canonical = ra.validate_publication(doc)
    canonical["guidance"]["chunking"] = "all chunks share one transaction"
    rejected(lambda: ra.validate_publication(canonical))
    raise SystemExit(0)
  rejected(lambda: ra.validate_publication(doc))
elif mode == "guidance":
  guidance = ra.validate_publication(document())["guidance"]
  assert guidance["max_unwind_list_len"] == 1000000
  assert guidance["max_rows"] == 1000000
  assert guidance["http_request_bytes"] == 4 * 1024 * 1024
  assert guidance["http_response_bytes"] == 64 * 1024 * 1024
  assert guidance == {
    "claim_surface_id":"cap.a4.claim_surface.completeness",
    "limits_capability_id":"cap.a4.unwind.limits",
    "subset_capability_id":"cap.a4.unwind.subset",
    "max_unwind_list_len":1000000, "max_rows":1000000,
    "byte_admission":"shared MemoryGovernor policy shared_governor_reserve_before_clone; "
      "no separate numeric statement-byte cap",
    "empty_and_scalar":"null or empty list yields zero rows; another admitted scalar is a singleton",
    "http_request_bytes":4194304, "http_response_bytes":67108864,
    "chunking":"each chunk is one independent ordinary auto-commit statement/request; "
      "cancellation and durable-commit truth remain per request",
    "explicit_exclusions":["cross-request transactions", "MERGE", "Bolt support for R15",
      "group commit", "general batching language"]}
  positives = [
    "chunks share a cross-request transaction", "MERGE is supported",
    "R15 works over Bolt", "group commit is enabled", "general batching language is supported"]
  rendered = summarize.render_markdown(ra.validate_publication(document()))
  assert not any(sentence in rendered for sentence in positives)
elif mode == "guidance_http_mismatch":
  doc = document()
  row = next(row for row in doc["rows"] if row["tuple"]["transport"] == "http")
  row["provenance"]["http_byte_caps"]["max_request_bytes"] = 4194305
  rejected(lambda: ra.validate_publication(doc))
else:
  raise AssertionError(mode)
"#;

fn p2(mode: &str) -> std::process::Output {
    let dir = temp_dir();
    let seed = dir.0.join("seed.json");
    std::fs::write(&seed, serde_json::to_vec(&artifact()).unwrap()).unwrap();
    Command::new("python3")
        .args([
            "-c",
            P2_DRIVER,
            root().join("bench/py").to_str().unwrap(),
            seed.to_str().unwrap(),
            mode,
        ])
        .output()
        .unwrap()
}

#[test]
fn adjacency_evidence_arrives_without_schema_or_predicate_redesign() {
    for mode in [
        "adjacency_current",
        "adjacency_early",
        "adjacency_future",
        "adjacency_large_default_cap",
        "adjacency_history",
        "adjacency_null",
        "adjacency_short",
        "adjacency_gap",
        "adjacency_bool_ordinal",
        "adjacency_float_ordinal",
        "adjacency_bool_batch",
        "adjacency_median",
        "adjacency_reason",
        "adjacency_provenance",
        "adjacency_splice",
        "adjacency_duplicate",
        "adjacency_mixed_kind",
        "adjacency_single_leg",
        "adjacency_prototype_bundle",
    ] {
        let output = p2(mode);
        assert!(
            output.status.success(),
            "{mode}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
}

#[test]
fn producer_ready_cells_are_complete_and_pending_cells_are_unclaimed() {
    for mode in [
        "complete",
        "missing",
        "excluded",
        "tuple_bool",
        "integer_contracts",
        "full_settings",
    ] {
        let output = p2(mode);
        assert!(
            output.status.success(),
            "{mode}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
}

#[test]
fn supplemental_facts_are_complete_registry_derived_and_private_text_free() {
    let output = p2("supplemental_registry");
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn structured_json_and_markdown_are_one_sealed_deterministic_projection() {
    for mode in [
        "projection",
        "bounded_read",
        "failure_cleanup",
        "seal_types",
    ] {
        let output = p2(mode);
        assert!(
            output.status.success(),
            "{mode}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
}

#[test]
fn report_claims_are_derived_only_from_the_real_r14_matrix() {
    for mode in [
        "matrix",
        "matrix_bad_missing",
        "matrix_bad_duplicate",
        "matrix_bad_extra",
        "matrix_bad_status",
        "matrix_bad_order",
        "matrix_bad_metadata_add",
        "matrix_bad_metadata_remove",
        "matrix_bad_metadata_change",
        "matrix_bad_claim",
        "matrix_bad_guidance",
    ] {
        let output = p2(mode);
        assert!(
            output.status.success(),
            "{mode}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
}

#[test]
fn compatibility_guidance_matches_shipped_bounds_and_independent_chunks() {
    for mode in [
        "guidance",
        "matrix_bad_limit",
        "matrix_bad_exclusion",
        "guidance_http_mismatch",
    ] {
        let output = p2(mode);
        assert!(
            output.status.success(),
            "{mode}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
}

const AUDIT_DRIVER: &str = r#"
import copy, json, pathlib, subprocess, sys, tempfile
sys.path.insert(0, sys.argv[1])
import claim_audit as ca

root = pathlib.Path(sys.argv[2])
matrix_path = pathlib.Path(sys.argv[3])
mode = sys.argv[4]

def rejected(fn):
  try: fn()
  except (ca.AuditError, ValueError, OSError): return
  raise AssertionError("invalid claim audit was accepted")

if mode == "synthetic":
  payloads = {subject: {"subject": subject, "value": index}
    for index, subject in enumerate(ca.SUBJECTS)}
  audit = ca.build_audit(payloads)
  assert ca.validate_audit(copy.deepcopy(audit), payloads) == audit
  mutations = []
  changed_payloads = copy.deepcopy(payloads)
  changed_payloads["r14_matrix"]["value"] = 99
  rejected(lambda: ca.validate_audit(copy.deepcopy(audit), changed_payloads))
  bare = copy.deepcopy(audit)
  bare["subjects"][0]["content_sha256"] = ca.digest(changed_payloads["r14_matrix"])
  rejected(lambda: ca.validate_audit(bare, changed_payloads))
  for mutation in ("blank_reviewer", "global_reviewer", "missing_evidence", "wrong_evidence",
      "private_path", "wrong_subject", "duplicate_subject", "missing_subject", "extra_subject",
      "stale_attestation"):
    changed = copy.deepcopy(audit)
    if mutation == "blank_reviewer": changed["subjects"][0]["reviewer"] = ""
    elif mutation == "global_reviewer": changed["reviewer"] = ca.REVIEWER
    elif mutation == "missing_evidence": changed["subjects"][0]["evidence"].pop()
    elif mutation == "wrong_evidence": changed["subjects"][0]["evidence"] = list(
      ca.EVIDENCE["report_claim_templates"])
    elif mutation == "private_path": changed["subjects"][0]["evidence"][0] = "/private/token"
    elif mutation == "wrong_subject": changed["subjects"][0]["subject"] = "standing_claim_surface"
    elif mutation == "duplicate_subject": changed["subjects"][1] = copy.deepcopy(changed["subjects"][0])
    elif mutation == "missing_subject": changed["subjects"].pop()
    elif mutation == "extra_subject": changed["subjects"].append(copy.deepcopy(changed["subjects"][0]))
    elif mutation == "stale_attestation": changed["subjects"][0]["attestation_sha256"] = "0" * 64
    mutations.append(changed)
  for changed in mutations:
    rejected(lambda changed=changed: ca.validate_audit(changed, payloads))
  with tempfile.TemporaryDirectory() as directory:
    path = pathlib.Path(directory) / "audit.json"
    path.write_bytes(b"x" * (ca.MAX_AUDIT_BYTES + 1))
    rejected(lambda: ca.bounded_canonical_audit(path))
elif mode == "repository":
  matrix = ca.bounded_json(matrix_path, 64 * 1024)
  inventory_path = root / "bench/claim-surface-inventory.json"
  decisions_path = root / "bench/claim-surface-decisions.json"
  audit_path = root / "bench/claim-surface-audit.json"
  inventory = ca.bounded_json(inventory_path, ca.claim_sweep.MAX_STANDING_BYTES)
  decisions = ca.bounded_json(decisions_path, ca.claim_sweep.MAX_DECISIONS_BYTES)
  assert all(name in decisions["reviewer"] for name in ("P6a", "P6b-1", "P6b-2", "P6b-3"))
  required_closure_evidence = {
    "plan/02-design-decisions.md",
    "plan/v1/6b/stories/4d-holistic-r19-closure.md",
    "plan/v1/6b/stories/4e-pF-owner-directed-closeout.md",
  }
  assert required_closure_evidence <= set(ca.EVIDENCE["standing_claim_surface"])
  payloads = ca.subject_payloads(root, matrix, inventory, decisions)
  audit = ca.bounded_canonical_audit(audit_path)
  ca.validate_audit(audit, payloads)
  checked = subprocess.run([sys.executable, str(root / "bench/py/claim_audit.py"),
    "--root", str(root), "--matrix", str(matrix_path), "--inventory", str(inventory_path),
    "--decisions", str(decisions_path), "--audit", str(audit_path), "--check"],
    capture_output=True, text=True)
  assert checked.returncode == 0, checked.stderr
else:
  raise AssertionError(mode)
"#;

fn audit(mode: &str) -> std::process::Output {
    let dir = temp_dir();
    let matrix = dir.0.join("matrix.json");
    std::fs::write(&matrix, serde_json::to_vec(&capability_matrix()).unwrap()).unwrap();
    Command::new("python3")
        .args([
            "-c",
            AUDIT_DRIVER,
            root().join("bench/py").to_str().unwrap(),
            root().to_str().unwrap(),
            matrix.to_str().unwrap(),
            mode,
        ])
        .output()
        .unwrap()
}

#[test]
fn claim_authorities_require_subject_local_review_and_evidence_attestations() {
    for mode in ["synthetic", "repository"] {
        let output = audit(mode);
        assert!(
            output.status.success(),
            "{mode}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
}

const SWEEP_DRIVER: &str = r#####"
import copy, json, os, pathlib, re, subprocess, sys, tempfile
sys.path.insert(0, sys.argv[1])
import claim_sweep as cs
mode = sys.argv[2]
live_matrix_ids = set(os.environ["R14_REPORT_IDS"].split(","))
if mode == "synthetic":
  cases = {
    "sample.py": '"""index\n seek and label scan and only many words across a deliberately long sentence before literal"""\nquery = "UNWIND $rows AS r RETURN r"\nscalar = "UNWIND 5 AS x RETURN x"\nfunction = "UNWIND coalesce($a,$b) AS x RETURN x"\nunary = "UNWIND -$a AS x RETURN x"\n',
    "tests/sample.rs": '''// PatternNotConnected prose
fn lifetime<'a>(value: &'a str) -> &'a str { value }
r###"UNWIND $rows AS r RETURN r"###
/* outer /* nested index seek */ comment */
/// only ever seeds
/// an inline literal
let message = "used-edge trail must unwind to empty";
let x = PatternNotConnected;
''',
    "sample.sh": '''echo value # mandatory-literal guidance
printf "UNWIND"
url=https://example.test/index-seek
cat <<'QUERY'
UNWIND $rows AS r RETURN r
QUERY
''',
    "plan/sample.md": 'Neo4j\n only\n',
  }
  entries = [entry for path, text in cases.items() for entry in cs.scan_text(path, text)]
  assert any(e["phrase"] == "index-seek" and e["tier1"] == "docstring" for e in entries)
  assert any(e["phrase"] == "label-scan" and e["tier1"] == "docstring" for e in entries)
  assert any(e["phrase"] == "only-literal" and e["tier1"] == "docstring" for e in entries)
  assert any(e["phrase"] == "unwind" and e["tier1"] == "executable-query" for e in entries)
  assert sum(e["phrase"] == "unwind" and e["tier1"] == "executable-query"
             for e in entries if e["path"] == "sample.py") == 4
  assert any(e["phrase"] == "PatternNotConnected" and e["tier1"] == "code" for e in entries)
  assert any(e["phrase"] == "PatternNotConnected" and e["tier1"] == "comment" for e in entries)
  assert any(e["phrase"] == "neo4j-only" and e["tier1"] == "prose" for e in entries)
  rust = [e for e in entries if e["path"] == "tests/sample.rs"]
  assert any(e["phrase"] == "unwind" and e["tier1"] == "executable-query" for e in rust)
  assert any(e["phrase"] == "unwind" and e["tier1"] == "string" for e in rust)
  assert any(e["phrase"] == "index-seek" and e["tier1"] == "comment" for e in rust)
  assert any(e["phrase"] == "only-literal" and e["tier1"] == "comment" for e in rust)
  shell = [e for e in entries if e["path"] == "sample.sh"]
  assert any(e["phrase"] == "only-literal" and e["tier1"] == "comment" for e in shell)
  assert any(e["phrase"] == "unwind" and e["tier1"] == "executable-query" for e in shell)
  assert any(e["phrase"] == "index-seek" and e["tier1"] == "code" for e in shell)
  assert next(e for e in entries if e["path"] == "tests/sample.rs")["tier1"] == "comment"
  assert next(e for e in entries if e["path"] == "plan/sample.md")["tier1"] == "prose"
  prefix = " ".join(f"word{i}" for i in range(100))
  left = cs.scan_text("stable.md", prefix + " only   several words\n before literal tail")
  right = cs.scan_text("stable.md", prefix + "\nonly several words before   literal tail")
  assert left[0]["key"] == right[0]["key"]
  decisions = {"schema_version":1,"kind":"claim_vocabulary_decisions",
    "reviewer":"reviewer","decisions":[
      {"key":e["key"],"context_sha256":e["context_sha256"],"snippet":e["snippet"],
       "sentence":e["sentence"],"sentence_start":e["sentence_start"],
       "sentence_end":e["sentence_end"],"sentence_sha256":e["sentence_sha256"],
       "decision":"non-claim","rationale":"synthetic reviewed decision","citations":[]}
      for e in entries]}
  cs.validate_decisions(entries, copy.deepcopy(decisions))
  for mutation in ("missing","duplicate","stale","unknown-citation","missing-source-token",
                   "duplicate-citation"):
    changed = copy.deepcopy(decisions)
    if mutation == "missing": changed["decisions"].pop()
    elif mutation == "duplicate": changed["decisions"].append(
      copy.deepcopy(changed["decisions"][0]))
    elif mutation == "stale": changed["decisions"][0]["snippet"] += " stale"
    else:
      changed["decisions"][0]["decision"] = "citation-present"
      changed["decisions"][0]["citations"] = (["cap.valid", "cap.valid"]
        if mutation == "duplicate-citation" else
        ["cap.unknown" if mutation == "unknown-citation" else "cap.valid"])
    try: cs.validate_decisions(entries, changed, {"cap.valid"})
    except cs.SweepError: continue
    raise AssertionError(mutation)
  adjacent = cs.scan_text(
    "crates/grax-query/src/claim.rs",
    "UNWIND has a reviewed boundary.\n\nSee cap.a4.unwind.subset.\n")[0]
  assert adjacent["citation_tokens"] == []
  borrowed = {"schema_version":1,"kind":"claim_vocabulary_decisions",
    "reviewer":"reviewer","decisions":[{
      "key":adjacent["key"],"context_sha256":adjacent["context_sha256"],
      "snippet":adjacent["snippet"],"sentence":adjacent["sentence"],
      "sentence_start":adjacent["sentence_start"],"sentence_end":adjacent["sentence_end"],
      "sentence_sha256":adjacent["sentence_sha256"],"decision":"citation-present",
      "rationale":"synthetic neighboring citation","citations":["cap.a4.unwind.subset"]}]}
  try: cs.validate_decisions([adjacent], borrowed, {"cap.a4.unwind.subset"})
  except cs.SweepError: pass
  else: raise AssertionError("neighboring sentence lent a citation")
  ornamental_entries = cs.scan_text(
    "crates/grax-query/src/claim.rs",
    "UNWIND has a reviewed boundary.\n\nSee cap.a4.unwind.subset.\n")
  assert len(ornamental_entries) == 2
  ornamental = {"schema_version":1,"kind":"claim_vocabulary_decisions",
    "reviewer":"reviewer","decisions":[]}
  for entry in ornamental_entries:
    inside = entry["match_in_citation"]
    ornamental["decisions"].append({
      "key":entry["key"],"context_sha256":entry["context_sha256"],
      "snippet":entry["snippet"],"sentence":entry["sentence"],
      "sentence_start":entry["sentence_start"],"sentence_end":entry["sentence_end"],
      "sentence_sha256":entry["sentence_sha256"],
      "decision":"citation-present" if inside else "non-claim",
      "rationale":"synthetic ornamental citation escape",
      "citations":["cap.a4.unwind.subset"] if inside else []})
  try: cs.validate_decisions(
    ornamental_entries, ornamental, {"cap.a4.unwind.subset"})
  except cs.SweepError: pass
  else: raise AssertionError("citation-id occurrence masqueraded as the substantive claim")
  old_bound = cs.MAX_OCCURRENCES_PER_FILE
  cs.MAX_OCCURRENCES_PER_FILE = 1
  try:
    try: cs.scan_text("bounded.md", "UNWIND and index seek")
    except cs.SweepError: pass
    else: raise AssertionError("aggregate per-file bound")
  finally:
    cs.MAX_OCCURRENCES_PER_FILE = old_bound
elif mode == "standing_synthetic":
  samples = {
    "src/error.rs": '''
      #[error("feature is unsupported")]
      struct UnsupportedFeature;
      const STATUS: &str = "supported";
      // Grax currently supports the first form

      // The next form is rejected
    ''',
    "tests/query.rs": '''
      const QUERY: &str = "UNWIND $rows AS r RETURN r";
      const EXPECTED: &str = "feature is unavailable";
    ''',
    "sample.py": '''"""The feature is not currently supported."""\nSTATUS = "shipped"\n''',
    "sample.sh": "# the operation was refused\nstate=accepted\n",
    "docs/status.md": "| feature | **SUPPORTED** |\n\nThe query form is now available.\n",
    "docs/grammar.md": '''Grax supports active form.
The feature is supported in passive form.
The state is unavailable.
The form is not supported.
The form is partially supported.
The rejection is recorded.
The admission is recorded.
The refusal is recorded.
''',
    "generated/status.snap": "The feature is implemented.\n",
    "third_party/vendor/src/lib.rs": "The upstream feature is enabled.\n",
    "plan/v1/status.md": "The capability is supported by authority.\n",
    "status-only.txt": "This operation was rejected.\n",
    "unknown/status.toml": "# This feature has support\n",
  }
  records = [record for path, source in sorted(samples.items())
    for record in cs.scan_standing_text(path, source)]
  assert records
  routes = {record["route"] for record in records}
  assert {"authority","code_or_identifier","executable_fixture","generated_fixture",
          "external_reference",
          "test_fixture","typed_error","runtime_syntax","review_required"} <= routes
  assert any(record["path"] == "status-only.txt" for record in records)
  rust_comments = [record for record in records
    if record["path"] == "src/error.rs" and record["tier1"] == "comment"]
  assert len(rust_comments) == 2
  assert all(record["route"] == "review_required" for record in rust_comments)
  assert rust_comments[0]["sentence_end"] <= rust_comments[1]["sentence_start"]
  assert all(record["candidate_sentence"] for record in rust_comments)
  unknown = [record for record in records if record["path"] == "unknown/status.toml"]
  assert unknown and all(record["tier1"] == "unparsed"
    and record["route"] == "review_required" for record in unknown)
  grammar_triggers = {trigger for record in records
    if record["path"] == "docs/grammar.md" for trigger in record["triggers"]}
  assert {"status:supports","status:supported","status:unavailable",
          "status:rejection","status:admission","status:refusal"} <= grammar_triggers
  duplicate = cs.scan_standing_text(
    "docs/duplicate.md", "The feature is supported.\n\nThe feature is supported.\n")
  assert len(duplicate) == 2
  assert [record["sentence_ordinal"] for record in duplicate] == [1, 2]
  assert duplicate[0]["key"] != duplicate[1]["key"]

  grouped = {}
  for record in records:
    grouped.setdefault(record["path"], []).append(record)
  sources = []
  for path, source_records in sorted(grouped.items()):
    source = samples[path].encode()
    sources.append({
      "path":path,"source_sha256":__import__("hashlib").sha256(source).hexdigest(),
      "record_count":len(source_records),
      "review_candidate_count":sum(
        record["route"] == "review_required" for record in source_records),
      "records_sha256":__import__("hashlib").sha256(json.dumps(
        source_records,sort_keys=True,separators=(",", ":")).encode()).hexdigest()})
  surface = {"schema_version":1,"kind":"standing_status_discovery",
    "bounds":{"max_sources":cs.MAX_STANDING_SOURCES,
      "max_records":cs.MAX_STANDING_RECORDS,
      "max_review_candidates":cs.MAX_REVIEW_CANDIDATES,
      "max_candidate_sentence_bytes":cs.MAX_CANDIDATE_SENTENCE_BYTES,
      "max_artifact_bytes":cs.MAX_STANDING_BYTES},
    "sources":sources,"records":records}
  cs.validate_standing_discovery(copy.deepcopy(surface))
  for mutation in ("missing","duplicate","stale-digest","unenrolled"):
    changed = copy.deepcopy(surface)
    if mutation == "missing": changed["records"].pop()
    elif mutation == "duplicate": changed["records"].append(
      copy.deepcopy(changed["records"][0]))
    elif mutation == "stale-digest": changed["sources"][0]["records_sha256"] = "0" * 64
    else: changed["sources"].pop()
    try: cs.validate_standing_discovery(changed)
    except cs.SweepError: continue
    raise AssertionError(mutation)
  original_tracked = cs._tracked_files
  old_limits = (cs.MAX_STANDING_SOURCES, cs.MAX_STANDING_RECORDS,
                cs.MAX_REVIEW_CANDIDATES)
  try:
    with tempfile.TemporaryDirectory() as directory:
      root = pathlib.Path(directory)
      (root / "a.txt").write_text("The feature is supported. Another is rejected.\n")
      (root / "b.txt").write_text("The feature is available.\n")
      cs._tracked_files = lambda unused: ["a.txt", "b.txt"]
      for kind in ("sources", "records", "candidates"):
        cs.MAX_STANDING_SOURCES, cs.MAX_STANDING_RECORDS, \
          cs.MAX_REVIEW_CANDIDATES = old_limits
        if kind == "sources": cs.MAX_STANDING_SOURCES = 1
        elif kind == "records": cs.MAX_STANDING_RECORDS = 1
        else: cs.MAX_REVIEW_CANDIDATES = 1
        try: cs.standing_discovery(root)
        except cs.SweepError: continue
        raise AssertionError(kind)
  finally:
    cs._tracked_files = original_tracked
    cs.MAX_STANDING_SOURCES, cs.MAX_STANDING_RECORDS, \
      cs.MAX_REVIEW_CANDIDATES = old_limits
elif mode == "repository":
  root = pathlib.Path(sys.argv[3])
  recorded = json.loads((root / "bench/claim-surface-inventory.json").read_text())
  current = cs.inventory(root, root / "bench/claim-surface-decisions.json", live_matrix_ids)
  assert current == recorded
  registry = cs.capability_registry(root)
  assert len(registry) == 33
  benchmark = {
    "bench/py/graxbench_spec.py", "bench/py/run_writes.py", "bench/run-all.sh",
    "bench/run-reads.sh", "bench/README.md", "bench/py/report_artifact.py",
    "bench/py/report_surface.py",
    "bench/graxbench/src/bin/grax-load.rs", "bench/graxbench/src/bin/grax-read.rs",
    "bench/graxbench/src/bin/grax-write.rs", "bench/graxbench/src/lib.rs"}
  bad = [e for e in current["entries"] if e["path"] in benchmark
    and e["tier1"] in {"comment","docstring","prose"}
    and e["decision"] not in {
      "citation-present","generated-claim","schema-definition","engine-syntax","non-claim"}]
  assert not bad, bad
  entries = current["entries"]
  readme_seek = next(e for e in entries
    if e["path"] == "bench/README.md" and e["phrase"] == "index-seek")
  assert readme_seek["decision"] == "citation-present"
  assert readme_seek["citations"] == [
    "cap.a3.index_seek.inline_literal_equality",
    "cap.a3.index_seek.parameterized",
    "cap.a3.index_seek.pushed_where"]
  load_unwind = next(e for e in entries
    if e["path"] == "bench/run-all.sh" and e["phrase"] == "unwind")
  assert load_unwind["decision"] == "engine-syntax"
  phase4_comment = next(e for e in entries
    if e["path"] == "crates/grax-query/tests/phase4_gate.rs"
    and e["line"] == 135 and e["phrase"] == "index-seek")
  assert phase4_comment["tier1"] == "comment"
  assert phase4_comment["decision"] == "citation-present"
  assert phase4_comment["citations"] == ["cap.a3.index_seek.inline_literal_equality"]
  for path, fragment in [
      ("crates/grax-index/src/prop.rs", "property-index seek"),
      ("crates/grax-query/src/execute.rs", "index-seek/build-set")]:
    entry = next(e for e in entries
      if e["path"] == path and fragment in e["sentence"])
    assert entry["tier1"] == "comment"
  for path, line in [
      ("crates/grax-core/src/cancel.rs", 42),
      ("crates/grax-server/src/panic_hook.rs", 19)]:
    entry = next(e for e in entries if e["path"] == path and e["line"] == line)
    assert entry["decision"] == "non-claim"
  for path, line in [
      ("crates/grax-cli/src/scalar.rs", 12),
      ("crates/grax-cli/src/application.rs", 1677),
      ("crates/grax-storage/src/order_key.rs", 162),
      ("xtask/src/coverage_diff/report.rs", 44)]:
    entry = next(e for e in entries if e["path"] == path and e["line"] == line)
    assert entry["phrase"] == "only-literal"
    assert entry["decision"] == "non-claim"
  surface_comment = next(e for e in entries
    if e["path"] == "bench/py/report_surface.py" and e["line"] == 65)
  assert surface_comment["decision"] == "schema-definition"
  assert surface_comment["citations"] == []
  templates = [e for e in entries if e["path"] == "bench/py/report_artifact.py"
    and e["tier1"] == "string"]
  assert templates
  assert any(e["decision"] == "generated-claim" for e in templates)
  assert all(e["decision"] in {"generated-claim","non-claim","engine-syntax"}
             for e in templates)
  for path, line in [
      ("crates/grax-traverse/src/ops.rs", 305),
      ("crates/grax-traverse/src/unwind.rs", 902),
      ("crates/grax-server/src/querylog_capture.rs", 310)]:
    entry = next(e for e in entries if e["path"] == path and e["line"] == line)
    assert entry["tier1"] == "string"
    assert entry["decision"] == "non-claim"
  for query_text in [
      '"UNWIND 5 AS x RETURN x"',
      '"UNWIND coalesce($a,$b) AS x RETURN x"',
      '"UNWIND -$a AS x RETURN x"']:
    entry = next(e for e in entries
      if e["path"] == "crates/grax-query/tests/phase6b_slice4a.rs"
      and e["sentence"] == query_text)
    assert entry["tier1"] == "executable-query"
    assert entry["decision"] == "engine-syntax"
  nested_natural = next(e for e in entries
    if e["path"] == "bench/graxbench/tests/phase6b_report_artifact.rs"
    and e["match"] == "unwind" and "used-edge trail" in e["snippet"])
  assert nested_natural["tier1"] == "string"
  assert nested_natural["decision"] == "test-fixture"
  forbidden = {
    "bench/README.md": [
      "offline and non-transactional", "Immediate-fsync",
      "proves what Grax's query language can/cannot do"],
    "bench/run-all.sh": ["no Grax equivalent"],
    "bench/graxbench/src/bin/grax-load.rs": [
      "needs it to avoid a per-row scan", "no query-language path exists"],
    "bench/graxbench/src/bin/grax-write.rs": [
      "shipped ApplyUnwind path", "Immediate` fsync", "fsync-bound latency leg"],
  }
  for path, phrases in forbidden.items():
    text = (root / path).read_text()
    assert not any(phrase in text for phrase in phrases), (path, phrases)
elif mode == "query_repository":
  root = pathlib.Path(sys.argv[3])
  current = cs.inventory(root, root / "bench/claim-surface-decisions.json", live_matrix_ids)
  query = [e for e in current["entries"] if e["path"].startswith("crates/grax-query/")]
  assert query
  assert not [e for e in query if e["decision"] == "citation-required"]
  assert all(not e["citations"] for e in query if e["decision"] != "citation-present")
  assert all(set(e["citations"]) == set(e["citation_tokens"])
    for e in query if e["decision"] == "citation-present")
  assert not [e for e in query if e["decision"] == "citation-present"
    and e["match_in_citation"]]
  claims = [e for e in query if e["path"] in {
      "crates/grax-query/src/bind.rs", "crates/grax-query/src/optimize.rs",
      "crates/grax-query/src/statement.rs"} and e["decision"] == "citation-present"]
  assert claims and all(e["citations"] for e in claims)
  assert all(e["decision"] == "engine-syntax" for e in query
    if e["tier1"] == "executable-query")
elif mode == "standing_repository":
  root = pathlib.Path(sys.argv[3])
  recorded = json.loads((root / "bench/claim-surface-inventory.json").read_text())
  current = cs.standing_discovery(root)
  assert current == recorded["standing_discovery"]
  assert current["sources"] and current["records"]
  candidates = [record for record in current["records"]
    if record["route"] == "review_required"]
  assert candidates
  assert all(record["candidate_sentence"] for record in candidates)
  assert all(record["candidate_sentence"] is None for record in current["records"]
    if record["route"] != "review_required")
  assert {source["path"] for source in current["sources"]} == {
    record["path"] for record in current["records"]}
  assert any(record["path"] == "docs/neo4j-comparison-findings.md"
    and record["route"] == "review_required" for record in current["records"])
  assert any(record["path"] == "crates/grax-query/src/bind.rs"
    and any(trigger.startswith("capability:") for trigger in record["triggers"])
    for record in current["records"])
elif mode == "semantic_synthetic":
  import hashlib
  def surface(samples):
    records = [record for path, source in sorted(samples.items())
      for record in cs.scan_standing_text(path, source)]
    grouped = {}
    for record in records: grouped.setdefault(record["path"], []).append(record)
    sources = []
    for path, source_records in sorted(grouped.items()):
      raw = samples[path].encode()
      sources.append({"path":path,"source_sha256":hashlib.sha256(raw).hexdigest(),
        "record_count":len(source_records),
        "review_candidate_count":sum(
          record["route"] == "review_required" for record in source_records),
        "records_sha256":hashlib.sha256(json.dumps(
          source_records,sort_keys=True,separators=(",", ":")).encode()).hexdigest()})
    return {"schema_version":1,"kind":"standing_status_discovery",
      "bounds":{"max_sources":cs.MAX_STANDING_SOURCES,
        "max_records":cs.MAX_STANDING_RECORDS,
        "max_review_candidates":cs.MAX_REVIEW_CANDIDATES,
        "max_candidate_sentence_bytes":cs.MAX_CANDIDATE_SENTENCE_BYTES,
        "max_artifact_bytes":cs.MAX_STANDING_BYTES},
      "sources":sources,"records":records}
  def document(discovery, kind="runtime_term"):
    decisions = []
    for record in discovery["records"]:
      if record["route"] != "review_required": continue
      citations = list(dict.fromkeys(cs.CAPABILITY_TOKEN.findall(
        record["candidate_sentence"]))) if kind in {
          "external_reference", "historical_evidence"} else []
      decisions.append({"key":record["key"],"path":record["path"],
        "sentence_sha256":record["sentence_sha256"],"decision":kind,
        "rationale":"synthetic reviewed semantic decision",
        "expected_citations":citations})
    return {"standing_semantic_decisions":decisions}
  registry = {"cap.a4.unwind.subset", "cap.legacy.load.offline_bulk_import"}
  matrix_ids = {"cap.a4.unwind.subset"}
  neutral = surface({"claim.rs":
    "/// A write clause returns `ExecError::Unsupported`; no mutation occurs.\n"})
  cs.validate_standing_semantics(neutral, document(neutral), registry, matrix_ids)
  authored = [
    ("claim.md", "Grax supports MERGE."),
    ("claim.md", "The query form is supported."),
    ("claim.md", "The query form is not supported."),
    ("claim.md", "The query form is partially supported."),
    ("claim.md", "MERGE remains unavailable."),
    ("claim.md", "MERGE remains categorically rejected."),
    ("claim.md", "The engine rejects MERGE."),
    ("claim.md", "This API accepts both modifiers."),
    ("claim.md", "The connection supports explicit transaction control."),
    ("claim.md", "A map value supports `.key`."),
    ("claim.md", "The operators v1 supports follow this precedence."),
    ("claim.md", "The statement form does not support EXPLAIN."),
    ("claim.md", "The query language cannot express this operation; Unsupported is the runtime error variant."),
    ("claim.md", "MERGE has not been implemented."),
    ("claim.md", "TLS is still unsupported."),
    ("claim.md", "Remote transactions are not yet supported."),
    ("claim.md", "Independently anchored execution is unavailable; other forms remain unsupported."),
    ("claim.md", "Hard-linked database files are unsupported."),
    ("claim.md", "An unbounded bulk update is not supported."),
    ("claim.md", "Version 2 is the current and only supported version."),
    ("claim.md", "The public shutdown function is the only supported shutdown entry point."),
    ("claim.md", "The single supported wire fact is exactly version 2."),
    ("claim.md", "V2-P05 rejects it in every supported product configuration."),
    ("claim.md", "A permissive binary cannot advertise supported readiness."),
    ("claim.md", "This module provides supported read-consumer coverage."),
    ("claim.md", "This grammar has no list-indexing syntax; Unsupported is the parser outcome."),
    ("claim.md", "The query language has no surface syntax for these unsupported literals."),
    ("claim.md", "Admission for MERGE is currently disabled."),
    ("claim.md", "MERGE refusal remains enabled."),
    ("claim.md", "| MERGE | **rejected** | parser path |"),
    ("claim.md", "`UnsupportedClause` is a typed error, and this feature is supported."),
    ("claim.md", "`UnsupportedClause` names MERGE as an unsupported feature."),
    ("claim.rs", 'const MESSAGE: &str = "EXPLAIN/PROFILE is not supported through Session::run";'),
    ("claim.rs", 'const MESSAGE: &str = "TLS is not yet supported";'),
    ("claim.rs", 'const MESSAGE: &str = "MERGE is not \\\n supported";'),
  ]
  for path, text in authored:
    discovery = surface({path:text})
    if path.endswith(".rs"):
      assert any(record["tier1"] == "string" for record in discovery["records"])
    for kind in ("non_claim", "runtime_term", "external_reference"):
      try: cs.validate_standing_semantics(
        discovery, document(discovery, kind), registry, matrix_ids)
      except cs.SweepError: continue
      raise AssertionError(("false semantic classification", kind, text))
  benign_typed_error = surface({"claim.md":
    "`UnsupportedClause` names a deliberately unsupported v1 feature (`UnsupportedStatement`)."})
  cs.validate_standing_semantics(
    benign_typed_error, document(benign_typed_error), registry, matrix_ids)
  poison = surface({"claim.md":"The capability discussion cites cap.a4.unwind.subset."})
  try: cs.validate_standing_semantics(
    poison, document(poison, "current_claim"), registry, matrix_ids)
  except cs.SweepError: pass
  else: raise AssertionError("current-claim poison decision was accepted")

  base = surface({"claim.md":"The capability discussion cites cap.a4.unwind.subset."})
  good = document(base, "external_reference")
  cs.validate_standing_semantics(base, copy.deepcopy(good), registry, matrix_ids)
  deterministic = surface({
    "claim.md":"The capability discussion cites cap.a4.unwind.subset.",
    "plan/status.md":"The feature is supported by authority."})
  mutations = []
  missing = copy.deepcopy(good); missing["standing_semantic_decisions"].pop(); mutations.append((base, missing))
  duplicate = copy.deepcopy(good); duplicate["standing_semantic_decisions"].append(
    copy.deepcopy(duplicate["standing_semantic_decisions"][0])); mutations.append((base, duplicate))
  stale = copy.deepcopy(good); stale["standing_semantic_decisions"][0]["sentence_sha256"] = "0" * 64; mutations.append((base, stale))
  fabricated = copy.deepcopy(good)
  fabricated["standing_semantic_decisions"].append({"key":"f" * 64,"path":"claim.md",
    "sentence_sha256":"e" * 64,"decision":"non_claim",
    "rationale":"synthetic fabricated extra","expected_citations":[]}); mutations.append((base, fabricated))
  escaped = document(deterministic, "external_reference")
  closed = next(record for record in deterministic["records"] if record["route"] != "review_required")
  escaped["standing_semantic_decisions"].append({"key":closed["key"],"path":closed["path"],
    "sentence_sha256":closed["sentence_sha256"],"decision":"non_claim",
    "rationale":"synthetic deterministic escape","expected_citations":[]}); mutations.append((deterministic, escaped))
  for changed_discovery, changed in mutations:
    try: cs.validate_standing_semantics(changed_discovery, changed, registry, matrix_ids)
    except cs.SweepError: continue
    raise AssertionError("invalid semantic reconciliation accepted")

  historical = surface({"docs/neo4j-comparison-findings.md":
    "At the pinned revision, cap.a4.unwind.subset was unsupported."})
  cs.validate_standing_semantics(
    historical, document(historical, "historical_evidence"), registry, matrix_ids)
  try: cs.validate_standing_semantics(
    historical, document(historical, "historical_evidence"), registry, set())
  except cs.SweepError: pass
  else: raise AssertionError("stale copied matrix membership was accepted")
  bad_history = [
    ("other.md", "At the pinned revision, cap.a4.unwind.subset was unsupported."),
    ("docs/neo4j-comparison-findings.md", "cap.a4.unwind.subset was unsupported."),
    ("docs/neo4j-comparison-findings.md", "At the pinned revision, cap.a4.unwind.subset is currently unsupported."),
    ("docs/neo4j-comparison-findings.md", "At the pinned revision, cap.a4.unwind.subset was unsupported and rejected."),
    ("docs/neo4j-comparison-findings.md", "The recorded observation says cap.a4.unwind.subset was unsupported."),
    ("docs/neo4j-comparison-findings.md", "At the pinned revision and recorded benchmark revision, cap.a4.unwind.subset was unsupported."),
    ("docs/neo4j-comparison-findings.md", "At the pinned revision, cap.a4.unwind.subset and cap.legacy.load.offline_bulk_import were unsupported."),
    ("docs/neo4j-comparison-findings.md", "At the pinned revision, cap.legacy.load.offline_bulk_import was unsupported."),
  ]
  for path, text in bad_history:
    discovery = surface({path:text})
    try: cs.validate_standing_semantics(
      discovery, document(discovery, "historical_evidence"), registry, matrix_ids)
    except cs.SweepError: continue
    raise AssertionError(("invalid historical decision accepted", path, text))
elif mode == "semantic_repository":
  root = pathlib.Path(sys.argv[3])
  decisions = json.loads((root / "bench/claim-surface-decisions.json").read_text())
  discovery = cs.standing_discovery(root)
  indexed = cs.validate_standing_semantics(
    discovery, decisions, cs.capability_registry(root), live_matrix_ids)
  candidates = [record for record in discovery["records"]
    if record["route"] == "review_required"]
  assert len(indexed) == len(candidates)
  assert not [record for record in candidates
    if cs._authors_capability_status(record["candidate_sentence"])]
  assert not [record for record in discovery["records"]
    if record["route"] != "review_required" and record["key"] in indexed]
  for path, phrase in [
      ("crates/grax/src/lib.rs", "statement is rejected even through"),
      ("crates/grax/src/db.rs", "reject any modifier as"),
      ("docs/neo4j-comparison-findings.md", "**explicitly rejected**")]:
    assert phrase not in (root / path).read_text(), (path, phrase)
elif mode == "standing_claims_synthetic":
  import hashlib
  registry = {"cap.a4.unwind.subset", "cap.legacy.load.offline_bulk_import"}
  matrix_statuses = {"cap.a4.unwind.subset":"supported"}
  def bundle(samples, migration_kind, semantic_kind, bundle_registry=None):
    found = [entry for path, source in sorted(samples.items())
      for entry in cs.scan_text(path, source)]
    migration_decisions = []
    for entry in found:
      kind = migration_kind.get(entry["path"], "non-claim")
      if entry["match_in_citation"]:
        kind = "non-claim"
      citations = entry["citation_tokens"] if kind == "citation-present" else []
      migration_decisions.append({key:entry[key] for key in (
        "key","context_sha256","snippet","sentence","sentence_start","sentence_end",
        "sentence_sha256")}|{"decision":kind,"rationale":"synthetic sealed migration decision",
        "citations":citations})
    records = [record for path, source in sorted(samples.items())
      for record in cs.scan_standing_text(path, source)]
    grouped = {}
    for record in records: grouped.setdefault(record["path"], []).append(record)
    sources = []
    for path, source_records in sorted(grouped.items()):
      raw = samples[path].encode()
      sources.append({"path":path,"source_sha256":hashlib.sha256(raw).hexdigest(),
        "record_count":len(source_records),
        "review_candidate_count":sum(
          record["route"] == "review_required" for record in source_records),
        "records_sha256":hashlib.sha256(json.dumps(
          source_records,sort_keys=True,separators=(",", ":")).encode()).hexdigest()})
    discovery = {"schema_version":1,"kind":"standing_status_discovery",
      "bounds":{"max_sources":cs.MAX_STANDING_SOURCES,
        "max_records":cs.MAX_STANDING_RECORDS,
        "max_review_candidates":cs.MAX_REVIEW_CANDIDATES,
        "max_candidate_sentence_bytes":cs.MAX_CANDIDATE_SENTENCE_BYTES,
        "max_artifact_bytes":cs.MAX_STANDING_BYTES},
      "sources":sources,"records":records}
    semantic_decisions = []
    for record in records:
      if record["route"] != "review_required": continue
      kind = semantic_kind.get(record["path"], "external_reference")
      citations = list(dict.fromkeys(cs.CAPABILITY_TOKEN.findall(
        record["candidate_sentence"]))) if kind in {
          "external_reference", "historical_evidence"} else []
      semantic_decisions.append({"key":record["key"],"path":record["path"],
        "sentence_sha256":record["sentence_sha256"],"decision":kind,
        "rationale":"synthetic sealed semantic decision",
        "expected_citations":citations})
    document = {"schema_version":1,"kind":"claim_vocabulary_decisions",
      "reviewer":"synthetic reviewer","decisions":migration_decisions,
      "standing_semantic_decisions":semantic_decisions}
    _, indexed = cs.validate_decisions(found, document, registry if bundle_registry is None
      else bundle_registry)
    inventory = {"schema_version":1,"kind":"claim_vocabulary_inventory",
      "reviewer":"synthetic reviewer","entries":[entry|{
        "decision":indexed[entry["key"]]["decision"],
        "rationale":indexed[entry["key"]]["rationale"],
        "citations":indexed[entry["key"]]["citations"]} for entry in found],
      "standing_discovery":discovery}
    return inventory, document

  cited, cited_decisions = bundle(
    {"claim.md":"UNWIND behavior is identified by cap.a4.unwind.subset."},
    {"claim.md":"citation-present"}, {"claim.md":"external_reference"})
  cs.validate_standing_claims(cited, cited_decisions, registry, matrix_statuses)
  nonclaim, nonclaim_decisions = bundle(
    {"claim.md":"A panic unwind drops the local guard."},
    {"claim.md":"non-claim"}, {"claim.md":"external_reference"})
  cs.validate_standing_claims(nonclaim, nonclaim_decisions, registry, matrix_statuses)
  neutral_registry, neutral_registry_decisions = bundle(
    {"claim.md":"UNWIND methodology is catalogued by cap.legacy.load.offline_bulk_import."},
    {"claim.md":"citation-present"}, {"claim.md":"external_reference"})
  cs.validate_standing_claims(
    neutral_registry, neutral_registry_decisions, registry, matrix_statuses)
  historical, historical_decisions = bundle(
    {"docs/neo4j-comparison-findings.md":
      "At the pinned revision, cap.a4.unwind.subset was supported for UNWIND."},
    {"docs/neo4j-comparison-findings.md":"citation-present"},
    {"docs/neo4j-comparison-findings.md":"historical_evidence"})
  cs.validate_standing_claims(
    historical, historical_decisions, registry, matrix_statuses)

  invalid = []
  missing, missing_decisions = bundle(
    {"claim.md":"The UNWIND capability is described here."},
    {"claim.md":"citation-required"}, {"claim.md":"external_reference"})
  invalid.append((missing, missing_decisions, registry, matrix_statuses))
  wrong_history, wrong_history_decisions = bundle(
    {"docs/neo4j-comparison-findings.md":
      "At the pinned revision, cap.a4.unwind.subset was unsupported for UNWIND."},
    {"docs/neo4j-comparison-findings.md":"citation-present"},
    {"docs/neo4j-comparison-findings.md":"historical_evidence"})
  invalid.append((wrong_history, wrong_history_decisions, registry, matrix_statuses))
  unauthorized, unauthorized_decisions = bundle(
    {"claim.md":"Grax supports UNWIND under cap.a4.unwind.subset."},
    {"claim.md":"citation-present"}, {"claim.md":"external_reference"})
  invalid.append((unauthorized, unauthorized_decisions, registry, matrix_statuses))
  registry_status, registry_status_decisions = bundle(
    {"claim.md":
      "At the pinned revision, cap.legacy.load.offline_bulk_import was supported for UNWIND."},
    {"claim.md":"citation-present"}, {"claim.md":"external_reference"})
  invalid.append((registry_status, registry_status_decisions, registry, matrix_statuses))
  stale = copy.deepcopy(cited)
  stale["standing_discovery"]["records"][0]["sentence_sha256"] = "0" * 64
  invalid.append((stale, cited_decisions, registry, matrix_statuses))
  unknown, unknown_decisions = bundle(
    {"claim.md":"UNWIND behavior is identified by cap.unknown.unwind."},
    {"claim.md":"citation-present"}, {"claim.md":"external_reference"},
    registry | {"cap.unknown.unwind"})
  invalid.append((unknown, unknown_decisions, registry, matrix_statuses))
  wrong_registered, wrong_registered_decisions = bundle(
    {"claim.md":"UNWIND behavior is identified by cap.legacy.load.offline_bulk_import."},
    {"claim.md":"citation-present"}, {"claim.md":"external_reference"})
  wrong_registered_decisions["standing_semantic_decisions"][0]["expected_citations"] = [
    "cap.a4.unwind.subset"]
  invalid.append((wrong_registered, wrong_registered_decisions, registry, matrix_statuses))
  decision_only, decision_only_decisions = bundle(
    {"claim.md":"The UNWIND capability is described here."},
    {"claim.md":"citation-required"}, {"claim.md":"external_reference"})
  decision_only_decisions["standing_semantic_decisions"][0]["expected_citations"] = [
    "cap.a4.unwind.subset"]
  invalid.append((decision_only, decision_only_decisions, registry, matrix_statuses))
  for field, value in (("status", "supported"), ("unknown", True)):
    malformed = copy.deepcopy(cited)
    malformed["entries"][0][field] = value
    invalid.append((malformed, cited_decisions, registry, matrix_statuses))
  for candidate, decisions, candidate_registry, statuses in invalid:
    try: cs.validate_standing_claims(candidate, decisions, candidate_registry, statuses)
    except cs.SweepError: continue
    raise AssertionError("invalid standing claim surface accepted")
  for statuses in ({}, {"cap.a4.unwind.subset":"unsupported"},
      {"cap.a4.unwind.subset":"provisional_copy"},
      {"cap.a4.unwind.subset":"supported", "cap.extra":"supported"}):
    try: cs.validate_standing_claims(
      historical, historical_decisions, registry, statuses)
    except cs.SweepError: continue
    raise AssertionError(("invalid live matrix status projection accepted", statuses))
  old_standing_bound, old_file_bound = cs.MAX_STANDING_BYTES, cs.MAX_FILE
  try:
    with tempfile.TemporaryDirectory() as directory:
      temporary = pathlib.Path(directory)
      oversized_inventory = temporary / "inventory.json"
      oversized_inventory.write_bytes(b"{} ")
      cs.MAX_STANDING_BYTES = 2
      try: cs.check_inventory(oversized_inventory, {})
      except cs.SweepError: pass
      else: raise AssertionError("oversized check-mode inventory was accepted")

      registry = temporary / cs.REGISTRY_PATH
      registry.parent.mkdir(parents=True)
      registry.write_bytes(b"x" * 3)
      cs.MAX_FILE = 2
      try: cs.capability_registry(temporary)
      except cs.SweepError: pass
      else: raise AssertionError("oversized capability registry was accepted")
  finally:
    cs.MAX_STANDING_BYTES, cs.MAX_FILE = old_standing_bound, old_file_bound
elif mode == "standing_claims_repository":
  root = pathlib.Path(sys.argv[3])
  inventory = json.loads((root / "bench/claim-surface-inventory.json").read_text())
  decisions = json.loads((root / "bench/claim-surface-decisions.json").read_text())
  cs.validate_standing_gate(
    root, inventory, decisions, json.loads(os.environ["R14_REPORT_STATUSES"]))
  assert not [entry for entry in inventory["entries"]
    if entry["decision"] == "citation-required"]
  cli = ["python3", str(root / "bench/py/claim_sweep.py"),
    "--root", str(root), "--decisions", str(root / "bench/claim-surface-decisions.json"),
    "--out", str(root / "bench/claim-surface-inventory.json"),
    "--matrix-ids", os.environ["R14_REPORT_IDS"],
    "--matrix-statuses", os.environ["R14_REPORT_STATUSES"], "--standing-check"]
  checked = subprocess.run(cli, capture_output=True, text=True)
  assert checked.returncode == 0, checked.stderr
  oversized = cli.copy()
  oversized[oversized.index("--matrix-statuses") + 1] = "x" * (
    cs.MAX_MATRIX_STATUSES_BYTES + 1)
  bounded = subprocess.run(oversized, capture_output=True, text=True)
  assert bounded.returncode != 0
  assert "oversized" in bounded.stderr
elif mode == "findings":
  root = pathlib.Path(sys.argv[3])
  current = cs.inventory(root, root / "bench/claim-surface-decisions.json", live_matrix_ids)
  findings = [e for e in current["entries"]
    if e["path"] == "docs/neo4j-comparison-findings.md"]
  text = (root / "docs/neo4j-comparison-findings.md").read_text()
  report_ids = set(os.environ["R14_REPORT_IDS"].split(","))
  report_statuses = json.loads(os.environ["R14_REPORT_STATUSES"])
  assert report_ids == {
    "cap.a4.capability_matrix", "cap.a4.plan_shape.unwind_generator",
    "cap.a4.unwind.limits", "cap.a4.unwind.subset"}
  registry = cs.capability_registry(root)
  required_concepts = {
      "cap.a1.relationship_create.two_anchor",
      "cap.a1.relationship_create.uncorrelated_anchors",
      "cap.a1.relationship_create.grammar",
      "cap.a2.create.fresh_slot_semantics",
      "cap.a3.index_seek.inline_literal_equality",
      "cap.a3.index_seek.parameterized",
      "cap.a3.index_seek.pushed_where",
      "cap.a3.index_seek.range_prefix",
      "cap.a4.unwind.subset",
      "cap.a4.unwind.limits",
      "cap.a4.plan_shape.unwind_generator",
      "cap.a4.capability_matrix",
      "cap.legacy.load.offline_bulk_import"}
  obsolete = [
      "Grax cannot create an edge between two existing nodes",
      "No bulk list-expansion construct",
      "Grax is literal-only",
      "Full query-language capability gap list",
      "fastest available load path", "no ACID equivalent",
      "Full join support means"]
  baseline = "ccc86e32a5c8847010136353dbd42a35d642473d"
  exact_keys = {e["key"] for e in cs.occurrences(root)
    if e["path"] == "docs/neo4j-comparison-findings.md"}

  def validate_findings(candidate, candidate_entries):
    assert {e["key"] for e in candidate_entries} == exact_keys
    assert candidate_entries
    assert not [e for e in candidate_entries if e["decision"] == "citation-required"]
    assert all(e["decision"] in {"citation-present","engine-syntax","non-claim"}
               for e in candidate_entries)
    tokens = set(cs.CAPABILITY_TOKEN.findall(candidate))
    assert tokens <= registry
    assert required_concepts <= tokens
    authority_notice = next(block for block in candidate.split("\n\n")
      if "Capability-status authority:" in block)
    assert baseline in authority_notice and "Sections 1–10 are pinned" in authority_notice
    assert not any(phrase in candidate for phrase in obsolete)
    authority = next(block for block in candidate.split("\n\n")
      if "Only" in block and "generated R14 status entries" in block)
    assert set(cs.CAPABILITY_TOKEN.findall(authority)) == report_ids
    sentences = re.split(r"(?<=[.!?])\s+", candidate)
    current_sentences = [sentence for sentence in sentences
      if re.search(r"\bcurrent\s", sentence, re.IGNORECASE)
      and not re.search(
        r"\b(?:not|no)\b[^.!?]{0,80}\bcurrent\b",
        sentence, re.IGNORECASE)]
    assert current_sentences and all(
      set(cs.CAPABILITY_TOKEN.findall(sentence)) & report_ids
      for sentence in current_sentences)
    for sentence in current_sentences:
      cited = set(cs.CAPABILITY_TOKEN.findall(sentence)) & report_ids
      explicit = set(re.findall(
        r"\b(?:is|are)\s+(supported|unsupported|shipped|unavailable|absent)\b",
        sentence, re.IGNORECASE))
      expected = {report_statuses[capability_id] for capability_id in cited}
      assert {status.lower() for status in explicit} <= expected
    def ids_between(start, end):
      first = candidate.index(start)
      last = candidate.index(end, first) if end else len(candidate)
      return set(cs.CAPABILITY_TOKEN.findall(candidate[first:last]))

    assert ids_between(
      "- The historical edge-creation probe", "- **Reads") == {
      "cap.a1.relationship_create.two_anchor",
      "cap.a1.relationship_create.uncorrelated_anchors",
      "cap.a1.relationship_create.grammar",
      "cap.a2.create.fresh_slot_semantics"}
    assert ids_between(
      "- The broader grammar inventory", "\n\n---") == {
      "cap.a4.unwind.subset", "cap.a4.unwind.limits", "cap.a4.capability_matrix"
    }
    relationship = {
      "cap.a1.relationship_create.two_anchor",
      "cap.a1.relationship_create.uncorrelated_anchors",
      "cap.a1.relationship_create.grammar",
      "cap.a2.create.fresh_slot_semantics"}
    assert ids_between(
      "The original run could not use", "\n\n| form attempted") == relationship
    assert ids_between(
      "1. **Two-anchor relationship creation.**",
      "\n\n2. **Bulk list expansion.**") == relationship
    assert ids_between(
      "2. **Bulk list expansion.**", "\n\n3. **MERGE comparison boundary.**") == {
      "cap.a4.unwind.subset", "cap.a4.unwind.limits",
      "cap.a4.plan_shape.unwind_generator"
    }
    assert ids_between(
      "3. **MERGE comparison boundary.**", "\n\n4. **Equality seek forms.**"
    ) == {"cap.a4.capability_matrix"}
    seek = {
      "cap.a3.index_seek.inline_literal_equality",
      "cap.a3.index_seek.parameterized",
      "cap.a3.index_seek.pushed_where"}
    assert ids_between(
      "4. **Equality seek forms.**", "\n\n5. **Range/prefix seek forms.**") == seek
    assert ids_between(
      "5. **Range/prefix seek forms.**", "\n\n6. **Network transaction boundary.**"
    ) == {"cap.a3.index_seek.range_prefix"}
    assert ids_between(
      "6. **Network transaction boundary.**", "\n\n## 7.") == {
      "cap.a4.capability_matrix", "cap.a4.unwind.subset", "cap.a4.unwind.limits"
    }
    assert ids_between(
      "- Seek-form interpretation belongs", "\n- Bulk-write interpretation"
    ) == seek | {"cap.a3.index_seek.range_prefix"}

  validate_findings(text, findings)
  mutations = [
    text.replace("`cap.a4.unwind.subset`, `cap.a4.unwind.limits`, and "
                 "`cap.a4.capability_matrix`", "the capability report", 1),
    text.replace("cap.a4.unwind.subset", "cap.unknown.unwind", 1),
    text.replace("`cap.a4.unwind.subset` have generated R14",
                 "`cap.a4.unwind.subset` and `cap.a3.index_seek.parameterized` "
                 "have generated R14", 1),
    text.replace("Current UNWIND and exclusion guidance",
                 "Current UNWIND is unsupported. Current UNWIND and exclusion guidance", 1),
    text.replace("Sections 1–10 are pinned to baseline revision",
                 "The historical material references baseline revision", 1),
    text.replace(
      "`cap.a4.capability_matrix`, `cap.a4.unwind.subset`, and `cap.a4.unwind.limits`.",
      "`cap.a4.capability_matrix` and `cap.a4.unwind.subset`.", 1),
  ]
  for changed in mutations:
    try: validate_findings(changed, findings)
    except (AssertionError, StopIteration): continue
    raise AssertionError("invalid findings mutation accepted")
  try: validate_findings(text, findings[:-1])
  except AssertionError: pass
  else: raise AssertionError("stale findings inventory accepted")
else:
  raise AssertionError(mode)
"#####;

fn sweep(mode: &str) -> std::process::Output {
    let matrix = grax_query::production_capability_matrix().unwrap();
    let report_ids = matrix
        .entries()
        .iter()
        .map(|entry| entry.id().as_str())
        .collect::<Vec<_>>()
        .join(",");
    let report_statuses = matrix
        .entries()
        .iter()
        .map(|entry| {
            (
                entry.id().as_str(),
                entry.metadata().entries().get("status").unwrap(),
            )
        })
        .collect::<std::collections::BTreeMap<_, _>>();
    Command::new("python3")
        .env("R14_REPORT_IDS", report_ids)
        .env(
            "R14_REPORT_STATUSES",
            serde_json::to_string(&report_statuses).unwrap(),
        )
        .args([
            "-c",
            SWEEP_DRIVER,
            root().join("bench/py").to_str().unwrap(),
            mode,
            root().to_str().unwrap(),
        ])
        .output()
        .unwrap()
}

#[test]
fn claim_vocabulary_sweep_is_whitespace_normalized_and_exhaustive() {
    let output = sweep("synthetic");
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn query_source_claims_are_exactly_cited_or_explicit_nonclaims() {
    let output = sweep("query_repository");
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn standing_status_discovery_is_exhaustive_bounded_and_fail_closed() {
    let synthetic = sweep("standing_synthetic");
    assert!(
        synthetic.status.success(),
        "{}",
        String::from_utf8_lossy(&synthetic.stderr)
    );
    let repository = sweep("standing_repository");
    assert!(
        repository.status.success(),
        "{}",
        String::from_utf8_lossy(&repository.stderr)
    );
}

#[test]
fn standing_status_semantics_are_exact_and_current_claims_are_normalized() {
    let synthetic = sweep("semantic_synthetic");
    assert!(
        synthetic.status.success(),
        "{}",
        String::from_utf8_lossy(&synthetic.stderr)
    );
    let repository = sweep("semantic_repository");
    assert!(
        repository.status.success(),
        "{}",
        String::from_utf8_lossy(&repository.stderr)
    );
}

#[test]
fn standing_claims_cite_registered_ids_and_match_the_live_matrix() {
    let synthetic = sweep("standing_claims_synthetic");
    assert!(
        synthetic.status.success(),
        "{}",
        String::from_utf8_lossy(&synthetic.stderr)
    );
    let repository = sweep("standing_claims_repository");
    assert!(
        repository.status.success(),
        "{}",
        String::from_utf8_lossy(&repository.stderr)
    );
}

#[test]
fn benchmark_claims_are_citations_not_status_authority() {
    let output = sweep("repository");
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn historical_findings_delegate_current_status_to_generated_report() {
    let output = sweep("findings");
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}
