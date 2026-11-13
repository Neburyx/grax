#![forbid(unsafe_code)]

use serde_json::{json, Value};
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::atomic::{AtomicU64, Ordering};

const MANIFEST_ID: &str = "grax-phase0-host-i-058588946d24536b7-20260912T163136Z";
const FILESYSTEM_UUID: &str = "4145614c-9ada-4bd6-99be-44a51636f317";
static NEXT_PATH: AtomicU64 = AtomicU64::new(0);

struct Scratch(PathBuf);

impl Scratch {
    fn new() -> Self {
        let nonce = NEXT_PATH.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "grax-phase0-slice1-admission-{}-{nonce}",
            std::process::id()
        ));
        fs::create_dir(&path).expect("create scratch directory");
        Self(path)
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).expect("remove scratch directory");
    }
}

fn script() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../py/slice1_artifact_admission.py")
}

fn valid(profile: &str) -> Value {
    let seed = "0xC0FF_EE00_1234_5678";
    let rows = [
        (1, "current", 1, 10),
        (1, "candidate", 2, 20),
        (2, "candidate", 1, 21),
        (2, "current", 2, 11),
        (3, "current", 1, 12),
        (3, "candidate", 2, 22),
    ];
    let artifacts = rows
        .into_iter()
        .map(|(repetition, arm, order, value)| {
            json!({
                "arm_id": arm,
                "storage_engine": if arm == "current" { "redb" } else { "rocksdb" },
                "environment_id": MANIFEST_ID,
                "filesystem_uuid": FILESYSTEM_UUID,
                "started_at": format!("2026-09-12T19:4{repetition}:00Z"),
                "repetition": repetition,
                "order": order,
                "cold_cache": true,
                "fixed_seed": seed,
                "value": value,
            })
        })
        .collect::<Vec<_>>();
    json!({
        "schema_version": 1,
        "kind": "phase0_slice1_comparison",
        "profile": profile,
        "comparison_id": "slice1-check",
        "run_day": "2026-09-12",
        "artifacts": artifacts,
        "summaries": [
            {"arm_id": "current", "median": 11, "spread_min": 10, "spread_max": 12},
            {"arm_id": "candidate", "median": 21, "spread_min": 20, "spread_max": 22},
        ],
    })
}

fn invoke(scratch: &Scratch, name: &str, document: &Value) -> (Output, Vec<u8>, Vec<u8>) {
    let path = scratch.0.join(format!("{name}.json"));
    let encoded = serde_json::to_vec(document).expect("encode fixture");
    fs::write(&path, &encoded).expect("write fixture");
    let before = fs::read(&path).expect("read fixture before admission");
    let output = Command::new("python3")
        .arg(script())
        .arg("--artifact")
        .arg(&path)
        .output()
        .expect("run Slice 1 admission command");
    let after = fs::read(&path).expect("read fixture after admission");
    (output, before, after)
}

fn invoke_path(path: &Path) -> Output {
    Command::new("python3")
        .arg(script())
        .arg("--artifact")
        .arg(path)
        .output()
        .expect("run Slice 1 admission command")
}

#[test]
fn registered_profiles_are_admitted_without_rewriting_input() {
    let scratch = Scratch::new();
    for profile in ["physical_io_counter", "throwaway_spike"] {
        let (output, before, after) = invoke(&scratch, profile, &valid(profile));
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert_eq!(before, after, "admission must not rewrite its input");
        let decision: Value = serde_json::from_slice(&output.stdout).expect("decision JSON");
        assert_eq!(
            decision,
            json!({"kind": "phase0_slice1_admission", "profile": profile,
            "comparison_id": "slice1-check", "status": "accepted"})
        );
    }
}

#[test]
fn provenance_parity_scope_and_non_repair_fail_closed() {
    let scratch = Scratch::new();
    let mut cases = Vec::new();
    for index in 0..19 {
        let mut document = valid("physical_io_counter");
        let expected = match index {
            0 => {
                document["artifacts"][0]
                    .as_object_mut()
                    .unwrap()
                    .remove("storage_engine");
                "fields are not exact"
            }
            1 => {
                document["artifacts"][0]["storage_engine"] = json!("neo4j");
                "invalid storage_engine"
            }
            2 => {
                document["artifacts"][0]["environment_id"] = json!("similar-host");
                "frozen environment"
            }
            3 => {
                document["artifacts"][0]["filesystem_uuid"] = json!("other-fs");
                "frozen filesystem"
            }
            4 => {
                document["artifacts"][0]["started_at"] = json!("2026-09-13T00:00:00Z");
                "same UTC day"
            }
            5 => {
                document["artifacts"][0]["cold_cache"] = json!(false);
                "cold-cache"
            }
            6 => {
                document["artifacts"][0]["fixed_seed"] = json!("invented");
                "fixed seed"
            }
            7 => {
                document["artifacts"][2]["order"] = json!(2);
                "order is not contiguous"
            }
            8 => {
                document["artifacts"].as_array_mut().unwrap().truncate(4);
                "three to sixteen"
            }
            9 => {
                document["summaries"][0]["median"] = json!(99);
                "exact median and spread"
            }
            10 => {
                document["summaries"][0]["spread_min"] = json!(9);
                "exact median and spread"
            }
            11 => {
                document["profile"] = json!("artifact_chosen");
                "not in the Slice 1 registry"
            }
            12 => {
                document["kind"] = json!("phase0_host_manifest");
                "not a Phase 0 Slice 1 comparison"
            }
            13 => {
                document
                    .as_object_mut()
                    .unwrap()
                    .insert("applicable".into(), json!([]));
                "fields are not exact"
            }
            14 => {
                document["artifacts"][0]["value"] = json!(true);
                "not a finite number"
            }
            15 => {
                document["artifacts"][0]["repetition"] = json!(1.0);
                "not an integer"
            }
            16 => {
                document["artifacts"][1]["arm_id"] = json!("current");
                "duplicated within a repetition"
            }
            17 => {
                document["artifacts"][2]["storage_engine"] = json!("redb");
                "changes storage_engine"
            }
            _ => {
                document["artifacts"][4]["order"] = json!(2);
                document["artifacts"][5]["order"] = json!(1);
                "does not alternate by exact reversal"
            }
        };
        cases.push((format!("case-{index}"), document, expected));
    }
    for (name, document, expected) in cases {
        let (output, before, after) = invoke(&scratch, &name, &document);
        assert!(!output.status.success(), "{name} was unexpectedly admitted");
        assert!(
            output.stdout.is_empty(),
            "rejection must not publish repaired output"
        );
        assert_eq!(before, after, "rejection must not repair its input");
        let diagnostic = String::from_utf8_lossy(&output.stderr);
        assert!(diagnostic.contains(expected), "{name}: {diagnostic}");
    }
}

#[test]
fn unreadable_or_malformed_input_fails_before_admission() {
    let scratch = Scratch::new();
    let empty = scratch.0.join("empty.json");
    let malformed = scratch.0.join("malformed.json");
    let oversized = scratch.0.join("oversized.json");
    let duplicate = scratch.0.join("duplicate.json");
    let deep = scratch.0.join("deep.json");
    fs::write(&empty, []).unwrap();
    fs::write(&malformed, b"{not-json").unwrap();
    fs::write(&oversized, vec![b' '; (1 << 20) + 1]).unwrap();
    fs::write(
        &duplicate,
        br#"{"storage_engine":"redb","storage_engine":"rocksdb"}"#,
    )
    .unwrap();
    let mut nested = vec![b'['; 2_000];
    nested.extend(vec![b']'; 2_000]);
    fs::write(&deep, nested).unwrap();
    for path in [&empty, &malformed, &oversized, &scratch.0] {
        let output = invoke_path(path);
        assert!(!output.status.success(), "{} was admitted", path.display());
        assert!(output.stdout.is_empty());
        assert!(String::from_utf8_lossy(&output.stderr).contains("rejected"));
    }
    let duplicate_output = invoke_path(&duplicate);
    assert!(!duplicate_output.status.success());
    assert!(String::from_utf8_lossy(&duplicate_output.stderr).contains("duplicate JSON member"));
    let deep_output = invoke_path(&deep);
    assert!(!deep_output.status.success());
    let deep_diagnostic = String::from_utf8_lossy(&deep_output.stderr);
    assert!(deep_diagnostic.contains("rejected"));
    assert!(!deep_diagnostic.contains("Traceback"));

    #[cfg(unix)]
    {
        let link = scratch.0.join("candidate-link.json");
        std::os::unix::fs::symlink(&malformed, &link).unwrap();
        let output = invoke_path(&link);
        assert!(!output.status.success(), "symlink input was admitted");
        assert!(output.stdout.is_empty());
        assert!(String::from_utf8_lossy(&output.stderr).contains("rejected"));
    }
}
