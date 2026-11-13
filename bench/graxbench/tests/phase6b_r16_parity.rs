//! R16 plan and full-multiset parity artifact acceptance/rejection matrix.
#![forbid(unsafe_code)]

use graxbench::{r16_relationship_rows, R16_ROWS};
use serde_json::{json, Value};
use std::{
    path::{Path, PathBuf},
    process::Command,
    sync::atomic::{AtomicU64, Ordering},
};

const RUN_ID: &str = "r16-parity-test";
static NEXT: AtomicU64 = AtomicU64::new(0);

struct TempDir(PathBuf);
impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .parent()
        .unwrap()
        .to_path_buf()
}

fn temp_dir() -> TempDir {
    let path = std::env::temp_dir().join(format!(
        "r16-parity-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir(&path).unwrap();
    TempDir(path)
}

fn triples() -> Vec<Value> {
    r16_relationship_rows(R16_ROWS)
        .into_iter()
        .map(|row| json!([row.source, row.destination, row.weight]))
        .collect()
}

fn capture(cell: &str) -> Value {
    json!({"schema_version":1,"run_id":RUN_ID,"cell":cell,"rows":R16_ROWS,
        "count":R16_ROWS,"triples":triples()})
}

fn node(name: &str, args: Value, children: Value, id: u64) -> Value {
    let args = args
        .as_object()
        .unwrap()
        .iter()
        .map(|(name, value)| json!({"name":name,"value":value.as_str().unwrap()}))
        .collect::<Vec<_>>();
    json!({"id":id,"name":name,"args":args,"children":children})
}

fn plan(cell: &str) -> Value {
    let unwind = node(
        "ApplyUnwind",
        json!({"slot":"Slot(0)","source":"$rows"}),
        json!([]),
        4,
    );
    let inner = node(
        "ApplySeek",
        json!({"applied_kind":"\"IndexSeekScan\"","applied_slot":"Slot(1)","applied_key":"IndexKey { label: LabelId(0), prop: PropKeyId(0) }","applied_predicate":"Conjuncts([Eq(Correlated(OtherField { slot: Slot(0), field: \"s\" }))])"}),
        json!([unwind]),
        3,
    );
    let outer = node(
        "ApplySeek",
        json!({"applied_kind":"\"IndexSeekScan\"","applied_slot":"Slot(2)","applied_key":"IndexKey { label: LabelId(0), prop: PropKeyId(0) }","applied_predicate":"Conjuncts([Eq(Correlated(OtherField { slot: Slot(0), field: \"d\" }))])"}),
        json!([inner]),
        2,
    );
    let create = node("Create", json!({}), json!([outer]), 1);
    json!({"schema_version":1,"run_id":RUN_ID,"cell":cell,"transport":cell,
           "plan":{"segments":[create]}})
}

fn set_arg(node: &mut Value, name: &str, value: &str) {
    let argument = node["args"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .find(|argument| argument["name"] == name)
        .unwrap();
    argument["value"] = json!(value);
}

fn isolation() -> Value {
    let mut kinds = vec!["reads_and_parity_complete".to_string()];
    for cell in ["embedded", "http", "bolt"] {
        for phase in [
            "fresh_reload",
            "anchors_created",
            "mutation",
            "closed",
            "reopened",
            "captured",
        ] {
            kinds.push(format!("{phase}_{cell}"));
        }
    }
    kinds.push("run_sealed".to_string());
    json!({"schema_version":1,"run_id":RUN_ID,"events":kinds.into_iter().map(|kind|
        if kind.starts_with("fresh_reload_") {
            json!({"kind":kind,"run_id":RUN_ID,"ok":true,"artifact_sha256":"a".repeat(64)})
        } else { json!({"kind":kind,"run_id":RUN_ID,"ok":true}) }).collect::<Vec<_>>()})
}

fn run_case(captures: [&Value; 3], plans: [&Value; 2], ledger: &Value) -> Option<Value> {
    let dir = temp_dir();
    let names = [
        "embedded-capture",
        "http-capture",
        "bolt-capture",
        "embedded-plan",
        "http-plan",
    ];
    for (name, value) in names.iter().zip(captures.into_iter().chain(plans)) {
        std::fs::write(
            dir.0.join(format!("{name}.json")),
            serde_json::to_vec(value).unwrap(),
        )
        .unwrap();
    }
    std::fs::write(
        dir.0.join("isolation.json"),
        serde_json::to_vec(ledger).unwrap(),
    )
    .unwrap();
    let out = dir.0.join("out.json");
    let output = Command::new("python3")
        .arg(root().join("bench/py/r16_parity.py"))
        .args([
            "--embedded-capture",
            dir.0.join("embedded-capture.json").to_str().unwrap(),
            "--http-capture",
            dir.0.join("http-capture.json").to_str().unwrap(),
            "--bolt-capture",
            dir.0.join("bolt-capture.json").to_str().unwrap(),
            "--embedded-plan",
            dir.0.join("embedded-plan.json").to_str().unwrap(),
            "--http-plan",
            dir.0.join("http-plan.json").to_str().unwrap(),
            "--isolation",
            dir.0.join("isolation.json").to_str().unwrap(),
            "--out",
            out.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    if output.status.success() {
        Some(serde_json::from_slice(&std::fs::read(out).unwrap()).unwrap())
    } else {
        assert!(!out.exists());
        None
    }
}

#[test]
fn exact_plans_and_three_oracle_plus_two_cross_engine_checks_pass() {
    let embedded = capture("embedded");
    let http = capture("http");
    let bolt = capture("bolt");
    let embedded_plan = plan("embedded");
    let http_plan = plan("http");
    let output = run_case(
        [&embedded, &http, &bolt],
        [&embedded_plan, &http_plan],
        &isolation(),
    )
    .unwrap();
    assert_eq!(output["kind"], "r16_plan_and_parity");
    assert_eq!(output["plans"].as_array().unwrap().len(), 2);
    let comparisons = output["comparisons"].as_array().unwrap();
    assert_eq!(comparisons.len(), 5);
    assert_eq!(
        comparisons
            .iter()
            .filter(|finding| finding["right"] == "generator_oracle")
            .count(),
        3
    );
    assert!(comparisons.iter().all(|finding| finding["equal"] == true));
    assert_eq!(output["count_comparisons"].as_array().unwrap().len(), 5);
}

#[test]
fn equal_but_wrong_engines_and_every_plan_degradation_fail_closed() {
    let good = [capture("embedded"), capture("http"), capture("bolt")];
    let good_plans = [plan("embedded"), plan("http")];
    let mut wrong = good.clone();
    for capture in &mut wrong {
        capture["triples"][0][2] = json!(123);
    }
    assert!(run_case(
        [&wrong[0], &wrong[1], &wrong[2]],
        [&good_plans[0], &good_plans[1]],
        &isolation()
    )
    .is_none());

    for mutation in 0..7 {
        let mut plans = good_plans.clone();
        match mutation {
            0 => {
                let outer = &mut plans[0]["plan"]["segments"][0]["children"][0];
                set_arg(outer, "applied_kind", "\"LabelScan\"");
            }
            1 => {
                let outer = &mut plans[0]["plan"]["segments"][0]["children"][0];
                set_arg(
                    outer,
                    "applied_predicate",
                    "Conjuncts([Eq(Parameter(\"d\"))])",
                );
            }
            2 => plans[0]["plan"]["segments"]
                .as_array_mut()
                .unwrap()
                .push(json!({})),
            3 => {
                plans[0]["plan"]["segments"][0]["children"][0]["children"][0]["children"][0]
                    ["children"] = json!([node("Unit", json!({}), json!([]), 9)])
            }
            4 => plans[1]["run_id"] = json!("spliced"),
            5 => {
                let root = &mut plans[0]["plan"]["segments"][0];
                let outer = &mut root["children"][0];
                set_arg(outer, "applied_slot", "Slot(1)");
            }
            _ => {
                let outer = &mut plans[0]["plan"]["segments"][0]["children"][0];
                set_arg(
                    outer,
                    "applied_predicate",
                    "Conjuncts([Eq(Correlated(OtherField { slot: Slot(0), field: \"s\" })), Eq(Correlated(OtherField { slot: Slot(0), field: \"d\" }))])",
                );
            }
        }
        assert!(
            run_case(
                [&good[0], &good[1], &good[2]],
                [&plans[0], &plans[1]],
                &isolation()
            )
            .is_none(),
            "mutation {mutation}"
        );
    }
}

#[test]
fn endpoint_property_duplicate_count_and_cross_run_capture_drift_fail() {
    let plans = [plan("embedded"), plan("http")];
    for mutation in 0..6 {
        let mut captures = [capture("embedded"), capture("http"), capture("bolt")];
        match mutation {
            0 => captures[0]["triples"][0][0] = json!(0),
            1 => captures[1]["triples"][0][1] = json!(0),
            2 => captures[2]["triples"][0][2] = json!(0),
            3 => {
                let duplicate = captures[0]["triples"][0].clone();
                captures[0]["triples"][1] = duplicate;
            }
            4 => captures[1]["count"] = json!(999),
            _ => captures[1]["run_id"] = json!("spliced"),
        }
        assert!(
            run_case(
                [&captures[0], &captures[1], &captures[2]],
                [&plans[0], &plans[1]],
                &isolation()
            )
            .is_none(),
            "mutation {mutation}"
        );
    }
}

#[test]
fn oversized_input_is_rejected_and_both_readers_use_limit_plus_one() {
    let dir = temp_dir();
    let oversized = dir.0.join("oversized.json");
    std::fs::write(&oversized, vec![b' '; 128 * 1024 + 1]).unwrap();
    let out = dir.0.join("out.json");
    std::fs::write(&out, "stale").unwrap();
    let mut command = Command::new("python3");
    command.arg(root().join("bench/py/r16_parity.py"));
    for flag in [
        "--embedded-capture",
        "--http-capture",
        "--bolt-capture",
        "--embedded-plan",
        "--http-plan",
        "--isolation",
    ] {
        command.args([flag, oversized.to_str().unwrap()]);
    }
    let result = command
        .args(["--out", out.to_str().unwrap()])
        .output()
        .unwrap();
    assert!(!result.status.success());
    assert!(!out.exists());

    let parity = std::fs::read_to_string(root().join("bench/py/r16_parity.py")).unwrap();
    let http = std::fs::read_to_string(root().join("bench/py/r16_plan_http.py")).unwrap();
    assert!(parity.contains("stream.read(MAX_INPUT + 1)"));
    assert!(http.contains("response.read(MAX_RESPONSE + 1)"));
}
