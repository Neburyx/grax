//! R15's observation-only percentiles and two same-transport row-throughput gates.
#![forbid(unsafe_code)]

use serde_json::Value;
use std::{
    path::{Path, PathBuf},
    process::Command,
};

const DRIVER: &str = r#"
import json, math, sys
sys.path.insert(0, sys.argv[1])
import r15_accept as module

cells = {
  "cell.write.update_embedded": ("embedded", "update", None, 10.0, 999999999.0),
  "cell.write.update_unwind_embedded": ("embedded", "update_unwind", 1000, 1.0, 0.000001),
  "cell.write.update_http": ("http", "update", None, 20.0, 999999999.0),
  "cell.write.update_unwind_http": ("http", "update_unwind", 1000, 2.0, 0.000001),
}
rows=[]
for cell,(transport,leg,batch,wall,ops_rate) in cells.items():
  values={"ops_per_sec":ops_rate,"mean_ms":3.0,"p50_ms":1.0,"p90_ms":2.0,
          "p99_ms":3.0,"max_ms":4.0,"rows_total":1000,"wall_secs":wall}
  for metric,value in values.items():
    rows.append({"cell_id":cell,"tuple":{"engine":"grax","transport":transport,"leg":leg,
      "workload":None,"dialect":None,"concurrency":None,"batch_size":batch},"qualifiers":{},
      "metric_id":"metric."+metric,"value":value,"provenance":{"common":{"run_id":"same"}}})
doc={"schema_version":1,"kind":"r15_validated_cells","capability_refs":list(module.CAPABILITIES),
  "rows":rows,"excluded_cells":[{"cell_id":"cell.write.update_unwind_bolt","classification":"excluded",
  "exclusion_reason":"dimension-inapplicable"}]}
mode=sys.argv[2]
if mode == "low":
  next(r for r in rows if r["cell_id"]=="cell.write.update_unwind_http" and r["metric_id"]=="metric.wall_secs")["value"]=5.0
elif mode == "cross":
  rows[0]["tuple"]["transport"]="http"
elif mode == "duplicate":
  rows[-1]=dict(rows[0])
elif mode == "bolt":
  rows[0]["cell_id"]="cell.write.update_unwind_bolt"
elif mode == "nan":
  rows[0]["value"]=float("nan")
try:
  print(json.dumps(module.evaluate(doc),allow_nan=False,sort_keys=True))
except Exception as error:
  print(type(error).__name__,file=sys.stderr); raise SystemExit(1)
"#;

fn root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .parent()
        .unwrap()
        .to_path_buf()
}

fn run(mode: &str) -> std::process::Output {
    Command::new("python3")
        .args([
            "-c",
            DRIVER,
            root().join("bench/py").to_str().unwrap(),
            mode,
        ])
        .output()
        .unwrap()
}

#[test]
fn both_transports_pass_from_rows_over_wall_while_ops_per_sec_is_ignored() {
    let output = run("good");
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let handoff: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(handoff["performance_gate"]["passed"], true);
    let ratios = handoff["performance_gate"]["ratios"].as_array().unwrap();
    assert_eq!(ratios.len(), 2);
    assert_eq!(ratios[0]["transport"], "embedded");
    assert_eq!(ratios[0]["ratio"], 10.0);
    assert_eq!(ratios[1]["transport"], "http");
    assert_eq!(ratios[1]["ratio"], 10.0);
    assert_eq!(
        handoff["percentile_observations"].as_array().unwrap().len(),
        4
    );
    for observation in handoff["percentile_observations"].as_array().unwrap() {
        let keys = observation
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect::<Vec<_>>();
        assert_eq!(keys, ["cell_id", "max_ms", "p50_ms", "p90_ms", "p99_ms"]);
    }
}

#[test]
fn low_ratio_cross_transport_duplicate_bolt_and_nonfinite_inputs_fail_closed() {
    for mode in ["low", "cross", "duplicate", "bolt", "nan"] {
        assert!(
            !run(mode).status.success(),
            "unexpected acceptance for {mode}"
        );
    }
}

#[test]
fn percentiles_are_never_decision_operands_or_thresholded() {
    let source = std::fs::read_to_string(root().join("bench/py/r15_accept.py")).unwrap();
    for metric in ["p50_ms", "p90_ms", "p99_ms", "max_ms"] {
        assert_eq!(
            source.matches(metric).count(),
            1,
            "{metric} must only be named in the observation allowlist"
        );
    }
    assert!(!source.contains("latency_threshold"));
    assert!(!source.contains("percentile_threshold"));
    assert!(source.contains("rows_total\"] / metrics[baseline_id][\"wall_secs"));
    assert!(!source.contains("ops_per_sec\"] /"));
}
