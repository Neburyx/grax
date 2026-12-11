//! The executable's dispatch contract, exercised through the built binary.

use std::process::Command;

fn xtask(args: &[&str]) -> std::process::Output {
    Command::new(env!("CARGO_BIN_EXE_xtask"))
        .args(args)
        .output()
        .expect("run the xtask binary")
}

#[test]
fn feature_policy_passes_on_the_live_locked_graph() {
    // Forced terminal colour must not leak escape codes into the parsed evidence.
    for color in ["auto", "always"] {
        let output = Command::new(env!("CARGO_BIN_EXE_xtask"))
            .arg("feature-policy")
            .env("CARGO_TERM_COLOR", color)
            .output()
            .expect("run the xtask binary");
        assert_eq!(
            output.status.code(),
            Some(0),
            "CARGO_TERM_COLOR={color}; stderr: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert_eq!(
            String::from_utf8_lossy(&output.stdout),
            "feature-policy: ok\n"
        );
    }
}

#[test]
fn unknown_or_missing_command_is_a_usage_error() {
    for args in [
        &[][..],
        &["no-such-stage"],
        &["feature-policy", "extra"],
        &["wire-contract", "extra"],
    ] {
        assert_eq!(xtask(args).status.code(), Some(2), "args {args:?}");
    }
}

#[test]
fn unavailable_graph_evidence_fails_the_stage() {
    // `false` stands in for a cargo that cannot produce the tree: the stage must fail closed.
    let output = Command::new(env!("CARGO_BIN_EXE_xtask"))
        .arg("feature-policy")
        .env("CARGO", "false")
        .output()
        .expect("run the xtask binary");
    assert_eq!(output.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&output.stderr).contains("`cargo tree --locked"));
}

#[test]
fn a_failing_wire_contract_step_fails_the_stage() {
    // `false` stands in for a cargo whose steps fail: the stage must exit 1 and name the step.
    let output = Command::new(env!("CARGO_BIN_EXE_xtask"))
        .arg("wire-contract")
        .env("CARGO", "false")
        .output()
        .expect("run the xtask binary");
    assert_eq!(output.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&output.stderr).contains("step `grax-wire clippy` failed"));
}

#[test]
fn coverage_usage_errors_exit_2_without_running_anything() {
    for args in [
        &["coverage"][..],
        &["coverage", "--profile"],
        &["coverage", "--profile", "a7"],
        &["coverage", "--profile", "a6", "--min-lines", "1"],
        &["coverage", "--profile", "a6", "--json-out"],
        &["coverage", "--profile", "a6", "--json-out", "--min-lines"],
    ] {
        let output = xtask(args);
        assert_eq!(output.status.code(), Some(2), "args {args:?}");
        assert!(output.stdout.is_empty(), "args {args:?}");
        assert!(
            String::from_utf8_lossy(&output.stderr).starts_with("coverage: "),
            "args {args:?}"
        );
    }
}

#[test]
fn coverage_qualify_rejects_any_argument() {
    for args in [
        &["coverage-qualify", "--profile", "a5"][..],
        &["coverage-qualify", "x"],
    ] {
        let output = xtask(args);
        assert_eq!(output.status.code(), Some(2), "args {args:?}");
        assert!(output.stdout.is_empty(), "args {args:?}");
        assert!(String::from_utf8_lossy(&output.stderr).starts_with("coverage-qualify: "));
    }
}

#[test]
fn coverage_produce_rejects_any_argument() {
    for args in [
        &["coverage-produce", "--profile", "a5"][..],
        &["coverage-produce", "x"],
    ] {
        let output = xtask(args);
        assert_eq!(output.status.code(), Some(2), "args {args:?}");
        assert!(output.stdout.is_empty(), "args {args:?}");
        assert!(String::from_utf8_lossy(&output.stderr).starts_with("coverage-produce: "));
    }
}

#[test]
fn coverage_qualify_reports_both_profiles() {
    let output = xtask(&["coverage-qualify"]);
    let code = output.status.code();
    assert!(matches!(code, Some(0 | 1)), "{code:?}");
    let stdout = String::from_utf8_lossy(&output.stdout);
    for profile in ["a5", "a6"] {
        assert!(
            stdout
                .lines()
                .any(|line| line.starts_with(&format!("coverage-qualify {profile}: qualified: "))),
            "{stdout}"
        );
    }
}

#[test]
fn coverage_diff_usage_errors_exit_2() {
    for args in [
        &["coverage-diff"][..],
        &["coverage-diff", "--input", "x.json"],
        &[
            "coverage-diff",
            "--input",
            "x.json",
            "--base",
            "HEAD",
            "--min-lines",
            "101",
        ],
        &[
            "coverage-diff",
            "--input",
            "x.json",
            "--base",
            "HEAD",
            "--min-lines",
            "80",
            "y",
        ],
    ] {
        let output = xtask(args);
        assert_eq!(output.status.code(), Some(2), "args {args:?}");
        assert!(output.stdout.is_empty(), "args {args:?}");
        assert!(String::from_utf8_lossy(&output.stderr).starts_with("coverage-diff: "));
    }
}

#[test]
fn coverage_diff_without_an_export_exits_1_with_an_error() {
    let output = xtask(&[
        "coverage-diff",
        "--input",
        "target/xtask-coverage/no-such-export.json",
        "--base",
        "HEAD",
        "--min-lines",
        "80",
    ]);
    assert_eq!(output.status.code(), Some(1));
    assert!(output.stdout.is_empty());
    assert!(
        String::from_utf8_lossy(&output.stderr).starts_with("coverage-diff: ERROR: cannot read")
    );
}

#[test]
fn perf_gate_usage_errors_exit_2_before_any_io() {
    for args in [
        &["perf-gate"][..],
        &["perf-gate", "--baseline", "p4"],
        &["perf-gate", "--r10", "--before", "b"],
        &["perf-gate", "--verbose"],
    ] {
        let output = xtask(args);
        assert_eq!(output.status.code(), Some(2), "args {args:?}");
        assert!(output.stdout.is_empty(), "args {args:?}");
        assert!(String::from_utf8_lossy(&output.stderr).starts_with("perf-gate: "));
    }
}

/// A fresh `git init` directory under the system temp directory, removed on drop (also when an
/// assertion fails).
struct GitRoot(std::path::PathBuf);

impl GitRoot {
    fn new(tag: &str) -> GitRoot {
        let root = std::env::temp_dir().join(format!(
            "xtask-dispatch-perf-gate-{tag}-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).expect("root");
        let init = Command::new("git")
            .args(["init", "-q"])
            .current_dir(&root)
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .env_remove("GIT_DIR")
            .env_remove("GIT_WORK_TREE")
            .status()
            .expect("git init");
        assert!(init.success());
        GitRoot(root)
    }

    fn write(&self, relative: &str, value: &serde_json::Value) {
        let path = self.0.join(relative);
        std::fs::create_dir_all(path.parent().expect("parent")).expect("dir");
        std::fs::write(path, value.to_string()).expect("write");
    }

    fn perf_gate(&self, args: &[&str]) -> (Option<i32>, String, String) {
        let output = Command::new(env!("CARGO_BIN_EXE_xtask"))
            .arg("perf-gate")
            .args(args)
            .current_dir(&self.0)
            .env_remove("GIT_DIR")
            .env_remove("GIT_WORK_TREE")
            .output()
            .expect("run the xtask binary");
        (
            output.status.code(),
            String::from_utf8_lossy(&output.stdout).into_owned(),
            String::from_utf8_lossy(&output.stderr).into_owned(),
        )
    }
}

impl Drop for GitRoot {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Assert one stable `perf-gate <stage>: <why>` line on stderr, nothing on stdout, and exit 1.
fn assert_failed(outcome: &(Option<i32>, String, String), prefix: &str) {
    let (code, stdout, stderr) = outcome;
    assert_eq!(*code, Some(1), "{outcome:?}");
    assert!(stdout.is_empty(), "{outcome:?}");
    assert!(stderr.starts_with(prefix), "{outcome:?}");
    assert_eq!(stderr.lines().count(), 1, "{outcome:?}");
}

const FORM_A: [&str; 8] = [
    "--baseline",
    "p5",
    "--contract",
    "spec/perf-contract.md",
    "--hard-floors",
    "HF-1,HF-2,HF-3,HF-4,HF-5,HF-6",
    "--on-miss",
    "require-adr-amendment",
];

#[test]
fn perf_gate_without_a_sidecar_is_missing_evidence() {
    // A fresh repository root with no `target/phase5-evidence/p5.json`.
    let root = GitRoot::new("sidecar");
    assert_failed(
        &root.perf_gate(&FORM_A),
        "perf-gate sidecar: missing evidence: ",
    );
}

#[test]
fn perf_gate_form_a_reports_a_provenance_disagreement() {
    // Two requested latency witnesses whose storage media disagree; provenance runs before
    // freshness and the contract, so neither a commit nor a contract is needed to reach it.
    let root = GitRoot::new("provenance");
    let witness = |subject: &str, medium: &str| {
        serde_json::json!({
            "metadata": {
                "seed": 42,
                "dataset_node_count": 100,
                "dataset_edge_count": 200,
                "store_cache_bytes": 256_000_000_u64,
                "cache_state": "larger-than-cache",
                "indexes": ["Label0.prop0"],
                "service_config_fingerprint": 0xDEAD_BEEF_u64,
                "runtime_flavor": "CurrentThread",
                "batch_size": 10,
                "sample_count": 5,
                "concurrency": 1,
                "commit_id": "0123456789abcdef0123456789abcdef01234567",
                "platform": "aarch64-macos, 8 logical CPUs",
                "storage_medium": medium,
                "dedicated_host_acknowledged": true
            },
            "coordinate": "HardFloorWitness",
            "evidence": {"schema_version": 1, "subject": subject,
                "kind": {"Latency": {"p99_nanos": 900_000, "samples_nanos": [900_000]}}}
        })
    };
    root.write(
        "target/phase5-evidence/p5.json",
        &serde_json::json!([
            witness("Hf1IndexedPointLookup", "nvme-ssd"),
            witness("Hf2OneHopExpansion", "sata-ssd"),
        ]),
    );
    let mut args = FORM_A;
    args[5] = "HF-1,HF-2";
    assert_failed(
        &root.perf_gate(&args),
        "perf-gate provenance: provenance mismatch: storage_medium",
    );
}

/// `graxbench`-shaped R-10 reports: `imdb-load.json` and `grax-read.json`.
fn r10_reports() -> (serde_json::Value, serde_json::Value) {
    let workload =
        |p50: f64, p99: f64| serde_json::json!({"ops": 2000, "p50_ms": p50, "p99_ms": p99});
    (
        serde_json::json!({
            "dataset": "imdb", "mode": "ingest", "titles": 1000, "persons": 2000, "edges": 5000,
            "batch": 500, "memory": {"ceiling_mib": 11264, "store_cache_mib": 4096},
            "write_amplification": {"device": "disk3"},
            "title_rate_per_sec": 500.0, "person_rate_per_sec": 500.0, "edge_rate_per_sec": 500.0
        }),
        serde_json::json!({
            "transport": "embedded", "dialect": "gql", "threads": 1, "spec": {"nodes": 10_000_000},
            "memory": {"ceiling_mib": 11264, "store_cache_mib": 4096},
            "workloads": {"one_hop": workload(1.0, 2.0), "two_hop": workload(4.0, 8.0)}
        }),
    )
}

#[test]
fn perf_gate_r10_covers_pass_miss_missing_evidence_and_provenance_mismatch() {
    let root = GitRoot::new("r10");
    let r10 = [
        "--r10",
        "--before",
        "target/r10/before",
        "--after",
        "target/r10/after",
    ];
    let write_side = |side: &str, load: &serde_json::Value, read: &serde_json::Value| {
        root.write(&format!("target/r10/{side}/imdb-load.json"), load);
        root.write(&format!("target/r10/{side}/grax-read.json"), read);
    };
    // Missing evidence: no baseline at all, then a baseline without an after side.
    assert_failed(
        &root.perf_gate(&r10),
        "perf-gate r10: baseline unavailable: ",
    );
    let (load, read) = r10_reports();
    write_side("before", &load, &read);
    assert_failed(&root.perf_gate(&r10), "perf-gate r10: missing evidence: ");
    // Within tolerance: a p99 3.125% slower (8.25 against 8; the boundary is 8.4).
    let mut after_read = read.clone();
    after_read["workloads"]["two_hop"]["p99_ms"] = serde_json::json!(8.25);
    write_side("after", &load, &after_read);
    let (code, stdout, stderr) = root.perf_gate(&r10);
    assert_eq!((code, stderr.as_str()), (Some(0), ""), "{stdout}");
    assert!(
        stdout.ends_with("perf-gate r10: pass (7/7 within tolerance)\n"),
        "{stdout}"
    );
    // A threshold miss: the comparison is printed and the exit is 1.
    after_read["workloads"]["two_hop"]["p99_ms"] = serde_json::json!(8.5);
    write_side("after", &load, &after_read);
    let (code, stdout, stderr) = root.perf_gate(&r10);
    assert_eq!((code, stderr.as_str()), (Some(1), ""), "{stdout}");
    assert!(
        stdout.ends_with(
            "perf-gate r10: fail (6/7 within tolerance; regressions: grax-read.json:workloads.two_hop.p99_ms)\n"
        ),
        "{stdout}"
    );
    // A provenance mismatch: a different store cache is not the same workload.
    let mut after_load = load.clone();
    after_load["memory"]["store_cache_mib"] = serde_json::json!(2048);
    write_side("after", &after_load, &read);
    assert_failed(
        &root.perf_gate(&r10),
        "perf-gate r10: provenance mismatch: imdb-load.json:memory.store_cache_mib ",
    );
}
