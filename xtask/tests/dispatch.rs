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
        &["production-binary", "extra"],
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
fn a_production_binary_that_does_not_build_fails_the_stage() {
    let output = Command::new(env!("CARGO_BIN_EXE_xtask"))
        .arg("production-binary")
        .env("CARGO", "false")
        .output()
        .expect("run the xtask binary");
    assert_eq!(output.status.code(), Some(1));
    assert_eq!(
        String::from_utf8_lossy(&output.stdout),
        "production-binary: the server did not build\n"
    );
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

/// A stand-in cargo that logs every invocation and fails, so a stage that runs fails and leaves a
/// record. Returns the gate's exit code, stdout, stderr and the stand-in's invocation log.
#[cfg(unix)]
fn gate(args: &[&str]) -> (Option<i32>, String, String, String) {
    stubbed("gate", args)
}

#[cfg(unix)]
fn stubbed(stage: &str, args: &[&str]) -> (Option<i32>, String, String, String) {
    let (code, stdout, stderr, calls, _) = stubbed_with(stage, args, &[]);
    (code, stdout, stderr, calls)
}

/// [`stubbed`] with `envs` added to the environment; also returns the environment the stand-in saw.
#[cfg(unix)]
fn stubbed_with(
    stage: &str,
    args: &[&str],
    envs: &[(&str, &str)],
) -> (Option<i32>, String, String, String, String) {
    use std::os::unix::fs::PermissionsExt;
    static NEXT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    let dir = std::env::temp_dir().join(format!(
        "xtask-gate-stub-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let log = dir.join("calls.log");
    let stub = dir.join("cargo");
    let env_log = dir.join("env.log");
    std::fs::write(
        &stub,
        format!(
            "#!/bin/sh\necho \"$*\" >> '{}'\nenv >> '{}'\nexit 1\n",
            log.display(),
            env_log.display()
        ),
    )
    .unwrap();
    std::fs::set_permissions(&stub, std::fs::Permissions::from_mode(0o755)).unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_xtask"))
        .arg(stage)
        .args(args)
        .env("CARGO", &stub)
        .envs(envs.iter().copied())
        .output()
        .expect("run the xtask binary");
    let calls = std::fs::read_to_string(&log).unwrap_or_default();
    let seen = std::fs::read_to_string(&env_log).unwrap_or_default();
    let _ = std::fs::remove_dir_all(&dir);
    (
        output.status.code(),
        String::from_utf8_lossy(&output.stdout).into_owned(),
        String::from_utf8_lossy(&output.stderr).into_owned(),
        calls,
        seen,
    )
}

#[cfg(unix)]
#[test]
fn the_gate_does_not_pass_outside_test_or_build_settings_to_its_children() {
    let removed = [
        "NEXTEST_RETRIES",
        "NEXTEST_FLAKY_RESULT",
        "CARGO_PROFILE_DEV_OVERFLOW_CHECKS",
        "CARGO_PROFILE_TEST_DEBUG_ASSERTIONS",
        "RUSTFLAGS",
        "CARGO_ENCODED_RUSTFLAGS",
        "CARGO_BUILD_RUSTFLAGS",
        "CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_RUSTFLAGS",
    ];
    let kept = ["NEXTEST_TEST_THREADS", "CARGO_PROFILE_DEV_DEBUG"];
    let envs: Vec<(&str, &str)> = removed
        .iter()
        .chain(&kept)
        .map(|name| (*name, "2"))
        .collect();
    let (_, stdout, _, _, seen) = stubbed_with("gate", &[], &envs);
    let names: Vec<&str> = seen
        .lines()
        .filter_map(|line| line.split_once('=').map(|(name, _)| name))
        .collect();
    for name in removed {
        assert!(!names.contains(&name), "{name}: {stdout}");
    }
    for name in kept {
        assert!(names.contains(&name), "{name}: {stdout}");
    }
}

#[cfg(unix)]
#[test]
fn gate_rejects_every_form_outside_the_closed_set_before_running_anything() {
    for args in [
        &["6x"][..],
        &["07"],
        &["5"],
        &["ALL"],
        &[""],
        &[" 6"],
        &["0c", "extra"],
        &["all", "all"],
    ] {
        let (code, stdout, stderr, calls) = gate(args);
        assert_eq!(code, Some(2), "args {args:?}");
        assert_eq!(calls, "", "nothing ran for {args:?}");
        assert_eq!(stdout, "", "no heading for {args:?}");
        assert_eq!(
            stderr, "usage: cargo xtask gate [0c|6|all]\n",
            "args {args:?}"
        );
    }
}

#[cfg(unix)]
#[test]
fn ci_takes_no_arguments_and_adds_the_release_stage_last() {
    for args in [&["x"][..], &[""], &["all"], &["x", "y"]] {
        let (code, stdout, stderr, calls) = stubbed("ci", args);
        assert_eq!(code, Some(2), "args {args:?}");
        assert_eq!(calls, "", "nothing ran for {args:?}");
        assert_eq!(stdout, "", "no heading for {args:?}");
        assert_eq!(stderr, "usage: cargo xtask ci\n", "args {args:?}");
    }
    let (code, stdout, _, calls) = stubbed("ci", &[]);
    assert_eq!(code, Some(1), "{stdout}");
    assert_eq!(
        calls,
        "check --locked --workspace --all-targets --keep-going --color never --message-format=human\n"
    );
    let summary: Vec<&str> = stdout
        .lines()
        .skip_while(|line| *line != "gate ci: summary")
        .collect();
    assert_eq!(summary[1], "gate ci:   census: fail", "{stdout}");
    assert_eq!(summary[summary.len() - 2], "gate ci:   release: not run");
    assert_eq!(summary.last(), Some(&"gate ci: FAIL"));
    let (_, gate_stdout, _, _) = gate(&["all"]);
    assert!(!gate_stdout.contains("  release:"), "{gate_stdout}");
}

#[cfg(unix)]
#[test]
fn every_accepted_gate_form_reaches_the_same_live_recipe() {
    let mut reports = Vec::new();
    for (args, label) in [
        (&[][..], "0c"),
        (&["0c"], "0c"),
        (&["6"], "6"),
        (&["all"], "all"),
    ] {
        let (code, stdout, _, calls) = gate(args);
        assert_eq!(code, Some(1), "args {args:?}: {stdout}");
        // Exactly the first stage launched the stand-in.
        assert_eq!(
            calls,
            "check --locked --workspace --all-targets --keep-going --color never --message-format=human\n",
            "args {args:?}"
        );
        let prefix = format!("gate {label}:");
        assert!(stdout.starts_with(&format!("{prefix} ")), "{stdout}");
        let summary: Vec<&str> = stdout
            .lines()
            .skip_while(|line| *line != format!("{prefix} summary"))
            .collect();
        assert_eq!(summary.last(), Some(&format!("{prefix} FAIL").as_str()));
        // The first stage ran and failed under the stand-in cargo; nothing after it ran.
        let statuses: Vec<&str> = summary[1..summary.len() - 1]
            .iter()
            .map(|line| line.rsplit(": ").next().unwrap())
            .collect();
        assert_eq!(statuses[0], "fail", "{stdout}");
        assert!(
            statuses[1..].iter().all(|status| *status == "not run"),
            "{stdout}"
        );
        reports.push(stdout.replace(&prefix, "gate _:"));
    }
    assert!(reports.windows(2).all(|pair| pair[0] == pair[1]));
}

fn workspace_root() -> std::path::PathBuf {
    std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .to_path_buf()
}

#[test]
fn the_cargo_alias_is_locked_and_dispatches_to_the_gate() {
    let config = std::fs::read_to_string(workspace_root().join(".cargo/config.toml")).unwrap();
    assert!(
        config
            .lines()
            .any(|line| line == r#"xtask = "run --locked --package xtask --""#),
        "{config}"
    );
    // The literal alias: Cargo expands `xtask`, builds the binary locked and runs `gate 6x`.
    let cargo = std::env::var_os("CARGO").unwrap_or_else(|| "cargo".into());
    let output = Command::new(cargo)
        .args(["xtask", "gate", "6x"])
        .current_dir(workspace_root())
        // Build into a private target dir: this run must not re-link the binary the sibling tests
        // spawn (`CARGO_BIN_EXE_xtask`), or they can fail mid-replace with NotFound.
        .env(
            "CARGO_TARGET_DIR",
            workspace_root().join("target/xtask-alias-test"),
        )
        .output()
        .expect("run cargo");
    assert_eq!(output.status.code(), Some(2));
    assert!(output.stdout.is_empty());
    assert!(
        String::from_utf8_lossy(&output.stderr).ends_with("usage: cargo xtask gate [0c|6|all]\n")
    );
}
