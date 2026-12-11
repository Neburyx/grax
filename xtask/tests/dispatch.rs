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

#[test]
fn perf_gate_without_a_sidecar_is_missing_evidence() {
    // A fresh repository root with no `target/phase5-evidence/p5.json`.
    let root =
        std::env::temp_dir().join(format!("xtask-dispatch-perf-gate-{}", std::process::id()));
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
    let output = Command::new(env!("CARGO_BIN_EXE_xtask"))
        .args([
            "perf-gate",
            "--baseline",
            "p5",
            "--contract",
            "spec/perf-contract.md",
            "--hard-floors",
            "HF-1,HF-2,HF-3,HF-4,HF-5,HF-6",
            "--on-miss",
            "require-adr-amendment",
        ])
        .current_dir(&root)
        .env_remove("GIT_DIR")
        .env_remove("GIT_WORK_TREE")
        .output()
        .expect("run the xtask binary");
    let _ = std::fs::remove_dir_all(&root);
    assert_eq!(output.status.code(), Some(1));
    assert!(output.stdout.is_empty());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.starts_with("perf-gate sidecar: missing evidence: "),
        "{stderr}"
    );
    assert_eq!(stderr.lines().count(), 1, "{stderr}");
}
