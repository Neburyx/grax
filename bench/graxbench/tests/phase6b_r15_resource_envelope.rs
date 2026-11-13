//! Core-P6B-R15's verified Grax resource-envelope contract.
#![forbid(unsafe_code)]

use serde_json::{json, Value};
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::atomic::{AtomicU64, Ordering};

#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;

static NEXT_FILE: AtomicU64 = AtomicU64::new(0);

const VALID_PROPERTIES: &str = concat!(
    "MemoryMax=12884901888\n",
    "MemorySwapMax=0\n",
    "MemoryAccounting=yes\n",
    "CPUQuotaPerSecUSec=16s\n",
    "CPUAccounting=yes\n",
);

const FIXTURE_DRIVER: &str = r#"
import importlib.util
import json
import pathlib
import sys

spec = importlib.util.spec_from_file_location("resource_envelope", sys.argv[1])
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)
try:
    properties = module.parse_properties(sys.argv[2])
    facts = module.validate_properties(properties, sys.argv[3], sys.argv[4], sys.argv[5], sys.argv[6])
    if sys.argv[7] != "-":
        module.write_facts(pathlib.Path(sys.argv[7]), facts)
    print(json.dumps(facts, sort_keys=True, separators=(",", ":")))
except Exception as error:
    print(type(error).__name__, file=sys.stderr)
    raise SystemExit(1)
"#;

fn repo_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(Path::parent)
        .expect("graxbench lives below the repository's bench directory")
        .to_path_buf()
}

fn validate_fixture(
    raw: &str,
    memory: &str,
    cpus: &str,
    system: &str,
    architecture: &str,
    out: Option<&Path>,
) -> Output {
    Command::new("python3")
        .arg("-c")
        .arg(FIXTURE_DRIVER)
        .arg(repo_root().join("bench/py/resource_envelope.py"))
        .arg(raw)
        .arg(memory)
        .arg(cpus)
        .arg(system)
        .arg(architecture)
        .arg(out.map_or_else(|| "-".into(), |path| path.as_os_str().to_owned()))
        .output()
        .expect("python3 must run the resource-envelope fixture driver")
}

#[test]
fn exact_canonical_facts_validate_and_emit_only_bounded_allowlisted_provenance() {
    let ordinal = NEXT_FILE.fetch_add(1, Ordering::Relaxed);
    let path = std::env::temp_dir().join(format!(
        "grax-r15-resource-{}-{ordinal}.json",
        std::process::id()
    ));
    let output = validate_fixture(
        VALID_PROPERTIES,
        "12G",
        "16",
        "Linux",
        "aarch64",
        Some(&path),
    );
    assert!(output.status.success(), "{:?}", output);
    let stdout: Value = serde_json::from_slice(&output.stdout).unwrap();
    let persisted = std::fs::read(&path).unwrap();
    let _ = std::fs::remove_file(path);
    assert!(persisted.len() <= 1024);
    assert_eq!(serde_json::from_slice::<Value>(&persisted).unwrap(), stdout);
    assert_eq!(
        stdout,
        json!({
            "architecture": "aarch64",
            "cpu_accounting": true,
            "cpu_quota_cores": 16,
            "cpu_quota_micros_per_sec": 16_000_000,
            "memory_accounting": true,
            "memory_max_bytes": 12_884_901_888u64,
            "memory_swap_max_bytes": 0,
            "platform": "linux",
            "schema_version": 1,
        })
    );
}

#[test]
fn incomplete_malformed_unbounded_or_mismatched_resource_facts_fail_closed() {
    let cases = vec![
        (
            VALID_PROPERTIES.to_owned(),
            "12G",
            "16",
            "Darwin",
            "aarch64",
        ),
        (
            VALID_PROPERTIES.to_owned(),
            "12G",
            "16",
            "Linux",
            "bad arch",
        ),
        (
            VALID_PROPERTIES.replace("MemoryMax=12884901888\n", ""),
            "12G",
            "16",
            "Linux",
            "x86_64",
        ),
        (
            format!("{VALID_PROPERTIES}Unknown=1\n"),
            "12G",
            "16",
            "Linux",
            "x86_64",
        ),
        (
            format!("{VALID_PROPERTIES}MemoryMax=12884901888\n"),
            "12G",
            "16",
            "Linux",
            "x86_64",
        ),
        (
            VALID_PROPERTIES.replace("MemoryMax=12884901888", "MemoryMax=infinity"),
            "12G",
            "16",
            "Linux",
            "x86_64",
        ),
        (
            VALID_PROPERTIES.replace("MemoryMax=12884901888", "MemoryMax=1"),
            "12G",
            "16",
            "Linux",
            "x86_64",
        ),
        (
            VALID_PROPERTIES.replace("MemorySwapMax=0", "MemorySwapMax=1"),
            "12G",
            "16",
            "Linux",
            "x86_64",
        ),
        (
            VALID_PROPERTIES.replace("MemoryAccounting=yes", "MemoryAccounting=no"),
            "12G",
            "16",
            "Linux",
            "x86_64",
        ),
        (
            VALID_PROPERTIES.replace("CPUAccounting=yes", "CPUAccounting=no"),
            "12G",
            "16",
            "Linux",
            "x86_64",
        ),
        (
            VALID_PROPERTIES.replace("CPUQuotaPerSecUSec=16s", "CPUQuotaPerSecUSec=infinity"),
            "12G",
            "16",
            "Linux",
            "x86_64",
        ),
        (
            VALID_PROPERTIES.replace("CPUQuotaPerSecUSec=16s", "CPUQuotaPerSecUSec=15s"),
            "12G",
            "16",
            "Linux",
            "x86_64",
        ),
        (VALID_PROPERTIES.to_owned(), "0G", "16", "Linux", "x86_64"),
        (VALID_PROPERTIES.to_owned(), "12G", "0", "Linux", "x86_64"),
    ];
    for (raw, memory, cpus, system, architecture) in cases {
        let output = validate_fixture(&raw, memory, cpus, system, architecture, None);
        assert!(!output.status.success(), "unexpected acceptance: {raw:?}");
        assert!(output.stdout.is_empty());
    }
}

fn production_lines(source: &str) -> impl Iterator<Item = &str> {
    source.lines().filter(|line| {
        let trimmed = line.trim_start();
        !trimmed.is_empty() && !trimmed.starts_with('#')
    })
}

#[test]
fn wrapper_and_every_grax_harness_path_pin_the_verified_symmetric_envelope() {
    let root = repo_root();
    let wrapper = std::fs::read_to_string(root.join("bench/run-in-cgroup.sh")).unwrap();
    for exact in [
        "MEM=${MEM:-12G}",
        "CPUS=${CPUS:-16}",
        "-p MemoryMax=\"$MEM\" -p MemorySwapMax=0 -p MemoryAccounting=yes",
        "-p CPUQuota=\"$((CPUS * 100))%\" -p CPUAccounting=yes",
        "python3 \"$ROOT/py/resource_envelope.py\"",
    ] {
        assert!(wrapper.contains(exact), "wrapper lost {exact}");
    }
    let verifier = wrapper.find("resource_envelope.py").unwrap();
    let payload = wrapper.find("VERIFY+=(-- \"$@\")").unwrap();
    assert!(verifier < payload, "verification must precede the payload");

    let run_all = std::fs::read_to_string(root.join("bench/run-all.sh")).unwrap();
    assert!(run_all.contains("CPUS=${CPUS:-16}"));
    for line in production_lines(&run_all)
        .filter(|line| line.contains("\"$BIN/grax-") && !line.contains("--read-artifact"))
    {
        assert!(
            line.contains("\"$CG\""),
            "direct unwrapped Grax payload: {line}"
        );
    }
    assert!(run_all.contains(
        "\"$CG\" \"$BIN/grax-serve\" --db \"$GRAXDB\" --port 7999 --ceiling-mib \"$CEIL\" --cache-mib \"$CACHE\""
    ));
    assert!(run_all.contains("grax_serve_start \"$RES/R15_http_baseline_resource.json\""));
    assert!(run_all
        .contains("GRAXBENCH_RESOURCE_FACTS_OUT=\"$RES/R15_embedded_baseline_resource.json\""));

    for relative in [
        "bench/run-reads.sh",
        "bench/run-writes.sh",
        "bench/run-cold.sh",
    ] {
        let source = std::fs::read_to_string(root.join(relative)).unwrap();
        for line in production_lines(&source).filter(|line| line.contains("run-in-cgroup.sh")) {
            assert!(
                line.contains("CPUS="),
                "{relative} lost CPU envelope: {line}"
            );
        }
    }
}

#[cfg(unix)]
#[test]
fn oversized_systemctl_stdout_or_stderr_never_starts_the_payload() {
    let root = repo_root();
    for redirect in ["", " >&2"] {
        let ordinal = NEXT_FILE.fetch_add(1, Ordering::Relaxed);
        let directory = std::env::temp_dir().join(format!(
            "grax-r15-systemctl-{}-{ordinal}",
            std::process::id()
        ));
        std::fs::create_dir(&directory).unwrap();
        let systemctl = directory.join("systemctl");
        std::fs::write(
            &systemctl,
            format!("#!/usr/bin/env bash\nprintf '%05000d' 0{redirect}\n"),
        )
        .unwrap();
        let mut permissions = std::fs::metadata(&systemctl).unwrap().permissions();
        permissions.set_mode(0o755);
        std::fs::set_permissions(&systemctl, permissions).unwrap();
        let sentinel = directory.join("payload-started");
        let old_path = std::env::var_os("PATH").unwrap_or_default();
        let mut paths = vec![directory.clone()];
        paths.extend(std::env::split_paths(&old_path));
        let output = Command::new("python3")
            .arg(root.join("bench/py/resource_envelope.py"))
            .arg("--unit")
            .arg("fixture.scope")
            .arg("--expected-memory")
            .arg("12G")
            .arg("--expected-cpus")
            .arg("16")
            .arg("--")
            .arg("/usr/bin/touch")
            .arg(&sentinel)
            .env("PATH", std::env::join_paths(paths).unwrap())
            .output()
            .unwrap();
        assert!(!output.status.success());
        assert!(!sentinel.exists(), "unverified payload was started");
        std::fs::remove_dir_all(directory).unwrap();
    }
}
