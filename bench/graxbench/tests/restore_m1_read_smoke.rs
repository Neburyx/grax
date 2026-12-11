//! RESTORE M1: the real `grax-read` executable on a bounded fixture, consumed by the live report
//! validator (`bench/py/report_artifact.py`), in `bench/run-all.sh`'s structured embedded shape.
#![forbid(unsafe_code)]

use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use graxbench::{build_index, create_db, intern, load_bulk, load_limits, Budget, EdgeOrder, Spec};
use serde_json::{json, Value};
use std::{
    io::Write,
    path::{Path, PathBuf},
    process::{Command, Output, Stdio},
    time::{SystemTime, UNIX_EPOCH},
};

struct TempDir(PathBuf);

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn temp_dir() -> TempDir {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock")
        .as_nanos();
    let path =
        std::env::temp_dir().join(format!("grax-m1-read-smoke-{}-{nanos}", std::process::id()));
    std::fs::create_dir_all(&path).expect("create scratch directory");
    TempDir(path)
}

fn root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

fn fixture() -> TemporaryCleanupAuthority {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("grax-m1-read-smoke").expect("reserve fixture"),
    );
    let database = OwnedTemporaryDatabase::create(&authority, |path| {
        Ok::<_, std::convert::Infallible>(create_db(
            path.to_str().expect("UTF-8 path"),
            Budget {
                ceiling_mib: 2_048,
                cache_mib: 512,
            },
            load_limits(1_000_000, 256),
        ))
    })
    .expect("create fixture");
    let db = database.handle();
    let dict = intern(db);
    load_bulk(
        db,
        &dict,
        &Spec::new(2_000, 1),
        2_000,
        2_000,
        false,
        EdgeOrder::AsWritten,
    );
    build_index(db, &dict);
    drop(database);
    authority
}

/// The frozen Grax common identity and OS facts that `phase6b_report_producers` binds.
fn write_provenance(dir: &Path) -> (PathBuf, PathBuf) {
    let common = json!({
        "schema_version": 1, "run_id": "rep-0123456789abcdef0123456789abcdef",
        "commit_id": "0123456789abcdef0123456789abcdef01234567", "hostname": "bench-host",
        "cpu_ram_spec": {"architecture": "x86_64", "cpu_model": "fixture_cpu", "logical_cpus": 16,
                         "ram_bytes": 68_719_476_736u64},
        "toolchain": {"rustc": "rustc_1.90.0", "cargo": "cargo_1.90.0", "python": "3.13.5"},
        "storage_medium": "nvme", "dedicated_host_ack": true, "storage_medium_verified": true,
        "host_equivalence": {"instance_type": "c7i.4xlarge", "kernel_version": "6.8.0",
                             "mount_options": "rw,noatime"},
        "durability": {"grax_mode": "Immediate"},
        "dataset_config": {"nodes": 10_000_000, "edges_per_node": 4,
                           "seed": 6_840_143_425_043_995_324u64},
        "grax_artifact": {"commit_id": "0123456789abcdef0123456789abcdef01234567",
                          "binaries": {"grax_write_sha256": "a".repeat(64),
                                       "grax_serve_sha256": "b".repeat(64)}},
    });
    let os = json!({
        "schema_version": 1, "platform": "linux", "architecture": "x86_64",
        "memory_max_bytes": 12_884_901_888u64, "memory_swap_max_bytes": 0,
        "memory_accounting": true, "cpu_quota_micros_per_sec": 16_000_000,
        "cpu_quota_cores": 16, "cpu_accounting": true,
    });
    let common_path = dir.join("common.json");
    let os_path = dir.join("resource.json");
    std::fs::write(&common_path, common.to_string()).unwrap();
    std::fs::write(&os_path, os.to_string()).unwrap();
    (common_path, os_path)
}

fn grax_read(db: &Path, common: &Path, os: &Path, ops: &str, out: &Path) -> Output {
    Command::new(env!("CARGO_BIN_EXE_grax-read"))
        .args([
            "--db",
            db.to_str().unwrap(),
            "--nodes",
            "2000",
            "--ops",
            ops,
        ])
        .args([
            "--threads",
            "1",
            "--ceiling-mib",
            "11264",
            "--cache-mib",
            "4096",
        ])
        .args(["--dialect", "param", "--workloads", "point_lookup,one_hop"])
        .args(["--cache-state", "warm"])
        .args(["--provenance", common.to_str().unwrap()])
        .args(["--resource-facts", os.to_str().unwrap()])
        .args(["--out", out.to_str().unwrap()])
        .output()
        .expect("run grax-read")
}

fn assert_live_validator_accepts(rows: &Value) {
    let mut child = Command::new("python3")
        .args([
            "-c",
            "import json,os,sys; sys.path.insert(0, os.path.join(sys.argv[1], 'bench/py')); \
             import report_artifact; report_artifact.validate_rows(json.load(sys.stdin))",
        ])
        .arg(root())
        .stdin(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("run the live report validator");
    child
        .stdin
        .take()
        .unwrap()
        .write_all(rows.to_string().as_bytes())
        .unwrap();
    let output = child.wait_with_output().unwrap();
    assert!(
        output.status.success(),
        "live report validator rejected grax-read rows: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn real_grax_read_publishes_validator_accepted_rows_and_fails_closed() {
    let authority = fixture();
    let db = authority.path().expect("fixture path");
    let scratch = temp_dir();
    let (common, os) = write_provenance(&scratch.0);

    let out = scratch.0.join("report.json");
    let run = grax_read(&db, &common, &os, "20", &out);
    assert!(
        run.status.success(),
        "grax-read failed: {}",
        String::from_utf8_lossy(&run.stderr)
    );
    let report: Value = serde_json::from_slice(&std::fs::read(&out).unwrap()).unwrap();
    assert_eq!(report["engine"], "grax");
    assert_eq!(report["transport"], "embedded");
    assert_eq!(report["dialect"], "param");
    for workload in ["point_lookup", "one_hop"] {
        assert_eq!(report["workloads"][workload]["ops"], 20, "{workload}");
        assert_eq!(
            report["workloads"][workload]["rows_total"], 20,
            "{workload}"
        );
    }
    let rows = &report["rows"];
    assert_eq!(rows.as_array().map(Vec::len), Some(16));
    assert!(rows
        .as_array()
        .unwrap()
        .iter()
        .all(|row| row["cell_id"] == "cell.read.grax_embedded_param_pair"));
    assert_live_validator_accepts(rows);

    let malformed = scratch.0.join("malformed.json");
    std::fs::write(&malformed, "{").unwrap();
    for (common, ops, case) in [
        (malformed.as_path(), "20", "malformed provenance"),
        (common.as_path(), "19", "non-canonical sample"),
    ] {
        let stale = scratch.0.join("stale.json");
        std::fs::write(&stale, "stale").unwrap();
        let rejected = grax_read(&db, common, &os, ops, &stale);
        assert!(!rejected.status.success(), "{case} was accepted");
        assert!(!stale.exists(), "{case} left stale output behind");
    }

    authority.checked_cleanup().expect("clean up the fixture");
}
