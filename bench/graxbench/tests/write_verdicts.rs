//! Runs the tests of the write benchmark's verdicts, on planted records, and holds what reads the
//! driver's records to one the driver made in check mode. No benchmark is run here.
#![forbid(unsafe_code)]

use std::{
    ffi::OsStr,
    fs,
    io::Write as _,
    path::{Path, PathBuf},
    process::{Command, Output, Stdio},
};

use serde_json::{json, Value};

/// The edges of the tiny stream, and how many of them the base store holds.
const EDGES: u64 = 40;
const LOADED: u64 = 11;

fn script(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../py")
        .join(name)
}

fn python(name: &str, arguments: &[&OsStr]) -> Output {
    Command::new("python3")
        .arg("-B")
        .arg(script(name))
        .args(arguments)
        .output()
        .unwrap()
}

/// What the driver printed, or its error.
fn driver(arguments: &[&OsStr]) -> Vec<u8> {
    let mut started = Command::new(env!("CARGO_BIN_EXE_paired-driver"))
        .args(arguments)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    // A run waits to be told to go on once it has ended; the other commands read nothing.
    let told = started.stdin.take().unwrap().write_all(b"continue\n");
    let output = started.wait_with_output().unwrap();
    let said = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{arguments:?}: {said} {told:?}");
    output.stdout
}

/// An empty folder of this test's own.
fn scratch() -> PathBuf {
    let path = Path::new(env!("CARGO_TARGET_TMPDIR")).join("write-collect");
    match fs::remove_dir_all(&path) {
        Err(error) if error.kind() != std::io::ErrorKind::NotFound => panic!("{error}"),
        _ => {}
    }
    for folder in ["records", "logs"] {
        fs::create_dir_all(path.join(folder)).unwrap();
    }
    path
}

/// The record holds what the engine's own log says was flushed, so the run is a real one: of this
/// build, on a tiny input, in check mode, which takes no figure.
#[test]
fn the_flushes_of_a_real_run_are_collected_and_its_names_are_read() {
    let at = scratch();
    let [store, run, expected, checked] =
        ["store", "run.json", "expected.json", "base-check.json"].map(|name| at.join(name));
    let record = at.join("records/run.json");
    let log = at.join("logs/engine-log");
    let asked = json!({
        "scope": "test",
        "repetition": 0,
        "session": "s",
        "binary_sha256": "0".repeat(64),
        "cell": {
            "name": "tiny",
            "warm": false,
            "disk_waits": true,
            "settings": {
                "store_cache_bytes": 32 << 20,
                "total_ceiling_bytes": 1 << 30,
                "write_buffer_percent": 25,
                "log_flush_trigger_bytes": 512 << 20,
            },
            "input": {
                "profile": "tuning",
                "payload": "three_property",
                "edges": EDGES,
                "nodes_per_commit": 2,
                "edges_per_commit": 7,
                "loaded": LOADED,
            },
            "phases": [
                {"kind": "apply", "write_path": "ordinary", "edges_per_commit": 4, "end": EDGES},
            ],
        },
        "supplied": {
            "commits": {"redb": "a".repeat(40), "rocksdb": "b".repeat(40)},
            "driver_source_sha256": "1".repeat(64),
            "build_flags": "",
            "engine_log": log,
            "record": record,
            "base_check": checked,
        },
    });
    fs::write(&run, asked.to_string()).unwrap();
    let [store, run, expected_file, checked_file] =
        [&store, &run, &expected, &checked].map(|path| path.as_os_str());
    driver(&["load".as_ref(), store, run]);
    fs::write(&expected, driver(&["expect".as_ref(), run])).unwrap();
    let check = driver(&["verify".as_ref(), store, run, expected_file]);
    fs::write(checked_file, check).unwrap();
    driver(&["check".as_ref(), store, run, expected_file]);

    let conform = |record: &Path| {
        python(
            "write_conform.py",
            &[record.as_os_str(), "--no-figures".as_ref()],
        )
    };
    let named = conform(&record);
    let said = String::from_utf8_lossy(&named.stdout);
    assert!(named.status.success(), "{said}");

    let [records, logs, kept] = ["records", "logs", "kept"].map(|name| at.join(name));
    let collect = || {
        let folders = [records.as_os_str(), logs.as_os_str(), kept.as_os_str()];
        python("write_collect.py", &folders)
    };
    let collected = collect();
    let found: Value = serde_json::from_slice(&collected.stdout).unwrap();
    assert!(collected.status.success(), "{found}");
    let found = found.as_object().unwrap().values().next().unwrap();
    // Each edge is written once under a key of 8 bytes, beside its value.
    let edges = &found["families"]["edges"];
    let applied = EDGES - LOADED;
    assert_eq!(edges["entries"], json!(applied), "{found}");
    assert!(edges["bytes"].as_u64().unwrap() > 8 * applied, "{found}");
    let hash = found["log_sha256"].as_str().unwrap();
    let copy = fs::read(kept.join(format!("{hash}.log"))).unwrap();
    assert_eq!(copy, fs::read(&log).unwrap());

    let mut changed = copy;
    changed.push(b'\n');
    fs::write(&log, changed).unwrap();
    assert_eq!(collect().status.code(), Some(1));
}

#[test]
fn write_verdicts_hold_on_planted_records() {
    for file in [
        "test_write_rows.py",
        "test_write_flags.py",
        "test_write_runs.py",
        "test_write_hypothesis.py",
        "test_write_admission.py",
        "test_write_report.py",
        "test_write_lists.py",
        "test_write_collect.py",
        "test_write_conform.py",
    ] {
        let status = Command::new("python3")
            .arg("-B")
            .arg(script(file))
            .status()
            .unwrap();
        assert!(status.success(), "{file} failed");
    }
}
