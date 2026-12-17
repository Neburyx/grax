#![forbid(unsafe_code)]

use grax_core::{DatabaseId, EdgeId, NodeId, PropKeyId, RelTypeId, Value};
#[cfg(feature = "backend-rocksdb")]
use grax_storage::MaintenanceOutcome;
use grax_storage::{destroy_database, Database, MeasurementAvailability};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use std::collections::BTreeMap;
use std::process::Command;

/// The RD-014 one-release legacy alias of `store_logical_bytes` (Phase R Slice 8j).
const LEGACY_LOGICAL_KEY: &str = "redb_stored_bytes";

fn temporary_authority(tag: &str) -> TemporaryCleanupAuthority {
    TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap())
}

#[cfg_attr(
    feature = "backend-rocksdb",
    ignore = "copying a directory database is not implemented on this engine, and this test copies one"
)]
#[test]
fn reset_closed_database_replaces_stale_lineage_and_content() {
    let base_authority = temporary_authority("grax-r7b-benchmark-base");
    let base = base_authority.path().unwrap();
    let base_database =
        OwnedTemporaryDatabase::create(&base_authority, |path| Database::create(path)).unwrap();
    let base_node = base_database
        .handle()
        .create_node(
            vec![],
            BTreeMap::from([(PropKeyId(1), Value::Str("base".to_owned()))]),
        )
        .unwrap();
    let base_lineage = base_database.handle().database_id();
    drop(base_database);

    let work_authority = temporary_authority("grax-r7b-benchmark-work");
    let work = work_authority.path().unwrap();
    let work_database =
        OwnedTemporaryDatabase::create(&work_authority, |path| Database::create(path)).unwrap();
    work_database
        .handle()
        .create_node(vec![], BTreeMap::new())
        .unwrap();
    let stale_lineage = work_database.handle().database_id();
    drop(work_database);
    assert_ne!(base_lineage, stale_lineage);

    graxbench::reset_closed_database(&base, &work).unwrap();

    let reset =
        OwnedTemporaryDatabase::create(&work_authority, |path| Database::open(path)).unwrap();
    assert_eq!(reset.handle().database_id(), base_lineage);
    let copied = reset
        .handle()
        .node(base_node)
        .unwrap()
        .expect("base node must survive");
    assert!(
        matches!(copied.props.get(&PropKeyId(1)), Some(Value::Str(value)) if value == "base"),
        "copied node must retain the base payload"
    );
    drop(reset);
    destroy_database(&work).unwrap();
    destroy_database(&base).unwrap();
    work_authority.checked_cleanup().unwrap();
    base_authority.checked_cleanup().unwrap();
}

#[test]
fn reset_closed_database_refuses_the_base_as_its_work_target() {
    let base_authority = temporary_authority("grax-r7b-benchmark-same-target");
    let base = base_authority.path().unwrap();
    let database =
        OwnedTemporaryDatabase::create(&base_authority, |path| Database::create(path)).unwrap();
    let lineage = database.handle().database_id();
    drop(database);

    assert!(graxbench::reset_closed_database(&base, &base).is_err());
    let reopened = OwnedTemporaryDatabase::create(&base_authority, |path| Database::open(path))
        .expect("same-target refusal must preserve the base");
    assert_eq!(reopened.handle().database_id(), lineage);
    drop(reopened);
    destroy_database(&base).unwrap();
    base_authority.checked_cleanup().unwrap();
}

#[test]
fn incremental_drivers_keep_lifecycle_work_outside_measurement() {
    let direct = include_str!("../src/bin/imdb-incremental.rs");
    let unwind = include_str!("../src/bin/imdb-incremental-unwind.rs");
    assert_driver_contract(direct, &["\"dataset\": \"imdb\"", "\"working_sets\":"]);
    assert_driver_contract(
        unwind,
        &["\"dataset\": \"imdb-rich\"", "\"mode\": \"unwind\""],
    );
}

#[test]
fn db_space_lifecycle_commands_and_legacy_measurement_work_end_to_end() {
    let adapter_source = include_str!("../src/bin/db-space.rs");
    assert_eq!(
        adapter_source.matches(".lifecycle_measurements()").count(),
        1
    );
    assert!(!adapter_source.contains("std::fs::metadata(&path)"));
    assert!(!adapter_source.contains("backend_stored_bytes_for_test"));
    assert!(!adapter_source.contains("space_report_for_test"));
    assert!(!adapter_source.contains("unwrap_or(0)"));

    let source_authority = temporary_authority("grax-r7b-db-space-source");
    let source = source_authority.path().unwrap();
    let destination_authority = temporary_authority("grax-r7b-db-space-destination");
    let destination = destination_authority.path().unwrap();
    seed_db_space_source(&source_authority);
    // The stored-byte figure is compared across a reopen below. A directory store rewrites its
    // files after one until maintenance has settled it.
    #[cfg(feature = "backend-rocksdb")]
    settle(&source);

    let measurement = Command::new(env!("CARGO_BIN_EXE_db-space"))
        .args([
            "--db",
            source.to_str().unwrap(),
            "--ceiling-mib",
            "128",
            "--cache-mib",
            "32",
        ])
        .output()
        .unwrap();
    assert!(measurement.status.success());
    let report: serde_json::Value = serde_json::from_slice(&measurement.stdout).unwrap();
    assert_eq!(
        object_keys(&report),
        [
            "db",
            "edges",
            "logical",
            "nodes",
            "per_edge",
            LEGACY_LOGICAL_KEY,
            "store_file_count",
            "store_live_bytes",
            "store_logical_bytes",
            "store_physical_bytes",
            "store_wal_bytes"
        ]
    );
    assert_eq!(report["nodes"], 2);
    assert_eq!(report["edges"], 1);
    assert_eq!(
        object_keys(&report["logical"]),
        [
            "b_adjacency",
            "degree_counters",
            "e_pair_index",
            "edge_records",
            "label_index",
            "node_records"
        ]
    );
    assert_eq!(
        object_keys(&report["per_edge"]),
        [
            LEGACY_LOGICAL_KEY,
            "store_logical_bytes",
            "store_physical_bytes"
        ]
    );
    assert_eq!(
        report["per_edge"]["store_logical_bytes"],
        report["per_edge"][LEGACY_LOGICAL_KEY]
    );
    assert!(report["store_wal_bytes"].is_null());
    #[cfg(feature = "backend-redb")]
    {
        assert!(report["store_live_bytes"].is_null());
        assert!(report["store_file_count"].is_null());
    }
    #[cfg(feature = "backend-rocksdb")]
    {
        assert!(report["store_live_bytes"].is_u64());
        assert!(report["store_file_count"].is_u64());
    }
    assert!(report["store_physical_bytes"].as_u64().unwrap() > 0);
    let reopened =
        OwnedTemporaryDatabase::create(&source_authority, |path| Database::open(path)).unwrap();
    let direct = reopened.handle().lifecycle_measurements().unwrap();
    let MeasurementAvailability::Available(direct_stored) = direct.backend_stored_bytes else {
        panic!("selected backend must report stored bytes")
    };
    for key in ["store_logical_bytes", LEGACY_LOGICAL_KEY] {
        assert_eq!(report[key], direct_stored);
    }
    drop(reopened);
    assert_measurement_summary(&source, &String::from_utf8(measurement.stderr).unwrap());

    for invalid_args in [
        vec!["destroy", "--db"],
        vec!["destroy", "--db", "--db"],
        vec!["destroy", "--unknown"],
        vec!["destroy", "--db", source.to_str().unwrap(), "extra"],
        vec![
            "destroy",
            "--db",
            source.to_str().unwrap(),
            "--cache-mib",
            "1",
        ],
        vec![
            "copy",
            "--source",
            source.to_str().unwrap(),
            "--destination",
            destination.to_str().unwrap(),
            "--source",
            source.to_str().unwrap(),
        ],
    ] {
        let invalid = Command::new(env!("CARGO_BIN_EXE_db-space"))
            .args(invalid_args)
            .output()
            .unwrap();
        assert!(!invalid.status.success());
        assert!(invalid.stdout.is_empty());
        assert!(String::from_utf8(invalid.stderr)
            .unwrap()
            .starts_with("db-space: "));
        assert!(!destination.exists());
        assert!(
            OwnedTemporaryDatabase::create(&source_authority, |path| Database::open(path)).is_ok(),
            "invalid lifecycle syntax must fail before destroying its operand"
        );
    }

    destroy_with_db_space_twice(&source);
    destination_authority.checked_cleanup().unwrap();
    source_authority.checked_cleanup().unwrap();
}

#[cfg_attr(
    feature = "backend-rocksdb",
    ignore = "copying a directory database is not implemented on this engine, and this test copies one"
)]
#[test]
fn db_space_copy_command_preserves_lineage_and_content() {
    let source_authority = temporary_authority("grax-r7b-db-space-copy-source");
    let source = source_authority.path().unwrap();
    let destination_authority = temporary_authority("grax-r7b-db-space-copy-destination");
    let destination = destination_authority.path().unwrap();
    let SeededSource {
        lineage,
        node,
        edge,
    } = seed_db_space_source(&source_authority);

    let copied = Command::new(env!("CARGO_BIN_EXE_db-space"))
        .args([
            "copy",
            "--source",
            source.to_str().unwrap(),
            "--destination",
            destination.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(copied.status.success());
    assert!(copied.stdout.is_empty() && copied.stderr.is_empty());
    let copy = OwnedTemporaryDatabase::create(&destination_authority, |path| Database::open(path))
        .unwrap();
    assert_eq!(copy.handle().database_id(), lineage);
    assert!(copy.handle().node(node).unwrap().is_some());
    let copied_edge = copy
        .handle()
        .edge(edge)
        .unwrap()
        .expect("edge must survive copy");
    assert!(matches!(
        copied_edge.props.get(&PropKeyId(2)),
        Some(Value::Int(7))
    ));
    drop(copy);

    destroy_with_db_space_twice(&destination);
    destroy_database(&source).unwrap();
    destination_authority.checked_cleanup().unwrap();
    source_authority.checked_cleanup().unwrap();
}

struct SeededSource {
    lineage: DatabaseId,
    node: NodeId,
    edge: EdgeId,
}

/// Create a closed database of two nodes and one edge at the authority's path.
fn seed_db_space_source(authority: &TemporaryCleanupAuthority) -> SeededSource {
    let database =
        OwnedTemporaryDatabase::create(authority, |path| Database::create(path)).unwrap();
    let node = database
        .handle()
        .create_node(
            vec![],
            BTreeMap::from([(PropKeyId(1), Value::Str("source".to_owned()))]),
        )
        .unwrap();
    let peer = database
        .handle()
        .create_node(vec![], BTreeMap::new())
        .unwrap();
    let edge = database
        .handle()
        .create_edge(
            node,
            peer,
            RelTypeId(1),
            BTreeMap::from([(PropKeyId(2), Value::Int(7))]),
        )
        .unwrap();
    SeededSource {
        lineage: database.handle().database_id(),
        node,
        edge,
    }
}

/// Maintain the closed database at `path` until there is nothing left to do.
#[cfg(feature = "backend-rocksdb")]
fn settle(path: &std::path::Path) {
    let mut database = Database::open(path).unwrap();
    let settled = (0..3).any(|_| {
        let outcome = database.maintain().unwrap();
        // Releasing a snapshot can leave one more round of work.
        database.lifecycle_measurements().unwrap();
        outcome == MaintenanceOutcome::AlreadyAtFixedPoint
    });
    assert!(settled, "maintenance did not reach a fixed point");
}

/// `destroy` removes the database, and succeeds again once it is gone.
fn destroy_with_db_space_twice(path: &std::path::Path) {
    for _ in 0..2 {
        let destroyed = Command::new(env!("CARGO_BIN_EXE_db-space"))
            .args(["destroy", "--db", path.to_str().unwrap()])
            .output()
            .unwrap();
        assert!(destroyed.status.success());
        assert!(destroyed.stdout.is_empty() && destroyed.stderr.is_empty());
    }
    assert!(!path.exists());
}

#[test]
fn external_http_driver_uses_the_process_lifecycle_bridge() {
    let source = include_str!("../../py/write_concurrency_http.py");
    assert!(!source.contains("import shutil"));
    assert!(!source.contains("shutil.copyfile"));
    assert!(!source.contains("os.path.exists(args[\"work-db\"])"));
    assert!(!source.contains("os.remove(args[\"work-db\"])"));
    assert!(source.contains("\"lifecycle-bin\": None"));
    assert!(source.contains(
        "(\"base-db\", \"work-db\", \"persons\", \"grax-serve-bin\", \"lifecycle-bin\")"
    ));
    assert!(source.contains("with open(path, newline=\"\") as f:"));
    assert!(source.contains("with open(args[\"out\"], \"w\") as f:"));
    assert!(source.contains("os.urandom(16)"));

    let loop_body = &source[position(source, "for threads in levels:")
        ..position(source, "    baseline = results.get")];
    let copy = position(loop_body, "copy_closed_database(args[");
    let spawn = position(loop_body, "proc = subprocess.Popen(");
    let measure = position(loop_body, "wall, written = run_one_level(");
    let result = position(loop_body, "results[str(threads)] = {");
    let terminate = position(loop_body, "proc.terminate()");
    let waited = position(loop_body, "proc.wait(timeout=10)");
    let kill = position(loop_body, "proc.kill()");
    let killed_wait = position(loop_body, "proc.wait()");
    let destroy = position(loop_body, "destroy_database(args[");
    assert!(copy < spawn && spawn < measure && measure < result);
    assert!(
        result < terminate
            && terminate < waited
            && waited < kill
            && kill < killed_wait
            && killed_wait < destroy
    );

    let script =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../py/write_concurrency_http.py");
    let probe = r#"
import json, runpy, sys
ns = runpy.run_path(sys.argv[1])
calls = []
def capture(argv, check):
    calls.append([argv, check])
ns["subprocess"].run = capture
ns["copy_closed_database"]("bridge", "base", "work")
ns["destroy_database"]("bridge", "work")
print(json.dumps(calls))
"#;
    let output = Command::new("python3")
        .args(["-c", probe, script.to_str().unwrap()])
        .output()
        .unwrap();
    assert!(output.status.success());
    let calls: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(
        calls,
        serde_json::json!([
            [
                [
                    "bridge",
                    "copy",
                    "--source",
                    "base",
                    "--destination",
                    "work"
                ],
                true
            ],
            [["bridge", "destroy", "--db", "work"], true]
        ])
    );

    for literal in [
        "\"dataset\": \"imdb-rich\"",
        "\"transport\": \"http\"",
        "\"measurement\": \"concurrent writers\"",
        "\"speedup_over_1_writer\"",
    ] {
        assert!(
            source.contains(literal),
            "missing report contract {literal}"
        );
    }
}

fn object_keys<const N: usize>(value: &serde_json::Value) -> [&str; N] {
    let mut keys: Vec<&str> = value
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect();
    keys.sort_unstable();
    keys.try_into()
        .unwrap_or_else(|keys: Vec<&str>| panic!("expected {N} keys, got {keys:?}"))
}

fn assert_measurement_summary(path: &std::path::Path, stderr: &str) {
    assert_eq!(stderr.lines().count(), 1, "measurement summary is one line");
    let prefix = format!("{}: 2 nodes, 1 edges | ", path.display());
    let body = stderr
        .trim_end()
        .strip_prefix(&prefix)
        .unwrap_or_else(|| panic!("summary must start with {prefix:?}, got {stderr:?}"));
    let fields: Vec<&str> = body.split(" | ").collect();
    assert_eq!(fields.len(), 3, "summary fields changed: {fields:?}");

    let file: Vec<&str> = fields[0].split_whitespace().collect();
    assert_eq!([file[0], file[2]], ["file", "GiB"]);
    file[1].parse::<f64>().expect("file GiB must be numeric");

    let stored: Vec<&str> = fields[1].split_whitespace().collect();
    assert_eq!(
        [stored[0], stored[1], stored[3], stored[5]],
        ["backend", "stored", "GiB", "B/edge)"]
    );
    assert!(stored[4].starts_with('('));
    stored[2]
        .parse::<f64>()
        .expect("backend stored GiB must be numeric");
    stored[4]
        .trim_start_matches('(')
        .parse::<f64>()
        .expect("bytes per edge must be numeric");

    let pair: Vec<&str> = fields[2].split_whitespace().collect();
    assert_eq!(
        [pair[0], pair[1], pair[2], pair[4]],
        ["E", "pair", "logical", "MiB"]
    );
    pair[3]
        .parse::<f64>()
        .expect("E pair logical MiB must be numeric");
}

fn assert_driver_contract(source: &str, report_keys: &[&str]) {
    assert!(!source.contains("std::fs::copy"));
    assert!(!source.contains("std::fs::remove_file"));
    assert_eq!(source.matches("reset_closed_database").count(), 1);
    assert_eq!(source.matches("destroy_database(&work)").count(), 1);
    assert_eq!(source.matches("database_physical_bytes(&base)").count(), 1);
    assert!(!source.contains("std::fs::metadata(&base)"));

    let base_measurement = position(source, "database_physical_bytes(&base)");
    let reset = position(source, "reset_closed_database");
    let open = position(source, "let db = graxbench::open_db");
    let before = position(source, "let before = read_counters");
    let timer = position(source, "let t0 = Instant::now()");
    let after = position(source, "let after = read_counters");
    let result = position(source, "results.insert(");
    let close = position(source, "drop(db);");
    let destroy = position(source, "destroy_database(&work)");
    assert!(base_measurement < reset && reset < open && open < before && before < timer);
    assert!(timer < after && after < result && result < close && close < destroy);
    assert!(source.contains("\"base_db_bytes\": base_bytes"));
    for key in report_keys {
        assert!(source.contains(key), "missing report contract {key}");
    }
}

fn position(source: &str, needle: &str) -> usize {
    source
        .find(needle)
        .unwrap_or_else(|| panic!("missing source contract: {needle}"))
}
