#![forbid(unsafe_code)]

use grax_storage::{destroy_database, Database, MeasurementAvailability};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use std::path::PathBuf;
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};

/// The RD-014 one-release legacy aliases of `store_logical_bytes` and `memory.store_cache_mib`
/// (Phase R Slice 8j).
const LEGACY_LOGICAL_KEY: &str = "redb_stored_bytes";
const LEGACY_CACHE_KEY: &str = "redb_cache_mib";

static NEXT_PATH: AtomicU64 = AtomicU64::new(0);

fn temp_path(tag: &str, extension: &str) -> PathBuf {
    std::env::temp_dir().canonicalize().unwrap().join(format!(
        "grax-r7c-benchmark-{tag}-{}-{}.{}",
        std::process::id(),
        NEXT_PATH.fetch_add(1, Ordering::Relaxed),
        extension
    ))
}

#[test]
fn grax_load_preserves_schema_and_publishes_neutral_measurements() {
    let database_authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("grax-r7c-benchmark-grax-load").unwrap(),
    );
    let database_path = database_authority.path().unwrap();
    let output_path = temp_path("grax-load-report", "json");
    let output = Command::new(env!("CARGO_BIN_EXE_grax-load"))
        .args([
            "--db",
            database_path.to_str().unwrap(),
            "--nodes",
            "4",
            "--epn",
            "1",
            "--batch",
            "2",
            "--edge-batch",
            "4",
            "--max-mutations",
            "1024",
            "--max-write-mib",
            "32",
            "--ceiling-mib",
            "128",
            "--cache-mib",
            "32",
            "--out",
            output_path.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "grax-load stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let report: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(
        object_keys(&report),
        vec![
            "batch",
            "edge_batch",
            "edge_mode",
            "edge_order",
            "edge_rate_per_sec",
            "edge_secs",
            "engine",
            "id_recovery_secs",
            "index_secs",
            "memory",
            "node_mode",
            "node_rate_per_sec",
            "node_secs",
            "phase",
            "phases",
            LEGACY_LOGICAL_KEY,
            "spec",
            "store_logical_bytes",
            "store_physical_bytes",
            "stored_bytes_per_element",
            "total_secs",
            "verified",
            "write_caps",
        ]
    );
    let persisted: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&output_path).unwrap()).unwrap();
    assert_eq!(persisted, report);

    assert_eq!(
        report["memory"]
            .as_object()
            .unwrap()
            .keys()
            .collect::<Vec<_>>(),
        ["ceiling_mib", LEGACY_CACHE_KEY, "store_cache_mib"]
    );
    for key in ["store_cache_mib", LEGACY_CACHE_KEY] {
        assert_eq!(report["memory"][key], 32);
    }
    let reported_physical = report["store_physical_bytes"].as_u64().unwrap();
    assert!(reported_physical > 0);
    let database =
        OwnedTemporaryDatabase::create(&database_authority, |path| Database::open(path)).unwrap();
    let direct = database.handle().lifecycle_measurements().unwrap();
    let MeasurementAvailability::Available(stored) = direct.backend_stored_bytes else {
        panic!("selected backend must report stored bytes")
    };
    assert_eq!(report["store_logical_bytes"], report[LEGACY_LOGICAL_KEY]);
    assert!(report["store_logical_bytes"].as_u64().unwrap() > 0);
    // Only the single-file store keeps its stored-byte figure across a reopen: the directory store
    // rewrites its files when it recovers.
    #[cfg(feature = "backend-redb")]
    for key in ["store_logical_bytes", LEGACY_LOGICAL_KEY] {
        assert_eq!(report[key], stored);
    }
    assert!(stored > 0);
    drop(database);

    destroy_database(&database_path).unwrap();
    database_authority.checked_cleanup().unwrap();
    std::fs::remove_file(output_path).unwrap();
}

#[test]
fn grax_load_has_one_fail_closed_neutral_measurement_site() {
    let source = include_str!("../src/bin/grax-load.rs");
    assert_eq!(source.matches(".lifecycle_measurements()").count(), 1);
    assert!(!source.contains("std::fs::metadata(&db_path)"));
    assert!(!source.contains("backend_stored_bytes_for_test"));
    assert!(!source.contains("unwrap_or(0)"));
}

#[test]
fn every_imdb_load_reporter_preserves_windows_and_uses_selected_physical_bytes() {
    let reporters = [
        (
            include_str!("../src/bin/imdb-load.rs"),
            5,
            "let c_after_edges =",
            "let edge_secs =",
        ),
        (
            include_str!("../src/bin/imdb-load-unwind.rs"),
            5,
            "let c_after_edges =",
            "let edge_secs =",
        ),
        (
            include_str!("../src/bin/imdb-load-rich.rs"),
            7,
            "let c_after_extra =",
            "let extra_secs =",
        ),
        (
            include_str!("../src/bin/imdb-load-rich-unwind.rs"),
            7,
            "let c_after_extra =",
            "let extra_secs =",
        ),
    ];

    for (source, expected_counter_calls, last_counter, last_elapsed) in reporters {
        assert_eq!(
            source.matches("read_counters(").count(),
            expected_counter_calls
        );
        assert_eq!(
            source.matches("database_physical_bytes(&db_path)").count(),
            1
        );
        assert!(!source.contains("std::fs::metadata(&db_path)"));
        assert!(!source.contains("unwrap_or(0)"));
        assert_eq!(source.matches("\"db_bytes\": file_bytes").count(), 1);

        let counter = position(source, last_counter);
        let elapsed = position(source, last_elapsed);
        let measurement = position(source, "database_physical_bytes(&db_path)");
        let report = position(source, "let report = serde_json::json!");
        assert!(counter < elapsed && elapsed < measurement && measurement < report);
    }
}

fn object_keys(value: &serde_json::Value) -> Vec<&str> {
    let mut keys: Vec<_> = value
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect();
    keys.sort_unstable();
    keys
}

fn position(source: &str, needle: &str) -> usize {
    source
        .find(needle)
        .unwrap_or_else(|| panic!("missing source contract: {needle}"))
}
