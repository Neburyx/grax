use redb::ReadableDatabase;
use rocksdb_spike_redb_baseline::{
    run_bounded, validate_schema_mapping, BoundedRunRequest, DURABILITY_NON_EQUIVALENT,
};
use rocksdb_spike_workload::{PayloadKind, Regime, FROZEN_FULL_MATRIX_ORACLE_SHA256};
use std::path::PathBuf;
use std::time::{SystemTime, UNIX_EPOCH};

fn object_keys(value: &serde_json::Value) -> Vec<&str> {
    let mut keys = value
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect::<Vec<_>>();
    keys.sort_unstable();
    keys
}

fn unique_path() -> PathBuf {
    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    PathBuf::from(format!(
        "/bench/rocksdb-redb-baseline-integration-{}-{nonce}.redb",
        std::process::id()
    ))
}

#[test]
fn public_runner_consumes_the_frozen_manifest_and_oracle() {
    validate_schema_mapping().unwrap();
    let database_path = unique_path();
    let report = run_bounded(&BoundedRunRequest {
        database_path: database_path.clone(),
        payload: PayloadKind::GraxbenchOneProperty,
        sync: false,
        growth_edges: 0,
        regime: Regime::Ingest,
        grouping_setting: 1_000,
        edge_count: 1_001,
        cache_bytes: 128 * 1024 * 1024,
        device_name: "nvme1n1".into(),
        delete_after_verify: true,
    })
    .unwrap();
    assert_eq!(report.storage_engine, "redb");
    assert_eq!(report.redb_version, "4.2.0");
    assert_eq!(report.durability, DURABILITY_NON_EQUIVALENT);
    assert_eq!(report.executed_edge_count, 1_001);
    assert_eq!(report.endpoint_reads, 2_002);
    assert_eq!(report.physical_commits.observed_physical_commit_count, 2);
    assert_eq!(report.physical_commits.final_commit_sequence, 2);
    assert_eq!(report.full_oracle_sha256, FROZEN_FULL_MATRIX_ORACLE_SHA256);
    assert_eq!(report.expected_graph_sha256, report.observed_graph_sha256);
    assert_eq!(
        report.measurements.scope.result_purpose,
        "unadmitted_whole_edge_run"
    );
    assert_eq!(
        report.measurements.sustained_edge_rate.committed_edges,
        1_001
    );
    assert_eq!(report.measurements.commit_latency.sample_count, 2);
    assert_eq!(report.measurements.counter_source.device_name, "nvme1n1");
    assert_eq!(
        report.measurements.counters.after.process_write_bytes
            - report.measurements.counters.before.process_write_bytes,
        report.measurements.counters.process_write_bytes
    );
    assert_eq!(
        report.measurements.counters.after.device_sectors_written
            - report.measurements.counters.before.device_sectors_written,
        report.measurements.counters.device_write_bytes / 512
    );
    assert_eq!(
        report
            .measurements
            .commit_latency
            .buckets
            .iter()
            .map(|bucket| bucket.count)
            .sum::<u64>(),
        report.measurements.commit_latency.sample_count
    );
    let serialized = serde_json::to_value(&report.measurements).unwrap();
    assert_eq!(
        object_keys(&serialized),
        [
            "commit_latency",
            "counter_source",
            "counters",
            "device_write_amplification",
            "finished_utc",
            "process_write_amplification",
            "scope",
            "started_utc",
            "sustained_edge_rate",
        ]
    );
    assert_eq!(
        object_keys(&serialized["scope"]),
        [
            "redb_version",
            "result_purpose",
            "schema_version",
            "storage_engine"
        ]
    );
    assert_eq!(report.measurements.counter_source.major, 259);
    assert_eq!(report.measurements.counter_source.minor, 1);
    assert_eq!(report.measurements.counter_source.sector_bytes, 512);
    assert!(report
        .measurements
        .sustained_edge_rate
        .edges_per_second
        .is_finite());
    assert!(report.measurements.sustained_edge_rate.elapsed_ns > 0);
    assert_eq!(
        report
            .measurements
            .commit_latency
            .buckets
            .iter()
            .map(|bucket| bucket.count)
            .sum::<u64>(),
        report.physical_commits.observed_physical_commit_count
    );
    let counters = &report.measurements.counters;
    assert_eq!(
        counters.after.process_write_bytes - counters.before.process_write_bytes,
        counters.process_write_bytes
    );
    assert_eq!(
        counters.after.device_sectors_written - counters.before.device_sectors_written,
        counters.device_write_bytes / 512
    );
    assert_eq!(
        counters.after.database_file_bytes - counters.before.database_file_bytes,
        counters.database_storage_delta_bytes
    );
    let serialized = serde_json::to_string(&report.measurements).unwrap();
    for forbidden in [
        "wal",
        "flush",
        "compaction",
        "median",
        "spread",
        "admission",
    ] {
        assert!(
            !serialized.contains(forbidden),
            "forbidden field {forbidden}"
        );
    }
    assert!(!database_path.exists());
}

#[test]
fn public_measurement_covers_immediate_durability() {
    let database_path = unique_path();
    let report = run_bounded(&BoundedRunRequest {
        database_path: database_path.clone(),
        payload: PayloadKind::ImdbThreeProperty,
        sync: true,
        growth_edges: 0,
        regime: Regime::Server,
        grouping_setting: 8,
        edge_count: 9,
        cache_bytes: 128 * 1024 * 1024,
        device_name: "nvme1n1".into(),
        delete_after_verify: true,
    })
    .unwrap();
    assert_eq!(report.durability, "immediate");
    assert_eq!(report.measurements.sustained_edge_rate.committed_edges, 9);
    assert_eq!(report.measurements.commit_latency.sample_count, 2);
    assert!(report.measurements.sustained_edge_rate.elapsed_ns > 0);
    assert!(report
        .measurements
        .sustained_edge_rate
        .edges_per_second
        .is_finite());
    assert!(!database_path.exists());
}

#[test]
fn invalid_counter_scope_fails_before_edge_execution_and_retains_database() {
    let database_path = unique_path();
    let error = run_bounded(&BoundedRunRequest {
        database_path: database_path.clone(),
        payload: PayloadKind::ImdbThreeProperty,
        sync: true,
        growth_edges: 0,
        regime: Regime::Server,
        grouping_setting: 1,
        edge_count: 1,
        cache_bytes: 128 * 1024 * 1024,
        device_name: "not-the-backing-device".into(),
        delete_after_verify: true,
    })
    .unwrap_err();
    assert!(error.contains("device write-bytes counter unavailable"));
    assert!(database_path.exists());
    let database = redb::Database::open(&database_path).unwrap();
    let read = database.begin_read().unwrap();
    let edges = read
        .open_table(redb::TableDefinition::<u64, &'static [u8]>::new("edges"))
        .unwrap();
    assert_eq!(redb::ReadableTableMetadata::len(&edges).unwrap(), 0);
    drop((edges, read, database));
    std::fs::remove_file(database_path).unwrap();
}

#[test]
fn public_runner_rejects_noncanonical_coordinates_before_creating_redb() {
    let database_path = unique_path();
    let error = run_bounded(&BoundedRunRequest {
        database_path: database_path.clone(),
        payload: PayloadKind::ImdbThreeProperty,
        sync: true,
        growth_edges: 0,
        regime: Regime::Server,
        grouping_setting: 10_000,
        edge_count: 1,
        cache_bytes: 1,
        device_name: "nvme1n1".into(),
        delete_after_verify: false,
    })
    .unwrap_err();
    assert!(error.contains("coordinate"));
    assert!(!database_path.exists());
}
