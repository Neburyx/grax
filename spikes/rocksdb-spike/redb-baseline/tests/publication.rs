use rocksdb_spike_redb_baseline::artifact::{publish_new, read_verified_artifact};
use rocksdb_spike_redb_baseline::provenance::RunnerIdentity;
use rocksdb_spike_redb_baseline::{
    build_baseline_publication, publish_baseline, seal_runner, validate_baseline_publication,
    verify_baseline_publication, BaselinePublication, CellSummary, MetricSummary, MetricValue,
    ResourceEnvelope, SummarySample,
};
use rocksdb_spike_workload::{full_matrix_oracle, manifest_digest, Manifest, RunDenominators};
use std::path::PathBuf;
use std::process::Command;
use std::time::{SystemTime, UNIX_EPOCH};

fn dir() -> PathBuf {
    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let path = PathBuf::from(format!(
        "/bench/redb-publication-test-{}-{nonce}",
        std::process::id()
    ));
    std::fs::create_dir(&path).unwrap();
    path
}

fn rational(value: u64) -> MetricValue {
    MetricValue::ExactRational {
        numerator_decimal: value.to_string(),
        denominator: 1,
    }
}

fn metrics() -> Vec<MetricSummary> {
    let integer = |name: &str, value: u64| MetricSummary {
        metric: name.into(),
        sample_count: 3,
        median: rational(value),
        minimum: rational(value),
        maximum: rational(value),
        spread: rational(0),
    };
    vec![
        MetricSummary {
            metric: "sustained_edges_per_second".into(),
            sample_count: 3,
            median: MetricValue::FiniteF64 { value: 1.0 },
            minimum: MetricValue::FiniteF64 { value: 1.0 },
            maximum: MetricValue::FiniteF64 { value: 1.0 },
            spread: MetricValue::FiniteF64 { value: 0.0 },
        },
        integer("commit_p50_ns", 103),
        integer("commit_p95_ns", 103),
        integer("commit_p99_ns", 103),
        integer("commit_max_ns", 100),
        integer("process_write_bytes", 1_000),
        integer("device_write_bytes", 5_120),
        integer("database_storage_delta_bytes", 1_000),
        MetricSummary {
            metric: "process_write_amplification".into(),
            sample_count: 3,
            median: MetricValue::FiniteF64 { value: 1.0 },
            minimum: MetricValue::FiniteF64 { value: 1.0 },
            maximum: MetricValue::FiniteF64 { value: 1.0 },
            spread: MetricValue::FiniteF64 { value: 0.0 },
        },
        MetricSummary {
            metric: "device_write_amplification".into(),
            sample_count: 3,
            median: MetricValue::FiniteF64 { value: 5.12 },
            minimum: MetricValue::FiniteF64 { value: 5.12 },
            maximum: MetricValue::FiniteF64 { value: 5.12 },
            spread: MetricValue::FiniteF64 { value: 0.0 },
        },
    ]
}

fn denominator(value: &rocksdb_spike_workload::FullExpectedDenominators) -> RunDenominators {
    RunDenominators {
        input_edge_count: value.input_edge_count,
        committed_edge_count: value.committed_edge_count,
        self_loop_count: value.self_loop_count,
        endpoint_read_count: value.endpoint_read_count,
        key_mutation_count: value.key_mutation_count,
        mutations_by_kind: value.mutations_by_kind.clone(),
        mutations_by_table: value.mutations_by_table.clone(),
        mutations_by_kind_and_table: value.mutations_by_kind_and_table.clone(),
        canonical_encoded_mutation_bytes: value.canonical_encoded_mutation_bytes,
        payload_bytes: value.payload_bytes,
        batch_local_distinct_degree_keys_d: value.batch_local_distinct_degree_keys_d,
        batch_local_distinct_reltypes_r: value.batch_local_distinct_reltypes_r,
        grouping_setting: value.grouping_setting,
        expected_physical_commit_count: Some(value.expected_physical_commit_count),
        observed_physical_commit_count: value.expected_physical_commit_count,
    }
}

fn summaries(output: &std::path::Path) -> Vec<PathBuf> {
    let manifest = Manifest::frozen();
    let runner = seal_runner(RunnerIdentity {
        producing_revision: "b".repeat(40),
        tracked_dirty: false,
        repository_path: "/bench/grax".into(),
        package: "rocksdb-spike-redb-baseline".into(),
        binary_sha256: "c".repeat(64),
        source_sha256: "d".repeat(64),
        redb_version: "4.2.0".into(),
        redb_features: vec![],
        capture_sha256: String::new(),
    })
    .unwrap();
    full_matrix_oracle(&manifest)
        .unwrap()
        .cells
        .into_iter()
        .map(|expected| {
            let summary = CellSummary {
                schema_version: 1,
                kind: "phase0_slice2_redb_cell_summary".into(),
                storage_engine: "redb".into(),
                coordinate: expected.coordinate.clone(),
                manifest_sha256: manifest_digest(&manifest).unwrap(),
                schema_identity: "grax-production-schema-24-tables-v2".into(),
                layout_identity: "rd-013-existing-layout-record-codec-degree-stat-index".into(),
                writer_identity: "single-redb-writer".into(),
                coalescer_identity: "adr-087-bounded-shared-transaction-only".into(),
                baseline_label: "engine-only".into(),
                durability: if expected.coordinate.sync {
                    "immediate"
                } else {
                    "none_non_durability_equivalent"
                }
                .into(),
                host_manifest_id: "grax-phase0-host-i-058588946d24536b7-20260912T163136Z".into(),
                host_composite_sha256:
                    "9b969f40c02fe0bf07f6b6d2388e5b870c041971a6ffbc9b8765bcb1b290e5e4".into(),
                filesystem_uuid: "4145614c-9ada-4bd6-99be-44a51636f317".into(),
                resources: ResourceEnvelope {
                    verifier_schema_version: 1,
                    memory_max_bytes: 12_884_901_888,
                    memory_swap_max_bytes: 0,
                    cpu_quota_cores: 16,
                    cpu_quota_micros_per_second: 16_000_000,
                    cpu_accounting: true,
                    memory_accounting: true,
                    engine_ceiling_bytes: 11 * 1024 * 1024 * 1024,
                    redb_cache_bytes: 4 * 1024 * 1024 * 1024,
                },
                cold_cache_method: "linux_drop_caches_v1".into(),
                runner: runner.clone(),
                denominators: denominator(&expected.denominators),
                samples: (1..=3)
                    .map(|repetition| SummarySample {
                        repetition,
                        planned_block: 1,
                        planned_position: repetition,
                        actual_sequence: repetition,
                        raw_sha256: format!("{:064x}", repetition),
                        admission_sha256: format!("{:064x}", repetition + 100),
                        sustained_edges_per_second: 1.0,
                        commit_p50_ns: 103,
                        commit_p95_ns: 103,
                        commit_p99_ns: 103,
                        commit_max_ns: 100,
                        process_write_bytes: 1_000,
                        device_write_bytes: 5_120,
                        database_storage_delta_bytes: 1_000,
                        process_write_amplification: 1.0,
                        device_write_amplification: 5.12,
                    })
                    .collect(),
                metrics: metrics(),
            };
            publish_new(output, &summary).unwrap().path
        })
        .collect()
}

#[test]
fn complete_publication_is_canonical_reference_only_and_rebuildable() {
    let output = dir();
    let paths = summaries(&output);
    assert_eq!(paths.len(), 128);
    let publication = build_baseline_publication(&paths).unwrap();
    validate_baseline_publication(&publication).unwrap();
    assert_eq!(publication.cells.len(), 128);
    assert!(publication.cells.iter().any(|cell| cell.coordinate.sync));
    assert!(publication.cells.iter().any(|cell| !cell.coordinate.sync));
    assert_eq!(
        publication
            .cells
            .iter()
            .map(|cell| cell.coordinate.payload)
            .collect::<std::collections::BTreeSet<_>>()
            .len(),
        2
    );
    let mut reversed = paths.clone();
    reversed.reverse();
    assert_eq!(publication, build_baseline_publication(&reversed).unwrap());
    let identity = publish_baseline(&output, &paths).unwrap();
    verify_baseline_publication(&identity.path, &paths).unwrap();
    let mut verify_args = vec![
        "verify-baseline".to_string(),
        "--artifact".to_string(),
        identity.path.display().to_string(),
    ];
    for path in &paths {
        verify_args.push("--summary".into());
        verify_args.push(path.display().to_string());
    }
    assert!(Command::new(env!("CARGO_BIN_EXE_redb-baseline"))
        .args(verify_args)
        .status()
        .unwrap()
        .success());
    assert!(publish_baseline(&output, &paths).is_err());
    let bytes = std::fs::read(&identity.path).unwrap();
    assert!(!String::from_utf8_lossy(&bytes).contains("edges_per_second"));
    let (roundtrip, _) = read_verified_artifact::<BaselinePublication>(&identity.path).unwrap();
    assert_eq!(roundtrip, publication);
    let link = output.join("publication-alias.json");
    std::os::unix::fs::symlink(&identity.path, &link).unwrap();
    assert!(verify_baseline_publication(&link, &paths).is_err());
    std::fs::remove_dir_all(output).unwrap();
}

#[test]
fn incomplete_duplicate_and_prohibited_publications_fail_closed() {
    let output = dir();
    let paths = summaries(&output);
    assert!(build_baseline_publication(&paths[..127]).is_err());
    let mut duplicate = paths.clone();
    duplicate[127] = duplicate[0].clone();
    assert!(build_baseline_publication(&duplicate).is_err());
    let (mut runner_drift, _) = read_verified_artifact::<CellSummary>(&paths[0]).unwrap();
    runner_drift.runner.binary_sha256 = "e".repeat(64);
    runner_drift.runner = seal_runner(runner_drift.runner).unwrap();
    let runner_drift = publish_new(&output, &runner_drift).unwrap();
    let mut mixed_runner = paths.clone();
    mixed_runner[0] = runner_drift.path;
    assert!(build_baseline_publication(&mixed_runner).is_err());

    let publication = build_baseline_publication(&paths).unwrap();
    let mut weakened = publication.clone();
    weakened.limitations.missing_historical_weight = "context_only".into();
    assert!(validate_baseline_publication(&weakened).is_err());
    let mut changed_runner = publication.clone();
    changed_runner.runner.source_sha256 = "f".repeat(64);
    assert!(validate_baseline_publication(&changed_runner).is_err());
    for prohibited in [
        "rocksdb_measurement",
        "engine_ratio",
        "comparison_verdict",
        "g0_disposition",
        "production_readiness",
        "migration_safety",
        "historical_17_66x",
    ] {
        let mut value = serde_json::to_value(&publication).unwrap();
        value
            .as_object_mut()
            .unwrap()
            .insert(prohibited.into(), serde_json::json!("pass"));
        assert!(serde_json::from_value::<BaselinePublication>(value).is_err());
    }
    let mut value = serde_json::to_value(&publication).unwrap();
    value["result_purpose"] = serde_json::json!("comparative_verdict");
    assert!(serde_json::from_value::<BaselinePublication>(value).is_err());

    let mut args = vec![
        "publish-baseline".to_string(),
        "--artifact-dir".to_string(),
        output.display().to_string(),
    ];
    for path in &paths {
        args.push("--summary".into());
        args.push(path.display().to_string());
    }
    let result = Command::new(env!("CARGO_BIN_EXE_redb-baseline"))
        .args(&args)
        .output()
        .unwrap();
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    args.truncate(args.len() - 2);
    let partial = Command::new(env!("CARGO_BIN_EXE_redb-baseline"))
        .args(&args)
        .output()
        .unwrap();
    assert!(!partial.status.success());
    std::fs::remove_dir_all(output).unwrap();
}
