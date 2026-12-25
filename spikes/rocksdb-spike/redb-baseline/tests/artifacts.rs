use rocksdb_spike_redb_baseline::admission::{
    admit_raw, build_cell_summary, publish_admission, verify_summary,
};
use rocksdb_spike_redb_baseline::artifact::{
    content_sha256, publish_new, read_verified_artifact, validate_admission_document,
    validate_raw_document, validate_summary_document, AdmissionDecision, AdmissionStatus,
    AttemptOutcome, RawAttempt,
};
use rocksdb_spike_redb_baseline::provenance::{
    ColdCacheEvidence, ColdCacheOutcome, ExecutionOrder, HostQualification, ResourceEnvelope,
    RunProvenance,
};
use rocksdb_spike_redb_baseline::{
    assess_comparison, build_redb_candidate, publish_redb_candidate, record_attempt,
    seal_cold_cache, seal_host, seal_runner, validate_candidate_with_sources, AmplificationRatio,
    AttributionArm, BoundedRunRequest, CandidateEngine, CandidateRepetition,
    CommitLatencyDistribution, ComparisonCandidate, CounterDelta, CounterSnapshot, CounterSource,
    EligibilityStatus, LatencyBucket, LatencyHistogramConfig, MeasurementScope, MetricValue,
    ProvenanceInputs, SustainedEdgeRate, UtcBoundary, VerifiedRun, WholeRunMeasurements,
};
use rocksdb_spike_workload::{
    full_matrix_oracle, manifest_digest, matrix_cells, CellSpec, Manifest, PayloadKind,
    PhysicalGroupingBuilder, Regime, RunDenominators, FROZEN_FULL_MATRIX_ORACLE_SHA256,
};
use std::path::PathBuf;
use std::process::Command;
use std::time::{SystemTime, UNIX_EPOCH};

fn dir(label: &str) -> PathBuf {
    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let path = PathBuf::from(format!(
        "/bench/redb-artifact-test-{label}-{}-{nonce}",
        std::process::id()
    ));
    std::fs::create_dir(&path).unwrap();
    path
}

fn host() -> HostQualification {
    seal_host(HostQualification {
        record_schema_version: 1,
        capture_sha256: String::new(),
        captured_utc_unix_seconds: 1_789_257_600,
        capture_operator: "test".into(),
        host_manifest_id: "grax-phase0-host-i-058588946d24536b7-20260912T163136Z".into(),
        composite_sha256: "9b969f40c02fe0bf07f6b6d2388e5b870c041971a6ffbc9b8765bcb1b290e5e4".into(),
        instance_id: "i-058588946d24536b7".into(),
        instance_type: "c8id.4xlarge".into(),
        dmi_uuid: "ec247e5b-196d-9717-250f-9621393f23c7".into(),
        machine_id_sha256: "334cec0c2cc818556759f557f818aaa6ff226160233677f20a2c18c3b7b3b5c1"
            .into(),
        filesystem_mount: "/bench".into(),
        filesystem_type: "ext4".into(),
        filesystem_uuid: "4145614c-9ada-4bd6-99be-44a51636f317".into(),
        device_name: "nvme1n1".into(),
        device_major: 259,
        device_minor: 1,
        device_serial: "AWS494160D6036A4C9B8".into(),
        architecture: "x86_64".into(),
        cpu_model: "Intel(R) Xeon(R) 6975P-C".into(),
        ami_id: "ami-041b2ca81da50c6af".into(),
        region: "us-east-1".into(),
        os_release: "Amazon Linux 2023.12.20260909".into(),
        kernel_release: "6.1.182-227.379.amzn2023.x86_64".into(),
        device_capacity_bytes: 950_000_000_000,
        logical_block_bytes: 512,
        physical_block_bytes: 512,
        mount_options: vec!["relatime".into(), "rw".into(), "seclabel".into()],
        ext4_features: [
            "64bit",
            "dir_index",
            "dir_nlink",
            "ext_attr",
            "extent",
            "extra_isize",
            "filetype",
            "flex_bg",
            "has_journal",
            "huge_file",
            "large_file",
            "metadata_csum",
            "needs_recovery",
            "resize_inode",
            "sparse_super",
        ]
        .into_iter()
        .map(str::to_string)
        .collect(),
        rustc_version: "rustc 1.98.0 (88d9e12ae 2026-08-18)".into(),
        cargo_version: "cargo 1.98.0 (797e8a9bc 2026-08-05)".into(),
        nextest_version: "cargo-nextest 0.9.143 (60fa45f63 2026-08-04)".into(),
        rustfmt_version: "rustfmt 1.9.0-stable (88d9e12ae1 2026-08-18)".into(),
        clippy_version: "clippy 0.1.98 (88d9e12ae1 2026-08-18)".into(),
    })
    .unwrap()
}

fn resources() -> ResourceEnvelope {
    ResourceEnvelope {
        verifier_schema_version: 1,
        memory_max_bytes: 12_884_901_888,
        memory_swap_max_bytes: 0,
        cpu_quota_cores: 16,
        cpu_quota_micros_per_second: 16_000_000,
        cpu_accounting: true,
        memory_accounting: true,
        engine_ceiling_bytes: 11 * 1024 * 1024 * 1024,
        redb_cache_bytes: 4 * 1024 * 1024 * 1024,
    }
}

fn write_reference(output: &std::path::Path, kind: &str, value: serde_json::Value) -> String {
    let bytes = serde_json::to_vec(&value).unwrap();
    let sha = content_sha256(&bytes);
    std::fs::write(output.join(format!("{kind}-{sha}.json")), bytes).unwrap();
    sha
}

fn future_candidate(
    output: &std::path::Path,
    redb: &ComparisonCandidate,
    label: &str,
    day_offset: u64,
) -> ComparisonCandidate {
    let expected_graph_sha256 = full_matrix_oracle(&Manifest::frozen())
        .unwrap()
        .cells
        .into_iter()
        .find(|cell| cell.coordinate == redb.coordinate)
        .unwrap()
        .expected_graph_state
        .graph_sha256;
    let raw_kind = "phase0_slice2_rocksdb_raw_attempt";
    let admission_kind = "phase0_slice2_rocksdb_admission";
    let summary_kind = "phase0_slice2_rocksdb_cell_summary";
    let sequences = [2, 3, 6];
    let repetitions = sequences
        .into_iter()
        .enumerate()
        .map(|(index, actual_sequence)| {
            let repetition = index as u32 + 1;
            let day = redb.repetitions[index].qualified_utc_day_since_epoch + day_offset;
            let raw_sha256 = write_reference(
                output,
                raw_kind,
                serde_json::json!({
                    "schema_version": 1, "kind": raw_kind, "storage_engine": "rocksdb",
                    "provenance": {
                        "order": {"repetition": repetition, "actual_sequence": actual_sequence},
                        "manifest_sha256": redb.manifest_sha256, "oracle_sha256": redb.oracle_sha256,
                        "schema_identity": redb.schema_identity, "host_manifest_id": redb.host_manifest_id,
                        "host_composite_sha256": redb.host_composite_sha256,
                        "filesystem_uuid": redb.filesystem_uuid, "resources": redb.resources,
                        "cold_cache_method": redb.cold_cache_method, "runner_revision": "9".repeat(40),
                        "arm": AttributionArm::engine_only()
                    },
                    "outcome": {"status": "verified", "run": {
                        "coordinate": redb.coordinate,
                        "observed_denominators": redb.denominators,
                        "durability": redb.durability,
                        "measurements": {"started_utc": {"unix_seconds": day * 86_400}},
                        "expected_graph_sha256": expected_graph_sha256,
                        "observed_graph_sha256": expected_graph_sha256
                    }}, "fixture_label": label
                }),
            );
            let admission_sha256 = write_reference(
                output,
                admission_kind,
                serde_json::json!({
                    "schema_version": 1, "kind": admission_kind, "storage_engine": "rocksdb",
                    "raw_sha256": raw_sha256, "status": "accepted", "reason_codes": [],
                    "rerun_required": false, "fixture_label": label
                }),
            );
            CandidateRepetition {
                repetition,
                qualified_utc_day_since_epoch: day,
                actual_sequence,
                raw_sha256,
                admission_sha256,
            }
        })
        .collect::<Vec<_>>();
    let summary_sha256 = write_reference(
        output,
        summary_kind,
        serde_json::json!({
            "schema_version": 1, "kind": summary_kind, "storage_engine": "rocksdb",
            "coordinate": redb.coordinate, "denominators": redb.denominators,
            "durability": redb.durability,
            "manifest_sha256": redb.manifest_sha256, "oracle_sha256": redb.oracle_sha256,
            "schema_identity": redb.schema_identity, "host_manifest_id": redb.host_manifest_id,
            "host_composite_sha256": redb.host_composite_sha256,
            "filesystem_uuid": redb.filesystem_uuid, "resources": redb.resources,
            "cold_cache_method": redb.cold_cache_method, "runner_revision": "9".repeat(40),
            "arm": AttributionArm::engine_only(),
            "samples": repetitions.iter().map(|value| serde_json::json!({
                "repetition": value.repetition, "actual_sequence": value.actual_sequence,
                "raw_sha256": value.raw_sha256, "admission_sha256": value.admission_sha256
            })).collect::<Vec<_>>(), "fixture_label": label
        }),
    );
    ComparisonCandidate {
        schema_version: 1,
        kind: "phase0_slice2_comparison_candidate".into(),
        storage_engine: CandidateEngine::Rocksdb,
        summary_kind: summary_kind.into(),
        summary_sha256,
        manifest_sha256: redb.manifest_sha256.clone(),
        oracle_sha256: redb.oracle_sha256.clone(),
        schema_identity: redb.schema_identity.clone(),
        coordinate: redb.coordinate.clone(),
        denominators: redb.denominators.clone(),
        durability: redb.durability.clone(),
        host_manifest_id: redb.host_manifest_id.clone(),
        host_composite_sha256: redb.host_composite_sha256.clone(),
        filesystem_uuid: redb.filesystem_uuid.clone(),
        resources: redb.resources.clone(),
        cold_cache_method: redb.cold_cache_method.clone(),
        runner_revision: "9".repeat(40),
        arm: AttributionArm::engine_only(),
        repetitions,
    }
}

fn raw_fixture(repetition: u32, rate: f64) -> RawAttempt {
    static BASE: std::sync::OnceLock<RawAttempt> = std::sync::OnceLock::new();
    let mut raw = BASE.get_or_init(build_fixture).clone();
    raw.provenance.attempt_id = format!("attempt-{repetition}");
    raw.provenance.order.repetition = repetition;
    raw.provenance.order.planned_position = repetition;
    raw.provenance.order.actual_sequence = repetition;
    raw.provenance.request.database_path = PathBuf::from(format!("/bench/db-{repetition}.redb"));
    if let AttemptOutcome::Verified { run } = &mut raw.outcome {
        run.measurements.sustained_edge_rate.elapsed_ns =
            (run.coordinate.total_edges as f64 * 1_000_000_000f64 / rate) as u128;
        run.measurements.sustained_edge_rate.edges_per_second = rate;
    }
    raw
}

fn build_fixture() -> RawAttempt {
    let repetition = 1;
    let rate = 1.0;
    let manifest = Manifest::frozen();
    let coordinate = matrix_cells(&manifest)
        .unwrap()
        .into_iter()
        .find(|cell| {
            cell.payload == PayloadKind::GraxbenchOneProperty
                && !cell.sync
                && cell.growth_edges == 0
                && cell.regime == Regime::Ingest
                && cell.grouping_setting == 10_000
        })
        .unwrap();
    let expected = full_matrix_oracle(&manifest)
        .unwrap()
        .cells
        .into_iter()
        .find(|cell| cell.coordinate == coordinate)
        .unwrap();
    let denominators = RunDenominators {
        input_edge_count: expected.denominators.input_edge_count,
        committed_edge_count: expected.denominators.committed_edge_count,
        self_loop_count: expected.denominators.self_loop_count,
        endpoint_read_count: expected.denominators.endpoint_read_count,
        key_mutation_count: expected.denominators.key_mutation_count,
        mutations_by_kind: expected.denominators.mutations_by_kind,
        mutations_by_table: expected.denominators.mutations_by_table,
        mutations_by_kind_and_table: expected.denominators.mutations_by_kind_and_table,
        canonical_encoded_mutation_bytes: expected.denominators.canonical_encoded_mutation_bytes,
        payload_bytes: expected.denominators.payload_bytes,
        batch_local_distinct_degree_keys_d: expected
            .denominators
            .batch_local_distinct_degree_keys_d,
        batch_local_distinct_reltypes_r: expected.denominators.batch_local_distinct_reltypes_r,
        grouping_setting: expected.denominators.grouping_setting,
        expected_physical_commit_count: Some(expected.denominators.expected_physical_commit_count),
        observed_physical_commit_count: expected.denominators.expected_physical_commit_count,
    };
    let cell = CellSpec {
        payload: coordinate.payload,
        sync: coordinate.sync,
        regime: coordinate.regime,
        grouping_setting: coordinate.grouping_setting,
        input_edge_start: 0,
        input_edge_count: coordinate.total_edges,
        initial_commit_sequence: 0,
        expected_physical_commit_count: Some(500),
    };
    let mut grouping = PhysicalGroupingBuilder::for_cell(&cell).unwrap();
    for _ in 0..500 {
        grouping.observe_group(10_000).unwrap();
    }
    let physical = grouping.finish(500).unwrap();
    let before = CounterSnapshot {
        process_write_bytes: 1_000,
        device_sectors_written: 10,
        device_write_bytes: 5_120,
        database_file_bytes: 1_000,
    };
    let after = CounterSnapshot {
        process_write_bytes: 2_000,
        device_sectors_written: 20,
        device_write_bytes: 10_240,
        database_file_bytes: 2_000,
    };
    let run = VerifiedRun {
        storage_engine: "redb".into(),
        redb_version: "4.2.0".into(),
        coordinate: coordinate.clone(),
        executed_edge_count: coordinate.total_edges,
        endpoint_reads: denominators.endpoint_read_count,
        durability: "none_non_durability_equivalent".into(),
        manifest_sha256: manifest_digest(&manifest).unwrap(),
        full_oracle_sha256: FROZEN_FULL_MATRIX_ORACLE_SHA256.into(),
        expected_graph_sha256: expected.expected_graph_state.graph_sha256.clone(),
        observed_graph_sha256: expected.expected_graph_state.graph_sha256,
        physical_commits: physical,
        expected_denominators: denominators.clone(),
        observed_denominators: denominators,
        measurements: WholeRunMeasurements {
            scope: MeasurementScope {
                schema_version: 1,
                storage_engine: "redb".into(),
                redb_version: "4.2.0".into(),
                result_purpose: "unadmitted_whole_edge_run".into(),
            },
            started_utc: UtcBoundary {
                unix_seconds: 1_789_257_600,
                subsecond_nanos: 0,
            },
            finished_utc: UtcBoundary {
                unix_seconds: 1_789_257_602,
                subsecond_nanos: 0,
            },
            sustained_edge_rate: SustainedEdgeRate {
                committed_edges: coordinate.total_edges,
                elapsed_ns: (coordinate.total_edges as f64 * 1_000_000_000f64 / rate) as u128,
                edges_per_second: rate,
            },
            commit_latency: CommitLatencyDistribution {
                config: LatencyHistogramConfig {
                    unit: "nanoseconds".into(),
                    highest_trackable_ns: 3_600_000_000_000,
                    sub_buckets_per_power_of_two: 16,
                    quantile_method: "upper_bound_of_bucket".into(),
                },
                sample_count: 500,
                exact_min_ns: 100,
                exact_max_ns: 100,
                exact_sum_ns: 50_000,
                buckets: vec![LatencyBucket {
                    upper_bound_ns: 103,
                    count: 500,
                }],
                p50_upper_bound_ns: 103,
                p95_upper_bound_ns: 103,
                p99_upper_bound_ns: 103,
            },
            counter_source: CounterSource {
                process_path: "/proc/self/io".into(),
                diskstats_path: "/proc/diskstats".into(),
                device_name: "nvme1n1".into(),
                major: 259,
                minor: 1,
                sector_bytes: 512,
                scope: "whole_device_may_include_unrelated_writes".into(),
            },
            counters: CounterDelta {
                before,
                after,
                process_write_bytes: 1_000,
                device_write_bytes: 5_120,
                database_storage_delta_bytes: 1_000,
            },
            process_write_amplification: AmplificationRatio {
                numerator_bytes: 1_000,
                denominator_database_storage_delta_bytes: 1_000,
                ratio: Some(1.0),
                unavailable_reason: None,
            },
            device_write_amplification: AmplificationRatio {
                numerator_bytes: 5_120,
                denominator_database_storage_delta_bytes: 1_000,
                ratio: Some(5.12),
                unavailable_reason: None,
            },
        },
    };
    RawAttempt::new(
        RunProvenance {
            storage_engine: "redb".into(),
            captured_before_execution_utc_unix_seconds: 1_789_257_600,
            operator: "test".into(),
            attempt_id: format!("attempt-{repetition}"),
            campaign_preflight_sha256: None,
            child_argv: Vec::new(),
            host: host(),
            resources: resources(),
            cold_cache: seal_cold_cache(ColdCacheEvidence {
                method: "linux_drop_caches_v1".into(),
                started_utc_unix_seconds: 1_789_257_600,
                finished_utc_unix_seconds: 1_789_257_600,
                outcome: ColdCacheOutcome::Passed,
                transcript: "sync; drop_caches=3; sync".into(),
                transcript_sha256: String::new(),
            }),
            runner: seal_runner(rocksdb_spike_redb_baseline::provenance::RunnerIdentity {
                producing_revision: "c".repeat(40),
                tracked_dirty: false,
                repository_path: "/bench/grax".into(),
                package: "rocksdb-spike-redb-baseline".into(),
                binary_sha256: "d".repeat(64),
                source_sha256: "e".repeat(64),
                redb_version: "4.2.0".into(),
                redb_features: vec![],
                capture_sha256: String::new(),
            })
            .unwrap(),
            request: BoundedRunRequest {
                database_path: PathBuf::from(format!("/bench/db-{repetition}.redb")),
                payload: coordinate.payload,
                sync: coordinate.sync,
                growth_edges: coordinate.growth_edges,
                regime: coordinate.regime,
                grouping_setting: coordinate.grouping_setting,
                edge_count: coordinate.total_edges,
                cache_bytes: 4 * 1024 * 1024 * 1024,
                device_name: "nvme1n1".into(),
                delete_after_verify: false,
            },
            order: ExecutionOrder {
                schedule_version: 1,
                repetition,
                planned_block: 1,
                planned_position: repetition,
                actual_sequence: repetition,
            },
            manifest_sha256: manifest_digest(&manifest).unwrap(),
            oracle_sha256: FROZEN_FULL_MATRIX_ORACLE_SHA256.into(),
            seed: "0xC0FF_EE00_1234_5678".into(),
            schema_identity: "grax-production-schema-24-tables-v2".into(),
            layout_identity: "rd-013-existing-layout-record-codec-degree-stat-index".into(),
            writer_identity: "single-redb-writer".into(),
            coalescer_identity: "adr-087-bounded-shared-transaction-only".into(),
            baseline_label: "engine-only".into(),
        },
        AttemptOutcome::Verified { run },
    )
    .unwrap()
}

#[test]
fn content_addressed_artifacts_are_canonical_no_replace_and_no_follow() {
    let output = dir("canonical");
    let raw = raw_fixture(1, 1.0);
    let identity = publish_new(&output, &raw).unwrap();
    let bytes = std::fs::read(&identity.path).unwrap();
    let (roundtrip, read_identity) = read_verified_artifact::<RawAttempt>(&identity.path).unwrap();
    assert_eq!(roundtrip, raw);
    assert_eq!(read_identity.sha256, identity.sha256);
    assert!(publish_new(&output, &raw)
        .unwrap_err()
        .contains("no-replace"));
    assert_eq!(std::fs::read(&identity.path).unwrap(), bytes);
    let link = output.join("link.json");
    std::os::unix::fs::symlink(&identity.path, &link).unwrap();
    assert!(read_verified_artifact::<RawAttempt>(&link).is_err());
    std::fs::remove_dir_all(output).unwrap();
}

#[test]
fn admission_rejects_drift_without_mutating_raw() {
    let output = dir("admission");
    let good = publish_new(&output, &raw_fixture(1, 1.0)).unwrap();
    let before = std::fs::read(&good.path).unwrap();
    let (decision, _) = admit_raw(&good.path).unwrap();
    assert_eq!(decision.status, AdmissionStatus::Accepted);
    assert_eq!(std::fs::read(&good.path).unwrap(), before);

    let mut drift = raw_fixture(1, 1.0);
    drift.provenance.host.filesystem_uuid = "wrong".into();
    let drift_id = publish_new(&output, &drift).unwrap();
    let drift_before = std::fs::read(&drift_id.path).unwrap();
    let (decision, _) = admit_raw(&drift_id.path).unwrap();
    assert_eq!(decision.status, AdmissionStatus::Rejected);
    assert!(decision.rerun_required);
    assert_eq!(std::fs::read(&drift_id.path).unwrap(), drift_before);

    let mut prefix = raw_fixture(2, 1.0);
    if let AttemptOutcome::Verified { run } = &mut prefix.outcome {
        run.executed_edge_count -= 1;
    }
    let prefix_id = publish_new(&output, &prefix).unwrap();
    assert_eq!(
        admit_raw(&prefix_id.path).unwrap().0.status,
        AdmissionStatus::Rejected
    );

    let mut variants = Vec::new();
    let mut dirty = raw_fixture(3, 1.0);
    dirty.provenance.runner.tracked_dirty = true;
    variants.push(dirty);
    let mut resource = raw_fixture(4, 1.0);
    resource.provenance.resources.memory_max_bytes -= 1;
    variants.push(resource);
    let mut cold = raw_fixture(5, 1.0);
    cold.provenance.cold_cache.outcome = ColdCacheOutcome::Failed;
    variants.push(cold);
    let mut denominator = raw_fixture(6, 1.0);
    if let AttemptOutcome::Verified { run } = &mut denominator.outcome {
        run.observed_denominators.endpoint_read_count -= 1;
    }
    variants.push(denominator);
    let mut graph = raw_fixture(7, 1.0);
    if let AttemptOutcome::Verified { run } = &mut graph.outcome {
        run.observed_graph_sha256 = "f".repeat(64);
    }
    variants.push(graph);
    let mut durability = raw_fixture(8, 1.0);
    if let AttemptOutcome::Verified { run } = &mut durability.outcome {
        run.durability = "immediate".into();
    }
    variants.push(durability);
    let mut latency = raw_fixture(9, 1.0);
    if let AttemptOutcome::Verified { run } = &mut latency.outcome {
        run.measurements.commit_latency.sample_count -= 1;
    }
    variants.push(latency);
    let mut counter = raw_fixture(10, 1.0);
    if let AttemptOutcome::Verified { run } = &mut counter.outcome {
        run.measurements.counters.process_write_bytes -= 1;
    }
    variants.push(counter);
    let mut grouping_digest = raw_fixture(13, 1.0);
    if let AttemptOutcome::Verified { run } = &mut grouping_digest.outcome {
        run.physical_commits.grouping_sha256 = "0".repeat(64);
    }
    variants.push(grouping_digest);
    let mut grouping_tail = raw_fixture(14, 1.0);
    if let AttemptOutcome::Verified { run } = &mut grouping_tail.outcome {
        run.physical_commits.partial_tail_edges = 1;
    }
    variants.push(grouping_tail);
    let mut latency_sum = raw_fixture(15, 1.0);
    if let AttemptOutcome::Verified { run } = &mut latency_sum.outcome {
        run.measurements.commit_latency.exact_sum_ns = 49_999;
    }
    variants.push(latency_sum);
    let mut latency_quantile = raw_fixture(16, 1.0);
    if let AttemptOutcome::Verified { run } = &mut latency_quantile.outcome {
        run.measurements.commit_latency.p95_upper_bound_ns = 99;
    }
    variants.push(latency_quantile);
    let mut latency_method = raw_fixture(17, 1.0);
    if let AttemptOutcome::Verified { run } = &mut latency_method.outcome {
        run.measurements.commit_latency.config.quantile_method = "nearest".into();
    }
    variants.push(latency_method);
    let mut runner = raw_fixture(18, 1.0);
    runner.provenance.runner.source_sha256 = "1".repeat(64);
    variants.push(runner);
    let mut temporal = raw_fixture(19, 1.0);
    temporal
        .provenance
        .captured_before_execution_utc_unix_seconds = 1;
    variants.push(temporal);
    let mut alias = raw_fixture(20, 1.0);
    alias.provenance.request.database_path = PathBuf::from("/bench/../tmp/alias.redb");
    variants.push(alias);
    let mut deletion = raw_fixture(21, 1.0);
    deletion.provenance.request.delete_after_verify = true;
    variants.push(deletion);
    let mut scope_version = raw_fixture(22, 1.0);
    if let AttemptOutcome::Verified { run } = &mut scope_version.outcome {
        run.measurements.scope.schema_version = 2;
    }
    variants.push(scope_version);
    let mut scope_redb = raw_fixture(23, 1.0);
    if let AttemptOutcome::Verified { run } = &mut scope_redb.outcome {
        run.measurements.scope.redb_version = "4.1.0".into();
    }
    variants.push(scope_redb);
    let mut sector_parity = raw_fixture(24, 1.0);
    if let AttemptOutcome::Verified { run } = &mut sector_parity.outcome {
        run.measurements.counters.before.device_sectors_written += 1;
    }
    variants.push(sector_parity);
    let mut impossible_minimum = raw_fixture(25, 1.0);
    if let AttemptOutcome::Verified { run } = &mut impossible_minimum.outcome {
        run.measurements.commit_latency.exact_min_ns = 0;
    }
    variants.push(impossible_minimum);
    let mut noncanonical_bucket = raw_fixture(26, 1.0);
    if let AttemptOutcome::Verified { run } = &mut noncanonical_bucket.outcome {
        run.measurements.commit_latency.buckets[0].upper_bound_ns = 100;
        run.measurements.commit_latency.p50_upper_bound_ns = 100;
        run.measurements.commit_latency.p95_upper_bound_ns = 100;
        run.measurements.commit_latency.p99_upper_bound_ns = 100;
    }
    variants.push(noncanonical_bucket);
    let alias_parent = output.join("database-alias");
    std::os::unix::fs::symlink(&output, &alias_parent).unwrap();
    let mut filesystem_alias = raw_fixture(27, 1.0);
    filesystem_alias.provenance.request.database_path = alias_parent.join("db.redb");
    variants.push(filesystem_alias);
    let mut zero_block = raw_fixture(28, 1.0);
    zero_block.provenance.order.planned_block = 0;
    variants.push(zero_block);
    let mut invalid_subsecond = raw_fixture(29, 1.0);
    if let AttemptOutcome::Verified { run } = &mut invalid_subsecond.outcome {
        run.measurements.finished_utc.subsecond_nanos = 1_000_000_000;
    }
    variants.push(invalid_subsecond);
    for variant in variants {
        let path = publish_new(&output, &variant).unwrap().path;
        assert_eq!(
            admit_raw(&path).unwrap().0.status,
            AdmissionStatus::Rejected
        );
    }

    let rejected = RawAttempt::new(
        raw_fixture(11, 1.0).provenance,
        AttemptOutcome::Rejected {
            stage: rocksdb_spike_redb_baseline::FailureStage::Execution,
            diagnostic: "failed".into(),
            rerun_required: true,
        },
    )
    .unwrap();
    let rejected_path = publish_new(&output, &rejected).unwrap().path;
    assert_eq!(
        admit_raw(&rejected_path).unwrap().0.status,
        AdmissionStatus::Rejected
    );
    let inconclusive = RawAttempt::new(
        raw_fixture(12, 1.0).provenance,
        AttemptOutcome::Inconclusive {
            stage: rocksdb_spike_redb_baseline::FailureStage::CounterFinish,
            diagnostic: "counter unavailable".into(),
            rerun_required: true,
        },
    )
    .unwrap();
    let inconclusive_path = publish_new(&output, &inconclusive).unwrap().path;
    assert_eq!(
        admit_raw(&inconclusive_path).unwrap().0.status,
        AdmissionStatus::Inconclusive
    );
    std::fs::remove_dir_all(output).unwrap();
}

#[test]
fn bounded_reader_rejects_changed_noncanonical_unknown_and_oversized_inputs() {
    let output = dir("reader-attacks");
    let raw = raw_fixture(1, 1.0);
    let identity = publish_new(&output, &raw).unwrap();

    let mut changed = std::fs::read(&identity.path).unwrap();
    changed.push(b'\n');
    let changed_path = output.join(identity.path.file_name().unwrap());
    std::fs::remove_file(&changed_path).unwrap();
    std::fs::write(&changed_path, changed).unwrap();
    assert!(read_verified_artifact::<RawAttempt>(&changed_path).is_err());

    let oversized = output.join("oversized.json");
    let file = std::fs::File::create(&oversized).unwrap();
    file.set_len(16 * 1024 * 1024 + 1).unwrap();
    assert!(read_verified_artifact::<RawAttempt>(&oversized).is_err());

    let mut wrong_identity = raw_fixture(2, 1.0);
    wrong_identity.kind = "unknown".into();
    assert!(validate_raw_document(&wrong_identity).is_err());
    let bad_decision = AdmissionDecision {
        schema_version: 1,
        kind: "phase0_slice2_redb_admission".into(),
        storage_engine: "redb".into(),
        raw_sha256: "a".repeat(64),
        status: AdmissionStatus::Accepted,
        reason_codes: vec!["must-be-empty".into()],
        rerun_required: false,
    };
    assert!(validate_admission_document(&bad_decision).is_err());
    let output_alias = PathBuf::from(format!("{}-alias", output.display()));
    std::os::unix::fs::symlink(&output, &output_alias).unwrap();
    assert!(publish_new(&output_alias, &raw_fixture(3, 1.0)).is_err());
    std::fs::remove_file(output_alias).unwrap();
    std::fs::remove_dir_all(output).unwrap();
}

#[test]
fn cli_admit_publishes_exactly_one_accepted_decision() {
    let output = dir("cli-admit");
    let raw = publish_new(&output, &raw_fixture(1, 1.0)).unwrap();
    let result = Command::new(env!("CARGO_BIN_EXE_redb-baseline"))
        .args([
            "admit",
            "--raw",
            raw.path.to_str().unwrap(),
            "--artifact-dir",
            output.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    let decisions = std::fs::read_dir(&output)
        .unwrap()
        .filter_map(Result::ok)
        .filter(|entry| {
            entry
                .file_name()
                .to_string_lossy()
                .starts_with("phase0_slice2_redb_admission-")
        })
        .count();
    assert_eq!(decisions, 1);
    std::fs::remove_dir_all(output).unwrap();
}

#[test]
fn redb_candidate_constructor_consumes_exact_immutable_c3_references() {
    let output = dir("candidate-constructor");
    let mut pairs = Vec::new();
    for ((repetition, rate), actual_sequence) in
        [(1, 1.0), (2, 2.0), (3, 4.0)].into_iter().zip([1, 4, 5])
    {
        let mut value = raw_fixture(repetition, rate);
        value.provenance.order.actual_sequence = actual_sequence;
        let raw = publish_new(&output, &value).unwrap();
        let admission = publish_admission(&output, &raw.path).unwrap();
        pairs.push((raw.path, admission.path));
    }
    let summary = build_cell_summary(&pairs).unwrap();
    let summary = publish_new(&output, &summary).unwrap();
    let candidate = build_redb_candidate(&summary.path, &pairs).unwrap();
    assert_eq!(candidate.repetitions.len(), 3);
    assert_eq!(candidate.summary_sha256, summary.sha256);
    validate_candidate_with_sources(&candidate, &output).unwrap();
    let future = future_candidate(&output, &candidate, "direct", 0);
    validate_candidate_with_sources(&future, &output).unwrap();
    let eligibility = assess_comparison(&candidate, &output, &future, &output);
    assert_eq!(eligibility.status, EligibilityStatus::DirectlyComparable);
    let separate_output = dir("candidate-separate-output");
    assert!(publish_redb_candidate(&separate_output, &summary.path, &pairs).is_err());
    std::fs::remove_dir_all(separate_output).unwrap();

    let mut reversed = pairs.clone();
    reversed.reverse();
    assert!(build_redb_candidate(&summary.path, &reversed).is_err());
    let mut stale = pairs.clone();
    stale[0].1 = pairs[1].1.clone();
    assert!(build_redb_candidate(&summary.path, &stale).is_err());

    let mut args = vec![
        "candidate".to_string(),
        "--artifact-dir".to_string(),
        output.display().to_string(),
        "--summary".to_string(),
        summary.path.display().to_string(),
    ];
    for (raw, admission) in &pairs {
        args.push("--pair".into());
        args.push(format!("{}::{}", raw.display(), admission.display()));
    }
    let result = Command::new(env!("CARGO_BIN_EXE_redb-baseline"))
        .args(args)
        .output()
        .unwrap();
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    let candidate_path = std::fs::read_dir(&output)
        .unwrap()
        .filter_map(Result::ok)
        .map(|entry| entry.path())
        .find(|path| {
            path.file_name()
                .unwrap()
                .to_string_lossy()
                .starts_with("phase0_slice2_comparison_candidate-")
        })
        .unwrap();
    let before = std::fs::read(&candidate_path).unwrap();
    let rerun = Command::new(env!("CARGO_BIN_EXE_redb-baseline"))
        .args([
            "rerun-selection",
            "--candidate",
            candidate_path.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(rerun.status.success());
    assert_eq!(std::fs::read(&candidate_path).unwrap(), before);

    let future_artifact = publish_new(&output, &future).unwrap();
    let direct = Command::new(env!("CARGO_BIN_EXE_redb-baseline"))
        .args([
            "comparison-eligibility",
            "--left",
            candidate_path.to_str().unwrap(),
            "--right",
            future_artifact.path.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(direct.status.success());
    assert!(String::from_utf8_lossy(&direct.stdout).contains("directly_comparable"));
    let unpaired = future_candidate(&output, &candidate, "unpaired", 1);
    let unpaired = publish_new(&output, &unpaired).unwrap();
    let no_weight = Command::new(env!("CARGO_BIN_EXE_redb-baseline"))
        .args([
            "comparison-eligibility",
            "--left",
            candidate_path.to_str().unwrap(),
            "--right",
            unpaired.path.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(no_weight.status.success());
    assert!(
        String::from_utf8_lossy(&no_weight.stdout).contains("valid_baseline_without_direct_weight")
    );
    std::fs::remove_dir_all(output).unwrap();
}

#[test]
fn summary_recomputes_order_median_and_unrounded_spread() {
    let output = dir("summary");
    let mut pairs = Vec::new();
    for (repetition, rate) in [(1, 1.0), (2, 2.0), (3, 4.0)] {
        let raw = publish_new(&output, &raw_fixture(repetition, rate)).unwrap();
        let admission = publish_admission(&output, &raw.path).unwrap();
        pairs.push((raw.path, admission.path));
    }
    pairs.reverse();
    let summary = build_cell_summary(&pairs).unwrap();
    assert_eq!(
        summary
            .samples
            .iter()
            .map(|s| s.repetition)
            .collect::<Vec<_>>(),
        [1, 2, 3]
    );
    let rate = summary
        .metrics
        .iter()
        .find(|m| m.metric == "sustained_edges_per_second")
        .unwrap();
    assert_eq!(rate.median, MetricValue::FiniteF64 { value: 2.0 });
    assert_eq!(rate.minimum, MetricValue::FiniteF64 { value: 1.0 });
    assert_eq!(rate.maximum, MetricValue::FiniteF64 { value: 4.0 });
    assert_eq!(rate.spread, MetricValue::FiniteF64 { value: 3.0 });
    let summary_id = publish_new(&output, &summary).unwrap();
    verify_summary(&summary_id.path, &pairs).unwrap();
    let mut missing = pairs.clone();
    missing.pop();
    assert!(build_cell_summary(&missing).is_err());
    std::fs::remove_dir_all(output).unwrap();
}

#[test]
fn summary_preserves_even_medians_and_rejects_mixed_arm_identity() {
    let output = dir("summary-even");
    let mut pairs = Vec::new();
    for (repetition, rate) in [(1, 1.0), (2, 2.0), (3, 4.0), (4, 8.0)] {
        let raw = publish_new(&output, &raw_fixture(repetition, rate)).unwrap();
        let admission = publish_admission(&output, &raw.path).unwrap();
        pairs.push((raw.path, admission.path));
    }
    let summary = build_cell_summary(&pairs).unwrap();
    let commit = summary
        .metrics
        .iter()
        .find(|metric| metric.metric == "commit_p50_ns")
        .unwrap();
    assert_eq!(
        commit.median,
        MetricValue::ExactRational {
            numerator_decimal: "206".into(),
            denominator: 2,
        }
    );
    assert_eq!(summary.denominators.input_edge_count, 5_000_000);
    assert_eq!(summary.samples[0].process_write_amplification, 1.0);
    assert_eq!(summary.samples[0].device_write_amplification, 5.12);
    let mut forged = summary.clone();
    forged.metrics[0].spread = MetricValue::FiniteF64 { value: 0.0 };
    assert!(validate_summary_document(&forged).is_err());
    let forged_artifact = publish_new(&output, &forged).unwrap();
    let verify = Command::new(env!("CARGO_BIN_EXE_redb-baseline"))
        .args([
            "verify-artifact",
            "--artifact",
            forged_artifact.path.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(!verify.status.success());
    let mut forged_identity = summary.clone();
    forged_identity.manifest_sha256 = "0".repeat(64);
    assert!(validate_summary_document(&forged_identity).is_err());
    let mut forged_repetition = summary.clone();
    forged_repetition.samples[1].repetition = 1;
    assert!(validate_summary_document(&forged_repetition).is_err());
    let mut forged_denominator = summary.clone();
    forged_denominator.denominators.endpoint_read_count -= 1;
    assert!(validate_summary_document(&forged_denominator).is_err());
    let mut forged_revision = summary.clone();
    forged_revision.runner.producing_revision = "junk".into();
    forged_revision.runner = seal_runner(forged_revision.runner).unwrap();
    assert!(validate_summary_document(&forged_revision).is_err());

    let mixed_raw_value = {
        let mut value = raw_fixture(4, 8.0);
        value.provenance.runner.binary_sha256 = "f".repeat(64);
        value.provenance.runner = seal_runner(value.provenance.runner).unwrap();
        value
    };
    let mixed_raw = publish_new(&output, &mixed_raw_value).unwrap();
    let mixed_admission = publish_admission(&output, &mixed_raw.path).unwrap();
    let mut mixed = pairs[..3].to_vec();
    mixed.push((mixed_raw.path, mixed_admission.path));
    assert!(build_cell_summary(&mixed).is_err());
    std::fs::remove_dir_all(output).unwrap();
}

#[test]
fn failed_control_is_persisted_and_rerun_uses_a_new_identity_without_executing() {
    let output = dir("failed-control");
    let database_path = output.join("must-not-execute.redb");
    let request = BoundedRunRequest {
        database_path: database_path.clone(),
        payload: PayloadKind::GraxbenchOneProperty,
        sync: true,
        growth_edges: 0,
        regime: Regime::Server,
        grouping_setting: 1,
        edge_count: 1,
        cache_bytes: 4 * 1024 * 1024 * 1024,
        device_name: "nvme1n1".into(),
        delete_after_verify: false,
    };
    let inputs = |attempt: &str| ProvenanceInputs {
        operator: "test".into(),
        attempt_id: attempt.into(),
        host: host(),
        resources: resources(),
        cold_cache: seal_cold_cache(ColdCacheEvidence {
            method: "linux_drop_caches_v1".into(),
            started_utc_unix_seconds: 1_789_257_600,
            finished_utc_unix_seconds: 1_789_257_601,
            outcome: ColdCacheOutcome::Failed,
            transcript: "drop_caches failed".into(),
            transcript_sha256: String::new(),
        }),
        order: ExecutionOrder {
            schedule_version: 1,
            repetition: 1,
            planned_block: 1,
            planned_position: 1,
            actual_sequence: 1,
        },
    };
    let first = record_attempt(
        PathBuf::from("/bench/grax").as_path(),
        &output,
        &request,
        inputs("failed-a"),
    )
    .unwrap();
    let second = record_attempt(
        PathBuf::from("/bench/grax").as_path(),
        &output,
        &request,
        inputs("failed-b"),
    )
    .unwrap();
    assert_ne!(first.sha256, second.sha256);
    assert!(!database_path.exists());
    let (raw, _) = read_verified_artifact::<RawAttempt>(&first.path).unwrap();
    assert!(matches!(
        raw.outcome,
        AttemptOutcome::Rejected {
            stage: rocksdb_spike_redb_baseline::FailureStage::ColdCache,
            rerun_required: true,
            ..
        }
    ));
    std::fs::remove_dir_all(output).unwrap();
}
