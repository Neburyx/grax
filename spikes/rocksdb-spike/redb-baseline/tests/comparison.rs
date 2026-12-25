use rocksdb_spike_redb_baseline::artifact::{content_sha256, publish_new};
use rocksdb_spike_redb_baseline::{
    assess_comparison, exact_rerun_selection, validate_candidate, AttributionArm, CandidateEngine,
    CandidateRepetition, ComparisonCandidate, EligibilityStatus, ResourceEnvelope,
};
use rocksdb_spike_workload::{
    full_matrix_oracle, manifest_digest, Manifest, RunDenominators,
    FROZEN_FULL_MATRIX_ORACLE_SHA256,
};
use std::path::PathBuf;
use std::process::Command;
use std::time::{SystemTime, UNIX_EPOCH};

fn dir() -> PathBuf {
    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let path = PathBuf::from(format!(
        "/bench/redb-comparison-test-{}-{nonce}",
        std::process::id()
    ));
    std::fs::create_dir(&path).unwrap();
    path
}

fn reference(directory: &std::path::Path, kind: &str, value: serde_json::Value) -> String {
    let bytes = serde_json::to_vec(&value).unwrap();
    let sha = content_sha256(&bytes);
    let path = directory.join(format!("{kind}-{sha}.json"));
    if !path.exists() {
        std::fs::write(path, bytes).unwrap();
    }
    sha
}

fn denominators(value: &rocksdb_spike_workload::FullExpectedDenominators) -> RunDenominators {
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

fn candidate(
    engine: CandidateEngine,
    left_side: bool,
    directory: &std::path::Path,
) -> ComparisonCandidate {
    let manifest = Manifest::frozen();
    let expected = full_matrix_oracle(&manifest).unwrap().cells.remove(0);
    let denominators = denominators(&expected.denominators);
    let left = [1, 4, 5];
    let right = [2, 3, 6];
    let (summary_kind, raw_kind, admission_kind, engine_label) = match &engine {
        CandidateEngine::Redb => (
            "phase0_slice2_redb_cell_summary",
            "phase0_slice2_redb_raw_attempt",
            "phase0_slice2_redb_admission",
            "redb",
        ),
        CandidateEngine::Rocksdb => (
            "phase0_slice2_rocksdb_cell_summary",
            "phase0_slice2_rocksdb_raw_attempt",
            "phase0_slice2_rocksdb_admission",
            "rocksdb",
        ),
    };
    let durability: String = if expected.coordinate.sync {
        "immediate"
    } else {
        "none_non_durability_equivalent"
    }
    .into();
    let repetitions = (0..3)
        .map(|index| {
            let repetition = index as u32 + 1;
            let actual_sequence = if left_side { left[index] } else { right[index] };
            let raw_sha256 = reference(
                directory,
                raw_kind,
                serde_json::json!({
                    "schema_version": 1,
                    "kind": raw_kind,
                    "storage_engine": engine_label,
                    "provenance": {
                        "order": {"repetition": repetition, "actual_sequence": actual_sequence},
                        "manifest_sha256": manifest_digest(&manifest).unwrap(),
                        "oracle_sha256": FROZEN_FULL_MATRIX_ORACLE_SHA256,
                        "schema_identity": "grax-production-schema-24-tables-v2",
                        "host_manifest_id": "grax-phase0-host-i-058588946d24536b7-20260912T163136Z",
                        "host_composite_sha256": "9b969f40c02fe0bf07f6b6d2388e5b870c041971a6ffbc9b8765bcb1b290e5e4",
                        "filesystem_uuid": "4145614c-9ada-4bd6-99be-44a51636f317",
                        "resources": ResourceEnvelope { verifier_schema_version:1, memory_max_bytes:12_884_901_888, memory_swap_max_bytes:0, cpu_quota_cores:16, cpu_quota_micros_per_second:16_000_000, cpu_accounting:true, memory_accounting:true, engine_ceiling_bytes:11*1024*1024*1024, redb_cache_bytes:4*1024*1024*1024 },
                        "cold_cache_method": "linux_drop_caches_v1", "runner_revision": "b".repeat(40),
                        "arm": AttributionArm::engine_only()
                    },
                    "outcome": {"status": "verified", "run": {
                        "coordinate": expected.coordinate,
                        "observed_denominators": denominators,
                        "durability": durability,
                        "measurements": {"started_utc": {"unix_seconds": 20_000u64 * 86_400}},
                        "expected_graph_sha256": expected.expected_graph_state.graph_sha256,
                        "observed_graph_sha256": expected.expected_graph_state.graph_sha256
                    }}
                }),
            );
            let admission_sha256 = reference(
                directory,
                admission_kind,
                serde_json::json!({
                    "schema_version": 1,
                    "kind": admission_kind,
                    "storage_engine": engine_label,
                    "raw_sha256": raw_sha256,
                    "status": "accepted", "reason_codes": [], "rerun_required": false
                }),
            );
            CandidateRepetition {
                repetition,
                qualified_utc_day_since_epoch: 20_000,
                actual_sequence,
                raw_sha256,
                admission_sha256,
            }
        })
        .collect::<Vec<_>>();
    let summary_sha256 = reference(
        directory,
        summary_kind,
        serde_json::json!({
            "schema_version": 1,
            "kind": summary_kind,
            "storage_engine": engine_label,
            "coordinate": expected.coordinate,
            "denominators": denominators,
            "durability": durability,
            "manifest_sha256": manifest_digest(&manifest).unwrap(),
            "oracle_sha256": FROZEN_FULL_MATRIX_ORACLE_SHA256,
            "schema_identity": "grax-production-schema-24-tables-v2",
            "host_manifest_id": "grax-phase0-host-i-058588946d24536b7-20260912T163136Z",
            "host_composite_sha256": "9b969f40c02fe0bf07f6b6d2388e5b870c041971a6ffbc9b8765bcb1b290e5e4",
            "filesystem_uuid": "4145614c-9ada-4bd6-99be-44a51636f317",
            "resources": ResourceEnvelope { verifier_schema_version:1, memory_max_bytes:12_884_901_888, memory_swap_max_bytes:0, cpu_quota_cores:16, cpu_quota_micros_per_second:16_000_000, cpu_accounting:true, memory_accounting:true, engine_ceiling_bytes:11*1024*1024*1024, redb_cache_bytes:4*1024*1024*1024 },
            "cold_cache_method": "linux_drop_caches_v1", "runner_revision": "b".repeat(40),
            "arm": AttributionArm::engine_only(),
            "samples": repetitions.iter().map(|repetition| serde_json::json!({
                "repetition": repetition.repetition,
                "actual_sequence": repetition.actual_sequence,
                "raw_sha256": repetition.raw_sha256,
                "admission_sha256": repetition.admission_sha256,
            })).collect::<Vec<_>>()
        }),
    );
    ComparisonCandidate {
        schema_version: 1,
        kind: "phase0_slice2_comparison_candidate".into(),
        summary_kind: summary_kind.into(),
        storage_engine: engine,
        summary_sha256,
        manifest_sha256: manifest_digest(&manifest).unwrap(),
        oracle_sha256: FROZEN_FULL_MATRIX_ORACLE_SHA256.into(),
        schema_identity: "grax-production-schema-24-tables-v2".into(),
        coordinate: expected.coordinate.clone(),
        denominators,
        durability,
        host_manifest_id: "grax-phase0-host-i-058588946d24536b7-20260912T163136Z".into(),
        host_composite_sha256: "9b969f40c02fe0bf07f6b6d2388e5b870c041971a6ffbc9b8765bcb1b290e5e4"
            .into(),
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
        runner_revision: "b".repeat(40),
        arm: AttributionArm::engine_only(),
        repetitions,
    }
}

fn rewrite_future_summary(directory: &std::path::Path, candidate: &mut ComparisonCandidate) {
    candidate.summary_sha256 = reference(
        directory,
        &candidate.summary_kind,
        serde_json::json!({
            "schema_version": 1, "kind": candidate.summary_kind, "storage_engine": "rocksdb",
            "coordinate": candidate.coordinate, "denominators": candidate.denominators,
            "durability": candidate.durability, "manifest_sha256": candidate.manifest_sha256,
            "oracle_sha256": candidate.oracle_sha256, "schema_identity": candidate.schema_identity,
            "host_manifest_id": candidate.host_manifest_id,
            "host_composite_sha256": candidate.host_composite_sha256,
            "filesystem_uuid": candidate.filesystem_uuid, "resources": candidate.resources,
            "cold_cache_method": candidate.cold_cache_method,
            "runner_revision": candidate.runner_revision, "arm": candidate.arm,
            "samples": candidate.repetitions.iter().map(|value| serde_json::json!({
                "repetition": value.repetition, "actual_sequence": value.actual_sequence,
                "raw_sha256": value.raw_sha256, "admission_sha256": value.admission_sha256
            })).collect::<Vec<_>>()
        }),
    );
}

#[test]
fn exact_engine_only_pair_is_direct_and_reproducible() {
    let output = dir();
    let redb = candidate(CandidateEngine::Redb, true, &output);
    let rocksdb = candidate(CandidateEngine::Rocksdb, false, &output);
    validate_candidate(&redb).unwrap();
    validate_candidate(&rocksdb).unwrap();
    rocksdb_spike_redb_baseline::validate_candidate_with_sources(&rocksdb, &output).unwrap();
    let rerun = exact_rerun_selection(&redb).unwrap();
    assert_eq!(rerun.coordinate, redb.coordinate);
    assert_eq!(rerun.edge_count, redb.coordinate.total_edges);
    assert_eq!(rerun.cache_bytes, 4 * 1024 * 1024 * 1024);
    std::fs::remove_dir_all(output).unwrap();
}

#[test]
fn pairing_absence_removes_weight_without_invalidating_baseline() {
    let output = dir();
    let redb = candidate(CandidateEngine::Redb, true, &output);
    let mut rocksdb = candidate(CandidateEngine::Rocksdb, false, &output);
    rocksdb.repetitions[0].qualified_utc_day_since_epoch += 1;
    rocksdb.repetitions[1].actual_sequence = 8;
    assert!(
        rocksdb_spike_redb_baseline::validate_candidate_with_sources(&rocksdb, &output).is_err()
    );
    validate_candidate(&redb).unwrap();
    std::fs::remove_dir_all(output).unwrap();
}

#[test]
fn logical_control_and_intervention_drift_are_incompatible() {
    let output = dir();
    let redb = candidate(CandidateEngine::Redb, true, &output);
    for (index, mut changed) in [
        candidate(CandidateEngine::Rocksdb, false, &output),
        candidate(CandidateEngine::Rocksdb, false, &output),
        candidate(CandidateEngine::Rocksdb, false, &output),
        candidate(CandidateEngine::Rocksdb, false, &output),
    ]
    .into_iter()
    .enumerate()
    {
        match index {
            0 => changed.denominators.endpoint_read_count -= 1,
            1 => changed.filesystem_uuid = "wrong".into(),
            2 => changed.arm.writer = "multi-writer".into(),
            _ => changed.arm.intervention = "merge-operator".into(),
        }
        assert!(validate_candidate(&changed).is_err());
    }
    assert_eq!(
        assess_comparison(&redb, &output, &redb, &output).status,
        EligibilityStatus::Incompatible
    );
    std::fs::remove_dir_all(output).unwrap();
}

#[test]
fn malformed_candidate_is_rejected() {
    let output = dir();
    let mut value = candidate(CandidateEngine::Redb, true, &output);
    value.repetitions[1].repetition = 1;
    assert!(validate_candidate(&value).is_err());
    value = candidate(CandidateEngine::Redb, true, &output);
    value.arm.tuple_codec = "engine-favorable-rewrite".into();
    assert!(validate_candidate(&value).is_err());
    value = candidate(CandidateEngine::Redb, true, &output);
    value.repetitions[2].actual_sequence = value.repetitions[0].actual_sequence;
    assert!(validate_candidate(&value).is_err());
    value = candidate(CandidateEngine::Redb, true, &output);
    value.schema_version = 2;
    assert!(validate_candidate(&value).is_err());
    value = candidate(CandidateEngine::Redb, true, &output);
    value.kind = "unknown".into();
    assert!(validate_candidate(&value).is_err());
    let mut json = serde_json::to_value(candidate(CandidateEngine::Redb, true, &output)).unwrap();
    json["storage_engine"] = serde_json::json!("unknown");
    assert!(serde_json::from_value::<ComparisonCandidate>(json).is_err());
    std::fs::remove_dir_all(output).unwrap();
}

#[test]
fn cross_engine_execution_slots_and_content_references_cannot_be_reused() {
    let output = dir();
    let redb = candidate(CandidateEngine::Redb, true, &output);
    let mut rocksdb = candidate(CandidateEngine::Rocksdb, false, &output);
    rocksdb.repetitions[0].actual_sequence = 2;
    rocksdb.repetitions[1].actual_sequence = 1;
    rocksdb.repetitions[2].actual_sequence = 4;
    validate_candidate(&rocksdb).unwrap();
    assert_eq!(
        assess_comparison(&redb, &output, &rocksdb, &output).status,
        EligibilityStatus::Incompatible
    );

    let mut rocksdb = candidate(CandidateEngine::Rocksdb, false, &output);
    rocksdb.repetitions[0].raw_sha256 = redb.repetitions[0].raw_sha256.clone();
    assert!(
        rocksdb_spike_redb_baseline::validate_candidate_with_sources(&rocksdb, &output).is_err()
    );
    std::fs::remove_dir_all(output).unwrap();
}

#[test]
fn cli_reports_factual_eligibility_without_a_verdict() {
    let output = dir();
    let redb = publish_new(&output, &candidate(CandidateEngine::Redb, true, &output)).unwrap();
    let rocksdb = publish_new(
        &output,
        &candidate(CandidateEngine::Rocksdb, false, &output),
    )
    .unwrap();
    let result = Command::new(env!("CARGO_BIN_EXE_redb-baseline"))
        .args([
            "comparison-eligibility",
            "--left",
            redb.path.to_str().unwrap(),
            "--right",
            rocksdb.path.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(!result.status.success());

    let mut incompatible = candidate(CandidateEngine::Rocksdb, false, &output);
    incompatible.arm.label = "merge-operator-arm".into();
    incompatible.arm.intervention = "merge_operator".into();
    validate_candidate(&incompatible).unwrap();
    let incompatible = publish_new(&output, &incompatible).unwrap();
    let result = Command::new(env!("CARGO_BIN_EXE_redb-baseline"))
        .args([
            "comparison-eligibility",
            "--left",
            redb.path.to_str().unwrap(),
            "--right",
            incompatible.path.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(!result.status.success());
    std::fs::remove_dir_all(output).unwrap();
}

#[test]
fn rerun_selection_covers_all_128_frozen_coordinates_exactly() {
    let output = dir();
    let base = candidate(CandidateEngine::Redb, true, &output);
    let oracle = full_matrix_oracle(&Manifest::frozen()).unwrap();
    let mut observed = std::collections::BTreeSet::new();
    for expected in oracle.cells {
        let mut value = base.clone();
        value.coordinate = expected.coordinate;
        value.denominators = denominators(&expected.denominators);
        value.durability = if value.coordinate.sync {
            "immediate"
        } else {
            "none_non_durability_equivalent"
        }
        .into();
        let selection = exact_rerun_selection(&value).unwrap();
        assert_eq!(selection.edge_count, selection.coordinate.total_edges);
        observed.insert(selection.coordinate);
    }
    assert_eq!(observed.len(), 128);
    std::fs::remove_dir_all(output).unwrap();
}

#[test]
fn future_source_graph_and_admission_semantics_fail_closed() {
    let output = dir();
    let mut value = candidate(CandidateEngine::Rocksdb, false, &output);
    rocksdb_spike_redb_baseline::validate_candidate_with_sources(&value, &output).unwrap();

    let raw_kind = "phase0_slice2_rocksdb_raw_attempt";
    let admission_kind = "phase0_slice2_rocksdb_admission";
    let raw_path = output.join(format!(
        "{raw_kind}-{}.json",
        value.repetitions[0].raw_sha256
    ));
    let mut raw: serde_json::Value =
        serde_json::from_slice(&std::fs::read(raw_path).unwrap()).unwrap();
    raw["outcome"]["run"]["expected_graph_sha256"] = serde_json::json!("f".repeat(64));
    raw["outcome"]["run"]["observed_graph_sha256"] = serde_json::json!("f".repeat(64));
    let raw_sha = reference(&output, raw_kind, raw);
    value.repetitions[0].raw_sha256 = raw_sha.clone();
    let admission_sha = reference(
        &output,
        admission_kind,
        serde_json::json!({
            "schema_version": 1, "kind": admission_kind, "storage_engine": "rocksdb",
            "raw_sha256": raw_sha, "status": "accepted", "reason_codes": [],
            "rerun_required": false
        }),
    );
    value.repetitions[0].admission_sha256 = admission_sha;
    rewrite_future_summary(&output, &mut value);
    assert!(rocksdb_spike_redb_baseline::validate_candidate_with_sources(&value, &output).is_err());

    let mut value = candidate(CandidateEngine::Rocksdb, false, &output);
    value.repetitions[0].admission_sha256 = reference(
        &output,
        admission_kind,
        serde_json::json!({
            "schema_version": 1, "kind": admission_kind, "storage_engine": "rocksdb",
            "raw_sha256": value.repetitions[0].raw_sha256, "status": "accepted",
            "reason_codes": ["hidden_failure"], "rerun_required": false
        }),
    );
    rewrite_future_summary(&output, &mut value);
    assert!(rocksdb_spike_redb_baseline::validate_candidate_with_sources(&value, &output).is_err());
    std::fs::remove_dir_all(output).unwrap();
}

#[test]
fn source_and_dependency_surface_contains_no_rocksdb_execution() {
    let manifest = include_str!("../Cargo.toml");
    let source = include_str!("../src/comparison.rs");
    assert!(!manifest
        .lines()
        .any(|line| line.trim_start().starts_with("rocksdb =")));
    assert!(!source.contains("rocksdb::"));
    assert!(!source.contains("DB::open"));
}

#[test]
fn every_frozen_identity_family_rejects_drift() {
    let output = dir();
    let base = candidate(CandidateEngine::Redb, true, &output);
    let mut variants = Vec::new();
    macro_rules! drift {
        ($body:expr) => {{
            let mut value = base.clone();
            $body(&mut value);
            variants.push(value);
        }};
    }
    drift!(|v: &mut ComparisonCandidate| v.manifest_sha256 = "0".repeat(64));
    drift!(|v: &mut ComparisonCandidate| v.oracle_sha256 = "0".repeat(64));
    drift!(|v: &mut ComparisonCandidate| v.schema_identity = "other".into());
    drift!(|v: &mut ComparisonCandidate| v.coordinate.total_edges -= 1);
    drift!(|v: &mut ComparisonCandidate| v.denominators.input_edge_count -= 1);
    drift!(|v: &mut ComparisonCandidate| v.denominators.self_loop_count -= 1);
    drift!(|v: &mut ComparisonCandidate| v.denominators.endpoint_read_count -= 1);
    drift!(|v: &mut ComparisonCandidate| v.denominators.key_mutation_count -= 1);
    drift!(|v: &mut ComparisonCandidate| v.denominators.mutations_by_kind.clear());
    drift!(|v: &mut ComparisonCandidate| v.denominators.mutations_by_table.clear());
    drift!(|v: &mut ComparisonCandidate| v.denominators.mutations_by_kind_and_table.clear());
    drift!(|v: &mut ComparisonCandidate| v.denominators.canonical_encoded_mutation_bytes -= 1);
    drift!(|v: &mut ComparisonCandidate| v.denominators.payload_bytes -= 1);
    drift!(|v: &mut ComparisonCandidate| v.denominators.batch_local_distinct_degree_keys_d += 1);
    drift!(|v: &mut ComparisonCandidate| v.denominators.batch_local_distinct_reltypes_r += 1);
    drift!(|v: &mut ComparisonCandidate| v.denominators.grouping_setting += 1);
    drift!(|v: &mut ComparisonCandidate| v.durability = "wrong".into());
    drift!(|v: &mut ComparisonCandidate| v.host_manifest_id = "other".into());
    drift!(|v: &mut ComparisonCandidate| v.host_composite_sha256 = "0".repeat(64));
    drift!(|v: &mut ComparisonCandidate| v.filesystem_uuid = "other".into());
    drift!(|v: &mut ComparisonCandidate| v.resources.memory_max_bytes -= 1);
    drift!(|v: &mut ComparisonCandidate| v.cold_cache_method = "warm".into());
    drift!(|v: &mut ComparisonCandidate| v.arm.layout = "other".into());
    drift!(|v: &mut ComparisonCandidate| v.arm.tuple_codec = "other".into());
    drift!(|v: &mut ComparisonCandidate| v.arm.record_codec = "other".into());
    drift!(|v: &mut ComparisonCandidate| v.arm.accumulator = "other".into());
    drift!(|v: &mut ComparisonCandidate| v.arm.writer = "multi".into());
    drift!(|v: &mut ComparisonCandidate| v.arm.coalescer = "other".into());
    drift!(|v: &mut ComparisonCandidate| v.arm.intervention = "merge".into());
    for (index, value) in variants.into_iter().enumerate() {
        assert!(
            validate_candidate(&value).is_err(),
            "variant {index} passed"
        );
    }
    std::fs::remove_dir_all(output).unwrap();
}
