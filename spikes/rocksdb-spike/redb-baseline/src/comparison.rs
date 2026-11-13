use crate::admission::verify_summary;
use crate::artifact::{
    publish_new, read_verified_artifact, AdmissionDecision, AdmissionStatus, ArtifactIdentity,
    CellSummary, RawAttempt, CANDIDATE_KIND, SUMMARY_KIND,
};
use crate::provenance::{
    is_sha256, ResourceEnvelope, FILESYSTEM_UUID, HOST_COMPOSITE_SHA256, HOST_MANIFEST_ID,
};
use crate::{DURABILITY_IMMEDIATE, DURABILITY_NON_EQUIVALENT};
use rocksdb_spike_workload::{
    full_matrix_oracle, manifest_digest, Manifest, MatrixCell, RunDenominators,
    FROZEN_FULL_MATRIX_ORACLE_SHA256,
};
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};
use std::sync::OnceLock;

fn frozen_oracle() -> Result<&'static rocksdb_spike_workload::FullMatrixOracle, String> {
    static ORACLE: OnceLock<Result<rocksdb_spike_workload::FullMatrixOracle, String>> =
        OnceLock::new();
    ORACLE
        .get_or_init(|| full_matrix_oracle(&Manifest::frozen()))
        .as_ref()
        .map_err(Clone::clone)
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum CandidateEngine {
    Redb,
    Rocksdb,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct AttributionArm {
    pub label: String,
    pub layout: String,
    pub tuple_codec: String,
    pub record_codec: String,
    pub accumulator: String,
    pub writer: String,
    pub coalescer: String,
    pub intervention: String,
}

impl AttributionArm {
    pub fn engine_only() -> Self {
        Self {
            label: "engine-only".into(),
            layout: "rd-013-existing-layout-record-codec-degree-stat-index".into(),
            tuple_codec: "shared-k-out-k-pair-v1".into(),
            record_codec: "shared-postcard-edge-record-v1".into(),
            accumulator: "existing-edge-counter-accumulator-batch-coalescing".into(),
            writer: "single-storage-writer".into(),
            coalescer: "adr-087-bounded-shared-transaction-only".into(),
            intervention: "none".into(),
        }
    }

    fn validate(&self) -> bool {
        let fields = [
            self.label.as_str(),
            self.layout.as_str(),
            self.tuple_codec.as_str(),
            self.record_codec.as_str(),
            self.accumulator.as_str(),
            self.writer.as_str(),
            self.coalescer.as_str(),
            self.intervention.as_str(),
        ];
        let safe = fields.iter().all(|value| {
            !value.is_empty()
                && value.len() <= 128
                && value
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'))
        });
        safe && ((self.label == "engine-only") == (*self == Self::engine_only()))
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct CandidateRepetition {
    pub repetition: u32,
    pub qualified_utc_day_since_epoch: u64,
    pub actual_sequence: u32,
    pub raw_sha256: String,
    pub admission_sha256: String,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ComparisonCandidate {
    pub schema_version: u32,
    pub kind: String,
    pub storage_engine: CandidateEngine,
    pub summary_kind: String,
    pub summary_sha256: String,
    pub manifest_sha256: String,
    pub oracle_sha256: String,
    pub schema_identity: String,
    pub coordinate: MatrixCell,
    pub denominators: RunDenominators,
    pub durability: String,
    pub host_manifest_id: String,
    pub host_composite_sha256: String,
    pub filesystem_uuid: String,
    pub resources: ResourceEnvelope,
    pub cold_cache_method: String,
    pub runner_revision: String,
    pub arm: AttributionArm,
    pub repetitions: Vec<CandidateRepetition>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum EligibilityStatus {
    DirectlyComparable,
    ValidBaselineWithoutDirectWeight,
    Incompatible,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ComparisonEligibility {
    pub status: EligibilityStatus,
    pub direct_weight: bool,
    pub reason_codes: Vec<String>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct RerunSelection {
    pub manifest_sha256: String,
    pub coordinate: MatrixCell,
    pub edge_count: u64,
    pub cache_bytes: usize,
    pub device_name: String,
    pub arm: AttributionArm,
}

pub fn build_redb_candidate(
    summary_path: &Path,
    pairs: &[(PathBuf, PathBuf)],
) -> Result<ComparisonCandidate, String> {
    verify_summary(summary_path, pairs)?;
    let (summary, summary_identity) = read_verified_artifact::<CellSummary>(summary_path)?;
    crate::admission::validate_summary_document(&summary)?;
    let mut repetitions = Vec::with_capacity(pairs.len());
    for (index, (raw_path, admission_path)) in pairs.iter().enumerate() {
        let (raw, raw_id) = read_verified_artifact::<RawAttempt>(raw_path)?;
        let (admission, admission_id) =
            read_verified_artifact::<AdmissionDecision>(admission_path)?;
        let summary_sample = summary
            .samples
            .get(index)
            .ok_or_else(|| "candidate has more references than summary samples".to_string())?;
        if admission.status != AdmissionStatus::Accepted
            || admission.raw_sha256 != raw_id.sha256
            || summary_sample.raw_sha256 != raw_id.sha256
            || summary_sample.admission_sha256 != admission_id.sha256
            || summary_sample.repetition != raw.provenance.order.repetition
        {
            return Err("candidate source references are stale, reordered, or unaccepted".into());
        }
        let run = match &raw.outcome {
            crate::AttemptOutcome::Verified { run } => run,
            _ => return Err("accepted candidate source is not a verified run".into()),
        };
        repetitions.push(CandidateRepetition {
            repetition: raw.provenance.order.repetition,
            qualified_utc_day_since_epoch: run.measurements.started_utc.unix_seconds / 86_400,
            actual_sequence: raw.provenance.order.actual_sequence,
            raw_sha256: raw_id.sha256,
            admission_sha256: admission_id.sha256,
        });
    }
    repetitions.sort_by_key(|value| value.repetition);
    let source_artifact_directory = summary_path
        .parent()
        .ok_or_else(|| "summary has no artifact directory".to_string())?
        .to_path_buf();
    crate::artifact::verify_content_reference(
        &source_artifact_directory,
        SUMMARY_KIND,
        &summary_identity.sha256,
    )?;
    for (raw_path, admission_path) in pairs {
        if raw_path.parent() != Some(source_artifact_directory.as_path())
            || admission_path.parent() != Some(source_artifact_directory.as_path())
        {
            return Err("candidate inputs must share one canonical artifact directory".into());
        }
    }
    let candidate = ComparisonCandidate {
        schema_version: 1,
        kind: CANDIDATE_KIND.into(),
        storage_engine: CandidateEngine::Redb,
        summary_kind: SUMMARY_KIND.into(),
        summary_sha256: summary_identity.sha256,
        manifest_sha256: summary.manifest_sha256,
        oracle_sha256: FROZEN_FULL_MATRIX_ORACLE_SHA256.into(),
        schema_identity: summary.schema_identity,
        coordinate: summary.coordinate,
        denominators: summary.denominators,
        durability: summary.durability,
        host_manifest_id: summary.host_manifest_id,
        host_composite_sha256: summary.host_composite_sha256,
        filesystem_uuid: summary.filesystem_uuid,
        resources: summary.resources,
        cold_cache_method: summary.cold_cache_method,
        runner_revision: summary.runner.producing_revision,
        arm: AttributionArm::engine_only(),
        repetitions,
    };
    validate_candidate(&candidate)?;
    Ok(candidate)
}

pub fn validate_candidate(value: &ComparisonCandidate) -> Result<(), String> {
    let manifest = Manifest::frozen();
    let expected = frozen_oracle()?
        .cells
        .iter()
        .find(|cell| cell.coordinate == value.coordinate)
        .ok_or_else(|| "candidate coordinate is outside the frozen matrix".to_string())?;
    if value.schema_version != 1
        || value.kind != CANDIDATE_KIND
        || value.summary_kind
            != match value.storage_engine {
                CandidateEngine::Redb => SUMMARY_KIND,
                CandidateEngine::Rocksdb => "phase0_slice2_rocksdb_cell_summary",
            }
        || !is_sha256(&value.summary_sha256)
        || value.manifest_sha256 != manifest_digest(&manifest)?
        || value.oracle_sha256 != FROZEN_FULL_MATRIX_ORACLE_SHA256
        || value.schema_identity != "grax-production-schema-24-tables-v2"
        || value.denominators != crate::full_denominators(&expected.denominators)
        || value.durability
            != if value.coordinate.sync {
                DURABILITY_IMMEDIATE
            } else {
                DURABILITY_NON_EQUIVALENT
            }
        || value.host_manifest_id != HOST_MANIFEST_ID
        || value.host_composite_sha256 != HOST_COMPOSITE_SHA256
        || value.filesystem_uuid != FILESYSTEM_UUID
        || crate::provenance::validate_resource(&value.resources).is_err()
        || value.cold_cache_method != "linux_drop_caches_v1"
        || value.runner_revision.len() != 40
        || !value
            .runner_revision
            .bytes()
            .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
        || !value.arm.validate()
        || value.repetitions.len() < 3
    {
        return Err("candidate identity, controls, denominators, or arm is invalid".into());
    }
    for (index, repetition) in value.repetitions.iter().enumerate() {
        if repetition.repetition != u32::try_from(index + 1).unwrap_or(u32::MAX)
            || repetition.qualified_utc_day_since_epoch == 0
            || repetition.actual_sequence == 0
            || !is_sha256(&repetition.raw_sha256)
            || !is_sha256(&repetition.admission_sha256)
        {
            return Err("candidate repetition identity/order/day is invalid".into());
        }
    }
    let mut sequences = value
        .repetitions
        .iter()
        .map(|repetition| repetition.actual_sequence)
        .collect::<Vec<_>>();
    sequences.sort_unstable();
    sequences.dedup();
    if sequences.len() != value.repetitions.len() {
        return Err("candidate actual execution sequence is duplicated".into());
    }
    let mut references = value
        .repetitions
        .iter()
        .flat_map(|repetition| {
            [
                repetition.raw_sha256.as_str(),
                repetition.admission_sha256.as_str(),
            ]
        })
        .chain(std::iter::once(value.summary_sha256.as_str()))
        .collect::<Vec<_>>();
    references.sort_unstable();
    references.dedup();
    if references.len() != value.repetitions.len() * 2 + 1 {
        return Err("candidate content reference is duplicated".into());
    }
    Ok(())
}

pub fn validate_candidate_with_sources(
    value: &ComparisonCandidate,
    artifact_directory: &Path,
) -> Result<(), String> {
    validate_candidate(value)?;
    let summary_path = crate::artifact::verify_content_reference(
        artifact_directory,
        &value.summary_kind,
        &value.summary_sha256,
    )?;
    let (raw_kind, admission_kind, engine_name) = match value.storage_engine {
        CandidateEngine::Redb => (
            crate::artifact::RAW_KIND,
            crate::artifact::ADMISSION_KIND,
            "redb",
        ),
        CandidateEngine::Rocksdb => (
            "phase0_slice2_rocksdb_raw_attempt",
            "phase0_slice2_rocksdb_admission",
            "rocksdb",
        ),
    };
    let mut pairs = Vec::new();
    for repetition in &value.repetitions {
        let raw_path = crate::artifact::verify_content_reference(
            artifact_directory,
            raw_kind,
            &repetition.raw_sha256,
        )?;
        let admission_path = crate::artifact::verify_content_reference(
            artifact_directory,
            admission_kind,
            &repetition.admission_sha256,
        )?;
        pairs.push((raw_path, admission_path));
    }
    if value.storage_engine == CandidateEngine::Redb {
        verify_summary(&summary_path, &pairs)?;
        return Ok(());
    }
    validate_generic_future_sources(value, artifact_directory, &pairs, engine_name)
}

fn validate_generic_future_sources(
    candidate: &ComparisonCandidate,
    artifact_directory: &Path,
    pairs: &[(PathBuf, PathBuf)],
    engine_name: &str,
) -> Result<(), String> {
    let expected_graph_sha256 = frozen_oracle()?
        .cells
        .iter()
        .find(|cell| cell.coordinate == candidate.coordinate)
        .ok_or_else(|| "future candidate coordinate has no oracle state".to_string())?
        .expected_graph_state
        .graph_sha256
        .as_str();
    let (_, summary_bytes) = crate::artifact::read_content_reference(
        artifact_directory,
        &candidate.summary_kind,
        &candidate.summary_sha256,
    )?;
    let summary = canonical_json_value(&summary_bytes, "future summary")?;
    if summary
        .get("schema_version")
        .and_then(|value| value.as_u64())
        != Some(1)
        || summary.get("kind").and_then(|value| value.as_str())
            != Some(candidate.summary_kind.as_str())
        || summary
            .get("storage_engine")
            .and_then(|value| value.as_str())
            != Some(engine_name)
        || summary.get("coordinate")
            != Some(
                &serde_json::to_value(&candidate.coordinate).map_err(|error| error.to_string())?,
            )
        || summary.get("denominators")
            != Some(
                &serde_json::to_value(&candidate.denominators)
                    .map_err(|error| error.to_string())?,
            )
        || summary.get("durability").and_then(|value| value.as_str())
            != Some(candidate.durability.as_str())
        || summary
            .get("manifest_sha256")
            .and_then(|value| value.as_str())
            != Some(candidate.manifest_sha256.as_str())
        || summary
            .get("oracle_sha256")
            .and_then(|value| value.as_str())
            != Some(candidate.oracle_sha256.as_str())
        || summary
            .get("schema_identity")
            .and_then(|value| value.as_str())
            != Some(candidate.schema_identity.as_str())
        || summary
            .get("host_manifest_id")
            .and_then(|value| value.as_str())
            != Some(candidate.host_manifest_id.as_str())
        || summary
            .get("host_composite_sha256")
            .and_then(|value| value.as_str())
            != Some(candidate.host_composite_sha256.as_str())
        || summary
            .get("filesystem_uuid")
            .and_then(|value| value.as_str())
            != Some(candidate.filesystem_uuid.as_str())
        || summary.get("resources")
            != Some(&serde_json::to_value(&candidate.resources).map_err(|error| error.to_string())?)
        || summary
            .get("cold_cache_method")
            .and_then(|value| value.as_str())
            != Some(candidate.cold_cache_method.as_str())
        || summary
            .get("runner_revision")
            .and_then(|value| value.as_str())
            != Some(candidate.runner_revision.as_str())
        || summary.get("arm")
            != Some(&serde_json::to_value(&candidate.arm).map_err(|error| error.to_string())?)
    {
        return Err("future summary does not match the candidate contract".into());
    }
    let samples = summary
        .get("samples")
        .and_then(|value| value.as_array())
        .ok_or_else(|| "future summary has no samples".to_string())?;
    if samples.len() != candidate.repetitions.len() {
        return Err("future summary repetition count drifted".into());
    }
    for ((repetition, sample), _) in candidate.repetitions.iter().zip(samples).zip(pairs) {
        if sample.get("repetition").and_then(|value| value.as_u64())
            != Some(u64::from(repetition.repetition))
            || sample
                .get("actual_sequence")
                .and_then(|value| value.as_u64())
                != Some(u64::from(repetition.actual_sequence))
            || sample.get("raw_sha256").and_then(|value| value.as_str())
                != Some(repetition.raw_sha256.as_str())
            || sample
                .get("admission_sha256")
                .and_then(|value| value.as_str())
                != Some(repetition.admission_sha256.as_str())
        {
            return Err("future summary sample references drifted".into());
        }
        let (_, raw_bytes) = crate::artifact::read_content_reference(
            artifact_directory,
            "phase0_slice2_rocksdb_raw_attempt",
            &repetition.raw_sha256,
        )?;
        let (_, admission_bytes) = crate::artifact::read_content_reference(
            artifact_directory,
            "phase0_slice2_rocksdb_admission",
            &repetition.admission_sha256,
        )?;
        let raw = canonical_json_value(&raw_bytes, "future raw")?;
        let admission = canonical_json_value(&admission_bytes, "future admission")?;
        if raw.get("schema_version").and_then(|value| value.as_u64()) != Some(1)
            || raw.get("kind").and_then(|value| value.as_str())
                != Some("phase0_slice2_rocksdb_raw_attempt")
            || raw.get("storage_engine").and_then(|value| value.as_str()) != Some(engine_name)
            || raw
                .pointer("/outcome/status")
                .and_then(|value| value.as_str())
                != Some("verified")
            || raw
                .pointer("/provenance/order/repetition")
                .and_then(|value| value.as_u64())
                != Some(u64::from(repetition.repetition))
            || raw
                .pointer("/provenance/order/actual_sequence")
                .and_then(|value| value.as_u64())
                != Some(u64::from(repetition.actual_sequence))
            || raw.pointer("/outcome/run/coordinate")
                != Some(
                    &serde_json::to_value(&candidate.coordinate)
                        .map_err(|error| error.to_string())?,
                )
            || raw.pointer("/outcome/run/observed_denominators")
                != Some(
                    &serde_json::to_value(&candidate.denominators)
                        .map_err(|error| error.to_string())?,
                )
            || raw
                .pointer("/outcome/run/durability")
                .and_then(|value| value.as_str())
                != Some(candidate.durability.as_str())
            || raw
                .pointer("/outcome/run/measurements/started_utc/unix_seconds")
                .and_then(|value| value.as_u64())
                .map(|seconds| seconds / 86_400)
                != Some(repetition.qualified_utc_day_since_epoch)
            || raw
                .pointer("/provenance/manifest_sha256")
                .and_then(|value| value.as_str())
                != Some(candidate.manifest_sha256.as_str())
            || raw
                .pointer("/provenance/oracle_sha256")
                .and_then(|value| value.as_str())
                != Some(candidate.oracle_sha256.as_str())
            || raw
                .pointer("/provenance/schema_identity")
                .and_then(|value| value.as_str())
                != Some(candidate.schema_identity.as_str())
            || raw
                .pointer("/provenance/host_manifest_id")
                .and_then(|value| value.as_str())
                != Some(candidate.host_manifest_id.as_str())
            || raw
                .pointer("/provenance/host_composite_sha256")
                .and_then(|value| value.as_str())
                != Some(candidate.host_composite_sha256.as_str())
            || raw
                .pointer("/provenance/filesystem_uuid")
                .and_then(|value| value.as_str())
                != Some(candidate.filesystem_uuid.as_str())
            || raw.pointer("/provenance/resources")
                != Some(
                    &serde_json::to_value(&candidate.resources)
                        .map_err(|error| error.to_string())?,
                )
            || raw
                .pointer("/provenance/cold_cache_method")
                .and_then(|value| value.as_str())
                != Some(candidate.cold_cache_method.as_str())
            || raw
                .pointer("/provenance/runner_revision")
                .and_then(|value| value.as_str())
                != Some(candidate.runner_revision.as_str())
            || raw.pointer("/provenance/arm")
                != Some(&serde_json::to_value(&candidate.arm).map_err(|error| error.to_string())?)
            || raw
                .pointer("/outcome/run/expected_graph_sha256")
                .and_then(|value| value.as_str())
                != Some(expected_graph_sha256)
            || raw
                .pointer("/outcome/run/observed_graph_sha256")
                .and_then(|value| value.as_str())
                != Some(expected_graph_sha256)
            || admission
                .get("schema_version")
                .and_then(|value| value.as_u64())
                != Some(1)
            || admission.get("kind").and_then(|value| value.as_str())
                != Some("phase0_slice2_rocksdb_admission")
            || admission
                .get("storage_engine")
                .and_then(|value| value.as_str())
                != Some(engine_name)
            || admission.get("status").and_then(|value| value.as_str()) != Some("accepted")
            || admission
                .get("reason_codes")
                .and_then(|value| value.as_array())
                .is_none_or(|value| !value.is_empty())
            || admission
                .get("rerun_required")
                .and_then(|value| value.as_bool())
                != Some(false)
            || admission.get("raw_sha256").and_then(|value| value.as_str())
                != Some(repetition.raw_sha256.as_str())
        {
            return Err("future raw/admission relationship is invalid".into());
        }
    }
    Ok(())
}

fn canonical_json_value(bytes: &[u8], label: &str) -> Result<serde_json::Value, String> {
    let value: serde_json::Value =
        serde_json::from_slice(bytes).map_err(|error| format!("{label} JSON failed: {error}"))?;
    if serde_json::to_vec(&value).map_err(|error| format!("{label} JSON failed: {error}"))? != bytes
    {
        return Err(format!("{label} JSON is not canonical"));
    }
    Ok(value)
}

pub fn assess_comparison(
    left: &ComparisonCandidate,
    left_artifact_directory: &Path,
    right: &ComparisonCandidate,
    right_artifact_directory: &Path,
) -> ComparisonEligibility {
    let mut incompatible = Vec::new();
    if validate_candidate_with_sources(left, left_artifact_directory).is_err()
        || validate_candidate_with_sources(right, right_artifact_directory).is_err()
    {
        incompatible.push("invalid_candidate".into());
    }
    if left.storage_engine == right.storage_engine {
        incompatible.push("same_engine".into());
    }
    if left.manifest_sha256 != right.manifest_sha256
        || left.oracle_sha256 != right.oracle_sha256
        || left.schema_identity != right.schema_identity
        || left.coordinate != right.coordinate
        || left.denominators != right.denominators
        || left.durability != right.durability
    {
        incompatible.push("logical_identity".into());
    }
    if left.host_manifest_id != right.host_manifest_id
        || left.host_composite_sha256 != right.host_composite_sha256
        || left.filesystem_uuid != right.filesystem_uuid
        || left.resources != right.resources
        || left.cold_cache_method != right.cold_cache_method
    {
        incompatible.push("control_identity".into());
    }
    if left.arm != right.arm || left.arm != AttributionArm::engine_only() {
        incompatible.push("attribution_arm".into());
    }
    if left.repetitions.len() != right.repetitions.len()
        || left
            .repetitions
            .iter()
            .zip(&right.repetitions)
            .any(|(left, right)| left.repetition != right.repetition)
    {
        incompatible.push("repetition_set".into());
    }
    let mut combined_sequences = left
        .repetitions
        .iter()
        .chain(&right.repetitions)
        .map(|repetition| repetition.actual_sequence)
        .collect::<Vec<_>>();
    combined_sequences.sort_unstable();
    combined_sequences.dedup();
    if combined_sequences.len() != left.repetitions.len() + right.repetitions.len() {
        incompatible.push("reused_execution_sequence".into());
    }
    let mut combined_references = left
        .repetitions
        .iter()
        .chain(&right.repetitions)
        .flat_map(|repetition| {
            [
                repetition.raw_sha256.as_str(),
                repetition.admission_sha256.as_str(),
            ]
        })
        .chain([left.summary_sha256.as_str(), right.summary_sha256.as_str()])
        .collect::<Vec<_>>();
    let reference_count = combined_references.len();
    combined_references.sort_unstable();
    combined_references.dedup();
    if combined_references.len() != reference_count {
        incompatible.push("reused_content_reference".into());
    }
    if !incompatible.is_empty() {
        incompatible.sort();
        incompatible.dedup();
        return ComparisonEligibility {
            status: EligibilityStatus::Incompatible,
            direct_weight: false,
            reason_codes: incompatible,
        };
    }
    let mut no_weight = Vec::new();
    let mut prior_first = None;
    for (left_rep, right_rep) in left.repetitions.iter().zip(&right.repetitions) {
        if left_rep.qualified_utc_day_since_epoch != right_rep.qualified_utc_day_since_epoch {
            no_weight.push("different_qualified_utc_day".into());
        }
        if left_rep.actual_sequence.abs_diff(right_rep.actual_sequence) != 1 {
            no_weight.push("nonadjacent_engine_order".into());
            continue;
        }
        let left_first = left_rep.actual_sequence < right_rep.actual_sequence;
        if prior_first == Some(left_first) {
            no_weight.push("engine_order_did_not_alternate".into());
        }
        prior_first = Some(left_first);
    }
    no_weight.sort();
    no_weight.dedup();
    if no_weight.is_empty() {
        ComparisonEligibility {
            status: EligibilityStatus::DirectlyComparable,
            direct_weight: true,
            reason_codes: Vec::new(),
        }
    } else {
        ComparisonEligibility {
            status: EligibilityStatus::ValidBaselineWithoutDirectWeight,
            direct_weight: false,
            reason_codes: no_weight,
        }
    }
}

pub fn exact_rerun_selection(value: &ComparisonCandidate) -> Result<RerunSelection, String> {
    validate_candidate(value)?;
    Ok(RerunSelection {
        manifest_sha256: value.manifest_sha256.clone(),
        coordinate: value.coordinate.clone(),
        edge_count: value.coordinate.total_edges,
        cache_bytes: 4 * 1024 * 1024 * 1024,
        device_name: "nvme1n1".into(),
        arm: value.arm.clone(),
    })
}

pub fn publish_redb_candidate(
    output_dir: &Path,
    summary_path: &Path,
    pairs: &[(PathBuf, PathBuf)],
) -> Result<ArtifactIdentity, String> {
    let source_dir = summary_path
        .parent()
        .ok_or_else(|| "summary has no source artifact directory".to_string())?;
    if output_dir != source_dir {
        return Err("candidate must be published beside its immutable source artifacts".into());
    }
    publish_new(output_dir, &build_redb_candidate(summary_path, pairs)?)
}
