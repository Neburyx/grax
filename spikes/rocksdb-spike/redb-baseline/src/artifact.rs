use crate::provenance::{
    hex, validate_cold_cache, validate_evidence_request, validate_provenance, ProvenanceInputs,
    ResourceEnvelope, RunProvenance, RunnerIdentity,
};
use crate::{run_bounded, BoundedRunRequest, VerifiedRun, STORAGE_ENGINE};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::fs::{File, OpenOptions};
use std::io::{Read, Write};
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

pub const RAW_KIND: &str = "phase0_slice2_redb_raw_attempt";
pub const ADMISSION_KIND: &str = "phase0_slice2_redb_admission";
pub const SUMMARY_KIND: &str = "phase0_slice2_redb_cell_summary";
pub const CANDIDATE_KIND: &str = "phase0_slice2_comparison_candidate";
pub const PUBLICATION_KIND: &str = "phase0_slice2_redb_baseline_publication";
const MAX_ARTIFACT_BYTES: u64 = 16 * 1024 * 1024;

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum FailureStage {
    Preflight,
    ColdCache,
    CounterStart,
    Execution,
    Commit,
    CounterFinish,
    Verification,
    Interruption,
    UnknownCompletion,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum AttemptOutcome {
    Verified {
        run: VerifiedRun,
    },
    Rejected {
        stage: FailureStage,
        diagnostic: String,
        rerun_required: bool,
    },
    Inconclusive {
        stage: FailureStage,
        diagnostic: String,
        rerun_required: bool,
    },
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct RawAttempt {
    pub schema_version: u32,
    pub kind: String,
    pub storage_engine: String,
    pub provenance: RunProvenance,
    pub outcome: AttemptOutcome,
}

impl RawAttempt {
    pub fn new(provenance: RunProvenance, mut outcome: AttemptOutcome) -> Result<Self, String> {
        match &outcome {
            AttemptOutcome::Rejected { rerun_required, .. }
            | AttemptOutcome::Inconclusive { rerun_required, .. }
                if !rerun_required =>
            {
                return Err("non-verified attempts must require a new rerun".into());
            }
            _ => {}
        }
        if let AttemptOutcome::Verified { run } = &mut outcome {
            stabilize_run_floats(run)?;
        }
        Ok(Self {
            schema_version: 1,
            kind: RAW_KIND.into(),
            storage_engine: STORAGE_ENGINE.into(),
            provenance,
            outcome,
        })
    }
}

fn stabilize_run_floats(run: &mut VerifiedRun) -> Result<(), String> {
    run.measurements.sustained_edge_rate.edges_per_second =
        stable_json_f64(run.measurements.sustained_edge_rate.edges_per_second)?;
    for ratio in [
        &mut run.measurements.process_write_amplification.ratio,
        &mut run.measurements.device_write_amplification.ratio,
    ] {
        if let Some(value) = ratio {
            *value = stable_json_f64(*value)?;
        }
    }
    Ok(())
}

pub(crate) fn stable_json_f64(mut value: f64) -> Result<f64, String> {
    if !value.is_finite() {
        return Err("evidence float is not finite".into());
    }
    for _ in 0..8 {
        let bytes = serde_json::to_vec(&value)
            .map_err(|error| format!("evidence float serialization failed: {error}"))?;
        let reparsed = serde_json::from_slice::<f64>(&bytes)
            .map_err(|error| format!("evidence float round trip failed: {error}"))?;
        if reparsed.to_bits() == value.to_bits() {
            return Ok(value);
        }
        value = reparsed;
    }
    Err("evidence float did not reach a stable JSON representation".into())
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum AdmissionStatus {
    Accepted,
    Rejected,
    Inconclusive,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct AdmissionDecision {
    pub schema_version: u32,
    pub kind: String,
    pub storage_engine: String,
    pub raw_sha256: String,
    pub status: AdmissionStatus,
    pub reason_codes: Vec<String>,
    pub rerun_required: bool,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SummarySample {
    pub repetition: u32,
    pub planned_block: u32,
    pub planned_position: u32,
    pub actual_sequence: u32,
    pub raw_sha256: String,
    pub admission_sha256: String,
    pub sustained_edges_per_second: f64,
    pub commit_p50_ns: u64,
    pub commit_p95_ns: u64,
    pub commit_p99_ns: u64,
    pub commit_max_ns: u64,
    pub process_write_bytes: u64,
    pub device_write_bytes: u64,
    pub database_storage_delta_bytes: u64,
    pub process_write_amplification: f64,
    pub device_write_amplification: f64,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct MetricSummary {
    pub metric: String,
    pub sample_count: u32,
    pub median: MetricValue,
    pub minimum: MetricValue,
    pub maximum: MetricValue,
    pub spread: MetricValue,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(tag = "representation", rename_all = "snake_case")]
pub enum MetricValue {
    FiniteF64 {
        value: f64,
    },
    ExactRational {
        numerator_decimal: String,
        denominator: u8,
    },
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct CellSummary {
    pub schema_version: u32,
    pub kind: String,
    pub storage_engine: String,
    pub coordinate: rocksdb_spike_workload::MatrixCell,
    pub manifest_sha256: String,
    pub schema_identity: String,
    pub layout_identity: String,
    pub writer_identity: String,
    pub coalescer_identity: String,
    pub baseline_label: String,
    pub durability: String,
    pub host_manifest_id: String,
    pub host_composite_sha256: String,
    pub filesystem_uuid: String,
    pub resources: ResourceEnvelope,
    pub cold_cache_method: String,
    pub runner: RunnerIdentity,
    pub denominators: rocksdb_spike_workload::RunDenominators,
    pub samples: Vec<SummarySample>,
    pub metrics: Vec<MetricSummary>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct ArtifactIdentity {
    pub kind: String,
    pub sha256: String,
    pub path: PathBuf,
}

pub trait ArtifactDocument: Serialize + DeserializeOwned {
    fn kind(&self) -> &str;
}

impl ArtifactDocument for RawAttempt {
    fn kind(&self) -> &str {
        &self.kind
    }
}
impl ArtifactDocument for AdmissionDecision {
    fn kind(&self) -> &str {
        &self.kind
    }
}
impl ArtifactDocument for CellSummary {
    fn kind(&self) -> &str {
        &self.kind
    }
}
impl ArtifactDocument for crate::comparison::ComparisonCandidate {
    fn kind(&self) -> &str {
        &self.kind
    }
}
impl ArtifactDocument for crate::publication::BaselinePublication {
    fn kind(&self) -> &str {
        &self.kind
    }
}

pub fn canonical_bytes<T: Serialize>(document: &T) -> Result<Vec<u8>, String> {
    serde_json::to_vec(document).map_err(|error| format!("canonical JSON failed: {error}"))
}

pub fn content_sha256(bytes: &[u8]) -> String {
    hex(&Sha256::digest(bytes))
}

pub fn publish_new<T: ArtifactDocument>(
    output_dir: &Path,
    document: &T,
) -> Result<ArtifactIdentity, String> {
    validate_output_dir(output_dir)?;
    let bytes = canonical_bytes(document)?;
    let sha256 = content_sha256(&bytes);
    let filename = format!("{}-{sha256}.json", document.kind());
    let final_path = output_dir.join(filename);
    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|error| format!("artifact clock failed: {error}"))?
        .as_nanos();
    let temp_path = output_dir.join(format!(
        ".phase0-slice2-{}-{}-{nonce}.tmp",
        std::process::id(),
        document.kind()
    ));
    let result: Result<(), String> = (|| {
        let mut temp = OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(&temp_path)
            .map_err(|error| format!("artifact temp creation failed: {error}"))?;
        temp.write_all(&bytes)
            .map_err(|error| format!("artifact write failed: {error}"))?;
        temp.sync_all()
            .map_err(|error| format!("artifact file fsync failed: {error}"))?;
        std::fs::hard_link(&temp_path, &final_path).map_err(|error| {
            format!(
                "artifact no-replace installation failed for {}: {error}",
                final_path.display()
            )
        })?;
        File::open(output_dir)
            .and_then(|directory| directory.sync_all())
            .map_err(|error| format!("artifact directory fsync failed: {error}"))?;
        Ok(())
    })();
    let cleanup = std::fs::remove_file(&temp_path);
    result?;
    cleanup.map_err(|error| format!("artifact temp cleanup failed: {error}"))?;
    Ok(ArtifactIdentity {
        kind: document.kind().into(),
        sha256,
        path: final_path,
    })
}

pub fn read_verified_artifact<T: ArtifactDocument>(
    path: &Path,
) -> Result<(T, ArtifactIdentity), String> {
    let metadata = std::fs::symlink_metadata(path)
        .map_err(|error| format!("artifact metadata unavailable: {error}"))?;
    if !metadata.file_type().is_file() || metadata.len() > MAX_ARTIFACT_BYTES {
        return Err("artifact must be a bounded regular non-symlink file".into());
    }
    let file = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC | libc::O_NONBLOCK)
        .open(path)
        .map_err(|error| format!("artifact no-follow open failed: {error}"))?;
    let opened_metadata = file
        .metadata()
        .map_err(|error| format!("opened artifact metadata unavailable: {error}"))?;
    if !opened_metadata.file_type().is_file() || opened_metadata.len() > MAX_ARTIFACT_BYTES {
        return Err("opened artifact must be a bounded regular file".into());
    }
    let mut bytes = Vec::with_capacity(opened_metadata.len() as usize);
    file.take(MAX_ARTIFACT_BYTES + 1)
        .read_to_end(&mut bytes)
        .map_err(|error| format!("artifact read failed: {error}"))?;
    if bytes.len() as u64 > MAX_ARTIFACT_BYTES {
        return Err("artifact exceeds maximum size".into());
    }
    let document: T = serde_json::from_slice(&bytes)
        .map_err(|error| format!("artifact JSON/schema is invalid: {error}"))?;
    let canonical = canonical_bytes(&document)?;
    if canonical != bytes {
        return Err("artifact JSON is not canonical or contains duplicate/unknown fields".into());
    }
    let sha256 = content_sha256(&bytes);
    let expected_name = format!("{}-{sha256}.json", document.kind());
    if path.file_name().and_then(|name| name.to_str()) != Some(expected_name.as_str()) {
        return Err("artifact filename does not match kind/content digest".into());
    }
    Ok((
        document,
        ArtifactIdentity {
            kind: expected_name
                .strip_suffix(&format!("-{sha256}.json"))
                .unwrap_or_default()
                .into(),
            sha256,
            path: path.to_path_buf(),
        },
    ))
}

pub fn verify_content_reference(
    directory: &Path,
    kind: &str,
    sha256: &str,
) -> Result<PathBuf, String> {
    read_content_reference(directory, kind, sha256).map(|(path, _)| path)
}

pub fn read_content_reference(
    directory: &Path,
    kind: &str,
    sha256: &str,
) -> Result<(PathBuf, Vec<u8>), String> {
    validate_output_dir(directory)?;
    if kind.is_empty()
        || !kind
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
        || !crate::provenance::is_sha256(sha256)
    {
        return Err("content reference kind or digest is malformed".into());
    }
    let path = directory.join(format!("{kind}-{sha256}.json"));
    let metadata = std::fs::symlink_metadata(&path)
        .map_err(|error| format!("content reference metadata unavailable: {error}"))?;
    if !metadata.file_type().is_file() || metadata.len() > MAX_ARTIFACT_BYTES {
        return Err("content reference must be a bounded regular non-symlink file".into());
    }
    let file = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC | libc::O_NONBLOCK)
        .open(&path)
        .map_err(|error| format!("content reference no-follow open failed: {error}"))?;
    let opened = file
        .metadata()
        .map_err(|error| format!("opened content reference metadata unavailable: {error}"))?;
    if !opened.file_type().is_file() || opened.len() > MAX_ARTIFACT_BYTES {
        return Err("opened content reference must be a bounded regular file".into());
    }
    let mut bytes = Vec::with_capacity(opened.len() as usize);
    file.take(MAX_ARTIFACT_BYTES + 1)
        .read_to_end(&mut bytes)
        .map_err(|error| format!("content reference read failed: {error}"))?;
    if bytes.len() as u64 > MAX_ARTIFACT_BYTES || content_sha256(&bytes) != sha256 {
        return Err("content reference digest or size does not match".into());
    }
    Ok((path, bytes))
}

pub fn validate_raw_document(value: &RawAttempt) -> Result<(), String> {
    if value.schema_version != 1 || value.kind != RAW_KIND || value.storage_engine != STORAGE_ENGINE
    {
        return Err("raw artifact identity is invalid".into());
    }
    match &value.outcome {
        AttemptOutcome::Verified { .. } => Ok(()),
        AttemptOutcome::Rejected { rerun_required, .. }
        | AttemptOutcome::Inconclusive { rerun_required, .. }
            if *rerun_required =>
        {
            Ok(())
        }
        _ => Err("non-verified artifact does not require a new run".into()),
    }
}

pub fn validate_admission_document(value: &AdmissionDecision) -> Result<(), String> {
    let status_shape = match value.status {
        AdmissionStatus::Accepted => value.reason_codes.is_empty() && !value.rerun_required,
        AdmissionStatus::Rejected | AdmissionStatus::Inconclusive => {
            !value.reason_codes.is_empty() && value.rerun_required
        }
    };
    if value.schema_version != 1
        || value.kind != ADMISSION_KIND
        || value.storage_engine != STORAGE_ENGINE
        || !crate::provenance::is_sha256(&value.raw_sha256)
        || !status_shape
    {
        return Err("admission artifact semantics are invalid".into());
    }
    Ok(())
}

pub fn validate_summary_document(value: &CellSummary) -> Result<(), String> {
    crate::admission::validate_summary_document(value)
}

fn validate_output_dir(path: &Path) -> Result<(), String> {
    let metadata = std::fs::symlink_metadata(path)
        .map_err(|error| format!("artifact directory unavailable: {error}"))?;
    if !metadata.file_type().is_dir() {
        return Err("artifact output must be a non-symlink directory".into());
    }
    let canonical = path
        .canonicalize()
        .map_err(|error| format!("artifact directory cannot be canonicalized: {error}"))?;
    if !canonical.starts_with("/bench") {
        return Err("artifact output must be on /bench".into());
    }
    if canonical != path {
        return Err("artifact output path must not contain filesystem aliases".into());
    }
    Ok(())
}

pub fn record_attempt(
    repository: &Path,
    output_dir: &Path,
    request: &BoundedRunRequest,
    inputs: ProvenanceInputs,
) -> Result<ArtifactIdentity, String> {
    let provenance = RunProvenance::capture(repository, request, inputs)?;
    record_attempt_with_provenance(output_dir, provenance)
}

/// Execute and persist one attempt from provenance that was captured and durably checkpointed by
/// the campaign controller before execution began.
pub fn record_attempt_with_provenance(
    output_dir: &Path,
    provenance: RunProvenance,
) -> Result<ArtifactIdentity, String> {
    let request = &provenance.request;
    let outcome = if let Err(error) = validate_cold_cache(&provenance.cold_cache) {
        AttemptOutcome::Rejected {
            stage: FailureStage::ColdCache,
            diagnostic: error,
            rerun_required: true,
        }
    } else if let Err(error) = validate_evidence_request(request) {
        AttemptOutcome::Rejected {
            stage: FailureStage::Preflight,
            diagnostic: error,
            rerun_required: true,
        }
    } else if let Err(reasons) = validate_provenance(&provenance) {
        AttemptOutcome::Rejected {
            stage: FailureStage::Preflight,
            diagnostic: format!("provenance preflight rejected: {}", reasons.join(",")),
            rerun_required: true,
        }
    } else {
        match run_bounded(request) {
            Ok(run) => AttemptOutcome::Verified { run },
            Err(diagnostic) if is_inconclusive(&diagnostic) => AttemptOutcome::Inconclusive {
                stage: failure_stage(&diagnostic),
                diagnostic,
                rerun_required: true,
            },
            Err(diagnostic) => AttemptOutcome::Rejected {
                stage: failure_stage(&diagnostic),
                diagnostic,
                rerun_required: true,
            },
        }
    };
    publish_new(output_dir, &RawAttempt::new(provenance, outcome)?)
}

/// Persist an unresolved started attempt without guessing whether its worker committed. This is
/// used only during append-only crash recovery; admission will necessarily reject it.
pub fn record_unknown_completion(
    output_dir: &Path,
    provenance: RunProvenance,
    diagnostic: String,
) -> Result<ArtifactIdentity, String> {
    publish_new(
        output_dir,
        &RawAttempt::new(
            provenance,
            AttemptOutcome::Inconclusive {
                stage: FailureStage::UnknownCompletion,
                diagnostic,
                rerun_required: true,
            },
        )?,
    )
}

fn is_inconclusive(diagnostic: &str) -> bool {
    diagnostic.contains("counter unavailable")
        || diagnostic.contains("ambiguous")
        || diagnostic.contains("interrupted")
}

fn failure_stage(diagnostic: &str) -> FailureStage {
    if diagnostic.contains("cold-cache") {
        FailureStage::ColdCache
    } else if diagnostic.contains("counter") || diagnostic.contains("device scope") {
        FailureStage::CounterStart
    } else if diagnostic.contains("commit") {
        FailureStage::Commit
    } else if diagnostic.contains("oracle") || diagnostic.contains("state") {
        FailureStage::Verification
    } else {
        FailureStage::Execution
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn digest_is_deterministic() {
        assert_eq!(
            content_sha256(b"{}"),
            "44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a"
        );
    }

    #[test]
    fn evidence_float_reaches_a_byte_stable_json_fixed_point() {
        let measured = 5_000_000f64 * 1_000_000_000f64 / 404_377_693_277f64;
        let stable = stable_json_f64(measured).unwrap();
        let bytes = serde_json::to_vec(&stable).unwrap();
        let reparsed: f64 = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(stable.to_bits(), reparsed.to_bits());
        assert!((stable - measured).abs() <= f64::EPSILON * measured.abs());
    }
}
