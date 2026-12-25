use crate::{BoundedRunRequest, REDB_VERSION, STORAGE_ENGINE};
use rocksdb_spike_workload::{
    manifest_digest, Manifest, FIXED_SEED_HEX, FROZEN_FULL_MATRIX_ORACLE_SHA256,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::path::Component;
use std::path::Path;
use std::process::Command;
use std::time::{SystemTime, UNIX_EPOCH};

pub const HOST_MANIFEST_ID: &str = "grax-phase0-host-i-058588946d24536b7-20260912T163136Z";
pub const HOST_COMPOSITE_SHA256: &str =
    "9b969f40c02fe0bf07f6b6d2388e5b870c041971a6ffbc9b8765bcb1b290e5e4";
pub const FILESYSTEM_UUID: &str = "4145614c-9ada-4bd6-99be-44a51636f317";
pub const INSTANCE_ID: &str = "i-058588946d24536b7";
pub const INSTANCE_TYPE: &str = "c8id.4xlarge";
pub const DMI_UUID: &str = "ec247e5b-196d-9717-250f-9621393f23c7";
pub const MACHINE_ID_SHA256: &str =
    "334cec0c2cc818556759f557f818aaa6ff226160233677f20a2c18c3b7b3b5c1";
pub const DEVICE_SERIAL: &str = "AWS494160D6036A4C9B8";
pub const APPROVED_MEMORY_BYTES: u64 = 12_884_901_888;
pub const APPROVED_CACHE_BYTES: usize = 4_294_967_296;

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct HostQualification {
    pub record_schema_version: u32,
    pub capture_sha256: String,
    pub captured_utc_unix_seconds: u64,
    pub capture_operator: String,
    pub host_manifest_id: String,
    pub composite_sha256: String,
    pub instance_id: String,
    pub instance_type: String,
    pub dmi_uuid: String,
    pub machine_id_sha256: String,
    pub filesystem_mount: String,
    pub filesystem_type: String,
    pub filesystem_uuid: String,
    pub device_name: String,
    pub device_major: u32,
    pub device_minor: u32,
    pub device_serial: String,
    pub architecture: String,
    pub cpu_model: String,
    pub ami_id: String,
    pub region: String,
    pub os_release: String,
    pub kernel_release: String,
    pub device_capacity_bytes: u64,
    pub logical_block_bytes: u32,
    pub physical_block_bytes: u32,
    pub mount_options: Vec<String>,
    pub ext4_features: Vec<String>,
    pub rustc_version: String,
    pub cargo_version: String,
    pub nextest_version: String,
    pub rustfmt_version: String,
    pub clippy_version: String,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ResourceEnvelope {
    pub verifier_schema_version: u32,
    pub memory_max_bytes: u64,
    pub memory_swap_max_bytes: u64,
    pub cpu_quota_cores: u32,
    pub cpu_quota_micros_per_second: u64,
    pub cpu_accounting: bool,
    pub memory_accounting: bool,
    pub engine_ceiling_bytes: u64,
    pub redb_cache_bytes: usize,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ColdCacheOutcome {
    Passed,
    Failed,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ColdCacheEvidence {
    pub method: String,
    pub started_utc_unix_seconds: u64,
    pub finished_utc_unix_seconds: u64,
    pub outcome: ColdCacheOutcome,
    pub transcript: String,
    pub transcript_sha256: String,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ExecutionOrder {
    pub schedule_version: u32,
    pub repetition: u32,
    pub planned_block: u32,
    pub planned_position: u32,
    pub actual_sequence: u32,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct RunnerIdentity {
    pub producing_revision: String,
    pub tracked_dirty: bool,
    pub repository_path: String,
    pub package: String,
    pub binary_sha256: String,
    pub source_sha256: String,
    pub redb_version: String,
    pub redb_features: Vec<String>,
    pub capture_sha256: String,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct RunProvenance {
    pub storage_engine: String,
    pub captured_before_execution_utc_unix_seconds: u64,
    pub operator: String,
    pub attempt_id: String,
    pub campaign_preflight_sha256: Option<String>,
    pub child_argv: Vec<String>,
    pub host: HostQualification,
    pub resources: ResourceEnvelope,
    pub cold_cache: ColdCacheEvidence,
    pub runner: RunnerIdentity,
    pub request: BoundedRunRequest,
    pub order: ExecutionOrder,
    pub manifest_sha256: String,
    pub oracle_sha256: String,
    pub seed: String,
    pub schema_identity: String,
    pub layout_identity: String,
    pub writer_identity: String,
    pub coalescer_identity: String,
    pub baseline_label: String,
}

#[derive(Clone, Debug)]
pub struct ProvenanceInputs {
    pub operator: String,
    pub attempt_id: String,
    pub host: HostQualification,
    pub resources: ResourceEnvelope,
    pub cold_cache: ColdCacheEvidence,
    pub order: ExecutionOrder,
}

impl RunProvenance {
    pub fn capture(
        repository: &Path,
        request: &BoundedRunRequest,
        inputs: ProvenanceInputs,
    ) -> Result<Self, String> {
        validate_safe_text("operator", &inputs.operator)?;
        validate_safe_id(&inputs.attempt_id)?;
        if !is_sha256(&inputs.host.capture_sha256)
            || !is_sha256(&inputs.cold_cache.transcript_sha256)
        {
            return Err("provenance input digest is malformed".into());
        }
        let manifest_sha256 = manifest_digest(&Manifest::frozen())?;
        let runner = capture_runner_identity(repository)?;
        Ok(Self {
            storage_engine: STORAGE_ENGINE.into(),
            captured_before_execution_utc_unix_seconds: unix_now()?,
            operator: inputs.operator,
            attempt_id: inputs.attempt_id,
            campaign_preflight_sha256: None,
            child_argv: Vec::new(),
            host: inputs.host,
            resources: inputs.resources,
            cold_cache: inputs.cold_cache,
            runner,
            request: request.clone(),
            order: inputs.order,
            manifest_sha256,
            oracle_sha256: FROZEN_FULL_MATRIX_ORACLE_SHA256.into(),
            seed: FIXED_SEED_HEX.into(),
            schema_identity: "grax-production-schema-24-tables-v2".into(),
            layout_identity: "rd-013-existing-layout-record-codec-degree-stat-index".into(),
            writer_identity: "single-redb-writer".into(),
            coalescer_identity: "adr-087-bounded-shared-transaction-only".into(),
            baseline_label: "engine-only".into(),
        })
    }
}

pub fn validate_provenance(value: &RunProvenance) -> Result<(), Vec<String>> {
    let mut reasons = Vec::new();
    if value.storage_engine != STORAGE_ENGINE {
        reasons.push("storage_engine".into());
    }
    if validate_host(&value.host).is_err() {
        reasons.push("frozen_host".into());
    }
    if validate_resource(&value.resources).is_err() {
        reasons.push("resource_envelope".into());
    }
    if validate_cold_cache(&value.cold_cache).is_err() {
        reasons.push("cold_cache".into());
    }
    if validate_runner_identity(&value.runner).is_err() {
        reasons.push("runner_identity".into());
    }
    if value.manifest_sha256 != manifest_digest(&Manifest::frozen()).unwrap_or_default()
        || value.oracle_sha256 != FROZEN_FULL_MATRIX_ORACLE_SHA256
        || value.seed != FIXED_SEED_HEX
        || value.schema_identity != "grax-production-schema-24-tables-v2"
        || value.layout_identity != "rd-013-existing-layout-record-codec-degree-stat-index"
        || value.writer_identity != "single-redb-writer"
        || value.coalescer_identity != "adr-087-bounded-shared-transaction-only"
        || value.baseline_label != "engine-only"
    {
        reasons.push("workload_or_arm_identity".into());
    }
    if validate_safe_text("operator", &value.operator).is_err()
        || validate_safe_id(&value.attempt_id).is_err()
        || validate_evidence_request(&value.request).is_err()
        || value.captured_before_execution_utc_unix_seconds < 1_700_000_000
        || value.host.captured_utc_unix_seconds > value.cold_cache.started_utc_unix_seconds
        || value.cold_cache.started_utc_unix_seconds > value.cold_cache.finished_utc_unix_seconds
        || value.cold_cache.finished_utc_unix_seconds
            > value.captured_before_execution_utc_unix_seconds
        || value
            .captured_before_execution_utc_unix_seconds
            .saturating_sub(value.host.captured_utc_unix_seconds)
            > 3_600
    {
        reasons.push("provenance_chain".into());
    }
    if value
        .campaign_preflight_sha256
        .as_ref()
        .is_some_and(|digest| !is_sha256(digest))
        || value.child_argv.iter().any(|argument| {
            argument.is_empty() || argument.len() > 4096 || argument.contains(['\n', '\r', '\0'])
        })
    {
        reasons.push("campaign_execution_identity".into());
    }
    if reasons.is_empty() {
        Ok(())
    } else {
        Err(reasons)
    }
}

pub fn validate_runner_identity(value: &RunnerIdentity) -> Result<(), String> {
    if value.redb_version != REDB_VERSION
        || value.package != "rocksdb-spike-redb-baseline"
        || value.repository_path != "/bench/grax"
        || !value.redb_features.is_empty()
        || runner_capture_sha256(value).ok().as_deref() != Some(value.capture_sha256.as_str())
        || !is_sha256(&value.binary_sha256)
        || !is_sha256(&value.source_sha256)
        || value.producing_revision.len() != 40
        || !value
            .producing_revision
            .bytes()
            .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
        || value.tracked_dirty
    {
        return Err("runner identity is incomplete, dirty, or noncanonical".into());
    }
    Ok(())
}

pub fn validate_host(value: &HostQualification) -> Result<(), String> {
    if value.record_schema_version != 1
        || value.capture_sha256 != host_capture_sha256(value)?
        || value.capture_operator.is_empty()
        || value.host_manifest_id != HOST_MANIFEST_ID
        || value.composite_sha256 != HOST_COMPOSITE_SHA256
        || value.instance_id != INSTANCE_ID
        || value.instance_type != INSTANCE_TYPE
        || value.dmi_uuid != DMI_UUID
        || value.machine_id_sha256 != MACHINE_ID_SHA256
        || value.filesystem_mount != "/bench"
        || value.filesystem_type != "ext4"
        || value.filesystem_uuid != FILESYSTEM_UUID
        || value.device_name != "nvme1n1"
        || (value.device_major, value.device_minor) != (259, 1)
        || value.device_serial != DEVICE_SERIAL
        || value.architecture != "x86_64"
        || value.cpu_model != "Intel(R) Xeon(R) 6975P-C"
        || value.ami_id != "ami-041b2ca81da50c6af"
        || value.region != "us-east-1"
        || value.os_release != "Amazon Linux 2023.12.20260909"
        || value.kernel_release != "6.1.182-227.379.amzn2023.x86_64"
        || value.device_capacity_bytes != 950_000_000_000
        || value.logical_block_bytes != 512
        || value.physical_block_bytes != 512
        || value.mount_options != ["relatime", "rw", "seclabel"]
        || value.rustc_version != "rustc 1.98.0 (88d9e12ae 2026-08-18)"
        || value.cargo_version != "cargo 1.98.0 (797e8a9bc 2026-08-05)"
        || value.nextest_version != "cargo-nextest 0.9.143 (60fa45f63 2026-08-04)"
        || value.rustfmt_version != "rustfmt 1.9.0-stable (88d9e12ae1 2026-08-18)"
        || value.clippy_version != "clippy 0.1.98 (88d9e12ae1 2026-08-18)"
        || value.ext4_features
            != [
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
    {
        return Err("host qualification does not match the frozen identity".into());
    }
    Ok(())
}

pub fn validate_resource(value: &ResourceEnvelope) -> Result<(), String> {
    if value.verifier_schema_version != 1
        || value.memory_max_bytes != APPROVED_MEMORY_BYTES
        || value.memory_swap_max_bytes != 0
        || value.cpu_quota_cores != 16
        || value.cpu_quota_micros_per_second != 16_000_000
        || !value.cpu_accounting
        || !value.memory_accounting
        || value.engine_ceiling_bytes != 11 * 1024 * 1024 * 1024
        || value.redb_cache_bytes != APPROVED_CACHE_BYTES
    {
        return Err("resource envelope is not the approved frozen envelope".into());
    }
    Ok(())
}

pub fn validate_cold_cache(value: &ColdCacheEvidence) -> Result<(), String> {
    if value.method != "linux_drop_caches_v1"
        || value.outcome != ColdCacheOutcome::Passed
        || value.finished_utc_unix_seconds < value.started_utc_unix_seconds
        || value.transcript.is_empty()
        || value.transcript_sha256 != hex(&Sha256::digest(value.transcript.as_bytes()))
    {
        return Err("cold-cache evidence is missing, failed, or noncanonical".into());
    }
    Ok(())
}

pub fn validate_evidence_request(value: &BoundedRunRequest) -> Result<(), String> {
    if value.delete_after_verify {
        return Err("evidence runs must retain their database".into());
    }
    let mut components = value.database_path.components();
    let rest = components.by_ref().skip(2).collect::<Vec<_>>();
    let mut prefix = value.database_path.components();
    if prefix.next() != Some(Component::RootDir)
        || prefix.next() != Some(Component::Normal("bench".as_ref()))
        || rest.is_empty()
        || !rest
            .iter()
            .all(|component| matches!(component, Component::Normal(_)))
    {
        return Err("evidence database path must be an absolute normalized child of /bench".into());
    }
    let parent = value
        .database_path
        .parent()
        .ok_or_else(|| "evidence database path has no parent".to_string())?;
    let canonical_parent = parent
        .canonicalize()
        .map_err(|error| format!("evidence database parent is unavailable: {error}"))?;
    if canonical_parent != parent {
        return Err("evidence database path contains a filesystem alias".into());
    }
    Ok(())
}

pub fn host_capture_sha256(value: &HostQualification) -> Result<String, String> {
    let mut unhashed = value.clone();
    unhashed.capture_sha256.clear();
    let bytes = serde_json::to_vec(&unhashed)
        .map_err(|error| format!("host qualification serialization failed: {error}"))?;
    Ok(hex(&Sha256::digest(bytes)))
}

pub fn seal_host(mut value: HostQualification) -> Result<HostQualification, String> {
    value.capture_sha256 = host_capture_sha256(&value)?;
    Ok(value)
}

pub fn seal_cold_cache(mut value: ColdCacheEvidence) -> ColdCacheEvidence {
    value.transcript_sha256 = hex(&Sha256::digest(value.transcript.as_bytes()));
    value
}

pub fn runner_capture_sha256(value: &RunnerIdentity) -> Result<String, String> {
    let mut unhashed = value.clone();
    unhashed.capture_sha256.clear();
    serde_json::to_vec(&unhashed)
        .map(|bytes| hex(&Sha256::digest(bytes)))
        .map_err(|error| format!("runner identity serialization failed: {error}"))
}

pub fn seal_runner(mut value: RunnerIdentity) -> Result<RunnerIdentity, String> {
    value.capture_sha256 = runner_capture_sha256(&value)?;
    Ok(value)
}

pub fn is_sha256(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
}

fn validate_safe_id(value: &str) -> Result<(), String> {
    if value.is_empty()
        || value.len() > 128
        || !value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'))
    {
        return Err("attempt id is empty or unsafe".into());
    }
    Ok(())
}

fn validate_safe_text(name: &str, value: &str) -> Result<(), String> {
    if value.is_empty() || value.len() > 256 || value.contains(['\n', '\r', '\0']) {
        return Err(format!("{name} is empty or unsafe"));
    }
    Ok(())
}

pub fn capture_runner_identity(repository: &Path) -> Result<RunnerIdentity, String> {
    let revision = git(repository, &["rev-parse", "HEAD"])?;
    let dirty = !git(
        repository,
        &["status", "--porcelain", "--untracked-files=no"],
    )?
    .is_empty();
    let binary = std::env::current_exe()
        .map_err(|error| format!("current executable unavailable: {error}"))?;
    let binary_sha256 = hash_file(&binary)?;
    let source_sha256 = runner_source_sha256(repository)?;
    seal_runner(RunnerIdentity {
        producing_revision: revision,
        tracked_dirty: dirty,
        repository_path: repository
            .canonicalize()
            .map_err(|error| format!("repository path unavailable: {error}"))?
            .display()
            .to_string(),
        package: "rocksdb-spike-redb-baseline".into(),
        binary_sha256,
        source_sha256,
        redb_version: REDB_VERSION.into(),
        redb_features: Vec::new(),
        capture_sha256: String::new(),
    })
}

fn git(repository: &Path, arguments: &[&str]) -> Result<String, String> {
    let output = Command::new("git")
        .args(arguments)
        .current_dir(repository)
        .output()
        .map_err(|error| format!("git execution failed: {error}"))?;
    if !output.status.success() {
        return Err(format!("git {:?} failed", arguments));
    }
    String::from_utf8(output.stdout)
        .map(|value| value.trim().to_string())
        .map_err(|_| "git output is not UTF-8".into())
}

pub const RUNNER_SOURCE_FILES: &[&str] = &[
    "spikes/rocksdb-spike/Cargo.lock",
    "spikes/rocksdb-spike/Cargo.toml",
    "spikes/rocksdb-spike/redb-baseline/Cargo.toml",
    "spikes/rocksdb-spike/redb-baseline/src/adapter.rs",
    "spikes/rocksdb-spike/redb-baseline/src/admission.rs",
    "spikes/rocksdb-spike/redb-baseline/src/artifact.rs",
    "spikes/rocksdb-spike/redb-baseline/src/campaign.rs",
    "spikes/rocksdb-spike/redb-baseline/src/comparison.rs",
    "spikes/rocksdb-spike/redb-baseline/src/lib.rs",
    "spikes/rocksdb-spike/redb-baseline/src/main.rs",
    "spikes/rocksdb-spike/redb-baseline/src/measurement.rs",
    "spikes/rocksdb-spike/redb-baseline/src/preflight.rs",
    "spikes/rocksdb-spike/redb-baseline/src/provenance.rs",
    "spikes/rocksdb-spike/redb-baseline/src/publication.rs",
    "spikes/rocksdb-spike/redb-baseline/src/tables.rs",
    "spikes/rocksdb-spike/workload/Cargo.toml",
    "spikes/rocksdb-spike/workload/data/full-matrix-checkpoints.json",
    "spikes/rocksdb-spike/workload/src/bootstrap.rs",
    "spikes/rocksdb-spike/workload/src/cell.rs",
    "spikes/rocksdb-spike/workload/src/codec.rs",
    "spikes/rocksdb-spike/workload/src/digest.rs",
    "spikes/rocksdb-spike/workload/src/generator.rs",
    "spikes/rocksdb-spike/workload/src/grouping.rs",
    "spikes/rocksdb-spike/workload/src/lib.rs",
    "spikes/rocksdb-spike/workload/src/main.rs",
    "spikes/rocksdb-spike/workload/src/manifest.rs",
    "spikes/rocksdb-spike/workload/src/matrix.rs",
    "spikes/rocksdb-spike/workload/src/operations.rs",
    "spikes/rocksdb-spike/workload/src/oracle.rs",
    "spikes/rocksdb-spike/workload/src/record.rs",
    "spikes/rocksdb-spike/workload/src/schema.rs",
];

pub fn runner_source_sha256(repository: &Path) -> Result<String, String> {
    let mut hasher = Sha256::new();
    for relative in RUNNER_SOURCE_FILES {
        hasher.update(relative.as_bytes());
        hasher.update([0]);
        hasher.update(
            std::fs::read(repository.join(relative))
                .map_err(|error| format!("runner source {relative:?} unavailable: {error}"))?,
        );
        hasher.update([0]);
    }
    Ok(hex(&hasher.finalize()))
}

pub(crate) fn hash_file(path: &Path) -> Result<String, String> {
    let bytes = std::fs::read(path)
        .map_err(|error| format!("cannot hash file {}: {error}", path.display()))?;
    Ok(hex(&Sha256::digest(bytes)))
}

pub(crate) fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn unix_now() -> Result<u64, String> {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_secs())
        .map_err(|error| format!("system time before Unix epoch: {error}"))
}

pub fn read_json<T: for<'de> Deserialize<'de>>(path: &Path) -> Result<T, String> {
    serde_json::from_slice(
        &std::fs::read(path).map_err(|error| format!("cannot read {}: {error}", path.display()))?,
    )
    .map_err(|error| format!("invalid JSON in {}: {error}", path.display()))
}
