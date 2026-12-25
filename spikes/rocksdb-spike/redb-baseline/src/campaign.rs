use crate::admission::{
    admit_raw, build_cell_summary, publish_admission, publish_summary, verify_summary,
};
use crate::artifact::{
    canonical_bytes, content_sha256, publish_new, read_verified_artifact,
    record_attempt_with_provenance, record_unknown_completion, AdmissionDecision, AdmissionStatus,
    ArtifactDocument, ArtifactIdentity, AttemptOutcome, FailureStage, RawAttempt,
};
use crate::preflight::{
    capture_and_publish_preflight, capture_resource_envelope, validate_preflight_record,
    PublishedPreflight,
};
use crate::provenance::{
    capture_runner_identity, validate_runner_identity, ColdCacheEvidence, ColdCacheOutcome,
    ExecutionOrder, ProvenanceInputs, RunProvenance, APPROVED_CACHE_BYTES,
};
use crate::publication::{publish_baseline, verify_baseline_publication};
use crate::{BoundedRunRequest, STORAGE_ENGINE};
use rocksdb_spike_workload::{
    manifest_digest, matrix_cells, Manifest, MatrixCell, FROZEN_FULL_MATRIX_ORACLE_SHA256,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::fs::{File, OpenOptions};
use std::io::Write;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{SystemTime, UNIX_EPOCH};

pub const CAMPAIGN_PLAN_KIND: &str = "phase0_slice2_redb_campaign_plan";
pub const ATTEMPT_STARTED_KIND: &str = "phase0_slice2_redb_attempt_started";
pub const ATTEMPT_TERMINAL_KIND: &str = "phase0_slice2_redb_attempt_terminal";
pub const WORKER_RECEIPT_KIND: &str = "phase0_slice2_redb_worker_receipt";
pub const DATABASE_CLEANUP_KIND: &str = "phase0_slice2_redb_database_cleanup";
pub const CELL_COMPLETE_KIND: &str = "phase0_slice2_redb_cell_complete";
pub const BLOCK_COMPLETE_KIND: &str = "phase0_slice2_redb_block_complete";
pub const CAMPAIGN_COMPLETE_KIND: &str = "phase0_slice2_redb_campaign_complete";
pub const REQUIRED_REPETITIONS: u32 = 3;
const RELEASE_RUNNER: &str = "/bench/grax/spikes/rocksdb-spike/target/release/redb-baseline";

#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum CampaignBlock {
    Base,
    Growth1m,
    Growth5m,
    Growth10m,
}

impl CampaignBlock {
    pub fn growth_edges(self) -> u64 {
        match self {
            Self::Base => 0,
            Self::Growth1m => 1_000_000,
            Self::Growth5m => 5_000_000,
            Self::Growth10m => 10_000_000,
        }
    }

    pub fn number(self) -> u32 {
        match self {
            Self::Base => 1,
            Self::Growth1m => 2,
            Self::Growth5m => 3,
            Self::Growth10m => 4,
        }
    }

    pub fn parse(value: &str) -> Result<Self, String> {
        match value {
            "base" => Ok(Self::Base),
            "growth-1m" => Ok(Self::Growth1m),
            "growth-5m" => Ok(Self::Growth5m),
            "growth-10m" => Ok(Self::Growth10m),
            _ => Err("block must be base, growth-1m, growth-5m, or growth-10m".into()),
        }
    }
}

const BLOCKS: [CampaignBlock; 4] = [
    CampaignBlock::Base,
    CampaignBlock::Growth1m,
    CampaignBlock::Growth5m,
    CampaignBlock::Growth10m,
];

#[derive(Clone, Debug, Eq, PartialEq)]
struct WorkerExit {
    success: bool,
    description: String,
}

trait AttemptExecutor {
    fn execute(&mut self, executable: &Path, arguments: &[String]) -> Result<WorkerExit, String>;
}

trait CampaignRuntime: AttemptExecutor {
    fn preflight(&mut self, plan: &CampaignPlan) -> Result<PublishedPreflight, String>;
    fn resources(&mut self) -> Result<crate::ResourceEnvelope, String>;
    fn cold_cache(&mut self) -> Result<ColdCacheEvidence, String>;
    fn provenance(
        &mut self,
        plan: &CampaignPlan,
        request: &BoundedRunRequest,
        inputs: ProvenanceInputs,
    ) -> Result<RunProvenance, String>;
}

struct ProductionRuntime;

impl AttemptExecutor for ProductionRuntime {
    fn execute(&mut self, executable: &Path, arguments: &[String]) -> Result<WorkerExit, String> {
        let status = Command::new(executable)
            .args(arguments)
            .status()
            .map_err(|error| format!("campaign worker could not start: {error}"))?;
        Ok(WorkerExit {
            success: status.success(),
            description: status.to_string(),
        })
    }
}

impl CampaignRuntime for ProductionRuntime {
    fn preflight(&mut self, plan: &CampaignPlan) -> Result<PublishedPreflight, String> {
        capture_and_publish_preflight(&plan.operator, &plan.repository, &plan.artifact_dir)
    }

    fn resources(&mut self) -> Result<crate::ResourceEnvelope, String> {
        capture_resource_envelope()
    }

    fn cold_cache(&mut self) -> Result<ColdCacheEvidence, String> {
        drop_linux_page_cache()
    }

    fn provenance(
        &mut self,
        plan: &CampaignPlan,
        request: &BoundedRunRequest,
        inputs: ProvenanceInputs,
    ) -> Result<RunProvenance, String> {
        RunProvenance::capture(&plan.repository, request, inputs)
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct CampaignSlot {
    pub slot_id: String,
    pub block: CampaignBlock,
    pub repetition: u32,
    pub planned_position: u32,
    pub coordinate: MatrixCell,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct CampaignPlan {
    pub schema_version: u32,
    pub kind: String,
    pub storage_engine: String,
    pub baseline_label: String,
    pub layout_identity: String,
    pub writer_identity: String,
    pub coalescer_identity: String,
    pub publication_purpose: String,
    pub campaign_id: String,
    pub artifact_dir: PathBuf,
    pub database_dir: PathBuf,
    pub repository: PathBuf,
    pub operator: String,
    pub device_name: String,
    pub redb_cache_bytes: usize,
    pub required_repetitions: u32,
    pub schedule_version: u32,
    pub manifest_sha256: String,
    pub oracle_sha256: String,
    pub initial_preflight_sha256: String,
    pub runner_executable: PathBuf,
    pub runner: crate::provenance::RunnerIdentity,
    pub slots: Vec<CampaignSlot>,
}

impl ArtifactDocument for CampaignPlan {
    fn kind(&self) -> &str {
        &self.kind
    }
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct AttemptStarted {
    pub schema_version: u32,
    pub kind: String,
    pub storage_engine: String,
    pub campaign_plan_sha256: String,
    pub slot_id: String,
    pub retry_ordinal: u32,
    pub attempt_id: String,
    pub database_path: PathBuf,
    pub preflight_sha256: String,
    pub provenance_sha256: String,
    pub provenance: RunProvenance,
}

impl ArtifactDocument for AttemptStarted {
    fn kind(&self) -> &str {
        &self.kind
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct AttemptTerminal {
    pub schema_version: u32,
    pub kind: String,
    pub storage_engine: String,
    pub campaign_plan_sha256: String,
    pub started_sha256: String,
    pub raw_sha256: String,
    pub admission_sha256: String,
    pub worker_receipt_sha256: Option<String>,
    pub worker_receipt_trusted: bool,
    pub untrusted_raw_sha256: Vec<String>,
    pub untrusted_admission_sha256: Vec<String>,
    pub database_existed_before_cleanup: bool,
    pub database_size_bytes_before_cleanup: Option<u64>,
    pub database_device_before_cleanup: Option<u64>,
    pub database_inode_before_cleanup: Option<u64>,
    pub status: AdmissionStatus,
}

impl ArtifactDocument for AttemptTerminal {
    fn kind(&self) -> &str {
        &self.kind
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct WorkerReceipt {
    pub schema_version: u32,
    pub kind: String,
    pub storage_engine: String,
    pub campaign_plan_sha256: String,
    pub started_sha256: String,
    pub raw_sha256: String,
}

impl ArtifactDocument for WorkerReceipt {
    fn kind(&self) -> &str {
        &self.kind
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct DatabaseCleanup {
    pub schema_version: u32,
    pub kind: String,
    pub storage_engine: String,
    pub campaign_plan_sha256: String,
    pub terminal_sha256: String,
    pub database_path: PathBuf,
    pub existed_before_cleanup: bool,
    pub size_bytes: Option<u64>,
    pub device: Option<u64>,
    pub inode: Option<u64>,
    pub removed: bool,
}

impl ArtifactDocument for DatabaseCleanup {
    fn kind(&self) -> &str {
        &self.kind
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct AcceptedPair {
    pub repetition: u32,
    pub raw_sha256: String,
    pub admission_sha256: String,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct CellComplete {
    pub schema_version: u32,
    pub kind: String,
    pub storage_engine: String,
    pub campaign_plan_sha256: String,
    pub coordinate: MatrixCell,
    pub accepted: Vec<AcceptedPair>,
    pub summary_sha256: String,
}

impl ArtifactDocument for CellComplete {
    fn kind(&self) -> &str {
        &self.kind
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct BlockComplete {
    pub schema_version: u32,
    pub kind: String,
    pub storage_engine: String,
    pub campaign_plan_sha256: String,
    pub block: CampaignBlock,
    pub accepted_attempt_count: u32,
    pub cell_complete_sha256: Vec<String>,
}

impl ArtifactDocument for BlockComplete {
    fn kind(&self) -> &str {
        &self.kind
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct CampaignComplete {
    pub schema_version: u32,
    pub kind: String,
    pub storage_engine: String,
    pub purpose: String,
    pub campaign_plan_sha256: String,
    pub block_complete_sha256: Vec<String>,
    pub accepted_attempt_count: u32,
    pub rejected_or_inconclusive_count: u32,
    pub preflight_sha256: Vec<String>,
    pub failed_preflight_sha256: Vec<String>,
    pub attempt_started_sha256: Vec<String>,
    pub worker_receipt_sha256: Vec<String>,
    pub attempt_terminal_sha256: Vec<String>,
    pub database_cleanup_sha256: Vec<String>,
    pub raw_sha256: Vec<String>,
    pub admission_sha256: Vec<String>,
    pub summary_sha256: Vec<String>,
    pub publication_sha256: String,
}

impl ArtifactDocument for CampaignComplete {
    fn kind(&self) -> &str {
        &self.kind
    }
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(tag = "event", content = "document", rename_all = "snake_case")]
pub enum CampaignEvent {
    AttemptStarted(AttemptStarted),
    WorkerReceipt(WorkerReceipt),
    AttemptTerminal(AttemptTerminal),
    DatabaseCleanup(DatabaseCleanup),
    CellComplete(CellComplete),
    BlockComplete(BlockComplete),
    CampaignComplete(CampaignComplete),
}

#[derive(Clone, Debug, Default)]
pub struct CampaignState {
    pub raw_attempts: BTreeMap<String, RawAttempt>,
    pub admissions: BTreeMap<String, AdmissionDecision>,
    pub preflights: BTreeMap<String, crate::HostPreflightRecord>,
    pub preflight_failures: BTreeMap<String, crate::HostPreflightFailure>,
    pub summaries: BTreeMap<String, crate::CellSummary>,
    pub publication: Option<(crate::BaselinePublication, ArtifactIdentity)>,
    pub starts: BTreeMap<String, (AttemptStarted, ArtifactIdentity)>,
    pub terminals: BTreeMap<String, (AttemptTerminal, ArtifactIdentity)>,
    pub receipts: BTreeMap<String, (WorkerReceipt, ArtifactIdentity)>,
    pub cleanups: BTreeMap<String, (DatabaseCleanup, ArtifactIdentity)>,
    pub cells: BTreeMap<MatrixCell, (CellComplete, ArtifactIdentity)>,
    pub blocks: BTreeMap<CampaignBlock, (BlockComplete, ArtifactIdentity)>,
    pub complete: Option<(CampaignComplete, ArtifactIdentity)>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct CampaignStatus {
    pub required_slots: u32,
    pub accepted_slots: u32,
    pub failed_attempts: u32,
    pub unresolved_starts: u32,
    pub pending_cleanups: u32,
    pub complete_cells: u32,
    pub complete_blocks: u32,
    pub finalized: bool,
    pub blocks: Vec<CampaignBlockStatus>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct CampaignBlockStatus {
    pub block: CampaignBlock,
    pub required_slots: u32,
    pub accepted_slots: u32,
    pub missing_slots: u32,
    pub failed_attempts: u32,
    pub retries_started: u32,
    pub complete: bool,
}

#[derive(Clone, Debug)]
struct ClosureAttempt {
    slot_id: String,
    repetition: u32,
    raw_sha256: String,
    admission_sha256: String,
    started_sha256: String,
    receipt_sha256: Option<String>,
    terminal_sha256: String,
    cleanup_sha256: Option<String>,
    runner: crate::provenance::RunnerIdentity,
    accepted: bool,
}

#[derive(Clone, Debug)]
struct ClosureCell {
    coordinate: MatrixCell,
    cell_sha256: String,
    summary_sha256: String,
    accepted: Vec<AcceptedPair>,
}

#[derive(Clone, Debug)]
struct ClosureBlock {
    block: CampaignBlock,
    block_sha256: String,
    accepted_attempt_count: u32,
    cell_sha256: Vec<String>,
}

#[derive(Clone, Debug)]
struct ClosureInventory {
    attempts: Vec<ClosureAttempt>,
    cells: Vec<ClosureCell>,
    blocks: Vec<ClosureBlock>,
    preflight_sha256: Vec<String>,
    failed_preflight_sha256: Vec<String>,
    raw_sha256: Vec<String>,
    admission_sha256: Vec<String>,
    publication_sha256: Option<String>,
}

pub fn build_campaign_plan(
    campaign_id: String,
    artifact_dir: &Path,
    database_parent: &Path,
    repository: &Path,
    operator: String,
    preflight: &PublishedPreflight,
) -> Result<CampaignPlan, String> {
    validate_safe_id(&campaign_id)?;
    if operator.is_empty() || operator.contains(['\n', '\r', '\0']) {
        return Err("operator is empty or unsafe".into());
    }
    let artifact_dir = exact_directory(artifact_dir, "/bench")?;
    let database_parent = ensure_exact_directory(database_parent)?;
    let repository = repository
        .canonicalize()
        .map_err(|error| format!("repository is unavailable: {error}"))?;
    if repository != Path::new("/bench/grax") {
        return Err("campaign repository is not /bench/grax".into());
    }
    validate_preflight_record(&preflight.record).map_err(|reasons| {
        format!(
            "initial preflight is not authoritative: {}",
            reasons.join(",")
        )
    })?;
    let runner_executable = std::env::current_exe()
        .and_then(std::fs::canonicalize)
        .map_err(|error| format!("campaign runner executable is unavailable: {error}"))?;
    if runner_executable != Path::new(RELEASE_RUNNER) {
        return Err("campaign initialization requires the canonical release runner".into());
    }
    let runner = capture_runner_identity(&repository)?;
    if runner.tracked_dirty {
        return Err("campaign runner revision is tracked-dirty".into());
    }
    let database_dir = database_parent.join(&campaign_id);
    if database_dir.exists() {
        return Err("campaign database directory already exists".into());
    }
    std::fs::create_dir(&database_dir)
        .map_err(|error| format!("campaign database directory creation failed: {error}"))?;
    sync_directory(&database_parent)?;
    let plan = campaign_plan(
        campaign_id,
        artifact_dir,
        database_dir,
        repository,
        operator,
        preflight.artifact.sha256.clone(),
        runner_executable,
        runner,
    )?;
    verify_campaign_plan(&plan)?;
    Ok(plan)
}

#[allow(clippy::too_many_arguments)]
pub fn campaign_plan(
    campaign_id: String,
    artifact_dir: PathBuf,
    database_dir: PathBuf,
    repository: PathBuf,
    operator: String,
    initial_preflight_sha256: String,
    runner_executable: PathBuf,
    runner: crate::provenance::RunnerIdentity,
) -> Result<CampaignPlan, String> {
    let manifest = Manifest::frozen();
    Ok(CampaignPlan {
        schema_version: 1,
        kind: CAMPAIGN_PLAN_KIND.into(),
        storage_engine: STORAGE_ENGINE.into(),
        baseline_label: "engine-only".into(),
        layout_identity: "rd-013-existing-layout-record-codec-degree-stat-index".into(),
        writer_identity: "single-redb-writer".into(),
        coalescer_identity: "adr-087-bounded-shared-transaction-only".into(),
        publication_purpose: "engine_only_baseline".into(),
        campaign_id,
        artifact_dir,
        database_dir,
        repository,
        operator,
        device_name: "nvme1n1".into(),
        redb_cache_bytes: APPROVED_CACHE_BYTES,
        required_repetitions: REQUIRED_REPETITIONS,
        schedule_version: 1,
        manifest_sha256: manifest_digest(&manifest)?,
        oracle_sha256: FROZEN_FULL_MATRIX_ORACLE_SHA256.into(),
        initial_preflight_sha256,
        runner_executable,
        runner,
        slots: expected_slots(&manifest)?,
    })
}

pub fn verify_campaign_plan(plan: &CampaignPlan) -> Result<(), String> {
    let manifest = Manifest::frozen();
    let expected_cells = matrix_cells(&manifest)?;
    let expected_slots = expected_slots(&manifest)?;
    if plan.schema_version != 1
        || plan.kind != CAMPAIGN_PLAN_KIND
        || plan.storage_engine != STORAGE_ENGINE
        || plan.baseline_label != "engine-only"
        || plan.layout_identity != "rd-013-existing-layout-record-codec-degree-stat-index"
        || plan.writer_identity != "single-redb-writer"
        || plan.coalescer_identity != "adr-087-bounded-shared-transaction-only"
        || plan.publication_purpose != "engine_only_baseline"
        || plan.required_repetitions != 3
        || plan.schedule_version != 1
        || plan.device_name != "nvme1n1"
        || plan.redb_cache_bytes != APPROVED_CACHE_BYTES
        || plan.manifest_sha256 != manifest_digest(&manifest)?
        || plan.oracle_sha256 != FROZEN_FULL_MATRIX_ORACLE_SHA256
        || validate_runner_identity(&plan.runner).is_err()
        || plan.slots != expected_slots
        || !crate::provenance::is_sha256(&plan.initial_preflight_sha256)
    {
        return Err("campaign plan identity or constants drifted".into());
    }
    validate_safe_id(&plan.campaign_id)?;
    if plan.operator.is_empty()
        || plan.operator.len() > 256
        || plan.operator.contains(['\n', '\r', '\0'])
        || plan.repository != Path::new("/bench/grax")
        || plan.runner_executable != Path::new(RELEASE_RUNNER)
        || plan.artifact_dir.canonicalize().ok().as_deref() != Some(plan.artifact_dir.as_path())
        || plan.database_dir.canonicalize().ok().as_deref() != Some(plan.database_dir.as_path())
        || !plan.database_dir.starts_with("/bench")
    {
        return Err("campaign plan paths or operator are invalid".into());
    }
    let mut counts = BTreeMap::<MatrixCell, u32>::new();
    for (index, slot) in plan.slots.iter().enumerate() {
        if slot.block.growth_edges() != slot.coordinate.growth_edges
            || slot.repetition == 0
            || slot.repetition > 3
            || slot.planned_position == 0
            || slot.planned_position > 96
            || slot.block.number() != u32::try_from(index / 96 + 1).unwrap()
        {
            return Err("campaign slot order or coordinate is invalid".into());
        }
        *counts.entry(slot.coordinate.clone()).or_default() += 1;
    }
    if counts.len() != 128
        || expected_cells
            .iter()
            .any(|cell| counts.get(cell) != Some(&3))
    {
        return Err("campaign does not contain exactly three slots for every matrix cell".into());
    }
    Ok(())
}

fn expected_slots(manifest: &Manifest) -> Result<Vec<CampaignSlot>, String> {
    let canonical = matrix_cells(manifest)?;
    let mut slots = Vec::with_capacity(384);
    for block in BLOCKS {
        let cells = canonical
            .iter()
            .filter(|cell| cell.growth_edges == block.growth_edges())
            .cloned()
            .collect::<Vec<_>>();
        if cells.len() != 32 {
            return Err("frozen matrix block does not contain 32 cells".into());
        }
        let mut position = 0u32;
        for repetition in 1..=REQUIRED_REPETITIONS {
            let values = if repetition == 2 {
                cells.iter().rev().cloned().collect::<Vec<_>>()
            } else {
                cells.clone()
            };
            for (cell_index, coordinate) in values.into_iter().enumerate() {
                position += 1;
                slots.push(CampaignSlot {
                    slot_id: format!("b{}-r{}-c{:02}", block.number(), repetition, cell_index + 1),
                    block,
                    repetition,
                    planned_position: position,
                    coordinate,
                });
            }
        }
    }
    Ok(slots)
}

pub fn initialize_campaign(plan: &CampaignPlan) -> Result<ArtifactIdentity, String> {
    verify_campaign_plan(plan)?;
    let mut found_initial = false;
    for entry in std::fs::read_dir(&plan.artifact_dir)
        .map_err(|error| format!("artifact directory cannot be read: {error}"))?
    {
        let path = entry
            .map_err(|error| format!("artifact enumeration failed: {error}"))?
            .path();
        let name = path
            .file_name()
            .and_then(|name| name.to_str())
            .ok_or_else(|| "artifact filename is not UTF-8".to_string())?;
        if name.starts_with(&format!("{}-", crate::preflight::PREFLIGHT_KIND)) {
            let (record, id) = read_verified_artifact::<crate::HostPreflightRecord>(&path)?;
            validate_preflight_record(&record).map_err(|reasons| {
                format!(
                    "initial directory preflight is invalid: {}",
                    reasons.join(",")
                )
            })?;
            found_initial |= id.sha256 == plan.initial_preflight_sha256;
        } else if name.starts_with(&format!("{}-", crate::preflight::PREFLIGHT_FAILURE_KIND)) {
            let _: (crate::HostPreflightFailure, _) = read_verified_artifact(&path)?;
        } else {
            return Err("artifact directory is nonempty and campaign-incompatible".into());
        }
    }
    if !found_initial {
        return Err("campaign initial preflight is absent from its artifact directory".into());
    }
    publish_new(&plan.artifact_dir, plan)
}

pub fn load_campaign_state(
    plan: &CampaignPlan,
    plan_sha256: &str,
) -> Result<CampaignState, String> {
    verify_campaign_plan(plan)?;
    let mut state = CampaignState::default();
    let mut names = std::fs::read_dir(&plan.artifact_dir)
        .map_err(|error| format!("artifact directory cannot be read: {error}"))?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|error| format!("artifact enumeration failed: {error}"))?;
    names.sort_by_key(|entry| entry.file_name());
    for entry in names {
        let path = entry.path();
        let file_type = entry
            .file_type()
            .map_err(|error| format!("artifact entry cannot be inspected: {error}"))?;
        if !file_type.is_file() || file_type.is_symlink() {
            return Err("campaign artifact directory contains a non-regular entry".into());
        }
        let Some(name) = path.file_name().and_then(|name| name.to_str()) else {
            return Err("artifact filename is not UTF-8".into());
        };
        if name.starts_with(&format!("{ATTEMPT_STARTED_KIND}-")) {
            let (event, id) = read_verified_artifact::<AttemptStarted>(&path)?;
            require_plan(&event.campaign_plan_sha256, plan_sha256)?;
            if state
                .starts
                .insert(id.sha256.clone(), (event, id))
                .is_some()
            {
                return Err("duplicate attempt-start digest".into());
            }
        } else if name.starts_with(&format!("{ATTEMPT_TERMINAL_KIND}-")) {
            let (event, id) = read_verified_artifact::<AttemptTerminal>(&path)?;
            require_plan(&event.campaign_plan_sha256, plan_sha256)?;
            if state
                .terminals
                .insert(event.started_sha256.clone(), (event, id))
                .is_some()
            {
                return Err("conflicting terminal for one start".into());
            }
        } else if name.starts_with(&format!("{WORKER_RECEIPT_KIND}-")) {
            let (event, id) = read_verified_artifact::<WorkerReceipt>(&path)?;
            require_plan(&event.campaign_plan_sha256, plan_sha256)?;
            if state
                .receipts
                .insert(event.started_sha256.clone(), (event, id))
                .is_some()
            {
                return Err("conflicting worker receipt for one start".into());
            }
        } else if name.starts_with(&format!("{DATABASE_CLEANUP_KIND}-")) {
            let (event, id) = read_verified_artifact::<DatabaseCleanup>(&path)?;
            require_plan(&event.campaign_plan_sha256, plan_sha256)?;
            if state
                .cleanups
                .insert(event.terminal_sha256.clone(), (event, id))
                .is_some()
            {
                return Err("conflicting cleanup for one terminal".into());
            }
        } else if name.starts_with(&format!("{CELL_COMPLETE_KIND}-")) {
            let (event, id) = read_verified_artifact::<CellComplete>(&path)?;
            require_plan(&event.campaign_plan_sha256, plan_sha256)?;
            if state
                .cells
                .insert(event.coordinate.clone(), (event, id))
                .is_some()
            {
                return Err("conflicting cell-complete record".into());
            }
        } else if name.starts_with(&format!("{BLOCK_COMPLETE_KIND}-")) {
            let (event, id) = read_verified_artifact::<BlockComplete>(&path)?;
            require_plan(&event.campaign_plan_sha256, plan_sha256)?;
            if state.blocks.insert(event.block, (event, id)).is_some() {
                return Err("conflicting block-complete record".into());
            }
        } else if name.starts_with(&format!("{CAMPAIGN_COMPLETE_KIND}-")) {
            let (event, id) = read_verified_artifact::<CampaignComplete>(&path)?;
            require_plan(&event.campaign_plan_sha256, plan_sha256)?;
            if state.complete.replace((event, id)).is_some() {
                return Err("multiple campaign-complete records".into());
            }
        } else if name.starts_with(&format!("{CAMPAIGN_PLAN_KIND}-")) {
            let (other, id) = read_verified_artifact::<CampaignPlan>(&path)?;
            if id.sha256 != plan_sha256 || other != *plan {
                return Err("artifact directory contains another campaign plan".into());
            }
        } else if name.starts_with(&format!("{}-", crate::artifact::RAW_KIND)) {
            let (document, id) = read_verified_artifact::<RawAttempt>(&path)?;
            if state.raw_attempts.insert(id.sha256, document).is_some() {
                return Err("duplicate raw attempt artifact".into());
            }
        } else if name.starts_with(&format!("{}-", crate::artifact::ADMISSION_KIND)) {
            let (document, id) = read_verified_artifact::<AdmissionDecision>(&path)?;
            if state.admissions.insert(id.sha256, document).is_some() {
                return Err("duplicate admission artifact".into());
            }
        } else if name.starts_with(&format!("{}-", crate::artifact::SUMMARY_KIND)) {
            let (document, id) = read_verified_artifact::<crate::CellSummary>(&path)?;
            if state.summaries.insert(id.sha256, document).is_some() {
                return Err("duplicate summary artifact".into());
            }
        } else if name.starts_with(&format!("{}-", crate::preflight::PREFLIGHT_FAILURE_KIND)) {
            let (document, id) = read_verified_artifact::<crate::HostPreflightFailure>(&path)?;
            if state
                .preflight_failures
                .insert(id.sha256, document)
                .is_some()
            {
                return Err("duplicate preflight failure artifact".into());
            }
        } else if name.starts_with(&format!("{}-", crate::preflight::PREFLIGHT_KIND)) {
            let (document, id) = read_verified_artifact::<crate::HostPreflightRecord>(&path)?;
            if state.preflights.insert(id.sha256, document).is_some() {
                return Err("duplicate host preflight artifact".into());
            }
        } else if name.starts_with(&format!("{}-", crate::artifact::PUBLICATION_KIND)) {
            let (document, id) = read_verified_artifact::<crate::BaselinePublication>(&path)?;
            if state.publication.replace((document, id)).is_some() {
                return Err("multiple baseline publications exist".into());
            }
        } else {
            return Err(format!("unknown campaign artifact {name:?}"));
        }
    }
    verify_campaign_state(plan, plan_sha256, &state)?;
    Ok(state)
}

pub fn verify_campaign_state(
    plan: &CampaignPlan,
    plan_sha256: &str,
    state: &CampaignState,
) -> Result<(), String> {
    verify_campaign_plan(plan)?;
    if content_sha256(&canonical_bytes(plan)?) != plan_sha256 {
        return Err("campaign state was checked against the wrong plan digest".into());
    }
    let slot_ids = plan
        .slots
        .iter()
        .map(|slot| slot.slot_id.as_str())
        .collect::<BTreeSet<_>>();
    let mut attempts = BTreeSet::new();
    let mut db_paths = BTreeSet::new();
    let mut sequences = BTreeSet::new();
    let mut accepted_slots = BTreeSet::new();
    let initial_preflight = state
        .preflights
        .get(&plan.initial_preflight_sha256)
        .ok_or_else(|| "campaign initial preflight artifact is missing".to_string())?;
    validate_preflight_record(initial_preflight).map_err(|reasons| {
        format!(
            "campaign initial preflight is invalid: {}",
            reasons.join(",")
        )
    })?;
    for preflight in state.preflights.values() {
        validate_preflight_record(preflight)
            .map_err(|reasons| format!("campaign preflight is invalid: {}", reasons.join(",")))?;
        if preflight.repository_revision != plan.runner.producing_revision
            || preflight.operator != plan.operator
        {
            return Err("campaign preflight does not match runner revision or operator".into());
        }
    }
    for failure in state.preflight_failures.values() {
        if failure.schema_version != 1
            || failure.kind != crate::preflight::PREFLIGHT_FAILURE_KIND
            || failure.outcome != crate::PreflightOutcome::NotAuthoritative
            || failure.diagnostic.is_empty()
        {
            return Err("preflight failure artifact is malformed".into());
        }
    }
    for (raw_sha, raw) in &state.raw_attempts {
        crate::artifact::validate_raw_document(raw)?;
        let matching_starts = state
            .starts
            .values()
            .filter(|(start, _)| start.provenance == raw.provenance)
            .count();
        if matching_starts != 1 || content_sha256(&canonical_bytes(raw)?) != *raw_sha {
            return Err("raw attempt is not bound to exactly one campaign start".into());
        }
    }
    for admission in state.admissions.values() {
        crate::artifact::validate_admission_document(admission)?;
        let raw_path = path_for(
            &plan.artifact_dir,
            crate::artifact::RAW_KIND,
            &admission.raw_sha256,
        );
        let (recomputed, _) = admit_raw(&raw_path)?;
        if &recomputed != admission {
            return Err("admission is orphaned or differs from its raw attempt".into());
        }
    }
    for (start_sha, (start, _)) in &state.starts {
        let slot = plan
            .slots
            .iter()
            .find(|slot| slot.slot_id == start.slot_id)
            .ok_or_else(|| "attempt start has no exact campaign slot".to_string())?;
        let request = &start.provenance.request;
        let preflight_path = path_for(
            &plan.artifact_dir,
            crate::preflight::PREFLIGHT_KIND,
            &start.preflight_sha256,
        );
        let (preflight, _) = read_verified_artifact::<crate::HostPreflightRecord>(&preflight_path)?;
        validate_preflight_record(&preflight)
            .map_err(|reasons| format!("attempt preflight is invalid: {}", reasons.join(",")))?;
        let expected_child_tail = [
            "__campaign-worker".to_string(),
            "--plan".to_string(),
            path_for(&plan.artifact_dir, CAMPAIGN_PLAN_KIND, plan_sha256)
                .display()
                .to_string(),
            "--attempt-id".to_string(),
            start.attempt_id.clone(),
        ];
        if start.schema_version != 1
            || start.kind != ATTEMPT_STARTED_KIND
            || start.storage_engine != STORAGE_ENGINE
            || !slot_ids.contains(start.slot_id.as_str())
            || start.provenance_sha256 != content_sha256(&canonical_bytes(&start.provenance)?)
            || start.provenance.attempt_id != start.attempt_id
            || start.provenance.request.database_path != start.database_path
            || start.provenance.runner != plan.runner
            || start.provenance.campaign_preflight_sha256.as_deref()
                != Some(start.preflight_sha256.as_str())
            || start.provenance.child_argv.len() != 6
            || Path::new(&start.provenance.child_argv[0]) != plan.runner_executable
            || start.provenance.child_argv[1..] != expected_child_tail
            || request.database_path != start.database_path
            || request.payload != slot.coordinate.payload
            || request.sync != slot.coordinate.sync
            || request.growth_edges != slot.coordinate.growth_edges
            || request.regime != slot.coordinate.regime
            || request.grouping_setting != slot.coordinate.grouping_setting
            || request.edge_count != slot.coordinate.total_edges
            || request.cache_bytes != plan.redb_cache_bytes
            || request.device_name != plan.device_name
            || request.delete_after_verify
            || start.provenance.order.schedule_version != plan.schedule_version
            || start.provenance.order.repetition != slot.repetition
            || start.provenance.order.planned_block != slot.block.number()
            || start.provenance.order.planned_position != slot.planned_position
            || !attempts.insert(start.attempt_id.clone())
            || !db_paths.insert(start.database_path.clone())
            || !sequences.insert(start.provenance.order.actual_sequence)
        {
            return Err("attempt-start identity, provenance, or uniqueness is invalid".into());
        }
        let expected_parent = plan.database_dir.as_path();
        if start.database_path.parent() != Some(expected_parent)
            || start.database_path.extension().and_then(|v| v.to_str()) != Some("redb")
        {
            return Err("attempt database path escaped the campaign directory".into());
        }
        if let Some((receipt, receipt_id)) = state.receipts.get(start_sha) {
            validate_receipt(
                plan,
                plan_sha256,
                start_sha,
                start,
                receipt,
                receipt_id,
                state,
            )?;
        }
        if let Some((terminal, terminal_id)) = state.terminals.get(start_sha) {
            if terminal.schema_version != 1
                || terminal.kind != ATTEMPT_TERMINAL_KIND
                || terminal.storage_engine != STORAGE_ENGINE
                || terminal.started_sha256 != *start_sha
                || terminal.worker_receipt_sha256.as_deref()
                    != state
                        .receipts
                        .get(start_sha)
                        .map(|(_, id)| id.sha256.as_str())
                || terminal.database_existed_before_cleanup
                    != terminal.database_size_bytes_before_cleanup.is_some()
                || terminal.database_existed_before_cleanup
                    != terminal.database_device_before_cleanup.is_some()
                || terminal.database_existed_before_cleanup
                    != terminal.database_inode_before_cleanup.is_some()
                || (terminal.status == AdmissionStatus::Accepted
                    && !terminal.database_existed_before_cleanup)
            {
                return Err("attempt terminal shape is invalid".into());
            }
            if let Some((receipt, receipt_id)) = state.receipts.get(start_sha) {
                let trusted_shape = terminal.worker_receipt_trusted
                    && receipt.raw_sha256 == terminal.raw_sha256
                    && terminal.untrusted_raw_sha256.is_empty()
                    && terminal.untrusted_admission_sha256.is_empty();
                let interrupted_shape = !terminal.worker_receipt_trusted
                    && terminal.status == AdmissionStatus::Inconclusive
                    && terminal.untrusted_raw_sha256.contains(&receipt.raw_sha256)
                    && terminal.raw_sha256 != receipt.raw_sha256;
                if receipt_id.sha256 != terminal.worker_receipt_sha256.as_deref().unwrap_or("")
                    || !(trusted_shape || interrupted_shape)
                {
                    return Err("worker receipt or trusted terminal linkage is invalid".into());
                }
            } else if terminal.worker_receipt_trusted {
                return Err("an attempt without a worker receipt cannot be trusted".into());
            }
            let raw = path_for(
                &plan.artifact_dir,
                crate::artifact::RAW_KIND,
                &terminal.raw_sha256,
            );
            let admission = path_for(
                &plan.artifact_dir,
                crate::artifact::ADMISSION_KIND,
                &terminal.admission_sha256,
            );
            let (raw_doc, raw_id) = read_verified_artifact::<RawAttempt>(&raw)?;
            let (decision, admission_id) = read_verified_artifact::<AdmissionDecision>(&admission)?;
            let (recomputed, _) = admit_raw(&raw)?;
            if raw_id.sha256 != terminal.raw_sha256
                || admission_id.sha256 != terminal.admission_sha256
                || raw_doc.provenance.attempt_id != start.attempt_id
                || raw_doc.provenance != start.provenance
                || decision != recomputed
                || decision.status != terminal.status
            {
                return Err("terminal raw/admission reference is invalid".into());
            }
            if !state.receipts.contains_key(start_sha)
                && terminal.status != AdmissionStatus::Inconclusive
                && !matches!(
                    raw_doc.outcome,
                    AttemptOutcome::Rejected {
                        stage: FailureStage::ColdCache,
                        ..
                    }
                )
            {
                return Err(
                    "a receipt-free attempt must be an unknown completion or cold-cache rejection"
                        .into(),
                );
            }
            if terminal.status == AdmissionStatus::Accepted
                && !accepted_slots.insert(start.slot_id.clone())
            {
                return Err("one required slot has multiple accepted attempts".into());
            }
            if let Some((cleanup, _)) = state.cleanups.get(&terminal_id.sha256) {
                if cleanup.schema_version != 1
                    || cleanup.kind != DATABASE_CLEANUP_KIND
                    || cleanup.storage_engine != STORAGE_ENGINE
                    || cleanup.database_path != start.database_path
                    || !cleanup.removed
                    || !path_is_absent(&cleanup.database_path)?
                    || (cleanup.existed_before_cleanup != cleanup.size_bytes.is_some())
                    || (cleanup.existed_before_cleanup != cleanup.device.is_some())
                    || (cleanup.existed_before_cleanup != cleanup.inode.is_some())
                    || cleanup.existed_before_cleanup != terminal.database_existed_before_cleanup
                    || cleanup.size_bytes != terminal.database_size_bytes_before_cleanup
                    || cleanup.device != terminal.database_device_before_cleanup
                    || cleanup.inode != terminal.database_inode_before_cleanup
                {
                    return Err("database cleanup record is invalid".into());
                }
            }
        }
    }
    if state
        .terminals
        .keys()
        .any(|start| !state.starts.contains_key(start))
        || state.cleanups.keys().any(|terminal| {
            !state
                .terminals
                .values()
                .any(|(_, id)| &id.sha256 == terminal)
        })
        || state
            .receipts
            .keys()
            .any(|start| !state.starts.contains_key(start))
    {
        return Err("orphaned terminal or cleanup event".into());
    }
    if sequences
        != (1..=u32::try_from(state.starts.len()).map_err(|_| "sequence count overflow")?)
            .collect::<BTreeSet<_>>()
    {
        return Err("campaign actual sequences are not unique and contiguous".into());
    }
    for slot in &plan.slots {
        let mut starts = state
            .starts
            .values()
            .filter(|(start, _)| start.slot_id == slot.slot_id)
            .map(|(start, _)| start)
            .collect::<Vec<_>>();
        starts.sort_by_key(|start| start.retry_ordinal);
        for (index, start) in starts.iter().enumerate() {
            let expected_retry = u32::try_from(index + 1).map_err(|_| "retry count overflow")?;
            if start.retry_ordinal != expected_retry
                || start.attempt_id
                    != format!(
                        "{}-{}-a{:03}",
                        plan.campaign_id, slot.slot_id, expected_retry
                    )
            {
                return Err("campaign retry ordinals or attempt IDs are not canonical".into());
            }
        }
    }
    for (coordinate, (cell, _)) in &state.cells {
        if cell.schema_version != 1
            || cell.kind != CELL_COMPLETE_KIND
            || cell.storage_engine != STORAGE_ENGINE
            || &cell.coordinate != coordinate
            || cell.accepted.len() != 3
            || cell
                .accepted
                .iter()
                .map(|pair| pair.repetition)
                .collect::<Vec<_>>()
                != [1, 2, 3]
        {
            return Err("cell-complete record is invalid".into());
        }
        for pair in &cell.accepted {
            let matching = state
                .terminals
                .iter()
                .find(|(_, (terminal, _))| {
                    terminal.status == AdmissionStatus::Accepted
                        && terminal.raw_sha256 == pair.raw_sha256
                        && terminal.admission_sha256 == pair.admission_sha256
                })
                .ok_or_else(|| "cell references a nonaccepted campaign attempt".to_string())?;
            let (start, _) = state
                .starts
                .get(matching.0)
                .ok_or_else(|| "accepted cell terminal has no start".to_string())?;
            let slot = plan
                .slots
                .iter()
                .find(|slot| slot.slot_id == start.slot_id)
                .ok_or_else(|| "accepted cell attempt has no required slot".to_string())?;
            if slot.coordinate != *coordinate
                || slot.repetition != pair.repetition
                || !state.cleanups.contains_key(&matching.1 .1.sha256)
            {
                return Err("cell accepted pair does not match its slot or cleanup".into());
            }
        }
        let pairs = pair_paths(&plan.artifact_dir, &cell.accepted);
        let summary_path = path_for(
            &plan.artifact_dir,
            crate::artifact::SUMMARY_KIND,
            &cell.summary_sha256,
        );
        let (summary, _) = read_verified_artifact::<crate::CellSummary>(&summary_path)?;
        if summary.coordinate != *coordinate {
            return Err("cell summary coordinate differs from cell-complete coordinate".into());
        }
        verify_summary(&summary_path, &pairs)?;
    }
    for block in BLOCKS {
        if let Some((record, _)) = state.blocks.get(&block) {
            let expected = state
                .cells
                .iter()
                .filter(|(cell, _)| cell.growth_edges == block.growth_edges())
                .map(|(_, (_, id))| id.sha256.clone())
                .collect::<BTreeSet<_>>();
            if record.schema_version != 1
                || record.kind != BLOCK_COMPLETE_KIND
                || record.storage_engine != STORAGE_ENGINE
                || record.accepted_attempt_count != 96
                || expected.len() != 32
                || record.cell_complete_sha256.len() != 32
                || record
                    .cell_complete_sha256
                    .iter()
                    .cloned()
                    .collect::<BTreeSet<_>>()
                    != expected
            {
                return Err("block-complete record is invalid".into());
            }
        }
    }
    for (index, block) in BLOCKS.iter().enumerate() {
        if state.blocks.contains_key(block)
            && BLOCKS[..index]
                .iter()
                .any(|prior| !state.blocks.contains_key(prior))
        {
            return Err("campaign block completion skipped an earlier block".into());
        }
    }
    if let Some((complete, _)) = &state.complete {
        validate_closure_inventory(plan, &resolve_closure_inventory(state)?, Some(complete))?;
        let expected_blocks = state
            .blocks
            .values()
            .map(|(_, id)| id.sha256.clone())
            .collect::<BTreeSet<_>>();
        let expected_summaries = state
            .cells
            .values()
            .map(|(cell, _)| cell.summary_sha256.clone())
            .collect::<BTreeSet<_>>();
        let publication_path = path_for(
            &plan.artifact_dir,
            crate::artifact::PUBLICATION_KIND,
            &complete.publication_sha256,
        );
        let mut summary_paths = expected_summaries
            .iter()
            .map(|sha| path_for(&plan.artifact_dir, crate::artifact::SUMMARY_KIND, sha))
            .collect::<Vec<_>>();
        summary_paths.sort();
        let sorted = |values: Vec<String>| {
            let mut values = values;
            values.sort();
            values
        };
        let failure_count = state
            .terminals
            .values()
            .filter(|(terminal, _)| terminal.status != AdmissionStatus::Accepted)
            .count();
        let referenced_raw = state
            .terminals
            .values()
            .flat_map(|(terminal, _)| {
                std::iter::once(terminal.raw_sha256.clone())
                    .chain(terminal.untrusted_raw_sha256.clone())
            })
            .collect::<BTreeSet<_>>();
        let referenced_admissions = state
            .terminals
            .values()
            .flat_map(|(terminal, _)| {
                std::iter::once(terminal.admission_sha256.clone())
                    .chain(terminal.untrusted_admission_sha256.clone())
            })
            .collect::<BTreeSet<_>>();
        let referenced_preflights = std::iter::once(plan.initial_preflight_sha256.clone())
            .chain(
                state
                    .starts
                    .values()
                    .map(|(start, _)| start.preflight_sha256.clone()),
            )
            .collect::<BTreeSet<_>>();
        if complete.schema_version != 1
            || complete.kind != CAMPAIGN_COMPLETE_KIND
            || complete.storage_engine != STORAGE_ENGINE
            || complete.purpose != "engine_only_baseline"
            || complete.accepted_attempt_count != 384
            || complete.rejected_or_inconclusive_count
                != u32::try_from(failure_count).map_err(|_| "failure count overflow")?
            || complete.summary_sha256.len() != 128
            || complete.block_complete_sha256.len() != 4
            || state.blocks.len() != 4
            || state.cells.len() != 128
            || complete
                .block_complete_sha256
                .iter()
                .cloned()
                .collect::<BTreeSet<_>>()
                != expected_blocks
            || complete
                .summary_sha256
                .iter()
                .cloned()
                .collect::<BTreeSet<_>>()
                != expected_summaries
            || state.starts.len() != state.terminals.len()
            || state.terminals.len() != state.cleanups.len()
            || complete.preflight_sha256 != sorted(state.preflights.keys().cloned().collect())
            || complete.failed_preflight_sha256
                != sorted(state.preflight_failures.keys().cloned().collect())
            || complete.attempt_started_sha256 != sorted(state.starts.keys().cloned().collect())
            || complete.worker_receipt_sha256
                != sorted(
                    state
                        .receipts
                        .values()
                        .map(|(_, id)| id.sha256.clone())
                        .collect(),
                )
            || complete.attempt_terminal_sha256
                != sorted(
                    state
                        .terminals
                        .values()
                        .map(|(_, id)| id.sha256.clone())
                        .collect(),
                )
            || complete.database_cleanup_sha256
                != sorted(
                    state
                        .cleanups
                        .values()
                        .map(|(_, id)| id.sha256.clone())
                        .collect(),
                )
            || complete.raw_sha256 != sorted(state.raw_attempts.keys().cloned().collect())
            || complete.admission_sha256 != sorted(state.admissions.keys().cloned().collect())
            || referenced_raw != state.raw_attempts.keys().cloned().collect()
            || referenced_admissions != state.admissions.keys().cloned().collect()
            || referenced_preflights != state.preflights.keys().cloned().collect()
            || state.summaries.keys().cloned().collect::<BTreeSet<_>>() != expected_summaries
            || state.publication.as_ref().map(|(_, id)| id.sha256.as_str())
                != Some(complete.publication_sha256.as_str())
        {
            return Err("campaign-complete record is invalid".into());
        }
        verify_baseline_publication(&publication_path, &summary_paths)?;
    }
    Ok(())
}

fn validate_receipt(
    plan: &CampaignPlan,
    plan_sha256: &str,
    start_sha256: &str,
    start: &AttemptStarted,
    receipt: &WorkerReceipt,
    receipt_id: &ArtifactIdentity,
    state: &CampaignState,
) -> Result<(), String> {
    let raw = state
        .raw_attempts
        .get(&receipt.raw_sha256)
        .ok_or_else(|| "worker receipt raw artifact is missing".to_string())?;
    if receipt.schema_version != 1
        || receipt.kind != WORKER_RECEIPT_KIND
        || receipt.storage_engine != STORAGE_ENGINE
        || receipt.campaign_plan_sha256 != plan_sha256
        || receipt.started_sha256 != start_sha256
        || !crate::provenance::is_sha256(&receipt.raw_sha256)
        || !crate::provenance::is_sha256(&receipt_id.sha256)
        || raw.provenance != start.provenance
        || raw.provenance.runner != plan.runner
        || content_sha256(&canonical_bytes(raw)?) != receipt.raw_sha256
    {
        return Err("worker receipt identity or raw binding is invalid".into());
    }
    Ok(())
}

pub fn status_report(plan_path: &Path) -> Result<CampaignStatus, String> {
    let (plan, plan_id) = read_verified_artifact::<CampaignPlan>(plan_path)?;
    let state = load_campaign_state(&plan, &plan_id.sha256)?;
    let accepted = state
        .terminals
        .values()
        .filter(|(terminal, _)| terminal.status == AdmissionStatus::Accepted)
        .count();
    let failed = state.terminals.len().saturating_sub(accepted);
    let accepted_slots = accepted_by_slot(&state);
    let mut blocks = Vec::new();
    for block in BLOCKS {
        let slot_ids = plan
            .slots
            .iter()
            .filter(|slot| slot.block == block)
            .map(|slot| slot.slot_id.as_str())
            .collect::<BTreeSet<_>>();
        let block_accepted = slot_ids
            .iter()
            .filter(|slot| accepted_slots.contains_key(**slot))
            .count();
        let block_failed = state
            .terminals
            .iter()
            .filter(|(start_sha, (terminal, _))| {
                terminal.status != AdmissionStatus::Accepted
                    && state
                        .starts
                        .get(*start_sha)
                        .is_some_and(|(start, _)| slot_ids.contains(start.slot_id.as_str()))
            })
            .count();
        let retries = state
            .starts
            .values()
            .filter(|(start, _)| {
                slot_ids.contains(start.slot_id.as_str()) && start.retry_ordinal > 1
            })
            .count();
        blocks.push(CampaignBlockStatus {
            block,
            required_slots: 96,
            accepted_slots: u32::try_from(block_accepted)
                .map_err(|_| "count overflow".to_string())?,
            missing_slots: u32::try_from(96usize.saturating_sub(block_accepted))
                .map_err(|_| "count overflow".to_string())?,
            failed_attempts: u32::try_from(block_failed)
                .map_err(|_| "count overflow".to_string())?,
            retries_started: u32::try_from(retries).map_err(|_| "count overflow".to_string())?,
            complete: state.blocks.contains_key(&block),
        });
    }
    Ok(CampaignStatus {
        required_slots: 384,
        accepted_slots: u32::try_from(accepted).map_err(|_| "count overflow".to_string())?,
        failed_attempts: u32::try_from(failed).map_err(|_| "count overflow".to_string())?,
        unresolved_starts: u32::try_from(
            state
                .starts
                .keys()
                .filter(|sha| !state.terminals.contains_key(*sha))
                .count(),
        )
        .map_err(|_| "count overflow".to_string())?,
        pending_cleanups: u32::try_from(
            state
                .terminals
                .values()
                .filter(|(_, id)| !state.cleanups.contains_key(&id.sha256))
                .count(),
        )
        .map_err(|_| "count overflow".to_string())?,
        complete_cells: u32::try_from(state.cells.len())
            .map_err(|_| "count overflow".to_string())?,
        complete_blocks: u32::try_from(state.blocks.len())
            .map_err(|_| "count overflow".to_string())?,
        finalized: state.complete.is_some(),
        blocks,
    })
}

pub fn run_campaign(
    plan_path: &Path,
    through: Option<CampaignBlock>,
) -> Result<CampaignStatus, String> {
    let (plan, plan_id) = read_verified_artifact::<CampaignPlan>(plan_path)?;
    verify_live_runner(&plan)?;
    capture_and_publish_preflight(&plan.operator, &plan.repository, &plan.artifact_dir)?;
    reconcile(&plan, &plan_id.sha256)?;
    let state = load_campaign_state(&plan, &plan_id.sha256)?;
    let next = BLOCKS
        .iter()
        .copied()
        .find(|block| !state.blocks.contains_key(block));
    let target = through
        .or(next)
        .ok_or_else(|| "all campaign blocks are already complete".to_string())?;
    for block in BLOCKS {
        if block > target {
            break;
        }
        let state = load_campaign_state(&plan, &plan_id.sha256)?;
        if state.blocks.contains_key(&block) {
            continue;
        }
        if BLOCKS
            .iter()
            .copied()
            .filter(|prior| *prior < block)
            .any(|prior| !state.blocks.contains_key(&prior))
        {
            return Err("cannot skip an incomplete earlier campaign block".into());
        }
        run_block(&plan, &plan_id.sha256, block)?;
    }
    status_report(plan_path)
}

fn run_block(plan: &CampaignPlan, plan_sha: &str, block: CampaignBlock) -> Result<(), String> {
    loop {
        let state = load_campaign_state(plan, plan_sha)?;
        let accepted = accepted_by_slot(&state);
        let missing = plan
            .slots
            .iter()
            .filter(|slot| slot.block == block && !accepted.contains_key(&slot.slot_id))
            .cloned()
            .collect::<Vec<_>>();
        if missing.is_empty() {
            complete_cells_and_block(plan, plan_sha, block)?;
            return Ok(());
        }
        for slot in missing {
            execute_slot(plan, plan_sha, &slot)?;
        }
    }
}

fn execute_slot(plan: &CampaignPlan, plan_sha: &str, slot: &CampaignSlot) -> Result<(), String> {
    execute_slot_with(plan, plan_sha, slot, &mut ProductionRuntime)
}

fn execute_slot_with(
    plan: &CampaignPlan,
    plan_sha: &str,
    slot: &CampaignSlot,
    runtime: &mut dyn CampaignRuntime,
) -> Result<(), String> {
    let (started, started_id) = begin_attempt(plan, plan_sha, slot, runtime)?;
    let executable = plan.runner_executable.clone();
    if started.provenance.cold_cache.outcome == ColdCacheOutcome::Failed {
        let raw = record_attempt_with_provenance(&plan.artifact_dir, started.provenance.clone())?;
        finish_attempt(
            plan,
            plan_sha,
            &started,
            &started_id,
            &raw.path,
            None,
            false,
            Vec::new(),
            Vec::new(),
        )?;
        return Ok(());
    }
    let worker_arguments = started.provenance.child_argv[1..].to_vec();
    let status = match runtime.execute(&executable, &worker_arguments) {
        Ok(status) => status,
        Err(error) => {
            finish_unknown_attempt(
                plan,
                plan_sha,
                &started,
                &started_id,
                format!("campaign worker launch failed: {error}"),
                None,
            )?;
            return Ok(());
        }
    };
    resolve_worker_exit(plan, plan_sha, &started, &started_id, status)
}

fn begin_attempt(
    plan: &CampaignPlan,
    plan_sha: &str,
    slot: &CampaignSlot,
    runtime: &mut dyn CampaignRuntime,
) -> Result<(AttemptStarted, ArtifactIdentity), String> {
    let state = load_campaign_state(plan, plan_sha)?;
    let retry = u32::try_from(
        state
            .starts
            .values()
            .filter(|(start, _)| start.slot_id == slot.slot_id)
            .count()
            + 1,
    )
    .map_err(|_| "retry ordinal overflow".to_string())?;
    let sequence = state
        .starts
        .values()
        .map(|(start, _)| start.provenance.order.actual_sequence)
        .max()
        .unwrap_or(0)
        .checked_add(1)
        .ok_or_else(|| "actual sequence overflow".to_string())?;
    let preflight = runtime.preflight(plan)?;
    let resources = runtime.resources()?;
    let cold_cache = runtime.cold_cache()?;
    let attempt_id = format!("{}-{}-a{:03}", plan.campaign_id, slot.slot_id, retry);
    let database_path = plan.database_dir.join(format!("{attempt_id}.redb"));
    if !path_is_absent(&database_path)? {
        return Err("new attempt database path already exists".into());
    }
    let request = BoundedRunRequest {
        database_path: database_path.clone(),
        payload: slot.coordinate.payload,
        sync: slot.coordinate.sync,
        growth_edges: slot.coordinate.growth_edges,
        regime: slot.coordinate.regime,
        grouping_setting: slot.coordinate.grouping_setting,
        edge_count: slot.coordinate.total_edges,
        cache_bytes: plan.redb_cache_bytes,
        device_name: plan.device_name.clone(),
        delete_after_verify: false,
    };
    let plan_path = path_for(&plan.artifact_dir, CAMPAIGN_PLAN_KIND, plan_sha);
    let executable = plan.runner_executable.clone();
    let child_argv = vec![
        executable.display().to_string(),
        "__campaign-worker".into(),
        "--plan".into(),
        plan_path.display().to_string(),
        "--attempt-id".into(),
        attempt_id.clone(),
    ];
    let mut provenance = runtime.provenance(
        plan,
        &request,
        ProvenanceInputs {
            operator: plan.operator.clone(),
            attempt_id: attempt_id.clone(),
            host: preflight.record.capture.host_projection,
            resources,
            cold_cache,
            order: ExecutionOrder {
                schedule_version: plan.schedule_version,
                repetition: slot.repetition,
                planned_block: slot.block.number(),
                planned_position: slot.planned_position,
                actual_sequence: sequence,
            },
        },
    )?;
    provenance.campaign_preflight_sha256 = Some(preflight.artifact.sha256.clone());
    provenance.child_argv = child_argv;
    if provenance.runner != plan.runner {
        return Err("live runner identity changed after campaign initialization".into());
    }
    let started = AttemptStarted {
        schema_version: 1,
        kind: ATTEMPT_STARTED_KIND.into(),
        storage_engine: STORAGE_ENGINE.into(),
        campaign_plan_sha256: plan_sha.into(),
        slot_id: slot.slot_id.clone(),
        retry_ordinal: retry,
        attempt_id,
        database_path,
        preflight_sha256: preflight.artifact.sha256,
        provenance_sha256: content_sha256(&canonical_bytes(&provenance)?),
        provenance: provenance.clone(),
    };
    let started_id = publish_new(&plan.artifact_dir, &started)?;
    Ok((started, started_id))
}

fn resolve_worker_exit(
    plan: &CampaignPlan,
    plan_sha: &str,
    started: &AttemptStarted,
    started_id: &ArtifactIdentity,
    status: WorkerExit,
) -> Result<(), String> {
    let state = load_campaign_state(plan, plan_sha)?;
    if let Some((receipt, receipt_id)) = state.receipts.get(&started_id.sha256) {
        validate_receipt(
            plan,
            plan_sha,
            &started_id.sha256,
            &started,
            receipt,
            receipt_id,
            &state,
        )?;
        let raw_path = path_for(
            &plan.artifact_dir,
            crate::artifact::RAW_KIND,
            &receipt.raw_sha256,
        );
        if status.success {
            finish_attempt(
                plan,
                plan_sha,
                started,
                started_id,
                &raw_path,
                Some(receipt_id.sha256.clone()),
                true,
                Vec::new(),
                Vec::new(),
            )?;
        } else {
            finish_unknown_attempt(
                plan,
                plan_sha,
                &started,
                &started_id,
                format!(
                    "campaign worker exited with {} after writing a completion receipt",
                    status.description
                ),
                Some(receipt_id.sha256.clone()),
            )?;
        }
    } else {
        finish_unknown_attempt(
            plan,
            plan_sha,
            started,
            started_id,
            format!(
                "campaign worker exited with {} without a completion receipt",
                status.description
            ),
            None,
        )?;
    }
    Ok(())
}

pub fn execute_campaign_worker(
    plan_path: &Path,
    attempt_id: &str,
) -> Result<ArtifactIdentity, String> {
    let (plan, plan_id) = read_verified_artifact::<CampaignPlan>(plan_path)?;
    verify_campaign_plan(&plan)?;
    verify_live_runner(&plan)?;
    let state = load_campaign_state(&plan, &plan_id.sha256)?;
    let matching = state
        .starts
        .iter()
        .filter(|(_, (start, _))| start.attempt_id == attempt_id)
        .collect::<Vec<_>>();
    let [(started_sha, (started, started_id))] = matching.as_slice() else {
        return Err("campaign worker attempt id is absent or ambiguous".into());
    };
    if started.campaign_plan_sha256 != plan_id.sha256
        || started.provenance.runner != plan.runner
        || started.provenance_sha256 != content_sha256(&canonical_bytes(&started.provenance)?)
        || !path_is_absent(&started.database_path)?
    {
        return Err("campaign worker start contract is invalid".into());
    }
    if state.terminals.contains_key(*started_sha)
        || state.receipts.contains_key(*started_sha)
        || accepted_by_slot(&state).contains_key(&started.slot_id)
        || state
            .starts
            .iter()
            .filter(|(sha, (other, _))| {
                *sha != *started_sha
                    && other.slot_id == started.slot_id
                    && !state.terminals.contains_key(*sha)
            })
            .count()
            != 0
    {
        return Err("campaign worker start is resolved, duplicated, or out of schedule".into());
    }
    let raw = record_attempt_with_provenance(&plan.artifact_dir, started.provenance.clone())?;
    publish_new(
        &plan.artifact_dir,
        &WorkerReceipt {
            schema_version: 1,
            kind: WORKER_RECEIPT_KIND.into(),
            storage_engine: STORAGE_ENGINE.into(),
            campaign_plan_sha256: plan_id.sha256,
            started_sha256: started_id.sha256.clone(),
            raw_sha256: raw.sha256,
        },
    )
}

fn finish_attempt(
    plan: &CampaignPlan,
    plan_sha: &str,
    started: &AttemptStarted,
    started_id: &ArtifactIdentity,
    raw_path: &Path,
    worker_receipt_sha256: Option<String>,
    worker_receipt_trusted: bool,
    untrusted_raw_sha256: Vec<String>,
    untrusted_admission_sha256: Vec<String>,
) -> Result<(), String> {
    let (terminal, terminal_id) = checkpoint_attempt(
        plan,
        plan_sha,
        started,
        started_id,
        raw_path,
        worker_receipt_sha256,
        worker_receipt_trusted,
        untrusted_raw_sha256,
        untrusted_admission_sha256,
    )?;
    cleanup_database(
        plan,
        plan_sha,
        &terminal,
        &terminal_id,
        &started.database_path,
    )
}

fn checkpoint_attempt(
    plan: &CampaignPlan,
    plan_sha: &str,
    started: &AttemptStarted,
    started_id: &ArtifactIdentity,
    raw_path: &Path,
    worker_receipt_sha256: Option<String>,
    worker_receipt_trusted: bool,
    untrusted_raw_sha256: Vec<String>,
    untrusted_admission_sha256: Vec<String>,
) -> Result<(AttemptTerminal, ArtifactIdentity), String> {
    let (bound_raw, bound_raw_id) = read_verified_artifact::<RawAttempt>(raw_path)?;
    if bound_raw.provenance != started.provenance {
        return Err("attempt raw provenance does not match its durable start".into());
    }
    let (decision, raw_id) = admit_raw(raw_path)?;
    if raw_id.sha256 != bound_raw_id.sha256 {
        return Err("attempt raw changed before admission".into());
    }
    let admission_id = match find_admission_for_raw(&plan.artifact_dir, &raw_id.sha256)? {
        Some(identity) => identity,
        None => publish_admission(&plan.artifact_dir, raw_path)?,
    };
    let (reread_raw_document, reread_raw) = read_verified_artifact::<RawAttempt>(raw_path)?;
    let (reread_decision, reread_admission) =
        read_verified_artifact::<AdmissionDecision>(&admission_id.path)?;
    if reread_raw.sha256 != raw_id.sha256
        || reread_admission.sha256 != admission_id.sha256
        || reread_decision != decision
        || reread_raw_document.provenance != started.provenance
    {
        return Err("attempt artifacts changed before terminal checkpoint".into());
    }
    let database_metadata = match std::fs::symlink_metadata(&started.database_path) {
        Ok(metadata) if metadata.file_type().is_file() && !metadata.file_type().is_symlink() => {
            Some(metadata)
        }
        Ok(_) => {
            return Err("attempt database is not a regular file before terminal checkpoint".into())
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
        Err(error) => return Err(format!("attempt database cannot be inspected: {error}")),
    };
    if decision.status == AdmissionStatus::Accepted && database_metadata.is_none() {
        return Err("accepted attempt database disappeared before controller cleanup".into());
    }
    let terminal = AttemptTerminal {
        schema_version: 1,
        kind: ATTEMPT_TERMINAL_KIND.into(),
        storage_engine: STORAGE_ENGINE.into(),
        campaign_plan_sha256: plan_sha.into(),
        started_sha256: started_id.sha256.clone(),
        raw_sha256: raw_id.sha256,
        admission_sha256: admission_id.sha256,
        worker_receipt_sha256,
        worker_receipt_trusted,
        untrusted_raw_sha256,
        untrusted_admission_sha256,
        database_existed_before_cleanup: database_metadata.is_some(),
        database_size_bytes_before_cleanup: database_metadata.as_ref().map(std::fs::Metadata::len),
        database_device_before_cleanup: database_metadata.as_ref().map(MetadataExt::dev),
        database_inode_before_cleanup: database_metadata.as_ref().map(MetadataExt::ino),
        status: decision.status,
    };
    let terminal_id = publish_new(&plan.artifact_dir, &terminal)?;
    let _: (AttemptTerminal, _) = read_verified_artifact(&terminal_id.path)?;
    Ok((terminal, terminal_id))
}

fn finish_unknown_attempt(
    plan: &CampaignPlan,
    plan_sha: &str,
    started: &AttemptStarted,
    started_id: &ArtifactIdentity,
    diagnostic: String,
    worker_receipt_sha256: Option<String>,
) -> Result<(), String> {
    let untrusted = raw_artifacts_for_attempt(&plan.artifact_dir, &started.attempt_id)?;
    let mut untrusted_raw = Vec::new();
    let mut untrusted_admission = Vec::new();
    let mut existing_unknown = None;
    for path in untrusted {
        let (raw, raw_id) = read_verified_artifact::<RawAttempt>(&path)?;
        if matches!(
            raw.outcome,
            AttemptOutcome::Inconclusive {
                stage: FailureStage::UnknownCompletion,
                ..
            }
        ) {
            if existing_unknown.replace(raw_id).is_some() {
                return Err("multiple unknown-completion records exist for one start".into());
            }
            continue;
        }
        untrusted_raw.push(raw_id.sha256.clone());
        if let Some(admission) = find_admission_for_raw(&plan.artifact_dir, &raw_id.sha256)? {
            untrusted_admission.push(admission.sha256);
        }
    }
    let unknown = if let Some(identity) = existing_unknown {
        identity
    } else {
        record_unknown_completion(&plan.artifact_dir, started.provenance.clone(), diagnostic)?
    };
    finish_attempt(
        plan,
        plan_sha,
        started,
        started_id,
        &unknown.path,
        worker_receipt_sha256,
        false,
        untrusted_raw,
        untrusted_admission,
    )
}

fn cleanup_database(
    plan: &CampaignPlan,
    plan_sha: &str,
    terminal_document: &AttemptTerminal,
    terminal: &ArtifactIdentity,
    database_path: &Path,
) -> Result<(), String> {
    if database_path.parent() != Some(plan.database_dir.as_path()) {
        return Err("cleanup target escaped the exact campaign directory".into());
    }
    let metadata = match std::fs::symlink_metadata(database_path) {
        Ok(metadata) => Some(metadata),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
        Err(error) => return Err(format!("cleanup target cannot be inspected: {error}")),
    };
    if metadata.as_ref().is_some_and(|metadata| {
        !metadata.file_type().is_file() || metadata.file_type().is_symlink()
    }) {
        return Err("cleanup target is not an exact regular file".into());
    }
    let size = terminal_document.database_size_bytes_before_cleanup;
    let device = terminal_document.database_device_before_cleanup;
    let inode = terminal_document.database_inode_before_cleanup;
    if terminal_document.database_existed_before_cleanup != size.is_some()
        || terminal_document.database_existed_before_cleanup != device.is_some()
        || terminal_document.database_existed_before_cleanup != inode.is_some()
        || metadata.as_ref().is_some_and(|observed| {
            Some(observed.len()) != size
                || Some(observed.dev()) != device
                || Some(observed.ino()) != inode
        })
    {
        return Err("database identity changed between terminal checkpoint and cleanup".into());
    }
    if metadata.is_some() {
        std::fs::remove_file(database_path)
            .map_err(|error| format!("exact database cleanup failed: {error}"))?;
    }
    if !path_is_absent(database_path)? {
        return Err("database remained after exact cleanup".into());
    }
    sync_directory(&plan.database_dir)?;
    publish_new(
        &plan.artifact_dir,
        &DatabaseCleanup {
            schema_version: 1,
            kind: DATABASE_CLEANUP_KIND.into(),
            storage_engine: STORAGE_ENGINE.into(),
            campaign_plan_sha256: plan_sha.into(),
            terminal_sha256: terminal.sha256.clone(),
            database_path: database_path.to_path_buf(),
            existed_before_cleanup: terminal_document.database_existed_before_cleanup,
            size_bytes: size,
            device,
            inode,
            removed: true,
        },
    )?;
    Ok(())
}

fn reconcile(plan: &CampaignPlan, plan_sha: &str) -> Result<(), String> {
    let state = load_campaign_state(plan, plan_sha)?;
    for (start_sha, (start, start_id)) in &state.starts {
        if let Some((terminal, terminal_id)) = state.terminals.get(start_sha) {
            if !state.cleanups.contains_key(&terminal_id.sha256) {
                cleanup_database(plan, plan_sha, terminal, terminal_id, &start.database_path)?;
            }
            let _ = terminal;
            continue;
        }
        if let Some((receipt, receipt_id)) = state.receipts.get(start_sha) {
            validate_receipt(
                plan, plan_sha, start_sha, start, receipt, receipt_id, &state,
            )?;
            let raw_path = path_for(
                &plan.artifact_dir,
                crate::artifact::RAW_KIND,
                &receipt.raw_sha256,
            );
            finish_attempt(
                plan,
                plan_sha,
                start,
                start_id,
                &raw_path,
                Some(receipt_id.sha256.clone()),
                true,
                Vec::new(),
                Vec::new(),
            )?;
        } else {
            finish_unknown_attempt(
                plan,
                plan_sha,
                start,
                start_id,
                "campaign resumed after an attempt start without a completion receipt".into(),
                None,
            )?;
        }
    }
    Ok(())
}

fn complete_cells_and_block(
    plan: &CampaignPlan,
    plan_sha: &str,
    block: CampaignBlock,
) -> Result<(), String> {
    let state = load_campaign_state(plan, plan_sha)?;
    let coordinates = plan
        .slots
        .iter()
        .filter(|slot| slot.block == block)
        .map(|slot| slot.coordinate.clone())
        .collect::<BTreeSet<_>>();
    for coordinate in coordinates {
        if state.cells.contains_key(&coordinate) {
            continue;
        }
        complete_cell(plan, plan_sha, &coordinate, &state)?;
    }
    let state = load_campaign_state(plan, plan_sha)?;
    let cells = state
        .cells
        .iter()
        .filter(|(cell, _)| cell.growth_edges == block.growth_edges())
        .map(|(_, (_, id))| id.sha256.clone())
        .collect::<Vec<_>>();
    if cells.len() != 32 {
        return Err("block does not have 32 complete cells".into());
    }
    publish_new(
        &plan.artifact_dir,
        &BlockComplete {
            schema_version: 1,
            kind: BLOCK_COMPLETE_KIND.into(),
            storage_engine: STORAGE_ENGINE.into(),
            campaign_plan_sha256: plan_sha.into(),
            block,
            accepted_attempt_count: 96,
            cell_complete_sha256: cells,
        },
    )?;
    Ok(())
}

fn complete_cell(
    plan: &CampaignPlan,
    plan_sha: &str,
    coordinate: &MatrixCell,
    state: &CampaignState,
) -> Result<ArtifactIdentity, String> {
    let accepted = accepted_by_slot(state);
    let mut pairs = plan
        .slots
        .iter()
        .filter(|slot| &slot.coordinate == coordinate)
        .map(|slot| {
            let (terminal, terminal_id) = accepted
                .get(&slot.slot_id)
                .ok_or_else(|| "cannot summarize an incomplete cell".to_string())?;
            if !state.cleanups.contains_key(&terminal_id.sha256) {
                return Err("cannot summarize an accepted attempt before exact cleanup".into());
            }
            Ok(AcceptedPair {
                repetition: slot.repetition,
                raw_sha256: terminal.raw_sha256.clone(),
                admission_sha256: terminal.admission_sha256.clone(),
            })
        })
        .collect::<Result<Vec<_>, String>>()?;
    pairs.sort_by_key(|pair| pair.repetition);
    let paths = pair_paths(&plan.artifact_dir, &pairs);
    let expected_summary = build_cell_summary(&paths)?;
    let expected_sha = content_sha256(&canonical_bytes(&expected_summary)?);
    let expected_path = path_for(
        &plan.artifact_dir,
        crate::artifact::SUMMARY_KIND,
        &expected_sha,
    );
    let summary_id = if expected_path.exists() {
        let (existing, identity) = read_verified_artifact::<crate::CellSummary>(&expected_path)?;
        if existing != expected_summary {
            return Err("existing summary differs from recomputed cell".into());
        }
        identity
    } else {
        publish_summary(&plan.artifact_dir, &paths)?
    };
    verify_summary(&summary_id.path, &paths)?;
    publish_new(
        &plan.artifact_dir,
        &CellComplete {
            schema_version: 1,
            kind: CELL_COMPLETE_KIND.into(),
            storage_engine: STORAGE_ENGINE.into(),
            campaign_plan_sha256: plan_sha.into(),
            coordinate: coordinate.clone(),
            accepted: pairs,
            summary_sha256: summary_id.sha256,
        },
    )
}

pub fn finalize_campaign(plan_path: &Path) -> Result<ArtifactIdentity, String> {
    let (plan, plan_id) = read_verified_artifact::<CampaignPlan>(plan_path)?;
    verify_live_runner(&plan)?;
    let state = load_campaign_state(&plan, &plan_id.sha256)?;
    validate_closure_census(&plan, &state)?;
    if state.blocks.len() != 4 || state.cells.len() != 128 || state.complete.is_some() {
        return Err("campaign cannot finalize before four blocks and 128 cells".into());
    }
    let mut summaries = state
        .cells
        .values()
        .map(|(cell, _)| {
            path_for(
                &plan.artifact_dir,
                crate::artifact::SUMMARY_KIND,
                &cell.summary_sha256,
            )
        })
        .collect::<Vec<_>>();
    summaries.sort();
    let publication = publish_or_reuse_baseline(
        &plan.artifact_dir,
        &summaries,
        state.publication.as_ref().map(|(_, identity)| identity),
    )?;
    verify_baseline_publication(&publication.path, &summaries)?;
    let accepted = state
        .terminals
        .values()
        .filter(|(terminal, _)| terminal.status == AdmissionStatus::Accepted)
        .count();
    if accepted != 384 {
        return Err("campaign accepted count is not exactly 384".into());
    }
    let mut block_refs = state
        .blocks
        .values()
        .map(|(_, id)| id.sha256.clone())
        .collect::<Vec<_>>();
    block_refs.sort();
    let mut summary_refs = state
        .cells
        .values()
        .map(|(cell, _)| cell.summary_sha256.clone())
        .collect::<Vec<_>>();
    summary_refs.sort();
    publish_new(
        &plan.artifact_dir,
        &CampaignComplete {
            schema_version: 1,
            kind: CAMPAIGN_COMPLETE_KIND.into(),
            storage_engine: STORAGE_ENGINE.into(),
            purpose: "engine_only_baseline".into(),
            campaign_plan_sha256: plan_id.sha256,
            block_complete_sha256: block_refs,
            accepted_attempt_count: 384,
            rejected_or_inconclusive_count: u32::try_from(state.terminals.len() - accepted)
                .map_err(|_| "failure count overflow".to_string())?,
            preflight_sha256: sorted_keys(state.preflights.keys()),
            failed_preflight_sha256: sorted_keys(state.preflight_failures.keys()),
            attempt_started_sha256: sorted_keys(state.starts.keys()),
            worker_receipt_sha256: sorted_identities(state.receipts.values()),
            attempt_terminal_sha256: sorted_identities(state.terminals.values()),
            database_cleanup_sha256: sorted_identities(state.cleanups.values()),
            raw_sha256: sorted_keys(state.raw_attempts.keys()),
            admission_sha256: sorted_keys(state.admissions.keys()),
            summary_sha256: summary_refs,
            publication_sha256: publication.sha256,
        },
    )
}

fn publish_or_reuse_baseline(
    artifact_dir: &Path,
    summaries: &[PathBuf],
    existing: Option<&ArtifactIdentity>,
) -> Result<ArtifactIdentity, String> {
    if let Some(identity) = existing {
        verify_baseline_publication(&identity.path, summaries)?;
        Ok(identity.clone())
    } else {
        publish_baseline(artifact_dir, summaries)
    }
}

fn validate_closure_census(plan: &CampaignPlan, state: &CampaignState) -> Result<(), String> {
    validate_closure_inventory(
        plan,
        &resolve_closure_inventory(state)?,
        state.complete.as_ref().map(|(value, _)| value),
    )
}

fn resolve_closure_inventory(state: &CampaignState) -> Result<ClosureInventory, String> {
    let mut attempts = Vec::new();
    for (started_sha, (start, started_id)) in &state.starts {
        let (terminal, terminal_id) = state
            .terminals
            .get(started_sha)
            .ok_or_else(|| "closure contains an unresolved start".to_string())?;
        attempts.push(ClosureAttempt {
            slot_id: start.slot_id.clone(),
            repetition: start.provenance.order.repetition,
            raw_sha256: terminal.raw_sha256.clone(),
            admission_sha256: terminal.admission_sha256.clone(),
            started_sha256: started_id.sha256.clone(),
            receipt_sha256: state
                .receipts
                .get(started_sha)
                .map(|(_, id)| id.sha256.clone()),
            terminal_sha256: terminal_id.sha256.clone(),
            cleanup_sha256: state
                .cleanups
                .get(&terminal_id.sha256)
                .map(|(_, id)| id.sha256.clone()),
            runner: start.provenance.runner.clone(),
            accepted: terminal.status == AdmissionStatus::Accepted,
        });
    }
    let cells = state
        .cells
        .values()
        .map(|(cell, id)| ClosureCell {
            coordinate: cell.coordinate.clone(),
            cell_sha256: id.sha256.clone(),
            summary_sha256: cell.summary_sha256.clone(),
            accepted: cell.accepted.clone(),
        })
        .collect();
    let blocks = state
        .blocks
        .values()
        .map(|(block, id)| ClosureBlock {
            block: block.block,
            block_sha256: id.sha256.clone(),
            accepted_attempt_count: block.accepted_attempt_count,
            cell_sha256: block.cell_complete_sha256.clone(),
        })
        .collect();
    Ok(ClosureInventory {
        attempts,
        cells,
        blocks,
        preflight_sha256: sorted_keys(state.preflights.keys()),
        failed_preflight_sha256: sorted_keys(state.preflight_failures.keys()),
        raw_sha256: sorted_keys(state.raw_attempts.keys()),
        admission_sha256: sorted_keys(state.admissions.keys()),
        publication_sha256: state.publication.as_ref().map(|(_, id)| id.sha256.clone()),
    })
}

fn validate_closure_inventory(
    plan: &CampaignPlan,
    inventory: &ClosureInventory,
    complete: Option<&CampaignComplete>,
) -> Result<(), String> {
    let expected_slots = plan
        .slots
        .iter()
        .map(|slot| (slot.slot_id.clone(), slot))
        .collect::<BTreeMap<_, _>>();
    let accepted = inventory
        .attempts
        .iter()
        .filter(|attempt| attempt.accepted)
        .collect::<Vec<_>>();
    let accepted_slots = accepted
        .iter()
        .map(|attempt| attempt.slot_id.clone())
        .collect::<BTreeSet<_>>();
    let expected_cells = matrix_cells(&Manifest::frozen())?
        .into_iter()
        .collect::<BTreeSet<_>>();
    let completed_cells = inventory
        .cells
        .iter()
        .map(|cell| cell.coordinate.clone())
        .collect::<BTreeSet<_>>();
    let completed_blocks = inventory
        .blocks
        .iter()
        .map(|block| block.block)
        .collect::<BTreeSet<_>>();
    let raw_inventory = inventory.raw_sha256.iter().collect::<BTreeSet<_>>();
    let admission_inventory = inventory.admission_sha256.iter().collect::<BTreeSet<_>>();
    if expected_slots.len() != 384
        || accepted.len() != 384
        || accepted_slots.len() != 384
        || accepted_slots != expected_slots.keys().cloned().collect()
        || expected_cells.len() != 128
        || inventory.cells.len() != 128
        || completed_cells != expected_cells
        || inventory.blocks.len() != 4
        || completed_blocks != BLOCKS.into_iter().collect()
        || inventory.attempts.iter().any(|attempt| {
            attempt.cleanup_sha256.is_none()
                || attempt.runner != plan.runner
                || !raw_inventory.contains(&attempt.raw_sha256)
                || !admission_inventory.contains(&attempt.admission_sha256)
                || (attempt.accepted && attempt.receipt_sha256.is_none())
                || expected_slots
                    .get(&attempt.slot_id)
                    .is_none_or(|slot| slot.repetition != attempt.repetition)
        })
    {
        return Err("campaign closure census is incomplete or noncanonical".into());
    }
    let accepted_by_reference = accepted
        .iter()
        .map(|attempt| {
            (
                (attempt.raw_sha256.clone(), attempt.admission_sha256.clone()),
                (attempt.slot_id.clone(), attempt.repetition),
            )
        })
        .collect::<BTreeMap<_, _>>();
    if accepted_by_reference.len() != 384 {
        return Err("accepted raw/admission identities are not unique".into());
    }
    for cell in &inventory.cells {
        if cell.accepted.len() != 3
            || cell
                .accepted
                .iter()
                .map(|pair| pair.repetition)
                .collect::<Vec<_>>()
                != [1, 2, 3]
        {
            return Err("campaign cell closure has wrong repetition identity".into());
        }
        for pair in &cell.accepted {
            let Some((slot_id, repetition)) = accepted_by_reference
                .get(&(pair.raw_sha256.clone(), pair.admission_sha256.clone()))
            else {
                return Err("campaign cell references a nonaccepted attempt".into());
            };
            let slot = expected_slots
                .get(slot_id)
                .ok_or_else(|| "campaign cell attempt has no planned slot".to_string())?;
            if *repetition != pair.repetition || slot.coordinate != cell.coordinate {
                return Err("campaign cell reference differs from its planned slot".into());
            }
        }
    }
    let cells_by_sha = inventory
        .cells
        .iter()
        .map(|cell| (cell.cell_sha256.clone(), cell))
        .collect::<BTreeMap<_, _>>();
    for block in &inventory.blocks {
        let unique = block.cell_sha256.iter().cloned().collect::<BTreeSet<_>>();
        if block.accepted_attempt_count != 96
            || block.cell_sha256.len() != 32
            || unique.len() != 32
            || unique.iter().any(|sha| {
                cells_by_sha
                    .get(sha)
                    .is_none_or(|cell| cell.coordinate.growth_edges != block.block.growth_edges())
            })
        {
            return Err(
                "campaign block closure is incomplete or references the wrong cells".into(),
            );
        }
    }
    if let Some(complete) = complete {
        let sorted = |mut values: Vec<String>| {
            values.sort();
            values
        };
        let attempts = &inventory.attempts;
        let failure_count = inventory
            .attempts
            .iter()
            .filter(|attempt| !attempt.accepted)
            .count();
        if complete.schema_version != 1
            || complete.kind != CAMPAIGN_COMPLETE_KIND
            || complete.storage_engine != STORAGE_ENGINE
            || complete.purpose != "engine_only_baseline"
            || complete.accepted_attempt_count != 384
            || complete.rejected_or_inconclusive_count
                != u32::try_from(failure_count).map_err(|_| "failure count overflow")?
            || complete.block_complete_sha256
                != sorted(
                    inventory
                        .blocks
                        .iter()
                        .map(|block| block.block_sha256.clone())
                        .collect(),
                )
            || complete.preflight_sha256 != sorted(inventory.preflight_sha256.clone())
            || complete.failed_preflight_sha256 != sorted(inventory.failed_preflight_sha256.clone())
            || complete.attempt_started_sha256
                != sorted(
                    attempts
                        .iter()
                        .map(|attempt| attempt.started_sha256.clone())
                        .collect(),
                )
            || complete.worker_receipt_sha256
                != sorted(
                    attempts
                        .iter()
                        .filter_map(|attempt| attempt.receipt_sha256.clone())
                        .collect(),
                )
            || complete.attempt_terminal_sha256
                != sorted(
                    attempts
                        .iter()
                        .map(|attempt| attempt.terminal_sha256.clone())
                        .collect(),
                )
            || complete.database_cleanup_sha256
                != sorted(
                    attempts
                        .iter()
                        .filter_map(|attempt| attempt.cleanup_sha256.clone())
                        .collect(),
                )
            || complete.raw_sha256 != sorted(inventory.raw_sha256.clone())
            || complete.admission_sha256 != sorted(inventory.admission_sha256.clone())
            || complete.summary_sha256
                != sorted(
                    inventory
                        .cells
                        .iter()
                        .map(|cell| cell.summary_sha256.clone())
                        .collect(),
                )
            || inventory.publication_sha256.as_deref() != Some(complete.publication_sha256.as_str())
        {
            return Err("campaign complete inventory is not exhaustive".into());
        }
    }
    Ok(())
}

fn sorted_keys<'a>(values: impl Iterator<Item = &'a String>) -> Vec<String> {
    let mut values = values.cloned().collect::<Vec<_>>();
    values.sort();
    values
}

fn sorted_identities<'a, T: 'a>(
    values: impl Iterator<Item = &'a (T, ArtifactIdentity)>,
) -> Vec<String> {
    let mut values = values.map(|(_, id)| id.sha256.clone()).collect::<Vec<_>>();
    values.sort();
    values
}

fn accepted_by_slot<'a>(
    state: &'a CampaignState,
) -> BTreeMap<String, (&'a AttemptTerminal, &'a ArtifactIdentity)> {
    let mut result = BTreeMap::new();
    for (start_sha, (terminal, terminal_id)) in &state.terminals {
        if terminal.status == AdmissionStatus::Accepted {
            if let Some((start, _)) = state.starts.get(start_sha) {
                result.insert(start.slot_id.clone(), (terminal, terminal_id));
            }
        }
    }
    result
}

fn pair_paths(directory: &Path, pairs: &[AcceptedPair]) -> Vec<(PathBuf, PathBuf)> {
    pairs
        .iter()
        .map(|pair| {
            (
                path_for(directory, crate::artifact::RAW_KIND, &pair.raw_sha256),
                path_for(
                    directory,
                    crate::artifact::ADMISSION_KIND,
                    &pair.admission_sha256,
                ),
            )
        })
        .collect()
}

fn path_for(directory: &Path, kind: &str, sha: &str) -> PathBuf {
    directory.join(format!("{kind}-{sha}.json"))
}

fn raw_artifacts_for_attempt(directory: &Path, attempt: &str) -> Result<Vec<PathBuf>, String> {
    let mut found = Vec::new();
    for entry in std::fs::read_dir(directory)
        .map_err(|error| format!("artifact directory cannot be read: {error}"))?
    {
        let path = entry
            .map_err(|error| format!("artifact enumeration failed: {error}"))?
            .path();
        if path
            .file_name()
            .and_then(|v| v.to_str())
            .is_some_and(|name| name.starts_with(&format!("{}-", crate::artifact::RAW_KIND)))
        {
            let (raw, _) = read_verified_artifact::<RawAttempt>(&path)?;
            if raw.provenance.attempt_id == attempt {
                found.push(path);
            }
        }
    }
    found.sort();
    Ok(found)
}

fn find_admission_for_raw(
    directory: &Path,
    raw_sha256: &str,
) -> Result<Option<ArtifactIdentity>, String> {
    let mut found = None;
    for entry in std::fs::read_dir(directory)
        .map_err(|error| format!("artifact directory cannot be read: {error}"))?
    {
        let path = entry
            .map_err(|error| format!("artifact enumeration failed: {error}"))?
            .path();
        if path
            .file_name()
            .and_then(|v| v.to_str())
            .is_some_and(|name| name.starts_with(&format!("{}-", crate::artifact::ADMISSION_KIND)))
        {
            let (decision, identity) = read_verified_artifact::<AdmissionDecision>(&path)?;
            if decision.raw_sha256 == raw_sha256 && found.replace(identity).is_some() {
                return Err("multiple admission artifacts reference one raw attempt".into());
            }
        }
    }
    Ok(found)
}

fn drop_linux_page_cache() -> Result<ColdCacheEvidence, String> {
    let started = unix_now()?;
    let first = Command::new("sync").status();
    let drop = OpenOptions::new()
        .write(true)
        .open("/proc/sys/vm/drop_caches")
        .and_then(|mut file| file.write_all(b"3\n"));
    let second = Command::new("sync").status();
    let finished = unix_now()?;
    let status = |value: &Result<std::process::ExitStatus, std::io::Error>| match value {
        Ok(status) => format!("exit={status}"),
        Err(error) => format!("error={error}"),
    };
    let drop_status = match &drop {
        Ok(()) => "ok".to_string(),
        Err(error) => format!("error={error}"),
    };
    let transcript = format!(
        "schema=linux_drop_caches_v1\nstarted={started}\nsync_before={}\ndrop_caches={drop_status}\nsync_after={}\nfinished={finished}\n",
        status(&first),
        status(&second),
    );
    let transcript_sha256 = format!("{:x}", Sha256::digest(transcript.as_bytes()));
    let passed = first.as_ref().is_ok_and(|status| status.success())
        && drop.is_ok()
        && second.as_ref().is_ok_and(|status| status.success());
    Ok(ColdCacheEvidence {
        method: "linux_drop_caches_v1".into(),
        started_utc_unix_seconds: started,
        finished_utc_unix_seconds: finished,
        outcome: if passed {
            ColdCacheOutcome::Passed
        } else {
            ColdCacheOutcome::Failed
        },
        transcript,
        transcript_sha256,
    })
}

fn verify_live_runner(plan: &CampaignPlan) -> Result<(), String> {
    let executable = std::env::current_exe()
        .and_then(std::fs::canonicalize)
        .map_err(|error| format!("live runner executable is unavailable: {error}"))?;
    if executable != plan.runner_executable
        || capture_runner_identity(&plan.repository)? != plan.runner
    {
        return Err("live runner/source/revision identity differs from campaign plan".into());
    }
    Ok(())
}

fn exact_directory(path: &Path, prefix: &str) -> Result<PathBuf, String> {
    let canonical = path
        .canonicalize()
        .map_err(|error| format!("directory {} unavailable: {error}", path.display()))?;
    if canonical != path || !canonical.starts_with(prefix) {
        return Err("directory is aliased or outside /bench".into());
    }
    Ok(canonical)
}

fn ensure_exact_directory(path: &Path) -> Result<PathBuf, String> {
    if !path.is_absolute()
        || path.parent() != Some(Path::new("/bench"))
        || path.file_name().is_none()
    {
        return Err("database parent must be one direct normalized child of /bench".into());
    }
    if !path.exists() {
        std::fs::create_dir(path)
            .map_err(|error| format!("database parent creation failed: {error}"))?;
        sync_directory(Path::new("/bench"))?;
    }
    exact_directory(path, "/bench")
}

fn validate_safe_id(value: &str) -> Result<(), String> {
    if value.is_empty()
        || value.len() > 96
        || !value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
    {
        return Err("campaign id is empty or unsafe".into());
    }
    Ok(())
}

fn require_plan(observed: &str, expected: &str) -> Result<(), String> {
    if observed != expected {
        Err("campaign event references a different plan".into())
    } else {
        Ok(())
    }
}

fn path_is_absent(path: &Path) -> Result<bool, String> {
    match std::fs::symlink_metadata(path) {
        Ok(_) => Ok(false),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(true),
        Err(error) => Err(format!("path absence cannot be established: {error}")),
    }
}

fn sync_directory(path: &Path) -> Result<(), String> {
    File::open(path)
        .and_then(|directory| directory.sync_all())
        .map_err(|error| format!("directory fsync failed for {}: {error}", path.display()))
}

fn unix_now() -> Result<u64, String> {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_secs())
        .map_err(|error| format!("system clock is before Unix epoch: {error}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::admission::publish_admission;
    use crate::artifact::RawAttempt;
    use crate::preflight::{
        approved_resource_envelope, HostPreflightRecord, PreflightOutcome,
        MANIFEST_PUBLICATION_COMMIT,
    };
    use crate::provenance::{seal_cold_cache, seal_runner, RunnerIdentity};
    use std::sync::OnceLock;

    fn synthetic_oracle() -> &'static rocksdb_spike_workload::FullMatrixOracle {
        static ORACLE: OnceLock<rocksdb_spike_workload::FullMatrixOracle> = OnceLock::new();
        ORACLE.get_or_init(|| {
            rocksdb_spike_workload::full_matrix_oracle(&Manifest::frozen()).unwrap()
        })
    }

    #[derive(Default)]
    struct FakeRuntime {
        calls: Vec<(PathBuf, Vec<String>)>,
        exit: Option<WorkerExit>,
    }

    impl AttemptExecutor for FakeRuntime {
        fn execute(
            &mut self,
            executable: &Path,
            arguments: &[String],
        ) -> Result<WorkerExit, String> {
            self.calls
                .push((executable.to_path_buf(), arguments.to_vec()));
            self.exit
                .clone()
                .ok_or_else(|| "injected worker launch failure".into())
        }
    }

    impl CampaignRuntime for FakeRuntime {
        fn preflight(&mut self, _: &CampaignPlan) -> Result<PublishedPreflight, String> {
            panic!("unused fake preflight")
        }

        fn resources(&mut self) -> Result<crate::ResourceEnvelope, String> {
            panic!("unused fake resources")
        }

        fn cold_cache(&mut self) -> Result<ColdCacheEvidence, String> {
            panic!("unused fake cold cache")
        }

        fn provenance(
            &mut self,
            _: &CampaignPlan,
            _: &BoundedRunRequest,
            _: ProvenanceInputs,
        ) -> Result<RunProvenance, String> {
            panic!("unused fake provenance")
        }
    }

    #[derive(Clone, Copy)]
    enum RuntimeMode {
        LaunchFailure,
        SignalWithReceipt,
        RejectedWithReceipt,
        ColdCacheFailure,
        AcceptedWithReceipt,
    }

    struct ControllerRuntime {
        preflight: PublishedPreflight,
        mode: RuntimeMode,
        worker_calls: u32,
    }

    impl AttemptExecutor for ControllerRuntime {
        fn execute(&mut self, _: &Path, arguments: &[String]) -> Result<WorkerExit, String> {
            self.worker_calls += 1;
            if matches!(self.mode, RuntimeMode::LaunchFailure) {
                return Err("injected launch failure".into());
            }
            let plan_path = Path::new(&arguments[2]);
            let attempt_id = &arguments[4];
            let (plan, plan_id) = read_verified_artifact::<CampaignPlan>(plan_path)?;
            let state = load_campaign_state(&plan, &plan_id.sha256)?;
            let (started_sha, (started, _)) = state
                .starts
                .iter()
                .find(|(_, (start, _))| &start.attempt_id == attempt_id)
                .ok_or_else(|| "fake worker start missing".to_string())?;
            if matches!(
                self.mode,
                RuntimeMode::RejectedWithReceipt | RuntimeMode::AcceptedWithReceipt
            ) {
                std::fs::write(&started.database_path, b"synthetic redb database identity")
                    .map_err(|error| format!("fake database creation failed: {error}"))?;
            }
            let raw = if matches!(self.mode, RuntimeMode::AcceptedWithReceipt) {
                synthetic_verified_raw(started)?
            } else {
                RawAttempt::new(
                    started.provenance.clone(),
                    AttemptOutcome::Rejected {
                        stage: FailureStage::Execution,
                        diagnostic: "injected worker rejection".into(),
                        rerun_required: true,
                    },
                )?
            };
            let raw_id = publish_new(&plan.artifact_dir, &raw)?;
            publish_new(
                &plan.artifact_dir,
                &WorkerReceipt {
                    schema_version: 1,
                    kind: WORKER_RECEIPT_KIND.into(),
                    storage_engine: STORAGE_ENGINE.into(),
                    campaign_plan_sha256: plan_id.sha256,
                    started_sha256: started_sha.clone(),
                    raw_sha256: raw_id.sha256,
                },
            )?;
            Ok(WorkerExit {
                success: matches!(
                    self.mode,
                    RuntimeMode::RejectedWithReceipt | RuntimeMode::AcceptedWithReceipt
                ),
                description: if matches!(self.mode, RuntimeMode::SignalWithReceipt) {
                    "signal: 9".into()
                } else {
                    "exit status: 0".into()
                },
            })
        }
    }

    impl CampaignRuntime for ControllerRuntime {
        fn preflight(&mut self, _: &CampaignPlan) -> Result<PublishedPreflight, String> {
            Ok(self.preflight.clone())
        }

        fn resources(&mut self) -> Result<crate::ResourceEnvelope, String> {
            Ok(approved_resource_envelope())
        }

        fn cold_cache(&mut self) -> Result<ColdCacheEvidence, String> {
            let time = self
                .preflight
                .record
                .capture
                .host_projection
                .captured_utc_unix_seconds;
            Ok(seal_cold_cache(ColdCacheEvidence {
                method: "linux_drop_caches_v1".into(),
                started_utc_unix_seconds: time,
                finished_utc_unix_seconds: time,
                outcome: if matches!(self.mode, RuntimeMode::ColdCacheFailure) {
                    ColdCacheOutcome::Failed
                } else {
                    ColdCacheOutcome::Passed
                },
                transcript: "injected cache control".into(),
                transcript_sha256: String::new(),
            }))
        }

        fn provenance(
            &mut self,
            plan: &CampaignPlan,
            request: &BoundedRunRequest,
            inputs: ProvenanceInputs,
        ) -> Result<RunProvenance, String> {
            Ok(RunProvenance {
                storage_engine: STORAGE_ENGINE.into(),
                captured_before_execution_utc_unix_seconds: inputs.host.captured_utc_unix_seconds,
                operator: inputs.operator,
                attempt_id: inputs.attempt_id,
                campaign_preflight_sha256: None,
                child_argv: Vec::new(),
                host: inputs.host,
                resources: inputs.resources,
                cold_cache: inputs.cold_cache,
                runner: plan.runner.clone(),
                request: request.clone(),
                order: inputs.order,
                manifest_sha256: plan.manifest_sha256.clone(),
                oracle_sha256: plan.oracle_sha256.clone(),
                seed: "0xC0FF_EE00_1234_5678".into(),
                schema_identity: "grax-production-schema-24-tables-v2".into(),
                layout_identity: plan.layout_identity.clone(),
                writer_identity: plan.writer_identity.clone(),
                coalescer_identity: plan.coalescer_identity.clone(),
                baseline_label: plan.baseline_label.clone(),
            })
        }
    }

    fn synthetic_verified_raw(started: &AttemptStarted) -> Result<RawAttempt, String> {
        use crate::{
            AmplificationRatio, CommitLatencyDistribution, CounterDelta, CounterSnapshot,
            CounterSource, LatencyBucket, LatencyHistogramConfig, MeasurementScope,
            SustainedEdgeRate, UtcBoundary, VerifiedRun, WholeRunMeasurements,
        };
        use rocksdb_spike_workload::{PhysicalGroupingBuilder, RunDenominators};

        let manifest = Manifest::frozen();
        let coordinate = started.provenance.request.clone();
        let expected = synthetic_oracle()
            .cells
            .iter()
            .find(|cell| {
                cell.coordinate.payload == coordinate.payload
                    && cell.coordinate.sync == coordinate.sync
                    && cell.coordinate.growth_edges == coordinate.growth_edges
                    && cell.coordinate.regime == coordinate.regime
                    && cell.coordinate.grouping_setting == coordinate.grouping_setting
            })
            .cloned()
            .ok_or_else(|| "synthetic coordinate missing from oracle".to_string())?;
        let value = expected.denominators;
        let denominators = RunDenominators {
            input_edge_count: value.input_edge_count,
            committed_edge_count: value.committed_edge_count,
            self_loop_count: value.self_loop_count,
            endpoint_read_count: value.endpoint_read_count,
            key_mutation_count: value.key_mutation_count,
            mutations_by_kind: value.mutations_by_kind,
            mutations_by_table: value.mutations_by_table,
            mutations_by_kind_and_table: value.mutations_by_kind_and_table,
            canonical_encoded_mutation_bytes: value.canonical_encoded_mutation_bytes,
            payload_bytes: value.payload_bytes,
            batch_local_distinct_degree_keys_d: value.batch_local_distinct_degree_keys_d,
            batch_local_distinct_reltypes_r: value.batch_local_distinct_reltypes_r,
            grouping_setting: value.grouping_setting,
            expected_physical_commit_count: Some(value.expected_physical_commit_count),
            observed_physical_commit_count: value.expected_physical_commit_count,
        };
        let cell = expected
            .coordinate
            .cell_spec(expected.coordinate.total_edges)?;
        let mut grouping = PhysicalGroupingBuilder::for_cell(&cell)?;
        let mut remaining = expected.coordinate.total_edges;
        while remaining > 0 {
            let group = remaining.min(expected.coordinate.grouping_setting);
            grouping.observe_group(group)?;
            remaining -= group;
        }
        let physical = grouping.finish(value.expected_physical_commit_count)?;
        let commits = physical.observed_physical_commit_count;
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
        let started_time = started.provenance.host.captured_utc_unix_seconds;
        let run = VerifiedRun {
            storage_engine: STORAGE_ENGINE.into(),
            redb_version: "4.2.0".into(),
            coordinate: expected.coordinate.clone(),
            executed_edge_count: expected.coordinate.total_edges,
            endpoint_reads: denominators.endpoint_read_count,
            durability: if expected.coordinate.sync {
                crate::DURABILITY_IMMEDIATE
            } else {
                crate::DURABILITY_NON_EQUIVALENT
            }
            .into(),
            manifest_sha256: manifest_digest(&manifest)?,
            full_oracle_sha256: FROZEN_FULL_MATRIX_ORACLE_SHA256.into(),
            expected_graph_sha256: expected.expected_graph_state.graph_sha256.clone(),
            observed_graph_sha256: expected.expected_graph_state.graph_sha256,
            physical_commits: physical,
            expected_denominators: denominators.clone(),
            observed_denominators: denominators,
            measurements: WholeRunMeasurements {
                scope: MeasurementScope {
                    schema_version: 1,
                    storage_engine: STORAGE_ENGINE.into(),
                    redb_version: "4.2.0".into(),
                    result_purpose: "unadmitted_whole_edge_run".into(),
                },
                started_utc: UtcBoundary {
                    unix_seconds: started_time,
                    subsecond_nanos: 0,
                },
                finished_utc: UtcBoundary {
                    unix_seconds: started_time + 2,
                    subsecond_nanos: 0,
                },
                sustained_edge_rate: SustainedEdgeRate {
                    committed_edges: expected.coordinate.total_edges,
                    elapsed_ns: 2_000_000_000,
                    edges_per_second: expected.coordinate.total_edges as f64 / 2.0,
                },
                commit_latency: CommitLatencyDistribution {
                    config: LatencyHistogramConfig {
                        unit: "nanoseconds".into(),
                        highest_trackable_ns: 3_600_000_000_000,
                        sub_buckets_per_power_of_two: 16,
                        quantile_method: "upper_bound_of_bucket".into(),
                    },
                    sample_count: commits,
                    exact_min_ns: 100,
                    exact_max_ns: 100,
                    exact_sum_ns: u128::from(commits) * 100,
                    buckets: vec![LatencyBucket {
                        upper_bound_ns: 103,
                        count: commits,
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
        RawAttempt::new(started.provenance.clone(), AttemptOutcome::Verified { run })
    }

    fn controller_fixture() -> (CampaignPlan, ArtifactIdentity, PublishedPreflight, PathBuf) {
        let root = PathBuf::from(format!(
            "/bench/redb-campaign-controller-test-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let artifacts = root.join("artifacts");
        let databases = root.join("databases");
        std::fs::create_dir_all(&artifacts).unwrap();
        std::fs::create_dir_all(&databases).unwrap();
        let operator = "campaign-runtime-test";
        let capture = crate::capture_live_host(operator, Path::new("/bench/grax")).unwrap();
        let runner = seal_runner(RunnerIdentity {
            producing_revision: "a".repeat(40),
            tracked_dirty: false,
            repository_path: "/bench/grax".into(),
            package: "rocksdb-spike-redb-baseline".into(),
            binary_sha256: "b".repeat(64),
            source_sha256: "c".repeat(64),
            redb_version: "4.2.0".into(),
            redb_features: Vec::new(),
            capture_sha256: String::new(),
        })
        .unwrap();
        let preflight_record = HostPreflightRecord {
            schema_version: 1,
            kind: crate::preflight::PREFLIGHT_KIND.into(),
            captured_utc_unix_seconds: capture.host_projection.captured_utc_unix_seconds,
            operator: operator.into(),
            checkout_path: "/bench/grax".into(),
            repository_revision: runner.producing_revision.clone(),
            manifest_id: crate::provenance::HOST_MANIFEST_ID.into(),
            manifest_publication_commit: MANIFEST_PUBLICATION_COMMIT.into(),
            exact_match_census: capture.exact.len() as u32,
            capture,
            resources: approved_resource_envelope(),
            outcome: PreflightOutcome::Authoritative,
            reason_codes: Vec::new(),
        };
        let preflight_id = publish_new(&artifacts, &preflight_record).unwrap();
        let preflight = PublishedPreflight {
            record: preflight_record,
            artifact: preflight_id,
        };
        let plan = campaign_plan(
            "controller".into(),
            artifacts,
            databases,
            PathBuf::from("/bench/grax"),
            operator.into(),
            preflight.artifact.sha256.clone(),
            PathBuf::from(RELEASE_RUNNER),
            runner,
        )
        .unwrap();
        verify_campaign_plan(&plan).unwrap();
        let plan_id = publish_new(&plan.artifact_dir, &plan).unwrap();
        (plan, plan_id, preflight, root)
    }

    #[test]
    fn frozen_schedule_is_base_first_and_alternating() {
        let manifest = Manifest::frozen();
        let cells = matrix_cells(&manifest).unwrap();
        let mut slots = Vec::new();
        for block in BLOCKS {
            let selected = cells
                .iter()
                .filter(|cell| cell.growth_edges == block.growth_edges())
                .cloned()
                .collect::<Vec<_>>();
            for repetition in 1..=3 {
                let values = if repetition == 2 {
                    selected.iter().rev().cloned().collect::<Vec<_>>()
                } else {
                    selected.clone()
                };
                slots.extend(values.into_iter().enumerate().map(|(index, coordinate)| {
                    CampaignSlot {
                        slot_id: format!("b{}-r{}-c{:02}", block.number(), repetition, index + 1),
                        block,
                        repetition,
                        planned_position: (repetition - 1) * 32 + u32::try_from(index).unwrap() + 1,
                        coordinate,
                    }
                }));
            }
        }
        assert_eq!(slots.len(), 384);
        assert!(slots[..96]
            .iter()
            .all(|slot| slot.block == CampaignBlock::Base));
        let census = slots.iter().fold(BTreeMap::new(), |mut map, slot| {
            *map.entry(slot.coordinate.clone()).or_insert(0) += 1;
            map
        });
        assert_eq!(census.len(), 128);
        assert!(census.values().all(|count| *count == 3));
        for block in BLOCKS {
            let values = slots
                .iter()
                .filter(|slot| slot.block == block)
                .collect::<Vec<_>>();
            assert_eq!(
                values[..32]
                    .iter()
                    .rev()
                    .map(|s| &s.coordinate)
                    .collect::<Vec<_>>(),
                values[32..64]
                    .iter()
                    .map(|s| &s.coordinate)
                    .collect::<Vec<_>>()
            );
            assert_eq!(
                values[..32]
                    .iter()
                    .map(|s| &s.coordinate)
                    .collect::<Vec<_>>(),
                values[64..]
                    .iter()
                    .map(|s| &s.coordinate)
                    .collect::<Vec<_>>()
            );
        }
    }

    #[test]
    fn block_names_are_closed() {
        assert_eq!(CampaignBlock::parse("base").unwrap(), CampaignBlock::Base);
        assert!(CampaignBlock::parse("all-but-one").is_err());
    }

    #[test]
    fn frozen_oracle_is_still_the_campaign_oracle() {
        assert_eq!(
            synthetic_oracle().full_oracle_sha256,
            FROZEN_FULL_MATRIX_ORACLE_SHA256
        );
        assert_eq!(crate::provenance::APPROVED_MEMORY_BYTES, 12_884_901_888);
    }

    #[test]
    fn fake_executor_retains_exact_argv_and_exit_truth() {
        let mut executor = FakeRuntime {
            calls: Vec::new(),
            exit: Some(WorkerExit {
                success: false,
                description: "signal: 9".into(),
            }),
        };
        let executable = Path::new("/bench/exact-runner");
        let arguments = vec!["__campaign-worker".into(), "--plan".into(), "p".into()];
        let exit = executor.execute(executable, &arguments).unwrap();
        assert!(!exit.success);
        assert_eq!(exit.description, "signal: 9");
        assert_eq!(executor.calls, vec![(executable.to_path_buf(), arguments)]);
    }

    #[test]
    fn injected_controller_retains_failures_retries_and_suppresses_failed_cache_worker() {
        let (plan, plan_id, preflight, root) = controller_fixture();
        let slot = plan
            .slots
            .iter()
            .find(|slot| {
                slot.repetition == 1
                    && slot.coordinate.regime == rocksdb_spike_workload::Regime::Ingest
                    && slot.coordinate.grouping_setting == 10_000
            })
            .unwrap()
            .clone();
        let mut runtime = ControllerRuntime {
            preflight,
            mode: RuntimeMode::LaunchFailure,
            worker_calls: 0,
        };

        execute_slot_with(&plan, &plan_id.sha256, &slot, &mut runtime).unwrap();
        runtime.mode = RuntimeMode::SignalWithReceipt;
        execute_slot_with(&plan, &plan_id.sha256, &slot, &mut runtime).unwrap();
        runtime.mode = RuntimeMode::RejectedWithReceipt;
        execute_slot_with(&plan, &plan_id.sha256, &slot, &mut runtime).unwrap();
        let calls_before_cache_failure = runtime.worker_calls;
        runtime.mode = RuntimeMode::ColdCacheFailure;
        execute_slot_with(&plan, &plan_id.sha256, &slot, &mut runtime).unwrap();
        assert_eq!(runtime.worker_calls, calls_before_cache_failure);
        runtime.mode = RuntimeMode::AcceptedWithReceipt;
        execute_slot_with(&plan, &plan_id.sha256, &slot, &mut runtime).unwrap();

        let state = load_campaign_state(&plan, &plan_id.sha256).unwrap();
        assert_eq!(state.starts.len(), 5);
        assert_eq!(state.terminals.len(), 5);
        assert_eq!(state.cleanups.len(), 5);
        assert_eq!(state.receipts.len(), 3);
        assert_eq!(accepted_by_slot(&state).len(), 1);
        let mut retries = state
            .starts
            .values()
            .map(|(start, _)| start.retry_ordinal)
            .collect::<Vec<_>>();
        retries.sort();
        assert_eq!(retries, [1, 2, 3, 4, 5]);
        assert!(state.terminals.values().any(|(terminal, _)| {
            !terminal.worker_receipt_trusted && !terminal.untrusted_raw_sha256.is_empty()
        }));
        assert!(state.terminals.values().any(|(terminal, _)| {
            terminal.database_device_before_cleanup.is_some()
                && terminal.database_inode_before_cleanup.is_some()
                && terminal.database_size_bytes_before_cleanup.is_some()
        }));
        assert!(state.raw_attempts.values().any(|raw| matches!(
            raw.outcome,
            AttemptOutcome::Rejected {
                stage: FailureStage::ColdCache,
                ..
            }
        )));
        let status = status_report(&plan_id.path).unwrap();
        assert_eq!(status.blocks[0].failed_attempts, 4);
        assert_eq!(status.blocks[0].retries_started, 4);
        assert_eq!(status.blocks[0].accepted_slots, 1);
        assert_eq!(status.blocks[0].missing_slots, 95);
        assert!(status.blocks[1..]
            .iter()
            .all(|block| block.failed_attempts == 0 && block.missing_slots == 96));
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn pure_campaign_plan_is_deterministic_and_does_not_create_paths() {
        let (plan, _, preflight, root) = controller_fixture();
        let absent = root.join("pure-constructor-must-not-create");
        let build = || {
            campaign_plan(
                "pure".into(),
                plan.artifact_dir.clone(),
                absent.clone(),
                plan.repository.clone(),
                plan.operator.clone(),
                preflight.artifact.sha256.clone(),
                plan.runner_executable.clone(),
                plan.runner.clone(),
            )
            .unwrap()
        };
        assert_eq!(build(), build());
        assert!(!absent.exists());
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn reconcile_resumes_started_raw_and_admission_boundaries_without_mutation() {
        for boundary in 0..3 {
            let (plan, plan_id, preflight, root) = controller_fixture();
            let slot = plan.slots[0].clone();
            let mut runtime = ControllerRuntime {
                preflight,
                mode: RuntimeMode::RejectedWithReceipt,
                worker_calls: 0,
            };
            let (started, _) = begin_attempt(&plan, &plan_id.sha256, &slot, &mut runtime).unwrap();
            let mut preserved = Vec::new();
            if boundary >= 1 {
                let raw = RawAttempt::new(
                    started.provenance.clone(),
                    AttemptOutcome::Rejected {
                        stage: FailureStage::Execution,
                        diagnostic: "crash-boundary raw".into(),
                        rerun_required: true,
                    },
                )
                .unwrap();
                let raw_id = publish_new(&plan.artifact_dir, &raw).unwrap();
                preserved.push((raw_id.path.clone(), std::fs::read(&raw_id.path).unwrap()));
                if boundary >= 2 {
                    let admission = publish_admission(&plan.artifact_dir, &raw_id.path).unwrap();
                    preserved.push((
                        admission.path.clone(),
                        std::fs::read(&admission.path).unwrap(),
                    ));
                }
            }

            reconcile(&plan, &plan_id.sha256).unwrap();
            for (path, bytes) in preserved {
                assert_eq!(std::fs::read(path).unwrap(), bytes);
            }
            let state = load_campaign_state(&plan, &plan_id.sha256).unwrap();
            assert_eq!(state.starts.len(), 1);
            assert_eq!(state.terminals.len(), 1);
            assert_eq!(state.cleanups.len(), 1);
            assert_eq!(state.raw_attempts.len(), if boundary == 0 { 1 } else { 2 });
            assert!(accepted_by_slot(&state).is_empty());
            std::fs::remove_dir_all(root).unwrap();
        }
    }

    #[test]
    fn reconcile_handles_terminal_cleanup_boundaries_and_refuses_replacement_inode() {
        for boundary in 0..3 {
            let (plan, plan_id, preflight, root) = controller_fixture();
            let slot = plan.slots[0].clone();
            let mut runtime = ControllerRuntime {
                preflight,
                mode: RuntimeMode::RejectedWithReceipt,
                worker_calls: 0,
            };
            let (started, started_id) =
                begin_attempt(&plan, &plan_id.sha256, &slot, &mut runtime).unwrap();
            std::fs::write(&started.database_path, b"same-size-database").unwrap();
            let raw = RawAttempt::new(
                started.provenance.clone(),
                AttemptOutcome::Inconclusive {
                    stage: FailureStage::UnknownCompletion,
                    diagnostic: "terminal boundary".into(),
                    rerun_required: true,
                },
            )
            .unwrap();
            let raw_id = publish_new(&plan.artifact_dir, &raw).unwrap();
            let (_, terminal_id) = checkpoint_attempt(
                &plan,
                &plan_id.sha256,
                &started,
                &started_id,
                &raw_id.path,
                None,
                false,
                Vec::new(),
                Vec::new(),
            )
            .unwrap();
            let terminal_bytes = std::fs::read(&terminal_id.path).unwrap();
            if boundary == 1 {
                std::fs::remove_file(&started.database_path).unwrap();
            } else if boundary == 2 {
                let replacement = plan.database_dir.join("replacement.redb");
                std::fs::write(&replacement, b"same-size-database").unwrap();
                std::fs::remove_file(&started.database_path).unwrap();
                std::fs::rename(&replacement, &started.database_path).unwrap();
            }

            let result = reconcile(&plan, &plan_id.sha256);
            assert_eq!(std::fs::read(&terminal_id.path).unwrap(), terminal_bytes);
            if boundary == 2 {
                assert!(result.is_err());
                assert!(started.database_path.exists());
            } else {
                result.unwrap();
                assert!(path_is_absent(&started.database_path).unwrap());
                let state = load_campaign_state(&plan, &plan_id.sha256).unwrap();
                assert_eq!(state.cleanups.len(), 1);
            }
            std::fs::remove_dir_all(root).unwrap();
        }
    }

    #[test]
    fn three_cleaned_accepted_slots_complete_exactly_one_cell() {
        let (plan, plan_id, preflight, root) = controller_fixture();
        let coordinate = plan
            .slots
            .iter()
            .find(|slot| {
                slot.coordinate.regime == rocksdb_spike_workload::Regime::Ingest
                    && slot.coordinate.grouping_setting == 10_000
            })
            .unwrap()
            .coordinate
            .clone();
        let slots = plan
            .slots
            .iter()
            .filter(|slot| slot.coordinate == coordinate)
            .cloned()
            .collect::<Vec<_>>();
        assert_eq!(slots.len(), 3);
        let mut runtime = ControllerRuntime {
            preflight,
            mode: RuntimeMode::AcceptedWithReceipt,
            worker_calls: 0,
        };
        for slot in &slots {
            execute_slot_with(&plan, &plan_id.sha256, slot, &mut runtime).unwrap();
        }
        let mut state = load_campaign_state(&plan, &plan_id.sha256).unwrap();
        assert_eq!(accepted_by_slot(&state).len(), 3);
        assert_eq!(state.cleanups.len(), 3);
        let cleanup_bytes = state
            .cleanups
            .values()
            .map(|(_, id)| (id.path.clone(), std::fs::read(&id.path).unwrap()))
            .collect::<Vec<_>>();
        let missing_cleanup = state.cleanups.keys().next().unwrap().clone();
        state.cleanups.remove(&missing_cleanup);
        assert!(complete_cell(&plan, &plan_id.sha256, &coordinate, &state).is_err());
        let state = load_campaign_state(&plan, &plan_id.sha256).unwrap();
        let cell_id = complete_cell(&plan, &plan_id.sha256, &coordinate, &state).unwrap();
        for (path, bytes) in cleanup_bytes {
            assert_eq!(std::fs::read(path).unwrap(), bytes);
        }
        let completed = load_campaign_state(&plan, &plan_id.sha256).unwrap();
        assert_eq!(completed.cells.len(), 1);
        assert!(completed.cells.contains_key(&coordinate));
        assert!(cell_id.path.exists());
        std::fs::remove_dir_all(root).unwrap();
    }

    fn synthetic_closure(
        plan: &CampaignPlan,
        plan_sha: &str,
    ) -> (ClosureInventory, CampaignComplete) {
        let digest = |value: usize| format!("{value:064x}");
        let attempts = plan
            .slots
            .iter()
            .enumerate()
            .map(|(index, slot)| ClosureAttempt {
                slot_id: slot.slot_id.clone(),
                repetition: slot.repetition,
                raw_sha256: digest(1_000 + index),
                admission_sha256: digest(2_000 + index),
                started_sha256: digest(3_000 + index),
                receipt_sha256: Some(digest(4_000 + index)),
                terminal_sha256: digest(5_000 + index),
                cleanup_sha256: Some(digest(6_000 + index)),
                runner: plan.runner.clone(),
                accepted: true,
            })
            .collect::<Vec<_>>();
        let coordinates = matrix_cells(&Manifest::frozen()).unwrap();
        let cells = coordinates
            .iter()
            .enumerate()
            .map(|(index, coordinate)| {
                let mut accepted = plan
                    .slots
                    .iter()
                    .filter(|slot| &slot.coordinate == coordinate)
                    .map(|slot| {
                        let attempt = attempts
                            .iter()
                            .find(|attempt| attempt.slot_id == slot.slot_id)
                            .unwrap();
                        AcceptedPair {
                            repetition: slot.repetition,
                            raw_sha256: attempt.raw_sha256.clone(),
                            admission_sha256: attempt.admission_sha256.clone(),
                        }
                    })
                    .collect::<Vec<_>>();
                accepted.sort_by_key(|pair| pair.repetition);
                ClosureCell {
                    coordinate: coordinate.clone(),
                    cell_sha256: digest(7_000 + index),
                    summary_sha256: digest(8_000 + index),
                    accepted,
                }
            })
            .collect::<Vec<_>>();
        let blocks = BLOCKS
            .into_iter()
            .enumerate()
            .map(|(index, block)| ClosureBlock {
                block,
                block_sha256: digest(9_000 + index),
                accepted_attempt_count: 96,
                cell_sha256: cells
                    .iter()
                    .filter(|cell| cell.coordinate.growth_edges == block.growth_edges())
                    .map(|cell| cell.cell_sha256.clone())
                    .collect(),
            })
            .collect::<Vec<_>>();
        let publication = digest(10_000);
        let inventory = ClosureInventory {
            attempts,
            cells,
            blocks,
            preflight_sha256: vec![plan.initial_preflight_sha256.clone()],
            failed_preflight_sha256: vec![digest(10_001)],
            raw_sha256: (0..384).map(|index| digest(1_000 + index)).collect(),
            admission_sha256: (0..384).map(|index| digest(2_000 + index)).collect(),
            publication_sha256: Some(publication.clone()),
        };
        let complete = CampaignComplete {
            schema_version: 1,
            kind: CAMPAIGN_COMPLETE_KIND.into(),
            storage_engine: STORAGE_ENGINE.into(),
            purpose: "engine_only_baseline".into(),
            campaign_plan_sha256: plan_sha.into(),
            block_complete_sha256: inventory
                .blocks
                .iter()
                .map(|block| block.block_sha256.clone())
                .collect(),
            accepted_attempt_count: 384,
            rejected_or_inconclusive_count: 0,
            preflight_sha256: inventory.preflight_sha256.clone(),
            failed_preflight_sha256: inventory.failed_preflight_sha256.clone(),
            attempt_started_sha256: inventory
                .attempts
                .iter()
                .map(|attempt| attempt.started_sha256.clone())
                .collect(),
            worker_receipt_sha256: inventory
                .attempts
                .iter()
                .filter_map(|attempt| attempt.receipt_sha256.clone())
                .collect(),
            attempt_terminal_sha256: inventory
                .attempts
                .iter()
                .map(|attempt| attempt.terminal_sha256.clone())
                .collect(),
            database_cleanup_sha256: inventory
                .attempts
                .iter()
                .filter_map(|attempt| attempt.cleanup_sha256.clone())
                .collect(),
            raw_sha256: inventory.raw_sha256.clone(),
            admission_sha256: inventory.admission_sha256.clone(),
            summary_sha256: inventory
                .cells
                .iter()
                .map(|cell| cell.summary_sha256.clone())
                .collect(),
            publication_sha256: publication,
        };
        (inventory, complete)
    }

    fn synthetic_summary_paths(plan: &CampaignPlan) -> Vec<PathBuf> {
        use crate::{CellSummary, MetricSummary, MetricValue, SummarySample};
        use rocksdb_spike_workload::RunDenominators;

        let rational = |value: u64| MetricValue::ExactRational {
            numerator_decimal: value.to_string(),
            denominator: 1,
        };
        let metric = |name: &str, value: u64| MetricSummary {
            metric: name.into(),
            sample_count: 3,
            median: rational(value),
            minimum: rational(value),
            maximum: rational(value),
            spread: rational(0),
        };
        synthetic_oracle()
            .cells
            .iter()
            .cloned()
            .enumerate()
            .map(|(index, expected)| {
                let value = expected.denominators;
                let denominators = RunDenominators {
                    input_edge_count: value.input_edge_count,
                    committed_edge_count: value.committed_edge_count,
                    self_loop_count: value.self_loop_count,
                    endpoint_read_count: value.endpoint_read_count,
                    key_mutation_count: value.key_mutation_count,
                    mutations_by_kind: value.mutations_by_kind,
                    mutations_by_table: value.mutations_by_table,
                    mutations_by_kind_and_table: value.mutations_by_kind_and_table,
                    canonical_encoded_mutation_bytes: value.canonical_encoded_mutation_bytes,
                    payload_bytes: value.payload_bytes,
                    batch_local_distinct_degree_keys_d: value.batch_local_distinct_degree_keys_d,
                    batch_local_distinct_reltypes_r: value.batch_local_distinct_reltypes_r,
                    grouping_setting: value.grouping_setting,
                    expected_physical_commit_count: Some(value.expected_physical_commit_count),
                    observed_physical_commit_count: value.expected_physical_commit_count,
                };
                let float = |name: &str, value: f64| MetricSummary {
                    metric: name.into(),
                    sample_count: 3,
                    median: MetricValue::FiniteF64 { value },
                    minimum: MetricValue::FiniteF64 { value },
                    maximum: MetricValue::FiniteF64 { value },
                    spread: MetricValue::FiniteF64 { value: 0.0 },
                };
                let summary = CellSummary {
                    schema_version: 1,
                    kind: crate::artifact::SUMMARY_KIND.into(),
                    storage_engine: STORAGE_ENGINE.into(),
                    coordinate: expected.coordinate.clone(),
                    manifest_sha256: manifest_digest(&Manifest::frozen()).unwrap(),
                    schema_identity: "grax-production-schema-24-tables-v2".into(),
                    layout_identity: plan.layout_identity.clone(),
                    writer_identity: plan.writer_identity.clone(),
                    coalescer_identity: plan.coalescer_identity.clone(),
                    baseline_label: plan.baseline_label.clone(),
                    durability: if expected.coordinate.sync {
                        crate::DURABILITY_IMMEDIATE
                    } else {
                        crate::DURABILITY_NON_EQUIVALENT
                    }
                    .into(),
                    host_manifest_id: crate::provenance::HOST_MANIFEST_ID.into(),
                    host_composite_sha256: crate::provenance::HOST_COMPOSITE_SHA256.into(),
                    filesystem_uuid: crate::provenance::FILESYSTEM_UUID.into(),
                    resources: approved_resource_envelope(),
                    cold_cache_method: "linux_drop_caches_v1".into(),
                    runner: plan.runner.clone(),
                    denominators,
                    samples: (1..=3)
                        .map(|repetition| SummarySample {
                            repetition,
                            planned_block: match expected.coordinate.growth_edges {
                                0 => 1,
                                1_000_000 => 2,
                                5_000_000 => 3,
                                10_000_000 => 4,
                                _ => unreachable!(),
                            },
                            planned_position: repetition,
                            actual_sequence: repetition,
                            raw_sha256: format!(
                                "{:064x}",
                                20_000 + index * 3 + repetition as usize
                            ),
                            admission_sha256: format!(
                                "{:064x}",
                                30_000 + index * 3 + repetition as usize
                            ),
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
                    metrics: vec![
                        float("sustained_edges_per_second", 1.0),
                        metric("commit_p50_ns", 103),
                        metric("commit_p95_ns", 103),
                        metric("commit_p99_ns", 103),
                        metric("commit_max_ns", 100),
                        metric("process_write_bytes", 1_000),
                        metric("device_write_bytes", 5_120),
                        metric("database_storage_delta_bytes", 1_000),
                        float("process_write_amplification", 1.0),
                        float("device_write_amplification", 5.12),
                    ],
                };
                publish_new(&plan.artifact_dir, &summary).unwrap().path
            })
            .collect()
    }

    #[test]
    fn production_closure_validator_accepts_exact_384_and_rejects_structural_drift() {
        let (plan, plan_id, _, root) = controller_fixture();
        let (inventory, complete) = synthetic_closure(&plan, &plan_id.sha256);
        validate_closure_inventory(&plan, &inventory, Some(&complete)).unwrap();

        let mut variants = Vec::new();
        let mut value = inventory.clone();
        value.attempts.pop();
        variants.push((value, complete.clone()));
        let mut value = inventory.clone();
        value.cells.pop();
        variants.push((value, complete.clone()));
        let mut value = inventory.clone();
        value.attempts[0].slot_id = value.attempts[1].slot_id.clone();
        variants.push((value, complete.clone()));
        let mut value = inventory.clone();
        value.cells[0].accepted[1].repetition = 1;
        variants.push((value, complete.clone()));
        let mut value = inventory.clone();
        value.attempts[0].cleanup_sha256 = None;
        variants.push((value, complete.clone()));
        let mut value = inventory.clone();
        value.attempts[0].repetition = 3;
        variants.push((value, complete.clone()));
        let mut value = inventory.clone();
        value.blocks.pop();
        variants.push((value, complete.clone()));
        let mut value = inventory.clone();
        value.blocks[0].cell_sha256[1] = value.blocks[0].cell_sha256[0].clone();
        variants.push((value, complete.clone()));
        let mut value = inventory.clone();
        value.attempts[0].runner.binary_sha256 = "f".repeat(64);
        variants.push((value, complete.clone()));
        let mut value = inventory.clone();
        value.raw_sha256.remove(0);
        let mut document = complete.clone();
        document.raw_sha256.remove(0);
        variants.push((value, document));
        let mut document = complete.clone();
        document.failed_preflight_sha256.clear();
        variants.push((inventory.clone(), document));
        let mut document = complete.clone();
        document.block_complete_sha256.pop();
        variants.push((inventory.clone(), document));

        for (value, document) in variants {
            assert!(validate_closure_inventory(&plan, &value, Some(&document)).is_err());
        }
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn publication_checkpoint_is_reused_before_campaign_complete() {
        let (plan, _, _, root) = controller_fixture();
        let summaries = synthetic_summary_paths(&plan);
        let first = publish_or_reuse_baseline(&plan.artifact_dir, &summaries, None).unwrap();
        let before = std::fs::read(&first.path).unwrap();
        let reused =
            publish_or_reuse_baseline(&plan.artifact_dir, &summaries, Some(&first)).unwrap();
        assert_eq!(reused, first);
        assert_eq!(std::fs::read(&first.path).unwrap(), before);
        assert_eq!(
            std::fs::read_dir(&plan.artifact_dir)
                .unwrap()
                .filter_map(Result::ok)
                .filter(|entry| {
                    entry
                        .file_name()
                        .to_string_lossy()
                        .starts_with(&format!("{}-", crate::artifact::PUBLICATION_KIND))
                })
                .count(),
            1
        );
        std::fs::remove_dir_all(root).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn broken_symlink_is_not_absent() {
        use std::os::unix::fs::symlink;

        let directory = std::env::temp_dir().join(format!(
            "redb-campaign-absence-{}-{}",
            std::process::id(),
            unix_now().unwrap()
        ));
        std::fs::create_dir(&directory).unwrap();
        let link = directory.join("database.redb");
        symlink(directory.join("missing"), &link).unwrap();
        assert!(!path_is_absent(&link).unwrap());
        std::fs::remove_file(link).unwrap();
        std::fs::remove_dir(directory).unwrap();
    }
}
