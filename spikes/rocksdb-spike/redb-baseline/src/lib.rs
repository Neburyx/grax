#![forbid(unsafe_code)]

mod adapter;
pub mod admission;
pub mod artifact;
pub mod campaign;
pub mod comparison;
mod measurement;
pub mod preflight;
pub mod provenance;
pub mod publication;
mod tables;

use adapter::RedbAdapter;
use measurement::MeasurementSession;
use rocksdb_spike_workload::{
    full_matrix_oracle, manifest_digest, matrix_cells, mutation_bytes, replay_cell_stream,
    verify_graph_state, verify_manifest, verify_physical_commit_identity, CellSpec,
    FullExpectedDenominators, GraphState, LogicalOperation, Manifest, MatrixCell, MutationKind,
    PayloadKind, PhysicalCommitIdentity, PhysicalGroupingBuilder, Regime, RunDenominators,
    FROZEN_FULL_MATRIX_ORACLE_SHA256,
};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

pub use artifact::{
    canonical_bytes, content_sha256, publish_new, read_verified_artifact, record_attempt,
    AdmissionDecision, AdmissionStatus, ArtifactIdentity, AttemptOutcome, CellSummary,
    FailureStage, MetricSummary, MetricValue, RawAttempt, SummarySample,
};
pub use campaign::{
    build_campaign_plan, campaign_plan, execute_campaign_worker, finalize_campaign,
    initialize_campaign, load_campaign_state, run_campaign, status_report, verify_campaign_plan,
    verify_campaign_state, AcceptedPair, AttemptStarted, AttemptTerminal, BlockComplete,
    CampaignBlock, CampaignBlockStatus, CampaignComplete, CampaignEvent, CampaignPlan,
    CampaignSlot, CampaignState, CampaignStatus, CellComplete, DatabaseCleanup, WorkerReceipt,
};
pub use comparison::{
    assess_comparison, build_redb_candidate, exact_rerun_selection, publish_redb_candidate,
    validate_candidate, validate_candidate_with_sources, AttributionArm, CandidateEngine,
    CandidateRepetition, ComparisonCandidate, ComparisonEligibility, EligibilityStatus,
    RerunSelection,
};
pub use measurement::{
    AmplificationRatio, CommitLatencyDistribution, CounterDelta, CounterSnapshot, CounterSource,
    LatencyBucket, LatencyHistogramConfig, MeasurementScope, SustainedEdgeRate, UtcBoundary,
    WholeRunMeasurements,
};
pub use preflight::{
    approved_resource_envelope, build_preflight_record, capture_and_publish_preflight,
    capture_and_validate, capture_live_host, capture_resource_envelope, publish_preflight,
    validate_live_capture, validate_preflight_record, HostPreflightFailure, HostPreflightRecord,
    LiveHostCapture, PreflightOutcome, PublishedPreflight, QualifiedPreflight,
};
pub use provenance::{
    capture_runner_identity, seal_cold_cache, seal_host, seal_runner, validate_runner_identity,
    ColdCacheEvidence, ColdCacheOutcome, ExecutionOrder, HostQualification, ProvenanceInputs,
    ResourceEnvelope, RunProvenance,
};
pub use publication::{
    build_baseline_publication, publish_baseline, validate_baseline_publication,
    verify_baseline_publication, BaselineCellReference, BaselineLimitations, BaselinePublication,
    ResultPurpose,
};

pub const STORAGE_ENGINE: &str = "redb";
pub const REDB_VERSION: &str = "4.2.0";
pub const DURABILITY_IMMEDIATE: &str = "immediate";
pub const DURABILITY_NON_EQUIVALENT: &str = "none_non_durability_equivalent";

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct BoundedRunRequest {
    pub database_path: PathBuf,
    pub payload: PayloadKind,
    pub sync: bool,
    pub growth_edges: u64,
    pub regime: Regime,
    pub grouping_setting: u64,
    pub edge_count: u64,
    pub cache_bytes: usize,
    pub device_name: String,
    pub delete_after_verify: bool,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct VerifiedRun {
    pub storage_engine: String,
    pub redb_version: String,
    pub coordinate: MatrixCell,
    pub executed_edge_count: u64,
    pub endpoint_reads: u64,
    pub durability: String,
    pub manifest_sha256: String,
    pub full_oracle_sha256: String,
    pub expected_graph_sha256: String,
    pub observed_graph_sha256: String,
    pub physical_commits: PhysicalCommitIdentity,
    pub expected_denominators: RunDenominators,
    pub observed_denominators: RunDenominators,
    pub measurements: WholeRunMeasurements,
}

pub fn run_bounded(request: &BoundedRunRequest) -> Result<VerifiedRun, String> {
    validate_new_database_path(&request.database_path)?;
    if request.cache_bytes == 0 {
        return Err("redb cache must be non-zero".into());
    }
    if request.device_name.is_empty() || request.device_name.trim() != request.device_name {
        return Err("device name must be non-empty and have no surrounding whitespace".into());
    }
    let manifest = Manifest::frozen();
    verify_manifest(&manifest)?;
    let manifest_sha256 = manifest_digest(&manifest)?;
    let oracle = full_matrix_oracle(&manifest)?;
    if oracle.full_oracle_sha256 != FROZEN_FULL_MATRIX_ORACLE_SHA256 {
        return Err("2a full-matrix oracle digest drifted".into());
    }
    let coordinate = matrix_cells(&manifest)?
        .into_iter()
        .find(|cell| {
            cell.payload == request.payload
                && cell.sync == request.sync
                && cell.growth_edges == request.growth_edges
                && cell.regime == request.regime
                && cell.grouping_setting == request.grouping_setting
        })
        .ok_or_else(|| "requested coordinate is not in the frozen 2a matrix".to_string())?;
    let cell = coordinate.cell_spec(request.edge_count)?;
    let expected = expected_run(&manifest, &oracle, &coordinate, &cell)?;

    let execution = (|| {
        let mut adapter = RedbAdapter::create(
            &request.database_path,
            request.cache_bytes,
            &manifest,
            request.payload,
            request.sync,
        )?;
        let mut measurement =
            MeasurementSession::start(&request.database_path, &request.device_name)?;
        let mut grouping = PhysicalGroupingBuilder::for_cell(&cell)?;
        let mut observed_denominators = empty_denominators(&cell);
        let mut committed_edges = 0u64;
        let mut physical_commit_count = 0u64;
        for transaction in coordinate.transaction_stream_range(&manifest, 0, request.edge_count)? {
            let transaction = transaction?;
            let summary = transaction.validate()?;
            let committed = adapter.apply(&transaction)?;
            grouping.observe_group(committed.committed_edges)?;
            measurement.record_commit(committed.commit_latency)?;
            committed_edges = committed_edges
                .checked_add(committed.committed_edges)
                .ok_or_else(|| "measured committed-edge count overflowed".to_string())?;
            physical_commit_count = physical_commit_count
                .checked_add(1)
                .ok_or_else(|| "measured physical-commit count overflowed".to_string())?;
            observe_transaction(
                &mut observed_denominators,
                &transaction,
                &summary,
                request.payload,
            )?;
        }
        let measurements = measurement.finish(committed_edges, physical_commit_count)?;
        let observed_graph =
            adapter.scan_state(manifest.node_count()?, manifest.reltype_cardinality)?;
        verify_graph_state(&expected.graph, &observed_graph)?;
        let stored_commit_sequence = adapter.stored_commit_sequence()?;
        let physical_commits = grouping.finish(stored_commit_sequence)?;
        if let Some(expected_physical) = &expected.physical_commits {
            verify_physical_commit_identity(expected_physical, &physical_commits)?;
        }
        observed_denominators.observed_physical_commit_count =
            physical_commits.observed_physical_commit_count;
        if observed_denominators != expected.denominators {
            return Err(format!(
                "redb execution denominators drifted from 2a: expected {:?}, observed {:?}",
                expected.denominators, observed_denominators
            ));
        }
        if adapter.endpoint_reads() != observed_denominators.endpoint_read_count {
            return Err("adapter endpoint-read census disagrees with executed operations".into());
        }
        if measurements.sustained_edge_rate.committed_edges
            != observed_denominators.committed_edge_count
            || measurements.commit_latency.sample_count
                != physical_commits.observed_physical_commit_count
        {
            return Err(
                "whole-run measurement denominators disagree with verified execution".into(),
            );
        }
        Ok(VerifiedRun {
            storage_engine: STORAGE_ENGINE.to_string(),
            redb_version: REDB_VERSION.to_string(),
            coordinate,
            executed_edge_count: request.edge_count,
            endpoint_reads: adapter.endpoint_reads(),
            durability: if request.sync {
                DURABILITY_IMMEDIATE
            } else {
                DURABILITY_NON_EQUIVALENT
            }
            .to_string(),
            manifest_sha256,
            full_oracle_sha256: oracle.full_oracle_sha256,
            expected_graph_sha256: expected.graph.graph_sha256,
            observed_graph_sha256: observed_graph.graph_sha256,
            physical_commits,
            expected_denominators: expected.denominators,
            observed_denominators,
            measurements,
        })
    })();

    if execution.is_ok() && request.delete_after_verify {
        std::fs::remove_file(&request.database_path).map_err(|error| {
            format!(
                "verified database cleanup failed for {:?}: {error}",
                request.database_path
            )
        })?;
    }
    execution
}

struct ExpectedRun {
    graph: GraphState,
    denominators: RunDenominators,
    physical_commits: Option<PhysicalCommitIdentity>,
}

fn expected_run(
    manifest: &Manifest,
    oracle: &rocksdb_spike_workload::FullMatrixOracle,
    coordinate: &MatrixCell,
    cell: &CellSpec,
) -> Result<ExpectedRun, String> {
    if cell.input_edge_count == coordinate.total_edges {
        let expected = oracle
            .cells
            .iter()
            .find(|expected| expected.coordinate == *coordinate)
            .ok_or_else(|| "full-cell state is absent from the frozen oracle".to_string());
        let expected = expected?;
        let denominators = full_denominators(&expected.denominators);
        return Ok(ExpectedRun {
            graph: expected.expected_graph_state.clone(),
            denominators,
            physical_commits: None,
        });
    }
    let replay = replay_cell_stream(
        cell.clone(),
        manifest.node_count()?,
        manifest.reltype_cardinality,
        None,
        coordinate.transaction_stream_range(manifest, 0, cell.input_edge_count)?,
    )?;
    Ok(ExpectedRun {
        graph: replay.expected_graph_state,
        denominators: replay.denominators,
        physical_commits: Some(replay.physical_commits),
    })
}

pub(crate) fn full_denominators(value: &FullExpectedDenominators) -> RunDenominators {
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

fn empty_denominators(cell: &CellSpec) -> RunDenominators {
    RunDenominators {
        input_edge_count: cell.input_edge_count,
        committed_edge_count: 0,
        self_loop_count: 0,
        endpoint_read_count: 0,
        key_mutation_count: 0,
        mutations_by_kind: BTreeMap::new(),
        mutations_by_table: BTreeMap::new(),
        mutations_by_kind_and_table: BTreeMap::new(),
        canonical_encoded_mutation_bytes: 0,
        payload_bytes: 0,
        batch_local_distinct_degree_keys_d: 0,
        batch_local_distinct_reltypes_r: 0,
        grouping_setting: cell.grouping_setting,
        expected_physical_commit_count: cell.expected_physical_commit_count,
        observed_physical_commit_count: 0,
    }
}

fn observe_transaction(
    totals: &mut RunDenominators,
    transaction: &rocksdb_spike_workload::Transaction,
    summary: &rocksdb_spike_workload::TransactionSummary,
    payload: PayloadKind,
) -> Result<(), String> {
    add(
        &mut totals.committed_edge_count,
        summary.edge_count,
        "committed edges",
    )?;
    add(
        &mut totals.self_loop_count,
        summary.self_loop_count,
        "self loops",
    )?;
    add(
        &mut totals.endpoint_read_count,
        summary.endpoint_read_count,
        "endpoint reads",
    )?;
    add(
        &mut totals.key_mutation_count,
        summary.mutation_count,
        "key mutations",
    )?;
    add_map(
        &mut totals.mutations_by_kind,
        MutationKind::BlindPut,
        summary.blind_put_count,
    )?;
    add_map(
        &mut totals.mutations_by_kind,
        MutationKind::ReadModifyWrite,
        summary.read_modify_write_count,
    )?;
    for (&table, &count) in &summary.mutations_by_table {
        add_map(&mut totals.mutations_by_table, table, count)?;
    }
    add(
        &mut totals.batch_local_distinct_degree_keys_d,
        summary.distinct_degree_keys,
        "D",
    )?;
    add(
        &mut totals.batch_local_distinct_reltypes_r,
        summary.distinct_reltypes,
        "R",
    )?;
    for operation in &transaction.operations {
        if let LogicalOperation::Mutation(mutation) = operation {
            add_map(
                totals
                    .mutations_by_kind_and_table
                    .entry(mutation.table)
                    .or_default(),
                mutation.kind,
                1,
            )?;
            let bytes = mutation_bytes(mutation, payload)?;
            add(
                &mut totals.canonical_encoded_mutation_bytes,
                bytes.canonical_mutation_bytes,
                "canonical mutation bytes",
            )?;
            add(
                &mut totals.payload_bytes,
                bytes.payload_bytes,
                "payload bytes",
            )?;
        }
    }
    Ok(())
}

fn add(value: &mut u64, increment: u64, label: &str) -> Result<(), String> {
    *value = value
        .checked_add(increment)
        .ok_or_else(|| format!("{label} overflowed"))?;
    Ok(())
}

fn add_map<K: Ord + Copy>(
    map: &mut BTreeMap<K, u64>,
    key: K,
    increment: u64,
) -> Result<(), String> {
    add(
        map.entry(key).or_default(),
        increment,
        "denominator counter",
    )
}

fn validate_new_database_path(path: &Path) -> Result<(), String> {
    if path.exists() {
        return Err(format!("database target already exists: {path:?}"));
    }
    if !path.is_absolute() {
        return Err("database target must be absolute".into());
    }
    let parent = path
        .parent()
        .ok_or_else(|| "database target has no parent".to_string())?
        .canonicalize()
        .map_err(|error| format!("database parent cannot be resolved: {error}"))?;
    if !parent.starts_with("/bench") {
        return Err("database target must be on the frozen /bench filesystem".into());
    }
    Ok(())
}

pub fn validate_schema_mapping() -> Result<(), String> {
    tables::validate_mapping(&Manifest::frozen())
}
