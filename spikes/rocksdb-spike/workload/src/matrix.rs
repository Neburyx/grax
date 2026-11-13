use crate::cell::{replay_cell_stream, CellSpec, ReplayReport};
use crate::generator::EdgeStream;
use crate::manifest::{Manifest, Regime};
use crate::operations::{
    ingest_transaction, server_transaction, ActiveTable, Direction, MutationKind, Transaction,
};
use crate::oracle::{ExpectedStateStream, GraphState};
use crate::record::PayloadKind;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};

pub const QUALIFICATION_REPLAY_EDGES: u64 = 1_001;
pub const FROZEN_OPERATION_REPLAY_SHA256: &str =
    "90e03f9c08866be0f017ada9cebdee5026af6364b20e4e34a16bd407fffe24d2";
pub const FROZEN_FULL_MATRIX_ORACLE_SHA256: &str =
    "325a5db5659172697d8d9df57adcb110ac3df130229a0f01ca9ddea73622a076";

#[derive(Clone, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
pub struct MatrixCell {
    pub payload: PayloadKind,
    pub sync: bool,
    pub growth_edges: u64,
    pub total_edges: u64,
    pub regime: Regime,
    pub grouping_setting: u64,
}

impl MatrixCell {
    pub fn transaction_stream(&self, manifest: &Manifest) -> Result<TransactionStream, String> {
        self.transaction_stream_range(manifest, 0, self.total_edges)
    }

    pub fn transaction_stream_range(
        &self,
        manifest: &Manifest,
        start: u64,
        count: u64,
    ) -> Result<TransactionStream, String> {
        validate_cell(manifest, self)?;
        let stream = EdgeStream::new(manifest, self.growth_edges)?;
        TransactionStream::new(stream, self.regime, self.grouping_setting, start, count)
    }

    pub fn cell_spec(&self, input_edge_count: u64) -> Result<CellSpec, String> {
        if input_edge_count == 0 || input_edge_count > self.total_edges {
            return Err("cell execution count is outside its declared input".to_string());
        }
        Ok(CellSpec {
            payload: self.payload,
            sync: self.sync,
            regime: self.regime,
            grouping_setting: self.grouping_setting,
            input_edge_start: 0,
            input_edge_count,
            initial_commit_sequence: 0,
            expected_physical_commit_count: Some(input_edge_count.div_ceil(self.grouping_setting)),
        })
    }
}

#[derive(Clone, Debug)]
pub struct TransactionStream {
    stream: EdgeStream,
    regime: Regime,
    grouping_setting: usize,
    next: u64,
    end: u64,
}

impl TransactionStream {
    fn new(
        stream: EdgeStream,
        regime: Regime,
        grouping_setting: u64,
        start: u64,
        count: u64,
    ) -> Result<Self, String> {
        let end = start
            .checked_add(count)
            .ok_or_else(|| "transaction stream range overflowed".to_string())?;
        if count == 0 || end > stream.len() {
            return Err(format!(
                "transaction stream range {start}..{end} exceeds 0..{}",
                stream.len()
            ));
        }
        Ok(Self {
            stream,
            regime,
            grouping_setting: usize::try_from(grouping_setting)
                .map_err(|_| "grouping setting does not fit usize".to_string())?,
            next: start,
            end,
        })
    }
}

impl Iterator for TransactionStream {
    type Item = Result<Transaction, String>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.next == self.end {
            return None;
        }
        let remaining = self.end - self.next;
        let take = remaining.min(self.grouping_setting as u64);
        let mut edges = Vec::with_capacity(take as usize);
        for ordinal in self.next..self.next + take {
            match self.stream.edge(ordinal) {
                Ok(edge) => edges.push(edge),
                Err(error) => return Some(Err(error)),
            }
        }
        self.next += take;
        Some(match self.regime {
            Regime::Server => server_transaction(&edges),
            Regime::Ingest => ingest_transaction(&edges),
        })
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let transactions = (self.end - self.next).div_ceil(self.grouping_setting as u64);
        let bounded = usize::try_from(transactions).unwrap_or(usize::MAX);
        (bounded, Some(bounded))
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct OperationReplayCell {
    pub coordinate: MatrixCell,
    pub replayed_prefix_edges: u64,
    pub report: ReplayReport,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct OperationReplayQualification {
    pub declared_cell_count: u64,
    pub replay_edge_limit: u64,
    pub cells: Vec<OperationReplayCell>,
    pub operation_replay_sha256: String,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct FullExpectedDenominators {
    pub input_edge_count: u64,
    pub committed_edge_count: u64,
    pub self_loop_count: u64,
    pub endpoint_read_count: u64,
    pub key_mutation_count: u64,
    pub mutations_by_kind: BTreeMap<MutationKind, u64>,
    pub mutations_by_table: BTreeMap<ActiveTable, u64>,
    pub mutations_by_kind_and_table: BTreeMap<ActiveTable, BTreeMap<MutationKind, u64>>,
    pub canonical_encoded_mutation_bytes: u64,
    pub payload_bytes: u64,
    pub batch_local_distinct_degree_keys_d: u64,
    pub batch_local_distinct_reltypes_r: u64,
    pub grouping_setting: u64,
    pub expected_physical_commit_count: u64,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct FullCellOracle {
    pub coordinate: MatrixCell,
    pub denominators: FullExpectedDenominators,
    pub expected_graph_state: GraphState,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct FullMatrixOracle {
    pub cells: Vec<FullCellOracle>,
    pub full_oracle_sha256: String,
}

pub fn full_matrix_oracle(manifest: &Manifest) -> Result<FullMatrixOracle, String> {
    let fixture: FullCheckpointFixture =
        serde_json::from_str(include_str!("../data/full-matrix-checkpoints.json"))
            .map_err(|error| format!("full-matrix checkpoint fixture is invalid: {error}"))?;
    if fixture.states.len() != 8 || fixture.groupings.len() != 32 {
        return Err("full-matrix checkpoint fixture has the wrong census".to_string());
    }
    let states = fixture
        .states
        .into_iter()
        .map(|checkpoint| {
            crate::validate_graph_state(&checkpoint.state)?;
            Ok((
                (checkpoint.payload, checkpoint.total_edges),
                (checkpoint.payload_bytes, checkpoint.state),
            ))
        })
        .collect::<Result<BTreeMap<_, _>, String>>()?;
    let groupings = fixture
        .groupings
        .into_iter()
        .map(|checkpoint| {
            (
                (
                    checkpoint.regime,
                    checkpoint.grouping_setting,
                    checkpoint.total_edges,
                ),
                (checkpoint.d, checkpoint.r),
            )
        })
        .collect::<BTreeMap<_, _>>();
    if states.len() != 8 || groupings.len() != 32 {
        return Err("full-matrix checkpoint fixture contains duplicate keys".to_string());
    }
    let mut cells = Vec::with_capacity(128);
    for coordinate in matrix_cells(manifest)? {
        let (payload_bytes, state) = states
            .get(&(coordinate.payload, coordinate.total_edges))
            .ok_or_else(|| "full-matrix state checkpoint is missing".to_string())?;
        let &(d, r) = groupings
            .get(&(
                coordinate.regime,
                coordinate.grouping_setting,
                coordinate.total_edges,
            ))
            .ok_or_else(|| "full-matrix grouping checkpoint is missing".to_string())?;
        cells.push(FullCellOracle {
            denominators: full_denominators(&coordinate, d, r, *payload_bytes)?,
            expected_graph_state: state.clone(),
            coordinate,
        });
    }
    let oracle = FullMatrixOracle {
        cells,
        full_oracle_sha256: FROZEN_FULL_MATRIX_ORACLE_SHA256.to_string(),
    };
    verify_full_matrix_oracle(&oracle)?;
    Ok(oracle)
}

pub fn recompute_full_matrix_oracle(manifest: &Manifest) -> Result<FullMatrixOracle, String> {
    let coordinates = matrix_cells(manifest)?;
    let maximum_growth = *manifest
        .growth_edge_sweep
        .last()
        .ok_or_else(|| "growth sweep is empty".to_string())?;
    let stream = EdgeStream::new(manifest, maximum_growth)?;
    let checkpoints = manifest
        .growth_edge_sweep
        .iter()
        .map(|growth| manifest.total_edges(*growth))
        .collect::<Result<BTreeSet<_>, _>>()?;
    let mut state = ExpectedStateStream::new(stream.node_count(), manifest.reltype_cardinality)?;
    let mut payload_bytes = [0u64; 2];
    let mut batch_stats = Vec::new();
    for (regime, settings) in [
        (Regime::Server, manifest.server_coalescing_caps.as_slice()),
        (Regime::Ingest, manifest.ingest_batch_sizes.as_slice()),
    ] {
        for &setting in settings {
            batch_stats.push(BatchStats::new(regime, setting));
        }
    }
    let mut states = BTreeMap::new();
    let mut bytes_at = BTreeMap::new();
    let mut grouping_at = BTreeMap::new();

    for edge in stream.iter() {
        let widths = state.push(edge)?;
        for (total, width) in payload_bytes.iter_mut().zip(widths) {
            *total = add(*total, width, "full-matrix payload bytes")?;
        }
        for stats in &mut batch_stats {
            stats.push(edge)?;
        }
        let observed = edge.edge_id + 1;
        if checkpoints.contains(&observed) {
            for payload in [
                PayloadKind::ImdbThreeProperty,
                PayloadKind::GraxbenchOneProperty,
            ] {
                states.insert((payload, observed), state.snapshot(payload)?);
                bytes_at.insert((payload, observed), payload_bytes[payload_index(payload)]);
            }
            for stats in &batch_stats {
                grouping_at.insert((stats.regime, stats.setting, observed), stats.snapshot()?);
            }
        }
    }
    if states.len() != checkpoints.len() * 2
        || grouping_at.len() != checkpoints.len() * batch_stats.len()
    {
        return Err("not every full-matrix checkpoint was materialized".to_string());
    }

    let mut cells = Vec::with_capacity(coordinates.len());
    for coordinate in coordinates {
        let &(d, r) = grouping_at
            .get(&(
                coordinate.regime,
                coordinate.grouping_setting,
                coordinate.total_edges,
            ))
            .ok_or_else(|| "full-matrix grouping checkpoint is missing".to_string())?;
        let payload_bytes = *bytes_at
            .get(&(coordinate.payload, coordinate.total_edges))
            .ok_or_else(|| "full-matrix payload checkpoint is missing".to_string())?;
        let denominators = full_denominators(&coordinate, d, r, payload_bytes)?;
        let expected_graph_state = states
            .get(&(coordinate.payload, coordinate.total_edges))
            .ok_or_else(|| "full-matrix graph checkpoint is missing".to_string())?
            .clone();
        cells.push(FullCellOracle {
            coordinate,
            denominators,
            expected_graph_state,
        });
    }
    let mut oracle = FullMatrixOracle {
        cells,
        full_oracle_sha256: String::new(),
    };
    oracle.full_oracle_sha256 = full_matrix_oracle_digest(&oracle)?;
    verify_full_matrix_oracle(&oracle)?;
    Ok(oracle)
}

pub fn verify_full_matrix_oracle(oracle: &FullMatrixOracle) -> Result<(), String> {
    if oracle.cells.len() != 128 {
        return Err("full-matrix oracle does not contain 128 cells".to_string());
    }
    let observed = full_matrix_oracle_digest(oracle)?;
    if oracle.full_oracle_sha256 != FROZEN_FULL_MATRIX_ORACLE_SHA256
        || observed != FROZEN_FULL_MATRIX_ORACLE_SHA256
    {
        return Err(format!(
            "full-matrix oracle drifted: expected {FROZEN_FULL_MATRIX_ORACLE_SHA256}, observed {observed}"
        ));
    }
    for cell in &oracle.cells {
        crate::validate_graph_state(&cell.expected_graph_state)?;
        if cell.denominators.input_edge_count != cell.coordinate.total_edges
            || cell.denominators.committed_edge_count != cell.coordinate.total_edges
            || cell.expected_graph_state.edge_count != cell.coordinate.total_edges
        {
            return Err("full-cell state/denominators do not match coordinate total".to_string());
        }
    }
    Ok(())
}

#[derive(Deserialize)]
struct FullCheckpointFixture {
    states: Vec<StateCheckpoint>,
    groupings: Vec<GroupingCheckpoint>,
}

#[derive(Deserialize)]
struct StateCheckpoint {
    payload: PayloadKind,
    total_edges: u64,
    payload_bytes: u64,
    state: GraphState,
}

#[derive(Deserialize)]
struct GroupingCheckpoint {
    regime: Regime,
    grouping_setting: u64,
    total_edges: u64,
    d: u64,
    r: u64,
}

pub fn full_matrix_oracle_digest(oracle: &FullMatrixOracle) -> Result<String, String> {
    let mut unhashed = oracle.clone();
    unhashed.full_oracle_sha256.clear();
    let bytes = serde_json::to_vec(&unhashed)
        .map_err(|error| format!("full-matrix oracle serialization failed: {error}"))?;
    Ok(Sha256::digest(bytes)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect())
}

fn full_denominators(
    cell: &MatrixCell,
    d: u64,
    r: u64,
    payload_bytes: u64,
) -> Result<FullExpectedDenominators, String> {
    let n = cell.total_edges;
    let loops = n / 1_000;
    let commits = n.div_ceil(cell.grouping_setting);
    let mutation_count = match cell.regime {
        Regime::Server => add(
            add(mul(9, n, "server mutations")?, loops, "self loops")?,
            commits,
            "commits",
        )?,
        Regime::Ingest => add(
            add(
                add(add(mul(6, n, "ingest mutations")?, d, "D")?, r, "R")?,
                loops,
                "self loops",
            )?,
            commits,
            "commits",
        )?,
    };
    let blind = mul(4, n, "blind puts")?;
    let rmw = mutation_count
        .checked_sub(blind)
        .ok_or_else(|| "full-matrix RMW count underflowed".to_string())?;
    let mut by_table = BTreeMap::from([
        (
            ActiveTable::Meta,
            add(mul(2, n, "metadata")?, commits, "commit metadata")?,
        ),
        (ActiveTable::Edges, n),
        (ActiveTable::OutAdj, n),
        (ActiveTable::InAdj, n),
        (ActiveTable::OutPair, n),
        (
            ActiveTable::Degree,
            if cell.regime == Regime::Server {
                mul(2, n, "degree")?
            } else {
                d
            },
        ),
        (
            ActiveTable::StatReltypeCount,
            if cell.regime == Regime::Server { n } else { r },
        ),
    ]);
    if loops > 0 {
        by_table.insert(ActiveTable::SelfLoopDegree, loops);
    }
    let mut by_kind_table = BTreeMap::new();
    for (&table, &count) in &by_table {
        let kind = match table {
            ActiveTable::Edges
            | ActiveTable::OutAdj
            | ActiveTable::InAdj
            | ActiveTable::OutPair => MutationKind::BlindPut,
            _ => MutationKind::ReadModifyWrite,
        };
        by_kind_table.insert(table, BTreeMap::from([(kind, count)]));
    }
    let canonical_bytes = match cell.regime {
        Regime::Server => add(
            add(
                add(
                    payload_bytes,
                    mul(189, n, "server fixed bytes")?,
                    "server payload",
                )?,
                mul(20, loops, "loop bytes")?,
                "server loops",
            )?,
            mul(18, commits, "commit bytes")?,
            "server commits",
        )?,
        Regime::Ingest => add(
            add(
                add(
                    add(
                        payload_bytes,
                        mul(135, n, "ingest fixed bytes")?,
                        "ingest payload",
                    )?,
                    mul(21, d, "degree bytes")?,
                    "ingest degree",
                )?,
                mul(12, r, "reltype bytes")?,
                "ingest reltype",
            )?,
            add(
                mul(20, loops, "loop bytes")?,
                mul(18, commits, "commit bytes")?,
                "ingest trailing bytes",
            )?,
            "ingest trailing",
        )?,
    };
    Ok(FullExpectedDenominators {
        input_edge_count: n,
        committed_edge_count: n,
        self_loop_count: loops,
        endpoint_read_count: mul(2, n, "endpoint reads")?,
        key_mutation_count: mutation_count,
        mutations_by_kind: BTreeMap::from([
            (MutationKind::BlindPut, blind),
            (MutationKind::ReadModifyWrite, rmw),
        ]),
        mutations_by_table: by_table,
        mutations_by_kind_and_table: by_kind_table,
        canonical_encoded_mutation_bytes: canonical_bytes,
        payload_bytes,
        batch_local_distinct_degree_keys_d: d,
        batch_local_distinct_reltypes_r: r,
        grouping_setting: cell.grouping_setting,
        expected_physical_commit_count: commits,
    })
}

struct BatchStats {
    regime: Regime,
    setting: u64,
    in_batch: u64,
    degree: BTreeSet<(u64, Direction, u32)>,
    reltypes: BTreeSet<u32>,
    complete_d: u64,
    complete_r: u64,
}

impl BatchStats {
    fn new(regime: Regime, setting: u64) -> Self {
        Self {
            regime,
            setting,
            in_batch: 0,
            degree: BTreeSet::new(),
            reltypes: BTreeSet::new(),
            complete_d: 0,
            complete_r: 0,
        }
    }

    fn push(&mut self, edge: crate::EdgeInput) -> Result<(), String> {
        self.degree
            .insert((edge.src, Direction::Outgoing, edge.reltype));
        self.degree
            .insert((edge.dst, Direction::Incoming, edge.reltype));
        self.reltypes.insert(edge.reltype);
        self.in_batch = add(self.in_batch, 1, "batch size")?;
        if self.in_batch == self.setting {
            self.complete_d = add(self.complete_d, self.degree.len() as u64, "batch D")?;
            self.complete_r = add(self.complete_r, self.reltypes.len() as u64, "batch R")?;
            self.in_batch = 0;
            self.degree.clear();
            self.reltypes.clear();
        }
        Ok(())
    }

    fn snapshot(&self) -> Result<(u64, u64), String> {
        Ok((
            add(self.complete_d, self.degree.len() as u64, "checkpoint D")?,
            add(self.complete_r, self.reltypes.len() as u64, "checkpoint R")?,
        ))
    }
}

fn payload_index(payload: PayloadKind) -> usize {
    match payload {
        PayloadKind::ImdbThreeProperty => 0,
        PayloadKind::GraxbenchOneProperty => 1,
    }
}

fn add(left: u64, right: u64, label: &str) -> Result<u64, String> {
    left.checked_add(right)
        .ok_or_else(|| format!("{label} overflowed"))
}

fn mul(left: u64, right: u64, label: &str) -> Result<u64, String> {
    left.checked_mul(right)
        .ok_or_else(|| format!("{label} overflowed"))
}

pub fn matrix_cells(manifest: &Manifest) -> Result<Vec<MatrixCell>, String> {
    manifest.validate()?;
    let payloads = manifest
        .payloads
        .iter()
        .map(|payload| PayloadKind::from_manifest_name(&payload.name))
        .collect::<Result<Vec<_>, _>>()?;
    let mut cells = Vec::with_capacity(128);
    for payload in payloads {
        for sync in manifest.sync_arms.iter().map(|arm| arm.sync) {
            for &growth_edges in &manifest.growth_edge_sweep {
                let total_edges = manifest.total_edges(growth_edges)?;
                for (regime, settings) in [
                    (Regime::Server, manifest.server_coalescing_caps.as_slice()),
                    (Regime::Ingest, manifest.ingest_batch_sizes.as_slice()),
                ] {
                    for &grouping_setting in settings {
                        cells.push(MatrixCell {
                            payload,
                            sync,
                            growth_edges,
                            total_edges,
                            regime,
                            grouping_setting,
                        });
                    }
                }
            }
        }
    }
    validate_matrix(manifest, &cells)?;
    Ok(cells)
}

pub fn qualify_operation_replay(
    manifest: &Manifest,
) -> Result<OperationReplayQualification, String> {
    let cells = matrix_cells(manifest)?;
    let mut qualified = Vec::with_capacity(cells.len());
    for coordinate in cells {
        let replayed_prefix_edges = coordinate.total_edges.min(QUALIFICATION_REPLAY_EDGES);
        let stream = coordinate.transaction_stream_range(manifest, 0, replayed_prefix_edges)?;
        let edge_stream = EdgeStream::new(manifest, coordinate.growth_edges)?;
        let report = replay_cell_stream(
            coordinate.cell_spec(replayed_prefix_edges)?,
            edge_stream.node_count(),
            manifest.reltype_cardinality,
            None,
            stream,
        )?;
        qualified.push(OperationReplayCell {
            coordinate,
            replayed_prefix_edges,
            report,
        });
    }
    let mut result = OperationReplayQualification {
        declared_cell_count: u64::try_from(qualified.len())
            .map_err(|_| "matrix cell count does not fit u64".to_string())?,
        replay_edge_limit: QUALIFICATION_REPLAY_EDGES,
        cells: qualified,
        operation_replay_sha256: String::new(),
    };
    result.operation_replay_sha256 = operation_replay_digest(&result)?;
    if result.operation_replay_sha256 != FROZEN_OPERATION_REPLAY_SHA256 {
        return Err(format!(
            "matrix qualification drifted: expected {FROZEN_OPERATION_REPLAY_SHA256}, observed {}",
            result.operation_replay_sha256
        ));
    }
    Ok(result)
}

pub fn operation_replay_digest(
    qualification: &OperationReplayQualification,
) -> Result<String, String> {
    let mut unhashed = qualification.clone();
    unhashed.operation_replay_sha256.clear();
    let bytes = serde_json::to_vec(&unhashed)
        .map_err(|error| format!("matrix qualification serialization failed: {error}"))?;
    Ok(Sha256::digest(bytes)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect())
}

fn validate_matrix(manifest: &Manifest, cells: &[MatrixCell]) -> Result<(), String> {
    if cells.len() != 128 {
        return Err(format!(
            "matrix must contain 128 cells, observed {}",
            cells.len()
        ));
    }
    let unique = cells.iter().collect::<BTreeSet<_>>();
    if unique.len() != cells.len() {
        return Err("matrix contains duplicate coordinates".to_string());
    }
    for cell in cells {
        validate_cell(manifest, cell)?;
    }
    Ok(())
}

fn validate_cell(manifest: &Manifest, cell: &MatrixCell) -> Result<(), String> {
    if !manifest
        .payloads
        .iter()
        .any(|payload| payload.name == cell.payload.manifest_name())
        || !manifest.sync_arms.iter().any(|arm| arm.sync == cell.sync)
        || !manifest.growth_edge_sweep.contains(&cell.growth_edges)
        || manifest.total_edges(cell.growth_edges)? != cell.total_edges
    {
        return Err("matrix coordinate is outside the frozen manifest".to_string());
    }
    let settings = match cell.regime {
        Regime::Server => &manifest.server_coalescing_caps,
        Regime::Ingest => &manifest.ingest_batch_sizes,
    };
    if !settings.contains(&cell.grouping_setting) {
        return Err("matrix grouping is outside its regime sweep".to_string());
    }
    Ok(())
}
