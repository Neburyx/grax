use crate::codec::mutation_bytes;
use crate::manifest::Regime;
use crate::operations::{ActiveTable, LogicalOperation, MutationKind, Transaction};
use crate::oracle::{GraphState, StateVerifier};
use crate::record::PayloadKind;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct CellSpec {
    pub payload: PayloadKind,
    pub sync: bool,
    pub regime: Regime,
    pub grouping_setting: u64,
    pub input_edge_start: u64,
    pub input_edge_count: u64,
    pub initial_commit_sequence: u64,
    pub expected_physical_commit_count: Option<u64>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct PhysicalCommitIdentity {
    pub sync: bool,
    pub expected_physical_commit_count: Option<u64>,
    pub observed_physical_commit_count: u64,
    pub final_commit_sequence: u64,
    pub smallest_group: u64,
    pub largest_group: u64,
    pub partial_tail_edges: u64,
    pub grouping_sha256: String,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct RunDenominators {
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
    pub expected_physical_commit_count: Option<u64>,
    pub observed_physical_commit_count: u64,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ReplayReport {
    pub cell: CellSpec,
    pub denominators: RunDenominators,
    pub expected_graph_state: GraphState,
    pub observed_graph_state: GraphState,
    pub physical_commits: PhysicalCommitIdentity,
}

pub struct PhysicalGroupingBuilder {
    cell: CellSpec,
    observed_edge_count: u64,
    grouping: GroupingAccumulator,
}

impl PhysicalGroupingBuilder {
    pub fn for_cell(cell: &CellSpec) -> Result<Self, String> {
        if cell.grouping_setting == 0 || cell.input_edge_count == 0 {
            return Err("cell grouping and input edge count must be non-zero".to_string());
        }
        if cell.expected_physical_commit_count == Some(0) {
            return Err("expected physical commit count must be non-zero".to_string());
        }
        let scheduled_commits = ceil_div(cell.input_edge_count, cell.grouping_setting)?;
        if cell.regime == Regime::Ingest
            && cell.expected_physical_commit_count != Some(scheduled_commits)
        {
            return Err(format!(
                "ingest requires declared batch schedule of {scheduled_commits} commits"
            ));
        }
        Ok(Self {
            cell: cell.clone(),
            observed_edge_count: 0,
            grouping: GroupingAccumulator::default(),
        })
    }

    pub fn observe_group(&mut self, edge_count: u64) -> Result<(), String> {
        if edge_count == 0 || edge_count > self.cell.grouping_setting {
            return Err("observed physical group violates the cell grouping cap".to_string());
        }
        if self.cell.regime == Regime::Ingest {
            if let Some(previous) = self.grouping.last {
                if previous != self.cell.grouping_setting {
                    return Err("observed ingest grouping has an early partial group".to_string());
                }
            }
        }
        self.observed_edge_count = self
            .observed_edge_count
            .checked_add(edge_count)
            .ok_or_else(|| "observed physical edge count overflowed".to_string())?;
        if self.observed_edge_count > self.cell.input_edge_count {
            return Err("observed physical groups exceed the cell input edge count".to_string());
        }
        self.grouping.add(edge_count)
    }

    pub fn finish(
        self,
        observed_final_commit_sequence: u64,
    ) -> Result<PhysicalCommitIdentity, String> {
        if self.observed_edge_count != self.cell.input_edge_count {
            return Err(format!(
                "physical grouping edge total drifted: expected {}, observed {}",
                self.cell.input_edge_count, self.observed_edge_count
            ));
        }
        if let Some(expected) = self.cell.expected_physical_commit_count {
            if self.grouping.count != expected {
                return Err(format!(
                    "physical grouping drifted: expected {expected} commits, observed {}",
                    self.grouping.count
                ));
            }
        }
        let expected_final_commit_sequence = self
            .cell
            .initial_commit_sequence
            .checked_add(self.grouping.count)
            .ok_or_else(|| "final commit sequence overflowed".to_string())?;
        if observed_final_commit_sequence != expected_final_commit_sequence {
            return Err(format!(
                "commit sequence drifted: expected {expected_final_commit_sequence}, observed {observed_final_commit_sequence}"
            ));
        }
        self.grouping.finish(
            self.cell.sync,
            self.cell.expected_physical_commit_count,
            observed_final_commit_sequence,
        )
    }
}

pub fn verify_physical_commit_identity(
    expected: &PhysicalCommitIdentity,
    observed: &PhysicalCommitIdentity,
) -> Result<(), String> {
    if expected != observed {
        return Err(format!(
            "physical commit identity mismatch: expected {expected:?}, observed {observed:?}"
        ));
    }
    Ok(())
}

pub fn replay_cell(
    cell: CellSpec,
    node_count: u64,
    reltype_cardinality: u32,
    initial_graph_state: Option<&GraphState>,
    transactions: &[Transaction],
) -> Result<ReplayReport, String> {
    replay_cell_stream(
        cell,
        node_count,
        reltype_cardinality,
        initial_graph_state,
        transactions.iter().cloned().map(Ok),
    )
}

/// Replay a cell while retaining only the current transaction and bounded oracle identities.
pub fn replay_cell_stream<I>(
    cell: CellSpec,
    node_count: u64,
    reltype_cardinality: u32,
    initial_graph_state: Option<&GraphState>,
    transactions: I,
) -> Result<ReplayReport, String>
where
    I: IntoIterator<Item = Result<Transaction, String>>,
{
    if cell.grouping_setting == 0 || cell.input_edge_count == 0 {
        return Err("cell grouping and input edge count must be non-zero".to_string());
    }
    let scheduled_commits = ceil_div(cell.input_edge_count, cell.grouping_setting)?;
    if cell.regime == Regime::Ingest
        && cell.expected_physical_commit_count != Some(scheduled_commits)
    {
        return Err(format!(
            "ingest requires declared batch schedule of {scheduled_commits} commits"
        ));
    }
    if cell.expected_physical_commit_count == Some(0) {
        return Err("expected physical commit count must be non-zero".to_string());
    }
    let initial_next_edge = initial_graph_state.map_or(0, |state| state.next_edge_id);
    let initial_edge_count = initial_graph_state.map_or(0, |state| state.edge_count);
    if cell.input_edge_start != initial_next_edge || cell.input_edge_start != initial_edge_count {
        return Err("cell edge start disagrees with initial graph metadata".to_string());
    }
    let mut denominators = RunDenominators {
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
    };
    let mut grouping = GroupingAccumulator::default();
    let mut verifier = StateVerifier::new(
        node_count,
        reltype_cardinality,
        cell.payload,
        initial_graph_state,
        cell.initial_commit_sequence,
    )?;

    for transaction in transactions {
        let transaction = transaction?;
        let index = grouping.count;
        if transaction.regime != cell.regime {
            return Err(format!("transaction {index} has the wrong regime"));
        }
        let summary = transaction.validate()?;
        if summary.edge_count == 0 || summary.edge_count > cell.grouping_setting {
            return Err(format!("transaction {index} violates declared grouping"));
        }
        if cell.regime == Regime::Ingest {
            if let Some(previous) = grouping.last {
                if previous != cell.grouping_setting {
                    return Err(format!(
                        "transaction {} is an early partial group",
                        index - 1
                    ));
                }
            }
        }
        grouping.add(summary.edge_count)?;
        verifier.apply(&transaction)?;

        checked_add_assign(
            &mut denominators.committed_edge_count,
            summary.edge_count,
            "committed edges",
        )?;
        checked_add_assign(
            &mut denominators.self_loop_count,
            summary.self_loop_count,
            "self loops",
        )?;
        checked_add_assign(
            &mut denominators.endpoint_read_count,
            summary.endpoint_read_count,
            "endpoint reads",
        )?;
        checked_add_assign(
            &mut denominators.key_mutation_count,
            summary.mutation_count,
            "key mutations",
        )?;
        checked_add_map(
            &mut denominators.mutations_by_kind,
            MutationKind::BlindPut,
            summary.blind_put_count,
        )?;
        checked_add_map(
            &mut denominators.mutations_by_kind,
            MutationKind::ReadModifyWrite,
            summary.read_modify_write_count,
        )?;
        for (&table, &count) in &summary.mutations_by_table {
            checked_add_map(&mut denominators.mutations_by_table, table, count)?;
        }
        checked_add_assign(
            &mut denominators.batch_local_distinct_degree_keys_d,
            summary.distinct_degree_keys,
            "batch-local D",
        )?;
        checked_add_assign(
            &mut denominators.batch_local_distinct_reltypes_r,
            summary.distinct_reltypes,
            "batch-local R",
        )?;
        for operation in &transaction.operations {
            if let LogicalOperation::Mutation(mutation) = operation {
                checked_add_map(
                    denominators
                        .mutations_by_kind_and_table
                        .entry(mutation.table)
                        .or_default(),
                    mutation.kind,
                    1,
                )?;
                let bytes = mutation_bytes(mutation, cell.payload)?;
                checked_add_assign(
                    &mut denominators.canonical_encoded_mutation_bytes,
                    bytes.canonical_mutation_bytes,
                    "canonical mutation bytes",
                )?;
                checked_add_assign(
                    &mut denominators.payload_bytes,
                    bytes.payload_bytes,
                    "payload bytes",
                )?;
            }
        }
    }

    let observed_commits = grouping.count;
    denominators.observed_physical_commit_count = observed_commits;
    if let Some(expected) = cell.expected_physical_commit_count {
        if observed_commits != expected {
            return Err(format!(
                "physical grouping drifted: expected {expected} commits, observed {observed_commits}"
            ));
        }
    }
    if denominators.committed_edge_count != cell.input_edge_count {
        return Err(format!(
            "committed edge count drifted: expected {}, observed {}",
            cell.input_edge_count, denominators.committed_edge_count
        ));
    }
    let (expected_graph_state, observed_graph_state, final_commit_sequence) = verifier.finish()?;
    let expected_final_commit_sequence = cell
        .initial_commit_sequence
        .checked_add(observed_commits)
        .ok_or_else(|| "final commit sequence overflowed".to_string())?;
    if final_commit_sequence != expected_final_commit_sequence {
        return Err("commit sequence does not equal initial sequence plus commits".to_string());
    }
    let physical_commits = grouping.finish(
        cell.sync,
        cell.expected_physical_commit_count,
        final_commit_sequence,
    )?;
    Ok(ReplayReport {
        cell,
        denominators,
        expected_graph_state,
        observed_graph_state,
        physical_commits,
    })
}

#[derive(Default)]
struct GroupingAccumulator {
    count: u64,
    smallest: Option<u64>,
    largest: u64,
    last: Option<u64>,
    hasher: Sha256,
}

impl GroupingAccumulator {
    fn add(&mut self, size: u64) -> Result<(), String> {
        self.count = self
            .count
            .checked_add(1)
            .ok_or_else(|| "group count overflowed".to_string())?;
        self.smallest = Some(self.smallest.map_or(size, |value| value.min(size)));
        self.largest = self.largest.max(size);
        self.last = Some(size);
        self.hasher.update(size.to_be_bytes());
        Ok(())
    }

    fn finish(
        self,
        sync: bool,
        expected: Option<u64>,
        final_commit_sequence: u64,
    ) -> Result<PhysicalCommitIdentity, String> {
        Ok(PhysicalCommitIdentity {
            sync,
            expected_physical_commit_count: expected,
            observed_physical_commit_count: self.count,
            final_commit_sequence,
            smallest_group: self
                .smallest
                .ok_or_else(|| "grouping is empty".to_string())?,
            largest_group: self.largest,
            partial_tail_edges: self.last.ok_or_else(|| "grouping is empty".to_string())?,
            grouping_sha256: self
                .hasher
                .finalize()
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect(),
        })
    }
}

fn ceil_div(value: u64, divisor: u64) -> Result<u64, String> {
    let quotient = value / divisor;
    quotient
        .checked_add(u64::from(value % divisor != 0))
        .ok_or_else(|| "physical commit calculation overflowed".to_string())
}

fn checked_add_assign(target: &mut u64, value: u64, label: &str) -> Result<(), String> {
    *target = target
        .checked_add(value)
        .ok_or_else(|| format!("{label} overflowed"))?;
    Ok(())
}

fn checked_add_map<K: Ord + Copy>(
    map: &mut BTreeMap<K, u64>,
    key: K,
    value: u64,
) -> Result<(), String> {
    let slot = map.entry(key).or_default();
    checked_add_assign(slot, value, "denominator census")
}
