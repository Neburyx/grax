use crate::generator::EdgeInput;
use crate::manifest::Regime;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum MutationKind {
    BlindPut,
    ReadModifyWrite,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ActiveTable {
    Meta,
    Edges,
    OutAdj,
    InAdj,
    OutPair,
    Degree,
    StatReltypeCount,
    SelfLoopDegree,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Direction {
    Outgoing,
    Incoming,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum MetaKey {
    NextEdge,
    EdgeCount,
    CommitSeq,
}

#[derive(Clone, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(tag = "shape", rename_all = "snake_case")]
pub enum LogicalKey {
    Meta {
        key: MetaKey,
    },
    Edge {
        edge: u64,
    },
    Adjacency {
        node: u64,
        reltype: u32,
        edge: u64,
    },
    EndpointPair {
        src: u64,
        dst: u64,
        reltype: u32,
        edge: u64,
    },
    Degree {
        node: u64,
        direction: Direction,
        reltype: u32,
    },
    Reltype {
        reltype: u32,
    },
    SelfLoop {
        node: u64,
        reltype: u32,
    },
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(tag = "operand", rename_all = "snake_case")]
pub enum LogicalValue {
    AllocateEdge { edge_id: u64, delta: u64 },
    CounterDelta { delta: u64 },
    EdgeRecord { edge: EdgeInput },
    Node { node: u64 },
    Unit,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct LogicalRead {
    pub node: u64,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct LogicalMutation {
    pub table: ActiveTable,
    pub kind: MutationKind,
    pub key: LogicalKey,
    pub value: LogicalValue,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(tag = "operation", rename_all = "snake_case")]
pub enum LogicalOperation {
    EndpointRead(LogicalRead),
    Mutation(LogicalMutation),
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct Transaction {
    pub regime: Regime,
    pub edges: Vec<EdgeInput>,
    pub operations: Vec<LogicalOperation>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct TransactionSummary {
    pub regime: Regime,
    pub edge_count: u64,
    pub self_loop_count: u64,
    pub endpoint_read_count: u64,
    pub mutation_count: u64,
    pub blind_put_count: u64,
    pub read_modify_write_count: u64,
    pub distinct_degree_keys: u64,
    pub distinct_reltypes: u64,
    pub mutations_by_table: BTreeMap<ActiveTable, u64>,
}

impl Transaction {
    pub fn summary(&self) -> Result<TransactionSummary, String> {
        let edge_count = u64::try_from(self.edges.len())
            .map_err(|_| "edge count does not fit u64".to_string())?;
        let self_loop_count = u64::try_from(
            self.edges
                .iter()
                .filter(|edge| edge.src == edge.dst)
                .count(),
        )
        .map_err(|_| "self-loop count does not fit u64".to_string())?;
        let endpoint_read_count = u64::try_from(
            self.operations
                .iter()
                .filter(|operation| matches!(operation, LogicalOperation::EndpointRead(_)))
                .count(),
        )
        .map_err(|_| "endpoint-read count does not fit u64".to_string())?;
        let mutations: Vec<_> = self
            .operations
            .iter()
            .filter_map(|operation| match operation {
                LogicalOperation::Mutation(mutation) => Some(mutation),
                LogicalOperation::EndpointRead(_) => None,
            })
            .collect();
        let mutation_count = u64::try_from(mutations.len())
            .map_err(|_| "mutation count does not fit u64".to_string())?;
        let blind_put_count = count_mutations(&mutations, MutationKind::BlindPut)?;
        let read_modify_write_count = count_mutations(&mutations, MutationKind::ReadModifyWrite)?;
        let mut mutations_by_table = BTreeMap::new();
        for mutation in &mutations {
            checked_increment(&mut mutations_by_table, mutation.table)?;
        }
        let degree_keys = self
            .edges
            .iter()
            .flat_map(|edge| {
                [
                    (edge.src, Direction::Outgoing, edge.reltype),
                    (edge.dst, Direction::Incoming, edge.reltype),
                ]
            })
            .collect::<BTreeSet<_>>();
        let reltypes = self
            .edges
            .iter()
            .map(|edge| edge.reltype)
            .collect::<BTreeSet<_>>();
        Ok(TransactionSummary {
            regime: self.regime.clone(),
            edge_count,
            self_loop_count,
            endpoint_read_count,
            mutation_count,
            blind_put_count,
            read_modify_write_count,
            distinct_degree_keys: u64::try_from(degree_keys.len())
                .map_err(|_| "D does not fit u64".to_string())?,
            distinct_reltypes: u64::try_from(reltypes.len())
                .map_err(|_| "R does not fit u64".to_string())?,
            mutations_by_table,
        })
    }

    pub fn validate(&self) -> Result<TransactionSummary, String> {
        if self.edges.is_empty() {
            return Err("physical transaction cannot contain zero edges".to_string());
        }
        if self
            .edges
            .iter()
            .any(|edge| edge.self_loop != (edge.src == edge.dst))
        {
            return Err("self-loop marker disagrees with edge endpoints".to_string());
        }
        validate_sequence(self)?;
        let summary = self.summary()?;
        let expected_reads = checked_mul(summary.edge_count, 2, "endpoint reads")?;
        if summary.endpoint_read_count != expected_reads {
            return Err(format!(
                "endpoint-read formula drifted: expected {expected_reads}, observed {}",
                summary.endpoint_read_count
            ));
        }
        let expected_mutations = match self.regime {
            Regime::Server => checked_add(
                checked_add(
                    checked_mul(summary.edge_count, 9, "server per-edge mutations")?,
                    summary.self_loop_count,
                    "server self-loop mutations",
                )?,
                1,
                "server commit-sequence mutation",
            )?,
            Regime::Ingest => checked_add(
                checked_add(
                    checked_add(
                        checked_add(
                            checked_mul(summary.edge_count, 6, "ingest per-edge mutations")?,
                            summary.distinct_degree_keys,
                            "ingest degree mutations",
                        )?,
                        summary.distinct_reltypes,
                        "ingest reltype mutations",
                    )?,
                    summary.self_loop_count,
                    "ingest self-loop mutations",
                )?,
                1,
                "ingest commit-sequence mutation",
            )?,
        };
        if summary.mutation_count != expected_mutations {
            return Err(format!(
                "mutation formula drifted: expected {expected_mutations}, observed {}",
                summary.mutation_count
            ));
        }
        let expected_blind_puts = checked_mul(summary.edge_count, 4, "blind puts")?;
        let expected_rmw = expected_mutations
            .checked_sub(expected_blind_puts)
            .ok_or_else(|| "expected RMW count underflowed".to_string())?;
        if summary.blind_put_count != expected_blind_puts
            || summary.read_modify_write_count != expected_rmw
        {
            return Err(format!(
                "mutation-kind census drifted: expected {expected_blind_puts} blind puts and \
                 {expected_rmw} RMWs, observed {} and {}",
                summary.blind_put_count, summary.read_modify_write_count
            ));
        }
        let expected_tables = expected_table_census(&summary)?;
        if summary.mutations_by_table != expected_tables {
            return Err(format!(
                "per-table mutation census drifted: expected {expected_tables:?}, observed {:?}",
                summary.mutations_by_table
            ));
        }
        Ok(summary)
    }
}

fn expected_table_census(
    summary: &TransactionSummary,
) -> Result<BTreeMap<ActiveTable, u64>, String> {
    let mut expected = BTreeMap::new();
    expected.insert(
        ActiveTable::Meta,
        checked_add(
            checked_mul(summary.edge_count, 2, "per-edge metadata")?,
            1,
            "commit metadata",
        )?,
    );
    for table in [
        ActiveTable::Edges,
        ActiveTable::OutAdj,
        ActiveTable::InAdj,
        ActiveTable::OutPair,
    ] {
        expected.insert(table, summary.edge_count);
    }
    expected.insert(
        ActiveTable::Degree,
        match summary.regime {
            Regime::Server => checked_mul(summary.edge_count, 2, "server degree mutations")?,
            Regime::Ingest => summary.distinct_degree_keys,
        },
    );
    expected.insert(
        ActiveTable::StatReltypeCount,
        match summary.regime {
            Regime::Server => summary.edge_count,
            Regime::Ingest => summary.distinct_reltypes,
        },
    );
    if summary.self_loop_count > 0 {
        expected.insert(ActiveTable::SelfLoopDegree, summary.self_loop_count);
    }
    Ok(expected)
}

fn validate_sequence(transaction: &Transaction) -> Result<(), String> {
    let mut cursor = OperationCursor::new(&transaction.operations);
    match transaction.regime {
        Regime::Server => {
            for edge in &transaction.edges {
                validate_endpoint_reads(&mut cursor, edge)?;
                validate_immediate_mutations(&mut cursor, edge)?;
                cursor.expect(mutation(
                    ActiveTable::Degree,
                    MutationKind::ReadModifyWrite,
                    degree_key(edge.src, Direction::Outgoing, edge.reltype),
                    LogicalValue::CounterDelta { delta: 1 },
                ))?;
                cursor.expect(mutation(
                    ActiveTable::Degree,
                    MutationKind::ReadModifyWrite,
                    degree_key(edge.dst, Direction::Incoming, edge.reltype),
                    LogicalValue::CounterDelta { delta: 1 },
                ))?;
                cursor.expect(mutation(
                    ActiveTable::StatReltypeCount,
                    MutationKind::ReadModifyWrite,
                    LogicalKey::Reltype {
                        reltype: edge.reltype,
                    },
                    LogicalValue::CounterDelta { delta: 1 },
                ))?;
                validate_self_loop(&mut cursor, edge)?;
            }
        }
        Regime::Ingest => {
            let mut degree = BTreeMap::new();
            let mut reltypes = BTreeMap::new();
            for edge in &transaction.edges {
                validate_endpoint_reads(&mut cursor, edge)?;
                validate_immediate_mutations(&mut cursor, edge)?;
                validate_self_loop(&mut cursor, edge)?;
                checked_add_to(
                    &mut degree,
                    (edge.src, Direction::Outgoing, edge.reltype),
                    1,
                )?;
                checked_add_to(
                    &mut degree,
                    (edge.dst, Direction::Incoming, edge.reltype),
                    1,
                )?;
                checked_add_to(&mut reltypes, edge.reltype, 1)?;
            }
            for ((node, direction, reltype), delta) in degree {
                cursor.expect(mutation(
                    ActiveTable::Degree,
                    MutationKind::ReadModifyWrite,
                    degree_key(node, direction, reltype),
                    LogicalValue::CounterDelta { delta },
                ))?;
            }
            for (reltype, delta) in reltypes {
                cursor.expect(mutation(
                    ActiveTable::StatReltypeCount,
                    MutationKind::ReadModifyWrite,
                    LogicalKey::Reltype { reltype },
                    LogicalValue::CounterDelta { delta },
                ))?;
            }
        }
    }
    cursor.expect(mutation(
        ActiveTable::Meta,
        MutationKind::ReadModifyWrite,
        LogicalKey::Meta {
            key: MetaKey::CommitSeq,
        },
        LogicalValue::CounterDelta { delta: 1 },
    ))?;
    cursor.finish()
}

fn validate_endpoint_reads(
    cursor: &mut OperationCursor<'_>,
    edge: &EdgeInput,
) -> Result<(), String> {
    cursor.expect(LogicalOperation::EndpointRead(LogicalRead {
        node: edge.src,
    }))?;
    cursor.expect(LogicalOperation::EndpointRead(LogicalRead {
        node: edge.dst,
    }))
}

fn validate_immediate_mutations(
    cursor: &mut OperationCursor<'_>,
    edge: &EdgeInput,
) -> Result<(), String> {
    for operation in [
        mutation(
            ActiveTable::Meta,
            MutationKind::ReadModifyWrite,
            LogicalKey::Meta {
                key: MetaKey::NextEdge,
            },
            LogicalValue::AllocateEdge {
                edge_id: edge.edge_id,
                delta: 1,
            },
        ),
        mutation(
            ActiveTable::Meta,
            MutationKind::ReadModifyWrite,
            LogicalKey::Meta {
                key: MetaKey::EdgeCount,
            },
            LogicalValue::CounterDelta { delta: 1 },
        ),
        mutation(
            ActiveTable::Edges,
            MutationKind::BlindPut,
            LogicalKey::Edge { edge: edge.edge_id },
            LogicalValue::EdgeRecord { edge: *edge },
        ),
        mutation(
            ActiveTable::OutAdj,
            MutationKind::BlindPut,
            LogicalKey::Adjacency {
                node: edge.src,
                reltype: edge.reltype,
                edge: edge.edge_id,
            },
            LogicalValue::Node { node: edge.dst },
        ),
        mutation(
            ActiveTable::InAdj,
            MutationKind::BlindPut,
            LogicalKey::Adjacency {
                node: edge.dst,
                reltype: edge.reltype,
                edge: edge.edge_id,
            },
            LogicalValue::Node { node: edge.src },
        ),
        mutation(
            ActiveTable::OutPair,
            MutationKind::BlindPut,
            LogicalKey::EndpointPair {
                src: edge.src,
                dst: edge.dst,
                reltype: edge.reltype,
                edge: edge.edge_id,
            },
            LogicalValue::Unit,
        ),
    ] {
        cursor.expect(operation)?;
    }
    Ok(())
}

fn validate_self_loop(cursor: &mut OperationCursor<'_>, edge: &EdgeInput) -> Result<(), String> {
    if edge.self_loop {
        cursor.expect(mutation(
            ActiveTable::SelfLoopDegree,
            MutationKind::ReadModifyWrite,
            LogicalKey::SelfLoop {
                node: edge.src,
                reltype: edge.reltype,
            },
            LogicalValue::CounterDelta { delta: 1 },
        ))?;
    }
    Ok(())
}

struct OperationCursor<'a> {
    operations: &'a [LogicalOperation],
    position: usize,
}

impl<'a> OperationCursor<'a> {
    fn new(operations: &'a [LogicalOperation]) -> Self {
        Self {
            operations,
            position: 0,
        }
    }

    fn expect(&mut self, expected: LogicalOperation) -> Result<(), String> {
        let observed = self
            .operations
            .get(self.position)
            .ok_or_else(|| format!("missing logical operation at position {}", self.position))?;
        if observed != &expected {
            return Err(format!(
                "logical operation drift at position {}: expected {expected:?}, observed \
                 {observed:?}",
                self.position
            ));
        }
        self.position += 1;
        Ok(())
    }

    fn finish(self) -> Result<(), String> {
        if self.position != self.operations.len() {
            return Err(format!(
                "{} unexpected logical operations remain after validation",
                self.operations.len() - self.position
            ));
        }
        Ok(())
    }
}

pub fn server_transaction(edges: &[EdgeInput]) -> Result<Transaction, String> {
    let transaction = build_transaction(Regime::Server, edges)?;
    transaction.validate()?;
    Ok(transaction)
}

pub fn ingest_transaction(edges: &[EdgeInput]) -> Result<Transaction, String> {
    let transaction = build_transaction(Regime::Ingest, edges)?;
    transaction.validate()?;
    Ok(transaction)
}

fn build_transaction(regime: Regime, edges: &[EdgeInput]) -> Result<Transaction, String> {
    if edges.is_empty() {
        return Err("physical transaction cannot contain zero edges".to_string());
    }
    if edges
        .iter()
        .any(|edge| edge.self_loop != (edge.src == edge.dst))
    {
        return Err("self-loop marker disagrees with edge endpoints".to_string());
    }
    let operations = match regime {
        Regime::Server => build_server(edges),
        Regime::Ingest => build_ingest(edges)?,
    };
    Ok(Transaction {
        regime,
        edges: edges.to_vec(),
        operations,
    })
}

fn build_server(edges: &[EdgeInput]) -> Vec<LogicalOperation> {
    let mut operations = Vec::new();
    for edge in edges {
        push_endpoint_reads(&mut operations, edge);
        push_immediate_mutations(&mut operations, edge);
        operations.push(mutation(
            ActiveTable::Degree,
            MutationKind::ReadModifyWrite,
            degree_key(edge.src, Direction::Outgoing, edge.reltype),
            LogicalValue::CounterDelta { delta: 1 },
        ));
        operations.push(mutation(
            ActiveTable::Degree,
            MutationKind::ReadModifyWrite,
            degree_key(edge.dst, Direction::Incoming, edge.reltype),
            LogicalValue::CounterDelta { delta: 1 },
        ));
        operations.push(mutation(
            ActiveTable::StatReltypeCount,
            MutationKind::ReadModifyWrite,
            LogicalKey::Reltype {
                reltype: edge.reltype,
            },
            LogicalValue::CounterDelta { delta: 1 },
        ));
        push_self_loop(&mut operations, edge);
    }
    push_commit_seq(&mut operations);
    operations
}

fn build_ingest(edges: &[EdgeInput]) -> Result<Vec<LogicalOperation>, String> {
    let mut operations = Vec::new();
    let mut degree = BTreeMap::new();
    let mut reltypes = BTreeMap::new();
    for edge in edges {
        push_endpoint_reads(&mut operations, edge);
        push_immediate_mutations(&mut operations, edge);
        push_self_loop(&mut operations, edge);
        checked_add_to(
            &mut degree,
            (edge.src, Direction::Outgoing, edge.reltype),
            1,
        )?;
        checked_add_to(
            &mut degree,
            (edge.dst, Direction::Incoming, edge.reltype),
            1,
        )?;
        checked_add_to(&mut reltypes, edge.reltype, 1)?;
    }
    for ((node, direction, reltype), delta) in degree {
        operations.push(mutation(
            ActiveTable::Degree,
            MutationKind::ReadModifyWrite,
            degree_key(node, direction, reltype),
            LogicalValue::CounterDelta { delta },
        ));
    }
    for (reltype, delta) in reltypes {
        operations.push(mutation(
            ActiveTable::StatReltypeCount,
            MutationKind::ReadModifyWrite,
            LogicalKey::Reltype { reltype },
            LogicalValue::CounterDelta { delta },
        ));
    }
    push_commit_seq(&mut operations);
    Ok(operations)
}

fn push_endpoint_reads(operations: &mut Vec<LogicalOperation>, edge: &EdgeInput) {
    operations.push(LogicalOperation::EndpointRead(LogicalRead {
        node: edge.src,
    }));
    operations.push(LogicalOperation::EndpointRead(LogicalRead {
        node: edge.dst,
    }));
}

fn push_immediate_mutations(operations: &mut Vec<LogicalOperation>, edge: &EdgeInput) {
    operations.extend([
        mutation(
            ActiveTable::Meta,
            MutationKind::ReadModifyWrite,
            LogicalKey::Meta {
                key: MetaKey::NextEdge,
            },
            LogicalValue::AllocateEdge {
                edge_id: edge.edge_id,
                delta: 1,
            },
        ),
        mutation(
            ActiveTable::Meta,
            MutationKind::ReadModifyWrite,
            LogicalKey::Meta {
                key: MetaKey::EdgeCount,
            },
            LogicalValue::CounterDelta { delta: 1 },
        ),
        mutation(
            ActiveTable::Edges,
            MutationKind::BlindPut,
            LogicalKey::Edge { edge: edge.edge_id },
            LogicalValue::EdgeRecord { edge: *edge },
        ),
        mutation(
            ActiveTable::OutAdj,
            MutationKind::BlindPut,
            LogicalKey::Adjacency {
                node: edge.src,
                reltype: edge.reltype,
                edge: edge.edge_id,
            },
            LogicalValue::Node { node: edge.dst },
        ),
        mutation(
            ActiveTable::InAdj,
            MutationKind::BlindPut,
            LogicalKey::Adjacency {
                node: edge.dst,
                reltype: edge.reltype,
                edge: edge.edge_id,
            },
            LogicalValue::Node { node: edge.src },
        ),
        mutation(
            ActiveTable::OutPair,
            MutationKind::BlindPut,
            LogicalKey::EndpointPair {
                src: edge.src,
                dst: edge.dst,
                reltype: edge.reltype,
                edge: edge.edge_id,
            },
            LogicalValue::Unit,
        ),
    ]);
}

fn push_self_loop(operations: &mut Vec<LogicalOperation>, edge: &EdgeInput) {
    if edge.self_loop {
        operations.push(mutation(
            ActiveTable::SelfLoopDegree,
            MutationKind::ReadModifyWrite,
            LogicalKey::SelfLoop {
                node: edge.src,
                reltype: edge.reltype,
            },
            LogicalValue::CounterDelta { delta: 1 },
        ));
    }
}

fn push_commit_seq(operations: &mut Vec<LogicalOperation>) {
    operations.push(mutation(
        ActiveTable::Meta,
        MutationKind::ReadModifyWrite,
        LogicalKey::Meta {
            key: MetaKey::CommitSeq,
        },
        LogicalValue::CounterDelta { delta: 1 },
    ));
}

fn degree_key(node: u64, direction: Direction, reltype: u32) -> LogicalKey {
    LogicalKey::Degree {
        node,
        direction,
        reltype,
    }
}

fn mutation(
    table: ActiveTable,
    kind: MutationKind,
    key: LogicalKey,
    value: LogicalValue,
) -> LogicalOperation {
    LogicalOperation::Mutation(LogicalMutation {
        table,
        kind,
        key,
        value,
    })
}

fn count_mutations(mutations: &[&LogicalMutation], kind: MutationKind) -> Result<u64, String> {
    u64::try_from(
        mutations
            .iter()
            .filter(|mutation| mutation.kind == kind)
            .count(),
    )
    .map_err(|_| "mutation-kind count does not fit u64".to_string())
}

fn checked_increment<K: Ord>(counts: &mut BTreeMap<K, u64>, key: K) -> Result<(), String> {
    let entry = counts.entry(key).or_default();
    *entry = entry
        .checked_add(1)
        .ok_or_else(|| "mutation census overflowed".to_string())?;
    Ok(())
}

fn checked_add_to<K: Ord>(counts: &mut BTreeMap<K, u64>, key: K, delta: u64) -> Result<(), String> {
    let entry = counts.entry(key).or_default();
    *entry = entry
        .checked_add(delta)
        .ok_or_else(|| "logical counter delta overflowed".to_string())?;
    Ok(())
}

fn checked_mul(left: u64, right: u64, field: &str) -> Result<u64, String> {
    left.checked_mul(right)
        .ok_or_else(|| format!("{field} overflowed"))
}

fn checked_add(left: u64, right: u64, field: &str) -> Result<u64, String> {
    left.checked_add(right)
        .ok_or_else(|| format!("{field} overflowed"))
}
