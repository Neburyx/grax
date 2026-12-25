use crate::tables;
use redb::{Database, Durability, ReadableDatabase, ReadableTable, ReadableTableMetadata};
use rocksdb_spike_workload::{
    bootstrap_summary, encode_edge_record, k_degree, k_node_ty, k_out, k_pair,
    materialize_edge_record, ActiveTable, Direction, EndpointBootstrapStream, LogicalKey,
    LogicalMutation, LogicalOperation, LogicalValue, Manifest, MetaKey, ObservedStateBuilder,
    PayloadKind, Transaction, UNCHANGED_TABLE_NAMES,
};
use std::path::Path;
use std::time::{Duration, Instant};

#[derive(Debug)]
pub(crate) struct CommittedTransaction {
    pub(crate) committed_edges: u64,
    pub(crate) commit_latency: Duration,
}

pub(crate) struct RedbAdapter {
    database: Database,
    payload: PayloadKind,
    sync: bool,
    endpoint_reads: u64,
}

impl RedbAdapter {
    pub(crate) fn create(
        path: &Path,
        cache_bytes: usize,
        manifest: &Manifest,
        payload: PayloadKind,
        sync: bool,
    ) -> Result<Self, String> {
        tables::validate_mapping(manifest)?;
        let summary = bootstrap_summary(manifest)?;
        Self::create_with_nodes(
            path,
            cache_bytes,
            payload,
            sync,
            summary.node_count,
            EndpointBootstrapStream::new(manifest)?,
        )
    }

    fn create_with_nodes<I>(
        path: &Path,
        cache_bytes: usize,
        payload: PayloadKind,
        sync: bool,
        node_count: u64,
        nodes_to_insert: I,
    ) -> Result<Self, String>
    where
        I: IntoIterator<Item = rocksdb_spike_workload::BootstrapNode>,
    {
        let database = redb::Builder::new()
            .set_cache_size(cache_bytes)
            .create(path)
            .map_err(tables::error)?;
        let mut write = database.begin_write().map_err(tables::error)?;
        write
            .set_durability(Durability::Immediate)
            .map_err(tables::error)?;
        tables::init_all(&write)?;
        {
            let mut metadata = write.open_table(tables::META).map_err(tables::error)?;
            tables::write_meta(&mut metadata, tables::M_SCHEMA_VERSION, 2)?;
            tables::write_meta_u128(&mut metadata, tables::M_UUID, 0)?;
            tables::write_meta(&mut metadata, tables::M_NEXT_NODE, node_count)?;
            tables::write_meta(&mut metadata, tables::M_NODE_COUNT, node_count)?;
            tables::write_meta(&mut metadata, tables::M_NEXT_EDGE, 0)?;
            tables::write_meta(&mut metadata, tables::M_EDGE_COUNT, 0)?;
            tables::write_meta(&mut metadata, tables::M_COMMIT_SEQ, 0)?;
            tables::write_meta(&mut metadata, tables::M_NEXT_LABEL, 0)?;
            tables::write_meta(&mut metadata, tables::M_NEXT_RELTYPE, 0)?;
            tables::write_meta(&mut metadata, tables::M_NEXT_PROPKEY, 0)?;
            tables::write_meta(&mut metadata, tables::M_NEXT_INDEX, 0)?;
            tables::write_meta(&mut metadata, tables::M_NEXT_INDEX_JOB, 0)?;
            tables::write_meta(&mut metadata, tables::M_MAX_DEGREE_UPPER_BOUND, 0)?;
        }
        {
            let mut nodes = write.open_table(tables::NODES).map_err(tables::error)?;
            for node in nodes_to_insert {
                if nodes
                    .insert(node.node_id, node.encoded_record.as_slice())
                    .map_err(tables::error)?
                    .is_some()
                {
                    return Err(format!("bootstrap node {} already exists", node.node_id));
                }
            }
        }
        write.commit().map_err(tables::error)?;
        Ok(Self {
            database,
            payload,
            sync,
            endpoint_reads: 0,
        })
    }

    pub(crate) fn apply(
        &mut self,
        transaction: &Transaction,
    ) -> Result<CommittedTransaction, String> {
        let summary = transaction.validate()?;
        let mut write = self.database.begin_write().map_err(tables::error)?;
        write
            .set_durability(if self.sync {
                Durability::Immediate
            } else {
                Durability::None
            })
            .map_err(tables::error)?;
        let mut transaction_reads = 0u64;
        match transaction.regime {
            rocksdb_spike_workload::Regime::Ingest => {
                let _inactive = IngestInactiveTables::open(&write)?;
                let mut opened = OpenTables::new(&write, self.payload, true)?;
                opened.apply_operations(&transaction.operations, &mut transaction_reads)?;
            }
            rocksdb_spike_workload::Regime::Server => {
                // The production server path opens its working set once per logical edge,
                // even when ADR-087 places several queued writes in one physical commit.
                // The final commit-sequence update is then made once for that shared commit.
                let body_end = transaction.operations.len() - 1;
                let mut starts = transaction.operations[..body_end]
                    .iter()
                    .enumerate()
                    .filter_map(|(index, operation)| {
                        (matches!(operation, LogicalOperation::EndpointRead(_))
                            && (index == 0
                                || !matches!(
                                    transaction.operations[index - 1],
                                    LogicalOperation::EndpointRead(_)
                                )))
                        .then_some(index)
                    })
                    .collect::<Vec<_>>();
                if starts.len() != transaction.edges.len() {
                    return Err("validated server edge partition count drifted".into());
                }
                starts.push(body_end);
                for (edge, bounds) in transaction.edges.iter().zip(starts.windows(2)) {
                    let [start, next] = [bounds[0], bounds[1]];
                    let mut opened = OpenTables::new(&write, self.payload, edge.self_loop)?;
                    opened.apply_operations(
                        &transaction.operations[start..next],
                        &mut transaction_reads,
                    )?;
                }
                let mut metadata = tracked_open("meta", write.open_table(tables::META))?;
                apply_commit_sequence(&mut metadata, &transaction.operations[body_end])?;
            }
        }
        if transaction_reads != summary.endpoint_read_count {
            return Err("executed endpoint-read count disagrees with the transaction".into());
        }
        let commit_started = Instant::now();
        write.commit().map_err(tables::error)?;
        let commit_latency = commit_started.elapsed();
        self.endpoint_reads = self
            .endpoint_reads
            .checked_add(transaction_reads)
            .ok_or_else(|| "run endpoint-read count overflowed".to_string())?;
        Ok(CommittedTransaction {
            committed_edges: summary.edge_count,
            commit_latency,
        })
    }

    pub(crate) fn endpoint_reads(&self) -> u64 {
        self.endpoint_reads
    }

    pub(crate) fn stored_commit_sequence(&self) -> Result<u64, String> {
        let read = self.database.begin_read().map_err(tables::error)?;
        let metadata = read.open_table(tables::META).map_err(tables::error)?;
        tables::read_meta(&metadata, tables::M_COMMIT_SEQ)
    }

    pub(crate) fn scan_state(
        &self,
        node_count: u64,
        reltype_cardinality: u32,
    ) -> Result<rocksdb_spike_workload::GraphState, String> {
        let read = self.database.begin_read().map_err(tables::error)?;
        let mut observed =
            ObservedStateBuilder::new(self.payload, node_count, reltype_cardinality)?;
        scan_observed_state(&read, &mut observed)?;
        observed.finish()
    }
}

/// Production-shaped table working set. Ingest retains this across the complete
/// accumulator batch; server creates one per logical queued write.
struct OpenTables<'txn> {
    payload: PayloadKind,
    meta: redb::Table<'txn, &'static str, &'static [u8]>,
    nodes: redb::Table<'txn, u64, &'static [u8]>,
    edges: redb::Table<'txn, u64, &'static [u8]>,
    out_adj: redb::Table<'txn, &'static [u8; 20], u64>,
    in_adj: redb::Table<'txn, &'static [u8; 20], u64>,
    out_pair: redb::Table<'txn, &'static [u8; 28], ()>,
    degree: redb::Table<'txn, &'static [u8; 13], u64>,
    stat_reltype_count: redb::Table<'txn, u32, u64>,
    self_loop_degree: Option<redb::Table<'txn, &'static [u8; 12], u64>>,
}

impl<'txn> OpenTables<'txn> {
    fn new(
        write: &'txn redb::WriteTransaction,
        payload: PayloadKind,
        open_self_loop: bool,
    ) -> Result<Self, String> {
        Ok(Self {
            payload,
            meta: tracked_open("meta", write.open_table(tables::META))?,
            nodes: tracked_open("nodes", write.open_table(tables::NODES))?,
            edges: tracked_open("edges", write.open_table(tables::EDGES))?,
            out_adj: tracked_open("out_adj", write.open_table(tables::OUT_ADJ))?,
            in_adj: tracked_open("in_adj", write.open_table(tables::IN_ADJ))?,
            out_pair: tracked_open("out_pair", write.open_table(tables::OUT_PAIR))?,
            degree: tracked_open("degree", write.open_table(tables::DEGREE))?,
            stat_reltype_count: tracked_open(
                "stat_reltype_count",
                write.open_table(tables::STAT_RELTYPE_COUNT),
            )?,
            self_loop_degree: open_self_loop
                .then(|| {
                    tracked_open(
                        "self_loop_degree",
                        write.open_table(tables::SELF_LOOP_DEGREE),
                    )
                })
                .transpose()?,
        })
    }

    fn apply_operations(
        &mut self,
        operations: &[LogicalOperation],
        transaction_reads: &mut u64,
    ) -> Result<(), String> {
        for operation in operations {
            match operation {
                LogicalOperation::EndpointRead(read) => {
                    if self.nodes.get(read.node).map_err(tables::error)?.is_none() {
                        return Err(format!("endpoint {} is missing from redb", read.node));
                    }
                    *transaction_reads = transaction_reads
                        .checked_add(1)
                        .ok_or_else(|| "endpoint-read count overflowed".to_string())?;
                }
                LogicalOperation::Mutation(mutation) => self.apply_mutation(mutation)?,
            }
        }
        Ok(())
    }

    fn apply_mutation(&mut self, mutation: &LogicalMutation) -> Result<(), String> {
        match (&mutation.table, &mutation.key, &mutation.value) {
            (
                ActiveTable::Meta,
                LogicalKey::Meta {
                    key: MetaKey::NextEdge,
                },
                LogicalValue::AllocateEdge { edge_id, delta: 1 },
            ) => {
                let current = tables::read_meta(&self.meta, tables::M_NEXT_EDGE)?;
                if current != *edge_id {
                    return Err(format!(
                        "redb edge allocator drifted: expected {edge_id}, observed {current}"
                    ));
                }
                let next = current
                    .checked_add(1)
                    .ok_or_else(|| "next edge id overflowed".to_string())?;
                tables::write_meta(&mut self.meta, tables::M_NEXT_EDGE, next)
            }
            (
                ActiveTable::Meta,
                LogicalKey::Meta {
                    key: MetaKey::EdgeCount,
                },
                LogicalValue::CounterDelta { delta },
            ) => bump_meta_table(&mut self.meta, tables::M_EDGE_COUNT, *delta),
            (
                ActiveTable::Meta,
                LogicalKey::Meta {
                    key: MetaKey::CommitSeq,
                },
                LogicalValue::CounterDelta { delta },
            ) => bump_meta_table(&mut self.meta, tables::M_COMMIT_SEQ, *delta),
            (
                ActiveTable::Edges,
                LogicalKey::Edge { edge },
                LogicalValue::EdgeRecord { edge: value },
            ) => {
                if value.edge_id != *edge {
                    return Err("edge record id disagrees with its redb key".into());
                }
                let encoded = encode_edge_record(&materialize_edge_record(*value, self.payload))?;
                if self
                    .edges
                    .insert(*edge, encoded.as_slice())
                    .map_err(tables::error)?
                    .is_some()
                {
                    return Err("blind put unexpectedly replaced an existing edges key".into());
                }
                Ok(())
            }
            (
                ActiveTable::OutAdj,
                LogicalKey::Adjacency {
                    node,
                    reltype,
                    edge,
                },
                LogicalValue::Node { node: destination },
            ) => {
                let key = k_out(*node, *reltype, *edge);
                if self
                    .out_adj
                    .insert(&key, *destination)
                    .map_err(tables::error)?
                    .is_some()
                {
                    return Err("blind put unexpectedly replaced an existing out_adj key".into());
                }
                Ok(())
            }
            (
                ActiveTable::InAdj,
                LogicalKey::Adjacency {
                    node,
                    reltype,
                    edge,
                },
                LogicalValue::Node { node: source },
            ) => {
                let key = k_out(*node, *reltype, *edge);
                if self
                    .in_adj
                    .insert(&key, *source)
                    .map_err(tables::error)?
                    .is_some()
                {
                    return Err("blind put unexpectedly replaced an existing in_adj key".into());
                }
                Ok(())
            }
            (
                ActiveTable::OutPair,
                LogicalKey::EndpointPair {
                    src,
                    dst,
                    reltype,
                    edge,
                },
                LogicalValue::Unit,
            ) => {
                let key = k_pair(*src, *dst, *reltype, *edge);
                if self
                    .out_pair
                    .insert(&key, ())
                    .map_err(tables::error)?
                    .is_some()
                {
                    return Err("blind put unexpectedly replaced an existing out_pair key".into());
                }
                Ok(())
            }
            (
                ActiveTable::Degree,
                LogicalKey::Degree {
                    node,
                    direction,
                    reltype,
                },
                LogicalValue::CounterDelta { delta },
            ) => {
                let direction = match direction {
                    Direction::Outgoing => 0,
                    Direction::Incoming => 1,
                };
                let key = k_degree(*node, direction, *reltype);
                bump_fixed(&mut self.degree, &key, *delta, "degree")
            }
            (
                ActiveTable::StatReltypeCount,
                LogicalKey::Reltype { reltype },
                LogicalValue::CounterDelta { delta },
            ) => bump_numeric(
                &mut self.stat_reltype_count,
                *reltype,
                *delta,
                "stat_reltype_count",
            ),
            (
                ActiveTable::SelfLoopDegree,
                LogicalKey::SelfLoop { node, reltype },
                LogicalValue::CounterDelta { delta },
            ) => {
                let key = k_node_ty(*node, *reltype);
                bump_fixed(
                    self.self_loop_degree.as_mut().ok_or_else(|| {
                        "self-loop table was not opened for a loop edge".to_string()
                    })?,
                    &key,
                    *delta,
                    "self_loop_degree",
                )
            }
            _ => Err("unsupported logical mutation reached the redb adapter".into()),
        }
    }
}

/// The current production ingest path opens these index-maintenance tables once
/// even though the frozen edge workload does not mutate them. Retaining the same
/// open census prevents the baseline from silently omitting that fixed batch cost.
struct IngestInactiveTables<'txn> {
    _label_index: redb::Table<'txn, &'static [u8; 12], ()>,
    _stat_label_count: redb::Table<'txn, u32, u64>,
    _index_by_definition: redb::Table<'txn, &'static [u8; 8], &'static [u8; 8]>,
    _index_catalog: redb::Table<'txn, &'static [u8; 8], &'static [u8]>,
    _prop_index: redb::Table<'txn, &'static [u8], ()>,
    _stat_index_entry_count: redb::Table<'txn, &'static [u8; 8], u64>,
    _stat_index_distinct_count: redb::Table<'txn, &'static [u8; 8], u64>,
    _index_jobs: redb::Table<'txn, u32, &'static [u8]>,
}

impl<'txn> IngestInactiveTables<'txn> {
    fn open(write: &'txn redb::WriteTransaction) -> Result<Self, String> {
        Ok(Self {
            _label_index: tracked_open("label_index", write.open_table(tables::LABEL_INDEX))?,
            _stat_label_count: tracked_open(
                "stat_label_count",
                write.open_table(tables::STAT_LABEL_COUNT),
            )?,
            _index_by_definition: tracked_open(
                "index_by_definition",
                write.open_table(tables::INDEX_BY_DEFINITION),
            )?,
            _index_catalog: tracked_open("index_catalog", write.open_table(tables::INDEX_CATALOG))?,
            _prop_index: tracked_open("prop_index", write.open_table(tables::PROP_INDEX))?,
            _stat_index_entry_count: tracked_open(
                "stat_index_entry_count",
                write.open_table(tables::STAT_INDEX_ENTRY_COUNT),
            )?,
            _stat_index_distinct_count: tracked_open(
                "stat_index_distinct_count",
                write.open_table(tables::STAT_INDEX_DISTINCT_COUNT),
            )?,
            _index_jobs: tracked_open("index_jobs", write.open_table(tables::INDEX_JOBS))?,
        })
    }
}

fn tracked_open<T>(name: &'static str, result: Result<T, redb::TableError>) -> Result<T, String> {
    #[cfg(test)]
    OPEN_CENSUS.with(|census| census.borrow_mut().push(name));
    #[cfg(not(test))]
    let _ = name;
    result.map_err(tables::error)
}

#[cfg(test)]
thread_local! {
    static OPEN_CENSUS: std::cell::RefCell<Vec<&'static str>> = const { std::cell::RefCell::new(Vec::new()) };
}

fn apply_commit_sequence(
    metadata: &mut redb::Table<'_, &'static str, &'static [u8]>,
    operation: &LogicalOperation,
) -> Result<(), String> {
    match operation {
        LogicalOperation::Mutation(LogicalMutation {
            table: ActiveTable::Meta,
            key: LogicalKey::Meta {
                key: MetaKey::CommitSeq,
            },
            value: LogicalValue::CounterDelta { delta },
            ..
        }) => bump_meta_table(metadata, tables::M_COMMIT_SEQ, *delta),
        _ => Err("validated server transaction lacks its final commit sequence mutation".into()),
    }
}

fn scan_observed_state(
    read: &redb::ReadTransaction,
    observed: &mut ObservedStateBuilder,
) -> Result<(), String> {
    {
        let table = read.open_table(tables::NODES).map_err(tables::error)?;
        for entry in table.iter().map_err(tables::error)? {
            let (key, value) = entry.map_err(tables::error)?;
            observed.observe_node(key.value(), value.value())?;
        }
    }
    {
        let table = read.open_table(tables::EDGES).map_err(tables::error)?;
        for entry in table.iter().map_err(tables::error)? {
            let (key, value) = entry.map_err(tables::error)?;
            observed.observe_edge_record(key.value(), value.value())?;
        }
    }
    {
        let table = read.open_table(tables::OUT_ADJ).map_err(tables::error)?;
        for entry in table.iter().map_err(tables::error)? {
            let (key, value) = entry.map_err(tables::error)?;
            observed.observe_out_adjacency(*key.value(), value.value())?;
        }
    }
    {
        let table = read.open_table(tables::IN_ADJ).map_err(tables::error)?;
        for entry in table.iter().map_err(tables::error)? {
            let (key, value) = entry.map_err(tables::error)?;
            observed.observe_in_adjacency(*key.value(), value.value())?;
        }
    }
    {
        let table = read.open_table(tables::OUT_PAIR).map_err(tables::error)?;
        for entry in table.iter().map_err(tables::error)? {
            let (key, _) = entry.map_err(tables::error)?;
            observed.observe_endpoint_pair(*key.value())?;
        }
    }
    {
        let table = read.open_table(tables::DEGREE).map_err(tables::error)?;
        for entry in table.iter().map_err(tables::error)? {
            let (key, value) = entry.map_err(tables::error)?;
            observed.observe_degree(*key.value(), value.value())?;
        }
    }
    {
        let table = read
            .open_table(tables::STAT_RELTYPE_COUNT)
            .map_err(tables::error)?;
        for entry in table.iter().map_err(tables::error)? {
            let (key, value) = entry.map_err(tables::error)?;
            observed.observe_reltype_count(key.value(), value.value())?;
        }
    }
    {
        let table = read
            .open_table(tables::SELF_LOOP_DEGREE)
            .map_err(tables::error)?;
        for entry in table.iter().map_err(tables::error)? {
            let (key, value) = entry.map_err(tables::error)?;
            observed.observe_self_loop_count(*key.value(), value.value())?;
        }
    }
    {
        let metadata = read.open_table(tables::META).map_err(tables::error)?;
        observed.set_metadata(
            tables::read_meta(&metadata, tables::M_NEXT_NODE)?,
            tables::read_meta(&metadata, tables::M_NODE_COUNT)?,
            tables::read_meta(&metadata, tables::M_NEXT_EDGE)?,
            tables::read_meta(&metadata, tables::M_EDGE_COUNT)?,
        )?;
    }
    for name in UNCHANGED_TABLE_NAMES {
        observed.observe_inactive_table(name, inactive_len(&read, name)?)?;
    }
    Ok(())
}

#[cfg(test)]
fn bump_meta(write: &redb::WriteTransaction, key: &'static str, delta: u64) -> Result<(), String> {
    let mut table = write.open_table(tables::META).map_err(tables::error)?;
    bump_meta_table(&mut table, key, delta)
}

fn bump_meta_table(
    table: &mut redb::Table<'_, &'static str, &'static [u8]>,
    key: &'static str,
    delta: u64,
) -> Result<(), String> {
    let current = tables::read_meta(table, key)?;
    let next = current
        .checked_add(delta)
        .ok_or_else(|| format!("metadata {key:?} overflowed"))?;
    tables::write_meta(table, key, next)
}

fn bump_fixed<const N: usize>(
    table: &mut redb::Table<'_, &'static [u8; N], u64>,
    key: &[u8; N],
    delta: u64,
    name: &str,
) -> Result<(), String> {
    let current = table
        .get(key)
        .map_err(tables::error)?
        .map_or(0, |value| value.value());
    let next = current
        .checked_add(delta)
        .ok_or_else(|| format!("{name} counter overflowed"))?;
    table.insert(key, next).map_err(tables::error)?;
    Ok(())
}

fn bump_numeric(
    table: &mut redb::Table<'_, u32, u64>,
    key: u32,
    delta: u64,
    name: &str,
) -> Result<(), String> {
    let current = table
        .get(key)
        .map_err(tables::error)?
        .map_or(0, |value| value.value());
    let next = current
        .checked_add(delta)
        .ok_or_else(|| format!("{name} counter overflowed"))?;
    table.insert(key, next).map_err(tables::error)?;
    Ok(())
}

fn inactive_len(read: &redb::ReadTransaction, name: &str) -> Result<u64, String> {
    let len = match name {
        "label_fwd" => read
            .open_table(tables::LABEL_FWD)
            .map_err(tables::error)?
            .len(),
        "label_rev" => read
            .open_table(tables::LABEL_REV)
            .map_err(tables::error)?
            .len(),
        "reltype_fwd" => read
            .open_table(tables::RELTYPE_FWD)
            .map_err(tables::error)?
            .len(),
        "reltype_rev" => read
            .open_table(tables::RELTYPE_REV)
            .map_err(tables::error)?
            .len(),
        "propkey_fwd" => read
            .open_table(tables::PROPKEY_FWD)
            .map_err(tables::error)?
            .len(),
        "propkey_rev" => read
            .open_table(tables::PROPKEY_REV)
            .map_err(tables::error)?
            .len(),
        "label_index" => read
            .open_table(tables::LABEL_INDEX)
            .map_err(tables::error)?
            .len(),
        "stat_label_count" => read
            .open_table(tables::STAT_LABEL_COUNT)
            .map_err(tables::error)?
            .len(),
        "index_by_definition" => read
            .open_table(tables::INDEX_BY_DEFINITION)
            .map_err(tables::error)?
            .len(),
        "index_catalog" => read
            .open_table(tables::INDEX_CATALOG)
            .map_err(tables::error)?
            .len(),
        "prop_index" => read
            .open_table(tables::PROP_INDEX)
            .map_err(tables::error)?
            .len(),
        "index_next_generation" => read
            .open_table(tables::INDEX_NEXT_GENERATION)
            .map_err(tables::error)?
            .len(),
        "stat_index_entry_count" => read
            .open_table(tables::STAT_INDEX_ENTRY_COUNT)
            .map_err(tables::error)?
            .len(),
        "stat_index_distinct_count" => read
            .open_table(tables::STAT_INDEX_DISTINCT_COUNT)
            .map_err(tables::error)?
            .len(),
        "index_jobs" => read
            .open_table(tables::INDEX_JOBS)
            .map_err(tables::error)?
            .len(),
        _ => return Err(format!("unknown inactive table {name:?}")),
    }
    .map_err(tables::error)?;
    Ok(len)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rocksdb_spike_workload::{
        encode_node_record, ingest_transaction, minimal_node_record, replay_cell,
        server_transaction, verify_graph_state, BootstrapNode, CellSpec, EdgeInput,
        PhysicalGroupingBuilder, Regime,
    };
    use std::time::{SystemTime, UNIX_EPOCH};

    fn path(label: &str) -> std::path::PathBuf {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        std::path::PathBuf::from(format!(
            "/bench/rocksdb-redb-baseline-unit-{label}-{}-{nonce}.redb",
            std::process::id()
        ))
    }

    fn nodes(count: u64) -> Vec<BootstrapNode> {
        let encoded_record = encode_node_record(&minimal_node_record()).unwrap();
        (0..count)
            .map(|node_id| BootstrapNode {
                node_id,
                encoded_record: encoded_record.clone(),
            })
            .collect()
    }

    fn edge(edge_id: u64, src: u64, dst: u64, self_loop: bool) -> EdgeInput {
        EdgeInput {
            edge_id,
            src,
            dst,
            reltype: edge_id as u32,
            property_seed: 0x1234 + edge_id,
            self_loop,
        }
    }

    fn take_open_census() -> Vec<&'static str> {
        OPEN_CENSUS.with(|census| std::mem::take(&mut *census.borrow_mut()))
    }

    #[test]
    fn table_open_census_matches_current_server_and_ingest_paths() {
        let server_path = path("server-open-census");
        let mut server = RedbAdapter::create_with_nodes(
            &server_path,
            16 * 1024 * 1024,
            PayloadKind::ImdbThreeProperty,
            true,
            2,
            nodes(2),
        )
        .unwrap();
        take_open_census();
        server
            .apply(&server_transaction(&[edge(0, 0, 1, false)]).unwrap())
            .unwrap();
        assert_eq!(
            take_open_census(),
            [
                "meta",
                "nodes",
                "edges",
                "out_adj",
                "in_adj",
                "out_pair",
                "degree",
                "stat_reltype_count",
                "meta",
            ]
        );
        server
            .apply(&server_transaction(&[edge(1, 1, 1, true)]).unwrap())
            .unwrap();
        assert_eq!(
            take_open_census(),
            [
                "meta",
                "nodes",
                "edges",
                "out_adj",
                "in_adj",
                "out_pair",
                "degree",
                "stat_reltype_count",
                "self_loop_degree",
                "meta",
            ]
        );
        drop(server);
        std::fs::remove_file(server_path).unwrap();

        let ingest_path = path("ingest-open-census");
        let mut ingest = RedbAdapter::create_with_nodes(
            &ingest_path,
            16 * 1024 * 1024,
            PayloadKind::ImdbThreeProperty,
            true,
            2,
            nodes(2),
        )
        .unwrap();
        take_open_census();
        ingest
            .apply(&ingest_transaction(&[edge(0, 0, 1, false)]).unwrap())
            .unwrap();
        assert_eq!(
            take_open_census(),
            [
                "label_index",
                "stat_label_count",
                "index_by_definition",
                "index_catalog",
                "prop_index",
                "stat_index_entry_count",
                "stat_index_distinct_count",
                "index_jobs",
                "meta",
                "nodes",
                "edges",
                "out_adj",
                "in_adj",
                "out_pair",
                "degree",
                "stat_reltype_count",
                "self_loop_degree",
            ]
        );
        drop(ingest);
        std::fs::remove_file(ingest_path).unwrap();
    }

    #[test]
    fn real_redb_executes_both_regimes_payloads_and_durability_branches() {
        for payload in [
            PayloadKind::ImdbThreeProperty,
            PayloadKind::GraxbenchOneProperty,
        ] {
            for sync in [true, false] {
                for regime in [Regime::Server, Regime::Ingest] {
                    let label = format!("matrix-{payload:?}-{sync}-{regime:?}");
                    let database_path = path(&label);
                    let mut adapter = RedbAdapter::create_with_nodes(
                        &database_path,
                        16 * 1024 * 1024,
                        payload,
                        sync,
                        4,
                        nodes(4),
                    )
                    .unwrap();
                    let edges = [edge(0, 0, 1, false), edge(1, 2, 2, true)];
                    let transaction = match regime {
                        Regime::Server => server_transaction(&edges).unwrap(),
                        Regime::Ingest => ingest_transaction(&edges).unwrap(),
                    };
                    adapter.apply(&transaction).unwrap();
                    let expected = replay_cell(
                        CellSpec {
                            payload,
                            sync,
                            regime,
                            grouping_setting: 2,
                            input_edge_start: 0,
                            input_edge_count: 2,
                            initial_commit_sequence: 0,
                            expected_physical_commit_count: Some(1),
                        },
                        4,
                        8,
                        None,
                        &[transaction],
                    )
                    .unwrap();
                    let observed = adapter.scan_state(4, 8).unwrap();
                    verify_graph_state(&expected.expected_graph_state, &observed).unwrap();
                    assert_eq!(adapter.endpoint_reads(), 4);
                    assert_eq!(adapter.stored_commit_sequence().unwrap(), 1);
                    drop(adapter);
                    std::fs::remove_file(database_path).unwrap();
                }
            }
        }
    }

    #[test]
    fn malformed_and_missing_endpoint_transactions_leave_no_changes() {
        let database_path = path("reject");
        let mut adapter = RedbAdapter::create_with_nodes(
            &database_path,
            16 * 1024 * 1024,
            PayloadKind::ImdbThreeProperty,
            true,
            2,
            nodes(2),
        )
        .unwrap();
        let mut malformed = server_transaction(&[edge(0, 0, 1, false)]).unwrap();
        malformed.operations.pop();
        assert!(adapter.apply(&malformed).unwrap_err().contains("missing"));

        let absent = server_transaction(&[edge(0, 0, 9, false)]).unwrap();
        assert!(adapter.apply(&absent).unwrap_err().contains("endpoint 9"));
        assert_eq!(adapter.endpoint_reads(), 0);
        assert_eq!(adapter.stored_commit_sequence().unwrap(), 0);
        let state = adapter.scan_state(2, 8).unwrap();
        assert_eq!((state.next_edge_id, state.edge_count), (0, 0));
        drop(adapter);
        std::fs::remove_file(database_path).unwrap();
    }

    #[test]
    fn duplicate_after_metadata_mutations_rolls_back_the_whole_transaction() {
        let database_path = path("duplicate-rollback");
        let mut adapter = RedbAdapter::create_with_nodes(
            &database_path,
            16 * 1024 * 1024,
            PayloadKind::GraxbenchOneProperty,
            false,
            2,
            nodes(2),
        )
        .unwrap();
        let input = edge(0, 0, 1, false);
        {
            let write = adapter.database.begin_write().unwrap();
            let mut edges = write.open_table(tables::EDGES).unwrap();
            let encoded = encode_edge_record(&materialize_edge_record(
                input,
                PayloadKind::GraxbenchOneProperty,
            ))
            .unwrap();
            edges.insert(0, encoded.as_slice()).unwrap();
            drop(edges);
            write.commit().unwrap();
        }
        let error = adapter
            .apply(&server_transaction(&[input]).unwrap())
            .unwrap_err();
        assert!(error.contains("replaced"));
        let read = adapter.database.begin_read().unwrap();
        let meta = read.open_table(tables::META).unwrap();
        assert_eq!(tables::read_meta(&meta, tables::M_NEXT_EDGE).unwrap(), 0);
        assert_eq!(tables::read_meta(&meta, tables::M_EDGE_COUNT).unwrap(), 0);
        assert_eq!(tables::read_meta(&meta, tables::M_COMMIT_SEQ).unwrap(), 0);
        drop(meta);
        drop(read);
        drop(adapter);
        std::fs::remove_file(database_path).unwrap();
    }

    #[test]
    fn redb_numeric_keys_and_stored_tuple_and_record_bytes_match_shared_codecs() {
        let database_path = path("codec");
        let mut adapter = RedbAdapter::create_with_nodes(
            &database_path,
            16 * 1024 * 1024,
            PayloadKind::ImdbThreeProperty,
            true,
            300,
            nodes(300),
        )
        .unwrap();
        let input = edge(0, 1, 256, false);
        adapter
            .apply(&server_transaction(&[input]).unwrap())
            .unwrap();
        let read = adapter.database.begin_read().unwrap();
        let nodes = read.open_table(tables::NODES).unwrap();
        let ordered = nodes
            .iter()
            .unwrap()
            .map(|entry| entry.unwrap().0.value())
            .collect::<Vec<_>>();
        assert_eq!(ordered[1], 1);
        assert_eq!(ordered[256], 256);
        let out = read.open_table(tables::OUT_ADJ).unwrap();
        assert_eq!(out.get(&k_out(1, 0, 0)).unwrap().unwrap().value(), 256);
        let pair = read.open_table(tables::OUT_PAIR).unwrap();
        assert!(pair.get(&k_pair(1, 256, 0, 0)).unwrap().is_some());
        let records = read.open_table(tables::EDGES).unwrap();
        let expected = encode_edge_record(&materialize_edge_record(
            input,
            PayloadKind::ImdbThreeProperty,
        ))
        .unwrap();
        assert_eq!(
            records.get(0).unwrap().unwrap().value(),
            expected.as_slice()
        );
        drop((records, pair, out, nodes, read));

        let mut grouping = PhysicalGroupingBuilder::for_cell(&CellSpec {
            payload: PayloadKind::ImdbThreeProperty,
            sync: true,
            regime: Regime::Server,
            grouping_setting: 1,
            input_edge_start: 0,
            input_edge_count: 1,
            initial_commit_sequence: 0,
            expected_physical_commit_count: Some(1),
        })
        .unwrap();
        grouping.observe_group(1).unwrap();
        assert!(grouping
            .finish(adapter.stored_commit_sequence().unwrap() + 1)
            .unwrap_err()
            .contains("commit sequence"));
        drop(adapter);
        std::fs::remove_file(database_path).unwrap();
    }

    #[test]
    fn an_uncommitted_redb_mutation_rolls_back_completely() {
        let database_path = path("rollback");
        let adapter = RedbAdapter::create_with_nodes(
            &database_path,
            16 * 1024 * 1024,
            PayloadKind::ImdbThreeProperty,
            true,
            2,
            nodes(2),
        )
        .unwrap();
        {
            let write = adapter.database.begin_write().unwrap();
            bump_meta(&write, tables::M_COMMIT_SEQ, 1).unwrap();
        }
        assert_eq!(adapter.stored_commit_sequence().unwrap(), 0);
        let state = adapter.scan_state(2, 8).unwrap();
        assert_eq!(state.edge_count, 0);
        drop(adapter);
        std::fs::remove_file(database_path).unwrap();
    }
}
