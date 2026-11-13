use rocksdb_spike_workload::{
    bootstrap_summary, group_transactions, k_degree, k_node_ty, k_out, k_pair, replay_cell,
    verify_graph_state, verify_physical_commit_identity, ActiveTable, CellSpec, Direction,
    EdgeInput, EdgeStream, EndpointBootstrapStream, LogicalKey, LogicalOperation, LogicalValue,
    Manifest, MetaKey, ObservedStateBuilder, PayloadKind, PhysicalGroupingBuilder, Regime,
    Transaction, UNCHANGED_TABLE_NAMES,
};
use std::collections::{BTreeMap, BTreeSet};

struct MemoryAdapter {
    nodes: Vec<[u8; 2]>,
    edges: BTreeMap<u64, Vec<u8>>,
    out: BTreeMap<[u8; 20], u64>,
    incoming: BTreeMap<[u8; 20], u64>,
    pairs: BTreeSet<[u8; 28]>,
    degree: BTreeMap<[u8; 13], u64>,
    reltypes: BTreeMap<u32, u64>,
    self_loops: BTreeMap<[u8; 12], u64>,
    next_edge: u64,
    edge_count: u64,
    commit_seq: u64,
    endpoint_reads: u64,
}

impl MemoryAdapter {
    fn bootstrap(manifest: &Manifest) -> Self {
        let mut nodes = Vec::new();
        for node in EndpointBootstrapStream::new(manifest).unwrap() {
            assert_eq!(node.node_id as usize, nodes.len());
            nodes.push(node.encoded_record.try_into().unwrap());
        }
        Self {
            nodes,
            edges: BTreeMap::new(),
            out: BTreeMap::new(),
            incoming: BTreeMap::new(),
            pairs: BTreeSet::new(),
            degree: BTreeMap::new(),
            reltypes: BTreeMap::new(),
            self_loops: BTreeMap::new(),
            next_edge: 0,
            edge_count: 0,
            commit_seq: 0,
            endpoint_reads: 0,
        }
    }

    fn apply(&mut self, transaction: &Transaction, payload: PayloadKind) {
        transaction.validate().unwrap();
        for operation in &transaction.operations {
            match operation {
                LogicalOperation::EndpointRead(read) => {
                    assert!(self.nodes.get(read.node as usize).is_some());
                    self.endpoint_reads += 1;
                }
                LogicalOperation::Mutation(mutation) => {
                    match (mutation.table, &mutation.key, &mutation.value) {
                        (
                            ActiveTable::Meta,
                            LogicalKey::Meta {
                                key: MetaKey::NextEdge,
                            },
                            LogicalValue::AllocateEdge { edge_id, delta },
                        ) => {
                            assert_eq!(*edge_id, self.next_edge);
                            self.next_edge += delta;
                        }
                        (
                            ActiveTable::Meta,
                            LogicalKey::Meta {
                                key: MetaKey::EdgeCount,
                            },
                            LogicalValue::CounterDelta { delta },
                        ) => self.edge_count += delta,
                        (
                            ActiveTable::Meta,
                            LogicalKey::Meta {
                                key: MetaKey::CommitSeq,
                            },
                            LogicalValue::CounterDelta { delta },
                        ) => self.commit_seq += delta,
                        (
                            ActiveTable::Edges,
                            LogicalKey::Edge { edge },
                            LogicalValue::EdgeRecord { edge: input },
                        ) => {
                            assert!(self
                                .edges
                                .insert(
                                    *edge,
                                    rocksdb_spike_workload::encode_edge_record(
                                        &rocksdb_spike_workload::materialize_edge_record(
                                            *input, payload
                                        ),
                                    )
                                    .unwrap(),
                                )
                                .is_none());
                        }
                        (
                            ActiveTable::OutAdj,
                            LogicalKey::Adjacency {
                                node,
                                reltype,
                                edge,
                            },
                            LogicalValue::Node { node: value },
                        ) => {
                            self.out.insert(k_out(*node, *reltype, *edge), *value);
                        }
                        (
                            ActiveTable::InAdj,
                            LogicalKey::Adjacency {
                                node,
                                reltype,
                                edge,
                            },
                            LogicalValue::Node { node: value },
                        ) => {
                            self.incoming.insert(k_out(*node, *reltype, *edge), *value);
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
                            self.pairs.insert(k_pair(*src, *dst, *reltype, *edge));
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
                            *self
                                .degree
                                .entry(k_degree(*node, direction, *reltype))
                                .or_default() += delta;
                        }
                        (
                            ActiveTable::StatReltypeCount,
                            LogicalKey::Reltype { reltype },
                            LogicalValue::CounterDelta { delta },
                        ) => *self.reltypes.entry(*reltype).or_default() += delta,
                        (
                            ActiveTable::SelfLoopDegree,
                            LogicalKey::SelfLoop { node, reltype },
                            LogicalValue::CounterDelta { delta },
                        ) => {
                            *self
                                .self_loops
                                .entry(k_node_ty(*node, *reltype))
                                .or_default() += delta
                        }
                        other => panic!("unsupported mock-adapter operation: {other:?}"),
                    }
                }
            }
        }
    }

    fn observed_state(
        &self,
        payload: PayloadKind,
    ) -> Result<rocksdb_spike_workload::GraphState, String> {
        let mut builder = ObservedStateBuilder::new(payload, self.nodes.len() as u64, 8)?;
        for (node, record) in self.nodes.iter().enumerate() {
            builder.observe_node(node as u64, record)?;
        }
        for (&edge, record) in &self.edges {
            builder.observe_edge_record(edge, record)?;
        }
        for (&key, &value) in &self.out {
            builder.observe_out_adjacency(key, value)?;
        }
        for (&key, &value) in &self.incoming {
            builder.observe_in_adjacency(key, value)?;
        }
        for &key in &self.pairs {
            builder.observe_endpoint_pair(key)?;
        }
        for (&key, &value) in &self.degree {
            builder.observe_degree(key, value)?;
        }
        for (&reltype, &value) in &self.reltypes {
            builder.observe_reltype_count(reltype, value)?;
        }
        for (&key, &value) in &self.self_loops {
            builder.observe_self_loop_count(key, value)?;
        }
        builder.set_metadata(
            self.nodes.len() as u64,
            self.nodes.len() as u64,
            self.next_edge,
            self.edge_count,
        )?;
        for table in UNCHANGED_TABLE_NAMES {
            builder.observe_inactive_table(table, 0)?;
        }
        builder.finish()
    }
}

#[test]
fn downstream_adapter_bootstraps_reads_applies_and_submits_observed_state() {
    let manifest = Manifest::frozen();
    let bootstrap = bootstrap_summary(&manifest).unwrap();
    let mut adapter = MemoryAdapter::bootstrap(&manifest);
    assert_eq!(adapter.nodes.len() as u64, bootstrap.node_count);
    let stream = EdgeStream::new(&manifest, 0).unwrap();
    let edges = stream.iter().take(1_001).collect::<Vec<EdgeInput>>();
    let transactions = group_transactions(&manifest, Regime::Ingest, 100, &edges).unwrap();
    for transaction in &transactions {
        adapter.apply(transaction, PayloadKind::ImdbThreeProperty);
    }
    assert_eq!(adapter.endpoint_reads, 2_002);
    assert_eq!(adapter.commit_seq, 11);

    let expected = replay_cell(
        CellSpec {
            payload: PayloadKind::ImdbThreeProperty,
            sync: true,
            regime: Regime::Ingest,
            grouping_setting: 100,
            input_edge_start: 0,
            input_edge_count: 1_001,
            initial_commit_sequence: 0,
            expected_physical_commit_count: Some(11),
        },
        stream.node_count(),
        8,
        None,
        &transactions,
    )
    .unwrap();
    let observed = adapter
        .observed_state(PayloadKind::ImdbThreeProperty)
        .unwrap();
    verify_graph_state(&expected.expected_graph_state, &observed).unwrap();
    let mut physical = PhysicalGroupingBuilder::for_cell(&expected.cell).unwrap();
    for transaction in &transactions {
        physical
            .observe_group(transaction.edges.len() as u64)
            .unwrap();
    }
    let observed_physical = physical.finish(adapter.commit_seq).unwrap();
    verify_physical_commit_identity(&expected.physical_commits, &observed_physical).unwrap();

    let mut wrong_commit_sequence = PhysicalGroupingBuilder::for_cell(&expected.cell).unwrap();
    for transaction in &transactions {
        wrong_commit_sequence
            .observe_group(transaction.edges.len() as u64)
            .unwrap();
    }
    assert!(wrong_commit_sequence
        .finish(adapter.commit_seq + 1)
        .is_err());

    let mut oversized_group = PhysicalGroupingBuilder::for_cell(&expected.cell).unwrap();
    assert!(oversized_group.observe_group(101).is_err());
    let mut incomplete_grouping = PhysicalGroupingBuilder::for_cell(&expected.cell).unwrap();
    incomplete_grouping.observe_group(100).unwrap();
    assert!(incomplete_grouping.finish(1).is_err());

    let mut missing = observed.clone();
    missing.edge_records.contributions -= 1;
    assert!(verify_graph_state(&expected.expected_graph_state, &missing).is_err());
    let mut wrong_metadata = observed.clone();
    wrong_metadata.edge_count += 1;
    assert!(verify_graph_state(&expected.expected_graph_state, &wrong_metadata).is_err());

    let mut duplicate = ObservedStateBuilder::new(PayloadKind::ImdbThreeProperty, 1, 8).unwrap();
    duplicate.observe_endpoint_pair([0; 28]).unwrap();
    assert!(duplicate.observe_endpoint_pair([0; 28]).is_err());
    let mut missing = ObservedStateBuilder::new(PayloadKind::ImdbThreeProperty, 1, 8).unwrap();
    missing.set_metadata(1, 1, 0, 0).unwrap();
    for table in UNCHANGED_TABLE_NAMES {
        missing.observe_inactive_table(table, 0).unwrap();
    }
    assert!(missing.finish().is_err());
    let mut inactive = ObservedStateBuilder::new(PayloadKind::ImdbThreeProperty, 1, 8).unwrap();
    assert!(inactive.observe_inactive_table("prop_index", 1).is_err());
}
