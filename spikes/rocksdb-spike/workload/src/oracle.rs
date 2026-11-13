use crate::bootstrap::bootstrap_node_identity;
use crate::codec::{k_degree, k_node_ty, k_out, k_pair};
use crate::generator::EdgeInput;
use crate::operations::{
    ActiveTable, Direction, LogicalKey, LogicalMutation, LogicalOperation, LogicalValue, MetaKey,
    Transaction,
};
use crate::record::{
    encode_edge_record, encode_node_record, materialize_edge_record, minimal_node_record,
    PayloadKind,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ComponentIdentity {
    pub contributions: u64,
    pub value_total: u64,
    pub additive_sha256: String,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct IndexVisibleState {
    pub edge_records: ComponentIdentity,
    pub outgoing_adjacency: ComponentIdentity,
    pub incoming_adjacency: ComponentIdentity,
    pub endpoint_pairs: ComponentIdentity,
    pub unchanged_tables: Vec<String>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct GraphState {
    pub payload: PayloadKind,
    pub node_records: ComponentIdentity,
    pub next_node_id: u64,
    pub node_count: u64,
    pub edge_records: ComponentIdentity,
    pub outgoing_adjacency: ComponentIdentity,
    pub incoming_adjacency: ComponentIdentity,
    pub endpoint_pairs: ComponentIdentity,
    pub degree_counts: ComponentIdentity,
    pub reltype_counts: Vec<u64>,
    pub self_loop_counts: ComponentIdentity,
    pub next_edge_id: u64,
    pub edge_count: u64,
    pub index_visible: IndexVisibleState,
    pub graph_sha256: String,
}

#[derive(Clone, Debug, Default)]
pub(crate) struct ComponentAccumulator {
    contributions: u64,
    value_total: u64,
    lanes: [u64; 4],
}

impl ComponentAccumulator {
    fn from_identity(identity: &ComponentIdentity) -> Result<Self, String> {
        if identity.additive_sha256.len() != 64 {
            return Err("component identity lane width drifted".to_string());
        }
        let mut lanes = [0u64; 4];
        for (index, lane) in lanes.iter_mut().enumerate() {
            let offset = index * 16;
            *lane = u64::from_str_radix(&identity.additive_sha256[offset..offset + 16], 16)
                .map_err(|_| "component identity is not hexadecimal".to_string())?;
        }
        Ok(Self {
            contributions: identity.contributions,
            value_total: identity.value_total,
            lanes,
        })
    }

    pub(crate) fn add(
        &mut self,
        domain: &[u8],
        key: &[u8],
        value: &[u8],
        delta: u64,
    ) -> Result<(), String> {
        self.contributions = checked_add(self.contributions, delta, "component contributions")?;
        self.value_total = checked_add(self.value_total, delta, "component value total")?;
        let mut hasher = Sha256::new();
        hash_field(&mut hasher, domain)?;
        hash_field(&mut hasher, key)?;
        hash_field(&mut hasher, value)?;
        let digest = hasher.finalize();
        for (index, lane) in self.lanes.iter_mut().enumerate() {
            let offset = index * 8;
            let word = u64::from_be_bytes(
                digest[offset..offset + 8]
                    .try_into()
                    .map_err(|_| "SHA-256 lane width drifted".to_string())?,
            );
            *lane = lane.wrapping_add(word.wrapping_mul(delta));
        }
        Ok(())
    }

    pub(crate) fn finish(&self) -> ComponentIdentity {
        ComponentIdentity {
            contributions: self.contributions,
            value_total: self.value_total,
            additive_sha256: self
                .lanes
                .iter()
                .map(|lane| format!("{lane:016x}"))
                .collect(),
        }
    }
}

#[derive(Clone, Debug)]
struct StateAccumulator {
    payload: PayloadKind,
    node_count: u64,
    node_records: ComponentIdentity,
    records: ComponentAccumulator,
    out_adj: ComponentAccumulator,
    in_adj: ComponentAccumulator,
    pairs: ComponentAccumulator,
    degree: ComponentAccumulator,
    reltypes: Vec<u64>,
    self_loops: ComponentAccumulator,
    next_edge: u64,
    edge_count: u64,
    commit_seq: u64,
}

impl StateAccumulator {
    fn new(
        node_count: u64,
        reltype_cardinality: u32,
        payload: PayloadKind,
        initial: Option<&GraphState>,
        initial_commit_sequence: u64,
    ) -> Result<Self, String> {
        if node_count == 0 {
            return Err("oracle requires a non-empty endpoint domain".to_string());
        }
        if let Some(state) = initial {
            validate_graph_state(state)?;
            if state.node_count != node_count
                || state.next_node_id != node_count
                || state.reltype_counts.len() != reltype_cardinality as usize
                || state.payload != payload
            {
                return Err("initial graph state disagrees with the manifest domain".to_string());
            }
            return Ok(Self {
                payload,
                node_count,
                node_records: state.node_records.clone(),
                records: ComponentAccumulator::from_identity(&state.edge_records)?,
                out_adj: ComponentAccumulator::from_identity(&state.outgoing_adjacency)?,
                in_adj: ComponentAccumulator::from_identity(&state.incoming_adjacency)?,
                pairs: ComponentAccumulator::from_identity(&state.endpoint_pairs)?,
                degree: ComponentAccumulator::from_identity(&state.degree_counts)?,
                reltypes: state.reltype_counts.clone(),
                self_loops: ComponentAccumulator::from_identity(&state.self_loop_counts)?,
                next_edge: state.next_edge_id,
                edge_count: state.edge_count,
                commit_seq: initial_commit_sequence,
            });
        }
        let node_record = encode_node_record(&minimal_node_record())?;
        Ok(Self {
            payload,
            node_count,
            node_records: bootstrap_node_identity(node_count, &node_record)?,
            records: ComponentAccumulator::default(),
            out_adj: ComponentAccumulator::default(),
            in_adj: ComponentAccumulator::default(),
            pairs: ComponentAccumulator::default(),
            degree: ComponentAccumulator::default(),
            reltypes: vec![0; reltype_cardinality as usize],
            self_loops: ComponentAccumulator::default(),
            next_edge: 0,
            edge_count: 0,
            commit_seq: initial_commit_sequence,
        })
    }

    fn require_endpoint(&self, node: u64) -> Result<(), String> {
        if node >= self.node_count {
            return Err(format!(
                "endpoint {node} is outside fixed node domain 0..{}",
                self.node_count
            ));
        }
        Ok(())
    }

    fn add_edge(&mut self, edge: EdgeInput, payload: PayloadKind) -> Result<(), String> {
        self.require_endpoint(edge.src)?;
        self.require_endpoint(edge.dst)?;
        if edge.edge_id != self.next_edge {
            return Err(format!(
                "edge allocation drifted: expected {}, observed {}",
                self.next_edge, edge.edge_id
            ));
        }
        self.next_edge = checked_add(self.next_edge, 1, "next edge id")?;
        self.edge_count = checked_add(self.edge_count, 1, "edge count")?;
        self.add_record(edge, payload)?;
        self.add_out(edge)?;
        self.add_in(edge)?;
        self.add_pair(edge)?;
        self.add_degree(edge.src, Direction::Outgoing, edge.reltype, 1)?;
        self.add_degree(edge.dst, Direction::Incoming, edge.reltype, 1)?;
        self.add_reltype(edge.reltype, 1)?;
        if edge.src == edge.dst {
            self.add_self_loop(edge.src, edge.reltype, 1)?;
        }
        Ok(())
    }

    fn add_record(&mut self, edge: EdgeInput, payload: PayloadKind) -> Result<(), String> {
        let bytes = encode_edge_record(&materialize_edge_record(edge, payload))?;
        self.records
            .add(b"edges", &edge.edge_id.to_be_bytes(), &bytes, 1)
    }

    fn add_out(&mut self, edge: EdgeInput) -> Result<(), String> {
        self.out_adj.add(
            b"out_adj",
            &k_out(edge.src, edge.reltype, edge.edge_id),
            &edge.dst.to_be_bytes(),
            1,
        )
    }

    fn add_in(&mut self, edge: EdgeInput) -> Result<(), String> {
        self.in_adj.add(
            b"in_adj",
            &k_out(edge.dst, edge.reltype, edge.edge_id),
            &edge.src.to_be_bytes(),
            1,
        )
    }

    fn add_pair(&mut self, edge: EdgeInput) -> Result<(), String> {
        self.pairs.add(
            b"out_pair",
            &k_pair(edge.src, edge.dst, edge.reltype, edge.edge_id),
            &[],
            1,
        )
    }

    fn add_degree(
        &mut self,
        node: u64,
        direction: Direction,
        reltype: u32,
        delta: u64,
    ) -> Result<(), String> {
        self.require_endpoint(node)?;
        let direction = match direction {
            Direction::Outgoing => 0,
            Direction::Incoming => 1,
        };
        self.degree
            .add(b"degree", &k_degree(node, direction, reltype), &[], delta)
    }

    fn add_reltype(&mut self, reltype: u32, delta: u64) -> Result<(), String> {
        let slot = self
            .reltypes
            .get_mut(reltype as usize)
            .ok_or_else(|| format!("reltype {reltype} is outside the manifest cardinality"))?;
        *slot = checked_add(*slot, delta, "reltype count")?;
        Ok(())
    }

    fn add_self_loop(&mut self, node: u64, reltype: u32, delta: u64) -> Result<(), String> {
        self.require_endpoint(node)?;
        self.self_loops
            .add(b"self_loop_degree", &k_node_ty(node, reltype), &[], delta)
    }

    fn finish(&self) -> Result<GraphState, String> {
        let records = self.records.finish();
        let out = self.out_adj.finish();
        let incoming = self.in_adj.finish();
        let pairs = self.pairs.finish();
        let index_visible = IndexVisibleState {
            edge_records: records.clone(),
            outgoing_adjacency: out.clone(),
            incoming_adjacency: incoming.clone(),
            endpoint_pairs: pairs.clone(),
            unchanged_tables: UNCHANGED_TABLE_NAMES
                .iter()
                .map(|name| (*name).to_string())
                .collect(),
        };
        let mut state = GraphState {
            payload: self.payload,
            node_records: self.node_records.clone(),
            next_node_id: self.node_count,
            node_count: self.node_count,
            edge_records: records,
            outgoing_adjacency: out,
            incoming_adjacency: incoming,
            endpoint_pairs: pairs,
            degree_counts: self.degree.finish(),
            reltype_counts: self.reltypes.clone(),
            self_loop_counts: self.self_loops.finish(),
            next_edge_id: self.next_edge,
            edge_count: self.edge_count,
            index_visible,
            graph_sha256: String::new(),
        };
        state.graph_sha256 = sha_json(&state)?;
        Ok(state)
    }
}

pub(crate) struct StateVerifier {
    expected: StateAccumulator,
    observed: StateAccumulator,
    payload: PayloadKind,
}

pub(crate) struct ExpectedStateStream {
    imdb: StateAccumulator,
    graxbench_records: ComponentAccumulator,
}

impl ExpectedStateStream {
    pub(crate) fn new(node_count: u64, reltype_cardinality: u32) -> Result<Self, String> {
        Ok(Self {
            imdb: StateAccumulator::new(
                node_count,
                reltype_cardinality,
                PayloadKind::ImdbThreeProperty,
                None,
                0,
            )?,
            graxbench_records: ComponentAccumulator::default(),
        })
    }

    pub(crate) fn push(&mut self, edge: EdgeInput) -> Result<[u64; 2], String> {
        self.imdb.add_edge(edge, PayloadKind::ImdbThreeProperty)?;
        let imdb_bytes = encode_edge_record(&materialize_edge_record(
            edge,
            PayloadKind::ImdbThreeProperty,
        ))?;
        let graxbench_bytes = encode_edge_record(&materialize_edge_record(
            edge,
            PayloadKind::GraxbenchOneProperty,
        ))?;
        self.graxbench_records
            .add(b"edges", &edge.edge_id.to_be_bytes(), &graxbench_bytes, 1)?;
        Ok([
            u64::try_from(imdb_bytes.len())
                .map_err(|_| "IMDB record length does not fit u64".to_string())?,
            u64::try_from(graxbench_bytes.len())
                .map_err(|_| "graxbench record length does not fit u64".to_string())?,
        ])
    }

    pub(crate) fn snapshot(&self, payload: PayloadKind) -> Result<GraphState, String> {
        let mut state = self.imdb.finish()?;
        if payload == PayloadKind::GraxbenchOneProperty {
            state.payload = payload;
            state.edge_records = self.graxbench_records.finish();
            state.index_visible.edge_records = state.edge_records.clone();
            state.graph_sha256.clear();
            state.graph_sha256 = sha_json(&state)?;
        }
        Ok(state)
    }
}

impl StateVerifier {
    pub(crate) fn new(
        node_count: u64,
        reltype_cardinality: u32,
        payload: PayloadKind,
        initial: Option<&GraphState>,
        initial_commit_sequence: u64,
    ) -> Result<Self, String> {
        Ok(Self {
            expected: StateAccumulator::new(
                node_count,
                reltype_cardinality,
                payload,
                initial,
                initial_commit_sequence,
            )?,
            observed: StateAccumulator::new(
                node_count,
                reltype_cardinality,
                payload,
                initial,
                initial_commit_sequence,
            )?,
            payload,
        })
    }

    pub(crate) fn apply(&mut self, transaction: &Transaction) -> Result<(), String> {
        transaction.validate()?;
        for &edge in &transaction.edges {
            self.expected.add_edge(edge, self.payload)?;
        }
        let mut pending_edge = None;
        for operation in &transaction.operations {
            match operation {
                LogicalOperation::EndpointRead(read) => {
                    self.observed.require_endpoint(read.node)?
                }
                LogicalOperation::Mutation(mutation) => apply_mutation(
                    &mut self.observed,
                    &mut pending_edge,
                    mutation,
                    self.payload,
                )?,
            }
        }
        if pending_edge.is_some() {
            return Err("physical commit ended with an incomplete edge mutation set".to_string());
        }
        Ok(())
    }

    pub(crate) fn finish(self) -> Result<(GraphState, GraphState, u64), String> {
        let expected = self.expected.finish()?;
        let final_commit_sequence = self.observed.commit_seq;
        let observed = self.observed.finish()?;
        verify_graph_state(&expected, &observed)?;
        Ok((expected, observed, final_commit_sequence))
    }
}

/// Canonical, engine-neutral sink for a later adapter's sorted table scans.
pub struct ObservedStateBuilder {
    payload: PayloadKind,
    expected_node_count: u64,
    reltype_cardinality: u32,
    nodes: ComponentAccumulator,
    records: ComponentAccumulator,
    out_adj: ComponentAccumulator,
    in_adj: ComponentAccumulator,
    pairs: ComponentAccumulator,
    degree: ComponentAccumulator,
    reltypes: Vec<u64>,
    self_loops: ComponentAccumulator,
    next_node_ordinal: u64,
    last_edge: Option<u64>,
    last_out: Option<Vec<u8>>,
    last_in: Option<Vec<u8>>,
    last_pair: Option<Vec<u8>>,
    last_degree: Option<Vec<u8>>,
    last_reltype: Option<u32>,
    last_self_loop: Option<Vec<u8>>,
    metadata: Option<ObservedMetadata>,
    inactive_tables: BTreeMap<String, u64>,
    canonical_node_record: Vec<u8>,
}

#[derive(Clone, Copy)]
struct ObservedMetadata {
    next_node_id: u64,
    node_count: u64,
    next_edge_id: u64,
    edge_count: u64,
}

impl ObservedStateBuilder {
    pub fn new(
        payload: PayloadKind,
        expected_node_count: u64,
        reltype_cardinality: u32,
    ) -> Result<Self, String> {
        if expected_node_count == 0 || reltype_cardinality == 0 {
            return Err("observed-state domains must be non-zero".to_string());
        }
        Ok(Self {
            payload,
            expected_node_count,
            reltype_cardinality,
            nodes: ComponentAccumulator::default(),
            records: ComponentAccumulator::default(),
            out_adj: ComponentAccumulator::default(),
            in_adj: ComponentAccumulator::default(),
            pairs: ComponentAccumulator::default(),
            degree: ComponentAccumulator::default(),
            reltypes: vec![0; reltype_cardinality as usize],
            self_loops: ComponentAccumulator::default(),
            next_node_ordinal: 0,
            last_edge: None,
            last_out: None,
            last_in: None,
            last_pair: None,
            last_degree: None,
            last_reltype: None,
            last_self_loop: None,
            metadata: None,
            inactive_tables: BTreeMap::new(),
            canonical_node_record: encode_node_record(&minimal_node_record())?,
        })
    }

    pub fn observe_node(&mut self, node_id: u64, encoded_record: &[u8]) -> Result<(), String> {
        if node_id != self.next_node_ordinal || encoded_record != self.canonical_node_record {
            return Err("node scan disagrees with frozen endpoint bootstrap".to_string());
        }
        self.nodes
            .add(b"nodes", &node_id.to_be_bytes(), encoded_record, 1)?;
        self.next_node_ordinal = checked_add(self.next_node_ordinal, 1, "node scan ordinal")?;
        Ok(())
    }

    pub fn observe_edge_record(
        &mut self,
        edge_id: u64,
        encoded_record: &[u8],
    ) -> Result<(), String> {
        require_numeric_order(&mut self.last_edge, edge_id, "edges")?;
        self.records
            .add(b"edges", &edge_id.to_be_bytes(), encoded_record, 1)
    }

    pub fn observe_out_adjacency(&mut self, key: [u8; 20], dst: u64) -> Result<(), String> {
        require_byte_order(&mut self.last_out, &key, "out_adj")?;
        self.out_adj.add(b"out_adj", &key, &dst.to_be_bytes(), 1)
    }

    pub fn observe_in_adjacency(&mut self, key: [u8; 20], src: u64) -> Result<(), String> {
        require_byte_order(&mut self.last_in, &key, "in_adj")?;
        self.in_adj.add(b"in_adj", &key, &src.to_be_bytes(), 1)
    }

    pub fn observe_endpoint_pair(&mut self, key: [u8; 28]) -> Result<(), String> {
        require_byte_order(&mut self.last_pair, &key, "out_pair")?;
        self.pairs.add(b"out_pair", &key, &[], 1)
    }

    pub fn observe_degree(&mut self, key: [u8; 13], value: u64) -> Result<(), String> {
        if value == 0 {
            return Err("degree scan contains a zero counter".to_string());
        }
        require_byte_order(&mut self.last_degree, &key, "degree")?;
        self.degree.add(b"degree", &key, &[], value)
    }

    pub fn observe_reltype_count(&mut self, reltype: u32, value: u64) -> Result<(), String> {
        if value == 0 || reltype >= self.reltype_cardinality {
            return Err("reltype scan contains an invalid key/value".to_string());
        }
        require_numeric_order(&mut self.last_reltype, reltype, "stat_reltype_count")?;
        self.reltypes[reltype as usize] = value;
        Ok(())
    }

    pub fn observe_self_loop_count(&mut self, key: [u8; 12], value: u64) -> Result<(), String> {
        if value == 0 {
            return Err("self-loop scan contains a zero counter".to_string());
        }
        require_byte_order(&mut self.last_self_loop, &key, "self_loop_degree")?;
        self.self_loops.add(b"self_loop_degree", &key, &[], value)
    }

    pub fn set_metadata(
        &mut self,
        next_node_id: u64,
        node_count: u64,
        next_edge_id: u64,
        edge_count: u64,
    ) -> Result<(), String> {
        if self.metadata.is_some() {
            return Err("graph metadata was submitted more than once".to_string());
        }
        self.metadata = Some(ObservedMetadata {
            next_node_id,
            node_count,
            next_edge_id,
            edge_count,
        });
        Ok(())
    }

    pub fn observe_inactive_table(&mut self, table: &str, entry_count: u64) -> Result<(), String> {
        if !UNCHANGED_TABLE_NAMES.contains(&table) {
            return Err(format!("{table} is not an inactive workload table"));
        }
        if self
            .inactive_tables
            .insert(table.to_string(), entry_count)
            .is_some()
        {
            return Err(format!("inactive table {table} was submitted twice"));
        }
        if entry_count != 0 {
            return Err(format!("inactive table {table} is not empty"));
        }
        Ok(())
    }

    pub fn finish(self) -> Result<GraphState, String> {
        let metadata = self
            .metadata
            .ok_or_else(|| "observed graph metadata is missing".to_string())?;
        if self.next_node_ordinal != self.expected_node_count
            || metadata.next_node_id != self.expected_node_count
            || metadata.node_count != self.expected_node_count
        {
            return Err("observed nodes/metadata disagree with endpoint bootstrap".to_string());
        }
        if self.inactive_tables.len() != UNCHANGED_TABLE_NAMES.len() {
            return Err("not every inactive workload table was submitted".to_string());
        }
        let records = self.records.finish();
        let out = self.out_adj.finish();
        let incoming = self.in_adj.finish();
        let pairs = self.pairs.finish();
        let mut state = GraphState {
            payload: self.payload,
            node_records: self.nodes.finish(),
            next_node_id: metadata.next_node_id,
            node_count: metadata.node_count,
            edge_records: records.clone(),
            outgoing_adjacency: out.clone(),
            incoming_adjacency: incoming.clone(),
            endpoint_pairs: pairs.clone(),
            degree_counts: self.degree.finish(),
            reltype_counts: self.reltypes,
            self_loop_counts: self.self_loops.finish(),
            next_edge_id: metadata.next_edge_id,
            edge_count: metadata.edge_count,
            index_visible: IndexVisibleState {
                edge_records: records,
                outgoing_adjacency: out,
                incoming_adjacency: incoming,
                endpoint_pairs: pairs,
                unchanged_tables: UNCHANGED_TABLE_NAMES
                    .iter()
                    .map(|name| (*name).to_string())
                    .collect(),
            },
            graph_sha256: String::new(),
        };
        state.graph_sha256 = sha_json(&state)?;
        validate_graph_state(&state)?;
        Ok(state)
    }
}

fn require_numeric_order<T: Ord + Copy>(
    last: &mut Option<T>,
    key: T,
    table: &str,
) -> Result<(), String> {
    if last.is_some_and(|previous| previous >= key) {
        return Err(format!("{table} scan is not strictly ordered/unique"));
    }
    *last = Some(key);
    Ok(())
}

fn require_byte_order(last: &mut Option<Vec<u8>>, key: &[u8], table: &str) -> Result<(), String> {
    if last.as_deref().is_some_and(|previous| previous >= key) {
        return Err(format!("{table} scan is not strictly ordered/unique"));
    }
    *last = Some(key.to_vec());
    Ok(())
}

fn apply_mutation(
    state: &mut StateAccumulator,
    pending_edge: &mut Option<EdgeInput>,
    mutation: &LogicalMutation,
    payload: PayloadKind,
) -> Result<(), String> {
    match (&mutation.table, &mutation.key, &mutation.value) {
        (
            ActiveTable::Meta,
            LogicalKey::Meta {
                key: MetaKey::NextEdge,
            },
            LogicalValue::AllocateEdge { edge_id, delta: 1 },
        ) => {
            if pending_edge.is_some() || *edge_id != state.next_edge {
                return Err(format!("unexpected edge allocation {edge_id}"));
            }
            state.next_edge = checked_add(state.next_edge, 1, "next edge id")?;
        }
        (
            ActiveTable::Meta,
            LogicalKey::Meta {
                key: MetaKey::EdgeCount,
            },
            LogicalValue::CounterDelta { delta: 1 },
        ) => state.edge_count = checked_add(state.edge_count, 1, "edge count")?,
        (
            ActiveTable::Meta,
            LogicalKey::Meta {
                key: MetaKey::CommitSeq,
            },
            LogicalValue::CounterDelta { delta: 1 },
        ) => state.commit_seq = checked_add(state.commit_seq, 1, "commit sequence")?,
        (
            ActiveTable::Edges,
            LogicalKey::Edge { edge },
            LogicalValue::EdgeRecord { edge: value },
        ) => {
            let after_allocation = value
                .edge_id
                .checked_add(1)
                .ok_or_else(|| "edge record id overflowed".to_string())?;
            if *edge != value.edge_id || after_allocation != state.next_edge {
                return Err("edge record disagrees with allocation/key".to_string());
            }
            state.add_record(*value, payload)?;
            *pending_edge = Some(*value);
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
            let expected = require_pending(*pending_edge, *edge)?;
            if (*node, *reltype, *value) != (expected.src, expected.reltype, expected.dst) {
                return Err("outgoing adjacency disagrees with edge record".to_string());
            }
            state.add_out(expected)?;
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
            let expected = require_pending(*pending_edge, *edge)?;
            if (*node, *reltype, *value) != (expected.dst, expected.reltype, expected.src) {
                return Err("incoming adjacency disagrees with edge record".to_string());
            }
            state.add_in(expected)?;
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
            let expected = require_pending(*pending_edge, *edge)?;
            if (*src, *dst, *reltype) != (expected.src, expected.dst, expected.reltype) {
                return Err("endpoint pair disagrees with edge record".to_string());
            }
            state.add_pair(expected)?;
            *pending_edge = None;
        }
        (
            ActiveTable::Degree,
            LogicalKey::Degree {
                node,
                direction,
                reltype,
            },
            LogicalValue::CounterDelta { delta },
        ) => state.add_degree(*node, *direction, *reltype, *delta)?,
        (
            ActiveTable::StatReltypeCount,
            LogicalKey::Reltype { reltype },
            LogicalValue::CounterDelta { delta },
        ) => state.add_reltype(*reltype, *delta)?,
        (
            ActiveTable::SelfLoopDegree,
            LogicalKey::SelfLoop { node, reltype },
            LogicalValue::CounterDelta { delta },
        ) => state.add_self_loop(*node, *reltype, *delta)?,
        _ => return Err("unsupported or malformed logical mutation".to_string()),
    }
    Ok(())
}

fn require_pending(pending: Option<EdgeInput>, edge_id: u64) -> Result<EdgeInput, String> {
    let edge =
        pending.ok_or_else(|| "structural mutation has no pending edge record".to_string())?;
    if edge.edge_id != edge_id {
        return Err("structural mutation edge id disagrees with pending record".to_string());
    }
    Ok(edge)
}

pub fn verify_graph_state(expected: &GraphState, observed: &GraphState) -> Result<(), String> {
    validate_graph_state(expected)?;
    validate_graph_state(observed)?;
    if expected != observed {
        return Err(format!(
            "expected graph state mismatch: expected {}, observed {}",
            expected.graph_sha256, observed.graph_sha256
        ));
    }
    Ok(())
}

pub fn validate_graph_state(state: &GraphState) -> Result<(), String> {
    let mut unhashed = state.clone();
    let claimed = std::mem::take(&mut unhashed.graph_sha256);
    let observed = sha_json(&unhashed)?;
    if claimed != observed {
        return Err(format!(
            "initial graph identity drifted: expected {claimed}, observed {observed}"
        ));
    }
    if state.index_visible.edge_records != state.edge_records
        || state.index_visible.outgoing_adjacency != state.outgoing_adjacency
        || state.index_visible.incoming_adjacency != state.incoming_adjacency
        || state.index_visible.endpoint_pairs != state.endpoint_pairs
    {
        return Err("initial index-visible projections disagree with graph state".to_string());
    }
    let unchanged = UNCHANGED_TABLE_NAMES
        .iter()
        .map(|name| (*name).to_string())
        .collect::<Vec<_>>();
    if state.index_visible.unchanged_tables != unchanged {
        return Err("initial unchanged-table inventory drifted".to_string());
    }
    let expected_degree_total = state
        .edge_count
        .checked_mul(2)
        .ok_or_else(|| "initial degree census overflowed".to_string())?;
    let reltype_total = state.reltype_counts.iter().try_fold(0u64, |total, value| {
        total
            .checked_add(*value)
            .ok_or_else(|| "initial reltype census overflowed".to_string())
    })?;
    let canonical_node_record = encode_node_record(&minimal_node_record())?;
    let expected_nodes = bootstrap_node_identity(state.node_count, &canonical_node_record)?;
    if state.next_node_id != state.node_count
        || state.node_records != expected_nodes
        || state.node_records.contributions != state.node_count
        || state.node_records.value_total != state.node_count
        || state.next_edge_id != state.edge_count
        || state.edge_records.contributions != state.edge_count
        || state.edge_records.value_total != state.edge_count
        || state.outgoing_adjacency.contributions != state.edge_count
        || state.outgoing_adjacency.value_total != state.edge_count
        || state.incoming_adjacency.contributions != state.edge_count
        || state.incoming_adjacency.value_total != state.edge_count
        || state.endpoint_pairs.contributions != state.edge_count
        || state.endpoint_pairs.value_total != state.edge_count
        || state.degree_counts.contributions != expected_degree_total
        || state.degree_counts.value_total != expected_degree_total
        || state.reltype_counts.len() != 8
        || reltype_total != state.edge_count
        || state.self_loop_counts.value_total > state.edge_count
    {
        return Err("initial graph-state census is internally inconsistent".to_string());
    }
    Ok(())
}

pub(crate) fn sha_json<T: Serialize>(value: &T) -> Result<String, String> {
    let bytes =
        serde_json::to_vec(value).map_err(|error| format!("identity JSON failed: {error}"))?;
    Ok(hex(Sha256::digest(bytes).as_slice()))
}

fn hash_field(hasher: &mut Sha256, bytes: &[u8]) -> Result<(), String> {
    let len = u64::try_from(bytes.len()).map_err(|_| "identity field is too large".to_string())?;
    hasher.update(len.to_be_bytes());
    hasher.update(bytes);
    Ok(())
}

fn checked_add(left: u64, right: u64, label: &str) -> Result<u64, String> {
    left.checked_add(right)
        .ok_or_else(|| format!("{label} overflowed"))
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

pub const UNCHANGED_TABLE_NAMES: [&str; 15] = [
    "label_fwd",
    "label_rev",
    "reltype_fwd",
    "reltype_rev",
    "propkey_fwd",
    "propkey_rev",
    "label_index",
    "stat_label_count",
    "index_by_definition",
    "index_catalog",
    "prop_index",
    "index_next_generation",
    "stat_index_entry_count",
    "stat_index_distinct_count",
    "index_jobs",
];
