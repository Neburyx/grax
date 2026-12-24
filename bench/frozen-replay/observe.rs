#![forbid(unsafe_code)]
//! Compares a store's rows, family by family, with what the frozen input should have left, and
//! hands every row to the workload crate's observed-state builder.
//!
//! The caller supplies each family by name with its rows in key order, integers big-endian. The
//! first row that differs stops the comparison and is reported with its family, key and both
//! values. Nothing is kept per node: the expected node rows are made one at a time, and the other
//! expected rows are bounded by the number of edges.

use super::projection::{Bootstrap, RELTYPES};
use rocksdb_spike_workload::{
    encode_edge_record, encode_node_record, k_degree, k_node_ty, k_out, k_pair,
    materialize_edge_record, minimal_node_record, verify_graph_state, EdgeInput, GraphState,
    ObservedStateBuilder, PayloadKind, UNCHANGED_TABLE_NAMES,
};
use std::collections::{BTreeMap, BTreeSet};

/// The families the workload writes. It leaves [`UNCHANGED_TABLE_NAMES`] empty, and any family in
/// neither list must be empty too.
const ACTIVE: [&str; 9] = [
    "meta",
    "nodes",
    "edges",
    "out_adj",
    "in_adj",
    "out_pair",
    "degree",
    "stat_reltype_count",
    "self_loop_degree",
];

type Row = (Vec<u8>, Vec<u8>);

pub struct Observer {
    payload: PayloadKind,
    node_count: u64,
    commit_sequence: u64,
    edges: Vec<EdgeInput>,
    builder: ObservedStateBuilder,
    seen: BTreeSet<String>,
    /// What the node rows and the two node `meta` rows were seen to hold.
    bootstrap: Bootstrap,
}

impl Observer {
    /// Expect the store that `edges`, all committed, leave on `node_count` nodes, with its commit
    /// sequence at `commit_sequence`.
    pub fn new(
        payload: PayloadKind,
        node_count: u64,
        edges: &[EdgeInput],
        commit_sequence: u64,
    ) -> Result<Self, String> {
        Ok(Self {
            payload,
            node_count,
            commit_sequence,
            edges: edges.to_vec(),
            builder: ObservedStateBuilder::new(payload, node_count, RELTYPES)?,
            seen: BTreeSet::new(),
            bootstrap: Bootstrap {
                node_count: 0,
                next_node_id: 0,
                node_table_bytes: 0,
                metadata_bytes: 0,
            },
        })
    }

    /// Compare one family's rows. Of `meta`, only the graph counters and the commit sequence are
    /// compared.
    pub fn family<K: AsRef<[u8]>, V: AsRef<[u8]>>(
        &mut self,
        family: &str,
        rows: impl IntoIterator<Item = (K, V)>,
    ) -> Result<(), String> {
        if !self.seen.insert(family.to_string()) {
            return Err(format!("family {family} was presented twice"));
        }
        if family == "meta" {
            return self.meta(rows);
        }
        if UNCHANGED_TABLE_NAMES.contains(&family) {
            return self.inactive(family, rows);
        }
        let mut expected = self.expected(family)?;
        for (key, value) in rows {
            let (key, value) = (key.as_ref(), value.as_ref());
            match expected.next() {
                Some((k, v)) if k == key && v == value => self.observe(family, key, value)?,
                Some((k, v)) if k == key => {
                    return Err(difference(family, key, Some(&v), Some(value)))
                }
                Some((k, v)) if k.as_slice() < key => {
                    return Err(difference(family, &k, Some(&v), None))
                }
                _ => return Err(difference(family, key, None, Some(value))),
            }
        }
        if let Some((key, value)) = expected.next() {
            return Err(difference(family, &key, Some(&value), None));
        }
        Ok(())
    }

    /// Require every family and the oracle's state, and return the bootstrap accounting as the
    /// rows showed it.
    pub fn finish(self, expected: &GraphState) -> Result<Bootstrap, String> {
        for family in ACTIVE.iter().chain(&UNCHANGED_TABLE_NAMES) {
            if !self.seen.contains(*family) {
                return Err(format!("family {family} was not presented"));
            }
        }
        let observed = self.builder.finish()?;
        if let Some(found) = component_difference(expected, &observed) {
            return Err(found);
        }
        verify_graph_state(expected, &observed)?;
        Ok(self.bootstrap)
    }

    /// Give the builder the number of rows a table the workload leaves alone was seen to hold, and
    /// name the first of them if it refuses.
    fn inactive<K: AsRef<[u8]>, V: AsRef<[u8]>>(
        &mut self,
        family: &str,
        rows: impl IntoIterator<Item = (K, V)>,
    ) -> Result<(), String> {
        let mut rows = rows.into_iter();
        let first = rows.next();
        let count = u64::from(first.is_some()) + rows.map(|_| 1).sum::<u64>();
        self.builder
            .observe_inactive_table(family, count)
            .map_err(|error| match &first {
                Some((key, value)) => format!(
                    "{}; {error}",
                    difference(family, key.as_ref(), None, Some(value.as_ref()))
                ),
                None => error,
            })
    }

    fn meta<K: AsRef<[u8]>, V: AsRef<[u8]>>(
        &mut self,
        rows: impl IntoIterator<Item = (K, V)>,
    ) -> Result<(), String> {
        let edges = u64::try_from(self.edges.len()).map_err(|error| error.to_string())?;
        let mut wanted = BTreeMap::from([
            ("commit_seq", self.commit_sequence),
            ("next_edge_id", edges),
            ("next_node_id", self.node_count),
            ("stat_edge_count", edges),
            ("stat_node_count", self.node_count),
        ]);
        let mut found = BTreeMap::new();
        for (key, value) in rows {
            let (key, value) = (key.as_ref(), value.as_ref());
            let Some((name, number)) = std::str::from_utf8(key)
                .ok()
                .and_then(|name| wanted.remove_entry(name))
            else {
                continue;
            };
            if value != number.to_be_bytes() {
                return Err(difference(
                    "meta",
                    key,
                    Some(&number.to_be_bytes()),
                    Some(value),
                ));
            }
            let observed = u64::from_be_bytes(array(value)?);
            found.insert(name, observed);
            if matches!(name, "next_node_id" | "stat_node_count") {
                self.bootstrap.metadata_bytes += (key.len() + value.len()) as u64;
            }
            if name == "next_node_id" {
                self.bootstrap.next_node_id = observed;
            }
        }
        if let Some((name, number)) = wanted.pop_first() {
            return Err(difference(
                "meta",
                name.as_bytes(),
                Some(&number.to_be_bytes()),
                None,
            ));
        }
        let observed = |name: &str| {
            found
                .get(name)
                .copied()
                .ok_or_else(|| format!("meta row {name} was not seen"))
        };
        self.builder.set_metadata(
            observed("next_node_id")?,
            observed("stat_node_count")?,
            observed("next_edge_id")?,
            observed("stat_edge_count")?,
        )
    }

    /// The rows `family` should hold, in key order.
    fn expected(&self, family: &str) -> Result<Box<dyn Iterator<Item = Row>>, String> {
        let mut rows = BTreeMap::new();
        let mut counts = BTreeMap::<Vec<u8>, u64>::new();
        match family {
            "nodes" => {
                let record = encode_node_record(&minimal_node_record())?;
                return Ok(Box::new(
                    (0..self.node_count).map(move |id| (id.to_be_bytes().to_vec(), record.clone())),
                ));
            }
            "edges" => {
                for &edge in &self.edges {
                    let record = materialize_edge_record(edge, self.payload);
                    rows.insert(
                        edge.edge_id.to_be_bytes().to_vec(),
                        encode_edge_record(&record)?,
                    );
                }
            }
            "out_adj" => {
                for edge in &self.edges {
                    let key = k_out(edge.src, edge.reltype, edge.edge_id).to_vec();
                    rows.insert(key, edge.dst.to_be_bytes().to_vec());
                }
            }
            "in_adj" => {
                for edge in &self.edges {
                    let key = k_out(edge.dst, edge.reltype, edge.edge_id).to_vec();
                    rows.insert(key, edge.src.to_be_bytes().to_vec());
                }
            }
            "out_pair" => {
                for edge in &self.edges {
                    let key = k_pair(edge.src, edge.dst, edge.reltype, edge.edge_id);
                    rows.insert(key.to_vec(), Vec::new());
                }
            }
            "degree" => {
                for edge in &self.edges {
                    for (node, direction) in [(edge.src, 0), (edge.dst, 1)] {
                        let key = k_degree(node, direction, edge.reltype);
                        *counts.entry(key.to_vec()).or_default() += 1;
                    }
                }
            }
            "stat_reltype_count" => {
                for edge in &self.edges {
                    *counts
                        .entry(edge.reltype.to_be_bytes().to_vec())
                        .or_default() += 1;
                }
            }
            "self_loop_degree" => {
                for edge in self.edges.iter().filter(|edge| edge.src == edge.dst) {
                    let key = k_node_ty(edge.src, edge.reltype);
                    *counts.entry(key.to_vec()).or_default() += 1;
                }
            }
            _ => {}
        }
        rows.extend(
            counts
                .into_iter()
                .map(|(key, count)| (key, count.to_be_bytes().to_vec())),
        );
        Ok(Box::new(rows.into_iter()))
    }

    /// Hand a row that matched to the builder.
    fn observe(&mut self, family: &str, key: &[u8], value: &[u8]) -> Result<(), String> {
        let builder = &mut self.builder;
        match family {
            "nodes" => {
                builder.observe_node(u64::from_be_bytes(array(key)?), value)?;
                self.bootstrap.node_count += 1;
                self.bootstrap.node_table_bytes += (key.len() + value.len()) as u64;
                Ok(())
            }
            "edges" => builder.observe_edge_record(u64::from_be_bytes(array(key)?), value),
            "out_adj" => {
                builder.observe_out_adjacency(array(key)?, u64::from_be_bytes(array(value)?))
            }
            "in_adj" => {
                builder.observe_in_adjacency(array(key)?, u64::from_be_bytes(array(value)?))
            }
            "out_pair" => builder.observe_endpoint_pair(array(key)?),
            "degree" => builder.observe_degree(array(key)?, u64::from_be_bytes(array(value)?)),
            "stat_reltype_count" => builder.observe_reltype_count(
                u32::from_be_bytes(array(key)?),
                u64::from_be_bytes(array(value)?),
            ),
            "self_loop_degree" => {
                builder.observe_self_loop_count(array(key)?, u64::from_be_bytes(array(value)?))
            }
            _ => Err(format!("family {family} has no expected rows")),
        }
    }
}

fn array<const N: usize>(bytes: &[u8]) -> Result<[u8; N], String> {
    bytes
        .try_into()
        .map_err(|_| format!("{} bytes where {N} belong", bytes.len()))
}

/// One row that differs. `meta` keys are names and are printed as such; all else is hexadecimal.
fn difference(
    family: &str,
    key: &[u8],
    expected: Option<&[u8]>,
    observed: Option<&[u8]>,
) -> String {
    let hex = |bytes: &[u8]| -> String { bytes.iter().map(|byte| format!("{byte:02x}")).collect() };
    let value = |bytes: Option<&[u8]>| bytes.map_or_else(|| "no row".to_string(), hex);
    let key = match std::str::from_utf8(key) {
        Ok(name) if family == "meta" => name.to_string(),
        _ => hex(key),
    };
    format!(
        "family {family}, key {key}: expected {}, observed {}",
        value(expected),
        value(observed)
    )
}

/// The first component of the graph state that differs.
fn component_difference(expected: &GraphState, observed: &GraphState) -> Option<String> {
    macro_rules! compare {
        ($($component:ident),+) => {$(
            if expected.$component != observed.$component {
                return Some(format!(
                    "component {}: expected {:?}, observed {:?}",
                    stringify!($component),
                    expected.$component,
                    observed.$component
                ));
            }
        )+};
    }
    compare!(
        payload,
        node_records,
        next_node_id,
        node_count,
        edge_records,
        outgoing_adjacency,
        incoming_adjacency,
        endpoint_pairs,
        degree_counts,
        reltype_counts,
        self_loop_counts,
        next_edge_id,
        edge_count,
        index_visible,
        graph_sha256
    );
    None
}
