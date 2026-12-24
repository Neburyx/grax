#![forbid(unsafe_code)]
//! The input replayed on a product build, and what the frozen workload expects of it.
//!
//! The edges are the first [`EDGES`] edges of the frozen stream with both endpoints folded onto a
//! node domain the caller chooses. At the frozen domain the fold changes nothing. At
//! [`REMAPPED_NODES`] it changes the endpoints, so that input is not the frozen stream: the skew of
//! its destinations and its self-loop rate are lost. Every expectation comes from the workload
//! crate and nothing here opens a store.

use rocksdb_spike_workload::{
    encode_node_record, group_transactions, minimal_node_record, replay_cell, CellSpec, EdgeInput,
    EdgeStream, GraphState, Manifest, PayloadKind, Regime, ReplayReport, Transaction,
};

/// Edges replayed. The last frozen self-loop among them is ordinal 999.
pub const EDGES: u64 = 1_001;
/// Where the input splits into a base and an interval.
pub const BASE_EDGES: usize = 500;
/// The small node domain. Ids above 255 vary a second key byte.
pub const REMAPPED_NODES: u64 = 300;
/// The frozen relationship-type cardinality.
pub const RELTYPES: u32 = 8;
pub const PAYLOADS: [PayloadKind; 2] = [
    PayloadKind::ImdbThreeProperty,
    PayloadKind::GraxbenchOneProperty,
];

/// The expected graph digest on [`REMAPPED_NODES`] nodes after [`BASE_EDGES`] edges and after all
/// [`EDGES`], for each payload.
pub const REMAPPED_GRAPH_SHA256: [(PayloadKind, &str, &str); 2] = [
    (
        PayloadKind::ImdbThreeProperty,
        "d15900ab781db35b72e1e3c58d0ea730d70896c29143db33ba2a84c53b84b0ba",
        "ecb81abaa1c54d0e5156516edba5adf98b305b67cfb150180688d30bf1168959",
    ),
    (
        PayloadKind::GraxbenchOneProperty,
        "da9da2bd872f428521daaf6f2ecad8fcd4b759890e5200d3902ba7228de82a4e",
        "e231874cba78912504f72032a92d38e559397f692f91fe77f0e1472e832c43a7",
    ),
];

/// The input's edges on `node_count` nodes.
pub fn prefix_edges(node_count: u64) -> Result<Vec<EdgeInput>, String> {
    if node_count == 0 {
        return Err("the node domain must not be empty".to_string());
    }
    let stream = EdgeStream::new(&Manifest::frozen(), 0)?;
    (0..EDGES)
        .map(|ordinal| {
            let mut edge = stream.edge(ordinal)?;
            edge.src %= node_count;
            edge.dst %= node_count;
            edge.self_loop = edge.src == edge.dst;
            Ok(edge)
        })
        .collect()
}

/// One cell's transactions and the report the workload crate derives for them.
pub struct Replay {
    pub transactions: Vec<Transaction>,
    pub report: ReplayReport,
}

/// Group `edges` at `setting` and replay them from `initial`, or from the bootstrap alone, on a
/// store whose commit sequence stands at `initial_commit_sequence`. Every commit is synced.
pub fn replay(
    node_count: u64,
    edges: &[EdgeInput],
    payload: PayloadKind,
    regime: Regime,
    setting: u64,
    initial_commit_sequence: u64,
    initial: Option<&GraphState>,
) -> Result<Replay, String> {
    let transactions = group_transactions(&Manifest::frozen(), regime, setting, edges)?;
    let input_edge_count = u64::try_from(edges.len()).map_err(|error| error.to_string())?;
    let cell = CellSpec {
        payload,
        sync: true,
        regime,
        grouping_setting: setting,
        input_edge_start: initial.map_or(0, |state| state.next_edge_id),
        input_edge_count,
        initial_commit_sequence,
        expected_physical_commit_count: Some(input_edge_count.div_ceil(setting)),
    };
    let report = replay_cell(cell, node_count, RELTYPES, initial, &transactions)?;
    Ok(Replay {
        transactions,
        report,
    })
}

/// What creating the empty nodes leaves behind, outside every edge denominator.
#[derive(Debug, PartialEq, Eq)]
pub struct Bootstrap {
    pub node_count: u64,
    pub next_node_id: u64,
    /// Key and record bytes of the node rows.
    pub node_table_bytes: u64,
    /// Key and value bytes of the two node metadata rows.
    pub metadata_bytes: u64,
}

/// The workload crate's bootstrap formula, which it gives for the frozen domain only.
pub fn bootstrap(node_count: u64) -> Result<Bootstrap, String> {
    let record = encode_node_record(&minimal_node_record())?;
    let row_bytes = 8 + u64::try_from(record.len()).map_err(|error| error.to_string())?;
    Ok(Bootstrap {
        node_count,
        next_node_id: node_count,
        node_table_bytes: node_count
            .checked_mul(row_bytes)
            .ok_or_else(|| "node table bytes overflowed".to_string())?,
        metadata_bytes: ("next_node_id".len() + 8 + "stat_node_count".len() + 8) as u64,
    })
}
