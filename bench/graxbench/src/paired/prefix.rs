//! The remapped prefix as an input of the driver: the first edges of the frozen stream with both
//! endpoints folded onto 300 nodes. The fold changes the endpoints, so it is not the frozen stream.
//! The edges, their grouping into commits and what a replay of them must leave come from the shared
//! replay source and the workload crate; nothing here opens a store.

use std::{ops::Range, sync::OnceLock};

use grax_core::Value;
use rocksdb_spike_workload::{
    materialize_edge_record, EdgeInput, EdgeStream, GraphState, Manifest, PayloadKind, Regime,
    Transaction,
};
use serde::{Deserialize, Serialize};

use super::{
    drive::{Input, Phase, WritePath, PROPERTY_KEYS},
    mapping::product_value,
    projection::{self, BASE_EDGES, EDGES, REMAPPED_GRAPH_SHA256, REMAPPED_NODES},
    second::{Edge, Payload, Property, Stream},
    Outcome,
};

/// The profile an input names to run on the remapped prefix.
pub const PROFILE: &str = "remapped-prefix-300";

/// What the replay of the prefix expects: of the empty nodes, and of the edges at the base and
/// after each phase that writes.
#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Replayed {
    node_count: u64,
    next_node_id: u64,
    node_table_bytes: u64,
    metadata_bytes: u64,
    pub intervals: Vec<Held>,
}

/// The store after one run of edges.
#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Held {
    pub edges: u64,
    pub commits: u64,
    pub final_commit_sequence: u64,
    pub smallest_group: u64,
    pub largest_group: u64,
    pub key_mutations: u64,
    pub graph_sha256: String,
}

pub fn kind(payload: Payload) -> PayloadKind {
    match payload {
        Payload::OneProperty => PayloadKind::GraxbenchOneProperty,
        Payload::ThreeProperty => PayloadKind::ImdbThreeProperty,
    }
}

fn regime(write_path: WritePath) -> Regime {
    match write_path {
        WritePath::Ordinary => Regime::Server,
        WritePath::Ingest => Regime::Ingest,
    }
}

/// The edge as the driver writes it. A property key is a raw id in the replay, and the driver
/// writes the key at that place of its list, so the store receives the same id.
fn edge(input: EdgeInput, payload: Payload) -> Result<Edge, String> {
    let record = materialize_edge_record(input, kind(payload));
    let properties = record
        .props
        .into_iter()
        .map(|(key, value)| {
            let key = *PROPERTY_KEYS
                .get(key.0 as usize)
                .ok_or("a property key past the driver's list")?;
            let value = match product_value(value)? {
                Value::Int(value) => Property::Int(value),
                Value::Str(value) => Property::Text(value),
                _ => return Err("a payload value of another type".to_string()),
            };
            Ok((key, value))
        })
        .collect::<Result<Vec<_>, String>>()?;
    Ok(Edge {
        id: input.edge_id,
        src: record.src.0,
        dst: record.dst.0,
        relation: u64::from(record.ty.0),
        properties,
    })
}

/// The stream of an input that names the prefix. The input can choose where the base ends and how
/// the edges are grouped, and nothing else.
pub fn stream(input: &Input) -> Outcome<Stream> {
    if input.edges != EDGES {
        return Err(format!("the remapped prefix has {EDGES} edges").into());
    }
    if input.nodes_per_commit != super::mapping::NODES_PER_COMMIT {
        return Err("the remapped prefix creates its nodes as the replay does".into());
    }
    if input.loaded == 0 {
        return Err("a base of the remapped prefix holds at least one edge".into());
    }
    static DRAWN: [OnceLock<Vec<Edge>>; 2] = [OnceLock::new(), OnceLock::new()];
    let held = &DRAWN[usize::from(input.payload == Payload::ThreeProperty)];
    if held.get().is_none() {
        let edges = projection::prefix_edges(REMAPPED_NODES)?
            .into_iter()
            .map(|input_edge| edge(input_edge, input.payload))
            .collect::<Result<Vec<_>, _>>()?;
        // Another thread may have set the same edges meanwhile.
        let _ = held.set(edges);
    }
    let edges = held.get().ok_or("no edges")?;
    Ok(Stream::held(REMAPPED_NODES, edges))
}

/// The profile an input names to run on the frozen stream itself.
pub const FROZEN: &str = "frozen";

/// The frozen stream at its longest growth; a shorter one is its start.
fn whole() -> Option<&'static EdgeStream> {
    static WHOLE: OnceLock<Option<EdgeStream>> = OnceLock::new();
    let made = || {
        let manifest = Manifest::frozen();
        let longest = manifest.growth_edge_sweep.iter().copied().max()?;
        EdgeStream::new(&manifest, longest).ok()
    };
    WHOLE.get_or_init(made).as_ref()
}

fn frozen_edge(id: u64, payload: Payload) -> Option<Edge> {
    edge(whole()?.edge(id).ok()?, payload).ok()
}

/// The first `input.edges` edges of the frozen stream, over all of its nodes.
pub fn frozen(input: &Input) -> Outcome<Stream> {
    let whole = whole().ok_or("no frozen stream")?;
    if input.edges == 0 || input.edges > whole.len() {
        return Err(format!("the frozen stream has at most {} edges", whole.len()).into());
    }
    let nodes = whole.node_count();
    Ok(Stream::made(nodes, input.edges, input.payload, frozen_edge))
}

/// The replay's transactions of `edges`, at a grouping it approves for the write path.
pub fn transactions(
    edges: Range<u64>,
    write_path: WritePath,
    edges_per_commit: u64,
) -> Outcome<Vec<Transaction>> {
    let all = projection::prefix_edges(REMAPPED_NODES)?;
    let edges = all
        .get(usize::try_from(edges.start)?..usize::try_from(edges.end)?)
        .ok_or("not a part of the remapped prefix")?;
    let manifest = rocksdb_spike_workload::Manifest::frozen();
    Ok(rocksdb_spike_workload::group_transactions(
        &manifest,
        regime(write_path),
        edges_per_commit,
        edges,
    )?)
}

/// Refuses another digest than the one pinned for `edges` edges, where one is pinned.
fn hold_to_pin(payload: Payload, edges: u64, digest: &str) -> Outcome<()> {
    let (_, base, all) = REMAPPED_GRAPH_SHA256
        .iter()
        .find(|(known, ..)| *known == kind(payload))
        .ok_or("no pinned digest for this payload")?;
    let pin = match edges {
        edges if edges == BASE_EDGES as u64 => Some(*base),
        EDGES => Some(*all),
        _ => None,
    };
    if pin.is_some_and(|pin| pin != digest) {
        return Err(format!("the replay of {edges} edges does not give the pinned digest").into());
    }
    Ok(())
}

impl Replayed {
    /// Refuses a point the replay reaches with other commits than the driver counts, or does not
    /// reach at all.
    pub fn agree(&self, edges: u64, commits: u64) -> Outcome<()> {
        let held = self.intervals.iter().find(|held| held.edges == edges);
        if held.map(|held| held.final_commit_sequence) != Some(commits) {
            return Err(format!("the replay expects other commits at {edges} edges").into());
        }
        Ok(())
    }
}

/// Replays the input's base and then each phase that writes. The commit sequence starts where the
/// empty nodes leave it. A digest pinned for the point reached must be the one the replay gives.
pub fn expect(input: &Input, phases: &[Phase]) -> Outcome<Replayed> {
    let all = projection::prefix_edges(REMAPPED_NODES)?;
    let payload = kind(input.payload);
    let bootstrap = projection::bootstrap(REMAPPED_NODES)?;
    let mut sequence = REMAPPED_NODES.div_ceil(super::mapping::NODES_PER_COMMIT);
    let mut state: Option<GraphState> = None;
    let mut intervals = Vec::new();
    let base = (input.loaded, WritePath::Ordinary, input.edges_per_commit);
    let applied = phases.iter().filter_map(|phase| match *phase {
        Phase::Apply {
            write_path,
            edges_per_commit,
            end,
        } => Some((end, write_path, edges_per_commit)),
        _ => None,
    });
    let mut from = 0;
    for (end, write_path, setting) in std::iter::once(base).chain(applied) {
        // The replay takes no empty run of edges.
        if end == from {
            continue;
        }
        let edges = all
            .get(usize::try_from(from)?..usize::try_from(end)?)
            .ok_or("not a part of the remapped prefix")?;
        let report = projection::replay(
            REMAPPED_NODES,
            edges,
            payload,
            regime(write_path),
            setting,
            sequence,
            state.as_ref(),
        )?
        .report;
        let commits = &report.physical_commits;
        let digest = report.expected_graph_state.graph_sha256.clone();
        hold_to_pin(input.payload, end, &digest)?;
        sequence = commits.final_commit_sequence;
        intervals.push(Held {
            edges: end,
            commits: commits.observed_physical_commit_count,
            final_commit_sequence: sequence,
            smallest_group: commits.smallest_group,
            largest_group: commits.largest_group,
            key_mutations: report.denominators.key_mutation_count,
            graph_sha256: digest,
        });
        state = Some(report.expected_graph_state);
        from = end;
    }
    Ok(Replayed {
        node_count: bootstrap.node_count,
        next_node_id: bootstrap.next_node_id,
        node_table_bytes: bootstrap.node_table_bytes,
        metadata_bytes: bootstrap.metadata_bytes,
        intervals,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_digest_other_than_the_pinned_one_is_refused_where_one_is_pinned() {
        for payload in [Payload::OneProperty, Payload::ThreeProperty] {
            for edges in [500, 1_001] {
                let refused = hold_to_pin(payload, edges, "0").unwrap_err().to_string();
                assert!(refused.contains("pinned"), "{refused}");
            }
            hold_to_pin(payload, 499, "0").unwrap();
        }
    }

    #[test]
    fn a_point_with_other_commits_or_none_is_refused() {
        let replayed = Replayed {
            node_count: 1,
            next_node_id: 1,
            node_table_bytes: 1,
            metadata_bytes: 1,
            intervals: vec![Held {
                edges: 5,
                commits: 2,
                final_commit_sequence: 3,
                smallest_group: 1,
                largest_group: 4,
                key_mutations: 1,
                graph_sha256: String::new(),
            }],
        };
        replayed.agree(5, 3).unwrap();
        assert!(replayed.agree(5, 4).is_err());
        assert!(replayed.agree(6, 3).is_err());
    }

    #[test]
    fn the_frozen_profile_is_the_frozen_stream_itself() {
        let nodes = whole().unwrap().node_count();
        let input = |edges| Input {
            profile: FROZEN.into(),
            payload: Payload::ThreeProperty,
            edges,
            nodes_per_commit: 10_000,
            edges_per_commit: 10_000,
            loaded: edges,
        };
        let stream = input(EDGES).stream().unwrap();
        assert_eq!((stream.nodes(), stream.edges()), (nodes, EDGES));
        // Its endpoints are not folded.
        let unfolded = projection::prefix_edges(nodes).unwrap();
        for (id, drawn) in unfolded.into_iter().enumerate() {
            let made = edge(drawn, Payload::ThreeProperty).unwrap();
            assert_eq!(stream.edge(id as u64), Some(made));
        }
        assert_eq!(stream.edge(EDGES), None);
        // The run plan's base and interval, and nothing past the longest growth.
        let long = input(10_000_000).stream().unwrap();
        assert_eq!(long.edge(9_999_999).unwrap().id, 9_999_999);
        assert!(input(15_000_001).stream().is_err());
        assert!(input(0).stream().is_err());
    }
}
