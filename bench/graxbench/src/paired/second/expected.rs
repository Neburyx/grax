//! The logical state of a graph as counts and digests, built from rows given in one fixed order.
//! The expected side is fed from the input stream; an observer feeds it from what a store returns.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use super::{mix, Edge, Invalid, Property, Stream, RELATION_TYPES};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct State {
    pub nodes: u64,
    pub edges: u64,
    /// Edge ids, endpoints, relationship types and properties.
    pub rows: u64,
    pub out_adjacency: u64,
    pub in_degrees: u64,
}

/// The first part of a [`State`] that differs from the expected one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Component {
    Nodes,
    Edges,
    Rows,
    OutAdjacency,
    InDegrees,
}

impl State {
    pub fn difference(&self, observed: &State) -> Option<Component> {
        [
            (self.nodes != observed.nodes, Component::Nodes),
            (self.edges != observed.edges, Component::Edges),
            (self.rows != observed.rows, Component::Rows),
            (
                self.out_adjacency != observed.out_adjacency,
                Component::OutAdjacency,
            ),
            (self.in_degrees != observed.in_degrees, Component::InDegrees),
        ]
        .into_iter()
        .find_map(|(differs, component)| differs.then_some(component))
    }
}

#[derive(Clone, Copy, Default)]
struct Digest(u64);

impl Digest {
    fn word(&mut self, word: u64) {
        self.0 = mix(self.0 ^ word);
    }

    fn text(&mut self, text: &str) {
        self.word(text.len() as u64);
        for chunk in text.as_bytes().chunks(8) {
            let mut word = [0; 8];
            word[..chunk.len()].copy_from_slice(chunk);
            self.word(u64::from_le_bytes(word));
        }
    }
}

/// Takes every edge by ascending id from 0 (with gaps, only when built to accept them), then for
/// every node from 0 its out-adjacency, and for every node from 0 its in-degree. Anything else is
/// refused.
pub struct StateBuilder {
    nodes: u64,
    edges: u64,
    /// Ids need only ascend, as in a store that edges were deleted from.
    gaps: bool,
    last: Option<u64>,
    adjacent: u64,
    counted: u64,
    rows: Digest,
    out_adjacency: Digest,
    in_degrees: Digest,
}

impl StateBuilder {
    pub fn new(nodes: u64) -> Self {
        StateBuilder {
            nodes,
            edges: 0,
            gaps: false,
            last: None,
            adjacent: 0,
            counted: 0,
            rows: Digest::default(),
            out_adjacency: Digest::default(),
            in_degrees: Digest::default(),
        }
    }

    pub fn with_gaps(nodes: u64) -> Self {
        StateBuilder {
            gaps: true,
            ..StateBuilder::new(nodes)
        }
    }

    pub fn edge(&mut self, edge: &Edge) -> Result<(), Invalid> {
        let in_order = if self.gaps {
            self.last.is_none_or(|last| edge.id > last)
        } else {
            edge.id == self.edges
        };
        if !in_order || edge.src >= self.nodes || edge.dst >= self.nodes {
            return Err(Invalid("an edge out of order or between unknown nodes"));
        }
        if edge.relation >= RELATION_TYPES {
            return Err(Invalid("an unknown relationship type"));
        }
        // Digested by ascending key, whatever order the row arrived in.
        let mut properties: Vec<_> = edge.properties.iter().collect();
        properties.sort_by_key(|(key, _)| *key);
        if properties.windows(2).any(|pair| pair[0].0 == pair[1].0) {
            return Err(Invalid("a property given twice"));
        }
        self.edges += 1;
        self.last = Some(edge.id);
        for word in [
            edge.id,
            edge.src,
            edge.dst,
            edge.relation,
            properties.len() as u64,
        ] {
            self.rows.word(word);
        }
        for (key, value) in properties {
            self.rows.text(key);
            match value {
                Property::Int(value) => {
                    self.rows.word(0);
                    self.rows.word(*value as u64);
                }
                Property::Text(value) => {
                    self.rows.word(1);
                    self.rows.text(value);
                }
            }
        }
        Ok(())
    }

    /// `out` holds `(edge, relationship type, destination)` by ascending edge id.
    pub fn out_adjacency(&mut self, node: u64, out: &[(u64, u64, u64)]) -> Result<(), Invalid> {
        if node != self.adjacent || node >= self.nodes {
            return Err(Invalid("an adjacency row out of order"));
        }
        if !out.windows(2).all(|pair| pair[0].0 < pair[1].0) {
            return Err(Invalid("adjacent edges out of order"));
        }
        self.adjacent += 1;
        self.out_adjacency.word(node);
        self.out_adjacency.word(out.len() as u64);
        for &(edge, relation, destination) in out {
            for word in [edge, relation, destination] {
                self.out_adjacency.word(word);
            }
        }
        Ok(())
    }

    pub fn in_degree(&mut self, node: u64, degree: u64) -> Result<(), Invalid> {
        if node != self.counted || node >= self.nodes {
            return Err(Invalid("an in-degree row out of order"));
        }
        self.counted += 1;
        self.in_degrees.word(node);
        self.in_degrees.word(degree);
        Ok(())
    }

    pub fn finish(self) -> Result<State, Invalid> {
        if self.adjacent != self.nodes || self.counted != self.nodes {
            return Err(Invalid("a node has no adjacency or in-degree row"));
        }
        Ok(State {
            nodes: self.nodes,
            edges: self.edges,
            rows: self.rows.0,
            out_adjacency: self.out_adjacency.0,
            in_degrees: self.in_degrees.0,
        })
    }
}

/// The most adjacency entries [`each_list`] holds, unless one node has more.
pub const HELD: u64 = 1 << 21;

/// Gives `take`, for each node of `asked` in turn, the edges of `edges` that leave it, as `(edge,
/// relationship type, destination)` in the order given; `leaving` is how many those are. The lists
/// are made for a block of nodes at a time, of at most `limit` entries or of one node with more, by
/// going through `edges` once a block. Returns the most entries a block had.
pub fn each_list<E: Iterator<Item = Edge>>(
    asked: impl Iterator<Item = u64>,
    leaving: impl Fn(u64) -> u64,
    edges: impl Fn() -> E,
    limit: u64,
    mut take: impl FnMut(u64, &[(u64, u64, u64)]) -> Result<(), Invalid>,
) -> Result<u64, Invalid> {
    let mut asked = asked.peekable();
    let mut most = 0;
    while asked.peek().is_some() {
        let (mut block, mut lists, mut held) = (Vec::new(), BTreeMap::new(), 0);
        while let Some(&node) = asked.peek() {
            let more = if lists.contains_key(&node) {
                0
            } else {
                leaving(node)
            };
            // The block's nodes are bounded too, as those with no edge add nothing to `held`.
            if !block.is_empty() && (held + more > limit || block.len() as u64 >= limit) {
                break;
            }
            held += more;
            lists.entry(node).or_insert_with(Vec::new);
            block.push(node);
            asked.next();
        }
        if held > 0 {
            for edge in edges() {
                if let Some(list) = lists.get_mut(&edge.src) {
                    list.push((edge.id, edge.relation, edge.dst));
                }
            }
        }
        most = most.max(held);
        for node in block {
            take(node, &lists[&node])?;
        }
    }
    Ok(most)
}

/// The graph as the input has built it so far: of each node only how many edges leave and arrive.
pub(super) struct Accumulator {
    rows: StateBuilder,
    out: Vec<u64>,
    into: Vec<u64>,
}

impl Accumulator {
    pub(super) fn new(nodes: u64) -> Result<Self, Invalid> {
        let size = usize::try_from(nodes).map_err(|_| Invalid("too many nodes to index"))?;
        Ok(Accumulator {
            rows: StateBuilder::new(nodes),
            out: vec![0; size],
            into: vec![0; size],
        })
    }

    pub(super) fn add(&mut self, edge: &Edge) -> Result<(), Invalid> {
        // Checks the endpoints before they are used as indexes.
        self.rows.edge(edge)?;
        self.out[edge.src as usize] += 1;
        self.into[edge.dst as usize] += 1;
        Ok(())
    }

    /// The state after the edges added so far, which `added` gives again, in the order they were
    /// added; more may be added afterwards.
    pub(super) fn state<E: Iterator<Item = Edge>>(
        &self,
        added: impl Fn() -> E,
    ) -> Result<State, Invalid> {
        self.state_within(added, HELD)
    }

    fn state_within<E: Iterator<Item = Edge>>(
        &self,
        added: impl Fn() -> E,
        limit: u64,
    ) -> Result<State, Invalid> {
        let mut builder = StateBuilder {
            nodes: self.rows.nodes,
            edges: self.rows.edges,
            gaps: self.rows.gaps,
            last: self.rows.last,
            adjacent: 0,
            counted: 0,
            rows: self.rows.rows,
            out_adjacency: Digest::default(),
            in_degrees: Digest::default(),
        };
        each_list(
            0..self.rows.nodes,
            |node| self.out[node as usize],
            added,
            limit,
            |node, out| builder.out_adjacency(node, out),
        )?;
        for (node, &degree) in (0..).zip(&self.into) {
            builder.in_degree(node, degree)?;
        }
        builder.finish()
    }
}

impl State {
    /// The state after the nodes and the first `end` edges of `stream`, less those that `deleted`
    /// names. The others keep their ids.
    pub fn surviving(
        stream: &Stream,
        end: u64,
        deleted: impl Fn(u64) -> bool,
    ) -> Result<State, Invalid> {
        if end > stream.edges() {
            return Err(Invalid("a prefix longer than the stream"));
        }
        let mut graph = Accumulator::new(stream.nodes())?;
        graph.rows = StateBuilder::with_gaps(stream.nodes());
        let added = || {
            (0..end)
                .filter(|&id| !deleted(id))
                .filter_map(|id| stream.edge(id))
        };
        for edge in added() {
            graph.add(&edge)?;
        }
        graph.state(added)
    }
}

/// The state after the nodes and the first `edges` edges of `stream`.
#[cfg(test)]
pub fn expected_state(stream: &Stream, edges: u64) -> Result<State, Invalid> {
    if edges > stream.edges() {
        return Err(Invalid("a prefix longer than the stream"));
    }
    let mut graph = Accumulator::new(stream.nodes())?;
    let added = || (0..edges).filter_map(|id| stream.edge(id));
    for edge in added() {
        graph.add(&edge)?;
    }
    graph.state(added)
}

#[cfg(test)]
mod tests {
    use super::super::{Payload, HOLDOUT, TUNING};
    use super::*;

    fn edge(id: u64, src: u64, dst: u64, weight: i64) -> Edge {
        Edge {
            id,
            src,
            dst,
            relation: 2,
            properties: vec![("weight", Property::Int(weight))],
        }
    }

    fn state(nodes: u64, edges: &[Edge], out: &[&[(u64, u64, u64)]], into: &[u64]) -> State {
        let mut builder = StateBuilder::new(nodes);
        for edge in edges {
            builder.edge(edge).unwrap();
        }
        for (node, out) in (0..).zip(out) {
            builder.out_adjacency(node, out).unwrap();
        }
        for (node, &degree) in (0..).zip(into) {
            builder.in_degree(node, degree).unwrap();
        }
        builder.finish().unwrap()
    }

    #[test]
    fn adjacency_and_in_degrees_follow_from_the_input_edges() {
        // A repeated pair, a self-loop and a node nothing leaves.
        let edges = [edge(0, 0, 1, 5), edge(1, 1, 1, 6), edge(2, 0, 1, 7)];
        let mut graph = Accumulator::new(3).unwrap();
        for edge in &edges {
            graph.add(edge).unwrap();
        }
        let by_hand = state(
            3,
            &edges,
            &[&[(0, 2, 1), (2, 2, 1)], &[(1, 2, 1)], &[]],
            &[0, 3, 0],
        );
        assert_eq!(graph.state(|| edges.iter().cloned()).unwrap(), by_hand);
    }

    #[test]
    fn a_state_is_the_same_with_a_bounded_part_of_the_adjacency_held() {
        let stream = Stream::new(TUNING, 200, Payload::OneProperty).unwrap();
        let added = || (0..200).filter_map(|id| stream.edge(id));
        let mut graph = Accumulator::new(stream.nodes()).unwrap();
        added().for_each(|edge| graph.add(&edge).unwrap());
        let whole = graph.state_within(added, u64::MAX).unwrap();
        let longest = *graph.out.iter().max().unwrap();
        for limit in [1, 40] {
            assert_eq!(graph.state_within(added, limit).unwrap(), whole);
            let asked = 0..stream.nodes();
            let leaving = |node| graph.out[node as usize];
            let most = each_list(asked, leaving, added, limit, |_, _| Ok(())).unwrap();
            assert!(most <= limit.max(longest), "{limit}: {most}");
        }
    }

    #[test]
    fn each_part_of_a_state_is_seen_to_differ() {
        let edges = [edge(0, 0, 1, 5)];
        let right = state(2, &edges, &[&[(0, 2, 1)], &[]], &[0, 1]);
        assert_eq!(right.difference(&right), None);
        let cases = [
            (
                state(3, &edges, &[&[(0, 2, 1)], &[], &[]], &[0, 1, 0]),
                Component::Nodes,
            ),
            (state(2, &[], &[&[], &[]], &[0, 0]), Component::Edges),
            (
                state(2, &[edge(0, 0, 1, 6)], &[&[(0, 2, 1)], &[]], &[0, 1]),
                Component::Rows,
            ),
            (
                state(2, &edges, &[&[], &[(0, 2, 1)]], &[0, 1]),
                Component::OutAdjacency,
            ),
            (
                state(2, &edges, &[&[(0, 3, 1)], &[]], &[0, 1]),
                Component::OutAdjacency,
            ),
            (
                state(
                    2,
                    &[Edge {
                        relation: 3,
                        ..edge(0, 0, 1, 5)
                    }],
                    &[&[(0, 2, 1)], &[]],
                    &[0, 1],
                ),
                Component::Rows,
            ),
            (
                state(2, &edges, &[&[(0, 2, 1)], &[]], &[1, 0]),
                Component::InDegrees,
            ),
        ];
        for (observed, component) in cases {
            assert_eq!(right.difference(&observed), Some(component));
        }
    }

    #[test]
    fn rows_out_of_order_missing_or_repeated_are_refused() {
        let mut builder = StateBuilder::new(2);
        assert!(builder.edge(&edge(1, 0, 1, 1)).is_err());
        assert!(builder.edge(&edge(0, 2, 1, 1)).is_err());
        assert!(builder.edge(&edge(0, 0, 2, 1)).is_err());
        let unknown = Edge {
            relation: 8,
            ..edge(0, 0, 1, 1)
        };
        assert!(builder.edge(&unknown).is_err());
        builder.edge(&edge(0, 0, 1, 1)).unwrap();
        assert!(builder.edge(&edge(0, 0, 1, 1)).is_err());

        assert!(builder.out_adjacency(1, &[]).is_err());
        assert!(builder.out_adjacency(0, &[(1, 0, 0), (0, 0, 0)]).is_err());
        assert!(builder.out_adjacency(0, &[(0, 2, 1), (0, 2, 1)]).is_err());
        builder.out_adjacency(0, &[(0, 2, 1)]).unwrap();
        assert!(builder.out_adjacency(0, &[]).is_err());
        builder.out_adjacency(1, &[]).unwrap();
        assert!(builder.out_adjacency(2, &[]).is_err());

        assert!(builder.in_degree(1, 0).is_err());
        builder.in_degree(0, 0).unwrap();
        // One node's in-degree is still missing.
        assert!(builder.finish().is_err());
    }

    #[test]
    fn gaps_are_taken_only_by_a_builder_made_for_them() {
        let finish = |mut builder: StateBuilder, ids: &[u64]| {
            for &id in ids {
                builder.edge(&edge(id, 0, 0, 1))?;
            }
            builder.out_adjacency(0, &[])?;
            builder.in_degree(0, 0)?;
            builder.finish()
        };
        assert!(finish(StateBuilder::new(1), &[0, 2]).is_err());
        assert!(finish(StateBuilder::new(1), &[1]).is_err());
        let gapped = finish(StateBuilder::with_gaps(1), &[1, 4]).unwrap();
        assert_eq!(gapped.edges, 2);
        // The id is part of the row, not its place.
        assert_ne!(gapped, finish(StateBuilder::new(1), &[0, 1]).unwrap());
        for ids in [[1, 1], [4, 1]] {
            assert!(finish(StateBuilder::with_gaps(1), &ids).is_err());
        }
        assert_eq!(
            finish(StateBuilder::with_gaps(1), &[0, 1, 2]).unwrap(),
            finish(StateBuilder::new(1), &[0, 1, 2]).unwrap()
        );
    }

    #[test]
    fn property_order_does_not_change_a_row() {
        let row = |properties| {
            let mut builder = StateBuilder::new(1);
            let edge = Edge {
                properties,
                ..edge(0, 0, 0, 0)
            };
            builder.edge(&edge).map(|()| builder.rows.0)
        };
        let (a, b) = (("a", Property::Int(1)), ("b", Property::Int(2)));
        assert_eq!(
            row(vec![a.clone(), b.clone()]).unwrap(),
            row(vec![b.clone(), a.clone()]).unwrap()
        );
        assert!(row(vec![a.clone(), b, a]).is_err());
    }

    /// The values come from a separate implementation of the written definition.
    #[test]
    fn streams_and_digests_match_a_second_implementation() {
        let stream = Stream::new(TUNING, 100, Payload::ThreeProperty).unwrap();
        let first: Vec<_> = (0..5).map(|id| stream.edge(id).unwrap()).collect();
        let ends: Vec<_> = first.iter().map(|edge| (edge.src, edge.dst)).collect();
        let relations: Vec<_> = first.iter().map(|edge| edge.relation).collect();
        assert_eq!(relations, [6, 6, 7, 3, 4]);
        assert_eq!(ends, [(4, 9), (11, 7), (6, 11), (12, 8), (1, 0)]);
        assert_eq!(
            first[0].properties,
            [
                ("category", Property::Text("actor".to_owned())),
                ("ordering", Property::Int(3)),
                (
                    "characters",
                    Property::Text(r#"["character-42072"]"#.to_owned())
                ),
            ]
        );
        let expected = State {
            nodes: 13,
            edges: 100,
            rows: 0x76210be66ec709f8,
            out_adjacency: 0x8883373c190a75d8,
            in_degrees: 0xcb9acc45334001cc,
        };
        assert_eq!(expected_state(&stream, 100).unwrap(), expected);
        let one = Stream::new(TUNING, 100, Payload::OneProperty).unwrap();
        assert_eq!(
            one.edge(0).unwrap().properties,
            [("weight", Property::Int(85))]
        );
        assert_eq!(
            expected_state(&one, 100).unwrap(),
            State {
                rows: 0xe47467480bce1ec5,
                ..expected
            }
        );
        let stream = Stream::new(HOLDOUT, 100, Payload::ThreeProperty).unwrap();
        let first: Vec<_> = (0..5).map(|id| stream.edge(id).unwrap()).collect();
        let ends: Vec<_> = first.iter().map(|edge| (edge.src, edge.dst)).collect();
        let relations: Vec<_> = first.iter().map(|edge| edge.relation).collect();
        assert_eq!(relations, [1, 7, 3, 5, 4]);
        assert_eq!(ends, [(4, 0), (4, 3), (1, 0), (4, 3), (4, 0)]);
        assert_eq!(
            first[0].properties,
            [
                ("category", Property::Text("actor".to_owned())),
                ("ordering", Property::Int(4)),
                (
                    "characters",
                    Property::Text(r#"["character-80514"]"#.to_owned())
                ),
            ]
        );
        let expected = State {
            nodes: 5,
            edges: 100,
            rows: 0x3fbe7015828834b1,
            out_adjacency: 0xfd8ada77a2e04a06,
            in_degrees: 0x479d0cec893b9105,
        };
        assert_eq!(expected_state(&stream, 100).unwrap(), expected);
        let one = Stream::new(HOLDOUT, 100, Payload::OneProperty).unwrap();
        assert_eq!(
            one.edge(0).unwrap().properties,
            [("weight", Property::Int(53))]
        );
        assert_eq!(
            expected_state(&one, 100).unwrap(),
            State {
                rows: 0xea609c8e0171a531,
                ..expected
            }
        );
    }
}
