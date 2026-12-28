//! The edges that are deleted, chosen from a seed and the stream position alone, so that both
//! builds delete the same ones, and the reading back of a store that has lost them. An edge's id is
//! its stream position, so what survives has gaps.

use grax_core::{EdgeId, NodeId, RelTypeId, Value};
use grax_storage::Database;

use super::{
    drive::PROPERTY_KEYS,
    second::{mix::mix, Edge, Property, State, StateBuilder, MAX_EDGES, RELATION_TYPES},
    Outcome,
};

/// Which of the stream's first [`Selection::end`] positions are deleted.
pub(super) struct Selection {
    deleted: Vec<bool>,
}

impl Selection {
    /// Half of the positions `0..end`, rounded down. Each in turn is taken with the chance that
    /// leaves exactly that many, so every set of this size is about equally likely.
    #[cfg_attr(not(test), allow(dead_code))] // The driver itself deletes nothing.
    pub(super) fn half(seed: u64, end: u64) -> Outcome<Self> {
        Self::within(end)?;
        let mut wanted = end / 2;
        let deleted = (0..end)
            .map(|position| {
                let draw = mix(mix(seed).wrapping_add(position));
                // Uniform below the positions left.
                let below = (u128::from(draw) * u128::from(end - position)) >> 64;
                let taken = below < u128::from(wanted);
                wanted -= u64::from(taken);
                taken
            })
            .collect();
        Ok(Selection { deleted })
    }

    /// Nothing deleted from the positions `0..end`.
    pub(super) fn none(end: u64) -> Outcome<Self> {
        Self::within(end)?;
        Ok(Selection {
            deleted: vec![false; usize::try_from(end)?],
        })
    }

    fn within(end: u64) -> Outcome<()> {
        match end <= MAX_EDGES {
            true => Ok(()),
            false => Err("a selection longer than the longest stream".into()),
        }
    }

    pub(super) fn end(&self) -> u64 {
        self.deleted.len() as u64
    }

    pub(super) fn is_deleted(&self, id: u64) -> bool {
        usize::try_from(id).is_ok_and(|at| self.deleted.get(at) == Some(&true))
    }

    /// Ascending.
    pub(super) fn deleted(&self) -> impl Iterator<Item = u64> + '_ {
        (0..self.end()).filter(|&id| self.is_deleted(id))
    }

    pub(super) fn survivors(&self) -> u64 {
        self.end() - self.deleted().count() as u64
    }
}

/// What the store holds of the stream's first edges after `selection` was deleted, read back row by
/// row. Every selected id must be absent and every other one present; the edge count refuses an edge
/// at a higher id. A node with a label or a property is refused.
pub(super) fn observe(database: &Database, nodes: u64, selection: &Selection) -> Outcome<State> {
    if database.node_count()? != nodes {
        return Err("the store does not hold the stream's nodes".into());
    }
    let mut state = StateBuilder::with_gaps(nodes);
    for id in 0..selection.end() {
        match (database.edge(EdgeId(id))?, selection.is_deleted(id)) {
            (None, true) => {}
            (None, false) => return Err(format!("edge {id} is missing").into()),
            (Some(_), true) => return Err(format!("edge {id} was not deleted").into()),
            (Some(edge), false) => {
                let properties = edge
                    .props
                    .into_iter()
                    .map(|(key, value)| {
                        let key = *PROPERTY_KEYS
                            .get(key.0 as usize)
                            .ok_or("a property key the driver does not know")?;
                        let value = match value {
                            Value::Int(value) => Property::Int(value),
                            Value::Str(value) => Property::Text(value),
                            _ => return Err("a property value the driver does not write"),
                        };
                        Ok((key, value))
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                state.edge(&Edge {
                    id,
                    src: edge.src.0,
                    dst: edge.dst.0,
                    relation: u64::from(edge.ty.0),
                    properties,
                })?;
            }
        }
    }
    let (held, survivors) = (database.edge_count()?, selection.survivors());
    if held != survivors {
        return Err(
            format!("the store holds {held} edges, not the {survivors} that survive").into(),
        );
    }
    for node in 0..nodes {
        let snapshot = database
            .node(NodeId(node))?
            .ok_or_else(|| format!("node {node} is missing"))?;
        if !snapshot.labels.is_empty() || !snapshot.props.is_empty() {
            return Err(format!("node {node} has a label or a property").into());
        }
        let mut out: Vec<_> = database
            .out_neighbors(NodeId(node))?
            .into_iter()
            .map(|(edge, other, relation)| (edge.0, u64::from(relation.0), other.0))
            .collect();
        out.sort_unstable();
        state.out_adjacency(node, &out)?;
    }
    for node in 0..nodes {
        let mut degree = 0;
        for relation in 0..RELATION_TYPES {
            degree += database.degree(NodeId(node), 1, RelTypeId(relation.try_into()?))?;
        }
        state.in_degree(node, degree)?;
    }
    Ok(state.finish()?)
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use grax_core::PropMap;

    use super::*;
    use crate::arm;
    use crate::paired::{
        drive::{self, tests::input, Input},
        gate::Cell,
        second::{expected_state, Payload, Stream, TUNING},
        settings::Requested,
        tests::Scratch,
    };

    const SEED: u64 = 7;
    const EDGES: u64 = 40;

    fn stream() -> Stream {
        Stream::new(TUNING, EDGES, Payload::ThreeProperty).unwrap()
    }

    /// Every edge of the stream, loaded through the driver's own path.
    fn full() -> Input {
        Input {
            loaded: EDGES,
            ..input()
        }
    }

    fn settings() -> Requested {
        Requested::defaults(32 << 20)
    }

    fn loaded(scratch: &Scratch) -> PathBuf {
        let path = scratch.0.join("store");
        drive::load(&path, &settings(), &full().into()).unwrap();
        path
    }

    fn delete(database: &Database, ids: impl Iterator<Item = u64>) {
        let write = database.begin_write().unwrap();
        for id in ids {
            write.delete_edge(EdgeId(id)).unwrap();
        }
        write.commit().unwrap();
    }

    fn refusal(database: &Database, selection: &Selection) -> String {
        observe(database, stream().nodes(), selection)
            .unwrap_err()
            .to_string()
    }

    /// The positions come from a separate implementation of the written definition.
    #[test]
    fn a_seed_selects_half_of_the_positions_rounded_down() {
        for (seed, end, expected) in [
            (7, 10, [1, 4, 6, 7, 8]),
            (7, 11, [1, 4, 6, 8, 10]),
            (8, 10, [0, 1, 3, 6, 7]),
            (8, 11, [0, 1, 3, 6, 10]),
        ] {
            let selection = Selection::half(seed, end).unwrap();
            assert_eq!(selection.deleted().collect::<Vec<_>>(), expected);
            assert_eq!(selection.survivors(), end - 5);
            assert!(!selection.is_deleted(end));
        }
        for end in [0, 1] {
            let selection = Selection::half(SEED, end).unwrap();
            assert_eq!(
                (selection.deleted().count(), selection.survivors()),
                (0, end)
            );
        }
        assert!(Selection::half(SEED, MAX_EDGES + 1).is_err());
        assert!(Selection::none(MAX_EDGES + 1).is_err());
    }

    /// The values come from a separate implementation of the written definition.
    #[test]
    fn the_survivors_state_follows_from_the_stream_alone() {
        let stream = Stream::new(TUNING, 100, Payload::ThreeProperty).unwrap();
        let selection = Selection::half(SEED, 100).unwrap();
        assert_eq!(
            State::surviving(&stream, 100, |id| selection.is_deleted(id)).unwrap(),
            State {
                nodes: 13,
                edges: 50,
                rows: 0xdd7b58301d5b03be,
                out_adjacency: 0xea175ddfc76ef3b2,
                in_degrees: 0x313502b2ed7b52a3,
            }
        );
        assert!(State::surviving(&stream, 101, |_| false).is_err());
    }

    #[test]
    fn a_store_without_gaps_reads_as_the_driver_reads_it() {
        let scratch = Scratch::new("chain-gapless");
        let path = loaded(&scratch);
        // The driver's own reading passes on this store against the stream's state.
        let cell = Cell {
            input: full().into(),
            phases: Vec::new(),
            ..drive::tests::cell(false)
        };
        let expected = drive::tests::expected(&cell);
        drive::verify(&path, &drive::tests::asked(&cell), &expected).unwrap();
        let database = arm::open(&path, &settings()).unwrap();
        let none = Selection::none(EDGES).unwrap();
        assert_eq!(
            observe(&database, stream().nodes(), &none).unwrap(),
            expected_state(&stream(), EDGES).unwrap()
        );
    }

    #[test]
    fn a_store_after_the_delete_reads_as_the_survivors() {
        let scratch = Scratch::new("chain-deleted");
        let path = loaded(&scratch);
        let selection = Selection::half(SEED, EDGES).unwrap();
        delete(&arm::open(&path, &settings()).unwrap(), selection.deleted());
        let database = arm::open(&path, &settings()).unwrap();
        let observed = observe(&database, stream().nodes(), &selection).unwrap();
        let survivors = State::surviving(&stream(), EDGES, |id| selection.is_deleted(id)).unwrap();
        assert_eq!(observed, survivors);
        assert_eq!(observed.edges, 20);
    }

    #[test]
    fn a_missing_a_kept_or_an_added_edge_is_refused() {
        let selection = Selection::half(SEED, EDGES).unwrap();
        let deleted: Vec<_> = selection.deleted().collect();
        let survivor = (0..EDGES).find(|&id| !selection.is_deleted(id)).unwrap();
        let store = |name: &str, ids: &[u64]| {
            let scratch = Scratch::new(name);
            let database = arm::open(&loaded(&scratch), &settings()).unwrap();
            delete(&database, ids.iter().copied());
            (database, scratch)
        };

        // One survivor too few, and, with one selected edge kept, the right count.
        let mut ids = deleted[1..].to_vec();
        ids.push(survivor);
        let (database, _scratch) = store("chain-swapped", &ids);
        assert_eq!(refusal(&database, &selection), "edge 0 is missing");

        let mut ids = deleted.clone();
        ids.push(survivor);
        let (database, _scratch) = store("chain-missing", &ids);
        assert_eq!(
            refusal(&database, &selection),
            format!("edge {survivor} is missing")
        );

        let (database, _scratch) = store("chain-kept", &deleted[1..]);
        assert_eq!(
            refusal(&database, &selection),
            format!("edge {} was not deleted", deleted[0])
        );

        let (database, _scratch) = store("chain-added", &deleted);
        let write = database.begin_write().unwrap();
        let added = write
            .create_edge(NodeId(0), NodeId(1), RelTypeId(0), PropMap::new())
            .unwrap();
        write.commit().unwrap();
        assert_eq!(added, EdgeId(EDGES));
        assert_eq!(
            refusal(&database, &selection),
            "the store holds 21 edges, not the 20 that survive"
        );
    }

    #[test]
    fn another_node_or_a_labelled_one_is_refused() {
        let scratch = Scratch::new("chain-nodes");
        let database = arm::create(&scratch.0.join("store"), &settings()).unwrap();
        let write = database.begin_write().unwrap();
        let label = write.intern_label("Person").unwrap();
        write.create_node(vec![label], PropMap::new()).unwrap();
        write.commit().unwrap();
        let none = Selection::half(SEED, 0).unwrap();
        let read = |nodes| observe(&database, nodes, &none).unwrap_err().to_string();
        assert_eq!(read(1), "node 0 has a label or a property");
        assert_eq!(read(0), "the store does not hold the stream's nodes");
    }
}
