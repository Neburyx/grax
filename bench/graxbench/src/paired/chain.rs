//! The deletion of the selected edges, and the store that is built from the survivors alone: the
//! same nodes, names and payloads, every edge under the id it had, written in the order of the
//! stream.

use grax_core::EdgeId;
use grax_storage::Database;

use super::{chain_input::Selection, Outcome};

/// Deletions in one commit, and stream positions in one commit of the control.
const PER_COMMIT: usize = 10_000;

/// Deletes the selected edges in the order of the stream. `committed` runs after each commit, and
/// its error stops the deletion there.
fn delete(
    database: &Database,
    selection: &Selection,
    per_commit: usize,
    mut committed: impl FnMut() -> Outcome<()>,
) -> Outcome<()> {
    let deleted: Vec<_> = selection.deleted().collect();
    for ids in deleted.chunks(per_commit) {
        let write = database.begin_write()?;
        for &id in ids {
            write.delete_edge(EdgeId(id))?;
        }
        write.commit()?;
        committed()?;
    }
    Ok(())
}

#[cfg(feature = "edge-id-skip")]
mod control {
    use std::path::Path;

    use grax_core::{NodeId, PropMap, RelTypeId, Value};

    use super::*;
    use crate::arm;
    use crate::paired::{
        drive::{self, Input},
        second::{Property, Stream, HOLDOUT, TUNING},
        settings::Requested,
    };

    /// Makes at `path`, which must not exist, a store of `input`'s nodes and of the edges that
    /// survive `selection`, and closes it. One commit holds the survivors of `per_commit` stream
    /// positions and leaves the next edge id at the end of them, deleted or not.
    pub(super) fn control(
        path: &Path,
        settings: &Requested,
        input: &Input,
        selection: &Selection,
        per_commit: usize,
    ) -> Outcome<()> {
        let profile = [TUNING, HOLDOUT]
            .into_iter()
            .find(|profile| profile.name == input.profile)
            .ok_or("an unknown profile")?;
        let stream = Stream::new(profile, input.edges, input.payload)?;
        let end = selection.end();
        if end > stream.edges() {
            return Err("a selection longer than the stream".into());
        }
        let nodes_only = Input {
            loaded: 0,
            ..input.clone()
        };
        drive::load(path, settings, &nodes_only)?;
        let database = arm::open(path, settings)?;
        for start in (0..end).step_by(per_commit) {
            let group_end = end.min(start.saturating_add(per_commit as u64));
            let write = database.begin_write()?;
            let mut edges = Vec::new();
            for id in (start..group_end).filter(|&id| !selection.is_deleted(id)) {
                let edge = stream.edge(id).ok_or("an edge the stream does not have")?;
                let properties = edge
                    .properties
                    .into_iter()
                    .map(|(name, value)| {
                        let value = match value {
                            Property::Int(value) => Value::Int(value),
                            Property::Text(value) => Value::Str(value),
                        };
                        // The store already has the name: this only looks its id up.
                        Ok((write.intern_propkey(name)?, value))
                    })
                    .collect::<Outcome<PropMap>>()?;
                let relation = RelTypeId(edge.relation.try_into()?);
                let ends = (NodeId(edge.src), NodeId(edge.dst));
                edges.push((id, ends, relation, properties));
            }
            let moved = write.ingest(|batch| {
                // The id the next edge gets unless it is moved.
                let mut next = start;
                for (id, (source, destination), relation, properties) in edges {
                    if id != next {
                        batch.skip_edge_ids_to(id)?;
                    }
                    let made = batch.create_edge(source, destination, relation, properties)?;
                    if made != EdgeId(id) {
                        return Ok(Some((id, made.0)));
                    }
                    next = id + 1;
                }
                if next != group_end {
                    batch.skip_edge_ids_to(group_end)?;
                }
                Ok(None)
            })?;
            if let Some((id, made)) = moved {
                return Err(format!("edge {id} was made under the id {made}").into());
            }
            write.commit()?;
        }
        Ok(arm::close(database, arm::CLOSE_LIMIT)?)
    }
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use super::*;
    use crate::arm;
    use crate::paired::{
        chain_input::observe,
        drive::{self, tests::input, Input},
        second::{State, Stream, TUNING},
        settings::Requested,
        tests::Scratch,
    };

    const SEED: u64 = 7;
    const EDGES: u64 = 40;

    /// Every edge of the stream.
    fn full() -> Input {
        Input {
            loaded: EDGES,
            ..input()
        }
    }

    fn settings() -> Requested {
        Requested::defaults(32 << 20)
    }

    fn stream() -> Stream {
        Stream::new(TUNING, EDGES, full().payload).unwrap()
    }

    fn survivors(selection: &Selection) -> State {
        State::surviving(&stream(), EDGES, |id| selection.is_deleted(id)).unwrap()
    }

    fn deleted_store(path: &Path, selection: &Selection, per_commit: usize) -> (Database, u64) {
        drive::load(path, &settings(), &full()).unwrap();
        let database = arm::open(path, &settings()).unwrap();
        let before = database.commit_seq().unwrap();
        delete(&database, selection, per_commit, || Ok(())).unwrap();
        let commits = database.commit_seq().unwrap() - before;
        (database, commits)
    }

    #[test]
    fn the_delete_commits_in_groups_and_leaves_the_survivors() {
        let selection = Selection::half(SEED, EDGES).unwrap();
        // 20 deletions.
        for (per_commit, commits) in [(6, 4), (PER_COMMIT, 1)] {
            let scratch = Scratch::new(&format!("delete-{per_commit}"));
            let path = scratch.0.join("store");
            let (database, made) = deleted_store(&path, &selection, per_commit);
            assert_eq!(made, commits);
            drop(database);
            let database = arm::open(&path, &settings()).unwrap();
            let observed = observe(&database, stream().nodes(), &selection).unwrap();
            assert_eq!(observed, survivors(&selection));
        }
    }

    #[test]
    fn a_delete_stopped_after_one_commit_has_deleted_the_first_group_alone() {
        let selection = Selection::half(SEED, EDGES).unwrap();
        let scratch = Scratch::new("delete-stopped");
        let path = scratch.0.join("store");
        drive::load(&path, &settings(), &full()).unwrap();
        let database = arm::open(&path, &settings()).unwrap();
        let stopped = delete(&database, &selection, 6, || Err("stop".into()));
        assert_eq!(stopped.unwrap_err().to_string(), "stop");
        let gone: Vec<_> = (0..EDGES)
            .filter(|&id| database.edge(EdgeId(id)).unwrap().is_none())
            .collect();
        let first: Vec<_> = selection.deleted().take(6).collect();
        assert_eq!(gone, first);
    }

    #[cfg(feature = "edge-id-skip")]
    mod of_the_control {
        use grax_core::{NodeId, PropMap, RelTypeId};

        use super::super::control::control;
        use super::*;
        use crate::paired::second::Payload;

        /// The id the next edge of the store gets. It writes one.
        fn next_edge_id(database: &Database) -> EdgeId {
            let write = database.begin_write().unwrap();
            let id = write
                .create_edge(NodeId(0), NodeId(0), RelTypeId(0), PropMap::new())
                .unwrap();
            write.commit().unwrap();
            id
        }

        /// The commits of a store of the stream's nodes alone.
        fn node_commits(path: &Path, input: &Input) -> u64 {
            let nodes_only = Input {
                loaded: 0,
                ..input.clone()
            };
            drive::load(path, &settings(), &nodes_only).unwrap();
            arm::open(path, &settings()).unwrap().commit_seq().unwrap()
        }

        #[test]
        fn the_control_holds_what_the_deleted_store_holds_under_the_same_ids() {
            // The last position is deleted, so the next id does not follow from the last survivor.
            let selection = (0..)
                .map(|seed| Selection::half(seed, EDGES).unwrap())
                .find(|selection| selection.is_deleted(EDGES - 1))
                .unwrap();
            // With one position to a commit, half of the commits hold no edge.
            for (per_commit, commits) in [(1, 40), (6, 7), (PER_COMMIT, 1)] {
                let scratch = Scratch::new(&format!("control-{per_commit}"));
                let (deleted, _) =
                    deleted_store(&scratch.0.join("deleted"), &selection, per_commit);
                let path = scratch.0.join("control");
                control(&path, &settings(), &full(), &selection, per_commit).unwrap();
                let built = arm::open(&path, &settings()).unwrap();

                let base = node_commits(&scratch.0.join("nodes"), &full());
                assert_eq!(built.commit_seq().unwrap() - base, commits);
                let nodes = stream().nodes();
                let expected = survivors(&selection);
                assert_eq!(observe(&built, nodes, &selection).unwrap(), expected);
                assert_eq!(observe(&deleted, nodes, &selection).unwrap(), expected);
                assert_eq!(next_edge_id(&built), EdgeId(EDGES));
                assert_eq!(next_edge_id(&deleted), EdgeId(EDGES));
            }
        }

        #[test]
        fn the_one_property_payload_is_built_too() {
            let input = Input {
                payload: Payload::OneProperty,
                ..full()
            };
            let selection = Selection::half(SEED, EDGES).unwrap();
            let scratch = Scratch::new("control-one");
            let path = scratch.0.join("store");
            control(&path, &settings(), &input, &selection, 6).unwrap();
            let database = arm::open(&path, &settings()).unwrap();
            let stream = Stream::new(TUNING, EDGES, input.payload).unwrap();
            let expected = State::surviving(&stream, EDGES, |id| selection.is_deleted(id)).unwrap();
            let observed = observe(&database, stream.nodes(), &selection).unwrap();
            assert_eq!(observed, expected);
        }

        #[test]
        fn a_selection_past_the_stream_or_an_existing_store_is_refused() {
            let scratch = Scratch::new("control-refused");
            let path = scratch.0.join("store");
            let longer = Selection::half(SEED, EDGES + 1).unwrap();
            assert!(control(&path, &settings(), &full(), &longer, 6).is_err());
            assert!(!path.exists());
            let selection = Selection::half(SEED, EDGES).unwrap();
            control(&path, &settings(), &full(), &selection, 6).unwrap();
            assert!(control(&path, &settings(), &full(), &selection, 6).is_err());
        }
    }
}
