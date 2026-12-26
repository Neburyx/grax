//! The stores of the space measurement, all written through ingest: a base, the interval written on
//! it, the deletion of the selected edges from that store, and the control, built from the survivors
//! alone with the same nodes, names and payloads, every edge under the id it had.

use std::{ops::Range, path::Path};

use grax_core::{EdgeId, NodeId, PropMap};
use grax_storage::Database;

use super::{
    chain_input::Selection,
    drive::{self, Input, WritePath},
    settings::Requested,
    Outcome,
};
use crate::arm;

/// Deletions in one commit.
const PER_COMMIT: usize = 10_000;

/// Makes at `path`, which must not exist, the names, `input`'s nodes and its first `loaded` edges,
/// and returns the store open.
fn base(path: &Path, settings: &Requested, input: &Input) -> Outcome<Database> {
    let stream = input.stream()?;
    // Refuses a grouping of nothing and a base longer than the stream before a store is made.
    input.loaded(&stream)?;
    let database = arm::create(path, settings)?;
    drive::intern_names(&database)?;
    for ids in drive::runs(0..stream.nodes(), input.nodes_per_commit) {
        let write = database.begin_write()?;
        let made = write.ingest(|batch| {
            for id in ids {
                if batch.create_node(Vec::new(), PropMap::new())? != NodeId(id) {
                    return Ok(false);
                }
            }
            Ok(true)
        })?;
        if !made {
            return Err("a new store gave a node another id".into());
        }
        write.commit()?;
    }
    interval(&database, input, 0..input.loaded)?;
    Ok(database)
}

/// Writes the stream's edges `positions`, which the store must number so.
fn interval(database: &Database, input: &Input, positions: Range<u64>) -> Outcome<()> {
    let stream = input.stream()?;
    if positions.end > stream.edges() {
        return Err("an interval past the stream".into());
    }
    // The control's commits are counted from the first position.
    if positions.start.checked_rem(input.edges_per_commit) != Some(0) {
        return Err("an interval that does not start where a commit does".into());
    }
    for ids in drive::runs(positions, input.edges_per_commit) {
        let rows = drive::rows(&stream, ids.clone())?;
        let made = drive::commit(database, rows, WritePath::Ingest, None)?;
        if (made.first, made.count) != (ids.start, ids.end - ids.start) {
            return Err("the store gave an edge another id".into());
        }
    }
    Ok(())
}

/// Deletes the selected edges in the order of the stream. `committed` runs after each commit, and
/// its error stops the deletion there.
fn delete(
    database: &Database,
    selection: &Selection,
    per_commit: usize,
    mut committed: impl FnMut() -> Outcome<()>,
) -> Outcome<()> {
    if database.edge_count()? != selection.end() {
        return Err("the selection does not end where the store's edges do".into());
    }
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
    use super::*;

    /// Makes at `path`, which must not exist, a store of `input`'s nodes and of the edges that
    /// survive `selection`, and closes it. `input.loaded` is how many edges the other store held
    /// before its delete. One commit holds the survivors of `input.edges_per_commit` stream
    /// positions and leaves the next edge id at the end of them, deleted or not.
    pub(super) fn control(
        path: &Path,
        settings: &Requested,
        input: &Input,
        selection: &Selection,
    ) -> Outcome<()> {
        let stream = input.stream()?;
        input.loaded(&stream)?;
        let end = selection.end();
        if end != input.loaded {
            return Err("the selection does not end where the loaded edges do".into());
        }
        let nodes_only = Input {
            loaded: 0,
            ..input.clone()
        };
        let database = base(path, settings, &nodes_only)?;
        for group in drive::runs(0..end, input.edges_per_commit) {
            let rows = drive::rows(&stream, group.clone())?;
            let write = database.begin_write()?;
            let moved = write.ingest(|batch| {
                // The id the next edge gets unless it is moved.
                let mut next = group.start;
                for (id, (source, destination, relation, properties)) in group.clone().zip(rows) {
                    if selection.is_deleted(id) {
                        continue;
                    }
                    if id != next {
                        batch.skip_edge_ids_to(id)?;
                    }
                    let made = batch.create_edge(source, destination, relation, properties)?;
                    if made != EdgeId(id) {
                        return Ok(Some((id, made.0)));
                    }
                    next = id + 1;
                }
                if next != group.end {
                    batch.skip_edge_ids_to(group.end)?;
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
    use super::*;
    use crate::paired::{
        chain_input::observe,
        drive::{tests::input, DRIVER_COMMITS},
        second::{Base, State, Stream, TUNING},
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

    /// Every edge of the stream, `edges_per_commit` to a commit.
    fn grouped_by(edges_per_commit: u64) -> Input {
        Input {
            edges_per_commit,
            ..full()
        }
    }

    fn deleted_store(path: &Path, selection: &Selection, per_commit: usize) -> (Database, u64) {
        let database = base(path, &settings(), &grouped_by(per_commit as u64)).unwrap();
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
        let database = base(&path, &settings(), &full()).unwrap();
        let stopped = delete(&database, &selection, 6, || Err("stop".into()));
        assert_eq!(stopped.unwrap_err().to_string(), "stop");
        let gone: Vec<_> = (0..EDGES)
            .filter(|&id| database.edge(EdgeId(id)).unwrap().is_none())
            .collect();
        let first: Vec<_> = selection.deleted().take(6).collect();
        assert_eq!(gone, first);
    }

    /// The driver's own reading, against what follows from the stream alone.
    #[test]
    fn a_base_and_an_interval_hold_what_the_driver_expects_of_a_load() {
        let scratch = Scratch::new("chain-interval");
        let path = scratch.0.join("store");
        let input = grouped_by(6);
        let first = Input {
            loaded: 12,
            ..input.clone()
        };
        let database = base(&path, &settings(), &first).unwrap();
        interval(&database, &input, 12..EDGES).unwrap();
        let expected = drive::expect(&input.into(), &[]).unwrap();
        // A store the chain made has no record of a load, so `verify` itself cannot read it.
        let none = Selection::none(EDGES).unwrap();
        let found = Base {
            state: observe(&database, stream().nodes(), &none).unwrap(),
            commits: database.commit_seq().unwrap() - DRIVER_COMMITS,
        };
        assert_eq!(found, expected.base().unwrap());
    }

    #[test]
    fn an_interval_off_a_commit_boundary_or_out_of_place_is_refused() {
        let scratch = Scratch::new("chain-boundary");
        let first = Input {
            loaded: 12,
            ..grouped_by(6)
        };
        let database = base(&scratch.0.join("store"), &settings(), &first).unwrap();
        let refused = |input: &Input, positions| {
            interval(&database, input, positions)
                .unwrap_err()
                .to_string()
        };
        let boundary = "an interval that does not start where a commit does";
        assert_eq!(refused(&grouped_by(5), 12..EDGES), boundary);
        assert_eq!(refused(&grouped_by(0), 12..EDGES), boundary);
        assert_eq!(
            refused(&grouped_by(6), 12..EDGES + 1),
            "an interval past the stream"
        );
        assert_eq!(database.edge_count().unwrap(), 12);
        // Positions the store has already filled get other ids.
        assert_eq!(
            refused(&grouped_by(6), 6..12),
            "the store gave an edge another id"
        );
    }

    #[test]
    fn a_selection_that_does_not_end_at_the_loaded_edges_is_not_deleted() {
        let scratch = Scratch::new("delete-other-end");
        let database = base(&scratch.0.join("store"), &settings(), &full()).unwrap();
        for end in [EDGES - 1, EDGES + 1] {
            let selection = Selection::half(SEED, end).unwrap();
            assert!(delete(&database, &selection, PER_COMMIT, || Ok(())).is_err());
        }
        assert_eq!(database.edge_count().unwrap(), EDGES);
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
            let database = base(path, &settings(), &nodes_only).unwrap();
            database.commit_seq().unwrap()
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
                let input = grouped_by(per_commit as u64);
                control(&path, &settings(), &input, &selection).unwrap();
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
                ..grouped_by(6)
            };
            let selection = Selection::half(SEED, EDGES).unwrap();
            let scratch = Scratch::new("control-one");
            let path = scratch.0.join("store");
            control(&path, &settings(), &input, &selection).unwrap();
            let database = arm::open(&path, &settings()).unwrap();
            let stream = Stream::new(TUNING, EDGES, input.payload).unwrap();
            let expected = State::surviving(&stream, EDGES, |id| selection.is_deleted(id)).unwrap();
            let observed = observe(&database, stream.nodes(), &selection).unwrap();
            assert_eq!(observed, expected);
        }

        #[test]
        fn another_end_than_the_loaded_edges_or_an_existing_store_is_refused() {
            let scratch = Scratch::new("control-refused");
            let path = scratch.0.join("store");
            for end in [EDGES - 1, EDGES + 1] {
                let other = Selection::half(SEED, end).unwrap();
                assert!(control(&path, &settings(), &full(), &other).is_err());
            }
            assert!(!path.exists());
            let selection = Selection::half(SEED, EDGES).unwrap();
            control(&path, &settings(), &full(), &selection).unwrap();
            assert!(control(&path, &settings(), &full(), &selection).is_err());
        }
    }
}
