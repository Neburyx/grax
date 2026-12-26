//! The stores of the space measurement, all written through ingest: a base, the interval written on
//! it, the deletion of the selected edges from that store, and the control, built from the survivors
//! alone with the same nodes, names and payloads, every edge under the id it had.
//!
//! The sizes are taken in steps: the restored base, the store after the interval, after the delete,
//! and the control. Each step maintains its store to a fixed point, waits for the engine, closes
//! the store and only then takes its blocks. The sizes are admitted only when a full copy of the
//! sized store lists the same files and reads back as the stream says. The first step begins only on
//! the store that was made with the chain's settings, input and way of writing, its files as they
//! were left, and whose copy holds the rows and commits the driver expects.

use std::{
    fs,
    io::{self, Write},
    ops::Range,
    path::{Path, PathBuf},
    time::Duration,
};

use grax_core::{EdgeId, NodeId, PropMap};
use grax_storage::Database;
use serde::{Deserialize, Serialize};

use super::{
    chain_input::{self, Selection},
    compaction,
    drive::{self, Input, WritePath},
    parity,
    prepared::{self, Listed, Maintained},
    quiesce::{self, Verdict, RULE},
    record::{Figure, Figures, LoadedWith},
    second::{Interval, Payload, State},
    settings::Requested,
    space, Outcome,
};
use crate::arm;

/// Rows to a commit, of nodes, of edges and of deletions.
const PER_COMMIT: usize = 10_000;

/// Makes at `path`, which must not exist, the names where the input's store has them, `input`'s nodes and its first `loaded` edges,
/// and returns the store open.
fn base(path: &Path, settings: &Requested, input: &Input) -> Outcome<Database> {
    // Refuses a grouping of nothing and a base longer than the stream before a store is made.
    input.loaded(&input.stream()?)?;
    let database = nodes(path, settings, input)?;
    interval(&database, input, 0..input.loaded)?;
    Ok(database)
}

/// Makes at `path`, which must not exist, the names where the input's store has them, and
/// `input`'s nodes.
fn nodes(path: &Path, settings: &Requested, input: &Input) -> Outcome<Database> {
    let stream = input.stream()?;
    let database = arm::create(path, settings)?;
    if parity::interns_names(input) {
        drive::intern_names(&database)?;
    }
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
    Ok(database)
}

/// Writes the stream's edges `positions`, which the store must number so.
fn interval(database: &Database, input: &Input, positions: Range<u64>) -> Outcome<()> {
    let stream = input.stream()?;
    if positions.start > positions.end {
        return Err("an interval that ends before it starts".into());
    }
    if positions.end > stream.edges() {
        return Err("an interval past the stream".into());
    }
    if database.edge_count()? != positions.start {
        return Err("an interval that does not start where the store's edges end".into());
    }
    // The control's commits are counted from the first position.
    if positions.start.checked_rem(input.edges_per_commit) != Some(0) {
        return Err("an interval that does not start where a commit does".into());
    }
    for ids in drive::runs(positions, input.edges_per_commit) {
        let rows = drive::rows(&stream, ids.clone())?;
        let write = database.begin_write()?;
        // A count of live edges is not the next id, which is told only by the ids given.
        let placed = write.ingest(|batch| {
            for (id, (source, destination, relation, properties)) in ids.zip(rows) {
                if batch.create_edge(source, destination, relation, properties)? != EdgeId(id) {
                    return Ok(false);
                }
            }
            Ok(true)
        })?;
        if !placed {
            return Err("the store gave an edge another id".into());
        }
        write.commit()?;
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

/// What the sizes are taken of. The base, the interval, the delete and the control all come from
/// `input`, whose `loaded` is the edges after the interval.
struct Chain {
    input: Input,
    /// The edges of the base.
    base: u64,
    selection: Selection,
}

/// What a prepared base was made with and which files it was left as, kept beside it. The store
/// itself does not say which way its edges were written.
#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Made {
    loaded_with: LoadedWith,
    write_path: WritePath,
    /// Names, inodes, lengths and modification times of the closed store's files.
    mark: String,
}

/// Outside the store, so that no step counts it.
fn made_beside(store: &Path) -> Outcome<PathBuf> {
    let mut name = store.file_name().ok_or("a store with no name")?.to_owned();
    name.push(".made");
    Ok(store.with_file_name(name))
}

/// Every open of a store that the steps make.
fn open(path: &Path, settings: &Requested) -> Outcome<Database> {
    quiesce::step("chain open");
    Ok(arm::open(path, settings)?)
}

/// What one step left, before anything read its store.
struct Step {
    /// What each call of `maintain` reported, and how the wait after them ended.
    maintained: Vec<Maintained>,
    quiescence: Verdict,
    /// Every file of the closed store that was sized.
    files: Vec<Listed>,
    sizes: Figures,
}

/// The time and the pause that the wait for a quiet engine reads and takes.
struct Waits<'a> {
    clock: &'a mut dyn FnMut() -> Duration,
    pause: &'a mut dyn FnMut(Duration),
}

impl Chain {
    fn new(
        profile: &str,
        payload: Payload,
        edges: u64,
        base: u64,
        loaded: u64,
        seed: u64,
    ) -> Outcome<Self> {
        let per_commit = PER_COMMIT as u64;
        let input = Input {
            profile: profile.into(),
            payload,
            edges,
            nodes_per_commit: per_commit,
            edges_per_commit: per_commit,
            loaded,
        };
        Chain::with_input(input, base, seed)
    }

    /// A chain over `input` with its own commit sizes, of which [`Chain::new`] allows one.
    fn with_input(input: Input, base: u64, seed: u64) -> Outcome<Self> {
        if base == 0 || base >= input.loaded || base.checked_rem(input.edges_per_commit) != Some(0)
        {
            return Err(
                "a base that is no whole number of commits below the interval's end".into(),
            );
        }
        input.loaded(&input.stream()?)?;
        let selection = Selection::half(seed, input.loaded)?;
        Ok(Chain {
            input,
            base,
            selection,
        })
    }

    /// Makes the base that every chain of these inputs restores, and closes it.
    fn prepare(&self, path: &Path, settings: &Requested) -> Outcome<()> {
        let beside = made_beside(path)?;
        // A record left of another store would otherwise stand beside this one.
        match beside.symlink_metadata() {
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
            Ok(_) => return Err(format!("{}: exists", beside.display()).into()),
        }
        let database = base(path, settings, &self.base_input())?;
        arm::close(database, arm::CLOSE_LIMIT)?;
        let made = self.made(settings, compaction::store_mark(path)?);
        let mut file = fs::File::create_new(beside)?;
        file.write_all(serde_json::to_string(&made)?.as_bytes())?;
        Ok(file.sync_all()?)
    }

    fn base_input(&self) -> Input {
        Input {
            loaded: self.base,
            ..self.input.clone()
        }
    }

    fn made(&self, settings: &Requested, mark: String) -> Made {
        Made {
            loaded_with: LoadedWith {
                settings: *settings,
                input: self.base_input(),
            },
            write_path: WritePath::Ingest,
            mark,
        }
    }

    /// Refuses a prepared base that was not made as this chain makes one.
    fn made_as_asked(&self, prepared: &Path, settings: &Requested) -> Outcome<()> {
        let beside = made_beside(prepared)?;
        let kept: Made = fs::read_to_string(&beside)
            .map_err(|error| error.to_string())
            .and_then(|text| serde_json::from_str(&text).map_err(|error| error.to_string()))
            .map_err(|why| {
                format!(
                    "no record of what the base was made with, {}: {why}",
                    beside.display()
                )
            })?;
        let asked = self.made(settings, kept.mark.clone());
        if kept != asked {
            return Err(format!("the base was made as {kept:?}, not as {asked:?}").into());
        }
        if compaction::store_mark(prepared)? != kept.mark {
            return Err("the store's files are not those the record was made of".into());
        }
        Ok(())
    }

    /// Holds the restored copy of the base to the rows and the commits that follow from the
    /// stream, counted as the driver counts them.
    fn restored(&self, path: &Path, settings: &Requested) -> Outcome<()> {
        let input = self.base_input();
        let stream = input.stream()?;
        let expected = Interval::new(&stream, input.loaded(&stream)?, 1, self.base)?.base;
        let database = open(path, settings)?;
        let none = Selection::none(self.base)?;
        let state = chain_input::observe(&database, stream.nodes(), &none)?;
        let commits = database.commit_seq()?.checked_sub(input.own_commits());
        arm::close(database, arm::CLOSE_LIMIT)?;
        if state != expected.state {
            return Err("the restored base does not hold the stream's first edges".into());
        }
        if commits != Some(expected.commits) {
            return Err("the restored base was not made in the chain's commits".into());
        }
        Ok(())
    }

    /// Refuses a store that does not hold the stream's first edges but those `held` deleted.
    fn holds(&self, path: &Path, settings: &Requested, held: &Selection) -> Outcome<()> {
        let stream = self.input.stream()?;
        let expected = State::surviving(&stream, held.end(), |id| held.is_deleted(id))?;
        let database = open(path, settings)?;
        let found = chain_input::observe(&database, stream.nodes(), held)?;
        arm::close(database, arm::CLOSE_LIMIT)?;
        match found == expected {
            true => Ok(()),
            false => Err("the store does not read back as the stream says".into()),
        }
    }

    /// Admits the sizes of `step`, taken of `store`: a full copy of it, made at `copy`, must list
    /// the files that were sized, before it is opened, and then read back.
    fn admit(
        &self,
        step: &Step,
        store: &Path,
        copy: &Path,
        settings: &Requested,
        held: &Selection,
    ) -> Outcome<()> {
        prepared::copy(store, copy)?;
        quiesce::step("chain copied");
        if listed(copy)? != step.files {
            return Err("the copy's files are not those that were sized".into());
        }
        quiesce::step("chain listed");
        self.holds(copy, settings, held)
    }

    /// The first three steps, on a full copy of the base at `prepared`, in the new directory `dir`:
    /// the restored base, the interval, and the delete.
    fn deleted_steps(
        &self,
        prepared: &Path,
        dir: &Path,
        settings: &Requested,
        waits: &mut Waits,
    ) -> Outcome<[Step; 3]> {
        self.made_as_asked(prepared, settings)?;
        fs::create_dir(dir)?;
        let store = dir.join("store");
        prepared::copy(prepared, &store)?;
        // Before the first step, whose own maintenance follows whatever this open leaves.
        self.restored(&store, settings)?;
        let restored = Selection::none(self.base)?;

        let database = open(&store, settings)?;
        let first = sized(database, &store, waits)?;
        self.admit(&first, &store, &dir.join("base-read"), settings, &restored)?;

        let database = open(&store, settings)?;
        interval(&database, &self.input, self.base..self.input.loaded)?;
        let second = sized(database, &store, waits)?;
        let all = Selection::none(self.input.loaded)?;
        self.admit(&second, &store, &dir.join("interval-read"), settings, &all)?;

        let database = open(&store, settings)?;
        let per_commit = usize::try_from(self.input.edges_per_commit)?;
        delete(&database, &self.selection, per_commit, || Ok(()))?;
        let third = sized(database, &store, waits)?;
        let read = dir.join("delete-read");
        self.admit(&third, &store, &read, settings, &self.selection)?;

        Ok([first, second, third])
    }
}

/// Maintains the store at `store`, open as `database`, to a fixed point, waits until its engine is
/// quiet, closes it and takes its files and blocks. A store with no fixed point is not sized.
fn sized(mut database: Database, store: &Path, waits: &mut Waits) -> Outcome<Step> {
    let maintained = prepared::maintain(&mut database)?;
    quiesce::step("chain maintained");
    let quiet = quiesce::await_quiescence(&database, &RULE, waits.clock, waits.pause)?;
    // The wait accepts its readings by their number, however little time they span.
    if matches!(quiet.verdict, Verdict::Quiet { window, .. } if window < RULE.window) {
        return Err("the engine was not seen quiet for the rule's window".into());
    }
    quiesce::step("chain quiet");
    arm::close(database, arm::CLOSE_LIMIT)?;
    quiesce::step("chain closed");
    let (sizes, files) = space::figures_and_files(store);
    quiesce::step("chain sized");
    if !matches!(sizes.get(space::TOTAL), Some(Figure::Measured { .. })) {
        return Err(format!(
            "the store's size is unavailable: {:?}",
            sizes.get(space::TOTAL)
        )
        .into());
    }
    Ok(Step {
        maintained,
        quiescence: quiet.verdict,
        files,
        sizes,
    })
}

/// Every file of a copy by its name within it and its length, as the sizing lists a store's.
fn listed(store: &Path) -> Outcome<Vec<Listed>> {
    fn walk(path: &Path, name: &str, found: &mut Vec<Listed>) -> Outcome<()> {
        let held = fs::symlink_metadata(path)?;
        if held.is_dir() {
            for entry in fs::read_dir(path)? {
                let entry = entry?;
                let below = entry.file_name();
                let below = below.to_str().ok_or("a file name that is no text")?;
                walk(&entry.path(), &format!("{name}/{below}"), found)?;
            }
        } else {
            found.push(Listed {
                name: name.to_owned(),
                bytes: held.len(),
            });
        }
        Ok(())
    }
    let mut found = Vec::new();
    walk(store, "", &mut found)?;
    found.sort();
    Ok(found)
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
        let database = nodes(path, settings, input)?;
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

    impl Chain {
        /// The four steps in the new directory `dir`, the last of them the control's.
        pub(super) fn steps(
            &self,
            prepared: &Path,
            dir: &Path,
            settings: &Requested,
            waits: &mut Waits,
        ) -> Outcome<[Step; 4]> {
            let [first, second, third] = self.deleted_steps(prepared, dir, settings, waits)?;
            let store = dir.join("control");
            control(&store, settings, &self.input, &self.selection)?;
            let fourth = sized(open(&store, settings)?, &store, waits)?;
            let read = dir.join("control-read");
            self.admit(&fourth, &store, &read, settings, &self.selection)?;
            Ok([first, second, third, fourth])
        }
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;

    use grax_core::RelTypeId;

    use super::*;
    use crate::paired::{
        chain_input::observe,
        drive::{tests::input, DRIVER_COMMITS},
        prefix,
        second::{Base, Stream, TUNING},
        tests::{pause, Scratch},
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
        // Nothing is written at another place than the store's end.
        let misplaced = "an interval that does not start where the store's edges end";
        for start in [6, 18] {
            assert_eq!(refused(&grouped_by(6), start..EDGES), misplaced);
        }
        assert_eq!(database.edge_count().unwrap(), 12);
        let reversed = Range { start: 12, end: 6 };
        assert_eq!(
            refused(&grouped_by(6), reversed),
            "an interval that ends before it starts"
        );
        // After a delete the count is not the next id.
        let write = database.begin_write().unwrap();
        for id in 0..6 {
            write.delete_edge(EdgeId(id)).unwrap();
        }
        write.commit().unwrap();
        let held = || {
            let rows: Vec<_> = (0..EDGES)
                .map(|id| format!("{:?}", database.edge(EdgeId(id)).unwrap()))
                .collect();
            let commits = database.commit_seq().unwrap();
            (commits, database.edge_count().unwrap(), rows)
        };
        let before = held();
        assert_eq!(
            refused(&grouped_by(6), 6..12),
            "the store gave an edge another id"
        );
        assert_eq!(held(), before);
        // Nor has the refused call used up an id.
        let write = database.begin_write().unwrap();
        let next = write.create_edge(NodeId(0), NodeId(0), RelTypeId(0), PropMap::new());
        assert_eq!(next.unwrap(), EdgeId(12));
    }

    /// A chain of the tiny stream, in commits small enough to see their boundaries.
    fn tiny() -> Chain {
        Chain::with_input(grouped_by(6), 12, SEED).unwrap()
    }

    /// Waits whose clock moves only by the pauses asked for.
    fn waiting<R>(with: impl FnOnce(&mut Waits) -> R) -> R {
        let now = Cell::new(Duration::ZERO);
        with(&mut Waits {
            clock: &mut || now.get(),
            pause: &mut |span| {
                now.set(now.get() + span);
                pause(span);
            },
        })
    }

    fn assert_sized(steps: &[Step]) {
        for step in steps {
            let last = step.maintained.last();
            assert_eq!(last, Some(&Maintained::AlreadyAtFixedPoint));
            match step.quiescence {
                Verdict::Quiet { window, .. } => {
                    assert_eq!(arm::ARM, "rocksdb");
                    assert!(window >= RULE.window, "{window:?}");
                }
                Verdict::NoBackgroundWork => assert_eq!(arm::ARM, "redb"),
            }
            let total = &step.sizes[space::TOTAL];
            assert!(matches!(total, Figure::Measured { value } if *value > 0));
            assert!(!step.files.is_empty());
        }
    }

    /// The first three steps of `chain`, on a base made for it.
    fn three_steps(chain: &Chain, scratch: &Scratch) -> Outcome<[Step; 3]> {
        let prepared = scratch.0.join("prepared");
        chain.prepare(&prepared, &settings())?;
        let run = scratch.0.join("run");
        waiting(|waits| chain.deleted_steps(&prepared, &run, &settings(), waits))
    }

    #[test]
    fn a_chain_takes_one_commit_size_and_a_base_of_whole_commits() {
        let per_commit = PER_COMMIT as u64;
        let edges = 4 * per_commit;
        let made = |base, loaded| {
            let profile = TUNING.name;
            Chain::new(profile, full().payload, edges, base, loaded, SEED)
        };
        let chain = made(per_commit, 3 * per_commit).unwrap();
        assert_eq!(chain.input.nodes_per_commit, 10_000);
        assert_eq!(chain.input.edges_per_commit, 10_000);
        assert_eq!((chain.base, chain.input.loaded), (10_000, 30_000));
        assert_eq!(chain.selection.end(), 30_000);
        for (base, loaded) in [
            (0, per_commit),
            (per_commit, per_commit),
            (2 * per_commit, per_commit),
            (per_commit - 1, 2 * per_commit),
            (per_commit, edges + 1),
        ] {
            assert!(made(base, loaded).is_err(), "{base} {loaded}");
        }
    }

    #[test]
    fn a_chain_sizes_the_base_the_interval_and_the_delete() {
        let chain = tiny();
        let scratch = Scratch::new("steps");
        let prepared = scratch.0.join("prepared");
        chain.prepare(&prepared, &settings()).unwrap();
        let left = compaction::store_mark(&prepared).unwrap();
        let run = scratch.0.join("run");
        let steps = waiting(|waits| chain.deleted_steps(&prepared, &run, &settings(), waits));
        assert_sized(&steps.unwrap());
        // The prepared base was neither written to nor opened.
        assert_eq!(compaction::store_mark(&prepared).unwrap(), left);
        for (read, held) in [
            ("base-read", Selection::none(12).unwrap()),
            ("interval-read", Selection::none(EDGES).unwrap()),
            ("delete-read", Selection::half(SEED, EDGES).unwrap()),
        ] {
            chain.holds(&run.join(read), &settings(), &held).unwrap();
        }
        let copy = scratch.0.join("prepared-read");
        prepared::copy(&prepared, &copy).unwrap();
        let base = Selection::none(12).unwrap();
        chain.holds(&copy, &settings(), &base).unwrap();
    }

    /// Why `chain` takes no step on the base at `prepared`.
    fn not_started(chain: &Chain, prepared: &Path, run: &Path, settings: &Requested) -> String {
        let steps = waiting(|waits| chain.deleted_steps(prepared, run, settings, waits));
        assert!(!run.join("base-read").exists());
        steps.err().unwrap().to_string()
    }

    #[test]
    fn a_base_made_otherwise_is_not_opened() {
        let scratch = Scratch::new("steps-made-otherwise");
        let prepared = scratch.0.join("prepared");
        let chain = tiny();
        chain.prepare(&prepared, &settings()).unwrap();
        let refused = |chain: &Chain, settings: &Requested, run: &str| {
            let run = scratch.0.join(run);
            let why = not_started(chain, &prepared, &run, settings);
            assert!(!run.exists(), "{why}");
            why
        };
        let other = "the base was made as ";
        let larger = Requested::defaults(64 << 20);
        assert!(refused(&chain, &larger, "settings").starts_with(other));
        let longer = Chain { base: 18, ..tiny() };
        assert!(refused(&longer, &settings(), "input").starts_with(other));
        let beside = made_beside(&prepared).unwrap();
        let mark = compaction::store_mark(&prepared).unwrap();
        let ordinary = Made {
            write_path: WritePath::Ordinary,
            ..chain.made(&settings(), mark)
        };
        fs::write(&beside, serde_json::to_string(&ordinary).unwrap()).unwrap();
        assert!(refused(&chain, &settings(), "path").starts_with(other));
        fs::remove_file(&beside).unwrap();
        let none = "no record of what the base was made with";
        assert!(refused(&chain, &settings(), "none").starts_with(none));
    }

    /// The record of one store does not stand for another of the same rows.
    #[test]
    fn a_record_left_of_another_store_is_refused() {
        let scratch = Scratch::new("steps-left-record");
        let prepared = scratch.0.join("prepared");
        let chain = tiny();
        chain.prepare(&prepared, &settings()).unwrap();
        let remove = || match prepared.is_dir() {
            true => fs::remove_dir_all(&prepared).unwrap(),
            false => fs::remove_file(&prepared).unwrap(),
        };
        remove();
        let larger = Requested::defaults(64 << 20);
        let refused = chain.prepare(&prepared, &larger).unwrap_err().to_string();
        assert!(refused.ends_with(".made: exists"), "{refused}");
        assert!(!prepared.exists());
        // The same rows in the same commits, made with other settings.
        let database = base(&prepared, &larger, &chain.base_input()).unwrap();
        arm::close(database, arm::CLOSE_LIMIT).unwrap();
        let run = scratch.0.join("run");
        let refused = not_started(&chain, &prepared, &run, &settings());
        assert_eq!(
            refused,
            "the store's files are not those the record was made of"
        );
        assert!(!run.exists());
    }

    /// The store is held to what it is, whatever the record beside it says.
    #[test]
    fn a_restored_base_of_other_rows_or_commits_stops_the_chain_before_any_step() {
        let scratch = Scratch::new("steps-other-base");
        let chain = tiny();
        let longer = Input {
            loaded: 18,
            ..grouped_by(6)
        };
        let other_properties = Input {
            payload: Payload::OneProperty,
            loaded: 12,
            ..grouped_by(6)
        };
        let other_commits = Input {
            loaded: 12,
            ..grouped_by(3)
        };
        for (name, input, why) in [
            (
                "rows",
                longer,
                "the store holds 18 edges, not the 12 that survive",
            ),
            (
                "properties",
                other_properties,
                "the restored base does not hold the stream's first edges",
            ),
            (
                "commits",
                other_commits,
                "the restored base was not made in the chain's commits",
            ),
        ] {
            let prepared = scratch.0.join(name);
            let database = base(&prepared, &settings(), &input).unwrap();
            arm::close(database, arm::CLOSE_LIMIT).unwrap();
            let mark = compaction::store_mark(&prepared).unwrap();
            let record = serde_json::to_string(&chain.made(&settings(), mark)).unwrap();
            fs::write(made_beside(&prepared).unwrap(), record).unwrap();
            let run = scratch.0.join(format!("run-{name}"));
            let refused = not_started(&chain, &prepared, &run, &settings());
            assert_eq!(refused, why, "{name}");
        }
    }

    /// A sized store of the tiny chain after its delete.
    fn one_step(scratch: &Scratch) -> (std::path::PathBuf, Step) {
        let store = scratch.0.join("store");
        let database = base(&store, &settings(), &tiny().input).unwrap();
        delete(&database, &tiny().selection, 6, || Ok(())).unwrap();
        let step = waiting(|waits| sized(database, &store, waits)).unwrap();
        (store, step)
    }

    /// The largest file of the store.
    fn a_data_file(store: &Path, step: &Step) -> std::path::PathBuf {
        let largest = step.files.iter().max_by_key(|file| file.bytes).unwrap();
        match largest.name.strip_prefix('/') {
            Some(name) => store.join(name),
            None => store.to_path_buf(),
        }
    }

    #[test]
    fn a_copy_that_lists_other_files_than_were_sized_is_refused() {
        let scratch = Scratch::new("admit-listing");
        let (store, step) = one_step(&scratch);
        let file = a_data_file(&store, &step);
        let longer = fs::metadata(&file).unwrap().len() + 1;
        let held = fs::File::options().write(true).open(&file).unwrap();
        held.set_len(longer).unwrap();
        let chain = tiny();
        let copy = scratch.0.join("copy");
        let refused = chain.admit(&step, &store, &copy, &settings(), &chain.selection);
        assert_eq!(
            refused.unwrap_err().to_string(),
            "the copy's files are not those that were sized"
        );
    }

    #[test]
    fn a_sized_store_that_reads_as_something_else_is_refused() {
        let scratch = Scratch::new("admit-reading");
        let (store, step) = one_step(&scratch);
        let chain = tiny();
        // Other edges deleted than the store's.
        let other = Selection::half(SEED + 1, EDGES).unwrap();
        let copy = scratch.0.join("copy");
        assert!(chain
            .admit(&step, &store, &copy, &settings(), &other)
            .is_err());
        // The same ids with other properties.
        let other = Chain {
            input: Input {
                payload: Payload::OneProperty,
                ..grouped_by(6)
            },
            ..tiny()
        };
        let copy = scratch.0.join("properties");
        let refused = other.admit(&step, &store, &copy, &settings(), &other.selection);
        assert_eq!(
            refused.unwrap_err().to_string(),
            "the store does not read back as the stream says"
        );
        let copy = scratch.0.join("again");
        chain
            .admit(&step, &store, &copy, &settings(), &chain.selection)
            .unwrap();
    }

    #[test]
    fn a_store_whose_blocks_cannot_be_told_is_not_sized() {
        let scratch = Scratch::new("steps-unsized");
        let store = scratch.0.join("store");
        let database = base(&store, &settings(), &tiny().input).unwrap();
        // A second name, which shares the file's blocks.
        let file = match arm::ARM {
            "redb" => store.clone(),
            _ => store.join("LOG"),
        };
        fs::hard_link(file, scratch.0.join("again")).unwrap();
        let refused = waiting(|waits| sized(database, &store, waits));
        let refused = refused.err().unwrap().to_string();
        assert!(
            refused.starts_with("the store's size is unavailable"),
            "{refused}"
        );
    }

    /// A clock that does not move gives a window of no length, however many readings it holds.
    #[test]
    fn a_quiet_verdict_over_no_time_is_not_sized() {
        let scratch = Scratch::new("steps-no-window");
        let store = scratch.0.join("store");
        let database = base(&store, &settings(), &tiny().input).unwrap();
        quiesce::steps();
        let sized = sized(
            database,
            &store,
            &mut Waits {
                clock: &mut || Duration::ZERO,
                pause: &mut { pause },
            },
        );
        // redb reports no background work, so there is no window to hold it to.
        if arm::ARM == "redb" {
            sized.unwrap();
            return;
        }
        assert_eq!(
            sized.err().unwrap().to_string(),
            "the engine was not seen quiet for the rule's window"
        );
        assert_eq!(quiesce::steps(), ["chain maintained"]);
    }

    #[test]
    fn a_step_is_sized_after_the_close_and_before_any_reader() {
        let scratch = Scratch::new("steps-order");
        quiesce::steps();
        let (store, step) = one_step(&scratch);
        let chain = tiny();
        let copy = scratch.0.join("copy");
        chain
            .admit(&step, &store, &copy, &settings(), &chain.selection)
            .unwrap();
        assert_eq!(
            quiesce::steps(),
            [
                "chain maintained",
                "chain quiet",
                "chain closed",
                "chain sized",
                "chain copied",
                "chain listed",
                "chain open",
            ]
        );
    }

    /// RocksDB sets its information log aside at every open, so what was sized shows how often
    /// the store had been opened, by whatever call.
    #[test]
    fn a_sized_store_was_opened_only_to_check_and_to_work_on_it() {
        if arm::ARM == "redb" {
            return;
        }
        let scratch = Scratch::new("steps-opens");
        let chain = tiny();
        let steps = three_steps(&chain, &scratch).unwrap();
        let set_aside = |files: &[Listed]| {
            files
                .iter()
                .filter(|file| file.name.starts_with("/LOG.old."))
                .count()
        };
        let prepared = set_aside(&listed(&scratch.0.join("prepared")).unwrap());
        // The check of the restored base and the step's own open, then one open a step.
        let opens = steps.map(|step| set_aside(&step.files) - prepared);
        assert_eq!(opens, [2, 3, 4]);
    }

    /// The lists agree, as the table was gone when the store was sized. redb has no tables to lose.
    #[test]
    fn a_table_lost_before_the_sizing_is_found_by_the_read_back() {
        if arm::ARM == "redb" {
            return;
        }
        let scratch = Scratch::new("admit-table");
        let (store, mut step) = one_step(&scratch);
        for file in &step.files {
            if file.name.ends_with(".sst") {
                fs::remove_file(store.join(&file.name[1..])).unwrap();
                break;
            }
        }
        step.files = listed(&store).unwrap();
        let chain = tiny();
        let copy = scratch.0.join("copy");
        let refused = chain.admit(&step, &store, &copy, &settings(), &chain.selection);
        let refused = refused.unwrap_err().to_string();
        assert!(!refused.contains("were sized"), "{refused}");
    }

    /// The frozen small input: the stream's first edges folded onto 300 nodes.
    fn remapped() -> Chain {
        let input = Input {
            profile: prefix::PROFILE.into(),
            edges: 1_001,
            nodes_per_commit: PER_COMMIT as u64,
            edges_per_commit: 100,
            loaded: 1_001,
            ..input()
        };
        Chain::with_input(input, 500, SEED).unwrap()
    }

    #[test]
    fn a_chain_runs_on_the_remapped_prefix() {
        let chain = remapped();
        let scratch = Scratch::new("steps-prefix");
        assert_sized(&three_steps(&chain, &scratch).unwrap());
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

        #[test]
        fn a_chain_takes_all_four_steps() {
            four_steps(&tiny(), "steps-control");
        }

        /// The prefix's store: its nodes in one commit, 500 edges in five, and no name. Its rows
        /// are those of the driver's replay of the same edges.
        #[test]
        fn a_chain_takes_all_four_steps_on_the_remapped_prefix() {
            let scratch = four_steps(&remapped(), "steps-control-prefix");
            let run = scratch.0.join("run");
            // The replay takes another grouping of a base than the chain's; its rows do not differ.
            let replayed = Input {
                edges_per_commit: 32,
                ..remapped().base_input()
            };
            let replayed = drive::expect(&replayed.into(), &[]).unwrap();
            let database = arm::open(&scratch.0.join("prepared"), &settings()).unwrap();
            let none = Selection::none(500).unwrap();
            let held = observe(&database, 300, &none).unwrap();
            assert_eq!(held, replayed.base().unwrap().state);
            drop(database);
            for (store, commits) in [
                (scratch.0.join("prepared"), 6),
                // The nodes, the survivors of 1,001 positions, and the edge written just above.
                (run.join("control"), 1 + 11 + 1),
            ] {
                let database = arm::open(&store, &settings()).unwrap();
                assert_eq!(database.commit_seq().unwrap(), commits);
                assert_eq!(first_free_reltype(&database), RelTypeId(0));
            }
        }

        /// A base with the driver's names, and so one commit more, is not the prefix's.
        #[test]
        fn a_prefix_base_with_names_is_not_the_drivers() {
            let chain = remapped();
            let scratch = Scratch::new("steps-prefix-named");
            let prepared = scratch.0.join("prepared");
            let input = chain.base_input();
            let database = nodes(&prepared, &settings(), &input).unwrap();
            drive::intern_names(&database).unwrap();
            interval(&database, &input, 0..input.loaded).unwrap();
            arm::close(database, arm::CLOSE_LIMIT).unwrap();
            let mark = compaction::store_mark(&prepared).unwrap();
            let record = serde_json::to_string(&chain.made(&settings(), mark)).unwrap();
            fs::write(made_beside(&prepared).unwrap(), record).unwrap();
            let run = scratch.0.join("run");
            let refused = not_started(&chain, &prepared, &run, &settings());
            assert_eq!(
                refused,
                "the restored base was not made in the chain's commits"
            );
        }

        /// The id a new relationship type would get, were the name new to the store.
        fn first_free_reltype(database: &Database) -> RelTypeId {
            let write = database.begin_write().unwrap();
            write.intern_reltype("a name no store has").unwrap()
        }

        fn four_steps(chain: &Chain, name: &str) -> Scratch {
            let scratch = Scratch::new(name);
            let end = chain.input.loaded;
            let prepared = scratch.0.join("prepared");
            chain.prepare(&prepared, &settings()).unwrap();
            let run = scratch.0.join("run");
            let steps = waiting(|waits| chain.steps(&prepared, &run, &settings(), waits)).unwrap();
            assert_sized(&steps);
            let held = &chain.selection;
            let read = run.join("control-read");
            chain.holds(&read, &settings(), held).unwrap();
            // Built apart from the deleted store, and left with the same next id.
            for store in ["store", "control"] {
                let database = arm::open(&run.join(store), &settings()).unwrap();
                assert_eq!(next_edge_id(&database), EdgeId(end), "{store}");
            }
            scratch
        }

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
            let database = nodes(path, &settings(), input).unwrap();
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
