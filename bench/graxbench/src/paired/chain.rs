//! The stores of the space measurement: a base, the interval written on it, the deletion of the
//! selected edges from that store, and the control, built from the survivors alone with the same
//! nodes, names and payloads, every edge under the id it had. Nodes and edges are written through
//! ingest; the deletion is not.
//!
//! The sizes are taken in steps: the restored base, the store after the interval, after the delete,
//! and the control, the last only in a build with the call that skips edge ids, which a measuring
//! run needs. Each step maintains its store to a fixed point, waits for the engine, closes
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

#[cfg(test)]
use super::second::Payload;
use super::{
    chain_input::{self, Selection},
    compaction,
    drive::{self, Input, WritePath},
    engine_log,
    gate::{Cell, ChainCell, Mode, Run},
    identity::{is_sha256, sha256_hex, Host},
    observe::Sources,
    parity,
    prepared::{self, Listed, Maintained},
    quiesce::{self, Verdict, RULE},
    record::{
        chain_sha256, measured_identity, named, publishable, Agreed, BaseCheck, Build, ChainRecord,
        ChainStep, Figure, Figures, LoadedWith, Rewritten, RunMode, StoreSeen, Waited, Wrote,
        CHAIN_CHECKED, CHAIN_RESTORE, CHAIN_STEPS,
    },
    second::{Base, Interval, State},
    settings::Requested,
    space, Outcome,
};
use crate::arm;

/// Rows to a commit, of nodes, of edges and of deletions.
pub(super) const PER_COMMIT: usize = 10_000;

/// Makes a new store at `path`, which must not exist, with the names where
/// the input's store has them, `input`'s nodes and its first `loaded` edges,
/// and returns it open.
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
fn interval(database: &Database, input: &Input, positions: Range<u64>) -> Outcome<Wrote> {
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
    let mut wrote = Wrote::default();
    for ids in drive::runs(positions, input.edges_per_commit) {
        let count = ids.end - ids.start;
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
        wrote.commits += 1;
        wrote.edges += count;
    }
    Ok(wrote)
}

/// Deletes the selected edges in the order of the stream. `committed` runs after each commit, and
/// its error stops the deletion there.
fn delete(
    database: &Database,
    selection: &Selection,
    per_commit: usize,
    mut committed: impl FnMut() -> Outcome<()>,
) -> Outcome<Wrote> {
    if database.edge_count()? != selection.end() {
        return Err("the selection does not end where the store's edges do".into());
    }
    let deleted: Vec<_> = selection.deleted().collect();
    let mut wrote = Wrote::default();
    for ids in deleted.chunks(per_commit) {
        let write = database.begin_write()?;
        for &id in ids {
            write.delete_edge(EdgeId(id))?;
            wrote.edges += 1;
        }
        write.commit()?;
        wrote.commits += 1;
        committed()?;
    }
    Ok(wrote)
}

#[cfg(test)]
thread_local! {
    static IDLE: std::cell::Cell<&'static str> = const { std::cell::Cell::new("") };
}

/// Whether a test has the step of this name write nothing.
#[cfg(test)]
fn idle(step: &str) -> bool {
    IDLE.get() == step
}

#[cfg(not(test))]
fn idle(_: &str) -> bool {
    false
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
    uuid: String,
    wrote: Wrote,
    /// Set once the sizes are admitted.
    read_back: Option<Base>,
    /// Of an engine with a log, what its one open of the store wrote.
    rewritten: Option<Rewritten>,
    /// What each call of `maintain` reported, and how the wait after them ended.
    maintained: Vec<Maintained>,
    quiescence: Verdict,
    /// Every file of the closed store that was sized.
    files: Vec<Listed>,
    sizes: Figures,
}

/// The time and the pause that the wait for a quiet engine reads and takes.
pub(super) struct Waits<'a> {
    clock: &'a mut dyn FnMut() -> Duration,
    pause: &'a mut dyn FnMut(Duration),
}

impl Chain {
    #[cfg(test)]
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
    fn holds(&self, path: &Path, settings: &Requested, held: &Selection) -> Outcome<Base> {
        let stream = self.input.stream()?;
        let expected = State::surviving(&stream, held.end(), |id| held.is_deleted(id))?;
        let database = open(path, settings)?;
        let found = chain_input::observe(&database, stream.nodes(), held)?;
        let commits = database.commit_seq()?;
        arm::close(database, arm::CLOSE_LIMIT)?;
        match found == expected {
            true => Ok(Base {
                state: found,
                commits: commits.saturating_sub(self.input.own_commits()),
            }),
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
    ) -> Outcome<Base> {
        prepared::copy(store, copy)?;
        quiesce::step("chain copied");
        if listed(copy)? != step.files {
            return Err("the copy's files are not those that were sized".into());
        }
        quiesce::step("chain listed");
        self.holds(copy, settings, held)
    }

    /// Makes in the new directory `dir` a full copy of the base at `prepared`, holds it to the
    /// stream and returns it as it is left, closed.
    fn restore(&self, prepared: &Path, dir: &Path, settings: &Requested) -> Outcome<StoreSeen> {
        self.made_as_asked(prepared, settings)?;
        fs::create_dir(dir)?;
        let store = dir.join("store");
        prepared::copy(prepared, &store)?;
        // Before the first step, whose own maintenance follows whatever this open leaves.
        self.restored(&store, settings)?;
        Ok(StoreSeen::of(&store)?)
    }

    /// The first three steps, on the restored base in `dir`: as it is, after the interval, and
    /// after the delete.
    fn steps_on(&self, dir: &Path, settings: &Requested, waits: &mut Waits) -> Outcome<[Step; 3]> {
        let store = dir.join("store");
        let restored = Selection::none(self.base)?;

        let mut first = step(&store, settings, waits, |_| Ok(Wrote::default()))?;
        let read = dir.join("base-read");
        first.read_back = Some(self.admit(&first, &store, &read, settings, &restored)?);

        let mut second = step(&store, settings, waits, |database| {
            if idle("interval") {
                return Ok(Wrote::default());
            }
            interval(database, &self.input, self.base..self.input.loaded)
        })?;
        let all = Selection::none(self.input.loaded)?;
        let read = dir.join("interval-read");
        second.read_back = Some(self.admit(&second, &store, &read, settings, &all)?);

        let per_commit = usize::try_from(self.input.edges_per_commit)?;
        let mut third = step(&store, settings, waits, |database| {
            if idle("delete") {
                return Ok(Wrote::default());
            }
            delete(database, &self.selection, per_commit, || Ok(()))
        })?;
        let read = dir.join("delete-read");
        third.read_back = Some(self.admit(&third, &store, &read, settings, &self.selection)?);

        Ok([first, second, third])
    }

    #[cfg(test)]
    fn deleted_steps(
        &self,
        prepared: &Path,
        dir: &Path,
        settings: &Requested,
        waits: &mut Waits,
    ) -> Outcome<[Step; 3]> {
        self.restore(prepared, dir, settings)?;
        self.steps_on(dir, settings, waits)
    }

    fn steps_shown(&self) -> Outcome<[(Wrote, Base); 4]> {
        let stream = self.input.stream()?;
        let at = |loaded: u64| -> Outcome<Base> {
            let input = Input {
                loaded,
                ..self.input.clone()
            };
            Ok(Interval::new(&stream, input.loaded(&stream)?, 1, loaded)?.base)
        };
        let (base, full) = (at(self.base)?, at(self.input.loaded)?);
        let (loaded, per_commit) = (self.input.loaded, self.input.edges_per_commit);
        let deleted = loaded - self.selection.survivors();
        let after = Base {
            state: State::surviving(&stream, loaded, |id| self.selection.is_deleted(id))?,
            commits: full.commits + deleted.div_ceil(per_commit),
        };
        // The control writes the interval's commits, without the deleted edges.
        let control = Base {
            commits: full.commits,
            ..after
        };
        let wrote = |commits, edges| Wrote { commits, edges };
        Ok([
            (Wrote::default(), base),
            (wrote(full.commits - base.commits, loaded - self.base), full),
            (wrote(deleted.div_ceil(per_commit), deleted), after),
            (
                wrote(loaded.div_ceil(per_commit), loaded - deleted),
                control,
            ),
        ])
    }

    /// The record of the check of this chain's restored base, left as `store` says.
    fn check_of(
        &self,
        scope: &str,
        session: &str,
        repetition: u32,
        cell: &Cell,
        store: StoreSeen,
    ) -> Outcome<BaseCheck> {
        let input = self.base_input();
        let stream = input.stream()?;
        let base = Interval::new(&stream, input.loaded(&stream)?, 1, self.base)?.base;
        Ok(BaseCheck {
            arm: arm::ARM.into(),
            session: session.into(),
            repetition,
            expected_sha256: sha256_hex(serde_json::to_string(&base)?.as_bytes()),
            base: Some(base),
            loaded_with: Some(self.made(&cell.settings, String::new()).loaded_with),
            fixture: None,
            store: Some(store),
            when: CHAIN_CHECKED.into(),
            write_path: Some(WritePath::Ingest),
            chain_sha256: Some(chain_sha256(scope, &serde_json::to_value(cell)?)),
        })
    }
}

/// The chain that a run file asks for.
fn asked(cell: &Cell) -> Outcome<Chain> {
    let Some(ChainCell { base, seed }) = cell.chain else {
        return Err("the run file asks for no chain".into());
    };
    if !cell.phases.is_empty() || cell.warm || !cell.disk_waits {
        return Err("a chain has no phases and no warm-up, and waits for the disk".into());
    }
    Chain::with_input(cell.input.of_stream()?.clone(), base, seed)
}

/// What each step of `cell`'s chain writes and reads back as, the control's last.
pub(super) fn steps_of(cell: &Cell) -> Outcome<[(Wrote, Base); 4]> {
    asked(cell)?.steps_shown()
}

/// The check that restoring the base of `cell`'s chain writes, of the store left as `store` says.
pub(super) fn check_for(
    scope: &str,
    session: &str,
    repetition: u32,
    cell: &Cell,
    store: StoreSeen,
) -> Outcome<BaseCheck> {
    asked(cell)?.check_of(scope, session, repetition, cell, store)
}

/// Makes at `path` the prepared base of the run's chain.
pub fn chain_prepare(path: &Path, run: &Run) -> Outcome<()> {
    asked(&run.cell)?.prepare(path, &run.cell.settings)
}

/// Restores the prepared base into the new directory `dir` and returns the check of it, which
/// [`chain_run`] asks for.
pub fn chain_restore(prepared: &Path, dir: &Path, run: &Run) -> Outcome<BaseCheck> {
    let chain = asked(&run.cell)?;
    let settings = &run.cell.settings;
    let store = chain.restore(prepared, dir, settings)?;
    check_for(&run.scope, &run.session, run.repetition, &run.cell, store)
}

/// What the program knows of itself and of where it runs.
pub struct Program<'a> {
    pub commit: Option<&'a str>,
    pub host: Option<Host>,
}

/// The folders a chain makes beside its restored store.
const MADE_BY_STEPS: [&str; 5] = [
    "base-read",
    "interval-read",
    "delete-read",
    "control",
    "control-read",
];

/// Refuses a place for the record that cannot take it, or that is in the store or is one of the
/// paths the chain's steps make. Another file in the restored folder serves.
fn record_place(dir: &Path, to: &Path) -> Outcome<()> {
    publishable(&dir.join("store"), to)?;
    let name = to.file_name().and_then(|name| name.to_str());
    let taken = |made: &&str| name.is_some_and(|name| name.eq_ignore_ascii_case(made));
    if fs::canonicalize(engine_log::folder(to))? == fs::canonicalize(dir)?
        && MADE_BY_STEPS.iter().any(taken)
    {
        return Err("the file for the record is a path the chain makes".into());
    }
    Ok(())
}

/// A measuring chain on the old arm runs the change to the tag's sources that was agreed.
fn agreed_change(arm: &str, agreed: Option<&str>, run: Option<&str>) -> Outcome<()> {
    named(arm)?;
    match arm != "redb" || agreed.is_some_and(is_sha256) && agreed == run {
        true => Ok(()),
        false => Err("the change to the tag's sources is not the one agreed".into()),
    }
}

/// Takes the chain's steps on the store that `check` was made of, unused since, and returns the
/// record. A run that only checks takes the steps and keeps no size.
pub fn chain_run(
    dir: &Path,
    run: &Run,
    check: &BaseCheck,
    mode: &Mode,
    program: Program<'_>,
    sources: Sources<'_>,
) -> Outcome<ChainRecord> {
    let chain = asked(&run.cell)?;
    let settings = &run.cell.settings;
    let measuring = matches!(mode, Mode::Measure(_));
    let per_commit = PER_COMMIT as u64;
    let store = dir.join("store");
    let build = Build {
        engine: arm::ARM.into(),
        commit: program.commit.map(str::to_owned),
        debug: cfg!(debug_assertions),
    };
    let supplied = &run.supplied;
    // All of it is decided before a store is opened.
    if let Mode::Measure(authorised) = mode {
        if !cfg!(feature = "edge-id-skip") {
            return Err("a measuring chain needs the control, which this build cannot make".into());
        }
        if (chain.input.nodes_per_commit, chain.input.edges_per_commit) != (per_commit, per_commit)
        {
            return Err("a measuring chain writes 10,000 rows to a commit".into());
        }
        measured_identity(
            &build,
            &run.binary_sha256,
            supplied.driver_source_sha256.as_deref(),
            supplied.build_flags.as_deref(),
            supplied.commits.as_ref(),
        )?;
        agreed_change(
            arm::ARM,
            authorised.tag_patch_sha256.as_deref(),
            supplied.tag_patch_sha256.as_deref(),
        )?;
        if supplied.record.is_none() {
            return Err("nowhere to publish the record".into());
        }
    }
    // Before the steps, which a record that cannot be published would waste.
    if let Some(to) = &supplied.record {
        record_place(dir, Path::new(to))?;
    }
    let Some(seen) = &check.store else {
        return Err("the check is of no store".into());
    };
    let written = check_for(
        &run.scope,
        &run.session,
        run.repetition,
        &run.cell,
        seen.clone(),
    )?;
    if *check != written {
        return Err("the check of the restored base is not of this run".into());
    }
    seen.holds(&store)?;
    for name in MADE_BY_STEPS {
        match dir.join(name).symlink_metadata() {
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
            Ok(_) => return Err(format!("{}: exists", dir.join(name).display()).into()),
        }
    }
    let mut waits = Waits {
        clock: sources.clock,
        pause: sources.pause,
    };
    #[allow(unused_mut, reason = "the control's step needs the feature")]
    let mut steps = Vec::from(chain.steps_on(dir, settings, &mut waits)?);
    #[cfg(feature = "edge-id-skip")]
    steps.push(chain.control_step(dir, settings, &mut waits)?);
    let steps = CHAIN_STEPS
        .into_iter()
        .zip(steps)
        .map(|(name, step)| {
            Ok(ChainStep {
                name: name.into(),
                uuid: step.uuid,
                maintained: step.maintained,
                quiescence: match step.quiescence {
                    Verdict::Quiet {
                        samples,
                        last,
                        window,
                    } => Some(Waited {
                        samples,
                        window,
                        last: measuring.then_some(last),
                    }),
                    Verdict::NoBackgroundWork => None,
                },
                sizes: if measuring {
                    step.sizes
                } else {
                    Figures::new()
                },
                files: if measuring { step.files } else { Vec::new() },
                rewritten: step.rewritten.filter(|_| measuring),
                wrote: step.wrote,
                read_back: step.read_back.ok_or("a step that was not read back")?,
            })
        })
        .collect::<Outcome<Vec<_>>>()?;
    let agreed = match mode {
        Mode::Check => None,
        Mode::Measure(authorised) => Some(Agreed {
            repetitions: authorised.repetitions,
            expected_minutes: authorised.expected_minutes,
            disk_bytes: authorised.disk_bytes,
            stop_conditions: authorised.stop_conditions.clone(),
        }),
    };
    let record = ChainRecord {
        version: 1,
        mode: if measuring {
            RunMode::Measure
        } else {
            RunMode::Check
        },
        scope: run.scope.clone(),
        repetition: run.repetition,
        session: run.session.clone(),
        cell: serde_json::to_value(&run.cell)?,
        build,
        binary_sha256: run.binary_sha256.clone(),
        driver_source_sha256: run.supplied.driver_source_sha256.clone(),
        tag_patch_sha256: run.supplied.tag_patch_sha256.clone(),
        commits: run.supplied.commits.clone(),
        build_flags: run.supplied.build_flags.clone(),
        host: program.host,
        agreed,
        restore: CHAIN_RESTORE.into(),
        base_check: check.clone(),
        steps,
    };
    record.check()?;
    Ok(record)
}

/// One step on the closed store at `store`: what `work` does to it in one open, then [`sized`].
fn step(
    store: &Path,
    settings: &Requested,
    waits: &mut Waits,
    work: impl FnOnce(&Database) -> Outcome<Wrote>,
) -> Outcome<Step> {
    let before = match arm::HAS_ENGINE_LOG {
        true => Some((engine_log::files(store)?, listed(store)?)),
        false => None,
    };
    let database = open(store, settings)?;
    let wrote = work(&database)?;
    let mut step = sized(database, store, waits)?;
    step.wrote = wrote;
    if let Some((logs, files)) = before {
        step.rewritten = Some(rewritten(store, &logs, &files, &step.files)?);
    }
    Ok(step)
}

/// What the one open of `store` since `logs` wrote, by its log, and which of its tables are those
/// of `before`. A log that cannot tell it is refused.
fn rewritten(
    store: &Path,
    logs: &engine_log::Files,
    before: &[Listed],
    after: &[Listed],
) -> Outcome<Rewritten> {
    // What the log holds, sizes among it, is not repeated: a run that only checks tells of none.
    let ([flushed_bytes, recovered_bytes, compacted_bytes], _) =
        engine_log::written(store, logs, 0).map_err(without_detail)?;
    let (tables_kept, tables_new) = after
        .iter()
        .map(|file| file.name.clone())
        .filter(|name| space::is_table(name))
        .partition(|name| before.iter().any(|file| file.name == *name));
    Ok(Rewritten {
        flushed_bytes,
        recovered_bytes,
        compacted_bytes,
        tables_kept,
        tables_new,
    })
}

/// An engine's log refusal without what it quotes from the log.
fn without_detail(why: String) -> String {
    why.split_once(": ")
        .map_or(why.as_str(), |(said, _)| said)
        .to_owned()
}

/// Maintains the store at `store`, open as `database`, to a fixed point, waits until its engine is
/// quiet, closes it and takes its files and blocks. A store with no fixed point is not sized.
fn sized(mut database: Database, store: &Path, waits: &mut Waits) -> Outcome<Step> {
    let uuid = format!("{:032x}", database.database_id().0);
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
        uuid,
        wrote: Wrote::default(),
        read_back: None,
        rewritten: None,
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
    ) -> Outcome<Wrote> {
        let stream = input.stream()?;
        input.loaded(&stream)?;
        let end = selection.end();
        if end != input.loaded {
            return Err("the selection does not end where the loaded edges do".into());
        }
        let database = nodes(path, settings, input)?;
        let mut wrote = Wrote::default();
        let end = if idle("control") { 0 } else { end };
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
                    wrote.edges += 1;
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
            wrote.commits += 1;
        }
        arm::close(database, arm::CLOSE_LIMIT)?;
        Ok(wrote)
    }

    impl Chain {
        /// The control, built in `dir` and sized.
        pub(super) fn control_step(
            &self,
            dir: &Path,
            settings: &Requested,
            waits: &mut Waits,
        ) -> Outcome<Step> {
            let store = dir.join("control");
            let wrote = control(&store, settings, &self.input, &self.selection)?;
            let mut fourth = step(&store, settings, waits, |_| Ok(wrote))?;
            let read = dir.join("control-read");
            fourth.read_back =
                Some(self.admit(&fourth, &store, &read, settings, &self.selection)?);
            Ok(fourth)
        }

        /// The four steps in the new directory `dir`, the last of them the control's.
        #[cfg(test)]
        pub(super) fn steps(
            &self,
            prepared: &Path,
            dir: &Path,
            settings: &Requested,
            waits: &mut Waits,
        ) -> Outcome<[Step; 4]> {
            let [first, second, third] = self.deleted_steps(prepared, dir, settings, waits)?;
            let fourth = self.control_step(dir, settings, waits)?;
            Ok([first, second, third, fourth])
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{cell::Cell, os::unix::fs::PermissionsExt};

    use grax_core::RelTypeId;

    use super::*;
    use crate::paired::{
        chain_input::observe,
        drive::{tests::input, DRIVER_COMMITS},
        gate::authorise,
        prefix,
        record::{require_backlog, require_quiescence, Commits, Filter},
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

    /// The run file of a chain on the tiny stream, which writes its record nowhere.
    fn run_of(edges_per_commit: u64, base: u64, loaded: u64) -> Run {
        let input = Input {
            edges: loaded,
            nodes_per_commit: edges_per_commit,
            edges_per_commit,
            loaded,
            ..full()
        };
        serde_json::from_value(serde_json::json!({
            "scope": "s", "repetition": 0, "session": "n", "binary_sha256": "c".repeat(64),
            "cell": {
                "name": "c", "warm": false, "disk_waits": true, "settings": settings(),
                "input": input, "phases": [], "chain": {"base": base, "seed": SEED}
            }
        }))
        .unwrap()
    }

    /// The base of `run`'s chain, restored in `name` under `scratch`, and the check of it.
    fn restored_for(run: &Run, scratch: &Scratch, name: &str) -> (PathBuf, BaseCheck) {
        let prepared = scratch.0.join(format!("{name}-base"));
        chain_prepare(&prepared, run).unwrap();
        let dir = scratch.0.join(name);
        let check = chain_restore(&prepared, &dir, run).unwrap();
        (dir, check)
    }

    /// [`chain_run`] with a clock that moves only by the pauses asked for.
    fn ran(
        dir: &Path,
        run: &Run,
        check: &BaseCheck,
        mode: &Mode,
        commit: Option<&str>,
    ) -> Outcome<ChainRecord> {
        let now = Cell::new(Duration::ZERO);
        let host = matches!(mode, Mode::Measure(_)).then(|| Host {
            machine: "m".into(),
            boot: "b".into(),
            session: run.session.clone(),
        });
        let sources = Sources {
            clock: &mut || now.get(),
            wall: &mut std::time::SystemTime::now,
            read: &|path| fs::read_to_string(path),
            pause: &mut |span| {
                now.set(now.get() + span);
                pause(span);
            },
        };
        chain_run(dir, run, check, mode, Program { commit, host }, sources)
    }

    #[test]
    fn a_checked_chain_keeps_the_steps_and_no_size() {
        let scratch = Scratch::new("run-check");
        let run = run_of(6, 12, EDGES);
        let (dir, check) = restored_for(&run, &scratch, "run");
        let record = ran(&dir, &run, &check, &Mode::Check, None).unwrap();
        let names: Vec<_> = record.steps.iter().map(|step| step.name.as_str()).collect();
        let steps = if cfg!(feature = "edge-id-skip") { 4 } else { 3 };
        assert_eq!(names, CHAIN_STEPS[..steps]);
        assert_eq!(record.base_check, check);
        assert!(record.agreed.is_none() && record.host.is_none());
        for step in &record.steps {
            assert!(step.sizes.is_empty() && step.files.is_empty() && step.rewritten.is_none());
        }
        // No size of any kind, the engine's readings at the end of a wait among them.
        let steps = serde_json::to_string(&record.steps).unwrap();
        assert!(!steps.contains("bytes"), "{steps}");
        let mut read = record.clone();
        match &mut read.steps[0].quiescence {
            Some(waited) => waited.last = Some(quiesce::EngineWork::default()),
            None => assert_eq!(arm::ARM, "redb"),
        }
        assert_eq!(read.check().is_err(), arm::HAS_ENGINE_LOG);
        // The record holds the uuid of the store that was sized.
        let store = open(&dir.join("store"), &settings()).unwrap();
        let uuid = format!("{:032x}", store.database_id().0);
        assert_eq!(record.steps[2].uuid, uuid);
    }

    /// Why a checked chain is refused when the step `step` writes nothing.
    fn idle_run(step: &'static str) -> String {
        let scratch = Scratch::new(&format!("run-idle-{step}"));
        let run = run_of(6, 12, EDGES);
        let (dir, check) = restored_for(&run, &scratch, "run");
        IDLE.set(step);
        let refused = ran(&dir, &run, &check, &Mode::Check, None);
        IDLE.set("");
        refused.unwrap_err().to_string()
    }

    #[test]
    fn an_interval_that_writes_nothing_is_refused() {
        assert_eq!(idle_run("interval"), "edge 12 is missing");
    }

    #[test]
    fn a_delete_that_writes_nothing_is_refused() {
        assert_eq!(idle_run("delete"), "edge 1 was not deleted");
    }

    #[test]
    fn a_record_of_a_step_that_does_not_show_its_writes_is_refused() {
        let scratch = Scratch::new("run-unshown");
        let run = run_of(6, 12, EDGES);
        let (dir, check) = restored_for(&run, &scratch, "run");
        let record = ran(&dir, &run, &check, &Mode::Check, None).unwrap();
        for at in 1..record.steps.len() {
            // Neither the driver's counts nor the state read back stands without the other.
            let mut uncounted = record.clone();
            uncounted.steps[at].wrote = Wrote::default();
            let mut unread = record.clone();
            unread.steps[at].read_back = record.steps[at - 1].read_back;
            if at == 3 {
                unread.steps[at].read_back = record.steps[1].read_back;
            }
            for changed in [uncounted, unread] {
                let refused = changed.check().unwrap_err();
                assert!(refused.contains("does not show"), "{at}: {refused}");
            }
        }
    }

    #[test]
    fn a_name_that_is_neither_arms_is_refused_everywhere() {
        const NONE: &str = "no engine of that name";
        let scratch = Scratch::new("run-no-engine");
        let run = run_of(6, 12, EDGES);
        let (dir, check) = restored_for(&run, &scratch, "run");
        let mut record = ran(&dir, &run, &check, &Mode::Check, None).unwrap();
        record.build.engine = "other".into();
        record.base_check.arm = "other".into();
        assert!(record.check().unwrap_err().contains(NONE));
        let commits = Some(Commits {
            redb: "a".repeat(40),
            rocksdb: "b".repeat(40),
        });
        record.build.commit = Some("b".repeat(40));
        let hash = "c".repeat(64);
        let identity = measured_identity(
            &record.build,
            &hash,
            Some(&hash),
            Some(""),
            commits.as_ref(),
        );
        assert_eq!(identity.unwrap_err(), NONE);
        let none = Figures::new();
        assert_eq!(require_quiescence(&none, "other").unwrap_err(), NONE);
        assert_eq!(require_backlog(&none, "other").unwrap_err(), NONE);
        let unnamed = agreed_change("other", None, None).unwrap_err();
        assert_eq!(unnamed.to_string(), NONE);
        let store = dir.join("store");
        let (sizes, files) = space::figures_and_files(&store);
        assert!(space::accounted(&sizes, &files, arm::ARM));
        // What the sizes of a directory store are is not taken for another engine's.
        if arm::HAS_ENGINE_LOG {
            assert!(!space::accounted(&sizes, &files, "other"));
        }
    }

    #[test]
    fn a_record_does_not_take_the_base_of_another_chain_or_commit_size() {
        let scratch = Scratch::new("run-other-base");
        let [record, longer] = [12, 18].map(|base| {
            let run = run_of(6, base, EDGES);
            let (dir, check) = restored_for(&run, &scratch, &format!("run-{base}"));
            ran(&dir, &run, &check, &Mode::Check, None).unwrap()
        });
        let mut other = record.clone();
        other.base_check.base = longer.base_check.base;
        other.base_check.expected_sha256 = longer.base_check.expected_sha256;
        let refused = other.check().unwrap_err();
        assert!(refused.contains("not of this run"), "{refused}");
        let mut measured = record.clone();
        measured.mode = RunMode::Measure;
        let refused = measured.check().unwrap_err();
        assert!(refused.contains("another commit size"), "{refused}");
    }

    #[test]
    fn a_chain_is_not_run_on_another_store_or_for_another_run() {
        let scratch = Scratch::new("run-refused");
        let run = run_of(6, 12, EDGES);
        let (dir, check) = restored_for(&run, &scratch, "run");
        let refused = |run: &Run, check: &BaseCheck| {
            let why = ran(&dir, run, check, &Mode::Check, None).unwrap_err();
            assert!(!dir.join("base-read").exists());
            why.to_string()
        };
        let mut later = run.clone();
        later.repetition += 1;
        let mut other_base = run.clone();
        other_base.cell.chain = Some(ChainCell {
            base: 18,
            seed: SEED,
        });
        let mut unnamed = check.clone();
        unnamed.write_path = Some(WritePath::Ordinary);
        // Nor another selection, interval, cell or scope on the same base.
        let [mut seeded, mut longer, mut named, mut scoped] = [(); 4].map(|()| run.clone());
        seeded.cell.chain = Some(ChainCell {
            base: 12,
            seed: SEED + 1,
        });
        longer.cell.input = Input {
            loaded: EDGES - 6,
            ..grouped_by(6)
        }
        .into();
        named.cell.name = "other".into();
        scoped.scope = "other".into();
        for (run, check) in [
            (&later, &check),
            (&other_base, &check),
            (&run, &unnamed),
            (&seeded, &check),
            (&longer, &check),
            (&named, &check),
            (&scoped, &check),
        ] {
            let why = refused(run, check);
            assert_eq!(why, "the check of the restored base is not of this run");
        }
        let mut plain = run.clone();
        plain.cell.chain = None;
        assert_eq!(refused(&plain, &check), "the run file asks for no chain");
        let mut warmed = run.clone();
        warmed.cell.warm = true;
        assert!(refused(&warmed, &check).starts_with("a chain has no phases"));
        // A copy of the checked store in its place.
        let store = dir.join("store");
        let aside = scratch.0.join("aside");
        fs::rename(&store, &aside).unwrap();
        prepared::copy(&aside, &store).unwrap();
        assert!(refused(&run, &check).starts_with("the store is not the one"));
    }

    /// Every path a chain writes is free, and its record's outside them, before a store opens.
    #[test]
    fn a_chain_whose_paths_are_not_free_opens_no_store() {
        let scratch = Scratch::new("run-paths");
        let run = run_of(6, 12, EDGES);
        let (dir, check) = restored_for(&run, &scratch, "run");
        let refused = |run: &Run| {
            quiesce::steps();
            let why = ran(&dir, run, &check, &Mode::Check, None).unwrap_err();
            assert!(quiesce::steps().is_empty(), "{why}");
            why.to_string()
        };
        for name in MADE_BY_STEPS {
            fs::write(dir.join(name), "").unwrap();
            assert!(refused(&run).ends_with(&format!("{name}: exists")));
            fs::remove_file(dir.join(name)).unwrap();
        }
        let place = |to: &str| record_place(&dir, Path::new(to)).map_err(|why| why.to_string());
        let under = |name: &str| format!("{}/{name}", dir.to_str().unwrap());
        for name in MADE_BY_STEPS {
            for name in [name.to_owned(), name.to_uppercase()] {
                let why = place(&under(&name)).unwrap_err();
                assert!(why.ends_with("a path the chain makes"), "{name}: {why}");
            }
        }
        assert!(place(&under("store")).is_err());
        assert!(place(&under("store/record"))
            .unwrap_err()
            .ends_with("inside the store"));
        for name in ["record/", "record/.", "..", "."] {
            assert!(place(&under(name)).is_err(), "{name}");
        }
        for name in ["", "missing/record"] {
            assert!(place(name).is_err(), "{name}");
        }
        // A sibling of the steps serves, and the look leaves nothing there.
        place(&under("record.json")).unwrap();
        assert!(!dir.join("record.json.part").exists());
        let shut = scratch.0.join("shut");
        fs::create_dir(&shut).unwrap();
        let set = |mode| fs::set_permissions(&shut, PermissionsExt::from_mode(mode)).unwrap();
        set(0o500);
        // A user that no permission stops can write there.
        if fs::write(shut.join("probe"), "").is_err() {
            assert!(place(shut.join("record").to_str().unwrap()).is_err());
        }
        set(0o700);
    }

    #[test]
    fn the_old_arm_measures_only_with_the_agreed_change_to_its_sources() {
        let [agreed, other] = ["a", "b"].map(|digit| digit.repeat(64));
        for (held, run) in [(None, None), (None, Some(&agreed)), (Some(&agreed), None)] {
            let held = held.map(String::as_str);
            assert!(agreed_change("redb", held, run.map(String::as_str)).is_err());
        }
        assert!(agreed_change("redb", Some(&agreed), Some(&other)).is_err());
        assert!(agreed_change("redb", Some("short"), Some("short")).is_err());
        agreed_change("redb", Some(&agreed), Some(&agreed)).unwrap();
        agreed_change("rocksdb", None, None).unwrap();
    }

    /// A go-ahead for `run`, and the mode it gives.
    fn measuring(run: &Run) -> Mode {
        let go_ahead = serde_json::json!({
            "scope": run.scope, "cells": [run.cell], "repetitions": 1,
            "binary_sha256": {arm::ARM: run.binary_sha256},
            "expected_minutes": 1, "disk_bytes": 1, "stop_conditions": ["a full disk"],
            "tag_patch_sha256": "e".repeat(64)
        });
        let filter = Filter {
            installed: false,
            launcher_sha256: None,
        };
        let go_ahead = go_ahead.to_string();
        let authorised = authorise(&go_ahead, run, arm::ARM, &filter, "m", None);
        Mode::Measure(authorised.unwrap())
    }

    #[cfg(not(feature = "edge-id-skip"))]
    #[test]
    fn a_build_that_cannot_make_the_control_does_not_measure() {
        let scratch = Scratch::new("run-no-control");
        let run = run_of(6, 12, EDGES);
        let (dir, check) = restored_for(&run, &scratch, "run");
        let why = ran(&dir, &run, &check, &measuring(&run), None).unwrap_err();
        assert!(why.to_string().contains("needs the control"), "{why}");
        assert!(!dir.join("base-read").exists());
    }

    #[test]
    fn a_step_whose_log_cannot_tell_what_it_wrote_is_refused() {
        if !arm::HAS_ENGINE_LOG {
            return;
        }
        let scratch = Scratch::new("run-evidence");
        let (path, taken) = one_step(&scratch);
        // No open since this listing, so the log is not that of one.
        let logs = engine_log::files(&path).unwrap();
        assert!(rewritten(&path, &logs, &taken.files, &taken.files).is_err());
        let quoted = r#"an unreadable event in the engine's log: {"file_size": 91}"#;
        let said = "an unreadable event in the engine's log";
        assert_eq!(without_detail(quoted.into()), said);
    }

    #[cfg(feature = "edge-id-skip")]
    mod of_the_control {
        use grax_core::{NodeId, PropMap, RelTypeId};

        use super::super::control::control;
        use super::*;
        use crate::paired::{prepared::CALLS, record::Commits, second::Payload};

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

        #[test]
        fn a_control_that_writes_nothing_is_refused() {
            assert_eq!(idle_run("control"), "edge 0 is missing");
        }

        /// The stub go-ahead on a tiny store: what a measured record must hold, and no figure.
        #[test]
        fn a_measured_chain_needs_every_step_and_its_evidence() {
            let scratch = Scratch::new("run-measure");
            let per_commit = PER_COMMIT as u64;
            let mut run = run_of(per_commit, per_commit, 2 * per_commit);
            run.supplied.driver_source_sha256 = Some("d".repeat(64));
            run.supplied.tag_patch_sha256 = Some("e".repeat(64));
            run.supplied.record = Some(scratch.0.join("record").to_str().unwrap().into());
            run.supplied.build_flags = Some(String::new());
            run.supplied.commits = Some(Commits {
                redb: "a".repeat(40),
                rocksdb: "a".repeat(40),
            });
            let (dir, check) = restored_for(&run, &scratch, "run");
            let commit = "a".repeat(40);
            let refused = |run: &Run, commit| {
                let why = ran(&dir, run, &check, &measuring(run), commit).unwrap_err();
                assert!(!dir.join("base-read").exists());
                why.to_string()
            };
            let unbuilt = "not a record: the program was not built from its arm's commit";
            assert_eq!(refused(&run, None), unbuilt);
            let another = "b".repeat(40);
            assert_eq!(refused(&run, Some(&another)), unbuilt);
            type Lack = fn(&mut Run);
            let lacks: [(&str, Lack); 5] = [
                ("no driver source hash", |r| {
                    r.supplied.driver_source_sha256 = None
                }),
                ("no build flags", |r| r.supplied.build_flags = None),
                ("not both commits", |r| r.supplied.commits = None),
                ("no binary hash", |r| r.binary_sha256 = "c".into()),
                ("nowhere to publish", |r| r.supplied.record = None),
            ];
            for (why, lack) in lacks {
                let mut other = run.clone();
                lack(&mut other);
                // The go-ahead is of the whole run, whose binary it lists.
                let mode = match other.binary_sha256 == run.binary_sha256 {
                    true => measuring(&other),
                    false => measuring(&run),
                };
                let found = ran(&dir, &other, &check, &mode, Some(&commit)).unwrap_err();
                assert!(found.to_string().contains(why), "{why}: {found}");
                assert!(!dir.join("base-read").exists());
            }
            // The old arm's go-ahead names the change to its sources, or no store is opened.
            if arm::ARM == "redb" {
                let Mode::Measure(mut authorised) = measuring(&run) else {
                    unreachable!("a go-ahead gives a measuring run");
                };
                authorised.tag_patch_sha256 = None;
                let mode = Mode::Measure(authorised);
                let found = ran(&dir, &run, &check, &mode, Some(&commit)).unwrap_err();
                assert!(found.to_string().contains("not the one agreed"), "{found}");
                assert!(!dir.join("base-read").exists());
            }
            fs::write(scratch.0.join("taken"), "").unwrap();
            let mut other = run.clone();
            other.supplied.record = Some(scratch.0.join("taken").to_str().unwrap().into());
            assert!(refused(&other, Some(&commit)).ends_with(": exists"));
            let small = run_of(6, 12, EDGES);
            assert_eq!(
                refused(&small, Some(&commit)),
                "a measuring chain writes 10,000 rows to a commit"
            );

            let record = ran(&dir, &run, &check, &measuring(&run), Some(&commit)).unwrap();
            assert_eq!(record.steps.len(), 4);
            record.check().unwrap();
            type Change = fn(&mut ChainRecord);
            let changes: [(&str, Change); 28] = [
                ("steps are missing", |r| drop(r.steps.pop())),
                ("another way of restoring", |r| {
                    r.restore = "hard link".into()
                }),
                ("not of this run", |r| r.base_check.write_path = None),
                ("not of this run", |r| {
                    r.base_check.write_path = Some(WritePath::Ordinary);
                }),
                ("not of this run", |r| r.scope = "other".into()),
                ("not of this run", |r| r.cell["chain"]["seed"] = 8.into()),
                ("not of this run", |r| r.base_check.loaded_with = None),
                ("not of this run", |r| {
                    r.base_check.expected_sha256 = "0".repeat(64)
                }),
                ("first fixed point", |r| {
                    r.steps[1].maintained = vec![Maintained::WorkPerformed];
                }),
                ("first fixed point", |r| {
                    let done = Maintained::AlreadyAtFixedPoint;
                    r.steps[1].maintained = vec![done, done];
                }),
                ("first fixed point", |r| {
                    let calls = &mut r.steps[1].maintained;
                    calls.splice(0..0, [Maintained::WorkPerformed; CALLS]);
                }),
                ("one store and its control", |r| {
                    r.steps[3].uuid = r.steps[0].uuid.clone();
                }),
                ("one store and its control", |r| {
                    for step in &mut r.steps[..3] {
                        step.uuid = "z".repeat(32);
                    }
                }),
                ("sizes and files", |r| r.steps[2].sizes.clear()),
                ("sizes and files", |r| {
                    r.steps[2].sizes.retain(|name, _| name == space::TOTAL);
                }),
                ("sizes and files", |r| {
                    let total = Figure::Measured { value: 1 };
                    r.steps[2].sizes.insert(space::TOTAL.into(), total);
                }),
                ("sizes and files", |r| r.steps[0].files.clear()),
                ("sizes and files", |r| {
                    let more = Figure::Measured { value: 0 };
                    r.steps[2].sizes.insert("another".into(), more);
                }),
                ("run's mode", |r| r.host = None),
                ("run's mode", |r| r.agreed = None),
                ("no agreement would cover", |r| {
                    r.agreed.as_mut().unwrap().repetitions = 0
                }),
                ("no agreement would cover", |r| {
                    r.agreed.as_mut().unwrap().expected_minutes = 0;
                }),
                ("no agreement would cover", |r| {
                    r.agreed.as_mut().unwrap().disk_bytes = 0
                }),
                ("no agreement would cover", |r| {
                    r.agreed.as_mut().unwrap().stop_conditions.clear();
                }),
                ("no agreement would cover", |r| {
                    r.agreed.as_mut().unwrap().stop_conditions = vec![" ".into()];
                }),
                ("built from its arm's commit", |r| r.build.commit = None),
                ("no build flags", |r| r.build_flags = None),
                ("not both commits", |r| r.commits = None),
            ];
            for (reason, change) in changes {
                let mut record = record.clone();
                change(&mut record);
                let refused = record.check().unwrap_err();
                assert!(refused.contains(reason), "{reason}: {refused}");
            }
            // The interval's tables, against the files of the step before it.
            if arm::HAS_ENGINE_LOG {
                let made = record.steps[1].rewritten.clone().unwrap().tables_new;
                assert!(!made.is_empty());
                let refused = |record: &ChainRecord, why: &str| {
                    let found = record.check().unwrap_err();
                    assert!(found.contains(why), "{why}: {found}");
                };
                let zeroed = |record: &mut ChainRecord| {
                    let told = record.steps[1].rewritten.as_mut().unwrap();
                    told.flushed_bytes = 0;
                    told.recovered_bytes = 0;
                    told.compacted_bytes = 0;
                };
                let mut unwritten = record.clone();
                zeroed(&mut unwritten);
                refused(&unwritten, "not all written");
                // One byte short of the new tables' own sizes.
                let new: u64 = record.steps[1]
                    .files
                    .iter()
                    .filter(|file| made.contains(&file.name))
                    .map(|file| file.bytes)
                    .sum();
                let mut short = record.clone();
                zeroed(&mut short);
                short.steps[1].rewritten.as_mut().unwrap().flushed_bytes = new - 1;
                refused(&short, "not all written");
                // Said to have been there, with nothing written.
                let told = unwritten.steps[1].rewritten.as_mut().unwrap();
                told.tables_kept.append(&mut told.tables_new);
                refused(&unwritten, "kept and new tables");
                // Said to be new, and the step before had it.
                let mut held = record.clone();
                let first = &mut held.steps[0];
                let now = record.steps[1].files.iter();
                let now = { now }.find(|file| file.name == made[0]).unwrap();
                first.files.push(now.clone());
                first.files.sort();
                let told = first.rewritten.as_mut().unwrap();
                told.tables_new.push(made[0].clone());
                told.flushed_bytes += now.bytes;
                refused(&held, "kept and new tables");
                // Kept, at another size than the step before listed.
                let mut grown = record.clone();
                let kept = grown.steps[1].rewritten.clone().unwrap().tables_kept;
                if let Some(name) = kept.first() {
                    let first = &mut grown.steps[0].files;
                    let was = first.iter_mut().find(|file| file.name == *name).unwrap();
                    was.bytes += 1;
                    // So that the step before stays as it was in every other way.
                    grown.steps[0].rewritten.as_mut().unwrap().flushed_bytes += 1;
                    refused(&grown, "kept and new tables");
                }
                // A step said to have left the store as the step before listed it.
                for at in [1, 2] {
                    let mut unchanged = record.clone();
                    let before = unchanged.steps[at - 1].clone();
                    let step = &mut unchanged.steps[at];
                    step.files = before.files;
                    step.sizes = before.sizes;
                    let told = step.rewritten.as_mut().unwrap();
                    told.tables_kept = step
                        .files
                        .iter()
                        .map(|file| file.name.clone())
                        .filter(|name| space::is_table(name))
                        .collect();
                    told.tables_new.clear();
                    told.flushed_bytes = 0;
                    told.recovered_bytes = 0;
                    told.compacted_bytes = 0;
                    refused(&unchanged, "no new table");
                }
            }
            // What only one engine gives.
            let engines: &[(&str, Change)] = match arm::HAS_ENGINE_LOG {
                true => &[
                    ("wait is not", |r| r.steps[0].quiescence = None),
                    ("wait is not", |r| {
                        r.steps[0].quiescence.as_mut().unwrap().window = Duration::ZERO;
                    }),
                    ("kept and new tables", |r| {
                        let told = r.steps[1].rewritten.as_mut().unwrap();
                        told.tables_kept.clear();
                        told.tables_new.clear();
                    }),
                    ("evidence of what was rewritten", |r| {
                        r.steps[0].rewritten = None
                    }),
                    ("sizes and files", |r| {
                        let files = &mut r.steps[0].files;
                        files.retain(|file| !file.name.starts_with("/MANIFEST-"));
                    }),
                ],
                false => &[
                    ("tag's sources", |r| r.tag_patch_sha256 = None),
                    ("tag's sources", |r| r.tag_patch_sha256 = Some("e".into())),
                    ("sizes and files", |r| {
                        r.steps[0].files[0].name = "/LOG".into()
                    }),
                    ("wait is not", |r| {
                        r.steps[0].quiescence = Some(Waited {
                            samples: RULE.samples(),
                            window: RULE.window,
                            last: Some(quiesce::EngineWork::default()),
                        });
                    }),
                ],
            };
            for &(reason, change) in engines {
                let mut record = record.clone();
                change(&mut record);
                let refused = record.check().unwrap_err();
                assert!(refused.contains(reason), "{reason}: {refused}");
            }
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
