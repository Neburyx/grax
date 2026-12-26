//! The driver core: a base store made from the generated stream, the phases that write more of it
//! through either write path, and what the store must hold after each, computed from the input
//! alone by a process that opens no store.

use std::{
    collections::BTreeSet,
    fs,
    io::{self, BufRead, Write},
    ops::Range,
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
    sync::Arc,
    thread,
    time::Duration,
    time::UNIX_EPOCH,
};

use grax_core::{EdgeId, NodeId, PropKeyId, PropMap, RelTypeId, Value};
use grax_storage::Database;
use serde::{Deserialize, Serialize};

use super::{
    compaction, disk, engine_log, engine_records,
    fixture::Order,
    fixture_run::{self, Admitted, FixtureInput},
    fixture_store,
    gate::{Mode, Run},
    identity::{sha256_hex, Host},
    latency::{self, Histogram},
    lookup::{check_sample, expected_answers, read_sample, Answers, Observation, Since},
    mapping, memory,
    memory_series::{Beside, Series},
    observe::{open_observed, Sources},
    prefix,
    prepared::{Listed, Proof},
    quiesce::{self, RULE},
    read_phase::{self, Planned},
    record,
    record::publishable,
    record::CLOCK_FIGURES,
    record::{
        measured_identity, require_figures, ApplyDetails, BaseCheck, Build, CheckedCopy,
        Environment, Figure, Figures, Filter, MaintainDetails, PhaseRecord, QuiesceDetails, Record,
        RunMode, SkippedLookup, StoreSeen, TakenLookup, BASE_CHECKED, GAP_FIGURE, LOOKUP_FIGURE,
        RUN_FIGURES,
    },
    scenario::{self, Scenario, Witness},
    second::{
        Base, Edge, Grouping, Interval, Loaded, Payload, Property, State, StateBuilder, Stream,
        HOLDOUT, RELATION_TYPES, TUNING,
    },
    settings::Requested,
    Outcome,
};
use crate::arm;

/// The commits a generated stream's store holds beyond the stream's own: the one that interns the
/// names.
pub(super) const DRIVER_COMMITS: u64 = 1;
/// Interned in this order, so that a key's id is its place here.
pub(super) const PROPERTY_KEYS: [&str; 4] = ["weight", "category", "ordering", "characters"];

/// What a run's store holds: the generated stream, or the fixture.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum Source {
    Stream(Input),
    Fixture(FixtureInput),
}

impl Source {
    /// The commits a store of this input holds that a run does not count: a fixture's commits are
    /// the store's own sequence, from its proof on.
    pub(super) fn own_commits(&self) -> u64 {
        match self {
            Source::Stream(input) => input.own_commits(),
            Source::Fixture(_) => 0,
        }
    }

    pub(super) fn of_stream(&self) -> Outcome<&Input> {
        match self {
            Source::Stream(input) => Ok(input),
            Source::Fixture(_) => Err("a fixture's store is prepared, not loaded".into()),
        }
    }

    #[cfg(test)]
    pub(super) fn stream_mut(&mut self) -> &mut Input {
        match self {
            Source::Stream(input) => input,
            Source::Fixture(_) => panic!("not a stream"),
        }
    }
}

#[cfg(test)]
impl From<Input> for Source {
    fn from(input: Input) -> Self {
        Source::Stream(input)
    }
}

/// The stream a run uses and how its base store holds it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Input {
    /// `tuning`, `holdout` or `remapped-prefix-300`.
    pub profile: String,
    pub payload: Payload,
    /// The length of the stream.
    pub edges: u64,
    pub nodes_per_commit: u64,
    pub edges_per_commit: u64,
    /// How many of the edges the base holds.
    pub loaded: u64,
}

impl Input {
    fn is_prefix(&self) -> bool {
        self.profile == prefix::PROFILE
    }

    /// The commits of the store that are not the stream's. The prefix's store interns no name, as
    /// its replay expects the dictionaries empty.
    pub(super) fn own_commits(&self) -> u64 {
        if self.is_prefix() {
            0
        } else {
            DRIVER_COMMITS
        }
    }

    pub(super) fn stream(&self) -> Outcome<Stream> {
        if self.is_prefix() {
            return prefix::stream(self);
        }
        let profile = [TUNING, HOLDOUT]
            .into_iter()
            .find(|profile| profile.name == self.profile)
            .ok_or("an unknown profile")?;
        Ok(Stream::new(profile, self.edges, self.payload)?)
    }

    fn loaded(&self, stream: &Stream) -> Outcome<Loaded> {
        let grouping = Grouping {
            nodes_per_commit: self.nodes_per_commit,
            edges_per_commit: self.edges_per_commit,
        };
        Ok(Loaded::new(stream, grouping, self.loaded)?)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WritePath {
    /// `begin_write`, `create_edge`, commit.
    Ordinary,
    /// `WriteTxn::ingest`.
    Ingest,
}

/// One step of a run. A run does its phases in the order listed.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Phase {
    /// The edges from where the store stops up to `end`.
    Apply {
        write_path: WritePath,
        edges_per_commit: u64,
        end: u64,
    },
    /// The engine's full `maintain`.
    Maintain {},
    /// A wait until the engine's background work has ended.
    Quiesce {},
    /// A fixed sample of one-hop adjacency lookups, which changes nothing.
    Lookup {
        observation: Observation,
        seed: u64,
        count: u64,
    },
    /// The reads of one cell of the fixture, which change nothing.
    Read {
        cell: String,
        observation: read_phase::Observation,
        seed: u64,
        count: u64,
    },
    /// One memory scenario of the fixture, its samples written to the side file.
    Memory(Scenario),
}

/// What the store must hold at one point, and the grouping of the commits that led there from the
/// point before.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Point {
    pub at: Base,
    pub grouping: u64,
}

/// The expectations of one input and phase list.
#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Expected {
    input: Source,
    phases: Vec<Phase>,
    /// The stream's base, which a fixture has none of.
    base: Option<Base>,
    /// One per `apply` phase.
    pub(super) after: Vec<Point>,
    /// One per lookup phase.
    answers: Vec<Answers>,
    /// One per read phase.
    reads: Vec<Planned>,
    /// The grouping of each burst of a fixture run.
    #[serde(default)]
    bursts: Vec<u64>,
    /// What the replay of the remapped prefix expects, when that is the input.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    prefix: Option<prefix::Replayed>,
}

impl Expected {
    pub(super) fn base(&self) -> Outcome<Base> {
        Ok(self.base.ok_or("no stream's base is expected")?)
    }
}

/// Adds one commit to a grouping digest: its number, the first edge it created and how many.
pub(super) fn grouped(digest: u64, commit: u64, first: u64, count: u64) -> u64 {
    [commit, first, count]
        .into_iter()
        .fold(digest, |digest, word| {
            super::second::mix::mix(digest ^ word)
        })
}

/// Where each phase that writes stops.
fn applied(phases: &[Phase]) -> impl Iterator<Item = u64> + '_ {
    phases.iter().filter_map(|phase| match *phase {
        Phase::Apply { end, .. } => Some(end),
        _ => None,
    })
}

/// Opens no store.
pub fn expect(source: &Source, phases: &[Phase]) -> Outcome<Expected> {
    expect_from(source, phases, None)
}

/// With the commit number of a fixture's base, which a burst's commits are counted from.
pub(super) fn expect_from(
    source: &Source,
    phases: &[Phase],
    base_commits: Option<u64>,
) -> Outcome<Expected> {
    let input = match source {
        Source::Stream(input) => input,
        Source::Fixture(input) => {
            let (reads, bursts) = fixture_run::plan(input, phases, base_commits)?;
            return Ok(Expected {
                input: source.clone(),
                phases: phases.to_vec(),
                base: None,
                after: Vec::new(),
                answers: Vec::new(),
                reads,
                bursts,
                prefix: None,
            });
        }
    };
    let stream = input.stream()?;
    let mut loaded = input.loaded(&stream)?;
    let base = Interval::new(&stream, loaded, 1, input.loaded)?.base;
    let mut after = Vec::new();
    let mut answers = Vec::new();
    let mut since = Since::default();
    let mut seeds = BTreeSet::new();
    let mut held = input.loaded;
    for phase in phases {
        match phase.clone() {
            Phase::Apply {
                edges_per_commit,
                end,
                ..
            } => {
                let interval = Interval::new(&stream, loaded, edges_per_commit, end)?;
                let grouping = interval.commits().fold(0, |digest, (commit, edges)| {
                    grouped(digest, commit, edges.start, edges.end - edges.start)
                });
                after.push(Point {
                    at: interval.end,
                    grouping,
                });
                loaded = interval.after();
                // A phase that writes nothing is no burst.
                since.apply(end > held);
                held = end;
            }
            Phase::Maintain {} => since.maintain(),
            Phase::Quiesce {} => since.quiesce(),
            Phase::Lookup {
                observation,
                seed,
                count,
            } => {
                if !since.lookup(observation) {
                    return Err("a lookup names an observation the phases do not make".into());
                }
                check_sample(seed, count)?;
                if !seeds.insert(seed) {
                    return Err("two lookup phases use one seed".into());
                }
                answers.push(expected_answers(&stream, held, seed, count));
            }
            Phase::Read { .. } => return Err("a read is of a fixture".into()),
            Phase::Memory(_) => return Err("a memory scenario is of a fixture".into()),
        }
    }
    let prefix = match input.is_prefix() {
        true => Some(prefix::expect(input, phases)?),
        false => None,
    };
    if let Some(replayed) = &prefix {
        // The replay and the driver count the same commits.
        let points = std::iter::once((input.loaded, base.commits)).chain(
            after
                .iter()
                .zip(applied(phases))
                .map(|(point, end)| (end, point.at.commits)),
        );
        for (edges, commits) in points.filter(|(edges, _)| *edges > 0) {
            replayed.agree(edges, commits)?;
        }
    }
    Ok(Expected {
        input: source.clone(),
        prefix,
        phases: phases.to_vec(),
        base: Some(base),
        after,
        answers,
        reads: Vec::new(),
        bursts: Vec::new(),
    })
}

/// Interns every name the stream uses and checks that the ids are the ones this driver assumes.
fn intern_names(database: &Database) -> Outcome<()> {
    let write = database.begin_write()?;
    for relation in 0..RELATION_TYPES {
        let id = write.intern_reltype(&format!("relation-{relation}"))?;
        if id != RelTypeId(relation.try_into()?) {
            return Err("a new store gave a relationship type another id".into());
        }
    }
    for (place, key) in PROPERTY_KEYS.iter().enumerate() {
        if write.intern_propkey(key)? != PropKeyId(place.try_into()?) {
            return Err("a new store gave a property key another id".into());
        }
    }
    write.commit()?;
    Ok(())
}

fn properties(edge: &Edge) -> Outcome<PropMap> {
    edge.properties
        .iter()
        .map(|(key, value)| {
            let place = PROPERTY_KEYS
                .iter()
                .position(|known| known == key)
                .ok_or("a property the driver does not know")?;
            let value = match value {
                Property::Int(value) => Value::Int(*value),
                Property::Text(value) => Value::Str(value.clone()),
            };
            Ok((PropKeyId(place.try_into()?), value))
        })
        .collect()
}

/// The edges of `ids` of the stream, as they are handed to the store.
fn rows(stream: &Stream, ids: Range<u64>) -> Outcome<Vec<(NodeId, NodeId, RelTypeId, PropMap)>> {
    ids.filter_map(|id| stream.edge(id))
        .map(|edge| {
            Ok((
                NodeId(edge.src),
                NodeId(edge.dst),
                RelTypeId(edge.relation.try_into()?),
                properties(&edge)?,
            ))
        })
        .collect()
}

/// Creates the edges of `ids` in one commit and returns its sequence number, the id of the first
/// edge the store created and how many it created. With a clock, the commit's time goes into the
/// histogram: from before the write transaction begins to the return of its commit, the edges
/// prepared before it. The engines do their work at different points within that.
fn commit(
    database: &Database,
    edges: Vec<(NodeId, NodeId, RelTypeId, PropMap)>,
    write_path: WritePath,
    timed: Option<(&mut dyn FnMut() -> Duration, &mut Histogram)>,
) -> Outcome<Committed> {
    #[cfg(test)]
    let _held = tests::squeeze(database)?;
    let count = edges.len() as u64;
    let (clock, histogram) = match timed {
        Some((clock, histogram)) => (Some(clock), Some(histogram)),
        None => (None, None),
    };
    let ((first, sequence), span) = latency::timed(clock, || -> Outcome<_> {
        let write = database.begin_write()?;
        let mut first = None;
        match write_path {
            WritePath::Ordinary => {
                for (src, dst, relation, props) in edges {
                    let id = write.create_edge(src, dst, relation, props)?;
                    first.get_or_insert(id.0);
                }
            }
            WritePath::Ingest => write.ingest(|batch| {
                for (src, dst, relation, props) in edges {
                    let id = batch.create_edge(src, dst, relation, props)?;
                    first.get_or_insert(id.0);
                }
                Ok(())
            })?,
        }
        let first = first.ok_or("a commit with no edge")?;
        let sequence = write.commit()?;
        latency::note("committed");
        Ok((first, sequence))
    })?;
    if let (Some(histogram), Some((start, end))) = (histogram, span) {
        histogram.record(since(start, end)?)?;
    }
    Ok(Committed {
        sequence,
        first,
        count,
        span,
    })
}

struct Committed {
    sequence: u64,
    /// The first edge it created, and how many.
    first: u64,
    count: u64,
    /// The clock before it began and after it returned, when timed.
    span: Option<(Duration, Duration)>,
}

fn since(start: Duration, end: Duration) -> Outcome<Duration> {
    Ok(end.checked_sub(start).ok_or("the clock went backwards")?)
}

/// Tells the runner that the run has ended and waits for it to say to go on. Nothing has been
/// reopened by then.
pub fn exchange(out: &mut dyn Write, input: &mut dyn BufRead) -> Outcome<()> {
    writeln!(out, "{ENDED}")?;
    out.flush()?;
    let mut answer = String::new();
    input.read_line(&mut answer)?;
    if answer != format!("{CONTINUE}\n") {
        return Err("the runner did not say to go on".into());
    }
    Ok(())
}

/// A table is told to be the close's by the engine's wall-clock time of it. Where the wall clock's
/// span of the close is not the monotonic one, that telling is marked as not to be had.
fn judge_wall(figures: &mut Figures, wall: Option<Duration>, monotonic: Duration) {
    if wall.is_some_and(|wall| wall.abs_diff(monotonic) <= WALL_TOLERANCE) {
        return;
    }
    for name in ["close_engine_flushed_bytes", "close_engine_compacted_bytes"] {
        if let Some(figure @ Figure::Measured { .. }) = figures.get_mut(name) {
            let reason = "the wall clock was set during the close".into();
            *figure = Figure::Inapplicable { reason };
        }
    }
}

/// The run's clocks. `stopped` is read after the last phase, `closing` just before the close and
/// `closed` just after it. The end-to-end span runs unbroken from the first commit to `closed`, so
/// it holds what lies between `stopped` and `closing`: the samples, whose time is a figure of its
/// own, and the wait for a quiet engine, which `waited` takes out of that figure.
fn clocks(
    commits: Option<(Duration, Duration)>,
    [stopped, closing, closed]: [Duration; 3],
    waited: Duration,
) -> Outcome<Figures> {
    let close = since(closing, closed)?;
    let sampling = since(waited, since(stopped, closing)?)?;
    let spans = match commits {
        Some((first, last)) => [Some(since(first, last)?), Some(since(first, closed)?)],
        None => [None, None],
    };
    let [foreground, whole] = spans;
    Ok(CLOCK_FIGURES
        .into_iter()
        .zip([foreground, whole, Some(close), Some(sampling)])
        .map(|(name, span)| {
            let figure = match span {
                Some(span) => Figure::from(
                    u64::try_from(span.as_nanos())
                        .map_err(|_| "longer than 64 bits of nanoseconds".to_owned()),
                ),
                None => Figure::Inapplicable {
                    reason: "the run made no commit".into(),
                },
            };
            (name.to_owned(), figure)
        })
        .collect())
}

/// The edges and the time of each tenth of an `apply` phase's commits. `returns` holds each
/// commit's edges and the clock at its return, `began` the clock before the first. Tenth k ends with
/// commit floor(k n / 10) and its time starts where the one before ends, so that the ten add up to
/// the phase's span, what lies between commits included.
fn tenths(began: Option<Duration>, returns: &[(u64, Duration)]) -> Outcome<Figures> {
    let parts = record::TENTHS.len() / 2;
    let mut figures = Figures::new();
    let (mut at, mut from) = (0, began.unwrap_or_default());
    for (part, names) in record::TENTHS.chunks(2).enumerate() {
        let values = if returns.len() < parts {
            [(); 2].map(|()| Figure::Inapplicable {
                reason: "fewer than ten commits".into(),
            })
        } else {
            let to = returns.len() * (part + 1) / parts;
            let commits = &returns[at..to];
            let edges = commits.iter().map(|(edges, _)| edges).sum();
            let end = commits.last().ok_or("a tenth with no commit")?.1;
            let nanos = u64::try_from(since(from, end)?.as_nanos())?;
            (at, from) = (to, end);
            [edges, nanos].map(|value| Figure::Measured { value })
        };
        let names = names.iter().map(|&name| name.to_owned());
        figures.extend(names.zip(values));
    }
    Ok(figures)
}

/// The parts of `range` in runs of `size`.
pub(super) fn runs(range: Range<u64>, size: u64) -> impl Iterator<Item = Range<u64>> {
    let end = range.end;
    std::iter::successors(Some(range.start), move |from| from.checked_add(size))
        .take_while(move |from| *from < end)
        .map(move |from| from..end.min(from.saturating_add(size)))
}

/// The file beside a store that says what `load` built it with. It is outside the store, so that no
/// run changes it or counts it; a copy of the store that is to be verified takes it along.
pub(super) fn loaded_with_beside(store: &Path) -> Outcome<PathBuf> {
    let mut name = store.file_name().ok_or("a store with no name")?.to_owned();
    name.push(".loaded");
    Ok(store.with_file_name(name))
}

/// Makes the base store at `path`, which must not exist, closed with nothing left unflushed, and
/// beside it the record of what it was built with.
pub fn load(path: &Path, settings: &Requested, input: &Source) -> Outcome<()> {
    let input = input.of_stream()?;
    let beside = loaded_with_beside(path)?;
    match beside.symlink_metadata() {
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
        Ok(_) => return Err(format!("{}: exists", beside.display()).into()),
    }
    let database = fill(path, settings, input)?;
    arm::close(database, arm::CLOSE_LIMIT)?;
    keep_loaded_with(path, settings, input)
}

fn keep_loaded_with(path: &Path, settings: &Requested, input: &Input) -> Outcome<()> {
    let kept = record::LoadedWith {
        settings: *settings,
        input: input.clone(),
    };
    let mut file = fs::File::create_new(loaded_with_beside(path)?)?;
    file.write_all(serde_json::to_string(&kept)?.as_bytes())?;
    Ok(file.sync_all()?)
}

/// Refuses a store whose record of what it was built with is missing, cannot be read, or says
/// something else than the run asks for.
fn hold_loaded_with(path: &Path, run: &Run) -> Outcome<()> {
    let beside = loaded_with_beside(path)?;
    let kept: record::LoadedWith = fs::read_to_string(&beside)
        .map_err(|error| error.to_string())
        .and_then(|text| serde_json::from_str(&text).map_err(|error| error.to_string()))
        .map_err(|why| {
            format!(
                "no record of what the base was loaded with, {}: {why}",
                beside.display()
            )
        })?;
    let cell = &run.cell;
    if kept.settings != cell.settings {
        return Err(format!(
            "the base was loaded with other settings than the run's: {:?}, not {:?}",
            kept.settings, cell.settings
        )
        .into());
    }
    if kept.input != *cell.input.of_stream()? {
        return Err(format!(
            "the base was loaded from another input than the run's: {:?}, not {:?}",
            kept.input, cell.input
        )
        .into());
    }
    Ok(())
}

/// The base store, still open.
fn fill(path: &Path, settings: &Requested, input: &Input) -> Outcome<Database> {
    let stream = input.stream()?;
    // Refuses a grouping of nothing and a base longer than the stream before a store is made.
    input.loaded(&stream)?;
    if input.is_prefix() {
        return fill_prefix(path, settings, input);
    }
    let database = arm::create(path, settings)?;
    intern_names(&database)?;
    for ids in runs(0..stream.nodes(), input.nodes_per_commit) {
        let write = database.begin_write()?;
        for id in ids {
            if write.create_node(Vec::new(), PropMap::new())? != NodeId(id) {
                return Err("a new store gave a node another id".into());
            }
        }
        write.commit()?;
    }
    for ids in runs(0..input.loaded, input.edges_per_commit) {
        commit(&database, rows(&stream, ids)?, WritePath::Ordinary, None)?;
    }
    Ok(database)
}

/// The base store of the remapped prefix, written by the shared replay's own writes.
fn fill_prefix(path: &Path, settings: &Requested, input: &Input) -> Outcome<Database> {
    // Refuses a grouping the replay does not approve before a store is made.
    let base = prefix::transactions(0..input.loaded, WritePath::Ordinary, input.edges_per_commit)?;
    let payload = prefix::kind(input.payload);
    let database = arm::create(path, settings)?;
    let fault = |fault| format!("the replay's writes: {fault:?}");
    mapping::bootstrap_nodes(&database, input.stream()?.nodes()).map_err(fault)?;
    mapping::write_transactions(&database, &base, payload).map_err(fault)?;
    Ok(database)
}

/// What the store holds, read back row by row. A node with a label or a property is refused.
fn observe_state(database: &Database, nodes: u64) -> Outcome<State> {
    if database.node_count()? != nodes {
        return Err("the store does not hold the stream's nodes".into());
    }
    let mut state = StateBuilder::new(nodes);
    let edges = database.edge_count()?;
    for id in 0..edges {
        let edge = database
            .edge(EdgeId(id))?
            .ok_or_else(|| format!("edge {id} is missing"))?;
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

fn observed(database: &Database, nodes: u64, own_commits: u64) -> Outcome<Base> {
    Ok(Base {
        state: observe_state(database, nodes)?,
        commits: stream_commits(database.commit_seq()?, own_commits)?,
    })
}

/// The commits of the stream, from a store's sequence number.
fn stream_commits(sequence: u64, own_commits: u64) -> Outcome<u64> {
    Ok(sequence
        .checked_sub(own_commits)
        .ok_or("the store was not loaded by this driver")?)
}

impl BaseCheck {
    /// What a check of `arm`'s base against `expected`, made for `run`, states. Only [`verify`]
    /// makes it of a store.
    pub(super) fn of(run: &Run, expected: &Expected, arm: &str) -> Outcome<Self> {
        let base = Some(expected.base()?);
        BaseCheck::made(run, expected, arm, base, None)
    }

    /// And of a copy of the store `proof` is of, where the check left `files`.
    pub(super) fn of_fixture(
        run: &Run,
        expected: &Expected,
        arm: &str,
        proof: &Proof,
        files: Vec<Listed>,
    ) -> Outcome<Self> {
        let copy = Some(CheckedCopy::of(proof, files)?);
        BaseCheck::made(run, expected, arm, None, copy)
    }

    fn made(
        run: &Run,
        expected: &Expected,
        arm: &str,
        base: Option<Base>,
        fixture: Option<CheckedCopy>,
    ) -> Outcome<Self> {
        // A stream's base says what it was loaded with; a fixture's is told by its proof.
        let loaded_with = match fixture {
            Some(_) => None,
            None => Some(record::LoadedWith {
                settings: run.cell.settings,
                input: run.cell.input.of_stream()?.clone(),
            }),
        };
        Ok(BaseCheck {
            arm: arm.into(),
            session: run.session.clone(),
            repetition: run.repetition,
            expected_sha256: sha256_hex(serde_json::to_string(expected)?.as_bytes()),
            base,
            loaded_with,
            fixture,
            store: None,
            when: BASE_CHECKED.into(),
        })
    }
}

const NOT_THE_STORE: &str = "the store is not the one the base check was made of: another store, \
                             or a copy made after the check";
const STORE_USED: &str = "the store was used or changed since its base check";

impl StoreSeen {
    /// Of a closed store. Nothing is opened.
    pub(super) fn of(store: &Path) -> io::Result<Self> {
        Ok(StoreSeen {
            root: fs::symlink_metadata(store)?.ino(),
            mark: compaction::store_mark(store)?,
        })
    }

    /// Refuses a store that is not the one seen, as it was seen.
    fn holds(&self, store: &Path) -> Outcome<()> {
        let now = StoreSeen::of(store)?;
        if now.root != self.root {
            return Err(NOT_THE_STORE.into());
        }
        if now.mark != self.mark {
            return Err(STORE_USED.into());
        }
        Ok(())
    }
}

/// Checks a base store against the input. It reads the whole store, so it belongs before the
/// caches are dropped and before the process that is measured, which is given what it returns.
pub fn verify(path: &Path, run: &Run, expected: &Expected) -> Outcome<BaseCheck> {
    // The check states a hash of the expectations: they must be what this run's base is held to.
    if expected.input != run.cell.input || expected.phases != run.cell.phases {
        return Err(OTHER_EXPECTED.into());
    }
    let input = match &expected.input {
        Source::Fixture(_) => return fixture_run::verify(path, run, expected),
        Source::Stream(input) => input,
    };
    // Before the store is opened, which changes its files.
    hold_loaded_with(path, run)?;
    // Refuses a link before the whole store is read.
    StoreSeen::of(path)?;
    let nodes = input.stream()?.nodes();
    let database = arm::open(path, &run.cell.settings)?;
    let own = input.own_commits();
    expected.base()?.check(observed(&database, nodes, own)?)?;
    // The store is closed, or the check has failed, before the check is handed out.
    arm::close(database, arm::CLOSE_LIMIT)?;
    let mut check = BaseCheck::of(run, expected, arm::ARM)?;
    // After the check's own open has closed the store.
    check.store = Some(StoreSeen::of(path)?);
    Ok(check)
}

/// What the process that runs knows of itself, beside its run file.
#[derive(Debug, Default)]
pub struct Context<'a> {
    /// The commit the program was built from.
    pub commit: Option<&'a str>,
    pub host: Option<Host>,
    pub filter: Option<Filter>,
    /// What `verify` returned of the base store.
    pub base_check: Option<BaseCheck>,
}

pub(super) const OTHER_EXPECTED: &str =
    "the expectations were made for another input or phase list";

pub(super) const OTHER_CHECK: &str =
    "the base check is of another arm, input, session or repetition";

/// What one commit's time spans. An earlier comparison of these engines timed `commit` alone.
const COMMIT_INTERVAL: &str =
    "from before begin_write to the return of commit, the edges prepared \
     before it; not comparable with an earlier figure that timed commit() alone. \
     commit_total_nanos is the sum of those times. foreground_nanos runs from before the first \
     commit to the return of the last and also holds what lies between commits: the making of each \
     one's input, and the readings and the other phases between apply phases";
const END_MEMORY_AT: &str = "after the last phase, before the close; peak_resident_bytes, \
     cgroup_peak_bytes and the cgroup_events figures after the close, so that they are the whole \
     run's";
/// The line a run writes when it has ended, and the one that lets it go on to its checks.
const ENDED: &str = "ended";
/// How far the wall clock's span of a close may lie from the monotonic one before it is taken to
/// have been set in between.
const WALL_TOLERANCE: Duration = Duration::from_secs(1);
const CONTINUE: &str = "continue";
const BYTE_WINDOW: &str = "from before the store is opened to after it is closed, before the \
     reopen; writeback is not waited for, so the device's counters can lack the run's last writes";
const BYTE_NOTES: &str = "process_wchar_bytes is what the process passed to write calls: two runs \
     are compared on it, and log and everything else is it less the three table figures, by \
     subtraction. process_written_bytes counts pages dirtied, depends on whether writes wait for \
     the drive, and is for write amplification only. Between the two samples the process writes \
     the store's own files and nothing else. A figure named close_ is the close's share of the one \
     without that prefix: the close is in every other figure but the commit latencies, \
     foreground_nanos, end_sampling_nanos, quiescence_wait_nanos and quiescence_window_nanos. A \
     wait for a quiet engine holds the engine's own work and then the window of readings that \
     showed it quiet, at least ten seconds on an engine with background work. To compare the \
     engines' own time only those windows may be taken out, and the rest of each wait stays: from \
     end_to_end_nanos the window at the run's end and that of every quiesce phase after the first \
     commit, and from foreground_nanos that of every quiesce phase between the first commit and \
     the last. A figure less its close_ figure is not the run \
     without the close in two cases. A table the close finished may have been partly written \
     before it, which splits that table wrongly. Grown and shrunk are each no less than nothing \
     over their own span, so take shrunk from grown in both spans before subtracting. The sample \
     just before the close is of an open store: its allocated size is approximate while a \
     compaction runs, and so is the close's growth. A post-burst lookup's gap_nanos holds the \
     readings of the engine's backlog and memory, and RocksDB's background work goes on during \
     them";
/// Added to the notes of a run that wrote a side file.
const SERIES_NOTE: &str = ". This run wrote memory samples to a side file, so its write bytes \
     hold that file's too";

const SAMPLED: &str = "the store is still being sampled";

/// Said of a warmed lookup of a store seen quiet without `maintain`.
const WARMED_BEFORE_QUIESCENCE: &str =
    "writes and background work can rewrite files after the warm-up, so warmed and unwarmed may \
     differ little";
/// Said of a warmed lookup after `maintain`.
const WARMED_AFTER_COMPACTION: &str =
    "maintenance rewrites files after the warm-up, so warmed and unwarmed may differ little";

/// What the run's input gives it to work from.
enum Held {
    Stream(Stream),
    Fixture(Box<Admitted>),
}

impl Held {
    /// How many edges the order that is written to has.
    fn edges(&self) -> u64 {
        match self {
            Held::Stream(stream) => stream.edges(),
            Held::Fixture(admitted) => admitted.fixture.edges(admitted.input.base),
        }
    }

    fn rows(&self, ids: Range<u64>) -> Outcome<Vec<(NodeId, NodeId, RelTypeId, PropMap)>> {
        match self {
            Held::Stream(stream) => rows(stream, ids),
            Held::Fixture(admitted) => {
                fixture_store::rows(&admitted.fixture, admitted.input.base, ids)
            }
        }
    }
}

/// The time since the last commit returned, for a read right after a write. No commit is timed
/// when checking, so there is none to take.
fn gap_since(
    written: Option<(Duration, Duration)>,
    after_write: bool,
    clock: &mut dyn FnMut() -> Duration,
) -> Outcome<Option<Duration>> {
    match written {
        Some((_, last)) if after_write => Ok(Some(since(last, clock())?)),
        _ => Ok(None),
    }
}

fn nanos(span: Duration) -> Figure {
    let read = u64::try_from(span.as_nanos());
    Figure::from(read.map_err(|_| "longer than 64 bits of nanoseconds".to_owned()))
}

/// Runs the run's phases on a freshly opened base store, checks what a reopen then finds and
/// returns the record, which is refused when a required part of it is missing.
pub fn drive(
    path: &Path,
    run: &Run,
    expected: &Expected,
    mode: &Mode,
    context: Context<'_>,
    sources: Sources<'_>,
    ended: &mut dyn FnMut() -> Outcome<()>,
) -> Outcome<Record> {
    // The scope holds a sampler thread, where a run has one.
    thread::scope(|scope| driven(scope, path, run, expected, mode, context, sources, ended))
}

#[expect(clippy::too_many_arguments, reason = "`drive`'s own and the scope")]
fn driven<'scope, 'a: 'scope>(
    scope: &'scope thread::Scope<'scope, '_>,
    path: &Path,
    run: &Run,
    expected: &Expected,
    mode: &Mode,
    context: Context<'_>,
    sources: Sources<'a>,
    ended: &mut dyn FnMut() -> Outcome<()>,
) -> Outcome<Record> {
    let cell = &run.cell;
    if expected.input != cell.input || expected.phases != cell.phases {
        return Err(OTHER_EXPECTED.into());
    }
    if run.runs == 0 {
        return Err("no run stands behind the result".into());
    }
    let base_check = context.base_check.clone();
    let base_check = base_check.ok_or("no base check: a base is verified before a run")?;
    // A fixture's is held to its proof, once that is read, and to the store's files.
    if let Source::Stream(_) = &cell.input {
        // The store's own mark is held to it below, before it is opened.
        let wanted = BaseCheck {
            store: base_check.store.clone(),
            ..BaseCheck::of(run, expected, arm::ARM)?
        };
        if base_check != wanted {
            return Err(OTHER_CHECK.into());
        }
    }
    let build = Build {
        engine: arm::ARM.into(),
        commit: context.commit.map(str::to_owned),
        debug: cfg!(debug_assertions),
    };
    // Before the store is opened: a run that lacks one of these can make no record.
    let (run_mode, kernel, at_start, started) = match mode {
        Mode::Check => (RunMode::Check, None, Figures::new(), None),
        Mode::Measure(_) => {
            measured_identity(
                &build,
                &run.binary_sha256,
                run.supplied.driver_source_sha256.as_deref(),
                run.supplied.build_flags.as_deref(),
                run.supplied.commits.as_ref(),
            )?;
            let kernel = (sources.read)("/proc/sys/kernel/osrelease").ok();
            let kernel = kernel.map(|text| text.trim().to_owned());
            let kernel = kernel.filter(|text| !text.is_empty());
            let kernel = kernel.ok_or("no kernel release")?;
            if arm::HAS_ENGINE_LOG {
                let to = run.supplied.engine_log.as_deref();
                to.ok_or("nowhere to keep the engine's log")?;
            }
            let record = run.supplied.record.as_deref();
            record.ok_or("nowhere to publish the record")?;
            // What the host is asked for at the end is tried now.
            let at_start = memory::start(sources.read)?;
            let started = disk::sample(path, sources.read)?;
            (RunMode::Measure, Some(kernel), at_start, Some(started))
        }
    };
    let held = match &cell.input {
        Source::Stream(_) if run.supplied.cap_lifted => {
            return Err("only a fixture run has the memory cap lifted".into())
        }
        Source::Stream(input) => {
            base_check.store.as_ref().ok_or(OTHER_CHECK)?.holds(path)?;
            Held::Stream(input.stream()?)
        }
        Source::Fixture(input) => {
            let admitted = fixture_run::admit(path, run, input, mode)?;
            admitted.checked(path, run, expected, &base_check)?;
            Held::Fixture(Box::new(admitted))
        }
    };
    // Made empty before the store is opened and filled after the run.
    let kept = match &run.supplied.engine_log {
        Some(to) if arm::HAS_ENGINE_LOG => Some(engine_log::target(path, Path::new(to))?),
        _ => None,
    };
    // After the log's file is made, so that one name cannot serve both.
    if let Some(to) = &run.supplied.record {
        publishable(path, Path::new(to))?;
    }
    // To tell that the log read after the run is that of this open alone.
    let logs_before = match &kept {
        Some(_) => Some(engine_log::files(path)?),
        None => None,
    };
    let opening = Sources {
        clock: &mut *sources.clock,
        wall: &mut *sources.wall,
        read: sources.read,
        pause: &mut *sources.pause,
    };
    let mut opened = open_observed(path, &cell.settings, mode, opening)?;
    // Only the count: reading the rows here would fill the caches the run is about to use.
    let own = cell.input.own_commits();
    let commits = match &held {
        Held::Stream(_) => {
            let commits = stream_commits(opened.commit_seq()?, own)?;
            if commits != expected.base()?.commits {
                return Err("the store is not the base: it holds another number of commits".into());
            }
            commits
        }
        Held::Fixture(admitted) => {
            opened.require_base(&admitted.proof)?;
            admitted.proof.commits
        }
    };
    if cell.warm {
        opened.warm_up()?;
        if let Held::Fixture(admitted) = &held {
            admitted.warm(&mut opened, &expected.reads)?;
        }
    }
    let (settings, warm_up) = (opened.settings(), opened.warmed());
    let (agreed, figures) = (opened.agreed(), opened.figures());
    // Before anything is written: a run that lacks one of these can make no record.
    if run_mode == RunMode::Measure {
        require_figures(&figures, &RUN_FIGURES)?;
    }
    let base_commits = commits;
    let mut phases = Vec::new();

    // The fresh-open value ends here, so nothing can warm the store after a write.
    // Shared with the sampler's thread, and the caller's alone again once that is stopped.
    let mut database = Arc::new(opened.hand_over());
    if run_mode == RunMode::Measure {
        memory::require_engine(&database)?;
    }
    let loaded = match &cell.input {
        Source::Stream(input) => input.loaded,
        Source::Fixture(input) => input.loaded,
    };
    let mut from = loaded;
    let mut commits = base_commits;
    let mut groupings = Vec::new();
    let mut answers = expected.answers.iter();
    let mut reads = expected.reads.iter();
    // The clock before the run's first commit and after its last.
    let mut written: Option<(Duration, Duration)> = None;
    // A measuring run with reads after a burst is sampled from before its burst to the last of them.
    let after_burst = |phase: &Phase| {
        matches!(phase, Phase::Read { observation, .. }
            if *observation == read_phase::Observation::PostBurst)
    };
    let sampled_to = cell.phases.iter().rposition(after_burst);
    let mut series = match (run_mode, sampled_to) {
        (RunMode::Measure, Some(_)) => {
            let side = run.supplied.series.as_deref();
            let side = Path::new(side.ok_or("no side file for the run's samples")?);
            let mut series = scenario::start(path, side, &database, sources.read)?;
            series.boundary("burst-start", &database, sources.read)?;
            let (shared, read) = (Arc::clone(&database), sources.read);
            let take = move || Series::sampler(&shared, read)();
            let beside = Beside::start(scope, series, "burst", scenario::INTERVAL, take);
            Some((side, beside))
        }
        _ => None,
    };
    let mut sampled = None;
    // What the backlog readings since the last commit took.
    let mut read_pauses = 0;
    for (at, phase) in cell.phases.iter().enumerate() {
        match phase.clone() {
            Phase::Apply {
                write_path,
                edges_per_commit,
                end,
            } => {
                if edges_per_commit == 0 || end < from || end > held.edges() {
                    return Err("not a phase of this input".into());
                }
                quiesce::step("apply");
                read_pauses = 0;
                if let Some((_, beside)) = &series {
                    beside.point("burst");
                }
                let (mut grouping, mut returns) = (0, Vec::new());
                let mut began = None;
                let mut latencies = match mode {
                    Mode::Check => None,
                    Mode::Measure(_) => Some(Histogram::new()),
                };
                for ids in runs(from..end, edges_per_commit) {
                    let timed = match &mut latencies {
                        Some(histogram) => {
                            let clock: &mut dyn FnMut() -> Duration = &mut *sources.clock;
                            Some((clock, histogram))
                        }
                        None => None,
                    };
                    let first = ids.start;
                    let made = commit(&database, held.rows(ids)?, write_path, timed)?;
                    if made.first != first {
                        return Err("the store gave an edge another id".into());
                    }
                    if let Some((start, end)) = made.span {
                        written = Some((written.map_or(start, |span| span.0), end));
                        began.get_or_insert(start);
                        returns.push((made.count, end));
                    }
                    commits = made.sequence - own;
                    grouping = grouped(grouping, commits, made.first, made.count);
                }
                groupings.push(grouping);
                from = end;
                let details = ApplyDetails {
                    write_path,
                    edges_per_commit,
                    end,
                    commits,
                    grouping: format!("{grouping:016x}"),
                };
                let mut figures = Figures::new();
                let mut pressure = None;
                // Read after the phase's commits, outside their clock.
                if let Some(histogram) = latencies {
                    // First, so that as little as can be has run since the last commit's return.
                    quiesce::step("backlog");
                    figures = arm::backlog(&database);
                    figures.extend(histogram.figures());
                    figures.extend(tenths(began, &returns)?);
                    quiesce::step("apply memory");
                    let (engine, read) = arm::engine_memory(&database)?;
                    figures.extend(engine);
                    pressure = Some(read);
                }
                let mut phase = PhaseRecord::new("apply", &details, figures)?;
                phase.pressure = pressure;
                phases.push(phase);
            }
            Phase::Maintain {} => {
                quiesce::step("maintain");
                arm::maintain(Arc::get_mut(&mut database).ok_or(SAMPLED)?)?;
                let none = MaintainDetails {};
                phases.push(PhaseRecord::new("maintain", &none, Figures::new())?);
            }
            Phase::Quiesce {} => {
                quiesce::step("quiesce");
                let found = quiesce::await_quiescence(
                    &database,
                    &RULE,
                    &mut *sources.clock,
                    &mut *sources.pause,
                )?;
                let figures = match mode {
                    Mode::Check => Figures::new(),
                    Mode::Measure(_) => found.figures(),
                };
                let details = QuiesceDetails::new(&RULE, found.verdict)?;
                phases.push(PhaseRecord::new("quiesce", &details, figures)?);
            }
            Phase::Lookup {
                observation,
                seed,
                count,
            } => {
                quiesce::step("lookup");
                let Held::Stream(stream) = &held else {
                    return Err("a lookup is of a stream".into());
                };
                let wanted = *answers.next().ok_or("a lookup with no expected answers")?;
                // A warm-up leaves no cache state a post-burst read could be compared by.
                if cell.warm && observation == Observation::PostBurst {
                    let skipped = SkippedLookup {
                        observation,
                        seed,
                        count,
                        skipped: "warmed".into(),
                    };
                    phases.push(PhaseRecord::new("lookup", &skipped, Figures::new())?);
                    continue;
                }
                let gap = gap_since(
                    written,
                    observation == Observation::PostBurst,
                    &mut *sources.clock,
                )?;
                let clock: Option<&mut dyn FnMut() -> Duration> = match mode {
                    Mode::Check => None,
                    Mode::Measure(_) => Some(&mut *sources.clock),
                };
                let (found, p99) = read_sample(&database, stream.nodes(), seed, count, clock)?;
                if found != wanted.found {
                    return Err("the lookups did not return the expected answers".into());
                }
                let taken = TakenLookup {
                    observation,
                    seed,
                    count,
                    distinct: wanted.distinct,
                    distribution: "uniform-nodes".into(),
                    edges: found.edges,
                    digest: format!("{:016x}", found.digest),
                    limit: match observation {
                        Observation::PostBurst => None,
                        Observation::NaturallyQuiescent => Some(WARMED_BEFORE_QUIESCENCE),
                        Observation::AfterCompaction => Some(WARMED_AFTER_COMPACTION),
                    }
                    .filter(|_| cell.warm)
                    .map(str::to_owned),
                };
                let figures = [(LOOKUP_FIGURE, p99), (GAP_FIGURE, gap)]
                    .into_iter()
                    .filter_map(|(name, span)| Some((name.to_owned(), nanos(span?))))
                    .collect();
                phases.push(PhaseRecord::new("lookup", &taken, figures)?);
            }
            Phase::Read { observation, .. } => {
                quiesce::step("read");
                let Held::Fixture(admitted) = &held else {
                    return Err("a read is of a fixture".into());
                };
                let planned = reads.next().ok_or("a read with no expected answers")?;
                let burst = observation == read_phase::Observation::PostBurst;
                let gap = gap_since(written, burst, &mut *sources.clock)?;
                let clock: Option<&mut dyn FnMut() -> Duration> = match mode {
                    Mode::Check => None,
                    Mode::Measure(_) => Some(&mut *sources.clock),
                };
                let since = written
                    .filter(|_| burst && clock.is_some())
                    .map(|span| (span.1, &mut read_pauses));
                if let Some((_, beside)) = &series {
                    beside.point("reads");
                }
                let mut record =
                    admitted.read(&database, phase, planned, cell.warm, clock, since)?;
                // A cell the build cannot express holds no figure.
                if let Some(gap) = gap.filter(|_| record.details.get("not_expressible").is_none()) {
                    record.figures.insert(GAP_FIGURE.into(), nanos(gap));
                }
                phases.push(record);
                // The last read that is timed after the burst: waiting for the sampler now
                // delays none.
                if sampled_to == Some(at) {
                    if let Some((side, beside)) = series.take() {
                        let mut series = beside.stop()?;
                        series.boundary("reads-end", &database, sources.read)?;
                        sampled = Some(scenario::sampled(side)?);
                    }
                }
            }
            Phase::Memory(asked) => {
                let Held::Fixture(admitted) = &held else {
                    return Err("a memory scenario is of a fixture".into());
                };
                // So that no work left over from before the scenario can be its witness.
                quiesce::step("quiet start");
                quiesce::await_quiescence(
                    &database,
                    &RULE,
                    &mut *sources.clock,
                    &mut *sources.pause,
                )?;
                quiesce::step("scenario");
                let side = run.supplied.series.as_deref();
                let side = Path::new(side.ok_or("no side file for the scenario's samples")?);
                let read = sources.read;
                let interval = scenario::INTERVAL;
                let mut series = scenario::start(path, side, &database, read)?;
                let witness = if let Scenario::LargestReads { .. } = asked {
                    let planned = reads.next().ok_or("a read with no expected answers")?;
                    let cell = admitted.cell(&planned.cell)?;
                    let reads =
                        scenario::repeated(&mut series, &database, interval, read, cell, planned)?;
                    Witness::LargestReads { reads }
                } else {
                    let per_commit = asked.burst().ok_or("a scenario with no burst")?;
                    let end = admitted.fixture.edges(Order::Burst);
                    let mut latencies = Histogram::new();
                    let measuring = run_mode == RunMode::Measure;
                    let mut grouping = 0;
                    let whole = from..end;
                    let burst = |database: &Database,
                                 hold_one: &mut dyn FnMut() -> Outcome<()>|
                     -> Outcome<()> {
                        // Timed for the run's span of writing only: a scenario's burst has no
                        // commit figures, so the histogram is dropped.
                        for ids in runs(from..end, per_commit) {
                            let timed = match measuring {
                                true => {
                                    let clock: &mut dyn FnMut() -> Duration = &mut *sources.clock;
                                    Some((clock, &mut latencies))
                                }
                                false => None,
                            };
                            let (first, last) = (ids.start, ids.end);
                            let made = commit(database, held.rows(ids)?, WritePath::Ingest, timed)?;
                            if made.first != first {
                                return Err("the store gave an edge another id".into());
                            }
                            if let Some((start, end)) = made.span {
                                written = Some((written.map_or(start, |span| span.0), end));
                            }
                            commits = made.sequence;
                            grouping = grouped(grouping, commits, made.first, made.count);
                            if scenario::completes_quarter(&whole, &(first..last)) {
                                hold_one()?;
                            }
                        }
                        quiesce::await_quiescence(
                            database,
                            &RULE,
                            &mut *sources.clock,
                            &mut *sources.pause,
                        )?;
                        Ok(())
                    };
                    let mut was_held = scenario::held(
                        &mut series,
                        &database,
                        interval,
                        scenario::HOLD,
                        read,
                        cell.disk_waits,
                        burst,
                    )?;
                    if !measuring {
                        was_held.returned_after_ms = None;
                    }
                    groupings.push(grouping);
                    from = end;
                    let witness = match asked {
                        Scenario::ReleaseCompaction { .. } => {
                            let compaction = scenario::compacted(
                                &mut series,
                                Arc::get_mut(&mut database).ok_or(SAMPLED)?,
                                interval,
                                &RULE,
                                read,
                            )?;
                            Witness::ReleaseCompaction {
                                held: was_held,
                                compaction: Box::new(compaction),
                            }
                        }
                        _ => Witness::HeldBurst { held: was_held },
                    };
                    // The rows the burst left, while the store it was written to is still open.
                    if run_mode == RunMode::Check {
                        quiesce::step("rows");
                        fixture_store::check(&database, &admitted.fixture, Order::Burst, end)?;
                    }
                    witness
                };
                let report = scenario::finish(side, witness)?;
                let details = scenario::Details { asked, report };
                phases.push(PhaseRecord::new("memory", &details, Figures::new())?);
            }
        }
    }
    let stopped = (run_mode == RunMode::Measure).then(|| (sources.clock)());
    // The end of the run's own memory: the reopen and the reading back are not part of it.
    let (mut figures, mut pressure) = (figures, None);
    if run_mode == RunMode::Measure {
        let (end, read) = memory::read(&database, sources.read)?;
        figures.extend(end);
        figures.extend(at_start);
        pressure = Some(read);
        quiesce::step("memory");
    }
    // At the end of a measuring run, on both arms: the engine is seen
    // quiet, and only then is the store sampled and closed.
    let mut waited = Duration::ZERO;
    if run_mode == RunMode::Measure {
        quiesce::step("end quiesce");
        let found =
            quiesce::await_quiescence(&database, &RULE, &mut *sources.clock, &mut *sources.pause)?;
        figures.extend(found.figures());
        waited = found.waited;
    }
    // The close, on both arms at this point, with its own samples on either side.
    let closing = match (&started, stopped) {
        (Some(_), Some(stopped)) => {
            quiesce::step("sample open");
            let before = disk::sample_open(path, sources.read)?;
            let mark = (sources.wall)();
            Some((before, mark, stopped, (sources.clock)()))
        }
        _ => None,
    };
    quiesce::step("close");
    let database = Arc::into_inner(database).ok_or(SAMPLED)?;
    arm::close(database, arm::CLOSE_LIMIT)?;
    // The end of the run's bytes: closed, and not yet reopened.
    if let (Some(started), Some((before, mark, stopped, closing))) = (started, closing) {
        let closed = (sources.clock)();
        let wall = (sources.wall)().duration_since(mark).ok();
        let mark = u64::try_from(mark.duration_since(UNIX_EPOCH)?.as_micros())?;
        let end = disk::sample(path, sources.read)?;
        let edges = from - loaded;
        // In place of the readings from before the close.
        figures.extend(memory::after_close(sources.read)?);
        figures.extend(disk::figures(path, &started, &end, edges)?);
        figures.extend(disk::close_figures(path, &started, &before, &end, mark)?);
        judge_wall(&mut figures, wall, since(closing, closed)?);
        if !cell.disk_waits {
            disk::leave_device_to_runner(&mut figures);
        }
        figures.extend(clocks(written, [stopped, closing, closed], waited)?);
    }
    ended()?;
    if let Some(before) = &logs_before {
        engine_log::one_open(path, before)?;
    }
    // The log is kept before it is read, so that a refused run leaves it to be looked at.
    let engine_log = kept.map(|file| engine_log::keep(path, file)).transpose()?;
    let engine_records = match &logs_before {
        Some(_) => Some(engine_records::read(path)?),
        None => None,
    };

    let database = arm::open(path, &cell.settings)?;
    // The run's close left nothing unflushed: this open had nothing to recover.
    if arm::HAS_ENGINE_LOG {
        engine_log::recovered_nothing(path)?;
    }
    let (end, fixture_end) = match &held {
        Held::Stream(stream) => {
            let found = observed(&database, stream.nodes(), own)?;
            let base = expected.base()?;
            let last = expected.after.last().map_or(base, |point| point.at);
            last.check(found)?;
            (Some(found), None)
        }
        Held::Fixture(admitted) => {
            let found = admitted.end(&database, run_mode, from, commits)?;
            (None, Some(found))
        }
    };
    let grouped = expected.after.iter().map(|point| &point.grouping);
    if !groupings.iter().eq(grouped.chain(&expected.bursts)) {
        return Err("the commits were not grouped as expected".into());
    }
    // The run's last open ends here, and the store is left as this mark says.
    drop(database);
    let store_mark = compaction::store_mark(path)?;
    let record = Record {
        version: 1,
        mode: run_mode,
        runs: run.runs,
        build,
        commits: run.supplied.commits.clone(),
        driver_source_sha256: run.supplied.driver_source_sha256.clone(),
        build_flags: run.supplied.build_flags.clone(),
        binary_sha256: run.binary_sha256.clone(),
        scope: run.scope.clone(),
        repetition: run.repetition,
        cell: serde_json::to_value(cell)?,
        host: context.host,
        environment: Environment {
            os: std::env::consts::OS.into(),
            arch: std::env::consts::ARCH.into(),
            kernel,
        },
        // A measuring run's is the one it was authorised under.
        filter: match mode {
            Mode::Check => context.filter,
            Mode::Measure(authorised) => Some(authorised.filter.clone()),
        },
        agreed,
        settings,
        warm_up,
        base_commits,
        base_check: Some(base_check),
        end,
        fixture_end,
        base_proof: match &held {
            Held::Stream(_) => None,
            Held::Fixture(admitted) => Some(admitted.proof.clone()),
        },
        restore: match &held {
            Held::Stream(_) => None,
            Held::Fixture(_) => run.supplied.restore,
        },
        cap_lifted: run.supplied.cap_lifted,
        store_mark: Some(store_mark),
        series: sampled,
        figures,
        commit_interval: (run_mode == RunMode::Measure).then(|| COMMIT_INTERVAL.into()),
        end_memory_at: (run_mode == RunMode::Measure).then(|| END_MEMORY_AT.into()),
        pressure,
        byte_window: (run_mode == RunMode::Measure).then(|| BYTE_WINDOW.into()),
        byte_notes: (run_mode == RunMode::Measure).then(|| {
            let sampled = cell
                .phases
                .iter()
                .any(|phase| matches!(phase, Phase::Memory(_)) || after_burst(phase));
            let series = if sampled { SERIES_NOTE } else { "" };
            format!("{BYTE_NOTES}{series}")
        }),
        quiescence: (run_mode == RunMode::Measure).then(|| arm::quiescence(cell.disk_waits)),
        persist: (run_mode == RunMode::Measure).then(|| arm::persist(cell.disk_waits)),
        engine_log_sha256: engine_log,
        engine_records,
        phases,
    };
    record.check()?;
    Ok(record)
}

#[cfg(test)]
pub(in crate::paired) mod tests {
    use std::path::PathBuf;

    use std::{
        fs, io,
        sync::atomic::{AtomicU32, Ordering},
        time::{Duration, SystemTime},
    };

    use super::{
        super::engine_log::{self, Origin},
        super::engine_records::Cause,
        super::{
            gate::{Cell, Supplied},
            latency::COMMIT_FIGURES,
            memory::tests::host_answers as proc,
            memory::ENGINE_FIGURES,
            record::Commits,
            record::BACKLOG_FIGURES,
            tests::{pause, Scratch},
        },
        *,
    };

    pub(in crate::paired) fn input() -> Input {
        Input {
            profile: "tuning".into(),
            payload: Payload::ThreeProperty,
            edges: 40,
            nodes_per_commit: 2,
            edges_per_commit: 7,
            loaded: 11,
        }
    }

    pub(in crate::paired) fn apply(
        write_path: WritePath,
        edges_per_commit: u64,
        end: u64,
    ) -> Phase {
        Phase::Apply {
            write_path,
            edges_per_commit,
            end,
        }
    }

    pub(in crate::paired) fn cell(warm: bool) -> Cell {
        Cell {
            name: "c".into(),
            warm,
            disk_waits: true,
            settings: Requested::defaults(32 << 20),
            input: input().into(),
            phases: vec![
                apply(WritePath::Ordinary, 4, 23),
                apply(WritePath::Ingest, 6, 40),
            ],
        }
    }

    /// As another process would hand it over.
    pub(in crate::paired) fn expected(cell: &Cell) -> Expected {
        let made = expect(&cell.input, &cell.phases).unwrap();
        serde_json::from_str(&serde_json::to_string(&made).unwrap()).unwrap()
    }

    fn on_prefix(payload: Payload, loaded: u64, phases: Vec<Phase>) -> Cell {
        Cell {
            input: Input {
                profile: prefix::PROFILE.into(),
                payload,
                edges: 1_001,
                nodes_per_commit: 10_000,
                edges_per_commit: 32,
                loaded,
            }
            .into(),
            phases,
            ..cell(false)
        }
    }

    /// The remapped prefix through the driver: each payload's base verified and its interval written
    /// by each path. The pinned digests are those the replay reaches from the input; no store is
    /// read for them. The store is held to the driver's own digest of the same edges.
    #[test]
    fn the_remapped_prefix_is_written_by_both_paths_and_its_replay_reaches_the_pinned_digests() {
        const PINNED: [(Payload, &str, &str); 2] = [
            (
                Payload::ThreeProperty,
                "d15900ab781db35b72e1e3c58d0ea730d70896c29143db33ba2a84c53b84b0ba",
                "ecb81abaa1c54d0e5156516edba5adf98b305b67cfb150180688d30bf1168959",
            ),
            (
                Payload::OneProperty,
                "da9da2bd872f428521daaf6f2ecad8fcd4b759890e5200d3902ba7228de82a4e",
                "e231874cba78912504f72032a92d38e559397f692f91fe77f0e1472e832c43a7",
            ),
        ];
        for (payload, after_base, after_all) in PINNED {
            // The interval's write path and setting, its commits, the smallest and largest of them,
            // and the sequence the run ends at.
            for (path, setting, commits, smallest, largest, last) in [
                (WritePath::Ordinary, 32, 16, 21, 32, 33),
                (WritePath::Ingest, 1_000, 1, 501, 501, 18),
                // The base edge by edge and the interval in ingests.
                (WritePath::Ingest, 100, 6, 1, 100, 23),
            ] {
                let lookup = Phase::Lookup {
                    observation: Observation::PostBurst,
                    seed: 7,
                    count: 12,
                };
                let cell = on_prefix(payload, 500, vec![apply(path, setting, 1_001), lookup]);
                let expected = expected(&cell);
                let replayed = expected.prefix.as_ref().unwrap();
                let [base, end] = &replayed.intervals[..] else {
                    panic!("{replayed:?}");
                };
                assert_eq!(
                    (
                        &base.graph_sha256[..],
                        base.commits,
                        base.final_commit_sequence
                    ),
                    (after_base, 16, 17)
                );
                assert_eq!(
                    (
                        &end.graph_sha256[..],
                        end.commits,
                        end.final_commit_sequence
                    ),
                    (after_all, commits, last)
                );
                assert_eq!((end.smallest_group, end.largest_group), (smallest, largest));
                let scratch = Scratch::new("prefix");
                let store = loaded(&scratch, &cell);
                verify(&store, &self::asked(&cell), &expected).unwrap();
                let record = check(&store, &cell, &expected).unwrap();
                assert_eq!(
                    (record.base_commits, record.end),
                    (17, Some(expected.after[0].at))
                );
                assert_eq!(record.end.unwrap().commits, last);
            }
        }
    }

    /// A base of every edge is written by the replay's own writes. It holds what the driver expects
    /// of its own reading of the same edges, so the two write one store.
    #[test]
    fn the_replay_s_writes_leave_what_the_driver_expects_of_the_prefix() {
        for (payload, other) in [
            (Payload::OneProperty, Payload::ThreeProperty),
            (Payload::ThreeProperty, Payload::OneProperty),
        ] {
            let cell = on_prefix(payload, 1_001, Vec::new());
            let scratch = Scratch::new("prefix-whole");
            let store = loaded(&scratch, &cell);
            verify(&store, &self::asked(&cell), &expected(&cell)).unwrap();
            // The other payload's edges are not these.
            let other = on_prefix(other, 1_001, Vec::new());
            said_to_be(&store, &other);
            let refused = verify(&store, &self::asked(&other), &expected(&other))
                .unwrap_err()
                .to_string();
            assert!(refused.contains("restored base"), "{refused}");
        }
    }

    /// Makes the record beside `store` say it was loaded for `cell`, so that the reading of its
    /// rows is what has to tell that it was not.
    fn said_to_be(store: &Path, cell: &Cell) {
        fs::remove_file(loaded_with_beside(store).unwrap()).unwrap();
        keep_loaded_with(store, &cell.settings, cell.input.of_stream().unwrap()).unwrap();
    }

    /// A change to an input, and what the refusal of it says.
    type Refusal = (fn(&mut Input), &'static str);

    #[test]
    fn what_the_remapped_prefix_cannot_be_is_refused() {
        let cell = on_prefix(Payload::OneProperty, 500, Vec::new());
        let changes: [Refusal; 5] = [
            (|input| input.edges = 1_000, "has 1001 edges"),
            (|input| input.nodes_per_commit = 2, "as the replay does"),
            (|input| input.edges_per_commit = 7, "not approved"),
            (|input| input.loaded = 1_002, "longer than the stream"),
            (|input| input.loaded = 0, "at least one edge"),
        ];
        for (change, why) in changes {
            let mut input = cell.input.of_stream().unwrap().clone();
            change(&mut input);
            let input = Source::Stream(input);
            let refused = expect(&input, &[]).unwrap_err().to_string();
            assert!(refused.contains(why), "{refused}");
            let scratch = Scratch::new("prefix-refused");
            let store = scratch.0.join("store");
            assert!(load(&store, &cell.settings, &input).is_err());
            assert!(!store.exists(), "{why}");
        }
        // A grouping the replay does not approve for the path.
        let phases = [apply(WritePath::Ordinary, 100, 1_001)];
        let refused = expect(&cell.input, &phases).unwrap_err().to_string();
        assert!(refused.contains("not approved"), "{refused}");
        // A base one edge short of the one expected.
        let scratch = Scratch::new("prefix-short");
        let short = on_prefix(Payload::OneProperty, 499, Vec::new());
        let store = loaded(&scratch, &short);
        said_to_be(&store, &cell);
        let refused = verify(&store, &self::asked(&cell), &expected(&cell));
        let refused = refused.unwrap_err().to_string();
        assert!(refused.contains("restored base"), "{refused}");
    }

    /// A stream's base and the prefix's, each with its cell.
    fn bases() -> [Cell; 2] {
        [
            cell(false),
            on_prefix(Payload::OneProperty, 500, Vec::new()),
        ]
    }

    /// What `verify` says of `store` for a run of `cell`, which refuses it without opening it.
    fn refused_base(store: &Path, cell: &Cell, expected: &Expected) -> String {
        let before = compaction::store_mark(store).unwrap();
        let refused = verify(store, &self::asked(cell), expected);
        assert_eq!(compaction::store_mark(store).unwrap(), before);
        refused.unwrap_err().to_string()
    }

    #[test]
    fn a_base_without_the_record_of_its_load_is_refused() {
        for cell in bases() {
            let scratch = Scratch::new("no-load-record");
            let store = loaded(&scratch, &cell);
            let expected = expected(&cell);
            let beside = loaded_with_beside(&store).unwrap();
            assert_eq!(beside.parent(), store.parent());
            let kept = fs::read_to_string(&beside).unwrap();
            verify(&store, &self::asked(&cell), &expected).unwrap();
            // Cut short, and then not there at all.
            fs::write(&beside, &kept[..kept.len() / 2]).unwrap();
            let refused = refused_base(&store, &cell, &expected);
            assert!(refused.contains("no record of what"), "{refused}");
            fs::remove_file(&beside).unwrap();
            let refused = refused_base(&store, &cell, &expected);
            assert!(refused.contains("no record of what"), "{refused}");
        }
    }

    #[test]
    fn a_base_loaded_with_other_settings_than_the_run_s_is_refused() {
        let changes: [fn(&mut Requested); 4] = [
            |settings| settings.store_cache_bytes += 1 << 20,
            |settings| settings.total_ceiling_bytes += 1 << 20,
            |settings| settings.write_buffer_percent += 1,
            |settings| settings.log_flush_trigger_bytes += 1 << 20,
        ];
        for cell in bases() {
            let scratch = Scratch::new("other-settings");
            let store = loaded(&scratch, &cell);
            let expected = expected(&cell);
            for change in changes {
                let mut other = cell.clone();
                change(&mut other.settings);
                let refused = refused_base(&store, &other, &expected);
                assert!(refused.contains("other settings"), "{refused}");
            }
        }
    }

    #[test]
    fn a_base_loaded_from_another_input_than_the_run_s_is_refused() {
        // What shapes a store and not its rows, so that reading the rows would not tell of it.
        let changes: [fn(&mut Input); 2] = [
            |input| input.nodes_per_commit += 1,
            |input| input.edges_per_commit += 1,
        ];
        for cell in bases() {
            let scratch = Scratch::new("other-input");
            let store = loaded(&scratch, &cell);
            let expected = expected(&cell);
            for change in changes {
                let mut other = cell.clone();
                change(other.input.stream_mut());
                let refused = refused_base(&store, &other, &expected);
                assert!(refused.contains("another input"), "{refused}");
            }
        }
    }

    #[test]
    fn a_load_where_the_record_of_another_stands_makes_no_store() {
        for cell in bases() {
            let scratch = Scratch::new("record-stands");
            let store = scratch.0.join("store");
            let beside = loaded_with_beside(&store).unwrap();
            fs::write(&beside, "another").unwrap();
            let refused = load(&store, &cell.settings, &cell.input).unwrap_err();
            assert!(refused.to_string().ends_with("exists"), "{refused}");
            assert!(!store.exists());
            assert_eq!(fs::read_to_string(&beside).unwrap(), "another");
        }
    }

    pub(in crate::paired) fn asked(cell: &Cell) -> Run {
        Run {
            scope: "test".into(),
            cell: cell.clone(),
            repetition: 0,
            runs: 1,
            session: "s".into(),
            binary_sha256: "0".repeat(64),
            supplied: Supplied {
                commits: Some(Commits {
                    redb: "a".repeat(40),
                    rocksdb: "b".repeat(40),
                }),
                driver_source_sha256: Some("1".repeat(64)),
                build_flags: Some(String::new()),
                ..Supplied::default()
            },
        }
    }

    /// The commit of this build's arm.
    pub(in crate::paired) fn ours() -> String {
        if arm::ARM == "redb" { "a" } else { "b" }.repeat(40)
    }

    #[test]
    fn a_run_without_the_check_of_its_own_base_is_refused_before_the_store_is_touched() {
        let scratch = Scratch::new("base-check");
        let cell = cell(false);
        let path = loaded(&scratch, &cell);
        let expected = expected(&cell);
        let made = verify(&path, &self::asked(&cell), &expected).unwrap();
        let loaded_with = record::LoadedWith {
            settings: cell.settings,
            input: cell.input.of_stream().unwrap().clone(),
        };
        assert_eq!(made.loaded_with, Some(loaded_with));
        assert_eq!(made, seen(&path, &cell, &expected));

        let mut other = cell.clone();
        other.input.stream_mut().loaded -= 1;
        let of_another_input =
            BaseCheck::of(&self::asked(&cell), &self::expected(&other), arm::ARM).unwrap();
        let mut of_another_arm = made.clone();
        of_another_arm.arm = "another".into();
        let mut of_another_base = made.clone();
        of_another_base.base.as_mut().unwrap().commits += 1;
        // Made of this store, for another run of the same input.
        let mut later = asked(&cell);
        later.repetition += 1;
        let of_another_repetition = verify(&path, &later, &expected).unwrap();
        let mut of_another_session = made.clone();
        of_another_session.session = "another".into();
        let absent = scratch.0.join("no-store");
        for (given, told) in [
            (None, "no base check"),
            (Some(of_another_input), "another arm, input"),
            (Some(of_another_arm), "another arm, input"),
            (Some(of_another_base), "another arm, input"),
            (Some(of_another_repetition), "session or repetition"),
            (Some(of_another_session), "session or repetition"),
        ] {
            let sources = Sources {
                wall: &mut steady(),
                clock: &mut || Duration::ZERO,
                pause: &mut pause,
                read: &|_| Err(io::ErrorKind::NotFound.into()),
            };
            let context = Context {
                base_check: given,
                ..Context::default()
            };
            let ended = &mut || Ok(());
            let asked = asked(&cell);
            let refused = drive(
                &absent,
                &asked,
                &expected,
                &Mode::Check,
                context,
                sources,
                ended,
            );
            let refused = refused.unwrap_err().to_string();
            assert!(refused.contains(told), "{refused}");
            assert!(!fs::exists(&absent).unwrap());
        }
        // The store was verified again since `made`, so it is checked once more for this run.
        let made = verify(&path, &self::asked(&cell), &expected).unwrap();
        let run = self::asked(&cell);
        let record = check_run(&path, &run, &expected, made.clone(), &mut || Ok(())).unwrap();
        assert_eq!(record.base_check, Some(made));
    }

    /// What `verify` states of the closed store at `path` for `cell`, without reading its rows.
    pub(in crate::paired) fn seen(path: &Path, cell: &Cell, expected: &Expected) -> BaseCheck {
        let mut check = BaseCheck::of(&asked(cell), expected, arm::ARM).unwrap();
        check.store = Some(StoreSeen::of(path).unwrap());
        check
    }

    /// What a run is given that was started on a verified base.
    fn checked(path: &Path, cell: &Cell, expected: &Expected) -> Context<'static> {
        Context {
            base_check: Some(seen(path, cell, expected)),
            ..Context::default()
        }
    }

    pub(in crate::paired) fn check(
        path: &Path,
        cell: &Cell,
        expected: &Expected,
    ) -> Outcome<Record> {
        let base_check = seen(path, cell, expected);
        check_run(path, &asked(cell), expected, base_check, &mut || Ok(()))
    }

    pub(in crate::paired) fn check_run(
        path: &Path,
        run: &Run,
        expected: &Expected,
        base_check: BaseCheck,
        ended: &mut dyn FnMut() -> Outcome<()>,
    ) -> Outcome<Record> {
        let sources = Sources {
            wall: &mut steady(),
            clock: &mut || Duration::ZERO,
            pause: &mut pause,
            read: &|_| Err(io::ErrorKind::NotFound.into()),
        };
        let context = Context {
            base_check: Some(base_check),
            ..Context::default()
        };
        drive(path, run, expected, &Mode::Check, context, sources, ended)
    }

    /// The run of `cell` on the store at `path`, with a place beside it for the engine's log.
    pub(in crate::paired) fn asked_at(path: &Path, cell: &Cell) -> Run {
        let mut run = asked(cell);
        keep_beside(&mut run, path);
        run
    }

    /// Gives a measuring run its places for the engine's log and the record, beside the store.
    pub(in crate::paired) fn keep_beside(run: &mut Run, path: &Path) {
        let kept = path.with_extension("engine-log");
        run.supplied.engine_log = Some(kept.to_str().unwrap().into());
        let record = path.with_extension("record");
        run.supplied.record = Some(record.to_str().unwrap().into());
    }

    /// A wall clock that stands still, as most of these tests' monotonic clocks do: it gives the
    /// time of its first reading again, so that a close that takes long does not look like a
    /// clock that was set.
    pub(in crate::paired) fn steady() -> impl FnMut() -> SystemTime {
        let mut first = None;
        move || *first.get_or_insert_with(SystemTime::now)
    }

    /// A measuring run with the given clock and a wall clock that stands still.
    pub(in crate::paired) fn measure(
        path: &Path,
        cell: &Cell,
        expected: &Expected,
        clock: &mut dyn FnMut() -> Duration,
    ) -> Outcome<Record> {
        measure_by(path, cell, expected, clock, &mut steady())
    }

    fn measure_by(
        path: &Path,
        cell: &Cell,
        expected: &Expected,
        clock: &mut dyn FnMut() -> Duration,
        wall: &mut dyn FnMut() -> SystemTime,
    ) -> Outcome<Record> {
        let run = asked_at(path, cell);
        let base_check = seen(path, cell, expected);
        let ended = &mut || Ok(());
        measure_run(path, &run, expected, base_check, clock, &proc, wall, ended)
    }

    /// The measuring run under a go-ahead for it, with this host.
    #[allow(clippy::too_many_arguments, reason = "each is one a test changes")]
    pub(in crate::paired) fn measure_run(
        path: &Path,
        run: &Run,
        expected: &Expected,
        base_check: BaseCheck,
        clock: &mut dyn FnMut() -> Duration,
        read: &(dyn Fn(&str) -> io::Result<String> + Sync),
        wall: &mut dyn FnMut() -> SystemTime,
        ended: &mut dyn FnMut() -> Outcome<()>,
    ) -> Outcome<Record> {
        let sources = Sources {
            wall,
            clock,
            read,
            pause: &mut pause,
        };
        let commit = ours();
        let context = Context {
            commit: Some(&commit),
            host: Some(Host {
                machine: "m".into(),
                boot: "b".into(),
                session: "s".into(),
            }),
            filter: None,
            base_check: Some(base_check),
        };
        drive(
            path,
            run,
            expected,
            &authorised(run, &unfiltered(), None),
            context,
            sources,
            ended,
        )
    }

    /// A record from a run of the lookup cell on a store made for it.
    pub(in crate::paired) fn recorded(warm: bool, measuring: bool) -> Record {
        static STORES: AtomicU32 = AtomicU32::new(0);
        let store = STORES.fetch_add(1, Ordering::Relaxed);
        let scratch = Scratch::new(&format!("record-{store}"));
        let cell = with_lookups(warm);
        let expected = expected(&cell);
        let path = loaded(&scratch, &cell);
        if measuring {
            let mut now = Duration::ZERO;
            let mut clock = || {
                now += Duration::from_nanos(1);
                now
            };
            measure(&path, &cell, &expected, &mut clock).unwrap()
        } else {
            check(&path, &cell, &expected).unwrap()
        }
    }

    fn unfiltered() -> Filter {
        Filter {
            installed: false,
            launcher_sha256: None,
        }
    }

    fn details<T: serde::de::DeserializeOwned>(record: &Record, kind: &str) -> Vec<T> {
        let phases = record.phases.iter().filter(|phase| phase.kind == kind);
        phases
            .map(|phase| T::deserialize(&phase.details).unwrap())
            .collect()
    }

    pub(in crate::paired) fn loaded(scratch: &Scratch, cell: &Cell) -> std::path::PathBuf {
        let path = scratch.0.join("store");
        load(&path, &cell.settings, &cell.input).unwrap();
        path
    }

    #[test]
    fn both_write_paths_leave_the_expected_state_across_close_and_reopen() {
        let scratch = Scratch::new("drive");
        let cell = cell(true);
        let expected = expected(&cell);
        // 5 nodes in twos and 11 edges in sevens; then 12 edges in fours and 17 in sixes.
        assert_eq!(expected.base().unwrap().commits, 5);
        let commits: Vec<_> = expected
            .after
            .iter()
            .map(|point| point.at.commits)
            .collect();
        assert_eq!(commits, [8, 11]);

        let path = loaded(&scratch, &cell);
        verify(&path, &self::asked(&cell), &expected).unwrap();
        let record = check(&path, &cell, &expected).unwrap();
        let applied: Vec<_> = details::<ApplyDetails>(&record, "apply")
            .into_iter()
            .map(|phase| (phase.write_path, phase.commits, phase.grouping))
            .collect();
        let grouping = |phase: usize| format!("{:016x}", expected.after[phase].grouping);
        assert_eq!(
            applied,
            [
                (WritePath::Ordinary, 8, grouping(0)),
                (WritePath::Ingest, 11, grouping(1)),
            ]
        );
        assert_eq!(
            (record.base_commits, record.end),
            (5, Some(expected.after[1].at))
        );
        // It is no longer the base, and a second run is refused before it writes.
        let refused = check(&path, &cell, &expected).unwrap_err().to_string();
        assert!(refused.contains("not the base"), "{refused}");
        assert!(verify(&path, &self::asked(&cell), &expected).is_err());
    }

    #[test]
    fn the_other_profile_and_payload_shape_go_through_a_store() {
        let scratch = Scratch::new("holdout");
        let mut cell = cell(false);
        cell.input = Source::Stream(Input {
            profile: "holdout".into(),
            payload: Payload::OneProperty,
            edges: 100,
            loaded: 31,
            ..input()
        });
        cell.phases = vec![
            apply(WritePath::Ingest, 9, 60),
            apply(WritePath::Ordinary, 8, 100),
        ];
        let expected = expected(&cell);
        // 5 nodes in twos and 31 edges in sevens; then 29 edges in nines and 40 in eights.
        assert_eq!(expected.base().unwrap().commits, 8);
        let path = loaded(&scratch, &cell);
        verify(&path, &self::asked(&cell), &expected).unwrap();
        let record = check(&path, &cell, &expected).unwrap();
        let applied: Vec<_> = details::<ApplyDetails>(&record, "apply")
            .into_iter()
            .map(|phase| phase.commits)
            .collect();
        assert_eq!(applied, [12, 17]);
        assert_eq!(
            (
                record.end.unwrap().state.nodes,
                record.end.unwrap().state.edges
            ),
            (5, 100)
        );
    }

    /// The literal is from a separate implementation: after the base's 5 commits, numbers 6 and 7,
    /// six edges each from edge 11.
    #[test]
    fn a_grouping_digest_of_two_commits_is_the_literal_one() {
        let made = expect(&input().into(), &[apply(WritePath::Ordinary, 6, 23)]).unwrap();
        assert_eq!(made.base().unwrap().commits, 5);
        assert_eq!(made.after[0].grouping, 0x196c_e833_1095_7d2d);
    }

    #[test]
    fn another_grouping_has_another_digest_and_is_refused() {
        let cell = cell(false);
        let mut other = cell.clone();
        other.phases[0] = apply(WritePath::Ordinary, 3, 23);
        let (first, second) = (expected(&cell), expected(&other));
        assert_ne!(first.after[0].grouping, second.after[0].grouping);
        assert_eq!(first.after[0].at.state, second.after[0].at.state);
        // Each of the three words of a commit counts.
        for other in [(9, 2, 3), (1, 9, 3), (1, 2, 9), (1, 3, 2)] {
            let (commit, first, count) = other;
            assert_ne!(grouped(0, 1, 2, 3), grouped(0, commit, first, count));
        }

        // The run is made with one grouping and checked against the digest of another.
        let scratch = Scratch::new("grouping");
        let path = loaded(&scratch, &cell);
        let mut wrong = expected(&cell);
        wrong.after[1].grouping ^= 1;
        let refused = check(&path, &cell, &wrong).unwrap_err().to_string();
        assert!(refused.contains("grouped"), "{refused}");
    }

    #[test]
    fn a_run_that_does_not_match_its_expectations_is_refused() {
        let scratch = Scratch::new("mismatch");
        let cell = cell(false);
        let path = loaded(&scratch, &cell);
        let mut other = cell.clone();
        other.input.stream_mut().loaded = 10;
        let refused = check(&path, &cell, &expected(&other))
            .unwrap_err()
            .to_string();
        assert!(refused.contains("another input"), "{refused}");
        // Refused before anything was written.
        verify(&path, &self::asked(&cell), &expected(&cell)).unwrap();
        let mut wrong = expected(&cell);
        wrong.after[1].at.state.rows ^= 1;
        assert!(check(&path, &cell, &wrong).is_err());
        // Another payload shape: the same counts and other rows.
        let mut other = cell.clone();
        other.input.stream_mut().payload = Payload::OneProperty;
        said_to_be(&path, &other);
        let refused = verify(&path, &self::asked(&other), &expected(&other)).unwrap_err();
        assert!(refused.to_string().contains("restored base"), "{refused}");
        let refused = verify(&path, &self::asked(&cell), &expected(&other)).unwrap_err();
        assert_eq!(refused.to_string(), OTHER_EXPECTED);
    }

    fn lookup(observation: Observation, seed: u64) -> Phase {
        Phase::Lookup {
            observation,
            seed,
            count: 12,
        }
    }

    fn with_lookups(warm: bool) -> Cell {
        let mut cell = cell(warm);
        cell.phases = vec![
            apply(WritePath::Ordinary, 4, 23),
            lookup(Observation::PostBurst, 7),
            apply(WritePath::Ingest, 6, 40),
            lookup(Observation::PostBurst, 8),
            Phase::Maintain {},
            Phase::Quiesce {},
            lookup(Observation::AfterCompaction, 9),
            lookup(Observation::AfterCompaction, 10),
        ];
        cell
    }

    #[test]
    fn lookups_find_the_expected_answers_and_change_nothing() {
        let scratch = Scratch::new("lookups");
        let cell = with_lookups(false);
        let expected = expected(&cell);
        // The first sample is taken at 23 edges and the others at all 40.
        let stream = cell.input.of_stream().unwrap().stream().unwrap();
        let at = |edges, seed| expected_answers(&stream, edges, seed, 12);
        assert_eq!(
            expected.answers,
            [at(23, 7), at(40, 8), at(40, 9), at(40, 10)]
        );
        assert_ne!(at(23, 7), at(40, 7));
        let path = loaded(&scratch, &cell);
        // The run ends by comparing the whole store, so the lookups and `maintain` changed nothing.
        let record = check(&path, &cell, &expected).unwrap();
        let taken: Vec<_> = details::<TakenLookup>(&record, "lookup")
            .into_iter()
            .map(|taken| (taken.seed, taken.distinct, taken.edges, taken.digest))
            .collect();
        let answered = (7..).zip(&expected.answers).map(|(seed, answers)| {
            let digest = format!("{:016x}", answers.found.digest);
            (seed, answers.distinct, answers.found.edges, digest)
        });
        assert_eq!(taken, answered.collect::<Vec<_>>());
        assert_eq!(record.phases.len(), cell.phases.len());
    }

    #[test]
    fn a_measuring_run_waits_for_a_quiet_engine_where_asked_and_before_it_closes() {
        let scratch = Scratch::new("quiet");
        let mut cell = cell(false);
        cell.phases = vec![
            apply(WritePath::Ordinary, 4, 23),
            lookup(Observation::PostBurst, 7),
            Phase::Quiesce {},
            lookup(Observation::NaturallyQuiescent, 8),
            Phase::Maintain {},
            Phase::Quiesce {},
            lookup(Observation::AfterCompaction, 9),
        ];
        let expected = expected(&cell);
        let path = loaded(&scratch, &cell);
        quiesce::steps();
        let mut clock = || Duration::ZERO;
        let record = measure(&path, &cell, &expected, &mut clock).unwrap();
        assert_eq!(
            quiesce::steps(),
            [
                "apply",
                "backlog",
                "apply memory",
                "lookup",
                "quiesce",
                "lookup",
                "maintain",
                "quiesce",
                "lookup",
                "memory",
                "end quiesce",
                "sample open",
                "close",
            ]
        );
        let outcome = match arm::ARM {
            "redb" => "no_background_work",
            _ => "quiet",
        };
        for phase in record.phases.iter().filter(|phase| phase.kind == "quiesce") {
            assert_eq!(
                phase.details,
                serde_json::json!({"interval_ms": 1000, "window_ms": 10_000,
                    "limit_ms": 1_800_000, "outcome": outcome})
            );
            assert!(quiesce::FIGURES
                .iter()
                .all(|name| phase.figures.contains_key(*name)));
        }
        // The backlog is the engine's where it has one, and left out where it has none.
        for name in BACKLOG_FIGURES {
            let figure = &record.phases[0].figures[name];
            match arm::ARM {
                "redb" => assert!(matches!(figure, Figure::Inapplicable { .. }), "{name}"),
                _ => assert!(matches!(figure, Figure::Measured { .. }), "{name}"),
            }
        }
        assert!(record.phases[1].figures.contains_key(GAP_FIGURE));
        assert!([3, 6]
            .iter()
            .all(|&at| !record.phases[at].figures.contains_key(GAP_FIGURE)));
        assert_eq!(record.persist, Some(arm::persist(true)));
        assert_eq!(record.quiescence, Some(arm::quiescence(true)));
        // Without the wait it rests on, the lookup is refused.
        let mut unseen = record.clone();
        unseen.cell["phases"].as_array_mut().unwrap().remove(2);
        unseen.phases.remove(2);
        let refused = unseen.check().unwrap_err();
        assert!(refused.contains("do not make"), "{refused}");
    }

    #[test]
    fn a_warmed_lookup_of_a_store_seen_quiet_states_its_limit() {
        let scratch = Scratch::new("warmed-quiet");
        let mut cell = cell(true);
        cell.phases = vec![
            apply(WritePath::Ordinary, 4, 23),
            Phase::Quiesce {},
            lookup(Observation::NaturallyQuiescent, 7),
        ];
        let expected = expected(&cell);
        let path = loaded(&scratch, &cell);
        let record = check(&path, &cell, &expected).unwrap();
        let limit = record.phases[2].details["limit"].as_str();
        assert_eq!(limit, Some(WARMED_BEFORE_QUIESCENCE));
        let mut unsaid = record.clone();
        unsaid.phases[2].details["limit"] = serde_json::Value::Null;
        assert!(unsaid.check().unwrap_err().contains("states its limit"));
    }

    #[test]
    fn measuring_times_each_lookup_and_reports_the_p99() {
        let scratch = Scratch::new("timed");
        let mut cell = cell(false);
        cell.phases = vec![
            apply(WritePath::Ordinary, 4, 23),
            lookup(Observation::PostBurst, 7),
        ];
        let expected = expected(&cell);
        let path = loaded(&scratch, &cell);
        // The n-th reading is n later than the one before, so what the n-th ends takes n.
        let (mut reading, mut calls) = (0, 0);
        let mut clock = || {
            calls += 1;
            reading += calls;
            Duration::from_nanos(reading)
        };
        let record = measure(&path, &cell, &expected, &mut clock).unwrap();
        // The open, then three commits of 4 edges, the gap, the lookups, then the end: after the last
        // phase, around the wait for a quiet engine, just before the close and just after it.
        // A reading of a real engine that differs from the one before begins the window again, and
        // the wait then reads the clock once more.
        let again: u64 = calls - (2 + 2 * 3 + 1 + 2 * 12 + 2 + 3);
        // redb has no readings to differ.
        assert!(again <= 5 && (arm::ARM != "redb" || again == 0), "{again}");
        // The n-th reading is at n(n+1)/2: the first commit began at the third, the last returned
        // at the eighth, the gap ended at the ninth, the last phase ended at the 34th, the wait
        // ran from the 35th to the 36th and the close took the 38th's step, each later by one for
        // each window begun again. The wait is in the end-to-end span and not in the sampling.
        let at = |n: u64| n * (n + 1) / 2;
        let (waited, closing, closed) = (at(36 + again) - at(35), at(37 + again), at(38 + again));
        let clocks = CLOCK_FIGURES.map(|name| record.figures[name].clone());
        let measured = |value| Figure::Measured { value };
        assert_eq!(
            clocks,
            [
                36 - 6,
                closed - 6,
                closed - closing,
                closing - at(34) - waited
            ]
            .map(measured)
        );
        assert_eq!(record.figures[quiesce::FIGURES[0]], measured(waited));
        // The window is one reading of the clock to the next, on an engine that has one.
        if arm::ARM == "rocksdb" {
            let window = &record.figures[quiesce::FIGURES[1]];
            assert_eq!(*window, measured(36 + again));
        }
        if arm::HAS_ENGINE_LOG {
            let kept = fs::read(path.with_extension("engine-log")).unwrap();
            assert!(!kept.is_empty());
            let hash = super::super::identity::sha256_hex(&kept);
            assert_eq!(record.engine_log_sha256, Some(hash));
        }
        let measured = |value| Figure::Measured { value };
        assert_eq!(record.phases[1].figures[LOOKUP_FIGURE], measured(33));
        assert_eq!(record.phases[1].figures[GAP_FIGURE], measured(9));
        // The commits took 4, 6 and 8.
        let commits = COMMIT_FIGURES.map(|name| record.phases[0].figures[name].clone());
        assert_eq!(commits, [3, 6, 8, 8, 8, 4 + 6 + 8].map(measured));
        assert_eq!(record.figures["peak_resident_bytes"], measured(9216));
        assert_eq!(record.figures["start_cgroup_peak_bytes"], measured(8192));
        assert_eq!(record.figures["start_cgroup_events_oom_kill"], measured(5));
        assert_eq!(
            (
                record.commit_interval.as_deref(),
                record.end_memory_at.as_deref()
            ),
            (Some(COMMIT_INTERVAL), Some(END_MEMORY_AT))
        );
        // The engine is read after the phase's commits too.
        let applied = &record.phases[0];
        for name in ENGINE_FIGURES {
            assert!(applied.figures.contains_key(name), "{name}");
        }
        assert!(applied.pressure.is_some() && record.phases[1].pressure.is_none());
        assert_eq!(record.environment.kernel.as_deref(), Some("6.0"));
        // The counters are read before the store is opened, just before the close and just after
        // it: a run's figures span two steps of the fake and its close's one.
        for (name, step) in [
            ("process_read_bytes", 1 << 30),
            ("process_written_bytes", 2 << 30),
            ("process_cancelled_write_bytes", 3 << 30),
            ("device_read_bytes", 2048 * 512),
            ("device_written_bytes", 4096 * 512),
            ("process_wchar_bytes", 4 << 30),
        ] {
            assert_eq!(record.figures[name], measured(2 * step), "{name}");
            let close = &record.figures[&format!("close_{name}")];
            assert_eq!(*close, measured(step), "{name}");
        }
        assert_eq!(record.figures["applied_edges"], measured(23 - 11));
        assert_eq!(record.byte_window.as_deref(), Some(BYTE_WINDOW));
        assert_eq!(record.byte_notes.as_deref(), Some(BYTE_NOTES));
    }

    #[test]
    fn the_engine_s_bytes_are_its_log_s_and_the_rest_is_by_subtraction() {
        let record = recorded(false, true);
        let value = |name: &str| match record.figures[name] {
            Figure::Measured { value } => Some(value),
            _ => None,
        };
        if arm::ARM == "redb" {
            assert!(disk::ENGINE.iter().all(|name| value(name).is_none()));
            return;
        }
        assert!(value("engine_flushed_bytes") > Some(0));
        assert!(disk::adds_up(&record.figures));
    }

    #[test]
    fn a_store_its_last_open_had_to_recover_is_not_clean() {
        // redb has no log to replay.
        if arm::ARM == "redb" {
            return;
        }
        let cell = cell(false);
        let scratch = Scratch::new("reopened-clean");
        let path = loaded(&scratch, &cell);
        verify(&path, &self::asked(&cell), &expected(&cell)).unwrap();
        engine_log::reopened_clean(&path, 1).unwrap();
        // The log read must be of the open in question, neither an earlier nor a later one.
        for old_logs in [0, 2] {
            let refused = engine_log::reopened_clean(&path, old_logs).unwrap_err();
            assert!(refused.contains("not opened again"), "{refused}");
        }

        // Dropped where `load` closes. The limit of this check: until the store is opened again
        // its log tells of no recovery, and only the count shows that there was no such open.
        let path = scratch.0.join("dropped");
        drop(fill(&path, &cell.settings, cell.input.of_stream().unwrap()).unwrap());
        keep_loaded_with(&path, &cell.settings, cell.input.of_stream().unwrap()).unwrap();
        engine_log::reopened_clean(&path, 0).unwrap();
        assert!(engine_log::reopened_clean(&path, 1).is_err());
        // The next open has the log to replay.
        verify(&path, &self::asked(&cell), &expected(&cell)).unwrap();
        let refused = engine_log::reopened_clean(&path, 1).unwrap_err();
        assert!(refused.contains("not closed"), "{refused}");

        // A log that is cut, or not there, tells nothing.
        let log = path.join("LOG");
        let whole = fs::read_to_string(&log).unwrap();
        fs::write(&log, &whole[..whole.len() / 2]).unwrap();
        let refused = engine_log::reopened_clean(&path, 1).unwrap_err();
        assert!(refused.contains("not whole"), "{refused}");
        fs::remove_file(&log).unwrap();
        assert!(engine_log::reopened_clean(&path, 1).is_err());
    }

    /// Twelve edges applied to a loaded base: the engine's records hold those twelve, as `maintain`
    /// flushed them or, without it, as the close did. `maintain` flushes `meta` by itself first,
    /// as the open flushes its record.
    #[test]
    fn a_run_records_what_each_flush_held_and_how_every_family_was_set() {
        // What the close flushed of `meta` in the run without `maintain`, which comes first.
        let mut meta_rows = 0;
        for maintain in [false, true] {
            let mut cell = cell(false);
            cell.phases = vec![apply(WritePath::Ordinary, 4, 23)];
            if maintain {
                cell.phases.push(Phase::Maintain {});
            }
            let expected = expected(&cell);
            let scratch = Scratch::new(if maintain { "maintained" } else { "closed" });
            let path = loaded(&scratch, &cell);
            let mut clock = || Duration::ZERO;
            let record = measure(&path, &cell, &expected, &mut clock).unwrap();
            // redb keeps no log.
            if arm::ARM == "redb" {
                assert_eq!(record.engine_records, None);
                return;
            }
            let engine = record.engine_records.unwrap();
            let of = |family: &str, cause| {
                let found: Vec<_> = (engine.flushed.iter())
                    .filter(|flushed| flushed.family == family && flushed.cause == cause)
                    .map(|flushed| (&flushed.reason[..], flushed.tables, flushed.entries))
                    .collect();
                found
            };
            let edges = engine.flushed.iter().filter(|f| f.family == "edges");
            let edges: Vec<_> = edges.collect();
            let [held] = edges[..] else {
                panic!("{edges:?}");
            };
            // A key is an edge's 8 bytes and the engine's own 8.
            assert_eq!(held.raw_key_bytes, 12 * 16);
            assert!(held.raw_value_bytes > 0);
            if maintain {
                assert_eq!(
                    of("edges", Cause::Requested),
                    [("Manual Compaction", 1, 12)]
                );
                // The open's one row and then everything the run wrote to `meta`.
                assert_eq!(
                    of("meta", Cause::Requested),
                    [("Manual Flush", 2, 1 + meta_rows)]
                );
                assert_eq!(of("meta", Cause::Close), []);
            } else {
                assert_eq!(of("edges", Cause::Close), [("Manual Flush", 1, 12)]);
                assert_eq!(of("meta", Cause::Requested), [("Manual Flush", 1, 1)]);
                let [("Manual Flush", 1, rows)] = of("meta", Cause::Close)[..] else {
                    panic!("{:?}", of("meta", Cause::Close));
                };
                assert!(rows > 1);
                meta_rows = rows;
                assert_eq!(engine.flush_jobs[&Cause::Close], 1);
            }
            assert_eq!(engine.families.len(), 26);
            for family in &engine.families {
                assert_eq!(family.compaction_style, "kCompactionStyleLevel");
                assert_eq!(family.prefix_extractor, "nullptr");
                assert_eq!(family.compression, "kLZ4Compression");
            }
            let edges = engine.families.iter().find(|family| family.name == "edges");
            let edges = edges.unwrap();
            assert_eq!(edges.bottommost_compression, "kZSTD");
            assert!(!edges.table_compressions.is_empty());
            assert_eq!(engine.max_background_jobs, 2);
        }
    }

    /// The log read is that of the run's one open: another open before it is read is refused.
    #[test]
    fn a_store_opened_again_before_its_log_is_read_is_refused() {
        // redb keeps no log.
        if arm::ARM == "redb" {
            return;
        }
        let cell = cell(false);
        let scratch = Scratch::new("opened-again");
        let path = loaded(&scratch, &cell);
        let sources = Sources {
            wall: &mut steady(),
            clock: &mut || Duration::ZERO,
            pause: &mut pause,
            read: &|_| Err(io::ErrorKind::NotFound.into()),
        };
        let asked = asked_at(&path, &cell);
        let refused = drive(
            &path,
            &asked,
            &expected(&cell),
            &Mode::Check,
            checked(&path, &cell, &expected(&cell)),
            sources,
            &mut || {
                drop(arm::open(&path, &cell.settings)?);
                Ok(())
            },
        );
        let refused = refused.unwrap_err().to_string();
        assert!(refused.contains("rotated"), "{refused}");
    }

    #[test]
    fn what_the_open_flushes_of_the_base_is_held_apart() {
        // redb has no log to replay.
        if arm::ARM == "redb" {
            return;
        }
        let scratch = Scratch::new("recovered");
        // Too little applied to flush before the close.
        let mut cell = cell(false);
        cell.phases = vec![apply(WritePath::Ordinary, 4, 23)];
        let expected = expected(&cell);
        // A base dropped where `load` closes, so that the run's open has its log to replay.
        let path = scratch.0.join("store");
        drop(fill(&path, &cell.settings, cell.input.of_stream().unwrap()).unwrap());
        keep_loaded_with(&path, &cell.settings, cell.input.of_stream().unwrap()).unwrap();
        let mut clock = || Duration::ZERO;
        let record = measure(&path, &cell, &expected, &mut clock).unwrap();
        let measured = |value| Figure::Measured { value };
        // The reopen renamed the run's log; it is the newest of the old ones.
        let old = fs::read_dir(&path)
            .unwrap()
            .map(|entry| entry.unwrap().path());
        let run = old
            .filter(|file| file.to_string_lossy().contains("LOG.old."))
            .max()
            .unwrap();
        let tables = engine_log::tables(&fs::read_to_string(run).unwrap()).unwrap();
        let of = |origin| {
            let tables = tables.iter().filter(move |table| table.origin == origin);
            tables.map(|table| table.bytes).sum::<u64>()
        };
        let recovered = of(Origin::Recovery);
        assert!(recovered > 0);
        let held = &record.figures;
        assert_eq!(held["engine_recovery_flushed_bytes"], measured(recovered));
        assert_eq!(held["engine_flushed_bytes"], measured(of(Origin::Flush)));
        assert!(disk::adds_up(held));

        // A base that `load` closed has nothing to replay, and what the run's own close flushes
        // is the run's, held apart as the close's share.
        let scratch = Scratch::new("closed-base");
        let path = loaded(&scratch, &cell);
        let mut clock = || Duration::ZERO;
        let held = measure(&path, &cell, &expected, &mut clock)
            .unwrap()
            .figures;
        assert_eq!(held["engine_recovery_flushed_bytes"], measured(0));
        let Figure::Measured { value: closed } = held["close_engine_flushed_bytes"] else {
            panic!("{:?}", held["close_engine_flushed_bytes"]);
        };
        let Figure::Measured { value: whole } = held["engine_flushed_bytes"] else {
            panic!("{:?}", held["engine_flushed_bytes"]);
        };
        assert!(0 < closed && closed < whole, "{closed} of {whole}");
    }

    #[test]
    fn a_run_takes_only_the_store_its_base_check_was_made_of_and_only_unused() {
        let mut cell = cell(false);
        cell.phases = vec![Phase::Quiesce {}];
        let expected = expected(&cell);
        let scratch = Scratch::new("seen");
        let path = loaded(&scratch, &cell);
        let run = asked(&cell);
        let made = verify(&path, &run, &expected).unwrap();
        let refused = |check: &BaseCheck| {
            let before = compaction::store_mark(&path).unwrap();
            let said = check_run(&path, &run, &expected, check.clone(), &mut || Ok(()));
            // Refused before the store is opened, which would change its files.
            assert_eq!(compaction::store_mark(&path).unwrap(), before);
            said.unwrap_err().to_string()
        };
        // Put at `path`, in place of the store there, which stays where it was put aside.
        let put = |other: &Path, aside: &str| {
            fs::rename(&path, scratch.0.join(aside)).unwrap();
            fs::rename(other, &path).unwrap();
        };

        // A copy of the verified store, made while it is there, so that it has a root of its own.
        let copy = scratch.0.join("copy");
        super::super::prepared::copy(&path, &copy).unwrap();
        put(&copy, "verified");
        assert_eq!(refused(&made), NOT_THE_STORE);
        fs::rename(&path, &copy).unwrap();
        fs::rename(scratch.0.join("verified"), &path).unwrap();

        // The normal order: the run takes the store the check was made of.
        let record = check_run(&path, &run, &expected, made.clone(), &mut || Ok(())).unwrap();
        assert_eq!(record.base_check, Some(made.clone()));
        // That run applied nothing, and the store is used all the same.
        assert_eq!(refused(&made), STORE_USED);

        // Another store of the same input, verified where it was made.
        let other = scratch.0.join("other");
        load(&other, &cell.settings, &cell.input).unwrap();
        let of_other = verify(&other, &run, &expected).unwrap();
        assert_eq!(refused(&of_other), NOT_THE_STORE);
        put(&other, "used");
        assert_eq!(refused(&made), NOT_THE_STORE);
    }

    #[test]
    fn a_link_is_no_store_to_check_or_run() {
        let mut cell = cell(false);
        cell.phases = vec![Phase::Quiesce {}];
        let expected = expected(&cell);
        let scratch = Scratch::new("linked");
        let path = loaded(&scratch, &cell);
        let run = asked(&cell);
        let made = verify(&path, &run, &expected).unwrap();
        // Refused without an open, which would change the files of the store behind.
        let refused = |behind: &Path| {
            let before = compaction::store_mark(behind).unwrap();
            let checked = verify(&path, &run, &expected).unwrap_err();
            let ran = check_run(&path, &run, &expected, made.clone(), &mut || Ok(()));
            for said in [checked, ran.unwrap_err()] {
                assert!(said.to_string().contains("a link"), "{said}");
            }
            assert_eq!(compaction::store_mark(behind).unwrap(), before);
        };

        // The verified store itself, behind a link where it was.
        let behind = scratch.0.join("behind");
        fs::rename(&path, &behind).unwrap();
        std::os::unix::fs::symlink(&behind, &path).unwrap();
        refused(&behind);
        // Another store behind a link at the same place.
        let other = scratch.0.join("other");
        load(&other, &cell.settings, &cell.input).unwrap();
        fs::remove_file(&path).unwrap();
        std::os::unix::fs::symlink(&other, &path).unwrap();
        refused(&other);

        // And a link among the files of a store that is a folder.
        fs::remove_file(&path).unwrap();
        fs::rename(&behind, &path).unwrap();
        if path.is_dir() {
            std::os::unix::fs::symlink(&other, path.join("linked")).unwrap();
            assert!(StoreSeen::of(&path).is_err());
        }
    }

    #[test]
    fn a_measured_run_too_takes_only_the_verified_store_unused() {
        measured_takes_only_unused(cell(false), "measured-seen");
        // And one that applies nothing.
        let mut still = cell(false);
        still.phases = vec![Phase::Quiesce {}];
        measured_takes_only_unused(still, "measured-seen-still");
    }

    fn measured_takes_only_unused(cell: Cell, name: &str) {
        let expected = expected(&cell);
        let scratch = Scratch::new(name);
        let path = loaded(&scratch, &cell);
        let made = verify(&path, &asked(&cell), &expected).unwrap();
        let measured = |run: &str| {
            let mut asked = asked(&cell);
            keep_beside(&mut asked, &scratch.0.join(run));
            let wall = &mut steady();
            let clock = &mut || Duration::ZERO;
            measure_run(
                &path,
                &asked,
                &expected,
                made.clone(),
                clock,
                &proc,
                wall,
                &mut || Ok(()),
            )
        };
        measured("first").unwrap();
        let before = compaction::store_mark(&path).unwrap();
        assert_eq!(measured("second").unwrap_err().to_string(), STORE_USED);
        assert_eq!(compaction::store_mark(&path).unwrap(), before);
    }

    #[test]
    fn a_run_whose_last_flush_left_writes_behind_is_refused() {
        // redb has no log to replay.
        if arm::ARM == "redb" {
            return;
        }
        let cell = cell(false);
        let expected = expected(&cell);
        let scratch = Scratch::new("left-behind");
        let path = loaded(&scratch, &cell);
        let base_check = seen(&path, &cell, &expected);
        // After the run's close: another open, which commits and is dropped with nothing flushed.
        let mut ended = || {
            let database = arm::open(&path, &cell.settings)?;
            let write = database.begin_write()?;
            write.intern_label("Person")?;
            write.commit()?;
            Ok(())
        };
        let run = asked(&cell);
        let refused = check_run(&path, &run, &expected, base_check, &mut ended).unwrap_err();
        assert!(
            refused.to_string().contains("left writes behind"),
            "{refused}"
        );

        // A log that stops before the open was done tells nothing, and neither does none.
        let log = path.join("LOG");
        let whole = fs::read_to_string(&log).unwrap();
        fs::write(&log, whole.split_once("DB pointer").unwrap().0).unwrap();
        let refused = engine_log::recovered_nothing(&path).unwrap_err();
        assert!(refused.contains("whole open"), "{refused}");
        fs::remove_file(&log).unwrap();
        assert!(engine_log::recovered_nothing(&path).is_err());
    }

    #[test]
    fn the_runner_is_told_of_the_end_before_the_store_is_reopened() {
        let scratch = Scratch::new("handshake");
        let cell = cell(false);
        let expected = expected(&cell);
        let path = loaded(&scratch, &cell);
        // The log files of a RocksDB store; a redb store is one file.
        let logs = || {
            let entries = fs::read_dir(&path).into_iter().flatten();
            let names = entries.map(|entry| entry.unwrap().file_name());
            names
                .filter(|name| name.to_string_lossy().starts_with("LOG"))
                .count()
        };
        let before = logs();
        let samples = AtomicU32::new(0);
        let read = |file: &str| {
            samples.fetch_add(u32::from(file == "/proc/self/io"), Ordering::SeqCst);
            proc(file)
        };
        let sources = Sources {
            wall: &mut steady(),
            clock: &mut || Duration::ZERO,
            pause: &mut pause,
            read: &read,
        };
        let commit = ours();
        let context = Context {
            commit: Some(&commit),
            host: Some(Host {
                machine: "m".into(),
                boot: "b".into(),
                session: "s".into(),
            }),
            filter: None,
            base_check: Some(seen(&path, &cell, &expected)),
        };
        let asked = asked_at(&path, &cell);
        let mut told = 0;
        let mut ended = || {
            told += 1;
            // All three samples are taken, the log is not yet copied, and only the run's own
            // open has set a log aside.
            assert_eq!(samples.load(Ordering::SeqCst), 3);
            let kept = asked.supplied.engine_log.as_ref().unwrap();
            let empty = fs::metadata(kept).map(|kept| kept.len()).ok();
            assert_eq!(empty, arm::HAS_ENGINE_LOG.then_some(0));
            assert_eq!(logs(), before + usize::from(arm::ARM == "rocksdb"));
            Err("no answer".into())
        };
        let mode = measuring(&cell);
        let refused = drive(
            &path, &asked, &expected, &mode, context, sources, &mut ended,
        );
        assert_eq!(refused.unwrap_err().to_string(), "no answer");
        assert_eq!(told, 1);
        assert_eq!(logs(), before + usize::from(arm::ARM == "rocksdb"));
    }

    #[test]
    fn what_the_cgroup_counts_during_the_close_is_in_the_record() {
        let scratch = Scratch::new("close-memory");
        let cell = cell(false);
        let expected = expected(&cell);
        let path = loaded(&scratch, &cell);
        // The third reading of the process's counters is the one after the close.
        let samples = AtomicU32::new(0);
        let read = |file: &str| {
            samples.fetch_add(u32::from(file == "/proc/self/io"), Ordering::SeqCst);
            let closed = samples.load(Ordering::SeqCst) == 3;
            match file {
                "/proc/self/status" if closed => {
                    Ok("VmHWM: 90 kB\nVmRSS: 30 kB\nRssAnon: 10 kB\nRssFile: 20 kB\n".into())
                }
                "/sys/fs/cgroup/a/memory.peak" if closed => Ok("16384\n".into()),
                "/sys/fs/cgroup/a/memory.events" if closed => {
                    Ok("low 1\nhigh 2\nmax 7\noom 4\noom_kill 5\n".into())
                }
                other => proc(other),
            }
        };
        let sources = Sources {
            wall: &mut steady(),
            clock: &mut || Duration::ZERO,
            pause: &mut pause,
            read: &read,
        };
        let commit = ours();
        let context = Context {
            commit: Some(&commit),
            host: Some(Host {
                machine: "m".into(),
                boot: "b".into(),
                session: "s".into(),
            }),
            filter: None,
            base_check: Some(seen(&path, &cell, &expected)),
        };
        let asked = asked_at(&path, &cell);
        let (mode, ended) = (measuring(&cell), &mut || Ok(()));
        let record = drive(&path, &asked, &expected, &mode, context, sources, ended).unwrap();
        let held = [
            ("cgroup_events_max", 7),
            ("cgroup_peak_bytes", 16384),
            ("peak_resident_bytes", 90 * 1024),
            // What the process held is as it was after the last phase.
            ("end_resident_bytes", 3 * 1024),
            ("start_cgroup_events_max", 3),
        ];
        for (name, value) in held {
            assert_eq!(record.figures[name], Figure::Measured { value }, "{name}");
        }
    }

    #[test]
    fn a_wall_clock_set_during_the_close_leaves_its_tables_unmarked() {
        let close = Duration::from_secs(10);
        let judged = |wall| {
            let measured = Figure::Measured { value: 7 };
            let names = ["close_engine_flushed_bytes", "close_engine_compacted_bytes"];
            let mut figures = names
                .iter()
                .map(|name| ((*name).to_owned(), measured.clone()))
                .collect::<Figures>();
            judge_wall(&mut figures, wall, close);
            names.map(|name| figures[name] == measured)
        };
        for wall in [9, 10, 11] {
            assert_eq!(judged(Some(Duration::from_secs(wall))), [true; 2], "{wall}");
        }
        for wall in [None, Some(8), Some(12)] {
            assert_eq!(
                judged(wall.map(Duration::from_secs)),
                [false; 2],
                "{wall:?}"
            );
        }
    }

    #[test]
    fn only_the_word_to_go_on_lets_a_run_go_on() {
        let mut said = Vec::new();
        exchange(&mut said, &mut "continue\n".as_bytes()).unwrap();
        assert_eq!(said, b"ended\n");
        for answer in ["", "continue", "stop\n", "continue \n"] {
            let answered = exchange(&mut Vec::new(), &mut answer.as_bytes());
            assert!(answered.is_err(), "{answer:?}");
        }
    }

    #[test]
    fn a_run_without_disk_waits_leaves_the_device_to_its_runner() {
        let scratch = Scratch::new("no-waits");
        let mut cell = cell(false);
        cell.disk_waits = false;
        let expected = expected(&cell);
        let path = loaded(&scratch, &cell);
        let filter = Filter {
            installed: true,
            launcher_sha256: Some("1".repeat(64)),
        };
        let proofs = serde_json::json!([{
            "arm": "arm", "binary_sha256": "0".repeat(64),
            "launcher_sha256": "1".repeat(64), "machine": "m"
        }]);
        let mode = authorised(&asked(&cell), &filter, Some(&proofs.to_string()));
        let sources = Sources {
            wall: &mut steady(),
            clock: &mut || Duration::ZERO,
            pause: &mut pause,
            read: &proc,
        };
        let commit = ours();
        let context = Context {
            commit: Some(&commit),
            host: Some(Host {
                machine: "m".into(),
                boot: "b".into(),
                session: "s".into(),
            }),
            filter: None,
            base_check: Some(seen(&path, &cell, &expected)),
        };
        let mut asked = asked_at(&path, &cell);
        asked.runs = 3;
        let ended = &mut || Ok(());
        let record = drive(&path, &asked, &expected, &mode, context, sources, ended).unwrap();
        assert_eq!(record.runs, 3);
        // No commit of this run is said to be durable when it returned.
        assert_eq!(record.persist, Some(arm::persist(false)));
        assert_eq!(record.quiescence, Some(arm::quiescence(false)));
        for name in disk::DEVICE {
            let figure = &record.figures[name];
            assert!(matches!(figure, Figure::Inapplicable { .. }), "{name}");
        }
        let written = &record.figures["process_written_bytes"];
        assert!(matches!(written, Figure::Measured { .. }));
    }

    #[test]
    fn only_a_wall_clock_that_was_set_takes_the_close_s_tables_from_a_run() {
        if !arm::HAS_ENGINE_LOG {
            return;
        }
        let cell = cell(false);
        let expected = expected(&cell);
        // The seconds from one reading of the monotonic clock to the next, which the close takes
        // one of, the seconds the wall clock moves over the close, and whether the two agree.
        for (name, step, moved, agrees) in [
            ("slow", 60, 60_i64, true),
            ("set-on", 0, 3_600, false),
            ("set-back", 0, -3_600, false),
            ("slow-and-set", 60, 3_660, false),
        ] {
            let scratch = Scratch::new(name);
            let path = loaded(&scratch, &cell);
            let mut readings = 0;
            let mut clock = || {
                readings += 1;
                Duration::from_secs(step * readings)
            };
            let start = SystemTime::now();
            let mut wall_readings = 0;
            let mut wall = || {
                wall_readings += 1;
                let span = Duration::from_secs(moved.unsigned_abs());
                match wall_readings {
                    1 => start,
                    _ if moved < 0 => start - span,
                    _ => start + span,
                }
            };
            // The run stands either way: only the telling of the close's tables is at stake.
            let record = measure_by(&path, &cell, &expected, &mut clock, &mut wall).unwrap();
            assert_eq!(wall_readings, 2, "{name}");
            let figure = &record.figures["close_engine_flushed_bytes"];
            let told = matches!(figure, Figure::Measured { .. });
            assert_eq!(told, agrees, "{name}: {figure:?}");
        }
    }

    #[test]
    fn a_log_that_holds_more_than_the_process_wrote_refuses_the_record() {
        // redb has no log to hold anything.
        if arm::ARM == "redb" {
            return;
        }
        let scratch = Scratch::new("unwritten");
        let cell = with_lookups(false);
        let expected = expected(&cell);
        let path = loaded(&scratch, &cell);
        let still = |file: &str| match file {
            "/proc/self/io" => {
                Ok("wchar: 0\nread_bytes: 0\nwrite_bytes: 0\ncancelled_write_bytes: 0\n".into())
            }
            other => proc(other),
        };
        let sources = Sources {
            wall: &mut steady(),
            clock: &mut || Duration::ZERO,
            pause: &mut pause,
            read: &still,
        };
        let commit = ours();
        let context = Context {
            commit: Some(&commit),
            host: Some(Host {
                machine: "m".into(),
                boot: "b".into(),
                session: "s".into(),
            }),
            filter: None,
            base_check: Some(seen(&path, &cell, &expected)),
        };
        let mode = measuring(&cell);
        let asked = asked_at(&path, &cell);
        let ended = &mut || Ok(());
        let refused = drive(&path, &asked, &expected, &mode, context, sources, ended);
        let refused = refused.unwrap_err().to_string();
        assert!(
            refused.contains("more than the 0 the process passed"),
            "{refused}"
        );
    }

    pub(in crate::paired) fn measuring(cell: &Cell) -> Mode {
        authorised(&asked(cell), &unfiltered(), None)
    }

    fn authorised(run: &Run, filter: &Filter, proofs: Option<&str>) -> Mode {
        let go = serde_json::json!({
            "scope": "test", "repetitions": 1,
            "cells": [run.cell],
            "binary_sha256": {"arm": "0".repeat(64)},
            "expected_minutes": 1, "disk_bytes": 1, "stop_conditions": ["any"]
        });
        let authorised = super::super::authorise(&go.to_string(), run, "arm", filter, "m", proofs);
        Mode::Measure(authorised.unwrap())
    }

    type Read<'a> = &'a (dyn Fn(&str) -> io::Result<String> + Sync);

    #[test]
    fn a_measuring_run_that_could_make_no_record_writes_nothing() {
        let scratch = Scratch::new("unrecordable");
        let cell = cell(false);
        let expected = expected(&cell);
        let path = loaded(&scratch, &cell);
        let (ours, other) = (ours(), "c".repeat(40));
        let none = |_: &str| Err(io::ErrorKind::NotFound.into());
        let no_kernel = |path: &str| match path {
            "/proc/sys/kernel/osrelease" => Ok("\n".into()),
            other => proc(other),
        };
        let without = |missing: &'static str| {
            move |path: &str| match path.ends_with(missing) {
                true => Err(io::ErrorKind::NotFound.into()),
                false => proc(path),
            }
        };
        let (no_residency, no_peak) = (without("memory.stat"), without("memory.peak"));
        let (no_io, no_devices) = (without("self/io"), without("diskstats"));
        // A program built from another commit, a host that gives no kernel release at all or a
        // blank one, and one that lacks a figure read after the open or at the end.
        let cases: [(&String, Read<'_>, &str); 7] = [
            (&other, &proc, "arm's commit"),
            (&ours, &none, "kernel release"),
            (&ours, &no_kernel, "kernel release"),
            (&ours, &no_residency, "cgroup_file_bytes"),
            (&ours, &no_peak, "cgroup_peak_bytes"),
            (&ours, &no_io, "/proc/self/io"),
            (&ours, &no_devices, "/proc/diskstats"),
        ];
        for (commit, read, reason) in cases {
            let sources = Sources {
                wall: &mut steady(),
                clock: &mut || Duration::ZERO,
                pause: &mut pause,
                read,
            };
            let context = Context {
                commit: Some(commit),
                base_check: Some(seen(&path, &cell, &expected)),
                ..Context::default()
            };
            let mode = measuring(&cell);
            let asked = asked_at(&path, &cell);
            let ended = &mut || Ok(());
            let refused = drive(&path, &asked, &expected, &mode, context, sources, ended);
            let refused = refused.unwrap_err().to_string();
            assert!(refused.contains(reason), "{refused}");
            verify(&path, &self::asked(&cell), &expected).unwrap();
        }
        // A record needs a new place outside the store, and a result at least one run.
        let record_at = |name: PathBuf| {
            let mut run = asked_at(&path, &cell);
            run.supplied.record = Some(name.to_str().unwrap().into());
            run
        };
        let (published, unfinished) = (scratch.0.join("published"), scratch.0.join("unfinished"));
        fs::write(&published, "kept before").unwrap();
        fs::write(scratch.0.join("unfinished.part"), "kept before").unwrap();
        let mut unnamed = asked_at(&path, &cell);
        unnamed.supplied.record = None;
        let mut behind_none = asked_at(&path, &cell);
        behind_none.runs = 0;
        let mut cases = vec![
            (unnamed, "nowhere to publish"),
            (record_at(published), "published: exists"),
            (record_at(unfinished), "unfinished.part: exists"),
            (behind_none, "no run stands"),
        ];
        // An engine with a log needs somewhere new to keep it.
        if arm::HAS_ENGINE_LOG {
            cases.push((record_at(path.join("record")), "inside the store"));
            let taken = asked_at(&path, &cell);
            let kept = taken.supplied.engine_log.clone().unwrap();
            let mut without = asked_at(&path, &cell);
            without.supplied.engine_log = None;
            cases.push((without, "nowhere to keep"));
            cases.push((record_at(kept.clone().into()), "engine-log: exists"));
            cases.push((taken, "File exists"));
        }
        for (asked, reason) in cases {
            // A case before this one may have made the log's file.
            if let Some(kept) = &asked.supplied.engine_log {
                let _ = fs::remove_file(kept);
                if reason == "File exists" {
                    fs::write(kept, "kept before").unwrap();
                }
            }
            let sources = Sources {
                wall: &mut steady(),
                clock: &mut || Duration::ZERO,
                pause: &mut pause,
                read: &proc,
            };
            let context = Context {
                commit: Some(&ours),
                base_check: Some(seen(&path, &cell, &expected)),
                ..Context::default()
            };
            let mode = measuring(&cell);
            let ended = &mut || Ok(());
            let refused = drive(&path, &asked, &expected, &mode, context, sources, ended);
            let refused = refused.unwrap_err().to_string();
            assert!(refused.contains(reason), "{refused}");
            verify(&path, &self::asked(&cell), &expected).unwrap();
        }
    }

    /// RocksDB sets the information log aside at every open, so the number set aside tells which
    /// open a reading was taken under.
    #[test]
    fn the_end_memory_is_read_before_the_store_is_reopened() {
        if arm::ARM != "rocksdb" {
            return;
        }
        let scratch = Scratch::new("order");
        let cell = cell(false);
        let expected = expected(&cell);
        let path = loaded(&scratch, &cell);
        let set_aside = || {
            let names = std::fs::read_dir(&path).unwrap();
            let names = names.map(|entry| entry.unwrap().file_name());
            names
                .filter(|name| name.to_string_lossy().starts_with("LOG.old"))
                .count()
        };
        let before = set_aside();
        let read_under = AtomicU32::new(0);
        let sources = Sources {
            wall: &mut steady(),
            clock: &mut || Duration::ZERO,
            pause: &mut pause,
            read: &|source| {
                if source.ends_with("memory.peak") {
                    read_under.store(set_aside() as u32, Ordering::Relaxed);
                }
                proc(source)
            },
        };
        let commit = ours();
        let context = Context {
            commit: Some(&commit),
            host: Some(Host {
                machine: "m".into(),
                boot: "b".into(),
                session: "s".into(),
            }),
            filter: None,
            base_check: Some(seen(&path, &cell, &expected)),
        };
        let mode = measuring(&cell);
        let asked = asked_at(&path, &cell);
        let ended = &mut || Ok(());
        drive(&path, &asked, &expected, &mode, context, sources, ended).unwrap();
        // The measured open set one log aside, and the reopen after the reading another.
        let read_under = read_under.load(Ordering::Relaxed) as usize;
        assert_eq!((read_under, set_aside()), (before + 1, before + 2));
    }

    #[test]
    fn a_warmed_run_takes_no_post_burst_lookups() {
        let scratch = Scratch::new("warmed");
        let cell = with_lookups(true);
        let expected = expected(&cell);
        let path = loaded(&scratch, &cell);
        let mut calls = 0;
        let mut clock = || {
            calls += 1;
            Duration::from_nanos(calls)
        };
        let record = measure(&path, &cell, &expected, &mut clock).unwrap();
        let lookups: Vec<_> = record
            .phases
            .iter()
            .filter(|phase| phase.kind == "lookup")
            .map(|phase| {
                let limit = phase.details["limit"].as_str();
                (
                    phase.details["skipped"].as_str(),
                    limit,
                    phase.figures.len(),
                )
            })
            .collect();
        let skipped = (Some("warmed"), None, 0);
        let limited = (None, Some(WARMED_AFTER_COMPACTION), 1);
        assert_eq!(lookups, [skipped, skipped, limited, limited]);
        // Two readings around the open, two for each of the six commits and two for each lookup
        // after compaction: none for the lookups that were not taken. Two around each of the two
        // waits for a quiet engine.
        // A window begun again in either wait reads the clock once more: far fewer readings than
        // one lookup sample that should not have been taken.
        let again = calls - (2 + 2 * 6 + 2 * 2 * 12 + 2 * 2 + 3);
        assert!(again <= 10 && (arm::ARM != "redb" || again == 0), "{again}");
    }

    #[test]
    fn a_wrong_answer_or_a_lookup_in_the_wrong_place_is_refused() {
        let scratch = Scratch::new("answers");
        let cell = with_lookups(false);
        let path = loaded(&scratch, &cell);
        let mut wrong = expected(&cell);
        wrong.answers[2].found.digest ^= 1;
        let refused = check(&path, &cell, &wrong).unwrap_err().to_string();
        assert!(refused.contains("expected answers"), "{refused}");

        let ingest = apply(WritePath::Ingest, 6, 40);
        let post = |seed| lookup(Observation::PostBurst, seed);
        let after = |seed| lookup(Observation::AfterCompaction, seed);
        let natural = |seed| lookup(Observation::NaturallyQuiescent, seed);
        let (maintain, quiet) = (Phase::Maintain {}, Phase::Quiesce {});
        // The base already holds 11 edges: this writes nothing.
        let empty = apply(WritePath::Ingest, 6, 11);
        for phases in [
            vec![post(1)],
            vec![after(1)],
            vec![empty.clone(), post(1)],
            vec![ingest.clone(), after(1)],
            vec![maintain.clone(), post(1)],
            vec![maintain.clone(), quiet.clone(), ingest.clone(), after(1)],
            // `maintain` alone does not show a quiet engine, nor does a wait before it.
            vec![maintain.clone(), after(1)],
            vec![quiet.clone(), maintain.clone(), after(1)],
            vec![quiet.clone(), after(1)],
            vec![natural(1)],
            vec![ingest.clone(), natural(1)],
            vec![quiet.clone(), ingest.clone(), natural(1)],
            vec![maintain.clone(), quiet.clone(), natural(1)],
            vec![ingest.clone(), quiet.clone(), post(1)],
            // Not directly after the write: another lookup, or an empty phase, is between.
            vec![ingest.clone(), post(1), post(2)],
            vec![ingest.clone(), apply(WritePath::Ingest, 6, 40), post(1)],
        ] {
            let refused = expect(&cell.input, &phases).unwrap_err().to_string();
            assert!(refused.contains("observation"), "{phases:?}: {refused}");
        }
        for phases in [
            vec![
                ingest.clone(),
                post(1),
                maintain.clone(),
                quiet.clone(),
                after(1),
            ],
            vec![maintain.clone(), quiet.clone(), after(1), after(1)],
        ] {
            let refused = expect(&cell.input, &phases).unwrap_err().to_string();
            assert!(refused.contains("one seed"), "{phases:?}: {refused}");
        }
        // What writes nothing leaves a store compacted and quiet.
        for phases in [
            vec![maintain.clone(), quiet.clone(), empty.clone(), after(1)],
            vec![ingest.clone(), quiet.clone(), natural(1)],
            vec![quiet.clone(), natural(1)],
        ] {
            assert!(expect(&cell.input, &phases).is_ok(), "{phases:?}");
        }
    }

    #[test]
    fn a_node_with_a_label_or_a_property_is_refused() {
        for labelled in [true, false] {
            let scratch = Scratch::new(if labelled { "label" } else { "property" });
            let path = scratch.0.join("store");
            let database = arm::create(&path, &Requested::defaults(32 << 20)).unwrap();
            intern_names(&database).unwrap();
            let write = database.begin_write().unwrap();
            let (labels, props) = if labelled {
                (vec![write.intern_label("Person").unwrap()], PropMap::new())
            } else {
                (Vec::new(), PropMap::from([(PropKeyId(0), Value::Int(1))]))
            };
            write.create_node(labels, props).unwrap();
            write.commit().unwrap();
            let refused = observe_state(&database, 1).unwrap_err().to_string();
            assert_eq!(refused, "node 0 has a label or a property");
            // And a node more than the stream has is no part of it.
            assert!(observe_state(&database, 0).is_err());
        }
    }

    #[test]
    fn the_tenths_split_a_phase_by_commits_and_add_up_to_its_span() {
        let nanos = Duration::from_nanos;
        // The k-th commit has k edges and returns at k squared.
        let returns = |n: u64| (1..=n).map(|k| (k, nanos(k * k))).collect::<Vec<_>>();
        let values = |n: u64| {
            let figures = tenths(Some(nanos(0)), &returns(n)).unwrap();
            record::TENTHS.map(|name| match &figures[name] {
                Figure::Measured { value } => Some(*value),
                _ => None,
            })
        };
        let ten = values(10);
        assert_eq!(ten[..4], [Some(1), Some(1), Some(2), Some(3)]);
        assert_eq!(ten[18..], [Some(10), Some(19)]);
        // 23 commits: the tenths end at commits 2, 4, 6, 9, 11, 13, 16, 18, 20 and 23.
        let split = values(23);
        assert_eq!(split[..2], [Some(3), Some(4)]);
        assert_eq!(split[6..8], [Some(24), Some(45)]);
        assert_eq!(split[18..], [Some(66), Some(129)]);
        assert_eq!(values(9), [None; 20]);
    }

    thread_local! {
        static ROOM: std::cell::Cell<Option<usize>> = const { std::cell::Cell::new(None) };
    }

    /// Leaves a commit no more of the governed memory than `ROOM` says, while what is returned is
    /// held.
    pub(super) fn squeeze(database: &Database) -> Outcome<Option<grax_core::Reservation>> {
        let Some(room) = ROOM.get() else {
            return Ok(None);
        };
        let governor = database.governor();
        let held = governor.cap() - governor.in_use() - room;
        Ok(Some(
            governor.try_reserve(grax_core::MemoryOwner::Query, held)?,
        ))
    }

    #[test]
    fn a_commit_and_each_lookup_lie_inside_their_timed_spans() {
        let scratch = Scratch::new("spans");
        let mut cell = cell(false);
        cell.phases = vec![
            apply(WritePath::Ordinary, 12, 23),
            lookup(Observation::PostBurst, 2),
        ];
        let expected = expected(&cell);
        let path = loaded(&scratch, &cell);
        latency::noted();
        measure(&path, &cell, &expected, &mut || Duration::ZERO).unwrap();
        let commit = ["clock", "committed", "clock"];
        let looked_up = ["clock", "looked up", "clock"];
        // The one commit, then each of the sample's twelve lookups on its own.
        let all = [vec![commit], vec![looked_up; 12]].concat().concat();
        assert_eq!(latency::noted(), all);
    }

    /// Both write paths leave the same rows. What tells them apart is the engine's own charge: a
    /// bulk ingest alone holds 64 more governed bytes for each counter it keeps until its end.
    #[test]
    fn each_cell_writes_by_the_path_it_names() {
        // Whether a cell's run fits in `room`, and what it noted on the way.
        let run = |phases: &[Phase], room| {
            let scratch = Scratch::new("path");
            let mut cell = cell(false);
            cell.phases = phases.to_vec();
            let expected = expected(&cell);
            let path = loaded(&scratch, &cell);
            latency::noted();
            ROOM.set(Some(room));
            let run = check(&path, &cell, &expected);
            ROOM.set(None);
            let fitted = match run {
                Ok(_) => true,
                Err(refused) => {
                    let refused = refused.to_string();
                    assert!(refused.contains("memory"), "{refused}");
                    false
                }
            };
            (fitted, latency::noted())
        };
        let fits = |write_path, room| run(&[apply(write_path, 12, 23)], room).0;
        // The least room, which is none where a write's bytes are counted and not reserved.
        let least = |fits: &dyn Fn(usize) -> bool| {
            let (mut short, mut enough) = (0, 1 << 20);
            while enough - short > 1 {
                let room = (short + enough) / 2;
                match fits(room) {
                    true => enough = room,
                    false => short = room,
                }
            }
            if fits(short) {
                short
            } else {
                enough
            }
        };
        // The counters of the twelve edges: by node, direction and type, and by type.
        let stream = cell(false).input.of_stream().unwrap().stream().unwrap();
        let mut counters = BTreeSet::new();
        for id in 11..23 {
            let edge = stream.edge(id).unwrap();
            counters.insert((Some(edge.src), 0, edge.relation));
            counters.insert((Some(edge.dst), 1, edge.relation));
            counters.insert((None, 0, edge.relation));
        }
        let more = 64 * counters.len();
        let enough = least(&|room| fits(WritePath::Ordinary, room));
        assert!(!fits(WritePath::Ingest, enough));
        assert!(!fits(WritePath::Ingest, enough + more - 1));
        assert!(fits(WritePath::Ingest, enough + more));
        // Each phase goes by its own path, not by the one before it: in room for both phases by
        // the ordinary path, an ingest after an ordinary phase is refused, and only the ingest.
        let ordinary = apply(WritePath::Ordinary, 12, 23);
        let both = [ordinary.clone(), apply(WritePath::Ordinary, 12, 35)];
        let room = least(&|room| run(&both, room).0);
        let mixed = [ordinary, apply(WritePath::Ingest, 12, 35)];
        assert_eq!(run(&mixed, room), (false, vec!["committed"]));
    }
}
