//! The driver core: a base store made from the generated stream, the phases that write more of it
//! through either write path, and what the store must hold after each, computed from the input
//! alone by a process that opens no store.

use std::{
    collections::BTreeSet,
    io::{BufRead, Write},
    ops::Range,
    path::Path,
    time::Duration,
    time::{SystemTime, UNIX_EPOCH},
};

use grax_core::{EdgeId, NodeId, PropKeyId, PropMap, RelTypeId, Value};
use grax_storage::Database;
use serde::{Deserialize, Serialize};

use super::{
    disk, engine_log, engine_records,
    fixture::Order,
    fixture_run::{self, Admitted, FixtureInput},
    fixture_store,
    gate::{Mode, Run},
    identity::Host,
    latency::Histogram,
    lookup::{check_sample, expected_answers, read_sample, Answers, Observation, Since},
    memory,
    observe::{open_observed, Sources},
    quiesce::{self, RULE},
    read_phase::{self, Planned},
    record::publishable,
    record::CLOCK_FIGURES,
    record::{
        measured_identity, require_figures, ApplyDetails, Build, Environment, Figure, Figures,
        Filter, MaintainDetails, PhaseRecord, QuiesceDetails, Record, RunMode, SkippedLookup,
        TakenLookup, GAP_FIGURE, LOOKUP_FIGURE, RUN_FIGURES,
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

/// The commits a store holds beyond the stream's own: the one that interns the names.
pub(super) const DRIVER_COMMITS: u64 = 1;
/// Interned in this order, so that a key's id is its place here.
const PROPERTY_KEYS: [&str; 4] = ["weight", "category", "ordering", "characters"];

/// What a run's store holds: the generated stream, or the fixture.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum Source {
    Stream(Input),
    Fixture(FixtureInput),
}

impl Source {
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
    /// `tuning` or `holdout`.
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
    pub(super) fn stream(&self) -> Outcome<Stream> {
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
    Ok(Expected {
        input: source.clone(),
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
    mut timed: Option<(&mut dyn FnMut() -> Duration, &mut Histogram)>,
) -> Outcome<Committed> {
    let count = edges.len() as u64;
    let start = timed.as_mut().map(|(clock, _)| clock());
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
    let mut span = None;
    if let (Some((clock, histogram)), Some(start)) = (timed, start) {
        let end = clock();
        histogram.record(since(start, end)?)?;
        span = Some((start, end));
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

/// The parts of `range` in runs of `size`.
pub(super) fn runs(range: Range<u64>, size: u64) -> impl Iterator<Item = Range<u64>> {
    let end = range.end;
    std::iter::successors(Some(range.start), move |from| from.checked_add(size))
        .take_while(move |from| *from < end)
        .map(move |from| from..end.min(from.saturating_add(size)))
}

/// Makes the base store at `path`, which must not exist, closed with nothing left unflushed.
pub fn load(path: &Path, settings: &Requested, input: &Source) -> Outcome<()> {
    let database = fill(path, settings, input.of_stream()?)?;
    Ok(arm::close(database, arm::CLOSE_LIMIT)?)
}

/// The base store, still open.
fn fill(path: &Path, settings: &Requested, input: &Input) -> Outcome<Database> {
    let stream = input.stream()?;
    // Refuses a grouping of nothing and a base longer than the stream before a store is made.
    input.loaded(&stream)?;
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

fn observed(database: &Database, nodes: u64) -> Outcome<Base> {
    Ok(Base {
        state: observe_state(database, nodes)?,
        commits: stream_commits(database.commit_seq()?)?,
    })
}

/// The commits of the stream, from a store's sequence number.
fn stream_commits(sequence: u64) -> Outcome<u64> {
    Ok(sequence
        .checked_sub(DRIVER_COMMITS)
        .ok_or("the store was not loaded by this driver")?)
}

/// Checks a base store against the input. It reads the whole store, so it belongs before the
/// caches are dropped and before the process that is measured.
pub fn verify(path: &Path, settings: &Requested, expected: &Expected) -> Outcome<()> {
    let nodes = expected.input.of_stream()?.stream()?.nodes();
    let database = arm::open(path, settings)?;
    expected.base()?.check(observed(&database, nodes)?)?;
    Ok(())
}

/// What the process that runs knows of itself, beside its run file.
#[derive(Debug, Default)]
pub struct Context<'a> {
    /// The commit the program was built from.
    pub commit: Option<&'a str>,
    pub host: Option<Host>,
    pub filter: Option<Filter>,
}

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
const SERIES_NOTE: &str = ". This run wrote a memory scenario's samples to a side file, so its \
     write bytes hold that file's too";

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
    let cell = &run.cell;
    if expected.input != cell.input || expected.phases != cell.phases {
        return Err("the expectations were made for another input or phase list".into());
    }
    if run.runs == 0 {
        return Err("no run stands behind the result".into());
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
        Source::Stream(input) => Held::Stream(input.stream()?),
        Source::Fixture(input) => {
            let admitted = fixture_run::admit(path, run, input, mode)?;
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
        read: sources.read,
        pause: &mut *sources.pause,
    };
    let mut opened = open_observed(path, &cell.settings, mode, opening)?;
    // Only the count: reading the rows here would fill the caches the run is about to use.
    let commits = match &held {
        Held::Stream(_) => {
            let commits = stream_commits(opened.commit_seq()?)?;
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
    let mut database = opened.hand_over();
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
    for phase in &cell.phases {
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
                let mut grouping = 0;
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
                    }
                    commits = match &held {
                        Held::Stream(_) => made.sequence - DRIVER_COMMITS,
                        Held::Fixture(_) => made.sequence,
                    };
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
                arm::maintain(&mut database)?;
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
                let mut record = admitted.read(&database, phase, planned, cell.warm, clock)?;
                if let Some(gap) = gap {
                    record.figures.insert(GAP_FIGURE.into(), nanos(gap));
                }
                phases.push(record);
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
                                &mut database,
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
            let mark = SystemTime::now();
            Some((before, mark, stopped, (sources.clock)()))
        }
        _ => None,
    };
    quiesce::step("close");
    arm::close(database, arm::CLOSE_LIMIT)?;
    // The end of the run's bytes: closed, and not yet reopened.
    if let (Some(started), Some((before, mark, stopped, closing))) = (started, closing) {
        let closed = (sources.clock)();
        let wall = SystemTime::now().duration_since(mark).ok();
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
    let (end, fixture_end) = match &held {
        Held::Stream(stream) => {
            let found = observed(&database, stream.nodes())?;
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
        figures,
        commit_interval: (run_mode == RunMode::Measure).then(|| COMMIT_INTERVAL.into()),
        end_memory_at: (run_mode == RunMode::Measure).then(|| END_MEMORY_AT.into()),
        pressure,
        byte_window: (run_mode == RunMode::Measure).then(|| BYTE_WINDOW.into()),
        byte_notes: (run_mode == RunMode::Measure).then(|| {
            let sampled = cell
                .phases
                .iter()
                .any(|phase| matches!(phase, Phase::Memory(_)));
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
        time::Duration,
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

    fn apply(write_path: WritePath, edges_per_commit: u64, end: u64) -> Phase {
        Phase::Apply {
            write_path,
            edges_per_commit,
            end,
        }
    }

    fn cell(warm: bool) -> Cell {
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
    fn expected(cell: &Cell) -> Expected {
        let made = expect(&cell.input, &cell.phases).unwrap();
        serde_json::from_str(&serde_json::to_string(&made).unwrap()).unwrap()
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
                launcher: None,
                engine_log: None,
                record: None,
                ..Supplied::default()
            },
        }
    }

    /// The commit of this build's arm.
    fn ours() -> String {
        if arm::ARM == "redb" { "a" } else { "b" }.repeat(40)
    }

    fn check(path: &Path, cell: &Cell, expected: &Expected) -> Outcome<Record> {
        check_run(path, &asked(cell), expected, &mut || Ok(()))
    }

    pub(in crate::paired) fn check_run(
        path: &Path,
        run: &Run,
        expected: &Expected,
        ended: &mut dyn FnMut() -> Outcome<()>,
    ) -> Outcome<Record> {
        let sources = Sources {
            clock: &mut || Duration::ZERO,
            pause: &mut pause,
            read: &|_| Err(io::ErrorKind::NotFound.into()),
        };
        let context = Context::default();
        drive(path, run, expected, &Mode::Check, context, sources, ended)
    }

    /// The run of `cell` on the store at `path`, with a place beside it for the engine's log.
    fn asked_at(path: &Path, cell: &Cell) -> Run {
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

    /// A measuring run with the given clock.
    pub(in crate::paired) fn measure(
        path: &Path,
        cell: &Cell,
        expected: &Expected,
        clock: &mut dyn FnMut() -> Duration,
    ) -> Outcome<Record> {
        let run = asked_at(path, cell);
        measure_run(path, &run, expected, clock, &proc, &mut || Ok(()))
    }

    /// The measuring run under a go-ahead for it, with this host.
    pub(in crate::paired) fn measure_run(
        path: &Path,
        run: &Run,
        expected: &Expected,
        clock: &mut dyn FnMut() -> Duration,
        read: &(dyn Fn(&str) -> io::Result<String> + Sync),
        ended: &mut dyn FnMut() -> Outcome<()>,
    ) -> Outcome<Record> {
        let sources = Sources {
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

    fn loaded(scratch: &Scratch, cell: &Cell) -> std::path::PathBuf {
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
        verify(&path, &cell.settings, &expected).unwrap();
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
        assert!(verify(&path, &cell.settings, &expected).is_err());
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
        verify(&path, &cell.settings, &expected).unwrap();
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
        verify(&path, &cell.settings, &expected(&cell)).unwrap();
        let mut wrong = expected(&cell);
        wrong.after[1].at.state.rows ^= 1;
        assert!(check(&path, &cell, &wrong).is_err());
        // Another payload shape: the same counts and other rows.
        let mut other = cell.clone();
        other.input.stream_mut().payload = Payload::OneProperty;
        assert!(verify(&path, &cell.settings, &expected(&other)).is_err());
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
        verify(&path, &cell.settings, &expected(&cell)).unwrap();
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
        engine_log::reopened_clean(&path, 0).unwrap();
        assert!(engine_log::reopened_clean(&path, 1).is_err());
        // The next open has the log to replay.
        verify(&path, &cell.settings, &expected(&cell)).unwrap();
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
            Context::default(),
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
    fn a_close_the_wall_clock_does_not_bear_out_has_no_tables_of_its_own() {
        if !arm::HAS_ENGINE_LOG {
            return;
        }
        let scratch = Scratch::new("stepped");
        let cell = cell(false);
        let expected = expected(&cell);
        let path = loaded(&scratch, &cell);
        // Each reading is a minute after the one before, so the close seems to take one.
        let mut minutes = 0;
        let mut clock = || {
            minutes += 1;
            Duration::from_secs(60 * minutes)
        };
        let record = measure(&path, &cell, &expected, &mut clock).unwrap();
        let figure = &record.figures["close_engine_flushed_bytes"];
        assert!(matches!(figure, Figure::Inapplicable { .. }), "{figure:?}");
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
                clock: &mut || Duration::ZERO,
                pause: &mut pause,
                read,
            };
            let context = Context {
                commit: Some(commit),
                ..Context::default()
            };
            let mode = measuring(&cell);
            let asked = asked_at(&path, &cell);
            let ended = &mut || Ok(());
            let refused = drive(&path, &asked, &expected, &mode, context, sources, ended);
            let refused = refused.unwrap_err().to_string();
            assert!(refused.contains(reason), "{refused}");
            verify(&path, &cell.settings, &expected).unwrap();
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
                clock: &mut || Duration::ZERO,
                pause: &mut pause,
                read: &proc,
            };
            let context = Context {
                commit: Some(&ours),
                ..Context::default()
            };
            let mode = measuring(&cell);
            let ended = &mut || Ok(());
            let refused = drive(&path, &asked, &expected, &mode, context, sources, ended);
            let refused = refused.unwrap_err().to_string();
            assert!(refused.contains(reason), "{refused}");
            verify(&path, &cell.settings, &expected).unwrap();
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
}
