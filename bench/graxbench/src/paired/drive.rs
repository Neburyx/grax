//! The driver core: a base store made from the generated stream, the phases that write more of it
//! through either write path, and what the store must hold after each, computed from the input
//! alone by a process that opens no store.

use std::{collections::BTreeSet, ops::Range, path::Path, time::Duration};

use grax_core::{EdgeId, NodeId, PropKeyId, PropMap, RelTypeId, Value};
use grax_storage::Database;
use serde::{Deserialize, Serialize};

use super::{
    gate::{Mode, Run},
    identity::Host,
    lookup::{check_sample, expected_answers, read_sample, Answers, Observation},
    observe::{open_observed, Sources},
    record::{
        measured_identity, require_figures, ApplyDetails, Build, Environment, Figure, Figures,
        Filter, MaintainDetails, PhaseRecord, Record, RunMode, SkippedLookup, TakenLookup,
        LOOKUP_FIGURE, RUN_FIGURES,
    },
    second::{
        Base, Edge, Grouping, Interval, Loaded, Payload, Property, State, StateBuilder, Stream,
        HOLDOUT, RELATION_TYPES, TUNING,
    },
    settings::Requested,
    Outcome,
};
use crate::arm;

/// The commits a store holds beyond the stream's own: the one that interns the names.
const DRIVER_COMMITS: u64 = 1;
/// Interned in this order, so that a key's id is its place here.
const PROPERTY_KEYS: [&str; 4] = ["weight", "category", "ordering", "characters"];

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
    fn stream(&self) -> Outcome<Stream> {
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
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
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
    /// A fixed sample of one-hop adjacency lookups, which changes nothing.
    Lookup {
        observation: Observation,
        seed: u64,
        count: u64,
    },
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
    input: Input,
    phases: Vec<Phase>,
    base: Base,
    /// One per `apply` phase.
    after: Vec<Point>,
    /// One per lookup phase.
    answers: Vec<Answers>,
}

/// Adds one commit to a grouping digest: its number, the first edge it created and how many.
fn grouped(digest: u64, commit: u64, first: u64, count: u64) -> u64 {
    [commit, first, count]
        .into_iter()
        .fold(digest, |digest, word| {
            super::second::mix::mix(digest ^ word)
        })
}

/// Opens no store.
pub fn expect(input: &Input, phases: &[Phase]) -> Outcome<Expected> {
    let stream = input.stream()?;
    let mut loaded = input.loaded(&stream)?;
    let base = Interval::new(&stream, loaded, 1, input.loaded)?.base;
    let mut after = Vec::new();
    let mut answers = Vec::new();
    // What a lookup follows: whether the phase just before it wrote edges, and whether the last
    // phase that was not a lookup was `maintain`.
    let (mut burst, mut compacted) = (false, false);
    let mut seeds = BTreeSet::new();
    let mut held = input.loaded;
    for &phase in phases {
        match phase {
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
                burst = end > held;
                compacted &= !burst;
                held = end;
            }
            Phase::Maintain {} => (burst, compacted) = (false, true),
            Phase::Lookup {
                observation,
                seed,
                count,
            } => {
                let made = match observation {
                    Observation::PostBurst => burst,
                    Observation::AfterCompaction => compacted,
                };
                burst = false;
                if !made {
                    return Err("a lookup names an observation the phases do not make".into());
                }
                check_sample(seed, count)?;
                if !seeds.insert(seed) {
                    return Err("two lookup phases use one seed".into());
                }
                answers.push(expected_answers(&stream, held, seed, count));
            }
        }
    }
    Ok(Expected {
        input: input.clone(),
        phases: phases.to_vec(),
        base,
        after,
        answers,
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

/// Creates the edges of `ids` in one commit and returns its sequence number, the id of the first
/// edge the store created and how many it created.
fn commit(
    database: &Database,
    stream: &Stream,
    ids: Range<u64>,
    write_path: WritePath,
) -> Outcome<(u64, u64, u64)> {
    let edges = ids
        .filter_map(|id| stream.edge(id))
        .map(|edge| {
            Ok((
                NodeId(edge.src),
                NodeId(edge.dst),
                RelTypeId(edge.relation.try_into()?),
                properties(&edge)?,
            ))
        })
        .collect::<Outcome<Vec<_>>>()?;
    let count = edges.len() as u64;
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
    Ok((write.commit()?, first, count))
}

/// The parts of `range` in runs of `size`.
fn runs(range: Range<u64>, size: u64) -> impl Iterator<Item = Range<u64>> {
    let end = range.end;
    std::iter::successors(Some(range.start), move |from| from.checked_add(size))
        .take_while(move |from| *from < end)
        .map(move |from| from..end.min(from.saturating_add(size)))
}

/// Makes the base store at `path`, which must not exist.
pub fn load(path: &Path, settings: &Requested, input: &Input) -> Outcome<()> {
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
        commit(&database, &stream, ids, WritePath::Ordinary)?;
    }
    Ok(())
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
    let nodes = expected.input.stream()?.nodes();
    let database = arm::open(path, settings)?;
    expected.base.check(observed(&database, nodes)?)?;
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

/// Said of a warmed lookup after `maintain`.
const WARMED_AFTER_COMPACTION: &str =
    "maintenance rewrites files after the warm-up, so warmed and unwarmed may differ little";

/// Runs the run's phases on a freshly opened base store, checks what a reopen then finds and
/// returns the record, which is refused when a required part of it is missing.
pub fn drive(
    path: &Path,
    run: &Run,
    expected: &Expected,
    mode: &Mode,
    context: Context<'_>,
    sources: Sources<'_>,
) -> Outcome<Record> {
    let cell = &run.cell;
    if expected.input != cell.input || expected.phases != cell.phases {
        return Err("the expectations were made for another input or phase list".into());
    }
    let build = Build {
        engine: arm::ARM.into(),
        commit: context.commit.map(str::to_owned),
        debug: cfg!(debug_assertions),
    };
    // Before the store is opened: a run that lacks one of these can make no record.
    let (run_mode, kernel) = match mode {
        Mode::Check => (RunMode::Check, None),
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
            (RunMode::Measure, Some(kernel.ok_or("no kernel release")?))
        }
    };
    let stream = cell.input.stream()?;
    let opening = Sources {
        clock: &mut *sources.clock,
        read: sources.read,
    };
    let mut opened = open_observed(path, &cell.settings, mode, opening)?;
    // Only the count: reading the rows here would fill the caches the run is about to use.
    let commits = stream_commits(opened.commit_seq()?)?;
    if commits != expected.base.commits {
        return Err("the store is not the base: it holds another number of commits".into());
    }
    if cell.warm {
        opened.warm_up()?;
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
    let mut from = cell.input.loaded;
    let mut commits = expected.base.commits;
    let mut groupings = Vec::new();
    let mut answers = expected.answers.iter();
    for &phase in &cell.phases {
        match phase {
            Phase::Apply {
                write_path,
                edges_per_commit,
                end,
            } => {
                if edges_per_commit == 0 || end < from || end > stream.edges() {
                    return Err("not a phase of this stream".into());
                }
                let mut grouping = 0;
                for ids in runs(from..end, edges_per_commit) {
                    let (sequence, first, count) = commit(&database, &stream, ids, write_path)?;
                    commits = sequence - DRIVER_COMMITS;
                    grouping = grouped(grouping, commits, first, count);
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
                phases.push(PhaseRecord::new("apply", &details, Figures::new())?);
            }
            Phase::Maintain {} => {
                arm::maintain(&mut database)?;
                let none = MaintainDetails {};
                phases.push(PhaseRecord::new("maintain", &none, Figures::new())?);
            }
            Phase::Lookup {
                observation,
                seed,
                count,
            } => {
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
                    limit: (cell.warm && observation == Observation::AfterCompaction)
                        .then(|| WARMED_AFTER_COMPACTION.into()),
                };
                let figures = p99
                    .map(|p99| {
                        let read = u64::try_from(p99.as_nanos())
                            .map_err(|_| "longer than 64 bits of nanoseconds".to_owned());
                        (LOOKUP_FIGURE.to_owned(), Figure::from(read))
                    })
                    .into_iter()
                    .collect();
                phases.push(PhaseRecord::new("lookup", &taken, figures)?);
            }
        }
    }
    drop(database);

    let database = arm::open(path, &cell.settings)?;
    let found = observed(&database, stream.nodes())?;
    let last = expected
        .after
        .last()
        .map_or(expected.base, |point| point.at);
    last.check(found)?;
    if !groupings
        .iter()
        .eq(expected.after.iter().map(|point| &point.grouping))
    {
        return Err("the commits were not grouped as expected".into());
    }
    let record = Record {
        version: 1,
        mode: run_mode,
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
        end: found,
        figures,
        phases,
    };
    record.check()?;
    Ok(record)
}

#[cfg(test)]
pub(in crate::paired) mod tests {
    use std::{
        io,
        sync::atomic::{AtomicU32, Ordering},
        time::Duration,
    };

    use super::{
        super::{
            gate::{Cell, Supplied},
            record::Commits,
            tests::Scratch,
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
            input: input(),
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

    fn asked(cell: &Cell) -> Run {
        Run {
            scope: "test".into(),
            cell: cell.clone(),
            repetition: 0,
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
            },
        }
    }

    /// The commit of this build's arm.
    fn ours() -> String {
        if arm::ARM == "redb" { "a" } else { "b" }.repeat(40)
    }

    fn check(path: &Path, cell: &Cell, expected: &Expected) -> Outcome<Record> {
        let sources = Sources {
            clock: &mut || Duration::ZERO,
            read: &|_| Err(io::ErrorKind::NotFound.into()),
        };
        let asked = asked(cell);
        drive(
            path,
            &asked,
            expected,
            &Mode::Check,
            Context::default(),
            sources,
        )
    }

    /// A host that answers every read a measuring run makes.
    fn proc(path: &str) -> io::Result<String> {
        Ok(match path {
            "/proc/self/status" => "VmRSS: 3 kB\nRssFile: 2 kB\n",
            "/proc/self/cgroup" => "0::/a\n",
            "/sys/fs/cgroup/a/memory.stat" => "file 4096\n",
            "/proc/sys/kernel/osrelease" => "6.0\n",
            other => return Err(io::Error::other(other.to_owned())),
        }
        .into())
    }

    /// A measuring run with the given clock.
    pub(in crate::paired) fn measure(
        path: &Path,
        cell: &Cell,
        expected: &Expected,
        clock: &mut dyn FnMut() -> Duration,
    ) -> Outcome<Record> {
        let sources = Sources { clock, read: &proc };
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
            &asked(cell),
            expected,
            &measuring(cell),
            context,
            sources,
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
        assert_eq!(expected.base.commits, 5);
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
        assert_eq!((record.base_commits, record.end), (5, expected.after[1].at));
        // It is no longer the base, and a second run is refused before it writes.
        let refused = check(&path, &cell, &expected).unwrap_err().to_string();
        assert!(refused.contains("not the base"), "{refused}");
        assert!(verify(&path, &cell.settings, &expected).is_err());
    }

    #[test]
    fn the_other_profile_and_payload_shape_go_through_a_store() {
        let scratch = Scratch::new("holdout");
        let mut cell = cell(false);
        cell.input = Input {
            profile: "holdout".into(),
            payload: Payload::OneProperty,
            edges: 100,
            loaded: 31,
            ..input()
        };
        cell.phases = vec![
            apply(WritePath::Ingest, 9, 60),
            apply(WritePath::Ordinary, 8, 100),
        ];
        let expected = expected(&cell);
        // 5 nodes in twos and 31 edges in sevens; then 29 edges in nines and 40 in eights.
        assert_eq!(expected.base.commits, 8);
        let path = loaded(&scratch, &cell);
        verify(&path, &cell.settings, &expected).unwrap();
        let record = check(&path, &cell, &expected).unwrap();
        let applied: Vec<_> = details::<ApplyDetails>(&record, "apply")
            .into_iter()
            .map(|phase| phase.commits)
            .collect();
        assert_eq!(applied, [12, 17]);
        assert_eq!((record.end.state.nodes, record.end.state.edges), (5, 100));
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
        other.input.loaded = 10;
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
        other.input.payload = Payload::OneProperty;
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
        let stream = cell.input.stream().unwrap();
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
    fn measuring_times_each_lookup_and_reports_the_p99() {
        let scratch = Scratch::new("timed");
        let mut cell = cell(false);
        cell.phases = vec![
            apply(WritePath::Ordinary, 4, 23),
            lookup(Observation::PostBurst, 7),
        ];
        let expected = expected(&cell);
        let path = loaded(&scratch, &cell);
        // The n-th reading is n later than the one before, so the k-th lookup takes 2k + 2: 4, 6
        // and so on up to 26.
        let (mut reading, mut calls) = (0, 0);
        let mut clock = || {
            calls += 1;
            reading += calls;
            Duration::from_nanos(reading)
        };
        let record = measure(&path, &cell, &expected, &mut clock).unwrap();
        assert_eq!(calls, 2 + 2 * 12);
        assert_eq!(
            record.phases[1].figures[LOOKUP_FIGURE],
            Figure::Measured { value: 26 }
        );
        assert_eq!(record.environment.kernel.as_deref(), Some("6.0"));
    }

    fn measuring(cell: &Cell) -> Mode {
        let go = serde_json::json!({
            "scope": "test", "repetitions": 1,
            "cells": [cell],
            "binary_sha256": {"arm": "0".repeat(64)},
            "expected_minutes": 1, "disk_bytes": 1, "stop_conditions": ["any"]
        });
        let authorised = super::super::authorise(
            &go.to_string(),
            &asked(cell),
            "arm",
            &unfiltered(),
            "m",
            None,
        );
        Mode::Measure(authorised.unwrap())
    }

    type Read<'a> = &'a dyn Fn(&str) -> io::Result<String>;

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
        let no_residency = |path: &str| match path {
            "/proc/sys/kernel/osrelease" => proc(path),
            _ => none(path),
        };
        // A program built from another commit, a host that gives no kernel release at all or a
        // blank one, and one that gives no residency figure.
        let cases: [(&String, Read<'_>, &str); 4] = [
            (&other, &proc, "arm's commit"),
            (&ours, &none, "kernel release"),
            (&ours, &no_kernel, "kernel release"),
            (&ours, &no_residency, "figure"),
        ];
        for (commit, read, reason) in cases {
            let sources = Sources {
                clock: &mut || Duration::ZERO,
                read,
            };
            let context = Context {
                commit: Some(commit),
                ..Context::default()
            };
            let mode = measuring(&cell);
            let refused = drive(&path, &asked(&cell), &expected, &mode, context, sources);
            let refused = refused.unwrap_err().to_string();
            assert!(refused.contains(reason), "{refused}");
            verify(&path, &cell.settings, &expected).unwrap();
        }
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
        // Two readings around the open and two for each lookup after compaction: none for the
        // lookups that were not taken.
        assert_eq!(calls, 2 + 2 * 2 * 12);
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
        // The base already holds 11 edges: this writes nothing.
        let empty = apply(WritePath::Ingest, 6, 11);
        for phases in [
            vec![post(1)],
            vec![after(1)],
            vec![empty, post(1)],
            vec![ingest, after(1)],
            vec![Phase::Maintain {}, post(1)],
            vec![Phase::Maintain {}, ingest, after(1)],
            // Not directly after the write: another lookup, or an empty phase, is between.
            vec![ingest, post(1), post(2)],
            vec![ingest, apply(WritePath::Ingest, 6, 40), post(1)],
        ] {
            let refused = expect(&cell.input, &phases).unwrap_err().to_string();
            assert!(refused.contains("observation"), "{phases:?}: {refused}");
        }
        for phases in [
            vec![ingest, post(1), Phase::Maintain {}, after(1)],
            vec![Phase::Maintain {}, after(1), after(1)],
        ] {
            let refused = expect(&cell.input, &phases).unwrap_err().to_string();
            assert!(refused.contains("one seed"), "{phases:?}: {refused}");
        }
        // What writes nothing leaves a compacted store compacted.
        assert!(expect(&cell.input, &[Phase::Maintain {}, empty, after(1)]).is_ok());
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
