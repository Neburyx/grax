//! The driver core: a base store made from the generated stream, the phases that write more of it
//! through either write path, and what the store must hold after each, computed from the input
//! alone by a process that opens no store.

use std::{collections::BTreeSet, ops::Range, path::Path, time::Duration};

use grax_core::{EdgeId, NodeId, PropKeyId, PropMap, RelTypeId, Value};
use grax_storage::Database;
use serde::{Deserialize, Serialize};

use super::{
    gate::{Cell, Mode},
    identity::Host,
    lookup::{check_sample, distinct_nodes, expected_answers, read_sample, Answers, Observation},
    observe::{open_observed, Sources},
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

/// Runs the cell's phases on a freshly opened base store and checks what a reopen then finds.
/// `host` is stated in the report when there is one.
pub fn drive(
    path: &Path,
    cell: &Cell,
    expected: &Expected,
    mode: &Mode,
    host: Option<&Host>,
    sources: Sources<'_>,
) -> Outcome<String> {
    if expected.input != cell.input || expected.phases != cell.phases {
        return Err("the expectations were made for another input or phase list".into());
    }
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
    let mut report = opened.report();
    if let Some(host) = host {
        report += &host.line()?;
    }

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
                let path = match write_path {
                    WritePath::Ordinary => "ordinary",
                    WritePath::Ingest => "ingest",
                };
                report +=
                    &format!("phase apply {path} commits {commits} grouping {grouping:016x}\n");
            }
            Phase::Maintain {} => {
                arm::maintain(&mut database)?;
                report += "phase maintain\n";
            }
            Phase::Lookup {
                observation,
                seed,
                count,
            } => {
                let wanted = *answers.next().ok_or("a lookup with no expected answers")?;
                let name = observation.name();
                // A warm-up leaves no cache state a post-burst read could be compared by.
                if cell.warm && observation == Observation::PostBurst {
                    report += &format!("phase lookup {name} n/a warmed\n");
                    continue;
                }
                let clock: Option<&mut dyn FnMut() -> Duration> = match mode {
                    Mode::Check => None,
                    Mode::Measure(_) => Some(&mut *sources.clock),
                };
                let (found, p99) = read_sample(&database, stream.nodes(), seed, count, clock)?;
                if found != wanted {
                    return Err("the lookups did not return the expected answers".into());
                }
                report += &format!(
                    "phase lookup {name} seed {seed} count {count} distinct {} distribution \
                     uniform-nodes edges {} digest {:016x}\n",
                    distinct_nodes(seed, count, stream.nodes()),
                    found.edges,
                    found.digest
                );
                if let Some(p99) = p99 {
                    report += &format!("lookup_p99_nanos {}\n", p99.as_nanos());
                }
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
    let state = found.state;
    report += &format!(
        "state nodes {} edges {} rows {:016x} out {:016x} in {:016x} commits {}\n",
        state.nodes, state.edges, state.rows, state.out_adjacency, state.in_degrees, found.commits
    );
    Ok(report)
}

#[cfg(test)]
pub(in crate::paired) mod tests {
    use std::{io, time::Duration};

    use super::{super::tests::Scratch, *};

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

    fn run(path: &Path, cell: &Cell, expected: &Expected) -> Outcome<String> {
        let host = Host {
            machine: "m".into(),
            boot: "b".into(),
            session: "s".into(),
        };
        let sources = Sources {
            clock: &mut || Duration::ZERO,
            read: &|_| Err(io::ErrorKind::NotFound.into()),
        };
        drive(path, cell, expected, &Mode::Check, Some(&host), sources)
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
        let report = run(&path, &cell, &expected).unwrap();
        let host = r#"host {"machine":"m","boot":"b","session":"s"}"#;
        assert!(report.lines().any(|line| line == host), "{report}");
        let ending: Vec<_> = report
            .lines()
            .skip_while(|line| !line.starts_with("phase"))
            .collect();
        let state = expected.after[1].at.state;
        assert_eq!(
            ending,
            [
                format!(
                    "phase apply ordinary commits 8 grouping {:016x}",
                    expected.after[0].grouping
                ),
                format!(
                    "phase apply ingest commits 11 grouping {:016x}",
                    expected.after[1].grouping
                ),
                format!(
                    "state nodes 5 edges 40 rows {:016x} out {:016x} in {:016x} commits 11",
                    state.rows, state.out_adjacency, state.in_degrees
                ),
            ]
        );
        // It is no longer the base, and a second run is refused before it writes.
        let refused = run(&path, &cell, &expected).unwrap_err().to_string();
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
        let report = run(&path, &cell, &expected).unwrap();
        assert!(
            report.contains("\nphase apply ingest commits 12 "),
            "{report}"
        );
        assert!(
            report.contains("\nphase apply ordinary commits 17 "),
            "{report}"
        );
        assert!(report.contains("\nstate nodes 5 edges 100 "), "{report}");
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
        let refused = run(&path, &cell, &wrong).unwrap_err().to_string();
        assert!(refused.contains("grouped"), "{refused}");
    }

    #[test]
    fn a_run_that_does_not_match_its_expectations_is_refused() {
        let scratch = Scratch::new("mismatch");
        let cell = cell(false);
        let path = loaded(&scratch, &cell);
        let mut other = cell.clone();
        other.input.loaded = 10;
        let refused = run(&path, &cell, &expected(&other))
            .unwrap_err()
            .to_string();
        assert!(refused.contains("another input"), "{refused}");
        // Refused before anything was written.
        verify(&path, &cell.settings, &expected(&cell)).unwrap();
        let mut wrong = expected(&cell);
        wrong.after[1].at.state.rows ^= 1;
        assert!(run(&path, &cell, &wrong).is_err());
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

    fn lines<'a>(report: &'a str, start: &str) -> Vec<&'a str> {
        report
            .lines()
            .filter(|line| line.starts_with(start))
            .collect()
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
        let report = run(&path, &cell, &expected).unwrap();
        let line = |name: &str, seed: u64, answers: Answers| {
            format!(
                "phase lookup {name} seed {seed} count 12 distinct {} distribution uniform-nodes \
                 edges {} digest {:016x}",
                distinct_nodes(seed, 12, stream.nodes()),
                answers.edges,
                answers.digest
            )
        };
        assert_eq!(
            lines(&report, "phase lookup"),
            [
                line("post_burst", 7, expected.answers[0]),
                line("post_burst", 8, expected.answers[1]),
                line("after_compaction", 9, expected.answers[2]),
                line("after_compaction", 10, expected.answers[3]),
            ]
        );
        assert!(!report.contains("nanos"), "{report}");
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
        let sources = Sources {
            clock: &mut || {
                calls += 1;
                reading += calls;
                Duration::from_nanos(reading)
            },
            read: &|_| Err(io::ErrorKind::NotFound.into()),
        };
        let mode = measuring(&cell);
        let report = drive(&path, &cell, &expected, &mode, None, sources).unwrap();
        assert_eq!(calls, 2 + 2 * 12);
        assert_eq!(lines(&report, "lookup_p99_nanos"), ["lookup_p99_nanos 26"]);
    }

    fn measuring(cell: &Cell) -> Mode {
        let run = super::super::gate::Run {
            scope: "test".into(),
            cell: cell.clone(),
            repetition: 0,
            session: "s".into(),
            binary_sha256: "0".repeat(64),
        };
        let go = serde_json::json!({
            "scope": "test", "repetitions": 1,
            "cells": [{"name": cell.name, "warm": cell.warm, "disk_waits": true,
                "settings": {
                    "store_cache_bytes": 33554432, "total_ceiling_bytes": 1073741824,
                    "write_buffer_percent": 25, "log_flush_trigger_bytes": 536870912
                },
                "input": cell.input, "phases": cell.phases}],
            "binary_sha256": {"arm": "0".repeat(64)},
            "expected_minutes": 1, "disk_bytes": 1, "stop_conditions": ["any"]
        });
        let status = Ok("Seccomp: 0\n".into());
        Mode::Measure(super::super::authorise(&go.to_string(), &run, "arm", status, None).unwrap())
    }

    #[test]
    fn a_warmed_run_takes_no_post_burst_lookups() {
        let scratch = Scratch::new("warmed");
        let cell = with_lookups(true);
        let expected = expected(&cell);
        let path = loaded(&scratch, &cell);
        let mut calls = 0;
        let sources = Sources {
            clock: &mut || {
                calls += 1;
                Duration::from_nanos(calls)
            },
            read: &|_| Err(io::ErrorKind::NotFound.into()),
        };
        let mode = measuring(&cell);
        let report = drive(&path, &cell, &expected, &mode, None, sources).unwrap();
        let taken = lines(&report, "phase lookup");
        assert_eq!(taken[..2], ["phase lookup post_burst n/a warmed"; 2]);
        assert!(taken[2].starts_with("phase lookup after_compaction seed 9 "));
        assert_eq!(taken.len(), 4);
        // Two readings around the open and two for each lookup after compaction: none for the
        // lookups that were not taken.
        assert_eq!(calls, 2 + 2 * 2 * 12);
        assert_eq!(lines(&report, "lookup_p99_nanos").len(), 2);
    }

    #[test]
    fn a_wrong_answer_or_a_lookup_in_the_wrong_place_is_refused() {
        let scratch = Scratch::new("answers");
        let cell = with_lookups(false);
        let path = loaded(&scratch, &cell);
        let mut wrong = expected(&cell);
        wrong.answers[2].digest ^= 1;
        let refused = run(&path, &cell, &wrong).unwrap_err().to_string();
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
