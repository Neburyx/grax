//! The driver core: a base store made from the generated stream, the phases that write more of it
//! through either write path, and what the store must hold after each, computed from the input
//! alone by a process that opens no store.

use std::{ops::Range, path::Path};

use grax_core::{EdgeId, NodeId, PropKeyId, PropMap, RelTypeId, Value};
use grax_storage::Database;
use serde::{Deserialize, Serialize};

use super::{
    gate::{Cell, Mode},
    identity::Host,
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
    after: Vec<Point>,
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
    for &Phase::Apply {
        edges_per_commit,
        end,
        ..
    } in phases
    {
        let interval = Interval::new(&stream, loaded, edges_per_commit, end)?;
        let grouping = interval.commits().fold(0, |digest, (commit, edges)| {
            grouped(digest, commit, edges.start, edges.end - edges.start)
        });
        after.push(Point {
            at: interval.end,
            grouping,
        });
        loaded = interval.after();
    }
    Ok(Expected {
        input: input.clone(),
        phases: phases.to_vec(),
        base,
        after,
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
    let mut opened = open_observed(path, &cell.settings, mode, sources)?;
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
    let database = opened.hand_over();
    let mut from = cell.input.loaded;
    let mut groupings = Vec::new();
    let mut written_by = Vec::new();
    for &Phase::Apply {
        write_path,
        edges_per_commit,
        end,
    } in &cell.phases
    {
        if edges_per_commit == 0 || end < from || end > stream.edges() {
            return Err("not a phase of this stream".into());
        }
        let mut grouping = 0;
        for ids in runs(from..end, edges_per_commit) {
            let (sequence, first, count) = commit(&database, &stream, ids, write_path)?;
            let number = sequence - DRIVER_COMMITS;
            grouping = grouped(grouping, number, first, count);
        }
        groupings.push(grouping);
        written_by.push(match write_path {
            WritePath::Ordinary => "ordinary",
            WritePath::Ingest => "ingest",
        });
        from = end;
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
    for ((path, grouping), point) in written_by.iter().zip(&groupings).zip(&expected.after) {
        report += &format!(
            "phase apply {path} commits {} grouping {grouping:016x}\n",
            point.at.commits
        );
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
