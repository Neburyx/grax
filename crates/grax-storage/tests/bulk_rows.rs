//! A load built row by row holds what a normal load of the same graph holds.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use grax_core::{CancellationToken, LabelId, NodeId, PropKeyId, PropMap, RelTypeId, Value};
use grax_storage::{
    path_is_claimed_for_test, AdjacencyGroup, BulkEngineSettings, BulkIndex, BulkLoad, BulkRows,
    BulkStep, Database, DictKind, EdgeRecord, NodeRecord, SegmentOutcome, StorageError, Stretch,
};
use proptest::prelude::*;

struct Scratch(PathBuf);

impl Scratch {
    fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let number = NEXT.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!("grax-rows-{}-{number}", std::process::id()));
        std::fs::create_dir(&dir).unwrap();
        Self(dir.canonicalize().unwrap())
    }

    fn path(&self, name: &str) -> PathBuf {
        self.0.join(name)
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// A NaN that is not the one arithmetic gives.
const NAN_BITS: u64 = 0x7ff8_0000_0000_0001;
const LABELS: [&str; 4] = ["b", "a", "", "Z"];
const TYPES: [&str; 3] = ["KNOWS", "", "AT"];
const KEYS: [&str; 3] = ["name", "", "age"];

/// Property keys, each with the choice of a value.
type Picked = Vec<(u32, u8)>;
/// The rows of each family, by its name.
type Rows = Vec<(&'static str, Vec<(Vec<u8>, Vec<u8>)>)>;

#[derive(Clone, Debug)]
struct Graph {
    /// Labels and properties.
    nodes: Vec<(Vec<u32>, Picked)>,
    /// Source, destination, type and properties.
    edges: Vec<(u64, u64, u32, Picked)>,
}

fn props(picked: &[(u32, u8)]) -> PropMap {
    let value = |pick| match pick {
        0 => Value::Null,
        1 => Value::Str(String::new()),
        2 => Value::Str("x".to_owned()),
        3 => Value::Int(i64::from(pick)),
        4 => Value::Float(f64::from_bits(NAN_BITS)),
        5 => Value::Float(-1.5),
        6 => Value::Bytes(vec![0, 255]),
        7 => Value::List(vec![Value::Null, Value::Int(1)]),
        8 => Value::Bool(false),
        9 => Value::Bool(true),
        11 => Value::Int(1),
        12 => Value::Float(1.0),
        13 => Value::Float(-0.0),
        14 => Value::Float(0.0),
        15 => Value::Float(-f64::NAN),
        _ => Value::Map([("k".to_owned(), Value::Null)].into()),
    };
    picked
        .iter()
        .map(|&(key, pick)| (PropKeyId(key), value(pick)))
        .collect()
}

fn labels(ids: &[u32]) -> Vec<LabelId> {
    ids.iter().map(|&id| LabelId(id)).collect()
}

fn graph() -> impl Strategy<Value = Graph> {
    let picked = || prop::collection::vec((0..KEYS.len() as u32, 0..11u8), 0..3);
    let node = (
        prop::collection::vec(0..LABELS.len() as u32, 0..4),
        picked(),
    );
    prop::collection::vec(node, 0..25).prop_flat_map(move |nodes| {
        let ends = nodes.len() as u64;
        let edge = (
            0..ends.max(1),
            0..ends.max(1),
            0..TYPES.len() as u32,
            picked(),
        );
        let most = if ends == 0 { 1 } else { 60 };
        (Just(nodes), prop::collection::vec(edge, 0..most))
            .prop_map(|(nodes, edges)| Graph { nodes, edges })
    })
}

/// The same graph through one write transaction.
fn normal_load(path: &Path, graph: &Graph) {
    let database = Database::create(path).unwrap();
    let txn = database.begin_write().unwrap();
    for name in LABELS {
        txn.intern_label(name).unwrap();
    }
    for name in TYPES {
        txn.intern_reltype(name).unwrap();
    }
    for name in KEYS {
        txn.intern_propkey(name).unwrap();
    }
    txn.ingest(|batch| {
        for (ids, picked) in &graph.nodes {
            batch.create_node(labels(ids), props(picked))?;
        }
        for (src, dst, ty, picked) in &graph.edges {
            batch.create_edge(NodeId(*src), NodeId(*dst), RelTypeId(*ty), props(picked))?;
        }
        Ok::<_, StorageError>(())
    })
    .unwrap();
    txn.commit().unwrap();
}

type Job<'a> = Box<dyn FnOnce(BulkRows<'_>) -> Result<Stretch, StorageError> + Send + 'a>;

/// Runs the jobs on `workers` threads and returns their stretches in the order of the jobs.
fn run(rows: BulkRows<'_>, jobs: Vec<Job<'_>>, workers: usize) -> Vec<Stretch> {
    let mut queues: Vec<Vec<(usize, Job<'_>)>> = (0..workers).map(|_| Vec::new()).collect();
    for (at, job) in jobs.into_iter().enumerate() {
        queues[at % workers].push((at, job));
    }
    let mut done: Vec<(usize, Stretch)> = std::thread::scope(|scope| {
        let threads: Vec<_> = queues
            .into_iter()
            .map(|queue| {
                scope.spawn(move || {
                    let work = queue.into_iter().map(|(at, job)| (at, job(rows).unwrap()));
                    work.collect::<Vec<_>>()
                })
            })
            .collect();
        let joined = threads
            .into_iter()
            .flat_map(|thread| thread.join().unwrap());
        joined.collect()
    });
    done.sort_by_key(|(at, _)| *at);
    done.into_iter().map(|(_, stretch)| stretch).collect()
}

/// The stretches of the graph, each of at most `size` rows.
fn stretches(rows: BulkRows<'_>, graph: &Graph, size: usize, workers: usize) -> Vec<Stretch> {
    stretches_making(rows, graph, size, workers, &[], &Made::default())
}

/// The stretches of the graph's rows, then those of the counts its adjacency shows.
fn stretches_making(
    rows: BulkRows<'_>,
    graph: &Graph,
    size: usize,
    workers: usize,
    indexes: &[BulkIndex],
    made: &Made,
) -> Vec<Stretch> {
    let mut built = run(rows, jobs_indexing(graph, size, indexes, made), workers);
    built.extend(run(rows, count_jobs(made, size), workers));
    built
}

/// Rows and self-loops by node, whether incoming, and type.
type Groups = BTreeMap<(u64, bool, u32), (u64, u64)>;

/// What the writers hand back for later writers.
#[derive(Default)]
struct Made {
    /// The index keys of the nodes.
    keys: Mutex<Vec<Vec<u8>>>,
    groups: Mutex<Groups>,
}

impl Made {
    fn group(&self, incoming: bool, group: AdjacencyGroup) {
        let mut groups = self.groups.lock().unwrap();
        let at = (group.node.get(), incoming, group.ty.get());
        let total = groups.entry(at).or_default();
        total.0 += group.count;
        total.1 += group.self_loops;
    }
}

/// The stretches of the degree and self-loop rows, each of at most `size` rows.
fn count_jobs(made: &Made, size: usize) -> Vec<Job<'static>> {
    let groups = made.groups.lock().unwrap();
    let degrees: Vec<_> = groups
        .iter()
        .map(|(&at, &(count, _))| (at, count))
        .collect();
    let loops_seen = |incoming| {
        let side = groups
            .iter()
            .filter(move |(at, total)| at.1 == incoming && total.1 > 0);
        let loops = side.map(|(&(node, _, ty), &(_, count))| (node, ty, count));
        loops.collect::<Vec<_>>()
    };
    // Both sides show every self-loop; the writer takes one side.
    let loops = loops_seen(false);
    assert_eq!(loops, loops_seen(true));
    let mut jobs: Vec<Job<'static>> = Vec::new();
    for chunk in degrees.chunks(size) {
        let chunk = chunk.to_vec();
        jobs.push(Box::new(move |rows| {
            let mut writer = rows.degrees()?;
            for ((node, incoming, ty), count) in chunk {
                writer.push(NodeId(node), incoming, RelTypeId(ty), count)?;
            }
            writer.finish()
        }));
    }
    for chunk in loops.chunks(size) {
        let chunk = chunk.to_vec();
        jobs.push(Box::new(move |rows| {
            let mut writer = rows.self_loops()?;
            for (node, ty, count) in chunk {
                writer.push(NodeId(node), RelTypeId(ty), count)?;
            }
            writer.finish()
        }));
    }
    jobs
}

/// The stretches of the graph's own rows.
fn jobs<'a>(graph: &'a Graph, size: usize, made: &'a Made) -> Vec<Job<'a>> {
    jobs_indexing(graph, size, &[], made)
}

fn jobs_indexing<'a>(
    graph: &'a Graph,
    size: usize,
    indexes: &'a [BulkIndex],
    made: &'a Made,
) -> Vec<Job<'a>> {
    let mut jobs: Vec<Job<'_>> = vec![
        Box::new(|rows| rows.names(DictKind::Label, &LABELS)),
        Box::new(|rows| rows.names(DictKind::RelType, &TYPES)),
        Box::new(|rows| rows.names(DictKind::PropKey, &KEYS)),
    ];
    for (chunk, nodes) in graph.nodes.chunks(size).enumerate() {
        jobs.push(Box::new(move |rows| {
            let mut writer = rows.nodes((chunk * size) as u64)?;
            for (ids, picked) in nodes {
                let take = |key: &[u8]| {
                    made.keys.lock().unwrap().push(key.to_vec());
                    Ok(())
                };
                let stored = writer.push(&labels(ids), props(picked), indexes, take)?;
                let expected: BTreeSet<u32> = ids.iter().copied().collect();
                assert!(stored.iter().map(|id| id.get()).eq(expected));
            }
            writer.finish()
        }));
    }
    let index: BTreeSet<(u32, u64)> = graph
        .nodes
        .iter()
        .enumerate()
        .flat_map(|(node, (ids, _))| ids.iter().map(move |&id| (id, node as u64)))
        .collect();
    let index: Vec<_> = index.into_iter().collect();
    for chunk in index.chunks(size) {
        let chunk = chunk.to_vec();
        jobs.push(Box::new(move |rows| {
            let mut writer = rows.label_index()?;
            for (label, node) in chunk {
                writer.push(LabelId(label), NodeId(node))?;
            }
            writer.finish()
        }));
    }
    for (chunk, edges) in graph.edges.chunks(size).enumerate() {
        jobs.push(Box::new(move |rows| {
            let mut writer = rows.edges((chunk * size) as u64)?;
            for (src, dst, ty, picked) in edges {
                writer.push(NodeId(*src), NodeId(*dst), RelTypeId(*ty), props(picked))?;
            }
            writer.finish()
        }));
    }
    let numbered = || graph.edges.iter().zip(0u64..);
    let mut out: Vec<_> = numbered().map(|(e, id)| (e.0, e.2, id, e.1)).collect();
    let mut into: Vec<_> = numbered().map(|(e, id)| (e.1, e.2, id, e.0)).collect();
    let mut pairs: Vec<_> = numbered().map(|(e, id)| (e.0, e.1, e.2, id)).collect();
    out.sort_unstable();
    into.sort_unstable();
    pairs.sort_unstable();
    for (incoming, entries) in [(false, out), (true, into)] {
        for chunk in entries.chunks(size) {
            let chunk = chunk.to_vec();
            jobs.push(Box::new(move |rows| {
                let mut writer = if incoming {
                    rows.in_adjacency()?
                } else {
                    rows.out_adjacency()?
                };
                for (node, ty, edge, other) in chunk {
                    let ended = writer.push(NodeId(node), RelTypeId(ty), edge, NodeId(other))?;
                    ended.into_iter().for_each(|g| made.group(incoming, g));
                }
                let (stretch, last) = writer.finish()?;
                last.into_iter().for_each(|g| made.group(incoming, g));
                Ok(stretch)
            }));
        }
    }
    for chunk in pairs.chunks(size) {
        let chunk = chunk.to_vec();
        jobs.push(Box::new(move |rows| {
            let mut writer = rows.pairs()?;
            for (src, dst, ty, edge) in chunk {
                writer.push(NodeId(src), NodeId(dst), RelTypeId(ty), edge)?;
            }
            writer.finish()
        }));
    }
    jobs
}

fn begin(path: &Path) -> BulkLoad {
    let settings = BulkEngineSettings {
        table_file_bytes: Some(1024),
        ..BulkEngineSettings::default()
    };
    BulkLoad::begin_for_test(path, Box::new(|_, _| Ok(())), settings).unwrap()
}

/// Every row of a closed database but its own identity.
fn rows_of(path: &Path) -> Rows {
    let mut rows = Database::closed_store_rows_for_test(path).unwrap();
    for (family, rows) in &mut rows {
        if *family == "meta" {
            rows.retain(|(key, _)| key != b"uuid");
        }
    }
    rows
}

fn compare(graph: &Graph, size: usize, workers: usize) {
    let scratch = Scratch::new();
    let (normal, loaded) = (scratch.path("normal"), scratch.path("loaded"));
    normal_load(&normal, graph);
    let load = begin(&loaded);
    let built = stretches(load.rows().unwrap(), graph, size, workers);
    load.finish_rows(built, &[], &Default::default()).unwrap();
    assert_eq!(rows_of(&loaded), rows_of(&normal));
    drop(Database::open(&loaded).unwrap());
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 32, ..ProptestConfig::default() })]

    #[test]
    fn a_load_holds_what_a_normal_load_holds(
        graph in graph(),
        size in 1..12usize,
        workers in 1..5usize,
    ) {
        compare(&graph, size, workers);
    }
}

fn fixed() -> Graph {
    let node = |ids: &[u32]| (ids.to_vec(), vec![(0, 2), (1, 0), (2, 1)]);
    Graph {
        nodes: vec![node(&[3, 0, 3]), node(&[]), node(&[1]), node(&[2, 1])],
        edges: vec![
            (0, 0, 0, vec![(0, 0)]),
            (0, 0, 0, Vec::new()),
            (1, 2, 1, vec![(1, 1)]),
            (1, 2, 1, Vec::new()),
            (3, 1, 2, Vec::new()),
        ],
    }
}

#[test]
fn self_loops_parallel_edges_and_graphs_with_little_in_them() {
    let graph = fixed();
    for (size, workers) in [(1, 4), (2, 1), (100, 3)] {
        compare(&graph, size, workers);
    }
    let nodes_only = Graph {
        edges: Vec::new(),
        ..graph
    };
    compare(&nodes_only, 2, 2);
    let empty = Graph {
        nodes: Vec::new(),
        edges: Vec::new(),
    };
    compare(&empty, 2, 2);
}

const ORDER: &str = "parts of a family overlap or are out of order";
const IDS: &str = "stretches of ids do not follow on one another";
const INDEX: &str = "the label index does not match the nodes";
const ENDS: &str = "the adjacency does not match the edges";
const DEGREES: &str = "the degrees do not match the edges";
const LOOPS: &str = "the self-loop counts do not match the edges";
const NO_PART: &str = "a table file of this load is in no part";

/// What a load of `built` is refused with; nothing may be left of it.
fn refusal(graph: &Graph, built: impl FnOnce(&BulkLoad, &Graph) -> Vec<Stretch>) -> String {
    refusal_with(graph, &[], built)
}

fn refusal_with(
    graph: &Graph,
    indexes: &[(LabelId, PropKeyId)],
    built: impl FnOnce(&BulkLoad, &Graph) -> Vec<Stretch>,
) -> String {
    let scratch = Scratch::new();
    let database = scratch.path("loaded");
    let load = begin(&database);
    let built = built(&load, graph);
    let error = load
        .finish_rows(built, indexes, &Default::default())
        .unwrap_err()
        .to_string();
    assert!(!database.exists(), "{error}");
    error
}

#[test]
fn a_stretch_left_out_given_twice_or_out_of_order_is_refused() {
    let graph = fixed();
    // With one row to a stretch, after three of names: where each family starts, how many
    // stretches it has, and what is said of one left out, left out at the end, or given twice.
    let families = [
        (3, 4, [IDS, INDEX, IDS]),
        (7, 5, [INDEX, INDEX, INDEX]),
        (12, 5, [IDS, ENDS, IDS]),
        (17, 5, [ENDS, ENDS, ENDS]),
        (22, 5, [ENDS, ENDS, ENDS]),
        (27, 5, [ENDS, ENDS, ENDS]),
    ];
    for (start, count, [left_out, at_end, twice]) in families {
        for (at, expected) in [(0, left_out), (count / 2, left_out), (count - 1, at_end)] {
            let error = refusal(&graph, |load, graph| {
                let mut built = stretches(load.rows().unwrap(), graph, 1, 1);
                assert_eq!(built.len(), 39);
                built.remove(start + at);
                built
            });
            assert!(error.contains(expected), "{start}+{at} left out: {error}");
        }
        let error = refusal(&graph, |load, graph| {
            let rows = load.rows().unwrap();
            let mut built = stretches(rows, graph, 1, 1);
            let made = Made::default();
            let again = vec![jobs(graph, 1, &made).remove(start)];
            built.insert(start, run(rows, again, 1).remove(0));
            built
        });
        assert!(error.contains(twice), "{start} given twice: {error}");
        let error = refusal(&graph, |load, graph| {
            let mut built = stretches(load.rows().unwrap(), graph, 1, 1);
            built.swap(start, start + 1);
            built
        });
        let ids = twice == IDS;
        let expected = if ids { IDS } else { ORDER };
        assert!(error.contains(expected), "{start} swapped: {error}");
    }
}

#[test]
fn counts_that_were_not_all_handed_over_are_refused() {
    // Three groups on each side and one node with self-loops, after 32 other stretches.
    let graph = fixed();
    for (at, expected) in [(32, DEGREES), (37, DEGREES), (38, LOOPS)] {
        let error = refusal(&graph, |load, graph| {
            let mut built = stretches(load.rows().unwrap(), graph, 1, 1);
            built.remove(at);
            built
        });
        assert!(error.contains(expected), "{at} left out: {error}");
        let error = refusal(&graph, |load, graph| {
            let rows = load.rows().unwrap();
            let mut built = stretches(rows, graph, 1, 1);
            let made = Made::default();
            run(rows, jobs(graph, 1, &made), 1);
            // The second writer of the same row, in the place of the first.
            let again = run(rows, count_jobs(&made, 1), 1);
            built.push(again.into_iter().nth(at - 32).unwrap());
            built
        });
        assert!(error.contains(expected), "{at} given twice: {error}");
    }
    let scratch = Scratch::new();
    let load = begin(&scratch.path("loaded"));
    let rows = load.rows().unwrap();
    let mut degrees = rows.degrees().unwrap();
    assert!(degrees.push(NodeId(0), false, RelTypeId(0), 0).is_err());
    let mut loops = rows.self_loops().unwrap();
    assert!(loops.push(NodeId(0), RelTypeId(0), 0).is_err());
}

/// A node without labels or edges at the end shows in no count.
#[test]
fn a_last_node_that_nothing_refers_to_is_not_lost_in_silence() {
    let mut graph = fixed();
    graph.nodes.push((Vec::new(), Vec::new()));
    let lost = refusal(&graph, |load, graph| {
        let mut built = stretches(load.rows().unwrap(), graph, 1, 1);
        built.remove(3 + graph.nodes.len() - 1);
        built
    });
    assert!(lost.contains(NO_PART), "{lost}");
    let dropped = refusal(&graph, |load, graph| {
        let rows = load.rows().unwrap();
        let mut without = graph.clone();
        without.nodes.pop();
        let built = stretches(rows, &without, 1, 1);
        let mut writer = rows.nodes(without.nodes.len() as u64).unwrap();
        writer.push(&[], PropMap::new(), &[], |_| Ok(())).unwrap();
        drop(writer);
        built
    });
    assert!(dropped.contains(NO_PART), "{dropped}");
}

#[test]
fn a_stretch_of_no_ids_is_ignored() {
    let graph = fixed();
    let scratch = Scratch::new();
    let (normal, database) = (scratch.path("normal"), scratch.path("loaded"));
    normal_load(&normal, &graph);
    let load = begin(&database);
    let rows = load.rows().unwrap();
    let mut built = stretches(rows, &graph, 2, 1);
    built.push(rows.nodes(999).unwrap().finish().unwrap());
    built.insert(0, rows.edges(999).unwrap().finish().unwrap());
    load.finish_rows(built, &[], &Default::default()).unwrap();
    assert_eq!(rows_of(&database), rows_of(&normal));
}

#[test]
fn records_hold_every_value_and_no_null_of_their_own() {
    let every: Vec<(u32, u8)> = (0..3).map(|key| (key, 0)).collect();
    let node = |first: u8| {
        let picked = vec![(0, first), (1, first + 1), (2, 0)];
        (vec![1, 0, 1], picked)
    };
    let graph = Graph {
        nodes: vec![
            node(1),
            node(3),
            node(5),
            (vec![1, 0, 1], vec![(0, 7), (1, 10), (2, 0)]),
            (Vec::new(), every.clone()),
            (Vec::new(), vec![(0, 8), (1, 9)]),
        ],
        edges: vec![
            (0, 1, 0, vec![(0, 4), (1, 0), (2, 7)]),
            (1, 1, 1, every),
            (0, 0, 0, vec![(0, 8), (1, 9)]),
        ],
    };
    let scratch = Scratch::new();
    let database = scratch.path("loaded");
    let load = begin(&database);
    let built = stretches(load.rows().unwrap(), &graph, 2, 2);
    load.finish_rows(built, &[], &Default::default()).unwrap();
    let rows = rows_of(&database);
    let family = |name: &str| &rows.iter().find(|(family, _)| *family == name).unwrap().1;
    let nodes: Vec<NodeRecord> = family("nodes")
        .iter()
        .map(|(_, value)| postcard::from_bytes(value).unwrap())
        .collect();
    let edges: Vec<EdgeRecord> = family("edges")
        .iter()
        .map(|(_, value)| postcard::from_bytes(value).unwrap())
        .collect();
    let keys = |props: &PropMap| props.keys().map(|key| key.get()).collect::<Vec<_>>();
    let get = |props: &PropMap, key| props[&PropKeyId(key)].clone();
    // A value has no equality of its own.
    let same = |value: Value, expected: &Value| format!("{value:?}") == format!("{expected:?}");

    assert_eq!(nodes[0].labels, labels(&[0, 1]));
    assert_eq!(keys(&nodes[0].props), [0, 1]);
    assert!(same(get(&nodes[0].props, 0), &Value::Str(String::new())));
    assert!(same(get(&nodes[1].props, 0), &Value::Int(3)));
    assert!(matches!(get(&nodes[1].props, 1), Value::Float(x) if x.to_bits() == NAN_BITS));
    assert!(matches!(get(&nodes[2].props, 0), Value::Float(x) if x == -1.5));
    assert!(same(get(&nodes[2].props, 1), &Value::Bytes(vec![0, 255])));
    let list = Value::List(vec![Value::Null, Value::Int(1)]);
    let map = Value::Map([("k".to_owned(), Value::Null)].into());
    assert!(same(get(&nodes[3].props, 0), &list));
    assert!(same(get(&nodes[3].props, 1), &map));
    assert!(nodes[4].props.is_empty() && nodes[4].labels.is_empty());
    assert_eq!(keys(&edges[0].props), [0, 2]);
    assert!(matches!(get(&edges[0].props, 0), Value::Float(x) if x.to_bits() == NAN_BITS));
    assert!(same(get(&edges[0].props, 2), &list));
    assert!(edges[1].props.is_empty());
    for props in [&nodes[5].props, &edges[2].props] {
        assert!(same(get(props, 0), &Value::Bool(false)));
        assert!(same(get(props, 1), &Value::Bool(true)));
    }
}

type Change = fn(&mut Graph);

/// The families agree with each other, but not with the totals.
#[test]
fn a_reference_past_the_totals_stops_the_load() {
    let changes: [(Change, &str); 6] = [
        (|graph| graph.edges[0].1 = 4, "an edge outside the totals"),
        (|graph| graph.edges[0].0 = 4, "an edge outside the totals"),
        (|graph| graph.edges[0].2 = 3, "an edge outside the totals"),
        (
            |graph| graph.edges[0].3 = vec![(3, 2)],
            "an edge outside the totals",
        ),
        (
            |graph| graph.nodes[0].0 = vec![4],
            "a node outside the totals",
        ),
        (
            |graph| graph.nodes[0].1 = vec![(3, 2)],
            "a node outside the totals",
        ),
    ];
    for (change, expected) in changes {
        let mut graph = fixed();
        change(&mut graph);
        let error = refusal(&graph, |load, graph| {
            stretches(load.rows().unwrap(), graph, 2, 2)
        });
        assert!(error.contains(expected), "{expected}: {error}");
    }
}

/// Indexes over the labels and keys of [`indexed_graph`]: two share a label, two a property, one
/// has no entry.
const INDEXES: [(u32, u32); 4] = [(1, 0), (0, 0), (1, 2), (2, 1)];

fn definitions() -> Vec<BulkIndex> {
    let numbered = INDEXES.iter().zip(0..);
    numbered
        .map(|(&(label, prop), number)| BulkIndex {
            number,
            label: LabelId(label),
            prop: PropKeyId(prop),
        })
        .collect()
}

/// Values an index takes as one (the float zeros, a whole float and its integer, every NaN) among
/// many of the same, and a last node of a label without the property.
fn indexed_graph() -> Graph {
    let shared = [3, 11, 12, 13, 4, 14, 15, 2, 3, 3, 11, 8, 9];
    let mut nodes: Vec<(Vec<u32>, Picked)> = (0..40usize)
        .map(|n| {
            let ids = vec![(n % 2) as u32, 1];
            let picked = vec![(0, shared[n % shared.len()]), (2, shared[n % 3])];
            (ids, picked)
        })
        .collect();
    nodes.push((vec![1, 0], vec![(1, 2)]));
    // The labels of the two indexed properties end at different nodes.
    nodes.push((vec![1], vec![(0, 2)]));
    nodes.push((vec![3], vec![(0, 2)]));
    Graph {
        nodes,
        edges: vec![(0, 1, 0, Vec::new())],
    }
}

fn named() -> Vec<(LabelId, PropKeyId)> {
    let named = INDEXES.map(|(label, prop)| (LabelId(label), PropKeyId(prop)));
    named.to_vec()
}

/// The stretches of the graph with its indexes, the index entries cut every `cut` entries.
fn indexed_stretches(rows: BulkRows<'_>, graph: &Graph, size: usize, cut: usize) -> Vec<Stretch> {
    let (indexes, made) = (definitions(), Made::default());
    let mut built = stretches_making(rows, graph, size, 3, &indexes, &made);
    let mut keys = made.keys.into_inner().unwrap();
    keys.sort_unstable();
    let mut chunks: Vec<&[Vec<u8>]> = keys.chunks(cut).collect();
    if cut < 5 {
        // An empty stretch after each, so also between the parts of a split value.
        chunks = chunks.into_iter().flat_map(|c| [c, &[]]).collect();
    }
    let cuts: Vec<Job<'_>> = chunks
        .into_iter()
        .map(|chunk| -> Job<'_> {
            Box::new(move |rows| {
                let mut writer = rows.index_entries()?;
                for key in chunk {
                    writer.push(key)?;
                }
                writer.finish()
            })
        })
        .collect();
    built.extend(run(rows, cuts, 3));
    built
}

/// Folds the node counts of the stretches into the first of them, or into the last.
fn absorb_all(built: &mut [Stretch], into_last: bool) {
    if into_last {
        built.reverse();
    }
    for at in 0..built.len() {
        let (head, tail) = built.split_at_mut(at + 1);
        for later in tail {
            head[at].absorb_counts(later);
        }
    }
    if into_last {
        built.reverse();
    }
}

/// The graph loaded normally, then each index created and built.
fn normal_indexed_load(path: &Path, graph: &Graph) {
    normal_load(path, graph);
    let database = Database::open(path).unwrap();
    for (label, prop) in INDEXES {
        let job = database
            .create_index(LabelId(label), PropKeyId(prop))
            .unwrap();
        while database.run_index_job_segment(job, 7).unwrap() == SegmentOutcome::Progressed {}
    }
}

/// Every row but the identity and the number of commits, which building an index adds to.
fn indexed_rows_of(path: &Path) -> Rows {
    let mut rows = rows_of(path);
    for (family, rows) in &mut rows {
        if *family == "meta" {
            rows.retain(|(key, _)| key != b"commit_seq");
        }
    }
    rows
}

#[test]
fn an_indexed_load_holds_what_a_normal_load_and_its_index_builds_hold() {
    let graph = indexed_graph();
    let scratch = Scratch::new();
    let normal = scratch.path("normal");
    normal_indexed_load(&normal, &graph);
    let expected = indexed_rows_of(&normal);
    // Cuts of one entry to a stretch split every value many times over.
    for (size, cut) in [(5, 1), (1, 3), (100, 7), (7, 1000)] {
        let loaded = scratch.path(&format!("loaded-{size}-{cut}"));
        let load = begin(&loaded);
        let mut built = indexed_stretches(load.rows().unwrap(), &graph, size, cut);
        // The counts of the nodes held in one stretch or another are the same load.
        if size < 7 {
            absorb_all(&mut built, size == 1);
        }
        load.finish_rows(built, &named(), &Default::default())
            .unwrap();
        assert_eq!(indexed_rows_of(&loaded), expected, "{size} {cut}");
        let database = Database::open(&loaded).unwrap();
        database.verify_consistency_for_test().unwrap();
    }
    let empty = Graph {
        nodes: Vec::new(),
        edges: Vec::new(),
    };
    let (normal, loaded) = (scratch.path("normal-empty"), scratch.path("loaded-empty"));
    normal_indexed_load(&normal, &empty);
    let load = begin(&loaded);
    let built = indexed_stretches(load.rows().unwrap(), &empty, 1, 1);
    load.finish_rows(built, &named(), &Default::default())
        .unwrap();
    assert_eq!(indexed_rows_of(&loaded), indexed_rows_of(&normal));
}

#[test]
fn a_value_no_index_holds_refuses_its_node() {
    let scratch = Scratch::new();
    let load = begin(&scratch.path("loaded"));
    let rows = load.rows().unwrap();
    let index = |number, prop| BulkIndex {
        number,
        label: LabelId(0),
        prop: PropKeyId(prop),
    };
    let indexes = [index(0, 1), index(1, 0)];
    let none = |_: &[u8]| panic!("a refused node hands on no key");
    let mut writer = rows.nodes(7).unwrap();
    let values = [Value::List(Vec::new()), Value::Str("x".repeat(3000))];
    for (value, next) in values.into_iter().zip(7..) {
        // The first index has a key for the node, the second refuses the value.
        let props = PropMap::from([(PropKeyId(0), value), (PropKeyId(1), Value::Int(1))]);
        let refused = writer.push(&[LabelId(0)], props.clone(), &indexes, none);
        assert!(
            matches!(
                &refused,
                Err(StorageError::IndexEncodingError { label: LabelId(0), prop: PropKeyId(0), node, reason })
                    if node.get() == next && !reason.is_empty()
            ),
            "{:?}",
            refused
        );
        // Without the label no index concerns the node.
        writer
            .push(&[LabelId(1)], props, &indexes[1..], none)
            .unwrap();
    }
}

#[test]
fn an_index_given_twice_is_refused() {
    let pair = (LabelId(0), PropKeyId(0));
    let error = refusal_with(&fixed(), &[pair, pair], |load, graph| {
        stretches(load.rows().unwrap(), graph, 100, 1)
    });
    assert!(error.contains("an index given twice"), "{error}");
}

#[test]
fn index_stretches_that_do_not_fit_are_refused() {
    let graph = indexed_graph();
    let refused = |built: &dyn Fn(BulkRows<'_>, &mut Vec<Stretch>), expected: &str| {
        let error = refusal_with(&graph, &named(), |load, graph| {
            let rows = load.rows().unwrap();
            let mut all = indexed_stretches(rows, graph, 100, 9);
            built(rows, &mut all);
            all
        });
        assert!(error.contains(expected), "{expected}: {error}");
    };
    // The last stretch is the last cut of the entries.
    refused(
        &|_, built| {
            built.pop();
        },
        NO_PART,
    );
    // An entry no node asks for, after every other: of the last index, then of one past it.
    let stray = |rows: BulkRows<'_>, built: &mut Vec<Stretch>, index: u8| {
        let mut writer = rows.index_entries().unwrap();
        let key = [&[0, 0, 0, index, 0, 0, 0, 0, 1, 1], &[0; 8][..]].concat();
        writer.push(&key).unwrap();
        built.push(writer.finish().unwrap());
    };
    refused(&|rows, built| stray(rows, built, 3), "index entries");
    refused(&|rows, built| stray(rows, built, 4), "not given");
    refused(
        &|rows, built| {
            let made = Made::default();
            let again = run(rows, vec![jobs(&graph, 100, &made).remove(3)], 1);
            built.extend(again);
        },
        "stretches of ids",
    );
    refused(
        &|_, built| {
            let last = built.len() - 1;
            built.swap(last, last - 1);
        },
        ORDER,
    );
}

/// Writes, an index dropped and built again, and maintenance, as any database takes them.
fn live_on(path: &Path) {
    let database = Database::open(path).unwrap();
    let props = || PropMap::from([(PropKeyId(0), Value::Int(1))]);
    let node = database.create_node(vec![LabelId(1)], props()).unwrap();
    database
        .create_edge(node, NodeId(0), RelTypeId(1), props())
        .unwrap();
    database
        .set_node_prop(NodeId(0), PropKeyId(0), Value::Float(1.0))
        .unwrap();
    database.detach_delete(NodeId(1)).unwrap();
    let (label, prop) = (LabelId(1), PropKeyId(0));
    let dropped = database.drop_index(label, prop).unwrap();
    for job in [dropped, database.create_index(label, prop).unwrap()] {
        while database.run_index_job_segment(job, 7).unwrap() == SegmentOutcome::Progressed {}
    }
    database.maintain().unwrap();
    database.verify_consistency_for_test().unwrap();
}

#[test]
fn an_indexed_load_lives_on_like_any_other_database() {
    let graph = indexed_graph();
    let scratch = Scratch::new();
    let (normal, loaded) = (scratch.path("normal"), scratch.path("loaded"));
    normal_indexed_load(&normal, &graph);
    let load = begin(&loaded);
    let built = indexed_stretches(load.rows().unwrap(), &graph, 6, 4);
    load.finish_rows(built, &named(), &Default::default())
        .unwrap();
    live_on(&normal);
    live_on(&loaded);
    let expected = indexed_rows_of(&loaded);
    assert_eq!(expected, indexed_rows_of(&normal));
    let backup = scratch.path("backup");
    Database::open(&loaded).unwrap().backup(&backup).unwrap();
    assert_eq!(indexed_rows_of(&backup), expected);
    let copy = Database::open(&backup).unwrap();
    copy.verify_consistency_for_test().unwrap();
}

/// Loads the fixed graph through a handle on another thread.
fn through_a_handle(load: &BulkLoad) -> Vec<Stretch> {
    let handle = load.rows_handle().unwrap();
    let thread = std::thread::spawn(move || {
        let built = stretches(handle.rows(), &fixed(), 3, 1);
        handle.finish();
        built
    });
    thread.join().unwrap()
}

#[test]
fn a_load_written_through_a_finished_handle_is_published() {
    let scratch = Scratch::new();
    let path = scratch.path("loaded");
    let load = begin(&path);
    let built = through_a_handle(&load);
    load.finish_rows(built, &[], &Default::default()).unwrap();
    Database::open(&path).unwrap().close().unwrap();
}

#[test]
fn a_held_handle_keeps_the_load_from_being_finished_or_removed() {
    for finishing in [true, false] {
        let scratch = Scratch::new();
        let path = scratch.path("loaded");
        let load = begin(&path);
        let built = through_a_handle(&load);
        let held = load.rows_handle().unwrap();
        if finishing {
            let error = load
                .finish_rows(built, &[], &Default::default())
                .unwrap_err()
                .to_string();
            assert!(error.contains("row handle"), "{error}");
            assert!(error.contains("left in place"), "{error}");
        } else {
            drop(load);
        }
        // The folders stay, and nobody else may take the path.
        assert!(path.is_dir() && scratch.path("loaded.import-tmp").is_dir());
        assert!(path_is_claimed_for_test(&path).unwrap());
        assert!(Database::open(&path).is_err());
        held.finish();
        assert!(!path_is_claimed_for_test(&path).unwrap());
    }
}

#[test]
fn a_handle_that_was_not_finished_leaves_a_load_that_is_given_up() {
    for panics in [true, false] {
        let scratch = Scratch::new();
        let path = scratch.path("loaded");
        let load = begin(&path);
        let built = through_a_handle(&load);
        let handle = load.rows_handle().unwrap();
        let ended = std::thread::spawn(move || {
            let _writer = handle.rows().nodes(0).unwrap();
            assert!(!panics, "a worker that fails");
        });
        assert_eq!(ended.join().is_err(), panics);
        let error = load
            .finish_rows(built, &[], &Default::default())
            .unwrap_err()
            .to_string();
        assert!(error.contains("given up"), "{error}");
        assert!(!path.exists() && !scratch.path("loaded.import-tmp").exists());
        assert!(!path_is_claimed_for_test(&path).unwrap());
    }
}

#[test]
fn a_handle_writes_after_its_load_was_dropped() {
    let scratch = Scratch::new();
    let path = scratch.path("loaded");
    let load = begin(&path);
    let handle = load.rows_handle().unwrap();
    drop(load);
    let mut writer = handle.rows().nodes(0).unwrap();
    writer
        .push(&[LabelId(0)], PropMap::new(), &[], |_| Ok(()))
        .unwrap();
    writer.finish().unwrap();
    handle.finish();
    assert!(path.is_dir() && scratch.path("loaded.import-tmp").is_dir());
    assert!(!path_is_claimed_for_test(&path).unwrap());
}

/// The handle goes between the failure and the drop of the load, when removing would work again.
#[test]
fn folders_said_to_stay_are_not_removed_by_the_drop_that_follows() {
    let scratch = Scratch::new();
    let path = scratch.path("loaded");
    let mut load = begin(&path);
    let built = through_a_handle(&load);
    let held = load.rows_handle().unwrap();
    load.after_given_up_for_test(Box::new(move || held.finish()));
    let error = load
        .finish_rows(built, &[], &Default::default())
        .unwrap_err()
        .to_string();
    assert!(error.contains("left in place"), "{error}");
    assert!(path.is_dir() && scratch.path("loaded.import-tmp").is_dir());
    assert!(!path_is_claimed_for_test(&path).unwrap());
}

#[test]
fn a_cancel_stops_a_publish_until_the_marker_is_removed() {
    let graph = indexed_graph();
    for (at, completes) in [
        (BulkStep::BeforeIngest, false),
        (BulkStep::BeforeVerify, false),
        (BulkStep::BeforeDrop, false),
        (BulkStep::AfterDrop, true),
    ] {
        let scratch = Scratch::new();
        let loaded = scratch.path("loaded");
        let cancel = CancellationToken::new();
        let token = cancel.clone();
        let seen = Arc::new(Mutex::new(Vec::new()));
        let steps = Arc::clone(&seen);
        let hook = Box::new(move |step, _: &Path| {
            steps.lock().unwrap().push(step);
            if step == at {
                token.cancel();
            }
            Ok(())
        });
        let load = BulkLoad::begin_for_test(&loaded, hook, BulkEngineSettings::default()).unwrap();
        let built = indexed_stretches(load.rows().unwrap(), &graph, 5, 3);
        let done = load.finish_rows(built, &named(), &cancel);
        if completes {
            done.unwrap();
            drop(Database::open(&loaded).unwrap());
            continue;
        }
        let failure = done.unwrap_err();
        assert!(matches!(failure.error, StorageError::Cancelled), "{at:?}");
        assert!(failure.left.is_empty(), "{:?}", failure.left);
        assert!(!loaded.exists(), "{at:?}");
        // The check itself stops: it is not only refused once it has ended.
        if at == BulkStep::BeforeVerify {
            assert!(!seen.lock().unwrap().contains(&BulkStep::AfterVerify));
        }
    }
}
