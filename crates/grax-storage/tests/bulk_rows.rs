//! A load built row by row holds what a normal load of the same graph holds.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use grax_core::{LabelId, NodeId, PropKeyId, PropMap, RelTypeId, Value};
use grax_storage::{
    BulkEngineSettings, BulkLoad, BulkRows, Database, DictKind, EdgeRecord, NodeRecord,
    StorageError, Stretch,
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
    run(rows, jobs(graph, size), workers)
}

fn jobs(graph: &Graph, size: usize) -> Vec<Job<'_>> {
    let mut jobs: Vec<Job<'_>> = vec![
        Box::new(|rows| rows.names(DictKind::Label, &LABELS)),
        Box::new(|rows| rows.names(DictKind::RelType, &TYPES)),
        Box::new(|rows| rows.names(DictKind::PropKey, &KEYS)),
    ];
    for (chunk, nodes) in graph.nodes.chunks(size).enumerate() {
        jobs.push(Box::new(move |rows| {
            let mut writer = rows.nodes((chunk * size) as u64)?;
            for (ids, picked) in nodes {
                let stored = writer.push(&labels(ids), props(picked))?;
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
                    writer.push(NodeId(node), RelTypeId(ty), edge, NodeId(other))?;
                }
                writer.finish()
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
    load.finish_rows(built).unwrap();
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
const NO_PART: &str = "a table file of this load is in no part";

/// What a load of `built` is refused with; nothing may be left of it.
fn refusal(graph: &Graph, built: impl FnOnce(&BulkLoad, &Graph) -> Vec<Stretch>) -> String {
    let scratch = Scratch::new();
    let database = scratch.path("loaded");
    let load = begin(&database);
    let built = built(&load, graph);
    let error = load.finish_rows(built).unwrap_err().to_string();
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
                assert_eq!(built.len(), 32);
                built.remove(start + at);
                built
            });
            assert!(error.contains(expected), "{start}+{at} left out: {error}");
        }
        let error = refusal(&graph, |load, graph| {
            let rows = load.rows().unwrap();
            let mut built = stretches(rows, graph, 1, 1);
            let again = vec![jobs(graph, 1).remove(start)];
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
        writer.push(&[], PropMap::new()).unwrap();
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
    load.finish_rows(built).unwrap();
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
    load.finish_rows(built).unwrap();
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
