//! An import is compared with the same graph written the ordinary way, through what a database
//! answers.

use std::cell::{Cell, RefCell};
use std::collections::BTreeSet;
use std::fmt::Write as _;
use std::fs;
use std::ops::Bound;
use std::sync::atomic::{AtomicU64, Ordering};

use grax_core::{EdgeId, LabelId, NodeId, PropMap, RelTypeId, Value};
use grax_storage::{
    order_key, Database, IndexReadProduct, SegmentOutcome, TopologyReadProduct,
    TraversalScanProduct,
};

use super::*;
use crate::{GroupKind, Options, VolumeRoom};

mod random;

const COLUMNS: [(&str, &str); 18] = [
    ("k", "int"),
    ("s", "string"),
    ("f", "float"),
    ("b", "boolean"),
    ("tiny", "byte"),
    ("sh", "short"),
    ("c", "char"),
    ("l", "long"),
    ("d", "double"),
    ("ints", "int[]"),
    ("strs", "string[]"),
    ("flags", "boolean[]"),
    ("reals", "double[]"),
    ("bytes", "byte[]"),
    ("shorts", "short[]"),
    ("longs", "long[]"),
    ("floats", "float[]"),
    ("chars", "char[]"),
];
const LABELS: [&str; 4] = ["A", "B", "C", "Z"];
const TYPES: [&str; 3] = ["T", "U", "V"];
/// Some on labels nodes share, one on a label and one on a property that no file has.
const INDEXES: [(&str, &str); 6] = [
    ("A", "k"),
    ("B", "k"),
    ("B", "s"),
    ("B", "f"),
    ("Z", "k"),
    ("A", "unused"),
];

type Props = Vec<(&'static str, Value)>;

struct Graph {
    nodes: Vec<(Vec<&'static str>, Props)>,
    edges: Vec<(u64, u64, &'static str, Props)>,
}

/// What row `row` has in the column `name`.
fn value(name: &str, row: u64) -> Option<Value> {
    let number = row as i64;
    let every = |n: u64| row.is_multiple_of(n);
    let list = |length: i64, item: &dyn Fn(i64) -> Value| {
        Some(Value::List((0..length).map(item).collect()))
    };
    match name {
        "k" => (!every(3)).then_some(Value::Int(number % 7)),
        "s" => every(2).then(|| Value::Str(format!("v{}", row % 5))),
        "f" => every(4).then_some(Value::Float((row % 9) as f64 + 0.5)),
        "b" => every(5).then_some(Value::Bool(every(2))),
        "tiny" => every(11).then_some(Value::Int(number % 100)),
        "sh" => every(13).then_some(Value::Int(number * 3 % 30_000)),
        "c" => every(17).then(|| Value::Str("é".into())),
        "l" => every(19).then_some(Value::Int(i64::MIN + number)),
        "d" => every(23).then_some(Value::Float(-2.5e100)),
        // One row has a list that no single record of the sorts holds.
        "ints" if row == 1 => list(20_000, &Value::Int),
        "ints" => every(29)
            .then(|| list(number % 5 + 1, &Value::Int))
            .flatten(),
        "strs" if row == 2 => list(3000, &|at| Value::Str(format!("item {at}"))),
        "strs" => every(31)
            .then(|| list(2, &|at| Value::Str(format!("{at}"))))
            .flatten(),
        "flags" => every(37)
            .then(|| list(2, &|at| Value::Bool(at == 0)))
            .flatten(),
        "reals" => every(41).then(|| list(1, &|_| Value::Float(1.5))).flatten(),
        "bytes" | "shorts" | "longs" => every(43).then(|| list(3, &Value::Int)).flatten(),
        "floats" => every(47)
            .then(|| list(2, &|_| Value::Float(0.25)))
            .flatten(),
        "chars" => every(53)
            .then(|| list(2, &|_| Value::Str("c".into())))
            .flatten(),
        _ => None,
    }
}

fn props(row: u64) -> Props {
    let found = COLUMNS.iter();
    found
        .filter_map(|&(name, _)| Some((name, value(name, row)?)))
        .collect()
}

fn labels(node: u64) -> Vec<&'static str> {
    match node % 6 {
        0 => vec![],
        1 => vec!["A"],
        2 => vec!["B"],
        3 => vec!["A", "B"],
        4 => vec!["C"],
        _ => vec!["A", "B", "C"],
    }
}

/// A node with very many edges both ways, two nodes with many edges between them, self-loops,
/// and nodes with several types going out and coming in.
fn ends(edge: u64, nodes: u64) -> (u64, u64) {
    match edge % 8 {
        0 | 1 => (0, edge % nodes),
        2 => (edge % nodes, 0),
        3 => (7, 8),
        4 => (edge % 50, edge % 50),
        _ => ((edge * 13) % nodes, (edge * 7) % (nodes - 1)),
    }
}

fn graph(nodes: u64, edges: u64, labelled: bool) -> Graph {
    let node = |node| {
        let labels = if labelled { labels(node) } else { Vec::new() };
        (labels, props(node))
    };
    let edge = |edge| {
        let (from, to) = ends(edge, nodes);
        let ty = TYPES[(edge / 3 % 3) as usize];
        (from, to, ty, props(edge))
    };
    Graph {
        nodes: (0..nodes).map(node).collect(),
        edges: (0..edges).map(edge).collect(),
    }
}

fn cell(value: &Value) -> String {
    match value {
        Value::Bool(value) => value.to_string(),
        Value::Int(value) => value.to_string(),
        Value::Float(value) => format!("{value:?}"),
        Value::Str(value) => value.clone(),
        Value::List(items) => items.iter().map(cell).collect::<Vec<_>>().join(";"),
        other => panic!("no cell holds {other:?}"),
    }
}

/// Quoted where it has to be: an empty field would be no value.
fn field(text: &str) -> String {
    match text.is_empty() || text.contains([',', '"']) {
        true => format!("\"{}\"", text.replace('"', "\"\"")),
        false => text.to_owned(),
    }
}

fn cells(props: &Props) -> String {
    let of = |(name, _): &(&str, &str)| {
        let found = props.iter().find(|(has, _)| has == name);
        found.map_or_else(String::new, |(_, value)| field(&cell(value)))
    };
    COLUMNS.iter().map(of).collect::<Vec<_>>().join(",")
}

struct Scratch(PathBuf);

impl Scratch {
    fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let number = NEXT.fetch_add(1, Ordering::Relaxed);
        let name = format!("grax-import-{}-{number}", std::process::id());
        let dir = std::env::temp_dir().join(name);
        fs::create_dir(&dir).unwrap();
        Self(dir)
    }

    /// Writes the files of `graph` and imports them into `name`.
    fn import(
        &self,
        graph: &Graph,
        name: &str,
        indexes: &[(&str, &str)],
        settings: &ImportSettings<'_>,
    ) -> Result<ImportReport, LoadError> {
        // Small ranges, so that there are many of them.
        let cut = (64 << 10, 1 << 10);
        self.import_cut(graph, &[], name, indexes, settings, cut)
    }

    /// As [`Scratch::import`], with the bytes of a piece and the edge ids of a range. Each
    /// line of `extra` goes into the relationship file ahead of the edge of its number.
    fn import_cut(
        &self,
        graph: &Graph,
        extra: &[(usize, String)],
        name: &str,
        indexes: &[(&str, &str)],
        settings: &ImportSettings<'_>,
        (piece_bytes, edge_range): (usize, u64),
    ) -> Result<ImportReport, LoadError> {
        let header: Vec<_> = COLUMNS.iter().map(|(n, t)| format!("{n}:{t}")).collect();
        let header = header.join(",");
        let mut nodes = format!(":ID,:LABEL,{header}\n");
        for (at, (labels, props)) in graph.nodes.iter().enumerate() {
            writeln!(nodes, "n{at},{},{}", labels.join(";"), cells(props)).unwrap();
        }
        let mut edges = format!(":START_ID,:END_ID,:TYPE,{header}\n");
        let mut extra = extra.iter().peekable();
        for (at, (from, to, ty, props)) in graph.edges.iter().enumerate() {
            while let Some((_, line)) = extra.next_if(|(ahead, _)| *ahead <= at) {
                writeln!(edges, "{line}").unwrap();
            }
            writeln!(edges, "n{from},n{to},{ty},{}", cells(props)).unwrap();
        }
        let after: Vec<_> = extra.map(|(_, line)| line).collect();
        let none = graph.edges.is_empty() && after.is_empty();
        for line in after {
            writeln!(edges, "{line}").unwrap();
        }
        let mut spaces = Spaces::default();
        let mut source = |file: &str, text: String, kind| {
            let path = self.0.join(format!("{name}-{file}"));
            fs::write(&path, text).unwrap();
            let options = Options {
                piece_bytes,
                ..Options::default()
            };
            Source::open(vec![path], kind, options, &mut spaces).unwrap()
        };
        let labels = Vec::new();
        let nodes = source("nodes.csv", nodes, GroupKind::Nodes { labels });
        let kind = GroupKind::Relationships { rel_type: None };
        let edges = match none {
            true => Vec::new(),
            false => vec![source("edges.csv", edges, kind)],
        };
        let indexes: Vec<_> = indexes
            .iter()
            .map(|&(label, property)| IndexName {
                label: label.into(),
                property: property.into(),
            })
            .collect();
        let sources = (vec![nodes], edges, &spaces);
        import_within(&self.0.join(name), sources, &indexes, settings, edge_range)
    }

    fn gone(&self, name: &str) -> bool {
        let work = self.0.join(format!("{name}.import-tmp"));
        !self.0.join(name).exists() && !work.exists()
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn settings<'a>(
    memory: usize,
    threads: usize,
    cancel: &'a CancellationToken,
    progress: &'a dyn Fn(ImportStep),
) -> ImportSettings<'a> {
    ImportSettings {
        memory,
        threads,
        cancel,
        progress,
        counts: Box::leak(Box::default()),
        temp: None,
        free: &|_| Ok(u64::MAX),
        room: &|_| {},
        require_room: true,
        skip: None,
    }
}

fn written_normally(path: &Path, graph: &Graph, indexes: &[(&str, &str)]) -> Database {
    let database = Database::create(path).unwrap();
    for nodes in graph.nodes.chunks(200) {
        let txn = database.begin_write().unwrap();
        for (labels, props) in nodes {
            let labels = labels
                .iter()
                .map(|l| txn.intern_label(l).unwrap())
                .collect();
            let props: PropMap = props
                .iter()
                .map(|(name, value)| (txn.intern_propkey(name).unwrap(), value.clone()))
                .collect();
            txn.create_node(labels, props).unwrap();
        }
        txn.commit().unwrap();
    }
    for edges in graph.edges.chunks(200) {
        let txn = database.begin_write().unwrap();
        for (from, to, ty, props) in edges {
            let ty = txn.intern_reltype(ty).unwrap();
            let props: PropMap = props
                .iter()
                .map(|(name, value)| (txn.intern_propkey(name).unwrap(), value.clone()))
                .collect();
            txn.create_edge(NodeId(*from), NodeId(*to), ty, props)
                .unwrap();
        }
        txn.commit().unwrap();
    }
    for (label, prop) in indexes {
        let txn = database.begin_write().unwrap();
        let label = txn.intern_label(label).unwrap();
        let prop = txn.intern_propkey(prop).unwrap();
        txn.commit().unwrap();
        let job = database.create_index(label, prop).unwrap();
        while database.run_index_job_segment(job, 500).unwrap() == SegmentOutcome::Progressed {}
    }
    database
}

/// What a database answers about a graph of `nodes` nodes and `edges` edges, a line an answer,
/// with names in the place of their ids.
fn answers(database: &Database, nodes: u64, edges: u64) -> Vec<String> {
    let read = database.snapshot_read().unwrap();
    let id = |kind, name| read.dict_id_raw(kind, name).unwrap();
    let name = |kind, id| read.dict_name_raw(kind, id).unwrap().unwrap();
    let named = |props: PropMap| {
        let mut named: Vec<_> = props
            .into_iter()
            .map(|(key, value)| format!("{}={value:?}", name(DictKind::PropKey, key.0)))
            .collect();
        named.sort();
        named.join(" ")
    };
    let mut lines = vec![format!(
        "nodes {} edges {} highest degree {}",
        read.node_count().unwrap(),
        read.edge_count().unwrap(),
        read.max_degree_upper_bound().unwrap(),
    )];
    let all: Result<Vec<_>, _> = read.all_nodes_cursor(None).unwrap().collect();
    lines.push(format!("all {:?}", all.unwrap()));
    for label in LABELS {
        if let Some(label_id) = id(DictKind::Label, label) {
            let count = read.label_cardinality(LabelId(label_id)).unwrap();
            let found: Result<Vec<_>, _> = read.label_cursor(label_id, None).unwrap().collect();
            lines.push(format!("label {label} {count} {:?}", found.unwrap()));
        }
    }
    let types: Vec<_> = TYPES
        .iter()
        .filter_map(|&ty| Some((ty, id(DictKind::RelType, ty)?)))
        .collect();
    for &(ty, ty_id) in &types {
        let count = read.reltype_count(RelTypeId(ty_id)).unwrap();
        lines.push(format!("type {ty} {count}"));
    }
    for node in 0..nodes {
        let stored = database.node(NodeId(node)).unwrap().unwrap();
        let labels = stored.labels.iter();
        let mut labels: Vec<_> = labels.map(|l| name(DictKind::Label, l.0)).collect();
        labels.sort();
        lines.push(format!("node {node} {labels:?} {}", named(stored.props)));
        let mut neighbours = BTreeSet::from([(node + 1) % nodes]);
        for (direction, incoming) in [(0, false), (1, true)] {
            let cursor = match incoming {
                false => read.out_cursor(node, None, None),
                true => read.in_cursor(node, None, None),
            };
            let rows: Result<Vec<_>, _> = cursor.unwrap().collect();
            let mut rows: Vec<_> = rows
                .unwrap()
                .into_iter()
                .map(|(edge, other, ty)| (edge, other, name(DictKind::RelType, ty)))
                .collect();
            rows.sort();
            neighbours.extend(rows.iter().map(|row| row.1));
            let degree = read.degree(node, direction, None).unwrap();
            lines.push(format!("{node} {direction} {degree} {rows:?}"));
            for &(ty, ty_id) in &types {
                let degree = read.degree(node, direction, Some(ty_id)).unwrap();
                lines.push(format!("{node} {direction} {ty} {degree}"));
            }
        }
        let loops = read.self_loop_degree(node, None).unwrap();
        let by_type = types
            .iter()
            .map(|&(_, ty)| read.self_loop_degree(node, Some(ty)).unwrap());
        lines.push(format!(
            "{node} loops {loops} {:?}",
            by_type.collect::<Vec<_>>()
        ));
        for other in neighbours {
            for outgoing in [true, false] {
                let mut found: Vec<_> = read
                    .pair(node, other, None, outgoing)
                    .unwrap()
                    .into_iter()
                    .map(|(edge, ty)| (edge, name(DictKind::RelType, ty)))
                    .collect();
                found.sort();
                lines.push(format!("pair {node} {other} {outgoing} {found:?}"));
            }
        }
    }
    for edge in 0..edges {
        let stored = database.edge(EdgeId(edge)).unwrap().unwrap();
        let ty = name(DictKind::RelType, stored.ty.0);
        let ends = (stored.src.0, stored.dst.0);
        lines.push(format!("edge {edge} {ends:?} {ty} {}", named(stored.props)));
    }
    assert!(database.node(NodeId(nodes)).unwrap().is_none());
    assert!(database.edge(EdgeId(edges)).unwrap().is_none());
    for (label, prop) in INDEXES {
        let (label_id, prop_id) = (id(DictKind::Label, label), id(DictKind::PropKey, prop));
        let found = label_id
            .zip(prop_id)
            .and_then(|(label, prop)| read.index_definition(label, prop).unwrap());
        let Some((index, generation)) = found else {
            lines.push(format!("index {label} {prop} none"));
            continue;
        };
        let (index, generation) = (index.get(), generation.get());
        let catalog = read.index_catalog(index, generation).unwrap().unwrap();
        lines.push(format!(
            "index {label} {prop} {:?} {} entries of {} values",
            catalog.state,
            read.index_entry_count(index, generation).unwrap(),
            read.index_distinct_count(index, generation).unwrap(),
        ));
        let under = |low: &[u8], high: &[u8]| {
            let bounds = (Bound::Included(low), Bound::Excluded(high));
            let cursor = read.prop_index_cursor(bounds.0, bounds.1, None).unwrap();
            cursor.collect::<Result<Vec<_>, _>>().unwrap()
        };
        let start = |generation: u32| [index.to_be_bytes(), generation.to_be_bytes()].concat();
        lines.push(format!(
            "all of it {:?}",
            under(&start(generation), &start(generation + 1))
        ));
        let values: BTreeSet<_> = (0..nodes)
            .filter_map(|node| value(prop, node))
            .map(|value| order_key::encode(&value).unwrap())
            .collect();
        for key in values {
            let low = [start(generation), key].concat();
            let high = [&low[..], &[0xff; 9]].concat();
            lines.push(format!("one value {:?}", under(&low, &high)));
        }
    }
    database.verify_consistency_for_test().unwrap();
    lines
}

fn assert_same(found: &[String], expected: &[String], case: &str) {
    for (found, expected) in found.iter().zip(expected) {
        assert_eq!(found, expected, "{case}");
    }
    assert_eq!(found.len(), expected.len(), "{case}");
}

/// The least memory the plan of an import accepts, as its refusal names it.
fn least_memory(scratch: &Scratch) -> usize {
    let cancel = CancellationToken::new();
    let none = settings(0, 5, &cancel, &|_| {});
    let small = graph(3, 3, true);
    let refused = scratch.import(&small, "refused", &[], &none);
    assert!(scratch.gone("refused"));
    let refused = refused.unwrap_err().to_string();
    let mut words = refused.split(' ');
    words.find_map(|word| word.parse().ok()).unwrap()
}

/// Imports `graph` with several threads, with one, and with the least memory, and compares each
/// with the graph written the ordinary way, before and after a further write.
fn compare(graph: &Graph, indexes: &[(&str, &str)]) {
    let scratch = Scratch::new();
    let (nodes, edges) = (graph.nodes.len() as u64, graph.edges.len() as u64);
    let normal = written_normally(&scratch.0.join("normal"), graph, indexes);
    let expected = answers(&normal, nodes, edges);
    // Writes that use every counter, and reads by name what they made.
    let written_after = |database: &Database| {
        let txn = database.begin_write().unwrap();
        let label = txn.intern_label("New").unwrap();
        let shared = txn.intern_label("A").unwrap();
        let ty = txn.intern_reltype("NEW").unwrap();
        let fresh = txn.intern_propkey("fresh").unwrap();
        let k = txn.intern_propkey("k").unwrap();
        let props = PropMap::from([(k, Value::Int(3)), (fresh, Value::Int(1))]);
        let node = txn.create_node(vec![label, shared], props).unwrap();
        let props = PropMap::from([(fresh, Value::Int(2))]);
        let edge = txn.create_edge(NodeId(0), node, ty, props).unwrap();
        txn.commit().unwrap();
        database.set_node_prop(NodeId(1), k, Value::Int(3)).unwrap();
        let made = database.create_index_named("New", "fresh").unwrap();
        let job = made.job_id;
        while database.run_index_job_segment(job, 500).unwrap() == SegmentOutcome::Progressed {}
        let read = database.snapshot_read().unwrap();
        let new = read.label_cursor(label.get(), None).unwrap();
        let new: Vec<_> = new.map(Result::unwrap).collect();
        drop(read);
        let mut after = vec![format!(
            "{label:?} {shared:?} {ty:?} {fresh:?} {k:?} {node:?} {edge:?} {made:?} {new:?}"
        )];
        after.extend(answers(database, nodes + 1, edges + 1));
        after
    };
    let next = written_after(&normal);
    let cancel = CancellationToken::new();
    let least = least_memory(&scratch);
    for (case, threads, memory) in [
        ("several", 5, 1600 << 20),
        ("one", 1, 1600 << 20),
        ("least", 5, least),
    ] {
        let steps = RefCell::new(Vec::new());
        let progress = |step| steps.borrow_mut().push(step);
        let settings = settings(memory, threads, &cancel, &progress);
        let report = scratch.import(graph, case, indexes, &settings).unwrap();
        assert_eq!((report.nodes, report.relationships), (nodes, edges));
        assert_eq!(
            report.threads,
            if case == "several" { 5 } else { 1 },
            "{case}"
        );
        assert!(report.sorts_merged_first.is_empty(), "{report:?}");
        assert!(report.work_folder_left.is_none(), "{report:?}");
        let timed: Vec<_> = report.times.iter().map(|&(step, _)| step).collect();
        assert_eq!(timed, *steps.borrow());
        assert_eq!(timed.len(), 8);
        assert!(!scratch.0.join(format!("{case}.import-tmp")).exists());
        let database = Database::open(scratch.0.join(case)).unwrap();
        assert_same(&answers(&database, nodes, edges), &expected, case);
        assert_same(&written_after(&database), &next, case);
    }
}

#[test]
fn an_import_answers_as_the_graph_written_normally_does() {
    compare(&graph(600, 12_000, true), &INDEXES);
}

#[test]
fn an_import_without_relationships_answers_as_a_normal_write_does() {
    compare(&graph(600, 0, true), &INDEXES);
}

#[test]
fn an_import_without_labels_or_indexes_answers_as_a_normal_write_does() {
    compare(&graph(300, 3000, false), &[]);
}

#[test]
fn a_cancel_at_any_step_leaves_nothing() {
    let scratch = Scratch::new();
    let graph = graph(300, 3000, true);
    for at in [
        ImportStep::Nodes,
        ImportStep::Relationships,
        ImportStep::Joins,
        ImportStep::Indexes,
        ImportStep::Edges,
        ImportStep::Adjacencies,
        ImportStep::Pairs,
        ImportStep::Publish,
    ] {
        let cancel = CancellationToken::new();
        let token = cancel.clone();
        let progress = move |step| {
            if step == at {
                token.cancel();
            }
        };
        let settings = settings(1600 << 20, 5, &cancel, &progress);
        let done = scratch.import(&graph, "stopped", &INDEXES, &settings);
        assert!(matches!(done, Err(LoadError::Cancelled)), "{at:?} {done:?}");
        assert!(scratch.gone("stopped"), "{at:?}");
    }
}

#[test]
fn an_import_that_fails_while_publishing_leaves_nothing() {
    let scratch = Scratch::new();
    let graph = graph(300, 3000, true);
    let work = scratch.0.join("failed.import-tmp");
    // A table file is taken away before the engine is given the files.
    let progress = |step| {
        if step == ImportStep::Publish {
            let mut files = fs::read_dir(&work).unwrap();
            let table = files.next().unwrap().unwrap().path();
            fs::remove_file(table).unwrap();
        }
    };
    let cancel = CancellationToken::new();
    let failing = settings(1600 << 20, 5, &cancel, &progress);
    let done = scratch.import(&graph, "failed", &INDEXES, &failing);
    assert!(matches!(done, Err(LoadError::Storage(_))), "{done:?}");
    assert!(scratch.gone("failed"), "{done:?}");
    // The same path takes the next import.
    let settings = settings(1600 << 20, 5, &cancel, &|_| {});
    let done = scratch.import(&graph, "failed", &INDEXES, &settings);
    assert_eq!(done.unwrap().nodes, 300);
}

#[test]
fn what_a_stopped_import_cannot_remove_is_named_with_its_error() {
    let scratch = Scratch::new();
    let graph = graph(300, 3000, true);
    // Stopped while the sorts are used, and while the database is published.
    for at in [ImportStep::Joins, ImportStep::Publish] {
        let name = format!("{at:?}");
        let work = scratch.0.join(format!("{name}.import-tmp"));
        let cancel = CancellationToken::new();
        let (token, foreign) = (cancel.clone(), work.join("not-the-imports"));
        let progress = move |step| {
            if step == at {
                fs::write(&foreign, "").unwrap();
                token.cancel();
            }
        };
        let settings = settings(1600 << 20, 5, &cancel, &progress);
        let done = scratch.import(&graph, &name, &INDEXES, &settings);
        let Err(LoadError::Left { error, left }) = done else {
            panic!("{done:?}");
        };
        assert!(matches!(*error, LoadError::Cancelled), "{error:?}");
        let said = format!("left in place: {}", work.canonicalize().unwrap().display());
        assert_eq!(left, [said]);
        assert!(work.join("not-the-imports").exists());
        assert!(!scratch.0.join(&name).exists());
    }
}

#[test]
fn more_indexes_than_an_import_builds_are_refused() {
    let scratch = Scratch::new();
    let graph = graph(30, 0, true);
    let names: Vec<_> = (0..=1000).map(|n| format!("p{n}")).collect();
    let indexes: Vec<_> = names.iter().map(|name| ("A", name.as_str())).collect();
    let cancel = CancellationToken::new();
    let settings = settings(1600 << 20, 5, &cancel, &|_| {});
    let done = scratch.import(&graph, "many", &indexes, &settings);
    let said = done.unwrap_err().to_string();
    let expected = "the index :A(p1000): more than 1000 indexes are asked for";
    assert_eq!(said, expected);
    assert!(scratch.gone("many"));
    scratch
        .import(&graph, "many", &indexes[..1000], &settings)
        .unwrap();
}

/// The files an import of `graph` with indexes is run on, with the room on disk as `free` says.
fn run_room(
    scratch: &Scratch,
    name: &str,
    temp: Option<&Path>,
    free: &dyn Fn(&Path) -> io::Result<u64>,
    require_room: bool,
) -> (Result<ImportReport, LoadError>, Vec<StepRoom>, ImportCounts) {
    let graph = graph(300, 3000, true);
    let told = RefCell::new(Vec::new());
    let room = |step: &StepRoom| told.borrow_mut().push(step.clone());
    let counts = ImportCounts::default();
    let cancel = CancellationToken::new();
    let done = {
        let settings = ImportSettings {
            temp,
            free,
            room: &room,
            require_room,
            skip: None,
            counts: &counts,
            ..settings(1600 << 20, 2, &cancel, &|_| {})
        };
        scratch.import(&graph, name, &INDEXES, &settings)
    };
    (done, told.into_inner(), counts)
}

#[test]
fn a_step_that_has_no_room_is_refused_before_it_writes() {
    let scratch = Scratch::new();
    let (done, told, _) = run_room(&scratch, "full", None, &|_| Ok(1), true);
    let error = done.unwrap_err();
    let LoadError::NoRoom { step, free: 1, .. } = error else {
        panic!("{error}");
    };
    assert_eq!(step, ImportStep::Joins);
    // 25 bytes of each of the 3,000 relationships.
    assert_eq!((told.len(), told[0].volumes[0].need), (1, 75_000));
    assert!(scratch.gone("full"));

    // Unless it is only to be told; and nothing is refused that cannot be found out.
    let full: &dyn Fn(&Path) -> io::Result<u64> = &|_| Ok(1);
    let unknown: &dyn Fn(&Path) -> io::Result<u64> = &|_| Err(io::ErrorKind::Unsupported.into());
    for (name, free, required) in [("told", full, false), ("unknown", unknown, true)] {
        let (done, told, counts) = run_room(&scratch, name, None, free, required);
        let report = done.unwrap();
        assert_eq!(counts.nodes.load(Ordering::Relaxed), report.nodes);
        let relationships = counts.relationships.load(Ordering::Relaxed);
        assert_eq!(relationships, report.relationships);
        let steps: Vec<_> = told.iter().map(|room| room.step).collect();
        assert_eq!(
            steps,
            [
                ImportStep::Joins,
                ImportStep::Indexes,
                ImportStep::Edges,
                ImportStep::Adjacencies,
                ImportStep::Pairs,
                ImportStep::Publish,
            ]
        );
        let folder = scratch.0.canonicalize().unwrap();
        let beside = |v: &VolumeRoom| v.need > 0 && v.folder == folder;
        assert!(told.iter().all(|room| room.volumes.iter().all(beside)));
    }
}

#[test]
fn the_sorts_go_below_a_folder_that_is_given_and_leave_nothing_there() {
    let scratch = Scratch::new();
    let temp = scratch.0.join("elsewhere");
    fs::create_dir(&temp).unwrap();
    let seen = Cell::new(false);
    let free = |_: &Path| {
        seen.set(seen.get() || temp.join("made.import-sorts").exists());
        Ok(u64::MAX)
    };
    let (done, _, _) = run_room(&scratch, "made", Some(&temp), &free, true);
    assert!(done.unwrap().sort_folder_left.is_none());
    // Gone, and no longer this import's.
    let cancel = CancellationToken::new();
    let owned = Cell::new(false);
    let counts: &ImportCounts = Box::leak(Box::default());
    let watched = |step| {
        if step == ImportStep::Pairs {
            owned.set(counts.sorts_made.load(Ordering::SeqCst));
        }
    };
    let settings_of_made = ImportSettings {
        temp: Some(&temp),
        counts,
        ..settings(1600 << 20, 2, &cancel, &watched)
    };
    let small = graph(30, 30, true);
    scratch
        .import(&small, "owned", &[], &settings_of_made)
        .unwrap();
    assert!(owned.get() && !counts.sorts_made.load(Ordering::SeqCst));
    assert!(counts.database_made.load(Ordering::SeqCst));
    assert!(seen.get());
    assert_eq!(fs::read_dir(&temp).unwrap().count(), 0);

    // One that cannot be removed is named by the import that made it, by the folder that the
    // caller's link led to.
    #[cfg(unix)]
    let link = {
        let link = temp.with_extension("link");
        std::os::unix::fs::symlink(&temp, &link).unwrap();
        link
    };
    #[cfg(not(unix))]
    let link = temp.clone();
    let kept = fs::canonicalize(&temp).unwrap().join("stays.import-sorts");
    let strange = |step| {
        if step == ImportStep::Pairs {
            fs::write(kept.join("not-mine"), "x").unwrap();
        }
    };
    let cancel = CancellationToken::new();
    let settings = ImportSettings {
        temp: Some(&link),
        ..settings(1600 << 20, 2, &cancel, &strange)
    };
    let report = scratch.import(&graph(300, 3000, true), "stays", &INDEXES, &settings);
    assert_eq!(report.unwrap().sort_folder_left.as_ref(), Some(&kept));
    fs::remove_dir_all(&kept).unwrap();

    // A folder of that name is somebody else's: it is refused and left.
    let taken = temp.join("taken.import-sorts");
    fs::create_dir(&taken).unwrap();
    fs::write(taken.join("kept"), "x").unwrap();
    let (done, _, _) = run_room(&scratch, "taken", Some(&temp), &free, true);
    let error = done.unwrap_err().to_string();
    assert!(
        error.contains("taken.import-sorts is already there"),
        "{error}"
    );
    assert!(taken.join("kept").exists() && scratch.gone("taken"));
    let missing = scratch.0.join("absent");
    let (done, _, _) = run_room(&scratch, "nowhere", Some(&missing), &free, true);
    let error = done.unwrap_err().to_string();
    assert!(error.contains("absent: No such file"), "{error}");
    assert!(scratch.gone("nowhere"));
    let file = taken.join("kept");
    let (done, _, _) = run_room(&scratch, "filed", Some(&file), &free, true);
    assert!(done.unwrap_err().to_string().ends_with("is not a folder"));
    assert!(scratch.gone("filed"));
}

#[test]
fn a_refused_step_has_neither_begun_nor_written() {
    let scratch = Scratch::new();
    let graph = graph(300, 3000, true);
    let work = scratch.0.canonicalize().unwrap().join("full.import-tmp");
    let steps = RefCell::new(Vec::new());
    let progress = |step| steps.borrow_mut().push(step);
    // Full when the step after the indexes is asked about, with what that step would have
    // written looked for then.
    let written = Cell::new(None);
    let free = |_: &Path| {
        if steps.borrow().last() != Some(&ImportStep::Indexes) {
            return Ok(u64::MAX);
        }
        let sorts = fs::read_dir(work.join("sorts")).unwrap().flatten();
        let names = sorts.map(|file| file.file_name().into_string().unwrap());
        let runs = names.filter(|n| n.starts_with("out-") || n.starts_with("in-"));
        written.set(Some(runs.count()));
        Ok(1)
    };
    let cancel = CancellationToken::new();
    let settings = ImportSettings {
        free: &free,
        ..settings(1600 << 20, 2, &cancel, &progress)
    };
    let error = scratch.import(&graph, "full", &INDEXES, &settings);
    let error = error.unwrap_err();
    let LoadError::NoRoom { step, .. } = error else {
        panic!("{error}");
    };
    assert_eq!(step, ImportStep::Edges);
    // Asked when nothing of the step was there, and refused before it was announced.
    assert_eq!(written.get(), Some(0));
    assert_eq!(steps.borrow().last(), Some(&ImportStep::Indexes));
    assert!(scratch.gone("full"));
}

#[test]
fn relationships_without_a_node_are_left_out_up_to_the_tolerance_and_listed() {
    let graph = graph(50, 200, true);
    let cells = cells(&Props::new());
    let line = |from: &str, to: &str| format!("{from},{to},T,{cells}");
    let mut extra = vec![
        (0, line("x", "n1")),
        (7, line("n1", "\"y\t\\\"")),
        (200, line("x", "z")),
    ];
    let scratch = Scratch::new();
    let cancel = CancellationToken::new();
    let run = |name: &str, extra: &[(usize, String)], tolerance| {
        let report = scratch.0.join(format!("{name}.report"));
        let skip = Skip {
            duplicate_nodes: false,
            bad_relationships: true,
            tolerance,
            report: report.clone(),
        };
        let settings = ImportSettings {
            skip: Some(&skip),
            ..settings(1600 << 20, 3, &cancel, &|_| {})
        };
        let done = scratch.import_cut(&graph, extra, name, &[], &settings, (1 << 10, 16));
        let listed = fs::read_to_string(&report).unwrap_or_default();
        let file = scratch.0.join(format!("{name}-edges.csv"));
        let listed = listed.replace(&format!("{}\t", file.display()), "");
        (done, listed)
    };
    let (done, listed) = run("all", &extra, 3);
    let done = done.unwrap();
    assert_eq!(done.relationships, 200);
    assert_eq!(done.skipped.unwrap().relationships, 3);
    let expected = "2\tmissing-start\t\tx\n10\tmissing-end\t\ty\\t\\\\\n\
                    204\tmissing-both\t\tx\t\tz\n";
    assert_eq!(listed, expected);

    let (refused, listed) = run("over", &extra, 2);
    let Err(LoadError::Tolerance { first, total, .. }) = refused else {
        panic!("{refused:?}");
    };
    assert_eq!((first.len(), total), (3, 3));
    assert_eq!(listed, expected);
    assert!(scratch.gone("over"));

    // Beyond the tolerance and the twenty that are named, they are only counted.
    extra.extend((0..30).map(|_| (200, line("x", "n1"))));
    let (refused, listed) = run("many", &extra, 5);
    let Err(error @ LoadError::Tolerance { total: 33, .. }) = refused else {
        panic!("{refused:?}");
    };
    assert_eq!(listed.lines().count(), 25);
    let error = error.to_string();
    assert!(error.ends_with("(and 13 more)"), "{error}");

    // A list that is there is not written over, and nothing is made.
    let (refused, listed) = run("all", &extra, 100);
    let refused = refused.unwrap_err().to_string();
    assert!(refused.ends_with("already exists"), "{refused}");
    assert_eq!(listed, expected);
    let (nothing, listed) = run("none", &[], 0);
    assert_eq!(nothing.unwrap().skipped.unwrap().relationships, 0);
    assert_eq!(listed, "");
}

#[test]
fn a_report_at_a_path_the_import_uses_is_refused() {
    let graph = graph(20, 40, true);
    let scratch = Scratch::new();
    let temp = scratch.0.join("temp");
    fs::create_dir(&temp).unwrap();
    let cancel = CancellationToken::new();
    let taken = [
        scratch.0.join("db"),
        temp.join("../db.import-tmp"),
        temp.join("db.import-sorts"),
        scratch.0.join("db-nodes.csv"),
        scratch.0.join("db-edges.csv"),
        scratch.0.join("no-folder/report"),
    ];
    for report in taken {
        let skip = Skip {
            duplicate_nodes: false,
            bad_relationships: true,
            tolerance: 1,
            report: report.clone(),
        };
        let settings = ImportSettings {
            temp: Some(&temp),
            skip: Some(&skip),
            ..settings(1600 << 20, 2, &cancel, &|_| {})
        };
        let refused = scratch.import(&graph, "db", &[], &settings).unwrap_err();
        let refused = refused.to_string();
        assert!(
            refused.contains("report") || refused.contains("db"),
            "{refused}"
        );
        assert!(scratch.gone("db"), "{report:?}");
        assert!(!temp.join("db.import-sorts").exists(), "{report:?}");
    }
}
