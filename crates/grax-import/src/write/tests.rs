use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

use grax_core::{CancellationToken, EdgeId, RelTypeId};
use grax_storage::{BulkLoad, Database, DictKind};

use super::*;
use crate::load::{name_indexes, IndexName};
use crate::resolve::{resolve, Resolved, Settings};
use crate::runs::adjacency_key;
use crate::sort::Budget;
use crate::{GroupKind, Options, Source, Spaces};

struct Scratch(PathBuf);

impl Scratch {
    fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let number = NEXT.fetch_add(1, Ordering::Relaxed);
        let name = format!("grax-write-{}-{number}", std::process::id());
        let dir = std::env::temp_dir().join(name);
        fs::create_dir(&dir).unwrap();
        Self(dir)
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

/// Enough for several blocks of label rows and of index keys.
const NODES: u64 = 30_000;

fn resolved_nodes(
    scratch: &Scratch,
    load: &BulkLoad,
    text: &str,
    indexes: &[IndexName],
    threads: usize,
    cancel: &CancellationToken,
) -> Resolved {
    let path = scratch.0.join("nodes.csv");
    fs::write(&path, text).unwrap();
    let mut spaces = Spaces::default();
    let kind = GroupKind::Nodes { labels: Vec::new() };
    let options = Options {
        piece_bytes: 64 << 10,
        ..Options::default()
    };
    let source = Source::open(vec![path], kind, options, &mut spaces).unwrap();
    let settings = Settings {
        memory: 1600 << 20,
        threads,
        folder: &scratch.0.join("runs"),
        cancel,
        edge_range: 1 << 10,
        at_join: None,
    };
    let none = Vec::new();
    resolve(load, vec![source], none, &spaces, indexes, &settings).unwrap()
}

fn node_text() -> String {
    // Values repeat, so that one value's entries lie in more than one range.
    let rows = (0..NODES).map(|n| {
        let labels = ["A", "A;B", "B;C", ""][(n % 4) as usize];
        format!("{},{},{labels}\n", n % 5, n)
    });
    format!("few:int,own:int,:LABEL\n{}", rows.collect::<String>())
}

fn asked() -> Vec<IndexName> {
    [("A", "few"), ("B", "own"), ("C", "few"), ("A", "nothing")]
        .map(|(label, property)| IndexName {
            label: label.into(),
            property: property.into(),
        })
        .into()
}

#[test]
fn the_indexes_written_from_the_sorts_are_those_of_the_nodes() {
    for threads in [1, 5] {
        let scratch = Scratch::new();
        let path = scratch.0.join("db");
        let load = BulkLoad::begin(&path).unwrap();
        let cancel = CancellationToken::new();
        let text = node_text();
        let mut found = resolved_nodes(&scratch, &load, &text, &asked(), threads, &cancel);
        let named = name_indexes(&mut found.nodes, &mut found.relationships).unwrap();
        let (labels, index) = (found.labels, found.index);
        // 1 label per node on average, and `A` in two indexes' labels.
        assert_eq!(labels.records(), NODES * 5 / 4);
        // Each sort is cut into several ranges, and each range gives one stretch.
        let ranges = |sorted: &Sorted| sorted.boundaries(RANGES * threads).len() + 1;
        let (label_ranges, index_ranges) = (ranges(&labels), ranges(&index));
        assert!(label_ranges >= threads.max(2), "{label_ranges}");
        assert!(index_ranges >= threads.max(2), "{index_ranges}");
        let written = indexes(&load, labels, index, found.threads, &cancel).unwrap();
        assert_eq!(written.len(), label_ranges + index_ranges);
        let mut stretches = found.nodes.stretches;
        let rows = load.rows().unwrap();
        let labels: Vec<&str> = found.nodes.labels.iter().collect();
        let props: Vec<&str> = found.relationships.prop_keys.iter().collect();
        stretches.push(rows.names(DictKind::Label, &labels).unwrap());
        stretches.push(rows.names(DictKind::PropKey, &props).unwrap());
        stretches.extend(written);
        // Refused unless every label row and index entry is one of a stored node.
        load.finish_rows(stretches, &named).unwrap();
        drop(found.ends);
        drop((found.segments, found.folder));
        assert!(!scratch.0.join("runs").exists());
        Database::open(&path).unwrap();
    }
}

#[test]
fn without_labels_or_indexes_nothing_is_written() {
    let scratch = Scratch::new();
    let load = BulkLoad::begin(scratch.0.join("db")).unwrap();
    let cancel = CancellationToken::new();
    let found = resolved_nodes(&scratch, &load, "n:int\n1\n2\n", &[], 2, &cancel);
    let written = indexes(&load, found.labels, found.index, found.threads, &cancel).unwrap();
    assert!(written.is_empty());
}

#[test]
fn a_cancelled_write_says_so() {
    let scratch = Scratch::new();
    let load = BulkLoad::begin(scratch.0.join("db")).unwrap();
    let cancel = CancellationToken::new();
    let found = resolved_nodes(&scratch, &load, &node_text(), &asked(), 3, &cancel);
    cancel.cancel();
    let written = indexes(&load, found.labels, found.index, found.threads, &cancel);
    assert!(matches!(written, Err(LoadError::Cancelled)));
    drop((found.ends, found.segments, found.folder));
    assert!(!scratch.0.join("runs").exists());
}

const EDGES: u64 = 20_000;
/// The ids of one range of edges in these tests.
const EDGE_RANGE: u64 = 1 << 10;

fn ends_of(edge: u64) -> (u64, u64) {
    // Every node of the first hundred has many edges, some of them to itself.
    ((edge * 13) % 100, (edge * 7) % 101)
}

/// 100 nodes and more, and edges of two types, every third with a property.
fn resolved_edges(
    scratch: &Scratch,
    load: &BulkLoad,
    threads: usize,
    memory: usize,
    cancel: &CancellationToken,
) -> Result<Resolved, LoadError> {
    let nodes = (0..101).map(|n| format!("n{n}\n"));
    let edges = (0..EDGES).map(|edge| {
        let (from, to) = ends_of(edge);
        let ty = ["T", "U"][(edge % 2) as usize];
        let property = if edge % 3 == 0 { "x" } else { "" };
        format!("n{from},n{to},{ty},{property}\n")
    });
    let mut spaces = Spaces::default();
    let mut source = |name: &str, text: String, kind| {
        let path = scratch.0.join(name);
        fs::write(&path, text).unwrap();
        let options = Options {
            piece_bytes: 64 << 10,
            ..Options::default()
        };
        Source::open(vec![path], kind, options, &mut spaces).unwrap()
    };
    let text = format!("name:ID\n{}", nodes.collect::<String>());
    let nodes = source("n.csv", text, GroupKind::Nodes { labels: Vec::new() });
    let header = ":START_ID,:END_ID,:TYPE,p\n";
    let text = format!("{header}{}", edges.collect::<String>());
    let kind = GroupKind::Relationships { rel_type: None };
    let edges = source("e.csv", text, kind);
    let settings = Settings {
        memory,
        threads,
        folder: &scratch.0.join("runs"),
        cancel,
        edge_range: EDGE_RANGE,
        at_join: None,
    };
    resolve(load, vec![nodes], vec![edges], &spaces, &[], &settings)
}

/// The key of a sorted edge and the node at its other end.
fn records(sorted: &Sorted) -> Vec<(Vec<u8>, u64)> {
    let mut merge = sorted.range(None, None).unwrap();
    let mut records = Vec::new();
    while let Some((key, payload)) = merge.next().unwrap() {
        records.push((
            key.to_vec(),
            u64::from_be_bytes(payload.try_into().unwrap()),
        ));
    }
    records
}

fn written_edges(load: &BulkLoad, found: Resolved, cancel: &CancellationToken) -> Edges {
    let step = Step {
        load,
        cut: found.cut,
        nodes: found.nodes.places.count(),
        threads: found.threads,
        writers: found.writers,
        folder: &found.folder,
        budget: &found.budget,
        cancel,
    };
    // As after the indexes: only the sorts still to be read hold memory.
    drop((found.labels, found.index));
    // What the sorts of the ids and of both ends had is free: all but what is named here.
    let writers = found.writers;
    let sorts = found.threads * (writers.segments + writers.resolved);
    let total = found.budget.total();
    assert_eq!(found.budget.free(), total - found.memory.bytes() - sorts);
    edges(&step, found.memory, found.segments, found.ends).unwrap()
}

/// The least memory the plan of the import accepts, as its refusal names it.
fn least_memory() -> usize {
    let scratch = Scratch::new();
    let load = BulkLoad::begin(scratch.0.join("db")).unwrap();
    let refused = resolved_edges(&scratch, &load, 5, 0, &CancellationToken::new());
    let refused = refused.err().unwrap().to_string();
    refused
        .split(' ')
        .find_map(|word| word.parse().ok())
        .unwrap()
}

#[test]
fn every_edge_is_written_once_and_sorted_by_both_of_its_ends() {
    for (threads, memory) in [(1, 1600 << 20), (5, 1600 << 20), (5, least_memory())] {
        let scratch = Scratch::new();
        let load = BulkLoad::begin(scratch.0.join("db")).unwrap();
        let cancel = CancellationToken::new();
        let found = resolved_edges(&scratch, &load, threads, memory, &cancel).unwrap();
        let written = written_edges(&load, found, &cancel);
        assert!(written.passes.is_empty(), "{:?}", written.passes);
        assert_eq!(written.stretches.len() as u64, EDGES.div_ceil(EDGE_RANGE));
        let expected = |into: bool| {
            let mut expected: Vec<_> = (0..EDGES)
                .map(|edge| {
                    let (src, dst) = ends_of(edge);
                    let (node, other) = if into { (dst, src) } else { (src, dst) };
                    let ty = RelTypeId((edge % 2) as u32);
                    let key = adjacency_key(NodeId(node), ty, EdgeId(edge));
                    (key.to_vec(), other)
                })
                .collect();
            expected.sort_unstable();
            expected
        };
        assert!(records(&written.out) == expected(false), "{threads}");
        assert!(records(&written.into) == expected(true), "{threads}");
        drop((written.out, written.into));
        assert!(!scratch.0.join("runs").exists());
    }
}

#[test]
fn an_edge_step_without_room_or_cancelled_says_so() {
    let scratch = Scratch::new();
    let load = BulkLoad::begin(scratch.0.join("db")).unwrap();
    let cancel = CancellationToken::new();
    let found = resolved_edges(&scratch, &load, 2, 1600 << 20, &cancel).unwrap();
    let step = |budget: &Budget, cancel: &CancellationToken, segments, ends| {
        let step = Step {
            load: &load,
            cut: found.cut,
            nodes: 101,
            threads: found.threads,
            writers: found.writers,
            folder: &found.folder,
            budget,
            cancel,
        };
        let spare = Budget::new(0)
            .reserve(0, &CancellationToken::new())
            .unwrap();
        edges(&step, spare, segments, ends).err().unwrap()
    };
    let elsewhere = Scratch::new();
    let other = resolved_edges(&elsewhere, &load, 2, 1600 << 20, &cancel).unwrap();
    let none = Budget::new(1 << 20);
    let error = step(&none, &cancel, other.segments, other.ends).to_string();
    assert!(error.starts_with("writing the edges needs"), "{error}");
    let cancelled = CancellationToken::new();
    cancelled.cancel();
    drop((found.labels, found.index, found.memory));
    let error = step(&found.budget, &cancelled, found.segments, found.ends);
    assert!(matches!(error, LoadError::Cancelled), "{error}");
}
