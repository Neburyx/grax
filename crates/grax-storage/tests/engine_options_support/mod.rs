//! The table files a store's engine reports creating, read from its information log. The log
//! records each file's number with its properties, the codecs it used among them. Also the rows the
//! table-file and old-store tests write.

// Each test binary uses its own part of this module.
#![allow(dead_code)]

use std::collections::BTreeMap;
use std::path::Path;

use grax_core::{EdgeId, LabelId, NodeId, PropKeyId, PropMap, RelTypeId, Value};
use grax_storage::{Database, SegmentOutcome};

/// The creation event of every table file the store's logs name, by file number. Every open starts
/// a new `LOG` and keeps the earlier ones as `LOG.old.*`, so all of them are read.
pub fn table_creations(store: &Path) -> BTreeMap<u64, String> {
    let mut events = BTreeMap::new();
    for entry in std::fs::read_dir(store).unwrap() {
        let entry = entry.unwrap();
        let name = entry.file_name().into_string().unwrap();
        if name != "LOG" && !name.starts_with("LOG.old.") {
            continue;
        }
        let text = std::fs::read_to_string(entry.path()).unwrap();
        for line in text.lines() {
            if field(line, "event") == Some("table_file_creation") {
                let number = field(line, "file_number").unwrap().parse().unwrap();
                events.insert(number, line.to_owned());
            }
        }
    }
    events
}

/// The value of the field `name` of a creation event, without its quotes.
pub fn field<'a>(event: &'a str, name: &str) -> Option<&'a str> {
    let marker = format!("\"{name}\": ");
    let rest = &event[event.find(&marker)? + marker.len()..];
    match rest.strip_prefix('"') {
        Some(quoted) => quoted.split_once('"').map(|(value, _)| value),
        None => rest.split([',', '}']).next(),
    }
}

/// The families with the large blocks of rows, whose bottom level takes Zstd.
pub const LARGE: [&str; 8] = [
    "nodes",
    "edges",
    "out_adj",
    "in_adj",
    "out_pair",
    "label_index",
    "prop_index",
    "stat_index_value_count",
];
/// The families that are only ever scanned, so they keep no filter.
pub const SCANNED: [&str; 4] = ["out_adj", "in_adj", "out_pair", "label_index"];

/// What the log lists for a file that used LZ4, Zstd, or whose blocks none of its codecs shrank.
pub const LZ4_FILE: &str = "BuiltinV2;04;";
pub const ZSTD_FILE: &str = "BuiltinV2;07;";
pub const RAW_FILE: &str = "BuiltinV2;;";

/// One live table file, the codecs its creation event lists and that event.
pub struct FileCodecs {
    pub family: String,
    pub number: u64,
    pub level: i32,
    pub codecs: String,
    pub event: String,
}

/// Every live table file of the open store `db` at `store`, with the codecs it was written with.
pub fn live_file_codecs(db: &Database, store: &Path) -> Vec<FileCodecs> {
    let events = table_creations(store);
    db.live_table_files_for_test()
        .unwrap()
        .into_iter()
        .map(|file| {
            let number: u64 = file
                .name
                .trim_start_matches('/')
                .strip_suffix(".sst")
                .and_then(|digits| digits.parse().ok())
                .expect("a table file is named by its number");
            let event = events
                .get(&number)
                .unwrap_or_else(|| panic!("no log records the creation of file {number}"));
            assert_eq!(field(event, "cf_name"), Some(file.family.as_str()));
            FileCodecs {
                family: file.family,
                number,
                level: file.level,
                codecs: field(event, "compression").unwrap().to_owned(),
                event: event.clone(),
            }
        })
        .collect()
}

/// The entry count and the filter size a creation event records.
pub fn entries_and_filter(event: &str) -> (u64, u64) {
    let number = |name| field(event, name).unwrap().parse().unwrap();
    (number("num_entries"), number("filter_size"))
}

/// The size of a full filter of 10 bits a key over `entries` keys: whole 64-byte cache lines and
/// five bytes that describe them.
pub fn full_filter(entries: u64) -> u64 {
    (entries * 10).div_ceil(8).next_multiple_of(64) + 5
}

const LABEL: LabelId = LabelId(1);
/// A second label, so that a later node's entry for the first lands inside the range of a file that
/// already holds both.
const LATER_LABEL: LabelId = LabelId(2);
const LINK: RelTypeId = RelTypeId(1);
const KEY: PropKeyId = PropKeyId(1);
const NODES: u64 = 1_500;

pub struct Seeded {
    pub nodes: Vec<NodeId>,
    edges: Vec<EdgeId>,
}

fn value(version: u64, at: u64) -> Value {
    // Distinct by node, so that the per-value family gets as many rows as the index.
    Value::Str(format!("version-{version}-{at};").repeat(16))
}

fn props(version: u64, at: u64) -> PropMap {
    PropMap::from([(KEY, value(version, at))])
}

/// An index on the first label's property, then nodes with both labels, each linked to the next.
/// Every family the engine keeps large blocks or per-node counts in gets at least 1,000 entries,
/// `label_index` and the adjacency families among them.
pub fn seed(db: &Database) -> Seeded {
    let job = db.create_index(LABEL, KEY).unwrap();
    while db.run_index_job_segment(job, 100).unwrap() != SegmentOutcome::Completed {}
    let write = db.begin_write().unwrap();
    let nodes: Vec<NodeId> = (0..NODES)
        .map(|at| {
            write
                .create_node(vec![LABEL, LATER_LABEL], props(0, at))
                .unwrap()
        })
        .collect();
    let edges = nodes
        .windows(2)
        .zip(0..)
        .map(|(pair, at)| {
            write
                .create_edge(pair[0], pair[1], LINK, props(0, at))
                .unwrap()
        })
        .collect();
    write.commit().unwrap();
    Seeded { nodes, edges }
}

/// Writes over the key range of every large family and of the degree counts: new values for every
/// node and edge, a link back for every link, and more nodes with the first label.
pub fn overlap(db: &Database, rows: &Seeded, version: u64) {
    let write = db.begin_write().unwrap();
    for (node, at) in rows.nodes.iter().zip(0..) {
        write.set_node_prop(*node, KEY, value(version, at)).unwrap();
    }
    for (edge, at) in rows.edges.iter().zip(0..) {
        write.set_edge_prop(*edge, KEY, value(version, at)).unwrap();
    }
    for pair in rows.nodes.windows(2) {
        write
            .create_edge(pair[1], pair[0], LINK, PropMap::new())
            .unwrap();
    }
    for at in 0..100 {
        write.create_node(vec![LABEL], props(version, at)).unwrap();
    }
    write.commit().unwrap();
}

/// Writes only nodes and what follows from them, leaving the edge families as they are.
pub fn change_nodes(db: &Database, rows: &Seeded, version: u64) {
    let write = db.begin_write().unwrap();
    for (node, at) in rows.nodes.iter().zip(0..).step_by(3) {
        write.set_node_prop(*node, KEY, value(version, at)).unwrap();
    }
    for at in 0..100 {
        write.create_node(vec![LABEL], props(version, at)).unwrap();
    }
    write.commit().unwrap();
}
