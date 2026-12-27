use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

use grax_core::CancellationToken;
use grax_storage::{BulkLoad, Database, DictKind};

use super::*;
use crate::load::{name_indexes, IndexName};
use crate::resolve::{resolve, Resolved, Settings};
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
        drop(found.segments);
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
    drop((found.ends, found.segments));
    assert!(!scratch.0.join("runs").exists());
}
