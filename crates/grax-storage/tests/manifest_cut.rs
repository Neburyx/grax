//! A store whose manifest was cut back is refused, leaving its files as they were, or opens with
//! every acknowledged row. Each cut is opened in a child process under a time limit.
#![cfg(unix)]

mod record_support;

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound;
use std::path::Path;

use grax_core::{EdgeId, LabelId, NodeId, PropKeyId, Value};
use grax_storage::{
    order_key, tables, Database, IndexReadProduct, StorageError, TopologyReadProduct,
};
use record_support::{
    assert_aborted, first_batch, rows, run_child, second_batch, Scratch, DIR, SCENARIO,
};

const ENTRY: &str = "manifest_cut_child_entrypoint";

/// The child of this binary; without a scenario it does nothing.
#[test]
fn manifest_cut_child_entrypoint() {
    let Ok(scenario) = std::env::var(SCENARIO) else {
        return;
    };
    let dir = std::path::PathBuf::from(std::env::var(DIR).unwrap());
    match scenario.as_str() {
        "build" => build(&dir, false),
        "build-untracked" => build(&dir, true),
        "open" => report_open(&dir, Database::open(&dir)),
        "open-untracked" => report_open(&dir, Database::open_untracked_for_test(&dir)),
        other => panic!("unknown scenario {other}"),
    }
}

/// What an open of one cut store came to, written beside it.
fn report_open(store: &Path, opened: Result<Database, StorageError>) {
    let text = match opened {
        Ok(db) => {
            db.verify_consistency_for_test().unwrap();
            format!("opened\n{}", observe(&db))
        }
        Err(StorageError::Corrupt(_) | StorageError::MigrationRequired { .. }) => {
            "refused".to_owned()
        }
        Err(other) => panic!("neither a typed refusal nor an open: {other:?}"),
    };
    std::fs::write(store.with_extension("outcome"), text).unwrap();
}

/// Every row but the store's identity, index lookups, hydrated nodes and edges, and both walks.
fn observe(db: &Database) -> String {
    let read = db.snapshot_read().unwrap();
    let counts = (read.node_count().unwrap(), read.edge_count().unwrap());
    let mut out = format!("{}\ncounts {counts:?}\n", rows(db));
    let (index, generation) = read
        .index_definition(LabelId(1).get(), PropKeyId(1).get())
        .unwrap()
        .expect("the index of the first batch");
    for value in [1, 3] {
        let mut low = tables::k_gen(index.get(), generation.get()).to_vec();
        low.extend(order_key::encode(&Value::Int(value)).unwrap());
        let high = order_key::successor(&low).unwrap();
        let bounds = (Bound::Included(&low[..]), Bound::Excluded(&high[..]));
        let found: Vec<u64> = read
            .prop_index_cursor(bounds.0, bounds.1, None)
            .unwrap()
            .map(Result::unwrap)
            .collect();
        out += &format!("lookup {value}: {found:?}\n");
    }
    for id in 0..4 {
        let node = read.node(NodeId(id), db.database_id()).unwrap();
        out += &format!("{:?}\n", node.map(|n| (n.id, n.labels, n.props)));
        let walks = [
            read.out_cursor(id, None, None).unwrap(),
            read.in_cursor(id, None, None).unwrap(),
        ];
        for (direction, walk) in walks.into_iter().enumerate() {
            for step in walk {
                let (edge, other, ty) = step.unwrap();
                let edge = read
                    .edge(EdgeId(edge), db.database_id())
                    .unwrap()
                    .expect("a walked edge");
                let held = (edge.id, edge.ty, edge.src, edge.dst, edge.props);
                out += &format!("{id} {direction} {other} by {ty}: {held:?}\n");
            }
        }
    }
    out
}

/// Notes the store's live table files, so a later look can show that none was rewritten away.
fn record_tables(db: &Database, recorded: &mut BTreeSet<String>) {
    db.settle_background_work_for_test().unwrap();
    recorded.extend(table_files(db).into_iter().map(|(_, name)| name));
}

/// Of a closed store: automatic compaction was off and every recorded table file is still there.
fn assert_tables_survive(store: &Path, recorded: &BTreeSet<String>) {
    let log = std::fs::read_to_string(store.join("LOG")).unwrap();
    assert!(log.contains("Options.disable_auto_compactions: 1"));
    let held = files_ending(store, ".sst");
    assert!(
        !recorded.is_empty() && recorded.is_subset(&held),
        "{recorded:?} {held:?}"
    );
}

fn table_files(db: &Database) -> BTreeSet<(String, String)> {
    db.live_table_files_for_test()
        .unwrap()
        .into_iter()
        .map(|file| (file.family, file.name.trim_start_matches('/').to_owned()))
        .collect()
}

fn files_ending(store: &Path, extension: &str) -> BTreeSet<String> {
    std::fs::read_dir(store)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .filter(|name| name.ends_with(extension))
        .collect()
}

/// A store created, written and flushed twice, then ended without a close and never reopened. A
/// reference store runs the same operations and is closed.
fn build(dir: &Path, untracked: bool) {
    let create = |name: &str| {
        let path = dir.join(name);
        Database::create_uncompacted_for_test(path, !untracked).unwrap()
    };
    let reference = create("reference");
    first_batch(&reference);
    let observed = observe(&reference);
    assert!(observed.contains("lookup 1: [0]"), "{observed}");
    std::fs::write(dir.join("first.seen"), observed).unwrap();
    second_batch(&reference);
    let observed = observe(&reference);
    assert!(observed.contains("lookup 3: [0]"), "{observed}");
    std::fs::write(dir.join("second.seen"), observed).unwrap();
    drop(reference);

    let db = create("store");
    first_batch(&db);
    db.flush_for_test().unwrap();
    db.settle_background_work_for_test().unwrap();
    let first = table_files(&db);
    second_batch(&db);
    let logs = files_ending(&dir.join("store"), ".log");
    db.flush_for_test().unwrap();
    db.settle_background_work_for_test().unwrap();
    let second = table_files(&db);

    // The first flush's tables are still there, the second added tables in several families, and
    // the log of the second batch is gone: the manifest alone now says where those rows are.
    assert!(first.is_subset(&second), "{first:?} {second:?}");
    let added: BTreeSet<_> = second.difference(&first).map(|file| &file.0).collect();
    assert!(added.len() >= 3, "{added:?}");
    assert!(files_ending(&dir.join("store"), ".log").is_disjoint(&logs));
    let names: Vec<_> = second.into_iter().map(|(_, name)| name).collect();
    std::fs::write(dir.join("built"), names.join("\n")).unwrap();
    std::process::abort();
}

/// One record of a manifest: where it starts and ends, whether it adds a table file, and how many
/// records of its atomic group follow it.
struct Record {
    start: usize,
    end: usize,
    adds: bool,
    remaining: u64,
}

fn varint(data: &[u8], at: &mut usize) -> u64 {
    let (mut value, mut shift) = (0, 0);
    loop {
        let byte = data[*at];
        *at += 1;
        value |= u64::from(byte & 0x7f) << shift;
        if byte < 0x80 {
            return value;
        }
        shift += 7;
    }
}

fn skip_bytes(data: &[u8], at: &mut usize) {
    let length = varint(data, at) as usize;
    *at += length;
}

/// The manifest's edit encoding: the tags the pinned engine writes, and any it marks as safe to
/// ignore, which carry their own length.
fn parse_edit(data: &[u8]) -> (bool, u64) {
    let (mut at, mut adds, mut remaining) = (0, false, 0);
    while at < data.len() {
        let tag = varint(data, &mut at);
        match tag {
            1 | 201 => skip_bytes(data, &mut at),
            2 | 3 | 4 | 9 | 10 | 200 | 203 => {
                varint(data, &mut at);
            }
            300 => remaining = varint(data, &mut at),
            202 => {}
            5 => {
                varint(data, &mut at);
                skip_bytes(data, &mut at);
            }
            6 => {
                varint(data, &mut at);
                varint(data, &mut at);
            }
            7 | 100 | 102 | 103 => {
                adds = true;
                // Level, file number, the path id of one form, and the size.
                for _ in 0..if tag == 102 { 4 } else { 3 } {
                    varint(data, &mut at);
                }
                skip_bytes(data, &mut at);
                skip_bytes(data, &mut at);
                if tag != 7 {
                    varint(data, &mut at);
                    varint(data, &mut at);
                }
                if tag == 103 {
                    while varint(data, &mut at) != 1 {
                        skip_bytes(data, &mut at);
                    }
                }
            }
            tag if tag & (1 << 13) != 0 => skip_bytes(data, &mut at),
            other => panic!("unknown manifest tag {other}"),
        }
    }
    (adds, remaining)
}

/// The records of a log-format file: 32 KiB blocks of fragments, each with a 7-byte header.
fn records(data: &[u8]) -> Vec<Record> {
    let (mut at, mut start, mut payload) = (0, 0, Vec::new());
    let mut out = Vec::new();
    while at + 7 <= data.len() {
        let left = 32768 - at % 32768;
        if left < 7 {
            at += left;
            continue;
        }
        let size = usize::from(u16::from_le_bytes([data[at + 4], data[at + 5]]));
        let kind = data[at + 6];
        if size == 0 && kind == 0 {
            at += left;
            continue;
        }
        if kind == 1 || kind == 2 {
            (start, payload) = (at, Vec::new());
        }
        payload.extend_from_slice(&data[at + 7..at + 7 + size]);
        at += 7 + size;
        if kind == 1 || kind == 4 {
            let (adds, remaining) = parse_edit(&payload);
            out.push(Record {
                start,
                end: at,
                adds,
                remaining,
            });
        }
    }
    out
}

fn manifest(store: &Path) -> std::path::PathBuf {
    let current = std::fs::read_to_string(store.join("CURRENT")).unwrap();
    store.join(current.trim())
}

/// Every file of a store but the information logs and the lock, with its bytes.
fn contents(store: &Path) -> BTreeMap<String, Vec<u8>> {
    std::fs::read_dir(store)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .filter(|name| !name.starts_with("LOG") && name != "LOCK")
        .map(|name| {
            let bytes = std::fs::read(store.join(&name)).unwrap();
            (name, bytes)
        })
        .collect()
}

/// Opens a copy of `store` with its manifest cut to `length`: `None` for a refusal, which must
/// have changed no file, or the rows the open found.
fn open_cut(store: &Path, length: usize, scenario: &str) -> Option<String> {
    let scratch = Scratch::new();
    let copy = scratch.join("cut");
    std::fs::create_dir(&copy).unwrap();
    for (name, bytes) in contents(store) {
        std::fs::write(copy.join(name), bytes).unwrap();
    }
    std::fs::OpenOptions::new()
        .write(true)
        .open(manifest(&copy))
        .unwrap()
        .set_len(length as u64)
        .unwrap();
    let before = contents(&copy);
    let status = run_child(ENTRY, scenario, &copy);
    assert!(status.success(), "the open at {length}: {status:?}");
    let outcome = std::fs::read_to_string(copy.with_extension("outcome")).unwrap();
    match outcome.strip_prefix("opened\n") {
        Some(found) => Some(found.to_owned()),
        None => {
            assert_eq!(outcome, "refused");
            assert_eq!(contents(&copy), before, "the refusal at {length}");
            None
        }
    }
}

/// Just before the last flush's edits, then each record boundary after that.
fn cuts_of_the_last_flush(records: &[Record]) -> Vec<usize> {
    let (mut group, mut last, mut first_of_group) = (false, None, 0);
    for (index, record) in records.iter().enumerate() {
        if !group {
            first_of_group = index;
        }
        group = record.remaining > 0;
        if record.adds {
            last = Some(first_of_group);
        }
    }
    let first = last.expect("a flush added tables");
    let file_end = records.last().unwrap().end;
    std::iter::once(records[first].start)
        .chain(records[first..].iter().map(|record| record.end))
        .filter(|cut| *cut < file_end)
        .collect()
}

fn built(scenario: &str) -> (Scratch, String, String) {
    let scratch = Scratch::new();
    assert_aborted(run_child(ENTRY, scenario, &scratch.0));
    let recorded = std::fs::read_to_string(scratch.join("built"));
    let recorded = recorded.expect("the child ended before the kill");
    let recorded = recorded.lines().map(str::to_owned).collect();
    assert_tables_survive(&scratch.join("store"), &recorded);
    let read = |name| std::fs::read_to_string(scratch.join(name)).unwrap();
    let (first, second) = (read("first.seen"), read("second.seen"));
    assert_ne!(first, second);
    (scratch, first, second)
}

#[test]
fn a_cut_manifest_of_a_store_never_reopened_is_refused_or_complete() {
    // The control: without log tracking, the cut before the second flush's edits opens with the
    // older rows. Without this the fixture would prove nothing.
    let (control, older, complete) = built("build-untracked");
    let store = control.join("store");
    let records_of = |store: &Path| records(&std::fs::read(manifest(store)).unwrap());
    let found = records_of(&store);
    let uncut = found.last().unwrap().end;
    assert_eq!(
        open_cut(&store, uncut, "open-untracked"),
        Some(complete.clone())
    );
    let cut = cuts_of_the_last_flush(&found)[0];
    assert_eq!(open_cut(&store, cut, "open-untracked"), Some(older));

    let (tracked, _, complete) = built("build");
    let store = tracked.join("store");
    let found = records_of(&store);
    let uncut = found.last().unwrap().end;
    assert_eq!(open_cut(&store, uncut, "open"), Some(complete.clone()));
    for cut in cuts_of_the_last_flush(&found) {
        if let Some(rows) = open_cut(&store, cut, "open") {
            assert_eq!(rows, complete, "the cut at {cut} opened");
        }
    }
}

/// Cuts before the last three table-adding records and at the two record ends before the last. All
/// are refused, but with `lossless` a cut of trailing records only may open, with exactly that.
fn assert_cuts(store: &Path, lossless: Option<&str>) {
    let found = records(&std::fs::read(manifest(store)).unwrap());
    let adding: BTreeSet<_> = found
        .iter()
        .rev()
        .filter(|record| record.adds)
        .take(3)
        .map(|record| record.start)
        .collect();
    let before_end = found.iter().rev().skip(1).take(2).map(|record| record.end);
    assert!(!adding.is_empty());
    for cut in adding.iter().copied().chain(before_end) {
        match (open_cut(store, cut, "open"), lossless) {
            (None, _) => {}
            (Some(seen), Some(complete)) if !found.iter().any(|r| r.adds && r.end > cut) => {
                assert_eq!(seen, complete, "the cut at {cut} opened");
            }
            (Some(_), _) => panic!("the cut at {cut} opened"),
        }
    }
}

#[test]
fn a_store_from_before_log_tracking_opens_complete_and_then_refuses_its_cuts() {
    let scratch = Scratch::new();
    let store = scratch.join("store");
    let mut tables = BTreeSet::new();
    let db = Database::create_uncompacted_for_test(&store, false).unwrap();
    first_batch(&db);
    second_batch(&db);
    let complete = observe(&db);
    record_tables(&db, &mut tables);
    drop(db);

    let db = Database::open_uncompacted_for_test(&store, true).unwrap();
    assert_eq!(observe(&db), complete);
    record_tables(&db, &mut tables);
    drop(db);
    assert_tables_survive(&store, &tables);
    assert_cuts(&store, None);
}

#[test]
fn a_tracked_store_written_without_log_tracking_refuses_its_cuts_once_reopened() {
    let scratch = Scratch::new();
    let store = scratch.join("store");
    let mut tables = BTreeSet::new();
    let db = Database::create_uncompacted_for_test(&store, true).unwrap();
    first_batch(&db);
    let first = observe(&db);
    record_tables(&db, &mut tables);
    drop(db);
    let db = Database::open_uncompacted_for_test(&store, true).unwrap();
    assert_eq!(observe(&db), first);
    record_tables(&db, &mut tables);
    drop(db);
    let db = Database::open_uncompacted_for_test(&store, false).unwrap();
    assert_eq!(observe(&db), first);
    second_batch(&db);
    let complete = observe(&db);
    record_tables(&db, &mut tables);
    drop(db);
    assert_tables_survive(&store, &tables);
    // The session without tracking leaves trailing records that name no table and no closed log.
    assert_cuts(&store, Some(&complete));

    let db = Database::open_uncompacted_for_test(&store, true).unwrap();
    assert_eq!(observe(&db), complete);
    record_tables(&db, &mut tables);
    drop(db);
    assert_tables_survive(&store, &tables);
    assert_cuts(&store, None);
}
