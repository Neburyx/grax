//! A store whose manifest was cut back is refused, leaving its files as they were, or opens with
//! every acknowledged row. Each cut is opened in a child process under a time limit.
//!
//! One file may appear in a refused store: a backup carries no `IDENTITY`, and the engine writes a
//! missing one even in an open it then refuses.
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
        other => {
            let index = other.strip_prefix("tail-").expect("a known scenario");
            killed_tail(&dir, PROTECTIONS[index.parse::<usize>().unwrap()]);
        }
    }
}

/// What an open of one cut store came to, written beside it.
fn report_open(store: &Path, opened: Result<Database, StorageError>) {
    let text = match opened {
        Ok(db) => {
            db.verify_consistency_for_test().unwrap();
            format!("opened\n{}", observe(&db))
        }
        Err(StorageError::Corrupt(_)) => "refused Corrupt".to_owned(),
        Err(StorageError::MigrationRequired { .. }) => "refused MigrationRequired".to_owned(),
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
/// reference store gets the same writes, without the flushes, and is closed.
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

/// One record of a manifest: where it starts and ends, the table files it adds, and how many records
/// of its atomic group follow it.
struct Record {
    start: usize,
    end: usize,
    adds: Vec<u64>,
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
fn parse_edit(data: &[u8]) -> (Vec<u64>, u64) {
    let (mut at, mut adds, mut remaining) = (0, Vec::new(), 0);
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
                // Level, file number, the path id of one form, and the size.
                varint(data, &mut at);
                adds.push(varint(data, &mut at));
                for _ in 0..if tag == 102 { 2 } else { 1 } {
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

/// Writes the store's files into the new directory `copy`, with an empty `LOCK` and the manifest
/// cut to `length`.
fn cut_copy(store: &Path, copy: &Path, length: usize) {
    std::fs::create_dir(copy).unwrap();
    for (name, bytes) in contents(store) {
        std::fs::write(copy.join(name), bytes).unwrap();
    }
    std::fs::write(copy.join("LOCK"), []).unwrap();
    std::fs::OpenOptions::new()
        .write(true)
        .open(manifest(copy))
        .unwrap()
        .set_len(length as u64)
        .unwrap();
}

/// Opens a copy of `store` with its manifest cut to `length`: `None` for a refusal, which must
/// have changed no file, or the rows the open found.
fn open_cut(store: &Path, length: usize, scenario: &str) -> Option<String> {
    open_cut_outcome(store, length, scenario).ok()
}

/// [`open_cut`], naming the error of a refusal.
fn open_cut_outcome(store: &Path, length: usize, scenario: &str) -> Result<String, String> {
    let scratch = Scratch::new();
    let copy = scratch.join("cut");
    cut_copy(store, &copy, length);
    let before = contents(&copy);
    let status = run_child(ENTRY, scenario, &copy);
    assert!(status.success(), "the open at {length}: {status:?}");
    let outcome = std::fs::read_to_string(copy.with_extension("outcome")).unwrap();
    match outcome.strip_prefix("opened\n") {
        Some(found) => Ok(found.to_owned()),
        None => {
            let error = outcome
                .strip_prefix("refused ")
                .expect("an open or a refusal");
            let mut after = contents(&copy);
            // A backup carries no `IDENTITY`, and the engine writes a missing one even in an open
            // it then refuses. That is the one file such a refusal adds; it changes and removes none.
            if !before.contains_key("IDENTITY") {
                after.remove("IDENTITY");
            }
            assert_eq!(after, before, "the refusal at {length}");
            Err(error.to_owned())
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
        if !record.adds.is_empty() {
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
    assert_eq!(
        open_cut(&store, uncut(&store), "open-untracked"),
        Some(complete.clone())
    );
    let cut = cuts_of_the_last_flush(&manifest_records(&store))[0];
    assert_eq!(open_cut(&store, cut, "open-untracked"), Some(older));

    let (tracked, _, complete) = built("build");
    let store = tracked.join("store");
    let cuts = cuts_of_the_last_flush(&manifest_records(&store));
    assert_refused_or_complete(&store, &cuts, &complete);
}

/// Before the last three table-adding records and at the two record ends before the last: the
/// starts of the former, then all the cuts.
fn tail_cuts(found: &[Record]) -> (BTreeSet<usize>, Vec<usize>) {
    let adding: BTreeSet<_> = found
        .iter()
        .rev()
        .filter(|record| !record.adds.is_empty())
        .take(3)
        .map(|record| record.start)
        .collect();
    let before_end = found.iter().rev().skip(1).take(2).map(|record| record.end);
    assert!(!adding.is_empty());
    let all: BTreeSet<_> = adding.iter().copied().chain(before_end).collect();
    (adding, all.into_iter().collect())
}

/// Every one of [`tail_cuts`] is refused, except that with `lossless` given, a cut of trailing
/// records only may open, with exactly that.
fn assert_cuts(store: &Path, lossless: Option<&str>) {
    let found = manifest_records(store);
    for cut in tail_cuts(&found).1 {
        let adds_beyond = found.iter().any(|r| !r.adds.is_empty() && r.end > cut);
        match (open_cut(store, cut, "open"), lossless) {
            (None, _) => {}
            (Some(seen), Some(complete)) if !adds_beyond => {
                assert_eq!(seen, complete, "the cut at {cut} opened");
            }
            (Some(_), _) => panic!("the cut at {cut} opened"),
        }
    }
}

fn manifest_records(store: &Path) -> Vec<Record> {
    records(&std::fs::read(manifest(store)).unwrap())
}

fn uncut(store: &Path) -> usize {
    manifest_records(store).last().unwrap().end
}

/// Each cut is refused or opens with exactly `complete`, and so does the whole manifest. Returns how
/// many were refused.
fn assert_refused_or_complete(store: &Path, cuts: &[usize], complete: &str) -> usize {
    assert_eq!(
        open_cut(store, uncut(store), "open").as_deref(),
        Some(complete)
    );
    let mut refused = 0;
    for &cut in cuts {
        match open_cut(store, cut, "open") {
            None => refused += 1,
            Some(seen) => assert_eq!(seen, complete, "the cut at {cut} opened"),
        }
    }
    refused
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

/// What a fixture is built and opened with.
#[derive(Clone, Copy, Debug)]
enum Protection {
    Full,
    NoRecord,
    Untracked,
}

const PROTECTIONS: [Protection; 3] = [
    Protection::Full,
    Protection::NoRecord,
    Protection::Untracked,
];

impl Protection {
    fn create(self, store: &Path) -> Database {
        let tracked = !matches!(self, Protection::Untracked);
        Database::create_uncompacted_for_test(store, tracked).unwrap()
    }

    fn open(self, store: &Path) -> Database {
        match self {
            Protection::Full => Database::open_uncompacted_for_test(store, true),
            Protection::NoRecord => Database::open_uncompacted_without_record_for_test(store),
            Protection::Untracked => Database::open_uncompacted_for_test(store, false),
        }
        .unwrap()
    }
}

/// How the baseline and the tail of a recovered store came to be.
#[derive(Clone, Copy, PartialEq)]
enum Shape {
    /// Both sessions ended by dropping the handle, with no close.
    Dropped,
    /// The tail's process killed.
    KilledTail,
    /// The baseline built over one earlier reopen.
    ReopenedBaseline,
}

/// The tail's process: it writes the second batch and ends without a close.
fn killed_tail(dir: &Path, protection: Protection) {
    let db = protection.open(&dir.join("store"));
    second_batch(&db);
    let mut held = BTreeSet::new();
    record_tables(&db, &mut held);
    let held: Vec<_> = held.into_iter().collect();
    std::fs::write(dir.join("tail.tables"), held.join("\n")).unwrap();
    std::process::abort();
}

struct Recovered {
    scratch: Scratch,
    /// The numbers of the table files the recovering open added.
    added: BTreeSet<u64>,
    older: String,
    complete: String,
}

/// A store with a flushed and compacted baseline and a tail left in one log, closed or killed. A
/// reference store, given the same writes only, gives what the baseline and the whole must read as.
struct Tailed {
    scratch: Scratch,
    /// Every table file the store has had.
    held: BTreeSet<String>,
    older: String,
    complete: String,
}

fn tailed(shape: Shape, protection: Protection) -> Tailed {
    let scratch = Scratch::new();
    let reference = Database::create(scratch.join("reference")).unwrap();
    first_batch(&reference);
    let older = observe(&reference);
    second_batch(&reference);
    let complete = observe(&reference);
    assert_ne!(older, complete);
    drop(reference);

    let store = scratch.join("store");
    let mut db = protection.create(&store);
    first_batch(&db);
    if shape == Shape::ReopenedBaseline {
        drop(db);
        db = protection.open(&store);
    }
    db.flush_for_test().unwrap();
    db.compact_for_test().unwrap();
    let mut held = BTreeSet::new();
    record_tables(&db, &mut held);
    drop(db);

    if shape == Shape::KilledTail {
        let index = protection as usize;
        assert_aborted(run_child(ENTRY, &format!("tail-{index}"), &scratch.0));
        let names = std::fs::read_to_string(scratch.join("tail.tables")).unwrap();
        held.extend(names.lines().map(str::to_owned));
    } else {
        let db = protection.open(&store);
        second_batch(&db);
        record_tables(&db, &mut held);
    }
    Tailed {
        scratch,
        held,
        older,
        complete,
    }
}

/// A [`tailed`] store, then the open that turns the tail's log into tables, and a close.
fn recovered(shape: Shape, protection: Protection) -> Recovered {
    let Tailed {
        scratch,
        mut held,
        older,
        complete,
    } = tailed(shape, protection);
    let store = scratch.join("store");
    let logs = files_ending(&store, ".log");
    let held_something = |name: &&String| std::fs::metadata(store.join(name)).unwrap().len() > 0;
    let tail: Vec<_> = logs.iter().filter(held_something).collect();
    assert_eq!(tail.len(), 1, "the tail is in one log: {logs:?}");

    let db = protection.open(&store);
    db.settle_background_work_for_test().unwrap();
    let new: Vec<_> = table_files(&db)
        .into_iter()
        .filter(|(_, name)| !held.contains(name))
        .collect();
    record_tables(&db, &mut held);
    drop(db);

    let families: BTreeSet<_> = new.iter().map(|(family, _)| family).collect();
    assert!(families.len() >= 3, "{families:?}");
    assert!(files_ending(&store, ".log").is_disjoint(&logs));
    assert_tables_survive(&store, &held);
    let number = |name: &str| name.strip_suffix(".sst").unwrap().parse().unwrap();
    Recovered {
        added: new.iter().map(|(_, name)| number(name)).collect(),
        scratch,
        older,
        complete,
    }
}

/// Of the manifest the recovering open wrote: the cut before its first addition, and that with each
/// record end up to its last addition, the middle of the first, and the two ends before the file's.
fn recovery_cuts(store: &Path, added: &BTreeSet<u64>) -> (usize, Vec<usize>) {
    let found = manifest_records(store);
    let adds = |record: &Record| record.adds.iter().any(|number| added.contains(number));
    let first = found.iter().position(adds).expect("the recovery's edits");
    let last = found.iter().rposition(adds).unwrap();
    let mut group = first;
    while group > 0 && found[group - 1].remaining > 0 {
        group -= 1;
    }
    let before = found[group].start;
    let mut cuts = BTreeSet::from([before, (found[first].start + found[first].end) / 2]);
    cuts.extend(found[group..=last].iter().map(|record| record.end));
    cuts.extend(found.iter().rev().skip(1).take(2).map(|record| record.end));
    (before, cuts.into_iter().collect())
}

/// Protected, every cut is refused or complete. With either protection left out, the cut before the
/// recovery's edits opens with the baseline and no error, which is what shows the fixture can fail.
fn assert_recovered_store_cuts(shape: Shape) {
    for protection in PROTECTIONS {
        let built = recovered(shape, protection);
        let store = built.scratch.join("store");
        let (before, cuts) = recovery_cuts(&store, &built.added);
        let scenario = match protection {
            Protection::Full => {
                let refused = assert_refused_or_complete(&store, &cuts, &built.complete);
                assert!(refused > 0, "no cut was refused");
                continue;
            }
            Protection::NoRecord => "open",
            Protection::Untracked => "open-untracked",
        };
        let whole = open_cut(&store, uncut(&store), scenario);
        assert_eq!(whole.as_ref(), Some(&built.complete), "{protection:?}");
        let seen = open_cut(&store, before, scenario);
        assert_eq!(seen.as_ref(), Some(&built.older), "{protection:?}");
    }
}

#[test]
fn a_cut_manifest_of_a_recovered_store_is_refused_or_complete() {
    assert_recovered_store_cuts(Shape::Dropped);
}

#[test]
fn a_cut_manifest_after_a_killed_session_is_refused_or_complete() {
    assert_recovered_store_cuts(Shape::KilledTail);
}

#[test]
fn a_cut_manifest_over_a_reopened_baseline_is_refused_or_complete() {
    assert_recovered_store_cuts(Shape::ReopenedBaseline);
}

/// Opens a copy of the closed or killed `store` with its one log deleted.
fn open_without_its_log(scratch: &Scratch, store: &Path, scenario: &str) -> Result<String, String> {
    let logs = files_ending(store, ".log");
    assert_eq!(logs.len(), 1, "{logs:?}");
    let gone = scratch.join("gone");
    cut_copy(store, &gone, uncut(store));
    std::fs::remove_file(gone.join(logs.first().unwrap())).unwrap();
    open_cut_outcome(&gone, uncut(&gone), scenario)
}

/// The unflushed tail is in the store's one log.
fn assert_the_log_holds_the_tail(store: &Path) {
    let logs = files_ending(store, ".log");
    assert_eq!(logs.len(), 1, "{logs:?}");
    let log = store.join(logs.first().unwrap());
    assert!(std::fs::metadata(log).unwrap().len() > 0);
}

#[test]
fn a_store_whose_only_log_is_missing_is_refused() {
    for shape in [Shape::Dropped, Shape::KilledTail] {
        // The control: without log tracking the store opens, and the tail is gone without an error.
        let control = tailed(shape, Protection::Untracked);
        let store = control.scratch.join("store");
        assert_the_log_holds_the_tail(&store);
        let seen = open_without_its_log(&control.scratch, &store, "open-untracked");
        assert_eq!(seen, Ok(control.older));

        let built = tailed(shape, Protection::Full);
        let store = built.scratch.join("store");
        assert_the_log_holds_the_tail(&store);
        // Intact, the same store opens complete.
        let intact = open_cut(&store, uncut(&store), "open");
        assert_eq!(intact, Some(built.complete));
        let seen = open_without_its_log(&built.scratch, &store, "open");
        assert_eq!(seen, Err("Corrupt".to_owned()));
    }

    // Nor does the refusal depend on the log holding rows: with everything flushed, the store
    // without log tracking loses nothing with it, and the protected one is refused all the same.
    for (protection, scenario) in [
        (Protection::Untracked, "open-untracked"),
        (Protection::Full, "open"),
    ] {
        let scratch = Scratch::new();
        let store = scratch.join("store");
        let db = protection.create(&store);
        first_batch(&db);
        db.flush_for_test().unwrap();
        db.settle_background_work_for_test().unwrap();
        let whole = observe(&db);
        drop(db);
        let expected = match protection {
            Protection::Untracked => Ok(whole),
            _ => {
                let intact = open_cut(&store, uncut(&store), scenario);
                assert_eq!(intact, Some(whole));
                Err("Corrupt".to_owned())
            }
        };
        let seen = open_without_its_log(&scratch, &store, scenario);
        assert_eq!(seen, expected, "{protection:?}");
    }
}

#[cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android"))]
#[test]
fn the_backup_of_an_open_store_opens_complete_and_its_cuts_lose_nothing() {
    let scratch = Scratch::new();
    let db = Protection::Full.create(&scratch.join("store"));
    first_batch(&db);
    db.flush_for_test().unwrap();
    second_batch(&db);
    let complete = observe(&db);
    let backup = scratch.join("backup");
    db.backup(&backup).unwrap();

    let cuts = tail_cuts(&manifest_records(&backup)).1;
    assert!(assert_refused_or_complete(&backup, &cuts, &complete) > 0);
}

#[cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android"))]
#[test]
fn a_copy_of_a_closed_store_answers_every_cut_as_its_source_does() {
    let built = recovered(Shape::Dropped, Protection::Full);
    let (store, copy) = (built.scratch.join("store"), built.scratch.join("copy"));
    grax_storage::copy_database(&store, &copy).unwrap();
    assert_eq!(contents(&copy), contents(&store));
    let (_, cuts) = recovery_cuts(&store, &built.added);
    assert!(assert_refused_or_complete(&copy, &cuts, &built.complete) > 0);
    for cut in cuts.into_iter().chain([uncut(&store)]) {
        let of_copy = open_cut(&copy, cut, "open");
        assert_eq!(of_copy, open_cut(&store, cut, "open"), "the cut at {cut}");
    }
}

/// The source is damaged before it is copied: the copy holds the same bytes, so a protected one is
/// refused as its source is, and an unprotected one loses the same rows without an error.
#[cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android"))]
#[test]
fn a_copy_of_a_cut_store_carries_the_cut_with_it() {
    for (protection, scenario) in [
        (Protection::Full, "open"),
        (Protection::Untracked, "open-untracked"),
    ] {
        let built = recovered(Shape::Dropped, protection);
        let store = built.scratch.join("store");
        let (before, _) = recovery_cuts(&store, &built.added);
        let (damaged, copy) = (built.scratch.join("damaged"), built.scratch.join("copy"));
        cut_copy(&store, &damaged, before);
        let payload = contents(&damaged);
        grax_storage::copy_database(&damaged, &copy).unwrap();
        assert_eq!(contents(&copy), payload, "{protection:?}");
        assert_eq!(contents(&damaged), payload, "{protection:?}");

        let expected = match protection {
            Protection::Untracked => Some(&built.older),
            _ => None,
        };
        for source in [&damaged, &copy] {
            let seen = open_cut(source, uncut(source), scenario);
            assert_eq!(seen.as_ref(), expected, "{protection:?} {source:?}");
        }
    }
}
