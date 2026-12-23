//! The cost a backup reports is what its files and its source show: counts and bytes against an
//! independent walk, the observation of a new level-0 table against the table files the source
//! holds, and a linked file outliving the source's own copy of it. Platforms with anchored
//! copy only.
#![cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android"))]
#![forbid(unsafe_code)]

mod backup_support;
#[expect(
    dead_code,
    reason = "the backup tests use only part of the contender helpers"
)]
mod contender;

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use backup_support::{
    await_quiet, commit_batch, identity, names, quiet_source, settle_tables, table_files, walk,
    Workspace,
};
use grax_core::{PropKeyId, Value};
use grax_storage::{
    database_physical_bytes, BackupLimits, BackupProbe, BackupReport, BackupStep, Database,
    StepHook,
};

type Seen = Arc<Mutex<Option<BTreeSet<String>>>>;

/// A probe that records the source's table files at `BeforeEngine`.
fn watching(source: &Path, seen: &Seen) -> BackupProbe {
    let (source, seen) = (source.to_owned(), Arc::clone(seen));
    BackupProbe {
        at_step: Some(StepHook::new(move |step| {
            if step == BackupStep::BeforeEngine {
                *seen.lock().unwrap() = Some(table_files(&source));
            }
        })),
        ..Default::default()
    }
}

/// Backs up `database`, returning the report and the table files the source held when the
/// checkpoint was about to begin.
fn backup(
    database: &Database,
    source: &Path,
    destination: &Path,
) -> (BackupReport, BTreeSet<String>) {
    let seen = Seen::default();
    let mut probe = watching(source, &seen);
    let report = database
        .backup_probed(destination, BackupLimits::default(), &mut probe)
        .unwrap();
    let held = seen
        .lock()
        .unwrap()
        .take()
        .expect("BeforeEngine was reached");
    (report, held)
}

/// Releases a snapshot after the last commit and waits until none of the `old` tables is left.
///
/// Those tables are on the bottom level with entries that still carry sequence numbers, and the
/// engine rewrites each such table once, to zero them, when a snapshot is released with a newer
/// write behind it. Left to the backup's own read, the rewrites would replace linked files while
/// they are being counted. A rewritten table carries no sequence numbers, and a level-0 table the
/// checkpoint flushes lies above an older table of its family, so neither is rewritten in turn.
fn await_rewrite(database: &Database, source: &Path, old: &BTreeSet<String>) {
    assert!(!old.is_empty(), "no table to wait for");
    database.commit_seq().unwrap();
    let give_up = Instant::now() + Duration::from_secs(30);
    loop {
        let left: Vec<_> = table_files(source).intersection(old).cloned().collect();
        if left.is_empty() {
            return;
        }
        assert!(Instant::now() < give_up, "not rewritten: {left:?}");
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// One backup of a fresh dirty store, with the linked count read from the files just before
/// inspection (the child, walked at the `Inspect` hook) and just after publication (the
/// destination). Links only go away, so the count at inspection lies between the two. The
/// range, entry-count and byte checks hold on every call. Returns `(before, linked, after)`.
fn counted(tag: &str) -> (u64, u64, u64) {
    let work = Workspace::new(tag);
    let (source, backup_path) = (work.path("source"), work.path("backup"));
    let database = quiet_source(&source);
    let old = table_files(&source);
    commit_batch(&database, "dirty", 3);
    await_rewrite(&database, &source, &old);

    let before_inspection = Arc::new(Mutex::new(None));
    let hook_seen = Arc::clone(&before_inspection);
    let (root, hook_source) = (work.root.clone(), source.clone());
    let mut probe = BackupProbe {
        at_step: Some(StepHook::new(move |step| {
            if step == BackupStep::Inspect {
                let staging = names(&root)
                    .into_iter()
                    .find(|name| name.starts_with(".grax-copy-dir-"))
                    .expect("the staging directory");
                let child = root.join(staging).join("checkpoint");
                *hook_seen.lock().unwrap() = Some(walk(&child, &hook_source, true).2);
            }
        })),
        ..Default::default()
    };
    let report = database
        .backup_probed(&backup_path, BackupLimits::default(), &mut probe)
        .unwrap();
    let before = before_inspection
        .lock()
        .unwrap()
        .expect("Inspect was reached");

    // Read from the files alone, before anything opens the backup.
    let (files, bytes, after) = walk(&backup_path, &source, false);
    assert_eq!(report.cost.files_linked + report.cost.files_copied, files);
    assert_eq!(names(&backup_path).len() as u64, files);
    assert_eq!(report.size_bytes, bytes);
    assert_eq!(
        report.size_bytes,
        database_physical_bytes(&backup_path).unwrap()
    );
    let linked = report.cost.files_linked;
    assert!(
        after <= linked && linked <= before,
        "{after} {linked} {before}"
    );
    assert!(linked > 0 && report.cost.files_copied >= 2);
    assert!(!report.cost.lane_held.is_zero());
    assert!(report.cost.lane_held <= report.cost.elapsed);
    (before, linked, after)
}

#[test]
fn counts_and_bytes_match_an_independent_walk_of_the_files() {
    // Nothing replaces a table during the backup, so both walks see what it linked.
    let (before, linked, after) = counted("cost-counts");
    assert_eq!((before, after), (linked, linked));
}

const ATTEMPTS: usize = 5;

/// The level-0 observation of a backup after `settle` (which may flush), then the table files
/// are captured, then `write` (which only reaches the memtable). A call whose table files at
/// `BeforeEngine` differ from the captured ones had its precondition broken by something other
/// than the backup and is made again, a bounded number of times.
fn observed(tag: &str, settle: impl Fn(&mut Database, &Path), write: impl Fn(&Database)) -> bool {
    for attempt in 0..ATTEMPTS {
        let work = Workspace::new(tag);
        let source = work.path("source");
        let mut database = quiet_source(&source);
        settle(&mut database, &source);
        settle_tables(&database, &source);
        let before = table_files(&source);
        write(&database);
        let (report, held) = backup(&database, &source, &work.path("backup"));
        if held == before {
            return report.cost.new_level0_file_observed;
        }
        eprintln!("{tag}: attempt {attempt}: {held:?} is not {before:?}");
    }
    panic!("{tag}: the table files never held still before the checkpoint");
}

#[test]
fn a_dirty_store_observes_a_new_level0_table() {
    let node = Mutex::new(None);
    assert!(observed(
        "l0-dirty",
        |db, source| {
            *node.lock().unwrap() = Some(db.create_node(vec![], Default::default()).unwrap());
            db.compact_for_test().unwrap();
            await_quiet(source);
        },
        |db| {
            let text = Value::Str("changed".to_owned());
            db.set_node_prop(node.lock().unwrap().unwrap(), PropKeyId(1), text)
                .unwrap();
        },
    ));
}

#[test]
fn a_quiet_store_observes_none() {
    assert!(!observed("l0-quiet", |_, _| {}, |_| {}));
}

#[test]
fn a_deletion_only_memtable_observes_a_new_level0_table() {
    let node = Mutex::new(None);
    assert!(observed(
        "l0-deletes",
        |db, source| {
            *node.lock().unwrap() = Some(db.create_node(vec![], Default::default()).unwrap());
            db.compact_for_test().unwrap();
            await_quiet(source);
        },
        |db| db.delete_node(node.lock().unwrap().unwrap()).unwrap(),
    ));
}

/// Two consecutive backups of a fresh store. The first follows a write and must start from the
/// table files captured before it; the second must start from the files captured once the first
/// has returned and the engine has settled. A pair whose precondition was broken by something
/// else is discarded and a fresh store is tried, a bounded number of times, so neither backup
/// is ever stood in for by a later one.
#[test]
fn a_second_consecutive_backup_observes_none() {
    for attempt in 0..ATTEMPTS {
        let work = Workspace::new("l0-second");
        let source = work.path("source");
        let mut database = quiet_source(&source);
        let node = database.create_node(vec![], Default::default()).unwrap();
        database.compact_for_test().unwrap();
        await_quiet(&source);
        settle_tables(&database, &source);
        let before_first = table_files(&source);
        database
            .set_node_prop(node, PropKeyId(1), Value::Str("changed".to_owned()))
            .unwrap();
        let (first, held_first) = backup(&database, &source, &work.path("first"));
        if held_first != before_first {
            eprintln!("attempt {attempt}: the first checkpoint began from other tables");
            continue;
        }
        assert!(first.cost.new_level0_file_observed);
        settle_tables(&database, &source);
        let before_second = table_files(&source);
        let (second, held_second) = backup(&database, &source, &work.path("second"));
        if held_second != before_second {
            eprintln!("attempt {attempt}: the second checkpoint began from other tables");
            continue;
        }
        assert!(!second.cost.new_level0_file_observed);
        return;
    }
    panic!("no pair of backups began from the table files that were captured");
}

/// Whether `name` is the same file in both directories. A source file that has gone is not a
/// candidate; any other failure to read it is an error.
fn shares_inode(source: &Path, backup: &Path, name: &str) -> bool {
    use std::os::unix::fs::MetadataExt;
    match std::fs::symlink_metadata(source.join(name)) {
        Ok(status) => (status.dev(), status.ino()) == identity(&backup.join(name)),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => false,
        Err(error) => panic!("{name}: {error}"),
    }
}

#[test]
fn a_linked_file_outlives_the_sources_copy_of_it() {
    let work = Workspace::new("cost-survival");
    let (source, backup_path) = (work.path("source"), work.path("backup"));
    let mut database = Database::create(&source).unwrap();
    let key = PropKeyId(1);
    let text = |text: &str| BTreeMap::from([(key, Value::Str(text.to_owned()))]);
    let nodes: Vec<_> = (0..3)
        .map(|_| database.create_node(vec![], text("original")).unwrap())
        .collect();
    database.compact_for_test().unwrap();
    await_quiet(&source);
    let rows = database.store_rows_for_test().unwrap();
    let (report, _) = backup(&database, &source, &backup_path);
    assert!(report.cost.files_linked > 0);

    // A table file both directories hold, before anything changes.
    let name = table_files(&backup_path)
        .into_iter()
        .find(|name| shares_inode(&source, &backup_path, name))
        .expect("a linked table file");
    let original = identity(&backup_path.join(&name));

    // The source overwrites and deletes its data and compacts the old tables away; no
    // snapshot or cursor is held, which the compaction requires.
    database
        .set_node_prop(nodes[0], key, Value::Str("changed".to_owned()))
        .unwrap();
    for node in &nodes[1..] {
        database.delete_node(*node).unwrap();
    }
    database.compact_for_test().unwrap();
    await_quiet(&source);

    assert!(
        !source.join(&name).exists(),
        "the source still holds {name}"
    );
    assert_eq!(identity(&backup_path.join(&name)), original);
    let reopened = Database::open(&backup_path).unwrap();
    assert_eq!(reopened.store_rows_for_test().unwrap(), rows);
    reopened.verify_consistency_for_test().unwrap();
}
