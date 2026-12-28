//! Forks of one snapshot and the ranges they scan: one state however many readers, one slot held
//! until the last of them goes, and every node in exactly one range.

use std::sync::{
    atomic::{AtomicBool, Ordering},
    Barrier,
};

use grax_core::{LabelId, NodeId, PropMap};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};

use super::{CfId, Database, WriteLimits};
use crate::{
    kv::read_fault, tables, FaultSite, FaultStatusKind, IndexReadProduct, SnapshotRead,
    StorageError, TraversalScanProduct,
};

struct SetOnDrop<'a>(&'a AtomicBool);

impl Drop for SetOnDrop<'_> {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}

fn owned_db(tag: &str) -> OwnedTemporaryDatabase<Database> {
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
    OwnedTemporaryDatabase::create(&authority, |path| {
        Database::create_with_limits(path, WriteLimits::default())
    })
    .unwrap()
}

fn label(db: &Database, name: &str) -> LabelId {
    let write = db.begin_write().unwrap();
    let id = write.intern_label(name).unwrap();
    write.commit().unwrap();
    id
}

fn nodes(db: &Database, count: usize, label_of: impl Fn(usize) -> Vec<LabelId>) -> Vec<NodeId> {
    (0..count)
        .map(|at| db.create_node(label_of(at), PropMap::new()).unwrap())
        .collect()
}

fn ids<E: std::fmt::Debug>(cursor: impl Iterator<Item = Result<u64, E>>) -> Vec<u64> {
    cursor.map(Result::unwrap).collect()
}

/// What `read` sees of one label and of all nodes, range by range, after checking that the ranges
/// give what the whole cursors give.
fn seen(read: &SnapshotRead, label: LabelId) -> (Vec<u64>, Vec<u64>) {
    let labelled: Vec<u64> = read
        .label_ranges(label.get())
        .unwrap()
        .into_iter()
        .flat_map(|range| {
            let part = ids(read.label_cursor_between(label.get(), range, None).unwrap());
            assert!(!part.is_empty());
            part
        })
        .collect();
    let all: Vec<u64> = read
        .node_ranges()
        .unwrap()
        .into_iter()
        .flat_map(|range| {
            let part = ids(read.node_cursor_between(range, None).unwrap());
            assert!(!part.is_empty());
            part
        })
        .collect();
    assert_eq!(labelled, ids(read.label_cursor(label.get(), None).unwrap()));
    assert_eq!(all, ids(read.all_nodes_cursor(None).unwrap()));
    (labelled, all)
}

#[test]
#[allow(clippy::single_range_in_vec_init)] // one expected range
fn ranges_cover_every_node_once() {
    let owned = owned_db("fork-ranges");
    let db = owned.handle();
    let [none, one, below, wanted, above] =
        ["None", "One", "Below", "Wanted", "Above"].map(|name| label(db, name));

    let empty = db.snapshot_read().unwrap();
    assert!(empty.node_ranges().unwrap().is_empty());
    assert!(empty.label_ranges(none.get()).unwrap().is_empty());
    drop(empty);

    // Labels on both sides of `wanted`, and `wanted` bunched at the low ids with one far off.
    let made = nodes(db, 600, |at| match at {
        0..=199 => vec![below, wanted, above],
        300 => vec![one],
        599 => vec![wanted],
        _ => vec![below, above],
    });
    for node in made.iter().step_by(7).skip(1) {
        db.delete_node(*node).unwrap();
    }

    let read = db.snapshot_read().unwrap();
    assert!(read.label_ranges(none.get()).unwrap().is_empty());
    let lone = made[300].get();
    assert_eq!(read.label_ranges(one.get()).unwrap(), [lone..=lone]);
    for label in [below, wanted, above] {
        let (labelled, all) = seen(&read, label);
        assert!(!labelled.is_empty());
        assert_eq!(all.len() as u64, read.node_count().unwrap());
    }
    assert!(read.label_ranges(wanted.get()).unwrap().len() >= 64);
    drop(read);
    owned.close().unwrap();
}

#[test]
fn forks_read_one_state_while_writes_go_on() {
    let owned = owned_db("fork-writes");
    let db = owned.handle();
    let wanted = label(db, "Wanted");
    let made = nodes(db, 300, |_| vec![wanted]);
    let parent = db.snapshot_read().unwrap();
    let before = seen(&parent, wanted);

    // The writer starts once every reader is running, and they read until it has finished.
    let started = Barrier::new(4);
    let written = AtomicBool::new(false);
    std::thread::scope(|scope| {
        for _ in 0..3 {
            let fork = parent.fork();
            let (before, started, written) = (&before, &started, &written);
            scope.spawn(move || {
                started.wait();
                loop {
                    let last = written.load(Ordering::Acquire);
                    assert_eq!(&seen(&fork, wanted), before);
                    assert_eq!(
                        fork.commit_seq().unwrap(),
                        fork.fork().commit_seq().unwrap()
                    );
                    if last {
                        break;
                    }
                }
            });
        }
        started.wait();
        // Set on unwinding too, so that a failed write does not leave the readers going.
        let _written = SetOnDrop(&written);
        for node in made.iter().step_by(3) {
            db.delete_node(*node).unwrap();
        }
        nodes(db, 100, |_| vec![wanted]);
    });

    // A fork taken after the writes still reads the parent's state.
    assert_eq!(seen(&parent.fork(), wanted), before);
    assert_eq!(
        parent.commit_seq().unwrap(),
        parent.fork().commit_seq().unwrap()
    );
    let later = db.snapshot_read().unwrap();
    assert_ne!(seen(&later, wanted), before);
    drop((parent, later));
    owned.close().unwrap();
}

#[test]
fn a_fork_keeps_the_one_slot_until_the_last_reader_goes() {
    let owned = owned_db("fork-retention");
    let db = owned.handle();
    let wanted = label(db, "Wanted");
    nodes(db, 3, |_| vec![wanted]);

    let parent = db.snapshot_read().unwrap();
    let forks = [parent.fork(), parent.fork()];
    let held = db.lease_observation_for_test();
    assert_eq!((held.live_leases, held.leases_opened), (1, 1));
    assert_eq!(db.open_read_txn_count(), 1);
    drop(parent);
    let [first, second] = forks;
    assert_eq!(seen(&first, wanted).0.len(), 3);
    drop(first);
    let range = second.label_ranges(wanted.get()).unwrap().remove(0);
    let mut cursor = second
        .label_cursor_between(wanted.get(), range, None)
        .unwrap();
    drop(second);
    assert!(cursor.next().is_some());
    assert_eq!(db.open_read_txn_count(), 1);
    drop(cursor);
    assert_eq!(db.open_read_txn_count(), 0);
    let gone = db.lease_observation_for_test();
    assert_eq!((gone.live_leases, gone.engine_snapshots), (0, 0));
    owned.close().unwrap();
}

/// The label and node ranges of a store holding label 7 on the nodes 1, 2 and 2^57, with one more
/// row planted under `damaged`.
fn ranges_beside(family: CfId, damaged: &[u8]) -> [Result<(), StorageError>; 2] {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("fork-damaged").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| {
        drop(Database::create(path)?);
        let rows: Vec<_> = [1_u64, 2, 1 << 57]
            .into_iter()
            .flat_map(|id| {
                [
                    (CfId::Nodes, id.to_be_bytes().to_vec(), Vec::new()),
                    (
                        CfId::LabelIndex,
                        tables::k_label(7, id).to_vec(),
                        Vec::new(),
                    ),
                ]
            })
            .chain([(family, damaged.to_vec(), Vec::new())])
            .collect();
        crate::kv::plant_rows_for_test(path, &rows);
        Database::open(path)
    })
    .unwrap();
    let read = owned.handle().snapshot_read().unwrap();
    let found = [read.label_ranges(7).map(drop), read.node_ranges().map(drop)];
    drop(read);
    owned.close().unwrap();
    found
}

#[test]
fn a_damaged_key_is_reported_wherever_it_sorts() {
    let long = |key: &[u8]| [key, &[1]].concat();
    // Before every key, between two neighbours, in the gap behind a range, and after every key.
    for damaged in [
        tables::k_label(7, 0)[..5].to_vec(),
        long(&tables::k_label(7, 1)),
        long(&tables::k_label(7, 2)),
        long(&tables::k_label(7, 1 << 56)),
        long(&tables::k_label(7, 1 << 57)),
    ] {
        let [label, _] = ranges_beside(CfId::LabelIndex, &damaged);
        assert!(
            matches!(label, Err(StorageError::Codec(_))),
            "{damaged:?}: {label:?}"
        );
    }
    for damaged in [
        vec![0],
        long(&1u64.to_be_bytes()),
        long(&2u64.to_be_bytes()),
        long(&(1u64 << 56).to_be_bytes()),
        long(&u64::MAX.to_be_bytes()),
    ] {
        let [_, nodes] = ranges_beside(CfId::Nodes, &damaged);
        assert!(
            matches!(nodes, Err(StorageError::Codec(_))),
            "{damaged:?}: {nodes:?}"
        );
    }
}

#[test]
fn a_failed_seek_is_returned_and_leaks_nothing() {
    let owned = owned_db("fork-faults");
    let db = owned.handle();
    let wanted = label(db, "Wanted");
    nodes(db, 3, |_| vec![wanted]);
    let read = db.snapshot_read().unwrap();
    type Cut = fn(&SnapshotRead, LabelId) -> Result<usize, StorageError>;
    let cuts: [(CfId, Cut); 2] = [
        (CfId::LabelIndex, |read, label| {
            read.label_ranges(label.get()).map(|ranges| ranges.len())
        }),
        (CfId::Nodes, |read, _| {
            read.node_ranges().map(|ranges| ranges.len())
        }),
    ];
    for (family, cut) in cuts {
        // The seeks are one for the first id, one for the last, and one for each of the ranges.
        for seek in 0..5 {
            let injected = StorageError::Io(format!("seek {seek}"));
            read_fault::arm(family, seek, injected.clone(), || {});
            assert_eq!(
                cut(&read, wanted).unwrap_err().to_string(),
                injected.to_string()
            );
            read_fault::disarm();
            assert_eq!(cut(&read, wanted).unwrap(), 3);
        }
    }

    db.force_read_failures_for_test(true);
    assert!(read.label_ranges(wanted.get()).is_err());
    db.force_read_failures_for_test(false);
    // Damage any read has recorded is reported, also where there is nothing to find.
    let recorded = db.report_status_for_test(
        FaultStatusKind::Corruption,
        "Corruption: planted",
        FaultSite::Read,
    );
    for found in [read.label_ranges(wanted.get() + 1), read.node_ranges()] {
        assert_eq!(found.unwrap_err().to_string(), recorded.to_string());
    }
    drop(read);
    assert_eq!(db.open_read_txn_count(), 0);
    assert_eq!(db.lease_observation_for_test().live_leases, 0);
    owned.close().unwrap();
}

#[test]
fn an_exhausted_range_gives_an_empty_cursor() {
    let owned = owned_db("fork-exhausted");
    let db = owned.handle();
    let wanted = label(db, "Wanted");
    let made = nodes(db, 2, |_| vec![wanted]);
    let read = db.snapshot_read().unwrap();
    for node in made {
        let mut range = node.get()..=node.get();
        assert_eq!(range.next(), Some(node.get()));
        let labelled = read.label_cursor_between(wanted.get(), range.clone(), None);
        assert!(ids(labelled.unwrap()).is_empty(), "{range:?}");
        let all = read.node_cursor_between(range.clone(), None);
        assert!(ids(all.unwrap()).is_empty(), "{range:?}");
    }
    drop(read);
    owned.close().unwrap();
}

#[test]
fn a_fork_and_its_cursor_outlive_the_database_handle() {
    let mut target = TemporaryDatabaseTarget::reserve("fork-outlives").unwrap();
    let db = Database::create(target.path()).unwrap();
    let wanted = label(&db, "Wanted");
    nodes(&db, 3, |_| vec![wanted]);
    let parent = db.snapshot_read().unwrap();
    let fork = parent.fork();
    let range = fork.label_ranges(wanted.get()).unwrap().remove(0);
    let mut cursor = fork
        .label_cursor_between(wanted.get(), range, None)
        .unwrap();
    drop((parent, db));

    assert!(Database::open(target.path()).is_err());
    assert_eq!(seen(&fork, wanted).0.len(), 3);
    drop(fork);
    assert!(Database::open(target.path()).is_err());
    assert!(cursor.next().unwrap().is_ok());
    drop(cursor);
    drop(Database::open(target.path()).unwrap());
    target.cleanup().unwrap();
}
