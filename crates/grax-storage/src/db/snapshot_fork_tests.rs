//! Forks of one snapshot and the ranges they scan: one state however many readers, one slot held
//! until the last of them goes, and every node in exactly one range.

use grax_core::{LabelId, NodeId, PropMap};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};

use super::{Database, WriteLimits};
use crate::{IndexReadProduct, SnapshotRead, TraversalScanProduct};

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

    std::thread::scope(|scope| {
        for _ in 0..3 {
            let fork = parent.fork();
            let before = &before;
            scope.spawn(move || {
                for _ in 0..3 {
                    assert_eq!(&seen(&fork, wanted), before);
                    assert_eq!(
                        fork.commit_seq().unwrap(),
                        fork.fork().commit_seq().unwrap()
                    );
                }
            });
        }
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
