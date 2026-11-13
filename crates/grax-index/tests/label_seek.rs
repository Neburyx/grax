//! Slice-2 gates: `label_seek` returns exactly the nodes carrying a label (against a brute-force
//! oracle), agrees after add/remove maintenance, reads correctly through a write-view (RYOW), and
//! is not an accidental full-table scan (a moderate-scale differential timing check against
//! `Topology::edges_between`'s established E-index proof pattern).
#![cfg(unix)]

use grax_core::{LabelId, MemoryGovernor, NodeId};
use grax_index::label_seek;
use grax_storage::Database;
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use std::collections::{BTreeMap, BTreeSet};
use std::time::Instant;

type Props = BTreeMap<grax_core::PropKeyId, grax_core::Value>;

fn seek_set(db: &Database, label: LabelId) -> BTreeSet<u64> {
    let view = db.snapshot_read().unwrap();
    label_seek(&view, label, None)
        .unwrap()
        .map(|r| r.unwrap().get())
        .collect()
}

#[test]
fn seek_returns_exactly_the_labeled_nodes() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("label-seek-basic").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let a = db.create_node(vec![LabelId(1)], Props::new()).unwrap();
    let b = db
        .create_node(vec![LabelId(1), LabelId(2)], Props::new())
        .unwrap();
    let c = db.create_node(vec![LabelId(2)], Props::new()).unwrap();
    let _d = db.create_node(vec![], Props::new()).unwrap(); // no labels at all

    assert_eq!(seek_set(db, LabelId(1)), BTreeSet::from([a.get(), b.get()]));
    assert_eq!(seek_set(db, LabelId(2)), BTreeSet::from([b.get(), c.get()]));
    assert_eq!(seek_set(db, LabelId(99)), BTreeSet::new(), "unused label");

    drop(borrowed);
    owned.close().unwrap();
}

#[test]
fn seek_agrees_after_add_and_remove_label() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("label-seek-addremove").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let a = db.create_node(vec![LabelId(1)], Props::new()).unwrap();
    let b = db.create_node(vec![], Props::new()).unwrap();

    db.add_label(b, LabelId(1)).unwrap();
    assert_eq!(seek_set(db, LabelId(1)), BTreeSet::from([a.get(), b.get()]));

    db.remove_label(a, LabelId(1)).unwrap();
    assert_eq!(seek_set(db, LabelId(1)), BTreeSet::from([b.get()]));

    drop(borrowed);
    owned.close().unwrap();
}

#[test]
fn seek_reads_through_a_write_view_ryow() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("label-seek-ryow").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let existing = db.create_node(vec![LabelId(1)], Props::new()).unwrap();

    let w = db.begin_write().unwrap();
    let fresh = w.create_node(vec![LabelId(1)], Props::new()).unwrap();
    {
        let view = w.local_read();
        let seen: BTreeSet<u64> = label_seek(&view, LabelId(1), None)
            .unwrap()
            .map(|r| r.unwrap().get())
            .collect();
        assert_eq!(
            seen,
            BTreeSet::from([existing.get(), fresh.get()]),
            "an uncommitted create in the same WriteTxn must be visible to a seek over its own view"
        );
    }
    w.commit().unwrap();

    drop(borrowed);
    owned.close().unwrap();
}

#[test]
fn governed_seek_charges_and_releases_a_reservation() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("label-seek-governed").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let _ = db.create_node(vec![LabelId(1)], Props::new()).unwrap();

    let gov = MemoryGovernor::new(1 << 20);
    let view = db.snapshot_read().unwrap();
    let seek = label_seek(&view, LabelId(1), Some(&gov)).unwrap();
    assert!(
        gov.in_use() > 0,
        "a governed seek must hold a live reservation"
    );
    drop(seek);
    assert_eq!(
        gov.in_use(),
        0,
        "the reservation releases when the seek drops"
    );

    drop(view);
    drop(borrowed);
    owned.close().unwrap();
}

/// The E-index (`edges_between`) proof pattern, applied to `label_index`: a seek for a rare label
/// must not cost anywhere near what a full scan of a common label would, showing the bounded
/// prefix range iterates only the requested label's entries rather than the whole table.
#[test]
fn seek_is_not_an_accidental_full_table_scan() {
    const COMMON: u64 = 20_000;
    const BATCH: u64 = 5_000;
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("label-seek-scale").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();

    // Batched into a handful of commits (not one fsync'd auto-commit per node, which would make
    // *building the fixture* the slow part and swamp the seek-timing signal this test cares about).
    let mut i = 0;
    while i < COMMON {
        let end = (i + BATCH).min(COMMON);
        let w = db.begin_write().unwrap();
        for j in i..end {
            let mut labels = vec![LabelId(1)];
            if j == COMMON / 2 {
                labels.push(LabelId(2)); // exactly one node also carries the rare label
            }
            w.create_node(labels, Props::new()).unwrap();
        }
        w.commit().unwrap();
        i = end;
    }

    let view = db.snapshot_read().unwrap();

    let t = Instant::now();
    let rare: Vec<NodeId> = label_seek(&view, LabelId(2), None)
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    let t_rare = t.elapsed();

    let t = Instant::now();
    let common: Vec<NodeId> = label_seek(&view, LabelId(1), None)
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    let t_common = t.elapsed();

    assert_eq!(rare.len(), 1);
    assert_eq!(common.len(), COMMON as usize);
    // A full-table-scan bug would make the "rare" seek cost roughly the same as the "common" one
    // (both would walk every entry). A real prefix seek costs close to nothing regardless of how
    // large the *other* label's population is.
    assert!(
        t_rare < t_common,
        "a seek for 1 rare node took {t_rare:?}, >= the {COMMON}-node common seek's {t_common:?} \
         -- looks like a full-table scan, not a prefix range"
    );

    drop(view);
    drop(borrowed);
    owned.close().unwrap();
}
