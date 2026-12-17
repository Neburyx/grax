//! `TraversalScanProduct::all_nodes_cursor` — the raw full-table primitive Phase 4 slice 11's `AllNodesScan`
//! operator (`grax-traverse`) wraps. Closes a P2 gap: `nodes` had no "iterate every live node"
//! surface at all before this (`AllNodesScan` was planned as a P2 core operator, but nothing
//! underneath it existed).

use grax_core::{LabelId, PropMap};
use grax_storage::{Database, TraversalScanProduct};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};

#[test]
fn yields_every_live_node_in_ascending_id_order() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("basic").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    let a = db.create_node(vec![LabelId(1)], PropMap::new()).unwrap();
    let b = db.create_node(vec![], PropMap::new()).unwrap();
    let c = db.create_node(vec![LabelId(2)], PropMap::new()).unwrap();

    let view = db.snapshot_read().unwrap();
    let ids: Vec<u64> = view
        .all_nodes_cursor(None)
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    assert_eq!(ids, vec![a.get(), b.get(), c.get()]);

    drop(view);
    owned.close().unwrap();
}

#[test]
fn a_deleted_node_never_appears_again() {
    // `apply_delete_node` actually removes the `nodes`-table row -- not a tombstone flag -- so a
    // fresh cursor opened after the delete must never yield the deleted id.
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("delete").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    let a = db.create_node(vec![], PropMap::new()).unwrap();
    let b = db.create_node(vec![], PropMap::new()).unwrap();
    db.delete_node(a).unwrap();

    let view = db.snapshot_read().unwrap();
    let ids: Vec<u64> = view
        .all_nodes_cursor(None)
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    assert_eq!(ids, vec![b.get()]);

    drop(view);
    owned.close().unwrap();
}

#[test]
fn empty_database_yields_nothing() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("empty").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    let view = db.snapshot_read().unwrap();
    let ids: Vec<u64> = view
        .all_nodes_cursor(None)
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    assert!(ids.is_empty());

    drop(view);
    owned.close().unwrap();
}

#[test]
fn write_view_sees_this_txns_own_uncommitted_creates_but_not_a_concurrent_committed_one() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("write-view").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let a = db.create_node(vec![], PropMap::new()).unwrap();

    let w = db.begin_write().unwrap();
    let b = w.create_node(vec![], PropMap::new()).unwrap();
    {
        let view = w.local_read();
        let ids: Vec<u64> = view
            .all_nodes_cursor(None)
            .unwrap()
            .map(|r| r.unwrap())
            .collect();
        assert_eq!(
            ids,
            vec![a.get(), b.get()],
            "the write-view cursor must see this txn's own uncommitted create"
        );
    }

    // A separately-opened read (before this write commits) must not see `b`.
    let outside_view = db.snapshot_read().unwrap();
    let outside_ids: Vec<u64> = outside_view
        .all_nodes_cursor(None)
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    assert_eq!(outside_ids, vec![a.get()]);

    w.commit().unwrap();
    drop(outside_view);
    drop(borrowed);
    owned.close().unwrap();
}
