//! A write the engine refuses because a cursor or read is still live on its own session is
//! counted per database. The count rises by one for a refusal the test provokes itself, and stays
//! put across the write paths that scan while they write: node and edge deletion, and index
//! maintenance on a property change.

mod commit_matrix;

use commit_matrix::sets::{apply, SETS};
use grax_core::{NodeId, PropKeyId, PropMap, Value};
use grax_storage::{Database, TraversalScanProduct};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};

fn database(name: &'static str) -> (TemporaryCleanupAuthority, OwnedTemporaryDatabase<Database>) {
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(name).unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    (authority, owned)
}

#[test]
fn a_write_while_a_local_cursor_is_live_is_refused_and_counted() {
    let (_authority, owned) = database("refusal-witness");
    let db = owned.handle();
    let baseline = db.refused_writes_for_test();
    assert_eq!(baseline, 0, "a fresh database has refused nothing");

    let txn = db.begin_write().unwrap();
    let local = txn.local_read();
    let cursor = local.all_nodes_cursor(None).unwrap();
    assert!(txn.create_node(vec![], PropMap::new()).is_err());
    assert_eq!(db.refused_writes_for_test(), baseline + 1);

    drop(cursor);
    txn.create_node(vec![], PropMap::new()).unwrap();
    assert_eq!(
        db.refused_writes_for_test(),
        baseline + 1,
        "no second refusal"
    );
    txn.rollback();
    owned.close().unwrap();
}

#[test]
fn deletes_and_index_maintenance_never_hit_the_live_read_refusal() {
    let (_authority, owned) = database("refusal-paths");
    let db = owned.handle();

    // Plain and detaching node deletes check for edges and detach them with scans of their own.
    let bulk = &SETS[3];
    (bulk.setup)(db);
    let baseline = db.refused_writes_for_test();
    apply(db, &bulk.mutation).unwrap();
    assert_eq!(db.refused_writes_for_test(), baseline, "node deletes");
    owned.close().unwrap();

    // Changing and removing an indexed property rewrites its index entry.
    let (_authority, owned) = database("refusal-index-maintenance");
    let db = owned.handle();
    let indexed = &SETS[1];
    (indexed.setup)(db);
    let baseline = db.refused_writes_for_test();
    let txn = db.begin_write().unwrap();
    txn.set_node_prop(NodeId(0), PropKeyId(1), Value::Int(9))
        .unwrap();
    txn.commit().unwrap();
    let txn = db.begin_write().unwrap();
    txn.remove_node_prop(NodeId(0), PropKeyId(1)).unwrap();
    txn.commit().unwrap();
    assert_eq!(
        db.refused_writes_for_test(),
        baseline,
        "indexed property writes"
    );
    owned.close().unwrap();
}
