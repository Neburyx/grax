use std::collections::BTreeMap;
use std::sync::mpsc;

use grax_core::Value;
use grax_storage::{Catalog, Database, DictKind};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};

#[test]
fn explicit_products_preserve_snapshot_ownership_and_local_pending_reads() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("snapshot-local").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();

    let seed = db.begin_write().unwrap();
    let label = seed.intern_label("Committed").unwrap();
    let reltype = seed.intern_reltype("CONNECTS").unwrap();
    let prop = seed.intern_propkey("value").unwrap();
    let committed = seed
        .create_node(vec![label], BTreeMap::from([(prop, Value::Int(7))]))
        .unwrap();
    let peer = seed.create_node(Vec::new(), BTreeMap::new()).unwrap();
    let committed_edge = seed
        .create_edge(committed, peer, reltype, BTreeMap::new())
        .unwrap();
    seed.commit().unwrap();

    let baseline = db.open_read_txn_count();
    let snapshot = borrowed.retain(|db| db.snapshot_read().unwrap());
    assert_eq!(db.open_read_txn_count(), baseline + 1);
    let database_id = db.database_id();
    let (started_tx, started_rx) = mpsc::sync_channel(0);
    let (run_tx, run_rx) = mpsc::sync_channel(0);
    let (checked_tx, checked_rx) = mpsc::sync_channel(0);
    let (committed_tx, committed_rx) = mpsc::sync_channel(0);
    let moved = std::thread::spawn(move || {
        started_tx.send(()).unwrap();
        run_rx.recv().unwrap();

        assert_eq!(snapshot.get().node_count().unwrap(), 2);
        assert_eq!(snapshot.get().edge_count().unwrap(), 1);
        assert_eq!(snapshot.get().label_cardinality(label).unwrap(), 1);
        assert_eq!(snapshot.get().reltype_count(reltype).unwrap(), 1);
        assert_eq!(
            snapshot
                .get()
                .dict_id_raw(DictKind::Label, "Committed")
                .unwrap(),
            Some(label.get())
        );
        assert_eq!(
            snapshot
                .get()
                .dict_name_raw(DictKind::Label, label.get())
                .unwrap(),
            Some("Committed".to_owned())
        );
        assert_eq!(
            snapshot
                .get()
                .dict_id_raw(DictKind::RelType, "CONNECTS")
                .unwrap(),
            Some(reltype.get())
        );
        assert_eq!(
            snapshot
                .get()
                .dict_name_raw(DictKind::RelType, reltype.get())
                .unwrap(),
            Some("CONNECTS".to_owned())
        );
        let node = snapshot
            .get()
            .node(committed, database_id)
            .unwrap()
            .unwrap();
        assert!(matches!(node.props.get(&prop), Some(Value::Int(7))));
        let edge = snapshot
            .get()
            .edge(committed_edge, database_id)
            .unwrap()
            .unwrap();
        assert_eq!((edge.src, edge.dst, edge.ty), (committed, peer, reltype));
        assert_eq!(snapshot.get().avg_degree(None).unwrap(), 0.5);
        checked_tx.send(()).unwrap();

        committed_rx.recv().unwrap();
        assert_eq!(snapshot.get().node_count().unwrap(), 2);
        assert_eq!(snapshot.get().edge_count().unwrap(), 1);
        assert!(snapshot
            .get()
            .node(committed, database_id)
            .unwrap()
            .is_some());
        assert!(snapshot
            .get()
            .edge(committed_edge, database_id)
            .unwrap()
            .is_some());
    });

    started_rx.recv().unwrap();
    assert_eq!(db.open_read_txn_count(), baseline + 1);
    run_tx.send(()).unwrap();
    checked_rx.recv().unwrap();
    assert_eq!(db.open_read_txn_count(), baseline + 1);

    let later = db.begin_write().unwrap();
    let later_node = later.create_node(Vec::new(), BTreeMap::new()).unwrap();
    let later_edge = later
        .create_edge(committed, peer, reltype, BTreeMap::new())
        .unwrap();
    later.commit().unwrap();
    assert_eq!(db.open_read_txn_count(), baseline + 1);
    committed_tx.send(()).unwrap();
    moved.join().unwrap();
    assert_eq!(db.open_read_txn_count(), baseline);

    let write = db.begin_write().unwrap();
    let pending_label = write.intern_label("Pending").unwrap();
    let pending_reltype = write.intern_reltype("PENDING_CONNECTS").unwrap();
    let pending = write
        .create_node(vec![pending_label], BTreeMap::new())
        .unwrap();
    let pending_peer = write.create_node(Vec::new(), BTreeMap::new()).unwrap();
    write.set_node_prop(pending, prop, Value::Int(11)).unwrap();
    let pending_edge = write
        .create_edge(pending, pending_peer, pending_reltype, BTreeMap::new())
        .unwrap();
    write
        .set_edge_prop(pending_edge, prop, Value::Int(13))
        .unwrap();
    write.delete_node(later_node).unwrap();
    write.delete_edge(committed_edge).unwrap();

    let before_local = db.open_read_txn_count();
    {
        let local = write.local_read();
        assert_eq!(db.open_read_txn_count(), before_local);
        assert!(local.node(later_node, database_id).unwrap().is_none());
        let pending_node = local.node(pending, database_id).unwrap().unwrap();
        assert!(matches!(
            pending_node.props.get(&prop),
            Some(Value::Int(11))
        ));
        assert_eq!(local.node_count().unwrap(), 4);
        assert!(local.edge(committed_edge, database_id).unwrap().is_none());
        assert!(local.edge(later_edge, database_id).unwrap().is_some());
        let edge = local.edge(pending_edge, database_id).unwrap().unwrap();
        assert_eq!(edge.ty, pending_reltype);
        assert!(matches!(edge.props.get(&prop), Some(Value::Int(13))));
        assert_eq!(local.edge_count().unwrap(), 2);
        assert_eq!(local.label_cardinality(pending_label).unwrap(), 1);
        assert_eq!(local.reltype_count(reltype).unwrap(), 1);
        assert_eq!(local.reltype_count(pending_reltype).unwrap(), 1);
        assert_eq!(
            local.dict_id_raw(DictKind::Label, "Pending").unwrap(),
            Some(pending_label.get())
        );
        assert_eq!(
            local
                .dict_name_raw(DictKind::Label, pending_label.get())
                .unwrap(),
            Some("Pending".to_owned())
        );
        assert_eq!(
            local
                .dict_name_raw(DictKind::RelType, pending_reltype.get())
                .unwrap(),
            Some("PENDING_CONNECTS".to_owned())
        );
    }
    assert_eq!(
        write.catalog().reltype_id("PENDING_CONNECTS").unwrap(),
        Some(pending_reltype)
    );
    write.rollback();

    assert_eq!(db.node_count().unwrap(), 3);
    assert_eq!(db.edge_count().unwrap(), 2);
    assert!(db.node(committed).unwrap().is_some());
    assert!(db.edge(committed_edge).unwrap().is_some());
    {
        let catalog = db.catalog().unwrap();
        assert_eq!(catalog.label_id("Pending").unwrap(), None);
    }

    drop(borrowed);
    owned.close().unwrap();
}
