use std::{collections::BTreeMap, ops::Bound};

use grax_core::{MemoryGovernor, MemoryOwner, PropMap, Value};
use grax_storage::{
    order_key, tables, AdjCursor, CatalogRow, Database, IndexReadProduct, IndexState, LabelCursor,
    NodeCursor, PropIndexCursor, TopologyReadProduct, TraversalScanProduct,
};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};

fn assert_send_static<T: Send + 'static>() {}

#[test]
fn phase_r_slice3i_owned_cursor_family_moves_streams_and_releases_once() {
    assert_send_static::<AdjCursor>();
    assert_send_static::<LabelCursor>();
    assert_send_static::<NodeCursor>();
    assert_send_static::<PropIndexCursor>();

    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("closed-family").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    let write = db.begin_write().unwrap();
    let label = write.intern_label("Selected").unwrap();
    let rel_early = write.intern_reltype("EARLY").unwrap();
    let rel_late = write.intern_reltype("LATE").unwrap();
    let prop = write.intern_propkey("rank").unwrap();
    let a = write
        .create_node(vec![label], BTreeMap::from([(prop, Value::Int(1))]))
        .unwrap();
    let b = write
        .create_node(vec![label], BTreeMap::from([(prop, Value::Int(2))]))
        .unwrap();
    let c = write
        .create_node(Vec::new(), BTreeMap::from([(prop, Value::Int(3))]))
        .unwrap();
    let out_late = write.create_edge(a, c, rel_late, PropMap::new()).unwrap();
    let out_early = write.create_edge(a, b, rel_early, PropMap::new()).unwrap();
    let incoming = write.create_edge(c, a, rel_late, PropMap::new()).unwrap();

    let index_id = write.next_index_id().unwrap();
    let generation = write.next_generation(index_id).unwrap();
    write
        .set_index_definition(label, prop, index_id, generation)
        .unwrap();
    write
        .set_index_catalog(
            index_id,
            generation,
            &CatalogRow {
                state: IndexState::Online,
                error: None,
                watermark: None,
                job_id: None,
            },
        )
        .unwrap();
    for (value, node) in [(1, a), (2, b), (3, c)] {
        let encoded = order_key::encode(&Value::Int(value)).unwrap();
        write
            .prop_index_insert(index_id, generation, &encoded, node)
            .unwrap();
    }
    write.commit().unwrap();

    let lo = tables::k_prop_index(
        index_id.get(),
        generation.get(),
        &order_key::encode(&Value::Int(1)).unwrap(),
        a.get(),
    );
    let hi = tables::k_prop_index(
        index_id.get(),
        generation.get(),
        &order_key::encode(&Value::Int(3)).unwrap(),
        c.get(),
    );
    let governor = MemoryGovernor::new(64 * 1024);
    let snapshot = owned.retain(|db| db.snapshot_read().unwrap());
    let out = snapshot
        .get()
        .out_cursor(a.get(), None, Some(&governor))
        .unwrap();
    let incoming_cursor = snapshot
        .get()
        .in_cursor(a.get(), None, Some(&governor))
        .unwrap();
    let labels = snapshot
        .get()
        .label_cursor(label.get(), Some(&governor))
        .unwrap();
    let nodes = snapshot.get().all_nodes_cursor(Some(&governor)).unwrap();
    let prop_range = snapshot
        .get()
        .prop_index_cursor(
            Bound::Excluded(lo.as_slice()),
            Bound::Included(hi.as_slice()),
            Some(&governor),
        )
        .unwrap();
    let empty = snapshot
        .get()
        .label_cursor(label.get() + 1, Some(&governor))
        .unwrap();
    let mut early_stop = snapshot.get().all_nodes_cursor(Some(&governor)).unwrap();

    assert_eq!(db.open_read_txn_count(), 1);
    assert!(governor.in_use_by(MemoryOwner::Query) > 0);
    assert_eq!(early_stop.next().unwrap().unwrap(), a.get());
    drop(snapshot);
    assert_eq!(
        db.open_read_txn_count(),
        1,
        "owned cursors must keep the one source snapshot registered"
    );

    let out = std::thread::spawn(move || out.collect::<Result<Vec<_>, _>>())
        .join()
        .unwrap()
        .unwrap();
    let incoming_seen = std::thread::spawn(move || incoming_cursor.collect::<Result<Vec<_>, _>>())
        .join()
        .unwrap()
        .unwrap();
    let labels = std::thread::spawn(move || labels.collect::<Result<Vec<_>, _>>())
        .join()
        .unwrap()
        .unwrap();
    let nodes = std::thread::spawn(move || nodes.collect::<Result<Vec<_>, _>>())
        .join()
        .unwrap()
        .unwrap();
    let prop_range = std::thread::spawn(move || prop_range.collect::<Result<Vec<_>, _>>())
        .join()
        .unwrap()
        .unwrap();
    let empty = std::thread::spawn(move || empty.collect::<Result<Vec<_>, _>>())
        .join()
        .unwrap()
        .unwrap();
    std::thread::spawn(move || drop(early_stop)).join().unwrap();

    assert_eq!(
        out,
        vec![
            (out_early.get(), b.get(), rel_early.get()),
            (out_late.get(), c.get(), rel_late.get()),
        ]
    );
    assert_eq!(
        incoming_seen,
        vec![(incoming.get(), c.get(), rel_late.get())]
    );
    assert_eq!(labels, vec![a.get(), b.get()]);
    assert_eq!(nodes, vec![a.get(), b.get(), c.get()]);
    assert_eq!(prop_range, vec![b.get(), c.get()]);
    assert!(empty.is_empty());
    assert_eq!(db.open_read_txn_count(), 0);
    assert_eq!(governor.in_use_by(MemoryOwner::Query), 0);

    owned.close().unwrap();
}
