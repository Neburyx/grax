use std::{collections::BTreeMap, ops::Bound};

use grax_core::{LabelId, MemoryGovernor, MemoryOwner, PropKeyId, PropMap, RelTypeId, Value};
use grax_storage::{
    order_key, tables, CatalogRow, Database, IndexReadProduct, IndexState, LocalAdjCursor,
    LocalLabelCursor, LocalNodeCursor, LocalPropIndexCursor, QueryReadProduct, TopologyReadProduct,
    TraversalScanProduct,
};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};

macro_rules! assert_not_impl {
    ($ty:ty: $bound:path) => {{
        trait AmbiguousIfImpl<A> {
            fn witness() {}
        }
        impl<T: ?Sized> AmbiguousIfImpl<()> for T {}
        impl<T: ?Sized + $bound> AmbiguousIfImpl<u8> for T {}
        let _ = <$ty as AmbiguousIfImpl<_>>::witness;
    }};
}

#[test]
fn local_cursor_family_streams_pending_shapes_and_releases_tables() {
    assert_not_impl!(LocalAdjCursor<'static>: Send);
    assert_not_impl!(LocalAdjCursor<'static>: Sync);
    assert_not_impl!(LocalLabelCursor<'static>: Send);
    assert_not_impl!(LocalLabelCursor<'static>: Sync);
    assert_not_impl!(LocalNodeCursor<'static>: Send);
    assert_not_impl!(LocalNodeCursor<'static>: Sync);
    assert_not_impl!(LocalPropIndexCursor<'static>: Send);
    assert_not_impl!(LocalPropIndexCursor<'static>: Sync);

    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("closed-family").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let label = LabelId(7);
    let prop = PropKeyId(11);
    let rel_early = RelTypeId(3);
    let rel_late = RelTypeId(9);

    let seed = db.begin_write().unwrap();
    let a = seed
        .create_node(vec![label], BTreeMap::from([(prop, Value::Int(1))]))
        .unwrap();
    let b = seed
        .create_node(vec![label], BTreeMap::from([(prop, Value::Int(2))]))
        .unwrap();
    let retired = seed.create_node(Vec::new(), PropMap::new()).unwrap();
    let old_edge = seed.create_edge(a, b, rel_late, PropMap::new()).unwrap();
    let index_id = seed.next_index_id().unwrap();
    let generation = seed.next_generation(index_id).unwrap();
    seed.set_index_definition(label, prop, index_id, generation)
        .unwrap();
    seed.set_index_catalog(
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
    let one = order_key::encode(&Value::Int(1)).unwrap();
    let two = order_key::encode(&Value::Int(2)).unwrap();
    seed.prop_index_insert(index_id, generation, &one, a)
        .unwrap();
    seed.prop_index_insert(index_id, generation, &two, b)
        .unwrap();
    seed.commit().unwrap();

    let write = db.begin_write().unwrap();
    write.delete_edge(old_edge).unwrap();
    write.remove_label(b, label).unwrap();
    write.delete_node(retired).unwrap();
    write
        .prop_index_remove(index_id, generation, &two, b)
        .unwrap();
    let c = write
        .create_node(vec![label], BTreeMap::from([(prop, Value::Int(3))]))
        .unwrap();
    let out = write.create_edge(a, c, rel_early, PropMap::new()).unwrap();
    let incoming = write.create_edge(c, a, rel_late, PropMap::new()).unwrap();
    let three = order_key::encode(&Value::Int(3)).unwrap();
    write
        .prop_index_insert(index_id, generation, &three, c)
        .unwrap();

    let lo = tables::k_prop_index(index_id.get(), generation.get(), &one, a.get());
    let hi = tables::k_prop_index(index_id.get(), generation.get(), &three, c.get());
    let governor = MemoryGovernor::new(64 * 1024);
    {
        let local = write.local_read();
        let mut out_cursor = local.out_cursor(a.get(), None, Some(&governor)).unwrap();
        let mut out_cursor_peer = local.out_cursor(a.get(), None, Some(&governor)).unwrap();
        let mut in_cursor = local.in_cursor(a.get(), None, Some(&governor)).unwrap();
        let mut labels = local.label_cursor(label.get(), Some(&governor)).unwrap();
        let mut nodes = local.all_nodes_cursor(Some(&governor)).unwrap();
        let mut props = local
            .prop_index_cursor(
                Bound::Excluded(lo.as_slice()),
                Bound::Included(hi.as_slice()),
                Some(&governor),
            )
            .unwrap();

        assert!(governor.in_use_by(MemoryOwner::Query) > 0);
        let expected_out = (out.get(), c.get(), rel_early.get());
        assert_eq!(out_cursor.next().unwrap().unwrap(), expected_out);
        assert_eq!(out_cursor_peer.next().unwrap().unwrap(), expected_out);
        assert!(out_cursor.next().is_none());
        assert!(out_cursor_peer.next().is_none());
        assert_eq!(
            in_cursor.by_ref().collect::<Result<Vec<_>, _>>().unwrap(),
            vec![(incoming.get(), c.get(), rel_late.get())]
        );
        assert_eq!(
            labels.by_ref().collect::<Result<Vec<_>, _>>().unwrap(),
            vec![a.get(), c.get()]
        );
        assert_eq!(
            local
                .node(a, db.database_id())
                .unwrap()
                .expect("node hydration through the live shared owner")
                .id,
            a
        );
        assert!(
            QueryReadProduct::peek_node_extra_bytes(&local, a, db.database_id())
                .unwrap()
                .is_some()
        );
        assert_eq!(
            nodes.by_ref().collect::<Result<Vec<_>, _>>().unwrap(),
            vec![a.get(), b.get(), c.get()]
        );
        assert_eq!(
            props.by_ref().collect::<Result<Vec<_>, _>>().unwrap(),
            vec![c.get()]
        );

        write.create_node(Vec::new(), PropMap::new()).unwrap();
        drop((out_cursor, out_cursor_peer, in_cursor, labels, nodes, props));
        assert_eq!(governor.in_use_by(MemoryOwner::Query), 0);

        let mut early = local.label_cursor(label.get(), Some(&governor)).unwrap();
        assert_eq!(early.next().unwrap().unwrap(), a.get());
        drop(early);
        write.add_label(b, label).unwrap();
        assert_eq!(governor.in_use_by(MemoryOwner::Query), 0);
    }
    write.rollback();
    drop(borrowed);
    owned.close().unwrap();
}
