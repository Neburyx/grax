mod phase5_record_size {
    //! Phase 5 Slice 06b.1 gate: the nonallocating `QueryReadProduct::peek_node_extra_bytes`/
    //! `peek_edge_extra_bytes` siblings must return exactly the "extra bytes" a fully hydrated
    //! `NodeSnapshot`/`EdgeSnapshot` would contribute under `RowBatch::accounted_bytes_for` — proven
    //! end-to-end against a real persisted `Database`, comparing the peek result to the number
    //! obtained by actually hydrating the same record via `SnapshotRead::node`/`SnapshotRead::edge`.

    use grax_core::{
        DatabaseId, LabelId, PropKeyId, PropMap, RelTypeId, ResultCell, RowBatch, Value,
    };
    use grax_storage::{Database, QueryReadProduct};
    use grax_testkit::{
        OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget,
    };
    use std::collections::BTreeMap;
    use std::mem::size_of;

    fn props_of(pairs: &[(u32, Value)]) -> PropMap {
        pairs
            .iter()
            .map(|(k, v)| (PropKeyId(*k), v.clone()))
            .collect()
    }

    /// Extra bytes a one-row/one-cell `RowBatch` attributes to `cell`, minus the fixed row/cell slots —
    /// i.e. the real production `result_cell_extra_bytes`, reached through the public `RowBatch` seam.
    fn production_cell_extra(cell: ResultCell) -> usize {
        let rows = vec![vec![cell]];
        RowBatch::accounted_bytes_for(&rows)
            - size_of::<Vec<ResultCell>>()
            - size_of::<ResultCell>()
    }

    #[test]
    fn peek_node_extra_bytes_matches_hydrated_snapshot() {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("node").unwrap());
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();

        let mut inner = BTreeMap::new();
        inner.insert("deep".to_string(), Value::Str("value".into()));
        let props = props_of(&[
            (1, Value::Null),
            (2, Value::Bool(true)),
            (3, Value::Int(-9001)),
            (4, Value::Float(12.3456)),
            (5, Value::Str("hello world".into())),
            (6, Value::Bytes(vec![0u8, 255u8, 7u8])),
            (7, Value::List(vec![Value::Int(1), Value::Str("x".into())])),
            (8, Value::Map(inner)),
            (9, Value::Str(String::new())),
            (10, Value::List(Vec::new())),
        ]);
        let n = db
            .create_node(vec![LabelId(1), LabelId(2), LabelId(9)], props)
            .unwrap();

        let view = owned.retain(|db| db.snapshot_read().unwrap());
        // `db` lineage is irrelevant to sizing; any value is fine on both sides.
        let lineage = DatabaseId(0);

        let hydrated = view.get().node(n, lineage).unwrap().expect("node present");
        let expected = production_cell_extra(ResultCell::Node(hydrated));

        let peeked = view
            .get()
            .peek_node_extra_bytes(n, lineage)
            .unwrap()
            .expect("node present");

        assert_eq!(
            peeked, expected,
            "peek_node_extra_bytes must equal the hydrated snapshot's accounted extra bytes"
        );

        // Absent node -> None, mirroring SnapshotRead::node.
        assert!(view
            .get()
            .peek_node_extra_bytes(grax_core::NodeId(999_999), lineage)
            .unwrap()
            .is_none());

        drop(view);
        owned.close().unwrap();
    }

    #[test]
    fn peek_edge_extra_bytes_matches_hydrated_snapshot() {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("edge").unwrap());
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();

        let a = db.create_node(vec![], PropMap::new()).unwrap();
        let b = db.create_node(vec![], PropMap::new()).unwrap();

        let props = props_of(&[
            (1, Value::Float(f64::MAX)),
            (2, Value::Str("edge-prop".into())),
            (3, Value::Bytes(Vec::new())),
            (4, Value::List(vec![Value::Bool(false), Value::Int(42)])),
        ]);
        let e = db.create_edge(a, b, RelTypeId(7), props).unwrap();

        let view = owned.retain(|db| db.snapshot_read().unwrap());
        let lineage = DatabaseId(0);

        let hydrated = view.get().edge(e, lineage).unwrap().expect("edge present");
        let expected = production_cell_extra(ResultCell::Edge(hydrated));

        let peeked = view
            .get()
            .peek_edge_extra_bytes(e, lineage)
            .unwrap()
            .expect("edge present");

        assert_eq!(
            peeked, expected,
            "peek_edge_extra_bytes must equal the hydrated snapshot's accounted extra bytes"
        );

        assert!(view
            .get()
            .peek_edge_extra_bytes(grax_core::EdgeId(999_999), lineage)
            .unwrap()
            .is_none());

        drop(view);
        owned.close().unwrap();
    }

    #[test]
    fn peek_empty_node_and_edge() {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("empty").unwrap());
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();

        let a = db.create_node(vec![], PropMap::new()).unwrap();
        let b = db.create_node(vec![], PropMap::new()).unwrap();
        let e = db.create_edge(a, b, RelTypeId(1), PropMap::new()).unwrap();

        let view = owned.retain(|db| db.snapshot_read().unwrap());
        let lineage = DatabaseId(0);

        // No labels, no props -> zero extra bytes on both sides.
        assert_eq!(
            view.get().peek_node_extra_bytes(a, lineage).unwrap(),
            Some(0)
        );
        assert_eq!(
            view.get().peek_edge_extra_bytes(e, lineage).unwrap(),
            Some(0)
        );

        drop(view);
        owned.close().unwrap();
    }

    /// Local (transaction-local, ADR-065) sibling of
    /// `peek_node_extra_bytes_matches_hydrated_snapshot`: proves `LocalRead::peek_node_extra_bytes`
    /// observes this same transaction's own uncommitted prop growth/shrinkage (read-your-own-writes)
    /// rather than the last-committed size, and returns `None` once the node is deleted within the
    /// same transaction -- exercising the neutral `PointRead`-generic helper's local dispatch path
    /// added by Phase R Slice 5 sub-slice 5a Story 1.
    #[test]
    fn peek_node_extra_bytes_reflects_pending_local_write_and_delete() {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("node-local").unwrap());
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let borrowed = owned.borrow();
        let db = borrowed.handle();
        let lineage = DatabaseId(0);

        let committed_props = props_of(&[(1, Value::Str("small".into()))]);
        let n = db
            .create_node(vec![LabelId(1)], committed_props.clone())
            .unwrap();

        let committed_view = borrowed.retain(|db| db.snapshot_read().unwrap());
        let committed_hydrated = committed_view.get().node(n, lineage).unwrap().unwrap();
        let committed_extra = production_cell_extra(ResultCell::Node(committed_hydrated));

        let w = db.begin_write().unwrap();
        // Not yet committed: grow the property beyond its last-committed size.
        w.set_node_prop(
            n,
            PropKeyId(2),
            Value::Str("a much longer pending value".into()),
        )
        .unwrap();

        {
            let view = w.local_read();
            let pending_hydrated = view.node(n, lineage).unwrap().unwrap();
            let pending_expected = production_cell_extra(ResultCell::Node(pending_hydrated));
            assert_ne!(
                pending_expected, committed_extra,
                "the pending write must actually change the accounted size for this test to be meaningful"
            );

            let pending_peeked = view.peek_node_extra_bytes(n, lineage).unwrap().unwrap();
            assert_eq!(
                pending_peeked, pending_expected,
                "LocalRead::peek_node_extra_bytes must observe this txn's own uncommitted growth, not \
                 the last-committed size"
            );
            assert_ne!(
                pending_peeked, committed_extra,
                "a stale committed-size peek would silently defeat this regression"
            );

            // Shrink back down by removing the just-added property.
            w.remove_node_prop(n, PropKeyId(2)).unwrap();
            let shrunk_peeked = view.peek_node_extra_bytes(n, lineage).unwrap().unwrap();
            assert_eq!(
                shrunk_peeked, committed_extra,
                "removing the pending property must be reflected immediately in the local peek"
            );

            // Delete the node entirely within the same transaction.
            w.delete_node(n).unwrap();
            assert!(
                view.peek_node_extra_bytes(n, lineage).unwrap().is_none(),
                "a node deleted within this same transaction must peek as absent, not stale"
            );
        }
        drop(w);
        drop(committed_view);
        drop(borrowed);
        owned.close().unwrap();
    }

    /// Edge sibling of `peek_node_extra_bytes_reflects_pending_local_write_and_delete`: the same
    /// pending-growth/shrink/delete read-your-own-writes proof for
    /// `LocalRead::peek_edge_extra_bytes`.
    #[test]
    fn peek_edge_extra_bytes_reflects_pending_local_write_and_delete() {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("edge-local").unwrap());
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let borrowed = owned.borrow();
        let db = borrowed.handle();
        let lineage = DatabaseId(0);

        let a = db.create_node(vec![], PropMap::new()).unwrap();
        let b = db.create_node(vec![], PropMap::new()).unwrap();
        let committed_props = props_of(&[(1, Value::Str("small".into()))]);
        let e = db
            .create_edge(a, b, RelTypeId(1), committed_props.clone())
            .unwrap();

        let committed_view = borrowed.retain(|db| db.snapshot_read().unwrap());
        let committed_hydrated = committed_view.get().edge(e, lineage).unwrap().unwrap();
        let committed_extra = production_cell_extra(ResultCell::Edge(committed_hydrated));

        let w = db.begin_write().unwrap();
        w.set_edge_prop(
            e,
            PropKeyId(2),
            Value::Str("a much longer pending value".into()),
        )
        .unwrap();

        {
            let view = w.local_read();
            let pending_hydrated = view.edge(e, lineage).unwrap().unwrap();
            let pending_expected = production_cell_extra(ResultCell::Edge(pending_hydrated));
            assert_ne!(
                pending_expected, committed_extra,
                "the pending write must actually change the accounted size for this test to be meaningful"
            );

            let pending_peeked = view.peek_edge_extra_bytes(e, lineage).unwrap().unwrap();
            assert_eq!(
                pending_peeked, pending_expected,
                "LocalRead::peek_edge_extra_bytes must observe this txn's own uncommitted growth, not \
                 the last-committed size"
            );
            assert_ne!(
                pending_peeked, committed_extra,
                "a stale committed-size peek would silently defeat this regression"
            );

            w.remove_edge_prop(e, PropKeyId(2)).unwrap();
            let shrunk_peeked = view.peek_edge_extra_bytes(e, lineage).unwrap().unwrap();
            assert_eq!(
                shrunk_peeked, committed_extra,
                "removing the pending property must be reflected immediately in the local peek"
            );

            w.delete_edge(e).unwrap();
            assert!(
                view.peek_edge_extra_bytes(e, lineage).unwrap().is_none(),
                "an edge deleted within this same transaction must peek as absent, not stale"
            );
        }
        drop(w);
        drop(committed_view);
        drop(borrowed);
        owned.close().unwrap();
    }
}
