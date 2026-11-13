use std::collections::{BTreeMap, BTreeSet};

use grax_core::{LabelId, PropKeyId, Value};
use grax_index::{
    label_seek, prepare_prop_seek, prop_seek, selected_index_status, EstimateBasis, Index,
    IndexKey, Predicate, PropIndex, SelectedIndexStatus,
};
use grax_storage::{order_key, CatalogRow, Database, IndexState};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};

fn label_nodes<R: grax_storage::IndexReadProduct>(read: &R, label: LabelId) -> BTreeSet<u64> {
    label_seek(read, label, None)
        .unwrap()
        .map(|item| item.unwrap().get())
        .collect()
}

fn property_nodes<R: grax_storage::IndexReadProduct>(
    read: &R,
    key: IndexKey,
    value: i64,
) -> BTreeSet<u64> {
    prop_seek(read, key, &Predicate::Eq(Value::Int(value)), None)
        .unwrap()
        .unwrap()
        .map(|item| item.unwrap().get())
        .collect()
}

#[test]
fn explicit_index_products_preserve_snapshot_and_pending_local_results() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("index-products-parity").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let label = LabelId(7);
    let prop = PropKeyId(11);
    let key = IndexKey { label, prop };
    let encoded = order_key::encode(&Value::Int(9)).unwrap();

    let seed = db.begin_write().unwrap();
    let old = seed
        .create_node(vec![label], BTreeMap::from([(prop, Value::Int(9))]))
        .unwrap();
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
    seed.prop_index_insert(index_id, generation, &encoded, old)
        .unwrap();
    seed.commit().unwrap();

    let baseline = db.open_read_txn_count();
    let snapshot = borrowed.retain(|db| db.snapshot_read().unwrap());
    assert_eq!(db.open_read_txn_count(), baseline + 1);
    let selected = PropIndex::new(snapshot.get()).selected_index(key).unwrap();
    assert_eq!(
        selected_index_status(snapshot.get(), selected).unwrap(),
        SelectedIndexStatus::Usable
    );
    assert_eq!(
        PropIndex::new(snapshot.get()).cardinality(key, EstimateBasis::Equality),
        Some(1)
    );
    assert_eq!(
        label_nodes(snapshot.get(), label),
        BTreeSet::from([old.get()])
    );
    assert_eq!(
        property_nodes(snapshot.get(), key, 9),
        BTreeSet::from([old.get()])
    );

    let write = db.begin_write().unwrap();
    {
        let unchanged = write.local_read();
        assert_eq!(
            PropIndex::new(&unchanged).selected_index(key),
            Some(selected)
        );
        assert_eq!(
            PropIndex::new(&unchanged).cardinality(key, EstimateBasis::Equality),
            PropIndex::new(snapshot.get()).cardinality(key, EstimateBasis::Equality)
        );
        assert_eq!(
            label_nodes(&unchanged, label),
            label_nodes(snapshot.get(), label)
        );
        assert_eq!(
            property_nodes(&unchanged, key, 9),
            property_nodes(snapshot.get(), key, 9)
        );
    }

    write.remove_label(old, label).unwrap();
    let fresh = write
        .create_node(vec![label], BTreeMap::from([(prop, Value::Int(9))]))
        .unwrap();
    let extra = write
        .create_node(vec![label], BTreeMap::from([(prop, Value::Int(10))]))
        .unwrap();
    write
        .prop_index_remove(index_id, generation, &encoded, old)
        .unwrap();
    write
        .prop_index_insert(index_id, generation, &encoded, fresh)
        .unwrap();
    let extra_encoded = order_key::encode(&Value::Int(10)).unwrap();
    write
        .prop_index_insert(index_id, generation, &extra_encoded, extra)
        .unwrap();

    let pending_key = IndexKey {
        label: LabelId(19),
        prop: PropKeyId(23),
    };
    let pending_index_id = write.next_index_id().unwrap();
    let pending_generation = write.next_generation(pending_index_id).unwrap();
    write
        .set_index_definition(
            pending_key.label,
            pending_key.prop,
            pending_index_id,
            pending_generation,
        )
        .unwrap();
    write
        .set_index_catalog(
            pending_index_id,
            pending_generation,
            &CatalogRow {
                state: IndexState::Online,
                error: None,
                watermark: None,
                job_id: None,
            },
        )
        .unwrap();
    write
        .prop_index_insert(pending_index_id, pending_generation, &encoded, fresh)
        .unwrap();

    let local = write.local_read();
    assert_eq!(db.open_read_txn_count(), baseline + 1);
    assert_eq!(PropIndex::new(&local).selected_index(key), Some(selected));
    assert_eq!(
        selected_index_status(&local, selected).unwrap(),
        SelectedIndexStatus::Usable
    );
    assert_eq!(
        PropIndex::new(&local).cardinality(key, EstimateBasis::Equality),
        Some(1)
    );
    assert_eq!(
        PropIndex::new(&local).cardinality(key, EstimateBasis::Range),
        Some(2)
    );
    assert_eq!(
        label_nodes(&local, label),
        BTreeSet::from([fresh.get(), extra.get()])
    );
    assert_eq!(
        property_nodes(&local, key, 9),
        BTreeSet::from([fresh.get()])
    );

    let pending_selected = PropIndex::new(&local)
        .selected_index(pending_key)
        .expect("pending definition and catalog row must be locally selectable");
    assert_eq!(
        selected_index_status(&local, pending_selected).unwrap(),
        SelectedIndexStatus::Usable
    );
    assert!(
        prepare_prop_seek(&local, pending_key, &Predicate::Eq(Value::Int(9)))
            .unwrap()
            .is_some()
    );
    assert_eq!(
        PropIndex::new(&local).cardinality(pending_key, EstimateBasis::Range),
        Some(1)
    );
    assert_eq!(
        property_nodes(&local, pending_key, 9),
        BTreeSet::from([fresh.get()])
    );
    assert_eq!(
        PropIndex::new(snapshot.get()).selected_index(pending_key),
        None
    );
    assert!(prop_seek(
        snapshot.get(),
        pending_key,
        &Predicate::Eq(Value::Int(9)),
        None
    )
    .unwrap()
    .is_none());

    assert_eq!(db.open_read_txn_count(), baseline + 1);

    assert_eq!(
        label_nodes(snapshot.get(), label),
        BTreeSet::from([old.get()])
    );
    assert_eq!(
        property_nodes(snapshot.get(), key, 9),
        BTreeSet::from([old.get()])
    );

    write.rollback();
    drop(snapshot);
    assert_eq!(db.open_read_txn_count(), baseline);
    drop(borrowed);
    owned.close().unwrap();
}
