//! Phase 3 slice 4 gates: the Coordinator's per-mutation `prop_index` maintenance (create/delete
//! node, add/remove label, set/remove node prop) against directly-seeded `Online`/`Building`
//! definitions (Slice 6's DDL still doesn't exist), plus the ADR-030 state-sensitive encodability
//! rule: an `Online` generation's unencodable value poisons the **entire** explicit transaction,
//! while a `Building` generation's own failure records `Failed` in the same commit and lets the
//! write through. A `Failed`/`Dropping` generation is never resurrected by further writes.
#![cfg(unix)]

use grax_core::{LabelId, NodeId, PropKeyId, Value};
use grax_storage::{
    order_key, tables, CatalogRow, Database, Generation, IndexId, IndexJobId, IndexReadProduct,
    IndexState, JobKind, JobRecord, JobStatus, StorageError,
};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use std::collections::BTreeMap;
use std::ops::Bound;

type Props = BTreeMap<PropKeyId, Value>;

/// Register one generation for `(label, prop)` at `state`, in one commit.
fn seed_definition(
    db: &Database,
    label: LabelId,
    prop: PropKeyId,
    state: IndexState,
) -> (IndexId, Generation) {
    let w = db.begin_write().unwrap();
    let index_id = w.next_index_id().unwrap();
    let generation = w.next_generation(index_id).unwrap();
    w.set_index_definition(label, prop, index_id, generation)
        .unwrap();
    w.set_index_catalog(
        index_id,
        generation,
        &CatalogRow {
            state,
            error: None,
            watermark: None,
            job_id: None,
        },
    )
    .unwrap();
    w.commit().unwrap();
    (index_id, generation)
}

/// Register one `Building` generation for `(label, prop)`, with a real driving `Create` job
/// attached (mirroring what `Database::create_index` would have set up) rather than
/// `seed_definition`'s bare `job_id: None` -- for tests asserting on the job record itself.
fn seed_building_with_job(
    db: &Database,
    label: LabelId,
    prop: PropKeyId,
) -> (IndexId, Generation, IndexJobId) {
    let w = db.begin_write().unwrap();
    let index_id = w.next_index_id().unwrap();
    let generation = w.next_generation(index_id).unwrap();
    let job_id = w.next_index_job_id().unwrap();
    w.set_index_definition(label, prop, index_id, generation)
        .unwrap();
    w.set_index_job(
        job_id,
        &JobRecord {
            kind: JobKind::Create,
            index_id,
            generation,
            label,
            prop,
            status: JobStatus::Building,
            error: None,
            progress: None,
        },
    )
    .unwrap();
    w.set_index_catalog(
        index_id,
        generation,
        &CatalogRow {
            state: IndexState::Building,
            error: None,
            watermark: None,
            job_id: Some(job_id),
        },
    )
    .unwrap();
    w.commit().unwrap();
    (index_id, generation, job_id)
}

/// Whether `node` carries `value` in `(index_id, generation)`'s physical entries.
fn entry_exists<R: IndexReadProduct>(
    view: &R,
    index_id: IndexId,
    generation: Generation,
    value: &Value,
    node: NodeId,
) -> bool {
    let enc = order_key::encode(value).unwrap();
    let lo = tables::k_prop_index(index_id.get(), generation.get(), &enc, 0);
    let hi = tables::k_prop_index(index_id.get(), generation.get(), &enc, u64::MAX);
    view.prop_index_cursor(
        Bound::Included(lo.as_slice()),
        Bound::Included(hi.as_slice()),
        None,
    )
    .unwrap()
    .map(|r| r.unwrap())
    .any(|n| n == node.get())
}

#[test]
fn create_node_inserts_entries_for_online_and_building_definitions() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("create-lifecycle").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    let label = LabelId(1);
    let prop_a = PropKeyId(1);
    let prop_b = PropKeyId(2);
    let (id_a, gen_a) = seed_definition(db, label, prop_a, IndexState::Online);
    let (id_b, gen_b) = seed_definition(db, label, prop_b, IndexState::Building);

    let mut props = Props::new();
    props.insert(prop_a, Value::Int(10));
    props.insert(prop_b, Value::Int(20));
    let node = db.create_node(vec![label], props).unwrap();

    let view = db.snapshot_read().unwrap();
    assert!(entry_exists(&view, id_a, gen_a, &Value::Int(10), node));
    assert!(entry_exists(&view, id_b, gen_b, &Value::Int(20), node));
    assert_eq!(view.index_entry_count(id_a.get(), gen_a.get()).unwrap(), 1);
    assert_eq!(view.index_entry_count(id_b.get(), gen_b.get()).unwrap(), 1);

    drop(view);
    owned.close().unwrap();
}

#[test]
fn delete_node_removes_all_its_entries() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("delete-lifecycle").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    let label = LabelId(1);
    let prop = PropKeyId(1);
    let (index_id, generation) = seed_definition(db, label, prop, IndexState::Online);
    let mut props = Props::new();
    props.insert(prop, Value::Int(3));
    let node = db.create_node(vec![label], props).unwrap();

    db.delete_node(node).unwrap();

    let view = db.snapshot_read().unwrap();
    assert!(!entry_exists(
        &view,
        index_id,
        generation,
        &Value::Int(3),
        node
    ));
    assert_eq!(
        view.index_entry_count(index_id.get(), generation.get())
            .unwrap(),
        0
    );
    assert_eq!(
        view.index_distinct_count(index_id.get(), generation.get())
            .unwrap(),
        0
    );

    drop(view);
    owned.close().unwrap();
}

#[test]
fn add_label_and_remove_label_maintain_entries_for_matching_props() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("label-lifecycle").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    let l1 = LabelId(1);
    let l2 = LabelId(2);
    let prop = PropKeyId(1);
    let (index_id, generation) = seed_definition(db, l2, prop, IndexState::Online);

    let mut props = Props::new();
    props.insert(prop, Value::Int(7));
    let node = db.create_node(vec![l1], props).unwrap(); // no l2 yet -> no entry

    let view = db.snapshot_read().unwrap();
    assert!(!entry_exists(
        &view,
        index_id,
        generation,
        &Value::Int(7),
        node
    ));
    drop(view);

    db.add_label(node, l2).unwrap();
    let view = db.snapshot_read().unwrap();
    assert!(entry_exists(
        &view,
        index_id,
        generation,
        &Value::Int(7),
        node
    ));
    drop(view);

    db.remove_label(node, l2).unwrap();
    let view = db.snapshot_read().unwrap();
    assert!(!entry_exists(
        &view,
        index_id,
        generation,
        &Value::Int(7),
        node
    ));

    drop(view);
    owned.close().unwrap();
}

#[test]
fn set_node_prop_replaces_the_old_entry_with_the_new_one() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("set-replace").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    let label = LabelId(1);
    let prop = PropKeyId(1);
    let (index_id, generation) = seed_definition(db, label, prop, IndexState::Online);
    let mut props = Props::new();
    props.insert(prop, Value::Int(1));
    let node = db.create_node(vec![label], props).unwrap();

    db.set_node_prop(node, prop, Value::Int(2)).unwrap();

    let view = db.snapshot_read().unwrap();
    assert!(!entry_exists(
        &view,
        index_id,
        generation,
        &Value::Int(1),
        node
    ));
    assert!(entry_exists(
        &view,
        index_id,
        generation,
        &Value::Int(2),
        node
    ));
    assert_eq!(
        view.index_entry_count(index_id.get(), generation.get())
            .unwrap(),
        1,
        "a replace must not leave both the old and new entry live"
    );

    drop(view);
    owned.close().unwrap();
}

/// `phase3_prop::mixed_type_transitions_atomic`: a value cycling through every indexable `Value`
/// variant (not just replacing an `Int` with a different `Int`, as the test above does) must never
/// desync an `Online` index -- exactly one physical entry for the node at every step, matching its
/// *current* value's type, with the old one gone. Deliberately includes an `Int` -> `Float`
/// transition whose `OrderKey` encodings are identical (`1` and `1.0` collide by design, ADR-030's
/// unified numeric domain) -- remove-old then insert-new is a same-key remove+reinsert there, which
/// must still leave `entry_count`/`distinct_count` unchanged, not transiently or permanently wrong.
#[test]
fn set_node_prop_mixed_type_transitions_never_desync_an_online_index() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("mixed-type-transitions").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    let label = LabelId(1);
    let prop = PropKeyId(1);
    let (index_id, generation) = seed_definition(db, label, prop, IndexState::Online);

    let mut props = Props::new();
    props.insert(prop, Value::Bool(true));
    let node = db.create_node(vec![label], props).unwrap();

    let transitions = [
        Value::Int(5),
        Value::Float(5.0), // same OrderKey encoding as Int(5) -- see doc comment above
        Value::Str("5".to_string()),
        Value::Bool(false),
        Value::Bool(true),
    ];

    let mut prev = Value::Bool(true);
    for next in &transitions {
        db.set_node_prop(node, prop, next.clone()).unwrap();
        let view = db.snapshot_read().unwrap();

        let same_encoding = order_key::encode(&prev).unwrap() == order_key::encode(next).unwrap();
        if !same_encoding {
            assert!(
                !entry_exists(&view, index_id, generation, &prev, node),
                "old value {prev:?} must not remain indexed after transitioning to {next:?}"
            );
        }
        assert!(
            entry_exists(&view, index_id, generation, next, node),
            "current value {next:?} must be indexed"
        );
        assert_eq!(
            view.index_entry_count(index_id.get(), generation.get())
                .unwrap(),
            1,
            "exactly one physical entry for this node at any point, regardless of which type \
             it's transitioning through ({prev:?} -> {next:?})"
        );
        assert_eq!(
            view.index_distinct_count(index_id.get(), generation.get())
                .unwrap(),
            1,
            "one node, one distinct value, regardless of type ({prev:?} -> {next:?})"
        );
        prev = next.clone();
    }

    owned.close().unwrap();
}

#[test]
fn remove_node_prop_deletes_the_entry() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("remove-prop").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    let label = LabelId(1);
    let prop = PropKeyId(1);
    let (index_id, generation) = seed_definition(db, label, prop, IndexState::Online);
    let mut props = Props::new();
    props.insert(prop, Value::Int(9));
    let node = db.create_node(vec![label], props).unwrap();

    db.remove_node_prop(node, prop).unwrap();

    let view = db.snapshot_read().unwrap();
    assert!(!entry_exists(
        &view,
        index_id,
        generation,
        &Value::Int(9),
        node
    ));
    assert_eq!(
        view.index_entry_count(index_id.get(), generation.get())
            .unwrap(),
        0
    );

    drop(view);
    owned.close().unwrap();
}

#[test]
fn online_unencodable_value_on_create_poisons_the_entire_explicit_transaction() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("online-create-poison").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    let label = LabelId(1);
    let prop = PropKeyId(1);
    seed_definition(db, label, prop, IndexState::Online);

    let w = db.begin_write().unwrap();
    let earlier = w.create_node(vec![], Props::new()).unwrap(); // unrelated, succeeds within the txn

    let mut bad_props = Props::new();
    bad_props.insert(prop, Value::List(vec![]));
    let err = w.create_node(vec![label], bad_props).unwrap_err();
    match err {
        StorageError::IndexEncodingError {
            label: l, prop: p, ..
        } => {
            assert_eq!(l, label);
            assert_eq!(p, prop);
        }
        other => panic!("expected IndexEncodingError, got {other:?}"),
    }

    // fail-fast: an unrelated further call in the same txn is also rejected now
    assert!(matches!(
        w.create_node(vec![], Props::new()),
        Err(StorageError::IndexEncodingError { .. })
    ));

    let commit_err = w.commit().unwrap_err();
    assert!(matches!(
        commit_err,
        StorageError::IndexEncodingError { .. }
    ));

    // the whole transaction aborted -- even the earlier, individually-successful create is gone
    assert!(db.node(earlier).unwrap().is_none());

    owned.close().unwrap();
}

#[test]
fn online_unencodable_value_on_set_node_prop_aborts_without_mutating_old_state() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("online-set-poison").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    let label = LabelId(1);
    let prop = PropKeyId(1);
    let (index_id, generation) = seed_definition(db, label, prop, IndexState::Online);

    let mut props = Props::new();
    props.insert(prop, Value::Int(1));
    let node = db.create_node(vec![label], props).unwrap();

    let w = db.begin_write().unwrap();
    let err = w
        .set_node_prop(node, prop, Value::Bytes(vec![1, 2, 3]))
        .unwrap_err();
    assert!(matches!(err, StorageError::IndexEncodingError { .. }));
    drop(w); // aborts, never committed

    let view = db.snapshot_read().unwrap();
    assert!(
        entry_exists(&view, index_id, generation, &Value::Int(1), node),
        "old entry must survive an aborted set"
    );
    let n = db.node(node).unwrap().unwrap();
    assert!(
        matches!(n.props.get(&prop), Some(Value::Int(1))),
        "old value must survive an aborted set"
    );

    drop(view);
    owned.close().unwrap();
}

#[test]
fn building_unencodable_value_on_create_marks_failed_and_allows_the_write() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("building-create").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    let label = LabelId(1);
    let prop = PropKeyId(1);
    let (index_id, generation) = seed_definition(db, label, prop, IndexState::Building);

    let mut props = Props::new();
    props.insert(prop, Value::Map(BTreeMap::new()));
    let node = db.create_node(vec![label], props).unwrap(); // must succeed despite the bad value

    let n = db.node(node).unwrap().unwrap();
    assert!(matches!(n.props.get(&prop), Some(Value::Map(_))));

    let view = db.snapshot_read().unwrap();
    let row = view
        .index_catalog(index_id.get(), generation.get())
        .unwrap()
        .unwrap();
    assert_eq!(row.state, IndexState::Failed);
    assert!(row.error.is_some());
    assert_eq!(
        view.index_entry_count(index_id.get(), generation.get())
            .unwrap(),
        0
    );

    drop(view);
    owned.close().unwrap();
}

#[test]
fn building_unencodable_value_fails_the_driving_create_job_too() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("building-create-syncs-job").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    let label = LabelId(1);
    let prop = PropKeyId(1);
    let (index_id, generation, job_id) = seed_building_with_job(db, label, prop);

    let mut props = Props::new();
    props.insert(prop, Value::Map(BTreeMap::new()));
    let node = db.create_node(vec![label], props).unwrap(); // must succeed despite the bad value
    let _ = node;

    let view = db.snapshot_read().unwrap();
    let row = view
        .index_catalog(index_id.get(), generation.get())
        .unwrap()
        .unwrap();
    assert_eq!(row.state, IndexState::Failed);

    let job = view.index_job(job_id.get()).unwrap().unwrap();
    assert_eq!(
        job.status,
        JobStatus::Failed,
        "the driving create job must not be left at Building once its generation has failed"
    );
    assert_eq!(
        job.error, row.error,
        "the job's error should match the catalog row's error"
    );

    drop(view);
    owned.close().unwrap();
}

#[test]
fn building_unencodable_value_on_set_node_prop_marks_failed_and_removes_stale_old_entry() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("building-set").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    let label = LabelId(1);
    let prop = PropKeyId(1);
    let (index_id, generation) = seed_definition(db, label, prop, IndexState::Building);

    let mut props = Props::new();
    props.insert(prop, Value::Int(1));
    let node = db.create_node(vec![label], props).unwrap();
    assert_eq!(
        db.snapshot_read()
            .unwrap()
            .index_entry_count(index_id.get(), generation.get())
            .unwrap(),
        1
    );

    // Unencodable, but Building -- the write must still go through.
    db.set_node_prop(node, prop, Value::List(vec![Value::Int(1)]))
        .unwrap();

    let n = db.node(node).unwrap().unwrap();
    assert!(matches!(n.props.get(&prop), Some(Value::List(_))));

    let view = db.snapshot_read().unwrap();
    let row = view
        .index_catalog(index_id.get(), generation.get())
        .unwrap()
        .unwrap();
    assert_eq!(row.state, IndexState::Failed);
    assert_eq!(
        view.index_entry_count(index_id.get(), generation.get())
            .unwrap(),
        0,
        "the old entry for 1 is removed even though the new value can't be inserted"
    );

    drop(view);
    owned.close().unwrap();
}

#[test]
fn failed_generation_is_never_maintained_further() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("failed-skip").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    let label = LabelId(1);
    let prop = PropKeyId(1);
    let w = db.begin_write().unwrap();
    let index_id = w.next_index_id().unwrap();
    let generation = w.next_generation(index_id).unwrap();
    w.set_index_definition(label, prop, index_id, generation)
        .unwrap();
    w.set_index_catalog(
        index_id,
        generation,
        &CatalogRow {
            state: IndexState::Failed,
            error: Some("boom".to_string()),
            watermark: None,
            job_id: None,
        },
    )
    .unwrap();
    w.commit().unwrap();

    // A brand-new node with an otherwise-perfectly-encodable value must not resurrect entries in a
    // Failed generation.
    let mut props = Props::new();
    props.insert(prop, Value::Int(5));
    db.create_node(vec![label], props).unwrap();

    let view = db.snapshot_read().unwrap();
    assert_eq!(
        view.index_entry_count(index_id.get(), generation.get())
            .unwrap(),
        0
    );
    let row = view
        .index_catalog(index_id.get(), generation.get())
        .unwrap()
        .unwrap();
    assert_eq!(
        row.state,
        IndexState::Failed,
        "state must not flip back to anything else"
    );

    drop(view);
    owned.close().unwrap();
}
