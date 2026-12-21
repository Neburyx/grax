//! A reader is offered a property index only while its generation is online, and then sees only
//! that generation's entries, including after the database is closed and reopened. A failed
//! generation keeps its partial entries on disk; they must stay unoffered, and must not reach the
//! seek of the generation that replaces it.
//!
//! The physical entries of a generation are read through the property-index cursor over the
//! generation's own key range.
#![cfg(unix)]

use grax_core::{LabelId, NodeId, PropKeyId, Value};
use grax_index::{prop_seek, IndexKey, Predicate};
use grax_storage::{
    order_key, tables, Database, Generation, IndexId, IndexJobId, IndexReadProduct, IndexState,
    SegmentOutcome,
};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use std::collections::BTreeMap;
use std::ops::Bound;

type Props = BTreeMap<PropKeyId, Value>;
type Owned = OwnedTemporaryDatabase<Database>;

const LABEL: LabelId = LabelId(1);
const PROP: PropKeyId = PropKeyId(1);
const KEY: IndexKey = IndexKey {
    label: LABEL,
    prop: PROP,
};

fn open(tag: &str) -> (TemporaryCleanupAuthority, Owned) {
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    (authority, owned)
}

/// Every product must already be dropped: close refuses while the database is in use.
fn reopen(authority: &TemporaryCleanupAuthority, owned: Owned) -> Owned {
    drop(owned);
    OwnedTemporaryDatabase::create(authority, |path| Database::open(path)).unwrap()
}

fn node(db: &Database, value: Option<Value>) -> NodeId {
    let props = value.map_or_else(Props::new, |v| Props::from([(PROP, v)]));
    db.create_node(vec![LABEL], props).unwrap()
}

fn unencodable() -> Value {
    Value::Map(BTreeMap::new())
}

/// Sorted, keeping duplicates, so a leaked or repeated entry cannot collapse out of the result.
/// `None` when the index is not offered to a reader.
fn seek(db: &Database, predicate: &Predicate) -> Option<Vec<u64>> {
    let view = db.snapshot_read().unwrap();
    let seek = prop_seek(&view, KEY, predicate, None).unwrap()?;
    let mut found: Vec<u64> = seek.map(|r| r.unwrap().get()).collect();
    found.sort_unstable();
    Some(found)
}

fn everything() -> Predicate {
    Predicate::Range {
        lo: Bound::Unbounded,
        hi: Bound::Unbounded,
    }
}

fn ids(nodes: &[NodeId]) -> Vec<u64> {
    let mut ids: Vec<u64> = nodes.iter().map(|n| n.get()).collect();
    ids.sort_unstable();
    ids
}

fn definition(db: &Database) -> (IndexId, Generation) {
    db.snapshot_read()
        .unwrap()
        .index_definition(LABEL.get(), PROP.get())
        .unwrap()
        .expect("the index is registered")
}

fn catalog(db: &Database, index_id: IndexId, generation: Generation) -> grax_storage::CatalogRow {
    db.snapshot_read()
        .unwrap()
        .index_catalog(index_id.get(), generation.get())
        .unwrap()
        .expect("the catalog row exists")
}

fn progress(db: &Database, job: IndexJobId) -> Option<u64> {
    db.snapshot_read()
        .unwrap()
        .index_job(job.get())
        .unwrap()
        .unwrap()
        .progress
}

/// The nodes physically stored under `value` in one generation, whatever its state (sorted, with duplicates).
fn stored_under(
    db: &Database,
    index_id: IndexId,
    generation: Generation,
    value: &Value,
) -> Vec<u64> {
    let enc = order_key::encode(value).unwrap();
    let lo = tables::k_prop_index(index_id.get(), generation.get(), &enc, 0);
    let hi = tables::k_prop_index(index_id.get(), generation.get(), &enc, u64::MAX);
    let view = db.snapshot_read().unwrap();
    let mut nodes: Vec<u64> = view
        .prop_index_cursor(
            Bound::Included(lo.as_slice()),
            Bound::Included(hi.as_slice()),
            None,
        )
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    nodes.sort_unstable();
    nodes
}

fn run_to_end(db: &Database, job: IndexJobId, batch: u64) {
    while db.run_index_job_segment(job, batch).unwrap() == SegmentOutcome::Progressed {}
}

#[test]
fn a_building_index_is_not_offered_across_a_reopen_and_serves_exactly_its_entries_once_online() {
    let (authority, owned) = open("visibility-building");
    let values = [
        Value::Int(1),
        Value::Int(2),
        Value::Int(2),
        Value::Float(2.5),
        Value::Str("apple".into()),
        Value::Str("apricot".into()),
        Value::Str("banana".into()),
        Value::Bool(true),
        Value::Int(10),
    ];
    let nodes: Vec<NodeId> = values
        .iter()
        .map(|v| node(owned.handle(), Some(v.clone())))
        .collect();

    let job = owned.handle().create_index(LABEL, PROP).unwrap();
    let (index_id, generation) = definition(owned.handle());
    assert_eq!(
        owned.handle().run_index_job_segment(job, 3).unwrap(),
        SegmentOutcome::Progressed
    );

    let assert_still_building = |db: &Database| {
        assert_eq!(seek(db, &Predicate::Eq(Value::Int(2))), None);
        assert_eq!(seek(db, &everything()), None);
        let row = catalog(db, index_id, generation);
        assert_eq!(row.state, IndexState::Building);
        assert_eq!(row.watermark, Some(2));
        assert_eq!(progress(db, job), Some(2));
    };
    assert_still_building(owned.handle());
    let owned = reopen(&authority, owned);
    assert_still_building(owned.handle());

    run_to_end(owned.handle(), job, 3);
    let assert_online = |db: &Database| {
        assert_eq!(catalog(db, index_id, generation).state, IndexState::Online);
        let cases = [
            (Predicate::Eq(Value::Int(2)), ids(&nodes[1..3])),
            (
                Predicate::Range {
                    lo: Bound::Included(Value::Int(2)),
                    hi: Bound::Included(Value::Float(2.5)),
                },
                ids(&nodes[1..4]),
            ),
            (Predicate::Prefix("ap".into()), ids(&nodes[4..6])),
            (
                Predicate::Eq(Value::Str("banana".into())),
                ids(&nodes[6..7]),
            ),
            (Predicate::Eq(Value::Bool(true)), ids(&nodes[7..8])),
            (everything(), ids(&nodes)),
        ];
        for (predicate, expected) in cases {
            assert_eq!(seek(db, &predicate), Some(expected), "{predicate:?}");
        }
    };
    assert_online(owned.handle());
    let owned = reopen(&authority, owned);
    assert_online(owned.handle());
    owned.close().unwrap();
}

#[test]
fn a_product_held_across_the_flip_still_reports_the_index_unavailable() {
    let (_authority, owned) = open("visibility-held");
    let db = owned.handle();
    let nodes: Vec<NodeId> = (0..4).map(|i| node(db, Some(Value::Int(i)))).collect();
    let job = db.create_index(LABEL, PROP).unwrap();
    let (index_id, generation) = definition(db);
    assert_eq!(
        db.run_index_job_segment(job, 2).unwrap(),
        SegmentOutcome::Progressed
    );

    let held = db.snapshot_read().unwrap();
    assert!(prop_seek(&held, KEY, &everything(), None)
        .unwrap()
        .is_none());

    run_to_end(db, job, 2);
    assert_eq!(catalog(db, index_id, generation).state, IndexState::Online);

    assert!(
        prop_seek(&held, KEY, &everything(), None)
            .unwrap()
            .is_none(),
        "a product taken while the index was building does not see the flip"
    );
    assert_eq!(
        held.index_catalog(index_id.get(), generation.get())
            .unwrap()
            .unwrap()
            .state,
        IndexState::Building
    );
    drop(held);
    assert_eq!(seek(db, &everything()), Some(ids(&nodes)));

    owned.close().unwrap();
}

#[test]
fn a_failed_generation_is_never_offered_and_its_partial_entries_never_reach_the_retry_across_reopens(
) {
    let (authority, owned) = open("visibility-failed-retry");
    let db = owned.handle();
    let n0 = node(db, Some(Value::Int(1)));
    let n1 = node(db, Some(Value::Int(2)));
    let n2 = node(db, Some(Value::Int(3)));
    let n3 = node(db, Some(unencodable()));
    let n4 = node(db, Some(Value::Int(4)));

    let first_job = db.create_index(LABEL, PROP).unwrap();
    let (old_id, old_generation) = definition(db);
    run_to_end(db, first_job, 1);

    let assert_old_failed = |db: &Database| {
        assert_eq!(
            catalog(db, old_id, old_generation).state,
            IndexState::Failed
        );
        assert_eq!(seek(db, &Predicate::Eq(Value::Int(2))), None);
        assert_eq!(seek(db, &everything()), None);
        assert_eq!(
            stored_under(db, old_id, old_generation, &Value::Int(2)),
            ids(&[n1])
        );
    };
    assert_old_failed(db);
    let owned = reopen(&authority, owned);
    let db = owned.handle();
    assert_old_failed(db);

    // The failed generation is no longer maintained, so n1's entry under 2 goes stale.
    db.set_node_prop(n3, PROP, Value::Int(2)).unwrap();
    db.set_node_prop(n1, PROP, Value::Int(50)).unwrap();
    let retry_job = db.create_index(LABEL, PROP).unwrap();
    let (new_id, new_generation) = definition(db);
    assert_ne!(new_id, old_id, "a retry registers a new index id");
    assert_ne!((new_id, new_generation), (old_id, old_generation));
    run_to_end(db, retry_job, 1);

    let assert_retry_only = |db: &Database| {
        assert_eq!(definition(db), (new_id, new_generation));
        assert_eq!(
            catalog(db, new_id, new_generation).state,
            IndexState::Online
        );
        assert_eq!(
            seek(db, &Predicate::Eq(Value::Int(2))),
            Some(ids(&[n3])),
            "a leak from the old generation would add n1"
        );
        assert_eq!(seek(db, &Predicate::Eq(Value::Int(50))), Some(ids(&[n1])));
        assert_eq!(seek(db, &everything()), Some(ids(&[n0, n1, n2, n3, n4])));
        assert_ne!(
            catalog(db, old_id, old_generation).state,
            IndexState::Online
        );
        assert_eq!(
            stored_under(db, old_id, old_generation, &Value::Int(2)),
            ids(&[n1]),
            "the stale entry is still physically present"
        );
    };
    assert_retry_only(db);
    let owned = reopen(&authority, owned);
    assert_retry_only(owned.handle());
    owned.close().unwrap();
}
