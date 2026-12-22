//! The stored entry and distinct-value counters of a property-index generation must equal what is
//! physically in the index after every operation, removals included. The physical count is read
//! from the raw `prop_index` rows, so it is independent of the counters it checks, and each step
//! also carries the literal figure it should reach so a wrong oracle cannot hide a wrong counter.
//!
//! One index definition cannot be both `Online` and `Building` in one database, so the same script
//! runs on two independent databases, one of each state.
#![cfg(unix)]

use grax_core::{LabelId, NodeId, PropKeyId, Value};
use grax_storage::{tables, Database, IndexId, IndexReadProduct, IndexState, SegmentOutcome};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use std::collections::{BTreeMap, BTreeSet};

type Props = BTreeMap<PropKeyId, Value>;

const L: LabelId = LabelId(1);
const M: LabelId = LabelId(2);
const P: PropKeyId = PropKeyId(1);

fn props(value: Value) -> Props {
    Props::from([(P, value)])
}

fn physical(db: &Database, index_id: IndexId, generation: u32) -> (u64, u64) {
    let prefix = tables::k_gen(index_id.get(), generation);
    let rows = db.store_rows_for_test().unwrap();
    let (_, rows) = rows
        .iter()
        .find(|(family, _)| *family == "prop_index")
        .expect("the property-index family");
    let mut entries = 0;
    let mut values = BTreeSet::new();
    for (key, _) in rows.iter().filter(|(key, _)| key.starts_with(&prefix)) {
        entries += 1;
        values.insert(key[prefix.len()..key.len() - 8].to_vec());
    }
    (entries, values.len() as u64)
}

struct Target {
    index_id: IndexId,
    generation: u32,
}

impl Target {
    fn of(db: &Database) -> Self {
        let (index_id, generation) = db
            .snapshot_read()
            .unwrap()
            .index_definition(L.get(), P.get())
            .unwrap()
            .expect("the index is registered");
        Self {
            index_id,
            generation: generation.get(),
        }
    }

    fn state(&self, db: &Database) -> IndexState {
        db.snapshot_read()
            .unwrap()
            .index_catalog(self.index_id.get(), self.generation)
            .unwrap()
            .unwrap()
            .state
    }

    fn assert_parity(&self, db: &Database, entries: u64, distinct: u64, step: &str) {
        let view = db.snapshot_read().unwrap();
        let counted = (
            view.index_entry_count(self.index_id.get(), self.generation)
                .unwrap(),
            view.index_distinct_count(self.index_id.get(), self.generation)
                .unwrap(),
        );
        drop(view);
        let seen = physical(db, self.index_id, self.generation);
        assert_eq!(counted, seen, "counters differ from physical rows: {step}");
        assert_eq!(seen, (entries, distinct), "unexpected figures: {step}");
    }
}

fn run_to_end(db: &Database, job: grax_storage::IndexJobId, batch: u64) {
    while db.run_index_job_segment(job, batch).unwrap() == SegmentOutcome::Progressed {}
}

fn script(db: &Database, g: &Target) {
    let a = db.create_node(vec![L], props(Value::Int(10))).unwrap();
    g.assert_parity(db, 1, 1, "create a=10");
    let b = db.create_node(vec![L], props(Value::Int(10))).unwrap();
    g.assert_parity(db, 2, 1, "create b=10");
    let c = db.create_node(vec![L], props(Value::Int(10))).unwrap();
    g.assert_parity(db, 3, 1, "create c=10");
    let d = db.create_node(vec![L], props(Value::Int(20))).unwrap();
    g.assert_parity(db, 4, 2, "create d=20");
    let e = db.create_node(vec![L], Props::new()).unwrap();
    g.assert_parity(db, 4, 2, "create a labelled node with no property");

    db.set_node_prop(a, P, Value::Int(10)).unwrap();
    g.assert_parity(db, 4, 2, "set a to the value it already has");
    db.set_node_prop(d, P, Value::Int(30)).unwrap();
    g.assert_parity(db, 4, 2, "set d from 20 to 30");
    db.set_node_prop(c, P, Value::Int(20)).unwrap();
    g.assert_parity(db, 4, 3, "set c from 10 to 20");

    db.delete_node(b).unwrap();
    g.assert_parity(db, 3, 3, "delete b, which shares 10 with a");
    db.remove_node_prop(a, P).unwrap();
    g.assert_parity(db, 2, 2, "remove a's property, the last member of 10");

    db.set_node_prop(e, P, Value::Int(20)).unwrap();
    g.assert_parity(db, 3, 2, "set e=20");
    db.remove_label(d, L).unwrap();
    g.assert_parity(db, 2, 1, "remove the label from d, the only member of 30");
    db.add_label(d, L).unwrap();
    g.assert_parity(db, 3, 2, "add the label back to d");
    db.delete_node(d).unwrap();
    g.assert_parity(db, 2, 1, "delete d");

    let f = db.create_node(vec![L], props(Value::Bool(true))).unwrap();
    g.assert_parity(db, 3, 2, "create f=true");
    db.set_node_prop(f, P, Value::Int(5)).unwrap();
    g.assert_parity(db, 3, 2, "f from bool to int");
    // 5 and 5.0 share one order key: the entry is removed and re-inserted at the same key.
    db.set_node_prop(f, P, Value::Float(5.0)).unwrap();
    g.assert_parity(db, 3, 2, "f from int to the equal float");
    db.set_node_prop(f, P, Value::Str("5".into())).unwrap();
    g.assert_parity(db, 3, 2, "f from float to string");
    db.set_node_prop(f, P, Value::Int(20)).unwrap();
    g.assert_parity(db, 3, 1, "f joins c and e at 20");
    db.set_node_prop(c, P, Value::Float(20.0)).unwrap();
    g.assert_parity(db, 3, 1, "c from 20 to the equal float");
    db.remove_node_prop(f, P).unwrap();
    g.assert_parity(db, 2, 1, "remove f's property");

    let unlabelled = db.create_node(vec![], props(Value::Int(99))).unwrap();
    g.assert_parity(db, 2, 1, "create a node without the label");
    db.add_label(unlabelled, L).unwrap();
    g.assert_parity(db, 3, 2, "add the label to it");
    db.remove_label(unlabelled, L).unwrap();
    g.assert_parity(db, 2, 1, "remove the label from it");

    db.delete_node(c).unwrap();
    g.assert_parity(db, 1, 1, "delete c");
    db.delete_node(e).unwrap();
    g.assert_parity(db, 0, 0, "delete e, the last indexed node");
    db.delete_node(f).unwrap();
    g.assert_parity(db, 0, 0, "delete f, which has no property");
    db.delete_node(unlabelled).unwrap();
    g.assert_parity(db, 0, 0, "delete the node without the label");
}

fn open(tag: &str) -> (TemporaryCleanupAuthority, OwnedTemporaryDatabase<Database>) {
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    (authority, owned)
}

#[test]
fn statistics_equal_physical_entries_after_every_operation_on_an_online_index() {
    let (_authority, owned) = open("parity-online");
    let db = owned.handle();
    let job = db.create_index(L, P).unwrap();
    run_to_end(db, job, 10);
    let g = Target::of(db);
    assert_eq!(g.state(db), IndexState::Online);

    script(db, &g);

    assert_eq!(g.state(db), IndexState::Online);
    owned.close().unwrap();
}

#[test]
fn statistics_equal_physical_entries_after_every_operation_on_a_building_index() {
    let (_authority, owned) = open("parity-building");
    let db = owned.handle();
    db.create_index(L, P).unwrap();
    let g = Target::of(db);
    assert_eq!(g.state(db), IndexState::Building);

    script(db, &g);

    assert_eq!(g.state(db), IndexState::Building);
    owned.close().unwrap();
}

#[test]
fn statistics_equal_physical_entries_after_every_backfill_segment_and_every_removal_after_the_flip()
{
    let (_authority, owned) = open("parity-backfill");
    let db = owned.handle();
    let nodes: [(Vec<LabelId>, Option<i64>); 8] = [
        (vec![L], Some(1)),
        (vec![L], Some(1)),
        (vec![L], None),
        (vec![M], Some(7)),
        (vec![L], Some(2)),
        (vec![L], Some(2)),
        (vec![L], Some(2)),
        (vec![L], Some(3)),
    ];
    let ids: Vec<NodeId> = nodes
        .iter()
        .map(|(labels, value)| {
            let p = value.map_or_else(Props::new, |v| props(Value::Int(v)));
            db.create_node(labels.clone(), p).unwrap()
        })
        .collect();

    let job = db.create_index(L, P).unwrap();
    let g = Target::of(db);
    g.assert_parity(db, 0, 0, "before any segment");

    let mut progressed = 0;
    let mut last_watermark = None;
    loop {
        let outcome = db.run_index_job_segment(job, 2).unwrap();
        let watermark = db
            .snapshot_read()
            .unwrap()
            .index_catalog(g.index_id.get(), g.generation)
            .unwrap()
            .unwrap()
            .watermark
            .expect("a segment records its watermark");
        assert!(last_watermark < Some(watermark), "the watermark advances");
        last_watermark = Some(watermark);

        let scanned: Vec<i64> = nodes
            .iter()
            .enumerate()
            .filter(|(id, (labels, _))| *id as u64 <= watermark && labels.contains(&L))
            .filter_map(|(_, (_, value))| *value)
            .collect();
        let distinct = scanned.iter().collect::<BTreeSet<_>>().len() as u64;
        g.assert_parity(
            db,
            scanned.len() as u64,
            distinct,
            "after a backfill segment",
        );

        if outcome == SegmentOutcome::Progressed {
            progressed += 1;
            assert_eq!(g.state(db), IndexState::Building);
        } else {
            assert_eq!(outcome, SegmentOutcome::Completed);
            break;
        }
    }
    assert!(progressed >= 3, "the build spans several segments");
    assert_eq!(g.state(db), IndexState::Online);
    g.assert_parity(db, 6, 3, "after the flip to online");

    db.delete_node(ids[7]).unwrap();
    g.assert_parity(db, 5, 2, "delete the only holder of 3");
    db.delete_node(ids[0]).unwrap();
    g.assert_parity(db, 4, 2, "delete one of two holders of 1");
    db.remove_node_prop(ids[1], P).unwrap();
    g.assert_parity(db, 3, 1, "remove the property from the other holder of 1");

    owned.close().unwrap();
}
