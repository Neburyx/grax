//! A cleanup list scan ends with its generation's prefix: it walks no removed entry of what follows.

use std::collections::BTreeSet;

use super::*;
use crate::kv::deleted_entries_skipped;

const REMOVED: u64 = 64;

/// An index id and a generation.
type Generation32 = (u32, u32);

fn row(index: u32, generation: u32, node: u64) -> Vec<u8> {
    let order = order_key::encode(&Value::Int(1)).unwrap();
    k_prop_index(index, generation, &order, node)
}

fn database(tag: &str) -> OwnedTemporaryDatabase<Database> {
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
    OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap()
}

/// Commits a put or a removal of each key.
fn commit(db: &Database, keys: &[Vec<u8>], put: bool) {
    let w = db.begin_write().unwrap();
    let session = w.session.as_ref().unwrap();
    let mut tables = session.mutation_batch().unwrap();
    for key in keys {
        let key = LogicalValue::Bytes(key);
        if put {
            tables
                .blind_put(CfId::PropIndex, key, LogicalValue::Unit)
                .unwrap();
        } else {
            tables.blind_delete(CfId::PropIndex, key).unwrap();
        }
    }
    drop(tables);
    w.commit().unwrap();
}

#[test]
fn a_list_scan_stops_at_its_prefix_and_walks_no_removed_entry_after_it() {
    // Each generation and the generations that follow it in key order.
    let cases: [(Generation32, &[Generation32]); 3] = [
        ((7, 5), &[(7, 6), (8, 1)]),
        // The successor carries out of the generation into the index id.
        ((7, u32::MAX), &[(8, 0), (8, 1)]),
        // No successor exists, and nothing can follow.
        ((u32::MAX, u32::MAX), &[]),
    ];
    for ((index, generation), later) in cases {
        let owned = database("scan-end");
        let db = owned.handle();
        let own: Vec<_> = (0..3).map(|node| row(index, generation, node)).collect();
        let dead: Vec<_> = later
            .iter()
            .flat_map(|&(index, generation)| {
                (0..REMOVED).map(move |node| row(index, generation, node))
            })
            .collect();
        // A live row before the generation, which the scan must not reach either.
        commit(db, &[row(1, 1, 0)], true);
        commit(db, &own, true);
        commit(db, &dead, true);
        commit(db, &dead, false);

        let w = db.begin_write().unwrap();
        let session = w.session.as_ref().unwrap();
        let tables = session.mutation_batch().unwrap();

        // Without an end the walk steps over every one of them.
        let prefix = k_gen(index, generation);
        let (_, unbounded) = deleted_entries_skipped(|| {
            let mut cursor = tables
                .traverse(
                    CfId::PropIndex,
                    TraversalBounds {
                        start: TraversalBound::Included(LogicalValue::Bytes(&prefix)),
                        end: TraversalBound::Unbounded,
                    },
                )
                .unwrap();
            while cursor.next_entry().unwrap().is_some() {}
        });
        assert_eq!(unbounded, dead.len() as u64, "{index} {generation}");

        let mut budget = SegmentBudget::new(w.limits);
        let (list, skipped) = deleted_entries_skipped(|| {
            scan_generation_prefix_neutral(
                &tables,
                index,
                generation,
                u64::MAX,
                u64::MAX,
                &mut budget,
                None,
            )
            .unwrap()
        });
        assert_eq!(list.keys, own, "{index} {generation}");
        assert!(!list.more);
        assert_eq!(skipped, 0, "{index} {generation}");
    }
}

fn index_rows(db: &Database) -> BTreeSet<Vec<u8>> {
    db.store_rows_for_test()
        .unwrap()
        .into_iter()
        .filter(|(family, _)| *family == "prop_index")
        .flat_map(|(_, rows)| rows)
        .map(|(key, _)| key)
        .collect()
}

#[test]
fn a_drop_job_removes_its_own_entries_and_no_others() {
    const LATER: LabelId = LabelId(2);
    let owned = database("scan-end-drop");
    let db = owned.handle();
    for label in [LABEL, LATER] {
        let job = db.create_index(label, PROP).unwrap();
        assert_eq!(
            db.run_index_job_segment(job, 1).unwrap(),
            SegmentOutcome::Completed
        );
    }
    let (index, generation) = db
        .snapshot_read()
        .unwrap()
        .index_definition(LABEL.get(), PROP.get())
        .unwrap()
        .unwrap();
    let w = db.begin_write().unwrap();
    let mut later = Vec::new();
    for value in 0..REMOVED as i64 {
        let props = PropMap::from([(PROP, Value::Int(value))]);
        w.create_node(vec![LABEL], props.clone()).unwrap();
        later.push(w.create_node(vec![LATER], props).unwrap());
    }
    w.commit().unwrap();
    // The later index keeps one live entry, behind all its removed ones.
    later.pop();
    let w = db.begin_write().unwrap();
    for node in later {
        w.delete_node(node).unwrap();
    }
    w.commit().unwrap();

    let prefix = k_gen(index.get(), generation.get());
    let before = index_rows(db);
    let (dropped, kept): (BTreeSet<_>, BTreeSet<_>) =
        before.into_iter().partition(|key| key.starts_with(&prefix));
    assert_eq!((dropped.len() as u64, kept.len()), (REMOVED, 1));

    let job = db.drop_index(LABEL, PROP).unwrap();
    let completed = (0..REMOVED)
        .any(|_| db.run_index_job_segment(job, 10).unwrap() == SegmentOutcome::Completed);
    assert!(completed, "the drop job did not finish");
    assert_eq!(index_rows(db), kept);
}
