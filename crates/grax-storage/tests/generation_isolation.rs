//! `phase3_gate::generation_isolation_retry` (P3 scope item 6, ADR-060): "Failed/drop/retry
//! generations cannot leak stale entries into planner-visible results." Retiring a `Failed`
//! generation on retry does not clean up its physical keys synchronously -- they stay on disk,
//! `Dropping`, until a later cleanup segment removes them. This test proves a seek against the
//! *new* generation is exactly correct **while the old generation's stale entries are still
//! physically present** (cleanup deliberately never runs here) -- not merely correct because the
//! old data happened to already be gone. Isolation comes from the physical key prefix
//! (`k_gen(index_id, generation)`, `tables.rs`): a different `IndexId` on retry means a completely
//! different byte range, so there is no code path that could return the old generation's entries
//! for a seek resolved through the new one.
#![cfg(unix)]

use grax_core::{LabelId, PropKeyId, Value};
use grax_index::{prop_seek, IndexKey, Predicate};
use grax_storage::{Database, IndexReadProduct, IndexState, SegmentOutcome};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use std::collections::BTreeMap;
use std::ops::Bound;

type Props = BTreeMap<PropKeyId, Value>;

fn run_to_completion(db: &Database, job_id: grax_storage::IndexJobId, batch_size: u64) {
    loop {
        match db.run_index_job_segment(job_id, batch_size).unwrap() {
            SegmentOutcome::Progressed => continue,
            SegmentOutcome::Completed => break,
            SegmentOutcome::NoOp => panic!("a job just discovered fresh must never be a no-op"),
        }
    }
}

#[test]
fn retry_after_failed_generation_never_leaks_its_stale_entries_into_the_new_seek() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("retry-isolation").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    let label = LabelId(1);
    let prop = PropKeyId(1);

    // Five ordinary nodes, created first so `label_index`-ordered backfill indexes all of them
    // before it ever reaches the poisoned one below.
    let mut good_nodes = Vec::new();
    for i in 0..5u64 {
        let mut props = Props::new();
        props.insert(prop, Value::Int(i as i64));
        good_nodes.push(db.create_node(vec![label], props).unwrap());
    }
    let mut bad = Props::new();
    bad.insert(prop, Value::Map(BTreeMap::new()));
    let poisoned_node = db.create_node(vec![label], bad).unwrap();

    let first_job = db.create_index(label, prop).unwrap();
    let (old_index_id, old_generation) = db
        .snapshot_read()
        .unwrap()
        .index_definition(label.get(), prop.get())
        .unwrap()
        .unwrap();
    run_to_completion(db, first_job, 1); // reaches the poison and fails partway through

    let old_row = db
        .snapshot_read()
        .unwrap()
        .index_catalog(old_index_id.get(), old_generation.get())
        .unwrap()
        .unwrap();
    assert_eq!(old_row.state, IndexState::Failed);
    assert_eq!(
        db.snapshot_read()
            .unwrap()
            .index_entry_count(old_index_id.get(), old_generation.get())
            .unwrap(),
        5,
        "the 5 good nodes indexed before hitting the poison are physically present"
    );

    // Fix the poisoned node's value (a realistic "the user corrected the bad data" flow) and
    // retry. Retiring the old (now Failed) generation to `Dropping` does NOT synchronously clean
    // up its physical keys -- they are left exactly as they were, on disk, for this test.
    db.set_node_prop(poisoned_node, prop, Value::Int(99))
        .unwrap();
    let retry_job = db.create_index(label, prop).unwrap();
    let (new_index_id, new_generation) = db
        .snapshot_read()
        .unwrap()
        .index_definition(label.get(), prop.get())
        .unwrap()
        .unwrap();
    assert_ne!(
        new_index_id, old_index_id,
        "retry allocates a brand-new IndexId -- a disjoint physical key prefix from the old one"
    );
    run_to_completion(db, retry_job, 1);

    let new_row = db
        .snapshot_read()
        .unwrap()
        .index_catalog(new_index_id.get(), new_generation.get())
        .unwrap()
        .unwrap();
    assert_eq!(new_row.state, IndexState::Online);

    // The old generation's 5 stale entries are STILL there, untouched -- isolation must hold
    // despite genuinely-coexisting stale physical data, not because it was already cleaned up.
    assert_eq!(
        db.snapshot_read()
            .unwrap()
            .index_entry_count(old_index_id.get(), old_generation.get())
            .unwrap(),
        5
    );

    let view = db.snapshot_read().unwrap();
    let key = IndexKey { label, prop };
    let wide_open = Predicate::Range {
        lo: Bound::Unbounded,
        hi: Bound::Unbounded,
    };
    let mut seek_ids: Vec<u64> = prop_seek(&view, key, &wide_open, None)
        .unwrap()
        .expect("the retried generation is Online")
        .map(|r| r.unwrap().get())
        .collect();
    seek_ids.sort_unstable();

    let mut expected: Vec<u64> = good_nodes
        .iter()
        .map(|n| n.get())
        .chain(std::iter::once(poisoned_node.get()))
        .collect();
    expected.sort_unstable();
    assert_eq!(
        seek_ids, expected,
        "a seek against the new generation must be exactly its own 6 nodes -- none of the old \
         generation's still-present 5 stale entries leak in, and nothing is missing"
    );

    drop(view);
    owned.close().unwrap();
}
