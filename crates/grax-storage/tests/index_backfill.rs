//! Phase 3 slice 6c gates: `Database::run_index_job_segment`, the synchronous batch executor that
//! drives a `Building` generation's backfill toward `Online` or a `Dropping` generation's cleanup
//! toward removal, one bounded segment (one `WriteGate` turn, one commit) at a time. No scheduler
//! exists yet (slice 6d) -- these tests drive segments directly, by hand.
#![cfg(unix)]

use grax_core::{LabelId, PropKeyId, Value};
use grax_storage::{
    Database, IndexReadProduct, IndexState, JobStatus, SegmentOutcome, StorageError,
};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use std::collections::BTreeMap;

type Props = BTreeMap<PropKeyId, Value>;

fn run_to_completion(
    db: &Database,
    job_id: grax_storage::IndexJobId,
    batch_size: u64,
) -> Vec<SegmentOutcome> {
    let mut outcomes = Vec::new();
    loop {
        let outcome = db.run_index_job_segment(job_id, batch_size).unwrap();
        outcomes.push(outcome);
        if outcome != SegmentOutcome::Progressed {
            break;
        }
    }
    outcomes
}

#[test]
fn backfill_of_preexisting_nodes_reaches_online_across_multiple_segments() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("backfill-online").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    let baseline = db.refused_writes_for_test();
    let label = LabelId(1);
    let prop = PropKeyId(1);

    const N: u64 = 25;
    for i in 0..N {
        let mut props = Props::new();
        props.insert(prop, Value::Int(i as i64));
        db.create_node(vec![label], props).unwrap();
    }

    let job_id = db.create_index(label, prop).unwrap();
    let view = db.snapshot_read().unwrap();
    let (index_id, generation) = view
        .index_definition(label.get(), prop.get())
        .unwrap()
        .unwrap();
    drop(view);

    // A batch size smaller than N forces multiple segments.
    let outcomes = run_to_completion(db, job_id, 7);
    assert_eq!(
        outcomes.len(),
        4,
        "25 nodes at 7/segment: 3 Progressed + 1 Completed"
    );
    assert_eq!(
        &outcomes[..3],
        &[
            SegmentOutcome::Progressed,
            SegmentOutcome::Progressed,
            SegmentOutcome::Progressed
        ]
    );
    assert_eq!(outcomes[3], SegmentOutcome::Completed);

    let view = db.snapshot_read().unwrap();
    let row = view
        .index_catalog(index_id.get(), generation.get())
        .unwrap()
        .unwrap();
    assert_eq!(row.state, IndexState::Online);
    assert_eq!(row.error, None);

    let job = view.index_job(job_id.get()).unwrap().unwrap();
    assert_eq!(job.status, JobStatus::Online);

    assert_eq!(
        view.index_entry_count(index_id.get(), generation.get())
            .unwrap(),
        N
    );
    assert_eq!(
        view.index_distinct_count(index_id.get(), generation.get())
            .unwrap(),
        N,
        "every node has a distinct Int value"
    );

    // Calling again once Online is a no-op (nothing left for a Create segment to do).
    let outcome = db.run_index_job_segment(job_id, 7).unwrap();
    assert_eq!(outcome, SegmentOutcome::NoOp);
    assert_eq!(
        db.refused_writes_for_test(),
        baseline,
        "no write was refused during the backfill"
    );

    drop(view);
    owned.close().unwrap();
}

#[test]
fn backfill_watermark_advances_and_is_observable_mid_segment_run() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("backfill-watermark").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    let label = LabelId(1);
    let prop = PropKeyId(1);

    for i in 0..10u64 {
        let mut props = Props::new();
        props.insert(prop, Value::Int(i as i64));
        db.create_node(vec![label], props).unwrap();
    }

    let job_id = db.create_index(label, prop).unwrap();
    let view = db.snapshot_read().unwrap();
    let (index_id, generation) = view
        .index_definition(label.get(), prop.get())
        .unwrap()
        .unwrap();
    drop(view);

    let outcome = db.run_index_job_segment(job_id, 4).unwrap();
    assert_eq!(outcome, SegmentOutcome::Progressed);

    let view = db.snapshot_read().unwrap();
    let row = view
        .index_catalog(index_id.get(), generation.get())
        .unwrap()
        .unwrap();
    assert_eq!(
        row.state,
        IndexState::Building,
        "not done yet: 10 nodes, batch of 4"
    );
    assert_eq!(
        row.watermark,
        Some(3),
        "node ids 0..10 allocate in order; the 4th is id 3"
    );
    let job = view.index_job(job_id.get()).unwrap().unwrap();
    assert_eq!(job.progress, Some(3));
    assert_eq!(
        view.index_entry_count(index_id.get(), generation.get())
            .unwrap(),
        4
    );

    drop(view);
    owned.close().unwrap();
}

#[test]
fn backfill_unencodable_existing_data_marks_generation_and_job_failed() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("backfill-failed").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    let label = LabelId(1);
    let prop = PropKeyId(1);

    let mut good = Props::new();
    good.insert(prop, Value::Int(1));
    db.create_node(vec![label], good).unwrap();

    let mut bad = Props::new();
    bad.insert(prop, Value::Map(BTreeMap::new()));
    db.create_node(vec![label], bad).unwrap();

    let job_id = db.create_index(label, prop).unwrap();
    let view = db.snapshot_read().unwrap();
    let (index_id, generation) = view
        .index_definition(label.get(), prop.get())
        .unwrap()
        .unwrap();
    drop(view);

    let outcome = db.run_index_job_segment(job_id, 10).unwrap();
    assert_eq!(outcome, SegmentOutcome::Completed);

    let view = db.snapshot_read().unwrap();
    let row = view
        .index_catalog(index_id.get(), generation.get())
        .unwrap()
        .unwrap();
    assert_eq!(row.state, IndexState::Failed);
    assert!(row.error.is_some());

    let job = view.index_job(job_id.get()).unwrap().unwrap();
    assert_eq!(job.status, JobStatus::Failed);
    assert_eq!(job.error, row.error);

    // Calling again against a Failed generation is a no-op (never resurrected).
    let outcome = db.run_index_job_segment(job_id, 10).unwrap();
    assert_eq!(outcome, SegmentOutcome::NoOp);

    drop(view);
    owned.close().unwrap();
}

#[test]
fn backfill_reinserting_a_concurrently_maintained_entry_is_idempotent() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("backfill-concurrent").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    let label = LabelId(1);
    let prop = PropKeyId(1);

    for i in 0..5u64 {
        let mut props = Props::new();
        props.insert(prop, Value::Int(i as i64));
        db.create_node(vec![label], props).unwrap();
    }

    let job_id = db.create_index(label, prop).unwrap();
    let view = db.snapshot_read().unwrap();
    let (index_id, generation) = view
        .index_definition(label.get(), prop.get())
        .unwrap()
        .unwrap();
    drop(view);

    // A foreground write against the still-Building generation, ahead of the backfill's own scan.
    let mut props = Props::new();
    props.insert(prop, Value::Int(999));
    let concurrent_node = db.create_node(vec![label], props).unwrap();
    assert_eq!(
        db.snapshot_read()
            .unwrap()
            .index_entry_count(index_id.get(), generation.get())
            .unwrap(),
        1,
        "the foreground write's own maintenance already indexed it, ahead of any backfill segment"
    );

    // The backfill's own scan later reaches that same node and re-inserts its (unchanged) value --
    // must not double-count.
    let outcomes = run_to_completion(db, job_id, 100);
    assert_eq!(outcomes, vec![SegmentOutcome::Completed]);

    let view = db.snapshot_read().unwrap();
    assert_eq!(
        view.index_catalog(index_id.get(), generation.get())
            .unwrap()
            .unwrap()
            .state,
        IndexState::Online
    );
    assert_eq!(
        view.index_entry_count(index_id.get(), generation.get())
            .unwrap(),
        6,
        "5 pre-existing + 1 concurrent, each counted exactly once"
    );
    let n = db.node(concurrent_node).unwrap().unwrap();
    assert!(matches!(n.props.get(&prop), Some(Value::Int(999))));

    drop(view);
    owned.close().unwrap();
}

#[test]
fn drop_cleanup_removes_all_entries_and_the_catalog_row_and_reaches_removed() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("cleanup-removed").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    let baseline = db.refused_writes_for_test();
    let label = LabelId(1);
    let prop = PropKeyId(1);

    const N: u64 = 20;
    for i in 0..N {
        let mut props = Props::new();
        props.insert(prop, Value::Int(i as i64));
        db.create_node(vec![label], props).unwrap();
    }

    let create_job = db.create_index(label, prop).unwrap();
    let view = db.snapshot_read().unwrap();
    let (index_id, generation) = view
        .index_definition(label.get(), prop.get())
        .unwrap()
        .unwrap();
    drop(view);
    run_to_completion(db, create_job, 100);
    assert_eq!(
        db.snapshot_read()
            .unwrap()
            .index_entry_count(index_id.get(), generation.get())
            .unwrap(),
        N
    );

    let drop_job = db.drop_index(label, prop).unwrap();
    let outcomes = run_to_completion(db, drop_job, 6);
    assert!(
        outcomes.len() > 1,
        "20 entries at 6/segment must take multiple segments"
    );
    assert_eq!(*outcomes.last().unwrap(), SegmentOutcome::Completed);

    let view = db.snapshot_read().unwrap();
    assert_eq!(
        view.index_catalog(index_id.get(), generation.get())
            .unwrap(),
        None,
        "a fully cleaned-up generation has nothing left to catalog"
    );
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

    let job = view.index_job(drop_job.get()).unwrap().unwrap();
    assert_eq!(job.status, JobStatus::Removed);

    // Calling again once Removed is a no-op (the catalog row is gone).
    let outcome = db.run_index_job_segment(drop_job, 6).unwrap();
    assert_eq!(outcome, SegmentOutcome::NoOp);
    assert_eq!(
        db.refused_writes_for_test(),
        baseline,
        "no write was refused during the drop cleanup"
    );

    drop(view);
    owned.close().unwrap();
}

#[test]
fn stale_create_segment_after_a_drop_cancelled_it_is_a_noop() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("stale-create-after-drop").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    let label = LabelId(1);
    let prop = PropKeyId(1);

    for i in 0..5u64 {
        let mut props = Props::new();
        props.insert(prop, Value::Int(i as i64));
        db.create_node(vec![label], props).unwrap();
    }

    let create_job = db.create_index(label, prop).unwrap();
    // Run one segment so the generation isn't fully untouched, then have DROP INDEX cancel it
    // before it finishes -- a scheduler continuation queued for `create_job` must not resurrect it.
    db.run_index_job_segment(create_job, 2).unwrap();
    db.drop_index(label, prop).unwrap();

    let outcome = db.run_index_job_segment(create_job, 2).unwrap();
    assert_eq!(outcome, SegmentOutcome::NoOp);

    let job = db
        .snapshot_read()
        .unwrap()
        .index_job(create_job.get())
        .unwrap()
        .unwrap();
    assert_eq!(
        job.status,
        JobStatus::Cancelled,
        "the stale segment call must not have touched the already-cancelled job"
    );

    owned.close().unwrap();
}

#[test]
fn unknown_job_id_errors() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("unknown-job").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();

    let err = db
        .run_index_job_segment(grax_storage::IndexJobId(9999), 10)
        .unwrap_err();
    assert!(matches!(err, StorageError::IndexJobNotFound { .. }));

    owned.close().unwrap();
}
