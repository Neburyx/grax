//! Maintenance writes are not charged for a pending batch: with the governor occupied, index backfill
//! and cleanup segments (which keep only their staged list), failed-generation reclaim and
//! job-history pruning still make progress, while a foreground write is refused.
#![cfg(unix)]

use grax_core::{LabelId, MemoryOwner, PropKeyId, Reservation, Value};
use grax_storage::{
    Database, Generation, IndexId, IndexJobId, IndexReadProduct, IndexState, JobStatus,
    SegmentOutcome, StorageError, WriteLimits,
};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use std::collections::BTreeMap;

type Props = BTreeMap<PropKeyId, Value>;

const LABEL: LabelId = LabelId(1);
const PROP: PropKeyId = PropKeyId(1);

fn open(tag: &str, limits: WriteLimits) -> OwnedTemporaryDatabase<Database> {
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
    OwnedTemporaryDatabase::create(&authority, |path| {
        Database::create_with_limits(path, limits)
    })
    .unwrap()
}

/// Occupy every free byte of the governor, and show a foreground write is refused under it.
fn exhaust(db: &Database) -> Reservation {
    let gov = db.governor();
    let squeeze = gov
        .try_reserve(MemoryOwner::Query, gov.cap() - gov.in_use())
        .unwrap();
    let w = db.begin_write().unwrap();
    let refused = w.create_node(vec![], Props::new());
    assert!(matches!(
        refused,
        Err(StorageError::Resource(ref limit)) if limit.owner == MemoryOwner::WriteOverlay
    ));
    drop(w);
    // Immediately before the maintenance operation: still no free byte.
    assert_eq!(gov.in_use(), gov.cap());
    assert!(gov.try_reserve(MemoryOwner::WriteOverlay, 1).is_err());
    squeeze
}

/// Occupy all but `free` bytes of the governor. A foreground reservation of the segment's `pending`
/// bytes (more than `free`) is refused with the foreground owner, and one of exactly `free` bytes
/// is not, so the segment is held to its staged list alone.
fn squeeze(db: &Database, free: usize, pending: usize) -> Reservation {
    assert!(
        pending > free,
        "not vacuous: {pending} pending, {free} free"
    );
    let gov = db.governor();
    let squeeze = gov
        .try_reserve(MemoryOwner::Query, gov.cap() - gov.in_use() - free)
        .unwrap();
    let refused = gov.try_reserve(MemoryOwner::WriteOverlay, pending);
    assert!(matches!(
        refused,
        Err(ref limit) if limit.owner == MemoryOwner::WriteOverlay && limit.requested == pending
    ));
    drop(gov.try_reserve(MemoryOwner::WriteOverlay, free).unwrap());
    // Immediately before the maintenance operation: exactly `free` bytes remain.
    assert_eq!(gov.cap() - gov.in_use(), free);
    squeeze
}

/// `count` nodes carrying `value` under the indexed property, then an index over them.
fn indexed(db: &Database, count: usize, value: Value) -> (IndexJobId, IndexId, Generation) {
    for _ in 0..count {
        let mut props = Props::new();
        props.insert(PROP, value.clone());
        db.create_node(vec![LABEL], props).unwrap();
    }
    let job = db.create_index(LABEL, PROP).unwrap();
    let view = db.snapshot_read().unwrap();
    let (index, generation) = view
        .index_definition(LABEL.get(), PROP.get())
        .unwrap()
        .unwrap();
    (job, index, generation)
}

/// Run segments until one is not `Progressed`, within `limit` segments; it must be `Completed`.
/// Returns the segment count.
fn run_segments(db: &Database, job: IndexJobId, batch: u64, limit: usize) -> usize {
    for segments in 1..=limit {
        match db.run_index_job_segment(job, batch).unwrap() {
            SegmentOutcome::Progressed => {}
            SegmentOutcome::Completed => return segments,
            other => panic!("unexpected segment outcome {other:?}"),
        }
    }
    panic!("the job did not complete within {limit} segments");
}

/// The pending-batch bytes of the first `batch`-entry segment of a build or cleanup over ten nodes
/// and the staging it reserves, measured on a store with free memory.
fn first_segment_cost(tag: &str, cleanup: bool, batch: u64) -> (usize, usize) {
    let owned = open(tag, WriteLimits::default());
    let db = owned.handle();
    let (mut job, ..) = indexed(db, 10, Value::Int(1));
    if cleanup {
        run_segments(db, job, 100, 1);
        job = db.drop_index(LABEL, PROP).unwrap();
    }
    db.arm_segment_log_for_test(8);
    Database::arm_staging_log_for_test(8, None);
    db.run_index_job_segment(job, batch).unwrap();
    let pending = db.take_segment_log_for_test().unwrap()[0].1;
    (
        pending as usize,
        Database::take_staging_log_for_test().unwrap()[0].1,
    )
}

/// With `free` bytes left, segments stage within them and release them, though their pending bytes
/// (`pending`, more than `free`) would be refused to a foreground write.
fn assert_staged_within(db: &Database, list: &str, pending: usize, free: usize) {
    assert!(
        pending > free,
        "not vacuous: {pending} pending, {free} free"
    );
    let log = Database::take_staging_log_for_test().unwrap();
    assert!(
        log.iter().all(|&(l, held)| l == list && held <= free),
        "{log:?}"
    );
    assert_eq!(log[0].1, free, "the reservation is observed during growth");
    assert_eq!(db.governor().in_use_by(MemoryOwner::JobStaging), 0);
    assert_eq!(db.governor().cap() - db.governor().in_use(), free);
}

fn state(db: &Database, index: IndexId, generation: Generation) -> Option<IndexState> {
    let view = db.snapshot_read().unwrap();
    let row = view.index_catalog(index.get(), generation.get()).unwrap();
    row.map(|row| row.state)
}

#[test]
fn backfill_progresses_with_an_exhausted_governor() {
    let (pending, free) = first_segment_cost("maintenance-backfill-ref", false, 4);
    let owned = open("maintenance-backfill", WriteLimits::default());
    let db = owned.handle();
    let (job, index, generation) = indexed(db, 10, Value::Int(1));
    let _squeeze = squeeze(db, free, pending);
    Database::arm_staging_log_for_test(64, None);
    assert!(run_segments(db, job, 4, 3) > 1, "several segments commit");
    assert_eq!(state(db, index, generation), Some(IndexState::Online));
    let view = db.snapshot_read().unwrap();
    assert_eq!(
        view.index_job(job.get()).unwrap().unwrap().status,
        JobStatus::Online
    );
    assert_eq!(
        view.index_entry_count(index.get(), generation.get())
            .unwrap(),
        10
    );
    drop(view);
    assert_staged_within(db, "nodes", pending, free);
    owned.close().unwrap();
}

#[test]
fn cleanup_progresses_with_an_exhausted_governor() {
    let (pending, free) = first_segment_cost("maintenance-cleanup-ref", true, 1);
    let owned = open("maintenance-cleanup", WriteLimits::default());
    let db = owned.handle();
    let (job, index, generation) = indexed(db, 10, Value::Int(1));
    run_segments(db, job, 100, 1);
    let cleanup = db.drop_index(LABEL, PROP).unwrap();
    let _squeeze = squeeze(db, free, pending);
    Database::arm_staging_log_for_test(64, None);
    assert!(
        run_segments(db, cleanup, 1, 12) > 1,
        "several segments commit"
    );
    assert_eq!(state(db, index, generation), None);
    let view = db.snapshot_read().unwrap();
    assert_eq!(
        view.index_job(cleanup.get()).unwrap().unwrap().status,
        JobStatus::Removed
    );
    assert_eq!(
        view.index_entry_count(index.get(), generation.get())
            .unwrap(),
        0
    );
    drop(view);
    assert_staged_within(db, "keys", pending, free);
    owned.close().unwrap();
}

#[test]
fn reclaim_progresses_with_an_exhausted_governor() {
    let owned = open("maintenance-reclaim", WriteLimits::default());
    let db = owned.handle();
    let (job, index, generation) = indexed(db, 2, Value::Map(BTreeMap::new()));
    run_segments(db, job, 100, 1);
    assert_eq!(state(db, index, generation), Some(IndexState::Failed));
    let _squeeze = exhaust(db);
    let spawned = db.reclaim_failed_generations().unwrap();
    assert_eq!(spawned.len(), 1);
    assert_eq!(state(db, index, generation), Some(IndexState::Dropping));
    owned.close().unwrap();
}

#[test]
fn prune_progresses_with_an_exhausted_governor() {
    let limits = WriteLimits {
        max_index_job_history: 2,
        ..WriteLimits::default()
    };
    let owned = open("maintenance-prune", limits);
    let db = owned.handle();
    for i in 0..3 {
        db.create_index(LabelId(i), PROP).unwrap();
        let cleanup = db.drop_index(LabelId(i), PROP).unwrap();
        assert_eq!(
            db.run_index_job_segment(cleanup, 100).unwrap(),
            SegmentOutcome::Completed
        );
    }
    let _squeeze = exhaust(db);
    assert_eq!(
        db.prune_index_job_history().unwrap(),
        4,
        "six terminal jobs, cap two"
    );
    assert_eq!(db.prune_index_job_history().unwrap(), 0);
    owned.close().unwrap();
}
