//! The scheduler keeps the ids reclamation returned, under their reservation, while it runs their
//! cleanups. These tests show what that reservation overlaps (a cleanup segment's lists), what it
//! does not (a discovery batch and the segments run under one), and that it is released however the
//! tick ends.
#![cfg(unix)]

mod bounded_support;
mod segment_support;

use bounded_support::{run_within, Scheduler};
use grax_core::{LabelId, MemoryOwner, Reservation, ResourceLimit, Value};
use grax_storage::{
    Database, FaultPlan, IndexJobId, JobKind, JobStatus, SegmentOutcome, StorageError,
};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use segment_support::*;
use std::collections::BTreeMap;
use std::sync::mpsc::{Receiver, RecvTimeoutError};
use std::sync::Arc;
use std::time::Duration;

const BOUND: Duration = Duration::from_secs(10);
/// The scheduler's own reservation, taken at spawn.
const SCHEDULER: usize = 4096;
/// One job id: a reclaimed one, or one due job in a batch.
const ID: usize = 4;
/// What the cleanup of one `Int` entry stages: 24 for the key's `Vec`, 18 for the key.
const KEY: usize = 24 + 18;
/// What a backfill of one node stages.
const NODE: usize = 8;

type Owned = OwnedTemporaryDatabase<Arc<Database>>;

fn create(tag: &str, plan: FaultPlan, seed: impl FnOnce(&Database)) -> Owned {
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
    OwnedTemporaryDatabase::create(&authority, |path| {
        let db = Database::create_with_fault_plan_for_test(path, plan)?;
        seed(&db);
        Ok::<_, StorageError>(Arc::new(db))
    })
    .unwrap()
}

fn node(db: &Database, label: u32, value: Value) {
    let props = BTreeMap::from([(PROP, value)]);
    db.create_node(vec![LabelId(label)], props).unwrap();
}

/// Leaves a failed build on label 3 that indexed `good` nodes before the one it cannot encode.
fn failed_build(db: &Database, good: i64) {
    for i in 0..good {
        node(db, 3, Value::Int(i));
    }
    node(db, 3, Value::Map(Default::default()));
    let build = db.create_index(LabelId(3), PROP).unwrap();
    // One segment a node: the good ones, then the one that fails the build.
    let ended = (0..=good)
        .any(|_| db.run_index_job_segment(build, 1).unwrap() != SegmentOutcome::Progressed);
    assert!(ended, "the build did not end");
}

/// A failed build whose cleanup stages one key, and, with `long`, a dropped index whose cleanup
/// stages a long one.
fn one_key(tag: &str, plan: FaultPlan, long: bool) -> Owned {
    let owned = create(tag, plan, |db| {
        failed_build(db, 1);
        if long {
            node(db, 2, Value::Str("k".repeat(2000)));
            // One node: a segment that takes it and, at most, one that finds nothing left.
            run_within(db, db.create_index(LabelId(2), PROP).unwrap(), 100, 2);
            db.drop_index(LabelId(2), PROP).unwrap();
        }
    });
    let stored = owned.handle().store_rows_for_test().unwrap();
    let shortest = family(&stored, "prop_index")
        .iter()
        .map(|(key, _)| size_of::<Vec<u8>>() + key.len())
        .min();
    assert_eq!(shortest, Some(KEY), "what the short cleanup stages");
    owned
}

fn staged(db: &Database) -> usize {
    db.governor().in_use_by(MemoryOwner::JobStaging)
}

fn free(db: &Database) -> usize {
    db.governor().cap() - db.governor().in_use()
}

/// Occupies all but `bytes` of what is free now.
fn leave(db: &Database, bytes: usize) -> Reservation {
    let held = db
        .governor()
        .try_reserve(MemoryOwner::Query, free(db) - bytes);
    held.unwrap()
}

fn refusal(db: &Database, requested: usize, free: usize) -> ResourceLimit {
    let cap = db.governor().cap();
    ResourceLimit {
        owner: MemoryOwner::JobStaging,
        requested,
        in_use: cap - free,
        cap,
    }
}

/// The statuses of the cleanup jobs, oldest first.
fn cleanups(db: &Database) -> Vec<JobStatus> {
    let read = db.snapshot_read().unwrap();
    (1..=8)
        .filter_map(|id| read.index_job(id).unwrap())
        .filter(|job| job.kind == JobKind::Drop)
        .map(|job| job.status)
        .collect()
}

/// Opens the segment barrier, and the one between discovery batches, when dropped.
struct Open(Arc<Database>);

impl Drop for Open {
    fn drop(&mut self) {
        self.0.release_segment_gate_for_test();
        self.0.release_batch_gate_for_test();
    }
}

/// A scheduler that runs one tick and then waits. The guard is declared after it, so it opens the
/// barriers first on every exit path.
fn spawn(db: &Arc<Database>) -> (Scheduler, Open) {
    let s = Scheduler::spawn(db, parked());
    (s, Open(db.clone()))
}

/// [`spawn`], held at the first segment before it stages anything: the reclaimed cleanup, with its
/// id still held.
fn at_first_cleanup(db: &Arc<Database>) -> (Scheduler, Open) {
    db.arm_segment_gate_for_test();
    let (s, open) = spawn(db);
    assert!(wait_until_within(BOUND, || db
        .segment_gate_arrivals_for_test()
        >= 1));
    assert_eq!((staged(db), db.due_batches_for_test()), (SCHEDULER + ID, 0));
    (s, open)
}

fn arrived(at: &Receiver<()>) {
    assert_eq!(
        at.recv_timeout(BOUND),
        Ok(()),
        "no segment staged its lists"
    );
}

/// Waits for the scheduler to reach the point before its first discovery batch.
fn before_discovery(db: &Database) {
    assert!(wait_until_within(BOUND, || db
        .batch_gate_arrivals_for_test()
        >= 1));
}

fn failed_tick(s: &Scheduler) {
    assert!(wait_until_within(BOUND, || s.consecutive_failures() == 1));
}

fn joined(mut s: Scheduler, db: &Database) {
    s.stop();
    assert_eq!(staged(db), 0);
}

#[test]
fn a_cleanup_that_fits_alone_is_refused_beside_the_reclaimed_ids() {
    // Alone, beside the scheduler's own reservation, the cleanup completes in exactly its bytes.
    let control = one_key("overlap-alone", FaultPlan::new(), false);
    let db = control.handle();
    let ids: Vec<IndexJobId> = db.reclaim_failed_generations().unwrap();
    let _own = db
        .governor()
        .try_reserve(MemoryOwner::JobStaging, SCHEDULER)
        .unwrap();
    let _held = leave(db, KEY);
    let token = grax_core::CancellationToken::new();
    let outcome = db.run_sized_index_job_segment_for_test(ids[0], 100, &token);
    assert_eq!(outcome.unwrap(), SegmentOutcome::Completed);

    // Beside the held id one byte is missing. Before discovery the room is raised so that the same
    // cleanup completes under a batch of both jobs and only the long one, which asks for more, is
    // refused again: no later refusal looks like the first.
    let owned = one_key("overlap-refused", FaultPlan::new(), true);
    let db = owned.handle();
    let held = leave(db, SCHEDULER + KEY + 3);
    db.arm_segment_refusal_record_for_test();
    db.arm_batch_gate_for_test();
    let (s, _open) = spawn(db);
    before_discovery(db);
    assert_eq!(
        (staged(db), db.due_batches_for_test(), free(db)),
        (SCHEDULER, 0, KEY + 3)
    );
    assert_eq!(cleanups(db), [JobStatus::Dropping, JobStatus::Dropping]);
    drop(held);
    let _held = leave(db, KEY + 2 * ID);
    db.release_batch_gate_for_test();
    failed_tick(&s);
    // The long cleanup is the older job; the reclaimed one is the short.
    assert_eq!(cleanups(db), [JobStatus::Dropping, JobStatus::Removed]);
    assert_eq!(
        db.take_segment_refusal_for_test(),
        Some((refusal(db, KEY, KEY - 1), SCHEDULER + ID))
    );
    assert_eq!(staged(db), SCHEDULER);
    joined(s, db);
}

#[test]
fn the_cleanup_fits_with_exactly_its_bytes_beside_the_ids() {
    let owned = one_key("overlap-exact", FaultPlan::new(), false);
    let db = owned.handle();
    let _held = leave(db, SCHEDULER + ID + KEY);
    db.arm_segment_refusal_record_for_test();
    let (at, release) = db.park_next_staged_segment_for_test();
    let (s, _open) = spawn(db);
    let release = release;
    arrived(&at);
    assert_eq!(
        (staged(db), free(db), db.due_batches_for_test()),
        (SCHEDULER + ID + KEY, 0, 0)
    );
    s.note_post_commit_wake_for_test(7);
    release.send(()).unwrap();
    // The gate parks one segment only: once let go, nothing is left to report another.
    assert_eq!(at.recv_timeout(BOUND), Err(RecvTimeoutError::Disconnected));
    assert!(wait_until_within(BOUND, || s.completed_post_commit_wake() == 7));
    assert_eq!(db.take_segment_refusal_for_test(), None);
    assert_eq!((staged(db), s.consecutive_failures()), (SCHEDULER, 0));
    joined(s, db);
}

#[test]
fn a_batch_and_a_segment_share_exactly_what_they_need_and_the_ids_are_gone() {
    for (room, refused) in [(NODE, false), (NODE - 1, true)] {
        // The failed build indexed nothing, so its cleanup stages nothing; a build of one node is
        // pending for discovery.
        let owned = create("overlap-batch", FaultPlan::new(), |db| {
            failed_build(db, 0);
            node(db, 1, Value::Int(1));
            db.create_index(LabelId(1), PROP).unwrap();
        });
        let db = owned.handle();
        let (s, _open) = at_first_cleanup(db);
        // Left free while the id is held: the same is free beside the batch only once it is not.
        let _held = leave(db, room);
        db.arm_segment_refusal_record_for_test();
        db.arm_batch_gate_for_test();
        db.pass_segment_gate_for_test();
        before_discovery(db);
        assert_eq!(
            (staged(db), free(db), db.due_batches_for_test()),
            (SCHEDULER, room + ID, 0),
            "the id is released before the first batch is collected"
        );
        db.release_batch_gate_for_test();
        assert!(wait_until_within(BOUND, || db
            .segment_gate_arrivals_for_test()
            >= 2));
        let (at, release) = db.park_next_staged_segment_for_test();
        db.release_segment_gate_for_test();
        if refused {
            failed_tick(&s);
            assert_eq!(
                db.take_segment_refusal_for_test(),
                Some((refusal(db, NODE, room), SCHEDULER + ID))
            );
        } else {
            arrived(&at);
            assert_eq!(
                (staged(db), free(db), db.due_batches_for_test()),
                (SCHEDULER + ID + NODE, 0, 1)
            );
            s.note_post_commit_wake_for_test(7);
            drop(release);
            assert!(wait_until_within(BOUND, || s.completed_post_commit_wake() == 7));
            assert_eq!(db.take_segment_refusal_for_test(), None);
        }
        assert_eq!(staged(db), SCHEDULER);
        joined(s, db);
    }
}

#[test]
fn a_cleanup_commit_error_releases_the_ids() {
    let plan = FaultPlan::new();
    let owned = one_key("overlap-error", plan.clone(), false);
    let db = owned.handle();
    let (s, _open) = at_first_cleanup(db);
    let before = db.store_rows_for_test().unwrap();
    plan.arm_next_commit_failure();
    // Reclamation has committed, so the next commit is the cleanup's.
    db.release_segment_gate_for_test();
    failed_tick(&s);
    assert_eq!(db.store_rows_for_test().unwrap(), before);
    assert_eq!(staged(db), SCHEDULER);
    joined(s, db);
}

#[test]
fn shutdown_at_a_staged_cleanup_releases_the_ids() {
    let owned = one_key("overlap-shutdown", FaultPlan::new(), false);
    let db = owned.handle();
    let (at, release) = db.park_next_staged_segment_for_test();
    let (mut s, _open) = spawn(db);
    let release = release;
    arrived(&at);
    assert_eq!(staged(db), SCHEDULER + ID + KEY);
    s.begin_shutdown();
    drop(release);
    s.stop();
    assert_eq!((staged(db), db.due_batches_for_test()), (0, 0));
}
