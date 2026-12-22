//! A post-commit wake is reported complete only by a sweep of the whole catalog that began after the
//! wake, found nothing to do and was refused nothing. A sweep that is refused, that progresses, that
//! is stopped or cancelled part way completes nothing. A wake that arrives during a sweep is not
//! completed by it, though a wake the sweep had already seen still is.
#![cfg(unix)]

mod segment_support;

use grax_core::{LabelId, Value};
use grax_storage::{Database, IndexJobId, IndexScheduler, JobStatus, SchedulerState};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use segment_support::*;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

const STOP: Duration = Duration::from_secs(10);
/// Most barrier arrivals a test walks through before giving up.
const MOST_ARRIVALS: u64 = 40;

/// Three labels of three small ints each, an index on each: the first `finished` built, the rest
/// left to build. Returns the jobs in catalog order.
fn store(tag: &str, finished: usize) -> (OwnedTemporaryDatabase<Arc<Database>>, Vec<IndexJobId>) {
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
    let mut jobs = Vec::new();
    let owned = OwnedTemporaryDatabase::create(&authority, |path| {
        let db = Database::create(path)?;
        for label in 1..=3 {
            for i in 0..3i64 {
                db.create_node(
                    vec![LabelId(label)],
                    BTreeMap::from([(PROP, Value::Int(i))]),
                )?;
            }
            jobs.push(db.create_index(LabelId(label), PROP)?);
        }
        for job in &jobs[..finished] {
            finish(&db, *job);
        }
        Ok::<_, grax_storage::StorageError>(Arc::new(db))
    })
    .unwrap();
    // One row per batch, so a sweep over the three rows parks three times.
    owned.handle().set_due_batch_capacity_for_test(1);
    owned.handle().arm_batch_gate_for_test();
    (owned, jobs)
}

/// If a test fails while the scheduler is parked between batches, stops it and frees it.
struct Park<'a>(&'a IndexScheduler, Arc<Database>);

impl Drop for Park<'_> {
    fn drop(&mut self) {
        if std::thread::panicking() {
            self.0.begin_shutdown();
        }
        self.1.release_batch_gate_for_test();
    }
}

/// Waits for the scheduler to park for the `n`th time.
fn parked_at(db: &Database, n: u64) {
    assert!(
        wait_until_within(STOP, || db.batch_gate_arrivals_for_test() >= n),
        "the scheduler did not park {n} times"
    );
}

/// Lets the scheduler past the `n`th park.
fn pass(db: &Database, n: u64) {
    parked_at(db, n);
    db.pass_batch_gate_for_test();
}

/// Every persisted row but the store's own identity, which differs between two stores.
fn persisted(db: &Database) -> StoreRows {
    let mut rows = db.store_rows_for_test().unwrap();
    for (_, family) in rows.iter_mut() {
        family.retain(|(key, _)| key != b"uuid");
    }
    rows
}

/// Lets the scheduler past the `n`th park once the completed wake is `completed` at that park, so a
/// wake completed part way through a sweep shows.
fn pass_expecting(s: &IndexScheduler, db: &Database, n: u64, completed: u64) {
    parked_at(db, n);
    assert_eq!(s.completed_post_commit_wake(), completed, "at park {n}");
    db.pass_batch_gate_for_test();
}

fn status(db: &Database, job: IndexJobId) -> Option<JobStatus> {
    let record = db.snapshot_read().unwrap().index_job(job.get()).unwrap();
    record.map(|r| r.status)
}

fn stop(s: &IndexScheduler, db: &Database) {
    s.begin_shutdown();
    db.release_batch_gate_for_test();
    s.join().unwrap();
}

/// Sweep one of an idle store, with `wake` delivered while it is parked before its second batch;
/// returns once the scheduler has parked at the first batch of the sweep that follows it.
fn idle_sweep_with_a_wake_during_it(s: &IndexScheduler, db: &Database, wake: u64) {
    pass_expecting(s, db, 1, 0);
    parked_at(db, 2);
    s.deliver_post_commit_wake_for_test(wake);
    pass_expecting(s, db, 2, 0);
    pass_expecting(s, db, 3, 0);
    assert!(wait_until_within(STOP, || s.idle_waits() == 1));
    parked_at(db, 4);
}

#[test]
fn a_wake_delivered_during_a_sweep_is_completed_only_by_a_later_sweep() {
    let (owned, _) = store("db-sweep-wake", 3);
    let db = owned.handle();
    let before = db.store_rows_for_test().unwrap();
    let s = IndexScheduler::spawn_with_config(db.clone(), parked()).unwrap();
    let _park = Park(&s, db.clone());

    // Wake 7 arrives during the first sweep, which completes nothing; the second sweep sees it.
    idle_sweep_with_a_wake_during_it(&s, db, 7);
    assert_eq!((s.completed_post_commit_wake(), s.idle_waits()), (0, 1));
    // Wake 9 arrives during the second sweep: that sweep completes the wake it saw, not this one.
    pass_expecting(&s, db, 4, 0);
    parked_at(db, 5);
    s.deliver_post_commit_wake_for_test(9);
    pass_expecting(&s, db, 5, 0);
    pass_expecting(&s, db, 6, 0);
    assert!(wait_until_within(STOP, || s.idle_waits() == 2));
    assert_eq!(s.completed_post_commit_wake(), 7);
    // The third sweep began after both wakes and, finding nothing, completes the later one.
    parked_at(db, 7);
    assert_eq!((s.completed_post_commit_wake(), s.idle_waits()), (7, 2));
    pass_expecting(&s, db, 7, 7);
    pass_expecting(&s, db, 8, 7);
    pass_expecting(&s, db, 9, 7);
    assert!(wait_until_within(STOP, || s.idle_waits() == 3));
    assert_eq!(s.completed_post_commit_wake(), 9);
    assert_eq!(s.consecutive_failures(), 0);
    assert_eq!(db.batch_gate_arrivals_for_test(), 9);
    assert_eq!(db.store_rows_for_test().unwrap(), before);
    stop(&s, db);
}

#[test]
fn a_sweep_stopped_part_way_completes_nothing() {
    let (owned, _) = store("db-sweep-stop", 3);
    let db = owned.handle();
    let s = IndexScheduler::spawn_with_config(db.clone(), parked()).unwrap();
    let _park = Park(&s, db.clone());

    idle_sweep_with_a_wake_during_it(&s, db, 9);
    // The second sweep saw the wake; stop it after its first batch.
    pass(db, 4);
    parked_at(db, 5);
    stop(&s, db);
    assert_eq!(s.completed_post_commit_wake(), 0);
    assert_eq!(s.idle_waits(), 1);
    assert_eq!(s.consecutive_failures(), 0);
}

/// A refused sweep over two built indexes and a build, wake 7 delivered during it; returns with the
/// scheduler parked at the first batch of the next sweep, which sees it.
fn first_refused_sweep(s: &IndexScheduler, db: &Database) {
    pass(db, 1);
    parked_at(db, 2);
    s.deliver_post_commit_wake_for_test(7);
    pass(db, 2);
    pass(db, 3);
    assert!(wait_until_within(STOP, || s.consecutive_failures() == 1));
    // The refusal let the wake that arrived during the sweep start the next one, which sees it.
    parked_at(db, 4);
}

#[test]
fn a_sweep_stopped_part_way_leaves_an_earlier_failure_counted() {
    let (owned, _) = store("db-sweep-stop-failed", 2);
    let db = owned.handle();
    db.refuse_next_maintenance_admission_for_test();
    let s = IndexScheduler::spawn_with_config(db.clone(), parked()).unwrap();
    let _park = Park(&s, db.clone());

    first_refused_sweep(&s, db);
    // The refused tick left one failure; the sweep that follows is stopped after its first batch.
    pass(db, 4);
    parked_at(db, 5);
    stop(&s, db);
    assert_eq!(s.consecutive_failures(), 1);
    assert_eq!((s.idle_waits(), s.completed_post_commit_wake()), (0, 0));
}

#[test]
fn refused_and_progressing_sweeps_complete_nothing_and_an_idle_one_completes_the_wake() {
    let (owned, jobs) = store("db-sweep-refused", 2);
    let db = owned.handle();
    let before = db.store_rows_for_test().unwrap();
    assert_eq!(status(db, jobs[2]), Some(JobStatus::Building));
    // The first two batches hold built indexes, the last the build that is refused.
    db.refuse_next_maintenance_admission_for_test();
    let s = IndexScheduler::spawn_with_config(db.clone(), parked()).unwrap();
    let _park = Park(&s, db.clone());

    first_refused_sweep(&s, db);
    db.refuse_next_maintenance_admission_for_test();
    for n in 4..=6 {
        pass(db, n);
    }
    assert!(wait_until_within(STOP, || s.consecutive_failures() == 2));
    assert_eq!((s.idle_waits(), s.completed_post_commit_wake()), (0, 0));
    assert_eq!(db.store_rows_for_test().unwrap(), before);
    assert_eq!(status(db, jobs[2]), Some(JobStatus::Building));

    // Nothing is refused now. Each sweep is noted as it begins: the job's status, the segments
    // started and the wake completed so far.
    s.wake();
    let mut begun = Vec::new();
    let mut first = 7;
    while s.idle_waits() == 0 {
        assert!(first < MOST_ARRIVALS, "the scheduler never went idle");
        parked_at(db, first);
        begun.push((
            status(db, jobs[2]),
            s.segments_started(),
            s.completed_post_commit_wake(),
        ));
        for n in first..first + 3 {
            pass(db, n);
        }
        first += 3;
        assert!(wait_until_within(STOP, || {
            db.batch_gate_arrivals_for_test() >= first || s.idle_waits() == 1
        }));
    }
    let attempts = begun[0].1;
    // The first sweep started a segment and finished the build, yet completed nothing; the one after
    // it began with the build done, started no segment and completed the wake.
    assert_eq!(begun[0], (Some(JobStatus::Building), attempts, 0));
    assert!(begun.len() >= 2);
    let (last_status, last_segments, _) = begun[begun.len() - 1];
    assert_eq!(last_status, Some(JobStatus::Online));
    assert!(last_segments > attempts);
    assert!(begun.iter().all(|&(_, _, completed)| completed == 0));
    assert_eq!(s.segments_started(), last_segments);
    assert_eq!(s.completed_post_commit_wake(), 7);
    assert_eq!(s.consecutive_failures(), 0);
    let (twin, twin_jobs) = store("db-sweep-twin", 3);
    assert_eq!(status(twin.handle(), twin_jobs[2]), Some(JobStatus::Online));
    assert_eq!(persisted(db), persisted(twin.handle()));
    stop(&s, db);
}

#[test]
fn a_sweep_cancelled_while_queued_for_the_write_lane_completes_nothing() {
    let (owned, jobs) = store("db-sweep-cancel", 2);
    let db = owned.handle();
    let before = db.store_rows_for_test().unwrap();
    db.refuse_next_maintenance_admission_for_test();
    let s = IndexScheduler::spawn_with_config(db.clone(), parked()).unwrap();
    let _park = Park(&s, db.clone());

    first_refused_sweep(&s, db);
    // The sweep that saw wake 7 meets a foreground writer on the way to its build and queues.
    let held = db.begin_write().unwrap();
    for n in 4..=6 {
        pass(db, n);
    }
    assert!(wait_until_within(STOP, || db.write_waiter_count() == 1));
    s.begin_shutdown();
    // Cancelled while queued: the worker leaves with the lane still held elsewhere, and a failure
    // to shows here, not as a join that never returns.
    assert!(wait_until_within(STOP, || s.state() == SchedulerState::Stopped));
    s.join().unwrap();
    assert_eq!(db.write_waiter_count(), 0);
    drop(held);
    assert_eq!(s.completed_post_commit_wake(), 0);
    assert_eq!((s.idle_waits(), s.consecutive_failures()), (0, 1));
    assert_eq!(db.store_rows_for_test().unwrap(), before);
    assert_eq!(status(db, jobs[2]), Some(JobStatus::Building));
}
