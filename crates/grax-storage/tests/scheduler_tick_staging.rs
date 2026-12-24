//! The scheduler reserves each discovery batch from the governor before allocating it, holds it
//! only while the batch is consumed, and releases it before the next batch and when the tick ends,
//! however it ends. The worker is read from outside: blocked in a segment at the in-segment
//! barrier, the governor's `JobStaging` figure is the scheduler's own reservation plus the batch,
//! or plus the ids reclamation returned, which it holds in the same way while it runs their
//! cleanups.
#![cfg(unix)]

mod bounded_support;
mod segment_support;

use bounded_support::{run_within, Scheduler};
use grax_core::{LabelId, MemoryOwner, Reservation, Value};
use grax_storage::{
    Database, Generation, IndexId, IndexJobId, IndexReadProduct, IndexScheduler, JobKind,
    JobStatus, SchedulerState, StorageError, WriteLimits,
};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use segment_support::*;
use std::sync::Arc;
use std::time::Duration;

const STOP: Duration = Duration::from_secs(10);
/// The scheduler's own reservation, taken at spawn.
const SPAWN_BYTES: usize = 4096;
/// One due job in a batch.
const JOB_BYTES: usize = 4;
/// What a maintenance writer reserves to queue for the lane.
const WAITER_BYTES: usize = 256;

fn staged(db: &Database) -> usize {
    db.governor().in_use_by(MemoryOwner::JobStaging)
}

/// Leaves exactly `room` bytes free beyond what the scheduler will take at spawn.
fn squeeze(db: &Database, room: usize) -> Reservation {
    let gov = db.governor();
    let held = gov
        .try_reserve(
            MemoryOwner::Query,
            gov.cap() - gov.in_use() - SPAWN_BYTES - room,
        )
        .unwrap();
    assert_eq!(gov.cap() - gov.in_use(), SPAWN_BYTES + room);
    held
}

/// Opens the barrier when dropped, so a failed assertion never leaves a worker blocked for a join.
struct Open(Arc<Database>);

impl Drop for Open {
    fn drop(&mut self) {
        self.0.release_segment_gate_for_test();
    }
}

/// Runs a scheduler whose segments block at the barrier; one job per batch. The guard is declared
/// after the scheduler, so it opens the barrier first on every exit path.
fn blocked(db: &Arc<Database>) -> (IndexScheduler, Open) {
    db.set_due_batch_capacity_for_test(1);
    db.arm_segment_gate_for_test();
    let s = IndexScheduler::spawn_with_config(db.clone(), parked()).unwrap();
    (s, Open(db.clone()))
}

fn arrivals(db: &Database, n: u64) -> bool {
    wait_until_within(STOP, || db.segment_gate_arrivals_for_test() >= n)
}

fn idle(s: &IndexScheduler) -> bool {
    wait_until_within(STOP, || s.idle_waits() >= 1)
}

fn stop(s: &IndexScheduler, db: &Database) {
    db.release_segment_gate_for_test();
    s.begin_shutdown();
    s.join().unwrap();
    assert_eq!(staged(db), 0);
}

/// [`blocked`] with a scheduler that cannot hang the test.
fn blocked_within(db: &Arc<Database>) -> (Scheduler, Open) {
    db.set_due_batch_capacity_for_test(1);
    db.arm_segment_gate_for_test();
    let s = Scheduler::spawn(db, parked());
    (s, Open(db.clone()))
}

/// [`stop`] for such a scheduler.
fn stop_within(mut s: Scheduler, db: &Database) {
    db.release_segment_gate_for_test();
    s.stop();
    assert_eq!(staged(db), 0);
}

/// A reservation the test holds for the scheduler's own to stand beside.
fn reserve(db: &Database, bytes: usize) -> Reservation {
    let held = db.governor().try_reserve(MemoryOwner::JobStaging, bytes);
    held.unwrap()
}

fn status(db: &Database, job: IndexJobId) -> Option<JobStatus> {
    let record = db.snapshot_read().unwrap().index_job(job.get()).unwrap();
    record.map(|r| r.status)
}

/// Both jobs of a pair are as `expected`.
fn pair_status(p: &Pair, expected: JobStatus) {
    let db = p.owned.handle();
    assert_eq!(status(db, p.big), Some(expected));
    assert_eq!(status(db, p.small), Some(expected));
}

/// The statuses of every cleanup job for a generation.
fn cleanups(db: &Database, index: u32, generation: u32) -> Vec<JobStatus> {
    let read = db.snapshot_read().unwrap();
    let mut found = Vec::new();
    for id in 1..=64 {
        if let Some(record) = read.index_job(id).unwrap() {
            if (record.index_id.get(), record.generation.get()) == (index, generation)
                && record.kind == JobKind::Drop
            {
                found.push(record.status);
            }
        }
    }
    found
}

fn finished_rows(p: &Pair) -> StoreRows {
    finish(p.owned.handle(), p.big);
    finish(p.owned.handle(), p.small);
    p.owned.handle().store_rows_for_test().unwrap()
}

#[test]
fn a_batch_is_held_while_consumed_and_released_between_batches_and_at_the_end() {
    let reference = finished_rows(&pair("ts-ref", WriteLimits::default(), Kind::Backfill));
    let p = pair("ts-held", WriteLimits::default(), Kind::Backfill);
    let db = p.owned.handle();
    let (s, _open) = blocked(db);
    assert!(arrivals(db, 1));
    assert_eq!(staged(db), SPAWN_BYTES + JOB_BYTES, "first batch held");
    db.pass_segment_gate_for_test();
    // The second job's batch replaced the first rather than joining it.
    assert!(arrivals(db, 2));
    assert_eq!(staged(db), SPAWN_BYTES + JOB_BYTES, "one batch at a time");
    db.pass_segment_gate_for_test();
    assert!(idle(&s));
    assert_eq!(staged(db), SPAWN_BYTES, "released at the end of the tick");
    stop(&s, db);
    assert_rows_match(&db.store_rows_for_test().unwrap(), &reference, "batches");
}

#[test]
fn the_batch_boundary_is_exact_and_a_refusal_leaves_nothing_held() {
    // Room for one job's batch and the three nodes its segment stages, and one byte short of the
    // batch alone.
    for (room, refused) in [(JOB_BYTES + 24, false), (JOB_BYTES - 1, true)] {
        let p = pair("ts-boundary", WriteLimits::default(), Kind::Backfill);
        let db = p.owned.handle();
        let _squeeze = squeeze(db, room);
        let before = (db.store_rows_for_test().unwrap(), db.commit_seq().unwrap());
        let (s, _open) = blocked(db);
        if refused {
            assert!(wait_until_within(STOP, || s.consecutive_failures() == 1));
            assert_eq!((s.segments_started(), s.idle_waits()), (0, 0));
            // The scheduler stays alive and holds nothing but its own reservation.
            assert_eq!(s.state(), SchedulerState::Running);
            assert_eq!(staged(db), SPAWN_BYTES);
            pair_status(&p, JobStatus::Building);
            assert_eq!(
                (db.store_rows_for_test().unwrap(), db.commit_seq().unwrap()),
                before
            );
        } else {
            assert!(arrivals(db, 1));
            assert_eq!(staged(db), SPAWN_BYTES + JOB_BYTES);
            db.release_segment_gate_for_test();
            assert!(idle(&s));
            assert_eq!(s.consecutive_failures(), 0);
            assert_eq!(staged(db), SPAWN_BYTES);
            pair_status(&p, JobStatus::Online);
        }
        stop(&s, db);
    }
}

#[test]
fn shutdown_while_a_batch_is_consumed_collects_no_further_batch() {
    let p = pair("ts-shutdown", WriteLimits::default(), Kind::Backfill);
    let db = p.owned.handle();
    let (s, _open) = blocked(db);
    assert!(arrivals(db, 1));
    assert_eq!(db.due_batches_for_test(), 1);
    s.begin_shutdown();
    db.release_segment_gate_for_test();
    s.join().unwrap();
    assert_eq!(db.due_batches_for_test(), 1, "no batch after the request");
    assert_eq!(staged(db), 0);
}

#[test]
fn reclaimed_ids_are_consumed_before_any_batch_is_reserved_and_a_batch_follows() {
    let fx = fixture(
        "ts-reclaim",
        WriteLimits::default(),
        vec![None],
        Kind::Backfill,
    );
    let db = fx.db();
    let bad = std::collections::BTreeMap::from([(PROP, Value::Map(Default::default()))]);
    db.create_node(vec![LabelId(3)], bad).unwrap();
    let failed = db.create_index(LabelId(3), PROP).unwrap();
    run_within(db, failed, 100, 1);
    let (s, _open) = blocked_within(db);
    // The first segment is the cleanup the reclamation spawned, run before discovery began, its id
    // still held.
    assert!(arrivals(db, 1));
    assert_eq!(
        (staged(db), db.due_batches_for_test()),
        (SPAWN_BYTES + JOB_BYTES, 0)
    );
    db.pass_segment_gate_for_test();
    // The job still pending follows, under a batch of its own.
    assert!(arrivals(db, 2));
    assert_eq!(staged(db), SPAWN_BYTES + JOB_BYTES);
    db.pass_segment_gate_for_test();
    assert!(idle(&s));
    assert_eq!(staged(db), SPAWN_BYTES);
    stop_within(s, db);
}

#[test]
fn a_tight_governor_is_met_with_smaller_batches_and_exact_headroom_decides() {
    // Two one-node builds: a batch of both leaves too little for either node list, a batch of one
    // leaves just enough (four for the batch, eight for the node). One byte less is a real refusal.
    // Resizing is itself a refusal the tick reports, so the jobs finish inside a failed tick and
    // the next, all-success tick resets the count.
    let reference = finished_rows(&small_pair("ts-adapt-ref", 1));
    for (room, done) in [(12, true), (11, false)] {
        let p = small_pair("ts-adapt", 1);
        let db = p.owned.handle();
        let _squeeze = squeeze(db, room);
        let before = db.store_rows_for_test().unwrap();
        let s = IndexScheduler::spawn_with_config(db.clone(), parked()).unwrap();
        assert!(wait_until_within(STOP, || s.consecutive_failures() == 1));
        assert_eq!(s.idle_waits(), 0);
        // The refused tick has ended: it holds only the scheduler's own reservation, which is alive.
        assert_eq!(
            (staged(db), s.state()),
            (SPAWN_BYTES, SchedulerState::Running)
        );
        if done {
            assert_rows_match(&db.store_rows_for_test().unwrap(), &reference, "adapted");
            pair_status(&p, JobStatus::Online);
            s.wake();
            assert!(wait_until_within(STOP, || s.consecutive_failures() == 0));
            assert!(idle(&s));
        } else {
            assert_eq!(db.store_rows_for_test().unwrap(), before);
            pair_status(&p, JobStatus::Building);
        }
        s.begin_shutdown();
        s.join().unwrap();
    }
}

#[test]
fn jobs_that_stage_nothing_need_one_ids_room_when_batches_do_not_overlap() {
    // Two jobs that stage nothing, and room for exactly one id beside the scheduler: batches of one
    // that never overlap finish both with no refusal at all. The production size does not fit two
    // ids, so it is halved to one inside a refused tick, which finishes both and is followed by a
    // tick that resets the count.
    for capacity in [1, 0] {
        let p = small_pair("ts-empty", 0);
        let db = p.owned.handle();
        db.set_due_batch_capacity_for_test(capacity);
        let _squeeze = squeeze(db, JOB_BYTES);
        let s = IndexScheduler::spawn_with_config(db.clone(), parked()).unwrap();
        if capacity == 1 {
            assert!(idle(&s));
            assert_eq!(s.consecutive_failures(), 0);
        } else {
            assert!(wait_until_within(STOP, || s.consecutive_failures() == 1));
            assert_eq!(s.idle_waits(), 0);
            pair_status(&p, JobStatus::Online);
            s.wake();
            assert!(wait_until_within(STOP, || s.consecutive_failures() == 0));
            assert!(idle(&s));
        }
        pair_status(&p, JobStatus::Online);
        s.begin_shutdown();
        s.join().unwrap();
        assert_eq!(staged(db), 0);
    }
}

#[test]
fn a_refused_reclaimed_job_does_not_stop_the_next_one_with_no_room_for_a_batch() {
    // Two failed builds are reclaimed: the first has entries its cleanup cannot stage in three
    // bytes, the second has none. The reclaimed ids are not a batch, so the first is only refused
    // and the second still completes, though not even one id's batch fits beside them.
    let fx = fixture("ts-two", WriteLimits::default(), vec![None], Kind::Backfill);
    let db = fx.db();
    // The fixture's one node: a segment that takes it and, at most, one that finds nothing left.
    run_within(db, fx.job, 100, 2);
    let bad = || std::collections::BTreeMap::from([(PROP, Value::Map(Default::default()))]);
    for i in 0..3 {
        let long = Value::Str(format!("{i}{}", "k".repeat(2000)));
        db.create_node(
            vec![LabelId(3)],
            std::collections::BTreeMap::from([(PROP, long)]),
        )
        .unwrap();
    }
    db.create_node(vec![LabelId(3)], bad()).unwrap();
    db.create_node(vec![LabelId(4)], bad()).unwrap();
    let mut generations = Vec::new();
    for label in [3, 4] {
        let job = db.create_index(LabelId(label), PROP).unwrap();
        // Label 3 has three good nodes and the bad one, a segment each; label 4 the bad one only.
        run_within(db, job, 1, 4);
        let record = db.snapshot_read().unwrap().index_job(job.get()).unwrap();
        let record = record.unwrap();
        assert_eq!(record.status, JobStatus::Failed);
        generations.push((record.index_id.get(), record.generation.get()));
    }
    let entries = |(index, generation): (u32, u32)| {
        let read = db.snapshot_read().unwrap();
        read.index_entry_count(index, generation).unwrap()
    };
    let catalog = |(index, generation): (u32, u32)| {
        let read = db.snapshot_read().unwrap();
        read.index_catalog(index, generation).unwrap()
    };
    let (first, second) = (generations[0], generations[1]);
    assert_eq!(entries(first), 3);
    // Squeezed once reclamation has returned, at the first cleanup, before it stages anything.
    let (mut s, _open) = blocked_within(db);
    assert!(arrivals(db, 1));
    let gov = db.governor();
    let squeezed = gov
        .try_reserve(MemoryOwner::Query, gov.cap() - gov.in_use() - 3)
        .unwrap();
    assert_eq!(
        (staged(db), db.due_batches_for_test()),
        (SPAWN_BYTES + 2 * JOB_BYTES, 0)
    );
    // Only the refused one goes on: the second runs straight after it, both ids still held.
    db.pass_segment_gate_for_test();
    assert!(arrivals(db, 2));
    assert_eq!(
        (
            staged(db),
            db.due_batches_for_test(),
            gov.cap() - gov.in_use()
        ),
        (SPAWN_BYTES + 2 * JOB_BYTES, 0, 3)
    );
    db.release_segment_gate_for_test();
    assert!(wait_until_within(STOP, || s.consecutive_failures() == 1));
    assert_eq!(cleanups(db, first.0, first.1), vec![JobStatus::Dropping]);
    assert_eq!(cleanups(db, second.0, second.1), vec![JobStatus::Removed]);
    assert_eq!((entries(first), catalog(second)), (3, None));
    assert_eq!(staged(db), SPAWN_BYTES);
    // With room again the refused cleanup finishes in the next tick, which resets the count.
    drop(squeezed);
    s.wake();
    assert!(wait_until_within(STOP, || s.consecutive_failures() == 0));
    assert!(idle(&s));
    assert_eq!(cleanups(db, first.0, first.1), vec![JobStatus::Removed]);
    assert_eq!((entries(first), catalog(first)), (0, None));
    s.stop();
}

/// Two failed two-entry generations, reclaimed to cleanup jobs.
fn two_cleanups(tag: &str) -> (OwnedTemporaryDatabase<Arc<Database>>, [IndexJobId; 2]) {
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
    let mut jobs = Vec::new();
    let owned = OwnedTemporaryDatabase::create(&authority, |path| {
        let db = Database::create(path)?;
        for label in [1, 2] {
            for value in [
                Value::Bool(true),
                Value::Bool(false),
                Value::Str("x".repeat(2048)),
            ] {
                let props = std::collections::BTreeMap::from([(PROP, value)]);
                db.create_node(vec![LabelId(label)], props)?;
            }
            let build = db.create_index(LabelId(label), PROP)?;
            finish(&db, build);
        }
        jobs = db.reclaim_failed_generations()?;
        // Only progress rows keep the retained error: it is made long enough that one key with
        // them outweighs both keys, each written with its value's count, and the closing rows.
        for index in [0, 1] {
            let view = db.snapshot_read()?;
            let mut row = view
                .index_catalog(index, 0)?
                .expect("a failed generation's row");
            drop(view);
            row.error = row.error.map(|error| error + &" ".repeat(64));
            let write = db.begin_write()?;
            write.set_index_catalog(IndexId(index), Generation(0), &row)?;
            write.commit()?;
        }
        db.arm_segment_log_for_test(8);
        Ok::<_, StorageError>(Arc::new(db))
    })
    .unwrap();
    (owned, jobs.try_into().unwrap())
}

#[test]
fn a_held_batch_that_pushes_a_cleanup_over_the_write_limit_is_shrunk_until_both_finish() {
    // The write limit affords a whole generation's cleanup but not a progress commit after one of its
    // two keys. With room for both keys and one id, holding two ids leaves room for one key.
    let (twin, twin_jobs) = two_cleanups("ts-wl-ref");
    let mut whole = (0, 0);
    for job in twin_jobs {
        finish(twin.handle(), job);
    }
    for cost in twin.handle().take_segment_log_for_test().unwrap() {
        whole = (whole.0.max(cost.0), whole.1.max(cost.1));
    }
    let (mut owned, jobs) = two_cleanups("ts-wl");
    reopen_with(&mut owned, limits(whole.0, whole.1));
    let db = owned.handle();
    let keys: Vec<usize> = family(&db.store_rows_for_test().unwrap(), "prop_index")
        .iter()
        .map(|(key, _)| key.len() + size_of::<Vec<u8>>())
        .collect();
    assert_eq!(keys.len(), 4);
    assert!(keys.iter().all(|k| *k == keys[0]));
    let room = 2 * keys[0] + JOB_BYTES;

    // Premise: beside two held ids the first cleanup is over the write limit, and nothing changes.
    let (squeezed, ids) = (
        squeeze(db, room),
        [reserve(db, 2 * JOB_BYTES), reserve(db, SPAWN_BYTES)],
    );
    let (before, seq) = (db.store_rows_for_test().unwrap(), db.commit_seq().unwrap());
    let token = grax_core::CancellationToken::new();
    let result = db.run_sized_index_job_segment_for_test(jobs[0], 512, &token);
    assert!(
        matches!(result, Err(StorageError::WriteTooLarge { .. })),
        "{result:?}"
    );
    assert_eq!(
        (db.store_rows_for_test().unwrap(), db.commit_seq().unwrap()),
        (before, seq)
    );
    drop(ids);

    let s = IndexScheduler::spawn_with_config(db.clone(), parked()).unwrap();
    assert!(wait_until_within(STOP, || s.consecutive_failures() == 1));
    assert_eq!(s.idle_waits(), 0);
    // Both finished inside the refused tick, under the same limits and room.
    for job in jobs {
        assert_eq!(status(db, job), Some(JobStatus::Removed));
    }
    assert!(family(&db.store_rows_for_test().unwrap(), "prop_index").is_empty());
    assert_eq!(staged(db), SPAWN_BYTES);
    s.wake();
    assert!(wait_until_within(STOP, || s.consecutive_failures() == 0));
    assert!(idle(&s));
    s.begin_shutdown();
    s.join().unwrap();
    drop(squeezed);
}

#[test]
fn a_held_batch_does_not_starve_writer_admission_at_the_exact_boundary() {
    // The scheduler's queueing charge is 256 bytes. With a foreground writer on the lane, 260 bytes
    // free leave 256 beside one id but 252 beside two: shrinking lets it queue. One byte less is a
    // refusal at one id, left as it is.
    for (free, queues) in [
        (WAITER_BYTES + JOB_BYTES, true),
        (WAITER_BYTES + JOB_BYTES - 1, false),
    ] {
        let p = small_pair("ts-admit", 0);
        let db = p.owned.handle();
        let held = db.begin_write().unwrap();
        let _squeeze = squeeze(db, free);
        let s = IndexScheduler::spawn_with_config(db.clone(), parked()).unwrap();
        // Rebound after the scheduler so the lane is released first on every exit path.
        let held = held;
        if queues {
            assert!(wait_until_within(STOP, || db.write_waiter_count() == 1));
            drop(held);
            assert!(wait_until_within(STOP, || s.consecutive_failures() == 1));
            pair_status(&p, JobStatus::Online);
        } else {
            assert!(wait_until_within(STOP, || s.consecutive_failures() == 1));
            assert_eq!(db.write_waiter_count(), 0);
            pair_status(&p, JobStatus::Building);
            drop(held);
        }
        assert_eq!(db.write_waiter_count(), 0);
        s.begin_shutdown();
        s.join().unwrap();
    }
}
