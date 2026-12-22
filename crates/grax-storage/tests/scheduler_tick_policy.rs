//! A scheduler tick that meets a resource refusal (a write limit or the governor) notes it and goes
//! on with the other jobs and with pruning; the tick counts one failed tick, backs off, and never
//! reports the wake it observed as complete.
#![cfg(unix)]

mod bounded_support;
mod segment_support;

use bounded_support::{run_within, Scheduler};
use grax_core::{CancellationToken, LabelId, MemoryOwner, Reservation, Value};
use grax_storage::{
    CatalogRow, Database, IndexJobId, IndexReadProduct, IndexScheduler, IndexState, JobKind,
    JobRecord, JobStatus, SchedulerConfig, StorageError, WriteLimits,
};
use segment_support::*;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

const STOP: Duration = Duration::from_secs(10);
/// The scheduler's own reservation, taken at spawn.
const SPAWN_BYTES: usize = 4096;
/// One due job in a discovery batch.
const JOB_BYTES: usize = 4;

fn spawn(db: &Arc<Database>, config: SchedulerConfig) -> IndexScheduler {
    IndexScheduler::spawn_with_config(db.clone(), config).unwrap()
}

fn rows(db: &Database) -> StoreRows {
    db.store_rows_for_test().unwrap()
}

fn failures(s: &IndexScheduler, n: u64) -> bool {
    wait_until_within(STOP, || s.consecutive_failures() == n)
}

/// Ticks that only refused: after each of `n`, with no wake yet given, `check` holds, and there is no
/// idle wait and no completed wake. From the second tick on, a wake was noted before the tick that
/// refused, so publishing it would show.
fn refused_ticks(s: &IndexScheduler, n: u64, check: &dyn Fn()) {
    for tick in 1..=n {
        assert!(failures(s, tick), "no refused tick {tick}");
        check();
        assert_eq!((s.idle_waits(), s.completed_post_commit_wake()), (0, 0));
        if tick < n {
            s.note_post_commit_wake_for_test(7);
            s.wake();
        }
    }
}

/// The error a segment of `job` meets now, with nothing changed by it.
fn met(db: &Database, job: IndexJobId) -> StorageError {
    let token = CancellationToken::new();
    let (before, seq) = (rows(db), db.commit_seq().unwrap());
    let error = db
        .run_sized_index_job_segment_for_test(job, 512, &token)
        .unwrap_err();
    assert_eq!((rows(db), db.commit_seq().unwrap()), (before, seq));
    error
}

/// The rows of a store where only `small` has been driven to its end, under the same limits.
fn small_done(tag: &str, limits: WriteLimits, kind: Kind) -> StoreRows {
    let p = pair(tag, limits, kind);
    finish(p.owned.handle(), p.small);
    rows(p.owned.handle())
}

/// All but `free` bytes of the governor taken, as they will be once the scheduler has taken its own
/// at spawn. The second reservation stands in for that one, so probes made before the spawn see the
/// same room; drop it just before spawning.
fn squeeze(db: &Database, free: usize) -> (Reservation, Reservation) {
    let gov = db.governor();
    let held = gov
        .try_reserve(
            MemoryOwner::Query,
            gov.cap() - gov.in_use() - SPAWN_BYTES - free,
        )
        .unwrap();
    let stand_in = gov
        .try_reserve(MemoryOwner::JobStaging, SPAWN_BYTES)
        .unwrap();
    assert_eq!(gov.cap() - gov.in_use(), free);
    (held, stand_in)
}

fn status(db: &Database, job: IndexJobId) -> Option<JobStatus> {
    let record = db.snapshot_read().unwrap().index_job(job.get()).unwrap();
    record.map(|r| r.status)
}

/// The complete persisted job record and the exact catalog row of a generation, by its ids.
fn persisted(
    db: &Database,
    job: IndexJobId,
    index: u32,
    generation: u32,
) -> (Option<JobRecord>, Option<CatalogRow>) {
    let read = db.snapshot_read().unwrap();
    (
        read.index_job(job.get()).unwrap(),
        read.index_catalog(index, generation).unwrap(),
    )
}

/// Once reclaimed and cleaned up, a generation has no catalog row and exactly one cleanup job
/// for it, finished as `Removed`.
fn assert_cleaned_up(db: &Database, index: u32, generation: u32) {
    let read = db.snapshot_read().unwrap();
    assert!(read.index_catalog(index, generation).unwrap().is_none());
    let mut cleanups = Vec::new();
    for id in 1..=64 {
        let Some(record) = read.index_job(id).unwrap() else {
            continue;
        };
        if (record.index_id.get(), record.generation.get()) == (index, generation)
            && record.kind == JobKind::Drop
        {
            cleanups.push(record.status);
        }
    }
    assert_eq!(cleanups, vec![JobStatus::Removed]);
}

/// The catalog row and entry count of the generation `job` built.
fn generation(db: &Database, job: IndexJobId) -> (CatalogRow, u64) {
    let read = db.snapshot_read().unwrap();
    let record = read.index_job(job.get()).unwrap().unwrap();
    let (index, generation) = (record.index_id.get(), record.generation.get());
    let row = read.index_catalog(index, generation).unwrap().unwrap();
    (row, read.index_entry_count(index, generation).unwrap())
}

#[test]
fn a_job_over_the_write_limit_does_not_stop_the_tick_and_resumes_when_the_limit_is_lifted() {
    let tight = || limits(DEFAULT_MUTATIONS, 1500);
    let reference = small_done("tp-limit-ref", tight(), Kind::Backfill);
    let mut p = pair("tp-limit", tight(), Kind::Backfill);
    assert!(matches!(
        met(p.owned.handle(), p.big),
        StorageError::WriteTooLarge { .. }
    ));
    let s = spawn(p.owned.handle(), parked());
    // The job that fits finished in the first tick and the other is as it was, after each refused
    // tick and before any wake.
    refused_ticks(&s, 2, &|| {
        assert_rows_match(&rows(p.owned.handle()), &reference, "limit");
    });
    s.begin_shutdown();
    s.join().unwrap();
    drop(s);
    reopen_with(&mut p.owned, WriteLimits::default());
    let s = spawn(p.owned.handle(), parked());
    assert!(wait_until_within(STOP, || s.idle_waits() >= 1));
    assert_eq!(s.consecutive_failures(), 0);
    let db = p.owned.handle();
    assert_eq!(status(db, p.big), Some(JobStatus::Online));
    assert_eq!(status(db, p.small), Some(JobStatus::Online));
    for job in [p.big, p.small] {
        let (row, entries) = generation(db, job);
        assert_eq!((row.state, entries), (IndexState::Online, 3));
    }
}

#[test]
fn a_job_the_governor_cannot_stage_does_not_stop_the_tick_and_resumes_when_it_can() {
    let reference = small_done("tp-gov-ref", WriteLimits::default(), Kind::Cleanup);
    let p = pair("tp-gov", WriteLimits::default(), Kind::Cleanup);
    let db = p.owned.handle();
    // Room for the small keys, not for the long one.
    let (squeezed, stand_in) = squeeze(db, 300);
    match met(db, p.big) {
        StorageError::Resource(limit) => assert_eq!(limit.owner, MemoryOwner::JobStaging),
        other => panic!("{other:?}"),
    }
    drop(stand_in);
    let s = spawn(db, parked());
    refused_ticks(&s, 2, &|| {
        assert_rows_match(&rows(db), &reference, "governor")
    });
    // Nothing is held beyond the scheduler's own reservation, and it is still alive.
    assert_eq!(
        db.governor().in_use_by(MemoryOwner::JobStaging),
        SPAWN_BYTES
    );
    drop(squeezed);
    s.wake();
    assert!(failures(&s, 0));
    assert!(wait_until_within(STOP, || status(db, p.big) == Some(JobStatus::Removed)));
    assert_eq!(status(db, p.small), Some(JobStatus::Removed));
}

/// A build that fails, leaving a bare `Failed` generation for the tick to retire.
fn failed_generation(db: &Database, label: u32) -> IndexJobId {
    let bad = BTreeMap::from([(PROP, Value::Map(Default::default()))]);
    db.create_node(vec![LabelId(label)], bad).unwrap();
    let job = db.create_index(LabelId(label), PROP).unwrap();
    finish(db, job);
    job
}

#[test]
fn a_refusal_to_queue_for_reclamation_is_tolerated() {
    let fx = fixture(
        "tp-queue",
        WriteLimits::default(),
        vec![None],
        Kind::Backfill,
    );
    let db = fx.db();
    // A build that its one node fails, in one segment.
    let bad = BTreeMap::from([(PROP, Value::Map(Default::default()))]);
    db.create_node(vec![LabelId(3)], bad).unwrap();
    let failed = db.create_index(LabelId(3), PROP).unwrap();
    run_within(db, failed, 100, 1);
    let before = rows(db);
    let record = db.snapshot_read().unwrap().index_job(failed.get()).unwrap();
    let record = record.unwrap();
    let (index, gen) = (record.index_id.get(), record.generation.get());
    let held = db.begin_write().unwrap();
    // Only the discovery batch fits beside the scheduler, so a maintenance acquisition that must
    // queue behind the foreground writer cannot take its waiter charge. The probe runs in a worker the test can walk
    // away from: were it admitted it would wait on the lane the test holds.
    // Besides the batch, the twelve bytes reclamation lists its one generation in, and the 48 a
    // public call holds to report an unknown commit.
    let (squeezed, stand_in) = squeeze(db, JOB_BYTES + 12 + 48);
    let (sender, receiver) = std::sync::mpsc::channel();
    let probe = {
        let db = db.clone();
        std::thread::spawn(move || sender.send(db.reclaim_failed_generations()).unwrap())
    };
    let met = receiver.recv_timeout(STOP);
    if met.is_err() {
        // Admitted: it waits on the lane the test holds. Free it, and give it the chance to
        // finish before anything is torn down.
        drop(held);
        let _ = receiver.recv_timeout(STOP);
        panic!("the probe was admitted and waited for the write lane");
    }
    probe.join().unwrap();
    match met.unwrap() {
        Err(StorageError::Resource(limit)) => {
            assert_eq!(
                (limit.owner, limit.requested),
                (MemoryOwner::WriteWaiter, 256)
            );
        }
        other => panic!("{other:?}"),
    }
    assert_eq!(rows(db), before);
    drop(stand_in);
    // The scheduler takes no report, so take those bytes back before it starts.
    let _report = db.governor().try_reserve(MemoryOwner::Query, 48).unwrap();
    let s = Scheduler::spawn(db, parked());
    // Rebound after the scheduler so the lane is released first on every exit path.
    let held = held;
    refused_ticks(&s, 2, &|| assert_eq!(rows(db), before));
    assert_eq!((db.write_waiter_count(), s.segments_started()), (0, 2));
    drop(held);
    assert_eq!(rows(db), before);
    assert_eq!(status(db, failed), Some(JobStatus::Failed));
    // With the lane free and the squeeze lifted the generation is reclaimed.
    drop(squeezed);
    s.wake();
    assert!(failures(&s, 0));
    assert!(wait_until_within(STOP, || s.idle_waits() >= 1));
    assert_cleaned_up(db, index, gen);
    assert_eq!(fx.status(), Some(JobStatus::Online));
}

#[test]
fn an_injected_refusal_of_reclamation_leaves_the_other_jobs_and_pruning_to_run() {
    let history = WriteLimits {
        max_index_job_history: 1,
        ..WriteLimits::default()
    };
    let p = pair("tp-reclaim", history, Kind::Backfill);
    let db = p.owned.handle();
    let failed = failed_generation(db, 3);
    let record = db
        .snapshot_read()
        .unwrap()
        .index_job(failed.get())
        .unwrap()
        .unwrap();
    let (index, gen) = (record.index_id.get(), record.generation.get());
    let before = persisted(db, failed, index, gen);
    assert_eq!(record.status, JobStatus::Failed);
    assert_eq!(before.1.as_ref().unwrap().state, IndexState::Failed);
    db.refuse_next_maintenance_admission_for_test();
    let s = spawn(db, parked());
    assert!(failures(&s, 1));
    assert_eq!((s.idle_waits(), s.completed_post_commit_wake()), (0, 0));
    // The jobs that fit ran to their ends with every entry in place, and the oldest terminal rows
    // were pruned down to the history bound.
    let read = db.snapshot_read().unwrap();
    for (label, job) in [(1, p.big), (2, p.small)] {
        let (index, generation) = read.index_definition(label, PROP.get()).unwrap().unwrap();
        let row = read.index_catalog(index.get(), generation.get()).unwrap();
        assert_eq!(row.unwrap().state, IndexState::Online);
        assert_eq!(
            read.index_entry_count(index.get(), generation.get())
                .unwrap(),
            3
        );
        assert!(read.index_job(job.get()).unwrap().is_none());
    }
    // The failed generation is exactly as it was, left for a later tick: the whole job record and
    // the catalog row.
    assert_eq!(persisted(db, failed, index, gen), before);
    // The next tick reclaims it.
    s.wake();
    assert!(failures(&s, 0));
    assert!(wait_until_within(STOP, || s.idle_waits() >= 1));
    assert_cleaned_up(db, index, gen);
    for label in [1, 2] {
        let read = db.snapshot_read().unwrap();
        let (index, generation) = read.index_definition(label, PROP.get()).unwrap().unwrap();
        let row = read.index_catalog(index.get(), generation.get()).unwrap();
        assert_eq!(row.unwrap().state, IndexState::Online);
    }
}

#[test]
fn a_tick_that_succeeds_throughout_resets_the_failure_count() {
    let fx = fixture("tp-reset", WriteLimits::default(), ints(3), Kind::Backfill);
    let db = fx.db();
    let (before, seq) = (rows(db), db.commit_seq().unwrap());
    db.refuse_next_maintenance_admission_for_test();
    let s = spawn(db, parked());
    refused_ticks(&s, 1, &|| {
        assert_eq!((rows(db), db.commit_seq().unwrap()), (before.clone(), seq));
    });
    // The refusal was one-shot: the woken scheduler's next tick succeeds and resets the count.
    s.wake();
    assert!(failures(&s, 0));
    assert!(wait_until_within(STOP, || fx.status() == Some(JobStatus::Online)));
    assert!(wait_until_within(STOP, || s.idle_waits() >= 1));
    assert_eq!(s.consecutive_failures(), 0);
}
