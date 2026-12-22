//! With more jobs the store cannot afford than one discovery batch holds, the jobs it can afford
//! still progress, the others are left exactly as they were, and once the limits are raised and the
//! store reopened they finish.
#![cfg(unix)]

mod segment_support;

use grax_core::{LabelId, Value};
use grax_storage::{
    Database, IndexJobId, IndexReadProduct, IndexScheduler, JobStatus, WriteLimits,
};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use segment_support::*;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

const STOP: Duration = Duration::from_secs(10);
/// A write limit under which a long key cannot be indexed but a small int can.
const TIGHT_BYTES: u64 = 1500;

type Layout = (
    OwnedTemporaryDatabase<Arc<Database>>,
    Vec<IndexJobId>,
    Vec<IndexJobId>,
);

/// Three builds over long keys (first in catalog order) then two over small ints, seeded under
/// default limits and reopened under `limits`.
fn layout(tag: &str, limits: WriteLimits) -> Layout {
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
    let (mut big, mut small) = (Vec::new(), Vec::new());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| {
        let db = Database::create(path)?;
        for label in 1..=5u32 {
            for i in 0..3i64 {
                let value = if label <= 3 {
                    Value::Str(format!("{i}{}", "k".repeat(2000)))
                } else {
                    Value::Int(i)
                };
                db.create_node(vec![LabelId(label)], BTreeMap::from([(PROP, value)]))?;
            }
            let job = db.create_index(LabelId(label), PROP)?;
            if label <= 3 { &mut big } else { &mut small }.push(job);
        }
        drop(db);
        Database::open_with_limits(path, limits).map(Arc::new)
    })
    .unwrap();
    (owned, big, small)
}

fn tight() -> WriteLimits {
    limits(DEFAULT_MUTATIONS, TIGHT_BYTES)
}

fn rows(db: &Database) -> StoreRows {
    db.store_rows_for_test().unwrap()
}

/// Every persisted row, as `store_rows_for_test` reads them, but for the identity each store was
/// created with.
fn persisted(db: &Database) -> StoreRows {
    let mut rows = rows(db);
    for (_, family) in rows.iter_mut() {
        family.retain(|(key, _)| key != b"uuid");
    }
    rows
}

fn status(db: &Database, job: IndexJobId) -> Option<JobStatus> {
    let record = db.snapshot_read().unwrap().index_job(job.get()).unwrap();
    record.map(|r| r.status)
}

#[test]
fn affordable_jobs_progress_past_more_unaffordable_ones_than_a_batch_and_the_rest_finish_later() {
    let (done_small, _, small) = layout("db-small-ref", tight());
    for job in &small {
        finish(done_small.handle(), *job);
    }
    let (done_all, big, small) = layout("db-all-ref", WriteLimits::default());
    for job in big.iter().chain(&small) {
        finish(done_all.handle(), *job);
    }

    let (mut owned, big, small) = layout("db-batches", tight());
    let db = owned.handle();
    db.set_due_batch_capacity_for_test(2);
    let s = IndexScheduler::spawn_with_config(db.clone(), parked()).unwrap();
    // Two refused ticks, a wake noted before the second: each is one failed tick that neither idles
    // nor completes it, and the rows stay those of the small jobs finished alone.
    for tick in 1..=2 {
        assert!(wait_until_within(STOP, || s.consecutive_failures() == tick));
        assert_eq!((s.idle_waits(), s.completed_post_commit_wake()), (0, 0));
        assert_eq!(persisted(db), persisted(done_small.handle()));
        for job in &small {
            assert_eq!(status(db, *job), Some(JobStatus::Online));
        }
        for job in &big {
            assert_eq!(status(db, *job), Some(JobStatus::Building));
        }
        if tick == 1 {
            s.note_post_commit_wake_for_test(7);
            s.wake();
        }
    }
    s.begin_shutdown();
    s.join().unwrap();
    drop(s);

    // Raised limits and a reopened store: the same jobs finish, with every entry in place.
    reopen_with(&mut owned, WriteLimits::default());
    let db = owned.handle();
    db.set_due_batch_capacity_for_test(2);
    let s = IndexScheduler::spawn_with_config(db.clone(), parked()).unwrap();
    assert!(wait_until_within(STOP, || s.idle_waits() >= 1));
    assert_eq!(s.consecutive_failures(), 0);
    for job in big.iter().chain(&small) {
        assert_eq!(status(db, *job), Some(JobStatus::Online));
    }
    assert_eq!(persisted(db), persisted(done_all.handle()));
    let read = db.snapshot_read().unwrap();
    for label in 1..=5 {
        let (index, generation) = read.index_definition(label, PROP.get()).unwrap().unwrap();
        let entries = read.index_entry_count(index.get(), generation.get());
        assert_eq!(entries.unwrap(), 3);
    }
    drop(read);
    s.begin_shutdown();
    s.join().unwrap();
}

/// Four labels of small ints: the first built, the next two pending.
fn seeded(tag: &str) -> (OwnedTemporaryDatabase<Arc<Database>>, [IndexJobId; 3]) {
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
    let mut jobs = Vec::new();
    let owned = OwnedTemporaryDatabase::create(&authority, |path| {
        let db = Database::create(path)?;
        for label in 1..=4 {
            for i in 0..3i64 {
                db.create_node(
                    vec![LabelId(label)],
                    BTreeMap::from([(PROP, Value::Int(i))]),
                )?;
            }
        }
        for label in 1..=3 {
            jobs.push(db.create_index(LabelId(label), PROP)?);
        }
        finish(&db, jobs[0]);
        Ok::<_, grax_storage::StorageError>(Arc::new(db))
    })
    .unwrap();
    (owned, jobs.try_into().unwrap())
}

/// Opens the barrier between batches when dropped, so a failed assertion never leaves it parked.
struct Open(Arc<Database>);

impl Drop for Open {
    fn drop(&mut self) {
        self.0.release_batch_gate_for_test();
    }
}

#[test]
fn ddl_committed_between_batches_of_a_sweep_loses_no_work_and_repeats_none() {
    // The same statements, in the same order, with nothing running in between.
    let (twin, [_, first, second]) = seeded("db-ddl-ref");
    let reference = twin.handle();
    finish(reference, first);
    let (dropped, added, behind) = (
        reference.drop_index(LabelId(2), PROP).unwrap(),
        reference.create_index(LabelId(4), PROP).unwrap(),
        reference.drop_index(LabelId(1), PROP).unwrap(),
    );
    for job in [dropped, second, added, behind] {
        finish(reference, job);
    }

    let (owned, jobs) = seeded("db-ddl");
    let db = owned.handle();
    db.set_due_batch_capacity_for_test(1);
    db.arm_batch_gate_for_test();
    let s = IndexScheduler::spawn_with_config(db.clone(), parked()).unwrap();
    let _open = Open(db.clone());
    // Parked before the rows of the built index, the first pending build and the second.
    for n in 1..=2 {
        assert!(wait_until_within(STOP, || db
            .batch_gate_arrivals_for_test()
            >= n));
        db.pass_batch_gate_for_test();
    }
    assert!(wait_until_within(STOP, || db
        .batch_gate_arrivals_for_test()
        >= 3));
    // The sweep stands just after the first pending build's row. Delete that row, add a build ahead
    // of it and make a built index behind it due for removal.
    assert_eq!(status(db, jobs[1]), Some(JobStatus::Online));
    let dropped = db.drop_index(LabelId(2), PROP).unwrap();
    finish(db, dropped);
    let added = db.create_index(LabelId(4), PROP).unwrap();
    let behind = db.drop_index(LabelId(1), PROP).unwrap();
    // Kept parked through the two batches left in this sweep (the pending build, then the new one),
    // then at the first boundary of the next sweep: both builds ahead are done, the removal behind
    // the position has waited for that next sweep.
    db.pass_batch_gate_for_test();
    for n in [4, 5] {
        assert!(wait_until_within(STOP, || db
            .batch_gate_arrivals_for_test()
            >= n));
        if n == 5 {
            assert_eq!(status(db, jobs[2]), Some(JobStatus::Online));
            assert_eq!(status(db, added), Some(JobStatus::Online));
            assert_eq!(status(db, behind), Some(JobStatus::Dropping));
        }
        db.pass_batch_gate_for_test();
    }
    db.release_batch_gate_for_test();
    assert!(wait_until_within(STOP, || s.idle_waits() >= 1));
    // Nothing ran twice, and every row is that of the same statements run with nothing in between.
    for (job, expected) in [
        (jobs[2], JobStatus::Online),
        (added, JobStatus::Online),
        (dropped, JobStatus::Removed),
        (behind, JobStatus::Removed),
    ] {
        assert_eq!(status(db, job), Some(expected));
    }
    assert_eq!(persisted(db), persisted(reference));
    s.begin_shutdown();
    s.join().unwrap();
}
