//! Reclamation retires failed generations in as many transactions as the write limits ask for,
//! releases the write lane between them, and returns exactly the cleanup jobs its own commits made.
//! A generation that does not fit the limits by itself is left `Failed` and reported at the end.
#![cfg(unix)]

mod bounded_support;
mod rows_support;

use bounded_support::{lane_is_free, Scheduler};
use grax_core::{CancellationToken, Deadline, LabelId, MemoryOwner, PropKeyId};
use grax_storage::{
    CatalogRow, CommitOutcome, Database, FaultPlan, FaultStatusKind, Generation, IndexId,
    IndexJobId, IndexReadProduct, IndexState, JobKind, JobRecord, JobStatus, MaintenanceProgress,
    MemoryConfig, SchedulerConfig, StorageError, WriteLimits,
};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use rows_support::rows_and_uuid;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{mpsc, Arc};
use std::thread;
use std::time::{Duration, Instant};

const BOUND: Duration = Duration::from_secs(10);
/// Eight bytes for each listed generation and four for its new job id, for three of them.
const LISTS: usize = 3 * 12;
/// The buffer of three new job ids, which is left when the listed generations are freed.
const IDS: usize = 3 * 4;
/// What a public call holds to report where it stopped: one `StorageError`.
const SLOT: usize = 48;
/// The writes that retire one generation whose definition is withdrawn, and one whose is not.
const MAPPED: u64 = 4;
const UNMAPPED: u64 = 3;
/// A mutation limit under which each chunk takes one generation: two need eight. It also admits the
/// six writes of [`failed`], three of them counters.
const ONE_EACH: u64 = 2 * MAPPED - 1;

type Owned = OwnedTemporaryDatabase<Database>;
type Failed = (IndexId, Generation, IndexJobId);

/// How a store's failed generations are built before the call under test.
#[derive(Clone, Copy, Default)]
struct Seed {
    /// Each definition has moved on, so nothing is withdrawn.
    unmapped: bool,
    /// The length of the error text the catalog row of each generation keeps.
    errors: [usize; 3],
    /// The last job id handed out before the call, if past the three builds'.
    job_counter: Option<u32>,
}

fn failed(db: &Database, prop: u32) -> Failed {
    let w = db.begin_write().unwrap();
    let index = w.next_index_id().unwrap();
    let generation = w.next_generation(index).unwrap();
    let job = w.next_index_job_id().unwrap();
    let record = JobRecord {
        kind: JobKind::Create,
        index_id: index,
        generation,
        label: LabelId(1),
        prop: PropKeyId(prop),
        status: JobStatus::Failed,
        error: None,
        progress: None,
    };
    w.set_index_definition(LabelId(1), PropKeyId(prop), index, generation)
        .unwrap();
    w.set_index_job(job, &record).unwrap();
    w.set_index_catalog(index, generation, &row(IndexState::Failed, Some(job)))
        .unwrap();
    w.commit().unwrap();
    (index, generation, job)
}

fn row(state: IndexState, job_id: Option<IndexJobId>) -> CatalogRow {
    CatalogRow {
        state,
        error: None,
        watermark: None,
        job_id,
    }
}

fn seed(db: &Database, how: Seed) -> [Failed; 3] {
    let all = [1, 2, 3].map(|prop| failed(db, prop));
    let w = db.begin_write().unwrap();
    for ((index, generation, job), (prop, error)) in all.into_iter().zip((1..).zip(how.errors)) {
        if how.unmapped {
            w.set_index_definition(LabelId(1), PropKeyId(prop), index, Generation(7))
                .unwrap();
        }
        let kept = CatalogRow {
            error: (error > 0).then(|| "x".repeat(error)),
            ..row(IndexState::Failed, Some(job))
        };
        w.set_index_catalog(index, generation, &kept).unwrap();
    }
    if let Some(last) = how.job_counter {
        let advanced = (0..200).any(|_| w.next_index_job_id().unwrap().get() == last);
        assert!(advanced, "the job counter did not reach {last}");
    }
    w.commit().unwrap();
    all
}

fn limits(mutations: u64, bytes: u64) -> WriteLimits {
    WriteLimits {
        max_write_mutations: mutations,
        max_write_bytes: bytes,
        ..WriteLimits::default()
    }
}

fn mutations(limit: u64) -> WriteLimits {
    limits(limit, WriteLimits::default().max_write_bytes)
}

fn bytes(limit: u64) -> WriteLimits {
    limits(WriteLimits::default().max_write_mutations, limit)
}

fn authority(tag: &str) -> TemporaryCleanupAuthority {
    TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap())
}

/// A store seeded under the default limits and reopened under `under`.
fn reopened(tag: &str, under: WriteLimits, how: Seed) -> (Owned, [Failed; 3]) {
    let mut all = None;
    let owned = OwnedTemporaryDatabase::create(&authority(tag), |path| {
        let db = Database::create(path)?;
        all = Some(seed(&db, how));
        drop(db);
        Database::open_with_limits(path, under)
    })
    .unwrap();
    (owned, all.unwrap())
}

/// A store whose chunks take one generation each, with its commits under the test's control.
fn planned(tag: &str) -> (Owned, FaultPlan, [Failed; 3]) {
    let plan = FaultPlan::new();
    let owned = OwnedTemporaryDatabase::create(&authority(tag), |path| {
        let memory = MemoryConfig::default();
        let under = mutations(ONE_EACH);
        Database::create_with_fault_plan_and_config_for_test(path, plan.clone(), under, memory)
    })
    .unwrap();
    let all = seed(owned.handle(), Seed::default());
    (owned, plan, all)
}

fn catalog_row(db: &Database, (index, generation, _): Failed) -> CatalogRow {
    let read = db.snapshot_read().unwrap();
    let found = read.index_catalog(index.get(), generation.get()).unwrap();
    found.unwrap()
}

fn states(db: &Database, all: [Failed; 3]) -> [IndexState; 3] {
    all.map(|f| catalog_row(db, f).state)
}

use IndexState::{Dropping as Gone, Failed as Left};

/// The job record of each id up to `last`.
fn jobs(db: &Database, last: u32) -> Vec<(IndexJobId, JobRecord)> {
    let read = db.snapshot_read().unwrap();
    (1..=last)
        .filter_map(|id| Some((IndexJobId(id), read.index_job(id).unwrap()?)))
        .collect()
}

/// The cleanup jobs that exist for `of`'s generation.
fn cleanups(db: &Database, (index, generation, _): Failed) -> Vec<IndexJobId> {
    jobs(db, 200)
        .into_iter()
        .filter(|(_, job)| job.kind == JobKind::Drop)
        .filter(|(_, job)| (job.index_id, job.generation) == (index, generation))
        .map(|(id, _)| id)
        .collect()
}

/// `ids` are, in order, the one cleanup job of each of `of`, and each row names its own.
fn retired(db: &Database, ids: &[IndexJobId], of: &[Failed]) {
    assert_eq!(ids.len(), of.len(), "{ids:?}");
    for (&id, &generation) in ids.iter().zip(of) {
        assert_eq!(cleanups(db, generation), [id]);
        let kept = catalog_row(db, generation);
        assert_eq!((kept.state, kept.job_id), (Gone, Some(id)));
    }
}

fn staged(db: &Database) -> usize {
    db.governor().in_use_by(MemoryOwner::JobStaging)
}

/// The id the next job would take.
fn next_job_id(db: &Database) -> u32 {
    let rows = db.store_rows_for_test().unwrap();
    let (_, meta) = rows.iter().find(|(name, _)| *name == "meta").unwrap();
    let (_, next) = meta
        .iter()
        .find(|(k, _)| k == b"next_index_job_id")
        .unwrap();
    u32::try_from(u64::from_be_bytes(next.as_slice().try_into().unwrap())).unwrap()
}

/// Runs `hook` in the gap after `chunks` commits, with the lane free.
fn in_gap(db: &Database, chunks: u64, hook: impl FnOnce(&Database) + Send + 'static) {
    db.arm_reclaim_gap_hook_at_for_test(chunks, move |db| {
        lane_is_free(db);
        hook(db);
    });
}

/// Cancels a queued call when dropped, so that a scope that unwinds can still join it.
struct CancelOnDrop<'a>(&'a CancellationToken);

impl Drop for CancelOnDrop<'_> {
    fn drop(&mut self) {
        self.0.cancel();
    }
}

fn wait_until(mut reached: impl FnMut() -> bool) {
    let end = Instant::now() + BOUND;
    while !reached() {
        assert!(Instant::now() < end, "not reached within the bound");
        thread::yield_now();
    }
}

/// Reclaims in `commits` transactions, the first of which retires the `first` oldest.
fn reclaims_in(db: &Database, all: [Failed; 3], first: usize, commits: u64) {
    let (seen, at_first_gap) = mpsc::channel();
    if commits > 1 {
        in_gap(db, 1, move |db| seen.send(states(db, all)).unwrap());
    }
    let (seq, next) = (db.commit_seq().unwrap(), next_job_id(db));

    let ids = db.reclaim_failed_generations().unwrap();

    assert_eq!(ids, [0, 1, 2].map(|i| IndexJobId(next + i)));
    assert_eq!(next_job_id(db), next + 3);
    if commits > 1 {
        let expected = [0, 1, 2].map(|i| if i < first { Gone } else { Left });
        assert_eq!(at_first_gap.try_recv(), Ok(expected));
    }
    assert_eq!(db.commit_seq().unwrap() - seq, commits);
    retired(db, &ids, &all);
    assert_eq!(staged(db), 0);
}

#[test]
fn a_chunk_takes_as_many_generations_as_the_mutation_limit_admits() {
    for (tag, unmapped, limit, first, commits) in [
        ("reclaim-all", false, 3 * MAPPED, 3, 1),
        ("reclaim-two", false, 2 * MAPPED, 2, 2),
        ("reclaim-one", false, 2 * MAPPED - 1, 1, 3),
        ("reclaim-two-unmapped", true, 2 * UNMAPPED, 2, 2),
        ("reclaim-one-unmapped", true, 2 * UNMAPPED - 1, 1, 3),
    ] {
        let how = Seed {
            unmapped,
            ..Seed::default()
        };
        let (owned, all) = reopened(tag, mutations(limit), how);
        reclaims_in(owned.handle(), all, first, commits);
        owned.close().unwrap();
    }
}

/// The logical bytes of retiring each generation, from what an unbounded call leaves stored: the
/// withdrawn definition's key, the counter's value, then the job and catalog rows.
fn costs(tag: &str, how: Seed) -> [u64; 3] {
    let (owned, all) = reopened(tag, WriteLimits::default(), how);
    let db = owned.handle();
    let ids = db.reclaim_failed_generations().unwrap();
    let stored = db.store_rows_for_test().unwrap();
    let value = |family: &str, key: &[u8]| {
        let (_, rows) = stored.iter().find(|(name, _)| *name == family).unwrap();
        rows.iter().find(|(k, _)| k == key).unwrap().1.len() as u64
    };
    let costs = [0, 1, 2].map(|i| {
        let (index, generation, _) = all[i];
        let job = ids[i].get().to_be_bytes();
        let catalog = [index.get().to_be_bytes(), generation.get().to_be_bytes()].concat();
        let withdrawn = if how.unmapped { 0 } else { 8 };
        withdrawn + 8 + (4 + value("index_jobs", &job)) + (8 + value("index_catalog", &catalog))
    });
    owned.close().unwrap();
    costs
}

#[test]
fn a_chunk_takes_as_many_generations_as_the_byte_limit_admits() {
    for (name, unmapped) in [("mapped", false), ("unmapped", true)] {
        // The new job ids are 127, 128 and 129: one and two bytes in a stored record.
        let how = Seed {
            unmapped,
            errors: [8 * 1024, 300, 0],
            job_counter: Some(126),
        };
        let cost = costs(&format!("reclaim-cost-{name}"), how);
        let two = cost[0] + cost[1];
        for (limit, first, commits) in [(two, 2, 2), (two - 1, 1, 2)] {
            let tag = format!("reclaim-bytes-{name}-{first}");
            let (owned, all) = reopened(&tag, bytes(limit), how);
            reclaims_in(owned.handle(), all, first, commits);
            owned.close().unwrap();
        }
    }
}

/// What a skip must leave of `kept`: its row, its definition and its build's record, and no
/// cleanup job.
fn as_left(db: &Database, kept: Failed, prop: u32) -> impl PartialEq + std::fmt::Debug {
    assert_eq!(cleanups(db, kept), []);
    let read = db.snapshot_read().unwrap();
    (
        catalog_row(db, kept),
        read.index_definition(1, prop).unwrap(),
        read.index_job(kept.2.get()).unwrap(),
    )
}

#[test]
fn a_generation_is_retired_at_its_cost_and_left_failed_one_byte_below() {
    // The large one first, in the middle and last, with the chunks its skip leaves to commit.
    for (large, commits) in [(0, 1), (1, 2), (2, 1)] {
        let mut errors = [0; 3];
        errors[large] = 8 * 1024;
        let how = Seed {
            errors,
            ..Seed::default()
        };
        let cost = costs(&format!("reclaim-large-cost-{large}"), how);

        let under = bytes(cost[large]);
        let (owned, all) = reopened(&format!("reclaim-at-cost-{large}"), under, how);
        let ids = owned.handle().reclaim_failed_generations().unwrap();
        retired(owned.handle(), &ids, &all);
        owned.close().unwrap();

        let under = bytes(cost[large] - 1);
        let (owned, all) = reopened(&format!("reclaim-below-cost-{large}"), under, how);
        let db = owned.handle();
        let prop = large as u32 + 1;
        let before = as_left(db, all[large], prop);
        let (seq, next) = (db.commit_seq().unwrap(), next_job_id(db));

        let (ids, cause) = stopped(db.reclaim_failed_generations(), CommitOutcome::Definite);

        assert!(
            matches!(cause, StorageError::WriteTooLarge { .. }),
            "{cause:?}"
        );
        let mut others = all.to_vec();
        others.remove(large);
        retired(db, &ids, &others);
        assert_eq!(ids, [IndexJobId(next), IndexJobId(next + 1)]);
        assert_eq!(next_job_id(db), next + 2);
        assert_eq!(db.commit_seq().unwrap() - seq, commits);
        assert_eq!(as_left(db, all[large], prop), before);
        assert_eq!(staged(db), 0);

        // A twin in which that generation is not there to be listed takes the same ids.
        let (twin, theirs) = reopened(
            &format!("reclaim-without-{large}"),
            WriteLimits::default(),
            how,
        );
        let (index, generation, job) = theirs[large];
        let w = twin.handle().begin_write().unwrap();
        w.set_index_catalog(index, generation, &row(IndexState::Online, Some(job)))
            .unwrap();
        w.commit().unwrap();
        assert_eq!(twin.handle().reclaim_failed_generations().unwrap(), ids);
        twin.close().unwrap();
        owned.close().unwrap();
    }
}

#[test]
fn with_every_generation_over_the_limits_the_first_refusal_is_returned_as_it_is() {
    let how = Seed {
        errors: [100, 200, 300],
        ..Seed::default()
    };
    let first = costs("reclaim-none-cost", how)[0];
    for (tag, under, names) in [
        ("reclaim-no-bytes", bytes(1), format!("bytes {first}/1")),
        (
            "reclaim-no-mutations",
            mutations(MAPPED - 1),
            "mutations 4/3".to_owned(),
        ),
        ("reclaim-nothing", limits(0, 0), "mutations 4/0".to_owned()),
    ] {
        let mut all = None;
        let owned = OwnedTemporaryDatabase::create(&authority(tag), |path| {
            let db = Database::create(path)?;
            all = Some(seed(&db, how));
            drop(db);
            let db = Database::open_with_limits(path, under)?;
            let before = (db.store_rows_for_test().unwrap(), db.commit_seq().unwrap());

            let refused = db.reclaim_failed_generations();

            assert!(
                matches!(refused, Err(StorageError::WriteTooLarge { ref reason })
                    if reason.contains(&names)),
                "{refused:?}"
            );
            assert!(
                before == (db.store_rows_for_test().unwrap(), db.commit_seq().unwrap()),
                "something was committed"
            );
            assert_eq!(staged(&db), 0);
            drop(db);
            Database::open(path)
        })
        .unwrap();
        // Reopened with room, each is retired.
        let db = owned.handle();
        let ids = db.reclaim_failed_generations().unwrap();
        retired(db, &ids, &all.unwrap());
        owned.close().unwrap();
    }
}

/// Three failed generations under a mutation limit of three, seeded a row or two to a
/// transaction. The first keeps its definition, so its four writes are over the limit; the other
/// two have moved on and take three each, one to a chunk.
fn planned_with_a_skip(tag: &str) -> (Owned, FaultPlan, [Failed; 3]) {
    let plan = FaultPlan::new();
    let owned = OwnedTemporaryDatabase::create(&authority(tag), |path| {
        let memory = MemoryConfig::default();
        Database::create_with_fault_plan_and_config_for_test(
            path,
            plan.clone(),
            mutations(UNMAPPED),
            memory,
        )
    })
    .unwrap();
    let db = owned.handle();
    let all = [1, 2, 3].map(|prop| {
        let w = db.begin_write().unwrap();
        let index = w.next_index_id().unwrap();
        let generation = w.next_generation(index).unwrap();
        w.commit().unwrap();
        let w = db.begin_write().unwrap();
        let job = w.next_index_job_id().unwrap();
        let record = JobRecord {
            kind: JobKind::Create,
            index_id: index,
            generation,
            label: LabelId(1),
            prop: PropKeyId(prop),
            status: JobStatus::Failed,
            error: None,
            progress: None,
        };
        w.set_index_job(job, &record).unwrap();
        w.commit().unwrap();
        let mapped = if prop == 1 { generation } else { Generation(7) };
        let w = db.begin_write().unwrap();
        w.set_index_definition(LabelId(1), PropKeyId(prop), index, mapped)
            .unwrap();
        w.set_index_catalog(index, generation, &row(IndexState::Failed, Some(job)))
            .unwrap();
        w.commit().unwrap();
        (index, generation, job)
    });
    (owned, plan, all)
}

/// The cause of a call stopped in the gap after the chunk that skipped the first generation and
/// retired the second.
fn stopped_after_a_skip(
    tag: &str,
    arm: impl FnOnce(&Database, &CancellationToken) + Send + 'static,
) -> StorageError {
    let (owned, _, all) = planned_with_a_skip(tag);
    let db = owned.handle();
    let cancel = CancellationToken::new();
    let token = cancel.clone();
    in_gap(db, 1, move |db| arm(db, &token));

    let result = db.reclaim_failed_generations_controlled_for_test(&cancel);

    let (ids, cause) = stopped(result, CommitOutcome::Definite);
    retired(db, &ids, &all[1..2]);
    assert_eq!(states(db, all), [Left, Gone, Left]);
    assert_eq!(staged(db), 0);
    owned.close().unwrap();
    cause
}

#[test]
fn a_skip_is_reported_after_the_commits_that_follow_it() {
    let (owned, _, all) = planned_with_a_skip("reclaim-skip-kept");
    let db = owned.handle();
    let seq = db.commit_seq().unwrap();

    let (ids, cause) = stopped(db.reclaim_failed_generations(), CommitOutcome::Definite);

    // The skipped generation's own four writes, not a chunk's total.
    assert!(
        matches!(cause, StorageError::WriteTooLarge { ref reason }
            if reason.contains("mutations 4/3")),
        "{cause:?}"
    );
    retired(db, &ids, &all[1..]);
    assert_eq!(db.commit_seq().unwrap() - seq, 2);
    assert_eq!(states(db, all), [Left, Gone, Gone]);
    owned.close().unwrap();
}

#[test]
fn a_refused_admission_after_a_skip_is_what_the_call_returns() {
    let cause = stopped_after_a_skip("reclaim-skip-refused", |db, _| {
        db.refuse_next_maintenance_admission_for_test();
    });
    assert!(
        matches!(cause, StorageError::Resource(ref limit)
            if limit.owner == MemoryOwner::WriteWaiter),
        "{cause:?}"
    );
}

/// The failure that latches the store arrives between two chunks: what the first confirmed is kept,
/// and the refused chunk changed nothing.
#[test]
fn a_refusal_between_chunks_keeps_what_was_confirmed() {
    let (owned, plan, all) = planned("reclaim-latched");
    let db = owned.handle();
    let armed = plan.clone();
    let cancel = CancellationToken::new();
    let token = cancel.clone();
    let (seen, in_the_gap) = mpsc::channel();
    in_gap(db, 1, move |db| {
        armed.arm_next_commit_failure_with_status(
            FaultStatusKind::Io,
            "IO error: No space left on device: planted",
        );
        let failed = db.create_node(vec![], Default::default());
        assert!(matches!(failed, Err(StorageError::NoSpace)), "{failed:?}");
        // A cancelled wait must not hide the refusal.
        token.cancel();
        seen.send(db.commit_seq().unwrap()).unwrap();
    });

    let result = db.reclaim_failed_generations_controlled_for_test(&cancel);

    let Err(StorageError::PartialCompletion {
        done: MaintenanceProgress::Reclaimed(ids),
        outcome: CommitOutcome::Definite,
        cause,
    }) = result
    else {
        panic!("{result:?}");
    };
    assert!(
        matches!(&*cause, StorageError::WriteRefused { cause }
            if matches!(**cause, StorageError::NoSpace)),
        "{cause:?}"
    );
    assert_eq!(db.commit_seq().unwrap(), in_the_gap.try_recv().unwrap());
    retired(db, &ids, &all[..1]);
    assert_eq!(states(db, all), [Gone, Left, Left]);
    assert_eq!(staged(db), 0);
    owned.close().unwrap();
}

#[test]
fn a_cancellation_after_a_skip_and_a_commit_is_what_the_call_returns() {
    let cause = stopped_after_a_skip("reclaim-skip-cancel", |_, cancel| cancel.cancel());
    assert!(matches!(cause, StorageError::Cancelled), "{cause:?}");
}

#[test]
fn a_corrupt_commit_after_a_skip_is_what_the_call_returns() {
    let (owned, plan, all) = planned_with_a_skip("reclaim-skip-corrupt");
    let db = owned.handle();
    let before = (db.store_rows_for_test().unwrap(), db.commit_seq().unwrap());
    plan.arm_next_commit_failure_with_status(FaultStatusKind::Corruption, "planted");

    let failed = db.reclaim_failed_generations();

    assert!(
        matches!(failed, Err(StorageError::Corrupt(_))),
        "{failed:?}"
    );
    assert!(
        before == (db.store_rows_for_test().unwrap(), db.commit_seq().unwrap()),
        "something was committed"
    );
    assert_eq!(states(db, all), [Left; 3]);
    owned.close().unwrap();
}

/// Counts the reclamation calls that listed something, rearming itself from inside each.
fn count_reclaims(db: &Database, entered: Arc<AtomicUsize>) {
    db.arm_reclaim_gap_hook_for_test(move |db| {
        entered.fetch_add(1, Ordering::AcqRel);
        count_reclaims(db, entered);
    });
}

#[test]
fn a_skipped_generation_refuses_every_tick_whose_other_jobs_still_run() {
    let how = Seed {
        errors: [8 * 1024, 0, 0],
        ..Seed::default()
    };
    let under = bytes(costs("reclaim-tick-cost", how)[0] - 1);
    let mut all = None;
    let owned = OwnedTemporaryDatabase::create(&authority("reclaim-tick"), |path| {
        let db = Database::create(path)?;
        all = Some(seed(&db, how));
        drop(db);
        Database::open_with_limits(path, under).map(Arc::new)
    })
    .unwrap();
    let (db, all) = (owned.handle(), all.unwrap());
    let before = as_left(db, all[0], 1);
    let hour = Duration::from_secs(3600);
    // Every tick lists the skipped generation, so this counts the ticks that began.
    let ticks = Arc::new(AtomicUsize::new(0));
    count_reclaims(db, ticks.clone());
    let mut scheduler = Scheduler::spawn(
        db,
        SchedulerConfig {
            batch_size: 4,
            poll_interval: hour,
            base_backoff: hour,
            max_backoff: hour,
        },
    );

    wait_until(|| scheduler.consecutive_failures() == 1);
    // The first tick was the refused one, and the worker now waits for an hour: it did all of this.
    assert_eq!(ticks.load(Ordering::Acquire), 1);
    for generation in &all[1..] {
        let [cleanup] = cleanups(db, *generation)[..] else {
            panic!("not one cleanup job");
        };
        let read = db.snapshot_read().unwrap();
        let job = read.index_job(cleanup.get()).unwrap().unwrap();
        assert_eq!(job.status, JobStatus::Removed);
    }
    assert_eq!(as_left(db, all[0], 1), before);
    let untold = |s: &Scheduler| (s.idle_waits(), s.completed_post_commit_wake());
    assert_eq!(untold(&scheduler), (0, 0));

    // A wake cuts the wait short, and the next tick is refused again.
    scheduler.note_post_commit_wake_for_test(7);
    scheduler.wake();
    wait_until(|| scheduler.consecutive_failures() == 2);
    assert_eq!(ticks.load(Ordering::Acquire), 2);
    assert_eq!(untold(&scheduler), (0, 0));
    assert_eq!(as_left(db, all[0], 1), before);

    scheduler.stop();
    drop(scheduler);
    owned.close().unwrap();
}

#[test]
fn chunks_end_with_the_rows_of_one_commit() {
    let (chunked, all) = reopened("reclaim-rows", mutations(ONE_EACH), Seed::default());
    let (single, _) = reopened("reclaim-rows-twin", WriteLimits::default(), Seed::default());
    let (db, twin) = (chunked.handle(), single.handle());
    let ((before, uuid), (twin_before, twin_uuid)) = (rows_and_uuid(db), rows_and_uuid(twin));
    assert!(before == twin_before, "the twins differ before the call");

    reclaims_in(db, all, 1, 3);
    reclaims_in(twin, all, 3, 1);

    let ((after, kept), (twin_after, twin_kept)) = (rows_and_uuid(db), rows_and_uuid(twin));
    assert!(after == twin_after, "the stores differ after the call");
    assert_eq!((kept, twin_kept), (uuid, twin_uuid));
    chunked.close().unwrap();
    single.close().unwrap();
}

#[test]
fn a_generation_retired_between_chunks_gets_no_second_cleanup() {
    // Two generations to a chunk, and room for the nine writes of the retried `CREATE INDEX`.
    let under = mutations(3 * MAPPED - 1);
    let (owned, [a, b, c]) = reopened("reclaim-interloper", under, Seed::default());
    let db = owned.handle();
    let d = failed(db, 4);
    let (retried, their_build) = mpsc::channel();
    in_gap(db, 1, move |db| {
        let build = db.create_index(LabelId(1), PropKeyId(3)).unwrap();
        lane_is_free(db);
        retried.send(build).unwrap();
    });
    let seq = db.commit_seq().unwrap();

    let ids = db.reclaim_failed_generations().unwrap();

    let build = their_build.try_recv().unwrap();
    let theirs = IndexJobId(build.get() - 1);
    assert_eq!(
        db.commit_seq().unwrap() - seq,
        3,
        "two chunks and the retry"
    );
    retired(db, &ids, &[a, b, d]);
    assert_eq!(cleanups(db, c), [theirs]);
    assert_eq!(ids[2], IndexJobId(build.get() + 1), "an id was consumed");
    assert_eq!(next_job_id(db), ids[2].get() + 1);
    owned.close().unwrap();
}

#[test]
fn a_chunk_with_nothing_left_to_retire_commits_nothing() {
    let (owned, all) = reopened("reclaim-rest-stale", mutations(ONE_EACH), Seed::default());
    let db = owned.handle();
    let (changed, theirs) = mpsc::channel();
    in_gap(db, 1, move |db| {
        let w = db.begin_write().unwrap();
        for (index, generation, _) in &all[1..] {
            w.set_index_catalog(*index, *generation, &row(IndexState::Dropping, None))
                .unwrap();
        }
        w.commit().unwrap();
        lane_is_free(db);
        changed.send(db.commit_seq().unwrap()).unwrap();
    });

    let ids = db.reclaim_failed_generations().unwrap();

    assert_eq!(theirs.try_recv(), Ok(db.commit_seq().unwrap()));
    retired(db, &ids, &all[..1]);
    assert_eq!(staged(db), 0);
    owned.close().unwrap();
}

#[test]
fn a_generation_that_fails_between_chunks_waits_for_the_next_call() {
    let (owned, all) = reopened("reclaim-newcomer", mutations(ONE_EACH), Seed::default());
    let db = owned.handle();
    let (made, newcomer) = mpsc::channel();
    in_gap(db, 1, move |db| {
        made.send(failed(db, 4)).unwrap();
        lane_is_free(db);
    });

    let ids = db.reclaim_failed_generations().unwrap();

    let newcomer = newcomer.try_recv().unwrap();
    retired(db, &ids, &all);
    assert_eq!(catalog_row(db, newcomer).state, Left);
    let next = db.reclaim_failed_generations().unwrap();
    retired(db, &next, &[newcomer]);
    owned.close().unwrap();
}

#[test]
fn generations_that_fail_in_either_gap_are_the_next_calls_oldest_first() {
    let (owned, all) = reopened("reclaim-newcomers", mutations(ONE_EACH), Seed::default());
    let db = owned.handle();
    // Older than every newcomer, and still building when the call lists what has failed.
    let slow = failed(db, 4);
    restate(db, slow, IndexState::Building);
    let (made, newcomers) = mpsc::channel();
    in_gap(db, 1, move |db| {
        let fifth = failed(db, 5);
        lane_is_free(db);
        made.send([fifth, failed(db, 6)]).unwrap();
        lane_is_free(db);
        in_gap(db, 2, move |db| {
            made.send([failed(db, 7), slow]).unwrap();
            lane_is_free(db);
            restate(db, slow, IndexState::Failed);
            lane_is_free(db);
        });
    });

    let ids = db.reclaim_failed_generations().unwrap();

    let [fifth, sixth] = newcomers.try_recv().unwrap();
    let [seventh, _] = newcomers.try_recv().unwrap();
    let waiting = [slow, fifth, sixth, seventh];
    retired(db, &ids, &all);
    assert_eq!(waiting.map(|f| catalog_row(db, f).state), [Left; 4]);
    let next = db.reclaim_failed_generations().unwrap();
    retired(db, &next, &waiting);
    owned.close().unwrap();
}

fn restate(db: &Database, (index, generation, job): Failed, state: IndexState) {
    let w = db.begin_write().unwrap();
    w.set_index_catalog(index, generation, &row(state, Some(job)))
        .unwrap();
    w.commit().unwrap();
}

#[test]
fn both_lists_are_held_between_chunks_and_the_frontier_goes_with_the_last() {
    let (owned, _) = reopened("reclaim-held", mutations(ONE_EACH), Seed::default());
    let db = owned.handle();
    let (seen, at_gaps) = mpsc::channel();
    let (ended, write_ends) = mpsc::channel();
    let first = seen.clone();
    in_gap(db, 0, move |db| {
        first.send(staged(db)).unwrap();
        in_gap(db, 1, move |db| {
            seen.send(staged(db)).unwrap();
            // The end of the second chunk, then of the third.
            Database::arm_staging_at_write_end_for_test();
            let ended_first = ended.clone();
            in_gap(db, 2, move |db| {
                ended_first
                    .send(Database::take_staging_at_write_end_for_test())
                    .unwrap();
                seen.send(staged(db)).unwrap();
                Database::arm_staging_at_write_end_for_test();
            });
        });
    });

    assert_eq!(db.reclaim_failed_generations().unwrap().len(), 3);

    let held: Vec<usize> = at_gaps.try_iter().collect();
    assert_eq!(held, [LISTS + SLOT; 3]);
    assert_eq!(write_ends.try_recv(), Ok(Some(LISTS + SLOT)));
    assert_eq!(
        Database::take_staging_at_write_end_for_test(),
        Some(IDS + SLOT)
    );
    assert_eq!(staged(db), 0);
    owned.close().unwrap();
}

/// The report of a call that stopped after it had confirmed some jobs.
fn stopped(
    result: Result<Vec<IndexJobId>, StorageError>,
    expected: CommitOutcome,
) -> (Vec<IndexJobId>, StorageError) {
    match result {
        Err(StorageError::PartialCompletion {
            done: MaintenanceProgress::Reclaimed(ids),
            outcome,
            cause,
        }) => {
            assert_eq!(outcome, expected);
            (ids, *cause)
        }
        other => panic!("{other:?}"),
    }
}

/// Three generations in three chunks, stopped at the second by what `arm` sets up in the gap: the
/// report holds the first chunk's job alone, and a later call retires what is left, once. `landed`
/// says whether the failed chunk's own writes are durable.
fn stops_at_the_second_chunk(
    tag: &str,
    outcome: CommitOutcome,
    landed: bool,
    arm: impl FnOnce(&Database, &FaultPlan, &CancellationToken) + Send + 'static,
) -> StorageError {
    let (owned, plan, all) = planned(tag);
    let db = owned.handle();
    let cancel = CancellationToken::new();
    let token = cancel.clone();
    in_gap(db, 1, move |db| arm(db, &plan, &token));
    let seq = db.commit_seq().unwrap();

    let result = db.reclaim_failed_generations_controlled_for_test(&cancel);

    let (ids, cause) = stopped(result, outcome);
    retired(db, &ids, &all[..1]);
    let second = if landed { Gone } else { Left };
    assert_eq!(states(db, all), [Gone, second, Left]);
    assert_eq!(db.commit_seq().unwrap(), seq + 1 + u64::from(landed));
    assert_eq!(staged(db), 0);
    let rest = db.reclaim_failed_generations().unwrap();
    retired(db, &rest, &all[1 + usize::from(landed)..]);
    for generation in all {
        assert_eq!(cleanups(db, generation).len(), 1);
    }
    owned.close().unwrap();
    cause
}

#[test]
fn a_refused_admission_after_a_chunk_reports_the_chunk() {
    let definite = CommitOutcome::Definite;
    let cause = stops_at_the_second_chunk("reclaim-refused", definite, false, |db, _, _| {
        db.refuse_next_maintenance_admission_for_test();
    });
    assert!(
        matches!(cause, StorageError::Resource(ref limit)
            if limit.owner == MemoryOwner::WriteWaiter),
        "{cause:?}"
    );
}

#[test]
fn a_failed_commit_after_a_chunk_reports_the_chunk_alone() {
    let definite = CommitOutcome::Definite;
    let cause = stops_at_the_second_chunk("reclaim-fault", definite, false, |_, plan, _| {
        Database::arm_staging_at_write_end_for_test();
        plan.arm_next_commit_failure();
    });
    assert!(matches!(cause, StorageError::Io(_)), "{cause:?}");
    // The listed generations were freed before the failed chunk gave up its permit.
    assert_eq!(
        Database::take_staging_at_write_end_for_test(),
        Some(IDS + SLOT)
    );
}

#[test]
fn a_commit_of_unknown_outcome_after_a_chunk_reports_the_earlier_one() {
    let unknown = CommitOutcome::Unknown;
    let cause = stops_at_the_second_chunk("reclaim-unknown", unknown, true, |_, plan, _| {
        plan.arm_after_commit_failure();
    });
    assert!(matches!(cause, StorageError::Io(_)), "{cause:?}");
}

#[test]
fn a_cancellation_in_the_gap_reports_the_chunk() {
    let definite = CommitOutcome::Definite;
    let cause = stops_at_the_second_chunk("reclaim-cancel-gap", definite, false, |_, _, cancel| {
        cancel.cancel()
    });
    assert!(matches!(cause, StorageError::Cancelled), "{cause:?}");
}

#[test]
fn a_cancellation_while_queued_for_a_later_chunk_reports_the_earlier_one() {
    let (owned, _, all) = planned("reclaim-cancel-queued");
    let db = owned.handle();
    let cancel = CancellationToken::new();
    let (in_the_gap, arrived) = mpsc::channel();
    let (go_on, released) = mpsc::channel();
    in_gap(db, 1, move |_| {
        in_the_gap.send(()).unwrap();
        released.recv_timeout(BOUND).unwrap();
    });

    let result = thread::scope(|scope| {
        // A failed assertion with the caller still queued cancels it, so that it can be joined.
        let _cancel = CancelOnDrop(&cancel);
        let caller = scope.spawn(|| db.reclaim_failed_generations_controlled_for_test(&cancel));
        arrived.recv_timeout(BOUND).unwrap();
        // Declared here, so a failed assertion releases it before the caller is joined.
        let deadline = Some(Deadline::after(BOUND));
        let holder = db.begin_write_controlled(&CancellationToken::new(), deadline);
        let holder = holder.expect("the lane is free in the gap");
        go_on.send(()).unwrap();
        wait_until(|| db.write_waiter_count() == 1);
        assert_eq!(staged(db), LISTS + SLOT, "held while queued");
        cancel.cancel();
        wait_until(|| caller.is_finished());
        holder.rollback();
        caller.join().unwrap()
    });

    let (ids, cause) = stopped(result, CommitOutcome::Definite);
    assert!(matches!(cause, StorageError::Cancelled), "{cause:?}");
    retired(db, &ids, &all[..1]);
    assert_eq!(states(db, all), [Gone, Left, Left]);
    assert_eq!(staged(db), 0);
    owned.close().unwrap();
}

#[test]
fn a_panic_at_a_chunks_commit_frees_the_frontier_before_the_lane() {
    let (owned, plan, all) = planned("reclaim-panic");
    let db = owned.handle();
    // The second of three chunks, so the frontier would have been kept.
    in_gap(db, 1, move |_| {
        Database::arm_staging_at_write_end_for_test();
        plan.configure_panic_at_durability_stage("injected at a chunk's commit");
        plan.arm_panic_at_durability_stage();
    });

    let unwound = catch_unwind(AssertUnwindSafe(|| db.reclaim_failed_generations()));

    let payload = unwound.expect_err("the commit did not panic");
    assert_eq!(
        payload.downcast_ref::<String>().map(String::as_str),
        Some("injected at a chunk's commit")
    );
    assert_eq!(
        Database::take_staging_at_write_end_for_test(),
        Some(IDS + SLOT)
    );
    assert_eq!(staged(db), 0);
    assert_eq!(states(db, all), [Gone, Left, Left]);
    lane_is_free(db);
    owned.close().unwrap();
}

#[test]
fn a_call_without_room_for_the_slot_retires_no_chunk() {
    let (owned, _, _) = planned("reclaim-no-slot");
    let db = owned.handle();
    let before = (db.store_rows_for_test().unwrap(), db.commit_seq().unwrap());
    let gov = db.governor();
    let occupied = gov
        .try_reserve(
            MemoryOwner::Query,
            gov.cap() - gov.in_use() - (LISTS + SLOT - 1),
        )
        .unwrap();

    let refused = db.reclaim_failed_generations();

    assert!(
        matches!(refused, Err(StorageError::Resource(ref limit))
            if limit.owner == MemoryOwner::JobStaging && limit.requested == SLOT),
        "{refused:?}"
    );
    assert!(
        before == (db.store_rows_for_test().unwrap(), db.commit_seq().unwrap()),
        "something was committed"
    );
    assert_eq!(staged(db), 0);
    drop(occupied);
    owned.close().unwrap();
}

#[test]
fn with_room_for_the_lists_and_the_slot_alone_every_chunk_completes() {
    let (owned, _, all) = planned("reclaim-exact-slot");
    let db = owned.handle();
    let gov = db.governor();
    let free = gov.cap() - gov.in_use() - (LISTS + SLOT);
    let occupied = gov.try_reserve(MemoryOwner::Query, free).unwrap();
    let seq = db.commit_seq().unwrap();

    let ids = db.reclaim_failed_generations().unwrap();

    assert_eq!(db.commit_seq().unwrap() - seq, 3);
    retired(db, &ids, &all);
    drop(occupied);
    owned.close().unwrap();
}
