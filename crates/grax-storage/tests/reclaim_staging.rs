//! Reclamation lists the failed generations it may retire, and reserves room for them and for their
//! new job ids under the governor, before it asks for the write lane. It retires only what it
//! listed, after reading each generation again.
#![cfg(unix)]

use grax_core::{CancellationToken, LabelId, MemoryOwner, PropKeyId, Reservation, Value};
use grax_storage::{
    CatalogRow, Database, FaultPlan, Generation, IndexId, IndexJobId, IndexReadProduct, IndexState,
    JobKind, JobRecord, JobStatus, MemoryConfig, StorageError, WriteLimits,
};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use std::collections::BTreeMap;
use std::thread;
use std::time::{Duration, Instant};

type Owned = OwnedTemporaryDatabase<Database>;
type Failed = (IndexId, Generation, IndexJobId);

const BOUND: Duration = Duration::from_secs(10);
/// Eight bytes for each listed generation and four for its new job id, for three of them.
const LISTS: usize = 3 * 12;
/// What a public call holds to report an unknown commit: one `StorageError`.
const SLOT: usize = 48;

fn owned(tag: &str) -> Owned {
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
    OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap()
}

/// [`owned`] with its commits under the test's control.
fn planned(tag: &str) -> (Owned, FaultPlan) {
    let plan = FaultPlan::new();
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| {
        Database::create_with_fault_plan_and_config_for_test(
            path,
            plan.clone(),
            WriteLimits::default(),
            MemoryConfig::default(),
        )
    })
    .unwrap();
    (owned, plan)
}

/// A failed build as it is left: the job record, and the catalog row that names it.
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

fn three(db: &Database) -> [Failed; 3] {
    [1, 2, 3].map(|prop| failed(db, prop))
}

fn state(db: &Database, (index, generation, _): Failed) -> IndexState {
    let read = db.snapshot_read().unwrap();
    let found = read.index_catalog(index.get(), generation.get()).unwrap();
    found.unwrap().state
}

/// The generations the cleanup jobs `ids` were created for.
fn targets(db: &Database, ids: &[IndexJobId]) -> Vec<(IndexId, Generation)> {
    let read = db.snapshot_read().unwrap();
    ids.iter()
        .map(|id| {
            let job = read.index_job(id.get()).unwrap().unwrap();
            assert_eq!(job.status, JobStatus::Dropping);
            (job.index_id, job.generation)
        })
        .collect()
}

fn staged(db: &Database) -> usize {
    db.governor().in_use_by(MemoryOwner::JobStaging)
}

/// Occupies all but `free` bytes of the governor.
fn occupy(db: &Database, free: usize) -> Reservation {
    let gov = db.governor();
    gov.try_reserve(MemoryOwner::Query, gov.cap() - gov.in_use() - free)
        .unwrap()
}

fn untouched(db: &Database) -> (impl PartialEq + std::fmt::Debug, u64) {
    (db.store_rows_for_test().unwrap(), db.commit_seq().unwrap())
}

fn wait_until(mut reached: impl FnMut() -> bool) {
    let end = Instant::now() + BOUND;
    while !reached() {
        assert!(Instant::now() < end, "not reached within the bound");
        thread::yield_now();
    }
}

fn joined<T>(handle: thread::ScopedJoinHandle<'_, T>) -> T {
    wait_until(|| handle.is_finished());
    handle.join().unwrap()
}

#[test]
fn the_lists_fit_exactly_and_the_writes_are_not_charged_as_a_pending_batch() {
    let owned = owned("reclaim-exact");
    let db = owned.handle();
    let all = three(db);
    let gov = db.governor();
    let node = || BTreeMap::from([(PropKeyId(1), Value::Str("x".repeat(1024)))]);
    let held = gov.in_use_by(MemoryOwner::WriteOverlay);
    let w = db.begin_write().unwrap();
    w.create_node(vec![], node()).unwrap();
    let charge = gov.in_use_by(MemoryOwner::WriteOverlay) - held;
    drop(w);
    assert!(charge > LISTS + SLOT, "not vacuous: {charge}");

    let occupied = occupy(db, LISTS + SLOT);
    let w = db.begin_write().unwrap();
    let refused = w.create_node(vec![], node());
    assert!(
        matches!(refused, Err(StorageError::Resource(ref limit))
            if limit.owner == MemoryOwner::WriteOverlay && limit.requested == charge),
        "{refused:?}"
    );
    drop(w);

    let ids = db.reclaim_failed_generations().unwrap();

    assert_eq!(targets(db, &ids), all.map(|(i, g, _)| (i, g)));
    assert_eq!(all.map(|f| state(db, f)), [IndexState::Dropping; 3]);
    assert_eq!(staged(db), 0);
    assert_eq!(gov.cap() - gov.in_use(), LISTS + SLOT);
    drop(occupied);
    owned.close().unwrap();
}

#[test]
fn one_byte_short_of_either_list_refuses_the_whole_call() {
    let owned = owned("reclaim-short");
    let db = owned.handle();
    three(db);
    let before = untouched(db);
    // Free bytes, the request refused, and what the call held when it was.
    for (free, requested, holding) in [(23, 24, 0), (24, 12, 24), (35, 12, 24)] {
        let occupied = occupy(db, free);
        let in_use = db.governor().in_use();

        let refused = db.reclaim_failed_generations();

        assert!(
            matches!(refused, Err(StorageError::Resource(ref limit))
                if limit.owner == MemoryOwner::JobStaging
                    && limit.requested == requested
                    && limit.in_use == in_use + holding),
            "{free}: {refused:?}"
        );
        assert_eq!(staged(db), 0);
        assert_eq!(untouched(db), before);
        drop(occupied);
    }
    owned.close().unwrap();
}

#[test]
fn with_nothing_to_retire_neither_memory_nor_the_lane_is_needed() {
    let owned = owned("reclaim-empty");
    let db = owned.handle();
    let nothing = || {
        thread::scope(|scope| {
            let held = db.begin_write().unwrap();
            let occupied = occupy(db, 0);
            let call = scope.spawn(|| db.reclaim_failed_generations());
            let end = Instant::now() + BOUND;
            while !call.is_finished() && db.write_waiter_count() == 0 && Instant::now() < end {
                thread::yield_now();
            }
            let (waiting, finished) = (db.write_waiter_count(), call.is_finished());
            drop((held, occupied));
            assert_eq!(waiting, 0, "asked for the lane");
            assert!(finished, "not finished while the lane was held");
            assert_eq!(joined(call).unwrap(), vec![]);
        });
    };
    nothing();
    // Rows that name no job, and one whose job record does not exist.
    let w = db.begin_write().unwrap();
    for job in [None, Some(IndexJobId(99))] {
        let index = w.next_index_id().unwrap();
        let generation = w.next_generation(index).unwrap();
        w.set_index_catalog(index, generation, &row(IndexState::Failed, job))
            .unwrap();
    }
    w.commit().unwrap();
    nothing();
    owned.close().unwrap();
}

/// Parks a reclamation with its writes done, then runs `released` once it is let go. Returns its
/// result, the total held while parked and the total noted as its transaction ended.
fn parked(
    db: &Database,
    released: impl FnOnce(),
) -> (Result<Vec<IndexJobId>, StorageError>, usize, Option<usize>) {
    thread::scope(|scope| {
        let (arrived, release) = db.park_next_maintenance_commit_for_test();
        let call = scope.spawn(|| {
            Database::arm_staging_at_write_end_for_test();
            let result = db.reclaim_failed_generations();
            (result, Database::take_staging_at_write_end_for_test())
        });
        assert_eq!(arrived.recv_timeout(BOUND), Ok(()));
        let held = staged(db);
        drop(release);
        released();
        let (result, at_end) = joined(call);
        (result, held, at_end)
    })
}

/// Lets a blocked commit go on when dropped, so a failed assertion never leaves it blocked.
struct Unblock<'a>(&'a FaultPlan);

impl Drop for Unblock<'_> {
    fn drop(&mut self) {
        self.0.release_blocked_commit();
    }
}

#[test]
fn both_lists_are_held_into_the_commit_and_the_frontier_is_freed_under_the_permit() {
    let (owned, plan) = planned("reclaim-commit");
    let db = owned.handle();
    let all = three(db);
    plan.arm_blocked_commit();
    // Owned by the last step, so it is dropped before the call is joined however the test ends.
    let unblock = Unblock(&plan);

    let (ids, held, at_end) = parked(db, move || {
        wait_until(|| unblock.0.blocked_commit_arrivals() == 1);
        assert_eq!(staged(db), LISTS + SLOT, "held at the native commit");
        drop(unblock);
    });

    let ids = ids.unwrap();
    assert_eq!((held, at_end), (LISTS + SLOT, Some(3 * 4 + SLOT)));
    assert_eq!(targets(db, &ids), all.map(|(i, g, _)| (i, g)));
    assert_eq!(staged(db), 0);
    owned.close().unwrap();
}

#[test]
fn a_failed_commit_changes_nothing_and_releases_both_lists() {
    let (owned, plan) = planned("reclaim-failed-commit");
    let db = owned.handle();
    three(db);
    let (before, in_use) = (untouched(db), db.governor().in_use());
    plan.arm_next_commit_failure();

    let (refused, held, at_end) = parked(db, || {});

    assert!(matches!(refused, Err(StorageError::Io(_))), "{refused:?}");
    assert_eq!((held, at_end), (LISTS + SLOT, Some(3 * 4 + SLOT)));
    assert_eq!(db.governor().in_use(), in_use);
    assert_eq!(untouched(db), before);
    owned.close().unwrap();
}

/// Cancels a queued call when dropped, so that a scope that unwinds can still join it.
struct CancelOnDrop<'a>(&'a CancellationToken);

impl Drop for CancelOnDrop<'_> {
    fn drop(&mut self) {
        self.0.cancel();
    }
}

/// Lists `db`'s failed generations behind a held writer, lets `change` alter them through that
/// writer, and returns the parked call's result and what it held.
fn changed_before_admission(
    db: &Database,
    change: impl FnOnce(&grax_storage::WriteTxn<'_>),
) -> (Result<Vec<IndexJobId>, StorageError>, usize, Option<usize>) {
    let token = CancellationToken::new();
    thread::scope(|scope| {
        let held = db.begin_write().unwrap();
        // The writer is consumed by its commit: only the token ends a call still queued then.
        let _cancel = CancelOnDrop(&token);
        let call = scope.spawn(|| {
            Database::arm_staging_at_write_end_for_test();
            let result = db.reclaim_failed_generations_controlled_for_test(&token);
            (result, Database::take_staging_at_write_end_for_test())
        });
        wait_until(|| db.write_waiter_count() == 1);
        let listed = staged(db);
        change(&held);
        held.commit().unwrap();
        let (result, at_end) = joined(call);
        (result, listed, at_end)
    })
}

#[test]
fn only_what_was_listed_and_is_still_failed_is_retired() {
    let owned = owned("reclaim-partly-stale");
    let db = owned.handle();
    let [retired, orphaned, kept] = three(db);
    let moved = failed(db, 4);
    let newcomer = std::cell::Cell::new(None);

    let (ids, listed, _) = changed_before_admission(db, |w| {
        w.set_index_catalog(retired.0, retired.1, &row(IndexState::Dropping, None))
            .unwrap();
        let missing = row(IndexState::Failed, Some(IndexJobId(99)));
        w.set_index_catalog(orphaned.0, orphaned.1, &missing)
            .unwrap();
        // The definition moves on while the row stays `Failed`.
        w.set_index_definition(LabelId(1), PropKeyId(4), moved.0, Generation(7))
            .unwrap();
        let index = w.next_index_id().unwrap();
        let generation = w.next_generation(index).unwrap();
        w.set_index_catalog(index, generation, &row(IndexState::Failed, Some(kept.2)))
            .unwrap();
        newcomer.set(Some((index, generation, kept.2)));
    });

    let newcomer = newcomer.get().unwrap();
    assert_eq!(listed, 4 * 12 + SLOT);
    assert_eq!(
        targets(db, &ids.unwrap()),
        [(kept.0, kept.1), (moved.0, moved.1)]
    );
    assert_eq!(state(db, orphaned), IndexState::Failed);
    assert_eq!(state(db, newcomer), IndexState::Failed);
    let read = db.snapshot_read().unwrap();
    assert_eq!(
        read.index_definition(1, 4).unwrap(),
        Some((moved.0, Generation(7))),
        "a mapping that moved on is left alone"
    );
    drop(read);
    // The newcomer is the next call's.
    let next = db.reclaim_failed_generations().unwrap();
    assert_eq!(targets(db, &next), [(newcomer.0, newcomer.1)]);
    owned.close().unwrap();
}

#[test]
fn a_wholly_stale_list_commits_nothing() {
    let owned = owned("reclaim-stale");
    let db = owned.handle();
    let all = three(db);
    let seq = std::cell::Cell::new(0);

    let (ids, listed, at_end) = changed_before_admission(db, |w| {
        for (index, generation, _) in all {
            w.set_index_catalog(index, generation, &row(IndexState::Dropping, None))
                .unwrap();
        }
        seq.set(db.commit_seq().unwrap() + 1);
    });

    assert_eq!(ids.unwrap(), vec![]);
    assert_eq!((listed, at_end), (LISTS + SLOT, Some(3 * 4 + SLOT)));
    assert_eq!(db.commit_seq().unwrap(), seq.get());
    assert_eq!(staged(db), 0);
    owned.close().unwrap();
}

#[test]
fn a_refused_or_cancelled_admission_releases_both_lists() {
    let owned = owned("reclaim-admission");
    let db = owned.handle();
    three(db);
    let (before, in_use) = (untouched(db), db.governor().in_use());

    db.refuse_next_maintenance_admission_for_test();
    let refused = db.reclaim_failed_generations();
    assert!(
        matches!(refused, Err(StorageError::Resource(ref limit))
            if limit.owner == MemoryOwner::WriteWaiter),
        "{refused:?}"
    );
    assert_eq!(staged(db), 0);

    let token = CancellationToken::new();
    thread::scope(|scope| {
        let held = db.begin_write().unwrap();
        let call = scope.spawn(|| db.reclaim_failed_generations_controlled_for_test(&token));
        wait_until(|| db.write_waiter_count() == 1);
        assert_eq!(staged(db), LISTS + SLOT);
        token.cancel();
        let cancelled = joined(call);
        assert!(
            matches!(cancelled, Err(StorageError::Cancelled)),
            "{cancelled:?}"
        );
        assert_eq!(staged(db), 0);
        held.rollback();
    });
    assert_eq!(db.governor().in_use(), in_use);
    assert_eq!(untouched(db), before);
    owned.close().unwrap();
}

#[test]
fn a_build_that_fails_before_the_lane_is_asked_for_waits_for_the_next_call() {
    let owned = owned("reclaim-gap");
    let db = owned.handle();
    let listed = [failed(db, 1), failed(db, 2)];
    let (made, newcomer) = std::sync::mpsc::channel();
    db.arm_reclaim_gap_hook_for_test(move |db| {
        // Both lists and the report slot are already reserved.
        assert_eq!(staged(db), 2 * 12 + SLOT);
        // A lane held across the gap fails the test instead of hanging it.
        let deadline = Some(grax_core::Deadline::after(BOUND));
        let w = db.begin_write_controlled(&CancellationToken::new(), deadline);
        w.expect("the lane is held in the gap").rollback();
        made.send(failed(db, 3)).unwrap();
    });

    let ids = db.reclaim_failed_generations().unwrap();

    let newcomer = newcomer.try_recv().unwrap();
    assert_eq!(targets(db, &ids), listed.map(|f| (f.0, f.1)));
    assert_eq!(state(db, newcomer), IndexState::Failed);
    let next = db.reclaim_failed_generations().unwrap();
    assert_eq!(targets(db, &next), [(newcomer.0, newcomer.1)]);
    assert_eq!(db.reclaim_failed_generations().unwrap(), vec![]);
    owned.close().unwrap();
}
