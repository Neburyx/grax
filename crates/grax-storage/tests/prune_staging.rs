//! Job history pruning lists what it will delete under `JobStaging` before it asks for the write
//! lane, checks that list again once admitted, and frees it before the lane passes on.
#![cfg(unix)]

mod bounded_support;

use bounded_support::lane_is_free;
use grax_core::{CancellationToken, Deadline, LabelId, MemoryOwner, PropKeyId, Reservation, Value};
use grax_storage::{
    CatalogRow, Database, FaultPlan, Generation, IndexId, IndexJobId, IndexReadProduct, IndexState,
    JobStatus, MemoryConfig, SegmentOutcome, StorageError, WriteLimits,
};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use std::collections::BTreeMap;
use std::thread::{self, ScopedJoinHandle};
use std::time::{Duration, Instant};

const PROP: PropKeyId = PropKeyId(1);
const BOUND: Duration = Duration::from_secs(10);
/// What a public call holds to report an unknown commit: one `StorageError`.
const SLOT: usize = 48;

type Owned = OwnedTemporaryDatabase<Database>;
type Ids = (IndexId, Generation);

fn limits(cap: u32) -> WriteLimits {
    WriteLimits {
        max_index_job_history: cap,
        ..WriteLimits::default()
    }
}

fn owned(tag: &str, cap: u32) -> Owned {
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
    OwnedTemporaryDatabase::create(&authority, |path| {
        Database::create_with_limits(path, limits(cap))
    })
    .unwrap()
}

fn run(db: &Database, job: IndexJobId) {
    let finished =
        (0..100).any(|_| db.run_index_job_segment(job, 100).unwrap() != SegmentOutcome::Progressed);
    assert!(finished, "job {job:?} did not finish");
}

fn definition(db: &Database, label: u32) -> Ids {
    let read = db.snapshot_read().unwrap();
    read.index_definition(label, PROP.get()).unwrap().unwrap()
}

/// A backfill that fails on a value it cannot encode: one terminal job its catalog row names.
fn failed(db: &Database, label: u32) -> (IndexJobId, Ids) {
    db.create_node(
        vec![LabelId(label)],
        BTreeMap::from([(PROP, Value::Map(Default::default()))]),
    )
    .unwrap();
    let job = db.create_index(LabelId(label), PROP).unwrap();
    run(db, job);
    (job, definition(db, label))
}

/// Two more terminal jobs: a cancelled create and its finished cleanup.
fn cycle(db: &Database, label: u32) -> [IndexJobId; 2] {
    let create = db.create_index(LabelId(label), PROP).unwrap();
    let cleanup = db.drop_index(LabelId(label), PROP).unwrap();
    run(db, cleanup);
    [create, cleanup]
}

fn status(db: &Database, job: IndexJobId) -> Option<JobStatus> {
    let read = db.snapshot_read().unwrap();
    read.index_job(job.get())
        .unwrap()
        .map(|record| record.status)
}

fn present<const N: usize>(db: &Database, jobs: [IndexJobId; N]) -> [bool; N] {
    jobs.map(|job| status(db, job).is_some())
}

fn staged(db: &Database) -> usize {
    db.governor().in_use_by(MemoryOwner::JobStaging)
}

/// Takes every free byte of the governor but `free`.
fn leave(db: &Database, free: usize) -> Reservation {
    let gov = db.governor();
    gov.try_reserve(MemoryOwner::Query, gov.cap() - gov.in_use() - free)
        .unwrap()
}

/// The reservations one call makes, with the total held after each.
fn logged(call: impl FnOnce()) -> Vec<(&'static str, usize)> {
    Database::arm_staging_log_for_test(8, None);
    call();
    Database::take_staging_log_for_test().unwrap()
}

fn wait_until(mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + BOUND;
    while !done() {
        assert!(Instant::now() < deadline, "not reached within the bound");
        thread::sleep(Duration::from_millis(1));
    }
}

fn joined<T>(handle: ScopedJoinHandle<'_, T>) -> T {
    wait_until(|| handle.is_finished());
    handle.join().unwrap()
}

/// Runs `hook` in the gap before the first chunk, checking around it that the lane is free: held
/// across the gap, or kept by a commit the hook made, it would otherwise hang the call.
fn in_first_gap(db: &Database, hook: impl FnOnce(&Database) + Send + 'static) {
    db.arm_prune_gap_hook_for_test(move |db| {
        lane_is_free(db);
        hook(db);
        lane_is_free(db);
    });
}

/// One failed generation and one cycle under a bound of nothing: three terminal jobs, one of them
/// named, so the references are 4 bytes and the list to delete 8.
fn three(db: &Database) -> (IndexJobId, [IndexJobId; 2]) {
    (failed(db, 1).0, cycle(db, 2))
}

#[test]
fn the_references_and_then_the_list_are_reserved_and_both_released() {
    let owned = owned("staging-peak", 0);
    let db = owned.handle();
    let (named, cycled) = three(db);

    let log = logged(|| assert_eq!(db.prune_index_job_history().unwrap(), 2));

    assert_eq!(
        log,
        [
            ("prune references", 4),
            ("prune scope", 12),
            ("report slot", 8 + SLOT)
        ]
    );
    assert_eq!(staged(db), 0);
    assert_eq!(present(db, cycled), [false, false]);
    assert_eq!(present(db, [named]), [true]);
    owned.close().unwrap();
}

#[test]
fn with_nothing_named_only_the_list_is_reserved() {
    let owned = owned("staging-unnamed", 1);
    let db = owned.handle();
    cycle(db, 1);
    cycle(db, 2);

    let log = logged(|| assert_eq!(db.prune_index_job_history().unwrap(), 3));

    assert_eq!(log, [("prune scope", 12), ("report slot", 12 + SLOT)]);
    assert_eq!(staged(db), 0);
    owned.close().unwrap();
}

#[test]
fn a_list_that_does_not_fit_is_refused_whole_and_one_that_fits_needs_no_pending_bytes() {
    let owned = owned("staging-fit", 0);
    let db = owned.handle();
    let (named, cycled) = three(db);
    let (rows, seq) = (db.store_rows_for_test().unwrap(), db.commit_seq().unwrap());

    // What a node larger than the room left charges, measured with memory to spare.
    let node = || BTreeMap::from([(PROP, Value::Str("x".repeat(1024)))]);
    let w = db.begin_write().unwrap();
    w.create_node(vec![], node()).unwrap();
    let pending = db.governor().in_use_by(MemoryOwner::WriteOverlay);
    drop(w);

    for (free, requested) in [(3, 4), (11, 8)] {
        let squeeze = leave(db, free);
        let held = db.governor().in_use();
        let refused = db.prune_index_job_history();
        assert!(
            matches!(
                refused,
                Err(StorageError::Resource(ref limit))
                    if limit.owner == MemoryOwner::JobStaging && limit.requested == requested
            ),
            "{free} free: {refused:?}"
        );
        assert_eq!(db.governor().in_use(), held);
        assert_eq!(db.store_rows_for_test().unwrap(), rows);
        assert_eq!(db.commit_seq().unwrap(), seq);
        drop(squeeze);
    }

    // The list of 8 and the slot; the 4 reference bytes are gone before the slot is taken.
    let _squeeze = leave(db, 8 + SLOT);
    let held = db.governor().in_use();
    let w = db.begin_write().unwrap();
    let refused = w.create_node(vec![], node());
    assert!(
        matches!(
            refused,
            Err(StorageError::Resource(ref limit))
                if limit.owner == MemoryOwner::WriteOverlay
                    && limit.requested == pending
                    && limit.in_use == held
        ),
        "{refused:?}"
    );
    drop(w);
    assert_eq!(db.prune_index_job_history().unwrap(), 2);
    assert_eq!(db.governor().in_use(), held);
    assert_eq!(present(db, cycled), [false, false]);
    assert_eq!(present(db, [named]), [true]);
    owned.close().unwrap();
}

#[test]
fn at_the_bound_nothing_is_reserved() {
    let owned = owned("staging-at-bound", 2);
    let db = owned.handle();
    cycle(db, 1);
    let _squeeze = leave(db, 0);

    let log = logged(|| assert_eq!(db.prune_index_job_history().unwrap(), 0));

    assert_eq!(log, []);
    owned.close().unwrap();
}

#[test]
fn only_named_records_above_the_bound_ask_for_no_lane() {
    let owned = owned("staging-all-named", 1);
    let db = owned.handle();
    failed(db, 1);
    failed(db, 2);
    let seq = db.commit_seq().unwrap();
    db.refuse_next_maintenance_admission_for_test();

    let log = logged(|| assert_eq!(db.prune_index_job_history().unwrap(), 0));

    assert_eq!(log, [("prune references", 8)]);
    assert_eq!(staged(db), 0);
    assert_eq!(db.commit_seq().unwrap(), seq);
    let refused = db.reclaim_failed_generations();
    assert!(
        matches!(refused, Err(StorageError::Resource(_))),
        "the armed refusal was not used: {refused:?}"
    );
    owned.close().unwrap();
}

#[test]
fn a_bound_met_between_capture_and_admission_deletes_nothing() {
    let owned = owned("staging-met", 2);
    let db = owned.handle();
    let (named, _) = failed(db, 1);
    let cycled = cycle(db, 2);
    in_first_gap(db, |db| {
        db.reclaim_failed_generations().unwrap();
        // That call committed: the next one needs the lane back.
        lane_is_free(db);
        assert_eq!(db.prune_index_job_history().unwrap(), 1);
    });

    assert_eq!(db.prune_index_job_history().unwrap(), 0);

    assert_eq!(present(db, [named]), [false]);
    assert_eq!(present(db, cycled), [true, true]);
    owned.close().unwrap();
}

#[test]
fn a_record_that_becomes_deletable_after_capture_is_left() {
    let owned = owned("staging-newly-eligible", 1);
    let db = owned.handle();
    let (named, _) = failed(db, 1);
    let cycled = cycle(db, 2);
    in_first_gap(db, |db| {
        db.reclaim_failed_generations().unwrap();
    });

    assert_eq!(db.prune_index_job_history().unwrap(), 2);

    assert_eq!(present(db, [named]), [true]);
    assert_eq!(present(db, cycled), [false, false]);
    owned.close().unwrap();
}

#[test]
fn a_record_named_after_capture_is_kept() {
    let owned = owned("staging-newly-named", 1);
    let db = owned.handle();
    let cycled = cycle(db, 1);
    let named = cycled[0];
    in_first_gap(db, move |db| {
        let w = db.begin_write().unwrap();
        let index_id = w.next_index_id().unwrap();
        let generation = w.next_generation(index_id).unwrap();
        let row = CatalogRow {
            state: IndexState::Failed,
            error: None,
            watermark: None,
            job_id: Some(named),
        };
        w.set_index_catalog(index_id, generation, &row).unwrap();
        w.commit().unwrap();
    });

    assert_eq!(db.prune_index_job_history().unwrap(), 0);

    assert_eq!(present(db, cycled), [true, true]);
    owned.close().unwrap();
}

#[test]
fn a_captured_record_that_is_already_gone_is_not_counted_as_deleted() {
    let owned = owned("staging-gone", 1);
    let db = owned.handle();
    let cycled = cycle(db, 1);
    let (seq_after_hook, hook_seq) = std::sync::mpsc::channel();
    in_first_gap(db, move |db| {
        assert_eq!(db.prune_index_job_history().unwrap(), 1);
        // That call committed: what follows needs the lane back.
        lane_is_free(db);
        cycle(db, 2);
        seq_after_hook.send(db.commit_seq().unwrap()).unwrap();
    });

    assert_eq!(db.prune_index_job_history().unwrap(), 0);

    assert_eq!(db.commit_seq().unwrap(), hook_seq.try_recv().unwrap());
    assert_eq!(present(db, cycled), [false, true]);
    owned.close().unwrap();
}

/// Returns a terminal job's record to `Building` through the raw setter.
fn revive(db: &Database, job: IndexJobId) {
    let read = db.snapshot_read().unwrap();
    let mut record = read.index_job(job.get()).unwrap().unwrap();
    drop(read);
    record.status = JobStatus::Building;
    let w = db.begin_write().unwrap();
    w.set_index_job(job, &record).unwrap();
    w.commit().unwrap();
}

#[test]
fn a_captured_record_that_is_no_longer_terminal_is_kept() {
    let owned = owned("staging-revived", 2);
    let db = owned.handle();
    let first = cycle(db, 1);
    // A third terminal job, so that the capture lists the oldest one.
    let failed_job = failed(db, 2).0;
    in_first_gap(db, move |db| {
        revive(db, first[0]);
        cycle(db, 3);
    });

    assert_eq!(db.prune_index_job_history().unwrap(), 0);

    assert_eq!(status(db, first[0]), Some(JobStatus::Building));
    assert_eq!(present(db, [first[1], failed_job]), [true, true]);
    owned.close().unwrap();
}

#[test]
fn a_smaller_excess_at_admission_limits_the_deletions() {
    let owned = owned("staging-shrunk", 2);
    let db = owned.handle();
    let [first, second] = cycle(db, 1);
    let [third, fourth] = cycle(db, 2);
    // Two are listed; the history then exceeds the bound by one.
    in_first_gap(db, move |db| revive(db, third));

    assert_eq!(db.prune_index_job_history().unwrap(), 1);

    assert_eq!(
        [first, second, third, fourth].map(|job| status(db, job)),
        [
            None,
            Some(JobStatus::Removed),
            Some(JobStatus::Building),
            Some(JobStatus::Removed)
        ]
    );
    owned.close().unwrap();
}

/// Parks `call` with its writes done, queues a writer behind it, runs `released` once the call is
/// let go, and returns the call's result, the total held while parked, the total the writer read on
/// admission and the total noted as the call's transaction ended.
fn handed_over(
    db: &Database,
    call: impl FnOnce() -> Result<u64, StorageError> + Send,
    released: impl FnOnce(),
) -> (Result<u64, StorageError>, usize, usize, Option<usize>) {
    thread::scope(|scope| {
        let (arrived, release) = db.park_next_maintenance_commit_for_test();
        let caller = scope.spawn(move || {
            Database::arm_staging_at_write_end_for_test();
            let result = call();
            (result, Database::take_staging_at_write_end_for_test())
        });
        assert_eq!(arrived.recv_timeout(BOUND), Ok(()));
        let parked = staged(db);
        let writer = scope.spawn(|| {
            let deadline = Some(Deadline::after(BOUND));
            let w = db.begin_write_controlled(&CancellationToken::new(), deadline);
            let w = w.expect("the lane was not handed on");
            let seen = staged(db);
            w.rollback();
            seen
        });
        wait_until(|| db.write_waiter_count() == 1);
        drop(release);
        released();
        let (result, at_end) = joined(caller);
        (result, parked, joined(writer), at_end)
    })
}

/// [`owned`] under a bound of nothing, with its commits under the test's control.
fn planned(tag: &str) -> (Owned, FaultPlan) {
    let plan = FaultPlan::new();
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| {
        Database::create_with_fault_plan_and_config_for_test(
            path,
            plan.clone(),
            limits(0),
            MemoryConfig::default(),
        )
    })
    .unwrap();
    (owned, plan)
}

/// Lets a blocked commit go on when dropped, so a failed assertion never leaves it blocked.
struct Unblock<'a>(&'a FaultPlan);

impl Drop for Unblock<'_> {
    fn drop(&mut self) {
        self.0.release_blocked_commit();
    }
}

#[test]
fn the_list_is_held_into_the_commit_and_freed_before_the_lane_passes_on() {
    let (owned, plan) = planned("staging-commit");
    let db = owned.handle();
    three(db);
    plan.arm_blocked_commit();
    // Owned by the last step, so it is dropped before the threads are joined however the test ends.
    let unblock = Unblock(&plan);

    let (result, parked, seen, at_end) = handed_over(
        db,
        || db.prune_index_job_history(),
        move || {
            wait_until(|| unblock.0.blocked_commit_arrivals() == 1);
            assert_eq!(staged(db), 8 + SLOT, "held at the native commit");
            drop(unblock);
        },
    );

    assert_eq!(result.unwrap(), 2);
    assert_eq!(parked, 8 + SLOT, "the references are already gone");
    assert_eq!(at_end, Some(SLOT), "the list is freed, the slot remains");
    assert!(
        seen == 0 || seen == SLOT,
        "the list outlived the lane: {seen}"
    );
    owned.close().unwrap();
}

#[test]
fn the_list_is_freed_before_a_rollback_hands_the_lane_on() {
    let owned = owned("staging-rollback", 2);
    let db = owned.handle();
    failed(db, 1);
    let [create, _] = cycle(db, 2);
    // Leaves the oldest job the call listed non-terminal, and the history no longer above the bound.
    in_first_gap(db, move |db| revive(db, create));

    let (result, parked, seen, at_end) = handed_over(db, || db.prune_index_job_history(), || {});

    assert_eq!(result.unwrap(), 0);
    assert_eq!(parked, 4 + SLOT);
    assert_eq!(at_end, Some(SLOT), "the list is freed, the slot remains");
    assert!(
        seen == 0 || seen == SLOT,
        "the list outlived the lane: {seen}"
    );
    owned.close().unwrap();
}

#[test]
fn a_failed_commit_changes_nothing_and_frees_the_list_first() {
    let (owned, plan) = planned("staging-failed-commit");
    let db = owned.handle();
    three(db);
    let (rows, seq) = (db.store_rows_for_test().unwrap(), db.commit_seq().unwrap());
    let held = db.governor().in_use();
    plan.arm_next_commit_failure();

    let (refused, parked, seen, at_end) = handed_over(db, || db.prune_index_job_history(), || {});

    assert!(matches!(refused, Err(StorageError::Io(_))), "{refused:?}");
    assert_eq!((parked, at_end), (8 + SLOT, Some(SLOT)));
    assert!(
        seen == 0 || seen == SLOT,
        "the list outlived the lane: {seen}"
    );
    assert_eq!(db.governor().in_use(), held);
    assert_eq!(db.store_rows_for_test().unwrap(), rows);
    assert_eq!(db.commit_seq().unwrap(), seq);
    owned.close().unwrap();
}

#[test]
fn a_refused_or_cancelled_admission_frees_the_list_and_changes_nothing() {
    let owned = owned("staging-admission", 0);
    let db = owned.handle();
    three(db);
    let (rows, seq) = (db.store_rows_for_test().unwrap(), db.commit_seq().unwrap());
    let held = db.governor().in_use();

    db.refuse_next_maintenance_admission_for_test();
    let refused = db.prune_index_job_history();
    assert!(
        matches!(refused, Err(StorageError::Resource(_))),
        "{refused:?}"
    );
    assert_eq!(db.governor().in_use(), held);

    let cancel = CancellationToken::new();
    let refused = thread::scope(|scope| {
        let holder = db.begin_write().unwrap();
        let caller = scope.spawn(|| db.prune_index_job_history_controlled_for_test(&cancel));
        wait_until(|| db.write_waiter_count() == 1);
        assert_eq!(
            staged(db),
            8 + SLOT,
            "the list and the slot are held while queued"
        );
        cancel.cancel();
        wait_until(|| caller.is_finished());
        holder.rollback();
        joined(caller)
    });

    assert!(
        matches!(refused, Err(StorageError::Cancelled)),
        "{refused:?}"
    );
    assert_eq!(db.governor().in_use(), held);
    assert_eq!(db.store_rows_for_test().unwrap(), rows);
    assert_eq!(db.commit_seq().unwrap(), seq);
    owned.close().unwrap();
}
