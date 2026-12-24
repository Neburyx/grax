//! Job history pruning deletes in as many transactions as the write limits ask for, releases the
//! write lane between them, and counts exactly the records its own commits deleted.
#![cfg(unix)]

mod bounded_support;

use bounded_support::{lane_is_free, Scheduler};
use grax_core::{CancellationToken, Deadline, LabelId, MemoryOwner, PropKeyId, Reservation};
use grax_storage::{
    CatalogRow, CommitOutcome, Database, FaultPlan, FaultStatusKind, Generation, IndexId,
    IndexJobId, IndexState, JobKind, JobRecord, JobStatus, MaintenanceProgress, MemoryConfig,
    SchedulerConfig, StorageError, WriteLimits,
};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::{mpsc, Arc};
use std::thread;
use std::time::{Duration, Instant};

const BOUND: Duration = Duration::from_secs(10);
/// What a public call holds to report where it stopped: one `StorageError`.
const SLOT: usize = 48;
/// The record left running, older than every finished one.
const ACTIVE: u32 = 1;

type Owned = OwnedTemporaryDatabase<Arc<Database>>;
/// Every row of each family Grax writes.
type Rows = Vec<(&'static str, Vec<(Vec<u8>, Vec<u8>)>)>;

fn limits(cap: u32, mutations: u64) -> WriteLimits {
    WriteLimits {
        max_index_job_history: cap,
        max_write_mutations: mutations,
        ..WriteLimits::default()
    }
}

fn put_job(db: &Database, id: u32, status: JobStatus) {
    let record = JobRecord {
        kind: JobKind::Create,
        index_id: IndexId(1),
        generation: Generation(1),
        label: LabelId(1),
        prop: PropKeyId(1),
        status,
        error: None,
        progress: None,
    };
    let w = db.begin_write().unwrap();
    w.set_index_job(IndexJobId(id), &record).unwrap();
    w.commit().unwrap();
}

/// One running record and `finished` terminal ones after it, ids 2 on.
fn seed(db: &Database, finished: u32) {
    put_job(db, ACTIVE, JobStatus::Building);
    for id in 2..2 + finished {
        put_job(db, id, JobStatus::Removed);
    }
}

/// A store under a history bound of `cap` whose chunks take `per_chunk` records.
fn seeded(tag: &str, cap: u32, per_chunk: u64, finished: u32) -> (Owned, FaultPlan) {
    let plan = FaultPlan::new();
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| {
        let memory = MemoryConfig::default();
        let limits = limits(cap, per_chunk);
        Database::create_with_fault_plan_and_config_for_test(path, plan.clone(), limits, memory)
            .map(Arc::new)
    })
    .unwrap();
    seed(owned.handle(), finished);
    (owned, plan)
}

/// A store seeded under the default limits and reopened under `under`.
fn reopened(tag: &str, under: WriteLimits, finished: u32) -> Owned {
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
    OwnedTemporaryDatabase::create(&authority, |path| {
        let db = Database::create(path)?;
        seed(&db, finished);
        drop(db);
        Database::open_with_limits(path, under).map(Arc::new)
    })
    .unwrap()
}

/// The ids of the job records left, of those up to `last`.
fn left(db: &Database, last: u32) -> Vec<u32> {
    let read = db.snapshot_read().unwrap();
    (ACTIVE..=last)
        .filter(|id| read.index_job(*id).unwrap().is_some())
        .collect()
}

fn state(db: &Database) -> (impl PartialEq + std::fmt::Debug, u64) {
    (db.store_rows_for_test().unwrap(), db.commit_seq().unwrap())
}

fn staged(db: &Database) -> usize {
    db.governor().in_use_by(MemoryOwner::JobStaging)
}

/// Runs `hook` in the gap after `chunks` commits, with the lane free.
fn in_gap(db: &Database, chunks: u64, hook: impl FnOnce(&Database) + Send + 'static) {
    db.arm_prune_gap_hook_at_for_test(chunks, move |db| {
        lane_is_free(db);
        hook(db);
    });
}

/// The report of a call that stopped after `pruned` deletions, with its cause.
fn stopped_after(result: Result<u64, StorageError>, pruned: u64) -> StorageError {
    match result {
        Err(StorageError::PartialCompletion {
            done,
            outcome,
            cause,
        }) => {
            assert_eq!(done, MaintenanceProgress::Pruned(pruned));
            assert_eq!(outcome, CommitOutcome::Definite);
            *cause
        }
        other => panic!("{other:?}"),
    }
}

fn wait_until(mut reached: impl FnMut() -> bool) {
    let end = Instant::now() + BOUND;
    while !reached() {
        assert!(Instant::now() < end, "not reached within the bound");
        thread::yield_now();
    }
}

/// `finished` records go in `commits` chunks, the first taking the `first` oldest, and the running
/// one stays.
fn prunes_in(owned: Owned, finished: u32, first: u32, commits: u64) {
    let db = owned.handle();
    let (seen, at_first_gap) = mpsc::channel();
    in_gap(db, 1, move |db| seen.send(left(db, finished + 1)).unwrap());
    let seq = db.commit_seq().unwrap();

    assert_eq!(db.prune_index_job_history().unwrap(), u64::from(finished));

    let after_one: Vec<u32> = [ACTIVE]
        .into_iter()
        .chain(2 + first..2 + finished)
        .collect();
    assert_eq!(at_first_gap.try_recv(), Ok(after_one));
    assert_eq!(db.commit_seq().unwrap() - seq, commits);
    assert_eq!(left(db, finished + 1), [ACTIVE]);
    assert_eq!(staged(db), 0);
    owned.close().unwrap();
}

#[test]
fn a_chunk_takes_as_many_deletions_as_the_mutation_limit_admits() {
    prunes_in(seeded("chunk-mutations-16", 0, 16, 32).0, 32, 16, 2);
    prunes_in(seeded("chunk-mutations-15", 0, 15, 32).0, 32, 15, 3);
}

#[test]
fn a_chunk_takes_as_many_deletions_as_the_byte_limit_admits() {
    for (tag, bytes, first, commits) in
        [("chunk-bytes-64", 64, 16, 2), ("chunk-bytes-63", 63, 15, 3)]
    {
        let under = WriteLimits {
            max_write_bytes: bytes,
            ..limits(0, 1_000)
        };
        prunes_in(reopened(tag, under, 32), 32, first, commits);
    }
}

#[test]
fn limits_below_one_deletion_refuse_the_call_and_delete_nothing() {
    let none = limits(0, 0);
    let short = WriteLimits {
        max_write_bytes: 3,
        ..limits(0, 1_000)
    };
    for (tag, under) in [("chunk-no-mutation", none), ("chunk-three-bytes", short)] {
        let owned = reopened(tag, under, 2);
        let db = owned.handle();
        let before = state(db);

        let refused = db.prune_index_job_history();

        assert!(
            matches!(refused, Err(StorageError::WriteTooLarge { .. })),
            "{refused:?}"
        );
        assert!(state(db) == before, "something was committed");
        assert_eq!(staged(db), 0);
        owned.close().unwrap();
    }
}

/// Six finished records in chunks of two, stopped at the second by what `arm` sets up in the gap:
/// the report counts the first chunk alone, and a later call finishes.
fn stops_at_the_second_chunk(
    tag: &str,
    arm: impl FnOnce(&Database, &FaultPlan, &CancellationToken) + Send + 'static,
) -> StorageError {
    let (owned, plan) = seeded(tag, 0, 2, 6);
    let db = owned.handle();
    let cancel = CancellationToken::new();
    let token = cancel.clone();
    in_gap(db, 1, move |db| arm(db, &plan, &token));
    let seq = db.commit_seq().unwrap();

    let result = db.prune_index_job_history_controlled_for_test(&cancel);

    let cause = stopped_after(result, 2);
    assert_eq!(db.commit_seq().unwrap(), seq + 1);
    assert_eq!(left(db, 7), [ACTIVE, 4, 5, 6, 7]);
    assert_eq!(staged(db), 0);
    assert_eq!(db.prune_index_job_history().unwrap(), 4);
    assert_eq!(left(db, 7), [ACTIVE]);
    owned.close().unwrap();
    cause
}

#[test]
fn a_refused_admission_after_a_chunk_reports_the_chunk() {
    let cause = stops_at_the_second_chunk("chunk-refused", |db, _, _| {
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
    let cause = stops_at_the_second_chunk("chunk-fault", |_, plan, _| {
        Database::arm_staging_at_write_end_for_test();
        plan.arm_next_commit_failure();
    });
    assert!(matches!(cause, StorageError::Io(_)), "{cause:?}");
    // The list was freed before the failed chunk gave up its permit.
    assert_eq!(Database::take_staging_at_write_end_for_test(), Some(SLOT));
}

#[test]
fn a_refusal_after_a_chunk_reports_the_chunk() {
    let (owned, plan) = seeded("chunk-latched", 0, 2, 6);
    let db = owned.handle();
    let cancel = CancellationToken::new();
    let token = cancel.clone();
    let (seen, in_the_gap) = mpsc::channel();
    in_gap(db, 1, move |db| {
        plan.arm_next_commit_failure_with_status(
            FaultStatusKind::Io,
            "IO error: No space left on device: planted",
        );
        let failed = db.create_node(vec![], Default::default());
        assert!(matches!(failed, Err(StorageError::NoSpace)), "{failed:?}");
        // A cancelled wait must not hide the refusal.
        token.cancel();
        seen.send(state(db)).unwrap();
    });

    let result = db.prune_index_job_history_controlled_for_test(&cancel);

    let cause = stopped_after(result, 2);
    assert!(
        matches!(&cause, StorageError::WriteRefused { cause }
            if matches!(**cause, StorageError::NoSpace)),
        "{cause:?}"
    );
    assert!(state(db) == in_the_gap.try_recv().unwrap());
    assert_eq!(left(db, 7), [ACTIVE, 4, 5, 6, 7]);
    assert_eq!(staged(db), 0);
    owned.close().unwrap();
}

#[test]
fn a_panic_at_a_chunks_commit_frees_the_list_before_the_lane() {
    let (owned, plan) = seeded("chunk-panic", 0, 2, 6);
    let db = owned.handle();
    let armed = plan.clone();
    // The second of three chunks, so the list would have been kept.
    in_gap(db, 1, move |_| {
        Database::arm_staging_at_write_end_for_test();
        armed.configure_panic_at_durability_stage("injected at a chunk's commit");
        armed.arm_panic_at_durability_stage();
    });

    let unwound = catch_unwind(AssertUnwindSafe(|| db.prune_index_job_history()));

    let payload = unwound.expect_err("the commit did not panic");
    assert_eq!(
        payload.downcast_ref::<String>().map(String::as_str),
        Some("injected at a chunk's commit")
    );
    assert_eq!(Database::take_staging_at_write_end_for_test(), Some(SLOT));
    assert_eq!(staged(db), 0);
    lane_is_free(db);
    owned.close().unwrap();
}

#[test]
fn a_cancellation_in_the_gap_reports_the_chunk() {
    let cause = stops_at_the_second_chunk("chunk-cancel-gap", |_, _, cancel| cancel.cancel());
    assert!(matches!(cause, StorageError::Cancelled), "{cause:?}");
}

#[test]
fn a_cancellation_while_queued_for_a_later_chunk_reports_the_earlier_one() {
    let (owned, _) = seeded("chunk-cancel-queued", 0, 2, 6);
    let db = owned.handle();
    let cancel = CancellationToken::new();
    let (in_the_gap, arrived) = mpsc::channel();
    let (go_on, released) = mpsc::channel();
    in_gap(db, 1, move |_| {
        in_the_gap.send(()).unwrap();
        released.recv_timeout(BOUND).unwrap();
    });

    let result = thread::scope(|scope| {
        let caller = scope.spawn(|| db.prune_index_job_history_controlled_for_test(&cancel));
        arrived.recv_timeout(BOUND).unwrap();
        // Declared here, so a failed assertion releases it before the caller is joined.
        let deadline = Some(Deadline::after(BOUND));
        let holder = db.begin_write_controlled(&CancellationToken::new(), deadline);
        let holder = holder.expect("the lane is free in the gap");
        go_on.send(()).unwrap();
        wait_until(|| db.write_waiter_count() == 1);
        assert_eq!(
            staged(db),
            24 + SLOT,
            "the list and the slot are held while queued"
        );
        cancel.cancel();
        wait_until(|| caller.is_finished());
        holder.rollback();
        caller.join().unwrap()
    });

    let cause = stopped_after(result, 2);
    assert!(matches!(cause, StorageError::Cancelled), "{cause:?}");
    assert_eq!(left(db, 7), [ACTIVE, 4, 5, 6, 7]);
    assert_eq!(staged(db), 0);
    owned.close().unwrap();
}

#[test]
fn the_list_and_the_slot_are_held_between_chunks_and_the_list_goes_with_the_last() {
    let (owned, _) = seeded("chunk-held", 0, 2, 4);
    let db = owned.handle();
    let (seen, gaps) = mpsc::channel();
    let at_first = seen.clone();
    in_gap(db, 0, move |db| {
        at_first.send(staged(db)).unwrap();
        in_gap(db, 1, move |db| {
            seen.send(staged(db)).unwrap();
            Database::arm_staging_at_write_end_for_test();
        });
    });

    assert_eq!(db.prune_index_job_history().unwrap(), 4);

    assert_eq!([gaps.try_recv(), gaps.try_recv()], [Ok(16 + SLOT); 2]);
    assert_eq!(Database::take_staging_at_write_end_for_test(), Some(SLOT));
    assert_eq!(staged(db), 0);
    owned.close().unwrap();
}

#[test]
fn a_call_without_room_for_the_slot_deletes_no_chunk() {
    let (owned, _) = seeded("chunk-no-slot", 0, 2, 6);
    let db = owned.handle();
    let before = state(db);
    let gov = db.governor();
    let occupied: Reservation = gov
        .try_reserve(
            MemoryOwner::Query,
            gov.cap() - gov.in_use() - (24 + SLOT - 1),
        )
        .unwrap();

    let refused = db.prune_index_job_history();

    assert!(
        matches!(refused, Err(StorageError::Resource(ref limit))
            if limit.owner == MemoryOwner::JobStaging && limit.requested == SLOT),
        "{refused:?}"
    );
    assert!(state(db) == before, "something was committed");
    drop(occupied);
    owned.close().unwrap();
}

#[test]
fn the_count_leaves_out_what_another_call_deleted_between_chunks() {
    let (owned, _) = seeded("chunk-interloper", 0, 2, 8);
    let db = owned.handle();
    let (theirs, their_result) = mpsc::channel();
    in_gap(db, 1, move |db| {
        // Another call takes one chunk of what is left and is cancelled before its second.
        let cancel = CancellationToken::new();
        let token = cancel.clone();
        in_gap(db, 1, move |_| token.cancel());
        let result = db.prune_index_job_history_controlled_for_test(&cancel);
        theirs.send(result).unwrap();
        lane_is_free(db);
    });

    assert_eq!(db.prune_index_job_history().unwrap(), 6);

    stopped_after(their_result.try_recv().unwrap(), 2);
    assert_eq!(left(db, 9), [ACTIVE]);
    owned.close().unwrap();
}

#[test]
fn a_full_prune_between_chunks_leaves_this_call_nothing_below_the_bound() {
    let (owned, _) = seeded("chunk-full-prune", 3, 2, 8);
    let db = owned.handle();
    let (theirs, their_count) = mpsc::channel();
    in_gap(db, 1, move |db| {
        // The nested call takes two chunks: the lane is checked between them and after them.
        in_gap(db, 1, |_| {});
        theirs.send(db.prune_index_job_history().unwrap()).unwrap();
        lane_is_free(db);
    });
    let seq = db.commit_seq().unwrap();

    assert_eq!(db.prune_index_job_history().unwrap(), 2);

    assert_eq!(their_count.try_recv(), Ok(3));
    assert_eq!(
        db.commit_seq().unwrap() - seq,
        3,
        "one chunk here, two there"
    );
    assert_eq!(left(db, 9), [ACTIVE, 7, 8, 9]);
    owned.close().unwrap();
}

#[test]
fn each_chunk_counts_the_history_again() {
    let (owned, _) = seeded("chunk-recount", 2, 2, 6);
    let db = owned.handle();
    // Two records the call never listed stop being terminal, which leaves the history at the bound.
    in_gap(db, 1, |db| {
        put_job(db, 6, JobStatus::Building);
        put_job(db, 7, JobStatus::Building);
    });

    assert_eq!(db.prune_index_job_history().unwrap(), 2);

    assert_eq!(left(db, 7), [ACTIVE, 4, 5, 6, 7]);
    assert_eq!(staged(db), 0);
    owned.close().unwrap();
}

#[test]
fn each_chunk_reads_the_references_again_and_takes_no_newcomer() {
    let (owned, _) = seeded("chunk-reprotect", 0, 2, 6);
    let db = owned.handle();
    in_gap(db, 1, |db| {
        let failed = CatalogRow {
            state: IndexState::Failed,
            error: None,
            watermark: None,
            job_id: Some(IndexJobId(5)),
        };
        let w = db.begin_write().unwrap();
        w.set_index_catalog(IndexId(1), Generation(1), &failed)
            .unwrap();
        w.commit().unwrap();
        put_job(db, 100, JobStatus::Removed);
    });

    assert_eq!(db.prune_index_job_history().unwrap(), 5);

    assert_eq!(left(db, 100), [ACTIVE, 5, 100]);
    owned.close().unwrap();
}

#[test]
fn shutting_down_between_chunks_ends_the_scheduler_without_a_failure() {
    let (owned, _) = seeded("chunk-shutdown", 0, 2, 6);
    let db = owned.handle();
    let (in_the_gap, arrived) = mpsc::channel();
    let (go_on, released) = mpsc::channel::<()>();
    in_gap(db, 1, move |_| {
        in_the_gap.send(()).unwrap();
        let _ = released.recv_timeout(BOUND);
    });
    let config = SchedulerConfig {
        poll_interval: Duration::from_secs(3600),
        base_backoff: Duration::from_secs(3600),
        max_backoff: Duration::from_secs(3600),
        ..SchedulerConfig::default()
    };
    let mut scheduler = Scheduler::spawn(db, config);
    arrived.recv_timeout(BOUND).unwrap();

    scheduler.begin_shutdown();
    go_on.send(()).unwrap();
    scheduler.stop();

    assert_eq!(scheduler.consecutive_failures(), 0);
    assert_eq!(left(db, 7), [ACTIVE, 4, 5, 6, 7]);
    assert_eq!(staged(db), 0);
    drop(scheduler);
    owned.close().unwrap();
}

#[test]
fn a_commit_that_applied_and_failed_is_left_out_of_the_count() {
    let (owned, plan) = seeded("chunk-after-commit", 0, 2, 6);
    let db = owned.handle();
    in_gap(db, 1, move |_| plan.arm_after_commit_failure());
    let seq = db.commit_seq().unwrap();

    let result = db.prune_index_job_history();

    let Err(StorageError::PartialCompletion {
        done,
        outcome,
        cause,
    }) = result
    else {
        panic!("{result:?}");
    };
    assert_eq!(done, MaintenanceProgress::Pruned(2));
    assert_eq!(outcome, CommitOutcome::Unknown);
    assert!(
        matches!(&*cause, StorageError::Io(m) if m.contains("after the commit")),
        "{cause:?}"
    );
    // The failed chunk landed all the same.
    assert_eq!(db.commit_seq().unwrap(), seq + 2);
    assert_eq!(left(db, 7), [ACTIVE, 6, 7]);
    assert_eq!(staged(db), 0);
    assert_eq!(db.prune_index_job_history().unwrap(), 2);
    assert_eq!(left(db, 7), [ACTIVE]);
    assert_eq!(db.commit_seq().unwrap(), seq + 3);
    owned.close().unwrap();
}

#[test]
fn a_stopped_call_counts_its_own_deletions_and_not_an_interlopers() {
    let (owned, _) = seeded("chunk-both-stopped", 0, 2, 10);
    let db = owned.handle();
    let (theirs, their_result) = mpsc::channel();
    in_gap(db, 1, move |db| {
        // Another call deletes 4 and 5 and is cancelled before its second chunk.
        let cancel = CancellationToken::new();
        let token = cancel.clone();
        in_gap(db, 1, move |_| token.cancel());
        let result = db.prune_index_job_history_controlled_for_test(&cancel);
        lane_is_free(db);
        theirs.send((result, left(db, 11))).unwrap();
        // This call then passes over 4 and 5, takes 6 and 7, and is refused a third chunk.
        in_gap(db, 2, |db| db.refuse_next_maintenance_admission_for_test());
    });
    let seq = db.commit_seq().unwrap();

    let result = db.prune_index_job_history();

    let cause = stopped_after(result, 4);
    assert!(
        matches!(cause, StorageError::Resource(ref limit)
            if limit.owner == MemoryOwner::WriteWaiter),
        "{cause:?}"
    );
    let (their_result, then_left) = their_result.try_recv().unwrap();
    let their_cause = stopped_after(their_result, 2);
    assert!(
        matches!(their_cause, StorageError::Cancelled),
        "{their_cause:?}"
    );
    assert_eq!(then_left, [ACTIVE, 6, 7, 8, 9, 10, 11]);
    assert_eq!(db.commit_seq().unwrap(), seq + 3);
    assert_eq!(left(db, 11), [ACTIVE, 8, 9, 10, 11]);
    assert_eq!(staged(db), 0);
    assert_eq!(db.prune_index_job_history().unwrap(), 4);
    assert_eq!(left(db, 11), [ACTIVE]);
    owned.close().unwrap();
}

/// Names job `id` from a `Failed` catalog row, which protects its record.
fn protect(db: &Database, id: u32) {
    let failed = CatalogRow {
        state: IndexState::Failed,
        error: None,
        watermark: None,
        job_id: Some(IndexJobId(id)),
    };
    let w = db.begin_write().unwrap();
    w.set_index_catalog(IndexId(id), Generation(1), &failed)
        .unwrap();
    w.commit().unwrap();
}

/// One running record, twenty finished ones (2 to 21), three of them protected; reopened under
/// `under`.
fn mixed(tag: &str, under: WriteLimits) -> Owned {
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
    OwnedTemporaryDatabase::create(&authority, |path| {
        let db = Database::create(path)?;
        seed(&db, 20);
        for id in [2, 7, 12] {
            protect(&db, id);
        }
        drop(db);
        Database::open_with_limits(path, under).map(Arc::new)
    })
    .unwrap()
}

/// The rows of Grax's own families (the engine's `default` family, which Grax never writes, is not
/// read) without two of `meta`, returned apart: the commit counter, and the store's own id, which
/// no two stores share.
fn rows_counter_and_uuid(db: &Database) -> (Rows, u64, Vec<u8>) {
    let mut rows = db.store_rows_for_test().unwrap();
    let (_, meta) = rows.iter_mut().find(|(name, _)| *name == "meta").unwrap();
    let before = meta.len();
    let counter = meta.iter().find(|(key, _)| key == b"commit_seq").unwrap();
    let counter = u64::from_be_bytes(counter.1.as_slice().try_into().unwrap());
    let uuid = meta
        .iter()
        .find(|(key, _)| key == b"uuid")
        .unwrap()
        .1
        .clone();
    meta.retain(|(key, _)| key != b"uuid" && key != b"commit_seq");
    assert_eq!(meta.len(), before - 2);
    assert_eq!(counter, db.commit_seq().unwrap());
    (rows, counter, uuid)
}

/// Prunes [`mixed`] under `under` in `commits` chunks and an unbounded twin in one, and compares
/// what is stored. `late` is protected between the chunks, and in the twin before its call.
fn ends_like_an_unbounded_pass(tag: &str, under: WriteLimits, commits: u64, late: Option<u32>) {
    let unbounded = WriteLimits {
        max_index_job_history: under.max_index_job_history,
        ..WriteLimits::default()
    };
    let chunked = mixed(tag, under);
    let single = mixed(&format!("{tag}-twin"), unbounded);
    let (db, twin) = (chunked.handle(), single.handle());
    let (rows, seq, uuid) = rows_counter_and_uuid(db);
    let (twin_rows, twin_seq, twin_uuid) = rows_counter_and_uuid(twin);
    assert!(rows == twin_rows, "the twins differ before pruning");
    assert_eq!(seq, twin_seq);
    if let Some(id) = late {
        in_gap(db, 1, move |db| protect(db, id));
        protect(twin, id);
    }

    let pruned = db.prune_index_job_history().unwrap();
    assert_eq!(twin.prune_index_job_history().unwrap(), pruned);

    let kept: Vec<u32> = match late {
        // Cap 5: the three protected and the two newest.
        None => vec![ACTIVE, 2, 7, 12, 20, 21],
        Some(late) => vec![ACTIVE, 2, 7, 12, late],
    };
    assert_eq!(left(db, 21), kept);
    assert_eq!(left(twin, 21), kept);
    assert_eq!(pruned, 21 - kept.len() as u64);
    let (rows, after, uuid_after) = rows_counter_and_uuid(db);
    let (twin_rows, twin_after, twin_uuid_after) = rows_counter_and_uuid(twin);
    assert_eq!((uuid_after, twin_uuid_after), (uuid, twin_uuid));
    assert!(rows == twin_rows, "the stores differ after pruning");
    // The protecting write is one commit in each.
    let protecting = u64::from(late.is_some());
    assert_eq!(after - seq, commits + protecting);
    assert_eq!(twin_after - twin_seq, 1 + protecting);
    assert_eq!(db.prune_index_job_history().unwrap(), 0);
    assert_eq!(db.commit_seq().unwrap(), after);
    chunked.close().unwrap();
    single.close().unwrap();
}

#[test]
fn chunks_under_the_mutation_limit_end_like_an_unbounded_pass() {
    ends_like_an_unbounded_pass("end-mutations", limits(5, 4), 4, None);
}

#[test]
fn chunks_under_the_byte_limit_end_like_an_unbounded_pass() {
    let under = WriteLimits {
        max_write_bytes: 24,
        ..limits(5, 1_000)
    };
    ends_like_an_unbounded_pass("end-bytes", under, 3, None);
}

#[test]
fn a_record_protected_between_chunks_ends_like_one_protected_before() {
    // Cap 3 makes the capture take every unprotected record, so neither pass has another to take
    // in the place of the late one.
    ends_like_an_unbounded_pass("end-late", limits(3, 4), 4, Some(15));
}

#[test]
fn records_that_finish_between_chunks_wait_for_the_next_call() {
    let (owned, _) = seeded("chunk-newcomers", 2, 2, 7);
    let db = owned.handle();
    // Id 5, inside the range the call lists, is still running when it does.
    put_job(db, 5, JobStatus::Building);
    in_gap(db, 1, |db| {
        put_job(db, 5, JobStatus::Removed);
        put_job(db, 100, JobStatus::Removed);
        put_job(db, 101, JobStatus::Removed);
    });

    assert_eq!(db.prune_index_job_history().unwrap(), 4);

    assert_eq!(left(db, 101), [ACTIVE, 5, 7, 8, 100, 101]);
    let (seen, at_first_gap) = mpsc::channel();
    in_gap(db, 1, move |db| seen.send(left(db, 101)).unwrap());
    assert_eq!(db.prune_index_job_history().unwrap(), 3);
    assert_eq!(at_first_gap.try_recv(), Ok(vec![ACTIVE, 8, 100, 101]));
    assert_eq!(left(db, 101), [ACTIVE, 100, 101]);
    owned.close().unwrap();
}
