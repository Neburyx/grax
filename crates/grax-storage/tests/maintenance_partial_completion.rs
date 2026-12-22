//! What the public maintenance calls return when their commit fails: the cause as it is when
//! nothing can have changed, and a partial completion when the commit itself failed.
#![cfg(unix)]

use grax_core::{ErrorCode, LabelId, MemoryOwner, PropKeyId, Reservation, Value};
use grax_storage::{
    CommitOutcome, Database, FaultPlan, IndexJobId, MaintenanceProgress, MemoryConfig,
    SegmentOutcome, StorageError, WriteLimits,
};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use std::collections::BTreeMap;
use std::thread;
use std::time::{Duration, Instant};

const PROP: PropKeyId = PropKeyId(1);
const BOUND: Duration = Duration::from_secs(10);
/// What a public call holds to report an unknown commit: one `StorageError`.
const SLOT: usize = 48;
const _: () = assert!(std::mem::size_of::<StorageError>() == SLOT);

type Owned = OwnedTemporaryDatabase<Database>;
type Call<T> = fn(&Database) -> Result<T, StorageError>;

fn owned(tag: &str) -> (Owned, FaultPlan) {
    let plan = FaultPlan::new();
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
    let limits = WriteLimits {
        max_index_job_history: 0,
        ..WriteLimits::default()
    };
    let owned = OwnedTemporaryDatabase::create(&authority, |path| {
        let memory = MemoryConfig::default();
        Database::create_with_fault_plan_and_config_for_test(path, plan.clone(), limits, memory)
    })
    .unwrap();
    (owned, plan)
}

fn run(db: &Database, job: IndexJobId) {
    let finished =
        (0..100).any(|_| db.run_index_job_segment(job, 100).unwrap() != SegmentOutcome::Progressed);
    assert!(finished, "job {job:?} did not finish");
}

/// One failed generation: a list of 8 bytes and one new job id of 4.
fn one_failed_generation(db: &Database) {
    let props = BTreeMap::from([(PROP, Value::Map(Default::default()))]);
    db.create_node(vec![LabelId(1)], props).unwrap();
    run(db, db.create_index(LabelId(1), PROP).unwrap());
}

/// A build and its cleanup, both finished and named by no catalog row: a list of 8 bytes and no
/// references.
fn two_finished_jobs(db: &Database) {
    run(db, db.create_index(LabelId(1), PROP).unwrap());
    run(db, db.drop_index(LabelId(1), PROP).unwrap());
}

fn state(db: &Database) -> (impl PartialEq + std::fmt::Debug, u64) {
    (db.store_rows_for_test().unwrap(), db.commit_seq().unwrap())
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

/// The commit applies and the call fails: a partial completion with nothing confirmed, holding no
/// bytes, and calling again adds nothing.
fn after_commit<T: std::fmt::Debug + PartialEq>(
    tag: &str,
    seed: fn(&Database),
    call: Call<T>,
    confirmed: MaintenanceProgress,
    nothing: T,
) {
    let (owned, plan) = owned(tag);
    let db = owned.handle();
    seed(db);
    let (rows, seq) = state(db);
    plan.arm_after_commit_failure();

    let failed = call(db).unwrap_err();

    assert_eq!(staged(db), 0);
    assert_eq!(failed.code(), ErrorCode::IoError);
    match &failed {
        StorageError::PartialCompletion {
            done,
            outcome,
            cause,
        } => {
            assert_eq!(*done, confirmed);
            assert_eq!(*outcome, CommitOutcome::Unknown);
            assert!(
                matches!(&**cause, StorageError::Io(m) if m.contains("after the commit")),
                "{cause:?}"
            );
        }
        other => panic!("{other:?}"),
    }
    let applied = state(db);
    assert!(applied.0 != rows, "the commit landed");
    assert_eq!(applied.1, seq + 1);
    assert_eq!(call(db).unwrap(), nothing);
    assert!(state(db) == applied, "the retry changed something");
    owned.close().unwrap();
}

#[test]
fn a_reclamation_whose_commit_applied_and_failed_is_a_partial_completion() {
    after_commit(
        "partial-reclaim",
        one_failed_generation,
        Database::reclaim_failed_generations,
        MaintenanceProgress::Reclaimed(Vec::new()),
        Vec::new(),
    );
}

#[test]
fn a_pruning_whose_commit_applied_and_failed_is_a_partial_completion() {
    after_commit(
        "partial-prune",
        two_finished_jobs,
        Database::prune_index_job_history,
        MaintenanceProgress::Pruned(0),
        0,
    );
}

/// With `held` bytes of lists and one byte less than the report needs on top, the call is refused
/// for the report without asking for the lane; with exactly that room it goes through.
fn report_boundary<T: std::fmt::Debug + Send>(
    tag: &str,
    seed: fn(&Database),
    call: Call<T>,
    held: usize,
) {
    let (owned, _) = owned(tag);
    let db = owned.handle();
    seed(db);
    let before = state(db);

    thread::scope(|scope| {
        let lane = db.begin_write().unwrap();
        let occupied = occupy(db, held + SLOT - 1);
        let in_use = db.governor().in_use();
        let caller = scope.spawn(|| call(db));
        let end = Instant::now() + BOUND;
        while !caller.is_finished() && db.write_waiter_count() == 0 && Instant::now() < end {
            thread::yield_now();
        }
        let (waiting, finished) = (db.write_waiter_count(), caller.is_finished());
        drop((lane, occupied));
        assert_eq!((waiting, finished), (0, true), "asked for the lane");
        let refused = caller.join().unwrap();
        assert!(
            matches!(refused, Err(StorageError::Resource(ref limit))
                if limit.owner == MemoryOwner::JobStaging
                    && limit.requested == SLOT
                    && limit.in_use == in_use + held),
            "{refused:?}"
        );
    });
    assert_eq!(staged(db), 0);
    assert!(state(db) == before, "something was committed");

    let _occupied = occupy(db, held + SLOT);
    call(db).unwrap();
    assert_eq!(staged(db), 0);
    assert!(state(db) != before);
    owned.close().unwrap();
}

#[test]
fn a_reclamation_without_room_for_its_report_commits_nothing() {
    report_boundary(
        "partial-reclaim-room",
        one_failed_generation,
        Database::reclaim_failed_generations,
        12,
    );
}

#[test]
fn a_pruning_without_room_for_its_report_commits_nothing() {
    report_boundary(
        "partial-prune-room",
        two_finished_jobs,
        Database::prune_index_job_history,
        8,
    );
}
