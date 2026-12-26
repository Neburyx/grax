//! Once a failure says the store can no longer write, every write entrance refuses before the engine
//! until the store is reopened.

mod bounded_support;

use bounded_support::lane_is_free;
use grax_core::{CancellationToken, Deadline, ErrorCode, LabelId, PropKeyId, PropMap};
use grax_storage::{
    Database, FaultPlan, FaultStatusKind, MaintenanceLimits, MaintenancePoint, StorageError,
};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use std::sync::mpsc;
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

const BOUND: Duration = Duration::from_secs(10);
const FULL: &str = "IO error: No space left on device: planted";

fn authority(tag: &str) -> TemporaryCleanupAuthority {
    TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap())
}

fn create(
    authority: &TemporaryCleanupAuthority,
    plan: &FaultPlan,
) -> Result<OwnedTemporaryDatabase<Arc<Database>>, String> {
    OwnedTemporaryDatabase::create(authority, |path| {
        Database::create_with_fault_plan_for_test(path, plan.clone()).map(Arc::new)
    })
    .map_err(|error| format!("{error:?}"))
}

fn write_node(db: &Database) -> Result<(), StorageError> {
    db.create_node(vec![], PropMap::new()).map(drop)
}

fn refused<T>(result: Result<T, StorageError>, entrance: &str) -> StorageError {
    match result {
        Err(StorageError::WriteRefused { cause }) => *cause,
        Err(other) => panic!("{entrance}: {other:?}"),
        Ok(_) => panic!("{entrance}: admitted"),
    }
}

#[test]
fn a_store_level_commit_status_refuses_every_later_write_until_reopen() {
    type Case = (
        FaultStatusKind,
        &'static str,
        fn(&StorageError) -> bool,
        ErrorCode,
    );
    let cases: [Case; 3] = [
        (
            FaultStatusKind::Io,
            FULL,
            |e| matches!(e, StorageError::NoSpace),
            ErrorCode::IoError,
        ),
        (
            FaultStatusKind::Incomplete,
            "Result incomplete: IO error: No space left on device: planted",
            |e| matches!(e, StorageError::WriteStopped),
            ErrorCode::IoError,
        ),
        (
            FaultStatusKind::Corruption,
            "Corruption: planted",
            |e| matches!(e, StorageError::Corrupt(t) if t == "engine-reported corruption at commit"),
            ErrorCode::Corruption,
        ),
    ];
    for (kind, message, classified, code) in cases {
        let plan = FaultPlan::new();
        let authority = authority("latch-commit");
        let owned = create(&authority, &plan).unwrap();
        let db = owned.handle();
        let job = db.create_index(LabelId(1), PropKeyId(1)).unwrap();
        plan.arm_next_commit_failure_with_status(kind, message);
        let first = write_node(db).expect_err("the armed status fails the commit");
        assert!(classified(&first), "{message}: {first:?}");
        assert_eq!(first.code(), code, "the write that failed: {message}");

        let seq = db.commit_seq().unwrap();
        plan.arm_next_commit_failure_with_payload("still armed");
        let token = CancellationToken::new();
        let refusals = [
            ("begin_write", db.begin_write().map(drop)),
            (
                "begin_write_controlled",
                db.begin_write_controlled(&token, None).map(drop),
            ),
            ("create_node", write_node(db)),
            (
                "create_index",
                db.create_index(LabelId(2), PropKeyId(1)).map(drop),
            ),
            (
                "drop_index",
                db.drop_index(LabelId(1), PropKeyId(1)).map(drop),
            ),
            ("index segment", db.run_index_job_segment(job, 10).map(drop)),
            ("reclaim", db.reclaim_failed_generations().map(drop)),
            ("prune", db.prune_index_job_history().map(drop)),
        ];
        for (entrance, result) in refusals {
            let error = result.expect_err(entrance);
            assert_eq!(error.code(), ErrorCode::StorageUnavailable, "{entrance}");
            let cause = refused::<()>(Err(error), entrance);
            assert!(classified(&cause), "{entrance}: {cause:?}");
        }
        assert_eq!(db.commit_seq().unwrap(), seq, "{message}");
        drop(owned);

        // The arm was never consumed: the next commit to reach the engine takes it.
        let fresh = self::authority("latch-commit-unconsumed");
        match create(&fresh, &plan) {
            Err(error) => assert!(error.contains("still armed"), "{message}: {error}"),
            Ok(_) => panic!("{message}: a refused write consumed the armed failure"),
        }

        let reopened =
            OwnedTemporaryDatabase::create(&authority, |path| Database::open(path)).unwrap();
        write_node(reopened.handle()).expect("a reopened store takes writes");
        reopened.close().unwrap();
    }
}

#[test]
fn a_spent_byte_budget_refuses_the_next_write() {
    let plan = FaultPlan::new();
    let owned = create(&authority("latch-budget"), &plan).unwrap();
    let db = owned.handle();
    plan.arm_no_space_after_bytes(0);
    let first = write_node(db).expect_err("a zero budget rejects the commit");
    assert!(matches!(first, StorageError::NoSpace), "{first:?}");

    let cause = refused(write_node(db), "after the budget");

    assert!(matches!(cause, StorageError::NoSpace), "{cause:?}");
}

#[test]
fn a_latched_store_refuses_without_waiting_for_a_held_lane() {
    let plan = FaultPlan::new();
    let owned = create(&authority("latch-lane-held"), &plan).unwrap();
    let db = owned.handle();
    let job = db.create_index(LabelId(1), PropKeyId(1)).unwrap();
    plan.arm_next_commit_failure_with_status(FaultStatusKind::Io, FULL);
    write_node(db).expect_err("the armed status fails the commit");
    thread::scope(|s| {
        // Owned by this closure, so an assertion that fails releases the run before the joins.
        let pause = plan.arm_maintenance_pause(MaintenancePoint::LaneHeld);
        // Maintenance is not refused, so it holds the lane on a latched store.
        let run = s.spawn(|| db.maintain_with(MaintenanceLimits::default()).map(drop));
        assert!(
            pause.wait_until_paused(BOUND),
            "the run never took the lane"
        );
        let (send, refusals) = mpsc::channel();
        s.spawn(move || {
            send.send(("begin_write", db.begin_write().map(drop)))
                .unwrap();
            let within = Some(Deadline::after(BOUND));
            let controlled = db.begin_write_controlled(&CancellationToken::new(), within);
            send.send(("begin_write_controlled", controlled.map(drop)))
                .unwrap();
            let segment = db.run_index_job_segment(job, 10).map(drop);
            send.send(("index segment", segment)).unwrap();
            let token = CancellationToken::new();
            token.cancel();
            let cancelled = db.begin_write_controlled(&token, None).map(drop);
            send.send(("cancelled wait", cancelled)).unwrap();
            let passed = Some(Deadline::after(Duration::ZERO));
            let expired = db.begin_write_controlled(&CancellationToken::new(), passed);
            send.send(("expired wait", expired.map(drop))).unwrap();
        });
        for _ in 0..5 {
            let answer = refusals.recv_timeout(BOUND);
            let (entrance, result) = answer.expect("a refusal waited for the lane");
            refused(result, entrance);
        }
        pause.release();
        run.join().unwrap().unwrap();
    });
    owned.close().unwrap();
}

#[test]
fn a_writer_queued_before_the_failure_is_refused_when_it_gets_the_lane() {
    let plan = FaultPlan::new();
    let owned = create(&authority("latch-queued"), &plan).unwrap();
    let db = owned.handle();

    let queued = thread::scope(|s| {
        let held = db.begin_write().unwrap();
        held.create_node(vec![], PropMap::new()).unwrap();
        let waiter = s.spawn(|| {
            let within = Some(Deadline::after(BOUND));
            db.begin_write_controlled(&CancellationToken::new(), within)
                .map(drop)
        });
        let end = Instant::now() + BOUND;
        while db.write_waiter_count() == 0 {
            assert!(Instant::now() < end, "the second writer never queued");
            thread::yield_now();
        }
        plan.arm_next_commit_failure_with_status(FaultStatusKind::Io, FULL);
        held.commit()
            .expect_err("the armed status fails the commit");
        waiter.join().unwrap()
    });

    let cause = refused(queued, "the queued writer");
    assert!(matches!(cause, StorageError::NoSpace), "{cause:?}");
    assert_eq!(db.write_waiter_reserved_bytes(), 0);
    refused(db.begin_write().map(drop), "after the queued writer");
    assert!(!db.write_txn_active());
    owned.close().unwrap();
}

#[test]
fn a_failure_of_one_request_leaves_the_lane_admitting() {
    let plan = FaultPlan::new();
    let owned = create(&authority("latch-request"), &plan).unwrap();
    let db = owned.handle();
    plan.arm_next_commit_failure_with_status(FaultStatusKind::Busy, "Resource busy: planted");
    write_node(db).expect_err("the armed status fails the commit");

    lane_is_free(db);
    owned.close().unwrap();
}
