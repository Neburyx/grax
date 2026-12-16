//! Fault-plan panic seams: a commit panic on a named thread and a durability-stage panic, each
//! followed by a reopen that must show a consistent database.

use grax_core::{NodeId, PropMap};
use grax_storage::{Database, FaultPlan};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use std::sync::mpsc;

const THREAD_NAME: &str = "fault-panic-committer";

fn panic_message(payload: Box<dyn std::any::Any + Send>) -> String {
    match payload.downcast::<String>() {
        Ok(s) => *s,
        Err(payload) => payload
            .downcast_ref::<&str>()
            .map(|s| (*s).to_owned())
            .expect("panic payload must be a string"),
    }
}

fn commit_node_on_named_thread(
    db: &Database,
    name: &str,
) -> std::thread::Result<Result<NodeId, grax_storage::StorageError>> {
    std::thread::scope(|s| {
        std::thread::Builder::new()
            .name(name.to_owned())
            .spawn_scoped(s, || db.create_node(vec![], PropMap::new()))
            .unwrap()
            .join()
    })
}

#[test]
fn named_thread_commit_panic_fires_with_payload_and_loses_only_that_commit() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("commit-panic").unwrap());
    let plan = FaultPlan::new();
    let owned = OwnedTemporaryDatabase::create(&authority, |path| {
        Database::create_with_fault_plan_for_test(path, plan.clone())
    })
    .unwrap();
    let db = owned.handle();

    let kept = db.create_node(vec![], PropMap::new()).unwrap();
    let seq_before = db.commit_seq().unwrap();

    let (tx, rx) = mpsc::channel();
    plan.configure_panic_on_commit_for_named_thread(THREAD_NAME, "injected commit panic", tx);
    plan.arm_commit_panic();

    let outcome = commit_node_on_named_thread(db, THREAD_NAME);
    let payload = outcome.expect_err("the armed commit must panic");
    assert_eq!(panic_message(payload), "injected commit panic");
    assert!(
        rx.try_recv().is_ok(),
        "the panic must send its notification"
    );

    drop(owned);
    let owned2 = OwnedTemporaryDatabase::create(&authority, |path| Database::open(path))
        .expect("reopen after commit panic");
    let db2 = owned2.handle();
    db2.verify_consistency_for_test().unwrap();
    assert!(db2.node(kept).unwrap().is_some());
    assert_eq!(db2.node_count().unwrap(), 1);
    assert_eq!(db2.commit_seq().unwrap(), seq_before);
    owned2.close().unwrap();
}

#[test]
fn commit_panic_is_one_shot_and_ignores_other_thread_names() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("commit-panic-one-shot").unwrap(),
    );
    let plan = FaultPlan::new();
    let owned = OwnedTemporaryDatabase::create(&authority, |path| {
        Database::create_with_fault_plan_for_test(path, plan.clone())
    })
    .unwrap();
    let db = owned.handle();

    let (tx, rx) = mpsc::channel();
    plan.configure_panic_on_commit_for_named_thread(THREAD_NAME, "one-shot payload", tx);
    plan.arm_commit_panic();

    // The test's own thread and a differently named thread neither trigger nor consume the arm.
    db.create_node(vec![], PropMap::new()).unwrap();
    commit_node_on_named_thread(db, "some-other-thread")
        .expect("a non-matching thread must not panic")
        .expect("a non-matching thread's commit must succeed");
    assert!(rx.try_recv().is_err(), "no notification before a match");
    assert_eq!(db.node_count().unwrap(), 2);

    let payload = commit_node_on_named_thread(db, THREAD_NAME)
        .expect_err("the named thread's commit must still panic");
    assert_eq!(panic_message(payload), "one-shot payload");
    assert!(rx.try_recv().is_ok());

    // The fired state lives in the plan, not the database; reusing the plan on a fresh database shows
    // the arm is spent: the matching thread name now commits normally.
    owned.close().unwrap();
    let fresh_authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("commit-panic-one-shot-fresh").unwrap(),
    );
    let owned2 = OwnedTemporaryDatabase::create(&fresh_authority, |path| {
        Database::create_with_fault_plan_for_test(path, plan.clone())
    })
    .unwrap();
    let db2 = owned2.handle();
    commit_node_on_named_thread(db2, THREAD_NAME)
        .expect("the arm is spent, so no second panic")
        .expect("the second commit must succeed");
    assert!(rx.try_recv().is_err(), "no second notification");
    assert_eq!(db2.node_count().unwrap(), 1);

    owned2.close().unwrap();
}

#[test]
fn durability_stage_panic_fires_with_payload_and_reopens_consistent() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("durability-panic").unwrap(),
    );
    let plan = FaultPlan::new();
    let owned = OwnedTemporaryDatabase::create(&authority, |path| {
        Database::create_with_fault_plan_for_test(path, plan.clone())
    })
    .unwrap();
    let db = owned.handle();

    let kept = db.create_node(vec![], PropMap::new()).unwrap();
    let seq_before = db.commit_seq().unwrap();

    plan.configure_panic_at_durability_stage("injected durability panic");
    plan.arm_panic_at_durability_stage();
    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        db.create_node(vec![], PropMap::new())
    }));
    let payload = outcome.expect_err("the armed durability stage must panic");
    assert_eq!(panic_message(payload), "injected durability panic");

    drop(owned);
    let owned2 = OwnedTemporaryDatabase::create(&authority, |path| Database::open(path))
        .expect("reopen after durability panic");
    let db2 = owned2.handle();
    db2.verify_consistency_for_test().unwrap();
    assert!(db2.node(kept).unwrap().is_some());
    // The panic comes after the commit's writes and before the sync, and whether the new header
    // survives is up to the backend, so both outcomes are legal; either way the commit is
    // all-or-nothing: node count and commit sequence move together.
    let nodes = db2.node_count().unwrap();
    let seq = db2.commit_seq().unwrap();
    assert!(nodes == 1 || nodes == 2, "unexpected node count {nodes}");
    assert_eq!(seq, seq_before + (nodes - 1));
    owned2.close().unwrap();
}
