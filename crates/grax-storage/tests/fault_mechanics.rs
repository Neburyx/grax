//! Fault-plan mechanics, one test per fault family plus the unarmed plan, through the
//! backend-neutral API only. No test relies on a handle staying usable after a failure: each observes
//! one failing or held commit, and shows that the arm is spent or persists by handing the same plan
//! to a fresh database.

use grax_core::{ErrorCode, NodeId, PropMap};
use grax_storage::{Database, FaultPlan, FaultStatusKind, StorageError};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use std::sync::mpsc;
use std::time::{Duration, Instant};

const THREAD_NAME: &str = "fault-mechanics-committer";
const BOUND: Duration = Duration::from_secs(30);

fn target(tag: &str) -> TemporaryCleanupAuthority {
    TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap())
}

fn create(
    authority: &TemporaryCleanupAuthority,
    plan: &FaultPlan,
) -> Result<OwnedTemporaryDatabase<Database>, String> {
    OwnedTemporaryDatabase::create(authority, |path| {
        Database::create_with_fault_plan_for_test(path, plan.clone())
    })
    .map_err(|error| format!("{error:?}"))
}

fn commit_node(db: &Database) -> Result<NodeId, StorageError> {
    db.create_node(vec![], PropMap::new())
}

fn panic_message(payload: Box<dyn std::any::Any + Send>) -> String {
    *payload
        .downcast::<String>()
        .expect("the plan panics with its payload as a String")
}

fn commit_node_on_thread(
    db: &Database,
    name: &str,
) -> std::thread::Result<Result<NodeId, StorageError>> {
    std::thread::scope(|s| {
        std::thread::Builder::new()
            .name(name.to_owned())
            .spawn_scoped(s, || commit_node(db))
            .unwrap()
            .join()
    })
}

#[test]
fn unarmed_plan_changes_nothing() {
    let plan = FaultPlan::new();
    let (notify, notified) = mpsc::channel();
    plan.configure_panic_on_commit_for_named_thread(THREAD_NAME, "unarmed panic", notify);
    plan.configure_panic_at_durability_stage("unarmed durability panic");

    let authority = target("mechanics-unarmed");
    let owned = create(&authority, &plan).unwrap();
    let db = owned.handle();
    let before = db.commit_seq().unwrap();

    commit_node(db).unwrap();
    commit_node_on_thread(db, THREAD_NAME)
        .expect("an unarmed plan must not panic")
        .unwrap();

    assert_eq!(db.node_count().unwrap(), 2);
    assert_eq!(db.commit_seq().unwrap(), before + 2);
    assert_eq!(plan.blocked_commit_arrivals(), 0);
    assert!(notified.try_recv().is_err());
}

#[test]
fn one_shot_commit_failure_is_spent_after_one_commit() {
    let plan = FaultPlan::new();
    let authority = target("mechanics-one-shot");
    let owned = create(&authority, &plan).unwrap();

    plan.arm_next_commit_failure_with_payload("one-shot mechanics payload");
    let error = commit_node(owned.handle()).expect_err("the armed commit must fail");
    assert!(
        error.to_string().contains("one-shot mechanics payload"),
        "{error}"
    );
    drop(owned);

    let fresh = target("mechanics-one-shot-fresh");
    let owned = create(&fresh, &plan).expect("the arm is spent");
    commit_node(owned.handle()).expect("the arm is spent");
}

#[test]
fn a_status_arm_is_spent_after_one_commit_and_a_later_arm_replaces_either_form() {
    let plan = FaultPlan::new();
    let authority = target("mechanics-status");
    let owned = create(&authority, &plan).unwrap();
    let db = owned.handle();

    plan.arm_next_commit_failure_with_status(FaultStatusKind::Corruption, "Corruption: x");
    let error = commit_node(db).expect_err("the armed status must fail the commit");
    assert!(matches!(error, StorageError::Corrupt(_)), "{error:?}");
    let refused = commit_node(db).expect_err("a corrupt store refuses the next write");
    assert!(
        matches!(refused, StorageError::WriteRefused { .. }),
        "{refused:?}"
    );
    drop(owned);
    let reopened = create(&target("mechanics-status-reopen"), &plan)
        .expect("the status arm is spent after one commit");
    let db = reopened.handle();

    // The two forms share one slot: the later arm wins, whichever form came first.
    plan.arm_next_commit_failure_with_payload("replaced payload");
    plan.arm_next_commit_failure_with_status(FaultStatusKind::Busy, "Resource busy: x");
    let error = commit_node(db).expect_err("the status replaced the payload");
    assert!(matches!(error, StorageError::Busy { .. }), "{error:?}");
    commit_node(db).expect("only one form fires, once");

    plan.arm_next_commit_failure_with_status(FaultStatusKind::Busy, "Resource busy: x");
    plan.arm_next_commit_failure_with_payload("replacing payload");
    let error = commit_node(db).expect_err("the payload replaced the status");
    assert!(
        matches!(&error, StorageError::Io(text) if text == "replacing payload"),
        "{error:?}"
    );
    commit_node(db).expect("only one form fires, once");

    plan.arm_next_commit_failure_with_payload("first payload");
    plan.arm_next_commit_failure_with_payload("second payload");
    let error = commit_node(db).expect_err("the second payload replaced the first");
    assert!(
        matches!(&error, StorageError::Io(text) if text == "second payload"),
        "{error:?}"
    );
    commit_node(db).expect("the replaced payload never fires");

    plan.arm_next_commit_failure_with_status(FaultStatusKind::TryAgain, "first status");
    plan.arm_next_commit_failure_with_status(FaultStatusKind::Corruption, "second status");
    let error = commit_node(db).expect_err("the second status replaced the first");
    assert!(matches!(error, StorageError::Corrupt(_)), "{error:?}");
    let refused = commit_node(db).expect_err("a corrupt store refuses the next write");
    assert!(
        matches!(refused, StorageError::WriteRefused { .. }),
        "{refused:?}"
    );
    drop(reopened);

    // A consumed status stays spent when the same plan is attached to a fresh store.
    let fresh = target("mechanics-status-fresh");
    let owned = create(&fresh, &plan).expect("the status arm is spent");
    commit_node(owned.handle()).expect("the status arm is spent");
}

#[test]
fn intermittent_failure_stays_armed_on_the_plan() {
    let plan = FaultPlan::new();
    let authority = target("mechanics-intermittent");
    let owned = create(&authority, &plan).unwrap();

    plan.arm_intermittent_commit_failure();
    commit_node(owned.handle()).expect_err("the armed commit must fail");
    drop(owned);

    let fresh = target("mechanics-intermittent-fresh");
    assert!(
        create(&fresh, &plan).is_err(),
        "the arm must outlive its first failure"
    );
}

#[test]
fn zero_no_space_budget_rejects_a_commit_that_writes() {
    let plan = FaultPlan::new();
    let authority = target("mechanics-no-space");
    let owned = create(&authority, &plan).unwrap();
    commit_node(owned.handle()).unwrap();

    plan.arm_no_space_after_bytes(0);
    let refused = commit_node(owned.handle()).expect_err("a zero budget must reject the commit");
    assert!(matches!(refused, StorageError::NoSpace), "{refused:?}");
    let next = commit_node(owned.handle()).expect_err("a full device refuses the next write");
    assert!(
        matches!(next, StorageError::WriteRefused { .. }),
        "{next:?}"
    );
    assert_eq!(refused.code(), ErrorCode::IoError);
    drop(owned);

    let fresh = target("mechanics-no-space-fresh");
    assert!(
        create(&fresh, &plan).is_err(),
        "the budget must stay exhausted"
    );
}

/// Releases the barrier even if the test fails, so the committing thread is never left blocked.
struct ReleaseOnDrop<'a>(&'a FaultPlan);

impl Drop for ReleaseOnDrop<'_> {
    fn drop(&mut self) {
        self.0.release_blocked_commit();
    }
}

#[test]
fn blocked_commit_is_held_counted_and_completes_after_release() {
    let plan = FaultPlan::new();
    let authority = target("mechanics-blocked");
    let owned = create(&authority, &plan).unwrap();
    let db = owned.handle();
    let before = db.commit_seq().unwrap();
    plan.arm_blocked_commit();

    std::thread::scope(|s| {
        let release = ReleaseOnDrop(&plan);
        let committer = s.spawn(|| commit_node(db));

        let start = Instant::now();
        while plan.blocked_commit_arrivals() == 0 {
            assert!(
                !committer.is_finished() && start.elapsed() < BOUND,
                "the commit never reached the barrier"
            );
            std::thread::sleep(Duration::from_millis(1));
        }
        plan.wait_until_blocked_commit_arrived();
        assert_eq!(plan.blocked_commit_arrivals(), 1);
        assert!(!committer.is_finished(), "the commit must be held");
        assert_eq!(db.commit_seq().unwrap(), before, "held before it applies");

        drop(release);
        committer
            .join()
            .unwrap()
            .expect("the released commit completes");
    });

    assert_eq!(db.commit_seq().unwrap(), before + 1);
    commit_node(db).expect("a released barrier leaves the handle usable");
}

#[test]
fn commit_panic_fires_once_on_the_named_thread_only() {
    let plan = FaultPlan::new();
    let authority = target("mechanics-commit-panic");
    let owned = create(&authority, &plan).unwrap();
    let db = owned.handle();

    let (notify, notified) = mpsc::channel();
    plan.configure_panic_on_commit_for_named_thread(THREAD_NAME, "commit panic payload", notify);
    plan.arm_commit_panic();

    commit_node(db).unwrap();
    commit_node_on_thread(db, "another-committer")
        .expect("another thread must not panic")
        .unwrap();
    assert!(notified.try_recv().is_err());

    let payload = commit_node_on_thread(db, THREAD_NAME).expect_err("the named thread must panic");
    assert_eq!(panic_message(payload), "commit panic payload");
    assert!(notified.try_recv().is_ok());
    drop(owned);

    let fresh = target("mechanics-commit-panic-fresh");
    let owned = create(&fresh, &plan).unwrap();
    commit_node_on_thread(owned.handle(), THREAD_NAME)
        .expect("the arm is spent")
        .unwrap();
    assert!(notified.try_recv().is_err());
}

#[test]
fn durability_stage_panic_fires_once() {
    let plan = FaultPlan::new();
    let authority = target("mechanics-durability");
    let owned = create(&authority, &plan).unwrap();

    plan.configure_panic_at_durability_stage("durability panic payload");
    plan.arm_panic_at_durability_stage();
    let payload =
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| commit_node(owned.handle())))
            .expect_err("the armed commit must panic");
    assert_eq!(panic_message(payload), "durability panic payload");
    drop(owned);

    let fresh = target("mechanics-durability-fresh");
    let owned = create(&fresh, &plan).expect("the arm is spent");
    commit_node(owned.handle()).expect("the arm is spent");
}
