//! A close that fails before its last step returns the handle usable with the path still held, and
//! a retry closes. Failures are injected at each step: a log sync that fails, a wait that times out
//! or fails otherwise, a limit that is spent at each check, and a panic at either engine step.
#![cfg(unix)]

mod close_support;
mod commit_matrix;

use close_support::{close_within_bound, refused, vector, OWNERS};
use commit_matrix::Rows;
use grax_core::PropMap;
use grax_storage::{
    CloseCause, CloseError, CloseFaultPoint, CloseStep, Database, FaultPlan, FaultStatusKind,
    StorageError,
};
use grax_testkit::TemporaryDatabaseTarget;
use std::sync::mpsc;
use std::thread;
use std::time::Duration;

/// Every family's rows and the commit sequence: what a failed close must leave as it was.
type State = (Rows, u64);

fn state(db: &Database) -> State {
    (db.store_rows_for_test().unwrap(), db.commit_seq().unwrap())
}

/// A database with three nodes, a plan that is still unarmed, and the state before any fault.
fn armed(tag: &str) -> (TemporaryDatabaseTarget, Database, FaultPlan, State) {
    let target = TemporaryDatabaseTarget::reserve(tag).unwrap();
    let plan = FaultPlan::new();
    let db = Database::create_with_fault_plan_for_test(target.path(), plan.clone()).unwrap();
    for _ in 0..3 {
        db.create_node(vec![], PropMap::new()).unwrap();
    }
    let before = state(&db);
    (target, db, plan, before)
}

/// The failed close kept everything: the path is still held, and the handle reads what it did.
fn retained(target: &TemporaryDatabaseTarget, error: CloseError, before: &State) -> Database {
    assert!(error.limit() >= Duration::from_secs(1));
    let _ = error.elapsed();
    assert!(
        matches!(
            Database::open(target.path()),
            Err(StorageError::DatabaseBusy { .. })
        ),
        "the path is still held"
    );
    let db = error.into_database();
    assert_eq!(&state(&db), before, "the refusal changed nothing");
    db
}

/// Closes for real and shows the governor at zero and the path free.
fn closes_and_frees(target: &mut TemporaryDatabaseTarget, db: Database, before: &State) {
    let governor = db.governor().clone();
    close_within_bound(db).unwrap();
    assert_eq!(vector(&governor), (0, vec![0; OWNERS.len()]));
    let reopened = Database::open(target.path()).unwrap();
    assert_eq!(&state(&reopened), before, "the reopen shows the same store");
    drop(reopened);
    target.cleanup().unwrap();
}

#[test]
fn a_failed_log_sync_returns_the_handle_and_a_retry_closes() {
    let (mut target, db, plan, before) = armed("close-sync-failure");
    plan.arm_close_sync_failure();
    let error = refused(close_within_bound(db));
    assert!(matches!(
        error.cause(),
        CloseCause::Storage {
            step: CloseStep::SyncLog,
            error: StorageError::Io(_)
        }
    ));
    let db = retained(&target, error, &before);
    closes_and_frees(&mut target, db, &before);
}

#[test]
fn a_wait_that_times_out_is_a_spent_limit_and_any_other_status_is_the_steps_error() {
    let (mut target, db, plan, before) = armed("close-wait-status");
    plan.arm_close_wait_status(FaultStatusKind::TimedOut);
    let error = refused(close_within_bound(db));
    assert!(matches!(
        error.cause(),
        CloseCause::LimitSpent(CloseStep::WaitBackground)
    ));
    let db = retained(&target, error, &before);
    assert!(db.write_refusal().is_none(), "a timeout records nothing");

    plan.arm_close_wait_status(FaultStatusKind::Io);
    let error = refused(close_within_bound(db));
    assert!(matches!(
        error.cause(),
        CloseCause::Storage {
            step: CloseStep::WaitBackground,
            error: StorageError::BackgroundFailure(_)
        }
    ));
    let db = retained(&target, error, &before);
    assert!(refuses_writes_for(&db, |cause| matches!(
        cause,
        StorageError::BackgroundFailure(_)
    )));

    plan.arm_close_wait_status(FaultStatusKind::Corruption);
    let error = refused(close_within_bound(db));
    assert!(matches!(
        error.cause(),
        CloseCause::Storage {
            step: CloseStep::WaitBackground,
            error: StorageError::Corrupt(_)
        }
    ));
    let db = retained(&target, error, &before);
    assert!(refuses_writes_for(&db, |cause| matches!(
        cause,
        StorageError::Corrupt(_)
    )));
    closes_and_frees(&mut target, db, &before);
}

fn refuses_writes_for(db: &Database, expected: fn(&StorageError) -> bool) -> bool {
    matches!(db.write_refusal(), Some(StorageError::WriteRefused { cause }) if expected(&cause))
}

#[test]
fn a_limit_spent_at_any_check_returns_the_handle_and_the_next_close_goes_on() {
    let (mut target, mut db, plan, before) = armed("close-expiry");
    for step in [
        CloseStep::Entry,
        CloseStep::SyncLog,
        CloseStep::WaitBackground,
        CloseStep::DiskHeadroom,
        CloseStep::BeforeTeardown,
    ] {
        plan.arm_close_expiry_before(step);
        let error = refused(close_within_bound(db));
        match error.cause() {
            CloseCause::LimitSpent(spent) => assert_eq!(*spent, step),
            other => panic!("{step:?}: {other:?}"),
        }
        db = retained(&target, error, &before);
    }
    closes_and_frees(&mut target, db, &before);
}

#[test]
fn a_panic_at_either_engine_step_releases_the_path_and_the_governor_once() {
    for point in [CloseFaultPoint::SyncLog, CloseFaultPoint::WaitBackground] {
        let (mut target, db, plan, before) = armed("close-panic");
        let governor = db.governor().clone();
        plan.arm_close_panic(point);
        let (sender, receiver) = mpsc::channel();
        let worker = thread::spawn(move || {
            let _ = sender.send(db.close().is_ok());
        });
        // The worker unwinds without answering, so the channel is closed when it ends.
        assert_eq!(
            receiver.recv_timeout(Duration::from_secs(60)),
            Err(mpsc::RecvTimeoutError::Disconnected),
            "{point:?}"
        );
        let payload = worker.join().expect_err("the close panicked");
        let said = payload.downcast_ref::<&str>().copied().unwrap_or_default();
        let at = match point {
            CloseFaultPoint::SyncLog => "log sync",
            CloseFaultPoint::WaitBackground => "wait",
        };
        assert!(said.contains(at), "{point:?}: {said}");
        assert_eq!(vector(&governor), (0, vec![0; OWNERS.len()]), "{point:?}");
        let reopened = Database::open(target.path()).unwrap();
        assert_eq!(state(&reopened), before, "{point:?}");
        drop(reopened);
        target.cleanup().unwrap();
    }
}
