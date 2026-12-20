//! A close that goes ahead is real: the store reopens with the rows, identity and commit sequence
//! it had, the path is free for the next open, copy, destroy and create, and the governor reads
//! zero as soon as the close returns. Every close runs under a watchdog.
#![cfg(unix)]

mod close_support;
mod commit_matrix;

use close_support::{fresh, refused, vector, OWNERS};
use commit_matrix::process::BOUND;
use commit_matrix::sets::{apply, SETS};
use grax_core::{MemoryOwner, PropMap};
use grax_storage::{
    CloseCause, CloseError, CloseLimits, CloseReport, Database, FaultPlan, FigureAnswer,
    MeasurementAvailability, StorageError, WriteTxn,
};
use grax_testkit::TemporaryDatabaseTarget;
use std::collections::BTreeSet;
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

/// Closes `db` under `limits` on its own thread and fails the test if the close has not returned
/// within the bound. The worker is joined once it has answered, so nothing it holds outlives the
/// call.
fn close_with_within_bound(db: Database, limits: CloseLimits) -> Result<CloseReport, CloseError> {
    let (sender, receiver) = mpsc::channel();
    let worker = thread::spawn(move || {
        let _ = sender.send(db.close_with(limits));
    });
    let result = receiver
        .recv_timeout(BOUND)
        .expect("the close returned within the bound");
    worker.join().expect("the close thread ended cleanly");
    result
}

fn close_within_bound(db: Database) -> Result<CloseReport, CloseError> {
    close_with_within_bound(db, CloseLimits::default())
}

#[test]
fn a_closed_store_reopens_with_the_same_rows_identity_and_sequence() {
    let mut populated = BTreeSet::new();
    for set in &SETS {
        let mut target = TemporaryDatabaseTarget::reserve("close-reopen").unwrap();
        let db = Database::create(target.path()).unwrap();
        (set.setup)(&db);
        apply(&db, &set.mutation).unwrap();
        // Everything close is compared with is read from the handle, before the close.
        let rows = db.store_rows_for_test().unwrap();
        let (id, sequence) = (db.database_id(), db.commit_seq().unwrap());
        assert_eq!(sequence, set.setup_commits + 1, "{}", set.name);

        close_within_bound(db).unwrap();

        // The public open is the first open of the closed store: nothing has recovered or touched
        // it in between.
        let reopened = Database::open(target.path()).unwrap();
        assert_eq!(reopened.database_id(), id, "{}: identity", set.name);
        assert_eq!(reopened.commit_seq().unwrap(), sequence, "{}", set.name);
        assert_eq!(
            reopened.store_rows_for_test().unwrap(),
            rows,
            "{}",
            set.name
        );
        populated.extend(
            rows.iter()
                .filter(|(_, family)| !family.is_empty())
                .map(|(name, _)| *name),
        );
        close_within_bound(reopened).unwrap();
        target.cleanup().unwrap();
    }
    assert!(populated.len() >= 20, "{populated:?}");
}

#[test]
fn a_second_open_succeeds_after_every_close() {
    let (mut target, db) = fresh("close-second-open");
    let first = db.commit_seq().unwrap();
    close_within_bound(db).unwrap();

    let db = Database::open(target.path()).unwrap();
    db.create_node(vec![], PropMap::new()).unwrap();
    assert_eq!(db.commit_seq().unwrap(), first + 1);
    close_within_bound(db).unwrap();

    let db = Database::open(target.path()).unwrap();
    assert_eq!(db.commit_seq().unwrap(), first + 1);
    assert_eq!(db.node_count().unwrap(), 4);
    close_within_bound(db).unwrap();
    target.cleanup().unwrap();
}

#[cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android"))]
#[test]
fn copy_destroy_and_create_work_after_a_close() {
    use grax_storage::{copy_database, destroy_database};
    let (mut target, db) = fresh("close-copy");
    let (id, rows) = (db.database_id(), db.store_rows_for_test().unwrap());
    close_within_bound(db).unwrap();

    let source = target.path().to_path_buf();
    let copy = source.parent().unwrap().join("copy");
    copy_database(&source, &copy).unwrap();
    let copied = Database::open(&copy).unwrap();
    assert_eq!(copied.database_id(), id);
    assert_eq!(copied.store_rows_for_test().unwrap(), rows);
    close_within_bound(copied).unwrap();
    destroy_database(&copy).unwrap();

    destroy_database(&source).unwrap();
    let created = Database::create(&source).unwrap();
    assert_ne!(created.database_id(), id, "a new store, not the closed one");
    close_within_bound(created).unwrap();
    target.cleanup().unwrap();
}

/// A write transaction holding one node, with positive accounting asserted before it is ended.
fn charged(db: &Database) -> WriteTxn<'_> {
    let txn = db.begin_write().unwrap();
    txn.create_node(vec![], PropMap::new()).unwrap();
    let governor = db.governor();
    assert!(governor.in_use() > 0, "the total is positive");
    assert!(governor.in_use_by(MemoryOwner::WriteOverlay) > 0);
    txn
}

/// Closes the database and reads the governor's total and every owner right after, before any
/// cleanup: all must be zero.
fn assert_zero_after_close(db: Database, governor: &grax_core::MemoryGovernor) {
    close_within_bound(db).unwrap();
    assert_eq!(vector(governor), (0, vec![0; OWNERS.len()]));
}

#[test]
fn a_committed_write_leaves_the_governor_at_zero_after_the_close() {
    let (mut target, db) = fresh("close-governor-commit");
    let governor = db.governor().clone();
    charged(&db).commit().unwrap();
    assert_zero_after_close(db, &governor);
    target.cleanup().unwrap();
}

#[test]
fn a_failed_commit_leaves_the_governor_at_zero_after_the_close() {
    let mut target = TemporaryDatabaseTarget::reserve("close-governor-failed").unwrap();
    let plan = FaultPlan::new();
    let db = Database::create_with_fault_plan_for_test(target.path(), plan.clone()).unwrap();
    let governor = db.governor().clone();
    plan.arm_next_commit_failure_with_payload("injected commit failure".to_owned());
    match charged(&db).commit() {
        Err(StorageError::Io(text)) => assert_eq!(text, "injected commit failure"),
        other => panic!("expected the injected failure, got {other:?}"),
    }
    assert_zero_after_close(db, &governor);
    target.cleanup().unwrap();
}

#[test]
fn a_rollback_leaves_the_governor_at_zero_after_the_close() {
    let (mut target, db) = fresh("close-governor-rollback");
    let governor = db.governor().clone();
    charged(&db).rollback();
    assert_zero_after_close(db, &governor);
    target.cleanup().unwrap();
}

#[test]
fn a_report_and_every_failure_carry_the_elapsed_time_and_the_limit() {
    let (mut target, db) = fresh("close-outcomes");
    let held = db.clone();
    let began = Instant::now();
    let error = refused(close_within_bound(db));
    assert!(error.elapsed() <= began.elapsed());
    assert_eq!(error.limit(), CloseLimits::DEFAULT_TIME_LIMIT);
    let db = error.into_database();
    drop(held);

    for limit in [Duration::ZERO, Duration::MAX] {
        let began = Instant::now();
        let error = refused(close_with_within_bound(
            db.clone(),
            CloseLimits { time_limit: limit },
        ));
        assert!(error.elapsed() <= began.elapsed());
        assert_eq!(error.limit(), limit);
        assert!(!matches!(error.cause(), CloseCause::Refused(_)), "{error}");
        drop(error);
    }

    let limits = CloseLimits {
        time_limit: Duration::from_secs(20),
    };
    let began = Instant::now();
    let report = close_with_within_bound(db, limits).unwrap();
    // Only an upper bound: that the destructor lies inside `elapsed` holds because the runner
    // reads the clock after it, which a test cannot tell from outside.
    assert!(
        report.elapsed <= began.elapsed(),
        "elapsed is bounded above by the caller's own measurement"
    );
    assert_eq!(report.limit, limits.time_limit);
    assert!(report.disk_headroom.is_ok(), "{:?}", report.disk_headroom);
    target.cleanup().unwrap();
}

#[test]
fn a_headroom_reading_that_fails_or_is_missing_is_a_report_field_and_never_refuses_the_close() {
    for answer in [
        FigureAnswer::Failed,
        FigureAnswer::Missing,
        FigureAnswer::Bytes(7),
    ] {
        let mut target = TemporaryDatabaseTarget::reserve("close-headroom").unwrap();
        let plan = FaultPlan::new();
        let db = Database::create_with_fault_plan_for_test(target.path(), plan.clone()).unwrap();
        plan.arm_headroom_answer(answer);
        let report = close_within_bound(db).unwrap();
        match (answer, &report.disk_headroom) {
            (FigureAnswer::Failed, Err(_)) => {}
            (FigureAnswer::Missing, Ok(MeasurementAvailability::Unavailable)) => {}
            (FigureAnswer::Bytes(7), Ok(MeasurementAvailability::Available(7))) => {}
            (answer, reading) => panic!("{answer:?} became {reading:?}"),
        }
        drop(Database::open(target.path()).unwrap());
        target.cleanup().unwrap();
    }
}
