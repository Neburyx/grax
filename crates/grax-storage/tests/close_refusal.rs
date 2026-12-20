//! A close with anything still holding the database is refused with what it saw, returns the handle
//! usable and changes nothing; once the holders are gone the close succeeds.
#![cfg(unix)]

mod close_support;
mod commit_matrix;

use close_support::{fresh, refused, vector, OWNERS};
use commit_matrix::process::{spawn_child, terminate_within, BOUND};
use grax_core::MemoryOwner;
use grax_storage::{
    CloseCause, CloseLimits, CloseStep, Database, IndexScheduler, StorageError,
    TraversalScanProduct,
};
use grax_testkit::{TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use std::sync::Arc;
use std::time::Duration;

fn alive(error: &grax_storage::CloseError) -> grax_storage::Alive {
    match error.cause() {
        CloseCause::Refused(alive) => *alive,
        other => panic!("expected a refusal, got {other:?}"),
    }
}

#[test]
fn closing_the_only_handle_succeeds_within_the_default_limit() {
    let (mut target, db) = fresh("close-smoke");
    let report = db.close().unwrap();
    assert_eq!(report.limit, CloseLimits::DEFAULT_TIME_LIMIT);
    assert_eq!(CloseLimits::default().time_limit, Duration::from_secs(30));
    assert!(report.elapsed < report.limit);
    drop(Database::open(target.path()).unwrap());
    target.cleanup().unwrap();
}

#[test]
fn a_clone_refuses_the_close_and_every_handle_still_works() {
    let (mut target, db) = fresh("close-clone");
    let other = db.clone();
    let error = refused(db.close());
    let seen = alive(&error);
    assert!(seen.shared_core);
    assert_eq!(seen.other_holders, Some(1));
    assert_eq!(seen.open_reads, 0);
    assert!(!seen.writer_active && !seen.scheduler_registered);
    assert!(error.to_string().contains("close refused"), "{error}");
    assert_eq!(error.limit(), CloseLimits::DEFAULT_TIME_LIMIT);

    let db = error.into_database();
    assert_eq!(db.commit_seq().unwrap(), other.commit_seq().unwrap());
    drop(other);
    db.close().unwrap();
    target.cleanup().unwrap();
}

#[test]
fn a_lease_refuses_with_its_age_and_the_database_reports_the_same_age() {
    let (mut target, db) = fresh("close-lease");
    assert_eq!(db.oldest_read_age(), None);
    let snapshot = db.snapshot_read().unwrap();
    std::thread::sleep(Duration::from_millis(20));

    // The lease is the only other holder: the closing handle is the original.
    let error = refused(db.close());
    let seen = alive(&error);
    assert!(seen.shared_core);
    assert_eq!(seen.other_holders, Some(0));
    assert_eq!(seen.open_reads, 1);
    assert!(seen.oldest_read_age.unwrap() >= Duration::from_millis(20));
    assert!(error
        .to_string()
        .contains("read pins retained by a lease or an unfinished cursor"));

    let db = error.into_database();
    assert!(db.oldest_read_age().unwrap() >= Duration::from_millis(20));
    assert_eq!(snapshot.commit_seq().unwrap(), db.commit_seq().unwrap());
    assert_eq!(snapshot.node_count().unwrap(), 3, "the lease still reads");
    drop(snapshot);
    assert_eq!(db.oldest_read_age(), None);
    db.close().unwrap();
    target.cleanup().unwrap();
}

#[test]
fn an_unfinished_cursor_keeps_its_pin_after_its_snapshot_is_dropped() {
    let (mut target, db) = fresh("close-cursor");
    let snapshot = db.snapshot_read().unwrap();
    let mut cursor = snapshot.all_nodes_cursor(None).unwrap();
    assert!(cursor.next().unwrap().is_ok());
    drop(snapshot);

    // The unfinished cursor is the only other holder: the closing handle is the original.
    let error = refused(db.close());
    assert_eq!(alive(&error).open_reads, 1);
    assert!(alive(&error).shared_core);
    assert_eq!(alive(&error).other_holders, Some(0));
    let db = error.into_database();
    assert_eq!(db.node_count().unwrap(), 3, "the handle is usable");
    assert!(cursor.next().unwrap().is_ok(), "the cursor still delivers");
    assert!(cursor.next().unwrap().is_ok());
    assert!(cursor.next().is_none());
    drop(cursor);
    db.close().unwrap();
    target.cleanup().unwrap();
}

#[test]
fn a_registered_scheduler_refuses_until_it_is_closed() {
    let (mut target, db) = fresh("close-scheduler");
    let scheduler = IndexScheduler::spawn(Arc::new(db.clone())).unwrap();

    let error = refused(db.clone().close());
    let seen = alive(&error);
    assert!(seen.scheduler_registered && seen.shared_core);
    assert!(seen.other_holders.is_some_and(|holders| holders >= 1));
    assert!(error.to_string().contains("index scheduler"));

    drop(error);
    scheduler.close();
    db.close().unwrap();
    target.cleanup().unwrap();
}

#[test]
fn a_limit_that_has_passed_or_cannot_be_used_refuses_before_anything_else() {
    let (mut target, db) = fresh("close-limits");
    let error = refused(db.close_with(CloseLimits {
        time_limit: Duration::ZERO,
    }));
    assert!(matches!(
        error.cause(),
        CloseCause::LimitSpent(CloseStep::Entry)
    ));
    assert_eq!(error.limit(), Duration::ZERO);
    let db = error.into_database();

    let error = refused(db.close_with(CloseLimits {
        time_limit: Duration::MAX,
    }));
    assert!(matches!(
        error.cause(),
        CloseCause::Storage {
            step: CloseStep::Entry,
            error: StorageError::Io(_)
        }
    ));
    let db = error.into_database();
    assert_eq!(db.node_count().unwrap(), 3, "the handle is usable");

    // The clock may not have advanced by a nanosecond between the checks, so either outcome is
    // sound; a refusal must be a spent limit and must return a usable handle.
    match db.close_with(CloseLimits {
        time_limit: Duration::from_nanos(1),
    }) {
        Ok(report) => assert_eq!(report.limit, Duration::from_nanos(1)),
        Err(error) => {
            assert!(matches!(error.cause(), CloseCause::LimitSpent(_)));
            error.into_database().close().unwrap();
        }
    }
    target.cleanup().unwrap();
}

#[test]
fn a_contender_is_busy_while_the_returned_handle_lives_and_opens_after_the_close() {
    let (mut target, db) = fresh("close-contender");
    let other = db.clone();
    let db = refused(db.close()).into_database();
    // The extra clone is gone: the returned handle alone owns the path.
    drop(other);
    assert!(matches!(
        Database::open(target.path()),
        Err(StorageError::DatabaseBusy { .. })
    ));
    db.close().unwrap();
    drop(Database::open(target.path()).unwrap());
    target.cleanup().unwrap();
}

#[test]
fn a_refused_close_changes_no_governor_figure() {
    let (mut target, db) = fresh("close-governor-refused");
    let governor = db.governor().clone();
    let snapshot = db.snapshot_read().unwrap();
    let mut cursor = snapshot.all_nodes_cursor(Some(&governor)).unwrap();
    assert!(cursor.next().unwrap().is_ok());
    let before = vector(&governor);
    assert!(before.0 > 0 && governor.in_use_by(MemoryOwner::StoreCache) > 0);
    assert!(
        governor.in_use_by(MemoryOwner::Query) > 0,
        "the cursor's own charge is positive before the refusal"
    );

    let error = refused(db.close());
    match error.cause() {
        CloseCause::Refused(alive) => {
            assert!(alive.open_reads > 0, "the read pins are named");
            assert!(!alive.scheduler_registered && !alive.writer_active);
        }
        other => panic!("expected a refusal by the read pins: {other:?}"),
    }
    assert_eq!(vector(&governor), before);
    let db = error.into_database();

    drop(cursor);
    drop(snapshot);
    db.close().unwrap();
    target.cleanup().unwrap();
}

#[test]
fn a_refused_then_retried_close_leaves_the_governor_at_zero() {
    let (mut target, db) = fresh("close-governor-retried");
    let governor = db.governor().clone();
    let scheduler = IndexScheduler::spawn(Arc::new(db.clone())).unwrap();
    assert!(governor.in_use_by(MemoryOwner::JobStaging) > 0);
    let before = vector(&governor);

    let error = refused(db.close());
    match error.cause() {
        CloseCause::Refused(alive) => {
            assert!(alive.scheduler_registered, "the scheduler is named");
        }
        other => panic!("expected a refusal by the scheduler: {other:?}"),
    }
    let db = error.into_database();
    assert_eq!(vector(&governor), before);
    scheduler.close();
    db.close().unwrap();

    // Read before the fixture is cleaned up.
    assert_eq!(governor.in_use(), 0);
    assert!(OWNERS.iter().all(|owner| governor.in_use_by(*owner) == 0));
    target.cleanup().unwrap();
}

/// The exit code of a child that ran the whole leaked-writer scenario.
const LEAKED_WRITER_DONE: i32 = 42;

/// The child of the leaked-writer test. Without the scenario variable it is a trivial pass.
#[test]
fn close_refusal_child_entrypoint() {
    if std::env::var("GRAX_CRASH_SCENARIO").as_deref() != Ok("leaked_writer") {
        return;
    }
    let path = std::env::var("GRAX_CRASH_DB").expect("GRAX_CRASH_DB");
    let db = Database::create(&path).expect("child create");
    let writer = db.begin_write().expect("child writer");
    std::mem::forget(writer);

    let error = refused(db.close());
    assert!(alive(&error).writer_active);
    assert!(!alive(&error).shared_core);
    let db = error.into_database();
    assert!(db.write_txn_active());
    assert_eq!(db.commit_seq().expect("the handle still reads"), 0);
    // The leaked transaction is not recoverable here: leave without any teardown, by a code only
    // the end of this scenario produces (the no-scenario run of this test exits zero).
    std::process::exit(LEAKED_WRITER_DONE);
}

#[test]
fn a_leaked_writer_refuses_the_close_in_a_bounded_child() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("close-leaked-writer").unwrap(),
    );
    let running = spawn_child(
        &authority,
        "close_refusal_child_entrypoint",
        "leaked_writer",
    );
    let terminated = terminate_within(running, BOUND);
    assert_eq!(
        terminated.status().code(),
        Some(LEAKED_WRITER_DONE),
        "{:?}",
        terminated.status()
    );
}
