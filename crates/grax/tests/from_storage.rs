//! A facade built over a storage handle the caller keeps: it serves that database, shares its
//! serving claim, and leaves the handle usable when it cannot start.
//!
//! Every scenario runs on a thread of its own with a bound, so a join that never returns fails the
//! test instead of hanging it.

use std::sync::mpsc;
use std::time::Duration;

use grax::{CoreError, Database, Error, MemoryOwner};
use grax_storage::{
    CloseCause, CloseError, CloseLimits, Database as StorageDatabase, RecoveryBudget,
    SchedulerConfig, StorageError,
};
use grax_testkit::{TemporaryCleanupAuthority, TemporaryDatabaseTarget};

const BOUND: Duration = Duration::from_secs(60);

/// Run `scenario` over a fresh target, and clean the target up, on a thread of its own.
fn bounded(tag: &'static str, scenario: impl FnOnce(&std::path::Path) + Send + 'static) {
    let (done, finished) = mpsc::channel();
    let thread = std::thread::spawn(move || {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
        scenario(&authority.path().unwrap());
        authority.checked_cleanup().unwrap();
        done.send(()).unwrap();
    });
    match finished.recv_timeout(BOUND) {
        Ok(()) => thread.join().unwrap(),
        Err(mpsc::RecvTimeoutError::Disconnected) => {
            std::panic::resume_unwind(thread.join().unwrap_err())
        }
        Err(mpsc::RecvTimeoutError::Timeout) => panic!("{tag}: did not finish within {BOUND:?}"),
    }
}

fn start(handle: &StorageDatabase) -> grax::Result<Database> {
    Database::from_storage(handle.clone(), SchedulerConfig::default())
}

/// The handle a close refused because something else holds the database gives back.
fn refused_as_shared(error: CloseError) -> StorageDatabase {
    match error.cause() {
        CloseCause::Refused(alive) => assert!(alive.shared_core, "{alive:?}"),
        other => panic!("expected a refusal, got {other:?}"),
    }
    error.into_database()
}

fn close(handle: StorageDatabase) {
    handle.close_with(CloseLimits::default()).unwrap();
}

fn assert_claim_refused(database: &Database) {
    assert!(matches!(
        database.try_claim_service(2),
        Err(Error::Core(CoreError::AlreadyServing))
    ));
}

#[test]
fn a_facade_over_a_created_and_a_reopened_handle_serves_that_database() {
    bounded("from-storage-routes", |path| {
        let mut committed = Vec::new();
        for reopen in [false, true] {
            let handle = if reopen {
                StorageDatabase::open_reported(path, RecoveryBudget::default())
                    .unwrap()
                    .0
            } else {
                StorageDatabase::create(path).unwrap()
            };
            committed.push(handle.create_node(Vec::new(), Default::default()).unwrap());

            let database = start(&handle).unwrap();
            let count = database
                .session()
                .run("MATCH (n) RETURN n", Default::default())
                .unwrap()
                .rows
                .len();
            assert_eq!(count, committed.len());
            for node in &committed {
                assert!(database.storage().node(*node).unwrap().is_some());
            }

            let kept = refused_as_shared(
                handle
                    .close_with(CloseLimits::default())
                    .expect_err("the facade holds the database"),
            );
            drop(database);
            close(kept);
        }
    });
}

#[test]
fn a_facade_built_again_over_the_handle_keeps_the_held_claim() {
    bounded("from-storage-rewrap", |path| {
        let handle = StorageDatabase::create(path).unwrap();
        let first = start(&handle).unwrap();
        let guard = first.try_claim_service(1).unwrap();
        first.mark_service_started();
        assert!(handle.serving_claim().has_ever_started_service());
        drop(first);

        let second = start(&handle).unwrap();
        assert!(second.has_ever_started_service());
        assert!(second.is_serving());
        assert_claim_refused(&second);
        drop(guard);
        drop(second.try_claim_service(2).unwrap());
    });
}

#[test]
fn a_second_facade_needs_the_first_scheduler_joined_and_shares_its_claim() {
    bounded("from-storage-second", |path| {
        let handle = StorageDatabase::create(path).unwrap();
        let first = start(&handle).unwrap();
        let _guard = first.try_claim_service(1).unwrap();
        assert!(matches!(
            start(&handle),
            Err(Error::Storage(StorageError::SchedulerAlreadyRunning))
        ));

        first.begin_shutdown();
        first.join().unwrap();
        let second = start(&handle).unwrap();
        assert_claim_refused(&second);
        assert_eq!(second.service_claim_grants(), 1);
    });
}

#[test]
fn a_start_that_fails_leaves_the_callers_handle_usable() {
    bounded("from-storage-failed", |path| {
        let handle = StorageDatabase::create(path).unwrap();
        let committed = handle.create_node(Vec::new(), Default::default()).unwrap();
        let governor = handle.governor().clone();
        let reserved = governor.in_use();
        let zero = SchedulerConfig {
            batch_size: 0,
            ..SchedulerConfig::default()
        };
        assert!(matches!(
            Database::from_storage(handle.clone(), zero),
            Err(Error::Storage(StorageError::InvalidArgument { .. }))
        ));
        assert_eq!(governor.in_use(), reserved);
        assert!(handle.node(committed).unwrap().is_some());

        // Leave less than the scheduler reserves, so that it fails after it has registered.
        let filled = governor
            .try_reserve(MemoryOwner::Query, governor.cap() - reserved - 100)
            .unwrap();
        assert!(matches!(
            start(&handle),
            Err(Error::Storage(StorageError::Resource(_)))
        ));
        assert_eq!(governor.in_use(), governor.cap() - 100);
        assert!(handle.node(committed).unwrap().is_some());
        drop(filled);
        assert_eq!(governor.in_use(), reserved);

        drop(start(&handle).unwrap());
        // Refused if a failed start had left a share or a registered scheduler.
        close(handle);
        close(StorageDatabase::open(path).unwrap());
    });
}
