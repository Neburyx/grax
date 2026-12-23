//! What a facade close keeps when its scheduler was already settled, when its worker panicked,
//! and when the close itself unwinds.
//!
//! Every scenario runs, with its fixture, on a thread of its own with a bound, so a join or a
//! close that never returns fails the test instead of hanging it.

use std::panic::{catch_unwind, AssertUnwindSafe};
use std::path::Path;
use std::sync::mpsc;
use std::time::Duration;

use grax::{CloseLimits, Database, DatabaseCloseError, Error, SchedulerState};
use grax_core::{PropMap, Value};
use grax_storage::{
    CloseFaultPoint, Database as StorageDatabase, FaultPlan, JobStatus, SchedulerConfig,
};
use grax_testkit::{TemporaryCleanupAuthority, TemporaryDatabaseTarget};

const BOUND: Duration = Duration::from_secs(60);

/// Run `scenario` over a fresh target, and clean the target up, on a thread of its own.
fn bounded(tag: &'static str, scenario: impl FnOnce(&Path) + Send + 'static) {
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

fn node_rows(database: &Database) -> usize {
    database
        .session()
        .run("MATCH (n) RETURN n", Default::default())
        .unwrap()
        .rows
        .len()
}

#[test]
fn a_refused_close_keeps_a_settled_scheduler_settled() {
    bounded("close-settled-refused", |path| {
        let database = Database::create(path).unwrap();
        database
            .session()
            .run("CREATE (:P)", Default::default())
            .unwrap();
        let governor = database.governor().clone();
        let other = database.clone();
        database.begin_shutdown();
        database.join().unwrap();
        let reserved = governor.in_use();

        let database = match database.close_with(CloseLimits::default()) {
            Err(DatabaseCloseError::Held { database, .. }) => database,
            refused => panic!("expected the facade to be held, got {refused:?}"),
        };

        assert_eq!(database.scheduler_state(), SchedulerState::Stopped);
        database.join().unwrap();
        assert_eq!(governor.in_use(), reserved);
        assert_eq!(node_rows(&database), 1);
        drop(other);
        database.close_with(CloseLimits::default()).unwrap();
        assert_eq!(governor.in_use(), 0);
        let reopened = StorageDatabase::open(path).unwrap();
        assert_eq!(reopened.node_count().unwrap(), 1);
    });
}

#[test]
fn a_worker_that_panicked_is_reported_by_join_and_does_not_stop_the_close() {
    bounded("close-worker-panicked", |path| {
        let plan = FaultPlan::new();
        let handle = StorageDatabase::create_with_fault_plan_for_test(path, plan.clone()).unwrap();
        let registration = handle.create_index_named("P", "v").unwrap();
        let props = PropMap::from([(registration.record.prop, Value::Int(1))]);
        handle
            .create_node(vec![registration.record.label], props)
            .unwrap();
        let governor = handle.governor().clone();
        let reserved = governor.in_use();
        let (notify, panicking) = mpsc::channel();
        plan.configure_panic_on_commit_for_named_thread(
            "grax-index-scheduler",
            "injected commit panic",
            notify,
        );
        plan.arm_commit_panic();
        let database = Database::from_storage(handle, SchedulerConfig::default()).unwrap();
        panicking
            .recv_timeout(BOUND / 2)
            .expect("the worker never came to commit");

        let first = database.join();
        assert!(matches!(first, Err(Error::Scheduler(_))), "{first:?}");
        assert!(matches!(database.join(), Err(Error::Scheduler(_))));
        assert_eq!(database.scheduler_state(), SchedulerState::Panicked);
        assert_eq!(governor.in_use(), reserved);
        assert_eq!(node_rows(&database), 1);

        database.close_with(CloseLimits::default()).unwrap();

        assert_eq!(governor.in_use(), 0);
        let reopened = StorageDatabase::open(path).unwrap();
        assert_eq!(reopened.node_count().unwrap(), 1);
        let snapshot = reopened.snapshot_read().unwrap();
        let job = snapshot.index_job(registration.job_id.get()).unwrap();
        assert_eq!(job.unwrap().status, JobStatus::Building);
    });
}

#[test]
fn a_close_that_unwinds_frees_the_path_and_the_reservations() {
    bounded("close-unwinds", |path| {
        let plan = FaultPlan::new();
        let handle = StorageDatabase::create_with_fault_plan_for_test(path, plan.clone()).unwrap();
        handle.create_node(Vec::new(), PropMap::new()).unwrap();
        let governor = handle.governor().clone();
        let database = Database::from_storage(handle, SchedulerConfig::default()).unwrap();
        let guard = database.try_claim_service(1).unwrap();
        plan.arm_close_panic(CloseFaultPoint::SyncLog);

        let payload = catch_unwind(AssertUnwindSafe(move || {
            database.close_with(CloseLimits::default()).map(drop)
        }))
        .expect_err("the armed panic did not fire");

        let said = payload.downcast_ref::<&str>().copied().unwrap_or_default();
        assert!(said.contains("log sync"), "{said}");
        assert_eq!(governor.in_use(), 0);
        // The path claim is gone with the unwound handle. The guard is a serving claim on that
        // database and is still held: the reopened one has a serving claim of its own.
        let reopened = Database::open(path).unwrap();
        assert_eq!(node_rows(&reopened), 1);
        drop(reopened.try_claim_service(2).unwrap());
        reopened.close_with(CloseLimits::default()).unwrap();
        drop(guard);
    });
}
