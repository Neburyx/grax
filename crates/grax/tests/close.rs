//! A facade close stops its scheduler before storage decides, and every refusal gives a usable
//! handle back.
//!
//! Every scenario runs, with its fixture, on a thread of its own with a bound, so a join or a
//! close that never returns fails the test instead of hanging it.

use std::path::Path;
use std::sync::mpsc;
use std::time::{Duration, Instant};

use grax::{CloseLimits, CoreError, Database, DatabaseCloseError, Error, SchedulerState};
use grax_core::{MemoryOwner, PropMap, Value};
use grax_storage::{
    CloseCause, CloseError, CloseStep, Database as StorageDatabase, JobStatus, SchedulerConfig,
    StorageError,
};
use grax_testkit::{TemporaryCleanupAuthority, TemporaryDatabaseTarget};

const BOUND: Duration = Duration::from_secs(60);

/// What a scheduler reserves to start.
const SCHEDULER_BYTES: usize = 4096;

/// A scheduler that, once it has found nothing to do or been refused, stays waiting.
fn parked() -> SchedulerConfig {
    let hour = Duration::from_secs(3600);
    SchedulerConfig {
        poll_interval: hour,
        base_backoff: hour,
        max_backoff: hour,
        ..SchedulerConfig::default()
    }
}

/// Wait until the worker of a [`parked`] scheduler is waiting. Until then its first sweep may
/// hold reads and reservations of its own.
fn wait_parked(database: &Database) {
    let deadline = Instant::now() + BOUND / 2;
    while database.scheduler_idle_waits() == 0 {
        assert!(Instant::now() < deadline, "the scheduler never went idle");
        std::thread::sleep(Duration::from_millis(1));
    }
}

/// A database of `nodes` committed nodes whose scheduler is waiting.
fn create_parked(path: &Path, nodes: usize) -> Database {
    let database = Database::create_with_scheduler_config(path, parked()).unwrap();
    add_nodes(&database, nodes);
    wait_parked(&database);
    database
}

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

/// Commit `count` nodes.
fn add_nodes(database: &Database, count: usize) {
    let mut write = database.begin_write().unwrap();
    for value in 0..count {
        write
            .run(&format!("CREATE (:P {{v: {value}}})"), Default::default())
            .unwrap();
    }
    write.commit().unwrap();
}

fn node_rows(database: &Database) -> usize {
    database
        .session()
        .run("MATCH (n) RETURN n", Default::default())
        .unwrap()
        .rows
        .len()
}

/// The path is free: it opens again, holding `nodes` committed nodes.
fn assert_released(path: &Path, nodes: u64) {
    let reopened = StorageDatabase::open(path).unwrap();
    assert_eq!(reopened.node_count().unwrap(), nodes);
    reopened.close_with(CloseLimits::default()).unwrap();
}

fn assert_still_held(path: &Path) {
    assert!(matches!(
        StorageDatabase::open(path),
        Err(StorageError::DatabaseBusy { .. })
    ));
}

fn close(database: Database) {
    database.close_with(CloseLimits::default()).unwrap();
}

/// A refusal before anything was stopped: the facade and what was seen holding it.
fn held(database: Database) -> (Database, usize, u64, String) {
    let error = database
        .close_with(CloseLimits::default())
        .expect_err("the facade is held");
    let message = error.to_string();
    match error {
        DatabaseCloseError::Held {
            database,
            facade_holders,
            open_reads,
        } => (database, facade_holders, open_reads, message),
        other => panic!("expected the facade to be held, got {other:?}"),
    }
}

/// A refusal by storage, after the scheduler was stopped.
fn storage_refusal(database: Database, limits: CloseLimits) -> CloseError {
    match database.close_with(limits) {
        Err(DatabaseCloseError::Storage(error)) => error,
        other => panic!("expected a storage refusal, got {other:?}"),
    }
}

fn assert_claim_refused(database: &Database) {
    assert!(matches!(
        database.try_claim_service(2),
        Err(Error::Core(CoreError::AlreadyServing))
    ));
}

#[test]
fn a_close_with_an_index_build_pending_releases_the_path() {
    bounded("close-building", |path| {
        let handle = StorageDatabase::create(path).unwrap();
        let registration = handle.create_index_named("P", "v").unwrap();
        let (label, prop) = (registration.record.label, registration.record.prop);
        for value in 0..3 {
            let props = PropMap::from([(prop, Value::Int(value))]);
            handle.create_node(vec![label], props).unwrap();
        }
        // Room for the scheduler to start and none to run a segment, so the build stays pending
        // however the threads are scheduled.
        let governor = handle.governor().clone();
        let spare = governor.cap() - governor.in_use() - SCHEDULER_BYTES;
        let withheld = governor
            .try_reserve(MemoryOwner::JobStaging, spare)
            .unwrap();
        let database = Database::from_storage(handle, parked()).unwrap();
        assert_eq!(database.scheduler_state(), SchedulerState::Running);
        // The scheduler took exactly the room left for it; if it now takes less, this shows.
        assert_eq!(governor.in_use(), governor.cap());

        close(database);

        assert_eq!(governor.in_use(), spare);
        drop(withheld);
        assert_eq!(governor.in_use(), 0);
        let reopened = StorageDatabase::open(path).unwrap();
        assert_eq!(reopened.node_count().unwrap(), 3);
        let record = reopened
            .snapshot_read()
            .unwrap()
            .index_job(registration.job_id.get());
        assert_eq!(record.unwrap().unwrap().status, JobStatus::Building);
        reopened.close_with(CloseLimits::default()).unwrap();
    });
}

#[test]
fn an_open_read_transaction_refuses_the_close_and_nothing_stops() {
    bounded("close-read-held", |path| {
        let database = create_parked(path, 2);
        let governor = database.governor().clone();
        let read = database.begin_read().unwrap();
        let reserved = governor.in_use();

        let (database, facade_holders, open_reads, _) = held(database);
        assert_eq!(governor.in_use(), reserved);

        assert_eq!((facade_holders, open_reads), (1, 1));
        let rows = read.run("MATCH (n) RETURN n", Default::default()).unwrap();
        assert_eq!(rows.rows.len(), 2);
        assert_eq!(database.scheduler_state(), SchedulerState::Running);
        assert_eq!(node_rows(&database), 2);
        assert_still_held(path);

        drop(read);
        close(database);
        assert_eq!(governor.in_use(), 0);
        assert_released(path, 2);
    });
}

#[test]
fn every_other_clone_is_counted() {
    bounded("close-clones", |path| {
        let database = create_parked(path, 1);
        let first = database.clone();
        let second = database.clone();
        let reserved = database.governor().in_use();

        let (database, facade_holders, open_reads, message) = held(database);
        assert_eq!(database.governor().in_use(), reserved);
        assert_eq!((facade_holders, open_reads), (2, 0));
        assert_eq!(
            message,
            "close refused: the facade was shared (2 other handles and 0 open reads observed)"
        );
        drop(first);
        let (database, facade_holders, open_reads, _) = held(database);
        assert_eq!(database.governor().in_use(), reserved);
        assert_eq!((facade_holders, open_reads), (1, 0));
        assert_eq!(node_rows(&database), 1);
        assert_eq!(second.scheduler_state(), SchedulerState::Running);
        assert_eq!(node_rows(&second), 1);

        drop(second);
        close(database);
        assert_released(path, 1);
    });
}

#[test]
fn an_unfinished_stream_refuses_the_close_and_still_delivers() {
    bounded("close-stream-held", |path| {
        let database = create_parked(path, 3);
        let governor = database.governor().clone();
        let reserved = governor.in_use();
        let mut stream = database
            .session()
            .stream("MATCH (n) RETURN n", Default::default())
            .unwrap();

        let (database, facade_holders, open_reads, _) = held(database);

        assert_eq!((facade_holders, open_reads), (1, 1));
        let mut rows = 0;
        while let Some(batch) = stream.next_batch().unwrap() {
            rows += batch.len();
        }
        assert_eq!(rows, 3);
        stream.close();
        assert_eq!(governor.in_use(), reserved);
        close(database);
        assert_eq!(governor.in_use(), 0);
        assert_released(path, 3);
    });
}

#[test]
fn a_refused_storage_close_keeps_the_held_claim_and_the_data() {
    bounded("close-zero-limit", |path| {
        let handle = StorageDatabase::create(path).unwrap();
        let committed = handle.create_node(Vec::new(), Default::default()).unwrap();
        let reserved = handle.governor().in_use();
        let database = Database::from_storage(handle, SchedulerConfig::default()).unwrap();
        let guard = database.try_claim_service(1).unwrap();

        let zero = CloseLimits {
            time_limit: Duration::ZERO,
        };
        let error = storage_refusal(database, zero);
        assert!(matches!(
            error.cause(),
            CloseCause::LimitSpent(CloseStep::Entry)
        ));
        assert_eq!(error.limit(), Duration::ZERO);
        let handle = error.into_database();
        assert_eq!(handle.governor().in_use(), reserved);
        assert!(handle.node(committed).unwrap().is_some());
        assert_still_held(path);

        let database = Database::from_storage(handle, SchedulerConfig::default()).unwrap();
        assert_eq!(database.scheduler_state(), SchedulerState::Running);
        assert_claim_refused(&database);
        drop(guard);
        drop(database.try_claim_service(2).unwrap());
        close(database);
        assert_released(path, 1);
    });
}

#[test]
fn a_held_guard_does_not_refuse_a_close() {
    bounded("close-guard-held", |path| {
        let database = Database::create(path).unwrap();
        add_nodes(&database, 1);
        let guard = database.try_claim_service(1).unwrap();

        close(database);

        assert_released(path, 1);
        drop(guard);
    });
}

#[test]
fn a_kept_storage_handle_refuses_the_close_until_it_is_dropped() {
    bounded("close-handle-kept", |path| {
        let handle = StorageDatabase::create(path).unwrap();
        let committed = handle.create_node(Vec::new(), Default::default()).unwrap();
        let reserved = handle.governor().in_use();
        let database = Database::from_storage(handle.clone(), SchedulerConfig::default()).unwrap();

        let error = storage_refusal(database, CloseLimits::default());
        match error.cause() {
            CloseCause::Refused(alive) => {
                assert!(
                    alive.shared_core && !alive.scheduler_registered,
                    "{alive:?}"
                );
            }
            other => panic!("expected a refusal, got {other:?}"),
        }
        assert_eq!(handle.governor().in_use(), reserved);
        assert!(handle.node(committed).unwrap().is_some());
        let returned = error.into_database();

        drop(handle);
        assert!(returned.node(committed).unwrap().is_some());
        returned.close_with(CloseLimits::default()).unwrap();
        assert_released(path, 1);
    });
}

#[test]
fn a_storage_snapshot_refuses_the_close_with_the_scheduler_already_gone() {
    bounded("close-snapshot-held", |path| {
        let handle = StorageDatabase::create(path).unwrap();
        let committed = handle.create_node(Vec::new(), Default::default()).unwrap();
        let id = handle.database_id();
        let governor = handle.governor().clone();
        let reserved = governor.in_use();
        let database = Database::from_storage(handle, SchedulerConfig::default()).unwrap();
        let snapshot = database.storage().snapshot_read().unwrap();

        let error = storage_refusal(database, CloseLimits::default());
        match error.cause() {
            CloseCause::Refused(alive) => {
                assert_eq!(alive.open_reads, 1);
                assert_eq!(alive.other_holders, Some(0), "{alive:?}");
                assert!(
                    !alive.scheduler_registered && !alive.writer_active,
                    "{alive:?}"
                );
            }
            other => panic!("expected a refusal, got {other:?}"),
        }
        assert_eq!(governor.in_use(), reserved);
        assert!(snapshot.node(committed, id).unwrap().is_some());

        let database =
            Database::from_storage(error.into_database(), SchedulerConfig::default()).unwrap();
        assert_eq!(node_rows(&database), 1);
        drop(snapshot);
        close(database);
        assert_released(path, 1);
    });
}
