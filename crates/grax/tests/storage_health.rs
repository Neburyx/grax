//! The facade answers with the store's own health.

use std::time::{Duration, Instant};

use grax::{Database, PressureState, SchedulerObservation, StorageHealthState};
use grax_core::{LabelId, PropKeyId, PropMap, Value};
use grax_storage::{
    Database as StorageDatabase, FaultSite, FaultStatusKind, SchedulerConfig, StorageError,
};
use grax_testkit::{TemporaryCleanupAuthority, TemporaryDatabaseTarget};

#[test]
fn every_accessor_answers_for_a_healthy_and_a_failed_store() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("facade-health").unwrap());
    let storage = StorageDatabase::create(authority.path().unwrap()).unwrap();
    let database = Database::from_storage(storage.clone(), SchedulerConfig::default()).unwrap();
    assert_eq!(database.storage_health().state, StorageHealthState::Healthy);
    assert!(database.write_refusal().is_none());
    assert!(!database.latest_commit_failed_io());
    assert_eq!(
        database.memory_pressure().unwrap().state,
        PressureState::Normal
    );
    assert_eq!(database.scheduler_consecutive_failures(), 0);
    assert_eq!(
        database.scheduler_observation(),
        SchedulerObservation::default()
    );

    let _ = storage.report_status_for_test(FaultStatusKind::Io, "IO error: x", FaultSite::Commit);
    assert!(database.latest_commit_failed_io());
    let _ = storage.report_status_for_test(
        FaultStatusKind::Corruption,
        "Corruption: x",
        FaultSite::Read,
    );
    assert!(matches!(
        database.write_refusal(),
        Some(StorageError::WriteRefused { .. })
    ));
    let health = database.storage_health();
    assert_eq!(health.state, StorageHealthState::Failed);
    assert!(health.cause.is_some());

    drop((database, storage));
    authority.checked_cleanup().unwrap();
}

#[test]
fn a_failed_scheduler_tick_is_counted_and_seen_at_the_ceiling() {
    const HOUR: Duration = Duration::from_secs(3600);
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("facade-scheduler").unwrap(),
    );
    let storage = StorageDatabase::create(authority.path().unwrap()).unwrap();
    storage
        .create_node(
            vec![LabelId(1)],
            PropMap::from([(PropKeyId(1), Value::Int(1))]),
        )
        .unwrap();
    storage.create_index(LabelId(1), PropKeyId(1)).unwrap();
    // The backfill is due, so the first tick meets the refusal, and then waits for an hour.
    storage.refuse_next_maintenance_admission_for_test();
    let config = SchedulerConfig {
        batch_size: 4,
        poll_interval: HOUR,
        base_backoff: HOUR,
        max_backoff: HOUR,
    };
    let database = Database::from_storage(storage.clone(), config).unwrap();

    let deadline = Instant::now() + Duration::from_secs(30);
    while database.scheduler_consecutive_failures() == 0 {
        assert!(Instant::now() < deadline, "no tick failed");
        std::thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(database.scheduler_consecutive_failures(), 1);
    assert_eq!(
        database.scheduler_observation(),
        SchedulerObservation {
            consecutive_failures: 1,
            backoff_at_ceiling: true,
        }
    );

    drop((database, storage));
    authority.checked_cleanup().unwrap();
}
