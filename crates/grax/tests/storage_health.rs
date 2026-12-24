//! The facade answers with the store's own health.

use grax::{Database, StorageHealthState};
use grax_storage::{Database as StorageDatabase, FaultSite, FaultStatusKind, SchedulerConfig};
use grax_testkit::{TemporaryCleanupAuthority, TemporaryDatabaseTarget};

#[test]
fn a_healthy_and_a_failed_store_are_reported() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("facade-health").unwrap());
    let storage = StorageDatabase::create(authority.path().unwrap()).unwrap();
    let database = Database::from_storage(storage.clone(), SchedulerConfig::default()).unwrap();
    assert_eq!(database.storage_health().state, StorageHealthState::Healthy);

    let _ = storage.report_status_for_test(
        FaultStatusKind::Corruption,
        "Corruption: x",
        FaultSite::Read,
    );
    let health = database.storage_health();
    assert_eq!(health.state, StorageHealthState::Failed);
    assert!(health.cause.is_some());

    drop((database, storage));
    authority.checked_cleanup().unwrap();
}
