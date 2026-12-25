//! The facade asks the store whether it takes writes and whether it can be read.

use grax::{Database, SchedulerConfig, StoreReadCheck, StoreWriteCheck};
use grax_storage::{Database as StorageDatabase, StorageError};
use grax_testkit::{TemporaryCleanupAuthority, TemporaryDatabaseTarget};

#[test]
fn both_checks_pass_on_a_healthy_store_and_the_read_check_sees_failing_reads() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("facade-checks").unwrap());
    let storage = StorageDatabase::create(authority.path().unwrap()).unwrap();
    let database = Database::from_storage(storage.clone(), SchedulerConfig::default()).unwrap();
    assert!(matches!(
        database.can_accept_write(),
        StoreWriteCheck::Passed
    ));
    assert!(matches!(database.can_read(), StoreReadCheck::Passed));

    storage.force_read_failures_for_test(true);
    assert!(matches!(
        database.can_read(),
        StoreReadCheck::Failed(StorageError::Io(_))
    ));
    storage.force_read_failures_for_test(false);
    assert!(matches!(database.can_read(), StoreReadCheck::Passed));

    drop((database, storage));
    authority.checked_cleanup().unwrap();
}
