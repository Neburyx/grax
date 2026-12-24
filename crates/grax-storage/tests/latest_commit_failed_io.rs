//! The flag that says the engine answered the latest commit with an I/O error.

use grax_core::PropMap;
use grax_storage::{Database, FaultPlan, FaultSite, FaultStatusKind, StorageError};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};

fn with_store(tag: &str, test: impl FnOnce(&Database, &FaultPlan)) {
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
    let plan = FaultPlan::new();
    let owned = OwnedTemporaryDatabase::create(&authority, |path| {
        Database::create_with_fault_plan_for_test(path, plan.clone())
    })
    .unwrap();
    test(owned.handle(), &plan);
}

fn write(db: &Database) -> Result<(), StorageError> {
    db.create_node(Vec::new(), PropMap::new()).map(drop)
}

#[test]
fn only_an_io_status_of_a_commit_sets_it_and_only_a_successful_commit_clears_it() {
    with_store("commit-flag", |db, plan| {
        assert!(!db.latest_commit_failed_io());

        for (kind, message) in [
            (FaultStatusKind::Busy, "Resource busy: x"),
            (FaultStatusKind::Incomplete, "Result incomplete: x"),
        ] {
            plan.arm_next_commit_failure_with_status(kind, message);
            write(db).unwrap_err();
            assert!(!db.latest_commit_failed_io(), "{kind:?}");
        }
        for site in [FaultSite::Write, FaultSite::Flush, FaultSite::LogSync] {
            let _ = db.report_status_for_test(FaultStatusKind::Io, "IO error: x", site);
        }
        assert!(!db.latest_commit_failed_io());
    });
    with_store("commit-flag-io", |db, plan| {
        plan.arm_next_commit_failure_with_status(FaultStatusKind::Io, "IO error: x");
        write(db).unwrap_err();
        assert!(db.latest_commit_failed_io());

        // A failure that is no status of the engine says nothing either way.
        plan.arm_next_commit_failure();
        write(db).unwrap_err();
        assert!(db.latest_commit_failed_io());
        plan.arm_next_commit_failure_with_status(FaultStatusKind::Busy, "Resource busy: x");
        write(db).unwrap_err();
        assert!(db.latest_commit_failed_io());

        write(db).unwrap();
        assert!(!db.latest_commit_failed_io());

        // The engine applied this commit; only the caller is told it failed.
        plan.arm_next_commit_failure_with_status(FaultStatusKind::Io, "IO error: x");
        write(db).unwrap_err();
        plan.arm_after_commit_failure();
        write(db).unwrap_err();
        assert!(!db.latest_commit_failed_io());
    });
}

#[test]
fn a_full_device_sets_it_a_refusal_keeps_it_and_a_new_open_starts_clear() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("commit-flag-full").unwrap(),
    );
    let plan = FaultPlan::new();
    let owned = OwnedTemporaryDatabase::create(&authority, |path| {
        Database::create_with_fault_plan_for_test(path, plan.clone())
    })
    .unwrap();
    let db = owned.handle();
    plan.arm_no_space_after_bytes(0);
    assert!(matches!(write(db), Err(StorageError::NoSpace)));
    assert!(db.latest_commit_failed_io());
    assert!(matches!(write(db), Err(StorageError::WriteRefused { .. })));
    assert!(db.latest_commit_failed_io());

    drop(owned);
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::open(path)).unwrap();
    assert!(!owned.handle().latest_commit_failed_io());
}
