//! A schema change on a store that refuses writes is turned away before it reads anything.

use grax_query::{dispatch_statement, DispatchError, StatementClass};
use grax_storage::{Database, FaultPlan, FaultStatusKind, StorageError};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};

#[test]
fn a_refused_schema_change_makes_no_read_and_explain_still_runs() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("refused-ddl").unwrap());
    let plan = FaultPlan::new();
    let owned = OwnedTemporaryDatabase::create(&authority, |path| {
        Database::create_with_fault_plan_for_test(path, plan.clone())
    })
    .unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    db.create_index_named("Person", "name").unwrap();
    assert!(db.write_refusal().is_none());

    plan.arm_next_commit_failure_with_status(
        FaultStatusKind::Io,
        "IO error: No space left on device: planted",
    );
    db.create_index_named("Person", "age").unwrap_err();
    assert!(db.write_refusal().is_some());

    let before = db.reads_opened_for_test();
    for src in [
        "CREATE INDEX ON :Person(age)",
        "DROP INDEX ON :Person(name)",
    ] {
        match dispatch_statement(db, src).map(drop) {
            Err(DispatchError::Storage(StorageError::WriteRefused { cause })) => {
                assert!(matches!(*cause, StorageError::NoSpace), "{src}: {cause:?}");
            }
            other => panic!("{src}: {other:?}"),
        }
        assert_eq!(db.reads_opened_for_test(), before, "{src}");
    }

    // EXPLAIN is a read, and shows that the counter moves when one is made.
    let explained = dispatch_statement(db, "EXPLAIN CREATE INDEX ON :Person(age)").unwrap();
    assert_eq!(explained.lane(), StatementClass::Read);
    assert_eq!(db.reads_opened_for_test(), before + 1);

    // PROFILE of a schema change is not turned into the refusal: it dispatches, after one read, and
    // fails at execution as it does on a healthy store.
    let profiled = dispatch_statement(db, "PROFILE CREATE INDEX ON :Person(age)").unwrap();
    assert_eq!(profiled.lane(), StatementClass::Ddl);
    assert_eq!(db.reads_opened_for_test(), before + 2);

    drop(profiled);
    drop(explained);
    drop(borrowed);
    owned.close().unwrap();
}
