//! An injected engine-shaped status at a commit reaches the caller as the stable classified outcome,
//! with none of the engine's text, and leaves the store as it was and usable.

use grax_core::{ErrorCode, PropMap};
use grax_storage::{Database, FaultPlan, FaultStatusKind, StorageError};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};

const SENTINEL: &str = "SECRET-engine-detail-4c1f";

struct Case {
    kind: FaultStatusKind,
    message: String,
    expected: fn(&StorageError) -> bool,
    code: ErrorCode,
}

fn cases() -> Vec<Case> {
    vec![
        Case {
            kind: FaultStatusKind::Corruption,
            message: format!("Corruption: {SENTINEL}"),
            expected: |e| matches!(e, StorageError::Corrupt(text) if text == "engine-reported corruption at commit"),
            code: ErrorCode::Corruption,
        },
        Case {
            kind: FaultStatusKind::Busy,
            message: format!("Resource busy: {SENTINEL}"),
            expected: |e| matches!(e, StorageError::Busy { reason } if reason == "write conflict at commit"),
            code: ErrorCode::Busy,
        },
        Case {
            kind: FaultStatusKind::TryAgain,
            message: format!("Operation failed. Try again.: {SENTINEL}"),
            expected: |e| {
                matches!(e, StorageError::Busy { reason }
                    if reason == "write conflict at commit: not enough history to validate")
            },
            code: ErrorCode::Busy,
        },
        Case {
            kind: FaultStatusKind::Io,
            message: format!("IO error: No space left on device: {SENTINEL}"),
            expected: |e| matches!(e, StorageError::NoSpace),
            code: ErrorCode::IoError,
        },
        Case {
            kind: FaultStatusKind::Io,
            message: format!("IO error: While appending: {SENTINEL}"),
            expected: |e| matches!(e, StorageError::Io(text) if text == "storage commit failed"),
            code: ErrorCode::IoError,
        },
        Case {
            kind: FaultStatusKind::Incomplete,
            message: format!("Result incomplete: IO error: No space left on device: {SENTINEL}"),
            expected: |e| matches!(e, StorageError::WriteStopped),
            code: ErrorCode::IoError,
        },
        // The engine's own stall text carries no caller detail, so no sentinel rides in it.
        Case {
            kind: FaultStatusKind::Incomplete,
            message: "Result incomplete: Write stall".to_owned(),
            expected: |e| matches!(e, StorageError::Io(text) if text == "storage commit failed"),
            code: ErrorCode::IoError,
        },
    ]
}

#[test]
fn an_injected_status_is_a_stable_outcome_and_leaves_the_store_usable() {
    let plan = FaultPlan::new();
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("fault-status-outcomes").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| {
        Database::create_with_fault_plan_for_test(path, plan.clone())
    })
    .unwrap();
    let db = owned.handle();
    db.create_node(vec![], PropMap::new()).unwrap();

    for case in cases() {
        let (seq, nodes) = (db.commit_seq().unwrap(), db.node_count().unwrap());
        plan.arm_next_commit_failure_with_status(case.kind, case.message.clone());
        let error = db
            .create_node(vec![], PropMap::new())
            .expect_err("the armed status fails the commit");
        assert!((case.expected)(&error), "{:?}: {error:?}", case.message);
        assert_eq!(error.code(), case.code, "{:?}", case.message);
        assert!(
            !format!("{error} {error:?}").contains(SENTINEL),
            "{error:?}"
        );
        assert_eq!(db.commit_seq().unwrap(), seq, "{:?}", case.message);
        assert_eq!(db.node_count().unwrap(), nodes, "{:?}", case.message);
        db.create_node(vec![], PropMap::new())
            .expect("the next commit succeeds");
        assert_eq!(db.commit_seq().unwrap(), seq + 1);
        assert_eq!(db.node_count().unwrap(), nodes + 1);
    }
    owned.close().unwrap();
}
