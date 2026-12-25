//! A commit whose failure does not prove that nothing was written says so, through every public way
//! of committing; a failure ahead of the engine's commit keeps its own code.

use std::sync::Arc;

use grax_core::{ErrorCode, PropMap};
use grax_storage::{watch_commits, CommitMark, Database, FaultPlan, StorageError, WriteTxn};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};

type Commit = for<'db> fn(WriteTxn<'db>) -> Result<u64, StorageError>;

const COMMITS: [(&str, Commit); 3] = [
    ("commit", |txn| txn.commit()),
    ("commit_with_entry", |txn| txn.commit_with_entry(|| ())),
    ("commit_with_fallible_entry", |txn| {
        txn.commit_with_fallible_entry(|| Ok(()))
    }),
];

fn create(
    authority: &TemporaryCleanupAuthority,
    plan: &FaultPlan,
) -> OwnedTemporaryDatabase<Arc<Database>> {
    OwnedTemporaryDatabase::create(authority, |path| {
        Database::create_with_fault_plan_for_test(path, plan.clone()).map(Arc::new)
    })
    .unwrap()
}

fn authority(tag: &str) -> TemporaryCleanupAuthority {
    TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap())
}

fn assert_unknown<T: std::fmt::Debug>(what: &str, result: Result<T, StorageError>) {
    let error = result.expect_err(what);
    assert!(
        matches!(&error, StorageError::CommitUnknown { cause } if matches!(**cause, StorageError::Io(_))),
        "{what}: {error:?}"
    );
    assert_eq!(error.code(), ErrorCode::OutcomeUnknown, "{what}");
}

#[test]
fn a_failure_after_the_writes_applied_leaves_the_outcome_unknown() {
    let authority = authority("unknown-after");
    let plan = FaultPlan::new();
    let owned = create(&authority, &plan);
    let db = owned.handle();
    for (index, (name, commit)) in COMMITS.into_iter().enumerate() {
        let txn = db.begin_write().unwrap();
        let node = txn.create_node(vec![], PropMap::new()).unwrap();
        plan.arm_after_commit_failure();
        assert_unknown(name, commit(txn));
        assert!(db.node(node).unwrap().is_some(), "{name}: {index}");
    }
}

#[test]
fn an_index_change_leaves_the_outcome_unknown() {
    let authority = authority("unknown-ddl");
    let plan = FaultPlan::new();
    let owned = create(&authority, &plan);
    let db = owned.handle();
    let (label, property) = db
        .begin_write()
        .and_then(|txn| {
            let names = (txn.intern_label("Item")?, txn.intern_propkey("name")?);
            txn.commit()?;
            Ok(names)
        })
        .unwrap();
    plan.arm_after_commit_failure();
    assert_unknown("create", db.create_index(label, property));
    plan.arm_after_commit_failure();
    assert_unknown("drop", db.drop_index(label, property));
}

#[test]
fn a_failure_ahead_of_the_engine_commit_keeps_its_own_code() {
    let authority = authority("unknown-before");
    let plan = FaultPlan::new();
    let owned = create(&authority, &plan);
    let db = owned.handle();
    for (name, commit) in COMMITS {
        let txn = db.begin_write().unwrap();
        let node = txn.create_node(vec![], PropMap::new()).unwrap();
        plan.arm_next_commit_failure();
        let error = commit(txn).expect_err(name);
        assert!(matches!(error, StorageError::Io(_)), "{name}: {error:?}");
        assert!(db.node(node).unwrap().is_none(), "{name}");
    }
}

/// The mark a writer watches: up from the engine's commit on, and only while it is watched.
#[test]
fn a_watched_mark_is_raised_by_the_engine_commit_and_nothing_ahead_of_it() {
    let authority = authority("commit-mark");
    let plan = FaultPlan::new();
    let owned = create(&authority, &plan);
    let db = owned.handle();
    let commit = |mark: &CommitMark| {
        let txn = db.begin_write().unwrap();
        txn.create_node(vec![], PropMap::new()).unwrap();
        let _watching = watch_commits(vec![mark.clone()]);
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| txn.commit()))
    };

    let refused = CommitMark::default();
    plan.arm_next_commit_failure();
    assert!(commit(&refused).unwrap().is_err());
    assert!(!refused.is_raised(), "a failure ahead of the commit");

    let panicked = CommitMark::default();
    plan.configure_panic_at_durability_stage("ahead of the commit");
    plan.arm_panic_at_durability_stage();
    assert!(commit(&panicked).is_err());
    assert!(!panicked.is_raised(), "a panic ahead of the commit");

    let applied = CommitMark::default();
    plan.arm_after_commit_panic();
    assert!(commit(&applied).is_err());
    assert!(applied.is_raised(), "a panic after the commit");

    let unwatched = CommitMark::default();
    drop(watch_commits(vec![unwatched.clone()]));
    db.begin_write().unwrap().commit().unwrap();
    assert!(!unwatched.is_raised(), "a commit after the watch");
}
