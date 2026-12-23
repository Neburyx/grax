//! A segment whose commit the engine keeps refusing fails typed every time and changes nothing; on a
//! reopened store the same call picks up from the last committed segment.
#![cfg(unix)]

mod bounded_support;
mod index_state_support;
#[allow(dead_code)] // this binary uses a small part of the module
mod segment_support;

use bounded_support::{lane_is_free, run_within};
use grax_core::{ErrorCode, NodeId, Value};
use grax_storage::{
    Database, FaultPlan, IndexJobId, IndexState, JobKind, JobStatus, SegmentOutcome, StorageError,
    WriteLimits,
};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use index_state_support::*;
use segment_support::{reopen_with, LABEL, PROP};
use std::collections::BTreeMap;
use std::sync::Arc;

const VALUES: [i64; 5] = [1, 1, 2, 3, 3];

struct Store {
    owned: OwnedTemporaryDatabase<Arc<Database>>,
    plan: FaultPlan,
    nodes: [NodeId; 5],
    build: IndexJobId,
}

/// Five nodes and a pending build over them, on a store that can be made to refuse commits.
fn store(tag: &str) -> Store {
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
    let plan = FaultPlan::new();
    let owned = OwnedTemporaryDatabase::create(&authority, |path| {
        Database::create_with_fault_plan_for_test(path, plan.clone()).map(Arc::new)
    })
    .unwrap();
    let db = owned.handle();
    let nodes = VALUES.map(|value| {
        let props = BTreeMap::from([(PROP, Value::Int(value))]);
        let node = db.create_node(vec![LABEL], props).unwrap();
        lane_is_free(db);
        node
    });
    let build = db.create_index(LABEL, PROP).unwrap();
    lane_is_free(db);
    Store {
        owned,
        plan,
        nodes,
        build,
    }
}

fn persisted(db: &Database) -> (segment_support::StoreRows, u64) {
    (db.store_rows_for_test().unwrap(), db.commit_seq().unwrap())
}

fn assert_refused_twice(db: &Database, job_id: IndexJobId) {
    let before = persisted(db);
    for _ in 0..2 {
        let error = db.run_index_job_segment(job_id, 2).unwrap_err();
        assert!(matches!(error, StorageError::Io(_)), "{error:?}");
        assert_eq!(error.code(), ErrorCode::IoError);
        lane_is_free(db);
        assert!(persisted(db) == before);
    }
}

fn step(db: &Database, job_id: IndexJobId) {
    let outcome = db.run_index_job_segment(job_id, 2).unwrap();
    assert_eq!(outcome, SegmentOutcome::Progressed);
    lane_is_free(db);
}

#[test]
fn a_backfill_segment_that_cannot_commit_changes_nothing() {
    let mut store = store("fault-backfill");
    let (nodes, build) = (store.nodes, store.build);
    let db = store.owned.handle();
    let of = target(db, LABEL, PROP);
    // The state after `segments` segments of two nodes.
    let assert_built = |db: &Database, segments: usize| {
        let held: Vec<(i64, NodeId)> = VALUES.into_iter().zip(nodes).take(segments * 2).collect();
        let last = held.last().unwrap().1.get();
        let expected = State {
            row: row(IndexState::Building, Some(last), build),
            entries: pairs(&held),
            entry_count: segments as u64 * 2,
            // The values held are 1, 1 and then 1, 1, 2, 3.
            distinct_count: [1, 3][segments - 1],
        };
        assert_eq!(state(db, of), expected);
        let working = record(of, JobKind::Create, JobStatus::Building, Some(last));
        assert_eq!(job(db, build), working);
    };

    step(db, build);
    assert_built(db, 1);
    store.plan.arm_intermittent_commit_failure();
    assert_refused_twice(db, build);

    reopen_with(&mut store.owned, WriteLimits::default());
    let db = store.owned.handle();
    step(db, build);
    assert_built(db, 2);
}

#[test]
fn a_cleanup_segment_that_cannot_commit_changes_nothing() {
    let mut store = store("fault-cleanup");
    let (nodes, build) = (store.nodes, store.build);
    let db = store.owned.handle();
    let of = target(db, LABEL, PROP);
    run_within(db, build, 5, 1);
    lane_is_free(db);
    let cleanup = db.drop_index(LABEL, PROP).unwrap();
    lane_is_free(db);
    // The state after `segments` segments of two entries, removed in key order.
    let assert_cleaned = |db: &Database, segments: usize| {
        let left: Vec<(i64, NodeId)> = VALUES.into_iter().zip(nodes).skip(segments * 2).collect();
        let removed = segments as u64 * 2;
        let expected = State {
            row: row(IndexState::Dropping, Some(removed), cleanup),
            entries: pairs(&left),
            entry_count: left.len() as u64,
            // The values left are 2, 3, 3 and then 3.
            distinct_count: [2, 1][segments - 1],
        };
        assert_eq!(state(db, of), expected);
        let working = record(of, JobKind::Drop, JobStatus::Dropping, Some(removed));
        assert_eq!(job(db, cleanup), working);
    };

    step(db, cleanup);
    assert_cleaned(db, 1);
    store.plan.arm_intermittent_commit_failure();
    assert_refused_twice(db, cleanup);

    reopen_with(&mut store.owned, WriteLimits::default());
    let db = store.owned.handle();
    step(db, cleanup);
    assert_cleaned(db, 2);
}
