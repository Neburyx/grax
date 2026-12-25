//! When the engine cannot commit, the scheduler's tick ends at the first job that meets it: it is
//! counted as one failed tick, changes nothing and completes no wake.
#![cfg(unix)]

mod bounded_support;
#[allow(dead_code)] // this binary uses a small part of the module
mod segment_support;

use bounded_support::{lane_is_free, Scheduler};
use grax_core::{ErrorCode, LabelId, PropMap, Value};
use grax_storage::{
    CatalogRow, Database, FaultPlan, FaultStatusKind, Generation, IndexId, IndexJobId, IndexState,
    JobKind, JobRecord, JobStatus, MemoryConfig, WriteLimits,
};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use segment_support::{parked, wait_until_within, PROP};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

const STOP: Duration = Duration::from_secs(10);

#[test]
fn a_store_that_cannot_commit_ends_the_tick() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("tick-io").unwrap());
    let plan = FaultPlan::new();
    let owned = OwnedTemporaryDatabase::create(&authority, |path| {
        Database::create_with_fault_plan_for_test(path, plan.clone()).map(Arc::new)
    })
    .unwrap();
    let db = owned.handle();
    // Two builds that fit every limit.
    for label in [LabelId(1), LabelId(2)] {
        for i in 0..3 {
            let props = BTreeMap::from([(PROP, Value::Int(i))]);
            db.create_node(vec![label], props).unwrap();
            lane_is_free(db);
        }
        db.create_index(label, PROP).unwrap();
        lane_is_free(db);
    }
    let before = (db.store_rows_for_test().unwrap(), db.commit_seq().unwrap());
    let unchanged = || (db.store_rows_for_test().unwrap(), db.commit_seq().unwrap()) == before;

    plan.arm_intermittent_commit_failure();
    let mut s = Scheduler::spawn(db, parked());
    assert!(wait_until_within(STOP, || s.consecutive_failures() == 1));
    assert_eq!(s.segments_started(), 1);
    assert!(unchanged());
    assert_eq!((s.idle_waits(), s.completed_post_commit_wake()), (0, 0));

    // A wake cuts the wait short, and is pending in the tick it starts.
    s.deliver_post_commit_wake_for_test(7);
    assert!(wait_until_within(STOP, || s.consecutive_failures() == 2));
    // Joined, the worker has nothing left to publish.
    s.stop();
    assert_eq!((s.consecutive_failures(), s.segments_started()), (2, 2));
    assert!(unchanged());
    assert_eq!((s.idle_waits(), s.completed_post_commit_wake()), (0, 0));

    lane_is_free(db);
}

#[test]
fn a_store_that_refuses_writes_ends_the_tick_without_a_job_error() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("tick-refused").unwrap());
    let plan = FaultPlan::new();
    let owned = OwnedTemporaryDatabase::create(&authority, |path| {
        Database::create_with_fault_plan_for_test(path, plan.clone()).map(Arc::new)
    })
    .unwrap();
    let db = owned.handle();
    for label in [LabelId(1), LabelId(2)] {
        db.create_node(vec![label], BTreeMap::from([(PROP, Value::Int(1))]))
            .unwrap();
        db.create_index(label, PROP).unwrap();
        lane_is_free(db);
    }
    plan.arm_next_commit_failure_with_status(
        FaultStatusKind::Io,
        "IO error: No space left on device: planted",
    );
    db.create_node(vec![], PropMap::new()).unwrap_err();
    assert!(db.write_refusal().is_some());
    let before = (db.store_rows_for_test().unwrap(), db.commit_seq().unwrap());
    let unchanged = || (db.store_rows_for_test().unwrap(), db.commit_seq().unwrap()) == before;

    let mut s = Scheduler::spawn(db, parked());
    assert!(wait_until_within(STOP, || s.consecutive_failures() == 1));
    let report = s.failures();
    assert!(report.entries.is_empty(), "{:?}", report.entries);
    assert_eq!(report.ended_by, Some(ErrorCode::StorageUnavailable));

    // A wake cuts the backoff short; the next tick ends the same way.
    s.deliver_post_commit_wake_for_test(7);
    assert!(wait_until_within(STOP, || s.consecutive_failures() == 2));
    s.stop();
    assert_eq!((s.consecutive_failures(), s.segments_started()), (2, 2));
    assert!(s.failures().entries.is_empty());
    assert!(unchanged());
    assert_eq!((s.idle_waits(), s.completed_post_commit_wake()), (0, 0));
}

/// A catalog row left `Failed`, with its job record: the next tick has a generation to reclaim.
fn leave_a_failed_generation(db: &Database) {
    let w = db.begin_write().unwrap();
    let index = w.next_index_id().unwrap();
    let generation = w.next_generation(index).unwrap();
    let job = w.next_index_job_id().unwrap();
    let record = JobRecord {
        status: JobStatus::Failed,
        ..removed_job(index, generation)
    };
    let row = CatalogRow {
        state: IndexState::Failed,
        error: None,
        watermark: None,
        job_id: Some(job),
    };
    w.set_index_definition(LabelId(1), PROP, index, generation)
        .unwrap();
    w.set_index_job(job, &record).unwrap();
    w.set_index_catalog(index, generation, &row).unwrap();
    w.commit().unwrap();
}

/// A terminal record nothing refers to: with no history kept, the next tick has one to prune.
fn leave_a_prunable_record(db: &Database) {
    let w = db.begin_write().unwrap();
    w.set_index_job(IndexJobId(1), &removed_job(IndexId(1), Generation(1)))
        .unwrap();
    w.commit().unwrap();
}

fn removed_job(index_id: IndexId, generation: Generation) -> JobRecord {
    JobRecord {
        kind: JobKind::Create,
        index_id,
        generation,
        label: LabelId(1),
        prop: PROP,
        status: JobStatus::Removed,
        error: None,
        progress: None,
    }
}

#[test]
fn a_refused_reclaim_or_prune_ends_the_tick() {
    type Seed = fn(&Database);
    let cases: [(&str, Seed); 2] = [
        ("tick-reclaim", leave_a_failed_generation),
        ("tick-prune", leave_a_prunable_record),
    ];
    for (tag, seed) in cases {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
        let plan = FaultPlan::new();
        let owned = OwnedTemporaryDatabase::create(&authority, |path| {
            let limits = WriteLimits {
                max_index_job_history: 0,
                ..WriteLimits::default()
            };
            let memory = MemoryConfig::default();
            Database::create_with_fault_plan_and_config_for_test(path, plan.clone(), limits, memory)
                .map(Arc::new)
        })
        .unwrap();
        let db = owned.handle();
        seed(db);
        plan.arm_next_commit_failure_with_status(
            FaultStatusKind::Io,
            "IO error: No space left on device: planted",
        );
        db.create_node(vec![], PropMap::new()).unwrap_err();
        let before = (db.store_rows_for_test().unwrap(), db.commit_seq().unwrap());

        let mut s = Scheduler::spawn(db, parked());
        assert!(wait_until_within(STOP, || s.consecutive_failures() == 1));
        s.stop();
        let report = s.failures();
        assert!(report.entries.is_empty(), "{tag}: {:?}", report.entries);
        assert_eq!(
            report.ended_by,
            Some(ErrorCode::StorageUnavailable),
            "{tag}"
        );
        assert_eq!(s.segments_started(), 0, "{tag}");
        let after = (db.store_rows_for_test().unwrap(), db.commit_seq().unwrap());
        assert!(after == before, "{tag}: the tick wrote");
    }
}
