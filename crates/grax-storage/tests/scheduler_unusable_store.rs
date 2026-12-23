//! When the engine cannot commit, the scheduler's tick ends at the first job that meets it: it is
//! counted as one failed tick, changes nothing and completes no wake.
#![cfg(unix)]

mod bounded_support;
#[allow(dead_code)] // this binary uses a small part of the module
mod segment_support;

use bounded_support::{lane_is_free, Scheduler};
use grax_core::{LabelId, Value};
use grax_storage::{Database, FaultPlan};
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
