//! A scheduler that has been joined is no longer registered, but holds its database handle until it
//! is dropped: a close in between is refused for that handle and nothing else.
#![cfg(unix)]

mod bounded_support;
mod close_support;
mod commit_matrix;
#[allow(dead_code)] // this binary uses a small part of the module
mod segment_support;

use bounded_support::Scheduler;
use close_support::{close_within_bound, fresh, refused, OWNERS};
use grax_core::{MemoryOwner, PropMap};
use grax_storage::{CloseCause, CloseLimits};
use segment_support::{parked, wait_until_within};
use std::sync::Arc;
use std::time::Duration;

const STOP: Duration = Duration::from_secs(10);
/// What a running scheduler reserves.
const SCHEDULER_BYTES: usize = 4096;

#[test]
fn a_joined_scheduler_still_holds_the_database_until_it_is_dropped() {
    let (mut target, db) = fresh("close-joined");
    let governor = db.governor().clone();
    let staged = || governor.in_use_by(MemoryOwner::JobStaging);
    let baseline = staged();

    let shared = Arc::new(db.clone());
    let mut s = Scheduler::spawn(&shared, parked());
    drop(shared);
    assert!(wait_until_within(STOP, || s.idle_waits() >= 1));
    assert_eq!(staged(), baseline + SCHEDULER_BYTES);
    s.stop();
    assert_eq!(staged(), baseline);

    let error = refused(close_within_bound(db));
    let alive = match error.cause() {
        CloseCause::Refused(alive) => *alive,
        other => panic!("expected a refusal, got {other:?}"),
    };
    assert!(alive.shared_core);
    assert_eq!(alive.other_holders, Some(1));
    assert_eq!(alive.open_reads, 0);
    assert_eq!(alive.oldest_read_age, None);
    assert!(!alive.writer_active);
    assert!(!alive.scheduler_registered);
    assert_eq!(error.limit(), CloseLimits::DEFAULT_TIME_LIMIT);
    assert!(error.elapsed() < error.limit());

    let db = error.into_database();
    let node = db.create_node(vec![], PropMap::new()).unwrap();
    assert!(db.node(node).unwrap().is_some());
    assert_eq!(db.node_count().unwrap(), 4);

    drop(s);
    close_within_bound(db).unwrap();
    assert_eq!(governor.in_use(), 0);
    assert!(OWNERS.iter().all(|owner| governor.in_use_by(*owner) == 0));
    target.cleanup().unwrap();
}
