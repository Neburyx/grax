//! A tick that finishes some work and is refused other work does not report the wake it observed as
//! complete; the first idle sweep after the refusal is gone does.
#![cfg(unix)]

mod bounded_support;
mod index_state_support;
#[allow(dead_code)] // this binary uses a small part of the module
mod segment_support;

use bounded_support::{lane_is_free, Scheduler};
use grax_core::{CancellationToken, LabelId, NodeId, Value};
use grax_storage::{Database, IndexJobId, IndexState, JobKind, JobStatus, StorageError};
use index_state_support::*;
use segment_support::{limits, pair, parked, wait_until_within, Kind, DEFAULT_MUTATIONS, PROP};
use std::collections::BTreeMap;
use std::time::Duration;

const STOP: Duration = Duration::from_secs(10);
/// The labels `pair` seeds, and one for the index registered while the scheduler runs.
const LONG: LabelId = LabelId(1);
const SHORT: LabelId = LabelId(2);
const LATER: LabelId = LabelId(3);

/// The state of a build over the values 0, 1 and 2 of `nodes` once it is online.
fn assert_built(db: &Database, of: Target, job_id: IndexJobId, nodes: [NodeId; 3]) {
    let last = Some(nodes[2].get());
    let expected = State {
        row: row(IndexState::Online, last, job_id),
        entries: pairs(&[(0, nodes[0]), (1, nodes[1]), (2, nodes[2])]),
        entry_count: 3,
        distinct_count: 3,
    };
    assert_eq!(state(db, of), expected);
    let online = record(of, JobKind::Create, JobStatus::Online, last);
    assert_eq!(job(db, job_id), online);
}

fn assert_untouched(db: &Database, of: Target, job_id: IndexJobId) {
    let expected = State {
        row: row(IndexState::Building, None, job_id),
        entries: Vec::new(),
        entry_count: 0,
        distinct_count: 0,
    };
    assert_eq!(state(db, of), expected);
    let pending = record(of, JobKind::Create, JobStatus::Building, None);
    assert_eq!(job(db, job_id), pending);
}

#[test]
fn a_tick_that_progresses_and_is_refused_does_not_complete_the_wake_it_saw() {
    let p = pair(
        "mixed-wake",
        limits(DEFAULT_MUTATIONS, 1500),
        Kind::Backfill,
    );
    let db = p.owned.handle();
    let later_nodes: [NodeId; 3] = std::array::from_fn(|i| {
        let props = BTreeMap::from([(PROP, Value::Int(i as i64))]);
        let node = db.create_node(vec![LATER], props).unwrap();
        lane_is_free(db);
        node
    });
    // `pair` creates a long node and then a short one, three times, just before these.
    let short_nodes = [5, 3, 1].map(|back| NodeId(later_nodes[0].get() - back));
    let long = target(db, LONG, PROP);
    let short = target(db, SHORT, PROP);

    let token = CancellationToken::new();
    let refusal = db.run_sized_index_job_segment_for_test(p.big, 100, &token);
    assert!(
        matches!(refusal, Err(StorageError::WriteTooLarge { .. })),
        "{refusal:?}"
    );
    lane_is_free(db);
    assert_untouched(db, long, p.big);

    let s = Scheduler::spawn(db, parked());
    let told = || (s.idle_waits(), s.completed_post_commit_wake());
    assert!(wait_until_within(STOP, || s.consecutive_failures() == 1));
    // The long job in the batch of two, again alone, then the short one.
    assert_eq!(s.segments_started(), 3);
    assert_built(db, short, p.small, short_nodes);
    assert_untouched(db, long, p.big);
    assert_eq!(told(), (0, 0));

    lane_is_free(db);
    let wakes = db.post_commit_wake_count();
    let later_job = db.create_index(LATER, PROP).unwrap();
    assert_eq!(db.post_commit_wake_count(), wakes + 1);
    assert!(wait_until_within(STOP, || s.consecutive_failures() == 2));
    assert_eq!(s.segments_started(), 6);
    assert_built(db, target(db, LATER, PROP), later_job, later_nodes);
    assert_untouched(db, long, p.big);
    assert_eq!(told(), (0, 0));

    // After one more failed tick the worker has certainly finished the previous one, including
    // anything it did after counting the failure.
    s.wake();
    assert!(wait_until_within(STOP, || s.consecutive_failures() == 3));
    assert_eq!(s.segments_started(), 7);
    assert_untouched(db, long, p.big);
    assert_eq!(told(), (0, 0));

    lane_is_free(db);
    let cleanup = db.drop_index(LONG, PROP).unwrap();
    assert_eq!(db.post_commit_wake_count(), wakes + 2);
    assert!(wait_until_within(STOP, || s.idle_waits() >= 1));
    assert_eq!(told(), (1, wakes + 2));
    assert_eq!((s.consecutive_failures(), s.segments_started()), (0, 8));
    let gone = State {
        row: None,
        entries: Vec::new(),
        entry_count: 0,
        distinct_count: 0,
    };
    assert_eq!(state(db, long), gone);
    let cancelled = record(long, JobKind::Create, JobStatus::Cancelled, None);
    assert_eq!(job(db, p.big), cancelled);
    let removed = record(long, JobKind::Drop, JobStatus::Removed, Some(0));
    assert_eq!(job(db, cleanup), removed);
}
