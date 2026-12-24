//! A shutdown that arrives while a segment is in flight lets it commit and starts no other: what is
//! stored is exactly the segments committed, and a new scheduler on the same database finishes.
#![cfg(unix)]

mod bounded_support;
mod index_state_support;
#[allow(dead_code)] // this binary uses a small part of the module
mod segment_support;

use bounded_support::{lane_is_free, run_within, Scheduler};
use grax_core::{LabelId, NodeId, Value};
use grax_storage::{
    Database, IndexJobId, IndexState, JobKind, JobRecord, JobStatus, SchedulerConfig,
};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use index_state_support::*;
use segment_support::{parked, wait_until_within, LABEL, PROP};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

const STOP: Duration = Duration::from_secs(10);
const OTHER: LabelId = LabelId(2);
const VALUES: [i64; 5] = [1, 1, 2, 3, 3];

struct Store {
    owned: OwnedTemporaryDatabase<Arc<Database>>,
    nodes: [NodeId; 5],
    /// A finished index that nothing here works on.
    other: Target,
    other_build: IndexJobId,
}

fn add(db: &Database, label: LabelId, value: i64) -> NodeId {
    let props = BTreeMap::from([(PROP, Value::Int(value))]);
    let node = db.create_node(vec![label], props).unwrap();
    lane_is_free(db);
    node
}

fn index(db: &Database, label: LabelId) -> (IndexJobId, Target) {
    let job_id = db.create_index(label, PROP).unwrap();
    lane_is_free(db);
    (job_id, target(db, label, PROP))
}

fn store(tag: &str) -> Store {
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
    let owned =
        OwnedTemporaryDatabase::create(&authority, |path| Database::create(path).map(Arc::new))
            .unwrap();
    let db = owned.handle();
    let nodes = VALUES.map(|value| add(db, LABEL, value));
    let others = [7, 8].map(|value| add(db, OTHER, value));
    let (other_build, other) = index(db, OTHER);
    run_within(db, other_build, 2, 1);
    lane_is_free(db);
    let store = Store {
        owned,
        nodes,
        other,
        other_build,
    };
    let finished = State {
        row: row(IndexState::Online, Some(others[1].get()), other_build),
        entries: pairs(&[(7, others[0]), (8, others[1])]),
        entry_count: 2,
        distinct_count: 2,
    };
    assert_eq!(state(store.owned.handle(), other), finished);
    store
}

/// Everything stored for the untouched index, which its definition must still name.
fn untouched(store: &Store) -> (State, usize, Option<JobRecord>) {
    let db = store.owned.handle();
    let named = target(db, OTHER, PROP);
    assert_eq!(
        (named.index, named.generation),
        (store.other.index, store.other.generation)
    );
    (
        state(db, named),
        statistic_rows(db, named),
        job(db, store.other_build),
    )
}

/// Opens the barrier when dropped, so a failed assertion never leaves the worker blocked.
struct Open(Arc<Database>);

impl Drop for Open {
    fn drop(&mut self) {
        self.0.release_segment_gate_for_test();
    }
}

fn pairs_of_two() -> SchedulerConfig {
    SchedulerConfig {
        batch_size: 2,
        ..parked()
    }
}

/// Lets one segment of two commit, shuts down while the second is in flight and waits for the worker.
fn shut_down_in_the_second_segment(db: &Arc<Database>) {
    db.arm_segment_gate_for_test();
    let mut s = Scheduler::spawn(db, pairs_of_two());
    // Declared after the scheduler, so it opens the barrier first on every exit path.
    let _open = Open(db.clone());
    let arrived = |n| wait_until_within(STOP, || db.segment_gate_arrivals_for_test() >= n);
    assert!(arrived(1));
    db.pass_segment_gate_for_test();
    assert!(arrived(2));
    s.begin_shutdown();
    db.release_segment_gate_for_test();
    s.stop();
    // Read after the join: no third segment can still be on its way.
    assert_eq!((s.segments_started(), s.consecutive_failures()), (2, 0));
    lane_is_free(db);
}

/// A new scheduler has one segment of work left, and is idle once it is done.
fn finish_with_a_new_scheduler(db: &Arc<Database>) {
    let mut s = Scheduler::spawn(db, pairs_of_two());
    assert!(wait_until_within(STOP, || s.idle_waits() >= 1));
    s.stop();
    assert_eq!((s.segments_started(), s.consecutive_failures()), (1, 0));
    lane_is_free(db);
}

#[test]
fn a_shutdown_during_a_backfill_leaves_two_segments_and_a_new_scheduler_finishes() {
    let store = store("shutdown-backfill");
    let (db, nodes) = (store.owned.handle(), store.nodes);
    let before = untouched(&store);
    let (build, of) = index(db, LABEL);
    let held: Vec<(i64, NodeId)> = VALUES.into_iter().zip(nodes).collect();

    shut_down_in_the_second_segment(db);
    let fourth = nodes[3].get();
    let partial = State {
        row: row(IndexState::Building, Some(fourth), build),
        entries: pairs(&held[..4]),
        entry_count: 4,
        distinct_count: 3,
    };
    assert_eq!(state(db, of), partial);
    let working = record(of, JobKind::Create, JobStatus::Building, Some(fourth));
    assert_eq!(job(db, build), working);
    assert_eq!(offered(db, of), None);
    assert_eq!(untouched(&store), before);

    finish_with_a_new_scheduler(db);
    let last = nodes[4].get();
    let complete = State {
        row: row(IndexState::Online, Some(last), build),
        entries: pairs(&held),
        entry_count: 5,
        distinct_count: 3,
    };
    assert_eq!(state(db, of), complete);
    let done = record(of, JobKind::Create, JobStatus::Online, Some(last));
    assert_eq!(job(db, build), done);
    assert_eq!(offered(db, of), Some(nodes.map(NodeId::get).to_vec()));
    assert_eq!(untouched(&store), before);
}

#[test]
fn a_shutdown_during_a_cleanup_leaves_two_segments_and_a_new_scheduler_finishes() {
    let store = store("shutdown-cleanup");
    let (db, nodes) = (store.owned.handle(), store.nodes);
    let (build, of) = index(db, LABEL);
    run_within(db, build, 5, 1);
    lane_is_free(db);
    let cleanup = db.drop_index(LABEL, PROP).unwrap();
    lane_is_free(db);
    let before = untouched(&store);

    shut_down_in_the_second_segment(db);
    // Entries go in key order, so the one with the largest value and node is left.
    let partial = State {
        row: row(IndexState::Dropping, Some(4), cleanup),
        entries: pairs(&[(VALUES[4], nodes[4])]),
        entry_count: 1,
        distinct_count: 1,
    };
    assert_eq!(state(db, of), partial);
    let working = record(of, JobKind::Drop, JobStatus::Dropping, Some(4));
    assert_eq!(job(db, cleanup), working);
    assert_eq!(offered(db, of), None);
    assert_eq!(untouched(&store), before);

    finish_with_a_new_scheduler(db);
    let gone = State {
        row: None,
        entries: Vec::new(),
        entry_count: 0,
        distinct_count: 0,
    };
    assert_eq!(state(db, of), gone);
    assert_eq!(statistic_rows(db, of), 0);
    assert_eq!(value_rows(db, of), 0);
    let removed = record(of, JobKind::Drop, JobStatus::Removed, Some(5));
    assert_eq!(job(db, cleanup), removed);
    assert_eq!(offered(db, of), None);
    assert_eq!(untouched(&store), before);
}
