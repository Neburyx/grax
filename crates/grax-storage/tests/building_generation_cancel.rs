//! An index dropped while it is being built never shows through the index registered in its place,
//! neither while its entries are still stored nor once they are cleaned up.
#![cfg(unix)]

mod bounded_support;
mod index_state_support;
#[allow(dead_code)] // this binary uses a small part of the module
mod segment_support;

use bounded_support::{lane_is_free, Scheduler};
use grax_core::{LabelId, NodeId, Value};
use grax_index::{prop_seek, IndexKey, Predicate};
use grax_storage::{Database, IndexJobId, IndexState, JobKind, JobStatus, SegmentOutcome};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use index_state_support::*;
use segment_support::{parked, wait_until_within, LABEL, PROP};
use std::collections::BTreeMap;
use std::ops::Bound;
use std::sync::Arc;
use std::time::Duration;

const STOP: Duration = Duration::from_secs(10);

/// The nodes a seek returns, sorted and with duplicates, or `None` when the index is not offered.
fn seek(db: &Database, predicate: &Predicate) -> Option<Vec<u64>> {
    let key = IndexKey {
        label: LabelId(LABEL.get()),
        prop: PROP,
    };
    let view = db.snapshot_read().unwrap();
    let found = prop_seek(&view, key, predicate, None).unwrap()?;
    let mut found: Vec<u64> = found.map(|node| node.unwrap().get()).collect();
    found.sort_unstable();
    Some(found)
}

fn eq(value: i64) -> Predicate {
    Predicate::Eq(Value::Int(value))
}

fn everything() -> Predicate {
    Predicate::Range {
        lo: Bound::Unbounded,
        hi: Bound::Unbounded,
    }
}

fn assert_not_offered(db: &Database) {
    assert_eq!(seek(db, &eq(1)), None);
    assert_eq!(seek(db, &everything()), None);
}

/// What the replacement answers: node 0 under its new value and nowhere else.
fn assert_answers(db: &Database, nodes: &[NodeId; 5]) {
    let ids = |of: &[usize]| Some(of.iter().map(|i| nodes[*i].get()).collect::<Vec<_>>());
    assert_eq!(seek(db, &eq(1)), ids(&[1]));
    assert_eq!(seek(db, &eq(10)), ids(&[0]));
    assert_eq!(seek(db, &eq(2)), ids(&[2]));
    assert_eq!(seek(db, &everything()), ids(&[0, 1, 2, 3, 4]));
}

fn segment(db: &Database, job_id: IndexJobId) -> SegmentOutcome {
    let outcome = db.run_index_job_segment(job_id, 2).unwrap();
    lane_is_free(db);
    outcome
}

#[test]
fn a_build_dropped_part_way_never_reaches_the_index_that_replaces_it() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("cancel-build").unwrap());
    let owned =
        OwnedTemporaryDatabase::create(&authority, |path| Database::create(path).map(Arc::new))
            .unwrap();
    let db = owned.handle();
    let nodes: [NodeId; 5] = [1, 1, 2, 3, 3].map(|value| {
        let props = BTreeMap::from([(PROP, Value::Int(value))]);
        let node = db.create_node(vec![LABEL], props).unwrap();
        lane_is_free(db);
        node
    });

    let build = db.create_index(LABEL, PROP).unwrap();
    lane_is_free(db);
    let cancelled = target(db, LABEL, PROP);
    assert_eq!(segment(db, build), SegmentOutcome::Progressed);
    assert_not_offered(db);
    let cleanup = db.drop_index(LABEL, PROP).unwrap();
    lane_is_free(db);
    assert_not_offered(db);
    // The cancelled generation is no longer maintained, so its entry for node 0 goes stale.
    db.set_node_prop(nodes[0], PROP, Value::Int(10)).unwrap();
    lane_is_free(db);

    let rebuild = db.create_index(LABEL, PROP).unwrap();
    lane_is_free(db);
    let replacement = target(db, LABEL, PROP);
    assert_not_offered(db);
    for _ in 0..2 {
        assert_eq!(segment(db, rebuild), SegmentOutcome::Progressed);
        assert_not_offered(db);
    }
    assert_eq!(segment(db, rebuild), SegmentOutcome::Completed);
    assert_answers(db, &nodes);

    assert_ne!(
        (replacement.index, replacement.generation),
        (cancelled.index, cancelled.generation)
    );
    let stale = State {
        row: row(IndexState::Dropping, None, cleanup),
        entries: pairs(&[(1, nodes[0]), (1, nodes[1])]),
        entry_count: 2,
        distinct_count: 1,
    };
    assert_eq!(state(db, cancelled), stale);
    assert_eq!(statistic_rows(db, cancelled), 2);
    let stopped = record(
        cancelled,
        JobKind::Create,
        JobStatus::Cancelled,
        Some(nodes[1].get()),
    );
    assert_eq!(job(db, build), stopped);
    let finished = record(
        replacement,
        JobKind::Create,
        JobStatus::Online,
        Some(nodes[4].get()),
    );
    assert_eq!(job(db, rebuild), finished);
    let waiting = record(cancelled, JobKind::Drop, JobStatus::Dropping, None);
    assert_eq!(job(db, cleanup), waiting);
    let complete = State {
        row: row(IndexState::Online, Some(nodes[4].get()), rebuild),
        entries: pairs(&[
            (10, nodes[0]),
            (1, nodes[1]),
            (2, nodes[2]),
            (3, nodes[3]),
            (3, nodes[4]),
        ]),
        entry_count: 5,
        distinct_count: 4,
    };
    assert_eq!(state(db, replacement), complete);

    let mut s = Scheduler::spawn(db, parked());
    assert!(wait_until_within(STOP, || s.idle_waits() >= 1));
    assert_eq!((s.segments_started(), s.consecutive_failures()), (1, 0));
    s.stop();
    let gone = State {
        row: None,
        entries: Vec::new(),
        entry_count: 0,
        distinct_count: 0,
    };
    assert_eq!(state(db, cancelled), gone);
    assert_eq!(statistic_rows(db, cancelled), 0);
    assert_eq!(value_rows(db, cancelled), 0);
    let removed = record(cancelled, JobKind::Drop, JobStatus::Removed, Some(2));
    assert_eq!(job(db, cleanup), removed);
    assert_eq!(job(db, build), stopped);
    assert_eq!(job(db, rebuild), finished);
    assert_eq!(state(db, replacement), complete);
    assert_answers(db, &nodes);
}
