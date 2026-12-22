//! When a queued writer is handed the write lane after an index segment, nothing the segment staged
//! is still charged to the governor: the staging is released before the lane is, whether the commit
//! succeeded or failed.
#![cfg(unix)]

use grax_core::{LabelId, MemoryOwner, PropKeyId, Value};
use grax_storage::{Database, FaultPlan, JobStatus, SegmentOutcome, StorageError};
use grax_testkit::TemporaryDatabaseTarget;
use std::collections::BTreeMap;
use std::sync::mpsc::channel;
use std::time::Duration;

const STOP: Duration = Duration::from_secs(10);
const PROP: PropKeyId = PropKeyId(1);

/// Frees a segment parked in the barrier, however the test ends.
struct Open<'a>(&'a Database);

impl Drop for Open<'_> {
    fn drop(&mut self) {
        self.0.release_segment_gate_for_test();
    }
}

/// Runs one backfill segment with a foreground writer queued behind it; returns the segment's result
/// and the staging charged at the moment that writer got the lane.
fn handover(tag: &str, failing: bool) -> (Result<SegmentOutcome, StorageError>, usize) {
    let mut target = TemporaryDatabaseTarget::reserve(tag).unwrap();
    let plan = FaultPlan::new();
    let db = Database::create_with_fault_plan_for_test(target.path(), plan.clone()).unwrap();
    for i in 0..10i64 {
        let props = BTreeMap::from([(PROP, Value::Int(i))]);
        db.create_node(vec![LabelId(1)], props).unwrap();
    }
    let job = db.create_index(LabelId(1), PROP).unwrap();
    let before = db.store_rows_for_test().unwrap();
    if failing {
        plan.arm_next_commit_failure_with_payload("injected commit failure".to_owned());
    }
    db.arm_segment_gate_for_test();
    let (sender, receiver) = channel();
    let (result, log) = std::thread::scope(|scope| {
        let _open = Open(&db);
        let segment = scope.spawn(|| {
            // The staging log belongs to the thread that runs the segment.
            Database::arm_staging_log_for_test(8, None);
            let result = db.run_index_job_segment(job, 4);
            (result, Database::take_staging_log_for_test().unwrap())
        });
        assert!(wait_for(|| db.segment_gate_arrivals_for_test() == 1));
        scope.spawn(|| {
            let w = db.begin_write().unwrap();
            sender
                .send(db.governor().in_use_by(MemoryOwner::JobStaging))
                .unwrap();
            drop(w);
        });
        assert!(wait_for(|| db.write_waiter_count() == 1));
        db.release_segment_gate_for_test();
        segment.join().unwrap()
    });
    let staged = receiver.recv_timeout(STOP).unwrap();
    // The segment did stage something, so a zero at the handover is a release and not an absence.
    assert!(log.iter().any(|&(_, held)| held > 0), "{log:?}");
    if failing {
        assert_eq!(db.store_rows_for_test().unwrap(), before);
        let read = db.snapshot_read().unwrap();
        let status = read.index_job(job.get()).unwrap().unwrap().status;
        assert_eq!(status, JobStatus::Building);
    }
    assert_eq!(db.governor().in_use_by(MemoryOwner::JobStaging), 0);
    drop(db);
    target.cleanup().unwrap();
    (result, staged)
}

fn wait_for(mut cond: impl FnMut() -> bool) -> bool {
    let deadline = std::time::Instant::now() + STOP;
    while std::time::Instant::now() < deadline {
        if cond() {
            return true;
        }
        std::thread::sleep(Duration::from_millis(2));
    }
    false
}

#[test]
fn a_committed_segment_releases_its_staging_before_the_next_writer_runs() {
    let (result, staged) = handover("handover-commit", false);
    assert_eq!(result.unwrap(), SegmentOutcome::Progressed);
    assert_eq!(staged, 0);
}

#[test]
fn a_segment_whose_commit_failed_releases_its_staging_before_the_next_writer_runs() {
    let (result, staged) = handover("handover-failed", true);
    match result {
        Err(StorageError::Io(text)) => assert_eq!(text, "injected commit failure"),
        other => panic!("expected the injected failure, got {other:?}"),
    }
    assert_eq!(staged, 0);
}
