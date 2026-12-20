use std::sync::mpsc;
use std::time::{Duration, Instant};

use grax_core::{CancellationToken, Deadline, MemoryOwner, PropMap};
use grax_storage::{
    Database, FaultPlan, MaintenanceBusy, MaintenanceCause, MaintenanceError, MaintenanceLimits,
    MaintenancePoint, Observed, StorageError, TraversalScanProduct,
};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};

/// Far above any wait these tests should take.
const WITHIN: Duration = Duration::from_secs(10);
/// A bound no run in these tests should be left to reach.
const LONG: Duration = Duration::from_secs(60);

fn create(tag: &str) -> OwnedTemporaryDatabase<Database> {
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
    OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap()
}

fn create_held(tag: &str) -> (OwnedTemporaryDatabase<Database>, FaultPlan) {
    let plan = FaultPlan::new();
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| {
        Database::create_with_fault_plan_for_test(path, plan.clone())
    })
    .unwrap();
    (owned, plan)
}

fn within(bound: Duration) -> MaintenanceLimits {
    MaintenanceLimits {
        drain_timeout: bound,
        ..MaintenanceLimits::default()
    }
}

fn refusal<T: std::fmt::Debug>(result: Result<T, MaintenanceError>) -> MaintenanceBusy {
    match result {
        Err(MaintenanceError::Busy(busy)) => busy,
        other => panic!("expected a maintenance refusal, got {other:?}"),
    }
}

fn age(observed: Observed) -> Duration {
    match observed {
        Observed::Present(age) => age,
        other => panic!("expected an age, got {other:?}"),
    }
}

/// True once a run holds the lane and has closed reads.
fn reads_refused(db: &Database) -> bool {
    matches!(
        db.snapshot_read().map(drop),
        Err(StorageError::Busy { reason }) if reason == "maintenance is running: new reads are refused"
    )
}

fn wait_until(what: &str, mut condition: impl FnMut() -> bool) {
    let watchdog = Instant::now() + WITHIN;
    while !condition() {
        assert!(Instant::now() < watchdog, "{what}");
        std::thread::sleep(Duration::from_millis(5));
    }
}

/// True once a run has gone to sleep waiting for the open reads, with reads already refused.
fn draining(db: &Database) -> bool {
    reads_refused(db) && db.read_drain_waits_for_test() > 0
}

fn charged(db: &Database) -> usize {
    db.governor().in_use_by(MemoryOwner::WriteWaiter)
}

fn nothing_queued_or_charged(db: &Database) {
    assert_eq!(db.write_gate_waiters().foreground, 0);
    assert_eq!(charged(db), 0);
}

/// A refused run left reads admitted, the lane free and nothing queued or charged.
fn assert_everything_restored(db: &Database) {
    drop(db.snapshot_read().unwrap());
    let deadline = Some(Deadline::after(Duration::from_secs(2)));
    let write = db.begin_write_controlled(&CancellationToken::new(), deadline);
    write.unwrap().rollback();
    nothing_queued_or_charged(db);
}

// Each test runs its threads in `std::thread::scope` and declares the snapshot or writer permit it
// holds inside the scope, so an assertion that fails drops it, which lets the run finish, before
// the scope joins its workers.

#[test]
fn a_reader_that_ends_within_the_bound_lets_the_run_proceed_while_writers_queue() {
    let mut owned = create("drain-ends");
    let db: &Database = owned.handle_mut();
    std::thread::scope(|scope| {
        let snapshot = db.snapshot_read().unwrap();
        let (outcome, outcome_rx) = mpsc::channel();
        scope.spawn(move || {
            let _ = outcome.send(db.maintain_with(within(LONG)));
        });
        wait_until("the run never slept in the drain", || draining(db));

        // The draining run holds the lane, so a writer queues behind it, charged.
        let writer = scope.spawn(|| drop(db.begin_write().unwrap()));
        wait_until("the writer never queued", || {
            db.write_gate_waiters().foreground == 1 && charged(db) > 0
        });
        drop(snapshot);
        let result = outcome_rx.recv_timeout(WITHIN).unwrap();
        assert!(result.is_ok());
        writer.join().unwrap();
    });
    nothing_queued_or_charged(db);
    drop(db.snapshot_read().unwrap());
    owned.close().unwrap();
}

#[test]
fn a_snapshot_that_outlives_the_bound_refuses_the_run_with_its_age_and_restores_everything() {
    let mut owned = create("drain-snapshot");
    let db: &Database = owned.handle_mut();
    let snapshot = db.snapshot_read().unwrap();
    let bound = Duration::from_millis(150);
    let entered = Instant::now();
    let busy = refusal(db.maintain_with(within(bound)));
    assert!(entered.elapsed() >= bound);
    assert_eq!(busy.cause, MaintenanceCause::ReadsOpen);
    assert_eq!(busy.writer_age, Observed::Absent);
    assert!(age(busy.oldest_read_age) >= bound);
    assert_everything_restored(db);
    drop(snapshot);
    db.maintain_with(within(Duration::ZERO)).unwrap();
    owned.close().unwrap();
}

#[test]
fn a_cursor_that_outlives_its_snapshot_and_the_bound_refuses_the_run() {
    let mut owned = create("drain-cursor");
    let db: &Database = owned.handle_mut();
    let node = db.create_node(Vec::new(), PropMap::new()).unwrap();
    let snapshot = db.snapshot_read().unwrap();
    let mut cursor = snapshot.all_nodes_cursor(None).unwrap();
    assert_eq!(cursor.next().unwrap().unwrap(), node.get());
    drop(snapshot);
    assert_eq!(db.open_read_txn_count(), 1);

    let busy = refusal(db.maintain_with(within(Duration::from_millis(150))));
    assert_eq!(busy.cause, MaintenanceCause::ReadsOpen);
    assert!(matches!(busy.oldest_read_age, Observed::Present(_)));
    assert_everything_restored(db);
    drop(cursor);
    db.maintain_with(within(Duration::ZERO)).unwrap();
    owned.close().unwrap();
}

#[test]
fn a_read_admitted_during_the_lane_wait_is_drained_by_the_same_run() {
    let mut owned = create("drain-reserved");
    let db: &Database = owned.handle_mut();
    std::thread::scope(|scope| {
        let held = db.begin_write().unwrap();
        let (outcome, outcome_rx) = mpsc::channel();
        scope.spawn(move || {
            let _ = outcome.send(db.maintain_with(within(LONG)));
        });
        wait_until("the run never queued", || {
            db.write_gate_waiters().foreground == 1 && charged(db) > 0
        });
        let snapshot = db.snapshot_read().unwrap();
        drop(held);
        wait_until("the run never slept in the drain", || draining(db));
        assert_eq!(db.open_read_txn_count(), 1);
        assert_eq!(db.write_gate_waiters().foreground, 0);
        assert_eq!(charged(db), 0);
        drop(snapshot);
        assert!(outcome_rx.recv_timeout(WITHIN).unwrap().is_ok());
    });
    nothing_queued_or_charged(db);
    owned.close().unwrap();
}

#[test]
fn the_drain_runs_against_the_original_deadline_not_a_fresh_one() {
    let mut owned = create("drain-remainder");
    let db: &Database = owned.handle_mut();
    let bound = Duration::from_secs(2);
    std::thread::scope(|scope| {
        let snapshot = db.snapshot_read().unwrap();
        let held = db.begin_write().unwrap();
        let (entry, entry_rx) = mpsc::channel();
        let (outcome, outcome_rx) = mpsc::channel();
        scope.spawn(move || {
            let entered = Instant::now();
            let _ = entry.send(entered);
            let result = db.maintain_with(within(bound));
            let _ = outcome.send((result, Instant::now()));
        });
        let entered = entry_rx.recv_timeout(WITHIN).unwrap();
        wait_until("the run never queued", || {
            db.write_gate_waiters().foreground == 1 && charged(db) > 0
        });
        // The writer ends with half of the bound left; the snapshot outlives the whole bound.
        wait_until("half of the bound to pass", || {
            entered.elapsed() >= bound / 2
        });
        drop(held);
        let (result, finished) = outcome_rx.recv_timeout(WITHIN).unwrap();
        let busy = refusal(result);
        assert_eq!(busy.cause, MaintenanceCause::ReadsOpen);
        assert_eq!(busy.writer_age, Observed::Absent);
        assert!(matches!(busy.oldest_read_age, Observed::Present(_)));
        let waited = finished.duration_since(entered);
        assert!(waited >= bound);
        // A drain given a fresh bound when the lane was won (at one second or later) would end at
        // three seconds or later; this is the one upper bound on a duration in these tests.
        assert!(waited < bound + bound / 2, "{waited:?}");
        assert_everything_restored(db);
        drop(snapshot);
    });
    db.maintain_with(within(Duration::ZERO)).unwrap();
    nothing_queued_or_charged(db);
    owned.close().unwrap();
}

#[test]
fn a_read_that_ends_after_the_deadline_but_before_reads_close_still_refuses_the_run() {
    let (mut owned, plan) = create_held("drain-late-end");
    let db: &Database = owned.handle_mut();
    let bound = Duration::from_millis(300);
    std::thread::scope(|scope| {
        let hold = plan.arm_maintenance_pause(MaintenancePoint::LaneHeld);
        let snapshot = db.snapshot_read().unwrap();
        let (outcome, outcome_rx) = mpsc::channel();
        scope.spawn(move || {
            let _ = outcome.send(db.maintain_with(within(bound)));
        });
        // The run holds the lane and has not closed reads, so its deadline was taken before this
        // point. Once more than the whole bound has passed on a clock started here, the deadline
        // has passed however the run was scheduled, and then the last read ends.
        assert!(hold.wait_until_paused(WITHIN));
        let paused = Instant::now();
        wait_until("the bound to pass", || paused.elapsed() > bound);
        drop(snapshot);
        hold.release();
        let busy = refusal(outcome_rx.recv_timeout(WITHIN).unwrap());
        assert_eq!(busy.cause, MaintenanceCause::ReadsOpen);
        assert_eq!(busy.writer_age, Observed::Absent);
        assert_eq!(busy.oldest_read_age, Observed::Absent);
        assert_everything_restored(db);
    });
    db.maintain_with(within(Duration::ZERO)).unwrap();
    owned.close().unwrap();
}

#[test]
fn a_zero_bound_run_refuses_with_the_age_the_close_counted_though_the_read_ends_after() {
    let (mut owned, plan) = create_held("drain-zero-counted");
    let db: &Database = owned.handle_mut();
    std::thread::scope(|scope| {
        let hold = plan.arm_maintenance_pause(MaintenancePoint::ReadsClosed);
        let snapshot = db.snapshot_read().unwrap();
        let (outcome, outcome_rx) = mpsc::channel();
        scope.spawn(move || {
            let _ = outcome.send(db.maintain_with(within(Duration::ZERO)));
        });
        // Reads are closed and counted; the read ends before the run judges the count.
        assert!(hold.wait_until_paused(WITHIN));
        drop(snapshot);
        hold.release();
        let busy = refusal(outcome_rx.recv_timeout(WITHIN).unwrap());
        assert_eq!(busy.cause, MaintenanceCause::ReadsOpen);
        assert_eq!(busy.writer_age, Observed::Absent);
        assert!(matches!(busy.oldest_read_age, Observed::Present(_)));
        assert_everything_restored(db);
    });
    db.maintain_with(within(Duration::ZERO)).unwrap();
    owned.close().unwrap();
}
