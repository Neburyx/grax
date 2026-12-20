use std::sync::mpsc;
use std::time::{Duration, Instant};

use grax_core::{CancellationToken, Deadline, MemoryOwner};
use grax_storage::{
    Database, FaultPlan, MaintenanceBusy, MaintenanceCause, MaintenanceError, MaintenanceLimits,
    MaintenancePause, MaintenancePoint, Observed, StorageError,
};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};

/// Far above any wait these tests should take.
const WITHIN: Duration = Duration::from_secs(10);

fn create_with(tag: &str, plan: &FaultPlan) -> OwnedTemporaryDatabase<Database> {
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
    OwnedTemporaryDatabase::create(&authority, |path| {
        Database::create_with_fault_plan_for_test(path, plan.clone())
    })
    .unwrap()
}

fn create(tag: &str) -> (OwnedTemporaryDatabase<Database>, FaultPlan) {
    let plan = FaultPlan::new();
    let owned = create_with(tag, &plan);
    (owned, plan)
}

fn zero() -> MaintenanceLimits {
    MaintenanceLimits {
        drain_timeout: Duration::ZERO,
        ..MaintenanceLimits::default()
    }
}

fn refusal<T: std::fmt::Debug>(result: Result<T, MaintenanceError>) -> MaintenanceBusy {
    match result {
        Err(MaintenanceError::Busy(busy)) => busy,
        other => panic!("expected a maintenance refusal, got {other:?}"),
    }
}

fn paused(pause: &MaintenancePause) {
    assert!(pause.wait_until_paused(WITHIN));
}

fn wait_until(what: &str, mut condition: impl FnMut() -> bool) {
    let watchdog = Instant::now() + WITHIN;
    while !condition() {
        assert!(Instant::now() < watchdog, "{what}");
        std::thread::sleep(Duration::from_millis(5));
    }
}

fn charged(db: &Database) -> usize {
    db.governor().in_use_by(MemoryOwner::WriteWaiter)
}

fn nothing_queued_or_charged(db: &Database) {
    assert_eq!(db.write_gate_waiters().foreground, 0);
    assert_eq!(charged(db), 0);
}

// Every test runs its threads inside `std::thread::scope` and declares its pause controllers, held
// permits, snapshots and channel senders inside the scope, so an assertion that fails drops (and so
// releases) them before the scope joins its workers.

#[test]
fn a_run_in_its_body_refuses_reads_and_second_runs_and_queues_writers() {
    let (mut owned, plan) = create("run-state-body");
    let db: &Database = owned.handle_mut();
    std::thread::scope(|scope| {
        let pause = plan.arm_maintenance_pause(MaintenancePoint::InRun);
        let run = scope.spawn(|| db.maintain());
        paused(&pause);

        let refused = "maintenance is running: new reads are refused";
        for result in [
            db.snapshot_read().map(drop),
            db.commit_seq().map(drop),
            db.store_rows_for_test().map(drop),
        ] {
            assert!(matches!(result, Err(StorageError::Busy { reason }) if reason == refused));
        }
        let second = refusal(db.maintain_with(zero()));
        assert_eq!(second.cause, MaintenanceCause::AlreadyRunning);
        assert_eq!(second.writer_age, Observed::NotExamined);
        assert_eq!(second.oldest_read_age, Observed::Absent);

        let uncontrolled = scope.spawn(|| drop(db.begin_write().unwrap()));
        wait_until("the writer never queued", || {
            db.write_gate_waiters().foreground == 1 && charged(db) > 0
        });
        let charge = charged(db);
        let token = CancellationToken::new();
        let bound = Duration::from_millis(100);
        let started = Instant::now();
        let expired = db.begin_write_controlled(&token, Some(Deadline::after(bound)));
        assert!(matches!(
            expired.map(drop),
            Err(StorageError::DeadlineExceeded)
        ));
        assert!(started.elapsed() >= bound);
        assert_eq!(db.write_gate_waiters().foreground, 1);
        assert_eq!(charged(db), charge);

        pause.release();
        run.join().unwrap().unwrap();
        uncontrolled.join().unwrap();
    });
    nothing_queued_or_charged(db);
    drop(db.snapshot_read().unwrap());
    db.maintain_with(zero()).unwrap();
    owned.close().unwrap();
}

#[test]
fn a_reader_and_a_writer_admitted_during_the_lane_wait_leave_a_typed_refusal() {
    let (mut owned, _plan) = create("run-state-wait");
    let db: &Database = owned.handle_mut();
    std::thread::scope(|scope| {
        let held = db.begin_write().unwrap();
        let (outcome, outcome_rx) = mpsc::channel();
        let (finish, finish_rx) = mpsc::channel::<()>();
        scope.spawn(move || {
            let _ = outcome.send(db.maintain_with(MaintenanceLimits {
                drain_timeout: Duration::from_secs(2),
                ..MaintenanceLimits::default()
            }));
        });
        wait_until("the run never queued", || {
            db.write_gate_waiters().foreground == 1
        });
        let run_charge = charged(db);
        assert!(run_charge > 0);
        // The later writer keeps its permit until the maintainer's refusal has been received, so
        // a writer that overtook the maintainer would leave the run waiting and fail the receive.
        let later = scope.spawn(move || {
            let permit = db.begin_write().unwrap();
            let _ = finish_rx.recv();
            drop(permit);
        });
        wait_until("the later writer never queued", || {
            db.write_gate_waiters().foreground == 2
        });
        assert_eq!(charged(db), 2 * run_charge);

        let snapshot = db.snapshot_read().unwrap();
        let second = refusal(db.maintain_with(zero()));
        assert_eq!(second.cause, MaintenanceCause::AlreadyRunning);
        assert_eq!(second.writer_age, Observed::NotExamined);
        assert!(matches!(second.oldest_read_age, Observed::Present(_)));

        drop(held);
        let busy = refusal(outcome_rx.recv_timeout(WITHIN).unwrap());
        finish.send(()).unwrap();
        assert_eq!(busy.cause, MaintenanceCause::ReadsOpen);
        assert_eq!(busy.writer_age, Observed::Absent);
        assert!(matches!(busy.oldest_read_age, Observed::Present(_)));
        later.join().unwrap();
        nothing_queued_or_charged(db);
        drop(db.snapshot_read().unwrap());
        drop(snapshot);
    });
    db.maintain_with(zero()).unwrap();
    owned.close().unwrap();
}

#[test]
fn a_refused_waiter_charge_ends_the_run_and_a_retry_succeeds() {
    let (mut owned, _plan) = create("run-state-governor");
    let db: &Database = owned.handle_mut();
    let governor = db.governor();
    let writer = db.begin_write().unwrap();
    let headroom = governor.cap() - governor.in_use();
    let reserved = governor.try_reserve(MemoryOwner::Query, headroom).unwrap();
    let in_use = governor.in_use();
    let started = Instant::now();
    match db.maintain_with(MaintenanceLimits::default()) {
        Err(MaintenanceError::Storage(StorageError::Resource(limit))) => {
            assert_eq!(limit.owner, MemoryOwner::WriteWaiter);
            assert_eq!(limit.cap, governor.cap());
            assert!(limit.requested > 0);
            assert_eq!(limit.in_use, in_use);
            assert_eq!(in_use, governor.cap());
        }
        other => panic!("expected the waiter charge to be refused, got {other:?}"),
    }
    assert!(started.elapsed() < Duration::from_secs(5));
    assert_eq!(charged(db), 0);
    assert_eq!(db.write_gate_waiters().foreground, 0);
    assert_eq!(governor.in_use(), in_use);
    drop(db.snapshot_read().unwrap());
    drop(reserved);
    drop(writer);
    db.maintain_with(zero()).unwrap();
    nothing_queued_or_charged(db);
    owned.close().unwrap();
}

#[test]
fn the_claim_outlives_the_lane_and_reads_return_before_a_woken_writer_runs() {
    let (mut owned, plan) = create("run-state-handover");
    let db: &Database = owned.handle_mut();
    std::thread::scope(|scope| {
        let in_run = plan.arm_maintenance_pause(MaintenancePoint::InRun);
        let first = scope.spawn(|| db.maintain());
        paused(&in_run);

        let (opened, opened_rx) = mpsc::channel();
        let (finish, finish_rx) = mpsc::channel::<()>();
        let writer = scope.spawn(move || {
            let held = db.begin_write().unwrap();
            let _ = opened.send((
                db.snapshot_read().map(drop),
                db.write_gate_waiters().foreground,
                charged(db),
            ));
            let _ = finish_rx.recv();
            drop(held);
        });
        wait_until("the writer never queued", || {
            db.write_gate_waiters().foreground == 1
        });
        assert!(charged(db) > 0);
        let after_lane = plan.arm_maintenance_pause(MaintenancePoint::AfterLaneRelease);
        in_run.release();
        paused(&after_lane);

        let (read, waiters, charge) = opened_rx.recv_timeout(WITHIN).unwrap();
        assert!(read.is_ok());
        assert_eq!((waiters, charge), (0, 0));
        let second = refusal(db.maintain_with(zero()));
        assert_eq!(second.cause, MaintenanceCause::AlreadyRunning);
        assert_eq!(second.writer_age, Observed::NotExamined);

        after_lane.release();
        first.join().unwrap().unwrap();
        finish.send(()).unwrap();
        writer.join().unwrap();
    });
    nothing_queued_or_charged(db);
    db.maintain_with(zero()).unwrap();
    owned.close().unwrap();
}

#[test]
fn an_arm_holds_one_run_and_rearming_cannot_recapture_a_released_one() {
    let plan = FaultPlan::new();
    let mut owned_first = create_with("run-state-arm-a", &plan);
    let mut owned_second = create_with("run-state-arm-b", &plan);
    let first: &Database = owned_first.handle_mut();
    let second: &Database = owned_second.handle_mut();
    std::thread::scope(|scope| {
        let (done, done_rx) = mpsc::channel();
        let held = plan.arm_maintenance_pause(MaintenancePoint::InRun);
        let parked = scope.spawn(|| first.maintain_with(zero()));
        paused(&held);

        // The arm was consumed by the first run, so a run on a sharing database passes.
        let (ran, ran_rx) = mpsc::channel();
        let first_ran = ran.clone();
        scope.spawn(move || first_ran.send(second.maintain_with(zero()).is_ok()));
        assert!(ran_rx.recv_timeout(WITHIN).unwrap());

        // Arming again before the parked run is released must not strand it on the new arm.
        let rearmed = plan.arm_maintenance_pause(MaintenancePoint::InRun);
        held.release();
        let parked_done = done.clone();
        scope.spawn(move || {
            let _ = parked_done.send(parked.join().unwrap().is_ok());
        });
        assert!(done_rx.recv_timeout(WITHIN).unwrap());

        // The new arm holds the next run, and dropping its controller releases it.
        scope.spawn(move || ran.send(second.maintain_with(zero()).is_ok()));
        paused(&rearmed);
        drop(rearmed);
        assert!(ran_rx.recv_timeout(WITHIN).unwrap());
    });
    owned_first.close().unwrap();
    owned_second.close().unwrap();
}

#[test]
fn a_hold_released_before_the_run_arrives_never_parks_it_or_reports_it_paused() {
    let (mut owned, plan) = create("run-state-early-release");
    let db: &Database = owned.handle_mut();
    let pause = plan.arm_maintenance_pause(MaintenancePoint::InRun);
    pause.release();
    db.maintain_with(zero()).unwrap();
    assert!(!pause.wait_until_paused(Duration::from_millis(50)));
    owned.close().unwrap();
}
