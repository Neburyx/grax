//! A cancellation token ends a compaction before its run begins, or between its engine steps, and
//! a backup before it is published, and a cancelled call holds nothing. Platforms with anchored
//! copy only.
#![cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android"))]
#![forbid(unsafe_code)]

mod backup_support;
#[expect(
    dead_code,
    reason = "these tests use only part of the contender helpers"
)]
mod contender;
#[path = "operator_stop/step_stop.rs"]
mod step_stop;

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{mpsc, Arc};
use std::time::{Duration, Instant};

use backup_support::{assert_flat, quiet_source, watch_cleanup, Workspace};
use grax_core::{CancellationToken, Deadline, MemoryOwner};
use grax_storage::{
    BackupLimits, BackupProbe, BackupStep, Database, FaultPlan, IndexScheduler, MaintenanceCause,
    MaintenanceEnd, MaintenanceError, MaintenanceLimits, MaintenancePoint, MaintenanceReport,
    MaintenanceStage, PublicationStep, SchedulerConfig, SchedulerState, StepHook, StorageError,
};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};

/// Far above any wait these tests should take.
const WITHIN: Duration = Duration::from_secs(10);
/// A bound no call in these tests should be left to reach.
const LONG: Duration = Duration::from_secs(60);
/// How long a watched test body may take.
const WATCHDOG: Duration = Duration::from_secs(30);

fn create(tag: &str) -> (OwnedTemporaryDatabase<Database>, FaultPlan) {
    let plan = FaultPlan::new();
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| {
        Database::create_with_fault_plan_for_test(path, plan.clone())
    })
    .unwrap();
    (owned, plan)
}

/// A running index scheduler on the database, waited into its idle wait, where it holds neither a
/// read nor the lane. Its poll interval keeps it there until it is woken.
fn attach_scheduler(db: &Database) -> IndexScheduler {
    let config = SchedulerConfig {
        poll_interval: Duration::from_secs(3600),
        ..SchedulerConfig::default()
    };
    let scheduler = IndexScheduler::spawn_with_config(Arc::new(db.clone()), config).unwrap();
    wait_until("the scheduler never went idle", || {
        scheduler.idle_waits() > 0
    });
    scheduler
}

/// The scheduler still runs another pass when woken, and then stops.
fn detach_scheduler(scheduler: IndexScheduler) {
    let waits = scheduler.idle_waits();
    scheduler.wake();
    wait_until("the woken scheduler never went idle again", || {
        scheduler.idle_waits() > waits
    });
    assert_eq!(scheduler.state(), SchedulerState::Running);
    scheduler.begin_shutdown();
    scheduler.join().unwrap();
}

/// Runs `body` on its own thread under a timeout that takes none of the database's locks, so a
/// waiter that parked while holding one fails the test instead of hanging it.
fn watched(body: impl FnOnce() + Send + 'static) {
    let (finished, finished_rx) = mpsc::channel();
    let thread = std::thread::spawn(move || {
        body();
        let _ = finished.send(());
    });
    if finished_rx.recv_timeout(WATCHDOG) == Err(mpsc::RecvTimeoutError::Timeout) {
        panic!("the test body hung");
    }
    if let Err(failure) = thread.join() {
        std::panic::resume_unwind(failure);
    }
}

fn within(bound: Duration) -> MaintenanceLimits {
    MaintenanceLimits {
        drain_timeout: bound,
        ..MaintenanceLimits::default()
    }
}

fn cancelled_token() -> CancellationToken {
    let token = CancellationToken::new();
    token.cancel();
    token
}

fn assert_cancelled(result: Result<MaintenanceReport, MaintenanceError>) {
    assert!(
        matches!(
            result,
            Err(MaintenanceError::Storage(StorageError::Cancelled))
        ),
        "{result:?}"
    );
}

fn assert_refused(result: Result<MaintenanceReport, MaintenanceError>, cause: MaintenanceCause) {
    match result {
        Err(MaintenanceError::Busy(busy)) => assert_eq!(busy.cause, cause),
        other => panic!("expected {cause:?}, got {other:?}"),
    }
}

fn wait_until(what: &str, mut condition: impl FnMut() -> bool) {
    let watchdog = Instant::now() + WITHIN;
    while !condition() {
        assert!(Instant::now() < watchdog, "{what}");
        std::thread::sleep(Duration::from_millis(5));
    }
}

fn queued(db: &Database) -> bool {
    db.write_gate_waiters().foreground == 1 && db.governor().in_use_by(MemoryOwner::WriteWaiter) > 0
}

/// Reads are admitted, a writer gets the lane and nothing is queued or charged.
fn assert_released(db: &Database) {
    drop(db.snapshot_read().unwrap());
    let deadline = Some(Deadline::after(Duration::from_secs(2)));
    db.begin_write_controlled(&CancellationToken::new(), deadline)
        .unwrap()
        .rollback();
    assert_eq!(db.write_gate_waiters().foreground, 0);
    assert_eq!(db.governor().in_use_by(MemoryOwner::WriteWaiter), 0);
}

/// The claim is free too: a later run completes.
fn assert_runs_again(db: &Database) {
    let report = db
        .maintain_with_cancel(within(Duration::ZERO), &CancellationToken::new())
        .unwrap();
    assert!(
        matches!(report.end, MaintenanceEnd::Completed(_)),
        "{report:?}"
    );
}

// The threads run in `std::thread::scope`, and what a run waits for is held inside the scope, so a
// failed assertion drops it and the run ends before the scope joins.

#[test]
fn a_cancelled_token_is_answered_before_the_slot_and_the_lane_are_looked_at() {
    let (mut owned, plan) = create("stop-entry");
    let db: &Database = owned.handle_mut();
    let scheduler = attach_scheduler(db);
    let held = db.begin_write().unwrap();
    assert_cancelled(db.maintain_with_cancel(within(Duration::ZERO), &cancelled_token()));
    held.rollback();
    std::thread::scope(|scope| {
        let in_run = plan.arm_maintenance_pause(MaintenancePoint::InRun);
        let run = scope.spawn(|| db.maintain_with(within(LONG)));
        assert!(in_run.wait_until_paused(WITHIN));
        assert_cancelled(db.maintain_with_cancel(within(LONG), &cancelled_token()));
        in_run.release();
        run.join().unwrap().unwrap();
    });
    assert_released(db);
    assert_runs_again(db);
    detach_scheduler(scheduler);
    owned.close().unwrap();
}

#[test]
fn cancelling_ends_the_lane_wait_while_the_writer_still_holds_the_lane() {
    let (mut owned, _plan) = create("stop-lane-wait");
    let db: &Database = owned.handle_mut();
    let scheduler = attach_scheduler(db);
    for bound in [LONG, Duration::MAX] {
        std::thread::scope(|scope| {
            let held = db.begin_write().unwrap();
            let token = CancellationToken::new();
            let stop = token.clone();
            let (outcome, outcome_rx) = mpsc::channel();
            scope.spawn(move || {
                let _ = outcome.send(db.maintain_with_cancel(within(bound), &stop));
            });
            wait_until("the run never queued", || queued(db));
            token.cancel();
            assert_cancelled(outcome_rx.recv_timeout(WITHIN).unwrap());
            assert_eq!(db.write_gate_waiters().foreground, 0);
            assert_eq!(db.governor().in_use_by(MemoryOwner::WriteWaiter), 0);
            drop(db.snapshot_read().unwrap());
            held.rollback();
        });
        assert_released(db);
        assert_runs_again(db);
    }
    detach_scheduler(scheduler);
    owned.close().unwrap();
}

#[test]
fn a_token_cancelled_once_the_lane_is_held_never_closes_reads() {
    let (mut owned, plan) = create("stop-lane-held");
    let db: &Database = owned.handle_mut();
    let scheduler = attach_scheduler(db);
    for bound in [Duration::ZERO, LONG] {
        std::thread::scope(|scope| {
            let lane_held = plan.arm_maintenance_pause(MaintenancePoint::LaneHeld);
            let reads_closed = plan.arm_maintenance_pause(MaintenancePoint::ReadsClosed);
            let token = CancellationToken::new();
            let stop = token.clone();
            let (outcome, outcome_rx) = mpsc::channel();
            scope.spawn(move || {
                let _ = outcome.send(db.maintain_with_cancel(within(bound), &stop));
            });
            assert!(lane_held.wait_until_paused(WITHIN));
            token.cancel();
            lane_held.release();
            assert_cancelled(outcome_rx.recv_timeout(WITHIN).unwrap());
            assert!(!reads_closed.wait_until_paused(Duration::ZERO));
        });
        assert_released(db);
        assert_runs_again(db);
    }
    detach_scheduler(scheduler);
    owned.close().unwrap();
}

#[test]
fn cancelling_ends_a_sleeping_drain_while_the_read_is_still_open() {
    watched(|| {
        let (mut owned, _plan) = create("stop-drain");
        let db: &Database = owned.handle_mut();
        let scheduler = attach_scheduler(db);
        for bound in [LONG, Duration::MAX] {
            std::thread::scope(|scope| {
                let snapshot = db.snapshot_read().unwrap();
                let waits = db.read_drain_waits_for_test();
                let token = CancellationToken::new();
                let stop = token.clone();
                let (outcome, outcome_rx) = mpsc::channel();
                scope.spawn(move || {
                    let _ = outcome.send(db.maintain_with_cancel(within(bound), &stop));
                });
                wait_until("the run never parked in the drain", || {
                    db.read_drain_waits_for_test() > waits
                });
                token.cancel();
                assert_cancelled(outcome_rx.recv_timeout(WITHIN).unwrap());
                assert_eq!(db.open_read_txn_count(), 1);
                assert_released(db);
                drop(snapshot);
            });
            assert_runs_again(db);
        }
        detach_scheduler(scheduler);
        owned.close().unwrap();
    });
}

#[test]
fn a_token_cancelled_after_a_drain_that_waited_keeps_the_run_from_beginning() {
    watched(|| {
        let (mut owned, plan) = create("stop-drained");
        let db: &Database = owned.handle_mut();
        let scheduler = attach_scheduler(db);
        for bound in [LONG, Duration::MAX] {
            std::thread::scope(|scope| {
                let snapshot = db.snapshot_read().unwrap();
                let in_run = plan.arm_maintenance_pause(MaintenancePoint::InRun);
                let token = CancellationToken::new();
                let drained = Arc::new(AtomicBool::new(false));
                let (on_drain, seen) = (token.clone(), drained.clone());
                db.on_next_read_drain_for_test(move || {
                    seen.store(true, Ordering::SeqCst);
                    on_drain.cancel();
                });
                let waits = db.read_drain_waits_for_test();
                let stop = token.clone();
                let (outcome, outcome_rx) = mpsc::channel();
                scope.spawn(move || {
                    let _ = outcome.send(db.maintain_with_cancel(within(bound), &stop));
                });
                wait_until("the run never parked in the drain", || {
                    db.read_drain_waits_for_test() > waits
                });
                assert!(!token.is_cancelled());
                drop(snapshot);
                assert_cancelled(outcome_rx.recv_timeout(WITHIN).unwrap());
                assert!(drained.load(Ordering::SeqCst), "the drain never succeeded");
                assert!(!in_run.wait_until_paused(Duration::ZERO));
            });
            assert_released(db);
            assert_runs_again(db);
        }
        detach_scheduler(scheduler);
        owned.close().unwrap();
    });
}

#[test]
fn a_token_cancelled_before_the_drain_waits_is_not_missed() {
    let (mut owned, plan) = create("stop-before-drain");
    let db: &Database = owned.handle_mut();
    let scheduler = attach_scheduler(db);
    std::thread::scope(|scope| {
        let snapshot = db.snapshot_read().unwrap();
        let reads_closed = plan.arm_maintenance_pause(MaintenancePoint::ReadsClosed);
        let token = CancellationToken::new();
        let stop = token.clone();
        let (outcome, outcome_rx) = mpsc::channel();
        scope.spawn(move || {
            let _ = outcome.send(db.maintain_with_cancel(within(Duration::MAX), &stop));
        });
        assert!(reads_closed.wait_until_paused(WITHIN));
        token.cancel();
        reads_closed.release();
        assert_cancelled(outcome_rx.recv_timeout(WITHIN).unwrap());
        assert_released(db);
        drop(snapshot);
    });
    assert_runs_again(db);
    detach_scheduler(scheduler);
    owned.close().unwrap();
}

#[test]
fn a_token_cancelled_after_the_drain_keeps_the_run_from_beginning() {
    let (mut owned, plan) = create("stop-before-run");
    let db: &Database = owned.handle_mut();
    let scheduler = attach_scheduler(db);
    std::thread::scope(|scope| {
        let reads_closed = plan.arm_maintenance_pause(MaintenancePoint::ReadsClosed);
        let in_run = plan.arm_maintenance_pause(MaintenancePoint::InRun);
        let token = CancellationToken::new();
        let stop = token.clone();
        let (outcome, outcome_rx) = mpsc::channel();
        scope.spawn(move || {
            let _ = outcome.send(db.maintain_with_cancel(within(Duration::ZERO), &stop));
        });
        assert!(reads_closed.wait_until_paused(WITHIN));
        token.cancel();
        reads_closed.release();
        assert_cancelled(outcome_rx.recv_timeout(WITHIN).unwrap());
        assert!(!in_run.wait_until_paused(Duration::ZERO));
    });
    assert_released(db);
    assert_runs_again(db);
    detach_scheduler(scheduler);
    owned.close().unwrap();
}

#[test]
fn a_token_cancelled_as_the_run_begins_stops_it_before_its_first_step() {
    let (mut owned, plan) = create("stop-begun");
    let db: &Database = owned.handle_mut();
    let scheduler = attach_scheduler(db);
    std::thread::scope(|scope| {
        let in_run = plan.arm_maintenance_pause(MaintenancePoint::InRun);
        let token = CancellationToken::new();
        let stop = token.clone();
        let (outcome, outcome_rx) = mpsc::channel();
        scope.spawn(move || {
            let _ = outcome.send(db.maintain_with_cancel(within(LONG), &stop));
        });
        assert!(in_run.wait_until_paused(WITHIN));
        token.cancel();
        in_run.release();
        let report = outcome_rx.recv_timeout(WITHIN).unwrap().unwrap();
        let MaintenanceEnd::Stopped { at, files_changed } = report.end else {
            panic!("expected a stopped run, got {report:?}");
        };
        assert_eq!((at.pass, at.stage), (1, MaintenanceStage::Flush));
        assert_eq!(files_changed, Ok(false));
    });
    assert_released(db);
    assert_runs_again(db);
    detach_scheduler(scheduler);
    owned.close().unwrap();
}

#[test]
fn an_uncancelled_token_changes_no_refusal() {
    let (mut owned, _plan) = create("stop-unused");
    let db: &Database = owned.handle_mut();
    let scheduler = attach_scheduler(db);
    let token = CancellationToken::new();
    let held = db.begin_write().unwrap();
    assert_refused(
        db.maintain_with_cancel(within(Duration::ZERO), &token),
        MaintenanceCause::WriterOutlivedBound,
    );
    held.rollback();
    let snapshot = db.snapshot_read().unwrap();
    for bound in [Duration::ZERO, Duration::from_millis(100)] {
        assert_refused(
            db.maintain_with_cancel(within(bound), &token),
            MaintenanceCause::ReadsOpen,
        );
    }
    drop(snapshot);
    assert_released(db);
    assert_runs_again(db);
    db.maintain_with_cancel(MaintenanceLimits::default(), &token)
        .unwrap();
    detach_scheduler(scheduler);
    owned.close().unwrap();
}

/// Every step at which a backup judges its limits, in order.
const STEPS: [BackupStep; 11] = [
    BackupStep::Entry,
    BackupStep::Admitted,
    BackupStep::LaneHeld,
    BackupStep::Preflighted,
    BackupStep::Allocated,
    BackupStep::BeforeEngine,
    BackupStep::EngineReturned,
    BackupStep::Inspect,
    BackupStep::MoveUp,
    BackupStep::Flush,
    BackupStep::Publish,
];

fn cancel_at(step: BackupStep, token: &CancellationToken) -> BackupProbe {
    let token = token.clone();
    BackupProbe {
        at_step: Some(StepHook::new(move |reached| {
            if reached == step {
                token.cancel();
            }
        })),
        ..Default::default()
    }
}

/// The source holds `rows`, the lane takes a writer and a whole backup still runs, so the claim
/// is free.
fn assert_backs_up_again(database: &Database, work: &Workspace) {
    work.assert_lane_free(database);
    let again = work.path("again");
    database
        .backup_with_cancel(&again, BackupLimits::default(), &CancellationToken::new())
        .unwrap();
    grax_storage::destroy_database(&again).unwrap();
}

#[test]
fn a_backup_cancelled_at_any_step_before_publication_leaves_nothing() {
    let work = Workspace::new("stop-backup-steps");
    let database = quiet_source(&work.path("source"));
    let scheduler = attach_scheduler(&database);
    let rows = database.store_rows_for_test().unwrap();
    for (index, step) in STEPS.into_iter().enumerate() {
        let token = CancellationToken::new();
        let mut probe = cancel_at(step, &token);
        let cleanups = watch_cleanup(&mut probe);
        let error = database
            .backup_probed_with_cancel(
                work.path("backup"),
                BackupLimits::default(),
                &mut probe,
                &token,
            )
            .unwrap_err();
        assert!(
            matches!(error, StorageError::Cancelled),
            "{step:?}: {error}"
        );
        assert_eq!(probe.reached, STEPS[..=index], "{step:?}");
        assert_eq!(work.names(), ["source"], "{step:?}");
        assert_flat(&cleanups, &format!("{step:?}"));
        let staged = step as usize >= BackupStep::Allocated as usize;
        assert_eq!(!cleanups.lock().unwrap().is_empty(), staged, "{step:?}");
        assert_eq!(database.store_rows_for_test().unwrap(), rows, "{step:?}");
        assert_backs_up_again(&database, &work);
    }
    detach_scheduler(scheduler);
}

#[test]
fn a_cancelled_backup_is_cancelled_even_when_its_limit_is_spent() {
    let work = Workspace::new("stop-backup-precedence");
    let database = quiet_source(&work.path("source"));
    let scheduler = attach_scheduler(&database);
    let token = CancellationToken::new();
    let mut probe = cancel_at(BackupStep::Preflighted, &token);
    probe.expire_at = Some(BackupStep::Preflighted);
    let error = database
        .backup_probed_with_cancel(
            work.path("backup"),
            BackupLimits::default(),
            &mut probe,
            &token,
        )
        .unwrap_err();
    assert!(matches!(error, StorageError::Cancelled), "{error}");
    assert_eq!(work.names(), ["source"]);
    detach_scheduler(scheduler);
}

#[test]
fn cancelling_ends_a_backup_lane_wait_while_the_writer_still_holds_the_lane() {
    let work = Workspace::new("stop-backup-lane");
    let database = quiet_source(&work.path("source"));
    let scheduler = attach_scheduler(&database);
    let limits = BackupLimits {
        lane_wait: LONG,
        time_limit: LONG,
    };
    std::thread::scope(|scope| {
        let held = database.begin_write().unwrap();
        let token = CancellationToken::new();
        let stop = token.clone();
        let destination = work.path("backup");
        let database = &database;
        let (outcome, outcome_rx) = mpsc::channel();
        scope.spawn(move || {
            let mut probe = BackupProbe::default();
            let result = database.backup_probed_with_cancel(destination, limits, &mut probe, &stop);
            let _ = outcome.send((result.map(drop), probe.reached));
        });
        wait_until("the backup never queued", || queued(database));
        token.cancel();
        let (result, reached) = outcome_rx.recv_timeout(WITHIN).unwrap();
        assert!(matches!(result, Err(StorageError::Cancelled)), "{result:?}");
        assert_eq!(reached, STEPS[..=1]);
        assert_eq!(database.write_gate_waiters().foreground, 0);
        assert_eq!(database.governor().in_use_by(MemoryOwner::WriteWaiter), 0);
        held.rollback();
    });
    assert_eq!(work.names(), ["source"]);
    assert_backs_up_again(&database, &work);
    detach_scheduler(scheduler);
}

#[test]
fn a_backup_cancelled_once_publication_has_begun_is_kept() {
    let work = Workspace::new("stop-backup-published");
    let database = quiet_source(&work.path("source"));
    let scheduler = attach_scheduler(&database);
    // Before the rename, inside publication, and after it.
    let at_rename = CancellationToken::new();
    let on_rename = at_rename.clone();
    let before_the_rename = BackupProbe {
        at_publication: Some(Box::new(move |step, _| {
            if step == PublicationStep::Rename {
                on_rename.cancel();
            }
            Ok(())
        })),
        ..Default::default()
    };
    let after_rename = CancellationToken::new();
    let after_the_rename = cancel_at(BackupStep::AfterRename, &after_rename);
    for (name, mut probe, token) in [
        ("before-rename", before_the_rename, at_rename),
        ("after-rename", after_the_rename, after_rename),
    ] {
        let destination = work.path(name);
        let report = database
            .backup_probed_with_cancel(&destination, BackupLimits::default(), &mut probe, &token)
            .unwrap();
        assert!(token.is_cancelled(), "{name}");
        let copy = Database::open(&destination).unwrap();
        assert_eq!(copy.commit_seq().unwrap(), report.commit_seq, "{name}");
        assert_eq!(
            copy.store_rows_for_test().unwrap(),
            database.store_rows_for_test().unwrap(),
            "{name}"
        );
    }
    assert_eq!(work.names(), ["after-rename", "before-rename", "source"]);
    detach_scheduler(scheduler);
}
