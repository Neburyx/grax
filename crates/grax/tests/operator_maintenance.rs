//! Compaction, backup, the shutdown seal and the report of held reads, reached through the facade,
//! whose own index scheduler is attached throughout. Platforms with anchored copy only.
//!
//! Every scenario runs, with its fixture, on a thread of its own with a bound, so a call or a close
//! that never returns fails the test instead of hanging it.
#![cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android"))]
#![forbid(unsafe_code)]

use std::path::{Path, PathBuf};
use std::sync::mpsc;
use std::thread::Scope;
use std::time::{Duration, Instant};

use grax::{
    BackupLimits, CancellationToken, CloseLimits, Database, Error, MaintenanceCause,
    MaintenanceError, MaintenanceLimits, MaintenanceReport, SchedulerConfig, StorageError,
};
use grax_storage::{
    BackupProbe, BackupStep, Database as StorageDatabase, FaultPlan, FaultStatusKind,
    MaintenancePause, MaintenancePoint, MaintenanceStep, StepHook,
};
use grax_testkit::{TemporaryCleanupAuthority, TemporaryDatabaseTarget};

/// Far above any wait these tests should take.
const WITHIN: Duration = Duration::from_secs(10);
/// A bound no call in these tests should be left to reach.
const LONG: Duration = Duration::from_secs(60);
/// How long a watched scenario may take.
const WATCHDOG: Duration = Duration::from_secs(60);

type Run = Result<MaintenanceReport, MaintenanceError>;

/// Runs `scenario` on a fresh database whose facade scheduler, once idle, stays waiting, then
/// closes the database.
fn scenario(tag: &'static str, body: impl FnOnce(&Database, &FaultPlan) + Send + 'static) {
    let (finished, finished_rx) = mpsc::channel();
    let thread = std::thread::spawn(move || {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
        let plan = FaultPlan::new();
        let storage = StorageDatabase::create_with_fault_plan_for_test(
            authority.path().unwrap(),
            plan.clone(),
        )
        .unwrap();
        let hour = Duration::from_secs(3600);
        let config = SchedulerConfig {
            poll_interval: hour,
            base_backoff: hour,
            max_backoff: hour,
            ..SchedulerConfig::default()
        };
        let database =
            Database::from_storage_with_scheduler_config_for_test(storage, config).unwrap();
        write(&database);
        wait_until("the scheduler never went idle", || {
            database.scheduler_idle_waits() > 0
        });
        body(&database, &plan);
        database.close_with(CloseLimits::default()).unwrap();
        authority.checked_cleanup().unwrap();
        let _ = finished.send(());
    });
    if finished_rx.recv_timeout(WATCHDOG) == Err(mpsc::RecvTimeoutError::Timeout) {
        panic!("{tag}: did not finish within {WATCHDOG:?}");
    }
    if let Err(failure) = thread.join() {
        std::panic::resume_unwind(failure);
    }
}

fn wait_until(what: &str, mut condition: impl FnMut() -> bool) {
    let deadline = Instant::now() + WITHIN;
    while !condition() {
        assert!(Instant::now() < deadline, "{what}");
        std::thread::sleep(Duration::from_millis(2));
    }
}

fn write(database: &Database) {
    let mut write = database.begin_write().unwrap();
    write.run("CREATE (:P {v: 1})", Default::default()).unwrap();
    write.commit().unwrap();
}

fn node_rows(database: &Database) -> grax::Result<usize> {
    let result = database
        .session()
        .run("MATCH (n) RETURN n", Default::default())?;
    Ok(result.rows.len())
}

fn within(bound: Duration) -> MaintenanceLimits {
    MaintenanceLimits {
        drain_timeout: bound,
        ..MaintenanceLimits::default()
    }
}

fn maintain(database: &Database) -> Run {
    database.maintain_with_cancel(within(LONG), &CancellationToken::new())
}

/// Starts a run through the facade and holds it at `point`.
fn hold_run<'scope>(
    scope: &'scope Scope<'scope, '_>,
    database: &'scope Database,
    plan: &FaultPlan,
    point: MaintenancePoint,
    stop: CancellationToken,
) -> (MaintenancePause, mpsc::Receiver<Run>) {
    let hold = plan.arm_maintenance_pause(point);
    let (outcome, outcome_rx) = mpsc::channel();
    scope.spawn(move || {
        let _ = outcome.send(database.maintain_with_cancel(within(LONG), &stop));
    });
    assert!(hold.wait_until_paused(WITHIN));
    (hold, outcome_rx)
}

fn finished(run: &mpsc::Receiver<Run>) -> Run {
    run.recv_timeout(WITHIN).expect("the run never ended")
}

/// Nothing of an ended run is left: index work may run, reads are admitted, and a run works.
fn assert_released(database: &Database) {
    assert!(!database.storage().scheduler_paused());
    assert!(!database.reads_held_by_maintenance());
    node_rows(database).unwrap();
    maintain(database).unwrap();
}

fn assert_cancelled(result: Run) {
    assert!(
        matches!(
            result,
            Err(MaintenanceError::Storage(StorageError::Cancelled))
        ),
        "{result:?}"
    );
}

#[test]
fn a_run_through_the_facade_holds_reads_and_pauses_index_work_until_it_ends() {
    scenario("facade-maintain", |database, plan| {
        std::thread::scope(|scope| {
            let token = CancellationToken::new();
            let (in_run, run) = hold_run(scope, database, plan, MaintenancePoint::InRun, token);
            assert!(database.reads_held_by_maintenance());
            assert!(database.storage().scheduler_paused());
            node_rows(database).unwrap_err();
            in_run.release();
            finished(&run).unwrap();
        });
        assert_released(database);
    });
}

#[test]
fn a_refused_cancelled_or_stopped_run_through_the_facade_releases_everything() {
    scenario("facade-exits", |database, plan| {
        let read = database.begin_read().unwrap();
        let short = within(Duration::from_millis(100));
        let asked = Instant::now();
        match database.maintain_with_cancel(short, &CancellationToken::new()) {
            Err(MaintenanceError::Busy(busy)) => {
                assert_eq!(busy.cause, MaintenanceCause::ReadsOpen);
            }
            other => panic!("expected a refusal, got {other:?}"),
        }
        // The bound was the caller's, not the default.
        assert!(asked.elapsed() < WITHIN);
        drop(read);
        assert_released(database);

        let token = CancellationToken::new();
        token.cancel();
        assert_cancelled(database.maintain_with_cancel(within(LONG), &token));
        assert_released(database);

        let spent = MaintenanceLimits {
            run_limit: Some(Duration::ZERO),
            ..within(LONG)
        };
        let report = database
            .maintain_with_cancel(spent, &CancellationToken::new())
            .unwrap();
        assert!(
            matches!(report.end, grax::MaintenanceEnd::Stopped { .. }),
            "{report:?}"
        );
        assert_released(database);

        std::thread::scope(|scope| {
            let token = CancellationToken::new();
            let stop = token.clone();
            let (between, run) =
                hold_run(scope, database, plan, MaintenancePoint::BetweenSteps, stop);
            token.cancel();
            between.release();
            let report = finished(&run).unwrap();
            assert!(
                matches!(report.end, grax::MaintenanceEnd::Stopped { .. }),
                "{report:?}"
            );
        });
        assert_released(database);
    });
}

#[test]
fn a_failed_step_and_a_panic_through_the_facade_release_everything() {
    scenario("facade-failures", |database, plan| {
        database
            .storage()
            .on_next_read_drain_for_test(|| panic!("planted after the drain"));
        std::thread::scope(|scope| {
            assert!(scope.spawn(|| maintain(database)).join().is_err());
        });
        assert_released(database);

        plan.arm_maintenance_step_failure(
            MaintenanceStep::Flush,
            0,
            FaultStatusKind::Io,
            "IO error: planted",
        );
        let failed = maintain(database);
        assert!(
            matches!(failed, Err(MaintenanceError::Storage(_))),
            "{failed:?}"
        );
        assert!(database.write_refusal().is_some());
        // A store that refuses writes still reads and still runs maintenance.
        assert_released(database);
    });
}

#[test]
fn a_seal_through_the_facade_stops_later_maintenance_and_backup() {
    scenario("facade-seal", |database, _| {
        database.seal_for_shutdown();
        assert!(!database.reads_held_by_maintenance());
        node_rows(database).unwrap();
        assert_cancelled(maintain(database));
        let backups = Workspace::new("sealed");
        let refused = database.backup_with_cancel(
            backups.destination("sealed"),
            BackupLimits::default(),
            &CancellationToken::new(),
        );
        assert!(
            matches!(refused, Err(Error::Storage(StorageError::Cancelled))),
            "{refused:?}"
        );
        assert!(!backups.destination("sealed").exists());
    });
}

#[test]
fn a_run_sealed_through_the_facade_keeps_reads_closed() {
    scenario("facade-seal-during", |database, plan| {
        std::thread::scope(|scope| {
            let token = CancellationToken::new();
            let (in_run, run) = hold_run(scope, database, plan, MaintenancePoint::InRun, token);
            database.seal_for_shutdown();
            in_run.release();
            finished(&run).unwrap();
        });
        assert!(database.reads_held_by_maintenance());
        node_rows(database).unwrap_err();
        assert_cancelled(maintain(database));
    });
}

#[test]
fn a_backup_through_the_facade_opens_and_is_refused_as_storage_refuses_it() {
    scenario("facade-backup", |database, _| {
        let backups = Workspace::new("backup");
        let limits = BackupLimits::default();
        let token = CancellationToken::new();
        let back_up = |name: &str, stop: &CancellationToken| {
            database.backup_with_cancel(backups.destination(name), limits, stop)
        };

        let cancelled = CancellationToken::new();
        cancelled.cancel();
        let refused = back_up("cancelled", &cancelled);
        assert!(
            matches!(refused, Err(Error::Storage(StorageError::Cancelled))),
            "{refused:?}"
        );

        let spent = BackupLimits {
            time_limit: Duration::ZERO,
            ..limits
        };
        let refused = database.backup_with_cancel(backups.destination("spent"), spent, &token);
        assert!(
            matches!(refused, Err(Error::Storage(StorageError::DeadlineExceeded))),
            "{refused:?}"
        );

        // A second backup, while one is held just after it released the write lane.
        let (reached, reached_rx) = mpsc::channel();
        let (go, gone) = mpsc::channel::<()>();
        let mut probe = BackupProbe {
            at_step: Some(StepHook::new(move |step| {
                if step == BackupStep::LaneReleased {
                    let _ = reached.send(());
                    let _ = gone.recv_timeout(WITHIN);
                }
            })),
            ..Default::default()
        };
        std::thread::scope(|scope| {
            let destination = backups.destination("first");
            let storage = database.storage();
            let first =
                scope.spawn(move || storage.backup_probed(&destination, limits, &mut probe));
            reached_rx
                .recv_timeout(WITHIN)
                .expect("the backup never released the lane");
            let through_storage = storage
                .backup_with_cancel(backups.destination("direct"), limits, &token)
                .unwrap_err();
            match back_up("second", &token) {
                Err(Error::Storage(error)) => {
                    assert!(matches!(error, StorageError::Busy { .. }), "{error:?}");
                    assert_eq!(error.to_string(), through_storage.to_string());
                }
                other => panic!("expected a storage refusal, got {other:?}"),
            }
            let _ = go.send(());
            first.join().unwrap().unwrap();
        });

        let report = back_up("copy", &token).unwrap();
        assert!(report.size_bytes > 0);
        assert!(!database.storage().scheduler_paused());
        let copy = Database::open(backups.destination("copy")).unwrap();
        assert_eq!(node_rows(&copy).unwrap(), 1);
        copy.close_with(CloseLimits::default()).unwrap();
    });
}

/// Cancels its token when dropped, so a failed assertion never leaves a call waiting.
struct CancelOnDrop(CancellationToken);

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        self.0.cancel();
    }
}

#[test]
fn a_backup_queued_for_the_write_lane_through_the_facade_ends_on_its_token() {
    scenario("facade-backup-queued", |database, _| {
        let backups = Workspace::new("queued");
        let limits = BackupLimits {
            lane_wait: LONG,
            ..BackupLimits::default()
        };
        std::thread::scope(|scope| {
            // Both go before the scope waits for the backup, also when an assertion fails.
            let writer = database.begin_write().unwrap();
            let token = CancellationToken::new();
            let cancel = CancelOnDrop(token.clone());
            let (outcome, outcome_rx) = mpsc::channel();
            let destination = backups.destination("queued");
            scope.spawn(move || {
                let _ = outcome.send(database.backup_with_cancel(destination, limits, &token));
            });
            wait_until("the backup never queued for the lane", || {
                database.storage().write_gate_waiters().foreground == 1
            });
            drop(cancel);
            let refused = outcome_rx
                .recv_timeout(WITHIN)
                .expect("the cancelled backup never returned");
            assert!(
                matches!(refused, Err(Error::Storage(StorageError::Cancelled))),
                "{refused:?}"
            );
            drop(writer);
        });
        assert!(!backups.destination("queued").exists());
        assert!(!database.storage().scheduler_paused());
    });
}

/// A directory of its own for backup destinations, removed on drop.
struct Workspace(PathBuf);

impl Workspace {
    fn new(tag: &str) -> Self {
        let name = format!("grax-facade-{tag}-{}", std::process::id());
        let root = std::env::temp_dir().join(name);
        std::fs::create_dir(&root).unwrap();
        // A backup refuses a destination reached through a link, as the temporary directory is on
        // some systems.
        Self(root.canonicalize().unwrap())
    }

    fn destination(&self, name: &str) -> PathBuf {
        self.0.join(Path::new(name))
    }
}

impl Drop for Workspace {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
