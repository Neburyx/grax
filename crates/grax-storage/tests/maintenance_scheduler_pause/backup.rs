//! A backup pauses the index scheduler from its admission until it returns, waits for the tick in
//! hand within its lane bound, and lets the scheduler run again on every way out.

use super::seal::await_turned_away;
use super::*;
use grax_storage::{BackupProbe, BackupReport, BackupStep, StepHook};

type Backup = Result<BackupReport, StorageError>;

/// A directory of this test's own for its backups, removed on drop.
struct Destinations(PathBuf);

impl Destinations {
    fn new(tag: &str) -> Self {
        let name = format!("grax-backups-{tag}-{}", std::process::id());
        let root = std::env::temp_dir().join(name);
        std::fs::create_dir(&root).unwrap();
        // The backup refuses a destination reached through a link, as the temporary directory is
        // on some systems.
        Self(root.canonicalize().unwrap())
    }

    fn join(&self, name: &str) -> PathBuf {
        self.0.join(name)
    }
}

impl Drop for Destinations {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn lane_wait(lane_wait: Duration) -> BackupLimits {
    BackupLimits {
        lane_wait,
        ..BackupLimits::default()
    }
}

/// A probe that runs `body` the first time the backup passes `step`.
fn at(step: BackupStep, body: impl FnOnce() + Send + 'static) -> BackupProbe {
    let mut body = Some(body);
    BackupProbe {
        at_step: Some(StepHook::new(move |reached| {
            if reached == step {
                if let Some(body) = body.take() {
                    body();
                }
            }
        })),
        ..Default::default()
    }
}

/// A backup stopped at a step. Dropping it lets the backup go on.
struct Held {
    go: mpsc::Sender<()>,
    outcome: mpsc::Receiver<Backup>,
}

impl Held {
    fn finish(self) -> Backup {
        let _ = self.go.send(());
        self.outcome
            .recv_timeout(WITHIN)
            .expect("the backup never ended")
    }
}

/// Starts a backup and returns once it stands at `step`, after running `meanwhile`.
fn hold_backup<'scope>(
    scope: &'scope Scope<'scope, '_>,
    db: &'scope Database,
    destination: PathBuf,
    step: BackupStep,
    meanwhile: impl FnOnce(),
) -> Held {
    let (reached, reached_rx) = mpsc::channel();
    let (go, gone) = mpsc::channel::<()>();
    let (outcome, outcome_rx) = mpsc::channel();
    let mut probe = at(step, move || {
        let _ = reached.send(());
        let _ = gone.recv_timeout(WITHIN);
    });
    scope.spawn(move || {
        let _ = outcome.send(db.backup_probed(destination, lane_wait(LONG), &mut probe));
    });
    wait_until("the backup never paused the scheduler", || {
        db.scheduler_paused()
    });
    meanwhile();
    reached_rx
        .recv_timeout(WITHIN)
        .expect("the backup never reached the step");
    Held {
        go,
        outcome: outcome_rx,
    }
}

#[test]
fn a_backup_holds_the_scheduler_from_admission_to_publication() {
    watched(|| {
        let (store, _plan, ..) = create("backup-pause-held", WriteLimits::default());
        let destinations = Destinations::new("held");
        let db = store.handle();
        let scheduler = spawn(db);
        let destination = destinations.join("backup");
        let report = std::thread::scope(|scope| {
            let _gate = hold_segment(db);
            // The segment in hand holds the lane, so the backup is still waiting for its tick.
            let held = hold_backup(
                scope,
                db,
                destination.clone(),
                BackupStep::AfterRename,
                || db.release_segment_gate_for_test(),
            );
            db.create_node(vec![LabelId(2)], PropMap::new()).unwrap();
            wait_until("the worker never parked", || scheduler.parks() > 0);
            assert!(db.scheduler_paused());
            assert_eq!(scheduler.segments_started(), 1);
            assert_eq!(scheduler.interrupted_ticks(), 1);
            assert_eq!(scheduler.consecutive_failures(), 0);
            held.finish().unwrap()
        });
        assert!(!db.scheduler_paused());
        assert_eq!(scheduler.resume_wakes(), 1);
        await_online(db, 1);
        let copy = Database::open(&destination).unwrap();
        assert_eq!(copy.commit_seq().unwrap(), report.commit_seq);
        assert!(copy.commit_seq().unwrap() < db.commit_seq().unwrap());
        copy.verify_consistency_for_test().unwrap();
        drop(copy);
        close(store, scheduler);
    });
}

#[test]
fn a_job_created_during_a_backup_is_built_right_after_it() {
    watched(|| {
        let (store, _plan, ..) = create("backup-pause-job", WriteLimits::default());
        let destinations = Destinations::new("job");
        let db = store.handle();
        let scheduler = spawn_idle(db);
        std::thread::scope(|scope| {
            let destination = destinations.join("backup");
            let held = hold_backup(scope, db, destination, BackupStep::LaneReleased, || {});
            build(db, 1);
            await_turned_away(&scheduler, 0);
            assert_eq!(scheduler.segments_started(), 0);
            held.finish().unwrap();
        });
        assert_eq!(scheduler.resume_wakes(), 1);
        await_online(db, 1);
        close(store, scheduler);
    });
}

#[test]
fn a_backup_that_cannot_outwait_a_tick_is_refused_and_leaves_nothing() {
    watched(|| {
        let (store, _plan, ..) = create("backup-pause-expired", WriteLimits::default());
        let destinations = Destinations::new("expired");
        let db = store.handle();
        let scheduler = spawn(db);
        let destination = destinations.join("backup");
        let gate = hold_segment(db);
        let bound = Duration::from_millis(100);
        let short_total = BackupLimits {
            lane_wait: LONG,
            time_limit: bound,
        };
        for limits in [lane_wait(Duration::ZERO), lane_wait(bound), short_total] {
            let entered = Instant::now();
            let refused = db.backup_with(&destination, limits);
            assert!(
                matches!(refused, Err(StorageError::DeadlineExceeded)),
                "{refused:?}"
            );
            assert!(entered.elapsed() >= limits.lane_wait.min(limits.time_limit));
            assert!(!db.scheduler_paused());
            assert!(!destination.exists());
        }
        let token = CancellationToken::new();
        std::thread::scope(|scope| {
            let run = scope.spawn(|| db.backup_with_cancel(&destination, lane_wait(HOUR), &token));
            wait_until("the backup never paused the scheduler", || {
                db.scheduler_paused()
            });
            token.cancel();
            let cancelled = run.join().unwrap();
            assert!(
                matches!(cancelled, Err(StorageError::Cancelled)),
                "{cancelled:?}"
            );
        });
        assert!(!db.scheduler_paused());
        assert!(!destination.exists());
        assert_eq!(scheduler.interrupted_ticks(), 0);
        drop(gate);
        await_online(db, 1);
        db.backup(&destination).unwrap();
        close(store, scheduler);
    });
}

#[test]
fn every_way_out_of_a_backup_lets_the_scheduler_run_again() {
    watched(|| {
        let limits = WriteLimits {
            max_open_read_txns: 2,
            ..Default::default()
        };
        let (store, _plan, ..) = create("backup-pause-ways-out", limits);
        let destinations = Destinations::new("ways-out");
        let db = store.handle();
        let scheduler = spawn_idle(db);
        let destination = destinations.join("backup");
        // An idle worker is owed no wake, so one is sent: a pause left behind would turn it away.
        let resumed = || {
            assert!(!db.scheduler_paused());
            assert!(!destination.exists());
            let waits = scheduler.idle_waits();
            scheduler.wake();
            wait_until("the scheduler never ticked again", || {
                scheduler.idle_waits() > waits
            });
        };
        let failed = |mut probe: BackupProbe| {
            let result = db.backup_probed(&destination, BackupLimits::default(), &mut probe);
            resumed();
            result.expect_err("the backup was meant to fail")
        };

        let reads = [db.snapshot_read().unwrap(), db.snapshot_read().unwrap()];
        let capped = db.backup(&destination);
        assert!(
            matches!(capped, Err(StorageError::Busy { .. })),
            "{capped:?}"
        );
        drop(reads);
        resumed();

        let held = db.begin_write().unwrap();
        for bound in [Duration::ZERO, Duration::from_millis(100)] {
            let late = db.backup_with(&destination, lane_wait(bound));
            assert!(
                matches!(late, Err(StorageError::DeadlineExceeded)),
                "{late:?}"
            );
        }
        held.rollback();
        resumed();

        let full = failed(BackupProbe {
            destination_free_bytes: Some(0),
            ..Default::default()
        });
        assert!(full.to_string().contains("not enough free space"), "{full}");

        let engine = failed(BackupProbe {
            engine_error: Some("IO error: planted".to_owned()),
            ..Default::default()
        });
        assert!(engine.to_string().contains("checkpoint failed"), "{engine}");

        let token = CancellationToken::new();
        let cancel = token.clone();
        let mut probe = at(BackupStep::LaneHeld, move || cancel.cancel());
        let cancelled =
            db.backup_probed_with_cancel(&destination, BackupLimits::default(), &mut probe, &token);
        assert!(
            matches!(cancelled, Err(StorageError::Cancelled)),
            "{cancelled:?}"
        );
        resumed();

        let mut probe = at(BackupStep::LaneHeld, || panic!("planted under the lane"));
        std::thread::scope(|scope| {
            let run =
                scope.spawn(|| db.backup_probed(&destination, BackupLimits::default(), &mut probe));
            assert!(run.join().is_err());
        });
        resumed();

        db.backup(&destination).unwrap();
        close(store, scheduler);
    });
}

#[test]
fn a_refused_second_backup_leaves_the_first_ones_pause() {
    watched(|| {
        let (store, _plan, ..) = create("backup-pause-second", WriteLimits::default());
        let destinations = Destinations::new("second");
        let db = store.handle();
        std::thread::scope(|scope| {
            let destination = destinations.join("first");
            let held = hold_backup(scope, db, destination, BackupStep::LaneReleased, || {});
            let second = db.backup(destinations.join("second"));
            assert!(
                matches!(second, Err(StorageError::Busy { .. })),
                "{second:?}"
            );
            assert!(db.scheduler_paused());
            held.finish().unwrap();
        });
        assert!(!db.scheduler_paused());
        store.close().unwrap();
    });
}

#[test]
fn a_backup_and_a_compaction_resume_the_scheduler_only_when_both_are_over() {
    watched(|| {
        let (store, plan, ..) = create("backup-pause-overlap", WriteLimits::default());
        let destinations = Destinations::new("overlap");
        let db = store.handle();
        let scheduler = spawn_idle(db);
        std::thread::scope(|scope| {
            // The compaction ends first.
            let destination = destinations.join("outlasting");
            let held = hold_backup(scope, db, destination, BackupStep::LaneReleased, || {});
            db.maintain_with(within(Duration::ZERO)).unwrap();
            assert!(db.scheduler_paused());
            held.finish().unwrap();
            assert!(!db.scheduler_paused());

            // The backup ends first.
            let destination = destinations.join("outlasted");
            let held = hold_backup(scope, db, destination, BackupStep::LaneReleased, || {});
            build(db, 1);
            await_turned_away(&scheduler, 0);
            let in_run = plan.arm_maintenance_pause(MaintenancePoint::InRun);
            let run = start(scope, db, LONG, CancellationToken::new());
            assert!(in_run.wait_until_paused(WITHIN));
            held.finish().unwrap();
            assert!(db.scheduler_paused());
            assert_eq!(scheduler.segments_started(), 0);
            in_run.release();
            finished(&run).unwrap();
        });
        assert!(!db.scheduler_paused());
        await_online(db, 1);
        close(store, scheduler);
    });
}

#[test]
fn backups_and_compactions_follow_each_other_over_a_quiet_scheduler() {
    watched(|| {
        let (store, plan, ..) = create("backup-pause-quiet", WriteLimits::default());
        let destinations = Destinations::new("quiet");
        let db = store.handle();
        let scheduler = spawn_failed(db, &plan, HOUR);
        let segments = scheduler.segments_started();
        let destination = destinations.join("backup");
        for _ in 0..10 {
            db.backup(&destination).unwrap();
            db.maintain_with(within(Duration::ZERO)).unwrap();
            std::fs::remove_dir_all(&destination).unwrap();
        }
        // The back-off the backups did not touch runs on.
        assert_eq!(scheduler.resume_wakes(), 0);
        assert_eq!(scheduler.parks(), 0);
        assert_eq!(scheduler.segments_started(), segments);
        scheduler.wake();
        await_online(db, 1);
        close(store, scheduler);
    });
}

#[test]
fn a_sealed_database_refuses_a_backup_before_it_waits() {
    watched(|| {
        let (store, _plan, ..) = create("backup-pause-sealed", WriteLimits::default());
        let destinations = Destinations::new("sealed");
        let db = store.handle();
        let scheduler = spawn(db);
        {
            let _gate = hold_segment(db);
            db.seal_for_shutdown();
            let entered = Instant::now();
            let refused = db.backup_with(destinations.join("backup"), lane_wait(HOUR));
            assert!(
                matches!(refused, Err(StorageError::Cancelled)),
                "{refused:?}"
            );
            assert!(entered.elapsed() < WITHIN);
        }
        await_turned_away(&scheduler, 0);
        assert_eq!(scheduler.interrupted_ticks(), 0);
        close(store, scheduler);
    });
}

#[test]
fn a_seal_during_a_backup_lets_it_finish_and_starts_no_tick() {
    watched(|| {
        let (store, _plan, ..) = create("backup-pause-then-seal", WriteLimits::default());
        let destinations = Destinations::new("then-seal");
        let db = store.handle();
        let scheduler = spawn_idle(db);
        std::thread::scope(|scope| {
            let destination = destinations.join("backup");
            let held = hold_backup(scope, db, destination, BackupStep::LaneHeld, || {});
            db.seal_for_shutdown();
            held.finish().unwrap();
        });
        assert!(!db.scheduler_paused());
        build(db, 1);
        await_turned_away(&scheduler, 0);
        assert_eq!(scheduler.segments_started(), 0);
        close(store, scheduler);
    });
}

/// With the backup held just before the engine's checkpoint, waits for one writer to queue behind
/// it, which therefore waits for as long as the backup does.
fn assert_holds_the_lane(db: &Database, commit_seq: u64) {
    await_writers(db, 1);
    assert!(db.write_lane_held());
    assert!(db.scheduler_paused());
    assert_eq!(db.commit_seq().unwrap(), commit_seq);
}

#[test]
fn a_backup_held_in_its_copy_keeps_writers_waiting_and_its_copy_is_from_before_them() {
    watched(|| {
        let (store, plan, ..) = create("backup-pause-copy", WriteLimits::default());
        let destinations = Destinations::new("copy");
        let db = store.handle();
        let destination = destinations.join("backup");
        let before = db.commit_seq().unwrap();
        let report = std::thread::scope(|scope| {
            let in_copy = plan.arm_checkpoint_pause();
            let run = scope.spawn(|| db.backup(&destination));
            assert!(in_copy.wait_until_paused(WITHIN));
            let writer = scope.spawn(|| db.create_node(vec![LabelId(2)], PropMap::new()));
            assert_holds_the_lane(db, before);
            in_copy.release();
            writer.join().unwrap().unwrap();
            run.join().unwrap().unwrap()
        });
        assert_eq!(report.commit_seq, before);
        let copy = Database::open(&destination).unwrap();
        assert_eq!(copy.commit_seq().unwrap(), before);
        drop(copy);
        store.close().unwrap();
    });
}

#[test]
fn a_shutdown_during_the_checkpoint_waits_for_it_and_leaves_no_backup() {
    watched(|| {
        let (store, plan, ..) = create("backup-pause-shutdown", WriteLimits::default());
        let destinations = Destinations::new("shutdown");
        let db = store.handle();
        let scheduler = spawn_idle(db);
        let destination = destinations.join("backup");
        let before = db.commit_seq().unwrap();
        let token = CancellationToken::new();
        std::thread::scope(|scope| {
            let in_copy = plan.arm_checkpoint_pause();
            let run = scope.spawn(|| db.backup_with_cancel(&destination, lane_wait(LONG), &token));
            assert!(in_copy.wait_until_paused(WITHIN));
            let writer = scope.spawn(|| db.create_node(vec![LabelId(2)], PropMap::new()));
            assert_holds_the_lane(db, before);
            db.seal_for_shutdown();
            token.cancel();
            // Nothing ends the engine's call, so neither the backup nor the writer can have moved.
            std::thread::sleep(Duration::from_millis(100));
            assert!(!run.is_finished());
            assert!(!writer.is_finished());
            in_copy.release();
            let cancelled = run.join().unwrap();
            assert!(
                matches!(cancelled, Err(StorageError::Cancelled)),
                "{cancelled:?}"
            );
            writer.join().unwrap().unwrap();
        });
        assert!(!db.scheduler_paused());
        let left: Vec<_> = std::fs::read_dir(&destinations.0).unwrap().collect();
        assert!(left.is_empty(), "{left:?}");
        close(store, scheduler);
    });
}

/// Frees a tick held between batches when a failing test unwinds, before the scheduler is joined.
struct ReleaseBatchGate(Arc<Database>);

impl Drop for ReleaseBatchGate {
    fn drop(&mut self) {
        self.0.release_batch_gate_for_test();
    }
}

#[test]
fn a_backup_waits_for_a_tick_that_holds_no_lane() {
    watched(|| {
        let (store, ..) = create("backup-pause-no-lane", WriteLimits::default());
        let destinations = Destinations::new("no-lane");
        let db = store.handle();
        let destination = destinations.join("backup");
        build(db, 1);
        db.arm_batch_gate_for_test();
        let scheduler = spawn(db);
        let gate = ReleaseBatchGate(db.clone());
        wait_until("the tick never reached the gate", || {
            db.batch_gate_arrivals_for_test() > 0
        });
        let refused = db.backup_with(&destination, lane_wait(Duration::from_millis(100)));
        assert!(
            matches!(refused, Err(StorageError::DeadlineExceeded)),
            "{refused:?}"
        );
        assert!(!destination.exists());
        std::thread::scope(|scope| {
            let run = scope.spawn(|| db.backup_with(&destination, lane_wait(LONG)));
            wait_until("the backup never paused the scheduler", || {
                db.scheduler_paused()
            });
            drop(gate);
            run.join().unwrap().unwrap();
        });
        await_online(db, 1);
        close(store, scheduler);
    });
}
