//! A database sealed for shutdown starts no maintenance work, and a compaction that has already
//! refused new reads never admits them again.

use super::*;
use grax_storage::CloseLimits;

fn assert_reads_refused(db: &Database) {
    let refused = db.snapshot_read().map(drop);
    assert!(
        matches!(refused, Err(StorageError::Busy { .. })),
        "{refused:?}"
    );
}

/// Waits until the worker is turned away once more than `parks` times, and starts nothing.
pub(super) fn await_turned_away(scheduler: &IndexScheduler, parks: u64) {
    wait_until("the worker was not turned away", || {
        scheduler.parks() > parks
    });
}

/// A wake finds the worker turned away again, and no tick has run into the closed reads.
fn assert_stays_stopped(scheduler: &IndexScheduler) {
    let parks = scheduler.parks();
    scheduler.wake();
    await_turned_away(scheduler, parks);
    assert_eq!(scheduler.consecutive_failures(), 0);
}

/// Stops the scheduler and closes the database itself, which refuses while anything still holds it.
fn close_database(store: Store, scheduler: IndexScheduler) {
    stop(&scheduler);
    drop(scheduler);
    let db = store.handle().clone();
    drop(store);
    let db = Arc::into_inner(db).expect("the database is still shared");
    db.close_with(CloseLimits::default())
        .unwrap_or_else(|refused| panic!("{refused}"));
}

#[test]
fn a_sealed_database_starts_no_tick_and_a_new_open_is_not_sealed() {
    watched(|| {
        let (store, _plan, authority, path) = create("seal-idle", WriteLimits::default());
        let db = store.handle();
        let scheduler = spawn_idle(db);
        db.seal_for_shutdown();
        db.seal_for_shutdown();
        build(db, 1);
        await_turned_away(&scheduler, 0);
        assert_eq!(scheduler.segments_started(), 0);
        assert!(!db.scheduler_paused());
        drop(db.snapshot_read().unwrap());
        db.create_node(vec![LabelId(2)], PropMap::new()).unwrap();
        close_database(store, scheduler);

        let reopened =
            OwnedTemporaryDatabase::create(&authority, |_| Database::open(&path).map(Arc::new))
                .unwrap();
        let db = reopened.handle();
        drop(db.snapshot_read().unwrap());
        let scheduler = spawn(db);
        db.maintain_with(within(LONG)).unwrap();
        await_online(db, 1);
        close(reopened, scheduler);
    });
}

#[test]
fn a_scheduler_spawned_or_replaced_after_the_seal_starts_no_tick() {
    case("seal-spawned", |_, db, _| {
        build(db, 1);
        db.seal_for_shutdown();
        for _ in 0..2 {
            let scheduler = spawn(db);
            await_turned_away(&scheduler, 0);
            assert_eq!(scheduler.segments_started(), 0);
            stop(&scheduler);
        }
        None
    });
}

#[test]
fn a_tick_in_progress_at_the_seal_is_not_cancelled() {
    case("seal-tick", |_, db, _| {
        let scheduler = spawn(db);
        let _gate = hold_segment(db);
        db.seal_for_shutdown();
        db.release_segment_gate_for_test();
        await_turned_away(&scheduler, 0);
        assert_eq!(scheduler.interrupted_ticks(), 0);
        assert_eq!(scheduler.consecutive_failures(), 0);
        await_online(db, 1);
        Some(scheduler)
    });
}

#[test]
fn a_new_compaction_or_backup_of_a_sealed_database_is_cancelled() {
    watched(|| {
        let (store, _plan, authority, _) = create("seal-new", WriteLimits::default());
        let db = store.handle();
        let scheduler = spawn_idle(db);
        let destination = authority.path().unwrap().with_file_name("backup");
        let token = CancellationToken::new();
        db.seal_for_shutdown();
        let limits = MaintenanceLimits::default;
        assert!(matches!(db.maintain(), Err(StorageError::Cancelled)));
        assert_cancelled(db.maintain_with(limits()));
        assert_cancelled(db.maintain_with_cancel(limits(), &token));
        let backup = db.backup(&destination);
        assert!(matches!(backup, Err(StorageError::Cancelled)), "{backup:?}");
        let backup = db.backup_with_cancel(&destination, BackupLimits::default(), &token);
        assert!(matches!(backup, Err(StorageError::Cancelled)), "{backup:?}");
        assert!(!destination.exists());
        assert!(!db.scheduler_paused());
        close(store, scheduler);
    });
}

#[test]
fn the_seal_answers_a_second_compaction_before_the_taken_claim() {
    case("seal-claimed", |scope, db, plan| {
        let scheduler = spawn_idle(db);
        let (lane_held, run) = hold_at_lane(scope, db, plan);
        db.seal_for_shutdown();
        assert_cancelled(db.maintain_with(within(LONG)));
        lane_held.release();
        assert_cancelled(finished(&run));
        Some(scheduler)
    });
}

#[test]
fn the_seal_answers_a_second_backup_before_the_taken_claim_and_spares_the_first() {
    watched(|| {
        let (store, _plan, authority, _) = create("seal-backup", WriteLimits::default());
        let db = store.handle();
        let scheduler = spawn_idle(db);
        let at = authority.path().unwrap();
        let (first, second) = (at.with_file_name("first"), at.with_file_name("second"));
        std::thread::scope(|scope| {
            let held = db.begin_write().unwrap();
            let queued = scope.spawn(|| db.backup(&first));
            await_writers(db, 1);
            db.seal_for_shutdown();
            let refused = db.backup(&second);
            assert!(
                matches!(refused, Err(StorageError::Cancelled)),
                "{refused:?}"
            );
            held.rollback();
            queued.join().unwrap().unwrap();
        });
        assert!(first.exists() && !second.exists());
        // The temporary directory is removed only when nothing else is left in it.
        std::fs::remove_dir_all(&first).unwrap();
        close(store, scheduler);
    });
}

#[test]
fn a_run_sealed_before_it_closes_reads_never_closes_them() {
    for at_lane in [false, true] {
        case("seal-before-close", move |scope, db, plan| {
            let scheduler = spawn(db);
            let _gate = hold_segment(db);
            let reads_closed = plan.arm_maintenance_pause(MaintenancePoint::ReadsClosed);
            let lane_held = at_lane.then(|| plan.arm_maintenance_pause(MaintenancePoint::LaneHeld));
            let run = start(scope, db, LONG, CancellationToken::new());
            let writer = if let Some(lane_held) = lane_held {
                db.release_segment_gate_for_test();
                assert!(lane_held.wait_until_paused(WITHIN));
                let writer = scope.spawn(|| db.begin_write().unwrap().commit());
                await_writers(db, 1);
                db.seal_for_shutdown();
                lane_held.release();
                Some(writer)
            } else {
                // The run is still waiting for the held segment.
                db.seal_for_shutdown();
                db.release_segment_gate_for_test();
                None
            };
            assert_cancelled(finished(&run));
            assert!(!reads_closed.wait_until_paused(Duration::ZERO));
            drop(db.snapshot_read().unwrap());
            if let Some(writer) = writer {
                writer.join().unwrap().unwrap();
            }
            assert!(!db.scheduler_paused());
            assert_stays_stopped(&scheduler);
            assert_eq!(scheduler.segments_started(), 1);
            Some(scheduler)
        });
    }
}

#[test]
fn a_run_sealed_with_reads_closed_reports_and_keeps_them_closed() {
    for point in [MaintenancePoint::ReadsClosed, MaintenancePoint::InRun] {
        watched(move || {
            let (store, plan, _authority, _) = create("seal-after-close", WriteLimits::default());
            let db = store.handle();
            let scheduler = spawn(db);
            std::thread::scope(|scope| {
                let _gate = hold_segment(db);
                let paused = plan.arm_maintenance_pause(point);
                let run = start(scope, db, LONG, CancellationToken::new());
                db.release_segment_gate_for_test();
                assert!(paused.wait_until_paused(WITHIN));
                let writer = scope.spawn(|| db.begin_write().unwrap().commit());
                await_writers(db, 1);
                db.seal_for_shutdown();
                paused.release();
                finished(&run).unwrap();
                writer.join().unwrap().unwrap();
                assert_stays_stopped(&scheduler);
            });
            assert_reads_refused(db);
            assert!(!db.scheduler_paused());
            assert_cancelled(db.maintain_with(within(LONG)));
            assert_eq!(scheduler.segments_started(), 1);
            close_database(store, scheduler);
        });
    }
}

#[test]
fn a_token_that_ends_a_sealed_drain_leaves_reads_closed() {
    case("seal-token", |scope, db, _| {
        let scheduler = spawn_idle(db);
        let snapshot = db.snapshot_read().unwrap();
        let token = CancellationToken::new();
        let waits = db.read_drain_waits_for_test();
        let run = start(scope, db, LONG, token.clone());
        wait_until("the run never parked in the drain", || {
            db.read_drain_waits_for_test() > waits
        });
        db.seal_for_shutdown();
        token.cancel();
        assert_cancelled(finished(&run));
        drop(snapshot);
        assert_reads_refused(db);
        db.begin_write().unwrap().commit().unwrap();
        assert!(!db.scheduler_paused());
        Some(scheduler)
    });
}

#[test]
fn a_drain_bound_that_runs_out_after_the_seal_leaves_reads_closed() {
    case("seal-bound", |scope, db, plan| {
        let scheduler = spawn_idle(db);
        let snapshot = db.snapshot_read().unwrap();
        let reads_closed = plan.arm_maintenance_pause(MaintenancePoint::ReadsClosed);
        let run = start(
            scope,
            db,
            Duration::from_millis(100),
            CancellationToken::new(),
        );
        assert!(reads_closed.wait_until_paused(WITHIN));
        db.seal_for_shutdown();
        reads_closed.release();
        assert_refused(finished(&run), MaintenanceCause::ReadsOpen);
        drop(snapshot);
        assert_reads_refused(db);
        db.begin_write().unwrap().commit().unwrap();
        assert!(!db.scheduler_paused());
        Some(scheduler)
    });
}

#[test]
fn a_panic_after_the_seal_leaves_reads_closed_and_the_lane_free() {
    case("seal-panic", |scope, db, _| {
        let scheduler = spawn_idle(db);
        let sealing = db.clone();
        db.on_next_read_drain_for_test(move || {
            sealing.seal_for_shutdown();
            panic!("planted after the seal");
        });
        let run = scope.spawn(|| db.maintain_with(within(LONG)));
        assert!(run.join().is_err());
        assert_reads_refused(db);
        db.begin_write().unwrap().commit().unwrap();
        assert!(!db.scheduler_paused());
        Some(scheduler)
    });
}

#[test]
fn a_failed_step_after_the_seal_leaves_reads_closed_and_refuses_the_queued_writer() {
    case("seal-failed-step", |scope, db, plan| {
        let scheduler = spawn_idle(db);
        plan.arm_maintenance_step_failure(
            MaintenanceStep::Flush,
            0,
            FaultStatusKind::Io,
            "IO error: planted",
        );
        let in_run = plan.arm_maintenance_pause(MaintenancePoint::InRun);
        let run = start(scope, db, LONG, CancellationToken::new());
        assert!(in_run.wait_until_paused(WITHIN));
        let writer = scope.spawn(|| db.begin_write().map(drop));
        await_writers(db, 1);
        db.seal_for_shutdown();
        in_run.release();
        assert!(matches!(finished(&run), Err(MaintenanceError::Storage(_))));
        let refusal = writer.join().unwrap().unwrap_err();
        assert!(
            matches!(refusal, StorageError::WriteRefused { .. }),
            "{refusal}"
        );
        assert_reads_refused(db);
        assert!(!db.scheduler_paused());
        Some(scheduler)
    });
}
