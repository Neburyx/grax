//! A compaction pauses the index scheduler: no tick runs or starts while it does, and every way
//! out of the call lets the scheduler run again. Every test runs on a real database with a real
//! scheduler.
#![cfg(unix)]
#![forbid(unsafe_code)]

use std::path::PathBuf;
use std::sync::{mpsc, Arc};
use std::thread::Scope;
use std::time::{Duration, Instant};

use grax_core::{CancellationToken, LabelId, PropKeyId, PropMap, Value};
use grax_storage::{
    BackupLimits, Database, FaultPlan, FaultStatusKind, IndexReadProduct, IndexScheduler,
    IndexState, MaintenanceBusy, MaintenanceCause, MaintenanceError, MaintenanceLimits,
    MaintenancePause, MaintenancePoint, MaintenanceReport, MaintenanceStep, MemoryConfig, Observed,
    SchedulerConfig, SchedulerState, StorageError, WriteLimits,
};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};

#[cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android"))]
#[path = "maintenance_scheduler_pause/backup.rs"]
mod backup;
#[path = "maintenance_scheduler_pause/seal.rs"]
mod seal;

/// Far above any wait these tests should take.
const WITHIN: Duration = Duration::from_secs(10);
/// A bound no run in these tests should be left to reach.
const LONG: Duration = Duration::from_secs(60);
/// How long a watched test body may take.
const WATCHDOG: Duration = Duration::from_secs(60);
const HOUR: Duration = Duration::from_secs(3600);
/// Nodes under each label, so a backfill of one entry a segment takes this many segments.
const NODES: u64 = 3;
const PROP: PropKeyId = PropKeyId(1);

type Store = OwnedTemporaryDatabase<Arc<Database>>;
type Run = Result<MaintenanceReport, MaintenanceError>;

/// Runs `body` on its own thread under a timeout that takes none of the database's locks.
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

fn wait_until(what: &str, mut condition: impl FnMut() -> bool) {
    let watchdog = Instant::now() + WITHIN;
    while !condition() {
        assert!(Instant::now() < watchdog, "{what}");
        std::thread::sleep(Duration::from_millis(2));
    }
}

/// A database with `NODES` nodes under each of labels 1 and 2, and what a reopen needs.
fn create(
    tag: &str,
    limits: WriteLimits,
) -> (Store, FaultPlan, TemporaryCleanupAuthority, PathBuf) {
    let plan = FaultPlan::new();
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
    let mut at = PathBuf::new();
    let owned = OwnedTemporaryDatabase::create(&authority, |path| {
        at = path.to_path_buf();
        let memory = MemoryConfig::default();
        Database::create_with_fault_plan_and_config_for_test(path, plan.clone(), limits, memory)
            .map(Arc::new)
    })
    .unwrap();
    for label in [1, 2] {
        for value in 0..NODES {
            let props = PropMap::from([(PROP, Value::Int(value as i64))]);
            owned
                .handle()
                .create_node(vec![LabelId(label)], props)
                .unwrap();
        }
    }
    (owned, plan, authority, at)
}

fn build(db: &Database, label: u32) {
    db.create_index(LabelId(label), PROP).unwrap();
}

fn online(db: &Database, label: u32) -> bool {
    let read = db.snapshot_read().unwrap();
    let Some((index, generation)) = read.index_definition(label, PROP.get()).unwrap() else {
        return false;
    };
    read.index_catalog(index.get(), generation.get())
        .unwrap()
        .is_some_and(|row| row.state == IndexState::Online)
}

fn await_online(db: &Database, label: u32) {
    wait_until("the index never came online", || online(db, label));
}

/// A scheduler that does one entry a segment and, left alone, waits an hour between ticks.
fn spawn_backing_off(db: &Arc<Database>, backoff: Duration) -> IndexScheduler {
    let config = SchedulerConfig {
        batch_size: 1,
        poll_interval: HOUR,
        base_backoff: backoff,
        max_backoff: backoff,
    };
    IndexScheduler::spawn_with_config(db.clone(), config).unwrap()
}

fn spawn(db: &Arc<Database>) -> IndexScheduler {
    spawn_backing_off(db, Duration::from_millis(5))
}

fn await_idle(scheduler: &IndexScheduler) {
    wait_until("the scheduler never went idle", || {
        scheduler.idle_waits() > 0
    });
}

/// Opens the segment gate when a failing test unwinds, before the scheduler is joined.
struct OpenGate(Arc<Database>);

impl Drop for OpenGate {
    fn drop(&mut self) {
        self.0.release_segment_gate_for_test();
    }
}

fn await_segment(db: &Database, arrivals: u64) {
    wait_until("no segment reached the gate", || {
        db.segment_gate_arrivals_for_test() >= arrivals
    });
}

fn within(bound: Duration) -> MaintenanceLimits {
    MaintenanceLimits {
        drain_timeout: bound,
        ..MaintenanceLimits::default()
    }
}

/// Starts a run on the scope and, once it has asked for the pause, hands back where its result
/// arrives.
fn start<'scope>(
    scope: &'scope Scope<'scope, '_>,
    db: &'scope Database,
    bound: Duration,
    stop: CancellationToken,
) -> mpsc::Receiver<Run> {
    let (outcome, outcome_rx) = mpsc::channel();
    scope.spawn(move || {
        let _ = outcome.send(db.maintain_with_cancel(within(bound), &stop));
    });
    wait_until("the run never paused the scheduler", || {
        db.scheduler_paused()
    });
    outcome_rx
}

fn finished(run: &mpsc::Receiver<Run>) -> Run {
    run.recv_timeout(WITHIN).expect("the run never ended")
}

fn busy(result: Run) -> MaintenanceBusy {
    match result {
        Err(MaintenanceError::Busy(busy)) => busy,
        other => panic!("expected a refusal, got {other:?}"),
    }
}

fn assert_refused(result: Run, cause: MaintenanceCause) {
    assert_eq!(busy(result).cause, cause);
}

fn assert_paused_out(result: Run) {
    let busy = busy(result);
    assert_eq!(busy.cause, MaintenanceCause::SchedulerOutlivedBound);
    assert_eq!(busy.writer_age, Observed::NotExamined);
    assert_eq!(busy.oldest_read_age, Observed::Absent);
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

fn await_writers(db: &Database, queued: usize) {
    wait_until("the lane queue never filled", || {
        db.write_gate_waiters().foreground == queued
    });
}

fn queued_segment(db: &Database) -> bool {
    db.write_gate_waiters().maintenance
}

fn stop(scheduler: &IndexScheduler) {
    scheduler.begin_shutdown();
    scheduler.join().unwrap();
}

fn close(store: Store, scheduler: IndexScheduler) {
    stop(&scheduler);
    drop(scheduler);
    store.close().unwrap();
}

/// Runs `body` on a fresh database under the watchdog, in a thread scope, then stops the scheduler
/// it hands back, if any, and closes the database.
fn case<F>(tag: &'static str, body: F)
where
    F: for<'s, 'e> FnOnce(
            &'s Scope<'s, 'e>,
            &'e Arc<Database>,
            &'e FaultPlan,
        ) -> Option<IndexScheduler>
        + Send
        + 'static,
{
    case_with(tag, WriteLimits::default(), body);
}

fn case_with<F>(tag: &'static str, limits: WriteLimits, body: F)
where
    F: for<'s, 'e> FnOnce(
            &'s Scope<'s, 'e>,
            &'e Arc<Database>,
            &'e FaultPlan,
        ) -> Option<IndexScheduler>
        + Send
        + 'static,
{
    watched(move || {
        let (store, plan, ..) = create(tag, limits);
        let scheduler = std::thread::scope(|scope| body(scope, store.handle(), &plan));
        if let Some(scheduler) = scheduler {
            stop(&scheduler);
        }
        store.close().unwrap();
    });
}

fn spawn_idle(db: &Arc<Database>) -> IndexScheduler {
    let scheduler = spawn(db);
    await_idle(&scheduler);
    scheduler
}

/// Starts building label 1 and holds its first segment at the gate. Declare the guard after the
/// scheduler, so the gate opens before the scheduler drops.
fn hold_segment(db: &Arc<Database>) -> OpenGate {
    db.arm_segment_gate_for_test();
    let gate = OpenGate(db.clone());
    build(db, 1);
    await_segment(db, 1);
    gate
}

/// Starts a run and holds it once it has the lane.
fn hold_at_lane<'scope>(
    scope: &'scope Scope<'scope, '_>,
    db: &'scope Database,
    plan: &FaultPlan,
) -> (MaintenancePause, mpsc::Receiver<Run>) {
    let lane_held = plan.arm_maintenance_pause(MaintenancePoint::LaneHeld);
    let run = start(scope, db, LONG, CancellationToken::new());
    assert!(lane_held.wait_until_paused(WITHIN));
    (lane_held, run)
}

/// Starts a run, lets the held segment finish and holds the run once it has begun.
fn into_the_run<'scope>(
    scope: &'scope Scope<'scope, '_>,
    db: &'scope Database,
    plan: &FaultPlan,
) -> (MaintenancePause, mpsc::Receiver<Run>) {
    let in_run = plan.arm_maintenance_pause(MaintenancePoint::InRun);
    let run = start(scope, db, LONG, CancellationToken::new());
    db.release_segment_gate_for_test();
    assert!(in_run.wait_until_paused(WITHIN));
    (in_run, run)
}

#[test]
fn a_run_waits_out_the_segment_in_hand_and_no_other_starts_until_it_is_over() {
    case("pause-held", |scope, db, plan| {
        let scheduler = spawn(db);
        let _gate = hold_segment(db);
        assert!(!db.scheduler_paused());
        let turns = db.write_gate_turns();
        let in_run = plan.arm_maintenance_pause(MaintenancePoint::InRun);
        let handover = plan.arm_maintenance_pause(MaintenancePoint::AfterLaneRelease);
        let run = start(scope, db, LONG, CancellationToken::new());
        db.release_segment_gate_for_test();

        assert!(in_run.wait_until_paused(WITHIN));
        assert!(db.scheduler_paused());
        wait_until("the worker never parked", || scheduler.parks() > 0);
        assert_eq!(scheduler.segments_started(), 1);
        assert_eq!(scheduler.interrupted_ticks(), 1);
        assert_eq!(scheduler.consecutive_failures(), 0);
        assert_eq!(scheduler.completed_post_commit_wake(), 0);
        in_run.release();

        assert!(handover.wait_until_paused(WITHIN));
        assert!(db.scheduler_paused());
        let after = db.write_gate_turns();
        assert_eq!(after.foreground, turns.foreground + 1);
        assert_eq!(after.maintenance, turns.maintenance);
        assert_eq!(scheduler.segments_started(), 1);
        handover.release();
        finished(&run).unwrap();
        assert!(!db.scheduler_paused());
        await_online(db, 1);
        Some(scheduler)
    });
}

#[test]
fn calls_with_no_wait_follow_each_other_and_wake_no_idle_scheduler() {
    watched(|| {
        let (store, _plan, authority, _) = create("pause-back-to-back", WriteLimits::default());
        let db = store.handle();
        let scheduler = spawn_idle(db);
        let waits = scheduler.idle_waits();
        let destination = authority.path().unwrap().with_file_name("backup");
        let no_lane_wait = BackupLimits {
            lane_wait: Duration::ZERO,
            ..BackupLimits::default()
        };
        for _ in 0..100 {
            db.maintain_with(within(Duration::ZERO)).unwrap();
            db.maintain_with(within(Duration::ZERO)).unwrap();
            // A backup with no lane wait is refused by its own contract, idle scheduler or not.
            let refused = db.backup_with(&destination, no_lane_wait);
            assert!(
                matches!(refused, Err(StorageError::DeadlineExceeded)),
                "{refused:?}"
            );
        }
        assert_eq!(scheduler.resume_wakes(), 0);
        assert_eq!(scheduler.parks(), 0);
        assert_eq!(scheduler.idle_waits(), waits);
        close(store, scheduler);
    });
}

#[test]
fn a_wake_sent_before_the_turned_away_worker_waits_is_served() {
    case("pause-wake-window", |scope, db, plan| {
        let scheduler = spawn_idle(db);
        let waits = scheduler.idle_waits();
        let (turned_away, seen) = mpsc::channel();
        let (go, gone) = mpsc::channel();
        scheduler.on_next_park_for_test(move || {
            let _ = turned_away.send(());
            let _ = gone.recv_timeout(WITHIN);
        });
        let (lane_held, run) = hold_at_lane(scope, db, plan);
        scheduler.wake();
        seen.recv_timeout(WITHIN).expect("the worker never looked");
        lane_held.release();
        finished(&run).unwrap();
        // The pause is over and has sent its wake; only now does the worker wait.
        assert_eq!(scheduler.resume_wakes(), 1);
        go.send(()).unwrap();
        wait_until("the wake was lost", || scheduler.idle_waits() > waits);
        Some(scheduler)
    });
}

#[test]
fn a_job_created_during_the_pause_is_built_right_after_it() {
    case("pause-new-job", |scope, db, plan| {
        let scheduler = spawn_idle(db);
        let held = db.begin_write().unwrap();
        // Queued ahead of the run, so it commits once the pause is already held.
        scope.spawn(|| build(db, 1));
        await_writers(db, 1);
        let lane_held = plan.arm_maintenance_pause(MaintenancePoint::LaneHeld);
        let run = start(scope, db, LONG, CancellationToken::new());
        await_writers(db, 2);
        held.rollback();
        assert!(lane_held.wait_until_paused(WITHIN));
        wait_until("the worker never parked", || scheduler.parks() > 0);
        assert_eq!(scheduler.segments_started(), 0);
        lane_held.release();
        finished(&run).unwrap();
        await_online(db, 1);
        Some(scheduler)
    });
}

#[test]
fn a_run_drops_the_segment_queued_for_the_lane_and_takes_it_first() {
    case("pause-queued", |scope, db, _| {
        build(db, 1);
        let held = db.begin_write().unwrap();
        let scheduler = spawn(db);
        wait_until("the segment never queued", || queued_segment(db));
        let run = start(scope, db, LONG, CancellationToken::new());
        wait_until("the segment stayed queued", || !queued_segment(db));
        await_writers(db, 1);
        assert!(db.scheduler_paused());
        held.commit().unwrap();
        finished(&run).unwrap();
        assert_eq!(scheduler.interrupted_ticks(), 1);
        assert_eq!(scheduler.consecutive_failures(), 0);
        await_online(db, 1);
        Some(scheduler)
    });
}

#[test]
fn a_tick_that_outlives_the_bound_refuses_the_run_and_still_ends_itself() {
    case("pause-expired", |_, db, _| {
        let scheduler = spawn(db);
        {
            let _gate = hold_segment(db);
            for bound in [Duration::ZERO, Duration::from_millis(100)] {
                let entered = Instant::now();
                assert_paused_out(db.maintain_with(within(bound)));
                assert!(entered.elapsed() >= bound);
                assert!(!db.scheduler_paused());
            }
            assert_eq!(scheduler.interrupted_ticks(), 0);
            // Only the segment in hand goes on: the next to reach the gate belongs to a new tick.
            db.pass_segment_gate_for_test();
            await_segment(db, 2);
            assert_eq!(scheduler.interrupted_ticks(), 1);
            assert_eq!(scheduler.consecutive_failures(), 0);
        }
        await_online(db, 1);
        db.maintain_with(within(LONG)).unwrap();
        Some(scheduler)
    });
}

#[test]
fn a_zero_bound_run_passes_a_worker_that_is_between_ticks() {
    case("pause-zero-idle", |_, db, _| {
        let scheduler = spawn_idle(db);
        db.maintain_with(within(Duration::ZERO)).unwrap();
        Some(scheduler)
    });
}

#[test]
fn cancelling_ends_the_wait_for_a_segment_that_is_still_held() {
    case("pause-cancel", |scope, db, _| {
        let scheduler = spawn(db);
        let gate = hold_segment(db);
        let token = CancellationToken::new();
        let run = start(scope, db, Duration::MAX, token.clone());
        token.cancel();
        assert_cancelled(finished(&run));
        assert!(!db.scheduler_paused());
        drop(gate);
        await_online(db, 1);
        db.maintain_with(within(LONG)).unwrap();
        Some(scheduler)
    });
}

#[test]
fn every_refusal_and_stop_lets_the_scheduler_run_again() {
    let limits = WriteLimits {
        max_write_waiters: 1,
        ..Default::default()
    };
    case_with("pause-refusals", limits, |scope, db, plan| {
        let scheduler = spawn_idle(db);
        // An idle worker is owed no wake, so one is sent: a pause left behind would turn it away.
        let resumed = || {
            assert!(!db.scheduler_paused());
            let waits = scheduler.idle_waits();
            scheduler.wake();
            wait_until("the scheduler never ticked again", || {
                scheduler.idle_waits() > waits
            });
        };
        let short = Duration::from_millis(100);

        let snapshot = db.snapshot_read().unwrap();
        assert_refused(db.maintain_with(within(short)), MaintenanceCause::ReadsOpen);
        drop(snapshot);
        resumed();

        let held = db.begin_write().unwrap();
        assert_refused(
            db.maintain_with(within(short)),
            MaintenanceCause::WriterOutlivedBound,
        );
        resumed();
        let queued = scope.spawn(|| db.begin_write().unwrap().rollback());
        await_writers(db, 1);
        assert_refused(
            db.maintain_with(within(short)),
            MaintenanceCause::WriteQueueFull,
        );
        held.rollback();
        queued.join().unwrap();
        resumed();

        let lane_held = plan.arm_maintenance_pause(MaintenancePoint::LaneHeld);
        let token = CancellationToken::new();
        let run = start(scope, db, LONG, token.clone());
        assert!(lane_held.wait_until_paused(WITHIN));
        assert!(db.scheduler_paused());
        token.cancel();
        lane_held.release();
        assert_cancelled(finished(&run));
        resumed();

        db.maintain_with(within(LONG)).unwrap();
        build(db, 1);
        await_online(db, 1);
        Some(scheduler)
    });
}

/// A scheduler whose first tick has failed, so it is backing off.
fn spawn_failed(db: &Arc<Database>, plan: &FaultPlan, backoff: Duration) -> IndexScheduler {
    build(db, 1);
    plan.arm_next_commit_failure();
    let scheduler = spawn_backing_off(db, backoff);
    wait_until("the tick never failed", || {
        scheduler.consecutive_failures() == 1
    });
    scheduler
}

#[test]
fn a_retry_that_falls_due_during_the_pause_runs_right_after_it() {
    case("pause-due-retry", |scope, db, plan| {
        let scheduler = spawn_failed(db, plan, Duration::from_secs(2));
        let (lane_held, run) = hold_at_lane(scope, db, plan);
        wait_until("the retry never fell due", || scheduler.parks() > 0);
        assert_eq!(scheduler.consecutive_failures(), 1);
        lane_held.release();
        finished(&run).unwrap();
        await_online(db, 1);
        Some(scheduler)
    });
}

#[test]
fn a_backoff_the_pause_did_not_touch_runs_on() {
    case("pause-backoff", |_, db, plan| {
        let scheduler = spawn_failed(db, plan, HOUR);
        let segments = scheduler.segments_started();
        db.maintain_with(within(LONG)).unwrap();
        assert_eq!(scheduler.resume_wakes(), 0);
        assert_eq!(scheduler.parks(), 0);
        assert_eq!(scheduler.segments_started(), segments);
        assert!(!online(db, 1));
        // The wait is still there to be ended.
        scheduler.wake();
        await_online(db, 1);
        Some(scheduler)
    });
}

#[test]
fn a_run_that_panics_lets_the_scheduler_run_again() {
    case("pause-panic", |scope, db, _| {
        let scheduler = spawn_idle(db);
        let snapshot = db.snapshot_read().unwrap();
        db.on_next_read_drain_for_test(|| panic!("planted after the drain"));
        let waits = db.read_drain_waits_for_test();
        let run = scope.spawn(|| db.maintain_with(within(LONG)));
        wait_until("the run never parked in the drain", || {
            db.read_drain_waits_for_test() > waits
        });
        drop(snapshot);
        assert!(run.join().is_err());
        assert!(!db.scheduler_paused());
        build(db, 1);
        await_online(db, 1);
        db.maintain_with(within(LONG)).unwrap();
        Some(scheduler)
    });
}

#[test]
fn a_run_that_panics_in_a_step_lets_go_of_everything_and_the_database_still_works() {
    case("pause-step-panic", |scope, db, plan| {
        let scheduler = spawn_idle(db);
        for (step, label) in [
            (MaintenanceStep::Flush, 1),
            (MaintenanceStep::Compaction, 2),
        ] {
            plan.arm_maintenance_step_panic(step);
            let run = scope.spawn(|| db.maintain_with(within(LONG)));
            assert!(run.join().is_err(), "{step:?}");
            assert!(!db.scheduler_paused(), "{step:?}");
            assert!(!db.write_lane_held(), "{step:?}");
            assert!(!db.reads_held_by_maintenance(), "{step:?}");
            drop(db.snapshot_read().unwrap());
            build(db, label);
            await_online(db, label);
            // The claim is free: a run that found it taken would be refused.
            db.maintain_with(within(LONG)).unwrap();
        }
        Some(scheduler)
    });
}

#[test]
fn a_worker_that_panics_ends_the_wait_for_its_tick() {
    case("pause-worker-panic", |scope, db, plan| {
        let scheduler = spawn(db);
        let (panicking, panicked) = mpsc::channel();
        plan.configure_panic_on_commit_for_named_thread(
            "grax-index-scheduler",
            "planted in the segment's commit",
            panicking,
        );
        let _gate = hold_segment(db);
        plan.arm_commit_panic();
        let run = start(scope, db, Duration::MAX, CancellationToken::new());
        db.release_segment_gate_for_test();
        panicked
            .recv_timeout(WITHIN)
            .expect("the commit never panicked");
        finished(&run).unwrap();
        assert!(!db.scheduler_paused());
        assert!(scheduler.join().is_err());
        assert_eq!(scheduler.state(), SchedulerState::Panicked);
        drop(scheduler);
        None
    });
}

#[test]
fn after_a_failed_step_the_scheduler_runs_and_its_writes_are_refused() {
    watched(|| {
        let (store, plan, authority, path) = create("pause-failed-step", WriteLimits::default());
        let db = store.handle();
        let scheduler = spawn(db);
        std::thread::scope(|scope| {
            let _gate = hold_segment(db);
            plan.arm_maintenance_step_failure(
                MaintenanceStep::Flush,
                0,
                FaultStatusKind::Io,
                "IO error: planted",
            );
            let (in_run, run) = into_the_run(scope, db, &plan);
            let writer = scope.spawn(|| db.begin_write().map(drop));
            await_writers(db, 1);
            in_run.release();
            assert!(matches!(finished(&run), Err(MaintenanceError::Storage(_))));
            let refusal = writer.join().unwrap().unwrap_err();
            assert!(
                matches!(refusal, StorageError::WriteRefused { .. }),
                "{refusal}"
            );
            assert!(!db.scheduler_paused());
            wait_until("the resumed tick never failed", || {
                scheduler.consecutive_failures() > 0
            });
            assert!(scheduler.segments_started() > 1);
            assert_eq!(scheduler.failures().ended_by, Some(refusal.code()));
        });
        assert!(!online(db, 1));
        stop(&scheduler);
        drop(scheduler);
        drop(store);
        let reopened =
            OwnedTemporaryDatabase::create(&authority, |_| Database::open(&path).map(Arc::new))
                .unwrap();
        let scheduler = spawn(reopened.handle());
        await_online(reopened.handle(), 1);
        close(reopened, scheduler);
    });
}

#[test]
fn a_tick_a_pause_cuts_short_leaves_the_failure_count_as_it_was() {
    case("pause-count", |scope, db, plan| {
        let scheduler = spawn(db);
        let _gate = hold_segment(db);
        plan.arm_next_commit_failure();
        db.pass_segment_gate_for_test();
        await_segment(db, 2);
        assert_eq!(scheduler.consecutive_failures(), 1);

        let (in_run, run) = into_the_run(scope, db, plan);
        wait_until("the worker never parked", || scheduler.parks() > 0);
        assert_eq!(scheduler.interrupted_ticks(), 1);
        assert_eq!(scheduler.consecutive_failures(), 1);
        assert_eq!(scheduler.completed_post_commit_wake(), 0);
        in_run.release();
        finished(&run).unwrap();
        await_online(db, 1);
        Some(scheduler)
    });
}

#[test]
fn a_segment_that_fails_under_a_pause_is_counted() {
    case("pause-genuine-failure", |scope, db, plan| {
        let scheduler = spawn_backing_off(db, HOUR);
        // Idle first, so no earlier wake is left to end the back-off.
        await_idle(&scheduler);
        let _gate = hold_segment(db);
        plan.arm_next_commit_failure();
        let (in_run, run) = into_the_run(scope, db, plan);
        wait_until("the failure was not counted", || {
            scheduler.consecutive_failures() == 1
        });
        assert_eq!(scheduler.interrupted_ticks(), 0);
        assert_eq!(scheduler.parks(), 0);
        in_run.release();
        finished(&run).unwrap();
        // The pause cancelled this tick, so its end wakes the worker out of the back-off.
        assert_eq!(scheduler.resume_wakes(), 1);
        await_online(db, 1);
        Some(scheduler)
    });
}

#[test]
fn a_refused_job_is_counted_though_the_pause_cancels_the_next_one() {
    case("pause-refused-job", |scope, db, plan| {
        build(db, 1);
        build(db, 2);
        db.set_due_batch_capacity_for_test(1);
        db.refuse_next_maintenance_admission_for_test();
        let held = db.begin_write().unwrap();
        let scheduler = spawn(db);
        wait_until("the second segment never queued", || queued_segment(db));
        assert_eq!(scheduler.segments_started(), 2);
        let in_run = plan.arm_maintenance_pause(MaintenancePoint::InRun);
        let run = start(scope, db, LONG, CancellationToken::new());
        wait_until("the segment stayed queued", || !queued_segment(db));
        held.commit().unwrap();
        assert!(in_run.wait_until_paused(WITHIN));
        wait_until("the refusal was not counted", || {
            scheduler.consecutive_failures() == 1
        });
        assert_eq!(scheduler.interrupted_ticks(), 0);
        in_run.release();
        finished(&run).unwrap();
        await_online(db, 1);
        await_online(db, 2);
        Some(scheduler)
    });
}

#[test]
fn a_scheduler_spawned_or_replaced_during_a_pause_waits_for_it_to_end() {
    case("pause-spawned", |scope, db, plan| {
        build(db, 1);
        let (lane_held, run) = hold_at_lane(scope, db, plan);

        let first = spawn(db);
        wait_until("the spawned worker never parked", || first.parks() > 0);
        assert_eq!(first.segments_started(), 0);
        // A parked worker is joined while the pause is still held.
        stop(&first);

        let second = spawn(db);
        wait_until("the replacement never parked", || second.parks() > 0);
        assert_eq!(second.segments_started(), 0);
        assert!(db.scheduler_paused());

        lane_held.release();
        finished(&run).unwrap();
        await_online(db, 1);
        Some(second)
    });
}

#[test]
fn shutdown_joins_a_worker_queued_for_the_lane() {
    case("pause-shutdown-queued", |_, db, _| {
        build(db, 1);
        let held = db.begin_write().unwrap();
        let scheduler = spawn(db);
        wait_until("the segment never queued", || queued_segment(db));
        stop(&scheduler);
        assert!(!queued_segment(db));
        held.rollback();
        drop(scheduler);
        None
    });
}

#[test]
fn a_joined_schedulers_handle_cancels_nothing_of_its_replacement() {
    case("pause-old-handle", |_, db, _| {
        let first = spawn(db);
        await_idle(&first);
        stop(&first);
        build(db, 1);
        let held = db.begin_write().unwrap();
        let second = spawn(db);
        wait_until("the segment never queued", || queued_segment(db));
        // Dropping asks for shutdown once more, while the replacement's segment waits.
        drop(first);
        held.commit().unwrap();
        await_online(db, 1);
        assert_eq!(second.interrupted_ticks(), 0);
        assert_eq!(second.consecutive_failures(), 0);
        Some(second)
    });
}
