//! A compaction quiesces the effects sink while it holds the write lane and resumes it on every
//! way out, and tells whether it is refusing new reads. Every test runs on a real database with a
//! sink that records what it is told. Platforms with anchored copy only.
#![cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android"))]
#![forbid(unsafe_code)]

use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::thread::Scope;
use std::time::{Duration, Instant};

use grax_core::{CancellationToken, LabelId, PropKeyId, PropMap, Value};
use grax_storage::{
    BackupLimits, BackupProbe, BackupStep, CommitEffects, Database, EffectsSink, FaultPlan,
    FaultStatusKind, IndexReadProduct, IndexScheduler, IndexState, MaintenanceCause,
    MaintenanceEnd, MaintenanceError, MaintenanceLimits, MaintenancePause, MaintenancePoint,
    MaintenanceReport, MaintenanceStep, SchedulerConfig, StepHook, StorageError,
};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};

/// Far above any wait these tests should take.
const WITHIN: Duration = Duration::from_secs(10);
/// A bound no run in these tests should be left to reach.
const LONG: Duration = Duration::from_secs(60);
/// The bound of a run a test cancels while it waits: above [`WITHIN`], below [`WATCHDOG`].
const QUEUED: Duration = Duration::from_secs(20);
/// How long a watched test body may take.
const WATCHDOG: Duration = Duration::from_secs(60);

type Run = Result<MaintenanceReport, MaintenanceError>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Told {
    Quiesce,
    Consume,
    Resume,
}

/// One call of the sink, with what the database showed as it was made.
#[derive(Debug, Clone, Copy)]
struct Call {
    told: Told,
    reads_held: bool,
    queued_writers: usize,
    lane_held: bool,
}

/// A write tried inside one of the sink's calls, and what it was answered.
type Tried = (Told, Result<(), StorageError>);

/// Records each call. It holds a handle of the database only to look at it, which a sink in
/// product code would not do, and gives it up before the database is closed.
#[derive(Clone, Default)]
struct Sink {
    calls: Arc<Mutex<Vec<Call>>>,
    database: Arc<Mutex<Option<Database>>>,
    /// Makes `quiesce` and `resume` each try a write on their own thread.
    writes: Arc<AtomicBool>,
    refused: Arc<Mutex<Vec<Tried>>>,
    /// Makes the next call of this kind panic.
    panics: Arc<Mutex<Option<Told>>>,
    /// Makes each call try every kind of call that asks for the lane, backing up to here.
    backup_to: Arc<Mutex<Option<PathBuf>>>,
}

impl Sink {
    fn record(&self, told: Told) {
        let database = self.database.lock().unwrap();
        let Some(database) = database.as_ref() else {
            return;
        };
        let call = Call {
            told,
            reads_held: database.reads_held_by_maintenance(),
            queued_writers: database.write_gate_waiters().foreground,
            lane_held: database.write_lane_held(),
        };
        self.calls.lock().unwrap().push(call);
    }

    fn try_write(&self, told: Told) {
        if !self.writes.load(Ordering::Relaxed) {
            return;
        }
        let database = self.database.lock().unwrap().clone().unwrap();
        let written = database.begin_write().map(drop);
        self.refused.lock().unwrap().push((told, written));
    }

    fn try_everything(&self, told: Told) {
        let Some(destination) = self.backup_to.lock().unwrap().clone() else {
            return;
        };
        let database = self.database.lock().unwrap().clone().unwrap();
        let no_wait = match database.maintain_with(within(Duration::ZERO)) {
            Err(MaintenanceError::Storage(error)) => Err(error),
            Err(MaintenanceError::Busy(busy)) => Err(StorageError::Busy {
                reason: format!("{:?}", busy.cause),
            }),
            other => panic!("maintenance with no wait: {other:?}"),
        };
        let tried = [
            database.begin_write().map(drop),
            database.create_index(LabelId(1), PropKeyId(1)).map(drop),
            database.create_index_named("a", "b").map(drop),
            database.maintain().map(drop),
            no_wait,
            database.backup(destination).map(drop),
            match database.maintain_with(within(Duration::MAX)) {
                Err(MaintenanceError::Storage(error)) => Err(error),
                Err(MaintenanceError::Busy(busy)) => Err(StorageError::Busy {
                    reason: format!("{:?}", busy.cause),
                }),
                other => panic!("maintenance with no bound: {other:?}"),
            },
        ];
        self.refused
            .lock()
            .unwrap()
            .extend(tried.map(|answer| (told, answer)));
    }

    fn panic_if_planted(&self, told: Told) {
        let planted = self.panics.lock().unwrap().take_if(|at| *at == told);
        assert!(planted.is_none(), "planted in {told:?}");
    }

    fn calls(&self) -> Vec<Call> {
        self.calls.lock().unwrap().clone()
    }

    /// The calls since the last take. Each must have been made with the write lane held: by the
    /// run for the two it makes, by the writer for a commit's effects.
    fn take(&self) -> Vec<Told> {
        let calls = std::mem::take(&mut *self.calls.lock().unwrap());
        assert!(calls.iter().all(|call| call.lane_held), "{calls:?}");
        calls.into_iter().map(|call| call.told).collect()
    }
}

impl EffectsSink for Sink {
    fn consume(&self, _effects: CommitEffects) {
        self.record(Told::Consume);
        self.panic_if_planted(Told::Consume);
        self.try_everything(Told::Consume);
    }

    fn quiesce(&self) {
        self.record(Told::Quiesce);
        self.panic_if_planted(Told::Quiesce);
        self.try_write(Told::Quiesce);
        self.try_everything(Told::Quiesce);
    }

    fn resume(&self) {
        self.record(Told::Resume);
        self.try_write(Told::Resume);
        self.try_everything(Told::Resume);
    }
}

const QUIET: [Told; 2] = [Told::Quiesce, Told::Resume];

/// Opens the in-segment gate when dropped, so a failed assertion never leaves a worker parked.
struct OpenGate<'a>(&'a Database);

impl Drop for OpenGate<'_> {
    fn drop(&mut self) {
        self.0.release_segment_gate_for_test();
    }
}

struct Fixture {
    /// Idle until a commit wakes it. Declared first, so that it goes before the database.
    scheduler: IndexScheduler,
    store: OwnedTemporaryDatabase<Database>,
    plan: FaultPlan,
    sink: Sink,
    path: PathBuf,
    /// Declared last: it removes the directory the database is in.
    _authority: TemporaryCleanupAuthority,
}

/// Runs `body` on a fresh database, with an index scheduler attached, under a watchdog that takes
/// none of the database's locks, then closes the database.
fn case(tag: &'static str, body: impl FnOnce(&Database, &FaultPlan, &Sink) + Send + 'static) {
    watched(move || {
        let mut fixture = create(tag);
        body(fixture.store.handle_mut(), &fixture.plan, &fixture.sink);
        close(fixture);
    });
}

fn stop(scheduler: IndexScheduler) {
    scheduler.begin_shutdown();
    scheduler.join().unwrap();
}

fn close(fixture: Fixture) {
    stop(fixture.scheduler);
    fixture.sink.database.lock().unwrap().take();
    fixture.store.close().unwrap();
}

/// Runs `body` under the watchdog.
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

fn create(tag: &str) -> Fixture {
    let plan = FaultPlan::new();
    let sink = Sink::default();
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
    let mut path = PathBuf::new();
    let mut store = OwnedTemporaryDatabase::create(&authority, |at| {
        path = at.to_path_buf();
        let sink = Box::new(sink.clone());
        Database::create_with_fault_plan_and_sink_for_test(at, plan.clone(), sink)
    })
    .unwrap();
    write(store.handle_mut());
    let scheduler = attach_scheduler(store.handle_mut());
    *sink.database.lock().unwrap() = Some(store.handle_mut().clone());
    Fixture {
        scheduler,
        store,
        plan,
        sink,
        path,
        _authority: authority,
    }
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

/// Commits one node.
fn write(db: &Database) {
    let props = PropMap::from([(PropKeyId(1), Value::Int(1))]);
    db.create_node(vec![LabelId(1)], props).unwrap();
}

fn within(bound: Duration) -> MaintenanceLimits {
    MaintenanceLimits {
        drain_timeout: bound,
        ..MaintenanceLimits::default()
    }
}

fn wait_until(what: &str, mut condition: impl FnMut() -> bool) {
    let watchdog = Instant::now() + WITHIN;
    while !condition() {
        assert!(Instant::now() < watchdog, "{what}");
        std::thread::sleep(Duration::from_millis(2));
    }
}

/// Starts a run and holds it at `point`.
fn hold_run<'scope>(
    scope: &'scope Scope<'scope, '_>,
    db: &'scope Database,
    plan: &FaultPlan,
    point: MaintenancePoint,
    stop: CancellationToken,
) -> (MaintenancePause, mpsc::Receiver<Run>) {
    let hold = plan.arm_maintenance_pause(point);
    let (outcome, outcome_rx) = mpsc::channel();
    scope.spawn(move || {
        let _ = outcome.send(db.maintain_with_cancel(within(LONG), &stop));
    });
    assert!(hold.wait_until_paused(WITHIN));
    (hold, outcome_rx)
}

fn finished(run: &mpsc::Receiver<Run>) -> Run {
    run.recv_timeout(WITHIN).expect("the run never ended")
}

/// Starts a writer that queues behind the run holding the lane.
fn queue_writer<'scope>(
    scope: &'scope Scope<'scope, '_>,
    db: &'scope Database,
) -> std::thread::ScopedJoinHandle<'scope, Result<u64, StorageError>> {
    let writer = scope.spawn(|| {
        let write = db.begin_write()?;
        write.create_node(vec![LabelId(2)], PropMap::new())?;
        write.commit()
    });
    wait_until("the writer never queued", || {
        db.write_gate_waiters().foreground == 1
    });
    writer
}

/// Reads are admitted again, and a later run quiesces and resumes the sink once more.
fn assert_runs_again(db: &Database, sink: &Sink) {
    assert!(!db.reads_held_by_maintenance());
    drop(db.snapshot_read().unwrap());
    db.maintain_with(within(LONG)).unwrap();
    assert_eq!(sink.take(), QUIET);
}

fn assert_refused(result: Run, cause: MaintenanceCause) {
    match result {
        Err(MaintenanceError::Busy(busy)) => assert_eq!(busy.cause, cause),
        other => panic!("expected {cause:?}, got {other:?}"),
    }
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
fn the_sink_is_quiet_while_the_run_holds_the_lane_and_gets_a_queued_commit_after() {
    case("sink-order", |db, plan, sink| {
        std::thread::scope(|scope| {
            let token = CancellationToken::new();
            let (in_run, run) = hold_run(scope, db, plan, MaintenancePoint::InRun, token);
            let writer = queue_writer(scope, db);
            assert_eq!(sink.calls().len(), 1);
            in_run.release();
            finished(&run).unwrap();
            writer.join().unwrap().unwrap();
        });
        let calls = sink.calls();
        let told: Vec<_> = calls.iter().map(|call| call.told).collect();
        assert_eq!(told, [Told::Quiesce, Told::Resume, Told::Consume]);
        // Quiesced before reads closed, and resumed after they reopened with the lane still held.
        assert!(!calls[0].reads_held);
        assert!(!calls[1].reads_held);
        assert_eq!(calls[1].queued_writers, 1);
    });
}

#[test]
fn a_run_that_ends_normally_or_refuses_under_the_lane_resumes_the_sink() {
    case("sink-under-lane", |db, plan, sink| {
        db.maintain().unwrap();
        assert_eq!(sink.take(), QUIET);
        assert_runs_again(db, sink);

        let snapshot = db.snapshot_read().unwrap();
        let short = within(Duration::from_millis(100));
        assert_refused(db.maintain_with(short), MaintenanceCause::ReadsOpen);
        drop(snapshot);
        assert_eq!(sink.take(), QUIET);
        assert_runs_again(db, sink);

        std::thread::scope(|scope| {
            let token = CancellationToken::new();
            let stop = token.clone();
            let (lane_held, run) = hold_run(scope, db, plan, MaintenancePoint::LaneHeld, stop);
            token.cancel();
            lane_held.release();
            assert_cancelled(finished(&run));
        });
        assert_eq!(sink.take(), QUIET);
        assert_runs_again(db, sink);

        std::thread::scope(|scope| {
            let token = CancellationToken::new();
            let stop = token.clone();
            let (between, run) = hold_run(scope, db, plan, MaintenancePoint::BetweenSteps, stop);
            token.cancel();
            between.release();
            let report = finished(&run).unwrap();
            assert!(
                matches!(report.end, MaintenanceEnd::Stopped { .. }),
                "{report:?}"
            );
        });
        assert_eq!(sink.take(), QUIET);
        assert_runs_again(db, sink);
    });
}

#[test]
fn a_run_refused_before_it_holds_the_lane_tells_the_sink_nothing() {
    case("sink-before-lane", |db, _, sink| {
        let token = CancellationToken::new();
        token.cancel();
        assert_cancelled(db.maintain_with_cancel(within(LONG), &token));

        let held = db.begin_write().unwrap();
        let short = within(Duration::from_millis(100));
        assert_refused(
            db.maintain_with(short),
            MaintenanceCause::WriterOutlivedBound,
        );
        let token = CancellationToken::new();
        std::thread::scope(|scope| {
            let run = scope.spawn(|| db.maintain_with_cancel(within(QUEUED), &token));
            wait_until("the run never queued for the lane", || {
                db.write_gate_waiters().foreground == 1
            });
            token.cancel();
            assert_cancelled(run.join().unwrap());
        });
        held.rollback();
        assert_eq!(sink.take(), []);

        // A scheduler tick held in its segment outlives the bound.
        db.arm_segment_gate_for_test();
        let open_gate = OpenGate(db);
        db.create_index(LabelId(1), PropKeyId(1)).unwrap();
        wait_until("no segment reached the gate", || {
            db.segment_gate_arrivals_for_test() > 0
        });
        sink.take();
        assert_refused(
            db.maintain_with(short),
            MaintenanceCause::SchedulerOutlivedBound,
        );
        assert_eq!(sink.take(), []);
        drop(open_gate);
        // The released tick commits in its own time, so only the calls of the run are compared.
        db.maintain_with(within(LONG)).unwrap();
        let mut told = sink.take();
        assert!(told.windows(2).any(|pair| pair == QUIET), "{told:?}");
        told.retain(|told| *told != Told::Consume);
        assert_eq!(told, QUIET);
    });
}

#[test]
fn after_a_failed_step_the_sink_is_resumed_and_no_later_commit_reaches_it() {
    case("sink-failed-step", |db, plan, sink| {
        plan.arm_maintenance_step_failure(
            MaintenanceStep::Flush,
            0,
            FaultStatusKind::Io,
            "IO error: planted",
        );
        std::thread::scope(|scope| {
            let token = CancellationToken::new();
            let (in_run, run) = hold_run(scope, db, plan, MaintenancePoint::InRun, token);
            let writer = queue_writer(scope, db);
            in_run.release();
            assert!(matches!(finished(&run), Err(MaintenanceError::Storage(_))));
            let refused = writer.join().unwrap();
            assert!(
                matches!(refused, Err(StorageError::WriteRefused { .. })),
                "{refused:?}"
            );
        });
        assert!(db.begin_write().is_err());
        assert_eq!(sink.take(), QUIET);
        assert!(!db.reads_held_by_maintenance());
    });
}

#[test]
fn a_run_that_panics_resumes_the_sink() {
    case("sink-panic", |db, plan, sink| {
        db.on_next_read_drain_for_test(|| panic!("planted after the drain"));
        std::thread::scope(|scope| {
            let run = scope.spawn(|| db.maintain_with(within(LONG)));
            assert!(run.join().is_err());
        });
        assert_eq!(sink.take(), QUIET);
        assert_runs_again(db, sink);

        plan.arm_maintenance_step_panic(MaintenanceStep::Flush);
        std::thread::scope(|scope| {
            let run = scope.spawn(|| db.maintain_with(within(LONG)));
            assert!(run.join().is_err());
        });
        assert_eq!(sink.take(), QUIET);
        assert_runs_again(db, sink);
    });
}

#[test]
fn a_sealed_run_resumes_the_sink_and_a_queued_commit_is_delivered() {
    case("sink-sealed", |db, plan, sink| {
        std::thread::scope(|scope| {
            let token = CancellationToken::new();
            let (in_run, run) = hold_run(scope, db, plan, MaintenancePoint::InRun, token);
            let writer = queue_writer(scope, db);
            db.seal_for_shutdown();
            in_run.release();
            finished(&run).unwrap();
            writer.join().unwrap().unwrap();
        });
        let calls = sink.calls();
        assert!(calls[1].reads_held, "the seal did not keep reads closed");
        assert_eq!(sink.take(), [Told::Quiesce, Told::Resume, Told::Consume]);
        assert!(db.reads_held_by_maintenance());

        assert_cancelled(db.maintain_with(within(LONG)));
        assert_eq!(sink.take(), []);
        assert!(db.reads_held_by_maintenance());
    });
}

#[test]
fn a_seal_alone_holds_no_reads_and_a_run_after_it_tells_the_sink_nothing() {
    case("sink-seal-alone", |db, _, sink| {
        db.seal_for_shutdown();
        assert!(!db.reads_held_by_maintenance());
        drop(db.snapshot_read().unwrap());
        assert_cancelled(db.maintain_with(within(LONG)));
        assert_eq!(sink.take(), []);
        assert!(!db.reads_held_by_maintenance());
    });
}

#[test]
fn a_run_sealed_before_it_closes_reads_resumes_the_sink_and_leaves_reads_admitted() {
    case("sink-seal-before-close", |db, plan, sink| {
        std::thread::scope(|scope| {
            let token = CancellationToken::new();
            let (lane_held, run) = hold_run(scope, db, plan, MaintenancePoint::LaneHeld, token);
            db.seal_for_shutdown();
            lane_held.release();
            assert_cancelled(finished(&run));
        });
        assert_eq!(sink.take(), QUIET);
        assert!(!db.reads_held_by_maintenance());
        drop(db.snapshot_read().unwrap());
    });
}

#[test]
fn reads_are_held_exactly_while_new_reads_are_refused() {
    case("sink-observation", |db, plan, _| {
        assert!(!db.reads_held_by_maintenance());
        for (point, held) in [
            (MaintenancePoint::LaneHeld, false),
            (MaintenancePoint::ReadsClosed, true),
            (MaintenancePoint::InRun, true),
            (MaintenancePoint::AfterLaneRelease, false),
        ] {
            std::thread::scope(|scope| {
                let token = CancellationToken::new();
                let (hold, run) = hold_run(scope, db, plan, point, token);
                assert_eq!(db.reads_held_by_maintenance(), held, "{point:?}");
                assert_eq!(db.snapshot_read().is_err(), held, "{point:?}");
                hold.release();
                finished(&run).unwrap();
            });
            assert!(!db.reads_held_by_maintenance());
        }
    });
}

#[test]
fn a_backup_neither_quiesces_nor_resumes_and_its_commits_are_delivered() {
    case("sink-backup", |db, _, sink| {
        let name = format!("grax-sink-backup-{}", std::process::id());
        let root = std::env::temp_dir().join(name);
        std::fs::create_dir(&root).unwrap();
        // A backup refuses a destination reached through a link, as the temporary directory is on
        // some systems.
        let destination = root.canonicalize().unwrap().join("backup");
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
            let limits = BackupLimits::default();
            let run = scope.spawn(move || db.backup_probed(&destination, limits, &mut probe));
            reached_rx
                .recv_timeout(WITHIN)
                .expect("the backup never released the lane");
            write(db);
            assert!(!db.reads_held_by_maintenance());
            let _ = go.send(());
            run.join().unwrap().unwrap();
        });
        assert_eq!(sink.take(), [Told::Consume]);
        std::fs::remove_dir_all(&root).unwrap();
    });
}

#[test]
fn a_write_from_quiesce_or_resume_is_refused_and_the_run_completes() {
    case("sink-reentry", |db, _, sink| {
        let before = db.commit_seq().unwrap();
        sink.writes.store(true, Ordering::Relaxed);
        db.maintain().unwrap();
        sink.writes.store(false, Ordering::Relaxed);
        let refused = std::mem::take(&mut *sink.refused.lock().unwrap());
        assert!(
            matches!(
                refused.as_slice(),
                [
                    (Told::Quiesce, Err(StorageError::InvalidArgument { .. })),
                    (Told::Resume, Err(StorageError::InvalidArgument { .. })),
                ]
            ),
            "{refused:?}"
        );
        assert_eq!(db.commit_seq().unwrap(), before);
        assert_eq!(sink.take(), QUIET);
        // The bar ends with the call, on the thread that ran it.
        write(db);
        assert_eq!(sink.take(), [Told::Consume]);
    });
}

#[test]
fn a_panic_in_quiesce_leaves_its_thread_free_to_write() {
    case("sink-reentry-panic", |db, _, sink| {
        *sink.panics.lock().unwrap() = Some(Told::Quiesce);
        let run = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| db.maintain()));
        assert!(run.is_err());
        assert_eq!(sink.take(), [Told::Quiesce]);
        write(db);
        assert_eq!(sink.take(), [Told::Consume]);
    });
}

#[test]
fn a_call_from_consume_is_refused_and_the_commit_that_called_it_stands() {
    watched(|| {
        let mut fixture = create("sink-reentry-consume");
        let db = fixture.store.handle_mut().clone();
        let destination = fixture.path.with_file_name("sink-reentry-backup");
        let wakes = db.post_commit_wake_count();
        let before = db.commit_seq().unwrap();

        *fixture.sink.backup_to.lock().unwrap() = Some(destination.clone());
        let write_txn = db.begin_write().unwrap();
        let node = write_txn
            .create_node(vec![LabelId(2)], PropMap::new())
            .unwrap();
        let seq = write_txn.commit().unwrap();
        fixture.sink.backup_to.lock().unwrap().take();

        let refused = std::mem::take(&mut *fixture.sink.refused.lock().unwrap());
        assert_eq!(refused.len(), 7);
        for (_, answer) in &refused {
            assert!(
                matches!(answer, Err(StorageError::InvalidArgument { .. })),
                "{refused:?}"
            );
        }
        assert_eq!(seq, before + 1);
        assert_eq!(db.commit_seq().unwrap(), seq);
        assert_eq!(db.post_commit_wake_count(), wakes);
        assert!(!destination.exists());
        assert!(!db.scheduler_paused());
        assert!(!db.reads_held_by_maintenance());
        // No compaction began, so the sink was told of this commit and nothing else.
        assert_eq!(fixture.sink.take(), [Told::Consume]);
        write(&db);
        assert_eq!(fixture.sink.take(), [Told::Consume]);
        db.maintain().unwrap();
        assert_eq!(fixture.sink.take(), QUIET);

        let path = fixture.path.clone();
        let last = db.commit_seq().unwrap();
        drop(db);
        let Fixture {
            scheduler,
            store,
            sink,
            _authority,
            ..
        } = fixture;
        stop(scheduler);
        sink.database.lock().unwrap().take();
        // Dropped, not closed through the fixture, which would remove the directory.
        drop(store);
        let reopened = Database::open(&path).unwrap();
        assert_eq!(reopened.commit_seq().unwrap(), last);
        assert!(reopened.node(node).unwrap().is_some());
    });
}

#[test]
fn a_panic_in_consume_leaves_its_thread_free_to_write() {
    case("sink-reentry-consume-panic", |db, _, sink| {
        let before = db.commit_seq().unwrap();
        *sink.panics.lock().unwrap() = Some(Told::Consume);
        let commit = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| write(db)));
        assert!(commit.is_err());
        write(db);
        assert_eq!(db.commit_seq().unwrap(), before + 2);
        assert_eq!(sink.take(), [Told::Consume, Told::Consume]);
    });
}

#[test]
fn from_quiesce_and_resume_a_compaction_is_refused_as_already_running() {
    case("sink-reentry-run", |db, _, sink| {
        let temporary = std::env::temp_dir().canonicalize().unwrap();
        let destination = temporary.join("grax-sink-reentry-never-made");
        *sink.backup_to.lock().unwrap() = Some(destination.clone());
        db.maintain().unwrap();
        sink.backup_to.lock().unwrap().take();
        let refused = std::mem::take(&mut *sink.refused.lock().unwrap());
        assert_eq!(refused.len(), 14);
        for told in refused.chunks(7) {
            // In the order they are tried: the compactions are the fourth, fifth and seventh.
            for (at, (_, answer)) in told.iter().enumerate() {
                let as_expected = match at {
                    3 | 4 | 6 => matches!(answer, Err(StorageError::Busy { .. })),
                    _ => matches!(answer, Err(StorageError::InvalidArgument { .. })),
                };
                assert!(as_expected, "{at}: {told:?}");
            }
        }
        assert_eq!(sink.take(), QUIET);
    });
}

fn online(db: &Database, label: LabelId) -> bool {
    let read = db.snapshot_read().unwrap();
    let Some((index, generation)) = read.index_definition(label.0, PropKeyId(1).0).unwrap() else {
        return false;
    };
    read.index_catalog(index.get(), generation.get())
        .unwrap()
        .is_some_and(|row| row.state == IndexState::Online)
}

/// The scheduler commits from inside its own tick, which a compaction and a backup wait out before
/// they ask for the lane: asked from there, they would wait for their own caller.
#[test]
fn during_a_schedulers_own_commit_a_compaction_and_a_backup_are_refused_at_once() {
    case("sink-reentry-segment", |db, _, sink| {
        let temporary = std::env::temp_dir().canonicalize().unwrap();
        let destination = temporary.join("grax-sink-reentry-segment-never-made");
        db.arm_segment_gate_for_test();
        let open_gate = OpenGate(db);
        db.create_index(LabelId(1), PropKeyId(1)).unwrap();
        wait_until("no segment reached the gate", || {
            db.segment_gate_arrivals_for_test() > 0
        });
        // Set with the segment held, so that the next commit told of is the scheduler's.
        *sink.backup_to.lock().unwrap() = Some(destination.clone());
        drop(open_gate);
        wait_until(
            "the calls from the scheduler's commit never returned",
            || sink.refused.lock().unwrap().len() >= 7,
        );
        wait_until("the index never came online", || online(db, LabelId(1)));
        sink.backup_to.lock().unwrap().take();
        let refused = std::mem::take(&mut *sink.refused.lock().unwrap());
        for (_, answer) in &refused {
            assert!(
                matches!(answer, Err(StorageError::InvalidArgument { .. })),
                "{refused:?}"
            );
        }
        assert!(!destination.exists());
        assert!(!db.scheduler_paused());
    });
}
