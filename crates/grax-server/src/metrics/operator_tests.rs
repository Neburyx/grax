//! The operation counts, after real runs of a hosted service.

use std::future::Future;
use std::pin::Pin;
use std::sync::{mpsc, Arc};
use std::task::{Context, Waker};
use std::time::{Duration, Instant};

use grax::{
    BackupReport, CancellationToken, Database, MaintenanceBusy, MaintenanceError, SchedulerConfig,
};
use grax_storage::{
    FaultPlan, MaintenanceCause, MaintenancePause, MaintenancePoint, Observed, StorageError,
};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};

use super::operator::RequestOutcome;
use super::tests::parse;
use crate::{BackupError, CompactionError, ExecutionService, HostedOptions, ServerConfig};

const BOUND: Duration = Duration::from_secs(60);

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap()
}

/// A hosted service with a directory for its backups.
struct Hosted {
    service: Arc<ExecutionService>,
    plan: FaultPlan,
    storage: grax_storage::Database,
    root: std::path::PathBuf,
    _owned: OwnedTemporaryDatabase<grax_storage::Database>,
}

impl Hosted {
    fn new(tag: &str) -> Hosted {
        let plan = FaultPlan::new();
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
        let owned = OwnedTemporaryDatabase::create(&authority, |path| {
            grax_storage::Database::create_with_fault_plan_for_test(path, plan.clone())
        })
        .unwrap();
        let storage = owned.handle().clone();
        let database = Database::from_storage(storage.clone(), SchedulerConfig::default()).unwrap();
        let service = ExecutionService::start_hosted(
            database,
            ServerConfig::default(),
            HostedOptions::default(),
        )
        .unwrap();
        let root = std::env::temp_dir()
            .canonicalize()
            .unwrap()
            .join(format!("grax-{tag}-root-{}", std::process::id()));
        std::fs::create_dir(&root).unwrap();
        Hosted {
            service,
            plan,
            storage,
            root,
            _owned: owned,
        }
    }

    fn adopt_root(&self) {
        let root = self.root.clone();
        self.service.adopt_backup_root(root).unwrap();
    }

    /// The samples of the family `name` for `operation`.
    fn samples(&self, name: &str, operation: &str) -> Vec<(String, f64)> {
        let mut text = String::new();
        self.service.operator().metrics.write(&mut text);
        parse(&text)
            .named(name)
            .into_iter()
            .filter(|sample| sample.labels["operation"] == operation)
            .map(|sample| {
                let outcome = sample.labels.get("outcome").cloned().unwrap_or_default();
                (outcome, sample.value)
            })
            .collect()
    }

    fn value(&self, name: &str, operation: &str) -> f64 {
        self.samples(name, operation)[0].1
    }

    /// The requests of `operation` that were counted, by outcome, the zeros left out.
    fn requests(&self, operation: &str) -> Vec<(String, f64)> {
        let mut requests = self.samples("store_operator_requests_total", operation);
        requests.retain(|(_, count)| *count != 0.0);
        requests
    }

    fn compact(&self) -> Result<grax::MaintenanceReport, CompactionError> {
        runtime().block_on(self.service.compact())
    }

    fn backup(&self, label: &str) -> Result<BackupReport, BackupError> {
        runtime().block_on(self.service.backup(label))
    }

    fn shut_down(&self) -> mpsc::Receiver<()> {
        let service = Arc::clone(&self.service);
        let (done_tx, done) = mpsc::channel();
        std::thread::spawn(move || {
            runtime().block_on(crate::shutdown(service)).unwrap();
            done_tx.send(())
        });
        done
    }

    /// A compaction run on the storage itself, held with the write lane until released.
    fn lane_held(&self) -> (MaintenancePause, std::thread::JoinHandle<()>) {
        let pause = self.plan.arm_maintenance_pause(MaintenancePoint::InRun);
        let storage = self.storage.clone();
        let run = std::thread::spawn(move || {
            drop(storage.maintain_with_cancel(Default::default(), &CancellationToken::new()));
        });
        assert!(pause.wait_until_paused(BOUND), "the run did not arrive");
        (pause, run)
    }
}

impl Drop for Hosted {
    fn drop(&mut self) {
        drop(std::fs::remove_dir_all(&self.root));
    }
}

fn outcomes(counted: &[(&str, u32)]) -> Vec<(String, f64)> {
    counted
        .iter()
        .map(|&(outcome, count)| (outcome.to_owned(), f64::from(count)))
        .collect()
}

fn poll_once<F: Future + ?Sized>(future: &mut Pin<Box<F>>) -> bool {
    let mut context = Context::from_waker(Waker::noop());
    future.as_mut().poll(&mut context).is_ready()
}

#[test]
fn a_run_is_in_progress_while_held_and_counted_as_succeeded() {
    let hosted = Hosted::new("operator-succeeded");
    hosted.adopt_root();
    let pause = hosted.plan.arm_maintenance_pause(MaintenancePoint::InRun);
    let service = Arc::clone(&hosted.service);
    let mut running = Box::pin(async move { service.compact().await });
    assert!(!poll_once(&mut running));
    assert!(pause.wait_until_paused(BOUND), "the run did not arrive");
    assert_eq!(
        hosted.value("store_operator_in_progress", "compaction"),
        1.0
    );
    assert_eq!(hosted.value("store_operator_in_progress", "backup"), 0.0);
    let durations = hosted.samples("store_operator_last_duration_seconds", "compaction");
    assert_eq!(durations, []);
    let hold = Duration::from_millis(50);
    std::thread::sleep(hold);
    pause.release();
    runtime().block_on(running).unwrap();
    let lasted = hosted.value("store_operator_last_duration_seconds", "compaction");
    assert!(lasted >= hold.as_secs_f64(), "{lasted}");
    hosted.backup("a").unwrap();

    for operation in ["compaction", "backup"] {
        assert_eq!(hosted.value("store_operator_in_progress", operation), 0.0);
        assert_eq!(hosted.value("store_operator_started_total", operation), 1.0);
        assert_eq!(hosted.requests(operation), outcomes(&[("succeeded", 1)]));
    }
    hosted.shut_down().recv_timeout(BOUND).unwrap();
}

#[test]
fn each_refusal_is_counted_once_and_starts_nothing() {
    let hosted = Hosted::new("operator-refused");
    assert!(matches!(hosted.backup("a"), Err(BackupError::NoBackupRoot)));
    hosted.adopt_root();
    assert!(matches!(
        hosted.backup("a/b"),
        Err(BackupError::InvalidLabel)
    ));
    std::fs::write(hosted.root.join("taken"), "kept").unwrap();
    assert!(matches!(
        hosted.backup("taken"),
        Err(BackupError::DestinationExists)
    ));
    assert_eq!(hosted.value("store_operator_started_total", "backup"), 1.0);

    let pause = hosted.plan.arm_maintenance_pause(MaintenancePoint::InRun);
    let service = Arc::clone(&hosted.service);
    let mut running = Box::pin(async move { service.compact().await });
    assert!(!poll_once(&mut running));
    assert!(pause.wait_until_paused(BOUND), "the run did not arrive");
    assert!(matches!(
        hosted.compact(),
        Err(CompactionError::AlreadyRunning)
    ));
    assert!(matches!(
        hosted.backup("b"),
        Err(BackupError::AlreadyRunning)
    ));
    pause.release();
    runtime().block_on(running).unwrap();

    hosted.shut_down().recv_timeout(BOUND).unwrap();
    assert!(matches!(
        hosted.compact(),
        Err(CompactionError::ShuttingDown)
    ));
    assert!(matches!(hosted.backup("c"), Err(BackupError::ShuttingDown)));
    assert_eq!(
        hosted.requests("compaction"),
        outcomes(&[("succeeded", 1), ("refused", 2)])
    );
    assert_eq!(hosted.requests("backup"), outcomes(&[("refused", 5)]));
    assert_eq!(hosted.value("store_operator_started_total", "backup"), 1.0);

    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("operator-unhosted").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let service = ExecutionService::start(owned.handle().clone(), ServerConfig::default()).unwrap();
    assert!(runtime().block_on(service.compact()).is_err());
    assert!(runtime().block_on(service.backup("a")).is_err());
    let mut text = String::new();
    service.operator().metrics.write(&mut text);
    let refused = parse(&text);
    let counted = refused.named("store_operator_requests_total");
    let counted: f64 = counted.iter().map(|sample| sample.value).sum();
    assert_eq!(counted, 2.0, "{text}");
}

#[test]
fn a_compaction_storage_is_already_running_and_a_cancelled_backup_are_counted() {
    let hosted = Hosted::new("operator-lane");
    hosted.adopt_root();
    let (pause, run) = hosted.lane_held();
    let refused = hosted.compact();
    assert!(
        matches!(
            &refused,
            Err(CompactionError::Refused(MaintenanceError::Busy(busy)))
                if busy.cause == MaintenanceCause::AlreadyRunning
        ),
        "{refused:?}"
    );
    assert_eq!(hosted.requests("compaction"), outcomes(&[("refused", 1)]));
    let service = Arc::clone(&hosted.service);
    let mut backing = Box::pin(async move { service.backup("a").await });
    assert!(!poll_once(&mut backing));
    let deadline = Instant::now() + BOUND;
    while hosted.storage.write_gate_waiters().foreground == 0 {
        assert!(Instant::now() < deadline, "nothing queued for the lane");
        std::thread::yield_now();
    }

    let shutdown = hosted.shut_down();
    let backed = runtime().block_on(backing);
    assert!(matches!(backed, Err(BackupError::Cancelled)), "{backed:?}");
    pause.release();
    run.join().unwrap();
    shutdown.recv_timeout(BOUND).unwrap();
    assert_eq!(hosted.requests("backup"), outcomes(&[("cancelled", 1)]));
}

#[test]
fn a_panicked_run_is_counted_as_failed_before_its_caller_is_answered() {
    let hosted = Hosted::new("operator-panicked");
    let (arrived_tx, arrived) = mpsc::channel();
    let (go, gate) = mpsc::channel::<()>();
    *hosted.service.operator().before_run.lock().unwrap() = Some(Box::new(move || {
        arrived_tx.send(()).unwrap();
        gate.recv().unwrap();
        panic!("injected operation panic");
    }));
    let service = Arc::clone(&hosted.service);
    let mut running = Box::pin(async move { service.compact().await });
    assert!(!poll_once(&mut running));
    arrived.recv_timeout(BOUND).unwrap();

    // While the counts cannot be changed, no answer may come.
    let held = hosted.service.operator().metrics.hold();
    go.send(()).unwrap();
    let deadline = Instant::now() + Duration::from_secs(2);
    while Instant::now() < deadline {
        assert!(!poll_once(&mut running), "answered before it was counted");
        std::thread::sleep(Duration::from_millis(10));
    }
    drop(held);
    let ran = runtime().block_on(running);
    assert!(matches!(ran, Err(CompactionError::Panicked)), "{ran:?}");
    assert_eq!(hosted.requests("compaction"), outcomes(&[("failed", 1)]));
    let running = hosted.value("store_operator_in_progress", "compaction");
    assert_eq!(running, 0.0);
    hosted.shut_down().recv_timeout(BOUND).unwrap();
}

/// The outcomes no run of a hosted service is brought to above, from built errors.
#[test]
fn built_errors_map_to_their_outcomes() {
    use RequestOutcome::{Busy, Cancelled, Failed, Refused};
    let busy = || StorageError::Busy {
        reason: String::new(),
    };
    let compaction = |error| RequestOutcome::of_compaction(&Err(error));
    let turned_away = |cause| {
        MaintenanceError::Busy(MaintenanceBusy {
            cause,
            writer_age: Observed::NotExamined,
            oldest_read_age: Observed::Absent,
        })
    };
    assert_eq!(compaction(turned_away(MaintenanceCause::ReadsOpen)), Busy);
    let running = turned_away(MaintenanceCause::AlreadyRunning);
    assert_eq!(compaction(running), Refused);
    assert_eq!(compaction(MaintenanceError::Storage(busy())), Busy);
    let cancelled = MaintenanceError::Storage(StorageError::Cancelled);
    assert_eq!(compaction(cancelled), Cancelled);

    let backup = |error| RequestOutcome::of_backup(&Err(error));
    assert_eq!(backup(BackupError::LimitReached), Failed);
    let refused = BackupError::Failed(grax::Error::Storage(busy()));
    assert_eq!(backup(refused), Busy);
}
