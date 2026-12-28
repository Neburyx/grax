//! The line at the end of each operation. A test which reads the events runs in a bounded child, as
//! it takes the process's subscriber.

use std::fmt::{Debug, Write as _};
use std::future::Future;
use std::pin::Pin;
use std::sync::{mpsc, Arc, Mutex};
use std::task::{Context, Waker};
use std::thread;
use std::time::{Duration, Instant};

use grax::{Database, MaintenanceBusy, MaintenanceError, SchedulerConfig};
use grax_core::ErrorCode;
use grax_storage::{FaultPlan, MaintenanceCause, Observed, StorageError};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use tracing::field::{Field, Visit};
use tracing::Level;

use super::{compaction_code, failed_backup, OperationKind};
use crate::metrics::operator::RequestOutcome;
use crate::panic_hook::tests::{in_child, MARKER};
use crate::{BackupError, ExecutionService, HostedOptions, ServerConfig};

const BOUND: Duration = Duration::from_secs(20);

/// The operation events of this process, from every thread.
static EVENTS: Mutex<Vec<(Level, String)>> = Mutex::new(Vec::new());
/// The next event waits for a message here.
static HOLD: Mutex<Option<mpsc::Receiver<()>>> = Mutex::new(None);

struct Events {
    panics: bool,
}

impl tracing::Subscriber for Events {
    fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
        metadata.target() == "grax_server::operation"
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        struct Line(String);
        impl Visit for Line {
            fn record_debug(&mut self, field: &Field, value: &dyn Debug) {
                let _ = write!(self.0, "{}={value:?} ", field.name());
            }
        }
        let mut line = Line(String::new());
        event.record(&mut line);
        let said = (*event.metadata().level(), line.0.trim_end().to_owned());
        EVENTS.lock().unwrap().push(said);
        let hold = HOLD.lock().unwrap().take();
        if let Some(hold) = hold {
            let _ = hold.recv_timeout(3 * BOUND);
        }
        assert!(!self.panics, "{MARKER}");
    }
}

fn subscribe(panics: bool) {
    let events = Events { panics };
    tracing::subscriber::set_global_default(events).expect("the only subscriber");
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap()
}

/// A hosted service with a directory for its backups.
struct Hosted {
    service: Arc<ExecutionService>,
    root: std::path::PathBuf,
    _owned: OwnedTemporaryDatabase<grax_storage::Database>,
}

impl Hosted {
    fn new(tag: &str) -> Hosted {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
        let owned = OwnedTemporaryDatabase::create(&authority, |path| {
            grax_storage::Database::create_with_fault_plan_for_test(path, FaultPlan::new())
        })
        .unwrap();
        let storage = owned.handle().clone();
        let database = Database::from_storage(storage, SchedulerConfig::default()).unwrap();
        let config = ServerConfig::default();
        let service =
            ExecutionService::start_hosted(database, config, HostedOptions::default()).unwrap();
        let temporary = std::env::temp_dir().canonicalize().unwrap();
        let root = temporary.join(format!("grax-{tag}-root-{}", std::process::id()));
        std::fs::create_dir(&root).unwrap();
        service.adopt_backup_root(root.clone()).unwrap();
        Hosted {
            service,
            root,
            _owned: owned,
        }
    }

    /// What was said, once the last operation's thread has ended.
    fn said(&self) -> Vec<(Level, String)> {
        self.service.operator().join();
        std::mem::take(&mut *EVENTS.lock().unwrap())
    }
}

impl Drop for Hosted {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
        let _ = std::fs::remove_file(&self.root);
    }
}

fn line(level: Level, operation: &str, outcome: &str, code: Option<ErrorCode>) -> (Level, String) {
    let mut line = format!("operation=\"{operation}\" outcome=\"{outcome}\"");
    if let Some(code) = code {
        let _ = write!(line, " code={code:?}");
    }
    (level, line)
}

#[test]
fn only_a_failed_backup_warns() {
    use OperationKind::{Backup, Compaction};
    use RequestOutcome::{Busy, Cancelled, Failed, Refused, Succeeded};

    for counted in [Succeeded, Busy, Cancelled, Failed, Refused] {
        let failed = matches!(counted, Busy | Failed);
        assert_eq!(failed_backup(Backup, counted), failed, "{counted:?}");
        assert!(!failed_backup(Compaction, counted), "{counted:?}");
    }
}

#[test]
fn an_end_gives_the_code_of_its_error_where_it_has_one() {
    let busy = || StorageError::Busy {
        reason: String::new(),
    };
    let limit = StorageError::DeadlineExceeded.code();
    let failed = BackupError::Failed(grax::Error::Storage(busy()));
    for (end, counted, code) in [
        (
            BackupError::LimitReached,
            RequestOutcome::Failed,
            Some(limit),
        ),
        (failed, RequestOutcome::Busy, Some(busy().code())),
        (BackupError::Cancelled, RequestOutcome::Cancelled, None),
        (
            BackupError::DestinationExists,
            RequestOutcome::Refused,
            None,
        ),
    ] {
        let end = Err(end);
        assert_eq!(RequestOutcome::of_backup(&end), counted, "{end:?}");
        assert_eq!(crate::backup::code(&end), code, "{end:?}");
    }
    let storage = Err(MaintenanceError::Storage(busy()));
    assert_eq!(compaction_code(&storage), Some(busy().code()));
    let refused = Err(MaintenanceError::Busy(MaintenanceBusy {
        cause: MaintenanceCause::ReadsOpen,
        writer_age: Observed::Absent,
        oldest_read_age: Observed::Absent,
    }));
    assert_eq!(compaction_code(&refused), None);
}

fn each_end() {
    subscribe(false);
    let hosted = Hosted::new("operation-line");
    let service = &hosted.service;

    runtime().block_on(service.compact()).expect("a report");
    let compacted = line(Level::INFO, "compaction", "succeeded", None);
    assert_eq!(hosted.said(), std::slice::from_ref(&compacted));

    runtime()
        .block_on(service.backup("first"))
        .expect("a backup");
    let backed = line(Level::INFO, "backup", "succeeded", None);
    assert_eq!(hosted.said(), [backed]);

    let again = runtime().block_on(service.backup("first"));
    assert!(matches!(again, Err(BackupError::DestinationExists)));
    let refused = line(Level::INFO, "backup", "refused", None);
    assert_eq!(hosted.said(), [refused]);

    // Refused before a thread is made: nothing ran, and nothing is said.
    let invalid = runtime().block_on(service.backup(".."));
    assert!(matches!(invalid, Err(BackupError::InvalidLabel)));
    assert_eq!(hosted.said(), []);

    // A caller that stopped waiting changes nothing. The run is held until it has.
    let (arrive, arrived) = mpsc::channel();
    let (release, released) = mpsc::channel();
    *service.operator().before_run.lock().unwrap() = Some(Box::new(move || {
        arrive.send(()).unwrap();
        released.recv_timeout(BOUND).unwrap();
    }));
    let mut dropped = Box::pin(service.compact());
    let mut context = Context::from_waker(Waker::noop());
    assert!(Pin::new(&mut dropped).poll(&mut context).is_pending());
    arrived.recv_timeout(BOUND).expect("the run did not start");
    drop(dropped);
    release.send(()).unwrap();
    assert_eq!(hosted.said(), [compacted]);

    *service.operator().before_run.lock().unwrap() = Some(Box::new(|| panic!("{MARKER}")));
    runtime().block_on(service.compact()).expect_err("a panic");
    let said = hosted.said();
    assert_eq!(said.len(), 2, "{said:?}");
    assert!(said[0].1.contains("operation_panicked"), "{said:?}");
    assert_eq!(said[1], line(Level::INFO, "compaction", "failed", None));

    std::fs::remove_dir_all(&hosted.root).unwrap();
    std::fs::write(&hosted.root, b"").unwrap();
    let failed = runtime().block_on(service.backup("second"));
    let Err(BackupError::Failed(error)) = failed else {
        panic!("{failed:?}");
    };
    let warned = line(Level::WARN, "backup", "failed", Some(error.code()));
    let said = hosted.said();
    assert_eq!(said, [warned]);
    let root = hosted.root.to_str().unwrap();
    assert!(!said[0].1.contains(root), "{said:?}");

    hosted.service.shutdown();
}

/// Start `operation`, hold it until shutdown has cancelled it, and give what was said.
fn said_of_a_cancelled<T>(
    tag: &str,
    operation: impl FnOnce(Arc<ExecutionService>) -> Pin<Box<dyn Future<Output = T>>>,
) -> Vec<(Level, String)> {
    let hosted = Hosted::new(tag);
    let (arrive, arrived) = mpsc::channel();
    let (release, released) = mpsc::channel();
    *hosted.service.operator().before_run.lock().unwrap() = Some(Box::new(move || {
        arrive.send(()).unwrap();
        released.recv_timeout(BOUND).unwrap();
    }));
    let mut running = operation(Arc::clone(&hosted.service));
    let mut context = Context::from_waker(Waker::noop());
    assert!(running.as_mut().poll(&mut context).is_pending());
    arrived.recv_timeout(BOUND).expect("the run did not start");
    let service = Arc::clone(&hosted.service);
    let releaser = thread::spawn(move || {
        let until = Instant::now() + BOUND;
        while service.operator().at_shutdown().is_none() {
            assert!(Instant::now() < until, "no shutdown found the run");
            thread::sleep(Duration::from_millis(5));
        }
        release.send(()).unwrap();
    });
    hosted.service.shutdown();
    releaser.join().unwrap();
    hosted.said()
}

fn each_cancelled_end() {
    subscribe(false);
    let said = said_of_a_cancelled("cancelled-compaction", |service| {
        Box::pin(async move { service.compact().await })
    });
    let code = StorageError::Cancelled.code();
    assert_eq!(
        said,
        [line(Level::INFO, "compaction", "cancelled", Some(code))]
    );

    let said = said_of_a_cancelled("cancelled-backup", |service| {
        Box::pin(async move { service.backup("held").await })
    });
    assert_eq!(said, [line(Level::INFO, "backup", "cancelled", None)]);
}

/// A compaction on a thread of its own, so that a caller which is never answered fails the test.
fn answered(service: &Arc<ExecutionService>, what: &str) {
    let service = Arc::clone(service);
    let (answer, answered) = mpsc::channel();
    thread::spawn(move || {
        let _ = answer.send(runtime().block_on(service.compact()));
    });
    answered.recv_timeout(BOUND).expect(what).expect("a report");
}

fn blocked_line() {
    subscribe(false);
    let hosted = Hosted::new("blocked-line");
    let (release, hold) = mpsc::channel();
    *HOLD.lock().unwrap() = Some(hold);

    answered(&hosted.service, "the caller of the held line");
    answered(&hosted.service, "the next request");

    // The held line keeps its operation registered, so shutdown waits for it.
    let service = Arc::clone(&hosted.service);
    let (done, stopped) = mpsc::channel();
    thread::spawn(move || {
        service.shutdown();
        done.send(())
    });
    let early = stopped.recv_timeout(Duration::from_millis(300));
    assert_eq!(early, Err(mpsc::RecvTimeoutError::Timeout));
    release.send(()).unwrap();
    stopped.recv_timeout(BOUND).expect("shutdown returns");
    assert_eq!(hosted.said().len(), 2);
}

fn panicking_line() {
    subscribe(true);
    let hosted = Hosted::new("panicking-line");

    answered(&hosted.service, "the first");
    // Joined here, so that whatever the hook writes of it is written before the child ends.
    assert_eq!(hosted.said().len(), 1);
    answered(&hosted.service, "the next request");
    assert_eq!(hosted.said().len(), 1);
    hosted.service.shutdown();
}

macro_rules! in_a_child {
    ($name:ident, $body:ident) => {
        #[test]
        fn $name() {
            let test = concat!("operator::tests::", stringify!($name));
            if let Some(lines) = in_child(test, $body) {
                assert_eq!(lines, Vec::<String>::new());
            }
        }
    };
}

in_a_child!(each_operation_that_ran_says_how_it_ended, each_end);
in_a_child!(
    a_cancelled_operation_says_so_without_warning,
    each_cancelled_end
);
in_a_child!(a_blocked_line_holds_up_no_caller, blocked_line);
in_a_child!(a_panicking_line_harms_nothing, panicking_line);
