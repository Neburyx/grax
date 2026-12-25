//! A service that runs under writes, drains, stops and fails, each said alike on every surface, the
//! adapters being asked in process once the listeners are closed. One test, as it takes the
//! process's log.

mod support;

#[path = "cross_surface/surfaces.rs"]
mod surfaces;

use std::collections::HashMap;
use std::io::{self, Write};
use std::net::TcpStream;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{mpsc, Arc};
use std::time::{Duration, Instant};

use grax::log::{LogConfig, LogSink};
use grax::{Database, SchedulerConfig, StorageHealthState};
use grax_core::{MemoryGovernor, PropMap};
use grax_server::readiness::{Readiness, Reason};
use grax_server::{
    shutdown, ExecutionService, GrpcConfig, HostLog, HostLogWriter, HostedOptions, HttpConfig,
    Listener, ListenerOutcome, LogCloser, ServerConfig, ServiceState, ShutdownStatus,
};
use grax_storage::Database as StorageDatabase;
use grax_testkit::{TemporaryCleanupAuthority, TemporaryDatabaseTarget};

use surfaces::{Expected, Log, Walk, DRAINING, READY};

const PATIENT: Duration = Duration::from_secs(10);
/// Long enough that no held step of the shutdown gives up while it is being compared.
const HELD: Duration = Duration::from_secs(600);

/// A writer that waits in `write` until the other end is dropped.
struct Blocked(mpsc::Receiver<()>);

impl Write for Blocked {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let _ = self.0.recv();
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// A host log with a line it cannot write until the returned sender is dropped.
fn stuck_log() -> (HostLog, mpsc::Sender<()>) {
    let (release, blocked) = mpsc::channel();
    let closer = LogCloser::start().unwrap();
    let (writer, monitor) = HostLogWriter::new(Blocked(blocked));
    let governor = MemoryGovernor::new(256 << 20);
    let sink = LogSink::with_writer(&governor, LogConfig::default(), writer).unwrap();
    sink.writer().write_all(b"held").unwrap();
    (closer.attach(sink, monitor).unwrap(), release)
}

fn hosted(database: Database) -> Arc<ExecutionService> {
    let mut options = HostedOptions::default();
    options.deadlines.reader_drain = HELD;
    options.deadlines.log_join = HELD;
    ExecutionService::start_hosted(database, ServerConfig::default(), options).unwrap()
}

const SCHEDULER_STOPPED: Expected = Expected {
    readiness: Readiness::NotReady,
    reasons: &[Reason::SchedulerStopped],
    scheduler: "stopped",
    ..READY
};

/// What is left once the polls of a shut-down service have aged: nothing read of the store counts.
const fn ended(state: ServiceState, reasons: &'static [Reason]) -> Expected {
    Expected {
        reasons,
        health: StorageHealthState::Unknown,
        pressure: None,
        service: state,
        fresh: false,
        ..DRAINING
    }
}

#[tokio::test]
async fn every_surface_gives_one_answer_through_the_life_of_a_service() {
    let log = Log::take();
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("cross-surface-lifecycle").unwrap(),
    );
    let storage = StorageDatabase::create(authority.path().unwrap()).unwrap();
    let database = Database::from_storage(storage.clone(), SchedulerConfig::default()).unwrap();
    let scheduler = database.clone();
    let service = hosted(database);
    let (host_log, release_log) = stuck_log();
    assert!(service.adopt_host_log(host_log).is_ok());
    let http = Listener::bind_http(service.clone(), HttpConfig::default())
        .await
        .unwrap();
    let grpc = Listener::bind_grpc(service.clone(), GrpcConfig::default())
        .await
        .unwrap();
    let addresses = [http.bound_addr(), grpc.bound_addr()];
    for address in addresses {
        TcpStream::connect_timeout(&address, PATIENT).expect("listening");
    }
    let mut walk = Walk::new(&service, &log);

    // A live node: the answer is compared while writes go on.
    let written = Arc::new(AtomicU64::new(0));
    let stop = Arc::new(AtomicBool::new(false));
    let writer = std::thread::spawn({
        let (written, stop) = (written.clone(), stop.clone());
        move || {
            while !stop.load(Ordering::SeqCst) {
                storage.create_node(Vec::new(), PropMap::new()).unwrap();
                written.fetch_add(1, Ordering::SeqCst);
                std::thread::sleep(Duration::from_millis(1));
            }
        }
    });
    while written.load(Ordering::SeqCst) == 0 {
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    walk.not_above(READY).await;
    let compared = written.load(Ordering::SeqCst);
    let deadline = Instant::now() + PATIENT;
    while written.load(Ordering::SeqCst) == compared {
        assert!(Instant::now() < deadline, "the writes did not go on");
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    stop.store(true, Ordering::SeqCst);
    writer.join().unwrap();

    // The polls end before shutdown stops the scheduler, so it is stopped here to be seen. The
    // handle is dropped, as a hosted release needs the only one.
    scheduler.begin_shutdown();
    walk.not_above(SCHEDULER_STOPPED).await;
    drop(scheduler);

    let held = service.hold_reads_until_dropped();
    let read = tokio::spawn({
        let service = service.clone();
        async move {
            let query = "MATCH (n) RETURN count(n)".to_owned();
            drop(service.execute_read(query, HashMap::new()).await);
        }
    });
    let deadline = Instant::now() + PATIENT;
    while held.parked() == 0 {
        assert!(Instant::now() < deadline, "no read was held");
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    let begun = Instant::now();
    let ending = tokio::spawn(shutdown(service.clone()));
    walk.not_above(DRAINING).await;
    // The last poll is still fresh: none follows it.
    assert!(
        begun.elapsed() < Duration::from_secs(4),
        "{:?}",
        begun.elapsed()
    );

    drop(held);
    walk.after_draining(ended(
        ServiceState::Stopping,
        &[Reason::Stopping, Reason::StorageUnknown],
    ))
    .await;

    drop(release_log);
    let report = ending.await.unwrap().unwrap();
    assert_eq!(report.status(), ShutdownStatus::Stopped, "{report:?}");
    read.await.unwrap();
    walk.after_draining(ended(
        ServiceState::Stopped,
        &[Reason::Stopped, Reason::StorageUnknown],
    ))
    .await;

    // Both listeners have ended, and their sockets take no connection.
    let deadline = Instant::now() + PATIENT;
    assert_eq!(http.join_until(deadline).await, ListenerOutcome::Stopped);
    assert_eq!(grpc.join_until(deadline).await, ListenerOutcome::Stopped);
    for address in addresses {
        assert!(TcpStream::connect_timeout(&address, PATIENT).is_err());
    }

    // A handle kept outside refuses the release, and the lifecycle ends failed.
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("cross-surface-failed").unwrap(),
    );
    let database = Database::create(authority.path().unwrap()).unwrap();
    let outside = database.clone();
    let service = hosted(database);
    let mut walk = Walk::new(&service, &log);
    walk.not_above(READY).await;
    outside.begin_shutdown();
    walk.not_above(SCHEDULER_STOPPED).await;
    let report = shutdown(service.clone()).await.unwrap();
    assert_eq!(report.status(), ShutdownStatus::Failed, "{report:?}");
    walk.after_draining(ended(
        ServiceState::Failed,
        &[Reason::LifecycleFailed, Reason::StorageUnknown],
    ))
    .await;
    drop(outside);
}
