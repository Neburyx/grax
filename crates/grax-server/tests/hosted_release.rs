//! What a hosted shutdown does with the database, seen through the public interface.

use std::collections::HashMap;
use std::sync::{mpsc, Arc};
use std::time::Duration;

use grax::{Database, Value};
use grax_core::ErrorCode;
use grax_server::{
    shutdown, CloseDetail, CloseLimits, ExecutionService, FailureCause, HostedOptions,
    LateCloseStatus, ReleaseStatus, RetainedDatabase, ServerConfig, ShutdownReport, ShutdownStatus,
    ShutdownStep, StepOutcome,
};
use grax_testkit::{TemporaryCleanupAuthority, TemporaryDatabaseTarget};

fn temporary(tag: &str) -> TemporaryCleanupAuthority {
    TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve(&format!("release-{tag}"))
            .expect("reserve temporary database"),
    )
}

/// Run `scenario` on its own thread, so a shutdown that never returns fails the test instead of
/// hanging it.
fn bounded(scenario: impl FnOnce() + Send + 'static) {
    let (done_tx, done) = mpsc::channel::<()>();
    let runner = std::thread::spawn(move || {
        let _done = done_tx;
        scenario();
    });
    assert_eq!(
        done.recv_timeout(Duration::from_secs(60)),
        Err(mpsc::RecvTimeoutError::Disconnected),
        "scenario did not finish"
    );
    if let Err(payload) = runner.join() {
        std::panic::resume_unwind(payload);
    }
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("runtime")
}

fn write_and_shut_down(service: &Arc<ExecutionService>) -> ShutdownReport {
    let runtime = runtime();
    runtime
        .block_on(service.execute_write("CREATE (:L)".to_owned(), HashMap::new()))
        .expect("write");
    runtime
        .block_on(shutdown(Arc::clone(service)))
        .expect("shutdown runs")
}

fn release_outcome(report: &ShutdownReport) -> StepOutcome {
    report
        .step_outcomes()
        .iter()
        .find(|(step, _)| *step == ShutdownStep::ReleaseBackend)
        .expect("every step is listed")
        .1
}

fn count(db: &Database) -> usize {
    db.session()
        .run("MATCH (n:L) RETURN n", HashMap::<String, Value>::new())
        .expect("read")
        .rows
        .len()
}

#[test]
fn a_hosted_shutdown_closes_the_database() {
    bounded(|| {
        let cleanup = temporary("closed");
        let path = cleanup.path().expect("reserved path");
        let db = Database::create(&path).expect("create database");
        let service =
            ExecutionService::start_hosted(db, ServerConfig::default(), HostedOptions::default())
                .expect("hosted start");

        let report = write_and_shut_down(&service);

        assert_eq!(report.status(), ShutdownStatus::Stopped);
        assert_eq!(
            report.release_status(),
            Some(ReleaseStatus::Released { overran: false })
        );
        assert_eq!(service.close_after_settlement(), LateCloseStatus::NotDue);
        // With the service still alive.
        let db = Database::open(&path).expect("the database is closed");
        assert_eq!(count(&db), 1);
        drop((db, service));
        cleanup.checked_cleanup().expect("clean up");
    });
}

#[test]
fn an_embedded_service_has_nothing_to_close_late() {
    bounded(|| {
        let cleanup = temporary("embedded");
        let path = cleanup.path().expect("reserved path");
        let db = Database::create(&path).expect("create database");
        let service = ExecutionService::start(db, ServerConfig::default()).expect("embedded start");
        assert_eq!(service.close_after_settlement(), LateCloseStatus::NotDue);
        write_and_shut_down(&service);
        assert_eq!(service.close_after_settlement(), LateCloseStatus::NotDue);
        drop(service);
        cleanup.checked_cleanup().expect("clean up");
    });
}

#[test]
fn a_handle_held_outside_keeps_the_database_open() {
    bounded(|| {
        let cleanup = temporary("held");
        let path = cleanup.path().expect("reserved path");
        let db = Database::create(&path).expect("create database");
        let service = ExecutionService::start_hosted(
            db.clone(),
            ServerConfig::default(),
            HostedOptions::default(),
        )
        .expect("hosted start");

        let report = write_and_shut_down(&service);

        assert_eq!(report.status(), ShutdownStatus::Failed);
        assert_eq!(report.failed_step(), Some(ShutdownStep::ReleaseBackend));
        assert_eq!(
            release_outcome(&report),
            StepOutcome::Failed(FailureCause::Close(CloseDetail::FacadeHeld))
        );
        assert_eq!(report.release_status(), Some(ReleaseStatus::Refused));
        assert_eq!(report.durable_work_settled(), Some(true));
        assert!(!db.is_serving(), "the claim is let go");
        assert_eq!(count(&db), 1);

        // The service holds what it was given back, after the outside handle is gone too.
        drop((db, report));
        assert!(matches!(
            Database::open(&path),
            Err(error) if error.code() == ErrorCode::DatabaseBusy
        ));
        drop(service);
        drop(Database::open(&path).expect("dropping the service releases it"));
        cleanup.checked_cleanup().expect("clean up");
    });
}

#[test]
fn the_host_takes_the_kept_handle_and_closes_it() {
    bounded(|| {
        let cleanup = temporary("taken");
        let path = cleanup.path().expect("reserved path");
        let db = Database::create(&path).expect("create database");
        let service = ExecutionService::start_hosted(
            db.clone(),
            ServerConfig::default(),
            HostedOptions::default(),
        )
        .expect("hosted start");
        assert!(service.take_retained_database().is_none(), "nothing yet");
        write_and_shut_down(&service);

        let Some(RetainedDatabase::Facade(kept)) = service.take_retained_database() else {
            panic!("the facade was not kept");
        };
        assert!(service.take_retained_database().is_none(), "given once");
        drop(service);
        drop(db);
        kept.close_with(CloseLimits::default())
            .expect("the only handle closes");
        drop(Database::open(&path).expect("closed"));
        cleanup.checked_cleanup().expect("clean up");
    });
}
