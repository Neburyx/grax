//! Shutting a service down while a poll of its real store is slow, stuck or failing.
#![cfg(test)]

use std::sync::{mpsc, Arc};
use std::time::{Duration, Instant};

use grax::Database;
use grax_testkit::{TemporaryCleanupAuthority, TemporaryDatabaseTarget};

use super::*;
use crate::lifecycle::{DurableOp, ShutdownReport, ShutdownStatus, ShutdownStep};
use crate::read_executor::TestHook;
use crate::writer::WriterHook;
use crate::{
    CloseDetail, ExecutionService, HostedOptions, LateCloseStatus, ReleaseStatus, ServerConfig,
};

const LIMIT: Duration = Duration::from_millis(300);

/// A service whose polls run `hook`, returned once the first poll is in it.
fn service(
    tag: &str,
    hosted: bool,
    mut hook: impl FnMut() + Send + 'static,
) -> (TemporaryCleanupAuthority, Arc<ExecutionService>) {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve(&format!("readiness-{tag}")).unwrap(),
    );
    let database = Database::create(authority.path().unwrap()).unwrap();
    let (entered, in_poll) = mpsc::channel();
    let hook = move || {
        let _ = entered.send(());
        hook();
    };
    plant_poll_hook(hook, LIMIT);
    let service = ExecutionService::start_hooked(
        database,
        ServerConfig::default(),
        TestHook::default(),
        WriterHook::default(),
        Lifecycle::new(),
        hosted.then(HostedOptions::default),
        None,
    )
    .unwrap();
    in_poll.recv_timeout(Duration::from_secs(10)).unwrap();
    (authority, service)
}

/// The hold on a stuck poll.
struct Stuck {
    release: mpsc::Sender<()>,
    ended: mpsc::Receiver<()>,
}

impl Stuck {
    /// Let the poll go and wait for its thread, which must not be in the engine when the test
    /// process exits.
    fn finish(self) {
        drop(self.release);
        let ended = self.ended.recv_timeout(Duration::from_secs(10));
        assert_eq!(ended, Err(mpsc::RecvTimeoutError::Disconnected));
    }
}

/// A hook that stays in the poll until it is finished.
fn stuck() -> (Stuck, impl FnMut() + Send + 'static) {
    let (release, held) = mpsc::channel::<()>();
    let (running, ended) = mpsc::channel::<()>();
    (Stuck { release, ended }, move || {
        let _running = &running;
        let _ = held.recv();
    })
}

fn shut_down(service: &Arc<ExecutionService>) -> ShutdownReport {
    service.shutdown();
    service.shutdown_coordinator().project_shutdown_report()
}

fn released(report: &ShutdownReport) -> bool {
    matches!(
        report.release_status(),
        Some(ReleaseStatus::Released { .. })
    )
}

#[test]
fn a_hosted_shutdown_waits_for_a_poll_that_ends_and_releases() {
    let (_authority, service) = service("ending", true, || {
        std::thread::sleep(Duration::from_millis(100))
    });

    let report = shut_down(&service);

    assert_eq!(report.status(), ShutdownStatus::Stopped, "{report:?}");
    assert!(released(&report), "{report:?}");
    let logged = service.poller().shared.logged.lock().unwrap();
    let last = logged.history.last().unwrap();
    assert!(
        last.reasons.contains(&Reason::Draining),
        "{:?}",
        logged.history
    );
}

#[test]
fn a_hosted_shutdown_with_a_stuck_poll_keeps_the_database() {
    let (stuck, hook) = stuck();
    let (_authority, service) = service("stuck-hosted", true, hook);

    let started = Instant::now();
    let report = shut_down(&service);

    assert!(started.elapsed() >= LIMIT);
    assert_eq!(report.failed_step(), Some(ShutdownStep::ReleaseBackend));
    assert_eq!(report.release_status(), Some(ReleaseStatus::NotCompleted));
    assert!(service.take_retained_database().is_some());
    stuck.finish();
}

#[test]
fn a_late_close_after_the_drain_ran_also_counts_a_stuck_poll() {
    let (stuck, hook) = stuck();
    let (_authority, service) = service("stuck-late", true, hook);
    for _ in 0..2 {
        let lifecycle = service.shutdown_coordinator().lifecycle();
        lifecycle.arm_durable_fault(DurableOp::Writer, None, true);
    }
    assert_eq!(shut_down(&service).durable_work_settled(), Some(false));

    let LateCloseStatus::Ran(late) = service.close_after_settlement() else {
        panic!("the late close did not run");
    };

    assert_eq!(late.reader_drain(), None);
    assert_eq!(late.close_detail(), Some(CloseDetail::ReadersOutstanding));
    assert!(!late.readiness_panicked());
    stuck.finish();
}

#[test]
fn an_embedded_shutdown_with_a_stuck_poll_fails_its_release() {
    let (stuck, hook) = stuck();
    let (_authority, service) = service("stuck-embedded", false, hook);

    let report = shut_down(&service);

    assert_eq!(report.failed_step(), Some(ShutdownStep::ReleaseBackend));
    assert!(service.db_cell().is_released(), "the service lets go");
    stuck.finish();
}

#[test]
fn a_panicked_poll_fails_the_release_on_every_route() {
    for hosted in [false, true] {
        let (_authority, service) = service("panicked", hosted, || panic!("a planted failure"));

        let report = shut_down(&service);

        assert_eq!(report.failed_step(), Some(ShutdownStep::ReleaseBackend));
        assert_eq!(released(&report), hosted, "{report:?}");
    }

    let (_authority, service) = service("panicked-late", true, || panic!("a planted failure"));
    for _ in 0..2 {
        let lifecycle = service.shutdown_coordinator().lifecycle();
        lifecycle.arm_durable_fault(DurableOp::Writer, None, true);
    }
    shut_down(&service);
    let LateCloseStatus::Ran(late) = service.close_after_settlement() else {
        panic!("the late close did not run");
    };
    assert!(late.readiness_panicked());
}
