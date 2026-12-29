//! Shutting a service down while a read of its store is blocked, and after one that was not.

use std::io;
use std::sync::mpsc;
use std::time::{Duration, Instant};

use grax::Database;
use grax_core::CancellationToken;
use grax_testkit::{TemporaryCleanupAuthority, TemporaryDatabaseTarget};

use super::sampler::plant_sample_hook;
use crate::lifecycle::{
    FailureCause, Lifecycle, ShutdownActionError, ShutdownFailureCause, ShutdownResult,
    ShutdownStep, StepOutcome, WorkKind,
};
use crate::readiness::plant_poll_hook;
use crate::writer::WriterHook;
use crate::{
    run_host, CloseDetail, ExecutionService, ExitClass, HostInput, HostStop, HostedOptions,
    ReleaseStatus, ServerConfig,
};

/// Long enough that two waits one after the other are told from one.
const LIMIT: Duration = Duration::from_secs(2);
const WAIT: Duration = Duration::from_secs(30);

/// The hold on a blocked read.
struct Stuck {
    entered: mpsc::Receiver<()>,
    release: mpsc::Sender<()>,
    ended: mpsc::Receiver<()>,
}

impl Stuck {
    /// Let the read go and wait for its thread to end.
    fn finish(self) {
        drop(self.release);
        let ended = self.ended.recv_timeout(WAIT);
        assert_eq!(ended, Err(mpsc::RecvTimeoutError::Disconnected));
    }
}

/// A hook that runs `asked` and then stays in the read until it is finished.
fn stuck(asked: impl Fn() + Send + 'static) -> (Stuck, impl FnMut() + Send + 'static) {
    let (entering, entered) = mpsc::channel();
    let (release, held) = mpsc::channel::<()>();
    let (running, ended) = mpsc::channel::<()>();
    let stuck = Stuck {
        entered,
        release,
        ended,
    };
    (stuck, move || {
        let _running = &running;
        let _ = entering.send(());
        asked();
        let _ = held.recv();
    })
}

fn temporary(tag: &str) -> TemporaryCleanupAuthority {
    TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap())
}

/// One shutdown with a blocked sample, and with a blocked poll too if `both`.
fn shut_down_blocked(hosted: bool, both: bool) {
    let authority = temporary("sampler-shutdown");
    let path = &authority.path().unwrap();
    let (sample, hook) = stuck(|| {});
    plant_sample_hook(hook, LIMIT);
    let mut held = vec![sample];
    if both {
        let (poll, hook) = stuck(|| {});
        plant_poll_hook(hook, LIMIT);
        held.push(poll);
    }
    let service = ExecutionService::start_hooked(
        Database::create(path).unwrap(),
        ServerConfig::default(),
        Default::default(),
        WriterHook::default(),
        Lifecycle::new(),
        hosted.then(HostedOptions::default),
    )
    .unwrap();
    for read in &held {
        read.entered.recv_timeout(WAIT).unwrap();
    }

    let started = Instant::now();
    let result = service.shutdown();
    let took = started.elapsed();
    assert!(took >= LIMIT && took < LIMIT * 7 / 4, "{took:?}");

    let report = service.shutdown_coordinator().project_shutdown_report();
    assert_eq!(report.failed_step(), Some(ShutdownStep::ReleaseBackend));
    let retained = service.take_retained_database();
    if hosted {
        assert_eq!(report.release_status(), Some(ReleaseStatus::NotCompleted));
        let kept = StepOutcome::Failed(FailureCause::Close(CloseDetail::ReadersOutstanding));
        assert!(report
            .step_outcomes()
            .contains(&(ShutdownStep::ReleaseBackend, kept)));
        assert!(retained.is_some());
    } else {
        let error = match both {
            true => "a readiness poll still holds the database",
            false => "a metrics sample still holds the database",
        };
        let ShutdownResult::Failed(failure) = result else {
            panic!("{result:?}");
        };
        let wanted = ShutdownFailureCause::Action(ShutdownActionError::new(error));
        assert_eq!(failure.cause, wanted);
        assert!(service.db_cell().is_released());
    }
    drop(retained);
    assert!(Database::open(path).is_err(), "the read holds the database");

    held.into_iter().for_each(Stuck::finish);
    // The hooks have gone; the threads' own handles go with their ends.
    assert!(service.sampler().join() && service.poller().join());
    Database::open(path).expect("the database is free");
}

#[test]
fn an_embedded_shutdown_with_a_blocked_sample_says_so_within_its_limit() {
    shut_down_blocked(false, false);
}

#[test]
fn a_hosted_shutdown_with_a_blocked_sample_keeps_the_database() {
    shut_down_blocked(true, false);
}

#[test]
fn a_blocked_sample_and_a_blocked_poll_are_waited_for_together() {
    shut_down_blocked(false, true);
    shut_down_blocked(true, true);
}

#[test]
fn a_shutdown_waits_for_a_slow_read_and_the_path_opens_at_once() {
    for hosted in [false, true] {
        let authority = temporary("sampler-reopen");
        let path = &authority.path().unwrap();
        let database = Database::create(path).unwrap();
        let (entering, entered) = mpsc::channel();
        let slow = move || {
            let _ = entering.send(());
            std::thread::sleep(Duration::from_millis(300));
        };
        plant_sample_hook(slow, WAIT);
        // A hosted service closes the database itself, so its caller keeps no handle.
        let kept = (!hosted).then(|| database.clone());
        let service = ExecutionService::start_hooked(
            database,
            ServerConfig::default(),
            Default::default(),
            WriterHook::default(),
            Lifecycle::new(),
            hosted.then(HostedOptions::default),
        )
        .unwrap();
        entered.recv_timeout(WAIT).unwrap();

        assert_eq!(service.shutdown(), ShutdownResult::Stopped);
        drop(kept);

        Database::open(path).expect("the database is free");
        drop(service);
    }
}

#[test]
fn the_wait_for_a_blocked_read_counts_from_the_close_of_admission() {
    let authority = temporary("sampler-admission");
    let (sample, hook) = stuck(|| {});
    plant_sample_hook(hook, LIMIT);
    let database = Database::create(authority.path().unwrap()).unwrap();
    let service = ExecutionService::start(database, ServerConfig::default()).unwrap();
    sample.entered.recv_timeout(WAIT).unwrap();
    // A read in flight holds the drain, which comes before the release, past the limit.
    let reader = service
        .shutdown_coordinator()
        .lifecycle()
        .register_work(WorkKind::ReadDispatch, CancellationToken::new())
        .unwrap();
    let in_flight = std::thread::spawn(move || {
        std::thread::sleep(LIMIT);
        drop(reader);
    });

    let started = Instant::now();
    service.shutdown();
    let took = started.elapsed();

    assert!(took >= LIMIT && took < LIMIT * 7 / 4, "{took:?}");
    in_flight.join().unwrap();
    sample.finish();
}

/// Run `test` of this module by itself in a child, as a host run takes the process's log.
fn alone(test: &str, body: fn()) {
    const CHILD: &str = "GRAX_METRICS_SHUTDOWN_CHILD";
    if std::env::var_os(CHILD).is_some() {
        return body();
    }
    let test = format!("metrics::shutdown_tests::{test}");
    let child = std::process::Command::new(std::env::current_exe().unwrap())
        .args([&test, "--exact"])
        .env(CHILD, "1")
        .output()
        .unwrap();
    let shown = String::from_utf8_lossy(&child.stdout);
    assert!(
        child.status.success() && shown.contains("1 passed"),
        "{shown}"
    );
}

#[test]
fn a_host_run_with_a_blocked_sample_exits_as_not_released() {
    alone(
        "a_host_run_with_a_blocked_sample_exits_as_not_released",
        || {
            let authority = temporary("sampler-host");
            let root = authority.path().unwrap().parent().unwrap().join("fixture");
            std::fs::create_dir_all(&root).unwrap();
            let stop = HostStop::new();
            let asked = stop.clone();
            let (sample, hook) = stuck(move || asked.request());
            plant_sample_hook(hook, LIMIT);
            let listen = ["server.listen", "server.grpc_listen"]
                .map(|key| ["--set".into(), format!("{key}=127.0.0.1:0").into()]);
            grax_storage::raise_open_file_limit();
            let input = HostInput::new(
                listen.concat(),
                Vec::new(),
                Some(root.clone()),
                Box::new(io::sink()),
                Box::new(io::sink()),
            );

            let mut run = run_host(input.with_stop(stop));

            assert_eq!(run.exit_class(), ExitClass::ShutdownStepFailed);
            assert_eq!(run.close_status(), Some(ReleaseStatus::NotCompleted));
            assert_eq!(run.close_detail(), Some(CloseDetail::ReadersOutstanding));
            let retained = run.take_retained_database();
            assert!(retained.is_some());
            drop((retained, run));
            sample.entered.try_recv().unwrap();
            sample.finish();
            let path = root.canonicalize().unwrap().join("grax.db");
            // The thread's handle goes with its end, which is not waited for here.
            let deadline = Instant::now() + WAIT;
            while grax_storage::Database::open(&path).is_err() {
                assert!(Instant::now() < deadline);
                std::thread::sleep(Duration::from_millis(5));
            }
            std::fs::remove_dir_all(root).unwrap();
        },
    );
}

/// The watchdog ends a process that does not end by itself once the close has returned. The wait
/// for the sample is part of the close, so its limit, the longer one here, runs out first.
#[cfg(unix)]
#[test]
fn the_exit_watchdog_starts_only_after_the_wait_for_a_blocked_sample() {
    const CHILD: &str = "GRAX_METRICS_WATCHDOG_ROOT";
    const TEST: &str =
        "metrics::shutdown_tests::the_exit_watchdog_starts_only_after_the_wait_for_a_blocked_sample";
    const JOIN: Duration = Duration::from_secs(8);
    /// What the watchdog adds to the teardown limit.
    const MARGIN: Duration = Duration::from_secs(5);
    if let Some(root) = std::env::var_os(CHILD) {
        return watched_run(root.into(), JOIN);
    }
    let authority = temporary("sampler-watchdog");
    let root = authority.path().unwrap().parent().unwrap().join("fixture");
    std::fs::create_dir_all(&root).unwrap();

    let started = Instant::now();
    let child = std::process::Command::new(std::env::current_exe().unwrap())
        .args([TEST, "--exact", "--nocapture"])
        .env(CHILD, &root)
        .output()
        .unwrap();
    let took = started.elapsed();

    let shown = String::from_utf8_lossy(&child.stdout);
    assert!(shown.contains("the run returned"), "{shown}");
    let forced = i32::from(ExitClass::ShutdownStepFailed.code());
    assert_eq!(child.status.code(), Some(forced), "{shown}");
    assert!(
        took >= JOIN + MARGIN && took < JOIN + MARGIN * 4,
        "{took:?}"
    );
    std::fs::remove_dir_all(root).unwrap();
}

/// A host run with a sample that never returns, in a process that then stays.
#[cfg(unix)]
fn watched_run(root: std::path::PathBuf, join: Duration) {
    let stop = HostStop::new();
    let asking = stop.clone();
    let (asked, was_asked) = mpsc::channel();
    let (_sample, hook) = stuck(move || {
        let _ = asked.send(Instant::now());
        asking.request();
    });
    plant_sample_hook(hook, join);
    let settings = [
        "server.listen=127.0.0.1:0",
        "server.grpc_listen=127.0.0.1:0",
        "shutdown.runtime_teardown_ms=100",
    ];
    let settings = settings.map(|setting| ["--set".into(), setting.into()]);
    grax_storage::raise_open_file_limit();
    let input = HostInput::new(
        settings.concat(),
        Vec::new(),
        Some(root),
        Box::new(io::sink()),
        Box::new(io::sink()),
    );

    let run = run_host(input.with_stop(stop).with_exit_watchdog());

    let waited = was_asked.try_recv().unwrap().elapsed();
    assert!(waited >= join && waited < join * 7 / 4, "{waited:?}");
    assert_eq!(run.close_detail(), Some(CloseDetail::ReadersOutstanding));
    println!("the run returned");
    // Not an ordinary end: only the watchdog gives the parent its code.
    std::thread::sleep(Duration::from_secs(60));
    panic!("nothing ended the process");
}
