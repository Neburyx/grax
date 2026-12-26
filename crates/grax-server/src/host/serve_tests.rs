//! The host's runtime: what ends it, what a panic on it writes, its blocking pool and the wait for
//! unfinished work. A run of the host is made in a bounded child, as it takes the process's log.

use std::collections::HashMap;
use std::io::{self, Write};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::time::{Duration, Instant};

use grax::Database;
use grax_testkit::{TemporaryCleanupAuthority, TemporaryDatabaseTarget};

use super::open_tests::{in_module_child, input, Captured, Fixture};
use super::{logging, run_host, serve, Diagnostics, ExitClass, HostRun};
use crate::hosted::{bounded, LateCloseStatus};
use crate::lifecycle::DurableOp;
use crate::{
    shutdown_hosted, ExecutionService, HostedOptions, ReleaseStatus, ServerConfig, ShutdownStep,
};

const SECRET: &str = "SECRET_TASK_PAYLOAD";
const TEARDOWN: Duration = Duration::from_millis(500);

/// One run of the host with `serving` as its own future, over a teardown of [`TEARDOWN`].
fn run_serving(
    label: &str,
    serving: impl std::future::Future<Output = ()> + Send + 'static,
) -> (HostRun, Vec<String>) {
    let fixture = Fixture::new(label);
    std::fs::write(
        fixture.root.join("grax.toml"),
        format!(
            "config_version = 1\n[shutdown]\nruntime_teardown_ms = {}\n",
            TEARDOWN.as_millis()
        ),
    )
    .unwrap();
    let error = Captured::default();
    let mut input = input(&fixture.root, &["--config", "grax.toml"], &error);
    input.probes.serving = Some(Box::new(move |_| Box::pin(serving)));
    let run = run_host(input);
    (run, error.lines())
}

fn released(status: Option<ReleaseStatus>) -> bool {
    matches!(status, Some(ReleaseStatus::Released { .. }))
}

#[test]
fn a_parked_blocking_task_does_not_hold_the_return() {
    in_module_child(
        "serve_tests",
        "a_parked_blocking_task_does_not_hold_the_return",
        parked_blocking_task,
    );
}

fn parked_blocking_task() {
    let (release, parked) = mpsc::channel::<()>();
    let (started, has_started) = mpsc::channel();
    let finished = Arc::new(AtomicBool::new(false));
    let ended = Arc::clone(&finished);
    let left = Arc::new(Mutex::new(None));
    let leaving = Arc::clone(&left);
    let (run, lines) = run_serving("parked", async move {
        tokio::task::spawn_blocking(move || {
            let _ = started.send(());
            let _ = parked.recv_timeout(Duration::from_secs(40));
            ended.store(true, Ordering::SeqCst);
        });
        has_started
            .recv_timeout(Duration::from_secs(30))
            .expect("the task started");
        *leaving.lock().unwrap() = Some(Instant::now());
    });
    let took = left.lock().unwrap().expect("the future ran").elapsed();
    assert!(!finished.load(Ordering::SeqCst), "the task is still parked");
    drop(release);
    assert!(took >= TEARDOWN, "{took:?}");
    assert!(took < TEARDOWN + Duration::from_secs(4), "{took:?}");
    assert_eq!(run.exit_class(), ExitClass::Clean, "{lines:?}");
    assert!(released(run.close_status()), "{lines:?}");
}

#[test]
fn a_panic_in_a_task_of_the_runtime_writes_one_line_without_its_message() {
    let Some(shown) = in_module_child(
        "serve_tests",
        "a_panic_in_a_task_of_the_runtime_writes_one_line_without_its_message",
        panicking_tasks,
    ) else {
        return;
    };
    assert!(!shown.contains(SECRET), "{shown}");
    for thread in ["host", "grax-host-worker"] {
        let line = format!("event=thread_panicked thread={thread} location=serve_tests.rs:");
        assert_eq!(shown.matches(&line).count(), 1, "{shown}");
    }
}

fn panicking_tasks() {
    let (run, lines) = run_serving("task-panic", async {
        let task = tokio::spawn(async { panic!("{SECRET}") });
        let joined: Result<(), _> = task.await;
        assert!(joined.is_err());
        let blocking = tokio::task::spawn_blocking(|| panic!("{SECRET}"));
        let joined: Result<(), _> = blocking.await;
        assert!(joined.is_err());
    });
    assert_eq!(run.exit_class(), ExitClass::TaskPanicked, "{lines:?}");
}

#[test]
fn a_panic_in_the_host_s_own_future_is_quiet_and_keeps_its_location() {
    let Some(shown) = in_module_child(
        "serve_tests",
        "a_panic_in_the_host_s_own_future_is_quiet_and_keeps_its_location",
        panicking_future,
    ) else {
        return;
    };
    assert!(!shown.contains(SECRET), "{shown}");
    assert!(!shown.contains("thread_panicked"), "{shown}");
}

fn panicking_future() {
    let (run, lines) = run_serving("future-panic", async { panic!("{SECRET}") });
    assert_eq!(run.exit_class(), ExitClass::TaskPanicked, "{lines:?}");
    assert!(released(run.close_status()), "{lines:?}");
    let said = "event=failed exit=task_panicked detail=serving location=serve_tests.rs:";
    assert!(lines.iter().any(|line| line.starts_with(said)), "{lines:?}");
}

/// A hosted service over a database of its own.
struct Scratch {
    service: Arc<ExecutionService>,
    cleanup: TemporaryCleanupAuthority,
}

impl Scratch {
    fn new(label: &str, config: ServerConfig, options: HostedOptions) -> Self {
        let cleanup = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve(&format!("host-serve-{label}")).unwrap(),
        );
        let path: PathBuf = cleanup.path().unwrap().to_path_buf();
        let db = Database::create(path).unwrap();
        let service = ExecutionService::start_hosted(db, config, options).unwrap();
        Self { service, cleanup }
    }

    fn remove(self) {
        let Self { service, cleanup } = self;
        drop(service);
        let _ = cleanup.checked_cleanup();
    }
}

#[test]
fn shutdown_ends_while_every_read_slot_is_busy() {
    bounded(|| {
        const SLOTS: usize = 2;
        let config = ServerConfig {
            max_read_concurrency: SLOTS,
            ..ServerConfig::default()
        };
        let mut options = HostedOptions::default();
        options.deadlines.reader_drain = Duration::from_millis(100);
        let scratch = Scratch::new("busy", config, options);
        let service = &scratch.service;
        let report = serve::run(SLOTS, Duration::from_secs(10), async {
            let hold = service.hold_reads_until_dropped();
            for _ in 0..SLOTS {
                let reading = Arc::clone(service);
                tokio::spawn(async move {
                    let query = "MATCH (n) RETURN n".to_owned();
                    let _ = reading.execute_read(query, HashMap::new()).await;
                });
            }
            let all_busy = async {
                while hold.parked() < SLOTS {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
            };
            tokio::time::timeout(Duration::from_secs(20), all_busy)
                .await
                .expect("every slot is taken");
            let shutdown = shutdown_hosted(service, None, None);
            let outcome = tokio::time::timeout(Duration::from_secs(20), shutdown).await;
            drop(hold);
            outcome
                .expect("shutdown had a thread")
                .expect("the coordinator returned")
                .report
        })
        .ok()
        .expect("the runtime ran");
        // The reads held on past the drain, so the slots were busy while shutdown ran.
        assert_eq!(report.failed_step(), Some(ShutdownStep::DrainReaders));
        scratch.remove();
    });
}

/// The error stream of the wait, with the time of each line.
#[derive(Clone, Default)]
struct Timed(Arc<Mutex<Vec<(tokio::time::Instant, String)>>>);

impl Write for Timed {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let line = String::from_utf8_lossy(bytes).into_owned();
        self.0
            .lock()
            .unwrap()
            .push((tokio::time::Instant::now(), line));
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[test]
fn the_wait_says_so_at_intervals_and_closes_once_the_work_is_done() {
    bounded(|| {
        let scratch = Scratch::new("wait", ServerConfig::default(), HostedOptions::default());
        let service = &scratch.service;
        // Sealing admission fails this many times, in the shutdown and then in each try.
        let lifecycle = service.shutdown_coordinator().lifecycle();
        for _ in 0..300 {
            lifecycle.arm_durable_fault(DurableOp::Seal, None, true);
        }
        let written = Timed::default();
        let mut diagnostics = Diagnostics {
            stream: logging::SharedStream::new(Box::new(written.clone())),
            abandoned: false,
            required: None,
            engine: "rocksdb",
            health: None,
            watchdog: super::watchdog::Watchdog::default(),
        };
        let (status, waited) = serve::run(1, Duration::from_secs(10), async {
            let report = shutdown_hosted(service, None, None)
                .await
                .expect("the coordinator returned")
                .report;
            assert_eq!(report.durable_work_settled(), Some(false));
            tokio::time::pause();
            let begun = tokio::time::Instant::now();
            let status = serve::wait_for_late_close(service, &mut diagnostics).await;
            (status, begun.elapsed())
        })
        .ok()
        .expect("the runtime ran");

        let LateCloseStatus::Ran(closed) = status else {
            panic!("{status:?}");
        };
        assert!(released(Some(closed.release_status())), "{closed:?}");
        // One try a second, each unsettled one followed by the pause.
        let tries = waited.as_secs();
        assert!(tries > 60, "{waited:?}");
        let lines = written.0.lock().unwrap();
        assert_eq!(lines.len() as u64, (tries - 1) / 30 + 1, "{waited:?}");
        for (index, (at, line)) in lines.iter().enumerate() {
            assert_eq!(
                line,
                "engine_identity=rocksdb event=waiting detail=unfinished_work\n"
            );
            let since = *at - lines[0].0;
            let due = Duration::from_secs(30 * index as u64);
            assert!(
                since >= due && since < due + Duration::from_secs(1),
                "{since:?}"
            );
        }
        drop(lines);
        scratch.remove();
    });
}
