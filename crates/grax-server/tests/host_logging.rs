//! The process log of a host run: installed once the database is open and closed before it is. Each
//! run is in a bounded child, as a process takes one log.

use std::io::{self, Write};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::time::{Duration, Instant};

use grax_server::{run_host, ExitClass, HostInput, HostRun, ReleaseStatus};
use grax_storage::Database as Storage;
use grax_testkit::{TemporaryCleanupAuthority, TemporaryDatabaseTarget};

const CASE: &str = "GRAX_TEST_LOGGING_CASE";
const SECRET: &str = "SECRET_LOG_PAYLOAD";
const BOUND: Duration = Duration::from_secs(60);
/// The thread the log writes on.
const LOG_WRITER: &str = "grax-log-writer";

/// Run `body` once for each of `count` cases, each in a child of this test binary. `test` is the
/// calling test's name.
fn in_children(test: &str, count: usize, body: fn(usize)) {
    if let Some(case) = std::env::var_os(CASE) {
        return body(case.to_str().unwrap().parse().unwrap());
    }
    for case in 0..count {
        let mut child = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", test, "--nocapture"])
            .env(CASE, case.to_string())
            .env("RUST_BACKTRACE", "0")
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let bound = Instant::now() + BOUND;
        while child.try_wait().unwrap().is_none() {
            if Instant::now() >= bound {
                let _ = child.kill();
                let _ = child.wait();
                panic!("the child of case {case} did not exit");
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        let output = child.wait_with_output().unwrap();
        let shown = format!(
            "{}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(output.status.success(), "case {case}: {shown}");
        assert!(shown.contains("1 passed"), "the test did not run: {shown}");
        assert!(!shown.contains(SECRET), "case {case}: {shown}");
        // Not even the place of a panic on the log's thread is said.
        assert!(!shown.contains(LOG_WRITER), "case {case}: {shown}");
    }
}

/// A directory of the child's own for its database.
struct Fixture {
    directory: std::path::PathBuf,
    cleanup: TemporaryCleanupAuthority,
}

impl Fixture {
    fn new() -> Self {
        let cleanup = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("host-logging").unwrap(),
        );
        let directory = cleanup.path().unwrap().parent().unwrap().join("fixture");
        std::fs::create_dir_all(&directory).unwrap();
        Self { directory, cleanup }
    }

    fn assert_released(&self) {
        drop(Storage::open(self.directory.join("grax.db")).unwrap());
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.directory);
        let _ = self.cleanup.checked_cleanup();
    }
}

/// What the flush of the log writer's thread does.
type LogFlush = Box<dyn FnMut() -> io::Result<()> + Send>;

/// A stream that keeps what it is given. A line with `refuse` in it is an error.
struct Stream {
    written: Arc<Mutex<Vec<u8>>>,
    refuse: Option<&'static str>,
    log_flush: LogFlush,
}

impl Write for Stream {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if self
            .refuse
            .is_some_and(|line| String::from_utf8_lossy(bytes).contains(line))
        {
            return Err(io::Error::other(SECRET));
        }
        self.written.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        if std::thread::current().name() == Some(LOG_WRITER) {
            return (self.log_flush)();
        }
        Ok(())
    }
}

fn stream(refuse: Option<&'static str>, log_flush: LogFlush) -> (Box<Stream>, Arc<Mutex<Vec<u8>>>) {
    let written = Arc::new(Mutex::new(Vec::new()));
    let stream = Stream {
        written: written.clone(),
        refuse,
        log_flush,
    };
    (Box::new(stream), written)
}

/// The flushes of the log writer, counted.
fn counted() -> (LogFlush, Arc<AtomicUsize>) {
    let count = Arc::new(AtomicUsize::new(0));
    let seen = count.clone();
    let flush = move || {
        seen.fetch_add(1, Ordering::SeqCst);
        Ok(())
    };
    (Box::new(flush), count)
}

/// A run that does not return fails the test instead of hanging it.
fn run(fixture: &Fixture, arguments: &[&str], output: Box<Stream>, error: Box<Stream>) -> HostRun {
    let input = HostInput::new(
        arguments.iter().map(Into::into).collect(),
        Vec::new(),
        Some(fixture.directory.clone()),
        output,
        error,
    );
    let (done, result) = mpsc::channel();
    std::thread::spawn(move || done.send(run_host(input)));
    result.recv_timeout(BOUND).expect("the run did not end")
}

fn lines(written: &Mutex<Vec<u8>>) -> Vec<String> {
    let text = String::from_utf8(written.lock().unwrap().clone()).unwrap();
    assert!(!text.contains(SECRET), "{text}");
    text.lines()
        .map(|line| {
            line.strip_prefix("engine_identity=rocksdb ")
                .unwrap()
                .to_owned()
        })
        .collect()
}

const RELEASED: &str = "event=database_close status=released";

fn failed_log(outcome: &str) -> String {
    format!("event=failed exit=shutdown_step_failed detail=log_close log={outcome}")
}

/// A run over streams of which only the error stream's log flush is special.
fn run_with_log_flush(
    fixture: &Fixture,
    arguments: &[&str],
    log_flush: LogFlush,
) -> (HostRun, Vec<String>) {
    let (output, _) = stream(None, counted().0);
    let (error, written) = stream(None, log_flush);
    let run = run(fixture, arguments, output, error);
    let lines = lines(&written);
    (run, lines)
}

#[test]
fn a_subscriber_already_installed_refuses_the_service() {
    in_children(
        "a_subscriber_already_installed_refuses_the_service",
        1,
        |_| {
            tracing::subscriber::set_global_default(tracing::subscriber::NoSubscriber::default())
                .unwrap();
            let fixture = Fixture::new();
            let (run, lines) = run_with_log_flush(&fixture, &[], counted().0);
            assert_eq!(run.exit_class(), ExitClass::ServiceRefused);
            assert_eq!(
                lines,
                [
                    "event=starting",
                    "event=failed exit=service_refused detail=logging error=AlreadyInitialized",
                    RELEASED,
                ]
            );
            fixture.assert_released();
        },
    );
}

#[test]
fn a_log_writer_that_panics_writes_nothing_and_fails_the_run() {
    in_children(
        "a_log_writer_that_panics_writes_nothing_and_fails_the_run",
        1,
        |_| {
            static EARLIER: AtomicUsize = AtomicUsize::new(0);
            std::panic::set_hook(Box::new(|_| {
                EARLIER.fetch_add(1, Ordering::SeqCst);
            }));
            let fixture = Fixture::new();
            let (run, lines) = run_with_log_flush(&fixture, &[], Box::new(|| panic!("{SECRET}")));
            assert_eq!(run.exit_class(), ExitClass::ShutdownStepFailed);
            assert_eq!(
                lines[lines.len() - 2..],
                [RELEASED.to_owned(), failed_log("panicked")]
            );
            assert_eq!(EARLIER.load(Ordering::SeqCst), 0);
            fixture.assert_released();
        },
    );
}

#[test]
fn a_log_writer_that_errors_fails_a_successful_run_and_keeps_a_failed_class() {
    in_children(
        "a_log_writer_that_errors_fails_a_successful_run_and_keeps_a_failed_class",
        2,
        |case| {
            let fixture = Fixture::new();
            let (output, _) = stream(None, counted().0);
            let refuse = (case == 1).then_some("event=setting");
            let (error, written) = stream(refuse, Box::new(|| Err(io::Error::other(SECRET))));
            let run = run(&fixture, &[], output, error);
            let lines = lines(&written);
            if case == 0 {
                assert_eq!(run.exit_class(), ExitClass::ShutdownStepFailed);
                assert_eq!(
                    lines[lines.len() - 2..],
                    [RELEASED.to_owned(), failed_log("failed")]
                );
            } else {
                // The failed start says its own cause, and nothing of the log.
                assert_eq!(run.exit_class(), ExitClass::ServiceRefused);
                assert_eq!(
                    lines[2..],
                    [
                        "event=failed exit=service_refused detail=logging error=Other",
                        RELEASED,
                    ]
                );
            }
            fixture.assert_released();
        },
    );
}

#[test]
fn a_blocked_log_writer_times_out_and_the_run_returns() {
    in_children(
        "a_blocked_log_writer_times_out_and_the_run_returns",
        1,
        |_| {
            let fixture = Fixture::new();
            let (release, released) = mpsc::channel::<()>();
            // It blocks inside the stream until the run is over, or at most the bound.
            let blocked = move || {
                let _ = released.recv_timeout(BOUND);
                Ok(())
            };
            let started = Instant::now();
            let (run, lines) = run_with_log_flush(
                &fixture,
                &["--set", "shutdown.log_join_ms=200"],
                Box::new(blocked),
            );
            assert!(started.elapsed() < BOUND / 2, "{:?}", started.elapsed());
            assert_eq!(run.exit_class(), ExitClass::ShutdownStepFailed);
            assert_eq!(
                run.close_status(),
                Some(ReleaseStatus::Released { overran: false })
            );
            // The writer is still inside the stream: the lines after the close are dropped.
            assert!(
                lines.last().unwrap().starts_with("event=configuration "),
                "{lines:?}"
            );
            fixture.assert_released();
            release.send(()).unwrap();
        },
    );
}

#[test]
fn a_log_to_standard_output_uses_the_output_stream() {
    in_children("a_log_to_standard_output_uses_the_output_stream", 1, |_| {
        let fixture = Fixture::new();
        let (output_flush, on_output) = counted();
        let (error_flush, on_error) = counted();
        let (output, written) = stream(None, output_flush);
        let (error, _) = stream(None, error_flush);
        let arguments = ["--set", "logging.destination=stdout"];
        let run = run(&fixture, &arguments, output, error);
        assert_eq!(run.exit_class(), ExitClass::Clean);
        assert_eq!(on_output.load(Ordering::SeqCst), 1);
        assert_eq!(on_error.load(Ordering::SeqCst), 0);
        assert!(written.lock().unwrap().is_empty());
    });
}
