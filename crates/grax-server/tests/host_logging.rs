//! The process log of a host run: installed once the database is open and closed before it is. Each
//! run is in a bounded child, as a process takes one log.

#[path = "support/stop.rs"]
mod stop;

use std::io::{self, Write};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::time::{Duration, Instant};

use grax_server::{run_host, ExitClass, HostInput, HostRun, ReleaseStatus};
use grax_storage::Database as Storage;
use grax_testkit::{TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use stop::StopAtListening;

const CASE: &str = "GRAX_TEST_LOGGING_CASE";
const SECRET: &str = "SECRET_LOG_PAYLOAD";
const BOUND: Duration = Duration::from_secs(60);
/// The thread the log writes on.
const LOG_WRITER: &str = "grax-log-writer";

/// Run `body` once for each of `count` cases, each in a child of this test binary. `test` is the
/// calling test's name. The parent gets what each child wrote.
fn in_children(test: &str, count: usize, body: fn(usize)) -> Vec<String> {
    if let Some(case) = std::env::var_os(CASE) {
        body(case.to_str().unwrap().parse().unwrap());
        return Vec::new();
    }
    let mut wrote = Vec::new();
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
        wrote.push(shown);
    }
    wrote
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

/// How a stream fails on the identity line, for the thread that writes it.
#[derive(Clone, Copy, PartialEq)]
enum Fault {
    Write,
    Flush,
    Panic,
}

/// A stream that keeps what it is given. A line with `refuse` in it is an error.
struct Stream {
    written: Arc<Mutex<Vec<u8>>>,
    refuse: Option<&'static str>,
    log_flush: LogFlush,
    identity: Option<Fault>,
    /// The line last written was the identity.
    at_identity: bool,
}

impl Write for Stream {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if self
            .refuse
            .is_some_and(|line| String::from_utf8_lossy(bytes).contains(line))
        {
            return Err(io::Error::other(SECRET));
        }
        self.at_identity = String::from_utf8_lossy(bytes).contains("event=identity");
        if self.at_identity {
            match self.identity {
                Some(Fault::Write) => return Err(io::Error::other(SECRET)),
                Some(Fault::Panic) => panic!("{SECRET}"),
                _ => {}
            }
        }
        self.written.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        if std::thread::current().name() == Some(LOG_WRITER) {
            return (self.log_flush)();
        }
        if self.at_identity && self.identity == Some(Fault::Flush) {
            return Err(io::Error::other(SECRET));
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
        identity: None,
        at_identity: false,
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
    let stop = grax_server::HostStop::new();
    let listen = stop::ANY_PORTS;
    grax_storage::raise_open_file_limit();
    let input = HostInput::new(
        arguments.iter().chain(&listen).map(Into::into).collect(),
        Vec::new(),
        Some(fixture.directory.clone()),
        output,
        Box::new(StopAtListening {
            stream: error,
            stop: stop.clone(),
        }),
    )
    .with_stop(stop);
    let (done, result) = mpsc::channel();
    std::thread::spawn(move || done.send(run_host(input)));
    result.recv_timeout(BOUND).expect("the run did not end")
}

fn lines(written: &Mutex<Vec<u8>>) -> Vec<String> {
    let text = String::from_utf8(written.lock().unwrap().clone()).unwrap();
    assert!(!text.contains(SECRET), "{text}");
    text.lines()
        // The service's own events share the stream and arrive when its threads say.
        .filter(|line| !line.contains("readiness changed"))
        .map(|line| {
            let line = line.strip_prefix("engine_identity=rocksdb ").unwrap();
            // Past the id of the run, on a required line.
            line.strip_prefix("run_id=")
                .map_or(line, |line| &line[33..])
                .to_owned()
        })
        .collect()
}

const RELEASED: &str = "event=database_close status=released";

const FAILED_RESULT: &str =
    "event=exit exit=shutdown_step_failed result=failed_steps release=released";

fn failed_log(outcome: &str) -> String {
    format!("event=failed exit=shutdown_step_failed detail=log_close log={outcome} health=healthy")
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
                    "event=failed exit=service_refused detail=logging error=AlreadyInitialized health=unknown",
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
            assert_eq!(run.exit_class(), ExitClass::TaskPanicked);
            assert_eq!(
                lines[lines.len() - 3..],
                [
                    RELEASED,
                    "event=failed exit=task_panicked detail=log_close log=panicked health=healthy",
                    "event=exit exit=task_panicked result=failed_steps release=released",
                ]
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
                    lines[lines.len() - 3..],
                    [
                        RELEASED.to_owned(),
                        failed_log("failed"),
                        FAILED_RESULT.to_owned()
                    ]
                );
                // Said after the log was closed: not a required line.
                let text = String::from_utf8(written.lock().unwrap().clone()).unwrap();
                let last = text.lines().last().unwrap();
                assert!(!last.contains("run_id="), "{last}");
            } else {
                // The failed start says its own cause, and nothing of the log.
                assert_eq!(run.exit_class(), ExitClass::ServiceRefused);
                assert_eq!(
                    lines[3..],
                    [
                        "event=failed exit=service_refused detail=logging error=Other health=unknown",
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
                lines.last().unwrap().starts_with("event=startup_report "),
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
        let logged = lines(&written);
        assert_eq!(logged.len(), 5, "{logged:?}");
        assert_eq!(logged[0], "event=identity");
        assert!(logged[1].starts_with("event=readiness "), "{logged:?}");
        assert!(logged[2].starts_with("event=listening "), "{logged:?}");
    });
}

/// The fields of a `readiness changed` line in the JSON format.
fn readiness_fields(line: &str) -> [String; 4] {
    ["readiness", "health", "reasons", "held"].map(|name| {
        let marker = format!("\"{name}\":\"");
        let from = line.find(&marker).expect(line) + marker.len();
        line[from..].split('"').next().unwrap().to_owned()
    })
}

#[test]
fn a_run_logs_each_change_of_readiness_and_its_draining_last() {
    in_children(
        "a_run_logs_each_change_of_readiness_and_its_draining_last",
        1,
        |_| {
            let fixture = Fixture::new();
            let (output, _) = stream(None, counted().0);
            let (error, written) = stream(None, counted().0);
            let arguments = ["--set", "logging.format=json"];
            let run = run(&fixture, &arguments, output, error);
            assert_eq!(run.exit_class(), ExitClass::Clean);
            let text = String::from_utf8(written.lock().unwrap().clone()).unwrap();
            let changes: Vec<_> = text
                .lines()
                .filter(|line| line.contains("readiness changed"))
                .map(readiness_fields)
                .collect();
            // A slow first poll adds a line before these.
            assert_eq!(
                changes[changes.len().saturating_sub(2)..],
                [
                    ["ready", "healthy", "", ""],
                    ["not_ready", "healthy", "draining", ""],
                ],
                "{text}"
            );
        },
    );
}

/// The id in a required line of either format.
fn run_id(line: &str) -> String {
    let at = line.find("run_id").unwrap() + "run_id".len();
    let id: String = line[at..]
        .chars()
        .skip_while(|c| !c.is_ascii_hexdigit())
        .take_while(char::is_ascii_hexdigit)
        .collect();
    assert_eq!(id.len(), 32, "{line}");
    id
}

#[test]
fn the_identity_reaches_the_log_and_standard_error_whatever_the_filter() {
    let wrote = in_children(
        "the_identity_reaches_the_log_and_standard_error_whatever_the_filter",
        4,
        |case| {
            let (destination, format) = (["stderr", "stdout"][case / 2], case % 2);
            let fixture = Fixture::new();
            let (output, on_output) = stream(None, counted().0);
            let (error, on_error) = stream(None, counted().0);
            let format = ["compact", "json"][format];
            let arguments = [
                "--set",
                "logging.filter=off",
                "--set",
                &format!("logging.destination={destination}"),
                "--set",
                &format!("logging.format={format}"),
            ];
            let run = run(&fixture, &arguments, output, error);
            assert_eq!(run.exit_class(), ExitClass::Clean);
            let text = |written: &Mutex<Vec<u8>>| {
                String::from_utf8(written.lock().unwrap().clone()).unwrap()
            };
            let (output, error) = (text(&on_output), text(&on_error));
            let identity: Vec<_> = error
                .lines()
                .filter(|line| line.contains("run_id"))
                .filter(|line| {
                    let said = ["listening", "readiness", "startup_report"];
                    !said.iter().any(|said| line.contains(said))
                })
                .collect();
            assert_eq!(identity.len(), 1, "{error}");
            let id = run_id(identity[0]);
            let expected = if format == "json" {
                format!(r#"{{"engine_identity":"rocksdb","run_id":"{id}","event":"identity"}}"#)
            } else {
                format!("engine_identity=rocksdb run_id={id} event=identity")
            };
            assert_eq!(identity[0], expected);
            // It comes right after the line written before there was a log.
            assert_eq!(error.lines().nth(1), Some(expected.as_str()), "{error}");
            if destination == "stdout" {
                let logged: Vec<_> = output.lines().collect();
                assert_eq!(logged.len(), 5, "{output}");
                assert_eq!(logged[0], expected);
                assert!(logged[1].contains("readiness"), "{output}");
                assert!(logged[2].contains("listening"), "{output}");
            } else {
                assert_eq!(output, "");
            }
            println!("case-id={id}");
        },
    );
    if !wrote.is_empty() {
        let mut ids: Vec<_> = wrote
            .iter()
            .map(|shown| shown.split_once("case-id=").unwrap().1[..32].to_owned())
            .collect();
        ids.sort();
        ids.dedup();
        assert_eq!(ids.len(), 4, "one id for each run");
    }
}

#[test]
fn a_required_line_that_cannot_be_written_refuses_the_start() {
    in_children(
        "a_required_line_that_cannot_be_written_refuses_the_start",
        5,
        |case| {
            let fixture = Fixture::new();
            // The log's stream fails, then the error stream, then both: a panic outranks an error.
            let (output_fault, error_fault) = [
                (Some(Fault::Write), None),
                (Some(Fault::Flush), None),
                (Some(Fault::Panic), None),
                (None, Some(Fault::Write)),
                (Some(Fault::Write), Some(Fault::Panic)),
            ][case];
            let (output, on_output) = faulty(output_fault);
            let (error, on_error) = faulty(error_fault);
            let arguments = ["--set", "logging.destination=stdout"];
            let run = run(&fixture, &arguments, output, error);
            let panics = [output_fault, error_fault].contains(&Some(Fault::Panic));
            let (class, failure) = if panics {
                (
                    ExitClass::TaskPanicked,
                    "exit=task_panicked detail=startup location=host_logging.rs:",
                )
            } else {
                (
                    ExitClass::ServiceRefused,
                    "exit=service_refused detail=logging error=Other",
                )
            };
            assert_eq!(run.exit_class(), class);
            // A stream that did not fail on the identity has it and the classified failure all the
            // same. Where both failed on it, the report still reaches both.
            let working = if output_fault.is_none() {
                on_output
            } else {
                on_error
            };
            let lines = lines(&working);
            let identity = lines.iter().any(|line| line == "event=identity");
            assert_eq!(
                identity,
                output_fault.is_none() || error_fault.is_none(),
                "{lines:?}"
            );
            let report = format!("event=failed {failure}");
            assert!(
                lines.iter().any(|line| line.starts_with(&report)),
                "{lines:?}"
            );
            assert!(!lines.iter().any(|line| line.starts_with("database=")));
            fixture.assert_released();
        },
    );
}

/// A stream that fails on the identity line as `fault` says.
fn faulty(fault: Option<Fault>) -> (Box<Stream>, Arc<Mutex<Vec<u8>>>) {
    let (mut stream, written) = stream(None, counted().0);
    stream.identity = fault;
    (stream, written)
}
