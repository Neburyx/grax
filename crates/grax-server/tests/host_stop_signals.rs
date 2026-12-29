//! What SIGINT and SIGTERM do to a host run, each in a bounded child that signals itself.
#![cfg(unix)]

use std::io::{self, Write};
use std::os::unix::process::ExitStatusExt;
use std::path::PathBuf;
use std::process::{Command, ExitStatus, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use grax_server::{run_host, ExitClass, HostInput, HostStop};
use grax_storage::Database as Storage;
use grax_testkit::{TemporaryCleanupAuthority, TemporaryDatabaseTarget};

const CHILD: &str = "GRAX_TEST_SIGNAL_CHILD";
const WAIT: Duration = Duration::from_secs(10);
const SIGTERM: i32 = 15;

/// Run `body` in a bounded child of this test binary, and return how the child ended.
fn in_child(test: &str, body: fn()) -> Option<(ExitStatus, String)> {
    if std::env::var_os(CHILD).is_some() {
        body();
        return None;
    }
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", test, "--nocapture"])
        .env(CHILD, "1")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let bound = Instant::now() + Duration::from_secs(60);
    while child.try_wait().unwrap().is_none() {
        if Instant::now() >= bound {
            let _ = child.kill();
            let _ = child.wait();
            panic!("the child did not exit");
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    let output = child.wait_with_output().unwrap();
    let shown = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    Some((output.status, shown))
}

fn assert_passed(child: Option<(ExitStatus, String)>) {
    if let Some((status, shown)) = child {
        assert!(status.success(), "{shown}");
        assert!(shown.contains("1 passed"), "the test did not run: {shown}");
    }
}

struct Fixture {
    root: PathBuf,
    cleanup: TemporaryCleanupAuthority,
}

impl Fixture {
    fn new(label: &str) -> Self {
        let cleanup = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve(&format!("host-stop-{label}")).unwrap(),
        );
        let root = cleanup.path().unwrap().parent().unwrap().join("fixture");
        std::fs::create_dir_all(&root).unwrap();
        let root = root.canonicalize().unwrap();
        Self { root, cleanup }
    }

    fn input(&self, error: impl Write + Send + 'static) -> HostInput {
        grax_storage::raise_open_file_limit();
        HostInput::new(
            [
                "--set",
                "server.listen=127.0.0.1:0",
                "--set",
                "server.grpc_listen=127.0.0.1:0",
            ]
            .map(Into::into)
            .to_vec(),
            Vec::new(),
            Some(self.root.clone()),
            Box::new(io::sink()),
            Box::new(error),
        )
    }

    /// See that the run left the database free, and remove it.
    fn remove(self) {
        drop(Storage::open(self.root.join("grax.db")).expect("the path is free"));
        std::fs::remove_dir_all(&self.root).unwrap();
        self.cleanup.checked_cleanup().unwrap();
    }
}

/// An error stream that sends this process `signals` at the first line holding `at`, and notes
/// whether the handle showed each. Its writes do not assert the outcome, as the host would catch the panic.
struct SignalsAtLine {
    at: &'static str,
    signals: Vec<&'static str>,
    stop: HostStop,
    seen: Arc<Mutex<Vec<bool>>>,
    /// Everything written to it.
    text: Arc<Mutex<Vec<u8>>>,
}

impl Write for SignalsAtLine {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if String::from_utf8_lossy(bytes).contains(self.at) {
            for (sent, signal) in std::mem::take(&mut self.signals).into_iter().enumerate() {
                kill(signal);
                // The next is sent only once this one is seen, so that the two cannot merge.
                let shown = || match sent {
                    0 => self.stop.is_requested(),
                    _ => self.stop.is_repeated(),
                };
                let bound = Instant::now() + WAIT;
                while !shown() && Instant::now() < bound {
                    std::thread::sleep(Duration::from_millis(5));
                }
                self.seen.lock().unwrap().push(shown());
            }
        }
        self.text.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn kill(signal: &str) {
    let status = Command::new("kill")
        .args(["-s", signal, &std::process::id().to_string()])
        .status()
        .expect("kill runs");
    assert!(status.success(), "kill failed");
}

/// Run a host with signals, send `signals` while it holds the database, and return the handle.
fn signalled_run(signals: &[&'static str]) -> HostStop {
    let fixture = Fixture::new(&signals.join("-"));
    let stop = HostStop::new();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let error = SignalsAtLine {
        at: "protocol=grpc address=",
        signals: signals.to_vec(),
        stop: stop.clone(),
        seen: Arc::clone(&seen),
        text: Arc::default(),
    };

    let run = run_host(fixture.input(error).with_stop(stop.clone()).with_signals());

    assert_eq!(*seen.lock().unwrap(), vec![true; signals.len()]);
    assert_eq!(run.exit_class(), ExitClass::Clean);
    fixture.remove();
    stop
}

/// A signal that arrives once the database is there, and no service: the start goes no further.
fn signal_during_start() {
    let fixture = Fixture::new("during-start");
    let stop = HostStop::new();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let text = Arc::new(Mutex::new(Vec::new()));
    let error = SignalsAtLine {
        at: "database=created",
        signals: vec!["TERM"],
        stop: stop.clone(),
        seen: Arc::clone(&seen),
        text: Arc::clone(&text),
    };

    let run = run_host(fixture.input(error).with_stop(stop).with_signals());

    assert_eq!(*seen.lock().unwrap(), [true]);
    let text = String::from_utf8(text.lock().unwrap().clone()).unwrap();
    assert_eq!(run.exit_class(), ExitClass::Clean, "{text}");
    let said = |part: &str| text.lines().filter(|line| line.contains(part)).count();
    assert_eq!(said("event=stopping phase=startup"), 1, "{text}");
    assert_eq!(said("event=listening"), 0, "{text}");
    assert_eq!(said("event=shutdown_step"), 0, "{text}");
    fixture.remove();
}

#[test]
fn a_signal_during_the_start_ends_it_cleanly() {
    assert_passed(in_child(
        "a_signal_during_the_start_ends_it_cleanly",
        signal_during_start,
    ));
}

fn one_sigterm() {
    let stop = signalled_run(&["TERM"]);
    assert!(stop.is_requested());
    assert!(!stop.is_repeated());
}

fn one_sigint() {
    let stop = signalled_run(&["INT"]);
    assert!(stop.is_requested());
    assert!(!stop.is_repeated());
}

fn two_signals() {
    assert!(signalled_run(&["TERM", "INT"]).is_repeated());
}

fn sigint_twice() {
    assert!(signalled_run(&["INT", "INT"]).is_repeated());
}

#[test]
fn sigterm_requests_one_stop() {
    assert_passed(in_child("sigterm_requests_one_stop", one_sigterm));
}

#[test]
fn sigint_requests_one_stop() {
    assert_passed(in_child("sigint_requests_one_stop", one_sigint));
}

#[test]
fn a_second_signal_does_not_end_the_process() {
    assert_passed(in_child(
        "a_second_signal_does_not_end_the_process",
        two_signals,
    ));
}

#[test]
fn the_same_signal_twice_is_two_requests() {
    assert_passed(in_child(
        "the_same_signal_twice_is_two_requests",
        sigint_twice,
    ));
}

/// A run not asked to take signals: the signal ends the process. It is sent at the line of a refused
/// configuration, past where signals would have been registered, and with no database to leave behind.
fn run_without_signals() {
    let stop = HostStop::new();
    let error = SignalsAtLine {
        at: "event=failed",
        signals: vec!["TERM"],
        stop: stop.clone(),
        seen: Arc::default(),
        text: Arc::default(),
    };
    grax_storage::raise_open_file_limit();
    let input = HostInput::new(
        Vec::new(),
        Vec::new(),
        None,
        Box::new(io::sink()),
        Box::new(error),
    );
    run_host(input.with_stop(stop));
}

#[test]
fn a_run_without_signals_registers_none() {
    if let Some((status, shown)) =
        in_child("a_run_without_signals_registers_none", run_without_signals)
    {
        assert_eq!(status.signal(), Some(SIGTERM), "{shown}");
    }
}
