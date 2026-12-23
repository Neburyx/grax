//! A logging policy installs over a writer the caller supplies, and a failed install leaves
//! neither a writer nor a reservation behind.
//!
//! The installed subscriber belongs to the whole process, so each scenario runs in a child process
//! of its own. The parent bounds it, which covers every join inside the library.

use std::io::{self, Write};
use std::process::{Command, Stdio};
use std::sync::{Arc, Mutex};
use std::thread::ThreadId;
use std::time::{Duration, Instant};

use grax::log::{
    init_tracing_explicit, init_tracing_explicit_with_writer, LogConfig, TracingConfig,
    TracingDestination, TracingFormat, TracingInitError,
};
use grax_core::resource::{MemoryGovernor, MemoryOwner};

const ENTRY: &str = "log_install_child_entrypoint";
const CASE: &str = "GRAX_LOG_INSTALL_CASE";
/// The exit code of a child whose scenario ran to its end; a run that matched no test exits 0.
const COMPLETED: i32 = 20;
const BOUND: Duration = Duration::from_secs(30);

fn run_in_child(case: &str) {
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", ENTRY, "--nocapture", "--test-threads=1"])
        .env(CASE, case)
        .stdout(Stdio::null())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + BOUND;
    loop {
        if let Some(status) = child.try_wait().unwrap() {
            assert_eq!(status.code(), Some(COMPLETED), "{case}: {status}");
            return;
        }
        if Instant::now() >= deadline {
            child.kill().unwrap();
            child.wait().unwrap();
            panic!("{case}: the child did not finish within {BOUND:?}");
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// The child: runs the scenario named in the environment. Without one it does nothing.
#[test]
fn log_install_child_entrypoint() {
    let Ok(case) = std::env::var(CASE) else {
        return;
    };
    match case.as_str() {
        "given-writer" => installs_over_a_given_writer_once(),
        "no-room" => a_refused_reservation_then_an_install(),
        "stream-form" => the_stream_form_installs(),
        other => panic!("unknown case {other}"),
    }
    std::process::exit(COMPLETED);
}

#[test]
fn a_policy_installs_over_a_given_writer_once() {
    run_in_child("given-writer");
}

#[test]
fn a_reservation_that_does_not_fit_starts_nothing() {
    run_in_child("no-room");
}

#[test]
fn the_stream_form_installs_the_same_subscriber() {
    run_in_child("stream-form");
}

/// What the writer was given and what was done with it.
#[derive(Clone, Default)]
struct Seen {
    bytes: Arc<Mutex<Vec<u8>>>,
    flushed: Arc<Mutex<bool>>,
    dropped_on: Arc<Mutex<Option<ThreadId>>>,
}

impl Seen {
    fn text(&self) -> String {
        String::from_utf8(self.bytes.lock().unwrap().clone()).unwrap()
    }

    fn flushed(&self) -> bool {
        *self.flushed.lock().unwrap()
    }

    fn dropped_on(&self) -> Option<ThreadId> {
        *self.dropped_on.lock().unwrap()
    }

    fn writer(&self) -> Writer {
        Writer(self.clone())
    }
}

struct Writer(Seen);

impl Write for Writer {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0.bytes.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        *self.0.flushed.lock().unwrap() = true;
        Ok(())
    }
}

impl Drop for Writer {
    fn drop(&mut self) {
        *self.0.dropped_on.lock().unwrap() = Some(std::thread::current().id());
    }
}

fn sizes() -> LogConfig {
    LogConfig {
        channel_capacity: 8,
        max_log_event_bytes: 1024,
    }
}

fn policy() -> TracingConfig {
    TracingConfig::new("info", TracingFormat::Json, TracingDestination::Stdout).unwrap()
}

fn installs_over_a_given_writer_once() {
    let governor = MemoryGovernor::new(1 << 20);
    let first = Seen::default();
    let sink =
        init_tracing_explicit_with_writer(&governor, sizes(), &policy(), first.writer()).unwrap();
    assert!(governor.in_use_by(MemoryOwner::Logging) > 0);

    let second = Seen::default();
    let spare = MemoryGovernor::new(1 << 20);
    let refused = init_tracing_explicit_with_writer(&spare, sizes(), &policy(), second.writer());
    assert!(matches!(refused, Err(TracingInitError::AlreadyInitialized)));
    assert!(
        second.dropped_on().is_some(),
        "the refused writer is still held"
    );
    assert_eq!(spare.in_use(), 0);

    tracing::info!("kept by the filter");
    tracing::debug!("removed by the filter");

    // The dispatch stays installed; it must not keep the writer thread alive.
    sink.shutdown();

    assert!(first.dropped_on().is_some());
    assert!(first.flushed());
    assert_eq!(governor.in_use(), 0);
    let text = first.text();
    assert_eq!(text.lines().count(), 1, "{text}");
    assert!(text.contains(r#""message":"kept by the filter""#), "{text}");
    assert_eq!(second.text(), "");

    tracing::info!("after shutdown");
    assert_eq!(first.text(), text);
}

fn a_refused_reservation_then_an_install() {
    let small = MemoryGovernor::new(1);
    let seen = Seen::default();
    let refused = init_tracing_explicit_with_writer(&small, sizes(), &policy(), seen.writer());
    assert!(matches!(refused, Err(TracingInitError::ResourceLimit(_))));
    // Dropped here and never flushed: no writer thread ever had it.
    assert_eq!(seen.dropped_on(), Some(std::thread::current().id()));
    assert!(!seen.flushed());
    assert_eq!(seen.text(), "");
    assert_eq!(small.in_use(), 0);

    // Nothing was installed, so an install with room succeeds.
    let governor = MemoryGovernor::new(1 << 20);
    let next = Seen::default();
    let sink =
        init_tracing_explicit_with_writer(&governor, sizes(), &policy(), next.writer()).unwrap();
    sink.shutdown();
}

fn the_stream_form_installs() {
    let governor = MemoryGovernor::new(1 << 20);
    let sink = init_tracing_explicit(&governor, sizes(), &policy()).unwrap();
    let seen = Seen::default();
    let spare = MemoryGovernor::new(1 << 20);
    let refused = init_tracing_explicit_with_writer(&spare, sizes(), &policy(), seen.writer());
    assert!(matches!(refused, Err(TracingInitError::AlreadyInitialized)));
    sink.shutdown();
}
