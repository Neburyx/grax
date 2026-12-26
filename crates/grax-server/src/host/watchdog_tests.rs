//! The watchdog in a host run. A run it ends does not return, so each is made in a child whose exit
//! number the parent reads.

use std::io::{self, Read, Write};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::Ordering;
use std::sync::{Arc, OnceLock};
use std::thread;
use std::time::{Duration, Instant};

use super::open_tests::{input, Captured, Fixture};
use super::signals::tests::LINGER_MS;
use super::{run_host, ExitClass, HostInput};
use crate::lifecycle::{DurableOp, TestGate};

const CHILD: &str = "GRAX_TEST_WATCHDOG_CHILD";
/// What a child writes once it is held.
const PARKED: &str = "watchdog-test-parked";
/// The watchdog's limit in these runs: the teardown limit they set, and its margin.
const LIMIT: Duration = Duration::from_millis(5100);
/// Longer than the limit, for a child that must not be ended.
const PAST_LIMIT: Duration = Duration::from_millis(7600);
const BOUND: Duration = Duration::from_secs(60);
const SHORT_TEARDOWN: [&str; 2] = ["--set", "shutdown.runtime_teardown_ms=100"];

fn mark() {
    let mut out = io::stdout();
    writeln!(out, "\n{PARKED}").unwrap();
    out.flush().unwrap();
}

/// An error stream that never returns from the write of the first line holding its text.
struct Parks(&'static str);

impl Write for Parks {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if String::from_utf8_lossy(bytes).contains(self.0) {
            mark();
            loop {
                thread::park();
            }
        }
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// Ends a child when it goes out of scope, so that a failed test leaves none behind.
struct Reaped(Child);

impl Drop for Reaped {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// A child of this test binary that runs `body` over `fixture`.
struct Running {
    child: Reaped,
    shown: thread::JoinHandle<String>,
    parked: std::sync::mpsc::Receiver<()>,
}

impl Running {
    fn start(test: &str) -> (Self, Fixture) {
        let fixture = Fixture::new("watchdog");
        let mut child = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                &format!("host::watchdog_tests::{test}"),
                "--nocapture",
            ])
            .env(CHILD, &fixture.root)
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .unwrap();
        let mut out = io::BufReader::new(child.stdout.take().unwrap());
        let (said, parked) = std::sync::mpsc::channel();
        let shown = thread::spawn(move || {
            let mut shown = String::new();
            let mut line = String::new();
            while io::BufRead::read_line(&mut out, &mut line).unwrap() > 0 {
                if line.trim_end() == PARKED {
                    let _ = said.send(());
                }
                shown.push_str(&line);
                line.clear();
            }
            let _ = out.read_to_string(&mut shown);
            shown
        });
        let running = Running {
            child: Reaped(child),
            shown,
            parked,
        };
        (running, fixture)
    }

    /// The exit number and what was written. A child that outlives the bound is killed.
    fn end(mut self) -> (Option<i32>, String) {
        let bound = Instant::now() + BOUND;
        while self.child.0.try_wait().unwrap().is_none() {
            assert!(Instant::now() < bound, "the child did not exit");
            thread::sleep(Duration::from_millis(10));
        }
        let status = self.child.0.wait().unwrap();
        (status.code(), self.shown.join().unwrap())
    }
}

/// The root the parent gave, in a child.
fn child_root() -> Option<PathBuf> {
    std::env::var_os(CHILD).map(PathBuf::from)
}

fn watched(root: &std::path::Path, error: &Captured, arguments: &[&str]) -> HostInput {
    let arguments = [&SHORT_TEARDOWN[..], arguments].concat();
    input(root, &arguments, error).with_exit_watchdog()
}

fn parking(input: &mut HostInput, line: &'static str) {
    input.error = Box::new(Parks(line));
}

/// A test whose run is held at a write and must be ended with `code`.
macro_rules! ends_with {
    ($name:ident, $code:expr, $line:expr, $prepare:expr) => {
        #[test]
        fn $name() {
            if let Some(root) = child_root() {
                let mut input = watched(&root, &Captured::default(), &[]);
                parking(&mut input, $line);
                let prepare: fn(&mut HostInput) = $prepare;
                prepare(&mut input);
                run_host(input);
                unreachable!("the run is held");
            }
            let (running, _fixture) = Running::start(stringify!($name));
            let parked = running.parked.recv_timeout(BOUND);
            let (code, shown) = running.end();
            assert!(parked.is_ok(), "never held: {shown}");
            assert_eq!(code, Some($code), "{shown}");
        }
    };
}

ends_with!(
    a_clean_run_held_after_the_close_ends_as_a_failed_step,
    7,
    "event=shutdown_step",
    |_| {}
);

// HTTP's setting is replaced by one that cannot be bound.
ends_with!(
    a_run_with_an_earlier_failure_keeps_its_number,
    5,
    "event=shutdown_step",
    |input| {
        let address = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let taken = format!("server.listen={}", address.local_addr().unwrap());
        *input.arguments.last_mut().unwrap() = taken.into();
        std::mem::forget(address);
    }
);

ends_with!(
    a_run_without_a_service_is_ended_at_its_close_line,
    7,
    "event=database_close",
    |input| input.probes.no_service = true
);

ends_with!(
    a_run_that_panicked_before_its_service_keeps_that_number,
    6,
    "event=database_close",
    |input| input.probes.after_construction = Some(Box::new(|_| panic!("injected")))
);

// A refused configuration: nothing was opened, and the number is told before its line.
ends_with!(
    a_run_with_no_database_is_ended_at_its_failure_line,
    2,
    "event=failed",
    |input| input.arguments.push("--unknown".into())
);

#[test]
fn a_run_that_did_not_ask_for_it_is_never_ended() {
    const NAME: &str = "a_run_that_did_not_ask_for_it_is_never_ended";
    if let Some(root) = child_root() {
        let mut input = input(&root, &SHORT_TEARDOWN, &Captured::default());
        parking(&mut input, "event=shutdown_step");
        run_host(input);
        unreachable!("the run is held");
    }
    let (mut running, _fixture) = Running::start(NAME);
    running.parked.recv_timeout(BOUND).expect("held");
    thread::sleep(2 * LIMIT);
    assert_eq!(running.child.0.try_wait().unwrap(), None);
}

/// In a child: run `body` over the fixture's root, in a run that must return.
fn returns(name: &str, body: fn(PathBuf)) {
    if let Some(root) = child_root() {
        body(root);
        return;
    }
    let (running, _fixture) = Running::start(name);
    let (code, shown) = running.end();
    assert_eq!(code, Some(0), "{shown}");
    assert!(shown.contains("1 passed"), "the test did not run: {shown}");
}

#[test]
fn a_settlement_that_outlasts_the_limit_is_not_cut_off() {
    returns(
        "a_settlement_that_outlasts_the_limit_is_not_cut_off",
        |root| {
            let error = Captured::default();
            let mut input = watched(&root, &error, &[]);
            input.probes.no_service = true;
            // Timed from the first call, so that a slow start takes nothing from the limit.
            let first = Arc::new(OnceLock::new());
            let called = Arc::clone(&first);
            input.probes.settlement = Some(Box::new(move || {
                let since = called.get_or_init(Instant::now).elapsed();
                assert!(since >= PAST_LIMIT, "injected");
            }));
            let run = run_host(input);
            assert!(first.get().expect("it was settled").elapsed() >= PAST_LIMIT);
            // A settlement that had to be repeated is a failed step.
            assert_eq!(
                run.exit_class(),
                ExitClass::ShutdownStepFailed,
                "{:?}",
                error.lines()
            );
            assert!(run.close_status().is_some());
        },
    );
}

#[test]
fn a_late_close_that_outlasts_the_limit_is_not_cut_off() {
    returns(
        "a_late_close_that_outlasts_the_limit_is_not_cut_off",
        |root| {
            let error = Captured::default();
            let mut input = watched(&root, &error, &[]);
            let gate = TestGate::new();
            let held = Arc::clone(&gate);
            input.probes.serving = Some(Box::new(move |service| {
                Box::pin(async move {
                    let lifecycle = service.shutdown_coordinator().lifecycle();
                    // Unfinished for more than the shutdown's own tries, so a late close runs.
                    for _ in 0..9 {
                        lifecycle.arm_durable_fault(DurableOp::Seal, None, true);
                    }
                    lifecycle.arm_durable_fault(DurableOp::LateRelease, Some(held), false);
                })
            }));
            let opener = thread::spawn(move || {
                gate.wait_until_arrived();
                thread::sleep(PAST_LIMIT);
                gate.open();
            });
            let run = run_host(input);
            opener.join().unwrap();
            assert!(run.late_close().is_some(), "{:?}", error.lines());
        },
    );
}

#[test]
fn a_watchdog_that_does_not_start_refuses_the_service() {
    returns(
        "a_watchdog_that_does_not_start_refuses_the_service",
        |root| {
            let error = Captured::default();
            let mut input = watched(&root, &error, &[]);
            input.probes.refused_watchdog = Some(io::ErrorKind::WouldBlock);
            let run = run_host(input);
            let lines = error.lines();
            assert_eq!(run.exit_class(), ExitClass::ServiceRefused, "{lines:?}");
            assert_eq!(run.close_status(), None);
            let said = "event=failed exit=service_refused detail=watchdog ";
            assert!(lines.iter().any(|line| line.starts_with(said)), "{lines:?}");
            assert!(!root.join("grax.db").exists());
        },
    );
}

/// Make a thread of Grax's own panic, and wait for it.
fn panic_on_a_thread() {
    let panics = thread::Builder::new()
        .name("grax-example".to_owned())
        .spawn(|| panic!("injected"))
        .unwrap();
    assert!(panics.join().is_err());
}

// The panic's class is decided after these lines, and is told ahead of them.
ends_with!(
    a_run_with_a_panic_seen_is_ended_as_task_panicked_at_its_report,
    6,
    "event=shutdown_step",
    |input| {
        input.probes.serving = Some(Box::new(|_| Box::pin(async { panic_on_a_thread() })));
    }
);

ends_with!(
    a_run_stopped_in_its_start_with_a_panic_seen_is_ended_as_task_panicked,
    6,
    "event=database_close",
    |input| {
        input.probes.no_service = true;
        input.probes.after_construction = Some(Box::new(|_| panic_on_a_thread()));
    }
);

/// The join of the signal thread outlasts the limit, before the run has decided its class.
#[test]
fn a_run_with_a_panic_seen_is_ended_as_task_panicked_at_the_signal_join() {
    const NAME: &str = "a_run_with_a_panic_seen_is_ended_as_task_panicked_at_the_signal_join";
    if let Some(root) = child_root() {
        LINGER_MS.store(BOUND.as_millis() as u64 * 2, Ordering::SeqCst);
        let mut input = watched(&root, &Captured::default(), &[]).with_signals();
        input.probes.serving = Some(Box::new(|_| Box::pin(async { panic_on_a_thread() })));
        run_host(input);
        unreachable!("the run is held");
    }
    let (running, _fixture) = Running::start(NAME);
    let (code, shown) = running.end();
    assert_eq!(code, Some(6), "{shown}");
}
