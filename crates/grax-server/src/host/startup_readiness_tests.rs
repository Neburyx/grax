//! What a run does with the first observation of its store: the line it writes, and whether it
//! binds. Each run is made in a bounded child, as it takes the process's log.

use std::io::{self, Write};
use std::net::TcpListener;
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

use grax_storage::{path_is_claimed_for_test, Database as Storage, FaultSite, FaultStatusKind};

use super::open_tests::{in_module_child, input, Captured, Fixture};
use super::readiness_panic_tests::AFTER_PANIC;
use super::{run_host, ExitClass, HostInput, HostRun, HostStop};
use crate::hosted::ReleaseStatus;
use crate::readiness::plant_poll_hook;

/// How long a test waits for something that should come at once.
const BOUND: Duration = Duration::from_secs(20);
const LINE: &str = "event=readiness ";
const LISTENING: &str = "event=listening ";

macro_rules! in_a_child {
    ($name:ident, $body:ident) => {
        #[test]
        fn $name() {
            in_module_child("startup_readiness_tests", stringify!($name), $body);
        }
    };
}

/// One run over a new database, made by `arm` into the case wanted.
fn run(fixture: &Fixture, arm: impl FnOnce(&mut HostInput)) -> (HostRun, Vec<String>) {
    let error = Captured::default();
    let mut input = input(&fixture.root, &["--set", "logging.filter=warn"], &error);
    arm(&mut input);
    let run = run_host(input);
    (run, error.lines())
}

/// Have `status` reported at `site` once the store is open.
fn inject(input: &mut HostInput, status: FaultStatusKind, site: FaultSite) {
    input.probes.before_construction = Some(Box::new(move |storage: &Storage| {
        let _ = storage.report_status_for_test(status, "injected", site);
    }));
}

/// The one readiness line, which comes before any address.
fn readiness_line(lines: &[String]) -> &str {
    let said = |line: &String| line.starts_with(LINE);
    let at = lines.iter().position(said).expect("a readiness line");
    assert_eq!(lines.iter().filter(|line| said(line)).count(), 1);
    let bound = lines.iter().position(|line| line.starts_with(LISTENING));
    assert!(bound.is_none_or(|bound| at < bound), "{lines:?}");
    &lines[at]
}

/// The health the startup report gives.
fn reported_health(lines: &[String]) -> &str {
    let report = lines
        .iter()
        .find(|line| line.starts_with("event=startup_report "))
        .expect("a startup report");
    let mut words = report.split_whitespace();
    let health = words.find_map(|word| word.strip_prefix("health="));
    health.expect("a health in the report")
}

fn failed_line(lines: &[String]) -> &str {
    let line = lines.iter().find(|line| line.starts_with("event=failed "));
    line.expect("a failure line")
}

fn listeners(lines: &[String]) -> usize {
    let bound = lines.iter().filter(|line| line.starts_with(LISTENING));
    bound.count()
}

fn released(run: &HostRun) -> bool {
    matches!(run.close_status(), Some(ReleaseStatus::Released { .. }))
}

in_a_child!(a_sound_store_is_said_ready_before_anything_is_bound, sound);

fn sound() {
    let fixture = Fixture::new("sound");
    let (run, lines) = run(&fixture, |_| {});
    assert_eq!(run.exit_class(), ExitClass::Clean, "{lines:?}");
    assert_eq!(
        readiness_line(&lines),
        "event=readiness readiness=ready health=healthy reasons=none"
    );
    assert_eq!(reported_health(&lines), "healthy", "{lines:?}");
    assert_eq!(listeners(&lines), 2, "{lines:?}");
}

/// A store found failed, in a run whose HTTP address is taken: a bind that was tried would show.
fn refused(label: &str, arm: fn(&mut HostInput)) {
    let fixture = Fixture::new(label);
    let held = TcpListener::bind("127.0.0.1:0").unwrap();
    let set = format!("server.listen={}", held.local_addr().unwrap());
    let (run, lines) = run(&fixture, |input| {
        // The last setting of the key counts.
        let last = input.arguments.len() - 1;
        input.arguments[last] = set.into();
        inject(input, FaultStatusKind::Corruption, FaultSite::Read);
        arm(input);
    });
    assert_eq!(run.exit_class(), ExitClass::StorageRefused, "{lines:?}");
    let line = readiness_line(&lines);
    assert!(
        line.contains(" readiness=not_ready health=failed "),
        "{line}"
    );
    assert!(line.contains("storage_failed"), "{line}");
    let line = failed_line(&lines);
    let failed = "event=failed exit=storage_refused detail=readiness readiness=not_ready reasons=";
    assert!(line.starts_with(failed), "{line}");
    assert!(line.ends_with(" health=failed"), "{line}");
    assert_eq!(line.matches("health=").count(), 1, "{line}");
    assert_eq!(listeners(&lines), 0, "{lines:?}");
    assert_eq!(run.http_outcome(), None);
    assert!(released(&run), "{:?} {lines:?}", run.close_status());
    drop(run);
    Storage::open(fixture.database()).expect("the database is free");
}

/// A run whose HTTP address is already taken, over a store made by `arm` into the case wanted.
fn bind_refused(label: &str, arm: fn(&mut HostInput), health: &str) {
    let fixture = Fixture::new(label);
    let held = TcpListener::bind("127.0.0.1:0").unwrap();
    let set = format!("server.listen={}", held.local_addr().unwrap());
    let (run, lines) = run(&fixture, |input| {
        let last = input.arguments.len() - 1;
        input.arguments[last] = set.into();
        arm(input);
    });
    assert_eq!(
        run.exit_class(),
        ExitClass::ListenerBindFailure,
        "{lines:?}"
    );
    let line = failed_line(&lines);
    assert!(line.ends_with(&format!(" health={health}")), "{line}");
}

in_a_child!(a_bind_failure_says_a_sound_store_is_healthy, bind_sound);

fn bind_sound() {
    bind_refused("bind-sound", |_| {}, "healthy");
}

in_a_child!(
    a_bind_failure_says_what_was_observed_of_the_store,
    bind_unwritable
);

fn bind_unwritable() {
    let unwritable = |input: &mut HostInput| {
        inject(input, FaultStatusKind::Io, FaultSite::Flush);
    };
    bind_refused("bind-unwritable", unwritable, "write_unavailable");
}

in_a_child!(a_failed_store_is_refused_with_nothing_bound, failed);

fn failed() {
    refused("failed", |_| {});
}

in_a_child!(a_failed_store_keeps_its_class_through_a_later_panic, panics);

fn panics() {
    refused("failed-panic", |input| {
        input.probes.stopping = Some(Box::new(|| panic!("injected")));
    });
}

in_a_child!(
    a_store_that_cannot_take_writes_is_served_as_not_ready,
    unwritable
);

fn unwritable() {
    let fixture = Fixture::new("unwritable");
    let (run, lines) = run(&fixture, |input| {
        inject(input, FaultStatusKind::Io, FaultSite::Flush);
    });
    let line = readiness_line(&lines);
    assert!(
        line.contains(" readiness=not_ready health=write_unavailable "),
        "{line}"
    );
    assert!(line.contains("write_unavailable"), "{line}");
    assert_eq!(reported_health(&lines), "write_unavailable", "{lines:?}");
    assert_eq!(listeners(&lines), 2, "{lines:?}");
    assert_eq!(run.exit_class(), ExitClass::Clean, "{lines:?}");
    assert!(run.shutdown_report().is_some());
}

in_a_child!(a_store_whose_reads_fail_is_served_as_not_ready, unreadable);

fn unreadable() {
    let fixture = Fixture::new("unreadable");
    let (run, lines) = run(&fixture, |input| {
        input.probes.before_construction = Some(Box::new(|storage: &Storage| {
            storage.force_read_failures_for_test(true);
        }));
    });
    let line = readiness_line(&lines);
    assert!(
        line.contains(" readiness=not_ready health=unknown "),
        "{line}"
    );
    assert!(line.contains("read_check_failing"), "{line}");
    assert_eq!(reported_health(&lines), "unknown", "{lines:?}");
    assert_eq!(listeners(&lines), 2, "{lines:?}");
    assert_eq!(run.exit_class(), ExitClass::Clean, "{lines:?}");
    assert!(run.shutdown_report().is_some());
}

/// A first poll that does not return before the returned sender is dropped.
/// The receiver gets the time each poll began.
fn hung_poll() -> (mpsc::Sender<()>, mpsc::Receiver<Instant>) {
    let (release, held) = mpsc::channel::<()>();
    let (polling, polled) = mpsc::channel();
    plant_poll_hook(
        move || {
            let _ = polling.send(Instant::now());
            let _ = held.recv_timeout(BOUND);
        },
        Duration::from_secs(10),
    );
    (release, polled)
}

/// How long after the poll began the start was past its wait and its binds, where `release` also
/// lets a held poll go. Opening and closing the database are outside it, so a slow machine does not
/// count against the wait.
fn time_the_start(
    input: &mut HostInput,
    polled: mpsc::Receiver<Instant>,
    release: Option<mpsc::Sender<()>>,
) -> mpsc::Receiver<Duration> {
    let (timed, waited) = mpsc::channel();
    input.probes.serving = Some(Box::new(move |_| {
        let poll_began = polled.recv_timeout(BOUND).expect("a poll began");
        timed.send(poll_began.elapsed()).unwrap();
        drop(release);
        Box::pin(async {})
    }));
    waited
}

/// An error stream that refuses the readiness line.
struct Refuses(Captured);

impl Write for Refuses {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if String::from_utf8_lossy(bytes).contains(LINE) {
            return Err(io::Error::other("refused"));
        }
        self.0.write(bytes)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

in_a_child!(
    a_readiness_line_that_cannot_be_written_binds_nothing,
    unwritten
);

fn unwritten() {
    let fixture = Fixture::new("unwritten");
    let error = Captured::default();
    let mut input = input(&fixture.root, &["--set", "logging.filter=warn"], &error);
    input.error = Box::new(Refuses(error.clone()));
    let run = run_host(input);
    let lines = error.lines();
    assert_eq!(run.exit_class(), ExitClass::ServiceRefused, "{lines:?}");
    assert_eq!(listeners(&lines), 0, "{lines:?}");
    assert!(released(&run), "{lines:?}");
}

in_a_child!(a_first_poll_that_hangs_is_waited_for_no_longer, hung);

fn hung() {
    let fixture = Fixture::new("hung");
    let (release, polled) = hung_poll();
    let mut timed = None;
    let began = Instant::now();
    let (run, lines) = run(&fixture, |input| {
        timed = Some(time_the_start(input, polled, Some(release)));
    });
    assert!(began.elapsed() >= Duration::from_secs(5));
    let waited = timed.unwrap().recv().expect("the start went on");
    assert!(waited < Duration::from_secs(8), "{waited:?}");
    assert_eq!(run.exit_class(), ExitClass::Clean, "{lines:?}");
    let line = readiness_line(&lines);
    assert!(
        line.contains(" readiness=not_ready health=unknown "),
        "{line}"
    );
    assert!(line.contains("storage_unknown"), "{line}");
    assert_eq!(listeners(&lines), 2, "{lines:?}");
}

in_a_child!(a_start_does_not_wait_for_a_poll_that_cannot_come, no_poll);

fn no_poll() {
    let fixture = Fixture::new("no-poll");
    let (polling, polled) = mpsc::channel();
    plant_poll_hook(
        move || {
            let _ = polling.send(Instant::now());
            panic!("injected");
        },
        Duration::from_secs(10),
    );
    let mut timed = None;
    let (run, lines) = run(&fixture, |input| {
        timed = Some(time_the_start(input, polled, None));
    });
    let waited = timed.unwrap().recv().expect("the start went on");
    assert!(waited < Duration::from_secs(4), "{waited:?}");
    let line = readiness_line(&lines);
    assert!(
        line.contains(" readiness=not_ready health=unknown "),
        "{line}"
    );
    assert_eq!(listeners(&lines), 2, "{lines:?}");
    // The run then fails for the panic, not for the start.
    assert_eq!(run.exit_class(), AFTER_PANIC, "{lines:?}");
}

in_a_child!(a_stop_ends_the_wait_and_binds_nothing, stopped);

fn stopped() {
    let fixture = Fixture::new("stopped");
    let (release, polled) = hung_poll();
    let stop = HostStop::new();
    let request = stop.clone();
    let (forward, forwarded) = mpsc::channel();
    let asking = thread::spawn(move || {
        let poll_began = polled.recv_timeout(BOUND).expect("a poll began");
        forward.send(poll_began).unwrap();
        request.request();
    });
    let mut timed = None;
    let (run, lines) = run(&fixture, |input| {
        input.stop = stop;
        timed = Some(time_the_start(input, forwarded, Some(release)));
    });
    let waited = timed.unwrap().recv().expect("the start went on");
    assert!(waited < Duration::from_secs(4), "{waited:?}");
    asking.join().unwrap();
    let line = readiness_line(&lines);
    assert!(
        line.contains(" readiness=not_ready health=unknown "),
        "{line}"
    );
    assert_eq!(run.exit_class(), ExitClass::Clean, "{lines:?}");
    assert_eq!(listeners(&lines), 0, "{lines:?}");
    assert!(released(&run));
}

/// An error stream that asks for a stop while the readiness line is written.
struct StopsAtTheLine(Captured, HostStop);

impl Write for StopsAtTheLine {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if String::from_utf8_lossy(bytes).contains(LINE) {
            self.1.request();
        }
        self.0.write(bytes)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

in_a_child!(
    a_stop_while_the_line_is_written_binds_nothing,
    stopped_at_the_line
);

fn stopped_at_the_line() {
    let fixture = Fixture::new("stopped-at-line");
    let error = Captured::default();
    let stop = HostStop::new();
    let mut input = input(&fixture.root, &["--set", "logging.filter=warn"], &error);
    input.error = Box::new(StopsAtTheLine(error.clone(), stop.clone()));
    let run = run_host(input.with_stop(stop));
    let lines = error.lines();
    assert_eq!(run.exit_class(), ExitClass::Clean, "{lines:?}");
    readiness_line(&lines);
    assert_eq!(listeners(&lines), 0, "{lines:?}");
    assert!(released(&run), "{lines:?}");
}

in_a_child!(the_readiness_line_is_one_object_in_a_json_log, json);

fn json() {
    let fixture = Fixture::new("json");
    let error = Captured::default();
    let set = [
        "--set",
        "logging.filter=warn",
        "--set",
        "logging.format=json",
    ];
    let run = run_host(input(&fixture.root, &set, &error));
    assert_eq!(run.exit_class(), ExitClass::Clean);
    let text = error.text();
    let mut said = text
        .lines()
        .filter(|line| line.contains(r#""event":"readiness""#));
    let line: serde_json::Value = serde_json::from_str(said.next().expect("a line")).unwrap();
    assert!(said.next().is_none(), "{text}");
    for (key, value) in [
        ("event", "readiness"),
        ("readiness", "ready"),
        ("health", "healthy"),
        ("reasons", "none"),
    ] {
        assert_eq!(line[key], value, "{line}");
    }
    let mut reports = text.lines().filter(|line| line.contains("startup_report"));
    let report: serde_json::Value =
        serde_json::from_str(reports.next().expect("a report")).unwrap();
    assert_eq!(report["health"], "healthy", "{report}");
}

in_a_child!(
    a_start_that_fails_with_the_readiness_threads_running_releases_the_database,
    fails_with_threads
);

fn fails_with_threads() {
    let fixture = Fixture::new("fails-with-threads");
    // The hook goes to the probe thread of the service started on this thread, and is dropped with
    // that thread.
    let (polling, polled) = mpsc::channel();
    plant_poll_hook(
        move || {
            let _ = polling.send(());
        },
        Duration::from_secs(10),
    );
    let (run, lines) = run(&fixture, |input| {
        input.probes.before_construction = Some(Box::new(|_: &Storage| {
            crate::hosted::arm_start_panic();
        }));
    });
    assert_eq!(run.exit_class(), ExitClass::TaskPanicked, "{lines:?}");
    let failed = "event=failed exit=task_panicked detail=startup location=hosted.rs:";
    assert!(
        lines.iter().any(|line| line.starts_with(failed)),
        "{lines:?}"
    );
    assert!(released(&run), "{lines:?}");
    // A hook no thread took would leave its sender held here, and one a live thread holds too.
    let gone = loop {
        match polled.recv_timeout(BOUND) {
            Ok(()) => {}
            Err(error) => break error,
        }
    };
    assert_eq!(gone, mpsc::RecvTimeoutError::Disconnected, "{lines:?}");
    drop(run);
    assert!(!path_is_claimed_for_test(&fixture.database()).unwrap());
    Storage::open(fixture.database()).expect("the database is free");
}
