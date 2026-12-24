//! The host's release of its database, with its two hooks: what a settlement that unwinds leads to,
//! and what the close is given.

use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use grax_storage::{path_is_claimed_for_test, CloseLimits, Database as Storage};
use grax_testkit::{TemporaryCleanupAuthority, TemporaryDatabaseTarget};

use super::{configure, open, run_host, ExitClass, HostInput, HostRun};
use crate::{CloseDetail, ReleaseStatus};

const CHILD: &str = "GRAX_TEST_HOST_CHILD";
const SECRET: &str = "SECRET_SETTLEMENT_PAYLOAD";
const BOUND: Duration = Duration::from_secs(30);

struct Fixture {
    root: PathBuf,
    cleanup: TemporaryCleanupAuthority,
}

impl Fixture {
    fn new(label: &str) -> Self {
        let cleanup = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve(&format!("host-release-{label}")).unwrap(),
        );
        let root = cleanup.path().unwrap().parent().unwrap().join("fixture");
        std::fs::create_dir_all(&root).unwrap();
        let root = root.canonicalize().unwrap();
        Self { root, cleanup }
    }

    fn database(&self) -> PathBuf {
        self.root.join("grax.db")
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
        let _ = self.cleanup.checked_cleanup();
    }
}

#[derive(Clone, Default)]
struct Captured(Arc<Mutex<Vec<u8>>>);

impl Write for Captured {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl Captured {
    /// The lines written so far, without the prefix they all carry.
    fn lines(&self) -> Vec<String> {
        String::from_utf8(self.0.lock().unwrap().clone())
            .unwrap()
            .lines()
            .map(|line| {
                line.strip_prefix("engine_identity=rocksdb ")
                    .unwrap_or_else(|| panic!("unprefixed line: {line}"))
                    .to_owned()
            })
            .collect()
    }
}

fn input(directory: &Path, arguments: &[&str], error: &Captured) -> HostInput {
    HostInput::new(
        arguments.iter().map(Into::into).collect(),
        Vec::new(),
        Some(directory.to_path_buf()),
        Box::new(io::sink()),
        Box::new(error.clone()),
    )
}

/// Run `body` in a bounded child of this test binary, as a contained panic goes through the process
/// panic hook. `test` is the calling test's name in this module.
fn in_child(test: &str, body: fn()) {
    if std::env::var_os(CHILD).is_some() {
        return body();
    }
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            &format!("host::open_tests::{test}"),
            "--nocapture",
        ])
        .env(CHILD, "1")
        .env("RUST_BACKTRACE", "0")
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
        thread::sleep(Duration::from_millis(10));
    }
    let output = child.wait_with_output().unwrap();
    let shown = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(output.status.success(), "{shown}");
    assert!(shown.contains("1 passed"), "the test did not run: {shown}");
    assert!(!shown.contains(SECRET), "{shown}");
}

/// Lets the held settlement through, also when an assertion fails.
struct Release(Arc<AtomicBool>);

impl Drop for Release {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

fn unconfirmed_settlement() {
    let fixture = Fixture::new("unconfirmed");
    let error = Captured::default();
    let released = Arc::new(AtomicBool::new(false));
    let attempts = Arc::new(Mutex::new(Vec::new()));
    let mut input = input(&fixture.root, &[], &error);
    let (held, seen) = (released.clone(), attempts.clone());
    input.probes.settlement = Some(Box::new(move || {
        seen.lock().unwrap().push(Instant::now());
        if !held.load(Ordering::SeqCst) {
            panic!("{SECRET}");
        }
    }));
    let guard = Release(released);
    let (done, result) = mpsc::channel::<HostRun>();
    thread::spawn(move || done.send(run_host(input)));

    let deadline = Instant::now() + BOUND;
    while attempts.lock().unwrap().len() < 3 {
        assert!(Instant::now() < deadline, "no third attempt");
        thread::sleep(Duration::from_millis(10));
    }
    assert!(result.try_recv().is_err(), "returned while unconfirmed");
    assert!(path_is_claimed_for_test(&fixture.database()).unwrap());
    let lines = error.lines();
    let notices = lines
        .iter()
        .filter(|line| *line == "event=settlement state=unconfirmed")
        .count();
    assert_eq!(notices, 1, "{lines:?}");
    assert!(
        !lines
            .iter()
            .any(|line| line.starts_with("event=database_close")),
        "{lines:?}"
    );
    for pair in attempts.lock().unwrap().windows(2) {
        let apart = pair[1] - pair[0];
        assert!(apart >= Duration::from_secs(1), "attempts {apart:?} apart");
    }

    drop(guard);
    let run = result.recv_timeout(BOUND).expect("the run did not end");
    assert_eq!(run.exit_class(), ExitClass::ShutdownStepFailed);
    assert_eq!(
        run.close_status(),
        Some(ReleaseStatus::Released { overran: false })
    );
    assert_eq!(run.close_detail(), None);
    let lines = error.lines();
    assert_eq!(
        lines[lines.len() - 2..],
        [
            "event=database_close status=released settlement=recovered",
            "event=failed exit=shutdown_step_failed detail=scheduler_settlement_panicked \
             settlement=recovered",
        ]
    );
    assert!(!path_is_claimed_for_test(&fixture.database()).unwrap());
    drop(Storage::open(fixture.database()).unwrap());
}

#[test]
fn a_settlement_that_unwinds_is_retried_and_nothing_closes_until_one_returns() {
    in_child(
        "a_settlement_that_unwinds_is_retried_and_nothing_closes_until_one_returns",
        unconfirmed_settlement,
    );
}

fn panic_around_the_close() {
    let fixture = Fixture::new("around-close");
    let error = Captured::default();
    let mut input = input(&fixture.root, &[], &error);
    input.probes.close = Some(Box::new(|_| panic!("{SECRET}")));
    let mut run = run_host(input);
    assert_eq!(run.exit_class(), ExitClass::ShutdownStepFailed);
    assert_eq!(run.close_status(), Some(ReleaseStatus::NotCompleted));
    assert_eq!(run.close_detail(), Some(CloseDetail::Panicked));
    assert!(run.take_retained_database().is_none());
    let lines = error.lines();
    assert_eq!(
        lines[lines.len() - 2..],
        [
            "event=database_close status=not_completed close=Panicked",
            "event=failed exit=shutdown_step_failed detail=database_close close=Panicked",
        ]
    );
}

#[test]
fn a_panic_around_the_close_is_contained_and_reported() {
    in_child(
        "a_panic_around_the_close_is_contained_and_reported",
        panic_around_the_close,
    );
}

#[test]
fn the_close_is_given_the_configured_time_limit() {
    in_child(
        "the_close_is_given_the_configured_time_limit",
        configured_time_limit,
    );
}

fn configured_time_limit() {
    let fixture = Fixture::new("limit");
    std::fs::write(
        fixture.root.join("grax.toml"),
        "config_version = 1\n[storage]\nclose_time_limit_ms = 1234567\n",
    )
    .unwrap();
    for (arguments, milliseconds) in [(&["--config", "grax.toml"][..], 1_234_567), (&[], 30_000)] {
        let error = Captured::default();
        let mut input = input(&fixture.root, arguments, &error);
        let given = Arc::new(Mutex::new(None));
        let seen = given.clone();
        input.probes.close = Some(Box::new(move |limits: CloseLimits| {
            *seen.lock().unwrap() = Some(limits.time_limit);
        }));
        assert_eq!(run_host(input).exit_class(), ExitClass::Clean);
        assert_eq!(
            *given.lock().unwrap(),
            Some(Duration::from_millis(milliseconds))
        );
    }
}

fn open_report() {
    let fixture = Fixture::new("report");
    let plan = configure(Vec::new(), Vec::new(), Some(&fixture.root))
        .unwrap_or_else(|_| panic!("the default configuration was refused"));
    for (state, reported) in [("created", false), ("opened", true)] {
        let mut holder = open::Holder::default();
        let acquired = open::acquire(&plan, &mut holder)
            .unwrap_or_else(|_| panic!("the database was not acquired"));
        assert_eq!(acquired, state);
        assert_eq!(holder.open_report.is_some(), reported, "{state}");
    }
}

#[test]
fn the_report_of_an_open_is_kept_and_a_create_has_none() {
    in_child(
        "the_report_of_an_open_is_kept_and_a_create_has_none",
        open_report,
    );
}
