//! The host's ownership of its database, through its test hooks: what a settlement that unwinds
//! leads to, what the close is given, and what a refused or panicking construction leaves to close.

use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use grax::Database;
use grax_core::MemoryOwner;
use grax_storage::{path_is_claimed_for_test, CloseLimits, Database as Storage};
use grax_testkit::{TemporaryCleanupAuthority, TemporaryDatabaseTarget};

use super::{configure, open, run_host, ExitClass, HostInput, HostRun, Probes};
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
        let acquired = open::acquire(&plan, &mut holder, &mut Probes::default())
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

/// What goes wrong around the construction of the facade.
#[derive(Clone, Copy, Debug)]
enum Trouble {
    /// A scheduler is already registered on the database, so the construction is refused.
    Refused,
    /// The memory governor has no room left for the scheduler.
    OutOfMemory,
    PanicBefore,
    PanicAfter,
}

/// An error stream on which the report of a failure errors or panics.
struct ReportFails {
    captured: Captured,
    panics: bool,
}

impl Write for ReportFails {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if String::from_utf8_lossy(bytes).contains("event=failed") {
            if self.panics {
                panic!("{SECRET}");
            }
            return Err(io::Error::other(SECRET));
        }
        self.captured.write(bytes)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// One run with `trouble`, over a new database or one that is there. `report_fails` says how the
/// report of the failure goes wrong, if it does.
fn troubled(trouble: Trouble, existing: bool, report_fails: Option<bool>) {
    let context = format!("{trouble:?} existing={existing} report_fails={report_fails:?}");
    let fixture = Fixture::new("troubled");
    let mut identity = None;
    if existing {
        identity = Some(Storage::create(fixture.database()).unwrap().database_id());
    }
    let error = Captured::default();
    let mut input = input(&fixture.root, &[], &error);
    if let Some(panics) = report_fails {
        input.error = Box::new(ReportFails {
            captured: error.clone(),
            panics,
        });
    }
    let held = Arc::new(Mutex::new(None));
    let other = Arc::new(Mutex::new(None::<Database>));
    let (seen, first) = (held.clone(), other.clone());
    let filled = Arc::new(Mutex::new(None));
    let fill = filled.clone();
    input.probes.before_construction = Some(Box::new(move |storage: &Storage| {
        *seen.lock().unwrap() = Some(storage.database_id());
        match trouble {
            Trouble::Refused => {
                *first.lock().unwrap() =
                    Some(Database::from_storage_for_test(storage.clone()).unwrap());
            }
            // Less is left than the scheduler reserves.
            Trouble::OutOfMemory => {
                let governor = storage.governor();
                let room = governor.cap() - governor.in_use() - 100;
                *fill.lock().unwrap() =
                    Some(governor.try_reserve(MemoryOwner::Query, room).unwrap());
            }
            Trouble::PanicBefore => panic!("{SECRET}"),
            Trouble::PanicAfter => {}
        }
    }));
    if matches!(trouble, Trouble::PanicAfter) {
        input.probes.after_construction = Some(Box::new(|_: &Database| panic!("{SECRET}")));
    }
    let attempts = Arc::new(AtomicUsize::new(0));
    let counted = attempts.clone();
    input.probes.settlement = Some(Box::new(move || {
        counted.fetch_add(1, Ordering::SeqCst);
    }));
    // What caused the trouble is gone before the host closes its own.
    let first = other.clone();
    input.probes.close = Some(Box::new(move |_| {
        drop(filled.lock().unwrap().take());
        if let Some(database) = first.lock().unwrap().take() {
            database.begin_shutdown();
            database.join().unwrap();
        }
    }));

    let mut run = run_host(input);
    let (class, report) = match trouble {
        Trouble::Refused => (
            ExitClass::ServiceRefused,
            "event=failed exit=service_refused detail=service error=SchedulerAlreadyRunning",
        ),
        Trouble::OutOfMemory => (
            ExitClass::ServiceRefused,
            "event=failed exit=service_refused detail=service error=Resource",
        ),
        Trouble::PanicBefore | Trouble::PanicAfter => (
            ExitClass::TaskPanicked,
            "event=failed exit=task_panicked detail=startup location=",
        ),
    };
    assert_eq!(run.exit_class(), class, "{context}");
    // Only a facade has a scheduler of the host's to settle.
    let settlements = usize::from(matches!(trouble, Trouble::PanicAfter));
    assert_eq!(attempts.load(Ordering::SeqCst), settlements, "{context}");
    assert_eq!(
        run.close_status(),
        Some(ReleaseStatus::Released { overran: false }),
        "{context}"
    );
    assert!(run.take_retained_database().is_none(), "{context}");
    let lines = error.lines();
    assert_eq!(lines[0], "event=starting", "{context}");
    let rest = &lines[1..];
    if report_fails.is_some() {
        assert_eq!(rest, ["event=database_close status=released"], "{context}");
    } else {
        assert_eq!(rest.len(), 2, "{context}: {lines:?}");
        assert!(rest[0].starts_with(report), "{context}: {lines:?}");
        assert_eq!(rest[1], "event=database_close status=released", "{context}");
    }

    // The run is still alive, and the same database is free to open.
    assert!(
        !path_is_claimed_for_test(&fixture.database()).unwrap(),
        "{context}"
    );
    let reopened = Storage::open(fixture.database()).unwrap().database_id();
    assert_eq!(Some(reopened), *held.lock().unwrap(), "{context}");
    if existing {
        assert_eq!(Some(reopened), identity, "{context}");
    }
    drop(run);
}

const TROUBLES: [Trouble; 4] = [
    Trouble::Refused,
    Trouble::OutOfMemory,
    Trouble::PanicBefore,
    Trouble::PanicAfter,
];

fn construction_troubles() {
    for trouble in TROUBLES {
        for existing in [false, true] {
            troubled(trouble, existing, None);
        }
    }
}

#[test]
fn a_refused_or_panicking_construction_still_closes_the_database() {
    in_child(
        "a_refused_or_panicking_construction_still_closes_the_database",
        construction_troubles,
    );
}

fn troubles_with_no_report() {
    for trouble in TROUBLES {
        for existing in [false, true] {
            for panics in [false, true] {
                troubled(trouble, existing, Some(panics));
            }
        }
    }
}

#[test]
fn a_failure_that_cannot_be_reported_keeps_its_class_and_closes_the_database() {
    in_child(
        "a_failure_that_cannot_be_reported_keeps_its_class_and_closes_the_database",
        troubles_with_no_report,
    );
}
