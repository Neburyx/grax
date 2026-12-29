//! The host's ownership of its database, through its test hooks: what a settlement that unwinds
//! leads to, what the close is given, what a refused or panicking construction leaves to close,
//! and what held shares, close faults and a panicked scheduler worker lead to.

use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use grax::Database;
use grax_core::{MemoryOwner, PropMap, Value};
use grax_storage::{
    path_is_claimed_for_test, CloseLimits, CloseStep, Database as Storage, FaultPlan,
};
use grax_testkit::{TemporaryCleanupAuthority, TemporaryDatabaseTarget};

use super::{configure, open, run_host, ExitClass, HostInput, HostRun, Probes};
use crate::panic_hook::reported_panics;
use crate::{CloseDetail, ReleaseStatus, RetainedDatabase};

const CHILD: &str = "GRAX_TEST_HOST_CHILD";
const CASE: &str = "GRAX_TEST_HOST_CASE";
/// The bound of a test's children in all, below the test runner's own.
const TEST_BOUND: Duration = Duration::from_secs(150);
const SECRET: &str = "SECRET_SETTLEMENT_PAYLOAD";
const BOUND: Duration = Duration::from_secs(30);

/// Which run of a test's loops this child is. Dropped at the end of the body, it checks that the
/// loops made as many cases as the parent ran.
pub(super) struct Cases {
    selected: usize,
    seen: usize,
    count: usize,
}

impl Cases {
    /// Whether the run that comes next is this child's.
    pub(super) fn take(&mut self) -> bool {
        let mine = self.seen == self.selected;
        self.seen += 1;
        mine
    }
}

impl Drop for Cases {
    fn drop(&mut self) {
        if !std::thread::panicking() {
            assert_eq!(self.seen, self.count, "the cases the parent ran");
        }
    }
}

pub(super) struct Fixture {
    pub(super) root: PathBuf,
    cleanup: TemporaryCleanupAuthority,
}

impl Fixture {
    pub(super) fn new(label: &str) -> Self {
        // As a program does before it starts the host.
        grax_storage::raise_open_file_limit();
        let cleanup = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve(&format!("host-release-{label}")).unwrap(),
        );
        let root = cleanup.path().unwrap().parent().unwrap().join("fixture");
        std::fs::create_dir_all(&root).unwrap();
        let root = root.canonicalize().unwrap();
        Self { root, cleanup }
    }

    pub(super) fn database(&self) -> PathBuf {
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
pub(super) struct Captured(Arc<Mutex<Vec<u8>>>);

impl Write for Captured {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// What the log's line for a change of readiness holds.
pub(super) const READINESS_CHANGED: &str = "readiness changed";

impl Captured {
    pub(super) fn text(&self) -> String {
        String::from_utf8(self.0.lock().unwrap().clone()).unwrap()
    }

    /// The lines written so far, without the prefix they all carry.
    pub(super) fn lines(&self) -> Vec<String> {
        String::from_utf8(self.0.lock().unwrap().clone())
            .unwrap()
            .lines()
            // The service's own events share the stream and arrive when its threads say.
            .filter(|line| !line.contains(READINESS_CHANGED))
            .map(|line| {
                let line = line
                    .strip_prefix("engine_identity=rocksdb ")
                    .unwrap_or_else(|| panic!("unprefixed line: {line}"));
                // Past the id of the run, on a required line.
                line.strip_prefix("run_id=")
                    .map_or(line, |line| &line[33..])
                    .to_owned()
            })
            .collect()
    }
}

/// A run that is asked to stop as soon as it serves, on any free port.
pub(super) fn input(directory: &Path, arguments: &[&str], error: &Captured) -> HostInput {
    // HTTP's setting is last: a test replaces it.
    let listen = [
        "--set",
        "server.grpc_listen=127.0.0.1:0",
        "--set",
        "server.listen=127.0.0.1:0",
    ];
    let mut input = HostInput::new(
        arguments.iter().chain(&listen).map(Into::into).collect(),
        Vec::new(),
        Some(directory.to_path_buf()),
        Box::new(io::sink()),
        Box::new(error.clone()),
    );
    input.probes.stop_when_served = true;
    input
}

/// Run `body` in a bounded child of this test binary, as a contained panic goes through the process
/// panic hook. `test` is the calling test's name in this module. The parent gets what the child
/// wrote, the secret of no panic in it.
fn in_child(test: &str, body: fn()) -> Option<String> {
    in_module_child("open_tests", test, body)
}

/// [`in_child`] for a test of another module of the host.
pub(super) fn in_module_child(module: &str, test: &str, body: fn()) -> Option<String> {
    if std::env::var_os(CHILD).is_some() {
        body();
        return None;
    }
    let test = format!("{module}::{test}");
    Some(child(&test, 0, Instant::now() + TEST_BOUND))
}

/// Run `body` in `count` such children, each taking one of the cases, so that no process opens a
/// database twice. The parent gets what they all wrote.
fn in_children(test: &str, count: usize, body: fn(&mut Cases)) -> Option<String> {
    in_module_children("open_tests", test, count, body)
}

/// [`in_children`] for a test of another module of the host.
pub(super) fn in_module_children(
    module: &str,
    test: &str,
    count: usize,
    body: fn(&mut Cases),
) -> Option<String> {
    if let Some(selected) = std::env::var_os(CASE) {
        let selected = selected.to_str().unwrap().parse().unwrap();
        assert!(selected < count, "no case {selected}");
        body(&mut Cases {
            selected,
            seen: 0,
            count,
        });
        return None;
    }
    let bound = Instant::now() + TEST_BOUND;
    let test = format!("{module}::{test}");
    Some((0..count).map(|case| child(&test, case, bound)).collect())
}

/// One child, killed at its own bound or at the whole test's.
fn child(test: &str, case: usize, test_bound: Instant) -> String {
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", &format!("host::{test}"), "--nocapture"])
        .env(CHILD, "1")
        .env(CASE, case.to_string())
        .env("RUST_BACKTRACE", "0")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let bound = test_bound.min(Instant::now() + Duration::from_secs(60));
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
    shown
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
    input.probes.no_service = true;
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
             settlement=recovered health=unknown",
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
    input.probes.no_service = true;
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
            "event=failed exit=shutdown_step_failed detail=database_close close=Panicked health=unknown",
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
    in_children(
        "the_close_is_given_the_configured_time_limit",
        2,
        configured_time_limit,
    );
}

fn configured_time_limit(cases: &mut Cases) {
    let fixture = Fixture::new("limit");
    std::fs::write(
        fixture.root.join("grax.toml"),
        "config_version = 1\n[storage]\nclose_time_limit_ms = 1234567\n",
    )
    .unwrap();
    for (arguments, milliseconds) in [(&["--config", "grax.toml"][..], 1_234_567), (&[], 30_000)] {
        if !cases.take() {
            continue;
        }
        // The run with no file named opens a database, the other creates one.
        if arguments.is_empty() {
            drop(Storage::create(fixture.database()).unwrap());
        }
        let error = Captured::default();
        let mut input = input(&fixture.root, arguments, &error);
        input.probes.no_service = true;
        let given = Arc::new(Mutex::new(None));
        let seen = given.clone();
        input.probes.close = Some(Box::new(move |limits: &mut CloseLimits| {
            *seen.lock().unwrap() = Some(limits.time_limit);
        }));
        assert_eq!(run_host(input).exit_class(), ExitClass::Clean);
        assert_eq!(
            *given.lock().unwrap(),
            Some(Duration::from_millis(milliseconds))
        );
    }
}

/// Records when the log writer flushes. With `fails` a line of the report is refused.
struct Ordered {
    captured: Captured,
    events: Arc<Mutex<Vec<&'static str>>>,
    fails: bool,
}

impl Write for Ordered {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if self.fails && String::from_utf8_lossy(bytes).contains("event=setting") {
            return Err(io::Error::other(SECRET));
        }
        self.captured.write(bytes)
    }

    fn flush(&mut self) -> io::Result<()> {
        if thread::current().name() == Some("grax-log-writer") {
            self.events.lock().unwrap().push("log");
        }
        Ok(())
    }
}

fn log_close_order(cases: &mut Cases) {
    for fails in [false, true] {
        if !cases.take() {
            continue;
        }
        let fixture = Fixture::new("log-order");
        let events = Arc::new(Mutex::new(Vec::new()));
        let error = Captured::default();
        let mut input = input(&fixture.root, &[], &error);
        input.probes.no_service = true;
        input.error = Box::new(Ordered {
            captured: error.clone(),
            events: events.clone(),
            fails,
        });
        let (settled, closed) = (events.clone(), events.clone());
        input.probes.settlement = Some(Box::new(move || settled.lock().unwrap().push("settle")));
        input.probes.close = Some(Box::new(move |_: &mut CloseLimits| {
            closed.lock().unwrap().push("close");
        }));
        let class = if fails {
            ExitClass::ServiceRefused
        } else {
            ExitClass::Clean
        };
        assert_eq!(run_host(input).exit_class(), class);
        assert_eq!(*events.lock().unwrap(), ["settle", "log", "close"]);
    }
}

#[test]
fn the_log_is_closed_after_the_scheduler_is_settled_and_before_the_database() {
    in_children(
        "the_log_is_closed_after_the_scheduler_is_settled_and_before_the_database",
        2,
        log_close_order,
    );
}

fn refused_log_reservation() {
    let fixture = Fixture::new("log-reservation");
    let error = Captured::default();
    let mut input = input(&fixture.root, &[], &error);
    let filled = Arc::new(Mutex::new(None));
    let fill = filled.clone();
    // Less is left than the log reserves.
    input.probes.after_construction = Some(Box::new(move |database: &Database| {
        let governor = database.governor();
        let room = governor.cap() - governor.in_use() - 100;
        *fill.lock().unwrap() = Some(governor.try_reserve(MemoryOwner::Query, room).unwrap());
    }));
    let run = run_host(input);
    assert_eq!(run.exit_class(), ExitClass::ServiceRefused);
    assert_eq!(
        run.close_status(),
        Some(ReleaseStatus::Released { overran: false })
    );
    assert_eq!(
        error.lines(),
        [
            "event=starting",
            "event=failed exit=service_refused detail=logging error=ResourceLimit health=unknown",
            "event=database_close status=released",
        ]
    );
    drop(Storage::open(fixture.database()).unwrap());
}

#[test]
fn a_log_reservation_that_is_refused_ends_the_start() {
    in_child(
        "a_log_reservation_that_is_refused_ends_the_start",
        refused_log_reservation,
    );
}

fn open_report() {
    let fixture = Fixture::new("report");
    let (plan, _) = configure(Vec::new(), Vec::new(), Some(&fixture.root))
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

/// An error stream on which the lines with `line` in them error or panic.
struct LineFails {
    captured: Captured,
    line: &'static str,
    panics: bool,
}

impl Write for LineFails {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if String::from_utf8_lossy(bytes).contains(self.line) {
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
        input.error = Box::new(LineFails {
            captured: error.clone(),
            line: "event=failed",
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

/// A fixture for one of the two routes: the database is made beforehand for a reopen.
pub(super) fn prepared(label: &str, existing: bool) -> Fixture {
    let fixture = Fixture::new(label);
    if existing {
        drop(Storage::create(fixture.database()).unwrap());
    }
    fixture
}

/// The last two lines of a run that acquired and then failed at its release.
fn assert_ends(error: &Captured, closed: &str, failed: &str) {
    let lines = error.lines();
    assert_eq!(
        lines[lines.len() - 2..],
        [
            format!("event=database_close {closed}"),
            format!("event=failed exit=shutdown_step_failed {failed} health=unknown"),
        ],
        "{lines:?}"
    );
}

/// Close the handle a run gave back, after which the path is free.
fn close_retained(database: RetainedDatabase, path: &Path) {
    match database {
        RetainedDatabase::Facade(facade) => {
            facade.close_with(CloseLimits::default()).map(drop).unwrap()
        }
        RetainedDatabase::Storage(storage) => storage
            .close_with(CloseLimits::default())
            .map(drop)
            .unwrap(),
    }
    assert!(!path_is_claimed_for_test(path).unwrap());
    drop(Storage::open(path).unwrap());
}

/// The path is claimed, and a second open of it is refused.
fn assert_held(path: &Path) {
    assert!(path_is_claimed_for_test(path).unwrap());
    assert!(Storage::open(path).is_err(), "a second open was let in");
}

fn held_facade_clone(cases: &mut Cases) {
    for existing in [false, true] {
        if !cases.take() {
            continue;
        }
        let fixture = prepared("held-facade", existing);
        let error = Captured::default();
        let mut input = input(&fixture.root, &[], &error);
        input.probes.no_service = true;
        let clone = Arc::new(Mutex::new(None::<Database>));
        let taken = clone.clone();
        input.probes.after_construction = Some(Box::new(move |database: &Database| {
            *taken.lock().unwrap() = Some(database.clone());
        }));
        let mut run = run_host(input);
        assert_eq!(run.exit_class(), ExitClass::ShutdownStepFailed);
        assert_eq!(run.close_status(), Some(ReleaseStatus::Refused));
        assert_eq!(run.close_detail(), Some(CloseDetail::FacadeHeld));
        assert_ends(
            &error,
            "status=refused close=FacadeHeld",
            "detail=database_close close=FacadeHeld",
        );
        let retained = run.take_retained_database().expect("no handle came back");
        assert!(matches!(retained, RetainedDatabase::Facade(_)));
        assert!(run.take_retained_database().is_none(), "given twice");
        assert_held(&fixture.database());
        drop(clone.lock().unwrap().take());
        close_retained(retained, &fixture.database());
    }
}

#[test]
fn a_held_facade_clone_refuses_the_close_and_the_handle_comes_back() {
    in_children(
        "a_held_facade_clone_refuses_the_close_and_the_handle_comes_back",
        2,
        held_facade_clone,
    );
}

fn held_storage_clone(cases: &mut Cases) {
    for existing in [false, true] {
        if !cases.take() {
            continue;
        }
        let fixture = prepared("held-storage", existing);
        let error = Captured::default();
        let mut input = input(&fixture.root, &[], &error);
        input.probes.no_service = true;
        let clone = Arc::new(Mutex::new(None::<Storage>));
        let taken = clone.clone();
        input.probes.before_construction = Some(Box::new(move |storage: &Storage| {
            *taken.lock().unwrap() = Some(storage.clone());
        }));
        let mut run = run_host(input);
        assert_eq!(run.exit_class(), ExitClass::ShutdownStepFailed);
        assert_eq!(run.close_status(), Some(ReleaseStatus::Refused));
        // No read is open, so the share is all that the flag can stand for here.
        assert_eq!(
            run.close_detail(),
            Some(CloseDetail::StorageRefused {
                shared_handle: true,
                open_reads: false,
                writer_active: false,
                scheduler_registered: false,
            })
        );
        assert_ends(
            &error,
            "status=refused close=StorageRefused",
            "detail=database_close close=StorageRefused",
        );
        let retained = run.take_retained_database().expect("no handle came back");
        assert!(matches!(retained, RetainedDatabase::Storage(_)));
        assert_held(&fixture.database());
        drop(clone.lock().unwrap().take());
        close_retained(retained, &fixture.database());
    }
}

#[test]
fn a_held_storage_clone_refuses_the_close_and_the_handle_comes_back() {
    in_children(
        "a_held_storage_clone_refuses_the_close_and_the_handle_comes_back",
        2,
        held_storage_clone,
    );
}

#[derive(Clone, Copy, Debug)]
enum CloseFault {
    SyncFails,
    Expires,
    /// The time limit the close is given is already spent.
    NoTime,
    Panics,
}

fn close_faults(cases: &mut Cases) {
    for fault in [
        CloseFault::SyncFails,
        CloseFault::Expires,
        CloseFault::NoTime,
        CloseFault::Panics,
    ] {
        if !cases.take() {
            continue;
        }
        let context = format!("{fault:?}");
        let fixture = prepared("close-fault", false);
        let error = Captured::default();
        let mut input = input(&fixture.root, &[], &error);
        input.probes.no_service = true;
        let plan = FaultPlan::new();
        match fault {
            CloseFault::SyncFails => plan.arm_close_sync_failure(),
            CloseFault::Expires => plan.arm_close_expiry_before(CloseStep::SyncLog),
            CloseFault::Panics => plan.arm_close_panic(grax_storage::CloseFaultPoint::SyncLog),
            // The hook's limits are the ones the close runs under.
            CloseFault::NoTime => {
                input.probes.close = Some(Box::new(|limits: &mut CloseLimits| {
                    limits.time_limit = Duration::from_nanos(1);
                }));
            }
        }
        input.probes.fault_plan = Some(plan);
        let mut run = run_host(input);
        assert_eq!(run.exit_class(), ExitClass::ShutdownStepFailed, "{context}");
        assert_eq!(
            run.close_status(),
            Some(ReleaseStatus::NotCompleted),
            "{context}"
        );
        let detail = run.close_detail().expect("no detail");
        let name = match (fault, detail) {
            (CloseFault::SyncFails, CloseDetail::StorageFailed { step, .. }) => {
                assert_eq!(step, CloseStep::SyncLog);
                "StorageFailed"
            }
            (CloseFault::Expires, CloseDetail::LimitSpent { step }) => {
                assert_eq!(step, CloseStep::SyncLog);
                "LimitSpent"
            }
            (CloseFault::NoTime, CloseDetail::LimitSpent { .. }) => "LimitSpent",
            (CloseFault::Panics, CloseDetail::Panicked) => "Panicked",
            (fault, detail) => panic!("{fault:?} gave {detail:?}"),
        };
        assert_ends(
            &error,
            &format!("status=not_completed close={name}"),
            &format!("detail=database_close close={name}"),
        );
        assert!(!error.lines().concat().contains("injected"), "{context}");
        match run.take_retained_database() {
            Some(retained) => {
                assert!(!matches!(fault, CloseFault::Panics), "{context}");
                assert_held(&fixture.database());
                close_retained(retained, &fixture.database());
            }
            None => {
                assert!(matches!(fault, CloseFault::Panics), "{context}");
                assert!(!path_is_claimed_for_test(&fixture.database()).unwrap());
                drop(Storage::open(fixture.database()).unwrap());
            }
        }
    }
}

#[test]
fn a_close_that_fails_gives_the_handle_back_and_one_that_panics_claims_nothing() {
    in_children(
        "a_close_that_fails_gives_the_handle_back_and_one_that_panics_claims_nothing",
        4,
        close_faults,
    );
}

/// What the injected panic of the scheduler worker says. It holds the marker no output may show.
const WORKER_PANIC: &str = "SECRET_SETTLEMENT_PAYLOAD in a worker commit";

/// One run whose scheduler worker panics in a commit, with or without a failing close sync.
fn worker_panic(existing: bool, sync_fails: bool) {
    let context = format!("existing={existing} sync_fails={sync_fails}");
    let fixture = prepared("worker-panic", existing);
    let error = Captured::default();
    let mut input = input(&fixture.root, &[], &error);
    input.probes.no_service = true;
    let plan = FaultPlan::new();
    input.probes.fault_plan = Some(plan.clone());
    let (notify, panicking) = mpsc::channel();
    let armed = plan.clone();
    input.probes.before_construction = Some(Box::new(move |storage: &Storage| {
        // An index with a node to build over, so that the worker has something to commit.
        let registration = storage.create_index_named("P", "v").unwrap();
        let props = PropMap::from([(registration.record.prop, Value::Int(1))]);
        storage
            .create_node(vec![registration.record.label], props)
            .unwrap();
        armed.configure_panic_on_commit_for_named_thread(
            "grax-index-scheduler",
            WORKER_PANIC,
            notify,
        );
        armed.arm_commit_panic();
    }));
    let reached = Arc::new(AtomicBool::new(false));
    let came = reached.clone();
    input.probes.after_construction = Some(Box::new(move |_: &Database| {
        came.store(panicking.recv_timeout(BOUND).is_ok(), Ordering::SeqCst);
        // The hook counts the panic a moment after the worker says it is about to.
        let until = Instant::now() + BOUND;
        while reported_panics() == 0 && Instant::now() < until {
            thread::sleep(Duration::from_millis(5));
        }
    }));
    if sync_fails {
        plan.arm_close_sync_failure();
    }
    let mut run = run_host(input);
    assert!(
        reached.load(Ordering::SeqCst),
        "{context}: the worker never came to commit"
    );
    assert_eq!(run.exit_class(), ExitClass::TaskPanicked, "{context}");
    let closed = if sync_fails {
        "status=not_completed close=StorageFailed scheduler_worker=panicked"
    } else {
        "status=released scheduler_worker=panicked"
    };
    let lines = error.lines();
    assert_eq!(
        lines[lines.len() - 2..],
        [
            format!("event=database_close {closed}"),
            "event=failed exit=task_panicked detail=scheduler_worker_panicked scheduler=panicked health=unknown"
                .to_owned(),
        ],
        "{lines:?}"
    );
    let failed = lines
        .iter()
        .filter(|line| line.starts_with("event=failed "));
    assert_eq!(failed.count(), 1, "{lines:?}");
    assert!(!error.lines().concat().contains(WORKER_PANIC), "{context}");
    if sync_fails {
        assert_eq!(run.close_status(), Some(ReleaseStatus::NotCompleted));
        let retained = run.take_retained_database().expect("no handle came back");
        close_retained(retained, &fixture.database());
    } else {
        assert_eq!(
            run.close_status(),
            Some(ReleaseStatus::Released { overran: false })
        );
        assert!(!path_is_claimed_for_test(&fixture.database()).unwrap());
        drop(Storage::open(fixture.database()).unwrap());
    }
}

fn worker_panics(cases: &mut Cases) {
    for existing in [false, true] {
        for sync_fails in [false, true] {
            if cases.take() {
                worker_panic(existing, sync_fails);
            }
        }
    }
}

/// The worker is held in its commit until the host is settling it, so that it panics after the run
/// was decided to end.
fn late_worker_panic() {
    let fixture = prepared("worker-panic-late", false);
    let error = Captured::default();
    let mut input = input(&fixture.root, &[], &error);
    input.probes.no_service = true;
    let plan = FaultPlan::new();
    input.probes.fault_plan = Some(plan.clone());
    let (notify, _panicking) = mpsc::channel();
    let armed = plan.clone();
    input.probes.before_construction = Some(Box::new(move |storage: &Storage| {
        let registration = storage.create_index_named("P", "v").unwrap();
        let props = PropMap::from([(registration.record.prop, Value::Int(1))]);
        storage
            .create_node(vec![registration.record.label], props)
            .unwrap();
        armed.configure_panic_on_commit_for_named_thread(
            "grax-index-scheduler",
            WORKER_PANIC,
            notify,
        );
        armed.arm_commit_panic();
        armed.arm_blocked_commit();
    }));
    let held = plan.clone();
    input.probes.after_construction = Some(Box::new(move |_: &Database| {
        let until = Instant::now() + BOUND;
        while held.blocked_commit_arrivals() == 0 {
            assert!(Instant::now() < until, "the worker never came to commit");
            thread::sleep(Duration::from_millis(5));
        }
    }));
    let released = plan.clone();
    input.probes.settlement = Some(Box::new(move || released.release_blocked_commit()));
    let run = run_host(input);
    let lines = error.lines();
    assert_eq!(reported_panics(), 1, "{lines:?}");
    assert_eq!(run.exit_class(), ExitClass::ShutdownStepFailed, "{lines:?}");
    assert_ends(
        &error,
        "status=released scheduler_worker=panicked",
        "detail=scheduler_worker_panicked scheduler=panicked",
    );
    let failed = lines
        .iter()
        .filter(|line| line.starts_with("event=failed "));
    assert_eq!(failed.count(), 1, "{lines:?}");
}

#[test]
fn a_scheduler_worker_that_panics_after_the_stop_fails_a_shutdown_step() {
    in_child(
        "a_scheduler_worker_that_panics_after_the_stop_fails_a_shutdown_step",
        late_worker_panic,
    );
}

#[test]
fn a_panicked_scheduler_worker_fails_the_run_and_the_close_still_runs() {
    let written = in_children(
        "a_panicked_scheduler_worker_fails_the_run_and_the_close_still_runs",
        4,
        worker_panics,
    );
    // Each of the four workers is reported, with the thread and the place and no message.
    if let Some(written) = written {
        let report = "event=thread_panicked thread=grax-index-scheduler location=fault.rs:";
        assert_eq!(written.matches(report).count(), 4, "{written}");
    }
}

fn unconfirmed_notice_fails(cases: &mut Cases) {
    for panics in [false, true] {
        if !cases.take() {
            continue;
        }
        let fixture = Fixture::new("notice");
        let error = Captured::default();
        let mut input = input(&fixture.root, &[], &error);
        input.probes.no_service = true;
        input.error = Box::new(LineFails {
            captured: error.clone(),
            line: "event=settlement",
            panics,
        });
        let attempts = Arc::new(AtomicUsize::new(0));
        let counted = attempts.clone();
        input.probes.settlement = Some(Box::new(move || {
            if counted.fetch_add(1, Ordering::SeqCst) == 0 {
                panic!("{SECRET}");
            }
        }));
        let run = run_host(input);
        assert_eq!(attempts.load(Ordering::SeqCst), 2, "panics={panics}");
        assert_eq!(run.exit_class(), ExitClass::ShutdownStepFailed);
        assert_ends(
            &error,
            "status=released settlement=recovered",
            "detail=scheduler_settlement_panicked settlement=recovered",
        );
        assert!(!error.lines().concat().contains("state=unconfirmed"));
        assert!(!path_is_claimed_for_test(&fixture.database()).unwrap());
    }
}

#[test]
fn a_settlement_notice_that_cannot_be_written_does_not_stop_the_retry() {
    in_children(
        "a_settlement_notice_that_cannot_be_written_does_not_stop_the_retry",
        2,
        unconfirmed_notice_fails,
    );
}
