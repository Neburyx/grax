//! The host entry with output streams that fail or panic. Every scenario runs in a bounded child, as
//! a contained panic goes through the process panic hook.

#[path = "support/stop.rs"]
mod stop;

use std::io::{self, Write};
use std::panic::panic_any;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use grax_server::{run_host, ExitClass, HostInput};
use grax_storage::{path_is_claimed_for_test, Database as Storage};
use grax_testkit::{TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use stop::StopAtListening;

const CHILD: &str = "GRAX_TEST_HOST_CHILD";
/// The directory the child's runs take as theirs. The parent makes and removes it.
const DIRECTORY: &str = "GRAX_TEST_HOST_DIRECTORY";
const CASE: &str = "GRAX_TEST_HOST_CASE";
/// The bound of a test's children in all, below the test runner's own.
const TEST_BOUND: Duration = Duration::from_secs(150);
const SECRET: &str = "SECRET_STREAM_PAYLOAD";
/// An interruption count no line rides out.
const ALWAYS: u32 = u32::MAX;
/// The lines of a clean run that sets one query thread and nothing else: the start, the identity, the database,
/// twenty-three settings, the memory, the digest, the readiness, two addresses, nine shutdown steps, two listeners,
/// the log, the writes, the release, the result and the startup report.
const CLEAN_LINES: usize = 47;
const ONE_THREAD: &str = "config_version = 1\n[query]\nthreads = 1\n";
/// What stands for the id of a run in the lines kept here: one run's differs from another's.
const ID: &str = "00000000000000000000000000000000";
/// The lines before anything is served. The readiness and address lines, which end the start too,
/// are followed by the shutdown's lines when they fail and have their own tests in the host.
const STARTUP_LINES: usize = CLEAN_LINES - 20;
/// What a run that acquired the database says after the report of its failure.
const RELEASED: &str = "engine_identity=rocksdb event=database_close status=released\n";

/// Run `body` in a child of this test binary. `test` is the calling test's name.
fn in_child(test: &str, body: fn()) {
    if std::env::var_os(CHILD).is_some() {
        return body();
    }
    let (mut cleanup, directory) = directory(test);
    child(test, &directory, 0, Instant::now() + TEST_BOUND);
    remove(&mut cleanup, &directory);
}

/// Run `body` in `count` children, one after another over one directory. Each takes one of the
/// cases, so that no process opens a database twice.
fn in_children(test: &str, count: usize, body: fn(&mut Cases)) {
    if let Some(selected) = std::env::var_os(CASE) {
        let selected = selected.to_str().unwrap().parse().unwrap();
        assert!(selected < count, "no case {selected}");
        return body(&mut Cases {
            selected,
            seen: 0,
            count,
        });
    }
    let (mut cleanup, directory) = directory(test);
    let bound = Instant::now() + TEST_BOUND;
    for case in 0..count {
        child(test, &directory, case, bound);
    }
    remove(&mut cleanup, &directory);
}

fn directory(test: &str) -> (TemporaryCleanupAuthority, PathBuf) {
    let cleanup = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve(&format!("host-faults-{test}")).unwrap(),
    );
    let directory = cleanup.path().unwrap().parent().unwrap().join("fixture");
    std::fs::create_dir_all(&directory).unwrap();
    (cleanup, directory)
}

fn remove(cleanup: &mut TemporaryCleanupAuthority, directory: &Path) {
    let _ = std::fs::remove_dir_all(directory);
    let _ = cleanup.checked_cleanup();
}

/// One child, killed at its own bound or at the whole test's.
fn child(test: &str, directory: &Path, case: usize, test_bound: Instant) {
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", test, "--nocapture"])
        .env(CHILD, "1")
        .env(CASE, case.to_string())
        .env(DIRECTORY, directory)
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
    assert!(output.status.success(), "{shown}");
    assert!(shown.contains("1 passed"), "the test did not run: {shown}");
    assert!(!shown.contains(SECRET), "{shown}");
}

#[derive(Clone, Copy, Debug)]
enum Fault {
    WriteError,
    FlushError,
    /// An error of this kind, which is not tried again.
    WriteFails(io::ErrorKind),
    FlushFails(io::ErrorKind),
    /// A few bytes are taken, and the write of the rest fails.
    WriteErrorAfterPart,
    /// This many interruptions before each write of the line that is let through.
    WriteInterrupted(u32),
    /// This many interrupted flushes of the line before one succeeds.
    FlushInterrupted(u32),
    WritePanic,
    FlushPanic,
    /// A panic whose payload panics again when it is dropped.
    BombPanic,
}

struct Bomb;

impl Drop for Bomb {
    fn drop(&mut self) {
        panic!("{SECRET}");
    }
}

impl Fault {
    fn raise(self) -> io::Result<()> {
        match self {
            Self::WriteError | Self::FlushError | Self::WriteErrorAfterPart => {
                Err(io::Error::other(SECRET))
            }
            Self::WriteFails(kind) | Self::FlushFails(kind) => Err(io::Error::new(kind, SECRET)),
            Self::WriteInterrupted(_) | Self::FlushInterrupted(_) => {
                Err(io::ErrorKind::Interrupted.into())
            }
            Self::WritePanic | Self::FlushPanic => panic!("{SECRET}"),
            Self::BombPanic => panic_any(Bomb),
        }
    }

    fn in_flush(self) -> bool {
        matches!(
            self,
            Self::FlushError | Self::FlushFails(_) | Self::FlushInterrupted(_) | Self::FlushPanic
        )
    }

    /// The write and flush calls the host makes on a line with this fault before giving it up.
    fn calls(self) -> (usize, usize) {
        match self {
            Self::WriteError | Self::WriteFails(_) | Self::WritePanic | Self::BombPanic => (1, 0),
            Self::FlushError | Self::FlushFails(_) | Self::FlushPanic => (1, 1),
            Self::WriteErrorAfterPart => (2, 0),
            Self::WriteInterrupted(_) => (17, 0),
            Self::FlushInterrupted(_) => (1, 17),
        }
    }

    /// The error kind the failure report names.
    fn kind(self) -> String {
        match self {
            Self::WriteError | Self::FlushError | Self::WriteErrorAfterPart => "Other".into(),
            Self::WriteFails(kind) | Self::FlushFails(kind) => format!("{kind:?}"),
            _ => "Interrupted".into(),
        }
    }
}

#[derive(Default)]
struct Seen {
    /// Each line: what was accepted of it, or all that was offered to the write that failed.
    lines: Mutex<Vec<String>>,
    writes: AtomicUsize,
    flushes: AtomicUsize,
    released: AtomicUsize,
}

/// Which run of a test's loops this child is. Dropped at the end of the body, it checks that the
/// loops made as many cases as the parent ran.
struct Cases {
    selected: usize,
    seen: usize,
    count: usize,
}

impl Cases {
    /// Whether the run that comes next is this child's.
    fn take(&mut self) -> bool {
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

/// Keep the lines of a run for the children that compare with them.
fn keep_lines(name: &str, lines: &[String]) {
    let directory = PathBuf::from(std::env::var_os(DIRECTORY).unwrap());
    std::fs::write(directory.join(name), lines.join("\0")).unwrap();
}

/// The lines kept as `name`, which are `count` in number.
fn kept_lines(name: &str, count: usize) -> Vec<String> {
    let directory = PathBuf::from(std::env::var_os(DIRECTORY).unwrap());
    let kept = std::fs::read_to_string(directory.join(name)).unwrap();
    let lines: Vec<String> = kept.split('\0').map(str::to_owned).collect();
    assert_eq!(lines.len(), count, "{name}: {lines:?}");
    lines
}

/// A stream that raises the fault given for a line number, and accepts the others.
struct Stream {
    faults: Vec<(usize, Fault)>,
    /// The most bytes one write takes.
    at_once: usize,
    /// The line now being written, as first offered: its retries and remainders are its endings.
    offered: Vec<u8>,
    /// Interruptions since a call last got through.
    interruptions: u32,
    panic_on_release: bool,
    seen: Arc<Seen>,
}

impl Stream {
    fn fault(&self, line: usize) -> Option<Fault> {
        self.faults
            .iter()
            .find(|(at, _)| *at == line)
            .map(|(_, fault)| *fault)
    }

    /// Interrupt, unless `times` interruptions have gone before this call.
    fn interrupt(&mut self, times: u32) -> io::Result<()> {
        if self.interruptions < times {
            self.interruptions += 1;
            return Err(io::ErrorKind::Interrupted.into());
        }
        self.interruptions = 0;
        Ok(())
    }
}

impl Write for Stream {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.seen.writes.fetch_add(1, Ordering::SeqCst);
        if !self.offered.ends_with(bytes) {
            self.offered = bytes.to_vec();
            self.interruptions = 0;
            self.seen.lines.lock().unwrap().push(String::new());
        }
        let line = self.seen.lines.lock().unwrap().len() - 1;
        let fault = self.fault(line).filter(|fault| !fault.in_flush());
        let started = !self.seen.lines.lock().unwrap()[line].is_empty();
        let taken = match fault {
            Some(Fault::WriteErrorAfterPart) if !started => {
                let part = std::str::from_utf8(&bytes[..3]).unwrap();
                self.seen.lines.lock().unwrap()[line].push_str(part);
                return Ok(part.len());
            }
            Some(Fault::WriteInterrupted(times)) => {
                self.interrupt(times)?;
                bytes.len().min(self.at_once)
            }
            Some(_) => bytes.len(),
            None => bytes.len().min(self.at_once),
        };
        let text = std::str::from_utf8(&bytes[..taken]).unwrap();
        self.seen.lines.lock().unwrap()[line].push_str(text);
        match fault {
            Some(Fault::WriteInterrupted(_)) | None => Ok(taken),
            Some(fault) => fault.raise().map(|()| taken),
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        self.seen.flushes.fetch_add(1, Ordering::SeqCst);
        let line = self.seen.lines.lock().unwrap().len() - 1;
        match self.fault(line) {
            Some(Fault::FlushInterrupted(times)) => self.interrupt(times),
            Some(fault) if fault.in_flush() => fault.raise(),
            _ => Ok(()),
        }
    }
}

impl Drop for Stream {
    fn drop(&mut self) {
        self.seen.released.fetch_add(1, Ordering::SeqCst);
        if self.panic_on_release {
            panic!("{SECRET}");
        }
    }
}

struct Outcome {
    /// There was a database after the run, and it opened.
    reopened: bool,
    class: ExitClass,
    lines: Vec<String>,
    writes: usize,
    flushes: usize,
}

impl Outcome {
    /// The write and flush calls the error stream received.
    fn calls(&self) -> (usize, usize) {
        (self.writes, self.flushes)
    }
}

/// Run the host and check that both streams were released, whatever happened.
fn host(arguments: &[&str], faults: &[(usize, Fault)], panic_on_release: bool) -> Outcome {
    host_taking(usize::MAX, arguments, faults, panic_on_release)
}

fn host_taking(
    at_once: usize,
    arguments: &[&str],
    faults: &[(usize, Fault)],
    panic_on_release: bool,
) -> Outcome {
    let seen = Arc::new(Seen::default());
    let released = Arc::new(Seen::default());
    let stream = |faults: &[(usize, Fault)], seen: &Arc<Seen>| {
        Box::new(Stream {
            faults: faults.to_vec(),
            at_once,
            offered: Vec::new(),
            interruptions: 0,
            panic_on_release,
            seen: seen.clone(),
        })
    };
    // Every run starts without a database, so its lines are the same as the one before.
    let directory = PathBuf::from(std::env::var_os(DIRECTORY).unwrap());
    let database = directory.join("grax.db");
    if database.exists() {
        std::fs::remove_dir_all(database).unwrap();
    }
    // The default threads follow the machine's cores, and so would the lines: a run without a file
    // of its own gets one that sets 1.
    let mut arguments = arguments.to_vec();
    if !arguments.contains(&"--config") {
        std::fs::write(directory.join("one.toml"), ONE_THREAD).unwrap();
        arguments.extend(["--config", "one.toml"]);
    }
    let stop = grax_server::HostStop::new();
    let listen = stop::ANY_PORTS;
    // The runs count the calls on a stream, and the readiness events arrive when the service's
    // threads say.
    let quiet = ["--set", "logging.filter=info,grax_server::readiness=off"];
    grax_storage::raise_open_file_limit();
    let input = HostInput::new(
        arguments
            .iter()
            .chain(&listen)
            .chain(&quiet)
            .map(Into::into)
            .collect(),
        Vec::new(),
        Some(directory.clone()),
        stream(&[], &released),
        Box::new(StopAtListening {
            stream: stream(faults, &seen),
            stop: stop.clone(),
        }),
    );
    let run = run_host(input.with_stop(stop));
    // With the run still alive, what it created is free to open; the next run deletes it.
    let database = directory.join("grax.db");
    let reopened = database.exists();
    if reopened {
        assert!(!path_is_claimed_for_test(&database).unwrap());
        drop(Storage::open(&database).unwrap());
    }
    assert_eq!(seen.released.load(Ordering::SeqCst), 1, "error stream");
    assert_eq!(released.released.load(Ordering::SeqCst), 1, "output stream");
    let mut lines = seen.lines.lock().unwrap().clone();
    assert!(!lines.concat().contains(SECRET), "{lines:?}");
    for line in &mut lines {
        if let Some(at) = line.find("run_id=").map(|at| at + "run_id=".len()) {
            line.replace_range(at..at + ID.len(), ID);
        }
        // Each run is given another port.
        let ports: Vec<_> = line
            .match_indices("127.0.0.1:")
            .map(|(at, _)| at + 10)
            .collect();
        for at in ports {
            let digits = line[at..].bytes().take_while(u8::is_ascii_digit).count();
            line.replace_range(at..at + digits, &"0".repeat(digits));
        }
    }
    Outcome {
        class: run.exit_class(),
        lines,
        reopened,
        writes: seen.writes.load(Ordering::SeqCst),
        flushes: seen.flushes.load(Ordering::SeqCst),
    }
}

/// The writes of three bytes that carry `line`.
fn pieces(line: &str) -> usize {
    line.len().div_ceil(3)
}

/// One more interruption than a line rides out is an error, as is any other.
const ERRORS: [Fault; 11] = [
    Fault::WriteError,
    Fault::FlushError,
    Fault::WriteFails(io::ErrorKind::WouldBlock),
    Fault::FlushFails(io::ErrorKind::WouldBlock),
    Fault::WriteFails(io::ErrorKind::TimedOut),
    Fault::FlushFails(io::ErrorKind::TimedOut),
    Fault::WriteErrorAfterPart,
    Fault::WriteInterrupted(17),
    Fault::FlushInterrupted(17),
    Fault::WriteInterrupted(ALWAYS),
    Fault::FlushInterrupted(ALWAYS),
];
const PANICS: [Fault; 3] = [Fault::WritePanic, Fault::FlushPanic, Fault::BombPanic];
/// The first startup line, the first after the database is acquired, a middle and the last.
const STARTUP: [usize; 4] = [0, 1, 8, STARTUP_LINES - 1];

#[test]
fn the_start_says_when_no_statement_will_be_split() {
    const CASES: [(&str, &str); 3] = [
        (
            "threads = 3\nextra_threads = 8",
            "threads=3 extra=8 split=off reason=\"nothing is split below 4 threads\"",
        ),
        (
            "threads = 4\nextra_threads = 2",
            "threads=4 extra=2 split=off reason=\"a split needs 3 extra threads or more\"",
        ),
        ("threads = 4\nextra_threads = 3", "threads=4 extra=3"),
    ];
    in_children(
        "the_start_says_when_no_statement_will_be_split",
        CASES.len(),
        |cases| {
            for (settings, said) in CASES {
                if !cases.take() {
                    continue;
                }
                let directory = PathBuf::from(std::env::var_os(DIRECTORY).unwrap());
                let config = format!("config_version = 1\n[query]\n{settings}\n");
                std::fs::write(directory.join("threads.toml"), config).unwrap();
                let outcome = host(&["--config", "threads.toml"], &[], false);
                assert_eq!(outcome.class, ExitClass::Clean, "{:?}", outcome.lines);
                let lines: Vec<_> = outcome
                    .lines
                    .iter()
                    .filter_map(|line| line.split_once("event=query_threads "))
                    .collect();
                assert_eq!(lines.len(), 1, "{:?}", outcome.lines);
                assert_eq!(lines[0].1, format!("{said}\n"));
            }
        },
    );
}

#[test]
fn a_startup_line_that_returns_an_error_refuses_the_service() {
    in_children(
        "a_startup_line_that_returns_an_error_refuses_the_service",
        45,
        |cases| {
            if cases.take() {
                let clean = host(&[], &[], false);
                assert_eq!(clean.class, ExitClass::Clean);
                assert_eq!(clean.lines.len(), CLEAN_LINES);
            }
            for fault in ERRORS {
                for line in STARTUP {
                    if !cases.take() {
                        continue;
                    }
                    let outcome = host(&[], &[(line, fault)], false);
                    assert_eq!(outcome.class, ExitClass::ServiceRefused, "{fault:?} {line}");
                    // The start stops there; one report of it follows, then the release of the
                    // database if it was acquired by then.
                    let released = usize::from(line > 0);
                    assert_eq!(outcome.reopened, line > 0, "{fault:?} {line}");
                    assert_eq!(outcome.lines.len(), line + 2 + released, "{fault:?} {line}");
                    assert_eq!(
                        outcome.lines.get(line + 2).map(String::as_str),
                        (released == 1).then_some(RELEASED),
                        "{fault:?} {line}"
                    );
                    // Each other line takes one write and one flush, and the log, where there is
                    // one, one flush as it closes.
                    let (writes, flushes) = fault.calls();
                    let others = line + 1 + released;
                    assert_eq!(
                        outcome.calls(),
                        (others + writes, others + flushes + released),
                        "{fault:?} {line}"
                    );
                    // Once the log is installed the report is a required line, with the id.
                    let run_id = if line > 0 {
                        format!(" run_id={ID}")
                    } else {
                        String::new()
                    };
                    assert_eq!(
                        outcome.lines[line + 1],
                        format!(
                            "engine_identity=rocksdb{run_id} event=failed exit=service_refused detail=logging error={} health=unknown\n",
                            fault.kind()
                        )
                    );
                }
            }
        },
    );
}

#[test]
fn interruptions_within_the_bound_are_ridden_out() {
    in_children(
        "interruptions_within_the_bound_are_ridden_out",
        61,
        |cases| {
            if cases.take() {
                let whole = host(&[], &[], false);
                let refused = host(&["unknown"], &[], false);
                // One flush more than the lines: the log's, as it closes.
                assert_eq!(whole.calls(), (CLEAN_LINES, CLEAN_LINES + 1));
                assert_eq!(refused.calls(), (2, 2));
                keep_lines("whole", &whole.lines);
                keep_lines("refused", &refused.lines);
            }
            let whole = kept_lines("whole", CLEAN_LINES);
            let refused = kept_lines("refused", 2);
            // With short writes the count starts over after each piece.
            for at_once in [usize::MAX, 3] {
                let writes = |lines: &[String]| -> usize {
                    let per_line = |line| if at_once == 3 { pieces(line) } else { 1 };
                    lines.iter().map(|line| per_line(line)).sum()
                };
                for times in [1, 3, 16] {
                    let more = times as usize;
                    // The start's lines, and the report of a refused command line.
                    for (arguments, lines, line, class) in [
                        (&[][..], &whole, STARTUP[0], ExitClass::Clean),
                        (&[], &whole, STARTUP[1], ExitClass::Clean),
                        (&[], &whole, STARTUP[2], ExitClass::Clean),
                        (&[], &whole, STARTUP[3], ExitClass::Clean),
                        (&["unknown"], &refused, 1, ExitClass::ConfigurationInvalid),
                    ] {
                        for (fault, extra) in [
                            (
                                Fault::WriteInterrupted(times),
                                (more * writes(&lines[line..=line]), 0),
                            ),
                            (Fault::FlushInterrupted(times), (0, more)),
                        ] {
                            if !cases.take() {
                                continue;
                            }
                            // A served run's log flushes once more, as it closes.
                            let logged = usize::from(arguments.is_empty());
                            let outcome = host_taking(at_once, arguments, &[(line, fault)], false);
                            assert_eq!(outcome.class, class, "{fault:?} {line}");
                            assert_eq!(&outcome.lines, lines, "{fault:?} {line}");
                            assert_eq!(
                                outcome.calls(),
                                (writes(lines) + extra.0, lines.len() + extra.1 + logged),
                                "{fault:?} {line} {at_once}"
                            );
                        }
                    }
                }
            }
        },
    );
}

#[test]
fn a_short_write_is_continued() {
    in_children("a_short_write_is_continued", 3, |cases| {
        if cases.take() {
            keep_lines("whole", &host(&[], &[], false).lines);
        }
        if cases.take() {
            let whole = kept_lines("whole", CLEAN_LINES);
            let pieces = host_taking(3, &[], &[], false);
            assert_eq!(pieces.class, ExitClass::Clean);
            assert_eq!(pieces.lines, whole);
            let writes = whole.iter().map(|line| self::pieces(line)).sum();
            assert_eq!(pieces.calls(), (writes, CLEAN_LINES + 1));
        }
        // A stream that takes nothing is an error, not a loop.
        if cases.take() {
            let nothing = host_taking(0, &[], &[], false);
            assert_eq!(nothing.class, ExitClass::ServiceRefused);
            assert_eq!(nothing.calls(), (2, 0));
        }
    });
}

#[test]
fn a_startup_line_that_panics_ends_the_run_as_a_panic() {
    in_children(
        "a_startup_line_that_panics_ends_the_run_as_a_panic",
        12,
        |cases| {
            for fault in PANICS {
                for line in STARTUP {
                    if !cases.take() {
                        continue;
                    }
                    let outcome = host(&[], &[(line, fault)], false);
                    assert_eq!(outcome.class, ExitClass::TaskPanicked, "{fault:?} {line}");
                    let released = usize::from(line > 0);
                    assert_eq!(outcome.reopened, line > 0, "{fault:?} {line}");
                    assert_eq!(outcome.lines.len(), line + 2 + released, "{fault:?} {line}");
                    assert_eq!(
                        outcome.lines.get(line + 2).map(String::as_str),
                        (released == 1).then_some(RELEASED),
                        "{fault:?} {line}"
                    );
                    let report = &outcome.lines[line + 1];
                    let run_id = if line > 0 {
                        format!(" run_id={ID}")
                    } else {
                        String::new()
                    };
                    assert!(
                        report.starts_with(&format!(
                            "engine_identity=rocksdb{run_id} event=failed exit=task_panicked detail=startup location="
                        )),
                        "{report}"
                    );
                    let location = report.rsplit_once("location=").unwrap().1;
                    assert!(location.starts_with("host_startup_faults.rs:"), "{report}");
                }
            }
        },
    );
}

#[test]
fn a_last_line_that_cannot_be_written_leaves_the_run_clean() {
    in_children(
        "a_last_line_that_cannot_be_written_leaves_the_run_clean",
        14,
        |cases| {
            for fault in ERRORS.into_iter().chain(PANICS) {
                if !cases.take() {
                    continue;
                }
                let outcome = host(&[], &[(CLEAN_LINES - 1, fault)], false);
                // The start does not depend on it, and nothing is said after it.
                assert_eq!(outcome.class, ExitClass::Clean, "{fault:?}");
                assert_eq!(outcome.lines.len(), CLEAN_LINES, "{fault:?}");
                let (writes, flushes) = fault.calls();
                let others = CLEAN_LINES - 1;
                // The log's flush as it closes is one more.
                assert_eq!(
                    outcome.calls(),
                    (others + writes, others + flushes + 1),
                    "{fault:?}"
                );
                assert!(outcome.reopened, "{fault:?}");
            }
        },
    );
}

#[test]
fn a_report_that_cannot_be_written_keeps_the_class_and_is_not_repeated() {
    in_child(
        "a_report_that_cannot_be_written_keeps_the_class_and_is_not_repeated",
        || {
            for report in ERRORS.into_iter().chain(PANICS) {
                // A refused command line: the start is written, its report fails.
                let refused = host(&["unknown"], &[(1, report)], false);
                assert_eq!(refused.class, ExitClass::ConfigurationInvalid, "{report:?}");
                assert_eq!(refused.lines.len(), 2, "{report:?}");
                // The start takes one call of each, and the report is given up, not repeated.
                let (writes, flushes) = report.calls();
                assert_eq!(refused.calls(), (1 + writes, 1 + flushes), "{report:?}");
                for (first, class) in [
                    (Fault::WriteError, ExitClass::ServiceRefused),
                    (Fault::WritePanic, ExitClass::TaskPanicked),
                ] {
                    let outcome = host(&[], &[(0, first), (1, report)], false);
                    assert_eq!(outcome.class, class, "{first:?} then {report:?}");
                    assert_eq!(outcome.lines.len(), 2, "{first:?} then {report:?}");
                    // The failed first line was never flushed.
                    assert_eq!(
                        outcome.calls(),
                        (1 + writes, flushes),
                        "{first:?} then {report:?}"
                    );
                }
            }
        },
    );
}

#[test]
fn a_stream_that_panics_on_release_changes_nothing() {
    in_child("a_stream_that_panics_on_release_changes_nothing", || {
        for (arguments, faults, class) in [
            (&[][..], vec![], ExitClass::Clean),
            (&["unknown"], vec![], ExitClass::ConfigurationInvalid),
            (&[], vec![(0, Fault::WriteError)], ExitClass::ServiceRefused),
            (&[], vec![(0, Fault::WritePanic)], ExitClass::TaskPanicked),
        ] {
            assert_eq!(host(arguments, &faults, true).class, class);
        }
    });
}
