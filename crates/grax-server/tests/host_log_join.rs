//! Closing a host's log sink: what is reported, and that no caller waits past its limit.

use std::io::{self, Write};
use std::path::Path;
use std::sync::{mpsc, Arc, Mutex};
use std::time::{Duration, Instant};

use grax::log::{
    init_tracing_explicit_with_writer, LogConfig, LogSink, TracingConfig, TracingDestination,
    TracingFormat,
};
use grax::Database;
use grax_core::{MemoryGovernor, MemoryOwner};
use grax_server::{
    shutdown, ExecutionService, FailureCause, HostLog, HostLogWriter, HostedOptions, LogCloser,
    LogOutcome, ReleaseStatus, ServerConfig, ShutdownReport, ShutdownStep, StepOutcome,
};
use grax_testkit::{TemporaryCleanupAuthority, TemporaryDatabaseTarget};

const BOUND: Duration = Duration::from_secs(60);
/// A limit that is expected to pass.
const SHORT: Duration = Duration::from_millis(200);

/// Run `scenario` on its own thread, so a close that never returns fails the test instead of
/// hanging it.
fn bounded(scenario: impl FnOnce() + Send + 'static) {
    let (done_tx, done) = mpsc::channel::<()>();
    let runner = std::thread::spawn(move || {
        let _done = done_tx;
        scenario();
    });
    assert_eq!(
        done.recv_timeout(BOUND),
        Err(mpsc::RecvTimeoutError::Disconnected),
        "scenario did not finish"
    );
    if let Err(payload) = runner.join() {
        std::panic::resume_unwind(payload);
    }
}

fn governor() -> MemoryGovernor {
    MemoryGovernor::new(256 << 20)
}

fn reserved(governor: &MemoryGovernor) -> usize {
    governor.in_use_by(MemoryOwner::Logging)
}

/// Build a sink over `out` and attach it. `queued` is sent through a writer dropped before this
/// returns.
fn host_log(
    governor: &MemoryGovernor,
    out: impl Write + Send + 'static,
    queued: &[&str],
) -> HostLog {
    let closer = LogCloser::start().expect("closer");
    let (writer, monitor) = HostLogWriter::new(out);
    let sink = LogSink::with_writer(governor, LogConfig::default(), writer).expect("sink");
    let mut queue = sink.writer();
    for line in queued {
        queue.write_all(line.as_bytes()).expect("enqueue");
    }
    drop(queue);
    closer.attach(sink, monitor).expect("attach")
}

#[derive(Clone, Default)]
struct Buffer(Arc<Mutex<Vec<u8>>>);

impl Buffer {
    fn text(&self) -> String {
        String::from_utf8(self.0.lock().expect("buffer").clone()).expect("utf8")
    }
}

impl Write for Buffer {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0.lock().expect("buffer").extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// A writer that waits in `write` until its [`Latch`] is dropped.
struct Blocked {
    entered: mpsc::Sender<()>,
    release: mpsc::Receiver<()>,
}

/// Opens a [`Blocked`] writer when dropped, so a failing test never leaves its thread parked.
struct Latch {
    entered: mpsc::Receiver<()>,
    _release: mpsc::Sender<()>,
}

fn blocked() -> (Blocked, Latch) {
    let (entered_tx, entered) = mpsc::channel();
    let (release_tx, release) = mpsc::channel();
    (
        Blocked {
            entered: entered_tx,
            release,
        },
        Latch {
            entered,
            _release: release_tx,
        },
    )
}

impl Write for Blocked {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let _ = self.entered.send(());
        let _ = self.release.recv();
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// What each call of a scripted writer does.
#[derive(Clone, Copy)]
enum Step {
    Accept,
    Fail(io::ErrorKind),
    Refuse,
    Panic,
}

struct Scripted {
    writes: Vec<Step>,
    flush: Step,
}

/// A writer whose own `write_all` gives up on an interruption instead of retrying it.
struct GivesUp;

impl Write for GivesUp {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        Ok(buf.len())
    }

    fn write_all(&mut self, _buf: &[u8]) -> io::Result<()> {
        Err(io::ErrorKind::Interrupted.into())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

struct PanicsOnDrop;

impl Write for PanicsOnDrop {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl Drop for PanicsOnDrop {
    fn drop(&mut self) {
        panic!("scripted drop panic");
    }
}

fn outcome_over(out: impl Write + Send + 'static) -> LogOutcome {
    let governor = governor();
    let mut log = host_log(&governor, out, &["one\n", "two\n"]);
    let outcome = log.close(BOUND);
    assert_eq!(log.close(Duration::ZERO), outcome, "the outcome is kept");
    assert_eq!(reserved(&governor), 0);
    outcome
}

impl Write for Scripted {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let step = if self.writes.is_empty() {
            Step::Accept
        } else {
            self.writes.remove(0)
        };
        match step {
            Step::Accept => Ok(buf.len()),
            Step::Fail(kind) => Err(kind.into()),
            Step::Refuse => Ok(0),
            Step::Panic => panic!("scripted write panic"),
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        match self.flush {
            Step::Fail(kind) => Err(kind.into()),
            Step::Panic => panic!("scripted flush panic"),
            Step::Accept | Step::Refuse => Ok(()),
        }
    }
}

fn closed_over(writes: &[Step], flush: Step) -> LogOutcome {
    outcome_over(Scripted {
        writes: writes.to_vec(),
        flush,
    })
}

#[test]
fn a_closed_log_has_written_everything_and_released_its_reservation() {
    bounded(|| {
        let governor = governor();
        let buffer = Buffer::default();
        let mut log = host_log(&governor, buffer.clone(), &["one\n", "two\n"]);
        assert!(reserved(&governor) > 0);

        assert_eq!(log.close(BOUND), LogOutcome::Completed);
        assert_eq!(buffer.text(), "one\ntwo\n");
        assert_eq!(reserved(&governor), 0);
        assert_eq!(log.close(Duration::ZERO), LogOutcome::Completed);
    });
}

#[test]
fn the_installed_dispatch_does_not_keep_the_log_open() {
    bounded(|| {
        let governor = governor();
        let buffer = Buffer::default();
        let closer = LogCloser::start().expect("closer");
        let (writer, monitor) = HostLogWriter::new(buffer.clone());
        let config = TracingConfig::new("info", TracingFormat::Compact, TracingDestination::Stderr)
            .expect("tracing policy");
        let sink =
            init_tracing_explicit_with_writer(&governor, LogConfig::default(), &config, writer)
                .expect("install");
        let mut log = closer.attach(sink, monitor).expect("attach");
        // Time for a closing thread that did not wait to be asked to show itself.
        std::thread::sleep(SHORT);
        assert!(reserved(&governor) > 0, "the sink closed unasked");
        tracing::info!("before the close");

        assert_eq!(log.close(BOUND), LogOutcome::Completed);
        tracing::info!("after the close");

        let text = buffer.text();
        assert!(text.contains("before the close"), "{text}");
        assert!(!text.contains("after the close"), "{text}");
    });
}

#[test]
fn a_blocked_writer_times_out_and_keeps_its_reservation() {
    bounded(|| {
        let governor = governor();
        let (out, latch) = blocked();
        let mut log = host_log(&governor, out, &["one\n"]);
        latch.entered.recv_timeout(BOUND).expect("writing");

        let started = Instant::now();
        assert_eq!(log.close(SHORT), LogOutcome::TimedOut);
        assert!(started.elapsed() >= SHORT);
        assert!(reserved(&governor) > 0);
        assert_eq!(log.close(Duration::ZERO), LogOutcome::TimedOut);

        drop(latch);
        assert_eq!(log.close(BOUND), LogOutcome::Completed);
        assert_eq!(reserved(&governor), 0);
    });
}

#[test]
fn write_and_flush_errors_are_reported() {
    bounded(|| {
        use io::ErrorKind::{BrokenPipe, Interrupted};
        let accept = Step::Accept;

        assert_eq!(
            closed_over(&[Step::Fail(BrokenPipe)], accept),
            LogOutcome::Failed
        );
        assert_eq!(closed_over(&[Step::Refuse], accept), LogOutcome::Failed);
        assert_eq!(closed_over(&[], Step::Fail(BrokenPipe)), LogOutcome::Failed);
        assert_eq!(
            closed_over(&[Step::Fail(Interrupted)], accept),
            LogOutcome::Completed
        );
        // Nothing retries these two.
        assert_eq!(
            closed_over(&[], Step::Fail(Interrupted)),
            LogOutcome::Failed
        );
        assert_eq!(outcome_over(GivesUp), LogOutcome::Failed);
    });
}

#[test]
fn a_writer_panic_is_reported_over_an_earlier_error() {
    bounded(|| {
        let fail = Step::Fail(io::ErrorKind::BrokenPipe);
        let accept = Step::Accept;

        assert_eq!(closed_over(&[Step::Panic], accept), LogOutcome::Panicked);
        assert_eq!(
            closed_over(&[fail, Step::Panic], accept),
            LogOutcome::Panicked
        );
        assert_eq!(closed_over(&[fail], Step::Panic), LogOutcome::Panicked);
        assert_eq!(outcome_over(PanicsOnDrop), LogOutcome::Panicked);
    });
}

#[test]
fn a_kept_sink_writer_keeps_the_log_open() {
    bounded(|| {
        let governor = governor();
        let closer = LogCloser::start().expect("closer");
        let (writer, monitor) = HostLogWriter::new(io::sink());
        let sink = LogSink::with_writer(&governor, LogConfig::default(), writer).expect("sink");
        let kept = sink.writer();
        let mut log = closer.attach(sink, monitor).expect("attach");

        assert_eq!(log.close(SHORT), LogOutcome::TimedOut);
        assert!(reserved(&governor) > 0);

        drop(kept);
        assert_eq!(log.close(BOUND), LogOutcome::Completed);
        assert_eq!(reserved(&governor), 0);
    });
}

#[test]
fn dropping_a_log_over_a_blocked_writer_does_not_wait() {
    bounded(|| {
        let governor = governor();
        let (out, latch) = blocked();
        let log = host_log(&governor, out, &["one\n"]);
        latch.entered.recv_timeout(BOUND).expect("writing");

        // The latch is still closed, so a join here would never return; the bound also catches a
        // wait with a limit of its own.
        let started = Instant::now();
        drop(log);
        assert!(started.elapsed() < Duration::from_secs(2));
        assert!(reserved(&governor) > 0);

        drop(latch);
        // Nothing is left to wait on: the reservation returns once the sink has been closed.
        let deadline = Instant::now() + BOUND / 2;
        while reserved(&governor) > 0 {
            assert!(Instant::now() < deadline, "the sink was never closed");
            std::thread::sleep(Duration::from_millis(5));
        }
    });
}

/// The wait for a log that is meant to be given up on. A healthy log closes well inside it.
const LOG_JOIN: Duration = Duration::from_secs(2);
/// The wait where no log is meant to be given up on, so that load alone fails nothing.
const PATIENT: Duration = Duration::from_secs(30);

/// Run `scenario` with a new database, removed once everything opened from it has been dropped.
fn over_a_database(tag: &'static str, scenario: impl FnOnce(Database, &Path) + Send + 'static) {
    bounded(move || {
        let cleanup = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve(&format!("host-log-{tag}"))
                .expect("reserve temporary database"),
        );
        let path = cleanup.path().expect("reserved path");
        scenario(Database::create(&path).expect("create database"), &path);
        cleanup.checked_cleanup().expect("clean up");
    });
}

fn hosted(db: Database, log_join: Duration) -> Arc<ExecutionService> {
    let mut options = HostedOptions::default();
    options.deadlines.log_join = log_join;
    ExecutionService::start_hosted(db, ServerConfig::default(), options).expect("hosted start")
}

fn shut_down(service: &Arc<ExecutionService>) -> ShutdownReport {
    tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("runtime")
        .block_on(shutdown(Arc::clone(service)))
        .expect("shutdown runs")
}

fn log_step(report: &ShutdownReport) -> StepOutcome {
    report
        .step_outcomes()
        .iter()
        .find(|(step, _)| *step == ShutdownStep::JoinLog)
        .expect("the log step")
        .1
}

fn logs(report: &ShutdownReport) -> (LogOutcome, LogOutcome) {
    let outcomes = report.log_outcomes().expect("the logs were closed");
    (outcomes.service, outcomes.host)
}

#[test]
fn shutdown_closes_the_adopted_log() {
    over_a_database("adopted", |db, _| {
        let governor = governor();
        let buffer = Buffer::default();
        let service = hosted(db, PATIENT);
        service
            .adopt_host_log(host_log(&governor, buffer.clone(), &["one\n"]))
            .expect("adopted");

        let report = shut_down(&service);

        assert_eq!(log_step(&report), StepOutcome::Completed);
        assert_eq!(
            logs(&report),
            (LogOutcome::Completed, LogOutcome::Completed)
        );
        assert_eq!(buffer.text(), "one\n");
        assert_eq!(reserved(&governor), 0);
    });
}

#[test]
fn a_service_with_no_host_log_reports_it_absent() {
    over_a_database("absent", |db, _| {
        let report = shut_down(&hosted(db, PATIENT));

        assert_eq!(log_step(&report), StepOutcome::Completed);
        assert_eq!(logs(&report), (LogOutcome::Completed, LogOutcome::Absent));
    });
}

#[test]
fn a_log_that_cannot_be_adopted_is_given_back() {
    over_a_database("given-back", |db, path| {
        let governor = governor();
        let offer = |service: &ExecutionService| {
            service.adopt_host_log(host_log(&governor, io::sink(), &[]))
        };
        let assert_given_back = |refused: Result<(), HostLog>| {
            let mut log = refused.expect_err("refused");
            assert_eq!(log.close(BOUND), LogOutcome::Completed);
        };

        let service = hosted(db, PATIENT);
        offer(&service).expect("the first is adopted");
        assert_given_back(offer(&service));
        shut_down(&service);
        assert_given_back(offer(&service));
        drop(service);

        let after = hosted(Database::open(path).expect("reopen"), PATIENT);
        shut_down(&after);
        assert_given_back(offer(&after));
        drop(after);

        // An embedded service closes no host log, so it takes none, before or after shutdown.
        let embedded = ExecutionService::start(
            Database::open(path).expect("reopen"),
            ServerConfig::default(),
        )
        .expect("embedded start");
        assert_given_back(offer(&embedded));
        assert_eq!(shut_down(&embedded).log_outcomes(), None);
        assert_given_back(offer(&embedded));
    });
}

#[test]
fn a_blocked_host_log_times_out_the_log_step() {
    over_a_database("blocked", |db, _| {
        let governor = governor();
        let (out, latch) = blocked();
        let service = hosted(db, LOG_JOIN);
        service
            .adopt_host_log(host_log(&governor, out, &["one\n"]))
            .expect("adopted");
        latch.entered.recv_timeout(BOUND).expect("writing");

        let report = shut_down(&service);

        assert_eq!(log_step(&report), StepOutcome::TimedOut);
        assert_eq!(logs(&report), (LogOutcome::Completed, LogOutcome::TimedOut));
        assert!(matches!(
            report.release_status(),
            Some(ReleaseStatus::Released { .. })
        ));
        assert!(reserved(&governor) > 0);

        drop(latch);
        let deadline = Instant::now() + BOUND / 2;
        while reserved(&governor) > 0 {
            assert!(Instant::now() < deadline, "the sink was never closed");
            std::thread::sleep(Duration::from_millis(5));
        }
    });
}

#[test]
fn a_failing_host_log_fails_the_log_step() {
    for (tag, step, expected) in [
        (
            "write-error",
            Step::Fail(io::ErrorKind::BrokenPipe),
            LogOutcome::Failed,
        ),
        ("write-panic", Step::Panic, LogOutcome::Panicked),
    ] {
        over_a_database(tag, move |db, _| {
            let governor = governor();
            let out = Scripted {
                writes: vec![step],
                flush: Step::Accept,
            };
            let service = hosted(db, PATIENT);
            service
                .adopt_host_log(host_log(&governor, out, &["one\n"]))
                .expect("adopted");

            let report = shut_down(&service);

            assert_eq!(
                log_step(&report),
                StepOutcome::Failed(FailureCause::LogFailed)
            );
            assert_eq!(logs(&report), (LogOutcome::Completed, expected));
        });
    }
}

#[test]
fn a_refused_log_over_a_blocked_writer_is_dropped_without_waiting() {
    over_a_database("refused-blocked", |db, _| {
        let governor = governor();
        let service = hosted(db, PATIENT);
        service
            .adopt_host_log(host_log(&governor, io::sink(), &[]))
            .expect("adopted");
        let (out, latch) = blocked();
        let second = host_log(&governor, out, &["one\n"]);
        latch.entered.recv_timeout(BOUND).expect("writing");

        let started = Instant::now();
        drop(service.adopt_host_log(second));
        assert!(started.elapsed() < Duration::from_secs(2));
        drop(latch);
    });
}
