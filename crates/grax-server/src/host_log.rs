//! Closing logs on threads of their own, so that no caller waits for a log without limit: a host's
//! sink once it is attached to such a thread, and the logs of a hosted service at shutdown.

use std::io::{self, Write};
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::{mpsc, Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use grax::log::{BoundedLogController, BoundedLogJoinError, DroppedEvents, LogSink};

use crate::lifecycle::ShutdownActionError;

/// The worst thing the writer has seen; a higher value outranks a lower one.
const WRITTEN: u8 = 0;
const FAILED: u8 = 1;
const PANICKED: u8 = 2;

/// What became of a log when it was closed.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum LogOutcome {
    /// Everything queued was handed to the writer and flushed without an error.
    Completed,
    /// A write or a flush failed, so some events may not have been written.
    Failed,
    /// The writer panicked.
    Panicked,
    /// The log did not close in time. It is still being closed, and holds its memory until it is.
    TimedOut,
    /// There was no log to close: a hosted service was given none.
    Absent,
}

/// The writer to build a host's [`LogSink`] over: it remembers a failure or a panic, which the sink
/// itself does not report.
#[derive(Debug)]
pub struct HostLogWriter<W> {
    inner: W,
    // Declared after `inner`: it is dropped later, and so also sees a panic in that drop.
    record: PanicMark,
}

/// The writer's end of the record. The sink's thread owns the writer, so unwinding that thread
/// drops this.
#[derive(Debug)]
struct PanicMark(Arc<AtomicU8>);

impl Drop for PanicMark {
    fn drop(&mut self) {
        if std::thread::panicking() {
            self.0.fetch_max(PANICKED, Ordering::Relaxed);
        }
    }
}

/// What one [`HostLogWriter`] has seen.
#[derive(Debug)]
pub struct HostLogMonitor {
    record: Arc<AtomicU8>,
}

impl<W: Write> HostLogWriter<W> {
    /// Wrap `inner`. The monitor goes to [`LogCloser::attach`] with the sink built over the writer.
    pub fn new(inner: W) -> (Self, HostLogMonitor) {
        let record = Arc::new(AtomicU8::new(WRITTEN));
        let monitor = HostLogMonitor {
            record: Arc::clone(&record),
        };
        let record = PanicMark(record);
        (Self { inner, record }, monitor)
    }

    fn failed(&self) {
        self.record.0.fetch_max(FAILED, Ordering::Relaxed);
    }

    /// For the calls the sink makes once and discards: any error of theirs loses events.
    fn note(&self, result: io::Result<()>) -> io::Result<()> {
        if result.is_err() {
            self.failed();
        }
        result
    }
}

impl<W: Write> Write for HostLogWriter<W> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let result = self.inner.write(buf);
        match &result {
            // Accepting nothing is no error here, but it is one to `write_all`.
            Ok(0) if !buf.is_empty() => self.failed(),
            // An interrupted `write` is retried by its caller, so it is not yet a failure.
            Err(error) if error.kind() != io::ErrorKind::Interrupted => self.failed(),
            _ => {}
        }
        result
    }

    fn write_all(&mut self, buf: &[u8]) -> io::Result<()> {
        let result = self.inner.write_all(buf);
        self.note(result)
    }

    fn flush(&mut self) -> io::Result<()> {
        let result = self.inner.flush();
        self.note(result)
    }
}

/// The closing thread could not take the sink. The sink was abandoned, not dropped: it keeps its
/// thread and its memory, and is never flushed.
#[derive(Debug)]
pub struct LogAttachError;

impl std::fmt::Display for LogAttachError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("the log closing thread is gone; the log sink was abandoned")
    }
}

impl std::error::Error for LogAttachError {}

/// A thread that is handed one value, closes it when asked and sends back what came of that.
struct Closer<T, R> {
    value: mpsc::Sender<T>,
    closing: Closing<R>,
}

/// The two ends that ask such a thread to close and hear its answer. Dropping them asks too.
#[derive(Debug)]
struct Closing<R> {
    request: mpsc::Sender<()>,
    result: mpsc::Receiver<R>,
}

impl<T: Send + 'static, R: Send + 'static> Closer<T, R> {
    fn start(close: fn(T) -> R) -> io::Result<Self> {
        let (value, values) = mpsc::channel::<T>();
        let (request, requests) = mpsc::channel::<()>();
        let (done, result) = mpsc::channel();
        std::thread::Builder::new()
            .name("grax-log-closer".into())
            .spawn(move || {
                let Ok(value) = values.recv() else { return };
                // A request, or the loss of everything that could make one.
                let _ = requests.recv();
                let _ = done.send(close(value));
            })?;
        Ok(Self {
            value,
            closing: Closing { request, result },
        })
    }

    /// Never blocks. Gives the value back if the thread is gone.
    fn hand(self, value: T) -> Result<Closing<R>, T> {
        match self.value.send(value) {
            Ok(()) => Ok(self.closing),
            Err(mpsc::SendError(value)) => Err(value),
        }
    }
}

impl<R> Closing<R> {
    fn wait(&mut self, limit: Duration) -> Result<R, mpsc::RecvTimeoutError> {
        let _ = self.request.send(());
        self.result.recv_timeout(limit)
    }
}

/// A thread waiting to close a log sink, started before there is one.
pub struct LogCloser {
    closer: Closer<LogSink, ()>,
}

impl std::fmt::Debug for LogCloser {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("LogCloser")
    }
}

impl LogCloser {
    /// Start the closing thread. Start it before building the sink, so that failing here leaves
    /// nothing to clean up.
    ///
    /// Building a [`LogSink`] still panics if the sink's own thread cannot be started; unwinding
    /// past the closer ends its thread.
    pub fn start() -> io::Result<Self> {
        Ok(Self {
            closer: Closer::start(LogSink::shutdown)?,
        })
    }

    /// Hand `sink` to the closing thread, with the monitor of the [`HostLogWriter`] it was built
    /// over. Never blocks.
    ///
    /// Keep no [`LogSink::writer`] clone: the log cannot close while one exists, and
    /// [`HostLog::close`] reports [`LogOutcome::TimedOut`] until it is dropped. A subscriber
    /// installed by `grax::log::init_tracing_explicit_with_writer` holds none; one installed by
    /// `grax::log::init_tracing` does.
    ///
    /// Only an attached sink is bounded. Dropping one before this call joins its thread on the
    /// caller without limit, and `init_tracing_explicit_with_writer` does that itself when it
    /// refuses to install.
    pub fn attach(self, sink: LogSink, monitor: HostLogMonitor) -> Result<HostLog, LogAttachError> {
        let dropped = sink.dropped_events();
        match self.closer.hand(sink) {
            Ok(closing) => Ok(HostLog {
                closing,
                dropped,
                monitor,
                outcome: None,
            }),
            Err(sink) => {
                // Dropping it here would join its thread on the caller, without limit.
                std::mem::forget(sink);
                Err(LogAttachError)
            }
        }
    }
}

/// A host's log sink and the thread that will close it. Dropping it starts the close and waits for
/// nothing.
#[derive(Debug)]
#[must_use = "dropping a host log closes it"]
pub struct HostLog {
    closing: Closing<()>,
    dropped: DroppedEvents,
    monitor: HostLogMonitor,
    outcome: Option<LogOutcome>,
}

impl HostLog {
    pub(crate) fn dropped_events(&self) -> DroppedEvents {
        self.dropped.clone()
    }

    /// Stop the sink, write what it has queued, and wait at most `limit` for that.
    ///
    /// Events are dropped once the sink has stopped, and nothing logged after this call is
    /// guaranteed to be written. After [`LogOutcome::TimedOut`] a later call waits again; any other
    /// outcome is final and returned by every later call.
    pub fn close(&mut self, limit: Duration) -> LogOutcome {
        if let Some(outcome) = self.outcome {
            return outcome;
        }
        let outcome = match self.closing.wait(limit) {
            Ok(()) => match self.monitor.record.load(Ordering::Relaxed) {
                WRITTEN => LogOutcome::Completed,
                FAILED => LogOutcome::Failed,
                _ => LogOutcome::Panicked,
            },
            Err(mpsc::RecvTimeoutError::Timeout) => return LogOutcome::TimedOut,
            Err(mpsc::RecvTimeoutError::Disconnected) => LogOutcome::Panicked,
        };
        self.outcome = Some(outcome);
        outcome
    }
}

/// What became of each log of a hosted service, at the log step of its shutdown or in the
/// [`LateClose`](crate::LateClose) that closed them.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub struct LogOutcomes {
    /// The service's own log.
    pub service: LogOutcome,
    /// The log given to [`ExecutionService::adopt_host_log`](crate::ExecutionService::adopt_host_log).
    pub host: LogOutcome,
}

impl LogOutcomes {
    /// How the log step ends.
    pub(crate) fn step_result(self) -> Result<(), ShutdownActionError> {
        let both = [self.service, self.host];
        if both.contains(&LogOutcome::TimedOut) {
            Err(ShutdownActionError::timed_out())
        } else if both.contains(&LogOutcome::Failed) || both.contains(&LogOutcome::Panicked) {
            Err(ShutdownActionError::new("a log did not close cleanly"))
        } else {
            Ok(())
        }
    }
}

fn close_controller(controller: Arc<Mutex<BoundedLogController>>) -> LogOutcome {
    // Poisoned only by a panic of whoever held it.
    let Ok(mut controller) = controller.lock() else {
        return LogOutcome::Panicked;
    };
    match controller.flush_and_join() {
        Ok(()) => LogOutcome::Completed,
        Err(BoundedLogJoinError::Panicked) => LogOutcome::Panicked,
        Err(_) => LogOutcome::Failed,
    }
}

/// The logs of a hosted service: its own controller, and the one its host may give it.
pub(crate) struct HostedLogs {
    limit: Duration,
    state: Mutex<HostedState>,
}

enum HostedState {
    Open {
        controller: Closing<LogOutcome>,
        host: Option<HostLog>,
    },
    Closing,
    Closed(LogOutcomes),
}

impl HostedLogs {
    /// Start the thread that will close `controller`, and give it that controller.
    pub(crate) fn start(
        controller: Arc<Mutex<BoundedLogController>>,
        limit: Duration,
    ) -> io::Result<Self> {
        let controller = Closer::start(close_controller)?
            .hand(controller)
            .map_err(|_| io::Error::other("the log closing thread is gone"))?;
        Ok(Self {
            limit,
            state: Mutex::new(HostedState::Open {
                controller,
                host: None,
            }),
        })
    }

    /// Keep `log` to be closed with the service's own, unless there is one already, the logs have
    /// been taken to be closed, or `too_late` says so.
    pub(crate) fn adopt(
        &self,
        log: HostLog,
        too_late: impl FnOnce() -> bool,
    ) -> Result<(), HostLog> {
        match &mut *self.lock() {
            HostedState::Open {
                host: slot @ None, ..
            } if !too_late() => {
                *slot = Some(log);
                Ok(())
            }
            _ => Err(log),
        }
    }

    /// Close both logs, waiting at most the limit for each. Does the work once; `None` only while
    /// another call is doing it.
    pub(crate) fn close(&self) -> Option<LogOutcomes> {
        let mut state = self.lock();
        let (mut controller, host) = match std::mem::replace(&mut *state, HostedState::Closing) {
            HostedState::Open { controller, host } => (controller, host),
            other => {
                // Put back under the same lock: another call's work is not to be touched.
                let outcomes = match other {
                    HostedState::Closed(outcomes) => Some(outcomes),
                    _ => None,
                };
                *state = other;
                return outcomes;
            }
        };
        drop(state);
        // No lock is held while waiting.
        let service = match controller.wait(self.limit) {
            Ok(outcome) => outcome,
            Err(mpsc::RecvTimeoutError::Timeout) => LogOutcome::TimedOut,
            Err(mpsc::RecvTimeoutError::Disconnected) => LogOutcome::Panicked,
        };
        let host = host.map_or(LogOutcome::Absent, |mut log| log.close(self.limit));
        let outcomes = LogOutcomes { service, host };
        *self.lock() = HostedState::Closed(outcomes);
        Some(outcomes)
    }

    /// Close both logs and say how the log step ends. A close still under way is not a success.
    pub(crate) fn close_step(&self) -> Result<(), ShutdownActionError> {
        self.close().map_or_else(
            || Err(ShutdownActionError::new("the logs are still being closed")),
            LogOutcomes::step_result,
        )
    }

    pub(crate) fn outcomes(&self) -> Option<LogOutcomes> {
        match *self.lock() {
            HostedState::Closed(outcomes) => Some(outcomes),
            _ => None,
        }
    }

    fn lock(&self) -> MutexGuard<'_, HostedState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::time::Instant;

    use grax::log::LogConfig;
    use grax::Database;
    use grax_core::{MemoryGovernor, MemoryOwner};
    use grax_testkit::{TemporaryCleanupAuthority, TemporaryDatabaseTarget};

    use crate::lifecycle::{
        DurableOp, Lifecycle, ShutdownReport, ShutdownStep, StepOutcome, TestGate,
    };
    use crate::read_executor::TestHook;
    use crate::writer::WriterHook;
    use crate::{ExecutionService, FailureCause, HostedOptions, ServerConfig};

    const BOUND: Duration = Duration::from_secs(60);

    /// The sink only calls `write_all`; a writer layered over this one may call `write`.
    #[test]
    fn a_write_that_accepts_nothing_is_a_failure() {
        let mut full = [0_u8; 1];
        let (mut writer, monitor) = HostLogWriter::new(&mut full[..]);
        assert_eq!(writer.write(b"").expect("empty"), 0);
        assert_eq!(writer.write(b"a").expect("fits"), 1);
        assert_eq!(monitor.record.load(Ordering::Relaxed), WRITTEN);
        assert_eq!(writer.write(b"b").expect("no room"), 0);
        assert_eq!(monitor.record.load(Ordering::Relaxed), FAILED);
    }

    fn closing_panics() {
        use crate::panic_hook::tests::{install_over_counter, MARKER};

        install_over_counter();
        let closer = Closer::<(), ()>::start(|()| panic!("{MARKER}")).expect("start");
        let mut closing = closer.hand(()).expect("handed over");
        assert_eq!(
            closing.wait(BOUND),
            Err(mpsc::RecvTimeoutError::Disconnected)
        );
    }

    #[test]
    fn a_panic_on_the_closing_thread_writes_one_line() {
        use crate::panic_hook::tests::{assert_one_line, in_child};

        if let Some(lines) = in_child(
            "host_log::tests::a_panic_on_the_closing_thread_writes_one_line",
            closing_panics,
        ) {
            assert_one_line(&lines, "grax-log-closer", "host_log.rs");
        }
    }

    #[test]
    fn a_closer_dropped_without_a_sink_ends() {
        let Closer { value, closing } = LogCloser::start().expect("start").closer;
        drop(value);
        assert_eq!(
            closing.result.recv_timeout(BOUND),
            Err(mpsc::RecvTimeoutError::Disconnected)
        );
    }

    #[test]
    fn a_lost_closing_thread_abandons_the_sink() {
        let (value, _) = mpsc::channel();
        let (request, _) = mpsc::channel();
        let (_, result) = mpsc::channel();
        let lost = LogCloser {
            closer: Closer {
                value,
                closing: Closing { request, result },
            },
        };
        let governor = MemoryGovernor::new(256 << 20);
        let (writer, monitor) = HostLogWriter::new(io::sink());
        let sink = LogSink::with_writer(&governor, LogConfig::default(), writer).expect("log sink");
        // A clone held across the call: a dropped sink would wait on it for ever.
        let _kept = sink.writer();

        let (done_tx, done) = mpsc::channel();
        std::thread::spawn(move || done_tx.send(lost.attach(sink, monitor).map(drop)));
        let attached = done.recv_timeout(BOUND).expect("attach returns");

        assert!(attached.is_err(), "{attached:?}");
        assert!(governor.in_use_by(MemoryOwner::Logging) > 0);
    }

    /// The wait for a log that is meant to be given up on. A healthy log closes well inside it.
    const LOG_JOIN: Duration = Duration::from_secs(2);

    #[derive(Clone, Copy, PartialEq)]
    enum At {
        Write,
        Flush,
    }

    #[derive(Clone, Copy)]
    enum Misbehaviour {
        /// Wait in that call until the [`Latch`] is dropped.
        Park(At),
        FailFlush,
        PanicInWrite,
    }

    struct Controlled {
        does: Misbehaviour,
        entered: mpsc::Sender<()>,
        release: mpsc::Receiver<()>,
    }

    struct Latch {
        entered: mpsc::Receiver<()>,
        _release: mpsc::Sender<()>,
    }

    fn controlled(does: Misbehaviour) -> (Controlled, Latch) {
        let (entered_tx, entered) = mpsc::channel();
        let (release_tx, release) = mpsc::channel();
        (
            Controlled {
                does,
                entered: entered_tx,
                release,
            },
            Latch {
                entered,
                _release: release_tx,
            },
        )
    }

    impl Controlled {
        fn at(&self, at: At) {
            if matches!(self.does, Misbehaviour::Park(parked) if parked == at) {
                let _ = self.entered.send(());
                let _ = self.release.recv();
            }
        }
    }

    impl Write for Controlled {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            if matches!(self.does, Misbehaviour::PanicInWrite) {
                panic!("scripted write panic");
            }
            self.at(At::Write);
            Ok(buf.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            if matches!(self.does, Misbehaviour::FailFlush) {
                return Err(io::ErrorKind::BrokenPipe.into());
            }
            self.at(At::Flush);
            Ok(())
        }
    }

    /// Removes the database on drop, so it is declared before whatever still uses it.
    struct Scratch(TemporaryCleanupAuthority);

    impl Drop for Scratch {
        fn drop(&mut self) {
            let removed = self.0.checked_cleanup();
            if !std::thread::panicking() {
                removed.expect("clean up temporary database");
            }
        }
    }

    /// A hosted service whose own log writes to `out`, with one event queued.
    struct Run {
        service: Arc<ExecutionService>,
        governor: MemoryGovernor,
        _scratch: Scratch,
    }

    fn run(tag: &str, out: Controlled, log_join: Duration) -> Run {
        let cleanup = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve(&format!("host-log-{tag}"))
                .expect("reserve temporary database"),
        );
        let db = Database::create(cleanup.path().expect("reserved path")).expect("create database");
        let governor = db.governor().clone();
        let controller = BoundedLogController::with_writer(&governor, LogConfig::default(), out)
            .expect("log controller");
        let mut event = controller.producer().expect("producer");
        event.write_all(b"event\n").expect("enqueue");
        drop(event);
        let mut options = HostedOptions::default();
        options.deadlines.log_join = log_join;
        let service = ExecutionService::start_hooked(
            db,
            ServerConfig::default(),
            TestHook::default(),
            WriterHook::default(),
            Lifecycle::new(),
            Some(options),
            Some(controller),
        )
        .expect("hosted start");
        Run {
            service,
            governor,
            _scratch: Scratch(cleanup),
        }
    }

    /// A host log over `out`, its sink reserved from `governor`, with one event queued.
    fn host_log(governor: &MemoryGovernor, out: Controlled) -> HostLog {
        let closer = LogCloser::start().expect("closer");
        let (writer, monitor) = HostLogWriter::new(out);
        let sink = LogSink::with_writer(governor, LogConfig::default(), writer).expect("sink");
        sink.writer().write_all(b"event\n").expect("enqueue");
        closer.attach(sink, monitor).expect("attach")
    }

    /// A writer that does nothing out of the ordinary: its latch is already gone.
    fn quiet() -> Controlled {
        controlled(Misbehaviour::Park(At::Flush)).0
    }

    fn shut_down(service: &Arc<ExecutionService>) -> mpsc::Receiver<ShutdownReport> {
        let service = Arc::clone(service);
        let (done_tx, done) = mpsc::channel();
        std::thread::spawn(move || {
            let report = tokio::runtime::Builder::new_current_thread()
                .build()
                .expect("runtime")
                .block_on(crate::shutdown(Arc::clone(&service)))
                .expect("shutdown runs");
            // Let go first: the receiver's side removes the database once this is answered.
            drop(service);
            done_tx.send(report)
        });
        done
    }

    fn log_step(report: &ShutdownReport) -> StepOutcome {
        report
            .step_outcomes()
            .iter()
            .find(|(step, _)| *step == ShutdownStep::JoinLog)
            .expect("the log step")
            .1
    }

    fn assert_logs(report: &ShutdownReport, service: LogOutcome, host: LogOutcome) {
        assert_eq!(report.log_outcomes(), Some(LogOutcomes { service, host }));
    }

    fn wait_until_released(governor: &MemoryGovernor) {
        let deadline = Instant::now() + BOUND;
        while governor.in_use_by(MemoryOwner::Logging) > 0 {
            assert!(Instant::now() < deadline, "the log was never closed");
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    #[test]
    fn two_blocked_logs_both_time_out() {
        let (own, own_latch) = controlled(Misbehaviour::Park(At::Write));
        let (host, host_latch) = controlled(Misbehaviour::Park(At::Write));
        let run = run("both-blocked", own, LOG_JOIN);
        let sinks = MemoryGovernor::new(256 << 20);
        run.service
            .adopt_host_log(host_log(&sinks, host))
            .expect("adopted");
        own_latch.entered.recv_timeout(BOUND).expect("writing");
        host_latch.entered.recv_timeout(BOUND).expect("writing");

        let started = Instant::now();
        let report = shut_down(&run.service)
            .recv_timeout(BOUND)
            .expect("shutdown returns");

        assert!(started.elapsed() >= LOG_JOIN * 2, "each has its own wait");
        assert_eq!(log_step(&report), StepOutcome::TimedOut);
        assert_logs(&report, LogOutcome::TimedOut, LogOutcome::TimedOut);
        assert!(run.governor.in_use_by(MemoryOwner::Logging) > 0);
        assert!(sinks.in_use_by(MemoryOwner::Logging) > 0);

        drop((own_latch, host_latch));
        wait_until_released(&run.governor);
        wait_until_released(&sinks);
    }

    #[test]
    fn a_blocked_controller_times_out_and_no_log_is_adopted_during_shutdown() {
        let (own, latch) = controlled(Misbehaviour::Park(At::Flush));
        let run = run("own-blocked", own, LOG_JOIN);
        let sinks = MemoryGovernor::new(256 << 20);
        let lifecycle = run.service.shutdown_coordinator().lifecycle();
        let commits = TestGate::new();
        let _open = OpenOnDrop(Arc::clone(&commits));
        lifecycle.arm_durable_fault(DurableOp::Commits, Some(Arc::clone(&commits)), false);

        let report = shut_down(&run.service);
        commits.wait_until_arrived();
        // Shutdown has begun, and the log step is still ahead.
        let early = run.service.adopt_host_log(host_log(&sinks, quiet()));
        assert!(early.is_err());
        commits.open();

        latch.entered.recv_timeout(BOUND).expect("closing");
        assert!(run
            .service
            .adopt_host_log(host_log(&sinks, quiet()))
            .is_err());
        let report = report.recv_timeout(BOUND).expect("shutdown returns");
        assert_eq!(log_step(&report), StepOutcome::TimedOut);
        assert_logs(&report, LogOutcome::TimedOut, LogOutcome::Absent);

        drop(latch);
        wait_until_released(&run.governor);
    }

    #[test]
    fn an_adopted_log_closes_beside_a_blocked_controller() {
        let (own, latch) = controlled(Misbehaviour::Park(At::Write));
        let run = run("host-beside", own, LOG_JOIN);
        let sinks = MemoryGovernor::new(256 << 20);
        run.service
            .adopt_host_log(host_log(&sinks, quiet()))
            .expect("adopted");
        latch.entered.recv_timeout(BOUND).expect("writing");

        let report = shut_down(&run.service)
            .recv_timeout(BOUND)
            .expect("shutdown returns");

        assert_eq!(log_step(&report), StepOutcome::TimedOut);
        assert_logs(&report, LogOutcome::TimedOut, LogOutcome::Completed);
        assert_eq!(sinks.in_use_by(MemoryOwner::Logging), 0);
        drop(latch);
        wait_until_released(&run.governor);
    }

    #[test]
    fn a_controller_failure_and_a_host_timeout_are_both_reported() {
        let (own, _own_latch) = controlled(Misbehaviour::FailFlush);
        let (host, host_latch) = controlled(Misbehaviour::Park(At::Write));
        let run = run("failed-and-blocked", own, LOG_JOIN);
        let sinks = MemoryGovernor::new(256 << 20);
        run.service
            .adopt_host_log(host_log(&sinks, host))
            .expect("adopted");
        host_latch.entered.recv_timeout(BOUND).expect("writing");

        let report = shut_down(&run.service)
            .recv_timeout(BOUND)
            .expect("shutdown returns");

        assert_eq!(log_step(&report), StepOutcome::TimedOut);
        assert_logs(&report, LogOutcome::Failed, LogOutcome::TimedOut);
        drop(host_latch);
        wait_until_released(&sinks);
    }

    #[test]
    fn a_controller_panic_is_reported() {
        let (own, _latch) = controlled(Misbehaviour::PanicInWrite);
        let run = run("own-panic", own, BOUND / 2);

        let report = shut_down(&run.service)
            .recv_timeout(BOUND)
            .expect("shutdown returns");

        assert_eq!(
            log_step(&report),
            StepOutcome::Failed(FailureCause::LogFailed)
        );
        assert_logs(&report, LogOutcome::Panicked, LogOutcome::Absent);
    }

    #[test]
    fn a_second_close_leaves_the_first_to_finish() {
        let (own, latch) = controlled(Misbehaviour::Park(At::Flush));
        let governor = MemoryGovernor::new(256 << 20);
        let controller = BoundedLogController::with_writer(&governor, LogConfig::default(), own)
            .expect("log controller");
        let logs = Arc::new(
            HostedLogs::start(Arc::new(Mutex::new(controller)), BOUND / 2).expect("closer"),
        );

        let first = Arc::clone(&logs);
        let (done_tx, done) = mpsc::channel();
        std::thread::spawn(move || done_tx.send(first.close()));
        latch.entered.recv_timeout(BOUND).expect("closing");

        assert_eq!(logs.close(), None);
        assert!(logs.close_step().is_err(), "not a success while under way");
        let expected = Some(LogOutcomes {
            service: LogOutcome::Completed,
            host: LogOutcome::Absent,
        });
        drop(latch);
        assert_eq!(done.recv_timeout(BOUND).expect("returns"), expected);
        assert_eq!(logs.close(), expected);
        assert_eq!(logs.outcomes(), expected);
        wait_until_released(&governor);
    }

    struct OpenOnDrop(Arc<TestGate>);

    impl Drop for OpenOnDrop {
        fn drop(&mut self) {
            self.0.open();
        }
    }
}
