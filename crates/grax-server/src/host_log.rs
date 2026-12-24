//! A host's log sink, closed on a thread of its own, so that once the sink is attached to it no
//! caller waits for the log without limit.

use std::io::{self, Write};
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::{mpsc, Arc};
use std::time::Duration;

use grax::log::LogSink;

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

/// A thread waiting to close a log sink, started before there is one.
#[derive(Debug)]
pub struct LogCloser {
    sink: mpsc::Sender<LogSink>,
    close: mpsc::Sender<()>,
    closed: mpsc::Receiver<()>,
}

impl LogCloser {
    /// Start the closing thread. Start it before building the sink, so that failing here leaves
    /// nothing to clean up.
    ///
    /// Building a [`LogSink`] still panics if the sink's own thread cannot be started; unwinding
    /// past the closer ends its thread.
    pub fn start() -> io::Result<Self> {
        let (sink, sinks) = mpsc::channel::<LogSink>();
        let (close, close_requests) = mpsc::channel::<()>();
        let (done, closed) = mpsc::channel();
        std::thread::Builder::new()
            .name("grax-log-closer".into())
            .spawn(move || {
                let Ok(sink) = sinks.recv() else { return };
                // A request, or the loss of everything that could make one.
                let _ = close_requests.recv();
                sink.shutdown();
                let _ = done.send(());
            })?;
        Ok(Self {
            sink,
            close,
            closed,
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
        if let Err(mpsc::SendError(sink)) = self.sink.send(sink) {
            // Dropping it here would join its thread on the caller, without limit.
            std::mem::forget(sink);
            return Err(LogAttachError);
        }
        Ok(HostLog {
            close: self.close,
            closed: self.closed,
            monitor,
            outcome: None,
        })
    }
}

/// A host's log sink and the thread that will close it. Dropping it starts the close and waits for
/// nothing.
#[derive(Debug)]
#[must_use = "dropping a host log closes it"]
pub struct HostLog {
    close: mpsc::Sender<()>,
    closed: mpsc::Receiver<()>,
    monitor: HostLogMonitor,
    outcome: Option<LogOutcome>,
}

impl HostLog {
    /// Stop the sink, write what it has queued, and wait at most `limit` for that.
    ///
    /// Events are dropped once the sink has stopped, and nothing logged after this call is
    /// guaranteed to be written. After [`LogOutcome::TimedOut`] a later call waits again; any other
    /// outcome is final and returned by every later call.
    pub fn close(&mut self, limit: Duration) -> LogOutcome {
        if let Some(outcome) = self.outcome {
            return outcome;
        }
        let _ = self.close.send(());
        let outcome = match self.closed.recv_timeout(limit) {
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

#[cfg(test)]
mod tests {
    use super::*;

    use grax::log::LogConfig;
    use grax_core::{MemoryGovernor, MemoryOwner};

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

    #[test]
    fn a_closer_dropped_without_a_sink_ends() {
        let LogCloser {
            sink,
            close: _close,
            closed,
        } = LogCloser::start().expect("start");
        drop(sink);
        assert_eq!(
            closed.recv_timeout(BOUND),
            Err(mpsc::RecvTimeoutError::Disconnected)
        );
    }

    #[test]
    fn a_lost_closing_thread_abandons_the_sink() {
        let (sink, _) = mpsc::channel();
        let (close, _) = mpsc::channel();
        let (_, closed) = mpsc::channel();
        let lost = LogCloser {
            sink,
            close,
            closed,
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
}
