//! The one process log of a run, over one of the host's streams. It is installed once the database
//! is open and closed before the database is. The lines the host must get written while it is open
//! are written here too, by the host itself.

use std::io::{self, Write};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, TryLockError};
use std::time::Duration;

use grax::log::{
    init_tracing_explicit_with_writer, LogConfig, TracingDestination, TracingFormat,
    TracingInitError,
};
use grax_core::MemoryGovernor;

use super::{ride_out, ExitClass, Failure};
use crate::bootstrap::ValidatedBootstrapPlan;
use crate::host_log::{HostLog, HostLogWriter, LogCloser, LogOutcome, LostLines};
use crate::panic_hook::ExecutionUnitPanicGuard;
use crate::ExecutionService;

/// One of the host's streams, shared between its diagnostics and the log writer. The lock is held
/// for one line or one call of the log at a time.
#[derive(Clone)]
pub(super) struct SharedStream(Arc<Mutex<Box<dyn Write + Send>>>);

impl SharedStream {
    pub(super) fn new(stream: Box<dyn Write + Send>) -> Self {
        Self(Arc::new(Mutex::new(stream)))
    }

    /// Poisoned only by a panic of the stream itself, which is as usable afterwards as before.
    pub(super) fn lock(&self) -> MutexGuard<'_, Box<dyn Write + Send>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The stream, unless another thread is inside it.
    pub(super) fn try_lock(&self) -> Option<MutexGuard<'_, Box<dyn Write + Send>>> {
        match self.0.try_lock() {
            Ok(stream) => Some(stream),
            Err(TryLockError::Poisoned(poisoned)) => Some(poisoned.into_inner()),
            Err(TryLockError::WouldBlock) => None,
        }
    }
}

/// What the log writer writes to.
struct LogStream(SharedStream);

impl LogStream {
    /// One call of the caller's stream, its panic unsaid. An interrupted call is tried again a
    /// bounded number of times here, as whoever calls this would repeat it for ever. The caller's
    /// error goes no further.
    fn call<T>(&mut self, mut call: impl FnMut(&mut dyn Write) -> io::Result<T>) -> io::Result<T> {
        let _guard = ExecutionUnitPanicGuard::new();
        let mut stream = self.0.lock();
        let mut interruptions = 0;
        loop {
            match call(stream.as_mut()) {
                Ok(done) => return Ok(done),
                Err(error) => ride_out(error.kind(), &mut interruptions)
                    .map_err(|_| io::Error::from(io::ErrorKind::Other))?,
            }
        }
    }
}

impl Write for LogStream {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.call(|stream| stream.write(bytes))
    }

    fn flush(&mut self) -> io::Result<()> {
        self.call(|stream| stream.flush())
    }
}

/// The lines written to the log destination and to standard error while the log is open. No filter
/// or queue of the log touches them.
pub(super) struct RequiredLines {
    run_id: String,
    format: TracingFormat,
    /// The log's stream where that is not the error stream.
    pub(super) destination: Option<SharedStream>,
}

impl RequiredLines {
    /// For one run, with an id of its own. Without one no required line can be written.
    pub(super) fn new(
        plan: &ValidatedBootstrapPlan,
        output: &SharedStream,
        file: Option<Box<dyn Write + Send>>,
    ) -> Result<Self, Failure> {
        let mut bytes = [0_u8; 16];
        getrandom::getrandom(&mut bytes).map_err(|_| refused(format_args!("RunId")))?;
        let destination = match (file, plan.tracing_config().destination()) {
            (Some(file), _) => Some(SharedStream::new(file)),
            (None, TracingDestination::Stderr) => None,
            (None, TracingDestination::Stdout) => Some(output.clone()),
        };
        Ok(Self {
            run_id: format!("{:032x}", u128::from_ne_bytes(bytes)),
            format: plan.tracing_config().format(),
            destination,
        })
    }

    /// `fields`, `key=value` words, as one line of the configured format. Every value here is a
    /// bounded name or number, with no space, quote or backslash.
    pub(super) fn line(&self, engine: &str, fields: &str) -> String {
        let run_id = &self.run_id;
        match self.format {
            TracingFormat::Compact => {
                format!("engine_identity={engine} run_id={run_id} {fields}\n")
            }
            TracingFormat::Json => {
                let mut line = format!(r#"{{"engine_identity":"{engine}","run_id":"{run_id}""#);
                for (key, value) in fields.split_whitespace().filter_map(|f| f.split_once('=')) {
                    line.push_str(&format!(r#","{key}":"{value}""#));
                }
                line.push_str("}\n");
                line
            }
        }
    }
}

/// The installed log, and how long its close may take.
pub(super) struct Logging {
    log: HostLog,
    limit: Duration,
}

impl Logging {
    /// Count the lines a log file loses with what the log itself drops.
    pub(super) fn watch_file(&mut self, lost: LostLines) {
        self.log.watch_file(lost);
    }

    /// Give the log to `service`, whose shutdown then closes it. It comes back if the service
    /// does not take it, which one started hosted and not yet shut down always does.
    pub(super) fn hand_over(self, service: &ExecutionService) -> Option<Self> {
        let Self { log, limit } = self;
        service
            .adopt_host_log(log)
            .err()
            .map(|log| Self { log, limit })
    }

    /// Write what is queued and stop the log, waiting at most the configured time.
    pub(super) fn close(mut self) -> LogOutcome {
        self.log.close(self.limit)
    }
}

/// Install the process log over `file`, or else the stream the configuration names. A process
/// takes one: a second installation is refused.
pub(super) fn install(
    plan: &ValidatedBootstrapPlan,
    governor: &MemoryGovernor,
    output: &SharedStream,
    error: &SharedStream,
    file: Option<Box<dyn Write + Send>>,
) -> Result<Logging, Failure> {
    let closer = LogCloser::start().map_err(|error| refused(error.kind()))?;
    let stream = match (file, plan.tracing_config().destination()) {
        (Some(file), _) => SharedStream::new(file),
        (None, TracingDestination::Stderr) => error.clone(),
        (None, TracingDestination::Stdout) => output.clone(),
    };
    let (writer, monitor) = HostLogWriter::new(LogStream(stream));
    let sink = init_tracing_explicit_with_writer(
        governor,
        LogConfig::default(),
        plan.tracing_config(),
        writer,
    )
    .map_err(|error| match error {
        TracingInitError::ResourceLimit(_) => refused(format_args!("ResourceLimit")),
        TracingInitError::AlreadyInitialized => refused(format_args!("AlreadyInitialized")),
    })?;
    let log = closer
        .attach(sink, monitor)
        .map_err(|error| refused(format_args!("{error:?}")))?;
    Ok(Logging {
        log,
        limit: plan.shutdown_limits().log_join(),
    })
}

fn refused(variant: impl std::fmt::Debug) -> Failure {
    Failure::new("logging", variant).with_class(ExitClass::ServiceRefused)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Interrupts `left` calls, then takes everything.
    struct Interrupting {
        left: u32,
        calls: Arc<Mutex<u32>>,
    }

    impl Interrupting {
        fn call(&mut self) -> io::Result<()> {
            *self.calls.lock().unwrap() += 1;
            if self.left > 0 {
                self.left -= 1;
                return Err(io::ErrorKind::Interrupted.into());
            }
            Ok(())
        }
    }

    impl Write for Interrupting {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.call().map(|()| bytes.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            self.call()
        }
    }

    #[test]
    fn a_required_line_keeps_every_field_in_both_formats() {
        let fields = "event=failed exit=task_panicked detail=startup location=host.rs:7";
        for (format, expected) in [
            (
                TracingFormat::Compact,
                "engine_identity=e run_id=9 event=failed exit=task_panicked detail=startup \
                 location=host.rs:7\n",
            ),
            (
                TracingFormat::Json,
                "{\"engine_identity\":\"e\",\"run_id\":\"9\",\"event\":\"failed\",\
                 \"exit\":\"task_panicked\",\"detail\":\"startup\",\"location\":\"host.rs:7\"}\n",
            ),
        ] {
            let required = RequiredLines {
                run_id: "9".to_owned(),
                format,
                destination: None,
            };
            assert_eq!(required.line("e", fields), expected);
        }
    }

    #[test]
    fn interrupted_log_calls_are_ridden_out_to_the_bound() {
        for (interruptions, taken, calls) in
            [(16, true, 17), (17, false, 17), (u32::MAX, false, 17)]
        {
            for flush in [false, true] {
                let seen = Arc::new(Mutex::new(0));
                let mut stream = LogStream(SharedStream::new(Box::new(Interrupting {
                    left: interruptions,
                    calls: seen.clone(),
                })));
                let result = if flush {
                    stream.flush()
                } else {
                    stream.write_all(b"event")
                };
                assert_eq!(result.is_ok(), taken, "{interruptions} {flush}");
                if let Err(error) = result {
                    assert_eq!(error.kind(), io::ErrorKind::Other);
                }
                assert_eq!(*seen.lock().unwrap(), calls, "{interruptions} {flush}");
            }
        }
    }
}
