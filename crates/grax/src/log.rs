//! Structured logging (ADR-028/054). A **dedicated in-process background writer thread** owns all
//! write I/O; calling threads only **enqueue** into a bounded channel. On saturation events are
//! **dropped and counted** (never block). Each event is capped at `max_log_event_bytes`
//! (truncation marker appended). A fixed [`MemoryOwner::Logging`] reservation covers the worst-case
//! channel bytes.
//!
//! P0C stands up the mechanism + field conventions; the full per-phase taxonomy is
//! P1/P4/P5's job.

use grax_core::resource::{MemoryGovernor, MemoryOwner, Reservation};
use std::fmt;
use std::io::{self, Write};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{sync_channel, SyncSender};
use std::sync::{Arc, Weak};
use std::thread::JoinHandle;

/// Shared event-field conventions that P1/P4/P5 emit against.
pub mod fields {
    /// Monotonic commit sequence (`commit_seq`, ADR-036).
    pub const COMMIT_SEQ: &str = "commit_seq";
    /// Request / correlation id for a server request.
    pub const REQUEST_ID: &str = "request_id";
    /// Marker attached to a field whose value was redacted (ADR-038).
    pub const REDACTED: &str = "<redacted>";
}

/// Logging configuration.
#[derive(Clone, Copy, Debug)]
pub struct LogConfig {
    /// Bounded channel depth (number of in-flight events before drop-and-count).
    pub channel_capacity: usize,
    /// Per-event byte ceiling; larger events are truncated with a marker.
    pub max_log_event_bytes: usize,
}

impl LogConfig {
    /// What a sink of this configuration reserves from the governor, at its worst: every channel
    /// slot holds a max-size event, plus a small thread overhead.
    pub fn reserved_bytes(&self) -> usize {
        self.channel_capacity
            .saturating_mul(self.max_log_event_bytes)
            .saturating_add(64 * 1024)
    }
}

impl Default for LogConfig {
    fn default() -> Self {
        LogConfig {
            channel_capacity: 4096,
            max_log_event_bytes: 16 * 1024,
        }
    }
}

/// The formatter selected for explicitly configured tracing output.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TracingFormat {
    /// Human-readable compact text.
    Compact,
    /// Structured JSON records.
    Json,
}

/// The process stream selected for the bounded logging sink.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TracingDestination {
    /// Standard error.
    Stderr,
    /// Standard output.
    Stdout,
}

/// A validated, process-state-independent tracing policy.
#[derive(Clone)]
pub struct TracingConfig {
    filter: tracing_subscriber::EnvFilter,
    format: TracingFormat,
    destination: TracingDestination,
    ansi: bool,
}

impl PartialEq for TracingConfig {
    fn eq(&self, other: &Self) -> bool {
        self.filter.to_string() == other.filter.to_string()
            && self.format == other.format
            && self.destination == other.destination
            && self.ansi == other.ansi
    }
}

impl Eq for TracingConfig {}

impl TracingConfig {
    /// Validate an explicit filter without consulting `RUST_LOG`.
    pub fn new(
        filter: &str,
        format: TracingFormat,
        destination: TracingDestination,
    ) -> Result<Self, TracingConfigError> {
        let filter = tracing_subscriber::EnvFilter::try_new(filter)
            .map_err(|_| TracingConfigError::InvalidFilter)?;
        Ok(Self {
            filter,
            format,
            destination,
            ansi: true,
        })
    }

    /// Write no terminal colour codes, as for a log that is kept in a file.
    pub fn without_ansi(mut self) -> Self {
        self.ansi = false;
        self
    }

    /// The selected formatter.
    pub fn format(&self) -> TracingFormat {
        self.format
    }

    /// The selected process stream.
    pub fn destination(&self) -> TracingDestination {
        self.destination
    }
}

impl fmt::Debug for TracingConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TracingConfig")
            .field("filter", &fields::REDACTED)
            .field("format", &self.format)
            .field("destination", &self.destination)
            .field("ansi", &self.ansi)
            .finish()
    }
}

/// Why an explicit tracing policy could not be validated.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum TracingConfigError {
    /// The supplied filter does not satisfy `tracing-subscriber`'s filter grammar.
    #[error("invalid tracing filter")]
    InvalidFilter,
}

/// Why explicit tracing initialization failed.
#[derive(Debug, thiserror::Error)]
pub enum TracingInitError {
    /// The bounded logging reservation does not fit.
    #[error(transparent)]
    ResourceLimit(#[from] grax_core::ResourceLimit),
    /// Another global tracing dispatcher was installed first.
    #[error("the global tracing subscriber is already initialized")]
    AlreadyInitialized,
}

const TRUNCATION_MARKER: &[u8] = b"...[grax:truncated]\n";

/// Reads the number of events a [`LogSink`] has dropped.
#[derive(Clone, Debug, Default)]
pub struct DroppedEvents(Arc<AtomicU64>);

impl DroppedEvents {
    /// Events dropped so far: its channel was full, or the sink had closed.
    pub fn count(&self) -> u64 {
        self.0.load(Ordering::Relaxed)
    }
}

/// A non-blocking log sink: a bounded channel drained by a dedicated writer thread.
pub struct LogSink {
    tx: Arc<SyncSender<Vec<u8>>>,
    dropped: Arc<AtomicU64>,
    cap: usize,
    _reservation: Reservation,
    join: Option<JoinHandle<()>>,
}

impl LogSink {
    /// Build a sink writing to stderr, reserving worst-case channel bytes from `governor`.
    /// Fails if the fixed reservation does not fit (impossible configuration rejected up front).
    pub fn new(
        governor: &MemoryGovernor,
        cfg: LogConfig,
    ) -> Result<LogSink, grax_core::ResourceLimit> {
        Self::with_writer(governor, cfg, io::stderr())
    }

    /// Build a sink for the explicitly selected process stream.
    pub fn for_destination(
        governor: &MemoryGovernor,
        cfg: LogConfig,
        destination: TracingDestination,
    ) -> Result<LogSink, grax_core::ResourceLimit> {
        let writer = select_destination_writer(
            destination,
            || Box::new(io::stderr()),
            || Box::new(io::stdout()),
        );
        Self::with_writer(governor, cfg, writer)
    }

    /// Build a sink writing to an arbitrary `Write + Send` target (tests use an in-memory buffer).
    pub fn with_writer<W: Write + Send + 'static>(
        governor: &MemoryGovernor,
        cfg: LogConfig,
        mut out: W,
    ) -> Result<LogSink, grax_core::ResourceLimit> {
        let reservation = governor.try_reserve(MemoryOwner::Logging, cfg.reserved_bytes())?;

        let (tx, rx) = sync_channel::<Vec<u8>>(cfg.channel_capacity);
        let join = std::thread::Builder::new()
            .name("grax-log-writer".into())
            .spawn(move || {
                // the ONLY thread that performs write I/O.
                for msg in rx {
                    let _ = out.write_all(&msg);
                }
                let _ = out.flush();
            })
            .expect("spawn log writer");

        Ok(LogSink {
            tx: Arc::new(tx),
            dropped: Arc::new(AtomicU64::new(0)),
            cap: cfg.max_log_event_bytes,
            _reservation: reservation,
            join: Some(join),
        })
    }

    /// Number of events dropped due to channel saturation.
    pub fn dropped(&self) -> u64 {
        self.dropped.load(Ordering::Relaxed)
    }

    /// The drop count, readable after the sink has been handed elsewhere.
    pub fn dropped_events(&self) -> DroppedEvents {
        DroppedEvents(Arc::clone(&self.dropped))
    }

    /// A cloneable writer that only **enqueues** (no write I/O on the calling thread). Suitable for
    /// `tracing_subscriber` via `.with_writer(move || sink.writer())`.
    pub fn writer(&self) -> ChannelWriter {
        ChannelWriter {
            tx: self.tx.as_ref().clone(),
            dropped: self.dropped.clone(),
            cap: self.cap,
        }
    }

    /// Drain and stop the writer thread (drops the primary sender; outstanding [`ChannelWriter`]
    /// clones must also be dropped for the thread to exit).
    pub fn shutdown(mut self) {
        // dropping self drops `tx`; join in Drop.
        if let Some(j) = self.join.take() {
            drop(std::mem::replace(
                &mut self.tx,
                Arc::new(sync_channel::<Vec<u8>>(1).0),
            ));
            let _ = j.join();
        }
    }
}

impl Drop for LogSink {
    fn drop(&mut self) {
        if let Some(j) = self.join.take() {
            // replace tx with a throwaway so the real one drops and the thread can end
            let (dead, _) = sync_channel::<Vec<u8>>(1);
            drop(std::mem::replace(&mut self.tx, Arc::new(dead)));
            let _ = j.join();
        }
    }
}

/// A writer that enqueues bytes into the bounded channel. `write` performs **no I/O** — it copies
/// (truncating at the cap) and `try_send`s; on a full channel it increments the drop counter and
/// returns success (never blocks the caller).
#[derive(Clone)]
pub struct ChannelWriter {
    tx: SyncSender<Vec<u8>>,
    dropped: Arc<AtomicU64>,
    cap: usize,
}

struct DispatchWriter {
    tx: Weak<SyncSender<Vec<u8>>>,
    dropped: Arc<AtomicU64>,
    cap: usize,
}

impl Write for DispatchWriter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let Some(tx) = self.tx.upgrade() else {
            self.dropped.fetch_add(1, Ordering::Relaxed);
            return Ok(buf.len());
        };
        enqueue(&tx, &self.dropped, self.cap, buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl Write for ChannelWriter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        enqueue(&self.tx, &self.dropped, self.cap, buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// Install a global `tracing` subscriber that writes through `sink` (env-configurable level via
/// `RUST_LOG`; `json` selects the JSON formatter). Idempotent: a second call is a no-op.
pub fn init_tracing(sink: &LogSink, json: bool) {
    use tracing_subscriber::fmt;
    use tracing_subscriber::EnvFilter;

    let make = {
        let writer = sink.writer();
        move || writer.clone()
    };
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    if json {
        let _ = fmt()
            .json()
            .with_env_filter(filter)
            .with_writer(make)
            .try_init();
    } else {
        let _ = fmt().with_env_filter(filter).with_writer(make).try_init();
    }
}

/// Construct and install tracing from an explicit validated policy.
///
/// This function never reads `RUST_LOG`. The selected destination constructs the sink exactly once,
/// and the returned sink remains owned by the caller for orderly shutdown.
pub fn init_tracing_explicit(
    governor: &MemoryGovernor,
    sink_config: LogConfig,
    tracing_config: &TracingConfig,
) -> Result<LogSink, TracingInitError> {
    let writer = select_destination_writer(
        tracing_config.destination(),
        || Box::new(io::stderr()),
        || Box::new(io::stdout()),
    );
    init_tracing_explicit_with_writer(governor, sink_config, tracing_config, writer)
}

/// [`init_tracing_explicit`] writing to `writer` instead of a process stream; the policy's
/// destination is not used.
///
/// The writer is moved to the sink's writer thread and is the only code of the caller's that runs
/// there. On an error it has been dropped and nothing is left running. Failing to start that
/// thread panics, as it does for [`LogSink::with_writer`].
pub fn init_tracing_explicit_with_writer<W: Write + Send + 'static>(
    governor: &MemoryGovernor,
    sink_config: LogConfig,
    tracing_config: &TracingConfig,
    writer: W,
) -> Result<LogSink, TracingInitError> {
    let sink = LogSink::with_writer(governor, sink_config, writer)?;
    let dispatch = build_dispatch(&sink, tracing_config);
    tracing::dispatcher::set_global_default(dispatch)
        .map_err(|_| TracingInitError::AlreadyInitialized)?;
    Ok(sink)
}

fn build_dispatch(sink: &LogSink, config: &TracingConfig) -> tracing::Dispatch {
    use tracing_subscriber::fmt;

    let (filter, format) = (config.filter.clone(), config.format);
    // Not set to true where it is left on: the formatter's own default heeds `NO_COLOR`.
    let compact = || {
        let builder = fmt().compact();
        if config.ansi {
            builder
        } else {
            builder.with_ansi(false)
        }
    };

    let make = {
        let tx = Arc::downgrade(&sink.tx);
        let dropped = Arc::clone(&sink.dropped);
        let cap = sink.cap;
        move || DispatchWriter {
            tx: Weak::clone(&tx),
            dropped: Arc::clone(&dropped),
            cap,
        }
    };
    match format {
        TracingFormat::Compact => {
            tracing::Dispatch::new(compact().with_env_filter(filter).with_writer(make).finish())
        }
        TracingFormat::Json => tracing::Dispatch::new(
            fmt()
                .json()
                .with_env_filter(filter)
                .with_writer(make)
                .finish(),
        ),
    }
}

fn select_destination_writer(
    destination: TracingDestination,
    stderr: impl FnOnce() -> Box<dyn Write + Send>,
    stdout: impl FnOnce() -> Box<dyn Write + Send>,
) -> Box<dyn Write + Send> {
    match destination {
        TracingDestination::Stderr => stderr(),
        TracingDestination::Stdout => stdout(),
    }
}

fn enqueue(tx: &SyncSender<Vec<u8>>, dropped: &AtomicU64, cap: usize, buf: &[u8]) {
    let payload = if buf.len() > cap {
        let mut payload = Vec::with_capacity(cap + TRUNCATION_MARKER.len());
        payload.extend_from_slice(&buf[..cap]);
        payload.extend_from_slice(TRUNCATION_MARKER);
        payload
    } else {
        buf.to_vec()
    };
    if tx.try_send(payload).is_err() {
        dropped.fetch_add(1, Ordering::Relaxed);
    }
}

#[cfg(test)]
mod phase5_tests {
    use super::*;

    static S3A_E_TRACING_TEST_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

    #[test]
    fn write_enqueues_without_io_and_counts_drops() {
        let gov = MemoryGovernor::new(512 * 1024 * 1024);
        // tiny channel so we can force saturation; no background drain competition needed because
        // the writer thread is slow relative to a tight loop.
        let cfg = LogConfig {
            channel_capacity: 2,
            max_log_event_bytes: 64,
        };
        // sink that never drains fast: writer sleeps
        let sink = LogSink::with_writer(&gov, cfg, SlowSink).unwrap();
        let mut w = sink.writer();
        for _ in 0..1000 {
            w.write_all(b"event").unwrap(); // never blocks
        }
        assert!(
            sink.dropped() > 0,
            "some events must be dropped on saturation"
        );
        let handle = sink.dropped_events();
        assert_eq!(handle.count(), sink.dropped());
        w.write_all(&[0; 8]).unwrap();
        for _ in 0..1000 {
            w.write_all(b"event").unwrap();
        }
        // The same counter, not a copy of it.
        assert_eq!(handle.count(), sink.dropped());
    }

    #[test]
    fn oversize_event_is_truncated() {
        let gov = MemoryGovernor::new(512 * 1024 * 1024);
        let cfg = LogConfig {
            channel_capacity: 8,
            max_log_event_bytes: 16,
        };
        let big = vec![b'x'; 1000];
        let capped = [&big[..16], TRUNCATION_MARKER].concat();

        let out = SharedSink::default();
        let sink = LogSink::with_writer(&gov, cfg, out.clone()).unwrap();
        let mut w = sink.writer();
        // write returns the logical length; the enqueued payload is capped + marker
        assert_eq!(w.write(&big).unwrap(), 1000);
        drop(w);
        sink.shutdown();
        assert_eq!(*out.0.lock().unwrap(), capped);
    }

    #[derive(Clone, Default)]
    struct SharedSink(Arc<std::sync::Mutex<Vec<u8>>>);

    impl Write for SharedSink {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn impossible_reservation_rejected() {
        let gov = MemoryGovernor::new(1024); // tiny cap
        let cfg = LogConfig {
            channel_capacity: 4096,
            max_log_event_bytes: 16 * 1024,
        };
        assert!(LogSink::new(&gov, cfg).is_err());
    }

    #[test]
    fn s3a_e_explicit_filter_controls_dispatch_without_environment() {
        let _guard = S3A_E_TRACING_TEST_LOCK.lock().unwrap();
        let debug_output = capture_explicit(
            TracingConfig::new("debug", TracingFormat::Compact, TracingDestination::Stderr)
                .unwrap(),
        );
        assert!(debug_output.contains("s3a_e_debug_visible"));

        let info_output = capture_explicit(
            TracingConfig::new("info", TracingFormat::Compact, TracingDestination::Stderr).unwrap(),
        );
        assert!(!info_output.contains("s3a_e_debug_visible"));
        assert!(info_output.contains("s3a_e_info_visible"));
    }

    #[test]
    fn s3a_e_explicit_json_and_compact_formats_write_through_the_sink() {
        let _guard = S3A_E_TRACING_TEST_LOCK.lock().unwrap();
        let compact = capture_format(
            TracingConfig::new("info", TracingFormat::Compact, TracingDestination::Stderr).unwrap(),
        );
        let compact_plain = strip_ansi(&compact);
        assert!(compact_plain.contains("s3a_e_format_visible"));
        assert!(!compact_plain.trim_start().starts_with('{'));
        let span_field = compact_plain
            .find("span_value=7")
            .unwrap_or_else(|| panic!("compact output omitted span field: {compact_plain}"));
        assert!(
            span_field > compact_plain.find("s3a_e_format_visible").unwrap(),
            "compact formatting places entered-span fields after event fields: {compact_plain}"
        );

        let json = capture_format(
            TracingConfig::new("info", TracingFormat::Json, TracingDestination::Stdout).unwrap(),
        );
        assert!(json.contains("\"message\":\"s3a_e_format_visible\""));
        assert!(json.trim_start().starts_with('{'));
    }

    #[test]
    fn s3a_e_explicit_destination_constructs_only_the_selected_writer_once() {
        let _guard = S3A_E_TRACING_TEST_LOCK.lock().unwrap();
        for destination in [TracingDestination::Stderr, TracingDestination::Stdout] {
            let stderr_calls = Arc::new(AtomicU64::new(0));
            let stdout_calls = Arc::new(AtomicU64::new(0));
            let selected = select_destination_writer(
                destination,
                {
                    let stderr_calls = Arc::clone(&stderr_calls);
                    move || {
                        stderr_calls.fetch_add(1, Ordering::Relaxed);
                        Box::new(io::sink())
                    }
                },
                {
                    let stdout_calls = Arc::clone(&stdout_calls);
                    move || {
                        stdout_calls.fetch_add(1, Ordering::Relaxed);
                        Box::new(io::sink())
                    }
                },
            );
            drop(selected);
            match destination {
                TracingDestination::Stderr => {
                    assert_eq!(stderr_calls.load(Ordering::Relaxed), 1);
                    assert_eq!(stdout_calls.load(Ordering::Relaxed), 0);
                }
                TracingDestination::Stdout => {
                    assert_eq!(stderr_calls.load(Ordering::Relaxed), 0);
                    assert_eq!(stdout_calls.load(Ordering::Relaxed), 1);
                }
            }
        }
    }

    #[test]
    fn s3a_e_explicit_dispatch_does_not_keep_sink_alive() {
        let _guard = S3A_E_TRACING_TEST_LOCK.lock().unwrap();
        let governor = MemoryGovernor::new(512 * 1024 * 1024);
        let sink = LogSink::with_writer(
            &governor,
            LogConfig {
                channel_capacity: 8,
                max_log_event_bytes: 1024,
            },
            io::sink(),
        )
        .unwrap();
        let config =
            TracingConfig::new("info", TracingFormat::Compact, TracingDestination::Stderr).unwrap();
        let dispatch = build_dispatch(&sink, &config);
        sink.shutdown();
        tracing::dispatcher::with_default(&dispatch, || {
            tracing::info!("event after sink shutdown is dropped");
        });
    }

    #[test]
    fn s3a_e_explicit_invalid_filter_is_fixed_and_redacted() {
        let _guard = S3A_E_TRACING_TEST_LOCK.lock().unwrap();
        let sentinel = "s3a_e_secret_filter[";
        let error =
            TracingConfig::new(sentinel, TracingFormat::Compact, TracingDestination::Stderr)
                .unwrap_err();
        assert_eq!(error.to_string(), "invalid tracing filter");
        assert_eq!(format!("{error:?}"), "InvalidFilter");
        assert!(!error.to_string().contains(sentinel));
        assert!(!format!("{error:?}").contains(sentinel));
        assert!(std::error::Error::source(&error).is_none());
    }

    #[test]
    fn s3a_e_explicit_policy_debug_redacts_filter_and_retains_closed_choices() {
        let _guard = S3A_E_TRACING_TEST_LOCK.lock().unwrap();
        let config = TracingConfig::new(
            "grax=trace",
            TracingFormat::Json,
            TracingDestination::Stdout,
        )
        .unwrap();
        assert_eq!(config.format(), TracingFormat::Json);
        assert_eq!(config.destination(), TracingDestination::Stdout);
        let debug = format!("{config:?}");
        assert!(debug.contains(fields::REDACTED));
        assert!(!debug.contains("grax=trace"));
    }

    fn capture_explicit(config: TracingConfig) -> String {
        let governor = MemoryGovernor::new(512 * 1024 * 1024);
        let bytes = Arc::new(std::sync::Mutex::new(Vec::new()));
        let sink = LogSink::with_writer(
            &governor,
            LogConfig {
                channel_capacity: 64,
                max_log_event_bytes: 4096,
            },
            SharedWriter(Arc::clone(&bytes)),
        )
        .unwrap();
        let dispatch = build_dispatch(&sink, &config);
        tracing::dispatcher::with_default(&dispatch, || {
            tracing::debug!("s3a_e_debug_visible");
            tracing::info!("s3a_e_info_visible");
        });
        drop(dispatch);
        sink.shutdown();
        let output = bytes.lock().unwrap().clone();
        String::from_utf8(output).unwrap()
    }

    fn strip_ansi(input: &str) -> String {
        let mut plain = String::with_capacity(input.len());
        let mut bytes = input.bytes();
        while let Some(byte) = bytes.next() {
            if byte == 0x1b {
                if bytes.next() == Some(b'[') {
                    for code in bytes.by_ref() {
                        if code.is_ascii_alphabetic() {
                            break;
                        }
                    }
                }
            } else {
                plain.push(char::from(byte));
            }
        }
        plain
    }

    fn capture_format(config: TracingConfig) -> String {
        let governor = MemoryGovernor::new(512 * 1024 * 1024);
        let bytes = Arc::new(std::sync::Mutex::new(Vec::new()));
        let sink = LogSink::with_writer(
            &governor,
            LogConfig {
                channel_capacity: 64,
                max_log_event_bytes: 4096,
            },
            SharedWriter(Arc::clone(&bytes)),
        )
        .unwrap();
        let dispatch = build_dispatch(&sink, &config);
        tracing::dispatcher::with_default(&dispatch, || {
            let span = tracing::info_span!("s3a_e_format_span", span_value = 7);
            let _entered = span.enter();
            tracing::info!("s3a_e_format_visible");
        });
        drop(dispatch);
        sink.shutdown();
        let output = bytes.lock().unwrap().clone();
        String::from_utf8(output).unwrap()
    }

    struct SharedWriter(Arc<std::sync::Mutex<Vec<u8>>>);

    impl Write for SharedWriter {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    #[allow(dead_code)]
    struct SlowSink;
    impl Write for SlowSink {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            std::thread::sleep(std::time::Duration::from_millis(1));
            Ok(buf.len())
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }
}
