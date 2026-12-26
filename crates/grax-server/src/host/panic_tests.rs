//! A panic on a thread a hosted service uses, outside what the server contains, writes the thread
//! and the source location and never its message. Each test runs a service on the host's runtime in
//! a bounded child, as the line goes to the process's standard error.

use std::collections::HashMap;
use std::future::Future;
use std::io::{self, Write};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

use grax::log::{LogConfig, LogSink};
use grax::Database;
use grax_core::MemoryGovernor;
use grax_testkit::{TemporaryCleanupAuthority, TemporaryDatabaseTarget};

use super::open_tests::in_module_child;
use super::serve;
use crate::host_log::{HostLog, HostLogWriter, LogCloser, LogOutcome};
use crate::lifecycle::{Lifecycle, ShutdownActionError};
use crate::read_executor::TestHook;
use crate::writer::WriterHook;
use crate::{
    shutdown_hosted, ExecutionService, FailureCause, HostedOptions, ReleaseStatus, ServerConfig,
    ShutdownReport, ShutdownStep, StepOutcome,
};

const SECRET: &str = "SECRET_SERVICE_PAYLOAD";
/// Emitted into the child's log, to show that the log is in what the parent reads.
const LOGGED: &str = "the child's log is read";

/// A hosted service over a database of its own, with the hooks and the log a test gives it.
struct Hosted {
    service: Arc<ExecutionService>,
    cleanup: TemporaryCleanupAuthority,
}

impl Hosted {
    fn start(
        label: &str,
        read_hook: TestHook,
        writer_hook: WriterHook,
        log: impl FnOnce(&MemoryGovernor) -> Option<HostLog>,
    ) -> Self {
        // Every event of the child, from any thread, goes to its standard error, unbuffered.
        tracing_subscriber::fmt()
            .with_max_level(tracing::Level::TRACE)
            .with_writer(io::stderr)
            .init();
        tracing::trace!("{LOGGED}");
        let cleanup = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve(&format!("host-panic-{label}")).unwrap(),
        );
        let db = Database::create(cleanup.path().unwrap()).unwrap();
        let log = log(db.governor());
        let service = ExecutionService::start_hooked(
            db,
            ServerConfig::default(),
            read_hook,
            writer_hook,
            Lifecycle::new(),
            Some(HostedOptions::default()),
        )
        .unwrap();
        if let Some(log) = log {
            service.adopt_host_log(log).expect("adopted");
        }
        Self { service, cleanup }
    }

    /// Run `work` on the host's runtime, then shut the service down there.
    fn stop_after(&self, work: impl Future<Output = ()>) -> ShutdownReport {
        let slots = ServerConfig::default().max_read_concurrency;
        serve::run(slots, Duration::from_secs(10), async {
            work.await;
            shutdown_hosted(&self.service, None, None)
                .await
                .expect("the coordinator returned")
                .report
        })
        .ok()
        .expect("the runtime ran")
    }

    fn remove(self) {
        let Self { service, cleanup } = self;
        drop(service);
        let _ = cleanup.checked_cleanup();
    }
}

/// What the child wrote, its log included: one panic line, for `thread` at a place in `file`, and
/// no message.
fn assert_one_line(shown: &str, thread: &str, file: &str) {
    assert!(shown.contains(LOGGED), "{shown}");
    assert!(!shown.contains(SECRET), "{shown}");
    let line = format!("event=thread_panicked thread={thread} location={file}:");
    assert_eq!(shown.matches(&line).count(), 1, "{shown}");
    assert_eq!(shown.matches("thread_panicked").count(), 1, "{shown}");
}

/// A log stream whose write panics.
struct Panics;

impl Write for Panics {
    fn write(&mut self, _: &[u8]) -> io::Result<usize> {
        panic!("{SECRET}")
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[test]
fn a_panic_in_the_host_log_writer_shows_no_message() {
    if let Some(shown) = in_module_child(
        "panic_tests",
        "a_panic_in_the_host_log_writer_shows_no_message",
        host_log_writer,
    ) {
        assert_one_line(&shown, "grax-log-writer", "panic_tests.rs");
    }
}

fn host_log_writer() {
    let mut queue = None;
    let hosted = Hosted::start(
        "log-writer",
        TestHook::default(),
        WriterHook::default(),
        |governor| {
            let closer = LogCloser::start().unwrap();
            let (writer, monitor) = HostLogWriter::new(Panics);
            let sink = LogSink::with_writer(governor, LogConfig::default(), writer).unwrap();
            queue = Some(sink.writer());
            Some(closer.attach(sink, monitor).expect("attach"))
        },
    );
    // Sent once the service, and with it the hook, is there. The log step waits for the queue to
    // be gone.
    let mut queue = queue.expect("a queue");
    queue.write_all(b"one event").unwrap();
    drop(queue);
    let report = hosted.stop_after(async {});
    let outcomes = report.log_outcomes().expect("the log step ran");
    assert_eq!(outcomes.host, LogOutcome::Panicked);
    hosted.remove();
}

#[test]
fn a_panic_in_the_writer_loop_shows_no_message() {
    if let Some(shown) = in_module_child(
        "panic_tests",
        "a_panic_in_the_writer_loop_shows_no_message",
        writer_loop,
    ) {
        assert!(!shown.contains("intentional outer panic"), "{shown}");
        assert_one_line(&shown, "grax-writer", "writer.rs");
    }
}

fn writer_loop() {
    let writer_hook = WriterHook::default();
    writer_hook.panic_before_tail.store(true, Ordering::SeqCst);
    let hosted = Hosted::start("writer", TestHook::default(), writer_hook, |_| None);
    let report = hosted.stop_after(async {
        let write = hosted
            .service
            .execute_write("CREATE (:L)".to_owned(), HashMap::new());
        let answered = tokio::time::timeout(Duration::from_secs(20), write).await;
        assert!(answered.is_ok(), "the write was not answered");
    });
    let panicked = (
        ShutdownStep::JoinWriter,
        StepOutcome::Failed(FailureCause::WriterThreadPanicked),
    );
    assert!(report.step_outcomes().contains(&panicked), "{report:?}");
    hosted.remove();
}

#[test]
fn a_panic_in_a_shutdown_action_shows_no_message() {
    if let Some(shown) = in_module_child(
        "panic_tests",
        "a_panic_in_a_shutdown_action_shows_no_message",
        shutdown_action,
    ) {
        assert_one_line(&shown, "grax-host-worker", "panic_tests.rs");
    }
}

fn shutdown_action() {
    let hosted = Hosted::start("action", TestHook::default(), WriterHook::default(), |_| {
        None
    });
    hosted
        .service
        .shutdown_coordinator()
        .replace_action_for_test(
            ShutdownStep::StopListeners,
            Box::new(|| -> Result<(), ShutdownActionError> { panic!("{SECRET}") }),
        );
    let report = hosted.stop_after(async {});
    assert_eq!(report.failed_step(), Some(ShutdownStep::StopListeners));
    hosted.remove();
}

#[test]
fn a_panic_in_the_read_executor_shows_no_message() {
    if let Some(shown) = in_module_child(
        "panic_tests",
        "a_panic_in_the_read_executor_shows_no_message",
        read_executor,
    ) {
        assert_one_line(&shown, "grax-host-worker", "read_executor.rs");
    }
}

fn read_executor() {
    let mut read_hook = TestHook::default();
    read_hook.panic_outside_drive = Some(SECRET.into());
    let hosted = Hosted::start("read", read_hook, WriterHook::default(), |_| None);
    let report = hosted.stop_after(async {
        let read = hosted
            .service
            .execute_read("MATCH (n) RETURN n".to_owned(), HashMap::new());
        let answered = tokio::time::timeout(Duration::from_secs(20), read)
            .await
            .expect("the read was answered");
        assert!(answered.is_err());
    });
    // The unwound task let go of the database.
    assert!(
        matches!(
            report.release_status(),
            Some(ReleaseStatus::Released { .. })
        ),
        "{report:?}"
    );
    hosted.remove();
}
