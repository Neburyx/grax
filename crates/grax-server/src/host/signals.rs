//! The thread that turns SIGINT and SIGTERM into stop requests.

use std::io;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::thread::{self, JoinHandle};

use signal_hook::consts::{SIGINT, SIGTERM};
use signal_hook::iterator::{Handle, Signals};

use super::HostStop;

/// How the signal thread ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum SignalEnd {
    /// Its iterator was closed.
    Closed,
    /// It panicked. It asked for a stop first, as no signal could any longer.
    Panicked,
}

/// Closes the signal iterator and joins its thread when joined or dropped.
pub(super) struct SignalThread {
    handle: Handle,
    thread: Option<JoinHandle<SignalEnd>>,
}

/// Register the two signals and start the thread that raises `stop` for them.
pub(super) fn start(stop: HostStop) -> io::Result<SignalThread> {
    let mut signals = Signals::new([SIGINT, SIGTERM])?;
    let handle = signals.handle();
    let thread = thread::Builder::new()
        .name("grax-signals".to_owned())
        .spawn(move || {
            let end = serve(&stop, || {
                for _ in signals.forever() {
                    #[cfg(test)]
                    tests::panic_before_the_request();
                    stop.request();
                    #[cfg(test)]
                    tests::panic_after_the_request();
                }
            });
            #[cfg(test)]
            tests::linger();
            end
        })?;
    Ok(SignalThread {
        handle,
        thread: Some(thread),
    })
}

/// Run the thread's work and contain its unwind, raising `stop` after one: the server must not
/// become one that no signal stops. No guard: the panic hook reports it.
fn serve(stop: &HostStop, work: impl FnOnce()) -> SignalEnd {
    let Err(payload) = catch_unwind(AssertUnwindSafe(work)) else {
        return SignalEnd::Closed;
    };
    // A payload may panic when dropped; the thread is ending.
    std::mem::forget(payload);
    // A second request reads as a second signal, so one that was asked for is left as it is.
    if !stop.is_requested() {
        stop.request();
    }
    SignalEnd::Panicked
}

impl SignalThread {
    /// Close the iterator, wait for the thread and say how it ended.
    pub(super) fn join(mut self) -> SignalEnd {
        self.end()
    }

    fn end(&mut self) -> SignalEnd {
        self.handle.close();
        // The thread contains its own unwind; one that got out is a panic all the same.
        self.thread.take().map_or(SignalEnd::Closed, |thread| {
            thread.join().unwrap_or(SignalEnd::Panicked)
        })
    }
}

impl Drop for SignalThread {
    fn drop(&mut self) {
        let _ = self.end();
    }
}

#[cfg(test)]
pub(super) mod tests {
    use std::ffi::OsString;
    use std::io::{self, Write};
    use std::path::PathBuf;
    use std::process::{Command, Stdio};
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::{Duration, Instant};

    use grax_testkit::{TemporaryCleanupAuthority, TemporaryDatabaseTarget};

    use super::super::{run_host, ExitClass, HostInput, HostStop};

    const CHILD: &str = "GRAX_TEST_HOST_CHILD";

    /// How long the thread stays after its iterator closed, so that a run that returns without
    /// joining it is caught.
    pub(in super::super) static LINGER_MS: AtomicU64 = AtomicU64::new(0);

    /// Make the thread panic at its next signal, before or after it asks for the stop.
    static ARMED_BEFORE: AtomicBool = AtomicBool::new(false);
    static ARMED_AFTER: AtomicBool = AtomicBool::new(false);

    pub(super) fn panic_before_the_request() {
        panic_if(&ARMED_BEFORE);
    }

    pub(super) fn panic_after_the_request() {
        panic_if(&ARMED_AFTER);
    }

    fn panic_if(armed: &AtomicBool) {
        if armed.load(Ordering::SeqCst) {
            panic!("{}", crate::panic_hook::tests::MARKER);
        }
    }

    fn send_term() {
        let status = Command::new("kill")
            .args(["-s", "TERM", &std::process::id().to_string()])
            .status()
            .expect("kill runs");
        assert!(status.success(), "kill failed");
    }

    pub(super) fn linger() {
        std::thread::sleep(Duration::from_millis(LINGER_MS.load(Ordering::SeqCst)));
    }

    fn in_child(test: &str, body: fn()) {
        if std::env::var_os(CHILD).is_some() {
            return body();
        }
        let mut child = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                &format!("host::signals::tests::{test}"),
                "--nocapture",
            ])
            .env(CHILD, "1")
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
        fn text(&self) -> String {
            String::from_utf8(self.0.lock().unwrap().clone()).unwrap()
        }
    }

    fn input(directory: Option<PathBuf>, arguments: &[&str], error: &Captured) -> HostInput {
        grax_storage::raise_open_file_limit();
        HostInput::new(
            arguments.iter().map(OsString::from).collect(),
            Vec::new(),
            directory,
            Box::new(io::sink()),
            Box::new(error.clone()),
        )
    }

    /// Run with signals and a handle, and see that the run kept no share of the handle.
    fn run(mut input: HostInput, expected: ExitClass) {
        let stop = HostStop::new();
        input.probes.stop_when_served = true;
        let run = run_host(input.with_stop(stop.clone()).with_signals());
        assert_eq!(run.exit_class(), expected);
        assert_eq!(stop.shares(), 1, "the signal thread is alive");
    }

    fn refused_and_panicked_runs() {
        LINGER_MS.store(200, Ordering::SeqCst);
        let error = Captured::default();
        run(
            input(None, &["--no-such-argument"], &error),
            ExitClass::ConfigurationInvalid,
        );
        let mut panicking = input(None, &[], &error);
        panicking.startup_probe = Some(|| panic!("injected"));
        run(panicking, ExitClass::TaskPanicked);
    }

    fn clean_run() {
        LINGER_MS.store(200, Ordering::SeqCst);
        let cleanup = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("host-signals").unwrap(),
        );
        let root = cleanup.path().unwrap().parent().unwrap().join("fixture");
        std::fs::create_dir_all(&root).unwrap();
        let root = root.canonicalize().unwrap();
        let error = Captured::default();
        let listen = [
            "--set",
            "server.listen=127.0.0.1:0",
            "--set",
            "server.grpc_listen=127.0.0.1:0",
        ];
        run(input(Some(root.clone()), &listen, &error), ExitClass::Clean);
        std::fs::remove_dir_all(&root).unwrap();
        cleanup.checked_cleanup().unwrap();
    }

    #[test]
    fn the_signal_thread_is_joined_before_the_run_returns() {
        in_child(
            "the_signal_thread_is_joined_before_the_run_returns",
            refused_and_panicked_runs,
        );
    }

    #[test]
    fn the_signal_thread_is_joined_after_a_clean_run() {
        in_child("the_signal_thread_is_joined_after_a_clean_run", clean_run);
    }

    /// A signal reaches the thread `start` made, which then panics and ends.
    fn serving_panics() {
        use crate::panic_hook::tests::{earlier_calls, install_over_counter};

        install_over_counter();
        ARMED_BEFORE.store(true, Ordering::SeqCst);
        let stop = HostStop::new();
        let signals = super::start(stop.clone()).expect("registered");
        send_term();
        let thread = signals.thread.as_ref().expect("started");
        let bound = Instant::now() + Duration::from_secs(10);
        while !thread.is_finished() {
            assert!(Instant::now() < bound, "the thread did not end");
            std::thread::sleep(Duration::from_millis(5));
        }
        assert_eq!(earlier_calls(), 0);
        assert!(stop.is_requested(), "no signal could stop the server now");
        assert_eq!(signals.join(), super::SignalEnd::Panicked);
    }

    #[test]
    fn a_panic_on_the_signal_thread_writes_one_line() {
        use crate::panic_hook::tests::{assert_one_line, in_child};

        if let Some(lines) = in_child(
            "host::signals::tests::a_panic_on_the_signal_thread_writes_one_line",
            serving_panics,
        ) {
            assert_one_line(&lines, "grax-signals", "signals.rs");
        }
    }

    const TRIGGER: &str = "the log fails here";

    /// The captured stream, except that a write holding [`TRIGGER`] fails, so the log does.
    struct FailsAtTrigger(Captured);

    impl io::Write for FailsAtTrigger {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            if String::from_utf8_lossy(bytes).contains(TRIGGER) {
                return Err(io::ErrorKind::BrokenPipe.into());
            }
            self.0.write(bytes)
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    /// The two lines of a run whose log failed and whose signal thread panicked: one for each.
    fn both_causes(shown: &str) {
        let lines: Vec<_> = shown
            .lines()
            .filter(|line| line.contains("event=failed "))
            .collect();
        assert_eq!(lines.len(), 2, "{shown}");
        let log = "event=failed exit=task_panicked detail=log_close ";
        assert!(lines[0].contains(log), "{shown}");
        let signals = "event=failed exit=task_panicked detail=signals thread=grax-signals health=";
        assert!(lines[1].contains(signals), "{shown}");
    }

    /// A run that serves, to which nothing but one signal is sent. Its stream saw the last line.
    fn serving_until_a_signal(armed: &AtomicBool, log_fails: bool) {
        let cleanup = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("host-signals-panic").unwrap(),
        );
        let root = cleanup.path().unwrap().parent().unwrap().join("fixture");
        std::fs::create_dir_all(&root).unwrap();
        let root = root.canonicalize().unwrap();
        let error = Captured::default();
        let listen = [
            "--set",
            "server.listen=127.0.0.1:0",
            "--set",
            "server.grpc_listen=127.0.0.1:0",
        ];
        armed.store(true, Ordering::SeqCst);
        let stop = HostStop::new();
        let mut input = input(Some(root.clone()), &listen, &error)
            .with_stop(stop.clone())
            .with_signals();
        if log_fails {
            input.error = Box::new(FailsAtTrigger(error.clone()));
        }
        let running = std::thread::spawn(move || run_host(input));
        let bound = Instant::now() + Duration::from_secs(20);
        while !error.text().contains("event=startup_report") {
            assert!(!running.is_finished() && Instant::now() < bound);
            std::thread::sleep(Duration::from_millis(10));
        }
        assert!(!stop.is_requested());
        if log_fails {
            tracing::error!("{TRIGGER}");
        }
        send_term();
        while !running.is_finished() {
            assert!(Instant::now() < bound, "no stop followed the panic");
            std::thread::sleep(Duration::from_millis(10));
        }
        let run = running.join().unwrap();

        let shown = error.text();
        assert_eq!(run.exit_class(), ExitClass::TaskPanicked, "{shown}");
        assert_eq!(shown.matches("event=shutdown_step ").count(), 9, "{shown}");
        assert!(!shown.contains("detail=still_stopping"), "{shown}");
        if log_fails {
            both_causes(&shown);
        } else {
            assert!(
                shown.ends_with(
                    "engine_identity=rocksdb event=failed exit=task_panicked detail=signals \
                     thread=grax-signals health=healthy\n\
                     engine_identity=rocksdb event=exit exit=task_panicked result=clean \
                     release=released\n"
                ),
                "{shown}"
            );
        }
        drop(run);
        drop(grax_storage::Database::open(root.join("grax.db")).unwrap());
        std::fs::remove_dir_all(&root).unwrap();
        cleanup.checked_cleanup().unwrap();
    }

    fn panic_before_request() {
        serving_until_a_signal(&ARMED_BEFORE, false);
    }

    fn panic_after_request() {
        serving_until_a_signal(&ARMED_AFTER, false);
    }

    fn panic_and_a_failed_log() {
        serving_until_a_signal(&ARMED_BEFORE, true);
    }

    /// The signal arrives while the database is being acquired, so no service is ever started.
    fn panic_during_the_start() {
        let cleanup = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("host-signals-start").unwrap(),
        );
        let root = cleanup.path().unwrap().parent().unwrap().join("fixture");
        std::fs::create_dir_all(&root).unwrap();
        let root = root.canonicalize().unwrap();
        let error = Captured::default();
        ARMED_BEFORE.store(true, Ordering::SeqCst);
        let stop = HostStop::new();
        let mut input = input(Some(root.clone()), &[], &error)
            .with_stop(stop.clone())
            .with_signals();
        input.probes.after_construction = Some(Box::new(move |_| {
            send_term();
            let bound = Instant::now() + Duration::from_secs(20);
            while !stop.is_requested() {
                assert!(Instant::now() < bound, "no stop followed the panic");
                std::thread::sleep(Duration::from_millis(5));
            }
        }));

        let run = run_host(input);

        let shown = error.text();
        assert_eq!(run.exit_class(), ExitClass::TaskPanicked, "{shown}");
        assert!(!shown.contains("event=shutdown_step "), "{shown}");
        assert!(
            shown.ends_with(
                "event=failed exit=task_panicked detail=signals thread=grax-signals \
                             health=unknown\n"
            ),
            "{shown}"
        );
        drop(run);
        drop(grax_storage::Database::open(root.join("grax.db")).unwrap());
        std::fs::remove_dir_all(&root).unwrap();
        cleanup.checked_cleanup().unwrap();
    }

    /// Without a service: another thread's panic has raised the class of the log's failure by the
    /// time it is said, before the signal thread is joined.
    fn a_panic_and_a_failed_log_without_a_service() {
        let cleanup = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("host-signals-both").unwrap(),
        );
        let root = cleanup.path().unwrap().parent().unwrap().join("fixture");
        std::fs::create_dir_all(&root).unwrap();
        let root = root.canonicalize().unwrap();
        let error = Captured::default();
        ARMED_BEFORE.store(true, Ordering::SeqCst);
        let stop = HostStop::new();
        let mut input = input(Some(root.clone()), &[], &error)
            .with_stop(stop.clone())
            .with_signals();
        input.error = Box::new(FailsAtTrigger(error.clone()));
        input.probes.no_service = true;
        input.probes.after_construction = Some(Box::new(|_| {
            let other = std::thread::Builder::new().name("grax-example".to_owned());
            let other = other.spawn(|| panic!("another thread")).expect("a thread");
            assert!(other.join().is_err());
        }));
        // Runs with the log installed and before it is closed.
        input.probes.settlement = Some(Box::new(move || {
            tracing::error!("{TRIGGER}");
            send_term();
            let bound = Instant::now() + Duration::from_secs(20);
            while !stop.is_requested() {
                assert!(Instant::now() < bound, "no stop followed the panic");
                std::thread::sleep(Duration::from_millis(5));
            }
        }));

        let run = run_host(input);

        let shown = error.text();
        assert_eq!(run.exit_class(), ExitClass::TaskPanicked, "{shown}");
        both_causes(&shown);
        drop(run);
        drop(grax_storage::Database::open(root.join("grax.db")).unwrap());
        std::fs::remove_dir_all(&root).unwrap();
        cleanup.checked_cleanup().unwrap();
    }

    macro_rules! one_line_in_a_child {
        ($name:ident, $body:ident) => {
            #[test]
            fn $name() {
                use crate::panic_hook::tests::{assert_one_line, in_child};

                let test = concat!("host::signals::tests::", stringify!($name));
                if let Some(lines) = in_child(test, $body) {
                    assert_one_line(&lines, "grax-signals", "signals.rs");
                }
            }
        };
    }

    one_line_in_a_child!(
        a_panic_before_the_stop_is_asked_still_stops_the_server,
        panic_before_request
    );
    one_line_in_a_child!(
        a_panic_after_the_stop_is_asked_fails_the_run,
        panic_after_request
    );
    #[test]
    fn a_panic_beside_a_failed_log_is_said_with_a_service() {
        crate::panic_hook::tests::in_child(
            "host::signals::tests::a_panic_beside_a_failed_log_is_said_with_a_service",
            panic_and_a_failed_log,
        );
    }

    #[test]
    fn a_panic_beside_a_failed_log_is_said_without_a_service() {
        crate::panic_hook::tests::in_child(
            "host::signals::tests::a_panic_beside_a_failed_log_is_said_without_a_service",
            a_panic_and_a_failed_log_without_a_service,
        );
    }

    one_line_in_a_child!(
        a_panic_during_the_start_fails_a_run_without_a_service,
        panic_during_the_start
    );

    fn refused_registration() {
        let cleanup = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("host-signals-refused").unwrap(),
        );
        let root = cleanup.path().unwrap().parent().unwrap().join("fixture");
        std::fs::create_dir_all(&root).unwrap();
        let root = root.canonicalize().unwrap();
        let error = Captured::default();
        let mut input = input(Some(root.clone()), &[], &error).with_signals();
        input.probes.refused_signals = Some(io::ErrorKind::PermissionDenied);

        let run = run_host(input);

        assert_eq!(run.exit_class(), ExitClass::ServiceRefused);
        assert_eq!(run.close_status(), None);
        assert_eq!(
            error.text(),
            "engine_identity=rocksdb event=starting\n\
             engine_identity=rocksdb event=failed exit=service_refused detail=signals \
             error=PermissionDenied health=unknown\n"
        );
        assert!(!root.join("grax.db").exists());
        std::fs::remove_dir_all(&root).unwrap();
        cleanup.checked_cleanup().unwrap();
    }

    #[test]
    fn a_refused_registration_refuses_the_service() {
        in_child(
            "a_refused_registration_refuses_the_service",
            refused_registration,
        );
    }
}
