//! The thread that turns SIGINT and SIGTERM into stop requests.

use std::io;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::thread::{self, JoinHandle};

use signal_hook::consts::{SIGINT, SIGTERM};
use signal_hook::iterator::{Handle, Signals};

use super::HostStop;

/// Closes the signal iterator and joins its thread when dropped.
pub(super) struct SignalThread {
    handle: Handle,
    thread: Option<JoinHandle<()>>,
}

/// Register the two signals and start the thread that raises `stop` for them.
pub(super) fn start(stop: HostStop) -> io::Result<SignalThread> {
    let mut signals = Signals::new([SIGINT, SIGTERM])?;
    let handle = signals.handle();
    let thread = thread::Builder::new()
        .name("grax-signals".to_owned())
        .spawn(move || {
            serve(|| {
                for _ in signals.forever() {
                    stop.request();
                    #[cfg(test)]
                    tests::panic_if_armed();
                }
            });
            #[cfg(test)]
            tests::linger();
        })?;
    Ok(SignalThread {
        handle,
        thread: Some(thread),
    })
}

/// Run the thread's work and contain its unwind. No guard: the panic hook reports it.
fn serve(work: impl FnOnce()) {
    if let Err(payload) = catch_unwind(AssertUnwindSafe(work)) {
        // A payload may panic when dropped; the thread is ending.
        std::mem::forget(payload);
    }
}

impl Drop for SignalThread {
    fn drop(&mut self) {
        self.handle.close();
        if let Some(thread) = self.thread.take() {
            // The thread contains its own unwind.
            let _ = thread.join();
        }
    }
}

#[cfg(test)]
mod tests {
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
    static LINGER_MS: AtomicU64 = AtomicU64::new(0);

    /// Makes the thread panic at its next signal.
    static ARMED: AtomicBool = AtomicBool::new(false);

    pub(super) fn panic_if_armed() {
        if ARMED.load(Ordering::SeqCst) {
            panic!("{}", crate::panic_hook::tests::MARKER);
        }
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
        ARMED.store(true, Ordering::SeqCst);
        let signals = super::start(HostStop::new()).expect("registered");
        let status = Command::new("kill")
            .args(["-s", "TERM", &std::process::id().to_string()])
            .status()
            .expect("kill runs");
        assert!(status.success(), "kill failed");
        let thread = signals.thread.as_ref().expect("started");
        let bound = Instant::now() + Duration::from_secs(10);
        while !thread.is_finished() {
            assert!(Instant::now() < bound, "the thread did not end");
            std::thread::sleep(Duration::from_millis(5));
        }
        assert_eq!(earlier_calls(), 0);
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
