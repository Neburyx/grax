//! A second process that holds a store open: the child's body, run from a test binary's own entry
//! point, and the parent's guard around it. Unix only.

use std::io::{ErrorKind, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use grax_storage::{Database, MaintenanceOutcome};
use grax_testkit::{
    RunningTemporaryProcess, TemporaryCleanupAuthority, TemporaryProcessWaitTimeoutError,
    TerminatedTemporaryProcess,
};

use crate::tree_snapshot::Sandbox;

/// The exit code of a child that gave up waiting for its stop marker; distinct from success and
/// from a panic's code.
pub const HOLD_TIMEOUT: i32 = 87;

fn marker(store: &Path, name: &str) -> PathBuf {
    store.with_extension(name)
}

/// The child: opens `GRAX_HOLD_DB`, optionally maintains it to a fixed point, publishes `ready`,
/// and holds the store until a `stop` marker appears or its own deadline passes. Run without the
/// variable it does nothing, so a bare run of the entry point is a trivial pass.
pub fn child_body() {
    let Ok(path) = std::env::var("GRAX_HOLD_DB") else {
        return;
    };
    let path = PathBuf::from(path);
    let mut database = Database::open(&path).expect("child failed to open database");
    if std::env::var_os("GRAX_HOLD_MAINTAINED").is_some() {
        let quiet =
            (0..3).any(|_| database.maintain().unwrap() == MaintenanceOutcome::AlreadyAtFixedPoint);
        assert!(quiet, "no fixed point within three calls");
    }
    let temporary = marker(&path, "ready.tmp");
    std::fs::write(&temporary, b"1").unwrap();
    std::fs::rename(&temporary, marker(&path, "ready")).unwrap();

    let stop = marker(&path, "stop");
    let deadline = Instant::now() + Duration::from_secs(30);
    let in_time = loop {
        match std::fs::metadata(&stop) {
            Ok(_) => break Instant::now() <= deadline,
            Err(error) if error.kind() == ErrorKind::NotFound => {}
            Err(error) => panic!("stop marker: {error}"),
        }
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            break false;
        }
        std::thread::sleep(remaining.min(Duration::from_millis(20)));
    };
    // The store is closed before the process ends, whatever the outcome.
    drop(database);
    std::process::exit(if in_time { 0 } else { HOLD_TIMEOUT });
}

/// The parent's side: the child process and the sandbox that cleans up after it. Everything the
/// child creates is recorded before it is spawned.
pub struct Holder {
    sandbox: Option<Sandbox>,
    store: PathBuf,
    running: Option<RunningTemporaryProcess>,
    terminal: Option<TerminatedTemporaryProcess>,
    reaped: bool,
}

impl Holder {
    /// Takes over the caller's cleanup guard, which was installed before the store was created.
    pub fn start(
        mut sandbox: Sandbox,
        authority: TemporaryCleanupAuthority,
        entry: &str,
        maintained: bool,
    ) -> Self {
        let store = authority.path().unwrap();
        for name in ["ready", "ready.tmp", "stop", "stop.tmp"] {
            sandbox.record(&marker(&store, name));
        }
        let mut holder = Self {
            sandbox: Some(sandbox),
            store,
            running: None,
            terminal: None,
            reaped: false,
        };
        let exe = std::env::current_exe().expect("current_exe");
        holder.running = Some(
            RunningTemporaryProcess::spawn(&authority, |path| {
                let mut command = Command::new(exe);
                command
                    .args(["--exact", entry, "--nocapture", "--test-threads=1"])
                    .env("GRAX_HOLD_DB", path)
                    .stdout(Stdio::null())
                    .stderr(Stdio::null());
                if maintained {
                    command.env("GRAX_HOLD_MAINTAINED", "1");
                } else {
                    command.env_remove("GRAX_HOLD_MAINTAINED");
                }
                command.spawn()
            })
            .expect("spawn hold child"),
        );
        holder
    }

    /// Records a path the caller is about to create.
    pub fn record(&mut self, path: &Path) {
        self.sandbox
            .as_mut()
            .expect("the sandbox was preserved")
            .record(path);
    }

    /// Waits for the child's `ready` marker; a child that ends first, or a marker that comes after
    /// the bound, fails.
    pub fn await_ready(&mut self, bound: Duration) {
        let ready = marker(&self.store, "ready");
        let deadline = Instant::now() + bound;
        loop {
            self.assert_alive();
            match std::fs::metadata(&ready) {
                Ok(_) => {
                    assert!(Instant::now() <= deadline, "the holder was ready too late");
                    return;
                }
                Err(error) if error.kind() == ErrorKind::NotFound => {}
                Err(error) => panic!("ready marker: {error}"),
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            assert!(!remaining.is_zero(), "the holder was not ready in time");
            std::thread::sleep(remaining.min(Duration::from_millis(20)));
        }
    }

    /// The child has not ended.
    pub fn assert_alive(&mut self) {
        let running = self.running.take().expect("the holder is not running");
        match running.wait_timeout(Duration::ZERO) {
            Err(TemporaryProcessWaitTimeoutError::TimedOut(still)) => self.running = Some(still),
            Err(TemporaryProcessWaitTimeoutError::Wait(error)) => {
                let message = error.source().to_string();
                self.running = Some(error.into_running());
                panic!("waiting for the holder failed: {message}");
            }
            Ok(ended) => {
                let status = ended.status();
                self.terminal = Some(ended);
                panic!("the holder ended early: {status:?}");
            }
        }
    }

    /// Publishes the stop marker and requires a clean, in-time exit. The sandbox stays alive so the
    /// caller can finish its assertions before `finish`.
    pub fn release_and_reap(&mut self, bound: Duration) {
        std::fs::write(marker(&self.store, "stop"), b"1").unwrap();
        let running = self.running.take().expect("the holder is not running");
        let deadline = Instant::now() + bound;
        match running.wait_timeout(bound) {
            Ok(ended) => {
                let status = ended.status();
                self.terminal = Some(ended);
                assert!(
                    Instant::now() <= deadline,
                    "the holder ended too late: {status:?}"
                );
                assert_eq!(
                    status.code(),
                    Some(0),
                    "the holder exited abnormally (its own timeout exits with {HOLD_TIMEOUT}): {status:?}"
                );
            }
            Err(TemporaryProcessWaitTimeoutError::TimedOut(still)) => match still.kill_and_wait() {
                Ok(ended) => {
                    self.terminal = Some(ended);
                    panic!("the holder did not end within {bound:?}");
                }
                Err(error) => {
                    let message = error.source().to_string();
                    self.running = Some(error.into_running());
                    panic!("the holder could not be terminated: {message}");
                }
            },
            Err(TemporaryProcessWaitTimeoutError::Wait(error)) => {
                let message = error.source().to_string();
                self.running = Some(error.into_running());
                panic!("waiting for the holder failed: {message}");
            }
        }
    }

    /// Keeps the sandbox, its recorded paths and its authority from ever being cleaned up. The
    /// process is not touched.
    pub fn preserve_sandbox(&mut self) {
        std::mem::forget(self.sandbox.take());
    }

    /// One sequence for the normal end and for unwinding, retryable at every step: end the child,
    /// release its cleanup lease, then clean the sandbox.
    fn teardown(&mut self) -> Result<(), String> {
        if !self.reaped {
            if let Some(running) = self.running.take() {
                match running.kill_and_wait() {
                    Ok(ended) => self.terminal = Some(ended),
                    Err(error) => {
                        let message = error.source().to_string();
                        self.running = Some(error.into_running());
                        return Err(format!("the holder is not terminated: {message}"));
                    }
                }
            }
            // A terminated process keeps its lease until its authority is taken back, and a
            // cleanup attempted meanwhile would be refused as busy.
            if let Some(ended) = self.terminal.take() {
                drop(ended.into_authority());
            }
            self.reaped = true;
        }
        self.sandbox.as_mut().map_or(Ok(()), Sandbox::finish)
    }

    /// The checked normal end.
    pub fn finish(&mut self) -> Result<(), String> {
        self.teardown()
    }
}

impl Drop for Holder {
    fn drop(&mut self) {
        if let Err(error) = self.teardown() {
            self.preserve_sandbox();
            if !self.reaped {
                std::mem::forget(self.running.take());
            }
            let _ = writeln!(
                std::io::stderr(),
                "holder left behind at {}: {error}",
                self.store.display()
            );
        }
    }
}
