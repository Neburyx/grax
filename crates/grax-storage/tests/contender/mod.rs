//! A second process that tries to open a store, to check that the first still holds it. The child's
//! body runs from a test binary's own entry point and the parent's helper owns the child. Unix only.

use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::Duration;

use grax_storage::{destroy_database, Database, StorageError};
use grax_testkit::{
    RunningTemporaryProcess, TemporaryCleanupAuthority, TemporaryProcessWaitTimeoutError,
};

/// Exit codes of the child, all distinct from an ordinary test-harness exit (0).
const OPENED: i32 = 20;
const BUSY: i32 = 21;
const FAILED: i32 = 22;
const BOUND: Duration = Duration::from_secs(30);

/// What the child's open did.
#[derive(Debug, PartialEq)]
pub enum Outcome {
    Opened,
    Busy,
    Other(String),
}

/// The child: opens `GRAX_CONTENDER_DB`, or destroys it when `GRAX_CONTENDER_DESTROY` is set, and
/// exits with the code for what happened (`Opened` means the action succeeded). An unexpected
/// error is printed to the inherited standard error, so no file is left behind. Without the
/// variable it does nothing, so a bare run of the entry point is a trivial pass.
pub fn child_body() {
    let Ok(path) = std::env::var("GRAX_CONTENDER_DB") else {
        return;
    };
    let path = PathBuf::from(path);
    let result = if std::env::var_os("GRAX_CONTENDER_DESTROY").is_some() {
        destroy_database(&path)
    } else {
        Database::open(&path).map(drop)
    };
    let code = match result {
        Ok(()) => OPENED,
        Err(StorageError::DatabaseBusy { .. }) => BUSY,
        Err(error) => {
            eprintln!("contender: unexpected error: {error:?}");
            FAILED
        }
    };
    std::process::exit(code);
}

/// Runs the entry point `entry` of this test binary as a child against the store `authority`
/// reserves, and reports what its open did. A child that does not finish in time is killed and
/// reaped before the test fails.
pub fn run_open_contender(authority: &TemporaryCleanupAuthority, entry: &str) -> Outcome {
    run_contender(authority, entry, false)
}

/// As [`run_open_contender`], and with `destroy` the child tries to destroy the store instead.
pub fn run_contender(authority: &TemporaryCleanupAuthority, entry: &str, destroy: bool) -> Outcome {
    run_contender_at(authority, entry, destroy, None)
}

/// As [`run_contender`], and with `target` the child acts on that path, which the caller keeps
/// beneath the store `authority` reserves, instead of on the reserved store itself.
pub fn run_contender_at(
    authority: &TemporaryCleanupAuthority,
    entry: &str,
    destroy: bool,
    target: Option<&Path>,
) -> Outcome {
    let exe = std::env::current_exe().expect("current_exe");
    let running = RunningTemporaryProcess::spawn(authority, |path| {
        let mut command = Command::new(exe);
        command
            .args(["--exact", entry, "--nocapture", "--test-threads=1"])
            .env("GRAX_CONTENDER_DB", target.unwrap_or(path))
            .stdout(Stdio::null());
        if destroy {
            command.env("GRAX_CONTENDER_DESTROY", "1");
        } else {
            command.env_remove("GRAX_CONTENDER_DESTROY");
        }
        command.spawn()
    })
    .expect("spawn contender");
    match running.wait_timeout(BOUND) {
        Ok(ended) => {
            let status = ended.status();
            drop(ended.into_authority());
            match status.code() {
                Some(OPENED) => Outcome::Opened,
                Some(BUSY) => Outcome::Busy,
                _ => Outcome::Other(format!("exit status {status:?}")),
            }
        }
        Err(TemporaryProcessWaitTimeoutError::TimedOut(still)) => {
            let _ = still.kill_and_wait();
            panic!("the contender did not finish within {BOUND:?}");
        }
        Err(TemporaryProcessWaitTimeoutError::Wait(error)) => {
            let message = error.source().to_string();
            let _ = error.into_running().kill_and_wait();
            panic!("waiting for the contender failed: {message}");
        }
    }
}
