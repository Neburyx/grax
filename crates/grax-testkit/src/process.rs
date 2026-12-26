//! Parent-held subprocess handoff layered onto [`crate::TemporaryCleanupAuthority`].
//!
//! A child process receives only the exact reserved target path (through whatever ordinary means
//! the caller's own spawn closure chooses, e.g. an argument or environment variable) — this module
//! itself never passes a [`crate::TemporaryCleanupAuthority`] or any other destruction capability
//! to the closure or to the spawned child (no adversarial handle/authority-identity claim is made:
//! a caller whose own closure independently captures and separately misuses an authority clone is
//! outside this module's structural guarantee, the same caveat 7f's division already recorded for
//! database construction). The parent retains cleanup authority through spawn failure, normal exit,
//! crash, timeout, forced termination, and unwind; only a confirmed, reaped child terminal ever
//! makes that authority available again for checked cleanup (see
//! [`RunningTemporaryProcess`]/[`TerminatedTemporaryProcess`]).

use std::fmt;
use std::io;
use std::path::{Path, PathBuf};
use std::process::{Child, ExitStatus};
use std::time::{Duration, Instant};

use crate::temporary::{run_isolated, TemporaryLease};
use crate::TemporaryCleanupAuthority;

/// A parent-owned handle over a live child process bound to a reserved temporary target's cleanup
/// authority.
///
/// `lease` and `authority` are `Option`-wrapped (unlike [`crate::owned::OwnedTemporaryDatabase`]'s
/// bare fields) because this type has a *custom* [`Drop`] — the unwind-safe fallback termination
/// below — which forbids destructuring `self` by value the way
/// [`crate::owned::OwnedTemporaryDatabase::close`] does. [`Self::wait`] instead takes them via
/// `Option::take` under `&mut self`, disarming this type's own `Drop` fallback (`reaped = true`)
/// before returning them inside a [`TerminatedTemporaryProcess`].
#[derive(Debug)]
#[must_use = "a running temporary process must be waited on or explicitly retained"]
pub struct RunningTemporaryProcess {
    child: Child,
    reaped: bool,
    lease: Option<TemporaryLease>,
    authority: Option<TemporaryCleanupAuthority>,
}

impl RunningTemporaryProcess {
    /// Spawn a child at the exact path `authority` still reserves.
    ///
    /// `spawn` is never called if `authority` was already consumed. On success, this value
    /// registers a lease on `authority` (see [`TemporaryCleanupAuthority::checked_cleanup`]), so an
    /// independently held clone cannot destroy the target while a child is running, still exited-
    /// but-unreaped, or otherwise not yet confirmed terminal. On failure, the returned
    /// [`TemporaryProcessSpawnError::SpawnFailed`] embeds its own clone of `authority` declared
    /// *after* `source` — so a caller who simply drops the whole error (via `?`, propagation, or
    /// ordinary scope end) still releases whatever resource `source` may retain strictly before
    /// that embedded authority clone could attempt fallback cleanup.
    ///
    /// The reserved path is read and the lease is acquired as one atomic operation
    /// ([`TemporaryCleanupAuthority::try_acquire_lease`]), before `spawn` runs — not merely after
    /// it succeeds — closing the same TOCTOU and reentrant-construction gaps
    /// [`crate::owned::OwnedTemporaryDatabase::create`] already closes for database construction.
    /// The lease is released immediately if `spawn` fails; it is transferred into the returned
    /// `Self` on success.
    ///
    /// `spawn`'s closure receives only `&Path`: this constructor itself passes no
    /// [`TemporaryCleanupAuthority`] or other destruction capability to the closure or to the
    /// spawned child (see the module-level caveat about a caller's own closure independently
    /// capturing and misusing a separate authority clone).
    pub fn spawn<E>(
        authority: &TemporaryCleanupAuthority,
        spawn: impl FnOnce(&Path) -> Result<Child, E>,
    ) -> Result<Self, TemporaryProcessSpawnError<E>> {
        let Some((path, lease)) = authority.try_acquire_lease() else {
            return Err(TemporaryProcessSpawnError::AuthorityConsumed);
        };
        // Isolate a panic from `spawn` itself: if the caller's closure spawns a child and then
        // panics before returning it (e.g. risky work after its own `Command::spawn()` call), the
        // resulting `Child` is unrecoverable from here — there is no handle to kill/reap. Failing
        // closed (leaking `lease` instead of dropping it) ensures cleanup can never be permitted
        // without an independently confirmed terminal in that scenario, exactly like `Drop`'s own
        // fail-closed policy below; the original panic is then resumed unchanged.
        match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| spawn(&path))) {
            Ok(Ok(child)) => Ok(Self {
                child,
                reaped: false,
                lease: Some(lease),
                authority: Some(authority.clone()),
            }),
            Ok(Err(source)) => {
                // Release the lease here (spawn failed) rather than leaving it embedded anywhere
                // the error might retain it indefinitely.
                drop(lease);
                Err(TemporaryProcessSpawnError::SpawnFailed {
                    path,
                    source,
                    authority: authority.clone(),
                })
            }
            Err(payload) => {
                std::mem::forget(lease);
                std::panic::resume_unwind(payload);
            }
        }
    }

    /// Block until the child exits, exposing its exact terminal [`ExitStatus`] (normal exit, a
    /// signalled crash/abort, or any other non-success exit).
    ///
    /// On success, the lease and authority move into the returned [`TerminatedTemporaryProcess`];
    /// this value's own `Drop` fallback is disarmed first (`reaped = true`), so it neither
    /// re-waits nor releases anything a second time.
    ///
    /// On a wait-system error, the full running state — child, lease, and authority — is preserved
    /// inside the returned [`TemporaryProcessWaitError`] for a caller-driven retry; a failed wait
    /// never discards the child or authority, and this value's own `Drop` fallback still protects
    /// it if the caller drops the error instead of retrying.
    pub fn wait(mut self) -> Result<TerminatedTemporaryProcess, TemporaryProcessWaitError> {
        match self.child.wait() {
            Ok(status) => Ok(self.terminate_with(status)),
            Err(source) => Err(TemporaryProcessWaitError {
                running: self,
                source,
            }),
        }
    }

    /// Bounded terminal observation: poll for the child's exit until either it exits or `timeout`
    /// elapses.
    ///
    /// If the child has exited by the time a poll observes it, produces the exact same
    /// [`TerminatedTemporaryProcess`] as [`Self::wait`]. If the deadline elapses first, returns
    /// [`TemporaryProcessWaitTimeoutError::TimedOut`] carrying the full running state completely
    /// untouched: no cleanup, no lost child handle, no released lease, and the child is *not*
    /// reinterpreted as terminal. A `try_wait` system error returns
    /// [`TemporaryProcessWaitTimeoutError::Wait`], reusing [`TemporaryProcessWaitError`] rather
    /// than inventing a parallel type for the same failure mode.
    pub fn wait_timeout(
        mut self,
        timeout: Duration,
    ) -> Result<TerminatedTemporaryProcess, TemporaryProcessWaitTimeoutError> {
        // `checked_add` avoids a panic for a valid but unrepresentable `Duration` (e.g.
        // `Duration::MAX`): if the deadline itself would overflow `Instant`, there is effectively
        // no meaningful bound to honor, so this degrades to polling without a deadline rather than
        // panicking mid-method (a panic here would unwind through `self`, triggering `Drop`'s
        // fallback kill/reap and thereby *terminating* the child -- exactly the "no termination
        // before the bound" guarantee this method exists to uphold).
        let deadline = Instant::now().checked_add(timeout);
        loop {
            match self.child.try_wait() {
                Ok(Some(status)) => return Ok(self.terminate_with(status)),
                Ok(None) => {
                    if let Some(deadline) = deadline {
                        let now = Instant::now();
                        if now >= deadline {
                            return Err(TemporaryProcessWaitTimeoutError::TimedOut(self));
                        }
                        std::thread::sleep(POLL_INTERVAL.min(deadline - now));
                    } else {
                        std::thread::sleep(POLL_INTERVAL);
                    }
                }
                Err(source) => {
                    return Err(TemporaryProcessWaitTimeoutError::Wait(
                        TemporaryProcessWaitError {
                            running: self,
                            source,
                        },
                    ));
                }
            }
        }
    }

    /// Explicit forced termination: kill the child, then reap it.
    ///
    /// A `kill` failure most commonly means the child already exited (an "already exited" race);
    /// per the sub-slice contract, that race is resolved by observing the actual terminal status —
    /// via a non-blocking check — rather than by treating the `kill` failure alone as license to
    /// proceed with cleanup. If the child is confirmed already terminal, this still succeeds; if it
    /// is confirmed still running, the original `kill` error is returned immediately rather than
    /// falling through to a blocking `wait()` that could hang indefinitely if the signal genuinely
    /// failed to terminate the child. On success, produces the same [`TerminatedTemporaryProcess`]
    /// as [`Self::wait`]. On failure, returns [`TemporaryProcessTerminationError`], preserving the
    /// child, lease, and authority for a caller-driven retry — the same guarantee [`Self::wait`]'s
    /// own failure already has, under this method's own distinct, dedicated-termination error type.
    pub fn kill_and_wait(
        mut self,
    ) -> Result<TerminatedTemporaryProcess, TemporaryProcessTerminationError> {
        match kill_and_reap(&mut self.child) {
            Ok(status) => Ok(self.terminate_with(status)),
            Err(source) => Err(TemporaryProcessTerminationError {
                running: self,
                source,
            }),
        }
    }

    /// Shared terminal construction: disarm this value's own `Drop` fallback (`reaped = true`) and
    /// move `lease`/`authority` into a fresh [`TerminatedTemporaryProcess`] carrying `status`. Used
    /// by every method that reaches a confirmed terminal ([`Self::wait`], [`Self::wait_timeout`],
    /// [`Self::kill_and_wait`]), so the disarm-and-move sequence exists in exactly one place.
    fn terminate_with(mut self, status: ExitStatus) -> TerminatedTemporaryProcess {
        self.reaped = true;
        let lease = self
            .lease
            .take()
            .expect("lease present until moved by a terminalizing method");
        let authority = self
            .authority
            .take()
            .expect("authority present until moved by a terminalizing method");
        TerminatedTemporaryProcess {
            status,
            lease,
            authority,
        }
    }
}

/// Poll interval used by [`RunningTemporaryProcess::wait_timeout`]'s bounded wait loop.
const POLL_INTERVAL: Duration = Duration::from_millis(10);

/// Issue `kill`, then reap the child. An "already exited" `kill` failure is resolved by a
/// non-blocking `try_wait` check (returning the real terminal status if the child had already
/// exited, or the original `kill` error immediately if it is confirmed still running) — never by
/// treating the `kill` failure alone as evidence the child is gone, and never by falling through
/// to a blocking `wait()` that could hang forever if the signal genuinely failed. Shared by
/// [`RunningTemporaryProcess::kill_and_wait`] (which propagates the exact error to its caller) and
/// `Drop for RunningTemporaryProcess`'s own best-effort fallback (which only checks `Ok`/`Err`),
/// so the kill-then-reap sequence exists in exactly one place.
fn kill_and_reap(child: &mut Child) -> io::Result<ExitStatus> {
    if let Err(kill_err) = child.kill() {
        // A `kill` failure most commonly means the child already exited (the "already exited"
        // race) -- confirmed via a non-blocking `try_wait`, never by proceeding straight to a
        // blocking `wait()`, which could hang indefinitely if the child is somehow still alive and
        // unresponsive to the signal for some other reason. This keeps both `Drop`'s fallback and
        // `RunningTemporaryProcess::kill_and_wait` itself non-hanging.
        return match child.try_wait() {
            Ok(Some(status)) => Ok(status),
            Ok(None) => Err(kill_err),
            Err(wait_err) => Err(wait_err),
        };
    }
    child.wait()
}

impl Drop for RunningTemporaryProcess {
    /// Unwind-safe last-resort termination: if this value is dropped without ever having reached a
    /// confirmed terminal (via [`Self::wait`], [`Self::wait_timeout`], or [`Self::kill_and_wait`]),
    /// best-effort kill and reap the child *before* this value's own field-order drop releases
    /// `lease`/`authority` — so an authority fallback triggered by that release can never observe a
    /// still-running child still holding the target. Panics during this fallback are isolated
    /// exactly like [`crate::temporary::TemporaryDatabaseTarget`]'s own `Drop` and cannot replace an
    /// active unwind already in progress.
    ///
    /// If the fallback kill/wait cannot *confirm* the child is actually reaped (a `wait()` error,
    /// or a panic caught by the isolation above before it could complete), this fails closed:
    /// `lease`/`authority` are deliberately leaked (`mem::forget`) instead of being allowed to drop
    /// normally, so no cleanup can ever be permitted for this target from this process without an
    /// independently confirmed terminal. This is a last resort only — [`Self::kill_and_wait`] is the
    /// primary, retryable termination path, which surfaces a failure to the caller instead of
    /// silently leaking.
    fn drop(&mut self) {
        if self.reaped {
            return;
        }
        let child = &mut self.child;
        let mut confirmed_terminal = false;
        run_isolated(|| {
            if kill_and_reap(child).is_ok() {
                confirmed_terminal = true;
            }
        });
        if !confirmed_terminal {
            if let Some(lease) = self.lease.take() {
                std::mem::forget(lease);
            }
            if let Some(authority) = self.authority.take() {
                std::mem::forget(authority);
            }
        }
    }
}

/// Failure spawning a child process over a reserved temporary target.
///
/// `SpawnFailed` declares `source` before `authority`: dropping this whole error as one value (no
/// manual choreography required) always releases whatever `source` may retain before the embedded
/// authority clone can attempt fallback cleanup.
#[derive(Debug)]
pub enum TemporaryProcessSpawnError<E> {
    /// The supplied authority's token was already consumed before spawn was attempted.
    AuthorityConsumed,
    /// `spawn` itself failed at `path`; `authority` is a clone still available for an explicit,
    /// checked retry regardless of when this error itself eventually drops.
    SpawnFailed {
        path: PathBuf,
        source: E,
        authority: TemporaryCleanupAuthority,
    },
}

impl<E> TemporaryProcessSpawnError<E> {
    /// The still-available authority clone, if spawn failed after a path was reserved.
    pub fn authority(&self) -> Option<&TemporaryCleanupAuthority> {
        match self {
            Self::AuthorityConsumed => None,
            Self::SpawnFailed { authority, .. } => Some(authority),
        }
    }
}

impl<E: fmt::Display> fmt::Display for TemporaryProcessSpawnError<E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::AuthorityConsumed => {
                write!(f, "temporary process spawn: authority already consumed")
            }
            Self::SpawnFailed { path, source, .. } => {
                write!(
                    f,
                    "temporary process spawn failed at {}: {source}",
                    path.display()
                )
            }
        }
    }
}

impl<E: std::error::Error + 'static> std::error::Error for TemporaryProcessSpawnError<E> {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::AuthorityConsumed => None,
            Self::SpawnFailed { source, .. } => Some(source),
        }
    }
}

/// A confirmed, reaped child terminal, still carrying the surviving cleanup authority.
///
/// No custom `Drop`: the child is already reaped, so ordinary field-order glue is correct — nothing
/// further needs coordinating before releasing `lease`, then `authority`.
#[derive(Debug)]
#[must_use = "a terminated temporary process must be retained or its authority recovered"]
pub struct TerminatedTemporaryProcess {
    status: ExitStatus,
    // Declared before `authority` so ordinary field-order drop glue (for an unconsumed value that
    // is simply dropped, never calling `into_authority`) still releases the lease before the
    // authority — matching `RetainedTemporaryProduct`'s own field-order rationale. `into_authority`
    // itself does not rely on this declaration order: it releases the lease via an explicit
    // `drop(lease)` call before returning `authority` (see that method).
    lease: TemporaryLease,
    authority: TemporaryCleanupAuthority,
}

impl TerminatedTemporaryProcess {
    /// The child's exact terminal exit status (normal exit, a signalled crash/abort on Unix, or
    /// any other non-success exit) — this module makes no classification of its own beyond what
    /// [`ExitStatus`] itself exposes.
    pub fn status(&self) -> ExitStatus {
        self.status
    }

    /// Recover the surviving [`TemporaryCleanupAuthority`] for reuse (e.g. a post-exit or
    /// post-crash reopen via [`crate::owned::OwnedTemporaryDatabase::create`] for recovery
    /// inspection, followed by an ordinary checked cleanup).
    ///
    /// This is the only path from a *confirmed terminal* to a bare, live authority — a running or
    /// timed-out process never reaches one this way (a spawn *failure*, before any child exists,
    /// separately surfaces its own authority via [`TemporaryProcessSpawnError::authority`], which
    /// is unrelated to a terminal handback). Legal to destructure `self` by value here (unlike
    /// [`crate::process::RunningTemporaryProcess`]): this type has no custom `Drop`. The explicit
    /// `drop(lease)` below releases the lease before `authority` is returned — this ordering comes
    /// from that explicit call, not from field declaration order (destructuring itself imposes no
    /// drop order) — so an immediate reopen attempt against the returned authority is never
    /// spuriously refused busy by this now-consumed value's own lease. `status` is dropped along
    /// with `self`: a caller inspects the exact child outcome via [`Self::status`] (which takes
    /// `&self` and returns a `Copy` value) *before* calling this method, if needed — nothing this
    /// method or anything done with the recovered authority afterward (a successful or failed
    /// reopen, a busy refusal, a later retry) can retroactively alter or erase an exit status
    /// already read.
    pub fn into_authority(self) -> TemporaryCleanupAuthority {
        let Self {
            lease, authority, ..
        } = self;
        drop(lease);
        authority
    }
}

/// Failure waiting for a running child process to exit.
///
/// Preserves the full running state (child, lease, and authority) for a caller-driven retry; a
/// failed wait never discards the child or authority.
#[derive(Debug)]
pub struct TemporaryProcessWaitError {
    running: RunningTemporaryProcess,
    source: io::Error,
}

impl TemporaryProcessWaitError {
    /// Recover the still-running process for a retry.
    pub fn into_running(self) -> RunningTemporaryProcess {
        self.running
    }

    /// The underlying wait-system failure.
    pub fn source(&self) -> &io::Error {
        &self.source
    }
}

impl fmt::Display for TemporaryProcessWaitError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "temporary process wait failed: {}", self.source)
    }
}

impl std::error::Error for TemporaryProcessWaitError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.source)
    }
}

/// Outcome of [`RunningTemporaryProcess::wait_timeout`] other than a confirmed terminal.
#[derive(Debug)]
pub enum TemporaryProcessWaitTimeoutError {
    /// The deadline elapsed before the child exited; the running state is fully intact — no
    /// cleanup, no lost child handle, no released lease, and the child is not reinterpreted as
    /// terminal.
    TimedOut(RunningTemporaryProcess),
    /// The underlying `try_wait` system call itself failed.
    Wait(TemporaryProcessWaitError),
}

impl TemporaryProcessWaitTimeoutError {
    /// Recover the still-running process for a retry, from either variant.
    pub fn into_running(self) -> RunningTemporaryProcess {
        match self {
            Self::TimedOut(running) => running,
            Self::Wait(error) => error.into_running(),
        }
    }
}

impl fmt::Display for TemporaryProcessWaitTimeoutError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::TimedOut(_) => write!(f, "temporary process wait timed out"),
            Self::Wait(error) => write!(f, "{error}"),
        }
    }
}

impl std::error::Error for TemporaryProcessWaitTimeoutError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::TimedOut(_) => None,
            Self::Wait(error) => Some(error),
        }
    }
}

/// Failure explicitly terminating a running child process via
/// [`RunningTemporaryProcess::kill_and_wait`].
///
/// Preserves the full running state (child, lease, and authority) for a caller-driven retry — the
/// same guarantee [`TemporaryProcessWaitError`] already has, under this method's own distinct,
/// dedicated-termination error type.
#[derive(Debug)]
pub struct TemporaryProcessTerminationError {
    running: RunningTemporaryProcess,
    source: io::Error,
}

impl TemporaryProcessTerminationError {
    /// Recover the still-running process for a retry.
    pub fn into_running(self) -> RunningTemporaryProcess {
        self.running
    }

    /// The underlying termination failure.
    pub fn source(&self) -> &io::Error {
        &self.source
    }
}

impl fmt::Display for TemporaryProcessTerminationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "temporary process kill-and-wait failed: {}", self.source)
    }
}

impl std::error::Error for TemporaryProcessTerminationError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.source)
    }
}

/// All tests here spawn real Unix shell utilities/signals (`sh`, `true`, `false`, `kill -ABRT`,
/// `sleep`, `ps`); this module is Unix-only, matching this crate's existing platform posture
/// (e.g. `temporary.rs`'s own `#[cfg(unix)]`-gated symlink/permission behavior).
#[cfg(unix)]
#[cfg(test)]
mod tests {
    use super::*;
    use crate::TemporaryDatabaseTarget;
    use std::process::Command;

    fn authority(tag: &str) -> TemporaryCleanupAuthority {
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap())
    }

    /// A real, short-lived child that writes the exact path it was given (via its one CLI
    /// argument) to a marker file, proving the child saw only the path -- no authority, no other
    /// capability -- through the ordinary means the caller's own spawn closure chose.
    fn spawn_path_writer(
        authority: &TemporaryCleanupAuthority,
        marker: &Path,
    ) -> RunningTemporaryProcess {
        let marker = marker.to_path_buf();
        RunningTemporaryProcess::spawn::<io::Error>(authority, move |path| {
            Command::new("sh")
                .arg("-c")
                .arg("printf '%s' \"$1\" > \"$2\"")
                .arg("--")
                .arg(path)
                .arg(&marker)
                .spawn()
        })
        .unwrap()
    }

    /// Poll (bounded) for `pid` to fully vanish from the process table -- a genuinely reaped
    /// process disappears; a killed-but-unreaped process instead lingers as a zombie, which
    /// `ps -p <pid>` still reports. This distinguishes real reaping from merely "the signal was
    /// sent" or "cleanup happened to succeed."
    fn wait_for_pid_to_vanish(pid: u32) -> bool {
        for _ in 0..200 {
            let status = Command::new("ps")
                .arg("-p")
                .arg(pid.to_string())
                .status()
                .expect("`ps` must be runnable in this test environment");
            if !status.success() {
                return true;
            }
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        false
    }

    #[test]
    fn spawn_success_gives_the_child_only_the_reserved_path() {
        let authority = authority("process-spawn-success");
        let path = authority.path().unwrap();
        let marker_dir = std::env::temp_dir();
        let marker = marker_dir.join(format!("grax-process-marker-{}", std::process::id()));
        let _ = std::fs::remove_file(&marker);

        let running = spawn_path_writer(&authority, &marker);
        let terminated = running.wait().unwrap();
        assert!(terminated.status().success());

        let written = std::fs::read_to_string(&marker).unwrap();
        assert_eq!(written, path.to_string_lossy());
        let _ = std::fs::remove_file(&marker);

        // `terminated` still holds its own lease (for `Drop`-ordering purposes); it must release
        // before the original `authority` handle's own checked cleanup can proceed.
        drop(terminated);
        authority.checked_cleanup().unwrap();
    }

    #[test]
    fn spawn_failure_leaves_authority_untouched_for_a_later_success() {
        let authority = authority("process-spawn-fail-then-succeed");
        let failed = RunningTemporaryProcess::spawn(&authority, |_path| {
            Err::<Child, _>(io::Error::other("deliberate spawn failure"))
        });
        let Err(error) = failed else {
            panic!("expected spawn failure to propagate");
        };
        assert!(matches!(
            error,
            TemporaryProcessSpawnError::SpawnFailed { .. }
        ));
        assert!(error.authority().is_some());
        assert!(authority.is_available());

        let running =
            RunningTemporaryProcess::spawn(&authority, |_path| Command::new("true").spawn())
                .unwrap();
        let terminated = running.wait().unwrap();
        assert!(terminated.status().success());
        drop(terminated);
        authority.checked_cleanup().unwrap();
    }

    #[test]
    // The whole point of this test is a child that becomes unrecoverable (never waited on) from
    // `spawn()`'s own perspective after a panic; the resulting zombie is an intentional, understood
    // consequence being proven here, not an oversight.
    #[allow(clippy::zombie_processes)]
    fn a_panic_after_a_successful_spawn_leaks_the_lease_instead_of_releasing_it() {
        let authority = authority("process-spawn-panic-after-success");
        // A closure that spawns a real child, then panics before ever returning it -- the resulting
        // `Child` is unrecoverable from `spawn()`'s own perspective (it never escapes this
        // panicking closure), so there is no handle left to kill/reap. `spawn()` must fail closed:
        // leak the lease rather than release it, so cleanup can never be permitted without an
        // independently confirmed terminal in this unrecoverable scenario, and resume the original
        // panic unchanged.
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            RunningTemporaryProcess::spawn(&authority, |_path| -> Result<Child, io::Error> {
                let _child = Command::new("true").spawn().unwrap();
                panic!("simulated panic after a successful spawn, before returning the child");
            })
        }));
        let payload = result.expect_err("the panic must propagate through spawn()");
        assert_eq!(
            payload.downcast_ref::<&'static str>().copied(),
            Some("simulated panic after a successful spawn, before returning the child"),
            "the original panic payload must survive spawn()'s own unwind isolation"
        );
        assert!(
            authority.checked_cleanup().is_err(),
            "the leaked lease must permanently refuse cleanup, matching Drop's own fail-closed policy"
        );
    }

    #[test]
    fn wait_exposes_normal_success_and_nonzero_exit_distinctly() {
        let auth_success = authority("process-wait-normal");
        let running =
            RunningTemporaryProcess::spawn(&auth_success, |_path| Command::new("true").spawn())
                .unwrap();
        let terminated = running.wait().unwrap();
        assert!(terminated.status().success());
        drop(terminated);
        auth_success.checked_cleanup().unwrap();

        let auth_nonzero = authority("process-wait-nonzero");
        let running =
            RunningTemporaryProcess::spawn(&auth_nonzero, |_path| Command::new("false").spawn())
                .unwrap();
        let terminated = running.wait().unwrap();
        assert!(!terminated.status().success());
        assert_eq!(terminated.status().code(), Some(1));
        drop(terminated);
        auth_nonzero.checked_cleanup().unwrap();
    }

    #[test]
    fn wait_exposes_a_signalled_crash_terminal() {
        use std::os::unix::process::ExitStatusExt;

        let authority = authority("process-wait-signalled");
        let running = RunningTemporaryProcess::spawn(&authority, |_path| {
            // A child that immediately sends SIGABRT to itself, simulating a hard crash.
            Command::new("sh").arg("-c").arg("kill -ABRT $$").spawn()
        })
        .unwrap();
        let terminated = running.wait().unwrap();
        assert!(!terminated.status().success());
        assert_eq!(terminated.status().signal(), Some(libc_sigabrt()));
        drop(terminated);
        authority.checked_cleanup().unwrap();
    }

    fn libc_sigabrt() -> i32 {
        6 // SIGABRT is signal 6 on Linux and macOS.
    }

    #[test]
    fn wait_error_structurally_preserves_the_running_state_for_retry() {
        // A genuine OS-level `wait()` failure cannot be deterministically forced here without
        // unsafe code: probing confirms `std::process::Child` caches the exit status once
        // observed (via `try_wait`), so a subsequent `wait()` call on an already-reaped child
        // returns the cached `Ok(status)` again, never an `Err`. This test instead proves the
        // structural retry contract directly -- `TemporaryProcessWaitError` genuinely preserves
        // the running state (private-field construction is legal here: `mod tests` is a
        // descendant of the module that defines these types) and `into_running()` hands back a
        // value that remains fully usable for a subsequent, real, successful `wait()`.
        let authority = authority("process-wait-error-preserves-state");
        let running =
            RunningTemporaryProcess::spawn(&authority, |_path| Command::new("true").spawn())
                .unwrap();
        let synthetic_source = io::Error::other("synthetic wait failure for structural proof");
        let error = TemporaryProcessWaitError {
            running,
            source: synthetic_source,
        };
        assert_eq!(
            error.source().to_string(),
            "synthetic wait failure for structural proof"
        );
        let recovered = error.into_running();
        let terminated = recovered.wait().unwrap();
        assert!(terminated.status().success());
        drop(terminated);
        authority.checked_cleanup().unwrap();
    }

    #[test]
    fn wait_timeout_returns_promptly_when_the_child_exits_within_the_bound() {
        let authority = authority("process-timeout-within-bound");
        let running =
            RunningTemporaryProcess::spawn(&authority, |_path| Command::new("true").spawn())
                .unwrap();
        let started = Instant::now();
        let terminated = running
            .wait_timeout(Duration::from_secs(5))
            .expect("child exits well within the bound");
        // Genuinely proves "promptly," not merely "eventually": an implementation that always
        // waited out the full bound before returning would still satisfy every other assertion in
        // this test, so this elapsed-time check is the one that actually distinguishes prompt
        // return from a disguised full-timeout wait.
        assert!(
            started.elapsed() < Duration::from_secs(1),
            "a trivially fast child must not make wait_timeout wait anywhere near its 5s bound"
        );
        assert!(terminated.status().success());
        drop(terminated);
        authority.checked_cleanup().unwrap();
    }

    #[test]
    fn wait_timeout_returns_timed_out_with_a_usable_running_state() {
        let authority = authority("process-timeout-exceeds-bound");
        let running = RunningTemporaryProcess::spawn(&authority, |_path| {
            Command::new("sh").arg("-c").arg("exec sleep 30").spawn()
        })
        .unwrap();
        let pid = running.child.id();

        let outcome = running.wait_timeout(Duration::from_millis(50));
        let TemporaryProcessWaitTimeoutError::TimedOut(running_again) =
            outcome.expect_err("the child outlives the short bound")
        else {
            panic!("expected TimedOut, not a wait-system error");
        };
        assert_eq!(
            running_again.child.id(),
            pid,
            "the timed-out running state must be the exact same child, not a new one"
        );

        // The recovered running state remains fully usable for a later forced termination.
        let terminated = running_again.kill_and_wait().unwrap();
        assert!(!terminated.status().success());
        drop(terminated);
        authority.checked_cleanup().unwrap();
    }

    #[test]
    fn wait_timeout_does_not_panic_on_an_unrepresentable_deadline() {
        // Regression proof: `Instant::now() + Duration::MAX` would panic on overflow; a panic here
        // would unwind through `self`, running `Drop`'s fallback and thereby *terminating* the
        // child before any bound was actually honored -- exactly what this method must not do.
        // `wait_timeout` must instead degrade to polling without a deadline rather than panicking.
        let authority = authority("process-timeout-unrepresentable-deadline");
        let running =
            RunningTemporaryProcess::spawn(&authority, |_path| Command::new("true").spawn())
                .unwrap();
        let terminated = running
            .wait_timeout(Duration::MAX)
            .expect("a trivially fast child must still be observed as terminal, not panic");
        assert!(terminated.status().success());
        drop(terminated);
        authority.checked_cleanup().unwrap();
    }

    #[test]
    fn kill_and_wait_terminates_a_long_lived_child() {
        let authority = authority("process-kill-and-wait-long-lived");
        let running = RunningTemporaryProcess::spawn(&authority, |_path| {
            Command::new("sh").arg("-c").arg("sleep 30").spawn()
        })
        .unwrap();
        let pid = running.child.id();
        let terminated = running.kill_and_wait().unwrap();
        assert!(!terminated.status().success());
        drop(terminated);
        assert!(
            wait_for_pid_to_vanish(pid),
            "child process {pid} must be fully reaped after kill_and_wait"
        );
        authority.checked_cleanup().unwrap();
    }

    #[test]
    fn kill_and_wait_still_reaches_a_confirmed_terminal_for_an_already_exited_child() {
        let authority = authority("process-kill-and-wait-already-exited");
        let mut running =
            RunningTemporaryProcess::spawn(&authority, |_path| Command::new("true").spawn())
                .unwrap();
        // Poll (bounded) until the child has genuinely exited on its own, confirmed directly via
        // `try_wait` (legal here: `mod tests` is a descendant module) -- so `kill_and_wait`'s own
        // subsequent `kill()` call is guaranteed to race against an already-exited child,
        // deterministically proving the "already exited" race is resolved by observing the real
        // terminal status (which `try_wait` already cached) rather than by treating `kill`'s own
        // failure as evidence of anything.
        let mut confirmed_exited = false;
        for _ in 0..200 {
            if running.child.try_wait().unwrap().is_some() {
                confirmed_exited = true;
                break;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        assert!(
            confirmed_exited,
            "the child must exit on its own within the poll bound"
        );
        let terminated = running
            .kill_and_wait()
            .expect("an already-exited child must still reach a confirmed terminal, not an error");
        assert!(terminated.status().success());
        drop(terminated);
        authority.checked_cleanup().unwrap();
    }

    #[test]
    fn termination_error_structurally_preserves_the_running_state_for_retry() {
        // Mirrors `wait_error_structurally_preserves_the_running_state_for_retry`: a genuine
        // OS-level termination failure cannot be deterministically forced without unsafe code, so
        // this proves the structural retry contract directly by constructing the error state
        // (legal here: `mod tests` is a descendant module).
        let authority = authority("process-termination-error-preserves-state");
        let running = RunningTemporaryProcess::spawn(&authority, |_path| {
            Command::new("sh").arg("-c").arg("sleep 30").spawn()
        })
        .unwrap();
        let synthetic_source =
            io::Error::other("synthetic termination failure for structural proof");
        let error = TemporaryProcessTerminationError {
            running,
            source: synthetic_source,
        };
        assert_eq!(
            error.source().to_string(),
            "synthetic termination failure for structural proof"
        );
        let recovered = error.into_running();
        let terminated = recovered
            .kill_and_wait()
            .expect("the recovered running state must remain fully usable for a real retry");
        assert!(!terminated.status().success());
        drop(terminated);
        authority.checked_cleanup().unwrap();
    }

    #[test]
    fn dropping_a_process_recovered_from_a_timeout_still_reaps_the_child() {
        let authority = authority("process-timeout-then-drop-reaps");
        let running = RunningTemporaryProcess::spawn(&authority, |_path| {
            Command::new("sh").arg("-c").arg("exec sleep 30").spawn()
        })
        .unwrap();
        let outcome = running.wait_timeout(Duration::from_millis(50));
        let TemporaryProcessWaitTimeoutError::TimedOut(running_again) =
            outcome.expect_err("the child outlives the short bound")
        else {
            panic!("expected TimedOut, not a wait-system error");
        };
        let pid = running_again.child.id();
        // Dropped without any explicit termination call: Pass 1's `Drop` fallback must still reap
        // the child recovered from a timeout, proving the shared `kill_and_reap` helper didn't
        // regress `Drop`'s own behavior.
        drop(running_again);
        assert!(
            wait_for_pid_to_vanish(pid),
            "child process {pid} recovered from a timeout must still be fully reaped on drop"
        );
        authority.checked_cleanup().unwrap();
    }

    #[test]
    fn dropping_a_running_process_without_waiting_reaps_the_child_process() {
        let authority = authority("process-drop-reaps");
        let running = RunningTemporaryProcess::spawn(&authority, |_path| {
            Command::new("sh").arg("-c").arg("sleep 30").spawn()
        })
        .unwrap();
        let pid = running.child.id();
        // Dropped without an explicit `wait()`: the fallback `Drop` must kill and reap the child so
        // no zombie/orphan survives, and the authority must remain usable afterward.
        drop(running);
        assert!(
            wait_for_pid_to_vanish(pid),
            "child process {pid} must be fully reaped, not left lingering as a zombie"
        );
        authority.checked_cleanup().unwrap();
    }

    #[test]
    fn a_panic_while_a_running_process_is_alive_still_reaps_the_child() {
        let authority = authority("process-drop-reaps-panic");
        let path_for_authority = authority.clone();
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let running = RunningTemporaryProcess::spawn(&path_for_authority, |_path| {
                Command::new("sh").arg("-c").arg("sleep 30").spawn()
            })
            .unwrap();
            let pid = running.child.id();
            (pid, running)
        }));
        let (pid, running) = result.unwrap();
        let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _keep_alive = running;
            panic!("simulated test failure while the child is still running");
        }));
        let payload = panicked.expect_err("the panic must propagate, not be swallowed");
        assert_eq!(
            payload.downcast_ref::<&'static str>().copied(),
            Some("simulated test failure while the child is still running"),
            "the original panic payload must survive the running process's Drop fallback"
        );
        assert!(
            wait_for_pid_to_vanish(pid),
            "child process {pid} must be fully reaped during unwind, not left as a zombie"
        );
        authority.checked_cleanup().unwrap();
    }

    #[test]
    fn into_authority_composes_with_owned_temporary_database_for_recovery() {
        use crate::owned::OwnedTemporaryDatabase;
        use grax_storage::Database;

        let authority = authority("process-into-authority-recovery");
        // A trivial child exit stands in for the real crash-rig pattern Pass 7 will adopt (a child
        // that owned the database and exited/crashed); this test proves the authority-handback
        // composition mechanism itself, independent of what the child actually did to the target.
        let running =
            RunningTemporaryProcess::spawn(&authority, |_path| Command::new("true").spawn())
                .unwrap();
        let terminated = running.wait().unwrap();
        assert!(terminated.status().success());

        let recovered_authority = terminated.into_authority();
        // The lease released before `authority` was handed back: an immediate real database
        // construction attempt against the recovered authority must not be spuriously refused busy.
        let owned =
            OwnedTemporaryDatabase::create(&recovered_authority, |path| Database::create(path))
                .unwrap();
        owned.close().unwrap();
    }

    #[test]
    fn into_authority_preserves_the_primary_exit_status_regardless_of_later_recovery_outcome() {
        let authority = authority("process-into-authority-status-preserved");
        let running =
            RunningTemporaryProcess::spawn(&authority, |_path| Command::new("false").spawn())
                .unwrap();
        let terminated = running.wait().unwrap();
        // Read the primary result BEFORE recovering the authority.
        let status_before = terminated.status();
        assert!(!status_before.success());

        let recovered_authority = terminated.into_authority();
        // Whatever happens to the recovered authority next (here, a successful cleanup) cannot
        // retroactively change the exit status already read above -- there is no live coupling
        // between the two once `into_authority` has returned.
        recovered_authority.checked_cleanup().unwrap();
        assert!(!status_before.success());
        assert_eq!(status_before.code(), Some(1));
    }
}
