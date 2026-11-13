//! Shared real-PTY spawn/readiness fixtures for Phase 6 CLI integration tests, extracted
//! byte-identical from `terminal_shell.rs`'s own established harness (the sole existing PTY
//! integration target in this crate).
//!
//! Phase 6 Slice 8, sub-slice 8b, Story 5. Pre-`support/mod.rs` (Story 7 adds the facade); each
//! consumer path-includes this file directly. Unix-only, matching `terminal_shell.rs`'s own
//! `#![cfg(unix)]` scope -- this file is compiled only as a module of that (or another Unix-only)
//! target, never standalone.
#![forbid(unsafe_code)]
#![allow(dead_code)]

use std::process::Command;
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Once};
use std::time::{Duration, Instant};

use expectrl::process::unix::WaitStatus;
use expectrl::session::OsSession;
use expectrl::Expect;
use signal_hook::consts::signal::{SIGINT, SIGQUIT};

/// How long to wait for each PTY transition (a prompt, a result, or process EOF). Sized well above
/// what a prebuilt local binary needs even when descheduled behind cargo nextest's full
/// default-parallel workload -- a real, sized budget, not an arbitrary guess. A test that
/// legitimately exceeds it points to a genuine hang or regression, never a value to keep bumping;
/// PTY flakiness is diagnosed and fixed, never hidden with a retry or `#[ignore]`.
pub const EXPECT_TIMEOUT: Duration = Duration::from_secs(90);

/// PTY geometry, fixed wide on purpose. At the conventional 80x24, this suite's own longest typed
/// lines WRAP (`:open`/`:source` echo an absolute temp-dir path), which silently breaks
/// `expect(Regex(r"grax> "))`: a wrapping line's mid-line repaint emits a SECOND, earlier `grax> `,
/// and a prompt `expect` matches THAT instead of the real post-command prompt -- unrecoverably,
/// since `PosixRawReader`'s per-`readline` `BufReader<TtyIn>` then drops whatever the test sent
/// next, un-echoed. 512 columns is ~4x the longest line this suite can produce, so the only
/// `grax> ` emitted after a `send_line` is the genuine one. Nothing in `grax-cli` consults
/// terminal width for rendering, so widening changes no test's expected output.
pub const PTY_COLUMNS: u16 = 512;
pub const PTY_ROWS: u16 = 24;

/// How often [`expect_terminated_by_signal`] re-checks `waitpid`. Small enough that the measured
/// real cost of a terminate-by-signal (single-digit milliseconds, macOS crash-reporting corpse
/// capture included) is not rounded up into something a reader would mistake for slowness, large
/// enough that the wait costs a few thousand syscalls rather than the unbounded busy-spin
/// `expectrl`'s own `expect` performs (`Session::expect_gready` loops on a non-blocking read with no
/// sleep at all).
const DEATH_POLL_INTERVAL: Duration = Duration::from_millis(2);

/// Guards [`restore_default_signal_dispositions`] so the handlers are installed exactly once per
/// test process, however many PTY sessions that process spawns and from however many threads.
static RESTORE_DISPOSITIONS: Once = Once::new();

/// Give SIGINT and SIGQUIT their default *terminate* disposition in this test process, so that every
/// `grax` child this fixture goes on to spawn starts from the same signal baseline a real
/// interactive terminal session would give it.
///
/// **This is not defensive boilerplate; it is the fix for a failure that survived five story
/// reviews.** The mechanism, end to end:
///
/// 1. POSIX requires a shell to set SIGINT and SIGQUIT to `SIG_IGN` in any command it runs
///    asynchronously while job control is off -- i.e. in anything launched with `&`, which is how an
///    automated harness typically launches a long gate run.
/// 2. `execve` resets *caught* signals to `SIG_DFL` in the new process image, but leaves `SIG_IGN`
///    **inherited**. So that one `SIG_IGN` propagates untouched down the entire chain: shell ->
///    `cargo run -p xtask -- gate` -> `cargo test -p grax-cli` -> the test binary -> `ptyprocess`'s
///    `fork` -> `exec` -> `grax`.
/// 3. `kill(child, SIGQUIT)` against that child is then a **no-op**. The child does not die, so its
///    PTY slave fds are never closed, so the master never reaches EOF, so anything waiting on that
///    death waits forever and consumes its entire [`EXPECT_TIMEOUT`] -- the exact signature
///    (`.config/nextest.toml` names it) of output that can never arrive rather than output that is
///    merely late.
///
/// That is why the failure was gate-only and near-deterministic rather than load-dependent, why only
/// the SIGQUIT half of `sigterm_and_sigquit_remain_default_terminate_escape_hatches` ever failed
/// (SIGTERM is not in POSIX's ignore-for-background-commands set, so it always kept `SIG_DFL`), and
/// why re-running the identical command by hand always passed: an interactive foreground shell
/// ignores nothing. It is also why splitting `grax-cli` into its own serialized `cargo test` step
/// did not help and could not have -- `cargo nextest`, which the gate's `--workspace` step uses,
/// normalizes dispositions for the processes it spawns and so masked the problem there, while plain
/// `cargo test` does not.
///
/// **Why installing a handler rather than assigning `SIG_DFL`.** Every direct route to `SIG_DFL`
/// (`libc::signal`, `nix::sys::signal::sigaction`, `CommandExt::pre_exec`) is an `unsafe fn`, and
/// this crate is `#![forbid(unsafe_code)]`. `signal_hook::flag::register_conditional_default` is a
/// safe function that installs a real handler whose action is `emulate_default_handler`, which for a
/// terminate-by-default signal restores `SIG_DFL` and re-raises -- so this process still dies *by*
/// the signal, exactly as `SIG_DFL` would, and Ctrl-C on a running test binary keeps working. The
/// condition flag is armed permanently; it exists only because that is the safe API's shape. The
/// part that matters for the children is that the OS-level disposition is now *caught*, which is
/// precisely the state `execve` turns back into `SIG_DFL`.
///
/// Restoring only SIGINT and SIGQUIT is deliberate: they are exactly the pair POSIX names, and both
/// are load-bearing here. SIGQUIT carries AC7's second half. SIGINT carries the documented
/// negative-control property of the real-`0x03`-keypress tests (see
/// `terminal_session_ctrl_c_cancels_a_running_statement`'s "This test is its own negative control"
/// paragraph): that control is only real if a `grax` with no SIGINT handler installed would have
/// been killed by the keypress, which an inherited `SIG_IGN` silently made untrue.
pub fn restore_default_signal_dispositions() {
    RESTORE_DISPOSITIONS.call_once(|| {
        let always = Arc::new(AtomicBool::new(true));
        for signal in [SIGINT, SIGQUIT] {
            signal_hook::flag::register_conditional_default(signal, Arc::clone(&always))
                .unwrap_or_else(|e| {
                    panic!(
                        "failed to restore the default disposition of signal {signal}, so a PTY \
                         child could silently inherit SIG_IGN and never respond to it: {e}"
                    )
                });
        }
    });
}

/// Spawn the real compiled `grax` binary under a genuine PTY, never a shell: `command` must already
/// name `CARGO_BIN_EXE_grax` directly. `TERM` is fixed for stable output. The child is force-killed
/// and reaped by `PtyProcess`'s own `Drop` impl on every exit path, including unwinding from a
/// failed assertion, so a failing test never leaves an orphan/zombie behind.
pub fn spawn_grax_pty(command: Command) -> OsSession {
    spawn_grax_pty_with_term(command, "xterm")
}

/// [`spawn_grax_pty`] with an explicit `TERM`. Only an unsupported-terminal test should pass
/// anything other than `xterm`: `rustyline` treats `dumb`/`cons25`/`emacs` as unsupported and takes
/// a wholly different `readline` path for them.
pub fn spawn_grax_pty_with_term(mut command: Command, term: &str) -> OsSession {
    // Before the fork, never after: the child inherits this process's dispositions.
    restore_default_signal_dispositions();
    command.env("TERM", term);
    let mut session = OsSession::spawn(command)
        .unwrap_or_else(|e| panic!("failed to allocate a PTY for the grax binary: {e}"));
    session
        .get_process_mut()
        .set_window_size(PTY_COLUMNS, PTY_ROWS)
        .unwrap_or_else(|e| panic!("failed to widen the PTY to {PTY_COLUMNS} columns: {e}"));
    session.set_expect_timeout(Some(EXPECT_TIMEOUT));
    session
}

/// Wait, bounded by [`EXPECT_TIMEOUT`], for `session`'s child to be **terminated by a signal**, and
/// return the `WaitStatus::Signaled` that proves it. Reaps the child, so the caller must assert on
/// the returned status rather than calling `wait` again.
///
/// Deliberately not `expect(Eof)` + `wait()`, which is how this suite used to observe a
/// signal-triggered death. EOF on the PTY master is only a second-order *consequence* of the child
/// dying (it needs every slave fd closed, which happens as a side effect of process teardown), so
/// when a signal fails to terminate the child at all, an EOF wait reports `no EOF after SIGQUIT`
/// after burning its whole budget. That message names the PTY, which is the one component that was
/// working, and it is what sent five separate story reviews looking for a PTY-timing or
/// resource-contention flake. `waitpid` observes the process disposition the assertion is actually
/// about, and distinguishes the three outcomes that matter: killed by the signal (the criterion
/// holds), exited cleanly (a handler intercepted the signal -- the criterion's real negative case,
/// now reported immediately instead of as a timeout), and still running (the signal never landed).
pub fn expect_terminated_by_signal(session: &OsSession, context: &str) -> WaitStatus {
    let start = Instant::now();
    loop {
        match session.get_process().status() {
            Ok(WaitStatus::StillAlive) => {}
            Ok(signaled @ WaitStatus::Signaled(..)) => return signaled,
            Ok(WaitStatus::Exited(_, code)) => panic!(
                "{context}: the child exited cleanly with code {code} rather than being terminated \
                 by the signal, so something intercepted it and converted it into a normal shutdown"
            ),
            Ok(other) => panic!("{context}: unexpected wait status {other:?}"),
            Err(e) => panic!("{context}: waitpid on the PTY child failed: {e}"),
        }
        let waited = start.elapsed();
        assert!(
            waited < EXPECT_TIMEOUT,
            "{context}: the child was still running {waited:?} after the signal was sent, so the \
             signal never terminated it. The disposition it was actually delivered against is the \
             thing to check first -- see `restore_default_signal_dispositions`, which exists to \
             stop an inherited SIG_IGN reaching this point."
        );
        std::thread::sleep(DEATH_POLL_INTERVAL);
    }
}

/// Send a short probe and wait for its echo, proving the child's read loop is genuinely consuming
/// input at this point (not merely that the process exists) before the caller sends a
/// timing-sensitive byte such as a real `0x03` SIGINT keypress.
pub fn confirm_readline_is_reading(session: &mut OsSession) {
    const PROBE: &str = "z9q7";
    session
        .send(PROBE)
        .unwrap_or_else(|e| panic!("failed to send the readline-liveness probe: {e}"));
    session.expect(PROBE).unwrap_or_else(|e| {
        panic!(
            "the readline-liveness probe was never echoed back -- the read loop was not yet \
             consuming input: {e}"
        )
    });
    session
        .send("\x7f\x7f\x7f\x7f")
        .unwrap_or_else(|e| panic!("failed to erase the readline-liveness probe: {e}"));
}

/// Drain the remainder of a `:help` fence, THROUGH the prompt that follows it, so the buffer is
/// empty before the caller sends anything else. `:help`'s 17-line output does not end with the
/// fence pattern a caller matches on, so a fence `expect` alone leaves further help lines AND the
/// trailing prompt still buffered; consuming through the prompt here is what makes a later
/// presence-gated `expect("grax> ")` (or a history-recall keypress sent right after) genuinely
/// wait for the NEXT prompt rather than matching one already sitting in the buffer.
pub fn settle_after_help_fence(session: &mut OsSession) {
    session
        .expect("grax> ")
        .unwrap_or_else(|e| panic!("timed out draining the :help fence's trailing prompt: {e}"));
}
