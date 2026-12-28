//! Real-PTY integration coverage for sub-slice 2b's terminal reader branch: Story 1 proved the
//! reader-selection boundary reaches a real prompt and exits cleanly; Story 2 proves real
//! character-level line editing (a mistyped, then corrected, then submitted query) through the same
//! compiled binary.
//!
//! `expectrl` 0.9.0 has both a `cfg(unix)` backend (`ptyprocess`+`nix`) and a `cfg(windows)` backend
//! (`conpty`); this harness deliberately targets only the Unix backend, since this workspace has no
//! Windows target or CI leg to build or exercise the alternate backend against -- a stated,
//! deliberate scope limit, not a claim that `expectrl` itself lacks Windows support.
#![forbid(unsafe_code)]
#![cfg(unix)]

use std::path::PathBuf;
use std::process::Command;
use std::time::Duration;

use expectrl::process::unix::{Signal, WaitStatus};
use expectrl::session::OsSession;
use expectrl::{Eof, Expect, Needle, Regex};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};

#[path = "support/mod.rs"]
mod support;
use support::credential_words as support_credential_words;
use support::loopback as support_loopback;
use support::pty as support_pty;

// Phase 6 Slice 8, sub-slice 8b, Story 5 (path updated by Story 7's facade consolidation):
// `spawn_grax_pty`/`spawn_grax_pty_with_term`/
// `confirm_readline_is_reading`/`settle_after_help_fence` now delegate to the shared
// `tests/support/pty.rs` fixture the new `phase6_gate::interactive_smoke` canonical witness also
// consumes. The full rationale for the 512-column PTY geometry, the 90s timeout, and the
// readline-liveness probe's mechanism has moved to `support/pty.rs` as the single canonical copy
// (previously duplicated in full here) -- see it for the complete detail, not this file.
//
// `EXPECT_TIMEOUT` stays as a local alias because it remains genuinely read by several call sites
// below (`set_expect_timeout`/`set_read_timeout`/`recv_timeout`). `PTY_COLUMNS` stays too, but
// only as a `dead_code`-allowed alias: no call site reads it directly any more (every geometry
// call site now goes through `support_pty::` directly), but this file's own doc comments still
// intra-doc-link to it (`[\`PTY_COLUMNS\`]`) in four places. `PTY_ROWS` had neither a remaining
// call site nor a remaining intra-doc link, so it was removed outright rather than kept as an
// unjustified dead alias (Codex review round 1 finding on this pass).
const EXPECT_TIMEOUT: Duration = support_pty::EXPECT_TIMEOUT;
#[allow(dead_code)]
const PTY_COLUMNS: u16 = support_pty::PTY_COLUMNS;

fn tmp(tag: &str) -> PathBuf {
    let p = std::env::temp_dir().join(format!(
        "grax-cli-s2b-s1-{}-{}-{}.graxdb",
        std::process::id(),
        tag,
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_file(&p);
    p
}

fn temporary_database(tag: &str) -> (TemporaryCleanupAuthority, PathBuf) {
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
    let path = authority.path().unwrap();
    let database =
        OwnedTemporaryDatabase::create(&authority, |path| grax_storage::Database::create(path))
            .unwrap();
    drop(database);
    (authority, path)
}

fn spawn_grax_pty(command: Command) -> OsSession {
    support_pty::spawn_grax_pty(command)
}

fn spawn_grax_pty_with_term(command: Command, term: &str) -> OsSession {
    support_pty::spawn_grax_pty_with_term(command, term)
}

#[test]
fn terminal_session_shows_prompt_and_exits_via_quit() {
    let (authority, path) = temporary_database("pty-smoke");
    // PID/nanosecond-qualified, matching the database path: this story's code performs no history
    // I/O, but every PTY test the shared harness spawns fixes a unique `GRAX_HISTORY_FILE` up front
    // so a future story can never accidentally default onto (or race another parallel test over) a
    // real shared history path.
    let history_path = tmp("pty-smoke-history");

    let mut command = Command::new(env!("CARGO_BIN_EXE_grax"));
    command.args(["open", path.to_str().unwrap()]);
    command.env("GRAX_HISTORY_FILE", &history_path);
    let mut session = spawn_grax_pty(command);

    session
        .expect("grax> ")
        .unwrap_or_else(|e| panic!("timed out waiting for the initial prompt: {e}"));

    session
        .send_line(":quit")
        .unwrap_or_else(|e| panic!("failed to send :quit over the PTY: {e}"));

    // Bound the wait for the child's own exit by the same timeout as every other PTY transition,
    // rather than calling the underlying blocking `waitpid` directly: `Eof` completes as soon as the
    // PTY master observes the slave side close, which happens at process exit, so a hang here (e.g.
    // a terminal-branch regression that never reaches a clean exit) fails with an attributable
    // timeout instead of hanging the test suite indefinitely.
    session
        .expect(Eof)
        .unwrap_or_else(|e| panic!("timed out waiting for the grax process to exit: {e}"));

    let status = session
        .get_process()
        .wait()
        .unwrap_or_else(|e| panic!("failed to wait for the grax child process: {e}"));
    assert!(
        matches!(status, WaitStatus::Exited(_, 0)),
        "expected a clean exit(0) via the terminal branch, got {status:?}"
    );

    drop(session);
    authority.checked_cleanup().unwrap();
    let _ = std::fs::remove_file(&history_path);
}

/// Phase 6 Slice 6, sub-slice 6c, Story 2 (AC4): the interactive-input half of the `:timing`
/// persistence proof -- `:timing off`, sent over a real PTY, suppresses the elapsed component of a
/// later read's row footer, proving the terminal adapter reaches the identical session state the
/// piped/`-c` adapters do (see `timing_persists_across_a_successful_switch_without_reselection` and
/// its siblings in `local_open_dispatch.rs` for those adapters' own proofs).
#[test]
fn terminal_timing_off_toggle_suppresses_elapsed_in_a_later_read() {
    let (authority, path) = temporary_database("pty-timing-off");
    let history_path = tmp("pty-timing-off-history");

    let mut command = Command::new(env!("CARGO_BIN_EXE_grax"));
    command.args(["open", path.to_str().unwrap()]);
    command.env("GRAX_HISTORY_FILE", &history_path);
    let mut session = spawn_grax_pty(command);

    session
        .expect("grax> ")
        .unwrap_or_else(|e| panic!("timed out waiting for the initial prompt: {e}"));

    session
        .send_line(":timing off")
        .unwrap_or_else(|e| panic!("failed to send :timing off over the PTY: {e}"));
    session
        .expect("grax> ")
        .unwrap_or_else(|e| panic!("timed out waiting for the prompt after :timing off: {e}"));

    session
        .send_line("RETURN 1;")
        .unwrap_or_else(|e| panic!("failed to send the read statement over the PTY: {e}"));
    let captured = session
        .expect("grax> ")
        .unwrap_or_else(|e| panic!("timed out waiting for the prompt after the read: {e}"));
    let rendered = String::from_utf8_lossy(captured.before());
    assert!(
        rendered.contains("Rows: 1"),
        "expected the read's row count to still be rendered, got: {rendered:?}"
    );
    assert!(
        !rendered.contains("Elapsed"),
        ":timing off must suppress the elapsed component for a statement dispatched through the \
         real terminal adapter, got: {rendered:?}"
    );

    session
        .send_line(":quit")
        .unwrap_or_else(|e| panic!("failed to send :quit over the PTY: {e}"));
    session
        .expect(Eof)
        .unwrap_or_else(|e| panic!("timed out waiting for the grax process to exit: {e}"));

    let status = session
        .get_process()
        .wait()
        .unwrap_or_else(|e| panic!("failed to wait for the grax child process: {e}"));
    assert!(
        matches!(status, WaitStatus::Exited(_, 0)),
        "expected a clean exit(0), got {status:?}"
    );

    drop(session);
    authority.checked_cleanup().unwrap();
    let _ = std::fs::remove_file(&history_path);
}

/// AC1 (Story 4): a pre-written history file is loaded at startup and entries are recallable via
/// Up-arrow, without any load diagnostic appearing before the first prompt.
#[test]
fn terminal_history_loads_from_file_and_recalls_entry_with_no_warning() {
    let (authority, path) = temporary_database("load-from-file-db");
    let history_path = tmp("load-from-file-history");

    // Write a pre-existing entry directly to the history file (v1 format: one entry per line).
    // This simulates a persisted entry from a previous session without depending on save behavior.
    std::fs::write(&history_path, "RETURN 1;\n").unwrap();

    let mut command = Command::new(env!("CARGO_BIN_EXE_grax"));
    command.args(["open", path.to_str().unwrap()]);
    command.env("GRAX_HISTORY_FILE", &history_path);
    let mut session = spawn_grax_pty(command);

    // Capture all output up to and including the first prompt.  A successful load emits nothing to
    // stderr before this point; any warning would appear here.
    let caps_prompt = session
        .expect("grax> ")
        .unwrap_or_else(|e| panic!("timed out waiting for the initial prompt: {e}"));
    assert!(
        !String::from_utf8_lossy(caps_prompt.as_bytes()).contains("warning:"),
        "expected no load warning before the first prompt, got: {:?}",
        String::from_utf8_lossy(caps_prompt.as_bytes())
    );

    // Up-arrow recalls the pre-loaded entry; Enter submits it.
    session
        .send("\x1b[A")
        .unwrap_or_else(|e| panic!("failed to send up-arrow to recall loaded entry: {e}"));
    session
        .send_line("")
        .unwrap_or_else(|e| panic!("failed to send enter to submit recalled entry: {e}"));
    session
        .expect(Regex("expr\r?\n1\r?\n"))
        .unwrap_or_else(|e| panic!("timed out waiting for recalled RETURN 1; result: {e}"));

    session
        .send_line(":quit")
        .unwrap_or_else(|e| panic!("failed to send :quit: {e}"));
    session
        .expect(Eof)
        .unwrap_or_else(|e| panic!("timed out waiting for exit: {e}"));

    let status = session
        .get_process()
        .wait()
        .unwrap_or_else(|e| panic!("failed to wait for the grax child process: {e}"));
    assert!(
        matches!(status, WaitStatus::Exited(_, 0)),
        "expected a clean exit(0), got {status:?}"
    );

    drop(session);
    authority.checked_cleanup().unwrap();
    let _ = std::fs::remove_file(&history_path);
}

/// AC2 (Story 4): a missing history file starts with empty history and no diagnostic.
#[test]
fn terminal_history_missing_file_emits_no_warning_and_editor_is_usable() {
    let (authority, path) = temporary_database("missing-hist-db");
    let history_path = tmp("missing-hist-history");
    // Deliberately not created: history_path does not exist.

    let mut command = Command::new(env!("CARGO_BIN_EXE_grax"));
    command.args(["open", path.to_str().unwrap()]);
    command.env("GRAX_HISTORY_FILE", &history_path);
    let mut session = spawn_grax_pty(command);

    // All output before and including the first prompt must be warning-free.
    let caps_prompt = session
        .expect("grax> ")
        .unwrap_or_else(|e| panic!("timed out waiting for the initial prompt: {e}"));
    assert!(
        !String::from_utf8_lossy(caps_prompt.as_bytes()).contains("warning:"),
        "expected no load warning for a missing history file, got: {:?}",
        String::from_utf8_lossy(caps_prompt.as_bytes())
    );

    // Prove the editor is usable despite the missing file.
    session
        .send_line("RETURN 1;")
        .unwrap_or_else(|e| panic!("failed to send query: {e}"));
    session
        .expect(Regex("expr\r?\n1\r?\n"))
        .unwrap_or_else(|e| panic!("timed out waiting for query result: {e}"));

    session
        .send_line(":quit")
        .unwrap_or_else(|e| panic!("failed to send :quit: {e}"));
    session
        .expect(Eof)
        .unwrap_or_else(|e| panic!("timed out waiting for exit: {e}"));

    let status = session
        .get_process()
        .wait()
        .unwrap_or_else(|e| panic!("failed to wait for the grax child process: {e}"));
    assert!(
        matches!(status, WaitStatus::Exited(_, 0)),
        "expected a clean exit(0), got {status:?}"
    );

    drop(session);
    authority.checked_cleanup().unwrap();
    let _ = std::fs::remove_file(&history_path);
}

#[test]
fn terminal_history_recalls_single_line_then_multi_line_statements_in_one_session() {
    let (authority, path) = temporary_database("history-combined");
    let history_path = tmp("history-combined-history");

    let mut command = Command::new(env!("CARGO_BIN_EXE_grax"));
    command.args(["open", path.to_str().unwrap()]);
    command.env("GRAX_HISTORY_FILE", &history_path);
    let mut session = spawn_grax_pty(command);

    session
        .expect("grax> ")
        .unwrap_or_else(|e| panic!("timed out waiting for the initial prompt: {e}"));

    // AC1: dispatch and recall a single-line statement, in the same terminal process the multi-line
    // scenario below continues in (the division's own Testing text: "In one terminal process,
    // dispatch and recall a single-line statement, then enter a statement across multiple prompts and
    // recall it").
    //
    // Proving "exactly once" for each dispatch and recall uses two complementary steps:
    // (1) `caps.matches().count()` reads how many non-overlapping occurrences `expect_gready`
    // collected in its captured span. `expect_gready` calls `Regex::check()`, which runs
    // `regex::bytes::Regex::captures_iter` over all available data and flat-maps each `Captures`
    // into its constituent `Match`es; for patterns with no capture groups (all patterns here have
    // none), each `Captures` from `captures_iter` yields exactly one `Match` at index 0 (the full
    // match), so `matches().count()` equals the number of non-overlapping occurrences exactly. A
    // synchronous double-dispatch bug whose two copies both arrive before `expect()` polls would
    // produce `count() == 2`, failing the assertion immediately.
    // (2) Each phase is bounded by an unrecorded `:help` fence: after consuming the expected
    // result, the test sends `:help` and waits for `:quit - exit the shell\r\n`, capturing through
    // that response. (That line is the SECOND of `HELP_TEXT`'s seventeen, not the last one as this
    // comment previously claimed -- so the span is narrower than intended, which only weakens the
    // duplicate check rather than invalidating it. What it also leaves buffered is load-bearing, and
    // `settle_after_help_fence` is what deals with it; see that helper.) Any sequential duplicate of the
    // phase's result that arrives in the PTY between the `expect()` call and the fence boundary
    // would appear in the fence span's bytes (`caps_fence.as_bytes()`), and the absence assertion
    // below it would catch it. Together the two checks cover simultaneous duplicates (via
    // `count() == 1`) and sequential duplicates (via fence-span absence) without relying on
    // `session.check()`, which only inspects currently available bytes and cannot close the gap
    // between one `check()` return and a later `expect()`.
    //
    // This deliberately never anchors on "grax> " to bound a captured span: rustyline's own
    // `refresh_line` (rustyline-18.0.1/src/tty/unix.rs:1066, `self.buffer.push_str(prompt.raw())`)
    // re-emits the literal prompt text on every line redraw -- not just once per new `readline()`
    // call -- so "grax> " can appear multiple times within a single line's editing/submission and is
    // not a reliable boundary for content inspection. "grax> " is still used as a pure presence
    // gate for the continuation prompt (confirming the shell reached it before sending the second
    // physical line), but never to bound a counted span. For that gate to mean anything, the
    // preceding fence's own trailing prompt must already have been consumed --
    // `settle_after_help_fence` below.
    const RESULT_1: &str = "expr\r?\n1\r?\n";
    const RESULT_2: &str = "expr\r?\n2\r?\n";
    const FENCE_PAT: &str = ":quit - exit the shell\r?\n";

    // --- AC1 dispatch ---
    session
        .send_line("RETURN 1;")
        .unwrap_or_else(|e| panic!("failed to send the single-line submission: {e}"));
    let caps_d1 = session
        .expect(Regex(RESULT_1))
        .unwrap_or_else(|e| panic!("timed out waiting for RETURN 1; dispatch result: {e}"));
    assert_eq!(
        caps_d1.matches().count(),
        1,
        "expected RETURN 1; to dispatch exactly once (saw {} simultaneous occurrence(s) in the greedy window)",
        caps_d1.matches().count()
    );
    // fence: any sequential RESULT_1 dup arriving before the fence boundary is captured here
    session
        .send_line(":help")
        .unwrap_or_else(|e| panic!("failed to send fence trigger after dispatch-1: {e}"));
    let caps_fd1 = session
        .expect(Regex(FENCE_PAT))
        .unwrap_or_else(|e| panic!("fence timed out after RETURN 1; dispatch: {e}"));
    let dup_fd1 = Regex(RESULT_1)
        .check(caps_fd1.as_bytes(), true)
        .unwrap_or_else(|e| panic!("RESULT_1 fence-span check after dispatch-1 failed: {e}"));
    assert!(
        dup_fd1.is_empty(),
        "expected no sequential RESULT_1 duplicate in dispatch-1 fence span, found {} occurrence(s)",
        dup_fd1.len()
    );
    settle_after_help_fence(&mut session);

    // One Up-arrow keypress recalls the just-dispatched statement (`Cmd::LineUpOrPreviousHistory`,
    // driven by a bare `ESC [ A`); Enter with no further typing resubmits it verbatim, including the
    // terminator this story restores when recording it.
    // --- AC1 recall ---
    session
        .send("\x1b[A")
        .unwrap_or_else(|e| panic!("failed to send up-arrow for recall-1: {e}"));
    session
        .send_line("")
        .unwrap_or_else(|e| panic!("failed to send enter for recall-1: {e}"));
    let caps_r1 = session
        .expect(Regex(RESULT_1))
        .unwrap_or_else(|e| panic!("timed out waiting for recalled RETURN 1; result: {e}"));
    assert_eq!(
        caps_r1.matches().count(),
        1,
        "expected the recalled single-line statement to dispatch exactly once (saw {} simultaneous occurrence(s) in the greedy window)",
        caps_r1.matches().count()
    );
    session
        .send_line(":help")
        .unwrap_or_else(|e| panic!("failed to send fence trigger after recall-1: {e}"));
    let caps_fr1 = session
        .expect(Regex(FENCE_PAT))
        .unwrap_or_else(|e| panic!("fence timed out after RETURN 1; recall: {e}"));
    let dup_fr1 = Regex(RESULT_1)
        .check(caps_fr1.as_bytes(), true)
        .unwrap_or_else(|e| panic!("RESULT_1 fence-span check after recall-1 failed: {e}"));
    assert!(
        dup_fr1.is_empty(),
        "expected no sequential RESULT_1 duplicate in recall-1 fence span, found {} occurrence(s)",
        dup_fr1.len()
    );
    settle_after_help_fence(&mut session);

    // AC2: enter a statement across multiple prompts, then recall it with one history navigation
    // action -- with the single-line entry above already sitting in history, proving the two coexist
    // correctly and that recall selects by recency, not by accident. Uses a different rendered value
    // ("2", not "1") specifically so that recalling the wrong (older) entry would be visibly
    // distinguishable, not coincidentally identical.
    //
    // The first physical line alone has no terminator: `NextStatement::Pending`, not `Complete`, so
    // by construction `dispatch_line` never calls `record_dispatched` for it -- nothing is recorded
    // yet, and the loop simply re-prompts for more input. "grax> " is used here only as a pure
    // presence gate (confirming the shell has reached the continuation prompt before the next physical
    // line is sent), never to bound a captured span.
    session
        .send_line("RETURN")
        .unwrap_or_else(|e| panic!("failed to send the first physical line: {e}"));
    session
        .expect("grax> ")
        .unwrap_or_else(|e| panic!("timed out waiting for the continuation prompt: {e}"));

    // The second physical line supplies the terminator: the accumulator frames one `Complete`
    // statement whose `executable` spans both physical lines, joined by the real '\n' `push_line`
    // inserted between them -- this is the text this story records.
    // --- AC2 dispatch ---
    session
        .send_line("2;")
        .unwrap_or_else(|e| panic!("failed to send the second physical line: {e}"));
    let caps_d2 = session
        .expect(Regex(RESULT_2))
        .unwrap_or_else(|e| panic!("timed out waiting for RETURN\\n2; dispatch result: {e}"));
    assert_eq!(
        caps_d2.matches().count(),
        1,
        "expected the multi-line statement to dispatch exactly once (saw {} simultaneous occurrence(s) in the greedy window)",
        caps_d2.matches().count()
    );
    // RESULT_1 must not appear in the dispatch-2 greedy window (started fresh after the recall-1 fence)
    let r1_in_d2 = Regex(RESULT_1)
        .check(caps_d2.as_bytes(), true)
        .unwrap_or_else(|e| {
            panic!("RESULT_1 absence check in dispatch-2 greedy window failed: {e}")
        });
    assert!(
        r1_in_d2.is_empty(),
        "expected no RESULT_1 in dispatch-2 greedy window (wrong entry re-executed?), found {} occurrence(s)",
        r1_in_d2.len()
    );
    session
        .send_line(":help")
        .unwrap_or_else(|e| panic!("failed to send fence trigger after dispatch-2: {e}"));
    let caps_fd2 = session
        .expect(Regex(FENCE_PAT))
        .unwrap_or_else(|e| panic!("fence timed out after RETURN\\n2; dispatch: {e}"));
    let dup_fd2 = Regex(RESULT_2)
        .check(caps_fd2.as_bytes(), true)
        .unwrap_or_else(|e| panic!("RESULT_2 fence-span check after dispatch-2 failed: {e}"));
    assert!(
        dup_fd2.is_empty(),
        "expected no sequential RESULT_2 duplicate in dispatch-2 fence span, found {} occurrence(s)",
        dup_fd2.len()
    );
    let r1_in_fd2 = Regex(RESULT_1)
        .check(caps_fd2.as_bytes(), true)
        .unwrap_or_else(|e| panic!("RESULT_1 absence check in dispatch-2 fence span failed: {e}"));
    assert!(
        r1_in_fd2.is_empty(),
        "expected no RESULT_1 in dispatch-2 fence span, found {} occurrence(s)",
        r1_in_fd2.len()
    );
    settle_after_help_fence(&mut session);

    // Exactly one Up-arrow keypress, then Enter with no further typing, recalls the MOST RECENT
    // entry -- the multi-line statement, not the older single-line one (which would render "1", not
    // "2"). If the two physical lines had instead been recorded as separate entries (or only the last
    // one had been recorded at all), this one recall could only ever reproduce the most-recently-
    // pushed fragment "2;" alone -- which the accumulator would frame as its own complete statement on
    // a fresh buffer, and a bare integer literal is not a valid top-level statement here (a parse
    // failure, not the table asserted below). Seeing that exact table appear again, exactly once, from
    // one recall keystroke and no retyping, is only possible if the whole two-line statement was
    // stored and returned as a single history entry -- proof by construction of "one combined logical
    // entry". The fence further confirms no stale RESULT_1 (wrong entry recalled) appeared anywhere
    // in the recall-2 phase: the absence assertion on the fence span closes that gap.
    // --- AC2 recall ---
    session
        .send("\x1b[A")
        .unwrap_or_else(|e| panic!("failed to send up-arrow for recall-2: {e}"));
    session
        .send_line("")
        .unwrap_or_else(|e| panic!("failed to send enter for recall-2: {e}"));
    let caps_r2 = session
        .expect(Regex(RESULT_2))
        .unwrap_or_else(|e| panic!("timed out waiting for recalled RETURN\\n2; result: {e}"));
    assert_eq!(
        caps_r2.matches().count(),
        1,
        "expected the recalled multi-line statement to dispatch exactly once (saw {} simultaneous occurrence(s) in the greedy window)",
        caps_r2.matches().count()
    );
    // RESULT_1 must not appear in the recall-2 greedy window (wrong entry selected?)
    let r1_in_r2 = Regex(RESULT_1)
        .check(caps_r2.as_bytes(), true)
        .unwrap_or_else(|e| {
            panic!("RESULT_1 absence check in the recall-2 greedy window failed: {e}")
        });
    assert!(
        r1_in_r2.is_empty(),
        "expected the multi-line recall to select the most recent entry (no RETURN 1; output in the captured span), found {} occurrence(s)",
        r1_in_r2.len()
    );
    session
        .send_line(":help")
        .unwrap_or_else(|e| panic!("failed to send fence trigger after recall-2: {e}"));
    let caps_fr2 = session
        .expect(Regex(FENCE_PAT))
        .unwrap_or_else(|e| panic!("fence timed out after RETURN\\n2; recall: {e}"));
    let dup_fr2 = Regex(RESULT_2)
        .check(caps_fr2.as_bytes(), true)
        .unwrap_or_else(|e| panic!("RESULT_2 fence-span check after recall-2 failed: {e}"));
    assert!(
        dup_fr2.is_empty(),
        "expected no sequential RESULT_2 duplicate in recall-2 fence span, found {} occurrence(s)",
        dup_fr2.len()
    );
    let r1_in_fr2 = Regex(RESULT_1)
        .check(caps_fr2.as_bytes(), true)
        .unwrap_or_else(|e| panic!("RESULT_1 absence check in recall-2 fence span failed: {e}"));
    assert!(
        r1_in_fr2.is_empty(),
        "expected no RESULT_1 in recall-2 fence span (wrong entry recalled?), found {} occurrence(s)",
        r1_in_fr2.len()
    );

    session
        .send_line(":quit")
        .unwrap_or_else(|e| panic!("failed to send :quit over the PTY: {e}"));
    session
        .expect(Eof)
        .unwrap_or_else(|e| panic!("timed out waiting for the grax process to exit: {e}"));

    let status = session
        .get_process()
        .wait()
        .unwrap_or_else(|e| panic!("failed to wait for the grax child process: {e}"));
    assert!(
        matches!(status, WaitStatus::Exited(_, 0)),
        "expected a clean exit(0), got {status:?}"
    );

    drop(session);
    authority.checked_cleanup().unwrap();
    let _ = std::fs::remove_file(&history_path);
}

#[test]
fn terminal_history_records_a_statement_that_fails_at_execution_and_recalls_it() {
    let (authority, path) = temporary_database("history-exec-failure");
    let history_path = tmp("history-exec-failure-history");

    let mut command = Command::new(env!("CARGO_BIN_EXE_grax"));
    command.args(["open", path.to_str().unwrap()]);
    command.env("GRAX_HISTORY_FILE", &history_path);
    let mut session = spawn_grax_pty(command);

    session
        .expect("grax> ")
        .unwrap_or_else(|e| panic!("timed out waiting for the initial prompt: {e}"));

    // "RETURN $missing" is lexically and grammatically valid -- the accumulator's lexer-only framing
    // reaches `Complete` -- but fails at real execution: the execution worker never supplies a
    // parameter map, so evaluating `$missing` raises a spanless "unknown parameter" error. This is a
    // genuine post-`Complete` execution failure, not a `NextStatement::Fault` the accumulator itself
    // would have caught before ever reaching dispatch. The PTY sees this text at all because
    // `ptyprocess::PtyProcess::spawn` `dup2`s the child's stdin, stdout, *and* stderr onto the same
    // pty slave fd, so `eprintln!` output arrives on this same session exactly like stdout.
    // The same two-step "exactly once" proof applies as in the combined test: `count() == 1` on the
    // greedy `expect()` span covers simultaneous duplicates; a `:help` fence bounded span covers
    // sequential duplicates. The fence is sent AFTER consuming the expected output, so the REPL is
    // cleanly back in its readline() loop when `:help` arrives, and the fence output is deterministic.
    const FAILURE_PAT: &str = r"error: statement failed: unknown parameter \$missing\r?\n";
    const FENCE_PAT: &str = ":quit - exit the shell\r?\n";

    // --- Dispatch ---
    session
        .send_line("RETURN $missing;")
        .unwrap_or_else(|e| panic!("failed to send the failing statement: {e}"));
    let caps_d_fault = session
        .expect(Regex(FAILURE_PAT))
        .unwrap_or_else(|e| panic!("timed out waiting for the dispatch failure output: {e}"));
    assert_eq!(
        caps_d_fault.matches().count(),
        1,
        "expected the failing statement to produce exactly one error (saw {} simultaneous occurrence(s) in the greedy window)",
        caps_d_fault.matches().count()
    );
    session
        .send_line(":help")
        .unwrap_or_else(|e| panic!("failed to send fence trigger after failing dispatch: {e}"));
    let caps_fd_fault = session
        .expect(Regex(FENCE_PAT))
        .unwrap_or_else(|e| panic!("fence timed out after the failing dispatch: {e}"));
    let dup_fd_fault = Regex(FAILURE_PAT)
        .check(caps_fd_fault.as_bytes(), true)
        .unwrap_or_else(|e| panic!("FAILURE_PAT fence-span check after dispatch failed: {e}"));
    assert!(
        dup_fd_fault.is_empty(),
        "expected no sequential failure duplicate in dispatch fence span, found {} occurrence(s)",
        dup_fd_fault.len()
    );

    // Recall it with one Up-arrow keypress and resubmit with no further typing: a statement that
    // reached the `Complete` boundary is recorded even though its own execution failed
    // (`record_dispatched` is called unconditionally, before the execution worker runs), so the
    // identical failure reproduces a second time from history alone.
    // --- Recall ---
    settle_after_help_fence(&mut session);
    session
        .send("\x1b[A")
        .unwrap_or_else(|e| panic!("failed to send a single up-arrow keypress: {e}"));
    session
        .send_line("")
        .unwrap_or_else(|e| panic!("failed to resubmit the recalled entry: {e}"));
    let caps_r_fault = session
        .expect(Regex(FAILURE_PAT))
        .unwrap_or_else(|e| panic!("timed out waiting for the recalled failure output: {e}"));
    assert_eq!(
        caps_r_fault.matches().count(),
        1,
        "expected the recalled statement to produce exactly one error (saw {} simultaneous occurrence(s) in the greedy window)",
        caps_r_fault.matches().count()
    );
    session
        .send_line(":help")
        .unwrap_or_else(|e| panic!("failed to send fence trigger after failing recall: {e}"));
    let caps_fr_fault = session
        .expect(Regex(FENCE_PAT))
        .unwrap_or_else(|e| panic!("fence timed out after the failing recall: {e}"));
    let dup_fr_fault = Regex(FAILURE_PAT)
        .check(caps_fr_fault.as_bytes(), true)
        .unwrap_or_else(|e| panic!("FAILURE_PAT fence-span check after recall failed: {e}"));
    assert!(
        dup_fr_fault.is_empty(),
        "expected no sequential failure duplicate in recall fence span, found {} occurrence(s)",
        dup_fr_fault.len()
    );

    session
        .send_line(":quit")
        .unwrap_or_else(|e| panic!("failed to send :quit over the PTY: {e}"));
    session
        .expect(Eof)
        .unwrap_or_else(|e| panic!("timed out waiting for the grax process to exit: {e}"));

    let status = session
        .get_process()
        .wait()
        .unwrap_or_else(|e| panic!("failed to wait for the grax child process: {e}"));
    assert!(
        matches!(status, WaitStatus::Exited(_, 0)),
        "expected a clean exit(0) despite the recalled statement's own execution failure, got {status:?}"
    );

    drop(session);
    authority.checked_cleanup().unwrap();
    let _ = std::fs::remove_file(&history_path);
}

#[test]
fn terminal_history_persists_across_process_restart() {
    // Session 1: dispatch a statement, then exit cleanly via :quit.  The save-on-quit path (Story 5)
    // writes in-memory history to the isolated `GRAX_HISTORY_FILE` path.
    let (authority, db_path) = temporary_database("persist-db");
    let history_path = tmp("persist-history");

    let mut cmd1 = Command::new(env!("CARGO_BIN_EXE_grax"));
    cmd1.args(["open", db_path.to_str().unwrap()]);
    cmd1.env("GRAX_HISTORY_FILE", &history_path);
    let mut s1 = spawn_grax_pty(cmd1);

    s1.expect("grax> ")
        .unwrap_or_else(|e| panic!("session 1: timed out waiting for the initial prompt: {e}"));
    s1.send_line("RETURN 1;")
        .unwrap_or_else(|e| panic!("session 1: failed to send RETURN 1;: {e}"));
    s1.expect(Regex("expr\r?\n1\r?\n"))
        .unwrap_or_else(|e| panic!("session 1: timed out waiting for RETURN 1; result: {e}"));
    s1.send_line(":quit")
        .unwrap_or_else(|e| panic!("session 1: failed to send :quit: {e}"));
    s1.expect(Eof)
        .unwrap_or_else(|e| panic!("session 1: timed out waiting for exit: {e}"));
    let status1 = s1
        .get_process()
        .wait()
        .unwrap_or_else(|e| panic!("session 1: failed to wait: {e}"));
    assert!(
        matches!(status1, WaitStatus::Exited(_, 0)),
        "session 1: expected clean exit(0), got {status1:?}"
    );

    // Session 2: start with the same GRAX_HISTORY_FILE and same DB.  The load-at-startup path
    // (Story 4) restores the entry saved by session 1.  One Up-arrow + Enter recalls and re-runs it.
    let mut cmd2 = Command::new(env!("CARGO_BIN_EXE_grax"));
    cmd2.args(["open", db_path.to_str().unwrap()]);
    cmd2.env("GRAX_HISTORY_FILE", &history_path);
    let mut s2 = spawn_grax_pty(cmd2);

    s2.expect("grax> ")
        .unwrap_or_else(|e| panic!("session 2: timed out waiting for the initial prompt: {e}"));
    s2.send("\x1b[A")
        .unwrap_or_else(|e| panic!("session 2: failed to send up-arrow: {e}"));
    s2.send_line("")
        .unwrap_or_else(|e| panic!("session 2: failed to send enter: {e}"));
    s2.expect(Regex("expr\r?\n1\r?\n")).unwrap_or_else(|e| {
        panic!("session 2: timed out waiting for recalled RETURN 1; result: {e}")
    });
    s2.send_line(":quit")
        .unwrap_or_else(|e| panic!("session 2: failed to send :quit: {e}"));
    s2.expect(Eof)
        .unwrap_or_else(|e| panic!("session 2: timed out waiting for exit: {e}"));
    let status2 = s2
        .get_process()
        .wait()
        .unwrap_or_else(|e| panic!("session 2: failed to wait: {e}"));
    assert!(
        matches!(status2, WaitStatus::Exited(_, 0)),
        "session 2: expected clean exit(0), got {status2:?}"
    );

    drop(s1);
    drop(s2);
    authority.checked_cleanup().unwrap();
    let _ = std::fs::remove_file(&history_path);
}

/// A statement entered across two physical prompts is saved as one combined logical history entry
/// and recalled as such after a clean restart.  Proves the save/load cycle preserves the combined
/// entry from `terminal_history_recalls_single_line_then_multi_line_statements_in_one_session`.
/// If history stored "RETURN" and "2;" separately, one Up-arrow recall would restore "2;" -- a bare
/// integer literal that is not a valid top-level statement (parse error), not the table below.
#[test]
fn terminal_history_multi_line_statement_persists_as_one_entry_across_restart() {
    let (authority, db_path) = temporary_database("multiline-persist-db");
    let history_path = tmp("multiline-persist-history");

    // Session 1: dispatch a statement spread across two physical lines, then quit to save history.
    let mut cmd1 = Command::new(env!("CARGO_BIN_EXE_grax"));
    cmd1.args(["open", db_path.to_str().unwrap()]);
    cmd1.env("GRAX_HISTORY_FILE", &history_path);
    let mut s1 = spawn_grax_pty(cmd1);

    s1.expect("grax> ")
        .unwrap_or_else(|e| panic!("session 1: timed out waiting for initial prompt: {e}"));
    s1.send_line("RETURN")
        .unwrap_or_else(|e| panic!("session 1: failed to send RETURN: {e}"));
    s1.expect("grax> ")
        .unwrap_or_else(|e| panic!("session 1: timed out waiting for continuation prompt: {e}"));
    s1.send_line("2;")
        .unwrap_or_else(|e| panic!("session 1: failed to send 2;: {e}"));
    s1.expect(Regex("expr\r?\n2\r?\n"))
        .unwrap_or_else(|e| panic!("session 1: timed out waiting for RETURN\\n2; result: {e}"));
    s1.send_line(":quit")
        .unwrap_or_else(|e| panic!("session 1: failed to send :quit: {e}"));
    s1.expect(Eof)
        .unwrap_or_else(|e| panic!("session 1: timed out waiting for exit: {e}"));
    let status1 = s1
        .get_process()
        .wait()
        .unwrap_or_else(|e| panic!("session 1: failed to wait: {e}"));
    assert!(
        matches!(status1, WaitStatus::Exited(_, 0)),
        "session 1: expected clean exit(0), got {status1:?}"
    );

    // Session 2: one Up-arrow + Enter recalls the persisted multi-line entry.
    let mut cmd2 = Command::new(env!("CARGO_BIN_EXE_grax"));
    cmd2.args(["open", db_path.to_str().unwrap()]);
    cmd2.env("GRAX_HISTORY_FILE", &history_path);
    let mut s2 = spawn_grax_pty(cmd2);

    s2.expect("grax> ")
        .unwrap_or_else(|e| panic!("session 2: timed out waiting for initial prompt: {e}"));
    s2.send("\x1b[A")
        .unwrap_or_else(|e| panic!("session 2: failed to send up-arrow: {e}"));
    s2.send_line("")
        .unwrap_or_else(|e| panic!("session 2: failed to send enter: {e}"));
    s2.expect(Regex("expr\r?\n2\r?\n")).unwrap_or_else(|e| {
        panic!("session 2: timed out waiting for recalled RETURN\\n2; result: {e}")
    });
    s2.send_line(":quit")
        .unwrap_or_else(|e| panic!("session 2: failed to send :quit: {e}"));
    s2.expect(Eof)
        .unwrap_or_else(|e| panic!("session 2: timed out waiting for exit: {e}"));
    let status2 = s2
        .get_process()
        .wait()
        .unwrap_or_else(|e| panic!("session 2: failed to wait: {e}"));
    assert!(
        matches!(status2, WaitStatus::Exited(_, 0)),
        "session 2: expected clean exit(0), got {status2:?}"
    );

    drop(s1);
    drop(s2);
    authority.checked_cleanup().unwrap();
    let _ = std::fs::remove_file(&history_path);
}

/// AC1 (Story 6): a directory at the history path produces an actionable load warning before the
/// first prompt, while the editor is still usable.
#[test]
fn terminal_history_controlled_load_failure_emits_warning() {
    let (authority, path) = temporary_database("load-fail-db");
    // A directory at the history path produces EISDIR (a non-NotFound read error) on open, reliably
    // triggering the `load_editor_history` non-NotFound arm that emits the warning.
    let history_path = tmp("load-fail-history");
    std::fs::create_dir(&history_path).unwrap();

    let mut command = Command::new(env!("CARGO_BIN_EXE_grax"));
    command.args(["open", path.to_str().unwrap()]);
    command.env("GRAX_HISTORY_FILE", &history_path);
    let mut session = spawn_grax_pty(command);

    // All output up to and including the first prompt must contain the load warning.  A non-NotFound
    // load failure is expected and diagnostic — the warning must appear and the shell must still start.
    let caps_before_prompt = session
        .expect("grax> ")
        .unwrap_or_else(|e| panic!("timed out waiting for the initial prompt: {e}"));
    let before_text = String::from_utf8_lossy(caps_before_prompt.as_bytes());
    assert!(
        before_text.contains("warning: failed to load history from"),
        "expected a load-failure warning before the first prompt, got: {before_text:?}"
    );
    assert!(
        !before_text.contains("error:"),
        "load failure must not kill the shell (got 'error:' in: {before_text:?})"
    );

    // The editor must still be usable after a failed load.
    session
        .send_line("RETURN 1;")
        .unwrap_or_else(|e| panic!("failed to send query: {e}"));
    session
        .expect(Regex("expr\r?\n1\r?\n"))
        .unwrap_or_else(|e| panic!("timed out waiting for query result after failed load: {e}"));

    session
        .send_line(":quit")
        .unwrap_or_else(|e| panic!("failed to send :quit: {e}"));
    session
        .expect(Eof)
        .unwrap_or_else(|e| panic!("timed out waiting for exit: {e}"));

    let status = session
        .get_process()
        .wait()
        .unwrap_or_else(|e| panic!("failed to wait for the grax child process: {e}"));
    assert!(
        matches!(status, WaitStatus::Exited(_, 0)),
        "expected clean exit(0) despite load failure, got {status:?}"
    );

    drop(session);
    authority.checked_cleanup().unwrap();
    let _ = std::fs::remove_dir(&history_path);
}

/// AC2 (Story 6): a save failure on `:quit` emits an actionable warning while exit code follows the
/// scheduler join outcome (0 for a healthy database).
#[test]
fn terminal_history_controlled_save_failure_emits_warning() {
    let (authority, path) = temporary_database("save-fail-db");
    // A path inside a non-existent parent directory: load silently treats NotFound as empty history;
    // save_history fails (can't create the file when the parent dir doesn't exist) → warning emitted.
    let history_path = std::env::temp_dir().join(format!(
        "grax-nonexistent-{}-{}/history.txt",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));

    let mut command = Command::new(env!("CARGO_BIN_EXE_grax"));
    command.args(["open", path.to_str().unwrap()]);
    command.env("GRAX_HISTORY_FILE", &history_path);
    let mut session = spawn_grax_pty(command);

    // Load is NotFound (path doesn't exist) → silently treated as empty history → no warning.
    let caps_before_prompt = session
        .expect("grax> ")
        .unwrap_or_else(|e| panic!("timed out waiting for the initial prompt: {e}"));
    assert!(
        !String::from_utf8_lossy(caps_before_prompt.as_bytes()).contains("warning:"),
        "expected no load warning for a missing path, got: {:?}",
        String::from_utf8_lossy(caps_before_prompt.as_bytes())
    );

    // Add a history entry so save has something to write.
    session
        .send_line("RETURN 1;")
        .unwrap_or_else(|e| panic!("failed to send query: {e}"));
    session
        .expect(Regex("expr\r?\n1\r?\n"))
        .unwrap_or_else(|e| panic!("timed out waiting for query result: {e}"));

    // :quit triggers save_editor_history → fails → warning emitted before/during exit.
    session
        .send_line(":quit")
        .unwrap_or_else(|e| panic!("failed to send :quit: {e}"));

    // Capture from :quit to EOF: the save warning must appear somewhere in this span.
    let caps_exit = session
        .expect(Eof)
        .unwrap_or_else(|e| panic!("timed out waiting for exit after :quit: {e}"));
    assert!(
        String::from_utf8_lossy(caps_exit.as_bytes())
            .contains("warning: failed to save history to"),
        "expected a save-failure warning after :quit, got: {:?}",
        String::from_utf8_lossy(caps_exit.as_bytes())
    );

    let status = session
        .get_process()
        .wait()
        .unwrap_or_else(|e| panic!("failed to wait for the grax child process: {e}"));
    assert!(
        matches!(status, WaitStatus::Exited(_, 0)),
        "save failure must not change exit code (expected 0), got {status:?}"
    );

    drop(session);
    authority.checked_cleanup().unwrap();
}

#[test]
fn terminal_editing_repairs_a_mistyped_query_before_submission() {
    let (authority, path) = temporary_database("editing-repair");
    let history_path = tmp("editing-repair-history");

    let mut command = Command::new(env!("CARGO_BIN_EXE_grax"));
    command.args(["open", path.to_str().unwrap()]);
    command.env("GRAX_HISTORY_FILE", &history_path);
    let mut session = spawn_grax_pty(command);

    session
        .expect("grax> ")
        .unwrap_or_else(|e| panic!("timed out waiting for the initial prompt: {e}"));

    // Type "RETURN 12;", move the cursor left one position (landing between '2' and ';'), backspace
    // the '2' there, then press Enter -- submitting "RETURN 1;". This specifically exercises MID-LINE
    // cursor repositioning, not just trailing backspace: a trailing-only backspace test (type
    // "RETURN 2", backspace, type "1;") would spuriously pass even against Story 1's old delegating
    // run_terminal_shell body with no rustyline at all, because a pty still in cooked/canonical mode
    // (no raw mode ever entered) has its own kernel-level line discipline that locally erases the
    // last-typed character on a raw DEL byte, before the line ever reaches the reading process. A
    // Left-arrow escape sequence (`ESC [ D`) has no such kernel-level meaning in cooked mode -- an
    // unedited plain reader would receive it as three literal, uninterpreted bytes appended to the
    // line, so the eventual submission would be corrupted ("RETURN 12;\x1b[" with the trailing 'D'
    // erased by the raw DEL that follows) and the accumulator's real lexer would dispatch "RETURN 12;"
    // as its own complete statement first, rendering "12", not "1" -- a value this test's regex
    // assertion below would never match. Only a real, raw-mode cursor-aware editor produces "RETURN
    // 1;" here.
    session
        .send("RETURN 12;")
        .unwrap_or_else(|e| panic!("failed to send the mistyped query text: {e}"));
    session
        .send("\x1b[D")
        .unwrap_or_else(|e| panic!("failed to send a left-arrow escape sequence: {e}"));
    session
        .send("\x7f")
        .unwrap_or_else(|e| panic!("failed to send a backspace: {e}"));
    session
        .send_line("")
        .unwrap_or_else(|e| panic!("failed to submit the corrected line: {e}"));

    // `\r?\n`: rustyline's raw mode leaves `ONLCR` enabled, so an outgoing `\n` arrives as `\r\n`.
    session
        .expect(Regex("expr\r?\n1\r?\n"))
        .unwrap_or_else(|e| panic!("timed out waiting for the corrected result: {e}"));

    session
        .send_line(":quit")
        .unwrap_or_else(|e| panic!("failed to send :quit over the PTY: {e}"));
    session
        .expect(Eof)
        .unwrap_or_else(|e| panic!("timed out waiting for the grax process to exit: {e}"));

    let status = session
        .get_process()
        .wait()
        .unwrap_or_else(|e| panic!("failed to wait for the grax child process: {e}"));
    assert!(
        matches!(status, WaitStatus::Exited(_, 0)),
        "expected a clean exit(0), got {status:?}"
    );

    drop(session);
    authority.checked_cleanup().unwrap();
    let _ = std::fs::remove_file(&history_path);
}

/// Core-P6B Slice 2, sub-slice 2b, Story 5 (acceptance bullet 3): the authority hazard statement,
/// typed at a real interactive terminal, shows its warning exactly once on the diagnostic stream,
/// the session remains usable afterward (a later valid statement reaches another prompt
/// normally), and a clean `:quit` still exits successfully -- the warning never poisons the
/// session.
#[test]
fn terminal_authority_statement_shows_the_warning_exactly_once_and_the_session_stays_usable() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("pty-unbound-create-diagnostic").unwrap(),
    );
    let path = authority.path().unwrap();
    let db =
        OwnedTemporaryDatabase::create(&authority, |path| grax_storage::Database::create(path))
            .unwrap();
    let w = db.handle().begin_write().unwrap();
    let person = w.intern_label("Person").unwrap();
    let key = w.intern_propkey("key").unwrap();
    let mut key1 = grax::PropMap::new();
    key1.insert(key, grax::Value::Int(1));
    w.create_node(vec![person], key1).unwrap();
    let mut key2 = grax::PropMap::new();
    key2.insert(key, grax::Value::Int(2));
    w.create_node(vec![person], key2).unwrap();
    w.commit().unwrap();
    drop(db);
    let history_path = tmp("pty-unbound-create-diagnostic-history");

    let mut command = Command::new(env!("CARGO_BIN_EXE_grax"));
    command.args(["open", path.to_str().unwrap()]);
    command.env("GRAX_HISTORY_FILE", &history_path);
    let mut session = spawn_grax_pty(command);

    session
        .expect("grax> ")
        .unwrap_or_else(|e| panic!("timed out waiting for the initial prompt: {e}"));

    session
        .send_line("MATCH (a:Person {key: 1}) CREATE (a)-[:KNOWS]->(b:Person {key: 2});")
        .unwrap_or_else(|e| panic!("failed to send the authority statement: {e}"));

    // The rendered result (the write's own row-count footer -- this statement carries no
    // `RETURN`) must be observed BEFORE the warning: `expect` consumes matched bytes, so matching
    // this first and only then matching the warning proves the result-before-warning ordering,
    // not merely that the warning eventually appears somewhere.
    let caps_result = session
        .expect(Regex(r"Rows: 1 \| Elapsed: "))
        .unwrap_or_else(|e| panic!("timed out waiting for the rendered result: {e}"));
    assert!(
        !caps_result
            .as_bytes()
            .windows(b"warning[".len())
            .any(|window| window == b"warning["),
        "expected the rendered result to precede the warning, but the warning was already \
         present in the captured span"
    );

    let caps_warning = session
        .expect(Regex(r"warning\[unbound-create-node\]:"))
        .unwrap_or_else(|e| panic!("timed out waiting for the warning: {e}"));
    assert_eq!(
        caps_warning.matches().count(),
        1,
        "expected exactly one warning (saw {} simultaneous occurrence(s) in the greedy window)",
        caps_warning.matches().count()
    );

    // Fence: `:help` and drain through its trailing prompt, so a sequential duplicate warning
    // arriving before the fence boundary would be captured in the fence span and caught below.
    session
        .send_line(":help")
        .unwrap_or_else(|e| panic!("failed to send :help: {e}"));
    let caps_fence = session
        .expect(":quit - exit the shell\r\n")
        .unwrap_or_else(|e| panic!("timed out waiting for the :help fence: {e}"));
    assert!(
        !caps_fence
            .as_bytes()
            .windows(b"warning[unbound-create-node]:".len())
            .any(|window| window == b"warning[unbound-create-node]:"),
        "expected no duplicate warning between the initial one and the :help fence"
    );
    support_pty::settle_after_help_fence(&mut session);

    // The session remains usable: a later valid statement reaches another prompt normally, with
    // no further warning -- checked explicitly against this statement's own captured result span,
    // not merely inferred from the absence of a fresh `expect(warning)` call.
    session
        .send_line("RETURN 1;")
        .unwrap_or_else(|e| panic!("failed to send a later valid statement: {e}"));
    let caps_later_result = session
        .expect(Regex(r"expr\r?\n1\r?\n"))
        .unwrap_or_else(|e| panic!("timed out waiting for the later statement's result: {e}"));
    assert!(
        !caps_later_result
            .as_bytes()
            .windows(b"warning[".len())
            .any(|window| window == b"warning["),
        "expected the later, unqualified statement to carry no warning of its own"
    );
    // Round-2 review finding: a success diagnostic (if one were wrongly emitted) is written
    // AFTER the rendered result, so the absence check above -- bounded by the result match
    // alone -- cannot see it. Capturing through the following prompt too, and checking THAT
    // span as well, closes the gap: any warning between the result and the next prompt would
    // now be caught.
    let caps_later_prompt = session.expect("grax> ").unwrap_or_else(|e| {
        panic!("timed out waiting for the prompt after the later statement: {e}")
    });
    assert!(
        !caps_later_prompt
            .as_bytes()
            .windows(b"warning[".len())
            .any(|window| window == b"warning["),
        "expected no warning between the later statement's result and its own following prompt"
    );

    session
        .send_line(":quit")
        .unwrap_or_else(|e| panic!("failed to send :quit over the PTY: {e}"));
    session
        .expect(Eof)
        .unwrap_or_else(|e| panic!("timed out waiting for the grax process to exit: {e}"));

    let status = session
        .get_process()
        .wait()
        .unwrap_or_else(|e| panic!("failed to wait for the grax child process: {e}"));
    assert!(
        matches!(status, WaitStatus::Exited(_, 0)),
        "expected a clean exit(0), got {status:?}"
    );

    drop(session);
    authority.checked_cleanup().unwrap();
    let _ = std::fs::remove_file(&history_path);
}

/// AC1 (Story 7): Ctrl-C at any point clears accumulated input and shows a fresh prompt.
#[test]
fn terminal_ctrl_c_mid_statement_abandons_and_shows_fresh_prompt() {
    let (authority, path) = temporary_database("ctrl-c-db");
    let history_path = tmp("ctrl-c-history");

    let mut command = Command::new(env!("CARGO_BIN_EXE_grax"));
    command.args(["open", path.to_str().unwrap()]);
    command.env("GRAX_HISTORY_FILE", &history_path);
    let mut session = spawn_grax_pty(command);

    session
        .expect("grax> ")
        .unwrap_or_else(|e| panic!("timed out waiting for the initial prompt: {e}"));

    // Submit a partial statement with Enter so readline returns and dispatch_line runs, making the
    // accumulator Active ("RETURN" without a semicolon is an incomplete statement).
    session
        .send_line("RETURN")
        .unwrap_or_else(|e| panic!("failed to send partial input: {e}"));
    session
        .expect("grax> ")
        .unwrap_or_else(|e| panic!("timed out waiting for continuation prompt: {e}"));

    // Ctrl-C at the continuation prompt signals Interrupted; the arm resets the Active accumulator
    // and continues the loop, producing a fresh prompt.
    session
        .send("\x03")
        .unwrap_or_else(|e| panic!("failed to send Ctrl-C: {e}"));

    // A fresh grax> prompt must appear — the session did not exit.
    session
        .expect("grax> ")
        .unwrap_or_else(|e| panic!("timed out waiting for fresh prompt after Ctrl-C: {e}"));

    // The editor is still usable: a complete statement executes normally.
    session
        .send_line("RETURN 1;")
        .unwrap_or_else(|e| panic!("failed to send RETURN 1; after Ctrl-C: {e}"));
    session
        .expect(Regex("expr\r?\n1\r?\n"))
        .unwrap_or_else(|e| panic!("timed out waiting for result after Ctrl-C: {e}"));

    session
        .send_line(":quit")
        .unwrap_or_else(|e| panic!("failed to send :quit: {e}"));
    session
        .expect(Eof)
        .unwrap_or_else(|e| panic!("timed out waiting for exit: {e}"));

    let status = session
        .get_process()
        .wait()
        .unwrap_or_else(|e| panic!("failed to wait for the grax child process: {e}"));
    assert!(
        matches!(status, WaitStatus::Exited(_, 0)),
        "expected clean exit(0) after Ctrl-C session, got {status:?}"
    );

    drop(session);
    authority.checked_cleanup().unwrap();
    let _ = std::fs::remove_file(&history_path);
}

/// AC1 (Story 8): Ctrl-D at a fresh prompt exits cleanly with exit code 0 and no error message.
#[test]
fn terminal_ctrl_d_at_fresh_prompt_exits_cleanly() {
    let (authority, path) = temporary_database("ctrl-d-fresh-db");
    let history_path = tmp("ctrl-d-fresh-history");

    let mut command = Command::new(env!("CARGO_BIN_EXE_grax"));
    command.args(["open", path.to_str().unwrap()]);
    command.env("GRAX_HISTORY_FILE", &history_path);
    let mut session = spawn_grax_pty(command);

    session
        .expect("grax> ")
        .unwrap_or_else(|e| panic!("timed out waiting for the initial prompt: {e}"));

    // Ctrl-D at a fresh (empty) prompt signals Eof; with an empty accumulator this exits cleanly.
    session
        .send("\x04")
        .unwrap_or_else(|e| panic!("failed to send Ctrl-D: {e}"));

    let caps_exit = session
        .expect(Eof)
        .unwrap_or_else(|e| panic!("timed out waiting for exit after Ctrl-D: {e}"));
    assert!(
        !String::from_utf8_lossy(caps_exit.as_bytes()).contains("error:"),
        "Ctrl-D at fresh prompt must not print an error, got: {:?}",
        String::from_utf8_lossy(caps_exit.as_bytes())
    );

    let status = session
        .get_process()
        .wait()
        .unwrap_or_else(|e| panic!("failed to wait for the grax child process: {e}"));
    assert!(
        matches!(status, WaitStatus::Exited(_, 0)),
        "expected clean exit(0) on Ctrl-D at fresh prompt, got {status:?}"
    );

    drop(session);
    authority.checked_cleanup().unwrap();
    let _ = std::fs::remove_file(&history_path);
}

/// AC1 (Story 9): Ctrl-D mid-statement clears input and shows a fresh prompt; a subsequent Ctrl-D
/// at the resulting fresh prompt exits cleanly (Story 8 behavior chained).
#[test]
fn terminal_ctrl_d_mid_statement_abandons_then_ctrl_d_exits() {
    let (authority, path) = temporary_database("ctrl-d-mid-db");
    let history_path = tmp("ctrl-d-mid-history");

    let mut command = Command::new(env!("CARGO_BIN_EXE_grax"));
    command.args(["open", path.to_str().unwrap()]);
    command.env("GRAX_HISTORY_FILE", &history_path);
    let mut session = spawn_grax_pty(command);

    session
        .expect("grax> ")
        .unwrap_or_else(|e| panic!("timed out waiting for the initial prompt: {e}"));

    // Submit a partial statement with Enter so readline returns and dispatch_line runs, making the
    // accumulator Active ("RETURN" without a semicolon is an incomplete statement).
    session
        .send_line("RETURN")
        .unwrap_or_else(|e| panic!("failed to send partial input: {e}"));
    session
        .expect("grax> ")
        .unwrap_or_else(|e| panic!("timed out waiting for continuation prompt: {e}"));

    // Ctrl-D on the empty continuation line signals Eof; accumulator is Active → abandon.
    session
        .send("\x04")
        .unwrap_or_else(|e| panic!("failed to send Ctrl-D mid-statement: {e}"));

    session.expect("grax> ").unwrap_or_else(|e| {
        panic!("timed out waiting for fresh prompt after Ctrl-D mid-statement: {e}")
    });

    // Ctrl-D at the resulting fresh prompt now exits cleanly (Story 8 behavior).
    session
        .send("\x04")
        .unwrap_or_else(|e| panic!("failed to send second Ctrl-D: {e}"));

    session
        .expect(Eof)
        .unwrap_or_else(|e| panic!("timed out waiting for exit after second Ctrl-D: {e}"));

    let status = session
        .get_process()
        .wait()
        .unwrap_or_else(|e| panic!("failed to wait for the grax child process: {e}"));
    assert!(
        matches!(status, WaitStatus::Exited(_, 0)),
        "expected clean exit(0), got {status:?}"
    );

    drop(session);
    authority.checked_cleanup().unwrap();
    let _ = std::fs::remove_file(&history_path);
}

/// Every `:F` node has exactly `FANOUT` outgoing `:R` edges (ring-forward: node `i` points to
/// `(i+1)..=(i+FANOUT) mod FANOUT_NODE_COUNT`), so the 3-hop chained `MATCH` in `LONG_READ` below
/// enumerates `FANOUT_NODE_COUNT * FANOUT^3` = 1,048,576 path rows if fully drained.
///
/// The graph shape and these two constants are lifted from
/// `crates/grax/tests/embedded_gate.rs`'s `build_fanout_fixture`, whose
/// `controlled_facade_cancels_inflight_read_logs_once_and_releases_resources` already proves this
/// exact shape is a genuinely long read that `Session::run_controlled` cancels in flight rather than
/// a resource-limit trip. Reusing a proven shape is deliberate: inventing a smaller one to shrink the
/// output-flood-on-failure surface would trade a known-good cancellability property for a guess. Only
/// the label/reltype names are shortened (`Fanout16Node`/`Fanout16Rel` -> `F`/`R`), which changes no
/// row, so the whole two-statement line below fits inside one 80-column terminal row and the PTY echo
/// never wraps.
const FANOUT_NODE_COUNT: usize = 256;
const FANOUT: usize = 16;

fn temporary_fanout_database(tag: &str) -> (TemporaryCleanupAuthority, PathBuf) {
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
    let path = authority.path().unwrap();
    let database =
        OwnedTemporaryDatabase::create(&authority, |path| grax_storage::Database::create(path))
            .unwrap();
    build_fanout_fixture(database.handle());
    drop(database);
    (authority, path)
}

fn build_fanout_fixture(db: &grax_storage::Database) {
    let w = db.begin_write().unwrap();
    let label = w.intern_label("F").unwrap();
    let rel = w.intern_reltype("R").unwrap();
    let id_key = w.intern_propkey("id").unwrap();

    let nodes: Vec<_> = (0..FANOUT_NODE_COUNT)
        .map(|i| {
            let mut props = grax::PropMap::new();
            props.insert(id_key, grax::Value::Int(i as i64));
            w.create_node(vec![label], props).unwrap()
        })
        .collect();
    for (i, &src) in nodes.iter().enumerate() {
        for f in 1..=FANOUT {
            let dst = nodes[(i + f) % FANOUT_NODE_COUNT];
            w.create_edge(src, dst, rel, grax::PropMap::new()).unwrap();
        }
    }
    // One transaction, so the whole fixture costs a single commit/fsync.
    w.commit().unwrap();
}

/// AC1 (sub-slice 2d, Story 3) + AC5 (Story 7): during a deliberately long embedded read, a real
/// Ctrl-C wins before normal completion, the engine's cancellation is suppressed by `CancellationWon`,
/// the shell prints no error diagnostic, and the same shell accepts and renders a later valid statement.
///
/// **Why a real `0x03` keypress rather than a direct `kill`.** This is the literal gesture the criterion
/// describes, and it proves *both* halves of the rustyline/process-SIGINT contract: that this shell's
/// handler is installed, and that rustyline restored `ISIG` when `readline` returned. A `kill` would
/// prove only the first -- if rustyline ever failed to restore termios, a real user's Ctrl-C would do
/// nothing while a `kill`-based test still passed.
///
/// **Why the press is deterministically a signal, with no sleep.** The determinism comes from terminal
/// state, not timing. Both statements are submitted on ONE physical line: `dispatch_line` drains the
/// residual queue with no `readline` between them, and rustyline restores termios *before* `readline`
/// returns. So observing the first statement's rendered table proves the child is inside
/// `dispatch_line`, past `readline`, in cooked mode with `ISIG` on and this shell's handler installed --
/// which makes the `0x03` sent at that moment a guaranteed real SIGINT delivered to that handler. (This
/// uses the residual queue purely as a synchronization landmark. It is not a claim on AC3, which is
/// about latching a press at the residual *pending handoff*, before worker start; here the press lands
/// on a statement that is already running.)
///
/// **The one margin, stated honestly.** Between `publish_pending` and the worker's own `begin_running`
/// there is a `Pending` window in which `cancel_running` rejects by design (Story 4/AC2 owns latching
/// it). The press cannot realistically land there: the child publishes and spawns immediately after
/// flushing statement 1's footer, whereas the press needs a full PTY round trip plus `ctrlc`'s deferred
/// dispatch onto its own thread -- a margin of roughly three orders of magnitude. If it were ever lost
/// the result is this test's bounded expect timeout, never a false pass.
///
/// **This test is its own negative control.** Were the handler not installed, the `0x03` would reach the
/// default SIGINT disposition and kill the child, so the cancellation expect below would fail against
/// process EOF instead of passing silently.
#[test]
fn terminal_sigint_cancels_running_read_and_shell_recovers() {
    let (authority, path) = temporary_fanout_database("sigint-cancel-db");
    let history_path = tmp("sigint-cancel-history");

    let mut command = Command::new(env!("CARGO_BIN_EXE_grax"));
    command.args(["open", path.to_str().unwrap()]);
    command.env("GRAX_HISTORY_FILE", &history_path);
    let mut session = spawn_grax_pty(command);

    session
        .expect("grax> ")
        .unwrap_or_else(|e| panic!("timed out waiting for the initial prompt: {e}"));

    // Two terminated statements on one physical line: a trivial landmark, then the long read.
    const LONG_READ: &str =
        "RETURN 1; MATCH (a:F)-[:R]->(b:F)-[:R]->(c:F)-[:R]->(d:F) RETURN d.id;";
    // Matched through statement 1's footer specifically so the cancellation span captured below starts
    // *after* it -- otherwise the `Rows:` absence assertion would trip over statement 1's own footer
    // rather than proving the cancelled statement rendered none.
    const LANDMARK: &str = r"expr\r?\n1\r?\n\r?\nRows: 1 \| Elapsed: ";

    session
        .send_line(LONG_READ)
        .unwrap_or_else(|e| panic!("failed to send the two-statement line: {e}"));
    session
        .expect(Regex(LANDMARK))
        .unwrap_or_else(|e| panic!("timed out waiting for the landmark statement's result: {e}"));

    // Past `readline`, cooked mode, our handler installed: this byte is a real SIGINT.
    session
        .send("\x03")
        .unwrap_or_else(|e| panic!("failed to send Ctrl-C during the long read: {e}"));

    // Story 7 (AC5): cancel_running claims TerminalCancelled; the shell returns CancellationWon and
    // prints no error diagnostic. The shell loops back to readline and prints the next prompt.
    let caps_prompt = session.expect(Regex(r"grax> ")).unwrap_or_else(|e| {
        panic!("timed out waiting for the recovery prompt after Ctrl-C on the long read: {e}")
    });
    // Cancellation must have suppressed the long read's result. Statement 1's footer was consumed by
    // LANDMARK, so any "Rows:" or "error:" here would be the cancelled statement's.
    let intervening = String::from_utf8_lossy(caps_prompt.as_bytes());
    assert!(
        !intervening.contains("Rows: "),
        "the cancelled read must render no result table or footer, got: {intervening:?}"
    );
    assert!(
        !intervening.contains("error:"),
        "the cancelled read must produce no error diagnostic, got: {intervening:?}"
    );

    // The same shell is still usable: a later valid statement executes and renders. A different value
    // than the landmark's, so a stale replay of statement 1 could not masquerade as recovery.
    session
        .send_line("RETURN 2;")
        .unwrap_or_else(|e| panic!("failed to send the recovery statement: {e}"));
    session
        .expect(Regex(r"expr\r?\n2\r?\n"))
        .unwrap_or_else(|e| panic!("timed out waiting for the recovery statement's result: {e}"));

    session
        .send_line(":quit")
        .unwrap_or_else(|e| panic!("failed to send :quit: {e}"));
    session
        .expect(Eof)
        .unwrap_or_else(|e| panic!("timed out waiting for exit after the cancelled read: {e}"));

    let status = session
        .get_process()
        .wait()
        .unwrap_or_else(|e| panic!("failed to wait for the grax child process: {e}"));
    assert!(
        matches!(status, WaitStatus::Exited(_, 0)),
        "expected a clean exit(0) after a cancelled statement, got {status:?}"
    );

    drop(session);
    authority.checked_cleanup().unwrap();
    let _ = std::fs::remove_file(&history_path);
}

/// Phase 6 Slice 4c, Story 5 (AC5, CLI shell, user-facing, end-to-end): a real Ctrl-C sent while
/// `dispatch_line` is still processing a slow in-transaction write (proven by waiting for a
/// preceding landmark statement's own footer first) is observed and reported as that statement's own
/// execution failure with the exact cancellation diagnostic (unlike the idle path's own
/// `CancellationWon` suppression -- AC5's own text says a cancellation "surfaces as that statement's
/// execution error"), poisons the block (a subsequent statement reports the exact `RollbackOnly`
/// message), and `:rollback` recovers the shell to a fresh, usable prompt. This test proves the real
/// end-to-end SIGINT -> `ControlRegistry` -> cancellation-token wiring for the active-transaction
/// path; it does not by itself prove the SIGINT lands while the engine is genuinely mid-execution
/// rather than merely `Pending` (the landmark only proves `dispatch_line` has moved on to the second
/// statement, not how far into it) -- that stronger, timing-independent proof is
/// `write_txn_run_controlled_inflight_cancel_poisons_and_rollback_recovers`'s own job, at the facade
/// layer (`crates/grax/tests/embedded_gate.rs`).
#[test]
fn terminal_sigint_cancels_a_statement_inside_an_active_transaction_and_shell_recovers() {
    let (authority, path) = temporary_fanout_database("sigint-cancel-txn-db");
    let history_path = tmp("sigint-cancel-txn-history");

    let mut command = Command::new(env!("CARGO_BIN_EXE_grax"));
    command.args(["open", path.to_str().unwrap()]);
    command.env("GRAX_HISTORY_FILE", &history_path);
    let mut session = spawn_grax_pty(command);

    session
        .expect("grax> ")
        .unwrap_or_else(|e| panic!("timed out waiting for the initial prompt: {e}"));

    session
        .send_line(":begin")
        .unwrap_or_else(|e| panic!("failed to send :begin: {e}"));
    session
        .expect(Regex(r"grax> "))
        .unwrap_or_else(|e| panic!("timed out waiting for the prompt after :begin: {e}"));

    // Same landmark trick as `terminal_sigint_cancels_running_read_and_shell_recovers`: both
    // statements are sent on one physical line, and the landmark's own footer proves the shell has
    // moved on to dispatching the long write before Ctrl-C is sent.
    const LONG_WRITE_LINE: &str =
        "RETURN 1; MATCH (a:F)-[:R]->(b:F)-[:R]->(c:F)-[:R]->(d:F) SET d.touched = true;";
    const LANDMARK: &str = r"expr\r?\n1\r?\n\r?\nRows: 1 \| Elapsed: ";

    session
        .send_line(LONG_WRITE_LINE)
        .unwrap_or_else(|e| panic!("failed to send the two-statement line: {e}"));
    session
        .expect(Regex(LANDMARK))
        .unwrap_or_else(|e| panic!("timed out waiting for the landmark statement's result: {e}"));

    // Past `readline`, cooked mode, our handler installed: this byte is a real SIGINT.
    session
        .send("\x03")
        .unwrap_or_else(|e| panic!("failed to send Ctrl-C during the long write: {e}"));

    let after_cancel = session.expect(Regex(r"grax> ")).unwrap_or_else(|e| {
        panic!("timed out waiting for the prompt after the cancelled write: {e}")
    });
    let after_cancel = String::from_utf8_lossy(after_cancel.as_bytes());
    assert!(
        !after_cancel.contains("Rows: "),
        "the cancelled write must render no result table or footer, got: {after_cancel:?}"
    );
    // The exact diagnostic, not merely the absence of a result: pins this down to a genuine
    // cancellation (`grax::Error::Exec(ExecError::Traverse(TraverseError::Cancelled))`, transparent
    // all the way to `render_execution_diagnostic`'s own `error: statement failed: {error}` prefix),
    // ruling out some other, unrelated execution error also happening to render no rows.
    assert!(
        after_cancel.contains("error: statement failed: execution cancelled"),
        "the cancelled write must report the exact cancellation diagnostic, got: {after_cancel:?}"
    );

    // Poisoned exactly like any other execution error (AC5's own text): a further statement inside
    // the same still-active transaction reports the exact, complete RollbackOnly message
    // (`grax::Error::RollbackOnly`'s own `#[error(...)]` text), not merely a prefix of it.
    session
        .send_line("RETURN 2;")
        .unwrap_or_else(|e| panic!("failed to send the post-cancellation statement: {e}"));
    session
        .expect(Regex(
            r"write transaction is rollback-only after an earlier error; call rollback\(\)",
        ))
        .unwrap_or_else(|e| panic!("timed out waiting for the RollbackOnly diagnostic: {e}"));

    // The diagnostic precedes this statement's trailing prompt. Consume that prompt before sending
    // `:rollback`; otherwise the following prompt wait can match the stale RETURN prompt and the
    // recovery statement can be written while rustyline is still transitioning between reads.
    session
        .expect(Regex(r"grax> "))
        .unwrap_or_else(|e| panic!("timed out waiting for the prompt after RollbackOnly: {e}"));

    // Successful explicit rollback recovers the shell to idle.
    session
        .send_line(":rollback")
        .unwrap_or_else(|e| panic!("failed to send :rollback: {e}"));
    session
        .expect(Regex(r"grax> "))
        .unwrap_or_else(|e| panic!("timed out waiting for the prompt after :rollback: {e}"));

    // The shell is genuinely usable again: an idle, auto-commit statement executes and renders.
    session
        .send_line("RETURN 3;")
        .unwrap_or_else(|e| panic!("failed to send the recovery statement: {e}"));
    session
        .expect(Regex(r"expr\r?\n3\r?\n"))
        .unwrap_or_else(|e| panic!("timed out waiting for the recovery statement's result: {e}"));

    session
        .send_line(":quit")
        .unwrap_or_else(|e| panic!("failed to send :quit: {e}"));
    session
        .expect(Eof)
        .unwrap_or_else(|e| panic!("timed out waiting for exit: {e}"));

    let status = session
        .get_process()
        .wait()
        .unwrap_or_else(|e| panic!("failed to wait for the grax child process: {e}"));
    assert!(
        matches!(status, WaitStatus::Exited(_, 0)),
        "expected a clean exit(0) after an explicit :rollback, got {status:?}"
    );

    drop(session);
    authority.checked_cleanup().unwrap();
    let _ = std::fs::remove_file(&history_path);
}

/// Closes a cross-story gap the sub-slice 4c holistic review flagged: no existing test combined
/// Story 5's cancellation-based poisoning with Story 7's admin-while-active isolation (each had its
/// own tests, but always in isolation from the other -- Story 5's own tests poisoned via
/// cancellation without any intervening admin command; Story 7's own tests invoked `:schema`/
/// `:indexes` against a healthy, unpoisoned transaction). A real SIGINT poisons the block exactly as
/// in `terminal_sigint_cancels_a_statement_inside_an_active_transaction_and_shell_recovers` above,
/// but then `:schema` and `:indexes` are invoked *mid-poisoned-block*, proving both still read only
/// the fixture's own committed schema (never the poisoned transaction's own would-be `touched`
/// property key, whether or not that interning survived the cancellation) and leave the poisoned
/// transaction exactly as poisoned as before: a subsequent statement still reports the identical
/// `RollbackOnly` diagnostic, and `:rollback` still recovers the shell to a usable prompt.
#[test]
fn terminal_sigint_poisons_the_block_and_admin_commands_mid_poisoned_block_stay_isolated() {
    let (authority, path) = temporary_fanout_database("sigint-poison-admin-isolated-db");
    let history_path = tmp("sigint-poison-admin-isolated-history");

    let mut command = Command::new(env!("CARGO_BIN_EXE_grax"));
    command.args(["open", path.to_str().unwrap()]);
    command.env("GRAX_HISTORY_FILE", &history_path);
    let mut session = spawn_grax_pty(command);

    session
        .expect("grax> ")
        .unwrap_or_else(|e| panic!("timed out waiting for the initial prompt: {e}"));

    session
        .send_line(":begin")
        .unwrap_or_else(|e| panic!("failed to send :begin: {e}"));
    session
        .expect(Regex(r"grax> "))
        .unwrap_or_else(|e| panic!("timed out waiting for the prompt after :begin: {e}"));

    // Same landmark trick as the SIGINT test above: both statements are sent on one physical line,
    // and the landmark's own footer proves the shell has moved on to dispatching the long write
    // before Ctrl-C is sent.
    const LONG_WRITE_LINE: &str =
        "RETURN 1; MATCH (a:F)-[:R]->(b:F)-[:R]->(c:F)-[:R]->(d:F) SET d.touched = true;";
    const LANDMARK: &str = r"expr\r?\n1\r?\n\r?\nRows: 1 \| Elapsed: ";

    session
        .send_line(LONG_WRITE_LINE)
        .unwrap_or_else(|e| panic!("failed to send the two-statement line: {e}"));
    session
        .expect(Regex(LANDMARK))
        .unwrap_or_else(|e| panic!("timed out waiting for the landmark statement's result: {e}"));

    session
        .send("\x03")
        .unwrap_or_else(|e| panic!("failed to send Ctrl-C during the long write: {e}"));
    session
        .expect(Regex(r"error: statement failed: execution cancelled"))
        .unwrap_or_else(|e| panic!("timed out waiting for the cancellation diagnostic: {e}"));

    // Story 7's own subject, invoked against a block Story 5's own cancellation just poisoned --
    // the decisive proof is the committed-only listing (the fixture's own "F"/"R"/"id"
    // dictionary), not merely that the command didn't error.
    session
        .send_line(":schema")
        .unwrap_or_else(|e| panic!("failed to send :schema: {e}"));
    session
        .expect(Regex(
            r#"Labels \(1\):\r?\n  "F"\r?\nRelationship types \(1\):\r?\n  "R"\r?\nProperty keys \(1\):\r?\n  "id""#,
        ))
        .unwrap_or_else(|e| {
            panic!("timed out waiting for the committed-only :schema listing: {e}")
        });

    session
        .send_line(":indexes")
        .unwrap_or_else(|e| panic!("failed to send :indexes: {e}"));
    session
        .expect(Regex(r"Indexes \(0\):"))
        .unwrap_or_else(|e| panic!("timed out waiting for the :indexes listing: {e}"));

    // Still poisoned: the two intervening admin calls did not clear or otherwise affect
    // `self.failed`. The exact, complete RollbackOnly diagnostic, not merely a non-zero exit.
    session
        .send_line("RETURN 2;")
        .unwrap_or_else(|e| panic!("failed to send the post-admin statement: {e}"));
    session
        .expect(Regex(
            r"write transaction is rollback-only after an earlier error; call rollback\(\)",
        ))
        .unwrap_or_else(|e| panic!("timed out waiting for the RollbackOnly diagnostic: {e}"));

    // Do not let the `:rollback` response wait consume RETURN 2's stale trailing prompt.
    session
        .expect(Regex(r"grax> "))
        .unwrap_or_else(|e| panic!("timed out waiting for the prompt after RollbackOnly: {e}"));

    session
        .send_line(":rollback")
        .unwrap_or_else(|e| panic!("failed to send :rollback: {e}"));
    session
        .expect(Regex(r"grax> "))
        .unwrap_or_else(|e| panic!("timed out waiting for the prompt after :rollback: {e}"));

    session
        .send_line("RETURN 3;")
        .unwrap_or_else(|e| panic!("failed to send the recovery statement: {e}"));
    session
        .expect(Regex(r"expr\r?\n3\r?\n"))
        .unwrap_or_else(|e| panic!("timed out waiting for the recovery statement's result: {e}"));

    session
        .send_line(":quit")
        .unwrap_or_else(|e| panic!("failed to send :quit: {e}"));
    session
        .expect(Eof)
        .unwrap_or_else(|e| panic!("timed out waiting for exit: {e}"));

    let status = session
        .get_process()
        .wait()
        .unwrap_or_else(|e| panic!("failed to wait for the grax child process: {e}"));
    assert!(
        matches!(status, WaitStatus::Exited(_, 0)),
        "expected a clean exit(0) after an explicit :rollback, got {status:?}"
    );

    drop(session);
    authority.checked_cleanup().unwrap();
    let _ = std::fs::remove_file(&history_path);
}

/// The unsupported-`TERM` half of Story 3's signal contract, which is materially different from the
/// supported path and so is proven rather than assumed. `rustyline`'s `readline_with` short-circuits to
/// `readline_direct` for `dumb`/`cons25`/`emacs` (`src/lib.rs:667`) without entering raw mode or calling
/// `create_reader`, so `ISIG` stays on and this shell's SIGINT handler stays installed *during* the
/// prompt as well as during execution. Two consequences, both asserted below:
///
/// 1. **The gain.** Ctrl-C during a running statement cancels it here exactly as on a supported
///    terminal -- which is the reason the handler is installed unconditionally rather than being
///    withheld from terminals rustyline cannot edit.
/// 2. **The trade.** Ctrl-C at an *idle* fallback prompt now finds an empty slot and does nothing, and
///    `ctrlc` installs with `SA_RESTART` so the pending read resumes. Before this story that press
///    terminated the shell. The shell surviving is the assertion; it aligns the fallback with what the
///    supported path has done since 2b (Ctrl-C never exits), and `:quit`/Ctrl-D remain the exits.
#[test]
fn terminal_dumb_sigint_cancels_running_read_and_idle_press_is_inert() {
    let (authority, path) = temporary_fanout_database("dumb-sigint-db");
    let history_path = tmp("dumb-sigint-history");

    let mut command = Command::new(env!("CARGO_BIN_EXE_grax"));
    command.args(["open", path.to_str().unwrap()]);
    command.env("GRAX_HISTORY_FILE", &history_path);
    let mut session = spawn_grax_pty_with_term(command, "dumb");

    session
        .expect("grax> ")
        .unwrap_or_else(|e| panic!("timed out waiting for the initial fallback prompt: {e}"));

    // Same landmark construction as the supported-terminal test: observing statement 1's footer proves
    // the child is inside `dispatch_line` running statement 2. (Here the terminal was never in raw mode
    // at all, so `ISIG` needed no restoring -- but the landmark is still what proves a statement is
    // actually *running* when the press lands.)
    session
        .send_line("RETURN 1; MATCH (a:F)-[:R]->(b:F)-[:R]->(c:F)-[:R]->(d:F) RETURN d.id;")
        .unwrap_or_else(|e| panic!("failed to send the two-statement line: {e}"));
    session
        .expect(Regex(r"expr\r?\n1\r?\n\r?\nRows: 1 \| Elapsed: "))
        .unwrap_or_else(|e| panic!("timed out waiting for the landmark statement's result: {e}"));

    session
        .send("\x03")
        .unwrap_or_else(|e| panic!("failed to send Ctrl-C during the long read: {e}"));

    // Story 7 (AC5): CancellationWon — no error diagnostic; shell returns directly to the prompt.
    // Back at an idle prompt: this press must be inert, not fatal.
    let caps_prompt = session
        .expect(Regex(r"grax> "))
        .unwrap_or_else(|e| panic!("timed out waiting for the prompt after cancellation: {e}"));
    let intervening = String::from_utf8_lossy(caps_prompt.as_bytes());
    assert!(
        !intervening.contains("error:"),
        "the cancelled read must produce no error diagnostic (unsupported TERM), got: {intervening:?}"
    );
    session
        .send("\x03")
        .unwrap_or_else(|e| panic!("failed to send the idle Ctrl-C: {e}"));
    // Load-bearing, and a bounded WAIT rather than a handshake -- deliberately, because this test's
    // own assertion is that the press is inert, so there is by construction nothing to observe.
    // Measured: an idle press emits no bytes whatsoever (0 prompts seen in 14 runs while polling a
    // full 10s for one), so no `expect` can order against it.
    //
    // Without this, the `send_line` below races the terminal driver's INTR handling. `\x03` with
    // `ISIG` set and `NOFLSH` clear makes the driver FLUSH the input queue, and on macOS that flush
    // can discard bytes written after the `\x03` but before the driver has processed it -- so
    // `RETURN 2;` is swallowed outright. Reproduced under full-workspace load with the child's own
    // transcript as evidence: the child stayed alive, emitted only a bare prompt, and never echoed
    // `RETURN 2;` at all -- and in dumb mode the echo is the KERNEL's (no raw mode, `ICANON`+`ECHO`),
    // so a missing echo means those bytes never reached input processing. The test then burned its
    // whole budget waiting for a result whose statement no longer existed.
    //
    // `pump_pty_to_flush_pending_send`'s bounded permissive reads are exactly this file's
    // established tool for "a send whose next synchronization point is not another expect", and they
    // also drain any stray bytes so the result expect below cannot match against them. Measured 0
    // failures in 14 runs under the same full-workspace load that reproduced this without it.
    pump_pty_to_flush_pending_send(&mut session);

    // The shell survived and is still usable. If the press had terminated it, this would fail against
    // process EOF rather than pass -- which is what makes "inert" an observation, not an assumption.
    session
        .send_line("RETURN 2;")
        .unwrap_or_else(|e| panic!("failed to send a statement after the idle Ctrl-C: {e}"));
    session
        .expect(Regex(r"expr\r?\n2\r?\n"))
        .unwrap_or_else(|e| panic!("timed out waiting for a result after the idle Ctrl-C: {e}"));

    session
        .send_line(":quit")
        .unwrap_or_else(|e| panic!("failed to send :quit: {e}"));
    session
        .expect(Eof)
        .unwrap_or_else(|e| panic!("timed out waiting for exit on the unsupported terminal: {e}"));

    let status = session
        .get_process()
        .wait()
        .unwrap_or_else(|e| panic!("failed to wait for the grax child process: {e}"));
    assert!(
        matches!(status, WaitStatus::Exited(_, 0)),
        "expected a clean exit(0) on an unsupported terminal, got {status:?}"
    );

    drop(session);
    authority.checked_cleanup().unwrap();
    let _ = std::fs::remove_file(&history_path);
}

/// AC3 (sub-slice 2d, Story 5): after a residual statement is cancelled, the next residual from
/// the same physical line receives a fresh generation and executes normally — no stale cancellation
/// state leaks from the second generation into the third.
///
/// **How this differs from Story 3's `terminal_sigint_cancels_running_read_and_shell_recovers`.**
/// Story 3 uses two statements; it explicitly notes the residual landmark is only a timing aid, not
/// a claim on AC3. With only two statements on the line, dispatch_line exits after the cancellation
/// and the next prompt comes from a fresh readline — so the "no stale cancel" property is trivially
/// satisfied (the slot is empty before readline). This test uses **three** statements: after the
/// second is cancelled, dispatch_line loops back to select the third from the residual queue. If any
/// stale cancel state were present, statement 3 would be affected. Its successful result is the
/// AC3 proof.
///
/// **Landmark and determinism.** Same technique as Story 3: observing statement 1's footer proves
/// cooked mode and handler installed, making the `\x03` a guaranteed real SIGINT landing on a
/// Running statement.
///
/// **Three-statement line and terminal width.** The line is 82 characters. It no longer wraps at
/// all -- the harness fixes the pty at [`PTY_COLUMNS`] precisely because a wrapping echo makes
/// rustyline repaint the prompt mid-line, which silently breaks prompt `expect`s elsewhere in this
/// file. This test never anchored on the echo either way.
///
/// **Why the cancellation lands on statement 2 deterministically.** At the landmark, statement 1 has
/// already been cleared from the registry (`clear` precedes the footer's flush), so the slot is
/// empty. `dispatch_line` holds a `ControlRegistry::begin_line_dispatch` guard for its whole extent,
/// so the press is latched and delivered to statement 2 as it registers, rather than being dropped
/// as it once was. Statement 3's own success then proves the latch was consumed by exactly one
/// statement -- which is this test's AC3 claim, now an ordering guarantee rather than a timing one.
#[test]
fn terminal_same_line_second_statement_sigint_recovers_without_stale_cancel() {
    let (authority, path) = temporary_fanout_database("sigint-residual-stale-db");
    let history_path = tmp("sigint-residual-stale-history");

    let mut command = Command::new(env!("CARGO_BIN_EXE_grax"));
    command.args(["open", path.to_str().unwrap()]);
    command.env("GRAX_HISTORY_FILE", &history_path);
    let mut session = spawn_grax_pty(command);

    session
        .expect("grax> ")
        .unwrap_or_else(|e| panic!("timed out waiting for the initial prompt: {e}"));

    // Three terminated statements on one physical line: landmark, long-read target, third residual.
    // The third statement's value (3) is deliberately different from both the landmark (1) and the
    // post-residual recovery (4) below, so neither a replay nor a spurious echo can pass for it.
    const THREE_STMTS: &str =
        "RETURN 1; MATCH (a:F)-[:R]->(b:F)-[:R]->(c:F)-[:R]->(d:F) RETURN d.id; RETURN 3;";
    const LANDMARK: &str = r"expr\r?\n1\r?\n\r?\nRows: 1 \| Elapsed: ";

    session
        .send_line(THREE_STMTS)
        .unwrap_or_else(|e| panic!("failed to send the three-statement line: {e}"));

    // Observing statement 1's footer proves cooked mode and handler installed (same landmark
    // technique as Story 3 -- see that test's doc for the full argument).
    session
        .expect(Regex(LANDMARK))
        .unwrap_or_else(|e| panic!("timed out waiting for the landmark statement's result: {e}"));

    // Past readline, cooked mode, handler installed: this byte is a real SIGINT.
    session
        .send("\x03")
        .unwrap_or_else(|e| panic!("failed to send Ctrl-C during the long read: {e}"));

    // Story 7 (AC5): cancel_running claims TerminalCancelled for gen2; the shell suppresses the
    // result and prints no error diagnostic. dispatch_line continues to gen3 (RETURN 3).
    // Statement 3 comes from the residual queue with a fresh generation (AC3). Its result
    // appearing proves no stale cancel state from gen2 leaked into gen3.
    let caps_gen3 = session
        .expect(Regex(r"expr\r?\n3\r?\n"))
        .unwrap_or_else(|e| {
            panic!(
                "timed out waiting for the third residual statement's result: {e} \
             (stale cancellation from gen2 may have reached gen3)"
            )
        });
    // Statement 1's footer was consumed by LANDMARK, so any "Rows:" here would be gen2's.
    // gen2 was cancelled (CancellationWon); its result must be suppressed.
    let intervening = String::from_utf8_lossy(caps_gen3.as_bytes());
    assert!(
        !intervening.contains("Rows: "),
        "gen2's cancelled read must render no result table or footer, got: {intervening:?}"
    );
    assert!(
        !intervening.contains("error:"),
        "gen2's cancelled read must produce no error diagnostic, got: {intervening:?}"
    );

    // The shell is still usable from a fully new readline (not a residual).
    session
        .send_line("RETURN 4;")
        .unwrap_or_else(|e| panic!("failed to send the post-residual recovery statement: {e}"));
    session
        .expect(Regex(r"expr\r?\n4\r?\n"))
        .unwrap_or_else(|e| {
            panic!("timed out waiting for the post-residual recovery statement's result: {e}")
        });

    session
        .send_line(":quit")
        .unwrap_or_else(|e| panic!("failed to send :quit: {e}"));
    session
        .expect(Eof)
        .unwrap_or_else(|e| panic!("timed out waiting for exit after residual recovery: {e}"));

    let status = session
        .get_process()
        .wait()
        .unwrap_or_else(|e| panic!("failed to wait for the grax child process: {e}"));
    assert!(
        matches!(status, WaitStatus::Exited(_, 0)),
        "expected a clean exit(0) after residual-queue recovery, got {status:?}"
    );

    drop(session);
    authority.checked_cleanup().unwrap();
    let _ = std::fs::remove_file(&history_path);
}

/// AC7 (Story 9): every explicit shutdown seam (terminal Ctrl-D at a fresh prompt, `:quit`, and the
/// plain Clean / Incomplete EOF arms) exits with the correct status code. A SIGINT arriving during
/// or immediately after `:quit` produces no error diagnostic and does not change the exit status.
///
/// The slot-drain invariant (drain is called before the function returns) is proved separately by
/// `shutdown_drains_slot_before_joining_scheduler` in `main.rs::tests`; the call order within the
/// function body (`take_and_join` then `backend.shutdown()`, Phase 6 Slice 5 Story 16) is a
/// code-level invariant. This test covers the complementary claim: each seam produces the correct
/// observable exit code.
///
/// The test is compound — five sub-cases, each backed by a fresh database and a fresh process — so
/// that one sub-case regression is clearly attributable. Sub-cases A-B-E use a real PTY (terminal
/// reader); sub-cases C-D pipe stdin directly (plain reader) to hit `run_plain_shell`'s
/// finalization arms.
#[test]
fn exit_cleanup_joins_worker_before_scheduler_at_every_call_site() {
    // === Sub-case A: terminal :quit arm exits 0 ===
    {
        let (authority, path) = temporary_database("exit-cleanup-quit");
        let history_path = tmp("exit-cleanup-quit-hist");

        let mut cmd = Command::new(env!("CARGO_BIN_EXE_grax"));
        cmd.args(["open", path.to_str().unwrap()])
            .env("GRAX_HISTORY_FILE", &history_path);
        let mut session = spawn_grax_pty(cmd);
        session
            .expect("grax> ")
            .unwrap_or_else(|e| panic!("sub-case A: no initial prompt: {e}"));
        session
            .send_line(":quit")
            .unwrap_or_else(|e| panic!("sub-case A: failed to send :quit: {e}"));
        session
            .expect(Eof)
            .unwrap_or_else(|e| panic!("sub-case A: no EOF after :quit: {e}"));
        let status = session
            .get_process()
            .wait()
            .unwrap_or_else(|e| panic!("sub-case A: wait failed: {e}"));
        assert!(
            matches!(status, WaitStatus::Exited(_, 0)),
            "sub-case A: :quit must exit 0, got {status:?}"
        );
        drop(session);
        authority.checked_cleanup().unwrap();
        let _ = std::fs::remove_file(&history_path);
    }

    // === Sub-case B: terminal Ctrl-D (fresh-EOF) arm exits 0 ===
    {
        let (authority, path) = temporary_database("exit-cleanup-ctrlD");
        let history_path = tmp("exit-cleanup-ctrlD-hist");

        let mut cmd = Command::new(env!("CARGO_BIN_EXE_grax"));
        cmd.args(["open", path.to_str().unwrap()])
            .env("GRAX_HISTORY_FILE", &history_path);
        let mut session = spawn_grax_pty(cmd);
        session
            .expect("grax> ")
            .unwrap_or_else(|e| panic!("sub-case B: no initial prompt: {e}"));
        // \x04 is the ASCII EOT character (Ctrl-D); the terminal driver's VEOF special character
        // converts it to an EOF condition on the pty slave when seen at the start of a line. The
        // terminal reader's readline observes Eof and the shell takes the fresh-prompt Ctrl-D arm.
        session
            .send("\x04")
            .unwrap_or_else(|e| panic!("sub-case B: failed to send Ctrl-D: {e}"));
        session
            .expect(Eof)
            .unwrap_or_else(|e| panic!("sub-case B: no EOF after Ctrl-D: {e}"));
        let status = session
            .get_process()
            .wait()
            .unwrap_or_else(|e| panic!("sub-case B: wait failed: {e}"));
        assert!(
            matches!(status, WaitStatus::Exited(_, 0)),
            "sub-case B: Ctrl-D at fresh prompt must exit 0, got {status:?}"
        );
        drop(session);
        authority.checked_cleanup().unwrap();
        let _ = std::fs::remove_file(&history_path);
    }

    // === Sub-case C: plain Clean arm (piped stdin, complete statement, EOF) exits 0 ===
    {
        let (authority, path) = temporary_database("exit-cleanup-plain-clean");

        let mut child = Command::new(env!("CARGO_BIN_EXE_grax"))
            .args(["open", path.to_str().unwrap()])
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .spawn()
            .expect("sub-case C: failed to spawn grax");
        {
            // Write a complete statement, then drop closes stdin → EOF → Clean finalization.
            let mut stdin = child.stdin.take().unwrap();
            use std::io::Write as _;
            stdin
                .write_all(b"RETURN 1;")
                .unwrap_or_else(|e| panic!("sub-case C: failed to write to stdin: {e}"));
        }
        let output = child
            .wait_with_output()
            .unwrap_or_else(|e| panic!("sub-case C: wait_with_output failed: {e}"));
        assert!(
            output.status.success(),
            "sub-case C: plain clean EOF must exit 0, got {:?}\nstderr: {}",
            output.status,
            String::from_utf8_lossy(&output.stderr)
        );
        authority.checked_cleanup().unwrap();
    }

    // === Sub-case D: plain Incomplete arm (piped stdin, no terminator, EOF) exits non-0 ===
    {
        let (authority, path) = temporary_database("exit-cleanup-plain-incomplete");

        let mut child = Command::new(env!("CARGO_BIN_EXE_grax"))
            .args(["open", path.to_str().unwrap()])
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .spawn()
            .expect("sub-case D: failed to spawn grax");
        {
            // No terminating semicolon → the accumulator sees Incomplete at EOF.
            let mut stdin = child.stdin.take().unwrap();
            use std::io::Write as _;
            stdin
                .write_all(b"RETURN")
                .unwrap_or_else(|e| panic!("sub-case D: failed to write to stdin: {e}"));
        }
        let output = child
            .wait_with_output()
            .unwrap_or_else(|e| panic!("sub-case D: wait_with_output failed: {e}"));
        assert!(
            !output.status.success(),
            "sub-case D: incomplete input at EOF must exit non-0, got {:?}",
            output.status
        );
        authority.checked_cleanup().unwrap();
    }

    // === Sub-case E: SIGINT during/after :quit is a no-op (ShuttingDown guard) ===
    // Sending \x03 immediately after :quit means the SIGINT may land in one of three windows:
    //   (i)  before begin_shutdown(): no active statement registered → cancel_running returns false.
    //   (ii) after begin_shutdown(): shutting_down=true → cancel_running returns false immediately.
    //   (iii) after the process has already exited: session.send("\x03") errors out, ignored below.
    // In all three windows the observable outcome is identical: exit 0 with no error diagnostic.
    {
        let (authority, path) = temporary_database("exit-cleanup-sigint-noop");
        let history_path = tmp("exit-cleanup-sigint-noop-hist");

        let mut cmd = Command::new(env!("CARGO_BIN_EXE_grax"));
        cmd.args(["open", path.to_str().unwrap()])
            .env("GRAX_HISTORY_FILE", &history_path);
        let mut session = spawn_grax_pty(cmd);
        session
            .expect("grax> ")
            .unwrap_or_else(|e| panic!("sub-case E: no initial prompt: {e}"));
        session
            .send_line(":quit")
            .unwrap_or_else(|e| panic!("sub-case E: failed to send :quit: {e}"));
        // Intentionally ignore send errors: the process may already be exiting.
        let _ = session.send("\x03");
        session
            .expect(Eof)
            .unwrap_or_else(|e| panic!("sub-case E: no EOF after :quit + Ctrl-C: {e}"));
        let status = session
            .get_process()
            .wait()
            .unwrap_or_else(|e| panic!("sub-case E: wait failed: {e}"));
        assert!(
            matches!(status, WaitStatus::Exited(_, 0)),
            "sub-case E: :quit + immediate Ctrl-C must still exit 0, got {status:?}"
        );
        drop(session);
        authority.checked_cleanup().unwrap();
        let _ = std::fs::remove_file(&history_path);
    }
}

/// AC7 (Story 9): SIGTERM and SIGQUIT retain their default OS terminate disposition and are never
/// intercepted by the `ctrlc` handler. The `ctrlc` dependency is compiled with
/// `default-features = false`, which disables its `termination` feature and leaves SIGTERM with its
/// default action. SIGQUIT is never intercepted regardless.
///
/// The test sends each signal via `session.get_process_mut().signal(sig)` (`expectrl`'s process
/// API, which re-exports `Signal` from `ptyprocess`) to a shell at its initial prompt (the `ctrlc`
/// handler is installed — this is the terminal reader branch). The expected `WaitStatus::Signaled`
/// with the matching signal proves the default OS disposition fired rather than any Rust-level
/// handler converting it into a clean exit.
///
/// Both halves observe that death through [`support_pty::expect_terminated_by_signal`] rather than
/// through `expect(Eof)` + `wait()`, and both rely on the disposition baseline
/// `support_pty::restore_default_signal_dispositions` establishes at spawn time. Read those two doc
/// comments before touching this test: between them they carry the diagnosis of the long-standing
/// "SIGQUIT sub-case: no EOF after SIGQUIT" gate failure, which was neither a PTY-timing problem nor
/// a load problem, and which no timeout adjustment could have fixed.
#[test]
fn sigterm_and_sigquit_remain_default_terminate_escape_hatches() {
    // === SIGTERM sub-case ===
    {
        let (authority, path) = temporary_database("sigterm-default");
        let history_path = tmp("sigterm-default-hist");

        let mut cmd = Command::new(env!("CARGO_BIN_EXE_grax"));
        cmd.args(["open", path.to_str().unwrap()])
            .env("GRAX_HISTORY_FILE", &history_path);
        let mut session = spawn_grax_pty(cmd);
        // Wait for the prompt: this proves the process is fully running and the ctrlc handler
        // (installed inside run_terminal_shell) is in place. The signal is sent via the process
        // handle directly, bypassing any PTY ISIG handling.
        session
            .expect("grax> ")
            .unwrap_or_else(|e| panic!("SIGTERM sub-case: no initial prompt: {e}"));
        session
            .get_process_mut()
            .signal(Signal::SIGTERM)
            .unwrap_or_else(|e| panic!("SIGTERM sub-case: signal(SIGTERM) failed: {e:?}"));
        let status = support_pty::expect_terminated_by_signal(&session, "SIGTERM sub-case");
        assert!(
            matches!(status, WaitStatus::Signaled(_, Signal::SIGTERM, _)),
            "SIGTERM must terminate with default disposition (Signaled), got {status:?}"
        );
        drop(session);
        authority.checked_cleanup().unwrap();
        let _ = std::fs::remove_file(&history_path);
    }

    // === SIGQUIT sub-case ===
    {
        let (authority, path) = temporary_database("sigquit-default");
        let history_path = tmp("sigquit-default-hist");

        let mut cmd = Command::new(env!("CARGO_BIN_EXE_grax"));
        cmd.args(["open", path.to_str().unwrap()])
            .env("GRAX_HISTORY_FILE", &history_path);
        let mut session = spawn_grax_pty(cmd);
        session
            .expect("grax> ")
            .unwrap_or_else(|e| panic!("SIGQUIT sub-case: no initial prompt: {e}"));
        session
            .get_process_mut()
            .signal(Signal::SIGQUIT)
            .unwrap_or_else(|e| panic!("SIGQUIT sub-case: signal(SIGQUIT) failed: {e:?}"));
        let status = support_pty::expect_terminated_by_signal(&session, "SIGQUIT sub-case");
        // The last field of Signaled is core_dumped; _ accepts both true (core written) and
        // false (dumps suppressed, the common case in CI with ulimit -c 0). On macOS SIGQUIT is
        // additionally an EXC_CRASH, so the exit path also hands the process to ReportCrash, which
        // writes a `~/Library/Logs/DiagnosticReports/grax-*.ips`; that is expected, is on the
        // corpse path rather than in front of the process's own teardown, and was measured at
        // single-digit milliseconds -- it is not what this test ever waits on.
        assert!(
            matches!(status, WaitStatus::Signaled(_, Signal::SIGQUIT, _)),
            "SIGQUIT must terminate with default disposition (Signaled), got {status:?}"
        );
        drop(session);
        authority.checked_cleanup().unwrap();
        let _ = std::fs::remove_file(&history_path);
    }
}

/// Sub-slice 3b (AC5): a missing or unrecognized `:format` argument reports an actionable
/// diagnostic, dispatches no statement, and leaves the session's last valid format selection in
/// effect -- proven by establishing `json` first, then confirming two invalid attempts neither
/// crash the shell nor silently fall back to `table`.
///
/// Each invalid attempt is bounded by the file's established `:help` fence technique (see e.g.
/// `terminal_history_records_a_statement_that_fails_at_execution_and_recalls_it`): a bare `expect`
/// for the diagnostic alone cannot prove "no query was dispatched," since it only proves the
/// diagnostic eventually appears somewhere ahead in the stream, not that nothing else preceded or
/// followed it. Sending `:help` immediately after and checking the resulting fence span for any
/// result marker (`"kind":"rows"` for JSON, or the table's `Rows: ... | Elapsed: ` footer) closes
/// that gap for both formats a stray dispatch could have produced. The final `RETURN 1;` check
/// matches the complete, exact expected JSON payload (not a loose prefix) and is itself
/// fence-bounded to rule out a sequential duplicate, mirroring the combined AC1+AC2 test's
/// dispatch-then-fence idiom.
#[test]
fn terminal_invalid_format_selection_is_actionable_and_preserves_session_state() {
    let (authority, path) = temporary_database("invalid-format");
    let history_path = tmp("invalid-format-history");

    let mut command = Command::new(env!("CARGO_BIN_EXE_grax"));
    command.args(["open", path.to_str().unwrap()]);
    command.env("GRAX_HISTORY_FILE", &history_path);
    let mut session = spawn_grax_pty(command);

    session
        .expect("grax> ")
        .unwrap_or_else(|e| panic!("timed out waiting for the initial prompt: {e}"));

    // Any query result, in either format, that a stray dispatch could have produced.
    const ANY_RESULT_PAT: &str = r#""kind":"rows"|Rows: \d+ \| Elapsed: "#;
    const FENCE_PAT: &str = r":quit - exit the shell\r?\n";

    // Establish a non-default, non-table selection first, so a later silent fallback to `table`
    // is distinguishable from "the selection was preserved."
    session
        .send_line(":format json")
        .unwrap_or_else(|e| panic!("failed to send :format json: {e}"));
    session
        .expect("grax> ")
        .unwrap_or_else(|e| panic!("timed out waiting for the prompt after :format json: {e}"));

    // --- Missing argument ---
    const MISSING_ARG_PAT: &str =
        r"error: :format requires an argument: table, json, or ndjson\r?\n";
    session
        .send_line(":format")
        .unwrap_or_else(|e| panic!("failed to send bare :format: {e}"));
    session
        .expect(Regex(MISSING_ARG_PAT))
        .unwrap_or_else(|e| panic!("timed out waiting for the missing-argument diagnostic: {e}"));
    session
        .send_line(":help")
        .unwrap_or_else(|e| panic!("failed to send fence trigger after missing-argument: {e}"));
    let caps_fence_missing = session
        .expect(Regex(FENCE_PAT))
        .unwrap_or_else(|e| panic!("fence timed out after missing-argument attempt: {e}"));
    let dup_missing = Regex(ANY_RESULT_PAT)
        .check(caps_fence_missing.as_bytes(), true)
        .unwrap_or_else(|e| {
            panic!("result-marker fence-span check after missing-argument failed: {e}")
        });
    assert!(
        dup_missing.is_empty(),
        "a missing :format argument must dispatch no query, found {} result marker(s)",
        dup_missing.len()
    );

    // --- Unrecognized name ---
    const BAD_NAME_PAT: &str =
        r#"error: unknown format "xml" \(expected table, json, or ndjson\)\r?\n"#;
    settle_after_help_fence(&mut session);
    session
        .send_line(":format xml")
        .unwrap_or_else(|e| panic!("failed to send :format xml: {e}"));
    session
        .expect(Regex(BAD_NAME_PAT))
        .unwrap_or_else(|e| panic!("timed out waiting for the unrecognized-name diagnostic: {e}"));
    session
        .send_line(":help")
        .unwrap_or_else(|e| panic!("failed to send fence trigger after unrecognized-name: {e}"));
    let caps_fence_bad = session
        .expect(Regex(FENCE_PAT))
        .unwrap_or_else(|e| panic!("fence timed out after unrecognized-name attempt: {e}"));
    let dup_bad = Regex(ANY_RESULT_PAT)
        .check(caps_fence_bad.as_bytes(), true)
        .unwrap_or_else(|e| {
            panic!("result-marker fence-span check after unrecognized-name failed: {e}")
        });
    assert!(
        dup_bad.is_empty(),
        "an unrecognized :format name must dispatch no query, found {} result marker(s)",
        dup_bad.len()
    );

    // --- The preserved format still renders JSON, exactly once, with the exact expected payload
    // for `RETURN 1` -- a wrong fallback to `Table` would silently produce table output instead
    // and this exact pattern would never match. ---
    const JSON_RESULT_PAT: &str = r#"\{"format_version":3,"handle":null,"effective_deadline":null,"body":\{"kind":"rows","columns":\["expr"\],"rows":\[\[1\]\],"stats":\{"rows_returned":1\}\}\}"#;
    settle_after_help_fence(&mut session);
    session
        .send_line("RETURN 1;")
        .unwrap_or_else(|e| panic!("failed to send RETURN 1;: {e}"));
    let caps_json = session.expect(Regex(JSON_RESULT_PAT)).unwrap_or_else(|e| {
        panic!("timed out waiting for the preserved json format's exact rendering: {e}")
    });
    assert_eq!(
        caps_json.matches().count(),
        1,
        "expected RETURN 1; to dispatch exactly once in the preserved json format (saw {} simultaneous occurrence(s))",
        caps_json.matches().count()
    );
    session
        .send_line(":help")
        .unwrap_or_else(|e| panic!("failed to send fence trigger after RETURN 1;: {e}"));
    let caps_fence_json = session
        .expect(Regex(FENCE_PAT))
        .unwrap_or_else(|e| panic!("fence timed out after RETURN 1;: {e}"));
    let dup_json = Regex(JSON_RESULT_PAT)
        .check(caps_fence_json.as_bytes(), true)
        .unwrap_or_else(|e| panic!("JSON result fence-span check failed: {e}"));
    assert!(
        dup_json.is_empty(),
        "expected no sequential JSON result duplicate, found {} occurrence(s)",
        dup_json.len()
    );

    session
        .send_line(":quit")
        .unwrap_or_else(|e| panic!("failed to send :quit over the PTY: {e}"));
    session
        .expect(Eof)
        .unwrap_or_else(|e| panic!("timed out waiting for the grax process to exit: {e}"));

    let status = session
        .get_process()
        .wait()
        .unwrap_or_else(|e| panic!("failed to wait for the grax child process: {e}"));
    assert!(
        matches!(status, WaitStatus::Exited(_, 0)),
        "expected a clean exit(0) after two invalid :format attempts, got {status:?}"
    );

    drop(session);
    authority.checked_cleanup().unwrap();
    let _ = std::fs::remove_file(&history_path);
}

/// Phase 6 Slice 6, sub-slice 6c, Story 5 (AC5): mirrors `terminal_invalid_format_selection_is_
/// actionable_and_preserves_session_state`'s own structure -- a missing then an unrecognized
/// `:timing` argument each report the exact diagnostic, dispatch no statement (proven via the same
/// fence technique), and leave the previously-selected `:timing off` in effect for a later read.
#[test]
fn terminal_invalid_timing_selection_is_actionable_and_preserves_session_state() {
    let (authority, path) = temporary_database("invalid-timing");
    let history_path = tmp("invalid-timing-history");

    let mut command = Command::new(env!("CARGO_BIN_EXE_grax"));
    command.args(["open", path.to_str().unwrap()]);
    command.env("GRAX_HISTORY_FILE", &history_path);
    let mut session = spawn_grax_pty(command);

    session
        .expect("grax> ")
        .unwrap_or_else(|e| panic!("timed out waiting for the initial prompt: {e}"));

    const ANY_RESULT_PAT: &str = r#""kind":"rows"|Rows: \d+"#;
    const FENCE_PAT: &str = r":quit - exit the shell\r?\n";

    // Establish a non-default selection first, so a later silent fallback to `on` is
    // distinguishable from "the selection was preserved."
    session
        .send_line(":timing off")
        .unwrap_or_else(|e| panic!("failed to send :timing off: {e}"));
    session
        .expect("grax> ")
        .unwrap_or_else(|e| panic!("timed out waiting for the prompt after :timing off: {e}"));

    // --- Missing argument ---
    session
        .send_line(":timing")
        .unwrap_or_else(|e| panic!("failed to send bare :timing: {e}"));
    session
        .expect(Regex(
            r"error: :timing requires an argument: on or off\r?\n",
        ))
        .unwrap_or_else(|e| panic!("timed out waiting for the missing-argument diagnostic: {e}"));
    session
        .send_line(":help")
        .unwrap_or_else(|e| panic!("failed to send fence trigger after missing-argument: {e}"));
    let caps_fence_missing = session
        .expect(Regex(FENCE_PAT))
        .unwrap_or_else(|e| panic!("fence timed out after missing-argument attempt: {e}"));
    let dup_missing = Regex(ANY_RESULT_PAT)
        .check(caps_fence_missing.as_bytes(), true)
        .unwrap_or_else(|e| {
            panic!("result-marker fence-span check after missing-argument failed: {e}")
        });
    assert!(
        dup_missing.is_empty(),
        "a missing :timing argument must dispatch no query, found {} result marker(s)",
        dup_missing.len()
    );

    // --- Unrecognized value ---
    settle_after_help_fence(&mut session);
    session
        .send_line(":timing bogus")
        .unwrap_or_else(|e| panic!("failed to send :timing bogus: {e}"));
    session
        .expect(Regex(
            r#"error: unknown timing selection "bogus" \(expected on or off\)\r?\n"#,
        ))
        .unwrap_or_else(|e| panic!("timed out waiting for the unrecognized-value diagnostic: {e}"));
    session
        .send_line(":help")
        .unwrap_or_else(|e| panic!("failed to send fence trigger after unrecognized-value: {e}"));
    let caps_fence_bad = session
        .expect(Regex(FENCE_PAT))
        .unwrap_or_else(|e| panic!("fence timed out after unrecognized-value attempt: {e}"));
    let dup_bad = Regex(ANY_RESULT_PAT)
        .check(caps_fence_bad.as_bytes(), true)
        .unwrap_or_else(|e| {
            panic!("result-marker fence-span check after unrecognized-value failed: {e}")
        });
    assert!(
        dup_bad.is_empty(),
        "an unrecognized :timing value must dispatch no query, found {} result marker(s)",
        dup_bad.len()
    );

    // --- The preserved timing-off selection still suppresses Elapsed for RETURN 1 ---
    session
        .send_line("RETURN 1;")
        .unwrap_or_else(|e| panic!("failed to send RETURN 1;: {e}"));
    // First anchor on the row content itself (a pattern only THIS dispatch can produce) to skip
    // past any leftover buffered text from the earlier `:help` fence triggers -- including their
    // own trailing "grax> " prompts, which a bare `.expect("grax> ")` here would otherwise match
    // instead of the fresh one following this statement's own rendering.
    session
        .expect(Regex(r"expr\r?\n1\r?\n"))
        .unwrap_or_else(|e| panic!("timed out waiting for RETURN 1;'s own row content: {e}"));
    let captured = session
        .expect("grax> ")
        .unwrap_or_else(|e| panic!("timed out waiting for the prompt after RETURN 1;: {e}"));
    let footer = String::from_utf8_lossy(captured.before());
    assert!(
        footer.contains("Rows: 1") && !footer.contains("Elapsed"),
        "expected the preserved :timing off to still suppress Elapsed, got: {footer:?}"
    );

    session
        .send_line(":quit")
        .unwrap_or_else(|e| panic!("failed to send :quit over the PTY: {e}"));
    session
        .expect(Eof)
        .unwrap_or_else(|e| panic!("timed out waiting for the grax process to exit: {e}"));

    let status = session
        .get_process()
        .wait()
        .unwrap_or_else(|e| panic!("failed to wait for the grax child process: {e}"));
    assert!(
        matches!(status, WaitStatus::Exited(_, 0)),
        "expected a clean exit(0) after two invalid :timing attempts, got {status:?}"
    );

    drop(session);
    authority.checked_cleanup().unwrap();
    let _ = std::fs::remove_file(&history_path);
}

/// Sub-slice 3c (AC-d): a real Ctrl-C during a statement reached through `:source` is silent
/// (the existing `WorkerOutcome::CancellationWon` behavior, unchanged) and the source invocation
/// itself unwinds cleanly back to the interactive prompt -- not a hang, not a crash, not a stray
/// diagnostic. Reuses the exact landmark/long-read technique
/// `terminal_sigint_cancels_running_read_and_shell_recovers` already established, with the two
/// statements placed in a sourced file instead of typed directly, to prove the cancellation
/// machinery composes correctly through one additional `:source` layer.
#[test]
fn terminal_sigint_cancels_a_sourced_statement_and_source_unwinds_cleanly() {
    let (authority, path) = temporary_fanout_database("sigint-source-cancel-db");
    let history_path = tmp("sigint-source-cancel-history");
    let script_path = tmp("sigint-source-cancel-script");
    std::fs::write(
        &script_path,
        "RETURN 1;\nMATCH (a:F)-[:R]->(b:F)-[:R]->(c:F)-[:R]->(d:F) RETURN d.id;\n",
    )
    .unwrap();

    let mut command = Command::new(env!("CARGO_BIN_EXE_grax"));
    command.args(["open", path.to_str().unwrap()]);
    command.env("GRAX_HISTORY_FILE", &history_path);
    let mut session = spawn_grax_pty(command);

    session
        .expect("grax> ")
        .unwrap_or_else(|e| panic!("timed out waiting for the initial prompt: {e}"));

    // Matched through the landmark statement's own footer, exactly as the interactive-line
    // version does, so the cancellation span captured below starts after it.
    const LANDMARK: &str = r"expr\r?\n1\r?\n\r?\nRows: 1 \| Elapsed: ";

    session
        .send_line(format!(":source {}", script_path.to_str().unwrap()))
        .unwrap_or_else(|e| panic!("failed to send :source: {e}"));
    session
        .expect(Regex(LANDMARK))
        .unwrap_or_else(|e| panic!("timed out waiting for the sourced landmark's result: {e}"));

    // Past readline, cooked mode, the handler installed: this byte is a real SIGINT, landing
    // while the sourced file's second statement is running inside source_file's own loop.
    session
        .send("\x03")
        .unwrap_or_else(|e| panic!("failed to send Ctrl-C during the sourced long read: {e}"));

    // CancellationWon: the shell prints no error diagnostic, source_file's loop ends (no more
    // physical lines), finalize() is Clean, and control returns to the interactive prompt.
    let caps_prompt = session.expect(Regex(r"grax> ")).unwrap_or_else(|e| {
        panic!(
            "timed out waiting for the recovery prompt after Ctrl-C on the sourced long read: {e}"
        )
    });
    let intervening = String::from_utf8_lossy(caps_prompt.as_bytes());
    assert!(
        !intervening.contains("Rows: "),
        "the cancelled sourced read must render no result table or footer, got: {intervening:?}"
    );
    assert!(
        !intervening.contains("error:"),
        "the cancelled sourced read must produce no error diagnostic, got: {intervening:?}"
    );

    assert!(
        intervening.contains("cancelled") && !intervening.contains("was not run"),
        "nothing was left to run, got: {intervening:?}"
    );

    // The shell is still usable after the source invocation unwound.
    session
        .send_line("RETURN 2;")
        .unwrap_or_else(|e| panic!("failed to send the recovery statement: {e}"));
    session
        .expect(Regex(r"expr\r?\n2\r?\n"))
        .unwrap_or_else(|e| panic!("timed out waiting for the recovery statement's result: {e}"));

    session
        .send_line(":quit")
        .unwrap_or_else(|e| panic!("failed to send :quit: {e}"));
    session.expect(Eof).unwrap_or_else(|e| {
        panic!("timed out waiting for exit after the cancelled sourced read: {e}")
    });

    let status = session
        .get_process()
        .wait()
        .unwrap_or_else(|e| panic!("failed to wait for the grax child process: {e}"));
    assert!(
        matches!(status, WaitStatus::Exited(_, 0)),
        "expected a clean exit(0) after a cancelled sourced statement, got {status:?}"
    );

    drop(session);
    authority.checked_cleanup().unwrap();
    let _ = std::fs::remove_file(&history_path);
    let _ = std::fs::remove_file(&script_path);
}

/// Ctrl-C during `:source` stops the script: the rest of the line, of the file, and of every file
/// that sourced it is left unrun.
#[test]
fn terminal_sigint_during_source_runs_nothing_more_of_the_script() {
    let (authority, path) = temporary_fanout_database("sigint-source-stop-db");
    let history_path = tmp("sigint-source-stop-history");
    let outer_path = tmp("sigint-source-stop-outer");
    let inner_path = tmp("sigint-source-stop-inner");
    std::fs::write(
        &inner_path,
        "RETURN 1; MATCH (a:F)-[:R]->(b:F)-[:R]->(c:F)-[:R]->(d:F) RETURN d.id; CREATE (:Mark);\n\
         CREATE (:Mark);\n",
    )
    .unwrap();
    std::fs::write(
        &outer_path,
        format!(
            ":source {}\nCREATE (:Mark);\n",
            inner_path.to_str().unwrap()
        ),
    )
    .unwrap();

    let mut command = Command::new(env!("CARGO_BIN_EXE_grax"));
    command.args(["open", path.to_str().unwrap()]);
    command.env("GRAX_HISTORY_FILE", &history_path);
    let mut session = spawn_grax_pty(command);
    session
        .expect("grax> ")
        .unwrap_or_else(|e| panic!("timed out waiting for the initial prompt: {e}"));
    session
        .send_line(format!(":source {}", outer_path.to_str().unwrap()))
        .unwrap_or_else(|e| panic!("failed to send :source: {e}"));
    session
        .expect(Regex(r"expr\r?\n1\r?\n\r?\nRows: 1 \| Elapsed: "))
        .unwrap_or_else(|e| panic!("timed out waiting for the sourced landmark's result: {e}"));
    session
        .send("\x03")
        .unwrap_or_else(|e| panic!("failed to send Ctrl-C during the sourced read: {e}"));
    let stopped = session
        .expect("grax> ")
        .unwrap_or_else(|e| panic!("timed out waiting for the prompt after Ctrl-C: {e}"));
    let stopped = String::from_utf8_lossy(stopped.before()).into_owned();

    session
        .send_line("MATCH (m:Mark) RETURN count(*) AS marks;")
        .unwrap_or_else(|e| panic!("failed to send the count: {e}"));
    session
        .expect(Regex(r"marks\r?\n0\r?\n"))
        .unwrap_or_else(|e| panic!("the script went on writing after Ctrl-C: {e}"));
    assert!(
        stopped.contains("cancelled: the rest of :source") && stopped.contains("was not run"),
        "expected the shell to say what it did not run, got: {stopped:?}"
    );

    session
        .send_line(":quit")
        .unwrap_or_else(|e| panic!("failed to send :quit: {e}"));
    session
        .expect(Eof)
        .unwrap_or_else(|e| panic!("timed out waiting for exit: {e}"));

    drop(session);
    authority.checked_cleanup().unwrap();
    for file in [&history_path, &outer_path, &inner_path] {
        let _ = std::fs::remove_file(file);
    }
}

/// A script sourced in a terminal stops at a `:begin` that starts no transaction, like a piped one:
/// nobody reads the refusal before the next statement of the file runs. The session carries on.
#[test]
fn terminal_source_stops_at_a_begin_that_starts_no_transaction() {
    let (authority, path) = temporary_database("source-refused-begin");
    let history_path = tmp("source-refused-begin-history");
    let outer_path = tmp("source-refused-begin-outer");
    let inner_path = tmp("source-refused-begin-inner");
    std::fs::write(
        &outer_path,
        format!(
            ":source {}\nCREATE (:Mark);\n",
            inner_path.to_str().unwrap()
        ),
    )
    .unwrap();

    let mut command = Command::new(env!("CARGO_BIN_EXE_grax"));
    command.args(["open", path.to_str().unwrap()]);
    command.env("GRAX_HISTORY_FILE", &history_path);
    let mut session = spawn_grax_pty(command);
    session
        .expect("grax> ")
        .unwrap_or_else(|e| panic!("timed out waiting for the initial prompt: {e}"));

    for script in [
        ":BEGIN\nCREATE (:Mark);\n",
        ":begin; CREATE (:Mark);\nCREATE (:Mark);\n",
        "CREATE (:Mark)\n:begin\nRETURN 1;\nCREATE (:Mark);\n",
        ":beign\nCREATE (:Mark);\n",
    ] {
        std::fs::write(&inner_path, script).unwrap();
        session
            .send_line(format!(":source {}", outer_path.to_str().unwrap()))
            .unwrap_or_else(|e| panic!("failed to send :source: {e}"));
        session
            .expect("was not run")
            .unwrap_or_else(|e| panic!("{script:?}: the script was not stopped: {e}"));
        session
            .expect("grax> ")
            .unwrap_or_else(|e| panic!("{script:?}: no prompt after the script: {e}"));
        session
            .send_line("MATCH (m:Mark) RETURN count(*) AS marks;")
            .unwrap_or_else(|e| panic!("failed to send the count: {e}"));
        session
            .expect(Regex(r"marks\r?\n0\r?\n"))
            .unwrap_or_else(|e| panic!("{script:?}: the script went on writing: {e}"));
    }

    session
        .send_line(":quit")
        .unwrap_or_else(|e| panic!("failed to send :quit: {e}"));
    session
        .expect(Eof)
        .unwrap_or_else(|e| panic!("timed out waiting for exit: {e}"));
    drop(session);
    authority.checked_cleanup().unwrap();
    for file in [&history_path, &outer_path, &inner_path] {
        let _ = std::fs::remove_file(file);
    }
}

/// A script stopped inside a transaction leaves it open at the prompt, and says so.
#[test]
fn terminal_source_stopped_in_a_transaction_says_it_is_still_open() {
    let (authority, path) = temporary_database("source-stopped-open-txn");
    let history_path = tmp("source-stopped-open-txn-history");
    let script_path = tmp("source-stopped-open-txn-script");
    std::fs::write(&script_path, ":begin\n:begin\nRETURN 1;\n").unwrap();

    let mut command = Command::new(env!("CARGO_BIN_EXE_grax"));
    command.args(["open", path.to_str().unwrap()]);
    command.env("GRAX_HISTORY_FILE", &history_path);
    let mut session = spawn_grax_pty(command);
    session
        .expect("grax> ")
        .unwrap_or_else(|e| panic!("timed out waiting for the initial prompt: {e}"));
    session
        .send_line(format!(":source {}", script_path.to_str().unwrap()))
        .unwrap_or_else(|e| panic!("failed to send :source: {e}"));
    let stopped = session
        .expect("grax> ")
        .unwrap_or_else(|e| panic!("no prompt after the script: {e}"));
    let stopped = String::from_utf8_lossy(stopped.before()).into_owned();
    assert!(
        stopped.contains("the transaction is still open"),
        "{stopped:?}"
    );

    session
        .send_line(":quit")
        .unwrap_or_else(|e| panic!("failed to send :quit: {e}"));
    session
        .expect(Eof)
        .unwrap_or_else(|e| panic!("timed out waiting for exit: {e}"));
    drop(session);
    authority.checked_cleanup().unwrap();
    for file in [&history_path, &script_path] {
        let _ = std::fs::remove_file(file);
    }
}

/// Ctrl-C while a sourced script is switching databases still stops it.
#[test]
fn terminal_sigint_during_a_switch_stops_the_script() {
    let (first_authority, first) = temporary_database("sigint-switch-first");
    let (second_authority, second) = temporary_database("sigint-switch-second");
    let history_path = tmp("sigint-switch-history");
    let script_path = tmp("sigint-switch-script");
    let switches = format!(
        ":open {}\n:open {}\n",
        second.to_str().unwrap(),
        first.to_str().unwrap()
    )
    .repeat(60);
    std::fs::write(
        &script_path,
        format!("RETURN 1;\n{switches}CREATE (:Mark);\n"),
    )
    .unwrap();

    let mut command = Command::new(env!("CARGO_BIN_EXE_grax"));
    command.args(["open", first.to_str().unwrap()]);
    command.env("GRAX_HISTORY_FILE", &history_path);
    let mut session = spawn_grax_pty(command);
    session
        .expect("grax> ")
        .unwrap_or_else(|e| panic!("timed out waiting for the initial prompt: {e}"));
    session
        .send_line(format!(":source {}", script_path.to_str().unwrap()))
        .unwrap_or_else(|e| panic!("failed to send :source: {e}"));
    session
        .expect(Regex(r"expr\r?\n1\r?\n\r?\nRows: 1 \| Elapsed: "))
        .unwrap_or_else(|e| panic!("timed out waiting for the sourced landmark's result: {e}"));
    session
        .send("\x03")
        .unwrap_or_else(|e| panic!("failed to send Ctrl-C during the switches: {e}"));
    let stopped = session
        .expect("grax> ")
        .unwrap_or_else(|e| panic!("timed out waiting for the prompt after Ctrl-C: {e}"));
    let stopped = String::from_utf8_lossy(stopped.before()).into_owned();

    session
        .send_line(format!(":open {}", first.to_str().unwrap()))
        .unwrap_or_else(|e| panic!("failed to send :open: {e}"));
    session
        .expect("grax> ")
        .unwrap_or_else(|e| panic!("timed out waiting for the prompt after :open: {e}"));
    session
        .send_line("MATCH (m:Mark) RETURN count(*) AS marks;")
        .unwrap_or_else(|e| panic!("failed to send the count: {e}"));
    session
        .expect(Regex(r"marks\r?\n0\r?\n"))
        .unwrap_or_else(|e| panic!("the script went on writing after Ctrl-C: {e}"));
    assert!(stopped.contains("was not run"), "{stopped:?}");

    session
        .send_line(":quit")
        .unwrap_or_else(|e| panic!("failed to send :quit: {e}"));
    session
        .expect(Eof)
        .unwrap_or_else(|e| panic!("timed out waiting for exit: {e}"));
    drop(session);
    first_authority.checked_cleanup().unwrap();
    second_authority.checked_cleanup().unwrap();
    for file in [&history_path, &script_path] {
        let _ = std::fs::remove_file(file);
    }
}

/// Sub-slice 3d Story 2 (Round-1 review regression fix): a terminal session sources a file whose
/// FIRST statement recoverably fails and whose SECOND line is `:quit` -- both inside the sourced
/// file itself, so `:quit` dispatches from *within* `source_file`'s own loop, not as a separate
/// top-level line. This is the exact code path the original single-`ExitCode`
/// `LineOutcome::CleanQuit(ExitCode)`/`Exit(ExitCode)` design (collapsed into one opaque
/// `Leave(LeaveReason, ExitCode, RecoverableFailure)` shape by this same commit, Phase 6 Slice 5,
/// sub-slice 5d, Story 3b) got wrong: `source_file` folded its own accumulated failure directly into
/// the propagated clean quit's `ExitCode` right here, which `run_terminal_shell` then returned raw,
/// making an interactive session that sources a fail-then-`:quit` file exit non-zero for the first
/// time -- a real regression against this story's own invariant that the terminal reader's
/// exit status never depends on earlier per-statement failures. (An earlier version of this test sent
/// `:quit` as a separate top-level line *after* `:source` returned, which does not exercise this path
/// at all -- caught in Round-2 review -- since a top-level `:quit`'s own clean-quit outcome is never
/// touched by `source_file`.) The
/// corrected design carries the failure signal in a second, separately-discardable
/// `RecoverableFailure` field instead of ever folding it into the `ExitCode` inside `source_file`
/// itself -- only `run_plain_target` and `run_command_target` (Phase 6 Slice 5, sub-slice 5d, Stories
/// 1-2a's own per-target executors) ever call `fold_into`; see `piped_source_fail_then_quit_still_fails`
/// in `local_open_dispatch.rs` for the same script under the plain reader, which must exit non-zero
/// for the opposite reason.
#[test]
fn terminal_source_failure_does_not_affect_the_terminal_exit_status() {
    let (authority, path) = temporary_database("source-failure-terminal-exit");

    let script_path = tmp("source-failure-terminal-exit-script");
    std::fs::write(&script_path, "RETURN $missing;\n:quit\n").unwrap();

    let mut command = Command::new(env!("CARGO_BIN_EXE_grax"));
    command.args(["open", path.to_str().unwrap()]);
    let mut session = spawn_grax_pty(command);

    session
        .expect("grax> ")
        .unwrap_or_else(|e| panic!("timed out waiting for the initial prompt: {e}"));

    session
        .send_line(format!(":source {}", script_path.to_str().unwrap()))
        .unwrap_or_else(|e| panic!("failed to send :source: {e}"));
    session
        .expect(Regex(r"unknown parameter \$missing"))
        .unwrap_or_else(|e| {
            panic!("timed out waiting for the sourced statement's failure diagnostic: {e}")
        });
    // The sourced file's own `:quit` ends the whole session -- no separate top-level `:quit` is
    // sent; sending one would test a different, unrelated top-level `CleanQuit` instead of the one
    // `source_file` itself propagates.
    session
        .expect(Eof)
        .unwrap_or_else(|e| panic!("timed out waiting for exit after the sourced failure: {e}"));

    let status = session
        .get_process()
        .wait()
        .unwrap_or_else(|e| panic!("failed to wait for the grax child process: {e}"));
    assert!(
        matches!(status, WaitStatus::Exited(_, 0)),
        "expected exit(0) after the sourced file's own :quit despite the earlier sourced failure \
         -- the terminal \
         reader's exit status must never reflect it, got {status:?}"
    );

    drop(session);
    authority.checked_cleanup().unwrap();
    let _ = std::fs::remove_file(&script_path);
}

/// A minimal, single-accept loopback HTTP/1.1 server, so a real remote session can be driven end to
/// end from this PTY test without a real `grax-server` instance -- duplicated (not shared) from
/// `crates/grax-cli/tests/local_open_dispatch.rs`'s own identically-purposed
/// `start_single_read_loopback_server`, per the same duplication precedent Story 7 already
/// established: `remote_backend.rs`'s own version is `#[cfg(test)]`-private to its own module, and
/// `local_open_dispatch.rs`'s is a separate compilation unit, so neither is reachable from here
/// (Phase 6 Slice 5, sub-slice 5b, Story 16).
fn start_single_read_loopback_server(
    response: &grax_wire::WireResponse,
) -> (String, std::thread::JoinHandle<()>) {
    use std::io::{BufRead as _, Read as _, Write as _};

    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind loopback listener");
    let addr = listener.local_addr().expect("read loopback local addr");
    let body = serde_json::to_vec(response).expect("encode response");
    let handle = std::thread::spawn(move || {
        let Ok((mut stream, _)) = listener.accept() else {
            return;
        };
        let mut reader = std::io::BufReader::new(&mut stream);
        let mut request_line = String::new();
        let _ = reader.read_line(&mut request_line);
        let mut content_length = 0usize;
        loop {
            let mut line = String::new();
            if reader.read_line(&mut line).is_err()
                || line.trim_end_matches(['\r', '\n']).is_empty()
            {
                break;
            }
            if let Some((name, value)) = line.trim_end_matches(['\r', '\n']).split_once(':') {
                if name.eq_ignore_ascii_case("content-length") {
                    content_length = value.trim().parse().unwrap_or(0);
                }
            }
        }
        let mut request_body = vec![0u8; content_length];
        let _ = reader.read_exact(&mut request_body);
        let _ = write!(
            stream,
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\
             Connection: close\r\n\r\n",
            body.len()
        );
        let _ = stream.write_all(&body);
        let _ = stream.flush();
    });
    (format!("http://{addr}"), handle)
}

/// Phase 6 Slice 5, sub-slice 5b, Story 16 (AC1): a real PTY `grax connect` session runs a successful
/// remote read, renders its result, returns to a fresh prompt, then quits cleanly -- the interactive
/// counterpart to `-c` (Story 6), piped input (Cluster 4), and `:source` (Story 15). No production
/// change: `run_terminal_shell` dispatches through the exact same backend-agnostic `dispatch_line`
/// every other input mode already uses.
#[test]
fn terminal_remote_connect_session_renders_a_read_and_returns_to_prompt() {
    let response = grax_wire::WireResponse {
        handle: None,
        effective_deadline: None,
        format_version: grax_wire::WireVersion::CURRENT,
        body: grax_wire::WireResponseBody::Rows {
            columns: vec!["n".to_string()],
            rows: vec![vec![grax_wire::WireCell::Int(1)]],
            stats: grax_wire::WireStats { rows_returned: 1 },
        },
    };
    let (url, handle) = start_single_read_loopback_server(&response);
    let history_path = tmp("remote-pty-history");

    let mut command = Command::new(env!("CARGO_BIN_EXE_grax"));
    command.args(["connect", &url]);
    command.env("GRAX_HISTORY_FILE", &history_path);
    let mut session = spawn_grax_pty(command);

    session
        .expect("grax> ")
        .unwrap_or_else(|e| panic!("timed out waiting for the initial prompt: {e}"));

    session
        .send_line("RETURN 1;")
        .unwrap_or_else(|e| panic!("failed to send the query over the PTY: {e}"));

    // `\r?\n`: rustyline's raw mode leaves `ONLCR` enabled, so an outgoing `\n` arrives as `\r\n`.
    session
        .expect(Regex("n\r?\n1\r?\n"))
        .unwrap_or_else(|e| panic!("timed out waiting for the rendered remote result: {e}"));

    // The prompt must reappear -- proving the shell returned to idle after the one statement, ready
    // for another, rather than hanging or exiting early.
    session
        .expect("grax> ")
        .unwrap_or_else(|e| panic!("timed out waiting for the prompt to reappear: {e}"));

    session
        .send_line(":quit")
        .unwrap_or_else(|e| panic!("failed to send :quit over the PTY: {e}"));
    session
        .expect(Eof)
        .unwrap_or_else(|e| panic!("timed out waiting for the grax process to exit: {e}"));

    let status = session
        .get_process()
        .wait()
        .unwrap_or_else(|e| panic!("failed to wait for the grax child process: {e}"));
    assert!(
        matches!(status, WaitStatus::Exited(_, 0)),
        "expected a clean exit(0), got {status:?}"
    );

    drop(session);
    handle
        .join()
        .expect("loopback server thread must not panic");
    let _ = std::fs::remove_file(&history_path);
}

/// Read one complete HTTP/1.1 request (the request line, headers, and a `Content-Length`-sized body)
/// off `stream` and discard it -- shared by every fixture in this cluster, mirroring
/// `start_single_read_loopback_server`'s own parsing exactly.
/// Reads exactly one full HTTP/1.1 request (request line, headers, and a `Content-Length`-sized
/// body) from `stream`, or panics -- callers on the fixture thread rely on this to fail loudly rather
/// than silently signal "request received" after a truncated, premature-EOF, or malformed read, which
/// would let a test falsely believe a complete request had genuinely been dispatched. Every
/// `read_line` call requires a genuine, nonzero-byte, newline-terminated line (a `read_line` that
/// returns `Ok(0)` is a premature EOF, not a valid empty line, and is rejected); a `Content-Length`
/// header must actually be present and parse as a valid, non-negative integer -- a request with no
/// such header, or an unparseable value, is a malformed request, not "zero-length body."
fn drain_one_http_request(stream: &mut std::net::TcpStream) {
    use std::io::Read as _;

    fn read_nonempty_line(reader: &mut impl std::io::BufRead) -> String {
        let mut line = String::new();
        let bytes_read = reader
            .read_line(&mut line)
            .expect("read a request/header line");
        assert!(
            bytes_read > 0,
            "the client closed the connection before sending a complete request"
        );
        line
    }

    let mut reader = std::io::BufReader::new(&mut *stream);
    let _request_line = read_nonempty_line(&mut reader);
    let mut content_length: Option<usize> = None;
    loop {
        let line = read_nonempty_line(&mut reader);
        if line.trim_end_matches(['\r', '\n']).is_empty() {
            break;
        }
        if let Some((name, value)) = line.trim_end_matches(['\r', '\n']).split_once(':') {
            if name.eq_ignore_ascii_case("content-length") {
                content_length = Some(
                    value
                        .trim()
                        .parse()
                        .expect("the request's Content-Length header must be a valid integer"),
                );
            }
        }
    }
    let content_length = content_length
        .expect("the request must carry a Content-Length header for this fixture's body read");
    let mut request_body = vec![0u8; content_length];
    reader
        .read_exact(&mut request_body)
        .expect("read the full request body");
}

/// Block on a single-byte read of `stream` until it observes a clean EOF (`Ok(0)`) -- exactly what a
/// real `shutdown(Both)` on the peer's cloned socket produces, and exactly the criterion the
/// codebase's own established proof of this effect uses for the server-side peer's own read (the
/// `server_side.read(&mut probe)` check in
/// `cancel_after_attach_shuts_down_the_clone_and_the_peer_observes_closure`,
/// `crates/grax-cli/src/remote_backend.rs`): retry on `Interrupted` alone for portability, but treat
/// any other error as a genuine failure rather than silently accepting it as if it were the proof.
/// Shared by every fixture in this cluster.
fn block_until_peer_closes(stream: &mut std::net::TcpStream) {
    use std::io::Read as _;

    let mut probe = [0u8; 1];
    loop {
        match stream.read(&mut probe) {
            Ok(0) => break,
            Ok(_) => continue,
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(error) => panic!("expected a clean EOF from the cancelled client, got {error:?}"),
        }
    }
}

/// Empirically required (Phase 6 Slice 5, sub-slice 5e, Cluster A) after a `send`/`send_line` call
/// whose next synchronization point is a plain channel receive rather than another `session.expect(...)`
/// call. Every other test in this file always calls `expect()` immediately after a send, to await a
/// specific PTY result; this cluster's own tests are the first to need to wait on something else (a
/// fixture-side channel) first, with no PTY text to match yet. Verified directly (0/8 failures across
/// two independent code paths without this call, all timing out at the full `EXPECT_TIMEOUT` waiting on
/// the channel with `listener.accept()` never observed to fire at all; 5/5 successes with it, both in
/// this cluster's own Story 6 test and standalone) that some `expect()` call must run before the sent
/// bytes are genuinely delivered onward from this process to the child. Uses several short, bounded
/// timeouts (never touching `EXPECT_TIMEOUT` itself) and a permissive pattern that is expected to time
/// out most or all of the five attempts -- the loop's own side effect of repeatedly attempting a read is
/// what matters, not any one attempt's own success.
/// Proves `readline_edit`'s own blocking read loop is genuinely consuming input AT THIS INSTANT --
/// not merely that some EARLIER, already-flushed output (a prompt) implies it should be. Diagnosed
/// after two independent, real reproductions under genuine full-workspace contention
/// (`terminal_sigint_cancels_a_running_embedded_statement_after_a_switch_and_no_second_handler_is_
/// installed` and `terminal_cancellation_leaves_switching_and_shutdown_request_quiescent`, both
/// timing out waiting for a TRIVIAL statement's result -- sub-millisecond real work -- right after a
/// target switch, even in the test that already consumed the post-switch prompt before sending).
///
/// A printed prompt is necessary but not provably SUFFICIENT: it proves raw mode was entered and
/// `readline_edit` was about to block on read() at the moment the prompt bytes were WRITTEN, but
/// under enough scheduling delay between that write and the test's own next write, there is no
/// guarantee the read() call has actually happened by the time this test sends the next statement.
///
/// The two real reproductions that motivated this helper were NOT, in the end, scheduling delay
/// between the prompt write and the child's `read()`. Both were the 80-column prompt-repaint
/// ambiguity described on [`PTY_COLUMNS`]: the caller's own `expect(Regex(r"grax> "))` matched a
/// mid-echo repaint of a WRAPPING `:open` line, so this helper's probe was sent while the child was
/// still consuming that line, and was then swallowed by the dropped per-`readline`
/// `BufReader<TtyIn>` -- making the probe's echo unarrivable and this helper's own `expect` a
/// guaranteed `EXPECT_TIMEOUT` burn rather than a diagnosis. With the PTY fixed wide that
/// ambiguity is gone at the source, and this helper is once again what its name says: a positive
/// liveness proof, not a mitigation for a mismatched prompt.
///
/// Rustyline disables the kernel's own line-discipline ECHO in raw mode
/// (`unix.rs`'s `enable_raw_mode`, `c_lflag &= !(ECHO | ICANON | ...)`) and performs its OWN
/// character-at-a-time rendering instead: `edit_insert` calls `write_and_flush` for each character
/// as it is read, from INSIDE the same blocking read call. So if a probe character sent here is
/// echoed back over the PTY, that is direct, un-inferred proof the read loop consumed it at this
/// instant -- the strongest liveness signal available without a `cfg(test)` production hook, which
/// this file's own established convention avoids wherever a black-box proof exists instead.
///
/// Sends four printable, harmless characters (plain alphanumerics: never a rustyline keybinding,
/// so they are always literal inserts, never interpreted as a command), waits for them to echo back
/// verbatim, then erases them with four backspaces before returning -- leaving the input line exactly
/// as it was, so the caller's own subsequent `send_line` starts clean. No attempt is made to confirm
/// the ERASE itself completed: by the time the probe's OWN echo was observed, the read loop was
/// proven live and mid-line, and nothing between here and the caller's next `send_line` reopens a
/// readline-boundary race (the next boundary is the one AFTER the caller's own statement returns).
fn confirm_readline_is_reading(session: &mut OsSession) {
    support_pty::confirm_readline_is_reading(session)
}

/// Drain the remainder of a `:help` fence, THROUGH the prompt that follows it, so the buffer is
/// empty before the caller sends anything else.
///
/// `FENCE_PAT` (`":quit - exit the shell"`) is NOT the last line of `write_help`'s output, contrary
/// to what an earlier comment in `terminal_history_recalls_single_line_then_multi_line_statements_in_
/// one_session` claimed: `HELP_TEXT` is 17 lines and `:quit` is line 2 of them, so a fence `expect`
/// returns with fifteen further help lines AND the trailing `grax> ` still buffered (verified by
/// capturing the bytes directly, and against `HELP_TEXT` itself).
///
/// That leftover prompt is what made the multi-line phase's own "presence gate" vacuous. `PROMPT` is
/// one string, so a continuation prompt is byte-identical to a fresh one; `expect("grax> ")` after
/// sending the first physical line matched the ALREADY-BUFFERED post-help prompt instantly instead
/// of waiting for the continuation prompt, and the second physical line was then sent with no
/// synchronization at all. If the child was still consuming the first line, that second line got
/// slurped into the same per-`readline` `BufReader<TtyIn>` (see [`PTY_COLUMNS`]) and dropped with the
/// reader when `readline` returned -- so the statement never completed and the test burned its whole
/// `EXPECT_TIMEOUT`. This is the defect behind the "repeatedly exhausted the full 90s" behaviour that
/// `.config/nextest.toml` attributes to scheduling; capping parallelism only made it rarer.
///
/// Consuming through the prompt also makes the recall phases' own `ESC [ A` keypresses safe, which
/// had the identical hazard for the identical reason.
fn settle_after_help_fence(session: &mut OsSession) {
    support_pty::settle_after_help_fence(session)
}

fn pump_pty_to_flush_pending_send(session: &mut OsSession) {
    session.set_expect_timeout(Some(Duration::from_secs(2)));
    for _ in 0..5 {
        if session.expect(Regex(r".+")).is_err() {
            break;
        }
    }
    session.set_expect_timeout(Some(EXPECT_TIMEOUT));
}

/// Unblocks a stalling fixture's own trailing audit accept -- either
/// `start_stall_then_serve_loopback_server`'s or `start_stall_then_audit_loopback_server`'s; the
/// sentinel bytes and the read are identical for both, so one helper serves both variants. See each
/// fixture's own doc comment for what its audit accept establishes.
///
/// Callers must only invoke this AFTER confirming, via the real grax child process's own exit status,
/// that it can never open another connection -- this connection is what releases the fixture's audit
/// accept, bounding the window over which it watches for an unexpected connection (see
/// `start_stall_then_serve_loopback_server`'s own "Evidence boundary" note for exactly what that
/// observation does and does not establish).
fn send_audit_sentinel(url: &str) {
    use std::io::Write as _;

    let addr = url
        .strip_prefix("http://")
        .expect("fixture url must be an http:// loopback address");
    let mut sentinel =
        std::net::TcpStream::connect(addr).expect("connect the audit sentinel to the fixture");
    sentinel
        .write_all(AUDIT_SENTINEL)
        .expect("write the audit sentinel marker");
    sentinel.flush().expect("flush the audit sentinel marker");
}

/// A loopback HTTP/1.1 server for `stall_cycles` stalled-then-abandoned remote statements followed by
/// one normally-served final statement (Phase 6 Slice 5, sub-slice 5e, Cluster A Stories 6-7 and
/// Story 8). Each of its first `stall_cycles` accepted connections reads the full request, signals
/// `received` the instant the complete body has been read (which proves `mark_dispatched()` already
/// succeeded, since it is claimed before any request byte is written at all -- NOT because the peer
/// could not have seen bytes while the client was still inside its own write call, which it can),
/// then
/// never writes a response of its own accord -- it blocks until the client-side cancellation the
/// calling test triggers closes the connection, decrements `active_connections`, THEN signals
/// `closed` (this order is load-bearing: it guarantees a test that has just observed the `closed`
/// signal can immediately sample `active_connections` and deterministically see it already at zero,
/// never a race against the decrement), directly proving "the server observed closure" via the same
/// socket-level effect production cancellation already relies on, rather than an inferred
/// approximation of it. Its FINAL accepted connection is an ordinary, immediate `200 OK` reply with
/// `final_response`'s own encoding -- proving a later statement still works over the SAME remote
/// target after every earlier one was abandoned. `accepted_count` increments on every EXPLICIT
/// `accept()` call for a stall or final connection (never for the trailing audit/sentinel
/// connection below) and is never decremented. Immediately after the final connection is accepted,
/// THIS (already-running) thread performs one more BLOCKING `accept()` of its own: an "audit
/// accept", which can only unblock when the caller connects its own deliberate sentinel (see
/// `AUDIT_SENTINEL` below) after confirming, via the real child process's own exit status, that the
/// client can never open another connection. `last`'s own response is written on a SEPARATELY
/// spawned thread so that this one can reach its audit `accept()` without first completing that
/// I/O. The accepted connection is checked against `AUDIT_SENTINEL`: a match means the first
/// connection accepted here is already the caller's own sentinel and the fixture returns cleanly;
/// anything else -- a stray connection accepted instead -- panics loudly immediately (this accepts
/// only once, so a stray connection arriving before the sentinel is caught directly, not skipped
/// past).
///
/// **Evidence boundary (do not overstate this).** The audit accept makes the "no extra connection"
/// evidence much stronger than a delayed non-blocking poll would (which could only ever prove
/// nothing was queued at the single instant it happened to run), and stronger than a sequential
/// serve-then-audit design (which would leave the whole response-writing window unwatched). But it
/// is NOT a proof that no extra connection could ever have existed: a few instructions still
/// separate accepting `last` from entering the audit `accept()` (the `thread::spawn` call itself
/// lives in that gap), so a stray connection that both arrived AND was reset inside that window
/// would go unobserved. What this fixture therefore proves is precisely "no extra connection was
/// OBSERVED across the whole session" -- which does catch any stray connection that persists, the
/// form a real retry regression would actually take (a retry connects and sends a request; it does
/// not connect-and-immediately-reset). The stronger, absolute "never retries" property is grounded
/// structurally instead, in `run_statement_with_owner`'s own documented contract in
/// `crates/grax-cli/src/remote_backend.rs` ("Never follows a redirect and never retries: ... no
/// reconnect-and-resend occurs after a connect failure"), not in this test's observation.
/// `(url, received_rx, closed_rx, accepted_count, active_connections, handle)` -- see
/// `start_stall_then_serve_loopback_server`'s own doc comment for what each field proves.
const AUDIT_SENTINEL: &[u8] = b"AUDIT_SENTINEL\n";

type StallThenServeFixture = (
    String,
    std::sync::mpsc::Receiver<()>,
    std::sync::mpsc::Receiver<()>,
    std::sync::Arc<std::sync::atomic::AtomicUsize>,
    std::sync::Arc<std::sync::atomic::AtomicUsize>,
    std::thread::JoinHandle<()>,
);

fn start_stall_then_serve_loopback_server(
    stall_cycles: usize,
    final_response: &grax_wire::WireResponse,
) -> StallThenServeFixture {
    use std::io::{Read as _, Write as _};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind loopback listener");
    let addr = listener.local_addr().expect("read loopback local addr");
    let (received_tx, received_rx) = std::sync::mpsc::channel();
    let (closed_tx, closed_rx) = std::sync::mpsc::channel();
    let accepted_count = Arc::new(AtomicUsize::new(0));
    let active_connections = Arc::new(AtomicUsize::new(0));
    let accepted_count_worker = Arc::clone(&accepted_count);
    let active_connections_worker = Arc::clone(&active_connections);
    let final_body = serde_json::to_vec(final_response).expect("encode final response");
    let handle = std::thread::spawn(move || {
        for _ in 0..stall_cycles {
            let Ok((mut stalled, _)) = listener.accept() else {
                return;
            };
            accepted_count_worker.fetch_add(1, Ordering::SeqCst);
            active_connections_worker.fetch_add(1, Ordering::SeqCst);
            drain_one_http_request(&mut stalled);
            let _ = received_tx.send(());
            block_until_peer_closes(&mut stalled);
            drop(stalled);
            active_connections_worker.fetch_sub(1, Ordering::SeqCst);
            let _ = closed_tx.send(());
        }

        let Ok((mut last, _)) = listener.accept() else {
            return;
        };
        accepted_count_worker.fetch_add(1, Ordering::SeqCst);

        // Serve `last`'s own response on a NEWLY spawned thread, so THIS thread can reach its audit
        // `accept()` below without first completing that whole request/response I/O. Putting the
        // spawn on the response side rather than the audit side keeps the pre-audit gap as short as
        // it can practically be (a single `spawn` call, versus an entire drain/write/flush/drop
        // sequence). It does not eliminate the gap -- see the "Evidence boundary" note on this
        // fixture's own doc comment for exactly what the audit does and does not prove, and why the
        // absolute "never retries" property is grounded in production structure instead.
        let response_handle = std::thread::spawn(move || {
            drain_one_http_request(&mut last);
            write!(
                last,
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\
                 Connection: close\r\n\r\n",
                final_body.len()
            )
            .expect("write the final response's headers");
            last.write_all(&final_body)
                .expect("write the final response's body");
            last.flush().expect("flush the final response");
        });

        // Audit accept, on THIS already-running thread, immediately after accepting `last`. Any
        // connection accepted here that isn't the caller's own later sentinel (sent only once the
        // real client process has genuinely exited) -- including a stray connection accepted before
        // the sentinel arrives -- panics immediately rather than waiting for a second one. See the
        // "Evidence boundary" note on this fixture's doc comment for what this does and does not
        // establish.
        let Ok((mut audited, _)) = listener.accept() else {
            panic!("audit accept failed unexpectedly");
        };
        audited
            .set_read_timeout(Some(EXPECT_TIMEOUT))
            .expect("set the audit connection's read timeout");
        let mut marker = vec![0u8; AUDIT_SENTINEL.len()];
        match audited.read_exact(&mut marker) {
            Ok(()) if marker == AUDIT_SENTINEL => {}
            Ok(()) => panic!(
                "an unexpected extra connection was accepted after the final expected accept \
                 (unrecognized bytes, not the caller's own sentinel)"
            ),
            Err(error) => panic!(
                "an unexpected extra connection was accepted after the final expected accept \
                 (failed to read the expected sentinel: {error})"
            ),
        }

        response_handle
            .join()
            .expect("response-serving thread must not panic");
    });
    (
        format!("http://{addr}"),
        received_rx,
        closed_rx,
        accepted_count,
        active_connections,
        handle,
    )
}

/// Phase 6 Slice 5, sub-slice 5e, Story 15: a target that stalls `stall_cycles` requests and is then
/// **never revisited**. Same signals and counters as `start_stall_then_serve_loopback_server`, but with
/// no trailing served response -- after the stalls it goes straight to the audit accept.
///
/// This exists because that sibling fixture strictly requires exactly one more real HTTP request after
/// its stalls (its `last` accept calls `drain_one_http_request`, which panics on anything that is not a
/// complete request). Story 15 abandons its first target and then switches AWAY from it forever, so
/// there is no such request to give it.
///
/// Going straight to the audit accept is also strictly STRONGER evidence for Story 15's own claim than
/// reusing the serve variant would have been: with a trailing serve, a stray or retried connection
/// from the client would be silently absorbed by that `last` accept. Here, ANY connection after the
/// stalled ones lands on the audit accept and panics unless it is the caller's own sentinel -- which is
/// exactly the "no stale handler/action fires, and the abandoned target sees no further request after
/// the switch" property Story 15 is trying to prove. Callers must therefore send the sentinel only
/// after the real client process has genuinely exited.
type StallThenAuditFixture = StallThenServeFixture;

fn start_stall_then_audit_loopback_server(stall_cycles: usize) -> StallThenAuditFixture {
    use std::io::Read as _;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind loopback listener");
    let addr = listener.local_addr().expect("read loopback local addr");
    let (received_tx, received_rx) = std::sync::mpsc::channel();
    let (closed_tx, closed_rx) = std::sync::mpsc::channel();
    let accepted_count = Arc::new(AtomicUsize::new(0));
    let active_connections = Arc::new(AtomicUsize::new(0));
    let accepted_count_worker = Arc::clone(&accepted_count);
    let active_connections_worker = Arc::clone(&active_connections);
    let handle = std::thread::spawn(move || {
        for _ in 0..stall_cycles {
            let Ok((mut stalled, _)) = listener.accept() else {
                return;
            };
            accepted_count_worker.fetch_add(1, Ordering::SeqCst);
            active_connections_worker.fetch_add(1, Ordering::SeqCst);
            drain_one_http_request(&mut stalled);
            let _ = received_tx.send(());
            block_until_peer_closes(&mut stalled);
            drop(stalled);
            // Decremented BEFORE `closed` is signalled, so a `closed` receipt is a sound
            // happens-before for "this connection is fully released" -- same load-bearing ordering as
            // the serve variant.
            active_connections_worker.fetch_sub(1, Ordering::SeqCst);
            let _ = closed_tx.send(());
        }

        let Ok((mut audited, _)) = listener.accept() else {
            panic!("audit accept failed unexpectedly");
        };
        audited
            .set_read_timeout(Some(EXPECT_TIMEOUT))
            .expect("set the audit connection's read timeout");
        let mut marker = vec![0u8; AUDIT_SENTINEL.len()];
        match audited.read_exact(&mut marker) {
            Ok(()) if marker == AUDIT_SENTINEL => {}
            Ok(()) => panic!(
                "an unexpected extra connection reached the abandoned target after its stalled \
                 request (unrecognized bytes, not the caller's own sentinel)"
            ),
            Err(error) => panic!(
                "an unexpected extra connection reached the abandoned target after its stalled \
                 request (failed to read the expected sentinel: {error})"
            ),
        }
    });
    (
        format!("http://{addr}"),
        received_rx,
        closed_rx,
        accepted_count,
        active_connections,
        handle,
    )
}

/// Phase 6 Slice 5, sub-slice 5e, Cluster A, Story 6 (AC1, slice criterion C4): a real PTY `grax
/// connect` session sends a real Ctrl-C to a genuinely blocked remote read -- proven genuinely
/// dispatched by waiting for the loopback fixture's own `received` signal, which cannot fire until a
/// complete request body has been parsed, which in turn proves `mark_dispatched()` already succeeded
/// (it is claimed before any request byte is written at all) -- and recovers: no partial result/footer is printed, a fresh prompt appears, a later, distinctly-
/// valued statement still renders correctly, and the fixture's own `closed` signal proves the server
/// observed the connection's closure.
#[test]
fn terminal_remote_read_ctrl_c_recovers_the_prompt_and_the_server_observes_closure() {
    let second_response = grax_wire::WireResponse {
        handle: None,
        effective_deadline: None,
        format_version: grax_wire::WireVersion::CURRENT,
        body: grax_wire::WireResponseBody::Rows {
            columns: vec!["expr".to_string()],
            rows: vec![vec![grax_wire::WireCell::Int(2)]],
            stats: grax_wire::WireStats { rows_returned: 1 },
        },
    };
    let (url, received_rx, closed_rx, _accepted_count, _active_connections, handle) =
        start_stall_then_serve_loopback_server(1, &second_response);
    let history_path = tmp("remote-read-ctrl-c-history");

    let mut command = Command::new(env!("CARGO_BIN_EXE_grax"));
    command.args(["connect", &url]);
    command.env("GRAX_HISTORY_FILE", &history_path);
    let mut session = spawn_grax_pty(command);

    session
        .expect("grax> ")
        .unwrap_or_else(|e| panic!("timed out waiting for the initial prompt: {e}"));

    session
        .send_line("RETURN 1;")
        .unwrap_or_else(|e| panic!("failed to send the long-blocked read over the PTY: {e}"));
    pump_pty_to_flush_pending_send(&mut session);

    received_rx
        .recv_timeout(EXPECT_TIMEOUT)
        .unwrap_or_else(|e| panic!("the fixture never observed the complete request: {e}"));

    // Genuinely dispatched and now blocked in `read_response`: this byte is a real SIGINT the
    // installed handler will route to the registered remote request owner.
    session
        .send("\x03")
        .unwrap_or_else(|e| panic!("failed to send Ctrl-C during the blocked remote read: {e}"));

    let caps_prompt = session.expect(Regex(r"grax> ")).unwrap_or_else(|e| {
        panic!("timed out waiting for the recovery prompt after Ctrl-C on the remote read: {e}")
    });
    let intervening = String::from_utf8_lossy(caps_prompt.as_bytes());
    assert!(
        !intervening.contains("Rows: "),
        "the cancelled remote read must render no result table or footer, got: {intervening:?}"
    );
    assert!(
        !intervening.contains("error:"),
        "the cancelled remote read must produce no error diagnostic, got: {intervening:?}"
    );

    closed_rx
        .recv_timeout(EXPECT_TIMEOUT)
        .unwrap_or_else(|e| panic!("the fixture never observed the connection's closure: {e}"));

    // The same shell, over the SAME remote target, is still usable: a second statement dispatches a
    // fresh request (the fixture's own second `accept()`) and renders its distinct expected value --
    // a different value than the first statement's own, so a stale replay could not masquerade as
    // recovery.
    session
        .send_line("RETURN 2;")
        .unwrap_or_else(|e| panic!("failed to send the recovery statement: {e}"));
    session
        .expect(Regex(r"expr\r?\n2\r?\n"))
        .unwrap_or_else(|e| panic!("timed out waiting for the recovery statement's result: {e}"));
    session.expect("grax> ").unwrap_or_else(|e| {
        panic!("timed out waiting for the prompt after the recovery statement: {e}")
    });

    session
        .send_line(":quit")
        .unwrap_or_else(|e| panic!("failed to send :quit after the cancelled read: {e}"));
    session.expect(Eof).unwrap_or_else(|e| {
        panic!("timed out waiting for exit after the cancelled remote read: {e}")
    });

    let status = session
        .get_process()
        .wait()
        .unwrap_or_else(|e| panic!("failed to wait for the grax child process: {e}"));
    assert!(
        matches!(status, WaitStatus::Exited(_, 0)),
        "expected a clean exit(0) after a cancelled remote read, got {status:?}"
    );

    drop(session);
    // The client process has genuinely exited: no further connection can ever arrive, so
    // connecting the fixture's own audit sentinel now is safe -- it unblocks the trailing audit
    // accept, which would instead panic on any genuinely stray connection accepted before it.
    send_audit_sentinel(&url);
    handle
        .join()
        .expect("loopback server thread must not panic");
    let _ = std::fs::remove_file(&history_path);
}

/// Phase 6 Slice 5, sub-slice 5e, Story 8 (advances AC3): three real cancel/recover cycles over the
/// SAME remote target, followed by a real, later, redundant Ctrl-C pressed at the recovered idle
/// prompt, followed by one final successful statement. `main.rs`'s `dispatch_line` unconditionally
/// joins the worker and clears the registry generation BEFORE returning to `readline` for the next
/// prompt, so by the time that idle prompt actually appears the prior generation is already idle, not
/// still `TerminalCancelled` -- there is no PTY-observable window where a keystroke can land on a
/// still-claimed generation (that microscopic race is Story 1's own deterministic, rendezvous-based
/// proof, not this one).
///
/// **Uses `TERM=dumb`, like `terminal_dumb_sigint_cancels_running_read_and_idle_press_is_inert`,
/// deliberately.** Under a `rustyline`-supported `TERM` (this file's own default, `xterm`), raw mode
/// clears `ISIG` and `readline` swaps in its own SIGINT handling for the DURATION of each call, so a
/// Ctrl-C typed while idle at the prompt is consumed entirely by the EDITOR (`ReadlineError::
/// Interrupted`) and never reaches `install_sigint_router`'s own handler or `ControlRegistry` at all
/// (see `main.rs`'s own `install_sigint_router` doc comment). Under `dumb`, `readline_with` short-
/// circuits to `readline_direct` without ever entering raw mode, so `ISIG` stays on and our own
/// handler stays installed throughout -- the ONLY terminal-level precondition under which an idle
/// Ctrl-C is even ELIGIBLE to reach `cancel_running()` over a real PTY, for either backend, rather
/// than being consumed entirely by the editor.
///
/// **What this test does NOT claim.** `ctrlc` runs its registered closure asynchronously, on its own
/// dedicated thread, with no happens-before relationship this test can observe at ANY point --
/// neither immediately after the byte is sent, nor at this test's own end (process exit and
/// `handle.join()` bound THIS test's own client/fixture threads, not `ctrlc`'s own detached callback
/// thread). Deterministically proving that thread actually ran `cancel_running()` before some
/// specific checkpoint would require either a new `cfg(test)` production hook (which this story's own
/// Green-alone clause forbids) or a non-deterministic timing wait (which its "no timing... used as
/// correctness evidence" clause also forbids) -- so this test does not claim to have observed that
/// invocation happen, only that the terminal-level precondition for it is met.
///
/// **What this test DOES prove, deterministically:** across the ENTIRE session -- checked once at
/// the very end, after the final statement's own full round trip and this session's own clean
/// process exit (`accepted_count == STALL_CYCLES + 1`, backed by the fixture's own audit accept; see
/// that fixture's "Evidence boundary" note for the precise scope, and note that the absolute "never
/// retries" property is grounded in production structure rather than in this observation) -- no
/// extra connection was OBSERVED as a result of the redundant signal, and the shell remained fully
/// usable throughout (the following statement's own success). With no happens-before relationship, the
/// asynchronous callback could in principle run at any of three different times, and this test's own
/// checks cover all three: never scheduled before the process moved on (nothing happened, trivially
/// fine); scheduled while the registry was STILL idle (the already-proven
/// `cancel_running_is_a_no_op_with_no_registered_statement` in `statement_control.rs` covers this
/// exactly); or scheduled LATE, after the following statement's own generation was already
/// published (in which case a spurious `cancel_running()` claim against that generation would have
/// made the FOLLOWING statement itself fail or hang -- which the following statement's own asserted
/// success rules out). This mirrors `terminal_dumb_sigint_cancels_running_read_and_idle_press_is_inert`'s own
/// already-established proof for the embedded backend (no error diagnostic, the shell stays usable),
/// now for the remote backend too, with the fixture-side confirmation added. Every real cancellation
/// is separately proven to have released its own connection (`active_connections` reads exactly zero
/// immediately after each cycle's own `closed` signal) before the next one begins; the final
/// statement's own success is both AC3's "each prompt allows the next request" proof and the proof
/// that the redundant signal did not leak into the following generation.
#[test]
fn terminal_remote_read_repeated_cancellation_and_reachable_double_signal_is_inert() {
    use std::sync::atomic::Ordering;

    const STALL_CYCLES: usize = 3;
    let final_response = grax_wire::WireResponse {
        handle: None,
        effective_deadline: None,
        format_version: grax_wire::WireVersion::CURRENT,
        body: grax_wire::WireResponseBody::Rows {
            columns: vec!["expr".to_string()],
            rows: vec![vec![grax_wire::WireCell::Int(4)]],
            stats: grax_wire::WireStats { rows_returned: 1 },
        },
    };
    let (url, received_rx, closed_rx, accepted_count, active_connections, handle) =
        start_stall_then_serve_loopback_server(STALL_CYCLES, &final_response);
    let history_path = tmp("remote-read-repeated-cancel-history");

    let mut command = Command::new(env!("CARGO_BIN_EXE_grax"));
    command.args(["connect", &url]);
    command.env("GRAX_HISTORY_FILE", &history_path);
    let mut session = spawn_grax_pty_with_term(command, "dumb");

    session
        .expect("grax> ")
        .unwrap_or_else(|e| panic!("timed out waiting for the initial prompt: {e}"));

    for cycle in 1..=STALL_CYCLES {
        session
            .send_line(format!("RETURN {cycle};"))
            .unwrap_or_else(|e| panic!("cycle {cycle}: failed to send the blocked read: {e}"));
        pump_pty_to_flush_pending_send(&mut session);

        received_rx
            .recv_timeout(EXPECT_TIMEOUT)
            .unwrap_or_else(|e| {
                panic!("cycle {cycle}: the fixture never observed the complete request: {e}")
            });

        session
            .send("\x03")
            .unwrap_or_else(|e| panic!("cycle {cycle}: failed to send Ctrl-C: {e}"));

        let caps_prompt = session.expect(Regex(r"grax> ")).unwrap_or_else(|e| {
            panic!("cycle {cycle}: timed out waiting for the recovery prompt: {e}")
        });
        let intervening = String::from_utf8_lossy(caps_prompt.as_bytes());
        assert!(
            !intervening.contains("Rows: "),
            "cycle {cycle}: the cancelled read must render no result table or footer, got: \
             {intervening:?}"
        );
        assert!(
            !intervening.contains("error:"),
            "cycle {cycle}: the cancelled read must produce no error diagnostic, got: \
             {intervening:?}"
        );

        closed_rx.recv_timeout(EXPECT_TIMEOUT).unwrap_or_else(|e| {
            panic!("cycle {cycle}: the fixture never observed the connection's closure: {e}")
        });
        assert_eq!(
            active_connections.load(Ordering::SeqCst),
            0,
            "cycle {cycle}: the server-side active-connection count must return to zero \
             immediately after observing this cycle's own closure"
        );
        assert_eq!(
            accepted_count.load(Ordering::SeqCst),
            cycle,
            "cycle {cycle}: exactly one connection must have been accepted per completed cycle so far"
        );
    }

    // Still at the SAME idle prompt the last cycle's own recovery produced -- no new statement has
    // been sent yet, so no new generation has been published. `dispatch_line` already joined and
    // cleared the prior generation before printing this prompt, so the registry is genuinely idle,
    // not still `TerminalCancelled`. Under this session's `dumb` terminal, `ISIG` stays enabled and
    // our own SIGINT router stays installed even while `readline` is waiting for input (unlike a
    // supported terminal, where the editor itself would consume this byte and neither
    // `install_sigint_router` nor `cancel_running()` would ever see it) -- so this byte is eligible
    // to reach `cancel_running()` against an empty registry, whose no-op behavior is already proven
    // by `cancel_running_is_a_no_op_with_no_registered_statement` in `statement_control.rs`. Whether
    // `ctrlc`'s own asynchronous callback thread actually runs before this test's own checks below
    // is not something this test observes or claims (see this test's own top doc comment).
    session
        .send("\x03")
        .unwrap_or_else(|e| panic!("failed to send the redundant idle Ctrl-C: {e}"));
    // Under `dumb`, `ctrlc` installs with `SA_RESTART`: the interrupted blocking read simply resumes
    // with no observable Rust-level event and no new prompt printed -- there is nothing to `expect()`
    // here. This mirrors `terminal_dumb_sigint_cancels_running_read_and_idle_press_is_inert`'s own
    // established technique exactly: it does not wait for a second prompt after its own idle press
    // either, and instead proves "inert" by the FOLLOWING statement's own success. A pump is used
    // here (not an `expect()`) to flush the just-sent byte before the next `send_line`, per this
    // file's own established rule for a send whose next synchronization point is not an `expect()`.
    pump_pty_to_flush_pending_send(&mut session);
    // NOT checked here: `ctrlc` runs its registered closure on its own dedicated thread,
    // asynchronously relative to the keypress, with no happens-before relationship this test can
    // observe at ANY point in this process's lifetime (not here, and not even at this test's own
    // end -- process exit and `handle.join()` bound this test's own client/fixture threads, not
    // `ctrlc`'s own detached callback thread). Sampling `accepted_count` immediately after the pump
    // would be a race, not evidence. The check below, at the end of this test, is not a claim that
    // the callback definitely ran by then either -- it is deterministic evidence of the observable
    // OUTCOME this story actually cares about (no extra connection was OBSERVED, whether or not
    // that callback ever ran), checked across this test's entire lifetime rather than at one racy
    // instant -- within the documented evidence boundary, not as an absolute impossibility proof.

    // The shell survived and a fresh statement over the SAME target still succeeds -- this is both
    // AC3's own "each prompt allows the next request" proof and the proof that the redundant signal
    // did not leak into this next generation.
    session
        .send_line("RETURN 4;")
        .unwrap_or_else(|e| panic!("failed to send the final statement: {e}"));
    session
        .expect(Regex(r"expr\r?\n4\r?\n"))
        .unwrap_or_else(|e| panic!("timed out waiting for the final statement's result: {e}"));
    session.expect("grax> ").unwrap_or_else(|e| {
        panic!("timed out waiting for the prompt after the final statement: {e}")
    });

    session
        .send_line(":quit")
        .unwrap_or_else(|e| panic!("failed to send :quit: {e}"));
    session
        .expect(Eof)
        .unwrap_or_else(|e| panic!("timed out waiting for exit: {e}"));

    let status = session
        .get_process()
        .wait()
        .unwrap_or_else(|e| panic!("failed to wait for the grax child process: {e}"));
    assert!(
        matches!(status, WaitStatus::Exited(_, 0)),
        "expected a clean exit(0), got {status:?}"
    );

    drop(session);
    // The client process has genuinely exited: no further connection can ever arrive, so
    // connecting the fixture's own audit sentinel now is safe. Its audit `accept()` (a real accept,
    // not a delayed poll) observes any unexpected connection that persists or is already queued in
    // the backlog, and observes it ahead of this sentinel, panicking loudly (surfaced via
    // `handle.join()`'s own `.expect(...)` below) rather than letting it pass unnoticed. See that
    // fixture's "Evidence boundary" note for what this does and does not establish.
    send_audit_sentinel(&url);
    handle
        .join()
        .expect("loopback server thread must not panic");
    assert_eq!(
        accepted_count.load(Ordering::SeqCst),
        STALL_CYCLES + 1,
        "no extra connection may be OBSERVED across the whole session -- evidence gathered over the \
         session's whole lifetime and checked only after real process exit and fixture join, not at \
         an earlier racy sampling point (the absolute no-retry property is grounded structurally in \
         run_statement_with_owner's own documented contract, not in this observation)"
    );
    let _ = std::fs::remove_file(&history_path);
}

/// Phase 6 Slice 5, sub-slice 5e, Story 10 (completes AC5; regression-proves R23's
/// cancellation-triggered transport-loss case): a real PTY `grax connect` session sends a real Ctrl-C
/// to a remote MUTATION that has genuinely been dispatched, and the shell reports `OutcomeUnknown` --
/// never "definitely not applied" -- then stays usable.
///
/// **Why the dispatch is genuine, not inferred.** The wait on `received_rx` is the synchronization
/// point: the fixture signals it only after parsing a COMPLETE `Content-Length`-framed request body.
/// The ordering that makes this conclusive is NOT "the peer cannot see bytes before `write_request`
/// returns" -- a peer certainly can read what has already been transmitted while the sender is still
/// inside its own write call. It is that `RequestAttempt::mark_dispatched()` succeeds *before any
/// request byte is written at all*, so the existence of a fully parsed request body proves the marker
/// was already crossed. The Ctrl-C below therefore lands strictly AFTER the request-level dispatch
/// marker -- the opposite side of the boundary from Story 9, which fires its cancellation before that
/// marker and gets `DefinitelyNotApplied` instead. The two together are what make the AC4/AC5
/// boundary meaningful rather than asserted.
///
/// **Default `TERM` (`xterm`) is correct here**, unlike Story 8's redundant-signal step: this press
/// lands while a statement is genuinely RUNNING, which is the case Story 6 already proves works under
/// a supported terminal. `TERM=dumb` was only needed for an IDLE press, which `rustyline` would
/// otherwise consume at the editor level.
///
/// **Exit code is 0, not 2.** `RecoverableFailure::OutcomeUnknown::fold_into` does map to
/// `ExitCode::from(2)`, but `run_terminal_target` never calls `fold_into` at all (stated explicitly in
/// its own doc comment) -- the terminal shell exits 0 on `:quit` regardless of accumulated failure.
/// Only the plain/command paths fold it, so the 2 a reader might expect here would be wrong.
#[test]
fn terminal_remote_mutation_ctrl_c_after_dispatch_reports_outcome_unknown_not_definitely_not_applied(
) {
    use std::sync::atomic::Ordering;

    let recovery_response = grax_wire::WireResponse {
        handle: None,
        effective_deadline: None,
        format_version: grax_wire::WireVersion::CURRENT,
        body: grax_wire::WireResponseBody::Rows {
            columns: vec!["expr".to_string()],
            rows: vec![vec![grax_wire::WireCell::Int(7)]],
            stats: grax_wire::WireStats { rows_returned: 1 },
        },
    };
    let (url, received_rx, closed_rx, accepted_count, active_connections, handle) =
        start_stall_then_serve_loopback_server(1, &recovery_response);
    let history_path = tmp("remote-mutation-outcome-unknown-history");

    let mut command = Command::new(env!("CARGO_BIN_EXE_grax"));
    command.args(["connect", &url]);
    command.env("GRAX_HISTORY_FILE", &history_path);
    let mut session = spawn_grax_pty(command);

    session
        .expect("grax> ")
        .unwrap_or_else(|e| panic!("timed out waiting for the initial prompt: {e}"));

    // A real mutation, not a read: this is what gives the cancellation a durability stake at all.
    session
        .send_line("CREATE (n:Person) RETURN n;")
        .unwrap_or_else(|e| panic!("failed to send the remote mutation over the PTY: {e}"));
    pump_pty_to_flush_pending_send(&mut session);

    received_rx
        .recv_timeout(EXPECT_TIMEOUT)
        .unwrap_or_else(|e| {
            panic!("the fixture never observed the complete mutation request: {e}")
        });
    assert_eq!(
        active_connections.load(Ordering::SeqCst),
        1,
        "the mutation's own connection must be live and stalled at the server when the signal lands"
    );

    // Genuinely past `mark_dispatched()` and now blocked awaiting a response that never comes.
    session
        .send("\x03")
        .unwrap_or_else(|e| panic!("failed to send Ctrl-C during the dispatched mutation: {e}"));

    let caps_diagnostic = session
        .expect(Regex(
            r"error: OutcomeUnknown: the client cannot know whether the mutation committed",
        ))
        .unwrap_or_else(|e| {
            panic!("timed out waiting for the OutcomeUnknown diagnostic after Ctrl-C: {e}")
        });
    let caps_prompt = session
        .expect("grax> ")
        .unwrap_or_else(|e| panic!("timed out waiting for the recovery prompt: {e}"));

    // Inspect BOTH captured spans, not just the one ending at the diagnostic: anything emitted
    // after that match but before the recovery prompt would otherwise be consumed unchecked, and a
    // regression that printed a "not applied" claim there would slip past.
    let reported = format!(
        "{}{}",
        String::from_utf8_lossy(caps_diagnostic.as_bytes()),
        String::from_utf8_lossy(caps_prompt.as_bytes())
    );
    assert!(
        !reported.contains("definitively not applied"),
        "a mutation cancelled AFTER dispatch must never be reported as definitely not applied -- \
         the client cannot know whether it committed -- got: {reported:?}"
    );

    closed_rx
        .recv_timeout(EXPECT_TIMEOUT)
        .unwrap_or_else(|e| panic!("the fixture never observed the connection's closure: {e}"));

    // The shell is still usable over the SAME remote target, with a distinct value so a stale replay
    // could not masquerade as recovery.
    session
        .send_line("RETURN 7;")
        .unwrap_or_else(|e| panic!("failed to send the recovery statement: {e}"));
    session
        .expect(Regex(r"expr\r?\n7\r?\n"))
        .unwrap_or_else(|e| panic!("timed out waiting for the recovery statement's result: {e}"));
    session.expect("grax> ").unwrap_or_else(|e| {
        panic!("timed out waiting for the prompt after the recovery statement: {e}")
    });

    session
        .send_line(":quit")
        .unwrap_or_else(|e| panic!("failed to send :quit: {e}"));
    session
        .expect(Eof)
        .unwrap_or_else(|e| panic!("timed out waiting for exit: {e}"));

    let status = session
        .get_process()
        .wait()
        .unwrap_or_else(|e| panic!("failed to wait for the grax child process: {e}"));
    assert!(
        matches!(status, WaitStatus::Exited(_, 0)),
        "the terminal path never folds OutcomeUnknown into the exit code, so :quit must still exit \
         0, got {status:?}"
    );

    drop(session);
    send_audit_sentinel(&url);
    handle
        .join()
        .expect("loopback server thread must not panic");
    assert_eq!(
        accepted_count.load(Ordering::SeqCst),
        2,
        "exactly one mutation dispatch plus one recovery connection may be OBSERVED -- no retry of \
         the abandoned mutation (see the fixture's own \"Evidence boundary\" note for scope)"
    );
    let _ = std::fs::remove_file(&history_path);
}

/// A loopback HTTP/1.1 server for exactly two remote statements (Phase 6 Slice 5, sub-slice 5e,
/// Cluster A, Story 7), extending `start_stall_then_serve_loopback_server`'s own two-phase shape.
/// Its FIRST accepted connection reads the full request, then writes COMPLETE, valid HTTP/1.1
/// response headers -- a `Content-Length` naming the FULL intended body size -- followed by only a
/// PREFIX of that body, flushes, and signals `prefix_sent` the instant that prefix is known to have
/// been sent. It then stalls exactly like Story 6's own fixture (blocking on a further read, so a
/// client-initiated `shutdown(Both)` is what unblocks it, signalling `closed`). Its SECOND accepted
/// connection is an ordinary, immediate `200 OK` reply with `second_response`'s own encoding, exactly
/// like Story 6's fixture, proving a later statement still renders correctly in whichever format the
/// test selected.
///
/// Also returns `raw_prefix_sentinels`: 8-byte, non-overlapping chunks spanning the ENTIRE raw
/// `body_prefix` byte range actually written to the wire (the prefix is every byte of the encoded
/// response except its very last one, so these chunks cover the column name and row value too, not
/// merely the envelope's opening bytes). Asserting every chunk's absence from the captured recovery
/// span is defense-in-depth against a hypothetical raw-byte-echo bug independent of any one format's
/// own rendered-marker check (which only catches leakage resembling that format's own successful
/// output) -- but it is not an exhaustive proof against every possible leaked fragment (a run shorter
/// than 8 bytes, or one straddling two chunk boundaries, could in principle still slip past it). The
/// PRIMARY proof that nothing can leak is structural, not this check: decoding this response is
/// all-or-nothing, and this prefix is deliberately never a complete, parseable document.
fn start_partial_body_then_serve_loopback_server(
    full_response: &grax_wire::WireResponse,
    second_response: &grax_wire::WireResponse,
) -> (
    String,
    std::sync::mpsc::Receiver<()>,
    std::sync::mpsc::Receiver<()>,
    std::thread::JoinHandle<()>,
    Vec<String>,
) {
    use std::io::Write as _;

    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind loopback listener");
    let addr = listener.local_addr().expect("read loopback local addr");
    let (prefix_sent_tx, prefix_sent_rx) = std::sync::mpsc::channel();
    let (closed_tx, closed_rx) = std::sync::mpsc::channel();
    let full_body = serde_json::to_vec(full_response).expect("encode full response");
    // Every byte of the encoded response EXCEPT its very last one -- `serde_json::to_vec` never
    // appends trailing whitespace, so the omitted byte is the JSON envelope's own final closing
    // delimiter, making this prefix definitely non-parseable (still never a complete document) while
    // definitely containing every meaningful field, including the column name and row value. This is
    // what makes the per-format disqualifying-substring checks below (Story 7's own scope: "no
    // partial column header, row, JSON object, NDJSON record...") genuinely exercised against
    // content that a successful decode+render WOULD have produced, rather than against a prefix that
    // happens to stop before any of those fields' own bytes.
    let body_prefix = full_body[..full_body.len() - 1].to_vec();
    // Non-overlapping 8-byte chunks spanning the whole prefix. This is a defense-in-depth check for
    // an arbitrary raw-byte-echo bug, not a claim of exhaustive proof against every possible leaked
    // fragment -- a leaked run shorter than 8 bytes, or one that straddles two chunk boundaries
    // without ever matching either chunk exactly, could in principle slip past it. The PRIMARY proof
    // that no fragment of ANY size can leak is structural: decoding this response is all-or-nothing
    // (see this file's "current-state facts" above), so a truncated prefix either decodes completely
    // (impossible here, since the final delimiter is missing) or renders nothing at all -- this
    // sentinel check exists only to also catch a hypothetical bug that bypassed normal decode/render
    // entirely (e.g. echoing raw bytes into a diagnostic message).
    let raw_prefix_sentinels: Vec<String> = body_prefix
        .chunks(8)
        .map(|chunk| String::from_utf8_lossy(chunk).into_owned())
        .collect();
    let second_body = serde_json::to_vec(second_response).expect("encode second response");
    let handle = std::thread::spawn(move || {
        let Ok((mut first, _)) = listener.accept() else {
            return;
        };
        drain_one_http_request(&mut first);
        write!(
            first,
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n",
            full_body.len()
        )
        .expect("write the partial response's headers");
        first
            .write_all(&body_prefix)
            .expect("write the partial response's body prefix");
        first.flush().expect("flush the partial response prefix");
        let _ = prefix_sent_tx.send(());

        block_until_peer_closes(&mut first);
        let _ = closed_tx.send(());
        drop(first);

        let Ok((mut second, _)) = listener.accept() else {
            return;
        };
        drain_one_http_request(&mut second);
        write!(
            second,
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\
             Connection: close\r\n\r\n",
            second_body.len()
        )
        .expect("write the second response's headers");
        second
            .write_all(&second_body)
            .expect("write the second response's body");
        second.flush().expect("flush the second response");
    });
    (
        format!("http://{addr}"),
        prefix_sent_rx,
        closed_rx,
        handle,
        raw_prefix_sentinels,
    )
}

/// Phase 6 Slice 5, sub-slice 5e, Cluster A, Story 7 (completes the in-flight-I/O half of AC2): after
/// a partial response body is known to have been sent (never a complete, decodable one), a real
/// Ctrl-C returns the prompt within a dedicated short budget -- materially below both `EXPECT_TIMEOUT`
/// and the fixture's own "server delay" (here, simply forever) -- proving prompt recovery does not
/// wait on the remote peer at all. Covers `:format table`, `:format json`, and `:format ndjson` with
/// one shared fixture and test body (the division's own "shared fixture machinery" wording), since
/// decoding is already a structural, format-independent, all-or-nothing property of `RemoteBackend`
/// (Story 7's own scope) -- nothing here is expected to depend on which format wins the race, only
/// that none of them ever prints a partial fragment.
#[test]
fn terminal_remote_read_ctrl_c_bounds_partial_body_abandonment_across_every_format() {
    // Materially below EXPECT_TIMEOUT and infinitely below the fixture's own "server delay" (it never
    // sends anything further at all): a regression that waited on the remote peer would time out here,
    // fast and clearly, rather than either falsely passing or hanging for the full 90s.
    let short_budget = Duration::from_secs(10);

    struct FormatCase {
        format_name: &'static str,
        disqualifying_substrings: &'static [&'static str],
        /// Matches the SECOND (recovery) statement's own rendered value (`2`) in this format --
        /// specific enough not to false-positive on prompt/escape-sequence noise.
        recovery_success_pattern: &'static str,
    }
    const CASES: &[FormatCase] = &[
        FormatCase {
            format_name: "table",
            disqualifying_substrings: &["Rows: ", "expr"],
            recovery_success_pattern: r"expr\r?\n2\r?\n",
        },
        FormatCase {
            format_name: "json",
            disqualifying_substrings: &["\"kind\":\"rows\"", "\"columns\""],
            recovery_success_pattern: r#""rows":\[\[2\]\]"#,
        },
        FormatCase {
            format_name: "ndjson",
            disqualifying_substrings: &[
                "\"kind\":\"header\"",
                "\"kind\":\"row\"",
                "\"kind\":\"terminal\"",
            ],
            recovery_success_pattern: r#""values":\[2\]"#,
        },
    ];

    for case in CASES {
        let full_response = grax_wire::WireResponse {
            handle: None,
            effective_deadline: None,
            format_version: grax_wire::WireVersion::CURRENT,
            body: grax_wire::WireResponseBody::Rows {
                columns: vec!["expr".to_string()],
                rows: vec![vec![grax_wire::WireCell::Int(1)]],
                stats: grax_wire::WireStats { rows_returned: 1 },
            },
        };
        let second_response = grax_wire::WireResponse {
            handle: None,
            effective_deadline: None,
            format_version: grax_wire::WireVersion::CURRENT,
            body: grax_wire::WireResponseBody::Rows {
                columns: vec!["expr".to_string()],
                rows: vec![vec![grax_wire::WireCell::Int(2)]],
                stats: grax_wire::WireStats { rows_returned: 1 },
            },
        };
        let (url, prefix_sent_rx, closed_rx, handle, raw_prefix_sentinels) =
            start_partial_body_then_serve_loopback_server(&full_response, &second_response);
        let history_path = tmp(&format!("remote-partial-body-{}-history", case.format_name));

        let mut command = Command::new(env!("CARGO_BIN_EXE_grax"));
        command.args(["connect", &url]);
        command.env("GRAX_HISTORY_FILE", &history_path);
        let mut session = spawn_grax_pty(command);

        session
            .expect("grax> ")
            .unwrap_or_else(|e| panic!("timed out waiting for the initial prompt: {e}"));

        session
            .send_line(format!(":format {}", case.format_name))
            .unwrap_or_else(|e| panic!("failed to send :format {}: {e}", case.format_name));
        session.expect("grax> ").unwrap_or_else(|e| {
            panic!(
                "timed out waiting for the prompt after :format {}: {e}",
                case.format_name
            )
        });

        session
            .send_line("RETURN 1;")
            .unwrap_or_else(|e| panic!("failed to send the long-blocked read over the PTY: {e}"));
        pump_pty_to_flush_pending_send(&mut session);

        prefix_sent_rx
            .recv_timeout(EXPECT_TIMEOUT)
            .unwrap_or_else(|e| {
                panic!(
                    "the fixture never observed its own partial body being sent (format {}): {e}",
                    case.format_name
                )
            });

        // Scoped to just this one recovery `expect` -- never `EXPECT_TIMEOUT` itself.
        session.set_expect_timeout(Some(short_budget));
        session
            .send("\x03")
            .unwrap_or_else(|e| panic!("failed to send Ctrl-C during the partial body read: {e}"));
        let caps_prompt = session.expect(Regex(r"grax> ")).unwrap_or_else(|e| {
            panic!(
                "recovery prompt did not appear within the short budget for format {}: {e}",
                case.format_name
            )
        });
        session.set_expect_timeout(Some(EXPECT_TIMEOUT));

        let intervening = String::from_utf8_lossy(caps_prompt.as_bytes());
        for substring in case.disqualifying_substrings {
            assert!(
                !intervening.contains(substring),
                "format {}: the cancelled partial-body read must render no fragment, but found \
                 {substring:?} in: {intervening:?}",
                case.format_name
            );
        }
        for sentinel in &raw_prefix_sentinels {
            assert!(
                !intervening.contains(sentinel.as_str()),
                "format {}: the cancelled partial-body read must not leak any raw wire byte, but \
                 found the raw prefix chunk {sentinel:?} in: {intervening:?}",
                case.format_name
            );
        }

        closed_rx.recv_timeout(EXPECT_TIMEOUT).unwrap_or_else(|e| {
            panic!(
                "the fixture never observed the connection's closure (format {}): {e}",
                case.format_name
            )
        });

        // Mirrors `terminal_remote_read_ctrl_c_recovers_the_prompt_and_the_server_observes_closure`'s
        // own second-statement dispatch exactly: no `pump_pty_to_flush_pending_send` call here -- an
        // `expect()` call awaiting a specific eventual result (rather than a plain channel receive)
        // is itself sufficient to carry the send through, as that sibling test's own reliable,
        // repeatedly-verified second statement already demonstrates.
        session
            .send_line("RETURN 2;")
            .unwrap_or_else(|e| panic!("failed to send the recovery statement: {e}"));
        session
            .expect(Regex(case.recovery_success_pattern))
            .unwrap_or_else(|e| {
                panic!(
                    "timed out waiting for the recovery statement's own rendered value (format {}): {e}",
                    case.format_name
                )
            });
        session.expect("grax> ").unwrap_or_else(|e| {
            panic!(
                "timed out waiting for the prompt after the recovery statement (format {}): {e}",
                case.format_name
            )
        });

        session
            .send_line(":quit")
            .unwrap_or_else(|e| panic!("failed to send :quit (format {}): {e}", case.format_name));
        session.expect(Eof).unwrap_or_else(|e| {
            panic!(
                "timed out waiting for exit after the cancelled partial-body read (format {}): {e}",
                case.format_name
            )
        });

        let status = session
            .get_process()
            .wait()
            .unwrap_or_else(|e| panic!("failed to wait for the grax child process: {e}"));
        assert!(
            matches!(status, WaitStatus::Exited(_, 0)),
            "expected a clean exit(0) (format {}), got {status:?}",
            case.format_name
        );

        drop(session);
        handle
            .join()
            .expect("loopback server thread must not panic");
        let _ = std::fs::remove_file(&history_path);
    }
}

/// Phase 6 Slice 5, sub-slice 5d, Story 15 (AC5): the editor and history state are owned by the
/// terminal outer session, above the per-target switching loop -- a `:connect` cannot reconstruct or
/// replace either. `RETURN 1;` is dispatched (and recorded) against the embedded starting target; a
/// real, successful `:connect` follows; a single up-arrow + Enter then recalls that SAME history entry
/// and resubmits it -- now against the NEW remote target, rendering the scripted server's own
/// deliberately distinct canned value (`n=42`, wire-style output unmistakably NOT embedded's own
/// `expr\r?\n1\r?\n` shape) -- proving both that history recall survived the switch and that the
/// recalled statement reached the newly selected target specifically. A SECOND, separate process
/// started with the SAME `GRAX_HISTORY_FILE` then recalls the identical entry and gets a real rendered
/// result, proving `:quit` saved it to the ONE configured history file despite the mid-session switch.
#[test]
fn terminal_history_persists_across_a_successful_switch_and_resubmits_against_the_new_target() {
    let (authority, path) = temporary_database("history-switch-db");
    let history_path = tmp("history-switch-history");

    let response = grax_wire::WireResponse {
        handle: None,
        effective_deadline: None,
        format_version: grax_wire::WireVersion::CURRENT,
        body: grax_wire::WireResponseBody::Rows {
            columns: vec!["n".to_string()],
            rows: vec![vec![grax_wire::WireCell::Int(42)]],
            stats: grax_wire::WireStats { rows_returned: 1 },
        },
    };
    let (url, handle) = start_single_read_loopback_server(&response);

    let mut command = Command::new(env!("CARGO_BIN_EXE_grax"));
    command.args(["open", path.to_str().unwrap()]);
    command.env("GRAX_HISTORY_FILE", &history_path);
    let mut session = spawn_grax_pty(command);

    session
        .expect("grax> ")
        .unwrap_or_else(|e| panic!("timed out waiting for the initial prompt: {e}"));

    session
        .send_line("RETURN 1;")
        .unwrap_or_else(|e| panic!("failed to send RETURN 1; over the PTY: {e}"));
    session
        .expect(Regex(r"expr\r?\n1\r?\n"))
        .unwrap_or_else(|e| panic!("timed out waiting for the embedded RETURN 1; result: {e}"));
    // Consume this statement's own trailing prompt before switching -- same real test bug as the
    // sibling switch test above, and the same reason this test intermittently burned its full 90s
    // timeout. Without it the `expect("grax> ")` after `:connect` matches the STALE pre-switch prompt,
    // so the up-arrow below is sent while the child is still switching targets and can be discarded by
    // `readline`'s termios setup -- after which nothing is ever recalled and no result arrives.
    session.expect(Regex(r"grax> ")).unwrap_or_else(|e| {
        panic!("timed out waiting for the prompt after the embedded result: {e}")
    });

    session
        .send_line(format!(":connect {url}"))
        .unwrap_or_else(|e| panic!("failed to send :connect over the PTY: {e}"));
    session
        .expect("grax> ")
        .unwrap_or_else(|e| panic!("timed out waiting for the prompt after the switch: {e}"));
    // The prompt proves raw mode was ENTERED; it does not prove the read() call that will consume
    // the up-arrow below has actually happened yet (two independent real reproductions under genuine
    // full-workspace contention -- see `confirm_readline_is_reading`'s own doc comment).
    confirm_readline_is_reading(&mut session);

    session
        .send("\x1b[A")
        .unwrap_or_else(|e| panic!("failed to send up-arrow to recall RETURN 1;: {e}"));
    session
        .send_line("")
        .unwrap_or_else(|e| panic!("failed to send enter to resubmit the recalled entry: {e}"));
    session.expect(Regex(r"n\r?\n42\r?\n")).unwrap_or_else(|e| {
        panic!(
            "timed out waiting for the recalled statement's own result against the NEW \
                 remote target: {e}"
        )
    });

    session
        .send_line(":quit")
        .unwrap_or_else(|e| panic!("failed to send :quit over the PTY: {e}"));
    session
        .expect(Eof)
        .unwrap_or_else(|e| panic!("timed out waiting for the grax process to exit: {e}"));
    let status = session
        .get_process()
        .wait()
        .unwrap_or_else(|e| panic!("failed to wait for the grax child process: {e}"));
    assert!(
        matches!(status, WaitStatus::Exited(_, 0)),
        "expected a clean exit(0), got {status:?}"
    );
    handle
        .join()
        .expect("loopback server thread must not panic");

    // A second, separate process, sharing only the SAME configured history file: recalling the same
    // entry here proves it was durably saved to that one file, not lost or forked into some
    // per-target location by the mid-session switch.
    let mut command2 = Command::new(env!("CARGO_BIN_EXE_grax"));
    command2.args(["open", path.to_str().unwrap()]);
    command2.env("GRAX_HISTORY_FILE", &history_path);
    let mut session2 = spawn_grax_pty(command2);

    session2
        .expect("grax> ")
        .unwrap_or_else(|e| panic!("session 2: timed out waiting for the initial prompt: {e}"));
    session2
        .send("\x1b[A")
        .unwrap_or_else(|e| panic!("session 2: failed to send up-arrow: {e}"));
    session2
        .send_line("")
        .unwrap_or_else(|e| panic!("session 2: failed to send enter: {e}"));
    session2
        .expect(Regex(r"expr\r?\n1\r?\n"))
        .unwrap_or_else(|e| {
            panic!("session 2: timed out waiting for the recalled RETURN 1; result: {e}")
        });
    session2
        .send_line(":quit")
        .unwrap_or_else(|e| panic!("session 2: failed to send :quit: {e}"));
    session2
        .expect(Eof)
        .unwrap_or_else(|e| panic!("session 2: timed out waiting for exit: {e}"));
    let status2 = session2
        .get_process()
        .wait()
        .unwrap_or_else(|e| panic!("session 2: failed to wait: {e}"));
    assert!(
        matches!(status2, WaitStatus::Exited(_, 0)),
        "session 2: expected a clean exit(0), got {status2:?}"
    );

    drop(session);
    drop(session2);
    authority.checked_cleanup().unwrap();
    let _ = std::fs::remove_file(&history_path);
}

/// Phase 6 Slice 5, sub-slice 5d, Story 17 (AC6): a real OS SIGINT travels through the one
/// process-lifetime handler and the one `ControlRegistry` into the currently RUNNING embedded
/// generation, even after a mid-session switch away from a remote target. Completes work on the OLD
/// (remote) target, `:open`s a real embedded fanout database, starts a demonstrably long-running
/// embedded statement (the established landmark technique), sends a real `\x03`, and verifies the
/// shell recovers to a usable prompt with no completion/error output in between. The full captured
/// transcript from the switch to the recovery prompt is also asserted to never contain production's own
/// fatal `"failed to install the Ctrl-C handler"` diagnostic -- `install_sigint_router`'s one call site
/// is outside the target-switching loop (Story 1/4), and a regression calling it again would hit
/// `ctrlc`'s own process-global one-shot guard, print exactly that diagnostic, and exit non-zero instead
/// of ever reaching this test's own later prompts -- so this is a real, unforced proof, not a tautology.
#[test]
fn terminal_sigint_cancels_a_running_embedded_statement_after_a_switch_and_no_second_handler_is_installed(
) {
    let response = grax_wire::WireResponse {
        handle: None,
        effective_deadline: None,
        format_version: grax_wire::WireVersion::CURRENT,
        body: grax_wire::WireResponseBody::Rows {
            columns: vec!["n".to_string()],
            rows: vec![vec![grax_wire::WireCell::Int(1)]],
            stats: grax_wire::WireStats { rows_returned: 1 },
        },
    };
    let (url, remote_handle) = start_single_read_loopback_server(&response);

    let (fanout_authority, fanout_path) = temporary_fanout_database("sigint-switch-fanout-db");
    let history_path = tmp("sigint-switch-history");

    let mut command = Command::new(env!("CARGO_BIN_EXE_grax"));
    command.args(["connect", &url]);
    command.env("GRAX_HISTORY_FILE", &history_path);
    let mut session = spawn_grax_pty(command);

    session
        .expect("grax> ")
        .unwrap_or_else(|e| panic!("timed out waiting for the initial prompt: {e}"));

    // Complete work on the OLD (remote) target.
    session
        .send_line("RETURN 1;")
        .unwrap_or_else(|e| panic!("failed to send the remote RETURN 1;: {e}"));
    session
        .expect(Regex(r"n\r?\n1\r?\n"))
        .unwrap_or_else(|e| panic!("timed out waiting for the remote result: {e}"));
    // Consume THIS statement's own trailing prompt before switching. Load-bearing, and the absence of
    // this was a real test bug rather than host flakiness (diagnosed after the sub-slice closed;
    // measured 6 failures in 10 runs on an idle host, 0 in 10 with this line).
    //
    // The result expect above matches the rendered rows only -- not the footer, and not the prompt that
    // follows. So the `expect(Regex(r"grax> "))` after `:open` below would match THAT stale, pre-switch
    // prompt and return immediately, while the child was still tearing down the remote backend and
    // opening the embedded one. `send_line(LONG_READ)` then landed mid-switch, where the
    // child's per-`readline` `BufReader<TtyIn>` can slurp it in behind the newline it is already
    // draining and then drop it un-processed (see [`PTY_COLUMNS`]; NOT a termios flush, which
    // `TCSADRAIN` never performs -- an earlier version of this comment said otherwise) -- so the
    // statement was never seen, the landmark never arrived, and the test burned its full 90s
    // `EXPECT_TIMEOUT` waiting for output that was never going to come. It also meant
    // `after_switch_text` was a PRE-switch transcript, so the "no second handler installed"
    // assertion was inspecting the wrong window entirely.
    session.expect(Regex(r"grax> ")).unwrap_or_else(|e| {
        panic!("timed out waiting for the prompt after the remote result: {e}")
    });

    // Switch to embedded.
    session
        .send_line(format!(":open {}", fanout_path.to_str().unwrap()))
        .unwrap_or_else(|e| panic!("failed to send :open over the PTY: {e}"));
    let caps_after_switch = session.expect(Regex(r"grax> ")).unwrap_or_else(|e| {
        panic!("timed out waiting for the prompt after switching to embedded: {e}")
    });
    let after_switch_text = String::from_utf8_lossy(caps_after_switch.as_bytes());
    assert!(
        !after_switch_text.contains("failed to install the Ctrl-C handler"),
        "expected no second SIGINT handler installation attempt right after the switch, got: \
         {after_switch_text:?}"
    );
    // The prompt proves raw mode was ENTERED; it does not prove the read() call that will consume
    // LONG_READ below has actually happened yet (this exact test was one of two real reproductions
    // under genuine full-workspace contention -- see `confirm_readline_is_reading`'s own doc comment).
    confirm_readline_is_reading(&mut session);

    // Start a demonstrably running embedded statement.
    const LONG_READ: &str =
        "RETURN 1; MATCH (a:F)-[:R]->(b:F)-[:R]->(c:F)-[:R]->(d:F) RETURN d.id;";
    const LANDMARK: &str = r"expr\r?\n1\r?\n\r?\nRows: 1 \| Elapsed: ";
    session
        .send_line(LONG_READ)
        .unwrap_or_else(|e| panic!("failed to send the two-statement line: {e}"));
    session
        .expect(Regex(LANDMARK))
        .unwrap_or_else(|e| panic!("timed out waiting for the landmark statement's result: {e}"));

    // No sleep, and none is needed: the press is now ordered by the shell itself rather than by
    // hoping this test is slower than the child.
    //
    // The landmark's own footer proves `dispatch_pending_statements` finished the FIRST of the two
    // statements and is looping to dispatch the second. It does NOT prove the second is registered
    // yet -- `control.clear(generation)` for the landmark runs BEFORE `write_rendered_table` flushes
    // the footer matched above, so at this exact instant the registry slot is EMPTY. A press landing
    // there used to fire nothing at all (`cancel_running` is inert on an empty slot) and be dropped,
    // leaving the long read to run uncancelled -- 18.4s of engine time on an idle host for this
    // fixture, before rendering 1,048,576 rows. That is what the 250ms sleep here used to paper over,
    // and it was explicitly not a happens-before relationship.
    //
    // `dispatch_line` now holds a `ControlRegistry::begin_line_dispatch` guard for its whole extent,
    // so a press arriving anywhere in this window is latched and delivered to the line's next
    // statement -- registered `TerminalCancelled` with its token already fired, identical to a press
    // landing in the publish-to-spawn gap. Since the shell cannot reach its next `readline` without
    // first dispatching the long read, and the guard is released only after that, the press cannot
    // miss: this is an ordering guarantee, not a timing margin.

    // A real SIGINT.
    session
        .send("\x03")
        .unwrap_or_else(|e| panic!("failed to send Ctrl-C during the long embedded read: {e}"));

    let caps_recovery = session
        .expect(Regex(r"grax> "))
        .unwrap_or_else(|e| panic!("timed out waiting for the recovery prompt after Ctrl-C: {e}"));
    let recovery_text = String::from_utf8_lossy(caps_recovery.as_bytes());
    assert!(
        !recovery_text.contains("Rows: "),
        "expected the long statement to be cancelled, not completed, got: {recovery_text:?}"
    );
    assert!(
        !recovery_text.contains("error:"),
        "expected cancellation to be silent (CancellationWon), not reported as an error, got: \
         {recovery_text:?}"
    );
    assert!(
        !recovery_text.contains("failed to install the Ctrl-C handler"),
        "expected no second SIGINT handler installation attempt anywhere in this span, got: \
         {recovery_text:?}"
    );

    // The shell recovers to a usable prompt.
    session
        .send_line("RETURN 2;")
        .unwrap_or_else(|e| panic!("failed to send the recovery statement: {e}"));
    session
        .expect(Regex(r"expr\r?\n2\r?\n"))
        .unwrap_or_else(|e| panic!("timed out waiting for the recovery statement's result: {e}"));

    session
        .send_line(":quit")
        .unwrap_or_else(|e| panic!("failed to send :quit: {e}"));
    session.expect(Eof).unwrap_or_else(|e| {
        panic!("timed out waiting for exit after the cancelled statement: {e}")
    });
    let status = session
        .get_process()
        .wait()
        .unwrap_or_else(|e| panic!("failed to wait for the grax child process: {e}"));
    assert!(
        matches!(status, WaitStatus::Exited(_, 0)),
        "expected a clean exit(0) after a cancelled statement, got {status:?}"
    );

    remote_handle
        .join()
        .expect("loopback server thread must not panic");
    drop(session);
    fanout_authority.checked_cleanup().unwrap();
    let _ = std::fs::remove_file(&history_path);
}

/// Phase 6 Slice 5, sub-slice 5e, Story 15 (**completes AC7**): one real PTY session walks the whole
/// cross-mode lifecycle -- cancel a genuinely blocked remote request, recover the prompt, switch to
/// embedded and execute successfully, switch to a FRESH remote target and execute successfully, then
/// exit via Ctrl-D -- proving a cancellation leaves both switching and shutdown request-quiescent.
///
/// The three legs return three DISTINCT values (the abandoned target prints nothing at all, embedded
/// returns 7, the second remote target returns 99). Distinctness is what makes "both later statements
/// succeed through fresh generations" non-vacuous: a stale render, a mis-routed statement, or a
/// resurrected earlier generation would surface the wrong NUMBER, not merely the wrong row count.
///
/// Two fixture signals carry the whole test's ordering; there are no sleeps and no timing assertions:
///
/// - `received` before the Ctrl-C proves the request was genuinely DISPATCHED. It cannot fire until a
///   complete request body has been parsed, and `mark_dispatched()` is claimed before any request
///   byte is written at all, so a `received` receipt implies dispatch already happened.
/// - `closed` before the FIRST switch is the story's own "the abandoned fixture has already observed
///   closure before either switch" clause. The fixture decrements `active_connections` BEFORE
///   signalling `closed`, so the receipt is a real happens-before rather than a hopeful sleep -- and
///   `active_connections` is asserted to read exactly zero at that point.
///
/// Default `TERM` (`xterm`), like the landed remote-read Ctrl-C test: the only Ctrl-C here is sent
/// while a statement is executing, so `rustyline` is not reading and `ISIG` is irrelevant. No idle
/// Ctrl-C is sent, so this test needs none of `TERM=dumb`'s machinery.
#[test]
fn terminal_cancellation_leaves_switching_and_shutdown_request_quiescent() {
    use std::sync::atomic::Ordering;

    // Remote target A: stalls once (the request this test cancels), and is never revisited -- its
    // audit accept turns any later connection to it into an immediate failure.
    let (abandoned_url, received_rx, closed_rx, _accepted, active_connections, abandoned_handle) =
        start_stall_then_audit_loopback_server(1);

    // Remote target B: a fresh target, reached only after the embedded leg.
    let fresh_response = grax_wire::WireResponse {
        handle: None,
        effective_deadline: None,
        format_version: grax_wire::WireVersion::CURRENT,
        body: grax_wire::WireResponseBody::Rows {
            columns: vec!["fresh".to_string()],
            rows: vec![vec![grax_wire::WireCell::Int(99)]],
            stats: grax_wire::WireStats { rows_returned: 1 },
        },
    };
    let (fresh_url, fresh_handle) = start_single_read_loopback_server(&fresh_response);

    let (embedded_authority, embedded_path) = temporary_database("quiescent-switch-embedded-db");
    let history_path = tmp("quiescent-switch-history");

    let mut command = Command::new(env!("CARGO_BIN_EXE_grax"));
    command.args(["connect", &abandoned_url]);
    command.env("GRAX_HISTORY_FILE", &history_path);
    let mut session = spawn_grax_pty(command);

    session
        .expect("grax> ")
        .unwrap_or_else(|e| panic!("timed out waiting for the initial prompt: {e}"));

    // --- Leg 1: a genuinely blocked remote read, cancelled. -------------------------------------
    session
        .send_line("RETURN 1;")
        .unwrap_or_else(|e| panic!("failed to send the blocked remote read: {e}"));
    pump_pty_to_flush_pending_send(&mut session);
    received_rx
        .recv_timeout(EXPECT_TIMEOUT)
        .unwrap_or_else(|e| panic!("the abandoned fixture never observed the request: {e}"));

    session
        .send("\x03")
        .unwrap_or_else(|e| panic!("failed to send Ctrl-C during the blocked remote read: {e}"));

    let caps_recovered = session.expect(Regex(r"grax> ")).unwrap_or_else(|e| {
        panic!("timed out waiting for the prompt recovered after cancellation: {e}")
    });
    let recovered_text = String::from_utf8_lossy(caps_recovered.as_bytes()).to_string();
    assert!(
        !recovered_text.contains("Rows:") && !recovered_text.contains("Elapsed:"),
        "a cancelled remote read must print no column, row, or footer at all, got: \
         {recovered_text:?}"
    );

    // The story's own clause: the abandoned fixture has observed closure BEFORE either switch.
    closed_rx
        .recv_timeout(EXPECT_TIMEOUT)
        .unwrap_or_else(|e| panic!("the abandoned fixture never observed closure: {e}"));
    assert_eq!(
        active_connections.load(Ordering::SeqCst),
        0,
        "the abandoned request's connection must be fully released before any switch"
    );

    // --- Leg 2: switch to embedded and execute successfully. ------------------------------------
    session
        .send_line(format!(":open {}", embedded_path.to_str().unwrap()))
        .unwrap_or_else(|e| panic!("failed to send :open over the PTY: {e}"));
    let caps_open = session
        .expect(Regex(r"grax> "))
        .unwrap_or_else(|e| panic!("timed out waiting for the prompt after :open: {e}"));
    let open_text = String::from_utf8_lossy(caps_open.as_bytes()).to_string();
    assert!(
        !open_text.contains("failed to install the Ctrl-C handler"),
        "switching after a cancellation must not attempt a second SIGINT-handler installation, \
         got: {open_text:?}"
    );
    assert!(
        !open_text.contains("error:"),
        "switching to embedded after a cancellation must not report an error, got: {open_text:?}"
    );
    // The prompt proves raw mode was ENTERED; it does not prove the read() call that will consume
    // RETURN 7 below has actually happened yet (this exact test was one of two real reproductions
    // under genuine full-workspace contention -- see `confirm_readline_is_reading`'s own doc comment).
    confirm_readline_is_reading(&mut session);

    session
        .send_line("RETURN 7;")
        .unwrap_or_else(|e| panic!("failed to send the embedded statement: {e}"));
    session
        .expect(Regex(r"expr\r?\n7\r?\n"))
        .unwrap_or_else(|e| panic!("timed out waiting for the embedded result: {e}"));
    // Consume this statement's OWN following prompt before sending the next command (round-1 review
    // finding). Without this, the `expect` after `:connect` below would immediately match this stale
    // prompt, so `connect_text` would be a transcript from BEFORE the switch and its
    // second-handler/diagnostic assertions would be inspecting the wrong window entirely.
    session.expect(Regex(r"grax> ")).unwrap_or_else(|e| {
        panic!("timed out waiting for the prompt after the embedded result: {e}")
    });

    // --- Leg 3: switch to a FRESH remote target and execute successfully. -----------------------
    session
        .send_line(format!(":connect {fresh_url}"))
        .unwrap_or_else(|e| panic!("failed to send :connect over the PTY: {e}"));
    let caps_connect = session
        .expect(Regex(r"grax> "))
        .unwrap_or_else(|e| panic!("timed out waiting for the prompt after :connect: {e}"));
    let connect_text = String::from_utf8_lossy(caps_connect.as_bytes()).to_string();
    assert!(
        !connect_text.contains("failed to install the Ctrl-C handler"),
        "the second switch must not attempt a second SIGINT-handler installation either, got: \
         {connect_text:?}"
    );
    // Same handshake as after the first switch above -- the risk is identical at every readline
    // boundary a target switch creates.
    confirm_readline_is_reading(&mut session);

    session
        .send_line("RETURN 1;")
        .unwrap_or_else(|e| panic!("failed to send the fresh remote statement: {e}"));
    session
        .expect(Regex(r"fresh\r?\n99\r?\n"))
        .unwrap_or_else(|e| panic!("timed out waiting for the fresh remote result: {e}"));
    // Likewise consumed, so the Ctrl-D below is genuinely delivered at a FRESH, empty prompt (which is
    // what makes it an Eof-at-empty-accumulator exit) and so `exit_text` is the post-Ctrl-D transcript
    // rather than one that already contained this statement's prompt.
    session.expect(Regex(r"grax> ")).unwrap_or_else(|e| {
        panic!("timed out waiting for the prompt after the fresh remote result: {e}")
    });

    // --- Leg 4: Ctrl-D shuts down cleanly, with no live worker or request. ----------------------
    session
        .send("\x04")
        .unwrap_or_else(|e| panic!("failed to send Ctrl-D: {e}"));
    let caps_exit = session
        .expect(Eof)
        .unwrap_or_else(|e| panic!("timed out waiting for exit after Ctrl-D: {e}"));
    let exit_text = String::from_utf8_lossy(caps_exit.as_bytes()).to_string();
    assert!(
        !exit_text.contains("error:"),
        "Ctrl-D after a cancellation and two switches must shut down without any error \
         diagnostic (in particular no worker panic and no failed scheduler join), got: \
         {exit_text:?}"
    );

    let status = session
        .get_process()
        .wait()
        .unwrap_or_else(|e| panic!("failed to wait for the grax child process: {e}"));
    assert!(
        matches!(status, WaitStatus::Exited(_, 0)),
        "expected a clean exit(0) after cancel + two switches + Ctrl-D, got {status:?}"
    );

    drop(session);
    // The client has genuinely exited, so no further connection can arrive: the abandoned fixture's
    // trailing audit accept is unblocked with the sentinel (it would panic on a genuinely stray
    // connection instead), and both fixture threads are joined.
    send_audit_sentinel(&abandoned_url);
    abandoned_handle
        .join()
        .expect("the abandoned loopback server thread must not panic");
    fresh_handle
        .join()
        .expect("the fresh loopback server thread must not panic");
    embedded_authority.checked_cleanup().unwrap();
    let _ = std::fs::remove_file(&history_path);
}

/// Phase 6 Slice 6, sub-slice 6c, Story 7 (AC6): a real PTY session, started via `open`, reaches
/// every command a gap analysis of this crate's own existing tests found NEVER dispatched
/// interactively before this pass -- `:index-job`, `:create-index`, `:drop-index`, `:explain`
/// (sugar), `:profile` (sugar), and `:commit` -- plus toggles `:timing` and inspects `:help`, all
/// from one continuous session, closing AC6's "toggle timing", "inspect help", and "reach
/// representative administration/plan/transaction commands" clauses together with the "truthful
/// timing/plan wording" clause: `:explain` is proven to genuinely NOT execute (a following `MATCH`
/// finds nothing) and `:profile` is proven to genuinely execute (a following `MATCH`, after
/// `:commit`, finds the row) -- live, in a real terminal, not merely asserted from the help text's
/// own wording. `:timing off` is set early and never re-enabled, so every later table/plan render in
/// this session is fully deterministic (no `Elapsed`/`... elapsed` segment to account for).
#[test]
fn terminal_open_session_reaches_administration_plan_and_transaction_commands_and_exits_cleanly() {
    let (authority, path) = temporary_database("pty-inventory-open");
    let history_path = tmp("pty-inventory-open-history");

    let mut command = Command::new(env!("CARGO_BIN_EXE_grax"));
    command.args(["open", path.to_str().unwrap()]);
    command.env("GRAX_HISTORY_FILE", &history_path);
    let mut session = spawn_grax_pty(command);

    session
        .expect("grax> ")
        .unwrap_or_else(|e| panic!("timed out waiting for the initial prompt: {e}"));

    // --- Toggle timing, and prove the toggle is truthful on a real read. -----------------------
    session
        .send_line(":timing off")
        .unwrap_or_else(|e| panic!("failed to send :timing off: {e}"));
    session
        .expect("grax> ")
        .unwrap_or_else(|e| panic!("timed out waiting for the prompt after :timing off: {e}"));

    session
        .send_line("RETURN 1;")
        .unwrap_or_else(|e| panic!("failed to send RETURN 1;: {e}"));
    session
        .expect(Regex(r"expr\r?\n1\r?\n"))
        .unwrap_or_else(|e| panic!("timed out waiting for RETURN 1;'s own row content: {e}"));
    let captured = session
        .expect("grax> ")
        .unwrap_or_else(|e| panic!("timed out waiting for the prompt after RETURN 1;: {e}"));
    let footer = String::from_utf8_lossy(captured.before()).into_owned();
    assert!(
        footer.contains("Rows: 1") && !footer.contains("Elapsed"),
        "expected :timing off to genuinely suppress Elapsed on a real read, got: {footer:?}"
    );

    // --- Inspect help: anchor on the LAST help line so nothing is left unconsumed in the buffer
    // (Pass P5's own documented lesson: a partial fence anchor leaves the rest of the help text and
    // its own trailing prompt unconsumed, which a later bare `.expect("grax> ")` would then match
    // instead of a fresh one). ---------------------------------------------------------------------
    session
        .send_line(":help")
        .unwrap_or_else(|e| panic!("failed to send :help: {e}"));
    session
        .expect(Regex(r"rollback - discard the active transaction\r?\n"))
        .unwrap_or_else(|e| panic!("timed out waiting for :help's own final line: {e}"));
    session
        .expect("grax> ")
        .unwrap_or_else(|e| panic!("timed out waiting for the prompt after :help: {e}"));

    // --- Administration: :create-index, :index-job, :drop-index. ---------------------------------
    session
        .send_line(":create-index Marker name")
        .unwrap_or_else(|e| panic!("failed to send :create-index: {e}"));
    session
        .expect(Regex(r"Job 0: index_id=0 generation=0 state=BUILDING\r?\n"))
        .unwrap_or_else(|e| {
            panic!("timed out waiting for :create-index's own deterministic registration line: {e}")
        });
    session
        .expect("grax> ")
        .unwrap_or_else(|e| panic!("timed out waiting for the prompt after :create-index: {e}"));

    // A background scheduler tick can race this lookup and advance job 0 from BUILDING to ONLINE
    // between registration and this query (round-1 review finding, confirmed against
    // `local_open_dispatch.rs`'s own established `assert_embedded_index_job_line_valid` precedent,
    // which accepts either state for exactly this reason) -- pin the durable identity fields
    // (job_id/kind/index_id/generation/label/property), which registration guarantees regardless of
    // scheduler timing, and accept either legal state rather than asserting a specific one.
    session
        .send_line(":index-job 0")
        .unwrap_or_else(|e| panic!("failed to send :index-job 0: {e}"));
    session
        .expect(Regex(
            r#"Job 0: kind=CREATE index_id=0 generation=0 label="Marker" property="name" state=(BUILDING|ONLINE)"#,
        ))
        .unwrap_or_else(|e| panic!("timed out waiting for :index-job 0's own real record: {e}"));
    session
        .expect("grax> ")
        .unwrap_or_else(|e| panic!("timed out waiting for the prompt after :index-job 0: {e}"));

    session
        .send_line(":drop-index Marker name")
        .unwrap_or_else(|e| panic!("failed to send :drop-index: {e}"));
    session
        .expect(Regex(r"Job 1: index_id=0 generation=\d+ state=\w+\r?\n"))
        .unwrap_or_else(|e| {
            panic!("timed out waiting for :drop-index's own registration line: {e}")
        });
    session
        .expect("grax> ")
        .unwrap_or_else(|e| panic!("timed out waiting for the prompt after :drop-index: {e}"));

    // --- Plan commands: :explain never executes, :profile (inside :begin/:commit) does. ----------
    session
        .send_line(":explain CREATE (m:Marker) RETURN m;")
        .unwrap_or_else(|e| panic!("failed to send :explain: {e}"));
    session
        .expect(Regex(r"Create\[\d+\]"))
        .unwrap_or_else(|e| panic!("timed out waiting for :explain's own rendered plan tree: {e}"));
    session
        .expect("grax> ")
        .unwrap_or_else(|e| panic!("timed out waiting for the prompt after :explain: {e}"));

    session
        .send_line("MATCH (m:Marker) RETURN m;")
        .unwrap_or_else(|e| panic!("failed to send the post-:explain MATCH: {e}"));
    let captured = session.expect("grax> ").unwrap_or_else(|e| {
        panic!("timed out waiting for the prompt after the post-:explain MATCH: {e}")
    });
    let post_explain = String::from_utf8_lossy(captured.before()).into_owned();
    assert!(
        post_explain.contains("Rows: 0"),
        ":explain must never execute -- expected no :Marker node to exist yet, got: \
         {post_explain:?}"
    );

    session
        .send_line(":begin")
        .unwrap_or_else(|e| panic!("failed to send :begin: {e}"));
    session
        .expect("grax> ")
        .unwrap_or_else(|e| panic!("timed out waiting for the prompt after :begin: {e}"));

    session
        .send_line(":profile CREATE (m:Marker) RETURN m;")
        .unwrap_or_else(|e| panic!("failed to send :profile: {e}"));
    session
        .expect(Regex(r"Create\[\d+\]"))
        .unwrap_or_else(|e| panic!("timed out waiting for :profile's own rendered plan tree: {e}"));
    session
        .expect("grax> ")
        .unwrap_or_else(|e| panic!("timed out waiting for the prompt after :profile: {e}"));

    session
        .send_line(":commit")
        .unwrap_or_else(|e| panic!("failed to send :commit: {e}"));
    session
        .expect("grax> ")
        .unwrap_or_else(|e| panic!("timed out waiting for the prompt after :commit: {e}"));

    session
        .send_line("MATCH (m:Marker) RETURN m;")
        .unwrap_or_else(|e| panic!("failed to send the post-:commit MATCH: {e}"));
    let captured = session.expect("grax> ").unwrap_or_else(|e| {
        panic!("timed out waiting for the prompt after the post-:commit MATCH: {e}")
    });
    let post_commit = String::from_utf8_lossy(captured.before()).into_owned();
    assert!(
        post_commit.contains("Rows: 1"),
        ":profile followed by :commit must genuinely execute and persist -- expected the :Marker \
         node to exist now, got: {post_commit:?}"
    );

    session
        .send_line(":quit")
        .unwrap_or_else(|e| panic!("failed to send :quit over the PTY: {e}"));
    session
        .expect(Eof)
        .unwrap_or_else(|e| panic!("timed out waiting for the grax process to exit: {e}"));

    let status = session
        .get_process()
        .wait()
        .unwrap_or_else(|e| panic!("failed to wait for the grax child process: {e}"));
    assert!(
        matches!(status, WaitStatus::Exited(_, 0)),
        "expected a clean exit(0) after the full administration/plan/transaction walk, got \
         {status:?}"
    );

    drop(session);
    authority.checked_cleanup().unwrap();
    let _ = std::fs::remove_file(&history_path);
}

/// Phase 6 Slice 6, sub-slice 6c, Story 7 (AC6): a real PTY session, started via `connect`, proves
/// the approved embedded-mode transaction diagnostic (`transaction_capability_diagnostic`'s own
/// exact text) live on the terminal for all three of `:begin`/`:commit`/`:rollback` -- this exact
/// message already has piped-only proof
/// (`local_open_dispatch.rs::remote_transaction_control_is_refused_with_the_exact_approved_message_and_the_session_stays_usable`,
/// `remote_full_surface.rs::begin_commit_rollback_are_rejected_with_no_request_and_no_transaction_state`);
/// this test is the one genuinely new real-terminal proof of it. A real read after the three
/// rejections proves the session recovered and stayed usable.
#[test]
fn terminal_connect_session_reports_the_exact_embedded_mode_diagnostic_for_every_transaction_command_and_recovers(
) {
    let response = grax_wire::WireResponse {
        handle: None,
        effective_deadline: None,
        format_version: grax_wire::WireVersion::CURRENT,
        body: grax_wire::WireResponseBody::Rows {
            columns: vec!["n".to_string()],
            rows: vec![vec![grax_wire::WireCell::Int(7)]],
            stats: grax_wire::WireStats { rows_returned: 1 },
        },
    };
    let (url, handle) = start_single_read_loopback_server(&response);
    let history_path = tmp("pty-inventory-connect-history");

    let mut command = Command::new(env!("CARGO_BIN_EXE_grax"));
    command.args(["connect", &url]);
    command.env("GRAX_HISTORY_FILE", &history_path);
    let mut session = spawn_grax_pty(command);

    session
        .expect("grax> ")
        .unwrap_or_else(|e| panic!("timed out waiting for the initial prompt: {e}"));

    const EXACT_DIAGNOSTIC: &str =
        r"error: transactions require embedded mode \(`grax open`\)\r?\n";

    for command_text in [":begin", ":commit", ":rollback"] {
        session
            .send_line(command_text)
            .unwrap_or_else(|e| panic!("failed to send {command_text}: {e}"));
        session.expect(Regex(EXACT_DIAGNOSTIC)).unwrap_or_else(|e| {
            panic!("timed out waiting for {command_text}'s own exact diagnostic: {e}")
        });
        session.expect("grax> ").unwrap_or_else(|e| {
            panic!("timed out waiting for the prompt after {command_text}: {e}")
        });
    }

    // Recovery: a real read against the live loopback target still works after all three
    // rejections.
    session
        .send_line("RETURN 7;")
        .unwrap_or_else(|e| panic!("failed to send the recovery read: {e}"));
    session.expect(Regex(r"n\r?\n7\r?\n")).unwrap_or_else(|e| {
        panic!("timed out waiting for the recovery read's own row content: {e}")
    });
    session.expect("grax> ").unwrap_or_else(|e| {
        panic!("timed out waiting for the prompt after the recovery read: {e}")
    });

    session
        .send_line(":quit")
        .unwrap_or_else(|e| panic!("failed to send :quit over the PTY: {e}"));
    session
        .expect(Eof)
        .unwrap_or_else(|e| panic!("timed out waiting for the grax process to exit: {e}"));

    let status = session
        .get_process()
        .wait()
        .unwrap_or_else(|e| panic!("failed to wait for the grax child process: {e}"));
    assert!(
        matches!(status, WaitStatus::Exited(_, 0)),
        "expected a clean exit(0) after three rejected transaction commands and a recovery read, \
         got {status:?}"
    );

    drop(session);
    handle
        .join()
        .expect("loopback server thread must not panic");
    let _ = std::fs::remove_file(&history_path);
}

/// Phase 6 Slice 8, sub-slice 8b, Story 5: canonical acceptance witness for AC8b-9, composing four
/// already-proven interactive mechanisms in one serialized PTY session -- multi-line entry, real
/// history recall, structurally ready running-query Ctrl-C cancellation plus recovery, and Ctrl-D
/// exit -- rather than reimplementing any of their synchronization. Each phase reuses the exact
/// idiom its own dedicated detailed regression established: no fixed sleep, no stale-prompt match,
/// no editing-only Ctrl-C, no skip logic, and no retry anywhere in this test.
mod phase6_gate {
    use super::*;

    /// Best-effort, never-panicking variant of `send_audit_sentinel`, used only by
    /// `interactive_smoke`'s unwind-safe teardown path (see that function's own comment): a
    /// connection attempt to a fixture whose thread has already exited normally and closed its
    /// listener fails harmlessly (`ECONNREFUSED`) and is silently ignored, unlike the
    /// success-path-only `send_audit_sentinel`, which `.expect()`s every step because a genuine
    /// failure there is a real defect worth panicking on.
    fn try_send_sentinel(url: &str) {
        use std::io::Write as _;
        let Some(addr) = url.strip_prefix("http://") else {
            return;
        };
        if let Ok(mut sentinel) = std::net::TcpStream::connect(addr) {
            let _ = sentinel.write_all(AUDIT_SENTINEL);
            let _ = sentinel.flush();
        }
    }

    #[test]
    fn interactive_smoke() {
        let (authority, path) = temporary_database("phase6-interactive-smoke-db");
        let history_path = tmp("phase6-interactive-smoke-history");

        let mut command = Command::new(env!("CARGO_BIN_EXE_grax"));
        command.args(["open", path.to_str().unwrap()]);
        command.env("GRAX_HISTORY_FILE", &history_path);
        let mut session = spawn_grax_pty(command);

        let recovery_response = grax_wire::WireResponse {
            handle: None,
            effective_deadline: None,
            format_version: grax_wire::WireVersion::CURRENT,
            body: grax_wire::WireResponseBody::Rows {
                columns: vec!["expr".to_string()],
                rows: vec![vec![grax_wire::WireCell::Int(4)]],
                stats: grax_wire::WireStats { rows_returned: 1 },
            },
        };
        let (url, received_rx, closed_rx, _accepted_count, _active_connections, handle) =
            start_stall_then_serve_loopback_server(1, &recovery_response);

        // Codex review round 3 finding: this repository's gate also runs
        // `cargo test -p grax-cli --all-targets -- --test-threads=1` (`xtask/src/main.rs`), where
        // -- unlike `cargo nextest`, which gives every test its own process -- every test in this
        // binary shares ONE process. A panic anywhere in the body below, if it unwound past a
        // success-tail-only cleanup, would leak the fixture's server thread (blocked in whatever
        // `accept()`/read call it had reached) for the remainder of THAT process's lifetime,
        // across every later test case in this file. `catch_unwind` lets teardown run
        // unconditionally, on every exit path, before any panic is allowed to propagate.
        let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            run_interactive_smoke_body(&mut session, &url, &received_rx, &closed_rx);
        }));

        // Unwind-safe teardown, run regardless of `outcome`. Order matters: kill/reap the PTY
        // child FIRST (`drop(session)` -- a no-op if the body already did its own explicit
        // `wait()` on the success path, but on a panic this is what closes any connection the
        // child still holds mid-stall, unblocking the fixture's `block_until_peer_closes`). Then
        // send up to three best-effort sentinel connections: the maximum number of `accept()`
        // calls THIS specific fixture (`stall_cycles = 1` => one stall slot, one "last"-response
        // slot, one audit slot) can ever make, so regardless of which of those three the
        // fixture's thread is currently blocked in when a panic unwinds through it, sending three
        // is guaranteed to drain all of them (any sent beyond what the thread still needs fail
        // harmlessly once its listener has already closed) and let it finish. Then join it --
        // but (Codex review round 4 finding) the join's OWN result must not be unconditionally
        // discarded: on the successful path (`outcome` is `Ok`), the fixture's audit accept
        // panicking on a genuinely unexpected extra connection is exactly the real regression
        // this fixture's own design exists to catch (see `start_stall_then_serve_loopback_server`'s
        // doc comment), and silently swallowing that would let a real bug pass. Only on the
        // unwind path is the join result allowed to be ignored, since teardown's own best-effort
        // sentinel flood can legitimately make the fixture's internal threads panic on their own
        // (already anticipated and accepted -- see this function's own comment above), and the
        // original body panic must be what actually propagates, not that internal noise.
        drop(session);
        try_send_sentinel(&url);
        try_send_sentinel(&url);
        try_send_sentinel(&url);
        let fixture_outcome = handle.join();

        let cleanup_outcome =
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| authority.checked_cleanup()));
        let _ = std::fs::remove_file(&history_path);

        match outcome {
            Err(panic_payload) => std::panic::resume_unwind(panic_payload),
            Ok(()) => {
                fixture_outcome.expect("loopback server thread must not panic");
                cleanup_outcome
                    .expect("temporary database cleanup must not panic")
                    .unwrap();
            }
        }
    }

    fn run_interactive_smoke_body(
        session: &mut OsSession,
        url: &str,
        received_rx: &std::sync::mpsc::Receiver<()>,
        closed_rx: &std::sync::mpsc::Receiver<()>,
    ) {
        session
            .expect("grax> ")
            .unwrap_or_else(|e| panic!("timed out waiting for the initial prompt: {e}"));

        // --- Phase 1: multi-line entry. Same idiom as
        // `terminal_history_recalls_single_line_then_multi_line_statements_in_one_session`'s own AC2
        // half -- the first physical line has no terminator, so `dispatch_line` never records or
        // dispatches anything yet; "grax> " here is used only as a presence gate confirming the
        // continuation prompt was reached before the second physical line is sent.
        session
            .send_line("RETURN")
            .unwrap_or_else(|e| panic!("failed to send the first physical line: {e}"));
        session
            .expect("grax> ")
            .unwrap_or_else(|e| panic!("timed out waiting for the continuation prompt: {e}"));
        session
            .send_line("1;")
            .unwrap_or_else(|e| panic!("failed to send the second physical line: {e}"));
        session
            .expect(Regex(r"expr\r?\n1\r?\n"))
            .unwrap_or_else(|e| {
                panic!("timed out waiting for the multi-line statement's result: {e}")
            });

        // A fence (`:help`) drained through its own trailing prompt, exactly like the established
        // multi-line precedent, so the up-arrow below cannot land on an already-buffered prompt.
        session
            .send_line(":help")
            .unwrap_or_else(|e| panic!("failed to send the fence after multi-line entry: {e}"));
        session
            .expect(Regex(r":quit - exit the shell\r?\n"))
            .unwrap_or_else(|e| panic!("fence timed out after multi-line entry: {e}"));
        settle_after_help_fence(session);

        // --- Phase 2: real history recall. One Up-arrow recalls the just-dispatched multi-line
        // statement (rustyline records it as one entry, its physical lines joined by '\n' and its
        // terminator restored); Enter with no further typing resubmits it verbatim.
        session
            .send("\x1b[A")
            .unwrap_or_else(|e| panic!("failed to send up-arrow for history recall: {e}"));
        session
            .send_line("")
            .unwrap_or_else(|e| panic!("failed to send enter for history recall: {e}"));
        session
            .expect(Regex(r"expr\r?\n1\r?\n"))
            .unwrap_or_else(|e| {
                panic!("timed out waiting for the recalled statement's result: {e}")
            });

        // A fence (`:help`) drained through its own trailing prompt, exactly like the fence
        // between phases 1 and 2: without it, the `:connect` switch below sends its own next line
        // right after a prompt that was ALREADY buffered from this recall's own result, and
        // `.expect("grax> ")` after `:connect` would match that stale, already-buffered prompt
        // instead of waiting for the genuine post-`:connect` one -- letting "RETURN 3;" race the
        // child's own processing of `:connect` (this exact bug was reproduced empirically: the
        // fixture's `received` channel timed out because the request never actually arrived).
        session
            .send_line(":help")
            .unwrap_or_else(|e| panic!("failed to send the fence after history recall: {e}"));
        session
            .expect(Regex(r":quit - exit the shell\r?\n"))
            .unwrap_or_else(|e| panic!("fence timed out after history recall: {e}"));
        settle_after_help_fence(session);

        // --- Phase 3: a mid-session switch to a remote target, then structurally ready
        // running-query Ctrl-C cancellation, then recovery. `:connect` itself needs no
        // confirmation output of its own (established by
        // `connect_switches_target_and_next_statement_runs_on_it`); the presence-gated prompt
        // wait below only confirms it has been processed before the next line is sent.
        //
        // A genuine structural readiness proof is used here, not the embedded
        // landmark-on-one-physical-line technique: that embedded idiom only proves the shell is
        // past `readline` in cooked mode, which is NOT sufficient on its own -- a real Ctrl-C
        // could still land while the statement is merely `Pending` (published but not yet
        // running), latching a pre-cancellation rather than cancelling genuinely running work
        // (Codex review round 1 finding on this pass; `terminal_sigint_cancels_a_statement_
        // inside_an_active_transaction_and_shell_recovers`'s own doc comment independently
        // documents this same embedded-PTY limitation and defers the stronger guarantee to a
        // non-PTY facade test). `start_stall_then_serve_loopback_server`'s own `received` signal
        // instead cannot fire until the fixture has read a COMPLETE request body, which proves
        // `mark_dispatched()` already succeeded server-side (claimed before any request byte is
        // even written) -- a genuine proof the request is dispatched, genuinely Running, and its
        // complete body has reached the server while the server withholds a response, strictly
        // after real work began. (Codex review round 2 wording finding: receipt of the complete
        // body does not, by itself, prove the CLIENT has already returned from its own
        // `write_request` call and entered `read_response` -- the OS/network layer can deliver
        // every byte to the server while the client's own write call is still completing. What it
        // does prove, and what this rendezvous actually relies on, is the worker-side fact that
        // matters: `mark_dispatched()` already succeeded and the statement is genuinely Running,
        // not `Pending`.) This is the same fixture and reasoning
        // `terminal_remote_read_ctrl_c_recovers_the_prompt_and_the_server_observes_closure`
        // already establishes.
        session
            .send_line(format!(":connect {url}"))
            .unwrap_or_else(|e| panic!("failed to send the mid-session :connect switch: {e}"));
        session
            .expect("grax> ")
            .unwrap_or_else(|e| panic!("timed out waiting for the prompt after :connect: {e}"));

        session
            .send_line("RETURN 3;")
            .unwrap_or_else(|e| panic!("failed to send the long-blocked remote read: {e}"));
        pump_pty_to_flush_pending_send(session);

        received_rx
            .recv_timeout(EXPECT_TIMEOUT)
            .unwrap_or_else(|e| panic!("the fixture never observed the complete request: {e}"));

        // Genuinely dispatched and Running (the fixture's own `received` signal already proved
        // it): this byte is a real SIGINT the installed handler will route to the registered
        // remote request owner.
        session.send("\x03").unwrap_or_else(|e| {
            panic!("failed to send Ctrl-C during the blocked remote read: {e}")
        });

        let caps_cancel = session.expect(Regex(r"grax> ")).unwrap_or_else(|e| {
            panic!("timed out waiting for the recovery prompt after Ctrl-C on the remote read: {e}")
        });
        let cancelled_span = String::from_utf8_lossy(caps_cancel.as_bytes());
        assert!(
            !cancelled_span.contains("Rows: "),
            "the cancelled remote read must render no result table or footer, got: {cancelled_span:?}"
        );
        assert!(
            !cancelled_span.contains("error:"),
            "the cancelled remote read must produce no error diagnostic, got: {cancelled_span:?}"
        );

        closed_rx
            .recv_timeout(EXPECT_TIMEOUT)
            .unwrap_or_else(|e| panic!("the fixture never observed the connection's closure: {e}"));

        // Recovery: the same shell, over the SAME remote target, accepts and renders a later,
        // differently-valued statement (the fixture's own final, ordinarily served connection).
        session
            .send_line("RETURN 4;")
            .unwrap_or_else(|e| panic!("failed to send the recovery statement: {e}"));
        session
            .expect(Regex(r"expr\r?\n4\r?\n"))
            .unwrap_or_else(|e| {
                panic!("timed out waiting for the recovery statement's result: {e}")
            });

        // --- Phase 4: Ctrl-D exit at a fresh (idle) prompt, same idiom as
        // `terminal_ctrl_d_at_fresh_prompt_exits_cleanly`, exercised here over the
        // remote-connected session phase 3 left behind.
        session.expect("grax> ").unwrap_or_else(|e| {
            panic!("timed out waiting for the prompt after the recovery statement: {e}")
        });
        session
            .send("\x04")
            .unwrap_or_else(|e| panic!("failed to send Ctrl-D: {e}"));
        let caps_exit = session
            .expect(Eof)
            .unwrap_or_else(|e| panic!("timed out waiting for exit after Ctrl-D: {e}"));
        assert!(
            !String::from_utf8_lossy(caps_exit.as_bytes()).contains("error:"),
            "Ctrl-D at a fresh prompt must not print an error, got: {:?}",
            String::from_utf8_lossy(caps_exit.as_bytes())
        );

        let status = session
            .get_process()
            .wait()
            .unwrap_or_else(|e| panic!("failed to wait for the grax child process: {e}"));
        assert!(
            matches!(status, WaitStatus::Exited(_, 0)),
            "expected a clean exit(0) after Ctrl-D at a fresh prompt, got {status:?}"
        );

        // The client process has genuinely exited here on the success path: no further
        // connection can ever arrive from it, so the caller's own unconditional teardown
        // (sentinel + join, run after this function returns either normally or via unwind) is
        // always safe to run immediately afterward.
    }
}

// ====================================================================================================
// Phase 6 Slice 8, sub-slice 8b, Story 10: byte-complete terminal exclusion witnesses (AC8b-10,
// terminal half; folded AC8b-12 -- boundary discovery/filter classification closes once these three
// land alongside Stories 8-9's own four)
// ====================================================================================================

/// DEC private-mode numbers that would take over the whole terminal display: every one of these
/// appearing ANYWHERE in a CSI private-mode sequence's own semicolon-separated parameter list --
/// not merely as its own complete, standalone sequence -- is forbidden. **Round-2 review finding,
/// fixed**: a fixed literal-byte-string list (`b"\x1b[?1049h"`, etc.) misses a combined sequence
/// setting several private modes in one call, e.g. `ESC [ ? 1047 ; 1049 h`, which never appears as
/// any single one of those literal byte strings. Compared as PARSED NUMBERS, not parameter
/// spellings (round-3 review finding: comparing spellings missed an equivalent decimal form like
/// `ESC[?01049h`, a leading zero a real terminal parses identically to `1049`).
const FORBIDDEN_PRIVATE_MODES: &[u32] = &[47, 1047, 1049];

/// If `bytes[i..]` opens a CSI (Control Sequence Introducer) sequence -- either the 7-bit
/// `ESC [` two-byte form or the 8-bit C1 single-byte form `0x9B` (round-3 review finding: the
/// round-1/round-2 versions recognized only the 7-bit form, despite this function's own doc
/// comment claiming "every recognized variant") -- returns the introducer's own byte length (2 or
/// 1).
fn csi_introducer_len(bytes: &[u8], i: usize) -> Option<usize> {
    if bytes[i] == 0x1b && bytes.get(i + 1) == Some(&b'[') {
        Some(2)
    } else if bytes[i] == 0x9B {
        Some(1)
    } else {
        None
    }
}

/// Same idea as [`csi_introducer_len`] for OSC (Operating System Command): `ESC ]` (7-bit) or the
/// C1 single byte `0x9D` (8-bit).
fn osc_introducer_len(bytes: &[u8], i: usize) -> Option<usize> {
    if bytes[i] == 0x1b && bytes.get(i + 1) == Some(&b']') {
        Some(2)
    } else if bytes[i] == 0x9D {
        Some(1)
    } else {
        None
    }
}

/// Same idea as [`csi_introducer_len`] for DCS (Device Control String): `ESC P` (7-bit) or the C1
/// single byte `0x90` (8-bit).
fn dcs_introducer_len(bytes: &[u8], i: usize) -> Option<usize> {
    if bytes[i] == 0x1b && bytes.get(i + 1) == Some(&b'P') {
        Some(2)
    } else if bytes[i] == 0x90 {
        Some(1)
    } else {
        None
    }
}

/// Scans `bytes` for a forbidden alternate-screen/pane-control escape sequence, returning a
/// human-readable description of the first one found. Three forms, each requiring real
/// control-sequence structure (not a literal-byte-string coincidence), each recognized in both its
/// 7-bit (`ESC` + intermediate byte) and 8-bit C1 (single byte) encoding:
/// - **CSI private mode** (`<CSI> ? <params> h` or `l`): parses the full semicolon-separated
///   parameter list AS NUMBERS and matches if ANY entry is in [`FORBIDDEN_PRIVATE_MODES`] --
///   covers a combined sequence setting multiple private modes at once, which no fixed literal
///   byte string can, and an equivalent decimal spelling (a leading zero), which a spelling
///   comparison cannot.
/// - **OSC title control** (`<OSC> 0 ;`, `<OSC> 1 ;`, or `<OSC> 2 ;`): window+icon title, icon
///   name, and window title respectively (round-2 review finding: the round-1 version only
///   recognized `ESC ] 0 ;`).
/// - **DCS** (`<DCS>`): device control string, the tmux pane-passthrough mechanism.
///
/// Ordinary rustyline cursor editing (`ESC [ <n> C/D` cursor movement, `ESC [ K` erase-to-EOL,
/// bracketed-paste-mode toggles `ESC [ ? 2004 h/l`, cursor-visibility `ESC [ ? 25 h/l`, and
/// synchronized-output-mode toggles `ESC [ ? 2026 h/l`, all observed in this suite's own real
/// captured transcripts) uses none of these three forms with one of the forbidden numbers, so none
/// of it is mistakenly flagged.
///
/// Defined outside `mod phase6_boundary` (unlike the tests that consume it), along with its own
/// unit tests below: every name inside that module matches the specification's mandatory
/// `test(/phase6_/)` filter by its own dotted `phase6_boundary::` prefix, and this function's own
/// helper unit tests are not one of the seven approved derived rows -- keeping them outside avoids
/// adding unrelated matches to that filter's result set, mirroring `backend_boundary.rs`'s own
/// `stripper_unit_tests` convention for the identical reason.
fn find_forbidden_tui_sequence(bytes: &[u8]) -> Option<String> {
    let mut i = 0;
    while i < bytes.len() {
        if let Some(intro_len) = csi_introducer_len(bytes, i) {
            if bytes.get(i + intro_len) == Some(&b'?') {
                let params_start = i + intro_len + 1;
                let mut j = params_start;
                while j < bytes.len() && (bytes[j].is_ascii_digit() || bytes[j] == b';') {
                    j += 1;
                }
                if j < bytes.len() && (bytes[j] == b'h' || bytes[j] == b'l') {
                    let params = String::from_utf8_lossy(&bytes[params_start..j]);
                    let forbidden_mode = params.split(';').any(|part| {
                        !part.is_empty()
                            && part
                                .parse::<u32>()
                                .is_ok_and(|n| FORBIDDEN_PRIVATE_MODES.contains(&n))
                    });
                    if forbidden_mode {
                        let whole = String::from_utf8_lossy(&bytes[i..=j]).into_owned();
                        return Some(format!("CSI private-mode sequence {whole:?}"));
                    }
                }
            }
            i += 1;
            continue;
        }
        if let Some(intro_len) = osc_introducer_len(bytes, i) {
            // Parsed as a NUMBER, not a single-digit spelling (round-4 review finding: `OSC 02;`
            // is numerically the same title-control operation as `OSC 2;`, which comparing a
            // single literal digit byte misses).
            let params_start = i + intro_len;
            let mut j = params_start;
            while j < bytes.len() && bytes[j].is_ascii_digit() {
                j += 1;
            }
            if j > params_start && bytes.get(j) == Some(&b';') {
                let code = std::str::from_utf8(&bytes[params_start..j])
                    .ok()
                    .and_then(|s| s.parse::<u32>().ok());
                if let Some(code @ 0..=2) = code {
                    return Some(format!(
                        "OSC title control {} {code} ;",
                        if intro_len == 2 { "ESC ]" } else { "0x9D" },
                    ));
                }
            }
            i += 1;
            continue;
        }
        if dcs_introducer_len(bytes, i).is_some() {
            return Some("DCS (device control string)".to_string());
        }
        i += 1;
    }
    None
}

#[cfg(test)]
mod tui_sequence_unit_tests {
    use super::find_forbidden_tui_sequence;

    #[test]
    fn catches_a_combined_private_mode_sequence() {
        // A single CSI sequence setting BOTH 1047 and 1049 at once -- exactly the shape a fixed
        // literal-byte-string list (round-1 design) could never match, since neither
        // `b"\x1b[?1047h"` nor `b"\x1b[?1049h"` appears verbatim here.
        assert!(find_forbidden_tui_sequence(b"\x1b[?1047;1049h").is_some());
    }

    #[test]
    fn catches_every_osc_title_variant() {
        assert!(find_forbidden_tui_sequence(b"\x1b]0;title\x07").is_some());
        assert!(find_forbidden_tui_sequence(b"\x1b]1;icon\x07").is_some());
        assert!(find_forbidden_tui_sequence(b"\x1b]2;title\x07").is_some());
    }

    /// Round-4 review finding: `OSC 02;` is numerically the same title-control operation as
    /// `OSC 2;`, which comparing a single literal digit byte (rather than the parsed number)
    /// missed.
    #[test]
    fn catches_an_osc_title_control_with_a_leading_zero() {
        assert!(find_forbidden_tui_sequence(b"\x1b]02;title\x07").is_some());
    }

    #[test]
    fn catches_dcs() {
        assert!(find_forbidden_tui_sequence(b"\x1bPtmux;\x1b\\").is_some());
    }

    /// Round-3 review finding: comparing parameter SPELLINGS (not parsed numbers) missed an
    /// equivalent decimal form -- a real terminal parses `01049` identically to `1049`.
    #[test]
    fn catches_a_leading_zero_decimal_parameter() {
        assert!(find_forbidden_tui_sequence(b"\x1b[?01049h").is_some());
    }

    /// Round-3 review finding: the 8-bit C1 single-byte encodings of CSI (`0x9B`), OSC (`0x9D`),
    /// and DCS (`0x90`) are equivalent to the 7-bit `ESC [`/`ESC ]`/`ESC P` forms and were
    /// previously unrecognized entirely, despite this function's own broad "every recognized
    /// terminal-control" claim.
    #[test]
    fn catches_c1_single_byte_encodings() {
        assert!(find_forbidden_tui_sequence(b"\x9B?1049h").is_some());
        assert!(find_forbidden_tui_sequence(b"\x9D0;title\x07").is_some());
        assert!(find_forbidden_tui_sequence(b"\x90tmux;\x1b\\").is_some());
    }

    #[test]
    fn does_not_false_positive_on_ordinary_rustyline_editing() {
        // Cursor movement, erase-to-end-of-line, bracketed-paste-mode toggle,
        // cursor-visibility toggle, and synchronized-output-mode toggle -- all observed in this
        // suite's own real captured transcripts, none of them forbidden.
        for benign in [
            &b"\x1b[6C"[..],
            &b"\x1b[K"[..],
            &b"\x1b[?2004h"[..],
            &b"\x1b[?2004l"[..],
            &b"\x1b[?25h"[..],
            &b"\x1b[?25l"[..],
            &b"\x1b[?2026h"[..],
            &b"\x1b[?2026l"[..],
        ] {
            assert_eq!(
                find_forbidden_tui_sequence(benign),
                None,
                "expected {:?} to be recognized as ordinary, non-forbidden terminal control",
                String::from_utf8_lossy(benign)
            );
        }
    }
}

mod phase6_boundary {
    use super::*;

    /// AC8b-10 (terminal half, credential category): the complete PTY transcript of a
    /// representative interactive session (a help fence, a read, a write, an error, then a clean
    /// Ctrl-D exit), reconstructed byte-for-byte from every intervening `expect()`'s own
    /// `as_bytes()` span alone (which already carries the pre-match content `before()` would --
    /// see `expectrl::Captures::as_bytes()`'s own doc comment) in call order (not sampled or
    /// spot-checked), contains no credential/auth/secret prompt anywhere, and shows exactly the
    /// expected number of prompts --
    /// proving no extra, unscripted read was inserted at any point. Story 9's
    /// `credential_inputs_are_closed` already proves this at the source level (no such code
    /// exists anywhere in `src/`); this is the complementary behavioral proof that no such text
    /// ever actually appears in a real session's own output either.
    #[test]
    fn credential_free_interactive_transcript() {
        let (authority, path) = temporary_database("phase6-boundary-credential-transcript");
        let history_path = tmp("phase6-boundary-credential-transcript-history");

        let mut command = Command::new(env!("CARGO_BIN_EXE_grax"));
        command.args(["open", path.to_str().unwrap()]);
        command.env("GRAX_HISTORY_FILE", &history_path);
        let mut session = spawn_grax_pty(command);

        let mut transcript: Vec<u8> = Vec::new();

        let initial = session
            .expect("grax> ")
            .unwrap_or_else(|e| panic!("timed out waiting for the initial prompt: {e}"));
        transcript.extend_from_slice(initial.as_bytes());

        session
            .send_line(":help")
            .unwrap_or_else(|e| panic!("failed to send :help: {e}"));
        let help = session
            .expect("grax> ")
            .unwrap_or_else(|e| panic!("timed out waiting for the prompt after :help: {e}"));
        transcript.extend_from_slice(help.as_bytes());

        session
            .send_line("RETURN 1;")
            .unwrap_or_else(|e| panic!("failed to send the read statement: {e}"));
        let read = session
            .expect("grax> ")
            .unwrap_or_else(|e| panic!("timed out waiting for the prompt after the read: {e}"));
        transcript.extend_from_slice(read.as_bytes());

        session
            .send_line("CREATE (n:Phase6Boundary) RETURN n;")
            .unwrap_or_else(|e| panic!("failed to send the write statement: {e}"));
        let write = session
            .expect("grax> ")
            .unwrap_or_else(|e| panic!("timed out waiting for the prompt after the write: {e}"));
        transcript.extend_from_slice(write.as_bytes());

        session
            .send_line("RETURN @;")
            .unwrap_or_else(|e| panic!("failed to send the invalid statement: {e}"));
        let error = session
            .expect("grax> ")
            .unwrap_or_else(|e| panic!("timed out waiting for the prompt after the error: {e}"));
        transcript.extend_from_slice(error.as_bytes());

        session
            .send("\x04")
            .unwrap_or_else(|e| panic!("failed to send Ctrl-D: {e}"));
        let exit = session
            .expect(Eof)
            .unwrap_or_else(|e| panic!("timed out waiting for the grax process to exit: {e}"));
        transcript.extend_from_slice(exit.as_bytes());

        let status = session
            .get_process()
            .wait()
            .unwrap_or_else(|e| panic!("failed to wait for the grax child process: {e}"));
        assert!(
            matches!(status, WaitStatus::Exited(_, 0)),
            "expected a clean exit(0) after Ctrl-D at a fresh prompt, got {status:?}"
        );

        let transcript_text = String::from_utf8_lossy(&transcript).into_owned();
        // Shared with `backend_boundary.rs`'s own structural source-level scan
        // (`credential_inputs_are_closed`) via `support::credential_words::find_credential_matches`
        // -- the SAME matcher function, not merely the same word list (round-3 review finding: a
        // bare `.contains()` here and a word-boundary-aware check there could classify the same
        // input two different ways).
        let matches = support_credential_words::find_credential_matches(&transcript_text);
        assert!(
            matches.is_empty(),
            "found a credential/secret-shaped word or phrase in the real byte-complete \
             transcript: {matches:?}, full transcript: {transcript_text:?}"
        );
        let prompt_count = transcript_text.matches("grax> ").count();
        assert_eq!(
            prompt_count, 5,
            "expected exactly five prompts (initial, post-help, post-read, post-write, \
             post-error) -- an extra prompt would mean an unscripted read was inserted \
             somewhere, got transcript: {transcript_text:?}"
        );

        drop(session);
        authority.checked_cleanup().unwrap();
        let _ = std::fs::remove_file(&history_path);
    }

    /// AC8b-10 (terminal half, TUI category): every raw byte emitted across a representative
    /// session exercising ordinary rustyline cursor editing -- typed input, a backspace
    /// correction, and history recall via the Up arrow -- contains no
    /// [`find_forbidden_tui_sequence`] match. Inspects the complete raw byte stream (not the
    /// rendered text alone), so an escape sequence hidden between visible characters cannot slip
    /// past a string-only check.
    #[test]
    fn no_alternate_screen_or_pane_bytes() {
        let (authority, path) = temporary_database("phase6-boundary-no-tui-bytes");
        let history_path = tmp("phase6-boundary-no-tui-bytes-history");

        let mut command = Command::new(env!("CARGO_BIN_EXE_grax"));
        command.args(["open", path.to_str().unwrap()]);
        command.env("GRAX_HISTORY_FILE", &history_path);
        let mut session = spawn_grax_pty(command);

        let mut transcript: Vec<u8> = Vec::new();

        let initial = session
            .expect("grax> ")
            .unwrap_or_else(|e| panic!("timed out waiting for the initial prompt: {e}"));
        transcript.extend_from_slice(initial.as_bytes());

        const RESULT_1: &str = "expr\r?\n1\r?\n";
        const FENCE_PAT: &str = ":quit - exit the shell\r?\n";

        // A mistyped, then corrected, then submitted statement -- exercises ordinary character
        // insertion and backspace-driven cursor/erase editing.
        session
            .send("RETURN 1;WRONG")
            .unwrap_or_else(|e| panic!("failed to send the mistyped statement: {e}"));
        for _ in 0.."WRONG".len() {
            session
                .send("\x7f")
                .unwrap_or_else(|e| panic!("failed to send a backspace correction: {e}"));
        }
        session
            .send_line("")
            .unwrap_or_else(|e| panic!("failed to submit the corrected statement: {e}"));
        let corrected = session.expect(Regex(RESULT_1)).unwrap_or_else(|e| {
            panic!("timed out waiting for the corrected statement's result: {e}")
        });
        transcript.extend_from_slice(corrected.as_bytes());

        // A fence bounds the settling window before the timing-sensitive Up-arrow recall below,
        // exactly like `terminal_history_recalls_single_line_then_multi_line_statements_in_one_
        // session`'s own established pattern for this identical race: sending Up immediately after
        // a dispatch's own prompt reappears can submit an empty line before the recalled text ever
        // lands, since a freshly reappeared prompt does not by itself prove the read loop's
        // post-dispatch setup has fully settled (reproduced empirically before this fix).
        session
            .send_line(":help")
            .unwrap_or_else(|e| panic!("failed to send the fence trigger after dispatch: {e}"));
        let fence_after_dispatch = session
            .expect(Regex(FENCE_PAT))
            .unwrap_or_else(|e| panic!("fence timed out after the dispatch: {e}"));
        transcript.extend_from_slice(fence_after_dispatch.as_bytes());
        // Inlined equivalent of `settle_after_help_fence`, capturing its own consumed bytes too so
        // the transcript stays genuinely byte-complete rather than silently dropping this span.
        let settled_after_dispatch = session
            .expect("grax> ")
            .unwrap_or_else(|e| panic!("timed out draining the fence's trailing prompt: {e}"));
        transcript.extend_from_slice(settled_after_dispatch.as_bytes());

        // History recall via a real Up-arrow keypress, then submit the recalled line -- waiting on
        // the recalled statement's own rendered result (not merely "grax> ", which rustyline's own
        // `refresh_line` can re-emit mid-edit) is what proves the recall genuinely happened.
        session
            .send("\x1b[A")
            .unwrap_or_else(|e| panic!("failed to send the Up arrow: {e}"));
        session
            .send_line("")
            .unwrap_or_else(|e| panic!("failed to submit the recalled statement: {e}"));
        let recalled = session.expect(Regex(RESULT_1)).unwrap_or_else(|e| {
            panic!("timed out waiting for the recalled statement's result: {e}")
        });
        transcript.extend_from_slice(recalled.as_bytes());

        session
            .send_line(":help")
            .unwrap_or_else(|e| panic!("failed to send the fence trigger after recall: {e}"));
        let fence_after_recall = session
            .expect(Regex(FENCE_PAT))
            .unwrap_or_else(|e| panic!("fence timed out after the recall: {e}"));
        transcript.extend_from_slice(fence_after_recall.as_bytes());
        let settled_after_recall = session
            .expect("grax> ")
            .unwrap_or_else(|e| panic!("timed out draining the fence's trailing prompt: {e}"));
        transcript.extend_from_slice(settled_after_recall.as_bytes());

        session
            .send("\x04")
            .unwrap_or_else(|e| panic!("failed to send Ctrl-D: {e}"));
        let exit = session
            .expect(Eof)
            .unwrap_or_else(|e| panic!("timed out waiting for the grax process to exit: {e}"));
        transcript.extend_from_slice(exit.as_bytes());

        let status = session
            .get_process()
            .wait()
            .unwrap_or_else(|e| panic!("failed to wait for the grax child process: {e}"));
        assert!(
            matches!(status, WaitStatus::Exited(_, 0)),
            "expected a clean exit(0) after Ctrl-D at a fresh prompt, got {status:?}"
        );

        assert_eq!(
            find_forbidden_tui_sequence(&transcript),
            None,
            "found a forbidden alternate-screen/pane-control sequence in the raw byte stream -- \
             this crate's terminal adapter must never take over the whole display or hand \
             control to a multiplexer pane"
        );

        drop(session);
        authority.checked_cleanup().unwrap();
        let _ = std::fs::remove_file(&history_path);
    }

    /// AC8b-10 (terminal half, completion category): a real Tab keypress over a remote-connected
    /// session never inserts a schema-derived completion (there is no schema-aware completer at
    /// all -- Story 9's `editor_completion_surface_is_schema_free` proves this at the source
    /// level) and never sends any request at all to the remote target.
    ///
    /// **Round-2 review finding, fixed**: the round-1 version connected to
    /// `assert_no_remote_request_during`'s own audit listener, which panics on the FIRST accepted
    /// connection and therefore never actually serves anything -- `SENTINEL` existed only as a
    /// local Rust constant, with nothing on the other end of the wire capable of ever returning
    /// it, so "the sentinel never appears" was true regardless of whether real schema completion
    /// existed or not (the test could not fail for the reason it claimed to check). This version
    /// instead connects to a real, one-entry SCRIPTED server (the same
    /// `start_scripted_loopback_server` fixture the detailed regressions in this crate already
    /// use) whose one scripted response genuinely contains the sentinel label -- so the target
    /// truly possesses and would serve it if ever asked -- and separately asserts, via
    /// `drain_requests(rx, handle, 0)`/`assert_request_log`, that the fixture's own bounded
    /// per-entry accept window elapses with zero requests ever received. Both properties together
    /// (the target could have answered; it never was asked; its own text never appeared) make the
    /// "no schema-derived completion" claim genuinely non-vacuous.
    #[test]
    fn tab_completion_is_schema_free() {
        const SENTINEL: &str = "SchemaOnlySentinelLabelDoesNotExist9182";
        let history_path = tmp("phase6-boundary-tab-completion-history");

        let sentinel_body = format!("{{\"labels\":[\"{SENTINEL}\"]}}").into_bytes();
        let (url, rx, accepted, handle) = support_loopback::start_scripted_loopback_server(vec![(
            "HTTP/1.1 200 OK",
            sentinel_body,
        )]);

        let mut command = Command::new(env!("CARGO_BIN_EXE_grax"));
        command.args(["connect", &url]);
        command.env("GRAX_HISTORY_FILE", &history_path);
        let mut session = spawn_grax_pty(command);

        session
            .expect("grax> ")
            .unwrap_or_else(|e| panic!("timed out waiting for the initial prompt: {e}"));

        // A prefix a schema-aware completer would plausibly expand toward the sentinel label,
        // then a real Tab keypress.
        session
            .send("MATCH (n:Sch")
            .unwrap_or_else(|e| panic!("failed to send the completion prefix: {e}"));
        session
            .send("\t")
            .unwrap_or_else(|e| panic!("failed to send Tab: {e}"));

        // A deterministic liveness probe: its own echo proves the read loop has processed the
        // Tab keypress (not merely that the process is alive) before the captured span is
        // inspected for the sentinel.
        const PROBE: &str = "Z7Q1";
        session
            .send(PROBE)
            .unwrap_or_else(|e| panic!("failed to send the liveness probe: {e}"));
        let captured = session
            .expect(PROBE)
            .unwrap_or_else(|e| panic!("the liveness probe was never echoed back after Tab: {e}"));

        let text = String::from_utf8_lossy(captured.as_bytes());
        assert!(
            !text.contains(SENTINEL),
            "Tab must never insert a schema-derived completion, even though the connected \
             target genuinely possesses and would serve the sentinel label if queried -- got: \
             {text:?}"
        );

        // The PTY is dropped here without a clean `:quit`/Ctrl-D exchange -- `OsSession`'s own
        // `Drop` impl (documented in `support/pty.rs`) force-kills and reaps the child on every
        // exit path, so this is a safe, deliberate shortcut: this test's own claim is about the
        // Tab keypress and the request log, not about exit behavior another test already covers.
        drop(session);

        // The server had one scripted entry (bearing the sentinel) it was ready to serve;
        // draining zero real requests from it -- which blocks until that entry's own bounded
        // per-entry accept timeout elapses -- proves Tab never queried it at all, not merely that
        // this particular fixture never had anything to offer.
        let requests = support_loopback::drain_requests(rx, handle, 0);
        support_loopback::assert_request_log(&requests, &[], &accepted);

        let _ = std::fs::remove_file(&history_path);
    }
}

#[test]
fn a_statement_over_a_bound_is_named_and_the_session_stays_usable() {
    let (authority, path) = temporary_database("pty-over-bound");
    let history_path = tmp("pty-over-bound-history");
    let mut command = Command::new(env!("CARGO_BIN_EXE_grax"));
    command.args(["open", path.to_str().unwrap()]);
    command.env("GRAX_HISTORY_FILE", &history_path);
    let mut session = spawn_grax_pty(command);
    session.expect("grax> ").expect("the initial prompt");

    session
        .send_line(format!("RETURN 1{};", "+1".repeat(96)))
        .expect("send the statement");
    session
        .expect("more than 96 levels of operators in one expression")
        .expect("the refusal");
    session.send_line("RETURN 40 + 2;").expect("send the next");
    session.expect("42").expect("the next result");

    session.send_line(":quit").expect("quit");
    session.expect(Eof).expect("the shell ends");
    authority.checked_cleanup().unwrap();
    let _ = std::fs::remove_file(history_path);
}

/// A server that accepts, reads the request and never answers. Each accepted request's first line is
/// reported on the channel; the connections stay open until the test process ends.
fn start_silent_server() -> (String, std::sync::mpsc::Receiver<String>) {
    use std::io::BufRead as _;

    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind loopback listener");
    let url = format!(
        "http://{}",
        listener.local_addr().expect("loopback address")
    );
    let (requests, received) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let mut held = Vec::new();
        for mut stream in listener.incoming().flatten() {
            let mut line = String::new();
            let mut reader = std::io::BufReader::new(&mut stream);
            let _ = reader.read_line(&mut line);
            let line = line.trim_end().to_string();
            held.push(stream);
            if requests.send(line).is_err() {
                break;
            }
        }
    });
    (url, received)
}

#[test]
fn terminal_sigint_ends_an_unanswered_administration_command() {
    let (url, received) = start_silent_server();
    let history_path = tmp("sigint-admin-history");
    let script_path = tmp("sigint-admin-script");
    std::fs::write(&script_path, ":schema\nRETURN 1;\n").unwrap();

    let mut command = Command::new(env!("CARGO_BIN_EXE_grax"));
    command.args(["connect", &url]);
    command.env("GRAX_HISTORY_FILE", &history_path);
    let mut session = spawn_grax_pty(command);
    session
        .expect("grax> ")
        .unwrap_or_else(|e| panic!("timed out waiting for the initial prompt: {e}"));
    // Well under the response bound, so only Ctrl-C can have ended the command.
    session.set_expect_timeout(Some(Duration::from_secs(10)));

    let source = format!(":source {}", script_path.display());
    for (line, path, name) in [
        (":schema", "/schema", ":schema"),
        (":indexes", "/indexes", ":indexes"),
        (":index-job 7", "/index-jobs/7", ":index-job"),
        (source.as_str(), "/schema", ":schema"),
    ] {
        session
            .send_line(line)
            .unwrap_or_else(|e| panic!("failed to send {line:?}: {e}"));
        // Read the echo first: the line editor drains its output before the line is dispatched.
        session
            .expect("\r\n")
            .unwrap_or_else(|e| panic!("no echo for {line:?}: {e}"));
        let request = received
            .recv_timeout(EXPECT_TIMEOUT)
            .unwrap_or_else(|e| panic!("no request arrived for {line:?}: {e}"));
        assert_eq!(request, format!("GET {path} HTTP/1.1"));
        session
            .send("\x03")
            .unwrap_or_else(|e| panic!("failed to send Ctrl-C to {line:?}: {e}"));
        let message = format!(
            r"error: {name} failed: interrupted before {} answered; nothing was changed",
            regex_escape(&url)
        );
        session
            .expect(Regex(&message))
            .unwrap_or_else(|e| panic!("Ctrl-C did not end {line:?}: {e}"));
        session
            .expect("grax> ")
            .unwrap_or_else(|e| panic!("no prompt after interrupting {line:?}: {e}"));
    }
    // The interrupted script did not go on to its statement.
    assert!(
        received.try_recv().is_err(),
        "an interrupted script must send nothing further"
    );

    session
        .send_line(":quit")
        .unwrap_or_else(|e| panic!("failed to send :quit: {e}"));
    session
        .expect(Eof)
        .unwrap_or_else(|e| panic!("timed out waiting for exit: {e}"));
    let _ = std::fs::remove_file(&history_path);
    let _ = std::fs::remove_file(&script_path);
}

fn regex_escape(text: &str) -> String {
    text.replace('.', r"\.")
}
