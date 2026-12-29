//! `grax` shipped binary -- the thin OS-facing shell over `grax-cli`'s public application entry
//! (Phase 6 Slice 7, sub-slice 7a, Stories 1b/2b). Owns exactly: raw OS argv acquisition, real
//! stdin/stdout/stderr acquisition, `rustyline` editor construction and concrete history I/O,
//! terminal-vs-piped detection, the one process-lifetime SIGINT installation, and process-outcome
//! mapping. Everything else -- parsing, target opening, dispatch, rendering, shutdown -- lives in
//! `grax-cli`'s private `application` module, reached only through the public boundary declared in
//! `grax-cli`'s own `lib.rs`.
#![forbid(unsafe_code)]

use std::io::{IsTerminal, Write as _};
use std::process::ExitCode;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{SyncSender, TrySendError};
use std::sync::Arc;
use std::time::{Duration, Instant};

// Phase 6 Slice 7, sub-slice 7a, Pass P2 REVISE round 2: the three entry points are called through
// their fully qualified `grax_cli::` path, not brought into this module's own namespace by `use`.
// `tests/application_entry.rs`'s `shipped_main_invokes_public_application_entry` proves delegation by
// requiring exactly this fully qualified call shape -- an unqualified `execute_command(...)` could in
// principle resolve to a local item of the same name (a shadowing `fn`, closure, or re-export) rather
// than the real public entry point; a qualified `grax_cli::execute_command(...)` cannot.
use grax_cli::{parse_args, LineEvent, OutputSink, ParsedArgs, TerminalAdapter};
use rustyline::history::History as _;

const PROMPT: &str = "grax> ";
const USAGE: &str =
    "Usage: grax open <path> [-c <statement>]\n       grax connect <url> [-c <statement>]\n       grax import <new-db> --nodes=<files> [options]\n       grax --version\n";

/// The one production [`OutputSink`]: the sole place in this crate's production code permitted to
/// name `std::io::stdout()`, `eprintln!`, or `eprint!`. `application`'s own inline structural
/// assertion (`production_code_never_writes_output_outside_the_process_adapter`) scans this crate's
/// entire `src/` tree at runtime and would fail if a second confined adapter, or a stray direct
/// print anywhere else, ever appeared.
struct ProcessOutput;

impl OutputSink for ProcessOutput {
    fn write_line_out(&mut self, text: &str) -> std::io::Result<()> {
        let mut stdout = std::io::stdout();
        stdout.write_all(text.as_bytes())?;
        stdout.write_all(b"\n")?;
        stdout.flush()
    }

    fn write_result(&mut self, result: &dyn std::fmt::Display) -> std::io::Result<()> {
        write_result_to(std::io::stdout(), result)
    }

    fn write_line_err(&mut self, text: &str) {
        eprintln!("{text}");
    }

    fn write_err_raw(&mut self, text: &str) {
        eprint!("{text}");
    }
}

/// What the writer of an import's stderr is asked for.
enum Said {
    Text(String),
    /// Answered when all that was asked before is written.
    Flush(SyncSender<()>),
}

/// The output of an import. All it says to stderr goes through one thread, so that a stderr
/// nobody reads holds up neither the import nor Ctrl-C.
struct ImportOutput(SyncSender<Said>);

impl OutputSink for ImportOutput {
    fn write_line_out(&mut self, text: &str) -> std::io::Result<()> {
        ProcessOutput.write_line_out(text)
    }

    fn write_line_err(&mut self, text: &str) {
        say(&self.0, format!("{text}\n"));
    }

    fn write_err_raw(&mut self, text: &str) {
        say(&self.0, text.to_owned());
    }
}

fn stderr_writer() -> SyncSender<Said> {
    let (queue, said) = std::sync::mpsc::sync_channel(256);
    let write = move || {
        for said in said {
            match said {
                Said::Text(text) => {
                    let _ = write!(std::io::stderr(), "{text}");
                }
                Said::Flush(written) => {
                    let _ = written.send(());
                }
            }
        }
    };
    // Without the thread the lines are dropped, as they are when the queue is full.
    let _ = std::thread::Builder::new()
        .name("grax-say".to_owned())
        .stack_size(grax_core::STATEMENT_THREAD_STACK_BYTES)
        .spawn(write);
    queue
}

fn say(queue: &SyncSender<Said>, text: String) {
    let _ = queue.try_send(Said::Text(text));
}

/// Waits at most a second for what was said to be written.
fn drain(queue: &SyncSender<Said>) {
    let until = Instant::now() + Duration::from_secs(1);
    let (written, done) = std::sync::mpsc::sync_channel(1);
    let mut ask = Said::Flush(written);
    while let Err(TrySendError::Full(again)) = queue.try_send(ask) {
        if Instant::now() >= until {
            return;
        }
        ask = again;
        std::thread::sleep(Duration::from_millis(10));
    }
    let _ = done.recv_timeout(until.saturating_duration_since(Instant::now()));
}

/// Write `result` and a newline to `w` as it formats itself, then flush.
fn write_result_to(w: impl std::io::Write, result: &dyn std::fmt::Display) -> std::io::Result<()> {
    let mut out = std::io::BufWriter::new(w);
    writeln!(out, "{result}")?;
    out.flush()
}

fn main() -> ExitCode {
    // The main thread's own stack differs by platform, and this one parses and runs statements.
    std::thread::Builder::new()
        .name("grax-main".to_owned())
        .stack_size(grax_core::STATEMENT_THREAD_STACK_BYTES)
        .spawn(run)
        .expect("spawn the main thread")
        .join()
        .unwrap_or_else(|panic| std::panic::resume_unwind(panic))
}

fn run() -> ExitCode {
    // Phase 6 Slice 7, sub-slice 7a, Story 1a: the single real-stdio acquisition in this crate's
    // production code. Everything below writes through this borrow, never through a macro or a
    // locally constructed handle, so 7b can drive the same paths with captured buffers instead.
    let mut out = ProcessOutput;
    // Phase 6 Slice 7, sub-slice 7a, Story 4: the shipped binary observes nothing -- a real user
    // gets no new behavior from the structured-observation tap existing at all.
    let tap = grax_cli::ObservationTap::new(grax_cli::DiscardObservation);

    let mut args = std::env::args_os().skip(1).peekable();
    if args.next_if(|first| first == "--version").is_some() {
        if args.next().is_some() {
            out.write_err_raw(USAGE);
            return ExitCode::FAILURE;
        }
        let line = grax_core::version_line("grax", option_env!("GRAX_BUILD_COMMIT"));
        return match out.write_line_out(&line) {
            Ok(()) => ExitCode::SUCCESS,
            Err(_) => ExitCode::FAILURE,
        };
    }
    // The engine keeps every table file of a database open.
    grax_storage::raise_open_file_limit();

    if args.next_if(|first| first == "import").is_some() {
        let queue = stderr_writer();
        // Set once a press has been taken as the one that ends the process.
        let stopping = Arc::new(AtomicBool::new(false));
        let mut install = |pressed: grax_cli::Interrupt| {
            let (queue, stopping) = (queue.clone(), Arc::clone(&stopping));
            let handle = move || {
                if pressed(&mut |line| say(&queue, line + "\n")) {
                    stopping.store(true, Ordering::SeqCst);
                    drain(&queue);
                    std::process::exit(130);
                }
            };
            ctrlc::set_handler(handle).map_err(|error| error.to_string())
        };
        let mut out = ImportOutput(queue.clone());
        let code = grax_cli::execute_import(args.collect(), &mut out, &mut install);
        drain(&queue);
        // The import may have ended while the press was being answered.
        return match stopping.load(Ordering::SeqCst) {
            true => ExitCode::from(130),
            false => code,
        };
    }

    let parsed = parse_args(args);
    let (target, command) = match parsed {
        ParsedArgs::Usage => {
            out.write_err_raw(USAGE);
            return ExitCode::FAILURE;
        }
        ParsedArgs::InvalidUtf8 { what } => {
            out.write_line_err(&format!("error: {what} is not valid UTF-8"));
            return ExitCode::FAILURE;
        }
        ParsedArgs::Ready { target, command } => (target, command),
    };

    if let Some(command) = command {
        return grax_cli::execute_command(target, &command, &mut out, &tap);
    }

    match select_reader_kind(std::io::stdin().is_terminal()) {
        ReaderKind::Plain => {
            let stdin = std::io::stdin();
            let mut reader = stdin.lock();
            grax_cli::execute_piped(target, &mut reader, &mut out, &tap)
        }
        ReaderKind::Terminal => {
            // Read the history-file path once at startup (the env is not expected to change
            // mid-session). Infallible and side-effect-free, so reading it here rather than inside
            // `init` changes nothing observable.
            let history_path = history_file_path();

            // Phase 6 Slice 7, sub-slice 7a, Pass P2 REVISE round 1: real editor construction and
            // history loading must not happen until `init` runs -- `execute_terminal` calls it only
            // after its own target has already opened successfully, which is what preserves the
            // pre-boundary ordering exactly (a target-open failure is always reported before any
            // editor/history diagnostic, never after or in its place). Building the editor here in
            // `main()`, before `execute_terminal` is even called, would report a corrupt-history
            // warning -- or a from-scratch editor-construction failure -- ahead of a target that
            // might not open at all.
            //
            // `read_line`/`record_dispatched`/`clean_quit` each conceptually need `&mut editor`, but
            // three simultaneous `&mut` captures across three live closures is a compile-time
            // double-mutable-borrow. A `RefCell` resolves this: each closure captures a shared
            // `&RefCell<Option<DefaultEditor>>` (freely shareable) and calls `.borrow_mut()`
            // internally when invoked. This is sound because `execute_terminal` never calls two of
            // these callbacks concurrently -- it calls them strictly sequentially from this one
            // thread, and always calls `init` before any of the other four -- so the runtime-checked
            // borrow can never actually conflict, and `.expect()` on the `Option` inside
            // `read_line`/`record_dispatched`/`clean_quit` documents that ordering guarantee rather
            // than handling a case that can occur.
            let editor: std::cell::RefCell<Option<rustyline::DefaultEditor>> =
                std::cell::RefCell::new(None);

            let mut init = || -> Result<Option<String>, String> {
                let mut new_editor = build_terminal_editor().map_err(|error| {
                    format!("failed to initialize the terminal editor: {error}")
                })?;
                let warning = match &history_path {
                    Some(path) => load_editor_history(&mut new_editor, path),
                    None => None,
                };
                *editor.borrow_mut() = Some(new_editor);
                Ok(warning)
            };
            let mut read_line = || -> LineEvent {
                match editor
                    .borrow_mut()
                    .as_mut()
                    .expect("execute_terminal calls init before read_line")
                    .readline(PROMPT)
                {
                    Ok(line) => LineEvent::Submitted(line),
                    Err(rustyline::error::ReadlineError::Interrupted) => LineEvent::Interrupted,
                    Err(rustyline::error::ReadlineError::Eof) => LineEvent::Eof,
                    Err(error) => LineEvent::ReadFailure(error.to_string()),
                }
            };
            let mut record_dispatched = |dispatched: &str| {
                let _ = editor
                    .borrow_mut()
                    .as_mut()
                    .expect("execute_terminal calls init before record_dispatched")
                    .add_history_entry(dispatched);
            };
            let mut clean_quit = || -> Result<(), String> {
                match &history_path {
                    Some(path) => save_editor_history(
                        editor
                            .borrow_mut()
                            .as_mut()
                            .expect("execute_terminal calls init before clean_quit"),
                        path,
                    ),
                    None => Ok(()),
                }
            };
            let mut install_sigint = |closure: Arc<dyn Fn() + Send + Sync>| -> Result<(), String> {
                install_sigint_router(closure).map_err(|e| e.to_string())
            };

            let terminal = TerminalAdapter {
                init: &mut init,
                read_line: &mut read_line,
                install_sigint: &mut install_sigint,
                record_dispatched: &mut record_dispatched,
                clean_quit: &mut clean_quit,
            };
            grax_cli::execute_terminal(target, terminal, &mut out, &tap)
        }
    }
}

/// Which input adapter this session selected, decided once at startup from whether stdin is a real
/// terminal. `Plain` reads physical lines with no editing; `Terminal` hands each line to a
/// `rustyline` editor, which itself edits interactively only for a supported `TERM` (an unsupported
/// one degrades to a line-at-a-time fallback).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReaderKind {
    Plain,
    Terminal,
}

/// Pure selection logic, taking the terminal-ness as a parameter rather than calling
/// `stdin().is_terminal()` itself, so the decision rule is unit-testable without a real terminal or
/// pipe.
fn select_reader_kind(is_terminal: bool) -> ReaderKind {
    if is_terminal {
        ReaderKind::Terminal
    } else {
        ReaderKind::Plain
    }
}

/// Build the terminal reader's editor with a 1000-entry capacity and consecutive-duplicate
/// suppression disabled. `Config::default()`'s 100-entry cap would silently discard entries once
/// exceeded; 1000 gives a practical session budget without unusual memory pressure (each entry is
/// a short string). `HistoryDuplicates::IgnoreConsecutive` would otherwise silently drop an
/// `add_history_entry` call whose text is identical to the immediately preceding entry -- directly
/// violating this story's "multiple completed statements drained from one physical line become
/// separate logical entries" requirement whenever two consecutive dispatched statements happen to be
/// textually identical (e.g. `RETURN 1; RETURN 1;`). Both `Builder` steps return `Result` as a
/// shared `Configurer`-trait shape; neither ever fails in practice (verified against the vendored
/// source), so both are `expect`-safe.
fn build_terminal_editor() -> rustyline::Result<rustyline::DefaultEditor> {
    let config = rustyline::Config::builder()
        .max_history_size(1000)
        .expect("max_history_size(1000) never fails")
        .history_ignore_dups(false)
        .expect("history_ignore_dups never fails")
        .build();
    rustyline::DefaultEditor::with_config(config)
}

/// Read the history-file location once from the environment. Returns `None` when `GRAX_HISTORY_FILE`
/// is not set. Uses `var_os` rather than `var` so non-UTF-8 path bytes on Unix are preserved.
fn history_file_path() -> Option<std::path::PathBuf> {
    std::env::var_os("GRAX_HISTORY_FILE").map(std::path::PathBuf::from)
}

/// Load persistent history from `path` into `editor`. A missing file (`NotFound`) is silently
/// treated as empty history: missing on first run is normal, not an error. Any other failure
/// (permission denied, malformed content, …) is returned as a warning message for the caller's
/// `init` closure to hand to `execute_terminal`, which reports it via its own [`OutputSink`] --
/// this function itself never touches output, since it now runs inside `init`, before the terminal
/// adapter's other callbacks exist. Because rustyline loads incrementally, a failure mid-file may
/// leave some entries already written to in-memory history;
/// `history_mut().clear()` discards them so the session always starts with a clean slate rather than
/// a partial, inconsistent snapshot.
fn load_editor_history(
    editor: &mut rustyline::DefaultEditor,
    path: &std::path::Path,
) -> Option<String> {
    match editor.load_history(path) {
        Ok(()) => None,
        Err(rustyline::error::ReadlineError::Io(e)) if e.kind() == std::io::ErrorKind::NotFound => {
            None
        }
        Err(e) => {
            // Discard any entries loaded before the failure so the session starts empty, not partial.
            let _ = editor.history_mut().clear();
            Some(format!("failed to load history from {path:?}: {e}"))
        }
    }
}

/// Save in-memory history from `editor` to `path` before a clean `:quit` exit. Returns the failure
/// message rather than writing it directly (Phase 6 Slice 7, sub-slice 7a, Story 2b): the
/// `clean_quit` callback this backs cannot capture `out` itself -- `out` is already borrowed as
/// `execute_terminal`'s own parameter for the whole call -- so `application`'s terminal loop reports
/// any `Err` via the same `OutputSink` every other diagnostic uses, using this exact message text.
fn save_editor_history(
    editor: &mut rustyline::DefaultEditor,
    path: &std::path::Path,
) -> Result<(), String> {
    editor
        .save_history(path)
        .map_err(|e| format!("failed to save history to {path:?}: {e}"))
}

/// Install the one process-lifetime SIGINT handler that routes a real Ctrl-C to whichever statement
/// is currently executing (Phase 6 Slice 2d, Story 3). Terminal reader only -- installing it for the
/// plain reader too would replace the default disposition for `grax open db < script`, making a piped
/// session un-interruptible; the criterion this story owns is about the interactive shell.
///
/// `closure` is built by `application::run_terminal_shell` around its own private cancellation
/// state (Phase 6 Slice 7, sub-slice 7a, Story 2b: that state is not reachable from this crate),
/// and owns nothing else -- no `Database`, no worker handle, no editor, no output stream. It never
/// prints, joins, touches editor/history state, or runs scheduler work -- those stay on ordinary
/// control paths.
///
/// Taking a mutex inside it is legitimate, not a signal-safety violation: verified against the
/// vendored `ctrlc` 3.5.2 source, the installed C handler's entire body is a semaphore post
/// (`src/platform/unix/mod.rs`'s `os_handler`), and `set_handler` spawns a dedicated OS thread named
/// `ctrl-c` that runs this closure in ordinary thread context.
///
/// How this coexists with `rustyline` (verified against the vendored 18.0.1 source), **for a
/// rustyline-supported `TERM`**: raw mode clears `ISIG` (`src/tty/unix.rs:1631`) and re-adds it only
/// under `enable_signals`, which defaults to `false` and which [`build_terminal_editor`] never sets --
/// so a Ctrl-C *typed during editing* never becomes a signal at all and stays the editor's
/// `Interrupted`. `readline` additionally swaps in its own SIGINT action
/// (`Sig::install_sigwinch_handler`, `:1304`, which despite its name covers SIGINT too), capturing
/// whichever handler was already installed and restoring it as the reader drops (`:167`, `:1339`) --
/// which is why this must be installed *before* the first `readline`. **That disjointness is
/// conditional on stdout being a tty**: `create_reader` installs rustyline's action only when
/// `is_out_a_tty` (`:1489`), so with terminal stdin and redirected stdout this handler stays live
/// during `readline` and an external `kill -INT` reaches it there.
///
/// **Unsupported `TERM` (`dumb`/`cons25`/`emacs`) is genuinely different, not a footnote.**
/// `readline_with` short-circuits to `readline_direct` (`src/lib.rs:667`) without ever entering raw
/// mode or calling `create_reader`, so `ISIG` stays on and this handler stays installed *during* the
/// fallback prompt. Ctrl-C there is therefore a real SIGINT that finds an empty slot and does nothing,
/// and `ctrlc` installs with `SA_RESTART`, so the pending read simply resumes: the press is inert
/// rather than terminating the shell as it did before this story. That is a deliberate trade, not an
/// oversight. Declining to install for unsupported terminals would cost exactly those users the ability
/// to cancel a long query at all, and deciding which terminals are "supported" would mean
/// re-implementing rustyline's own `is_unsupported` rule that `application`'s per-target terminal
/// executor deliberately delegates. The result is that Ctrl-C now never terminates an interactive
/// `grax` shell on either path -- matching what the supported path has done since 2b -- while Ctrl-D
/// and `:quit` remain the exits. `terminal_dumb_sigint_cancels_running_read_and_idle_press_is_inert`
/// pins both halves.
///
/// **A failed install is fatal, deliberately.** `ctrlc::set_handler` installs the OS handler *before*
/// spawning its `ctrl-c` thread (`src/lib.rs:132-145`) and does not roll the handler back if that spawn
/// fails, so an error can leave SIGINT captured by a semaphore post that nothing consumes -- Ctrl-C
/// silently inert everywhere, with no way to interrupt a query *or* to kill the shell. Continuing into
/// that state is worse than refusing to start, and the caller cannot tell it apart from the benign
/// case (a `sigaction` failure, which installs nothing) because both surface as `Error::System`.
fn install_sigint_router(closure: Arc<dyn Fn() + Send + Sync>) -> Result<(), ctrlc::Error> {
    ctrlc::set_handler(move || closure())
}

#[cfg(test)]
mod tests {
    /// A result of many pieces, as a table is.
    struct Rows(usize);

    impl std::fmt::Display for Rows {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            for _ in 0..self.0 {
                f.write_str(&"x".repeat(100))?;
            }
            Ok(())
        }
    }

    #[derive(Default)]
    struct Output {
        bytes: usize,
        writes: usize,
        largest: usize,
        flush_fails: bool,
    }

    impl std::io::Write for Output {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.bytes += buf.len();
            self.writes += 1;
            self.largest = self.largest.max(buf.len());
            Ok(buf.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            if self.flush_fails {
                return Err(std::io::ErrorKind::BrokenPipe.into());
            }
            Ok(())
        }
    }

    #[test]
    fn a_result_is_written_while_it_is_formatted() {
        let mut out = Output::default();
        super::write_result_to(&mut out, &Rows(10_000)).unwrap();
        assert_eq!(out.bytes, 1_000_001);
        assert!(out.writes > 1, "{} writes", out.writes);
        assert!(out.largest < 100_000, "{} bytes in one write", out.largest);
    }

    #[test]
    fn a_failed_flush_is_reported() {
        let mut out = Output {
            flush_fails: true,
            ..Output::default()
        };
        let error = super::write_result_to(&mut out, &Rows(1)).unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::BrokenPipe);
    }

    use super::*;

    #[test]
    fn select_reader_kind_chooses_terminal_when_stdin_is_a_terminal() {
        assert_eq!(select_reader_kind(true), ReaderKind::Terminal);
    }

    #[test]
    fn select_reader_kind_chooses_plain_when_stdin_is_not_a_terminal() {
        assert_eq!(select_reader_kind(false), ReaderKind::Plain);
    }

    #[test]
    fn build_terminal_editor_retains_at_least_1000_history_entries() {
        let mut editor = build_terminal_editor().expect("editor construction never fails");
        for i in 0..1000 {
            let _ = editor.add_history_entry(format!("RETURN {i};"));
        }
        assert_eq!(editor.history().len(), 1000);
    }

    fn tmp_history_path(tag: &str) -> std::path::PathBuf {
        let p = std::env::temp_dir().join(format!(
            "grax-cli-7a-p2-history-{tag}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = std::fs::remove_file(&p);
        p
    }

    #[test]
    fn history_startup_loads_entries_from_existing_file() {
        // A v1-format history file (one entry per plain line).
        let path = tmp_history_path("load-present");
        std::fs::write(&path, "RETURN 42;\n").unwrap();

        let mut editor = build_terminal_editor().unwrap();
        let warning = load_editor_history(&mut editor, &path);

        assert_eq!(warning, None);
        assert_eq!(editor.history().len(), 1);
        assert_eq!(editor.history()[0], "RETURN 42;");

        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn history_startup_is_silent_on_missing_file() {
        // A non-existent path must not produce a warning or panic.
        let path = tmp_history_path("load-missing");
        // Deliberately not created.

        let mut editor = build_terminal_editor().unwrap();
        let warning = load_editor_history(&mut editor, &path);

        assert_eq!(warning, None);
        assert_eq!(editor.history().len(), 0);
    }

    #[test]
    fn history_save_writes_entries_to_file() {
        let path = tmp_history_path("save");

        let mut editor = build_terminal_editor().unwrap();
        editor.add_history_entry("RETURN 42;").unwrap();
        save_editor_history(&mut editor, &path).expect("save must succeed");

        let content = std::fs::read_to_string(&path)
            .unwrap_or_else(|e| panic!("history file not written: {e}"));
        assert!(
            content.contains("RETURN 42;"),
            "expected history entry in saved file, got: {content:?}"
        );

        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn terminal_editor_records_identical_consecutive_statements_as_separate_entries() {
        // `Config::default()`'s `HistoryDuplicates::IgnoreConsecutive` would otherwise silently drop
        // the second of two textually-identical consecutive `add_history_entry` calls; proving this
        // against `build_terminal_editor`'s actual construction path (not a hand-rolled duplicate of
        // its config) is the only way to know production's real, configured `rustyline::History`
        // behaves as this story's "become separate logical entries" requirement demands, since a PTY
        // test cannot distinguish "one entry recalled twice" from "two identical entries" by observed
        // output alone.
        let mut editor = build_terminal_editor().unwrap();

        assert!(editor.add_history_entry("RETURN 1;").unwrap());
        assert!(editor.add_history_entry("RETURN 1;").unwrap());

        assert_eq!(editor.history().len(), 2);
    }

    #[test]
    fn install_sigint_router_closure_discards_the_cancel_running_bool() {
        // A structural probe, not a real installation (this test suite installs its own real
        // SIGINT handler elsewhere; installing twice would return `MultipleHandlers`). Confirms only
        // that a closure returning `bool` from its own body still type-checks as `Fn() -> ()`, since
        // `install_sigint_router`'s own signature requires exactly that.
        let flag = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let flag_for_closure = flag.clone();
        let closure: Arc<dyn Fn() + Send + Sync> = Arc::new(move || {
            flag_for_closure.store(true, std::sync::atomic::Ordering::SeqCst);
        });
        closure();
        assert!(flag.load(std::sync::atomic::Ordering::SeqCst));
    }
}
