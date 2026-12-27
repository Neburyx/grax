//! `grax-cli` rendering library — the public seam the `grax` REPL binary and its tests build on.
//!
//! Phase 6 Slice 7, sub-slice 7a: also the home of the non-interactive application driver
//! (`application`) and the private backend/session modules it consumes, plus the confined public
//! application-entry boundary declared below. `extern crate self` lets `application` and its
//! sibling modules keep their existing `grax_cli::…`-qualified paths (159 occurrences at the time of
//! this rehome) unchanged, rather than requiring a mass rewrite to `crate::…` or `super::…`.
#![forbid(unsafe_code)]
extern crate self as grax_cli;

mod administration;
mod application;
mod backend;
mod catalog;
mod diagnostic;
mod edge;
mod embedded_backend;
mod entity_names;
mod error;
#[cfg(unix)]
mod import_command;
mod machine_render;
mod node;
mod path;
mod presentation;
mod remote_backend;
mod render_source;
mod result_cell;
mod scalar;
mod shell_state;
mod statement_control;
mod statement_input;
mod table;

// Re-exported so the five sibling modules above keep resolving their existing `use crate::{…}`
// imports of `application`-owned items unchanged; these are implementation detail, never part of
// the public application-entry boundary declared further below.
pub(crate) use application::{
    plan_summary_kind, FormatSelection, PresentationOptions, RecoverableFailure,
    RemoteMutationFailure, StatementDiagnostic, StatementFailure,
};
// These six are consumed only from `#[cfg(test)]` code in sibling modules (verified before this
// rehome); gating the re-export the same way keeps a plain (non-test) library build free of an
// unused-import warning while still resolving correctly whenever the crate is compiled for tests.
#[cfg(test)]
pub(crate) use application::{
    diagnostic_message, dispatch_line, recoverable_failure_for,
    synthesize_index_ddl_sugar_statement, LeaveReason, LineOutcome, SourceContext,
};

pub use administration::{
    index_job_to_wire, indexes_to_wire, render_index_job, render_indexes, render_schema,
    schema_to_wire,
};
pub use catalog::{
    populate_edge_names, populate_node_names, render_edge_from_storage, render_node_from_storage,
};
pub use diagnostic::{
    render_execution_diagnostic, render_execution_diagnostic_timed, render_success_diagnostic,
};
pub use edge::render_edge;
pub use entity_names::OwnedEntityNames;
pub use error::{PathRenderError, RenderError};
pub use machine_render::{
    render_json_from_storage, render_ndjson_from_storage, MachineRenderError,
};
pub use node::render_node;
pub use path::render_path_from_storage;
pub use presentation::{
    materialize_table, materialize_wire_rows, render_committed_json, render_committed_ndjson,
    render_committed_table, render_ddl_json, render_ddl_ndjson, render_ddl_table, render_json,
    render_ndjson, render_plan_json, render_plan_ndjson, render_plan_table,
    render_plan_table_timed, render_table, render_table_timed, wire_cell_table_text,
    DdlPresentation, PlanSummary, PlanSummaryKind, PresentedCell, TablePresentation,
    TimingSelection,
};
pub use render_source::RenderSource;
pub use result_cell::render_result_cell_from_storage;
pub use scalar::render_value;
pub use statement_input::{
    frame_statement, AccumulatorState, Finalization, FramedStatement, NextStatement,
    StatementAccumulator,
};
pub use table::{render_table_from_storage, render_table_from_storage_timed};

// ================================================================================================
// Public application-entry boundary (Phase 6 Slice 7, sub-slice 7a, Stories 1b/2b)
// ================================================================================================
//
// AC2's five permitted concepts, and nothing else: argument supply (`TargetSpec`/`ParsedArgs`/
// `parse_args`), script-input supply in its controlled form (`execute_command`'s `&str`,
// `execute_piped`'s `&mut dyn BufRead`) and terminal form (`TerminalAdapter`), output-sink supply
// (`OutputSink`), and driver invocation/outcome (the three `execute_*` functions returning
// `ExitCode`). Story 4 later adds the fifth concept, the structured-observation tap, to this same
// boundary -- that widens the vocabulary AC2 already permits, not a second criterion.
//
// No item from the Visibility Lock may ever appear here: `Backend`, `ShellSession`,
// `PersistentShellState`, `WorkerSlot`, `ControlRegistry`, `PreparedTarget`, `OpenedDatabase`,
// `RemoteBackend`, `ctrlc::Error`, `rustyline::error::ReadlineError`. Only std types and the
// CLI-owned types declared below cross this boundary.

/// The shell's two output channels, supplied by the caller rather than acquired wherever a message
/// happens to be produced. `application`'s driver writes every production result, help, and
/// diagnostic through this; the shipped binary's `ProcessOutput` is the one implementation that
/// touches real stdio, which is what lets a future in-process caller (Phase 6 Slice 7, sub-slice 7b)
/// drive the same paths with captured buffers instead.
///
/// The two channels' signatures are deliberately asymmetric, which is what preserves the pre-existing
/// write-failure classification exactly:
///
/// * `write_line_out` returns [`std::io::Result`] because the stdout writers it replaces already did,
///   and their callers already branch on `Err`. Keeping the `Result` keeps those branches.
/// * `write_line_err` returns `()` because `eprintln!` returns `()` and *panics* on write failure.
///   Handing the error channel a `Result` would invent an error path production code would then have
///   to classify -- a behavior change. `ProcessOutput` reproduces the panic semantics by using the
///   macro internally, which is legitimate precisely because it is the confined adapter.
pub trait OutputSink {
    /// Write `text` followed by exactly one newline to the result channel, then flush.
    fn write_line_out(&mut self, text: &str) -> std::io::Result<()>;

    /// [`OutputSink::write_line_out`] for a statement's result, which formats itself piece by piece.
    /// A sink that writes to a stream overrides this so the result is never held as one string.
    fn write_result(&mut self, result: &dyn std::fmt::Display) -> std::io::Result<()> {
        self.write_line_out(&result.to_string())
    }

    /// Write `text` followed by exactly one newline to the diagnostic channel. Infallible, matching
    /// `eprintln!`.
    fn write_line_err(&mut self, text: &str);

    /// Write `text` to the diagnostic channel with **no** trailing newline, matching `eprint!`. Used
    /// only for the shipped binary's usage text, which carries its own trailing newline.
    fn write_err_raw(&mut self, text: &str);
}

/// What a press of Ctrl-C during an import asks of the caller.
pub enum Interruption {
    /// Print the line and go on.
    Tell(String),
    /// Print the line and end the process with status 130.
    Stop(String),
}

/// Installs the closure as the process's SIGINT handler, which calls it for every press.
pub type SigintInstaller<'a> =
    &'a mut dyn FnMut(std::sync::Arc<dyn Fn() -> Interruption + Send + Sync>) -> Result<(), String>;

/// `grax import`, with `args` as they follow that word.
pub fn execute_import(
    args: Vec<std::ffi::OsString>,
    out: &mut dyn OutputSink,
    install_sigint: SigintInstaller<'_>,
) -> std::process::ExitCode {
    #[cfg(unix)]
    return import_command::execute(args, out, install_sigint);
    #[cfg(not(unix))]
    {
        let _ = (args, install_sigint);
        out.write_line_err("error: grax import runs on Linux and macOS");
        std::process::ExitCode::FAILURE
    }
}

/// The raw target argument, already classified `open` vs `connect` but not yet opened -- opening
/// touches `embedded_backend`/`remote_backend`, which stay private, so it happens entirely inside
/// `application`'s own `open_target`, never at this boundary.
///
/// `Open` carries a [`std::path::PathBuf`], not a `String`: a filesystem path is not required to be
/// valid UTF-8 on Unix, and the shipped binary never validated it as such -- `Connect` carries a
/// `String` because a URL is, and the shipped binary already validated it as such before this
/// boundary existed.
pub enum TargetSpec {
    Open(std::path::PathBuf),
    Connect(String),
}

/// The result of parsing raw OS argv into a [`TargetSpec`] plus an optional `-c` command, or a reason
/// it could not be parsed. Carries no target's *opened* state -- only `application`'s own private
/// `open_target` touches the private types opening requires.
pub enum ParsedArgs {
    /// No usage-text detail is carried here; the caller already owns its own usage text.
    Usage,
    /// `what` is `"-c argument"` or `"connect URL"`, matching the two distinct existing messages
    /// exactly when interpolated as `format!("error: {what} is not valid UTF-8")`.
    InvalidUtf8 { what: &'static str },
    Ready {
        target: TargetSpec,
        command: Option<String>,
    },
}

/// Parse `grax open <path> [-c <statement>]` / `grax connect <url> [-c <statement>]` from raw OS
/// argv (already skipping argv\[0\]). Pure and side-effect-free: no target is opened here.
pub fn parse_args(args: impl Iterator<Item = std::ffi::OsString>) -> ParsedArgs {
    application::parse_args(args)
}

/// One outcome of a terminal line read, replacing [`rustyline::error::ReadlineError`] at this
/// boundary (the Visibility Lock forbids that type here). `ReadFailure` carries the error's own
/// `Display` text (`to_string()`), so a caller reporting it reproduces the original message exactly.
pub enum LineEvent {
    Submitted(String),
    Interrupted,
    Eof,
    ReadFailure(String),
}

/// The five callbacks a terminal-mode caller supplies, replacing direct access to a
/// `rustyline::DefaultEditor` and a `ControlRegistry` (both forbidden at this boundary) with
/// CLI-owned closures over std types only.
///
/// * `init` -- called **once**, at the very start of [`execute_terminal`], **after** its target has
///   already opened successfully. This is what lets the caller defer real editor construction and
///   history-file I/O until a target is known to be reachable, matching the pre-boundary ordering
///   exactly (target-open failure must be reported before any editor/history diagnostic, never
///   after or in place of one). `Ok(None)` means clean success; `Ok(Some(warning))` means the
///   caller's own initialization produced a non-fatal warning to surface (e.g. a corrupt history
///   file) but the session should continue; `Err(message)` is a fatal initialization failure and
///   aborts the session before any other callback is ever invoked.
/// * `read_line` -- obtain the next [`LineEvent`].
/// * `install_sigint` -- called **once**, immediately after `init`, with a closure the library
///   builds around its own private cancellation state; the caller's implementation installs this as
///   the process's real SIGINT handler and reports `Err(message)` on failure using the installer's
///   own error text.
/// * `record_dispatched` -- called after a statement is successfully framed and dispatched, so the
///   caller can record it in its own editor history.
/// * `clean_quit` -- called only on a clean `:quit` exit, so the caller can persist its own editor
///   history; `Err(message)` is reported by the library via the same [`OutputSink`] every other
///   diagnostic uses.
pub struct TerminalAdapter<'a> {
    pub init: &'a mut dyn FnMut() -> Result<Option<String>, String>,
    pub read_line: &'a mut dyn FnMut() -> LineEvent,
    pub install_sigint:
        &'a mut dyn FnMut(std::sync::Arc<dyn Fn() + Send + Sync>) -> Result<(), String>,
    pub record_dispatched: &'a mut dyn FnMut(&str),
    pub clean_quit: &'a mut dyn FnMut() -> Result<(), String>,
}

/// A structured, read-only view of one successfully materialized tabular result, offered once
/// before it collapses to rendered text. Implementations must not retain `presentation`/`columns`/
/// `rows` past the call -- they borrow no storage (everything here is already-owned data), but the
/// contract is "observe now," not "capture a borrow for later."
pub trait ObservationSink: Send {
    /// Called for a successful **embedded, table-format** tabular result, immediately after
    /// materialization, before rendering. This is the *only* case that calls `observe_table` --
    /// a remote table-format result is decoded straight to columns/wire rows (it never builds an
    /// owned [`TablePresentation`], since that requires local storage access to hydrate/resolve
    /// cells) and so reaches [`Self::observe_rows`] below instead, exactly like a remote JSON/NDJSON
    /// result does.
    ///
    /// If this implementation panics, [`ObservationTap`] isolates it: the caller's own rendering and
    /// process outcome are never suppressed or altered by a misbehaving sink (Phase 6 Slice 7,
    /// sub-slice 7a, Pass P5 holistic-review finding 1). Isolation does not mean *silent*, though --
    /// Rust runs the process-global panic hook (by default, a diagnostic to stderr) during unwinding,
    /// before [`std::panic::catch_unwind`] regains control, so a panicking sink's default diagnostic
    /// text can still reach the real process stderr; only the caller's own output/outcome is
    /// guaranteed unaffected. A caller that wants true silence must install its own
    /// [`std::panic::set_hook`] before constructing the tap.
    fn observe_table(&mut self, presentation: &TablePresentation);

    /// Called for every other successful tabular result: an **embedded JSON/NDJSON** result, or
    /// **any remote result regardless of format** (table, JSON, or NDJSON alike) -- immediately
    /// before its matching render call. A remote table-format result reaches this method, not
    /// [`Self::observe_table`]; see that method's own doc comment for why.
    ///
    /// If this implementation panics, [`ObservationTap`] isolates it; see [`Self::observe_table`]'s
    /// own doc comment for exactly what isolation does and does not guarantee.
    fn observe_rows(&mut self, columns: &[String], rows: &[Vec<grax_wire::WireCell>]);
}

/// The confined handle every render call site actually holds: a cheaply `Clone`-able, `'static`
/// reference to one caller-supplied [`ObservationSink`], safe to move into a spawned worker thread.
/// Wrapping the sink in `Arc<Mutex<..>>` (rather than passing a bare `&mut dyn ObservationSink`) is
/// what lets [`execute_terminal`]'s idle-statement path -- which spawns a worker thread and returns
/// immediately -- carry the same tap the caller's own thread holds, exactly like
/// `PresentationOptions` is already passed by value into that same spawned closure. The mutex is
/// locked only for the duration of one `observe_table`/`observe_rows` call, never across the
/// subsequent render call, an output write, a worker join, or shutdown.
#[derive(Clone)]
pub struct ObservationTap(std::sync::Arc<std::sync::Mutex<Box<dyn ObservationSink>>>);

impl ObservationTap {
    pub fn new(sink: impl ObservationSink + 'static) -> Self {
        Self(std::sync::Arc::new(std::sync::Mutex::new(Box::new(sink))))
    }

    /// Calls `sink.observe_table(presentation)`, isolating any panic (Pass P5 holistic-review
    /// finding 1). The sub-slice's own contract forbids observation from ever suppressing or
    /// altering the caller's rendered text or process outcome, and tap publication adds no
    /// `Result` and no new error classification -- so a panicking sink's
    /// unwind is caught here and never propagated into the caller's own render/outcome path. This is
    /// not the same as silence: the default panic hook still runs during the unwind (before
    /// `catch_unwind` regains control) and, unless the caller installed its own hook, writes its
    /// usual diagnostic to the real process stderr -- outside this crate's `OutputSink`/tap machinery
    /// entirely, so it can never appear in, reorder, or replace the caller's own rendered output.
    /// `AssertUnwindSafe` is sound here: `guard` is borrowed by the closure, not moved into it, so a
    /// caught panic never unwinds through the guard's own drop point and the mutex is never poisoned
    /// by an isolated panic (verified against `std::sync::Mutex`'s actual poison semantics -- it
    /// poisons only when a guard is dropped while the thread is *currently* unwinding, and
    /// `catch_unwind` stops that unwind before it ever reaches this frame). The caught `Err` payload
    /// is explicitly [`std::mem::forget`]-ten rather than simply dropped (Pass P5 holistic-review,
    /// round-4 review of this same pass): an ordinary panic payload's `Drop` is a no-op, but nothing
    /// stops a sufficiently adversarial sink from using [`std::panic::panic_any`] with a payload whose
    /// own `Drop` impl itself panics -- an *ordinary* drop of that payload right here, still inside
    /// `observe_table`'s own frame and no longer inside `catch_unwind`, would let that second panic
    /// unwind through `guard`'s own drop point uncaught, poisoning the mutex and altering the caller's
    /// outcome after all. `mem::forget` never runs the payload's destructor at all, so this second
    /// unwind can never happen. This does leak the payload every time a sink panics, and
    /// `panic_any` places no bound on how large that payload may be (round-5 review of this same pass:
    /// an earlier version of this comment called the leak "tiny, bounded," which overstates it -- a
    /// long-running session whose sink panics on every observation leaks once per observation, not
    /// once total) -- but the sub-slice's own contract has no notion of a memory-exhaustion failure
    /// mode to weigh this against, and a caller supplying a sink that panics on every call is already
    /// getting no useful observation from it regardless; the deliberate trade is a leaked payload for a
    /// panicking sink versus a poisoned mutex and an altered outcome for a well-behaved caller, and
    /// only the sink misbehaving determines whether the trade is ever paid at all.
    fn observe_table(&self, presentation: &TablePresentation) {
        let mut guard = self.lock();
        if let Err(payload) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            guard.observe_table(presentation);
        })) {
            std::mem::forget(payload);
        }
    }

    /// See [`Self::observe_table`]'s own doc comment for the panic-isolation rationale, which applies
    /// identically here.
    fn observe_rows(&self, columns: &[String], rows: &[Vec<grax_wire::WireCell>]) {
        let mut guard = self.lock();
        if let Err(payload) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            guard.observe_rows(columns, rows);
        })) {
            std::mem::forget(payload);
        }
    }

    /// Recovers a poisoned lock rather than propagating a second panic. In practice `observe_table`/
    /// `observe_rows` above already isolate a panicking sink before it can poison this mutex; this
    /// stays as a defensive fallback for any panic that reaches the lock by some other path, so that
    /// losing observation alone can never additionally corrupt an otherwise-healthy session's
    /// shutdown path.
    fn lock(&self) -> std::sync::MutexGuard<'_, Box<dyn ObservationSink>> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

/// The shipped binary's own sink: observes nothing. Exists so a caller need not special-case "no
/// tap" as a distinct code path from "a tap that does nothing."
pub struct DiscardObservation;

impl ObservationSink for DiscardObservation {
    fn observe_table(&mut self, _presentation: &TablePresentation) {}
    fn observe_rows(&mut self, _columns: &[String], _rows: &[Vec<grax_wire::WireCell>]) {}
}

/// Execute one `-c <statement>` invocation to completion and return its process outcome.
pub fn execute_command(
    target: TargetSpec,
    command: &str,
    out: &mut dyn OutputSink,
    tap: &ObservationTap,
) -> std::process::ExitCode {
    application::execute_command(target, command, out, tap)
}

/// Execute a piped (non-terminal) input stream to completion and return its process outcome.
pub fn execute_piped(
    target: TargetSpec,
    reader: &mut dyn std::io::BufRead,
    out: &mut dyn OutputSink,
    tap: &ObservationTap,
) -> std::process::ExitCode {
    application::execute_piped(target, reader, out, tap)
}

/// Execute an interactive terminal session to completion and return its process outcome.
pub fn execute_terminal(
    target: TargetSpec,
    terminal: TerminalAdapter<'_>,
    out: &mut dyn OutputSink,
    tap: &ObservationTap,
) -> std::process::ExitCode {
    application::execute_terminal(target, terminal, out, tap)
}

/// Starts a thread that runs a statement, with the stack one needs.
///
/// # Panics
///
/// If the thread cannot be started, as `std::thread::spawn` does.
pub(crate) fn spawn_statement_thread<T: Send + 'static>(
    work: impl FnOnce() -> T + Send + 'static,
) -> std::thread::JoinHandle<T> {
    std::thread::Builder::new()
        .name("grax-statement".to_owned())
        .stack_size(grax_core::STATEMENT_THREAD_STACK_BYTES)
        .spawn(work)
        .expect("spawn a statement thread")
}
