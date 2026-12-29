//! `grax` — the shell entrypoint (P6 slice 1b, extended by slices 2a-2b; sub-slice 5d adds
//! `grax connect <url>` as an equally first-class starting target, plus runtime `:connect`/`:open`
//! switching between embedded and remote targets for the whole session -- see `PreparedTarget`,
//! `run_switching_loop`, and `attempt_switch` below). Accepts `grax open <path>`, optionally
//! followed by `-c <statement>` (sub-slice 3d, Story 3): without
//! `-c`, a successful open begins accumulating entered lines, using the real
//! query lexer to find each statement's terminating `;`, until the input stream is exhausted or
//! exact `:quit` is entered; with `-c`, the supplied statement is dispatched exactly once through
//! `run_command`, which never reads stdin and never enables either reader below (see
//! `run_command`'s own doc comment). Whether stdin is a real terminal is checked once at startup
//! (`select_reader_kind`); a non-terminal (piped/redirected) stdin always uses the plain reader,
//! which writes no prompt of any kind to stdout (Story 3d-S1) -- rendered results and command
//! output (e.g. `:help`) still use stdout, while diagnostics remain on stderr as before. A real
//! terminal with a `rustyline`-supported `TERM` reads and edits each line with a real
//! editor (cursor movement, insertion, deletion, correction) before it is submitted; an unsupported
//! `TERM` (`dumb`, `cons25`, `emacs`) degrades to rustyline's own line-at-a-time fallback, analogous
//! to but not shared with the plain reader. Every statement the terminal reader dispatches is also
//! recorded, verbatim plus its restored terminator, into that session's in-memory `rustyline` history
//! the moment it reaches the accumulator's `Complete` boundary -- regardless of whether it then
//! executes successfully -- with no history of any kind on the plain reader. Terminal sessions load
//! persistent history from `GRAX_HISTORY_FILE` at startup (Story 4) and save it on clean `:quit`
//! exit (Story 5); the plain reader performs no history I/O. A colon-prefixed line is intercepted as a
//! meta-command only when no statement is already
//! accumulating: `:help` prints the current command list, `:quit` exits through explicit scheduler
//! shutdown, and any other unsupported command is reported and the session continues (prompting
//! again on the terminal reader; reading the next line promptlessly on the plain reader). Every complete
//! statement, once its terminator is found, executes through whichever backend is currently selected
//! (the embedded facade, or a remote connection -- sub-slice 5d) and renders through whichever
//! `FormatSelection` is currently active (the sub-slice 1a table renderer by default, or JSON/NDJSON
//! after `:format`); multiple statements found on one physical line dispatch serially without an extra
//! prompt or read between them. A definitive lexical fault is diagnosed immediately, before dispatch,
//! using the same located-diagnostic renderer a post-dispatch parse failure uses. A failed open
//! reports why and never prompts. A per-statement execution, rendering, or pre-dispatch lexical
//! failure is reported and the shell continues; a shell input/output failure remains terminal. On the
//! plain reader, real end-of-input while a statement is genuinely incomplete is reported and exits
//! non-zero, distinct from a clean exit with nothing pending. The terminal reader distinguishes
//! Ctrl-D by accumulator state: at a fresh (empty) prompt it exits through the same orderly
//! scheduler-join path as `:quit`; mid-statement (accumulator Active) it abandons the accumulated
//! input, resets to a fresh prompt, and continues. Ctrl-C means one of two different things on the
//! terminal reader, decided entirely by who owns the terminal when it is pressed. **While the editor
//! owns it** (during `readline` on a rustyline-supported `TERM`), it is a keystroke: `rustyline`
//! reports `Interrupted`, the accumulated input is abandoned, and a fresh prompt follows -- the 2b
//! behavior, unchanged. **While a statement is executing** (`dispatch_line`, after `readline` has
//! returned and restored the terminal), it is a real SIGINT routed to this shell's own handler, which
//! fires the current statement's cancellation token — whether the slot is `Pending` (the
//! publish-to-spawn gap, Story 4) or `Running` (Story 3). Firing the token is not the same event as
//! the statement being cancelled, and neither is the keypress the same event as firing the token:
//! the handler thread that routes SIGINT to `cancel_running()` runs asynchronously with respect to
//! both the keystroke and the engine, so what actually determines the outcome is not when the key
//! was pressed but whether the token was fired *and observed* by one of the engine's own internal
//! cooperative checks before execution's *last* such check runs -- only then is a typed cancellation
//! from execution guaranteed. A token fired (however promptly) only after that last check leaves
//! execution's already-produced result unaffected. That execution result is not the whole story on the
//! active-transaction path, though: `Backend::execute_active_statement` renders it afterward, as a *separate*
//! step with its own, independent chance of failure -- so the complete pipeline outcome for that path
//! is not fixed until `Backend::execute_active_statement` itself returns, strictly later than execution's own
//! last cooperative check. Whether the *shell* then reports that real, final outcome or something
//! else depends on a second, independent race: the handler's registry claim versus the shell's own
//! post-execution registry call. On the idle path (a spawned, joined worker -- Story 3/7), a claim
//! that wins this second race suppresses the display in favor of `CancellationWon` for any outcome
//! that is not already a durably committed write (Story 8, AC6) -- only an already-durable write's
//! result can never be suppressed this way. On the active-transaction path (synchronous on this same
//! thread, no worker at all -- Phase 6 Slice 4c, Story 5), that second race is never consulted:
//! whatever `Backend::execute_active_statement` returns -- a rendered success (rows, or -- since
//! Phase 6 Slice 6a Story 8 -- a rendered `EXPLAIN`/`PROFILE` plan tree), an execution error, or a
//! rendering error -- is always reported as-is, because that race has no bearing on what the pipeline
//! actually produced or on whether the transaction is now poisoned
//! (`WriteTxn::run_statement_controlled` alone decides that, strictly before
//! `Backend::execute_active_statement` returns). Its poisoning matrix (Phase 6 Slice 6a Story 7):
//! a parse failure never poisons, and a failed `EXPLAIN` never poisons on any path (it never
//! executes -- ADR-064/AC4); every other bind/execution-boundary failure does, including a failed
//! `PROFILE` (which *does* execute, so a `PROFILE` prefix never changes whether an otherwise
//! identical failure poisons). A later rendering failure never poisons either, since it happens
//! after the engine call already returned `Ok`.
//! The handler is installed for the terminal reader only: the plain (piped/redirected) reader keeps
//! the default SIGINT disposition, so `grax open db < script` stays interruptible in the ordinary way.
//!
//! On the plain reader's stream exhaustion (clean or incomplete), or `:quit` /
//! Ctrl-D-at-fresh-prompt from the terminal reader, the shell explicitly
//! requests and joins index-scheduler shutdown, so a worker panic is a reported terminal failure
//! instead of a `Drop`-time detail silently discarded; all other exits (terminal I/O errors, plain
//! I/O failures, Ctrl-C/Ctrl-D-mid-statement) rely only on `Database`'s implicit `Drop`-time
//! shutdown.
//!
//! Phase 6 Slice 7, sub-slice 7a, Story 2b: rehomed from the shipped binary's own crate root into
//! this library-private module. `backend`/`embedded_backend`/`remote_backend`/`shell_state`/
//! `statement_control` are now declared as this crate's own top-level sibling modules (in `lib.rs`),
//! not nested under this one -- their existing `use crate::{…}` imports of this module's items keep
//! resolving via `lib.rs`'s `pub(crate) use application::{…}` re-export, so none of those five files
//! needed to change. No `#![forbid(unsafe_code)]` here: this is an ordinary library module now, not
//! a crate root, and `lib.rs`'s crate-level forbid already covers it.

use std::io::BufRead;
use std::path::PathBuf;
use std::process::ExitCode;

use crate::backend::RenderedStatement;
use crate::{
    backend, embedded_backend, remote_backend, shell_state, statement_control, LineEvent,
    OutputSink, ParsedArgs, TargetSpec, TerminalAdapter,
};

const HELP_TEXT: &str =
    ":help - show this help\n:quit - exit the shell\n:connect <url> - switch to a remote backend\n:open <path> - switch to a local embedded database\n:format table|json|ndjson - select output format (default: table)\n:timing on|off - show or hide elapsed time (default: on)\n:source <file> - run statements from a file\n:schema - show interned labels, relationship types, and property keys\n:indexes - show current logical index mappings\n:index-job <job-id> - show one durable index job's state, progress, and error\n:create-index <label> <property> - synthesize and run CREATE INDEX ON :label(property)\n:drop-index <label> <property> - synthesize and run DROP INDEX ON :label(property)\n:explain <query> - synthesize and run EXPLAIN <query> (plan only, never executes)\n:profile <query> - synthesize and run PROFILE <query> (executes; renders the profiled plan)\n:unwind <row-list> <consumer-clause> - bind a bounded scalar row list as r and run UNWIND $rows AS r <consumer-clause>\n:begin - start an explicit write transaction\n:commit - commit the active transaction\n:rollback - discard the active transaction";

/// Maximum nested `:source` depth. Bounds a self-referencing or mutually-recursive sourced-file
/// cycle to a fixed, safe number of frames instead of a stack overflow or a hang -- generous for
/// any legitimate script-composition use, far below any real stack-overflow risk given each
/// nesting level's modest frame size (a `source_file` call plus one `dispatch_line` call).
const MAX_SOURCE_DEPTH: usize = 16;

/// The shell's runtime-selectable target, owning exactly the resources that are independent of
/// whatever adapter later borrows them (Phase 6 Slice 5, sub-slice 5d, Story 2a). Never contains an
/// `EmbeddedBackend`, a `ShellSession`, a `grax::WriteTxn`, or any reference into itself -- this is
/// how runtime switching (Story 4) avoids the self-referential-struct problem an
/// always-owned-and-always-borrowed embedded backend would otherwise pose, with no new Cargo
/// dependency, `unsafe` code, owner thread, or `Box::leak`. Holds
/// `embedded_backend::OpenedDatabase`, not a raw `grax::Database`, so this file's own production code
/// never uses that type as a concrete type anywhere (this doc comment is stripped before the check
/// runs, per `crates/grax-cli/tests/backend_boundary.rs`'s own Story 24 invariant, which scans
/// production code only).
pub(crate) enum PreparedTarget {
    Embedded(embedded_backend::OpenedDatabase),
    Remote(remote_backend::RemoteBackend),
}

/// Run `f` against one target residence. For an embedded target, constructs exactly one
/// `EmbeddedBackend<'db>` borrowing the owned database for the full visit (via
/// `OpenedDatabase::visit`) -- so an explicit transaction opened during the visit still spans
/// arbitrarily many statements on it, exactly as today. For a remote target, lends the
/// already-owned `RemoteBackend` directly (it already implements `Backend` itself; no separate
/// adapter is constructed). This function's own body is unchanged by Story 4: each of
/// `run_terminal_shell`/`run_plain_shell`/`run_command` (Phase 6 Slice 5, sub-slice 5d, Story 4) now
/// calls it repeatedly, via the one shared `run_switching_loop` below (Story 16's own round-3 review
/// fix extracted what were three separate, identical copies of this loop into that single function),
/// rather than the single call `main()` used to make directly.
fn visit_target<R>(
    target: PreparedTarget,
    f: impl FnOnce(&dyn backend::Backend) -> R,
) -> (R, PreparedTarget) {
    let result = match &target {
        PreparedTarget::Embedded(database) => database.visit(|backend| f(backend)),
        PreparedTarget::Remote(remote_backend) => f(remote_backend),
    };
    (result, target)
}

/// Close what a target owns once nothing borrows it. A remote target owns no database.
fn close_target(target: PreparedTarget) -> Result<(), embedded_backend::CloseFailure> {
    match target {
        PreparedTarget::Embedded(database) => database.close(),
        PreparedTarget::Remote(_) => Ok(()),
    }
}

/// Report a failed close, while its handle is still held: destroying the handle can block for as
/// long as the engine's job is stuck, so what the user needs to know then is said first.
fn report_unclosed(
    prefix: &str,
    failure: &embedded_backend::CloseFailure,
    out: &mut dyn OutputSink,
) {
    out.write_line_err(&format!("{prefix}: {failure}"));
    if failure.ran_out_of_time() {
        // An interactive session handles Ctrl-C itself, and no statement is running to cancel.
        out.write_line_err(&format!(
            "note: the committed data is safe. If this process does not go on or exit, it may be \
             killed; where Ctrl-C does not end it, use `kill -9 {}`",
            std::process::id()
        ));
    }
}

/// [`close_target`] for a target that is given up on an error path: a failure is reported and
/// whether there was one is returned.
fn close_abandoned(target: PreparedTarget, out: &mut dyn OutputSink) -> bool {
    let closed = close_target(target);
    if let Err(failure) = &closed {
        report_unclosed("error: failed to close the database", failure, out);
    }
    closed.is_err()
}

/// A session in which a candidate it gave up could not be closed does not end in success.
fn fail_if_unclosed(code: ExitCode, state: &shell_state::PersistentShellState) -> ExitCode {
    if state.close_failed && code == ExitCode::SUCCESS {
        ExitCode::FAILURE
    } else {
        code
    }
}

/// What one target residence (one `visit_target` call) produced (Phase 6 Slice 5, sub-slice 5d, Story
/// 4): either the shell is genuinely exiting with this `ExitCode` (an ordinary
/// `LeaveReason::CleanQuit`/`Other`, handled exactly as each caller already did before this story), or
/// the residence ended because of a successful `:connect`/`:open` -- the owned candidate target the
/// caller's own outer target-switching loop must now visit instead, ending the old borrow (by simply
/// letting `visit_target`'s own call return), closing the old owned target, and installing the
/// candidate owner in its place.
enum TargetResult {
    Exit(ExitCode),
    Switch(PreparedTarget),
}

/// The one shared outer target-switching loop (Phase 6 Slice 5, sub-slice 5d, Story 4): visit the
/// current target, and either return its final `ExitCode` or move on to the `Switch` candidate and
/// visit again. `run_command`/`run_terminal_shell`/`run_plain_shell` each call this instead of
/// carrying their own copy of the loop, so there is exactly one piece of code that owns `target`'s
/// reassignment-and-re-entry step -- and Story 16's registry-survival test drives this exact
/// function too, rather than a hand-rolled reimplementation of its shape, so a regression to the
/// loop itself (not just to the per-residence logic each caller's `visit` closure supplies) fails
/// identically in production and in that test.
fn run_switching_loop(
    mut target: PreparedTarget,
    out: &mut dyn OutputSink,
    mut visit: impl FnMut(&dyn backend::Backend, &mut dyn OutputSink) -> TargetResult,
) -> ExitCode {
    let mut departed_unclosed = false;
    loop {
        let (result, visited) = visit_target(target, |backend| visit(backend, &mut *out));
        match result {
            TargetResult::Exit(code) => {
                let unclosed = close_abandoned(visited, out);
                return if (unclosed || departed_unclosed) && code == ExitCode::SUCCESS {
                    ExitCode::FAILURE
                } else {
                    code
                };
            }
            TargetResult::Switch(candidate) => {
                if let Err(failure) = close_target(visited) {
                    report_unclosed(
                        "warning: failed to close the departing database",
                        &failure,
                        out,
                    );
                    departed_unclosed = true;
                }
                target = candidate;
            }
        }
    }
}

/// The common switch coordinator (Phase 6 Slice 5, sub-slice 5d, Story 4): call the OLD backend's
/// no-op-safe `rollback_transaction()` then `shutdown()`, publishing `candidate` if `shutdown()`
/// succeeds -- or, as of the post-completion holistic-review follow-up below, if it fails specifically
/// because the embedded scheduler panicked (a distinct, deliberately still-recoverable case; see that
/// paragraph). Every other `shutdown()` failure still refuses. Callers must already have refused the
/// request (never calling this function at all) when
/// `old_backend.transaction_is_active()` -- that guard is deliberately not repeated here, since it
/// must run *before* `candidate` is even constructed (a refused switch must not construct a
/// candidate at all), which only each meta-command's own arm can enforce. Given
/// that guard already passed, this function's own `rollback_transaction()` call is always a genuine
/// no-op in practice -- kept only to mirror `shutdown_and_exit`'s own identical pairing for its own
/// callers' orderly exit paths (shared by every controlled entry and the terminal path alike, not
/// exclusively a real OS process exit -- see `shutdown_and_exit`'s own doc comment), so the two "tear
/// down the old backend" sequences never silently diverge. Never calls
/// `ControlRegistry::begin_shutdown()`: that flag has no reset and would permanently disable Ctrl-C for
/// the surviving session -- appropriate only for an orderly exit path, never a switch. Shared
/// verbatim by `:connect` (this story) and `:open` (Story 5), which each supply their own already-
/// validated `candidate` and their own attempted-target diagnostic on `Err`.
///
/// Sub-slice 5d post-completion holistic-review follow-up: a `grax::Error::Scheduler(_)` shutdown
/// failure -- the embedded scheduler's own worker thread panicked, whether earlier in the session or
/// while this very `shutdown()` call was waiting on `join()` -- is deliberately NOT refused like every
/// other failure. `IndexScheduler::join` (`crates/grax-storage/src/scheduler.rs`) releases the
/// governor reservation and the singleton scheduler claim unconditionally, in the same block that
/// records the terminal state, whether the join observes `Ok` or a panic -- so by the time this
/// specific error reaches here, the old backend's own SCHEDULER resources are ALREADY fully released
/// (the owned database handle itself still lives on, normally, until the old `PreparedTarget` value is
/// later closed); refusing would provide no additional safety benefit and would instead trap the user
/// forever, since `SchedulerState` never regresses from `Panicked` and every future switch attempt from
/// this same backend would rediscover the identical state. `shutdown_and_exit` -- reached from every
/// orderly exit path, controlled and terminal alike -- is unaffected: reporting a non-zero `ExitCode`
/// for a panicked scheduler when a session actually ends is legitimate and traps no one.
fn attempt_switch(
    old_backend: &dyn backend::Backend,
    candidate: PreparedTarget,
    out: &mut dyn OutputSink,
    close_failed: &mut bool,
) -> Result<PreparedTarget, backend::BackendError> {
    old_backend.rollback_transaction();
    match old_backend.shutdown() {
        Ok(()) => Ok(candidate),
        Err(backend::BackendError::Embedded(grax::Error::Scheduler(_))) => {
            out.write_line_err("warning: the departing target's own background index scheduler had panicked; its \
                 scheduler resources were already released, so the switch is proceeding anyway (any \
                 in-progress index maintenance work on that database was left durable and will \
                 resume correctly if it is reopened)");
            Ok(candidate)
        }
        Err(error) => {
            *close_failed |= close_abandoned(candidate, out);
            Err(error)
        }
    }
}

/// A remote mutation's own failure taxonomy (Phase 6 Slice 5, sub-slice 5c, Story 6, AC10's own
/// client-only classification).
///
/// `DefinitelyNotApplied` and `DefinitiveServer` are each something the client can assert **with
/// certainty** about a mutation that did NOT durably commit: the request was provably never dispatched,
/// or the server itself decoded, decided, and reported a failure under its own pre-commit contract.
/// The exception is a `DefinitiveServer` failure with the code `OUTCOME_UNKNOWN`, by which the server
/// says that it cannot tell; [`recoverable_failure_for`] treats it as undetermined.
///
/// `ProtocolOrConsumer` is **NOT** such an assertion, and an earlier version of this doc comment
/// wrongly said it was (found by sub-slice 5e's holistic review). It means only that the client could
/// not interpret the response to a request it had already dispatched -- for instance a declared
/// `Content-Length` over the cap whose body does not show that it answers this request. The server may well have committed. It therefore contributes
/// `RecoverableFailure::OutcomeUnknown`, exactly like `StatementFailure::OutcomeUnknown`, and its
/// rendered diagnostic says so; it stays a distinct variant only because naming the specific protocol
/// defect is more useful to a human than a generic uncertainty message. Wholly
/// `grax-cli`-internal -- `grax-wire`'s own DTO/consumer shapes are unchanged and expose nothing
/// like this taxonomy. Every variant is now constructed in production by `run_statement`
/// (`DefinitelyNotApplied`/`DefinitiveServer`: Cluster 4, Stories 10-11; `ProtocolOrConsumer`:
/// Cluster 5, Story 13).
pub(crate) enum RemoteMutationFailure {
    /// A pre-dispatch local failure (URL/serialization/connect) -- the mutation definitely never
    /// reached the server.
    DefinitelyNotApplied(String),
    /// A decoded, well-formed server failure -- the server executed, decided, and reported a
    /// sanitized error. Wraps [`grax_wire::ConsumerFailure`] unchanged for every field EXCEPT
    /// `partial_plan`: `run_statement_with_owner`'s own admission gate (Phase 6 Slice 6b, Story 9,
    /// AC7) strips a `partial_plan` that does not genuinely belong to a `PROFILE` failure before
    /// this variant is constructed, so a `Some(..)` here is always a genuine partial profile, never
    /// a well-formed-but-wrong-shaped attachment (`code`/`message` are always the server's own real,
    /// unmodified fields).
    /// The second field is the same client-observed round-trip duration the success `Rows`/`Plan`
    /// arms already carry (Phase 6 Slice 6, sub-slice 6c, Story 4) -- consulted only when
    /// `.0.partial_plan` is genuinely present.
    DefinitiveServer(grax_wire::ConsumerFailure, std::time::Duration),
    /// A complete but invalid response (a malformed envelope, a status/body mismatch, a redirect), or
    /// any other local protocol/consumer defect on a FULLY received response.
    ProtocolOrConsumer(String),
    /// The server applied the write and its answer is too large for the client to read.
    CommittedNotShown(String),
}

/// A single statement's failure. `Execution` and `Rendering` distinguish an engine execution failure
/// from a failure to render an otherwise-successful result -- two different subsystems, two different
/// messages. `Remote`, `RemotePartialProfile`, `RemoteMutation`, and `OutcomeUnknown` (Phase 6 Slice
/// 5, sub-slice 5b/5c, plus Slice 6b Story 9) then distinguish a remote connection's own failure
/// modes: `Remote`/`RemotePartialProfile` for a read's coarse, untaxonomized failure (the latter
/// additionally carrying a genuine partial profiled plan); `RemoteMutation`/`OutcomeUnknown` for a
/// classified mutation's own definitive-vs-uncertain taxonomy (see each variant's own doc comment
/// below).
pub(crate) enum StatementFailure {
    Execution(grax::Error),
    Rendering(grax_cli::RenderError),
    /// A statement that commits on its own did so, and its result then failed to render.
    CommittedNotShown(grax_cli::RenderError),
    /// Phase 6 Slice 5, sub-slice 5b, Story 6: a remote connection's own transport/protocol/
    /// classification failure -- deliberately a bare `String`, not a `grax::Error` (nothing over a
    /// remote connection ever produced one) and not `RenderError` (nothing failed to render;
    /// nothing was successfully classified enough to *reach* rendering). Remains this coarse for a
    /// read today: sub-slice 5c's own later remote-failure-classification work (Stories 11-13) built
    /// a disjoint sibling taxonomy (`RemoteMutation`/`OutcomeUnknown`, below) for a classified
    /// *mutation* only, rather than narrowing `Remote` itself -- a read's own remote failure has no
    /// "definitively not applied"/"outcome unknown" distinction to make, since a read has nothing to
    /// have applied.
    Remote(String),
    /// A remote READ's own definitive server failure that carries a genuine partial profiled plan
    /// (ADR-064's `ProfileOutcome::Partial`, the remote analogue of 6a's own `grax::Error::
    /// ProfileFailed` -- Phase 6 Slice 6b, Story 9, AC7). "Genuine" is load-bearing: constructed only
    /// when `run_statement_with_owner`'s own admission gate confirms the original request was itself
    /// `PROFILE`-modified AND the carried plan is genuinely profiled -- never merely because the
    /// server attached SOME plan (AC7's own "never masquerades" clause). Kept as its own variant
    /// rather than widening `Remote(String)` to `Remote(String, Option<WirePlanDocument>)` (the
    /// sub-slice division's own "minimally-rippling carrier" planning note): every existing
    /// `Remote(String)` construction site and test -- none of which ever needed to carry a plan --
    /// stays untouched. A classified WRITE's own definitive server failure never needs this: it
    /// reuses `RemoteMutation(DefinitiveServer(..))`, whose own doc comment describes the identical
    /// admission gate applied to the plan it may carry.
    RemotePartialProfile {
        message: String,
        partial_plan: grax_wire::WirePlanDocument,
        /// The client-observed round-trip duration for this request (Phase 6 Slice 6, sub-slice 6c,
        /// Story 4) -- the same measurement the success `Rows`/`Plan` arms already carry, reused
        /// here rather than re-measured.
        elapsed: std::time::Duration,
    },
    /// A classified remote mutation's own failure (Phase 6 Slice 5, sub-slice 5c, Story 6;
    /// constructed in production by `run_statement`, Clusters 4-5: `DefinitelyNotApplied`/
    /// `DefinitiveServer` in Cluster 4, `ProtocolOrConsumer` in Cluster 5). Two of its three variants
    /// are definitive; `ProtocolOrConsumer` is not -- see [`RemoteMutationFailure`].
    RemoteMutation(RemoteMutationFailure),
    /// The client cannot know whether a dispatched mutation committed -- transport was lost after
    /// dispatch, before any definitive response arrived (Phase 6 Slice 5, sub-slice 5c, Story 6;
    /// constructed in production by `run_statement`, Cluster 4, Story 12). NOT nested inside
    /// `RemoteMutation`: deliberately its own top-level sibling, since "we don't know" is a
    /// fundamentally different kind of thing from "we know it failed". Carries no payload -- the
    /// presentation text is a fixed, canned statement of uncertainty, per the sub-slice division's own
    /// "Presentation text" governance decision.
    ///
    /// It is **not** the only uncertain outcome, though an earlier version of this comment implied so
    /// by calling `RemoteMutationFailure` "exclusively for DEFINITIVE failures":
    /// `RemoteMutation(ProtocolOrConsumer(..))` is equally undetermined and contributes the same
    /// `RecoverableFailure::OutcomeUnknown`. It stays a separate variant because it can name the
    /// specific protocol defect, which this one deliberately cannot.
    OutcomeUnknown,
}

/// The start of the diagnostic for a write that was saved and cannot be shown.
const COMMITTED_NOT_SHOWN: &str = "the change was committed, but its result could not be shown";

/// The bare diagnostic text for a [`StatementFailure`], independent of its own source statement
/// text. Used by every test that needs a `StatementFailure`-shaped diagnostic message (collapsing
/// what were 18 independently duplicated inline matches, plus 2 more `WorkerOutcome`-shaped ones,
/// across `statement_worker.rs`'s test module into calls to this one function -- Phase 6 Slice 5,
/// sub-slice 5c, Story 6) and by [`report_statement_diagnostic`]'s own production reporter for every
/// variant except `Execution`, which additionally needs the statement's own source text (via
/// [`grax_cli::render_execution_diagnostic`]) and so keeps its own special-cased call site.
pub(crate) fn diagnostic_message(failure: &StatementFailure) -> String {
    match failure {
        StatementFailure::Execution(error) => error.to_string(),
        StatementFailure::Rendering(error) => format!("failed to render result: {error}"),
        StatementFailure::CommittedNotShown(error) => {
            format!("{COMMITTED_NOT_SHOWN}: failed to render result: {error}")
        }
        StatementFailure::Remote(message) => message.clone(),
        StatementFailure::RemotePartialProfile { message, .. } => message.clone(),
        StatementFailure::RemoteMutation(RemoteMutationFailure::DefinitelyNotApplied(reason)) => {
            format!("{reason} (definitively not applied)")
        }
        StatementFailure::RemoteMutation(RemoteMutationFailure::DefinitiveServer(failure, _)) => {
            format!("{} ({:?})", failure.message, failure.code)
        }
        StatementFailure::RemoteMutation(RemoteMutationFailure::CommittedNotShown(reason)) => {
            format!("{COMMITTED_NOT_SHOWN}: {reason}")
        }
        StatementFailure::RemoteMutation(RemoteMutationFailure::ProtocolOrConsumer(reason)) => {
            // The reason names the protocol defect; the suffix is the part that matters for
            // truthfulness. The request WAS dispatched, so an undecodable response leaves the commit
            // status genuinely unknown -- without this, "response ... could not be interpreted" reads
            // like a purely client-side problem and invites the reader to assume nothing happened.
            format!("{reason} (the client cannot know whether the mutation committed)")
        }
        StatementFailure::OutcomeUnknown => {
            "OutcomeUnknown: the client cannot know whether the mutation committed".to_string()
        }
    }
}

/// The partial profiled plan `failure` carries, if any, alongside its own client-observed round-trip
/// duration (Phase 6 Slice 6b, Story 9, AC7; widened Phase 6 Slice 6c, Story 4, AC2) -- the remote
/// counterpart to `grax_cli`'s own embedded `partial_plan` helper (`diagnostic.rs`), over
/// `StatementFailure` instead of `grax::Error`. Exhaustive, no wildcard, matching that same
/// discipline: a future `StatementFailure` variant that could carry a plan must be a deliberate
/// decision here, not a silent no-render.
fn remote_partial_plan(
    failure: &StatementFailure,
) -> Option<(&grax_wire::WirePlanDocument, std::time::Duration)> {
    match failure {
        StatementFailure::RemotePartialProfile {
            partial_plan,
            elapsed,
            ..
        } => Some((partial_plan, *elapsed)),
        StatementFailure::RemoteMutation(RemoteMutationFailure::DefinitiveServer(
            failure,
            elapsed,
        )) => failure.partial_plan.as_ref().map(|plan| (plan, *elapsed)),
        StatementFailure::Execution(_)
        | StatementFailure::Rendering(_)
        | StatementFailure::CommittedNotShown(_)
        | StatementFailure::Remote(_)
        | StatementFailure::RemoteMutation(
            RemoteMutationFailure::DefinitelyNotApplied(_)
            | RemoteMutationFailure::ProtocolOrConsumer(_)
            | RemoteMutationFailure::CommittedNotShown(_),
        )
        | StatementFailure::OutcomeUnknown => None,
    }
}

/// A statement's failure bundled with its own owned source-line text (Phase 6 Slice 5, Story 7): the
/// two pieces of information every diagnostic reporter needs, carried as one self-contained value
/// instead of two parallel parameters. This is what lets a caller across the shell-facing
/// [`crate::backend::Backend`] trait report a failure without a second, independently-threaded copy
/// of the statement's source text.
pub(crate) struct StatementDiagnostic {
    pub(crate) failure: StatementFailure,
    pub(crate) source: String,
    /// The caller-observed wall time around this statement's own execution attempt (Phase 6 Slice 6,
    /// sub-slice 6c, Story 4). Consulted only by `statement_diagnostic_line`'s own `StatementFailure
    /// ::Execution` arm, for a genuine partial-PROFILE failure; `Duration::ZERO` is a harmless,
    /// unconsulted placeholder everywhere else (a lexer fault, a rendering failure, `OutcomeUnknown`,
    /// or any remote failure, whose own elapsed -- if any -- travels on the failure value itself via
    /// `remote_partial_plan`, not here).
    pub(crate) elapsed: std::time::Duration,
}

/// Nested `:source` state: how many levels deep the current dispatch is, and the innermost
/// active file's path (`None` at the top level -- the terminal reader, the piped reader, or
/// `run_command`'s own one-shot dispatch; all three pass [`SourceContext::TOP_LEVEL`]). Grouped
/// into one `Copy` value so `dispatch_line` carries both the recursion bound (`MAX_SOURCE_DEPTH`)
/// and enough context to attribute a statement-level failure to the *specific* sourced file it
/// occurred in -- including when that file was itself reached through an outer `:source` --
/// without adding a further parameter past clippy's too-many-arguments threshold.
#[derive(Clone, Copy)]
pub(crate) struct SourceContext<'a> {
    depth: usize,
    path: Option<&'a str>,
}

impl SourceContext<'_> {
    pub(crate) const TOP_LEVEL: SourceContext<'static> = SourceContext {
        depth: 0,
        path: None,
    };

    /// Print `in :source {path}: ` immediately before a statement-level diagnostic, so a failure
    /// inside a sourced file -- however deeply nested -- remains attributable to the specific
    /// file it occurred in. A no-op at the top level -- the terminal reader, the piped reader, or
    /// `run_command`'s one-shot dispatch (`path` is `None` for all three) -- leaving every
    /// top-level diagnostic byte-identical to before this story.
    fn announce_before_diagnostic(&self, out: &mut dyn OutputSink) {
        if let Some(path) = self.path {
            out.write_line_err(&format!("in :source {path:?}:"));
        }
    }
}

/// The output format the session uses for completed statement results. Initialized to `Table` for
/// every new session; updated by the `:format` meta-command; never persisted across sessions.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum FormatSelection {
    Table,
    Json,
    Ndjson,
}

/// The backend-neutral carrier the shared dispatcher passes to every `Backend::execute_idle_statement`/
/// `execute_active_statement` call (Phase 6 Slice 6, sub-slice 6c): the session's current output
/// format plus its current timing selection. `format` stays this module's own, private
/// [`FormatSelection`] (Phase 6 Slice 7, sub-slice 7a, Pass P2 rehomed this whole module -- and
/// `FormatSelection` with it -- from the shipped binary's own crate root into the library; it is not
/// part of the public application-entry boundary); `timing` is the library's public
/// [`grax_cli::TimingSelection`] since the timing-aware renderer functions it governs live on the
/// presentation side.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) struct PresentationOptions {
    pub(crate) format: FormatSelection,
    pub(crate) timing: grax_cli::TimingSelection,
}

impl PresentationOptions {
    /// `format` at the session's own default timing selection (on) -- used by every call site that
    /// has an explicit format opinion but no reason to force timing off. This is only the SESSION's
    /// initial value; `:timing off` (sub-slice 6c, Pass P5) can and does change it afterward via the
    /// session's own persistent `PresentationOptions`, which this constructor does not touch.
    pub(crate) fn new(format: FormatSelection) -> Self {
        Self {
            format,
            timing: grax_cli::TimingSelection::On,
        }
    }

    /// The session default: table format, timing on.
    pub(crate) fn default_on() -> Self {
        Self::new(FormatSelection::Table)
    }
}

/// The plan-summary kind for a statement that is KNOWN to have produced a `StatementOutcome::Plan`/
/// `EngineResult::Plan` (Phase 6 Slice 6, sub-slice 6c, Story 3) -- i.e. called only from a
/// `Plan`-branch arm, where the engine's own contract already guarantees `executable` was EXPLAIN-
/// or PROFILE-modified (no other statement shape can reach this branch). Re-parses rather than
/// inspecting the returned plan document itself, per this story's own "never infer from node
/// profiles" rule (an empty plan forest can't otherwise distinguish the two). Mirrors the established
/// `is_explain_admitted`-style re-parse precedent in `remote_backend.rs` (sub-slice 6b).
pub(crate) fn plan_summary_kind(executable: &str) -> grax_cli::PlanSummaryKind {
    match grax_query::parse_statement(executable) {
        Ok(grax_query::ParsedStatement {
            modifier: Some(grax_query::StatementModifier::Explain),
            ..
        }) => grax_cli::PlanSummaryKind::Planning,
        Ok(grax_query::ParsedStatement {
            modifier: Some(grax_query::StatementModifier::Profile),
            ..
        }) => grax_cli::PlanSummaryKind::Profile,
        other => unreachable!(
            "plan_summary_kind called for a statement that did not produce EXPLAIN or PROFILE's \
             own modifier on re-parse: {other:?} -- a Plan-branch caller's own engine contract \
             guarantees this never happens"
        ),
    }
}

/// If `command` is a `:explain`/`:profile` sugar invocation, returns its own query argument -- the
/// exact text `dispatch_line`'s own matching arm (below) would prefix with `EXPLAIN `/`PROFILE ` and
/// push into the accumulator. This is the one class of colon-prefixed command whose "argument" is
/// itself lexable query text that can smuggle a second statement past `run_command`'s own
/// single-statement probe -- unlike every other meta-command's own opaque argument (a path, an
/// on/off token, a label/property pair), which the probe never runs against at all. `None` for every
/// other command, including a non-colon-prefixed one (handled by the caller's own separate branch).
fn explain_or_profile_sugar_argument(command: &str) -> Option<&str> {
    let rest = command.strip_prefix(':')?;
    for prefix in ["explain", "profile"] {
        if rest == prefix || rest.starts_with(&format!("{prefix} ")) {
            return Some(rest.strip_prefix(prefix).unwrap().trim());
        }
    }
    None
}

/// Whether `text` is query text that only its `;` is missing from. Text that does not lex, such as
/// an open string, is left to be reported as it stands.
fn lacks_terminator(text: &str) -> bool {
    !text.trim_start().starts_with(':')
        && grax_query::lex(text).is_ok_and(|tokens| {
            tokens
                .iter()
                .any(|token| token.kind != grax_query::TokenKind::Eof)
                && tokens
                    .iter()
                    .all(|token| token.kind != grax_query::TokenKind::Semicolon)
        })
}

// ================================================================================================
// Public application-entry implementation (Phase 6 Slice 7, sub-slice 7a, Stories 1b/2b)
// ================================================================================================

/// Parse `open`/`connect` argv (already skipping argv\[0\]) exactly as the shipped binary always
/// has: a subcommand, a target argument, an optional `-c <statement>` pair, and no further trailing
/// argument. `open`'s target is never checked for UTF-8 (a filesystem path need not be one);
/// `connect`'s target and any `-c` value both are, matching every existing error message exactly.
pub(crate) fn parse_args(mut args: impl Iterator<Item = std::ffi::OsString>) -> ParsedArgs {
    let (Some(subcommand), Some(target_arg)) = (args.next(), args.next()) else {
        return ParsedArgs::Usage;
    };
    let is_connect = subcommand == "connect";
    if subcommand != "open" && !is_connect {
        return ParsedArgs::Usage;
    }

    // Sub-slice 3d, Story 3: an optional `-c <statement>` pair after the path. A second `-c`, or any
    // other trailing argument, is caught by the final `args.next().is_some()` check below -- there is
    // no dedicated "duplicate flag" detector, since a repeated `-c` is just more trailing argv to the
    // same check that already rejects any other unexpected extra argument.
    let command = match args.next() {
        None => None,
        Some(flag) if flag == "-c" => match args.next() {
            Some(value) => match value.into_string() {
                Ok(command) => Some(command),
                Err(_) => {
                    return ParsedArgs::InvalidUtf8 {
                        what: "-c argument",
                    }
                }
            },
            None => return ParsedArgs::Usage,
        },
        Some(_) => return ParsedArgs::Usage,
    };
    if args.next().is_some() {
        return ParsedArgs::Usage;
    }

    let target = if is_connect {
        match target_arg.into_string() {
            Ok(url) => TargetSpec::Connect(url),
            Err(_) => {
                return ParsedArgs::InvalidUtf8 {
                    what: "connect URL",
                }
            }
        }
    } else {
        TargetSpec::Open(PathBuf::from(target_arg))
    };

    ParsedArgs::Ready { target, command }
}

/// Open the target `spec` describes, touching the private `embedded_backend`/`remote_backend`
/// modules this crate's public boundary never exposes. The one place `PreparedTarget` is constructed
/// from caller-supplied data.
fn open_target(spec: TargetSpec, out: &mut dyn OutputSink) -> Result<PreparedTarget, ExitCode> {
    match spec {
        TargetSpec::Connect(url) => match remote_backend::RemoteBackend::new(url) {
            Ok(remote_backend) => Ok(PreparedTarget::Remote(remote_backend)),
            Err(error) => {
                out.write_line_err(&format!("error: {error}"));
                Err(ExitCode::FAILURE)
            }
        },
        TargetSpec::Open(path) => match embedded_backend::open_prepared_database(&path) {
            Ok(database) => Ok(PreparedTarget::Embedded(database)),
            Err(error) => {
                out.write_line_err(&embedded_backend::open_failure(&path, &error));
                Err(ExitCode::FAILURE)
            }
        },
    }
}

/// Public entry: execute one `-c <statement>` invocation to completion.
pub(crate) fn execute_command(
    target: TargetSpec,
    command: &str,
    out: &mut dyn OutputSink,
    tap: &crate::ObservationTap,
) -> ExitCode {
    match open_target(target, out) {
        Ok(target) => run_command(target, command, out, tap),
        Err(code) => code,
    }
}

/// Public entry: execute a piped (non-terminal) input stream to completion.
pub(crate) fn execute_piped(
    target: TargetSpec,
    reader: &mut dyn BufRead,
    out: &mut dyn OutputSink,
    tap: &crate::ObservationTap,
) -> ExitCode {
    match open_target(target, out) {
        Ok(target) => run_plain_shell(target, reader, out, tap),
        Err(code) => code,
    }
}

/// Public entry: execute an interactive terminal session to completion.
pub(crate) fn execute_terminal(
    target: TargetSpec,
    mut terminal: TerminalAdapter<'_>,
    out: &mut dyn OutputSink,
    tap: &crate::ObservationTap,
) -> ExitCode {
    match open_target(target, out) {
        Ok(target) => run_terminal_shell(target, &mut terminal, out, tap),
        Err(code) => code,
    }
}

/// Sub-slice 3d, Story 3: execute exactly one command-supplied statement (`-c "<statement>"`)
/// through the same per-line dispatch seam `run_plain_shell` uses for one physical line of piped
/// input, then exit -- no prompt (`dispatch_line` never writes one), no per-statement read loop, no
/// stdin access of any kind (Phase 6 Slice 5, sub-slice 5d, Story 4 adds a *target-switching* loop
/// below, over `visit_target`, not a second source of top-level input -- `command` is still dispatched
/// exactly once). Reuses Story 2's `RecoverableFailure`/`fold_into` outcome-combination rule rather than a
/// command-specific status rule: `dispatch_line`'s own `Continue`/`Leave` outcome is
/// combined with the same `finalize()`-driven incomplete-at-end-of-input classification
/// `run_plain_shell` performs at real end-of-stream -- there is no "more input" to wait for here, so
/// reaching the end of this one line's own accumulator state is classified exactly like reaching the
/// end of a real stream.
///
/// Holistic sub-slice review: the sub-slice's own governing contract calls `-c` "an explicit
/// single-statement invocation," so a *query* `command` containing more than one top-level
/// `;`-terminated statement's worth of content is rejected *before* any dispatch -- `dispatch_line`'s
/// own drain loop would otherwise execute every complete statement it finds (exactly as it already
/// correctly does for two statements on one physical piped line), and a real side effect (e.g. a
/// `CREATE`) from an earlier one can't be undone once dispatched, so detection must happen before the
/// first dispatch, not after. The probe below reuses the exact same
/// [`grax_cli::StatementAccumulator`] framing `dispatch_line` itself is built on -- not a second,
/// hand-rolled parser -- to answer exactly one question: does `command` contain non-whitespace
/// content *beyond* its first complete statement? A `command` that is itself incomplete (no complete
/// statement at all) or a lexical fault is left to the normal dispatch/`finalize()` path below, which
/// already reports the correct diagnostic for each of those two cases; only "more than one complete
/// statement's worth of content" is new. **The probe never runs against a colon-prefixed `command`'s
/// own leading `:command` token** (see the inline comment at its call site) -- most meta-commands'
/// own argument (e.g. `:source`'s path) is never subject to this check, since it is inherently one
/// command regardless of what characters its argument contains. `:explain`/`:profile` are the one
/// exception (Phase 6 Slice 6, sub-slice 6c, Pass P7): their own argument IS lexable query text, so
/// the probe runs against JUST that argument via [`explain_or_profile_sugar_argument`], never
/// against the leading `:explain `/`:profile ` token itself.
fn run_command(
    target: PreparedTarget,
    command: &str,
    out: &mut dyn OutputSink,
    tap: &crate::ObservationTap,
) -> ExitCode {
    // A colon-prefixed `command` is a meta-command attempt -- `dispatch_line`'s own precedence
    // rule below intercepts it before ever touching the accumulator/lexer, since a fresh
    // accumulator (which this always is) checks the leading `:` first. The probe must mirror that
    // exact precedence: `:source <path>` legitimately treats everything after `source ` as a raw
    // path, which may itself contain a `;` (a valid filename character) -- lexing the whole
    // meta-command line as query source would misclassify that path's own `;` as a second
    // statement's boundary. A single-statement violation only exists for query text, never for a
    // meta-command, which is inherently one command by definition regardless of its argument.
    // `:explain`/`:profile` (sub-slice 6b) are the one class of colon-prefixed command whose own
    // "argument" is itself lexable query text -- unlike every other meta-command's own opaque
    // argument (a path, an on/off token, a label/property pair) -- so it alone can smuggle a second
    // statement past this probe if left unchecked (Phase 6 Slice 6, sub-slice 6c, Pass P7, holistic
    // review finding: confirmed live against the compiled binary that
    // `-c ':explain RETURN 1; CREATE (n:Unexpected) RETURN n;'` used to exit 0 and durably commit the
    // second statement).
    let probe_text = if command.trim_start().starts_with(':') {
        explain_or_profile_sugar_argument(command.trim_start())
    } else {
        Some(command)
    };
    if let Some(text) = probe_text {
        let mut probe = grax_cli::StatementAccumulator::new();
        probe.push_line(text);
        if matches!(probe.next_statement(), grax_cli::NextStatement::Complete(_))
            && probe.state() == grax_cli::AccumulatorState::Active
        {
            out.write_line_err("error: -c accepts exactly one statement");
            close_abandoned(target, out);
            return ExitCode::FAILURE;
        }
    }

    // The end of the argument ends the statement, so its `;` is optional.
    let terminated;
    let command = if probe_text.is_some_and(lacks_terminator) {
        // A `;` after a trailing `//` comment would be part of it.
        let same_line = format!("{command};");
        let in_comment = probe_text.is_some_and(|text| lacks_terminator(&format!("{text};")));
        terminated = if in_comment {
            format!("{command}\n;")
        } else {
            same_line
        };
        terminated.as_str()
    } else {
        command
    };

    let control = statement_control::ControlRegistry::new();
    let mut state = shell_state::PersistentShellState::new();
    // Phase 6 Slice 5, sub-slice 5d, Story 4: the real outer target-switching loop. `command` is
    // dispatched on the very first residence only (`Option::take` leaves every later re-entry, after
    // a `:connect`/`:open` mid-command, with `None` -- `run_command_target` must never re-dispatch the
    // original command text on re-entry, only resume whatever source frames the switch left open).
    // `overall_failure` (round-1 review finding) persists across every residence, exactly like
    // `run_plain_target`'s own accumulator: a recoverable failure `resume_open_sources` produces WHILE
    // RESUMING an interrupted source frame -- and then combines, in that same call, with a SECOND
    // switch it reaches right after -- must still be visible at the FINAL exit, not just at the switch
    // that happened to be the one carrying it out of that call. Neither `resume_open_sources` (scoped
    // to one residence's own call) nor a discarded per-residence local can carry it across the loop
    // boundary on its own.
    state.stop_on_refused_begin = true;
    let mut command = Some(command);
    let mut overall_failure = RecoverableFailure::None;
    let code = run_switching_loop(target, out, |backend, out| {
        run_command_target(
            backend,
            &control,
            &mut state,
            &mut overall_failure,
            command.take(),
            out,
            tap,
        )
    });
    fail_if_unclosed(code, &state)
}

/// Run one target's `-c`-supplied one-shot dispatch to completion (Phase 6 Slice 5, sub-slice 5d,
/// Story 2a): `run_command`'s own shared `run_switching_loop` invokes this once per
/// residence. `control`/`state`/`overall_failure` are borrowed rather than owned, matching
/// `run_terminal_shell`/`run_terminal_target`'s split (Story 1), so a switch inside a sourced
/// `-c ":source ..."` script (Story 4) can re-enter this same shape against a new backend without
/// losing `state`'s accumulated source frames or `overall_failure`'s own cross-residence accumulation
/// (round-1 review finding: an earlier version discarded a `Switch`'s own status entirely, silently
/// losing a recoverable failure that `resume_open_sources` produced while resuming after one switch
/// and then combined, in that same call, with a second switch reached right after).
/// `command` is `Some` only for the very first residence; every later residence (after a
/// `:connect`/`:open` mid-command) passes `None`, since there is no fresh top-level input to dispatch
/// -- only `resume_open_sources` has anything left to do, if the switch happened from inside a
/// `:source`d file.
fn run_command_target(
    backend: &dyn backend::Backend,
    control: &statement_control::ControlRegistry,
    state: &mut shell_state::PersistentShellState,
    overall_failure: &mut RecoverableFailure,
    command: Option<&str>,
    out: &mut dyn OutputSink,
    tap: &crate::ObservationTap,
) -> TargetResult {
    let mut session = shell_state::ShellSession::new(control, backend, state, out, tap);

    let initial_outcome = match resume_open_sources(&mut session) {
        Some(outcome) => Some(outcome),
        None => command
            .map(|command| dispatch_line(&mut session, SourceContext::TOP_LEVEL, command, |_| {})),
    };

    match initial_outcome {
        None => {}
        Some(LineOutcome::Continue(status)) => *overall_failure = overall_failure.or(status),
        Some(LineOutcome::Leave(LeaveReason::Switch(candidate), _code, status)) => {
            *overall_failure = overall_failure.or(status);
            return TargetResult::Switch(candidate);
        }
        Some(LineOutcome::Leave(_reason, code, status)) => {
            return TargetResult::Exit(overall_failure.or(status).fold_into(code))
        }
    }

    TargetResult::Exit(match session.state.current_frame().finalize() {
        grax_cli::Finalization::Clean => overall_failure.fold_into(shutdown_and_exit(
            control,
            &mut session.state.slot,
            backend,
            session.out,
        )),
        grax_cli::Finalization::Incomplete { source } => {
            report_incomplete_statement(&source, session.out);
            overall_failure.fold_into(shutdown_after_incomplete_input(
                control,
                &mut session.state.slot,
                backend,
                session.out,
            ))
        }
    })
}

/// Set up one terminal session (deferred editor/history initialization, then the one
/// process-lifetime SIGINT installation) and run its target-switching loop.
///
/// **Rehomed by Phase 6 Slice 7, sub-slice 7a, Pass P2**: this function no longer touches
/// `rustyline` directly at all -- every terminal-specific capability (line reading, cursor movement,
/// history recording/persistence, SIGINT installation) is a caller-supplied [`TerminalAdapter`]
/// callback instead, reached via `terminal.read_line`/`terminal.record_dispatched`/
/// `terminal.clean_quit`/`terminal.install_sigint` (used inside [`run_terminal_target`] below, which
/// this function's own [`run_switching_loop`] call invokes once per target residence). The shipped
/// binary's own `main.rs` is the one implementation whose callbacks actually wrap a real
/// `rustyline::DefaultEditor` (with `auto_add_history` left `false`, so `readline` itself never
/// records anything -- every statement that reaches `dispatch_line`'s `NextStatement::Complete`
/// boundary is instead recorded explicitly via `record_dispatched`) and real `GRAX_HISTORY_FILE`
/// load/save I/O; a test caller supplies trivial closures instead. `LineEvent::Interrupted` (Ctrl-C)
/// clears the accumulator and continues; `LineEvent::Eof` (Ctrl-D) exits cleanly when nothing is
/// pending and clears the accumulator otherwise; `LineEvent::ReadFailure` is a generic shell read
/// failure.
fn run_terminal_shell(
    target: PreparedTarget,
    terminal: &mut TerminalAdapter<'_>,
    out: &mut dyn OutputSink,
    tap: &crate::ObservationTap,
) -> ExitCode {
    // Phase 6 Slice 7, sub-slice 7a, Story 2b: called here, after `target` has already opened
    // successfully (see `execute_terminal`), and before anything else -- this is what preserves the
    // pre-boundary ordering exactly: a target-open failure is always reported before any
    // editor/history diagnostic, never after or in its place, because the caller's real editor
    // construction and history-file I/O are deferred behind this callback rather than performed
    // eagerly before the target is known to be reachable.
    match (terminal.init)() {
        Ok(None) => {}
        Ok(Some(warning)) => out.write_line_err(&format!("warning: {warning}")),
        Err(message) => {
            out.write_line_err(&format!("error: {message}"));
            close_abandoned(target, out);
            return ExitCode::FAILURE;
        }
    }
    let control = statement_control::ControlRegistry::new();
    // Before the first read, so a real terminal's per-read SIGINT swap captures and restores this
    // handler rather than whatever preceded it (see the caller's own installer implementation, which
    // also explains why a failure here is fatal rather than a warning). Installed here, in the outer
    // persistent-state-owning part of this function, exactly once per terminal session (Phase 6
    // Slice 5, sub-slice 5d, Story 1) -- the switch loop below never reinstalls it. The closure this
    // library builds owns nothing but an `Arc` clone of the control registry, matching the installer's
    // own original signal-safety analysis exactly (see the caller's `install_sigint_router`).
    let control_for_sigint = control.clone();
    let cancel: std::sync::Arc<dyn Fn() + Send + Sync> = std::sync::Arc::new(move || {
        control_for_sigint.cancel_running();
    });
    if let Err(message) = (terminal.install_sigint)(cancel) {
        out.write_line_err(&format!(
            "error: failed to install the Ctrl-C handler: {message}"
        ));
        close_abandoned(target, out);
        return ExitCode::FAILURE;
    }
    let mut state = shell_state::PersistentShellState::new();

    // Phase 6 Slice 5, sub-slice 5d, Story 4: the real outer target-switching loop, reusing the same
    // `control`/`state`/`terminal` across however many targets this session ever visits.
    let code = run_switching_loop(target, out, |backend, out| {
        run_terminal_target(backend, &control, &mut state, terminal, out, tap)
    });
    fail_if_unclosed(code, &state)
}

/// Run one target's terminal read-eval loop to completion (Phase 6 Slice 5, sub-slice 5d, Story 1):
/// this is what `run_terminal_shell`'s own shared `run_switching_loop` (Story 4) invokes once per
/// residence. `control`/`state`/`terminal` are borrowed rather than owned, so this function never
/// holds anything that must survive past the one target it is given; `terminal` is the caller-supplied
/// `TerminalAdapter` (Phase 6 Slice 7, sub-slice 7a, Pass P2) through whose `read_line` callback every
/// line actually arrives -- this function never touches `rustyline`/history directly. Its own `Leave`
/// match arm recognizes `LeaveReason::Switch` and returns the candidate to that loop instead of
/// treating every reason as a plain terminal exit; every other reason still discards
/// `RecoverableFailure` and returns the raw `ExitCode`, exactly as before Story 4.
fn run_terminal_target(
    backend: &dyn backend::Backend,
    control: &statement_control::ControlRegistry,
    state: &mut shell_state::PersistentShellState,
    terminal: &mut TerminalAdapter<'_>,
    out: &mut dyn OutputSink,
    tap: &crate::ObservationTap,
) -> TargetResult {
    let mut session = shell_state::ShellSession::new(control, backend, state, out, tap);

    loop {
        // Phase 6 Slice 5, sub-slice 5d, Story 4: resume any source frame a target switch left open
        // before reading fresh top-level input -- checked every iteration (a cheap length check), not
        // merely once at entry, since nothing else can make it non-empty except a *new* `:source`
        // line, which is itself driven to completion (or to its own `Leave`) within the very
        // `dispatch_line` call below that dispatches it.
        let outcome = if let Some(outcome) = resume_open_sources(&mut session) {
            outcome
        } else {
            let line = match (terminal.read_line)() {
                LineEvent::Submitted(line) => line,
                LineEvent::Interrupted => {
                    session.state.reset_current_frame();
                    continue;
                }
                LineEvent::Eof
                    if session.state.current_frame().state()
                        == grax_cli::AccumulatorState::Fresh =>
                {
                    return TargetResult::Exit(shutdown_and_exit(
                        control,
                        &mut session.state.slot,
                        backend,
                        session.out,
                    ));
                }
                LineEvent::Eof => {
                    session.state.reset_current_frame();
                    continue;
                }
                LineEvent::ReadFailure(message) => {
                    out.write_line_err(&format!("error: failed to read statement: {message}"));
                    return TargetResult::Exit(ExitCode::FAILURE);
                }
            };

            dispatch_line(
                &mut session,
                SourceContext::TOP_LEVEL,
                &line,
                |dispatched| (terminal.record_dispatched)(dispatched),
            )
        };
        match outcome {
            // Sub-slice 3d, Story 2: the terminal reader's own exit status has never depended on
            // earlier per-statement failures and continues not to -- every `RecoverableFailure`
            // field is mechanically discarded here (including through `:source`), and every `code`
            // is returned raw, unlike `run_plain_target`'s accumulating/folding match arm below.
            LineOutcome::Continue(_) => {}
            LineOutcome::Leave(LeaveReason::Switch(candidate), _code, _status) => {
                return TargetResult::Switch(candidate);
            }
            LineOutcome::Leave(reason, code, _status) => {
                // Save before exiting so a subsequent session can recall this session's entries --
                // only for a clean `:quit` (Phase 6 Slice 5, sub-slice 5d, Story 3b: the one place
                // `LeaveReason` is still distinguished; every other caller treats every reason
                // identically). `LeaveReason` no longer derives `PartialEq` (Story 4: `Switch` owns a
                // `PreparedTarget`, neither comparable nor duplicable), so this is `matches!`, not `==`.
                if matches!(reason, LeaveReason::CleanQuit) {
                    if let Err(message) = (terminal.clean_quit)() {
                        out.write_line_err(&format!("warning: {message}"));
                    }
                }
                return TargetResult::Exit(code);
            }
        }
    }
}

/// Construct the plain (non-terminal) reader's own persistent state -- the cancellation registry,
/// `PersistentShellState`, and the accumulated `RecoverableFailure` -- and run [`run_plain_target`]
/// against it once per target residence, via the real outer target-switching loop below (Phase 6
/// Slice 5, sub-slice 5d, Story 2a's own outer/inner split, mirroring `run_terminal_shell`/
/// `run_terminal_target`'s, Story 1; Story 4 adds the loop itself). This is `execute_piped`'s own
/// private implementation (Phase 6 Slice 7, sub-slice 7a, Pass P2): the caller already owns whatever
/// `reader` it passes in -- this function never acquires stdin itself and never requires `reader` to
/// be backed by a real stdin at all. `main.rs`'s own `select_reader_kind` decides between
/// `execute_piped`/`execute_terminal` whenever stdin is not a real terminal, and supplies a locked
/// stdin handle as `reader` when it does choose this path -- but that is `main.rs`'s own particular
/// choice of caller, not a requirement this function or `execute_piped` itself imposes: a controlled,
/// non-terminal caller may supply any `BufRead`, including an in-memory buffer with no connection to
/// the real process's stdin.
fn run_plain_shell(
    target: PreparedTarget,
    reader: &mut dyn BufRead,
    out: &mut dyn OutputSink,
    tap: &crate::ObservationTap,
) -> ExitCode {
    // Phase 6 Slice 7, sub-slice 7a, Story 2b: this function never acquires stdin itself; `reader`
    // already borrows whatever source the caller owns. The shipped binary's own caller happens to
    // lock real stdin, but that is `main.rs`'s own particular choice, not a requirement imposed here
    // or by `execute_piped` -- a controlled, non-terminal caller may supply any `BufRead` (see this
    // function's own doc comment above).
    let control = statement_control::ControlRegistry::new();
    let mut state = shell_state::PersistentShellState::new();
    state.stop_on_refused_begin = true;
    let mut overall_failure = RecoverableFailure::None;

    // Phase 6 Slice 5, sub-slice 5d, Story 4: the real outer target-switching loop, reusing the same
    // `control`/`state`/`reader`/`overall_failure` across however many targets this session visits.
    let code = run_switching_loop(target, out, |backend, out| {
        run_plain_target(
            backend,
            &control,
            &mut state,
            reader,
            &mut overall_failure,
            out,
            tap,
        )
    });
    fail_if_unclosed(code, &state)
}

/// Run one target's piped-input read loop to completion (Phase 6 Slice 5, sub-slice 5d, Story 2a):
/// `run_plain_shell`'s own shared `run_switching_loop` (Story 4) invokes this once per
/// residence. `control`/`state`/`reader`/`overall_failure` are borrowed rather than owned, matching
/// `run_terminal_shell`/`run_terminal_target`'s split (Story 1): a switch mid piped stream resumes the
/// same stdin position with the same accumulated `RecoverableFailure` against the new backend, since
/// none of these four live inside this function's own stack frame.
///
/// Repeatedly reads one physical line and either dispatches a shell command or feeds the line into
/// the statement accumulator, stopping when the input stream is exhausted or exact `:quit` is
/// entered. Sub-slice 3d, Story 1: unlike the terminal reader, this loop writes no prompt at all --
/// a non-interactive piped-stdin invocation never emits `"grax> "`, though rendered results, command
/// output (e.g. `:help`), and diagnostics are unaffected and still reach stdout/stderr as usual.
/// (`-c`'s one-shot statement, Story 3, never reaches this loop at all -- it dispatches through
/// `run_command`/`run_command_target` instead, which share `dispatch_line` but not this reader.)
/// Per-line handling (the meta-command check, feeding the accumulator, and draining every complete
/// statement) is shared with the terminal branch via `dispatch_line`, so the two can never silently
/// drift apart on how a dispatched line becomes shell output; only how each branch obtains that
/// line, and what it does at end-of-input/on error, differs; the plain reader also passes
/// `dispatch_line` a no-op `record_dispatched` closure, since it has no history of any kind. Real
/// end-of-input is classified before deciding how to exit: with nothing (or only whitespace) pending
/// it is a clean exit; with a genuinely incomplete statement pending it is reported and this function
/// returns a non-zero `ExitCode` instead -- an actual process exit only when the shipped binary's own
/// `main` returns that value; a controlled, in-process caller simply receives it as an ordinary
/// return value. Stream exhaustion (either outcome) and `:quit` all explicitly shut down
/// and join the index scheduler; a worker panic there is reported and turns an otherwise-successful
/// exit into a failure without upgrading an already-failing incomplete-input exit. This function's
/// own shell input/output failure branch does not perform this explicit teardown itself —
/// `Database`'s own `Drop` already runs the identical shutdown/join sequence synchronously on every
/// exit path, so nothing is left running; only a *simultaneous* worker panic on that already terminal
/// exit would go unreported, which this story's approved scope does not cover. Sub-slice 3d, Story 2:
/// `overall_failure` accumulates every recoverable failure across the whole run (monotonically --
/// see [`RecoverableFailure`]) and is folded into whatever `ExitCode` this loop ultimately produces,
/// so a clean EOF or `:quit` can no longer silently report success after an earlier statement,
/// meta-command, or sourced-file failure.
fn run_plain_target(
    backend: &dyn backend::Backend,
    control: &statement_control::ControlRegistry,
    state: &mut shell_state::PersistentShellState,
    reader: &mut dyn BufRead,
    overall_failure: &mut RecoverableFailure,
    out: &mut dyn OutputSink,
    tap: &crate::ObservationTap,
) -> TargetResult {
    let mut session = shell_state::ShellSession::new(control, backend, state, out, tap);

    loop {
        // Phase 6 Slice 5, sub-slice 5d, Story 4: resume any source frame a target switch left open
        // before reading a fresh physical line -- see `run_terminal_target`'s identical check for why
        // this is safe to re-check every iteration.
        let outcome = if let Some(outcome) = resume_open_sources(&mut session) {
            outcome
        } else {
            let line = match read_one_line(reader) {
                Ok(Some(mut line)) => {
                    if !std::mem::replace(&mut session.state.input_started, true) {
                        line = shell_state::without_byte_order_mark(&line).to_string();
                    }
                    line
                }
                Ok(None) => {
                    return TargetResult::Exit(match session.state.current_frame().finalize() {
                        grax_cli::Finalization::Clean => {
                            overall_failure.fold_into(shutdown_and_exit(
                                control,
                                &mut session.state.slot,
                                backend,
                                session.out,
                            ))
                        }
                        grax_cli::Finalization::Incomplete { source } => {
                            report_incomplete_statement(&source, session.out);
                            overall_failure.fold_into(shutdown_after_incomplete_input(
                                control,
                                &mut session.state.slot,
                                backend,
                                session.out,
                            ))
                        }
                    })
                }
                Err(io_error) => {
                    out.write_line_err(&format!("error: failed to read statement: {io_error}"));
                    return TargetResult::Exit(overall_failure.fold_into(ExitCode::FAILURE));
                }
            };

            dispatch_line(&mut session, SourceContext::TOP_LEVEL, &line, |_| {})
        };

        match outcome {
            LineOutcome::Continue(status) => *overall_failure = overall_failure.or(status),
            LineOutcome::Leave(LeaveReason::Switch(candidate), _code, status) => {
                *overall_failure = overall_failure.or(status);
                return TargetResult::Switch(candidate);
            }
            LineOutcome::Leave(_reason, code, status) => {
                return TargetResult::Exit(overall_failure.or(status).fold_into(code))
            }
        }
    }
}

/// Why one target residence ended, producing a `LineOutcome::Leave` (Phase 6 Slice 5, sub-slice 5d,
/// Story 3b/Story 4): two reasons end the *whole shell* (`CleanQuit`/`Other`); the third,
/// `Switch`, ends only this *residence* -- the shell itself continues, against a new target.
/// `run_terminal_target` alone still distinguishes `CleanQuit`/`Other` (to decide whether to save
/// history); all three top-level callers (`run_command_target`, `run_plain_target`,
/// `run_terminal_target`) now recognize `Switch` explicitly, since it means looping back into a new
/// target rather than exiting -- only `source_file`'s own opaque `reason`-forwarding logic (now
/// `drive_source_frame`'s, Story 4) needs no change at all, since it never inspects `reason`, only
/// propagates it unchanged.
///
/// `Switch` carries the already-shutdown-safe candidate itself, not merely a signal -- this is why
/// `LeaveReason` can no longer derive `Copy`/`Clone`/`PartialEq`/`Eq`/`Debug` (a `PreparedTarget` owns
/// a `grax::Database`/`RemoteBackend`, neither duplicable nor comparable): the one remaining comparison
/// against `LeaveReason::CleanQuit` (`run_terminal_target`'s own history-save check) uses `matches!`
/// instead of `==`.
pub(crate) enum LeaveReason {
    /// The `:quit` meta-command was entered, ending the whole shell. `run_terminal_target` saves
    /// history before returning.
    CleanQuit,
    /// Any other cause that ends the whole shell, reached via `LineOutcome` (a write-I/O failure, a
    /// worker panic, ...). A readline failure is not one of these: `run_terminal_target`'s own read
    /// loop returns `ExitCode::FAILURE` directly on that path, never constructing a `LineOutcome` at
    /// all.
    Other,
    /// A validated `:connect`/`:open` candidate is ready to replace the currently selected target
    /// (Phase 6 Slice 5, sub-slice 5d, Story 4), returned by `attempt_switch` only after the old
    /// backend's own orderly shutdown either succeeded outright, or failed specifically because its
    /// embedded scheduler had panicked -- a distinct, still-recoverable case `attempt_switch`'s own
    /// doc comment explains (post-completion holistic-review follow-up). Ends only the current
    /// residence, never the shell itself -- the one reason among the three that is not a terminal
    /// cause at all.
    Switch(PreparedTarget),
}

/// The result of handling one already-read (or, for `run_command`, one command-supplied) line:
/// continue reading (carrying whether this line recoverably failed, sub-slice 3d Story 2 -- see
/// [`RecoverableFailure`]), or leave this residence (also carrying a `RecoverableFailure`, for the
/// same reason -- see the note below) -- for `LeaveReason::CleanQuit`/`Other` this exits the shell
/// with the given `ExitCode`; for `LeaveReason::Switch` (Story 4) it instead continues the shell
/// against a new target, and the accompanying `ExitCode` goes unused (see below).
///
/// Sub-slice 3d, Story 2: `Leave`'s `ExitCode` is always the *raw* outcome of whatever actually
/// produced it (`shutdown_and_exit` for `:quit`; a literal `ExitCode::FAILURE` for a write-I/O
/// failure or worker panic) -- it is never rewritten by folding accumulated failure into it, at any
/// layer, including inside `source_file`. The accompanying `RecoverableFailure` carries that signal
/// *separately*, combined via `RecoverableFailure::or` at every propagation point, all the way up to
/// `dispatch_line`'s three top-level callers: `run_plain_target`, `run_command_target` (Story 3), and
/// `run_terminal_target` (Phase 6 Slice 5, sub-slice 5d, Stories 1-2a: each their own outer
/// entrypoint's per-target executor). Only those three decide what to do with it: `run_plain_target`
/// and `run_command_target` each fold it into the `ExitCode` (via `RecoverableFailure::fold_into`);
/// `run_terminal_target` discards it and returns the raw `ExitCode` untouched. `dispatch_line` and
/// `source_file` remain shared, caller-agnostic code with no way to know which of the three they are
/// ultimately serving, so neither may ever call `RecoverableFailure::fold_into` itself -- doing so
/// once broke the terminal reader's own exit status for a sourced-then-`:quit` failure (caught in
/// Story 2's own Round-1 review). Phase 6 Slice 5, sub-slice 5d, Story 3b collapsed what were two
/// separately-named variants (`CleanQuit`/`Exit`) into this one opaque `Leave(LeaveReason, ExitCode,
/// RecoverableFailure)` shape -- see [`LeaveReason`]'s own doc comment for why. For
/// `LeaveReason::Switch` (Story 4), the accompanying `ExitCode` is a dead placeholder
/// (`ExitCode::SUCCESS`, never observed): a switch never actually exits the shell, so none of the
/// three top-level callers reads it -- each returns the candidate to its own outer target-switching
/// loop instead.
pub(crate) enum LineOutcome {
    Continue(RecoverableFailure),
    Leave(LeaveReason, ExitCode, RecoverableFailure),
}

/// Whether dispatching one line, or (for `source_file`) reading an entire sourced file, ever
/// encountered a recoverable failure -- a meta-command/format/source-argument error, a lexical
/// fault, an execution or rendering failure short of an I/O error, a cancellation, a classified
/// remote mutation failure, or (for `source_file` only) an incomplete-at-EOF or a nested `:source`
/// failure -- or a remote mutation whose actual application state cannot be determined
/// (`OutcomeUnknown`, Phase 6 Slice 5, sub-slice 5c, Story 16). Sub-slice 3d, Story 2: a
/// non-interactive run's final exit status must reflect every such failure, no matter how many
/// statements later succeed or whether the stream reaches a clean EOF or `:quit`. `or` is a
/// monotonic precedence lattice, `OutcomeUnknown > CommittedNotShown > Occurred > None`, and nothing in this
/// story ever resets it to a lower precedence within the same accumulation scope.
///
/// The exit codes of a run that is not interactive: 0 success, 1 failure, 2 the outcome of a write
/// is unknown, 3 a write was committed but its result could not be shown.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum RecoverableFailure {
    None,
    Occurred,
    /// A write was saved and its result could not be shown: exit code 3, so that a script does not
    /// read it as a write to repeat. Outranks `Occurred` for that reason.
    CommittedNotShown,
    /// A classified mutation whose actual application state cannot be determined. Fed via
    /// `recoverable_failure_for`, which says which failures these are. Outranks `Occurred`: an
    /// uncertain outcome is a strictly worse signal to lose than a known, definitive failure.
    OutcomeUnknown,
}

impl RecoverableFailure {
    /// Monotonic precedence OR: `OutcomeUnknown > CommittedNotShown > Occurred > None`.
    pub(crate) fn or(self, other: Self) -> Self {
        use RecoverableFailure::*;
        match (self, other) {
            (OutcomeUnknown, _) | (_, OutcomeUnknown) => OutcomeUnknown,
            (CommittedNotShown, _) | (_, CommittedNotShown) => CommittedNotShown,
            (Occurred, _) | (_, Occurred) => Occurred,
            (None, None) => None,
        }
    }

    /// Fold this accumulated failure into an already-produced `ExitCode`: `Occurred` unconditionally
    /// overrides to `ExitCode::FAILURE` (`1`) and `OutcomeUnknown` unconditionally overrides to
    /// `ExitCode::from(2)`, both regardless of what `code` is; `None` passes `code` through
    /// unchanged, since it already reflects the correct outcome of whatever just produced it (a
    /// clean shutdown, `:quit`, or an already-failing exit). `run_plain_target` calls it exactly once
    /// on every exit, including its own stdin-read-error branch (Phase 6 Slice 5, Story 16, round-2
    /// review finding: a raw literal `ExitCode::FAILURE` there would silently discard
    /// `overall_failure`). `run_command_target` (Story 3) calls it exactly once on every exit that
    /// has an accumulator to fold; `run_command`'s own single literal-failure branch (`-c accepts
    /// exactly one statement`) returns a raw `ExitCode::FAILURE` directly instead, but only because
    /// it runs strictly before `run_command_target` is ever called, when no accumulator yet exists
    /// to discard.
    /// `run_terminal_target` (Phase 6 Slice 5, sub-slice 5d, Story 1: `run_terminal_shell`'s own
    /// per-target executor) never calls this at all -- see [`LineOutcome`]'s doc comment for why
    /// neither `dispatch_line` nor `source_file` may ever call this either.
    pub(crate) fn fold_into(self, code: ExitCode) -> ExitCode {
        match self {
            Self::None => code,
            Self::Occurred => ExitCode::FAILURE,
            Self::CommittedNotShown => ExitCode::from(EXIT_COMMITTED_NOT_SHOWN),
            Self::OutcomeUnknown => ExitCode::from(2),
        }
    }
}

const EXIT_COMMITTED_NOT_SHOWN: u8 = 3;

/// Maps a statement's failure to its contribution to a run's accumulated [`RecoverableFailure`]
/// (Phase 6 Slice 5, sub-slice 5c, Story 16, AC6).
///
/// These leave a mutation's application state undetermined and so contribute `OutcomeUnknown`:
/// `StatementFailure::OutcomeUnknown` itself, and
/// `RemoteMutation(ProtocolOrConsumer(..))`. Sub-slice 5e's holistic review found the second one
/// mapped to `Occurred`, i.e. exit code 1 -- indistinguishable, to a script, from a write that
/// definitely failed -- even though it means only that the client could not interpret the response to a
/// request it had already dispatched. See [`RemoteMutationFailure`]'s own doc comment.
///
/// So does the code `OUTCOME_UNKNOWN`, from an embedded commit or in a server's answer: the store
/// could not say whether the change was written.
///
/// Every other variant is a genuinely definitive failure and contributes `Occurred`: execution,
/// rendering, and plain `Remote`/`RemotePartialProfile` are read-path or local failures with no
/// commit to be uncertain about (Phase 6 Slice 6b, Story 9: a partial profiled plan changes what
/// renders, never the read's own certainty), `DefinitelyNotApplied` proves the request was never
/// dispatched, and `DefinitiveServer` with any code but `OUTCOME_UNKNOWN` is the server's own
/// decoded decision under its pre-commit contract.
pub(crate) fn recoverable_failure_for(failure: &StatementFailure) -> RecoverableFailure {
    match failure {
        StatementFailure::CommittedNotShown(_)
        | StatementFailure::RemoteMutation(RemoteMutationFailure::CommittedNotShown(_)) => {
            RecoverableFailure::CommittedNotShown
        }
        StatementFailure::Execution(error)
            if error.code() == grax_core::ErrorCode::OutcomeUnknown =>
        {
            RecoverableFailure::OutcomeUnknown
        }
        StatementFailure::RemoteMutation(RemoteMutationFailure::DefinitiveServer(failure, _))
            if failure.code == grax_wire::WireErrorCode::OutcomeUnknown =>
        {
            RecoverableFailure::OutcomeUnknown
        }
        StatementFailure::Execution(_)
        | StatementFailure::Rendering(_)
        | StatementFailure::Remote(_)
        | StatementFailure::RemotePartialProfile { .. }
        | StatementFailure::RemoteMutation(
            RemoteMutationFailure::DefinitelyNotApplied(_)
            | RemoteMutationFailure::DefinitiveServer(..),
        ) => RecoverableFailure::Occurred,
        StatementFailure::RemoteMutation(RemoteMutationFailure::ProtocolOrConsumer(_))
        | StatementFailure::OutcomeUnknown => RecoverableFailure::OutcomeUnknown,
    }
}

/// The exact diagnostic text `dispatch_line`'s `:begin`/`:commit`/`:rollback` arms print, in one
/// place, so a unit test can assert the identical string production code interpolates into
/// `write_line_err(&format!("error: {message}"))` -- rather than only the resulting `LineOutcome` and
/// call sequence. Returns `None` when `capable` is `true` (no diagnostic; the caller proceeds to its
/// own transaction-state checks).
fn transaction_capability_diagnostic(capable: bool) -> Option<&'static str> {
    if capable {
        None
    } else {
        Some("transactions require embedded mode (`grax open`)")
    }
}

/// The command `line` names, if it is one that takes no argument. These also accept white space
/// around them and one closing `;`: read as anything else, a mistyped `:begin` would leave the
/// statements after it committing one by one.
fn bare_command(line: &str) -> Option<&'static str> {
    let name = line.trim_start().strip_prefix(':')?.trim_end();
    let name = name.strip_suffix(';').unwrap_or(name).trim_end();
    ["quit", "begin", "commit", "rollback"]
        .into_iter()
        .find(|command| *command == name)
}

/// The transaction command `line` starts like, whether or not it is one the shell accepts: `:BEGIN`,
/// `:rollback;;` and `:begin; CREATE ..` all name one.
fn transaction_word(line: &str) -> Option<&'static str> {
    let rest = line.trim_start().strip_prefix(':')?;
    let word = rest
        .split(|c: char| !c.is_alphabetic())
        .next()
        .unwrap_or_default();
    ["begin", "commit", "rollback"]
        .into_iter()
        .find(|command| command.eq_ignore_ascii_case(word))
}

/// Whether the statements being dispatched run with nobody reading what the shell says before the
/// next one: piped input, `-c`, and a sourced file.
fn is_script(session: &shell_state::ShellSession, source: SourceContext) -> bool {
    session.state.stop_on_refused_begin || source.path.is_some()
}

/// What is said of a transaction command that was not carried out.
fn not_carried_out(command: &str) -> String {
    match command {
        "begin" => "stopped because `:begin` did not start a transaction".to_string(),
        command => format!("stopped because `:{command}` was not carried out"),
    }
}

/// Said of a command the shell does not know, which may be a mistyped `:begin`.
const UNKNOWN_COMMAND: &str = "stopped at an unknown command (`:help` lists them)";

/// What follows a command that was not carried out, for the `reason` given. A line typed in a terminal leaves
/// the session as it was, since its user reads the error. A script stops: what follows was written
/// to be inside, or after, that transaction, and would commit statement by statement. A sourced file
/// in a terminal returns to the prompt; any other run ends.
fn stop_script(
    session: &mut shell_state::ShellSession,
    source: SourceContext,
    reason: &str,
) -> LineOutcome {
    if !is_script(session, source) {
        return LineOutcome::Continue(RecoverableFailure::Occurred);
    }
    let not_run = match source.path {
        Some(path) if session.state.stop_on_refused_begin => {
            format!("the rest of :source {path:?} and of the input was not run")
        }
        Some(path) => format!("the rest of :source {path:?} was not run"),
        None => "the rest of the input was not run".to_string(),
    };
    // Only a terminal keeps the transaction: every other run ends here and discards it.
    let open = if session.state.stop_on_refused_begin {
        ""
    } else {
        still_open(session)
    };
    session
        .out
        .write_line_err(&format!("error: {reason}: {not_run}{open}"));
    if !session.state.stop_on_refused_begin {
        session.state.stop_script = true;
        return LineOutcome::Continue(RecoverableFailure::Occurred);
    }
    let code = shutdown_and_exit(
        session.control,
        &mut session.state.slot,
        session.backend,
        session.out,
    );
    LineOutcome::Leave(LeaveReason::Other, code, RecoverableFailure::Occurred)
}

/// What a stopped script that returns to the prompt adds about a transaction it left open.
fn still_open(session: &shell_state::ShellSession) -> &'static str {
    if session.backend.transaction_is_active() {
        "; the transaction is still open"
    } else {
        ""
    }
}

/// `outcome`, with the failures of the statements run before it on the same line.
fn after_earlier(outcome: LineOutcome, earlier: RecoverableFailure) -> LineOutcome {
    match outcome {
        LineOutcome::Continue(failure) => LineOutcome::Continue(earlier.or(failure)),
        LineOutcome::Leave(reason, code, failure) => {
            LineOutcome::Leave(reason, code, earlier.or(failure))
        }
    }
}

/// [`stop_script`] for a command that arrived while `pending` text was still waiting for its `;`, or
/// right after a statement on the same line: the command was taken as query text.
fn stop_at_misplaced_command(
    session: &mut shell_state::ShellSession,
    source: SourceContext,
    reason: &str,
    pending: Option<&str>,
) -> LineOutcome {
    if let Some(pending) = pending {
        source.announce_before_diagnostic(session.out);
        report_incomplete_statement(pending, session.out);
    }
    stop_script(session, source, reason)
}

/// Why a script stops at `text`, the rest of a line after a statement, if it is a command there.
fn misplaced_command(text: &str) -> Option<String> {
    if !text.trim_start().starts_with(':') {
        return None;
    }
    Some(match transaction_word(text) {
        Some(command) => not_carried_out(command),
        None => "stopped because a command must be on its own line".to_string(),
    })
}

/// Handle one already-read (or, for `run_command`, one command-supplied) line identically for every
/// caller: meta-command interception (only when the accumulator was `Fresh` before this line),
/// feeding the accumulator, and draining every complete statement it now yields. Extracted out of
/// the loop so the plain reader, the terminal reader, and `run_command`'s one-shot dispatch (Story 3)
/// can never silently drift apart on how a dispatched line becomes shell output.
///
/// `record_dispatched` is called exactly once per statement that reaches
/// [`grax_cli::NextStatement::Complete`], with that statement's `executable` source and its stripped
/// `;` terminator restored (`executable` itself never includes the terminator token -- see
/// `statement_input.rs`'s `complete_at`) -- a usable, immediately re-dispatchable string, not a
/// byte-for-byte echo of what the execution worker receives. On the idle path, the call happens
/// immediately after `publish_pending` and before the worker is spawned, so a statement is recorded
/// even if execution, rendering, or a later shell I/O failure occurs -- this exact ordering is a
/// tested invariant (`dispatch_line_residual_publish_pending_precedes_record_dispatched_hook`). The
/// active-transaction path (Phase 6 Slice 4c, Story 5) mints its own per-statement token through the
/// same `publish_pending` call and uses the identical ordering -- also a tested invariant
/// (`dispatch_line_active_transaction_publish_pending_precedes_record_dispatched_hook`). It is never
/// reached for a meta-command that terminates without a statement to execute (e.g. `:help`,
/// `:indexes`, `:begin` -- returned from before `push_line` is ever called), a `Pending` accumulation
/// (a different, early-returning match arm), or a `Fault` (its own arm, distinct from `Complete`) --
/// `run_plain_target` and `run_command_target` both pass a no-op closure, since neither has history of any
/// kind; `run_terminal_target` (Phase 6 Slice 5, sub-slice 5d, Story 1: `run_terminal_shell`'s own
/// per-target executor) passes a closure that forwards into `terminal.record_dispatched` (Phase 6
/// Slice 7, sub-slice 7a, Pass P2: the caller-supplied [`TerminalAdapter`] callback) -- this module
/// itself never touches a `rustyline` editor directly; only `main.rs`'s own real implementation of
/// that callback does. A validated `:create-index`/`:drop-index` sugar command (Phase 6 Slice 4e), or a
/// `:explain`/`:profile` sugar command (Phase 6 Slice 6b, Story 2/3), is the meta-command exception:
/// each manufactures a literal statement rather than terminating without one, and reaches
/// `push_line`/`Complete`/`record_dispatched` exactly like literal text -- the string recorded is the
/// *synthesized* statement, not the sugar the user actually typed.
pub(crate) fn dispatch_line(
    session: &mut shell_state::ShellSession,
    source: SourceContext,
    line: &str,
    record_dispatched: impl FnMut(&str),
) -> LineOutcome {
    // Armed for this whole call, including the `:source` recursion through `source_file`, so a
    // SIGINT landing between two of this line's statements -- where the registry slot is briefly
    // empty and `cancel_running` would otherwise fire nothing at all -- is delivered to the next
    // statement instead of being dropped. Held by an RAII guard because this function returns from
    // many places; released before the shell reads again, so a press at an idle prompt stays inert.
    // See `ControlRegistry::begin_line_dispatch` for the full rationale.
    let _line_dispatch = session.control.begin_line_dispatch();
    session.backend.interrupt_admin_through(session.control);
    // A press belongs to what was started by the last line that did not come from a file.
    if source.depth == 0 {
        session.control.clear_cancel_request();
    }
    if session.state.current_frame().state() == grax_cli::AccumulatorState::Fresh {
        // No statement starts with `:`, so an indented one is a command too.
        let command = bare_command(line).or_else(|| line.trim_start().strip_prefix(':'));
        match command {
            Some("help") => {
                return match write_help(session.out) {
                    Ok(()) => LineOutcome::Continue(RecoverableFailure::None),
                    Err(io_error) => {
                        session
                            .out
                            .write_line_err(&format!("error: failed to write help: {io_error}"));
                        LineOutcome::Leave(
                            LeaveReason::Other,
                            ExitCode::FAILURE,
                            RecoverableFailure::None,
                        )
                    }
                };
            }
            Some("quit") => {
                return LineOutcome::Leave(
                    LeaveReason::CleanQuit,
                    shutdown_and_exit(
                        session.control,
                        &mut session.state.slot,
                        session.backend,
                        session.out,
                    ),
                    RecoverableFailure::None,
                )
            }
            Some("begin") => {
                let refusal = if let Some(message) =
                    transaction_capability_diagnostic(session.backend.transaction_capable())
                {
                    message.to_string()
                } else if session.backend.transaction_is_active() {
                    ":begin: a transaction is already active".to_string()
                } else {
                    match session.backend.begin_transaction() {
                        Ok(()) => return LineOutcome::Continue(RecoverableFailure::None),
                        Err(error) => format!(":begin failed: {error}"),
                    }
                };
                session.out.write_line_err(&format!("error: {refusal}"));
                return stop_script(session, source, &not_carried_out("begin"));
            }
            Some("commit") => {
                if let Some(message) =
                    transaction_capability_diagnostic(session.backend.transaction_capable())
                {
                    session.out.write_line_err(&format!("error: {message}"));
                    return LineOutcome::Continue(RecoverableFailure::Occurred);
                }
                if !session.backend.transaction_is_active() {
                    session
                        .out
                        .write_line_err("error: :commit: no active transaction");
                    return LineOutcome::Continue(RecoverableFailure::Occurred);
                }
                return match session.backend.commit_transaction() {
                    Ok(()) => LineOutcome::Continue(RecoverableFailure::None),
                    Err(error) => {
                        session
                            .out
                            .write_line_err(&format!("error: :commit failed: {error}"));
                        LineOutcome::Continue(match &error {
                            backend::BackendError::Embedded(error)
                                if error.code() == grax_core::ErrorCode::OutcomeUnknown =>
                            {
                                RecoverableFailure::OutcomeUnknown
                            }
                            _ => RecoverableFailure::Occurred,
                        })
                    }
                };
            }
            Some("rollback") => {
                if let Some(message) =
                    transaction_capability_diagnostic(session.backend.transaction_capable())
                {
                    session.out.write_line_err(&format!("error: {message}"));
                    return LineOutcome::Continue(RecoverableFailure::Occurred);
                }
                if !session.backend.transaction_is_active() {
                    session
                        .out
                        .write_line_err("error: :rollback: no active transaction");
                    return LineOutcome::Continue(RecoverableFailure::Occurred);
                }
                session.backend.rollback_transaction();
                return LineOutcome::Continue(RecoverableFailure::None);
            }
            // Phase 6 Slice 5, sub-slice 5d, Story 4: `:connect` runs equally at any `:source`
            // nesting depth, exactly like every other meta-command here -- nothing in this arm is
            // depth-gated. The active-transaction guard runs *before* `RemoteBackend::new` is even
            // called, because a refused switch never builds a candidate -- it is deliberately not
            // inside `attempt_switch` itself, since that
            // shared coordinator has no way to refuse constructing a candidate its own caller already
            // built.
            Some(rest) if rest == "connect" || rest.starts_with("connect ") => {
                let arg = rest.strip_prefix("connect").unwrap().trim();
                if arg.is_empty() {
                    session.out.write_line_err("error: :connect requires a URL");
                    return LineOutcome::Continue(RecoverableFailure::Occurred);
                }
                if session.backend.transaction_is_active() {
                    session.out.write_line_err(&format!(
                        "error: :connect {arg:?}: commit or rollback the active transaction before \
                         switching targets"
                    ));
                    return LineOutcome::Continue(RecoverableFailure::Occurred);
                }
                let candidate = match remote_backend::RemoteBackend::new(arg.to_string()) {
                    Ok(remote_backend) => PreparedTarget::Remote(remote_backend),
                    Err(error) => {
                        session.out.write_line_err(&format!("error: {error}"));
                        return LineOutcome::Continue(RecoverableFailure::Occurred);
                    }
                };
                return match attempt_switch(
                    session.backend,
                    candidate,
                    session.out,
                    &mut session.state.close_failed,
                ) {
                    Ok(candidate) => LineOutcome::Leave(
                        LeaveReason::Switch(candidate),
                        ExitCode::SUCCESS,
                        RecoverableFailure::None,
                    ),
                    Err(error) => {
                        session.out.write_line_err(&format!(
                            "error: :connect {arg:?}: failed to shut down the current target: {error}"
                        ));
                        LineOutcome::Continue(RecoverableFailure::Occurred)
                    }
                };
            }
            // Phase 6 Slice 5, sub-slice 5d, Story 5: the mirror image of `:connect` above, reusing
            // the identical guard/construct/`attempt_switch`/`Leave` shape verbatim -- only the
            // candidate constructor and diagnostic wording differ. This arm's error message matches
            // `open_target`'s own startup embedded-open diagnostic exactly (both live in this module,
            // Phase 6 Slice 7, sub-slice 7a, Pass P2), so "start on an embedded database" and "switch
            // to one mid-session" report an identical construction failure the same way.
            Some(rest) if rest == "open" || rest.starts_with("open ") => {
                let arg = rest.strip_prefix("open").unwrap().trim();
                if arg.is_empty() {
                    session.out.write_line_err("error: :open requires a path");
                    return LineOutcome::Continue(RecoverableFailure::Occurred);
                }
                if session.backend.transaction_is_active() {
                    session.out.write_line_err(&format!(
                        "error: :open {arg:?}: commit or rollback the active transaction before \
                         switching targets"
                    ));
                    return LineOutcome::Continue(RecoverableFailure::Occurred);
                }
                let path = PathBuf::from(arg);
                let candidate = match embedded_backend::open_prepared_database(&path) {
                    Ok(database) => PreparedTarget::Embedded(database),
                    Err(error) => {
                        let why = embedded_backend::open_failure(&path, &error);
                        session.out.write_line_err(&why);
                        return LineOutcome::Continue(RecoverableFailure::Occurred);
                    }
                };
                return match attempt_switch(
                    session.backend,
                    candidate,
                    session.out,
                    &mut session.state.close_failed,
                ) {
                    Ok(candidate) => LineOutcome::Leave(
                        LeaveReason::Switch(candidate),
                        ExitCode::SUCCESS,
                        RecoverableFailure::None,
                    ),
                    Err(error) => {
                        session.out.write_line_err(&format!(
                            "error: :open {path:?}: failed to shut down the current target: {error}"
                        ));
                        LineOutcome::Continue(RecoverableFailure::Occurred)
                    }
                };
            }
            Some("schema") => {
                return match session.backend.schema() {
                    Ok(schema) => {
                        match write_rendered_table(session.out, &grax_cli::render_schema(&schema)) {
                            Ok(()) => LineOutcome::Continue(RecoverableFailure::None),
                            Err(io_error) => {
                                session.out.write_line_err(&format!(
                                    "error: failed to write schema: {io_error}"
                                ));
                                LineOutcome::Leave(
                                    LeaveReason::Other,
                                    ExitCode::FAILURE,
                                    RecoverableFailure::None,
                                )
                            }
                        }
                    }
                    Err(error) => {
                        session
                            .out
                            .write_line_err(&format!("error: :schema failed: {error}"));
                        LineOutcome::Continue(RecoverableFailure::Occurred)
                    }
                };
            }
            Some("indexes") => {
                return match session.backend.indexes() {
                    Ok(indexes) => {
                        match write_rendered_table(session.out, &grax_cli::render_indexes(&indexes))
                        {
                            Ok(()) => LineOutcome::Continue(RecoverableFailure::None),
                            Err(io_error) => {
                                session.out.write_line_err(&format!(
                                    "error: failed to write indexes: {io_error}"
                                ));
                                LineOutcome::Leave(
                                    LeaveReason::Other,
                                    ExitCode::FAILURE,
                                    RecoverableFailure::None,
                                )
                            }
                        }
                    }
                    Err(error) => {
                        session
                            .out
                            .write_line_err(&format!("error: :indexes failed: {error}"));
                        LineOutcome::Continue(RecoverableFailure::Occurred)
                    }
                };
            }
            Some(rest) if rest == "format" || rest.starts_with("format ") => {
                let arg = rest.strip_prefix("format").unwrap().trim();
                let status = match arg {
                    "table" => {
                        session.state.presentation.format = FormatSelection::Table;
                        RecoverableFailure::None
                    }
                    "json" => {
                        session.state.presentation.format = FormatSelection::Json;
                        RecoverableFailure::None
                    }
                    "ndjson" => {
                        session.state.presentation.format = FormatSelection::Ndjson;
                        RecoverableFailure::None
                    }
                    _ => {
                        report_invalid_format(arg, session.out);
                        RecoverableFailure::Occurred
                    }
                };
                return LineOutcome::Continue(status);
            }
            // Phase 6 Slice 6, sub-slice 6c, Story 5 (AC5): the `:format`-shaped prefix parser --
            // Pass P2's own exact two-way guard was a deliberate, documented scope boundary at the
            // time (malformed input fell through to the generic "unknown meta-command" catch-all);
            // this story replaces it with a dedicated usage diagnostic, exactly mirroring
            // `report_invalid_format`'s own missing-vs-invalid distinction. `.format` is never
            // touched here, mirroring `:format`'s own arm never touching `.timing`. Validation is
            // structural, not incidental: `.timing` is written only inside the two matching arms,
            // after `arg` is already fully known to be valid.
            Some(rest) if rest == "timing" || rest.starts_with("timing ") => {
                let arg = rest.strip_prefix("timing").unwrap().trim();
                let status = match arg {
                    "on" => {
                        session.state.presentation.timing = grax_cli::TimingSelection::On;
                        RecoverableFailure::None
                    }
                    "off" => {
                        session.state.presentation.timing = grax_cli::TimingSelection::Off;
                        RecoverableFailure::None
                    }
                    _ => {
                        report_invalid_timing(arg, session.out);
                        RecoverableFailure::Occurred
                    }
                };
                return LineOutcome::Continue(status);
            }
            Some(rest) if rest == "source" || rest.starts_with("source ") => {
                let arg = rest.strip_prefix("source").unwrap().trim();
                if arg.is_empty() {
                    session
                        .out
                        .write_line_err("error: :source requires a file path");
                    return LineOutcome::Continue(RecoverableFailure::Occurred);
                }
                if source.depth >= MAX_SOURCE_DEPTH {
                    session.out.write_line_err(&format!("error: :source {arg:?}: nesting limit exceeded ({MAX_SOURCE_DEPTH} levels)"));
                    return LineOutcome::Continue(RecoverableFailure::Occurred);
                }
                return source_file(session, arg);
            }
            Some(rest) if rest == "index-job" || rest.starts_with("index-job ") => {
                let arg = rest.strip_prefix("index-job").unwrap().trim();
                let mut tokens = arg.split_whitespace();
                let token = tokens.next();
                let has_extra = tokens.next().is_some();
                let job_id: u32 = match (token, has_extra) {
                    (None, _) => {
                        session
                            .out
                            .write_line_err("error: :index-job requires a job id");
                        return LineOutcome::Continue(RecoverableFailure::Occurred);
                    }
                    (Some(_), true) => {
                        session
                            .out
                            .write_line_err("error: :index-job takes exactly one argument");
                        return LineOutcome::Continue(RecoverableFailure::Occurred);
                    }
                    (Some(token), false) => match token.parse() {
                        Ok(id) => id,
                        Err(_) => {
                            session.out.write_line_err(&format!(
                                "error: :index-job job id must be a valid u32, got {token:?}"
                            ));
                            return LineOutcome::Continue(RecoverableFailure::Occurred);
                        }
                    },
                };
                return match session.backend.index_job(job_id) {
                    Ok(Some(job)) => {
                        match write_rendered_table(session.out, &grax_cli::render_index_job(&job)) {
                            Ok(()) => LineOutcome::Continue(RecoverableFailure::None),
                            Err(io_error) => {
                                session.out.write_line_err(&format!(
                                    "error: failed to write index job: {io_error}"
                                ));
                                LineOutcome::Leave(
                                    LeaveReason::Other,
                                    ExitCode::FAILURE,
                                    RecoverableFailure::None,
                                )
                            }
                        }
                    }
                    Ok(None) => {
                        session
                            .out
                            .write_line_err(&format!("error: :index-job {job_id}: no such job"));
                        LineOutcome::Continue(RecoverableFailure::Occurred)
                    }
                    Err(error) => {
                        session
                            .out
                            .write_line_err(&format!("error: :index-job failed: {error}"));
                        LineOutcome::Continue(RecoverableFailure::Occurred)
                    }
                };
            }
            Some(rest) if rest == "create-index" || rest.starts_with("create-index ") => {
                let arg = rest.strip_prefix("create-index").unwrap().trim();
                return match synthesize_index_ddl_sugar_statement("CREATE INDEX ON", arg) {
                    Ok(statement) => {
                        session.state.current_frame_mut().push_line(&statement);
                        dispatch_pending_statements(session, source, record_dispatched)
                    }
                    Err(message) => {
                        session
                            .out
                            .write_line_err(&format!("error: :create-index {message}"));
                        LineOutcome::Continue(RecoverableFailure::Occurred)
                    }
                };
            }
            Some(rest) if rest == "drop-index" || rest.starts_with("drop-index ") => {
                let arg = rest.strip_prefix("drop-index").unwrap().trim();
                return match synthesize_index_ddl_sugar_statement("DROP INDEX ON", arg) {
                    Ok(statement) => {
                        session.state.current_frame_mut().push_line(&statement);
                        dispatch_pending_statements(session, source, record_dispatched)
                    }
                    Err(message) => {
                        session
                            .out
                            .write_line_err(&format!("error: :drop-index {message}"));
                        LineOutcome::Continue(RecoverableFailure::Occurred)
                    }
                };
            }
            // Phase 6 Slice 6b, Story 2 (AC1): prepend exactly one `EXPLAIN` language prefix and
            // hand the synthesized statement to the same fresh-accumulator push_line/
            // dispatch_pending_statements seam literal text and the DDL sugar arms above already
            // use -- no new parsing, planning, classification, execution, or rendering route. The
            // real query parser is the only validator, exactly as for literal `EXPLAIN <query>` text.
            Some(rest) if rest == "explain" || rest.starts_with("explain ") => {
                let arg = rest.strip_prefix("explain").unwrap().trim();
                if arg.is_empty() {
                    session
                        .out
                        .write_line_err("error: :explain requires a query");
                    return LineOutcome::Continue(RecoverableFailure::Occurred);
                }
                session
                    .state
                    .current_frame_mut()
                    .push_line(&format!("EXPLAIN {arg}"));
                return dispatch_pending_statements(session, source, record_dispatched);
            }
            // Phase 6 Slice 6b, Story 3 (AC5): the mirror image of `:explain` above.
            Some(rest) if rest == "profile" || rest.starts_with("profile ") => {
                let arg = rest.strip_prefix("profile").unwrap().trim();
                if arg.is_empty() {
                    session
                        .out
                        .write_line_err("error: :profile requires a query");
                    return LineOutcome::Continue(RecoverableFailure::Occurred);
                }
                session
                    .state
                    .current_frame_mut()
                    .push_line(&format!("PROFILE {arg}"));
                return dispatch_pending_statements(session, source, record_dispatched);
            }
            // Phase 6b Slice 4, sub-slice 4i, Story 4b: the row-list `UNWIND` convenience
            // command. Unlike every arm above, this one never synthesizes statement text and
            // never calls `push_line`/`dispatch_pending_statements` -- it spawns and joins its
            // own worker directly, through the same `finalize_idle_statement` the ordinary idle
            // path already uses. That is also why it structurally never reaches
            // `record_dispatched`: there is no code path from this arm to that call site at all,
            // so the row-list literal can never reach history.
            Some(rest) if rest == "unwind" || rest.starts_with("unwind ") => {
                let arg = rest.strip_prefix("unwind").unwrap().trim_start();
                if session.backend.transaction_is_active() {
                    session
                        .out
                        .write_line_err("error: :unwind: a transaction is already active");
                    return LineOutcome::Continue(RecoverableFailure::Occurred);
                }
                let (rows, consumer_clause) = match parse_unwind_rows_argument(arg) {
                    Ok(parsed) => parsed,
                    Err(message) => {
                        session
                            .out
                            .write_line_err(&format!("error: :unwind: {message}"));
                        return LineOutcome::Continue(RecoverableFailure::Occurred);
                    }
                };
                let (generation, cancel) = session.control.publish_pending();
                let handle = match session.backend.execute_unwind_rows(
                    rows,
                    consumer_clause.clone(),
                    cancel,
                    session.control,
                    generation,
                    session.state.presentation,
                    session.tap.clone(),
                ) {
                    Ok(handle) => handle,
                    Err(error) => {
                        session.control.clear(generation);
                        session.out.write_line_err(&format!("error: {error}"));
                        return LineOutcome::Continue(RecoverableFailure::Occurred);
                    }
                };
                let timing = session.state.presentation.timing;
                return match finalize_idle_statement(
                    &mut session.state.slot,
                    session.control,
                    generation,
                    handle,
                    &consumer_clause,
                    source,
                    timing,
                    session.out,
                ) {
                    Ok(failure) => LineOutcome::Continue(failure),
                    Err((code, failure)) => LineOutcome::Leave(LeaveReason::Other, code, failure),
                };
            }
            Some(_) => {
                report_unknown_meta_command(line, session.out);
                return match transaction_word(line) {
                    Some(command) => stop_script(session, source, &not_carried_out(command)),
                    None => stop_script(session, source, UNKNOWN_COMMAND),
                };
            }
            None => {}
        }
    }

    // A transaction command after a line that lacks its `;` would become part of that statement,
    // and every statement after the parse error would commit on its own. Only the exact spelling is
    // taken here: `:Commit {..})` may be a label that continues the line before.
    if let Some(command) = bare_command(line).filter(|&command| command != "quit") {
        if is_script(session, source) {
            if let grax_cli::Finalization::Incomplete { source: pending } =
                session.state.current_frame().finalize()
            {
                session.state.reset_current_frame();
                let reason = not_carried_out(command);
                return stop_at_misplaced_command(session, source, &reason, Some(&pending));
            }
        }
    }

    session.state.current_frame_mut().push_line(line);
    dispatch_pending_statements(session, source, record_dispatched)
}

/// Parse and validate a `:create-index`/`:drop-index` sugar command's own argument text (`<label>
/// <property>`) into the literal DDL statement it represents, or an actionable usage/identifier
/// diagnostic if invalid. Requires exactly two whitespace-separated tokens; each is independently
/// validated with [`grax_query::validate_identifier`] -- the same injection-proof gate
/// `grax-server`'s own `POST`/`DELETE /indexes` HTTP wrappers already validate `{label, property}`
/// against before synthesizing the identical rigid statement shape (`crates/grax-server/src/
/// admin.rs`) -- so no interpolated lexable token can escape the identifier position and no trailing
/// clause can be appended. `ddl_prefix` (`"CREATE INDEX ON"` / `"DROP INDEX ON"`) is a fixed literal
/// supplied by the caller, never derived from user input.
pub(crate) fn synthesize_index_ddl_sugar_statement(
    ddl_prefix: &str,
    arg: &str,
) -> Result<String, String> {
    let mut tokens = arg.split_whitespace();
    let label = tokens.next();
    let property = tokens.next();
    let has_extra = tokens.next().is_some();
    match (label, property, has_extra) {
        (None, _, _) => Err("requires exactly two arguments: <label> <property>".to_string()),
        (Some(_), None, _) => {
            Err("requires exactly two arguments: <label> <property> (missing property)".to_string())
        }
        (Some(_), Some(_), true) => {
            Err("takes exactly two arguments: <label> <property>".to_string())
        }
        (Some(label), Some(property), false) => {
            grax_query::validate_identifier(label)
                .map_err(|e| format!("invalid label {label:?}: {e}"))?;
            grax_query::validate_identifier(property)
                .map_err(|e| format!("invalid property {property:?}: {e}"))?;
            Ok(format!("{ddl_prefix} :{label}({property});"))
        }
    }
}

/// Split `:unwind`'s own argument text into its bounded row list and the caller's verbatim
/// consumer clause, and decode the row list into `Vec<grax_core::Value>` (Phase 6b Slice 4,
/// sub-slice 4i, Story 4b). There is no fixed delimiter between the two arguments -- the consumer
/// clause is arbitrary Cypher text that may itself contain almost anything -- so the split is the
/// row-list literal's own balanced brackets, found by lexing the *entire* remaining argument text
/// once via the already-public [`grax_query::lex`] and walking `[`/`]` depth over the resulting
/// tokens. Reusing the lexer's own token stream for this means a `]` inside a string literal (or
/// inside the consumer clause's own bracket syntax, e.g. a variable-length relationship pattern)
/// is never mistaken for the outer list's boundary -- the lexer already tokenizes a quoted string
/// as one atomic `Str` token, never emitting bracket tokens from inside it.
///
/// The decoded row list is deliberately narrower than the full Cypher literal grammar: only
/// `ExprKind::ListLiteral` at the top, containing only `ExprKind::Literal(Value::{Null,Bool,Int,
/// Float,Str})` elements (the five shapes the parser's own grammar can ever produce inside
/// `Literal` -- the parser's own grammar can never produce `Value::Bytes`/`List`/`Map` inside
/// `Literal`; a genuine list is always the separate `ExprKind::ListLiteral` variant, never nested
/// inside `Literal`).
/// Everything else -- a bare non-list literal, a nested list, an identifier, a parameter, a
/// function call, or any other `ExprKind` -- is rejected with one fixed diagnostic. A `{`-delimited
/// map attempt is caught even earlier, as an ordinary lex/parse failure: this grammar has no
/// map-literal token or `ExprKind` at all. No second literal decoder, helper-specific literal-tag
/// allowlist, or independent capability table is introduced -- this reuses exactly the same
/// grammar every other Cypher literal already uses, only narrowing which of its own existing
/// output shapes this one argument accepts.
fn parse_unwind_rows_argument(arg: &str) -> Result<(Vec<grax_core::Value>, String), String> {
    let tokens = grax_query::lex(arg).map_err(|e| format!("{e}"))?;
    if !matches!(
        tokens.first().map(|t| &t.kind),
        Some(grax_query::TokenKind::LBracket)
    ) {
        return Err("expected a row-list literal starting with `[`".to_string());
    }

    let mut depth: i32 = 0;
    let mut close_idx = None;
    for (idx, token) in tokens.iter().enumerate() {
        match token.kind {
            grax_query::TokenKind::LBracket => depth += 1,
            grax_query::TokenKind::RBracket => {
                depth -= 1;
                if depth == 0 {
                    close_idx = Some(idx);
                    break;
                }
            }
            grax_query::TokenKind::Eof => break,
            _ => {}
        }
    }
    let close_idx = close_idx
        .ok_or_else(|| "unterminated row-list literal: missing a closing `]`".to_string())?;

    let mut literal_tokens: Vec<grax_query::Token> = tokens[..=close_idx].to_vec();
    let list_end = literal_tokens[close_idx].span.end;
    literal_tokens.push(grax_query::Token {
        kind: grax_query::TokenKind::Eof,
        span: grax_query::Span::new(list_end, list_end),
    });

    let expr = grax_query::parse_expr(&literal_tokens).map_err(|e| format!("{e}"))?;
    let items = match expr.kind {
        grax_query::ExprKind::ListLiteral(items) => items,
        other => {
            return Err(format!(
                "expected a row-list literal, got {}",
                unwind_expr_kind_label(&other)
            ));
        }
    };
    let mut rows = Vec::with_capacity(items.len());
    for item in items {
        match item.kind {
            grax_query::ExprKind::Literal(
                value @ (grax_core::Value::Null
                | grax_core::Value::Bool(_)
                | grax_core::Value::Int(_)
                | grax_core::Value::Float(_)
                | grax_core::Value::Str(_)),
            ) => rows.push(value),
            other => {
                return Err(format!(
                    "`:unwind` accepts scalar-literal rows only (null, true/false, a number, or \
                     a string) -- not {}",
                    unwind_expr_kind_label(&other)
                ));
            }
        }
    }

    let consumer_clause = arg[list_end..].trim_start().to_string();
    let blank = grax_query::lex(&consumer_clause)
        .is_ok_and(|tokens| tokens[0].kind == grax_query::TokenKind::Eof);
    if blank {
        return Err("requires a consumer clause after the row list".to_string());
    }
    Ok((rows, consumer_clause))
}

/// A short, fixed, non-leaking label for an `ExprKind` this command's own scalar-only restriction
/// rejected -- names only the *shape*, never renders the rejected expression's own text (which
/// could otherwise leak arbitrary caller-supplied content into a diagnostic).
fn unwind_expr_kind_label(kind: &grax_query::ExprKind) -> &'static str {
    match kind {
        grax_query::ExprKind::Literal(grax_core::Value::Bytes(_)) => "a bytes literal",
        grax_query::ExprKind::Literal(grax_core::Value::List(_)) => "a list value",
        grax_query::ExprKind::Literal(grax_core::Value::Map(_)) => "a map value",
        grax_query::ExprKind::Literal(_) => "a literal",
        grax_query::ExprKind::Parameter(_) => "a parameter",
        grax_query::ExprKind::Variable(_) => "a variable",
        grax_query::ExprKind::PropertyAccess(..) => "a property access",
        grax_query::ExprKind::LabelTest(..) => "a label test",
        grax_query::ExprKind::ListLiteral(_) => "a nested list",
        grax_query::ExprKind::FunctionCall { .. } => "a function call",
        grax_query::ExprKind::Wildcard => "a wildcard",
        grax_query::ExprKind::Unary { .. } => "a unary expression",
        grax_query::ExprKind::Binary { .. } => "a binary expression",
        grax_query::ExprKind::IsNull { .. } => "an IS NULL expression",
        grax_query::ExprKind::InList { .. } => "an IN expression",
        grax_query::ExprKind::Case { .. } => "a CASE expression",
    }
}

/// The active-versus-idle statement dispatch shared by literal statement text (`dispatch_line`'s own
/// fallthrough, after its meta-command match finds nothing to intercept) and every validated sugar
/// arm -- `:create-index`/`:drop-index` (Phase 6 Slice 4e) and `:explain`/`:profile` (Phase 6 Slice
/// 6b, Story 2/3) -- each of which pushes its own *synthesized* statement into the current frame's
/// accumulator before calling this instead. Drains every complete statement
/// `session.state.current_frame_mut().next_statement()` now yields, routing each one to
/// [`crate::backend::Backend::execute_active_statement`] (a transaction is open) or
/// [`crate::backend::Backend::execute_idle_statement`] (idle) -- byte-for-byte the same routing
/// `dispatch_line` performed inline before this story extracted it, so literal and sugared text
/// cannot drift on cancellation arbitration, rendering, or durability: there is exactly one
/// implementation of this dispatch, not several that happen to agree.
fn dispatch_pending_statements(
    session: &mut shell_state::ShellSession,
    source: SourceContext,
    mut record_dispatched: impl FnMut(&str),
) -> LineOutcome {
    let mut line_failure = RecoverableFailure::None;
    loop {
        // Ctrl-C stops a script, so the rest of a sourced line is not run either.
        if source.path.is_some()
            && (session.control.cancel_requested() || session.state.stop_script)
        {
            return LineOutcome::Continue(line_failure);
        }
        match session.state.current_frame_mut().next_statement() {
            grax_cli::NextStatement::Complete(executable) => {
                // `CREATE ..; :begin;` on one line: the command is framed as a statement.
                if let Some(reason) = misplaced_command(&executable) {
                    if is_script(session, source) {
                        session.state.reset_current_frame();
                        let stopped =
                            stop_at_misplaced_command(session, source, &reason, Some(&executable));
                        return after_earlier(stopped, line_failure);
                    }
                }
                if let Err(message) = session.backend.admit_statement(&executable) {
                    source.announce_before_diagnostic(session.out);
                    session.out.write_line_err(&format!("error: {message}"));
                    line_failure = line_failure.or(RecoverableFailure::Occurred);
                    continue;
                }
                if session.backend.transaction_is_active() {
                    // Phase 6 Slice 4c, Story 5: run synchronously on this thread against the
                    // shell's own live transaction, but publish a real cancellation token first so
                    // the independent SIGINT router can reach it -- `record_dispatched` now follows
                    // `publish_pending`, matching the idle path's own tested ordering invariant
                    // (`dispatch_line_residual_publish_pending_precedes_record_dispatched_hook`),
                    // now that this branch also mints a token to order against.
                    let (generation, cancel) = session.control.publish_pending();
                    record_dispatched(&format!("{executable};"));
                    session.control.begin_running(generation);
                    // Phase 6 Slice 6, sub-slice 6c, Story 4: a caller-side wall-clock measurement
                    // around the whole call, independent of the backend's own internal timing --
                    // `execute_active_statement`'s trait return type has no room to carry an elapsed
                    // value out through a bare `StatementFailure::Execution(grax::Error)` on its
                    // error path (see this pass's own plan document for why widening either the
                    // trait or that variant's shape would ripple far wider), so a genuine partial-
                    // PROFILE failure's own summary is timed here instead.
                    let active_started = std::time::Instant::now();
                    let outcome = session.backend.execute_active_statement(
                        &executable,
                        &cancel,
                        session.state.presentation,
                        session.tap,
                    );
                    let active_elapsed = active_started.elapsed();
                    // Plain `publish_terminal`, never the authoritative override
                    // (`publish_terminal_authoritative`): no individual statement
                    // inside an open transaction is itself ever a durability boundary -- only
                    // `:commit` is. Its boolean return is deliberately NOT consulted by
                    // `finalize_active_transaction_statement` below -- a *deliberate,
                    // path-specific* policy, not a re-application of the idle path's own rule. On
                    // the idle path a lost race suppresses any non-durable outcome (a read, or a
                    // write whose commit has not yet made it durable) and exempts only an
                    // already-durable write or DDL registration via `publish_terminal_authoritative`
                    // (Phase 6 Slice 4d Story 5); copying that here verbatim would suppress this
                    // path's `Ok` too, since no individual in-transaction statement is ever itself
                    // durable, whether or not it happened to mutate anything -- and direct DDL text
                    // inside a transaction is rejected before it could ever reach a registration
                    // outcome in the first place (Phase 6 Slice 4d Story 12).
                    // What matters here is narrower than "the outcome determines poisoning": `outcome`
                    // is exactly what `execute_active_statement` produced -- a rendered success
                    // (rows, or -- since Phase 6 Slice 6a Story 8 -- a rendered `EXPLAIN`/`PROFILE`
                    // plan tree), a `StatementFailure::Execution` (an error from
                    // `WriteTxn::run_statement_controlled` itself: either an observation of an
                    // *already*-poisoned transaction from an earlier statement
                    // (`Error::RollbackOnly`, returned before parsing even runs), or -- for a not-yet-
                    // poisoned transaction -- a parse error, a failed `EXPLAIN` (which never poisons,
                    // ADR-064/AC4), or a genuine bind/execution-boundary error (which does, including
                    // a failed `PROFILE`); every case that newly poisons already did so, inside
                    // `run_statement_controlled`, strictly before this line runs), or a
                    // `StatementFailure::Rendering` (which never poisons at all, since it happens
                    // after `run_statement_controlled` already returned `Ok`). The registry race has no
                    // bearing on any of that: it cannot
                    // retroactively un-render a success or un-poison an execution error that already
                    // poisoned (or un-un-poison one that didn't), so consulting it to pick a *different*
                    // display would show the user something with no correspondence to what actually
                    // happened or to the transaction's real state -- exactly the mismatch flagged during
                    // this sub-slice's own division review (the shell reporting "cancelled" while the
                    // transaction is actually not poisoned). Always reporting `outcome` as-is instead
                    // means the display can never contradict reality, and is exactly what AC5 itself
                    // asks for: a cancellation the engine genuinely observes always returns
                    // `Err(Cancelled)` from `run_statement_controlled`, handled by
                    // `finalize_active_transaction_statement`'s ordinary `Err` arm with no
                    // special-casing at all.
                    match finalize_active_transaction_statement(
                        session.control,
                        generation,
                        outcome,
                        &executable,
                        source,
                        active_elapsed,
                        session.state.presentation.timing,
                        session.out,
                    ) {
                        Ok(failure) => line_failure = line_failure.or(failure),
                        Err(code) => {
                            return LineOutcome::Leave(LeaveReason::Other, code, line_failure);
                        }
                    }
                } else {
                    let (generation, cancel) = session.control.publish_pending();
                    record_dispatched(&format!("{executable};"));
                    let handle = session.backend.execute_idle_statement(
                        executable.clone(),
                        cancel,
                        session.control,
                        generation,
                        session.state.presentation,
                        session.tap.clone(),
                    );
                    let timing = session.state.presentation.timing;
                    match finalize_idle_statement(
                        &mut session.state.slot,
                        session.control,
                        generation,
                        handle,
                        &executable,
                        source,
                        timing,
                        session.out,
                    ) {
                        Ok(failure) => line_failure = line_failure.or(failure),
                        Err((code, failure)) => {
                            let failure = line_failure.or(failure);
                            return LineOutcome::Leave(LeaveReason::Other, code, failure);
                        }
                    }
                }
            }
            grax_cli::NextStatement::Pending => {
                // `CREATE ..; :begin` on one line: the command is left waiting for a `;`.
                if let grax_cli::Finalization::Incomplete { source: pending } =
                    session.state.current_frame().finalize()
                {
                    if let Some(reason) = misplaced_command(&pending) {
                        if is_script(session, source) {
                            session.state.reset_current_frame();
                            let stopped =
                                stop_at_misplaced_command(session, source, &reason, Some(&pending));
                            return after_earlier(stopped, line_failure);
                        }
                    }
                }
                return LineOutcome::Continue(line_failure);
            }
            grax_cli::NextStatement::Fault {
                source: fault_source,
                error,
            } => {
                source.announce_before_diagnostic(session.out);
                // Construct the same `grax::Error::Parse(ParseError::Lex(_))` value the engine's own
                // parser would have produced for this input -- not a new diagnostic path or a
                // CLI-specific error type.
                let diagnostic = StatementDiagnostic {
                    failure: StatementFailure::Execution(grax::Error::Parse(
                        grax_query::ParseError::Lex(error),
                    )),
                    source: fault_source,
                    // No engine execution was ever attempted -- a lexer fault -- so there is no
                    // elapsed measurement to carry, and none is ever consulted for this case.
                    elapsed: std::time::Duration::ZERO,
                };
                report_statement_diagnostic(
                    &diagnostic,
                    session.state.presentation.timing,
                    session.out,
                );
                // A command with a path such as `~/x` does not lex, and arrives here.
                let line_failure = line_failure.or(RecoverableFailure::Occurred);
                return match misplaced_command(&diagnostic.source) {
                    Some(reason) if is_script(session, source) => {
                        after_earlier(stop_script(session, source, &reason), line_failure)
                    }
                    _ => LineOutcome::Continue(line_failure),
                };
            }
        }
    }
}

/// Open `path`, push a brand-new source frame for it, and drive it to completion via
/// [`drive_source_frame`] (Phase 6 Slice 5, sub-slice 5d, Story 4: extracted out of this function's own
/// former body, which duplicated it with `resume_open_sources`'s own resumption path). Sub-slice 3c:
/// routes each physical line back through `dispatch_line` itself -- the exact same meta-command and
/// statement dispatcher every top-level caller uses -- rather than an inline drain loop, so sourced
/// `:help`, `:format`, `:quit`, nested `:source`, and now `:connect`/`:open` all have genuine,
/// caller-independent semantics. `session` (`&mut ShellSession`, whose `state` field borrows `format`
/// and the `WorkerSlot` from the caller's own `PersistentShellState`) is what makes a `:format` change
/// inside the file *shared*, not copied.
///
/// This function no longer takes a `SourceContext` parameter (Story 4): the caller's own `dispatch_line`
/// still performs the `MAX_SOURCE_DEPTH` nesting check using *its own* `SourceContext`, but `path`
/// (this function's own parameter) and `depth` (derivable as `my_frame + 1`, since `my_frame` always
/// equals the number of frames already open before this push -- the same value the caller's own
/// `source.depth` held) are exactly what `drive_source_frame` reconstructs fresh from persisted state
/// regardless of caller, so threading a second, redundant copy through this function served no purpose.
fn source_file(session: &mut shell_state::ShellSession, path: &str) -> LineOutcome {
    let content = match std::fs::read_to_string(path) {
        Ok(content) => content,
        Err(io_error) => {
            session.out.write_line_err(&format!(
                "error: :source: failed to read {path:?}: {io_error}"
            ));
            return LineOutcome::Continue(RecoverableFailure::Occurred);
        }
    };

    let my_frame = session.state.push_source_frame(path.to_string(), &content);
    session.state.push_frame();
    drive_source_frame(session, my_frame)
}

/// Drive an already-open source frame (identified by `my_frame`, previously returned by
/// `push_source_frame`) to completion: dispatch each of its remaining lines in order, accumulating
/// failure, until either EOF or a `Leave` propagates (Phase 6 Slice 5, sub-slice 5d, Story 4). Shared
/// by [`source_file`] (which pushes a brand-new frame first) and [`resume_open_sources`] (resuming a
/// frame a target switch left open) -- the two entry points differ only in *when* they reach this
/// function, never in what it does once they do.
///
/// Reconstructs its own `SourceContext` purely from the frame's own persisted `path` -- never from a
/// caller-supplied value -- since a resuming caller's own original recursive call (the one that
/// pushed this frame) has already returned; nothing about *where* a file was originally entered
/// survives a target switch's own unwind except what lives in `session.state` itself. `depth` is
/// `my_frame + 1`: by construction this always equals what the ORIGINAL caller's own `SourceContext`
/// depth was at push time, whether or not a switch ever interrupted this frame in between.
///
/// A `:quit`/`:connect`/`:open` at any nesting depth ends this call with a `Leave`, returning
/// immediately without popping either frame just pushed/resumed; `code`/`reason` pass through
/// completely untouched, only the `RecoverableFailure` component is combined via `.or`; see
/// `LineOutcome`'s own doc comment for why this function must never fold it into `code` itself. Two
/// different callers then see that `Leave`: during a **fresh** dispatch (via `source_file`'s own
/// recursive call chain), it bubbles up through every *enclosing* frame's own `Leave` arm in turn --
/// each one is a Rust call still on the stack, waiting on the nested `dispatch_line` call that led here
/// -- all the way back to whichever top-level function is driving the outermost call. During
/// **resumption**, there is no such call-stack nesting: `resume_open_sources` calls this function
/// directly, once per still-open frame in its own loop, so a `Leave` from the innermost resumed frame
/// is combined by `resume_open_sources` itself, not by re-entering any enclosing frame's own `Leave`
/// arm here. Reads `my_frame`
/// specifically, never "the innermost frame": a `:quit`/`Switch`-propagating nested `:source`
/// deliberately leaves its own frame (and everything nested inside it) unpopped on the stack above this
/// one, so the innermost frame at that point belongs to a *different* invocation, not this one -- for
/// `:quit` that inner invocation truly is finished (the whole process is ending); for `Switch` it is
/// instead deliberately left interrupted, precisely so `resume_open_sources` can drive it again once
/// the new target is entered.
/// `my_frame`'s own index stays valid throughout because frames are only ever appended or removed by
/// their own owning `pop_source_frame` call -- never reordered or removed out from under a still-active
/// caller. `record_dispatched` is a no-op: no sourced statement is ever recorded into terminal history.
/// The active transaction needs no separate threading: it lives inside `session.backend`, shared by
/// every physical line through the same `session` the caller already holds.
fn drive_source_frame(session: &mut shell_state::ShellSession, my_frame: usize) -> LineOutcome {
    let frame_path = session.state.source_frame_at(my_frame).path().to_string();
    let source = SourceContext {
        depth: my_frame + 1,
        path: Some(&frame_path),
    };

    let mut stopped = false;
    loop {
        // Looked at before each line, so an enclosing file stops too once a nested one returns.
        if session.control.cancel_requested() || session.state.stop_script {
            stopped = true;
            break;
        }
        let Some(line) = session.state.source_frame_mut_at(my_frame).next_line() else {
            break;
        };
        match dispatch_line(session, source, &line, |_| {}) {
            LineOutcome::Continue(status) => session
                .state
                .source_frame_mut_at(my_frame)
                .add_failure(status),
            LineOutcome::Leave(reason, code, status) => {
                let combined = session.state.source_frame_at(my_frame).failure().or(status);
                return LineOutcome::Leave(reason, code, combined);
            }
        }
    }

    let accumulator = session.state.pop_frame();
    let popped_source = session.state.pop_source_frame();
    let mut file_failure = popped_source.failure();
    if stopped {
        session.state.script_left_unrun |= popped_source.has_lines_left()
            || accumulator.finalize() != grax_cli::Finalization::Clean;
        // Said once, by the outermost file. A refused command has said what was not run already.
        if my_frame == 0 {
            let unrun = std::mem::take(&mut session.state.script_left_unrun);
            let open = still_open(session);
            if !std::mem::take(&mut session.state.stop_script) {
                session.out.write_line_err(&if unrun {
                    format!(
                        "cancelled: the rest of :source {:?} was not run{open}",
                        popped_source.path()
                    )
                } else {
                    format!("cancelled{open}")
                });
            }
        }
    } else if let grax_cli::Finalization::Incomplete {
        source: incomplete_source,
    } = accumulator.finalize()
    {
        session
            .out
            .write_line_err(&format!("in :source {:?}:", popped_source.path()));
        report_incomplete_statement(&incomplete_source, session.out);
        file_failure = file_failure.or(RecoverableFailure::Occurred);
    }

    LineOutcome::Continue(file_failure)
}

/// If a target switch left any `:source`d files interrupted mid-traversal, resume dispatching into
/// them -- innermost first, cascading outward as each finishes cleanly -- until every open frame has
/// either finished or produced a genuine `Leave` (Phase 6 Slice 5, sub-slice 5d, Story 4). This is what
/// makes a target switch inside a `:source`d script resume that script at its next line (the
/// promise motivating Story 2b's persistent source
/// frames in the first place) actually true, rather than merely leaving the frames present but unread.
///
/// Returns `None` when nothing was open at all -- the ordinary, non-resuming case every per-target
/// executor falls through from to its own normal top-level read/dispatch step. Checked once per loop
/// iteration by each of `run_terminal_target`/`run_plain_target`/`run_command_target`; cheap when
/// there is nothing to resume (one length check), and correct regardless of how many times it is
/// called, since only a *new* top-level `:source` line can make it non-empty again, and that line is
/// itself driven to completion (or to its own `Leave`) within the same `dispatch_line` call that
/// dispatches it.
fn resume_open_sources(session: &mut shell_state::ShellSession) -> Option<LineOutcome> {
    if session.state.source_frame_count() == 0 {
        return None;
    }
    // Held across every file resumed here, so Ctrl-C between two of them stops the rest.
    let _resumed_dispatch = session.control.begin_line_dispatch();
    let mut combined_failure = RecoverableFailure::None;
    while let Some(my_frame) = session.state.source_frame_count().checked_sub(1) {
        match drive_source_frame(session, my_frame) {
            LineOutcome::Continue(status) => combined_failure = combined_failure.or(status),
            LineOutcome::Leave(reason, code, status) => {
                return Some(LineOutcome::Leave(
                    reason,
                    code,
                    combined_failure.or(status),
                ));
            }
        }
    }
    Some(LineOutcome::Continue(combined_failure))
}

/// Read one line from `reader`. `Ok(None)` means the stream was already exhausted (no statement);
/// a positive-length final unterminated line is still a statement and is returned as `Some`. Only
/// the transport line ending (`\n`, or `\r\n`) is stripped — no other normalization is applied.
fn read_one_line(reader: &mut dyn BufRead) -> std::io::Result<Option<String>> {
    let mut line = String::new();
    let bytes_read = reader.read_line(&mut line)?;
    if bytes_read == 0 {
        return Ok(None);
    }
    if line.ends_with('\n') {
        line.pop();
        if line.ends_with('\r') {
            line.pop();
        }
    }
    Ok(Some(line))
}

/// Extract a human-readable message from an execution worker's panic payload
/// (`std::thread::Result::Err`). The `panic!`/`assert!` family always produces either a `&'static
/// str` or an owned `String` payload, so those two downcasts cover every ordinary `panic!`-family
/// payload -- though which of the two a given invocation yields is explicitly unspecified, so both
/// arms must stay. A fixed fallback message covers a payload of any other type, which `panic_any`
/// can make anything at all (so this arm is genuinely reachable, not just defensive).
///
/// Takes the payload BY VALUE rather than by reference, deliberately. `JoinHandle::join()` yields
/// `Err(Box<dyn Any + Send>)`, and a `&Box<dyn Any + Send>` coerces perfectly happily to
/// `&dyn Any` -- but the resulting trait object's concrete type is the *`Box`*, not the payload
/// inside it, so BOTH downcasts miss and every panic silently degrades to the fallback string.
/// That is not a hypothetical: all three call sites did exactly that, so the shell reported
/// `execution worker panicked: unknown panic payload` for every worker panic it ever saw. A
/// by-value signature makes the mistake a compile error instead of a silent one, and the consuming
/// `Box::downcast` below means the same trap cannot be re-introduced inside this function either.
/// (Matches the by-value shape already used by `grax-query`'s own `phase5_sink` test helper.)
fn panic_message(panic: Box<dyn std::any::Any + Send>) -> String {
    match panic.downcast::<&'static str>() {
        Ok(message) => (*message).to_string(),
        Err(panic) => match panic.downcast::<String>() {
            Ok(message) => *message,
            Err(_) => "unknown panic payload".to_string(),
        },
    }
}

fn report_unknown_meta_command(line: &str, out: &mut dyn OutputSink) {
    out.write_line_err(&format!("error: unknown command {line:?}"));
}

/// Report a `:format` command whose argument is missing or unrecognized. Distinguishes the two
/// cases so the message always tells the user exactly what they typed (or that they typed
/// nothing) and lists the three valid options, per AC5's "actionable" requirement. Never touches
/// the session's format state -- the caller already returns without writing `*format` for either
/// case.
fn report_invalid_format(arg: &str, out: &mut dyn OutputSink) {
    if arg.is_empty() {
        out.write_line_err("error: :format requires an argument: table, json, or ndjson");
    } else {
        out.write_line_err(&format!(
            "error: unknown format {arg:?} (expected table, json, or ndjson)"
        ));
    }
}

/// Report a `:timing` command whose argument is missing or unrecognized (Phase 6 Slice 6,
/// sub-slice 6c, Story 5, AC5). Mirrors [`report_invalid_format`]'s own missing-vs-invalid
/// distinction exactly. Never touches the session's timing state -- the caller already returns
/// without writing `.timing` for either case.
fn report_invalid_timing(arg: &str, out: &mut dyn OutputSink) {
    if arg.is_empty() {
        out.write_line_err("error: :timing requires an argument: on or off");
    } else {
        out.write_line_err(&format!(
            "error: unknown timing selection {arg:?} (expected on or off)"
        ));
    }
}

/// Compute the exact complete line [`report_statement_diagnostic`] prints for `diagnostic` -- exposed
/// as its own pure function (Phase 6 Slice 5, sub-slice 5c, Story 6, round-1 review finding) so every
/// `StatementFailure` branch, including `Execution`'s own source-aware rendering, can be tested
/// directly against its exact real output, rather than only through `diagnostic_message`'s own
/// narrower (source-independent) subset, which cannot represent `Execution`'s branch at all. This is
/// the SAME computation the real reporter performs, not a parallel reimplementation --
/// `report_statement_diagnostic` is now a one-line wrapper around it. A remote failure carrying a
/// partial profiled plan (Phase 6 Slice 6b, Story 9, AC7) renders that tree first, then the sanitized
/// error -- the identical order `grax_cli::render_execution_diagnostic` already uses for the embedded
/// path, so a caller printing this verbatim still ends on the error line either way.
fn statement_diagnostic_line(
    diagnostic: &StatementDiagnostic,
    timing: grax_cli::TimingSelection,
) -> String {
    match &diagnostic.failure {
        StatementFailure::Execution(error) => {
            let elapsed = (timing == grax_cli::TimingSelection::On).then_some(diagnostic.elapsed);
            grax_cli::render_execution_diagnostic_timed(error, &diagnostic.source, elapsed)
        }
        other => match remote_partial_plan(other) {
            Some((plan, elapsed)) => {
                let summary =
                    (timing == grax_cli::TimingSelection::On).then_some(grax_cli::PlanSummary {
                        kind: grax_cli::PlanSummaryKind::Profile,
                        elapsed,
                    });
                format!(
                    "{}\nerror: {}",
                    grax_cli::render_plan_table_timed(plan, summary),
                    diagnostic_message(other)
                )
            }
            None => format!("error: {}", diagnostic_message(other)),
        },
    }
}

/// Report every diagnostic a successful statement carried, in order, once each, on the diagnostic
/// stream -- never touching `RecoverableFailure`, cancellation arbitration, transaction poisoning,
/// or the process exit code (Core-P6B R05: a success-side diagnostic is advisory only). A no-op for
/// an empty collection (the overwhelmingly common case). `announce_before_diagnostic` fires at most
/// once per call, immediately before the first warning, matching the failure-diagnostic convention.
fn report_success_diagnostics(
    diagnostics: &[grax_core::Diagnostic],
    executable: &str,
    source: SourceContext<'_>,
    out: &mut dyn OutputSink,
) {
    for (index, diagnostic) in diagnostics.iter().enumerate() {
        if index == 0 {
            source.announce_before_diagnostic(out);
        }
        out.write_line_err(&grax_cli::render_success_diagnostic(diagnostic, executable));
    }
}

/// Report a statement's failure through its own self-contained [`StatementDiagnostic`] (Phase 6
/// Slice 5, Story 7) -- the diagnostic already carries the source-line text its `Execution` arm
/// needs; `timing` (Phase 6 Slice 6, sub-slice 6c, Story 4) is the session's current selection,
/// deciding only whether a genuine partial-PROFILE's own elapsed summary is shown.
fn report_statement_diagnostic(
    diagnostic: &StatementDiagnostic,
    timing: grax_cli::TimingSelection,
    out: &mut dyn OutputSink,
) {
    out.write_line_err(&statement_diagnostic_line(diagnostic, timing));
}

fn report_incomplete_statement(source: &str, out: &mut dyn OutputSink) {
    out.write_line_err(&format!(
        "error: statement incomplete at end of input: {source:?}"
    ));
}

/// The display decision `dispatch_line`'s active-transaction branch makes once
/// `Backend::execute_active_statement` returns: publish and clear the statement's registry generation, then
/// report exactly `outcome`'s own real result, regardless of whether that publish call reports the
/// terminal-claim race as won or lost (Phase 6 Slice 4c, Story 5's own resolution of the division
/// review's flagged race; see the call site's own comment for the full rationale). Extracted into its
/// own function, called from `dispatch_line`, so a test can invoke this exact production decision
/// directly with the registry race forced deterministically in between
/// `Backend::execute_active_statement`'s return and this call -- the only way to exercise that
/// specific window, since a genuinely racing
/// thread would be nondeterministic and `dispatch_line`'s only other hook (`record_dispatched`) fires
/// too early. `Ok` carries this statement's contribution to the line's accumulated
/// `RecoverableFailure`; `Err` carries the `ExitCode` a fallible stdout write demands.
// Phase 6 Slice 7, sub-slice 7a, Story 1a: the eighth parameter is the caller-supplied output sink.
// Grouping these into a context struct would be a real design change to an active-transaction seam
// this enabling story has no mandate to reshape, so the threshold is raised here deliberately and
// locally rather than by restructuring the call.
#[allow(clippy::too_many_arguments)]
fn finalize_active_transaction_statement(
    control: &statement_control::ControlRegistry,
    generation: statement_control::Generation,
    outcome: Result<RenderedStatement, StatementFailure>,
    executable: &str,
    source: SourceContext<'_>,
    elapsed: std::time::Duration,
    timing: grax_cli::TimingSelection,
    out: &mut dyn OutputSink,
) -> Result<RecoverableFailure, ExitCode> {
    let _ = control.publish_terminal(generation);
    control.clear(generation);
    match outcome {
        Ok(RenderedStatement {
            rendered,
            diagnostics,
        }) => {
            if let Err(io_error) = write_rendered_table(out, &rendered) {
                out.write_line_err(&format!("error: failed to write result: {io_error}"));
                return Err(ExitCode::FAILURE);
            }
            report_success_diagnostics(&diagnostics, executable, source, out);
            Ok(RecoverableFailure::None)
        }
        Err(failure) => {
            source.announce_before_diagnostic(out);
            let recoverable = recoverable_failure_for(&failure);
            let diagnostic = StatementDiagnostic {
                failure,
                source: executable.to_string(),
                elapsed,
            };
            report_statement_diagnostic(&diagnostic, timing, out);
            Ok(recoverable)
        }
    }
}

/// The idle-path sibling of [`finalize_active_transaction_statement`] (Phase 6b Slice 4, sub-slice
/// 4i, Story 4a): store the just-spawned worker's `handle` in the caller-owned `slot`, join it,
/// clear its registry generation, and report exactly what it produced -- extracted out of
/// `dispatch_pending_statements`'s own idle (no-active-transaction) branch, which duplicated this
/// exact sequence inline, so [`:unwind`'s own dispatch](self) (sub-slice 4i, Story 4b) can reuse it
/// for a second worker-producing call site without a second "how do I finish a worker"
/// implementation. Pure code motion: every statement below is unchanged from the inline block it
/// replaces, in the same order, with the same messages.
///
/// Same `#[allow(clippy::too_many_arguments)]` rationale as `finalize_active_transaction_statement`
/// one function up: an existing dispatch seam this extraction has no mandate to reshape into a
/// context struct, so the threshold is raised here deliberately and locally rather than by
/// restructuring the call.
#[allow(clippy::too_many_arguments)]
fn finalize_idle_statement(
    slot: &mut embedded_backend::WorkerSlot,
    control: &statement_control::ControlRegistry,
    generation: statement_control::Generation,
    handle: std::thread::JoinHandle<embedded_backend::WorkerOutcome>,
    executable: &str,
    source: SourceContext<'_>,
    timing: grax_cli::TimingSelection,
    out: &mut dyn OutputSink,
) -> Result<RecoverableFailure, (ExitCode, RecoverableFailure)> {
    // Store in the caller-owned slot, then immediately take and join. The slot is always empty
    // here (serial dispatch, no previous handle escapes this call), so store never displaces an
    // existing handle. The take_and_join call is always Some: we just stored.
    slot.store(handle);
    // Bound before clearing so that every outcome -- including the panic branch below -- clears
    // exactly once, and so the clear precedes the fallible stdout write below: a write failure
    // that ends the shell cannot leave a stale registration.
    // (The worker resolved the cells before `join` returned; a table is formatted during the write.)
    let joined = slot.take_and_join().unwrap();
    control.clear(generation);
    match joined {
        Ok(embedded_backend::WorkerOutcome::Rendered(RenderedStatement {
            rendered,
            diagnostics,
        })) => {
            if let Err(io_error) = write_rendered_table(out, &rendered) {
                // The statement succeeded, so anything but a read has committed.
                let wrote = grax_query::parse_statement(executable)
                    .is_ok_and(|parsed| parsed.class() != grax_query::StatementClass::Read);
                let message = format!("failed to write result: {io_error}");
                return Err(if wrote {
                    out.write_line_err(&format!("error: {COMMITTED_NOT_SHOWN}: {message}"));
                    (
                        ExitCode::from(EXIT_COMMITTED_NOT_SHOWN),
                        RecoverableFailure::CommittedNotShown,
                    )
                } else {
                    out.write_line_err(&format!("error: {message}"));
                    (ExitCode::FAILURE, RecoverableFailure::Occurred)
                });
            }
            report_success_diagnostics(&diagnostics, executable, source, out);
            Ok(RecoverableFailure::None)
        }
        Ok(embedded_backend::WorkerOutcome::Failed(diagnostic)) => {
            source.announce_before_diagnostic(out);
            report_statement_diagnostic(&diagnostic, timing, out);
            Ok(recoverable_failure_for(&diagnostic.failure))
        }
        Ok(embedded_backend::WorkerOutcome::CancellationWon) => {
            // Cancel-first (AC5): the engine's result is suppressed. The user already knows they
            // pressed Ctrl-C; no additional diagnostic is printed. Still contributes to this run's
            // failure state (sub-slice 3d, Story 2, AC6).
            Ok(RecoverableFailure::Occurred)
        }
        Err(panic) => {
            source.announce_before_diagnostic(out);
            out.write_line_err(&format!(
                "error: execution worker panicked: {}",
                panic_message(panic)
            ));
            Err((ExitCode::FAILURE, RecoverableFailure::Occurred))
        }
    }
}

fn write_rendered_table(
    out: &mut dyn OutputSink,
    rendered: &dyn std::fmt::Display,
) -> std::io::Result<()> {
    out.write_result(rendered)
}

fn write_help(out: &mut dyn OutputSink) -> std::io::Result<()> {
    out.write_line_out(HELP_TEXT)
}

/// Shut down and join the scheduler, translating the result into the [`ExitCode`] value the shipped
/// binary's own `main` ultimately returns to the process (Phase 6 Slice 7, sub-slice 7a, Pass P2: this
/// function itself lives in the library and only computes that value -- it performs no process exit
/// directly). Shared by both explicit clean-exit paths (stream exhaustion and `:quit`) so they stay
/// behaviorally identical by construction rather than as two independently maintained copies.
///
/// Story 9 (AC7): before joining any remaining worker or the scheduler, marks the registry
/// `ShuttingDown` so that a concurrent SIGINT is a no-op rather than attempting to cancel a worker
/// whose outcome is already being consumed. Both joins are always attempted; neither is skipped if
/// the other fails. Phase 6 Slice 5, Story 16: the scheduler shutdown/join itself is
/// `backend.shutdown()`, called here -- and identically by this function's own sibling,
/// `shutdown_after_incomplete_input` -- only after both of the above (`#[cfg(test)]` fixture code
/// elsewhere in this file legitimately keeps calling `begin_shutdown`/`join` directly on its own
/// test-owned `Database`, unrelated to either call site). `attempt_switch` (Phase 6 Slice 5,
/// sub-slice 5d, Story 4) is this crate's one other production caller of `backend.shutdown()`, under
/// the *other* documented convention -- a serial target switch, never a process exit -- deliberately
/// without marking the registry or joining a worker first; see
/// [`backend::Backend::shutdown`]'s own doc comment for why both conventions are sound.
fn shutdown_and_exit(
    control: &statement_control::ControlRegistry,
    slot: &mut embedded_backend::WorkerSlot,
    backend: &dyn backend::Backend,
    out: &mut dyn OutputSink,
) -> ExitCode {
    backend.rollback_transaction();
    control.begin_shutdown();
    let mut success = true;
    if let Some(Err(panic)) = slot.take_and_join() {
        out.write_line_err(&format!(
            "error: execution worker panicked: {}",
            panic_message(panic)
        ));
        success = false;
    }
    match backend.shutdown() {
        Ok(()) => {}
        Err(error) => {
            out.write_line_err(&format!("error: failed to join scheduler: {error}"));
            success = false;
        }
    }
    if success {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}

/// Like [`shutdown_and_exit`], but for the case where the *input itself* is the reason for failure
/// (an incomplete statement at end of input), independent of whether the scheduler shutdown/join
/// itself succeeds. Always attempts the identical shutdown/join sequence and reports a worker-panic
/// join failure exactly as `shutdown_and_exit` would, but never returns success: an incomplete
/// statement at end of input is already a failure, and a successful scheduler join does not change
/// that.
fn shutdown_after_incomplete_input(
    control: &statement_control::ControlRegistry,
    slot: &mut embedded_backend::WorkerSlot,
    backend: &dyn backend::Backend,
    out: &mut dyn OutputSink,
) -> ExitCode {
    backend.rollback_transaction();
    control.begin_shutdown();
    if let Some(Err(panic)) = slot.take_and_join() {
        out.write_line_err(&format!(
            "error: execution worker panicked: {}",
            panic_message(panic)
        ));
    }
    if let Err(error) = backend.shutdown() {
        out.write_line_err(&format!("error: failed to join scheduler: {error}"));
    }
    ExitCode::FAILURE
}

#[cfg(test)]
mod tests {
    use super::{
        dispatch_line, embedded_backend, explain_or_profile_sugar_argument,
        finalize_active_transaction_statement, panic_message, parse_unwind_rows_argument,
        recoverable_failure_for, remote_partial_plan, run_switching_loop, shell_state,
        shutdown_after_incomplete_input, shutdown_and_exit, source_file, statement_control,
        statement_diagnostic_line, transaction_capability_diagnostic, FormatSelection, LeaveReason,
        LineOutcome, PreparedTarget, PresentationOptions, RecoverableFailure,
        RemoteMutationFailure, SourceContext, StatementDiagnostic, StatementFailure, TargetResult,
    };
    use super::{OutputSink, HELP_TEXT};
    use crate::backend::{Backend as _, BackendError, RenderedStatement, TestBackend};
    use grax_testkit::{
        OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget,
    };
    use std::process::ExitCode;

    /// A test [`OutputSink`] that records an **ordered event log** of `(channel, bytes)` instead of
    /// touching real stdio (Phase 6 Slice 7, sub-slice 7a, Story 1a). Every inline test below
    /// supplies one, so no test can silently depend on a hidden real-stdio default.
    ///
    /// Deliberately one ordered log rather than two independent buffers: with separate buffers a
    /// cross-channel reordering, an interleaving change, or a duplicated emission is unobservable,
    /// so a test written against them can check *which* channel got *what* but never the sequence.
    /// P1-4's ordering claim needs the sequence.
    /// Which channel an emission went to.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum Chan {
        Out,
        Err,
    }

    #[derive(Default)]
    struct CapturingOutput {
        events: Vec<(Chan, String)>,
    }

    impl CapturingOutput {
        /// Everything written to the result channel, concatenated in order.
        fn out(&self) -> String {
            self.channel(Chan::Out)
        }

        /// Everything written to the diagnostic channel, concatenated in order.
        fn err(&self) -> String {
            self.channel(Chan::Err)
        }

        fn channel(&self, want: Chan) -> String {
            self.events
                .iter()
                .filter(|(c, _)| *c == want)
                .map(|(_, t)| t.as_str())
                .collect()
        }

        /// The ordered `(channel, bytes)` sequence exactly as production emitted it.
        fn events(&self) -> &[(Chan, String)] {
            &self.events
        }
    }

    impl OutputSink for CapturingOutput {
        fn write_line_out(&mut self, text: &str) -> std::io::Result<()> {
            self.events.push((Chan::Out, format!("{text}\n")));
            Ok(())
        }

        fn write_line_err(&mut self, text: &str) {
            self.events.push((Chan::Err, format!("{text}\n")));
        }

        fn write_err_raw(&mut self, text: &str) {
            self.events.push((Chan::Err, text.to_string()));
        }
    }

    /// Blank every comment, string literal, and character literal in Rust source, **preserving byte
    /// length** so offsets into the result still index the original. Returns code-only text.
    ///
    /// Length preservation is what makes the boundary search below safe: the `#[cfg(test)]` marker is
    /// located in *sanitized* text, so a comment or string that merely mentions the marker cannot
    /// truncate the scan early.
    ///
    /// Handles, because a scan that misses any of these is defeatable rather than merely imprecise:
    /// line comments (`//`, `///`, `//!`), **nested** block comments, cooked strings with escapes,
    /// **raw** strings at any hash count (`r"..."`, `r#"..."#`, `br##"..."##`), and character
    /// literals — including `'"'`, which naively looks like the start of a string and would otherwise
    /// blank the live code that follows it. Lifetimes (`'a`) are left alone; a bare tick is inert.
    fn sanitize_rust(source: &str) -> String {
        let b = source.as_bytes();
        let mut kept: Vec<u8> = Vec::with_capacity(b.len());
        // Blank a byte, but keep newlines so line structure (and thus any line-based reasoning) holds.
        let blank =
            |kept: &mut Vec<u8>, byte: u8| kept.push(if byte == b'\n' { b'\n' } else { b' ' });
        let mut i = 0usize;
        while i < b.len() {
            // line comment
            if b[i] == b'/' && i + 1 < b.len() && b[i + 1] == b'/' {
                while i < b.len() && b[i] != b'\n' {
                    blank(&mut kept, b[i]);
                    i += 1;
                }
                continue;
            }
            // block comment, nested
            if b[i] == b'/' && i + 1 < b.len() && b[i + 1] == b'*' {
                let mut depth = 0usize;
                while i < b.len() {
                    if b[i] == b'/' && i + 1 < b.len() && b[i + 1] == b'*' {
                        depth += 1;
                        blank(&mut kept, b[i]);
                        blank(&mut kept, b[i + 1]);
                        i += 2;
                        continue;
                    }
                    if b[i] == b'*' && i + 1 < b.len() && b[i + 1] == b'/' {
                        depth -= 1;
                        blank(&mut kept, b[i]);
                        blank(&mut kept, b[i + 1]);
                        i += 2;
                        if depth == 0 {
                            break;
                        }
                        continue;
                    }
                    blank(&mut kept, b[i]);
                    i += 1;
                }
                continue;
            }
            // raw string: r"..." / r#"..."# / br##"..."## (any hash count)
            let raw_start = {
                let mut j = i;
                if j < b.len() && b[j] == b'b' {
                    j += 1;
                }
                if j < b.len() && b[j] == b'r' {
                    j += 1;
                    let hash_start = j;
                    while j < b.len() && b[j] == b'#' {
                        j += 1;
                    }
                    if j < b.len() && b[j] == b'"' {
                        Some((j + 1, j - hash_start))
                    } else {
                        None
                    }
                } else {
                    None
                }
            };
            if let Some((body_start, hashes)) = raw_start {
                for &byte in &b[i..body_start] {
                    blank(&mut kept, byte);
                }
                i = body_start;
                // scan for the closing quote followed by exactly `hashes` hashes
                loop {
                    if i >= b.len() {
                        break;
                    }
                    if b[i] == b'"' {
                        let mut n = 0usize;
                        while n < hashes && i + 1 + n < b.len() && b[i + 1 + n] == b'#' {
                            n += 1;
                        }
                        if n == hashes {
                            let close_end = (i + hashes + 1).min(b.len());
                            for &byte in &b[i..close_end] {
                                blank(&mut kept, byte);
                            }
                            i += hashes + 1;
                            break;
                        }
                    }
                    blank(&mut kept, b[i]);
                    i += 1;
                }
                continue;
            }
            // cooked string (optionally byte-prefixed)
            let str_start = if b[i] == b'"' {
                Some(i)
            } else if b[i] == b'b' && i + 1 < b.len() && b[i + 1] == b'"' {
                Some(i + 1)
            } else {
                None
            };
            if let Some(q) = str_start {
                for &byte in &b[i..=q] {
                    blank(&mut kept, byte);
                }
                i = q + 1;
                let mut escaped = false;
                while i < b.len() {
                    let c = b[i];
                    blank(&mut kept, c);
                    i += 1;
                    if escaped {
                        escaped = false;
                    } else if c == b'\\' {
                        escaped = true;
                    } else if c == b'"' {
                        break;
                    }
                }
                continue;
            }
            // character literal (optionally byte-prefixed); a lifetime is left as-is
            let char_start = if b[i] == b'\'' {
                Some(i)
            } else if b[i] == b'b' && i + 1 < b.len() && b[i + 1] == b'\'' {
                Some(i + 1)
            } else {
                None
            };
            if let Some(q) = char_start {
                // Decide char-literal vs lifetime: a char literal's body is one escape sequence or a
                // single non-quote character, then a closing tick.
                let after = q + 1;
                // Compute the literal's body length exactly rather than scanning for the next tick:
                // `'\''` holds an escaped tick, so a naive scan stops on the escape and leaves the
                // real terminator behind. Multibyte chars ('é') likewise need the UTF-8 length, not a
                // one-byte assumption.
                let closes_at = if after < b.len() && b[after] == b'\\' {
                    let mut k = after + 1;
                    if k < b.len() && b[k] == b'u' {
                        // \u{XXXX}: advance past the closing brace
                        const CLOSE_BRACE: u8 = 0x7D;
                        while k < b.len() && b[k] != CLOSE_BRACE {
                            k += 1;
                        }
                        k += 1;
                    } else if k < b.len() && b[k] == b'x' {
                        k += 3; // x + two hex digits
                    } else {
                        k += 1; // single-character escape: n, t, r, 0, \, ', "
                    }
                    (k < b.len() && b[k] == b'\'').then_some(k)
                } else if after < b.len() {
                    // Exactly one character, whose UTF-8 length is derivable from its lead byte.
                    let lead = b[after];
                    let ch_len = if lead < 0x80 {
                        1
                    } else if lead < 0xE0 {
                        2
                    } else if lead < 0xF0 {
                        3
                    } else {
                        4
                    };
                    let close = after + ch_len;
                    (close < b.len() && b[close] == b'\'').then_some(close)
                } else {
                    None
                };
                if let Some(close) = closes_at {
                    for &byte in &b[i..=close] {
                        blank(&mut kept, byte);
                    }
                    i = close + 1;
                    continue;
                }
                // lifetime: emit the tick and carry on
                kept.push(b[i]);
                i += 1;
                continue;
            }
            kept.push(b[i]);
            i += 1;
        }
        String::from_utf8(kept).expect("blanking preserves UTF-8 boundaries")
    }

    /// Brace-match a span starting at `from` (which must be at or before its opening brace) over
    /// **sanitized** text, returning the index just past its closing brace. Safe because sanitized
    /// text contains no braces inside literals or comments -- the exact hazard that makes the landed
    /// `tests/backend_boundary.rs` stripper fragile.
    fn span_end(sanitized: &str, from: usize) -> Option<usize> {
        const OPEN: u8 = 0x7B;
        const CLOSE: u8 = 0x7D;
        let b = sanitized.as_bytes();
        let open = from + b[from..].iter().position(|&c| c == OPEN)?;
        let mut depth = 0usize;
        for (offset, &c) in b[open..].iter().enumerate() {
            if c == OPEN {
                depth += 1;
            } else if c == CLOSE {
                depth -= 1;
                if depth == 0 {
                    return Some(open + offset + 1);
                }
            }
        }
        None
    }

    /// Find the end of the construct a `#[cfg(test)]` attribute at `attr_at` annotates, over
    /// **sanitized** text.
    ///
    /// Must parse the annotated construct's own boundary rather than brace-matching the next opening
    /// brace it can find: an attribute on a brace-*less* item, a struct field, or a statement
    /// (`#[cfg(test)] use crate::x;`) is followed by ordinary production code, and grabbing that
    /// code's block would blank live production code and hide a real violation. `remote_backend.rs`
    /// contains gated fields and statements of exactly that shape, so this is a live hazard, not a
    /// hypothetical one.
    ///
    /// Scans from just past the attribute's own `]`, tracking `()`/`[]` depth (of delimiters opened
    /// AFTER the attribute only), and ends at whichever comes first at zero depth: a `;` or `,`
    /// (brace-less item, field, or statement); an opening brace the annotated construct itself owns
    /// (brace-matched); or an unmatched CLOSING boundary that belongs to an *enclosing* construct, not
    /// to this one -- a paren, a bracket, a closing brace, a closure's second `|`, or a generic
    /// parameter list's `>`.
    ///
    /// **The governing principle, after six review rounds each finding one more shape of the same
    /// bug:** every unrecognized delimiter is treated as ending the gated construct, never as
    /// something to walk through assuming standard grammar. Consuming too LITTLE (stopping before the
    /// construct's own real end) only risks a spurious test failure on leftover fixture text; consuming
    /// too MUCH (walking into an enclosing scope) hides a real production violation, which is the one
    /// outcome this function must never produce. Every fix below is a case of that same principle, not
    /// a special case invented per instance:
    ///
    /// - a **tail expression** (a gated statement/expression with no trailing `;`, e.g.
    ///   `#[cfg(test)] eprintln!("x")` as a block's final expression) or a **comma-less final
    ///   field/variant** -- ends at the enclosing brace;
    /// - a **gated final function parameter** or **gated final array/tuple element** -- ends at the
    ///   enclosing paren or bracket;
    /// - a **gated closure parameter** (Rust permits outer attributes on closure parameters, e.g.
    ///   `|#[cfg(test)] fixture: u8| { .. }`) -- ends at the closure signature's own closing `|`;
    /// - a **gated final generic type/const/lifetime parameter** (`fn f<#[cfg(test)] T>() { .. }`) --
    ///   ends at the parameter list's own closing `>`. A non-final gated parameter
    ///   (`fn f<#[cfg(test)] T, U>`) already terminates correctly at its own `,`, above.
    ///
    /// **A bare `<` is never treated as a boundary, deliberately.** Every case above is a CLOSING
    /// delimiter, which this walk never opens itself -- so reaching one unmatched is unambiguous
    /// evidence of an enclosing scope. `<` is an OPENING character with no such guarantee: it is
    /// structurally ambiguous with the less-than comparison operator in ordinary expression code
    /// (`a < b`), and a generic parameter list's own opening `<` always precedes the attribute (it is
    /// part of the enclosing signature this walk starts after), never something this walk would need
    /// to recognize as its own. Treating `>` as a hard stop is checked empirically safe against this
    /// crate's actual `#[cfg(test)]` usage by the full confinement scan itself (a `>` inside a
    /// genuinely gated item's own return-type or field-type generic, before that item's real
    /// terminator, would only ever leave that leftover fixture text unblanked -- the safe direction --
    /// and no such shape exists in this crate's gated non-item constructs today).
    fn attributed_item_end(sanitized: &str, attr_at: usize) -> Option<usize> {
        const OPEN: u8 = 0x7B;
        const CLOSE: u8 = 0x7D;
        let b = sanitized.as_bytes();
        // Step past this attribute's own bracket group, then any further stacked attributes.
        let mut i = attr_at;
        loop {
            let open_bracket = i + b[i..].iter().position(|&c| c == b'[')?;
            let mut depth = 0usize;
            let mut k = open_bracket;
            let close_bracket = loop {
                if k >= b.len() {
                    return None;
                }
                if b[k] == b'[' {
                    depth += 1;
                } else if b[k] == b']' {
                    depth -= 1;
                    if depth == 0 {
                        break k;
                    }
                }
                k += 1;
            };
            i = close_bracket + 1;
            // Another stacked attribute directly after? Skip it too.
            let next = b[i..].iter().position(|&c| !c.is_ascii_whitespace())? + i;
            if b[next] == b'#' {
                i = next;
                continue;
            }
            i = next;
            break;
        }
        // Now walk the annotated construct to its own terminator. `paren`/`bracket` count ONLY
        // delimiters opened after the attribute -- so an unmatched closing paren, bracket, or brace at
        // zero depth unambiguously belongs to an ENCLOSING construct (this walk never opens one without
        // immediately brace/paren/bracket-matching it), and must end the gated construct rather than
        // being silently clamped to zero and stepped over.
        //
        // A bare `|` or `>` at zero depth is treated the same way, but CONSERVATIVELY rather than
        // unambiguously: unlike the three delimiters above, a `|` could be a closure's own OPENING pipe
        // (e.g. a gated item whose value is itself a closure literal), and a `>` could be part of a
        // `->` arrow rather than a generic list's close. Stopping on either is still always safe --
        // ending early only leaves fixture text unblanked (a possible spurious failure), never hides
        // live code -- so treating them as a boundary regardless of which case they actually are is the
        // correct conservative choice, not a claim that they are always a genuine enclosing close.
        let mut paren = 0usize;
        let mut bracket = 0usize;
        while i < b.len() {
            match b[i] {
                b'(' => paren += 1,
                // An unmatched `)` at zero depth closes an enclosing parameter/argument list, not
                // ours -- e.g. a gated final function parameter. End here, brace/paren left unconsumed.
                b')' if paren == 0 => return Some(i),
                b')' => paren -= 1,
                b'[' => bracket += 1,
                // Symmetric with `)`: an unmatched `]` closes an enclosing array/slice/index, e.g. a
                // gated final array or tuple-struct-index element.
                b']' if bracket == 0 => return Some(i),
                b']' => bracket -= 1,
                // Conservatively treated as an enclosing closure signature's own pipe (its parameter
                // list can carry an attribute on the last parameter); see the walk-level comment above
                // for why this is a safe stop even though a `|` here could instead be an opening pipe
                // of a closure literal the gated construct's own value contains.
                b'|' if paren == 0 && bracket == 0 => return Some(i),
                // Conservatively treated as an enclosing generic-parameter list's own close (Rust
                // permits an outer attribute on a generic type/const/lifetime parameter, e.g.
                // `fn f<#[cfg(test)] T>() { .. }`); see the walk-level comment above for why this is a
                // safe stop even though a `>` here could instead be part of a `->` arrow. A NON-final
                // gated parameter (`fn f<#[cfg(test)] T, U>`) already terminates correctly at its own
                // `,`, above -- this arm is only reached for the list's last parameter.
                b'>' if paren == 0 && bracket == 0 => return Some(i),
                b';' | b',' if paren == 0 && bracket == 0 => return Some(i + 1),
                OPEN if paren == 0 && bracket == 0 => {
                    let mut depth = 0usize;
                    for (offset, &c) in b[i..].iter().enumerate() {
                        if c == OPEN {
                            depth += 1;
                        } else if c == CLOSE {
                            depth -= 1;
                            if depth == 0 {
                                return Some(i + offset + 1);
                            }
                        }
                    }
                    return None;
                }
                // A closing brace reached before any terminator of our own, at top level, cannot be
                // ours -- we never open one without immediately brace-matching and returning above.
                // It closes the scope the gated construct lives inside (a tail expression's enclosing
                // block, or a comma-less final field/variant's enclosing struct/enum). The construct
                // ends right here, and this brace itself is left for the enclosing scan to see.
                CLOSE if paren == 0 && bracket == 0 => return Some(i),
                _ => {}
            }
            i += 1;
        }
        None
    }

    /// Blank every `#[cfg(test)]`-gated construct in sanitized text, preserving length. Test fixtures
    /// legitimately print, so they must not be scanned; production code after a gated construct must
    /// still be scanned, which is why each is excised individually rather than truncating at the first.
    fn blank_cfg_test_spans(sanitized: &str) -> String {
        let mut work = sanitized.to_string();
        let marker = "#[cfg(test)]";
        let mut search_from = 0usize;
        while let Some(rel) = work[search_from..].find(marker) {
            let at = search_from + rel;
            match attributed_item_end(&work, at) {
                Some(end) => {
                    let blanked: String = work[at..end]
                        .chars()
                        .map(|c| if c == '\n' { '\n' } else { ' ' })
                        .collect();
                    work.replace_range(at..end, &blanked);
                    search_from = end;
                }
                None => search_from = at + marker.len(),
            }
        }
        work
    }

    /// Phase 6 Slice 7, sub-slice 7a, Story 1a (P1-1/P1-2): **no** production code in this crate,
    /// outside [`ProcessOutput`], may write output directly.
    ///
    /// `ProcessOutput` is the single seam 7b replaces with a capturing sink, so a stray direct print
    /// would be invisible to an in-process caller and would silently escape the observation boundary
    /// the rest of 7a is built on. Hence a structural check rather than review vigilance.
    ///
    /// Covers **every** `src/*.rs` at runtime rather than a hand-listed set, so a newly added or
    /// relocated module cannot evade the rule by not being enumerated -- the failure mode that left
    /// `remote_backend.rs` uncovered by the landed facade trip-wire for several slices.
    ///
    /// Matching is done on whitespace-stripped sanitized code, so trivia-separated spellings
    /// (`eprintln !(`, `std :: io :: stdout ()`, `eprintln/*x*/!(`) cannot evade it.
    #[test]
    fn production_code_never_writes_output_outside_the_process_adapter() {
        const FORBIDDEN: [&str; 3] = ["eprintln!(", "eprint!(", "std::io::stdout()"];
        let src_dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");

        // Recursive: a nested module (`src/foo/mod.rs`) must not be able to evade the rule simply by
        // not being an immediate child of `src/`.
        let mut entries: Vec<std::path::PathBuf> = Vec::new();
        let mut stack = vec![src_dir.clone()];
        while let Some(dir) = stack.pop() {
            for entry in std::fs::read_dir(&dir).expect("grax-cli/src must be readable") {
                let entry = entry.expect("a readable dir entry");
                let path = entry.path();
                // `Path::is_dir()` follows symlinks, so a symlinked directory cycle could recurse
                // forever; `file_type()` (not `is_dir()`) reports the entry itself, never a target.
                let is_real_dir = entry.file_type().map(|t| t.is_dir()).unwrap_or(false);
                if is_real_dir {
                    stack.push(path);
                } else if path.extension().is_some_and(|x| x == "rs") {
                    entries.push(path);
                }
            }
        }
        entries.sort();

        // Semantic non-vacuity probes rather than a magic count that rots as the crate grows: the
        // two crate roots must both be present, and the set must be non-empty.
        assert!(!entries.is_empty(), "no source file was discovered");
        for required in ["main.rs", "lib.rs"] {
            assert!(
                entries
                    .iter()
                    .any(|p| p.file_name().is_some_and(|n| n == required)),
                "discovery missed {required}, so this check would not cover the crate roots"
            );
        }
        let mut adapters_excised = 0usize;
        let mut scanned_files = 0usize;

        for path in &entries {
            let source = std::fs::read_to_string(path).expect("a readable source file");
            let sanitized = blank_cfg_test_spans(&sanitize_rust(&source));

            // Excise the one confined adapter, by its header, over sanitized text.
            let production = match sanitized.find("impl OutputSink for ProcessOutput") {
                Some(at) => {
                    let end = span_end(&sanitized, at).expect("the adapter must have a block");
                    adapters_excised += 1;
                    let mut trimmed = sanitized[..at].to_string();
                    trimmed.push_str(&sanitized[end..]);
                    trimmed
                }
                None => sanitized,
            };

            let squeezed: String = production.chars().filter(|c| !c.is_whitespace()).collect();
            for forbidden in FORBIDDEN {
                assert!(
                    !squeezed.contains(forbidden),
                    "{}: production code outside `impl OutputSink for ProcessOutput` uses {forbidden}; \
                     route it through the supplied OutputSink so an in-process caller can observe it",
                    path.display()
                );
            }
            scanned_files += 1;
        }
        assert_eq!(
            scanned_files,
            entries.len(),
            "every discovered file must actually be scanned"
        );
        assert_eq!(
            adapters_excised, 1,
            "exactly one ProcessOutput adapter must exist and be excised -- zero would mean the \
             excision silently matched nothing, more than one would mean the confinement is split"
        );
    }

    /// Adversarial probes for the scanner above. Without these, a sanitizer bug would make the check
    /// silently vacuous rather than failing -- the outcome that matters most for a confinement rule.
    #[test]
    fn the_output_confinement_scanner_cannot_be_fooled() {
        // (a) Live code in each forbidden spelling IS detected, including trivia-separated forms.
        for live in [
            "fn f() { eprintln!(\"x\"); }",
            "fn f() { eprintln !(\"x\"); }",
            "fn f() { eprint!(\"x\"); }",
            "fn f() { let s = std::io::stdout(); }",
            "fn f() { let s = std :: io :: stdout (); }",
        ] {
            let squeezed: String = sanitize_rust(live)
                .chars()
                .filter(|c| !c.is_whitespace())
                .collect();
            assert!(
                ["eprintln!(", "eprint!(", "std::io::stdout()"]
                    .iter()
                    .any(|f| squeezed.contains(f)),
                "live code must be detected, missed: {live:?}"
            );
        }

        // (b) Mentions in comments and literals are ignored -- each of these once defeated or
        //     could have defeated the scanner.
        let inert = [
            "/// eprintln!(\"doc\")",                    // doc comment
            "// eprintln!(\"line\")",                    // line comment
            "/* eprintln!(\"block\") */",                // block comment
            "/* outer /* nested eprintln!(\"x\") */ */", // NESTED block comment
            "fn f() { let s = \"eprintln!(\"; }",        // cooked string, unbalanced paren
            "fn f() { let s = r\"eprintln!(\"; }",       // raw string
            "fn f() { let s = r#\"eprintln!(\"#; }",     // raw string with hashes
            "fn f() { let q = '\"'; }",                  // char literal holding a quote
        ];
        for case in inert {
            let squeezed: String = sanitize_rust(case)
                .chars()
                .filter(|c| !c.is_whitespace())
                .collect();
            for forbidden in ["eprintln!(", "eprint!(", "std::io::stdout()"] {
                assert!(
                    !squeezed.contains(forbidden),
                    "a mention inside a comment/literal must be ignored, tripped on {case:?}"
                );
            }
        }

        // (c) The `'"'` char-literal attack specifically: a naive scrubber treats the tick-quote as
        //     opening a string and blanks the LIVE code that follows, hiding a real violation.
        let attack = "fn f() { let q = '\"'; eprintln!(\"hidden\"); }";
        let squeezed: String = sanitize_rust(attack)
            .chars()
            .filter(|c| !c.is_whitespace())
            .collect();
        assert!(
            squeezed.contains("eprintln!("),
            "a char literal containing a quote must not hide the live code after it"
        );

        // (d) A comment or string mentioning the test-module marker must not truncate the scan.
        let marker_bait = "// #[cfg(test)] mod tests {}\nfn f() { eprintln!(\"live\"); }";
        let squeezed: String = blank_cfg_test_spans(&sanitize_rust(marker_bait))
            .chars()
            .filter(|c| !c.is_whitespace())
            .collect();
        assert!(
            squeezed.contains("eprintln!("),
            "a commented-out cfg(test) marker must not blank the live code after it"
        );

        // (e) Real cfg(test) fixture code IS excluded, so fixtures may legitimately print.
        let fixture = "#[cfg(test)]\nmod t {\n    fn f() { eprintln!(\"fixture\"); }\n}\n";
        let squeezed: String = blank_cfg_test_spans(&sanitize_rust(fixture))
            .chars()
            .filter(|c| !c.is_whitespace())
            .collect();
        assert!(
            !squeezed.contains("eprintln!("),
            "cfg(test) fixture code must be excluded from the production scan"
        );

        // (f) A gated *brace-less* construct must not swallow the live production code that follows
        //     it. An earlier version brace-matched the first opening brace after the attribute, so a
        //     `use`/field/statement blanked the next function and hid a real violation.
        //     `remote_backend.rs` contains gated fields and statements of exactly this shape.
        for bait in [
            // gated `use`, then live code
            "#[cfg(test)]\nuse crate::x;\nfn leak() { eprintln!(\"live\"); }\n",
            // gated struct field, then live code
            "struct S {\n    #[cfg(test)]\n    probe: u8,\n}\nfn leak() { eprintln!(\"live\"); }\n",
            // gated statement inside a function, then a live sibling function
            "fn a() {\n    #[cfg(test)]\n    let p = 1;\n}\nfn leak() { eprintln!(\"live\"); }\n",
            // gated const, then live code
            "#[cfg(test)]\nconst K: u8 = 1;\nfn leak() { eprintln!(\"live\"); }\n",
        ] {
            let squeezed: String = blank_cfg_test_spans(&sanitize_rust(bait))
                .chars()
                .filter(|c| !c.is_whitespace())
                .collect();
            assert!(
                squeezed.contains("eprintln!("),
                "a gated brace-less construct must not blank the live code after it, lost it in {bait:?}"
            );
        }

        // (g) Multiple gated items in one file are each excised, and production code between and
        //     after them is still scanned.
        let interleaved = "#[cfg(test)]\nmod a { fn f() { eprintln!(\"fixture\"); } }\nfn live1() { eprintln!(\"one\"); }\n#[cfg(test)]\nmod b { fn g() { eprintln!(\"fixture\"); } }\nfn live2() { eprintln!(\"two\"); }\n";
        let blanked = blank_cfg_test_spans(&sanitize_rust(interleaved));
        assert_eq!(
            blanked.matches("eprintln!").count(),
            2,
            "exactly the two live sites must survive, got: {blanked:?}"
        );

        // (h) The escaped-tick char literal is fully consumed, leaving no stray terminator behind.
        let escaped_tick = "fn f() { let t = '\\''; eprintln!(\"after\"); }";
        let squeezed: String = sanitize_rust(escaped_tick)
            .chars()
            .filter(|c| !c.is_whitespace())
            .collect();
        assert!(
            squeezed.contains("eprintln!("),
            "an escaped-tick char literal must not hide the code after it"
        );

        // (i) A gated **tail expression** (no trailing `;`) inside an enclosing block: the block's
        //     own closing brace does not belong to the gated construct and must not be consumed by
        //     it, or the live sibling function after it would be blanked too (round-3 review finding).
        let tail_expr =
            "fn fixture() {\n    #[cfg(test)]\n    eprintln!(\"fixture\")\n}\nfn leak() { eprintln!(\"live\"); }\n";
        let blanked = blank_cfg_test_spans(&sanitize_rust(tail_expr));
        assert_eq!(
            blanked.matches("eprintln!").count(),
            1,
            "the gated tail expression's own eprintln! must be blanked, leaving exactly the live \
             sibling's, in: {blanked:?}"
        );
        assert!(
            blanked.contains("leak"),
            "the live sibling function must survive intact, in: {blanked:?}"
        );

        // (j) A gated **comma-less final field/variant**: the struct's own closing brace does not
        //     belong to the gated field and must not be consumed by it.
        let comma_less_final_field = "struct S {\n    x: u8,\n    #[cfg(test)]\n    y: u8\n}\nfn leak() { eprintln!(\"live\"); }\n";
        let squeezed: String = blank_cfg_test_spans(&sanitize_rust(comma_less_final_field))
            .chars()
            .filter(|c| !c.is_whitespace())
            .collect();
        assert!(
            squeezed.contains("eprintln!("),
            "a gated comma-less final field must not consume the enclosing struct's closing brace \
             and hide the live code after it, in: {squeezed:?}"
        );

        // (k) A gated **final function parameter**: the parameter list's own closing paren does not
        //     belong to the gated parameter and must not be consumed by it (round-4 review finding --
        //     the same class of bug as (i)/(j), but for a paren instead of a brace).
        let gated_final_param =
            "fn leak(\n    #[cfg(test)]\n    fixture: u8\n) {\n    eprintln!(\"live\");\n}\n";
        let squeezed: String = blank_cfg_test_spans(&sanitize_rust(gated_final_param))
            .chars()
            .filter(|c| !c.is_whitespace())
            .collect();
        assert!(
            squeezed.contains("eprintln!("),
            "a gated final function parameter must not consume the enclosing parameter list's \
             closing paren, hiding the live function body after it, in: {squeezed:?}"
        );

        // (l) A gated **final array/tuple element**: the surrounding `]` does not belong to the gated
        //     element and must not be consumed by it (the same class of bug as (i)/(j)/(k), for `]`).
        let gated_final_array_element =
            "const XS: [u8; 2] = [\n    1,\n    #[cfg(test)]\n    2\n];\nfn leak() { eprintln!(\"live\"); }\n";
        let squeezed: String = blank_cfg_test_spans(&sanitize_rust(gated_final_array_element))
            .chars()
            .filter(|c| !c.is_whitespace())
            .collect();
        assert!(
            squeezed.contains("eprintln!("),
            "a gated final array element must not consume the enclosing array's closing bracket, \
             hiding the live code after it, in: {squeezed:?}"
        );

        // (m) A gated **closure parameter**: Rust permits an outer attribute on a closure parameter,
        //     and the closure body that follows is ordinary production code -- it must not be
        //     consumed by the gated parameter (round-5 review finding, symmetric with (k) but for the
        //     closure signature's own closing pipe rather than a function parameter list's paren).
        let gated_closure_param =
            "let f = |\n    #[cfg(test)]\n    fixture: u8\n| {\n    eprintln!(\"live\");\n};\n";
        let squeezed: String = blank_cfg_test_spans(&sanitize_rust(gated_closure_param))
            .chars()
            .filter(|c| !c.is_whitespace())
            .collect();
        assert!(
            squeezed.contains("eprintln!("),
            "a gated closure parameter must not consume the closure body that follows it, in: \
             {squeezed:?}"
        );

        // (n) A gated **final generic type parameter**: Rust permits an outer attribute on a generic
        //     parameter, and the function body that follows is ordinary production code -- it must
        //     not be consumed by the gated parameter (round-6 review finding, symmetric with (k)/(m)
        //     but for the generic parameter list's own closing `>`).
        let gated_generic_param =
            "fn leak<\n    #[cfg(test)]\n    T\n>() {\n    eprintln!(\"live\");\n}\n";
        let squeezed: String = blank_cfg_test_spans(&sanitize_rust(gated_generic_param))
            .chars()
            .filter(|c| !c.is_whitespace())
            .collect();
        assert!(
            squeezed.contains("eprintln!("),
            "a gated final generic parameter must not consume the function body that follows it, \
             in: {squeezed:?}"
        );

        // (o) A gated generic parameter that is NOT the list's last member must still terminate at
        //     its own comma, not the enclosing `>` -- proving the comma-handling above and the new
        //     `>` handling compose correctly rather than the latter masking a regression in the former.
        let gated_nonfinal_generic_param =
            "fn leak<\n    #[cfg(test)]\n    T,\n    U\n>() {\n    eprintln!(\"live\");\n}\n";
        let squeezed: String = blank_cfg_test_spans(&sanitize_rust(gated_nonfinal_generic_param))
            .chars()
            .filter(|c| !c.is_whitespace())
            .collect();
        assert!(
            squeezed.contains("eprintln!(") && squeezed.contains('U'),
            "a non-final gated generic parameter must terminate at its own comma, leaving the \
             following parameter and the function body live, in: {squeezed:?}"
        );
    }

    /// Phase 6 Slice 7, sub-slice 7a, Story 1a (P1-4): result text and diagnostics keep their own
    /// channels **and their relative order**.
    ///
    /// Driven through one `:source` dispatch whose script emits on **both** channels in a known
    /// sequence -- `:help` (a result), then a bad meta-command (a diagnostic).
    /// One dispatch is what makes the ordering claim meaningful: two separate dispatches could not
    /// detect a cross-channel reordering, since each would only ever touch a single channel.
    #[test]
    fn result_and_diagnostic_text_keep_their_channels_and_relative_order() {
        let dir = std::env::temp_dir().join(format!(
            "grax-cli-7a-p1-order-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let script = dir.join("both-channels.grax");
        std::fs::write(&script, ":help\n:nope\n").unwrap();

        let mut captured_out = CapturingOutput::default();
        let control = statement_control::ControlRegistry::new();
        let backend = TestBackend::new();
        let mut state = shell_state::PersistentShellState::new();
        let tap = discard_tap();
        let mut session =
            shell_state::ShellSession::new(&control, &backend, &mut state, &mut captured_out, &tap);

        let outcome = dispatch_line(
            &mut session,
            SourceContext::TOP_LEVEL,
            &format!(":source {}", script.to_str().unwrap()),
            |_| {},
        );
        assert!(matches!(outcome, LineOutcome::Continue(_)));

        // The exact ordered sequence -- asserting the whole sequence, not `contains`, is what pins
        // ordering rather than mere routing.
        // Three emissions from a single dispatch: the help result first, then the unknown-command
        // diagnostic and the line saying the script stopped there. (The `:source` announcement belongs to the
        // *statement* diagnostic path, not the meta-command path, so it is correctly absent here.)
        let events = captured_out.events();
        assert_eq!(
            events.len(),
            3,
            "expected help + two diagnostics from one :source dispatch, got {events:?}"
        );
        assert_eq!(events[0].0, Chan::Out, "help must use the result channel");
        assert_eq!(
            events[0].1,
            format!("{HELP_TEXT}\n"),
            "help bytes must be the help text plus exactly one newline"
        );
        assert_eq!(
            events[1].0,
            Chan::Err,
            "the diagnostic must use the diagnostic channel"
        );
        assert_eq!(
            events[1].1, "error: unknown command \":nope\"\n",
            "diagnostic bytes must be unchanged, including its single trailing newline"
        );

        // The per-channel views stay consistent with the ordered log.
        assert_eq!(captured_out.out(), format!("{HELP_TEXT}\n"));
        assert_eq!(events[2].0, Chan::Err);
        assert!(captured_out.err().contains("stopped at an unknown command"));
        assert!(!captured_out.out().contains("unknown command"));
        assert!(!captured_out.err().contains(":help - show this help"));

        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Phase 6 Slice 6, sub-slice 6c, Pass P7 (holistic-closeout gap): direct unit coverage of the
    /// helper `run_command`'s own single-statement probe now relies on to distinguish `:explain`/
    /// `:profile`'s own lexable-query argument from every other meta-command's opaque one.
    #[test]
    fn explain_or_profile_sugar_argument_extracts_only_the_query_text() {
        assert_eq!(
            explain_or_profile_sugar_argument(":explain RETURN 1;"),
            Some("RETURN 1;")
        );
        assert_eq!(explain_or_profile_sugar_argument(":explain"), Some(""));
        assert_eq!(
            explain_or_profile_sugar_argument(":profile CREATE (n) RETURN n;"),
            Some("CREATE (n) RETURN n;")
        );
        assert_eq!(explain_or_profile_sugar_argument(":profile"), Some(""));

        // Every other command in the complete 17-command inventory (all 15 besides `:explain`/
        // `:profile` themselves) must return `None` -- round-1 review finding: the original list
        // named only 5 of the 15, leaving the "every other meta-command" claim unproven for the
        // remaining 10.
        for other in [
            "RETURN 1;",
            ":help",
            ":quit",
            ":open /tmp/some/db.graxdb",
            ":connect http://localhost:8080",
            ":schema",
            ":indexes",
            ":index-job 0",
            ":create-index Person name",
            ":drop-index Person name",
            ":format table",
            ":timing on",
            ":begin",
            ":commit",
            ":rollback",
            ":source /tmp/some/path",
        ] {
            assert_eq!(
                explain_or_profile_sugar_argument(other),
                None,
                "expected {other:?} to extract no sugar query argument"
            );
        }
    }

    /// Phase 6 Slice 5, sub-slice 5c, Story 6 (AC10, round-1 review finding): a `TestBackend` drives
    /// EVERY `StatementFailure` branch -- the three pre-existing variants (`Execution`, `Rendering`,
    /// `Remote`) and all four new ones -- through the real, unmodified `dispatch_line` production
    /// path, proving each one is a genuine `Failed` outcome the shell folds into a recoverable
    /// failure. For each, `statement_diagnostic_line` (the exact function
    /// `report_statement_diagnostic` calls, not a narrower proxy) is called on the SAME diagnostic
    /// value to assert the exact real printed text -- round 1 found the previous version of this
    /// test only exercised `diagnostic_message` directly, which cannot represent `Execution`'s own
    /// source-aware rendering at all and omitted `Execution`/`Rendering`/`Remote` from coverage
    /// entirely.
    #[test]
    fn dispatch_line_drives_every_statement_failure_branch_through_the_real_reporter() {
        let mut captured_out = CapturingOutput::default();
        // `grax::Error` is not `Clone`, so the fixed, deterministic `StorageError::Cancelled` value
        // is constructed twice (once for the `StatementFailure`, once inside the assertion closure)
        // rather than shared -- both constructions are identical by construction.
        let server_failure = grax_wire::ConsumerFailure {
            code: grax_wire::WireErrorCode::Busy,
            message: grax_core::ErrorCode::from(grax_wire::WireErrorCode::Busy)
                .public_message()
                .to_string(),
            partial_plan: None,
        };
        // Phase 6 Slice 6b, Story 9 (AC7): a one-node, uniformly-profiled fixture -- the shape a real
        // partial `PROFILE` plan has (ADR-064's `ProfileOutcome::Partial`: fewer nodes than a
        // completed run, but every present node still fully profiled, never a mix).
        let partial_plan = grax_wire::WirePlanDocument {
            segments: vec![grax_wire::WirePlanNode {
                id: 0,
                name: "NodeScan".to_string(),
                args: Vec::new(),
                children: Vec::new(),
                profile: Some(grax_wire::WirePlanProfile {
                    rows: 1,
                    work: 1,
                    time_coarse: "1".to_string(),
                }),
            }],
        };
        let server_failure_with_plan = grax_wire::ConsumerFailure {
            partial_plan: Some(partial_plan.clone()),
            ..server_failure.clone()
        };

        type LineAssertion = Box<dyn Fn(&str)>;
        let cases: Vec<(&str, StatementFailure, RecoverableFailure, LineAssertion)> = vec![
            (
                "Execution",
                StatementFailure::Execution(grax::Error::Storage(
                    grax_storage::StorageError::Cancelled,
                )),
                RecoverableFailure::Occurred,
                Box::new(|line: &str| {
                    let expected = grax_cli::render_execution_diagnostic(
                        &grax::Error::Storage(grax_storage::StorageError::Cancelled),
                        "RETURN 1",
                    );
                    assert_eq!(line, expected);
                }),
            ),
            (
                "Execution(Corrupt)",
                StatementFailure::Execution(grax::Error::Storage(
                    grax_storage::StorageError::Corrupt(
                        "engine-reported corruption at commit".to_string(),
                    ),
                )),
                RecoverableFailure::Occurred,
                Box::new(|line: &str| {
                    assert_eq!(line, "error: statement failed: corrupt record for engine-reported corruption at commit");
                    assert_eq!(
                        line,
                        grax_cli::render_execution_diagnostic(
                            &grax::Error::Storage(grax_storage::StorageError::Corrupt(
                                "engine-reported corruption at commit".to_string(),
                            )),
                            "RETURN 1",
                        )
                    );
                    assert_eq!(
                        grax::Error::Storage(grax_storage::StorageError::Corrupt(
                            "engine-reported corruption at commit".to_string(),
                        ))
                        .code()
                        .public_message(),
                        "The database contains invalid or corrupted data."
                    );
                    for marker in ["IO error", "Corruption:", "Resource busy", "/"] {
                        assert!(!line.contains(marker), "`{line}` leaks `{marker}`");
                    }
                }),
            ),
            (
                "Execution(NoSpace)",
                StatementFailure::Execution(grax::Error::Storage(
                    grax_storage::StorageError::NoSpace,
                )),
                RecoverableFailure::Occurred,
                Box::new(|line: &str| {
                    assert_eq!(
                        line,
                        "error: statement failed: the storage device has no space left"
                    );
                    assert_eq!(
                        line,
                        grax_cli::render_execution_diagnostic(
                            &grax::Error::Storage(grax_storage::StorageError::NoSpace),
                            "RETURN 1",
                        )
                    );
                    assert_eq!(
                        grax::Error::Storage(grax_storage::StorageError::NoSpace)
                            .code()
                            .public_message(),
                        "The storage operation failed."
                    );
                    for marker in ["IO error", "Corruption:", "Resource busy", "/"] {
                        assert!(!line.contains(marker), "`{line}` leaks `{marker}`");
                    }
                }),
            ),
            (
                "Execution(WriteStopped)",
                StatementFailure::Execution(grax::Error::Storage(
                    grax_storage::StorageError::WriteStopped,
                )),
                RecoverableFailure::Occurred,
                Box::new(|line: &str| {
                    assert_eq!(line, "error: statement failed: the storage engine is refusing writes because of a background error");
                    assert_eq!(
                        line,
                        grax_cli::render_execution_diagnostic(
                            &grax::Error::Storage(grax_storage::StorageError::WriteStopped),
                            "RETURN 1",
                        )
                    );
                    assert_eq!(
                        grax::Error::Storage(grax_storage::StorageError::WriteStopped)
                            .code()
                            .public_message(),
                        "The storage operation failed."
                    );
                    for marker in ["IO error", "Corruption:", "Resource busy", "/"] {
                        assert!(!line.contains(marker), "`{line}` leaks `{marker}`");
                    }
                }),
            ),
            (
                "Rendering",
                StatementFailure::Rendering(grax_cli::RenderError::Storage(
                    grax_storage::StorageError::Cancelled,
                )),
                RecoverableFailure::Occurred,
                Box::new(|line: &str| {
                    // `RenderError::Storage` is `#[error(transparent)]`, so its `Display` is the
                    // real, unmodified `StorageError::Cancelled` `Display` production uses.
                    let expected = format!(
                        "error: failed to render result: {}",
                        grax_cli::RenderError::Storage(grax_storage::StorageError::Cancelled)
                    );
                    assert_eq!(line, expected);
                }),
            ),
            (
                "Remote",
                StatementFailure::Remote("connection refused".to_string()),
                RecoverableFailure::Occurred,
                Box::new(|line: &str| {
                    assert_eq!(line, "error: connection refused");
                }),
            ),
            (
                "RemoteMutation(DefinitelyNotApplied)",
                StatementFailure::RemoteMutation(RemoteMutationFailure::DefinitelyNotApplied(
                    "failed to connect".to_string(),
                )),
                RecoverableFailure::Occurred,
                Box::new(|line: &str| {
                    assert_eq!(line, "error: failed to connect (definitively not applied)");
                }),
            ),
            (
                "RemoteMutation(DefinitiveServer)",
                StatementFailure::RemoteMutation(RemoteMutationFailure::DefinitiveServer(
                    server_failure.clone(),
                    std::time::Duration::ZERO,
                )),
                RecoverableFailure::Occurred,
                Box::new(move |line: &str| {
                    // Built from `server_failure`'s own real fields (the same `message`/`code`
                    // `diagnostic_message` formats), not a hand-approximated string.
                    let expected = format!(
                        "error: {} ({:?})",
                        server_failure.message, server_failure.code
                    );
                    assert_eq!(line, expected);
                }),
            ),
            (
                "RemoteMutation(DefinitiveServer) with a partial plan",
                StatementFailure::RemoteMutation(RemoteMutationFailure::DefinitiveServer(
                    server_failure_with_plan.clone(),
                    std::time::Duration::ZERO,
                )),
                // Phase 6 Slice 6b, Story 9 (AC7): a partial plan changes what renders, never the
                // write's own already-definitive certainty -- still `Occurred`, matching the
                // `partial_plan: None` case just above.
                RecoverableFailure::Occurred,
                {
                    let partial_plan = partial_plan.clone();
                    let server_failure_with_plan = server_failure_with_plan.clone();
                    Box::new(move |line: &str| {
                        let expected = format!(
                            "{}\nerror: {} ({:?})",
                            grax_cli::render_plan_table(&partial_plan),
                            server_failure_with_plan.message,
                            server_failure_with_plan.code
                        );
                        assert_eq!(line, expected);
                    })
                },
            ),
            (
                "RemotePartialProfile",
                StatementFailure::RemotePartialProfile {
                    message: "request failed: Busy".to_string(),
                    partial_plan: partial_plan.clone(),
                    elapsed: std::time::Duration::ZERO,
                },
                // Phase 6 Slice 6b, Story 9 (AC7): a read-path remote failure, same certainty as
                // plain `Remote` -- a read has nothing to have applied, partial plan or not.
                RecoverableFailure::Occurred,
                {
                    let partial_plan = partial_plan.clone();
                    Box::new(move |line: &str| {
                        let expected = format!(
                            "{}\nerror: request failed: Busy",
                            grax_cli::render_plan_table(&partial_plan)
                        );
                        assert_eq!(line, expected);
                    })
                },
            ),
            (
                "RemoteMutation(CommittedNotShown)",
                StatementFailure::RemoteMutation(RemoteMutationFailure::CommittedNotShown(
                    "too large".to_string(),
                )),
                RecoverableFailure::CommittedNotShown,
                Box::new(|line: &str| {
                    assert_eq!(
                        line,
                        "error: the change was committed, but its result could not be shown: too \
                         large"
                    );
                }),
            ),
            (
                "RemoteMutation(ProtocolOrConsumer)",
                StatementFailure::RemoteMutation(RemoteMutationFailure::ProtocolOrConsumer(
                    "malformed envelope".to_string(),
                )),
                // Sub-slice 5e holistic review: a dispatched write whose response could not be
                // interpreted leaves the commit status unknown, so this contributes OutcomeUnknown
                // (exit 2), not Occurred (exit 1), and the rendered line says so.
                RecoverableFailure::OutcomeUnknown,
                Box::new(|line: &str| {
                    assert_eq!(
                        line,
                        "error: malformed envelope (the client cannot know whether the mutation \
                         committed)"
                    );
                }),
            ),
            (
                "OutcomeUnknown",
                StatementFailure::OutcomeUnknown,
                // Phase 6 Slice 5, sub-slice 5c, Story 16 (AC6): one of the two variants that
                // contribute `RecoverableFailure::OutcomeUnknown` rather than `Occurred` -- the other
                // is `RemoteMutation(ProtocolOrConsumer(..))`, asserted above.
                RecoverableFailure::OutcomeUnknown,
                Box::new(|line: &str| {
                    assert_eq!(
                        line,
                        "error: OutcomeUnknown: the client cannot know whether the mutation \
                         committed"
                    );
                }),
            ),
        ];

        for (label, failure, expected_recoverable, assert_line) in cases {
            let diagnostic = StatementDiagnostic {
                failure,
                source: "RETURN 1".to_string(),
                // Timing off: this test's own scope is exhaustive failure-branch classification and
                // rendering, not the Story 4 summary line, which has its own dedicated tests.
                elapsed: std::time::Duration::ZERO,
            };
            let line = statement_diagnostic_line(&diagnostic, grax_cli::TimingSelection::Off);
            assert_line(&line);

            let backend = TestBackend::new();
            backend.set_idle_outcome(embedded_backend::WorkerOutcome::Failed(diagnostic));
            let control = statement_control::ControlRegistry::new();
            let mut state = shell_state::PersistentShellState::new();
            let tap = discard_tap();
            let mut session = shell_state::ShellSession::new(
                &control,
                &backend,
                &mut state,
                &mut captured_out,
                &tap,
            );
            let outcome =
                dispatch_line(&mut session, SourceContext::TOP_LEVEL, "RETURN 1;", |_| {});
            let LineOutcome::Continue(recoverable) = outcome else {
                panic!("expected {label} to dispatch as LineOutcome::Continue");
            };
            assert_eq!(
                recoverable, expected_recoverable,
                "expected {label} to dispatch as {expected_recoverable:?}"
            );
        }
    }

    /// Phase 6 Slice 6, sub-slice 6c, Story 4 (AC2): `statement_diagnostic_line`'s own `other` arm
    /// (reached for both `RemotePartialProfile` and `RemoteMutation(DefinitiveServer(_))`, never
    /// `StatementFailure::Execution`) genuinely consults its own `timing` parameter -- round-1 review
    /// finding: the unit-level `remote_backend.rs` tests call `render_plan_table_timed` directly,
    /// bypassing this production consumer's own timing decision entirely, so neither proved AC2 for
    /// the remote path. This test exercises `statement_diagnostic_line` itself, with a real carried
    /// `elapsed`, across both timing states, for both carrier variants.
    #[test]
    fn statement_diagnostic_line_shows_the_remote_summary_only_when_timing_is_on() {
        let plan = grax_wire::WirePlanDocument {
            segments: vec![grax_wire::WirePlanNode {
                id: 0,
                name: "NodeScan".to_string(),
                args: Vec::new(),
                children: Vec::new(),
                profile: Some(grax_wire::WirePlanProfile {
                    rows: 1,
                    work: 1,
                    time_coarse: "1".to_string(),
                }),
            }],
        };
        let elapsed = std::time::Duration::from_millis(4);

        let read_diagnostic = StatementDiagnostic {
            failure: StatementFailure::RemotePartialProfile {
                message: "request failed: Busy".to_string(),
                partial_plan: plan.clone(),
                elapsed,
            },
            source: "PROFILE MATCH (n) RETURN n".to_string(),
            elapsed: std::time::Duration::ZERO,
        };
        let read_off = statement_diagnostic_line(&read_diagnostic, grax_cli::TimingSelection::Off);
        assert!(
            !read_off.contains("PROFILE elapsed"),
            "timing off must omit the summary for RemotePartialProfile, got: {read_off:?}"
        );
        let read_on = statement_diagnostic_line(&read_diagnostic, grax_cli::TimingSelection::On);
        assert!(
            read_on.contains("PROFILE elapsed: 4ms"),
            "timing on must show the real carried elapsed for RemotePartialProfile, got: \
             {read_on:?}"
        );

        let write_diagnostic = StatementDiagnostic {
            failure: StatementFailure::RemoteMutation(RemoteMutationFailure::DefinitiveServer(
                grax_wire::ConsumerFailure {
                    code: grax_wire::WireErrorCode::Busy,
                    message: grax_core::ErrorCode::from(grax_wire::WireErrorCode::Busy)
                        .public_message()
                        .to_string(),
                    partial_plan: Some(plan),
                },
                elapsed,
            )),
            source: "PROFILE CREATE (n:Person) RETURN n".to_string(),
            elapsed: std::time::Duration::ZERO,
        };
        let write_off =
            statement_diagnostic_line(&write_diagnostic, grax_cli::TimingSelection::Off);
        assert!(
            !write_off.contains("PROFILE elapsed"),
            "timing off must omit the summary for RemoteMutation(DefinitiveServer), got: \
             {write_off:?}"
        );
        let write_on = statement_diagnostic_line(&write_diagnostic, grax_cli::TimingSelection::On);
        assert!(
            write_on.contains("PROFILE elapsed: 4ms"),
            "timing on must show the real carried elapsed for RemoteMutation(DefinitiveServer), \
             got: {write_on:?}"
        );
    }

    /// Phase 6 Slice 6b, Story 9 (AC7): `remote_partial_plan` returns `None` for every variant that
    /// cannot carry a partial plan, and `Some` (structurally equal to the fixture) for the two that
    /// can -- the compiler's own exhaustiveness check already rules out a missing arm, so this proves
    /// each arm returns the *correct* value, not merely that one exists.
    #[test]
    fn remote_partial_plan_returns_none_except_for_the_two_carrying_variants() {
        let plan = grax_wire::WirePlanDocument {
            segments: vec![grax_wire::WirePlanNode {
                id: 0,
                name: "NodeScan".to_string(),
                args: Vec::new(),
                children: Vec::new(),
                profile: Some(grax_wire::WirePlanProfile {
                    rows: 1,
                    work: 1,
                    time_coarse: "1".to_string(),
                }),
            }],
        };
        let server_failure_no_plan = grax_wire::ConsumerFailure {
            code: grax_wire::WireErrorCode::Busy,
            message: grax_core::ErrorCode::from(grax_wire::WireErrorCode::Busy)
                .public_message()
                .to_string(),
            partial_plan: None,
        };
        let server_failure_with_plan = grax_wire::ConsumerFailure {
            partial_plan: Some(plan.clone()),
            ..server_failure_no_plan.clone()
        };

        let none_cases = [
            StatementFailure::Execution(grax::Error::Storage(
                grax_storage::StorageError::Cancelled,
            )),
            StatementFailure::Rendering(grax_cli::RenderError::Storage(
                grax_storage::StorageError::Cancelled,
            )),
            StatementFailure::Remote("connection refused".to_string()),
            StatementFailure::RemoteMutation(RemoteMutationFailure::DefinitelyNotApplied(
                "failed to connect".to_string(),
            )),
            StatementFailure::RemoteMutation(RemoteMutationFailure::DefinitiveServer(
                server_failure_no_plan,
                std::time::Duration::ZERO,
            )),
            StatementFailure::RemoteMutation(RemoteMutationFailure::ProtocolOrConsumer(
                "malformed envelope".to_string(),
            )),
            StatementFailure::RemoteMutation(RemoteMutationFailure::CommittedNotShown(
                "too large".to_string(),
            )),
            StatementFailure::OutcomeUnknown,
        ];
        for failure in &none_cases {
            assert_eq!(remote_partial_plan(failure), None);
        }

        let elapsed = std::time::Duration::from_millis(7);
        assert_eq!(
            remote_partial_plan(&StatementFailure::RemoteMutation(
                RemoteMutationFailure::DefinitiveServer(server_failure_with_plan, elapsed)
            )),
            Some((&plan, elapsed))
        );
        assert_eq!(
            remote_partial_plan(&StatementFailure::RemotePartialProfile {
                message: "request failed: Busy".to_string(),
                partial_plan: plan.clone(),
                elapsed,
            }),
            Some((&plan, elapsed))
        );
    }

    /// Phase 6 Slice 5, sub-slice 5c, Story 16 (AC6): `RecoverableFailure::or` is a monotonic
    /// three-way precedence lattice, `OutcomeUnknown > Occurred > None` -- exhaustively checks all 9
    /// ordered pairs.
    #[test]
    fn recoverable_failure_or_is_a_three_way_monotonic_precedence_lattice() {
        use RecoverableFailure::{None as N, Occurred as O, OutcomeUnknown as U};
        let cases = [
            (N, N, N),
            (N, O, O),
            (N, U, U),
            (O, N, O),
            (O, O, O),
            (O, U, U),
            (U, N, U),
            (U, O, U),
            (U, U, U),
        ];
        for (left, right, expected) in cases {
            assert_eq!(
                left.or(right),
                expected,
                "expected {left:?}.or({right:?}) == {expected:?}"
            );
        }
    }

    /// Phase 6 Slice 5, sub-slice 5c, Story 16 (AC6): `fold_into` maps each variant to its own exit
    /// code independent of the incoming `code` for the two non-`None` variants, and passes `code`
    /// through unchanged for `None` -- checked with both `ExitCode::SUCCESS` and `ExitCode::FAILURE`
    /// as the incoming value to prove the non-`None` variants really do override rather than
    /// coincidentally matching one particular incoming code.
    #[test]
    fn recoverable_failure_fold_into_maps_each_variant_to_its_own_exit_code() {
        for code in [ExitCode::SUCCESS, ExitCode::FAILURE] {
            assert_eq!(RecoverableFailure::None.fold_into(code), code);
            assert_eq!(
                RecoverableFailure::Occurred.fold_into(code),
                ExitCode::FAILURE
            );
            assert_eq!(
                RecoverableFailure::OutcomeUnknown.fold_into(code),
                ExitCode::from(2)
            );
        }
    }

    /// Phase 6 Slice 5, sub-slice 5c, Story 16 (AC6), amended by sub-slice 5e's holistic review:
    /// `recoverable_failure_for` maps a variant to `OutcomeUnknown` exactly when the mutation's
    /// application state is genuinely undetermined -- `StatementFailure::OutcomeUnknown` itself AND
    /// `RemoteMutation(ProtocolOrConsumer(..))`, which means only that the client could not interpret
    /// the response to a request it had already dispatched. Everything else is definitive.
    #[test]
    fn recoverable_failure_for_maps_every_undetermined_variant_to_the_uncertain_branch() {
        let server_failure = grax_wire::ConsumerFailure {
            code: grax_wire::WireErrorCode::Busy,
            message: grax_core::ErrorCode::from(grax_wire::WireErrorCode::Busy)
                .public_message()
                .to_string(),
            partial_plan: None,
        };
        let definitive_failures = [
            StatementFailure::Execution(grax::Error::Storage(
                grax_storage::StorageError::Cancelled,
            )),
            StatementFailure::Rendering(grax_cli::RenderError::Storage(
                grax_storage::StorageError::Cancelled,
            )),
            StatementFailure::Remote("connection refused".to_string()),
            // Phase 6 Slice 6b, Story 9 (holistic-review finding): this array's own name/assertion
            // claims "every definitive StatementFailure variant" -- it omitted RemotePartialProfile,
            // added by Story 9, until this fix.
            StatementFailure::RemotePartialProfile {
                message: "request failed: Busy".to_string(),
                partial_plan: grax_wire::WirePlanDocument {
                    segments: Vec::new(),
                },
                elapsed: std::time::Duration::ZERO,
            },
            StatementFailure::RemoteMutation(RemoteMutationFailure::DefinitelyNotApplied(
                "failed to connect".to_string(),
            )),
            StatementFailure::RemoteMutation(RemoteMutationFailure::DefinitiveServer(
                server_failure,
                std::time::Duration::ZERO,
            )),
        ];
        for failure in &definitive_failures {
            assert_eq!(
                recoverable_failure_for(failure),
                RecoverableFailure::Occurred,
                "expected every definitive StatementFailure variant to map to Occurred"
            );
        }

        assert_eq!(
            recoverable_failure_for(&StatementFailure::RemoteMutation(
                RemoteMutationFailure::CommittedNotShown("too large".to_string())
            )),
            RecoverableFailure::CommittedNotShown,
        );

        // Both undetermined variants. `ProtocolOrConsumer` belongs here, not above: the request was
        // dispatched and only the RESPONSE was undecodable, so the server may well have committed.
        let undetermined = [
            StatementFailure::OutcomeUnknown,
            StatementFailure::RemoteMutation(RemoteMutationFailure::ProtocolOrConsumer(
                "malformed envelope".to_string(),
            )),
            // A commit that failed without proving nothing was written, embedded or remote.
            StatementFailure::Execution(grax::Error::Storage(
                grax_storage::StorageError::CommitUnknown {
                    cause: Box::new(grax_storage::StorageError::NoSpace),
                },
            )),
            StatementFailure::Execution(grax::Error::DdlFailed(
                grax_core::ErrorCode::OutcomeUnknown,
            )),
            StatementFailure::RemoteMutation(RemoteMutationFailure::DefinitiveServer(
                grax_wire::ConsumerFailure {
                    code: grax_wire::WireErrorCode::OutcomeUnknown,
                    message: grax_core::ErrorCode::OutcomeUnknown
                        .public_message()
                        .to_string(),
                    partial_plan: None,
                },
                std::time::Duration::ZERO,
            )),
        ];
        for failure in &undetermined {
            assert_eq!(
                recoverable_failure_for(failure),
                RecoverableFailure::OutcomeUnknown,
                "expected every undetermined StatementFailure variant to map to OutcomeUnknown, so a \
                 script sees exit code 2 rather than a definitive failure's 1"
            );
        }
    }

    /// Phase 6 Slice 5, sub-slice 5c, Story 16 (AC6, the story's own "including later success and
    /// shutdown failure" combination-table requirement): reproduces the exact algebraic shape
    /// `run_plain_shell`/`run_command`/`source_file` use to accumulate across statements and then
    /// fold at shutdown -- an `OutcomeUnknown` statement followed by a later statement that succeeds
    /// must not lose the uncertainty, and the eventual shutdown (a clean EOF or `:quit`, represented
    /// here by folding an arbitrary already-produced `code`) must still report exit code `2`, not
    /// whatever `code` the shutdown step itself produced.
    #[test]
    fn recoverable_failure_accumulation_preserves_outcome_unknown_through_a_later_success_and_shutdown(
    ) {
        let mut overall = RecoverableFailure::None;
        overall = overall.or(RecoverableFailure::OutcomeUnknown); // one statement is uncertain
        overall = overall.or(RecoverableFailure::None); // a later statement succeeds
        assert_eq!(
            overall,
            RecoverableFailure::OutcomeUnknown,
            "a later success must not erase an earlier OutcomeUnknown"
        );
        // A clean shutdown (EOF or `:quit`) produces its own ExitCode::SUCCESS, but folding the
        // accumulated `overall` must still override it to exit code 2.
        assert_eq!(overall.fold_into(ExitCode::SUCCESS), ExitCode::from(2));
    }

    /// Phase 6 Slice 5, sub-slice 5c, Story 16 (AC6): the real, unmodified
    /// `finalize_active_transaction_statement` -- the second and only other production
    /// classification site -- also produces `RecoverableFailure::OutcomeUnknown` for a real
    /// `StatementFailure::OutcomeUnknown`, mirroring
    /// `active_transaction_race_lost_after_success_still_reports_ok_and_leaves_mutation_live`'s own
    /// direct-call style.
    #[test]
    fn finalize_active_transaction_statement_maps_outcome_unknown_to_the_new_branch() {
        let mut captured_out = CapturingOutput::default();
        let control = statement_control::ControlRegistry::new();
        let (generation, _cancel) = control.publish_pending();

        let finalized = finalize_active_transaction_statement(
            &control,
            generation,
            Err(StatementFailure::OutcomeUnknown),
            "CREATE (:T)",
            SourceContext::TOP_LEVEL,
            std::time::Duration::ZERO,
            grax_cli::TimingSelection::Off,
            &mut captured_out,
        );

        assert!(
            matches!(finalized, Ok(RecoverableFailure::OutcomeUnknown)),
            "expected a real OutcomeUnknown failure to finalize as RecoverableFailure::OutcomeUnknown"
        );
    }

    // ============================================================================================
    // Core-P6B Slice 2, sub-slice 2b, Story 5: success-diagnostic reporting discipline
    // ============================================================================================

    /// `finalize_active_transaction_statement`'s `Ok` arm reports every diagnostic exactly once,
    /// in order, entirely on the diagnostic stream -- the rendered result itself lands on the
    /// result stream unchanged, and the ordered event log proves the diagnostics follow the
    /// result rather than interleaving with or preceding it.
    #[test]
    fn finalize_active_transaction_statement_reports_every_diagnostic_once_in_order() {
        let mut captured_out = CapturingOutput::default();
        let control = statement_control::ControlRegistry::new();
        let (generation, _cancel) = control.publish_pending();

        let diagnostics = vec![
            grax_core::Diagnostic::new(
                grax_core::DiagnosticIdentity::UnboundCreateNode,
                grax_core::DiagnosticSpan::new(0, 3),
            ),
            grax_core::Diagnostic::new(
                grax_core::DiagnosticIdentity::UnboundCreateNode,
                grax_core::DiagnosticSpan::new(4, 7),
            ),
        ];
        let source = "abc def";

        let finalized = finalize_active_transaction_statement(
            &control,
            generation,
            Ok(RenderedStatement {
                rendered: "n\n1\n\nRows: 1 | Elapsed: 1ms".into(),
                diagnostics: diagnostics.clone(),
            }),
            source,
            SourceContext::TOP_LEVEL,
            std::time::Duration::ZERO,
            grax_cli::TimingSelection::Off,
            &mut captured_out,
        );

        assert!(matches!(finalized, Ok(RecoverableFailure::None)));
        assert_eq!(captured_out.out(), "n\n1\n\nRows: 1 | Elapsed: 1ms\n");
        let expected_err = format!(
            "{}\n{}\n",
            grax_cli::render_success_diagnostic(&diagnostics[0], source),
            grax_cli::render_success_diagnostic(&diagnostics[1], source),
        );
        assert_eq!(captured_out.err(), expected_err);

        let events = captured_out.events();
        assert_eq!(
            events.len(),
            3,
            "expected exactly one Out event and two Err events"
        );
        assert_eq!(events[0].0, Chan::Out);
        assert_eq!(events[1].0, Chan::Err);
        assert_eq!(events[2].0, Chan::Err);
    }

    /// The overwhelmingly common case: an empty diagnostics collection reports nothing at all --
    /// this story adds no output for a statement with no diagnostic to carry.
    #[test]
    fn finalize_active_transaction_statement_reports_nothing_for_an_empty_diagnostics_collection() {
        let mut captured_out = CapturingOutput::default();
        let control = statement_control::ControlRegistry::new();
        let (generation, _cancel) = control.publish_pending();

        let finalized = finalize_active_transaction_statement(
            &control,
            generation,
            Ok(RenderedStatement {
                rendered: "n\n1\n\nRows: 1 | Elapsed: 1ms".into(),
                diagnostics: Vec::new(),
            }),
            "RETURN 1",
            SourceContext::TOP_LEVEL,
            std::time::Duration::ZERO,
            grax_cli::TimingSelection::Off,
            &mut captured_out,
        );

        assert!(matches!(finalized, Ok(RecoverableFailure::None)));
        assert_eq!(captured_out.out(), "n\n1\n\nRows: 1 | Elapsed: 1ms\n");
        assert_eq!(captured_out.err(), "");
    }

    /// Real end-to-end proof through the idle path (`dispatch_line` -> the real
    /// `EmbeddedBackend`/worker thread, not a canned `TestBackend` fixture): the authority
    /// statement's diagnostic reaches the diagnostic stream exactly once, after the rendered
    /// result, with no warning text leaking into the result stream, in every renderable format.
    #[test]
    fn dispatch_line_idle_path_reports_the_authority_diagnostic_once_after_the_result_in_every_format(
    ) {
        for format in [
            FormatSelection::Table,
            FormatSelection::Json,
            FormatSelection::Ndjson,
        ] {
            let mut captured_out = CapturingOutput::default();
            let (authority, _path) =
                temporary_database_target("dispatch-idle-authority-diagnostic");
            let db = create_database(&authority);
            db.handle()
                .session()
                .run(
                    "CREATE (:Person {key: 1})",
                    std::collections::HashMap::new(),
                )
                .unwrap();
            db.handle()
                .session()
                .run(
                    "CREATE (:Person {key: 2})",
                    std::collections::HashMap::new(),
                )
                .unwrap();
            drop(db);
            let database = open_database(&authority);
            let backend = embedded_backend::EmbeddedBackend::new(database.handle());

            let control = statement_control::ControlRegistry::new();
            let mut state = shell_state::PersistentShellState::new();
            state.presentation.format = format;
            let tap = discard_tap();
            let mut session = shell_state::ShellSession::new(
                &control,
                &backend,
                &mut state,
                &mut captured_out,
                &tap,
            );

            let outcome = dispatch_line(
                &mut session,
                SourceContext::TOP_LEVEL,
                "MATCH (a:Person {key: 1}) CREATE (a)-[:KNOWS]->(b:Person {key: 2});",
                |_| {},
            );
            assert!(
                matches!(outcome, LineOutcome::Continue(RecoverableFailure::None)),
                "expected the authority statement to succeed in {format:?} format"
            );
            release_session(session);

            let out = captured_out.out();
            let err = captured_out.err();
            assert!(
                !out.is_empty(),
                "expected a genuine rendered result in {format:?} format"
            );
            assert!(
                !out.contains("warning"),
                "the rendered result must carry no warning text in {format:?} format, got: {out:?}"
            );
            assert_eq!(
                err.matches("warning[unbound-create-node]:").count(),
                1,
                "expected exactly one warning in {format:?} format, got: {err:?}"
            );

            // Ordering, not just presence: the ordered event log proves the result landed on the
            // Out channel strictly before the warning landed on the Err channel (round-1 review
            // finding -- the previous version of this test would have accepted an empty result or
            // a warning-before-result ordering).
            let events = captured_out.events();
            assert_eq!(
                events.len(),
                2,
                "expected exactly one Out event and one Err event in {format:?} format"
            );
            assert_eq!(
                events[0].0,
                Chan::Out,
                "expected the rendered result before the warning in {format:?} format"
            );
            assert_eq!(
                events[1].0,
                Chan::Err,
                "expected the warning after the rendered result in {format:?} format"
            );

            drop(backend);
            database.close().unwrap();
        }
    }

    /// Phase 6 Slice 5, sub-slice 5c, Story 16 (AC6, round-1 review finding): `source_file`'s own
    /// incomplete-at-EOF branch used to directly assign `RecoverableFailure::Occurred`, silently
    /// downgrading an already-accumulated `OutcomeUnknown` from an earlier statement in the same
    /// sourced file back down to `Occurred` -- violating `OutcomeUnknown > Occurred > None`. Drives
    /// the real, unmodified `source_file` over a real temporary file containing one statement that
    /// dispatches as `OutcomeUnknown`, followed by a trailing statement with no terminator
    /// (incomplete at EOF), proving the final accumulated `RecoverableFailure` is still
    /// `OutcomeUnknown`, not downgraded.
    #[test]
    fn source_file_preserves_outcome_unknown_across_a_trailing_incomplete_statement() {
        let mut captured_out = CapturingOutput::default();
        let path = tmp("source-outcome-unknown");
        std::fs::write(&path, "RETURN 1;\nRETURN 2").unwrap();

        let backend = TestBackend::new();
        backend.set_idle_outcome(embedded_backend::WorkerOutcome::Failed(
            StatementDiagnostic {
                failure: StatementFailure::OutcomeUnknown,
                source: "RETURN 1".to_string(),
                elapsed: std::time::Duration::ZERO,
            },
        ));
        let control = statement_control::ControlRegistry::new();
        let mut state = shell_state::PersistentShellState::new();
        let tap = discard_tap();
        let mut session =
            shell_state::ShellSession::new(&control, &backend, &mut state, &mut captured_out, &tap);

        let outcome = source_file(&mut session, path.to_str().unwrap());

        let _ = std::fs::remove_file(&path);

        assert!(
            matches!(
                outcome,
                LineOutcome::Continue(RecoverableFailure::OutcomeUnknown)
            ),
            "expected the accumulated OutcomeUnknown to survive the trailing incomplete-at-EOF \
             statement"
        );
    }

    /// Phase 6 Slice 5, sub-slice 5d, Story 2b (round-1 review finding): `source_file`'s own
    /// `Leave`-handling arm (then two separately-named `CleanQuit`/`Exit` arms, collapsed by Story
    /// 3b) used to read `session.state`'s *innermost* source frame to combine into the propagated
    /// `RecoverableFailure` -- but a `:quit`-terminated nested `:source` deliberately leaves its own
    /// frame unpopped, so by the time the *outer* file's own `source_file` invocation handles the
    /// propagated `Leave`, the innermost frame on the stack still belongs to the already-finished
    /// inner file, not the outer one. Reading it there
    /// silently substituted the inner frame's own failure for the outer's, dropping whatever
    /// failure the outer file had already accumulated before reaching its `:source` line. Drives a
    /// real two-file `:source` nesting -- the outer file dispatches one statement that fails with
    /// `OutcomeUnknown` before sourcing an inner file that immediately `:quit`s -- and proves the
    /// outer file's own pre-existing `OutcomeUnknown` survives the propagated `Leave`.
    #[test]
    fn source_file_preserves_outer_failure_across_a_nested_quit() {
        let mut captured_out = CapturingOutput::default();
        let outer_path = tmp("source-outer-failure-nested-quit-outer");
        let inner_path = tmp("source-outer-failure-nested-quit-inner");
        std::fs::write(
            &outer_path,
            format!("RETURN 1;\n:source {}\n", inner_path.to_str().unwrap()),
        )
        .unwrap();
        std::fs::write(&inner_path, ":quit\n").unwrap();

        let backend = TestBackend::new();
        backend.set_idle_outcome(embedded_backend::WorkerOutcome::Failed(
            StatementDiagnostic {
                failure: StatementFailure::OutcomeUnknown,
                source: "RETURN 1".to_string(),
                elapsed: std::time::Duration::ZERO,
            },
        ));
        backend.set_shutdown_result(Ok(()));
        let control = statement_control::ControlRegistry::new();
        let mut state = shell_state::PersistentShellState::new();
        let tap = discard_tap();
        let mut session =
            shell_state::ShellSession::new(&control, &backend, &mut state, &mut captured_out, &tap);

        let outcome = source_file(&mut session, outer_path.to_str().unwrap());

        let _ = std::fs::remove_file(&outer_path);
        let _ = std::fs::remove_file(&inner_path);

        match outcome {
            LineOutcome::Leave(LeaveReason::CleanQuit, code, RecoverableFailure::OutcomeUnknown) => {
                assert_eq!(code, ExitCode::SUCCESS);
            }
            _ => panic!(
                "expected Leave(CleanQuit, SUCCESS, OutcomeUnknown) -- the outer file's own failure, \
                 accumulated before its :source line, surviving the inner file's :quit -- got a \
                 different outcome"
            ),
        }
    }

    /// Phase 6 Slice 5, sub-slice 5c, Story 16 (round-3 review finding): a minimal, test-local
    /// `Backend` whose SECOND `execute_idle_statement` call spawns a thread that genuinely panics
    /// inside the spawned closure -- unlike `TestBackend`, whose own missing-outcome `.expect(...)`
    /// panics synchronously on the CALLING thread before ever spawning one, which cannot exercise
    /// `dispatch_pending_statements`'s own `Err(panic)` join arm. The first call resolves to a
    /// caller-supplied `WorkerOutcome`, exactly as `TestBackend` does.
    struct PanicOnSecondIdleStatementBackend {
        first_outcome: std::cell::RefCell<Option<embedded_backend::WorkerOutcome>>,
        calls: std::cell::Cell<u32>,
    }

    impl PanicOnSecondIdleStatementBackend {
        fn new(first_outcome: embedded_backend::WorkerOutcome) -> Self {
            Self {
                first_outcome: std::cell::RefCell::new(Some(first_outcome)),
                calls: std::cell::Cell::new(0),
            }
        }
    }

    impl crate::backend::Backend for PanicOnSecondIdleStatementBackend {
        fn execute_idle_statement(
            &self,
            _executable: String,
            _cancel: grax::CancellationToken,
            _control: &statement_control::ControlRegistry,
            _generation: statement_control::Generation,
            _presentation: PresentationOptions,
            _tap: grax_cli::ObservationTap,
        ) -> std::thread::JoinHandle<embedded_backend::WorkerOutcome> {
            let call = self.calls.get();
            self.calls.set(call + 1);
            if call == 0 {
                let outcome = self.first_outcome.borrow_mut().take().unwrap();
                std::thread::spawn(move || outcome)
            } else {
                std::thread::spawn(|| panic!("simulated idle worker panic"))
            }
        }

        fn begin_transaction(&self) -> Result<(), crate::backend::BackendError> {
            unreachable!("not exercised by this test")
        }

        fn transaction_is_active(&self) -> bool {
            false
        }

        fn transaction_capable(&self) -> bool {
            true
        }

        fn commit_transaction(&self) -> Result<(), crate::backend::BackendError> {
            unreachable!("not exercised by this test")
        }

        fn rollback_transaction(&self) {}

        fn admit_statement(&self, _executable: &str) -> Result<(), String> {
            Ok(())
        }

        fn execute_active_statement(
            &self,
            _executable: &str,
            _cancel: &grax::CancellationToken,
            _presentation: PresentationOptions,
            _tap: &grax_cli::ObservationTap,
        ) -> Result<RenderedStatement, StatementFailure> {
            unreachable!("not exercised by this test")
        }

        fn schema(&self) -> Result<grax_wire::WireSchemaResponse, crate::backend::BackendError> {
            unreachable!("not exercised by this test")
        }

        fn indexes(&self) -> Result<grax_wire::WireIndexList, crate::backend::BackendError> {
            unreachable!("not exercised by this test")
        }

        fn index_job(
            &self,
            _job_id: u32,
        ) -> Result<Option<grax_wire::WireIndexJob>, crate::backend::BackendError> {
            unreachable!("not exercised by this test")
        }

        fn shutdown(&self) -> Result<(), crate::backend::BackendError> {
            unreachable!("not exercised by this test")
        }
    }

    /// Regression test for a lost-diagnostic defect found by sub-slice 5e's P4 cleanup sweep: the
    /// shell reported `execution worker panicked: unknown panic payload` for EVERY worker panic,
    /// discarding the real message. All three call sites passed `&panic` where `panic` was the
    /// `Box<dyn Any + Send>` from `JoinHandle::join()`, and `&Box<dyn Any + Send>` coerces to a
    /// `&dyn Any` whose concrete type is the `Box` -- so both downcasts missed and the fallback won.
    ///
    /// This drives the payload through the exact production source -- a real `thread::spawn` panic,
    /// joined, `expect_err()` -- rather than a hand-built `Box`, so it exercises whatever payload type
    /// the runtime actually produces for each `panic!` form. Both forms are covered, but note this
    /// test deliberately does NOT assert WHICH payload type either form produces: the standard library
    /// leaves that unspecified, so a future toolchain is free to make both `String`. Pinning the two
    /// downcast arms individually is therefore
    /// `panic_message_covers_both_string_payload_types_deterministically`'s job; this test's job is
    /// that the real text survives the round trip on the paths production actually takes. The old code
    /// failed both cases here.
    #[test]
    fn panic_message_recovers_the_real_text_from_a_joined_workers_payload() {
        let literal = std::thread::spawn(|| panic!("literal panic payload"))
            .join()
            .expect_err("the spawned thread must have panicked");
        assert_eq!(panic_message(literal), "literal panic payload");

        let formatted = std::thread::spawn(|| {
            let detail = "formatted";
            panic!("{detail} panic payload");
        })
        .join()
        .expect_err("the spawned thread must have panicked");
        assert_eq!(panic_message(formatted), "formatted panic payload");
    }

    /// Round-2 review finding: the test above cannot pin the two downcast arms, because which payload
    /// type a given `panic!` yields is explicitly unspecified -- if a toolchain made both `String`, a
    /// `String`-only partial fix would pass it. `panic_any` chooses the payload type outright, so
    /// these two cases hit `downcast::<&'static str>()` and `downcast::<String>()` deterministically
    /// and each arm is pinned for real. Still joined through a real thread, so the payload still
    /// arrives exactly as production receives it.
    #[test]
    fn panic_message_covers_both_string_payload_types_deterministically() {
        let borrowed = std::thread::spawn(|| std::panic::panic_any("borrowed str payload"))
            .join()
            .expect_err("the spawned thread must have panicked");
        assert_eq!(panic_message(borrowed), "borrowed str payload");

        let owned =
            std::thread::spawn(|| std::panic::panic_any(String::from("owned String payload")))
                .join()
                .expect_err("the spawned thread must have panicked");
        assert_eq!(panic_message(owned), "owned String payload");
    }

    /// The documented fallback still applies to a payload that is neither string type -- what an
    /// external dependency's `panic_any` can produce. Keeps the fix from being read as "the fallback
    /// was the bug"; the fallback is correct, it was simply reached unconditionally.
    #[test]
    fn panic_message_falls_back_for_a_payload_that_is_neither_string_type() {
        let exotic = std::thread::spawn(|| std::panic::panic_any(7_u32))
            .join()
            .expect_err("the spawned thread must have panicked");
        assert_eq!(panic_message(exotic), "unknown panic payload");
    }

    /// Phase 6 Slice 5, sub-slice 5c, Story 16 (AC6, round-3 review finding): drives a real
    /// worker-thread panic through `dispatch_pending_statements`'s own idle-arm `Err(panic)` join
    /// branch, on the SAME physical line as an earlier `OutcomeUnknown`-dispatching statement,
    /// proving the fix carries the live `line_failure` accumulator (not a hardcoded
    /// `RecoverableFailure::None`) into the returned `LineOutcome::Leave`.
    #[test]
    fn dispatch_line_carries_outcome_unknown_into_a_worker_panic_exit() {
        let mut captured_out = CapturingOutput::default();
        let backend = PanicOnSecondIdleStatementBackend::new(
            embedded_backend::WorkerOutcome::Failed(StatementDiagnostic {
                failure: StatementFailure::OutcomeUnknown,
                source: "RETURN 1".to_string(),
                elapsed: std::time::Duration::ZERO,
            }),
        );
        let control = statement_control::ControlRegistry::new();
        let mut state = shell_state::PersistentShellState::new();
        let tap = discard_tap();
        let mut session =
            shell_state::ShellSession::new(&control, &backend, &mut state, &mut captured_out, &tap);

        let outcome = dispatch_line(
            &mut session,
            SourceContext::TOP_LEVEL,
            "RETURN 1; RETURN 2;",
            |_| {},
        );

        assert!(
            matches!(
                outcome,
                LineOutcome::Leave(LeaveReason::Other, code, RecoverableFailure::OutcomeUnknown)
                    if code == ExitCode::FAILURE
            ),
            "expected the panic exit to carry the already-accumulated OutcomeUnknown, not a \
             hardcoded None"
        );
    }

    /// A fresh no-op observation tap for tests that drive a `Backend` directly and have no
    /// observation-behavior of their own to assert (Phase 6 Slice 7, sub-slice 7a, Story 4).
    fn discard_tap() -> grax_cli::ObservationTap {
        grax_cli::ObservationTap::new(grax_cli::DiscardObservation)
    }

    fn tmp(tag: &str) -> std::path::PathBuf {
        let p = std::env::temp_dir().join(format!(
            "grax-cli-s1b-s5-{}-{}-{}.graxdb",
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

    fn temporary_database_target(tag: &str) -> (TemporaryCleanupAuthority, std::path::PathBuf) {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
        let path = authority.path().unwrap();
        (authority, path)
    }

    fn create_storage_database(
        authority: &TemporaryCleanupAuthority,
    ) -> OwnedTemporaryDatabase<grax_storage::Database> {
        OwnedTemporaryDatabase::create(authority, |path| grax_storage::Database::create(path))
            .unwrap()
    }

    fn create_database(
        authority: &TemporaryCleanupAuthority,
    ) -> OwnedTemporaryDatabase<grax::Database> {
        OwnedTemporaryDatabase::create(authority, |path| grax::Database::create(path)).unwrap()
    }

    fn create_database_with_limits(
        authority: &TemporaryCleanupAuthority,
        limits: grax::WriteLimits,
    ) -> OwnedTemporaryDatabase<grax::Database> {
        OwnedTemporaryDatabase::create(authority, |path| {
            grax::Database::create_with_limits(path, limits)
        })
        .unwrap()
    }

    fn open_database(
        authority: &TemporaryCleanupAuthority,
    ) -> OwnedTemporaryDatabase<grax::Database> {
        OwnedTemporaryDatabase::create(authority, |path| grax::Database::open(path)).unwrap()
    }

    fn release_session(_session: shell_state::ShellSession<'_>) {}

    #[test]
    fn dispatch_line_records_dispatched_source_with_terminator_restored() {
        let mut captured_out = CapturingOutput::default();
        let (authority, _path) = temporary_database_target("dispatch-history-single");
        let db = create_storage_database(&authority);
        drop(db);
        let database = open_database(&authority);
        let backend = embedded_backend::EmbeddedBackend::new(database.handle());
        let mut recorded = Vec::new();

        let control = statement_control::ControlRegistry::new();

        let mut state = shell_state::PersistentShellState::new();
        let outcome = dispatch_line(
            &mut shell_state::ShellSession::new(
                &control,
                &backend,
                &mut state,
                &mut captured_out,
                &discard_tap(),
            ),
            SourceContext::TOP_LEVEL,
            "RETURN 1;",
            |line: &str| {
                recorded.push(line.to_string());
            },
        );

        assert!(matches!(
            outcome,
            LineOutcome::Continue(RecoverableFailure::None)
        ));
        assert_eq!(recorded, vec!["RETURN 1;".to_string()]);

        drop(backend);

        drop(database);

        authority.checked_cleanup().unwrap();
    }

    #[test]
    fn dispatch_line_records_each_statement_on_one_line_separately() {
        let mut captured_out = CapturingOutput::default();
        let (authority, _path) = temporary_database_target("dispatch-history-multi");
        let db = create_storage_database(&authority);
        drop(db);
        let database = open_database(&authority);
        let backend = embedded_backend::EmbeddedBackend::new(database.handle());
        let mut recorded = Vec::new();

        let control = statement_control::ControlRegistry::new();

        let mut state = shell_state::PersistentShellState::new();
        let outcome = dispatch_line(
            &mut shell_state::ShellSession::new(
                &control,
                &backend,
                &mut state,
                &mut captured_out,
                &discard_tap(),
            ),
            SourceContext::TOP_LEVEL,
            "RETURN 1; RETURN 2;",
            |line: &str| recorded.push(line.to_string()),
        );

        assert!(matches!(
            outcome,
            LineOutcome::Continue(RecoverableFailure::None)
        ));
        // The first statement's residual (" RETURN 2;") keeps its leading space verbatim: only a
        // whitespace-only residual is reset by `StatementAccumulator::next_statement`; this one is not
        // whitespace-only, and the recorded copy is not trimmed either.
        assert_eq!(
            recorded,
            vec!["RETURN 1;".to_string(), " RETURN 2;".to_string()]
        );

        drop(backend);

        drop(database);

        authority.checked_cleanup().unwrap();
    }

    #[test]
    fn dispatch_line_never_records_a_pending_accumulation() {
        let mut captured_out = CapturingOutput::default();
        let (authority, _path) = temporary_database_target("dispatch-history-pending");
        let db = create_storage_database(&authority);
        drop(db);
        let database = open_database(&authority);
        let backend = embedded_backend::EmbeddedBackend::new(database.handle());
        let mut recorded = Vec::new();

        let control = statement_control::ControlRegistry::new();
        let mut state = shell_state::PersistentShellState::new();
        let tap = discard_tap();
        let mut session =
            shell_state::ShellSession::new(&control, &backend, &mut state, &mut captured_out, &tap);

        let outcome = dispatch_line(
            &mut session,
            SourceContext::TOP_LEVEL,
            "RETURN",
            |line: &str| {
                recorded.push(line.to_string());
            },
        );

        assert!(matches!(
            outcome,
            LineOutcome::Continue(RecoverableFailure::None)
        ));
        assert!(recorded.is_empty());
        assert_eq!(
            session.state.current_frame().state(),
            grax_cli::AccumulatorState::Active
        );

        release_session(session);

        drop(backend);

        drop(database);

        authority.checked_cleanup().unwrap();
    }

    #[test]
    fn dispatch_line_never_records_a_lexical_fault() {
        let mut captured_out = CapturingOutput::default();
        let (authority, _path) = temporary_database_target("dispatch-history-fault");
        let db = create_storage_database(&authority);
        drop(db);
        let database = open_database(&authority);
        let backend = embedded_backend::EmbeddedBackend::new(database.handle());
        let mut recorded = Vec::new();

        let control = statement_control::ControlRegistry::new();

        let mut state = shell_state::PersistentShellState::new();
        let outcome = dispatch_line(
            &mut shell_state::ShellSession::new(
                &control,
                &backend,
                &mut state,
                &mut captured_out,
                &discard_tap(),
            ),
            SourceContext::TOP_LEVEL,
            "RETURN @",
            |line: &str| {
                recorded.push(line.to_string());
            },
        );

        assert!(matches!(
            outcome,
            LineOutcome::Continue(RecoverableFailure::Occurred)
        ));
        assert!(recorded.is_empty());

        drop(backend);

        drop(database);

        authority.checked_cleanup().unwrap();
    }

    /// Covers `:help` specifically: it terminates without a statement to execute, so it never
    /// reaches `record_dispatched`. This is distinct from a validated `:create-index`/`:drop-index`
    /// sugar command (Phase 6 Slice 4e), which manufactures a literal DDL statement and DOES reach
    /// `record_dispatched` with it -- see `dispatch_line`'s own doc comment for the complete, current
    /// rule (kept as a same-named regression test rather than renamed, since the original name is
    /// still referenced by other completed stories' own plan documents).
    #[test]
    fn dispatch_line_never_records_a_meta_command() {
        let mut captured_out = CapturingOutput::default();
        let (authority, _path) = temporary_database_target("dispatch-history-meta");
        let db = create_storage_database(&authority);
        drop(db);
        let database = open_database(&authority);
        let backend = embedded_backend::EmbeddedBackend::new(database.handle());
        let mut recorded = Vec::new();

        let control = statement_control::ControlRegistry::new();

        let mut state = shell_state::PersistentShellState::new();
        let outcome = dispatch_line(
            &mut shell_state::ShellSession::new(
                &control,
                &backend,
                &mut state,
                &mut captured_out,
                &discard_tap(),
            ),
            SourceContext::TOP_LEVEL,
            ":help",
            |line: &str| {
                recorded.push(line.to_string());
            },
        );

        assert!(matches!(
            outcome,
            LineOutcome::Continue(RecoverableFailure::None)
        ));
        assert!(recorded.is_empty());

        drop(backend);

        drop(database);

        authority.checked_cleanup().unwrap();
    }

    /// Phase 6 Slice 4c, Story 1 (AC6): `:rollback` with no active transaction is a recoverable
    /// usage failure, and it does not touch the (already-`None`) transaction slot.
    #[test]
    fn dispatch_line_rollback_while_idle_is_rejected() {
        let mut captured_out = CapturingOutput::default();
        let (authority, _path) = temporary_database_target("txn-rollback-idle");
        let db = create_storage_database(&authority);
        drop(db);
        let database = open_database(&authority);
        let backend = embedded_backend::EmbeddedBackend::new(database.handle());
        let control = statement_control::ControlRegistry::new();

        let mut state = shell_state::PersistentShellState::new();
        let outcome = dispatch_line(
            &mut shell_state::ShellSession::new(
                &control,
                &backend,
                &mut state,
                &mut captured_out,
                &discard_tap(),
            ),
            SourceContext::TOP_LEVEL,
            ":rollback",
            |_| {},
        );

        assert!(matches!(
            outcome,
            LineOutcome::Continue(RecoverableFailure::Occurred)
        ));
        assert!(!backend.transaction_is_active());

        drop(backend);

        drop(database);

        authority.checked_cleanup().unwrap();
    }

    /// Phase 6 Slice 4c, Story 2 (AC6): `:commit` with no active transaction is a recoverable
    /// usage failure, and it does not touch the (already-`None`) transaction slot -- mirrors
    /// `dispatch_line_rollback_while_idle_is_rejected` exactly, same rationale for staying
    /// in-process (a pure state-transition claim with no live state to corrupt).
    #[test]
    fn dispatch_line_commit_while_idle_is_rejected() {
        let mut captured_out = CapturingOutput::default();
        let (authority, _path) = temporary_database_target("txn-commit-idle");
        let db = create_storage_database(&authority);
        drop(db);
        let database = open_database(&authority);
        let backend = embedded_backend::EmbeddedBackend::new(database.handle());
        let control = statement_control::ControlRegistry::new();

        let mut state = shell_state::PersistentShellState::new();
        let outcome = dispatch_line(
            &mut shell_state::ShellSession::new(
                &control,
                &backend,
                &mut state,
                &mut captured_out,
                &discard_tap(),
            ),
            SourceContext::TOP_LEVEL,
            ":commit",
            |_| {},
        );

        assert!(matches!(
            outcome,
            LineOutcome::Continue(RecoverableFailure::Occurred)
        ));
        assert!(!backend.transaction_is_active());

        drop(backend);

        drop(database);

        authority.checked_cleanup().unwrap();
    }

    /// Phase 6 Slice 4c, Story 1 (AC6): a nested `:begin` (issued while a transaction is already
    /// active) is a recoverable usage failure, and the transaction slot stays occupied and usable
    /// afterward -- this in-process test proves only that mechanical property (`txn.is_some()` plus
    /// a further statement still dispatching without error), not that the occupant is genuinely the
    /// *same* transaction rather than a silent replacement: `dispatch_line`'s return value carries no
    /// result content to inspect, and `grax::WriteTxn` exposes no read-back accessor yet (Story 3
    /// adds one). The stronger identity proof -- an uncommitted marker created before the nested
    /// `:begin` is still visible afterward, and is discarded by a later `:rollback` -- is
    /// `nested_begin_does_not_replace_or_lose_the_original_transactions_writes` in
    /// `local_open_dispatch.rs`, which can capture and inspect real rendered output.
    #[test]
    fn dispatch_line_nested_begin_is_rejected_without_replacing_the_transaction_slot() {
        let mut captured_out = CapturingOutput::default();
        let (authority, _path) = temporary_database_target("txn-nested-begin");
        let db = create_storage_database(&authority);
        drop(db);
        let database = open_database(&authority);
        let backend = embedded_backend::EmbeddedBackend::new(database.handle());
        let control = statement_control::ControlRegistry::new();

        let mut state = shell_state::PersistentShellState::new();
        let first = dispatch_line(
            &mut shell_state::ShellSession::new(
                &control,
                &backend,
                &mut state,
                &mut captured_out,
                &discard_tap(),
            ),
            SourceContext::TOP_LEVEL,
            ":begin",
            |_| {},
        );
        assert!(matches!(
            first,
            LineOutcome::Continue(RecoverableFailure::None)
        ));
        assert!(backend.transaction_is_active());

        let mut state = shell_state::PersistentShellState::new();
        let second = dispatch_line(
            &mut shell_state::ShellSession::new(
                &control,
                &backend,
                &mut state,
                &mut captured_out,
                &discard_tap(),
            ),
            SourceContext::TOP_LEVEL,
            ":begin",
            |_| {},
        );
        assert!(matches!(
            second,
            LineOutcome::Continue(RecoverableFailure::Occurred)
        ));
        assert!(
            backend.transaction_is_active(),
            "the transaction slot must remain occupied"
        );

        let mut state = shell_state::PersistentShellState::new();
        let statement_outcome = dispatch_line(
            &mut shell_state::ShellSession::new(
                &control,
                &backend,
                &mut state,
                &mut captured_out,
                &discard_tap(),
            ),
            SourceContext::TOP_LEVEL,
            "RETURN 1;",
            |_| {},
        );
        assert!(matches!(
            statement_outcome,
            LineOutcome::Continue(RecoverableFailure::None)
        ));

        backend.rollback_transaction();
        drop(backend);
        drop(database);
        authority.checked_cleanup().unwrap();
    }

    #[test]
    fn scheduler_join_error_message_is_exact() {
        let error = grax::Error::from(grax_storage::SchedulerJoinError);
        assert_eq!(error.to_string(), "index scheduler worker panicked");
    }

    /// Story 5 (AC3): `publish_pending` runs before `record_dispatched` for both the initial
    /// statement and every residual. Proven by injecting `cancel_running()` inside the hook on its
    /// second call (the residual RETURN 2). `cancel_running` returns `true` only if the slot is
    /// already `Pending` — which can only be true if `publish_pending` for the residual already ran.
    /// This drives the real production `dispatch_line` function through a real two-statement line,
    /// leaving no seam between the test and the changed code path.
    #[test]
    fn dispatch_line_residual_publish_pending_precedes_record_dispatched_hook() {
        let mut captured_out = CapturingOutput::default();
        let (authority, _path) = temporary_database_target("dispatch-residual-hook");
        let db = create_storage_database(&authority);
        drop(db);
        let database = open_database(&authority);
        let backend = embedded_backend::EmbeddedBackend::new(database.handle());
        let control = statement_control::ControlRegistry::new();

        let call_count = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let fired = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let call_count_hook = call_count.clone();
        let control_hook = control.clone();
        let fired_hook = fired.clone();

        let mut state = shell_state::PersistentShellState::new();
        let outcome = dispatch_line(
            &mut shell_state::ShellSession::new(
                &control,
                &backend,
                &mut state,
                &mut captured_out,
                &discard_tap(),
            ),
            SourceContext::TOP_LEVEL,
            "RETURN 1; RETURN 2;",
            |_stmt: &str| {
                let n = call_count_hook.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                if n == 1 {
                    // Second hook call = residual RETURN 2, in the publish_pending → spawn gap.
                    // `cancel_running` returns true only if the Pending slot is already set.
                    fired_hook.store(
                        control_hook.cancel_running(),
                        std::sync::atomic::Ordering::SeqCst,
                    );
                }
            },
        );

        assert!(
            fired.load(std::sync::atomic::Ordering::SeqCst),
            "cancel_running must return true in the residual hook, proving publish_pending ran \
             before record_dispatched for the residual statement"
        );
        assert!(
            matches!(outcome, LineOutcome::Continue(RecoverableFailure::Occurred)),
            "dispatch_line must complete normally after a pre-cancelled residual statement, but \
             the cancellation must still contribute to this run's recoverable-failure state \
             (sub-slice 3d, Story 2)"
        );

        drop(backend);
        drop(database);
        authority.checked_cleanup().unwrap();
    }

    /// Phase 6 Slice 4c, Story 5: the active-transaction branch mints its own per-statement token
    /// through `publish_pending` for the first time (Story 1 had no such call to order against), so
    /// its own `publish_pending`-before-`record_dispatched` ordering needs its own tested invariant,
    /// separate from the idle-only `dispatch_line_residual_publish_pending_precedes_record_dispatched_hook`
    /// above (that test's backend never has an active transaction and never exercises this branch at
    /// all). A single
    /// statement suffices here (no "residual" trick needed): `record_dispatched` fires once, between
    /// `publish_pending` and `begin_running`, so `cancel_running` inside the hook can only succeed if
    /// the slot is already `Pending` -- proving `publish_pending` already ran.
    #[test]
    fn dispatch_line_active_transaction_publish_pending_precedes_record_dispatched_hook() {
        let mut captured_out = CapturingOutput::default();
        let (authority, _path) = temporary_database_target("dispatch-active-txn-hook");
        let db = create_storage_database(&authority);
        drop(db);
        let database = open_database(&authority);
        let backend = embedded_backend::EmbeddedBackend::new(database.handle());
        let control = statement_control::ControlRegistry::new();
        assert!(!backend.transaction_is_active());
        backend.begin_transaction().unwrap();

        let fired = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let fired_hook = fired.clone();
        let control_hook = control.clone();

        let mut state = shell_state::PersistentShellState::new();
        let outcome = dispatch_line(
            &mut shell_state::ShellSession::new(
                &control,
                &backend,
                &mut state,
                &mut captured_out,
                &discard_tap(),
            ),
            SourceContext::TOP_LEVEL,
            "RETURN 1;",
            |_stmt: &str| {
                fired_hook.store(
                    control_hook.cancel_running(),
                    std::sync::atomic::Ordering::SeqCst,
                );
            },
        );

        assert!(
            fired.load(std::sync::atomic::Ordering::SeqCst),
            "cancel_running must return true inside record_dispatched, proving publish_pending \
             already ran for the active-transaction path too (Phase 6 Slice 4c, Story 5)"
        );
        // The token was fired before `begin_running`/`execute_active_statement` ever ran, so the
        // statement observes an already-cancelled token on its own first check.
        assert!(
            matches!(outcome, LineOutcome::Continue(RecoverableFailure::Occurred)),
            "the statement's own token was fired before execution began, so it must report as a \
             recoverable failure, not a rendered result"
        );

        backend.rollback_transaction();
        drop(backend);
        drop(database);
        authority.checked_cleanup().unwrap();
    }

    /// Phase 6 Slice 4c, Story 5 (AC5, the terminal-claim-race resolution itself): forces
    /// the exact race flagged in review -- a `cancel_running` call that wins the
    /// mutex-serialized claim *after* `Backend::execute_active_statement` has already returned `Ok`,
    /// but *before* `dispatch_line` calls into `finalize_active_transaction_statement` -- then calls
    /// that real production function directly (not a reimplementation of its logic) with the outcome
    /// and the now-lost-race registry, so a regression that made it start consulting the race result
    /// would fail this test. This cannot be driven through `dispatch_line` itself --
    /// `record_dispatched`, its only test seam, fires before `begin_running`, too early for this
    /// window -- nor through a genuinely racing thread, which would be nondeterministic. Proves: even
    /// though the registry lost the race, `finalize_active_transaction_statement` still reports the
    /// real `Ok` as a rendered success, and the mutation it produced is still live in the
    /// (unpoisoned) transaction. (Phase 6 Slice 5, Story 9: drives the transaction through
    /// `EmbeddedBackend` directly -- `backend.begin_transaction()`/`execute_active_statement()`,
    /// exactly the production methods `dispatch_line` itself now calls -- and reads the still-open
    /// transaction back via the test-only `with_transaction`, since the transaction is no longer a
    /// value this test can hold or borrow directly.)
    #[test]
    fn active_transaction_race_lost_after_success_still_reports_ok_and_leaves_mutation_live() {
        let mut captured_out = CapturingOutput::default();
        let (authority, _path) = temporary_database_target("dispatch-active-txn-race");
        let db = create_storage_database(&authority);
        drop(db);
        let database = open_database(&authority);
        let backend = embedded_backend::EmbeddedBackend::new(database.handle());
        let control = statement_control::ControlRegistry::new();
        assert!(!backend.transaction_is_active());
        backend.begin_transaction().unwrap();

        let (generation, cancel) = control.publish_pending();
        assert!(control.begin_running(generation));

        const STATEMENT: &str = "CREATE (:T {v: 1})";
        let outcome = backend.execute_active_statement(
            STATEMENT,
            &cancel,
            PresentationOptions::new(FormatSelection::Table),
            &discard_tap(),
        );
        assert!(
            outcome.is_ok(),
            "the create must succeed before the simulated race"
        );

        // Simulate a SIGINT that wins the mutex-serialized claim in exactly the window
        // `dispatch_line` leaves open between the engine returning `Ok` and its own call into
        // `finalize_active_transaction_statement`.
        assert!(
            control.cancel_running(),
            "cancel_running must still succeed here: the registry is still Running, exactly the \
             flagged race window"
        );

        // The real production decision, not a hand-written reassertion of it: if `dispatch_line`
        // ever regressed to consulting the registry race, this call -- which internally calls the
        // same `publish_terminal` the lost race above already poisoned toward `false` -- is the one
        // that would catch it.
        let finalized = finalize_active_transaction_statement(
            &control,
            generation,
            outcome,
            STATEMENT,
            SourceContext::TOP_LEVEL,
            std::time::Duration::ZERO,
            grax_cli::TimingSelection::Off,
            &mut captured_out,
        );
        assert!(
            matches!(finalized, Ok(RecoverableFailure::None)),
            "a real Ok must still report as a rendered success even though the registry lost the \
             race"
        );

        // The mutation is genuinely present in the still-open, unpoisoned transaction -- the exact
        // mismatch the division review flagged would instead show no row here after a "cancelled"
        // display.
        let readback = backend
            .with_transaction(|txn| {
                txn.run("MATCH (n:T) RETURN n.v", std::collections::HashMap::new())
            })
            .unwrap_or_else(|e| panic!("the transaction must remain unpoisoned: {e}"));
        assert_eq!(
            readback.rows.len(),
            1,
            "the CREATE's mutation must still be visible to a later statement in the same \
             transaction, got: {readback:?}"
        );

        backend.rollback_transaction();
        drop(readback);
        drop(backend);
        drop(database);
        authority.checked_cleanup().unwrap();
    }

    /// Phase 6 Slice 4a, Story 1 (AC5): a *real* `:schema` failure -- not merely `:schema extra`'s
    /// rejection, which never reaches `Database::schema()` at all -- is reported and leaves the
    /// shell usable. Forced deterministically by capping `max_open_read_txns` at 1 and holding that
    /// one counted read-snapshot slot open across the `:schema` dispatch, so `schema()`'s internal
    /// `snapshot_read()` call fails with `StorageError::Busy`; releasing the held slot afterward and
    /// dispatching a further statement proves recovery. The background index scheduler is stopped
    /// and joined immediately after construction (the same precedent
    /// `crates/grax/tests/embedded_gate.rs` already establishes) -- otherwise its own periodic tick
    /// can transiently open a counted read snapshot of its own and race for the single available
    /// slot against this test's own `begin_read()`, making the test flaky rather than deterministic.
    #[test]
    fn schema_command_reports_and_recovers_from_a_real_read_admission_failure() {
        let mut captured_out = CapturingOutput::default();
        let (authority, _path) = temporary_database_target("schema-real-admission-failure");
        let database = create_database_with_limits(
            &authority,
            grax::WriteLimits {
                max_open_read_txns: 1,
                ..grax::WriteLimits::default()
            },
        );
        database.handle().begin_shutdown();
        database.handle().join().unwrap();
        let backend = embedded_backend::EmbeddedBackend::new(database.handle());
        let control = statement_control::ControlRegistry::new();

        let held = database.handle().storage().begin_read().unwrap();

        let mut state = shell_state::PersistentShellState::new();
        let outcome = dispatch_line(
            &mut shell_state::ShellSession::new(
                &control,
                &backend,
                &mut state,
                &mut captured_out,
                &discard_tap(),
            ),
            SourceContext::TOP_LEVEL,
            ":schema",
            |_| {},
        );
        assert!(
            matches!(outcome, LineOutcome::Continue(RecoverableFailure::Occurred)),
            "a real schema() failure must be a recoverable Continue, not Exit"
        );

        drop(held);

        let mut state = shell_state::PersistentShellState::new();
        let outcome = dispatch_line(
            &mut shell_state::ShellSession::new(
                &control,
                &backend,
                &mut state,
                &mut captured_out,
                &discard_tap(),
            ),
            SourceContext::TOP_LEVEL,
            "RETURN 1;",
            |_| {},
        );
        assert!(
            matches!(outcome, LineOutcome::Continue(RecoverableFailure::None)),
            "the shell must still execute a further statement after the schema() failure"
        );

        drop(backend);
        drop(database);
        authority.checked_cleanup().unwrap();
    }

    /// Phase 6 Slice 4b: a *real* `:index-job` failure (a genuine `Database::index_job()` error,
    /// not one of AC4's job-id argument-validation shapes) is reported and leaves the shell usable
    /// -- mirrors `indexes_command_reports_and_recovers_from_a_real_read_admission_failure`
    /// exactly, including the scheduler stop-and-join fix already proven necessary for that test.
    #[test]
    fn index_job_command_reports_and_recovers_from_a_real_read_admission_failure() {
        let mut captured_out = CapturingOutput::default();
        let (authority, _path) = temporary_database_target("index-job-real-admission-failure");
        let database = create_database_with_limits(
            &authority,
            grax::WriteLimits {
                max_open_read_txns: 1,
                ..grax::WriteLimits::default()
            },
        );
        database.handle().begin_shutdown();
        database.handle().join().unwrap();
        let backend = embedded_backend::EmbeddedBackend::new(database.handle());
        let control = statement_control::ControlRegistry::new();

        let held = database.handle().storage().begin_read().unwrap();

        let mut state = shell_state::PersistentShellState::new();
        let outcome = dispatch_line(
            &mut shell_state::ShellSession::new(
                &control,
                &backend,
                &mut state,
                &mut captured_out,
                &discard_tap(),
            ),
            SourceContext::TOP_LEVEL,
            ":index-job 1",
            |_| {},
        );
        assert!(
            matches!(outcome, LineOutcome::Continue(RecoverableFailure::Occurred)),
            "a real index_job() failure must be a recoverable Continue, not Exit"
        );

        drop(held);

        let mut state = shell_state::PersistentShellState::new();
        let outcome = dispatch_line(
            &mut shell_state::ShellSession::new(
                &control,
                &backend,
                &mut state,
                &mut captured_out,
                &discard_tap(),
            ),
            SourceContext::TOP_LEVEL,
            "RETURN 1;",
            |_| {},
        );
        assert!(
            matches!(outcome, LineOutcome::Continue(RecoverableFailure::None)),
            "the shell must still execute a further statement after the index_job() failure"
        );

        drop(backend);
        drop(database);
        authority.checked_cleanup().unwrap();
    }

    /// Phase 6 Slice 4a, Story 2 (AC5): a *real* `:indexes` failure is reported and leaves the
    /// shell usable -- mirrors
    /// `schema_command_reports_and_recovers_from_a_real_read_admission_failure` exactly, including
    /// the scheduler stop-and-join fix already proven necessary for that test.
    #[test]
    fn indexes_command_reports_and_recovers_from_a_real_read_admission_failure() {
        let mut captured_out = CapturingOutput::default();
        let (authority, _path) = temporary_database_target("indexes-real-admission-failure");
        let database = create_database_with_limits(
            &authority,
            grax::WriteLimits {
                max_open_read_txns: 1,
                ..grax::WriteLimits::default()
            },
        );
        database.handle().begin_shutdown();
        database.handle().join().unwrap();
        let backend = embedded_backend::EmbeddedBackend::new(database.handle());
        let control = statement_control::ControlRegistry::new();

        let held = database.handle().storage().begin_read().unwrap();

        let mut state = shell_state::PersistentShellState::new();
        let outcome = dispatch_line(
            &mut shell_state::ShellSession::new(
                &control,
                &backend,
                &mut state,
                &mut captured_out,
                &discard_tap(),
            ),
            SourceContext::TOP_LEVEL,
            ":indexes",
            |_| {},
        );
        assert!(
            matches!(outcome, LineOutcome::Continue(RecoverableFailure::Occurred)),
            "a real indexes() failure must be a recoverable Continue, not Exit"
        );

        drop(held);

        let mut state = shell_state::PersistentShellState::new();
        let outcome = dispatch_line(
            &mut shell_state::ShellSession::new(
                &control,
                &backend,
                &mut state,
                &mut captured_out,
                &discard_tap(),
            ),
            SourceContext::TOP_LEVEL,
            "RETURN 1;",
            |_| {},
        );
        assert!(
            matches!(outcome, LineOutcome::Continue(RecoverableFailure::None)),
            "the shell must still execute a further statement after the indexes() failure"
        );

        drop(backend);
        drop(database);
        authority.checked_cleanup().unwrap();
    }

    /// AC7 (Story 9): `shutdown_and_exit` drains the slot (`take_and_join`) before returning. The
    /// proof: a worker handle is stored in the slot, then `shutdown_and_exit` is called. After it
    /// returns the slot must be empty. If the drain were removed, the handle would remain in the
    /// slot and the assertion would fail. The sequential call order (`take_and_join` before
    /// `backend.shutdown()`) is a code-level invariant verified by reading the function body.
    #[test]
    fn shutdown_drains_slot_before_joining_scheduler() {
        let mut captured_out = CapturingOutput::default();
        use std::sync::mpsc;

        let (authority, _path) = temporary_database_target("shutdown-drain");
        let db = create_storage_database(&authority);
        drop(db);
        let database = open_database(&authority);
        let backend = embedded_backend::EmbeddedBackend::new(database.handle());
        let control = statement_control::ControlRegistry::new();

        let (tx, rx) = mpsc::channel::<()>();
        let handle: std::thread::JoinHandle<embedded_backend::WorkerOutcome> =
            std::thread::spawn(move || {
                rx.recv().unwrap(); // block until released
                embedded_backend::WorkerOutcome::CancellationWon
            });

        let mut slot = embedded_backend::WorkerSlot::new();
        slot.store(handle);

        // Release the gate from a background thread so take_and_join can unblock and complete.
        std::thread::spawn(move || {
            tx.send(()).unwrap();
        });

        let _ = shutdown_and_exit(&control, &mut slot, &backend, &mut captured_out);

        assert!(
            slot.take_and_join().is_none(),
            "slot must be empty after shutdown_and_exit returns: drain must have been called"
        );

        drop(backend);

        drop(database);

        authority.checked_cleanup().unwrap();
    }

    /// Phase 6 Slice 5, Story 17 (AC4): `shutdown_after_incomplete_input` genuinely calls
    /// `Backend::shutdown` and drains the worker slot -- not merely something that happens to be
    /// true because the process later exits or `IndexScheduler`'s own `Drop` eventually tears things
    /// down anyway. Unlike the real-process test in `tests/local_open_dispatch.rs` (which can only
    /// observe that the process exits and the write is absent after reopening, not *why*), this
    /// in-process test holds `database` alive across the call and asserts its `scheduler_state()`
    /// transition directly: if `backend.shutdown()` were ever removed from this function's body,
    /// the scheduler would still be `Running` when this test checks it, not `Stopped`. The slot
    /// holds a real gated worker handle (mirroring `shutdown_drains_slot_before_joining_scheduler`'s
    /// own setup), not an empty one -- an empty slot would make the drain assertion vacuous, since
    /// `take_and_join()` on nothing already returns `None` whether or not draining ever ran.
    #[test]
    fn shutdown_after_incomplete_input_stops_the_scheduler_and_drains_the_slot() {
        let mut captured_out = CapturingOutput::default();
        use std::sync::mpsc;

        let (authority, _path) = temporary_database_target("shutdown-after-incomplete-input");
        let db = create_storage_database(&authority);
        drop(db);
        let database = open_database(&authority);
        let backend = embedded_backend::EmbeddedBackend::new(database.handle());
        let control = statement_control::ControlRegistry::new();

        let (tx, rx) = mpsc::channel::<()>();
        let handle: std::thread::JoinHandle<embedded_backend::WorkerOutcome> =
            std::thread::spawn(move || {
                rx.recv().unwrap(); // block until released
                embedded_backend::WorkerOutcome::CancellationWon
            });
        let mut slot = embedded_backend::WorkerSlot::new();
        slot.store(handle);

        // Release the gate from a background thread so take_and_join can unblock and complete.
        std::thread::spawn(move || {
            tx.send(()).unwrap();
        });

        assert_eq!(
            database.handle().scheduler_state(),
            grax::SchedulerState::Running
        );

        let code =
            shutdown_after_incomplete_input(&control, &mut slot, &backend, &mut captured_out);

        assert_eq!(code, ExitCode::FAILURE);
        assert_eq!(
            database.handle().scheduler_state(),
            grax::SchedulerState::Stopped
        );
        assert!(
            slot.take_and_join().is_none(),
            "slot must be empty after shutdown_after_incomplete_input returns: drain must have \
             been called on the real handle stored above"
        );

        drop(backend);
        drop(database);
        authority.checked_cleanup().unwrap();
    }

    // Phase 6 Slice 5, Story 23: drive the shared dispatcher through a second, minimal `Backend`
    // implementation touching no `grax::Database`/`Session`/`WriteTxn` at all -- proving the
    // dispatcher's own behavior is fully determined by the `Backend` trait's contract, not by
    // anything embedded-specific leaking past it.

    #[test]
    fn dispatch_line_idle_statement_drives_test_backend_and_reports_success() {
        let mut captured_out = CapturingOutput::default();
        let backend = TestBackend::new();
        backend.set_idle_outcome(embedded_backend::WorkerOutcome::Rendered(
            RenderedStatement::new("mock-rendered-table".to_string()),
        ));
        let control = statement_control::ControlRegistry::new();
        let mut state = shell_state::PersistentShellState::new();
        let tap = discard_tap();
        let mut session =
            shell_state::ShellSession::new(&control, &backend, &mut state, &mut captured_out, &tap);

        let outcome = dispatch_line(&mut session, SourceContext::TOP_LEVEL, "RETURN 1;", |_| {});

        assert!(matches!(
            outcome,
            LineOutcome::Continue(RecoverableFailure::None)
        ));
        assert_eq!(
            backend.calls(),
            vec![
                "admit_statement(\"RETURN 1\")".to_string(),
                "transaction_is_active()".to_string(),
                "execute_idle_statement(\"RETURN 1\")".to_string()
            ]
        );
    }

    #[test]
    fn dispatch_line_transaction_lifecycle_drives_test_backend() {
        let mut captured_out = CapturingOutput::default();
        let backend = TestBackend::new();
        let control = statement_control::ControlRegistry::new();
        let mut state = shell_state::PersistentShellState::new();
        let tap = discard_tap();
        let mut session =
            shell_state::ShellSession::new(&control, &backend, &mut state, &mut captured_out, &tap);

        backend.set_begin_result(Ok(()));
        let begin_outcome = dispatch_line(&mut session, SourceContext::TOP_LEVEL, ":begin", |_| {});
        assert!(matches!(
            begin_outcome,
            LineOutcome::Continue(RecoverableFailure::None)
        ));

        backend.set_active_result(Ok(RenderedStatement::new(
            "mock-active-rendered".to_string(),
        )));
        let statement_outcome =
            dispatch_line(&mut session, SourceContext::TOP_LEVEL, "RETURN 1;", |_| {});
        assert!(matches!(
            statement_outcome,
            LineOutcome::Continue(RecoverableFailure::None)
        ));

        backend.set_commit_result(Ok(()));
        let commit_outcome =
            dispatch_line(&mut session, SourceContext::TOP_LEVEL, ":commit", |_| {});
        assert!(matches!(
            commit_outcome,
            LineOutcome::Continue(RecoverableFailure::None)
        ));

        assert_eq!(
            backend.calls(),
            vec![
                "transaction_capable()".to_string(),
                "transaction_is_active()".to_string(),
                "begin_transaction()".to_string(),
                "admit_statement(\"RETURN 1\")".to_string(),
                "transaction_is_active()".to_string(),
                "execute_active_statement(\"RETURN 1\")".to_string(),
                "transaction_capable()".to_string(),
                "transaction_is_active()".to_string(),
                "commit_transaction()".to_string(),
            ],
            "a statement dispatched while the mock reports an active transaction must reach \
             execute_active_statement, never execute_idle_statement"
        );
    }

    #[test]
    fn dispatch_line_transaction_misuse_is_rejected_before_reaching_test_backend() {
        let mut captured_out = CapturingOutput::default();
        let backend = TestBackend::new();
        let control = statement_control::ControlRegistry::new();
        let mut state = shell_state::PersistentShellState::new();
        let tap = discard_tap();
        let mut session =
            shell_state::ShellSession::new(&control, &backend, &mut state, &mut captured_out, &tap);

        // :commit and :rollback with nothing active are rejected by dispatch_line's own guard,
        // before ever calling a Backend method that would need a configured response.
        let commit_outcome =
            dispatch_line(&mut session, SourceContext::TOP_LEVEL, ":commit", |_| {});
        assert!(matches!(
            commit_outcome,
            LineOutcome::Continue(RecoverableFailure::Occurred)
        ));
        let rollback_outcome =
            dispatch_line(&mut session, SourceContext::TOP_LEVEL, ":rollback", |_| {});
        assert!(matches!(
            rollback_outcome,
            LineOutcome::Continue(RecoverableFailure::Occurred)
        ));

        // A nested :begin (while already active) is rejected the same way -- round 2 review
        // finding: the plan claimed this case was already covered here; it was not, until now.
        backend.set_begin_result(Ok(()));
        let begin_outcome = dispatch_line(&mut session, SourceContext::TOP_LEVEL, ":begin", |_| {});
        assert!(matches!(
            begin_outcome,
            LineOutcome::Continue(RecoverableFailure::None)
        ));
        let nested_begin_outcome =
            dispatch_line(&mut session, SourceContext::TOP_LEVEL, ":begin", |_| {});
        assert!(matches!(
            nested_begin_outcome,
            LineOutcome::Continue(RecoverableFailure::Occurred)
        ));

        assert_eq!(
            backend.calls(),
            vec![
                "transaction_capable()".to_string(),
                "transaction_is_active()".to_string(),
                "transaction_capable()".to_string(),
                "transaction_is_active()".to_string(),
                "transaction_capable()".to_string(),
                "transaction_is_active()".to_string(),
                "begin_transaction()".to_string(),
                "transaction_capable()".to_string(),
                "transaction_is_active()".to_string(),
            ],
            "only the guard checks themselves may reach the mock for a rejected misuse; \
             begin_transaction/commit_transaction/rollback_transaction must never be called for a \
             misuse dispatch_line rejects itself, and the nested :begin must not call \
             begin_transaction a second time"
        );
    }

    /// Phase 6 Slice 5, sub-slice 5b, Story 3 (AC3): an incapable backend's `:begin`/`:commit`/
    /// `:rollback` each report a recoverable failure and touch no transaction-state method at all --
    /// not even `transaction_is_active`, proving the capability check truly precedes every other
    /// transaction guard rather than merely preceding `begin_transaction` itself. This module has no
    /// stderr-capture mechanism, so the exact message a real process would print is proven instead
    /// against `transaction_capability_diagnostic` directly -- the single function every one of these
    /// three dispatch arms calls to produce the string passed verbatim to `write_line_err(&format!(
    /// "error: {message}"))`, so asserting its return value here is asserting the exact production
    /// text, not a proxy for it. Sub-slice 5b Story 20 re-proves this same exact behavior against a real,
    /// live HTTP backend process, not as the first place the exact text is checked.
    #[test]
    fn transaction_control_on_an_incapable_backend_reports_the_exact_message_and_touches_no_transaction_state(
    ) {
        let mut captured_out = CapturingOutput::default();
        assert_eq!(
            transaction_capability_diagnostic(false),
            Some("transactions require embedded mode (`grax open`)")
        );
        assert_eq!(transaction_capability_diagnostic(true), None);

        let backend = TestBackend::new();
        backend.set_transaction_capable(false);
        let control = statement_control::ControlRegistry::new();
        let mut state = shell_state::PersistentShellState::new();
        let tap = discard_tap();
        let mut session =
            shell_state::ShellSession::new(&control, &backend, &mut state, &mut captured_out, &tap);

        for command in [":begin", ":commit", ":rollback"] {
            let outcome = dispatch_line(&mut session, SourceContext::TOP_LEVEL, command, |_| {});
            assert!(
                matches!(outcome, LineOutcome::Continue(RecoverableFailure::Occurred)),
                "{command} against an incapable backend must be a recoverable failure"
            );
        }

        assert_eq!(
            backend.calls(),
            vec![
                "transaction_capable()".to_string(),
                "transaction_capable()".to_string(),
                "transaction_capable()".to_string(),
            ],
            "an incapable backend's :begin/:commit/:rollback must call only transaction_capable -- \
             never begin_transaction/commit_transaction/rollback_transaction/transaction_is_active"
        );
    }

    /// Phase 6 Slice 5, sub-slice 5b, Story 4 (AC4, dispatcher-hook half): a statement the backend's
    /// `admit_statement` rejects never reaches transaction routing or execution of any kind --
    /// proven against a `TestBackend` double, not yet against any real classification policy
    /// (Story 5's own scope). Covers both a literal statement and both index-DDL sugar forms
    /// (`:create-index`/`:drop-index`), so a synthesized statement is proven to pass through the
    /// identical admission gate as literal text, not a separate path. A direct,
    /// pre-dispatch `admit_statement` call additionally proves the exact configured message is the
    /// value this module's own `write_line_err(&format!("error: {message}"))` call would print
    /// verbatim -- that call site performs no transformation on the `Err` payload, so this is the
    /// closest available proof of the exact text given this module has no stderr-capture mechanism.
    #[test]
    fn a_rejected_statement_never_reaches_transaction_routing_or_execution() {
        let mut captured_out = CapturingOutput::default();
        let probe = TestBackend::new();
        probe.set_admission_error("rejected for test");
        assert_eq!(
            probe.admit_statement("probe"),
            Err("rejected for test".to_string())
        );

        for (line, expected_admit_call) in [
            ("RETURN 1;", "admit_statement(\"RETURN 1\")"),
            (
                ":create-index Person name",
                "admit_statement(\"CREATE INDEX ON :Person(name)\")",
            ),
            (
                ":drop-index Person name",
                "admit_statement(\"DROP INDEX ON :Person(name)\")",
            ),
        ] {
            let backend = TestBackend::new();
            backend.set_admission_error("rejected for test");
            let control = statement_control::ControlRegistry::new();
            let mut state = shell_state::PersistentShellState::new();
            let tap = discard_tap();
            let mut session = shell_state::ShellSession::new(
                &control,
                &backend,
                &mut state,
                &mut captured_out,
                &tap,
            );

            let outcome = dispatch_line(&mut session, SourceContext::TOP_LEVEL, line, |_| {});
            assert!(
                matches!(outcome, LineOutcome::Continue(RecoverableFailure::Occurred)),
                "{line:?} rejected by admit_statement must be a recoverable failure"
            );

            assert_eq!(
                backend.calls(),
                vec![expected_admit_call.to_string()],
                "{line:?} must call only admit_statement -- never transaction_is_active, \
                 execute_idle_statement, or execute_active_statement, whether the rejected \
                 statement is literal or synthesized sugar"
            );
        }
    }

    #[test]
    fn dispatch_line_schema_drives_test_backend_and_reports_success() {
        let mut captured_out = CapturingOutput::default();
        let backend = TestBackend::new();
        backend.set_schema_result(Ok(grax_wire::WireSchemaResponse {
            format_version: grax_wire::WireVersion::CURRENT,
            labels: vec!["Person".to_string()],
            relationship_types: vec![],
            property_keys: vec!["name".to_string()],
        }));
        let control = statement_control::ControlRegistry::new();
        let mut state = shell_state::PersistentShellState::new();
        let tap = discard_tap();
        let mut session =
            shell_state::ShellSession::new(&control, &backend, &mut state, &mut captured_out, &tap);

        let outcome = dispatch_line(&mut session, SourceContext::TOP_LEVEL, ":schema", |_| {});

        assert!(matches!(
            outcome,
            LineOutcome::Continue(RecoverableFailure::None)
        ));
        assert_eq!(backend.calls(), vec!["schema()".to_string()]);
    }

    #[test]
    fn dispatch_line_indexes_drives_test_backend_and_reports_success() {
        let mut captured_out = CapturingOutput::default();
        let backend = TestBackend::new();
        backend.set_indexes_result(Ok(grax_wire::WireIndexList {
            format_version: grax_wire::WireVersion::CURRENT,
            indexes: vec![],
        }));
        let control = statement_control::ControlRegistry::new();
        let mut state = shell_state::PersistentShellState::new();
        let tap = discard_tap();
        let mut session =
            shell_state::ShellSession::new(&control, &backend, &mut state, &mut captured_out, &tap);

        let outcome = dispatch_line(&mut session, SourceContext::TOP_LEVEL, ":indexes", |_| {});

        assert!(matches!(
            outcome,
            LineOutcome::Continue(RecoverableFailure::None)
        ));
        assert_eq!(backend.calls(), vec!["indexes()".to_string()]);
    }

    #[test]
    fn dispatch_line_index_job_drives_test_backend_for_found_and_not_found() {
        let mut captured_out = CapturingOutput::default();
        let backend = TestBackend::new();
        let control = statement_control::ControlRegistry::new();
        let mut state = shell_state::PersistentShellState::new();
        let tap = discard_tap();
        let mut session =
            shell_state::ShellSession::new(&control, &backend, &mut state, &mut captured_out, &tap);

        backend.set_index_job_result(Ok(Some(grax_wire::WireIndexJob {
            format_version: grax_wire::WireVersion::CURRENT,
            job_id: 1,
            kind: grax_wire::WireJobKind::Create,
            index_id: 1,
            generation: 1,
            label: "Person".to_string(),
            property: "name".to_string(),
            state: grax_wire::WireIndexJobState::Online,
            error: None,
            progress: None,
        })));
        let found_outcome = dispatch_line(
            &mut session,
            SourceContext::TOP_LEVEL,
            ":index-job 1",
            |_| {},
        );
        assert!(matches!(
            found_outcome,
            LineOutcome::Continue(RecoverableFailure::None)
        ));

        backend.set_index_job_result(Ok(None));
        let not_found_outcome = dispatch_line(
            &mut session,
            SourceContext::TOP_LEVEL,
            ":index-job 2",
            |_| {},
        );
        assert!(matches!(
            not_found_outcome,
            LineOutcome::Continue(RecoverableFailure::Occurred)
        ));

        assert_eq!(
            backend.calls(),
            vec!["index_job(1)".to_string(), "index_job(2)".to_string()]
        );
    }

    #[test]
    fn dispatch_line_create_index_sugar_drives_test_backend_with_synthesized_statement() {
        let mut captured_out = CapturingOutput::default();
        let backend = TestBackend::new();
        backend.set_idle_outcome(embedded_backend::WorkerOutcome::Rendered(
            RenderedStatement::new("mock-ddl-rendered".to_string()),
        ));
        let control = statement_control::ControlRegistry::new();
        let mut state = shell_state::PersistentShellState::new();
        let tap = discard_tap();
        let mut session =
            shell_state::ShellSession::new(&control, &backend, &mut state, &mut captured_out, &tap);

        let outcome = dispatch_line(
            &mut session,
            SourceContext::TOP_LEVEL,
            ":create-index Person name",
            |_| {},
        );

        assert!(matches!(
            outcome,
            LineOutcome::Continue(RecoverableFailure::None)
        ));
        assert_eq!(
            backend.calls(),
            vec![
                "admit_statement(\"CREATE INDEX ON :Person(name)\")".to_string(),
                "transaction_is_active()".to_string(),
                "execute_idle_statement(\"CREATE INDEX ON :Person(name)\")".to_string()
            ],
            "the synthesized DDL sugar statement must reach execute_idle_statement exactly like \
             literal statement text does -- the same shared dispatch, through the same trait"
        );
    }

    #[test]
    fn dispatch_line_drop_index_sugar_drives_test_backend_with_synthesized_statement() {
        let mut captured_out = CapturingOutput::default();
        let backend = TestBackend::new();
        backend.set_idle_outcome(embedded_backend::WorkerOutcome::Rendered(
            RenderedStatement::new("mock-ddl-rendered".to_string()),
        ));
        let control = statement_control::ControlRegistry::new();
        let mut state = shell_state::PersistentShellState::new();
        let tap = discard_tap();
        let mut session =
            shell_state::ShellSession::new(&control, &backend, &mut state, &mut captured_out, &tap);

        let outcome = dispatch_line(
            &mut session,
            SourceContext::TOP_LEVEL,
            ":drop-index Person name",
            |_| {},
        );

        assert!(matches!(
            outcome,
            LineOutcome::Continue(RecoverableFailure::None)
        ));
        assert_eq!(
            backend.calls(),
            vec![
                "admit_statement(\"DROP INDEX ON :Person(name)\")".to_string(),
                "transaction_is_active()".to_string(),
                "execute_idle_statement(\"DROP INDEX ON :Person(name)\")".to_string()
            ]
        );
    }

    /// Phase 6 Slice 6b, Story 2 (AC1): a bare `:explain`, or `:explain` followed only by
    /// whitespace, must be rejected before any statement is ever pushed into the accumulator -- no
    /// backend call at all, mirroring `:connect`/`:open`/`:source`'s own "requires a ..."
    /// pre-dispatch rejections.
    #[test]
    fn dispatch_line_explain_sugar_rejects_empty_input_before_dispatch() {
        let mut captured_out = CapturingOutput::default();
        for line in [":explain", ":explain "] {
            let backend = TestBackend::new();
            let control = statement_control::ControlRegistry::new();
            let mut state = shell_state::PersistentShellState::new();
            let tap = discard_tap();
            let mut session = shell_state::ShellSession::new(
                &control,
                &backend,
                &mut state,
                &mut captured_out,
                &tap,
            );

            let outcome = dispatch_line(&mut session, SourceContext::TOP_LEVEL, line, |_| {});

            assert!(
                matches!(outcome, LineOutcome::Continue(RecoverableFailure::Occurred)),
                "{line:?} with no query must be a recoverable failure"
            );
            assert_eq!(
                backend.calls(),
                Vec::<String>::new(),
                "{line:?} with no query must reach no backend method at all"
            );
        }
    }

    /// Phase 6 Slice 6b, Story 3 (AC5's own sugar-mechanism half, not its transaction-contract half
    /// -- that is proven end-to-end in `local_open_dispatch.rs`): the mirror of the `:explain` test
    /// above for `:profile`.
    #[test]
    fn dispatch_line_profile_sugar_rejects_empty_input_before_dispatch() {
        let mut captured_out = CapturingOutput::default();
        for line in [":profile", ":profile "] {
            let backend = TestBackend::new();
            let control = statement_control::ControlRegistry::new();
            let mut state = shell_state::PersistentShellState::new();
            let tap = discard_tap();
            let mut session = shell_state::ShellSession::new(
                &control,
                &backend,
                &mut state,
                &mut captured_out,
                &tap,
            );

            let outcome = dispatch_line(&mut session, SourceContext::TOP_LEVEL, line, |_| {});

            assert!(
                matches!(outcome, LineOutcome::Continue(RecoverableFailure::Occurred)),
                "{line:?} with no query must be a recoverable failure"
            );
            assert_eq!(
                backend.calls(),
                Vec::<String>::new(),
                "{line:?} with no query must reach no backend method at all"
            );
        }
    }

    /// Phase 6 Slice 6b, Story 2 (AC1): for both a read- and a write-shaped query, `:explain <query>`
    /// must reach the exact same `admit_statement`/`transaction_is_active`/`execute_idle_statement`
    /// call sequence, with the exact same synthesized executable string, that a literal
    /// `EXPLAIN <query>` prefix already reaches -- direct proof that the sugar arm is a pure text
    /// synthesis over the identical shared dispatch seam, not a second implementation that merely
    /// happens to agree.
    #[test]
    fn dispatch_line_explain_sugar_synthesizes_and_dispatches_identically_to_literal_prefix() {
        let mut captured_out = CapturingOutput::default();
        for query in ["MATCH (n) RETURN n", "CREATE (n:Person) RETURN n"] {
            let literal_backend = TestBackend::new();
            literal_backend.set_idle_outcome(embedded_backend::WorkerOutcome::Rendered(
                RenderedStatement::new("mock-plan-rendered".to_string()),
            ));
            let literal_control = statement_control::ControlRegistry::new();
            let mut literal_state = shell_state::PersistentShellState::new();
            let tap = discard_tap();
            let mut literal_session = shell_state::ShellSession::new(
                &literal_control,
                &literal_backend,
                &mut literal_state,
                &mut captured_out,
                &tap,
            );
            let literal_outcome = dispatch_line(
                &mut literal_session,
                SourceContext::TOP_LEVEL,
                &format!("EXPLAIN {query};"),
                |_| {},
            );

            let sugar_backend = TestBackend::new();
            sugar_backend.set_idle_outcome(embedded_backend::WorkerOutcome::Rendered(
                RenderedStatement::new("mock-plan-rendered".to_string()),
            ));
            let sugar_control = statement_control::ControlRegistry::new();
            let mut sugar_state = shell_state::PersistentShellState::new();
            let tap = discard_tap();
            let mut sugar_session = shell_state::ShellSession::new(
                &sugar_control,
                &sugar_backend,
                &mut sugar_state,
                &mut captured_out,
                &tap,
            );
            let sugar_outcome = dispatch_line(
                &mut sugar_session,
                SourceContext::TOP_LEVEL,
                &format!(":explain {query};"),
                |_| {},
            );

            assert!(
                matches!(
                    literal_outcome,
                    LineOutcome::Continue(RecoverableFailure::None)
                ),
                "literal EXPLAIN of {query:?} must succeed"
            );
            assert!(
                matches!(
                    sugar_outcome,
                    LineOutcome::Continue(RecoverableFailure::None)
                ),
                ":explain sugar of {query:?} must succeed identically"
            );
            assert_eq!(
                sugar_backend.calls(),
                literal_backend.calls(),
                ":explain sugar over {query:?} must reach the backend through the exact same calls \
                 as a literal EXPLAIN prefix"
            );
        }
    }

    /// Phase 6 Slice 6b, Story 3 (AC5's own sugar-mechanism half): the mirror of the `:explain`
    /// identity test above for `:profile`/`PROFILE`.
    #[test]
    fn dispatch_line_profile_sugar_synthesizes_and_dispatches_identically_to_literal_prefix() {
        let mut captured_out = CapturingOutput::default();
        for query in ["MATCH (n) RETURN n", "CREATE (n:Person) RETURN n"] {
            let literal_backend = TestBackend::new();
            literal_backend.set_idle_outcome(embedded_backend::WorkerOutcome::Rendered(
                RenderedStatement::new("mock-profile-rendered".to_string()),
            ));
            let literal_control = statement_control::ControlRegistry::new();
            let mut literal_state = shell_state::PersistentShellState::new();
            let tap = discard_tap();
            let mut literal_session = shell_state::ShellSession::new(
                &literal_control,
                &literal_backend,
                &mut literal_state,
                &mut captured_out,
                &tap,
            );
            let literal_outcome = dispatch_line(
                &mut literal_session,
                SourceContext::TOP_LEVEL,
                &format!("PROFILE {query};"),
                |_| {},
            );

            let sugar_backend = TestBackend::new();
            sugar_backend.set_idle_outcome(embedded_backend::WorkerOutcome::Rendered(
                RenderedStatement::new("mock-profile-rendered".to_string()),
            ));
            let sugar_control = statement_control::ControlRegistry::new();
            let mut sugar_state = shell_state::PersistentShellState::new();
            let tap = discard_tap();
            let mut sugar_session = shell_state::ShellSession::new(
                &sugar_control,
                &sugar_backend,
                &mut sugar_state,
                &mut captured_out,
                &tap,
            );
            let sugar_outcome = dispatch_line(
                &mut sugar_session,
                SourceContext::TOP_LEVEL,
                &format!(":profile {query};"),
                |_| {},
            );

            assert!(
                matches!(
                    literal_outcome,
                    LineOutcome::Continue(RecoverableFailure::None)
                ),
                "literal PROFILE of {query:?} must succeed"
            );
            assert!(
                matches!(
                    sugar_outcome,
                    LineOutcome::Continue(RecoverableFailure::None)
                ),
                ":profile sugar of {query:?} must succeed identically"
            );
            assert_eq!(
                sugar_backend.calls(),
                literal_backend.calls(),
                ":profile sugar over {query:?} must reach the backend through the exact same calls \
                 as a literal PROFILE prefix"
            );
        }
    }

    #[test]
    fn dispatch_line_quit_drives_test_backend_through_the_shared_shutdown_path() {
        let mut captured_out = CapturingOutput::default();
        let backend = TestBackend::new();
        let control = statement_control::ControlRegistry::new();
        let mut state = shell_state::PersistentShellState::new();
        let tap = discard_tap();
        let mut session =
            shell_state::ShellSession::new(&control, &backend, &mut state, &mut captured_out, &tap);

        // :begin first, so :quit's own shutdown_and_exit call has a real active transaction to
        // roll back -- exercising rollback_transaction with a genuine call, not merely the
        // nothing-active no-op path (round 1 review finding: no existing test called it at all).
        backend.set_begin_result(Ok(()));
        let begin_outcome = dispatch_line(&mut session, SourceContext::TOP_LEVEL, ":begin", |_| {});
        assert!(matches!(
            begin_outcome,
            LineOutcome::Continue(RecoverableFailure::None)
        ));

        backend.set_shutdown_result(Ok(()));
        let quit_outcome = dispatch_line(&mut session, SourceContext::TOP_LEVEL, ":quit", |_| {});

        match quit_outcome {
            LineOutcome::Leave(LeaveReason::CleanQuit, code, RecoverableFailure::None) => {
                assert_eq!(code, ExitCode::SUCCESS);
            }
            _ => panic!(
                "expected Leave(CleanQuit, SUCCESS, None) for :quit, got a different outcome"
            ),
        }

        assert_eq!(
            backend.calls(),
            vec![
                "transaction_capable()".to_string(),
                "transaction_is_active()".to_string(),
                "begin_transaction()".to_string(),
                "rollback_transaction()".to_string(),
                "shutdown()".to_string(),
            ],
            ":quit must drive the shared shutdown path (shutdown_and_exit) through the Backend \
             trait, rolling back the active transaction before shutting down -- not call \
             Backend::shutdown directly, bypassing dispatch_line entirely"
        );
    }

    /// Phase 6 Slice 5, sub-slice 5d, Story 6 (AC7): `:connect`'s own arm constructs the candidate
    /// (a real `RemoteBackend`) BEFORE calling `attempt_switch`; if the OLD backend's own `shutdown()`
    /// then fails inside `attempt_switch`, the already-constructed candidate must never be published --
    /// the old `TestBackend` remains selected, proven by dispatching a second, ordinary statement
    /// through the very same `session` afterward and observing it still reach that same backend.
    #[test]
    fn dispatch_line_connect_refuses_publication_when_old_backend_shutdown_fails() {
        let mut captured_out = CapturingOutput::default();
        let backend = TestBackend::new();
        backend.set_shutdown_result(Err(BackendError::Unsupported("boom".to_string())));
        let control = statement_control::ControlRegistry::new();
        let mut state = shell_state::PersistentShellState::new();
        let tap = discard_tap();
        let mut session =
            shell_state::ShellSession::new(&control, &backend, &mut state, &mut captured_out, &tap);

        let outcome = dispatch_line(
            &mut session,
            SourceContext::TOP_LEVEL,
            ":connect http://198.51.100.1",
            |_| {},
        );
        assert!(
            matches!(outcome, LineOutcome::Continue(RecoverableFailure::Occurred)),
            "a refused switch must stay on the current target (Continue), not leave"
        );

        // The old backend remains selected and usable: dispatch a following statement through the
        // SAME session and confirm it still reaches this same TestBackend instance.
        backend.set_idle_outcome(embedded_backend::WorkerOutcome::Rendered(
            RenderedStatement::new("n\n1\n".to_string()),
        ));
        let next = dispatch_line(&mut session, SourceContext::TOP_LEVEL, "RETURN 1;", |_| {});
        assert!(matches!(
            next,
            LineOutcome::Continue(RecoverableFailure::None)
        ));

        assert_eq!(
            backend.calls(),
            vec![
                "transaction_is_active()".to_string(),
                "rollback_transaction()".to_string(),
                "shutdown()".to_string(),
                "admit_statement(\"RETURN 1\")".to_string(),
                "transaction_is_active()".to_string(),
                "execute_idle_statement(\"RETURN 1\")".to_string(),
            ],
            "expected the refused switch to attempt exactly the guard+coordinator sequence (the \
             already-constructed candidate is never published), then the following statement to \
             reach the SAME backend"
        );
    }

    /// The `:open` mirror of `dispatch_line_connect_refuses_publication_when_old_backend_shutdown_fails`
    /// -- same refusal shape, but the (never-published) candidate is a real embedded database, proving
    /// the refusal path is identical regardless of which concrete `PreparedTarget` variant the doomed
    /// candidate would have been.
    #[test]
    fn dispatch_line_open_refuses_publication_when_old_backend_shutdown_fails() {
        let mut captured_out = CapturingOutput::default();
        let (authority, path) = temporary_database_target("open-refuses-shutdown-failure");
        let db = create_storage_database(&authority);
        drop(db);

        let backend = TestBackend::new();
        backend.set_shutdown_result(Err(BackendError::Unsupported("boom".to_string())));
        let control = statement_control::ControlRegistry::new();
        let mut state = shell_state::PersistentShellState::new();
        let tap = discard_tap();
        let mut session =
            shell_state::ShellSession::new(&control, &backend, &mut state, &mut captured_out, &tap);

        let outcome = dispatch_line(
            &mut session,
            SourceContext::TOP_LEVEL,
            &format!(":open {}", path.to_str().unwrap()),
            |_| {},
        );
        assert!(
            matches!(outcome, LineOutcome::Continue(RecoverableFailure::Occurred)),
            "a refused switch must stay on the current target (Continue), not leave"
        );

        backend.set_idle_outcome(embedded_backend::WorkerOutcome::Rendered(
            RenderedStatement::new("n\n1\n".to_string()),
        ));
        let next = dispatch_line(&mut session, SourceContext::TOP_LEVEL, "RETURN 1;", |_| {});
        assert!(matches!(
            next,
            LineOutcome::Continue(RecoverableFailure::None)
        ));

        assert_eq!(
            backend.calls(),
            vec![
                "transaction_is_active()".to_string(),
                "rollback_transaction()".to_string(),
                "shutdown()".to_string(),
                "admit_statement(\"RETURN 1\")".to_string(),
                "transaction_is_active()".to_string(),
                "execute_idle_statement(\"RETURN 1\")".to_string(),
            ],
            "expected the refused switch to attempt exactly the guard+coordinator sequence (the \
             already-constructed candidate is never published), then the following statement to \
             reach the SAME backend"
        );

        release_session(session);

        drop(backend);

        authority.checked_cleanup().unwrap();
    }

    /// Phase 6 Slice 5, sub-slice 5d, Story 16 (AC6): the SAME `ControlRegistry` survives a real
    /// `:open`, driven through the ACTUAL shared `run_switching_loop` -- the same function
    /// `run_terminal_shell`/`run_command`/`run_plain_shell` call, not a hand-rolled reimplementation
    /// of its shape (round-3 review finding: an earlier revision drove its own copied
    /// `loop { match visit_target(...) { ... } }`, so a regression to the real loop's own
    /// `target = candidate` reassignment step -- e.g. one that replaced `control` or called
    /// `begin_shutdown()` inside `run_switching_loop` itself -- would not have been caught by this
    /// test even though it would still pass). Each residence's own closure returns a `TargetResult`
    /// exactly as `run_terminal_target` does, so the translation from `LineOutcome` to
    /// `TargetResult` is this test's own production code too, not a second copy of it.
    /// A real, completed statement on the OLD residence is followed by a direct, read-only
    /// `ControlRegistry::is_idle()` check (round-2 review finding: `publish_pending` unconditionally
    /// overwrites any previous registration regardless of whether `clear()` ran, so a later
    /// `publish_pending` call alone cannot prove the completed statement's own generation was
    /// genuinely cleared, only that whatever was there got replaced) -- directly demonstrating
    /// "completed old-target generations have been cleared" through real production code. A SECOND,
    /// deliberately never-resolved `publish_pending` on the SAME OLD residence then reproduces the
    /// "published, not yet running" registry state a real Ctrl-C-during-worker-spawn race would find,
    /// held open under full test control instead of real OS thread timing. The generation counter's
    /// own genuine advancement (never reset/reused) is proven the same way this codebase's own
    /// `publish_pending_issues_a_distinct_generation_and_an_independent_token_each_time`
    /// (`statement_control.rs`) already does: `assert_ne!`, since `Generation` exposes no ordering
    /// trait.
    #[test]
    fn switch_preserves_the_same_registry_through_a_real_outer_switching_loop_with_no_stale_generation_interception(
    ) {
        let mut captured_out = CapturingOutput::default();
        let (path1_authority, path1) = temporary_database_target("switch-registry-old");
        let db1 = create_storage_database(&path1_authority);
        drop(db1);
        let (path2_authority, path2) = temporary_database_target("switch-registry-new");
        let db2 = create_storage_database(&path2_authority);
        drop(db2);

        let control = statement_control::ControlRegistry::new();
        let mut state = shell_state::PersistentShellState::new();

        let mut old_generation = None;
        let mut old_token = None;
        let mut new_generation = None;
        let mut new_token = None;
        let mut residence = 0u32;

        let target =
            PreparedTarget::Embedded(embedded_backend::open_prepared_database(&path1).unwrap());
        let _ = run_switching_loop(target, &mut captured_out, |backend, out| {
            let tap = discard_tap();
            let mut session =
                shell_state::ShellSession::new(&control, backend, &mut state, out, &tap);
            residence += 1;
            if residence == 1 {
                // A real, completed statement on the OLD target: its own generation is
                // synchronously stored, joined, and cleared by `dispatch_pending_statements`
                // before this call returns.
                let first =
                    dispatch_line(&mut session, SourceContext::TOP_LEVEL, "RETURN 1;", |_| {});
                assert!(matches!(
                    first,
                    LineOutcome::Continue(RecoverableFailure::None)
                ));
                assert!(
                    control.is_idle(),
                    "expected the registry's own active slot to be genuinely empty after the \
                     completed statement, proving its generation was cleared -- not merely \
                     about to be silently overwritten by the pending call below"
                );

                // The OLD target's own publish-to-spawn window for a SECOND, deliberately
                // never-resolved statement, held open under full test control.
                let (gen, tok) = control.publish_pending();
                old_generation = Some(gen);
                old_token = Some(tok);

                // A real, successful `:open`, through the REAL production dispatch arm -- the
                // exact code path that would misbehave (replace `control`, call
                // `begin_shutdown()`) if a regression existed. Translated into a `TargetResult`
                // exactly as `run_terminal_target` itself does, so `run_switching_loop`'s own
                // `target = candidate` reassignment step is what carries this test to residence 2.
                match dispatch_line(
                    &mut session,
                    SourceContext::TOP_LEVEL,
                    &format!(":open {}", path2.to_str().unwrap()),
                    |_| {},
                ) {
                    LineOutcome::Leave(LeaveReason::Switch(candidate), _, _) => {
                        TargetResult::Switch(candidate)
                    }
                    LineOutcome::Leave(_, _, _) => {
                        panic!("expected a successful `:open` to produce a Switch, got a non-Switch Leave")
                    }
                    LineOutcome::Continue(_) => {
                        panic!("expected a successful `:open` to produce a Switch, got Continue")
                    }
                }
            } else {
                // The NEW residence's own first statement publishes pending on the SAME
                // registry, reached via `run_switching_loop`'s own `target = candidate` re-entry.
                let (gen, tok) = control.publish_pending();
                new_generation = Some(gen);
                new_token = Some(tok);
                TargetResult::Exit(ExitCode::SUCCESS)
            }
        });

        let old_generation = old_generation.expect("the OLD residence must have run");
        let old_token = old_token.expect("the OLD residence must have run");
        let new_generation = new_generation.expect("the NEW residence must have run");
        let new_token = new_token.expect("the NEW residence must have run");
        assert_ne!(
            old_generation, new_generation,
            "expected the switch to advance the SAME counter (never reset or reuse a generation id)"
        );

        // The registry's own cancellation endpoint affects only the CURRENT (new) generation.
        assert!(
            control.cancel_running(),
            "expected cancel_running to succeed, proving the registry was never marked \
             shutting_down (cancel_running returns false immediately if it were)"
        );
        assert!(
            new_token.is_cancelled(),
            "expected the NEW generation's own token to receive the cancellation"
        );
        assert!(
            !old_token.is_cancelled(),
            "expected the STALE old generation's own token to be left untouched -- it must never \
             intercept a cancellation meant for the current, superseded generation"
        );

        // A stale worker for the OLD generation, finishing late after the switch, must still be
        // rejected: the registry's single active slot has already moved on to the new generation.
        assert!(
            !control.begin_running(old_generation),
            "expected a late-finishing OLD-target worker's begin_running to be rejected once the \
             registry's active slot has moved on to the new generation"
        );

        path1_authority.checked_cleanup().unwrap();
        path2_authority.checked_cleanup().unwrap();
    }

    /// Phase 6 Slice 5, sub-slice 5d, Story 18 (AC7), scope bullet 1 ("...has completed shutdown and
    /// join before the switch reports success"): directly proves this specific ordering, which the
    /// reopen-based process-level proof (`local_open_dispatch.rs`) cannot by itself establish, since
    /// `IndexScheduler`'s own idempotent `Drop` impl (`crates/grax-storage/src/scheduler.rs`) would
    /// eventually reach the same successful-reopen outcome on its own, once the old `PreparedTarget` is
    /// later dropped, whether or not `attempt_switch` itself already ran `shutdown()`. This test
    /// sidesteps `PreparedTarget`/`OpenedDatabase` entirely for the OLD residence and opens the database
    /// directly (`embedded_backend::open_database`, the same escape hatch
    /// `shutdown_stops_a_running_scheduler` already uses), keeping its own `grax::Database` binding
    /// alive and inspectable in this test's own stack frame throughout -- something a real switch
    /// through `PreparedTarget` never allows, since the old value is owned and dropped entirely inside
    /// `run_switching_loop`'s own opaque reassignment. A real `:open` is dispatched through
    /// `dispatch_line`, the exact production path every switch takes.
    ///
    /// (Round-1 review finding: `scheduler_state() == Stopped` alone does NOT prove `join()` itself
    /// ran -- `ExitGuard::drop` (`crates/grax-storage/src/scheduler.rs`) independently advances the
    /// state to `Stopped` the moment the worker THREAD exits, strictly before `IndexScheduler::join()`
    /// goes on to release the governor reservation and singleton claim; a regression that waited for
    /// `Stopped` without ever calling `join()` would still pass a `Stopped`-only check, and
    /// `IndexScheduler::Drop`'s own safety net would join it later regardless. `join()`'s own doc
    /// comment is explicit that it releases the `MemoryOwner::JobStaging` governor reservation "exactly
    /// once, here" -- never on the worker thread's own exit, never deferred to `Drop`
    /// (`crates/grax-storage/src/scheduler.rs`'s own `join()` doc comment and
    /// `SCHEDULER_RESERVATION_BYTES`'s one `try_reserve` call site at scheduler spawn). So this test
    /// checks THAT reservation instead: nonzero while the scheduler is freshly spawned and running,
    /// then exactly zero the moment `dispatch_line` returns `Leave(Switch(..))` -- if `attempt_switch`
    /// had skipped or merely waited for `Stopped` without calling `join()`, this reservation would still
    /// be nonzero at that exact moment, since nothing else in this test would have released it.)
    #[test]
    fn switch_success_is_reported_only_after_the_old_schedulers_own_shutdown_and_join_complete() {
        let mut captured_out = CapturingOutput::default();
        let (old_path_authority, old_path) = temporary_database_target("scheduler-ordering-old");
        let db = create_storage_database(&old_path_authority);
        drop(db);
        let (new_path_authority, new_path) = temporary_database_target("scheduler-ordering-new");
        let new_db = create_storage_database(&new_path_authority);
        drop(new_db);

        let old_database = embedded_backend::open_database(&old_path).unwrap();
        assert_eq!(
            old_database.scheduler_state(),
            grax::SchedulerState::Running,
            "expected the freshly opened OLD database's own scheduler to start out Running"
        );
        let job_staging_before = old_database
            .governor()
            .in_use_by(grax_core::resource::MemoryOwner::JobStaging);
        assert!(
            job_staging_before > 0,
            "expected the freshly spawned scheduler's own JobStaging reservation to be held while \
             Running"
        );
        let old_backend = embedded_backend::EmbeddedBackend::new(&old_database);

        let control = statement_control::ControlRegistry::new();
        let mut state = shell_state::PersistentShellState::new();
        let tap = discard_tap();
        let mut session = shell_state::ShellSession::new(
            &control,
            &old_backend,
            &mut state,
            &mut captured_out,
            &tap,
        );

        let outcome = dispatch_line(
            &mut session,
            SourceContext::TOP_LEVEL,
            &format!(":open {}", new_path.to_str().unwrap()),
            |_| {},
        );
        assert!(
            matches!(&outcome, LineOutcome::Leave(LeaveReason::Switch(_), _, _)),
            "expected a successful :open to report Switch"
        );

        assert_eq!(
            old_database
                .governor()
                .in_use_by(grax_core::resource::MemoryOwner::JobStaging),
            0,
            "expected the OLD scheduler's own JobStaging reservation to already be fully released -- \
             specifically by join(), which is the only place that release happens -- by the moment \
             its own switch reported success, not merely 'eventually, once something else joins it'"
        );

        drop(outcome);
        release_session(session);
        drop(old_backend);
        drop(old_database);

        old_path_authority.checked_cleanup().unwrap();
        new_path_authority.checked_cleanup().unwrap();
    }

    /// Phase 6 Slice 5, sub-slice 5d, Story 18 (AC7), scope bullet 3 ("reconfirm Story 6's injected
    /// shutdown-failure case through the repeated-switch fixture rather than adding a second teardown
    /// implementation"): reuses Story 6's own exact `TestBackend::set_shutdown_result` mechanism (no new
    /// fault-injection seam), but as two CONSECUTIVE switch attempts from the SAME still-current
    /// backend -- first refused, then immediately retried and succeeding -- rather than Story 6's own
    /// two original tests, each of which proves only one isolated attempt in complete isolation.
    /// (`:connect`/`:open` only ever construct a real `RemoteBackend`/`OpenedDatabase` as the
    /// candidate, never a second `TestBackend` -- a `TestBackend` can only ever occupy the CURRENT,
    /// departing side of a switch, never the destination, so a genuine multi-hop TestBackend-to-
    /// TestBackend chain is not constructible; "repeated" here means repeated ATTEMPTS from one
    /// origin, which is exactly what this scope bullet asks to reconfirm.) This proves the refused
    /// attempt leaves no residual state (a stale in-progress flag, a poisoned `RefCell`, ...) that
    /// would corrupt the VERY NEXT attempt's own otherwise-identical `attempt_switch` call.
    #[test]
    fn repeated_switch_attempts_reconfirm_the_shutdown_failure_refusal_before_a_later_success() {
        let mut captured_out = CapturingOutput::default();
        let backend = TestBackend::new();
        let control = statement_control::ControlRegistry::new();
        let mut state = shell_state::PersistentShellState::new();
        let tap = discard_tap();
        let mut session =
            shell_state::ShellSession::new(&control, &backend, &mut state, &mut captured_out, &tap);

        // Attempt 1: refused (shutdown made to fail). The backend stays current and usable.
        backend.set_shutdown_result(Err(BackendError::Unsupported("boom".to_string())));
        let refused = dispatch_line(
            &mut session,
            SourceContext::TOP_LEVEL,
            ":connect http://198.51.100.1",
            |_| {},
        );
        assert!(
            matches!(refused, LineOutcome::Continue(RecoverableFailure::Occurred)),
            "expected the first attempt to be refused and stay current"
        );
        backend.set_idle_outcome(embedded_backend::WorkerOutcome::Rendered(
            RenderedStatement::new("n\n1\n".to_string()),
        ));
        let still_current =
            dispatch_line(&mut session, SourceContext::TOP_LEVEL, "RETURN 1;", |_| {});
        assert!(
            matches!(
                still_current,
                LineOutcome::Continue(RecoverableFailure::None)
            ),
            "expected the following statement to still reach the same backend, proving the \
             refusal left the current session genuinely unchanged"
        );

        // Attempt 2: retried immediately, now succeeding (shutdown allowed to succeed).
        backend.set_shutdown_result(Ok(()));
        let succeeded = dispatch_line(
            &mut session,
            SourceContext::TOP_LEVEL,
            ":connect http://198.51.100.2",
            |_| {},
        );
        assert!(
            matches!(succeeded, LineOutcome::Leave(LeaveReason::Switch(_), _, _)),
            "expected the immediately-retried second attempt to succeed now that shutdown is \
             allowed to succeed"
        );

        assert_eq!(
            backend.calls(),
            vec![
                "transaction_is_active()".to_string(),
                "rollback_transaction()".to_string(),
                "shutdown()".to_string(),
                "admit_statement(\"RETURN 1\")".to_string(),
                "transaction_is_active()".to_string(),
                "execute_idle_statement(\"RETURN 1\")".to_string(),
                "transaction_is_active()".to_string(),
                "rollback_transaction()".to_string(),
                "shutdown()".to_string(),
            ],
            "expected the exact guard+coordinator sequence for BOTH attempts (the refused one, then \
             the intervening statement, then the succeeding retry), with no skipped or duplicated \
             step from the refusal carrying over into the retry"
        );
    }

    /// A minimal, `#[cfg(test)]`-only, single-response loopback HTTP/1.1 server -- a deliberate,
    /// minimal duplication of `tests/local_open_dispatch.rs`'s own `start_recording_loopback_server`
    /// (itself already a duplicate of `remote_full_surface.rs`'s own identically-shaped helper), under
    /// a distinct name local to this module, since this crate's separate test binaries/modules share no
    /// test-support module. Responds to exactly one request with `body`, then polls for a short window
    /// to catch any surplus (retry) connection, returning the TOTAL accepted-connection count (1 if
    /// nothing surplus arrived) -- Story 19's own "assert exact loopback connection/request closure and
    /// cardinality" requirement.
    fn start_single_recording_loopback_server(
        body: Vec<u8>,
    ) -> (String, std::thread::JoinHandle<usize>) {
        use std::io::{BufRead as _, Read as _, Write as _};

        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind loopback listener");
        let addr = listener.local_addr().expect("read loopback local addr");
        let handle = std::thread::spawn(move || {
            let mut accepted = 0usize;
            let Ok((mut stream, _)) = listener.accept() else {
                return accepted;
            };
            accepted += 1;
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
            drop(stream);

            listener
                .set_nonblocking(true)
                .expect("set loopback listener non-blocking for the extra accept window");
            let deadline = std::time::Instant::now() + std::time::Duration::from_millis(200);
            while std::time::Instant::now() < deadline {
                if let Ok((extra, _)) = listener.accept() {
                    accepted += 1;
                    drop(extra);
                }
                std::thread::sleep(std::time::Duration::from_millis(10));
            }
            if let Ok((extra, _)) = listener.accept() {
                accepted += 1;
                drop(extra);
            }
            accepted
        });
        (format!("http://{addr}"), handle)
    }

    /// Phase 6 Slice 5, sub-slice 5d, Story 19 (AC7): the closing regression sweep over every
    /// already-landed switching, transaction, cancellation, and shutdown behavior in this sub-slice.
    /// Drives `run_switching_loop` (the same shared production loop Story 16 exercises) across three
    /// real residences -- embedded, then a real loopback remote, then embedded again -- with a
    /// completed statement on every leg, and folds in Cluster C's own active-transaction refusal
    /// (`:connect` refused while a transaction is open) immediately followed by its resolution
    /// (`:commit`) and a successful post-resolution switch, exactly as this story's own scope asks.
    /// `WorkerSlot`'s existing `take_and_join()` -> `None` idiom (already established by
    /// `shutdown_drains_slot_before_joining_scheduler`) proves the slot is empty at every boundary
    /// without any new accessor. `ControlRegistry::is_idle()` (Story 16) proves no live/pending
    /// STATEMENT-CANCELLATION registration survives a successful boundary -- round-1 review finding:
    /// `is_idle()` alone says nothing about an explicit TRANSACTION, which lives separately in
    /// `EmbeddedBackend`'s own `RefCell<Option<WriteTxn>>` (`crates/grax-cli/src/embedded_backend.rs`),
    /// so the story's own "no live explicit transaction exists at a successful boundary" requirement is
    /// separately asserted via `backend.transaction_is_active()` at every successful boundary. A
    /// generation captured at the very start and one captured at the very end are `assert_ne!`'d to
    /// prove the counter differs across the whole sweep (Story 16 already supplies the stronger
    /// stale-generation-across-one-switch proof; this is the narrower "the sweep's own final generation
    /// is not the sweep's own starting one" closing trip-wire), then `cancel_running()`/`is_cancelled()`
    /// prove that final generation is genuinely usable.
    #[test]
    fn repeated_switch_boundaries_stay_worker_and_request_quiescent_with_a_fresh_final_generation()
    {
        let mut captured_out = CapturingOutput::default();
        let (path_a_authority, path_a) = temporary_database_target("boundary-quiescence-a");
        let db_a = create_storage_database(&path_a_authority);
        drop(db_a);
        let (path_c_authority, path_c) = temporary_database_target("boundary-quiescence-c");
        let db_c = create_storage_database(&path_c_authority);
        drop(db_c);

        let remote_response = grax_wire::WireResponse {
            handle: None,
            effective_deadline: None,
            format_version: grax_wire::WireVersion::CURRENT,
            body: grax_wire::WireResponseBody::Rows {
                columns: vec!["n".to_string()],
                rows: vec![vec![grax_wire::WireCell::Int(7)]],
                stats: grax_wire::WireStats { rows_returned: 1 },
            },
        };
        let (remote_url, server_handle) = start_single_recording_loopback_server(
            serde_json::to_vec(&remote_response).expect("encode response"),
        );

        let control = statement_control::ControlRegistry::new();
        let mut state = shell_state::PersistentShellState::new();
        let mut residence = 0u32;
        let mut start_generation = None;

        let target =
            PreparedTarget::Embedded(embedded_backend::open_prepared_database(&path_a).unwrap());
        let _ = run_switching_loop(target, &mut captured_out, |backend, out| {
            let tap = discard_tap();
            let mut session =
                shell_state::ShellSession::new(&control, backend, &mut state, out, &tap);
            residence += 1;
            match residence {
                1 => {
                    // Embedded A: an ordinary completed statement -- the quiescence baseline.
                    let outcome = dispatch_line(
                        &mut session,
                        SourceContext::TOP_LEVEL,
                        "CREATE (m:Marker {n: 1901}) RETURN m.n;",
                        |_| {},
                    );
                    assert!(matches!(
                        outcome,
                        LineOutcome::Continue(RecoverableFailure::None)
                    ));
                    assert!(
                        session.state.slot.take_and_join().is_none(),
                        "expected the worker slot to be empty after an ordinary completed statement"
                    );

                    let (gen, _tok) = session.control.publish_pending();
                    start_generation = Some(gen);
                    session.control.clear(gen);

                    // A refused switch while a transaction is active (Cluster C's own guard),
                    // immediately followed by resolution and a successful post-resolution switch.
                    let begin =
                        dispatch_line(&mut session, SourceContext::TOP_LEVEL, ":begin", |_| {});
                    assert!(matches!(
                        begin,
                        LineOutcome::Continue(RecoverableFailure::None)
                    ));
                    let write = dispatch_line(
                        &mut session,
                        SourceContext::TOP_LEVEL,
                        "CREATE (m:Marker2 {n: 1902}) RETURN m.n;",
                        |_| {},
                    );
                    assert!(matches!(
                        write,
                        LineOutcome::Continue(RecoverableFailure::None)
                    ));

                    let refused = dispatch_line(
                        &mut session,
                        SourceContext::TOP_LEVEL,
                        &format!(":connect {remote_url}"),
                        |_| {},
                    );
                    assert!(
                        matches!(refused, LineOutcome::Continue(RecoverableFailure::Occurred)),
                        "expected the switch to be refused while the transaction is active"
                    );
                    assert!(
                        session.state.slot.take_and_join().is_none(),
                        "expected the worker slot to be empty even after a refused switch"
                    );
                    assert!(
                        session.backend.transaction_is_active(),
                        "expected the transaction to still be genuinely live right after a refused \
                         switch -- the contrasting case a successful boundary's own \
                         !transaction_is_active() assertion below is compared against"
                    );
                    let read_your_write = dispatch_line(
                        &mut session,
                        SourceContext::TOP_LEVEL,
                        "MATCH (m:Marker2) RETURN m.n;",
                        |_| {},
                    );
                    assert!(
                        matches!(
                            read_your_write,
                            LineOutcome::Continue(RecoverableFailure::None)
                        ),
                        "expected the transaction to still be live and visible to itself after the \
                         refusal"
                    );

                    let commit =
                        dispatch_line(&mut session, SourceContext::TOP_LEVEL, ":commit", |_| {});
                    assert!(matches!(
                        commit,
                        LineOutcome::Continue(RecoverableFailure::None)
                    ));

                    match dispatch_line(
                        &mut session,
                        SourceContext::TOP_LEVEL,
                        &format!(":connect {remote_url}"),
                        |_| {},
                    ) {
                        LineOutcome::Leave(LeaveReason::Switch(candidate), _, _) => {
                            assert!(
                                session.state.slot.take_and_join().is_none(),
                                "expected the worker slot to be empty at a successful boundary"
                            );
                            assert!(
                                session.control.is_idle(),
                                "expected no live/pending statement-cancellation registration to \
                                 survive a successful boundary"
                            );
                            assert!(
                                !session.backend.transaction_is_active(),
                                "expected no live explicit transaction to survive a successful \
                                 boundary -- the earlier :commit must have genuinely resolved it, \
                                 not merely allowed the switch guard to pass once"
                            );
                            TargetResult::Switch(candidate)
                        }
                        _ => {
                            panic!("expected the post-resolution switch (after :commit) to succeed")
                        }
                    }
                }
                2 => {
                    // Remote (loopback): one completed statement -- exactly one real HTTP request.
                    let outcome =
                        dispatch_line(&mut session, SourceContext::TOP_LEVEL, "RETURN 7;", |_| {});
                    assert!(matches!(
                        outcome,
                        LineOutcome::Continue(RecoverableFailure::None)
                    ));
                    assert!(
                        session.state.slot.take_and_join().is_none(),
                        "expected the worker slot to be empty after the remote statement completes"
                    );

                    match dispatch_line(
                        &mut session,
                        SourceContext::TOP_LEVEL,
                        &format!(":open {}", path_c.to_str().unwrap()),
                        |_| {},
                    ) {
                        LineOutcome::Leave(LeaveReason::Switch(candidate), _, _) => {
                            assert!(session.state.slot.take_and_join().is_none());
                            assert!(session.control.is_idle());
                            assert!(
                                !session.backend.transaction_is_active(),
                                "expected no live explicit transaction to survive this boundary \
                                 either -- the remote leg never opened one"
                            );
                            TargetResult::Switch(candidate)
                        }
                        _ => panic!("expected :open back to embedded C to succeed"),
                    }
                }
                _ => {
                    // Embedded C: the final leg.
                    let outcome =
                        dispatch_line(&mut session, SourceContext::TOP_LEVEL, "RETURN 1;", |_| {});
                    assert!(matches!(
                        outcome,
                        LineOutcome::Continue(RecoverableFailure::None)
                    ));
                    assert!(session.state.slot.take_and_join().is_none());

                    let (final_generation, final_token) = session.control.publish_pending();
                    assert_ne!(
                        final_generation,
                        start_generation.expect("residence 1 must have run first"),
                        "expected the sweep's own FINAL generation to differ from its STARTING one \
                         -- Story 16 already proves the counter is monotonic across a single switch; \
                         this only closes the narrower claim that the whole three-residence sweep's \
                         own endpoints are not the same generation"
                    );
                    assert!(
                        session.control.cancel_running(),
                        "expected the final generation to be genuinely usable/cancellable"
                    );
                    assert!(
                        final_token.is_cancelled(),
                        "expected the final generation's own token to observe the cancellation"
                    );

                    TargetResult::Exit(ExitCode::SUCCESS)
                }
            }
        });

        let accepted = server_handle
            .join()
            .expect("loopback server thread must not panic");
        assert_eq!(
            accepted, 1,
            "expected exactly one accepted connection to the loopback server -- no hidden retry or \
             surplus connection"
        );

        path_a_authority.checked_cleanup().unwrap();
        path_c_authority.checked_cleanup().unwrap();
    }

    /// Sub-slice 5d post-completion holistic-review follow-up: a departing embedded backend whose
    /// scheduler panicked (`grax::Error::Scheduler(_)`) no longer traps the switch -- `join()` already
    /// released its resources unconditionally, so refusing would provide no safety benefit and would
    /// instead leave the user permanently stuck (every future attempt rediscovers the same terminal
    /// `Panicked` state). `SchedulerJoinError` is a plain, publicly constructible unit struct, so this
    /// exact production error value is reproduced directly through `TestBackend::set_shutdown_result`
    /// -- no real scheduler thread or panic needed to prove `attempt_switch`'s own classification.
    #[test]
    fn switch_proceeds_despite_a_departing_schedulers_own_panic_since_its_resources_are_already_released(
    ) {
        let mut captured_out = CapturingOutput::default();
        let backend = TestBackend::new();
        backend.set_shutdown_result(Err(BackendError::Embedded(grax::Error::Scheduler(
            grax_storage::SchedulerJoinError,
        ))));
        let control = statement_control::ControlRegistry::new();
        let mut state = shell_state::PersistentShellState::new();
        let tap = discard_tap();
        let mut session =
            shell_state::ShellSession::new(&control, &backend, &mut state, &mut captured_out, &tap);

        let outcome = dispatch_line(
            &mut session,
            SourceContext::TOP_LEVEL,
            ":connect http://198.51.100.1",
            |_| {},
        );
        assert!(
            matches!(outcome, LineOutcome::Leave(LeaveReason::Switch(_), _, _)),
            "expected the switch to PROCEED despite the departing scheduler's own panic, since \
             join() already released its resources unconditionally -- refusing would only trap the \
             user"
        );
    }

    /// The new panic-specific allowance in `attempt_switch` is narrow: a DIFFERENT embedded
    /// `grax::Error` (never a scheduler panic) must still refuse the switch exactly as before this
    /// follow-up, proving the new match arm did not accidentally widen into "ignore every embedded
    /// shutdown failure."
    #[test]
    fn switch_still_refuses_for_a_non_scheduler_embedded_shutdown_failure() {
        let mut captured_out = CapturingOutput::default();
        let backend = TestBackend::new();
        backend.set_shutdown_result(Err(BackendError::Embedded(grax::Error::RollbackOnly)));
        let control = statement_control::ControlRegistry::new();
        let mut state = shell_state::PersistentShellState::new();
        let tap = discard_tap();
        let mut session =
            shell_state::ShellSession::new(&control, &backend, &mut state, &mut captured_out, &tap);

        let outcome = dispatch_line(
            &mut session,
            SourceContext::TOP_LEVEL,
            ":connect http://198.51.100.1",
            |_| {},
        );
        assert!(
            matches!(outcome, LineOutcome::Continue(RecoverableFailure::Occurred)),
            "expected a non-scheduler embedded shutdown failure to still refuse the switch"
        );
    }

    // ============================================================================================
    // Phase 6b Slice 4, sub-slice 4i, Story 4b: `:unwind` argument parsing.
    // ============================================================================================

    #[test]
    fn parse_unwind_rows_argument_accepts_a_mixed_scalar_list_in_order() {
        let (rows, consumer_clause) =
            parse_unwind_rows_argument("[\"a\", 1, true, null, 2.5] RETURN r").unwrap();
        assert_eq!(
            format!("{rows:?}"),
            format!(
                "{:?}",
                vec![
                    grax_core::Value::Str("a".to_string()),
                    grax_core::Value::Int(1),
                    grax_core::Value::Bool(true),
                    grax_core::Value::Null,
                    grax_core::Value::Float(2.5),
                ]
            )
        );
        assert_eq!(consumer_clause, "RETURN r");
    }

    #[test]
    fn parse_unwind_rows_argument_accepts_an_empty_list() {
        let (rows, consumer_clause) = parse_unwind_rows_argument("[] RETURN r").unwrap();
        assert!(rows.is_empty());
        assert_eq!(consumer_clause, "RETURN r");
    }

    #[test]
    fn parse_unwind_rows_argument_rejects_a_non_list_literal() {
        let err = parse_unwind_rows_argument("5 RETURN r").unwrap_err();
        assert_eq!(err, "expected a row-list literal starting with `[`");
    }

    #[test]
    fn parse_unwind_rows_argument_rejects_a_nested_list() {
        let err = parse_unwind_rows_argument("[[1, 2]] RETURN r").unwrap_err();
        assert!(
            err.contains("a nested list"),
            "expected a nested-list rejection, got {err:?}"
        );
    }

    #[test]
    fn parse_unwind_rows_argument_rejects_a_map_element() {
        // There is no map-literal token or `ExprKind` in this grammar at all -- a `{`-delimited
        // element is caught as an ordinary lex/parse failure, never reaching the projection.
        let err = parse_unwind_rows_argument("[{\"key\": 1}] RETURN r").unwrap_err();
        assert!(
            !err.is_empty(),
            "expected a non-empty parse-failure message, got {err:?}"
        );
    }

    #[test]
    fn parse_unwind_rows_argument_rejects_a_non_literal_element() {
        let err = parse_unwind_rows_argument("[r.key] RETURN r").unwrap_err();
        assert!(
            err.contains("a property access"),
            "expected a property-access rejection, got {err:?}"
        );
    }

    #[test]
    fn parse_unwind_rows_argument_rejects_an_empty_consumer_clause() {
        let err = parse_unwind_rows_argument("[1, 2]").unwrap_err();
        assert_eq!(err, "requires a consumer clause after the row list");
    }

    #[test]
    fn parse_unwind_rows_argument_stops_at_the_outer_lists_own_closing_bracket() {
        let (rows, consumer_clause) =
            parse_unwind_rows_argument("[1] MATCH ()-[:T*1..3]->() RETURN r").unwrap();
        assert_eq!(
            format!("{rows:?}"),
            format!("{:?}", vec![grax_core::Value::Int(1)])
        );
        assert_eq!(consumer_clause, "MATCH ()-[:T*1..3]->() RETURN r");
    }

    #[test]
    fn parse_unwind_rows_argument_rejects_an_unterminated_list() {
        let err = parse_unwind_rows_argument("[1, 2 RETURN r").unwrap_err();
        assert_eq!(err, "unterminated row-list literal: missing a closing `]`");
    }

    // ============================================================================================
    // Phase 6b Slice 4, sub-slice 4i, Story 4b: `:unwind` dispatch.
    // ============================================================================================

    #[test]
    fn dispatch_line_unwind_invokes_the_backend_exactly_once_and_renders_the_result() {
        let mut captured_out = CapturingOutput::default();
        let backend = TestBackend::new();
        backend.set_unwind_rows_result(Ok(embedded_backend::WorkerOutcome::Rendered(
            RenderedStatement::new("r\nx\n\nRows: 1 | Elapsed: 0ms"),
        )));
        let control = statement_control::ControlRegistry::new();
        let mut state = shell_state::PersistentShellState::new();
        let tap = discard_tap();
        let mut session =
            shell_state::ShellSession::new(&control, &backend, &mut state, &mut captured_out, &tap);

        let outcome = dispatch_line(
            &mut session,
            SourceContext::TOP_LEVEL,
            ":unwind [\"x\"] RETURN r",
            |_| {},
        );
        assert!(
            matches!(outcome, LineOutcome::Continue(RecoverableFailure::None)),
            "expected a clean success"
        );
        assert_eq!(
            backend.calls(),
            vec![
                "transaction_is_active()".to_string(),
                "execute_unwind_rows(rows.len()=1, \"RETURN r\")".to_string(),
            ],
            "expected exactly one execute_unwind_rows call, with the decoded row count and the \
             exact consumer clause -- never the row value itself"
        );
        assert!(
            captured_out.out().contains("Rows: 1 | Elapsed: 0ms"),
            "expected the real rendered result, got {:?}",
            captured_out.out()
        );
    }

    #[test]
    fn dispatch_line_unwind_rejects_active_transaction_before_dispatch() {
        let mut captured_out = CapturingOutput::default();
        let backend = TestBackend::new();
        backend.set_begin_result(Ok(()));
        let control = statement_control::ControlRegistry::new();
        let mut state = shell_state::PersistentShellState::new();
        let tap = discard_tap();
        let mut session =
            shell_state::ShellSession::new(&control, &backend, &mut state, &mut captured_out, &tap);

        assert!(matches!(
            dispatch_line(&mut session, SourceContext::TOP_LEVEL, ":begin", |_| {}),
            LineOutcome::Continue(RecoverableFailure::None)
        ));

        let outcome = dispatch_line(
            &mut session,
            SourceContext::TOP_LEVEL,
            ":unwind [\"x\"] RETURN r",
            |_| {},
        );
        assert!(
            matches!(outcome, LineOutcome::Continue(RecoverableFailure::Occurred)),
            "expected a recoverable failure"
        );
        assert_eq!(
            captured_out.err(),
            "error: :unwind: a transaction is already active\n"
        );
        assert_eq!(
            backend.calls(),
            vec![
                "transaction_capable()".to_string(),
                "transaction_is_active()".to_string(),
                "begin_transaction()".to_string(),
                "transaction_is_active()".to_string(),
            ],
            "the active-transaction rejection must never call execute_unwind_rows"
        );
    }

    #[test]
    fn dispatch_line_unwind_on_an_unsupported_backend_reports_the_exact_message_before_any_worker()
    {
        let mut captured_out = CapturingOutput::default();
        let backend = TestBackend::new();
        backend.set_unwind_rows_result(Err(BackendError::Unsupported(
            "this backend does not provide row-list UNWIND convenience execution".to_string(),
        )));
        let control = statement_control::ControlRegistry::new();
        let mut state = shell_state::PersistentShellState::new();
        let tap = discard_tap();
        let mut session =
            shell_state::ShellSession::new(&control, &backend, &mut state, &mut captured_out, &tap);

        let outcome = dispatch_line(
            &mut session,
            SourceContext::TOP_LEVEL,
            ":unwind [\"x\"] RETURN r",
            |_| {},
        );
        assert!(matches!(
            outcome,
            LineOutcome::Continue(RecoverableFailure::Occurred)
        ));
        assert_eq!(
            captured_out.err(),
            "error: this backend does not provide row-list UNWIND convenience execution\n"
        );
        assert_eq!(
            backend.calls(),
            vec![
                "transaction_is_active()".to_string(),
                "execute_unwind_rows(rows.len()=1, \"RETURN r\")".to_string(),
            ],
            "the default Unsupported response must be the only backend call beyond the \
             transaction-state check -- no worker, no retry"
        );
    }

    #[test]
    fn dispatch_line_unwind_never_calls_record_dispatched() {
        let mut captured_out = CapturingOutput::default();
        let backend = TestBackend::new();
        backend.set_unwind_rows_result(Ok(embedded_backend::WorkerOutcome::Rendered(
            RenderedStatement::new("r\nx\n\nRows: 1 | Elapsed: 0ms"),
        )));
        let control = statement_control::ControlRegistry::new();
        let mut state = shell_state::PersistentShellState::new();
        let tap = discard_tap();
        let mut session =
            shell_state::ShellSession::new(&control, &backend, &mut state, &mut captured_out, &tap);

        let mut recorded: Vec<String> = Vec::new();
        let outcome = dispatch_line(
            &mut session,
            SourceContext::TOP_LEVEL,
            ":unwind [\"x\"] RETURN r",
            |line| recorded.push(line.to_string()),
        );
        assert!(matches!(
            outcome,
            LineOutcome::Continue(RecoverableFailure::None)
        ));
        assert!(
            recorded.is_empty(),
            "expected :unwind to never call record_dispatched (no synthesized statement or row \
             payload may reach history), got {recorded:?}"
        );
    }

    #[test]
    fn dispatch_line_unwind_real_embedded_execution_renders_and_commits() {
        let mut captured_out = CapturingOutput::default();
        let (authority, _path) = temporary_database_target("dispatch-unwind-real");
        let db = create_database(&authority);
        let w = db.handle().storage().begin_write().unwrap();
        w.intern_label("Person").unwrap();
        w.intern_propkey("key").unwrap();
        w.commit().unwrap();
        drop(db);
        let database = open_database(&authority);
        let backend = embedded_backend::EmbeddedBackend::new(database.handle());

        let control = statement_control::ControlRegistry::new();
        let mut state = shell_state::PersistentShellState::new();
        let tap = discard_tap();
        let mut session =
            shell_state::ShellSession::new(&control, &backend, &mut state, &mut captured_out, &tap);

        let outcome = dispatch_line(
            &mut session,
            SourceContext::TOP_LEVEL,
            ":unwind [\"a\", \"b\"] CREATE (:Person {key: r})",
            |_| {},
        );
        assert!(
            matches!(outcome, LineOutcome::Continue(RecoverableFailure::None)),
            "expected a clean success"
        );

        release_session(session);
        drop(backend);
        drop(database);
        let reopened = open_database(&authority);
        let result = reopened
            .handle()
            .session()
            .run(
                "MATCH (p:Person) RETURN p",
                std::collections::HashMap::new(),
            )
            .unwrap();
        assert_eq!(
            result.rows.len(),
            2,
            "both rows must have committed durably"
        );
        drop(result);
        drop(reopened);
        authority.checked_cleanup().unwrap();
    }

    /// Holistic-review Finding 1: the engine binds/executes the *synthesized*
    /// `UNWIND $rows AS r <consumer_clause>` statement, so a raw engine span is relative to that
    /// full text -- but every diagnostic ever rendered here is rendered against `consumer_clause`
    /// alone (`report_success_diagnostics`'s `executable` argument, this test's own real dispatch
    /// path). `grax::Session::run_unwind_rows` must translate every returned span back to
    /// `consumer_clause`'s own coordinate frame before this test's `consumer_clause` is used as the
    /// render source, or the located caret would land under the wrong text (or be dropped as
    /// out-of-range). The expected span here is derived independently of that translation, by
    /// finding the node pattern's own byte range directly in `consumer_clause`'s source text --
    /// not by re-deriving the synthesized statement's offset and subtracting the prefix length,
    /// which would just re-implement the code under test.
    #[test]
    fn dispatch_line_unwind_success_diagnostic_is_located_against_the_consumer_clause() {
        let mut captured_out = CapturingOutput::default();
        let (authority, _path) = temporary_database_target("dispatch-unwind-diagnostic-location");
        let db = create_database(&authority);
        let w = db.handle().storage().begin_write().unwrap();
        w.intern_label("Person").unwrap();
        w.intern_propkey("key").unwrap();
        w.commit().unwrap();
        drop(db);
        let database = open_database(&authority);
        let backend = embedded_backend::EmbeddedBackend::new(database.handle());

        let control = statement_control::ControlRegistry::new();
        let mut state = shell_state::PersistentShellState::new();
        let tap = discard_tap();
        let mut session =
            shell_state::ShellSession::new(&control, &backend, &mut state, &mut captured_out, &tap);

        let consumer_clause = "CREATE (n:Person {key: r})";
        let outcome = dispatch_line(
            &mut session,
            SourceContext::TOP_LEVEL,
            &format!(r#":unwind ["x"] {consumer_clause}"#),
            |_| {},
        );
        assert!(
            matches!(outcome, LineOutcome::Continue(RecoverableFailure::None)),
            "expected a clean success carrying only an advisory diagnostic"
        );
        release_session(session);

        let node_start = consumer_clause.find('(').expect("node pattern present");
        let node_end = consumer_clause.rfind(')').expect("node pattern present") + 1;
        let expected = format!(
            "warning[unbound-create-node]: `CREATE` creates a fresh node here; labels and \
             properties do not match an existing node. Bind the node with `MATCH` to reuse it; \
             `MERGE` takes the `UnsupportedClause` error path.\n{consumer_clause}\n{}{}\n",
            " ".repeat(node_start),
            "^".repeat(node_end - node_start),
        );
        assert_eq!(
            captured_out.err(),
            expected,
            "the located caret must point at the node pattern within the consumer clause alone, \
             never at a shifted offset from the synthesized UNWIND-prefixed statement"
        );
        assert!(
            !captured_out.err().contains("UNWIND"),
            "the diagnostic-stream line text must never expose the synthesized statement"
        );

        drop(backend);
        drop(database);
        authority.checked_cleanup().unwrap();
    }

    /// Holistic-review Finding 1's failure-side counterpart: a parse/bind error's span must also be
    /// translated back to `consumer_clause`'s own frame before rendering, exercised here through a
    /// genuine `BindError::UndefinedVariable` raised by the real embedded engine. The expected span
    /// is again derived independently, straight from `consumer_clause`'s own text.
    #[test]
    fn dispatch_line_unwind_bind_error_is_located_against_the_consumer_clause() {
        let mut captured_out = CapturingOutput::default();
        let (authority, _path) = temporary_database_target("dispatch-unwind-error-location");
        let db = create_database(&authority);
        drop(db);
        let database = open_database(&authority);
        let backend = embedded_backend::EmbeddedBackend::new(database.handle());

        let control = statement_control::ControlRegistry::new();
        let mut state = shell_state::PersistentShellState::new();
        let tap = discard_tap();
        let mut session =
            shell_state::ShellSession::new(&control, &backend, &mut state, &mut captured_out, &tap);

        let consumer_clause = "RETURN undefined_var";
        let outcome = dispatch_line(
            &mut session,
            SourceContext::TOP_LEVEL,
            &format!(r#":unwind ["x"] {consumer_clause}"#),
            |_| {},
        );
        assert!(
            matches!(outcome, LineOutcome::Continue(RecoverableFailure::Occurred)),
            "expected a recoverable statement failure"
        );
        release_session(session);

        let var_start = consumer_clause
            .find("undefined_var")
            .expect("variable present");
        let var_end = var_start + "undefined_var".len();
        let expected = format!(
            "error: statement failed: undefined variable 'undefined_var' at {var_start}..{var_end}\n\
             {consumer_clause}\n{}{}\n",
            " ".repeat(var_start),
            "^".repeat(var_end - var_start),
        );
        assert_eq!(
            captured_out.err(),
            expected,
            "the located caret must point at the undefined variable within the consumer clause \
             alone, never at a shifted offset from the synthesized UNWIND-prefixed statement"
        );
        assert!(
            !captured_out.err().contains("UNWIND"),
            "the diagnostic-stream line text must never expose the synthesized statement"
        );

        drop(backend);
        drop(database);
        authority.checked_cleanup().unwrap();
    }

    /// Holistic-review Finding 2: an empty row list is exercised at the parser and `grax`-helper
    /// levels, but never before through the real CLI dispatch/backend seam. Proves `:unwind []`
    /// reaches `Backend::execute_unwind_rows` with exactly zero rows and the correct consumer
    /// clause, rather than being special-cased or rejected anywhere in `dispatch_line` itself.
    #[test]
    fn dispatch_line_unwind_with_an_empty_row_list_reaches_the_backend_with_zero_rows() {
        let mut captured_out = CapturingOutput::default();
        let backend = TestBackend::new();
        backend.set_unwind_rows_result(Ok(embedded_backend::WorkerOutcome::Rendered(
            RenderedStatement::new("r\n\n\nRows: 0 | Elapsed: 0ms"),
        )));
        let control = statement_control::ControlRegistry::new();
        let mut state = shell_state::PersistentShellState::new();
        let tap = discard_tap();
        let mut session =
            shell_state::ShellSession::new(&control, &backend, &mut state, &mut captured_out, &tap);

        let outcome = dispatch_line(
            &mut session,
            SourceContext::TOP_LEVEL,
            ":unwind [] RETURN r",
            |_| {},
        );
        assert!(
            matches!(outcome, LineOutcome::Continue(RecoverableFailure::None)),
            "expected a clean success"
        );
        assert_eq!(
            backend.calls(),
            vec![
                "transaction_is_active()".to_string(),
                "execute_unwind_rows(rows.len()=0, \"RETURN r\")".to_string(),
            ],
            "an empty literal list must still reach the backend, with zero rows, not be rejected \
             or special-cased in dispatch_line itself"
        );
    }

    /// Holistic-review Finding 2: proves the CLI parsing/dispatch layer imposes no length cap of
    /// its own -- the real `DEFAULT_APPLY_UNWIND_LIMIT` boundary is entirely the `grax` helper's own
    /// concern (already proven there at the real embedded engine, Pass 1's own integration test).
    /// Uses `TestBackend` rather than the real engine specifically so this proves the CLI-side
    /// plumbing (parsing a literal list of exactly the limit's size, then handing every row to the
    /// backend unmodified) without re-paying the real engine's own at-limit cost a second time.
    #[test]
    fn dispatch_line_unwind_at_the_exact_row_limit_reaches_the_backend_with_every_row() {
        let limit = grax_query::DEFAULT_APPLY_UNWIND_LIMIT as usize;
        let mut captured_out = CapturingOutput::default();
        let backend = TestBackend::new();
        backend.set_unwind_rows_result(Ok(embedded_backend::WorkerOutcome::Rendered(
            RenderedStatement::new("r\n\n\nRows: 0 | Elapsed: 0ms"),
        )));
        let control = statement_control::ControlRegistry::new();
        let mut state = shell_state::PersistentShellState::new();
        let tap = discard_tap();
        let mut session =
            shell_state::ShellSession::new(&control, &backend, &mut state, &mut captured_out, &tap);

        let list_literal = format!("[{}]", vec!["0"; limit].join(","));
        let line = format!(":unwind {list_literal} RETURN r");
        let outcome = dispatch_line(&mut session, SourceContext::TOP_LEVEL, &line, |_| {});
        assert!(
            matches!(outcome, LineOutcome::Continue(RecoverableFailure::None)),
            "expected a clean success"
        );
        assert_eq!(
            backend.calls(),
            vec![
                "transaction_is_active()".to_string(),
                format!("execute_unwind_rows(rows.len()={limit}, \"RETURN r\")"),
            ],
            "a literal list at exactly the configured limit must reach the backend with every one \
             of its rows, not silently truncated or off-by-one anywhere in dispatch_line's own \
             parsing"
        );
    }

    /// Holistic-review Finding 2: the real engine's one-past-the-limit rejection was already proven
    /// at the `grax` helper level (Pass 1); this proves it survives unmangled through the entire
    /// real CLI dispatch/finalizer path -- `Backend::execute_unwind_rows` -> `EmbeddedBackend` ->
    /// the worker -> `finalize_idle_statement` -- as an ordinary recoverable `Failed` diagnostic,
    /// and that the statement's own `CREATE` never partially committed any row before the cap fired.
    #[test]
    fn dispatch_line_unwind_real_embedded_execution_rejects_one_row_past_the_limit_before_any_commit(
    ) {
        let limit = grax_query::DEFAULT_APPLY_UNWIND_LIMIT as usize;
        let mut captured_out = CapturingOutput::default();
        let (authority, _path) = temporary_database_target("dispatch-unwind-one-past-limit");
        let db = create_database(&authority);
        let w = db.handle().storage().begin_write().unwrap();
        w.intern_label("Person").unwrap();
        w.intern_propkey("key").unwrap();
        w.commit().unwrap();
        drop(db);
        let database = open_database(&authority);
        let backend = embedded_backend::EmbeddedBackend::new(database.handle());

        let control = statement_control::ControlRegistry::new();
        let mut state = shell_state::PersistentShellState::new();
        let tap = discard_tap();
        let mut session =
            shell_state::ShellSession::new(&control, &backend, &mut state, &mut captured_out, &tap);

        let list_literal = format!("[{}]", vec!["0"; limit + 1].join(","));
        let line = format!(":unwind {list_literal} CREATE (:Person {{key: r}})");
        let outcome = dispatch_line(&mut session, SourceContext::TOP_LEVEL, &line, |_| {});
        assert!(
            matches!(outcome, LineOutcome::Continue(RecoverableFailure::Occurred)),
            "expected a recoverable statement failure, not a clean success or a fatal exit"
        );
        release_session(session);
        assert!(
            captured_out.err().contains("statement failed"),
            "expected a real execution-failure diagnostic on stderr, got {:?}",
            captured_out.err()
        );

        drop(backend);
        drop(database);
        let reopened = open_database(&authority);
        let result = reopened
            .handle()
            .session()
            .run(
                "MATCH (p:Person) RETURN p",
                std::collections::HashMap::new(),
            )
            .unwrap();
        assert_eq!(
            result.rows.len(),
            0,
            "the over-limit statement must fail before any row is created, not partially applied"
        );
        drop(result);
        drop(reopened);
        authority.checked_cleanup().unwrap();
    }

    /// Holistic-review Finding 2: a downstream *rendering* failure (distinct from an *execution*
    /// failure -- the engine already succeeded; formatting its result afterward is what failed) has
    /// its own separate `StatementFailure::Rendering` arm inside `finalize_idle_statement`'s match,
    /// never exercised through `:unwind` before. Proves it reports the correct diagnostic and
    /// recoverable-failure classification through the real dispatch/finalizer path.
    #[test]
    fn dispatch_line_unwind_downstream_rendering_failure_reports_through_the_real_finalizer() {
        let mut captured_out = CapturingOutput::default();
        let backend = TestBackend::new();
        backend.set_unwind_rows_result(Ok(embedded_backend::WorkerOutcome::Failed(
            StatementDiagnostic {
                failure: StatementFailure::Rendering(grax_cli::RenderError::Storage(
                    grax_storage::StorageError::Cancelled,
                )),
                source: "RETURN r".to_string(),
                elapsed: std::time::Duration::ZERO,
            },
        )));
        let control = statement_control::ControlRegistry::new();
        let mut state = shell_state::PersistentShellState::new();
        let tap = discard_tap();
        let mut session =
            shell_state::ShellSession::new(&control, &backend, &mut state, &mut captured_out, &tap);

        let outcome = dispatch_line(
            &mut session,
            SourceContext::TOP_LEVEL,
            ":unwind [\"x\"] RETURN r",
            |_| {},
        );
        assert!(
            matches!(outcome, LineOutcome::Continue(RecoverableFailure::Occurred)),
            "a downstream rendering failure must be reported as an ordinary recoverable failure"
        );
        assert!(
            captured_out.err().contains("error:"),
            "expected a rendering-failure diagnostic on stderr, got {:?}",
            captured_out.err()
        );
    }

    /// Holistic-review Finding 2: `WorkerOutcome::CancellationWon` (cancel-first arbitration, AC5)
    /// was proven at the worker layer but never through `dispatch_line`/`finalize_idle_statement`
    /// for `:unwind` specifically. Proves the cancelled statement prints no additional diagnostic
    /// (the user already knows they cancelled it) while still contributing to this line's
    /// accumulated recoverable-failure state.
    #[test]
    fn dispatch_line_unwind_cancellation_won_reports_no_diagnostic_but_marks_recoverable_failure() {
        let mut captured_out = CapturingOutput::default();
        let backend = TestBackend::new();
        backend.set_unwind_rows_result(Ok(embedded_backend::WorkerOutcome::CancellationWon));
        let control = statement_control::ControlRegistry::new();
        let mut state = shell_state::PersistentShellState::new();
        let tap = discard_tap();
        let mut session =
            shell_state::ShellSession::new(&control, &backend, &mut state, &mut captured_out, &tap);

        let outcome = dispatch_line(
            &mut session,
            SourceContext::TOP_LEVEL,
            ":unwind [\"x\"] RETURN r",
            |_| {},
        );
        assert!(
            matches!(outcome, LineOutcome::Continue(RecoverableFailure::Occurred)),
            "cancellation must still contribute to this line's recoverable-failure state"
        );
        assert_eq!(
            captured_out.err(),
            "",
            "cancel-first arbitration prints no additional diagnostic -- the user already knows \
             they cancelled it"
        );
        assert_eq!(captured_out.out(), "", "no result is ever rendered either");
    }

    /// Holistic-review Finding 2: a worker panic reaching `finalize_idle_statement`'s own
    /// `Err(panic)` arm was never exercised through `:unwind`. Proves the shell reports the real
    /// panic payload and leaves via a fatal exit code -- `dispatch_line`'s own mapping from
    /// `finalize_idle_statement`'s `Err` to `LineOutcome::Leave` -- rather than silently continuing
    /// or losing the message, mirroring the existing coverage this exact arm already has for the
    /// ordinary (non-`:unwind`) idle-statement path.
    #[test]
    fn dispatch_line_unwind_worker_panic_leaves_the_shell_with_the_real_message() {
        let mut captured_out = CapturingOutput::default();
        let backend = TestBackend::new();
        backend.set_unwind_rows_panics();
        let control = statement_control::ControlRegistry::new();
        let mut state = shell_state::PersistentShellState::new();
        let tap = discard_tap();
        let mut session =
            shell_state::ShellSession::new(&control, &backend, &mut state, &mut captured_out, &tap);

        let outcome = dispatch_line(
            &mut session,
            SourceContext::TOP_LEVEL,
            ":unwind [\"x\"] RETURN r",
            |_| {},
        );
        assert!(
            matches!(
                outcome,
                LineOutcome::Leave(LeaveReason::Other, _, RecoverableFailure::Occurred)
            ),
            "expected a fatal leave for an unrecoverable worker panic"
        );
        assert!(
            captured_out
                .err()
                .contains("error: execution worker panicked: simulated worker panic"),
            "expected the real panic payload to survive to the diagnostic stream, got {:?}",
            captured_out.err()
        );
    }

    /// A minimal [`OutputSink`] whose result-channel write always fails, so a test can drive
    /// `finalize_idle_statement`'s own `write_rendered_table` `Err` branch -- reachable but, before
    /// this holistic-review fix-up, never exercised anywhere in this file (not even through the
    /// pre-existing active-transaction path this function's logic mirrors).
    struct FailingOutputSink {
        err_events: Vec<String>,
    }

    impl OutputSink for FailingOutputSink {
        fn write_line_out(&mut self, _text: &str) -> std::io::Result<()> {
            Err(std::io::Error::other("simulated stdout write failure"))
        }

        fn write_line_err(&mut self, text: &str) {
            self.err_events.push(text.to_string());
        }

        fn write_err_raw(&mut self, text: &str) {
            self.err_events.push(text.to_string());
        }
    }

    /// Holistic-review Finding 2: `finalize_idle_statement`'s `write_rendered_table` `Err` branch
    /// had no test anywhere in this file. Proves a real result-write I/O failure through `:unwind`
    /// is reported and leaves the shell with a fatal exit code, rather than panicking or being
    /// silently swallowed.
    #[test]
    fn dispatch_line_unwind_output_write_failure_leaves_the_shell() {
        let mut captured_out = FailingOutputSink {
            err_events: Vec::new(),
        };
        let backend = TestBackend::new();
        backend.set_unwind_rows_result(Ok(embedded_backend::WorkerOutcome::Rendered(
            RenderedStatement::new("r\nx\n\nRows: 1 | Elapsed: 0ms"),
        )));
        let control = statement_control::ControlRegistry::new();
        let mut state = shell_state::PersistentShellState::new();
        let tap = discard_tap();
        let mut session =
            shell_state::ShellSession::new(&control, &backend, &mut state, &mut captured_out, &tap);

        let outcome = dispatch_line(
            &mut session,
            SourceContext::TOP_LEVEL,
            ":unwind [\"x\"] RETURN r",
            |_| {},
        );
        assert!(
            matches!(
                outcome,
                LineOutcome::Leave(LeaveReason::Other, _, RecoverableFailure::Occurred)
            ),
            "expected a fatal leave for an unrecoverable result-write I/O failure"
        );
        assert!(
            captured_out
                .err_events
                .iter()
                .any(|line| line.contains("error: failed to write result")),
            "expected the write-failure diagnostic, got {:?}",
            captured_out.err_events
        );
    }
}
