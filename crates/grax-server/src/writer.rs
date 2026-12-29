//! The single dedicated blocking writer lane (Phase 5 Slice 11b) — the P0B-decided write concurrency
//! model's core.
//!
//! [`WriterLane`] owns **exactly one** long-lived `std::thread` (`grax-writer`) that drains a **bounded
//! FIFO** submission queue (`std::sync::mpsc::sync_channel(max_write_queue_depth)`) and runs each
//! [`WriteJob`] serially through the shared storage `WriteGate`. The write drive itself is the ONE
//! canonical [`grax::drive_write_autocommit`] recipe the embedded auto-commit path also uses — there is
//! no divergent second engine, and the lane never re-assembles bind→plan→execute (Slice 11a). The lane
//! is **crate-private** and owned by [`ExecutionService`](crate::ExecutionService): writes enter ONLY
//! through [`ExecutionService::execute_write`](crate::ExecutionService::execute_write), so they can
//! never bypass the service lifecycle.
//!
//! **Why a dedicated `std::thread`, not `spawn_blocking` (unlike the read executor).** The lane is exactly one dedicated
//! blocking writer thread (ADR-019/025): a durable commit performs an fsync, so
//! the lane must NEVER fsync on an async runtime worker, and a single serial lane matches the storage
//! engine's single-writer discipline. The dedicated thread is spawned once at
//! [`ExecutionService::start`] and is independent of the caller's tokio blocking pool — the starvation
//! probe proves a submitted write commits even when the whole blocking pool is occupied. grax-server
//! still takes only tokio's `rt` + `sync` features; the queue (`std::sync::mpsc`) and the writer thread
//! (`std::thread`) are runtime-neutral, and only the per-request response travels over a
//! [`tokio::sync::oneshot`].
//!
//! **The commit point (Slice 03, `PlainWrite` only).** For a `PlainWrite` job, the per-request
//! cancel token + deadline are wired into `begin_write_controlled` (the deadline/cancel-aware gate
//! wait) and into the drive (cooperative per-row observance, Slice 11a).
//! [`grax_storage::WriteTxn::commit`] re-checks them **exactly once**, immediately before the durable
//! commit; once fsync begins it is never interrupted (a durable success is never turned into a
//! timeout/cancellation). For a `Dispatch` job (index DDL or a write-`PROFILE`), a queued job is
//! cancelled through Q17's queued-control callback. Winning Q16a `Dequeued` transfers OWNERSHIP to
//! this thread; S3a-c Story 9 then closes terminal control immediately before engine entry, and a
//! cause that won before that closure (including one racing in after `Dequeued`) refuses the drain
//! outright rather than being overwritten by it. Once the engine is entered, index DDL is still
//! refused by its token or deadline until its commit begins, and a write-`PROFILE`, for which the
//! engine exposes no controlled precommit boundary (Q18), drains to its real result.
//!
//! **Per-job panic isolation (ADR-019).** The complete controlled pipeline — `begin_write_controlled` +
//! the shared assemble/drive/commit recipe — runs inside [`std::panic::catch_unwind`]; the caught body
//! returns a typed terminal candidate, and the oneshot construction/send + the sanitized
//! [`grax_query::log_query_panic`] (never the raw payload, ADR-038) + the
//! [`grax_core::StatementOutcome::Write`] conversion all live **outside** the caught body. So a panicked
//! job yields a typed [`ServerWriteError::Panicked`] (never a channel-cancel), the sole writer thread
//! survives and continues its loop, and the `WriteTxn`'s `Drop` rolls back on the unwind (Halloween-safe).

use std::any::Any;
use std::collections::HashMap;
use std::fmt;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicU8, AtomicUsize, Ordering};
use std::sync::mpsc::{sync_channel, Receiver, SyncSender, TrySendError};
use std::sync::{Arc, Mutex, PoisonError, Weak};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use grax::{
    drive_write_autocommit_with_fallible_entry, drive_write_batch_member, ActiveServiceGuard,
    CollectedResultSet, Database, Error as GraxError,
};
use grax_core::{
    CancelSubscription, CancellationToken, Deadline, ErrorCode, MemoryGovernor, MemoryOwner,
    Reservation, ResourceLimit, StatementFailure, StatementOutcome, Value,
};
use grax_query::{
    dispatch_parsed_statement_controlled, execute_dispatched_statement, log_query_panic,
    parse_statement, result_set_into_write_outcome, DispatchError, ExecError, ParseError,
    ParsedStatement, PendingQueryLog, QueryLogCtx, StatementClass,
};
use grax_storage::{watch_commits, CommitMark, StorageError, WriteTxn};
use grax_wire::WireTerminalReason;
use tokio::sync::oneshot;

use crate::lifecycle::{HandoffError, Lifecycle, SubmissionGuard, WorkHandoff, WorkRegistration};
use crate::param_bytes::param_bytes;
use crate::query_registry::{QueryRegistration, QueryTerminalClaimResult, QueryTerminalOutcome};
use crate::resolver::{NameTableError, OwnedEntityNames, ResolvedStatementOutcome};
use crate::ServerConfig;

type ResolvedWriteResult =
    Result<(CollectedResultSet, Result<OwnedEntityNames, NameTableError>), ServerWriteError>;

/// The typed, transport-neutral terminal error of a server write (Phase 5 Slice 11b). Every cause is a
/// distinct variant — never a `Display`-substring the caller must parse — so the future transport
/// adapters (Slices 14/19) classify programmatically via [`ServerWriteError::code`]. `#[non_exhaustive]`
/// so later slices can add non-breaking variants. It mirrors the read side's
/// [`ServerReadError`](crate::ServerReadError). A **successful** write carries the core-owned
/// [`grax_core::StatementOutcome::Write`] over the response channel — there is no server success DTO.
#[non_exhaustive]
#[derive(Debug)]
pub enum ServerWriteError {
    /// The statement failed to parse. Rejected BEFORE the queue.
    Parse(ParseError),
    /// The statement is not a write: it is read-only ([`StatementClass::Read`]) or index DDL
    /// ([`StatementClass::Ddl`], which is auto-commit-only and does not run through the writer lane).
    /// Rejected BEFORE the queue.
    NotAWriteStatement {
        /// The rejected statement's syntactic class (`Read` or `Ddl`).
        class: StatementClass,
    },
    /// An `EXPLAIN`/`PROFILE` modifier — rejected BEFORE the queue (distinct from a read/DDL
    /// rejection), mirroring the read surface's reject-every-modifier gate.
    UnsupportedModifier,
    /// The bounded FIFO submission queue (`max_write_queue_depth`) is full: `try_send` returned
    /// [`TrySendError::Full`]. `code()` = `Busy`, symmetric with the read side's `AdmissionFull`.
    /// Distinct TYPED cause from [`ServerWriteError::WriteLaneBusy`] (the storage waiter cap).
    WriteQueueFull,
    /// The request's cancellation token fired before the durable commit boundary. For
    /// [`WriterJobKind::PlainWrite`]: at the pre-pipeline check (definitely not executed), during the
    /// gate wait, or during pre-commit drive — never after the commit point (a durable commit already in
    /// flight is never turned into this). A **flat** variant here marks a **gate/commit-origin**
    /// cancellation (the storage boundary reported it); a **drive-origin** cancellation instead arrives
    /// nested as `Query(Exec(Traverse(TraverseError::Cancelled)))` (still `code() == Cancelled`),
    /// preserving the origin. For [`WriterJobKind::Dispatch`] (Phase 5 Slice 20.3-Q18): Q17's
    /// queue-control race while genuinely `Queued`, or — since S3a-c Story 9 — a terminal cause that
    /// already won when the job closes terminal control immediately before engine entry, which
    /// refuses the drain. Index DDL cancelled after that reports it nested, as
    /// [`ServerWriteError::Dispatch`] or [`ServerWriteError::Statement`]; a write-`PROFILE` drains.
    Cancelled,
    /// The request's deadline expired before the durable commit boundary (same [`WriterJobKind::PlainWrite`]
    /// stages as [`ServerWriteError::Cancelled`], never after commit). A **flat** variant marks a
    /// **gate/commit-origin** timeout; a **drive-origin** one arrives nested as
    /// `Query(Exec(Traverse(TraverseError::DeadlineExceeded)))` (still `code() == DeadlineExceeded`). A
    /// dequeued [`WriterJobKind::Dispatch`] job (Phase 5 Slice 20.3-Q18) never produces this
    /// variant: S3a-c Story 9's pre-engine refusal reports the flat [`ServerWriteError::Cancelled`]
    /// regardless of which cause won, and index DDL that expires later reports `code() ==
    /// DeadlineExceeded` nested, as [`ServerWriteError::Dispatch`] or
    /// [`ServerWriteError::Statement`].
    DeadlineExceeded,
    /// The shared write lane's waiter capacity is full: `begin_write_controlled` returned the public
    /// [`StorageError::Busy`]. `code()` = `Busy`, but a distinct TYPED cause from
    /// [`ServerWriteError::WriteQueueFull`] (the lane's own submission queue).
    WriteLaneBusy,
    /// A memory governor reservation was refused (an ADR-027 memory refusal) somewhere in the gate/drive
    /// pipeline. `code()`/`source()` delegate to the inner [`ResourceLimit`].
    Resource(ResourceLimit),
    /// The write failed during bind / plan / execution / commit (the inner [`grax::Error`] carries the
    /// precise cause and code). A **drive-origin** timeout/cancellation surfaces here nested (see
    /// [`ServerWriteError::Cancelled`]/[`ServerWriteError::DeadlineExceeded`]); `code()` still delegates
    /// correctly.
    Query(GraxError),
    /// A **dispatch-lane** job (index DDL / `PROFILE`-of-a-write, Phase 5 Slice 14c) failed to
    /// parse-class-acquire-bind-plan through [`grax_query::dispatch_parsed_statement`], before any
    /// physical statement executed. `code()`/`source()` delegate to the inner [`DispatchError`]. Distinct
    /// from [`ServerWriteError::Statement`] (a *post*-dispatch execution failure) and from
    /// [`ServerWriteError::Query`] (the plain-write drive path, which does not use the dispatch engine).
    Dispatch(DispatchError),
    /// A **dispatch-lane** job's statement executed but produced a typed failure (Phase 5 Slice 14c) —
    /// e.g. a `PROFILE`-wrapped DDL's `UnsupportedStatement`, or a governor-bounded execution error. The
    /// inner [`StatementFailure`] carries the precise cause; `code()` reads its public `code` **field**
    /// (never a method). A partial plan it may carry is deliberately not surfaced here (that is the wire
    /// layer's concern).
    Statement(StatementFailure),
    /// The blocking write pipeline panicked; caught and sanitized (never a silent truncation). No raw
    /// payload is retained or logged (ADR-038). The sole writer thread survives and continues.
    Panicked,
    /// The write's execution panicked, or the writer thread stopped, after the engine's commit had
    /// begun and before a result was recorded: the change may be stored. `code()` =
    /// `OutcomeUnknown`.
    CommitUnknown,
    /// An internal invariant was violated — e.g. the submission channel was disconnected (no writer
    /// thread) or the response sender dropped without sending. Never a silent success.
    Internal,
    /// The service's [`Lifecycle`](crate::lifecycle::Lifecycle) is no longer `Running` (Phase 5 Slice
    /// 20.2 S3c), so [`crate::ExecutionService::register_writer_with_handoff`] rejected initial
    /// admission, or a later handoff seal rejected the caller-local job before `try_send` into the
    /// writer lane's bounded queue. `code()` = `Busy`, but a distinct TYPED cause from
    /// [`ServerWriteError::WriteQueueFull`] (a full submission queue) or
    /// [`ServerWriteError::WriteLaneBusy`] (a full storage waiter set) — this fires even when both are
    /// free.
    AdmissionClosed,
    /// Query-control registration failed before lifecycle or writer-lane admission. Carries an
    /// existing core classification (`Busy` or `ResourceLimit`); no writer-queue capacity is implied.
    Control(ErrorCode),
    /// The writer lane had joined this request with other callers' writes in one physical commit
    /// (write coalescing), and a panic stopped that commit before it was entered. This request's
    /// own write never landed, so resubmitting it is safe. A group that is rolled back for any
    /// other reason runs its members again one at a time and answers each with its own result, so
    /// no other failure of a neighbour reaches a caller. Never a solo-write outcome.
    BatchAborted,
}

impl ServerWriteError {
    /// The stable, transport-neutral classification of this error. `Parse`/`Resource`/`Query` delegate
    /// to the inner type's own owner-local `code()`; the facade-native variants map to pinned
    /// [`ErrorCode`]s (reusing existing codes — no new code is introduced): a read/DDL rejection mirrors
    /// the embedded `InvalidQuery`/`DdlRequiresAutoCommit` codes, `WriteQueueFull`/`WriteLaneBusy` are
    /// `Busy`, `Cancelled`/`DeadlineExceeded` map to their like-named codes, and `Panicked`/`Internal`
    /// are `InternalError`.
    pub fn code(&self) -> ErrorCode {
        match self {
            ServerWriteError::Parse(e) => e.code(),
            ServerWriteError::NotAWriteStatement { class } => match class {
                StatementClass::Ddl => ErrorCode::DdlRequiresAutoCommit,
                // A `Read` (or, defensively, a `Write` that should never reach here) is an invalid
                // submission to the write surface.
                StatementClass::Read | StatementClass::Write => ErrorCode::InvalidQuery,
            },
            ServerWriteError::UnsupportedModifier => ErrorCode::UnsupportedStatement,
            ServerWriteError::WriteQueueFull => ErrorCode::Busy,
            ServerWriteError::Cancelled => ErrorCode::Cancelled,
            ServerWriteError::DeadlineExceeded => ErrorCode::DeadlineExceeded,
            ServerWriteError::WriteLaneBusy => ErrorCode::Busy,
            ServerWriteError::Resource(e) => e.code(),
            ServerWriteError::Query(e) => e.code(),
            ServerWriteError::Dispatch(e) => e.code(),
            // `StatementFailure::code` is a public FIELD, not a method (grax-core outcome model).
            ServerWriteError::Statement(f) => f.code,
            ServerWriteError::Panicked | ServerWriteError::Internal => ErrorCode::InternalError,
            ServerWriteError::CommitUnknown => ErrorCode::OutcomeUnknown,
            ServerWriteError::AdmissionClosed => ErrorCode::Busy,
            ServerWriteError::Control(code) => *code,
            // Same treatment as `WriteQueueFull`/`WriteLaneBusy`/`AdmissionClosed`: an ordinary,
            // expected, retryable outcome under contention, never a wiring/internal failure.
            ServerWriteError::BatchAborted => ErrorCode::Busy,
        }
    }
}

impl std::fmt::Display for ServerWriteError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ServerWriteError::Parse(e) => write!(f, "failed to parse statement: {e}"),
            ServerWriteError::NotAWriteStatement { class } => write!(
                f,
                "not a write statement (class {class:?}); this surface serves write queries only \
                 (index DDL is auto-commit-only and does not run through the writer lane)"
            ),
            ServerWriteError::UnsupportedModifier => write!(
                f,
                "server write execution returns UnsupportedModifier for EXPLAIN/PROFILE"
            ),
            ServerWriteError::WriteQueueFull => write!(
                f,
                "the writer-lane submission queue (max_write_queue_depth) is full; try again later"
            ),
            ServerWriteError::Cancelled => write!(f, "the write was cancelled before commit"),
            ServerWriteError::DeadlineExceeded => {
                write!(f, "the write deadline expired before commit")
            }
            ServerWriteError::WriteLaneBusy => write!(
                f,
                "the shared write lane's waiter capacity is full; try again later"
            ),
            ServerWriteError::Resource(e) => {
                write!(f, "insufficient memory to admit the write: {e}")
            }
            ServerWriteError::Query(e) => write!(f, "write execution failed: {e}"),
            ServerWriteError::Dispatch(e) => write!(f, "dispatch failed: {e}"),
            ServerWriteError::Statement(fail) => {
                write!(f, "statement execution failed: {}", fail.public_message())
            }
            ServerWriteError::Panicked => write!(f, "the write execution pipeline panicked"),
            ServerWriteError::CommitUnknown => {
                write!(f, "the write execution stopped after its commit began")
            }
            ServerWriteError::Internal => write!(f, "internal server write error"),
            ServerWriteError::AdmissionClosed => {
                write!(
                    f,
                    "service admission is closed; the server is shutting down"
                )
            }
            ServerWriteError::Control(code) => {
                write!(
                    f,
                    "query control admission failed: {}",
                    code.public_message()
                )
            }
            ServerWriteError::BatchAborted => write!(
                f,
                "the coalesced batch this write shared a commit with was aborted before its commit; \
                 retrying is safe"
            ),
        }
    }
}

impl std::error::Error for ServerWriteError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            ServerWriteError::Parse(e) => Some(e),
            ServerWriteError::Resource(e) => Some(e),
            ServerWriteError::Query(e) => Some(e),
            // `DispatchError` derives `thiserror::Error`, so it is a real error source. A
            // `StatementFailure` is a sanitized, code-only value (no inner source), so it has none.
            ServerWriteError::Dispatch(e) => Some(e),
            ServerWriteError::Statement(_) => None,
            _ => None,
        }
    }
}

/// The answer for a write whose execution stopped without a result: `otherwise`, unless the
/// engine's commit had begun for it.
fn stopped(commit_mark: &CommitMark, otherwise: ServerWriteError) -> ServerWriteError {
    if commit_mark.is_raised() {
        ServerWriteError::CommitUnknown
    } else {
        otherwise
    }
}

/// Map a **gate-origin** public [`StorageError`] (from `begin_write_controlled`) to a typed terminal.
/// Discriminant-matches only (never error text): the cancel/deadline/lane-busy/resource boundary
/// failures get their dedicated flat variants; anything else surfaces as a [`ServerWriteError::Query`]
/// carrying the public error, never the `pub(crate)` `GateError`.
fn map_gate_error(e: StorageError) -> ServerWriteError {
    match e {
        StorageError::Cancelled => ServerWriteError::Cancelled,
        StorageError::DeadlineExceeded => ServerWriteError::DeadlineExceeded,
        StorageError::Busy { .. } => ServerWriteError::WriteLaneBusy,
        StorageError::Resource(r) => ServerWriteError::Resource(r),
        other => ServerWriteError::Query(GraxError::Storage(other)),
    }
}

/// Map a drive/commit-origin [`grax::Error`] (from [`grax::drive_write_autocommit`]) to a typed
/// terminal, **preserving the timeout/cancel origin**. A **commit-origin**
/// rejection re-surfaces the storage boundary error nested as `Exec(Storage(..))` and is mapped to the
/// **flat** `Cancelled`/`DeadlineExceeded`/`WriteLaneBusy`/`Resource` variant; a **drive-origin**
/// rejection (an operator drive abort, `Exec(Traverse(..))`) is left nested inside
/// [`ServerWriteError::Query`] — so the two are matchable while both stay `code()`-correct.
fn map_drive_error(e: GraxError) -> ServerWriteError {
    match e {
        // Commit-point rejections: the `WriteTxn::commit` pre-check reported the storage boundary
        // error, converted to `ExecError::Storage(..)` by `execute_write_and_commit`.
        GraxError::Exec(ExecError::Storage(StorageError::Cancelled)) => ServerWriteError::Cancelled,
        GraxError::Exec(ExecError::Storage(StorageError::DeadlineExceeded)) => {
            ServerWriteError::DeadlineExceeded
        }
        GraxError::Exec(ExecError::Storage(StorageError::Busy { .. })) => {
            ServerWriteError::WriteLaneBusy
        }
        GraxError::Exec(ExecError::Storage(StorageError::Resource(r))) => {
            ServerWriteError::Resource(r)
        }
        // Storage/resource errors surfaced at the top level (e.g. from plan-time seed selection).
        GraxError::Storage(StorageError::Cancelled) => ServerWriteError::Cancelled,
        GraxError::Storage(StorageError::DeadlineExceeded) => ServerWriteError::DeadlineExceeded,
        GraxError::Storage(StorageError::Busy { .. }) => ServerWriteError::WriteLaneBusy,
        GraxError::Storage(StorageError::Resource(r)) => ServerWriteError::Resource(r),
        GraxError::Resource(r) => ServerWriteError::Resource(r),
        // Everything else — INCLUDING a drive-origin `Exec(Traverse(Cancelled/DeadlineExceeded))` —
        // stays nested so the origin is preserved; `code()` still delegates correctly.
        other => ServerWriteError::Query(other),
    }
}

/// Which execution pipeline the writer thread runs a dequeued [`WriteJob`] through (Phase 5 Slice 14c).
/// A discriminant alongside the SAME job envelope — never a stripped-down struct: BOTH kinds carry the
/// full `src`/`parsed`/`params`/`cancel`/`deadline`/`respond` set, so `cancel-on-drop` and Q17's
/// pre-dequeue Q16a queue-control race apply identically to both. Only the POST-dequeue classification
/// differs (Phase 5 Slice 20.3-Q18): `PlainWrite` still observes `cancel`/`deadline` immediately before
/// its controlled pipeline, while `Dispatch` closes terminal control, S3a-c Story 9's boundary,
/// immediately before engine entry, and reports the engine's actual result. Index DDL hands the
/// engine `cancel`/`deadline`; a write-`PROFILE` drains unconditionally once entered.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum WriterJobKind {
    /// A `StatementClass::Write` auto-commit query: run the controlled `begin_write_controlled` →
    /// `drive_write_autocommit` pipeline (Slice 11a/11b, unchanged), yielding a
    /// [`StatementOutcome::Write`].
    PlainWrite,
    /// Index DDL (`StatementClass::Ddl`) or a `PROFILE`-of-a-write, routed here because its effective
    /// class runs on the writer lane (ADR-029). Runs the shared `grax_query::dispatch` engine
    /// (`dispatch_parsed_statement` → `execute_dispatched_statement`), yielding the engine's own
    /// [`StatementOutcome`] directly (a DDL registration `Ddl`, an EXPLAIN/PROFILE `Plan`, or a write
    /// `Write`) — no `result_set_into_write_outcome` conversion. A queued job is cancelled through
    /// Q17's queue control. Winning `Dequeued` (Phase 5 Slice 20.3-Q18) transfers OWNERSHIP to the
    /// writer thread, and a cause that won before S3a-c Story 9's terminal-control closure refuses
    /// the drain outright. Once the engine is entered, no query control reaches the job, and a
    /// write-`PROFILE` drains to its real result. Index DDL still ends, storing nothing, if its
    /// token is cancelled or its deadline passes while it waits for the write lane or before it
    /// commits. Both branches win Q16a's `FinishDequeued` edge.
    Dispatch,
}

/// One writer job's arbitration phase (Phase 5 Slice 20.3-Q16a central design lock). Encoded as an
/// explicit six-value byte — never produced via `transmute`/pointer cast/unsafe; every raw byte this
/// module ever writes is one of these six constants, and [`WriterJobArbitration::decode_phase`] decodes
/// exhaustively. An unrecognized byte is unreachable under safe code, since only these six values
/// are ever stored.
#[repr(u8)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum WriterJobPhase {
    Queued = 0,
    QueueControlWon = 1,
    Dequeued = 2,
    PrecommitControlWon = 3,
    CommitEntered = 4,
    WriterFinished = 5,
}

/// The exact six legal Q16a arbitration edges. Carried only inside a successful
/// [`WriterJobTransitionWin`] — never constructed independently of a real CAS win.
// Q17: `QueueControl`/`Dequeue` production-live. Q18: `FinishDequeued` production-live (dispatch
// drain). Q19: `PrecommitControl`/`CommitEntry`/`FinishCommitted` production-live (plain-write edges).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum WriterJobTransition {
    /// `Queued -> QueueControlWon`.
    QueueControl,
    /// `Queued -> Dequeued`.
    Dequeue,
    /// `Dequeued -> PrecommitControlWon` (`WriterJobKind::PlainWrite` only).
    PrecommitControl,
    /// `Dequeued -> CommitEntered` (`WriterJobKind::PlainWrite` only).
    CommitEntry,
    /// `Dequeued -> WriterFinished`: a proven no-commit plain result, or a completed dispatch drain
    /// (Phase 5 Slice 20.3-Q18 makes the dispatch-drain case production-live; Q19 wires the plain
    /// no-commit case).
    FinishDequeued,
    /// `CommitEntered -> WriterFinished` (`WriterJobKind::PlainWrite` only).
    FinishCommitted,
}

/// The sole authority a successful Q16a arbitration CAS returns. Deliberately not
/// `Clone`/`Copy`: only the one actor whose `compare_exchange` actually won may hold it, and it carries
/// no terminal value, response sender, or `Drop` behavior — [`WriterTerminalPublisher::from_winner`]
/// (Q16b) consumes it, by value, alongside an already-constructed typed candidate. A losing or
/// kind-denied attempt never produces one.
// Staged (Phase 5 Slice 20.3-Q16a/Q16b/Q17): `WriterTerminalPublisher::from_winner` reads the wrapped
// transition via `transition()` in its own (still Q16b-unattached) test proof, and Q17/Q18/Q19's real
// `QueueControl`/`Dequeue`/`FinishDequeued`/`PrecommitControl`/`CommitEntry`/`FinishCommitted`
// consumers all read it directly. No production writer path calls `from_winner` yet — Q20 is where
// Q16b's publisher is finally attached to production. Removed once that consumer exists.
#[derive(Debug)]
struct WriterJobTransitionWin(WriterJobTransition);

impl WriterJobTransitionWin {
    /// Which of the six locked edges this token authorizes.
    fn transition(&self) -> WriterJobTransition {
        self.0
    }
}

/// The complete result of one Q16a arbitration attempt. `Lost` and `NotApplicable` each carry the
/// phase observed at the failed attempt, so a losing or denied caller can decide what to do next
/// without a second load of the phase.
// Staged (Phase 5 Slice 20.3-Q16a/Q17): `Won`/`Lost` are already read by Q17's real
// `attempt_queue_control_cancel`/`try_into_dequeued` production consumers. `NotApplicable`'s fields are
// constructed only by the still-unattached kind-gated methods — Q18/Q19 wire those real actors.
#[derive(Debug)]
enum WriterJobArbitrationAttempt {
    Won(WriterJobTransitionWin),
    Lost {
        observed: WriterJobPhase,
    },
    #[allow(dead_code)]
    NotApplicable {
        kind: WriterJobKind,
        observed: WriterJobPhase,
    },
}

/// The shared allocation behind every [`WriterJobArbitration`] clone (Phase 5 Slice 20.3-Q16a): one
/// immutable job kind plus the one `AtomicU8` phase. No second atomic, lock, terminal cell, or payload
/// lives here.
struct WriterJobArbitrationInner {
    // Read by the kind-gated methods try_win_precommit_control/try_win_commit_entry/
    // try_finish_committed (all now production-live as of Q19).
    kind: WriterJobKind,
    phase: AtomicU8,
}

/// One writer job's arbitration handle — the Q16a central design lock.
/// Cloning shares the same underlying atomic: it
/// creates no second state authority, only a second racing view, which is exactly what lets the real
/// queue-control cancellation callback (Q17) and the dedicated writer thread compete on the SAME
/// object. This type and its six named transition methods are the ENTIRE mechanism — no raw
/// store/swap/reset or generic `transition(from, to)` is exposed. (`kind()`, added for the
/// write-coalescing plumbing, is a plain field read, not a seventh transition.) Q17 attaches the real `Queued -> QueueControlWon` /
/// `Queued -> Dequeued` frontier in production (see [`WriterJobClaim`]); Q18 attaches the real
/// `Dequeued -> WriterFinished` dispatch-drain frontier; Q19 attaches the real `PlainWrite`
/// precommit/commit-entry/committed finish frontiers. The primitive itself is still proved directly
/// by `writer::phase5_tests::writer_job_arbitration_enforces_locked_graph_and_single_winners`.
#[derive(Clone)]
struct WriterJobArbitration(Arc<WriterJobArbitrationInner>);

impl WriterJobArbitration {
    /// Construct one arbiter for `kind`, initialized to `Queued`. Callers must not expose/arm/clone this
    /// to a second actor until the real enqueue (`try_send`) has already returned `Ok(())` — a
    /// rule enforced by Q17's `WriterJobClaim`/`WriterQueueControlArm` production wiring
    /// ([`WriterJobClaim::new_job`] seals the arm as a dormant `Weak` until
    /// [`WriterQueueControlArm::arm_after_enqueue`] runs post-`try_send`), not by this constructor.
    fn new(kind: WriterJobKind) -> Self {
        WriterJobArbitration(Arc::new(WriterJobArbitrationInner {
            kind,
            phase: AtomicU8::new(WriterJobPhase::Queued as u8),
        }))
    }

    /// This job's kind, set once at construction (`WriterJobArbitrationInner.kind`) and never
    /// mutated. Unlike the payload (moved out exactly once by whichever Q16a frontier wins), `kind`
    /// lives outside the claim mutex and carries no ownership — reading it attempts no arbitration
    /// transition and is safe to call on a still-`Queued` job, before any dequeue decision is made
    /// (`WriteJob::kind`, used by `drain_coalescible_batch` to decide coalescibility without
    /// committing to dequeue).
    fn kind(&self) -> WriterJobKind {
        self.0.kind
    }

    /// Exhaustively decode a raw phase byte. Every byte this module ever writes is one of the six named
    /// constants below, so this can never observe an unrecognized value under safe code.
    fn decode_phase(byte: u8) -> WriterJobPhase {
        match byte {
            b if b == WriterJobPhase::Queued as u8 => WriterJobPhase::Queued,
            b if b == WriterJobPhase::QueueControlWon as u8 => WriterJobPhase::QueueControlWon,
            b if b == WriterJobPhase::Dequeued as u8 => WriterJobPhase::Dequeued,
            b if b == WriterJobPhase::PrecommitControlWon as u8 => {
                WriterJobPhase::PrecommitControlWon
            }
            b if b == WriterJobPhase::CommitEntered as u8 => WriterJobPhase::CommitEntered,
            b if b == WriterJobPhase::WriterFinished as u8 => WriterJobPhase::WriterFinished,
            other => unreachable!(
                "WriterJobArbitration only ever writes one of six named phase bytes; observed {other}"
            ),
        }
    }

    /// A non-mutating snapshot of the current phase: `Acquire`, never a substitute for a CAS —
    /// no caller may use this followed by an unguarded side effect as a stand-in for winning a
    /// transition.
    // Staged (Phase 5 Slice 20.3-Q16a/Q17): only the still-unattached kind-gated methods below call
    // this; no production caller reads a snapshot yet.
    #[allow(dead_code)]
    fn phase(&self) -> WriterJobPhase {
        Self::decode_phase(self.0.phase.load(Ordering::Acquire))
    }

    /// The one shared CAS shape every named edge below hard-codes its own `from`/`to` literals into —
    /// private and not a caller-visible generic `transition(from, to)`: every actual call site in
    /// this module still names one fixed edge.
    fn try_cas(&self, from: WriterJobPhase, to: WriterJobPhase) -> Result<(), WriterJobPhase> {
        match self.0.phase.compare_exchange(
            from as u8,
            to as u8,
            Ordering::AcqRel,
            Ordering::Acquire,
        ) {
            Ok(_) => Ok(()),
            Err(observed) => Err(Self::decode_phase(observed)),
        }
    }

    /// Edge 1: `Queued -> QueueControlWon`. Legal for either job kind, only after the caller's real
    /// enqueue has already succeeded.
    fn try_win_queue_control(&self) -> WriterJobArbitrationAttempt {
        match self.try_cas(WriterJobPhase::Queued, WriterJobPhase::QueueControlWon) {
            Ok(()) => WriterJobArbitrationAttempt::Won(WriterJobTransitionWin(
                WriterJobTransition::QueueControl,
            )),
            Err(observed) => WriterJobArbitrationAttempt::Lost { observed },
        }
    }

    /// Edge 2: `Queued -> Dequeued`. Legal only for the sole dedicated writer thread, immediately after
    /// a real receive and before any other per-job work.
    fn try_win_dequeue(&self) -> WriterJobArbitrationAttempt {
        match self.try_cas(WriterJobPhase::Queued, WriterJobPhase::Dequeued) {
            Ok(()) => WriterJobArbitrationAttempt::Won(WriterJobTransitionWin(
                WriterJobTransition::Dequeue,
            )),
            Err(observed) => WriterJobArbitrationAttempt::Lost { observed },
        }
    }

    /// Edge 3: `Dequeued -> PrecommitControlWon`. `WriterJobKind::Dispatch` is structurally
    /// `NotApplicable` before any CAS: a write-`PROFILE` has no controlled precommit API, and index
    /// DDL checks its token and deadline inside storage, outside this graph.
    // Phase 5 Slice 20.3-Q19: production-live for the plain-write pre-pipeline cancel/deadline check.
    fn try_win_precommit_control(&self) -> WriterJobArbitrationAttempt {
        if self.0.kind != WriterJobKind::PlainWrite {
            return WriterJobArbitrationAttempt::NotApplicable {
                kind: self.0.kind,
                observed: self.phase(),
            };
        }
        match self.try_cas(
            WriterJobPhase::Dequeued,
            WriterJobPhase::PrecommitControlWon,
        ) {
            Ok(()) => WriterJobArbitrationAttempt::Won(WriterJobTransitionWin(
                WriterJobTransition::PrecommitControl,
            )),
            Err(observed) => WriterJobArbitrationAttempt::Lost { observed },
        }
    }

    /// Edge 4: `Dequeued -> CommitEntered`. `WriterJobKind::Dispatch` is structurally `NotApplicable`
    /// before any CAS — dispatch has no authoritative commit boundary this graph may use.
    // Phase 5 Slice 20.3-Q19: production-live for the commit-entry callback in the plain drive.
    fn try_win_commit_entry(&self) -> WriterJobArbitrationAttempt {
        if self.0.kind != WriterJobKind::PlainWrite {
            return WriterJobArbitrationAttempt::NotApplicable {
                kind: self.0.kind,
                observed: self.phase(),
            };
        }
        match self.try_cas(WriterJobPhase::Dequeued, WriterJobPhase::CommitEntered) {
            Ok(()) => WriterJobArbitrationAttempt::Won(WriterJobTransitionWin(
                WriterJobTransition::CommitEntry,
            )),
            Err(observed) => WriterJobArbitrationAttempt::Lost { observed },
        }
    }

    /// Edge 5: `Dequeued -> WriterFinished`. Legal for the sole writer thread with a proven no-commit
    /// plain result, or any completed dispatch drain — both job kinds use this edge, so no
    /// kind check gates it.
    // Phase 5 Slice 20.3-Q18: production-live for the dispatch-drain case (`process_job`'s
    // `WriterJobKind::Dispatch` arm). Q19 still wires the plain-write proven-no-commit caller.
    fn try_finish_dequeued(&self) -> WriterJobArbitrationAttempt {
        match self.try_cas(WriterJobPhase::Dequeued, WriterJobPhase::WriterFinished) {
            Ok(()) => WriterJobArbitrationAttempt::Won(WriterJobTransitionWin(
                WriterJobTransition::FinishDequeued,
            )),
            Err(observed) => WriterJobArbitrationAttempt::Lost { observed },
        }
    }

    /// Edge 6: `CommitEntered -> WriterFinished`. `WriterJobKind::Dispatch` is structurally
    /// `NotApplicable` before any CAS: `CommitEntered` itself is unreachable for `Dispatch`
    /// (edge 4 already denies it), so this method locks the same explicit kind gate as
    /// `try_win_precommit_control`/`try_win_commit_entry` rather than relying on that reachability
    /// argument alone.
    // Phase 5 Slice 20.3-Q19: production-live for the plain-write commit-finish path.
    fn try_finish_committed(&self) -> WriterJobArbitrationAttempt {
        if self.0.kind != WriterJobKind::PlainWrite {
            return WriterJobArbitrationAttempt::NotApplicable {
                kind: self.0.kind,
                observed: self.phase(),
            };
        }
        match self.try_cas(
            WriterJobPhase::CommitEntered,
            WriterJobPhase::WriterFinished,
        ) {
            Ok(()) => WriterJobArbitrationAttempt::Won(WriterJobTransitionWin(
                WriterJobTransition::FinishCommitted,
            )),
            Err(observed) => WriterJobArbitrationAttempt::Lost { observed },
        }
    }
}

/// The exact typed writer terminal Q16b publishes:
/// the current writer-lane response
/// candidate, named so the publisher never invents a second shape or clones it merely to keep an
/// internal record.
type WriterTerminalCandidate = Result<ResolvedStatementOutcome, ServerWriteError>;

/// How a write that shutdown waited for ended.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum WriteStatus {
    Committed,
    Failed,
    /// The commit failed without proving that nothing was written, or the write's execution stopped
    /// after its commit had begun.
    Unknown,
}

/// The outcome of one write that a hosted shutdown waited for.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AwaitedWrite {
    request_id: Option<Arc<str>>,
    status: WriteStatus,
    code: Option<ErrorCode>,
    delivered: bool,
}

impl AwaitedWrite {
    /// The id the request carried, if it carried one.
    pub fn request_id(&self) -> Option<&str> {
        self.request_id.as_deref()
    }

    pub fn status(&self) -> WriteStatus {
        self.status
    }

    /// The error code of a write that did not report success.
    pub fn code(&self) -> Option<ErrorCode> {
        self.code
    }

    /// Whether the outcome reached the caller that submitted the write.
    pub fn delivered(&self) -> bool {
        self.delivered
    }
}

/// The writes a hosted shutdown waited for, as they were when its report was published, or, from a
/// [`LateClose`](crate::LateClose), when they were read again after the durable work had finished.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct WritesAtShutdown {
    entries: Vec<AwaitedWrite>,
    unpublished: usize,
}

impl WritesAtShutdown {
    /// One entry per outcome published, in the order of publication.
    pub fn entries(&self) -> &[AwaitedWrite] {
        &self.entries
    }

    /// How many awaited writes ended without an outcome. Zero unless one was lost.
    pub fn unpublished(&self) -> usize {
        self.unpublished
    }
}

/// The writer lane's record of the writes shutdown waits for. Off until turned on.
///
/// Lock order: this record's mutex, then the lifecycle state's. Nothing takes the record's while it
/// holds the state's.
#[derive(Default)]
pub(crate) struct WriteRecord {
    state: Mutex<Option<Recording>>,
    #[cfg(test)]
    hooks: Mutex<RecordHooks>,
}

struct Recording {
    writes: WritesAtShutdown,
    capacity: usize,
    overflow: usize,
}

impl Recording {
    fn new(capacity: usize) -> Self {
        Recording {
            writes: WritesAtShutdown {
                entries: Vec::with_capacity(capacity),
                unpublished: 0,
            },
            capacity,
            overflow: 0,
        }
    }
}

impl WriteRecord {
    /// Turn the record on if admission is sealed; otherwise, or if it is already on, do nothing.
    ///
    /// The record is locked across the count, so no publication falls between sizing and recording.
    /// The count cannot grow once sealed, and every job that can still publish holds its
    /// registration until after it has, so it bounds the entries.
    pub(crate) fn turn_on_if_sealed(&self, lifecycle: &Lifecycle) {
        {
            let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            if state.is_some() {
                return;
            }
            let Some(writers) = lifecycle.sealed_writer_count() else {
                return;
            };
            #[cfg(test)]
            self.hold(|hooks| hooks.sizing.clone());
            *state = Some(Recording::new(writers));
        }
        #[cfg(test)]
        self.hold(|hooks| hooks.after_turn_on.clone());
    }

    /// The record as it stands and how many entries did not fit, or `None` if it was never turned on.
    pub(crate) fn snapshot(&self) -> Option<(WritesAtShutdown, usize)> {
        #[cfg(test)]
        if let Some(reached) = &self.hooks().snapshot_reached {
            let _ = reached.send(());
        }
        let state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        state
            .as_ref()
            .map(|recording| (recording.writes.clone(), recording.overflow))
    }

    fn append(&self, write: AwaitedWrite) {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(recording) = state.as_mut() else {
            return;
        };
        #[cfg(test)]
        self.observe_registered();
        if recording.writes.entries.len() < recording.capacity {
            recording.writes.entries.push(write);
        } else {
            recording.overflow += 1;
        }
    }

    fn count_unpublished(&self) {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(recording) = state.as_mut() {
            #[cfg(test)]
            self.observe_registered();
            recording.writes.unpublished += 1;
        }
    }
}

/// Rides with an accepted job until its outcome is published. Dropped still armed, it counts a
/// write that ended without an outcome. Declared before the job's registration, so that the count is in
/// before the wait for the registration can end.
struct Unpublished {
    record: Arc<WriteRecord>,
    armed: bool,
    /// What a write lost ahead of its seal is logged with. The seal clears it: the sealed result is
    /// the truth of such a write, also if it is then lost.
    lost: Option<LostWrite>,
}

struct LostWrite {
    commit_mark: CommitMark,
    request_id: Option<Arc<str>>,
}

impl Unpublished {
    fn new(
        record: &Arc<WriteRecord>,
        commit_mark: &CommitMark,
        request_id: &Option<Arc<str>>,
    ) -> Self {
        Unpublished {
            record: Arc::clone(record),
            armed: true,
            lost: Some(LostWrite {
                commit_mark: commit_mark.clone(),
                request_id: request_id.clone(),
            }),
        }
    }
}

impl Drop for Unpublished {
    /// Counts the lost write, then logs one whose commit had begun. Its `write_outcome` event says
    /// `delivered=false` because the writer sent no result; the caller may still have been answered
    /// `OUTCOME_UNKNOWN` through the closed channel. This drop runs during an unwind, where a
    /// panicking log subscriber would abort the process, so the event is contained.
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        self.record.count_unpublished();
        let Some(lost) = self.lost.take().filter(|l| l.commit_mark.is_raised()) else {
            return;
        };
        if let Err(payload) = catch_unwind(AssertUnwindSafe(|| {
            write_outcome_event(
                lost.request_id.as_deref(),
                WriterDefinitiveStatus::Unknown,
                false,
            );
        })) {
            dispose_join_panic_payload(payload);
        }
    }
}

struct RecordSlot {
    marker: Unpublished,
    request_id: Option<Arc<str>>,
}

impl RecordSlot {
    fn append(mut self, publication: WriterTerminalPublication) {
        self.marker.armed = false;
        let (status, code) = match publication.terminal.status {
            WriterDefinitiveStatus::Committed => (WriteStatus::Committed, None),
            WriterDefinitiveStatus::Failed(code) => (WriteStatus::Failed, Some(code)),
            WriterDefinitiveStatus::Unknown => {
                (WriteStatus::Unknown, Some(ErrorCode::OutcomeUnknown))
            }
        };
        self.marker.record.append(AwaitedWrite {
            request_id: self.request_id,
            status,
            code,
            delivered: publication.delivery == WriterResponseDelivery::Delivered,
        });
    }
}

/// The stable classification the publisher records before any response attempt. The mapping is
/// total: `Ok(_)` is `Committed`, an error with the code `OutcomeUnknown` is `Unknown`, and any
/// other error is `Failed` with its code.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum WriterDefinitiveStatus {
    Committed,
    Failed(ErrorCode),
    Unknown,
}

impl WriterDefinitiveStatus {
    fn of<T>(candidate: &Result<T, ServerWriteError>) -> Self {
        match candidate {
            Ok(_) => Self::Committed,
            Err(error) => match error.code() {
                ErrorCode::OutcomeUnknown => Self::Unknown,
                code => Self::Failed(code),
            },
        }
    }
}

/// The one immutable internal terminal record a [`WriterTerminalPublisher`] stores independently of
/// response delivery: the exact Q16a terminal-winning edge plus the stable status above. It
/// deliberately retains no detailed result/error payload, request source, transaction, or backend —
/// Q22's later correlated event combines this with the job's own `request_id`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct WriterDefinitiveTerminal {
    transition: WriterJobTransition,
    status: WriterDefinitiveStatus,
}

/// Whether the one nonblocking response attempt actually reached a live receiver. Delivery
/// metadata only: a dropped receiver never changes, weakens, or reinterprets the recorded
/// [`WriterDefinitiveTerminal`] (response delivery is not outcome truth).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum WriterResponseDelivery {
    Delivered,
    ReceiverDropped,
}

/// The cached, byte-for-byte-identical receipt every concurrent or repeated
/// [`WriterTerminalPublisher::publish`] caller observes: the immutable terminal plus this
/// one response attempt's delivery outcome.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct WriterTerminalPublication {
    terminal: WriterDefinitiveTerminal,
    delivery: WriterResponseDelivery,
}

/// The one sealed candidate/sender pair behind a [`WriterTerminalPublisher`]. The two stable,
/// externally observable shapes are `pending_response: Some, publication: None` (sealed, not yet
/// attempted) and `pending_response: None, publication: Some(_)` (the one response attempt completed).
/// The only permitted transient — both `None` — exists solely while [`finish_terminal_publication`]
/// holds exclusive access (the publisher's own mutex in `publish()`, or `Mutex::get_mut` in the
/// final-inner `Drop`), so no observer can ever see it.
struct WriterTerminalPublisherState {
    terminal: WriterDefinitiveTerminal,
    pending_response: Option<(
        oneshot::Sender<WriterTerminalCandidate>,
        WriterTerminalCandidate,
    )>,
    publication: Option<WriterTerminalPublication>,
    /// Taken by the one publication.
    slot: Option<RecordSlot>,
}

/// The shared allocation behind every [`WriterTerminalPublisher`] clone: one mutex over the one
/// sealed candidate/sender pair. Per-terminal, never global/static, and contains no
/// queue/dequeue/precommit/commit phase — [`WriterJobArbitration`] remains the sole arbiter; this mutex
/// only single-flights identical post-win publication calls.
struct WriterTerminalPublisherInner {
    state: Mutex<WriterTerminalPublisherState>,
}

/// The one nonblocking finish helper shared by [`WriterTerminalPublisher::publish`] and the final-inner
/// `Drop` fallback. Caller must already hold exclusive access to `state`. Idempotent: a
/// second call observes `publication: Some(_)` and returns the cached receipt without touching
/// `pending_response` again. The only side effect is one nonblocking `oneshot::Sender::send`; no
/// blocking wait, allocation beyond the returned copy, logging, or callback occurs here.
fn finish_terminal_publication(
    state: &mut WriterTerminalPublisherState,
) -> WriterTerminalPublication {
    if let Some(publication) = state.publication {
        return publication;
    }
    let (respond, candidate) = state.pending_response.take().expect(
        "WriterTerminalPublisherState invariant (§4.2): publication is None only while \
         pending_response is Some",
    );
    let (delivery, lost_candidate) = match respond.send(candidate) {
        Ok(()) => (WriterResponseDelivery::Delivered, None),
        Err(returned_candidate) => (
            WriterResponseDelivery::ReceiverDropped,
            Some(returned_candidate),
        ),
    };
    let publication = WriterTerminalPublication {
        terminal: state.terminal,
        delivery,
    };
    // Cache the receipt BEFORE dropping any receiver-rejected candidate:
    // if the candidate's own destructor unexpectedly panics, poison recovery must still observe this
    // already-completed publication rather than losing finalization (a panic here would otherwise
    // leave `pending_response`/`publication` both `None` — an unrecoverable, externally-observable
    // violation of the two-stable-shape invariant).
    state.publication = Some(publication);
    if let Some(slot) = state.slot.take() {
        slot.append(publication);
    }
    drop(lost_candidate);
    publication
}

/// Returned when [`WriterTerminalPublisher::from_winner`] is called with a phase-authority token
/// (`Dequeue`/`CommitEntry`) rather than a terminal-winning one. All three original inputs are
/// returned by value so a wrong-phase call is non-destructive: it neither sends a response, records a
/// terminal, nor drops caller ownership.
struct WriterTerminalPublishRejection {
    win: WriterJobTransitionWin,
    candidate: WriterTerminalCandidate,
    respond: oneshot::Sender<WriterTerminalCandidate>,
}

/// The exactly-once writer terminal publisher.
/// Constructed only from a consumed Q16a
/// terminal-winning [`WriterJobTransitionWin`] plus its already-built [`WriterTerminalCandidate`] and the
/// existing one-shot response sender; single-flights every subsequent concurrent/repeated publication
/// call so the response sender is consumed at most once and every caller observes the same cached
/// receipt. It is never a second write arbiter: it holds no queue/precommit/commit authority and
/// never chooses between candidates, only ever finishing the one already-sealed candidate. Still
/// entirely staged: nothing in `grax-server` constructs this yet — Q17 deliberately landed direct
/// cancellation delivery instead (its queue-control win sends `Cancelled` straight over the existing
/// oneshot, never through this publisher); Q20 is the real production integration point, placing it in
/// the aggregate F-R2 owner; Q22 attaches the correlated outcome-event enqueue. The primitive is proved
/// directly by `writer::phase5_tests::writer_terminal_publisher_singleflights_duplicate_completion`.
#[derive(Clone)]
struct WriterTerminalPublisher(Arc<WriterTerminalPublisherInner>);

impl WriterTerminalPublisher {
    /// The Q16b internal-terminal-publication linearization point: consuming a terminal-winning
    /// token means the token has been used and the immutable terminal is now recorded independently of
    /// delivery. Only `QueueControl`/`PrecommitControl`/`FinishDequeued`/`FinishCommitted` may construct
    /// a publisher; `Dequeue`/`CommitEntry` are phase-authority edges and are rejected without a record
    /// or send. No Q16a atomic is loaded or mutated here — the token's own carried transition suffices.
    ///
    /// The `Err` is boxed (`clippy::result_large_err`): [`WriterTerminalPublishRejection`] carries the
    /// full owned candidate/sender so a wrong-phase call stays non-destructive, which makes it large
    /// relative to the success handle. Boxing only the rejection changes no ownership/ordering rule on
    /// the publication path — ownership still moves once, by value, on either path.
    fn from_winner(
        win: WriterJobTransitionWin,
        candidate: WriterTerminalCandidate,
        respond: oneshot::Sender<WriterTerminalCandidate>,
    ) -> Result<WriterTerminalPublisher, Box<WriterTerminalPublishRejection>> {
        let transition = win.transition();
        match transition {
            WriterJobTransition::Dequeue | WriterJobTransition::CommitEntry => {
                Err(Box::new(WriterTerminalPublishRejection {
                    win,
                    candidate,
                    respond,
                }))
            }
            WriterJobTransition::QueueControl
            | WriterJobTransition::PrecommitControl
            | WriterJobTransition::FinishDequeued
            | WriterJobTransition::FinishCommitted => {
                let status = WriterDefinitiveStatus::of(&candidate);
                Ok(WriterTerminalPublisher(Arc::new(
                    WriterTerminalPublisherInner {
                        state: Mutex::new(WriterTerminalPublisherState {
                            terminal: WriterDefinitiveTerminal { transition, status },
                            pending_response: Some((respond, candidate)),
                            publication: None,
                            slot: None,
                        }),
                    },
                )))
            }
        }
    }

    /// Have the one publication recorded. Called before [`WriterTerminalPublisher::publish`].
    fn record_into(&self, slot: RecordSlot) {
        let mut state = self.0.state.lock().unwrap_or_else(PoisonError::into_inner);
        state.slot = Some(slot);
    }

    /// Perform the one nonblocking response attempt for this sealed candidate, or return the already-
    /// cached receipt if a concurrent or prior call already completed it. Every caller — original
    /// or duplicate — observes byte-for-byte the same [`WriterTerminalPublication`]; the first caller
    /// does not "win" anything Q16a has not already decided.
    fn publish(&self) -> WriterTerminalPublication {
        let mut state = self.0.state.lock().unwrap_or_else(PoisonError::into_inner);
        finish_terminal_publication(&mut state)
    }

    /// The immutable internal terminal, present as soon as `from_winner` succeeds — before `publish()`
    /// or the final-inner `Drop` fallback ever attempts a response. A dropped receiver changes
    /// only the cached [`WriterResponseDelivery`]; it never replaces `Committed`/`Failed`, changes the
    /// error code, or produces `OutcomeUnknown`.
    #[allow(dead_code)] // Only used in the Q16b test; no production caller yet (Q22 will add one).
    fn definitive_terminal(&self) -> WriterDefinitiveTerminal {
        self.0
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .terminal
    }
}

impl Drop for WriterTerminalPublisherInner {
    /// The Q16a panic-safe last-owner fallback: when the final publisher handle is dropped,
    /// finish any still-pending publication through the same shared helper — a no-op if `publish()`
    /// already cached a receipt. Runs on whatever thread drops the last handle; never blocks, logs,
    /// allocates beyond the helper's own return value, or assumes a Tokio context.
    fn drop(&mut self) {
        let state = self.state.get_mut().unwrap_or_else(PoisonError::into_inner);
        if state.pending_response.is_some() {
            finish_terminal_publication(state);
        }
    }
}

/// The Writer registration owner (Phase 5 Slice 20.2 S3f1). Held inside [`WriterJobPayload`] (Phase 5
/// Slice 20.3-Q17: previously a direct `WriteJob` field), this is the one production share that can keep
/// a registered write's lifecycle entry alive across queue wait, gate wait, drive, commit/fsync, and
/// terminal construction — the submitting
/// service future is not that owner, and may be dropped while the job is still queued or draining.
/// Ownership passes to whichever Q16a frontier winner (queue-control or dequeue) takes the payload via
/// [`WriterJobClaimInner::take_payload_after_win`]: a queue-control win drops it promptly,
/// never waiting for physical dequeue; a dequeue win
/// retains it through `process_job`'s existing tail. `Held` is the sole production variant;
/// `UnregisteredHarness` exists only so the pre-existing direct-lane `WriterLane`/`phase5_gate.rs` tests,
/// which intentionally bypass `ExecutionService` and mint no real lifecycle registration, keep compiling
/// unchanged. In a production build this enum has exactly one variant, so every real `WriterJobPayload`
/// necessarily holds a genuine `WorkRegistration` — there is no production `Option::None` state; the
/// by-value `WriteJob` channel SHELL itself, however, may already be empty by the time a later actor
/// observes it (a queue-control win already took its payload — see [`WriteJob::try_into_dequeued`]).
enum WriteRegistration {
    // The held share is never destructured/read — it is carried purely for its RAII `Drop` (removing
    // the lifecycle registry entry when the final share drops), exactly like the codebase's other
    // Drop-only shares (e.g. `WriterLane::writer_loop`'s `_guard`). `#[allow(dead_code)]` on the field
    // documents that this is intentional, not an unused-value oversight.
    Held(#[allow(dead_code)] WorkRegistration),
    #[cfg(test)]
    UnregisteredHarness,
}

impl WriteRegistration {
    fn retire_query(&self) {
        match self {
            WriteRegistration::Held(registration) => registration.retire_query(),
            #[cfg(test)]
            WriteRegistration::UnregisteredHarness => {}
        }
    }

    fn claim_terminal(&self, outcome: QueryTerminalOutcome) -> Option<QueryTerminalClaimResult> {
        match self {
            WriteRegistration::Held(registration) => registration.claim_query_terminal(outcome),
            #[cfg(test)]
            WriteRegistration::UnregisteredHarness => None,
        }
    }

    fn query_registration(&self) -> Option<QueryRegistration> {
        match self {
            WriteRegistration::Held(registration) => registration.query_registration(),
            #[cfg(test)]
            WriteRegistration::UnregisteredHarness => None,
        }
    }
}

fn writer_terminal_outcome(candidate: &WriterTerminalCandidate) -> QueryTerminalOutcome {
    match candidate {
        Ok(_) => QueryTerminalOutcome::Clean,
        Err(error) => QueryTerminalOutcome::Error(error.code()),
    }
}

/// The one-shot capability authorizing a writer job's physical bounded-channel submission. Production
/// entries always carry a real [`WorkHandoff`]; direct lane tests deliberately use the test-only
/// sentinel because they bypass [`ExecutionService`](crate::ExecutionService) and lifecycle admission.
enum WriteSubmissionHandoff {
    Held(WorkHandoff),
    #[cfg(test)]
    UnregisteredHarness,
}

impl WriteSubmissionHandoff {
    fn begin_submission(self) -> Result<Option<SubmissionGuard>, ServerWriteError> {
        match self {
            WriteSubmissionHandoff::Held(handoff) => match handoff.begin_submission() {
                Ok(guard) => Ok(Some(guard)),
                Err(HandoffError::Sealed) => Err(ServerWriteError::AdmissionClosed),
            },
            #[cfg(test)]
            WriteSubmissionHandoff::UnregisteredHarness => Ok(None),
        }
    }
}

/// A statement's parameters as it comes with them, and the room they already hold under the memory
/// ceiling.
pub(crate) struct Parameters {
    params: HashMap<String, Value>,
    room: Option<Reservation>,
}

impl Parameters {
    /// `room` is what decoding `params` was given. All of it goes back but what they hold and the
    /// `beside` bytes that wait with them.
    pub(crate) fn decoded(
        params: HashMap<String, Value>,
        mut room: Reservation,
        beside: usize,
    ) -> Self {
        let held = param_bytes(&params).saturating_add(beside);
        room.shrink(room.bytes().saturating_sub(held));
        Parameters {
            params,
            room: Some(room),
        }
    }
}

impl From<HashMap<String, Value>> for Parameters {
    fn from(params: HashMap<String, Value>) -> Self {
        Parameters { params, room: None }
    }
}

/// A waiting or running statement's parameters, counted against the memory ceiling for as long as
/// they are held.
pub(crate) struct ChargedParams {
    params: HashMap<String, Value>,
    charge: Option<Reservation>,
}

impl ChargedParams {
    pub(crate) fn new(
        governor: &MemoryGovernor,
        params: impl Into<Parameters>,
    ) -> Result<Self, ResourceLimit> {
        let Parameters { params, room } = params.into();
        let bytes = param_bytes(&params);
        // What already holds room for them is taken over, so that they are never counted twice.
        let charge = match room {
            Some(mut room) => {
                room.try_grow(bytes.saturating_sub(room.bytes()))?;
                room
            }
            None => governor.try_reserve(MemoryOwner::Query, bytes)?,
        };
        Ok(Self {
            params,
            charge: Some(charge),
        })
    }

    /// Drop the parameters and their charge before the owner itself goes.
    pub(crate) fn release(&mut self) {
        self.params = HashMap::new();
        self.charge = None;
    }
}

impl std::ops::Deref for ChargedParams {
    type Target = HashMap<String, Value>;

    fn deref(&self) -> &Self::Target {
        &self.params
    }
}

/// One accepted write-lane job's queued payload (Phase 5 Slice 20.3-Q17): every field the existing
/// process pipeline needs, carried by value inside the shared [`WriterJobClaim`] so either Q16a
/// frontier winner ([`WriterJobTransition::QueueControl`] or [`WriterJobTransition::Dequeue`]) can move
/// it out exactly once. `kind` selects the pipeline ([`WriterJobKind`]); every other field is shared by
/// both kinds. Registration remains physically last (D9/F-R2 fallback field-drop ordering).
struct WriterJobPayload {
    /// Which pipeline the writer thread runs this job through (Phase 5 Slice 14c).
    kind: WriterJobKind,
    src: String,
    parsed: ParsedStatement,
    params: ChargedParams,
    /// The per-request cancellation token (shared with the submitter's cancel-on-drop guard and the
    /// queue-control cancellation callback).
    cancel: CancellationToken,
    /// The per-request deadline, if any (transport supplies it in later slices; `None` for now).
    deadline: Option<Deadline>,
    /// The owned correlation id (Phase 5 Slice 16a), carried onto the dedicated writer thread so the
    /// query-log event (and any sanitized panic event) it emits carries the request's raw
    /// `request_id`. `None` when no id was supplied (the direct single-lane entry point); borrowed at
    /// the leaf.
    request_id: Option<Arc<str>>,
    /// The single terminal outcome channel. Never-blocking (a dropped receiver is ignored — ADR-037
    /// case 3): a definitive internal outcome is reached regardless of whether the submitter is still
    /// awaiting it.
    respond: oneshot::Sender<WriterTerminalCandidate>,
    /// The Writer's lifecycle registration (Phase 5 Slice 20.2 S3f1): moved in at construction and held
    /// until whichever Q16a frontier winner releases it. On a queue-control win, the cancellation
    /// callback drops this promptly, without waiting for physical dequeue. On a dequeue win,
    /// `process_job` still drops it only at its definitive normal terminal boundary — after terminal
    /// publication and the existing outcome-tracing tail.
    /// This is a DURATION guarantee only: neither path claims ordering against the write
    /// transaction/gate/commit resources on an unwind (that unified ordering is 20.3/F-R2's, Q20).
    unpublished: Unpublished,
    /// Raised by storage when the engine's commit of this job begins. The submitter holds a clone.
    commit_mark: CommitMark,
    registration: WriteRegistration,
}

/// The per-job claim state (Phase 5 Slice 20.3-Q17): at most one movable payload plus
/// at most one retained cancellation subscription. `payload: None` means a Q16a frontier winner
/// (queue-control or dequeue) has already taken it — there is no third state, and this mutex never
/// itself decides which winner may take it; only a consumed Q16a win token may.
struct WriterJobClaimState {
    payload: Option<WriterJobPayload>,
    cancel_subscription: Option<CancelSubscription>,
}

/// The shared allocation behind every [`WriterJobClaim`]/[`WriterQueueControlArm`] (Phase 5 Slice
/// 20.3-Q17): the one Q16a arbiter identity for this job plus the one payload/subscription mutex. The
/// mutex protects ownership movement/subscription installation ONLY — no phase, CAS, flag, or retry
/// lives here; [`WriterJobArbitration`] remains the sole frontier authority.
struct WriterJobClaimInner {
    arbitration: WriterJobArbitration,
    state: Mutex<WriterJobClaimState>,
}

impl WriterJobClaimInner {
    /// The one token-consuming payload-take seam every Q16a frontier winner uses:
    /// consumes the non-cloneable `win` by value, moves the payload/subscription out under the claim
    /// mutex, releases the mutex, THEN validates both the winning transition and the payload's presence
    /// — so an impossible-invariant panic here can never poison the claim mutex. `win` is otherwise
    /// unused (its mere consumption is the authority proof that a real Q16a CAS actually won); the
    /// explicit transition check below additionally confirms this call site's own expectation of WHICH
    /// edge won, catching any future miswiring between a `try_win_queue_control`/`try_win_dequeue` call
    /// and its handler.
    fn take_payload_after_win(
        &self,
        win: WriterJobTransitionWin,
        expected: WriterJobTransition,
    ) -> (
        WriterJobPayload,
        Option<CancelSubscription>,
        WriterJobTransitionWin,
    ) {
        let (payload, subscription) = {
            let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            (state.payload.take(), state.cancel_subscription.take())
        };
        assert_eq!(
            win.transition(),
            expected,
            "WriterJobClaimInner invariant (Q17 plan §4.4/§4.5): the consumed win token's transition \
             must match this call site's own expected Q16a edge"
        );
        let payload = payload.unwrap_or_else(|| {
            unreachable!(
                "WriterJobClaimState invariant (Q17 plan §3): a Q16a frontier win must observe \
                 payload: Some exactly once"
            )
        });
        (payload, subscription, win)
    }
}

/// The strong, by-value channel shell (Phase 5 Slice 20.3-Q17): [`WriteJob`] is now exactly
/// one non-cloneable-from-outside claim handle, so a later physical dequeue can always safely observe a
/// queue-control win and no-op without the channel element itself changing shape.
struct WriterJobClaim(Arc<WriterJobClaimInner>);

/// A submitter-local, dormant capability to arm the real queue-control cancellation callback.
/// Exposes no CAS method and is not itself an armed
/// callback: [`WriterQueueControlArm::arm_after_enqueue`] is the only way to activate it, and only after
/// the caller's own `try_send` has already returned `Ok(())`. Captures nothing beyond a `Weak` handle
/// once armed, so it can never create a strong callback/claim cycle.
struct WriterQueueControlArm(Weak<WriterJobClaimInner>);

impl WriterJobClaim {
    /// Build a fresh claim for `payload` and its matching dormant arm. Caller-local only until a
    /// real `try_send` succeeds: this constructor exposes no strong claim to any other actor, and the
    /// returned [`WriterQueueControlArm`] is inert until [`WriterQueueControlArm::arm_after_enqueue`] is
    /// called on it after that success.
    fn new_job(payload: WriterJobPayload) -> (WriteJob, WriterQueueControlArm) {
        let arbitration = WriterJobArbitration::new(payload.kind);
        let inner = Arc::new(WriterJobClaimInner {
            arbitration,
            state: Mutex::new(WriterJobClaimState {
                payload: Some(payload),
                cancel_subscription: None,
            }),
        });
        let arm = WriterQueueControlArm(Arc::downgrade(&inner));
        (WriteJob(WriterJobClaim(inner)), arm)
    }
}

impl WriterQueueControlArm {
    /// Consume this dormant arm and register the real queue-control cancellation callback on `token`.
    /// Must be called only after the matching `try_send` has already returned `Ok(())` — Q16a's
    /// own post-enqueue exposure rule. The registered closure captures only a `Weak` — no sender,
    /// registration, payload field, database, or strong claim — so it cannot create a callback/claim
    /// cycle, and a normally completed job can always reclaim the whole claim even if the token itself
    /// outlives it.
    ///
    /// `register` is called UNCONDITIONALLY, cloning the `Weak` for the callback before ever attempting
    /// to upgrade it: even if a very fast writer has already fully dequeued, processed, and released an
    /// already-cancelled job's claim (its last strong `Arc` gone) before this call runs, `register`'s
    /// own documented contract must still be exercised deterministically for every accepted job — not
    /// only when this call happens to race ahead of the writer. `attempt_queue_control_cancel`'s own
    /// `Weak::upgrade` already safely no-ops if the claim is gone by the time the callback actually
    /// fires, so calling `register` unconditionally cannot double-release or resurrect anything.
    ///
    /// `CancellationToken::register` invokes an already-cancelled token's callback immediately and
    /// synchronously, before returning, so this call may itself run the queue-control attempt inline on
    /// the calling thread (Q17's scoped "already cancelled at registration" case:
    /// only a token cancelled strictly after the service's earlier pre-resource checkpoint and no later
    /// than this call).
    fn arm_after_enqueue(self, token: &CancellationToken) {
        let callback_claim = self.0.clone();
        let subscription = token.register(move || {
            attempt_queue_control_cancel(&callback_claim);
        });
        // Only now attempt to upgrade this arm's own `Weak`, purely to decide whether to install the
        // returned subscription into a still-live claim.
        let Some(inner) = self.0.upgrade() else {
            // The claim is already fully gone (a winner already took and fully released the payload,
            // possibly via this very `register` call's own immediate-fire invocation above). There is
            // no state to install into; drop the subscription here — its own destructor takes only the
            // token's registry lock, never a claim mutex that no longer exists.
            drop(subscription);
            return;
        };
        // Install under the claim mutex only if the payload is still present; otherwise a winner (very
        // possibly this same immediate-fire callback) already took it, and the returned subscription —
        // inert if it fired immediately, or already-superfluous otherwise — is dropped outside the lock
        // below instead of being retained in an already-empty claim. `Option::replace` (never a plain
        // assignment) so any unexpectedly-already-present subscription is displaced out, not dropped in
        // place: a plain `=` would run that displaced handle's destructor — which takes the token
        // registry lock — WHILE this claim mutex is still held, violating the absolute lock-order
        // contract even though normal single-call usage never actually populates one.
        let (stale, displaced) = {
            let mut state = inner.state.lock().unwrap_or_else(PoisonError::into_inner);
            if state.payload.is_some() {
                (None, state.cancel_subscription.replace(subscription))
            } else {
                (Some(subscription), None)
            }
        };
        drop(stale);
        drop(displaced);
    }
}

/// Enqueue one correlated `grax_server::write_outcome` event for a completed writer terminal,
/// combining the definitive Q16b terminal with response delivery metadata (Q22). Used in both
/// queue-control and dequeued tails before owner drop. Preserves the existing event schema:
/// target `grax_server::write_outcome`, fields request_id/status/code/delivered, no transition
/// or source text. Delivery is metadata only — ReceiverDropped changes only delivered to false;
/// status and code retain the terminal's exact truth.
fn enqueue_definitive_write_outcome(
    request_id: Option<&str>,
    terminal: WriterDefinitiveTerminal,
    delivery: WriterResponseDelivery,
) {
    let delivered = delivery == WriterResponseDelivery::Delivered;
    write_outcome_event(request_id, terminal.status, delivered);
}

fn write_outcome_event(request_id: Option<&str>, status: WriterDefinitiveStatus, delivered: bool) {
    let (status, code) = match status {
        WriterDefinitiveStatus::Committed => ("committed", None),
        WriterDefinitiveStatus::Failed(code) => ("failed", Some(code)),
        WriterDefinitiveStatus::Unknown => ("unknown", Some(ErrorCode::OutcomeUnknown)),
    };
    tracing::info!(
        target: "grax_server::write_outcome",
        request_id = request_id.unwrap_or(""),
        status,
        code = ?code,
        delivered,
    );
}

/// The real queue-control cancellation callback body (Phase 5 Slice 20.3-Q17): synchronous,
/// bounded, and panic-isolated by `CancellationToken::register`'s own contract (it must contain no
/// intentional panic on its ordinary path). Captures only a `Weak` — no sender, registration, payload
/// field, database, or runtime handle — and performs exactly one Q16a attempt, one short claim-mutex
/// acquisition, at most one nonblocking oneshot send, one definitive outcome event (Q22), and
/// ordinary RAII drops. No async/await, storage I/O, gate acquisition, transaction/query work,
/// condvar wait, logging-controller join/producer, or thread/task spawn occurs here.
fn attempt_queue_control_cancel(claim: &Weak<WriterJobClaimInner>) {
    let Some(inner) = claim.upgrade() else {
        return; // the whole claim is already gone: fully resolved and dropped by its real winner.
    };
    // Build the complete candidate BEFORE the Q16a attempt (Q16a's own pre-CAS candidate
    // rule), preserving cancel-first precedence regardless of which side wins.
    let candidate: WriterTerminalCandidate = Err(ServerWriteError::Cancelled);
    match inner.arbitration.try_win_queue_control() {
        WriterJobArbitrationAttempt::Won(win) => {
            let (payload, subscription, win) =
                inner.take_payload_after_win(win, WriterJobTransition::QueueControl);
            // Drop the subscription outside the claim mutex: its own destructor takes the
            // token's registry lock, which must never nest inside this claim's mutex.
            drop(subscription);
            #[cfg(test)]
            payload
                .unpublished
                .record
                .hold(|hooks| hooks.queue_control.clone());
            // Build the Q16b-owning aggregate (Q20) and seal the one real terminal — no direct send.
            let mut owner = WriterUnwindOwner::from_queue_control(WriterJobClaim(inner), payload);
            owner.seal_terminal(win, candidate, WriterJobTransition::QueueControl);
            owner.registration.retire_query();
            let publication = owner.publish_terminal();
            enqueue_definitive_write_outcome(
                owner.request_id(),
                publication.terminal,
                publication.delivery,
            );
            drop(owner); // claim/payload fields then registration last (Q22: before drop)
        }
        WriterJobArbitrationAttempt::Lost { .. } => {
            // The writer already won `Dequeued`: touch nothing — no lock, no send, no registration
            // release, no retry, no other edge.
            drop(candidate);
        }
        WriterJobArbitrationAttempt::NotApplicable { .. } => unreachable!(
            "try_win_queue_control is legal for both WriterJobKind variants and never returns \
             NotApplicable"
        ),
    }
}

/// One writer job whose physical dequeue has legitimately won Q16a's `Queued -> Dequeued` edge (Phase 5
/// Slice 20.3-Q17): the SAME claim/arbiter identity survives into `process_job` so Q18/Q19/Q20 reuse it
/// rather than reconstructing a second object.
struct DequeuedWriteJob {
    claim: WriterJobClaim,
    payload: WriterJobPayload,
}

/// One accepted write-lane job, carried by value through the bounded FIFO queue onto the dedicated
/// writer thread (Phase 5 Slice 20.3-Q17: now exactly one strong [`WriterJobClaim`], so a real
/// cancellation callback and the writer's own real dequeue can race through the SAME Q16a object for
/// this one shared payload — see [`WriterJobClaim::new_job`]/[`WriteJob::try_into_dequeued`]).
struct WriteJob(WriterJobClaim);

impl WriteJob {
    /// This job's kind, readable without attempting any Q16a arbitration transition — safe to call on
    /// a still-`Queued` job to decide whether it is worth dequeuing at all, before committing to the
    /// one-way dequeue win (`WriterJobArbitration::kind`'s own doc explains why this is sound: `kind`
    /// lives outside the claim mutex the payload-take machinery guards). Used by
    /// `drain_coalescible_batch` to skip dequeuing a non-coalescible (`Dispatch`) job it only wants to
    /// peek at.
    fn kind(&self) -> WriterJobKind {
        self.0 .0.arbitration.kind()
    }

    /// This job's commit mark, for the submitter to read once the writer is gone.
    fn commit_mark(&self) -> CommitMark {
        let claim = &self.0 .0;
        let state = claim.state.lock().unwrap_or_else(PoisonError::into_inner);
        state
            .payload
            .as_ref()
            .map(|payload| payload.commit_mark.clone())
            .unwrap_or_default()
    }

    /// The lane did not accept this job, so no outcome is owed for it.
    fn disarm_unaccepted(&self) {
        let claim = &self.0 .0;
        let mut state = claim.state.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(payload) = state.payload.as_mut() {
            payload.unpublished.armed = false;
        }
    }

    /// The writer thread's own real Q16a LOGICAL dequeue attempt: must be called before
    /// `ActiveWriteGuard`, hooks, or any queue-wait/pipeline work for this job. Note this is the
    /// LOGICAL dequeue (the Q16a phase transition) — a job's PHYSICAL removal from the channel (a
    /// `recv`/`try_recv` returning it) may have happened earlier, in a prior iteration's opportunistic
    /// drain (`drain_coalescible_batch`); `WriteJob::kind` reads the immutable `kind` field without
    /// attempting this transition, so a job can be physically held for a time while still `Queued`.
    /// Returns `Some(DequeuedWriteJob)` only on a genuine dequeue win; `None` means queue control
    /// already won and this shell is a storage-free no-op — the caller must not increment the active
    /// count, fire a hook, inspect cancellation/deadline, send a response, log, drop the registration,
    /// or touch the database/gate/drive in that case.
    fn try_into_dequeued(self) -> Option<DequeuedWriteJob> {
        let WriteJob(claim) = self;
        let inner = Arc::clone(&claim.0);
        match inner.arbitration.try_win_dequeue() {
            WriterJobArbitrationAttempt::Won(win) => {
                let (payload, subscription, win) =
                    inner.take_payload_after_win(win, WriterJobTransition::Dequeue);
                // Phase-only token: the `Dequeue` edge has no Q16b terminal capability; drop it.
                let _ = win;
                // Retire any retained subscription BEFORE `process_job` runs, outside the claim mutex
                // so a normally-dequeued job does not carry a dangling queue-stage callback through
                // gate/drive/commit.
                drop(subscription);
                Some(DequeuedWriteJob { claim, payload })
            }
            WriterJobArbitrationAttempt::Lost { observed } => {
                // One receiver calls dequeue exactly once per physical shell. Any loss other than the
                // real queue-control winner is a wiring invariant violation, not a case to retry or
                // process without authority.
                assert_eq!(
                    observed,
                    WriterJobPhase::QueueControlWon,
                    "writer_loop invariant (Q17 plan §4.5): a dequeue loss for a physically received \
                     shell must observe QueueControlWon exactly once per job"
                );
                None
            }
            WriterJobArbitrationAttempt::NotApplicable { .. } => unreachable!(
                "try_win_dequeue is legal for both WriterJobKind variants and never returns \
                 NotApplicable"
            ),
        }
    }
}

/// A typed, sanitized signal that the dedicated `grax-writer` OS thread exited by panic rather than a
/// normal loop return (Phase 5 Slice 20.2 S3p). Crate-private — `writer.rs` owns this domain-specific
/// error, and `service.rs`'s D7 slot-7 adapter converts its [`Display`](fmt::Display) text into
/// [`crate::lifecycle::ShutdownActionError`], mirroring slot 5's `writer.rs`→lifecycle boundary (`writer.rs`
/// never learns about the shutdown coordinator). This unit value carries no payload at all: the real
/// `Box<dyn Any + Send>` panic payload from [`JoinHandle::join`] is discarded completely — never
/// formatted, downcast, or logged (ADR-038's sanitized-panic-reporting discipline, matching the per-job
/// panic path above).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct WriterJoinError;

impl fmt::Display for WriterJoinError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "writer thread panicked")
    }
}

impl std::error::Error for WriterJoinError {}

/// The single dedicated blocking writer lane (Phase 5 Slice 11b). **Crate-private** and owned by
/// [`ExecutionService`](crate::ExecutionService). A cheap [`Clone`] over one shared [`WriterLaneInner`]
/// (Phase 5 Slice 20.2 S3p): every lane operation already takes `&self`, so the service can hand a
/// dedicated clone to its D7 slot-7 shutdown action while keeping the original for its own `writer`
/// field — there is no late-bound/empty construction state, only shared identity over the one real
/// inner. The unique OS thread join token lives inside that shared inner, guarded so a clone can
/// explicitly [`WriterLane::close`] it.
#[derive(Clone)]
pub(crate) struct WriterLane {
    inner: Arc<WriterLaneInner>,
}

/// The shared state behind every [`WriterLane`] clone (Phase 5 Slice 20.2 S3p). The dedicated writer OS
/// thread itself never holds or references this type — only a SEPARATE `Arc<AtomicUsize>` clone of
/// `active` is moved into [`writer_loop`] (see [`WriterLane::build`]) — so last-inner [`Drop`] can never
/// run ON the writer thread and attempt to join itself (that would deadlock a thread joining its own
/// handle).
struct WriterLaneInner {
    /// The producer side of the bounded FIFO submission queue, `Mutex`-guarded so [`WriterLaneInner::close`]
    /// can `take()` it exactly once under lock and so [`WriterLane::submit_and_await`] can detect a
    /// lane that `close()` already closed instead of assuming the sender is always present. The lock is
    /// held ONLY around the non-blocking `try_send`/`take` — never across a blocking operation, and the
    /// sender is never cloned out (an escaped temporary sender would delay receiver disconnection past
    /// `close()`).
    tx: Mutex<Option<SyncSender<WriteJob>>>,
    /// The unique join token plus its cached terminal result (Phase 5 Slice 20.2 S3p). Locked for the
    /// ENTIRE `JoinHandle::join()` call in [`WriterLaneInner::close`], so a concurrent/repeated closer
    /// either performs the one real join or blocks until it completes and returns the cached result —
    /// never a second join, and never an early return before the first join has completed.
    join: Mutex<WriterJoinState>,
    /// The live count of writes currently in flight (0 or 1): incremented the instant a job is dequeued
    /// and decremented when its terminal is constructed, spanning the whole per-job pipeline (dequeue →
    /// queue-wait check → gate wait → drive → commit → terminal). Maintained by the RAII
    /// [`ActiveWriteGuard`] on the writer thread; remains a valid plain atomic load after `close()`/join.
    active: Arc<AtomicUsize>,
    record: Arc<WriteRecord>,
    /// The database's memory governor, for the parameters of queued writes.
    governor: MemoryGovernor,
    /// Test-only caller-thread hold immediately before lifecycle handoff activation.
    #[cfg(test)]
    pre_submission_hold: Option<Arc<Latch>>,
    /// Test-only observation of real `SyncSender::try_send` invocations.
    #[cfg(test)]
    try_send_invocations: Option<Arc<AtomicUsize>>,
    /// Test-only one-shot panic between marking the query and offering its job.
    #[cfg(test)]
    panic_before_send: Arc<std::sync::atomic::AtomicBool>,
}

/// The one-time join outcome state machine guarded by [`WriterLaneInner::join`] (Phase 5 Slice 20.2
/// S3p). Constructor invariant: `handle: Some`, `result: None`. After the first
/// [`WriterLaneInner::close`] call completes: `handle: None`, `result: Some(_)` — permanently, since a
/// [`JoinHandle`] cannot be joined twice and the retained result answers every later caller.
struct WriterJoinState {
    handle: Option<JoinHandle<()>>,
    result: Option<Result<(), WriterJoinError>>,
}

impl WriterLane {
    /// Build the writer lane over `db` from `config`: allocate the bounded FIFO submission queue
    /// (`sync_channel(max_write_queue_depth)`) and spawn the single dedicated `grax-writer` thread,
    /// moving in the `db` clone, a share of the serving `guard` (so the claim outlives an in-flight
    /// commit), the queue's receiver, and the shared `active` counter. `max_write_queue_depth` was
    /// validated (non-zero, within the lane maximum) by
    /// [`ServerConfig::validate`](crate::ServerConfig::validate) before
    /// [`ExecutionService::start`](crate::ExecutionService::start) constructs this, so
    /// `sync_channel` never sees a rendezvous (zero) capacity.
    ///
    /// # Errors
    /// The fallible [`std::thread::Builder::spawn`] can fail under OS thread/resource exhaustion; the
    /// error is surfaced as a [`grax::Error::Storage`]`(`[`StorageError::Io`]`)` (an OS resource
    /// failure), so the just-won serving claim is released by the caller's `?` (RAII) rather than the
    /// lane silently having no writer.
    pub(crate) fn new(
        db: Database,
        config: &ServerConfig,
        guard: Arc<ActiveServiceGuard>,
    ) -> grax::Result<WriterLane> {
        Self::build(
            db,
            config,
            guard,
            #[cfg(test)]
            WriterHook::default(),
        )
    }

    /// [`WriterLane::new`] with an installed deterministic test hook (see [`WriterHook`]). The hook must
    /// be fully configured **before** construction, because it is cloned into the writer thread here;
    /// its `Arc`/atomic/channel state is then shared with the test's own clone.
    #[cfg(test)]
    pub(crate) fn new_with_hook(
        db: Database,
        config: &ServerConfig,
        guard: Arc<ActiveServiceGuard>,
        hook: WriterHook,
    ) -> grax::Result<WriterLane> {
        Self::build(db, config, guard, hook)
    }

    fn build(
        db: Database,
        config: &ServerConfig,
        guard: Arc<ActiveServiceGuard>,
        #[cfg(test)] hook: WriterHook,
    ) -> grax::Result<WriterLane> {
        let (tx, rx) = sync_channel::<WriteJob>(config.max_write_queue_depth);
        let active = Arc::new(AtomicUsize::new(0));
        let record = Arc::new(WriteRecord::default());
        let write_batch_cap = config.max_write_batch_size;
        #[cfg(test)]
        let pre_submission_hold = hook.pre_submission_hold.clone();
        #[cfg(test)]
        let try_send_invocations = hook.try_send_invocations.clone();
        #[cfg(test)]
        let panic_before_send = Arc::clone(&hook.panic_before_send);
        // Moved into `writer_loop` SEPARATELY from the rest of the (not-yet-constructed) shared inner —
        // the writer thread never holds an `Arc<WriterLaneInner>` (Phase 5 Slice 20.2 S3p; see the type
        // doc on `WriterLaneInner`).
        let thread_active = Arc::clone(&active);
        let governor = db.governor().clone();
        let handle = std::thread::Builder::new()
            .name("grax-writer".to_owned())
            .stack_size(grax_core::STATEMENT_THREAD_STACK_BYTES)
            .spawn(move || {
                writer_loop(
                    db,
                    guard,
                    rx,
                    thread_active,
                    write_batch_cap,
                    #[cfg(test)]
                    hook,
                );
            })
            .map_err(|e| GraxError::Storage(StorageError::Io(e.to_string())))?;
        Ok(WriterLane {
            inner: Arc::new(WriterLaneInner {
                tx: Mutex::new(Some(tx)),
                join: Mutex::new(WriterJoinState {
                    handle: Some(handle),
                    result: None,
                }),
                active,
                record,
                governor,
                #[cfg(test)]
                pre_submission_hold,
                #[cfg(test)]
                try_send_invocations,
                #[cfg(test)]
                panic_before_send,
            }),
        })
    }

    /// The number of writes currently in flight (0 or 1): the live [`ActiveWriteGuard`] count,
    /// spanning dequeue → gate wait → drive → commit → terminal construction (Decision D9). Serial by
    /// construction (one dedicated thread), so this never exceeds 1. Remains a valid plain atomic load
    /// after [`WriterLane::close`] and after the OS thread has joined.
    pub(crate) fn active_writes(&self) -> usize {
        self.inner.active.load(Ordering::Relaxed)
    }

    /// Explicitly close this lane's submission sender and join the dedicated `grax-writer` OS thread
    /// (Phase 5 Slice 20.2 S3p) — the production D7 slot-7 mechanism. Synchronous, blocking, and
    /// idempotent: dropping the sole sender lets the writer's blocking `recv` drain anything already
    /// queued before returning `Err(Disconnected)` and ending the loop (standard `mpsc` semantics — this
    /// is cleanup robustness, not a substitute for the caller's own D7-slot-4 work-drain ownership).
    /// Every call after the first returns the SAME cached result; only the very first caller performs
    /// the real [`JoinHandle::join`]. The panic payload behind a failed join is discarded entirely —
    /// never formatted, downcast, or logged (see [`WriterJoinError`]).
    pub(crate) fn close(&self) -> Result<(), WriterJoinError> {
        self.inner.close()
    }

    /// The record of the writes shutdown waits for.
    pub(crate) fn write_record(&self) -> Arc<WriteRecord> {
        Arc::clone(&self.inner.record)
    }

    /// Parse + classify a write statement BEFORE the queue (Phase 5 Slice 13a; factored again in S3f1 so
    /// the production `execute_write_registered` and the test-only `execute_write` harness share this
    /// prefix rather than duplicating it): a non-write class is [`ServerWriteError::NotAWriteStatement`];
    /// an `EXPLAIN`/`PROFILE` modifier is the distinct [`ServerWriteError::UnsupportedModifier`].
    fn parse_and_classify_write(src: &str) -> Result<ParsedStatement, ServerWriteError> {
        let parsed = parse_statement(src).map_err(ServerWriteError::Parse)?;
        if parsed.modifier.is_some() {
            return Err(ServerWriteError::UnsupportedModifier);
        }
        // The ONE canonical classifier (`ParsedStatement::class`), never a re-implementation.
        match parsed.class() {
            StatementClass::Write => Ok(parsed),
            other => Err(ServerWriteError::NotAWriteStatement { class: other }),
        }
    }

    /// The production, registered single-lane write entry (Phase 5 Slice 20.2 S3f1): parse + classify
    /// BEFORE the queue, then hand the caller-supplied [`WorkRegistration`] into the registered parsed
    /// continuation, which moves it into the queued [`WriteJob`] — the job, not this future, is the
    /// registration's owner from here on. Reached only via
    /// [`crate::ExecutionService::execute_write`].
    pub(crate) async fn execute_write_registered(
        &self,
        src: String,
        params: HashMap<String, Value>,
        cancel: CancellationToken,
        deadline: Option<Deadline>,
        registration: WorkRegistration,
        handoff: WorkHandoff,
    ) -> Result<StatementOutcome, ServerWriteError> {
        let parsed = Self::parse_and_classify_write(&src)?;
        // The direct single-lane entry point carries no transport-generated correlation id (only
        // `ExecutionService::execute_query` threads one); the query-log `request_id` is empty here.
        self.execute_write_parsed_registered(
            src,
            parsed,
            params,
            cancel,
            deadline,
            None,
            registration,
            handoff,
        )
        .await
    }

    /// Test-only direct-lane harness preserving the pre-S3f1 `execute_write` signature/behavior for
    /// callers that intentionally bypass `ExecutionService` (`phase5_gate.rs`): it mints no real
    /// lifecycle registration, carrying [`WriteRegistration::UnregisteredHarness`] into the job instead.
    #[cfg(test)]
    pub(crate) async fn execute_write(
        &self,
        src: String,
        params: HashMap<String, Value>,
        cancel: CancellationToken,
        deadline: Option<Deadline>,
    ) -> Result<StatementOutcome, ServerWriteError> {
        let parsed = Self::parse_and_classify_write(&src)?;
        self.execute_write_parsed(src, parsed, params, cancel, deadline, None)
            .await
    }

    /// The registered counterpart of the preserved [`WriterLane::execute_write_parsed`] test harness
    /// (Phase 5 Slice 20.2 S3f1): takes an ALREADY-parsed and ALREADY-classified statement plus the
    /// caller's [`WorkRegistration`], reached only via `execute_write_registered` above or
    /// [`crate::ExecutionService::execute_query_controlled`]'s Write-class, no-modifier route (which
    /// parses+classifies exactly once itself, then routes here without re-parsing).
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn execute_write_parsed_registered(
        &self,
        src: String,
        parsed: ParsedStatement,
        params: HashMap<String, Value>,
        cancel: CancellationToken,
        deadline: Option<Deadline>,
        request_id: Option<&str>,
        registration: WorkRegistration,
        handoff: WorkHandoff,
    ) -> Result<StatementOutcome, ServerWriteError> {
        self.execute_write_parsed_resolved_registered(
            src,
            parsed,
            params,
            cancel,
            deadline,
            request_id,
            registration,
            handoff,
        )
        .await
        .map(|resolved| resolved.outcome)
    }

    /// The preserved test-only harness continuation (`phase5_gate.rs`) mirroring
    /// [`WriterLane::execute_write_parsed_registered`], carrying an unregistered harness share instead
    /// of a real [`WorkRegistration`].
    #[cfg(test)]
    pub(crate) async fn execute_write_parsed(
        &self,
        src: String,
        parsed: ParsedStatement,
        params: HashMap<String, Value>,
        cancel: CancellationToken,
        deadline: Option<Deadline>,
        request_id: Option<&str>,
    ) -> Result<StatementOutcome, ServerWriteError> {
        self.execute_write_parsed_resolved(src, parsed, params, cancel, deadline, request_id)
            .await
            .map(|resolved| resolved.outcome)
    }

    /// The one private convergence point (Phase 5 Slice 20.2 S3f1) that builds the `PlainWrite`
    /// [`WriteJob`] and submits it: both the registered production seam and the test-only harness route
    /// here, differing only in the [`WriteRegistration`] they carry — never a duplicated parse/job/submit
    /// implementation.
    #[allow(clippy::too_many_arguments)]
    async fn execute_write_parsed_resolved_impl(
        &self,
        src: String,
        parsed: ParsedStatement,
        params: impl Into<Parameters>,
        cancel: CancellationToken,
        deadline: Option<Deadline>,
        request_id: Option<&str>,
        registration: WriteRegistration,
        handoff: WriteSubmissionHandoff,
    ) -> Result<ResolvedStatementOutcome, ServerWriteError> {
        let disconnect_query = registration.query_registration();
        // 2. Build the response oneshot + the job payload (parsed once, carried by value). `PlainWrite`
        //    runs the controlled `begin_write_controlled` → `drive_write_autocommit` pipeline on the
        //    writer thread. Whichever Q16a frontier winner (queue-control or dequeue) takes this payload
        //    is the Writer registration's owner from this move onward (see the field doc on
        //    `WriterJobPayload::registration`).
        let params =
            ChargedParams::new(&self.inner.governor, params).map_err(ServerWriteError::Resource)?;
        let (respond, response_rx) = oneshot::channel();
        let commit_mark = CommitMark::default();
        // Own the borrowed correlation id (Slice 16a) so it crosses onto the writer thread.
        let request_id = request_id.map(Arc::from);
        let unpublished = Unpublished::new(&self.inner.record, &commit_mark, &request_id);
        let payload = WriterJobPayload {
            kind: WriterJobKind::PlainWrite,
            src,
            parsed,
            params,
            cancel: cancel.clone(),
            deadline,
            request_id,
            respond,
            unpublished,
            commit_mark,
            registration,
        };
        let (job, arm) = WriterJobClaim::new_job(payload);
        // 3–6: shared bounded-FIFO submit + terminal await (see `submit_and_await`). On `Full`/
        // `Disconnected`, the unsent `job` (and the registration it carries) is dropped immediately here
        // because no lane work was accepted, and `arm` is never armed.
        self.submit_and_await(job, arm, response_rx, cancel, disconnect_query, handoff)
            .await
    }

    /// The production, registered parsed/resolved write continuation (Phase 5 Slice 20.2 S3f1): wraps
    /// the caller's [`WorkRegistration`] as [`WriteRegistration::Held`] and converges on
    /// [`WriterLane::execute_write_parsed_resolved_impl`].
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn execute_write_parsed_resolved_registered(
        &self,
        src: String,
        parsed: ParsedStatement,
        params: impl Into<Parameters>,
        cancel: CancellationToken,
        deadline: Option<Deadline>,
        request_id: Option<&str>,
        registration: WorkRegistration,
        handoff: WorkHandoff,
    ) -> Result<ResolvedStatementOutcome, ServerWriteError> {
        self.execute_write_parsed_resolved_impl(
            src,
            parsed,
            params,
            cancel,
            deadline,
            request_id,
            WriteRegistration::Held(registration),
            WriteSubmissionHandoff::Held(handoff),
        )
        .await
    }

    /// The preserved test-only harness (`phase5_gate.rs`) mirroring
    /// [`WriterLane::execute_write_parsed_resolved_registered`], carrying
    /// [`WriteRegistration::UnregisteredHarness`] instead of a real [`WorkRegistration`].
    #[cfg(test)]
    pub(crate) async fn execute_write_parsed_resolved(
        &self,
        src: String,
        parsed: ParsedStatement,
        params: HashMap<String, Value>,
        cancel: CancellationToken,
        deadline: Option<Deadline>,
        request_id: Option<&str>,
    ) -> Result<ResolvedStatementOutcome, ServerWriteError> {
        self.execute_write_parsed_resolved_impl(
            src,
            parsed,
            params,
            cancel,
            deadline,
            request_id,
            WriteRegistration::UnregisteredHarness,
            WriteSubmissionHandoff::UnregisteredHarness,
        )
        .await
    }

    /// Submit an ALREADY-parsed, ALREADY-classified index-DDL (or `PROFILE`-of-a-write) statement onto
    /// the SAME bounded FIFO writer lane as a plain write, as a [`WriterJobKind::Dispatch`] job (Phase 5
    /// Slice 14c). Test-only direct-lane harness (Phase 5 Slice 20.2 S3f1): carries
    /// [`WriteRegistration::UnregisteredHarness`] into the preserved
    /// [`WriterLane::execute_dispatch_parsed_resolved`] continuation. The job gets identical FIFO
    /// fairness, `max_write_queue_depth` bounds, `active_writes()` accounting, and cancel-on-drop to a
    /// plain write; only the writer-thread pipeline differs (the shared `grax_query::dispatch` engine
    /// instead of `drive_write_autocommit`).
    #[cfg(test)]
    #[allow(dead_code)]
    pub(crate) async fn execute_dispatch_parsed(
        &self,
        src: String,
        parsed: ParsedStatement,
        params: HashMap<String, Value>,
        cancel: CancellationToken,
        deadline: Option<Deadline>,
        request_id: Option<&str>,
    ) -> Result<StatementOutcome, ServerWriteError> {
        self.execute_dispatch_parsed_resolved(src, parsed, params, cancel, deadline, request_id)
            .await
            .map(|resolved| resolved.outcome)
    }

    /// The one private convergence point (Phase 5 Slice 20.2 S3f1) that builds the `Dispatch`
    /// [`WriteJob`] and submits it: both the registered production seam and the test-only harness route
    /// here, differing only in the [`WriteRegistration`] they carry — never a duplicated parse/job/submit
    /// implementation.
    #[allow(clippy::too_many_arguments)]
    async fn execute_dispatch_parsed_resolved_impl(
        &self,
        src: String,
        parsed: ParsedStatement,
        params: impl Into<Parameters>,
        cancel: CancellationToken,
        deadline: Option<Deadline>,
        request_id: Option<&str>,
        registration: WriteRegistration,
        handoff: WriteSubmissionHandoff,
    ) -> Result<ResolvedStatementOutcome, ServerWriteError> {
        let disconnect_query = registration.query_registration();
        let params =
            ChargedParams::new(&self.inner.governor, params).map_err(ServerWriteError::Resource)?;
        let (respond, response_rx) = oneshot::channel();
        let commit_mark = CommitMark::default();
        // Own the borrowed correlation id (Slice 16a) so it crosses onto the writer thread.
        let request_id = request_id.map(Arc::from);
        let unpublished = Unpublished::new(&self.inner.record, &commit_mark, &request_id);
        let payload = WriterJobPayload {
            kind: WriterJobKind::Dispatch,
            src,
            parsed,
            params,
            cancel: cancel.clone(),
            deadline,
            request_id,
            respond,
            unpublished,
            commit_mark,
            registration,
        };
        let (job, arm) = WriterJobClaim::new_job(payload);
        self.submit_and_await(job, arm, response_rx, cancel, disconnect_query, handoff)
            .await
    }

    /// The production, registered parsed/resolved dispatch continuation (Phase 5 Slice 20.2 S3f1):
    /// wraps the caller's [`WorkRegistration`] as [`WriteRegistration::Held`] and converges on
    /// [`WriterLane::execute_dispatch_parsed_resolved_impl`]. Reached only via
    /// [`crate::ExecutionService::execute_query_controlled`]'s Write-with-modifier and Ddl routes.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn execute_dispatch_parsed_resolved_registered(
        &self,
        src: String,
        parsed: ParsedStatement,
        params: impl Into<Parameters>,
        cancel: CancellationToken,
        deadline: Option<Deadline>,
        request_id: Option<&str>,
        registration: WorkRegistration,
        handoff: WorkHandoff,
    ) -> Result<ResolvedStatementOutcome, ServerWriteError> {
        self.execute_dispatch_parsed_resolved_impl(
            src,
            parsed,
            params,
            cancel,
            deadline,
            request_id,
            WriteRegistration::Held(registration),
            WriteSubmissionHandoff::Held(handoff),
        )
        .await
    }

    /// The preserved test-only harness (`phase5_gate.rs`) mirroring
    /// [`WriterLane::execute_dispatch_parsed_resolved_registered`], carrying
    /// [`WriteRegistration::UnregisteredHarness`] instead of a real [`WorkRegistration`].
    #[cfg(test)]
    pub(crate) async fn execute_dispatch_parsed_resolved(
        &self,
        src: String,
        parsed: ParsedStatement,
        params: HashMap<String, Value>,
        cancel: CancellationToken,
        deadline: Option<Deadline>,
        request_id: Option<&str>,
    ) -> Result<ResolvedStatementOutcome, ServerWriteError> {
        self.execute_dispatch_parsed_resolved_impl(
            src,
            parsed,
            params,
            cancel,
            deadline,
            request_id,
            WriteRegistration::UnregisteredHarness,
            WriteSubmissionHandoff::UnregisteredHarness,
        )
        .await
    }

    /// Steps 3–6 shared by every submission kind (Phase 5 Slice 14c): the bounded FIFO `try_send`, the
    /// cancel-on-drop arm AFTER a successful enqueue, arming the real queue-control cancellation
    /// callback (Phase 5 Slice 20.3-Q17) on that SAME token, the single-terminal await over the oneshot,
    /// and the disarm on the definitive outcome. Factored out so the plain-write and dispatch entry
    /// points cannot drift on this shared submission/await discipline; they differ only in the
    /// [`WriteJob`]/[`WriterQueueControlArm`] pair they build. `cancel` is the same token already cloned
    /// into the job's payload (the caller keeps a clone for the guard).
    async fn submit_and_await(
        &self,
        job: WriteJob,
        arm: WriterQueueControlArm,
        response_rx: oneshot::Receiver<Result<ResolvedStatementOutcome, ServerWriteError>>,
        cancel: CancellationToken,
        disconnect_query: Option<QueryRegistration>,
        handoff: WriteSubmissionHandoff,
    ) -> Result<ResolvedStatementOutcome, ServerWriteError> {
        #[cfg(test)]
        if let Some(hold) = &self.inner.pre_submission_hold {
            hold.enter();
        }

        let submission_guard = match handoff.begin_submission() {
            Ok(guard) => guard,
            Err(error) => {
                job.disarm_unaccepted();
                return Err(error);
            }
        };

        let commit_mark = job.commit_mark();

        // Marked before the job can start, so an unwind from here on leaves the handle counted as a
        // write's. This is the only way into the writer queue.
        if let Some(query) = &disconnect_query {
            query.mark_may_have_written();
        }
        #[cfg(test)]
        assert!(
            !self.inner.panic_before_send.swap(false, Ordering::SeqCst),
            "injected panic before the submission"
        );

        // 3. Bounded FIFO submission (Decision D2). Lock `tx` ONLY around the non-blocking `try_send`
        //    (Phase 5 Slice 20.2 S3p — never clone the sender out, never hold the lock longer than this
        //    call, since `try_send` never waits for capacity). If `close()` has already taken the
        //    sender, this is the same disconnected-lane classification a real `Disconnected` gives —
        //    replacing the old `.expect()` that assumed the sender was always present.
        let send_result = {
            let tx_guard = self.inner.tx.lock().unwrap_or_else(PoisonError::into_inner);
            match tx_guard.as_ref() {
                Some(tx) => {
                    #[cfg(test)]
                    if let Some(invocations) = &self.inner.try_send_invocations {
                        invocations.fetch_add(1, Ordering::SeqCst);
                    }
                    tx.try_send(job).map_err(|refused| match refused {
                        TrySendError::Full(job) => (job, ServerWriteError::WriteQueueFull),
                        TrySendError::Disconnected(job) => (job, ServerWriteError::Internal),
                    })
                }
                None => Err((job, ServerWriteError::Internal)),
            }
        };
        drop(submission_guard);
        if let Err((job, error)) = send_result {
            if let Some(query) = &disconnect_query {
                query.mark_job_refused();
            }
            job.disarm_unaccepted();
            return Err(error);
        }
        // `arm` is intentionally still dormant/unarmed on every path above (Q16a, Q02 handoff
        // sealing): no queue-control callback may exist before a real `try_send` has actually returned
        // `Ok(())`, and on `Full`/`Disconnected`/a closed lane it is simply dropped here — a harmless
        // no-op, since it holds only a `Weak`.

        // 4. Arm disconnect-on-drop AFTER a successful enqueue: a dropped submission future claims
        //    Disconnect before cancelling the queued/in-drive job's token.
        let mut guard = CancelOnDrop::new(cancel, disconnect_query);

        // Register the real queue-control cancellation callback on the SAME token this guard now owns,
        // synchronously and with no intervening `.await`/yield since step 4 (Phase 5 Slice 20.3-Q17):
        // a token cancelled strictly after the service's earlier pre-resource checkpoint and
        // no later than this call fires `register`'s own immediate-fire branch inline, right here.
        arm.arm_after_enqueue(guard.token());

        // 5. Await the single terminal. A dropped responder means the writer stopped without a
        //    result for this job.
        let result = match response_rx.await {
            Ok(terminal) => terminal,
            Err(_) => Err(stopped(&commit_mark, ServerWriteError::Internal)),
        };

        // 6. Disarm on the definitive terminal (the job reached a definitive internal outcome; do not
        //    cancel a job that already finished).
        guard.disarm();
        result
    }
}

impl WriterLaneInner {
    /// The single close/join implementation (Phase 5 Slice 20.2 S3p), delegated to by both
    /// [`WriterLane::close`] and last-inner `Drop` (below). Lock discipline (specifically verified
    /// deadlock-free across two review rounds — follow exactly):
    ///
    /// 1. lock `tx`, recover poison via the crate's established `PoisonError::into_inner` convention,
    ///    `take()` the sender, RELEASE that lock, then drop the taken sender — so the writer thread's
    ///    blocking `recv` returns `Err(Disconnected)` and its loop ends, without this call holding `tx`
    ///    during the (unbounded) join below;
    /// 2. lock `join` and hold that SAME guard for the ENTIRE `JoinHandle::join()` call, so a
    ///    concurrent/repeated closer either performs the one real join or blocks until it completes and
    ///    then returns the retained terminal result — never a second join;
    /// 3. if a result is already cached, return its copy without touching the handle;
    /// 4. otherwise take the sole handle, join it, map `Ok(())` to `Ok(())` and any panic payload —
    ///    disposed via [`dispose_join_panic_payload`] (never formatted, downcast, or logged, and safe
    ///    even if the payload's own destructor panics) — to `Err(WriterJoinError)`, cache the result,
    ///    and return it. The cache write always happens, even on a double-panicking payload: disposal
    ///    completes (containing any second unwind) strictly before `join_state.result` is assigned, so
    ///    this function can never return or unwind past this point while still holding `join` with the
    ///    result unset.
    ///
    /// There is no worker-to-closer lock cycle: `submit_and_await` only ever takes the `tx` mutex around
    /// a non-blocking `try_send`, and the writer thread itself uses only the channel receiver and the
    /// separate `active` counter — it never touches `tx` or `join`.
    fn close(&self) -> Result<(), WriterJoinError> {
        // 1. Drop the sole sender FIRST, outside the join-state lock.
        let sender = self
            .tx
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        drop(sender);

        // 2. Hold the join-state guard across the ENTIRE join.
        let mut join_state = self.join.lock().unwrap_or_else(PoisonError::into_inner);
        // 3. A cached terminal result short-circuits: no second join.
        if let Some(result) = join_state.result {
            return result;
        }
        // 4. The constructor invariant guarantees `handle: Some` here on the first call — only this
        //    function ever takes it, and it always caches a result in the same critical section.
        let handle = join_state
            .handle
            .take()
            .expect("WriterJoinState invariant: handle is Some until the first close() completes");
        let result = match handle.join() {
            Ok(()) => Ok(()),
            // The raw `Box<dyn Any + Send>` panic payload is discarded completely here — never
            // formatted, downcast, or logged (ADR-038). It is disposed via `dispose_join_panic_payload`
            // BEFORE `join_state.result` is assigned below: an ordinary payload drops cleanly there, but
            // `panic_any` allows an adversarial payload whose OWN `Drop` impl also panics, and dropping
            // that implicitly at the end of this match arm (as a bare `Err(_payload) => ...`) would
            // unwind out of `close()` while still holding the `join` mutex, with `join_state.result`
            // never set — poisoning the mutex in a state that violates the `handle: None, result: Some(_)`
            // invariant relied on above. `dispose_join_panic_payload` contains that second unwind so this
            // arm always finishes normally.
            Err(payload) => {
                dispose_join_panic_payload(payload);
                Err(WriterJoinError)
            }
        };
        join_state.result = Some(result);
        result
    }
}

/// Dispose of a `JoinHandle::join` panic payload in a second, nested isolation boundary (mirrors
/// `lifecycle::dispose_payload`): an ordinary payload is freed here, and only a payload whose own
/// destructor *also* panics is finally leaked, so a double-panicking payload can never unwind out of
/// [`WriterLaneInner::close`] while it still holds the `join` mutex. The payload is never formatted,
/// downcast, or logged (ADR-038) — this function's only job is to safely drop it.
fn dispose_join_panic_payload(payload: Box<dyn Any + Send>) {
    if let Err(doomed) = catch_unwind(AssertUnwindSafe(move || drop(payload))) {
        std::mem::forget(doomed);
    }
}

impl Drop for WriterLaneInner {
    fn drop(&mut self) {
        // Last-inner safety net only (Phase 5 Slice 20.2 S3p): unreached-shutdown cleanup for paths that
        // never call `WriterLane::close()` explicitly (the direct-lane `phase5_gate.rs` tests and the
        // injected-coordinator service test path). Runs ONLY when the final `Arc<WriterLaneInner>` clone
        // drops — not whenever any individual `WriterLane` handle is dropped — and deliberately discards
        // the result: it cannot be reported from a destructor, and this is best-effort cleanup only.
        // Production shutdown correctness, ordering, and failure reporting use explicit `close()` at D7
        // slot 7 (Decision D6) — never destructor order. Because the writer thread holds no
        // `Arc<WriterLaneInner>` (only a separate `Arc<AtomicUsize>` clone of `active`), this destructor
        // can never run ON the writer thread and attempt to join itself.
        let _ = self.close();
    }
}

/// The dedicated writer thread's body: hold the serving-claim share for the whole thread life (so the
/// claim outlives an in-flight commit even if the owning service is dropped mid-commit), then drain the
/// bounded FIFO queue with a blocking `recv` and process each job serially. The loop ends when the sole
/// sender is dropped (explicit [`WriterLane::close`], or the last-inner `Drop` safety net), at which
/// point the held claim share is released. This function NEVER takes an `Arc<WriterLaneInner>` — only
/// the separate `active` counter `Arc` — so a real join of this thread's `JoinHandle` can always safely
/// run from another thread (Phase 5 Slice 20.2 S3p).
///
/// `write_batch_cap` (write coalescing): the
/// `ServerConfig::max_write_batch_size` this lane was built with, validated non-zero. `1` reproduces
/// Story 1's own provable no-op (the drain loop's own condition, `jobs.len() < cap`, is false before
/// its body ever runs, so `try_recv` is never even called) — used only by tests that need to pin the
/// pre-coalescing behavior deliberately; the real shipped default is `ServerConfig::default()`'s `32`.
fn writer_loop(
    db: Database,
    guard: Arc<ActiveServiceGuard>,
    rx: Receiver<WriteJob>,
    active: Arc<AtomicUsize>,
    write_batch_cap: usize,
    #[cfg(test)] mut hook: WriterHook,
) {
    // Held for the whole thread life; dropped only when the loop ends (after the last job).
    let _guard = guard;
    // 22a-s9: attribute every job this dedicated thread ever processes to the session active when the
    // owning `WriterLane` was constructed. Entered ONCE (unlike the read executor's per-call `enter()`
    // in `run_server_read`/etc.) because this thread is not pooled/reused across lanes — it lives for
    // exactly one lane's lifetime, so one entry for the whole loop is correct and sufficient.
    #[cfg(test)]
    let _capture_enter = hook.capture_token.as_ref().map(|t| t.enter());
    #[cfg(test)]
    let _muted = hook
        .mute_events
        .then(|| tracing::subscriber::set_default(tracing::subscriber::NoSubscriber::default()));
    // A one-slot lookahead, carried across loop iterations: `drain_coalescible_batch` may peek (via
    // `WriteJob::kind`) a job that turns out non-coalescible — typically `Dispatch` interleaved with
    // `PlainWrite`s — WITHOUT dequeuing it (Q16a's dequeue win is one-way and irreversible, so a job
    // must never be dequeued speculatively only to discover afterward it can't be used here). `primed`
    // carries that still-`Queued`, not-yet-dequeued `WriteJob` to the next iteration, which dequeues it
    // exactly as any freshly-received job would be. Always `None` while `WRITE_BATCH_CAP == 1`, since
    // the drain never advances past the job that triggered it.
    let mut primed: Option<WriteJob> = None;
    loop {
        let job = if let Some(carried) = primed.take() {
            carried
        } else {
            let Ok(job) = rx.recv() else { break };
            job
        };
        // The writer's own real Q16a LOGICAL dequeue attempt (Phase 5 Slice 20.3-Q17), attempted
        // uniformly here for every job before any other per-job work — regardless of when it was
        // PHYSICALLY removed from `rx`: a freshly-`recv`'d job was just pulled; a `primed` job was
        // physically pulled by an earlier iteration's `try_recv` inside `drain_coalescible_batch`
        // (its Q16a phase is still `Queued` either way, since `WriteJob::kind` never attempts a
        // transition). `None` means a real queue-control cancellation already won this shell: a
        // storage-free no-op — no active-count increment, no entry/completion hook, no queue-wait
        // check, and no pipeline/storage/gate work for it.
        let Some(dequeued) = job.try_into_dequeued() else {
            continue;
        };
        let (mut batch, carry) = drain_coalescible_batch(&rx, dequeued, write_batch_cap);
        primed = carry;
        // Story 2: a real batch (`>= 2`) goes through `process_batch`'s shared-commit orchestration;
        // a batch of exactly 1 (the low/no-load case, `write_batch_cap == 1`, and always for a
        // `Dispatch` job) still calls the existing, completely unmodified `process_job` — zero
        // behavioral risk for the non-coalesced path.
        if batch.len() >= 2 {
            process_batch(
                &db,
                batch,
                &active,
                #[cfg(test)]
                &mut hook,
            );
        } else if let Some(job) = batch.pop() {
            process_job(
                &db,
                job,
                &active,
                #[cfg(test)]
                &mut hook,
            );
        }
    }
    // Test-only: the real normal-loop-exit observation (Phase 5 Slice 20.2 S3p), fired ONLY after `recv`
    // has returned disconnection, immediately before this function returns. This hook purely OBSERVES
    // the real loop ending — it does not close the channel, decide the join result, mutate accounting,
    // or substitute for the real OS `JoinHandle::join()` the S3p tests separately assert on.
    #[cfg(test)]
    if let Some(exited) = &hook.exited {
        let _ = exited.send(());
    }
}

/// Opportunistically extend `first` (already dequeued — the Q16a win is one-way, so it MUST be run;
/// there is no path that defers or "un-dequeues" it) into a coalescible batch, purely non-blocking:
/// `Receiver::try_recv` on an empty channel returns immediately (`Err(Empty)`), so this can never add
/// wait time ahead of `first` (the drain is opportunistic and bounded).
/// Only `WriterJobKind::PlainWrite` jobs are coalescible (`process_batch`, Story 2,
/// requires the controlled auto-commit pipeline uniformly across the batch); a job pulled mid-drain
/// has its kind peeked via `WriteJob::kind` BEFORE any dequeue attempt, so a non-coalescible one is
/// handed back still-`Queued` as the lookahead carry, never dequeued-then-stranded.
fn drain_coalescible_batch(
    rx: &Receiver<WriteJob>,
    first: DequeuedWriteJob,
    cap: usize,
) -> (Vec<DequeuedWriteJob>, Option<WriteJob>) {
    if !matches!(first.payload.kind, WriterJobKind::PlainWrite) {
        return (vec![first], None);
    }
    let mut jobs = vec![first];
    while jobs.len() < cap {
        match rx.try_recv() {
            Ok(job) => {
                if job.kind() != WriterJobKind::PlainWrite {
                    return (jobs, Some(job)); // still Queued -- carried, never dequeued here
                }
                let Some(dequeued) = job.try_into_dequeued() else {
                    continue; // storage-free no-op shell (queue-control already won it)
                };
                jobs.push(dequeued);
            }
            Err(_) => break,
        }
    }
    (jobs, None)
}

/// How long a group runs before it commits and leaves the rest for the next one. No member is
/// stored or answered before its group's commit.
const GROUP_TIME_BUDGET: Duration = Duration::from_millis(50);
/// The longest margin [`group_deadline_margin`] asks for.
const GROUP_DEADLINE_MARGIN: Duration = GROUP_TIME_BUDGET;
/// The longest statement whose prepared plan is kept until its group has ended. A kept plan is not
/// charged to the memory budget: a group holds at most `max_write_batch_size` of them, each of a
/// statement this long or shorter. A longer statement's query event is made as soon as it has run, while the
/// shared transaction is held, and its duration holds no commit.
const KEPT_PLAN_STATEMENT_BYTES: usize = 64 * 1024;
/// A group also commits once it has used this fraction (`1/n`) of either write limit.
const GROUP_LIMIT_DIVISOR: u64 = 4;

/// How little time a member's deadline may have left before its group takes no further member:
/// twice what the group has taken so far. It grows with the cost of a member, so short deadlines on
/// small writes do not end every group after one.
fn group_deadline_margin(elapsed: Duration) -> Duration {
    elapsed.saturating_mul(2).min(GROUP_DEADLINE_MARGIN)
}

/// Run one dequeued job on the dedicated writer thread. The [`WriterUnwindOwner`]'s field
/// declaration order is the every-exit release authority (Q20/F-R2): write transaction/gate →
/// active count → Q16b publisher → claim/payload → registration. Terminal construction is
/// kind-first (Q18/Q19): `PlainWrite` re-checks cancel/deadline before its controlled pipeline;
/// `Dispatch` closes terminal control and then, unless a cause already won, drains through the
/// shared engine (Q18 + S3a-c Story 9). Every terminal-winning path
/// goes through [`WriterTerminalPublisher::from_winner`] (Q16b); no direct `respond.send` remains.
/// The normal tail is active release → publish → trace → owner drop (registration last) →
/// completion hook. Any unwind after `seal_terminal` settles all resources in field-drop order via
/// the aggregate's generated destructor.
fn process_job(
    db: &Database,
    job: DequeuedWriteJob,
    active: &Arc<AtomicUsize>,
    #[cfg(test)] hook: &mut WriterHook,
) {
    // Construct the F-R2 aggregate owner immediately. active_writes +1 happens inside from_dequeued
    // before any hook or pipeline work.
    let owner = WriterUnwindOwner::from_dequeued(
        job,
        db,
        active,
        #[cfg(test)]
        hook,
    );

    // Test-only: record START (dequeued, counter already +1) and optionally park at entry latch.
    #[cfg(test)]
    hook.on_entry(&owner.src);

    run_owner(
        db,
        owner,
        #[cfg(test)]
        hook,
    );
}

/// Run one owned, still-`Dequeued` job with its own transaction and publish its terminal. Used by
/// [`process_job`], for the members of a group that was rolled back, and by [`process_batch`] for a
/// last drained job with none to share a commit with.
fn run_owner<'db>(
    db: &'db Database,
    mut owner: WriterUnwindOwner<'db>,
    #[cfg(test)] hook: &mut WriterHook,
) {
    // Compute the terminal for every path, then seal it into the Q16b publisher via the owner.
    // Classification is kind-first (Q18): both kinds won Q16a `Dequeued` in writer_loop, which only
    // transfers ownership. `PlainWrite` has an authoritative post-dequeue control boundary at commit
    // entry; `Dispatch` has exactly one, its pre-engine terminal-control closure (S3a-c Story 9).
    match owner.kind {
        WriterJobKind::PlainWrite => {
            // Cancel-first/deadline-second pre-pipeline check (Q16a edge 3): definitely not executed.
            // Construct candidate FIRST, then win edge 3 — it is itself terminal; no edge 5 follows.
            if owner.cancel.is_cancelled() {
                let candidate = Err(ServerWriteError::Cancelled);
                match owner.claim.0.arbitration.try_win_precommit_control() {
                    WriterJobArbitrationAttempt::Won(win) => {
                        debug_assert_eq!(win.transition(), WriterJobTransition::PrecommitControl);
                        #[cfg(test)]
                        hook.emit_q19(Q19PlainArbitrationEvent::PrecommitControl);
                        owner.seal_terminal(win, candidate, WriterJobTransition::PrecommitControl);
                    }
                    WriterJobArbitrationAttempt::Lost { observed } => unreachable!(
                        "process_job invariant (Q19 plan §3.3): PlainWrite pre-pipeline cancel \
                         must be the sole Dequeued edge-3 contender; observed {observed:?}"
                    ),
                    WriterJobArbitrationAttempt::NotApplicable { kind: k, observed } => {
                        unreachable!(
                            "process_job invariant (Q19 plan §3.3): try_win_precommit_control must \
                             not return NotApplicable for PlainWrite; kind {k:?} phase {observed:?}"
                        )
                    }
                }
            } else if owner.deadline.is_some_and(|d| d.is_expired()) {
                let candidate = Err(ServerWriteError::DeadlineExceeded);
                if let Some(query) = owner.registration.query_registration() {
                    query.claim_cause(QueryTerminalOutcome::Reason(WireTerminalReason::Deadline));
                }
                match owner.claim.0.arbitration.try_win_precommit_control() {
                    WriterJobArbitrationAttempt::Won(win) => {
                        debug_assert_eq!(win.transition(), WriterJobTransition::PrecommitControl);
                        #[cfg(test)]
                        hook.emit_q19(Q19PlainArbitrationEvent::PrecommitControl);
                        owner.seal_terminal(win, candidate, WriterJobTransition::PrecommitControl);
                    }
                    WriterJobArbitrationAttempt::Lost { observed } => unreachable!(
                        "process_job invariant (Q19 plan §3.3): PlainWrite pre-pipeline deadline \
                         must be the sole Dequeued edge-3 contender; observed {observed:?}"
                    ),
                    WriterJobArbitrationAttempt::NotApplicable { kind: k, observed } => {
                        unreachable!(
                            "process_job invariant (Q19 plan §3.3): try_win_precommit_control must \
                             not return NotApplicable for PlainWrite; kind {k:?} phase {observed:?}"
                        )
                    }
                }
            } else {
                // Run the complete controlled pipeline inside catch_unwind. The owner's `write` slot
                // holds the transaction between begin and take-for-drive so any caught panic leaves
                // it under the aggregate; `release_write` after the catch aborts/releases
                // it before terminal arbitration or publication.
                // `AssertUnwindSafe` is sound: db/owner fields are borrowed in one of: (a) the catch
                // body where the WriteTxn's own Drop handles rollback, (b) the outer tail that only
                // reads immutably after the catch.
                let commit_entry_slot = std::cell::RefCell::new(None::<WriterJobTransitionWin>);
                let watching = watch_commits(vec![owner.commit_mark.clone()]);
                let caught: std::thread::Result<ResolvedWriteResult> = catch_unwind(
                    AssertUnwindSafe(|| {
                        let _panic_guard = crate::panic_hook::ExecutionUnitPanicGuard::new();
                        #[cfg(test)]
                        hook.maybe_inject_storage_io()?;

                        let write = db
                            .storage()
                            .begin_write_controlled(&owner.cancel, owner.deadline)
                            .map_err(map_gate_error)?;
                        // Store in owner before any test fault: a caught panic leaves the transaction
                        // under the aggregate so release_write (below) can abort it.
                        owner.write = Some(write);

                        #[cfg(test)]
                        hook.pre_drive();

                        #[cfg(test)]
                        hook.maybe_panic();

                        let write = owner.write.take().expect(
                            "write was just stored; no concurrent access on the serial writer thread",
                        );
                        let arbitration = owner.claim.0.arbitration.clone();
                        let commit_query = owner.registration.query_registration();
                        let slot = &commit_entry_slot;
                        // This run makes its own event, in place of one from a rolled-back group.
                        owner.query_log = None;
                        drive_write_autocommit_with_fallible_entry(
                            db,
                            write,
                            &owner.src,
                            &owner.parsed,
                            &owner.params,
                            Some(&owner.cancel),
                            owner.deadline,
                            owner.request_id.as_deref(),
                            |result, catalog| {
                                OwnedEntityNames::for_rows(&result.rows, catalog, db.governor())
                            },
                            move || {
                                // S3a-c Story 8: close terminal control BEFORE contending for the
                                // arbitration edge. `try_win_commit_entry` transitions the job's
                                // phase, so refusing after it would record a commit entry that never
                                // happened; refusing first leaves the slot empty and the existing
                                // tail correctly selects edge 5 ("commit was not entered").
                                if let Some(query) = &commit_query {
                                    if query.close_control().is_err() {
                                        return Err(StorageError::Cancelled);
                                    }
                                }
                                match arbitration.try_win_commit_entry() {
                                    WriterJobArbitrationAttempt::Won(win) => {
                                        *slot.borrow_mut() = Some(win);
                                        Ok(())
                                    }
                                    WriterJobArbitrationAttempt::Lost { observed } => unreachable!(
                                        "process_job invariant (Q19 plan §3.4): commit-entry \
                                             callback must be the sole edge-4 contender; \
                                             observed {observed:?}"
                                    ),
                                    WriterJobArbitrationAttempt::NotApplicable {
                                        kind: k,
                                        observed,
                                    } => {
                                        unreachable!(
                                            "process_job invariant (Q19 plan §3.4): \
                                                 try_win_commit_entry must not return NotApplicable \
                                                 for PlainWrite; kind {k:?} phase {observed:?}"
                                        )
                                    }
                                }
                            },
                        )
                        .map_err(map_drive_error)
                    }),
                );
                drop(watching);
                // Gate is free after this point: release any still-stored write (no-op if taken).
                owner.release_write();
                #[cfg(test)]
                hook.before_seal();
                let commit_entry_win = commit_entry_slot.into_inner();
                let candidate: WriterTerminalCandidate = match caught {
                    Ok(Ok((collected, names))) => Ok(ResolvedStatementOutcome {
                        outcome: result_set_into_write_outcome(collected),
                        names,
                    }),
                    Ok(Err(e)) => Err(e),
                    Err(_payload) => {
                        let panic_location = crate::panic_hook::take_stashed_location();
                        owner.query_log = None;
                        log_query_panic(
                            &owner.src,
                            &owner.params,
                            QueryLogCtx::with_request_id(owner.request_id.as_deref()),
                            panic_location.as_deref(),
                        );
                        Err(stopped(&owner.commit_mark, ServerWriteError::Panicked))
                    }
                };
                if candidate
                    .as_ref()
                    .is_err_and(|error| error.code() == ErrorCode::DeadlineExceeded)
                {
                    if let Some(query) = owner.registration.query_registration() {
                        query.claim_cause(QueryTerminalOutcome::Reason(
                            WireTerminalReason::Deadline,
                        ));
                    }
                }
                // Select the finish edge from actual token ownership — never from a phase load.
                match commit_entry_win {
                    None => {
                        // Storage's entry callback did not run: commit was not entered. Win edge 5.
                        match owner.claim.0.arbitration.try_finish_dequeued() {
                            WriterJobArbitrationAttempt::Won(win) => {
                                debug_assert_eq!(
                                    win.transition(),
                                    WriterJobTransition::FinishDequeued
                                );
                                #[cfg(test)]
                                hook.emit_q19(Q19PlainArbitrationEvent::FinishDequeued);
                                owner.seal_terminal(
                                    win,
                                    candidate,
                                    WriterJobTransition::FinishDequeued,
                                );
                            }
                            WriterJobArbitrationAttempt::Lost { observed } => unreachable!(
                                "process_job invariant (Q19 plan §3.5): PlainWrite no-entry finish \
                                 must be the sole edge-5 contender; observed {observed:?}"
                            ),
                            WriterJobArbitrationAttempt::NotApplicable { kind: k, observed } => {
                                unreachable!(
                                    "process_job invariant (Q19 plan §3.5): try_finish_dequeued \
                                     must not return NotApplicable for PlainWrite; kind {k:?} \
                                     phase {observed:?}"
                                )
                            }
                        }
                    }
                    Some(entry_win) => {
                        // Storage's entry callback ran: commit was entered. Validate and drop entry
                        // token, then win edge 6.
                        debug_assert_eq!(entry_win.transition(), WriterJobTransition::CommitEntry);
                        #[cfg(test)]
                        hook.emit_q19(Q19PlainArbitrationEvent::CommitEntry);
                        let _ = entry_win;
                        match owner.claim.0.arbitration.try_finish_committed() {
                            WriterJobArbitrationAttempt::Won(win) => {
                                debug_assert_eq!(
                                    win.transition(),
                                    WriterJobTransition::FinishCommitted
                                );
                                #[cfg(test)]
                                hook.emit_q19(Q19PlainArbitrationEvent::FinishCommitted);
                                owner.seal_terminal(
                                    win,
                                    candidate,
                                    WriterJobTransition::FinishCommitted,
                                );
                            }
                            WriterJobArbitrationAttempt::Lost { observed } => unreachable!(
                                "process_job invariant (Q19 plan §3.5): PlainWrite after-entry \
                                 finish must be the sole edge-6 contender; observed {observed:?}"
                            ),
                            WriterJobArbitrationAttempt::NotApplicable { kind: k, observed } => {
                                unreachable!(
                                    "process_job invariant (Q19 plan §3.5): try_finish_committed \
                                     must not return NotApplicable for PlainWrite; kind {k:?} \
                                     phase {observed:?}"
                                )
                            }
                        }
                    }
                }
            }
        }
        // Index DDL / `PROFILE`-of-a-write (Q18): the shared dispatch engine. Terminal control
        // closes immediately before entering it (S3a-c Story 9), so no query control reaches the
        // job after that; the token and deadline still refuse index DDL until it commits. Both the
        // refused and the drained branch win Q16a edge 5 the same way.
        WriterJobKind::Dispatch => {
            if owner.deadline.is_some_and(|deadline| deadline.is_expired()) {
                if let Some(query) = owner.registration.query_registration() {
                    query.claim_cause(QueryTerminalOutcome::Reason(WireTerminalReason::Deadline));
                }
            }
            // S3a-c Story 9: THIS closure — not the `Dequeued` win, which only transferred
            // ownership — is the last point at which a query control can win. Close terminal
            // control before the drain so no cause can win once the opaque engine is running, and
            // refuse to drain at all if one already has: the engine is never entered, so no
            // index-DDL registration or PROFILE execution occurs, and the existing winner stays the
            // truth.
            let control_refused = owner
                .registration
                .query_registration()
                .is_some_and(|query| query.close_control().is_err());
            let caught: std::thread::Result<Result<StatementOutcome, ServerWriteError>> =
                if control_refused {
                    Ok(Err(ServerWriteError::Cancelled))
                } else {
                    #[cfg(test)]
                    hook.post_dispatch_close();
                    let _watching = watch_commits(vec![owner.commit_mark.clone()]);
                    catch_unwind(AssertUnwindSafe(|| {
                        let _panic_guard = crate::panic_hook::ExecutionUnitPanicGuard::new();
                        // Clone parsed here — dispatch_parsed_statement takes ownership.
                        let parsed_for_dispatch = owner.parsed.clone();
                        dispatch_parsed_statement_controlled(
                            db.storage(),
                            parsed_for_dispatch,
                            &owner.cancel,
                            owner.deadline,
                        )
                        .map_err(ServerWriteError::Dispatch)
                        .and_then(|dispatched| {
                            let caps = dispatched.default_caps();
                            execute_dispatched_statement(
                                &owner.src,
                                dispatched,
                                &owner.params,
                                db.governor(),
                                caps,
                                QueryLogCtx::with_request_id(owner.request_id.as_deref()),
                            )
                            .map_err(ServerWriteError::Statement)
                        })
                    }))
                };
            let candidate: WriterTerminalCandidate = match caught {
                Ok(Ok(outcome)) => Ok(ResolvedStatementOutcome {
                    outcome,
                    names: OwnedEntityNames::empty(db.governor()),
                }),
                Ok(Err(error)) => Err(error),
                Err(_payload) => {
                    let panic_location = crate::panic_hook::take_stashed_location();
                    log_query_panic(
                        &owner.src,
                        &owner.params,
                        QueryLogCtx::with_request_id(owner.request_id.as_deref()),
                        panic_location.as_deref(),
                    );
                    Err(stopped(&owner.commit_mark, ServerWriteError::Panicked))
                }
            };
            // Dispatch candidate is complete: win Q16a edge 5 (Q18). The sole writer thread is the
            // only possible contender for a dispatch job's Dequeued → WriterFinished transition.
            match owner.claim.0.arbitration.try_finish_dequeued() {
                WriterJobArbitrationAttempt::Won(win) => {
                    assert_eq!(
                        win.transition(),
                        WriterJobTransition::FinishDequeued,
                        "process_job invariant (Q18 plan §3.4): a completed dispatch drain must win \
                         Q16a's FinishDequeued edge"
                    );
                    owner.seal_terminal(win, candidate, WriterJobTransition::FinishDequeued);
                }
                WriterJobArbitrationAttempt::Lost { observed } => unreachable!(
                    "process_job invariant (Q18 plan §3.4): a dispatch job's Dequeued win has no \
                     other frontier contender; observed {observed:?}"
                ),
                WriterJobArbitrationAttempt::NotApplicable {
                    kind: denied_kind,
                    observed,
                } => unreachable!(
                    "process_job invariant (Q18 plan §3.4): try_finish_dequeued is legal for every \
                     WriterJobKind; observed kind {denied_kind:?} phase {observed:?}"
                ),
            }
        }
    }

    // Test-only checkpoint after publisher is sealed and before the tail — for the Q20 unwind-order
    // proof: the outer fault fires here, causing the aggregate's generated field drop to run.
    #[cfg(test)]
    hook.before_tail();

    // The single tail, in exact order on every path (Q20/F-R2, Q22):
    //   1. active release   — BEFORE publish ("terminal implies idle")
    //   2. publish terminal — oneshot response attempt (or cached receipt if already done)
    //   3. outcome trace    — sanitized definitive event (Q22: one shared seam for both paths)
    //   4. owner drop       — registration is its last production field
    //   5. completion hook  — deterministic test observation, after all of the above
    owner.release_active();
    owner.registration.retire_query();
    let publication = owner.publish_terminal();
    enqueue_definitive_write_outcome(
        owner.request_id(),
        publication.terminal,
        publication.delivery,
    );
    owner.log_query_run();
    drop(owner); // registration is its last production field
    #[cfg(test)]
    hook.on_complete();
    // The thread returns to its recv loop.
}

/// Resolve one batch member via Q16a edge 5 (`FinishDequeued`): population (b)/(c) Phase-1 outcomes,
/// and every Phase-2 abort outcome (stale token/deadline, failed `close_control`, `BatchAborted`).
/// Never used for a member that actually shares the physical commit — see
/// [`finish_batch_member_committed`].
fn finish_batch_member_edge5(
    owner: &mut WriterUnwindOwner<'static>,
    #[cfg(test)] hook: &mut WriterHook,
    candidate: WriterTerminalCandidate,
) {
    match owner.claim.0.arbitration.try_finish_dequeued() {
        WriterJobArbitrationAttempt::Won(win) => {
            debug_assert_eq!(win.transition(), WriterJobTransition::FinishDequeued);
            #[cfg(test)]
            hook.emit_q19(Q19PlainArbitrationEvent::FinishDequeued);
            owner.seal_terminal(win, candidate, WriterJobTransition::FinishDequeued);
        }
        WriterJobArbitrationAttempt::Lost { observed } => unreachable!(
            "process_batch invariant (Q19 plan §3.5, generalized): a batch member's no-entry finish \
             must be the sole edge-5 contender; observed {observed:?}"
        ),
        WriterJobArbitrationAttempt::NotApplicable { kind: k, observed } => unreachable!(
            "process_batch invariant: try_finish_dequeued must not return NotApplicable for \
             PlainWrite; kind {k:?} phase {observed:?}"
        ),
    }
}

/// Resolve one batch member that won Q16a edge 4 (commit-entry) via edge 6 (`FinishCommitted`),
/// mirroring `process_job`'s own after-entry finish (`writer.rs`), generalized to one of N members
/// sharing the same physical commit.
fn finish_batch_member_committed(
    owner: &mut WriterUnwindOwner<'static>,
    entry_win: WriterJobTransitionWin,
    #[cfg(test)] hook: &mut WriterHook,
    candidate: WriterTerminalCandidate,
) {
    debug_assert_eq!(entry_win.transition(), WriterJobTransition::CommitEntry);
    #[cfg(test)]
    hook.emit_q19(Q19PlainArbitrationEvent::CommitEntry);
    let _ = entry_win;
    match owner.claim.0.arbitration.try_finish_committed() {
        WriterJobArbitrationAttempt::Won(win) => {
            debug_assert_eq!(win.transition(), WriterJobTransition::FinishCommitted);
            #[cfg(test)]
            hook.emit_q19(Q19PlainArbitrationEvent::FinishCommitted);
            owner.seal_terminal(win, candidate, WriterJobTransition::FinishCommitted);
        }
        WriterJobArbitrationAttempt::Lost { observed } => unreachable!(
            "process_batch invariant (Q19 plan §3.5, generalized): a batch member's after-entry \
             finish must be the sole edge-6 contender; observed {observed:?}"
        ),
        WriterJobArbitrationAttempt::NotApplicable { kind: k, observed } => unreachable!(
            "process_batch invariant: try_finish_committed must not return NotApplicable for \
             PlainWrite; kind {k:?} phase {observed:?}"
        ),
    }
}

/// Run `jobs.len() >= 2` already-dequeued `PlainWrite` jobs in shared commits
/// ([`process_group`]), in order, until none is left; a last one alone runs through [`run_owner`].
/// A batch of exactly 1 goes to `process_job` instead.
fn process_batch(
    db: &Database,
    jobs: Vec<DequeuedWriteJob>,
    active: &Arc<AtomicUsize>,
    #[cfg(test)] hook: &mut WriterHook,
) {
    debug_assert!(
        jobs.len() >= 2,
        "process_batch requires a real batch (>=2); use process_job for exactly 1"
    );
    let mut owners: Vec<WriterUnwindOwner<'static>> = jobs
        .into_iter()
        .map(|job| {
            WriterUnwindOwner::from_dequeued(
                job,
                db,
                active,
                #[cfg(test)]
                hook,
            )
        })
        .collect();

    #[cfg(test)]
    for owner in &owners {
        hook.on_entry(&owner.src);
    }
    #[cfg(test)]
    if let Some(handles) = &hook.all_member_handles {
        *handles.lock().unwrap() = owners
            .iter()
            .map(|owner| owner.registration.query_registration().map(|q| q.handle()))
            .collect();
    }

    while owners.len() > 1 {
        owners = process_group(
            db,
            owners,
            #[cfg(test)]
            hook,
        );
    }
    if let Some(owner) = owners.pop() {
        run_owner(
            db,
            owner,
            #[cfg(test)]
            hook,
        );
    }
}

/// Run the first of `owners` in one shared transaction, up to the group's bounds, and finish them.
/// Returns the ones it did not run, in order.
///
/// A group that is rolled back with certainly nothing committed runs its unanswered members again,
/// in order, each through [`run_owner`] with its own transaction and limits ([`run_again`]). A
/// commit that failed or may have happened is never repeated.
///
/// A member's query event is kept while the group runs and made after its members are answered,
/// with the time of a commit it shared, so that no text is made while the transaction is held.
///
/// **Phase 1** (this function's own loop, below): run each member's statement, in arrival order,
/// against ONE shared, uncommitted `grax_storage::WriteTxn`, classifying each outcome via
/// [`grax_storage::WriteTxn::mutation_progress`] deltas together with
/// [`grax_storage::WriteTxn::is_poisoned`]: a failure with zero delta on an unpoisoned transaction
/// is set aside, and answered once the group commits (an earlier member's uncommitted write may be
/// why it failed); a failure with nonzero delta or a poisoned transaction, or a caught panic, makes
/// the whole shared transaction unsafe to keep, so it is rolled back and the group ends as above. A
/// panicking member is answered `Panicked` and not run again. Each member's own statement drive is
/// wrapped in its OWN `catch_unwind`, matching `process_job`'s own per-job panic isolation.
///
/// **Phase 2** (`write.commit_with_fallible_entry`, called once): a read-only cancel/deadline scan,
/// then `query.close_control()` for every survivor BEFORE any Q16a edge-4 CAS is attempted, so no
/// cancellation cause can win after the scan reported clean but before the physical commit
/// (`crate::query_registry::QueryTerminalAuthority::close_control`). Any stale token/deadline or
/// failed `close_control()` stops the commit: the members that caused it are answered with their
/// own reason, and control is reopened for the others before they run again, where a cause that
/// arrived while it was closed takes effect. Only once every survivor's `close_control()` succeeds
/// does the callback perform ALL of the batch's edge-4 CASes, storing each won token into a
/// pre-allocated slot via an infallible move — a hard mechanical invariant: no fallible operation
/// of any kind (allocation, candidate construction, logging, a hook, an assertion, an `Err` path)
/// may follow the FIRST edge-4 win. A panic caught in Phase 2 before the first win answers the
/// survivors `BatchAborted`.
fn process_group(
    db: &Database,
    mut owners: Vec<WriterUnwindOwner<'static>>,
    #[cfg(test)] hook: &mut WriterHook,
) -> Vec<WriterUnwindOwner<'static>> {
    // Those this group leaves to the next one.
    let mut rest = Vec::new();
    // The shared physical commit this whole group contends for. Deliberately the UNCONTROLLED
    // convenience path (`begin_write`, not `begin_write_controlled`): there is no single governing
    // cancel/deadline for a multi-member batch -- per-member
    // timing is handled entirely by Phase 1's admission-time check (mirrored below) and Phase 2's
    // late recheck, never by `WriteTxn`'s own single-context pre-commit check.
    //
    // Wrapped in its own `catch_unwind`: `process_job`'s solo path
    // contains a panic from its own `begin_write_controlled` call the same way (`writer.rs:2122`);
    // nothing here has touched the shared transaction yet, so every member is equally, symmetrically
    // affected by a panic at this point -- mirroring the uniform `Control(code)` treatment its `Err`
    // sibling already gets, just with `Panicked` in place of a mapped storage error.
    let write = match catch_unwind(AssertUnwindSafe(|| {
        // Install BEFORE the storage call this closure catches,
        // mirroring the solo path's own placement (`writer.rs:2122`) -- `catch_unwind` only runs
        // after the process's prior panic hook, so an unguarded panic here would invoke that prior
        // hook (potentially leaking the raw payload) instead of being sanitized, with its location
        // stashed for `take_stashed_location()` to find (`panic_hook.rs`).
        let _panic_guard = crate::panic_hook::ExecutionUnitPanicGuard::new();
        db.storage().begin_write()
    })) {
        Ok(Ok(write)) => write,
        Ok(Err(e)) => {
            // The shared lane itself could not be acquired: every member is equally, symmetrically
            // affected -- none is more "at fault" than another, so every member gets the SAME
            // classification (an existing precedent for "just the code, no full nested detail":
            // `ServerWriteError::Control`, `writer.rs:161-162`) rather than one arbitrarily
            // privileged member getting the full detail and the rest getting `BatchAborted`.
            let code = map_gate_error(e).code();
            for owner in &mut owners {
                finish_batch_member_edge5(
                    owner,
                    #[cfg(test)]
                    hook,
                    Err(ServerWriteError::Control(code)),
                );
            }
            finish_batch_tail(
                owners,
                #[cfg(test)]
                hook,
            );
            return rest;
        }
        Err(_payload) => {
            let panic_location = crate::panic_hook::take_stashed_location();
            for owner in &mut owners {
                log_query_panic(
                    &owner.src,
                    &owner.params,
                    QueryLogCtx::with_request_id(owner.request_id.as_deref()),
                    panic_location.as_deref(),
                );
                finish_batch_member_edge5(
                    owner,
                    #[cfg(test)]
                    hook,
                    Err(ServerWriteError::Panicked),
                );
            }
            finish_batch_tail(
                owners,
                #[cfg(test)]
                hook,
            );
            return rest;
        }
    };

    // ---- Phase 1: run every member's statement into the shared, uncommitted transaction ----------
    // `resolved[i]` becomes `true` the instant owner `i` is sealed via edge 5 -- Phase 1's own
    // cancelled or expired members, and a panicking one. Never
    // consulted for a Phase-2 survivor (those are tracked by `survivors`/`staged` below).
    let mut resolved = vec![false; owners.len()];
    // Population (a) survivors' own successful result, staged here (not on `WriterUnwindOwner`
    // itself -- that struct's exact field layout/drop order is shared with the solo `process_job`
    // path and deliberately left unchanged). `None` until Phase 1 succeeds for that index.
    let mut staged: Vec<Option<ResolvedStatementOutcome>> =
        (0..owners.len()).map(|_| None).collect();
    let mut survivors: Vec<usize> = Vec::with_capacity(owners.len());
    // Members that failed without staging anything. They are answered only once the group commits:
    // a refusal can rest on an earlier member's uncommitted write.
    let mut refused: Vec<Option<ServerWriteError>> = (0..owners.len()).map(|_| None).collect();
    let mut poisoned = false;
    // A member that panicked, whose event waits until the transaction is gone.
    let mut panicked = None;
    let started = Instant::now();
    #[cfg(not(test))]
    let (time_budget, fixed_margin) = (GROUP_TIME_BUDGET, None::<Duration>);
    // Tests set the bounds they are about; no other group may end by the clock.
    #[cfg(test)]
    let (time_budget, fixed_margin) = (
        hook.group_time_budget.unwrap_or(Duration::MAX),
        hook.group_deadline_margin,
    );
    for i in 0..owners.len() {
        // The group is full: this member and those after it wait for the next one.
        let elapsed = started.elapsed();
        let margin = fixed_margin.unwrap_or_else(|| group_deadline_margin(elapsed));
        let left = |owner: &WriterUnwindOwner<'_>| {
            owner.deadline.and_then(|deadline| deadline.remaining())
        };
        // A member already run that has expired or been cancelled has its commit refused, so the
        // group takes no more. The next member, if so, is answered below at no cost instead.
        let full = i > 0
            && (elapsed >= time_budget
                || write.used_fraction_of_limits(GROUP_LIMIT_DIVISOR)
                || owners[..i].iter().zip(&resolved).any(|(owner, resolved)| {
                    !resolved
                        && (owner.cancel.is_cancelled()
                            || left(owner).is_some_and(|left| left < margin))
                })
                || (!owners[i].cancel.is_cancelled()
                    && left(&owners[i]).is_some_and(|left| !left.is_zero() && left < margin)));
        if full {
            rest = owners.split_off(i);
            resolved.truncate(i);
            staged.truncate(i);
            refused.truncate(i);
            break;
        }
        // Cancel-first/deadline-second admission check (mirrors `process_job`'s own pre-pipeline
        // check), exactly as `process_job` does: a member whose control already fired never
        // touches the shared transaction at all, so excluding it here is always free and correct --
        // there is nothing to unwind, and it does not affect any sibling.
        if owners[i].cancel.is_cancelled() {
            finish_batch_member_edge5(
                &mut owners[i],
                #[cfg(test)]
                hook,
                Err(ServerWriteError::Cancelled),
            );
            resolved[i] = true;
            #[cfg(test)]
            if let Some(latch) = &hook.between_phase1_members_latch {
                latch.enter();
            }
            continue;
        }
        if owners[i].deadline.is_some_and(|d| d.is_expired()) {
            if let Some(query) = owners[i].registration.query_registration() {
                query.claim_cause(QueryTerminalOutcome::Reason(WireTerminalReason::Deadline));
            }
            finish_batch_member_edge5(
                &mut owners[i],
                #[cfg(test)]
                hook,
                Err(ServerWriteError::DeadlineExceeded),
            );
            resolved[i] = true;
            #[cfg(test)]
            if let Some(latch) = &hook.between_phase1_members_latch {
                latch.enter();
            }
            continue;
        }

        let before = write.mutation_progress();
        let owner_ref = &owners[i];
        let mut ran = None;
        let caught: std::thread::Result<ResolvedWriteResult> =
            catch_unwind(AssertUnwindSafe(|| {
                let _panic_guard = crate::panic_hook::ExecutionUnitPanicGuard::new();
                #[cfg(test)]
                hook.maybe_inject_storage_io()?;
                #[cfg(test)]
                hook.maybe_panic();
                let result = drive_write_batch_member(
                    db,
                    &write,
                    &owner_ref.src,
                    &owner_ref.parsed,
                    &owner_ref.params,
                    Some(&owner_ref.cancel),
                    owner_ref.deadline,
                    &mut ran,
                )
                .map_err(map_drive_error)?;
                let names =
                    OwnedEntityNames::for_rows(&result.rows, &write.catalog(), db.governor());
                Ok((result, names))
            }));
        if caught.is_ok() {
            owners[i].query_log = ran;
            if owners[i].src.len() > KEPT_PLAN_STATEMENT_BYTES {
                owners[i].log_query_run();
            }
        }
        match caught {
            Ok(Ok((collected, names))) => {
                survivors.push(i);
                staged[i] = Some(ResolvedStatementOutcome {
                    outcome: result_set_into_write_outcome(collected),
                    names,
                });
                #[cfg(test)]
                if let Some(latch) = &hook.between_phase1_members_latch {
                    latch.enter();
                }
            }
            Ok(Err(server_err)) => {
                let after = write.mutation_progress();
                // A zero mutation-progress delta is NOT sufficient
                // proof of "safe to isolate" -- `charge`'s `WriteTooLarge` path poisons the shared
                // txn WITHOUT moving `mutation_count`/`byte_count` at all. Checking `is_poisoned()`
                // directly closes that gap; see that accessor's own doc for the exact mechanism.
                // A poisoning member is left unanswered, to be run again with the others.
                if after != before || write.is_poisoned() {
                    poisoned = true;
                    break;
                }
                refused[i] = Some(server_err);
                #[cfg(test)]
                if let Some(latch) = &hook.between_phase1_members_latch {
                    latch.enter();
                }
            }
            Err(_payload) => {
                panicked = Some((i, crate::panic_hook::take_stashed_location()));
                finish_batch_member_edge5(
                    &mut owners[i],
                    #[cfg(test)]
                    hook,
                    Err(ServerWriteError::Panicked),
                );
                resolved[i] = true;
                poisoned = true;
                break;
            }
        }
    }

    if poisoned {
        write.rollback();
        if let Some((i, location)) = panicked {
            let owner = &owners[i];
            contain_query_event(|| {
                log_query_panic(
                    &owner.src,
                    &owner.params,
                    QueryLogCtx::with_request_id(owner.request_id.as_deref()),
                    location.as_deref(),
                )
            });
        }
        // The staged results and their reservations go before anyone runs again.
        drop(staged);
        run_again(
            db,
            owners,
            resolved,
            #[cfg(test)]
            hook,
        );
        return rest;
    }

    // Every member finished in Phase 1 (all population b, none
    // reaching population a) -- there is no shared work left to commit. Roll back and go straight to
    // the tail; calling `commit_with_fallible_entry` with zero survivors would still perform a real,
    // unowned physical commit (metadata/`commit_seq` only, but a genuine `w.commit()` all the same)
    // even though no job ever won edge 4.
    if survivors.is_empty() {
        write.rollback();
        // Nothing was staged, so every refusal rests on stored data alone.
        answer_refused(
            &mut owners,
            &mut refused,
            #[cfg(test)]
            hook,
        );
        finish_batch_tail(
            owners,
            #[cfg(test)]
            hook,
        );
        return rest;
    }

    // Test-only deterministic seam (see `WriterHook::pre_phase2_handles`'s own doc): every
    // survivor's real registered query handle, published BEFORE Phase 2 runs. Independent of
    // `pre_phase2_latch` below -- a test wanting only the pause (no registered handles at all,
    // e.g. the lightweight `UnregisteredHarness` path) must still park.
    #[cfg(test)]
    if let Some(handles) = &hook.pre_phase2_handles {
        let collected: Vec<crate::query_registry::QueryHandle> = survivors
            .iter()
            .filter_map(|&idx| owners[idx].registration.query_registration())
            .map(|q| q.handle())
            .collect();
        *handles.lock().unwrap() = collected;
    }
    #[cfg(test)]
    if let Some(latch) = &hook.pre_phase2_latch {
        latch.enter();
    }

    // ---- Phase 2: one shared commit-entry callback for every survivor -----------------------------
    let entry_slots: Vec<std::cell::RefCell<Option<WriterJobTransitionWin>>> = survivors
        .iter()
        .map(|_| std::cell::RefCell::new(None))
        .collect();
    // Both scans below run over EVERY survivor unconditionally (no
    // early break/return) and collect the FULL set of culprits, not just the first. The original
    // short-circuited version could leave a second stale survivor to be run again
    // instead of answered with its own `Cancelled`/`DeadlineExceeded`, and -- more seriously -- could leave later
    // survivors' `close_control()` never called at all, letting a cancellation cause win for one of
    // them after this callback returns but before its own edge-5 terminal is sealed (the exact race
    // this scan-then-close ordering exists to close). Calling `close_control()` on an
    // already-stale survivor too is harmless.
    let stale: std::cell::RefCell<Vec<(usize, bool)>> = std::cell::RefCell::new(Vec::new());
    let control_failed: std::cell::RefCell<Vec<usize>> = std::cell::RefCell::new(Vec::new());
    // Distinguishes "panic before the edge-4 loop ever ran" (every slot
    // legitimately empty -- edge 5 is fine) from "panic partway through it" (some slots won, some
    // not -- see the panic-catch branch below for why that specific state must never be resolved
    // via Q16a at all). Set to `true` as the very first action of the loop's first iteration,
    // before that iteration's own CAS attempt.
    let entered_edge4_loop = std::cell::Cell::new(false);
    #[cfg(test)]
    let panic_after_first_win = Arc::clone(&hook.panic_after_first_win);
    #[cfg(test)]
    let refused_commit_latch = hook.refused_commit_latch.clone();
    // Survivors only: a member left out of the commit keeps its mark down.
    let watching = watch_commits(
        survivors
            .iter()
            .map(|&idx| owners[idx].commit_mark.clone())
            .collect(),
    );
    let commit_started = Instant::now();
    let commit_seq_result = catch_unwind(AssertUnwindSafe(|| {
        // Same reasoning as the `begin_write()` catch above --
        // install before the storage call this closure catches, mirroring the solo path.
        let _panic_guard = crate::panic_hook::ExecutionUnitPanicGuard::new();
        write.commit_with_fallible_entry(|| {
            // Step 1: read-only scan, no CAS yet -- every survivor, unconditionally.
            for &idx in &survivors {
                let owner = &owners[idx];
                if owner.cancel.is_cancelled() {
                    stale.borrow_mut().push((idx, false));
                } else if owner.deadline.is_some_and(|d| d.is_expired()) {
                    if let Some(query) = owner.registration.query_registration() {
                        query.claim_cause(QueryTerminalOutcome::Reason(
                            WireTerminalReason::Deadline,
                        ));
                    }
                    stale.borrow_mut().push((idx, true));
                }
            }

            // Step 2: close every survivor's query-level terminal control BEFORE any edge-4 CAS --
            // every survivor, unconditionally, even ones already found stale above and even after an
            // earlier survivor's own closure already failed.
            for &idx in &survivors {
                if let Some(query) = owners[idx].registration.query_registration() {
                    if query.close_control().is_err() {
                        control_failed.borrow_mut().push(idx);
                    }
                }
            }

            if !stale.borrow().is_empty() || !control_failed.borrow().is_empty() {
                #[cfg(test)]
                if let Some(latch) = &refused_commit_latch {
                    latch.enter();
                }
                return Err(StorageError::Cancelled);
            }

            // Step 3: every survivor's control is now permanently closed and no other live actor can
            // win a cancellation for any of them -- every edge-4
            // CAS from here on is guaranteed to win. No fallible operation may follow the FIRST one.
            for (slot, &idx) in entry_slots.iter().zip(survivors.iter()) {
                entered_edge4_loop.set(true);
                match owners[idx].claim.0.arbitration.try_win_commit_entry() {
                    WriterJobArbitrationAttempt::Won(win) => {
                        *slot.borrow_mut() = Some(win);
                        #[cfg(test)]
                        if panic_after_first_win.swap(false, Ordering::SeqCst) {
                            panic!("grax-server test: panic with the batch partly entered");
                        }
                    }
                    WriterJobArbitrationAttempt::Lost { observed } => unreachable!(
                        "process_batch invariant (design review round 2): commit-entry callback \
                         must be the sole edge-4 contender; observed {observed:?}"
                    ),
                    WriterJobArbitrationAttempt::NotApplicable { kind: k, observed } => {
                        unreachable!(
                            "process_batch invariant: try_win_commit_entry must not return \
                             NotApplicable for PlainWrite; kind {k:?} phase {observed:?}"
                        )
                    }
                }
            }
            Ok(())
        })
    }));

    let commit_time = commit_started.elapsed();
    drop(watching);

    // Unless the commit-entry callback refused the group, the refusals stand: the group committed,
    // or whether it did is unknown and nobody may run again.
    let refused_by_callback =
        matches!(commit_seq_result, Ok(Err(_))) && entry_slots.iter().all(|s| s.borrow().is_none());
    if !refused_by_callback {
        for &idx in &survivors {
            if let Some(log) = &mut owners[idx].query_log {
                log.add_time(commit_time);
            }
        }
        answer_refused(
            &mut owners,
            &mut refused,
            #[cfg(test)]
            hook,
        );
    }

    match commit_seq_result {
        Err(payload) => {
            // A panic must not strand a
            // survivor -- but "not stranding" a genuinely illegal Q16a state does NOT mean
            // resolving it through Q16a anyway. `entry_slots` is captured by reference (never
            // moved into the unwound closure's own stack), so it is safely inspectable here
            // regardless of where the panic happened; `entered_edge4_loop` (set as the FIRST action
            // of the loop's first iteration, before that iteration's own CAS) distinguishes the two
            // LEGAL cases from the one that is not.
            let all_won = entry_slots.iter().all(|s| s.borrow().is_some());
            if entered_edge4_loop.get() && !all_won {
                // Some slots are `Some` (won edge 4 -- Q16a `CommitEntered`, a REAL arbitration
                // state transition, not just local bookkeeping) while others are `None`. The
                // edge-4 loop's own body is infallible once every survivor's `close_control()` has
                // succeeded: its only two outcomes are "store
                // the win" or `unreachable!()`. A panic THIS specific step never returns from
                // therefore means an `unreachable!()` already fired -- Q16a's own invariant is
                // already violated. The earlier-won survivors are genuinely `CommitEntered` with NO
                // legal further edge: edge 6 requires a definitive past-precommit RESULT (Q16a
                // arbitration), and none was ever attempted here -- the callback never returned
                // `Ok(())`, so `commit_with_fallible_entry` never reached `self.inner.take()`
                // (`grax-storage/src/db.rs`); calling this "best-effort edge 6" was itself the
                // stranded-state trap this handling exists to forbid.
                // There is no legal resolution to attempt for ANYONE in this batch -- propagate the
                // REAL caught payload (not a synthetic one) so this thread panics for real. Once
                // `catch_unwind` has returned, the thread is no longer unwinding, so this is a
                // FRESH panic that unwinds out of `process_batch` and out of `writer_loop` (which
                // wraps no `catch_unwind` of its own around this call) -- terminating the writer OS
                // thread, never the whole process. This is Q16a's own already-defined, already-
                // tested escape hatch for "unexpected whole-thread panic" (see
                // `writer_definitive_outcome...`-adjacent `panic_before_tail`/`WriterJoinError`
                // coverage): every owner (including these stranded survivors) drops via the same
                // unwind, in the same aggregate field order, releasing `active`/`registration`
                // without ever sending a response; each caller's `response_rx.await` then sees a
                // disconnected channel and reports `ServerWriteError::Internal` (`submit_and_await`)
                // -- an honest "outcome unknown," never a fabricated verdict. Any FUTURE submission
                // fails immediately and clearly too: the channel's `rx` drops with this thread's
                // stack, so `tx.try_send` reports `Disconnected`, mapped the same way. No caller
                // hangs and no caller receives a wrong answer.
                // Reported first: it takes the location that a lost event would overwrite.
                crate::panic_hook::report_rethrown_panic();
                owners.iter_mut().for_each(WriterUnwindOwner::log_query_run);
                std::panic::resume_unwind(payload);
            }
            // The two LEGAL states, both already correct: (a) every slot empty -- the panic
            // happened before the edge-4 loop ever started (during the stale-token scan /
            // `close_control()` loop, or before the loop's first iteration), so no survivor has
            // touched Q16a past `Dequeued` yet; every one finishes through edge 5. (b) every slot
            // populated -- the panic happened in `commit_with_fallible_entry`'s own post-callback
            // work (real `w.commit()`, dict publish, effects, wake -- a panic after `CommitEntered`
            // is still possible there), which only runs after the
            // callback above already returned `Ok(())`, meaning the edge-4 loop already completed
            // for EVERY survivor; every one finishes through edge 6, with `CommitUnknown` once the
            // engine's commit had begun and `Panicked` before that.
            let panic_location = crate::panic_hook::take_stashed_location();
            for (slot, &idx) in entry_slots.iter().zip(survivors.iter()) {
                // The panic is this statement's one event.
                owners[idx].query_log = None;
                log_query_panic(
                    &owners[idx].src,
                    &owners[idx].params,
                    QueryLogCtx::with_request_id(owners[idx].request_id.as_deref()),
                    panic_location.as_deref(),
                );
                match slot.borrow_mut().take() {
                    Some(win) => {
                        let error = stopped(&owners[idx].commit_mark, ServerWriteError::Panicked);
                        finish_batch_member_committed(
                            &mut owners[idx],
                            win,
                            #[cfg(test)]
                            hook,
                            Err(error),
                        );
                    }
                    None => finish_batch_member_edge5(
                        &mut owners[idx],
                        #[cfg(test)]
                        hook,
                        Err(ServerWriteError::BatchAborted),
                    ),
                }
            }
        }
        Ok(Ok(_seq)) => {
            assert!(
                entry_slots.iter().all(|s| s.borrow().is_some()),
                "process_batch invariant: commit_with_fallible_entry returned Ok without every \
                 survivor having won edge 4"
            );
            // Every survivor won edge 4 and the physical commit succeeded: finish every one via
            // edge 6 with its own already-staged result.
            for (slot, &idx) in entry_slots.iter().zip(survivors.iter()) {
                let win = slot.borrow_mut().take().expect("checked Some above");
                let outcome = staged[idx]
                    .take()
                    .expect("a survivor always staged its own Ok result in Phase 1");
                finish_batch_member_committed(
                    &mut owners[idx],
                    win,
                    #[cfg(test)]
                    hook,
                    Ok(outcome),
                );
                #[cfg(test)]
                hook.before_seal();
            }
        }
        Ok(Err(_)) if refused_by_callback => {
            // The callback itself stopped the commit (one or more stale tokens/deadlines, and/or one
            // or more failed `close_control`s), so nothing was committed. Every culprit resolves with
            // its own real cause; every other member runs again. Stale takes precedence over a
            // close-control failure if a survivor is (rarely) both.
            let stale = stale.into_inner();
            let control_failed = control_failed.into_inner();
            debug_assert!(
                !stale.is_empty() || !control_failed.is_empty(),
                "process_batch invariant: a Phase-2 abort with no recorded culprit is a wiring error"
            );
            for &idx in &survivors {
                let candidate = if let Some(&(_, is_deadline)) =
                    stale.iter().find(|&&(stale_idx, _)| stale_idx == idx)
                {
                    if is_deadline {
                        ServerWriteError::DeadlineExceeded
                    } else {
                        ServerWriteError::Cancelled
                    }
                } else if control_failed.contains(&idx) {
                    ServerWriteError::Cancelled
                } else {
                    // Before anyone is answered or run, so that it can be cancelled again.
                    if let Some(query) = owners[idx].registration.query_registration() {
                        query.reopen_control(&owners[idx].cancel);
                    }
                    continue;
                };
                finish_batch_member_edge5(
                    &mut owners[idx],
                    #[cfg(test)]
                    hook,
                    Err(candidate),
                );
                resolved[idx] = true;
            }
            drop(staged);
            run_again(
                db,
                owners,
                resolved,
                #[cfg(test)]
                hook,
            );
            return rest;
        }
        Ok(Err(storage_err)) => {
            // Every survivor won edge 4 (their slots are populated), but the PHYSICAL commit itself
            // failed afterward. Every survivor must still finish via edge 6, with the same
            // classification as its own candidate -- N parallel instances of today's single-job case,
            // never a strand.
            assert!(
                entry_slots.iter().all(|s| s.borrow().is_some()),
                "process_batch invariant: a non-abort Err after Phase 2 must still have every slot \
                 populated"
            );
            let code = map_gate_error(storage_err).code();
            for (slot, &idx) in entry_slots.iter().zip(survivors.iter()) {
                let win = slot.borrow_mut().take().expect("checked all-Some above");
                finish_batch_member_committed(
                    &mut owners[idx],
                    win,
                    #[cfg(test)]
                    hook,
                    Err(ServerWriteError::Control(code)),
                );
            }
        }
    }

    finish_batch_tail(
        owners,
        #[cfg(test)]
        hook,
    );
    rest
}

/// Answer the members that failed without staging anything with their own errors.
fn answer_refused(
    owners: &mut [WriterUnwindOwner<'static>],
    refused: &mut [Option<ServerWriteError>],
    #[cfg(test)] hook: &mut WriterHook,
) {
    for (owner, error) in owners.iter_mut().zip(refused) {
        if let Some(error) = error.take() {
            finish_batch_member_edge5(
                owner,
                #[cfg(test)]
                hook,
                Err(error),
            );
        }
    }
}

/// End a group that was rolled back with nothing committed: publish the members already answered,
/// then run each of the others, in order, with its own transaction and limits.
fn run_again(
    db: &Database,
    owners: Vec<WriterUnwindOwner<'static>>,
    resolved: Vec<bool>,
    #[cfg(test)] hook: &mut WriterHook,
) {
    #[cfg(test)]
    hook.groups_run_again.fetch_add(1, Ordering::SeqCst);
    let (mut answered, mut unanswered) = (Vec::new(), Vec::new());
    for (owner, resolved) in owners.into_iter().zip(resolved) {
        if resolved {
            answered.push(owner);
        } else {
            unanswered.push(owner);
        }
    }
    if !answered.is_empty() {
        finish_batch_tail(
            answered,
            #[cfg(test)]
            hook,
        );
    }
    for owner in unanswered {
        run_owner(
            db,
            owner,
            #[cfg(test)]
            hook,
        );
    }
}

/// The shared per-batch tail: after every member has been sealed (either path above), release each
/// owner's active-count share, retire its registration, publish its terminal, and trace its
/// definitive outcome -- exactly `process_job`'s own single-job tail (Q20/F-R2, Q22), looped
/// over every member instead of run once. Each owner's OWN `Drop` (registration last) still runs
/// when this function's `owners` binding goes out of scope, in per-owner field-declaration order,
/// unchanged from the solo path.
fn finish_batch_tail(
    mut owners: Vec<WriterUnwindOwner<'static>>,
    #[cfg(test)] hook: &mut WriterHook,
) {
    #[cfg(test)]
    hook.before_tail();
    #[cfg(test)]
    let count = owners.len();
    for owner in &mut owners {
        owner.release_active();
        owner.registration.retire_query();
        let publication = owner.publish_terminal();
        enqueue_definitive_write_outcome(
            owner.request_id(),
            publication.terminal,
            publication.delivery,
        );
    }
    // Every member has its answer before the first event's text is made.
    #[cfg(test)]
    if let Some(latch) = &hook.before_query_logs {
        latch.enter();
    }
    owners.iter_mut().for_each(WriterUnwindOwner::log_query_run);
    drop(owners);
    #[cfg(test)]
    for _ in 0..count {
        hook.on_complete();
    }
}

/// The RAII `active_writes` token: constructing it (the instant a job is dequeued) increments the shared
/// counter; dropping it decrements it. In the normal flow it is dropped EXPLICITLY in `process_job`'s
/// tail — after the terminal is fully constructed but BEFORE it is published — so a caller that observes
/// its terminal already sees `active_writes` reflect completion ("terminal implies idle"). The `Drop`
/// impl is the safety net: if a step before that explicit drop unwinds, the count is still released.
/// Holds an owned `Arc` clone so it carries no lifetime.
struct ActiveWriteGuard(Arc<AtomicUsize>);

impl ActiveWriteGuard {
    fn new(active: &Arc<AtomicUsize>) -> Self {
        active.fetch_add(1, Ordering::Relaxed);
        ActiveWriteGuard(Arc::clone(active))
    }
}

impl Drop for ActiveWriteGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

/// Arms the terminal await after enqueue so a dropped submitter claims Disconnect before cancelling
/// the queued/in-drive job. It retains only query-terminal access, not a lifecycle registration.
struct CancelOnDrop {
    cancellation: Option<CancellationToken>,
    query: Option<QueryRegistration>,
}

impl CancelOnDrop {
    fn new(cancellation: CancellationToken, query: Option<QueryRegistration>) -> Self {
        Self {
            cancellation: Some(cancellation),
            query,
        }
    }

    fn disarm(&mut self) {
        self.cancellation = None;
    }

    /// A read-only borrow of the currently-armed token (Phase 5 Slice 20.3-Q17): lets
    /// `submit_and_await` register the real queue-control cancellation callback on the SAME token this
    /// guard already owns, immediately after arming. Does not change disarm/Drop semantics.
    fn token(&self) -> &CancellationToken {
        self.cancellation.as_ref().expect(
            "CancelOnDrop::token is called only immediately after construction, before disarm",
        )
    }
}

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        if let Some(cancellation) = &self.cancellation {
            if let Some(query) = &self.query {
                query.claim_cause_and_cancel(
                    QueryTerminalOutcome::Reason(WireTerminalReason::Disconnect),
                    cancellation,
                );
            } else {
                cancellation.cancel();
            }
        }
    }
}

// ---- Q20: aggregate F-R2 unwind owner (Phase 5 Slice 20.3-Q20) ----------------------------------

/// The aggregate F-R2 owner for every accepted writer job.
/// Field declaration order is the every-exit
/// release authority: Rust's generated drop glue drops fields in declaration order, so any return
/// or unwind that skips the normal tail still settles write transaction/gate, active count, Q16b
/// publisher/response/outcome, claim/payload, and lifecycle registration in exactly this order,
/// with `registration` physically last. No `impl Drop` — generated field drop is the mechanism;
/// no per-field method adds allocation, logging, or branching inside a destructor.
struct WriterUnwindOwner<'db> {
    // 1. Plain write transaction + its WriteGate permit; None before begin and after take/settle.
    write: Option<WriteTxn<'db>>,
    // Probe fires (enters its latch) when the write slot drops. cfg(test) only; no production effect.
    #[cfg(test)]
    #[allow(dead_code)] // Carried purely for RAII Drop (opens latch); never explicitly read.
    after_write_drop_probe: Option<WriterUnwindProbe>,

    // 2. active_writes +1 share; None for a queue-control winner (no active count).
    active: Option<ActiveWriteGuard>,

    // 3. Q16b sealed response/outcome owner after a terminal win.
    terminal_publisher: Option<WriterTerminalPublisher>,
    // Probe fires (enters its latch) when the publisher slot drops. cfg(test) only.
    #[cfg(test)]
    #[allow(dead_code)] // Carried purely for RAII Drop (opens latch); never explicitly read.
    after_publisher_drop_probe: Option<WriterUnwindProbe>,

    // 4–6. Pre-publisher staging: all None after successful seal_terminal.
    terminal_win: Option<WriterJobTransitionWin>,
    terminal_candidate: Option<WriterTerminalCandidate>,
    respond: Option<oneshot::Sender<WriterTerminalCandidate>>,

    // 7. Emptied Q16a claim (payload already taken by the frontier winner).
    claim: WriterJobClaim,

    // 8–14. Writer input/control/correlation payload.
    kind: WriterJobKind,
    src: String,
    parsed: ParsedStatement,
    params: ChargedParams,
    cancel: CancellationToken,
    deadline: Option<Deadline>,
    request_id: Option<Arc<str>>,

    /// The query event of a run in a shared transaction, made after the answer.
    query_log: Option<PendingQueryLog>,

    /// Taken at the seal.
    unpublished: Option<Unpublished>,
    commit_mark: CommitMark,

    // MUST remain the final production field — the lifecycle registration.
    #[allow(dead_code)]
    // Carried purely for RAII Drop (removes lifecycle entry); never explicitly read.
    registration: WriteRegistration,
}

/// Make a deferred query event. A panic loses that event alone and is not counted, as in execution.
fn contain_query_event(event: impl FnOnce()) {
    let made = catch_unwind(AssertUnwindSafe(|| {
        let _panic_guard = crate::panic_hook::ExecutionUnitPanicGuard::new();
        event();
    }));
    if made.is_err() {
        drop(crate::panic_hook::take_stashed_location());
    }
}

impl WriterUnwindOwner<'_> {
    /// Make the query event this write still owes, if any.
    fn log_query_run(&mut self) {
        if let Some(log) = self.query_log.take() {
            let ctx = QueryLogCtx::with_request_id(self.request_id.as_deref());
            contain_query_event(|| log.log(&self.src, &self.params, ctx));
        }
    }
}

impl WriterUnwindOwner<'static> {
    /// Queue-control winner: no write transaction and no active count.
    fn from_queue_control(claim: WriterJobClaim, payload: WriterJobPayload) -> Self {
        let WriterJobPayload {
            kind,
            src,
            parsed,
            params,
            cancel,
            deadline,
            request_id,
            respond,
            unpublished,
            commit_mark,
            registration,
        } = payload;
        WriterUnwindOwner {
            write: None,
            #[cfg(test)]
            after_write_drop_probe: None,
            active: None,
            terminal_publisher: None,
            #[cfg(test)]
            after_publisher_drop_probe: None,
            terminal_win: None,
            terminal_candidate: None,
            respond: Some(respond),
            claim,
            kind,
            src,
            parsed,
            params,
            cancel,
            deadline,
            request_id,
            query_log: None,
            unpublished: Some(unpublished),
            commit_mark,
            registration,
        }
    }
}

impl<'db> WriterUnwindOwner<'db> {
    /// Dequeued winner. `_db` is a lifetime witness only for the transaction slot. The
    /// `active_writes` counter is incremented immediately here, before any hook or pipeline work.
    fn from_dequeued(
        job: DequeuedWriteJob,
        _db: &Database,
        active: &Arc<AtomicUsize>,
        #[cfg(test)] hook: &WriterHook,
    ) -> Self {
        let DequeuedWriteJob { claim, payload } = job;
        let active_guard = ActiveWriteGuard::new(active);
        let WriterJobPayload {
            kind,
            src,
            parsed,
            params,
            cancel,
            deadline,
            request_id,
            respond,
            unpublished,
            commit_mark,
            registration,
        } = payload;
        WriterUnwindOwner {
            write: None,
            #[cfg(test)]
            after_write_drop_probe: hook
                .after_write_drop_latch
                .as_ref()
                .map(|l| WriterUnwindProbe(Arc::clone(l))),
            active: Some(active_guard),
            terminal_publisher: None,
            #[cfg(test)]
            after_publisher_drop_probe: hook
                .after_publisher_drop_latch
                .as_ref()
                .map(|l| WriterUnwindProbe(Arc::clone(l))),
            terminal_win: None,
            terminal_candidate: None,
            respond: Some(respond),
            claim,
            kind,
            src,
            parsed,
            params,
            cancel,
            deadline,
            request_id,
            query_log: None,
            unpublished: Some(unpublished),
            commit_mark,
            registration,
        }
    }

    /// Release any stored write transaction/gate permit (no-op if already taken into the drive).
    fn release_write(&mut self) {
        drop(self.write.take());
    }

    /// Release the active_writes share (counter -1).
    fn release_active(&mut self) {
        drop(self.active.take());
    }

    /// Seal the terminal: stage win + candidate, validate, take the raw sender, construct the Q16b
    /// publisher. On the impossible rejection (wrong-phase token), restores all three staged values
    /// before panicking so no resource escapes the aggregate's field-order authority.
    fn seal_terminal(
        &mut self,
        win: WriterJobTransitionWin,
        candidate: WriterTerminalCandidate,
        expected_transition: WriterJobTransition,
    ) {
        let query_outcome = writer_terminal_outcome(&candidate);
        // Stage before any assertion that can unwind.
        self.terminal_win = Some(win);
        self.terminal_candidate = Some(candidate);
        let win_ref = self.terminal_win.as_ref().expect("just staged");
        assert_eq!(
            win_ref.transition(),
            expected_transition,
            "seal_terminal: win token transition {:?} does not match expected {:?}",
            win_ref.transition(),
            expected_transition
        );
        let win = self.terminal_win.take().expect("just staged");
        let candidate = self.terminal_candidate.take().expect("just staged");
        let respond = self.respond.take().expect(
            "seal_terminal: respond sender must be present; double-seal is a wiring invariant",
        );
        match WriterTerminalPublisher::from_winner(win, candidate, respond) {
            Ok(publisher) => {
                if let Some(mut marker) = self.unpublished.take() {
                    marker.lost = None;
                    publisher.record_into(RecordSlot {
                        marker,
                        request_id: self.request_id.clone(),
                    });
                }
                self.terminal_publisher = Some(publisher);
                self.registration.claim_terminal(query_outcome);
            }
            Err(rejection) => {
                // Impossible path: restore before panic so generated field drop remains safe.
                self.terminal_win = Some(rejection.win);
                self.terminal_candidate = Some(rejection.candidate);
                self.respond = Some(rejection.respond);
                panic!(
                    "seal_terminal invariant: from_winner rejected terminal-winning token \
                     (expected transition {:?}); this is a wiring error",
                    expected_transition
                );
            }
        }
    }

    /// Attempt the one nonblocking response, or return the cached receipt if already done.
    fn publish_terminal(&self) -> WriterTerminalPublication {
        self.terminal_publisher
            .as_ref()
            .expect("publish_terminal: seal_terminal must be called first")
            .publish()
    }

    /// The correlation id for the outcome trace.
    fn request_id(&self) -> Option<&str> {
        self.request_id.as_deref()
    }
}

/// A test-only field-drop observation probe: when this value drops, it calls `enter()` on its
/// latch, signalling the test thread and blocking until the test opens the gate. Placed
/// immediately after the production resource it follows in `WriterUnwindOwner`'s field order so
/// it fires at the correct generated-drop checkpoint. Never populated in production. `cfg(test)`.
#[cfg(test)]
struct WriterUnwindProbe(Arc<Latch>);

#[cfg(test)]
impl Drop for WriterUnwindProbe {
    fn drop(&mut self) {
        // Non-panicking entry: signals arrival and parks until the test opens the gate.
        self.0.enter();
    }
}

// ---- Test-only deterministic fault/latch seam (compiled out of every non-test build) --------------

/// The per-lane test hook: an optional per-job entry latch + start-order log, an optional pre-drive
/// latch, an optional per-job completion signal, and a one-shot drive-panic fault. Cloned into the
/// writer thread at construction; the `Arc`/atomic/`Sender` fields make the clone cheap and the state
/// shared with the test. A real seam on the REAL write path — never a mock.
#[cfg(test)]
#[derive(Clone)]
pub(crate) struct WriterHook {
    /// The capture session (22a-s7/s9) active on the thread that constructed this hook, if any —
    /// entered once at the top of `writer_loop` for the dedicated writer thread's whole lifetime, so
    /// query-log/write-outcome events it emits are attributed to the test that built this lane.
    /// Populated by `Default::default()`, never by hand.
    pub(crate) capture_token: Option<crate::querylog_capture::CaptureToken>,
    /// If set, each submitting caller blocks immediately before activating its lifecycle handoff.
    pub(crate) pre_submission_hold: Option<Arc<Latch>>,
    /// If set, increments immediately before each real bounded-channel `try_send` call.
    pub(crate) try_send_invocations: Option<Arc<AtomicUsize>>,
    /// A ONE-SHOT panic on the submitting task, after the query is marked and before `try_send`.
    pub(crate) panic_before_send: Arc<std::sync::atomic::AtomicBool>,
    /// If set, each job records its `src` here at START (dequeued, counter already +1), so a test can
    /// assert FIFO start order.
    pub(crate) start_log: Option<Arc<std::sync::Mutex<Vec<String>>>>,
    /// If set, each job blocks at the START of processing (after the counter +1 and the start-log push)
    /// until the test opens the latch — used to hold a job "active" or to fill the submission queue
    /// behind a parked sentinel.
    pub(crate) entry_latch: Option<Arc<Latch>>,
    /// If set, each job blocks AFTER `begin_write_controlled` succeeds and BEFORE the drive begins — the
    /// precommit timeout test spins a live deadline to expiry here.
    pub(crate) pre_drive_latch: Option<Arc<Latch>>,
    /// If set, a `Dispatch` job blocks AFTER its terminal-control closure succeeds and BEFORE the
    /// opaque engine is entered (S3a-c Story 9). This is the only observable instant at which control
    /// is closed but no work has run, so it is where a test proves a cause can no longer be recorded.
    pub(crate) post_dispatch_close_latch: Option<Arc<Latch>>,
    /// If set, each job signals here at the very END of `process_job` — AFTER the in-flight count has
    /// been decremented, the terminal has been published, AND the definitive outcome event has been
    /// emitted (the tail order is: count -1 → send terminal → outcome event → this signal) — so a test
    /// can observe completion deterministically (e.g. the starvation probe, whose runtime cannot await
    /// a timer).
    pub(crate) completed: Option<std::sync::mpsc::Sender<()>>,
    /// A ONE-SHOT drive-panic fault: the first job to observe it `true` swaps it `false` and panics
    /// inside the caught body (before the drive), so exactly one job faults and a subsequent write runs
    /// clean (proving the sole writer thread survives).
    pub(crate) panic_at_drive: Arc<std::sync::atomic::AtomicBool>,
    /// The raw payload embedded in the one-shot injected writer panic. It is consumed before
    /// panicking so even an independently re-armed flag cannot reuse stale sensitive text.
    pub(crate) panic_payload: Option<Arc<str>>,
    /// A ONE-SHOT path-bearing storage error injected before the writer opens a transaction. Taking
    /// this value returns `ServerWriteError::Query(grax::Error::Storage(StorageError::Io(..)))`
    /// without running the drive or commit, leaving the store usable for the survival assertion.
    pub(crate) inject_storage_io: Option<Arc<str>>,
    /// If set, [`writer_loop`] sends here ONCE, at the very end of the real loop — after `recv` has
    /// returned disconnection and immediately before the function returns (Phase 5 Slice 20.2 S3p). A
    /// narrow, real-loop-exit observation for the `service::tests` clean-close proof; it never closes
    /// the channel, decides a join result, or substitutes for a real `JoinHandle::join()`.
    pub(crate) exited: Option<std::sync::mpsc::Sender<()>>,
    /// If set, `process_job` sends the Q19 arbitration edge event after each successful plain-write
    /// terminal-winning CAS (Phase 5 Slice 20.3-Q19). Events are sent only after the drive returns
    /// and the win token is inspected; never between edge 4 and storage's `inner.take`.
    pub(crate) q19_event: Option<std::sync::mpsc::Sender<Q19PlainArbitrationEvent>>,
    /// If set, each dequeued job enters this latch after `seal_terminal` succeeds but BEFORE
    /// `release_active` — the Q20 unwind-order proof parks the writer here to observe and force
    /// an outer panic. The gate is free at this point (write was released after catch_unwind).
    pub(crate) before_tail_latch: Option<Arc<Latch>>,
    /// ONE-SHOT outer panic after `before_tail_latch` — swapped false at first observation.
    /// When set, the writer thread panics OUTSIDE catch_unwind (after publisher is sealed),
    /// forcing the aggregate's generated field-drop order to run.
    pub(crate) panic_before_tail: Arc<std::sync::atomic::AtomicBool>,
    /// ONE-SHOT panic outside `catch_unwind` that leaves a job unsealed after its commit: in
    /// `process_job` ahead of its seal, in `process_batch` after the first member's.
    pub(crate) panic_before_seal: Arc<std::sync::atomic::AtomicBool>,
    /// ONE-SHOT panic in `process_batch`'s commit-entry loop, after its first win.
    pub(crate) panic_after_first_win: Arc<std::sync::atomic::AtomicBool>,
    /// Give the writer thread a subscriber that takes no event.
    pub(crate) mute_events: bool,
    /// Latch cloned into `after_write_drop_probe` of each dequeued owner (Q20).
    pub(crate) after_write_drop_latch: Option<Arc<Latch>>,
    /// Latch cloned into `after_publisher_drop_probe` of each dequeued owner (Q20).
    pub(crate) after_publisher_drop_latch: Option<Arc<Latch>>,
    /// If set, `process_batch` (write-coalescing Story 2) writes every Phase-1 survivor's own
    /// `QueryHandle` here, THEN parks at `pre_phase2_latch` -- immediately before Phase 2's shared
    /// commit-entry callback runs, with every survivor's registration still fully open. Gives a test
    /// deterministic access to real, registered query handles at the exact moment needed to inject
    /// multiple external causes (`ExecutionService::claim_query_cause_for_test`/`cancel_query`)
    /// before the stale-token scan or the `close_control` loop ever runs, so it can construct
    /// multiple-culprit scenarios without racing real wall-clock
    /// timing. `None` unless a survivor has a real (non-`UnregisteredHarness`) registration.
    pub(crate) pre_phase2_handles: Option<Arc<Mutex<Vec<crate::query_registry::QueryHandle>>>>,
    /// Blocks `process_batch` immediately after populating `pre_phase2_handles`, before Phase 2
    /// begins. Paired with it; see that field's doc.
    pub(crate) pre_phase2_latch: Option<Arc<Latch>>,
    /// Parks Phase 2 where it has closed every survivor's control and is about to refuse the commit.
    pub(crate) refused_commit_latch: Option<Arc<Latch>>,
    /// The time a group may run; `None` is no limit.
    pub(crate) group_time_budget: Option<Duration>,
    /// How close a member's deadline ends a group; `None` is [`group_deadline_margin`].
    pub(crate) group_deadline_margin: Option<Duration>,
    /// Groups rolled back whose members ran again.
    pub(crate) groups_run_again: Arc<AtomicUsize>,
    /// If set, a group blocks once its members are answered, before their query events are made.
    pub(crate) before_query_logs: Option<Arc<Latch>>,
    /// If set, `process_batch`'s Phase 1 loop parks here after EVERY member's own turn (success or
    /// an ordinary zero-delta failure; never after a poisoning break, which halts the loop
    /// immediately) -- BEFORE the next member's own admission check/drive begins. Every member
    /// after index 0 is already `Dequeued` (Q16a) from the moment `process_batch` builds its
    /// owners, well before Phase 1's sequential loop ever reaches that member's own turn -- this
    /// gives a test a deterministic window, once per member boundary, to cancel (or expire the
    /// deadline of) a LATER member's token from outside while an EARLIER member is still being
    /// processed, so Phase 1's own admission check (`owners[i].cancel.is_cancelled()`) genuinely
    /// fires for a real dequeued-but-not-yet-its-turn member, not a member never dequeued at all
    /// (which resolves via Q16a queue control before ever reaching a batch, see
    /// `write_coalescing_a_precancelled_submission_resolves_via_queue_control_not_the_batch`).
    pub(crate) between_phase1_members_latch: Option<Arc<Latch>>,
    /// If set, `process_batch` writes EVERY member's own `QueryHandle` here (`None` for a member
    /// with no real registration), indexed identically to arrival order, immediately after building
    /// `owners` and BEFORE Phase 1 begins -- unlike `pre_phase2_handles` (survivors only, published
    /// at the END of Phase 1), this covers every member from the very start, including ones Phase 1
    /// has not yet reached. Needed to act on a not-yet-processed member during a
    /// `between_phase1_members_latch` pause.
    pub(crate) all_member_handles:
        Option<Arc<Mutex<Vec<Option<crate::query_registry::QueryHandle>>>>>,
}

/// Hand-written (22a-s9) rather than derived: `Default::default()` must capture whatever capture
/// session is active on the CALLING thread via `CaptureToken::current()`, which `#[derive(Default)]`
/// cannot express. Every other field keeps its prior derived-default value.
#[cfg(test)]
impl Default for WriterHook {
    fn default() -> Self {
        WriterHook {
            capture_token: crate::querylog_capture::CaptureToken::current(),
            pre_submission_hold: None,
            try_send_invocations: None,
            panic_before_send: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            start_log: None,
            entry_latch: None,
            pre_drive_latch: None,
            post_dispatch_close_latch: None,
            completed: None,
            panic_at_drive: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            panic_payload: None,
            inject_storage_io: None,
            exited: None,
            q19_event: None,
            before_tail_latch: None,
            panic_before_tail: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            panic_before_seal: Arc::default(),
            panic_after_first_win: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            mute_events: false,
            after_write_drop_latch: None,
            after_publisher_drop_latch: None,
            pre_phase2_handles: None,
            pre_phase2_latch: None,
            refused_commit_latch: None,
            group_time_budget: None,
            group_deadline_margin: None,
            groups_run_again: Arc::new(AtomicUsize::new(0)),
            before_query_logs: None,
            between_phase1_members_latch: None,
            all_member_handles: None,
        }
    }
}

/// Passive observation of the Q16a edge that a `PlainWrite` job's `process_job` won (Phase 5 Slice
/// 20.3-Q19). Written only after a real successful CAS win token is validated; never authorizes or
/// influences CAS, controls, storage, or the publication tail.
#[cfg(test)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Q19PlainArbitrationEvent {
    PrecommitControl,
    CommitEntry,
    FinishDequeued,
    FinishCommitted,
}

#[cfg(test)]
impl WriterHook {
    fn on_entry(&self, src: &str) {
        if let Some(log) = &self.start_log {
            log.lock().unwrap().push(src.to_owned());
        }
        if let Some(latch) = &self.entry_latch {
            latch.enter();
        }
    }

    fn pre_drive(&self) {
        if let Some(latch) = &self.pre_drive_latch {
            latch.enter();
        }
    }

    fn post_dispatch_close(&self) {
        if let Some(latch) = &self.post_dispatch_close_latch {
            latch.enter();
        }
    }

    fn maybe_panic(&mut self) {
        if self.panic_at_drive.swap(false, Ordering::SeqCst) {
            let payload = self
                .panic_payload
                .take()
                .unwrap_or_else(|| Arc::from("no test payload supplied"));
            panic!("grax-server test: injected writer panic {payload}");
        }
    }

    fn maybe_inject_storage_io(&mut self) -> Result<(), ServerWriteError> {
        if let Some(path) = self.inject_storage_io.take() {
            let error = GraxError::from(StorageError::Io(path.to_string()));
            debug_assert_eq!(error.code(), ErrorCode::IoError);
            return Err(ServerWriteError::Query(error));
        }
        Ok(())
    }

    /// Signal per-job completion — called at the very end of `process_job`'s tail, AFTER the in-flight
    /// count is decremented, the terminal is published, and the definitive outcome event is emitted
    /// (in production a no-op branch).
    fn on_complete(&self) {
        if let Some(done) = &self.completed {
            let _ = done.send(());
        }
    }

    /// Emit a Q19 plain-write arbitration edge event after a real win token has been validated;
    /// never called between edge-4 CAS and storage's `inner.take`.
    #[cfg(test)]
    fn emit_q19(&self, event: Q19PlainArbitrationEvent) {
        if let Some(tx) = &self.q19_event {
            let _ = tx.send(event);
        }
    }

    fn before_seal(&self) {
        if self.panic_before_seal.swap(false, Ordering::SeqCst) {
            panic!("grax-server test: panic ahead of a seal");
        }
    }

    /// Called after `seal_terminal` and before the tail — parks the writer if `before_tail_latch`
    /// is set, then optionally fires an outer panic for the Q20 unwind-order proof.
    fn before_tail(&mut self) {
        if let Some(latch) = &self.before_tail_latch {
            latch.enter();
        }
        if self.panic_before_tail.swap(false, Ordering::SeqCst) {
            panic!("grax-server test: intentional outer panic after publisher seal (Q20 proof)");
        }
    }
}

/// A deterministic gate latch + RAII peak counter for the writer tests (mirrors the read executor's
/// `CapLatch`). Each job that reaches [`Latch::enter`] bumps `active` (recording `peak`), signals
/// `arrived`, then blocks on a condition-variable GATE (a job arriving AFTER `open()` proceeds
/// immediately). The RAII guard decrements `active` on release, so `peak` measures strictly the
/// simultaneously-parked jobs.
#[cfg(test)]
pub(crate) struct Latch {
    active: AtomicUsize,
    peak: AtomicUsize,
    arrived: std::sync::mpsc::Sender<()>,
    gate_open: std::sync::Mutex<bool>,
    gate_cv: std::sync::Condvar,
}

#[cfg(test)]
impl Latch {
    pub(crate) fn new(arrived: std::sync::mpsc::Sender<()>) -> Self {
        Latch {
            active: AtomicUsize::new(0),
            peak: AtomicUsize::new(0),
            arrived,
            gate_open: std::sync::Mutex::new(false),
            gate_cv: std::sync::Condvar::new(),
        }
    }

    fn enter(&self) {
        /// RAII: `active -= 1` on drop, so peak parked-concurrency is measured strictly while jobs are
        /// blocked here.
        struct ConcGuard<'a>(&'a Latch);
        impl Drop for ConcGuard<'_> {
            fn drop(&mut self) {
                self.0.active.fetch_sub(1, Ordering::SeqCst);
            }
        }

        let n = self.active.fetch_add(1, Ordering::SeqCst) + 1;
        self.peak.fetch_max(n, Ordering::SeqCst);
        let _guard = ConcGuard(self);
        let _ = self.arrived.send(());
        let mut open = self.gate_open.lock().unwrap();
        while !*open {
            open = self.gate_cv.wait(open).unwrap();
        }
        // `_guard` drops here → `active -= 1`.
    }

    pub(crate) fn open(&self) {
        *self.gate_open.lock().unwrap() = true;
        self.gate_cv.notify_all();
    }

    /// Re-arm (reset to closed) so the latch can be REUSED across a test's progressive-deadline retry
    /// loop. A caller MUST `rearm()` before each submission attempt (while no job is parked here — i.e.
    /// after the previous attempt's job has reached a terminal), so the next job PARKS at the latch
    /// (arrival → park → the test acts → `open()`) rather than sailing through an already-`open()`ed
    /// gate. Without this, a second attempt would find the gate pre-opened and race past the drive
    /// before the test could set up its barrier.
    pub(crate) fn rearm(&self) {
        *self.gate_open.lock().unwrap() = false;
    }

    pub(crate) fn peak(&self) -> usize {
        self.peak.load(Ordering::SeqCst)
    }
}

/// Test-only holds and observations on a [`WriteRecord`].
#[cfg(test)]
#[derive(Default)]
struct RecordHooks {
    /// In a queue-control winner, between taking the payload and publishing.
    queue_control: Option<Arc<Latch>>,
    /// In `turn_on_if_sealed`, between the count and the record going on.
    sizing: Option<Arc<Latch>>,
    /// After the record went on, outside its lock.
    after_turn_on: Option<Arc<Latch>>,
    snapshot_reached: Option<std::sync::mpsc::Sender<()>>,
    /// Each append and count notes how many writers this lifecycle still has registered.
    observed: Option<Lifecycle>,
    registered: Vec<usize>,
}

#[cfg(test)]
impl WriteRecord {
    fn hooks(&self) -> std::sync::MutexGuard<'_, RecordHooks> {
        self.hooks.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn hold(&self, pick: impl FnOnce(&RecordHooks) -> Option<Arc<Latch>>) {
        let latch = pick(&self.hooks());
        if let Some(latch) = latch {
            latch.enter();
        }
    }

    fn observe_registered(&self) {
        let mut hooks = self.hooks();
        if let Some(lifecycle) = &hooks.observed {
            let count = lifecycle.registered_work_count(crate::lifecycle::WorkClass::Writer);
            hooks.registered.push(count);
        }
    }
}

// ---- S3p code-review fix: `close()` survives a double-panicking join payload ----------------------

/// A narrow, direct unit test over [`WriterLaneInner::close`] (no queue, no `WriterHook`, no
/// `ExecutionService`) — the review finding this proves is entirely internal to `close()`'s handling of
/// `JoinHandle::join()`'s `Err` payload, so it needs neither a running writer loop nor a submitted job,
/// only a `JoinHandle` that is guaranteed to return `Err` with a specific adversarial payload shape.
#[cfg(test)]
mod phase5_tests {
    use super::*;

    // ---- 20.3-Q16a: writer-job arbitration central design lock -------------------------------------

    fn assert_arbiter_handle_traits<T: Clone + Send + Sync + 'static>() {}
    fn assert_win_token_traits<T: Send + 'static>() {}

    fn fresh(kind: WriterJobKind) -> WriterJobArbitration {
        WriterJobArbitration::new(kind)
    }

    fn assert_won(attempt: WriterJobArbitrationAttempt, expected: WriterJobTransition) {
        match attempt {
            WriterJobArbitrationAttempt::Won(win) => {
                assert_eq!(win.transition(), expected, "unexpected winning transition")
            }
            other => panic!("expected Won({expected:?}), got {other:?}"),
        }
    }

    fn assert_lost(attempt: WriterJobArbitrationAttempt, expected_observed: WriterJobPhase) {
        match attempt {
            WriterJobArbitrationAttempt::Lost { observed } => {
                assert_eq!(
                    observed, expected_observed,
                    "unexpected observed phase on loss"
                )
            }
            other => panic!("expected Lost{{observed: {expected_observed:?}}}, got {other:?}"),
        }
    }

    fn assert_not_applicable(
        attempt: WriterJobArbitrationAttempt,
        expected_kind: WriterJobKind,
        expected_observed: WriterJobPhase,
    ) {
        match attempt {
            WriterJobArbitrationAttempt::NotApplicable { kind, observed } => {
                assert_eq!(kind, expected_kind);
                assert_eq!(observed, expected_observed);
            }
            other => panic!(
                "expected NotApplicable{{kind: {expected_kind:?}, observed: {expected_observed:?}}}, \
                 got {other:?}"
            ),
        }
    }

    fn reach_queue_control_won(kind: WriterJobKind) -> WriterJobArbitration {
        let a = fresh(kind);
        assert_won(a.try_win_queue_control(), WriterJobTransition::QueueControl);
        assert_eq!(a.phase(), WriterJobPhase::QueueControlWon);
        a
    }

    fn reach_dequeued(kind: WriterJobKind) -> WriterJobArbitration {
        let a = fresh(kind);
        assert_won(a.try_win_dequeue(), WriterJobTransition::Dequeue);
        assert_eq!(a.phase(), WriterJobPhase::Dequeued);
        a
    }

    fn reach_precommit_control_won() -> WriterJobArbitration {
        let a = reach_dequeued(WriterJobKind::PlainWrite);
        assert_won(
            a.try_win_precommit_control(),
            WriterJobTransition::PrecommitControl,
        );
        assert_eq!(a.phase(), WriterJobPhase::PrecommitControlWon);
        a
    }

    fn reach_commit_entered() -> WriterJobArbitration {
        let a = reach_dequeued(WriterJobKind::PlainWrite);
        assert_won(a.try_win_commit_entry(), WriterJobTransition::CommitEntry);
        assert_eq!(a.phase(), WriterJobPhase::CommitEntered);
        a
    }

    fn reach_writer_finished_from_dequeued(kind: WriterJobKind) -> WriterJobArbitration {
        let a = reach_dequeued(kind);
        assert_won(a.try_finish_dequeued(), WriterJobTransition::FinishDequeued);
        assert_eq!(a.phase(), WriterJobPhase::WriterFinished);
        a
    }

    fn reach_writer_finished_from_commit() -> WriterJobArbitration {
        let a = reach_commit_entered();
        assert_won(
            a.try_finish_committed(),
            WriterJobTransition::FinishCommitted,
        );
        assert_eq!(a.phase(), WriterJobPhase::WriterFinished);
        a
    }

    /// The locked six-state/six-edge graph is exhaustive: every legal prefix reaches its exact
    /// state, and every other state/method combination loses or is denied without mutation.
    /// Beyond that, every
    /// contested frontier (queued race, the three-way dequeued frontier, duplicate commit-finish, and
    /// duplicate dispatch drain-finish) yields exactly one non-cloneable win token with the observed
    /// final phase matching that one winner. Q16b separately proves/publishes exactly one terminal from
    /// the winning tokens this test observes (the publisher tests below cover that half).
    #[test]
    fn writer_job_arbitration_enforces_locked_graph_and_single_winners() {
        // ---- 1. Static/thread-safety shape -----------------------------------------------------
        assert_arbiter_handle_traits::<WriterJobArbitration>();
        assert_win_token_traits::<WriterJobTransitionWin>();
        // `WriterJobTransitionWin`'s declaration derives neither `Clone` nor `Copy` — confirmed
        // by source review, not an unstable negative-trait check.

        // ---- 2. Exact legal-prefix transition table --------------------------------------------

        // Queued (fresh): every method's Won/Lost/NotApplicable result, for both kinds.
        for kind in [WriterJobKind::PlainWrite, WriterJobKind::Dispatch] {
            let a = fresh(kind);
            assert_eq!(a.phase(), WriterJobPhase::Queued);
            match kind {
                WriterJobKind::PlainWrite => {
                    assert_lost(a.try_win_precommit_control(), WriterJobPhase::Queued);
                    assert_lost(a.try_win_commit_entry(), WriterJobPhase::Queued);
                    assert_lost(a.try_finish_committed(), WriterJobPhase::Queued);
                }
                WriterJobKind::Dispatch => {
                    assert_not_applicable(
                        a.try_win_precommit_control(),
                        WriterJobKind::Dispatch,
                        WriterJobPhase::Queued,
                    );
                    assert_not_applicable(
                        a.try_win_commit_entry(),
                        WriterJobKind::Dispatch,
                        WriterJobPhase::Queued,
                    );
                    assert_not_applicable(
                        a.try_finish_committed(),
                        WriterJobKind::Dispatch,
                        WriterJobPhase::Queued,
                    );
                }
            }
            assert_lost(a.try_finish_dequeued(), WriterJobPhase::Queued);
            assert_eq!(
                a.phase(),
                WriterJobPhase::Queued,
                "observation-only losses never mutate"
            );
        }

        // QueueControlWon (absorbing): every method is a stale/duplicate no-op, for both kinds.
        for kind in [WriterJobKind::PlainWrite, WriterJobKind::Dispatch] {
            let a = reach_queue_control_won(kind);
            assert_lost(a.try_win_queue_control(), WriterJobPhase::QueueControlWon);
            assert_lost(a.try_win_dequeue(), WriterJobPhase::QueueControlWon);
            match kind {
                WriterJobKind::PlainWrite => {
                    assert_lost(
                        a.try_win_precommit_control(),
                        WriterJobPhase::QueueControlWon,
                    );
                    assert_lost(a.try_win_commit_entry(), WriterJobPhase::QueueControlWon);
                    assert_lost(a.try_finish_committed(), WriterJobPhase::QueueControlWon);
                }
                WriterJobKind::Dispatch => {
                    assert_not_applicable(
                        a.try_win_precommit_control(),
                        WriterJobKind::Dispatch,
                        WriterJobPhase::QueueControlWon,
                    );
                    assert_not_applicable(
                        a.try_win_commit_entry(),
                        WriterJobKind::Dispatch,
                        WriterJobPhase::QueueControlWon,
                    );
                    assert_not_applicable(
                        a.try_finish_committed(),
                        WriterJobKind::Dispatch,
                        WriterJobPhase::QueueControlWon,
                    );
                }
            }
            assert_lost(a.try_finish_dequeued(), WriterJobPhase::QueueControlWon);
            assert_eq!(a.phase(), WriterJobPhase::QueueControlWon);
        }

        // Dequeued: the three losing methods share one instance (none mutate on loss); the three
        // winning edges each need their own fresh Dequeued instance.
        for kind in [WriterJobKind::PlainWrite, WriterJobKind::Dispatch] {
            let a = reach_dequeued(kind);
            assert_lost(a.try_win_queue_control(), WriterJobPhase::Dequeued);
            assert_lost(a.try_win_dequeue(), WriterJobPhase::Dequeued);
            match kind {
                WriterJobKind::PlainWrite => {
                    assert_lost(a.try_finish_committed(), WriterJobPhase::Dequeued);
                }
                WriterJobKind::Dispatch => {
                    assert_not_applicable(
                        a.try_finish_committed(),
                        WriterJobKind::Dispatch,
                        WriterJobPhase::Dequeued,
                    );
                }
            }
            if kind == WriterJobKind::Dispatch {
                assert_not_applicable(
                    a.try_win_precommit_control(),
                    WriterJobKind::Dispatch,
                    WriterJobPhase::Dequeued,
                );
                assert_not_applicable(
                    a.try_win_commit_entry(),
                    WriterJobKind::Dispatch,
                    WriterJobPhase::Dequeued,
                );
            }
            assert_eq!(
                a.phase(),
                WriterJobPhase::Dequeued,
                "losing attempts never mutate"
            );
        }
        // The three winning edges from a fresh PlainWrite Dequeued, each on its own instance.
        let _ = reach_precommit_control_won();
        let _ = reach_commit_entered();
        let _ = reach_writer_finished_from_dequeued(WriterJobKind::PlainWrite);
        // Dispatch's sole winning Dequeued edge.
        let _ = reach_writer_finished_from_dequeued(WriterJobKind::Dispatch);

        // PrecommitControlWon (PlainWrite only, absorbing): every method is a stale/duplicate no-op.
        {
            let a = reach_precommit_control_won();
            assert_lost(
                a.try_win_queue_control(),
                WriterJobPhase::PrecommitControlWon,
            );
            assert_lost(a.try_win_dequeue(), WriterJobPhase::PrecommitControlWon);
            assert_lost(
                a.try_win_precommit_control(),
                WriterJobPhase::PrecommitControlWon,
            );
            assert_lost(
                a.try_win_commit_entry(),
                WriterJobPhase::PrecommitControlWon,
            );
            assert_lost(a.try_finish_dequeued(), WriterJobPhase::PrecommitControlWon);
            assert_lost(
                a.try_finish_committed(),
                WriterJobPhase::PrecommitControlWon,
            );
            assert_eq!(a.phase(), WriterJobPhase::PrecommitControlWon);
        }

        // CommitEntered (PlainWrite only): every method except the one legal finish edge is a
        // no-op/duplicate; the legal edge (tested on a separate fresh instance) wins.
        {
            let a = reach_commit_entered();
            assert_lost(a.try_win_queue_control(), WriterJobPhase::CommitEntered);
            assert_lost(a.try_win_dequeue(), WriterJobPhase::CommitEntered);
            assert_lost(a.try_win_precommit_control(), WriterJobPhase::CommitEntered);
            assert_lost(a.try_win_commit_entry(), WriterJobPhase::CommitEntered);
            assert_lost(a.try_finish_dequeued(), WriterJobPhase::CommitEntered);
            assert_eq!(
                a.phase(),
                WriterJobPhase::CommitEntered,
                "losing attempts never mutate"
            );
        }
        let _ = reach_writer_finished_from_commit();

        // WriterFinished (absorbing, both reachable paths and both kinds): every method is a
        // stale/duplicate no-op.
        for arbiter in [
            reach_writer_finished_from_dequeued(WriterJobKind::PlainWrite),
            reach_writer_finished_from_commit(),
            reach_writer_finished_from_dequeued(WriterJobKind::Dispatch),
        ] {
            let kind = match arbiter.phase() {
                WriterJobPhase::WriterFinished => arbiter.0.kind,
                other => panic!("expected WriterFinished, got {other:?}"),
            };
            assert_lost(
                arbiter.try_win_queue_control(),
                WriterJobPhase::WriterFinished,
            );
            assert_lost(arbiter.try_win_dequeue(), WriterJobPhase::WriterFinished);
            match kind {
                WriterJobKind::PlainWrite => {
                    assert_lost(
                        arbiter.try_win_precommit_control(),
                        WriterJobPhase::WriterFinished,
                    );
                    assert_lost(
                        arbiter.try_win_commit_entry(),
                        WriterJobPhase::WriterFinished,
                    );
                }
                WriterJobKind::Dispatch => {
                    assert_not_applicable(
                        arbiter.try_win_precommit_control(),
                        WriterJobKind::Dispatch,
                        WriterJobPhase::WriterFinished,
                    );
                    assert_not_applicable(
                        arbiter.try_win_commit_entry(),
                        WriterJobKind::Dispatch,
                        WriterJobPhase::WriterFinished,
                    );
                }
            }
            assert_lost(
                arbiter.try_finish_dequeued(),
                WriterJobPhase::WriterFinished,
            );
            match kind {
                WriterJobKind::PlainWrite => {
                    assert_lost(
                        arbiter.try_finish_committed(),
                        WriterJobPhase::WriterFinished,
                    );
                }
                WriterJobKind::Dispatch => {
                    assert_not_applicable(
                        arbiter.try_finish_committed(),
                        WriterJobKind::Dispatch,
                        WriterJobPhase::WriterFinished,
                    );
                }
            }
            assert_eq!(arbiter.phase(), WriterJobPhase::WriterFinished);
        }

        // ---- 3. Queued race: queue-control versus dequeue -------------------------------------
        const ROUNDS: usize = 200;
        for kind in [WriterJobKind::PlainWrite, WriterJobKind::Dispatch] {
            for _ in 0..ROUNDS {
                let arbiter = fresh(kind);
                let barrier = std::sync::Barrier::new(2);
                std::thread::scope(|scope| {
                    let queue_control = scope.spawn(|| {
                        barrier.wait();
                        arbiter.try_win_queue_control()
                    });
                    let dequeue = scope.spawn(|| {
                        barrier.wait();
                        arbiter.try_win_dequeue()
                    });
                    let queue_control =
                        queue_control.join().expect("queue-control thread panicked");
                    let dequeue = dequeue.join().expect("dequeue thread panicked");
                    let wins = [
                        matches!(queue_control, WriterJobArbitrationAttempt::Won(_)),
                        matches!(dequeue, WriterJobArbitrationAttempt::Won(_)),
                    ];
                    assert_eq!(
                        wins.iter().filter(|won| **won).count(),
                        1,
                        "exactly one of queue-control/dequeue must win: {queue_control:?} / {dequeue:?}"
                    );
                    match (queue_control, dequeue) {
                        (
                            WriterJobArbitrationAttempt::Won(_),
                            WriterJobArbitrationAttempt::Lost { observed },
                        ) => assert_eq!(observed, WriterJobPhase::QueueControlWon),
                        (
                            WriterJobArbitrationAttempt::Lost { observed },
                            WriterJobArbitrationAttempt::Won(_),
                        ) => assert_eq!(observed, WriterJobPhase::Dequeued),
                        other => panic!("unexpected race outcome pair: {other:?}"),
                    }
                });
                assert!(matches!(
                    arbiter.phase(),
                    WriterJobPhase::QueueControlWon | WriterJobPhase::Dequeued
                ));
            }
        }

        // ---- 4. Plain dequeued frontier race: precommit control vs. commit entry vs. finish ---
        for _ in 0..ROUNDS {
            let arbiter = reach_dequeued(WriterJobKind::PlainWrite);
            let barrier = std::sync::Barrier::new(3);
            std::thread::scope(|scope| {
                let precommit = scope.spawn(|| {
                    barrier.wait();
                    arbiter.try_win_precommit_control()
                });
                let commit = scope.spawn(|| {
                    barrier.wait();
                    arbiter.try_win_commit_entry()
                });
                let finish = scope.spawn(|| {
                    barrier.wait();
                    arbiter.try_finish_dequeued()
                });
                let results = [
                    precommit.join().expect("precommit thread panicked"),
                    commit.join().expect("commit thread panicked"),
                    finish.join().expect("finish thread panicked"),
                ];
                let mut winner: Option<WriterJobTransition> = None;
                for result in &results {
                    if let WriterJobArbitrationAttempt::Won(win) = result {
                        assert!(
                            winner.is_none(),
                            "more than one contender won this frontier: {results:?}"
                        );
                        winner = Some(win.transition());
                    }
                }
                let winner =
                    winner.unwrap_or_else(|| panic!("no contender won this frontier: {results:?}"));
                let expected_phase = match winner {
                    WriterJobTransition::PrecommitControl => WriterJobPhase::PrecommitControlWon,
                    WriterJobTransition::CommitEntry => WriterJobPhase::CommitEntered,
                    WriterJobTransition::FinishDequeued => WriterJobPhase::WriterFinished,
                    other => panic!("unexpected winning transition at this frontier: {other:?}"),
                };
                for result in &results {
                    if let WriterJobArbitrationAttempt::Lost { observed } = result {
                        assert_eq!(
                            *observed, expected_phase,
                            "a losing contender must observe the actual winner's phase"
                        );
                    }
                }
                assert_eq!(
                    arbiter.phase(),
                    expected_phase,
                    "final phase must exactly match the one winner"
                );
            });
        }

        // ---- 5. Commit-finish duplicate race ---------------------------------------------------
        for _ in 0..ROUNDS {
            let arbiter = reach_commit_entered();
            let barrier = std::sync::Barrier::new(2);
            std::thread::scope(|scope| {
                let first = scope.spawn(|| {
                    barrier.wait();
                    arbiter.try_finish_committed()
                });
                let second = scope.spawn(|| {
                    barrier.wait();
                    arbiter.try_finish_committed()
                });
                let first = first.join().expect("first finish thread panicked");
                let second = second.join().expect("second finish thread panicked");
                match (&first, &second) {
                    (
                        WriterJobArbitrationAttempt::Won(win),
                        WriterJobArbitrationAttempt::Lost { observed },
                    )
                    | (
                        WriterJobArbitrationAttempt::Lost { observed },
                        WriterJobArbitrationAttempt::Won(win),
                    ) => {
                        assert_eq!(win.transition(), WriterJobTransition::FinishCommitted);
                        assert_eq!(*observed, WriterJobPhase::WriterFinished);
                    }
                    _ => panic!(
                        "expected exactly one Won/Lost{{observed: WriterFinished}} pair: \
                         {first:?} / {second:?}"
                    ),
                }
            });
            assert_eq!(arbiter.phase(), WriterJobPhase::WriterFinished);
        }

        // ---- 6. Dispatch denial/drain duplicate race -------------------------------------------
        for _ in 0..ROUNDS {
            let arbiter = reach_dequeued(WriterJobKind::Dispatch);
            assert_not_applicable(
                arbiter.try_win_precommit_control(),
                WriterJobKind::Dispatch,
                WriterJobPhase::Dequeued,
            );
            assert_not_applicable(
                arbiter.try_win_commit_entry(),
                WriterJobKind::Dispatch,
                WriterJobPhase::Dequeued,
            );
            assert_not_applicable(
                arbiter.try_finish_committed(),
                WriterJobKind::Dispatch,
                WriterJobPhase::Dequeued,
            );
            let barrier = std::sync::Barrier::new(2);
            std::thread::scope(|scope| {
                let first = scope.spawn(|| {
                    barrier.wait();
                    arbiter.try_finish_dequeued()
                });
                let second = scope.spawn(|| {
                    barrier.wait();
                    arbiter.try_finish_dequeued()
                });
                let first = first.join().expect("first drain-finish thread panicked");
                let second = second.join().expect("second drain-finish thread panicked");
                match (&first, &second) {
                    (
                        WriterJobArbitrationAttempt::Won(win),
                        WriterJobArbitrationAttempt::Lost { observed },
                    )
                    | (
                        WriterJobArbitrationAttempt::Lost { observed },
                        WriterJobArbitrationAttempt::Won(win),
                    ) => {
                        assert_eq!(win.transition(), WriterJobTransition::FinishDequeued);
                        assert_eq!(*observed, WriterJobPhase::WriterFinished);
                    }
                    _ => panic!(
                        "expected exactly one Won/Lost{{observed: WriterFinished}} pair: \
                         {first:?} / {second:?}"
                    ),
                }
            });
            assert_eq!(arbiter.phase(), WriterJobPhase::WriterFinished);
        }

        // ---- 7. No global/static state: a fresh independent arbiter behaves normally -----------
        let independent = fresh(WriterJobKind::PlainWrite);
        assert_eq!(independent.phase(), WriterJobPhase::Queued);
        assert_won(independent.try_win_dequeue(), WriterJobTransition::Dequeue);
        assert_eq!(independent.phase(), WriterJobPhase::Dequeued);
    }

    /// A panic payload whose own destructor panics — the exact adversarial shape `std::panic::panic_any`
    /// permits (any `Send` type) and that the S3p review finding identified as capable of poisoning the
    /// `join` mutex if disposed of naively. Carries a value so the type is not trivially optimized away.
    struct PanickingDropPayload(#[allow(dead_code)] u32);

    impl Drop for PanickingDropPayload {
        fn drop(&mut self) {
            panic!("grax-server test: PanickingDropPayload's own Drop also panics");
        }
    }

    /// Build a bare [`WriterLane`] directly over a [`WriterLaneInner`] whose join handle is a real OS
    /// thread that panics via [`std::panic::panic_any`] with a [`PanickingDropPayload`] — the same
    /// whole-thread-panic shape `close()` must join, but without a submission queue or writer loop
    /// (neither is exercised by this test, and `close()`'s own doc'd lock discipline only ever touches
    /// `tx`/`join`, never the thread's own body).
    fn lane_with_panicking_drop_payload() -> WriterLane {
        let handle = std::thread::Builder::new()
            .name("grax-writer-test-panicking-drop".to_owned())
            .spawn(|| std::panic::panic_any(PanickingDropPayload(0)))
            .expect("spawn the test writer thread");
        let inner = WriterLaneInner {
            tx: Mutex::new(None),
            join: Mutex::new(WriterJoinState {
                handle: Some(handle),
                result: None,
            }),
            active: Arc::new(AtomicUsize::new(0)),
            record: Arc::default(),
            governor: MemoryGovernor::new(1 << 20),
            pre_submission_hold: None,
            try_send_invocations: None,
            panic_before_send: Arc::default(),
        };
        WriterLane {
            inner: Arc::new(inner),
        }
    }

    /// The S3p review fix (regression test): a whole-thread panic whose payload's own `Drop` ALSO panics
    /// must not poison `close()`/`join`'s invariant. Before the fix, the payload was dropped implicitly
    /// at the end of the `Err(_payload) => Err(WriterJoinError)` match arm — BEFORE `join_state.result`
    /// was assigned — so the payload's own panic would unwind out of `close()` while still holding the
    /// `join` mutex, leaving `join_state.result` unset; a second `close()` call would then find
    /// `handle: None` (already taken) and `result: None`, hitting the "unreachable" `.expect(..)` and
    /// panicking there too. This proves: (a) the first `close()` returns `Err(WriterJoinError)` cleanly
    /// (no hang, no propagated second panic), and (b) a second `close()` returns the SAME cached
    /// `Err(WriterJoinError)` without re-joining, re-panicking, or hanging.
    #[test]
    fn close_survives_a_join_payload_whose_own_drop_also_panics() {
        let lane = lane_with_panicking_drop_payload();

        let first = lane.close();
        assert_eq!(
            first,
            Err(WriterJoinError),
            "a double-panicking join payload must still surface the typed WriterJoinError"
        );

        let second = lane.close();
        assert_eq!(
            second,
            Err(WriterJoinError),
            "a second close() must return the cached result, not re-panic or hang"
        );
    }

    // ---- 20.3-Q16b: exactly-once writer terminal publisher -----------------------------------

    fn assert_clone_send_sync_static<T: Clone + Send + Sync + 'static>() {}
    fn assert_copy_send_sync_static<T: Copy + Send + Sync + 'static>() {}

    /// Unwrap a Q16a `Won(_)` attempt into its token, panicking with the actual attempt otherwise — a
    /// fresh-prefix helper local to the Q16b proof, never a fabricated/arbitrary-state token.
    fn expect_won(attempt: WriterJobArbitrationAttempt) -> WriterJobTransitionWin {
        match attempt {
            WriterJobArbitrationAttempt::Won(win) => win,
            other => panic!("expected a Q16a Won(_) transition, got {other:?}"),
        }
    }

    /// One real `Ok(_)` typed success candidate — an actual `ResolvedStatementOutcome`, not an error
    /// variant relabeled as success.
    fn success_candidate(governor: &grax_core::MemoryGovernor) -> WriterTerminalCandidate {
        Ok(ResolvedStatementOutcome {
            outcome: StatementOutcome::Write {
                columns: Vec::new(),
                rows: Vec::new(),
            },
            names: OwnedEntityNames::empty(governor),
        })
    }

    // `ResolvedStatementOutcome` (`resolver.rs`) does not derive
    // `Debug`, so every fallback arm below is spelled out instead of formatting the received value.
    fn assert_success_candidate_delivered(
        received: Result<WriterTerminalCandidate, oneshot::error::TryRecvError>,
    ) {
        match received {
            Ok(Ok(ResolvedStatementOutcome {
                outcome: StatementOutcome::Write { columns, rows },
                ..
            })) => {
                assert!(columns.is_empty());
                assert!(rows.is_empty());
            }
            Ok(Ok(ResolvedStatementOutcome { .. })) => panic!(
                "expected a StatementOutcome::Write success candidate, got a different \
                 StatementOutcome variant"
            ),
            Ok(Err(_)) => {
                panic!("expected the delivered success candidate, got an error candidate instead")
            }
            Err(e) => panic!("expected the delivered success candidate, got a TryRecvError: {e:?}"),
        }
    }

    /// The complete Q16b duplicate-publication proof:
    /// the exhaustive terminal-token filter (including a real `Ok(_)`/`Committed` row), phase-token
    /// rejection, a genuine Q16a completion race composed with the publisher's own single-flight race,
    /// response-loss independence, the final-inner `Drop` fallback, and fresh-object reuse — all without
    /// ever fabricating a second winning token.
    #[test]
    fn writer_terminal_publisher_singleflights_duplicate_completion() {
        // ---- 1. Static shape --------------------------------------------------------------------
        assert_clone_send_sync_static::<WriterTerminalPublisher>();
        assert_copy_send_sync_static::<WriterTerminalPublication>();
        assert_copy_send_sync_static::<WriterDefinitiveTerminal>();
        // Source review (not a runtime check): neither `WriterJobTransitionWin` nor
        // `WriterTerminalCandidate` derives `Clone`/`Copy`, so no publisher method can duplicate the
        // raw win token or the detailed candidate — only the payload-free
        // `WriterTerminalPublication`/`WriterDefinitiveTerminal` receipts are ever copied.

        let governor = grax_core::MemoryGovernor::new(1 << 20);

        // ---- 2. Terminal-token table, including a real success candidate ------------------------

        // QueueControl: an error candidate.
        {
            let arbiter = fresh(WriterJobKind::PlainWrite);
            let win = expect_won(arbiter.try_win_queue_control());
            let (tx, mut rx) = oneshot::channel::<WriterTerminalCandidate>();
            let publisher =
                WriterTerminalPublisher::from_winner(win, Err(ServerWriteError::Cancelled), tx)
                    .unwrap_or_else(|_| panic!("QueueControl must construct a publisher"));
            let before = publisher.definitive_terminal();
            assert_eq!(before.transition, WriterJobTransition::QueueControl);
            assert_eq!(
                before.status,
                WriterDefinitiveStatus::Failed(ErrorCode::Cancelled)
            );
            let receipt = publisher.publish();
            assert_eq!(
                receipt.terminal, before,
                "publish() must not alter the recorded terminal"
            );
            assert_eq!(receipt.delivery, WriterResponseDelivery::Delivered);
            assert!(matches!(
                rx.try_recv(),
                Ok(Err(ServerWriteError::Cancelled))
            ));
        }

        // PrecommitControl: the one real success candidate.
        {
            let arbiter = reach_dequeued(WriterJobKind::PlainWrite);
            let win = expect_won(arbiter.try_win_precommit_control());
            let (tx, mut rx) = oneshot::channel::<WriterTerminalCandidate>();
            let publisher =
                WriterTerminalPublisher::from_winner(win, success_candidate(&governor), tx)
                    .unwrap_or_else(|_| panic!("PrecommitControl must construct a publisher"));
            let before = publisher.definitive_terminal();
            assert_eq!(before.transition, WriterJobTransition::PrecommitControl);
            assert_eq!(before.status, WriterDefinitiveStatus::Committed);
            let receipt = publisher.publish();
            assert_eq!(
                receipt.terminal, before,
                "publish() must not alter the recorded terminal"
            );
            assert_eq!(receipt.delivery, WriterResponseDelivery::Delivered);
            assert_success_candidate_delivered(rx.try_recv());
        }

        // FinishDequeued: an error candidate.
        {
            let arbiter = reach_dequeued(WriterJobKind::Dispatch);
            let win = expect_won(arbiter.try_finish_dequeued());
            let (tx, mut rx) = oneshot::channel::<WriterTerminalCandidate>();
            let publisher =
                WriterTerminalPublisher::from_winner(win, Err(ServerWriteError::Internal), tx)
                    .unwrap_or_else(|_| panic!("FinishDequeued must construct a publisher"));
            let before = publisher.definitive_terminal();
            assert_eq!(before.transition, WriterJobTransition::FinishDequeued);
            assert_eq!(
                before.status,
                WriterDefinitiveStatus::Failed(ErrorCode::InternalError)
            );
            let receipt = publisher.publish();
            assert_eq!(
                receipt.terminal, before,
                "publish() must not alter the recorded terminal"
            );
            assert_eq!(receipt.delivery, WriterResponseDelivery::Delivered);
            assert!(matches!(rx.try_recv(), Ok(Err(ServerWriteError::Internal))));
        }

        // FinishCommitted: an error candidate — commit entry does not guarantee commit success.
        {
            let arbiter = reach_commit_entered();
            let win = expect_won(arbiter.try_finish_committed());
            let (tx, mut rx) = oneshot::channel::<WriterTerminalCandidate>();
            let publisher = WriterTerminalPublisher::from_winner(
                win,
                Err(ServerWriteError::AdmissionClosed),
                tx,
            )
            .unwrap_or_else(|_| panic!("FinishCommitted must construct a publisher"));
            let before = publisher.definitive_terminal();
            assert_eq!(before.transition, WriterJobTransition::FinishCommitted);
            assert_eq!(
                before.status,
                WriterDefinitiveStatus::Failed(ErrorCode::Busy)
            );
            let receipt = publisher.publish();
            assert_eq!(
                receipt.terminal, before,
                "publish() must not alter the recorded terminal"
            );
            assert_eq!(receipt.delivery, WriterResponseDelivery::Delivered);
            assert!(matches!(
                rx.try_recv(),
                Ok(Err(ServerWriteError::AdmissionClosed))
            ));
        }

        // ---- 3. Phase-token rejection -------------------------------------------------------------
        {
            let arbiter = fresh(WriterJobKind::PlainWrite);
            let win = expect_won(arbiter.try_win_dequeue());
            let (tx, mut rx) = oneshot::channel::<WriterTerminalCandidate>();
            let rejection =
                WriterTerminalPublisher::from_winner(win, Err(ServerWriteError::Cancelled), tx)
                    .err()
                    .expect("Dequeue is a phase-authority edge and must be rejected");
            assert!(matches!(
                rejection.win.transition(),
                WriterJobTransition::Dequeue
            ));
            assert!(matches!(
                rejection.candidate,
                Err(ServerWriteError::Cancelled)
            ));
            assert!(
                rx.try_recv().is_err(),
                "a rejected construction must not send a response"
            );
            // The returned sender/candidate remain live and usable — nothing was dropped or consumed
            // by the rejected call.
            let _ = rejection.respond.send(rejection.candidate);
            assert!(matches!(
                rx.try_recv(),
                Ok(Err(ServerWriteError::Cancelled))
            ));

            // Follow-up check: the rejected `from_winner` call never touched the Q16a atomic,
            // so this SAME arbiter (now legally `Dequeued`) must still construct a publisher normally
            // through its next legal edge, using a fresh terminal candidate — never a fabricated token.
            let finish_win = expect_won(arbiter.try_finish_dequeued());
            let (finish_tx, mut finish_rx) = oneshot::channel::<WriterTerminalCandidate>();
            let publisher = WriterTerminalPublisher::from_winner(
                finish_win,
                Err(ServerWriteError::WriteQueueFull),
                finish_tx,
            )
            .unwrap_or_else(|_| {
                panic!("FinishDequeued must still construct a publisher after a prior rejection")
            });
            let receipt = publisher.publish();
            assert_eq!(
                receipt.terminal.transition,
                WriterJobTransition::FinishDequeued
            );
            assert_eq!(receipt.delivery, WriterResponseDelivery::Delivered);
            assert!(matches!(
                finish_rx.try_recv(),
                Ok(Err(ServerWriteError::WriteQueueFull))
            ));
        }
        {
            let arbiter = reach_dequeued(WriterJobKind::PlainWrite);
            let win = expect_won(arbiter.try_win_commit_entry());
            let (tx, mut rx) = oneshot::channel::<WriterTerminalCandidate>();
            let rejection =
                WriterTerminalPublisher::from_winner(win, Err(ServerWriteError::Internal), tx)
                    .err()
                    .expect("CommitEntry is a phase-authority edge and must be rejected");
            assert!(matches!(
                rejection.win.transition(),
                WriterJobTransition::CommitEntry
            ));
            assert!(matches!(
                rejection.candidate,
                Err(ServerWriteError::Internal)
            ));
            assert!(
                rx.try_recv().is_err(),
                "a rejected construction must not send a response"
            );
            let _ = rejection.respond.send(rejection.candidate);
            assert!(matches!(rx.try_recv(), Ok(Err(ServerWriteError::Internal))));

            // Follow-up check: advance this SAME arbiter (now legally `CommitEntered`) through
            // its next legal edge with a fresh terminal candidate, proving the rejection above left the
            // Q16a atomic completely untouched.
            let finish_win = expect_won(arbiter.try_finish_committed());
            let (finish_tx, mut finish_rx) = oneshot::channel::<WriterTerminalCandidate>();
            let publisher = WriterTerminalPublisher::from_winner(
                finish_win,
                Err(ServerWriteError::DeadlineExceeded),
                finish_tx,
            )
            .unwrap_or_else(|_| {
                panic!("FinishCommitted must still construct a publisher after a prior rejection")
            });
            let receipt = publisher.publish();
            assert_eq!(
                receipt.terminal.transition,
                WriterJobTransition::FinishCommitted
            );
            assert_eq!(receipt.delivery, WriterResponseDelivery::Delivered);
            assert!(matches!(
                finish_rx.try_recv(),
                Ok(Err(ServerWriteError::DeadlineExceeded))
            ));
        }

        // ---- 4. Real duplicate-completion race, composed with the publisher's own race --------
        /// Which contender won one race round — tracked so the final receiver check can assert the
        /// EXACT winner-specific candidate was delivered, not merely "some error".
        #[derive(Clone, Copy)]
        enum RaceWinner {
            Precommit,
            Finish,
        }

        const ROUNDS: usize = 200;
        const CLONES: usize = 4;
        for _ in 0..ROUNDS {
            let arbiter = reach_dequeued(WriterJobKind::PlainWrite);
            // Both contenders build their own complete candidate BEFORE racing: each candidate is fixed
            // before the terminal-winning CAS is attempted — never conjured after the fact from
            // knowledge of who won.
            let precommit_candidate: WriterTerminalCandidate = Err(ServerWriteError::Cancelled);
            let finish_candidate: WriterTerminalCandidate = Err(ServerWriteError::Internal);
            let race_barrier = std::sync::Barrier::new(2);
            let (precommit_tx, mut precommit_rx) = oneshot::channel::<WriterTerminalCandidate>();
            let (finish_tx, mut finish_rx) = oneshot::channel::<WriterTerminalCandidate>();
            let (precommit_result, finish_result) = std::thread::scope(|scope| {
                let precommit = scope.spawn(|| {
                    race_barrier.wait();
                    arbiter.try_win_precommit_control()
                });
                let finish = scope.spawn(|| {
                    race_barrier.wait();
                    arbiter.try_finish_dequeued()
                });
                (
                    precommit.join().expect("precommit thread panicked"),
                    finish.join().expect("finish thread panicked"),
                )
            });

            // Exactly one contender wins this legal `Dequeued` frontier (Q16a's own theorem, reused —
            // not re-proved); the loser observes the winner's exact resulting phase. The loser settles
            // its own pre-built candidate/sender through its own real owner (dropped here) and never
            // reaches the publisher; only the winner's own candidate is ever handed to `from_winner`.
            let (winning_publisher, winner, mut expected_rx) =
                match (precommit_result, finish_result) {
                    (
                        WriterJobArbitrationAttempt::Won(win),
                        WriterJobArbitrationAttempt::Lost { observed },
                    ) => {
                        assert_eq!(observed, WriterJobPhase::PrecommitControlWon);
                        drop(finish_candidate);
                        drop(finish_tx);
                        assert!(
                            finish_rx.try_recv().is_err(),
                            "the losing candidate's channel must never receive a response"
                        );
                        let publisher = WriterTerminalPublisher::from_winner(
                            win,
                            precommit_candidate,
                            precommit_tx,
                        )
                        .unwrap_or_else(|_| panic!("PrecommitControl must construct a publisher"));
                        (publisher, RaceWinner::Precommit, precommit_rx)
                    }
                    (
                        WriterJobArbitrationAttempt::Lost { observed },
                        WriterJobArbitrationAttempt::Won(win),
                    ) => {
                        assert_eq!(observed, WriterJobPhase::WriterFinished);
                        drop(precommit_candidate);
                        drop(precommit_tx);
                        assert!(
                            precommit_rx.try_recv().is_err(),
                            "the losing candidate's channel must never receive a response"
                        );
                        let publisher =
                            WriterTerminalPublisher::from_winner(win, finish_candidate, finish_tx)
                                .unwrap_or_else(|_| {
                                    panic!("FinishDequeued must construct a publisher")
                                });
                        (publisher, RaceWinner::Finish, finish_rx)
                    }
                    other => panic!(
                        "expected exactly one Won/Lost pair from this Dequeued frontier: {other:?}"
                    ),
                };
            let expected_transition = match winner {
                RaceWinner::Precommit => WriterJobTransition::PrecommitControl,
                RaceWinner::Finish => WriterJobTransition::FinishDequeued,
            };

            // 5. The publisher's own race: clones single-flight `publish()` for the same sealed
            // candidate — never a second candidate selection.
            let clones: Vec<WriterTerminalPublisher> =
                (0..CLONES).map(|_| winning_publisher.clone()).collect();
            let publish_barrier = std::sync::Barrier::new(CLONES);
            let receipts: Vec<WriterTerminalPublication> = std::thread::scope(|scope| {
                let handles: Vec<_> = clones
                    .iter()
                    .map(|publisher| {
                        scope.spawn(|| {
                            publish_barrier.wait();
                            publisher.publish()
                        })
                    })
                    .collect();
                handles
                    .into_iter()
                    .map(|handle| handle.join().expect("publish thread panicked"))
                    .collect()
            });
            let first_receipt = receipts[0];
            for receipt in &receipts {
                assert_eq!(
                    *receipt, first_receipt,
                    "every clone must observe the identical cached receipt"
                );
            }
            assert_eq!(first_receipt.terminal.transition, expected_transition);
            assert_eq!(first_receipt.delivery, WriterResponseDelivery::Delivered);
            // The exact winner-specific candidate — never the loser's, never a generic "some error" —
            // must be the one delivered.
            match expected_rx.try_recv() {
                Ok(Err(error)) => match (winner, error) {
                    (RaceWinner::Precommit, ServerWriteError::Cancelled) => {}
                    (RaceWinner::Finish, ServerWriteError::Internal) => {}
                    (RaceWinner::Precommit, _) => panic!(
                        "expected the PrecommitControl winner's own Cancelled candidate, got a \
                         different ServerWriteError variant"
                    ),
                    (RaceWinner::Finish, _) => panic!(
                        "expected the FinishDequeued winner's own Internal candidate, got a \
                         different ServerWriteError variant"
                    ),
                },
                Ok(Ok(_)) => {
                    panic!("expected an error candidate, got the success candidate instead")
                }
                Err(e) => {
                    panic!("expected the one delivered error candidate, got a TryRecvError: {e:?}")
                }
            }
            assert!(
                expected_rx.try_recv().is_err(),
                "no second response can exist on a oneshot channel"
            );
        }

        // ---- 5. Response-loss independence -------------------------------------------------------
        {
            let arbiter = fresh(WriterJobKind::Dispatch);
            let win = expect_won(arbiter.try_win_queue_control());
            let (tx, rx) = oneshot::channel::<WriterTerminalCandidate>();
            drop(rx); // the receiver is gone before any publication attempt.
            let publisher =
                WriterTerminalPublisher::from_winner(win, Err(ServerWriteError::Panicked), tx)
                    .unwrap_or_else(|_| panic!("QueueControl must construct a publisher"));
            let before = publisher.definitive_terminal();

            let clones: Vec<WriterTerminalPublisher> =
                (0..CLONES).map(|_| publisher.clone()).collect();
            let barrier = std::sync::Barrier::new(CLONES);
            let receipts: Vec<WriterTerminalPublication> = std::thread::scope(|scope| {
                let handles: Vec<_> = clones
                    .iter()
                    .map(|p| {
                        scope.spawn(|| {
                            barrier.wait();
                            p.publish()
                        })
                    })
                    .collect();
                handles
                    .into_iter()
                    .map(|handle| handle.join().expect("publish thread panicked"))
                    .collect()
            });
            let first_receipt = receipts[0];
            for receipt in &receipts {
                assert_eq!(
                    *receipt, first_receipt,
                    "every clone must observe the identical cached receipt"
                );
            }
            assert_eq!(
                first_receipt.delivery,
                WriterResponseDelivery::ReceiverDropped
            );
            assert_eq!(
                first_receipt.terminal, before,
                "a lost receiver must never change the recorded terminal"
            );
            let after = publisher.definitive_terminal();
            assert_eq!(
                after, before,
                "the internal terminal record must be exactly unchanged across the race"
            );
        }

        // ---- 6. Last-handle fallback --------------------------------------------------------------
        {
            let arbiter = reach_commit_entered();
            let win = expect_won(arbiter.try_finish_committed());
            let (tx, mut rx) = oneshot::channel::<WriterTerminalCandidate>();
            let publisher =
                WriterTerminalPublisher::from_winner(win, success_candidate(&governor), tx)
                    .unwrap_or_else(|_| panic!("FinishCommitted must construct a publisher"));
            let before = publisher.definitive_terminal();
            assert_eq!(before.transition, WriterJobTransition::FinishCommitted);
            assert_eq!(before.status, WriterDefinitiveStatus::Committed);

            drop(publisher); // the last handle — inner `Drop` must finish the pending publication.

            assert_success_candidate_delivered(rx.try_recv());
            assert!(
                rx.try_recv().is_err(),
                "no second response can exist after the Drop fallback"
            );
        }

        // ---- 7. Fresh-object reuse: no global/static publication state ---------------------------
        {
            let arbiter = fresh(WriterJobKind::Dispatch);
            let win = expect_won(arbiter.try_win_queue_control());
            let (tx, mut rx) = oneshot::channel::<WriterTerminalCandidate>();
            let publisher =
                WriterTerminalPublisher::from_winner(win, Err(ServerWriteError::Cancelled), tx)
                    .unwrap_or_else(|_| {
                        panic!(
                            "a fresh independent arbiter must still construct a publisher normally"
                        )
                    });
            let receipt = publisher.publish();
            assert_eq!(
                receipt.terminal.transition,
                WriterJobTransition::QueueControl
            );
            assert_eq!(receipt.delivery, WriterResponseDelivery::Delivered);
            assert!(matches!(
                rx.try_recv(),
                Ok(Err(ServerWriteError::Cancelled))
            ));
        }
    }
}

#[cfg(test)]
mod write_record_tests {
    use super::*;

    use std::future::Future;
    use std::pin::Pin;
    use std::sync::mpsc::{self, Receiver};
    use std::task::{Context, Poll, Waker};
    use std::time::{Duration, Instant};

    use grax_testkit::{TemporaryCleanupAuthority, TemporaryDatabaseTarget};

    use crate::hosted::bounded;
    use crate::lifecycle::{
        ShutdownActions, ShutdownCoordinator, ShutdownReport, ShutdownStatus, WorkClass,
    };
    use crate::querylog_capture::{
        begin_session, CaptureSession, TARGET_KEY, TARGET_QUERYLOG, TARGET_WRITE_OUTCOME,
    };
    use crate::service::{QueryMode, QueryOutcome};
    use crate::ExecutionService;

    const BOUND: Duration = Duration::from_secs(10);

    type Write = Pin<Box<dyn Future<Output = Result<(), ErrorCode>> + Send>>;

    /// A latch that is opened when this is dropped, and the signal that someone reached it.
    struct Hold {
        latch: Arc<Latch>,
        arrived: Receiver<()>,
    }

    impl Hold {
        fn new() -> Self {
            let (tx, arrived) = mpsc::channel();
            Hold {
                latch: Arc::new(Latch::new(tx)),
                arrived,
            }
        }

        fn share(&self) -> Option<Arc<Latch>> {
            Some(Arc::clone(&self.latch))
        }

        fn wait(&self) {
            self.arrived
                .recv_timeout(BOUND)
                .expect("the hold is reached");
        }

        fn open(&self) {
            self.latch.open();
        }

        /// Declared after the service, so it opens before the service's drop joins the writer.
        fn opener(&self) -> Hold {
            Hold {
                latch: Arc::clone(&self.latch),
                arrived: mpsc::channel().1,
            }
        }
    }

    impl Drop for Hold {
        fn drop(&mut self) {
            self.latch.open();
        }
    }

    struct ReleaseCommit(grax_storage::FaultPlan);

    impl Drop for ReleaseCommit {
        fn drop(&mut self) {
            self.0.release_blocked_commit();
        }
    }

    struct Scratch(TemporaryCleanupAuthority);

    impl Scratch {
        fn create(tag: &str) -> (Self, Database, grax_storage::FaultPlan) {
            let cleanup = TemporaryCleanupAuthority::new(
                TemporaryDatabaseTarget::reserve(&format!("write-record-{tag}"))
                    .expect("reserve temporary database"),
            );
            let plan = grax_storage::FaultPlan::new();
            let storage = grax_storage::Database::create_with_fault_plan_for_test(
                cleanup.path().expect("reserved path"),
                plan.clone(),
            )
            .expect("create storage");
            let db = Database::from_storage_for_test(storage).expect("wrap storage");
            (Scratch(cleanup), db, plan)
        }
    }

    impl Drop for Scratch {
        fn drop(&mut self) {
            let cleaned = self.0.checked_cleanup();
            if !std::thread::panicking() {
                cleaned.expect("clean up");
            }
        }
    }

    fn config(queue: usize, batch: usize) -> ServerConfig {
        ServerConfig {
            max_write_queue_depth: queue,
            max_write_batch_size: batch,
            ..ServerConfig::default()
        }
    }

    fn poll_once(write: &mut Write) -> Poll<Result<(), ErrorCode>> {
        write.as_mut().poll(&mut Context::from_waker(Waker::noop()))
    }

    fn unpolled_write(service: &Arc<ExecutionService>, id: &'static str) -> Write {
        unpolled(service, id, "CREATE (:L)".to_owned())
    }

    fn unpolled(service: &Arc<ExecutionService>, id: &'static str, statement: String) -> Write {
        let service = Arc::clone(service);
        Box::pin(async move {
            let mut lane = None;
            service
                .execute_query(
                    QueryMode::Write,
                    statement,
                    HashMap::new(),
                    Some(id),
                    &mut lane,
                )
                .await
                .map(drop)
                .map_err(|error| error.code())
        })
    }

    /// Register and enqueue one write.
    fn write(service: &Arc<ExecutionService>, id: &'static str) -> Write {
        let mut write = unpolled_write(service, id);
        assert!(poll_once(&mut write).is_pending(), "{id} is queued");
        write
    }

    fn finish(write: Write) -> Result<(), ErrorCode> {
        tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("runtime")
            .block_on(write)
    }

    fn shut_down(service: &Arc<ExecutionService>) -> std::thread::JoinHandle<ShutdownReport> {
        let service = Arc::clone(service);
        std::thread::spawn(move || {
            let silent = tracing::subscriber::NoSubscriber::default();
            tracing::subscriber::with_default(silent, || service.shutdown());
            service.shutdown_coordinator().project_shutdown_report()
        })
    }

    fn wait_for_writers(service: &ExecutionService, count: usize) {
        let lifecycle = service.shutdown_coordinator().lifecycle();
        let deadline = Instant::now() + BOUND;
        while lifecycle.registered_work_count(WorkClass::Writer) != count {
            assert!(Instant::now() < deadline, "writers still registered");
            std::thread::yield_now();
        }
    }

    /// Note, at each append and count, how many writers are still registered.
    fn observe(service: &ExecutionService) -> Arc<WriteRecord> {
        let record = service.write_record_for_test();
        record.hooks().observed = Some(service.shutdown_coordinator().lifecycle());
        record
    }

    fn entry(id: &str, code: Option<ErrorCode>, delivered: bool) -> AwaitedWrite {
        AwaitedWrite {
            request_id: Some(id.into()),
            status: if code.is_some() {
                WriteStatus::Failed
            } else {
                WriteStatus::Committed
            },
            code,
            delivered,
        }
    }

    fn cancelled(id: &str, delivered: bool) -> AwaitedWrite {
        entry(id, Some(ServerWriteError::Cancelled.code()), delivered)
    }

    fn writes(report: &ShutdownReport) -> &WritesAtShutdown {
        report.writes_at_shutdown().expect("the record was on")
    }

    #[test]
    fn the_deadline_margin_of_a_group_grows_with_what_it_has_taken() {
        let ms = Duration::from_millis;
        assert_eq!(super::group_deadline_margin(ms(1)), ms(2));
        assert_eq!(super::group_deadline_margin(ms(200)), ms(50));
    }

    /// A commit that returns an error may or may not be durable, so none of its members runs
    /// again. A member that failed alone before it keeps its own error.
    #[test]
    fn a_shared_commit_that_fails_is_never_run_again() {
        bounded(|| {
            let (_scratch, db, plan) = Scratch::create("failed-shared-commit");
            let first = Hold::new();
            let hook = WriterHook {
                entry_latch: first.share(),
                mute_events: true,
                ..WriterHook::default()
            };
            let service = ExecutionService::start_hosted_with_writer_hook(db, config(4, 4), hook)
                .expect("start");
            let _open_first = first.opener();

            let s = write(&service, "s");
            first.wait();
            let a = write(&service, "a");
            let caller = Arc::clone(&service);
            let mut refused: Write = Box::pin(async move {
                let mut lane = None;
                caller
                    .execute_query(
                        QueryMode::Write,
                        "CREATE (c:L) WITH c MATCH (c:L) RETURN c LIMIT $missing".to_owned(),
                        HashMap::new(),
                        Some("refused"),
                        &mut lane,
                    )
                    .await
                    .map(drop)
                    .map_err(|error| error.code())
            });
            assert!(poll_once(&mut refused).is_pending());
            let b = write(&service, "b");
            // The first commit is the held writer's own; the second is the group's.
            plan.arm_blocked_commit();
            first.open();
            plan.wait_until_blocked_commit_arrived();
            plan.arm_next_commit_failure_with_status(
                grax_storage::FaultStatusKind::Io,
                "IO error: injected".to_owned(),
            );
            plan.release_blocked_commit();

            assert_eq!(finish(s), Ok(()));
            assert_eq!(finish(a), Err(ErrorCode::IoError));
            assert_eq!(finish(refused), Err(ErrorCode::UnknownParameter));
            assert_eq!(finish(b), Err(ErrorCode::IoError));
            assert_eq!(service.active_writes(), 0);
        });
    }

    #[test]
    fn writes_whose_shared_commit_applied_and_failed_are_each_told_the_outcome_is_unknown() {
        bounded(|| {
            let (_scratch, db, plan) = Scratch::create("unknown-batch");
            let first = Hold::new();
            let before_commit = Hold::new();
            let members = Arc::new(Mutex::new(Vec::new()));
            let hook = WriterHook {
                entry_latch: first.share(),
                pre_phase2_latch: before_commit.share(),
                all_member_handles: Some(Arc::clone(&members)),
                mute_events: true,
                ..WriterHook::default()
            };
            let run_again = Arc::clone(&hook.groups_run_again);
            let service = ExecutionService::start_hosted_with_writer_hook(db, config(3, 3), hook)
                .expect("start");
            let _open_first = first.opener();
            let _open_before_commit = before_commit.opener();

            let alone = write(&service, "alone");
            first.wait();
            let (a, b) = (write(&service, "a"), write(&service, "b"));
            first.open();
            assert_eq!(finish(alone), Ok(()));
            before_commit.wait();
            plan.arm_after_commit_failure();
            plan.arm_blocked_commit();
            let _release = ReleaseCommit(plan.clone());
            before_commit.open();
            plan.wait_until_blocked_commit_arrived();
            let record = service.write_record_for_test();
            let shutdown = shut_down(&service);
            wait_until_recording(&record);
            plan.release_blocked_commit();

            assert_eq!(finish(a), Err(ErrorCode::OutcomeUnknown));
            assert_eq!(finish(b), Err(ErrorCode::OutcomeUnknown));
            assert_eq!(members.lock().unwrap().len(), 2, "the two shared a commit");
            assert_eq!(run_again.load(Ordering::SeqCst), 0, "neither is run again");
            let report = shutdown.join().expect("shutdown");
            let unknown = |id: &str| AwaitedWrite {
                request_id: Some(id.into()),
                status: WriteStatus::Unknown,
                code: Some(ErrorCode::OutcomeUnknown),
                delivered: true,
            };
            assert_eq!(writes(&report).entries(), [unknown("a"), unknown("b")]);
        });
    }

    // ---- a writer that stops without a result --------------------------------------------------

    /// How many `:L` nodes are stored.
    fn stored(service: &Arc<ExecutionService>) -> usize {
        tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("runtime")
            .block_on(async {
                let mut lane = None;
                let outcome = service
                    .execute_query(
                        QueryMode::Read,
                        "MATCH (n:L) RETURN n".to_owned(),
                        HashMap::new(),
                        None,
                        &mut lane,
                    )
                    .await
                    .expect("read");
                let QueryOutcome::Read(mut rows) = outcome else {
                    panic!("a read")
                };
                let mut count = 0;
                while let Some(batch) = rows.next_batch().await.expect("batch") {
                    count += batch.rows().len();
                }
                count
            })
    }

    /// The `write_outcome` events of one request, as `status code delivered`.
    fn outcome_events(capture: &CaptureSession, id: &str) -> Vec<String> {
        capture
            .events()
            .iter()
            .filter(|event| event[TARGET_KEY] == TARGET_WRITE_OUTCOME && event["request_id"] == id)
            .map(|event| {
                let (status, code) = (&event["status"], &event["code"]);
                format!("{status} {code} {}", event["delivered"])
            })
            .collect()
    }

    const UNKNOWN_SENT: &str = "unknown Some(OutcomeUnknown) true";
    const UNKNOWN_LOST: &str = "unknown Some(OutcomeUnknown) false";
    const PANICKED_SENT: &str = "failed Some(InternalError) true";

    /// Arms one panic on one side of the engine's commit.
    fn panic_at_commit(plan: &grax_storage::FaultPlan, after: bool) {
        if after {
            plan.arm_after_commit_panic();
        } else {
            plan.configure_panic_at_durability_stage("ahead of the commit");
            plan.arm_panic_at_durability_stage();
        }
    }

    // ---- the query events of a group ------------------------------------------------------------

    /// The query events of one request, as `status error_kind`.
    fn query_events(capture: &CaptureSession, id: &str) -> Vec<String> {
        capture
            .events()
            .iter()
            .filter(|event| event[TARGET_KEY] == TARGET_QUERYLOG && event["request_id"] == id)
            .map(|event| {
                let kind = event.get("error_kind").map_or("-", String::as_str);
                format!("{} {kind}", event["status"])
            })
            .collect()
    }

    /// A service whose first write, `s`, is held, so that those queued behind it share a commit.
    fn held_group(
        db: Database,
        mut hook: WriterHook,
    ) -> (Arc<ExecutionService>, Hold, Write, Receiver<()>) {
        let first = Hold::new();
        let (completed, done) = mpsc::channel();
        hook.entry_latch = first.share();
        hook.completed = Some(completed);
        let service =
            ExecutionService::start_hosted_with_writer_hook(db, config(4, 4), hook).expect("start");
        let s = write(&service, "s");
        first.wait();
        (service, first, s, done)
    }

    /// Wait until the writer is done with `writes` of them, their events made.
    fn done_with(done: &Receiver<()>, writes: usize) {
        for _ in 0..writes {
            done.recv_timeout(BOUND).expect("a write is done with");
        }
    }

    #[test]
    fn a_grouped_write_is_answered_before_its_query_event_and_the_event_holds_the_commit() {
        bounded(|| {
            let capture = begin_session();
            let (_scratch, db, plan) = Scratch::create("event-after-answer");
            let storage = db.clone();
            let (before_commit, before_events) = (Hold::new(), Hold::new());
            let hook = WriterHook {
                pre_phase2_latch: before_commit.share(),
                before_query_logs: before_events.share(),
                ..WriterHook::default()
            };
            let (service, first, s, done) = held_group(db, hook);
            let (_first, _commit, _events) = (
                first.opener(),
                before_commit.opener(),
                before_events.opener(),
            );
            let (a, b) = (write(&service, "a"), write(&service, "b"));
            first.open();
            assert_eq!(finish(s), Ok(()));
            before_commit.wait();
            plan.arm_blocked_commit();
            let _release = ReleaseCommit(plan.clone());
            before_commit.open();
            plan.wait_until_blocked_commit_arrived();
            let held = Duration::from_millis(100);
            std::thread::sleep(held);
            plan.release_blocked_commit();

            before_events.wait();
            assert_eq!(finish(a), Ok(()));
            assert_eq!(finish(b), Ok(()));
            assert_eq!(query_events(&capture, "a"), [""; 0]);
            assert_eq!(outcome_events(&capture, "a").len(), 1);
            drop(storage.storage().begin_write().expect("the lane is free"));
            before_events.open();
            done_with(&done, 3);

            for id in ["a", "b"] {
                assert_eq!(query_events(&capture, id), ["ok -"]);
            }
            let events = capture.events();
            for event in events
                .iter()
                .filter(|event| event[TARGET_KEY] == TARGET_QUERYLOG && event["request_id"] != "s")
            {
                let took: u128 = event["duration_us"].parse().expect("a number");
                assert!(took >= held.as_micros(), "{event:?}");
            }
        });
    }

    /// A shared commit that fails, or that may have happened: one event for each statement, with
    /// the statement's own status.
    #[test]
    fn a_group_whose_commit_fails_makes_one_event_for_each_statement() {
        bounded(|| {
            for applied in [false, true] {
                let capture = begin_session();
                let (_scratch, db, plan) = Scratch::create("events-failed-commit");
                let before_commit = Hold::new();
                let hook = WriterHook {
                    pre_phase2_latch: before_commit.share(),
                    ..WriterHook::default()
                };
                let (service, first, s, done) = held_group(db, hook);
                let (_first, _commit) = (first.opener(), before_commit.opener());
                let a = write(&service, "a");
                let caller = Arc::clone(&service);
                let mut refused: Write = Box::pin(async move {
                    let mut lane = None;
                    let statement = "CREATE (c:L) WITH c MATCH (c:L) RETURN c LIMIT $missing";
                    caller
                        .execute_query(
                            QueryMode::Write,
                            statement.to_owned(),
                            HashMap::new(),
                            Some("refused"),
                            &mut lane,
                        )
                        .await
                        .map(drop)
                        .map_err(|error| error.code())
                });
                assert!(poll_once(&mut refused).is_pending());
                first.open();
                assert_eq!(finish(s), Ok(()));
                before_commit.wait();
                if applied {
                    plan.arm_after_commit_failure();
                } else {
                    plan.arm_next_commit_failure_with_status(
                        grax_storage::FaultStatusKind::Io,
                        "IO error: injected".to_owned(),
                    );
                }
                before_commit.open();
                assert!(finish(a).is_err());
                assert_eq!(finish(refused), Err(ErrorCode::UnknownParameter));
                done_with(&done, 3);
                assert_eq!(query_events(&capture, "a"), ["ok -"]);
                assert_eq!(
                    query_events(&capture, "refused"),
                    ["error unknown_parameter"]
                );
            }
        });
    }

    /// A client that goes while its group waits to commit: the commit is refused and the other
    /// member runs again. Each statement has one event.
    #[test]
    fn a_group_that_runs_again_makes_one_event_for_each_statement() {
        bounded(|| {
            let capture = begin_session();
            let (_scratch, db, _plan) = Scratch::create("events-run-again");
            let before_commit = Hold::new();
            let hook = WriterHook {
                pre_phase2_latch: before_commit.share(),
                ..WriterHook::default()
            };
            let run_again = Arc::clone(&hook.groups_run_again);
            let (service, first, s, done) = held_group(db, hook);
            let (_first, _commit) = (first.opener(), before_commit.opener());
            let (a, b) = (write(&service, "a"), write(&service, "b"));
            first.open();
            assert_eq!(finish(s), Ok(()));
            before_commit.wait();
            drop(b);
            before_commit.open();
            assert_eq!(finish(a), Ok(()));
            done_with(&done, 3);
            assert_eq!(run_again.load(Ordering::SeqCst), 1);
            for id in ["a", "b"] {
                assert_eq!(query_events(&capture, id), ["ok -"], "{id}");
            }
        });
    }

    /// A member that panics rolls the group back; a panic at the commit ends it. Either way each
    /// statement has one event.
    #[test]
    fn a_group_that_panics_makes_one_event_for_each_statement() {
        const PANICKED: &str = "error producer_panicked";
        bounded(|| {
            for at_commit in [false, true] {
                let capture = begin_session();
                let (_scratch, db, plan) = Scratch::create("events-panic");
                let between = Hold::new();
                let hook = WriterHook {
                    between_phase1_members_latch: between.share(),
                    ..WriterHook::default()
                };
                let panic_at_drive = Arc::clone(&hook.panic_at_drive);
                let (service, first, s, done) = held_group(db, hook);
                let (_first, _between) = (first.opener(), between.opener());
                let (a, b) = (write(&service, "a"), write(&service, "b"));
                first.open();
                assert_eq!(finish(s), Ok(()));
                between.wait();
                if at_commit {
                    panic_at_commit(&plan, false);
                } else {
                    panic_at_drive.store(true, Ordering::SeqCst);
                }
                between.open();
                let expected = if at_commit {
                    assert!(finish(a).is_err());
                    [PANICKED, PANICKED]
                } else {
                    assert_eq!(finish(a), Ok(()));
                    ["ok -", PANICKED]
                };
                assert!(finish(b).is_err());
                done_with(&done, 3);
                assert_eq!(query_events(&capture, "a"), [expected[0]]);
                assert_eq!(query_events(&capture, "b"), [expected[1]]);
            }
        });
    }

    /// The group's other events are made, its members run again, and the next write is answered.
    #[test]
    fn a_panic_while_an_event_is_made_loses_that_event_alone() {
        bounded(|| {
            for rolled_back in [false, true] {
                let capture = begin_session();
                let (_scratch, db, _plan) = Scratch::create("events-lost");
                let between = Hold::new();
                let hook = WriterHook {
                    between_phase1_members_latch: between.share(),
                    ..WriterHook::default()
                };
                let panic_at_drive = Arc::clone(&hook.panic_at_drive);
                let (service, first, s, done) = held_group(db, hook);
                let (_first, _between) = (first.opener(), between.opener());
                let (a, b) = (write(&service, "a"), write(&service, "b"));
                first.open();
                assert_eq!(finish(s), Ok(()));
                between.wait();
                panic_at_drive.store(rolled_back, Ordering::SeqCst);
                // `a`'s event, or after a rollback `b`'s panic event.
                capture.panic_on_next_query_event();
                let reported = crate::panic_hook::reported_panics();
                between.open();
                assert_eq!(finish(a), Ok(()));
                assert_eq!(finish(b).is_err(), rolled_back);
                assert_eq!(finish(write(&service, "c")), Ok(()));
                done_with(&done, 4);
                assert_eq!(crate::panic_hook::reported_panics(), reported);
                let (lost, made) = if rolled_back { ("b", "a") } else { ("a", "b") };
                assert_eq!(query_events(&capture, lost), [""; 0]);
                assert_eq!(query_events(&capture, made), ["ok -"]);
                assert_eq!(query_events(&capture, "c"), ["ok -"]);
            }
        });
    }

    /// Only a statement up to the bound waits for its group to end to have its event.
    #[test]
    fn a_long_statement_has_its_event_before_its_group_ends() {
        bounded(|| {
            let capture = begin_session();
            let (_scratch, db, _plan) = Scratch::create("events-long");
            let before_commit = Hold::new();
            let hook = WriterHook {
                pre_phase2_latch: before_commit.share(),
                ..WriterHook::default()
            };
            let (service, first, s, done) = held_group(db, hook);
            let (_first, _commit) = (first.opener(), before_commit.opener());
            let sized = |id: &'static str, bytes: usize| {
                let around = "CREATE (:L {p: ''})".len();
                let statement = format!("CREATE (:L {{p: '{}'}})", "x".repeat(bytes - around));
                let mut write = unpolled(&service, id, statement);
                assert!(poll_once(&mut write).is_pending());
                write
            };
            let kept = sized("kept", super::KEPT_PLAN_STATEMENT_BYTES);
            let long = sized("long", super::KEPT_PLAN_STATEMENT_BYTES + 1);
            first.open();
            assert_eq!(finish(s), Ok(()));
            before_commit.wait();
            assert_eq!(query_events(&capture, "kept"), [""; 0]);
            assert_eq!(query_events(&capture, "long"), ["ok -"]);
            before_commit.open();
            assert_eq!(finish(kept), Ok(()));
            assert_eq!(finish(long), Ok(()));
            done_with(&done, 3);
            assert_eq!(query_events(&capture, "kept"), ["ok -"]);
            assert_eq!(query_events(&capture, "long"), ["ok -"]);
        });
    }

    #[test]
    fn a_caught_panic_is_unknown_only_once_the_commit_had_begun() {
        bounded(|| {
            for (after, code, event, nodes) in [
                (true, ErrorCode::OutcomeUnknown, UNKNOWN_SENT, 1),
                (false, ErrorCode::InternalError, PANICKED_SENT, 0),
            ] {
                let capture = begin_session();
                let (_scratch, db, plan) = Scratch::create("caught-panic");
                let service = ExecutionService::start_hosted_with_writer_hook(
                    db,
                    config(1, 1),
                    WriterHook::default(),
                )
                .expect("start");

                panic_at_commit(&plan, after);
                assert_eq!(finish(write(&service, "a")), Err(code), "after: {after}");
                wait_for_writers(&service, 0);
                assert_eq!(outcome_events(&capture, "a"), [event]);
                assert_eq!(stored(&service), nodes, "after: {after}");
            }
        });
    }

    #[test]
    fn a_member_left_out_of_a_shared_commit_keeps_its_own_outcome() {
        bounded(|| {
            for (after, code, event) in [
                (true, ErrorCode::OutcomeUnknown, UNKNOWN_SENT),
                (false, ErrorCode::InternalError, PANICKED_SENT),
            ] {
                let capture = begin_session();
                let (_scratch, db, plan) = Scratch::create("left-out");
                let first = Hold::new();
                let between = Hold::new();
                let before_commit = Hold::new();
                let hook = WriterHook {
                    entry_latch: first.share(),
                    pre_phase2_latch: before_commit.share(),
                    ..WriterHook::default()
                };
                let mut hook = hook;
                let service = {
                    hook.between_phase1_members_latch = between.share();
                    ExecutionService::start_hosted_with_writer_hook(db, config(4, 4), hook)
                        .expect("start")
                };
                let _open_first = first.opener();
                let _open_between = between.opener();
                let _open_before_commit = before_commit.opener();

                let alone = write(&service, "alone");
                first.wait();
                let (a, b, c) = (
                    write(&service, "a"),
                    write(&service, "b"),
                    write(&service, "c"),
                );
                first.open();
                assert_eq!(finish(alone), Ok(()));
                between.wait();
                // Cancels `b` ahead of its turn.
                drop(b);
                between.open();
                before_commit.wait();
                panic_at_commit(&plan, after);
                before_commit.open();

                assert_eq!(finish(a), Err(code), "after: {after}");
                assert_eq!(finish(c), Err(code), "after: {after}");
                wait_for_writers(&service, 0);
                assert_eq!(outcome_events(&capture, "a"), [event]);
                assert_eq!(outcome_events(&capture, "c"), [event]);
                assert_eq!(
                    outcome_events(&capture, "b"),
                    ["failed Some(Cancelled) false"]
                );
            }
        });
    }

    /// A group whose commit is refused at its entry runs its other members again, each judged by
    /// its own commit.
    #[test]
    fn a_member_run_again_is_judged_by_its_own_commit() {
        bounded(|| {
            for (after, stops, code, event) in [
                (true, false, ErrorCode::OutcomeUnknown, UNKNOWN_SENT),
                (false, false, ErrorCode::InternalError, PANICKED_SENT),
                (true, true, ErrorCode::OutcomeUnknown, UNKNOWN_LOST),
            ] {
                let capture = begin_session();
                let (_scratch, db, plan) = Scratch::create("run-again");
                let first = Hold::new();
                let before_commit = Hold::new();
                let hook = WriterHook {
                    entry_latch: first.share(),
                    pre_phase2_latch: before_commit.share(),
                    ..WriterHook::default()
                };
                let panic_before_seal = Arc::clone(&hook.panic_before_seal);
                let service =
                    ExecutionService::start_hosted_with_writer_hook(db, config(4, 4), hook)
                        .expect("start");
                let _open_first = first.opener();
                let _open_before_commit = before_commit.opener();

                let alone = write(&service, "alone");
                first.wait();
                let (a, b, c) = (
                    write(&service, "a"),
                    write(&service, "b"),
                    write(&service, "c"),
                );
                first.open();
                assert_eq!(finish(alone), Ok(()));
                before_commit.wait();
                // Cancels `b` after its statement, so the group's commit is refused.
                drop(b);
                if stops {
                    panic_before_seal.store(true, Ordering::SeqCst);
                } else {
                    panic_at_commit(&plan, after);
                }
                before_commit.open();

                assert_eq!(finish(a), Err(code), "after: {after}, stops: {stops}");
                let (next, next_events) = if stops {
                    (Err(ErrorCode::InternalError), Vec::new())
                } else {
                    (Ok(()), vec!["committed None true".to_owned()])
                };
                assert_eq!(finish(c), next, "after: {after}, stops: {stops}");
                wait_for_writers(&service, 0);
                assert_eq!(outcome_events(&capture, "a"), [event]);
                assert_eq!(outcome_events(&capture, "c"), next_events);
                assert_eq!(
                    outcome_events(&capture, "b"),
                    ["failed Some(Cancelled) false"]
                );
                if !stops {
                    assert_eq!(stored(&service), 2 + usize::from(after));
                }
            }
        });
    }

    #[test]
    fn a_thread_that_stops_after_a_commit_leaves_its_unsealed_job_unknown() {
        bounded(|| {
            let capture = begin_session();
            let (_scratch, db, _plan) = Scratch::create("stops-unsealed");
            let first = Hold::new();
            let hook = WriterHook {
                entry_latch: first.share(),
                ..WriterHook::default()
            };
            hook.panic_before_seal.store(true, Ordering::SeqCst);
            let service = ExecutionService::start_hosted_with_writer_hook(db, config(1, 1), hook)
                .expect("start");
            let _open_first = first.opener();

            let a = write(&service, "a");
            first.wait();
            let queued = write(&service, "queued");
            first.open();

            assert_eq!(finish(a), Err(ErrorCode::OutcomeUnknown));
            assert_eq!(finish(queued), Err(ErrorCode::InternalError));
            wait_for_writers(&service, 0);
            assert_eq!(outcome_events(&capture, "a"), [UNKNOWN_LOST]);
            assert_eq!(outcome_events(&capture, "queued"), [""; 0]);
            assert_eq!(stored(&service), 1);
        });
    }

    #[test]
    fn a_thread_that_stops_amid_a_shared_commits_seals_changes_no_sealed_result() {
        bounded(|| {
            let capture = begin_session();
            let (_scratch, db, _plan) = Scratch::create("stops-amid-seals");
            let first = Hold::new();
            let before_commit = Hold::new();
            let record_on = Hold::new();
            let hook = WriterHook {
                entry_latch: first.share(),
                pre_phase2_latch: before_commit.share(),
                ..WriterHook::default()
            };
            let panic_before_seal = Arc::clone(&hook.panic_before_seal);
            let service = ExecutionService::start_hosted_with_writer_hook(db, config(3, 3), hook)
                .expect("start");
            let _open_first = first.opener();
            let _open_before_commit = before_commit.opener();
            let _open_record_on = record_on.opener();
            let record = observe(&service);
            record.hooks().after_turn_on = record_on.share();

            let alone = write(&service, "alone");
            first.wait();
            let (a, b) = (write(&service, "a"), write(&service, "b"));
            first.open();
            assert_eq!(finish(alone), Ok(()));
            before_commit.wait();
            let shutdown = shut_down(&service);
            record_on.wait();
            panic_before_seal.store(true, Ordering::SeqCst);
            before_commit.open();

            assert_eq!(finish(a), Ok(()));
            assert_eq!(finish(b), Err(ErrorCode::OutcomeUnknown));
            wait_for_writers(&service, 0);
            record_on.open();
            let report = shutdown.join().expect("shutdown");

            assert_eq!(
                writes(&report),
                &WritesAtShutdown {
                    entries: vec![entry("a", None, true)],
                    unpublished: 1,
                }
            );
            // Sealed, so published by its drop; only the tail, never reached, logs a member's outcome.
            assert_eq!(outcome_events(&capture, "a"), [""; 0]);
            assert_eq!(outcome_events(&capture, "b"), [UNKNOWN_LOST]);
        });
    }

    /// Panics on every event it is given.
    struct PanicOnOutcome(Arc<std::sync::atomic::AtomicBool>);

    impl tracing::Subscriber for PanicOnOutcome {
        fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
            metadata.target() == "grax_server::write_outcome"
        }

        fn event(&self, _event: &tracing::Event<'_>) {
            self.0.store(true, Ordering::SeqCst);
            std::panic::panic_any(PanicsOnDrop);
        }

        fn new_span(&self, _span: &tracing::span::Attributes<'_>) -> tracing::span::Id {
            tracing::span::Id::from_u64(1)
        }

        fn record(&self, _span: &tracing::span::Id, _values: &tracing::span::Record<'_>) {}
        fn record_follows_from(&self, _span: &tracing::span::Id, _follows: &tracing::span::Id) {}
        fn enter(&self, _span: &tracing::span::Id) {}
        fn exit(&self, _span: &tracing::span::Id) {}
    }

    /// The lost write's event is logged during an unwind, where a second panic would end the
    /// process.
    #[test]
    fn a_log_that_panics_on_a_lost_write_leaves_it_counted() {
        bounded(|| {
            let (_scratch, db, _plan) = Scratch::create("panicking-log");
            let commit_mark = CommitMark::default();
            {
                let _watching = watch_commits(vec![commit_mark.clone()]);
                db.storage()
                    .begin_write()
                    .and_then(|txn| txn.commit())
                    .expect("commit");
            }
            let record = Arc::new(WriteRecord::default());
            *record.state.lock().unwrap() = Some(Recording::new(1));
            let logged = Arc::default();
            let subscriber = PanicOnOutcome(Arc::clone(&logged));

            let unwound = tracing::subscriber::with_default(subscriber, || {
                catch_unwind(AssertUnwindSafe(|| {
                    let _lost = Unpublished::new(&record, &commit_mark, &None);
                    panic!("grax-server test: unwind with a write unpublished");
                }))
            });

            assert!(unwound.is_err());
            assert!(logged.load(Ordering::SeqCst), "the event was attempted");
            let (writes, _) = record.snapshot().expect("on");
            assert_eq!(writes.unpublished(), 1);
        });
    }

    fn wait_until_recording(record: &WriteRecord) {
        let deadline = Instant::now() + BOUND;
        while record.snapshot().is_none() {
            assert!(Instant::now() < deadline, "the record was not turned on");
            std::thread::yield_now();
        }
    }

    #[test]
    fn writes_sharing_a_commit_on_a_store_that_takes_none_are_each_told_so() {
        bounded(|| {
            let (_scratch, db, plan) = Scratch::create("refused-batch");
            let first = Hold::new();
            let members = Arc::new(Mutex::new(Vec::new()));
            let hook = WriterHook {
                entry_latch: first.share(),
                all_member_handles: Some(Arc::clone(&members)),
                mute_events: true,
                ..WriterHook::default()
            };
            let service = ExecutionService::start_hosted_with_writer_hook(db, config(3, 3), hook)
                .expect("start");
            let _open_first = first.opener();

            let failing = write(&service, "failing");
            first.wait();
            let (a, b) = (write(&service, "a"), write(&service, "b"));
            plan.arm_next_commit_failure_with_status(
                grax_storage::FaultStatusKind::Io,
                "IO error: No space left on device".to_owned(),
            );
            first.open();

            assert_eq!(finish(failing), Err(ErrorCode::IoError));
            assert_eq!(finish(a), Err(ErrorCode::StorageUnavailable));
            assert_eq!(finish(b), Err(ErrorCode::StorageUnavailable));
            assert_eq!(members.lock().unwrap().len(), 2, "the two shared a commit");
        });
    }

    #[test]
    fn every_write_awaited_at_shutdown_is_recorded() {
        bounded(|| {
            let (_scratch, db, plan) = Scratch::create("awaited");
            let first = Hold::new();
            let before_commit = Hold::new();
            let hook = WriterHook {
                entry_latch: first.share(),
                pre_phase2_latch: before_commit.share(),
                mute_events: true,
                ..WriterHook::default()
            };
            let service = ExecutionService::start_hosted_with_writer_hook(db, config(3, 3), hook)
                .expect("start");
            let _open_first = first.opener();
            let _open_before_commit = before_commit.opener();
            let _release = ReleaseCommit(plan.clone());

            // `s` is published before the record is on, so it is not listed.
            let s = write(&service, "s");
            first.wait();
            let (a, b, c) = (
                write(&service, "a"),
                write(&service, "b"),
                write(&service, "c"),
            );
            first.open();
            assert_eq!(finish(s), Ok(()));
            before_commit.wait();
            plan.arm_blocked_commit();
            before_commit.open();
            plan.wait_until_blocked_commit_arrived();
            let (d, e, f) = (
                write(&service, "d"),
                write(&service, "e"),
                write(&service, "f"),
            );
            assert_eq!(
                finish(unpolled_write(&service, "g")),
                Err(ServerWriteError::WriteQueueFull.code())
            );
            drop(c);

            let shutdown = shut_down(&service);
            let code = ServerWriteError::Cancelled.code();
            assert_eq!(finish(d), Err(code));
            assert_eq!(finish(e), Err(code));
            assert_eq!(finish(f), Err(code));
            plan.release_blocked_commit();
            assert_eq!(finish(a), Ok(()));
            assert_eq!(finish(b), Ok(()));
            let report = shutdown.join().expect("shutdown");

            assert_eq!(report.status(), ShutdownStatus::Stopped);
            assert_eq!(
                writes(&report),
                &WritesAtShutdown {
                    // The newest was cancelled first.
                    entries: vec![
                        cancelled("f", true),
                        cancelled("e", true),
                        cancelled("d", true),
                        entry("a", None, true),
                        entry("b", None, true),
                        entry("c", None, false),
                    ],
                    unpublished: 0,
                }
            );
        });
    }

    #[test]
    fn cancel_winners_paused_before_publishing_are_recorded() {
        bounded(|| {
            let (_scratch, db, _plan) = Scratch::create("paused-winners");
            let at_entry = Hold::new();
            let winners = Hold::new();
            let (completed_tx, completed) = mpsc::channel();
            let hook = WriterHook {
                entry_latch: at_entry.share(),
                completed: Some(completed_tx),
                ..WriterHook::default()
            };
            // A queue of two and a batch of one: less than the four writers registered below.
            let service = ExecutionService::start_hosted_with_writer_hook(db, config(2, 1), hook)
                .expect("start");
            let _open_at_entry = at_entry.opener();
            let _open_winners = winners.opener();
            let record = observe(&service);
            record.hooks().queue_control = winners.share();

            let s = write(&service, "s");
            at_entry.wait();
            let a = write(&service, "a");
            let drop_a = std::thread::spawn(move || drop(a));
            winners.wait();
            at_entry.open();
            assert_eq!(finish(s), Ok(()));
            completed.recv_timeout(BOUND).expect("s is done");
            at_entry.latch.rearm();
            let b = write(&service, "b");
            at_entry.wait();
            let c = write(&service, "c");
            let drop_c = std::thread::spawn(move || drop(c));
            winners.wait();
            let d = write(&service, "d");
            record.hooks().queue_control = None;

            let shutdown = shut_down(&service);
            let code = ServerWriteError::Cancelled.code();
            assert_eq!(finish(d), Err(code));
            winners.open();
            drop_a.join().expect("a's canceller");
            drop_c.join().expect("c's canceller");
            at_entry.open();
            assert_eq!(finish(b), Err(code));
            let report = shutdown.join().expect("shutdown");

            let mut entries = writes(&report).entries.clone();
            entries.sort_by(|x, y| x.request_id.cmp(&y.request_id));
            assert_eq!(
                entries,
                vec![
                    cancelled("a", false),
                    cancelled("b", true),
                    cancelled("c", false),
                    cancelled("d", true),
                ]
            );
            assert_eq!(writes(&report).unpublished(), 0);
        });
    }

    #[test]
    fn a_writer_unwind_counts_the_unpublished_writes() {
        bounded(|| {
            let (_scratch, db, _plan) = Scratch::create("unwind");
            let first = Hold::new();
            let before_commit = Hold::new();
            let record_on = Hold::new();
            let hook = WriterHook {
                entry_latch: first.share(),
                pre_phase2_latch: before_commit.share(),
                ..WriterHook::default()
            };
            hook.panic_after_first_win.store(true, Ordering::SeqCst);
            let service = ExecutionService::start_hosted_with_writer_hook(db, config(16, 8), hook)
                .expect("start");
            let _open_first = first.opener();
            let _open_before_commit = before_commit.opener();
            let _open_record_on = record_on.opener();
            let record = observe(&service);
            record.hooks().after_turn_on = record_on.share();

            let s = write(&service, "s");
            first.wait();
            let (a, b) = (write(&service, "a"), write(&service, "b"));
            first.open();
            assert_eq!(finish(s), Ok(()));
            before_commit.wait();
            let c = write(&service, "c");

            // Shutdown is held before it cancels anything, so `c` is still queued at the unwind.
            let shutdown = shut_down(&service);
            record_on.wait();
            before_commit.open();
            let code = ServerWriteError::Internal.code();
            assert_eq!(finish(a), Err(code));
            assert_eq!(finish(b), Err(code));
            assert_eq!(finish(c), Err(code));
            wait_for_writers(&service, 0);
            record_on.open();
            let report = shutdown.join().expect("shutdown");

            assert_eq!(report.status(), ShutdownStatus::Failed);
            assert_eq!(
                writes(&report),
                &WritesAtShutdown {
                    entries: Vec::new(),
                    unpublished: 3,
                }
            );
            // Each was counted while its own registration was still held.
            assert_eq!(record.hooks().registered, vec![3, 2, 1]);
        });
    }

    #[test]
    fn a_drop_fallback_publication_is_recorded_once() {
        bounded(|| {
            let (_scratch, db, _plan) = Scratch::create("fallback");
            let sealed = Hold::new();
            let record_on = Hold::new();
            let hook = WriterHook {
                before_tail_latch: sealed.share(),
                ..WriterHook::default()
            };
            hook.panic_before_tail.store(true, Ordering::SeqCst);
            let service = ExecutionService::start_hosted_with_writer_hook(db, config(16, 8), hook)
                .expect("start");
            let _open_sealed = sealed.opener();
            let _open_record_on = record_on.opener();
            let record = observe(&service);
            record.hooks().after_turn_on = record_on.share();

            let a = write(&service, "a");
            sealed.wait();
            let shutdown = shut_down(&service);
            record_on.wait();
            sealed.open();
            assert_eq!(finish(a), Ok(()));
            wait_for_writers(&service, 0);
            record_on.open();
            let report = shutdown.join().expect("shutdown");

            assert_eq!(
                writes(&report),
                &WritesAtShutdown {
                    entries: vec![entry("a", None, true)],
                    unpublished: 0,
                }
            );
            // Appended while the job's registration was still held.
            assert_eq!(record.hooks().registered, vec![1]);
        });
    }

    #[test]
    fn a_write_refused_at_the_seal_is_not_counted_as_unpublished() {
        bounded(|| {
            let (_scratch, db, _plan) = Scratch::create("refused-at-seal");
            let before_submission = Hold::new();
            let record_on = Hold::new();
            let hook = WriterHook {
                pre_submission_hold: before_submission.share(),
                ..WriterHook::default()
            };
            let service = ExecutionService::start_hosted_with_writer_hook(db, config(16, 8), hook)
                .expect("start");
            let _open_before_submission = before_submission.opener();
            let _open_record_on = record_on.opener();
            let record = observe(&service);
            record.hooks().after_turn_on = record_on.share();

            let a = unpolled_write(&service, "a");
            let submitter = std::thread::spawn(move || finish(a));
            before_submission.wait();
            let shutdown = shut_down(&service);
            record_on.wait();
            before_submission.open();
            assert_eq!(
                submitter.join().expect("submitter"),
                Err(ServerWriteError::AdmissionClosed.code())
            );
            record_on.open();
            let report = shutdown.join().expect("shutdown");

            assert_eq!(writes(&report), &WritesAtShutdown::default());
        });
    }

    #[test]
    fn a_write_the_lane_does_not_take_is_not_counted_as_unpublished() {
        bounded(|| {
            let (_scratch, db, _plan) = Scratch::create("not-taken");
            let at_entry = Hold::new();
            let hook = WriterHook {
                entry_latch: at_entry.share(),
                ..WriterHook::default()
            };
            let guard = Arc::new(db.try_claim_service(0).expect("claim"));
            let lane = WriterLane::new_with_hook(db, &config(1, 1), guard, hook).expect("lane");
            let _open_at_entry = at_entry.opener();
            let record = lane.write_record();
            *record.state.lock().unwrap() = Some(Recording::new(4));
            let submit = |lane: &WriterLane| -> Write {
                let lane = lane.clone();
                Box::pin(async move {
                    lane.execute_write(
                        "CREATE (:L)".to_owned(),
                        HashMap::new(),
                        CancellationToken::new(),
                        None,
                    )
                    .await
                    .map(drop)
                    .map_err(|error| error.code())
                })
            };

            let mut running = submit(&lane);
            assert!(poll_once(&mut running).is_pending());
            at_entry.wait();
            let mut queued = submit(&lane);
            assert!(poll_once(&mut queued).is_pending());
            assert_eq!(
                finish(submit(&lane)),
                Err(ServerWriteError::WriteQueueFull.code())
            );
            at_entry.open();
            assert_eq!(finish(running), Ok(()));
            assert_eq!(finish(queued), Ok(()));
            assert_eq!(lane.close(), Ok(()));
            assert_eq!(
                finish(submit(&lane)),
                Err(ServerWriteError::Internal.code())
            );

            let (recorded, _) = record.snapshot().expect("on");
            assert_eq!(recorded.unpublished(), 0);
            assert_eq!(recorded.entries().len(), 2);
        });
    }

    #[test]
    fn only_a_sealed_hosted_run_has_a_write_record() {
        bounded(|| {
            let record = WriteRecord::default();
            record.turn_on_if_sealed(&Lifecycle::new());
            assert_eq!(record.snapshot(), None, "not sealed");

            let (_scratch, db, _plan) = Scratch::create("embedded");
            let embedded =
                ExecutionService::start(db, ServerConfig::default()).expect("embedded start");
            let report = shut_down(&embedded).join().expect("shutdown");
            assert_eq!(report.writes_at_shutdown(), None);

            let (_scratch, db, _plan) = Scratch::create("hosted-idle");
            let hosted = ExecutionService::start_hosted_with_writer_hook(
                db,
                ServerConfig::default(),
                WriterHook::default(),
            )
            .expect("hosted start");
            let report = shut_down(&hosted).join().expect("shutdown");
            assert_eq!(
                report.writes_at_shutdown(),
                Some(&WritesAtShutdown::default())
            );

            *record.state.lock().unwrap() = Some(Recording::new(0));
            record.append(cancelled("x", true));
            record.append(cancelled("y", true));
            assert_eq!(record.snapshot(), Some((WritesAtShutdown::default(), 2)));
        });
    }

    #[test]
    fn a_published_writer_still_registered_is_counted_but_not_listed() {
        bounded(|| {
            let (_scratch, db, _plan) = Scratch::create("published-registered");
            let at_entry = Hold::new();
            let published = Hold::new();
            let hook = WriterHook {
                entry_latch: at_entry.share(),
                after_publisher_drop_latch: published.share(),
                mute_events: true,
                ..WriterHook::default()
            };
            let service = ExecutionService::start_hosted_with_writer_hook(db, config(1, 1), hook)
                .expect("start");
            let _open_at_entry = at_entry.opener();
            let _open_published = published.opener();

            let s = write(&service, "s");
            at_entry.open();
            published.wait();
            assert_eq!(finish(s), Ok(()));
            let d = write(&service, "d");
            let lifecycle = service.shutdown_coordinator().lifecycle();
            assert_eq!(lifecycle.registered_work_count(WorkClass::Writer), 2);
            let shutdown = shut_down(&service);
            assert_eq!(finish(d), Err(ServerWriteError::Cancelled.code()));
            published.open();
            let report = shutdown.join().expect("shutdown");

            assert_eq!(report.status(), ShutdownStatus::Stopped);
            assert_eq!(
                writes(&report),
                &WritesAtShutdown {
                    entries: vec![cancelled("d", true)],
                    unpublished: 0,
                }
            );
        });
    }

    struct PanicOnWake;

    impl std::task::Wake for PanicOnWake {
        fn wake(self: Arc<Self>) {
            panic!("grax-server test: the receiver's waker panics");
        }
    }

    #[test]
    fn a_publication_that_unwinds_is_counted_as_unpublished() {
        bounded(|| {
            let capture = begin_session();
            let (_scratch, db, _plan) = Scratch::create("panicking-waker");
            let at_entry = Hold::new();
            let record_on = Hold::new();
            let hook = WriterHook {
                entry_latch: at_entry.share(),
                ..WriterHook::default()
            };
            let service = ExecutionService::start_hosted_with_writer_hook(db, config(1, 1), hook)
                .expect("start");
            let _open_at_entry = at_entry.opener();
            let _open_record_on = record_on.opener();
            let record = observe(&service);
            record.hooks().after_turn_on = record_on.share();

            let mut a = unpolled_write(&service, "a");
            let waker = Waker::from(Arc::new(PanicOnWake));
            assert!(a
                .as_mut()
                .poll(&mut Context::from_waker(&waker))
                .is_pending());
            at_entry.wait();
            let shutdown = shut_down(&service);
            record_on.wait();
            at_entry.open();
            wait_for_writers(&service, 0);
            record_on.open();
            let report = shutdown.join().expect("shutdown");

            assert_eq!(
                writes(&report),
                &WritesAtShutdown {
                    entries: Vec::new(),
                    unpublished: 1,
                }
            );
            assert_eq!(record.hooks().registered, vec![1]);
            // The write was sealed as committed, so nothing logs it as unknown.
            assert_eq!(outcome_events(&capture, "a"), [""; 0]);
        });
    }

    struct PanicsOnDrop;

    impl Drop for PanicsOnDrop {
        fn drop(&mut self) {
            panic!("grax-server test: the payload's destructor panics");
        }
    }

    /// Panics on the overflow event, after a second shutdown call has had its chance to answer.
    struct PanicOnOverflow {
        coordinator: ShutdownCoordinator,
        answered: Arc<std::sync::atomic::AtomicBool>,
    }

    impl tracing::Subscriber for PanicOnOverflow {
        fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
            metadata.fields().field("overflow").is_some()
        }

        fn event(&self, _event: &tracing::Event<'_>) {
            let (tx, answer) = mpsc::channel();
            let coordinator = self.coordinator.clone();
            std::thread::spawn(move || {
                coordinator.shutdown();
                tx.send(())
            });
            let answered = answer.recv_timeout(BOUND).is_ok();
            self.answered.store(answered, Ordering::SeqCst);
            std::panic::panic_any(PanicsOnDrop);
        }

        fn new_span(&self, _span: &tracing::span::Attributes<'_>) -> tracing::span::Id {
            tracing::span::Id::from_u64(1)
        }

        fn record(&self, _span: &tracing::span::Id, _values: &tracing::span::Record<'_>) {}
        fn record_follows_from(&self, _span: &tracing::span::Id, _follows: &tracing::span::Id) {}
        fn enter(&self, _span: &tracing::span::Id) {}
        fn exit(&self, _span: &tracing::span::Id) {}
    }

    #[test]
    fn a_panicking_overflow_report_leaves_shutdown_complete() {
        bounded(|| {
            let coordinator = idle_coordinator();
            let record = Arc::new(WriteRecord::default());
            *record.state.lock().unwrap() = Some(Recording::new(0));
            record.append(cancelled("x", true));
            coordinator.report_writes_from(record);
            let answered = Arc::default();
            let subscriber = PanicOnOverflow {
                coordinator: coordinator.clone(),
                answered: Arc::clone(&answered),
            };

            tracing::subscriber::with_default(subscriber, || coordinator.shutdown());

            assert!(answered.load(Ordering::SeqCst), "the result was published");
            let report = coordinator.project_shutdown_report();
            assert_eq!(report.status(), ShutdownStatus::Stopped);
            assert_eq!(writes(&report), &WritesAtShutdown::default());
        });
    }

    fn idle_coordinator() -> ShutdownCoordinator {
        let actions = ShutdownActions::new(
            Box::new(|| Ok(())),
            Box::new(|| Ok(())),
            Box::new(|| Ok(())),
            Box::new(|| Ok(())),
            Box::new(|| Ok(())),
            Box::new(|| Ok(())),
            Box::new(|| Ok(())),
            Box::new(|| Ok(())),
            Box::new(|| Ok(())),
        );
        ShutdownCoordinator::new(Lifecycle::new(), actions)
    }

    #[test]
    fn the_record_is_locked_while_it_is_sized() {
        bounded(|| {
            let coordinator = idle_coordinator();
            coordinator.shutdown();
            let lifecycle = coordinator.lifecycle();
            let record = Arc::new(WriteRecord::default());
            let sizing = Hold::new();
            record.hooks().sizing = sizing.share();

            let turning_on = {
                let record = Arc::clone(&record);
                std::thread::spawn(move || record.turn_on_if_sealed(&lifecycle))
            };
            sizing.wait();
            assert!(
                record.state.try_lock().is_err(),
                "a publication could pass between the count and the record going on"
            );
            sizing.open();
            turning_on.join().expect("turn on");
            assert_eq!(record.snapshot(), Some((WritesAtShutdown::default(), 0)));
        });
    }

    #[test]
    fn publication_reads_the_record_before_it_takes_the_state_lock() {
        bounded(|| {
            let coordinator = Arc::new(idle_coordinator());
            let lifecycle = coordinator.lifecycle();
            let record = Arc::new(WriteRecord::default());
            let (reached_tx, reached) = mpsc::channel();
            record.hooks().snapshot_reached = Some(reached_tx);
            coordinator.report_writes_from(Arc::clone(&record));

            let held = record.state.lock().unwrap();
            let shutdown = {
                let coordinator = Arc::clone(&coordinator);
                std::thread::spawn(move || coordinator.shutdown())
            };
            reached
                .recv_timeout(BOUND)
                .expect("publication reaches the record");
            // From another thread: with the order reversed the state lock is held here.
            let (seen_tx, seen) = mpsc::channel();
            std::thread::spawn(move || seen_tx.send(lifecycle.state()));
            let observed = seen.recv_timeout(BOUND);
            drop(held);
            observed.expect("the state lock is free while publication waits for the record");
            shutdown.join().expect("shutdown");
        });
    }
}
