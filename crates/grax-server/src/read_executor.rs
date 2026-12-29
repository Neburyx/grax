//! The semaphore-bounded `spawn_blocking` read executor (Phase 5 Slice 10a) — the P0B-decided read
//! concurrency model's core.
//!
//! [`ServerReadExecutor`] gates concurrent reads with a `tokio::sync::Semaphore(max_read_concurrency)`
//! and runs each admitted read on a `spawn_blocking` task that **opens its snapshot AFTER the permit**
//! (never before — a read waiting on the permit holds no snapshot, so the shared
//! `max_open_read_txns` registry is never oversubscribed by queued reads) and streams owned
//! [`grax_core::RowBatch`]es over a per-query bounded channel to a [`ServerReadHandle`]. The drive
//! itself is the ONE canonical [`grax::drive_chunked_read_on`] recipe the embedded streaming path also
//! uses — there is no divergent second engine.
//!
//! **Admission (Slice 10b) fronts this core** ([`crate::admission`]): before acquiring an execution
//! permit, [`ServerReadExecutor::execute_read`] bounds total in-flight reads (`max_inflight_reads`) and
//! reserves the channel slots, then WRAPS the (unchanged) execution path below — it is not a second
//! engine. Still out of scope: no transport / sockets / routes (Slice 14); no writer lane (Slice 11);
//! Slice 15 bounds a continuously full output channel with the configured slow-client timeout; payload
//! Batch retries also observe an externally cancelled token within the retry-park granularity. The
//! service uses the CALLER's tokio runtime and never creates one; this executor uses tokio's `rt`
//! (for `spawn_blocking`) + `sync` (for `Semaphore`/`mpsc`/`oneshot`) features, plus — since Slice 19.2
//! (decision D7) — `tokio::time::timeout` (the `time` feature, already present via axum) to bound ONLY
//! the caller's first-event wait when a request deadline is supplied; the blocking producer itself
//! still observes no timer.
//!
//! **Two channels per read (why).** Row batches flow over a bounded `mpsc` (backpressure while the
//! drive holds its permit). The single terminal outcome (`Done`/`Err`) flows over a separate,
//! never-blocking [`tokio::sync::oneshot`]. This is deliberate: after the drive finishes the task must
//! release its permit BEFORE publishing the terminal (so a consumer that observes the terminal knows
//! capacity is already reclaimed — BINDING #3), and sending the terminal over the *bounded* row
//! channel could block on a full channel AFTER the permit is gone — parking a blocking-pool thread
//! that the semaphore no longer bounds (a slow consumer could pile these up and exhaust the pool). The
//! oneshot terminal cannot block, so a blocking task NEVER waits after releasing its permit.
//!
//! **Claim lifetime spans in-flight reads.** Each spawned task holds an `Arc<`[`ActiveServiceGuard`]`>`
//! for its whole life (cloned by [`DatabaseCell::acquire`]), so a detached read still
//! keeps the claim alive even if its own `ExecutionService`/executor is dropped first — otherwise the
//! claim could free early, let a second service start with a FRESH semaphore, and allow combined server
//! reads to exceed `max_read_concurrency`. During ORDERED shutdown (Phase 5 Slice 20.2 D7), this
//! executor's own permanent share is instead explicitly released by D7 slot 9 (`ReleaseBackend`, S3r)
//! once every task share is already gone — a production release that runs while the owning
//! `ExecutionService` remains fully allocated, not merely a passive fallback for whenever the executor
//! itself happens to be dropped.
//!
//! **Ordering guarantees on the blocking task (BINDING #3).** The task runs snapshot construction +
//! the full drive inside [`std::panic::catch_unwind`]; after the inner body returns/unwinds, drive
//! locals drop and one aggregate owner releases the row sender, sender reservation, snapshot, and task
//! backend in field order. THEN the permit is released, THEN the terminal is published over the
//! oneshot, THEN the serving claim and remaining payload drop, with the producer registration
//! physically last. A caught panic emits exactly one *sanitized*
//! [`grax_query::log_query_panic`] event (never the raw payload, ADR-038) and a terminal
//! [`ServerReadError::Panicked`], so a panicked read surfaces as a typed error rather than a silent
//! truncation.

use std::collections::HashMap;
use std::future::Future as _;
use std::num::NonZeroUsize;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::pin::Pin;
use std::sync::atomic::AtomicUsize;
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use grax::{drive_chunked_read_on, ActiveServiceGuard, Database, Error as GraxError};
use grax_core::{
    CancellationToken, Deadline, ErrorCode, Reservation, ResourceLimit, RowBatch, StatementFailure,
    Value,
};
use grax_query::QueryThreads;
use grax_query::{
    dispatch_parsed_statement, execute_dispatched_statement, log_query_panic, parse_statement,
    ChunkSink, DispatchError, ParseError, ParsedStatement, QueryLogCtx, StatementClass,
};
use grax_storage::{SnapshotRead, StorageError};
use grax_wire::WireTerminalReason;
use tokio::sync::{mpsc, oneshot, Notify, OwnedSemaphorePermit, Semaphore};

use crate::admission::{AdmissionGate, AdmissionLease, AdmissionParts, QueuedGuard};
use crate::lifecycle::{HandoffError, SubmissionGuard, WorkHandoff, WorkRegistration};
use crate::query_registry::{QueryRegistration, QueryTerminalClaimResult, QueryTerminalOutcome};
use crate::resolver::{NameTableError, OwnedEntityNames, ResolvedStatementOutcome};
use crate::writer::{ChargedParams, Parameters};
use crate::ServerConfig;

/// The per-chunk row cap handed to the canonical chunked drive (each delivered batch is `<=
/// SERVER_READ_BATCH_ROWS` rows). A fixed grax-server constant in Slice 10a — distinct from
/// [`ServerConfig::batch_channel_capacity`](crate::ServerConfig) (the number of in-flight batches the
/// bounded channel buffers), and deliberately NOT the crate-private embedded `EMBEDDED_STREAM_BATCH_ROWS`.
/// Making it configurable is a later slice.
const SERVER_READ_BATCH_ROWS: usize = 1024;

/// How long the blocking producer parks between attempts while its bounded output channel is full.
/// This is deliberately runtime-neutral: the producer runs on `spawn_blocking`, so no tokio timer is
/// involved.
const FULL_CHANNEL_RETRY_PARK: Duration = Duration::from_millis(2);

// The two actual server worker owners move exclusively across their bounded `spawn_blocking`
// handoffs. This deliberately proves `Send + 'static` only: neither shared access (`Sync`) nor a
// cursor/product invented for dispatch is part of the server contract. The ambiguity witness makes
// a regression that lets the local write product satisfy the worker boundary fail to compile.
const _: fn() = || {
    fn assert_send_static<T: Send + 'static>() {}
    assert_send_static::<grax::ReadTxn>();
    assert_send_static::<SnapshotRead>();

    trait AmbiguousIfImpl<A> {
        fn witness() {}
    }
    impl<T: ?Sized> AmbiguousIfImpl<()> for T {}
    impl<T: ?Sized + Send + 'static> AmbiguousIfImpl<u8> for T {}
    let _ = <grax_storage::LocalRead<'static> as AmbiguousIfImpl<_>>::witness;
};

/// [`SERVER_READ_BATCH_ROWS`] as the [`NonZeroUsize`] the drive requires.
fn server_read_batch_rows() -> NonZeroUsize {
    NonZeroUsize::new(SERVER_READ_BATCH_ROWS).expect("SERVER_READ_BATCH_ROWS is a nonzero constant")
}

/// The typed, transport-neutral terminal error of a server read (Phase 5 Slice 10a). Every cause is a
/// distinct variant — never a `Display`-substring the caller must parse — so the future transport
/// adapters (Slices 14/19) classify programmatically via [`ServerReadError::code`]. `#[non_exhaustive]`
/// so Slice 10b's admission-full and governor-resource causes are non-breaking additions.
#[non_exhaustive]
#[derive(Debug)]
pub enum ServerReadError {
    /// The statement failed to parse. Rejected BEFORE any permit/snapshot.
    Parse(ParseError),
    /// The statement is not a read: it carries a write clause ([`StatementClass::Write`]) or is index
    /// DDL ([`StatementClass::Ddl`]). This surface serves reads only (the writer lane is Slice 11);
    /// rejected BEFORE any permit/snapshot.
    NotAReadStatement {
        /// The rejected statement's syntactic class (`Write` or `Ddl`).
        class: StatementClass,
    },
    /// An `EXPLAIN`/`PROFILE` modifier. These are read-CLASS, but their plan-document / profile-result
    /// models land in later slices, so 10a rejects the modifier itself (distinct from a write/DDL
    /// rejection), BEFORE any permit/snapshot — mirroring the embedded reject-every-modifier gate.
    UnsupportedModifier,
    /// Opening the post-permit read snapshot hit the shared `max_open_read_txns` registry cap. Arises
    /// ONLY from discriminant-matching [`grax_storage::StorageError::Busy`] on the post-permit
    /// `begin_read` — never from error text nor a generic `code() == Busy`. Distinct TYPED cause from
    /// [`ServerReadError::AdmissionFull`] (both classify `Busy`).
    StorageBusy,
    /// The bounded FIFO read-admission limit (`max_inflight_reads` total in-flight) is reached (Slice
    /// 10b): the inflight `Semaphore` had no permits (`TryAcquireError::NoPermits`). `code()` = `Busy`,
    /// but a distinct TYPED cause from [`ServerReadError::StorageBusy`]. A closed inflight semaphore is
    /// NOT this — it is [`ServerReadError::Internal`].
    AdmissionFull,
    /// A governor reservation refused one of the server's own memory charges (the channel-slot bytes
    /// under `OutputChannel` at admission, or `min_per_query_budget` under `Query` once the read holds
    /// its execution permit) — an ADR-027 memory refusal, DISTINCT
    /// from a `Busy` (Slice 10b). `code()`/`source()` delegate
    /// to the inner [`ResourceLimit`].
    Resource(ResourceLimit),
    /// The channel-slot memory size `batch_channel_capacity * size_of::<ServerReadMessage>()` overflowed
    /// `usize` at admission (Slice 10b). Reachable: a config-accepted capacity up to
    /// `Semaphore::MAX_PERMITS` can overflow. Typed (`code()` = `ArithmeticOverflow`) — never `Internal`.
    ArithmeticOverflow,
    /// The query failed during bind / plan / execution (the inner [`grax::Error`] carries the precise
    /// cause and code). Cancellation observed by an active traversal checkpoint deliberately remains
    /// nested as `Query(grax::Error::Exec(grax_query::ExecError::Traverse(..)))`; its delegated code is
    /// [`ErrorCode::Cancelled`].
    Query(GraxError),
    /// A **governed admin read** ([`ServerReadExecutor::execute_admin_read_registered`], Phase 5 Slice
    /// 18.1)
    /// failed at the storage layer — opening its counted snapshot (`Busy` → snapshot exhaustion) or
    /// running its charged projection (`Codec`/`Corrupt`/`Io`/`Busy`/`Resource`). Carries the exact
    /// [`StorageError`] so the service maps it via storage's own authoritative `code()`
    /// (`Busy`→`Busy`, `Codec`→`CodecError`, `Corrupt`→`Corruption`, `Io`→`IoError`). Distinct from
    /// [`ServerReadError::Query`] (the streaming-read `begin_read`/drive path) and only produced on
    /// the admin-read path.
    Storage(StorageError),
    /// A **dispatch-lane** read-class job (`EXPLAIN` of anything, or a `PROFILE` of a read, Phase 5
    /// Slice 14d) failed to parse-class-acquire-bind-plan through
    /// [`grax_query::dispatch_parsed_statement`], before any physical statement executed.
    /// `code()`/`source()` delegate to the inner [`DispatchError`]. Distinct from
    /// [`ServerReadError::Statement`] (a *post*-dispatch execution failure) and from
    /// [`ServerReadError::Query`] (the plain streaming-read drive path, which does not use the dispatch
    /// engine). Mirrors the writer lane's [`ServerWriteError::Dispatch`](crate::ServerWriteError).
    Dispatch(DispatchError),
    /// A **dispatch-lane** read-class job's statement executed but produced a typed failure (Phase 5
    /// Slice 14d) — e.g. a partial `PROFILE` that hit a resource limit mid-run. The inner
    /// [`StatementFailure`] carries the precise cause; `code()` reads its public `code` **field**
    /// (never a method). A partial plan it may carry is deliberately not surfaced here (that is the wire
    /// layer's concern). Mirrors the writer lane's [`ServerWriteError::Statement`](crate::ServerWriteError).
    Statement(StatementFailure),
    /// Resolving a referenced entity name against the live request snapshot failed.
    NameTable(NameTableError),
    /// The blocking drive panicked; caught and sanitized (never a silent truncation). No raw payload
    /// is retained or logged (ADR-038).
    Panicked,
    /// Cancellation observed at the executor's own boundaries: while a registered read is queued for
    /// an execution permit, or after the streaming drive returned success while its final batch was
    /// being published. The canonical chunked drive has no cancellation check after an exhausted final
    /// batch, so this flat variant preserves that cancellation as a non-success terminal rather than
    /// allowing a clean, truncated EOF. It does not represent every Rust-level cancellation origin:
    /// active traversal-checkpoint cancellation remains nested under [`ServerReadError::Query`].
    Cancelled,
    /// The request's deadline expired while awaiting the FIRST channel event (before any columns were
    /// delivered) (Phase 5 Slice 19.2, decision D7). The `spawn_blocking` producer does NOT observe the
    /// deadline and is not force-abortable after `spawn_blocking`; it observes the shared token
    /// cooperatively at canonical drive checkpoints. This bounds only the caller's WAIT for first
    /// columns: the handshake's cancel-on-drop fires the token and the admission lease drops, while the
    /// background task retains its permit/snapshot until it observes cancellation and unwinds. A task
    /// retrying a full payload Batch polls that token promptly, while the configured slow-client timeout
    /// remains an independent cap; cancellation alone does not suppress the Columns publish attempt.
    /// Only produced when a deadline is supplied (the gRPC transport); the direct entry point passes
    /// `None` and can never see it.
    DeadlineExceeded,
    /// An internal invariant was violated — e.g. an unexpected channel close before any terminal
    /// message, or a closed semaphore. Never a silent success.
    Internal,
    /// The service's [`Lifecycle`](crate::lifecycle::Lifecycle) is no longer `Running` (Phase 5 Slice
    /// 20.2 S3c): [`crate::ExecutionService::register_reader_with_handoff`] rejected registration
    /// BEFORE any read admission reservation, execution permit, serving-claim share, or snapshot was
    /// acquired. `code()`
    /// = `Busy`, but a distinct TYPED cause from [`ServerReadError::AdmissionFull`] (a saturated
    /// inflight semaphore) — this fires even when every capacity bound is free.
    AdmissionClosed,
    /// Query-control registration failed before lifecycle or executor admission. Carries an existing
    /// core classification (`Busy` or `ResourceLimit`); no read-lane capacity is implied.
    Control(ErrorCode),
}

impl ServerReadError {
    /// The stable, transport-neutral classification of this error. `Parse`/`Query` delegate to the
    /// inner type's own owner-local `code()`; the facade-native variants map to pinned codes (reusing
    /// existing [`ErrorCode`]s — no new code is introduced): a write/DDL rejection mirrors the embedded
    /// `WriteInReadTxn`/`DdlInReadTxn` codes, `StorageBusy` is `Busy`, `Cancelled` preserves queued or
    /// final-send cancellation, and `Panicked`/`Internal` are `InternalError`.
    pub fn code(&self) -> ErrorCode {
        match self {
            ServerReadError::Parse(e) => e.code(),
            ServerReadError::NotAReadStatement { class } => match class {
                StatementClass::Write => ErrorCode::InvalidQuery,
                StatementClass::Ddl => ErrorCode::DdlRequiresAutoCommit,
                // A `Read` never reaches this variant; classify defensively rather than panic.
                StatementClass::Read => ErrorCode::InvalidQuery,
            },
            ServerReadError::UnsupportedModifier => ErrorCode::UnsupportedStatement,
            ServerReadError::StorageBusy => ErrorCode::Busy,
            ServerReadError::AdmissionFull => ErrorCode::Busy,
            ServerReadError::Resource(e) => e.code(),
            ServerReadError::ArithmeticOverflow => ErrorCode::ArithmeticOverflow,
            ServerReadError::Query(e) => e.code(),
            ServerReadError::Storage(e) => e.code(),
            ServerReadError::Dispatch(e) => e.code(),
            // `StatementFailure::code` is a public FIELD, not a method (grax-core outcome model).
            ServerReadError::Statement(f) => f.code,
            ServerReadError::NameTable(e) => e.code(),
            ServerReadError::Cancelled => ErrorCode::Cancelled,
            ServerReadError::DeadlineExceeded => ErrorCode::DeadlineExceeded,
            ServerReadError::Panicked | ServerReadError::Internal => ErrorCode::InternalError,
            ServerReadError::AdmissionClosed => ErrorCode::Busy,
            ServerReadError::Control(code) => *code,
        }
    }
}

impl std::fmt::Display for ServerReadError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ServerReadError::Parse(e) => write!(f, "failed to parse statement: {e}"),
            ServerReadError::NotAReadStatement { class } => write!(
                f,
                "not a read statement (class {class:?}); this surface serves read queries only"
            ),
            ServerReadError::UnsupportedModifier => write!(
                f,
                "server read execution returns UnsupportedModifier for EXPLAIN/PROFILE"
            ),
            ServerReadError::StorageBusy => write!(
                f,
                "the storage read-snapshot cap (max_open_read_txns) is reached; try again later"
            ),
            ServerReadError::AdmissionFull => write!(
                f,
                "the server read admission limit (max_inflight_reads) is reached; try again later"
            ),
            ServerReadError::Resource(e) => write!(f, "insufficient memory to admit the read: {e}"),
            ServerReadError::ArithmeticOverflow => {
                write!(f, "the channel-slot memory size overflowed usize")
            }
            ServerReadError::Query(e) => write!(f, "query execution failed: {e}"),
            ServerReadError::Storage(e) => write!(f, "admin read storage error: {e}"),
            ServerReadError::Dispatch(e) => write!(f, "dispatch failed: {e}"),
            ServerReadError::Statement(fail) => {
                write!(f, "statement execution failed: {}", fail.public_message())
            }
            ServerReadError::NameTable(e) => write!(f, "entity name resolution failed: {e}"),
            ServerReadError::Panicked => write!(f, "the read execution task panicked"),
            ServerReadError::Cancelled => {
                write!(f, "the read was cancelled before streaming completed")
            }
            ServerReadError::DeadlineExceeded => {
                write!(f, "the read deadline expired before columns were delivered")
            }
            ServerReadError::Internal => write!(f, "internal server read error"),
            ServerReadError::AdmissionClosed => {
                write!(
                    f,
                    "service admission is closed; the server is shutting down"
                )
            }
            ServerReadError::Control(code) => {
                write!(
                    f,
                    "query control admission failed: {}",
                    code.public_message()
                )
            }
        }
    }
}

impl std::error::Error for ServerReadError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            ServerReadError::Parse(e) => Some(e),
            ServerReadError::Resource(e) => Some(e),
            ServerReadError::Query(e) => Some(e),
            ServerReadError::Storage(e) => Some(e),
            // `DispatchError` derives `thiserror::Error`, so it is a real error source. A
            // `StatementFailure` is a sanitized, code-only value (no inner source), so it has none.
            ServerReadError::Dispatch(e) => Some(e),
            ServerReadError::Statement(_) => None,
            ServerReadError::NameTable(e) => Some(e),
            ServerReadError::NotAReadStatement { .. }
            | ServerReadError::UnsupportedModifier
            | ServerReadError::StorageBusy
            | ServerReadError::AdmissionFull
            | ServerReadError::ArithmeticOverflow
            | ServerReadError::Panicked
            | ServerReadError::Cancelled
            | ServerReadError::DeadlineExceeded
            | ServerReadError::Internal
            | ServerReadError::AdmissionClosed
            | ServerReadError::Control(_) => None,
        }
    }
}

/// The row-channel message protocol (**crate-private**). Only columns + batches flow here; the single
/// terminal outcome flows over a separate never-blocking oneshot (see the module doc). The FIRST
/// message is always [`ServerReadMessage::Columns`] (the chunked seam delivers columns exactly once,
/// up front, before any batch). `size_of::<ServerReadMessage>()` is the channel-slot accounting unit
/// (`crate::admission` reserves `batch_channel_capacity * size_of::<ServerReadMessage>()`); it is
/// `pub(crate)` for that `size_of` only, never re-exported.
pub(crate) enum ServerReadMessage {
    Columns(Vec<String>),
    Batch(ServerReadBatch),
}

/// One owned row batch paired with the snapshot-faithful names referenced by that batch.
pub(crate) struct ServerReadBatch {
    batch: RowBatch,
    names: OwnedEntityNames,
    /// This batch's Reader registration share (Phase 5 Slice 20.2 S3f3 / Slice 20.3-Q11): cloned from
    /// the aggregate registration borrowed by the sink at construction (`ChunkSink::batch`) and held
    /// purely for its `Drop`. Covers this batch's payload/name reservations while queued or retained by
    /// an HTTP/gRPC encoder — released when this wrapper drops (a failed/timed-out send drops it
    /// immediately) or when [`ServerReadBatch::into_batch`] consumes `self`, the wrapper-share
    /// release/delivery boundary.
    _registration: ReadRegistration,
}

impl ServerReadBatch {
    /// Borrow the batch rows.
    pub fn rows(&self) -> &[Vec<grax_core::ResultCell>] {
        self.batch.rows()
    }

    pub(crate) fn names(&self) -> &OwnedEntityNames {
        &self.names
    }

    fn into_batch(self) -> RowBatch {
        self.batch
    }
}

/// Who records a plain streaming read's `Clean` terminal (H3, owner decision HC4).
///
/// `Producer` is every caller's default: `publish_terminal` claims `Clean` and retires the query
/// before sending `Done`. Under `BufferedConsumer` (opted into only by the buffered JSON HTTP read
/// path) the producer sends `Done` without claiming or retiring, and the consumer claims `Clean` or its
/// response-encoding error once the complete response is (or cannot be) built, so the registry winner
/// and the delivered response agree. Error terminals keep the producer claim under both policies.
///
/// `TransportProducer` is `Producer` for a response an HTTP or gRPC transport sends as it is
/// produced. The transport releases a client that stops taking it, so the producer does not also
/// cancel the read for leaving its row channel full.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) enum ReadTerminalAuthority {
    #[default]
    Producer,
    TransportProducer,
    BufferedConsumer,
}

/// The single terminal outcome of a read, delivered over the per-query oneshot (**crate-private**).
/// Sent AFTER the permit is released and the row channel is closed, so a consumer that observes it
/// knows execution capacity is already reclaimed.
enum Terminal {
    Done,
    Err(ServerReadError),
}

/// The Reader registration owner (Phase 5 Slice 20.2 S3f2), mirroring the writer lane's
/// `WriteRegistration` (`writer.rs`, S3f1).
/// It is the shared owner-enum shape for
/// BOTH the non-stream dispatch closure and [`AdminRead`]'s travelling result share; S3f3 reuses it
/// again for the streaming aggregate/handle/batch fan-out. `Held` is the sole production variant;
/// `UnregisteredHarness` exists only so the pre-existing direct-executor tests below (which
/// intentionally bypass `ExecutionService` and mint no real lifecycle registration) keep compiling
/// unchanged. In a production build this enum has exactly one variant, so every real production owner
/// necessarily holds a genuine [`WorkRegistration`] — there is no production `Option::None` state.
#[derive(Clone)]
enum ReadRegistration {
    // The held share is never destructured/read outside its `Clone` (for `AdminRead`'s travelling
    // copy) — it is carried purely for its RAII `Drop` (removing the lifecycle registry entry when the
    // final share drops). `#[allow(dead_code)]` on the field documents that this is intentional,
    // matching `WriteRegistration::Held`'s treatment.
    Held(#[allow(dead_code)] WorkRegistration),
    #[cfg(test)]
    UnregisteredHarness,
}

impl ReadRegistration {
    fn retire_query(&self) {
        match self {
            ReadRegistration::Held(registration) => registration.retire_query(),
            #[cfg(test)]
            ReadRegistration::UnregisteredHarness => {}
        }
    }

    fn claim_terminal(&self, outcome: QueryTerminalOutcome) -> Option<QueryTerminalClaimResult> {
        match self {
            ReadRegistration::Held(registration) => registration.claim_query_terminal(outcome),
            #[cfg(test)]
            ReadRegistration::UnregisteredHarness => None,
        }
    }

    fn claim_cause(&self, outcome: QueryTerminalOutcome) -> Option<QueryTerminalClaimResult> {
        match self {
            ReadRegistration::Held(registration) => registration.claim_query_cause(outcome),
            #[cfg(test)]
            ReadRegistration::UnregisteredHarness => None,
        }
    }

    fn claim_cause_and_cancel(
        &self,
        outcome: QueryTerminalOutcome,
        cancellation: &CancellationToken,
    ) -> Option<QueryTerminalClaimResult> {
        match self {
            ReadRegistration::Held(registration) => registration
                .query_registration()?
                .claim_cause_and_cancel(outcome, cancellation),
            #[cfg(test)]
            ReadRegistration::UnregisteredHarness => None,
        }
    }

    fn query_registration(&self) -> Option<QueryRegistration> {
        match self {
            ReadRegistration::Held(registration) => registration.query_registration(),
            #[cfg(test)]
            ReadRegistration::UnregisteredHarness => None,
        }
    }

    fn cancel_for_disconnect(&self, cancellation: &CancellationToken) {
        match self {
            ReadRegistration::Held(registration) => {
                if let Some(query) = registration.query_registration() {
                    query.claim_cause_and_cancel(
                        QueryTerminalOutcome::Reason(WireTerminalReason::Disconnect),
                        cancellation,
                    );
                } else {
                    cancellation.cancel();
                }
            }
            #[cfg(test)]
            ReadRegistration::UnregisteredHarness => cancellation.cancel(),
        }
    }
}

/// The Reader submission-handoff capability owner (Phase 5 Slice 20.3-Q02/Q03), a private convergence
/// seam alongside [`ReadRegistration`]: production entries always carry a real [`WorkHandoff`], while
/// the `#[cfg(test)]` direct-executor harnesses (which mint no real [`WorkRegistration`] either) carry
/// `UnregisteredHarness` instead — so they need no handoff and perform no lifecycle operation. In a
/// production build this enum has exactly one variant, mirroring `ReadRegistration`.
enum ReadSubmissionHandoff {
    Held(WorkHandoff),
    #[cfg(test)]
    UnregisteredHarness,
}

impl ReadSubmissionHandoff {
    /// Attempt the one short exclusive submission bracket (Q02) immediately before the caller's real
    /// `spawn_blocking` call. `Held` maps the exhaustive `HandoffError` vocabulary onto the SAME
    /// [`ServerReadError::AdmissionClosed`] busy-lifecycle-closure code
    /// `register_reader_with_handoff`'s own `AdmissionError` mapping already uses — never a new error
    /// variant. `UnregisteredHarness` performs no lifecycle call and returns `Ok(None)`, so the harness
    /// paths remain a real, unregistered bypass, not a synthesized success.
    fn begin_submission(self) -> Result<Option<SubmissionGuard>, ServerReadError> {
        match self {
            ReadSubmissionHandoff::Held(handoff) => match handoff.begin_submission() {
                Ok(guard) => Ok(Some(guard)),
                Err(HandoffError::Sealed) => Err(ServerReadError::AdmissionClosed),
            },
            #[cfg(test)]
            ReadSubmissionHandoff::UnregisteredHarness => Ok(None),
        }
    }
}

/// The owned result of a governed admin read (Phase 5 Slice 18.1, decision D3/ADR-058): the
/// projected `value` plus the grown `Query` [`Reservation`] that paid for its owned bytes. The
/// reservation TRAVELS with `value` to the caller (the admin HTTP handler) and releases ONLY when the
/// caller drops this — AFTER it has mapped the value to wire DTOs and encoded them — so admission
/// memory accounting is never released early. The concurrency permit and the counted snapshot,
/// by contrast, release at the blocking closure's end (before this is delivered).
pub(crate) struct AdminRead<T> {
    value: T,
    /// Held purely for its `Drop` (leading underscore): the grown per-query reservation.
    _charge: Reservation,
    /// The Reader registration's travelling share (Phase 5 Slice 20.2 S3f2): cloned from the blocking
    /// task's own share into a SUCCESSFUL result, before terminal construction, so the lifecycle class
    /// entry stays registered until the caller drops this whole `AdminRead` — task completion alone is
    /// insufficient. Held purely for its `Drop` (leading underscore).
    _registration: ReadRegistration,
}

impl<T> AdminRead<T> {
    /// Borrow the projected value while the reservation is still held (the handler maps + encodes
    /// through this borrow, then drops the whole `AdminRead` post-encode).
    pub(crate) fn value(&self) -> &T {
        &self.value
    }
}

/// A cheaply cloneable handle to exactly ONE optional share of the database's one-active-service claim
/// (Phase 5 Slice 20.2 S3r). Cloning shares the same underlying cell — it does NOT clone the wrapped
/// `Arc<ActiveServiceGuard>` itself. This exists because the claim only actually releases (the wrapped
/// guard's `Drop` runs) once every `Arc<ActiveServiceGuard>` clone across every holder has dropped;
/// wrapping one holder's share in this cell lets D7 slot 9 (`ReleaseBackend`) explicitly drop that ONE
/// share while the holder that stores the cell (e.g. `ServerReadExecutor`, or `ExecutionService` itself)
/// remains fully allocated and readable.
#[derive(Clone)]
pub(crate) struct ActiveServiceGuardCell {
    inner: Arc<Mutex<Option<Arc<ActiveServiceGuard>>>>,
}

impl ActiveServiceGuardCell {
    /// Wrap one already-won guard share. The cell starts `Some`.
    pub(crate) fn new(guard: Arc<ActiveServiceGuard>) -> Self {
        ActiveServiceGuardCell {
            inner: Arc::new(Mutex::new(Some(guard))),
        }
    }

    /// Clone the wrapped share for a new holder, or `None` once released.
    /// Called only under a database cell's mutex; see [`DatabaseCell::acquire`].
    fn share(&self) -> Option<Arc<ActiveServiceGuard>> {
        self.inner
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Explicitly release this cell's share, if still present (Phase 5 Slice 20.2 S3r's D7 slot 9
    /// mechanism). Idempotent: a repeat call finds `None` and does nothing. Takes the option under the
    /// cell lock, releases that lock, THEN drops the taken `Arc` — so a share whose drop happens to be
    /// the LAST one (running `ActiveServiceGuard::drop`, which takes grax-core's own independent claim
    /// lock) never nests under this cell's lock.
    pub(crate) fn release(&self) {
        let share = self
            .inner
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        drop(share);
    }

    /// The wrapped share's current `Arc` strong count, or `None` once released. Test-only regression
    /// probe — not a production API and not the acceptance oracle for the release behavior (see
    /// `Database::is_serving`/a second `ExecutionService::start` for the real behavioral proof).
    #[cfg(test)]
    pub(crate) fn strong_count(&self) -> Option<usize> {
        self.inner
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
            .map(Arc::strong_count)
    }
}

/// An explicitly releasable cell wrapping the read executor's `Database` clone (Phase 5 Slice
/// 20.3-Q25). Analogous to [`ActiveServiceGuardCell`]: D7 slot 9 can release the db clone while
/// the executor and service remain fully allocated and readable.
pub(crate) struct DatabaseCell {
    inner: Arc<CellState>,
}

struct CellState {
    db: Mutex<Option<Database>>,
    /// Cloned into every [`ReaderDb`], so the count less this one is the number outstanding.
    readers: Arc<()>,
}

/// A reader's clone of the database, counted for as long as it exists. Fields drop in declaration
/// order, so the clone is gone before the count falls.
pub(crate) struct ReaderDb<T = Database> {
    db: T,
    _share: Arc<()>,
}

impl std::ops::Deref for ReaderDb {
    type Target = Database;

    fn deref(&self) -> &Database {
        &self.db
    }
}

impl Clone for DatabaseCell {
    /// Clones the cell (shares the same `Arc`), not the contained `Database`. Used by `db_cell()`
    /// to hand a handle to slot 9 (Q27) and the focused test (Q25).
    fn clone(&self) -> Self {
        DatabaseCell {
            inner: Arc::clone(&self.inner),
        }
    }
}

impl DatabaseCell {
    pub(crate) fn new(db: Database) -> Self {
        DatabaseCell {
            inner: Arc::new(CellState {
                db: Mutex::new(Some(db)),
                readers: Arc::new(()),
            }),
        }
    }

    /// The one way a reader gets the database: its clone, a share of the serving claim and a count
    /// as a reader, all taken under this cell's mutex. `None` once either cell is released.
    ///
    /// Lock order: a database cell's mutex, then a guard cell's. Nothing takes them the other way.
    /// Release empties one cell at a time, database cells first, so a database still present here
    /// means the guard share is too.
    pub(crate) fn acquire(
        &self,
        guard: &ActiveServiceGuardCell,
    ) -> Option<(ReaderDb, Arc<ActiveServiceGuard>)> {
        let cell = self.inner.db.lock().unwrap_or_else(PoisonError::into_inner);
        let db = cell.as_ref()?;
        let serving_guard = guard.share()?;
        let reader = ReaderDb {
            db: db.clone(),
            _share: Arc::clone(&self.inner.readers),
        };
        Some((reader, serving_guard))
    }

    /// The number of readers holding a database clone. Test-only probe.
    #[cfg(test)]
    pub(crate) fn reader_shares(&self) -> usize {
        let _cell = self.inner.db.lock().unwrap_or_else(PoisonError::into_inner);
        Arc::strong_count(&self.inner.readers) - 1
    }

    /// Run `read` on the database, which counts as no reader: `read` must not wait for the engine,
    /// since a release waits for it. `None` once the cell is released.
    pub(crate) fn peek<T>(&self, read: impl FnOnce(&Database) -> T) -> Option<T> {
        let cell = self.inner.db.lock().unwrap_or_else(PoisonError::into_inner);
        cell.as_ref().map(read)
    }

    /// Clone the wrapped `Database` for a new task. Locks only to clone the `Option<Database>`
    /// (cheap `Arc` clone), releases the lock, then unwraps outside it. Panics if called after
    /// `release`. Only the service's start and tests call it, before anything can release; a reader,
    /// which can outlast a timed-out drain, uses `acquire`, which returns `None` instead.
    pub(crate) fn clone_db(&self) -> Database {
        let db = self
            .inner
            .db
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        db.expect(
            "DatabaseCell::clone_db called after release: admission is sealed and every Reader \
             is drained before D7 slot 9 releases",
        )
    }

    /// Empty the cell and count the readers still holding a clone. The count is taken under the
    /// mutex [`DatabaseCell::acquire`] uses, so it can only fall afterwards.
    pub(crate) fn take(&self) -> (Option<Database>, usize) {
        let mut cell = self.inner.db.lock().unwrap_or_else(PoisonError::into_inner);
        let db = cell.take();
        (db, Arc::strong_count(&self.inner.readers) - 1)
    }

    /// Explicitly release the wrapped `Database` clone. Idempotent. Takes under lock, drops outside.
    /// Called by D7 slot 9 (Q27); wired here now, used in production from Q27 onward.
    pub(crate) fn release(&self) {
        let db = self
            .inner
            .db
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        drop(db);
    }

    /// Returns `true` if the cell has been released. Test-only probe.
    #[cfg(test)]
    pub(crate) fn is_released(&self) -> bool {
        self.inner
            .db
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .is_none()
    }
}

/// The live "reads currently executing" (permit-held) counter, paired with a [`Notify`] so a caller
/// can `.await` a genuine wakeup when the count changes instead of polling with `yield_now()`
/// (Phase 5 Slice 21c-S18's own diagnostic seam: a scoped, authorized production change confirming
/// spawn ORDER for the read-concurrency audit).
///
/// **Hot-path cost (round-6 review finding).** [`ActivePermit`] increments this on EVERY read's permit
/// acquisition and decrements it on release, so both operations sit on the production read hot path —
/// including the path 21c-S17's TIMED `read_executor_scaling` benchmark measures. `Notify::
/// notify_waiters` is NOT free when idle: it unconditionally takes the `Notify`'s internal waiter-list
/// mutex (`tokio-1.53.1/src/sync/notify.rs`: `self.lock_waiter_list().notify_waiters()`). Calling it
/// unconditionally would therefore add two mutex acquisitions per read to a CONCURRENCY BENCHMARK's
/// own measured path. Instead, `waiters` gates it: the notify (and its mutex) is entered ONLY when a
/// waiter genuinely exists, which outside 21c-S18's own audited runner is never — reducing the added
/// cost on every other read to a single uncontended atomic load.
///
/// **Why `SeqCst` on `count` and `waiters`.** The gate is a Dekker-style pair: a waiter stores
/// `waiters` then loads `count`, while a notifier stores `count` then loads `waiters`. Only a single
/// total order (`SeqCst`) guarantees at least one side observes the other, i.e. that a waiter either
/// sees the new count and returns immediately, or is seen by the notifier and woken. Weaker orderings
/// permit both sides to miss each other and lose a wakeup. A `SeqCst` RMW plus one `SeqCst` load is
/// still far cheaper than the mutex it replaces, and negligible beside the `spawn_blocking` thread
/// handoff every read already performs.
struct ActiveReadCounter {
    count: AtomicUsize,
    /// High-water mark of `count` since construction or the last [`ActiveReadCounter::reset_peak`]. A
    /// diagnostic observation only: nothing on the read path consults it. It exists so a waiter can
    /// confirm that a level WAS reached even when every read has finished again by the time the waiter
    /// is next polled.
    peak: AtomicUsize,
    /// Live count of tasks inside [`ActiveReadCounter::wait_until_at_least`]. Read on the hot path to
    /// decide whether the `Notify` mutex must be entered at all.
    waiters: AtomicUsize,
    notify: Notify,
}

impl ActiveReadCounter {
    fn new() -> Self {
        ActiveReadCounter {
            count: AtomicUsize::new(0),
            peak: AtomicUsize::new(0),
            waiters: AtomicUsize::new(0),
            notify: Notify::new(),
        }
    }

    fn load(&self) -> usize {
        self.count.load(std::sync::atomic::Ordering::SeqCst)
    }

    fn increment(&self) {
        let now = self.count.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
        self.peak
            .fetch_max(now, std::sync::atomic::Ordering::SeqCst);
        self.wake_if_waiting();
    }

    /// Restarts the high-water mark from the current count. The caller must serialize resets with each
    /// other AND exclude permit acquisitions (through completion of their `fetch_max`) for the duration
    /// of the call; the audited runner satisfies both by calling it once, before it spawns anything. With
    /// that contract the retry loop only guards against the count moving between its two loads. It is not
    /// a general concurrent-safe reset: overlapping resets can restore a stale peak.
    fn reset_peak(&self) {
        loop {
            let current = self.count.load(std::sync::atomic::Ordering::SeqCst);
            self.peak
                .store(current, std::sync::atomic::Ordering::SeqCst);
            if self.count.load(std::sync::atomic::Ordering::SeqCst) == current {
                return;
            }
        }
    }

    fn peak(&self) -> usize {
        self.peak.load(std::sync::atomic::Ordering::SeqCst)
    }

    fn decrement(&self) {
        self.count.fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
        self.wake_if_waiting();
    }

    /// The hot-path fast exit: one atomic load, and the `Notify` mutex only when a waiter exists.
    fn wake_if_waiting(&self) {
        if self.waiters.load(std::sync::atomic::Ordering::SeqCst) > 0 {
            self.notify.notify_waiters();
        }
    }

    /// Waits until `load() >= target` OR the high-water mark since the last [`Self::reset_peak`] has
    /// reached `target`, woken on every transition rather than polling. The mark is what makes the wait
    /// reliable on a loaded host: a level check alone misses a read pair that was admitted and finished
    /// again before the waiter was next polled.
    ///
    /// Registers in `waiters` BEFORE re-checking the condition, and holds that registration through an
    /// RAII [`WaiterRegistration`] so it is released on EVERY exit — including when this future is
    /// DROPPED WHILE PENDING (round-7 review finding: the audited runner wraps this call in
    /// `tokio::time::timeout`, so a cancelled wait that decremented only on normal completion would
    /// leave `waiters > 0` forever, permanently forcing every later permit transition back through
    /// `notify_waiters()` and its mutex — reintroducing exactly the hot-path regression the gate
    /// exists to prevent).
    ///
    /// `Notified::enable()` is called before the condition check so the waiter is registered in
    /// tokio's list at a well-defined point rather than only at first poll. Note this is belt-and-
    /// braces for THIS wakeup source: tokio documents that a `Notified` "is guaranteed to receive
    /// wakeups from `notify_waiters()` as soon as it has been created, even if it has not yet been
    /// polled" (`tokio-1.53.1/src/sync/notify.rs`) — the poll-before-wakeup hazard applies to
    /// `notify_one()`, which this type never uses. It is kept because it is the documented idiom and
    /// makes the registration point explicit for a future reader.
    ///
    /// Deterministic for SPAWN ORDER: when this returns, `target` permits WERE held at the same instant
    /// (now, or at some instant since the last reset), so a caller spawning further work only afterward
    /// has confirmed admission already happened. It does NOT guarantee a later observer still sees
    /// contention — an occupier may finish and release before newly-spawned work is first polled; that
    /// residual concern is a separate, coverage-based question (see the bench harness's own module doc).
    async fn wait_until_at_least(&self, target: usize) {
        let _registration = WaiterRegistration::new(&self.waiters);
        loop {
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.load() >= target || self.peak() >= target {
                return;
            }
            notified.await;
        }
    }
}

/// RAII registration in [`ActiveReadCounter::waiters`]: increments on construction, decrements on
/// drop. Exists so a waiter whose future is cancelled (dropped while pending) still releases its
/// registration — see [`ActiveReadCounter::wait_until_at_least`] for why a leaked registration would
/// silently reintroduce a production hot-path mutex.
struct WaiterRegistration<'a> {
    waiters: &'a AtomicUsize,
}

impl<'a> WaiterRegistration<'a> {
    fn new(waiters: &'a AtomicUsize) -> Self {
        waiters.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        WaiterRegistration { waiters }
    }
}

impl Drop for WaiterRegistration<'_> {
    fn drop(&mut self) {
        self.waiters
            .fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
    }
}

/// A closed latch that parks reads on their blocking thread, inside their execution permit, until
/// opened. It exists so a test can hold a cap's worth of reads at one instant by construction instead
/// of racing their natural completion. Compiled only with the `occupier-hold` feature.
#[cfg(feature = "occupier-hold")]
#[derive(Default)]
struct OccupierHold {
    open: Mutex<bool>,
    opened: std::sync::Condvar,
    /// Reads currently parked on the closed latch.
    parked: AtomicUsize,
}

#[cfg(feature = "occupier-hold")]
impl OccupierHold {
    fn open(&self) {
        *self.open.lock().unwrap_or_else(PoisonError::into_inner) = true;
        self.opened.notify_all();
    }

    fn wait_until_open(&self) {
        let mut open = self.open.lock().unwrap_or_else(PoisonError::into_inner);
        self.parked
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        while !*open {
            open = self
                .opened
                .wait(open)
                .unwrap_or_else(PoisonError::into_inner);
        }
        self.parked
            .fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
    }
}

/// Opens its hold on drop, so an unwinding or timed-out test cannot leave reads parked.
#[cfg(feature = "occupier-hold")]
pub struct OccupierHoldGuard {
    hold: Arc<OccupierHold>,
    slot: Arc<Mutex<Option<Arc<OccupierHold>>>>,
}

#[cfg(feature = "occupier-hold")]
impl OccupierHoldGuard {
    /// The number of reads currently parked on this guard's closed latch.
    pub fn parked(&self) -> usize {
        self.hold.parked.load(std::sync::atomic::Ordering::SeqCst)
    }
}

#[cfg(feature = "occupier-hold")]
impl Drop for OccupierHoldGuard {
    fn drop(&mut self) {
        // Clear the dispatch slot if it still holds this guard's latch (a newer arm is left alone), so
        // reads dispatched after the release capture nothing and take no lock-and-wait at all.
        let mut slot = self.slot.lock().unwrap_or_else(PoisonError::into_inner);
        if slot
            .as_ref()
            .is_some_and(|armed| Arc::ptr_eq(armed, &self.hold))
        {
            *slot = None;
        }
        drop(slot);
        self.hold.open();
    }
}

/// The semaphore-bounded `spawn_blocking` read executor (Phase 5 Slice 10a) fronted by the bounded FIFO
/// admission gate (Slice 10b). **Crate-private** and owned by
/// [`ExecutionService`](crate::ExecutionService): reads enter ONLY through
/// [`ExecutionService::execute_read`](crate::ExecutionService::execute_read), so they can never bypass
/// the service lifecycle or the admission gate.
pub(crate) struct ServerReadExecutor {
    /// The owned facade database (a cheap `Arc`-backed clone of the service's), wrapped in an
    /// explicitly releasable cell (Q25). Each blocking task gets its own clone from
    /// [`DatabaseCell::acquire`].
    db: DatabaseCell,
    /// Permits = `max_read_concurrency`. A `spawn_blocking` task holds one owned permit from just
    /// before it opens its snapshot until just before it publishes its terminal event.
    sem: Arc<Semaphore>,
    /// The live count of reads currently EXECUTING (holding an execution permit), maintained by the RAII
    /// [`ActivePermit`] token. It transitions on the SAME clock as `read_queue_depth` (the future's poll
    /// progress at the `acquire_owned` boundary), NOT on the semaphore's internal permit count —
    /// otherwise the two counters could OVERLAP during tokio's permit handoff (tokio assigns a freed
    /// permit to the front waiter, dropping `available_permits()` to 0, BEFORE that waiter is polled to
    /// dequeue itself), double-counting one read as both active and queued. Paired with a [`Notify`]
    /// (see [`ActiveReadCounter`]) for genuine wakeup-on-change, not merely a bare atomic.
    active: Arc<ActiveReadCounter>,
    /// The per-query bounded batch-channel capacity (`ServerConfig::batch_channel_capacity`).
    batch_channel_capacity: usize,
    /// The maximum continuous-full duration before the blocking producer cancels the read.
    slow_client_timeout: Duration,
    /// A share of the database's one-active-service claim, held in an explicitly releasable cell
    /// (Phase 5 Slice 20.2 S3r). Cloned into EVERY spawned read task so the claim outlives in-flight
    /// reads even if the owning `ExecutionService` is dropped first — no second service (with a fresh
    /// semaphore) can start while reads from this one are still running. D7 slot 9 (`ReleaseBackend`)
    /// explicitly empties this cell once slot 6 has drained every Reader registration/task, releasing
    /// this executor's own permanent share while the executor itself remains allocated and readable.
    guard: ActiveServiceGuardCell,
    /// The bounded FIFO admission gate (Slice 10b): bounds total in-flight reads (`max_inflight_reads`),
    /// reserves the channel slots at admission and the query budget once a read holds its execution
    /// permit, and maintains `read_queue_depth`.
    gate: AdmissionGate,
    /// Test-only deterministic fault/latch seam (see [`TestHook`]); compiled out of every non-test
    /// build, so no downstream code can reach it.
    #[cfg(test)]
    hook: TestHook,
    /// The armed occupier hold, if any (see [`OccupierHold`]). Exists only with the `occupier-hold`
    /// feature, which no production build enables; the default build has neither this field nor the
    /// check that reads it.
    #[cfg(feature = "occupier-hold")]
    occupier_hold: Arc<Mutex<Option<Arc<OccupierHold>>>>,
    /// The threads the reads may split their folds over, if the service was given any.
    pub(crate) query_threads: OnceLock<Arc<QueryThreads>>,
}

impl ServerReadExecutor {
    /// Build an executor over `db` from `config`: an execution `Semaphore(max_read_concurrency)`, a
    /// bounded FIFO [`AdmissionGate`] (Slice 10b — `max_inflight_reads`, the pointer-identical
    /// `db.governor()` clone, `min_per_query_budget`), and a share (`guard`) of the serving claim. All
    /// bounds are validated (non-zero, within tokio's maxima) by
    /// [`ServerConfig::validate`](crate::ServerConfig::validate) before
    /// [`ExecutionService::start`](crate::ExecutionService::start) constructs this, so the
    /// `Semaphore`/`mpsc` constructors never see a panic-inducing argument.
    pub(crate) fn new(db: Database, config: &ServerConfig, guard: Arc<ActiveServiceGuard>) -> Self {
        let gate = AdmissionGate::new(
            config.max_inflight_reads,
            db.governor().clone(),
            config.min_per_query_budget,
        );
        ServerReadExecutor {
            db: DatabaseCell::new(db),
            sem: Arc::new(Semaphore::new(config.max_read_concurrency)),
            active: Arc::new(ActiveReadCounter::new()),
            batch_channel_capacity: config.batch_channel_capacity,
            slow_client_timeout: config.slow_client_timeout,
            guard: ActiveServiceGuardCell::new(guard),
            gate,
            #[cfg(test)]
            hook: TestHook::default(),
            #[cfg(feature = "occupier-hold")]
            occupier_hold: Arc::new(Mutex::new(None)),
            query_threads: OnceLock::new(),
        }
    }

    /// Arm a hold: every registered streaming read dispatched from now on parks on its blocking thread, inside
    /// its execution permit, until the returned guard is dropped. Dropping the guard opens that hold
    /// for good (a read that captured it passes straight through), so reads dispatched after the drop
    /// are not held either. Arming again replaces the slot; each guard opens only its own hold.
    #[cfg(feature = "occupier-hold")]
    pub(crate) fn arm_occupier_hold(&self) -> OccupierHoldGuard {
        let hold = Arc::new(OccupierHold::default());
        *self
            .occupier_hold
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(Arc::clone(&hold));
        OccupierHoldGuard {
            hold,
            slot: Arc::clone(&self.occupier_hold),
        }
    }

    /// Take what a blocking read task holds on the database, or refuse once it has been released.
    fn acquire(&self) -> Result<(ReaderDb, Arc<ActiveServiceGuard>), ServerReadError> {
        #[cfg(test)]
        if let Some(hold) = &self.hook.pre_acquire_hold {
            hold.enter();
        }
        self.db
            .acquire(&self.guard)
            .ok_or(ServerReadError::AdmissionClosed)
    }

    /// A clone of this executor's own `ActiveServiceGuardCell` handle (Phase 5 Slice 20.2 S3r), captured
    /// BEFORE the service's D7 action table is built so slot 9's `'static` closure can later call
    /// [`ActiveServiceGuardCell::release`] on the exact cell this executor holds — never a separately
    /// constructed one.
    pub(crate) fn guard_cell(&self) -> ActiveServiceGuardCell {
        self.guard.clone()
    }

    /// A clone of this executor's own `DatabaseCell` handle (Q25), captured before the D7 action
    /// table is built so slot 9 (Q27) can later call `release()` on the exact cell the executor holds.
    pub(crate) fn db_cell(&self) -> DatabaseCell {
        self.db.clone()
    }

    /// [`ServerReadExecutor::new`] with an installed deterministic test hook. The hook is configured
    /// before construction and cloned into each blocking read task, matching the production executor
    /// in every other respect.
    #[cfg(test)]
    pub(crate) fn new_with_hook(
        db: Database,
        config: &ServerConfig,
        guard: Arc<ActiveServiceGuard>,
        hook: TestHook,
    ) -> Self {
        let mut executor = Self::new(db, config, guard);
        executor.hook = hook;
        executor
    }

    /// The number of reads currently EXECUTING (holding an execution permit): the live [`ActivePermit`]
    /// count. Incremented the instant a read dequeues (right where `read_queue_depth` is decremented,
    /// after `acquire_owned` returns) and decremented when its execution permit is released — so it
    /// counts exactly the permit-held reads and stays DISJOINT from `read_queue_depth`. Deliberately NOT
    /// `max_read_concurrency - available_permits()`: tokio assigns a freed permit to the front waiter
    /// (dropping `available_permits()` to 0) BEFORE that waiter is polled to dequeue, so the
    /// semaphore-derived count would transiently OVERLAP the queue count (whole-Slice-10 review #1).
    pub(crate) fn active_reads(&self) -> usize {
        self.active.load()
    }

    /// Waits until [`ServerReadExecutor::active_reads`] reaches (or already is at) `target`, waking on
    /// every transition rather than polling (21c-S18's own diagnostic seam — see
    /// [`ActiveReadCounter::wait_until_at_least`]'s own doc for the full rationale, INCLUDING what
    /// this confirms and does NOT confirm). Also returns when the high-water mark since
    /// [`ServerReadExecutor::reset_active_reads_peak`] reached `target`, so it confirms "N reads held an
    /// execution permit at the same instant at some point since the reset (they may have finished
    /// already)". Lets a caller (the read-concurrency audit) confirm that before spawning further
    /// work, replacing a `yield_now`-polling gate a Codex Architectural review found was not formally
    /// deterministic for spawn ORDER.
    pub(crate) async fn wait_until_active_reads_at_least(&self, target: usize) {
        self.active.wait_until_at_least(target).await;
    }

    /// Restarts the active-read high-water mark that [`Self::wait_until_active_reads_at_least`] also
    /// consults, so the wait means "reached `target` since this call". Diagnostic only: no production
    /// read path reads the mark.
    pub(crate) fn reset_active_reads_peak(&self) {
        self.active.reset_peak();
    }

    /// The number of reads admitted but NOT yet holding an execution permit (INCLUDING the FIFO
    /// front waiting on it) — the live admission queue depth (Slice 10b), maintained by the `QueuedGuard`
    /// RAII token. Excludes both active reads and finished-but-undrained handles.
    pub(crate) fn read_queue_depth(&self) -> usize {
        self.gate.queue_depth()
    }

    /// Acquire the shared execution permit and perform the queued-to-active counter transition.
    /// Registered cancellation is observed only while queued; a successful permit leaves each
    /// family's existing post-permit cancellation behavior unchanged. Cancellation has explicit
    /// priority when it and the deadline/permit result are co-ready in the same poll.
    async fn acquire_execution_permit(
        &self,
        cancel: &CancellationToken,
        deadline: Option<Deadline>,
        registration: &ReadRegistration,
    ) -> Result<ActivePermit, ServerReadError> {
        if cancel.is_cancelled() {
            return Err(ServerReadError::Cancelled);
        }

        let queued = QueuedGuard::new(self.gate.queue_depth_counter());
        let notify = Arc::new(Notify::new());
        let cancel_notify = Arc::clone(&notify);
        let _cancel_subscription = cancel.register(move || cancel_notify.notify_one());

        let acquire = async {
            match deadline.and_then(|d| d.remaining()) {
                Some(remaining) => {
                    match tokio::time::timeout(remaining, Arc::clone(&self.sem).acquire_owned())
                        .await
                    {
                        Ok(Ok(permit)) => Ok(permit),
                        Ok(Err(_)) => Err(ServerReadError::Internal),
                        Err(_elapsed) => Err(ServerReadError::DeadlineExceeded),
                    }
                }
                None => Arc::clone(&self.sem)
                    .acquire_owned()
                    .await
                    .map_err(|_| ServerReadError::Internal),
            }
        };

        let permit = tokio::select! {
            biased;
            _ = notify.notified() => return Err(ServerReadError::Cancelled),
            result = acquire => result,
        };
        let permit = match permit {
            Ok(permit) => permit,
            Err(ServerReadError::DeadlineExceeded) => {
                registration
                    .claim_cause(QueryTerminalOutcome::Reason(WireTerminalReason::Deadline));
                return Err(ServerReadError::DeadlineExceeded);
            }
            Err(error) => return Err(error),
        };
        // Memory is taken here, so that waiting reads hold none. A refusal returns both the permit and
        // the place in the queue.
        let budget = self.gate.reserve_query_budget()?;
        // Dequeued -> active in one straight-line step on this future's poll clock. No await or
        // early return may separate the queue decrement from active-permit construction.
        drop(queued);
        #[cfg(test)]
        if let Some(counter) = &self.hook.permit_acquisitions {
            counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
        Ok(ActivePermit::new(permit, budget, Arc::clone(&self.active)))
    }

    /// Parse + classify a read statement BEFORE any registration/admission/permit (Phase 5 Slice 20.2
    /// S3f3; factored so the production [`ServerReadExecutor::execute_read_registered`] and the
    /// test-only [`ServerReadExecutor::execute_read`] harness share this prefix rather than duplicating
    /// it — mirrors `WriterLane::parse_and_classify_write`): a non-read class is
    /// [`ServerReadError::NotAReadStatement`]; an `EXPLAIN`/`PROFILE` modifier is the distinct
    /// [`ServerReadError::UnsupportedModifier`].
    fn parse_and_classify_read(src: &str) -> Result<ParsedStatement, ServerReadError> {
        // 1. Parse + classify BEFORE the permit (BINDING #4). EXPLAIN/PROFILE are read-CLASS but their
        //    result models land later — return the modifier error, distinct from a write/DDL error.
        let parsed = parse_statement(src).map_err(ServerReadError::Parse)?;
        if parsed.modifier.is_some() {
            return Err(ServerReadError::UnsupportedModifier);
        }
        // The ONE canonical classifier (`ParsedStatement::class`), never a re-implementation.
        match parsed.class() {
            StatementClass::Read => Ok(parsed),
            other => Err(ServerReadError::NotAReadStatement { class: other }),
        }
    }

    /// Admit and start one read, returning a [`ServerReadHandle`] the caller drains with
    /// [`ServerReadHandle::next_batch`]. Steps: parse + classify BEFORE any registration/admission/
    /// permit (a rejected statement never acquires a permit, opens a snapshot, or mints a registration
    /// wrapper); acquire the permit (waits if at cap); spawn the blocking drive (snapshot AFTER the
    /// permit); then await the FIRST channel event — `Columns` → build the handle; a pre-columns
    /// terminal → return its error directly (no handle); an unexpected close/message →
    /// [`ServerReadError::Internal`].
    ///
    /// This is a thin parse+classify wrapper (Phase 5 Slice 13a) over
    /// [`ServerReadExecutor::execute_read_parsed_registered`], which holds the rest of the body (steps
    /// 2+) verbatim. The split lets [`crate::ExecutionService::execute_query`]'s `Auto` mode route an
    /// ALREADY-parsed statement to the same non-re-parsing continuation, honoring the global "parse
    /// exactly once before dispatch" rule.
    ///
    /// The caller supplies both `cancel` (Phase 5 Slice 20.2 S3c) and `registration` (S3f3):
    /// [`crate::ExecutionService::execute_read`] mints the real per-request token BEFORE this call so it
    /// can register the exact token the producer observes with the lifecycle fence, then hands both the
    /// token and the resulting [`WorkRegistration`] in here — this method mints neither.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn execute_read_registered(
        &self,
        src: String,
        params: HashMap<String, Value>,
        cancel: CancellationToken,
        registration: WorkRegistration,
        handoff: WorkHandoff,
    ) -> Result<ServerReadHandle, ServerReadError> {
        let parsed = Self::parse_and_classify_read(&src)?;
        // The direct single-lane entry point carries no transport-generated correlation id (only
        // `ExecutionService::execute_query` threads one); the query-log `request_id` is empty here. It
        // passes no deadline — exactly what `execute_read_parsed` did internally before the Slice 19.2
        // control seam (D7).
        self.execute_read_parsed_registered(
            src,
            parsed,
            params,
            None,
            cancel,
            None,
            registration,
            handoff,
            ReadTerminalAuthority::Producer,
        )
        .await
    }

    /// The preserved test-only direct-executor harness (Phase 5 Slice 20.2 S3f3), keeping the pre-S3f3
    /// `execute_read` signature/behavior for callers that intentionally bypass `ExecutionService` (this
    /// module's own tests, exercised widely below): it mints no real lifecycle registration, carrying
    /// [`ReadRegistration::UnregisteredHarness`] into the shared implementation instead.
    #[cfg(test)]
    pub(crate) async fn execute_read(
        &self,
        src: String,
        params: HashMap<String, Value>,
        cancel: CancellationToken,
    ) -> Result<ServerReadHandle, ServerReadError> {
        let parsed = Self::parse_and_classify_read(&src)?;
        self.execute_read_parsed(src, parsed, params, None, cancel, None)
            .await
    }

    /// The rest of [`ServerReadExecutor::execute_read_registered`]'s body (steps 2+), taking an
    /// ALREADY-parsed and ALREADY-classified statement (Phase 5 Slice 13a) plus the caller's
    /// [`WorkRegistration`] (S3f3). **`pub(crate)`**, reached only via `execute_read_registered` above
    /// (which parses+classifies first) or via [`crate::ExecutionService::execute_query_controlled`]'s
    /// plain Read-class arm (which parses+classifies exactly once itself, then routes here without
    /// re-parsing).
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn execute_read_parsed_registered(
        &self,
        src: String,
        parsed: ParsedStatement,
        params: impl Into<Parameters>,
        request_id: Option<&str>,
        cancel: CancellationToken,
        deadline: Option<Deadline>,
        registration: WorkRegistration,
        handoff: WorkHandoff,
        terminal_authority: ReadTerminalAuthority,
    ) -> Result<ServerReadHandle, ServerReadError> {
        self.execute_read_parsed_impl(
            src,
            parsed,
            params,
            request_id,
            cancel,
            deadline,
            ReadRegistration::Held(registration),
            ReadSubmissionHandoff::Held(handoff),
            terminal_authority,
        )
        .await
    }

    /// The preserved test-only direct-executor harness (Phase 5 Slice 20.2 S3f3), keeping the pre-S3f3
    /// `execute_read_parsed` signature/behavior for callers that intentionally bypass `ExecutionService`
    /// (this module's own `execute_read` harness above): it mints no real lifecycle registration,
    /// carrying [`ReadRegistration::UnregisteredHarness`] into the shared implementation instead.
    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn execute_read_parsed(
        &self,
        src: String,
        parsed: ParsedStatement,
        params: HashMap<String, Value>,
        request_id: Option<&str>,
        cancel: CancellationToken,
        deadline: Option<Deadline>,
    ) -> Result<ServerReadHandle, ServerReadError> {
        self.execute_read_parsed_impl(
            src,
            parsed,
            params,
            request_id,
            cancel,
            deadline,
            ReadRegistration::UnregisteredHarness,
            ReadSubmissionHandoff::UnregisteredHarness,
            ReadTerminalAuthority::Producer,
        )
        .await
    }

    /// The one private convergence point (Phase 5 Slice 20.2 S3f3) shared by the registered production
    /// entry and the test-only harness above — never a duplicated admission/spawn/handshake
    /// implementation; they differ only in the [`ReadRegistration`] they carry. Implements the full
    /// streaming fan-out: a CLONE of
    /// `registration` travels into the spawned [`StreamingReadUnwindOwner`] (the common ancestor of the
    /// producer/batch chain), while the value ITSELF becomes the returned [`ServerReadHandle`]'s field
    /// on the success path — so a caller-side early return before that point releases only this
    /// not-yet-fanned-out original, never the producer's own clone.
    #[allow(clippy::too_many_arguments)]
    async fn execute_read_parsed_impl(
        &self,
        src: String,
        parsed: ParsedStatement,
        params: impl Into<Parameters>,
        request_id: Option<&str>,
        cancel: CancellationToken,
        deadline: Option<Deadline>,
        registration: ReadRegistration,
        handoff: ReadSubmissionHandoff,
        terminal_authority: ReadTerminalAuthority,
    ) -> Result<ServerReadHandle, ServerReadError> {
        // 2. ADMISSION (Slice 10b), BEFORE the execution permit: bound total in-flight + channel slots.
        //    A rejected read acquires no execution permit, opens no snapshot, and fans the registration
        //    out to no owner — it simply drops with this returning future. `admit` rolls back its own
        //    partial state on failure (RAII).
        let parts = self.gate.admit(self.batch_channel_capacity)?;
        // Held while the read waits and runs.
        let params = self.gate.charge_params(params)?;

        // 3-4. Mark this read queued, then acquire the execution permit through the one shared FIFO/
        // deadline-aware queued-to-active transition. A waiting read has opened no snapshot. Dropping
        // the wait rolls back the queue depth plus `parts`; a deadline expiry acquires no permit and
        // spawns no producer. `Deadline::remaining()` is recomputed here and again at the first-event
        // handshake below, so each stage bounds only its own remaining budget.
        let mut disconnect_guard =
            CancelOnDrop::new(cancel.clone(), registration.query_registration());
        let exec_permit = match self
            .acquire_execution_permit(&cancel, deadline, &registration)
            .await
        {
            Ok(permit) => permit,
            Err(error) => {
                disconnect_guard.disarm();
                return Err(error);
            }
        };

        // 5. Per-query channels: a bounded row channel + a never-blocking terminal oneshot. The shared
        //    cancel token is now SUPPLIED by the caller (Slice 19.2, D7) — the direct entry point mints
        //    a fresh one (unchanged behavior), while `ExecutionService::execute_query_controlled` hands
        //    in the request's own token so a gRPC handler/stream drop (or its deadline timer) reaches
        //    this producer.
        let (batch_tx, mut batch_rx) =
            mpsc::channel::<ServerReadMessage>(self.batch_channel_capacity);
        let (terminal_tx, terminal_rx) = oneshot::channel::<Terminal>();

        // 6. Move one aggregate owner onto a blocking thread — INCLUDING the row sender, its
        //    SENDER-side channel-slot share, terminal capability, execution permit, task backend/claim/
        //    payload, AND a CLONE of the Reader registration (Phase 5 Slice 20.3-Q11). The sink borrows
        //    the aggregate's sender/token/governor/registration; only successfully constructed batches
        //    receive independent registration clones. Rust field declaration order is the every-exit
        //    release authority, with the producer registration physically last.
        //    spawn_blocking's JoinHandle is intentionally dropped (fire-and-forget; dropping it does not
        //    cancel a blocking task). A named binding (`_handle`, not `let _`) detaches without the
        //    let-underscore-future lint.
        let (task_db, serving_guard) = match self.acquire() {
            Ok(acquired) => acquired,
            Err(error) => {
                disconnect_guard.disarm();
                return Err(error);
            }
        };
        let task_cancel = cancel.clone();
        let sender_slot_res = parts.sender_slot_share();
        // Own the borrowed correlation id (Slice 16a) so it survives onto the `spawn_blocking`
        // read thread with the rest of the bundle; borrowed `.as_deref()` only at the leaf.
        let owned_request_id = request_id.map(Arc::from);
        let producer_registration = registration.clone();
        let owner = StreamingReadUnwindOwner {
            row_tx: Some(batch_tx),
            sender_slot_res: Some(sender_slot_res),
            snapshot: None,
            db: Some(task_db),
            exec_permit: Some(exec_permit),
            terminal_tx: Some(terminal_tx),
            serving_guard: Some(serving_guard),
            src,
            parsed,
            params,
            cancel: task_cancel,
            query_threads: self.query_threads.get().cloned(),
            slow_client_timeout: self.slow_client_timeout,
            request_id: owned_request_id,
            terminal_authority,
            registration: producer_registration,
        };
        #[cfg(test)]
        let hook = self.hook.clone();
        // Phase 5 Slice 20.3-Q03: the Q02 submission handoff brackets ONLY the nonblocking
        // `spawn_blocking` call below — `begin_submission` immediately before it, the guard dropped
        // immediately after, never across an `.await` or the spawned closure's own execution. The
        // pre-submission hold check borrows `hook` before it moves into the closure below.
        #[cfg(test)]
        if let Some(hold) = &hook.pre_stream_submission_hold {
            hold.enter();
        }
        let submission_guard = match handoff.begin_submission() {
            Ok(guard) => guard,
            Err(error) => {
                disconnect_guard.disarm();
                return Err(error);
            }
        };
        // Captured on the async side, at dispatch, so which reads are held is decided by when they were
        // dispatched and not by when their blocking thread happens to run.
        #[cfg(feature = "occupier-hold")]
        let occupier_hold = self
            .occupier_hold
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        let _handle = tokio::task::spawn_blocking(move || {
            #[cfg(feature = "occupier-hold")]
            if let Some(hold) = occupier_hold {
                hold.wait_until_open();
            }
            run_server_read(
                owner,
                #[cfg(test)]
                hook,
            );
        });
        drop(submission_guard);

        // 7. First-event handshake. A cancellation guard claims Disconnect before cancelling the token
        //    if THIS future is dropped while awaiting the first event (so the drive stops promptly instead
        //    of only noticing on its next channel send). When a deadline is supplied (Slice 19.2, D7),
        //    the WAIT for the first event is bounded by it: on expiry before any columns arrive, the
        //    guard (dropped on the early return) cancels the token and the still-owned admission `parts`
        //    drops, releasing the inflight slot + the receiver's channel-slot share. The `spawn_blocking` producer is not
        //    force-abortable: it keeps its permit/snapshot until it observes the shared token at a
        //    canonical drive checkpoint and unwinds. A full payload-Batch retry also polls that token
        //    promptly, while the configured slow-client timeout remains an independent cap; the Columns
        //    publish attempt remains unaffected by cancellation alone.
        let first_event = match deadline.and_then(|d| d.remaining()) {
            // A live, non-saturated deadline: bound the first-event wait.
            Some(remaining) => match tokio::time::timeout(remaining, batch_rx.recv()).await {
                Ok(event) => event,
                Err(_elapsed) => {
                    registration.claim_cause_and_cancel(
                        QueryTerminalOutcome::Reason(WireTerminalReason::Deadline),
                        &cancel,
                    );
                    disconnect_guard.disarm();
                    return Err(ServerReadError::DeadlineExceeded);
                }
            },
            // No deadline, or a saturated (never-expires) one: wait without a timer.
            None => batch_rx.recv().await,
        };
        let result = match first_event {
            // On `Columns`, the consumer-side admission lease (inflight slot + receiver slot share) transfers into the handle — released on terminal consumption OR handle drop.
            // The ORIGINAL Reader registration share (S3f3) transfers here too — the handle keeps
            // it through `finish()`, releasing it only on the handle's own `Drop`.
            Some(ServerReadMessage::Columns(columns)) => Ok(ServerReadHandle {
                columns,
                rx: Some(batch_rx),
                terminal: Some(terminal_rx),
                lease: Some(parts.into_lease()),
                cancel,
                done: false,
                cancel_on_drop: true,
                terminal_authority,
                owes_final_claim: false,
                registration,
            }),
            // A batch before columns is impossible by the chunked-seam contract.
            Some(ServerReadMessage::Batch(_)) => Err(ServerReadError::Internal),
            // No columns: a pre-columns terminal (begin_read/prepare failed, or a panic before
            // columns). Read the oneshot terminal; `parts` (inflight + channel slots) drops on return,
            // releasing admission capacity (the task's sender slot share drops when it exits). The
            // still-owned `registration` (this future's original share) drops with this return too —
            // the producer's own clone (in `StreamingReadUnwindOwner`) is unaffected and keeps the
            // class registered until the producer itself finishes.
            None => match terminal_rx.await {
                Ok(Terminal::Err(e)) => Err(e),
                // `Done` before any columns is impossible. A buffered-consumer producer left the
                // claim to this (never-built) consumer, so settle it before reporting `Internal`.
                Ok(Terminal::Done) => {
                    if terminal_authority == ReadTerminalAuthority::BufferedConsumer {
                        registration.claim_terminal(QueryTerminalOutcome::Error(
                            ServerReadError::Internal.code(),
                        ));
                        registration.retire_query();
                    }
                    Err(ServerReadError::Internal)
                }
                // The terminal sender dropped without sending — a broken invariant.
                Err(_) => Err(ServerReadError::Internal),
            },
        };
        disconnect_guard.disarm();
        result
    }

    /// Admit and run ONE read-class dispatch statement — an `EXPLAIN` of anything, or a `PROFILE` of a
    /// read — returning a single [`StatementOutcome`] directly (NOT a [`ServerReadHandle`]: there is no
    /// batch stream for a single plan-document/render outcome) (Phase 5 Slice 14d). **`pub(crate)`**,
    /// reached only via [`crate::ExecutionService::execute_query`]'s class-then-modifier routing, which
    /// parses+classifies exactly once itself, then routes a `StatementClass::Read` statement carrying a
    /// modifier here without re-parsing. A `PROFILE`-of-a-write instead has effective class `Write`, so
    /// it naturally routes to the writer lane's dispatch job (Slice 14c) — never here.
    ///
    /// It reuses the SAME admission machinery [`ServerReadExecutor::execute_read_parsed`] uses (the
    /// bounded FIFO admission gate + the execution permit), but — because it returns a single owned
    /// outcome and holds NO long-lived handle — it CANNOT split its admission state the way the
    /// streaming path does. The streaming path moves the execution permit / service-guard share /
    /// sender-slot share into `spawn_blocking` while the inflight permit +
    /// receiver-slot share become the returned handle's lease (released only when that longer-lived
    /// handle drops). This path has no handle, so the ENTIRE admission bundle — the [`ActivePermit`],
    /// the `Arc<`[`ActiveServiceGuard`]`>` share, AND the WHOLE [`AdmissionParts`](crate::admission)
    /// (inflight permit + `OutputChannel` slot reservation together) — moves into
    /// the `spawn_blocking` closure and releases ONLY when that closure actually finishes, NEVER on a
    /// dropped caller future: the blocking work is uncancellable, so releasing admission early while it
    /// still ran would under-account the governor.
    ///
    /// The dispatch drive runs inside [`std::panic::catch_unwind`] on the `spawn_blocking` thread (the
    /// read-side convention — this path DOES use `spawn_blocking`, matching the read executor's own
    /// thread model), through the shared `grax_query::dispatch` engine against `db.storage()` with the
    /// service's `db.governor()` and the plan-shape-conditional `Caps`
    /// ([`DispatchedStatement::default_caps`](grax_query::DispatchedStatement::default_caps),
    /// sub-slice 4b/ADR-084) plus the standard [`QueryLogOpts`] construction. It yields the
    /// engine's own [`StatementOutcome`] directly (a `Plan` for EXPLAIN/PROFILE, or a read `Rows`); a
    /// dispatch/execution failure becomes the typed [`ServerReadError::Dispatch`]/
    /// [`ServerReadError::Statement`], a caught panic a sanitized [`ServerReadError::Panicked`]. The
    /// registered queued permit wait observes cancellation. After a successful permit and spawn, the
    /// dispatch engine still observes neither cancellation nor the deadline, so the spawned suffix
    /// installs NO `CancelOnDrop`: a dropped caller future leaves the blocking task running and
    /// releasing admission on its own completion.
    ///
    /// The optional `deadline` (Slice 19.2, D7) bounds the two AWAITS only — the permit-acquire wait and
    /// the post-`spawn_blocking` terminal wait — never the blocking dispatch itself: a timed-out caller
    /// gets [`ServerReadError::DeadlineExceeded`], but the background task keeps its admission/governor
    /// ownership until it actually finishes on its own (truthfully uncancellable-after-`spawn_blocking`;
    /// no force-cancel of the spawned task's resources).
    ///
    /// This is the production, REGISTERED entry (Phase 5 Slice 20.2 S3f2): the caller's
    /// [`WorkRegistration`] is carried through admission/the permit wait, then MOVED into the
    /// `spawn_blocking` closure alongside the rest of the admission bundle, so a dropped caller future
    /// leaves the still-running uncancellable dispatch registered. Reached only via
    /// [`crate::ExecutionService::execute_query_controlled`]'s Read-class-with-modifier arm.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn execute_dispatch_read_parsed_registered(
        &self,
        src: String,
        parsed: ParsedStatement,
        params: impl Into<Parameters>,
        request_id: Option<&str>,
        deadline: Option<Deadline>,
        registration: WorkRegistration,
        handoff: WorkHandoff,
    ) -> Result<ResolvedStatementOutcome, ServerReadError> {
        let cancel = registration.cancellation().clone();
        self.execute_dispatch_read_parsed_impl(
            src,
            parsed,
            params,
            request_id,
            cancel,
            deadline,
            ReadRegistration::Held(registration),
            ReadSubmissionHandoff::Held(handoff),
        )
        .await
    }

    /// The preserved test-only direct-executor harness (Phase 5 Slice 20.2 S3f2), keeping the pre-S3f2
    /// `execute_dispatch_read_parsed` signature/behavior for callers that intentionally bypass
    /// `ExecutionService` (this module's own tests): it mints no real lifecycle registration, carrying
    /// [`ReadRegistration::UnregisteredHarness`] into the shared implementation instead.
    #[cfg(test)]
    pub(crate) async fn execute_dispatch_read_parsed(
        &self,
        src: String,
        parsed: ParsedStatement,
        params: HashMap<String, Value>,
        request_id: Option<&str>,
        deadline: Option<Deadline>,
    ) -> Result<ResolvedStatementOutcome, ServerReadError> {
        self.execute_dispatch_read_parsed_impl(
            src,
            parsed,
            params,
            request_id,
            CancellationToken::new(),
            deadline,
            ReadRegistration::UnregisteredHarness,
            ReadSubmissionHandoff::UnregisteredHarness,
        )
        .await
    }

    /// The one private convergence point (Phase 5 Slice 20.2 S3f2, extended by 20.3-Q04) shared by the
    /// registered production entry and the test-only harness above — never a duplicated admission/
    /// dispatch/drive implementation; they differ only in the [`ReadRegistration`]/
    /// [`ReadSubmissionHandoff`] pair they carry (`Held`/`Held` for production, both
    /// `UnregisteredHarness` for the intentionally-bypassing test harness).
    #[allow(clippy::too_many_arguments)]
    async fn execute_dispatch_read_parsed_impl(
        &self,
        src: String,
        parsed: ParsedStatement,
        params: impl Into<Parameters>,
        request_id: Option<&str>,
        cancel: CancellationToken,
        deadline: Option<Deadline>,
        registration: ReadRegistration,
        handoff: ReadSubmissionHandoff,
    ) -> Result<ResolvedStatementOutcome, ServerReadError> {
        // 2. ADMISSION (Slice 10b), BEFORE the execution permit — the SAME `admit` call the streaming
        //    path uses. It reserves the channel-slot bytes sized for a multi-batch stream, which
        //    over-reserves relative to what a single `StatementOutcome` needs; that over-reservation is
        //    acceptable and, crucially, keeps the charge governed by `OutputChannel` here and by the
        //    execution permit's `Query` budget — NOT an ungoverned bypass.
        let parts = self.gate.admit(self.batch_channel_capacity)?;
        let params = self.gate.charge_params(params)?;

        let mut disconnect_guard =
            CancelOnDrop::new(cancel.clone(), registration.query_registration());
        let exec_permit = match self
            .acquire_execution_permit(&cancel, deadline, &registration)
            .await
        {
            Ok(permit) => permit,
            Err(error) => {
                disconnect_guard.disarm();
                return Err(error);
            }
        };

        // 5. A never-blocking terminal oneshot carries the single outcome. The ENTIRE admission bundle
        //    moves onto the blocking thread as one `DispatchReadUnwindOwner` aggregate (Phase 5 Slice
        //    20.3-Q12): the execution `ActivePermit`, the serving-claim share, and the WHOLE `parts` —
        //    NOT split via `into_lease`/`sender_slot_share`, because there is no handle to hold any
        //    partial lease.
        let (terminal_tx, terminal_rx) =
            oneshot::channel::<Result<ResolvedStatementOutcome, ServerReadError>>();
        let (db, guard) = match self.acquire() {
            Ok(acquired) => acquired,
            Err(error) => {
                disconnect_guard.disarm();
                return Err(error);
            }
        };
        // Own the borrowed correlation id (Slice 16a) so it moves into the task owner with the rest of
        // the bundle; borrowed `.as_deref()` at the dispatch/log leaves.
        let request_id = request_id.map(Arc::from);
        // The test hook is cloned into the blocking closure exactly as the streaming path clones its
        // own (compiled out of production); its `Arc`-backed latches make the clone cheap and the state
        // shared with the test. Used by the Slice 14d `dispatch_drive_hold` resource-lifetime proof and
        // the 20.3-Q12 post-prepare panic-order proof.
        #[cfg(test)]
        let hook = self.hook.clone();

        // One non-cloneable aggregate (Phase 5 Slice 20.3-Q12 / F-R2, reused unaltered from Q11): Rust's
        // generated field-drop order is the every-exit release authority, with the Reader dispatch
        // registration physically last. Constructed BEFORE the submission-handoff attempt so a sealed
        // loser also releases through this exact order (`DispatchReadUnwindOwner` defines the order).
        let terminal_registration = registration.query_registration();
        let deadline_registration = terminal_registration.clone();
        let reconciliation_registration = terminal_registration.clone();
        let owner = DispatchReadUnwindOwner {
            admission: Some(parts),
            db: Some(db),
            exec_permit: Some(exec_permit),
            terminal_tx: Some(terminal_tx),
            serving_guard: Some(guard),
            src,
            parsed: Some(parsed),
            params,
            request_id,
            query_threads: self.query_threads.get().cloned(),
            registration,
        };

        // Phase 5 Slice 20.3-Q04: the Q02 submission handoff brackets ONLY the nonblocking
        // `spawn_blocking` call below — `begin_submission` immediately before it, the guard dropped
        // immediately after, never across an `.await` or the spawned closure's own execution. This
        // synchronous hold check runs directly in async caller code (not inside a blocking task),
        // matching Q03's `pre_stream_submission_hold` convention; it borrows `hook` before `hook`
        // itself moves into the closure below.
        #[cfg(test)]
        if let Some(hold) = &hook.pre_dispatch_submission_hold {
            hold.enter();
        }
        let submission_guard = match handoff.begin_submission() {
            Ok(guard) => guard,
            Err(error) => {
                disconnect_guard.disarm();
                return Err(error);
            }
        };

        let _handle = tokio::task::spawn_blocking(move || {
            run_dispatch_read(
                owner,
                #[cfg(test)]
                hook,
            );
        });
        drop(submission_guard);

        // 6. Await the single terminal, BOUNDED by the deadline (Slice 19.2, D7). Unlike the registered
        //    queued permit wait, this post-spawn suffix installs no `CancelOnDrop` (the dispatch engine
        //    does not observe cancellation); on a deadline timeout the caller gets
        //    `DeadlineExceeded` while the background blocking task keeps its admission until it finishes
        //    on its own (truthfully uncancellable-after-`spawn_blocking`). A sender dropped without
        //    sending is a broken invariant (`Internal`) — the closure always sends.
        let terminal = async {
            match deadline.and_then(|d| d.remaining()) {
                Some(remaining) => match tokio::time::timeout(remaining, terminal_rx).await {
                    Ok(Ok(result)) => result,
                    Ok(Err(_)) => Err(ServerReadError::Internal),
                    Err(_elapsed) => {
                        if let Some(registration) = deadline_registration {
                            registration.claim_cause(QueryTerminalOutcome::Reason(
                                WireTerminalReason::Deadline,
                            ));
                        }
                        Err(ServerReadError::DeadlineExceeded)
                    }
                },
                None => match terminal_rx.await {
                    Ok(result) => result,
                    Err(_) => Err(ServerReadError::Internal),
                },
            }
        };
        tokio::pin!(terminal);
        let cause = async {
            match terminal_registration {
                Some(registration) => registration.wait_for_signal_cause().await,
                None => std::future::pending().await,
            }
        };
        tokio::pin!(cause);
        let result = tokio::select! {
            biased;
            () = &mut cause => Err(ServerReadError::Cancelled),
            result = &mut terminal => result,
        };
        disconnect_guard.disarm();
        // A cause is notified while holding the terminal mutex, so a competing publisher cannot
        // send an already-computed success before the waiter can observe that winner. Reconcile
        // defensively as well: the authority remains terminal truth if a completed oneshot and a
        // cause become ready together.
        match result {
            Ok(_)
                if reconciliation_registration
                    .as_ref()
                    .is_some_and(|registration| {
                        !matches!(
                            registration.terminal_outcome(),
                            None | Some(QueryTerminalOutcome::Clean)
                        )
                    }) =>
            {
                Err(ServerReadError::Cancelled)
            }
            result => result,
        }
    }

    /// Admit and run ONE governed ADMIN read against a counted storage snapshot (Phase 5 Slice 18.1,
    /// decisions D3/A9). Modeled on
    /// [`ServerReadExecutor::execute_dispatch_read_parsed_registered`]: it reuses the
    /// SAME bounded FIFO admission gate + execution permit + `spawn_blocking` snapshot-after-permit
    /// machinery, so an admin read is NEVER a raw ungoverned `spawn_blocking` and never blocks the
    /// reactor.
    ///
    /// `f(&SnapshotRead, &mut Reservation)` runs a storage-owned CHARGED projection on the blocking thread
    /// inside [`std::panic::catch_unwind`]; its returned `T` is wrapped in an [`AdminRead`] together
    /// with the grown per-query `Query` reservation. That reservation TRAVELS with the result to the
    /// handler and releases only when the handler drops the `AdminRead` post-encode (ADR-058); the
    /// concurrency permit + serving-claim share + the counted snapshot all release at the closure's
    /// end, BEFORE the terminal is published (BINDING #3). The inflight slot + channel-slot share are
    /// dropped the instant execution begins (the query budget, taken from the execution permit, goes with the result).
    ///
    /// The registered queued permit wait is cancellation-aware. After a successful permit and spawn,
    /// the WHOLE admission bundle moves into the unchanged uncancellable blocking closure and NO
    /// `CancelOnDrop` is installed, so a DROPPED caller future never releases admission early — release
    /// happens exactly when the blocking task completes (an undeliverable `AdminRead` is dropped there,
    /// releasing its reservation too).
    ///
    /// # Errors
    /// A [`ServerReadError`]: `AdmissionFull`/`Resource`/`ArithmeticOverflow` from admission, a
    /// `Cancelled` from the registered queued permit wait, a [`ServerReadError::Storage`] from opening
    /// the counted snapshot (`Busy` = snapshot exhaustion) or from the charged projection
    /// (`Codec`/`Corrupt`/`Io`/`Busy`/`Resource`), a `Panicked` from a caught panic, or `Internal` for a
    /// broken channel invariant.
    ///
    /// This is the production, REGISTERED entry (Phase 5 Slice 20.2 S3f2): the caller's
    /// [`WorkRegistration`] is carried through admission/the permit wait, then MOVED into the blocking
    /// closure as its task share; on success a CLONE travels in the returned [`AdminRead`] (beside
    /// `_charge`), so task completion alone does not remove the lifecycle class entry. Reached
    /// only via [`crate::ExecutionService::index_job`]/`list_indexes`/`schema`.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn execute_admin_read_registered<T, F>(
        &self,
        f: F,
        registration: WorkRegistration,
        handoff: WorkHandoff,
    ) -> Result<AdminRead<T>, ServerReadError>
    where
        T: Send + 'static,
        F: FnOnce(&SnapshotRead, &mut Reservation) -> Result<T, StorageError> + Send + 'static,
    {
        let cancel = registration.cancellation().clone();
        self.execute_admin_read_impl(
            f,
            cancel,
            ReadRegistration::Held(registration),
            ReadSubmissionHandoff::Held(handoff),
        )
        .await
    }

    /// The preserved test-only direct-executor harness (Phase 5 Slice 20.2 S3f2), keeping the pre-S3f2
    /// `execute_admin_read` signature/behavior for callers that intentionally bypass `ExecutionService`
    /// (this module's own tests): it mints no real lifecycle registration, carrying
    /// [`ReadRegistration::UnregisteredHarness`] into the shared implementation instead.
    #[cfg(test)]
    pub(crate) async fn execute_admin_read<T, F>(
        &self,
        f: F,
    ) -> Result<AdminRead<T>, ServerReadError>
    where
        T: Send + 'static,
        F: FnOnce(&SnapshotRead, &mut Reservation) -> Result<T, StorageError> + Send + 'static,
    {
        self.execute_admin_read_impl(
            f,
            CancellationToken::new(),
            ReadRegistration::UnregisteredHarness,
            ReadSubmissionHandoff::UnregisteredHarness,
        )
        .await
    }

    /// The one private convergence point (Phase 5 Slice 20.2 S3f2, extended by 20.3-Q05) shared by the
    /// registered production entry and the test-only harness above — never a duplicated admission/
    /// projection implementation; they differ only in the [`ReadRegistration`]/[`ReadSubmissionHandoff`]
    /// pair they carry (`Held`/`Held` for production, both `UnregisteredHarness` for the
    /// intentionally-bypassing test harness).
    async fn execute_admin_read_impl<T, F>(
        &self,
        f: F,
        cancel: CancellationToken,
        registration: ReadRegistration,
        handoff: ReadSubmissionHandoff,
    ) -> Result<AdminRead<T>, ServerReadError>
    where
        T: Send + 'static,
        F: FnOnce(&SnapshotRead, &mut Reservation) -> Result<T, StorageError> + Send + 'static,
    {
        // 2. ADMISSION (Slice 10b), BEFORE the execution permit — the SAME `admit` the streaming/
        //    dispatch paths use (governed, never an ungoverned bypass).
        let parts = self.gate.admit(self.batch_channel_capacity)?;
        let mut exec_permit = self
            .acquire_execution_permit(&cancel, None, &registration)
            .await?;
        // The projection's budget outlives the execution slot: it goes with the result.
        let budget = exec_permit
            .budget
            .take()
            .expect("a permit that was just acquired holds its budget");

        // 5. The whole admission bundle moves onto the blocking thread as one `AdminReadUnwindOwner`
        //    aggregate (Phase 5 Slice 20.3-Q14); the terminal carries the owned `AdminRead` (with its
        //    travelling reservation) over a never-blocking oneshot.
        let (terminal_tx, terminal_rx) =
            oneshot::channel::<Result<AdminRead<T>, ServerReadError>>();
        let (db, guard) = self.acquire()?;
        #[cfg(test)]
        let hook = self.hook.clone();

        // One non-cloneable aggregate (Phase 5 Slice 20.3-Q14 / F-R2, reused unaltered from Q11/Q12):
        // Rust's generated field-drop order is the every-exit release authority, with the Reader
        // registration physically last. Constructed BEFORE the submission-handoff attempt so a sealed
        // loser also releases through this exact order (`AdminReadUnwindOwner` defines the order).
        let owner = AdminReadUnwindOwner {
            reservation: Some(AdminReservationState::Admission(parts, budget)),
            snapshot: None,
            db: Some(db),
            exec_permit: Some(exec_permit),
            terminal_tx: Some(terminal_tx),
            serving_guard: Some(guard),
            projection: Some(f),
            registration,
        };

        // Phase 5 Slice 20.3-Q05: the Q02 submission handoff brackets ONLY the nonblocking
        // `spawn_blocking` call below — `begin_submission` immediately before it, the guard dropped
        // immediately after, never across an `.await` or the spawned closure's own execution. This
        // synchronous hold check runs directly in async caller code (not inside a blocking task),
        // matching Q03/Q04's `pre_stream_submission_hold`/`pre_dispatch_submission_hold` convention; it
        // borrows `hook` before `hook` itself moves into the closure below.
        #[cfg(test)]
        if let Some(hold) = &hook.pre_admin_submission_hold {
            hold.enter();
        }
        let submission_guard = handoff.begin_submission()?;

        let _handle = tokio::task::spawn_blocking(move || {
            run_admin_read(
                owner,
                #[cfg(test)]
                hook,
            );
        });
        drop(submission_guard);

        // 6. Await the single terminal. No `CancelOnDrop` (the projection does not observe
        //    cancellation); a dropped caller future leaves the blocking task to finish and release.
        match terminal_rx.await {
            Ok(result) => result,
            Err(_) => Err(ServerReadError::Internal),
        }
    }
}

/// An execution permit bundled with the executor's `active_reads` counter (review #1): constructing it
/// (the instant a read dequeues, right where `read_queue_depth` is decremented) increments `active`;
/// dropping it (when the read releases its execution slot, before the terminal) releases the permit AND
/// decrements `active` together. This keeps `active_reads` on the SAME clock as `read_queue_depth` — the
/// future's poll progress — so the two counters can never overlap during tokio's internal permit handoff
/// (which would drop `available_permits()` to 0 before the woken waiter dequeues itself).
struct ActivePermit {
    /// The query budget of this execution slot. `None` once an admin projection has taken it to send
    /// with its result. Declared before the permit, so that it is back before the next read starts.
    budget: Option<Reservation>,
    /// Held for the whole execution; released (with the `active` decrement) on drop. Named with a
    /// leading underscore because it is held purely for its `Drop` (the permit release).
    _permit: OwnedSemaphorePermit,
    active: Arc<ActiveReadCounter>,
}

impl ActivePermit {
    fn new(
        permit: OwnedSemaphorePermit,
        budget: Reservation,
        active: Arc<ActiveReadCounter>,
    ) -> Self {
        active.increment();
        ActivePermit {
            budget: Some(budget),
            _permit: permit,
            active,
        }
    }
}

impl Drop for ActivePermit {
    fn drop(&mut self) {
        // The budget goes back first, so that whoever sees the count go down finds the memory free.
        // The permit, a field, goes last.
        drop(self.budget.take());
        self.active.decrement();
    }
}

/// The one non-cloneable streaming producer owner (Phase 5 Slice 20.3-Q11 / F-R2). Rust drops struct
/// fields in declaration order, so this declaration is the authoritative fallback release order on
/// every return or unwind. Normal completion uses narrow `Option::take` phases at established protocol
/// milestones; no custom `Drop` is needed or permitted.
struct StreamingReadUnwindOwner {
    /// The producer row-channel endpoint. `Some` until the drive is over.
    row_tx: Option<mpsc::Sender<ServerReadMessage>>,
    /// The producer's sender-side channel reservation share; the receiver share stays in the handle.
    sender_slot_res: Option<Arc<Reservation>>,
    /// The counted snapshot, absent until `begin_read` succeeds after permit acquisition.
    snapshot: Option<grax::ReadTxn>,
    /// The task's facade/backend clone and the source of its borrowed governor.
    db: Option<ReaderDb>,
    /// The execution semaphore permit and active-read-count owner.
    exec_permit: Option<ActivePermit>,
    /// The never-blocking terminal publication capability.
    terminal_tx: Option<oneshot::Sender<Terminal>>,
    /// This producer task's serving-claim share.
    serving_guard: Option<Arc<ActiveServiceGuard>>,

    // Remaining producer input/control payload, all physically before registration.
    src: String,
    parsed: ParsedStatement,
    params: ChargedParams,
    cancel: CancellationToken,
    query_threads: Option<Arc<QueryThreads>>,
    /// The maximum continuous-full duration before the output sink cancels this read.
    slow_client_timeout: Duration,
    /// The owned correlation id (Phase 5 Slice 16a), threaded onto the read thread so the query-log
    /// event (and any sanitized panic event) it emits carries the request's raw `request_id`. `None`
    /// when no id was supplied (the direct single-lane entry point); borrowed at the leaf.
    request_id: Option<Arc<str>>,
    /// Whether this producer or the consumer records a `Done` read's terminal (H3).
    terminal_authority: ReadTerminalAuthority,
    /// MUST remain the physically last field: no production field may ever be added after it. Rust's
    /// generated field drop must release every other producer-owned resource before this Reader
    /// registration share on every return and unwind.
    registration: ReadRegistration,
}

impl StreamingReadUnwindOwner {
    fn close_row_channel(&mut self) {
        drop(self.row_tx.take());
    }

    fn release_sender_slot(&mut self) {
        drop(self.sender_slot_res.take());
    }

    fn release_snapshot(&mut self) {
        drop(self.snapshot.take());
    }

    fn release_backend(&mut self) {
        drop(self.db.take());
    }

    fn release_execution(&mut self) {
        drop(self.exec_permit.take());
    }

    fn publish_terminal(&mut self, terminal: Terminal) {
        if self.terminal_authority == ReadTerminalAuthority::BufferedConsumer
            && matches!(terminal, Terminal::Done)
        {
            // The consumer owns the claim and retirement once `Done` is delivered. A failed send
            // means it is already gone (it recorded its own disconnect or a prior winner), so the
            // undeliverable completion is settled here instead.
            let delivered = self
                .terminal_tx
                .take()
                .is_some_and(|terminal_tx| terminal_tx.send(Terminal::Done).is_ok());
            if !delivered {
                self.registration
                    .claim_terminal(QueryTerminalOutcome::disconnect());
                self.registration.retire_query();
            }
            return;
        }
        let outcome = match &terminal {
            Terminal::Done => QueryTerminalOutcome::Clean,
            Terminal::Err(error) => QueryTerminalOutcome::Error(error.code()),
        };
        self.registration.claim_terminal(outcome);
        self.registration.retire_query();
        if let Some(terminal_tx) = self.terminal_tx.take() {
            let _ = terminal_tx.send(terminal);
        }
    }

    fn release_serving_claim(&mut self) {
        drop(self.serving_guard.take());
    }
}

/// The blocking-task body (runs on a tokio `spawn_blocking` thread). See the module doc for the
/// permit/snapshot/unwind ordering guarantees. The intact aggregate is never destructured: its field
/// declaration order is the every-exit release guarantee, and the normal convergence tail takes each
/// observable phase slot once before generated drop reaches the physically-last registration.
fn run_server_read(mut owner: StreamingReadUnwindOwner, #[cfg(test)] hook: TestHook) {
    // 22a-s8: attribute this task's query-log events to the session active when `hook` was
    // constructed, for this whole function's life (covers both the pre-drive observations below and
    // the `catch_unwind`-wrapped drive itself). Restores the blocking-pool thread's prior state on
    // return, so a later, unrelated task reusing this same OS thread is never contaminated.
    #[cfg(test)]
    let _capture_enter = hook.capture_token.as_ref().map(|t| t.enter());
    #[cfg(test)]
    let producer_drop_steps = hook.streaming_producer_drop_steps.clone();

    // Test-only: record this task's START (permit already acquired in `execute_read`) so a FIFO test can
    // assert execution-permit ACQUISITION order (at `max_read_concurrency = 1`, tasks run serially, so
    // this log is FIFO start order — never completion order).
    #[cfg(test)]
    if let Some(log) = &hook.start_log {
        log.lock().unwrap().push(owner.src.clone());
    }
    #[cfg(test)]
    if let Some(payload) = &hook.panic_outside_drive {
        panic!("{payload}");
    }

    // Snapshot construction + the full canonical drive are isolated by catch_unwind. The sink borrows
    // the intact owner's sender, token, governor, registration, and test hook; a successful Batch still
    // receives its own registration clone at construction. AssertUnwindSafe is sound: after the catch
    // we read panic-report inputs immutably, mutate the owner only through narrow non-panicking
    // `Option::take()` phase methods, and run the same infallible resource drops and terminal send.
    let drive_result: std::thread::Result<Result<(), ServerReadError>> =
        catch_unwind(AssertUnwindSafe(|| {
            let _panic_guard = crate::panic_hook::ExecutionUnitPanicGuard::new();
            // The snapshot opens AFTER the permit, through the shared TxnRegistry. A registry cap
            // breach is the discriminant-matched `StorageError::Busy` → terminal `StorageBusy`; any
            // other begin_read failure surfaces as a `Query` error.
            let rtxn = match owner.db.as_ref().expect("backend is live").begin_read() {
                Ok(rtxn) => rtxn,
                Err(e) => return Err(classify_begin_read_error(e)),
            };
            owner.snapshot = Some(rtxn);
            let snapshot = owner.snapshot.as_ref().expect("snapshot was just stored");
            let db = owner.db.as_ref().expect("backend is live");
            let mut sink = ChannelChunkSink {
                tx: owner.row_tx.as_ref().expect("row sender is live"),
                cancel: &owner.cancel,
                slow_client_timeout: owner.slow_client_timeout,
                watched_by_transport: owner.terminal_authority
                    == ReadTerminalAuthority::TransportProducer,
                full_since: None,
                catalog: snapshot.catalog(),
                governor: db.governor(),
                name_error: None,
                registration: &owner.registration,
                #[cfg(test)]
                hook: &hook,
            };
            let drive = drive_chunked_read_on(
                snapshot,
                &owner.src,
                &owner.parsed,
                &owner.params,
                server_read_batch_rows(),
                &owner.cancel,
                owner.request_id.as_deref(),
                &mut sink,
                owner.query_threads.clone(),
            );
            let result = if let Some(error) = sink.name_error.take() {
                Err(ServerReadError::NameTable(error))
            } else {
                match drive {
                    // The canonical drive performs no cancellation check after publishing an exhausted
                    // final batch. Observed external cancellation, a timeout, or a closed receiver
                    // during that infallible send drops the batch with the token cancelled, so preserve
                    // cancellation as an error terminal instead of publishing a silently truncated
                    // `Done`.
                    Ok(()) if owner.cancel.is_cancelled() => Err(ServerReadError::Cancelled),
                    Ok(()) => Ok(()),
                    Err(e) => Err(ServerReadError::Query(e)),
                }
            };
            // The borrowing sink and all drive locals drop here. The owner retains the sender and
            // snapshot until the ordered convergence phases below.
            result
        }));

    #[cfg(test)]
    record_streaming_producer_drop_step(
        &producer_drop_steps,
        StreamingProducerDropStep::DriveLocalsDropped,
    );
    owner.close_row_channel();
    #[cfg(test)]
    record_streaming_producer_drop_step(
        &producer_drop_steps,
        StreamingProducerDropStep::RowSenderDropped,
    );
    owner.release_sender_slot();
    #[cfg(test)]
    record_streaming_producer_drop_step(
        &producer_drop_steps,
        StreamingProducerDropStep::SenderSlotShareDropped,
    );
    owner.release_snapshot();
    #[cfg(test)]
    record_streaming_producer_drop_step(
        &producer_drop_steps,
        StreamingProducerDropStep::SnapshotDropped,
    );
    owner.release_backend();
    #[cfg(test)]
    record_streaming_producer_drop_step(
        &producer_drop_steps,
        StreamingProducerDropStep::BackendCloneDropped,
    );

    // Construct the terminal — INCLUDING the panic-path `log_query_panic` — while STILL HOLDING the
    // permit. `log_query_panic` normalizes and synchronously dispatches to the host's `tracing`
    // subscriber, which MAY block; doing it after releasing the permit could park a blocking-pool
    // thread the semaphore no longer bounds (a panic storm + a slow subscriber would accumulate parked
    // closures beyond the cap). The snapshot + row-channel sender already dropped at the end of the
    // caught body and the owner phases above, so nothing but the permit and ordinary task payload is
    // held here.
    let terminal = match drive_result {
        Ok(Ok(())) => Terminal::Done,
        Ok(Err(e)) => Terminal::Err(e),
        Err(_payload) => {
            // The drive PANICKED. Do NOT format/log `_payload` — it can quote a literal/param value
            // (ADR-038). Emit exactly one sanitized query-log event (normalized statement + param
            // names + a fixed kind, no payload), then a terminal `Panicked` so the consumer surfaces
            // a clean typed error rather than a silent truncation.
            let panic_location = crate::panic_hook::take_stashed_location();
            log_query_panic(
                &owner.src,
                &owner.params,
                QueryLogCtx::with_request_id(owner.request_id.as_deref()),
                panic_location.as_deref(),
            );
            // Test-only: deterministic proof that the permit is STILL held across panic reporting.
            #[cfg(test)]
            if let Some(hold) = &hook.panic_report_hold {
                hold.enter();
            }
            Terminal::Err(ServerReadError::Panicked)
        }
    };

    // Before the terminal, so that a consumer which observes it knows the charge is gone.
    owner.src = String::new();
    owner.params.release();

    // Release the execution permit only AFTER the terminal (incl. any panic reporting) is fully built,
    // and BEFORE publishing it (BINDING #3): a consumer that observes the terminal knows the snapshot
    // AND the execution permit are already reclaimed, and no post-permit step can block this thread.
    // Dropping the `ActivePermit` releases the permit AND decrements `active_reads` together, so the
    // active count reflects exactly the permit-held duration (review #1).
    owner.release_execution();
    #[cfg(test)]
    record_streaming_producer_drop_step(
        &producer_drop_steps,
        StreamingProducerDropStep::ExecutionPermitDropped,
    );

    // Test-only: hold in the gap between the row channel closing and the terminal being sent, so a
    // cancellation regression can cancel a `next_batch` mid-terminal-await.
    #[cfg(test)]
    if let Some(hold) = &hook.pre_terminal_hold {
        hold.enter();
    }

    // The terminal goes over the never-blocking oneshot, so the task NEVER blocks after releasing its
    // permit (a full row channel + a stalled consumer cannot park this blocking-pool thread).
    owner.publish_terminal(terminal);
    #[cfg(test)]
    record_streaming_producer_drop_step(
        &producer_drop_steps,
        StreamingProducerDropStep::TerminalPublished,
    );

    // Release this read's share of the serving claim explicitly, BEFORE signaling completion, so the
    // claim's refcount reflects only still-running reads (and a test observing completion knows the
    // share is gone). Dropping the LAST remaining share anywhere (a task share, the executor's own
    // permanent share, or the service's own share) releases the underlying claim — ordered shutdown's
    // D7 slot 9 (`ReleaseBackend`, Phase 5 Slice 20.2 S3r) explicitly drops the executor's and service's
    // own shares once every task share like this one is already gone, rather than waiting for either
    // object's own eventual `Drop`.
    owner.release_serving_claim();
    #[cfg(test)]
    record_streaming_producer_drop_step(
        &producer_drop_steps,
        StreamingProducerDropStep::ServingClaimDropped,
    );
    // Generated field drop now releases remaining task payload/control and then the producer's OWN
    // Reader registration share, which is physically last. A completed producer alone does not remove
    // the lifecycle entry if an independently owned queued/current batch clone or handle share remains.
    drop(owner);
    #[cfg(test)]
    record_streaming_producer_drop_step(
        &producer_drop_steps,
        StreamingProducerDropStep::ProducerRegistrationDropped,
    );
    #[cfg(test)]
    if let Some(done) = &hook.completed {
        let _ = done.send(());
    }
}

/// The one non-cloneable ReadDispatch task owner (Phase 5 Slice 20.3-Q12 / F-R2), reusing exactly the
/// field-order-is-drop-order mechanism [`StreamingReadUnwindOwner`] locked for the streaming family.
/// Read-class dispatch is UNCANCELLABLE once submitted: the whole admission
/// bundle moves into one detached `spawn_blocking` task and releases only when that task actually
/// finishes, never on a dropped caller future or a post-spawn cancellation/deadline. Rust drops struct
/// fields in declaration order, so this declaration is the authoritative fallback release order on
/// every return or unwind. The dispatch engine's opaque `DispatchedStatement` (and the counted snapshot
/// it owns) is deliberately NOT a field here: it borrows this owner's `Database` clone and would need a
/// self-referential owner, so it stays an execution-local inside `run_dispatch_read`'s caught scope,
/// dropping before this aggregate's own phases begin.
struct DispatchReadUnwindOwner {
    /// The whole non-stream admission bundle (inflight permit + `OutputChannel` slot share). Released as one unit — this family never splits it into a lease/sender-share pair.
    admission: Option<AdmissionParts>,
    /// The task's facade/backend clone; source of the storage/governor borrows the caught dispatch
    /// scope uses. Kept before the execution permit so a last-clone backend cleanup cannot run outside
    /// the semaphore bound (mirrors [`StreamingReadUnwindOwner`]).
    db: Option<ReaderDb>,
    /// The execution semaphore permit + `active_reads` owner.
    exec_permit: Option<ActivePermit>,
    /// The never-blocking terminal publication capability.
    terminal_tx: Option<oneshot::Sender<Result<ResolvedStatementOutcome, ServerReadError>>>,
    /// This task's serving-claim share.
    serving_guard: Option<Arc<ActiveServiceGuard>>,

    // Remaining task input/correlation payload, all physically before registration.
    src: String,
    /// `dispatch_parsed_statement` consumes this; the runner takes it exactly once into the caught
    /// execution scope, after which it is an execution local that necessarily drops before the intact
    /// aggregate (including on panic) — not an observable early resource release.
    parsed: Option<ParsedStatement>,
    params: ChargedParams,
    request_id: Option<Arc<str>>,
    query_threads: Option<Arc<QueryThreads>>,

    /// MUST remain the physically last field: no production field may ever be added after it. Rust's
    /// generated field drop must release every other task-owned resource before this Reader
    /// registration share on every return and unwind. Held purely for its RAII `Drop` (removing the
    /// lifecycle registry entry) — never read, matching `ReadRegistration::Held`'s own field.
    #[allow(dead_code)]
    registration: ReadRegistration,
}

impl DispatchReadUnwindOwner {
    /// Take the parsed statement exactly once, before the dispatch drive. Called from inside the caught
    /// scope; the returned value borrows nothing from `self`, so subsequent shared borrows of other
    /// fields (`db`/`src`/`params`/`request_id`) are unaffected.
    fn take_parsed(&mut self) -> ParsedStatement {
        self.parsed
            .take()
            .expect("parsed statement is present exactly once before the dispatch drive")
    }

    fn release_admission(&mut self) {
        drop(self.admission.take());
    }

    fn release_backend(&mut self) {
        drop(self.db.take());
    }

    fn release_execution(&mut self) {
        drop(self.exec_permit.take());
    }

    fn publish_terminal(&mut self, terminal: Result<ResolvedStatementOutcome, ServerReadError>) {
        let outcome = match &terminal {
            Ok(_) => QueryTerminalOutcome::Clean,
            Err(error) => QueryTerminalOutcome::Error(error.code()),
        };
        self.registration.claim_terminal(outcome);
        self.registration.retire_query();
        if let Some(terminal_tx) = self.terminal_tx.take() {
            let _ = terminal_tx.send(terminal);
        }
    }

    fn release_serving_claim(&mut self) {
        drop(self.serving_guard.take());
    }
}

/// The blocking-task body for a registered ReadDispatch (runs on a tokio `spawn_blocking` thread). See
/// [`DispatchReadUnwindOwner`] for the every-exit ordering guarantee this converges on. The intact
/// aggregate is never destructured: its field declaration order is the every-exit release guarantee,
/// and the normal convergence tail takes each observable phase slot once before generated drop reaches
/// the physically-last registration.
fn run_dispatch_read(mut owner: DispatchReadUnwindOwner, #[cfg(test)] hook: TestHook) {
    // 22a-s8: see `run_server_read`'s identical capture-attribution comment.
    #[cfg(test)]
    let _capture_enter = hook.capture_token.as_ref().map(|t| t.enter());
    #[cfg(test)]
    let drop_steps = hook.dispatch_read_drop_steps.clone();

    // Test-only: park here while the whole admission bundle is bound (charged) but BEFORE the dispatch
    // drive runs, so a test can drop the calling future and prove admission stays charged until this
    // hold is released — deterministic proof that a dropped future never releases the bundle early (the
    // blocking task holds it). This is the pre-existing pre-`catch_unwind`, pre-preparation boundary
    // (Slice 14d); 20.3-Q12 preserves it exactly and adds a second, additive post-prepare seam below.
    #[cfg(test)]
    if let Some(hold) = &hook.dispatch_drive_hold {
        hold.enter();
    }

    // The dispatch drive, isolated by `catch_unwind` (read-side convention). `parsed` is taken
    // exactly once into the caught body (`dispatch_parsed_statement` consumes it); `db`/`src`/`params`/
    // `request_id` are borrowed, matching the exact simultaneous-shared-borrow pattern already proven
    // sound in `run_server_read`. `AssertUnwindSafe` is sound: after the catch we only read owner
    // payload fields immutably (`log_query_panic`) and run infallible narrow release methods.
    let drive_result: std::thread::Result<Result<ResolvedStatementOutcome, ServerReadError>> =
        catch_unwind(AssertUnwindSafe(|| {
            let _panic_guard = crate::panic_hook::ExecutionUnitPanicGuard::new();
            let parsed = owner.take_parsed();
            let db = owner
                .db
                .as_ref()
                .expect("backend is live through the caught scope");
            dispatch_parsed_statement(db.storage(), parsed)
                .map_err(ServerReadError::Dispatch)
                .and_then(|dispatched| {
                    // Test-only: park here AFTER a real dispatch preparation succeeded, while the
                    // opaque `dispatched` value still owns its counted snapshot — so a test can force a
                    // caught panic while a real snapshot is genuinely live (20.3-Q12). Additive to, and
                    // never a replacement for, `dispatch_drive_hold` above.
                    #[cfg(test)]
                    if let Some(hold) = &hook.dispatch_after_prepare_hold {
                        hold.enter();
                    }
                    // Test-only one-shot fault, applied immediately after the hold and before consuming
                    // `dispatched` — so the panic fires while the counted snapshot is still owned by the
                    // opaque dispatched value, not after it has already been consumed/released.
                    #[cfg(test)]
                    if hook
                        .panic_after_dispatch_prepare
                        .swap(false, std::sync::atomic::Ordering::SeqCst)
                    {
                        panic!("grax-server test: injected post-prepare dispatch-read panic");
                    }
                    let caps = dispatched.default_caps();
                    let note = owner
                        .query_threads
                        .as_ref()
                        .and_then(|threads| dispatched.split_note(threads));
                    let mut result = execute_dispatched_statement(
                        &owner.src,
                        dispatched,
                        &owner.params,
                        db.governor(),
                        caps,
                        QueryLogCtx::with_request_id(owner.request_id.as_deref()),
                    );
                    if let Some(note) = note {
                        note.add_to(&mut result);
                    }
                    result.map_err(ServerReadError::Statement).map(|outcome| {
                        ResolvedStatementOutcome {
                            outcome,
                            names: OwnedEntityNames::empty(db.governor()),
                        }
                    })
                })
        }));

    // The caught dispatch scope has ended: the opaque dispatched value / counted snapshot / other
    // execution locals are already gone, dropped before `catch_unwind` returned.
    #[cfg(test)]
    record_dispatch_read_drop_step(&drop_steps, DispatchReadDropStep::DispatchLocalsDropped);

    owner.release_admission();
    #[cfg(test)]
    record_dispatch_read_drop_step(&drop_steps, DispatchReadDropStep::AdmissionDropped);

    owner.release_backend();
    #[cfg(test)]
    record_dispatch_read_drop_step(&drop_steps, DispatchReadDropStep::BackendCloneDropped);

    // Construct/map the terminal — INCLUDING the panic-path `log_query_panic` — while STILL HOLDING the
    // execution permit (matching the panic-report bound): a panic storm plus
    // a slow tracing subscriber cannot accumulate blocking-pool work outside the configured execution
    // bound. The admission bundle and task backend are already released above, so nothing but the
    // permit and ordinary task payload is held here.
    let terminal: Result<ResolvedStatementOutcome, ServerReadError> = match drive_result {
        Ok(inner) => inner,
        Err(_payload) => {
            // The drive PANICKED. Do NOT format/log `_payload` — it can quote a literal/param value
            // (ADR-038). Emit exactly one sanitized query-log event, then a terminal `Panicked` so the
            // caller surfaces a clean typed error rather than a silent truncation.
            let panic_location = crate::panic_hook::take_stashed_location();
            log_query_panic(
                &owner.src,
                &owner.params,
                QueryLogCtx::with_request_id(owner.request_id.as_deref()),
                panic_location.as_deref(),
            );
            Err(ServerReadError::Panicked)
        }
    };

    owner.src = String::new();
    owner.params.release();
    owner.release_execution();
    #[cfg(test)]
    record_dispatch_read_drop_step(&drop_steps, DispatchReadDropStep::ExecutionPermitDropped);

    // Test-only: hold after the definitive result is computed and every execution resource is
    // released, but before this owner claims/publishes it. This makes cause-versus-dispatch
    // publication arbitration deterministic.
    #[cfg(test)]
    if let Some(hold) = &hook.dispatch_pre_terminal_hold {
        hold.enter();
    }

    // Never-blocking send (a dropped receiver is ignored — the outcome is definitive regardless), now
    // that admission/backend/permit are already released.
    owner.publish_terminal(terminal);
    #[cfg(test)]
    record_dispatch_read_drop_step(&drop_steps, DispatchReadDropStep::TerminalPublished);

    // Release this task's share of the serving claim explicitly, BEFORE generated drop reaches
    // registration (mirrors Q11's streaming owner; D7 slot 9 releases the executor's/service's own
    // shares once every task share like this one is already gone).
    owner.release_serving_claim();
    #[cfg(test)]
    record_dispatch_read_drop_step(&drop_steps, DispatchReadDropStep::ServingClaimDropped);

    // Generated field drop now releases remaining task payload/control and then this task's OWN Reader
    // dispatch registration share, which is physically last — a genuine unwind-order guarantee (not
    // merely a duration one): every other task-owned resource above is gone before this
    // drop, on every normal return AND on every unexpected unwind past this point.
    drop(owner);
    #[cfg(test)]
    record_dispatch_read_drop_step(&drop_steps, DispatchReadDropStep::RegistrationDropped);
    #[cfg(test)]
    if let Some(done) = &hook.dispatch_completed {
        let _ = done.send(());
    }
}

/// The admin-projection task's mutually exclusive reservation payload (Phase 5 Slice 20.3-Q14): the
/// whole non-stream admission bundle with the query budget before the drive converts it, or the
/// surviving growable `Query` reservation afterward — never both simultaneously. No `Clone`/`Drop`/lifecycle
/// field: this is the payload of [`AdminReadUnwindOwner`]'s first field, not a second work owner.
enum AdminReservationState {
    Admission(AdmissionParts, Reservation),
    Query(Reservation),
}

/// The one non-cloneable AdminProjection task owner (Phase 5 Slice 20.3-Q14 / F-R2), reusing exactly
/// the field-order-is-drop-order mechanism [`StreamingReadUnwindOwner`]/[`DispatchReadUnwindOwner`]
/// locked for the streaming and ReadDispatch families. Rust drops struct fields in declaration order,
/// so this declaration is the authoritative fallback release order on every return or unwind. Unlike
/// ReadDispatch, a SUCCESSFUL admin projection intentionally exports the surviving `Query` reservation
/// plus a clone of the task registration into the travelling [`AdminRead<T>`] before the terminal is
/// built — a real, non-fictional ownership transfer this declaration still orders correctly around: the
/// export happens strictly before the task's own snapshot/backend/permit/terminal/claim/payload/
/// registration settle, and a successfully sent `AdminRead<T>` is never pulled back into this owner.
struct AdminReadUnwindOwner<T, F> {
    /// The whole non-stream admission bundle before conversion; only the growable `Query` reservation
    /// after `convert_to_query_reservation()`; `None` only once a successful result has exported it.
    reservation: Option<AdminReservationState>,
    /// The owned counted snapshot, absent until `snapshot_read()` succeeds. Its `SnapshotLease` owns the
    /// storage read transaction and a backend pin, so it precedes the task's own `Database` clone.
    snapshot: Option<SnapshotRead>,
    /// The task's facade/backend clone; source of the storage borrow `snapshot_read()` uses.
    db: Option<ReaderDb>,
    /// The execution semaphore permit + `active_reads` owner.
    exec_permit: Option<ActivePermit>,
    /// The never-blocking terminal publication capability.
    terminal_tx: Option<oneshot::Sender<Result<AdminRead<T>, ServerReadError>>>,
    /// This task's serving-claim share.
    serving_guard: Option<Arc<ActiveServiceGuard>>,
    /// The generic projection, consumed exactly once inside the caught scope.
    projection: Option<F>,
    /// MUST remain the physically last field: no production field may ever be added after it. A
    /// successful result's own travelling registration clone (inside the unchanged `AdminRead<T>`) is
    /// independent of this task share and may keep the same WorkId registered after this share drops.
    registration: ReadRegistration,
}

impl<T, F> AdminReadUnwindOwner<T, F> {
    /// Convert the whole admission bundle into the surviving growable `Query` reservation, dropping the
    /// inflight permit and `OutputChannel` share immediately.
    fn convert_to_query_reservation(&mut self) {
        match self
            .reservation
            .take()
            .expect("reservation state is present before conversion")
        {
            AdminReservationState::Admission(parts, budget) => {
                drop(parts);
                self.reservation = Some(AdminReservationState::Query(budget));
            }
            AdminReservationState::Query(_) => {
                panic!("convert_to_query_reservation called after conversion already happened")
            }
        }
    }

    fn take_projection(&mut self) -> F {
        self.projection
            .take()
            .expect("projection is present exactly once before invocation")
    }

    fn clone_registration_for_result(&self) -> ReadRegistration {
        self.registration.clone()
    }

    /// Take the active `Query` reservation for a successful result, leaving the field `None`: the
    /// remaining lifetime of the physical reservation is `AdminRead<T>`'s, never this owner's again.
    fn take_query_reservation_for_result(&mut self) -> Reservation {
        match self
            .reservation
            .take()
            .expect("reservation state is present before result export")
        {
            AdminReservationState::Query(reservation) => reservation,
            AdminReservationState::Admission(..) => {
                panic!("take_query_reservation_for_result called before conversion")
            }
        }
    }

    fn release_reservation(&mut self) {
        drop(self.reservation.take());
    }

    fn release_snapshot(&mut self) {
        drop(self.snapshot.take());
    }

    fn release_backend(&mut self) {
        drop(self.db.take());
    }

    fn release_execution(&mut self) {
        drop(self.exec_permit.take());
    }

    fn publish_terminal(&mut self, terminal: Result<AdminRead<T>, ServerReadError>) {
        let outcome = match &terminal {
            Ok(_) => QueryTerminalOutcome::Clean,
            Err(error) => QueryTerminalOutcome::Error(error.code()),
        };
        self.registration.claim_terminal(outcome);
        self.registration.retire_query();
        if let Some(terminal_tx) = self.terminal_tx.take() {
            let _ = terminal_tx.send(terminal);
        }
    }

    fn release_serving_claim(&mut self) {
        drop(self.serving_guard.take());
    }
}

/// The blocking-task body for a registered AdminProjection (runs on a tokio `spawn_blocking` thread).
/// See [`AdminReadUnwindOwner`] for the every-exit ordering guarantee this converges on. The intact
/// aggregate is never destructured: its field declaration order is the every-exit release guarantee,
/// and the normal convergence tail takes each observable phase slot once before generated drop reaches
/// the physically-last registration.
fn run_admin_read<T, F>(mut owner: AdminReadUnwindOwner<T, F>, #[cfg(test)] hook: TestHook)
where
    T: Send + 'static,
    F: FnOnce(&SnapshotRead, &mut Reservation) -> Result<T, StorageError> + Send + 'static,
{
    // 22a-s8: see `run_server_read`'s identical capture-attribution comment.
    #[cfg(test)]
    let _capture_enter = hook.capture_token.as_ref().map(|t| t.enter());
    #[cfg(test)]
    let drop_steps = hook.admin_read_drop_steps.clone();

    // Test-only injected fault (compiled out of production): a forced `ArithmeticOverflow` at the
    // shared read-admission mapping point, a caught-closure `Panic`, or a projection `Storage` error —
    // taken once (one-shot), so a subsequent request runs clean (survival).
    #[cfg(test)]
    let mut fault = hook
        .admin_fault
        .as_ref()
        .and_then(|m| m.lock().unwrap().take());

    // The label's sole `break` is test-only (the injected-overflow short-circuit below), so a
    // production build never targets it; the block still needs a label to express that early exit.
    #[allow(unused_labels)]
    let drive_result: std::thread::Result<Result<AdminRead<T>, ServerReadError>> = 'terminal: {
        #[cfg(test)]
        if matches!(fault, Some(AdminFault::Overflow)) {
            break 'terminal Ok(Err(ServerReadError::ArithmeticOverflow));
        }

        // Park with the WHOLE bundle CHARGED (before the projection), so a test can drop the caller
        // future and prove admission stays charged until this uncancellable task ends. This is the
        // pre-existing pre-`catch_unwind`, pre-snapshot boundary; 20.3-Q14 preserves it exactly and adds
        // a second, additive post-projection seam below.
        #[cfg(test)]
        if let Some(hold) = &hook.admin_drive_hold {
            hold.enter();
        }

        catch_unwind(AssertUnwindSafe(|| {
            let _panic_guard = crate::panic_hook::ExecutionUnitPanicGuard::new();
            #[cfg(test)]
            match fault.take() {
                Some(AdminFault::Panic) => {
                    panic!("grax-server test: injected admin-read panic")
                }
                Some(AdminFault::Storage(e)) => return Err(ServerReadError::Storage(e)),
                Some(AdminFault::Overflow) => {
                    unreachable!("overflow is handled before the catch")
                }
                None => {}
            }
            // Open the counted snapshot AFTER the permit; snapshot exhaustion (`Busy`) and any
            // other storage failure surface as a typed `Storage(..)`.
            let view = owner
                .db
                .as_ref()
                .expect("backend is live through the caught scope")
                .storage()
                .snapshot_read()
                .map_err(ServerReadError::Storage)?;
            owner.snapshot = Some(view);
            // The inflight slot + channel-slot share drop here; only the growable `Query`
            // reservation survives to travel with the owned result.
            owner.convert_to_query_reservation();
            // Phase 5 Slice 20.3-Q05: increment immediately before the real generic projection
            // call — the exact production invocation boundary a test needs to positively prove `F`
            // ran (on a normal route) or never ran (after a sealed handoff rejection), rather than
            // inferring silence from timing.
            #[cfg(test)]
            if let Some(counter) = &hook.admin_projection_invocations {
                counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            }
            let projection = owner.take_projection();
            // Disjoint field borrows (Phase 5 Slice 20.3-Q14): `owner.snapshot` and
            // `owner.reservation` are borrowed directly, never through a whole-owner method, so the
            // simultaneous shared/mutable borrows `F` needs coexist without conflict.
            let value = {
                let snapshot = owner
                    .snapshot
                    .as_ref()
                    .expect("snapshot is live after a successful snapshot_read");
                let reservation = match owner
                    .reservation
                    .as_mut()
                    .expect("reservation state is present during projection")
                {
                    AdminReservationState::Query(reservation) => reservation,
                    AdminReservationState::Admission(..) => {
                        unreachable!("conversion already happened above")
                    }
                };
                projection(snapshot, reservation)
            }
            .map_err(ServerReadError::Storage)?;

            // Test-only: park here AFTER `F` succeeded, while the grown Query reservation,
            // snapshot, permit, claim, and task registration are all genuinely live — so a test can
            // force a caught panic before export (20.3-Q14). Additive to, and never a replacement
            // for, `admin_drive_hold` above.
            #[cfg(test)]
            if let Some(hold) = &hook.admin_after_projection_hold {
                hold.enter();
            }
            #[cfg(test)]
            if hook
                .panic_after_admin_projection
                .swap(false, std::sync::atomic::Ordering::SeqCst)
            {
                panic!("grax-server test: injected post-projection admin-read panic");
            }

            // Clone the result registration BEFORE taking the Query reservation: `clone` is
            // an infallible `Arc` operation, so no recoverable fallible step remains between partial
            // export and the complete move-only `AdminRead` literal below.
            let result_registration = owner.clone_registration_for_result();
            let charge = owner.take_query_reservation_for_result();
            Ok(AdminRead {
                value,
                _charge: charge,
                _registration: result_registration,
            })
            // The stored snapshot/backend/permit/claim/remaining payload are untouched here; the
            // common tail below releases them in the locked order.
        }))
    };

    // The caught/overflow scope has ended: any local `T`/projection state is already gone.
    #[cfg(test)]
    record_admin_read_drop_step(&drop_steps, AdminReadDropStep::AdminProjectionLocalsDropped);

    owner.release_reservation();
    #[cfg(test)]
    record_admin_read_drop_step(&drop_steps, AdminReadDropStep::ReservationDropped);

    owner.release_snapshot();
    #[cfg(test)]
    record_admin_read_drop_step(&drop_steps, AdminReadDropStep::SnapshotDropped);

    owner.release_backend();
    #[cfg(test)]
    record_admin_read_drop_step(&drop_steps, AdminReadDropStep::BackendCloneDropped);

    // Construct/map the terminal — INCLUDING the panic-path sanitized location extraction — while
    // STILL HOLDING the execution permit (the same execution-permit limit, `max_read_concurrency`, still applies):
    // reservation/snapshot/backend are already released above, so nothing but the permit and ordinary
    // task payload is held here.
    let terminal: Result<AdminRead<T>, ServerReadError> = match drive_result {
        Ok(inner) => inner,
        Err(_payload) => {
            // The drive PANICKED. Do NOT format/log `_payload` — it can quote an owned value
            // (ADR-038). Admin has no query source/params to log; consume the stashed location and
            // return the same sanitized `Panicked` variant.
            let _location = crate::panic_hook::take_stashed_location();
            Err(ServerReadError::Panicked)
        }
    };

    owner.release_execution();
    #[cfg(test)]
    record_admin_read_drop_step(&drop_steps, AdminReadDropStep::ExecutionPermitDropped);

    // Never-blocking send (a dropped receiver is ignored — the returned `AdminRead`, if any, drops here
    // instead of escaping), now that reservation/snapshot/backend/permit are already released.
    owner.publish_terminal(terminal);
    #[cfg(test)]
    record_admin_read_drop_step(&drop_steps, AdminReadDropStep::TerminalPublished);

    // Release this task's share of the serving claim explicitly, BEFORE generated drop reaches
    // registration (mirrors Q11/Q12's owners; D7 slot 9 releases the executor's/service's own shares
    // once every task share like this one is already gone).
    owner.release_serving_claim();
    #[cfg(test)]
    record_admin_read_drop_step(&drop_steps, AdminReadDropStep::ServingClaimDropped);

    // Generated field drop now releases remaining projection payload (if `F` was never taken) and then
    // this task's OWN Reader registration share, which is physically last — a genuine unwind-order
    // guarantee. A successful result's own travelling registration clone (inside
    // `AdminRead<T>`, already exported above) is independent and may keep the same WorkId registered
    // after this share drops.
    drop(owner);
    #[cfg(test)]
    record_admin_read_drop_step(&drop_steps, AdminReadDropStep::TaskRegistrationDropped);
    #[cfg(test)]
    if let Some(done) = &hook.admin_completed {
        let _ = done.send(());
    }
}

/// Discriminant-match the post-permit `begin_read` error: a shared-registry cap breach
/// ([`StorageError::Busy`]) becomes [`ServerReadError::StorageBusy`]; any other failure surfaces as a
/// [`ServerReadError::Query`]. Never inspects error text nor a generic `code()`.
fn classify_begin_read_error(e: GraxError) -> ServerReadError {
    match &e {
        GraxError::Storage(StorageError::Busy { .. }) => ServerReadError::StorageBusy,
        _ => ServerReadError::Query(e),
    }
}

/// A [`ChunkSink`] over the per-query bounded row channel. `columns`/`batch` each perform an infallible
/// bounded send: a full channel applies backpressure on this blocking thread WHILE the permit is held.
/// Batch sends observe external cancellation before retrying and within one retry-park granularity while
/// Full; Columns retains its existing first-event publish attempt. Continuous fullness is independently
/// capped by `slow_client_timeout`, and receiver disconnect still cancels the token. Each give-up drops
/// the unsent message; a non-final drive stops at its next `check_cancelled`, while an exhausted final
/// drive uses the existing post-drive cancellation fallback—never a fallible callback.
struct ChannelChunkSink<'a, R: grax_storage::QueryReadProduct> {
    tx: &'a mpsc::Sender<ServerReadMessage>,
    cancel: &'a CancellationToken,
    slow_client_timeout: Duration,
    /// Set for a response whose transport releases the read itself when its client takes nothing.
    /// The channel then stays full for as long as a slow client takes over one large piece, which
    /// says nothing about whether it is still taking it.
    watched_by_transport: bool,
    /// Start of the current continuous-full interval, shared across columns and batch sends.
    full_since: Option<Instant>,
    catalog: grax_storage::RefCatalog<'a, R>,
    governor: &'a grax_core::MemoryGovernor,
    name_error: Option<NameTableError>,
    /// The aggregate producer registration borrowed for the drive and cloned into every successful
    /// [`ServerReadBatch`] at construction (`ChunkSink::batch`) — the only place it is read.
    registration: &'a ReadRegistration,
    #[cfg(test)]
    hook: &'a TestHook,
}

impl<R: grax_storage::QueryReadProduct> ChannelChunkSink<'_, R> {
    /// Try to publish one message without making the infallible sink callback itself fallible.
    ///
    /// Returns whether the message was published solely for the test-only post-columns latch. A Batch
    /// also drops and reports `false` when it observes external cancellation before an attempt or after
    /// Full; Columns keeps its existing publish attempt. Timeout or a closed receiver cancels the drive,
    /// drops the returned message, and reports `false`.
    fn send(&mut self, mut message: ServerReadMessage) -> bool {
        let observe_external_cancel = matches!(&message, ServerReadMessage::Batch(_));
        loop {
            if observe_external_cancel && self.cancel.is_cancelled() {
                drop(message);
                return false;
            }

            match self.tx.try_send(message) {
                Ok(()) => {
                    self.full_since = if self.tx.capacity() == 0 {
                        Some(Instant::now())
                    } else {
                        None
                    };
                    return true;
                }
                Err(mpsc::error::TrySendError::Full(returned_message)) => {
                    #[cfg(test)]
                    if let Some(hold) = &self.hook.full_channel_hold {
                        hold.enter();
                    }
                    #[cfg(test)]
                    if self
                        .hook
                        .panic_on_full_channel
                        .swap(false, std::sync::atomic::Ordering::SeqCst)
                    {
                        panic!("grax-server test: injected full-channel send panic");
                    }
                    if observe_external_cancel && self.cancel.is_cancelled() {
                        drop(returned_message);
                        return false;
                    }
                    let started = *self.full_since.get_or_insert_with(Instant::now);
                    if started.elapsed() >= self.slow_client_timeout && !self.watched_by_transport {
                        self.cancel.cancel();
                        drop(returned_message);
                        return false;
                    }
                    std::thread::sleep(FULL_CHANNEL_RETRY_PARK);
                    message = returned_message;
                }
                Err(mpsc::error::TrySendError::Closed(returned_message)) => {
                    self.cancel.cancel();
                    drop(returned_message);
                    return false;
                }
            }
        }
    }
}

impl<R: grax_storage::QueryReadProduct> ChunkSink for ChannelChunkSink<'_, R> {
    fn columns(&mut self, columns: Vec<String>) {
        // Test-only: hold BEFORE publishing columns, so a test can cancel the `execute_read` future
        // mid-handshake (snapshot open, permit + reservations held, no columns delivered yet). Compiled
        // out of production.
        #[cfg(test)]
        if let Some(hold) = &self.hook.pre_columns_hold {
            hold.enter();
        }
        #[cfg(test)]
        let sent = self.send(ServerReadMessage::Columns(columns));
        #[cfg(not(test))]
        self.send(ServerReadMessage::Columns(columns));
        // Test-only deterministic latch: only if columns were published (so the handshake completed
        // and the handle was returned), record in-drive concurrency and block until the test releases
        // — while this task's permit + snapshot are held. Compiled out of production.
        #[cfg(test)]
        if sent {
            if let Some(latch) = &self.hook.latch {
                latch.enter();
            }
        }
    }

    fn batch(&mut self, batch: RowBatch) {
        // Test-only ONE-SHOT after-columns panic fault (on the REAL drive path): the first `batch` to
        // observe it armed panics (and disarms it), so a `next_batch()` — not the first-event
        // handshake — observes the sanitized error while a later read runs clean. Compiled out of
        // production.
        #[cfg(test)]
        if self
            .hook
            .panic_after_columns
            .swap(false, std::sync::atomic::Ordering::SeqCst)
        {
            let payload = self
                .hook
                .panic_payload
                .as_deref()
                .unwrap_or("no test payload supplied");
            panic!("grax-server test: injected read panic {payload}");
        }
        match OwnedEntityNames::for_batch(&batch, &self.catalog, self.governor) {
            Ok(names) => {
                // Clone the aggregate's borrowed Reader registration into this batch BEFORE sending
                // (Phase 5 Slice 20.3-Q11): an externally cancelled, failed, or timed-out `send` below
                // drops the returned message — and this clone with it — immediately, never leaking a
                // share past the abandoned batch. A successful send transfers an independent owner.
                self.send(ServerReadMessage::Batch(ServerReadBatch {
                    batch,
                    names,
                    _registration: (*self.registration).clone(),
                }));
            }
            Err(error) => {
                self.name_error = Some(error);
                self.cancel.cancel();
            }
        }
    }
}

/// The consumer handle over one server read (Phase 5 Slice 10a): owned columns up front, then owned
/// [`RowBatch`]es drained with [`ServerReadHandle::next_batch`]. Every field is owned; the snapshot
/// lives on the blocking task, not in this handle.
///
/// **Owned `RowBatch` boundary (ADR-058).** `next_batch` yields the OWNED [`RowBatch`], NOT its rows:
/// the batch retains its `MemoryOwner::OutputChannel` payload reservation until the caller (a future
/// transport, Slice 14) serializes and drops it, so accounting is not released early.
///
/// **Registration ownership (Phase 5 Slice 20.2 S3f3).** This handle carries the ORIGINAL
/// Reader registration share the executor future held — NOT a clone — from a successful first-event
/// handshake through [`ServerReadHandle::finish`] and beyond: unlike `rx`/`terminal`/`lease`, which
/// `finish` clears on terminal consumption, the registration field is untouched there, so a
/// completed-but-still-retained handle remains a live Reader class owner until this whole struct drops.
pub struct ServerReadHandle {
    /// The result columns, received once up front (the first `Columns`).
    columns: Vec<String>,
    /// Consumer side of the per-query bounded row channel. `Option` so it (and its receiver-side
    /// channel-slot share, in `lease`) can be released on terminal consumption, not held on an
    /// exhausted-but-live handle.
    rx: Option<mpsc::Receiver<ServerReadMessage>>,
    /// Consumer side of the terminal oneshot. Taken and awaited when the row channel closes (or on the
    /// pre-columns error path, in the handshake). `None` once consumed.
    terminal: Option<oneshot::Receiver<Terminal>>,
    /// The consumer-side admission lease (Slice 10b): the inflight slot + receiver-side channel-slot
    /// share. Dropped the instant a terminal is CONSUMED (`next_batch`
    /// observing `Done`/`Err`) OR on handle drop — so admission capacity recovers on
    /// terminal consumption, not only on handle drop (BINDING #1). A buffered consumer keeps it
    /// past the terminal and hands it to its answer (`take_lease`).
    lease: Option<AdmissionLease>,
    /// Shared with the blocking task; the handle's `Drop` claims Disconnect before cancelling it.
    cancel: CancellationToken,
    /// A terminal outcome (or an unexpected close) was observed — the stream is exhausted, so further
    /// `next_batch` calls return `Ok(None)` without touching the channels.
    done: bool,
    /// False once a deadline observer has handled cancellation explicitly. This prevents the handle's
    /// later drop from signalling after a lost or closed cause claim.
    cancel_on_drop: bool,
    /// Whether the consumer records this read's `Done` terminal (H3).
    terminal_authority: ReadTerminalAuthority,
    /// Set when a `BufferedConsumer` handle observes `Done`: the final claim and retirement are this
    /// handle's to make, through [`ServerReadHandle::finalize_buffered`] or its `Drop`.
    owes_final_claim: bool,
    /// This handle's Reader registration share (Phase 5 Slice 20.2 S3f3): held purely for its
    /// `Drop`, through `finish()` and beyond. Deliberately NOT cleared by `finish()` — a retained
    /// completed handle stays a live registration owner (D9).
    registration: ReadRegistration,
}

impl ServerReadHandle {
    /// The result columns — one name per `RETURN` item, delivered by the first-event handshake.
    pub fn columns(&self) -> &[String] {
        &self.columns
    }

    /// Claim deadline truth before signalling the producer. A lost or closed claim suppresses the
    /// handle's ordinary drop cancellation so no signal can follow `Lost`/`None`.
    pub(crate) fn expire_deadline(&mut self) {
        self.registration.claim_cause_and_cancel(
            QueryTerminalOutcome::Reason(WireTerminalReason::Deadline),
            &self.cancel,
        );
        self.cancel_on_drop = false;
    }

    /// End a read whose client is not taking the response: record `outcome` and signal the
    /// producer. The caller drops the handle.
    pub(crate) fn end_unread(&mut self, outcome: QueryTerminalOutcome) {
        self.registration
            .claim_cause_and_cancel(outcome, &self.cancel);
        self.cancel_on_drop = false;
    }

    /// The admission a buffered response keeps until it has been sent.
    pub(crate) fn take_lease(&mut self) -> Option<AdmissionLease> {
        self.lease.take()
    }

    /// End a live read because the server cannot encode or bound its response. Publish the server
    /// error before signalling and suppress the transport-disconnect drop path.
    pub(crate) fn abort_with_error(&mut self, code: ErrorCode) {
        let result = self
            .registration
            .claim_terminal(QueryTerminalOutcome::Error(code));
        if matches!(result, Some(QueryTerminalClaimResult::Won)) || result.is_none() {
            self.cancel.cancel();
        }
        self.cancel_on_drop = false;
    }

    /// This read's winning terminal outcome, if any has been claimed yet (S3a-c Story 15/16's
    /// production consumer for HTTP buffered/NDJSON terminal projection).
    pub(crate) fn terminal_outcome(&self) -> Option<QueryTerminalOutcome> {
        self.registration
            .query_registration()
            .and_then(|query| query.terminal_outcome())
    }

    /// This read's deadline policy, snapshotted at admission (S3a-c Story 15/16).
    pub(crate) fn effective_deadline(&self) -> Option<crate::config::NormalizedQueryDeadline> {
        self.registration
            .query_registration()
            .and_then(|query| query.effective_deadline())
    }

    /// Receive the next owned [`RowBatch`], or `Ok(None)` once the stream is exhausted. A `Batch`
    /// yields the OWNED batch (its payload reservation travels with it — ADR-058); when the row channel
    /// closes, the terminal oneshot decides the outcome (`Done` → `Ok(None)`, `Err` → that typed
    /// error). A missing/failed terminal surfaces as [`ServerReadError::Internal`] — NEVER a silent
    /// `Ok(None)` truncation.
    pub async fn next_batch(&mut self) -> Result<Option<RowBatch>, ServerReadError> {
        self.next_resolved_batch()
            .await
            .map(|batch| batch.map(ServerReadBatch::into_batch))
    }

    pub(crate) async fn next_resolved_batch(
        &mut self,
    ) -> Result<Option<ServerReadBatch>, ServerReadError> {
        if self.done {
            return Ok(None);
        }
        let recv = match self.rx.as_mut() {
            Some(rx) => rx.recv().await,
            // `rx` already released on a prior terminal — treat as exhausted.
            None => None,
        };
        match recv {
            Some(ServerReadMessage::Batch(batch)) => Ok(Some(batch)),
            // Columns are delivered exactly once, consumed by the handshake — a second is impossible.
            Some(ServerReadMessage::Columns(_)) => {
                self.finish();
                Err(ServerReadError::Internal)
            }
            // The row channel closed → the drive finished; read the terminal outcome. Await the
            // oneshot through `as_mut()` (NOT `take()`) and `finish()` (mark done + release the lease +
            // drop rx/terminal) only AFTER the terminal resolves — so a `next_batch` cancelled (dropped)
            // in the row-close/terminal-send window leaves the receiver + lease intact and can be
            // RETRIED, never returning a stale `Ok(None)` that would hide a `Terminal::Err`
            // (cancellation-safe, BINDING #2/PR-1).
            None => {
                let outcome = match self.terminal.as_mut() {
                    Some(terminal_rx) => Some(terminal_rx.await),
                    None => None,
                };
                // Reached only once the await RESOLVED (a cancelled await never gets here).
                self.finish();
                match outcome {
                    Some(Ok(Terminal::Done)) => {
                        self.observe_done();
                        Ok(None)
                    }
                    Some(Ok(Terminal::Err(e))) => Err(e),
                    // The terminal sender dropped without sending — never a silent Ok(None).
                    Some(Err(_)) => Err(ServerReadError::Internal),
                    // The terminal was already consumed by a prior call — exhausted.
                    None => Ok(None),
                }
            }
        }
    }

    /// Poll for the next owned [`RowBatch`] without constructing a future that borrows this handle.
    ///
    /// This is the poll-shaped twin of [`ServerReadHandle::next_batch`] used by Slice 15a's
    /// hand-rolled HTTP body. It polls the retained row receiver directly, preserving its registered
    /// waker across body polls. Once that channel closes, it polls the retained terminal oneshot and
    /// calls [`ServerReadHandle::finish`] only after the terminal resolves, preserving the same
    /// cancellation-safe/no-stale-`Ok(None)` contract as the async method.
    pub(crate) fn poll_next_resolved_batch(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<Option<ServerReadBatch>, ServerReadError>> {
        if self.done {
            return Poll::Ready(Ok(None));
        }

        match self.rx.as_mut().map(|rx| rx.poll_recv(cx)) {
            Some(Poll::Pending) => Poll::Pending,
            Some(Poll::Ready(Some(ServerReadMessage::Batch(batch)))) => {
                Poll::Ready(Ok(Some(batch)))
            }
            // Columns are delivered exactly once and consumed by the first-event handshake.
            Some(Poll::Ready(Some(ServerReadMessage::Columns(_)))) => {
                self.finish();
                Poll::Ready(Err(ServerReadError::Internal))
            }
            // A missing `rx` has the same already-released/exhausted meaning as in `next_batch`.
            Some(Poll::Ready(None)) | None => {
                let outcome = match self.terminal.as_mut() {
                    Some(terminal_rx) => match Pin::new(terminal_rx).poll(cx) {
                        Poll::Pending => return Poll::Pending,
                        Poll::Ready(outcome) => Some(outcome),
                    },
                    None => None,
                };
                // Reached only after the retained terminal resolved (or was already consumed).
                self.finish();
                Poll::Ready(match outcome {
                    Some(Ok(Terminal::Done)) => {
                        self.observe_done();
                        Ok(None)
                    }
                    Some(Ok(Terminal::Err(e))) => Err(e),
                    Some(Err(_)) => Err(ServerReadError::Internal),
                    None => Ok(None),
                })
            }
        }
    }

    /// Mark the stream exhausted and RELEASE admission capacity + the row/terminal receivers on TERMINAL
    /// CONSUMPTION (Slice 10b, PR-1): dropping `lease` frees the inflight slot + receiver-side
    /// channel-slot share the instant the consumer observes the terminal — not only on
    /// handle drop. A buffered consumer's lease stays: its answer is still to be sent. Called only
    /// after a terminal has resolved (cancellation-safe).
    fn finish(&mut self) {
        self.done = true;
        self.rx = None;
        self.terminal = None;
        // A buffered response takes the lease with its bytes.
        if self.terminal_authority != ReadTerminalAuthority::BufferedConsumer {
            self.lease = None;
        }
    }

    fn observe_done(&mut self) {
        if self.terminal_authority == ReadTerminalAuthority::BufferedConsumer {
            self.owes_final_claim = true;
        }
    }

    /// H3: record the buffered consumer's final outcome (`Clean` once the complete response fits, or
    /// its encoding error) after `Done`, then retire the query. A prior winner is preserved
    /// (first-claim-wins). Returns the registry winner, which the caller projects.
    pub(crate) fn finalize_buffered(
        &mut self,
        outcome: QueryTerminalOutcome,
    ) -> Option<QueryTerminalOutcome> {
        self.cancel_on_drop = false;
        if std::mem::take(&mut self.owes_final_claim) {
            self.registration.claim_terminal(outcome);
            self.registration.retire_query();
        }
        self.terminal_outcome()
    }
}

impl Drop for ServerReadHandle {
    fn drop(&mut self) {
        // Consumer disconnect claims its cause before signalling the producer. A late drop after some
        // other terminal won emits no signal, preserving that winner.
        if self.cancel_on_drop {
            self.registration.cancel_for_disconnect(&self.cancel);
        }
        if self.terminal_authority == ReadTerminalAuthority::BufferedConsumer {
            // `close` then `try_recv` decides the owner of a buffered `Done` race-free: a send that
            // completed first is returned here (this handle settles it), and a later send fails (the
            // producer settles it).
            if let Some(terminal_rx) = self.terminal.as_mut() {
                terminal_rx.close();
                if matches!(terminal_rx.try_recv(), Ok(Terminal::Done)) {
                    self.owes_final_claim = true;
                }
            }
            if self.owes_final_claim {
                self.registration
                    .claim_terminal(QueryTerminalOutcome::disconnect());
                self.registration.retire_query();
            }
        }
    }
}

/// Arms the first-event await so a dropped caller claims Disconnect before cancelling the spawned
/// drive. It retains only query-terminal access, never an extra lifecycle registration.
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

// ---- Test-only deterministic fault/latch seam (compiled out of every non-test build) --------------

/// A test-only injected fault for [`ServerReadExecutor::execute_admin_read`] (Phase 5 Slice 18.1),
/// taken once (one-shot) so a subsequent admin read on the same executor runs clean — proving the
/// service SURVIVES each fault. Compiled out of production.
#[cfg(test)]
pub(crate) enum AdminFault {
    /// Return this storage error from the projection (mapped to `Storage(..)`): `Codec`/`Corrupt`/
    /// `Io`/`Busy` exercise the storage-code path.
    Storage(StorageError),
    /// Force `ServerReadError::ArithmeticOverflow` at the shared read-admission mapping point.
    Overflow,
    /// Panic inside the caught admin-read closure (→ sanitized `Panicked`).
    Panic,
}

/// Test-only observations emitted immediately after each real streaming producer release boundary.
#[cfg(test)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum StreamingProducerDropStep {
    DriveLocalsDropped,
    RowSenderDropped,
    SenderSlotShareDropped,
    SnapshotDropped,
    BackendCloneDropped,
    ExecutionPermitDropped,
    TerminalPublished,
    ServingClaimDropped,
    ProducerRegistrationDropped,
}

#[cfg(test)]
fn record_streaming_producer_drop_step(
    tx: &Option<std::sync::mpsc::Sender<StreamingProducerDropStep>>,
    step: StreamingProducerDropStep,
) {
    if let Some(tx) = tx {
        let _ = tx.send(step);
    }
}

/// Test-only observations emitted immediately after each real [`DispatchReadUnwindOwner`] release
/// boundary (Phase 5 Slice 20.3-Q12).
#[cfg(test)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum DispatchReadDropStep {
    DispatchLocalsDropped,
    AdmissionDropped,
    BackendCloneDropped,
    ExecutionPermitDropped,
    TerminalPublished,
    ServingClaimDropped,
    RegistrationDropped,
}

#[cfg(test)]
fn record_dispatch_read_drop_step(
    tx: &Option<std::sync::mpsc::Sender<DispatchReadDropStep>>,
    step: DispatchReadDropStep,
) {
    if let Some(tx) = tx {
        let _ = tx.send(step);
    }
}

/// Test-only observations emitted immediately after each real [`AdminReadUnwindOwner`] release
/// boundary (Phase 5 Slice 20.3-Q14).
#[cfg(test)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum AdminReadDropStep {
    AdminProjectionLocalsDropped,
    ReservationDropped,
    SnapshotDropped,
    BackendCloneDropped,
    ExecutionPermitDropped,
    TerminalPublished,
    ServingClaimDropped,
    TaskRegistrationDropped,
}

#[cfg(test)]
fn record_admin_read_drop_step(
    tx: &Option<std::sync::mpsc::Sender<AdminReadDropStep>>,
    step: AdminReadDropStep,
) {
    if let Some(tx) = tx {
        let _ = tx.send(step);
    }
}

/// The per-executor test hook: an optional in-drive concurrency latch, a one-shot panic fault, and a
/// per-task completion signal. Cloned into each blocking task; `Arc`/`Sender` inside make the clone
/// cheap and the state shared with the test. A real seam on the REAL drive path — never a mock.
#[cfg(test)]
#[derive(Clone)]
pub(crate) struct TestHook {
    /// The capture session (22a-s7/s8) active on the thread that constructed this hook, if any —
    /// entered at the top of every read-side blocking-task body (`run_server_read`,
    /// `run_dispatch_read`, `run_admin_read`) so query-log events they emit are attributed to the test
    /// that built this executor. Populated by `Default::default()`, never by hand.
    pub(crate) capture_token: Option<crate::querylog_capture::CaptureToken>,
    /// If set, each drive blocks in [`ChannelChunkSink::columns`] (after publishing columns) until the
    /// test opens the shared [`CapLatch`], while recording peak in-drive concurrency. `pub(crate)` so
    /// the Slice 19.2 mid-stream-deadline test can stall a live read AFTER columns.
    pub(crate) latch: Option<Arc<CapLatch>>,
    /// If set, incremented exactly once at the point `acquire_execution_permit` returns a successful
    /// permit (22a-s4) — the direct witness of "an execution-worker permit was acquired," independent
    /// of whether the drive that follows a successful acquisition ever starts.
    pub(crate) permit_acquisitions: Option<Arc<AtomicUsize>>,
    /// If set, a shared [`TrySendError::Full`](mpsc::error::TrySendError::Full) arm blocks immediately
    /// after the real bounded Tokio channel rejects the current message, while the live receiver still
    /// owns every queued message and this send stack owns the returned current message. The shared arm
    /// is variant-agnostic and can in principle receive Columns or Batch, although in practice only a
    /// Batch realistically reaches Full against a live receiver. This timing-only seam has no decision
    /// authority; it runs on the existing `spawn_blocking` thread without holding a lifecycle,
    /// governor, admission, semaphore, storage, channel-internal, or user lock.
    pub(crate) full_channel_hold: Option<Arc<CapLatch>>,
    /// If set, observe the aggregate's exact release boundaries on the real producer thread. The
    /// unbounded sender cannot block and has no decision authority.
    streaming_producer_drop_steps: Option<std::sync::mpsc::Sender<StreamingProducerDropStep>>,
    /// A one-shot fault checked immediately after a real `TrySendError::Full` hold returns, while the
    /// returned current message is still owned by the send stack. False by default.
    panic_on_full_channel: Arc<std::sync::atomic::AtomicBool>,
    /// If set, the read's blocking task panics with this before its drive, where no panic is caught.
    pub(crate) panic_outside_drive: Option<Arc<str>>,
    /// A ONE-SHOT after-columns panic fault: the first [`ChannelChunkSink::batch`] to observe it `true`
    /// swaps it `false` and panics, so exactly one drive faults and a SUBSEQUENT read on the same
    /// executor runs clean (proving the executor survives a drive panic). Shared across tasks.
    pub(crate) panic_after_columns: Arc<std::sync::atomic::AtomicBool>,
    /// The test-supplied raw panic payload embedded in the injected panic message. The sibling
    /// `panic_after_columns` flag is one-shot, so this payload can be observed by at most one panic;
    /// production panic handling must never format or log it.
    pub(crate) panic_payload: Option<Arc<str>>,
    /// If set, [`ChannelChunkSink::columns`] blocks here BEFORE publishing columns — so a test can hold a
    /// drive in the "spawned, snapshot open, permit + reservations held, but no columns delivered yet"
    /// state and cancel the `execute_read` future mid-handshake (Slice 10b) OR trip a request deadline
    /// before the first columns (Slice 19.2's `grpc_deadline_before_read_columns_reclaims_admission`,
    /// which is why this field + [`CapLatch`] are `pub(crate)`).
    pub(crate) pre_columns_hold: Option<Arc<CapLatch>>,
    /// If set, the panic arm of [`run_server_read`] blocks here AFTER the sanitized `log_query_panic`
    /// call but BEFORE the permit is released — so a test can prove the permit is held across panic
    /// reporting.
    panic_report_hold: Option<Arc<CapLatch>>,
    /// If set, [`run_server_read`] blocks here in the gap AFTER the permit is released and the row
    /// channel has closed but BEFORE the terminal oneshot is sent — so a test can cancel a `next_batch`
    /// mid-terminal-await. `pub(crate)` so S3a-c Story 16's HTTP mid-stream terminal tests can hold a
    /// producer in the "all rows delivered, no terminal claimed yet" state that makes a mid-stream
    /// deadline the genuine winner rather than a loser to an already-published `Clean`.
    pub(crate) pre_terminal_hold: Option<Arc<CapLatch>>,
    /// If set, the [`ServerReadExecutor::execute_dispatch_read_parsed_registered`] blocking closure
    /// blocks here AFTER constructing its whole [`DispatchReadUnwindOwner`] aggregate (so admission is
    /// charged while parked) but BEFORE the `catch_unwind` dispatch drive — so a test can hold a
    /// read-class dispatch in the "spawned, admission charged, uncancellable blocking work not yet
    /// run" state, drop the calling future, and prove admission stays charged until this hold is
    /// released (Slice 14d resource-lifetime proof). `pub(crate)` so the Slice 19.2 dispatch
    /// terminal-wait-deadline test can stall the dispatch while its deadline expires.
    pub(crate) dispatch_drive_hold: Option<Arc<CapLatch>>,
    /// If set, [`run_dispatch_read`] blocks after computing and releasing a dispatch result but
    /// before the terminal publisher claims/sends it. Used to prove a winning control cause cannot
    /// allow that stale result to escape.
    pub(crate) dispatch_pre_terminal_hold: Option<Arc<CapLatch>>,
    /// If set, [`run_dispatch_read`]'s caught scope blocks here AFTER a real
    /// [`grax_query::dispatch_parsed_statement`] preparation succeeded, while the returned opaque
    /// dispatched value still owns its counted snapshot — so a test can force a caught panic while a
    /// real snapshot is genuinely live (Phase 5 Slice 20.3-Q12). Additive to, and never a replacement
    /// for, `dispatch_drive_hold` above, which remains the pre-preparation boundary the dropped-future
    /// and deadline regressions rely on.
    dispatch_after_prepare_hold: Option<Arc<CapLatch>>,
    /// A ONE-SHOT fault (Phase 5 Slice 20.3-Q12) consumed immediately after `dispatch_after_prepare_hold`
    /// opens, while the opaque dispatched value still owns its counted snapshot: the first caught
    /// dispatch drive to observe it `true` swaps it `false` and panics, so exactly one drive faults and
    /// a subsequent read on the same executor runs clean. False by default; never read/mutated outside
    /// the caught scope.
    panic_after_dispatch_prepare: Arc<std::sync::atomic::AtomicBool>,
    /// If set, observe [`DispatchReadUnwindOwner`]'s exact release boundaries on the real ReadDispatch
    /// task thread (Phase 5 Slice 20.3-Q12). The unbounded sender cannot block and has no decision
    /// authority.
    dispatch_read_drop_steps: Option<std::sync::mpsc::Sender<DispatchReadDropStep>>,
    /// If set, [`ServerReadExecutor::execute_admin_read_registered`]'s blocking closure applies this
    /// one-shot injected fault (Phase 5 Slice 18.1) — a forced `ArithmeticOverflow`, a caught-closure
    /// panic, or a projection `Storage` error — then leaves the executor clean for a subsequent
    /// (surviving) read.
    pub(crate) admin_fault: Option<Arc<std::sync::Mutex<Option<AdminFault>>>>,
    /// If set, [`ServerReadExecutor::execute_admin_read_registered`]'s blocking closure parks here AFTER
    /// binding
    /// its whole admission bundle (charged) but BEFORE the projection runs — so a test can drop the
    /// caller future and prove admission stays charged until this uncancellable task completes.
    /// `pub(crate)` so the Slice 19.2 Schema deadline-race test can stall the governed admin read.
    pub(crate) admin_drive_hold: Option<Arc<CapLatch>>,
    /// If set, [`run_admin_read`]'s caught scope blocks here AFTER a real projection `F` returns
    /// successfully, while the grown `Query` reservation/snapshot/permit/claim/task registration are
    /// all still genuinely live — so a test can force a caught panic before the success export
    /// (Phase 5 Slice 20.3-Q14). Additive to, and never a replacement for, `admin_drive_hold` above.
    admin_after_projection_hold: Option<Arc<CapLatch>>,
    /// A ONE-SHOT fault (Phase 5 Slice 20.3-Q14) consumed immediately after `admin_after_projection_hold`
    /// opens, while the grown Query reservation/snapshot/permit/claim/task registration are still
    /// genuinely live: the first caught projection to observe it `true` swaps it `false` and panics, so
    /// exactly one drive faults and a subsequent read on the same executor runs clean. False by
    /// default; never read/mutated outside the caught scope.
    panic_after_admin_projection: Arc<std::sync::atomic::AtomicBool>,
    /// If set, observe [`AdminReadUnwindOwner`]'s exact release boundaries on the real AdminProjection
    /// task thread (Phase 5 Slice 20.3-Q14). The unbounded sender cannot block and has no decision
    /// authority.
    admin_read_drop_steps: Option<std::sync::mpsc::Sender<AdminReadDropStep>>,
    /// If set, [`ServerReadExecutor::execute_dispatch_read_parsed_registered`]'s blocking closure
    /// signals here at its very end — AFTER the admission bundle has released, the terminal has been
    /// published, AND the dispatch registration (Phase 5 Slice 20.2 S3f2) has been dropped — so a test
    /// can observe actual task completion without assuming that terminal-receiver wakeup means the
    /// detached closure has returned. `pub(crate)` so `service::tests` can install it.
    pub(crate) dispatch_completed: Option<std::sync::mpsc::Sender<()>>,
    /// If set, [`ServerReadExecutor::execute_admin_read_registered`]'s blocking closure signals here at
    /// its very end — AFTER the admission bundle has released, the terminal has been published, AND the
    /// task's OWN Reader registration share (Phase 5 Slice 20.2 S3f2) has been dropped — so a test can
    /// observe actual task completion distinct from a successful `AdminRead`'s own travelling share
    /// (which survives until the caller drops it). `pub(crate)` so `service::tests` can install it.
    pub(crate) admin_completed: Option<std::sync::mpsc::Sender<()>>,
    /// If set, [`run_server_read`] signals here at its very end (after releasing the permit, publishing
    /// the terminal, dropping its serving-claim share, AND — per Phase 5 Slice 20.2 S3f3 — dropping its
    /// OWN Reader registration share), so a test can deterministically observe that a blocking task
    /// fully completed without parking. `pub(crate)` so `service::tests` can install it (the S3f3
    /// streaming-lifetime proof).
    pub(crate) completed: Option<std::sync::mpsc::Sender<()>>,
    /// If set, each task appends its `src` here at START (permit already acquired), so a FIFO test can
    /// assert execution-permit ACQUISITION order (Slice 10b). At `max_read_concurrency = 1` tasks run
    /// serially, so this is FIFO start order — never completion order.
    start_log: Option<Arc<std::sync::Mutex<Vec<String>>>>,
    /// If set, [`ServerReadExecutor::execute_read_parsed_impl`] blocks here (in the ASYNC caller, not a
    /// blocking task) immediately before [`ReadSubmissionHandoff::begin_submission`] — so a test can
    /// park a streaming caller in the "registered, admitted, permit held, but not yet submitted" state
    /// and force it to observe a real `publish_draining` seal (Phase 5 Slice 20.3-Q03). This is a real
    /// synchronous block on the CALLER's own poll thread (unlike every other hold above, which parks
    /// inside an already-spawned blocking task) — a test installing it MUST drive the call on its own
    /// dedicated OS thread with its own current-thread Tokio runtime, never a shared/multi-threaded
    /// runtime, or it will stall that runtime's other tasks. `pub(crate)` so `service::tests` can
    /// install it via `Lifecycle::new_with_test_event_sender`-backed services.
    pub(crate) pre_stream_submission_hold: Option<Arc<CapLatch>>,
    /// If set, [`ServerReadExecutor::execute_dispatch_read_parsed_impl`] blocks here (in the ASYNC
    /// caller, not a blocking task) immediately before [`ReadSubmissionHandoff::begin_submission`] —
    /// so a test can park a read-class dispatch caller in the "registered, admitted, permit held, but
    /// not yet submitted" state and force it to observe a real `publish_draining` seal (Phase 5 Slice
    /// 20.3-Q04). Distinct from `pre_stream_submission_hold`: the streaming and dispatch boundaries are
    /// separate production sites and need independently armable proof. Carries the same real
    /// synchronous-block-on-the-caller's-own-thread caveat as that field. `pub(crate)` so
    /// `service::tests` can install it.
    pub(crate) pre_dispatch_submission_hold: Option<Arc<CapLatch>>,
    /// If set, [`ServerReadExecutor::execute_admin_read_impl`] blocks here (in the ASYNC caller, not a
    /// blocking task) immediately before [`ReadSubmissionHandoff::begin_submission`] — so a test can
    /// park an admin-projection caller in the "registered, admitted, permit held, but not yet submitted"
    /// state and force it to observe a real `publish_draining` seal (Phase 5 Slice 20.3-Q05). Distinct
    /// from `pre_stream_submission_hold`/`pre_dispatch_submission_hold`: the streaming, dispatch, and
    /// admin boundaries are separate production sites and need independently armable proof. Carries the
    /// same real synchronous-block-on-the-caller's-own-thread caveat as those fields. `pub(crate)` so
    /// `service::tests` can install it.
    pub(crate) pre_admin_submission_hold: Option<Arc<CapLatch>>,
    /// If set, each of the three read paths parks here immediately before it acquires the database.
    pub(crate) pre_acquire_hold: Option<Arc<CapLatch>>,
    /// If set, incremented immediately before the real generic projection call `f(&view, &mut charge)`
    /// inside [`ServerReadExecutor::execute_admin_read_impl`]'s spawned closure (Phase 5 Slice 20.3-Q05)
    /// — the exact production invocation boundary. A test uses this as a positive oracle: one increment
    /// per real projection call on a normal route, and an unchanged snapshot after a sealed handoff
    /// rejection (which never reaches this point, since `F` is never moved into a task when
    /// `begin_submission` fails). Never read or mutated by production logic; test-only observation only.
    /// `pub(crate)` so `service::tests` can install it.
    pub(crate) admin_projection_invocations: Option<Arc<AtomicUsize>>,
}

/// Hand-written (22a-s8) rather than derived: `Default::default()` must capture whatever capture
/// session is active on the CALLING thread via `CaptureToken::current()`, which `#[derive(Default)]`
/// cannot express. Every other field keeps its prior derived-default value.
#[cfg(test)]
impl Default for TestHook {
    fn default() -> Self {
        TestHook {
            capture_token: crate::querylog_capture::CaptureToken::current(),
            latch: None,
            permit_acquisitions: None,
            full_channel_hold: None,
            streaming_producer_drop_steps: None,
            panic_on_full_channel: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            panic_after_columns: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            panic_payload: None,
            panic_outside_drive: None,
            pre_columns_hold: None,
            panic_report_hold: None,
            pre_terminal_hold: None,
            dispatch_drive_hold: None,
            dispatch_pre_terminal_hold: None,
            dispatch_after_prepare_hold: None,
            panic_after_dispatch_prepare: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            dispatch_read_drop_steps: None,
            admin_fault: None,
            admin_drive_hold: None,
            admin_after_projection_hold: None,
            panic_after_admin_projection: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            admin_read_drop_steps: None,
            dispatch_completed: None,
            admin_completed: None,
            completed: None,
            start_log: None,
            pre_stream_submission_hold: None,
            pre_dispatch_submission_hold: None,
            pre_admin_submission_hold: None,
            pre_acquire_hold: None,
            admin_projection_invocations: None,
        }
    }
}

#[cfg(test)]
impl TestHook {
    /// Arm the one-shot after-columns panic with a raw payload. Payload assignment happens before the
    /// atomic flag is published so a concurrently-starting read can never observe an armed fault
    /// without its payload.
    pub(crate) fn arm_panic_after_columns(&mut self, payload: Arc<str>) {
        self.panic_payload = Some(payload);
        self.panic_after_columns
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }
}

/// A deterministic in-drive latch + RAII peak counter (BINDING #5). Each drive that reaches
/// [`CapLatch::enter`] bumps `active` (recording `peak`), signals `arrived`, then blocks on a
/// condition-variable GATE (not a cyclic barrier, so a drive that arrives AFTER the gate is opened
/// proceeds immediately — needed for the N > CAP cap proof). The RAII guard decrements `active` on
/// release.
#[cfg(test)]
pub(crate) struct CapLatch {
    active: std::sync::atomic::AtomicUsize,
    peak: std::sync::atomic::AtomicUsize,
    arrived: std::sync::mpsc::Sender<()>,
    gate_open: std::sync::Mutex<bool>,
    gate_cv: std::sync::Condvar,
}

#[cfg(test)]
impl CapLatch {
    pub(crate) fn new(arrived: std::sync::mpsc::Sender<()>) -> Self {
        use std::sync::atomic::AtomicUsize;
        CapLatch {
            active: AtomicUsize::new(0),
            peak: AtomicUsize::new(0),
            arrived,
            gate_open: std::sync::Mutex::new(false),
            gate_cv: std::sync::Condvar::new(),
        }
    }

    fn enter(&self) {
        use std::sync::atomic::Ordering::SeqCst;

        /// RAII: `active -= 1` on drop, so peak concurrency is measured strictly while drives are
        /// parked here holding their permits.
        struct ConcGuard<'a>(&'a CapLatch);
        impl Drop for ConcGuard<'_> {
            fn drop(&mut self) {
                self.0.active.fetch_sub(1, SeqCst);
            }
        }

        let n = self.active.fetch_add(1, SeqCst) + 1;
        self.peak.fetch_max(n, SeqCst);
        let _guard = ConcGuard(self);
        let _ = self.arrived.send(());
        // Block until the gate is opened; a drive arriving after `open()` proceeds immediately.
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

    #[allow(dead_code)]
    pub(crate) fn peak(&self) -> usize {
        self.peak.load(std::sync::atomic::Ordering::SeqCst)
    }
}

#[cfg(test)]
pub(crate) mod phase5_tests {
    use super::*;

    use std::future::Future;
    use std::pin::Pin;
    use std::sync::atomic::Ordering::SeqCst;
    use std::sync::{Arc, Mutex};
    use std::task::{Context, Poll, Waker};

    use grax_core::{MemoryOwner, PropMap};

    use grax::SchedulerConfig;

    use crate::lifecycle::{Lifecycle, WorkClass, WorkKind};
    use crate::service::ServerAdminError;
    use crate::ServerConfig;

    // ---- 21c-S18 diagnostic seam ----------------------------------------------------------------

    /// A cancelled wait must release its `waiters` registration (round-7 review finding). If it did
    /// not, `waiters` would stay above zero forever and every later permit transition would re-enter
    /// `Notify::notify_waiters()` — which unconditionally takes tokio's waiter-list mutex — putting a
    /// mutex back on the production read hot path the gate exists to keep clean.
    #[tokio::test]
    async fn cancelled_wait_releases_its_waiter_registration() {
        let counter = ActiveReadCounter::new();
        assert_eq!(counter.waiters.load(SeqCst), 0);

        // Never satisfiable (count stays 0), so the wait is pending when the timeout cancels it.
        let cancelled = tokio::time::timeout(
            std::time::Duration::from_millis(20),
            counter.wait_until_at_least(1),
        )
        .await;
        assert!(cancelled.is_err(), "the wait must still have been pending");
        assert_eq!(
            counter.waiters.load(SeqCst),
            0,
            "a cancelled wait leaked its waiter registration, which would force every later permit \
             transition back through the Notify mutex"
        );

        // The gate is therefore back on its allocation-free fast path.
        counter.increment();
        assert_eq!(counter.load(), 1);
        counter.decrement();
        assert_eq!(counter.load(), 0);
    }

    /// A satisfied wait also releases its registration, and returns as soon as the target is reached.
    #[tokio::test]
    async fn satisfied_wait_returns_and_releases_its_registration() {
        let counter = Arc::new(ActiveReadCounter::new());
        counter.increment();
        // Already at the target: returns immediately, without ever awaiting.
        counter.wait_until_at_least(1).await;
        assert_eq!(counter.waiters.load(SeqCst), 0);

        let waiter = Arc::clone(&counter);
        let handle = tokio::spawn(async move { waiter.wait_until_at_least(2).await });
        // Synchronize on the waiter being GENUINELY REGISTERED AND PENDING before satisfying it. A
        // single `yield_now()` gives no such guarantee, so without this the spawned task could take
        // the already-satisfied path and this test would never exercise wake-from-pending at all.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while counter.waiters.load(SeqCst) == 0 {
            assert!(
                std::time::Instant::now() < deadline,
                "the spawned waiter never registered, so wake-from-pending was never exercised"
            );
            tokio::task::yield_now().await;
        }
        assert_eq!(
            counter.waiters.load(SeqCst),
            1,
            "exactly the spawned waiter must be registered and pending here"
        );
        counter.increment();
        handle.await.expect("the waiter task completes");
        assert_eq!(counter.waiters.load(SeqCst), 0);
        assert_eq!(counter.load(), 2);
    }

    /// The wait returns although every read has already finished: the peak, not the live level, is what
    /// it can still see. This is the interleaving a loaded host produces (two reads admitted and
    /// released before the waiter is next polled), made deterministic by raising and releasing the
    /// counter before the wait is ever polled.
    #[tokio::test]
    async fn wait_sees_a_peak_that_was_raised_and_released_before_it_was_polled() {
        let counter = ActiveReadCounter::new();
        counter.reset_peak();
        counter.increment();
        counter.increment();
        counter.decrement();
        counter.decrement();
        assert_eq!(counter.load(), 0, "every read has finished again");

        tokio::time::timeout(
            std::time::Duration::from_secs(5),
            counter.wait_until_at_least(2),
        )
        .await
        .expect("the peak of two must satisfy the wait although the level is back at zero");
        assert_eq!(counter.waiters.load(SeqCst), 0);
    }

    /// The mark is exactly "reached since the reset": a peak from before the reset does not satisfy a
    /// later wait, and a peak below the target does not either.
    #[tokio::test]
    async fn reset_discards_an_earlier_peak_and_a_lower_peak_does_not_satisfy() {
        let counter = ActiveReadCounter::new();
        counter.increment();
        counter.increment();
        counter.decrement();
        counter.decrement();
        counter.reset_peak();
        assert_eq!(counter.peak(), 0, "the reset starts from the current count");

        // Two reads completed one after the other never overlap, so the peak stays one (a cumulative
        // admission count would reach two and wrongly satisfy the wait).
        counter.increment();
        counter.decrement();
        counter.increment();
        counter.decrement();
        assert_eq!(counter.peak(), 1);
        let pending = tokio::time::timeout(
            std::time::Duration::from_millis(20),
            counter.wait_until_at_least(2),
        )
        .await;
        assert!(
            pending.is_err(),
            "a peak of one must not satisfy a wait for two"
        );
        assert_eq!(counter.waiters.load(SeqCst), 0);

        // A reset while a read is still active starts from that read, not from zero.
        counter.increment();
        counter.reset_peak();
        assert_eq!(counter.peak(), 1);
        counter.decrement();
    }

    // ---- fixtures ------------------------------------------------------------------------------

    use grax_testkit::{
        OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget,
    };

    struct TemporaryDatabase(Option<OwnedTemporaryDatabase<Database>>);

    impl TemporaryDatabase {
        fn create(
            tag: &str,
            constructor: impl FnOnce(&std::path::Path) -> Result<Database, grax::Error>,
        ) -> Self {
            let cleanup = TemporaryCleanupAuthority::new(
                TemporaryDatabaseTarget::reserve(&format!("read-executor-{tag}")).unwrap(),
            );
            Self(Some(
                OwnedTemporaryDatabase::create(&cleanup, constructor).expect("create db"),
            ))
        }
    }

    impl std::ops::Deref for TemporaryDatabase {
        type Target = Database;

        fn deref(&self) -> &Self::Target {
            self.0.as_ref().unwrap().handle()
        }
    }

    impl Drop for TemporaryDatabase {
        fn drop(&mut self) {
            let Some(owned) = self.0.take() else {
                return;
            };
            let result = owned.close();
            if !std::thread::panicking() {
                result.expect("close temporary database");
            }
        }
    }

    /// Seed a tiny `Person` graph: `(Ada{36}) -[:KNOWS]-> (Grace{45})`, plus a lone `(Alan{41})`.
    fn seed(db: &Database) {
        let w = db.storage().begin_write().unwrap();
        let person = w.intern_label("Person").unwrap();
        let name = w.intern_propkey("name").unwrap();
        let age = w.intern_propkey("age").unwrap();
        let knows = w.intern_reltype("KNOWS").unwrap();
        let mk = |n: &str, a: i64| -> PropMap {
            let mut m = PropMap::new();
            m.insert(name, Value::Str(n.to_owned()));
            m.insert(age, Value::Int(a));
            m
        };
        let ada = w.create_node(vec![person], mk("Ada", 36)).unwrap();
        let grace = w.create_node(vec![person], mk("Grace", 45)).unwrap();
        let _alan = w.create_node(vec![person], mk("Alan", 41)).unwrap();
        w.create_edge(ada, grace, knows, PropMap::new()).unwrap();
        w.commit().unwrap();
    }

    /// A quiesced scheduler config (22a-s18): a long `poll_interval` so the background
    /// index-scheduler thread's REPEAT idle ticks — which open a transient read snapshot via
    /// `reclaim_failed_generations_controlled`/`due_index_jobs`/`prune_index_job_history_controlled`
    /// even when no index job is due — cannot land inside a consumer's own precise
    /// `open_read_txn_count()` assertion window under ordinary libtest parallelism. Callers must still
    /// use [`wait_for_scheduler_idle`] to cover the FIRST tick, which runs asynchronously immediately
    /// on thread start regardless of `poll_interval` (review round 1 finding).
    pub(crate) fn quiesced_scheduler_config() -> SchedulerConfig {
        SchedulerConfig {
            poll_interval: Duration::from_secs(3600),
            ..SchedulerConfig::default()
        }
    }

    /// Block until the background index-scheduler has completed its first tick and parked (22a-s18
    /// review round 1): a quiesced `poll_interval` alone only suppresses REPEAT ticks — the scheduler
    /// thread's very first tick still runs asynchronously immediately on construction, before it ever
    /// consults `poll_interval`, so without this a test's own baseline capture could still race that
    /// first tick's transient read snapshot. `scheduler_idle_waits() >= 1` is recorded only after a
    /// tick finds nothing due and parks (`run_loop`'s `idle_waits.fetch_add` precedes `wake.wait`), so
    /// this deterministically proves the first tick's snapshot has already closed.
    pub(crate) fn wait_for_scheduler_idle(db: &Database) {
        assert!(
            wait_until(|| db.scheduler_idle_waits() >= 1),
            "the background scheduler must complete its first idle tick and park before the test \
             takes any baseline snapshot count"
        );
    }

    /// Create a seeded database (default limits) and its temp-path guard, with a quiesced scheduler
    /// (22a-s18) so its background snapshot noise cannot land inside a consumer's own precise
    /// `open_read_txn_count()` assertions. No test built on this fixture creates an index, so the
    /// scheduler has no legitimate work to lose by parking this long.
    fn seeded_db(tag: &str) -> TemporaryDatabase {
        let db = TemporaryDatabase::create(tag, |path| {
            Database::create_with_scheduler_config(path, quiesced_scheduler_config())
        });
        wait_for_scheduler_idle(&db);
        seed(&db);
        db
    }

    /// A share of `db`'s serving claim, for constructing a test executor.
    fn claim(db: &Database) -> Arc<ActiveServiceGuard> {
        Arc::new(db.try_claim_service(0).expect("claim the serving slot"))
    }

    /// `ActiveServiceGuardCell::release`
    /// is intrinsically idempotent, and cloning the cell handle never clones the wrapped guard share —
    /// only one cell exists, releasing through any clone empties it for every other clone too.
    #[test]
    fn active_service_guard_cell_release_is_idempotent() {
        let db = TemporaryDatabase::create("guard-cell-idempotent", |path| Database::create(path));

        let share = claim(&db);
        assert!(db.is_serving(), "the claim is held before any cell exists");

        let cell = ActiveServiceGuardCell::new(share);
        let cell_clone = cell.clone();
        assert_eq!(
            cell.strong_count(),
            Some(1),
            "one wrapped guard share, no extra clone"
        );

        cell.release();
        assert!(
            !db.is_serving(),
            "releasing through the first handle drops the sole wrapped share"
        );
        assert_eq!(cell.strong_count(), None, "the cell is now empty");

        // A second release, through the CLONE, must be a safe no-op: no panic, no re-claim, no change.
        cell_clone.release();
        assert!(
            !db.is_serving(),
            "a repeat release through a clone must remain idle"
        );
        assert_eq!(cell_clone.strong_count(), None);
    }

    /// A test `ServerConfig` with the given execution/admission bounds; other fields default. A small
    /// `min_per_query_budget` keeps admission reservations trivially fundable on a default db.
    fn cfg(
        max_read_concurrency: usize,
        max_inflight_reads: usize,
        batch_channel_capacity: usize,
        min_per_query_budget: usize,
    ) -> ServerConfig {
        ServerConfig {
            max_read_concurrency,
            max_inflight_reads,
            batch_channel_capacity,
            min_per_query_budget,
            ..ServerConfig::default()
        }
    }

    /// Build a test executor (claims the serving slot). Uses a HIGH inflight cap + a tiny query budget
    /// so the 10a-inherited tests are admission-transparent; the 10b admission tests use `executor_cfg`.
    fn executor(db: &Database, cap: usize, chan_cap: usize) -> ServerReadExecutor {
        ServerReadExecutor::new(db.clone(), &cfg(cap, 1024, chan_cap, 4096), claim(db))
    }

    /// Build a test executor with EXPLICIT admission bounds (Slice 10b tests).
    fn executor_cfg(
        db: &Database,
        cap: usize,
        inflight: usize,
        chan_cap: usize,
        budget: usize,
    ) -> ServerReadExecutor {
        ServerReadExecutor::new(db.clone(), &cfg(cap, inflight, chan_cap, budget), claim(db))
    }

    /// Poll a future exactly once with a no-op waker.
    fn poll_once<F: Future + Unpin>(fut: &mut F) -> Poll<F::Output> {
        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);
        // Unconstrained: with the task's cooperative budget used up, a budgeted wait can report
        // pending without completing, and the no-op waker never polls it again.
        Pin::new(&mut tokio::task::coop::unconstrained(fut)).poll(&mut cx)
    }

    /// A yielding bounded busy-wait (the condition is the proof of progress; the deadline only turns a
    /// regression into a failure, not a hang). Mirrors the integration suite's `wait_until` — used to
    /// observe release that happens on a `spawn_blocking` thread, asynchronously relative to this test.
    fn wait_until(mut cond: impl FnMut() -> bool) -> bool {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while std::time::Instant::now() < deadline {
            if cond() {
                return true;
            }
            std::thread::yield_now();
        }
        cond()
    }

    /// Drain a handle to its terminal, counting rows.
    async fn drain(handle: &mut ServerReadHandle) -> usize {
        let mut n = 0;
        while let Some(batch) = handle.next_batch().await.expect("clean drain") {
            n += batch.into_rows().len();
        }
        n
    }

    /// Await `future`, failing the test instead of hanging when it does not finish in time.
    async fn bounded<T>(what: &str, future: impl Future<Output = T>) -> T {
        tokio::time::timeout(Duration::from_secs(10), future)
            .await
            .unwrap_or_else(|_| panic!("timed out: {what}"))
    }

    /// Drain a handle to its terminal and return the `p.age` values, sorted. Fails on any error or on
    /// a cell that is not an integer value.
    async fn collect_ages(handle: &mut ServerReadHandle) -> Vec<i64> {
        let mut ages = Vec::new();
        while let Some(batch) = handle.next_batch().await.expect("clean drain") {
            for row in batch.into_rows() {
                match row.as_slice() {
                    [grax_core::ResultCell::Value(Value::Int(age))] => ages.push(*age),
                    other => panic!("unexpected row: {other:?}"),
                }
            }
        }
        ages.sort_unstable();
        ages
    }

    #[derive(Clone, Copy, Debug)]
    enum PermitWaitCase {
        Streaming,
        Dispatch,
        Admin,
    }

    impl PermitWaitCase {
        const ALL: [Self; 3] = [Self::Streaming, Self::Dispatch, Self::Admin];

        fn kind(self) -> WorkKind {
            match self {
                PermitWaitCase::Streaming => WorkKind::StreamingRead,
                PermitWaitCase::Dispatch => WorkKind::ReadDispatch,
                PermitWaitCase::Admin => WorkKind::AdminProjection,
            }
        }

        fn tag(self) -> &'static str {
            match self {
                PermitWaitCase::Streaming => "streaming",
                PermitWaitCase::Dispatch => "dispatch",
                PermitWaitCase::Admin => "admin",
            }
        }
    }

    struct OpenLatchOnDrop(Arc<CapLatch>);

    impl Drop for OpenLatchOnDrop {
        fn drop(&mut self) {
            self.0.open();
        }
    }

    async fn execute_registered_permit_wait_case(
        case: PermitWaitCase,
        exec: &ServerReadExecutor,
        registration: WorkRegistration,
        handoff: WorkHandoff,
    ) -> Result<(), ServerReadError> {
        match case {
            PermitWaitCase::Streaming => {
                let cancel = registration.cancellation().clone();
                exec.execute_read_registered(
                    "RETURN 1 AS n".into(),
                    HashMap::new(),
                    cancel,
                    registration,
                    handoff,
                )
                .await
                .map(|_| ())
            }
            PermitWaitCase::Dispatch => {
                let src = "EXPLAIN RETURN 1 AS n".to_owned();
                let parsed = parse_statement(&src).expect("parse registered dispatch target");
                exec.execute_dispatch_read_parsed_registered(
                    src,
                    parsed,
                    HashMap::new(),
                    None,
                    None,
                    registration,
                    handoff,
                )
                .await
                .map(|_| ())
            }
            PermitWaitCase::Admin => exec
                .execute_admin_read_registered(|_, _| Ok(()), registration, handoff)
                .await
                .map(|_| ()),
        }
    }

    // ---- acquisition and the reader count -----------------------------------------------------

    const BOUND: Duration = Duration::from_secs(10);

    /// Run one registered read of `case`, held at the latch `arm` installs until `while_held` has run.
    /// The observer and the read each have their own thread, and the whole scenario is bounded.
    fn run_held_read(
        case: PermitWaitCase,
        db: &Database,
        arm: impl FnOnce(&mut ServerReadExecutor, Arc<CapLatch>) + Send + 'static,
        while_held: impl FnOnce(&ServerReadExecutor) + Send + 'static,
        after: impl FnOnce(&ServerReadExecutor, Result<(), ServerReadError>) + Send + 'static,
    ) {
        let (arrived_tx, arrived) = std::sync::mpsc::channel();
        let latch = Arc::new(CapLatch::new(arrived_tx));
        // Held here too, so an observer that never returns still releases the read.
        let _open = OpenLatchOnDrop(Arc::clone(&latch));
        let db = db.clone();
        crate::hosted::bounded(move || {
            let mut exec = executor(&db, 1, 8);
            arm(&mut exec, Arc::clone(&latch));
            let lifecycle = Lifecycle::new();
            let (registration, handoff) = lifecycle
                .register_work_with_handoff(case.kind(), CancellationToken::new())
                .expect("registered");

            let exec = Arc::new(exec);
            let _open = OpenLatchOnDrop(Arc::clone(&latch));
            let (done_tx, done) = std::sync::mpsc::channel();
            let reader = Arc::clone(&exec);
            std::thread::spawn(move || {
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .expect("runtime");
                let result = runtime.block_on(execute_registered_permit_wait_case(
                    case,
                    &reader,
                    registration,
                    handoff,
                ));
                drop(runtime);
                drop(reader);
                let _ = done_tx.send(result);
            });
            arrived.recv_timeout(BOUND).expect("the read arrives");
            while_held(&exec);
            latch.open();
            let result = done.recv_timeout(BOUND).expect("the read ends");
            after(&exec, result);
        });
    }

    #[test]
    fn a_read_reaching_acquisition_after_release_is_refused() {
        for case in PermitWaitCase::ALL {
            let db = seeded_db(&format!("acquire-refused-{}", case.tag()));
            run_held_read(
                case,
                &db,
                |exec, latch| exec.hook.pre_acquire_hold = Some(latch),
                |exec| {
                    exec.db_cell().release();
                    exec.guard_cell().release();
                },
                move |exec, result| {
                    assert!(
                        matches!(result, Err(ServerReadError::AdmissionClosed)),
                        "{case:?}: {result:?}"
                    );
                    assert_eq!(exec.db_cell().reader_shares(), 0, "{case:?}");
                },
            );
        }
    }

    #[test]
    fn an_acquired_reader_is_counted_until_its_database_clone_is_gone() {
        for case in PermitWaitCase::ALL {
            let db = seeded_db(&format!("reader-count-{}", case.tag()));
            run_held_read(
                case,
                &db,
                move |exec, latch| match case {
                    PermitWaitCase::Streaming => exec.hook.pre_stream_submission_hold = Some(latch),
                    PermitWaitCase::Dispatch => {
                        exec.hook.pre_dispatch_submission_hold = Some(latch)
                    }
                    PermitWaitCase::Admin => exec.hook.pre_admin_submission_hold = Some(latch),
                },
                move |exec| assert_eq!(exec.db_cell().reader_shares(), 1, "{case:?}"),
                move |exec, result| {
                    assert!(result.is_ok(), "{case:?}: {result:?}");
                    assert!(
                        wait_until(|| exec.db_cell().reader_shares() == 0),
                        "{case:?}: the finished read still counts"
                    );
                },
            );
        }
    }

    #[test]
    fn acquire_refuses_when_either_cell_is_empty() {
        crate::hosted::bounded(|| {
            let db = TemporaryDatabase::create("acquire-empty-cell", |path| Database::create(path));
            let share = claim(&db);
            let database = DatabaseCell::new(db.clone());
            let guard = ActiveServiceGuardCell::new(share);

            let first = database.acquire(&guard).expect("both cells are full");
            let second = database.acquire(&guard).expect("both cells are full");
            assert_eq!(database.reader_shares(), 2);
            drop(first);
            assert_eq!(database.reader_shares(), 1);
            drop(second);
            assert_eq!(database.reader_shares(), 0);

            guard.release();
            assert!(database.acquire(&guard).is_none(), "no guard share");
            assert_eq!(database.reader_shares(), 0);

            let guard = ActiveServiceGuardCell::new(claim(&db));
            database.release();
            assert!(database.acquire(&guard).is_none(), "no database");
            assert_eq!(database.reader_shares(), 0);
            guard.release();
        });
    }

    #[test]
    fn a_reader_is_counted_until_after_its_database_clone_is_dropped() {
        /// Stands in for the database clone and notes the count at the moment it is dropped.
        struct CountAtDrop {
            readers: std::sync::Weak<()>,
            seen: Arc<AtomicUsize>,
        }
        impl Drop for CountAtDrop {
            fn drop(&mut self) {
                self.seen.store(self.readers.strong_count(), SeqCst);
            }
        }

        let readers = Arc::new(());
        let seen = Arc::new(AtomicUsize::new(0));
        drop(ReaderDb {
            db: CountAtDrop {
                readers: Arc::downgrade(&readers),
                seen: Arc::clone(&seen),
            },
            _share: Arc::clone(&readers),
        });

        assert_eq!(seen.load(SeqCst), 2, "the share was released first");
        assert_eq!(Arc::strong_count(&readers), 1);
    }

    // ---- concurrency cap: N > CAP, deterministic latch + RAII peak counter ----------------------

    #[tokio::test]
    async fn spawn_blocking_reads_never_exceed_permit_cap() {
        permit_cap_never_exceeded().await;
    }

    /// The `N > CAP` concurrency proof behind `spawn_blocking_reads_never_exceed_permit_cap`,
    /// shared with the exact `phase5_gate::spawn_blocking_reads_never_exceed_permit_cap`
    /// compatibility wrapper (22a-s1) so both names credit one scenario as proof.
    pub(crate) async fn permit_cap_never_exceeded() {
        const CAP: usize = 3;
        let db = seeded_db("cap");

        let (atx, arx) = std::sync::mpsc::channel::<()>();
        let latch = Arc::new(CapLatch::new(atx));
        let mut exec = executor(&db, CAP, 8);
        exec.hook.latch = Some(Arc::clone(&latch));

        // Launch exactly CAP reads. Each returns its handle after `Columns`, then its drive parks at
        // the latch holding a permit + snapshot.
        let src = "MATCH (p:Person) RETURN p.age";
        let (h1, h2, h3) = tokio::join!(
            exec.execute_read(src.into(), HashMap::new(), CancellationToken::new()),
            exec.execute_read(src.into(), HashMap::new(), CancellationToken::new()),
            exec.execute_read(src.into(), HashMap::new(), CancellationToken::new()),
        );
        let mut handles = vec![
            h1.expect("read 1"),
            h2.expect("read 2"),
            h3.expect("read 3"),
        ];

        // All CAP drives are parked at the latch (safe to block the runtime thread now — no async work
        // is pending; the drives are on the blocking pool).
        for _ in 0..CAP {
            arx.recv().expect("each parked drive signals arrival");
        }
        assert_eq!(
            latch.peak(),
            CAP,
            "peak in-drive concurrency reaches the cap"
        );
        assert_eq!(
            exec.active_reads(),
            CAP,
            "all CAP permits are held while parked"
        );

        // A (CAP+1)th read makes the upper bound NON-vacuous: it must BLOCK on the permit (open no
        // snapshot, run no drive) while the cap is saturated. Poll it to Pending deterministically.
        let mut extra =
            Box::pin(exec.execute_read(src.into(), HashMap::new(), CancellationToken::new()));
        assert!(
            poll_once(&mut extra).is_pending(),
            "a read beyond the cap must wait on the permit"
        );
        assert_eq!(
            exec.active_reads(),
            CAP,
            "the waiting read holds no permit; still exactly CAP execute"
        );
        assert_eq!(latch.peak(), CAP, "the waiter never pushed peak beyond CAP");

        // Open the gate; the CAP parked drives finish and free their permits. Drain them.
        latch.open();
        for handle in &mut handles {
            assert_eq!(drain(handle).await, 3);
        }

        // Now the (CAP+1)th proceeds on a freed permit (its drive sees the gate already open).
        let mut extra_handle = extra.await.expect("the extra read proceeds after release");
        assert_eq!(drain(&mut extra_handle).await, 3);
        assert_eq!(
            latch.peak(),
            CAP,
            "peak stayed exactly CAP — the extra ran only after a permit freed"
        );
        assert_eq!(
            exec.active_reads(),
            0,
            "every permit returns after completion"
        );
    }

    // ---- concurrent admitted readers stay independent across a commit ---------------------------

    #[tokio::test]
    async fn concurrent_admitted_readers_stay_independent_and_stable_across_a_commit() {
        const READERS: usize = 3;
        const WAIT: Duration = Duration::from_secs(10);
        let db = seeded_db("concurrent-readers");
        let governor = db.governor().clone();
        let mut exec = executor(&db, READERS, 8);
        let src = "MATCH (p:Person) RETURN p.age";

        let registry_baseline = db.storage().open_read_txn_count();
        let query_baseline = governor.in_use_by(MemoryOwner::Query);
        let output_baseline = governor.in_use_by(MemoryOwner::OutputChannel);
        let inflight_baseline = exec.gate.inflight_available();
        let permits_baseline = exec.sem.available_permits();
        let seq_before = db.storage().commit_seq().expect("commit sequence");
        let restored = |exec: &ServerReadExecutor| {
            wait_until(|| {
                db.storage().open_read_txn_count() == registry_baseline
                    && exec.active_reads() == 0
                    && exec.sem.available_permits() == permits_baseline
                    && exec.gate.inflight_available() == inflight_baseline
                    && governor.in_use_by(MemoryOwner::Query) == query_baseline
                    && governor.in_use_by(MemoryOwner::OutputChannel) == output_baseline
            })
        };

        // The values every reader opened before the write must keep seeing.
        let mut first = bounded(
            "baseline submission",
            exec.execute_read(src.into(), HashMap::new(), CancellationToken::new()),
        )
        .await
        .expect("baseline read");
        let before_commit = bounded("baseline drain", collect_ages(&mut first)).await;
        assert_eq!(before_commit, vec![36, 41, 45]);
        drop(first);
        assert!(restored(&exec), "the baseline read returns every resource");

        // Park the readers one at a time, each behind its own gate, so a commit lands while all of
        // them hold a snapshot that has not read a row yet.
        let mut gates = Vec::new();
        let mut handles = Vec::new();
        for opened in 1..=READERS {
            let (arrived_tx, arrived_rx) = std::sync::mpsc::channel::<()>();
            let latch = Arc::new(CapLatch::new(arrived_tx));
            gates.push(OpenLatchOnDrop(Arc::clone(&latch)));
            exec.hook.latch = Some(latch);
            handles.push(
                bounded(
                    "reader submission",
                    exec.execute_read(src.into(), HashMap::new(), CancellationToken::new()),
                )
                .await
                .expect("admitted read"),
            );
            arrived_rx
                .recv_timeout(WAIT)
                .expect("the drive parks holding its snapshot");
            assert_eq!(
                db.storage().open_read_txn_count(),
                registry_baseline + opened as u64,
                "each admitted reader is its own registration"
            );
            assert_eq!(exec.active_reads(), opened);
        }

        // One commit that changes an existing value and adds a node, while every reader is held.
        let changed = (0..16)
            .map(grax_core::NodeId)
            .find(|id| matches!(db.storage().node(*id), Ok(Some(_))))
            .expect("a seeded node");
        let old_age = db
            .storage()
            .node(changed)
            .unwrap()
            .unwrap()
            .props
            .values()
            .find_map(|value| match value {
                Value::Int(age) => Some(*age),
                _ => None,
            })
            .expect("the seeded node has an integer age");
        // The writer runs on a blocking worker and is awaited with a bound: if a regression made it
        // wait for the parked readers, the test fails here instead of deadlocking.
        let writer_db = (*db).clone();
        let seq_after = bounded(
            "commit while readers are parked",
            tokio::task::spawn_blocking(move || {
                let w = writer_db.storage().begin_write().expect("begin write");
                let person = w.intern_label("Person").unwrap();
                let age = w.intern_propkey("age").unwrap();
                w.set_node_prop(changed, age, Value::Int(100)).unwrap();
                let mut props = PropMap::new();
                props.insert(age, Value::Int(99));
                w.create_node(vec![person], props).unwrap();
                w.commit().expect("commit")
            }),
        )
        .await
        .expect("writer task");
        assert!(seq_after > seq_before, "the commit advances the sequence");
        assert_eq!(
            db.storage().open_read_txn_count(),
            registry_baseline + READERS as u64,
            "a commit leaves every reader's registration alone"
        );
        assert_eq!(exec.active_reads(), READERS);

        // Release the readers out of creation order, one at a time. Each sees exactly what existed
        // when it opened, and exactly one registration goes with it.
        let mut released = [false; READERS];
        for index in [1, 2, 0] {
            gates[index].0.open();
            assert_eq!(
                bounded("drain", collect_ages(&mut handles[index])).await,
                before_commit,
                "reader {index} must not see the commit"
            );
            released[index] = true;
            let remaining = released.iter().filter(|done| !**done).count();
            assert!(
                wait_until(
                    || db.storage().open_read_txn_count() == registry_baseline + remaining as u64
                ),
                "reader {index} releases exactly its own registration"
            );
            assert!(wait_until(|| exec.active_reads() == remaining));
            // No other reader moved: every unreleased gate is still closed with its drive parked
            // behind it, so the counts above are exact and not an intermediate of coupled releases.
            for (other, gate) in gates.iter().enumerate() {
                let latch = &gate.0;
                let parked = latch.active.load(SeqCst) == 1;
                let closed = !*latch.gate_open.lock().unwrap();
                if released[other] {
                    assert!(!parked, "released reader {other} is past its gate");
                } else {
                    assert!(
                        parked && closed,
                        "reader {other} stays parked behind a closed gate"
                    );
                }
            }
            assert_eq!(
                db.storage().open_read_txn_count(),
                registry_baseline + remaining as u64
            );
            assert_eq!(exec.active_reads(), remaining);
        }
        drop(handles);
        assert!(restored(&exec), "every reader returns every resource");
        assert_eq!(db.storage().commit_seq().unwrap(), seq_after);

        // A reader opened after the commit sees it.
        exec.hook.latch = None;
        let mut later = bounded(
            "later submission",
            exec.execute_read(src.into(), HashMap::new(), CancellationToken::new()),
        )
        .await
        .expect("read after the commit");
        let mut expected: Vec<i64> = before_commit
            .iter()
            .copied()
            .filter(|age| *age != old_age)
            .chain([100, 99])
            .collect();
        expected.sort_unstable();
        assert_eq!(
            bounded("later drain", collect_ages(&mut later)).await,
            expected
        );
        drop(later);
        assert!(restored(&exec));
    }

    // ---- a storage error after a complete batch releases in the locked order ---------------------

    /// A store holding `valid_nodes` `Person` nodes (`age` = index) followed, in key order, by one
    /// malformed node key, opened with a quiesced scheduler. An unlabeled scan yields every valid
    /// node and then a typed decode error; a label scan never reads the malformed key.
    fn malformed_store_db(tag: &str, valid_nodes: i64) -> TemporaryDatabase {
        let db = TemporaryDatabase::create(tag, |path| {
            let storage = grax_storage::Database::create(path)?;
            {
                let w = storage.begin_write()?;
                let person = w.intern_label("Person")?;
                let age = w.intern_propkey("age")?;
                for value in 0..valid_nodes {
                    let mut props = PropMap::new();
                    props.insert(age, Value::Int(value));
                    w.create_node(vec![person], props)?;
                }
                w.commit()?;
            }
            drop(storage);
            grax_storage::Database::plant_malformed_node_key_for_test(path)?;
            Database::open_with_scheduler_config(path, quiesced_scheduler_config())
        });
        wait_for_scheduler_idle(&db);
        db
    }

    /// Everything one read must give back, captured before it starts and compared without polling.
    struct ResourceBaseline {
        registry: u64,
        query: usize,
        output: usize,
        inflight: usize,
        queue: usize,
        permits: usize,
        readers: usize,
        guard: Option<usize>,
    }

    impl ResourceBaseline {
        fn capture(db: &Database, exec: &ServerReadExecutor, lifecycle: &Lifecycle) -> Self {
            let governor = db.governor();
            Self {
                registry: db.storage().open_read_txn_count(),
                query: governor.in_use_by(MemoryOwner::Query),
                output: governor.in_use_by(MemoryOwner::OutputChannel),
                inflight: exec.gate.inflight_available(),
                queue: exec.read_queue_depth(),
                permits: exec.sem.available_permits(),
                readers: lifecycle.registered_work_count(WorkClass::Reader),
                guard: exec.guard.strong_count(),
            }
        }

        /// Resources a finished producer returns whether or not its handle is still alive.
        fn assert_producer_released(&self, db: &Database, exec: &ServerReadExecutor) {
            assert_eq!(
                db.storage().open_read_txn_count(),
                self.registry,
                "registry"
            );
            assert_eq!(exec.active_reads(), 0, "active reads");
            assert_eq!(exec.sem.available_permits(), self.permits, "permits");
            assert_eq!(
                exec.gate.inflight_available(),
                self.inflight,
                "in-flight slots"
            );
            assert_eq!(exec.read_queue_depth(), self.queue, "queue");
            assert_eq!(exec.guard.strong_count(), self.guard, "serving claim");
        }

        /// After an error terminal was consumed and the producer finished, the live handle holds
        /// only its work registration: every charge is already back.
        fn assert_while_handle_live(
            &self,
            db: &Database,
            exec: &ServerReadExecutor,
            lifecycle: &Lifecycle,
        ) {
            self.assert_producer_released(db, exec);
            let governor = db.governor();
            assert_eq!(governor.in_use_by(MemoryOwner::Query), self.query);
            assert_eq!(governor.in_use_by(MemoryOwner::OutputChannel), self.output);
            assert_eq!(
                lifecycle.registered_work_count(WorkClass::Reader),
                self.readers + 1,
                "the live handle keeps its registration"
            );
        }

        fn assert_restored(&self, db: &Database, exec: &ServerReadExecutor, lifecycle: &Lifecycle) {
            self.assert_producer_released(db, exec);
            let governor = db.governor();
            assert_eq!(
                governor.in_use_by(MemoryOwner::Query),
                self.query,
                "query charge"
            );
            assert_eq!(
                governor.in_use_by(MemoryOwner::OutputChannel),
                self.output,
                "output charge"
            );
            assert_eq!(
                lifecycle.registered_work_count(WorkClass::Reader),
                self.readers,
                "registration"
            );
        }
    }

    /// The locked streaming release order.
    fn streaming_release_order() -> Vec<StreamingProducerDropStep> {
        vec![
            StreamingProducerDropStep::DriveLocalsDropped,
            StreamingProducerDropStep::RowSenderDropped,
            StreamingProducerDropStep::SenderSlotShareDropped,
            StreamingProducerDropStep::SnapshotDropped,
            StreamingProducerDropStep::BackendCloneDropped,
            StreamingProducerDropStep::ExecutionPermitDropped,
            StreamingProducerDropStep::TerminalPublished,
            StreamingProducerDropStep::ServingClaimDropped,
            StreamingProducerDropStep::ProducerRegistrationDropped,
        ]
    }

    /// Every step recorded so far. Called after the completion signal, which follows the last step,
    /// so a duplicate or extra step would already be queued.
    fn drain_release_steps(
        steps: &std::sync::mpsc::Receiver<StreamingProducerDropStep>,
    ) -> Vec<StreamingProducerDropStep> {
        steps.try_iter().collect()
    }

    /// A bounded label scan on `exec`, which never reads the malformed node key.
    async fn recovers_with_a_label_scan(exec: &ServerReadExecutor) {
        let mut handle = bounded(
            "recovery submission",
            exec.execute_read(
                "MATCH (p:Person) RETURN p.age LIMIT 3".into(),
                HashMap::new(),
                CancellationToken::new(),
            ),
        )
        .await
        .expect("the executor serves a later read");
        assert_eq!(
            bounded("recovery drain", collect_ages(&mut handle)).await,
            vec![0, 1, 2]
        );
    }

    #[tokio::test]
    async fn a_storage_error_after_a_complete_batch_releases_in_order_and_leaves_the_executor_usable(
    ) {
        const VALID_NODES: i64 = 1_025;
        const FIRST_BATCH: i64 = 1_024;
        const BUDGET: usize = 4096;
        const CHAN: usize = 2;
        const WAIT: Duration = Duration::from_secs(10);

        let db = malformed_store_db("streaming-storage-error", VALID_NODES);
        let lifecycle = Lifecycle::new();
        let (steps_tx, steps_rx) = std::sync::mpsc::channel::<StreamingProducerDropStep>();
        let (completed_tx, completed_rx) = std::sync::mpsc::channel::<()>();
        let mut exec = ServerReadExecutor::new(db.clone(), &cfg(1, 4, CHAN, BUDGET), claim(&db));
        exec.hook.streaming_producer_drop_steps = Some(steps_tx);
        exec.hook.completed = Some(completed_tx);
        let baseline = ResourceBaseline::capture(&db, &exec, &lifecycle);
        assert_eq!(baseline.registry, 0);
        assert!(baseline.guard.is_some());

        let (registration, handoff) = lifecycle
            .register_work_with_handoff(WorkKind::StreamingRead, CancellationToken::new())
            .expect("register the streaming read");
        let cancel = registration.cancellation().clone();
        let mut handle = bounded(
            "submission",
            exec.execute_read_registered(
                "MATCH (p) RETURN p.age".into(),
                HashMap::new(),
                cancel,
                registration,
                handoff,
            ),
        )
        .await
        .expect("columns arrive");

        // One complete batch with its values, then the typed storage error.
        let batch = bounded("first batch", handle.next_batch())
            .await
            .expect("the complete batch precedes the error")
            .expect("a batch, not the end");
        let ages: Vec<i64> = batch
            .rows()
            .iter()
            .map(|row| match row.as_slice() {
                [grax_core::ResultCell::Value(Value::Int(age))] => *age,
                other => panic!("unexpected row: {other:?}"),
            })
            .collect();
        assert_eq!(ages, (0..FIRST_BATCH).collect::<Vec<_>>());
        drop(batch);
        let error = match bounded("terminal", handle.next_batch()).await {
            Err(error) => error,
            Ok(other) => panic!("expected the storage error, got {:?}", other.map(|_| ())),
        };
        match &error {
            ServerReadError::Query(grax::Error::Exec(grax_query::ExecError::Traverse(source))) => {
                let storage = std::error::Error::source(source)
                    .and_then(|cause| cause.downcast_ref::<StorageError>());
                assert!(
                    matches!(storage, Some(StorageError::Codec(_))),
                    "expected a storage decode error, got {source}"
                );
            }
            other => panic!("expected the nested storage error, got {other}"),
        }
        assert_eq!(error.code(), ErrorCode::CodecError);

        // The producer finished: completion follows its last release step, so every step is queued.
        completed_rx
            .recv_timeout(WAIT)
            .expect("completion follows the producer registration drop");
        assert_eq!(drain_release_steps(&steps_rx), streaming_release_order());

        // With the handle still alive: the producer's resources are back, the handle's are not.
        baseline.assert_while_handle_live(&db, &exec, &lifecycle);
        drop(handle);
        baseline.assert_restored(&db, &exec, &lifecycle);

        // The same database and executor still serve a read.
        recovers_with_a_label_scan(&exec).await;
        completed_rx
            .recv_timeout(WAIT)
            .expect("the later read's producer completes");
        baseline.assert_restored(&db, &exec, &lifecycle);
    }

    // ---- the dispatch owner: storage error, abandonment with a live snapshot, snapshot cap -------

    /// The locked dispatch release order.
    fn dispatch_release_order() -> Vec<DispatchReadDropStep> {
        vec![
            DispatchReadDropStep::DispatchLocalsDropped,
            DispatchReadDropStep::AdmissionDropped,
            DispatchReadDropStep::BackendCloneDropped,
            DispatchReadDropStep::ExecutionPermitDropped,
            DispatchReadDropStep::TerminalPublished,
            DispatchReadDropStep::ServingClaimDropped,
            DispatchReadDropStep::RegistrationDropped,
        ]
    }

    /// Every dispatch step recorded so far; called after the completion signal, which follows the
    /// last step, so a duplicate or extra step would already be queued.
    fn drain_dispatch_steps(
        steps: &std::sync::mpsc::Receiver<DispatchReadDropStep>,
    ) -> Vec<DispatchReadDropStep> {
        steps.try_iter().collect()
    }

    /// One registered read-class dispatch on `exec`, bounded.
    async fn dispatch_registered(
        exec: &ServerReadExecutor,
        lifecycle: &Lifecycle,
        src: &str,
    ) -> Result<ResolvedStatementOutcome, ServerReadError> {
        let (registration, handoff) = lifecycle
            .register_work_with_handoff(WorkKind::ReadDispatch, CancellationToken::new())
            .expect("register the dispatch");
        let parsed = parse_statement(src).expect("parse the dispatch statement");
        bounded(
            "dispatch",
            exec.execute_dispatch_read_parsed_registered(
                src.into(),
                parsed,
                HashMap::new(),
                None,
                None,
                registration,
                handoff,
            ),
        )
        .await
    }

    /// The scan nodes of a plan document, as `(rows, work)` of each node that carries a profile.
    fn profiled_nodes(nodes: &[grax_core::PublicPlanNode]) -> Vec<(String, u64, u64)> {
        let mut found = Vec::new();
        for node in nodes {
            if let Some(profile) = &node.profile {
                found.push((node.name.clone(), profile.rows, profile.work));
            }
            found.extend(profiled_nodes(&node.children));
        }
        found
    }

    /// The profiled scan node of a plan: its `(rows, work)`.
    fn scan_profile(plan: &grax_core::PublicPlanDocument) -> (u64, u64) {
        let nodes = profiled_nodes(&plan.segments);
        let scan = nodes
            .iter()
            .find(|(name, ..)| name.contains("Scan"))
            .unwrap_or_else(|| panic!("a profiled scan node, got {nodes:?}"));
        (scan.1, scan.2)
    }

    /// A failed `PROFILE` over the planted store: the codec code, and a partial plan whose scan
    /// finished every valid node before the failure.
    fn assert_codec_failure_with_scan_work(failure: &grax_core::StatementFailure, valid: u64) {
        assert_eq!(failure.code, ErrorCode::CodecError);
        let plan = failure
            .partial_plan
            .as_ref()
            .expect("the partial plan survives the failure");
        let (rows, work) = scan_profile(plan);
        assert_eq!(rows, valid, "every valid node was scanned");
        assert!(work > 0, "the scan did work");
    }

    #[tokio::test]
    async fn a_storage_error_in_a_profile_dispatch_keeps_the_partial_plan_and_releases_in_order() {
        const VALID_NODES: i64 = 1_025;
        const WAIT: Duration = Duration::from_secs(10);

        let db = malformed_store_db("dispatch-storage-error", VALID_NODES);
        let lifecycle = Lifecycle::new();
        let (steps_tx, steps_rx) = std::sync::mpsc::channel::<DispatchReadDropStep>();
        let (completed_tx, completed_rx) = std::sync::mpsc::channel::<()>();
        let mut exec = ServerReadExecutor::new(db.clone(), &cfg(1, 4, 2, 4096), claim(&db));
        exec.hook.dispatch_read_drop_steps = Some(steps_tx);
        exec.hook.dispatch_completed = Some(completed_tx);
        let baseline = ResourceBaseline::capture(&db, &exec, &lifecycle);

        let failure =
            match dispatch_registered(&exec, &lifecycle, "PROFILE MATCH (p) RETURN p.age").await {
                Err(ServerReadError::Statement(failure)) => failure,
                Err(other) => panic!("expected a statement failure, got {other:?}"),
                Ok(_) => panic!("the scan must fail on the planted key"),
            };
        assert_codec_failure_with_scan_work(&failure, VALID_NODES as u64);

        completed_rx
            .recv_timeout(WAIT)
            .expect("completion follows the registration drop");
        assert_eq!(drain_dispatch_steps(&steps_rx), dispatch_release_order());
        baseline.assert_restored(&db, &exec, &lifecycle);

        // The same executor and database still serve a dispatch: a label scan never reads the key.
        match dispatch_registered(
            &exec,
            &lifecycle,
            "PROFILE MATCH (p:Person) RETURN p.age LIMIT 3",
        )
        .await
        {
            Ok(resolved) => {
                let grax_core::StatementOutcome::Plan { plan } = resolved.outcome else {
                    panic!("a PROFILE yields a plan");
                };
                let (rows, work) = scan_profile(&plan);
                assert_eq!(rows, 3, "the label scan stopped at its limit");
                assert!(work > 0, "the label scan completed real work");
            }
            Err(other) => panic!("the executor must serve a later dispatch: {other:?}"),
        }
        completed_rx
            .recv_timeout(WAIT)
            .expect("the later dispatch completes");
        assert_eq!(drain_dispatch_steps(&steps_rx), dispatch_release_order());
        baseline.assert_restored(&db, &exec, &lifecycle);
    }

    #[tokio::test]
    async fn a_profile_storage_error_through_the_public_service_keeps_the_partial_plan() {
        use crate::service::{ExecutionService, QueryMode, QueryOutcome, ServerQueryError};
        const VALID_NODES: u64 = 1_025;

        let db = malformed_store_db("service-storage-error", VALID_NODES as i64);
        let service = ExecutionService::start(db.clone(), crate::ServerConfig::default())
            .expect("start the service over the planted store");
        let run = |src: &'static str| {
            let service = Arc::clone(&service);
            async move {
                bounded(
                    "public query",
                    service.execute_query(
                        QueryMode::Auto,
                        src.into(),
                        HashMap::new(),
                        None,
                        &mut None,
                    ),
                )
                .await
            }
        };

        match run("PROFILE MATCH (p) RETURN p.age").await {
            Err(ServerQueryError::Read(ServerReadError::Statement(failure))) => {
                assert_codec_failure_with_scan_work(&failure, VALID_NODES);
            }
            Err(other) => panic!("expected a read statement failure, got {other:?}"),
            Ok(_) => panic!("the scan must fail on the planted key"),
        }
        assert_eq!(db.storage().open_read_txn_count(), 0, "no read slot leaked");

        match run("PROFILE MATCH (p:Person) RETURN p.age LIMIT 3").await {
            Ok(QueryOutcome::Write(grax_core::StatementOutcome::Plan { plan })) => {
                let (rows, work) = scan_profile(&plan);
                assert_eq!(rows, 3);
                assert!(work > 0);
            }
            Ok(_) => panic!("a PROFILE yields a plan"),
            Err(other) => panic!("the service must serve a later query: {other:?}"),
        }
        assert_eq!(db.storage().open_read_txn_count(), 0);
    }

    #[derive(Clone, Copy, Debug)]
    enum Abandon {
        DropCaller,
        CancelQuery,
    }

    /// A registered dispatch parked at the post-preparation hold (its dispatched value owns a counted
    /// snapshot), whose caller is then released by `how`; the blocking task must keep its snapshot,
    /// admission and permit until it ends, run the statement to success, and discard the result.
    async fn abandoned_dispatch(how: Abandon, alias: &str) {
        const BUDGET: usize = 4096;
        const INFLIGHT: usize = 4;
        const WAIT: Duration = Duration::from_secs(10);

        let session = crate::querylog_capture::begin_session();
        let db = seeded_db(&format!("dispatch-abandon-{how:?}"));
        let lifecycle = Lifecycle::new();
        let (arrived_tx, arrived_rx) = std::sync::mpsc::channel::<()>();
        let latch = Arc::new(CapLatch::new(arrived_tx));
        let _open = OpenLatchOnDrop(Arc::clone(&latch));
        let (steps_tx, steps_rx) = std::sync::mpsc::channel::<DispatchReadDropStep>();
        let (completed_tx, completed_rx) = std::sync::mpsc::channel::<()>();
        let mut exec =
            ServerReadExecutor::new(db.clone(), &cfg(1, INFLIGHT, 2, BUDGET), claim(&db));
        exec.hook.dispatch_after_prepare_hold = Some(Arc::clone(&latch));
        exec.hook.dispatch_read_drop_steps = Some(steps_tx);
        exec.hook.dispatch_completed = Some(completed_tx);
        let baseline = ResourceBaseline::capture(&db, &exec, &lifecycle);
        let alias_events = || {
            session
                .events()
                .into_iter()
                .filter(|event| {
                    event
                        .get("normalized_statement")
                        .is_some_and(|text| text.contains(alias))
                })
                .collect::<Vec<_>>()
        };

        let token = CancellationToken::new();
        let registry = crate::query_registry::QueryRegistry::for_test(8, 8);
        let query = registry
            .register_generated(
                crate::query_registry::QueryOwner::LOOPBACK_ANONYMOUS,
                token.clone(),
            )
            .expect("register the query");
        let (registration, handoff) = lifecycle
            .register_work_with_handoff(WorkKind::ReadDispatch, token.clone())
            .expect("register the dispatch");
        let registration = registration.with_query(query.clone());
        let src = format!("PROFILE MATCH (p:Person) RETURN p.age AS {alias}");
        let parsed = parse_statement(&src).expect("parse");
        let mut call = Box::pin(exec.execute_dispatch_read_parsed_registered(
            src.clone(),
            parsed,
            HashMap::new(),
            None,
            None,
            registration,
            handoff,
        ));
        assert!(
            poll_once(&mut call).is_pending(),
            "the caller awaits the blocking task"
        );
        arrived_rx
            .recv_timeout(WAIT)
            .expect("the dispatch parks holding its prepared snapshot");

        // Parked: the snapshot, permit, admission and registration are all live; nothing has run.
        let held_output = std::cell::Cell::new(None::<usize>);
        let parked = |db: &Database, exec: &ServerReadExecutor| {
            assert_eq!(
                db.storage().open_read_txn_count(),
                baseline.registry + 1,
                "snapshot"
            );
            assert_eq!(exec.active_reads(), 1, "active reads");
            assert_eq!(exec.sem.available_permits(), baseline.permits - 1, "permit");
            assert_eq!(
                exec.gate.inflight_available(),
                baseline.inflight - 1,
                "in-flight slot"
            );
            assert_eq!(
                db.governor().in_use_by(MemoryOwner::Query),
                baseline.query + BUDGET
            );
            assert_eq!(
                lifecycle.registered_work_count(WorkClass::Reader),
                baseline.readers + 1,
                "registration"
            );
            let output = db.governor().in_use_by(MemoryOwner::OutputChannel);
            assert!(
                output > baseline.output,
                "the channel-slot reservation is held"
            );
            // The same reservation before and after the winning cause.
            assert_eq!(held_output.replace(Some(output)).unwrap_or(output), output);
            assert_eq!(
                exec.guard.strong_count(),
                baseline.guard.map(|count| count + 1),
                "the task's serving-claim share"
            );
            assert_eq!(latch.active.load(SeqCst), 1, "the task is parked");
            assert!(
                !*latch.gate_open.lock().unwrap(),
                "the latch is still closed"
            );
            assert_eq!(registry.counts(), (1, 0), "one active query entry");
            assert!(steps_rx.try_recv().is_err(), "no release step while parked");
            assert!(completed_rx.try_recv().is_err(), "the task has not ended");
        };
        parked(&db, &exec);
        assert_eq!(query.terminal_outcome(), None);
        assert!(alias_events().is_empty(), "the statement has not run");

        // The claim is established first and on its own.
        match how {
            Abandon::DropCaller => {
                drop(call);
                assert_eq!(
                    query.terminal_outcome(),
                    Some(QueryTerminalOutcome::Reason(WireTerminalReason::Disconnect))
                );
            }
            Abandon::CancelQuery => {
                assert_eq!(
                    registry.cancel(
                        &query.handle(),
                        crate::query_registry::QueryOwner::LOOPBACK_ANONYMOUS
                    ),
                    Ok(crate::query_registry::CancelQueryResult::Requested)
                );
                match bounded("cancelled caller", &mut call).await {
                    Err(ServerReadError::Cancelled) => {}
                    Err(other) => panic!("expected Cancelled, got {other:?}"),
                    Ok(_) => panic!("a cancelled caller must not receive a result"),
                }
                assert_eq!(
                    query.terminal_outcome(),
                    Some(QueryTerminalOutcome::Reason(WireTerminalReason::Cancelled))
                );
                drop(call);
            }
        }
        assert!(
            token.is_cancelled(),
            "the claim cancels the registered token"
        );
        // ...and the blocking task still owns everything: the claim released nothing.
        parked(&db, &exec);
        assert!(alias_events().is_empty(), "the statement still has not run");

        latch.open();
        completed_rx
            .recv_timeout(WAIT)
            .expect("the released task runs to its end");
        assert_eq!(drain_dispatch_steps(&steps_rx), dispatch_release_order());
        let events = alias_events();
        assert_eq!(events.len(), 1, "exactly one logged execution: {events:?}");
        assert_eq!(
            events[0].get("status").map(String::as_str),
            Some("ok"),
            "the task executed the statement to success: {events:?}"
        );
        assert_eq!(
            events[0].get("row_count").map(String::as_str),
            Some("3"),
            "the PROFILE result's three rows were produced: {events:?}"
        );
        assert_eq!(registry.counts(), (0, 1), "one retained terminal entry");
        assert_eq!(
            query.terminal_outcome(),
            Some(QueryTerminalOutcome::Reason(match how {
                Abandon::DropCaller => WireTerminalReason::Disconnect,
                Abandon::CancelQuery => WireTerminalReason::Cancelled,
            })),
            "the undeliverable result's clean claim lost to the cause"
        );
        baseline.assert_restored(&db, &exec, &lifecycle);

        match dispatch_registered(&exec, &lifecycle, "EXPLAIN MATCH (p:Person) RETURN p.age").await
        {
            Ok(resolved) => assert!(matches!(
                resolved.outcome,
                grax_core::StatementOutcome::Plan { .. }
            )),
            Err(other) => panic!("the executor must serve a later dispatch: {other:?}"),
        }
        completed_rx
            .recv_timeout(WAIT)
            .expect("the follow-up completes");
        assert_eq!(drain_dispatch_steps(&steps_rx), dispatch_release_order());
        baseline.assert_restored(&db, &exec, &lifecycle);
    }

    #[tokio::test]
    async fn a_dropped_dispatch_caller_keeps_its_snapshot_until_the_task_ends_and_the_result_is_discarded(
    ) {
        abandoned_dispatch(Abandon::DropCaller, "dropped_caller_probe").await;
    }

    #[tokio::test]
    async fn a_cancelled_dispatch_caller_keeps_its_snapshot_until_the_task_ends_and_the_result_is_discarded(
    ) {
        abandoned_dispatch(Abandon::CancelQuery, "cancelled_caller_probe").await;
    }

    // ---- the admin owner: storage error after the snapshot, abandonment with a live snapshot ------

    /// The locked admin release order.
    fn admin_release_order() -> Vec<AdminReadDropStep> {
        vec![
            AdminReadDropStep::AdminProjectionLocalsDropped,
            AdminReadDropStep::ReservationDropped,
            AdminReadDropStep::SnapshotDropped,
            AdminReadDropStep::BackendCloneDropped,
            AdminReadDropStep::ExecutionPermitDropped,
            AdminReadDropStep::TerminalPublished,
            AdminReadDropStep::ServingClaimDropped,
            AdminReadDropStep::TaskRegistrationDropped,
        ]
    }

    /// Every admin step recorded so far; called after the completion signal, which follows the last
    /// step, so a duplicate or extra step would already be queued.
    fn drain_admin_steps(
        steps: &std::sync::mpsc::Receiver<AdminReadDropStep>,
    ) -> Vec<AdminReadDropStep> {
        steps.try_iter().collect()
    }

    /// A registered admin work item with its handoff.
    fn admin_registration(
        lifecycle: &Lifecycle,
        token: CancellationToken,
    ) -> (
        crate::lifecycle::WorkRegistration,
        crate::lifecycle::WorkHandoff,
    ) {
        lifecycle
            .register_work_with_handoff(WorkKind::AdminProjection, token)
            .expect("register the admin work")
    }

    #[tokio::test]
    async fn an_admin_projection_scanning_a_malformed_store_reports_the_storage_error_and_releases_in_order(
    ) {
        use grax_storage::TraversalScanProduct;
        const VALID_NODES: i64 = 1_025;
        const WAIT: Duration = Duration::from_secs(10);

        let db = malformed_store_db("admin-storage-error", VALID_NODES);
        let lifecycle = Lifecycle::new();
        let (steps_tx, steps_rx) = std::sync::mpsc::channel::<AdminReadDropStep>();
        let (completed_tx, completed_rx) = std::sync::mpsc::channel::<()>();
        let invocations = Arc::new(AtomicUsize::new(0));
        let mut exec = executor_cfg(&db, 1, 4, 2, 4096);
        exec.hook.admin_read_drop_steps = Some(steps_tx);
        exec.hook.admin_completed = Some(completed_tx);
        exec.hook.admin_projection_invocations = Some(Arc::clone(&invocations));
        let baseline = ResourceBaseline::capture(&db, &exec, &lifecycle);

        let scanned = Arc::new(AtomicUsize::new(0));
        let seen = Arc::clone(&scanned);
        let (registration, handoff) = admin_registration(&lifecycle, CancellationToken::new());
        let result = bounded(
            "admin read",
            exec.execute_admin_read_registered(
                move |view, _reservation| {
                    for id in view.all_nodes_cursor(None)? {
                        id?;
                        seen.fetch_add(1, SeqCst);
                    }
                    Ok(())
                },
                registration,
                handoff,
            ),
        )
        .await;
        match result {
            Err(error @ ServerReadError::Storage(StorageError::Codec(_))) => {
                assert_eq!(error.code(), ErrorCode::CodecError);
            }
            Err(other) => panic!("expected the codec storage error, got {other:?}"),
            Ok(_) => panic!("the scan must fail on the planted key"),
        }
        assert_eq!(
            scanned.load(SeqCst),
            VALID_NODES as usize,
            "every valid node first"
        );
        assert_eq!(
            invocations.load(SeqCst),
            1,
            "the projection ran once, after the snapshot"
        );

        completed_rx
            .recv_timeout(WAIT)
            .expect("completion follows the registration drop");
        assert_eq!(drain_admin_steps(&steps_rx), admin_release_order());
        baseline.assert_restored(&db, &exec, &lifecycle);

        // A clean follow-up on the same executor: its result keeps only the Query charge and the
        // registration until it is dropped.
        let (registration, handoff) = admin_registration(&lifecycle, CancellationToken::new());
        let read = bounded(
            "admin follow-up",
            exec.execute_admin_read_registered(
                |view, _reservation| view.node_count(),
                registration,
                handoff,
            ),
        )
        .await
        .expect("the executor serves a later admin read");
        assert_eq!(*read.value(), VALID_NODES as u64);
        completed_rx
            .recv_timeout(WAIT)
            .expect("the follow-up completes");
        assert_eq!(drain_admin_steps(&steps_rx), admin_release_order());
        // While the result lives: the producer's resources are back, only the Query charge (the
        // admission budget) and the registration travel with it.
        baseline.assert_producer_released(&db, &exec);
        assert_eq!(
            db.governor().in_use_by(MemoryOwner::Query),
            baseline.query + 4096,
            "the travelling Query charge"
        );
        assert_eq!(
            db.governor().in_use_by(MemoryOwner::OutputChannel),
            baseline.output
        );
        assert_eq!(
            lifecycle.registered_work_count(WorkClass::Reader),
            baseline.readers + 1,
            "the live result keeps its registration"
        );
        drop(read);
        baseline.assert_restored(&db, &exec, &lifecycle);
    }

    /// Records, exactly once when dropped, how many snapshot slots and permits were free at that
    /// moment, so the test can prove disposal came after reclamation.
    struct DisposalProbe {
        drops: Arc<AtomicUsize>,
        trace: Arc<Mutex<Vec<(u64, usize)>>>,
        storage: grax_storage::Database,
        permits: Arc<tokio::sync::Semaphore>,
    }

    impl Drop for DisposalProbe {
        fn drop(&mut self) {
            self.trace.lock().unwrap().push((
                self.storage.open_read_txn_count(),
                self.permits.available_permits(),
            ));
            self.drops.fetch_add(1, SeqCst);
        }
    }

    /// A registered admin projection parked after it produced its value (the snapshot and the grown
    /// reservation are live); its caller leaves, and the blocking task must still run to its end,
    /// keep everything until then, and dispose of the undeliverable result exactly once.
    async fn abandoned_admin(cancel_first: bool) {
        const BUDGET: usize = 4096;
        const GROW: usize = 1000;
        const WAIT: Duration = Duration::from_secs(10);

        let db = seeded_db(&format!("admin-abandon-{cancel_first}"));
        let lifecycle = Lifecycle::new();
        let (arrived_tx, arrived_rx) = std::sync::mpsc::channel::<()>();
        let latch = Arc::new(CapLatch::new(arrived_tx));
        let _open = OpenLatchOnDrop(Arc::clone(&latch));
        let (steps_tx, steps_rx) = std::sync::mpsc::channel::<AdminReadDropStep>();
        let (completed_tx, completed_rx) = std::sync::mpsc::channel::<()>();
        let invocations = Arc::new(AtomicUsize::new(0));
        let mut exec = executor_cfg(&db, 1, 4, 2, BUDGET);
        exec.hook.admin_after_projection_hold = Some(Arc::clone(&latch));
        exec.hook.admin_read_drop_steps = Some(steps_tx);
        exec.hook.admin_completed = Some(completed_tx);
        exec.hook.admin_projection_invocations = Some(Arc::clone(&invocations));
        let baseline = ResourceBaseline::capture(&db, &exec, &lifecycle);

        let drops = Arc::new(AtomicUsize::new(0));
        let trace = Arc::new(Mutex::new(Vec::new()));
        let probe_parts = (
            Arc::clone(&drops),
            Arc::clone(&trace),
            db.storage().clone(),
            Arc::clone(&exec.sem),
        );
        let token = CancellationToken::new();
        let (registration, handoff) = admin_registration(&lifecycle, token.clone());
        let mut call = Box::pin(exec.execute_admin_read_registered(
            move |_view, reservation| {
                reservation.try_grow(GROW).expect("grow within budget");
                let (drops, trace, storage, permits) = probe_parts;
                Ok(DisposalProbe {
                    drops,
                    trace,
                    storage,
                    permits,
                })
            },
            registration,
            handoff,
        ));
        assert!(
            poll_once(&mut call).is_pending(),
            "the caller awaits the blocking task"
        );
        arrived_rx
            .recv_timeout(WAIT)
            .expect("the task parks after its projection");

        // The state at the hold: the admission bundle already became the surviving Query
        // reservation, so the in-flight slot and the OutputChannel share are back; the snapshot,
        // permit, claim, registration and grown reservation are live; the value exists, undisposed.
        let parked = |db: &Database, exec: &ServerReadExecutor| {
            assert_eq!(
                db.storage().open_read_txn_count(),
                baseline.registry + 1,
                "snapshot"
            );
            assert_eq!(exec.active_reads(), 1, "active reads");
            assert_eq!(exec.sem.available_permits(), baseline.permits - 1, "permit");
            assert_eq!(
                exec.gate.inflight_available(),
                baseline.inflight,
                "in-flight slot"
            );
            assert_eq!(
                db.governor().in_use_by(MemoryOwner::OutputChannel),
                baseline.output,
                "output reservation"
            );
            assert_eq!(
                db.governor().in_use_by(MemoryOwner::Query),
                baseline.query + BUDGET + GROW,
                "Query reservation"
            );
            assert_eq!(
                lifecycle.registered_work_count(WorkClass::Reader),
                baseline.readers + 1,
                "registration"
            );
            assert_eq!(
                exec.guard.strong_count(),
                baseline.guard.map(|count| count + 1),
                "serving-claim share"
            );
            assert_eq!(latch.active.load(SeqCst), 1, "the task is parked");
            assert!(
                !*latch.gate_open.lock().unwrap(),
                "the latch is still closed"
            );
            assert_eq!(
                invocations.load(SeqCst),
                1,
                "the projection produced its value"
            );
            assert_eq!(
                drops.load(SeqCst),
                0,
                "the value is not disposed while parked"
            );
            assert!(steps_rx.try_recv().is_err(), "no release step while parked");
            assert!(completed_rx.try_recv().is_err(), "the task has not ended");
        };
        parked(&db, &exec);

        if cancel_first {
            // The projection cannot observe cancellation: nothing changes and the caller waits on.
            token.cancel();
            assert!(
                poll_once(&mut call).is_pending(),
                "cancellation does not resolve the caller"
            );
            parked(&db, &exec);
        }
        drop(call);
        parked(&db, &exec);

        latch.open();
        completed_rx
            .recv_timeout(WAIT)
            .expect("the released task runs to its end");
        assert_eq!(drain_admin_steps(&steps_rx), admin_release_order());
        assert_eq!(
            drops.load(SeqCst),
            1,
            "the undeliverable result is disposed exactly once"
        );
        assert_eq!(
            *trace.lock().unwrap(),
            vec![(baseline.registry, baseline.permits)],
            "it was disposed after the snapshot and the execution permit were reclaimed"
        );
        baseline.assert_restored(&db, &exec, &lifecycle);

        let (registration, handoff) = admin_registration(&lifecycle, CancellationToken::new());
        let read = bounded(
            "admin follow-up",
            exec.execute_admin_read_registered(
                |_view, _reservation| Ok(7u64),
                registration,
                handoff,
            ),
        )
        .await
        .expect("the executor serves a later admin read");
        assert_eq!(*read.value(), 7);
        completed_rx
            .recv_timeout(WAIT)
            .expect("the follow-up completes");
        assert_eq!(drain_admin_steps(&steps_rx), admin_release_order());
        drop(read);
        baseline.assert_restored(&db, &exec, &lifecycle);
    }

    #[tokio::test]
    async fn a_dropped_admin_caller_keeps_its_snapshot_until_the_task_ends_and_the_result_is_discarded(
    ) {
        abandoned_admin(false).await;
    }

    #[tokio::test]
    async fn a_cancelled_then_dropped_admin_caller_keeps_its_snapshot_until_the_task_ends_and_the_result_is_discarded(
    ) {
        abandoned_admin(true).await;
    }

    #[tokio::test]
    async fn a_dispatch_read_over_an_exhausted_storage_cap_is_refused_and_leaks_nothing() {
        const WAIT: Duration = Duration::from_secs(10);
        let limits = grax::WriteLimits {
            max_open_read_txns: 1,
            ..grax::WriteLimits::default()
        };
        let db = TemporaryDatabase::create("dispatch-storage-cap", |path| {
            let storage = grax_storage::Database::create_with_limits(path, limits)?;
            Database::from_storage_with_scheduler_config_for_test(
                storage,
                quiesced_scheduler_config(),
            )
        });
        wait_for_scheduler_idle(&db);
        seed(&db);
        let lifecycle = Lifecycle::new();
        let (steps_tx, steps_rx) = std::sync::mpsc::channel::<DispatchReadDropStep>();
        let (completed_tx, completed_rx) = std::sync::mpsc::channel::<()>();
        let mut exec = ServerReadExecutor::new(db.clone(), &cfg(1, 4, 2, 4096), claim(&db));
        exec.hook.dispatch_read_drop_steps = Some(steps_tx);
        exec.hook.dispatch_completed = Some(completed_tx);
        let baseline = ResourceBaseline::capture(&db, &exec, &lifecycle);
        assert_eq!(baseline.registry, 0);

        // One embedded lease takes the only slot; the dispatch passes admission and its permit and is
        // refused when its snapshot opens.
        let embedded = db.storage().begin_read().expect("the embedded lease");
        let src = "PROFILE MATCH (p:Person) RETURN p.age";
        let error = match dispatch_registered(&exec, &lifecycle, src).await {
            Err(error) => error,
            Ok(_) => panic!("the dispatch must be refused at the exhausted cap"),
        };
        assert!(
            matches!(
                &error,
                ServerReadError::Dispatch(DispatchError::Storage(StorageError::Busy { .. }))
            ),
            "{error:?}"
        );
        assert_eq!(error.code(), ErrorCode::Busy);
        completed_rx
            .recv_timeout(WAIT)
            .expect("the refused dispatch ends");
        assert_eq!(drain_dispatch_steps(&steps_rx), dispatch_release_order());
        // Everything but the embedded lease's own slot is back.
        assert_eq!(db.storage().open_read_txn_count(), 1);
        ResourceBaseline {
            registry: 1,
            ..baseline
        }
        .assert_restored(&db, &exec, &lifecycle);

        // Releasing the lease frees the slot for the same dispatch: nothing was leaked.
        drop(embedded);
        assert_eq!(db.storage().open_read_txn_count(), 0);
        match dispatch_registered(&exec, &lifecycle, src).await {
            Ok(resolved) => assert!(matches!(
                resolved.outcome,
                grax_core::StatementOutcome::Plan { .. }
            )),
            Err(other) => panic!("the slot must be reusable: {other:?}"),
        }
        completed_rx
            .recv_timeout(WAIT)
            .expect("the later dispatch ends");
        assert_eq!(drain_dispatch_steps(&steps_rx), dispatch_release_order());
        baseline.assert_restored(&db, &exec, &lifecycle);
    }

    // ---- snapshot opens AFTER the permit, never before (poll-to-Pending) ------------------------

    #[tokio::test]
    async fn a_read_waiting_on_the_permit_holds_no_snapshot() {
        const CAP: usize = 1;
        let db = seeded_db("snapshot-after-permit");
        let baseline = db.storage().open_read_txn_count();

        let (atx, arx) = std::sync::mpsc::channel::<()>();
        let latch = Arc::new(CapLatch::new(atx));
        let mut exec = executor(&db, CAP, 8);
        exec.hook.latch = Some(Arc::clone(&latch));

        let src = "MATCH (p:Person) RETURN p.age";
        // The first read takes the only permit, opens its snapshot, and parks at the latch.
        let mut first = exec
            .execute_read(src.into(), HashMap::new(), CancellationToken::new())
            .await
            .expect("first read starts");
        arx.recv()
            .expect("the first drive parks holding its snapshot");
        assert_eq!(
            db.storage().open_read_txn_count(),
            baseline + 1,
            "exactly one snapshot (the active read's)"
        );

        // A SECOND read: parse succeeds, then it BLOCKS on `acquire_owned` (the only permit is held).
        // Poll it to `Pending` without completing — it must have opened NO snapshot (snapshot opens
        // only AFTER the permit). A barrier alone would not prove it reached the semaphore wait.
        let mut second =
            Box::pin(exec.execute_read(src.into(), HashMap::new(), CancellationToken::new()));
        assert!(
            poll_once(&mut second).is_pending(),
            "the second read waits on the permit"
        );
        assert_eq!(
            db.storage().open_read_txn_count(),
            baseline + 1,
            "the waiter holds NO snapshot"
        );

        // Open the gate; drop the still-pending second future (it never acquired a permit, so it
        // leaks nothing); drain the first.
        latch.open();
        drop(second);
        assert_eq!(drain(&mut first).await, 3);
        assert_eq!(exec.active_reads(), 0);
        assert_eq!(db.storage().open_read_txn_count(), baseline);
    }

    // ---- terminal delivery never parks a blocking-pool thread after permit release --------------

    #[tokio::test]
    async fn terminal_delivery_does_not_park_the_pool_after_permit_release() {
        // cap=1, batch_channel_capacity=1. A consumer that reads columns but never drains must not
        // keep the drive's blocking closure parked after it releases its permit (else piled-up reads
        // would exhaust the blocking pool while the semaphore reports capacity free). Proven
        // deterministically via a completion signal, not a sleep.
        let db = seeded_db("terminal-no-park");
        let (ctx, crx) = std::sync::mpsc::channel::<()>();
        let mut exec = executor(&db, 1, 1);
        exec.hook.completed = Some(ctx);

        // Start a read; take the handle (columns received) but DO NOT drain it.
        let _stalled = exec
            .execute_read(
                "MATCH (p:Person) RETURN p.age".into(),
                HashMap::new(),
                CancellationToken::new(),
            )
            .await
            .expect("first read starts");

        // The drive completes and its blocking closure exits WITHOUT the consumer draining — the
        // completion signal proves it did not park on a terminal send after releasing its permit.
        crx.recv()
            .expect("the drive closure completes without draining");
        assert_eq!(
            exec.active_reads(),
            0,
            "the permit is released even though the handle never drained"
        );

        // And the freed capacity lets a second read run to completion.
        let mut second = exec
            .execute_read(
                "MATCH (p:Person) RETURN p.age".into(),
                HashMap::new(),
                CancellationToken::new(),
            )
            .await
            .expect("a second read acquires the freed permit");
        assert_eq!(drain(&mut second).await, 3);
    }

    // ---- an in-flight read keeps the serving claim alive past the service's own drop ------------

    #[tokio::test]
    async fn an_in_flight_read_keeps_the_serving_claim_alive() {
        let db = seeded_db("claim-lifetime");

        // Model the service's claim share: `service_guard` is the copy the `ExecutionService` would
        // hold; the executor holds its own share and clones one into each read task.
        let service_guard = claim(&db);
        assert!(db.is_serving(), "the claim is held");

        let (atx, arx) = std::sync::mpsc::channel::<()>();
        let latch = Arc::new(CapLatch::new(atx));
        let (ctx, crx) = std::sync::mpsc::channel::<()>();
        let mut exec = ServerReadExecutor::new(
            db.clone(),
            &cfg(1, 1024, 8, 4096),
            Arc::clone(&service_guard),
        );
        exec.hook.latch = Some(Arc::clone(&latch));
        exec.hook.completed = Some(ctx);

        // Start a read and park its drive at the latch (its task holds a claim share). The handle is
        // owned (it does not borrow `exec`), so `exec` can be dropped below while the read runs.
        let mut handle = exec
            .execute_read(
                "MATCH (p:Person) RETURN p.age".into(),
                HashMap::new(),
                CancellationToken::new(),
            )
            .await
            .expect("read starts");
        arx.recv().expect("the drive parks holding a claim share");

        // Drop BOTH the "service" claim share AND the whole executor (its own claim share + semaphore).
        // The parked read task still holds a permit (keeping the semaphore alive) and a claim share, so
        // the claim must remain active.
        drop(service_guard);
        drop(exec);
        assert!(
            db.is_serving(),
            "the in-flight read's claim share keeps the database serving after the service dropped"
        );
        assert!(
            db.try_claim_service(0).is_err(),
            "a second service cannot claim while a read from the first is still running"
        );

        // Release the read; drain it; wait for the task to fully complete (drops its claim share).
        latch.open();
        assert_eq!(drain(&mut handle).await, 3);
        crx.recv()
            .expect("the read task completes and drops its claim share");

        // Now the claim is free — a fresh claim succeeds.
        assert!(!db.is_serving(), "the last claim share dropped");
        assert!(
            db.try_claim_service(0).is_ok(),
            "a new service can claim once all reads finished"
        );
    }

    // ---- a drive panic surfaces a typed error, releases resources, and leaks no secret ----------

    #[tokio::test]
    async fn drive_panic_surfaces_typed_error_releases_resources_and_leaks_no_secret() {
        const SECRET: &str = "SUPER_SECRET_SRV_10A_7B2C";
        const MARKER: &str = "srv_panic_probe";

        let db = seeded_db("panic");
        let baseline_reads = db.storage().open_read_txn_count();
        let gov = db.governor().clone();
        let baseline_out = gov.in_use_by(MemoryOwner::OutputChannel);
        let session = crate::querylog_capture::begin_session();

        let exec = executor(&db, 4, 8);
        exec.hook.panic_after_columns.store(true, SeqCst);

        // The secret rides as a STRING LITERAL (redacted by `normalize`); the alias marks this test's
        // one event. `<>` keeps all three rows, so the drive reaches `batch()` and the fault fires.
        let src = format!("MATCH (p:Person) WHERE p.name <> '{SECRET}' RETURN p.age AS {MARKER}");
        let mut handle = exec
            .execute_read(src, HashMap::new(), CancellationToken::new())
            .await
            .expect("columns arrive before the after-columns panic");

        // The after-columns panic surfaces from next_batch() as a typed error, never a silent None.
        let err = match handle.next_batch().await {
            Ok(Some(_)) => panic!("expected the injected panic, not a batch"),
            Ok(None) => panic!("a drive panic must NOT surface as a clean end-of-stream"),
            Err(e) => e,
        };
        assert!(matches!(err, ServerReadError::Panicked), "got {err:?}");
        assert_eq!(err.code(), ErrorCode::InternalError);
        assert!(
            !format!("{err}").contains(SECRET),
            "the error Display must not leak the secret literal"
        );

        // Permit + snapshot + governor return to baseline (the panic released them before the Err).
        assert_eq!(
            exec.active_reads(),
            0,
            "the permit is released after the panic"
        );
        assert_eq!(
            db.storage().open_read_txn_count(),
            baseline_reads,
            "the snapshot lease is released after the panic"
        );
        assert_eq!(
            gov.in_use_by(MemoryOwner::OutputChannel),
            baseline_out,
            "no batch payload reservation is stranded after the panic"
        );

        // The one sanitized query-log event for this statement leaks the secret in NO field.
        let mine: Vec<_> = session
            .events()
            .iter()
            .filter(|e| {
                e.get("normalized_statement")
                    .is_some_and(|s| s.contains(MARKER))
            })
            .cloned()
            .collect();
        assert_eq!(mine.len(), 1, "exactly one sanitized panic event: {mine:?}");
        for (k, v) in &mine[0] {
            assert!(
                !v.contains(SECRET),
                "query-log field {k}={v:?} leaked the secret"
            );
        }

        // The executor survived: a subsequent read succeeds (the one-shot fault is spent).
        let mut ok = exec
            .execute_read(
                "MATCH (p:Person) RETURN p.age".into(),
                HashMap::new(),
                CancellationToken::new(),
            )
            .await
            .expect("the executor survives a drive panic");
        assert_eq!(drain(&mut ok).await, 3);
    }

    // ---- a panicking drive holds its permit across (possibly blocking) panic reporting -----------

    #[tokio::test]
    async fn a_panicking_drive_holds_its_permit_until_reporting_finishes() {
        // `log_query_panic` dispatches synchronously to the host tracing subscriber, which MAY block.
        // The blocking task must keep its permit until reporting finishes (else a panic storm + a slow
        // subscriber would park more blocking-pool threads than the semaphore bounds). Proven with a
        // latch placed right AFTER the real sanitized panic-log call, while the permit is still held.
        let db = seeded_db("panic-report-hold");
        let (atx, arx) = std::sync::mpsc::channel::<()>();
        let hold = Arc::new(CapLatch::new(atx));
        let (ctx, crx) = std::sync::mpsc::channel::<()>();
        let mut exec = executor(&db, 1, 8);
        exec.hook.panic_after_columns.store(true, SeqCst);
        exec.hook.panic_report_hold = Some(Arc::clone(&hold));
        exec.hook.completed = Some(ctx);

        let mut handle = exec
            .execute_read(
                "MATCH (p:Person) RETURN p.age".into(),
                HashMap::new(),
                CancellationToken::new(),
            )
            .await
            .expect("columns arrive before the after-columns panic");

        // The drive panicked on the first batch, logged (sanitized), then parked at the report hold —
        // WHILE its permit is still held.
        arx.recv()
            .expect("the drive reaches the post-log report hold");
        assert_eq!(
            exec.active_reads(),
            1,
            "the permit is held across panic reporting (would be 0 if released before logging)"
        );

        // Release; the permit frees, the terminal (Panicked) is published, and the task completes.
        hold.open();
        crx.recv().expect("the task completes");
        assert_eq!(
            exec.active_reads(),
            0,
            "the permit frees only after reporting finished"
        );
        match handle.next_batch().await {
            Err(ServerReadError::Panicked) => {}
            Err(e) => panic!("expected the typed Panicked terminal, got a different error: {e}"),
            Ok(Some(_)) => panic!("expected the Panicked terminal, got a batch"),
            Ok(None) => panic!("expected the Panicked terminal, got a clean end-of-stream"),
        }
    }

    // ---- next_batch is cancellation-safe across the row-close/terminal-send gap -----------------

    #[tokio::test]
    async fn next_batch_is_cancellation_safe_across_the_terminal_gap() {
        // A `next_batch` cancelled (dropped) in the window where the row channel has closed but the
        // terminal oneshot has NOT yet been sent must be RETRYABLE and still observe the terminal —
        // never a stale `Ok(None)` that hides a `Terminal::Err`.
        let db = seeded_db("cancel-safe");
        let (atx, arx) = std::sync::mpsc::channel::<()>();
        let hold = Arc::new(CapLatch::new(atx));
        let mut exec = executor(&db, 1, 8);
        // Panic on the first batch → terminal `Err(Panicked)`, zero batches, row channel closed.
        exec.hook.panic_after_columns.store(true, SeqCst);
        // Then park in the gap BEFORE the terminal is sent.
        exec.hook.pre_terminal_hold = Some(Arc::clone(&hold));

        let mut handle = exec
            .execute_read(
                "MATCH (p:Person) RETURN p.age".into(),
                HashMap::new(),
                CancellationToken::new(),
            )
            .await
            .expect("columns arrive before the panic");
        arx.recv()
            .expect("the drive reaches the pre-terminal hold (terminal built, not yet sent)");

        // A `next_batch` now awaits the (unsent) terminal. Poll it to Pending, then CANCEL it (drop).
        {
            let mut nb = Box::pin(handle.next_batch());
            assert!(
                poll_once(&mut nb).is_pending(),
                "next_batch awaits the unsent terminal"
            );
            // `nb` drops here → the terminal await is cancelled mid-flight.
        }

        // Release the gap; the terminal `Err(Panicked)` is published.
        hold.open();

        // A RETRY must still observe the terminal error — not a stale Ok(None) (the regression).
        match handle.next_batch().await {
            Err(ServerReadError::Panicked) => {}
            Ok(None) => {
                panic!("cancellation hid the terminal error (cancellation-unsafe regression)")
            }
            Ok(Some(_)) => panic!("unexpected batch after the drive panicked"),
            Err(e) => panic!("expected the Panicked terminal, got a different error: {e}"),
        }
    }

    // ==== Slice 10b: bounded FIFO admission + admission-time memory reservation ==================
    //
    // The execution/inflight-semaphore `Closed` → `Internal` rollback paths are NOT tested: there is no
    // shutdown API in Slice 10b, so a closed semaphore is unreachable. They are audited by inspection
    // (`admit`'s `try_acquire_owned` match + `execute_read`'s `acquire_owned` map_err).

    /// Bytes reserved under `OutputChannel` per read for a given channel capacity.
    fn slot_bytes(chan_cap: usize) -> usize {
        chan_cap * std::mem::size_of::<ServerReadMessage>()
    }

    // ---- max_inflight_reads bounds total in-flight → AdmissionFull (code Busy) ------------------

    #[tokio::test]
    async fn admission_limit_returns_busy_and_recovers() {
        const INFLIGHT: usize = 2;
        let db = seeded_db("admit-busy");
        let baseline_reads = db.storage().open_read_txn_count();
        let (atx, arx) = std::sync::mpsc::channel::<()>();
        let latch = Arc::new(CapLatch::new(atx));
        // High execution concurrency so the INFLIGHT cap (not the execution cap) is what binds.
        let mut exec = executor_cfg(&db, 8, INFLIGHT, 8, 4096);
        exec.hook.latch = Some(Arc::clone(&latch));
        let src = "MATCH (p:Person) RETURN p.age";

        // Fill the inflight cap with INFLIGHT reads parked in-drive (each holds an inflight slot).
        let (h1, h2) = tokio::join!(
            exec.execute_read(src.into(), HashMap::new(), CancellationToken::new()),
            exec.execute_read(src.into(), HashMap::new(), CancellationToken::new()),
        );
        let mut handles = vec![h1.expect("read 1"), h2.expect("read 2")];
        for _ in 0..INFLIGHT {
            arx.recv().expect("both reads parked in-drive");
        }

        // A further read is refused BEFORE opening a snapshot or reserving — AdmissionFull (code Busy).
        let err = exec
            .execute_read(src.into(), HashMap::new(), CancellationToken::new())
            .await
            .err()
            .expect("the inflight cap refuses the third read");
        assert!(matches!(err, ServerReadError::AdmissionFull), "got {err:?}");
        assert_eq!(err.code(), ErrorCode::Busy);
        assert_eq!(
            db.storage().open_read_txn_count() - baseline_reads,
            INFLIGHT as u64,
            "the refused read opened no snapshot"
        );

        // Release + drain → the inflight slots free and a later read admits.
        latch.open();
        for h in &mut handles {
            assert_eq!(drain(h).await, 3);
        }
        let mut recovered = exec
            .execute_read(src.into(), HashMap::new(), CancellationToken::new())
            .await
            .expect("capacity recovers once the inflight slots free");
        assert_eq!(drain(&mut recovered).await, 3);
    }

    // ---- FIFO acquisition order + admission-time memory reservation -----------------------------

    #[tokio::test]
    async fn read_admission_is_fifo_and_memory_reserved() {
        fifo_admission_reserves_memory_in_order().await;
    }

    pub(crate) async fn fifo_admission_reserves_memory_in_order() {
        const BUDGET: usize = 4096;
        const CHAN: usize = 8;
        let db = seeded_db("fifo");
        let gov = db.governor().clone();
        let q_base = gov.in_use_by(MemoryOwner::Query);
        let oc_base = gov.in_use_by(MemoryOwner::OutputChannel);

        let (atx, arx) = std::sync::mpsc::channel::<()>();
        let latch = Arc::new(CapLatch::new(atx));
        let start_log = Arc::new(Mutex::new(Vec::<String>::new()));
        // Concurrency 1 so reads serialize on the execution permit (FIFO); inflight high so admission
        // never refuses.
        let mut exec = executor_cfg(&db, 1, 8, CHAN, BUDGET);
        exec.hook.latch = Some(Arc::clone(&latch));
        exec.hook.start_log = Some(Arc::clone(&start_log));

        // r0 acquires the only execution permit, drives, parks at the latch (holds permit + reservations).
        let mut h0 = exec
            .execute_read(
                "RETURN 0 AS n".into(),
                HashMap::new(),
                CancellationToken::new(),
            )
            .await
            .expect("r0 starts");
        arx.recv().expect("r0 parked in-drive");

        // r1, r2 admit (inflight + channel slots reserved) but QUEUE on the execution permit. Poll each to
        // Pending in a KNOWN order (ticket order = poll order).
        let mut f1 = Box::pin(exec.execute_read(
            "RETURN 1 AS n".into(),
            HashMap::new(),
            CancellationToken::new(),
        ));
        assert!(poll_once(&mut f1).is_pending(), "r1 queued on the permit");
        let mut f2 = Box::pin(exec.execute_read(
            "RETURN 2 AS n".into(),
            HashMap::new(),
            CancellationToken::new(),
        ));
        assert!(poll_once(&mut f2).is_pending(), "r2 queued on the permit");

        assert_eq!(
            exec.read_queue_depth(),
            2,
            "two reads queued on the execution permit"
        );
        assert_eq!(
            gov.in_use_by(MemoryOwner::Query) - q_base,
            BUDGET,
            "only the executing read holds a query budget"
        );
        assert_eq!(
            gov.in_use_by(MemoryOwner::OutputChannel) - oc_base,
            3 * slot_bytes(CHAN),
            "all three reads reserved their channel-slot memory at admission (pre-batch, no payload)"
        );

        // Release: r0 finishes → r1 acquires (FIFO) → r2. Complete f1/f2 in FIFO order.
        latch.open();
        let mut h1 = f1.await.expect("r1 proceeds");
        let mut h2 = f2.await.expect("r2 proceeds");

        // FIFO: execution-permit acquisition/START order == submission order (concurrency 1, serial).
        assert_eq!(
            *start_log.lock().unwrap(),
            vec![
                "RETURN 0 AS n".to_string(),
                "RETURN 1 AS n".to_string(),
                "RETURN 2 AS n".to_string(),
            ],
            "reads acquire the execution permit in submission (FIFO) order"
        );

        // Drain all → every reservation + inflight slot returns to baseline.
        for h in [&mut h0, &mut h1, &mut h2] {
            drain(h).await;
        }
        assert_eq!(exec.read_queue_depth(), 0);
        assert_eq!(gov.in_use_by(MemoryOwner::Query), q_base);
        assert_eq!(gov.in_use_by(MemoryOwner::OutputChannel), oc_base);
        assert_eq!(
            exec.gate.inflight_available(),
            8,
            "all inflight slots returned"
        );
    }

    // ---- the query budget belongs to the execution slot, not to the place in the queue ---------

    /// With memory for one query budget only, any number of reads can wait for the one execution
    /// slot, and a finished result that nobody has read yet does not hold the budget back from the
    /// next read.
    #[tokio::test]
    async fn queued_and_unread_reads_hold_no_query_budget() {
        let db = seeded_db("budget-per-slot");
        let gov = db.governor().clone();
        let q_base = gov.in_use_by(MemoryOwner::Query);
        let budget = (gov.cap() - gov.in_use()) / 2 + 1;
        let (atx, arx) = std::sync::mpsc::channel::<()>();
        let latch = Arc::new(CapLatch::new(atx));
        // A failed assertion must still let the held read go, or the runtime waits for it forever.
        let _open = OpenLatchOnDrop(Arc::clone(&latch));
        let (completed_tx, completed_rx) = std::sync::mpsc::channel::<()>();
        let mut exec = executor_cfg(&db, 1, 8, 8, budget);
        exec.hook.latch = Some(Arc::clone(&latch));
        exec.hook.completed = Some(completed_tx);
        let read = || {
            Box::pin(exec.execute_read(
                "RETURN 1 AS n".into(),
                HashMap::new(),
                CancellationToken::new(),
            ))
        };

        let mut h0 = read().await.expect("the first read starts");
        arx.recv().expect("the first read holds the slot");
        let mut f1 = read();
        assert!(poll_once(&mut f1).is_pending(), "the second read waits");
        let mut f2 = read();
        assert!(poll_once(&mut f2).is_pending(), "the third read waits");
        assert_eq!(exec.read_queue_depth(), 2);
        assert_eq!(gov.in_use_by(MemoryOwner::Query) - q_base, budget);

        latch.open();
        let mut h1 = f1.await.expect("the second read gets the budget");
        let mut h2 = f2.await.expect("the third read gets the budget");
        for _ in 0..3 {
            completed_rx.recv().expect("each drive ends");
        }
        assert_eq!(
            gov.in_use_by(MemoryOwner::Query),
            q_base,
            "three unread results hold no query budget"
        );
        for handle in [&mut h0, &mut h1, &mut h2] {
            assert_eq!(drain(handle).await, 1);
        }
    }

    #[tokio::test]
    async fn a_read_refused_memory_at_its_slot_gives_back_the_slot_and_its_place() {
        const CHAN: usize = 8;
        let db = seeded_db("budget-refused");
        let gov = db.governor().clone();
        let exec = executor_cfg(&db, 1, 8, CHAN, gov.cap());
        let output_base = gov.in_use_by(MemoryOwner::OutputChannel);

        for case in PermitWaitCase::ALL {
            let lifecycle = Lifecycle::new();
            let (registration, handoff) = lifecycle
                .register_work_with_handoff(case.kind(), CancellationToken::new())
                .expect("registered");
            let error = execute_registered_permit_wait_case(case, &exec, registration, handoff)
                .await
                .expect_err("the budget does not fit");
            assert!(
                matches!(error, ServerReadError::Resource(_)),
                "{case:?}: {error}"
            );
            assert_eq!(exec.sem.available_permits(), 1, "{case:?}");
            assert_eq!(exec.active_reads(), 0, "{case:?}");
            assert_eq!(exec.read_queue_depth(), 0, "{case:?}");
            assert_eq!(exec.gate.inflight_available(), 8, "{case:?}");
            assert_eq!(
                gov.in_use_by(MemoryOwner::OutputChannel),
                output_base,
                "{case:?}"
            );
        }
    }

    // ---- cancel the FRONT queued waiter → it releases and the next waiter proceeds -------------

    #[tokio::test]
    async fn cancel_front_queued_waiter_releases_and_wakes_next() {
        const BUDGET: usize = 4096;
        let db = seeded_db("cancel-front");
        let gov = db.governor().clone();
        let q_base = gov.in_use_by(MemoryOwner::Query);
        let (atx, arx) = std::sync::mpsc::channel::<()>();
        let latch = Arc::new(CapLatch::new(atx));
        let mut exec = executor_cfg(&db, 1, 8, 8, BUDGET);
        exec.hook.latch = Some(Arc::clone(&latch));

        // r0 holds the only execution permit (parked at the latch).
        let mut h0 = exec
            .execute_read(
                "RETURN 0 AS n".into(),
                HashMap::new(),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        arx.recv().unwrap();

        // r1 (front waiter) and r2 (behind) both queue on the permit.
        let mut f1 = Box::pin(exec.execute_read(
            "RETURN 1 AS n".into(),
            HashMap::new(),
            CancellationToken::new(),
        ));
        assert!(poll_once(&mut f1).is_pending());
        let mut f2 = Box::pin(exec.execute_read(
            "RETURN 2 AS n".into(),
            HashMap::new(),
            CancellationToken::new(),
        ));
        assert!(poll_once(&mut f2).is_pending());
        assert_eq!(exec.read_queue_depth(), 2);
        assert_eq!(gov.in_use_by(MemoryOwner::Query) - q_base, BUDGET);
        let oc_queued = gov.in_use_by(MemoryOwner::OutputChannel);

        // Cancel the FRONT queued waiter (r1) by dropping its future: its inflight slot + reservation
        // release and queue_depth drops; r2 remains queued.
        drop(f1);
        assert_eq!(
            exec.read_queue_depth(),
            1,
            "the cancelled front waiter left the queue"
        );
        assert_eq!(
            oc_queued - gov.in_use_by(MemoryOwner::OutputChannel),
            slot_bytes(8),
            "the cancelled waiter released its channel-slot reservation"
        );

        // Release r0 → r2 (now the front) proceeds and completes.
        latch.open();
        let mut h2 = f2
            .await
            .expect("r2 proceeds after r0 releases and r1 was cancelled");
        assert_eq!(drain(&mut h2).await, 1);
        assert_eq!(drain(&mut h0).await, 1);
        assert_eq!(exec.read_queue_depth(), 0);
        assert_eq!(gov.in_use_by(MemoryOwner::Query), q_base);
    }

    // ---- registered cancellation removes every Reader family from the saturated permit queue ----

    #[tokio::test]
    async fn queued_registered_cancellation_releases_all_three_permit_waiters() {
        const BUDGET: usize = 4096;
        const CHAN: usize = 2;
        const INFLIGHT: usize = 4;

        for case in PermitWaitCase::ALL {
            let db = seeded_db(case.tag());
            let governor = db.governor().clone();
            let lifecycle = Lifecycle::new();
            let (arrived_tx, arrived_rx) = std::sync::mpsc::channel::<()>();
            let latch = Arc::new(CapLatch::new(arrived_tx));
            let _cleanup = OpenLatchOnDrop(Arc::clone(&latch));
            let (completed_tx, completed_rx) = std::sync::mpsc::channel::<()>();
            let mut exec = executor_cfg(&db, 1, INFLIGHT, CHAN, BUDGET);
            exec.hook.latch = Some(Arc::clone(&latch));
            exec.hook.completed = Some(completed_tx);

            let initial_query = governor.in_use_by(MemoryOwner::Query);
            let initial_output = governor.in_use_by(MemoryOwner::OutputChannel);
            let initial_inflight = exec.gate.inflight_available();
            let initial_queue = exec.read_queue_depth();
            let initial_active = exec.active_reads();
            let initial_snapshots = db.storage().open_read_txn_count();
            let initial_readers = lifecycle.registered_work_count(WorkClass::Reader);
            let initial_permits = exec.sem.available_permits();

            assert_eq!(initial_inflight, INFLIGHT);
            assert_eq!(initial_queue, 0);
            assert_eq!(initial_active, 0);
            assert_eq!(initial_readers, 0);
            assert_eq!(initial_permits, 1);

            // Hold the sole real execution permit and counted snapshot in the streaming drive.
            let mut blocker = exec
                .execute_read(
                    "RETURN 0 AS n".into(),
                    HashMap::new(),
                    CancellationToken::new(),
                )
                .await
                .expect("start the permit blocker");
            arrived_rx
                .recv()
                .expect("blocker reaches the in-drive permit hold");
            assert_eq!(exec.active_reads(), 1, "case {case:?}: blocker is active");
            assert_eq!(exec.read_queue_depth(), 0);
            assert_eq!(exec.sem.available_permits(), 0);
            assert_eq!(
                db.storage().open_read_txn_count(),
                initial_snapshots + 1,
                "case {case:?}: blocker owns exactly one snapshot"
            );

            let pre_target_query = governor.in_use_by(MemoryOwner::Query);
            let pre_target_output = governor.in_use_by(MemoryOwner::OutputChannel);
            let pre_target_inflight = exec.gate.inflight_available();
            let pre_target_queue = exec.read_queue_depth();
            let pre_target_active = exec.active_reads();
            let pre_target_snapshots = db.storage().open_read_txn_count();
            let pre_target_readers = lifecycle.registered_work_count(WorkClass::Reader);

            let token = CancellationToken::new();
            let (registration, handoff) = lifecycle
                .register_work_with_handoff(case.kind(), token.clone())
                .expect("register queued target with its real handoff");
            let mut target = Box::pin(execute_registered_permit_wait_case(
                case,
                &exec,
                registration,
                handoff,
            ));

            assert!(
                poll_once(&mut target).is_pending(),
                "case {case:?}: target parks on the saturated permit"
            );
            assert_eq!(
                exec.read_queue_depth(),
                pre_target_queue + 1,
                "case {case:?}: one target is genuinely permit-queued"
            );
            assert_eq!(
                lifecycle.registered_work_count(WorkClass::Reader),
                pre_target_readers + 1,
                "case {case:?}: target registration remains live while queued"
            );
            assert_eq!(exec.active_reads(), pre_target_active);
            assert_eq!(exec.sem.available_permits(), 0);
            assert_eq!(db.storage().open_read_txn_count(), pre_target_snapshots);
            assert_eq!(
                governor.in_use_by(MemoryOwner::Query),
                pre_target_query,
                "case {case:?}: a queued target holds no Query charge"
            );
            assert_eq!(
                governor.in_use_by(MemoryOwner::OutputChannel),
                pre_target_output + slot_bytes(CHAN),
                "case {case:?}: queued target owns one OutputChannel charge"
            );
            assert_eq!(
                exec.gate.inflight_available(),
                pre_target_inflight - 1,
                "case {case:?}: queued target owns one inflight slot"
            );

            token.cancel();
            let result = tokio::time::timeout(Duration::from_secs(10), &mut target)
                .await
                .expect("queued cancellation must wake without hanging");
            let error = result.expect_err("queued registered cancellation must not execute");
            assert!(
                matches!(&error, ServerReadError::Cancelled),
                "case {case:?}: cancellation returns the raw typed cause, got {error}"
            );
            assert_eq!(error.code(), ErrorCode::Cancelled);
            if matches!(case, PermitWaitCase::Admin) {
                let admin_error = ServerAdminError::from(error);
                assert!(
                    matches!(admin_error, ServerAdminError::Admission),
                    "admin queued cancellation retains the Admission domain"
                );
                assert_eq!(admin_error.code(), ErrorCode::Busy);
            }

            // The blocker still owns the only permit; every target-owned resource has rolled back.
            assert_eq!(exec.read_queue_depth(), pre_target_queue);
            assert_eq!(governor.in_use_by(MemoryOwner::Query), pre_target_query);
            assert_eq!(
                governor.in_use_by(MemoryOwner::OutputChannel),
                pre_target_output
            );
            assert_eq!(exec.gate.inflight_available(), pre_target_inflight);
            assert_eq!(
                lifecycle.registered_work_count(WorkClass::Reader),
                pre_target_readers
            );
            assert_eq!(exec.active_reads(), pre_target_active);
            assert_eq!(db.storage().open_read_txn_count(), pre_target_snapshots);
            assert_eq!(exec.sem.available_permits(), 0);
            drop(target);

            // BINDING #3 plus the completion signal anchors this assertion after the blocker has dropped
            // its sender/snapshot, released the ActivePermit, published terminal, and fully returned.
            latch.open();
            assert_eq!(drain(&mut blocker).await, 1);
            completed_rx
                .recv_timeout(Duration::from_secs(10))
                .expect("blocker's real streaming task reaches terminal completion");
            assert_eq!(exec.active_reads(), 0);
            assert_eq!(exec.sem.available_permits(), 1);
            assert_eq!(db.storage().open_read_txn_count(), initial_snapshots);

            let mut followup = exec
                .execute_read(
                    "RETURN 2 AS n".into(),
                    HashMap::new(),
                    CancellationToken::new(),
                )
                .await
                .expect("the sole execution permit remains reusable");
            assert_eq!(drain(&mut followup).await, 1);
            drop(followup);
            drop(blocker);

            assert_eq!(governor.in_use_by(MemoryOwner::Query), initial_query);
            assert_eq!(
                governor.in_use_by(MemoryOwner::OutputChannel),
                initial_output
            );
            assert_eq!(exec.gate.inflight_available(), initial_inflight);
            assert_eq!(exec.read_queue_depth(), initial_queue);
            assert_eq!(exec.active_reads(), initial_active);
            assert_eq!(db.storage().open_read_txn_count(), initial_snapshots);
            assert_eq!(
                lifecycle.registered_work_count(WorkClass::Reader),
                initial_readers
            );
            assert_eq!(exec.sem.available_permits(), initial_permits);
        }
    }

    // ---- active registered streaming cancellation unwinds every held owner ----------------------

    #[tokio::test]
    async fn active_registered_stream_cancellation_releases_held_read_resources() {
        const BUDGET: usize = 4096;
        const CHAN: usize = 2;
        const INFLIGHT: usize = 4;

        let db = seeded_db("active-registered-cancel");
        let governor = db.governor().clone();
        let lifecycle = Lifecycle::new();
        let (arrived_tx, arrived_rx) = std::sync::mpsc::channel::<()>();
        let latch = Arc::new(CapLatch::new(arrived_tx));
        let _cleanup = OpenLatchOnDrop(Arc::clone(&latch));
        let (completed_tx, completed_rx) = std::sync::mpsc::channel::<()>();
        let mut exec = executor_cfg(&db, 1, INFLIGHT, CHAN, BUDGET);
        exec.hook.latch = Some(Arc::clone(&latch));
        exec.hook.completed = Some(completed_tx);

        let query_baseline = governor.in_use_by(MemoryOwner::Query);
        let output_baseline = governor.in_use_by(MemoryOwner::OutputChannel);
        let inflight_baseline = exec.gate.inflight_available();
        let queue_baseline = exec.read_queue_depth();
        let active_baseline = exec.active_reads();
        let snapshot_baseline = db.storage().open_read_txn_count();
        let reader_baseline = lifecycle.registered_work_count(WorkClass::Reader);
        let permit_baseline = exec.sem.available_permits();
        let guard_strong_baseline = exec.guard.strong_count();

        assert_eq!(inflight_baseline, INFLIGHT);
        assert_eq!(queue_baseline, 0);
        assert_eq!(active_baseline, 0);
        assert_eq!(reader_baseline, 0);
        assert_eq!(permit_baseline, 1);
        assert!(
            guard_strong_baseline.is_some(),
            "the executor begins with a live serving-claim share"
        );

        let token = CancellationToken::new();
        let (registration, handoff) = lifecycle
            .register_work_with_handoff(WorkKind::StreamingRead, token.clone())
            .expect("register the active streaming read with its real handoff");
        let cancel = registration.cancellation().clone();
        let mut handle = exec
            .execute_read_registered(
                "MATCH (p:Person) RETURN p.age".into(),
                HashMap::new(),
                cancel,
                registration,
                handoff,
            )
            .await
            .expect("columns arrive for the registered streaming read");
        arrived_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("the registered producer reaches the post-columns drive latch");

        assert_eq!(
            db.storage().open_read_txn_count(),
            snapshot_baseline + 1,
            "the active producer owns one counted snapshot"
        );
        assert_eq!(exec.active_reads(), active_baseline + 1);
        assert_eq!(exec.sem.available_permits(), 0);
        assert_eq!(exec.read_queue_depth(), queue_baseline);
        assert_eq!(exec.gate.inflight_available(), inflight_baseline - 1);
        assert_eq!(
            governor.in_use_by(MemoryOwner::Query),
            query_baseline + BUDGET,
            "this audited plan shape retains only its execution slot's Query floor"
        );
        assert_eq!(
            governor.in_use_by(MemoryOwner::OutputChannel),
            output_baseline + slot_bytes(CHAN),
            "only the channel-slot charge is held before the first materialization chunk"
        );
        assert_eq!(
            lifecycle.registered_work_count(WorkClass::Reader),
            reader_baseline + 1
        );
        assert_eq!(
            exec.guard.strong_count(),
            guard_strong_baseline.map(|n| n + 1),
            "the blocking task owns exactly one additional serving-claim share"
        );

        token.cancel();

        // Cancellation is only a signal: while the producer remains physically parked, every real
        // owner must retain its resource until the canonical drive observes the token and unwinds.
        assert_eq!(db.storage().open_read_txn_count(), snapshot_baseline + 1);
        assert_eq!(exec.active_reads(), active_baseline + 1);
        assert_eq!(exec.sem.available_permits(), 0);
        assert_eq!(exec.read_queue_depth(), queue_baseline);
        assert_eq!(exec.gate.inflight_available(), inflight_baseline - 1);
        assert_eq!(
            governor.in_use_by(MemoryOwner::Query),
            query_baseline + BUDGET
        );
        assert_eq!(
            governor.in_use_by(MemoryOwner::OutputChannel),
            output_baseline + slot_bytes(CHAN)
        );
        assert_eq!(
            lifecycle.registered_work_count(WorkClass::Reader),
            reader_baseline + 1
        );
        assert_eq!(
            exec.guard.strong_count(),
            guard_strong_baseline.map(|n| n + 1)
        );

        latch.open();

        let result = tokio::time::timeout(Duration::from_secs(10), handle.next_batch())
            .await
            .expect("active cancellation must reach the next traversal checkpoint");
        let error = match result {
            Err(error) => error,
            Ok(Some(_)) => panic!("cancelled active drive unexpectedly published a batch"),
            Ok(None) => panic!("cancelled active drive unexpectedly ended cleanly"),
        };
        assert!(
            !matches!(&error, ServerReadError::Cancelled),
            "active traversal cancellation must not flatten to the executor-origin variant"
        );
        match &error {
            ServerReadError::Query(grax::Error::Exec(grax_query::ExecError::Traverse(source))) => {
                assert_eq!(source.code(), ErrorCode::Cancelled);
                assert_eq!(error.code(), ErrorCode::Cancelled);
            }
            other => panic!("expected nested active traversal cancellation, got {other}"),
        }

        completed_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("the cancelled registered producer reaches its task tail");
        assert_eq!(db.storage().open_read_txn_count(), snapshot_baseline);
        assert_eq!(exec.active_reads(), active_baseline);
        assert_eq!(exec.sem.available_permits(), permit_baseline);
        assert_eq!(exec.read_queue_depth(), queue_baseline);
        assert_eq!(exec.gate.inflight_available(), inflight_baseline);
        assert_eq!(governor.in_use_by(MemoryOwner::Query), query_baseline);
        assert_eq!(
            governor.in_use_by(MemoryOwner::OutputChannel),
            output_baseline
        );
        assert_eq!(exec.guard.strong_count(), guard_strong_baseline);
        assert_eq!(
            lifecycle.registered_work_count(WorkClass::Reader),
            reader_baseline + 1,
            "the completed handle deliberately retains the final registration share"
        );

        drop(handle);
        assert_eq!(
            lifecycle.registered_work_count(WorkClass::Reader),
            reader_baseline,
            "dropping the completed handle releases the final registration share"
        );

        let mut followup = exec
            .execute_read(
                "MATCH (p:Person) RETURN p.age".into(),
                HashMap::new(),
                CancellationToken::new(),
            )
            .await
            .expect("the same executor accepts an ordinary follow-up read");
        arrived_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("the follow-up producer emits its own second latch arrival");
        assert_eq!(drain(&mut followup).await, 3);
        completed_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("the follow-up producer emits its own second completion signal");
        drop(followup);

        assert_eq!(db.storage().open_read_txn_count(), snapshot_baseline);
        assert_eq!(exec.active_reads(), active_baseline);
        assert_eq!(exec.sem.available_permits(), permit_baseline);
        assert_eq!(exec.read_queue_depth(), queue_baseline);
        assert_eq!(exec.gate.inflight_available(), inflight_baseline);
        assert_eq!(governor.in_use_by(MemoryOwner::Query), query_baseline);
        assert_eq!(
            governor.in_use_by(MemoryOwner::OutputChannel),
            output_baseline
        );
        assert_eq!(
            lifecycle.registered_work_count(WorkClass::Reader),
            reader_baseline
        );
        assert_eq!(exec.guard.strong_count(), guard_strong_baseline);

        drop(exec);
        assert!(
            !db.is_serving(),
            "no completed producer retained a serving-claim share"
        );
    }

    // ---- full-channel registered cancellation releases only concretely owned charges -----------

    #[tokio::test]
    async fn full_channel_registered_cancellation_releases_owned_batch_charges() {
        const ROW_COUNT: i64 = 2_049;
        const BUDGET: usize = 4096;
        // Mirrors private `grax_storage::NEIGHBOR_CURSOR_BYTES`; production code cannot import it.
        const EXPECTED_NEIGHBOR_CURSOR_BYTES: usize = 4096;
        const INFLIGHT: usize = 4;
        const CHAN: usize = 1;
        const SLOW_CLIENT_TIMEOUT: Duration = Duration::from_secs(60);
        const FAILSAFE: Duration = Duration::from_secs(5);

        assert!(FAILSAFE < SLOW_CLIENT_TIMEOUT);

        // 22a-s19: a quiesced scheduler config (see 22a-s18's `quiesced_scheduler_config` doc comment),
        // so its idle-tick transient read snapshots cannot land inside this test's own precise
        // `open_read_txn_count()` assertions under ordinary libtest parallelism.
        let db = TemporaryDatabase::create("full-channel-registered-cancel", |path| {
            Database::create_with_scheduler_config(path, quiesced_scheduler_config())
        });
        wait_for_scheduler_idle(&db);
        {
            let w = db.storage().begin_write().expect("begin exact-row seed");
            let person = w.intern_label("Person").expect("intern Person label");
            let age = w.intern_propkey("age").expect("intern age property");
            for value in 0..ROW_COUNT {
                let mut props = PropMap::new();
                props.insert(age, Value::Int(value));
                w.create_node(vec![person], props)
                    .expect("create scalar Person node");
            }
            w.commit().expect("commit exact-row seed");
        }

        let governor = db.governor().clone();
        let lifecycle = Lifecycle::new();
        let (columns_tx, columns_rx) = std::sync::mpsc::channel::<()>();
        let columns_hold = Arc::new(CapLatch::new(columns_tx));
        let _columns_cleanup = OpenLatchOnDrop(Arc::clone(&columns_hold));
        let (full_tx, full_rx) = std::sync::mpsc::channel::<()>();
        let full_channel_hold = Arc::new(CapLatch::new(full_tx));
        let _full_cleanup = OpenLatchOnDrop(Arc::clone(&full_channel_hold));
        let (completed_tx, completed_rx) = std::sync::mpsc::channel::<()>();
        let config = ServerConfig {
            slow_client_timeout: SLOW_CLIENT_TIMEOUT,
            ..cfg(1, INFLIGHT, CHAN, BUDGET)
        };
        let mut exec = ServerReadExecutor::new(db.clone(), &config, claim(&db));
        exec.hook.latch = Some(Arc::clone(&columns_hold));
        exec.hook.full_channel_hold = Some(Arc::clone(&full_channel_hold));
        exec.hook.completed = Some(completed_tx);

        let query_baseline = governor.in_use_by(MemoryOwner::Query);
        let output_baseline = governor.in_use_by(MemoryOwner::OutputChannel);
        let inflight_baseline = exec.gate.inflight_available();
        let queue_baseline = exec.read_queue_depth();
        let active_baseline = exec.active_reads();
        let snapshot_baseline = db.storage().open_read_txn_count();
        let reader_baseline = lifecycle.registered_work_count(WorkClass::Reader);
        let permit_baseline = exec.sem.available_permits();
        let guard_strong_baseline = exec.guard.strong_count();

        assert_eq!(inflight_baseline, INFLIGHT);
        assert_eq!(queue_baseline, 0);
        assert_eq!(active_baseline, 0);
        assert_eq!(reader_baseline, 0);
        assert_eq!(permit_baseline, 1);
        assert!(
            guard_strong_baseline.is_some(),
            "the executor begins with a live serving-claim share"
        );

        let token = CancellationToken::new();
        let (registration, handoff) = lifecycle
            .register_work_with_handoff(WorkKind::StreamingRead, token.clone())
            .expect("register the full-channel streaming read with its real handoff");
        let cancel = registration.cancellation().clone();
        let mut handle = exec
            .execute_read_registered(
                "MATCH (p:Person) RETURN p.age".into(),
                HashMap::new(),
                cancel,
                registration,
                handoff,
            )
            .await
            .expect("columns arrive for the registered full-channel read");
        columns_rx
            .recv_timeout(FAILSAFE)
            .expect("the producer reaches the post-columns latch");

        assert_eq!(db.storage().open_read_txn_count(), snapshot_baseline + 1);
        assert_eq!(exec.active_reads(), active_baseline + 1);
        assert_eq!(exec.sem.available_permits(), 0);
        assert_eq!(exec.read_queue_depth(), queue_baseline);
        assert_eq!(exec.gate.inflight_available(), inflight_baseline - 1);
        assert_eq!(
            governor.in_use_by(MemoryOwner::Query),
            query_baseline + BUDGET
        );
        assert_eq!(
            governor.in_use_by(MemoryOwner::OutputChannel),
            output_baseline + slot_bytes(CHAN),
            "only the capacity-one channel-slot charge exists before materialization"
        );
        assert_eq!(
            lifecycle.registered_work_count(WorkClass::Reader),
            reader_baseline + 1
        );
        assert_eq!(
            exec.guard.strong_count(),
            guard_strong_baseline.map(|n| n + 1)
        );

        columns_hold.open();
        full_rx
            .recv_timeout(FAILSAFE)
            .expect("batch 2 reaches a real Full return behind queued batch 1");

        let held_output = governor.in_use_by(MemoryOwner::OutputChannel);
        assert!(
            held_output > output_baseline + slot_bytes(CHAN),
            "the held Full state owns two charged payload batches plus the slot"
        );
        let assert_held_ledger = || {
            assert_eq!(db.storage().open_read_txn_count(), snapshot_baseline + 1);
            assert_eq!(exec.active_reads(), active_baseline + 1);
            assert_eq!(exec.sem.available_permits(), 0);
            assert_eq!(exec.read_queue_depth(), queue_baseline);
            assert_eq!(exec.gate.inflight_available(), inflight_baseline - 1);
            assert_eq!(
                governor.in_use_by(MemoryOwner::Query),
                query_baseline + BUDGET + EXPECTED_NEIGHBOR_CURSOR_BYTES
            );
            assert_eq!(governor.in_use_by(MemoryOwner::OutputChannel), held_output);
            assert_eq!(
                lifecycle.registered_work_count(WorkClass::Reader),
                reader_baseline + 1
            );
            assert_eq!(
                exec.guard.strong_count(),
                guard_strong_baseline.map(|n| n + 1)
            );
        };
        assert_held_ledger();

        token.cancel();
        assert_held_ledger();

        let cancellation_release_started = Instant::now();
        full_channel_hold.open();
        completed_rx
            .recv_timeout(FAILSAFE)
            .expect("external cancellation releases the Full retry before its slow-client timeout");
        assert!(
            cancellation_release_started.elapsed() < SLOW_CLIENT_TIMEOUT,
            "completion must precede the independent 60-second slow-client timeout"
        );

        let post_producer_output = governor.in_use_by(MemoryOwner::OutputChannel);
        assert_eq!(db.storage().open_read_txn_count(), snapshot_baseline);
        assert_eq!(exec.active_reads(), active_baseline);
        assert_eq!(exec.sem.available_permits(), permit_baseline);
        assert_eq!(exec.read_queue_depth(), queue_baseline);
        assert_eq!(exec.gate.inflight_available(), inflight_baseline - 1);
        // The producer is done, so its query budget is back although the handle is live.
        assert_eq!(governor.in_use_by(MemoryOwner::Query), query_baseline);
        assert_eq!(
            lifecycle.registered_work_count(WorkClass::Reader),
            reader_baseline + 1
        );
        assert_eq!(exec.guard.strong_count(), guard_strong_baseline);
        assert!(
            post_producer_output < held_output,
            "producer completion releases the current unsent payload"
        );
        assert!(
            post_producer_output > output_baseline + slot_bytes(CHAN),
            "the live handle retains the slot and queued payload"
        );

        let batch = match tokio::time::timeout(FAILSAFE, handle.next_batch())
            .await
            .expect("the queued batch receive must not hang")
        {
            Ok(Some(batch)) => batch,
            Ok(None) => panic!("the queued first batch was lost"),
            Err(error) => panic!("terminal arrived before the queued batch: {error}"),
        };
        let queued_payload = batch.reserved_bytes();
        assert!(
            queued_payload > 0,
            "the full scalar batch owns payload bytes"
        );
        let post_receive_output = governor.in_use_by(MemoryOwner::OutputChannel);
        assert_eq!(
            held_output - output_baseline,
            slot_bytes(CHAN) + 2 * queued_payload
        );
        assert_eq!(
            post_producer_output - output_baseline,
            slot_bytes(CHAN) + queued_payload
        );
        assert_eq!(
            post_receive_output - output_baseline,
            slot_bytes(CHAN) + queued_payload,
            "receiving moves the queued payload owner without releasing its charge"
        );

        let error = match tokio::time::timeout(FAILSAFE, handle.next_batch())
            .await
            .expect("the cancellation terminal must not hang")
        {
            Err(error) => error,
            Ok(Some(_)) => panic!("cancelled drive unexpectedly published another batch"),
            Ok(None) => panic!("cancelled drive unexpectedly ended cleanly"),
        };
        assert!(
            !matches!(&error, ServerReadError::Cancelled),
            "non-final cancellation must not flatten to the executor-origin variant"
        );
        match &error {
            ServerReadError::Query(grax::Error::Exec(grax_query::ExecError::Traverse(source))) => {
                assert_eq!(source.code(), ErrorCode::Cancelled);
                assert_eq!(error.code(), ErrorCode::Cancelled);
            }
            other => panic!("expected nested active traversal cancellation, got {other}"),
        }

        assert_eq!(exec.gate.inflight_available(), inflight_baseline);
        assert_eq!(governor.in_use_by(MemoryOwner::Query), query_baseline);
        assert_eq!(
            governor.in_use_by(MemoryOwner::OutputChannel),
            output_baseline + queued_payload,
            "terminal consumption releases both channel-slot shares, not the local batch"
        );
        assert_eq!(
            lifecycle.registered_work_count(WorkClass::Reader),
            reader_baseline + 1,
            "terminal consumption retains the handle's registration share"
        );

        drop(handle);
        assert_eq!(
            lifecycle.registered_work_count(WorkClass::Reader),
            reader_baseline,
            "dropping the handle releases the final registration share"
        );
        assert_eq!(
            governor.in_use_by(MemoryOwner::OutputChannel),
            output_baseline + queued_payload
        );

        drop(batch);
        assert_eq!(
            governor.in_use_by(MemoryOwner::OutputChannel),
            output_baseline,
            "dropping the local RowBatch releases the final payload charge"
        );
        assert_eq!(db.storage().open_read_txn_count(), snapshot_baseline);
        assert_eq!(exec.active_reads(), active_baseline);
        assert_eq!(exec.sem.available_permits(), permit_baseline);
        assert_eq!(exec.read_queue_depth(), queue_baseline);
        assert_eq!(exec.gate.inflight_available(), inflight_baseline);
        assert_eq!(governor.in_use_by(MemoryOwner::Query), query_baseline);
        assert_eq!(
            lifecycle.registered_work_count(WorkClass::Reader),
            reader_baseline
        );
        assert_eq!(exec.guard.strong_count(), guard_strong_baseline);

        let mut followup = exec
            .execute_read(
                "MATCH (p:Person) RETURN p.age".into(),
                HashMap::new(),
                CancellationToken::new(),
            )
            .await
            .expect("the same executor accepts an ordinary follow-up read");
        columns_rx
            .recv_timeout(FAILSAFE)
            .expect("the follow-up producer emits its required post-columns arrival");
        assert_eq!(drain(&mut followup).await, ROW_COUNT as usize);
        completed_rx
            .recv_timeout(FAILSAFE)
            .expect("the follow-up producer reaches its task tail");
        drop(followup);
        while full_rx.try_recv().is_ok() {}

        assert_eq!(db.storage().open_read_txn_count(), snapshot_baseline);
        assert_eq!(exec.active_reads(), active_baseline);
        assert_eq!(exec.sem.available_permits(), permit_baseline);
        assert_eq!(exec.read_queue_depth(), queue_baseline);
        assert_eq!(exec.gate.inflight_available(), inflight_baseline);
        assert_eq!(governor.in_use_by(MemoryOwner::Query), query_baseline);
        assert_eq!(
            governor.in_use_by(MemoryOwner::OutputChannel),
            output_baseline
        );
        assert_eq!(
            lifecycle.registered_work_count(WorkClass::Reader),
            reader_baseline
        );
        assert_eq!(exec.guard.strong_count(), guard_strong_baseline);

        drop(exec);
        assert!(
            !db.is_serving(),
            "no cancelled or follow-up producer retained a serving-claim share"
        );
    }

    // ---- aggregate unwind owner releases in the locked order after a Full-send panic -----------

    #[tokio::test]
    async fn streaming_unwind_owner_releases_in_locked_order_after_batch_send_panic() {
        const ROW_COUNT: i64 = 2_049;
        const BUDGET: usize = 4096;
        // Mirrors private `grax_storage::NEIGHBOR_CURSOR_BYTES`; production code cannot import it.
        const EXPECTED_NEIGHBOR_CURSOR_BYTES: usize = 4096;
        const INFLIGHT: usize = 4;
        const CHAN: usize = 1;
        const SLOW_CLIENT_TIMEOUT: Duration = Duration::from_secs(60);
        const FAILSAFE: Duration = Duration::from_secs(5);

        assert!(FAILSAFE < SLOW_CLIENT_TIMEOUT);

        // 22a-s20: a quiesced scheduler config (see 22a-s18's `quiesced_scheduler_config` doc comment),
        // so its idle-tick transient read snapshots cannot land inside this test's own precise
        // `open_read_txn_count()` assertions under ordinary libtest parallelism.
        let db = TemporaryDatabase::create("streaming-unwind-owner-full-panic", |path| {
            Database::create_with_scheduler_config(path, quiesced_scheduler_config())
        });
        wait_for_scheduler_idle(&db);
        {
            let w = db.storage().begin_write().expect("begin exact-row seed");
            let person = w.intern_label("Person").expect("intern Person label");
            let age = w.intern_propkey("age").expect("intern age property");
            for value in 0..ROW_COUNT {
                let mut props = PropMap::new();
                props.insert(age, Value::Int(value));
                w.create_node(vec![person], props)
                    .expect("create scalar Person node");
            }
            w.commit().expect("commit exact-row seed");
        }

        let governor = db.governor().clone();
        let lifecycle = Lifecycle::new();
        let (columns_tx, columns_rx) = std::sync::mpsc::channel::<()>();
        let columns_hold = Arc::new(CapLatch::new(columns_tx));
        let _columns_cleanup = OpenLatchOnDrop(Arc::clone(&columns_hold));
        let (full_tx, full_rx) = std::sync::mpsc::channel::<()>();
        let full_channel_hold = Arc::new(CapLatch::new(full_tx));
        let _full_cleanup = OpenLatchOnDrop(Arc::clone(&full_channel_hold));
        let (steps_tx, steps_rx) = std::sync::mpsc::channel::<StreamingProducerDropStep>();
        let (completed_tx, completed_rx) = std::sync::mpsc::channel::<()>();
        let config = ServerConfig {
            slow_client_timeout: SLOW_CLIENT_TIMEOUT,
            ..cfg(1, INFLIGHT, CHAN, BUDGET)
        };
        let mut exec = ServerReadExecutor::new(db.clone(), &config, claim(&db));
        exec.hook.latch = Some(Arc::clone(&columns_hold));
        exec.hook.full_channel_hold = Some(Arc::clone(&full_channel_hold));
        exec.hook.streaming_producer_drop_steps = Some(steps_tx);
        exec.hook.completed = Some(completed_tx);
        exec.hook.panic_on_full_channel.store(true, SeqCst);

        let query_baseline = governor.in_use_by(MemoryOwner::Query);
        let output_baseline = governor.in_use_by(MemoryOwner::OutputChannel);
        let inflight_baseline = exec.gate.inflight_available();
        let queue_baseline = exec.read_queue_depth();
        let active_baseline = exec.active_reads();
        let snapshot_baseline = db.storage().open_read_txn_count();
        let reader_baseline = lifecycle.registered_work_count(WorkClass::Reader);
        let permit_baseline = exec.sem.available_permits();
        let guard_strong_baseline = exec.guard.strong_count();

        assert_eq!(inflight_baseline, INFLIGHT);
        assert_eq!(queue_baseline, 0);
        assert_eq!(active_baseline, 0);
        assert_eq!(reader_baseline, 0);
        assert_eq!(permit_baseline, 1);
        assert!(
            guard_strong_baseline.is_some(),
            "the executor begins with a live serving-claim share"
        );

        let token = CancellationToken::new();
        let (registration, handoff) = lifecycle
            .register_work_with_handoff(WorkKind::StreamingRead, token.clone())
            .expect("register the aggregate-owner streaming read with its real handoff");
        let cancel = registration.cancellation().clone();
        let mut handle = exec
            .execute_read_registered(
                "MATCH (p:Person) RETURN p.age".into(),
                HashMap::new(),
                cancel,
                registration,
                handoff,
            )
            .await
            .expect("columns arrive for the registered aggregate-owner read");
        columns_rx
            .recv_timeout(FAILSAFE)
            .expect("the producer reaches the post-columns latch");

        assert_eq!(db.storage().open_read_txn_count(), snapshot_baseline + 1);
        assert_eq!(exec.active_reads(), active_baseline + 1);
        assert_eq!(exec.sem.available_permits(), 0);
        assert_eq!(exec.read_queue_depth(), queue_baseline);
        assert_eq!(exec.gate.inflight_available(), inflight_baseline - 1);
        assert_eq!(
            governor.in_use_by(MemoryOwner::Query),
            query_baseline + BUDGET
        );
        assert_eq!(
            governor.in_use_by(MemoryOwner::OutputChannel),
            output_baseline + slot_bytes(CHAN),
            "only the capacity-one channel-slot charge exists before materialization"
        );
        assert_eq!(
            lifecycle.registered_work_count(WorkClass::Reader),
            reader_baseline + 1
        );
        assert_eq!(
            exec.guard.strong_count(),
            guard_strong_baseline.map(|n| n + 1)
        );

        columns_hold.open();
        full_rx
            .recv_timeout(FAILSAFE)
            .expect("batch 2 reaches a real Full return behind queued batch 1");

        let held_output = governor.in_use_by(MemoryOwner::OutputChannel);
        assert!(
            held_output > output_baseline + slot_bytes(CHAN),
            "the held Full state owns two charged payload batches plus the slot"
        );
        assert_eq!(db.storage().open_read_txn_count(), snapshot_baseline + 1);
        assert_eq!(exec.active_reads(), active_baseline + 1);
        assert_eq!(exec.sem.available_permits(), 0);
        assert_eq!(exec.read_queue_depth(), queue_baseline);
        assert_eq!(exec.gate.inflight_available(), inflight_baseline - 1);
        assert_eq!(
            governor.in_use_by(MemoryOwner::Query),
            query_baseline + BUDGET + EXPECTED_NEIGHBOR_CURSOR_BYTES
        );
        assert_eq!(
            lifecycle.registered_work_count(WorkClass::Reader),
            reader_baseline + 1
        );
        assert_eq!(
            exec.guard.strong_count(),
            guard_strong_baseline.map(|n| n + 1)
        );
        assert!(
            !token.is_cancelled(),
            "the Full-send panic is forced without external cancellation"
        );

        full_channel_hold.open();

        let mut observed_steps = Vec::new();
        loop {
            let step = steps_rx
                .recv_timeout(FAILSAFE)
                .expect("the producer emits every aggregate release step");
            observed_steps.push(step);
            if step == StreamingProducerDropStep::ProducerRegistrationDropped {
                break;
            }
        }
        assert_eq!(
            observed_steps,
            vec![
                StreamingProducerDropStep::DriveLocalsDropped,
                StreamingProducerDropStep::RowSenderDropped,
                StreamingProducerDropStep::SenderSlotShareDropped,
                StreamingProducerDropStep::SnapshotDropped,
                StreamingProducerDropStep::BackendCloneDropped,
                StreamingProducerDropStep::ExecutionPermitDropped,
                StreamingProducerDropStep::TerminalPublished,
                StreamingProducerDropStep::ServingClaimDropped,
                StreamingProducerDropStep::ProducerRegistrationDropped,
            ]
        );
        completed_rx
            .recv_timeout(FAILSAFE)
            .expect("completion follows producer registration drop");

        let post_producer_output = governor.in_use_by(MemoryOwner::OutputChannel);
        assert_eq!(db.storage().open_read_txn_count(), snapshot_baseline);
        assert_eq!(exec.active_reads(), active_baseline);
        assert_eq!(exec.sem.available_permits(), permit_baseline);
        assert_eq!(exec.read_queue_depth(), queue_baseline);
        assert_eq!(exec.gate.inflight_available(), inflight_baseline - 1);
        // The producer is done, so its query budget is back although the handle is live.
        assert_eq!(governor.in_use_by(MemoryOwner::Query), query_baseline);
        assert_eq!(
            lifecycle.registered_work_count(WorkClass::Reader),
            reader_baseline + 1,
            "the handle and queued batch remain registered after the producer drops"
        );
        assert_eq!(exec.guard.strong_count(), guard_strong_baseline);
        assert!(
            post_producer_output < held_output,
            "producer completion releases the current unsent payload"
        );
        assert!(
            post_producer_output > output_baseline + slot_bytes(CHAN),
            "the live handle retains the slot and queued payload"
        );
        assert!(matches!(
            steps_rx.try_recv(),
            Err(std::sync::mpsc::TryRecvError::Empty)
        ));

        let batch = match tokio::time::timeout(FAILSAFE, handle.next_batch())
            .await
            .expect("the queued batch receive must not hang")
        {
            Ok(Some(batch)) => batch,
            Ok(None) => panic!("the queued first batch was lost"),
            Err(error) => panic!("terminal arrived before the queued batch: {error}"),
        };
        let queued_payload = batch.reserved_bytes();
        assert!(
            queued_payload > 0,
            "the full scalar batch owns payload bytes"
        );
        let post_receive_output = governor.in_use_by(MemoryOwner::OutputChannel);
        assert_eq!(
            held_output - output_baseline,
            slot_bytes(CHAN) + 2 * queued_payload
        );
        assert_eq!(
            post_producer_output - output_baseline,
            slot_bytes(CHAN) + queued_payload
        );
        assert_eq!(
            post_receive_output - output_baseline,
            slot_bytes(CHAN) + queued_payload,
            "receiving moves the queued payload owner without releasing its charge"
        );

        let error = match tokio::time::timeout(FAILSAFE, handle.next_batch())
            .await
            .expect("the panic terminal must not hang")
        {
            Err(error) => error,
            Ok(Some(_)) => panic!("panicked drive unexpectedly published another batch"),
            Ok(None) => panic!("panicked drive unexpectedly ended cleanly"),
        };
        assert!(matches!(&error, ServerReadError::Panicked));
        assert_eq!(error.code(), ErrorCode::InternalError);

        assert_eq!(exec.gate.inflight_available(), inflight_baseline);
        assert_eq!(governor.in_use_by(MemoryOwner::Query), query_baseline);
        assert_eq!(
            governor.in_use_by(MemoryOwner::OutputChannel),
            output_baseline + queued_payload,
            "terminal consumption releases both channel-slot shares, not the local batch"
        );
        assert_eq!(
            lifecycle.registered_work_count(WorkClass::Reader),
            reader_baseline + 1,
            "terminal consumption retains the handle's registration share"
        );

        drop(handle);
        assert_eq!(
            lifecycle.registered_work_count(WorkClass::Reader),
            reader_baseline,
            "dropping the handle releases the final registration share"
        );
        assert_eq!(
            governor.in_use_by(MemoryOwner::OutputChannel),
            output_baseline + queued_payload
        );

        drop(batch);
        assert_eq!(
            governor.in_use_by(MemoryOwner::OutputChannel),
            output_baseline,
            "dropping the local RowBatch releases the final payload charge"
        );
        assert_eq!(db.storage().open_read_txn_count(), snapshot_baseline);
        assert_eq!(exec.active_reads(), active_baseline);
        assert_eq!(exec.sem.available_permits(), permit_baseline);
        assert_eq!(exec.read_queue_depth(), queue_baseline);
        assert_eq!(exec.gate.inflight_available(), inflight_baseline);
        assert_eq!(governor.in_use_by(MemoryOwner::Query), query_baseline);
        assert_eq!(
            lifecycle.registered_work_count(WorkClass::Reader),
            reader_baseline
        );
        assert_eq!(exec.guard.strong_count(), guard_strong_baseline);

        exec.hook.latch = None;
        exec.hook.full_channel_hold = None;
        exec.hook.streaming_producer_drop_steps = None;
        let mut followup = exec
            .execute_read(
                "MATCH (p:Person) RETURN p.age".into(),
                HashMap::new(),
                CancellationToken::new(),
            )
            .await
            .expect("the same executor accepts an ordinary follow-up read");
        assert_eq!(drain(&mut followup).await, ROW_COUNT as usize);
        completed_rx
            .recv_timeout(FAILSAFE)
            .expect("the follow-up producer reaches its task tail");
        drop(followup);

        assert_eq!(db.storage().open_read_txn_count(), snapshot_baseline);
        assert_eq!(exec.active_reads(), active_baseline);
        assert_eq!(exec.sem.available_permits(), permit_baseline);
        assert_eq!(exec.read_queue_depth(), queue_baseline);
        assert_eq!(exec.gate.inflight_available(), inflight_baseline);
        assert_eq!(governor.in_use_by(MemoryOwner::Query), query_baseline);
        assert_eq!(
            governor.in_use_by(MemoryOwner::OutputChannel),
            output_baseline
        );
        assert_eq!(
            lifecycle.registered_work_count(WorkClass::Reader),
            reader_baseline
        );
        assert_eq!(exec.guard.strong_count(), guard_strong_baseline);

        drop(exec);
        assert!(
            !db.is_serving(),
            "no panicked or follow-up producer retained a serving-claim share"
        );
    }

    // ---- 20.3-Q12: DispatchReadUnwindOwner releases in the locked order after a prepared-snapshot
    // panic ------------------------------------------------------------------------------------------

    /// A registered ReadDispatch, cancelled AFTER it has already crossed
    /// the real spawn
    /// boundary and prepared a genuinely live counted snapshot, still ignores that post-spawn
    /// cancellation, and a caught panic while that snapshot is live releases every task-owned resource
    /// in the exact locked order (registration physically last), surfacing to the caller a typed
    /// `ServerReadError::Panicked`/`ErrorCode::InternalError` — never `Cancelled`, never a broken-sender
    /// `Internal`. A fresh registered ReadDispatch on the same executor afterward proves no leak/poison.
    #[tokio::test]
    async fn dispatch_read_unwind_owner_releases_in_locked_order_after_prepared_snapshot_panic() {
        const INFLIGHT: usize = 4;
        const CHAN: usize = 8;
        const BUDGET: usize = 4096;
        const FAILSAFE: Duration = Duration::from_secs(5);

        let db = seeded_db("dispatch-unwind-owner-panic");
        let governor = db.governor().clone();
        let lifecycle = Lifecycle::new();

        let (prep_tx, prep_rx) = std::sync::mpsc::channel::<()>();
        let prep_hold = Arc::new(CapLatch::new(prep_tx));
        let _prep_cleanup = OpenLatchOnDrop(Arc::clone(&prep_hold));
        let (steps_tx, steps_rx) = std::sync::mpsc::channel::<DispatchReadDropStep>();
        let (completed_tx, completed_rx) = std::sync::mpsc::channel::<()>();

        let mut exec = executor_cfg(&db, 1, INFLIGHT, CHAN, BUDGET);
        exec.hook.dispatch_after_prepare_hold = Some(Arc::clone(&prep_hold));
        exec.hook.dispatch_read_drop_steps = Some(steps_tx);
        exec.hook.dispatch_completed = Some(completed_tx);
        exec.hook.panic_after_dispatch_prepare.store(true, SeqCst);

        let query_baseline = governor.in_use_by(MemoryOwner::Query);
        let output_baseline = governor.in_use_by(MemoryOwner::OutputChannel);
        let inflight_baseline = exec.gate.inflight_available();
        let queue_baseline = exec.read_queue_depth();
        let active_baseline = exec.active_reads();
        let snapshot_baseline = db.storage().open_read_txn_count();
        let reader_baseline = lifecycle.registered_work_count(WorkClass::Reader);
        let permit_baseline = exec.sem.available_permits();
        let guard_strong_baseline = exec.guard.strong_count();

        assert_eq!(inflight_baseline, INFLIGHT);
        assert_eq!(queue_baseline, 0);
        assert_eq!(active_baseline, 0);
        assert_eq!(reader_baseline, 0);
        assert_eq!(permit_baseline, 1);

        let token = CancellationToken::new();
        let (registration, handoff) = lifecycle
            .register_work_with_handoff(WorkKind::ReadDispatch, token.clone())
            .expect("register the ReadDispatch with its real handoff");
        let parsed =
            parse_statement("EXPLAIN MATCH (p:Person) RETURN p.age").expect("parse EXPLAIN");

        // Retain the original dispatch future so the final assertions can await its actual returned `Result` — never a
        // detached/replaced future.
        let mut dispatch_future = Box::pin(exec.execute_dispatch_read_parsed_registered(
            "EXPLAIN MATCH (p:Person) RETURN p.age".into(),
            parsed,
            HashMap::new(),
            None,
            None,
            registration,
            handoff,
        ));
        assert!(
            poll_once(&mut dispatch_future).is_pending(),
            "the dispatch future is pending while the task is parked at the post-prepare hold"
        );
        prep_rx
            .recv_timeout(FAILSAFE)
            .expect("the task reaches the post-prepare hold with a real live snapshot");

        // The canonical dispatch engine — not a fake transaction — owns exactly one live counted
        // snapshot, and the whole admission bundle + execution permit + serving claim + registration
        // remain charged.
        assert_eq!(db.storage().open_read_txn_count(), snapshot_baseline + 1);
        assert_eq!(exec.active_reads(), active_baseline + 1);
        assert_eq!(exec.gate.inflight_available(), inflight_baseline - 1);
        assert_eq!(exec.read_queue_depth(), queue_baseline);
        assert_eq!(exec.sem.available_permits(), 0);
        assert_eq!(
            governor.in_use_by(MemoryOwner::Query),
            query_baseline + BUDGET
        );
        assert_eq!(
            governor.in_use_by(MemoryOwner::OutputChannel),
            output_baseline + slot_bytes(CHAN)
        );
        assert_eq!(
            lifecycle.registered_work_count(WorkClass::Reader),
            reader_baseline + 1
        );
        assert_eq!(
            exec.guard.strong_count(),
            guard_strong_baseline.map(|n| n + 1)
        );

        // Cancel the exact registered token AFTER spawn: ReadDispatch is uncancellable past this point,
        // so this must neither release the owner nor produce a `Cancelled` terminal. Reassert EVERY
        // held value from the arrange step: the complete owner remains charged, not merely the
        // snapshot/active-count/registration subset.
        token.cancel();
        assert!(
            poll_once(&mut dispatch_future).is_pending(),
            "post-spawn cancellation does not resolve the caller future"
        );
        assert_eq!(db.storage().open_read_txn_count(), snapshot_baseline + 1);
        assert_eq!(exec.active_reads(), active_baseline + 1);
        assert_eq!(exec.gate.inflight_available(), inflight_baseline - 1);
        assert_eq!(exec.read_queue_depth(), queue_baseline);
        assert_eq!(exec.sem.available_permits(), 0);
        assert_eq!(
            governor.in_use_by(MemoryOwner::Query),
            query_baseline + BUDGET
        );
        assert_eq!(
            governor.in_use_by(MemoryOwner::OutputChannel),
            output_baseline + slot_bytes(CHAN)
        );
        assert_eq!(
            lifecycle.registered_work_count(WorkClass::Reader),
            reader_baseline + 1
        );
        assert_eq!(
            exec.guard.strong_count(),
            guard_strong_baseline.map(|n| n + 1)
        );

        // Open the hold: the armed one-shot panics while the opaque dispatched value still owns the
        // counted snapshot.
        prep_hold.open();

        let error = match dispatch_future.await {
            Ok(_) => panic!("the prepared-snapshot panic must reach the caller as an error"),
            Err(error) => error,
        };
        assert!(matches!(error, ServerReadError::Panicked));
        assert_eq!(error.code(), ErrorCode::InternalError);

        let mut observed_steps = Vec::new();
        loop {
            let step = steps_rx
                .recv_timeout(FAILSAFE)
                .expect("the task emits every aggregate release step");
            observed_steps.push(step);
            if step == DispatchReadDropStep::RegistrationDropped {
                break;
            }
        }
        assert_eq!(
            observed_steps,
            vec![
                DispatchReadDropStep::DispatchLocalsDropped,
                DispatchReadDropStep::AdmissionDropped,
                DispatchReadDropStep::BackendCloneDropped,
                DispatchReadDropStep::ExecutionPermitDropped,
                DispatchReadDropStep::TerminalPublished,
                DispatchReadDropStep::ServingClaimDropped,
                DispatchReadDropStep::RegistrationDropped,
            ]
        );
        completed_rx
            .recv_timeout(FAILSAFE)
            .expect("completion follows the registration drop");
        // No duplicate/extra step follows the locked seven-step trace.
        assert!(matches!(
            steps_rx.try_recv(),
            Err(std::sync::mpsc::TryRecvError::Empty)
        ));

        // Every baseline is restored exactly: no open snapshot, admission charge, permit, active count,
        // queue entry, serving share, or Reader registration remains.
        assert_eq!(db.storage().open_read_txn_count(), snapshot_baseline);
        assert_eq!(exec.active_reads(), active_baseline);
        assert_eq!(exec.sem.available_permits(), permit_baseline);
        assert_eq!(exec.read_queue_depth(), queue_baseline);
        assert_eq!(exec.gate.inflight_available(), inflight_baseline);
        assert_eq!(governor.in_use_by(MemoryOwner::Query), query_baseline);
        assert_eq!(
            governor.in_use_by(MemoryOwner::OutputChannel),
            output_baseline
        );
        assert_eq!(
            lifecycle.registered_work_count(WorkClass::Reader),
            reader_baseline
        );
        assert_eq!(exec.guard.strong_count(), guard_strong_baseline);

        // Prove the one-shot fault and owner cleanup neither leak nor poison the executor: a fresh
        // registered ReadDispatch on the SAME executor still succeeds and leaves no residual
        // registration. Clear the one-test-only hold AND step sender before reuse, so the
        // follow-up task's real release trace is never mixed into `steps_rx`.
        exec.hook.dispatch_after_prepare_hold = None;
        exec.hook.panic_after_dispatch_prepare.store(false, SeqCst);
        exec.hook.dispatch_read_drop_steps = None;
        let (follow_completed_tx, follow_completed_rx) = std::sync::mpsc::channel::<()>();
        exec.hook.dispatch_completed = Some(follow_completed_tx);
        let follow_token = CancellationToken::new();
        let (follow_registration, follow_handoff) = lifecycle
            .register_work_with_handoff(WorkKind::ReadDispatch, follow_token.clone())
            .expect("register the follow-up ReadDispatch");
        let follow_parsed = parse_statement("EXPLAIN MATCH (p:Person) RETURN p.age")
            .expect("parse follow-up EXPLAIN");
        exec.execute_dispatch_read_parsed_registered(
            "EXPLAIN MATCH (p:Person) RETURN p.age".into(),
            follow_parsed,
            HashMap::new(),
            None,
            None,
            follow_registration,
            follow_handoff,
        )
        .await
        .expect("a fresh ReadDispatch succeeds after the one-shot fault");
        follow_completed_rx
            .recv_timeout(FAILSAFE)
            .expect("the follow-up task completes");
        assert_eq!(
            lifecycle.registered_work_count(WorkClass::Reader),
            reader_baseline,
            "the follow-up read leaves no residual Reader registration"
        );
    }

    // ---- a queued read holds NO snapshot lease (snapshot opens only after the permit) -----------

    #[tokio::test]
    async fn queued_read_holds_no_snapshot_lease() {
        queued_read_opens_no_snapshot().await;
    }

    pub(crate) async fn queued_read_opens_no_snapshot() {
        let db = seeded_db("queued-no-snapshot");
        let baseline = db.storage().open_read_txn_count();
        let (atx, arx) = std::sync::mpsc::channel::<()>();
        let latch = Arc::new(CapLatch::new(atx));
        let mut exec = executor_cfg(&db, 1, 8, 8, 4096);
        exec.hook.latch = Some(Arc::clone(&latch));
        let src = "MATCH (p:Person) RETURN p.age";

        // r0 holds the only execution permit + its snapshot (parked at the latch).
        let mut h0 = exec
            .execute_read(src.into(), HashMap::new(), CancellationToken::new())
            .await
            .unwrap();
        arx.recv().unwrap();
        assert_eq!(
            db.storage().open_read_txn_count(),
            baseline + 1,
            "one active snapshot"
        );

        // A queued read: admitted (inflight + memory), polled to Pending on the execution permit — it
        // has opened NO snapshot (the snapshot opens only inside the spawn_blocking task, after the
        // permit). Directly poll to Pending, never sample-until-changed.
        let mut queued =
            Box::pin(exec.execute_read(src.into(), HashMap::new(), CancellationToken::new()));
        assert!(poll_once(&mut queued).is_pending());
        assert_eq!(exec.read_queue_depth(), 1, "one queued read");
        assert_eq!(
            db.storage().open_read_txn_count(),
            baseline + 1,
            "the queued read holds NO snapshot (delta == active permits == 1)"
        );

        latch.open();
        drop(queued);
        assert_eq!(drain(&mut h0).await, 3);
        assert_eq!(db.storage().open_read_txn_count(), baseline);
    }

    // ---- terminal CONSUMPTION releases admission capacity (before handle drop, PR-1) -----------

    #[tokio::test]
    async fn terminal_consumption_releases_admission_capacity_before_handle_drop() {
        const INFLIGHT: usize = 1;
        let db = seeded_db("terminal-release");
        let gov = db.governor().clone();
        let q_base = gov.in_use_by(MemoryOwner::Query);
        let exec = executor_cfg(&db, 8, INFLIGHT, 8, 4096);
        let src = "MATCH (p:Person) RETURN p.age";

        // r0 runs; DRAIN it to terminal Done but KEEP the handle alive.
        let mut h0 = exec
            .execute_read(src.into(), HashMap::new(), CancellationToken::new())
            .await
            .unwrap();
        assert_eq!(drain(&mut h0).await, 3); // consumes the terminal → lease released

        // Inflight slot recovered on terminal consumption, with h0 STILL alive; the budget went back
        // with the execution permit.
        assert_eq!(
            exec.gate.inflight_available(),
            INFLIGHT,
            "inflight slot freed on terminal consumption, not on handle drop"
        );
        assert_eq!(
            gov.in_use_by(MemoryOwner::Query),
            q_base,
            "no Query floor is held once the result is consumed"
        );

        // A follow-up read admits into the freed slot while h0 is still alive.
        let mut h1 = exec
            .execute_read(src.into(), HashMap::new(), CancellationToken::new())
            .await
            .expect("follow-up admits into the freed inflight slot while h0 is alive");
        assert_eq!(drain(&mut h1).await, 3);
        drop(h0);
    }

    // ---- channel-slot reservation held while EITHER endpoint is alive (PR-4) --------------------

    #[tokio::test]
    async fn channel_slot_reservation_held_while_sender_endpoint_alive() {
        const CHAN: usize = 8;
        let db = seeded_db("endpoints-tx");
        let gov = db.governor().clone();
        let oc_base = gov.in_use_by(MemoryOwner::OutputChannel);
        let (atx, arx) = std::sync::mpsc::channel::<()>();
        let latch = Arc::new(CapLatch::new(atx));
        let (ctx, crx) = std::sync::mpsc::channel::<()>();
        let mut exec = executor_cfg(&db, 8, 8, CHAN, 4096);
        exec.hook.latch = Some(Arc::clone(&latch));
        exec.hook.completed = Some(ctx);

        // Drop the handle while the drive is parked at the latch (the aggregate's sender share is live
        // and borrowed by the sink).
        let h = exec
            .execute_read(
                "MATCH (p:Person) RETURN p.age".into(),
                HashMap::new(),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        arx.recv().unwrap();
        assert_eq!(
            gov.in_use_by(MemoryOwner::OutputChannel) - oc_base,
            slot_bytes(CHAN),
            "the channel-slot charge is reserved (pre-batch, no payload)"
        );
        drop(h); // receiver share gone; aggregate sender share still alive at the latch
        assert_eq!(
            gov.in_use_by(MemoryOwner::OutputChannel) - oc_base,
            slot_bytes(CHAN),
            "the sender endpoint keeps the channel-slot charge after the handle drops"
        );
        latch.open();
        crx.recv().unwrap(); // the task finishes → its sender share drops
        assert_eq!(
            gov.in_use_by(MemoryOwner::OutputChannel),
            oc_base,
            "the charge releases only once BOTH endpoints are gone"
        );
    }

    #[tokio::test]
    async fn channel_slot_reservation_held_by_receiver_until_terminal_consumed() {
        const CHAN: usize = 8;
        let db = seeded_db("endpoints-rx");
        let gov = db.governor().clone();
        let oc_base = gov.in_use_by(MemoryOwner::OutputChannel);
        let (ctx, crx) = std::sync::mpsc::channel::<()>();
        let mut exec = executor_cfg(&db, 8, 8, CHAN, 4096);
        exec.hook.completed = Some(ctx);

        // An EMPTY result (0 batches → no payload muddies the OutputChannel charge). No latch: the drive
        // finishes (its sender share drops), but keep the handle UNDRAINED.
        let mut h = exec
            .execute_read(
                "MATCH (p:Person) WHERE p.age > 1000 RETURN p.age".into(),
                HashMap::new(),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        crx.recv().unwrap(); // the task has fully finished → the sender share is gone
        assert_eq!(
            gov.in_use_by(MemoryOwner::OutputChannel) - oc_base,
            slot_bytes(CHAN),
            "the receiver endpoint keeps the charge after the task finished (handle undrained)"
        );
        // Consume the terminal → the receiver share drops → the charge releases.
        assert_eq!(drain(&mut h).await, 0, "the query is empty");
        assert_eq!(
            gov.in_use_by(MemoryOwner::OutputChannel),
            oc_base,
            "released on terminal consumption"
        );
    }

    // ---- admission-time memory refusals are typed ResourceLimit and roll back -------------------

    #[tokio::test]
    async fn admission_reservation_refusals_are_typed_and_roll_back() {
        memory_refusal_rolls_back_with_worker_available().await;
    }

    pub(crate) async fn memory_refusal_rolls_back_with_worker_available() {
        const BUDGET: usize = 64 * 1024;
        const CHAN: usize = 8;
        let db = seeded_db("mem-refuse");
        let gov = db.governor().clone();
        let mut exec = executor_cfg(&db, 8, 8, CHAN, BUDGET);
        // `permit_acquisitions` increments exactly at `acquire_execution_permit`'s own success point,
        // so an unchanged count directly witnesses "no worker permit was acquired" — unlike a
        // downstream drive-start signal, this cannot be fooled by a hypothetical future path that
        // acquired-then-released the permit before ever reaching the blocking-task drive.
        let permit_acquisitions = Arc::new(AtomicUsize::new(0));
        exec.hook.permit_acquisitions = Some(Arc::clone(&permit_acquisitions));
        let src = "MATCH (p:Person) RETURN p.age";

        // (a) The admission reservation (OutputChannel) refused: one byte short of the channel slots.
        let free = gov.cap() - gov.in_use();
        let hog = gov
            .try_reserve(MemoryOwner::Logging, free - (slot_bytes(CHAN) - 1))
            .unwrap();
        let q_base = gov.in_use_by(MemoryOwner::Query);
        assert_eq!(
            exec.gate.inflight_available(),
            8,
            "an admission slot is available before the memory-governed refusal"
        );
        assert_eq!(
            exec.sem.available_permits(),
            8,
            "an execution-worker permit is available before the memory-governed refusal"
        );
        let err = exec
            .execute_read(src.into(), HashMap::new(), CancellationToken::new())
            .await
            .err()
            .unwrap();
        match &err {
            ServerReadError::Resource(rl) => assert_eq!(err.code(), rl.code(), "code delegates"),
            other => panic!("expected Resource, got {other:?}"),
        }
        assert_eq!(
            gov.in_use_by(MemoryOwner::Query),
            q_base,
            "no Query reservation taken on the first-refusal path"
        );
        assert_eq!(
            exec.gate.inflight_available(),
            8,
            "the inflight slot rolled back"
        );
        assert_eq!(
            exec.sem.available_permits(),
            8,
            "the execution-worker permit was never touched by the memory-governed refusal"
        );
        assert_eq!(
            permit_acquisitions.load(std::sync::atomic::Ordering::SeqCst),
            0,
            "no execution-worker permit was ever acquired during the memory-governed refusal"
        );
        drop(hog);

        // (b) The query budget refused at the execution slot: leave BUDGET..(BUDGET+slot) free, so the
        //     slot reservation succeeds and only the budget fails — proving the slots roll back.
        let free = gov.cap() - gov.in_use();
        let slot = slot_bytes(CHAN);
        let hog = gov
            .try_reserve(MemoryOwner::Logging, free - (BUDGET + slot - 1))
            .unwrap();
        let q_base = gov.in_use_by(MemoryOwner::Query);
        let oc_base = gov.in_use_by(MemoryOwner::OutputChannel);
        assert_eq!(
            exec.gate.inflight_available(),
            8,
            "an admission slot is available before the memory-governed refusal"
        );
        assert_eq!(
            exec.sem.available_permits(),
            8,
            "an execution-worker permit is available before the memory-governed refusal"
        );
        let err = exec
            .execute_read(src.into(), HashMap::new(), CancellationToken::new())
            .await
            .err()
            .unwrap();
        assert!(matches!(err, ServerReadError::Resource(_)), "got {err:?}");
        assert_eq!(
            gov.in_use_by(MemoryOwner::Query),
            q_base,
            "a refused query budget leaves nothing charged"
        );
        assert_eq!(
            exec.sem.available_permits(),
            8,
            "the execution-worker permit came back after the memory-governed refusal"
        );
        assert_eq!(
            permit_acquisitions.load(std::sync::atomic::Ordering::SeqCst),
            0,
            "no read got past its execution slot during the memory-governed refusals"
        );
        assert_eq!(
            gov.in_use_by(MemoryOwner::OutputChannel),
            oc_base,
            "the slot reservation rolled back"
        );
        assert_eq!(
            exec.gate.inflight_available(),
            8,
            "the inflight slot rolled back"
        );
        drop(hog);
    }

    // ---- the channel-slot size overflow is typed and rolls back ---------------------------------

    #[tokio::test]
    async fn channel_slot_overflow_is_typed_and_rolls_back() {
        let db = seeded_db("overflow");
        let gov = db.governor().clone();
        let q_base = gov.in_use_by(MemoryOwner::Query);
        // A capacity that overflows `capacity * size_of::<ServerReadMessage>()` (admit rejects it before
        // any channel is constructed, so no tokio panic).
        let cap_overflow = (usize::MAX / std::mem::size_of::<ServerReadMessage>()) + 1;
        let exec = executor_cfg(&db, 8, 8, cap_overflow, 4096);
        let err = exec
            .execute_read(
                "MATCH (p:Person) RETURN p.age".into(),
                HashMap::new(),
                CancellationToken::new(),
            )
            .await
            .err()
            .unwrap();
        assert!(
            matches!(err, ServerReadError::ArithmeticOverflow),
            "got {err:?}"
        );
        assert_eq!(err.code(), ErrorCode::ArithmeticOverflow);
        assert_eq!(
            gov.in_use_by(MemoryOwner::Query),
            q_base,
            "the Query reservation rolled back on overflow"
        );
        assert_eq!(
            exec.gate.inflight_available(),
            8,
            "the inflight slot rolled back on overflow"
        );
    }

    // ---- a drive panic through admission releases ALL resources and leaves the queue usable ------

    #[tokio::test]
    async fn drive_panic_through_admission_releases_all_and_stays_usable() {
        let db = seeded_db("panic-admit");
        let gov = db.governor().clone();
        let q_base = gov.in_use_by(MemoryOwner::Query);
        let oc_base = gov.in_use_by(MemoryOwner::OutputChannel);
        let exec = executor_cfg(&db, 4, 4, 8, 4096);
        exec.hook.panic_after_columns.store(true, SeqCst);

        let mut h = exec
            .execute_read(
                "MATCH (p:Person) RETURN p.age".into(),
                HashMap::new(),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        match h.next_batch().await {
            Err(ServerReadError::Panicked) => {}
            Err(e) => panic!("expected Panicked, got a different error: {e}"),
            Ok(Some(_)) => panic!("expected the panic, not a batch"),
            Ok(None) => panic!("a panic must not surface as a clean end-of-stream"),
        }

        // Inflight + Query + channel-slot all return to baseline; the queue is usable; a follow-up runs.
        assert_eq!(
            exec.gate.inflight_available(),
            4,
            "the inflight slot returned after the panic"
        );
        assert_eq!(exec.read_queue_depth(), 0);
        assert_eq!(gov.in_use_by(MemoryOwner::Query), q_base);
        assert_eq!(gov.in_use_by(MemoryOwner::OutputChannel), oc_base);
        let mut ok = exec
            .execute_read(
                "MATCH (p:Person) RETURN p.age".into(),
                HashMap::new(),
                CancellationToken::new(),
            )
            .await
            .expect("the executor survives a drive panic through admission");
        assert_eq!(drain(&mut ok).await, 3);
    }

    // ---- a pre-columns query error (StorageBusy) through admission rolls back all resources ------

    #[tokio::test]
    async fn query_error_through_admission_rolls_back() {
        let limits = grax::WriteLimits {
            max_open_read_txns: 1,
            ..grax::WriteLimits::default()
        };
        let db = TemporaryDatabase::create("query-err-admit", |path| {
            let storage = grax_storage::Database::create_with_limits(path, limits)?;
            Database::from_storage_with_scheduler_config_for_test(
                storage,
                quiesced_scheduler_config(),
            )
        });
        // The single read slot must not be taken by the scheduler's first tick.
        wait_for_scheduler_idle(&db);
        seed(&db);
        let gov = db.governor().clone();
        let q_base = gov.in_use_by(MemoryOwner::Query);
        let exec = executor_cfg(&db, 1, 4, 8, 4096);

        // An embedded lease saturates the ONE storage read slot → the server read passes admission but
        // its post-permit begin_read hits the cap → terminal StorageBusy (a pre-columns error).
        let embedded = db.begin_read().unwrap();
        let err = exec
            .execute_read(
                "MATCH (p:Person) RETURN p.age".into(),
                HashMap::new(),
                CancellationToken::new(),
            )
            .await
            .err()
            .unwrap();
        assert!(matches!(err, ServerReadError::StorageBusy), "got {err:?}");
        // All admission resources rolled back on the pre-columns terminal path.
        assert_eq!(
            exec.gate.inflight_available(),
            4,
            "the inflight slot rolled back"
        );
        assert_eq!(exec.read_queue_depth(), 0);
        assert_eq!(
            gov.in_use_by(MemoryOwner::Query),
            q_base,
            "the Query reservation rolled back"
        );

        drop(embedded);
        let mut ok = exec
            .execute_read(
                "MATCH (p:Person) RETURN p.age".into(),
                HashMap::new(),
                CancellationToken::new(),
            )
            .await
            .expect("a read succeeds once the storage slot frees");
        assert_eq!(drain(&mut ok).await, 3);
    }

    // ---- active_reads / read_queue_depth stay DISJOINT across the tokio permit handoff -----------
    // (Whole-Slice-10 review finding #1.)

    #[tokio::test]
    async fn active_and_queued_counters_are_disjoint_across_the_permit_handoff() {
        let db = seeded_db("handoff");
        let (atx, arx) = std::sync::mpsc::channel::<()>();
        let latch = Arc::new(CapLatch::new(atx));
        let (ctx, crx) = std::sync::mpsc::channel::<()>();
        let mut exec = executor_cfg(&db, 1, 8, 8, 4096); // concurrency 1
        exec.hook.latch = Some(Arc::clone(&latch));
        exec.hook.completed = Some(ctx);
        let src = "MATCH (p:Person) RETURN p.age";

        // A acquires the only execution permit and parks in-drive.
        let mut a = exec
            .execute_read(src.into(), HashMap::new(), CancellationToken::new())
            .await
            .unwrap();
        arx.recv().unwrap();
        assert_eq!(exec.active_reads(), 1, "A is active");
        assert_eq!(exec.read_queue_depth(), 0);

        // B queues on the permit (polled once to Pending).
        let mut b =
            Box::pin(exec.execute_read(src.into(), HashMap::new(), CancellationToken::new()));
        assert!(poll_once(&mut b).is_pending());
        assert_eq!(exec.active_reads(), 1, "A active, B queued — disjoint");
        assert_eq!(exec.read_queue_depth(), 1);

        // Release A; wait for A's task to FULLY finish (its permit released). Tokio then assigns the
        // freed permit to the front waiter B and wakes it, but B's future is NOT polled (no-op waker) —
        // this is the handoff window. The two counters MUST remain disjoint: nothing is executing (A is
        // done, B has not started its drive) and B is still queued.
        latch.open();
        crx.recv().unwrap();
        assert_eq!(
            exec.active_reads(),
            0,
            "handoff window: no drive is executing (A done, B not yet polled)"
        );
        assert_eq!(
            exec.read_queue_depth(),
            1,
            "handoff window: B is still queued until it is polled — NOT also counted active"
        );

        // Poll B to completion → it dequeues (read_queue_depth → 0, deterministic once its `acquire`
        // returns) and runs. NB: the shared latch is already open, so B does NOT re-park — its drive may
        // finish before we observe it, so we do NOT assert a transient `active_reads() == 1` here (that
        // would be scheduling-dependent). We assert only the stable end state after draining both reads.
        assert_eq!(drain(&mut a).await, 3);
        let mut hb = b.await.expect("B proceeds");
        assert_eq!(
            exec.read_queue_depth(),
            0,
            "B dequeued once it acquired the permit"
        );
        assert_eq!(drain(&mut hb).await, 3);
        assert_eq!(
            exec.active_reads(),
            0,
            "both reads finished — nothing active"
        );
        assert_eq!(exec.read_queue_depth(), 0);
    }

    // ---- dropping execute_read mid-handshake (after spawn, before columns) releases everything -----
    // (Whole-Slice-10 review finding #2.)

    #[tokio::test]
    async fn dropping_execute_read_mid_handshake_cancels_and_releases_all() {
        let db = seeded_db("mid-handshake-cancel");
        let baseline_reads = db.storage().open_read_txn_count();
        let gov = db.governor().clone();
        let q_base = gov.in_use_by(MemoryOwner::Query);
        let oc_base = gov.in_use_by(MemoryOwner::OutputChannel);
        let (atx, arx) = std::sync::mpsc::channel::<()>();
        let hold = Arc::new(CapLatch::new(atx));
        let (ctx, crx) = std::sync::mpsc::channel::<()>();
        let mut exec = executor_cfg(&db, 4, 4, 8, 4096);
        exec.hook.pre_columns_hold = Some(Arc::clone(&hold));
        exec.hook.completed = Some(ctx);
        let src = "MATCH (p:Person) RETURN p.age";

        // Start a read: its drive spawns, opens the snapshot + takes the permit + admission reservations,
        // and parks BEFORE columns. The execute_read future is Pending at the first-event handshake.
        {
            let mut fut =
                Box::pin(exec.execute_read(src.into(), HashMap::new(), CancellationToken::new()));
            assert!(
                poll_once(&mut fut).is_pending(),
                "execute_read awaits the first event"
            );
            arx.recv()
                .expect("the drive parks pre-columns (snapshot + permit + reservations held)");
            assert_eq!(
                db.storage().open_read_txn_count(),
                baseline_reads + 1,
                "the snapshot is open"
            );
            assert_eq!(exec.active_reads(), 1, "the execution permit is held");
            assert_eq!(
                exec.gate.inflight_available(),
                3,
                "the inflight slot is taken"
            );
            // CANCEL mid-handshake: dropping `fut` fires CancelOnDrop AND drops the admission locals.
        }

        // The admission locals (inflight slot + receiver slot share) release immediately.
        assert_eq!(
            exec.gate.inflight_available(),
            4,
            "the inflight slot releases on the cancelled handshake"
        );
        assert!(
            gov.in_use_by(MemoryOwner::Query) > q_base,
            "the drive still holds its execution slot, and the Query reservation with it"
        );

        // Release the pre-columns hold → the drive resumes, sees the cancellation (dropped receiver /
        // cancel token), stops, and releases its permit + snapshot + sender slot share + claim share.
        hold.open();
        crx.recv()
            .expect("the cancelled drive's task fully completes");
        assert_eq!(
            exec.active_reads(),
            0,
            "the permit releases after the cancelled drive stops"
        );
        assert_eq!(
            gov.in_use_by(MemoryOwner::Query),
            q_base,
            "the Query reservation releases with the permit"
        );
        assert_eq!(
            db.storage().open_read_txn_count(),
            baseline_reads,
            "the snapshot releases — no detached drive left holding it"
        );
        assert_eq!(
            gov.in_use_by(MemoryOwner::OutputChannel),
            oc_base,
            "the channel-slot reservation fully releases once both endpoints are gone"
        );

        // The executor stays usable: a fresh read runs to completion.
        let mut ok = exec
            .execute_read(src.into(), HashMap::new(), CancellationToken::new())
            .await
            .unwrap();
        assert_eq!(drain(&mut ok).await, 3);
    }

    // ---- Slice 14d: a dropped caller future leaves a read-class dispatch's admission CHARGED until
    //      the (uncancellable) blocking task actually finishes (deterministic, latch-driven) ---------

    /// The discriminating resource-lifetime proof for the NEW non-streaming
    /// [`ServerReadExecutor::execute_dispatch_read_parsed`] path (Slice 14d): its ENTIRE admission
    /// bundle (execution permit + per-query `Query` floor + channel-slot `OutputChannel` bytes + serving
    /// claim) moves INTO the `spawn_blocking` closure, so a DROPPED calling future must NOT release any
    /// of it — release happens ONLY when the uncancellable blocking task itself completes. Made
    /// deterministic (not vacuous) by the `dispatch_drive_hold` latch, which parks the closure with
    /// admission already charged but the drive not yet run: the test then drops the future and proves
    /// admission STAYS charged while parked (the assertion a buggy release-on-drop impl would fail),
    /// then opens the latch and proves release happens exactly at task completion. A version that kept
    /// admission in the async caller future and released it on drop would fail the still-charged
    /// assertions after the drop.
    #[tokio::test]
    async fn dropped_dispatch_future_keeps_admission_charged_until_the_blocking_task_completes() {
        const CHAN: usize = 8;
        const BUDGET: usize = 4096;
        let db = seeded_db("dispatch-drop");
        let gov = db.governor().clone();
        let q_base = gov.in_use_by(MemoryOwner::Query);
        let oc_base = gov.in_use_by(MemoryOwner::OutputChannel);

        // Install the dispatch-drive hold: the blocking closure parks on it AFTER binding its whole
        // admission bundle (charged) but BEFORE the dispatch drive runs.
        let (atx, arx) = std::sync::mpsc::channel::<()>();
        let hold = Arc::new(CapLatch::new(atx));
        let mut exec = executor_cfg(&db, 1, 8, CHAN, BUDGET);
        exec.hook.dispatch_drive_hold = Some(Arc::clone(&hold));
        let base_active = exec.active_reads();

        // A read-class dispatch (EXPLAIN is always read-class → this dispatch path). Poll it ONCE to
        // acquire admission + spawn the blocking task; the future then awaits the terminal oneshot →
        // Pending, and the blocking task parks at the hold.
        let parsed = parse_statement("EXPLAIN MATCH (p:Person) RETURN p.age").expect("parse");
        let mut fut = Box::pin(exec.execute_dispatch_read_parsed(
            "EXPLAIN MATCH (p:Person) RETURN p.age".into(),
            parsed,
            HashMap::new(),
            None,
            None,
        ));
        assert!(
            poll_once(&mut fut).is_pending(),
            "the dispatch future is pending while the blocking task is parked at the hold"
        );
        // The blocking task reached the hold: admission is charged and the future is genuinely pending.
        arx.recv()
            .expect("the parked dispatch drive signals arrival");

        // Admission is CHARGED while parked: the execution permit + both governor reservations.
        assert_eq!(
            exec.active_reads(),
            base_active + 1,
            "the execution permit is held while the dispatch is parked"
        );
        assert_eq!(
            gov.in_use_by(MemoryOwner::Query) - q_base,
            BUDGET,
            "the per-query Query floor is reserved while parked"
        );
        assert_eq!(
            gov.in_use_by(MemoryOwner::OutputChannel) - oc_base,
            slot_bytes(CHAN),
            "the channel-slot OutputChannel bytes are reserved while parked"
        );

        // DROP the calling future mid-flight — the DISCRIMINATING step. Because the whole admission
        // bundle moved INTO the still-parked, uncancellable blocking closure, the drop must NOT release
        // any of it (no `CancelOnDrop` is installed on this path). A buggy impl that kept admission in
        // the async caller future would release it here and fail the assertions below. The closure is
        // provably blocked in the hold's condvar wait, so this stays charged; spin briefly to also rule
        // out a delayed release on another thread.
        drop(fut);
        for _ in 0..1000 {
            assert_eq!(
                exec.active_reads(),
                base_active + 1,
                "a dropped caller future must NOT release the execution permit while the task is parked"
            );
            assert_eq!(
                gov.in_use_by(MemoryOwner::Query) - q_base,
                BUDGET,
                "a dropped caller future must NOT release the Query floor while the task is parked"
            );
            assert_eq!(
                gov.in_use_by(MemoryOwner::OutputChannel) - oc_base,
                slot_bytes(CHAN),
                "a dropped caller future must NOT release the channel-slot bytes while the task is parked"
            );
            std::thread::yield_now();
        }

        // Open the hold: the blocking task now runs the dispatch, releases the WHOLE bundle, and exits.
        // Admission returns to baseline exactly when the task completes (bounded poll — release is on
        // the blocking thread, asynchronous relative to this test thread; never a synchronous assert).
        hold.open();
        assert!(
            wait_until(|| exec.active_reads() == base_active),
            "the execution permit releases when the blocking task completes"
        );
        assert!(
            wait_until(|| gov.in_use_by(MemoryOwner::Query) == q_base),
            "the Query floor releases when the blocking task completes"
        );
        assert!(
            wait_until(|| gov.in_use_by(MemoryOwner::OutputChannel) == oc_base),
            "the channel-slot bytes release when the blocking task completes"
        );
    }

    // ---- Slice 18.1: execute_admin_read governance/lifetime proofs -------------------------------

    /// A DROPPED admin-read caller future must NOT release admission early: the WHOLE bundle moved
    /// into the uncancellable blocking closure (no `CancelOnDrop`), so it stays CHARGED while the
    /// closure is parked at the hold, and releases only when the task completes (the undeliverable
    /// `AdminRead`, and its travelling reservation, drop there too).
    #[tokio::test]
    async fn dropped_admin_future_keeps_admission_charged_until_the_blocking_task_completes() {
        const CHAN: usize = 8;
        const BUDGET: usize = 4096;
        let db = seeded_db("admin-drop");
        let gov = db.governor().clone();
        let q_base = gov.in_use_by(MemoryOwner::Query);
        let oc_base = gov.in_use_by(MemoryOwner::OutputChannel);

        let (atx, arx) = std::sync::mpsc::channel::<()>();
        let hold = Arc::new(CapLatch::new(atx));
        let mut exec = executor_cfg(&db, 1, 8, CHAN, BUDGET);
        exec.hook.admin_drive_hold = Some(Arc::clone(&hold));
        let base_active = exec.active_reads();

        // A trivial projection; poll once to acquire admission + spawn the blocking task, which parks
        // at the hold with the WHOLE bundle charged.
        let mut fut = Box::pin(exec.execute_admin_read(|_view, _res| Ok(())));
        assert!(
            poll_once(&mut fut).is_pending(),
            "the admin future is pending while the blocking task is parked at the hold"
        );
        arx.recv().expect("the parked admin drive signals arrival");

        assert_eq!(
            exec.active_reads(),
            base_active + 1,
            "the execution permit is held while parked"
        );
        assert_eq!(
            gov.in_use_by(MemoryOwner::Query) - q_base,
            BUDGET,
            "the per-query Query floor is reserved while parked"
        );
        assert_eq!(
            gov.in_use_by(MemoryOwner::OutputChannel) - oc_base,
            slot_bytes(CHAN),
            "the channel-slot OutputChannel bytes are reserved while parked"
        );

        // DROP the caller future — the discriminating step. Admission must stay charged.
        drop(fut);
        for _ in 0..1000 {
            assert_eq!(
                exec.active_reads(),
                base_active + 1,
                "a dropped admin future must NOT release the execution permit while parked"
            );
            assert_eq!(
                gov.in_use_by(MemoryOwner::Query) - q_base,
                BUDGET,
                "a dropped admin future must NOT release the Query floor while parked"
            );
            std::thread::yield_now();
        }

        // Open the hold: the task completes, the undeliverable AdminRead drops, everything releases.
        hold.open();
        assert!(
            wait_until(|| exec.active_reads() == base_active),
            "the permit releases when the blocking task completes"
        );
        assert!(
            wait_until(|| gov.in_use_by(MemoryOwner::Query) == q_base),
            "the Query floor releases (with the undeliverable AdminRead) at task completion"
        );
        assert!(
            wait_until(|| gov.in_use_by(MemoryOwner::OutputChannel) == oc_base),
            "the channel-slot bytes release at task completion"
        );
    }

    /// After a COMPLETED admin read the caller holds the `AdminRead`: the concurrency permit and the
    /// channel-slot `OutputChannel` bytes have released, but ONLY the travelling `Query` reservation
    /// (the `_charge`, grown by the projection) remains — released when the caller drops the result
    /// (ADR-058).
    #[tokio::test]
    async fn only_the_charge_reservation_survives_a_completed_admin_read() {
        const CHAN: usize = 8;
        const BUDGET: usize = 4096;
        const GROW: usize = 1000;
        let db = seeded_db("admin-charge");
        let gov = db.governor().clone();
        let q_base = gov.in_use_by(MemoryOwner::Query);
        let oc_base = gov.in_use_by(MemoryOwner::OutputChannel);

        let exec = executor_cfg(&db, 1, 8, CHAN, BUDGET);
        let base_active = exec.active_reads();

        // A projection that grows the travelling reservation by a known amount.
        let admin_read = exec
            .execute_admin_read(|_view, reservation| {
                reservation.try_grow(GROW).expect("grow within budget");
                Ok(42u64)
            })
            .await
            .expect("the admin read completes");
        assert_eq!(*admin_read.value(), 42u64);

        // Permit + channel-slot bytes have released; only the grown Query reservation remains charged.
        assert!(
            wait_until(|| exec.active_reads() == base_active),
            "the execution permit released at task completion"
        );
        assert!(
            wait_until(|| gov.in_use_by(MemoryOwner::OutputChannel) == oc_base),
            "the channel-slot OutputChannel bytes released at task completion"
        );
        assert_eq!(
            gov.in_use_by(MemoryOwner::Query) - q_base,
            BUDGET + GROW,
            "ONLY the travelling Query reservation (floor + grown) survives, held by the AdminRead"
        );

        // Dropping the AdminRead releases the last reservation.
        drop(admin_read);
        assert!(
            wait_until(|| gov.in_use_by(MemoryOwner::Query) == q_base),
            "dropping the AdminRead post-encode releases the travelling reservation (ADR-058)"
        );
    }

    // ---- 20.3-Q14: AdminReadUnwindOwner releases in the locked order and preserves the success
    // export ------------------------------------------------------------------------------------------

    /// A registered AdminProjection, cancelled AFTER its projection has already
    /// converted the whole
    /// admission bundle into the surviving `Query` reservation and returned successfully, still ignores
    /// that post-spawn cancellation and, on a caught post-projection (pre-export) panic, unwinds through
    /// the exact eight-step locked release order — releasing inflight/`OutputChannel` immediately at
    /// conversion, never retaining them — surfacing `ServerReadError::Panicked`/`ErrorCode::InternalError`
    /// to the caller. A fresh registered success on the same executor afterward proves only the
    /// travelling `Query` reservation/registration clone survive until `AdminRead<T>` drops.
    #[tokio::test]
    async fn admin_unwind_owner_releases_in_locked_order_and_preserves_success_export() {
        const INFLIGHT: usize = 4;
        const CHAN: usize = 8;
        const BUDGET: usize = 4096;
        const GROW: usize = 1000;
        const FAILSAFE: Duration = Duration::from_secs(5);

        let db = seeded_db("admin-unwind-owner-panic");
        let governor = db.governor().clone();
        let lifecycle = Lifecycle::new();

        let (prep_tx, prep_rx) = std::sync::mpsc::channel::<()>();
        let prep_hold = Arc::new(CapLatch::new(prep_tx));
        let _prep_cleanup = OpenLatchOnDrop(Arc::clone(&prep_hold));
        let (steps_tx, steps_rx) = std::sync::mpsc::channel::<AdminReadDropStep>();
        let (completed_tx, completed_rx) = std::sync::mpsc::channel::<()>();

        let mut exec = executor_cfg(&db, 1, INFLIGHT, CHAN, BUDGET);
        exec.hook.admin_after_projection_hold = Some(Arc::clone(&prep_hold));
        exec.hook.admin_read_drop_steps = Some(steps_tx);
        exec.hook.admin_completed = Some(completed_tx);
        exec.hook.panic_after_admin_projection.store(true, SeqCst);

        let query_baseline = governor.in_use_by(MemoryOwner::Query);
        let output_baseline = governor.in_use_by(MemoryOwner::OutputChannel);
        let inflight_baseline = exec.gate.inflight_available();
        let queue_baseline = exec.read_queue_depth();
        let active_baseline = exec.active_reads();
        let snapshot_baseline = db.storage().open_read_txn_count();
        let reader_baseline = lifecycle.registered_work_count(WorkClass::Reader);
        let permit_baseline = exec.sem.available_permits();
        let guard_strong_baseline = exec.guard.strong_count();

        assert_eq!(inflight_baseline, INFLIGHT);
        assert_eq!(queue_baseline, 0);
        assert_eq!(active_baseline, 0);
        assert_eq!(reader_baseline, 0);
        assert_eq!(permit_baseline, 1);

        let token = CancellationToken::new();
        let (registration, handoff) = lifecycle
            .register_work_with_handoff(WorkKind::AdminProjection, token.clone())
            .expect("register the AdminProjection with its real handoff");

        let mut admin_future = Box::pin(exec.execute_admin_read_registered(
            |_view, reservation| {
                reservation.try_grow(GROW).expect("grow within budget");
                Ok(42u64)
            },
            registration,
            handoff,
        ));
        assert!(
            poll_once(&mut admin_future).is_pending(),
            "the admin future is pending while the task is parked at the post-projection hold"
        );
        prep_rx
            .recv_timeout(FAILSAFE)
            .expect("the task reaches the post-projection hold after a real successful projection");

        // The canonical conversion already ran: inflight/OutputChannel are at baseline; only the grown
        // Query reservation, one open snapshot, one active permit, one serving share, and one Reader
        // registration remain.
        assert_eq!(db.storage().open_read_txn_count(), snapshot_baseline + 1);
        assert_eq!(exec.active_reads(), active_baseline + 1);
        assert_eq!(exec.gate.inflight_available(), inflight_baseline);
        assert_eq!(exec.read_queue_depth(), queue_baseline);
        assert_eq!(exec.sem.available_permits(), 0);
        assert_eq!(
            governor.in_use_by(MemoryOwner::Query),
            query_baseline + BUDGET + GROW
        );
        assert_eq!(
            governor.in_use_by(MemoryOwner::OutputChannel),
            output_baseline
        );
        assert_eq!(
            lifecycle.registered_work_count(WorkClass::Reader),
            reader_baseline + 1
        );
        assert_eq!(
            exec.guard.strong_count(),
            guard_strong_baseline.map(|n| n + 1)
        );

        // Cancel the exact registered token AFTER spawn: AdminProjection is uncancellable past this
        // point, so this must neither release/relabel the owner nor produce a `Cancelled` terminal.
        token.cancel();
        assert!(
            poll_once(&mut admin_future).is_pending(),
            "post-spawn cancellation does not resolve the caller future"
        );
        assert_eq!(db.storage().open_read_txn_count(), snapshot_baseline + 1);
        assert_eq!(exec.active_reads(), active_baseline + 1);
        assert_eq!(exec.gate.inflight_available(), inflight_baseline);
        assert_eq!(exec.read_queue_depth(), queue_baseline);
        assert_eq!(exec.sem.available_permits(), 0);
        assert_eq!(
            governor.in_use_by(MemoryOwner::Query),
            query_baseline + BUDGET + GROW
        );
        assert_eq!(
            governor.in_use_by(MemoryOwner::OutputChannel),
            output_baseline
        );
        assert_eq!(
            lifecycle.registered_work_count(WorkClass::Reader),
            reader_baseline + 1
        );
        assert_eq!(
            exec.guard.strong_count(),
            guard_strong_baseline.map(|n| n + 1)
        );

        // Open the hold: the armed one-shot panics while local `T`, the grown reservation, snapshot,
        // permit, claim, and task registration are all live.
        prep_hold.open();

        let error = match admin_future.await {
            Ok(_) => panic!("the post-projection panic must reach the caller as an error"),
            Err(error) => error,
        };
        assert!(matches!(error, ServerReadError::Panicked));
        assert_eq!(error.code(), ErrorCode::InternalError);

        let mut observed_steps = Vec::new();
        loop {
            let step = steps_rx
                .recv_timeout(FAILSAFE)
                .expect("the task emits every aggregate release step");
            observed_steps.push(step);
            if step == AdminReadDropStep::TaskRegistrationDropped {
                break;
            }
        }
        assert_eq!(
            observed_steps,
            vec![
                AdminReadDropStep::AdminProjectionLocalsDropped,
                AdminReadDropStep::ReservationDropped,
                AdminReadDropStep::SnapshotDropped,
                AdminReadDropStep::BackendCloneDropped,
                AdminReadDropStep::ExecutionPermitDropped,
                AdminReadDropStep::TerminalPublished,
                AdminReadDropStep::ServingClaimDropped,
                AdminReadDropStep::TaskRegistrationDropped,
            ]
        );
        completed_rx
            .recv_timeout(FAILSAFE)
            .expect("completion follows the registration drop");
        // No duplicate/extra step follows the locked eight-step trace.
        assert!(matches!(
            steps_rx.try_recv(),
            Err(std::sync::mpsc::TryRecvError::Empty)
        ));

        // Every baseline is restored exactly: no open snapshot, admission/Query charge, permit, active
        // count, queue entry, serving share, or Reader registration remains.
        assert_eq!(db.storage().open_read_txn_count(), snapshot_baseline);
        assert_eq!(exec.active_reads(), active_baseline);
        assert_eq!(exec.sem.available_permits(), permit_baseline);
        assert_eq!(exec.read_queue_depth(), queue_baseline);
        assert_eq!(exec.gate.inflight_available(), inflight_baseline);
        assert_eq!(governor.in_use_by(MemoryOwner::Query), query_baseline);
        assert_eq!(
            governor.in_use_by(MemoryOwner::OutputChannel),
            output_baseline
        );
        assert_eq!(
            lifecycle.registered_work_count(WorkClass::Reader),
            reader_baseline
        );
        assert_eq!(exec.guard.strong_count(), guard_strong_baseline);

        // Prove the one-shot fault and owner cleanup neither leak nor poison the executor: a fresh
        // registered success on the SAME executor still exports only the travelling Query
        // reservation/registration clone. Clear the one-test-only hold AND step sender before reuse, so
        // the follow-up task's real release trace is never mixed into `steps_rx`.
        exec.hook.admin_after_projection_hold = None;
        exec.hook.panic_after_admin_projection.store(false, SeqCst);
        exec.hook.admin_read_drop_steps = None;
        let (follow_completed_tx, follow_completed_rx) = std::sync::mpsc::channel::<()>();
        exec.hook.admin_completed = Some(follow_completed_tx);
        let follow_token = CancellationToken::new();
        let (follow_registration, follow_handoff) = lifecycle
            .register_work_with_handoff(WorkKind::AdminProjection, follow_token.clone())
            .expect("register the follow-up AdminProjection");
        let admin_read = exec
            .execute_admin_read_registered(
                |_view, reservation| {
                    reservation.try_grow(GROW).expect("grow within budget");
                    Ok(42u64)
                },
                follow_registration,
                follow_handoff,
            )
            .await
            .expect("a fresh AdminProjection succeeds after the one-shot fault");
        assert_eq!(*admin_read.value(), 42u64);
        follow_completed_rx
            .recv_timeout(FAILSAFE)
            .expect("the follow-up task completes");

        // The successful result registration clone keeps the WorkId registered after the task's OWN
        // share drops; only the travelling Query reservation/registration clone survive.
        assert_eq!(db.storage().open_read_txn_count(), snapshot_baseline);
        assert_eq!(exec.active_reads(), active_baseline);
        assert_eq!(exec.sem.available_permits(), permit_baseline);
        assert_eq!(exec.read_queue_depth(), queue_baseline);
        assert_eq!(exec.gate.inflight_available(), inflight_baseline);
        assert_eq!(
            governor.in_use_by(MemoryOwner::Query),
            query_baseline + BUDGET + GROW,
            "only the travelling Query reservation survives after task completion"
        );
        assert_eq!(
            governor.in_use_by(MemoryOwner::OutputChannel),
            output_baseline
        );
        assert_eq!(
            lifecycle.registered_work_count(WorkClass::Reader),
            reader_baseline + 1,
            "the successful result registration clone outlives the task's own share"
        );
        assert_eq!(exec.guard.strong_count(), guard_strong_baseline);

        drop(admin_read);
        assert_eq!(
            governor.in_use_by(MemoryOwner::Query),
            query_baseline,
            "dropping AdminRead releases the travelling Query reservation"
        );
        assert_eq!(
            lifecycle.registered_work_count(WorkClass::Reader),
            reader_baseline,
            "dropping AdminRead releases the travelling registration clone"
        );
    }
}
