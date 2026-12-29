//! The thin `axum` HTTP adapter (Phase 5 Slices 13b/14/18) over the shared, wire-agnostic
//! [`ExecutionService`]: `POST /query` (read/write/auto, including index DDL and `EXPLAIN`/`PROFILE`,
//! all routed through the one unified engine entry point), `POST /query/cancel` owner control,
//! `GET /health` (Slice 14e), `GET /ready`, and the Slice 18 admin routes — `POST`/`DELETE`/`GET /indexes`,
//! `GET /index-jobs/{id}`, and `GET /schema` — whose wire boundary lives in the sibling `admin`
//! module, and `POST /admin/compaction` and `POST /admin/backup`, whose handlers are in
//! `operator_routes`.
//!
//! **One engine contract, wire-agnostic; the adapter is genuinely thin.** `ExecutionService` takes
//! and returns only native `grax_core`/`grax-server` types; the `POST /query` `grax-wire` types
//! (`WireRequest`/`WireResponse`/`WireCell`/`WireExecutionMode`) are decoded/encoded and converted
//! here (the admin routes' wire boundary is the sibling `admin` module) — never inside
//! `ExecutionService`/`read_executor`/`writer`. A read's rows are
//! bounded DURING accumulation (batch by batch, via [`grax_wire::BufferedRowsWriter`]), never
//! collected into one unbounded structure before the byte cap is ever consulted (ADR-019/025).
//!
//! **Body decoding never uses axum's `Bytes`/`Json<T>` extractors** (Decision D3): those extractors'
//! `DefaultBodyLimit` machinery could reject a request before this module's own uniform error
//! handling runs. The handler takes the raw [`axum::extract::Request`] and incrementally collects
//! its frames under `HttpConfig::max_request_bytes`, so no built-in extractor limit is ever in the
//! parameter list.
//!
//! **Status scheme (Slice 14a, Design Decisions D2/D2b — supersedes Slice 13's provisional D9
//! single-500 scheme):** `200 OK` on success (including the payload-free `Committed`
//! commit-truthfulness acknowledgement), `202 Accepted` for an encodable `POST`/`DELETE /indexes`
//! index-DDL acknowledgement (Slice 18), otherwise the exhaustive [`http_status_for`] mapping of the
//! failure's stable [`ErrorCode`] to an HTTP status, except that a malformed/unreadable REQUEST body
//! ([`HttpAdapterError::BodyRead`]/[`HttpAdapterError::Decode`]) is always `400 Bad Request` (a
//! client error regardless of the underlying `ErrorCode`). The sanitized `WireErrorResponse.message`
//! still differentiates the body text.
//!
//! **`framing: ndjson` streams reads** (Slice 15a) from the same owned-`RowBatch` handle, with a
//! versioned header, one canonical tagged-value row per record, and a trailing terminal record
//! (Stage S3a, sub-slice S3a-a, Story 6a). The header plus first row are primed before the `200`.
//! Since S3a-c Story 16 a mid-stream ENGINE failure no longer truncates: it appends exactly ONE
//! bounded terminal record carrying the winning reason/error and then ends the body cleanly, so a
//! consumer can always distinguish a completed stream from a severed one. An ENCODE/cap failure —
//! whether of a row record or of the terminal record itself — still aborts the body, because a
//! record that cannot be bounded cannot honestly be sent at all; that abort IS the transport
//! failure and must never masquerade as a clean EOF.
//! Non-read outcomes remain one capped response-envelope record. No gRPC (Slice 19) here.

use std::collections::VecDeque;
use std::future::Future as _;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use axum::body::Body;
use axum::extract::{ConnectInfo, Request, State};
use axum::http::{header, HeaderValue, StatusCode, Version};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::Router;
use bytes::{Bytes, BytesMut};
use http_body::{Body as HttpBody, Frame};

use grax_core::{
    CancellationToken, Deadline, ErrorCode, MemoryGovernor, MemoryOwner, Reservation,
    StatementFailure, StatementOutcome,
};
use grax_wire::{
    convert_failure, convert_outcome, convert_value, decode_cancel_request, decode_memory_bound,
    decode_query_request, encode_buffered_json, encode_buffered_json_value,
    encode_ndjson_record_capped, to_json, BufferedRowsWriter, WireCancelResponse,
    WireEffectiveDeadline, WireError, WireErrorCode, WireExecutionMode, WireFramingPreference,
    WireHealthResponse, WireNdjsonHeader, WireNdjsonRecord, WireNdjsonRow, WireQueryHandle,
    WireReadiness, WireResponse, WireResponseBody, WireTerminalBody, WireTerminalEnvelope,
    WireTerminalReason, WireTerminalStats, MIN_RESPONSE_BYTES, WIRE_VERSION,
};

use crate::admission::AdmissionLease;
use crate::capabilities::{
    CapabilitySnapshotFailureCode, CapabilitySnapshotState, MAX_HEALTH_RESPONSE_ENCODED_BYTES,
};
use crate::config::NormalizedQueryDeadline;
use crate::lifecycle::ShutdownResult;
use crate::query_registry::{QueryHandle, QueryTerminalOutcome};
use crate::read_executor::ServerReadBatch;
use crate::request_body::BodyTimedOut;
use crate::service::{ExecutionControl, ResolvedQueryOutcome, ServerAdminError};
use crate::stall_guard::{Abandoned, Guarded, Progress, StreamedRead};
use crate::write_limit::{CallTurn, ConnectionHandle};
use crate::writer::Parameters;
use crate::{ExecutionService, QueryMode, ServerQueryError, ServerReadError};

/// The exhaustive `grax_core::ErrorCode` → HTTP `StatusCode` mapping (Phase 5 Slice 14a, Design
/// Decision D2). No wildcard arm: a new `ErrorCode` variant must be classified here to
/// compile, so a new code can never silently inherit an arbitrary status. Semantically-distinct
/// codes are deliberately kept on distinct statuses (e.g. `Busy` → 429 vs. `DatabaseBusy` → 503;
/// `Cancelled` → 503 vs. `DeadlineExceeded` → 504) so a parity test cannot collapse two different
/// meanings onto one equally-wrong mapping.
///
/// Re-exported from the crate root so the external `tests/phase5_gate.rs` integration-test crate can
/// exercise it directly (a `pub(crate)` item would be invisible there).
pub fn http_status_for(code: ErrorCode) -> StatusCode {
    match code {
        // 400 Bad Request — the client's request/data caused this.
        ErrorCode::SyntaxError
        | ErrorCode::UnsupportedStatement
        | ErrorCode::UnsupportedVersion
        | ErrorCode::UndefinedVariable
        | ErrorCode::UnknownFunction
        | ErrorCode::InvalidQuery
        | ErrorCode::UnknownParameter
        | ErrorCode::InvalidArgument
        | ErrorCode::TypeError
        | ErrorCode::DdlRequiresAutoCommit
        | ErrorCode::MissingEndpoint
        | ErrorCode::IndexEncodingError => StatusCode::BAD_REQUEST,
        // 403 Forbidden.
        ErrorCode::NotPermitted => StatusCode::FORBIDDEN,
        // 404 Not Found.
        ErrorCode::NodeNotFound
        | ErrorCode::EdgeNotFound
        | ErrorCode::IndexNotFound
        | ErrorCode::IndexJobNotFound => StatusCode::NOT_FOUND,
        // 409 Conflict.
        ErrorCode::SchedulerAlreadyRunning
        | ErrorCode::SchedulerStopped
        | ErrorCode::AlreadyServing
        | ErrorCode::IndexAlreadyExists
        | ErrorCode::NodeHasEdges => StatusCode::CONFLICT,
        // 413 Payload Too Large.
        ErrorCode::RequestTooLarge | ErrorCode::WriteTooLarge => StatusCode::PAYLOAD_TOO_LARGE,
        // 429 Too Many Requests — distinct from the 503 capacity/contention family.
        ErrorCode::Busy => StatusCode::TOO_MANY_REQUESTS,
        // 503 Service Unavailable — server-side capacity/contention/unavailability. All but
        // `StorageUnavailable`, which lasts until a restart, may be retried.
        ErrorCode::ResourceLimit
        | ErrorCode::DatabaseBusy
        | ErrorCode::Cancelled
        | ErrorCode::MigrationRequired
        | ErrorCode::StorageUnavailable => StatusCode::SERVICE_UNAVAILABLE,
        // 504 Gateway Timeout.
        ErrorCode::DeadlineExceeded => StatusCode::GATEWAY_TIMEOUT,
        // 500 Internal Server Error — server-side/systemic; nothing the client can fix by changing
        // the request. `CodecError`'s core meaning is a storage-side codec failure (a
        // malformed-request-body decode is remapped to 400 by `HttpAdapterError::status`, not here).
        ErrorCode::ArithmeticOverflow
        | ErrorCode::CapacityError
        | ErrorCode::SchedulerPanicked
        | ErrorCode::OutcomeUnknown
        | ErrorCode::InvalidConfiguration
        | ErrorCode::UnsupportedFile
        | ErrorCode::IoError
        | ErrorCode::CodecError
        | ErrorCode::Corruption
        | ErrorCode::InternalError
        | ErrorCode::ResponseBufferOverflow => StatusCode::INTERNAL_SERVER_ERROR,
    }
}

/// S3a-c Story 15: the `WireTerminalReason` associated external `ErrorCode`, reused verbatim (never
/// a new code) per the sub-slice contract — deadline expiry uses `DeadlineExceeded`; explicit
/// cancellation and administrative termination reuse `Cancelled`. `Disconnect` and `CommitCritical`
/// are defensively mapped: `Disconnect` means the connection is already dead (no live HTTP response
/// ever observes it), and no production path claims `Reason(CommitCritical)` today (F16-5's
/// "delivery remains possible" case already uses the pre-existing `Committed` success fallback,
/// proven in Pass 9) — both fall back to `InternalError` and are unreachable in practice.
fn reason_error_code(reason: WireTerminalReason) -> ErrorCode {
    match reason {
        WireTerminalReason::Deadline => ErrorCode::DeadlineExceeded,
        WireTerminalReason::Cancelled | WireTerminalReason::AdministrativeTermination => {
            ErrorCode::Cancelled
        }
        WireTerminalReason::Disconnect | WireTerminalReason::CommitCritical => {
            ErrorCode::InternalError
        }
    }
}

/// The response header, and gRPC trailer, of a failed `PROFILE` whose partial plan was left out.
pub(crate) const PARTIAL_PLAN_HEADER: &str = "x-grax-partial-plan";
pub(crate) const PARTIAL_PLAN_OMITTED: &str = "omitted";

/// The terminal a failed query is answered from: the recorded winner, except that a `Clean` one does
/// not describe the failure, so the error's own code does. A read `EXPLAIN` or `PROFILE` whose
/// producer claimed `Clean` can still fail when its deadline passes before the answer is taken.
pub(crate) fn failed_winner(winner: QueryTerminalOutcome, own: ErrorCode) -> QueryTerminalOutcome {
    match winner {
        QueryTerminalOutcome::Clean => QueryTerminalOutcome::Error(own),
        winner => winner,
    }
}

/// The `ErrorCode` of an admitted query's terminal that is not a success.
pub(crate) fn admitted_error_code(winner: QueryTerminalOutcome) -> ErrorCode {
    match winner {
        QueryTerminalOutcome::Reason(reason) => reason_error_code(reason),
        QueryTerminalOutcome::Error(code) => code,
        // A caller that holds the failure's own code passes its winner through `failed_winner`.
        QueryTerminalOutcome::Clean => ErrorCode::InternalError,
    }
}

/// S3a-c Stories 15 and 17: project an admitted query's winning terminal outcome into its stable
/// `ErrorCode` and existing terminal envelope. HTTP derives its status from the returned code; gRPC
/// embeds the same envelope in its existing `RowBatch::Terminal` carrier. The winner is authoritative
/// — this is what lets a `Reason(Deadline)` winner project `DeadlineExceeded` even when the internal
/// commit-entry refusal that enforced it used the flat `Cancelled` shape (Story 8).
pub(crate) fn admitted_terminal_envelope(
    query_handle: WireQueryHandle,
    winner: QueryTerminalOutcome,
    effective_deadline: Option<NormalizedQueryDeadline>,
    rows_returned: u64,
) -> (ErrorCode, WireTerminalEnvelope) {
    let code = admitted_error_code(winner);
    let body = match winner {
        QueryTerminalOutcome::Reason(reason) => WireTerminalBody::Reason {
            reason,
            stats: WireTerminalStats { rows_returned },
        },
        QueryTerminalOutcome::Error(_) | QueryTerminalOutcome::Clean => WireTerminalBody::Error {
            code: WireErrorCode::from(code),
            message: code.public_message().to_owned(),
        },
    };
    let envelope = WireTerminalEnvelope {
        format_version: WIRE_VERSION,
        handle: Some(query_handle),
        effective_deadline: wire_effective_deadline(effective_deadline),
        body,
    };
    (code, envelope)
}

/// Convert the policy snapshotted at admission to the transport-neutral wire metadata shared by
/// successful responses and terminal envelopes.
pub(crate) fn wire_effective_deadline(
    effective_deadline: Option<NormalizedQueryDeadline>,
) -> Option<WireEffectiveDeadline> {
    effective_deadline.map(|deadline| WireEffectiveDeadline {
        timeout_ms: deadline.effective_ms,
        clamped: deadline.clamped,
    })
}

/// S3a-c Story 15: encode an admitted-failure `WireTerminalEnvelope` per `framing`, reporting its
/// winner-derived `code` through `code_out` — the same mutable-out-parameter idiom
/// `mode_out`/`framing_out`/`lane_out` already use — so `handle_query`'s uniform access log reports
/// it correctly even though the overall result is `Ok` (never a plain success `code: None`, and
/// never the pre-admission `WireErrorResponse` shape; only a failed `PROFILE` that has a plan to
/// send is answered with that, ahead of this function).
fn encode_admitted_terminal(
    framing: WireFramingPreference,
    status: StatusCode,
    code: ErrorCode,
    envelope: WireTerminalEnvelope,
    cap: usize,
    code_out: &mut Option<ErrorCode>,
) -> Result<Response, HttpAdapterError> {
    let response = match framing {
        WireFramingPreference::Json => {
            encode_buffered_json_value(&envelope, cap).map(|body| json_response(status, body))
        }
        WireFramingPreference::Ndjson => {
            encode_ndjson_record_capped(&WireNdjsonRecord::Terminal(envelope), cap)
                .map(|line| ndjson_response_with_status(status, line.into_bytes()))
        }
    }
    .map_err(HttpAdapterError::Encode)?;
    *code_out = Some(code);
    Ok(response)
}

/// S3a-c Stories 15-16: guarantee a recorded terminal winner before projecting a read failure.
///
/// Most read errors arrive with a winner already claimed (the producer's own error completion, a
/// deadline, an owner cancel). A few do not — `poll_next_resolved_batch`/`next_resolved_batch` have
/// winner-free `Internal` routes (an unexpected second `Columns` message, or a terminal sender
/// dropped without ever sending). Those must NOT fall back to the flat pre-admission
/// `WireErrorResponse` shape or a bare transport abort: the query was admitted and genuinely
/// failed, so it owes the client a truthful `Error` terminal.
///
/// `abort_with_error` claims through `claim` (never `claim_cause`), so an existing winner is simply
/// preserved and this call loses harmlessly. It also suppresses the handle's disconnect-on-drop,
/// which is what stops a later drop from mislabelling a known server-side failure as a transport
/// `Disconnect`.
pub(crate) fn ensure_error_winner(handle: &mut crate::ServerReadHandle, code: ErrorCode) {
    if handle.terminal_outcome().is_none() {
        handle.abort_with_error(code);
    }
}

/// S3a-c Story 15: a registry winner that must OVERRIDE an otherwise-clean read result.
///
/// `run_server_read` computes its `Terminal` inside the drive and publishes it only afterwards, so a
/// cause (owner cancel, administrative termination, deadline) can win the registry in between. The
/// producer's own `claim(Clean)` then correctly LOSES — the registry keeps that cause as the single
/// truthful winner (AC10) — but the already-computed, now-stale `Terminal::Done` is still sent over
/// the oneshot and surfaces to the transport as `Ok(None)`. Reporting that as success would put the
/// response in direct contradiction with the registry, which is precisely the divergence Story 15
/// exists to remove. Every clean-result site therefore consults this first and projects the winner
/// instead whenever it is not `Clean`.
pub(crate) fn overriding_winner(handle: &crate::ServerReadHandle) -> Option<QueryTerminalOutcome> {
    match handle.terminal_outcome() {
        Some(QueryTerminalOutcome::Clean) | None => None,
        Some(winner) => Some(winner),
    }
}

/// The shared app state for every route (`/query`, `/query/cancel`, `/health`, and the Slice 18 admin
/// routes): the engine-contract service plus the DEDICATED response-byte cap (Decision D11 — never
/// [`crate::ServerConfig::max_batch_bytes`], a different, per-batch-streamed quantity) and the
/// whole-request body cap. Cheaply `Clone` (an `Arc` + two `usize`s), as axum's `State` extractor
/// requires.
#[derive(Clone)]
pub(crate) struct AppState {
    service: Arc<ExecutionService>,
    max_response_bytes: usize,
    max_request_bytes: usize,
    operator_routes: bool,
}

impl AppState {
    /// The shared engine-contract service (Phase 5 Slice 18.1, decision D9 — a `pub(crate)` accessor,
    /// never a raw field, so the sibling `admin` module reaches it without exposing `AppState`'s layout).
    pub(crate) fn service(&self) -> &Arc<ExecutionService> {
        &self.service
    }

    /// The whole-request body byte cap for this router.
    pub(crate) fn max_request_bytes(&self) -> usize {
        self.max_request_bytes
    }

    /// The buffered-response byte cap for this router.
    pub(crate) fn max_response_bytes(&self) -> usize {
        self.max_response_bytes
    }

    /// Whether this router answers the operator's requests.
    pub(crate) fn operator_routes(&self) -> bool {
        self.operator_routes
    }
}

/// The shipped whole-request body limit used by the in-process [`router`] convenience constructor.
pub(crate) const DEFAULT_MAX_REQUEST_BYTES: usize = 4 * 1024 * 1024;

/// The explicit terminal state of an NDJSON read body.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum NdjsonBodyPhase {
    Streaming,
    Done,
    Errored,
}

/// A deliberately small, payload-free body error. Once streaming has begun the HTTP status cannot
/// be changed, so the only honest signal is an errored body frame; detailed engine/codec values are
/// dropped with the handle rather than exposed through hyper.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum BodyError {
    Read,
    Encode,
}

impl std::fmt::Display for BodyError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            BodyError::Read => f.write_str("the NDJSON read stream failed"),
            BodyError::Encode => f.write_str("an NDJSON record could not be encoded"),
        }
    }
}

impl std::error::Error for BodyError {}

/// Pull-driven NDJSON body over the owned server-read boundary (Phase 5 Slice 15a).
///
/// `current_batch` is never consumed with `into_rows()`: it remains alive through the poll that
/// yields its final row, retaining that batch's `OutputChannel` charge, and is cleared only on the
/// subsequent poll. Dropping this body drops `handle`, whose `Drop` claims Disconnect before
/// cancelling the producer.
struct NdjsonBody {
    handle: Option<crate::ServerReadHandle>,
    current_batch: Option<ServerReadBatch>,
    row_idx: usize,
    rows_returned: u64,
    primed_chunk: Option<Bytes>,
    columns: Vec<String>,
    max_batch_bytes: usize,
    phase: NdjsonBodyPhase,
    query_handle: grax_wire::WireQueryHandle,
    timer: Option<Pin<Box<tokio::time::Sleep>>>,
}

impl NdjsonBody {
    fn fail(
        &mut self,
        error: BodyError,
        server_code: Option<ErrorCode>,
    ) -> Poll<Option<Result<Frame<Bytes>, BodyError>>> {
        self.phase = NdjsonBodyPhase::Errored;
        if let (Some(handle), Some(code)) = (self.handle.as_mut(), server_code) {
            handle.abort_with_error(code);
        }
        self.handle = None;
        self.current_batch = None;
        self.primed_chunk = None;
        self.timer = None;
        Poll::Ready(Some(Err(error)))
    }

    /// S3a-c Story 16: end the body with ONE bounded winner-derived terminal record instead of an
    /// abrupt, record-free failure — the exact ambiguous-truncation shape Story 16 exists to close.
    ///
    /// Every caller first guarantees a recorded winner: the deadline branch only calls this once
    /// `Reason(Deadline)` genuinely won, and the drive-error branch calls `ensure_error_winner`
    /// first so even `poll_next_resolved_batch`'s winner-free `Internal` routes (an unexpected
    /// second `Columns` message, or a terminal sender dropped without sending) still project a
    /// truthful `Error` terminal. The defensive `None` arm therefore falls back to the bare `fail`
    /// path rather than fabricate a reason, but is unreachable in production. If the terminal record
    /// itself cannot be encoded, that IS the transport failure (Story 16: "never a clean terminus"),
    /// so it falls back to `fail` too rather than ending cleanly.
    fn finish_with_terminal(&mut self) -> Poll<Option<Result<Frame<Bytes>, BodyError>>> {
        match self
            .handle
            .as_ref()
            .and_then(|handle| handle.terminal_outcome())
        {
            Some(winner) => self.finish_as(winner),
            None => self.fail(BodyError::Read, None),
        }
    }

    fn finish_as(
        &mut self,
        winner: QueryTerminalOutcome,
    ) -> Poll<Option<Result<Frame<Bytes>, BodyError>>> {
        let effective_deadline = self
            .handle
            .as_ref()
            .and_then(|handle| handle.effective_deadline());
        let (_code, envelope) = admitted_terminal_envelope(
            self.query_handle.clone(),
            winner,
            effective_deadline,
            self.rows_returned,
        );
        let record = WireNdjsonRecord::Terminal(envelope);
        match encode_ndjson_record_capped(&record, self.max_batch_bytes) {
            Ok(line) => {
                self.handle = None;
                self.current_batch = None;
                self.timer = None;
                self.phase = NdjsonBodyPhase::Done;
                Poll::Ready(Some(Ok(Frame::data(Bytes::from(line)))))
            }
            Err(error) => self.fail(BodyError::Encode, Some(error.code())),
        }
    }
}

impl http_body::Body for NdjsonBody {
    type Data = Bytes;
    type Error = BodyError;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        let this = self.get_mut();

        if this.phase == NdjsonBodyPhase::Done {
            if let Some(chunk) = this.primed_chunk.take() {
                return Poll::Ready(Some(Ok(Frame::data(chunk))));
            }
            return Poll::Ready(None);
        }
        if this.phase == NdjsonBodyPhase::Errored {
            return Poll::Ready(None);
        }

        loop {
            // Deliver already-committed primed data BEFORE evaluating the timer. This ordering is
            // load-bearing for Story 16's "the terminal record is the LAST record": the primed chunk
            // holds header/row bytes this response already encoded, and `finish_with_terminal` only
            // transitions to `Done` — it does not clear that chunk, so a terminal emitted while it
            // was still pending would be followed by header/row data on the next poll. Draining it
            // first also keeps `rows_returned` truthful, since those rows really are delivered.
            if let Some(chunk) = this.primed_chunk.take() {
                return Poll::Ready(Some(Ok(Frame::data(chunk))));
            }
            if let Some(timer) = this.timer.as_mut() {
                if timer.as_mut().poll(cx).is_ready() {
                    if let Some(handle) = this.handle.as_mut() {
                        handle.expire_deadline();
                    }
                    this.timer = None;
                    // The timer firing does not by itself mean Deadline won: the real completion
                    // (or an earlier failure) may have already claimed the terminal microseconds
                    // before this poll ever ran (nobody was necessarily polling while it happened).
                    // Only end the body here if Deadline is genuinely the recorded winner; otherwise
                    // `expire_deadline`'s claim lost harmlessly, so fall through and keep draining
                    // normally toward the real winner's own terminal record.
                    let deadline_won = this.handle.as_ref().is_some_and(|handle| {
                        handle.terminal_outcome()
                            == Some(QueryTerminalOutcome::Reason(WireTerminalReason::Deadline))
                    });
                    if deadline_won {
                        return this.finish_with_terminal();
                    }
                }
            }
            if let Some(batch) = this.current_batch.as_ref() {
                if this.row_idx < batch.rows().len() {
                    let line = match encode_ndjson_row(
                        &batch.rows()[this.row_idx],
                        batch.names(),
                        this.columns.len(),
                        this.max_batch_bytes,
                    ) {
                        Ok(line) => line,
                        Err(error) => {
                            let code = error.code();
                            return this.fail(BodyError::Encode, Some(code));
                        }
                    };
                    this.row_idx += 1;
                    this.rows_returned += 1;
                    return Poll::Ready(Some(Ok(Frame::data(Bytes::from(line)))));
                }
            }

            // Clear an exhausted batch only on the poll AFTER its last row was yielded. This is the
            // reservation-lifetime seam: the owned batch stayed alive through that last-row poll.
            if this.current_batch.is_some() {
                this.current_batch = None;
                this.row_idx = 0;
            }

            let next = match this.handle.as_mut() {
                Some(handle) => handle.poll_next_resolved_batch(cx),
                None => return this.fail(BodyError::Read, None),
            };
            match next {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Ok(Some(batch))) => {
                    this.current_batch = Some(batch);
                    this.row_idx = 0;
                }
                Poll::Ready(Ok(None)) => {
                    // A cause that won AFTER the drive computed its `Done` leaves the registry
                    // disagreeing with this otherwise-clean result; the winner is authoritative
                    // (AC10), and `finish_with_terminal` already projects exactly it — with the
                    // rows this body really delivered.
                    if this
                        .handle
                        .as_ref()
                        .is_some_and(|handle| overriding_winner(handle).is_some())
                    {
                        return this.finish_with_terminal();
                    }
                    let terminal_record = WireNdjsonRecord::Terminal(WireTerminalEnvelope {
                        format_version: WIRE_VERSION,
                        handle: Some(this.query_handle.clone()),
                        effective_deadline: wire_effective_deadline(
                            this.handle
                                .as_ref()
                                .and_then(|handle| handle.effective_deadline()),
                        ),
                        body: WireTerminalBody::Clean {
                            stats: WireTerminalStats {
                                rows_returned: this.rows_returned,
                            },
                        },
                    });
                    let line =
                        match encode_ndjson_record_capped(&terminal_record, this.max_batch_bytes) {
                            Ok(line) => line,
                            Err(error) => {
                                let code = error.code();
                                return this.fail(BodyError::Encode, Some(code));
                            }
                        };
                    this.handle = None;
                    this.current_batch = None;
                    this.phase = NdjsonBodyPhase::Done;
                    return Poll::Ready(Some(Ok(Frame::data(Bytes::from(line)))));
                }
                Poll::Ready(Err(error)) => {
                    // Guarantee a winner first: a winner-free `Internal` route must still project a
                    // truthful Error terminal rather than end the stream with a bare abort.
                    if let Some(handle) = this.handle.as_mut() {
                        ensure_error_winner(handle, error.code());
                    }
                    return this.finish_with_terminal();
                }
            }
        }
    }

    fn is_end_stream(&self) -> bool {
        self.primed_chunk.is_none() && self.phase != NdjsonBodyPhase::Streaming
    }
}

impl StreamedRead for NdjsonBody {
    type Item = Result<Frame<Bytes>, BodyError>;

    fn poll_item(&mut self, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        http_body::Body::poll_frame(Pin::new(self), cx)
    }

    fn handle(&self) -> Option<&crate::ServerReadHandle> {
        self.handle.as_ref()
    }

    fn abandon(mut self, outcome: QueryTerminalOutcome) -> Abandoned<Self::Item> {
        let mut ending = VecDeque::new();
        if let Some(chunk) = self.primed_chunk.take() {
            ending.push_back(Ok(Frame::data(chunk)));
        }
        if let Some(handle) = self.handle.as_mut() {
            handle.end_unread(outcome);
        }
        // Another end may have been recorded since `outcome` was chosen.
        let winner = self.handle.as_ref().and_then(|h| h.terminal_outcome());
        let outcome = winner
            .filter(|winner| *winner != QueryTerminalOutcome::Clean)
            .unwrap_or(outcome);
        self.current_batch = None;
        if let Poll::Ready(Some(item)) = self.finish_as(outcome) {
            ending.push_back(item);
        }
        Abandoned {
            ending,
            recorded: None,
        }
    }
}

impl http_body::Body for Guarded<NdjsonBody> {
    type Data = Bytes;
    type Error = BodyError;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        self.poll_item(cx)
    }

    fn is_end_stream(&self) -> bool {
        self.is_end(http_body::Body::is_end_stream)
    }
}

const _: fn() = || {
    fn assert_send_static<T: Send + 'static>() {}
    assert_send_static::<Guarded<NdjsonBody>>();
};

/// The production HTTP adapter over the shared, wire-agnostic [`ExecutionService`] (Phase 5 Slice
/// 19.3, decision D10). It holds a cheap `Arc` clone of the ONE started service plus its dedicated
/// response/request byte caps, exposes a read-only [`HttpAdapter::execution_service`] identity accessor
/// (so the shared-identity gate can prove `Arc::ptr_eq` + `MemoryGovernor::is_same` with the gRPC
/// adapter and the database), and consumes itself into the axum [`Router`] via
/// [`HttpAdapter::into_router`] WITHOUT replacing the stored `Arc`. The stable public
/// [`router`]/[`router_with_request_limit`] constructors are thin compatibility wrappers over this
/// builder, so their behavior and signatures are unchanged.
pub struct HttpAdapter {
    service: Arc<ExecutionService>,
    max_response_bytes: usize,
    max_request_bytes: usize,
    operator_routes: bool,
}

impl HttpAdapter {
    /// Wrap an already-started [`ExecutionService`] `Arc` (this adapter never calls
    /// `ExecutionService::start`) with the response + request byte caps.
    pub fn new(
        service: Arc<ExecutionService>,
        max_response_bytes: usize,
        max_request_bytes: usize,
    ) -> Self {
        HttpAdapter {
            service,
            max_response_bytes,
            max_request_bytes,
            operator_routes: false,
        }
    }

    /// Answer the operator's requests, or refuse them. Only for a listener that accepts loopback
    /// connections alone: there is no authentication.
    pub(crate) fn open_operator_routes(mut self, open: bool) -> Self {
        self.operator_routes = open;
        self
    }

    /// The shared, already-started [`ExecutionService`] this adapter wraps (Phase 5 Slice 19.3,
    /// decision D10). Read-only, so the shared-identity gate can prove pointer identity + one governor.
    pub fn execution_service(&self) -> &Arc<ExecutionService> {
        &self.service
    }

    /// Run or join shutdown for the shared execution service wrapped by this adapter.
    // Staged in-process entry; S3t supplies the live host/runtime bridge.
    #[allow(dead_code)]
    pub(crate) fn shutdown(&self) -> ShutdownResult {
        self.execution_service().shutdown()
    }

    /// Consume this adapter into the axum [`Router`] (Phase 5 Slice 19.3), bounding every buffered
    /// query and admin-success response (a write, an incrementally-drained read, or an admin GET body)
    /// to `max_response_bytes`. The fixed-shape `POST /query/cancel` acknowledgement, `GET /health`,
    /// `GET /ready`, `GET /metrics` and bounded-by-construction error envelopes are exempt from that
    /// response cap. The transport surface is `POST /query`, `POST /query/cancel`, `GET /health`,
    /// `GET /ready`, `GET /metrics`, the Slice 18 admin routes
    /// (`POST`/`DELETE`/`GET /indexes`, `GET /index-jobs/{id}`, `GET /schema`) and the operator's
    /// `POST /admin/compaction` and `POST /admin/backup`. Those two are refused as not permitted,
    /// their bodies unread, unless the server's own listener built the router and accepts loopback
    /// connections alone; code that builds its own router calls [`ExecutionService::compact`] and
    /// [`ExecutionService::backup`]. Their answers are exempt from the response cap too.
    ///
    /// # Panics
    /// Panics if `max_response_bytes < grax_wire::MIN_RESPONSE_BYTES` (Slice 14a, Design Decision D5) —
    /// a hard construction-time precondition the `Committed` commit-truthfulness fallback in
    /// [`handle_query_inner`] relies on to guarantee its own encode attempt is infallible. The
    /// production `serve_http` path rejects an undersized operator-supplied cap gracefully via
    /// `HttpConfig` validation, ahead of this backstop.
    pub fn into_router(self) -> Router {
        assert!(
            self.max_response_bytes >= MIN_RESPONSE_BYTES,
            "max_response_bytes ({}) must be >= grax_wire::MIN_RESPONSE_BYTES ({MIN_RESPONSE_BYTES}) \
             so the Committed commit-truthfulness fallback can always encode",
            self.max_response_bytes,
        );
        let state = AppState {
            service: self.service,
            max_response_bytes: self.max_response_bytes,
            max_request_bytes: self.max_request_bytes,
            operator_routes: self.operator_routes,
        };
        Router::new()
            .route("/query", post(handle_query))
            .route("/query/cancel", post(handle_cancel))
            .route("/health", get(handle_health))
            .route("/ready", get(handle_ready))
            .route("/metrics", crate::metrics::route())
            // Phase 5 Slice 18.1: the committing index-DDL convenience wrappers + the job status read.
            // Phase 5 Slice 18.2 adds the read-only `GET /indexes` enumeration on the same route.
            .route(
                "/indexes",
                get(crate::admin::handle_get_indexes)
                    .post(crate::admin::handle_post_indexes)
                    .delete(crate::admin::handle_delete_indexes),
            )
            .route("/index-jobs/{id}", get(crate::admin::handle_get_index_job))
            // Phase 5 Slice 18.2: the read-only schema enumeration.
            .route("/schema", get(crate::admin::handle_get_schema))
            .route(
                "/admin/compaction",
                post(crate::operator_routes::handle_compaction),
            )
            .route("/admin/backup", post(crate::operator_routes::handle_backup))
            .layer(axum::middleware::from_fn(crate::write_limit::count_call))
            .layer(crate::request_checks::layer(&state.service))
            .with_state(state)
    }
}

/// Cancelling is how a caller frees memory, so a short cancel body is taken without asking for any.
pub(crate) const CANCEL_FREE_BYTES: usize = 4096;

async fn handle_cancel(State(state): State<AppState>, request: Request) -> Response {
    let request_id = state.service.next_request_id();
    let start = std::time::Instant::now();
    let result = handle_cancel_inner(state, request).await;
    finalize_with_correlation(&request_id, "POST /query/cancel", "none", start, result)
}

async fn handle_cancel_inner(
    state: AppState,
    request: Request,
) -> Result<Response, HttpAdapterError> {
    let governor = state.service.governor();
    let request = collect_request_body(
        request.into_body(),
        state.max_request_bytes,
        governor,
        CANCEL_FREE_BYTES,
    )
    .await?
    .decode(decode_cancel_request)?;
    state
        .service
        .cancel_query(&QueryHandle::from_wire(request.handle))
        .map_err(HttpAdapterError::Control)?;
    let body = to_json(&WireCancelResponse {
        format_version: WIRE_VERSION,
    })
    .map_err(HttpAdapterError::Encode)?;
    Ok((
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/json")],
        body,
    )
        .into_response())
}

/// Build the HTTP router over `service`, bounding every buffered response to `max_response_bytes`.
///
/// A thin compatibility wrapper over [`HttpAdapter`] (Phase 5 Slice 19.3) — its behavior and signature
/// are unchanged. The returned [`Router`] can be driven in-process by tests via
/// `tower::ServiceExt::oneshot`; binding a real socket is the `serve_http` path (Slice 14f).
///
/// # Panics
/// Panics if `max_response_bytes < grax_wire::MIN_RESPONSE_BYTES` (see [`HttpAdapter::into_router`]).
pub fn router(service: Arc<ExecutionService>, max_response_bytes: usize) -> Router {
    router_with_request_limit(
        service,
        max_response_bytes,
        DEFAULT_MAX_REQUEST_BYTES,
        false,
    )
}

/// Build the router with the HTTP-listener-owned request limit. Kept crate-private so the stable
/// public `router(service, max_response_bytes)` test/embedding surface gains no third parameter. A thin
/// compatibility wrapper over [`HttpAdapter`] (Phase 5 Slice 19.3).
pub(crate) fn router_with_request_limit(
    service: Arc<ExecutionService>,
    max_response_bytes: usize,
    max_request_bytes: usize,
    operator_routes: bool,
) -> Router {
    HttpAdapter::new(service, max_response_bytes, max_request_bytes)
        .open_operator_routes(operator_routes)
        .into_router()
}

/// `GET /health` (Phase 5 Slice 14e): report the service lifecycle state plus its live introspection
/// counters, read straight from the shared [`ExecutionService`]'s existing accessors — no new service
/// surface. The native-to-wire state conversion delegates to the one shared, wildcard-free
/// [`crate::admin::health_service_state_to_wire`] projection (Phase 5 Slice 20.2 S3l/S3u) — its own
/// exhaustive five-arm match forces an intentional update at that one site for any future native
/// state addition, rather than a second independent match here. The service-owned capability state
/// is validated once and the complete body is encoded beneath its dedicated health ceiling.
async fn handle_health(State(state): State<AppState>) -> Response {
    #[cfg(test)]
    assert!(
        !crate::listener::PANIC_IN_CONNECTION.load(std::sync::atomic::Ordering::SeqCst),
        "{}",
        crate::listener::MARKER
    );
    // Correlation retrofit (Phase 5 Slice 18.1, decision D7): one `request_id`, an `x-request-id`
    // response header, and exactly one `grax_server::access` event — `/health`'s ENCODING is
    // otherwise unchanged. Snapshot validation or bounded encoding can now fail through the same
    // sanitized typed path as every other correlated control/admin request.
    let request_id = state.service().next_request_id();
    let start = std::time::Instant::now();
    let result = health_response(&state);
    finalize_with_correlation(&request_id, "GET /health", "none", start, result)
}

/// The longest `GET /ready` document: every reason, both holds and the largest numbers fit.
const MAX_READINESS_RESPONSE_ENCODED_BYTES: usize = 2 * 1024;

/// `GET /ready`: whether to send the server work, with 503 when not. It reads one readiness
/// snapshot and nothing else, so it calls no engine and answers where `/health` cannot.
async fn handle_ready(State(state): State<AppState>) -> Response {
    let request_id = state.service().next_request_id();
    let start = std::time::Instant::now();
    let result = ready_response(&state);
    finalize_with_correlation(&request_id, "GET /ready", "none", start, result)
}

fn ready_response(state: &AppState) -> Result<Response, HttpAdapterError> {
    let document = crate::admin::readiness_document(&state.service().readiness());
    let status = match document.readiness {
        WireReadiness::Ready | WireReadiness::Degraded => StatusCode::OK,
        WireReadiness::NotReady => StatusCode::SERVICE_UNAVAILABLE,
    };
    let body = encode_buffered_json_value(&document, MAX_READINESS_RESPONSE_ENCODED_BYTES)
        .map_err(HttpAdapterError::Encode)?;
    Ok(json_response(status, body))
}

/// Build the `/health` response beneath its server-owned complete-health ceiling. This dedicated cap
/// includes the fixed envelope around the already-bounded capability advertisement and is unrelated
/// to `HttpConfig::max_response_bytes`. `state` is the one shared
/// [`crate::admin::health_service_state_to_wire`] projection's output, never a second independent
/// lifecycle-to-wire mapping.
fn health_response(state: &AppState) -> Result<Response, HttpAdapterError> {
    let svc = state.service();
    let capabilities = match svc.capability_snapshot_state().as_ref() {
        CapabilitySnapshotState::Ready(snapshot) => snapshot.advertisement().clone(),
        CapabilitySnapshotState::Failed(code) => {
            return Err(HttpAdapterError::Capability(*code));
        }
    };
    let identity = grax::build_identity();
    // One reading: the service state and everything read with it cannot disagree.
    let snapshot = svc.readiness();
    let (storage_health, memory_pressure) = crate::admin::health_storage_to_wire(&snapshot);
    let (lifecycle, readiness, reasons) = crate::admin::health_readiness_to_wire(&snapshot);
    let health = WireHealthResponse {
        format_version: WIRE_VERSION,
        state: lifecycle,
        active_reads: svc.active_reads() as u64,
        active_writes: svc.active_writes() as u64,
        read_queue_depth: svc.read_queue_depth() as u64,
        reserved_bytes: svc.reserved_bytes() as u64,
        scheduler_id: svc.scheduler_id(),
        config_fingerprint: svc.config_fingerprint(),
        capabilities,
        storage_engine: identity.storage_engine.persisted_name().to_owned(),
        schema_version: identity.schema_version,
        build_version: identity.build_version.to_owned(),
        storage_health,
        memory_pressure,
        readiness,
        reasons,
        generation: snapshot.generation,
        holds: crate::admin::health_holds_to_wire(&snapshot),
    };
    let body = encode_buffered_json_value(&health, MAX_HEALTH_RESPONSE_ENCODED_BYTES)
        .map_err(HttpAdapterError::Encode)?;
    Ok(json_response(StatusCode::OK, body))
}

/// The uniform failure surface for this adapter (Phase 5 Slices 13b/18). Every arm has a
/// [`HttpAdapterError::code`] so [`error_response`] builds ONE uniform
/// [`grax_wire::WireErrorResponse`] regardless of WHERE in the pipeline a failure originated (body
/// read, request decode, query execution/draining, response encoding, admin-request validation, or a
/// governed admin service call), each mapped to its exhaustive HTTP status via
/// [`HttpAdapterError::status`] (Slice 14a, Decisions D2/D2b).
#[derive(Debug)]
pub(crate) enum HttpAdapterError {
    /// The raw request body could not be read/collected.
    BodyRead,
    /// The request body did not arrive in time → `DeadlineExceeded`/408.
    BodyTimeout,
    /// The request body exceeded `HttpConfig::max_request_bytes` before any decode began.
    RequestTooLarge,
    /// The memory ceiling had no room for the body, or for what decoding it could take.
    NoRoom,
    /// A request body failed to decode: `grax_wire::decode_query_request` for
    /// `POST /query`, `decode_cancel_request` for `POST /query/cancel`, or the
    /// `WireIndexDdlRequest` decode for `POST`/`DELETE /indexes`.
    Decode(WireError),
    /// `ExecutionService::execute_query` failed, or draining the resulting live read handle failed
    /// mid-stream.
    Query(ServerQueryError),
    /// Query-handle registration failed before engine admission, or an owner-cancel target was not
    /// controllable.
    Control(ErrorCode),
    /// Converting a successful outcome into wire DTOs, or capped-encoding it into bytes, failed
    /// (e.g. an unresolved entity name or a genuine response-buffer overflow).
    Encode(WireError),
    /// A governed admin read ([`ExecutionService::index_job`], [`ExecutionService::list_indexes`], or
    /// [`ExecutionService::schema`]) failed (Phase 5 Slice 18, decision D10) — status/code derived
    /// from the storage-authoritative [`ServerAdminError::code`].
    Admin(ServerAdminError),
    /// A `GET /index-jobs/{id}` resolved to no such durable job (`Ok(None)`) → `IndexJobNotFound`/404.
    AdminNotFound,
    /// A `{id}` path segment was not a valid `u32` → `InvalidArgument`/400.
    InvalidPathId,
    /// A `POST`/`DELETE /indexes` `{label, property}` field failed `grax_query::validate_identifier`
    /// → `InvalidArgument`/400 (a structured-field validation error, decision D1). Distinct input
    /// surface from the statement path's `SyntaxError`.
    InvalidArgument,
    /// A request that needs a JSON content type has none → `InvalidArgument`/415.
    UnsupportedMediaType,
    /// The immutable service capability snapshot failed construction before transport projection.
    Capability(CapabilitySnapshotFailureCode),
    /// A structurally-impossible internal state (decision D1) → `InternalError`/500 — e.g. a
    /// `CREATE`/`DROP INDEX` synthesized statement that somehow yields a read outcome or a non-`Ddl`
    /// write outcome.
    Internal,
}

impl HttpAdapterError {
    /// The stable, transport-neutral classification of this error — exhaustive, no wildcard. Used
    /// only for the response BODY's sanitized message text; the HTTP STATUS comes from
    /// [`HttpAdapterError::status`] instead (Slice 14a, Design Decision D2b — some adapter-native
    /// request-input variants have a status of their own, whatever their `code()` maps to).
    fn code(&self) -> ErrorCode {
        match self {
            HttpAdapterError::BodyRead => ErrorCode::CodecError,
            HttpAdapterError::BodyTimeout => ErrorCode::DeadlineExceeded,
            HttpAdapterError::RequestTooLarge => ErrorCode::RequestTooLarge,
            HttpAdapterError::NoRoom => ErrorCode::ResourceLimit,
            HttpAdapterError::Decode(e) => e.code(),
            HttpAdapterError::Query(e) => e.code(),
            HttpAdapterError::Control(code) => *code,
            HttpAdapterError::Encode(e) => e.code(),
            HttpAdapterError::Admin(e) => e.code(),
            HttpAdapterError::AdminNotFound => ErrorCode::IndexJobNotFound,
            HttpAdapterError::InvalidPathId
            | HttpAdapterError::InvalidArgument
            | HttpAdapterError::UnsupportedMediaType => ErrorCode::InvalidArgument,
            HttpAdapterError::Capability(code) => code.error_code(),
            HttpAdapterError::Internal => ErrorCode::InternalError,
        }
    }

    /// The HTTP status for this error (Slice 14a, Design Decision D2b).
    ///
    /// [`HttpAdapterError::BodyRead`] and [`HttpAdapterError::Decode`] are adapter-native
    /// REQUEST-INPUT failures — a malformed/unreadable request body — so they are hardcoded to `400
    /// Bad Request` regardless of the `ErrorCode` their [`HttpAdapterError::code`] happens to reuse
    /// for message purposes (both surface as `ErrorCode::CodecError`, which maps to `500` at the
    /// core-code level per D2, because that core code's real meaning is a storage-side codec
    /// failure — not "you sent invalid JSON"). [`HttpAdapterError::UnsupportedMediaType`] is `415
    /// Unsupported Media Type`, though its `code()` is `InvalidArgument`. Every other variant
    /// derives its status from [`http_status_for`] of its `code()` (a `Query`/`Encode` failure gets its true,
    /// exhaustively-mapped status).
    fn status(&self) -> StatusCode {
        match self {
            HttpAdapterError::BodyRead | HttpAdapterError::Decode(_) => StatusCode::BAD_REQUEST,
            HttpAdapterError::UnsupportedMediaType => StatusCode::UNSUPPORTED_MEDIA_TYPE,
            HttpAdapterError::BodyTimeout => StatusCode::REQUEST_TIMEOUT,
            HttpAdapterError::RequestTooLarge
            | HttpAdapterError::NoRoom
            | HttpAdapterError::Query(_)
            | HttpAdapterError::Control(_)
            | HttpAdapterError::Encode(_)
            | HttpAdapterError::Admin(_)
            | HttpAdapterError::AdminNotFound
            | HttpAdapterError::InvalidPathId
            | HttpAdapterError::InvalidArgument
            | HttpAdapterError::Capability(_)
            | HttpAdapterError::Internal => http_status_for(self.code()),
        }
    }

    /// Preserve a nested dispatch [`StatementFailure`] verbatim so its partial PROFILE plan reaches
    /// the wire response. Adapter-native and other non-statement causes remain code-only failures.
    fn into_statement_failure(self) -> StatementFailure {
        match self {
            HttpAdapterError::Query(error) => error.into_statement_failure(),
            other => StatementFailure::new(other.code()),
        }
    }
}

/// The `POST /query` handler: `State` FIRST, the raw body-consuming [`Request`] LAST (axum's own
/// compile-time-enforced extractor ordering rule) — never a `Bytes`/`Json<T>` extractor anywhere in
/// the parameter list (Decision D3).
///
/// **Correlation + access log (Phase 5 Slice 16a).** A `request_id` is generated ONCE here (from the
/// shared service's monotonic counter) and threaded into [`ExecutionService::execute_query`] so the
/// query-log line for this request carries the same raw id. Whichever way the request resolves —
/// success OR a typed failure — exactly one `grax_server::access` event is emitted, carrying the raw
/// `request_id`, the operation, the resolved `mode`/`framing` (absent for a pre-decode failure), the
/// final HTTP status, the failure `code` (if any), the execution `lane` (read/write/parse/none), and
/// the measured latency — and carrying NO statement text and NO parameter values (ADR-038). The
/// outcome is computed first, then logged, then rendered, so the access line fires for both the `Ok`
/// and `Err` return paths without changing response semantics.
async fn handle_query(State(state): State<AppState>, request: Request) -> Response {
    let request_id = state.service.next_request_id();
    let start = std::time::Instant::now();
    let mut mode: Option<QueryMode> = None;
    let mut framing: Option<WireFramingPreference> = None;
    let mut lane: Option<&'static str> = None;
    // S3a-c Story 15: set only for an `Ok` result that is actually an admitted-failure
    // `WireTerminalEnvelope` (never for a genuine success), so the access log below reports its
    // real code instead of `None`.
    let mut admitted_code: Option<ErrorCode> = None;
    let result = handle_query_inner(
        state,
        &request_id,
        &mut mode,
        &mut framing,
        &mut lane,
        &mut admitted_code,
        request,
    )
    .await;
    let latency_us = start.elapsed().as_micros() as u64;
    // One access event covering BOTH outcomes (a success has no error `code`; a pre-decode failure has
    // no resolved `mode`/`framing`). No statement/params ever appear on this event (ADR-038).
    let (status, code): (u16, Option<ErrorCode>) = match &result {
        Ok(response) => (response.status().as_u16(), admitted_code),
        Err(err) => (err.status().as_u16(), Some(err.code())),
    };
    // The execution lane that handled it: set by the inner body on the success path (read vs writer
    // lane); for a failure that never reached a lane, derived from the failure class (a pre-execution
    // body-read/decode/encode failure never selected one).
    let lane: &str = lane.unwrap_or(match &result {
        Err(HttpAdapterError::Query(e)) => match e {
            ServerQueryError::Control(_) => "none",
            ServerQueryError::Parse(_) => "parse",
            ServerQueryError::Read(_) => "read",
            ServerQueryError::Write(_) => "write",
        },
        _ => "none",
    });
    tracing::info!(
        target: "grax_server::access",
        // A RAW `&str` (via `record_str`, NOT the `%`/Display adapter's `record_debug`) so it joins
        // byte-for-byte with the query-log line's raw `request_id` (Slice 16a cross-cutting decision 3).
        request_id = request_id.as_str(),
        op = "POST /query",
        mode = ?mode,
        framing = ?framing,
        status,
        code = ?code,
        lane,
        latency_us,
    );
    match result {
        Ok(response) => response,
        Err(err) => error_response(err),
    }
}

/// The handler's real body, returning a typed [`HttpAdapterError`] on every failure so
/// [`handle_query`] can funnel them all through the SAME uniform error response. `request_id` is the
/// caller-generated correlation id threaded into `execute_query` (Slice 16a); `mode_out` is set to the
/// resolved [`QueryMode`] as soon as the request decodes, so [`handle_query`]'s access line can report
/// it (it stays `None` for a body-read/decode failure that never resolved a mode).
async fn handle_query_inner(
    state: AppState,
    request_id: &str,
    mode_out: &mut Option<QueryMode>,
    framing_out: &mut Option<WireFramingPreference>,
    lane_out: &mut Option<&'static str>,
    code_out: &mut Option<ErrorCode>,
    request: Request,
) -> Result<Response, HttpAdapterError> {
    // 1. Manual, extractor-bypassing bounded body collection (Decision D3): no axum extractor's
    //    `DefaultBodyLimit` machinery runs ahead of this module's own uniform error handling. The
    //    request-size limit is enforced before UTF-8/JSON/version/structural decode.
    // HTTP/1 only, where what the socket takes is this response's. Absent too for a router served
    // without one, as in process.
    let connection = request
        .extensions()
        .get::<ConnectInfo<ConnectionHandle>>()
        .filter(|_| request.version() != Version::HTTP_2)
        .map(|info| info.0.clone());
    let call = request.extensions().get::<Arc<CallTurn>>().cloned();
    let body = request.into_body();
    let governor = state.service.governor();
    let ReceivedBody { bytes, room } =
        collect_request_body(body, state.max_request_bytes, governor, 0).await?;

    // 2. Version probe, then structural decode (including Slice 17a's cell depth/raw-span caps).
    let req = decode_query_request(&bytes).map_err(HttpAdapterError::Decode)?;
    // A queued write can wait a long time, so nothing keeps a second copy of its parameters.
    drop(bytes);
    let normalized_deadline = state
        .service
        .normalize_query_deadline(req.requested_deadline.map(|deadline| deadline.timeout_ms))
        .map_err(HttpAdapterError::Control)?;
    let response_deadline = normalized_deadline.deadline;

    // 3. Map WireExecutionMode -> the grax-server-native QueryMode (a trivial 3-arm match;
    //    ExecutionService itself takes on no grax-wire dependency) and take the converted params.
    let mode = match req.mode {
        WireExecutionMode::Auto => QueryMode::Auto,
        WireExecutionMode::Read => QueryMode::Read,
        WireExecutionMode::Write => QueryMode::Write,
    };
    *mode_out = Some(mode);
    // What the parameters and the statement text hold stays charged, and goes with them.
    let params = req.params.map_err(HttpAdapterError::Decode)?;
    let params = Parameters::decoded(params, room, req.statement.capacity());
    let framing = req.framing;
    let query_handle = req.query_handle.clone();
    *framing_out = Some(framing);

    // 4. Execute through the ONE unified, parse-once engine-contract entry point, threading the
    //    caller-generated correlation id (so the query-log line joins with this request's access line)
    //    and `lane_out` (so the access line reports the ACTUAL dispatch lane the service selected —
    //    a read-class `EXPLAIN`/read-`PROFILE` runs on the read executor yet folds into
    //    `QueryOutcome::Write`, so the lane can only be known from the service's classification, never
    //    inferred from the `QueryOutcome` variant).
    let cancellation = CancellationToken::new();
    let query_registration = state
        .service
        .register_query(
            QueryHandle::from_wire(req.query_handle),
            cancellation.clone(),
        )
        .map_err(|code| {
            // Normalize handle-admission logs with malformed/noncanonical handle failures.
            *mode_out = None;
            *framing_out = None;
            HttpAdapterError::Control(code)
        })?;
    // S3a-c Story 15: retained so a later admitted failure can build a winner-derived
    // `WireTerminalEnvelope` instead of the flat pre-admission `WireErrorResponse` (which a failed
    // `PROFILE` with a plan still gets, as only it has a member for one) — mirrors the
    // exact clone pattern `service.rs`'s own `execute_query_controlled` already uses.
    let terminal_registration = query_registration.clone();
    let control =
        ExecutionControl::registered(cancellation, normalized_deadline, query_registration)
            .sent_by_transport();
    // H3 (HC4): a buffered JSON read records its terminal only after its complete response is
    // built, so the registry winner agrees with what the client receives.
    let control = match framing {
        WireFramingPreference::Json => control.with_buffered_consumer_terminal(),
        WireFramingPreference::Ndjson => control,
    };
    let outcome = state
        .service
        .execute_query_controlled(
            mode,
            req.statement,
            params,
            Some(request_id),
            lane_out,
            control,
        )
        .await;
    let outcome = match outcome {
        Ok(outcome) => outcome,
        Err(error) if terminal_registration.was_admitted() => {
            let winner = terminal_registration
                .terminal_outcome()
                .expect("an admitted query that failed always has a claimed terminal winner");
            let winner = failed_winner(winner, error.code());
            // A failed PROFILE's plan goes out in an error response, which has a member for it. A
            // terminal object has none, and a reason answer stays a terminal object.
            let failure = error.into_statement_failure();
            let has_plan = failure.partial_plan.is_some();
            if let QueryTerminalOutcome::Error(code) = winner {
                if let Some(body) = error_body_with_plan(code, &failure, state.max_response_bytes) {
                    *code_out = Some(code);
                    return Ok(json_response(http_status_for(code), body));
                }
            }
            let (code, envelope) = admitted_terminal_envelope(
                query_handle.clone(),
                winner,
                terminal_registration.effective_deadline(),
                0,
            );
            let mut response = encode_admitted_terminal(
                framing,
                http_status_for(code),
                code,
                envelope,
                state.max_response_bytes,
                code_out,
            )?;
            if has_plan {
                response.headers_mut().insert(
                    PARTIAL_PLAN_HEADER,
                    HeaderValue::from_static(PARTIAL_PLAN_OMITTED),
                );
            }
            return Ok(response);
        }
        Err(error) => return Err(HttpAdapterError::Query(error)),
    };
    let effective_deadline = wire_effective_deadline(terminal_registration.effective_deadline());

    match outcome {
        // 5. Write / Ddl / Plan (every non-Read outcome): committed mutations retain the Slice 14a
        //    Committed fallback. A read-lane EXPLAIN/read-PROFILE has no mutation to acknowledge, so
        //    failed plan delivery is a typed encode error instead. NDJSON emits the same WireResponse
        //    envelope as one newline-terminated record under max_response_bytes (never
        //    max_batch_bytes).
        ResolvedQueryOutcome::Write(resolved) => {
            let committed_fallback = committed_fallback_for(&resolved.outcome, *lane_out);
            let conversion = match resolved.names {
                Ok(names) => convert_outcome(resolved.outcome, &names),
                Err(error) => Err(WireError::Codec(error.to_string())),
            }
            .map(|mut wire| {
                wire.handle = Some(query_handle.clone());
                wire.effective_deadline = effective_deadline;
                wire
            });
            let (content_type, encode): (_, fn(&WireResponse, usize) -> Result<_, _>) =
                match framing {
                    WireFramingPreference::Json => ("application/json", encode_buffered_json),
                    WireFramingPreference::Ndjson => ("application/x-ndjson", |wire, cap| {
                        encode_ndjson_record_capped(wire, cap).map(String::into_bytes)
                    }),
                };
            let encoded = conversion
                .and_then(|wire| {
                    wire.validate_response_sizes(state.service.max_batch_bytes())?;
                    encode(&wire, state.max_response_bytes)
                })
                .map_err(HttpAdapterError::Encode);
            // The answer is memory held until the client has taken it.
            let held = encoded.and_then(|bytes| {
                let charge = state
                    .service
                    .hold_answer(bytes.capacity())
                    .map_err(|limit| {
                        HttpAdapterError::Query(ServerQueryError::Read(ServerReadError::Resource(
                            limit,
                        )))
                    })?;
                Ok((bytes, Some(charge)))
            });
            let (bytes, charge) = match held {
                Ok(held) => held,
                Err(_) if committed_fallback => {
                    let committed = WireResponse {
                        handle: Some(query_handle.clone()),
                        effective_deadline,
                        format_version: WIRE_VERSION,
                        body: WireResponseBody::Committed,
                    };
                    let bytes = encode(&committed, state.max_response_bytes).expect(
                        "Committed envelope, newline included, always fits above the \
                         MIN_RESPONSE_BYTES floor enforced by router()",
                    );
                    (bytes, None)
                }
                Err(error) => return Err(error),
            };
            Ok(held_response(content_type, bytes, None, charge))
        }
        // 6. Read: JSON retains the existing incremental buffered path unchanged. NDJSON primes the
        //    header plus first row (or, for an empty result, the terminal record) before constructing
        //    the 200 response, then
        //    hands the live handle/current owned batch to the pull-driven body.
        ResolvedQueryOutcome::Read(mut handle) => match framing {
            WireFramingPreference::Json => {
                let columns = handle.columns().to_vec();
                let effective_deadline = wire_effective_deadline(handle.effective_deadline());
                let mut writer = match BufferedRowsWriter::start_with_cell_cap(
                    state.max_response_bytes,
                    state.service.max_batch_bytes(),
                    WIRE_VERSION,
                    Some(query_handle.clone()),
                    effective_deadline,
                    &columns,
                ) {
                    Ok(writer) => writer,
                    Err(e) => {
                        handle.abort_with_error(e.code());
                        return Err(HttpAdapterError::Encode(e));
                    }
                };
                loop {
                    match next_http_batch(&mut handle, response_deadline).await {
                        Ok(Some(batch)) => {
                            // `batch.rows()` BORROWS (never `into_rows()`): the batch's
                            // `OutputChannel` reservation stays charged through conversion+write,
                            // matching `ServerReadHandle`'s own documented contract. `batch` drops
                            // normally at the end of THIS match arm, releasing the charge only once
                            // every row in it has been converted and written.
                            if let Err(e) = write_batch_rows(&mut writer, &batch) {
                                handle.abort_with_error(e.code());
                                return Err(HttpAdapterError::Encode(e));
                            }
                        }
                        Ok(None) => {
                            // The consumer's claim is final (H3): `Clean` once the whole
                            // response, suffix included, fits; otherwise its encoding error. The
                            // claim result decides what is sent, so a cause or error that won
                            // first (AC10) is projected with zero rows: buffered JSON is atomic and
                            // its accumulated rows are discarded unsent.
                            let finished = writer.finish();
                            // The answer is memory held until the client has taken it.
                            let charged = finished
                                .as_ref()
                                .ok()
                                .map(|bytes| {
                                    state
                                        .service
                                        .governor()
                                        .try_reserve(MemoryOwner::OutputChannel, bytes.capacity())
                                        .map_err(ServerReadError::Resource)
                                })
                                .transpose();
                            let claimed = match (&finished, &charged) {
                                (Err(e), _) => QueryTerminalOutcome::Error(e.code()),
                                (_, Err(e)) => QueryTerminalOutcome::Error(e.code()),
                                _ => QueryTerminalOutcome::Clean,
                            };
                            let winner = handle.finalize_buffered(claimed);
                            // An answer there is no room to hold fails the read like any other
                            // failure of the statement.
                            if let Some(winner) = winner.filter(|winner| {
                                *winner != QueryTerminalOutcome::Clean
                                    && (*winner != claimed || charged.is_err())
                            }) {
                                let effective_deadline = handle.effective_deadline();
                                drop(handle);
                                let (code, envelope) = admitted_terminal_envelope(
                                    query_handle.clone(),
                                    winner,
                                    effective_deadline,
                                    0,
                                );
                                return encode_admitted_terminal(
                                    WireFramingPreference::Json,
                                    http_status_for(code),
                                    code,
                                    envelope,
                                    state.max_response_bytes,
                                    code_out,
                                );
                            }
                            let bytes = finished.map_err(HttpAdapterError::Encode)?;
                            let charge = charged
                                .map_err(|e| HttpAdapterError::Query(ServerQueryError::Read(e)))?;
                            return Ok(held_response(
                                "application/json",
                                bytes,
                                handle.take_lease(),
                                charge,
                            ));
                        }
                        Err(e) => {
                            // An admitted read that failed always owes a truthful terminal, even on
                            // the winner-free `Internal` routes.
                            ensure_error_winner(&mut handle, e.code());
                            let winner = handle.terminal_outcome();
                            let effective_deadline = handle.effective_deadline();
                            drop(handle);
                            if let Some(winner) = winner {
                                let (code, envelope) = admitted_terminal_envelope(
                                    query_handle.clone(),
                                    winner,
                                    effective_deadline,
                                    // Buffered JSON is atomic: the partially-accumulated rows in
                                    // `writer` are discarded unsent, so ZERO rows were delivered.
                                    // Reporting the writer's accumulated count would contradict
                                    // `WireTerminalStats`'s "rows delivered before this terminal".
                                    0,
                                );
                                return encode_admitted_terminal(
                                    WireFramingPreference::Json,
                                    http_status_for(code),
                                    code,
                                    envelope,
                                    state.max_response_bytes,
                                    code_out,
                                );
                            }
                            return Err(HttpAdapterError::Query(ServerQueryError::Read(e)));
                        }
                    }
                }
            }
            WireFramingPreference::Ndjson => {
                prime_ndjson_read(
                    handle,
                    state.service.max_batch_bytes(),
                    query_handle,
                    response_deadline,
                    Stall {
                        limit: state.service.slow_client_timeout(),
                        progress: Progress::http(connection, call),
                    },
                    code_out,
                )
                .await
            }
        },
    }
}

/// Whether a completed outcome has already committed a mutation and therefore requires the
/// commit-truthful `Committed` fallback if its detailed response cannot be delivered.
pub(crate) fn committed_fallback_for(outcome: &StatementOutcome, lane: Option<&str>) -> bool {
    match outcome {
        StatementOutcome::Write { .. } | StatementOutcome::Ddl { .. } => true,
        StatementOutcome::Plan { .. } => lane == Some("write"),
        StatementOutcome::Rows { .. } => false,
    }
}

/// Prime a read stream far enough that its header and first row (or, for an empty result, the
/// terminal record) are fully encoded before a `200` response exists — so nothing has streamed yet
/// and this call still owns the response status.
///
/// A pre-row drive failure on an ADMITTED query (S3a-c Story 15) therefore does NOT go through
/// [`error_response`]: `ensure_error_winner` guarantees a recorded winner, so it returns a
/// `header + winner-derived terminal` pair under that winner's own status (e.g. `504` for a
/// `Deadline` winner). `error_response` is reached from here only for an ENCODE failure.
async fn prime_ndjson_read(
    mut handle: crate::ServerReadHandle,
    max_batch_bytes: usize,
    query_handle: grax_wire::WireQueryHandle,
    deadline: Deadline,
    stall: Stall,
    code_out: &mut Option<ErrorCode>,
) -> Result<Response, HttpAdapterError> {
    let columns = handle.columns().to_vec();
    let header_record = WireNdjsonRecord::Header(WireNdjsonHeader {
        format_version: WIRE_VERSION,
        columns: columns.clone(),
    });
    let header_line = match encode_ndjson_record_capped(&header_record, max_batch_bytes) {
        Ok(line) => line,
        Err(error) => {
            handle.abort_with_error(error.code());
            return Err(HttpAdapterError::Encode(error));
        }
    };

    loop {
        match next_http_batch(&mut handle, deadline).await {
            Ok(Some(batch)) if batch.rows().is_empty() => {
                // Empty batches carry no row record; drop their owned charge and keep driving until
                // the first real row or the terminal outcome.
            }
            Ok(Some(batch)) => {
                let first_row = match encode_ndjson_row(
                    &batch.rows()[0],
                    batch.names(),
                    columns.len(),
                    max_batch_bytes,
                ) {
                    Ok(row) => row,
                    Err(error) => {
                        handle.abort_with_error(error.code());
                        return Err(HttpAdapterError::Encode(error));
                    }
                };
                let primed_chunk = join_primed_lines(header_line, first_row);
                let body = NdjsonBody {
                    handle: Some(handle),
                    current_batch: Some(batch),
                    row_idx: 1,
                    rows_returned: 1,
                    primed_chunk: Some(primed_chunk),
                    columns,
                    max_batch_bytes,
                    phase: NdjsonBodyPhase::Streaming,
                    query_handle,
                    timer: deadline_timer(deadline),
                };
                return Ok(ndjson_stream_response(body, stall));
            }
            Ok(None) => {
                // A cause that won AFTER the drive computed its `Done` leaves the registry
                // disagreeing with this otherwise-clean result; the winner is authoritative (AC10).
                let (terminal_status, terminal_record) = match overriding_winner(&handle) {
                    Some(winner) => {
                        let (code, envelope) = admitted_terminal_envelope(
                            query_handle.clone(),
                            winner,
                            handle.effective_deadline(),
                            0,
                        );
                        *code_out = Some(code);
                        (http_status_for(code), WireNdjsonRecord::Terminal(envelope))
                    }
                    None => (
                        StatusCode::OK,
                        WireNdjsonRecord::Terminal(WireTerminalEnvelope {
                            format_version: WIRE_VERSION,
                            handle: Some(query_handle.clone()),
                            effective_deadline: wire_effective_deadline(
                                handle.effective_deadline(),
                            ),
                            body: WireTerminalBody::Clean {
                                stats: WireTerminalStats { rows_returned: 0 },
                            },
                        }),
                    ),
                };
                let terminal_line =
                    match encode_ndjson_record_capped(&terminal_record, max_batch_bytes) {
                        Ok(line) => line,
                        Err(error) => {
                            handle.abort_with_error(error.code());
                            return Err(HttpAdapterError::Encode(error));
                        }
                    };
                let primed_chunk = join_primed_lines(header_line, terminal_line);
                drop(handle);
                let body = NdjsonBody {
                    handle: None,
                    current_batch: None,
                    row_idx: 0,
                    rows_returned: 0,
                    primed_chunk: Some(primed_chunk),
                    columns,
                    max_batch_bytes,
                    phase: NdjsonBodyPhase::Done,
                    query_handle,
                    timer: None,
                };
                return Ok(ndjson_stream_response_with_status(
                    terminal_status,
                    body,
                    stall,
                ));
            }
            Err(e) => {
                // An admitted read that failed during priming always owes a truthful terminal.
                ensure_error_winner(&mut handle, e.code());
                if let Some(winner) = handle.terminal_outcome() {
                    let effective_deadline = handle.effective_deadline();
                    let (code, envelope) = admitted_terminal_envelope(
                        query_handle.clone(),
                        winner,
                        effective_deadline,
                        0,
                    );
                    let terminal_line = match encode_ndjson_record_capped(
                        &WireNdjsonRecord::Terminal(envelope),
                        max_batch_bytes,
                    ) {
                        Ok(line) => line,
                        Err(error) => {
                            handle.abort_with_error(error.code());
                            return Err(HttpAdapterError::Encode(error));
                        }
                    };
                    drop(handle);
                    let primed_chunk = join_primed_lines(header_line, terminal_line);
                    let body = NdjsonBody {
                        handle: None,
                        current_batch: None,
                        row_idx: 0,
                        rows_returned: 0,
                        primed_chunk: Some(primed_chunk),
                        columns,
                        max_batch_bytes,
                        phase: NdjsonBodyPhase::Done,
                        query_handle,
                        timer: None,
                    };
                    *code_out = Some(code);
                    return Ok(ndjson_stream_response_with_status(
                        http_status_for(code),
                        body,
                        stall,
                    ));
                }
                return Err(HttpAdapterError::Query(ServerQueryError::Read(e)));
            }
        }
    }
}

fn deadline_timer(deadline: Deadline) -> Option<Pin<Box<tokio::time::Sleep>>> {
    deadline
        .instant()
        .map(|at| Box::pin(tokio::time::sleep_until(tokio::time::Instant::from_std(at))))
}

async fn next_http_batch(
    handle: &mut crate::ServerReadHandle,
    deadline: Deadline,
) -> Result<Option<ServerReadBatch>, crate::ServerReadError> {
    match deadline_timer(deadline) {
        Some(timer) => {
            tokio::select! {
                biased;
                _ = timer => {
                    handle.expire_deadline();
                    // S3a-c Story 15/16, AC10: a fired timer is not a won claim. If the producer
                    // already claimed its real terminal while this future was parked,
                    // `expire_deadline`'s claim LOST (and, per claim-before-signal, cancelled
                    // nothing). Reporting `DeadlineExceeded` anyway would hand the projector a
                    // winner it disagrees with — a `Clean` winner would then fall through the
                    // defensive `InternalError` arm. Keep draining to the real winner instead.
                    // A buffered JSON `Done` carries no producer claim (H3), so there a timer that
                    // is ready before the consumer observes `Done` claims Deadline.
                    if handle.terminal_outcome()
                        == Some(QueryTerminalOutcome::Reason(WireTerminalReason::Deadline))
                    {
                        return Err(crate::ServerReadError::DeadlineExceeded);
                    }
                    handle.next_resolved_batch().await
                }
                result = handle.next_resolved_batch() => result,
            }
        }
        None => handle.next_resolved_batch().await,
    }
}

/// Convert one borrowed core row to the canonical tagged wire-cell model and cap-encode its
/// NDJSON row record. `column_capacity` is the header width and avoids an avoidable reallocation on
/// the normal aligned-row path.
fn encode_ndjson_row(
    row: &[grax_core::ResultCell],
    resolver: &dyn grax_wire::EntityNameResolver,
    column_capacity: usize,
    max_batch_bytes: usize,
) -> Result<String, WireError> {
    let mut values = Vec::with_capacity(column_capacity);
    for cell in row {
        values.push(convert_value(cell, resolver)?);
    }
    for cell in &values {
        cell.validate_response_size(max_batch_bytes)?;
    }
    encode_ndjson_record_capped(
        &WireNdjsonRecord::Row(WireNdjsonRow { values }),
        max_batch_bytes,
    )
}

fn body_error(error: axum::Error) -> HttpAdapterError {
    if error.into_inner().is::<BodyTimedOut>() {
        HttpAdapterError::BodyTimeout
    } else {
        HttpAdapterError::BodyRead
    }
}

/// What a request that the memory ceiling has no room for is told.
const NO_ROOM_MESSAGE: &str = "The request needs more memory than is free now.";

/// A request body, and the room it holds under the memory ceiling for itself and for decoding it.
pub(crate) struct ReceivedBody {
    pub(crate) bytes: Bytes,
    pub(crate) room: Reservation,
}

impl ReceivedBody {
    /// Decodes the body and gives it and its room back.
    pub(crate) fn decode<T>(
        self,
        decode: impl FnOnce(&[u8]) -> Result<T, WireError>,
    ) -> Result<T, HttpAdapterError> {
        decode(&self.bytes).map_err(HttpAdapterError::Decode)
    }
}

/// Collect an axum request body without ever retaining more than `max_request_bytes`. The buffer is
/// charged as it grows, whatever length the request announces, and then what decoding it can take.
/// Nothing is asked of the governor for a body of up to `free` bytes.
pub(crate) async fn collect_request_body(
    body: Body,
    max_request_bytes: usize,
    governor: &MemoryGovernor,
    free: usize,
) -> Result<ReceivedBody, HttpAdapterError> {
    let no_room = |_| HttpAdapterError::NoRoom;
    let mut body = Box::pin(body);
    let mut room = governor
        .try_reserve(MemoryOwner::Query, 0)
        .map_err(no_room)?;
    let mut collected = BytesMut::new();
    loop {
        let next = std::future::poll_fn(|cx| HttpBody::poll_frame(body.as_mut(), cx)).await;
        let Some(frame) = next else {
            if free == 0 || collected.len() > free {
                room.try_grow(decode_memory_bound(&collected))
                    .map_err(no_room)?;
            }
            let bytes = collected.freeze();
            return Ok(ReceivedBody { bytes, room });
        };
        let frame = frame.map_err(body_error)?;
        let Ok(data) = frame.into_data() else {
            continue;
        };
        let projected = collected
            .len()
            .checked_add(data.len())
            .ok_or(HttpAdapterError::RequestTooLarge)?;
        if projected > max_request_bytes {
            return Err(HttpAdapterError::RequestTooLarge);
        }
        if projected > collected.capacity() {
            let mut capacity = (collected.capacity().saturating_mul(2))
                .min(max_request_bytes)
                .max(projected);
            let old = room.bytes();
            if projected <= free {
                capacity = capacity.min(free);
            } else {
                // Both buffers are held while one is copied to the other.
                room.try_grow(capacity).map_err(no_room)?;
            }
            let mut grown = BytesMut::with_capacity(capacity);
            grown.extend_from_slice(&collected);
            // The old buffer is freed before its room is given back.
            collected = grown;
            room.shrink(old);
        }
        collected.extend_from_slice(&data);
    }
}

/// Combine two already-individually-capped record lines into the one primed first DATA frame.
fn join_primed_lines(first: String, second: String) -> Bytes {
    let mut bytes = first.into_bytes();
    bytes.extend_from_slice(second.as_bytes());
    Bytes::from(bytes)
}

/// Convert and write every row in `batch` into `writer`, via the BORROWED [`RowBatch::rows`]
/// accessor — never [`RowBatch::into_rows`], the documented embedding-host boundary that releases
/// the batch's `OutputChannel` charge early. The caller keeps `batch` alive (and thus its
/// reservation charged) for exactly as long as this call takes.
fn write_batch_rows(
    writer: &mut BufferedRowsWriter,
    batch: &ServerReadBatch,
) -> Result<(), WireError> {
    for row in batch.rows() {
        writer.write_result_row(row, batch.names())?;
    }
    Ok(())
}

/// A JSON response with the given `status` and an already-wire-encoded `Vec<u8>` body (no
/// `axum::Json<T>` — the bytes are encoded upstream). Callers pass the endpoint-specific success
/// status (`200 OK`, or `202 Accepted` for a `POST`/`DELETE /indexes` DDL acknowledgement); the error
/// path ([`error_response`]) passes the exhaustively-mapped status from [`HttpAdapterError::status`].
pub(crate) fn json_response(status: StatusCode, bytes: Vec<u8>) -> Response {
    (status, [(header::CONTENT_TYPE, "application/json")], bytes).into_response()
}

/// A buffered answer, which keeps the charge for its own bytes, and a read's admission, until the
/// transport has sent it or dropped it: until then it is memory still held.
fn held_response(
    content_type: &'static str,
    bytes: Vec<u8>,
    lease: Option<AdmissionLease>,
    charge: Option<Reservation>,
) -> Response {
    struct Held {
        bytes: Vec<u8>,
        _lease: Option<AdmissionLease>,
        _charge: Option<Reservation>,
    }
    impl AsRef<[u8]> for Held {
        fn as_ref(&self) -> &[u8] {
            &self.bytes
        }
    }
    let held = Bytes::from_owner(Held {
        bytes,
        _lease: lease,
        _charge: charge,
    });
    ([(header::CONTENT_TYPE, content_type)], held).into_response()
}

/// The status-parameterized one-shot NDJSON response for an
/// admitted-failure NDJSON record whose status is still free to be set (nothing has streamed yet).
fn ndjson_response_with_status(status: StatusCode, bytes: Vec<u8>) -> Response {
    (
        status,
        [(header::CONTENT_TYPE, "application/x-ndjson")],
        bytes,
    )
        .into_response()
}

/// How long a streamed answer's piece may wait for its client, and how that is seen.
struct Stall {
    limit: Duration,
    progress: Arc<Progress>,
}

/// A live NDJSON read response over the hand-rolled pull-driven body, always `200 OK` (the only
/// status this call site can ever legitimately report — a real row/header has committed to
/// streaming, or a clean empty-result terminal was reached).
fn ndjson_stream_response(body: NdjsonBody, stall: Stall) -> Response {
    ndjson_stream_response_with_status(StatusCode::OK, body, stall)
}

/// S3a-c Story 15/16: the priming-phase counterpart of [`ndjson_stream_response`] for a body whose
/// terminal is already fully primed and whose HTTP status is therefore still free to be set — an
/// admitted failure discovered before any row/header byte streamed can report its winner-derived
/// status (e.g. `504` for a `Deadline` winner), unlike a TRUE mid-stream failure
/// ([`NdjsonBody::finish_with_terminal`]), which can only affect body content because `200` was
/// already committed the moment streaming began.
fn ndjson_stream_response_with_status(
    status: StatusCode,
    body: NdjsonBody,
    stall: Stall,
) -> Response {
    (
        status,
        [(header::CONTENT_TYPE, "application/x-ndjson")],
        Body::new(Guarded::new(body, stall.limit, stall.progress)),
    )
        .into_response()
}

/// The error response of `code` that carries `failure`'s partial plan, when it has one that can be
/// encoded within `cap`.
fn error_body_with_plan(
    code: ErrorCode,
    failure: &StatementFailure,
    cap: usize,
) -> Option<Vec<u8>> {
    let plan = failure.partial_plan.clone()?;
    let response = convert_failure(&StatementFailure::with_partial_plan(code, plan));
    encode_buffered_json_value(&response, cap).ok()
}

/// The uniform error response (Slice 14a, Design Decisions D2/D2b): the status is [`err`'s exhaustive
/// `status()`](HttpAdapterError::status), carrying a sanitized [`grax_wire::WireErrorResponse`] built
/// from `err`'s stable [`ErrorCode`] — the SAME body shape a successful response's failure path
/// would produce, so a client never sees axum's own default rejection body.
pub(crate) fn error_response(err: HttpAdapterError) -> Response {
    let status = err.status();
    let no_room = matches!(err, HttpAdapterError::NoRoom);
    let failure = err.into_statement_failure();
    // `convert_failure` is infallible (Slice 14a, D5); only `to_json` of the error response itself
    // could conceivably fail, handled via the fixed fallback body rather than a panic.
    let mut wire_failure = convert_failure(&failure);
    if no_room {
        NO_ROOM_MESSAGE.clone_into(&mut wire_failure.message);
    }
    // Drop an unrepresentable partial PROFILE plan BEFORE encoding. Without this, `to_json` fails on
    // an over-deep document and the whole response degrades to the fixed INTERNAL_ERROR fallback,
    // replacing the real code; dropping the optional plan keeps the failure's own code and sanitized
    // message intact. This mirrors the gRPC error path.
    if wire_failure
        .partial_plan
        .as_ref()
        .is_some_and(|plan| to_json(plan).is_err())
    {
        wire_failure.partial_plan = None;
    }
    let body = to_json(&wire_failure).unwrap_or_else(|_| fallback_error_body());
    (status, [(header::CONTENT_TYPE, "application/json")], body).into_response()
}

/// The shared per-request correlation wrapper for control, admin, and health routes. Given the
/// once-generated `request_id`, the route `op`, its execution
/// `lane`, the request `start`, and the handler's typed `Result<Response, HttpAdapterError>`, it:
/// (1) renders the final response (`Ok` verbatim, `Err` through the uniform [`error_response`]);
/// (2) attaches `x-request-id: <request_id>` so the process-global test capture is filterable per
///     request;
/// (3) emits EXACTLY ONE `grax_server::access` event on both the `Ok` and `Err` paths — op/path,
///     status, code (if any), lane, latency, and the RAW `request_id` — carrying NO statement or
///     parameter values (ADR-038; not even the synthesized DDL statement).
///
/// The query-execution route is deliberately out of scope (it already emits its own correlated access
/// event); this wrapper covers owner control, admin routes, and health.
pub(crate) fn finalize_with_correlation(
    request_id: &str,
    op: &'static str,
    lane: &'static str,
    start: std::time::Instant,
    result: Result<Response, HttpAdapterError>,
) -> Response {
    let latency_us = start.elapsed().as_micros() as u64;
    let (status, code): (u16, Option<ErrorCode>) = match &result {
        Ok(response) => (response.status().as_u16(), None),
        Err(err) => (err.status().as_u16(), Some(err.code())),
    };
    tracing::info!(
        target: "grax_server::access",
        // A RAW `&str` (via `record_str`) so it joins byte-for-byte with any query-log line's raw
        // `request_id` (Slice 16a cross-cutting decision 3).
        request_id = request_id,
        op,
        status,
        code = ?code,
        lane,
        latency_us,
    );
    let mut response = match result {
        Ok(response) => response,
        Err(err) => error_response(err),
    };
    // The `request_id` is a fixed-width hex string, always a valid header value; a defensive failure
    // simply omits the header rather than panicking.
    if let Ok(value) = HeaderValue::from_str(request_id) {
        response.headers_mut().insert("x-request-id", value);
    }
    response
}

/// A fixed, valid-JSON `WireErrorResponse`-shaped fallback body for the structurally-unreachable
/// case where `to_json` of the error response itself fails (see [`error_response`]) — never a panic.
fn fallback_error_body() -> String {
    format!(
        r#"{{"format_version":{},"code":"INTERNAL_ERROR","message":"{}"}}"#,
        WIRE_VERSION.0,
        ErrorCode::InternalError.public_message()
    )
}

#[cfg(test)]
mod phase5_tests {
    use std::collections::BTreeMap;
    use std::sync::Arc;
    use std::time::Duration;

    use grax::Database;
    use grax_core::{
        PublicPlanArg, PublicPlanDocument, PublicPlanNode, PublicPlanProfile, StatementFailure,
    };
    use grax_wire::{
        consume_proto_failure, from_json, proto, ConsumerFailure, WireCancelRequest,
        WireCancelResponse, WireControlMetadata, WireErrorCode, WireErrorResponse,
        WireExecutionMode, WireFramingPreference, WireQueryHandle, WireRequest,
        WireRequestedDeadline,
    };
    use http_body_util::{BodyExt, Full};
    use prost::Message;
    use tower::ServiceExt;

    use super::*;
    use crate::querylog_capture::{begin_session, TARGET_ACCESS, TARGET_KEY};
    use crate::read_executor::{CapLatch, TestHook};
    use crate::writer::WriterHook;
    use crate::{GrpcAdapter, GrpcConfig, ServerConfig};
    use crate::{ServerReadError, ServerWriteError};
    use grax_testkit::{
        OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget,
    };

    struct TemporaryDatabase {
        owned: Option<OwnedTemporaryDatabase<Database>>,
        cleanup: TemporaryCleanupAuthority,
    }

    impl TemporaryDatabase {
        fn create(tag: &str) -> Self {
            let cleanup = TemporaryCleanupAuthority::new(
                TemporaryDatabaseTarget::reserve(&format!("http-{tag}")).unwrap(),
            );
            let owned = OwnedTemporaryDatabase::create(&cleanup, |path| Database::create(path))
                .expect("create database");
            Self {
                owned: Some(owned),
                cleanup,
            }
        }

        fn reopen(mut self) -> Self {
            drop(self.owned.take());
            let owned = OwnedTemporaryDatabase::create(&self.cleanup, |path| Database::open(path))
                .expect("reopen database");
            Self {
                owned: Some(owned),
                cleanup: self.cleanup.clone(),
            }
        }
    }

    impl std::ops::Deref for TemporaryDatabase {
        type Target = Database;

        fn deref(&self) -> &Self::Target {
            self.owned.as_ref().unwrap().handle()
        }
    }

    impl Drop for TemporaryDatabase {
        fn drop(&mut self) {
            let Some(owned) = self.owned.take() else {
                return;
            };
            let result = owned.close();
            if !std::thread::panicking() {
                result.expect("close temporary database");
            }
        }
    }

    struct OpenLatchOnDrop(Arc<CapLatch>);

    impl Drop for OpenLatchOnDrop {
        fn drop(&mut self) {
            self.0.open();
        }
    }

    /// The writer-lane counterpart of [`OpenLatchOnDrop`]: a failed assertion must never leave a
    /// parked writer job holding the lane through service teardown.
    struct OpenWriterLatchOnDrop(Arc<crate::writer::Latch>);

    impl Drop for OpenWriterLatchOnDrop {
        fn drop(&mut self) {
            self.0.open();
        }
    }

    fn json_post(uri: &str, body: String) -> Request {
        Request::builder()
            .header("host", "localhost")
            .method("POST")
            .uri(uri)
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(body))
            .expect("valid request")
    }

    async fn response_bytes(response: Response) -> Bytes {
        axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("collect response body")
    }

    #[derive(Debug)]
    struct GrpcCancelFailure {
        status: tonic::Code,
        grpc_message: String,
        detail_version: u32,
        detail_bytes: Bytes,
        failure: ConsumerFailure,
    }

    async fn grpc_cancel(
        adapter: &GrpcAdapter,
        request: &WireCancelRequest,
    ) -> Result<WireCancelResponse, GrpcCancelFailure> {
        let payload = proto::wire_cancel_request_to_proto(request).encode_to_vec();
        let mut framed = bytes::BytesMut::with_capacity(5 + payload.len());
        framed.extend_from_slice(&[0]);
        framed.extend_from_slice(&(payload.len() as u32).to_be_bytes());
        framed.extend_from_slice(&payload);
        let request = axum::http::Request::builder()
            .header("host", "localhost")
            .method("POST")
            .version(axum::http::Version::HTTP_2)
            .uri("/grax.v1.Grax/Cancel")
            .header("content-type", "application/grpc")
            .header("te", "trailers")
            .body(Full::new(framed.freeze()))
            .expect("build gRPC Cancel request");
        let response = adapter
            .clone()
            .into_service()
            .oneshot(request)
            .await
            .expect("generated gRPC service responds");
        let (parts, body) = response.into_parts();
        let collected = body.collect().await.expect("collect gRPC response");
        let trailers = collected.trailers().cloned();
        let status_headers = trailers
            .as_ref()
            .filter(|trailers| trailers.contains_key("grpc-status"))
            .unwrap_or(&parts.headers);
        let status = tonic::Status::from_header_map(status_headers)
            .unwrap_or_else(|| tonic::Status::new(tonic::Code::Ok, ""));
        if status.code() != tonic::Code::Ok {
            let detail =
                proto::ErrorDetail::decode(status.details()).expect("decode gRPC error detail");
            return Err(GrpcCancelFailure {
                status: status.code(),
                grpc_message: status.message().to_owned(),
                detail_version: detail.format_version,
                detail_bytes: Bytes::copy_from_slice(status.details()),
                failure: consume_proto_failure(&detail).expect("consume gRPC error detail"),
            });
        }

        let framed = collected.to_bytes();
        assert!(framed.len() >= 5, "one framed CancelResponse");
        assert_eq!(framed[0], 0, "CancelResponse is uncompressed");
        let len = u32::from_be_bytes(framed[1..5].try_into().expect("length prefix")) as usize;
        assert_eq!(framed.len(), 5 + len, "exactly one CancelResponse frame");
        let response =
            proto::CancelResponse::decode(&framed[5..]).expect("decode CancelResponse payload");
        Ok(proto::proto_to_cancel_response(&response)
            .expect("server-produced cancel response is valid"))
    }

    async fn grpc_run_failure(
        adapter: &GrpcAdapter,
        request: &proto::RunRequest,
    ) -> GrpcCancelFailure {
        let payload = request.encode_to_vec();
        let mut framed = bytes::BytesMut::with_capacity(5 + payload.len());
        framed.extend_from_slice(&[0]);
        framed.extend_from_slice(&(payload.len() as u32).to_be_bytes());
        framed.extend_from_slice(&payload);
        let request = axum::http::Request::builder()
            .header("host", "localhost")
            .method("POST")
            .version(axum::http::Version::HTTP_2)
            .uri("/grax.v1.Grax/Run")
            .header("content-type", "application/grpc")
            .header("te", "trailers")
            .body(Full::new(framed.freeze()))
            .expect("build gRPC Run request");
        let response = adapter
            .clone()
            .into_service()
            .oneshot(request)
            .await
            .expect("generated gRPC service responds");
        let (parts, body) = response.into_parts();
        let collected = body.collect().await.expect("collect gRPC failure");
        let trailers = collected.trailers().cloned();
        let status_headers = trailers
            .as_ref()
            .filter(|trailers| trailers.contains_key("grpc-status"))
            .unwrap_or(&parts.headers);
        let status =
            tonic::Status::from_header_map(status_headers).expect("failure carries gRPC status");
        let detail = proto::ErrorDetail::decode(status.details()).expect("decode error detail");
        GrpcCancelFailure {
            status: status.code(),
            grpc_message: status.message().to_owned(),
            detail_version: detail.format_version,
            detail_bytes: Bytes::copy_from_slice(status.details()),
            failure: consume_proto_failure(&detail).expect("consume error detail"),
        }
    }

    fn partial_failure() -> StatementFailure {
        StatementFailure::with_partial_plan(
            ErrorCode::ResourceLimit,
            PublicPlanDocument {
                segments: vec![PublicPlanNode {
                    id: 4,
                    name: "Partial".to_owned(),
                    args: vec![PublicPlanArg {
                        name: "ordered".to_owned(),
                        value: "yes".to_owned(),
                    }],
                    children: vec![],
                    profile: Some(PublicPlanProfile {
                        rows: 2,
                        work: 3,
                        time_coarse: Duration::from_nanos(17),
                    }),
                }],
            },
        )
    }

    async fn decode_error_response(response: Response) -> WireErrorResponse {
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("collect error body");
        from_json(std::str::from_utf8(&bytes).expect("UTF-8 error body"))
            .expect("decode wire error")
    }

    /// S3a-c Story 15: decode an admitted-failure buffered JSON response as a `WireTerminalEnvelope`
    /// (never the pre-admission `WireErrorResponse` shape `decode_error_response` above expects).
    async fn decode_terminal_envelope(response: Response) -> WireTerminalEnvelope {
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("collect terminal envelope body");
        from_json(std::str::from_utf8(&bytes).expect("UTF-8 terminal envelope body"))
            .expect("decode wire terminal envelope")
    }

    #[test]
    fn a_clean_winner_leaves_a_failed_query_its_own_code() {
        use super::{admitted_error_code, failed_winner};
        use crate::query_registry::QueryTerminalOutcome::{Clean, Error, Reason};

        let own = ErrorCode::DeadlineExceeded;
        assert_eq!(failed_winner(Clean, own), Error(own));
        assert_eq!(admitted_error_code(failed_winner(Clean, own)), own);
        for winner in [
            Error(ErrorCode::TypeError),
            Reason(grax_wire::WireTerminalReason::Cancelled),
        ] {
            assert_eq!(failed_winner(winner, own), winner);
        }
    }

    /// An honest but unrepresentable partial PROFILE plan must not corrupt the failure carrying it.
    ///
    /// Without dropping it, `to_json` fails on the over-deep document and the whole response
    /// degrades to the fixed INTERNAL_ERROR fallback, REPLACING the real code — a worse outcome than
    /// omitting optional detail. The gRPC error path drops it for the same reason.
    #[tokio::test]
    async fn over_deep_partial_plan_is_dropped_so_the_real_code_survives() {
        fn chain(remaining: usize) -> PublicPlanNode {
            PublicPlanNode {
                id: remaining as u64,
                name: "Nested".to_owned(),
                args: vec![],
                children: (remaining > 0)
                    .then(|| chain(remaining - 1))
                    .into_iter()
                    .collect(),
                profile: Some(PublicPlanProfile {
                    rows: 1,
                    work: 2,
                    time_coarse: Duration::from_nanos(3),
                }),
            }
        }

        let over_deep = StatementFailure::with_partial_plan(
            ErrorCode::ResourceLimit,
            PublicPlanDocument {
                segments: vec![chain(grax_wire::MAX_NESTING_DEPTH + 1)],
            },
        );
        let response = error_response(HttpAdapterError::Query(ServerQueryError::Read(
            ServerReadError::Statement(over_deep),
        )));
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);

        let decoded = decode_error_response(response).await;
        assert_eq!(
            decoded.code,
            WireErrorCode::ResourceLimit,
            "the real code survives; it must NOT degrade to INTERNAL_ERROR"
        );
        assert_eq!(
            decoded.message,
            ErrorCode::ResourceLimit.public_message(),
            "the sanitized message stays paired with its code"
        );
        assert!(
            decoded.partial_plan.is_none(),
            "only the unrepresentable optional plan is omitted"
        );
    }

    #[tokio::test]
    async fn nested_statement_failure_preserves_partial_plan_to_the_client() {
        let read = error_response(HttpAdapterError::Query(ServerQueryError::Read(
            ServerReadError::Statement(partial_failure()),
        )));
        assert_eq!(read.status(), StatusCode::SERVICE_UNAVAILABLE);
        let read = decode_error_response(read).await;
        assert_eq!(read.code, WireErrorCode::ResourceLimit);
        let read_plan = read.partial_plan.expect("read partial plan survives");
        assert_eq!(read_plan.segments[0].id, 4);
        assert_eq!(
            read_plan.segments[0]
                .profile
                .as_ref()
                .expect("profile counters")
                .time_coarse,
            "17"
        );

        let write = error_response(HttpAdapterError::Query(ServerQueryError::Write(
            ServerWriteError::Statement(partial_failure()),
        )));
        assert_eq!(write.status(), StatusCode::SERVICE_UNAVAILABLE);
        let write = decode_error_response(write).await;
        assert_eq!(write.code, WireErrorCode::ResourceLimit);
        assert_eq!(
            write.partial_plan,
            Some(read_plan),
            "both nested statement-error lanes preserve the original plan"
        );
    }

    /// S3a-c Story 7 (AC10): every production execution path publishes exactly one terminal winner,
    /// and its outcome CLASS is the one the request actually resolved to. Read, write, and error
    /// requests are exercised through the real HTTP adapter so the claim comes from the production
    /// publisher, not a probe.
    #[tokio::test(flavor = "current_thread")]
    async fn every_executed_query_publishes_exactly_one_terminal_outcome() {
        let db = TemporaryDatabase::create("terminal-winner");
        let service =
            ExecutionService::start(db.clone(), ServerConfig::default()).expect("start service");
        let app = router(Arc::clone(&service), 1_000_000);

        let cases: [(u8, &str, WireExecutionMode, Option<ErrorCode>); 3] = [
            (11, "MATCH (n) RETURN n", WireExecutionMode::Read, None),
            (
                12,
                "CREATE (n:Person {name: 'a'})",
                WireExecutionMode::Write,
                None,
            ),
            (
                13,
                "THIS IS NOT VALID @",
                WireExecutionMode::Read,
                // The authority records the INTERNAL code; its public projection is Stories 15-17.
                Some(ErrorCode::SyntaxError),
            ),
        ];
        for (seed, statement, mode, expected_error) in cases {
            let wire_handle = WireQueryHandle::from_bytes([seed; 16]);
            let request = WireRequest {
                query_handle: wire_handle.clone(),
                requested_deadline: None,
                statement: statement.to_owned(),
                params: BTreeMap::new(),
                mode,
                framing: WireFramingPreference::Json,
                format_version: WIRE_VERSION,
            };
            let response = app
                .clone()
                .oneshot(json_post(
                    "/query",
                    to_json(&request).expect("encode query"),
                ))
                .await
                .expect("query route");
            let handle = QueryHandle::from_wire(wire_handle);
            let expected = match expected_error {
                None => {
                    assert_eq!(response.status(), StatusCode::OK, "{statement}");
                    crate::query_registry::QueryTerminalOutcome::Clean
                }
                Some(code) => {
                    assert_ne!(response.status(), StatusCode::OK, "{statement}");
                    crate::query_registry::QueryTerminalOutcome::Error(code)
                }
            };
            assert_eq!(
                service.query_terminal_for_test(&handle),
                Some(expected),
                "{statement} publishes its own terminal winner"
            );
            // A completed query's winner is immutable: re-running a distinct statement under a fresh
            // handle cannot retroactively change it, and nothing overwrites it after retirement.
            assert_eq!(
                service.query_state_for_test(&handle),
                crate::query_registry::QueryEntryState::Retained
            );
            assert_eq!(service.query_terminal_for_test(&handle), Some(expected));
        }
    }

    /// S3a-c Story 8: a cause that won BEFORE the commit-entry boundary refuses the durable commit.
    /// The write is held at the writer's `pre_drive` latch, a terminal is claimed on its live handle
    /// through the same authority the production Story 10-11 causes use, and the commit-entry callback must then abort
    /// before the durable commit — leaving the injected winner intact and the database unmodified.
    #[tokio::test(flavor = "current_thread")]
    async fn a_terminal_claimed_before_commit_entry_refuses_the_durable_write() {
        let db = TemporaryDatabase::create("commit-entry-closure");
        let (arrived_tx, arrived_rx) = std::sync::mpsc::channel();
        let latch = Arc::new(crate::writer::Latch::new(arrived_tx));
        let writer_hook = WriterHook {
            pre_drive_latch: Some(Arc::clone(&latch)),
            ..WriterHook::default()
        };
        let service = ExecutionService::start_with_test_hooks(
            db.clone(),
            ServerConfig::default(),
            TestHook::default(),
            writer_hook,
        )
        .expect("start service");
        let app = router(Arc::clone(&service), 1_000_000);

        let wire_handle = WireQueryHandle::from_bytes([77; 16]);
        let handle = QueryHandle::from_wire(wire_handle.clone());
        let request = WireRequest {
            query_handle: wire_handle,
            requested_deadline: None,
            statement: "CREATE (:RefusedByPriorCause)".to_owned(),
            params: BTreeMap::new(),
            mode: WireExecutionMode::Write,
            framing: WireFramingPreference::Json,
            format_version: WIRE_VERSION,
        };
        let query = tokio::task::spawn(app.clone().oneshot(json_post(
            "/query",
            to_json(&request).expect("encode write"),
        )));

        tokio::task::spawn_blocking(move || {
            arrived_rx
                .recv_timeout(Duration::from_secs(10))
                .expect("the write parks at the writer's pre-drive latch");
        })
        .await
        .expect("arrival waiter does not panic");
        assert_eq!(
            service.claim_query_cause_for_test(
                &handle,
                crate::query_registry::QueryTerminalOutcome::Reason(
                    grax_wire::WireTerminalReason::Cancelled
                )
            ),
            Some(crate::query_registry::QueryTerminalClaimResult::Won),
            "control is still open while the job is parked before its drive"
        );
        latch.open();

        let response = query.await.expect("query task").expect("query route");
        assert_ne!(
            response.status(),
            StatusCode::OK,
            "a refused commit entry cannot report success"
        );
        assert_eq!(
            decode_terminal_envelope(response).await.body,
            WireTerminalBody::Reason {
                reason: grax_wire::WireTerminalReason::Cancelled,
                stats: WireTerminalStats { rows_returned: 0 },
            },
            "the refusal reuses the existing bounded error vocabulary, projected as the winning \
             Reason via the S3a-c Story 15 terminal envelope"
        );
        assert_eq!(
            service.query_terminal_for_test(&handle),
            Some(crate::query_registry::QueryTerminalOutcome::Reason(
                grax_wire::WireTerminalReason::Cancelled
            )),
            "the writer's own error claim lost to the cause that won before the boundary"
        );

        assert_eq!(service.shutdown(), ShutdownResult::Stopped);
        drop(app);
        drop(service);
        // The decisive assertion: nothing was made durable. A reopen sees the pristine database.
        let reopened = db.reopen();
        let rows = reopened
            .session()
            .run(
                "MATCH (n:RefusedByPriorCause) RETURN n",
                std::collections::HashMap::new(),
            )
            .expect("count refused nodes");
        assert_eq!(
            rows.rows.len(),
            0,
            "a commit-entry refusal must leave no durable mutation"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn precommit_write_deadline_records_reason_and_does_not_commit() {
        let db = TemporaryDatabase::create("precommit-deadline-reason");
        let (arrived_tx, arrived_rx) = std::sync::mpsc::channel();
        let latch = Arc::new(crate::writer::Latch::new(arrived_tx));
        let writer_hook = WriterHook {
            pre_drive_latch: Some(Arc::clone(&latch)),
            ..WriterHook::default()
        };
        let service = ExecutionService::start_with_test_hooks(
            db.clone(),
            ServerConfig::default(),
            TestHook::default(),
            writer_hook,
        )
        .expect("start service");
        let _open_latch = OpenWriterLatchOnDrop(Arc::clone(&latch));
        let app = router(Arc::clone(&service), 1_000_000);

        let wire_handle = WireQueryHandle::from_bytes([78; 16]);
        let handle = QueryHandle::from_wire(wire_handle.clone());
        let request = WireRequest {
            query_handle: wire_handle,
            requested_deadline: Some(WireRequestedDeadline { timeout_ms: 100 }),
            statement: "CREATE (:DeadlineMustNotCommit)".to_owned(),
            params: BTreeMap::new(),
            mode: WireExecutionMode::Write,
            framing: WireFramingPreference::Json,
            format_version: WIRE_VERSION,
        };
        let query = tokio::task::spawn(app.oneshot(json_post(
            "/query",
            to_json(&request).expect("encode deadline write"),
        )));
        tokio::task::spawn_blocking(move || {
            arrived_rx
                .recv_timeout(Duration::from_secs(10))
                .expect("write reaches pre-drive hold");
        })
        .await
        .expect("arrival waiter");
        tokio::time::sleep(Duration::from_millis(150)).await;
        latch.open();

        let response = query.await.expect("query task").expect("query route");
        assert_eq!(response.status(), StatusCode::GATEWAY_TIMEOUT);
        assert_eq!(
            service.query_terminal_for_test(&handle),
            Some(crate::query_registry::QueryTerminalOutcome::Reason(
                grax_wire::WireTerminalReason::Deadline
            ))
        );

        assert_eq!(service.shutdown(), ShutdownResult::Stopped);
        drop(service);
        let reopened = db.reopen();
        let rows = reopened
            .session()
            .run(
                "MATCH (n:DeadlineMustNotCommit) RETURN n",
                std::collections::HashMap::new(),
            )
            .expect("read deadline-refused nodes");
        assert_eq!(rows.rows.len(), 0);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn queued_dispatch_deadline_refuses_engine_entry_with_deadline_reason() {
        let db = TemporaryDatabase::create("queued-dispatch-deadline");
        let (arrived_tx, arrived_rx) = std::sync::mpsc::channel();
        let latch = Arc::new(crate::writer::Latch::new(arrived_tx));
        let writer_hook = WriterHook {
            entry_latch: Some(Arc::clone(&latch)),
            ..WriterHook::default()
        };
        let service = ExecutionService::start_with_test_hooks(
            db.clone(),
            ServerConfig::default(),
            TestHook::default(),
            writer_hook,
        )
        .expect("start service");
        let _open_latch = OpenWriterLatchOnDrop(Arc::clone(&latch));
        let app = router(Arc::clone(&service), 1_000_000);

        let blocker = WireRequest {
            query_handle: WireQueryHandle::from_bytes([79; 16]),
            requested_deadline: Some(WireRequestedDeadline { timeout_ms: 5_000 }),
            statement: "CREATE (:QueueBlocker)".to_owned(),
            params: BTreeMap::new(),
            mode: WireExecutionMode::Write,
            framing: WireFramingPreference::Json,
            format_version: WIRE_VERSION,
        };
        let blocker_app = app.clone();
        let blocker_task = tokio::spawn(async move {
            blocker_app
                .oneshot(json_post(
                    "/query",
                    to_json(&blocker).expect("encode blocker"),
                ))
                .await
        });
        tokio::task::spawn_blocking(move || {
            arrived_rx
                .recv_timeout(Duration::from_secs(10))
                .expect("first job holds the writer");
        })
        .await
        .expect("arrival waiter");

        let deadline_handle = WireQueryHandle::from_bytes([80; 16]);
        let deadline = WireRequest {
            query_handle: deadline_handle.clone(),
            requested_deadline: Some(WireRequestedDeadline { timeout_ms: 100 }),
            statement: "CREATE INDEX ON :QueuedDeadline(name)".to_owned(),
            params: BTreeMap::new(),
            mode: WireExecutionMode::Write,
            framing: WireFramingPreference::Json,
            format_version: WIRE_VERSION,
        };
        let deadline_task = tokio::spawn(app.oneshot(json_post(
            "/query",
            to_json(&deadline).expect("encode queued dispatch"),
        )));
        tokio::time::sleep(Duration::from_millis(150)).await;
        latch.open();

        assert_eq!(
            blocker_task
                .await
                .expect("blocker task")
                .expect("blocker route")
                .status(),
            StatusCode::OK
        );
        let deadline_response = deadline_task
            .await
            .expect("deadline task")
            .expect("deadline route");
        assert_eq!(
            deadline_response.status(),
            http_status_for(ErrorCode::DeadlineExceeded),
            "S3a-c Story 15: the winning Deadline reason drives the status (504), overriding the \
             pre-engine refusal's own internal Cancelled shape (503)"
        );
        assert_eq!(
            decode_terminal_envelope(deadline_response).await.body,
            WireTerminalBody::Reason {
                // S3a-c Story 15: winner-derived projection now overrides the internal Dispatch
                // refusal's own flat Cancelled shape — the actual Deadline winner projects
                // DeadlineExceeded.
                reason: grax_wire::WireTerminalReason::Deadline,
                stats: WireTerminalStats { rows_returned: 0 },
            },
            "the internal winner carries deadline truth, now projected by Story 15"
        );
        assert_eq!(
            service.query_terminal_for_test(&QueryHandle::from_wire(deadline_handle)),
            Some(crate::query_registry::QueryTerminalOutcome::Reason(
                grax_wire::WireTerminalReason::Deadline
            ))
        );
        assert!(
            !index_labels(&db).contains(&"QueuedDeadline".to_owned()),
            "expired queued dispatch never enters the engine"
        );
    }

    /// S3a-c Story 9: `Dispatch` has no controlled pre-commit boundary, so its uncancellable
    /// linearization point is the successful terminal-control closure immediately before engine
    /// entry — winning Q16a `Dequeued` only transfers ownership to the writer thread. Both rows park
    /// at the entry latch, i.e. AFTER `Dequeued`, which is precisely the race the contract must
    /// cover: a cause claiming there still wins and still refuses the drain.
    #[tokio::test(flavor = "current_thread")]
    async fn dispatch_closes_terminal_control_at_its_uncancellable_dequeue_boundary() {
        let db = TemporaryDatabase::create("dispatch-dequeue-closure");
        let (arrived_tx, arrived_rx) = std::sync::mpsc::channel();
        let latch = Arc::new(crate::writer::Latch::new(arrived_tx));
        let (closed_tx, closed_rx) = std::sync::mpsc::channel();
        let closed_latch = Arc::new(crate::writer::Latch::new(closed_tx));
        // Row 1 must never park here: if a broken refusal took the drain branch, a closed latch would
        // turn the regression this test exists to catch into a hang.
        closed_latch.open();
        let writer_hook = WriterHook {
            entry_latch: Some(Arc::clone(&latch)),
            post_dispatch_close_latch: Some(Arc::clone(&closed_latch)),
            ..WriterHook::default()
        };
        let service = ExecutionService::start_with_test_hooks(
            db.clone(),
            ServerConfig::default(),
            TestHook::default(),
            writer_hook,
        )
        .expect("start service");
        // Declared AFTER `service` so reverse local-drop order opens both latches BEFORE the service
        // is dropped and joins its writer thread (the S3s panic-safe teardown discipline): a failed
        // assertion must never leave a parked job holding the lane through teardown.
        let _open_entry = OpenWriterLatchOnDrop(Arc::clone(&latch));
        let _open_closed = OpenWriterLatchOnDrop(Arc::clone(&closed_latch));
        let app = router(Arc::clone(&service), 1_000_000);
        let arrived = Arc::new(std::sync::Mutex::new(arrived_rx));
        let closed = Arc::new(std::sync::Mutex::new(closed_rx));

        let dispatch = |seed: u8, statement: &str| {
            let request = WireRequest {
                query_handle: WireQueryHandle::from_bytes([seed; 16]),
                requested_deadline: None,
                statement: statement.to_owned(),
                params: BTreeMap::new(),
                mode: WireExecutionMode::Write,
                framing: WireFramingPreference::Json,
                format_version: WIRE_VERSION,
            };
            let request = json_post("/query", to_json(&request).expect("encode dispatch"));
            let app = app.clone();
            tokio::task::spawn(async move { app.oneshot(request).await })
        };
        let park = || {
            let arrived = Arc::clone(&arrived);
            tokio::task::spawn_blocking(move || {
                arrived
                    .lock()
                    .expect("arrival receiver")
                    .recv_timeout(Duration::from_secs(10))
                    .expect("the dispatch job parks at the writer's entry latch");
            })
        };
        let park_after_close = || {
            let closed = Arc::clone(&closed);
            tokio::task::spawn_blocking(move || {
                closed
                    .lock()
                    .expect("closure receiver")
                    .recv_timeout(Duration::from_secs(10))
                    .expect("the dispatch job parks after closing control, before engine entry");
            })
        };

        // Row 1: a cause that won BEFORE the boundary refuses the drain entirely.
        let refused_handle = QueryHandle::from_wire(WireQueryHandle::from_bytes([61; 16]));
        let refused = dispatch(61, "CREATE INDEX ON :Refused(name)");
        park().await.expect("arrival waiter");
        assert_eq!(
            service.claim_query_cause_for_test(
                &refused_handle,
                // Deliberately NOT the refusal candidate's own code: if the winner were overwritten
                // by the job's `Cancelled` claim, this assertion could not tell the difference.
                crate::query_registry::QueryTerminalOutcome::Reason(
                    grax_wire::WireTerminalReason::Deadline
                )
            ),
            Some(crate::query_registry::QueryTerminalClaimResult::Won),
            "control is still open while the dispatch job is parked after dequeue"
        );
        latch.open();
        let response = refused.await.expect("task").expect("route");
        assert_eq!(
            response.status(),
            http_status_for(ErrorCode::DeadlineExceeded),
            "S3a-c Story 15: the status is derived from the WINNING Deadline reason (504), not from \
             the refusal candidate's own internal Cancelled shape (503)"
        );
        assert_eq!(
            decode_terminal_envelope(response).await.body,
            WireTerminalBody::Reason {
                // S3a-c Story 15: winner-derived — the ACTUAL winning Deadline reason projects
                // DeadlineExceeded, not the refusal candidate's own internal Cancelled shape.
                reason: grax_wire::WireTerminalReason::Deadline,
                stats: WireTerminalStats { rows_returned: 0 },
            }
        );
        assert_eq!(
            service.query_terminal_for_test(&refused_handle),
            Some(crate::query_registry::QueryTerminalOutcome::Reason(
                grax_wire::WireTerminalReason::Deadline
            )),
            "the refused job's own Cancelled claim lost to the distinct cause that won before the \
             boundary — the winner was preserved, not overwritten"
        );

        // Row 2: with no prior cause the job drains normally, AND control is closed by the boundary —
        // which is the only thing that makes a later cause claim impossible.
        latch.rearm();
        closed_latch.rearm();
        let clean_handle = QueryHandle::from_wire(WireQueryHandle::from_bytes([62; 16]));
        let clean = dispatch(62, "CREATE INDEX ON :Drained(name)");
        park().await.expect("arrival waiter");
        latch.open();
        // The decisive checkpoint: control is closed and the engine has NOT run. An implementation
        // that closed control only after draining would still be open here.
        park_after_close().await.expect("closure waiter");
        assert_eq!(
            service.claim_query_cause_for_test(
                &clean_handle,
                crate::query_registry::QueryTerminalOutcome::Reason(
                    grax_wire::WireTerminalReason::Deadline
                )
            ),
            None,
            "control is already closed before the opaque engine is entered"
        );
        assert_eq!(
            service.query_terminal_for_test(&clean_handle),
            None,
            "no terminal has been published yet at the pre-engine checkpoint"
        );
        assert!(
            !index_labels(&db).contains(&"Drained".to_owned()),
            "the engine has genuinely not run yet: closure happens BEFORE the drain, not after it"
        );
        closed_latch.open();
        let response = clean.await.expect("task").expect("route");
        assert_eq!(response.status(), StatusCode::OK, "a clean dispatch drains");
        assert_eq!(
            service.query_terminal_for_test(&clean_handle),
            Some(crate::query_registry::QueryTerminalOutcome::Clean)
        );

        // The decisive durability assertion: the refused job registered nothing, the drained one did.
        assert_eq!(service.shutdown(), ShutdownResult::Stopped);
        drop(service);
        let labels = index_labels(&db);
        assert!(
            !labels.contains(&"Refused".to_owned()),
            "a refused dispatch never entered the engine, so it registered no index: {labels:?}"
        );
        assert!(
            labels.contains(&"Drained".to_owned()),
            "the clean dispatch really did drain to a durable registration: {labels:?}"
        );
    }

    fn index_labels(db: &Database) -> Vec<String> {
        db.indexes()
            .expect("list indexes")
            .value()
            .iter()
            .map(|index| index.label.clone())
            .collect()
    }

    async fn run_owner_control_lifecycle_matrix() {
        let capture = begin_session();
        let db = TemporaryDatabase::create("buffered");
        let (arrived_tx, arrived_rx) = std::sync::mpsc::channel();
        let latch = Arc::new(CapLatch::new(arrived_tx));
        let _open_latch = OpenLatchOnDrop(Arc::clone(&latch));
        let mut read_hook = TestHook::default();
        read_hook.latch = Some(Arc::clone(&latch));
        let service = ExecutionService::start_with_test_hooks(
            db.clone(),
            ServerConfig::default(),
            read_hook,
            WriterHook::default(),
        )
        .expect("start service");
        let app = router(Arc::clone(&service), 1_000_000);
        let grpc = GrpcAdapter::new(Arc::clone(&service), GrpcConfig::default());
        let handle = WireQueryHandle::from_bytes([42; 16]);
        let query = WireRequest {
            query_handle: handle.clone(),
            requested_deadline: None,
            statement: "RETURN 1 AS n".to_owned(),
            params: BTreeMap::new(),
            mode: WireExecutionMode::Read,
            framing: WireFramingPreference::Json,
            format_version: WIRE_VERSION,
        };
        let query_request = json_post("/query", to_json(&query).expect("encode query"));
        let query_app = app.clone();
        let query_task = tokio::spawn(async move { query_app.oneshot(query_request).await });

        tokio::task::spawn_blocking(move || {
            arrived_rx
                .recv_timeout(Duration::from_secs(10))
                .expect("query reaches post-registration execution hold");
        })
        .await
        .expect("arrival waiter does not panic");

        let cancel = WireCancelRequest {
            format_version: WIRE_VERSION,
            handle: handle.clone(),
            control: WireControlMetadata::default(),
        };
        let cancel_body = to_json(&cancel).expect("encode cancel");
        assert_eq!(
            grpc_cancel(&grpc, &cancel)
                .await
                .expect("first active gRPC cancel succeeds"),
            WireCancelResponse {
                format_version: WIRE_VERSION
            }
        );

        let http_first_handle = WireQueryHandle::from_bytes([43; 16]);
        let http_first_token = CancellationToken::new();
        let _http_first_registration = service
            .register_query(
                QueryHandle::from_wire(http_first_handle.clone()),
                http_first_token.clone(),
            )
            .expect("register second active query");
        let http_first = WireCancelRequest {
            format_version: WIRE_VERSION,
            handle: http_first_handle,
            control: WireControlMetadata::default(),
        };
        let http_first_response = app
            .clone()
            .oneshot(json_post(
                "/query/cancel",
                to_json(&http_first).expect("encode HTTP-first cancel"),
            ))
            .await
            .expect("HTTP-first cancel route");
        assert_eq!(http_first_response.status(), StatusCode::OK);
        let http_first_logical: WireCancelResponse = from_json(
            std::str::from_utf8(&response_bytes(http_first_response).await).expect("UTF-8"),
        )
        .expect("decode HTTP CancelResponse");
        assert!(http_first_token.is_cancelled());
        let http_repeat_response = app
            .clone()
            .oneshot(json_post(
                "/query/cancel",
                to_json(&http_first).expect("encode HTTP repeat"),
            ))
            .await
            .expect("HTTP repeat route");
        assert_eq!(http_repeat_response.status(), StatusCode::OK);
        let http_repeat_logical: WireCancelResponse = from_json(
            std::str::from_utf8(&response_bytes(http_repeat_response).await).expect("UTF-8"),
        )
        .expect("decode repeated HTTP CancelResponse");
        assert_eq!(http_repeat_logical, http_first_logical);

        let cancel_tasks: Vec<_> = (0..8)
            .map(|_| {
                let app = app.clone();
                let request = json_post("/query/cancel", cancel_body.clone());
                tokio::spawn(async move { app.oneshot(request).await })
            })
            .collect();
        for task in cancel_tasks {
            let response = task
                .await
                .expect("cancel task does not panic")
                .expect("cancel route is infallible");
            assert_eq!(response.status(), StatusCode::OK);
            assert!(response.headers().contains_key("x-request-id"));
            assert_eq!(
                response_bytes(response).await,
                Bytes::from_static(br#"{"format_version":3}"#)
            );
        }

        assert_eq!(
            grpc_cancel(&grpc, &cancel)
                .await
                .expect("active-repeat gRPC cancel succeeds"),
            WireCancelResponse {
                format_version: WIRE_VERSION
            }
        );
        assert_eq!(
            http_repeat_logical,
            WireCancelResponse {
                format_version: WIRE_VERSION
            },
            "independent HTTP and gRPC first/repeat pairs have identical logical responses"
        );

        latch.open();
        let query_response = query_task
            .await
            .expect("query task does not panic")
            .expect("query route is infallible");
        assert_eq!(
            query_response.status(),
            http_status_for(ErrorCode::Cancelled)
        );
        let query_failure: WireTerminalEnvelope =
            from_json(std::str::from_utf8(&response_bytes(query_response).await).expect("UTF-8"))
                .expect("decode query failure");
        assert_eq!(
            query_failure.body,
            WireTerminalBody::Reason {
                reason: grax_wire::WireTerminalReason::Cancelled,
                stats: WireTerminalStats { rows_returned: 0 },
            }
        );

        let disclosure_events_start = capture.events().len();
        let natural_retained_handle = WireQueryHandle::from_bytes([55; 16]);
        let natural_retained_registration = service
            .register_query(
                QueryHandle::from_wire(natural_retained_handle.clone()),
                CancellationToken::new(),
            )
            .expect("register naturally retained query");
        drop(natural_retained_registration);
        let natural_retained = WireCancelRequest {
            format_version: WIRE_VERSION,
            handle: natural_retained_handle,
            control: WireControlMetadata::default(),
        };
        let natural_retained_http = app
            .clone()
            .oneshot(json_post(
                "/query/cancel",
                to_json(&natural_retained).expect("encode retained cancel"),
            ))
            .await
            .expect("natural retained HTTP cancel");
        assert_eq!(natural_retained_http.status(), StatusCode::BAD_REQUEST);
        let natural_retained_body = response_bytes(natural_retained_http).await;
        let natural_retained_grpc = grpc_cancel(&grpc, &natural_retained)
            .await
            .expect_err("natural retained gRPC cancel fails");
        assert_eq!(natural_retained_grpc.status, tonic::Code::InvalidArgument);

        let retained = app
            .clone()
            .oneshot(json_post("/query/cancel", cancel_body))
            .await
            .expect("retained cancel route");
        assert_eq!(retained.status(), StatusCode::BAD_REQUEST);
        let retained_body = response_bytes(retained).await;
        assert_eq!(
            natural_retained_body, retained_body,
            "natural retention and repeat-after-retirement are indistinguishable"
        );
        let retained_failure: WireErrorResponse =
            from_json(std::str::from_utf8(&retained_body).expect("UTF-8"))
                .expect("decode retained failure");
        assert_eq!(natural_retained_grpc.failure.code, retained_failure.code);
        assert_eq!(
            natural_retained_grpc.failure.message,
            retained_failure.message
        );
        let grpc_retained = grpc_cancel(&grpc, &cancel)
            .await
            .expect_err("retained gRPC cancel fails");
        assert_eq!(grpc_retained.status, tonic::Code::InvalidArgument);
        assert_eq!(grpc_retained.failure.code, retained_failure.code);
        assert_eq!(grpc_retained.failure.message, retained_failure.message);
        assert!(service.expire_retained_query_for_test(&QueryHandle::from_wire(handle.clone())));
        assert_eq!(
            service.query_state_for_test(&QueryHandle::from_wire(handle.clone())),
            crate::query_registry::QueryEntryState::Absent
        );

        let forged = WireCancelRequest {
            format_version: WIRE_VERSION,
            handle: WireQueryHandle::from_bytes([99; 16]),
            control: WireControlMetadata::default(),
        };
        let forged_response = app
            .clone()
            .oneshot(json_post(
                "/query/cancel",
                to_json(&forged).expect("encode forged cancel"),
            ))
            .await
            .expect("forged cancel route");
        assert_eq!(forged_response.status(), StatusCode::BAD_REQUEST);
        assert_eq!(
            response_bytes(forged_response).await,
            retained_body,
            "retained and forged controls are byte-indistinguishable"
        );
        let grpc_forged = grpc_cancel(&grpc, &forged)
            .await
            .expect_err("forged gRPC cancel fails");
        assert_eq!(grpc_forged.status, tonic::Code::InvalidArgument);
        assert_eq!(grpc_forged.failure.code, retained_failure.code);
        assert_eq!(grpc_forged.failure.message, retained_failure.message);

        let foreign_handle = WireQueryHandle::from_bytes([77; 16]);
        let owner_sentinel = u64::from_be_bytes(*b"OWNRSECR");
        let owner_sentinel_text = owner_sentinel.to_string();
        let _foreign_registration = service
            .register_query_for_test_owner(
                QueryHandle::from_wire(foreign_handle.clone()),
                CancellationToken::new(),
                owner_sentinel,
            )
            .expect("register foreign-owned active query");
        let control_sentinel = "S3A_B_WRONG_OWNER_CONTROL_SENTINEL";
        let wrong_owner = WireCancelRequest {
            format_version: WIRE_VERSION,
            handle: foreign_handle.clone(),
            control: WireControlMetadata::new(BTreeMap::from([(
                "sentinel".to_owned(),
                control_sentinel.to_owned(),
            )]))
            .expect("bounded control metadata"),
        };
        let wrong_owner_response = app
            .clone()
            .oneshot(json_post(
                "/query/cancel",
                to_json(&wrong_owner).expect("encode wrong-owner cancel"),
            ))
            .await
            .expect("wrong-owner cancel route");
        assert_eq!(wrong_owner_response.status(), StatusCode::BAD_REQUEST);
        assert_eq!(
            response_bytes(wrong_owner_response).await,
            retained_body,
            "wrong-owner, retained, and forged controls are byte-indistinguishable"
        );
        let grpc_wrong_owner = grpc_cancel(&grpc, &wrong_owner)
            .await
            .expect_err("wrong-owner gRPC cancel fails");
        assert_eq!(grpc_wrong_owner.status, tonic::Code::InvalidArgument);
        assert_eq!(grpc_wrong_owner.failure.code, retained_failure.code);
        assert_eq!(grpc_wrong_owner.failure.message, retained_failure.message);
        for failure in [
            &natural_retained_grpc,
            &grpc_retained,
            &grpc_forged,
            &grpc_wrong_owner,
        ] {
            assert_eq!(
                failure.grpc_message,
                ErrorCode::InvalidArgument.public_message()
            );
            assert_eq!(failure.failure.code, WireErrorCode::InvalidArgument);
            assert_eq!(failure.detail_version, WIRE_VERSION.0);
            assert!(failure.failure.partial_plan.is_none());
            assert_eq!(
                failure.failure.message,
                ErrorCode::InvalidArgument.public_message()
            );
            for secret in [
                handle.as_str(),
                natural_retained.handle.as_str(),
                forged.handle.as_str(),
                foreign_handle.as_str(),
                control_sentinel,
                owner_sentinel_text.as_str(),
                "Active",
                "Retained",
                "registry",
                "capacity",
            ] {
                assert!(!failure
                    .detail_bytes
                    .windows(secret.len())
                    .any(|window| window == secret.as_bytes()));
            }
        }
        let new_events = capture.events();
        let new_events = &new_events[disclosure_events_start..];
        assert_eq!(
            new_events.len(),
            8,
            "natural-retained, repeat-after-retirement, forged, and wrong-owner controls emit one event per transport"
        );
        for event in new_events {
            assert_eq!(
                event.get(TARGET_KEY).map(String::as_str),
                Some(TARGET_ACCESS)
            );
            let allowed: &[&str] = if event.contains_key("op") {
                &[
                    TARGET_KEY,
                    "request_id",
                    "op",
                    "status",
                    "code",
                    "lane",
                    "latency_us",
                ]
            } else {
                &[
                    TARGET_KEY,
                    "request_id",
                    "transport",
                    "rpc",
                    "status",
                    "code",
                    "lane",
                    "latency_us",
                ]
            };
            assert!(
                event.keys().all(|field| allowed.contains(&field.as_str())),
                "access event contains only transport-allowlisted fields: {event:?}"
            );
            for value in event.values() {
                for secret in [
                    handle.as_str(),
                    natural_retained.handle.as_str(),
                    forged.handle.as_str(),
                    foreign_handle.as_str(),
                    control_sentinel,
                    owner_sentinel_text.as_str(),
                    "Active",
                    "Retained",
                    "registry",
                    "capacity",
                ] {
                    assert!(
                        !value.contains(secret),
                        "event leaked {secret:?}: {event:?}"
                    );
                }
            }
        }
        assert_eq!(retained_failure.code, WireErrorCode::InvalidArgument);
        assert_eq!(retained_failure.format_version, WIRE_VERSION);
        assert!(retained_failure.partial_plan.is_none());
        assert_eq!(
            retained_failure.message,
            ErrorCode::InvalidArgument.public_message()
        );
        for secret in [
            handle.as_str(),
            natural_retained.handle.as_str(),
            forged.handle.as_str(),
            foreign_handle.as_str(),
            control_sentinel,
            owner_sentinel_text.as_str(),
            "Active",
            "Retained",
            "registry",
            "capacity",
        ] {
            assert!(!retained_body
                .windows(secret.len())
                .any(|window| window == secret.as_bytes()));
        }

        let expired_handle = WireQueryHandle::from_bytes([88; 16]);
        let expired_registration = service
            .register_query(
                QueryHandle::from_wire(expired_handle.clone()),
                CancellationToken::new(),
            )
            .expect("register soon-expired query");
        drop(expired_registration);
        assert!(
            service.expire_retained_query_for_test(&QueryHandle::from_wire(expired_handle.clone())),
            "retained entry is deterministically evicted"
        );
        let expired = WireCancelRequest {
            format_version: WIRE_VERSION,
            handle: expired_handle,
            control: WireControlMetadata::default(),
        };
        let expired_events_start = capture.events().len();
        let expired_http = app
            .clone()
            .oneshot(json_post(
                "/query/cancel",
                to_json(&expired).expect("encode expired cancel"),
            ))
            .await
            .expect("expired HTTP cancel route");
        assert_eq!(expired_http.status(), StatusCode::BAD_REQUEST);
        let expired_http_body = response_bytes(expired_http).await;
        assert_eq!(expired_http_body, retained_body);
        let expired_grpc = grpc_cancel(&grpc, &expired)
            .await
            .expect_err("expired gRPC cancel fails");
        assert_eq!(expired_grpc.status, tonic::Code::InvalidArgument);
        assert_eq!(expired_grpc.failure.code, retained_failure.code);
        assert_eq!(expired_grpc.failure.message, retained_failure.message);
        assert_eq!(expired_grpc.detail_version, WIRE_VERSION.0);
        assert!(expired_grpc.failure.partial_plan.is_none());
        let expired_events = capture.events();
        let expired_events = &expired_events[expired_events_start..];
        assert_eq!(expired_events.len(), 2);
        for event in expired_events {
            assert_eq!(
                event.get(TARGET_KEY).map(String::as_str),
                Some(TARGET_ACCESS)
            );
            for value in event.values() {
                for secret in [
                    expired.handle.as_str(),
                    "Active",
                    "Retained",
                    "registry",
                    "capacity",
                ] {
                    assert!(!value.contains(secret));
                }
            }
        }
        for bytes in [&expired_http_body, &expired_grpc.detail_bytes] {
            for secret in [
                expired.handle.as_str(),
                "Active",
                "Retained",
                "registry",
                "capacity",
            ] {
                assert!(!bytes
                    .windows(secret.len())
                    .any(|window| window == secret.as_bytes()));
            }
        }

        let error_handle = WireQueryHandle::from_bytes([89; 16]);
        let error_request = WireRequest {
            query_handle: error_handle.clone(),
            requested_deadline: None,
            statement: "THIS IS NOT VALID @".to_owned(),
            params: BTreeMap::new(),
            mode: WireExecutionMode::Read,
            framing: WireFramingPreference::Json,
            format_version: WIRE_VERSION,
        };
        let error_response = app
            .clone()
            .oneshot(json_post(
                "/query",
                to_json(&error_request).expect("encode error query"),
            ))
            .await
            .expect("error query route");
        assert_eq!(error_response.status(), StatusCode::BAD_REQUEST);
        let error_handle = QueryHandle::from_wire(error_handle);
        assert_eq!(
            service.query_state_for_test(&error_handle),
            crate::query_registry::QueryEntryState::Retained,
            "real execution error retires its handle"
        );
        assert!(service.expire_retained_query_for_test(&error_handle));
        assert_eq!(
            service.query_state_for_test(&error_handle),
            crate::query_registry::QueryEntryState::Absent
        );

        drop(_foreign_registration);
        drop(_http_first_registration);
        assert_eq!(
            service.query_registry_counts_for_test().0,
            0,
            "all accepted query-control entries release active capacity"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn buffered_owner_cancel_after_registration_reaches_the_execution_token_without_changing_status_mapping(
    ) {
        run_owner_control_lifecycle_matrix().await;
    }

    #[tokio::test(flavor = "current_thread")]
    async fn owner_control_grpc_parity_with_http_across_all_terminal_states() {
        run_owner_control_lifecycle_matrix().await;
    }

    async fn run_admission_failure_nondisclosure() {
        let capture = begin_session();
        let db = TemporaryDatabase::create("admission-nondisclosure");
        let service = ExecutionService::start_with_test_hooks(
            db.clone(),
            ServerConfig::default(),
            TestHook::default(),
            WriterHook::default(),
        )
        .expect("start service");
        let app = router(Arc::clone(&service), 1_000_000);
        let grpc = GrpcAdapter::new(Arc::clone(&service), GrpcConfig::default());
        let sentinel = "S3A_B_ADMISSION_SENTINEL";
        let malformed_statement = format!("RETURN '{sentinel}_MALFORMED'");
        let noncanonical_statement = format!("RETURN '{sentinel}_NONCANONICAL'");
        let collision_statement = format!("RETURN '{sentinel}_COLLISION'");
        let retained_statement = format!("RETURN '{sentinel}_RETAINED'");

        let malformed_http = serde_json::json!({
            "query_handle": sentinel,
            "statement": malformed_statement.clone(),
            "params": {},
            "mode": "read",
            "framing": "json",
            "format_version": 3
        })
        .to_string();
        let malformed_http = app
            .clone()
            .oneshot(json_post("/query", malformed_http))
            .await
            .expect("malformed HTTP admission");
        assert_eq!(malformed_http.status(), StatusCode::BAD_REQUEST);
        let malformed_http_body = response_bytes(malformed_http).await;
        let malformed_http_error: WireErrorResponse =
            from_json(std::str::from_utf8(&malformed_http_body).expect("UTF-8"))
                .expect("decode malformed HTTP error");
        assert_eq!(malformed_http_error.code, WireErrorCode::InvalidArgument);
        assert_eq!(
            malformed_http_error.message,
            ErrorCode::InvalidArgument.public_message()
        );

        let malformed_grpc = proto::RunRequest {
            format_version: WIRE_VERSION.0,
            statement: malformed_statement.clone(),
            parameters: vec![],
            mode: proto::ExecutionMode::Read as i32,
            query_handle: Some(proto::QueryHandle {
                value: sentinel.to_owned(),
            }),
            requested_deadline: None,
        };
        let malformed_grpc = grpc_run_failure(&grpc, &malformed_grpc).await;
        assert_eq!(malformed_grpc.status, tonic::Code::InvalidArgument);
        assert_eq!(malformed_grpc.failure.code, malformed_http_error.code);
        assert_eq!(malformed_grpc.failure.message, malformed_http_error.message);

        let noncanonical = format!("{}B", "A".repeat(21));
        let noncanonical_http = serde_json::json!({
            "query_handle": noncanonical,
            "statement": noncanonical_statement.clone(),
            "params": {},
            "mode": "read",
            "framing": "json",
            "format_version": 3
        })
        .to_string();
        let noncanonical_http = app
            .clone()
            .oneshot(json_post("/query", noncanonical_http))
            .await
            .expect("noncanonical HTTP admission");
        assert_eq!(noncanonical_http.status(), StatusCode::BAD_REQUEST);
        let noncanonical_http_body = response_bytes(noncanonical_http).await;
        assert_eq!(noncanonical_http_body, malformed_http_body);
        let noncanonical_http_error: WireErrorResponse =
            from_json(std::str::from_utf8(&noncanonical_http_body).expect("UTF-8"))
                .expect("decode noncanonical HTTP error");
        let noncanonical_grpc = proto::RunRequest {
            format_version: WIRE_VERSION.0,
            statement: noncanonical_statement.clone(),
            parameters: vec![],
            mode: proto::ExecutionMode::Read as i32,
            query_handle: Some(proto::QueryHandle {
                value: format!("{}B", "A".repeat(21)),
            }),
            requested_deadline: None,
        };
        let noncanonical_grpc = grpc_run_failure(&grpc, &noncanonical_grpc).await;
        assert_eq!(noncanonical_grpc.status, tonic::Code::InvalidArgument);
        assert_eq!(noncanonical_http_error.code, malformed_http_error.code);
        assert_eq!(
            noncanonical_http_error.message,
            malformed_http_error.message
        );
        assert_eq!(noncanonical_grpc.failure.code, noncanonical_http_error.code);
        assert_eq!(
            noncanonical_grpc.failure.message,
            noncanonical_http_error.message
        );

        let collision_http_handle = WireQueryHandle::from_bytes([101; 16]);
        let collision_grpc_handle = WireQueryHandle::from_bytes([102; 16]);
        let _http_registration = service
            .register_query(
                QueryHandle::from_wire(collision_http_handle.clone()),
                CancellationToken::new(),
            )
            .expect("register HTTP collision");
        let _grpc_registration = service
            .register_query(
                QueryHandle::from_wire(collision_grpc_handle.clone()),
                CancellationToken::new(),
            )
            .expect("register gRPC collision");
        let collision_http = WireRequest {
            query_handle: collision_http_handle.clone(),
            requested_deadline: None,
            statement: collision_statement.clone(),
            params: BTreeMap::new(),
            mode: WireExecutionMode::Read,
            framing: WireFramingPreference::Json,
            format_version: WIRE_VERSION,
        };
        let collision_http = app
            .clone()
            .oneshot(json_post(
                "/query",
                to_json(&collision_http).expect("encode collision query"),
            ))
            .await
            .expect("collision HTTP admission");
        assert_eq!(collision_http.status(), StatusCode::BAD_REQUEST);
        let collision_http_body = response_bytes(collision_http).await;
        assert_eq!(collision_http_body, malformed_http_body);
        let collision_http_error: WireErrorResponse =
            from_json(std::str::from_utf8(&collision_http_body).expect("UTF-8"))
                .expect("decode collision HTTP error");
        let collision_grpc = proto::RunRequest {
            format_version: WIRE_VERSION.0,
            statement: collision_statement.clone(),
            parameters: vec![],
            mode: proto::ExecutionMode::Read as i32,
            query_handle: Some(proto::wire_query_handle_to_proto(&collision_grpc_handle)),
            requested_deadline: None,
        };
        let collision_grpc = grpc_run_failure(&grpc, &collision_grpc).await;
        assert_eq!(collision_grpc.status, tonic::Code::InvalidArgument);
        assert_eq!(collision_http_error.code, malformed_http_error.code);
        assert_eq!(collision_http_error.message, malformed_http_error.message);
        assert_eq!(collision_grpc.failure.code, collision_http_error.code);
        assert_eq!(collision_grpc.failure.message, collision_http_error.message);

        let retained_http_handle = WireQueryHandle::from_bytes([103; 16]);
        let retained_grpc_handle = WireQueryHandle::from_bytes([104; 16]);
        drop(
            service
                .register_query(
                    QueryHandle::from_wire(retained_http_handle.clone()),
                    CancellationToken::new(),
                )
                .expect("register retained HTTP duplicate"),
        );
        drop(
            service
                .register_query(
                    QueryHandle::from_wire(retained_grpc_handle.clone()),
                    CancellationToken::new(),
                )
                .expect("register retained gRPC duplicate"),
        );
        let retained_http_request = WireRequest {
            query_handle: retained_http_handle.clone(),
            requested_deadline: None,
            statement: retained_statement.clone(),
            params: BTreeMap::new(),
            mode: WireExecutionMode::Read,
            framing: WireFramingPreference::Json,
            format_version: WIRE_VERSION,
        };
        let retained_http_response = app
            .oneshot(json_post(
                "/query",
                to_json(&retained_http_request).expect("encode retained duplicate"),
            ))
            .await
            .expect("retained duplicate HTTP admission");
        assert_eq!(retained_http_response.status(), StatusCode::BAD_REQUEST);
        let retained_http_body = response_bytes(retained_http_response).await;
        assert_eq!(retained_http_body, malformed_http_body);
        let retained_http_error: WireErrorResponse =
            from_json(std::str::from_utf8(&retained_http_body).expect("UTF-8"))
                .expect("decode retained duplicate HTTP error");
        let retained_grpc_request = proto::RunRequest {
            format_version: WIRE_VERSION.0,
            statement: retained_statement.clone(),
            parameters: vec![],
            mode: proto::ExecutionMode::Read as i32,
            query_handle: Some(proto::wire_query_handle_to_proto(&retained_grpc_handle)),
            requested_deadline: None,
        };
        let retained_grpc_error = grpc_run_failure(&grpc, &retained_grpc_request).await;
        assert_eq!(retained_grpc_error.status, tonic::Code::InvalidArgument);
        assert_eq!(retained_http_error.code, malformed_http_error.code);
        assert_eq!(retained_http_error.message, malformed_http_error.message);
        assert_eq!(retained_grpc_error.failure.code, retained_http_error.code);
        assert_eq!(
            retained_grpc_error.failure.message,
            retained_http_error.message
        );
        for failure in [
            &malformed_http_error,
            &noncanonical_http_error,
            &collision_http_error,
            &retained_http_error,
        ] {
            assert_eq!(failure.format_version, WIRE_VERSION);
            assert_eq!(failure.code, WireErrorCode::InvalidArgument);
            assert_eq!(failure.message, ErrorCode::InvalidArgument.public_message());
            assert!(failure.partial_plan.is_none());
        }

        for failure in [
            &malformed_grpc,
            &noncanonical_grpc,
            &collision_grpc,
            &retained_grpc_error,
        ] {
            assert_eq!(failure.status, tonic::Code::InvalidArgument);
            assert_eq!(
                failure.grpc_message,
                ErrorCode::InvalidArgument.public_message()
            );
            assert_eq!(failure.failure.code, WireErrorCode::InvalidArgument);
            assert_eq!(failure.detail_version, WIRE_VERSION.0);
            assert!(failure.failure.partial_plan.is_none());
            assert_eq!(
                failure.failure.message,
                ErrorCode::InvalidArgument.public_message()
            );
            for value in [
                failure.grpc_message.as_str(),
                failure.failure.message.as_str(),
            ] {
                for secret in [
                    sentinel,
                    malformed_statement.as_str(),
                    noncanonical_statement.as_str(),
                    collision_statement.as_str(),
                    retained_statement.as_str(),
                    noncanonical.as_str(),
                    collision_http_handle.as_str(),
                    collision_grpc_handle.as_str(),
                    retained_http_handle.as_str(),
                    retained_grpc_handle.as_str(),
                ] {
                    assert!(!value.contains(secret));
                }
            }
            for secret in [
                sentinel,
                noncanonical.as_str(),
                collision_http_handle.as_str(),
                collision_grpc_handle.as_str(),
                retained_http_handle.as_str(),
                retained_grpc_handle.as_str(),
                "Active",
                "Retained",
                "registry",
                "capacity",
            ] {
                assert!(!failure
                    .detail_bytes
                    .windows(secret.len())
                    .any(|window| window == secret.as_bytes()));
            }
        }

        for body in [
            &malformed_http_body,
            &noncanonical_http_body,
            &collision_http_body,
            &retained_http_body,
        ] {
            for secret in [
                sentinel,
                noncanonical.as_str(),
                collision_http_handle.as_str(),
                collision_grpc_handle.as_str(),
                retained_http_handle.as_str(),
                retained_grpc_handle.as_str(),
                "Active",
                "Retained",
                "registry",
                "capacity",
            ] {
                assert!(
                    !body
                        .windows(secret.len())
                        .any(|window| window == secret.as_bytes()),
                    "HTTP response leaked {secret:?}: {}",
                    String::from_utf8_lossy(body)
                );
            }
        }

        let events = capture.events();
        let mut http_signatures = Vec::new();
        let mut grpc_signatures = Vec::new();
        for event in events {
            assert_eq!(
                event.get(TARGET_KEY).map(String::as_str),
                Some(TARGET_ACCESS),
                "all rejected admissions stop before query logging"
            );
            let allowed: &[&str] = if event.contains_key("op") {
                &[
                    TARGET_KEY,
                    "request_id",
                    "op",
                    "mode",
                    "framing",
                    "status",
                    "code",
                    "lane",
                    "latency_us",
                ]
            } else {
                &[
                    TARGET_KEY,
                    "request_id",
                    "transport",
                    "rpc",
                    "status",
                    "code",
                    "lane",
                    "latency_us",
                ]
            };
            assert!(
                event.keys().all(|field| allowed.contains(&field.as_str())),
                "admission event contains only allowlisted fields: {event:?}"
            );
            let mut signature = event.clone();
            signature.remove("request_id");
            signature.remove("latency_us");
            if event.contains_key("op") {
                http_signatures.push(signature);
            } else {
                grpc_signatures.push(signature);
            }
            for value in event.values() {
                for secret in [
                    sentinel,
                    noncanonical.as_str(),
                    collision_http_handle.as_str(),
                    collision_grpc_handle.as_str(),
                    retained_http_handle.as_str(),
                    retained_grpc_handle.as_str(),
                    "Active",
                    "Retained",
                    "registry",
                    "capacity",
                ] {
                    assert!(
                        !value.contains(secret),
                        "event leaked {secret:?}: {event:?}"
                    );
                }
            }
        }
        assert_eq!(http_signatures.len(), 4);
        assert!(http_signatures.windows(2).all(|pair| pair[0] == pair[1]));
        assert_eq!(grpc_signatures.len(), 4);
        assert!(grpc_signatures.windows(2).all(|pair| pair[0] == pair[1]));
    }

    async fn run_expired_control_nondisclosure() {
        let capture = begin_session();
        let db = TemporaryDatabase::create("expired-nondisclosure");
        let service = ExecutionService::start_with_test_hooks(
            db.clone(),
            ServerConfig::default(),
            TestHook::default(),
            WriterHook::default(),
        )
        .expect("start service");
        let app = router(Arc::clone(&service), 1_000_000);
        let grpc = GrpcAdapter::new(Arc::clone(&service), GrpcConfig::default());
        let handle = WireQueryHandle::from_bytes([118; 16]);
        let owner_sentinel = u64::from_be_bytes(*b"EXPROWNR");
        let owner_sentinel_text = owner_sentinel.to_string();
        let registration = service
            .register_query_for_test_owner(
                QueryHandle::from_wire(handle.clone()),
                CancellationToken::new(),
                owner_sentinel,
            )
            .expect("register expiring foreign-owned query");
        drop(registration);
        assert!(service.expire_retained_query_for_test(&QueryHandle::from_wire(handle.clone())));
        let control_sentinel = "S3A_B_EXPIRED_CONTROL_SENTINEL";
        let request = WireCancelRequest {
            format_version: WIRE_VERSION,
            handle: handle.clone(),
            control: WireControlMetadata::new(BTreeMap::from([(
                "sentinel".to_owned(),
                control_sentinel.to_owned(),
            )]))
            .expect("bounded control metadata"),
        };

        let http_response = app
            .oneshot(json_post(
                "/query/cancel",
                to_json(&request).expect("encode expired request"),
            ))
            .await
            .expect("expired HTTP route");
        assert_eq!(http_response.status(), StatusCode::BAD_REQUEST);
        let http_body = response_bytes(http_response).await;
        let http_failure: WireErrorResponse =
            from_json(std::str::from_utf8(&http_body).expect("UTF-8"))
                .expect("decode expired HTTP failure");
        assert_eq!(http_failure.format_version, WIRE_VERSION);
        assert_eq!(http_failure.code, WireErrorCode::InvalidArgument);
        assert_eq!(
            http_failure.message,
            ErrorCode::InvalidArgument.public_message()
        );
        assert!(http_failure.partial_plan.is_none());

        let grpc_failure = grpc_cancel(&grpc, &request)
            .await
            .expect_err("expired gRPC route");
        assert_eq!(grpc_failure.status, tonic::Code::InvalidArgument);
        assert_eq!(
            grpc_failure.grpc_message,
            ErrorCode::InvalidArgument.public_message()
        );
        assert_eq!(grpc_failure.detail_version, WIRE_VERSION.0);
        assert_eq!(grpc_failure.failure.code, WireErrorCode::InvalidArgument);
        assert_eq!(
            grpc_failure.failure.message,
            ErrorCode::InvalidArgument.public_message()
        );
        assert!(grpc_failure.failure.partial_plan.is_none());

        let allowed_http = [
            TARGET_KEY,
            "request_id",
            "op",
            "status",
            "code",
            "lane",
            "latency_us",
        ];
        let allowed_grpc = [
            TARGET_KEY,
            "request_id",
            "transport",
            "rpc",
            "status",
            "code",
            "lane",
            "latency_us",
        ];
        let events = capture.events();
        assert_eq!(events.len(), 2, "one event per expired control transport");
        for event in &events {
            assert_eq!(
                event.get(TARGET_KEY).map(String::as_str),
                Some(TARGET_ACCESS)
            );
            let allowed = if event.contains_key("op") {
                assert_eq!(
                    event.get("op").map(String::as_str),
                    Some("POST /query/cancel")
                );
                assert_eq!(event.get("status").map(String::as_str), Some("400"));
                &allowed_http[..]
            } else {
                assert_eq!(event.get("transport").map(String::as_str), Some("grpc"));
                assert_eq!(event.get("rpc").map(String::as_str), Some("Cancel"));
                assert_eq!(event.get("status").map(String::as_str), Some("3"));
                &allowed_grpc[..]
            };
            assert_eq!(
                event.get("code").map(String::as_str),
                Some("Some(InvalidArgument)")
            );
            assert_eq!(event.get("lane").map(String::as_str), Some("none"));
            assert!(
                event.keys().all(|field| allowed.contains(&field.as_str())),
                "expired event contains only allowlisted fields: {event:?}"
            );
        }

        for bytes in [&http_body, &grpc_failure.detail_bytes] {
            for secret in [
                handle.as_str(),
                control_sentinel,
                owner_sentinel_text.as_str(),
                "Active",
                "Retained",
                "registry",
                "capacity",
            ] {
                assert!(!bytes
                    .windows(secret.len())
                    .any(|window| window == secret.as_bytes()));
            }
        }
        for event in events {
            for value in event.values() {
                for secret in [
                    handle.as_str(),
                    control_sentinel,
                    owner_sentinel_text.as_str(),
                    "Active",
                    "Retained",
                    "registry",
                    "capacity",
                ] {
                    assert!(!value.contains(secret));
                }
            }
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn control_and_admission_responses_and_logs_are_sanitized_for_every_failure_class() {
        run_owner_control_lifecycle_matrix().await;
        run_expired_control_nondisclosure().await;
        run_admission_failure_nondisclosure().await;
    }

    #[tokio::test(flavor = "current_thread")]
    async fn control_and_admission_failures_are_non_disclosing_across_responses_and_logs() {
        run_owner_control_lifecycle_matrix().await;
        run_admission_failure_nondisclosure().await;
    }

    #[tokio::test(flavor = "current_thread")]
    async fn full_query_registry_refuses_before_query_visibility() {
        let db = TemporaryDatabase::create("capacity");
        let baseline_nodes = db.storage().node_count().expect("baseline node count");
        let service = ExecutionService::start_with_test_hooks(
            db.clone(),
            ServerConfig::default(),
            TestHook::default(),
            WriterHook::default(),
        )
        .expect("start service");
        let active_capacity = service.query_registry_bounds_for_test().0;
        let registrations: Vec<_> = (0..active_capacity)
            .map(|index| {
                let mut bytes = [0; 16];
                bytes[8..].copy_from_slice(&(index as u64 + 1).to_be_bytes());
                service
                    .register_query(
                        QueryHandle::from_wire(WireQueryHandle::from_bytes(bytes)),
                        CancellationToken::new(),
                    )
                    .expect("fill registry")
            })
            .collect();
        assert_eq!(
            service.query_registry_counts_for_test(),
            (active_capacity, 0)
        );

        let app = router(Arc::clone(&service), 1_000_000);
        let query = WireRequest {
            query_handle: WireQueryHandle::from_bytes([255; 16]),
            requested_deadline: None,
            statement: "CREATE (:MustNotStartAtRegistryCapacity)".to_owned(),
            params: BTreeMap::new(),
            mode: WireExecutionMode::Write,
            framing: WireFramingPreference::Json,
            format_version: WIRE_VERSION,
        };
        let response = app
            .oneshot(json_post("/query", to_json(&query).expect("encode query")))
            .await
            .expect("query route");
        assert_eq!(response.status(), http_status_for(ErrorCode::Busy));
        assert_eq!(
            service.query_registry_counts_for_test(),
            (active_capacity, 0),
            "refused query creates no registry entry"
        );
        assert_eq!(service.active_reads(), 0);
        assert_eq!(service.read_queue_depth(), 0);
        assert_eq!(service.active_writes(), 0);
        assert_eq!(
            db.storage().node_count().expect("node count after refusal"),
            baseline_nodes,
            "capacity-refused mutation never crosses the execution/commit boundary"
        );
        drop(registrations);
        assert_eq!(service.query_registry_counts_for_test().0, 0);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn resent_write_is_refused_after_newer_reads_and_a_long_wait() {
        let db = TemporaryDatabase::create("resent-write");
        let baseline_nodes = db.storage().node_count().expect("baseline node count");
        let config = ServerConfig {
            max_retained_queries: 4,
            ..ServerConfig::default()
        };
        let service = ExecutionService::start_with_test_hooks(
            db.clone(),
            config,
            TestHook::default(),
            WriterHook::default(),
        )
        .expect("start service");
        let app = router(Arc::clone(&service), 1_000_000);
        let send = |id: u8, statement: &str, mode: WireExecutionMode| {
            let request = WireRequest {
                query_handle: WireQueryHandle::from_bytes([id; 16]),
                requested_deadline: None,
                statement: statement.to_owned(),
                params: BTreeMap::new(),
                mode,
                framing: WireFramingPreference::Json,
                format_version: WIRE_VERSION,
            };
            let app = app.clone();
            let service = Arc::clone(&service);
            let body = to_json(&request).expect("encode query");
            async move {
                let response = app
                    .oneshot(json_post("/query", body))
                    .await
                    .expect("query route");
                // The lane retires the handle explicitly, with the last owner's drop as the fallback;
                // either can follow the response.
                let handle = QueryHandle::from_wire(WireQueryHandle::from_bytes([id; 16]));
                tokio::time::timeout(Duration::from_secs(30), async {
                    while service.query_state_for_test(&handle)
                        == crate::query_registry::QueryEntryState::Active
                    {
                        tokio::task::yield_now().await;
                    }
                })
                .await
                .expect("query retires");
                response.status()
            }
        };
        let create = "CREATE (:ResentWrite)";
        let node_count = || db.storage().node_count().expect("node count") - baseline_nodes;

        assert_eq!(
            send(1, create, WireExecutionMode::Write).await,
            StatusCode::OK
        );
        for read in 2..10 {
            assert_eq!(
                send(read, "RETURN 1 AS n", WireExecutionMode::Read).await,
                StatusCode::OK
            );
        }
        crate::query_registry::advance_system_clock_for_test(Duration::from_secs(305));
        assert_eq!(
            send(1, create, WireExecutionMode::Write).await,
            http_status_for(ErrorCode::InvalidArgument)
        );
        assert_eq!(node_count(), 1);

        // Past the window the handle is forgotten, which shows the refusal above was the window's.
        crate::query_registry::advance_system_clock_for_test(Duration::from_secs(55));
        assert_eq!(
            send(1, create, WireExecutionMode::Write).await,
            StatusCode::OK
        );
        assert_eq!(node_count(), 2);
    }

    /// Send one query under the handle made of `id` and wait until that handle is no longer active.
    async fn send_under_handle(
        service: Arc<ExecutionService>,
        id: u8,
        statement: &'static str,
        mode: WireExecutionMode,
    ) -> StatusCode {
        let wire = WireQueryHandle::from_bytes([id; 16]);
        let request = WireRequest {
            query_handle: wire.clone(),
            requested_deadline: None,
            statement: statement.to_owned(),
            params: BTreeMap::new(),
            mode,
            framing: WireFramingPreference::Json,
            format_version: WIRE_VERSION,
        };
        let body = to_json(&request).expect("encode query");
        let status = router(Arc::clone(&service), 1_000_000)
            .oneshot(json_post("/query", body))
            .await
            .expect("query route")
            .status();
        let handle = QueryHandle::from_wire(wire);
        tokio::time::timeout(Duration::from_secs(30), async {
            while service.query_state_for_test(&handle)
                == crate::query_registry::QueryEntryState::Active
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("query retires");
        status
    }

    #[tokio::test(flavor = "current_thread")]
    async fn requests_that_never_ran_do_not_displace_a_finished_write() {
        let db = TemporaryDatabase::create("never-ran");
        let baseline_nodes = db.storage().node_count().expect("baseline node count");
        let config = ServerConfig {
            max_retained_queries: 4,
            max_write_queue_depth: 1,
            max_write_batch_size: 1,
            ..ServerConfig::default()
        };
        let submitted = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let service = ExecutionService::start_with_test_hooks(
            db.clone(),
            config,
            TestHook::default(),
            WriterHook {
                try_send_invocations: Some(Arc::clone(&submitted)),
                ..WriterHook::default()
            },
        )
        .expect("start service");
        let send =
            |id, statement, mode| send_under_handle(Arc::clone(&service), id, statement, mode);
        let create = "CREATE (:Once)";
        let write = WireExecutionMode::Write;
        let refused_resend = http_status_for(ErrorCode::InvalidArgument);
        let node_count = || db.storage().node_count().expect("node count") - baseline_nodes;

        assert_eq!(send(1, create, write).await, StatusCode::OK);

        for id in 10..20 {
            assert_ne!(send(id, "NOT A STATEMENT", write).await, StatusCode::OK);
        }
        assert_eq!(
            send(1, create, write).await,
            refused_resend,
            "syntax errors"
        );

        for id in 20..30 {
            assert_ne!(
                send(id, create, WireExecutionMode::Read).await,
                StatusCode::OK
            );
        }
        assert_eq!(send(1, create, write).await, refused_resend, "read mode");

        // Hold the write gate so one write is in the lane and another fills its queue.
        let gate = db.storage().begin_write().expect("hold the write gate");
        let running = tokio::spawn(send(2, create, write));
        while service.active_writes() == 0 {
            tokio::task::yield_now().await;
        }
        let queued = tokio::spawn(send(3, create, write));
        while submitted.load(std::sync::atomic::Ordering::SeqCst) < 3 {
            tokio::task::yield_now().await;
        }
        for id in 30..40 {
            assert_eq!(
                send(id, create, write).await,
                http_status_for(ErrorCode::Busy),
                "the queue is full"
            );
        }
        assert_eq!(send(1, create, write).await, refused_resend, "full queue");
        drop(gate);
        assert_eq!(running.await.expect("running write"), StatusCode::OK);
        assert_eq!(queued.await.expect("queued write"), StatusCode::OK);

        for id in [1, 2, 3] {
            assert_eq!(send(id, create, write).await, refused_resend);
        }
        assert_eq!(node_count(), 3);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn finished_index_change_and_profile_write_stay_through_a_flood() {
        let db = TemporaryDatabase::create("accepted-dispatch");
        let service = ExecutionService::start_with_test_hooks(
            db.clone(),
            ServerConfig {
                max_retained_queries: 4,
                ..ServerConfig::default()
            },
            TestHook::default(),
            WriterHook::default(),
        )
        .expect("start service");
        let send =
            |id, statement, mode| send_under_handle(Arc::clone(&service), id, statement, mode);
        let write = WireExecutionMode::Write;
        let index = "CREATE INDEX ON :Once(id)";
        let profile = "PROFILE CREATE (:Once)";

        assert_eq!(send(1, index, write).await, StatusCode::OK);
        assert_eq!(send(2, profile, write).await, StatusCode::OK);
        for id in 10..20 {
            assert_eq!(
                send(id, "RETURN 1 AS n", WireExecutionMode::Read).await,
                StatusCode::OK
            );
            assert_ne!(
                send(id + 10, "NOT A STATEMENT", write).await,
                StatusCode::OK
            );
        }
        for (id, statement) in [(1, index), (2, profile)] {
            assert_eq!(
                send(id, statement, write).await,
                http_status_for(ErrorCode::InvalidArgument),
                "{statement}"
            );
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn panic_between_marking_and_sending_a_write_keeps_its_handle() {
        let db = TemporaryDatabase::create("panic-before-send");
        let hook = WriterHook::default();
        let panic_before_send = Arc::clone(&hook.panic_before_send);
        let service = ExecutionService::start_with_test_hooks(
            db.clone(),
            ServerConfig {
                max_retained_queries: 4,
                ..ServerConfig::default()
            },
            TestHook::default(),
            hook,
        )
        .expect("start service");
        let send =
            |id, statement, mode| send_under_handle(Arc::clone(&service), id, statement, mode);
        let write = WireExecutionMode::Write;
        let create = "CREATE (:Once)";

        panic_before_send.store(true, std::sync::atomic::Ordering::SeqCst);
        assert!(tokio::spawn(send(1, create, write))
            .await
            .expect_err("the injected panic")
            .is_panic());
        for id in 10..20 {
            assert_ne!(send(id, "NOT A STATEMENT", write).await, StatusCode::OK);
        }
        assert_eq!(
            send(1, create, write).await,
            http_status_for(ErrorCode::InvalidArgument)
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn requested_deadline_http_adapter_validates_before_registration() {
        let db = TemporaryDatabase::create("deadline-policy");
        let service = ExecutionService::start_with_test_hooks(
            db.clone(),
            ServerConfig::default(),
            TestHook::default(),
            WriterHook::default(),
        )
        .expect("start service");
        let app = router(Arc::clone(&service), 1_000_000);

        for (index, requested_deadline) in [
            None,
            Some(WireRequestedDeadline { timeout_ms: 5_000 }),
            Some(WireRequestedDeadline {
                timeout_ms: 300_000,
            }),
            Some(WireRequestedDeadline {
                timeout_ms: 300_001,
            }),
        ]
        .into_iter()
        .enumerate()
        {
            let request = WireRequest {
                query_handle: WireQueryHandle::from_bytes([index as u8 + 1; 16]),
                requested_deadline,
                statement: "RETURN 1 AS n".to_owned(),
                params: BTreeMap::new(),
                mode: WireExecutionMode::Read,
                framing: WireFramingPreference::Json,
                format_version: WIRE_VERSION,
            };
            let response = app
                .clone()
                .oneshot(json_post(
                    "/query",
                    to_json(&request).expect("encode valid deadline request"),
                ))
                .await
                .expect("valid deadline route");
            assert_eq!(response.status(), StatusCode::OK);
        }

        for (index, payload) in [
            r#"{"timeout_ms":0}"#,
            "12345",
            r#"{"timeout_ms":18446744073709551616}"#,
        ]
        .into_iter()
        .enumerate()
        {
            let handle = WireQueryHandle::from_bytes([index as u8 + 20; 16]);
            let before = service.query_registry_counts_for_test();
            let raw = format!(
                r#"{{"query_handle":"{}","requested_deadline":{payload},"statement":"RETURN 1 AS n","params":{{}},"mode":"read","framing":"json","format_version":3}}"#,
                handle.as_str()
            );
            let response = app
                .clone()
                .oneshot(json_post("/query", raw))
                .await
                .expect("invalid deadline route");
            assert_eq!(response.status(), StatusCode::BAD_REQUEST);
            assert_eq!(service.query_registry_counts_for_test(), before);
            assert_eq!(service.active_reads(), 0);
            assert_eq!(service.read_queue_depth(), 0);

            let retry = WireRequest {
                query_handle: handle,
                requested_deadline: None,
                statement: "RETURN 1 AS n".to_owned(),
                params: BTreeMap::new(),
                mode: WireExecutionMode::Read,
                framing: WireFramingPreference::Json,
                format_version: WIRE_VERSION,
            };
            let retry = app
                .clone()
                .oneshot(json_post("/query", to_json(&retry).expect("encode retry")))
                .await
                .expect("same-handle retry route");
            assert_eq!(
                retry.status(),
                StatusCode::OK,
                "invalid deadline never registered its handle"
            );
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn queued_read_deadline_records_reason_without_starting_work() {
        let db = TemporaryDatabase::create("queued-deadline-reason");
        let (arrived_tx, arrived_rx) = std::sync::mpsc::channel();
        let latch = Arc::new(CapLatch::new(arrived_tx));
        let mut read_hook = TestHook::default();
        read_hook.latch = Some(Arc::clone(&latch));
        let config = ServerConfig {
            max_read_concurrency: 1,
            ..ServerConfig::default()
        };
        let service = ExecutionService::start_with_test_hooks(
            db.clone(),
            config,
            read_hook,
            WriterHook::default(),
        )
        .expect("start service");
        let _open_latch = OpenLatchOnDrop(Arc::clone(&latch));
        let app = router(Arc::clone(&service), 1_000_000);

        let held = WireRequest {
            query_handle: WireQueryHandle::from_bytes([201; 16]),
            requested_deadline: Some(WireRequestedDeadline { timeout_ms: 5_000 }),
            statement: "RETURN 1 AS n".to_owned(),
            params: BTreeMap::new(),
            mode: WireExecutionMode::Read,
            framing: WireFramingPreference::Json,
            format_version: WIRE_VERSION,
        };
        let held_app = app.clone();
        let held_task = tokio::spawn(async move {
            held_app
                .oneshot(json_post(
                    "/query",
                    to_json(&held).expect("encode held request"),
                ))
                .await
        });
        tokio::task::spawn_blocking(move || {
            arrived_rx
                .recv_timeout(Duration::from_secs(10))
                .expect("first read reaches execution hold");
        })
        .await
        .expect("arrival waiter");
        assert_eq!(service.active_reads(), 1);

        let queued_handle = WireQueryHandle::from_bytes([202; 16]);
        let queued = WireRequest {
            query_handle: queued_handle.clone(),
            requested_deadline: Some(WireRequestedDeadline { timeout_ms: 100 }),
            statement: "RETURN 2 AS n".to_owned(),
            params: BTreeMap::new(),
            mode: WireExecutionMode::Read,
            framing: WireFramingPreference::Json,
            format_version: WIRE_VERSION,
        };
        let response = app
            .oneshot(json_post(
                "/query",
                to_json(&queued).expect("encode queued request"),
            ))
            .await
            .expect("queued deadline response");
        assert_eq!(response.status(), StatusCode::GATEWAY_TIMEOUT);
        assert_eq!(
            service.query_terminal_for_test(&QueryHandle::from_wire(queued_handle)),
            Some(crate::query_registry::QueryTerminalOutcome::Reason(
                grax_wire::WireTerminalReason::Deadline
            ))
        );
        assert_eq!(service.active_reads(), 1, "queued read acquired no permit");
        assert_eq!(service.read_queue_depth(), 0);

        latch.open();
        assert_eq!(
            held_task
                .await
                .expect("held task joins")
                .expect("held route")
                .status(),
            StatusCode::OK
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn http_post_first_event_deadline_claims_before_cancelling_for_both_framings() {
        for (seed, framing, tag) in [
            (211, WireFramingPreference::Json, "json"),
            (212, WireFramingPreference::Ndjson, "ndjson"),
        ] {
            let db = TemporaryDatabase::create(&format!("post-first-deadline-{tag}"));
            db.session()
                .run(
                    "CREATE (:PostFirstDeadline {name: 'held'})",
                    std::collections::HashMap::new(),
                )
                .expect("seed one row");
            let (arrived_tx, arrived_rx) = std::sync::mpsc::channel();
            let latch = Arc::new(CapLatch::new(arrived_tx));
            let mut read_hook = TestHook::default();
            read_hook.latch = Some(Arc::clone(&latch));
            let service = ExecutionService::start_with_test_hooks(
                db.clone(),
                ServerConfig::default(),
                read_hook,
                WriterHook::default(),
            )
            .expect("start service");
            let _open_latch = OpenLatchOnDrop(Arc::clone(&latch));
            let app = router(Arc::clone(&service), 1_000_000);
            let wire_handle = WireQueryHandle::from_bytes([seed; 16]);
            let request = WireRequest {
                query_handle: wire_handle.clone(),
                requested_deadline: Some(WireRequestedDeadline { timeout_ms: 100 }),
                statement: "MATCH (n:PostFirstDeadline) RETURN n.name".to_owned(),
                params: BTreeMap::new(),
                mode: WireExecutionMode::Read,
                framing,
                format_version: WIRE_VERSION,
            };
            let query = tokio::spawn(app.oneshot(json_post(
                "/query",
                to_json(&request).expect("encode request"),
            )));
            tokio::task::spawn_blocking(move || {
                arrived_rx
                    .recv_timeout(Duration::from_secs(10))
                    .expect("producer parks after publishing columns");
            })
            .await
            .expect("arrival waiter");

            let response = query.await.expect("query task").expect("query route");
            assert_eq!(response.status(), StatusCode::GATEWAY_TIMEOUT, "{tag}");
            assert_eq!(
                service.query_terminal_for_test(&QueryHandle::from_wire(wire_handle)),
                Some(crate::query_registry::QueryTerminalOutcome::Reason(
                    grax_wire::WireTerminalReason::Deadline
                )),
                "{tag}"
            );
            latch.open();
            assert_eq!(service.shutdown(), ShutdownResult::Stopped);
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn ndjson_deadline_precedes_a_delayed_first_body_poll() {
        let db = TemporaryDatabase::create("ndjson-delayed-first-poll");
        let service = ExecutionService::start_with_test_hooks(
            db.clone(),
            ServerConfig::default(),
            TestHook::default(),
            WriterHook::default(),
        )
        .expect("start service");
        let app = router(Arc::clone(&service), 1_000_000);
        let wire_handle = WireQueryHandle::from_bytes([213; 16]);
        let request = WireRequest {
            query_handle: wire_handle.clone(),
            requested_deadline: Some(WireRequestedDeadline { timeout_ms: 100 }),
            statement: "RETURN 1 AS n".to_owned(),
            params: BTreeMap::new(),
            mode: WireExecutionMode::Read,
            framing: WireFramingPreference::Ndjson,
            format_version: WIRE_VERSION,
        };
        let response = app
            .oneshot(json_post(
                "/query",
                to_json(&request).expect("encode request"),
            ))
            .await
            .expect("route returns primed body");
        assert_eq!(response.status(), StatusCode::OK);

        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if service.query_terminal_for_test(&QueryHandle::from_wire(wire_handle.clone()))
                    == Some(crate::query_registry::QueryTerminalOutcome::Clean)
                {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("producer publishes Clean before deadline");
        tokio::time::sleep(Duration::from_millis(150)).await;
        let mut body = response.into_body();
        let first = std::future::poll_fn(|cx| Pin::new(&mut body).poll_frame(cx)).await;
        // S3a-c Story 16: winner-derived — the ALREADY-decided Clean winner beat the deadline
        // timer's own claim attempt to the punch (this is exactly AC10's single-truthful-terminal
        // guarantee), so the body correctly delivers the real primed header+row data instead of
        // discarding it for a fabricated deadline failure the query never actually suffered.
        let first_text = String::from_utf8(
            first
                .expect("a first frame")
                .expect("the first frame is data")
                .into_data()
                .expect("the primed frame carries data")
                .to_vec(),
        )
        .expect("UTF-8 primed chunk");
        assert!(
            first_text.starts_with(r#"{"kind":"header""#),
            "a deadline timer that LOSES must not suppress the cached header/row data: \
             {first_text:?}"
        );
        assert!(
            first_text.contains(r#""kind":"row""#),
            "the primed chunk still carries its real row record: {first_text:?}"
        );
        let second_text = String::from_utf8(
            std::future::poll_fn(|cx| Pin::new(&mut body).poll_frame(cx))
                .await
                .expect("a terminal frame")
                .expect("the terminal frame is data")
                .into_data()
                .expect("the terminal frame carries data")
                .to_vec(),
        )
        .expect("UTF-8 terminal record");
        match from_json::<WireNdjsonRecord>(second_text.trim_end()).expect("decode terminal record")
        {
            WireNdjsonRecord::Terminal(envelope) => assert_eq!(
                envelope.body,
                WireTerminalBody::Clean {
                    stats: WireTerminalStats { rows_returned: 1 },
                },
                "the WINNING Clean terminal is projected with its truthful delivered-row count, \
                 never the losing deadline's Reason"
            ),
            other => panic!("the second frame must be the terminal record, got {other:?}"),
        }
        let third = std::future::poll_fn(|cx| Pin::new(&mut body).poll_frame(cx)).await;
        assert!(third.is_none(), "the body reaches a clean EOF");
        assert_eq!(
            service.query_terminal_for_test(&QueryHandle::from_wire(wire_handle)),
            Some(crate::query_registry::QueryTerminalOutcome::Clean),
            "the already-completed producer's winner is untouched by the losing deadline attempt"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn http_request_and_ndjson_body_drops_record_disconnect() {
        {
            let db = TemporaryDatabase::create("disconnect-buffered-request");
            let (arrived_tx, arrived_rx) = std::sync::mpsc::channel();
            let hold = Arc::new(CapLatch::new(arrived_tx));
            let mut read_hook = TestHook::default();
            read_hook.pre_columns_hold = Some(Arc::clone(&hold));
            let config = ServerConfig {
                max_read_concurrency: 1,
                max_inflight_reads: 1,
                batch_channel_capacity: 1,
                ..ServerConfig::default()
            };
            let service = ExecutionService::start_with_test_hooks(
                db.clone(),
                config,
                read_hook,
                WriterHook::default(),
            )
            .expect("start service");
            let _open_hold = OpenLatchOnDrop(Arc::clone(&hold));
            let app = router(Arc::clone(&service), 1_000_000);
            let wire_handle = WireQueryHandle::from_bytes([221; 16]);
            let handle = QueryHandle::from_wire(wire_handle.clone());
            let request = WireRequest {
                query_handle: wire_handle,
                requested_deadline: None,
                statement: "RETURN 1 AS n".to_owned(),
                params: BTreeMap::new(),
                mode: WireExecutionMode::Read,
                framing: WireFramingPreference::Json,
                format_version: WIRE_VERSION,
            };

            let query = tokio::spawn(app.oneshot(json_post(
                "/query",
                to_json(&request).expect("encode disconnect request"),
            )));
            tokio::task::spawn_blocking(move || {
                arrived_rx
                    .recv_timeout(Duration::from_secs(10))
                    .expect("buffered read parks before columns");
            })
            .await
            .expect("arrival waiter");
            query.abort();
            assert!(query
                .await
                .expect_err("request task is aborted")
                .is_cancelled());
            hold.open();

            tokio::time::timeout(Duration::from_secs(10), async {
                loop {
                    if service.active_reads() == 0
                        && service.query_state_for_test(&handle)
                            == crate::query_registry::QueryEntryState::Retained
                    {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("buffered request drop reclaims the producer");
            assert_eq!(
                service.query_terminal_for_test(&handle),
                Some(crate::query_registry::QueryTerminalOutcome::Reason(
                    grax_wire::WireTerminalReason::Disconnect
                )),
                "buffered request drop records the internal disconnect winner"
            );
        }

        {
            let db = TemporaryDatabase::create("disconnect-ndjson-body");
            let write = db.storage().begin_write().expect("begin seed write");
            let label = write
                .intern_label("DisconnectRow")
                .expect("intern disconnect label");
            let key = write
                .intern_propkey("n")
                .expect("intern disconnect property");
            for n in 0..4096_u64 {
                let mut props = grax_core::PropMap::new();
                props.insert(key, grax_core::Value::Int(n as i64));
                write
                    .create_node(vec![label], props)
                    .expect("create disconnect row");
            }
            write.commit().expect("commit disconnect rows");
            let config = ServerConfig {
                max_read_concurrency: 1,
                max_inflight_reads: 1,
                batch_channel_capacity: 1,
                ..ServerConfig::default()
            };
            let service = ExecutionService::start_with_test_hooks(
                db.clone(),
                config,
                TestHook::default(),
                WriterHook::default(),
            )
            .expect("start service");
            let app = router(Arc::clone(&service), 1_000_000);
            let wire_handle = WireQueryHandle::from_bytes([222; 16]);
            let handle = QueryHandle::from_wire(wire_handle.clone());
            let request = WireRequest {
                query_handle: wire_handle,
                requested_deadline: None,
                statement: "MATCH (n:DisconnectRow) RETURN n.n".to_owned(),
                params: BTreeMap::new(),
                mode: WireExecutionMode::Read,
                framing: WireFramingPreference::Ndjson,
                format_version: WIRE_VERSION,
            };
            let response = app
                .oneshot(json_post(
                    "/query",
                    to_json(&request).expect("encode disconnect request"),
                ))
                .await
                .expect("query route");
            assert_eq!(response.status(), StatusCode::OK);
            drop(response);

            tokio::time::timeout(Duration::from_secs(10), async {
                loop {
                    if service.active_reads() == 0
                        && service.query_state_for_test(&handle)
                            == crate::query_registry::QueryEntryState::Retained
                    {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("NDJSON body drop reclaims the producer");
            assert_eq!(
                service.query_terminal_for_test(&handle),
                Some(crate::query_registry::QueryTerminalOutcome::Reason(
                    grax_wire::WireTerminalReason::Disconnect
                )),
                "NDJSON body drop records the internal disconnect winner"
            );
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn queued_http_drop_records_disconnect_without_starting_the_read() {
        let db = TemporaryDatabase::create("queued-disconnect");
        let (arrived_tx, arrived_rx) = std::sync::mpsc::channel();
        let hold = Arc::new(CapLatch::new(arrived_tx));
        let mut read_hook = TestHook::default();
        read_hook.pre_columns_hold = Some(Arc::clone(&hold));
        let config = ServerConfig {
            max_read_concurrency: 1,
            ..ServerConfig::default()
        };
        let service = ExecutionService::start_with_test_hooks(
            db.clone(),
            config,
            read_hook,
            WriterHook::default(),
        )
        .expect("start service");
        let _open_hold = OpenLatchOnDrop(Arc::clone(&hold));
        let app = router(Arc::clone(&service), 1_000_000);

        let held = WireRequest {
            query_handle: WireQueryHandle::from_bytes([224; 16]),
            requested_deadline: None,
            statement: "RETURN 1 AS n".to_owned(),
            params: BTreeMap::new(),
            mode: WireExecutionMode::Read,
            framing: WireFramingPreference::Json,
            format_version: WIRE_VERSION,
        };
        let held_task = tokio::spawn(app.clone().oneshot(json_post(
            "/query",
            to_json(&held).expect("encode held read"),
        )));
        tokio::task::spawn_blocking(move || {
            arrived_rx
                .recv_timeout(Duration::from_secs(10))
                .expect("held read occupies the permit");
        })
        .await
        .expect("arrival waiter");

        let queued_wire = WireQueryHandle::from_bytes([225; 16]);
        let queued_handle = QueryHandle::from_wire(queued_wire.clone());
        let queued = WireRequest {
            query_handle: queued_wire,
            requested_deadline: None,
            statement: "RETURN 2 AS n".to_owned(),
            params: BTreeMap::new(),
            mode: WireExecutionMode::Read,
            framing: WireFramingPreference::Json,
            format_version: WIRE_VERSION,
        };
        let queued_task = tokio::spawn(app.oneshot(json_post(
            "/query",
            to_json(&queued).expect("encode queued read"),
        )));
        tokio::time::timeout(Duration::from_secs(10), async {
            while service.read_queue_depth() != 1 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("second read queues behind the saturated permit");
        queued_task.abort();
        assert!(queued_task
            .await
            .expect_err("queued request task is aborted")
            .is_cancelled());
        assert_eq!(
            service.query_terminal_for_test(&queued_handle),
            Some(crate::query_registry::QueryTerminalOutcome::Reason(
                grax_wire::WireTerminalReason::Disconnect
            ))
        );
        assert_eq!(
            service.read_queue_depth(),
            0,
            "the disconnected queued read acquires no permit"
        );

        hold.open();
        assert_eq!(
            held_task
                .await
                .expect("held task joins")
                .expect("held route")
                .status(),
            StatusCode::OK
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn http_encoding_failure_records_error_not_disconnect() {
        let db = TemporaryDatabase::create("encoding-error-terminal");
        let (arrived_tx, arrived_rx) = std::sync::mpsc::channel();
        let hold = Arc::new(CapLatch::new(arrived_tx));
        let mut read_hook = TestHook::default();
        read_hook.latch = Some(Arc::clone(&hold));
        let service = ExecutionService::start_with_test_hooks(
            db.clone(),
            ServerConfig::default(),
            read_hook,
            WriterHook::default(),
        )
        .expect("start service");
        let _open_hold = OpenLatchOnDrop(Arc::clone(&hold));
        let app = router(Arc::clone(&service), MIN_RESPONSE_BYTES);
        let wire_handle = WireQueryHandle::from_bytes([226; 16]);
        let handle = QueryHandle::from_wire(wire_handle.clone());
        let request = WireRequest {
            query_handle: wire_handle,
            requested_deadline: None,
            statement: format!("RETURN 1 AS {}", "x".repeat(MIN_RESPONSE_BYTES)),
            params: BTreeMap::new(),
            mode: WireExecutionMode::Read,
            framing: WireFramingPreference::Json,
            format_version: WIRE_VERSION,
        };
        let query = tokio::spawn(app.oneshot(json_post(
            "/query",
            to_json(&request).expect("encode oversized-header read"),
        )));
        tokio::task::spawn_blocking(move || {
            arrived_rx
                .recv_timeout(Duration::from_secs(10))
                .expect("producer parks after publishing columns");
        })
        .await
        .expect("arrival waiter");
        let response = query
            .await
            .expect("query task")
            .expect("encoding failure response");
        assert_eq!(
            response.status(),
            http_status_for(ErrorCode::ResponseBufferOverflow)
        );
        assert_eq!(
            service.query_terminal_for_test(&handle),
            Some(crate::query_registry::QueryTerminalOutcome::Error(
                ErrorCode::ResponseBufferOverflow
            ))
        );
        drop(response);
        hold.open();

        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if service.active_reads() == 0
                    && service.query_state_for_test(&handle)
                        == crate::query_registry::QueryEntryState::Retained
                {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("encoding-failure request releases its read claim");
    }

    /// S4 (U-42): a buffered JSON read whose prefix and row fit `max_response_bytes` but whose
    /// suffix (`],"stats":{..}}}`, written only by `BufferedRowsWriter::finish`) does not. The client
    /// gets the flat 500 `ResponseBufferOverflow` with zero rows, and the read and its registry entry
    /// are reclaimed.
    ///
    /// H3 (owner decision HC4) flipped the registry winner from `Clean` to
    /// `Error(ResponseBufferOverflow)`: the buffered consumer, not the producer, claims the terminal
    /// after `finish()`, so the winner agrees with the client. At exact fit it claims `Clean`.
    #[tokio::test(flavor = "current_thread")]
    async fn restore_http_rows_suffix_overflow() {
        const SUFFIX: &str = r#"],"stats":{"rows_returned":1}}}"#;
        let db = TemporaryDatabase::create("rows-suffix-overflow");
        let service =
            ExecutionService::start(db.clone(), ServerConfig::default()).expect("start service");
        let request = |seed: u8| {
            let mut params = BTreeMap::new();
            params.insert("p".to_owned(), grax_wire::WireCell::Str("x".repeat(200)));
            let request = WireRequest {
                query_handle: WireQueryHandle::from_bytes([seed; 16]),
                requested_deadline: None,
                statement: "RETURN $p AS value".to_owned(),
                params,
                mode: WireExecutionMode::Read,
                framing: WireFramingPreference::Json,
                format_version: WIRE_VERSION,
            };
            json_post("/query", to_json(&request).expect("encode read"))
        };

        let calibration = router(Arc::clone(&service), 1_000_000)
            .oneshot(request(231))
            .await
            .expect("calibration response");
        assert_eq!(calibration.status(), StatusCode::OK);
        let calibration = response_bytes(calibration).await;
        let text = std::str::from_utf8(&calibration).expect("UTF-8 body");
        assert!(text.ends_with(SUFFIX), "{text}");
        match grax_wire::decode_response(&calibration)
            .expect("rows response")
            .body
        {
            WireResponseBody::Rows { rows, .. } => assert_eq!(rows.len(), 1),
            other => panic!("expected rows, got {other:?}"),
        }
        let full = calibration.len();
        let prefix_and_row = full - SUFFIX.len();
        assert!(prefix_and_row >= MIN_RESPONSE_BYTES);

        let exact = router(Arc::clone(&service), full)
            .oneshot(request(232))
            .await
            .expect("exact-fit response");
        assert_eq!(exact.status(), StatusCode::OK);
        let exact = response_bytes(exact).await;
        assert_eq!(exact.len(), full);
        match grax_wire::decode_response(&exact)
            .expect("exact-fit rows response")
            .body
        {
            WireResponseBody::Rows { rows, .. } => assert_eq!(rows.len(), 1),
            other => panic!("expected rows, got {other:?}"),
        }
        assert_eq!(
            service.query_terminal_for_test(&QueryHandle::from_wire(WireQueryHandle::from_bytes(
                [232; 16]
            ))),
            Some(QueryTerminalOutcome::Clean),
            "exact fit records Clean"
        );

        for (seed, cap) in [(233, full - 1), (234, prefix_and_row)] {
            let handle = QueryHandle::from_wire(WireQueryHandle::from_bytes([seed; 16]));
            let response = router(Arc::clone(&service), cap)
                .oneshot(request(seed))
                .await
                .expect("overflow response");
            assert_eq!(
                response.status(),
                http_status_for(ErrorCode::ResponseBufferOverflow),
                "cap {cap}"
            );
            let body = response_bytes(response).await;
            assert!(
                grax_wire::decode_response(&body).is_err(),
                "no rows envelope is delivered"
            );
            let error: WireErrorResponse =
                from_json(std::str::from_utf8(&body).expect("UTF-8 error")).expect("flat error");
            assert_eq!(error.code, WireErrorCode::ResponseBufferOverflow);
            assert_eq!(
                error.message,
                ErrorCode::ResponseBufferOverflow.public_message()
            );
            assert_eq!(
                service.query_terminal_for_test(&handle),
                Some(QueryTerminalOutcome::Error(
                    ErrorCode::ResponseBufferOverflow
                )),
                "cap {cap}"
            );

            tokio::time::timeout(Duration::from_secs(10), async {
                loop {
                    if service.active_reads() == 0
                        && service.read_queue_depth() == 0
                        && service.query_state_for_test(&handle)
                            == crate::query_registry::QueryEntryState::Retained
                        && service.query_registry_counts_for_test().0 == 0
                    {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("suffix-overflow read releases its claim and retires its entry");
        }
    }

    /// H3 (HC4, `H_BUFFERED_AUTHORITY_TEST`): the buffered JSON consumer's final claim at the
    /// finalization boundary. The HTTP phases poll the handler by hand and use the producer's hold
    /// hooks and `completed` signal, so the window between producer `Done` and consumer
    /// finalization is entered deterministically. The handle-level phases hold a registration
    /// share, so a `Retained` entry proves an explicit retirement rather than the last-share drop.
    #[tokio::test(flavor = "current_thread")]
    async fn buffered_json_final_claim_arbitrates_competing_claims_and_dropped_consumers() {
        use crate::query_registry::{QueryEntryState, QueryRegistration, QueryTerminalClaimResult};
        use std::future::Future;
        use std::task::Poll;

        // Fields drop in declaration order: the service before the database it holds open.
        struct Phase {
            service: Arc<ExecutionService>,
            hold: Arc<CapLatch>,
            _open_hold: OpenLatchOnDrop,
            arrived: std::sync::mpsc::Receiver<()>,
            completed: std::sync::mpsc::Receiver<()>,
            _db: TemporaryDatabase,
        }

        #[derive(Clone, Copy, PartialEq)]
        enum Hold {
            None,
            PreColumns,
            PreTerminal,
        }

        fn phase(tag: &str, park: Hold) -> Phase {
            let db = TemporaryDatabase::create(&format!("buffered-authority-{tag}"));
            let (arrived_tx, arrived) = std::sync::mpsc::channel();
            let (completed_tx, completed) = std::sync::mpsc::channel();
            let hold = Arc::new(CapLatch::new(arrived_tx));
            let mut read_hook = TestHook::default();
            match park {
                Hold::None => {}
                Hold::PreColumns => read_hook.pre_columns_hold = Some(Arc::clone(&hold)),
                Hold::PreTerminal => read_hook.pre_terminal_hold = Some(Arc::clone(&hold)),
            }
            read_hook.completed = Some(completed_tx);
            let service = ExecutionService::start_with_test_hooks(
                db.clone(),
                ServerConfig::default(),
                read_hook,
                WriterHook::default(),
            )
            .expect("start service");
            Phase {
                _db: db,
                service,
                _open_hold: OpenLatchOnDrop(Arc::clone(&hold)),
                hold,
                arrived,
                completed,
            }
        }

        async fn is_pending_after_one_poll<F: Future>(future: &mut Pin<Box<F>>) -> bool {
            std::future::poll_fn(|cx| Poll::Ready(future.as_mut().poll(cx).is_pending())).await
        }

        fn read_request(seed: u8, deadline_ms: Option<u64>) -> Request {
            let request = WireRequest {
                query_handle: WireQueryHandle::from_bytes([seed; 16]),
                requested_deadline: deadline_ms
                    .map(|timeout_ms| WireRequestedDeadline { timeout_ms }),
                statement: "RETURN 1 AS n".to_owned(),
                params: BTreeMap::new(),
                mode: WireExecutionMode::Read,
                framing: WireFramingPreference::Json,
                format_version: WIRE_VERSION,
            };
            json_post("/query", to_json(&request).expect("encode read"))
        }

        /// Start the handler, park it on the first event, then let the producer publish `Done`
        /// and finish while the handler is not polled. The registry has no winner yet.
        async fn park_after_done(
            phase: &Phase,
            seed: u8,
        ) -> Pin<Box<impl Future<Output = Result<Response, std::convert::Infallible>>>> {
            let mut query = Box::pin(
                router(Arc::clone(&phase.service), 1_000_000).oneshot(read_request(seed, None)),
            );
            assert!(
                is_pending_after_one_poll(&mut query).await,
                "the handler parks on the held first event"
            );
            phase
                .arrived
                .recv_timeout(Duration::from_secs(10))
                .expect("producer parks before columns");
            phase.hold.open();
            phase
                .completed
                .recv_timeout(Duration::from_secs(10))
                .expect("producer publishes Done and finishes");
            let handle = QueryHandle::from_wire(WireQueryHandle::from_bytes([seed; 16]));
            assert_eq!(
                phase.service.query_terminal_for_test(&handle),
                None,
                "a buffered Done is published without a producer claim"
            );
            assert_eq!(
                phase.service.query_state_for_test(&handle),
                QueryEntryState::Active,
                "the entry stays controllable until the consumer claims"
            );
            query
        }

        async fn assert_reclaimed(service: &ExecutionService, handle: &QueryHandle) {
            tokio::time::timeout(Duration::from_secs(10), async {
                loop {
                    if service.active_reads() == 0
                        && service.read_queue_depth() == 0
                        && service.query_state_for_test(handle) == QueryEntryState::Retained
                        && service.query_registry_counts_for_test().0 == 0
                    {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("the read and its registry entry are reclaimed");
        }

        // A: a cause that wins after producer `Done` but before the consumer's claim is projected,
        // and a later claim loses to it.
        {
            let phase = phase("cause", Hold::PreColumns);
            let handle = QueryHandle::from_wire(WireQueryHandle::from_bytes([243; 16]));
            let query = park_after_done(&phase, 243).await;
            assert_eq!(
                phase
                    .service
                    .administratively_terminate_query_for_test(&handle)
                    .expect("live administrative target"),
                Some(QueryTerminalClaimResult::Won)
            );
            let response = query.await.expect("cause route");
            assert_eq!(response.status(), http_status_for(ErrorCode::Cancelled));
            let envelope: WireTerminalEnvelope =
                from_json(std::str::from_utf8(&response_bytes(response).await).expect("UTF-8"))
                    .expect("terminal envelope");
            assert!(matches!(
                envelope.body,
                WireTerminalBody::Reason {
                    reason: WireTerminalReason::AdministrativeTermination,
                    stats: WireTerminalStats { rows_returned: 0 },
                }
            ));
            let winner =
                QueryTerminalOutcome::Reason(WireTerminalReason::AdministrativeTermination);
            assert_eq!(phase.service.query_terminal_for_test(&handle), Some(winner));
            assert_reclaimed(&phase.service, &handle).await;
            assert_eq!(
                phase.service.claim_query_cause_for_test(
                    &handle,
                    QueryTerminalOutcome::Reason(WireTerminalReason::Cancelled)
                ),
                Some(QueryTerminalClaimResult::Lost(winner))
            );
        }

        // B: the consumer is parked on the terminal with its deadline timer armed; the deadline
        // passes and the producer then publishes `Done`, so both are ready when the consumer next
        // runs. The biased deadline wait wins (504), where the producer-claimed `Clean` used to make
        // it lose (200).
        {
            let phase = phase("deadline", Hold::PreTerminal);
            let handle = QueryHandle::from_wire(WireQueryHandle::from_bytes([244; 16]));
            let mut query = Box::pin(
                router(Arc::clone(&phase.service), 1_000_000).oneshot(read_request(244, Some(300))),
            );
            assert!(
                is_pending_after_one_poll(&mut query).await,
                "the handler waits for the first event"
            );
            phase
                .arrived
                .recv_timeout(Duration::from_secs(10))
                .expect("producer parks with Done computed, rows sent and the channel closed");
            assert!(
                is_pending_after_one_poll(&mut query).await,
                "the handler writes the row and parks on the terminal"
            );
            std::thread::sleep(Duration::from_millis(400));
            phase.hold.open();
            phase
                .completed
                .recv_timeout(Duration::from_secs(10))
                .expect("producer publishes Done and finishes");
            assert_eq!(phase.service.query_terminal_for_test(&handle), None);
            // Turn the runtime's timer driver without polling the handler, so its expired deadline
            // timer is fired when the handler is next polled alongside the ready `Done`.
            tokio::time::sleep(Duration::from_millis(1)).await;
            let response = query.await.expect("deadline route");
            assert_eq!(
                response.status(),
                http_status_for(ErrorCode::DeadlineExceeded)
            );
            let envelope: WireTerminalEnvelope =
                from_json(std::str::from_utf8(&response_bytes(response).await).expect("UTF-8"))
                    .expect("terminal envelope");
            assert!(matches!(
                envelope.body,
                WireTerminalBody::Reason {
                    reason: WireTerminalReason::Deadline,
                    ..
                }
            ));
            assert_eq!(
                phase.service.query_terminal_for_test(&handle),
                Some(QueryTerminalOutcome::Reason(WireTerminalReason::Deadline))
            );
            assert_reclaimed(&phase.service, &handle).await;
        }

        // C: the consumer drops before any handle exists, with `Done` already published.
        {
            let phase = phase("drop-first-event", Hold::PreColumns);
            let handle = QueryHandle::from_wire(WireQueryHandle::from_bytes([245; 16]));
            let query = park_after_done(&phase, 245).await;
            drop(query);
            assert_eq!(
                phase.service.query_terminal_for_test(&handle),
                Some(QueryTerminalOutcome::disconnect())
            );
            assert_reclaimed(&phase.service, &handle).await;
        }

        async fn start_read(
            service: &Arc<ExecutionService>,
            seed: u8,
        ) -> (QueryHandle, QueryRegistration, crate::ServerReadHandle) {
            let service = Arc::clone(service);
            {
                let handle = QueryHandle::from_wire(WireQueryHandle::from_bytes([seed; 16]));
                let cancellation = CancellationToken::new();
                let registration = service
                    .register_query(handle.clone(), cancellation.clone())
                    .expect("register");
                let control = ExecutionControl::registered(
                    cancellation,
                    service.normalize_query_deadline(None).expect("deadline"),
                    registration.clone(),
                )
                .with_buffered_consumer_terminal();
                let mut lane = None;
                let outcome = service
                    .execute_query_controlled(
                        QueryMode::Read,
                        "RETURN 1 AS n".to_owned(),
                        std::collections::HashMap::new(),
                        None,
                        &mut lane,
                        control,
                    )
                    .await;
                let Ok(ResolvedQueryOutcome::Read(read)) = outcome else {
                    panic!("expected a live read handle");
                };
                (handle, registration, read)
            }
        }

        // F: the consumer drops while the producer is parked with `Done` computed and its permit
        // released, so the later `Done` send fails and the producer itself settles and retires.
        {
            let phase = phase("failed-send", Hold::PreTerminal);
            let (handle, _registration, read) = start_read(&phase.service, 249).await;
            phase
                .arrived
                .recv_timeout(Duration::from_secs(10))
                .expect("producer parks before publishing Done");
            assert_eq!(phase.service.active_reads(), 0, "the permit is released");
            drop(read);
            assert_eq!(
                phase.service.query_terminal_for_test(&handle),
                Some(QueryTerminalOutcome::disconnect())
            );
            assert_eq!(
                phase.service.query_state_for_test(&handle),
                QueryEntryState::Active,
                "the dropped handle found no Done, so retirement is the producer's"
            );
            phase.hold.open();
            phase
                .completed
                .recv_timeout(Duration::from_secs(10))
                .expect("producer finishes after the failed send");
            assert_eq!(
                phase.service.query_terminal_for_test(&handle),
                Some(QueryTerminalOutcome::disconnect())
            );
            assert_eq!(
                phase.service.query_state_for_test(&handle),
                QueryEntryState::Retained
            );
        }

        // D and E: handle-level settlement by the consumer.
        let phase = phase("handle", Hold::None);

        // D1: dropped with `Done` still pending in the handle's terminal receiver.
        let (handle, _registration, read) = start_read(&phase.service, 246).await;
        phase
            .completed
            .recv_timeout(Duration::from_secs(10))
            .expect("producer finishes");
        assert_eq!(phase.service.query_terminal_for_test(&handle), None);
        drop(read);
        assert_eq!(
            phase.service.query_terminal_for_test(&handle),
            Some(QueryTerminalOutcome::disconnect())
        );
        assert_eq!(
            phase.service.query_state_for_test(&handle),
            QueryEntryState::Retained
        );

        // D2: dropped after observing `Done` but before the final claim.
        let (handle, _registration, mut read) = start_read(&phase.service, 247).await;
        while read.next_resolved_batch().await.expect("drain").is_some() {}
        assert_eq!(phase.service.query_terminal_for_test(&handle), None);
        assert_eq!(
            phase.service.query_state_for_test(&handle),
            QueryEntryState::Active
        );
        drop(read);
        assert_eq!(
            phase.service.query_terminal_for_test(&handle),
            Some(QueryTerminalOutcome::disconnect())
        );
        assert_eq!(
            phase.service.query_state_for_test(&handle),
            QueryEntryState::Retained
        );

        // E: the consumer's claim wins and retires; a later cause loses to it.
        let (handle, _registration, mut read) = start_read(&phase.service, 248).await;
        while read.next_resolved_batch().await.expect("drain").is_some() {}
        assert_eq!(
            read.finalize_buffered(QueryTerminalOutcome::Clean),
            Some(QueryTerminalOutcome::Clean)
        );
        assert_eq!(
            phase.service.query_state_for_test(&handle),
            QueryEntryState::Retained
        );
        drop(read);
        assert_eq!(
            phase.service.claim_query_cause_for_test(
                &handle,
                QueryTerminalOutcome::Reason(WireTerminalReason::Cancelled)
            ),
            Some(QueryTerminalClaimResult::Lost(QueryTerminalOutcome::Clean))
        );
        assert_reclaimed(&phase.service, &handle).await;
    }

    #[tokio::test(flavor = "current_thread")]
    async fn administrative_termination_is_internal_and_uses_cancelled_execution_error() {
        let db = TemporaryDatabase::create("administrative-termination");
        let (arrived_tx, arrived_rx) = std::sync::mpsc::channel();
        let hold = Arc::new(CapLatch::new(arrived_tx));
        let mut read_hook = TestHook::default();
        read_hook.pre_columns_hold = Some(Arc::clone(&hold));
        let service = ExecutionService::start_with_test_hooks(
            db.clone(),
            ServerConfig::default(),
            read_hook,
            WriterHook::default(),
        )
        .expect("start service");
        let _open_hold = OpenLatchOnDrop(Arc::clone(&hold));
        let app = router(Arc::clone(&service), 1_000_000);
        let wire_handle = WireQueryHandle::from_bytes([223; 16]);
        let handle = QueryHandle::from_wire(wire_handle.clone());
        let request = WireRequest {
            query_handle: wire_handle,
            requested_deadline: None,
            statement: "RETURN 1 AS n".to_owned(),
            params: BTreeMap::new(),
            mode: WireExecutionMode::Read,
            framing: WireFramingPreference::Json,
            format_version: WIRE_VERSION,
        };
        let query = tokio::spawn(app.oneshot(json_post(
            "/query",
            to_json(&request).expect("encode administrative target"),
        )));
        tokio::task::spawn_blocking(move || {
            arrived_rx
                .recv_timeout(Duration::from_secs(10))
                .expect("read parks before columns");
        })
        .await
        .expect("arrival waiter");

        assert_eq!(
            service
                .administratively_terminate_query_for_test(&handle)
                .expect("live administrative target"),
            Some(crate::query_registry::QueryTerminalClaimResult::Won)
        );
        hold.open();
        let response = query
            .await
            .expect("query task")
            .expect("administratively terminated route");
        assert_eq!(
            response.status(),
            http_status_for(ErrorCode::Cancelled),
            "administrative termination reuses the existing Cancelled execution error"
        );
        assert_eq!(
            service.query_terminal_for_test(&handle),
            Some(crate::query_registry::QueryTerminalOutcome::Reason(
                grax_wire::WireTerminalReason::AdministrativeTermination
            ))
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn administrative_termination_cancels_spawned_read_dispatch() {
        let db = TemporaryDatabase::create("administrative-dispatch");
        let (arrived_tx, arrived_rx) = std::sync::mpsc::channel();
        let hold = Arc::new(CapLatch::new(arrived_tx));
        let mut read_hook = TestHook::default();
        read_hook.dispatch_drive_hold = Some(Arc::clone(&hold));
        let service = ExecutionService::start_with_test_hooks(
            db.clone(),
            ServerConfig::default(),
            read_hook,
            WriterHook::default(),
        )
        .expect("start service");
        let _open_hold = OpenLatchOnDrop(Arc::clone(&hold));
        let app = router(Arc::clone(&service), 1_000_000);
        let wire_handle = WireQueryHandle::from_bytes([227; 16]);
        let handle = QueryHandle::from_wire(wire_handle.clone());
        let request = WireRequest {
            query_handle: wire_handle,
            requested_deadline: None,
            statement: "EXPLAIN RETURN 1 AS n".to_owned(),
            params: BTreeMap::new(),
            mode: WireExecutionMode::Auto,
            framing: WireFramingPreference::Json,
            format_version: WIRE_VERSION,
        };
        let query = tokio::spawn(app.oneshot(json_post(
            "/query",
            to_json(&request).expect("encode dispatch target"),
        )));
        tokio::task::spawn_blocking(move || {
            arrived_rx
                .recv_timeout(Duration::from_secs(10))
                .expect("dispatch task parks after spawn");
        })
        .await
        .expect("arrival waiter");

        let shutdown_service = Arc::clone(&service);
        let shutdown = tokio::task::spawn_blocking(move || shutdown_service.shutdown());
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if service.shutdown_coordinator().barriers().len() >= 3 {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("lifecycle cancellation completes before administrative termination");
        assert_eq!(
            service
                .administratively_terminate_query_for_test(&handle)
                .expect("live administrative target"),
            Some(crate::query_registry::QueryTerminalClaimResult::Won)
        );
        let response = tokio::time::timeout(Duration::from_secs(10), query)
            .await
            .expect("administrative cause notification wakes the dispatch waiter")
            .expect("query task")
            .expect("administratively terminated route");
        assert_eq!(response.status(), http_status_for(ErrorCode::Cancelled));
        assert_eq!(
            service.query_terminal_for_test(&handle),
            Some(crate::query_registry::QueryTerminalOutcome::Reason(
                grax_wire::WireTerminalReason::AdministrativeTermination
            ))
        );
        hold.open();
        assert_eq!(
            shutdown.await.expect("shutdown task"),
            crate::lifecycle::ShutdownResult::Stopped
        );
    }

    // ---- S3a-c Stories 15-16 (Pass 10): buffered/NDJSON terminal projection ----------------------

    /// Story 15: an ADMITTED query's failure projects the winning terminal through the existing
    /// `WireTerminalEnvelope` — carrying the request's own handle and, for the first time in
    /// production, its effective-deadline metadata — in BOTH framings. Administrative termination is
    /// the case under proof here because it is the one cause whose distinct reason must survive
    /// projection while still reusing `Cancelled`'s external code (F16-4): a projection keyed off the
    /// error code alone would collapse it into the same shape as an ordinary owner cancel.
    #[tokio::test(flavor = "current_thread")]
    async fn an_admitted_failure_projects_the_winning_reason_with_handle_and_deadline_metadata() {
        for (seed, framing, tag) in [
            (230, WireFramingPreference::Json, "json"),
            (231, WireFramingPreference::Ndjson, "ndjson"),
        ] {
            let db = TemporaryDatabase::create(&format!("p10-admitted-envelope-{tag}"));
            let (arrived_tx, arrived_rx) = std::sync::mpsc::channel();
            let hold = Arc::new(CapLatch::new(arrived_tx));
            let mut read_hook = TestHook::default();
            read_hook.pre_columns_hold = Some(Arc::clone(&hold));
            let service = ExecutionService::start_with_test_hooks(
                db.clone(),
                ServerConfig::default(),
                read_hook,
                WriterHook::default(),
            )
            .expect("start service");
            let _open_hold = OpenLatchOnDrop(Arc::clone(&hold));
            let app = router(Arc::clone(&service), 1_000_000);
            let wire_handle = WireQueryHandle::from_bytes([seed; 16]);
            let handle = QueryHandle::from_wire(wire_handle.clone());
            let request = WireRequest {
                query_handle: wire_handle.clone(),
                // An explicitly requested, unclamped bound so the projected metadata is a value only
                // a real policy read could produce — never a default or a zero.
                requested_deadline: Some(WireRequestedDeadline { timeout_ms: 20_000 }),
                statement: "RETURN 1 AS n".to_owned(),
                params: BTreeMap::new(),
                mode: WireExecutionMode::Read,
                framing,
                format_version: WIRE_VERSION,
            };
            let query = tokio::spawn(app.oneshot(json_post(
                "/query",
                to_json(&request).expect("encode admitted target"),
            )));
            tokio::task::spawn_blocking(move || {
                arrived_rx
                    .recv_timeout(Duration::from_secs(10))
                    .expect("the read parks before publishing columns")
            })
            .await
            .expect("arrival waiter");

            assert_eq!(
                service
                    .administratively_terminate_query_for_test(&handle)
                    .expect("live administrative target"),
                Some(crate::query_registry::QueryTerminalClaimResult::Won),
                "{tag}"
            );
            hold.open();
            let response = query.await.expect("query task").expect("route");
            assert_eq!(
                response.status(),
                http_status_for(ErrorCode::Cancelled),
                "{tag}: administrative termination reuses Cancelled's external code"
            );
            let envelope = decode_terminal_body(response, framing).await;
            assert_eq!(
                envelope.body,
                WireTerminalBody::Reason {
                    reason: grax_wire::WireTerminalReason::AdministrativeTermination,
                    stats: WireTerminalStats { rows_returned: 0 },
                },
                "{tag}: the DISTINCT reason survives projection despite the shared Cancelled code"
            );
            assert_eq!(
                envelope.handle,
                Some(wire_handle),
                "{tag}: the envelope carries the request's own handle"
            );
            assert_eq!(
                envelope.effective_deadline,
                Some(grax_wire::WireEffectiveDeadline {
                    timeout_ms: 20_000,
                    clamped: false,
                }),
                "{tag}: the admission-snapshotted effective policy reaches the response"
            );
        }
    }

    /// Story 15's boundary: a PRE-admission failure keeps the flat `WireErrorResponse` unchanged.
    /// This is the half that cannot be inferred from an error code — `Busy`, `Cancelled`, and
    /// friends all occur on both sides of admission — so it is pinned explicitly against the
    /// admitted projection above.
    #[tokio::test(flavor = "current_thread")]
    async fn a_pre_admission_failure_keeps_the_flat_error_response() {
        let db = TemporaryDatabase::create("p10-pre-admission-error");
        let service = ExecutionService::start_with_test_hooks(
            db.clone(),
            ServerConfig::default(),
            TestHook::default(),
            WriterHook::default(),
        )
        .expect("start service");
        let app = router(Arc::clone(&service), 1_000_000);

        // A parse failure is rejected inside `execute_query_controlled` BEFORE registration/handoff,
        // so `mark_admitted` never runs.
        let request = WireRequest {
            query_handle: WireQueryHandle::from_bytes([232; 16]),
            requested_deadline: None,
            statement: "THIS IS NOT VALID @".to_owned(),
            params: BTreeMap::new(),
            mode: WireExecutionMode::Read,
            framing: WireFramingPreference::Json,
            format_version: WIRE_VERSION,
        };
        let response = app
            .clone()
            .oneshot(json_post(
                "/query",
                to_json(&request).expect("encode parse failure"),
            ))
            .await
            .expect("route");
        assert_ne!(response.status(), StatusCode::OK);
        assert_eq!(
            decode_error_response(response).await.code,
            WireErrorCode::SyntaxError,
            "a pre-admission parse failure keeps the flat WireErrorResponse shape"
        );

        // The same holds after shutdown closes admission — a failure whose code (`Busy`) is
        // otherwise indistinguishable from post-admission queue exhaustion.
        assert_eq!(service.shutdown(), ShutdownResult::Stopped);
        let closed = WireRequest {
            query_handle: WireQueryHandle::from_bytes([233; 16]),
            requested_deadline: None,
            statement: "RETURN 1 AS n".to_owned(),
            params: BTreeMap::new(),
            mode: WireExecutionMode::Read,
            framing: WireFramingPreference::Json,
            format_version: WIRE_VERSION,
        };
        let response = app
            .oneshot(json_post(
                "/query",
                to_json(&closed).expect("encode admission-closed request"),
            ))
            .await
            .expect("route");
        assert_ne!(response.status(), StatusCode::OK);
        assert_eq!(
            decode_error_response(response).await.code,
            WireErrorCode::Busy,
            "an admission-closed rejection also keeps the flat WireErrorResponse shape"
        );
    }

    /// Story 16: a deadline that fires MID-STREAM — after the `200` and its primed header/row have
    /// already been committed to the wire — appends exactly ONE bounded `Reason` record and then
    /// ends the body cleanly, instead of the pre-S3a-c bare truncation that left a consumer unable
    /// to tell a completed stream from a severed one.
    #[tokio::test(flavor = "current_thread")]
    async fn an_ndjson_mid_stream_deadline_appends_one_bounded_reason_record() {
        let db = TemporaryDatabase::create("p10-ndjson-mid-stream-deadline");
        db.session()
            .run(
                "CREATE (:MidStream {name: 'a'})",
                std::collections::HashMap::new(),
            )
            .expect("seed row a");
        // The producer is parked in the gap AFTER its rows are published and its row channel closed
        // but BEFORE it publishes a terminal — the only state in which a deadline is the GENUINE
        // winner rather than a loser to an already-claimed `Clean` (AC10's single-winner rule).
        let (arrived_tx, arrived_rx) = std::sync::mpsc::channel();
        let hold = Arc::new(CapLatch::new(arrived_tx));
        let mut read_hook = TestHook::default();
        read_hook.pre_terminal_hold = Some(Arc::clone(&hold));
        let service = ExecutionService::start_with_test_hooks(
            db.clone(),
            ServerConfig::default(),
            read_hook,
            WriterHook::default(),
        )
        .expect("start service");
        let _open_hold = OpenLatchOnDrop(Arc::clone(&hold));
        let app = router(Arc::clone(&service), 1_000_000);
        let wire_handle = WireQueryHandle::from_bytes([234; 16]);
        let handle = QueryHandle::from_wire(wire_handle.clone());
        let request = WireRequest {
            query_handle: wire_handle,
            requested_deadline: Some(WireRequestedDeadline { timeout_ms: 100 }),
            statement: "MATCH (n:MidStream) RETURN n.name AS name".to_owned(),
            params: BTreeMap::new(),
            mode: WireExecutionMode::Read,
            framing: WireFramingPreference::Ndjson,
            format_version: WIRE_VERSION,
        };
        let response = app
            .oneshot(json_post(
                "/query",
                to_json(&request).expect("encode mid-stream deadline request"),
            ))
            .await
            .expect("route returns a primed body");
        assert_eq!(
            response.status(),
            StatusCode::OK,
            "the status was already committed when priming succeeded"
        );
        tokio::task::spawn_blocking(move || {
            arrived_rx
                .recv_timeout(Duration::from_secs(10))
                .expect("the producer parks before publishing its terminal")
        })
        .await
        .expect("arrival waiter");

        // Pull the primed header+row frame, then let the deadline elapse before polling again, so
        // the timer branch — not the producer — decides this stream's terminal.
        let mut body = response.into_body();
        let primed = std::future::poll_fn(|cx| Pin::new(&mut body).poll_frame(cx))
            .await
            .expect("a primed frame")
            .expect("the primed frame is data");
        assert!(
            primed.into_data().is_ok(),
            "priming delivers real header/row data"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;

        let terminal = std::future::poll_fn(|cx| Pin::new(&mut body).poll_frame(cx))
            .await
            .expect("a terminal frame")
            .expect("the deadline terminal is a DATA frame, never a transport error");
        let line = String::from_utf8(
            terminal
                .into_data()
                .expect("the terminal frame carries data")
                .to_vec(),
        )
        .expect("UTF-8 terminal record");
        match from_json::<WireNdjsonRecord>(line.trim_end()).expect("decode terminal record") {
            WireNdjsonRecord::Terminal(envelope) => assert!(
                matches!(
                    envelope.body,
                    WireTerminalBody::Reason {
                        reason: grax_wire::WireTerminalReason::Deadline,
                        ..
                    }
                ),
                "a mid-stream deadline projects its Reason, got {:?}",
                envelope.body
            ),
            other => panic!("expected a terminal record, got {other:?}"),
        }
        assert!(
            std::future::poll_fn(|cx| Pin::new(&mut body).poll_frame(cx))
                .await
                .is_none(),
            "the bounded terminal record is the LAST record; the body then ends cleanly"
        );
        assert_eq!(
            service.query_terminal_for_test(&handle),
            Some(crate::query_registry::QueryTerminalOutcome::Reason(
                grax_wire::WireTerminalReason::Deadline
            )),
            "the projected reason is the registry's real winner, not a transport guess"
        );
        hold.open();
    }

    /// Story 16's cap clause: a terminal record that cannot be encoded within its byte bound is a
    /// TRANSPORT failure, never a clean terminus — the one case where ending without a record is
    /// the honest outcome, because the alternative would be an unbounded or truncated record.
    #[tokio::test(flavor = "current_thread")]
    async fn an_unencodable_terminal_record_is_a_transport_failure_never_clean() {
        let db = TemporaryDatabase::create("p10-terminal-cap-failure");
        db.session()
            .run(
                "CREATE (:CapRow {name: 'a'})",
                std::collections::HashMap::new(),
            )
            .expect("seed row a");
        db.session()
            .run(
                "CREATE (:CapRow {name: 'b'})",
                std::collections::HashMap::new(),
            )
            .expect("seed row b");
        // A per-record cap chosen with margin on BOTH sides: comfortably above the header
        // (~55 bytes) and row (~37 bytes) records that must still stream, and comfortably below the
        // smallest possible terminal envelope (~140 bytes — its 32-hex handle alone exceeds a row).
        let config = ServerConfig {
            max_batch_bytes: 100,
            ..ServerConfig::default()
        };
        let (arrived_tx, arrived_rx) = std::sync::mpsc::channel();
        let hold = Arc::new(CapLatch::new(arrived_tx));
        let mut read_hook = TestHook::default();
        read_hook.pre_terminal_hold = Some(Arc::clone(&hold));
        let service = ExecutionService::start_with_test_hooks(
            db.clone(),
            config,
            read_hook,
            WriterHook::default(),
        )
        .expect("start service");
        let _open_hold = OpenLatchOnDrop(Arc::clone(&hold));
        let app = router(Arc::clone(&service), 1_000_000);
        let request = WireRequest {
            query_handle: WireQueryHandle::from_bytes([235; 16]),
            requested_deadline: Some(WireRequestedDeadline { timeout_ms: 100 }),
            statement: "MATCH (n:CapRow) RETURN n.name AS name".to_owned(),
            params: BTreeMap::new(),
            mode: WireExecutionMode::Read,
            framing: WireFramingPreference::Ndjson,
            format_version: WIRE_VERSION,
        };
        let response = app
            .oneshot(json_post(
                "/query",
                to_json(&request).expect("encode cap-failure request"),
            ))
            .await
            .expect("route returns a primed body");
        assert_eq!(
            response.status(),
            StatusCode::OK,
            "the header and first row encode within the cap, so priming commits a 200"
        );
        tokio::task::spawn_blocking(move || {
            arrived_rx
                .recv_timeout(Duration::from_secs(10))
                .expect("the producer parks before publishing its terminal")
        })
        .await
        .expect("arrival waiter");

        let mut body = response.into_body();
        let primed = std::future::poll_fn(|cx| Pin::new(&mut body).poll_frame(cx))
            .await
            .expect("a primed frame")
            .expect("the primed frame is data");
        assert!(
            primed.into_data().is_ok(),
            "the under-cap header/row records really do stream"
        );
        // Let the deadline elapse so the timer branch must produce a Reason terminal it cannot fit.
        tokio::time::sleep(Duration::from_millis(200)).await;

        assert!(
            matches!(
                std::future::poll_fn(|cx| Pin::new(&mut body).poll_frame(cx)).await,
                Some(Err(_))
            ),
            "an unencodable terminal record aborts the transfer rather than ending the stream \
             cleanly without one"
        );
        assert!(
            std::future::poll_fn(|cx| Pin::new(&mut body).poll_frame(cx))
                .await
                .is_none(),
            "the aborted body reaches EOF without emitting any further record"
        );
        hold.open();
    }

    /// Story 15/16, the READ call sites' exact response shapes: the buffered-JSON mid-drain branch
    /// and the NDJSON priming branch each project the winner into a real envelope, with statistics
    /// that match what was actually delivered. Buffered JSON is atomic — its partially accumulated
    /// rows are discarded unsent — so it must report `rows_returned: 0` rather than the rows it had
    /// buffered; NDJSON priming has likewise delivered no row record when it fails.
    #[tokio::test(flavor = "current_thread")]
    async fn the_read_call_sites_project_exact_envelopes_with_truthful_statistics() {
        // `json` seeds rows so the buffered writer genuinely accumulates some before failing (the
        // only way `rows_returned: 0` is a meaningful assertion); `ndjson` seeds none so its failure
        // lands in the PRIMING branch, before any header/row could be committed.
        for (seed, framing, rows, tag) in [
            (236, WireFramingPreference::Json, 3, "json-mid-drain"),
            (237, WireFramingPreference::Ndjson, 0, "ndjson-priming"),
        ] {
            let db = TemporaryDatabase::create(&format!("p10-read-call-site-{tag}"));
            for i in 0..rows {
                db.session()
                    .run(
                        &format!("CREATE (:CallSite {{name: 'r{i}'}})"),
                        std::collections::HashMap::new(),
                    )
                    .expect("seed row");
            }
            // Park the producer with its columns and rows published but NO terminal claimed. Waiting
            // for this arrival is what makes the branch under test deterministic: it proves the
            // producer already published columns, so the first-event handshake CANNOT fail and the
            // request is guaranteed past `execute_query_controlled`'s top-level branch. The generous
            // deadline then necessarily fires later, inside the read's own terminal await — i.e. in
            // the buffered mid-drain / NDJSON priming branch this test exists to cover.
            let (arrived_tx, arrived_rx) = std::sync::mpsc::channel();
            let hold = Arc::new(CapLatch::new(arrived_tx));
            let mut read_hook = TestHook::default();
            read_hook.pre_terminal_hold = Some(Arc::clone(&hold));
            let service = ExecutionService::start_with_test_hooks(
                db.clone(),
                ServerConfig::default(),
                read_hook,
                WriterHook::default(),
            )
            .expect("start service");
            let _open_hold = OpenLatchOnDrop(Arc::clone(&hold));
            let app = router(Arc::clone(&service), 1_000_000);
            let wire_handle = WireQueryHandle::from_bytes([seed; 16]);
            let handle = QueryHandle::from_wire(wire_handle.clone());
            let request = WireRequest {
                query_handle: wire_handle.clone(),
                requested_deadline: Some(WireRequestedDeadline { timeout_ms: 2_000 }),
                statement: "MATCH (n:CallSite) RETURN n.name AS name".to_owned(),
                params: BTreeMap::new(),
                mode: WireExecutionMode::Read,
                framing,
                format_version: WIRE_VERSION,
            };
            let query = tokio::spawn(app.oneshot(json_post(
                "/query",
                to_json(&request).expect("encode call-site request"),
            )));
            tokio::task::spawn_blocking(move || {
                arrived_rx
                    .recv_timeout(Duration::from_secs(10))
                    .expect("the producer publishes columns/rows and parks before its terminal")
            })
            .await
            .expect("arrival waiter");

            // The decisive branch proof for BOTH framings. A first-event handshake timeout is the
            // ONLY way this request could still be in `execute_query_controlled`'s top-level branch,
            // and such a timeout necessarily calls `expire_deadline`, which claims
            // `Reason(Deadline)`. Observing NO winner at this point therefore proves the handshake
            // did not time out — so the request is already past the top-level branch, and the 2 s
            // deadline must fire later, inside the read's own terminal await: the buffered mid-drain
            // branch for JSON, the priming branch for NDJSON.
            assert_eq!(
                service.query_terminal_for_test(&handle),
                None,
                "{tag}: no first-event deadline fired, so the failure below lands in the read's own \
                 drain/priming branch rather than the top-level pre-handle branch"
            );

            let response = query
                .await
                .expect("query task")
                .unwrap_or_else(|_| panic!("{tag}: route"));
            assert_eq!(
                response.status(),
                http_status_for(ErrorCode::DeadlineExceeded),
                "{tag}: the winning Deadline drives the status, and the response is NOT a 200 — \
                 both read call sites still own their status because nothing had streamed yet"
            );
            let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
                .await
                .expect("collect body");
            let text = std::str::from_utf8(&bytes).expect("UTF-8 body");
            let envelope: WireTerminalEnvelope = match framing {
                WireFramingPreference::Json => from_json(text).expect("decode terminal envelope"),
                WireFramingPreference::Ndjson => {
                    // The decisive branch proof: the PRIMING branch emits `header + terminal`,
                    // whereas the top-level pre-handle branch would emit the terminal ALONE. Two
                    // records, header first, therefore prove the failure landed in priming.
                    let lines: Vec<&str> = text.lines().collect();
                    assert_eq!(
                        lines.len(),
                        2,
                        "{tag}: priming emits exactly header + terminal, got {text:?}"
                    );
                    assert!(
                        matches!(
                            from_json::<WireNdjsonRecord>(lines[0]).expect("decode first record"),
                            WireNdjsonRecord::Header(_)
                        ),
                        "{tag}: the first record is the header this branch already committed"
                    );
                    match from_json::<WireNdjsonRecord>(lines[1]).expect("decode terminal record") {
                        WireNdjsonRecord::Terminal(envelope) => envelope,
                        other => panic!("{tag}: expected a terminal record, got {other:?}"),
                    }
                }
            };
            assert_eq!(
                envelope.body,
                WireTerminalBody::Reason {
                    reason: grax_wire::WireTerminalReason::Deadline,
                    stats: WireTerminalStats { rows_returned: 0 },
                },
                "{tag}: the winning reason projects with truthful (zero-delivered) statistics — \
                 buffered JSON is atomic, so its accumulated rows were discarded unsent"
            );
            assert_eq!(
                envelope.handle,
                Some(wire_handle),
                "{tag}: the envelope carries the request's own handle"
            );
            assert_eq!(
                envelope.effective_deadline,
                Some(grax_wire::WireEffectiveDeadline {
                    timeout_ms: 2_000,
                    clamped: false,
                }),
                "{tag}: the admission-snapshotted effective policy reaches the response"
            );
            assert_eq!(
                service.query_terminal_for_test(&handle),
                Some(crate::query_registry::QueryTerminalOutcome::Reason(
                    grax_wire::WireTerminalReason::Deadline
                )),
                "{tag}: the projection matches the registry's real winner"
            );
            hold.open();
        }
    }

    /// Story 16's ordering guarantee under a genuinely WINNING late deadline: a body whose first
    /// poll happens only after expiry must still deliver its already-committed primed header/row
    /// data BEFORE the terminal record. A terminal emitted while primed bytes were still pending
    /// would be followed by header/row data on the next poll — the exact "terminal is the LAST
    /// record" violation this ordering exists to prevent.
    #[tokio::test(flavor = "current_thread")]
    async fn a_winning_late_deadline_still_emits_its_terminal_last() {
        let db = TemporaryDatabase::create("p10-late-deadline-ordering");
        db.session()
            .run(
                "CREATE (:LateRow {name: 'a'})",
                std::collections::HashMap::new(),
            )
            .expect("seed row");
        // Parked before the terminal, so the deadline genuinely WINS (unlike
        // `ndjson_deadline_precedes_a_delayed_first_body_poll`, where `Clean` wins the same race).
        let (arrived_tx, arrived_rx) = std::sync::mpsc::channel();
        let hold = Arc::new(CapLatch::new(arrived_tx));
        let mut read_hook = TestHook::default();
        read_hook.pre_terminal_hold = Some(Arc::clone(&hold));
        let service = ExecutionService::start_with_test_hooks(
            db.clone(),
            ServerConfig::default(),
            read_hook,
            WriterHook::default(),
        )
        .expect("start service");
        let _open_hold = OpenLatchOnDrop(Arc::clone(&hold));
        let app = router(Arc::clone(&service), 1_000_000);
        let wire_handle = WireQueryHandle::from_bytes([238; 16]);
        let handle = QueryHandle::from_wire(wire_handle.clone());
        let request = WireRequest {
            query_handle: wire_handle,
            requested_deadline: Some(WireRequestedDeadline { timeout_ms: 100 }),
            statement: "MATCH (n:LateRow) RETURN n.name AS name".to_owned(),
            params: BTreeMap::new(),
            mode: WireExecutionMode::Read,
            framing: WireFramingPreference::Ndjson,
            format_version: WIRE_VERSION,
        };
        let response = app
            .oneshot(json_post(
                "/query",
                to_json(&request).expect("encode late-deadline request"),
            ))
            .await
            .expect("route returns a primed body");
        assert_eq!(response.status(), StatusCode::OK);
        tokio::task::spawn_blocking(move || {
            arrived_rx
                .recv_timeout(Duration::from_secs(10))
                .expect("the producer parks before publishing its terminal")
        })
        .await
        .expect("arrival waiter");

        // Never poll before expiry: the FIRST poll happens with the deadline already elapsed.
        tokio::time::sleep(Duration::from_millis(200)).await;
        let mut body = response.into_body();
        let first = std::future::poll_fn(|cx| Pin::new(&mut body).poll_frame(cx))
            .await
            .expect("a first frame")
            .expect("the first frame is data");
        let first_text = String::from_utf8(
            first
                .into_data()
                .expect("the primed frame carries data")
                .to_vec(),
        )
        .expect("UTF-8 primed chunk");
        assert!(
            first_text.starts_with(r#"{"kind":"header""#),
            "the already-committed primed header/row data is delivered FIRST, not discarded: \
             {first_text:?}"
        );
        assert!(
            !first_text.contains(r#""kind":"terminal""#),
            "the terminal must not appear in the primed chunk: {first_text:?}"
        );

        let terminal = std::future::poll_fn(|cx| Pin::new(&mut body).poll_frame(cx))
            .await
            .expect("a terminal frame")
            .expect("the terminal frame is data");
        let line = String::from_utf8(
            terminal
                .into_data()
                .expect("the terminal frame carries data")
                .to_vec(),
        )
        .expect("UTF-8 terminal record");
        match from_json::<WireNdjsonRecord>(line.trim_end()).expect("decode terminal record") {
            WireNdjsonRecord::Terminal(envelope) => assert!(
                matches!(
                    envelope.body,
                    WireTerminalBody::Reason {
                        reason: grax_wire::WireTerminalReason::Deadline,
                        ..
                    }
                ),
                "the winning late deadline projects its Reason, got {:?}",
                envelope.body
            ),
            other => panic!("expected a terminal record, got {other:?}"),
        }
        assert!(
            std::future::poll_fn(|cx| Pin::new(&mut body).poll_frame(cx))
                .await
                .is_none(),
            "the terminal record really is the LAST record"
        );
        assert_eq!(
            service.query_terminal_for_test(&handle),
            Some(crate::query_registry::QueryTerminalOutcome::Reason(
                grax_wire::WireTerminalReason::Deadline
            ))
        );
        hold.open();
    }

    /// Story 15: a cause that wins AFTER the drive already computed `Terminal::Done` but BEFORE the
    /// producer publishes it. `publish_terminal`'s own `claim(Clean)` correctly LOSES — the registry
    /// keeps the cause as the single truthful winner (AC10) — but the stale `Done` still travels
    /// over the oneshot and surfaces as `Ok(None)`. Every clean-result site must consult the
    /// registry rather than report that stale success, or the response would flatly contradict the
    /// winner the server itself recorded.
    #[tokio::test(flavor = "current_thread")]
    async fn a_cause_winning_before_a_stale_done_overrides_the_clean_result() {
        for (seed, framing, rows, tag) in [
            (240, WireFramingPreference::Json, 2, "json-buffered"),
            (241, WireFramingPreference::Ndjson, 0, "ndjson-priming"),
            (242, WireFramingPreference::Ndjson, 2, "ndjson-streamed"),
        ] {
            let db = TemporaryDatabase::create(&format!("p10-stale-done-{tag}"));
            for i in 0..rows {
                db.session()
                    .run(
                        &format!("CREATE (:StaleDone {{name: 'r{i}'}})"),
                        std::collections::HashMap::new(),
                    )
                    .expect("seed row");
            }
            // `pre_terminal_hold` parks the producer in exactly the gap this race lives in: its
            // `Terminal` is already computed (as `Done`) but not yet published.
            let (arrived_tx, arrived_rx) = std::sync::mpsc::channel();
            let hold = Arc::new(CapLatch::new(arrived_tx));
            let mut read_hook = TestHook::default();
            read_hook.pre_terminal_hold = Some(Arc::clone(&hold));
            let service = ExecutionService::start_with_test_hooks(
                db.clone(),
                ServerConfig::default(),
                read_hook,
                WriterHook::default(),
            )
            .expect("start service");
            let _open_hold = OpenLatchOnDrop(Arc::clone(&hold));
            let app = router(Arc::clone(&service), 1_000_000);
            let wire_handle = WireQueryHandle::from_bytes([seed; 16]);
            let handle = QueryHandle::from_wire(wire_handle.clone());
            let request = WireRequest {
                query_handle: wire_handle.clone(),
                requested_deadline: None,
                statement: "MATCH (n:StaleDone) RETURN n.name AS name".to_owned(),
                params: BTreeMap::new(),
                mode: WireExecutionMode::Read,
                framing,
                format_version: WIRE_VERSION,
            };
            let query = tokio::spawn(app.oneshot(json_post(
                "/query",
                to_json(&request).expect("encode stale-done request"),
            )));
            tokio::task::spawn_blocking(move || {
                arrived_rx
                    .recv_timeout(Duration::from_secs(10))
                    .expect("the producer parks with Done computed but unpublished")
            })
            .await
            .expect("arrival waiter");

            // Win the registry in that gap, then release the stale `Done`.
            assert_eq!(
                service
                    .administratively_terminate_query_for_test(&handle)
                    .expect("live administrative target"),
                Some(crate::query_registry::QueryTerminalClaimResult::Won),
                "{tag}: the cause wins while Done is still unpublished"
            );
            hold.open();
            let response = query.await.expect("query task").expect("route");

            // The streamed NDJSON case already committed its `200` when priming succeeded; the two
            // pre-stream cases still own their status and must report the winner's.
            let expected_status = if tag == "ndjson-streamed" {
                StatusCode::OK
            } else {
                http_status_for(ErrorCode::Cancelled)
            };
            assert_eq!(response.status(), expected_status, "{tag}");

            let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
                .await
                .expect("collect body");
            let text = std::str::from_utf8(&bytes).expect("UTF-8 body");
            let envelope: WireTerminalEnvelope = match framing {
                WireFramingPreference::Json => from_json(text).expect("decode terminal envelope"),
                WireFramingPreference::Ndjson => {
                    let last = text.lines().last().expect("at least one record");
                    match from_json::<WireNdjsonRecord>(last).expect("decode last record") {
                        WireNdjsonRecord::Terminal(envelope) => envelope,
                        other => panic!("{tag}: expected a terminal record, got {other:?}"),
                    }
                }
            };
            assert!(
                matches!(
                    envelope.body,
                    WireTerminalBody::Reason {
                        reason: grax_wire::WireTerminalReason::AdministrativeTermination,
                        ..
                    }
                ),
                "{tag}: the stale Done must NOT be reported as success/Clean — the registry's \
                 winning cause is projected instead, got {:?}",
                envelope.body
            );
            assert_eq!(
                service.query_terminal_for_test(&handle),
                Some(crate::query_registry::QueryTerminalOutcome::Reason(
                    grax_wire::WireTerminalReason::AdministrativeTermination
                )),
                "{tag}: the producer's losing Clean claim never displaced the winner"
            );
        }
    }

    /// Decode an admitted-failure response body as a [`WireTerminalEnvelope`], accepting either
    /// framing's byte shape: buffered JSON is the envelope alone, while NDJSON carries it as the
    /// LAST record (a read that already published its columns legitimately emits the header first).
    async fn decode_terminal_body(
        response: Response,
        framing: WireFramingPreference,
    ) -> WireTerminalEnvelope {
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("collect terminal body");
        let text = std::str::from_utf8(&bytes).expect("UTF-8 terminal body");
        match framing {
            WireFramingPreference::Json => from_json(text).expect("decode terminal envelope"),
            WireFramingPreference::Ndjson => {
                let last = text.lines().last().expect("at least one NDJSON record");
                match from_json::<WireNdjsonRecord>(last).unwrap_or_else(|e| {
                    panic!("decode terminal NDJSON record: {e:?} for body {text:?}")
                }) {
                    WireNdjsonRecord::Terminal(envelope) => envelope,
                    other => panic!("the LAST NDJSON record must be the terminal, got {other:?}"),
                }
            }
        }
    }

    #[test]
    fn last_resort_error_body_is_exact_and_has_no_partial_plan() {
        assert_eq!(
            fallback_error_body(),
            format!(
                r#"{{"format_version":{},"code":"INTERNAL_ERROR","message":"{}"}}"#,
                WIRE_VERSION.0,
                ErrorCode::InternalError.public_message()
            )
        );
        assert!(!fallback_error_body().contains("partial_plan"));
    }
}

#[cfg(test)]
mod readiness_size_tests {
    use grax_wire::{
        to_json, WireConditionObserved, WireReadiness, WireReadinessHold, WireReadinessReason as R,
        WireReadinessResponse, WIRE_VERSION,
    };

    #[test]
    fn the_longest_readiness_document_is_within_its_limit() {
        let hold = |reason| WireReadinessHold {
            reason,
            condition_observed: WireConditionObserved::Unknown,
            remaining_ms: u64::MAX,
        };
        let longest = WireReadinessResponse {
            format_version: WIRE_VERSION,
            readiness: WireReadiness::NotReady,
            reasons: vec![
                R::LifecycleFailed,
                R::Stopped,
                R::Stopping,
                R::Draining,
                R::StorageFailed,
                R::WriteUnavailable,
                R::WriteCheckFailing,
                R::ReadCheckFailing,
                R::StorageUnknown,
                R::Maintenance,
                R::WriterStopped,
                R::SchedulerStopped,
                R::Stalled,
                R::MemoryPressure,
                R::SchedulerFailing,
            ],
            holds: vec![hold(R::Stalled), hold(R::MemoryPressure)],
            generation: u64::MAX,
        };
        let length = to_json(&longest).expect("encode").len();
        assert!(
            length <= super::MAX_READINESS_RESPONSE_ENCODED_BYTES,
            "{length}"
        );
    }
}
