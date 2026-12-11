//! The inward consumer seam: folds an already-decoded wire value into one transport-neutral client
//! result (spec :75-135). A malformed input is always a [`ConsumerError`], never a guessed outcome.

use std::fmt;

use grax_core::ErrorCode;

use crate::cell::check_validated_cell_size;
use crate::plan::{canonical_time_coarse, NON_CANONICAL_TIME_COARSE};
use crate::proto::row_batch::Body as Frame;
use crate::{
    proto, WireCell, WireEffectiveDeadline, WireError, WireErrorCode, WireErrorResponse,
    WireIndexJobState, WireNdjsonRecord, WirePlanDocument, WirePlanNode, WireQueryHandle,
    WireResponse, WireResponseBody, WireTerminalBody, WireTerminalEnvelope, WireTerminalReason,
    WireVersion,
};

/// A well-formed success result, whatever the transport.
#[derive(Clone, Debug, PartialEq)]
pub enum ConsumerOutcome {
    /// A read query's rows.
    Rows {
        columns: Vec<String>,
        rows: Vec<Vec<WireCell>>,
        rows_returned: u64,
    },
    /// A write query's rows: the same shape as `Rows`, on the write lane.
    Write {
        columns: Vec<String>,
        rows: Vec<Vec<WireCell>>,
        rows_returned: u64,
    },
    /// An asynchronous index-DDL registration.
    Ddl {
        job_id: u32,
        index_id: u32,
        generation: u32,
        state: WireIndexJobState,
    },
    /// A completed `EXPLAIN`/`PROFILE` document.
    Plan { plan: WirePlanDocument },
    /// An already-durable mutation whose detailed result was not delivered (ADR-037).
    Committed,
}

/// Why a read stream is not `header, rows*, terminal`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReadStreamViolation {
    MissingHeader,
    DuplicateHeader,
    MissingTerminal,
    TrailingRecords,
}

/// The decoded input is not a well-formed logical response.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ConsumerError {
    /// A `format_version` other than [`WireVersion::CURRENT`].
    UnsupportedVersion,
    /// A structural or value fault found while folding.
    InvalidPayload(WireError),
    /// A read stream that is not `header, rows*, terminal`.
    MalformedReadStream { reason: ReadStreamViolation },
    /// The declared `rows_returned` differs from the rows delivered.
    RowCountMismatch { declared: u64, actual: u64 },
    /// Row `row` (0-based) has `actual` cells against `expected` columns.
    RowWidthMismatch {
        row: usize,
        expected: usize,
        actual: usize,
    },
    /// A plan mixing profiled and unprofiled nodes.
    MixedPlanProfiles,
    /// A failure whose message is not its code's public message.
    NonCanonicalFailureMessage { code: WireErrorCode },
    /// A unary frame inside a read stream, or any frame alongside a unary frame.
    UnexpectedRowBatch,
}

/// Fixed text only: no variant echoes a field value or any input text.
impl fmt::Display for ConsumerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ConsumerError::UnsupportedVersion => f.write_str("unsupported wire format version"),
            ConsumerError::InvalidPayload(e) => write!(f, "invalid consumer payload: {e}"),
            ConsumerError::MalformedReadStream { reason } => f.write_str(match reason {
                ReadStreamViolation::MissingHeader => "malformed read stream: missing header",
                ReadStreamViolation::DuplicateHeader => "malformed read stream: duplicate header",
                ReadStreamViolation::MissingTerminal => "malformed read stream: missing terminal",
                ReadStreamViolation::TrailingRecords => {
                    "malformed read stream: records after the terminal"
                }
            }),
            ConsumerError::RowCountMismatch { .. } => {
                f.write_str("declared row count differs from the rows delivered")
            }
            ConsumerError::RowWidthMismatch { .. } => {
                f.write_str("row width differs from the column count")
            }
            ConsumerError::MixedPlanProfiles => {
                f.write_str("plan mixes profiled and unprofiled nodes")
            }
            ConsumerError::NonCanonicalFailureMessage { .. } => {
                f.write_str("failure message is not the code's public message")
            }
            ConsumerError::UnexpectedRowBatch => f.write_str("unexpected row batch"),
        }
    }
}

impl std::error::Error for ConsumerError {}

/// Folds a buffered JSON success response: the version, then every cell in row order, then row
/// widths and the declared count, then the plan.
pub fn consume_json_response(response: WireResponse) -> Result<ConsumerOutcome, ConsumerError> {
    check_version(response.format_version)?;
    match response.body {
        WireResponseBody::Rows {
            columns,
            rows,
            stats,
        } => {
            check_table(&columns, &rows, stats.rows_returned)?;
            Ok(ConsumerOutcome::Rows {
                columns,
                rows,
                rows_returned: stats.rows_returned,
            })
        }
        WireResponseBody::Write {
            columns,
            rows,
            stats,
        } => {
            check_table(&columns, &rows, stats.rows_returned)?;
            Ok(ConsumerOutcome::Write {
                columns,
                rows,
                rows_returned: stats.rows_returned,
            })
        }
        WireResponseBody::Ddl {
            job_id,
            index_id,
            generation,
            state,
        } => Ok(ConsumerOutcome::Ddl {
            job_id,
            index_id,
            generation,
            state,
        }),
        WireResponseBody::Plan { plan } => {
            check_plan(&plan)?;
            Ok(ConsumerOutcome::Plan { plan })
        }
        WireResponseBody::Committed => Ok(ConsumerOutcome::Committed),
    }
}

/// The server executed and reported a sanitized error: a definitive result, never a transport loss.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConsumerFailure {
    pub code: WireErrorCode,
    /// Always the code's public message; anything else is rejected.
    pub message: String,
    pub partial_plan: Option<WirePlanDocument>,
}

/// A non-error terminal completion of a query.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ConsumerTerminal {
    Clean {
        rows_returned: u64,
    },
    /// An early, non-error completion; rows delivered before it are still meaningful.
    Reason {
        reason: WireTerminalReason,
        rows_returned: u64,
    },
}

/// What a well-formed terminal envelope folds to.
#[derive(Clone, Debug, PartialEq)]
pub enum TerminalFoldOutcome {
    Terminal(ConsumerTerminal),
    Failure(ConsumerFailure),
}

/// Folds a buffered JSON failure: the version, then the partial plan, then the message.
pub fn consume_json_failure(response: WireErrorResponse) -> Result<ConsumerFailure, ConsumerError> {
    check_version(response.format_version)?;
    if let Some(plan) = &response.partial_plan {
        check_plan(plan)?;
    }
    check_message(response.code, &response.message)?;
    Ok(ConsumerFailure {
        code: response.code,
        message: response.message,
        partial_plan: response.partial_plan,
    })
}

/// Folds a protobuf `ErrorDetail`: the version, the code, the partial plan, then the message. The
/// plan conversion rejects a non-canonical `time_coarse` before the plan check sees uniformity.
pub fn consume_proto_failure(
    detail: &proto::ErrorDetail,
) -> Result<ConsumerFailure, ConsumerError> {
    check_version(WireVersion(detail.format_version))?;
    let code = proto::ErrorCode::try_from(detail.code)
        .map_err(|_| WireError::UnknownEnum)
        .and_then(proto::proto_error_code_to_wire)
        .map_err(payload)?;
    let partial_plan = match &detail.partial_plan {
        Some(plan) => {
            let plan = proto::plan_document_to_wire(plan).map_err(payload)?;
            check_plan(&plan)?;
            Some(plan)
        }
        None => None,
    };
    check_message(code, &detail.message)?;
    Ok(ConsumerFailure {
        code,
        message: detail.message.clone(),
        partial_plan,
    })
}

/// The terminal fold both read-stream consumers share: the version, then the body.
pub fn fold_terminal_envelope(
    envelope: WireTerminalEnvelope,
) -> Result<TerminalFoldOutcome, ConsumerError> {
    check_version(envelope.format_version)?;
    Ok(match envelope.body {
        WireTerminalBody::Clean { stats } => {
            TerminalFoldOutcome::Terminal(ConsumerTerminal::Clean {
                rows_returned: stats.rows_returned,
            })
        }
        WireTerminalBody::Reason { reason, stats } => {
            TerminalFoldOutcome::Terminal(ConsumerTerminal::Reason {
                reason,
                rows_returned: stats.rows_returned,
            })
        }
        WireTerminalBody::Error { code, message } => {
            check_message(code, &message)?;
            TerminalFoldOutcome::Failure(ConsumerFailure {
                code,
                message,
                partial_plan: None,
            })
        }
    })
}

/// Exactly `proto_to_terminal_envelope` then [`fold_terminal_envelope`].
pub fn consume_proto_terminal(
    envelope: &proto::TerminalEnvelope,
) -> Result<TerminalFoldOutcome, ConsumerError> {
    fold_terminal_envelope(proto::proto_to_terminal_envelope(envelope).map_err(payload)?)
}

/// How a read stream ended. `handle` and `effective_deadline` come from the terminal envelope on
/// every read-stream arm; a protobuf unary result takes `RowBatch.handle` and no deadline.
#[derive(Clone, Debug, PartialEq)]
pub enum ReadOutcome {
    /// `reason` is `None` for a clean completion and `Some` for an early, non-error one.
    Outcome {
        outcome: ConsumerOutcome,
        reason: Option<WireTerminalReason>,
        handle: Option<WireQueryHandle>,
        effective_deadline: Option<WireEffectiveDeadline>,
    },
    /// A definitive mid-stream error reported by the terminal.
    Failure {
        failure: ConsumerFailure,
        handle: Option<WireQueryHandle>,
        effective_deadline: Option<WireEffectiveDeadline>,
    },
}

/// Folds an NDJSON read stream: header, rows*, terminal. Each record's position is checked before
/// its content, and the first fault in stream order is returned.
pub fn consume_json_ndjson_read(
    records: Vec<WireNdjsonRecord>,
) -> Result<ReadOutcome, ConsumerError> {
    let mut stream = ReadStream::default();
    for record in records {
        match record {
            WireNdjsonRecord::Header(header) => {
                stream.position(Role::Header)?;
                check_version(header.format_version)?;
                stream.accept_header(header.columns);
            }
            WireNdjsonRecord::Row(row) => {
                stream.position(Role::Rows)?;
                for cell in &row.values {
                    cell.validate().map_err(payload)?;
                    check_validated_cell_size(cell).map_err(payload)?;
                }
                stream.accept_row(row.values)?;
            }
            WireNdjsonRecord::Terminal(envelope) => {
                stream.position(Role::Terminal)?;
                stream.accept_terminal(envelope)?;
            }
        }
    }
    stream.finish()
}

/// Folds a protobuf `Run` response: either a read stream (header, rows*, terminal) or one lone
/// unary result frame. Each frame is checked for a body, then its role and position, then its
/// version and outer handle, then its content.
pub fn consume_proto_run(batches: &[proto::RowBatch]) -> Result<ReadOutcome, ConsumerError> {
    let mut stream = ReadStream::default();
    for batch in batches {
        let body = batch
            .body
            .as_ref()
            .ok_or(ConsumerError::InvalidPayload(WireError::InvalidEnvelope))?;
        let frame = match body {
            Frame::Header(header) => ReadFrame::Header(header),
            Frame::Rows(rows) => ReadFrame::Rows(rows),
            Frame::Terminal(envelope) => ReadFrame::Terminal(envelope),
            Frame::WriteResult(write) => return lone_unary(batches, UnaryFrame::Write(write)),
            Frame::DdlResult(ddl) => return lone_unary(batches, UnaryFrame::Ddl(ddl)),
            Frame::Plan(plan) => return lone_unary(batches, UnaryFrame::Plan(plan)),
            Frame::Committed(_) => return lone_unary(batches, UnaryFrame::Committed),
        };
        stream.position(frame.role())?;
        // Validated but unused: a read stream's handle is its terminal envelope's.
        frame_handle(batch)?;
        match frame {
            ReadFrame::Header(header) => stream.accept_header(header.columns.clone()),
            ReadFrame::Rows(rows) => {
                for row in &rows.rows {
                    stream.accept_row(proto::row_to_wire_cells(row).map_err(payload)?)?;
                }
            }
            ReadFrame::Terminal(envelope) => stream
                .accept_terminal(proto::proto_to_terminal_envelope(envelope).map_err(payload)?)?,
        }
    }
    stream.finish()
}

/// A frame's version, then its outer handle: `None` when absent, and canonical when present.
fn frame_handle(batch: &proto::RowBatch) -> Result<Option<WireQueryHandle>, ConsumerError> {
    check_version(WireVersion(batch.format_version))?;
    batch
        .handle
        .as_ref()
        .map(proto::proto_query_handle_to_wire)
        .transpose()
        .map_err(payload)
}

/// A unary result is a whole response, so it must be the only frame: then its version and outer
/// handle, then its content.
fn lone_unary(
    batches: &[proto::RowBatch],
    frame: UnaryFrame<'_>,
) -> Result<ReadOutcome, ConsumerError> {
    let [sole] = batches else {
        return Err(ConsumerError::UnexpectedRowBatch);
    };
    let handle = frame_handle(sole)?;
    Ok(ReadOutcome::Outcome {
        outcome: fold_unary(frame)?,
        reason: None,
        handle,
        effective_deadline: None,
    })
}

/// A protobuf unary frame's content: the lone frame's body, already known to be unary.
enum UnaryFrame<'a> {
    Write(&'a proto::WriteResult),
    Ddl(&'a proto::DdlResult),
    Plan(&'a proto::PlanDocument),
    Committed,
}

/// The unary fold (division ruling Q1): a lone `WriteResult`, `DdlResult`, `Plan` or `Committed`
/// frame, whose version and handle the caller has already checked. Protobuf has no unary `Rows`, so
/// a read's buffered rows arrive as `Write` (U-46).
fn fold_unary(frame: UnaryFrame<'_>) -> Result<ConsumerOutcome, ConsumerError> {
    match frame {
        UnaryFrame::Write(write) => {
            let rows = write
                .rows
                .iter()
                .map(proto::row_to_wire_cells)
                .collect::<Result<Vec<_>, _>>()
                .map_err(payload)?;
            check_shape(&write.columns, &rows, write.rows_returned)?;
            Ok(ConsumerOutcome::Write {
                columns: write.columns.clone(),
                rows,
                rows_returned: write.rows_returned,
            })
        }
        UnaryFrame::Ddl(ddl) => {
            let state = proto::IndexJobState::try_from(ddl.state)
                .map_err(|_| WireError::UnknownEnum)
                .and_then(proto::proto_job_state_to_wire)
                .map_err(payload)?;
            Ok(ConsumerOutcome::Ddl {
                job_id: ddl.job_id,
                index_id: ddl.index_id,
                generation: ddl.generation,
                state,
            })
        }
        UnaryFrame::Plan(plan) => {
            // The conversion rejects depth and a non-canonical `time_coarse` before uniformity.
            let plan = proto::plan_document_to_wire(plan).map_err(payload)?;
            check_plan(&plan)?;
            Ok(ConsumerOutcome::Plan { plan })
        }
        UnaryFrame::Committed => Ok(ConsumerOutcome::Committed),
    }
}

enum Role {
    Header,
    Rows,
    Terminal,
}

/// A protobuf read frame's content, once its role is known.
enum ReadFrame<'a> {
    Header(&'a proto::RunHeader),
    Rows(&'a proto::Rows),
    Terminal(&'a proto::TerminalEnvelope),
}

impl ReadFrame<'_> {
    fn role(&self) -> Role {
        match self {
            ReadFrame::Header(_) => Role::Header,
            ReadFrame::Rows(_) => Role::Rows,
            ReadFrame::Terminal(_) => Role::Terminal,
        }
    }
}

/// The transport-neutral read-stream grammar (division §3.4 G).
#[derive(Default)]
struct ReadStream {
    columns: Vec<String>,
    rows: Vec<Vec<WireCell>>,
    state: StreamState,
}

#[derive(Default)]
enum StreamState {
    #[default]
    Start,
    InStream,
    Done(ReadOutcome),
}

impl ReadStream {
    fn position(&self, role: Role) -> Result<(), ConsumerError> {
        let violation = match (&self.state, role) {
            (StreamState::Start, Role::Header)
            | (StreamState::InStream, Role::Rows | Role::Terminal) => {
                return Ok(());
            }
            (StreamState::Start, Role::Rows | Role::Terminal) => ReadStreamViolation::MissingHeader,
            (StreamState::InStream, Role::Header) => ReadStreamViolation::DuplicateHeader,
            (StreamState::Done(_), _) => ReadStreamViolation::TrailingRecords,
        };
        Err(ConsumerError::MalformedReadStream { reason: violation })
    }

    fn accept_header(&mut self, columns: Vec<String>) {
        self.columns = columns;
        self.state = StreamState::InStream;
    }

    fn accept_row(&mut self, row: Vec<WireCell>) -> Result<(), ConsumerError> {
        if row.len() != self.columns.len() {
            return Err(ConsumerError::RowWidthMismatch {
                row: self.rows.len(),
                expected: self.columns.len(),
                actual: row.len(),
            });
        }
        self.rows.push(row);
        Ok(())
    }

    fn accept_terminal(&mut self, envelope: WireTerminalEnvelope) -> Result<(), ConsumerError> {
        let handle = envelope.handle.clone();
        let effective_deadline = envelope.effective_deadline;
        let (reason, rows_returned) = match fold_terminal_envelope(envelope)? {
            TerminalFoldOutcome::Terminal(ConsumerTerminal::Clean { rows_returned }) => {
                (None, rows_returned)
            }
            TerminalFoldOutcome::Terminal(ConsumerTerminal::Reason {
                reason,
                rows_returned,
            }) => (Some(reason), rows_returned),
            TerminalFoldOutcome::Failure(failure) => {
                self.state = StreamState::Done(ReadOutcome::Failure {
                    failure,
                    handle,
                    effective_deadline,
                });
                return Ok(());
            }
        };
        self.state = StreamState::Done(ReadOutcome::Outcome {
            outcome: ConsumerOutcome::Rows {
                columns: std::mem::take(&mut self.columns),
                rows: std::mem::take(&mut self.rows),
                rows_returned,
            },
            reason,
            handle,
            effective_deadline,
        });
        Ok(())
    }

    fn finish(self) -> Result<ReadOutcome, ConsumerError> {
        let violation = match self.state {
            // The declared count is checked only once the stream has ended, so a record after the
            // terminal is reported as trailing rather than as a count mismatch (`phase6_gate.rs`).
            StreamState::Done(ReadOutcome::Outcome {
                outcome:
                    ConsumerOutcome::Rows {
                        rows,
                        rows_returned,
                        ..
                    },
                ..
            }) if rows_returned != rows.len() as u64 => {
                return Err(ConsumerError::RowCountMismatch {
                    declared: rows_returned,
                    actual: rows.len() as u64,
                });
            }
            StreamState::Done(outcome) => return Ok(outcome),
            StreamState::Start => ReadStreamViolation::MissingHeader,
            StreamState::InStream => ReadStreamViolation::MissingTerminal,
        };
        Err(ConsumerError::MalformedReadStream { reason: violation })
    }
}

fn check_message(code: WireErrorCode, message: &str) -> Result<(), ConsumerError> {
    if message == ErrorCode::from(code).public_message() {
        Ok(())
    } else {
        Err(ConsumerError::NonCanonicalFailureMessage { code })
    }
}

/// The one mapping of a `WireError` into the consumer vocabulary (division §3.3, N9).
fn payload(e: WireError) -> ConsumerError {
    match e {
        WireError::UnsupportedVersion => ConsumerError::UnsupportedVersion,
        other => ConsumerError::InvalidPayload(other),
    }
}

/// Defensive: the strict decoders already reject other versions, but values built in memory do not
/// pass through them.
fn check_version(version: WireVersion) -> Result<(), ConsumerError> {
    if version == WireVersion::CURRENT {
        Ok(())
    } else {
        Err(ConsumerError::UnsupportedVersion)
    }
}

fn check_table(
    columns: &[String],
    rows: &[Vec<WireCell>],
    declared: u64,
) -> Result<(), ConsumerError> {
    for cell in rows.iter().flatten() {
        cell.validate().map_err(payload)?;
        check_validated_cell_size(cell).map_err(payload)?;
    }
    check_shape(columns, rows, declared)
}

/// Each row's width, then the declared count.
fn check_shape(
    columns: &[String],
    rows: &[Vec<WireCell>],
    declared: u64,
) -> Result<(), ConsumerError> {
    if let Some((row, cells)) = rows
        .iter()
        .enumerate()
        .find(|(_, cells)| cells.len() != columns.len())
    {
        return Err(ConsumerError::RowWidthMismatch {
            row,
            expected: columns.len(),
            actual: cells.len(),
        });
    }
    let actual = rows.len() as u64;
    if declared == actual {
        Ok(())
    } else {
        Err(ConsumerError::RowCountMismatch { declared, actual })
    }
}

/// Depth first (which bounds the walks below), then uniformity, then durations: a mixed plan is
/// reported before any non-canonical `time_coarse`.
fn check_plan(plan: &WirePlanDocument) -> Result<(), ConsumerError> {
    plan.validate().map_err(payload)?;
    let mut nodes = Vec::new();
    plan.segments
        .iter()
        .for_each(|root| collect_nodes(root, &mut nodes));
    let profiled = nodes.iter().filter(|node| node.profile.is_some()).count();
    if profiled != 0 && profiled != nodes.len() {
        return Err(ConsumerError::MixedPlanProfiles);
    }
    if nodes
        .iter()
        .filter_map(|node| node.profile.as_ref())
        .all(|profile| canonical_time_coarse(&profile.time_coarse))
    {
        Ok(())
    } else {
        Err(ConsumerError::InvalidPayload(WireError::Codec(
            NON_CANONICAL_TIME_COARSE.to_owned(),
        )))
    }
}

fn collect_nodes<'a>(node: &'a WirePlanNode, nodes: &mut Vec<&'a WirePlanNode>) {
    nodes.push(node);
    node.children
        .iter()
        .for_each(|child| collect_nodes(child, nodes));
}
