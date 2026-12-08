//! The inward consumer seam: folds an already-decoded wire value into one transport-neutral client
//! result (spec :75-135). A malformed input is always a [`ConsumerError`], never a guessed outcome.

use std::fmt;

use grax_core::ErrorCode;

use crate::cell::check_validated_cell_size;
use crate::plan::{canonical_time_coarse, NON_CANONICAL_TIME_COARSE};
use crate::{
    proto, WireCell, WireError, WireErrorCode, WireErrorResponse, WireIndexJobState,
    WirePlanDocument, WirePlanNode, WireResponse, WireResponseBody, WireTerminalBody,
    WireTerminalEnvelope, WireTerminalReason, WireVersion,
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
