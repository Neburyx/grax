//! Criterion 1-i (story W5-8, split E7 into 1-i-a and 1-i-b): every consumer call shape, member
//! use and implied bound of the §1g items. 1-i-a is the buffered and failure surface
//! (`ConsumerOutcome`, `ConsumerFailure`, `ConsumerError`, `consume_json_response`,
//! `consume_json_failure`, `consume_proto_failure`); 1-i-b is the terminal and read-stream surface
//! (`ConsumerTerminal`, `TerminalFoldOutcome`, `ReadOutcome`, `ReadStreamViolation`,
//! `fold_terminal_envelope`, `consume_proto_terminal`, `consume_json_ndjson_read`,
//! `consume_proto_run`).
//!
//! Each block cites the grax-cli or grax-server line it mirrors, with `elapsed`, URLs and other
//! consumer-local types dropped. A missing member, field, variant, derive or signature is a compile
//! error here, before the consumers themselves can build (carry-forward 9). Behaviour is proven by
//! the `consumer_*` binaries; the assertions here only keep each shape exercised.

use std::collections::BTreeSet;
use std::path::PathBuf;
use std::time::Duration;

use grax_core::ErrorCode;
use grax_wire::proto::{self, row_batch::Body as Frame};
use grax_wire::{
    to_json, WireCell, WireErrorCode, WireErrorResponse, WireExecutionMode, WireIndexJobState,
    WireNdjsonHeader, WireNdjsonRecord, WireNdjsonRow, WirePlanDocument, WirePlanNode,
    WirePlanProfile, WireResponse, WireResponseBody, WireStats, WireTerminalBody,
    WireTerminalEnvelope, WireTerminalReason, WireTerminalStats, WireVersion, WIRE_VERSION,
};
use prost::bytes::Bytes;
use prost::Message;
use syn::visit::{self, Visit};

fn public(code: WireErrorCode) -> String {
    ErrorCode::from(code).public_message().to_string()
}

fn plan(profiled: bool) -> WirePlanDocument {
    WirePlanDocument {
        segments: vec![WirePlanNode {
            id: 0,
            name: "NodeScan".to_string(),
            args: Vec::new(),
            children: Vec::new(),
            profile: profiled.then(|| WirePlanProfile {
                rows: 1,
                work: 1,
                time_coarse: "1".to_string(),
            }),
        }],
    }
}

fn response(body: WireResponseBody) -> WireResponse {
    WireResponse {
        handle: None,
        effective_deadline: None,
        format_version: WireVersion::CURRENT,
        body,
    }
}

fn rows_body(rows_returned: u64) -> WireResponseBody {
    WireResponseBody::Rows {
        columns: vec!["n".to_string()],
        rows: vec![vec![WireCell::Int(1)]],
        stats: WireStats { rows_returned },
    }
}

fn json<T: serde::Serialize>(value: &T) -> Vec<u8> {
    to_json(value).expect("encode").into_bytes()
}

fn envelope(body: WireTerminalBody) -> WireTerminalEnvelope {
    WireTerminalEnvelope {
        format_version: WireVersion::CURRENT,
        handle: None,
        effective_deadline: None,
        body,
    }
}

fn clean(rows_returned: u64) -> WireTerminalBody {
    WireTerminalBody::Clean {
        stats: WireTerminalStats { rows_returned },
    }
}

/// `phase6_gate.rs:3808-3830`.
fn ndjson_header(columns: &[&str]) -> WireNdjsonRecord {
    WireNdjsonRecord::Header(WireNdjsonHeader {
        format_version: WireVersion::CURRENT,
        columns: columns.iter().map(|s| s.to_string()).collect(),
    })
}

fn ndjson_terminal(rows_returned: u64) -> WireNdjsonRecord {
    WireNdjsonRecord::Terminal(envelope(clean(rows_returned)))
}

fn ndjson_row(values: Vec<WireCell>) -> WireNdjsonRecord {
    WireNdjsonRecord::Row(WireNdjsonRow { values })
}

/// A protobuf read stream for one `Int` column, through encode and decode as `decode_all` yields it.
fn proto_read(values: &[i64]) -> Vec<proto::RowBatch> {
    let frame = |body| proto::RowBatch {
        format_version: WIRE_VERSION.0,
        handle: None,
        body: Some(body),
    };
    let rows = values
        .iter()
        .map(|v| proto::Row {
            values: vec![proto::wire_cell_to_value(&WireCell::Int(*v))],
        })
        .collect();
    [
        frame(Frame::Header(proto::RunHeader {
            columns: vec!["n".to_string()],
        })),
        frame(Frame::Rows(proto::Rows { rows })),
        frame(Frame::Terminal(proto::wire_terminal_envelope_to_proto(
            &envelope(clean(values.len() as u64)),
        ))),
    ]
    .iter()
    .map(|batch| proto::RowBatch::decode(batch.encode_to_vec().as_slice()).expect("decode"))
    .collect()
}

/// `grpc.rs:197-214`: the `tonic::Status` details payload of `status_for` (as the W4 mirror).
fn status_details(code: ErrorCode, partial_plan: Option<&WirePlanDocument>) -> Bytes {
    let detail = proto::ErrorDetail {
        format_version: WIRE_VERSION.0,
        code: i32::from(proto::wire_error_code_to_proto(WireErrorCode::from(code))),
        message: code.public_message().to_owned(),
        partial_plan: partial_plan
            .and_then(|plan| proto::wire_plan_document_to_proto_checked(plan).ok()),
    };
    Bytes::from(proto::encode_error_detail(&detail))
}

// ---- grax-cli, success admission (remote_backend.rs) ----------------------------------------

/// The request facts `run_statement` derives before classifying (`remote_backend.rs:1380-1450`).
struct Admission {
    mode: WireExecutionMode,
    explain_admitted: bool,
    profile_read: bool,
    profile_write: bool,
    profile_ddl: bool,
}

impl Admission {
    fn plain(mode: WireExecutionMode) -> Self {
        Admission {
            mode,
            explain_admitted: false,
            profile_read: false,
            profile_write: false,
            profile_ddl: false,
        }
    }
}

/// `presentation.rs:434-439` (no derive, as in the source).
struct DdlPresentation {
    job_id: u32,
    index_id: u32,
    generation: u32,
    state: WireIndexJobState,
}

/// `remote_backend.rs:1125` (no derive, as in the source).
enum DecodedOutcome {
    Rows((Vec<String>, Vec<Vec<WireCell>>)),
    Ddl(DdlPresentation),
    Committed,
    Plan((WirePlanDocument, &'static str)),
}

/// `remote_backend.rs:1174-1178`.
fn plan_is_unprofiled(plan: &WirePlanDocument) -> bool {
    plan.segments
        .first()
        .is_none_or(|segment| segment.profile.is_none())
}

/// `remote_backend.rs:1702-1708`.
fn execution_mode_word(mode: WireExecutionMode) -> &'static str {
    match mode {
        WireExecutionMode::Auto => "auto",
        WireExecutionMode::Read => "read",
        WireExecutionMode::Write => "write",
    }
}

/// `remote_backend.rs:1650-1656`.
fn consumer_outcome_kind(outcome: &grax_wire::ConsumerOutcome) -> &'static str {
    match outcome {
        grax_wire::ConsumerOutcome::Rows { .. } => "rows",
        grax_wire::ConsumerOutcome::Write { .. } => "write",
        grax_wire::ConsumerOutcome::Ddl { .. } => "ddl",
        grax_wire::ConsumerOutcome::Plan { .. } => "plan",
        grax_wire::ConsumerOutcome::Committed => "committed",
    }
}

/// `remote_backend.rs:1451-1548`: the `Success(outcome)` arms.
fn admit(outcome: grax_wire::ConsumerOutcome, a: &Admission) -> Result<DecodedOutcome, String> {
    match outcome {
        grax_wire::ConsumerOutcome::Rows { columns, rows, .. }
            if a.mode == WireExecutionMode::Read && !(a.explain_admitted || a.profile_read) =>
        {
            Ok(DecodedOutcome::Rows((columns, rows)))
        }
        grax_wire::ConsumerOutcome::Write { columns, rows, .. }
            if a.mode == WireExecutionMode::Write && !(a.profile_write || a.profile_ddl) =>
        {
            Ok(DecodedOutcome::Rows((columns, rows)))
        }
        grax_wire::ConsumerOutcome::Ddl {
            job_id,
            index_id,
            generation,
            state,
        } if a.mode == WireExecutionMode::Write && !(a.profile_write || a.profile_ddl) => {
            Ok(DecodedOutcome::Ddl(DdlPresentation {
                job_id,
                index_id,
                generation,
                state,
            }))
        }
        grax_wire::ConsumerOutcome::Committed
            if a.mode == WireExecutionMode::Write && !a.profile_ddl =>
        {
            Ok(DecodedOutcome::Committed)
        }
        grax_wire::ConsumerOutcome::Plan { plan } if a.explain_admitted => {
            if plan_is_unprofiled(&plan) {
                Ok(DecodedOutcome::Plan((plan, "planning")))
            } else {
                Err("a profiled plan for an EXPLAIN request".to_string())
            }
        }
        grax_wire::ConsumerOutcome::Plan { plan } if a.profile_read || a.profile_write => {
            if plan_is_unprofiled(&plan) {
                Err("an unprofiled plan for a PROFILE request".to_string())
            } else {
                Ok(DecodedOutcome::Plan((plan, "profile")))
            }
        }
        other => Err(format!(
            "a {} result for a {} request",
            consumer_outcome_kind(&other),
            execution_mode_word(a.mode)
        )),
    }
}

// ---- grax-cli, server failures (remote_backend.rs, application.rs) --------------------------

/// `application.rs:247-262` (no derive, as in the source).
enum RemoteMutationFailure {
    DefinitiveServer(grax_wire::ConsumerFailure, Duration),
}

enum FailureRoute {
    Mutation(RemoteMutationFailure),
    PartialProfile {
        message: String,
        partial_plan: WirePlanDocument,
    },
    Remote(String),
}

/// `remote_backend.rs:1560-1600`: the `ServerFailure(failure)` arm.
fn route_failure(failure: grax_wire::ConsumerFailure, a: &Admission) -> FailureRoute {
    let genuine_partial_plan = failure
        .partial_plan
        .as_ref()
        .filter(|plan| (a.profile_read || a.profile_write) && !plan_is_unprofiled(plan));
    if a.mode == WireExecutionMode::Write {
        let carried = if genuine_partial_plan.is_some() {
            failure
        } else {
            grax_wire::ConsumerFailure {
                partial_plan: None,
                ..failure
            }
        };
        FailureRoute::Mutation(RemoteMutationFailure::DefinitiveServer(
            carried,
            Duration::ZERO,
        ))
    } else if let Some(plan) = genuine_partial_plan.cloned() {
        FailureRoute::PartialProfile {
            message: format!("failed: {} ({:?})", failure.message, failure.code),
            partial_plan: plan,
        }
    } else {
        FailureRoute::Remote(format!("failed: {} ({:?})", failure.message, failure.code))
    }
}

/// `remote_backend.rs:1780-1803`.
#[derive(Debug, PartialEq)]
enum ResponseClassification {
    Success(grax_wire::ConsumerOutcome),
    ServerFailure(grax_wire::ConsumerFailure),
    TerminalReason(grax_wire::ConsumerTerminal),
    StatusBodyMismatch { status: u16 },
    Malformed(String),
    Redirect { status: u16 },
}

/// `remote_backend.rs:1810-1812`.
fn decode_error_response(body: &[u8]) -> Result<WireErrorResponse, String> {
    grax_wire::decode_error_response(body).map_err(|error| error.to_string())
}

/// `remote_backend.rs:1817-1823`.
fn decode_terminal_response(body: &[u8]) -> Result<grax_wire::TerminalFoldOutcome, String> {
    grax_wire::decode_terminal_envelope(body)
        .map_err(|error| error.to_string())
        .and_then(|terminal| {
            grax_wire::fold_terminal_envelope(terminal).map_err(|error| error.to_string())
        })
}

/// `remote_backend.rs:1826-1883`.
fn classify_response(status: u16, body: &[u8]) -> ResponseClassification {
    if (300..400).contains(&status) {
        return ResponseClassification::Redirect { status };
    }
    if (200..300).contains(&status) {
        match grax_wire::decode_response(body) {
            Ok(response) => match grax_wire::consume_json_response(response) {
                Ok(outcome) => ResponseClassification::Success(outcome),
                Err(error) => ResponseClassification::Malformed(error.to_string()),
            },
            Err(decode_error) => match decode_error_response(body) {
                Ok(error_response) => match grax_wire::consume_json_failure(error_response) {
                    Ok(_) => ResponseClassification::StatusBodyMismatch { status },
                    Err(_) => ResponseClassification::Malformed(decode_error.to_string()),
                },
                Err(_) => match decode_terminal_response(body) {
                    Ok(_) => ResponseClassification::StatusBodyMismatch { status },
                    Err(_) => ResponseClassification::Malformed(decode_error.to_string()),
                },
            },
        }
    } else {
        match decode_error_response(body) {
            Ok(response) => match grax_wire::consume_json_failure(response) {
                Ok(failure) => ResponseClassification::ServerFailure(failure),
                Err(error) => ResponseClassification::Malformed(error.to_string()),
            },
            Err(decode_error) => match decode_terminal_response(body) {
                Ok(grax_wire::TerminalFoldOutcome::Failure(failure)) => {
                    ResponseClassification::ServerFailure(failure)
                }
                Ok(grax_wire::TerminalFoldOutcome::Terminal(terminal)) => {
                    ResponseClassification::TerminalReason(terminal)
                }
                Err(_) => match grax_wire::decode_response(body) {
                    Ok(alternate) => match grax_wire::consume_json_response(alternate) {
                        Ok(_) => ResponseClassification::StatusBodyMismatch { status },
                        Err(_) => ResponseClassification::Malformed(decode_error),
                    },
                    Err(_) => ResponseClassification::Malformed(decode_error),
                },
            },
        }
    }
}

/// `remote_backend.rs:1662-1690`, reduced to the outcome kind or the failure text.
fn definitive_terminal_reason(
    mode: WireExecutionMode,
    reason: WireTerminalReason,
) -> Result<&'static str, String> {
    let message = format!("ended with terminal reason {reason:?}");
    match reason {
        WireTerminalReason::Deadline
        | WireTerminalReason::Cancelled
        | WireTerminalReason::AdministrativeTermination => Err(message),
        WireTerminalReason::CommitCritical => {
            if mode == WireExecutionMode::Write {
                Ok("committed")
            } else {
                Err(format!("{message}; a read cannot commit"))
            }
        }
        WireTerminalReason::Disconnect => Err(format!(
            "{message}; disconnect cannot be delivered to a live client"
        )),
    }
}

/// `remote_backend.rs:1602-1612`: the two terminal arms of the classification match.
fn route_terminal(
    classification: ResponseClassification,
    mode: WireExecutionMode,
) -> Option<Result<&'static str, String>> {
    match classification {
        ResponseClassification::TerminalReason(grax_wire::ConsumerTerminal::Reason {
            reason,
            ..
        }) => Some(definitive_terminal_reason(mode, reason)),
        ResponseClassification::TerminalReason(grax_wire::ConsumerTerminal::Clean { .. }) => {
            Some(Err("a terminal-only clean completion".to_string()))
        }
        _ => None,
    }
}

/// `remote_backend.rs:1913-1923`.
#[derive(Debug, PartialEq)]
enum AdminClassification<T> {
    Success(T),
    ServerFailure(grax_wire::ConsumerFailure),
    Malformed(String),
}

/// `remote_backend.rs:1925-1944`.
fn classify_admin_response<T>(
    status: u16,
    body: &[u8],
    decode: impl FnOnce(&[u8]) -> Result<T, grax_wire::WireError>,
) -> AdminClassification<T> {
    if (200..300).contains(&status) {
        match decode(body) {
            Ok(value) => AdminClassification::Success(value),
            Err(error) => AdminClassification::Malformed(error.to_string()),
        }
    } else {
        match grax_wire::decode_error_response(body).map_err(|error| error.to_string()) {
            Ok(error_response) => match grax_wire::consume_json_failure(error_response) {
                Ok(failure) => AdminClassification::ServerFailure(failure),
                Err(error) => AdminClassification::Malformed(error.to_string()),
            },
            Err(decode_error) => AdminClassification::Malformed(decode_error),
        }
    }
}

#[test]
fn cli_success_admission_shapes() {
    // remote_backend.rs:5976-6007: the no-wildcard match and all five literals.
    fn label_for(outcome: &grax_wire::ConsumerOutcome) -> &'static str {
        match outcome {
            grax_wire::ConsumerOutcome::Rows { .. } => "Rows",
            grax_wire::ConsumerOutcome::Write { .. } => "Write",
            grax_wire::ConsumerOutcome::Ddl { .. } => "Ddl",
            grax_wire::ConsumerOutcome::Plan { .. } => "Plan",
            grax_wire::ConsumerOutcome::Committed => "Committed",
        }
    }
    let outcomes = [
        grax_wire::ConsumerOutcome::Rows {
            columns: vec!["n".to_string()],
            rows: vec![vec![WireCell::Int(1)]],
            rows_returned: 1,
        },
        grax_wire::ConsumerOutcome::Write {
            columns: vec!["n".to_string()],
            rows: vec![vec![WireCell::Int(1)]],
            rows_returned: 1,
        },
        grax_wire::ConsumerOutcome::Ddl {
            job_id: 1,
            index_id: 1,
            generation: 1,
            state: WireIndexJobState::Online,
        },
        grax_wire::ConsumerOutcome::Plan {
            plan: WirePlanDocument {
                segments: Vec::new(),
            },
        },
        grax_wire::ConsumerOutcome::Committed,
    ];
    assert_eq!(
        outcomes.iter().map(label_for).collect::<Vec<_>>(),
        ["Rows", "Write", "Ddl", "Plan", "Committed"]
    );

    // Each literal is what the JSON body folds to, and is admitted by its own request shape.
    let bodies = [
        rows_body(1),
        WireResponseBody::Write {
            columns: vec!["n".to_string()],
            rows: vec![vec![WireCell::Int(1)]],
            stats: WireStats { rows_returned: 1 },
        },
        WireResponseBody::Ddl {
            job_id: 1,
            index_id: 1,
            generation: 1,
            state: WireIndexJobState::Online,
        },
        WireResponseBody::Plan {
            plan: WirePlanDocument {
                segments: Vec::new(),
            },
        },
        WireResponseBody::Committed,
    ];
    let read = Admission::plain(WireExecutionMode::Read);
    let write = Admission::plain(WireExecutionMode::Write);
    let explain = Admission {
        explain_admitted: true,
        ..Admission::plain(WireExecutionMode::Read)
    };
    let admissions = [&read, &write, &write, &explain, &write];
    for ((body, expected), a) in bodies.into_iter().zip(&outcomes).zip(admissions) {
        let bytes = json(&response(body));
        let decoded = grax_wire::decode_response(&bytes).expect("decode");
        let outcome = grax_wire::consume_json_response(decoded).expect("fold");
        assert_eq!(&outcome, expected);
        assert!(admit(outcome, a).is_ok(), "{}", label_for(expected));
    }
    let Ok(DecodedOutcome::Rows((columns, rows))) = admit(outcomes[1].clone(), &write) else {
        panic!("a write's own rows");
    };
    assert_eq!(
        (columns, rows),
        (vec!["n".to_string()], vec![vec![WireCell::Int(1)]])
    );
    let Ok(DecodedOutcome::Ddl(DdlPresentation {
        job_id,
        index_id,
        generation,
        state,
    })) = admit(outcomes[2].clone(), &write)
    else {
        panic!("a DDL registration");
    };
    assert_eq!(
        (job_id, index_id, generation, state),
        (1, 1, 1, WireIndexJobState::Online)
    );
    assert_eq!(
        admit(outcomes[0].clone(), &explain).err(),
        Some("a rows result for a read request".to_string())
    );
    let profiled = grax_wire::ConsumerOutcome::Plan { plan: plan(true) };
    assert!(admit(profiled.clone(), &explain).is_err());
    let profile_read = Admission {
        profile_read: true,
        ..Admission::plain(WireExecutionMode::Read)
    };
    assert!(matches!(
        admit(profiled, &profile_read),
        Ok(DecodedOutcome::Plan((_, "profile")))
    ));
    let profile_ddl = Admission {
        profile_ddl: true,
        ..Admission::plain(WireExecutionMode::Write)
    };
    assert!(admit(grax_wire::ConsumerOutcome::Committed, &profile_ddl).is_err());
}

#[test]
fn cli_server_failure_shapes() {
    // application.rs:3524-3550: a full literal, then `..x.clone()`.
    let server_failure = grax_wire::ConsumerFailure {
        code: WireErrorCode::Busy,
        message: ErrorCode::from(WireErrorCode::Busy)
            .public_message()
            .to_string(),
        partial_plan: None,
    };
    let server_failure_with_plan = grax_wire::ConsumerFailure {
        partial_plan: Some(plan(true)),
        ..server_failure.clone()
    };

    // A write strips a plan that is not a genuine partial profile.
    let write = Admission::plain(WireExecutionMode::Write);
    let FailureRoute::Mutation(RemoteMutationFailure::DefinitiveServer(carried, elapsed)) =
        route_failure(server_failure_with_plan.clone(), &write)
    else {
        panic!("a write failure is a definitive mutation failure");
    };
    assert_eq!((carried, elapsed), (server_failure.clone(), Duration::ZERO));

    // A PROFILE read keeps a genuine partial profile; a plain read reports the code.
    let profile_read = Admission {
        profile_read: true,
        ..Admission::plain(WireExecutionMode::Read)
    };
    let FailureRoute::PartialProfile {
        message,
        partial_plan,
    } = route_failure(server_failure_with_plan, &profile_read)
    else {
        panic!("a genuine partial profile");
    };
    assert_eq!(partial_plan, plan(true));
    assert!(message.ends_with("(Busy)"), "{message}");
    let FailureRoute::Remote(text) =
        route_failure(server_failure, &Admission::plain(WireExecutionMode::Read))
    else {
        panic!("a plain remote failure");
    };
    assert!(text.contains(&public(WireErrorCode::Busy)), "{text}");
}

#[test]
fn cli_buffered_classification_shapes() {
    // remote_backend.rs:4040-4200, the buffered rows of the classification table.
    let well_formed_failure = WireErrorResponse {
        format_version: WireVersion::CURRENT,
        code: WireErrorCode::InvalidQuery,
        message: public(WireErrorCode::InvalidQuery),
        partial_plan: None,
    };
    let mismatched_message_failure = WireErrorResponse {
        message: "not the canonical public message".to_string(),
        ..well_formed_failure.clone()
    };
    let consumer_shape_failure_body = response(rows_body(5));

    let success = classify_response(200, &json(&response(rows_body(1))));
    assert!(matches!(
        success,
        ResponseClassification::Success(grax_wire::ConsumerOutcome::Rows { .. })
    ));
    let failure = classify_response(500, &json(&well_formed_failure));
    assert!(matches!(
        failure,
        ResponseClassification::ServerFailure(ref f) if f.code == WireErrorCode::InvalidQuery
    ));
    assert!(matches!(
        classify_response(500, &json(&mismatched_message_failure)),
        ResponseClassification::Malformed(_)
    ));
    assert!(matches!(
        classify_response(200, &json(&consumer_shape_failure_body)),
        ResponseClassification::Malformed(_)
    ));

    // remote_backend.rs:4077: the consumer-invalid body is `RowCountMismatch`, and its text is
    // what `Malformed` carries.
    let expected = Err(grax_wire::ConsumerError::RowCountMismatch {
        declared: 5,
        actual: 1,
    });
    let folded = grax_wire::consume_json_response(consumer_shape_failure_body.clone());
    assert_eq!(folded, expected);
    let error = folded.expect_err("a row-count mismatch");
    assert_eq!(
        classify_response(200, &json(&consumer_shape_failure_body)),
        ResponseClassification::Malformed(error.to_string())
    );

    // remote_backend.rs:1925-1944, with the decoder passed as a fn item (`:2197`, `:2212`, `:2227`).
    assert!(matches!(
        classify_admin_response(500, &json(&well_formed_failure), grax_wire::decode_schema_response),
        AdminClassification::ServerFailure(ref f) if f.code == WireErrorCode::InvalidQuery
    ));
    assert!(matches!(
        classify_admin_response(
            500,
            &json(&mismatched_message_failure),
            grax_wire::decode_schema_response
        ),
        AdminClassification::Malformed(_)
    ));
    assert!(matches!(
        classify_admin_response(200, b"{}", grax_wire::decode_schema_response),
        AdminClassification::Malformed(_)
    ));
}

// ---- grax-server tests (http.rs, grpc.rs, phase6_gate.rs) -----------------------------------

/// `http.rs:1730-1737`, reduced to its wire fields.
#[derive(Debug)]
struct GrpcCancelFailure {
    detail_version: u32,
    failure: grax_wire::ConsumerFailure,
}

/// `http.rs:1771-1780` and `:1825-1834`.
fn grpc_cancel_failure(details: Bytes) -> GrpcCancelFailure {
    let detail = proto::ErrorDetail::decode(details).expect("decode gRPC error detail");
    GrpcCancelFailure {
        detail_version: detail.format_version,
        failure: grax_wire::consume_proto_failure(&detail).expect("consume gRPC error detail"),
    }
}

/// `phase6_gate.rs:3346-3363`.
fn consume_rows(rows: Vec<Vec<WireCell>>, label: &str) -> (Vec<String>, Vec<Vec<WireCell>>) {
    let response = WireResponse {
        handle: None,
        effective_deadline: None,
        format_version: WireVersion::CURRENT,
        body: WireResponseBody::Rows {
            columns: vec!["a".to_string(), "b".to_string()],
            stats: WireStats {
                rows_returned: rows.len() as u64,
            },
            rows,
        },
    };
    match grax_wire::consume_json_response(response) {
        Ok(grax_wire::ConsumerOutcome::Rows { columns, rows, .. }) => (columns, rows),
        other => {
            panic!("{label}: consume_json_response must decode a Rows outcome, got {other:?}")
        }
    }
}

/// `phase6_gate.rs:3911-3924`.
fn decode_json_block(block: &str, statement: &str) -> (Vec<String>, Vec<Vec<WireCell>>) {
    let response: WireResponse = grax_wire::from_json(block)
        .unwrap_or_else(|e| panic!("{statement}: the JSON response must decode, got {e:?}"));
    match grax_wire::consume_json_response(response) {
        Ok(grax_wire::ConsumerOutcome::Rows { columns, rows, .. }) => (columns, rows),
        other => {
            panic!("{statement}: consume_json_response must decode a Rows outcome, got {other:?}")
        }
    }
}

#[test]
fn server_failure_detail_shapes() {
    let cancel = grpc_cancel_failure(status_details(ErrorCode::InvalidArgument, None));
    assert_eq!(cancel.detail_version, WIRE_VERSION.0);
    assert_eq!(cancel.failure.code, WireErrorCode::InvalidArgument);
    assert!(format!("{cancel:?}").contains("InvalidArgument"));

    // grpc.rs:4700-4741: an over-deep plan is dropped, a bounded one is kept.
    let over_deep = WirePlanDocument {
        segments: vec![(0..grax_wire::MAX_NESTING_DEPTH + 1).fold(
            plan(false).segments.remove(0),
            |child, _| WirePlanNode {
                id: 0,
                name: "Inner".to_string(),
                args: Vec::new(),
                children: vec![child],
                profile: None,
            },
        )],
    };
    let dropped =
        proto::ErrorDetail::decode(status_details(ErrorCode::ResourceLimit, Some(&over_deep)))
            .expect("decode");
    assert!(dropped.partial_plan.is_none());
    let failure = grax_wire::consume_proto_failure(&dropped)
        .expect("a failure with the plan dropped is still decodable");
    assert_eq!(failure.code, WireErrorCode::ResourceLimit);
    assert_eq!(failure.message, ErrorCode::ResourceLimit.public_message());
    assert!(failure.partial_plan.is_none());
    let within = plan(true);
    let kept = proto::ErrorDetail::decode(status_details(ErrorCode::ResourceLimit, Some(&within)))
        .expect("decode");
    assert_eq!(
        grax_wire::consume_proto_failure(&kept)
            .expect("a bounded partial plan decodes")
            .partial_plan,
        Some(within)
    );
}

#[test]
fn phase6_gate_buffered_shapes() {
    let rows = vec![vec![WireCell::Int(1), WireCell::Str("x".to_string())]];
    let (columns, consumed) = consume_rows(rows.clone(), "recomposed");
    assert_eq!((columns.len(), consumed), (2, rows.clone()));
    let block = to_json(&WireResponse {
        handle: None,
        effective_deadline: None,
        format_version: WireVersion::CURRENT,
        body: WireResponseBody::Rows {
            columns: columns.clone(),
            rows: rows.clone(),
            stats: WireStats { rows_returned: 1 },
        },
    })
    .expect("encode");
    assert_eq!(decode_json_block(&block, "RETURN 1"), (columns, rows));
}

#[test]
fn cli_terminal_classification_shapes() {
    // remote_backend.rs:4040-4260: the terminal, mismatch and fallback rows.
    let terminal_error = envelope(WireTerminalBody::Error {
        code: WireErrorCode::DeadlineExceeded,
        message: public(WireErrorCode::DeadlineExceeded),
    });
    let terminal_reason = envelope(WireTerminalBody::Reason {
        reason: WireTerminalReason::AdministrativeTermination,
        stats: WireTerminalStats { rows_returned: 0 },
    });
    let malformed_terminal = envelope(WireTerminalBody::Error {
        code: WireErrorCode::DeadlineExceeded,
        message: "not the canonical public message".to_string(),
    });
    let failure = WireErrorResponse {
        format_version: WireVersion::CURRENT,
        code: WireErrorCode::InvalidQuery,
        message: public(WireErrorCode::InvalidQuery),
        partial_plan: None,
    };
    let mismatched_message_failure = WireErrorResponse {
        message: "not the canonical public message".to_string(),
        ..failure.clone()
    };

    // As the source table: a predicate per row, so `ConsumerTerminal` is matched with `..` only.
    type Case = (
        &'static str,
        u16,
        Vec<u8>,
        fn(&ResponseClassification) -> bool,
    );
    let cases: [Case; 13] = [
        ("admitted error terminal", 504, json(&terminal_error), |c| {
            matches!(c, ResponseClassification::ServerFailure(f)
                if f.code == WireErrorCode::DeadlineExceeded)
        }),
        (
            "admitted reason terminal",
            503,
            json(&terminal_reason),
            |c| {
                matches!(
                    c,
                    ResponseClassification::TerminalReason(grax_wire::ConsumerTerminal::Reason {
                        reason: WireTerminalReason::AdministrativeTermination,
                        ..
                    })
                )
            },
        ),
        (
            "admitted clean terminal",
            503,
            json(&envelope(clean(0))),
            |c| {
                matches!(
                    c,
                    ResponseClassification::TerminalReason(
                        grax_wire::ConsumerTerminal::Clean { .. }
                    )
                )
            },
        ),
        ("malformed terminal", 504, json(&malformed_terminal), |c| {
            matches!(c, ResponseClassification::Malformed(_))
        }),
        (
            "success shape on a failure status",
            500,
            json(&response(rows_body(1))),
            |c| {
                matches!(
                    c,
                    ResponseClassification::StatusBodyMismatch { status: 500 }
                )
            },
        ),
        (
            "failure shape on a success status",
            200,
            json(&failure),
            |c| {
                matches!(
                    c,
                    ResponseClassification::StatusBodyMismatch { status: 200 }
                )
            },
        ),
        (
            "terminal shape on a success status",
            200,
            json(&terminal_error),
            |c| {
                matches!(
                    c,
                    ResponseClassification::StatusBodyMismatch { status: 200 }
                )
            },
        ),
        (
            "2xx alternate probe fails consume_json_failure",
            200,
            json(&mismatched_message_failure),
            |c| matches!(c, ResponseClassification::Malformed(_)),
        ),
        (
            "non-2xx alternate probe fails consume_json_response",
            500,
            json(&response(rows_body(5))),
            |c| matches!(c, ResponseClassification::Malformed(_)),
        ),
        (
            "malformed terminal on a success status",
            200,
            json(&malformed_terminal),
            |c| matches!(c, ResponseClassification::Malformed(_)),
        ),
        ("not json, 2xx", 200, b"not json".to_vec(), |c| {
            matches!(c, ResponseClassification::Malformed(_))
        }),
        ("not json, non-2xx", 500, b"not json".to_vec(), |c| {
            matches!(c, ResponseClassification::Malformed(_))
        }),
        ("redirect", 302, Vec::new(), |c| {
            matches!(c, ResponseClassification::Redirect { status: 302 })
        }),
    ];
    for (label, status, body, expected) in cases {
        let classified = classify_response(status, &body);
        assert!(expected(&classified), "{label}: {classified:?}");
    }

    // remote_backend.rs:1602-1612 over the terminal classifications `classify_response` produced.
    let commit_critical = envelope(WireTerminalBody::Reason {
        reason: WireTerminalReason::CommitCritical,
        stats: WireTerminalStats { rows_returned: 0 },
    });
    let route = |terminal: &WireTerminalEnvelope, mode| {
        route_terminal(classify_response(503, &json(terminal)), mode)
    };
    assert_eq!(
        route(&terminal_reason, WireExecutionMode::Read),
        Some(Err(
            "ended with terminal reason AdministrativeTermination".to_string()
        ))
    );
    assert_eq!(
        route(&commit_critical, WireExecutionMode::Write),
        Some(Ok("committed"))
    );
    assert!(matches!(
        route(&envelope(clean(0)), WireExecutionMode::Read),
        Some(Err(_))
    ));
    assert_eq!(
        route_terminal(
            ResponseClassification::Redirect { status: 302 },
            WireExecutionMode::Read
        ),
        None
    );
}

#[test]
fn terminal_fold_shapes() {
    let envelopes = [
        envelope(clean(2)),
        envelope(WireTerminalBody::Reason {
            reason: WireTerminalReason::Cancelled,
            stats: WireTerminalStats { rows_returned: 1 },
        }),
        envelope(WireTerminalBody::Error {
            code: WireErrorCode::Busy,
            message: public(WireErrorCode::Busy),
        }),
    ];
    let mut folds = Vec::new();
    for wire in envelopes {
        // §1g: `consume_proto_terminal(&proto::TerminalEnvelope)` (no consumer yet; U-57).
        let proto_envelope = proto::wire_terminal_envelope_to_proto(&wire);
        let from_proto = grax_wire::consume_proto_terminal(&proto_envelope);
        let folded = grax_wire::fold_terminal_envelope(wire);
        assert_eq!(from_proto, folded);
        // remote_backend.rs:1863-1866; the terminal is matched with `..`, as its consumers do.
        folds.push(match folded.expect("a well-formed terminal") {
            grax_wire::TerminalFoldOutcome::Failure(f) => format!("failure {:?}", f.code),
            grax_wire::TerminalFoldOutcome::Terminal(t) => match t {
                grax_wire::ConsumerTerminal::Clean { .. } => "clean".to_string(),
                grax_wire::ConsumerTerminal::Reason { reason, .. } => format!("reason {reason:?}"),
            },
        });
    }
    assert_eq!(folds, ["clean", "reason Cancelled", "failure Busy"]);
}

// ---- grax-server tests: fixture corpus, phase6 gate, bench ----------------------------------

/// `phase5_fixture_corpus.rs:234-244` and `:584-596`.
fn clean_rows(outcome: grax_wire::ReadOutcome) -> (Vec<String>, Vec<Vec<WireCell>>) {
    match outcome {
        grax_wire::ReadOutcome::Outcome {
            outcome: grax_wire::ConsumerOutcome::Rows { columns, rows, .. },
            reason: None,
            ..
        } => (columns, rows),
        other => panic!("expected a clean Rows outcome, got {other:?}"),
    }
}

/// `phase5_fixture_corpus.rs:525-528` and `:662-665`.
fn assert_missing_terminal(read: Result<grax_wire::ReadOutcome, grax_wire::ConsumerError>) {
    match read {
        Err(grax_wire::ConsumerError::MalformedReadStream {
            reason: grax_wire::ReadStreamViolation::MissingTerminal,
        }) => {}
        other => panic!("expected a malformed, missing-terminal read, got {other:?}"),
    }
}

#[test]
fn fixture_corpus_read_and_failure_shapes() {
    let expected = (vec!["n".to_string()], vec![vec![WireCell::Int(1)]]);
    let records = vec![
        ndjson_header(&["n"]),
        ndjson_row(vec![WireCell::Int(1)]),
        ndjson_terminal(1),
    ];
    let primed = records[..2].to_vec();
    let read = grax_wire::consume_json_ndjson_read(records).expect("fold a clean NDJSON stream");
    assert_eq!(clean_rows(read), expected);
    assert_missing_terminal(grax_wire::consume_json_ndjson_read(primed));

    let batches = proto_read(&[1]);
    let primed = batches[..2].to_vec();
    let read = grax_wire::consume_proto_run(&batches).expect("fold a clean gRPC read");
    assert_eq!(clean_rows(read), expected);
    assert_missing_terminal(grax_wire::consume_proto_run(&primed));

    // :263-270: a live failure and the fixture's, each folded, compared whole.
    let body = json(&WireErrorResponse {
        format_version: WireVersion::CURRENT,
        code: WireErrorCode::InvalidQuery,
        message: public(WireErrorCode::InvalidQuery),
        partial_plan: None,
    });
    let decoded = grax_wire::decode_error_response(&body).expect("decode a sanitized error");
    let failure = grax_wire::consume_json_failure(decoded).expect("fold a sanitized error");
    let expected_response = grax_wire::decode_error_response(&body).expect("decode the fixture");
    let expected_failure =
        grax_wire::consume_json_failure(expected_response).expect("fold the fixture");
    assert_eq!(failure, expected_failure);

    // :684-691: the same over protobuf.
    let details = || status_details(ErrorCode::InvalidArgument, None);
    let detail = proto::ErrorDetail::decode(details()).expect("decode a real ErrorDetail");
    let failure = grax_wire::consume_proto_failure(&detail).expect("fold a real ErrorDetail");
    let expected_detail = proto::ErrorDetail::decode(details()).expect("decode fixture");
    let expected_failure =
        grax_wire::consume_proto_failure(&expected_detail).expect("fold the fixture");
    assert_eq!(failure, expected_failure);
}

/// `phase6_gate.rs:3463-3486`, with the canonical projection reduced to the rows.
fn decode_ndjson_block(block: &str, statement: &str) -> (Vec<String>, Vec<Vec<WireCell>>) {
    let records: Vec<WireNdjsonRecord> = block
        .lines()
        .filter(|line| !line.is_empty())
        .map(|line| {
            grax_wire::from_json(line)
                .unwrap_or_else(|e| panic!("{statement}: every NDJSON line must decode, got {e:?}"))
        })
        .collect();
    match grax_wire::consume_json_ndjson_read(records) {
        Ok(grax_wire::ReadOutcome::Outcome {
            outcome:
                grax_wire::ConsumerOutcome::Rows {
                    columns,
                    rows,
                    rows_returned: _,
                },
            reason: None,
            ..
        }) => (columns, rows),
        Ok(other) => panic!("{statement}: only a clean Rows outcome, got {other:?}"),
        Err(e) => panic!("{statement}: the NDJSON stream must satisfy the grammar, got {e:?}"),
    }
}

/// `phase6_gate.rs:3796-3806`.
fn assert_violation(stream: Vec<WireNdjsonRecord>, expected: grax_wire::ReadStreamViolation) {
    match grax_wire::consume_json_ndjson_read(stream) {
        Err(grax_wire::ConsumerError::MalformedReadStream { reason }) => {
            assert_eq!(reason, expected, "wrong violation reason identified");
        }
        other => panic!("expected MalformedReadStream {{ reason: {expected:?} }}, got {other:?}"),
    }
}

#[test]
fn phase6_gate_read_stream_shapes() {
    let row = vec![WireCell::Int(1), WireCell::Str("x".to_string())];
    let block: String = [
        ndjson_header(&["a", "b"]),
        ndjson_row(row.clone()),
        ndjson_terminal(1),
    ]
    .iter()
    .map(|record| grax_wire::encode_ndjson_record(record).expect("encode"))
    .collect();
    assert_eq!(
        decode_ndjson_block(&block, "RETURN 1"),
        (vec!["a".to_string(), "b".to_string()], vec![row])
    );

    // phase6_gate.rs:3835-3902: every violation, passed by value.
    let one = || ndjson_row(vec![WireCell::Int(1)]);
    assert_violation(
        vec![ndjson_terminal(0)],
        grax_wire::ReadStreamViolation::MissingHeader,
    );
    assert_violation(
        vec![ndjson_header(&["n"]), ndjson_header(&["n"])],
        grax_wire::ReadStreamViolation::DuplicateHeader,
    );
    assert_violation(
        vec![ndjson_header(&["n"]), one()],
        grax_wire::ReadStreamViolation::MissingTerminal,
    );
    assert_violation(
        vec![ndjson_header(&["n"]), ndjson_terminal(1), one()],
        grax_wire::ReadStreamViolation::TrailingRecords,
    );
    assert_violation(
        vec![
            ndjson_header(&["n"]),
            ndjson_terminal(0),
            ndjson_terminal(0),
        ],
        grax_wire::ReadStreamViolation::TrailingRecords,
    );
    assert_violation(
        vec![
            ndjson_header(&["n"]),
            ndjson_terminal(0),
            ndjson_header(&["n"]),
        ],
        grax_wire::ReadStreamViolation::TrailingRecords,
    );
}

#[test]
fn bench_protobuf_run_shape() {
    // benches/phase5_protocol/protobuf.rs:95-122.
    let batches = proto_read(&[7]);
    let outcome =
        grax_wire::consume_proto_run(&batches).expect("the streamed response is well-formed");
    let (row_count, returned_key) = match outcome {
        grax_wire::ReadOutcome::Outcome {
            outcome:
                grax_wire::ConsumerOutcome::Rows {
                    rows,
                    rows_returned,
                    ..
                },
            reason: None,
            ..
        } => {
            assert_eq!(rows.len(), rows_returned as usize);
            match &rows[0][..] {
                [WireCell::Int(i)] => (rows.len(), *i),
                other => panic!("expected a single Int cell, got {other:?}"),
            }
        }
        other => panic!("expected a clean ConsumerOutcome::Rows, got {other:?}"),
    };
    assert_eq!((row_count, returned_key), (1, 7));
}

// ---- coverage guard ---------------------------------------------------------------------------

/// Every §1g item (criterion 1-i). Each must appear here in a value position (a call, a literal, a
/// pattern or a variant path), not only in an import, a signature or a macro body.
const ITEMS: [&str; 14] = [
    "consume_json_response",
    "consume_json_failure",
    "consume_proto_failure",
    "consume_json_ndjson_read",
    "consume_proto_run",
    "consume_proto_terminal",
    "fold_terminal_envelope",
    "ConsumerOutcome",
    "ConsumerFailure",
    "ConsumerError",
    "ConsumerTerminal",
    "TerminalFoldOutcome",
    "ReadOutcome",
    "ReadStreamViolation",
];

/// Every path segment in a value position. `use` trees and type positions are not visited, and
/// `syn` leaves macro bodies unparsed, so neither counts (W4-p8 F1).
#[derive(Default)]
struct ValueNames(BTreeSet<String>);

impl ValueNames {
    fn record(&mut self, path: &syn::Path) {
        self.0
            .extend(path.segments.iter().map(|s| s.ident.to_string()));
    }

    fn of(source: &str) -> BTreeSet<String> {
        let mut names = ValueNames::default();
        names.visit_file(&syn::parse_file(source).expect("parses"));
        names.0
    }
}

impl<'ast> Visit<'ast> for ValueNames {
    fn visit_expr_path(&mut self, node: &'ast syn::ExprPath) {
        self.record(&node.path);
        visit::visit_expr_path(self, node);
    }

    fn visit_expr_struct(&mut self, node: &'ast syn::ExprStruct) {
        self.record(&node.path);
        visit::visit_expr_struct(self, node);
    }

    fn visit_pat_struct(&mut self, node: &'ast syn::PatStruct) {
        self.record(&node.path);
        visit::visit_pat_struct(self, node);
    }

    fn visit_pat_tuple_struct(&mut self, node: &'ast syn::PatTupleStruct) {
        self.record(&node.path);
        visit::visit_pat_tuple_struct(self, node);
    }
}

fn read_crate_file(rel: &str) -> String {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(rel);
    std::fs::read_to_string(&path).unwrap_or_else(|_| panic!("read {rel}"))
}

#[test]
fn mirror_names_every_consumer_item_in_value_position() {
    let found = ValueNames::of(&read_crate_file("tests/consumer_contract_consumer.rs"));
    for name in ITEMS {
        assert!(found.contains(name), "{name} is not mirrored");
    }
}

#[test]
fn listed_items_are_exactly_the_consumer_re_exports() {
    // Under `consumer`, only plain names are understood; anything else would hide a re-export.
    fn names(tree: &syn::UseTree, under_consumer: bool, out: &mut BTreeSet<String>) {
        match tree {
            syn::UseTree::Path(path) if under_consumer => {
                panic!("nested path `{}` under consumer", path.ident)
            }
            syn::UseTree::Path(path) => names(&path.tree, path.ident == "consumer", out),
            syn::UseTree::Group(group) => {
                for tree in &group.items {
                    names(tree, under_consumer, out);
                }
            }
            syn::UseTree::Name(name) if under_consumer => {
                out.insert(name.ident.to_string());
            }
            syn::UseTree::Rename(rename) if under_consumer => {
                panic!("renamed re-export `{}` under consumer", rename.ident)
            }
            syn::UseTree::Glob(_) if under_consumer => panic!("glob re-export under consumer"),
            _ => {}
        }
    }
    let lib = syn::parse_file(&read_crate_file("src/lib.rs")).expect("parses");
    let mut exported = BTreeSet::new();
    for item in &lib.items {
        if let syn::Item::Use(item) = item {
            if matches!(item.vis, syn::Visibility::Public(_)) {
                names(&item.tree, false, &mut exported);
            }
        }
    }
    let listed: BTreeSet<String> = ITEMS.iter().map(|name| (*name).to_owned()).collect();
    assert_eq!(listed, exported);
}

#[test]
fn value_position_collector_self_test() {
    let found = ValueNames::of(
        "use grax_wire::Imported;\n\
         fn f(_: TypeOnly) -> Result<(), AlsoType> { assert!(InMacro(1)); Ok(()) }\n\
         fn g(o: Outcome) {\n\
             called(1);\n\
             let _ = Literal { a: 1 };\n\
             let Tuple(_) = o;\n\
             let _ = Enum::Unit;\n\
         }\n",
    );
    for absent in ["Imported", "TypeOnly", "AlsoType", "InMacro", "Outcome"] {
        assert!(!found.contains(absent), "{absent} must not count");
    }
    for present in ["called", "Literal", "Tuple", "Enum", "Unit"] {
        assert!(found.contains(present), "{present} must count");
    }
}
