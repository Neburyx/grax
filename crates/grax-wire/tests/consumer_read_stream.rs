//! W5 criteria 3b and 3c: the read-stream grammar over NDJSON records and protobuf `Run` frames.
//! One logical case table runs on both encodings, each against one explicit expectation, so the
//! two encodings are held to the same grammar.

use grax_wire::WIRE_VERSION;
use std::collections::BTreeMap;

use grax_core::{DatabaseId, EdgeId, NodeId};
use grax_wire::proto::{self, row_batch::Body as Frame, terminal_envelope};
use grax_wire::{
    consume_json_ndjson_read, consume_proto_run, consume_proto_terminal, ConsumerError,
    ConsumerFailure, ConsumerOutcome, ReadOutcome, ReadStreamViolation, WireCell,
    WireEffectiveDeadline, WireError, WireErrorCode, WireNdjsonHeader, WireNdjsonRecord,
    WireNdjsonRow, WirePath, WireQueryHandle, WireResponseBody, WireTerminalBody,
    WireTerminalEnvelope, WireTerminalReason, WireTerminalStats, WireVersion, MAX_NESTING_DEPTH,
    MAX_VALUE_BYTES,
};

const REASONS: [WireTerminalReason; 5] = [
    WireTerminalReason::Deadline,
    WireTerminalReason::Cancelled,
    WireTerminalReason::Disconnect,
    WireTerminalReason::AdministrativeTermination,
    WireTerminalReason::CommitCritical,
];

type Expected = Result<ReadOutcome, ConsumerError>;

/// One record of a logical read stream.
#[derive(Clone)]
enum Step {
    /// A header at a given `format_version` (the `RowBatch.format_version` on protobuf).
    Header(u32, Vec<String>),
    Row(Vec<WireCell>),
    Terminal(WireTerminalEnvelope),
}

fn ndjson(steps: &[Step]) -> Vec<WireNdjsonRecord> {
    steps
        .iter()
        .map(|step| match step {
            Step::Header(version, columns) => WireNdjsonRecord::Header(WireNdjsonHeader {
                format_version: WireVersion(*version),
                columns: columns.clone(),
            }),
            Step::Row(values) => WireNdjsonRecord::Row(WireNdjsonRow {
                values: values.clone(),
            }),
            Step::Terminal(envelope) => WireNdjsonRecord::Terminal(envelope.clone()),
        })
        .collect()
}

fn batch(body: Frame) -> proto::RowBatch {
    proto::RowBatch {
        format_version: WIRE_VERSION.0,
        handle: None,
        body: Some(body),
    }
}

fn proto_row(values: &[WireCell]) -> proto::Row {
    proto::Row {
        values: values.iter().map(proto::wire_cell_to_value).collect(),
    }
}

/// One `Rows` frame per row; the terminal sits in the frame as `grpc.rs:409-415` puts it, with the
/// envelope's own version kept.
fn frames(steps: &[Step]) -> Vec<proto::RowBatch> {
    steps
        .iter()
        .map(|step| match step {
            Step::Header(version, columns) => proto::RowBatch {
                format_version: *version,
                ..batch(Frame::Header(proto::RunHeader {
                    columns: columns.clone(),
                }))
            },
            Step::Row(values) => batch(Frame::Rows(proto::Rows {
                rows: vec![proto_row(values)],
            })),
            Step::Terminal(envelope) => {
                let mut terminal = proto::wire_terminal_envelope_to_proto(envelope);
                terminal.format_version = envelope.format_version.0;
                batch(Frame::Terminal(terminal))
            }
        })
        .collect()
}

fn columns(names: &[&str]) -> Vec<String> {
    names.iter().map(|n| (*n).to_owned()).collect()
}

fn header(names: &[&str]) -> Step {
    Step::Header(WIRE_VERSION.0, columns(names))
}

fn row(values: Vec<WireCell>) -> Step {
    Step::Row(values)
}

fn handle() -> Option<WireQueryHandle> {
    Some(WireQueryHandle::from_bytes([5; 16]))
}

fn deadline() -> Option<WireEffectiveDeadline> {
    Some(WireEffectiveDeadline {
        timeout_ms: 250,
        clamped: true,
    })
}

fn envelope(
    body: WireTerminalBody,
    handle: Option<WireQueryHandle>,
    effective_deadline: Option<WireEffectiveDeadline>,
) -> WireTerminalEnvelope {
    WireTerminalEnvelope {
        format_version: WireVersion::CURRENT,
        handle,
        effective_deadline,
        body,
    }
}

fn clean(rows_returned: u64) -> WireTerminalBody {
    WireTerminalBody::Clean {
        stats: WireTerminalStats { rows_returned },
    }
}

fn reason(reason: WireTerminalReason, rows_returned: u64) -> WireTerminalBody {
    WireTerminalBody::Reason {
        reason,
        stats: WireTerminalStats { rows_returned },
    }
}

fn error(code: WireErrorCode, message: &str) -> WireTerminalBody {
    WireTerminalBody::Error {
        code,
        message: message.to_owned(),
    }
}

fn public(code: WireErrorCode) -> String {
    grax_core::ErrorCode::from(code).public_message().to_owned()
}

fn terminal(body: WireTerminalBody) -> Step {
    Step::Terminal(envelope(body, None, None))
}

fn rows_outcome(
    names: &[&str],
    rows: Vec<Vec<WireCell>>,
    reason: Option<WireTerminalReason>,
    handle: Option<WireQueryHandle>,
    effective_deadline: Option<WireEffectiveDeadline>,
) -> Expected {
    Ok(ReadOutcome::Outcome {
        outcome: ConsumerOutcome::Rows {
            columns: columns(names),
            rows_returned: rows.len() as u64,
            rows,
        },
        reason,
        handle,
        effective_deadline,
    })
}

fn violation(reason: ReadStreamViolation) -> Expected {
    Err(ConsumerError::MalformedReadStream { reason })
}

fn sample_rows() -> Vec<Vec<WireCell>> {
    let map = BTreeMap::from([("k".to_owned(), WireCell::Float(1.5))]);
    vec![
        vec![WireCell::Int(1), WireCell::Str("a".to_owned())],
        vec![WireCell::Null, WireCell::List(vec![WireCell::Map(map)])],
    ]
}

/// The shared table: every case with its one expected result.
fn cases() -> Vec<(String, Vec<Step>, Expected)> {
    use ReadStreamViolation::*;
    let ab = || header(&["a", "b"]);
    let data = || sample_rows().into_iter().map(row).collect::<Vec<_>>();
    let mut cases = vec![
        (
            "header with no rows".to_owned(),
            vec![header(&["n"]), terminal(clean(0))],
            rows_outcome(&["n"], vec![], None, None, None),
        ),
        ("empty stream".to_owned(), vec![], violation(MissingHeader)),
        (
            "phase6_gate: missing header".to_owned(),
            vec![terminal(clean(0))],
            violation(MissingHeader),
        ),
        (
            "row before the header".to_owned(),
            vec![row(vec![WireCell::Int(1)]), header(&["n"])],
            violation(MissingHeader),
        ),
        (
            "phase6_gate: duplicate header".to_owned(),
            vec![header(&["n"]), header(&["n"])],
            violation(DuplicateHeader),
        ),
        (
            "phase6_gate: missing terminal".to_owned(),
            vec![header(&["n"]), row(vec![WireCell::Int(1)])],
            violation(MissingTerminal),
        ),
        (
            "header only".to_owned(),
            vec![header(&["n"])],
            violation(MissingTerminal),
        ),
        (
            "phase6_gate: reordered terminal".to_owned(),
            vec![
                header(&["n"]),
                terminal(clean(1)),
                row(vec![WireCell::Int(1)]),
            ],
            violation(TrailingRecords),
        ),
        (
            "phase6_gate: duplicate terminal".to_owned(),
            vec![header(&["n"]), terminal(clean(0)), terminal(clean(0))],
            violation(TrailingRecords),
        ),
        (
            "phase6_gate: header after the terminal".to_owned(),
            vec![header(&["n"]), terminal(clean(0)), header(&["n"])],
            violation(TrailingRecords),
        ),
        (
            "a second terminal after an Error".to_owned(),
            vec![
                header(&["n"]),
                terminal(error(WireErrorCode::Busy, &public(WireErrorCode::Busy))),
                terminal(clean(0)),
            ],
            violation(TrailingRecords),
        ),
        (
            "row count over the rows (Clean)".to_owned(),
            vec![
                header(&["n"]),
                row(vec![WireCell::Int(1)]),
                terminal(clean(3)),
            ],
            Err(ConsumerError::RowCountMismatch {
                declared: 3,
                actual: 1,
            }),
        ),
        (
            "row count under the rows (Reason)".to_owned(),
            [
                vec![ab()],
                data(),
                vec![terminal(reason(WireTerminalReason::Deadline, 0))],
            ]
            .concat(),
            Err(ConsumerError::RowCountMismatch {
                declared: 0,
                actual: 2,
            }),
        ),
        (
            "short first row".to_owned(),
            vec![ab(), row(vec![WireCell::Int(1)]), terminal(clean(1))],
            Err(ConsumerError::RowWidthMismatch {
                row: 0,
                expected: 2,
                actual: 1,
            }),
        ),
        (
            "long second row, before an Error terminal".to_owned(),
            [
                vec![ab()],
                data()[..1].to_vec(),
                vec![row(vec![WireCell::Null; 3])],
                vec![terminal(error(
                    WireErrorCode::Busy,
                    &public(WireErrorCode::Busy),
                ))],
            ]
            .concat(),
            Err(ConsumerError::RowWidthMismatch {
                row: 1,
                expected: 2,
                actual: 3,
            }),
        ),
        (
            "non-canonical Error message".to_owned(),
            vec![
                header(&["n"]),
                terminal(error(WireErrorCode::DeadlineExceeded, "not canonical")),
            ],
            Err(ConsumerError::NonCanonicalFailureMessage {
                code: WireErrorCode::DeadlineExceeded,
            }),
        ),
        (
            "unsupported header version once the header is legal".to_owned(),
            vec![
                Step::Header(WIRE_VERSION.0 + 1, columns(&["n"])),
                terminal(clean(0)),
            ],
            Err(ConsumerError::UnsupportedVersion),
        ),
        (
            "unsupported header version in a duplicate position".to_owned(),
            vec![
                header(&["n"]),
                Step::Header(WIRE_VERSION.0 + 1, columns(&["n"])),
            ],
            violation(DuplicateHeader),
        ),
        (
            "unsupported header version after the terminal".to_owned(),
            vec![
                header(&["n"]),
                terminal(clean(0)),
                Step::Header(9, columns(&["n"])),
            ],
            violation(TrailingRecords),
        ),
        (
            "unsupported terminal version".to_owned(),
            vec![
                header(&["n"]),
                Step::Terminal(WireTerminalEnvelope {
                    format_version: WireVersion(WIRE_VERSION.0 + 1),
                    ..envelope(clean(0), None, None)
                }),
            ],
            Err(ConsumerError::UnsupportedVersion),
        ),
    ];
    // Every arm, with handle and deadline each present or absent.
    for (with_handle, with_deadline) in [(false, false), (true, false), (false, true), (true, true)]
    {
        let h = if with_handle { handle() } else { None };
        let d = if with_deadline { deadline() } else { None };
        let tag = format!("handle {with_handle}, deadline {with_deadline}");
        cases.push((
            format!("rows and Clean, {tag}"),
            [
                vec![ab()],
                data(),
                vec![Step::Terminal(envelope(clean(2), h.clone(), d))],
            ]
            .concat(),
            rows_outcome(&["a", "b"], sample_rows(), None, h.clone(), d),
        ));
        for r in REASONS {
            cases.push((
                format!("rows and {r:?}, {tag}"),
                [
                    vec![ab()],
                    data(),
                    vec![Step::Terminal(envelope(reason(r, 2), h.clone(), d))],
                ]
                .concat(),
                rows_outcome(&["a", "b"], sample_rows(), Some(r), h.clone(), d),
            ));
        }
        let code = WireErrorCode::ResourceLimit;
        cases.push((
            format!("rows and Error, {tag}"),
            [
                vec![ab()],
                data(),
                vec![Step::Terminal(envelope(
                    error(code, &public(code)),
                    h.clone(),
                    d,
                ))],
            ]
            .concat(),
            Ok(ReadOutcome::Failure {
                failure: ConsumerFailure {
                    code,
                    message: public(code),
                    partial_plan: None,
                },
                handle: h,
                effective_deadline: d,
            }),
        ));
    }
    cases
}

#[test]
fn shared_cases_fold_identically_on_ndjson_and_protobuf() {
    let cases = cases();
    assert!(cases.len() >= 45);
    for (name, steps, expected) in cases {
        assert_eq!(
            consume_json_ndjson_read(ndjson(&steps)),
            expected,
            "NDJSON: {name}"
        );
        assert_eq!(
            consume_proto_run(&frames(&steps)),
            expected,
            "protobuf: {name}"
        );
    }
}

fn bad_path() -> WireCell {
    WireCell::Path(WirePath {
        db: DatabaseId(1),
        nodes: vec![NodeId(1)],
        edges: vec![EdgeId(1)],
    })
}

fn deep_cell() -> WireCell {
    (0..=MAX_NESTING_DEPTH).fold(WireCell::Int(0), |cell, _| WireCell::List(vec![cell]))
}

#[test]
fn ndjson_rows_get_the_json_cell_checks() {
    let read = |cells: Vec<WireCell>, width: usize| {
        let names: Vec<String> = (0..width).map(|i| format!("c{i}")).collect();
        consume_json_ndjson_read(ndjson(&[
            Step::Header(WIRE_VERSION.0, names),
            row(cells),
            terminal(clean(1)),
        ]))
    };
    let invalid = |e| Err(ConsumerError::InvalidPayload(e));
    let oversize = WireCell::Str("x".repeat(MAX_VALUE_BYTES - 1));
    assert_eq!(read(vec![oversize], 1), invalid(WireError::ValueTooLarge));
    let at_cap = WireCell::Str("x".repeat(MAX_VALUE_BYTES - 2));
    assert!(read(vec![at_cap], 1).is_ok());
    assert_eq!(read(vec![bad_path()], 1), invalid(WireError::InvalidEntity));
    assert_eq!(
        read(vec![deep_cell()], 1),
        invalid(WireError::NestingTooDeep)
    );
    // Cells are checked before the row's width.
    assert_eq!(
        read(vec![WireCell::Int(1), bad_path()], 5),
        invalid(WireError::InvalidEntity)
    );
}

#[test]
fn ndjson_records_after_the_terminal_are_trailing_whatever_they_hold() {
    let after =
        |step: Step| consume_json_ndjson_read(ndjson(&[header(&["n"]), terminal(clean(0)), step]));
    let trailing = violation(ReadStreamViolation::TrailingRecords);
    assert_eq!(after(row(vec![bad_path()])), trailing);
    assert_eq!(after(row(vec![])), trailing);
    assert_eq!(after(Step::Header(0, vec![])), trailing);
    assert_eq!(
        after(Step::Terminal(WireTerminalEnvelope {
            format_version: WireVersion(7),
            ..envelope(error(WireErrorCode::Busy, "bad"), None, None)
        })),
        trailing
    );
}

#[test]
fn truncated_ndjson_stream_is_missing_its_terminal() {
    // phase5_fixture_corpus.rs:510-528.
    let records = vec![
        WireNdjsonRecord::Header(WireNdjsonHeader {
            format_version: WireVersion::CURRENT,
            columns: vec!["name".to_owned()],
        }),
        WireNdjsonRecord::Row(WireNdjsonRow {
            values: vec![WireCell::Str("a".to_owned())],
        }),
    ];
    match consume_json_ndjson_read(records) {
        Err(ConsumerError::MalformedReadStream {
            reason: ReadStreamViolation::MissingTerminal,
        }) => {}
        other => panic!("expected MissingTerminal, got {other:?}"),
    }
}

fn header_frame() -> proto::RowBatch {
    batch(Frame::Header(proto::RunHeader {
        columns: columns(&["n"]),
    }))
}

fn rows_frame(rows: &[Vec<WireCell>]) -> proto::RowBatch {
    batch(Frame::Rows(proto::Rows {
        rows: rows.iter().map(|r| proto_row(r)).collect(),
    }))
}

fn clean_frame(rows_returned: u64) -> proto::RowBatch {
    batch(Frame::Terminal(proto::wire_terminal_envelope_to_proto(
        &envelope(clean(rows_returned), handle(), None),
    )))
}

fn bodyless() -> proto::RowBatch {
    proto::RowBatch {
        format_version: WIRE_VERSION.0,
        handle: None,
        body: None,
    }
}

fn bad_handle() -> Option<proto::QueryHandle> {
    Some(proto::QueryHandle {
        value: "not a handle".to_owned(),
    })
}

#[test]
fn bodyless_frames_are_rejected_first() {
    let rejected = Err(ConsumerError::InvalidPayload(WireError::InvalidEnvelope));
    let one = || rows_frame(&[vec![WireCell::Int(1)]]);
    for stream in [
        vec![bodyless()],
        vec![bodyless(), header_frame(), clean_frame(0)],
        vec![header_frame(), bodyless(), one(), clean_frame(1)],
        vec![header_frame(), one(), bodyless()],
        vec![header_frame(), one(), clean_frame(1), bodyless()],
        vec![proto::RowBatch {
            format_version: WIRE_VERSION.0 + 1,
            handle: bad_handle(),
            body: None,
        }],
    ] {
        assert_eq!(consume_proto_run(&stream), rejected);
    }
}

#[test]
fn proto_frame_checks_run_version_then_handle_then_content() {
    let with = |frame: proto::RowBatch, version: u32, handle: Option<proto::QueryHandle>| {
        proto::RowBatch {
            format_version: version,
            handle,
            ..frame
        }
    };
    let one = || rows_frame(&[vec![WireCell::Int(1)]]);
    let unsupported = Err(ConsumerError::UnsupportedVersion);
    let bad = Err(ConsumerError::InvalidPayload(WireError::InvalidQueryHandle));
    // The version, on every position.
    for version in [0, 1, WIRE_VERSION.0 - 1, WIRE_VERSION.0 + 1, u32::MAX] {
        assert_eq!(
            consume_proto_run(&[with(header_frame(), version, None), one(), clean_frame(1)]),
            unsupported
        );
        assert_eq!(
            consume_proto_run(&[header_frame(), with(one(), version, None), clean_frame(1)]),
            unsupported
        );
        assert_eq!(
            consume_proto_run(&[header_frame(), one(), with(clean_frame(1), version, None)]),
            unsupported
        );
        // Position outranks the version.
        assert_eq!(
            consume_proto_run(&[header_frame(), with(header_frame(), version, None)]),
            violation(ReadStreamViolation::DuplicateHeader)
        );
        // The version outranks the handle.
        assert_eq!(
            consume_proto_run(&[with(header_frame(), version, bad_handle())]),
            unsupported
        );
    }
    // A non-canonical outer handle, on every position.
    assert_eq!(
        consume_proto_run(&[with(header_frame(), WIRE_VERSION.0, bad_handle())]),
        bad
    );
    assert_eq!(
        consume_proto_run(&[
            header_frame(),
            with(one(), WIRE_VERSION.0, bad_handle()),
            clean_frame(1)
        ]),
        bad
    );
    assert_eq!(
        consume_proto_run(&[
            header_frame(),
            one(),
            with(clean_frame(1), WIRE_VERSION.0, bad_handle())
        ]),
        bad
    );
    // The handle outranks content: a bad cell and a malformed embedded terminal.
    let bad_cell = batch(Frame::Rows(proto::Rows {
        rows: vec![proto::Row {
            values: vec![proto::Value { kind: None }],
        }],
    }));
    assert_eq!(
        consume_proto_run(&[header_frame(), with(bad_cell, WIRE_VERSION.0, bad_handle())]),
        bad
    );
    let bodyless_terminal = batch(Frame::Terminal(proto::TerminalEnvelope::default()));
    assert_eq!(
        consume_proto_run(&[
            header_frame(),
            with(bodyless_terminal, WIRE_VERSION.0, bad_handle())
        ]),
        bad
    );
    // A canonical outer handle passes on every frame and is never the reported handle.
    let other = Some(proto::wire_query_handle_to_proto(
        &WireQueryHandle::from_bytes([8; 16]),
    ));
    let terminal = proto::wire_terminal_envelope_to_proto(&envelope(clean(1), None, None));
    assert_eq!(
        consume_proto_run(&[
            with(header_frame(), WIRE_VERSION.0, other.clone()),
            with(one(), WIRE_VERSION.0, other.clone()),
            with(batch(Frame::Terminal(terminal)), WIRE_VERSION.0, other),
        ]),
        rows_outcome(&["n"], vec![vec![WireCell::Int(1)]], None, None, None)
    );
}

#[test]
fn proto_rows_frames_convert_their_cells() {
    let run = |frames: Vec<proto::RowBatch>| consume_proto_run(&frames);
    let n = |i| vec![WireCell::Int(i)];
    // Multi-row frames and an empty frame; the count spans frames.
    assert_eq!(
        run(vec![
            header_frame(),
            rows_frame(&[n(1), n(2)]),
            rows_frame(&[]),
            rows_frame(&[n(3)]),
            clean_frame(3),
        ]),
        rows_outcome(&["n"], vec![n(1), n(2), n(3)], None, handle(), None)
    );
    assert_eq!(
        run(vec![header_frame(), rows_frame(&[]), clean_frame(0)]),
        rows_outcome(&["n"], vec![], None, handle(), None)
    );
    // The row index counts the whole stream.
    assert_eq!(
        run(vec![
            header_frame(),
            rows_frame(&[n(1), n(2)]),
            rows_frame(&[n(3), vec![]]),
            clean_frame(4),
        ]),
        Err(ConsumerError::RowWidthMismatch {
            row: 3,
            expected: 1,
            actual: 0,
        })
    );
    // Cells go through row_to_wire_cells: a missing kind, an invalid path.
    let missing_kind = batch(Frame::Rows(proto::Rows {
        rows: vec![proto::Row {
            values: vec![proto::Value { kind: None }],
        }],
    }));
    assert_eq!(
        run(vec![header_frame(), missing_kind, clean_frame(1)]),
        Err(ConsumerError::InvalidPayload(WireError::InvalidEnvelope))
    );
    assert_eq!(
        run(vec![
            header_frame(),
            rows_frame(&[vec![bad_path()]]),
            clean_frame(1)
        ]),
        Err(ConsumerError::InvalidPayload(WireError::InvalidEntity))
    );
}

#[test]
fn malformed_embedded_terminal_maps_as_consume_proto_terminal() {
    let stats = Some(proto::TerminalStats { rows_returned: 0 });
    let base = proto::wire_terminal_envelope_to_proto(&envelope(clean(0), None, None));
    let faults = [
        proto::TerminalEnvelope {
            body: None,
            ..base.clone()
        },
        proto::TerminalEnvelope {
            format_version: WIRE_VERSION.0 + 1,
            ..base.clone()
        },
        proto::TerminalEnvelope {
            handle: bad_handle(),
            ..base.clone()
        },
        proto::TerminalEnvelope {
            body: Some(terminal_envelope::Body::Reason(proto::TerminalReasonBody {
                reason: 0,
                stats,
            })),
            ..base.clone()
        },
        proto::TerminalEnvelope {
            body: Some(terminal_envelope::Body::Reason(proto::TerminalReasonBody {
                reason: 1,
                stats: None,
            })),
            ..base.clone()
        },
        proto::TerminalEnvelope {
            body: Some(terminal_envelope::Body::Error(proto::TerminalError {
                code: 41,
                message: String::new(),
            })),
            ..base.clone()
        },
        proto::TerminalEnvelope {
            body: Some(terminal_envelope::Body::Error(proto::TerminalError {
                code: i32::from(proto::wire_error_code_to_proto(WireErrorCode::Busy)),
                message: "not canonical".to_owned(),
            })),
            ..base
        },
    ];
    for t in faults {
        let expected = consume_proto_terminal(&t).unwrap_err();
        assert_eq!(
            consume_proto_run(&[header_frame(), batch(Frame::Terminal(t))]),
            Err(expected)
        );
    }
    // Including the version fault, which is ConsumerError::UnsupportedVersion on both.
    let mut next = proto::wire_terminal_envelope_to_proto(&envelope(clean(0), None, None));
    next.format_version = WIRE_VERSION.0 + 1;
    assert_eq!(
        consume_proto_run(&[header_frame(), batch(Frame::Terminal(next))]),
        Err(ConsumerError::UnsupportedVersion)
    );
}

/// A unary frame alongside any read frame, in any position, is `UnexpectedRowBatch`. A sole unary
/// frame folds (W5-7; `consumer_unary.rs`).
#[test]
fn proto_unary_frames_inside_a_read_stream_are_unexpected() {
    let unary = |body: WireResponseBody| proto::wire_body_to_terminal_row_batch(&body);
    let units = [
        unary(WireResponseBody::Committed),
        unary(WireResponseBody::Write {
            columns: columns(&["n"]),
            rows: vec![vec![WireCell::Int(1)]],
            stats: grax_wire::WireStats { rows_returned: 1 },
        }),
        unary(WireResponseBody::Ddl {
            job_id: 1,
            index_id: 2,
            generation: 3,
            state: grax_wire::WireIndexJobState::Online,
        }),
        unary(WireResponseBody::Plan {
            plan: grax_wire::WirePlanDocument { segments: vec![] },
        }),
    ];
    let unexpected = Err(ConsumerError::UnexpectedRowBatch);
    for u in units {
        assert_eq!(consume_proto_run(&[header_frame(), u.clone()]), unexpected);
        assert_eq!(
            consume_proto_run(&[header_frame(), clean_frame(0), u.clone()]),
            unexpected
        );
        assert_eq!(
            consume_proto_run(&[u, header_frame(), clean_frame(0)]),
            unexpected
        );
    }
}

#[test]
fn grpc_built_streams_fold_as_the_consumers_expect() {
    // grpc.rs:383-415: the header and terminal carry no outer handle; the terminal envelope does.
    let names = columns(&["name"]);
    let query_handle = WireQueryHandle::from_bytes([3; 16]);
    let header = batch(Frame::Header(proto::RunHeader {
        columns: names.clone(),
    }));
    let cells = vec![
        vec![WireCell::Str("a".to_owned())],
        vec![WireCell::Str("b".to_owned())],
    ];
    let rows = batch(Frame::Rows(proto::Rows {
        rows: cells
            .iter()
            .map(|row| proto::Row {
                values: row
                    .iter()
                    .map(|cell| proto::wire_cell_to_checked_value(cell).unwrap())
                    .collect(),
            })
            .collect(),
    }));
    let complete = batch(Frame::Terminal(proto::TerminalEnvelope {
        format_version: WIRE_VERSION.0,
        handle: Some(proto::wire_query_handle_to_proto(&query_handle)),
        effective_deadline: deadline()
            .as_ref()
            .map(proto::wire_effective_deadline_to_proto),
        body: Some(terminal_envelope::Body::Clean(proto::TerminalStats {
            rows_returned: 2,
        })),
    }));
    let batches = vec![header.clone(), rows.clone(), complete];
    // phase5_fixture_corpus.rs:584-596.
    match consume_proto_run(&batches) {
        Ok(ReadOutcome::Outcome {
            outcome: ConsumerOutcome::Rows { columns, rows, .. },
            reason: None,
            ..
        }) => {
            assert_eq!(columns, names);
            assert_eq!(rows, cells);
        }
        other => panic!("expected a clean Rows outcome, got {other:?}"),
    }
    // benches/phase5_protocol/protobuf.rs:95-122, with the handle and deadline carried.
    match consume_proto_run(&batches).unwrap() {
        ReadOutcome::Outcome {
            outcome:
                ConsumerOutcome::Rows {
                    rows,
                    rows_returned,
                    ..
                },
            reason: None,
            handle,
            effective_deadline,
        } => {
            assert_eq!(rows.len(), rows_returned as usize);
            assert_eq!(handle, Some(query_handle));
            assert_eq!(effective_deadline, deadline());
        }
        other => panic!("expected a clean Rows outcome, got {other:?}"),
    }
    // phase5_fixture_corpus.rs:662-665: a stream cut after its rows.
    assert_eq!(
        consume_proto_run(&[header, rows]),
        violation(ReadStreamViolation::MissingTerminal)
    );
}
