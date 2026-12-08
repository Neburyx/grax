//! The golden harness over `all_cases()` (division `W6b-division.md`, criterion 1; the binary name is
//! pinned by `grax-server/tests/phase5_fixture_corpus.rs:11-13`). Criterion 1a (story W6b-1): every
//! valid JSON case and `.ndjson` stream round-trips through its canonical decoder, and every
//! `.ndjson` case is a Control stream of more than one record. Criterion 1b (story W6b-2): every
//! valid `.pb` round-trips through its converters.

use grax_wire::fixtures::{all_cases, FixtureCase, FixtureEncoding, FixtureFamily};
use grax_wire::proto::{
    self, row_batch, CancelRequest, CancelResponse, CapabilityAdvertisement, EffectiveDeadline,
    ErrorDetail, HealthResponse, QueryHandle, RowBatch, RunRequest, SchemaResponse,
    TerminalEnvelope,
};
use grax_wire::{
    consume_json_ndjson_read, consume_proto_failure, consume_proto_run, decode_cancel_request,
    decode_error_response, decode_health_response, decode_index_ddl_request, decode_index_job,
    decode_index_list, decode_request, decode_response, decode_schema_response,
    decode_terminal_envelope, encode_ndjson_record, from_json, to_json, WireCancelResponse,
    WireCapabilityAdvertisement, WireCell, WireEffectiveDeadline, WireError, WireNdjsonRecord,
    WireQueryHandle, WireRequestedDeadline, WireValue,
};
use prost::Message;

// ---- the case classifier (division §3.2) -------------------------------------------------------

/// Copied from `tests/fixture_producer.rs:29-43` (division §3.1 copy rule).
fn family_str(family: FixtureFamily) -> &'static str {
    match family {
        FixtureFamily::Request => "request",
        FixtureFamily::Value => "value",
        FixtureFamily::Cell => "cell",
        FixtureFamily::Control => "control",
        FixtureFamily::Response => "response",
        FixtureFamily::Ndjson => "ndjson",
        FixtureFamily::Error => "error",
        FixtureFamily::Health => "health",
        FixtureFamily::Admin => "admin",
    }
}

/// The case's name: its id without the family prefix or the `.protobuf` suffix.
fn name(case: &FixtureCase) -> &str {
    let id = case.id.as_str();
    let base = id.strip_suffix(".protobuf").unwrap_or(id);
    base.strip_prefix(family_str(case.family))
        .and_then(|rest| rest.strip_prefix('.'))
        .unwrap_or_else(|| panic!("{id}: not in its family"))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Class {
    ValidJson,
    ValidProtobuf,
    Invalid,
}

/// By id, independently of the producer: the refusals, unsupported-version rewrites,
/// non-canonical spellings and one-over bounds are invalid (criterion 1c); the rest by encoding.
fn class(case: &FixtureCase) -> Class {
    let id = case.id.as_str();
    let invalid = [
        "value.refuse_",
        "control.unsupported_version_",
        "control.non_canonical_",
    ]
    .iter()
    .any(|prefix| id.starts_with(prefix))
        || (id.starts_with("control.bound_") && name(case).ends_with("_one_over"));
    match (invalid, case.encoding) {
        (true, _) => Class::Invalid,
        (false, FixtureEncoding::Json) => Class::ValidJson,
        (false, FixtureEncoding::Protobuf) => Class::ValidProtobuf,
    }
}

fn text(bytes: &[u8]) -> &str {
    std::str::from_utf8(bytes).unwrap_or_else(|error| panic!("not UTF-8: {error}"))
}

// ---- 1a: valid JSON cases (story W6b-1) --------------------------------------------------------

/// Decodes a document and re-encodes it with `to_json`.
type JsonRoundTrip = fn(&[u8]) -> Result<String, WireError>;

/// The JSON column of division §3.3.
fn json_round_trip(case: &FixtureCase) -> JsonRoundTrip {
    use FixtureFamily::{Admin, Cell, Control, Error, Health, Ndjson, Request, Response, Value};
    match (case.family, name(case)) {
        (Request, _) => |b| to_json(&decode_request(b)?),
        (Value, _) => |b| to_json(&from_json::<WireValue>(text(b))?),
        (Cell, _) | (Control, "bound_cell_depth_exact") => {
            |b| to_json(&from_json::<WireCell>(text(b))?)
        }
        (Error, _) => |b| to_json(&decode_error_response(b)?),
        (Response, _) => |b| to_json(&decode_response(b)?),
        (Ndjson, _) => |b| to_json(&from_json::<WireNdjsonRecord>(text(b))?),
        (Health, _) => |b| to_json(&decode_health_response(b)?),
        (Admin, "index_ddl_request") => |b| to_json(&decode_index_ddl_request(b)?),
        (Admin, "index_job") => |b| to_json(&decode_index_job(b)?),
        (Admin, "index_list") => |b| to_json(&decode_index_list(b)?),
        (Admin, "schema") => |b| to_json(&decode_schema_response(b)?),
        (Control, "query_handle") => |b| to_json(&from_json::<WireQueryHandle>(text(b))?),
        (Control, "cancel_request") => |b| to_json(&decode_cancel_request(b)?),
        // No strict JSON decoder exists (U-62).
        (Control, "cancel_response") => |b| to_json(&from_json::<WireCancelResponse>(text(b))?),
        (Control, "deadline_requested") => {
            |b| to_json(&from_json::<WireRequestedDeadline>(text(b))?)
        }
        (Control, "deadline_effective" | "deadline_clamped") => {
            |b| to_json(&from_json::<WireEffectiveDeadline>(text(b))?)
        }
        // `exact` is decoded as accepted (U-61).
        (Control, "capability_advertisement" | "bound_capability_entries_exact") => {
            |b| to_json(&from_json::<WireCapabilityAdvertisement>(text(b))?)
        }
        (Control, terminal) if terminal.starts_with("terminal_") => {
            |b| to_json(&decode_terminal_envelope(b)?)
        }
        _ => panic!("{}: no JSON decoder", case.id),
    }
}

fn is_stream(case: &FixtureCase) -> bool {
    case.path.ends_with(".ndjson")
}

#[test]
fn valid_json_cases_round_trip_through_their_canonical_decoders() {
    let mut count = 0;
    for case in all_cases() {
        if class(&case) != Class::ValidJson || is_stream(&case) {
            continue;
        }
        let encoded = json_round_trip(&case)(&case.bytes)
            .unwrap_or_else(|error| panic!("{}: {error}", case.id));
        assert!(
            encoded.as_bytes() == case.bytes,
            "{}: re-encoded {} bytes against {}",
            case.id,
            encoded.len(),
            case.bytes.len()
        );
        count += 1;
    }
    // Division F2: 104 valid JSON cases, 8 of them streams.
    assert_eq!(count, 96);
}

/// One record per newline-terminated line.
fn stream_records(case: &FixtureCase) -> Vec<WireNdjsonRecord> {
    text(&case.bytes)
        .split_inclusive('\n')
        .map(|line| from_json(line).unwrap_or_else(|error| panic!("{}: {error}", case.id)))
        .collect()
}

#[test]
fn ndjson_streams_round_trip_record_by_record_and_fold() {
    let mut count = 0;
    for case in all_cases() {
        if class(&case) != Class::ValidJson || !is_stream(&case) {
            continue;
        }
        let records = stream_records(&case);
        let encoded: String = records
            .iter()
            .map(|record| {
                encode_ndjson_record(record).unwrap_or_else(|error| panic!("{}: {error}", case.id))
            })
            .collect();
        assert_eq!(encoded, text(&case.bytes), "{}", case.id);
        if let Err(error) = consume_json_ndjson_read(records) {
            panic!("{}: does not fold: {error:?}", case.id);
        }
        count += 1;
    }
    assert_eq!(count, 8);
}

/// W6a holistic note 3: a `.ndjson` case is a Control JSON stream of more than one record.
fn ndjson_violation(case: &FixtureCase) -> Option<String> {
    if !is_stream(case) {
        return None;
    }
    let id = &case.id;
    if case.family != FixtureFamily::Control || case.encoding != FixtureEncoding::Json {
        return Some(format!("{id}: a .ndjson case outside Control JSON"));
    }
    let records = case.bytes.split_inclusive(|b| *b == b'\n').count();
    if records <= 1 {
        return Some(format!("{id}: {records} record(s)"));
    }
    None
}

#[test]
fn ndjson_cases_are_control_streams() {
    let cases = all_cases();
    assert!(cases.iter().any(is_stream));
    for case in &cases {
        assert_eq!(ndjson_violation(case), None);
    }
    let stream = |family, encoding, bytes: &str| FixtureCase {
        family,
        encoding,
        id: "planted.stream".to_owned(),
        path: "planted/stream.ndjson".to_owned(),
        bytes: bytes.as_bytes().to_vec(),
    };
    let two = "{}\n{}\n";
    use FixtureEncoding::{Json, Protobuf};
    use FixtureFamily::{Control, Ndjson};
    assert_eq!(ndjson_violation(&stream(Control, Json, two)), None);
    let planted = [
        stream(Ndjson, Json, two),
        stream(Control, Protobuf, two),
        stream(Control, Json, "{}\n"),
    ];
    for case in planted {
        assert!(ndjson_violation(&case).is_some(), "{case:?}");
    }
}

// ---- 1b: valid protobuf cases (story W6b-2) ----------------------------------------------------

/// Decodes a message, converts or consumes it, and re-encodes it.
type PbRoundTrip = fn(&[u8]) -> Result<Vec<u8>, String>;

fn decoded<M: Message + Default>(bytes: &[u8]) -> Result<M, String> {
    M::decode(bytes).map_err(|error| format!("decode: {error}"))
}

/// Through a converter pair: proto → wire, then wire → proto.
fn paired<M: Message + Default, W>(
    bytes: &[u8],
    to_wire: impl Fn(&M) -> Result<W, WireError>,
    to_proto: impl Fn(&W) -> M,
) -> Result<Vec<u8>, String> {
    let wire = to_wire(&decoded(bytes)?).map_err(|error| format!("to wire: {error}"))?;
    Ok(to_proto(&wire).encode_to_vec())
}

fn checked_value(cell: &WireCell) -> Result<proto::Value, String> {
    proto::wire_cell_to_checked_value(cell).map_err(|error| format!("to proto: {error}"))
}

fn value_round_trip(bytes: &[u8]) -> Result<Vec<u8>, String> {
    let value: proto::Value = decoded(bytes)?;
    let cell = proto::value_to_wire_cell(&value).map_err(|error| format!("to wire: {error}"))?;
    Ok(checked_value(&cell)?.encode_to_vec())
}

/// An NDJSON frame: the header has no converter; rows and the terminal go through theirs (D1).
fn row_batch_round_trip(bytes: &[u8]) -> Result<Vec<u8>, String> {
    let mut batch: RowBatch = decoded(bytes)?;
    batch.body = match batch.body {
        Some(row_batch::Body::Rows(rows)) => {
            let mut rebuilt = Vec::new();
            for row in &rows.rows {
                let cells = proto::row_to_wire_cells(row).map_err(|e| format!("to wire: {e}"))?;
                let values = cells.iter().map(checked_value).collect::<Result<_, _>>()?;
                rebuilt.push(proto::Row { values });
            }
            Some(row_batch::Body::Rows(proto::Rows { rows: rebuilt }))
        }
        Some(row_batch::Body::Terminal(envelope)) => {
            let wire = proto::proto_to_terminal_envelope(&envelope)
                .map_err(|error| format!("to wire: {error}"))?;
            Some(row_batch::Body::Terminal(
                proto::wire_terminal_envelope_to_proto(&wire),
            ))
        }
        body => body,
    };
    Ok(batch.encode_to_vec())
}

/// The protobuf column of division §3.3.
fn pb_round_trip(case: &FixtureCase) -> PbRoundTrip {
    use FixtureFamily::{Admin, Cell, Control, Error, Health, Ndjson, Request, Response, Value};
    match (case.family, name(case)) {
        // No wire → proto request builder (F3): the decoded message is re-encoded.
        (Request, _) => |b| {
            let request: RunRequest = decoded(b)?;
            proto::proto_execution_mode(request.mode).map_err(|e| format!("mode: {e}"))?;
            proto::run_request_params(&request).map_err(|e| format!("params: {e}"))?;
            Ok(request.encode_to_vec())
        },
        (Value | Cell, _) | (Control, "bound_value_bytes_exact") => value_round_trip,
        (Error, _) => |b| {
            let detail: ErrorDetail = decoded(b)?;
            consume_proto_failure(&detail).map_err(|e| format!("consume: {e:?}"))?;
            Ok(proto::encode_error_detail(&detail))
        },
        // No proto → `WireResponseBody` inverse: the consumer folds it, the message is re-encoded.
        (Response, _) => |b| {
            let batch: RowBatch = decoded(b)?;
            consume_proto_run(std::slice::from_ref(&batch)).map_err(|e| format!("{e:?}"))?;
            Ok(batch.encode_to_vec())
        },
        (Ndjson, _) => row_batch_round_trip,
        (Health, _) => |b| {
            paired::<HealthResponse, _>(b, proto::proto_health_to_wire, proto::wire_health_to_proto)
        },
        // No inverse of `wire_schema_to_proto` (F3).
        (Admin, "schema") => |b| Ok(decoded::<SchemaResponse>(b)?.encode_to_vec()),
        (Control, "query_handle") => |b| {
            paired::<QueryHandle, _>(
                b,
                proto::proto_query_handle_to_wire,
                proto::wire_query_handle_to_proto,
            )
        },
        (Control, "cancel_request") => |b| {
            paired::<CancelRequest, _>(
                b,
                proto::proto_to_cancel_request,
                proto::wire_cancel_request_to_proto,
            )
        },
        (Control, "cancel_response") => |b| {
            paired::<CancelResponse, _>(
                b,
                proto::proto_to_cancel_response,
                proto::wire_cancel_response_to_proto,
            )
        },
        (Control, "deadline_effective" | "deadline_clamped") => |b| {
            paired::<EffectiveDeadline, _>(
                b,
                |deadline| Ok(proto::proto_effective_deadline_to_wire(deadline)),
                proto::wire_effective_deadline_to_proto,
            )
        },
        (Control, "capability_advertisement") => |b| {
            paired::<CapabilityAdvertisement, _>(
                b,
                proto::proto_to_capability_advertisement,
                proto::wire_capability_advertisement_to_proto,
            )
        },
        (Control, terminal) if terminal.starts_with("terminal_") => |b| {
            paired::<TerminalEnvelope, _>(
                b,
                proto::proto_to_terminal_envelope,
                proto::wire_terminal_envelope_to_proto,
            )
        },
        _ => panic!("{}: no protobuf decoder", case.id),
    }
}

#[test]
fn valid_protobuf_cases_round_trip_through_their_converters() {
    let mut count = 0;
    for case in all_cases() {
        if class(&case) != Class::ValidProtobuf {
            continue;
        }
        let encoded = pb_round_trip(&case)(&case.bytes)
            .unwrap_or_else(|error| panic!("{}: {error}", case.id));
        assert!(
            encoded == case.bytes,
            "{}: re-encoded {} bytes against {}",
            case.id,
            encoded.len(),
            case.bytes.len()
        );
        count += 1;
    }
    // Division F2: 90 valid protobuf cases.
    assert_eq!(count, 90);
}
