//! The golden harness over `all_cases()` (the binary name is pinned by
//! `grax-server/tests/phase5_fixture_corpus.rs:11-13`), in four parts. 1a: every valid JSON case
//! and `.ndjson` stream round-trips through its canonical decoder, and every `.ndjson` case is a
//! Control stream of more than one record. 1b: every valid `.pb` round-trips through its
//! converters. 1c: every invalid case is refused with its exact error, every case is in exactly
//! one class, and the unsupported-version class rows are pinned to the crate's strict
//! version-check sites. 1d: every JSON case and its `.protobuf` twin fold to equal consumer or
//! converter outputs.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};

use grax_wire::fixtures::{all_cases, FixtureCase, FixtureEncoding, FixtureFamily};
use grax_wire::proto::{
    self, row_batch, CancelRequest, CancelResponse, CapabilityAdvertisement, EffectiveDeadline,
    ErrorDetail, HealthResponse, QueryHandle, RowBatch, RunRequest, SchemaResponse,
    TerminalEnvelope,
};
use grax_wire::{
    consume_json_failure, consume_json_ndjson_read, consume_json_response, consume_proto_failure,
    consume_proto_run, consume_proto_terminal, decode_cancel_request, decode_error_response,
    decode_health_response, decode_index_ddl_request, decode_index_job, decode_index_list,
    decode_readiness_response, decode_request, decode_response, decode_schema_response,
    decode_terminal_envelope, encode_ndjson_record, fold_terminal_envelope, from_json, to_json,
    ConsumerOutcome, ReadOutcome, WireCancelResponse, WireCapabilityAdvertisement, WireCell,
    WireEffectiveDeadline, WireError, WireNdjsonRecord, WireQueryHandle, WireRequestedDeadline,
    WireValue, WireVersion,
};
use grax_wire::{decode_backup_report, decode_backup_request};
use grax_wire::{decode_compaction_report, decode_compaction_request, decode_operation_refusal};
use prost::Message;
use syn::visit::{self, Visit};

// ---- the case classifier -----------------------------------------------------------------------

/// Copied from `tests/fixture_producer.rs:29-43`.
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
/// non-canonical spellings and one-over bounds are invalid (part 1c); the rest by encoding.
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

// ---- 1a: valid JSON cases ----------------------------------------------------------------------

/// Decodes a document and re-encodes it with `to_json`.
type JsonRoundTrip = fn(&[u8]) -> Result<String, WireError>;

/// The JSON round trip for a case, chosen by its family and name.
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
        (Health, "readiness_populated") => |b| to_json(&decode_readiness_response(b)?),
        (Health, _) => |b| to_json(&decode_health_response(b)?),
        (Admin, "index_ddl_request") => |b| to_json(&decode_index_ddl_request(b)?),
        (Admin, "index_job" | "index_job_failed") => |b| to_json(&decode_index_job(b)?),
        (Admin, "index_list") => |b| to_json(&decode_index_list(b)?),
        (Admin, "schema") => |b| to_json(&decode_schema_response(b)?),
        (Admin, "operation_refusal_busy_reads") => |b| to_json(&decode_operation_refusal(b)?),
        (Admin, "operation_refusal_failed") => |b| to_json(&decode_operation_refusal(b)?),
        (Admin, "backup_request") => |b| to_json(&decode_backup_request(b)?),
        (Admin, "backup_report") => |b| to_json(&decode_backup_report(b)?),
        (Admin, "compaction_request") => |b| to_json(&decode_compaction_request(b)?),
        (Admin, "compaction_report_completed") => |b| to_json(&decode_compaction_report(b)?),
        (Admin, "compaction_report_stopped") => |b| to_json(&decode_compaction_report(b)?),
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
    // 118 valid JSON cases, 8 of them streams, which this loop skips.
    assert_eq!(count, 110);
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

// ---- 1b: valid protobuf cases ------------------------------------------------------------------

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

/// The protobuf round trip for a case, chosen by its family and name.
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
    // 95 valid protobuf cases.
    assert_eq!(count, 95);
}

// ---- 1c: invalid cases are rejections ----------------------------------------------------------

/// Accepted, or refused with the error's `Debug` spelling: `"UnsupportedVersion"` for both
/// `WireError` and `ConsumerError`. Copied from `tests/fixture_producer.rs:1257-1261`.
fn refusal<T, E: std::fmt::Debug>(decoded: Result<T, E>) -> Result<(), String> {
    decoded.map(|_| ()).map_err(|e| format!("{e:?}"))
}

/// Decodes and checks a document, or refuses it with the error's `Debug` spelling.
type Refuses = fn(&[u8]) -> Result<(), String>;

/// `(class, the valid case it rewrites, the class's strict decoder)`: every in-crate decoder that
/// refuses a version other than `CURRENT`. Copied from `tests/fixture_producer.rs:1265-1309`
/// (the twin-fold tests below reuse these rows for their unsupported-version twins).
const JSON_VERSIONED: [(&str, &str, Refuses); 19] = [
    ("request", "request.mode_read", |b| {
        refusal(decode_request(b))
    }),
    ("response", "response.committed", |b| {
        refusal(decode_response(b))
    }),
    ("error_response", "error.invalid_argument", |b| {
        refusal(decode_error_response(b))
    }),
    ("terminal_envelope", "control.terminal_clean", |b| {
        refusal(decode_terminal_envelope(b))
    }),
    ("cancel_request", "control.cancel_request", |b| {
        refusal(decode_cancel_request(b))
    }),
    (
        "capability_advertisement",
        "control.capability_advertisement",
        |b| refusal(from_json::<WireCapabilityAdvertisement>(text(b))),
    ),
    ("health_response", "health.capability_populated", |b| {
        refusal(decode_health_response(b))
    }),
    ("readiness_response", "health.readiness_populated", |b| {
        refusal(decode_readiness_response(b))
    }),
    ("index_ddl_request", "admin.index_ddl_request", |b| {
        refusal(decode_index_ddl_request(b))
    }),
    ("index_job", "admin.index_job", |b| {
        refusal(decode_index_job(b))
    }),
    ("index_list", "admin.index_list", |b| {
        refusal(decode_index_list(b))
    }),
    ("schema_response", "admin.schema", |b| {
        refusal(decode_schema_response(b))
    }),
    ("ndjson_header", "ndjson.header", |b| {
        refusal(from_json::<WireNdjsonRecord>(text(b)))
    }),
    ("ndjson_terminal", "ndjson.terminal_clean", |b| {
        refusal(from_json::<WireNdjsonRecord>(text(b)))
    }),
    (
        "operation_refusal",
        "admin.operation_refusal_busy_reads",
        |b| refusal(decode_operation_refusal(b)),
    ),
    ("compaction_request", "admin.compaction_request", |b| {
        refusal(decode_compaction_request(b))
    }),
    (
        "compaction_report",
        "admin.compaction_report_completed",
        |b| refusal(decode_compaction_report(b)),
    ),
    ("backup_request", "admin.backup_request", |b| {
        refusal(decode_backup_request(b))
    }),
    ("backup_report", "admin.backup_report", |b| {
        refusal(decode_backup_report(b))
    }),
];

/// Copied from `tests/fixture_producer.rs:1311-1339`; this binary's `decoded` returns a `Result`,
/// so a decode failure is an `Err` that never spells `UnsupportedVersion`.
const PROTOBUF_VERSIONED: [(&str, &str, Refuses); 7] = [
    ("response", "response.committed.protobuf", |b| {
        refusal(consume_proto_run(&[decoded(b)?]))
    }),
    ("error_response", "error.invalid_argument.protobuf", |b| {
        refusal(consume_proto_failure(&decoded(b)?))
    }),
    (
        "terminal_envelope",
        "control.terminal_clean.protobuf",
        |b| refusal(proto::proto_to_terminal_envelope(&decoded(b)?)),
    ),
    ("cancel_request", "control.cancel_request.protobuf", |b| {
        refusal(proto::proto_to_cancel_request(&decoded(b)?))
    }),
    ("cancel_response", "control.cancel_response.protobuf", |b| {
        refusal(proto::proto_to_cancel_response(&decoded(b)?))
    }),
    (
        "capability_advertisement",
        "control.capability_advertisement.protobuf",
        |b| refusal(proto::proto_to_capability_advertisement(&decoded(b)?)),
    ),
    (
        "health_response",
        "health.capability_populated.protobuf",
        |b| refusal(proto::proto_health_to_wire(&decoded(b)?)),
    ),
];

/// The strict decoder of a versioned class.
fn versioned(table: &[(&str, &str, Refuses)], class: &str) -> Refuses {
    let row = table.iter().find(|(name, ..)| *name == class);
    row.map(|(.., refuses)| *refuses)
        .unwrap_or_else(|| panic!("no versioned class {class}"))
}

/// `(what, its exact refusal)`: the error column of `tests/fixture_producer.rs:1420-1475`.
const NON_CANONICAL: [(&str, WireError); 9] = [
    ("base64_unpadded", WireError::NonCanonicalBase64),
    ("base64_trailing_bits", WireError::NonCanonicalBase64),
    ("f64_spelling", WireError::InvalidEnvelope),
    ("id_leading_zero", WireError::InvalidEntity),
    ("int_native_unsafe", WireError::InvalidTaggedInt),
    ("int_tag_leading_zero", WireError::InvalidTaggedInt),
    ("int_tag_safe", WireError::InvalidTaggedInt),
    ("map_escape_unreserved", WireError::InvalidEnvelope),
    ("uuid_uppercase", WireError::InvalidEntity),
];

/// The 1c table: an invalid case's canonical decoder and its exact error, compared by `Debug`
/// spelling (so `WireError::UnsupportedVersion` also stands for `ConsumerError`'s).
fn rejection(case: &FixtureCase) -> (Refuses, WireError) {
    use FixtureEncoding::{Json, Protobuf};
    use FixtureFamily::{Control, Value};
    match (case.family, case.encoding, name(case)) {
        // Still a valid cell; only the native model refuses it.
        (Value, Json, refuse) if refuse.starts_with("refuse_") => (
            |b| {
                from_json::<WireCell>(text(b)).map_err(|e| format!("as a cell: {e:?}"))?;
                refusal(from_json::<WireValue>(text(b)))
            },
            WireError::UnsupportedValue,
        ),
        (Control, Json, spelling) if spelling.starts_with("non_canonical_") => {
            let what = spelling.trim_start_matches("non_canonical_");
            let row = NON_CANONICAL.iter().find(|(name, _)| *name == what);
            let (_, error) = row.unwrap_or_else(|| panic!("{}: no spelling row", case.id));
            (|b| refusal(from_json::<WireCell>(text(b))), error.clone())
        }
        (Control, Json, "bound_capability_entries_one_over") => (
            |b| refusal(from_json::<WireCapabilityAdvertisement>(text(b))),
            WireError::InvalidMetadata,
        ),
        (Control, Json, "bound_cell_depth_one_over") => (
            |b| refusal(from_json::<WireCell>(text(b))),
            WireError::NestingTooDeep,
        ),
        (Control, Protobuf, "bound_value_bytes_one_over") => (
            |b| refusal(proto::value_to_wire_cell(&decoded(b)?)),
            WireError::ValueTooLarge,
        ),
        (Control, encoding, rewrite) if rewrite.starts_with("unsupported_version_") => {
            let class = rewrite.trim_start_matches("unsupported_version_");
            let table: &[_] = match encoding {
                Json => &JSON_VERSIONED,
                Protobuf => &PROTOBUF_VERSIONED,
            };
            (versioned(table, class), WireError::UnsupportedVersion)
        }
        _ => panic!("{}: no rejection", case.id),
    }
}

#[test]
fn invalid_cases_are_rejected_with_their_exact_errors() {
    let cases = all_cases();
    let mut count = 0;
    for case in cases.iter().filter(|case| class(case) == Class::Invalid) {
        let (refuses, error) = rejection(case);
        assert_eq!(
            refuses(&case.bytes),
            Err(format!("{error:?}")),
            "{}",
            case.id
        );
        count += 1;
    }
    // 6 refusals, 9 non-canonical, 3 one-over, 19 + 7 unsupported-version.
    assert_eq!(count, 44);

    // Every class row has its case, and its decoder accepts the valid case it rewrites.
    let find = |id: &str| {
        let case = cases.iter().find(|case| case.id == id);
        case.unwrap_or_else(|| panic!("no case {id}"))
    };
    for (suffix, table) in [
        ("", &JSON_VERSIONED[..]),
        (".protobuf", &PROTOBUF_VERSIONED),
    ] {
        for (class, valid, refuses) in table {
            find(&format!("control.unsupported_version_{class}{suffix}"));
            assert_eq!(refuses(&find(valid).bytes), Ok(()), "{valid}");
        }
    }
}

#[test]
fn every_case_is_classified_exactly_once() {
    let cases = all_cases();
    let ids: BTreeSet<&str> = cases.iter().map(|case| case.id.as_str()).collect();
    assert_eq!(ids.len(), cases.len(), "ids are unique");
    let mut counts = BTreeMap::new();
    for case in &cases {
        // Each member has a row in its class's column; an unmapped case panics there.
        match class(case) {
            Class::ValidJson if is_stream(case) => assert_eq!(ndjson_violation(case), None),
            Class::ValidJson => drop(json_round_trip(case)),
            Class::ValidProtobuf => drop(pb_round_trip(case)),
            Class::Invalid => drop(rejection(case)),
        }
        *counts.entry(format!("{:?}", class(case))).or_insert(0) += 1;
    }
    // 118 + 95 + 44 = 257.
    let expected = [("Invalid", 44), ("ValidJson", 118), ("ValidProtobuf", 95)];
    let expected = expected.map(|(class, count)| (class.to_owned(), count));
    assert_eq!(counts, BTreeMap::from(expected));
    assert_eq!(cases.len(), 257);
}

// ---- 1c: the versioned-class guard -------------------------------------------------------------

/// A version-check site's target: a strict class row, or a re-check of a decoded JSON class.
#[derive(Clone, Copy, Debug)]
enum Check {
    Json(&'static str),
    Protobuf(&'static str),
    Recheck(&'static str),
}

/// `(file under src/, enclosing fn, ordinal of the call in it, target)`: every `check_version(`
/// call in the crate. `frame_handle` is private, reached from `consume_proto_run`.
const SITES: [(&str, &str, usize, Check); 30] = [
    (
        "operator.rs",
        "decode_backup_request",
        0,
        Check::Json("backup_request"),
    ),
    (
        "operator.rs",
        "decode_backup_report",
        0,
        Check::Json("backup_report"),
    ),
    (
        "operator.rs",
        "decode_compaction_request",
        0,
        Check::Json("compaction_request"),
    ),
    (
        "operator.rs",
        "decode_compaction_report",
        0,
        Check::Json("compaction_report"),
    ),
    (
        "operator.rs",
        "decode_operation_refusal",
        0,
        Check::Json("operation_refusal"),
    ),
    (
        "codec.rs",
        "decode_request_with_limit",
        0,
        Check::Json("request"),
    ),
    (
        "codec.rs",
        "decode_cancel_request",
        0,
        Check::Json("cancel_request"),
    ),
    (
        "codec.rs",
        "decode_error_response",
        0,
        Check::Json("error_response"),
    ),
    ("codec.rs", "decode_response", 0, Check::Json("response")),
    (
        "codec.rs",
        "decode_terminal_envelope",
        0,
        Check::Json("terminal_envelope"),
    ),
    (
        "codec.rs",
        "decode_ndjson_record",
        0,
        Check::Json("ndjson_header"),
    ),
    (
        "codec.rs",
        "decode_ndjson_record",
        1,
        Check::Json("ndjson_terminal"),
    ),
    (
        "codec.rs",
        "decode_index_ddl_request",
        0,
        Check::Json("index_ddl_request"),
    ),
    ("codec.rs", "decode_index_job", 0, Check::Json("index_job")),
    (
        "codec.rs",
        "decode_index_list",
        0,
        Check::Json("index_list"),
    ),
    (
        "codec.rs",
        "decode_schema_response",
        0,
        Check::Json("schema_response"),
    ),
    (
        "codec.rs",
        "decode_health_response",
        0,
        Check::Json("health_response"),
    ),
    (
        "codec.rs",
        "decode_readiness_response",
        0,
        Check::Json("readiness_response"),
    ),
    (
        "codec.rs",
        "decode_capability_advertisement",
        0,
        Check::Json("capability_advertisement"),
    ),
    (
        "proto.rs",
        "proto_health_to_wire",
        0,
        Check::Protobuf("health_response"),
    ),
    (
        "proto.rs",
        "proto_to_capability_advertisement",
        0,
        Check::Protobuf("capability_advertisement"),
    ),
    (
        "proto.rs",
        "proto_to_cancel_request",
        0,
        Check::Protobuf("cancel_request"),
    ),
    (
        "proto.rs",
        "proto_to_cancel_response",
        0,
        Check::Protobuf("cancel_response"),
    ),
    (
        "proto.rs",
        "proto_to_terminal_envelope",
        0,
        Check::Protobuf("terminal_envelope"),
    ),
    (
        "consumer.rs",
        "consume_json_response",
        0,
        Check::Recheck("response"),
    ),
    (
        "consumer.rs",
        "consume_json_failure",
        0,
        Check::Recheck("error_response"),
    ),
    (
        "consumer.rs",
        "consume_proto_failure",
        0,
        Check::Protobuf("error_response"),
    ),
    (
        "consumer.rs",
        "fold_terminal_envelope",
        0,
        Check::Recheck("terminal_envelope"),
    ),
    (
        "consumer.rs",
        "consume_json_ndjson_read",
        0,
        Check::Recheck("ndjson_header"),
    ),
    (
        "consumer.rs",
        "frame_handle",
        0,
        Check::Protobuf("response"),
    ),
];

/// The `check_version(` calls of one file, each keyed by its innermost enclosing `fn` and its
/// ordinal there, in source order. A call outside any `fn` is keyed by the empty name.
#[derive(Default)]
struct SiteScan {
    enclosing: Vec<String>,
    ordinals: BTreeMap<String, usize>,
    sites: Vec<(String, usize)>,
}

impl SiteScan {
    fn within(&mut self, name: &syn::Ident, visit: impl FnOnce(&mut Self)) {
        self.enclosing.push(name.to_string());
        visit(self);
        self.enclosing.pop();
    }
}

impl<'ast> Visit<'ast> for SiteScan {
    fn visit_item_fn(&mut self, node: &'ast syn::ItemFn) {
        self.within(&node.sig.ident, |scan| visit::visit_item_fn(scan, node));
    }

    fn visit_impl_item_fn(&mut self, node: &'ast syn::ImplItemFn) {
        self.within(&node.sig.ident, |scan| {
            visit::visit_impl_item_fn(scan, node)
        });
    }

    fn visit_expr_call(&mut self, node: &'ast syn::ExprCall) {
        if let syn::Expr::Path(callee) = &*node.func {
            if callee
                .path
                .segments
                .last()
                .is_some_and(|s| s.ident == "check_version")
            {
                let enclosing = self.enclosing.last().cloned().unwrap_or_default();
                let ordinal = self.ordinals.entry(enclosing.clone()).or_default();
                self.sites.push((enclosing, *ordinal));
                *ordinal += 1;
            }
        }
        visit::visit_expr_call(self, node);
    }
}

fn rs_files(dir: &Path, files: &mut Vec<PathBuf>) {
    let entries = fs::read_dir(dir).unwrap_or_else(|error| panic!("{}: {error}", dir.display()));
    for entry in entries {
        let path = entry.unwrap_or_else(|error| panic!("{error}")).path();
        if path.is_dir() {
            rs_files(&path, files);
        } else if path.extension().is_some_and(|extension| extension == "rs") {
            files.push(path);
        }
    }
}

/// Every bare `check_version` identifier token in the text, except the one after `fn` in a
/// definition. A `use` of it is counted (no `src/` file imports it), so a call through a function
/// pointer or a renamed import has a token that syn does not key as a call, and the guard fails.
fn identifier_uses(source: &str) -> usize {
    let ident = |c: char| c.is_alphanumeric() || c == '_';
    let uses = source.match_indices("check_version").filter(|(at, token)| {
        let (before, after) = (&source[..*at], &source[at + token.len()..]);
        !before.ends_with(ident) && !after.starts_with(ident) && !before.ends_with("fn ")
    });
    uses.count()
}

/// Per file under `root` with any use: the identifier-token count of `check_version` (definitions
/// excluded) and the syn-keyed call sites.
fn version_sites(root: &Path) -> BTreeMap<String, (usize, Vec<(String, usize)>)> {
    let mut files = Vec::new();
    rs_files(root, &mut files);
    let mut sites = BTreeMap::new();
    for path in files {
        let source =
            fs::read_to_string(&path).unwrap_or_else(|e| panic!("{}: {e}", path.display()));
        let calls = identifier_uses(&source);
        let mut scan = SiteScan::default();
        let file = syn::parse_file(&source).unwrap_or_else(|e| panic!("{}: {e}", path.display()));
        scan.visit_file(&file);
        if calls > 0 || !scan.sites.is_empty() {
            let relative = path.strip_prefix(root).unwrap_or(&path);
            let relative = relative.to_string_lossy().replace('\\', "/");
            sites.insert(relative, (calls, scan.sites));
        }
    }
    sites
}

#[test]
fn versioned_classes_match_the_strict_check_sites() {
    let src = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let scanned = version_sites(&src);
    let counts: BTreeMap<&str, usize> = scanned
        .iter()
        .map(|(file, (calls, _))| (file.as_str(), *calls))
        .collect();
    // 19 JSON, 5 protobuf and 6 consumer sites, and no other file.
    let expected = BTreeMap::from([
        ("codec.rs", 14),
        ("consumer.rs", 6),
        ("operator.rs", 5),
        ("proto.rs", 5),
    ]);
    assert_eq!(counts, expected);
    let mut keys = BTreeSet::new();
    for (file, (calls, sites)) in &scanned {
        assert_eq!(
            sites.len(),
            *calls,
            "{file}: a use syn does not key as a call"
        );
        keys.extend(
            sites
                .iter()
                .map(|(name, n)| (file.as_str(), name.as_str(), *n)),
        );
    }
    let table: BTreeSet<_> = SITES
        .iter()
        .map(|(file, name, n, _)| (*file, *name, *n))
        .collect();
    assert_eq!(table.len(), SITES.len(), "a SITES key repeats");
    assert_eq!(keys, table);

    // The strict sites cover the class rows one to one; a re-check names a JSON row.
    let classes = |table: &[(&'static str, &str, Refuses)]| -> BTreeSet<&'static str> {
        table.iter().map(|(class, ..)| *class).collect()
    };
    let (json, protobuf) = (classes(&JSON_VERSIONED), classes(&PROTOBUF_VERSIONED));
    let (mut strict_json, mut strict_protobuf) = (BTreeSet::new(), BTreeSet::new());
    for (file, name, _, check) in SITES {
        match check {
            Check::Json(class) => assert!(strict_json.insert(class), "{file} {name}"),
            Check::Protobuf(class) => assert!(strict_protobuf.insert(class), "{file} {name}"),
            Check::Recheck(class) => assert!(json.contains(class), "{file} {name}"),
        }
    }
    assert_eq!(strict_json, json);
    assert_eq!(strict_protobuf, protobuf);
}

#[test]
fn site_scanner_keys_calls_by_enclosing_fn_and_ordinal() {
    let root = std::env::temp_dir().join(format!("grax-w6b-sites-{}", std::process::id()));
    fs::create_dir_all(root.join("sub")).unwrap_or_else(|error| panic!("{error}"));
    let planted = [
        (
            "a.rs",
            "fn check_version(v: u32) -> Option<()> { None }\n\
             fn a() { check_version(1); }\n\
             fn b() { check_version(1); crate::check_version(2); }\n\
             impl T { fn c(&self) { let _ = check_version(3); } }\n\
             fn e() { Some(check_version(4)); }\n",
        ),
        (
            "sub/d.rs",
            "fn d() { assert!(check_version(1).is_none()); }\n",
        ),
        // A function pointer and a renamed import: two tokens, no keyed call.
        (
            "sub/f.rs",
            "use crate::check_version as cv;\nfn f() { [2u32].map(check_version); cv(1); }\n",
        ),
        ("sub/e.txt", "fn e() { check_version(1); }\n"),
    ];
    for (file, source) in planted {
        fs::write(root.join(file), source).unwrap_or_else(|error| panic!("{error}"));
    }
    let scanned = version_sites(&root);
    fs::remove_dir_all(&root).unwrap_or_else(|error| panic!("{error}"));
    let keys = |sites: &[(&str, usize)]| -> Vec<(String, usize)> {
        sites
            .iter()
            .map(|(name, n)| (name.to_string(), *n))
            .collect()
    };
    let a = keys(&[("a", 0), ("b", 0), ("b", 1), ("c", 0), ("e", 0)]);
    // The macro call, the function pointer and the import are tokens that syn does not key.
    let expected = BTreeMap::from([
        ("a.rs".to_owned(), (5, a)),
        ("sub/d.rs".to_owned(), (1, vec![])),
        ("sub/f.rs".to_owned(), (2, vec![])),
    ]);
    assert_eq!(scanned, expected);
}

// ---- 1d: the float-aware comparator ------------------------------------------------------------

/// Copied from `tests/phase5_prop.rs:514-591` (`json_eq_read` is not
/// needed here). Bit equality, except that every NaN equals every NaN (JSON canonicalizes NaN, U-16).
fn json_float_eq(expected: f64, actual: f64) -> bool {
    if expected.is_nan() {
        actual.is_nan()
    } else {
        actual.to_bits() == expected.to_bits()
    }
}

fn json_eq_map(expected: &BTreeMap<String, WireCell>, actual: &BTreeMap<String, WireCell>) -> bool {
    expected.len() == actual.len()
        && expected
            .iter()
            .zip(actual)
            .all(|((ek, ev), (ak, av))| ek == ak && json_eq_cell(ev, av))
}

fn json_eq_cells(expected: &[WireCell], actual: &[WireCell]) -> bool {
    expected.len() == actual.len() && expected.iter().zip(actual).all(|(e, a)| json_eq_cell(e, a))
}

fn json_eq_cell(expected: &WireCell, actual: &WireCell) -> bool {
    match (expected, actual) {
        (WireCell::Float(e), WireCell::Float(a)) => json_float_eq(*e, *a),
        (WireCell::List(e), WireCell::List(a)) => json_eq_cells(e, a),
        (WireCell::Map(e), WireCell::Map(a)) => json_eq_map(e, a),
        (WireCell::Node(e), WireCell::Node(a)) => {
            (e.db, e.id, &e.labels) == (a.db, a.id, &a.labels) && json_eq_map(&e.props, &a.props)
        }
        (WireCell::Edge(e), WireCell::Edge(a)) => {
            (e.db, e.id, &e.ty, e.src, e.dst) == (a.db, a.id, &a.ty, a.src, a.dst)
                && json_eq_map(&e.props, &a.props)
        }
        (e, a) => e == a,
    }
}

fn json_eq_outcome(expected: &ConsumerOutcome, actual: &ConsumerOutcome) -> bool {
    match (expected, actual) {
        (
            ConsumerOutcome::Rows {
                columns: ec,
                rows: er,
                rows_returned: en,
            },
            ConsumerOutcome::Rows {
                columns: ac,
                rows: ar,
                rows_returned: an,
            },
        )
        | (
            ConsumerOutcome::Write {
                columns: ec,
                rows: er,
                rows_returned: en,
            },
            ConsumerOutcome::Write {
                columns: ac,
                rows: ar,
                rows_returned: an,
            },
        ) => {
            ec == ac
                && en == an
                && er.len() == ar.len()
                && er.iter().zip(ar).all(|(e, a)| json_eq_cells(e, a))
        }
        (e, a) => e == a,
    }
}

// ---- 1d: twins fold equal ----------------------------------------------------------------------

/// Decoded, converted or folded, or the error's `Debug` spelling (the value-keeping `refusal`).
fn wire<T, E: std::fmt::Debug>(converted: Result<T, E>) -> Result<T, String> {
    converted.map_err(|e| format!("{e:?}"))
}

/// Through a converter pair, both ways: the twin converts onto the JSON value, and the JSON value
/// converts back onto the twin's message.
fn both_ways<M: Message + Default + PartialEq, W: PartialEq>(
    json: Result<W, WireError>,
    pb: &[u8],
    to_wire: impl Fn(&M) -> Result<W, WireError>,
    to_proto: impl Fn(&W) -> M,
) -> Result<bool, String> {
    let (json, message) = (wire(json)?, decoded::<M>(pb)?);
    Ok(wire(to_wire(&message))? == json && to_proto(&json) == message)
}

/// The fold for a JSON case and its twin's bytes: `Ok(true)` when they fold equal.
/// The protobuf side is the comparator's `expected`.
fn twins_fold(json: &FixtureCase, pb: &[u8]) -> Result<bool, String> {
    use FixtureFamily::{Admin, Cell, Control, Error, Health, Ndjson, Request, Response, Value};
    let j = json.bytes.as_slice();
    match (json.family, name(json)) {
        (Value | Cell, _) => {
            let cell = wire(proto::value_to_wire_cell(&decoded(pb)?))?;
            Ok(json_eq_cell(&cell, &wire(from_json::<WireCell>(text(j)))?))
        }
        (Response, _) => {
            let response = wire(decode_response(j))?;
            // The handle is not compared: the protobuf unary twins carry none (DV-1).
            // Always `None` against `None` on this corpus (the unary arm sets no deadline): it only
            // asserts that the JSON document carries none.
            let deadline = response.effective_deadline;
            let folded = wire(consume_json_response(response))?;
            Ok(match wire(consume_proto_run(&[decoded(pb)?]))? {
                ReadOutcome::Outcome {
                    outcome,
                    reason: None,
                    effective_deadline,
                    ..
                } => json_eq_outcome(&outcome, &folded) && effective_deadline == deadline,
                _ => false,
            })
        }
        (Ndjson, _) => {
            let batch: RowBatch = decoded(pb)?;
            Ok(
                match (wire(from_json::<WireNdjsonRecord>(text(j)))?, batch.body) {
                    (WireNdjsonRecord::Header(header), Some(row_batch::Body::Header(frame))) => {
                        (header.format_version, header.columns)
                            == (WireVersion(batch.format_version), frame.columns)
                    }
                    (WireNdjsonRecord::Row(row), Some(row_batch::Body::Rows(frame))) => {
                        let rows = frame.rows.iter().map(proto::row_to_wire_cells);
                        let rows = wire(rows.collect::<Result<Vec<_>, _>>())?;
                        rows.len() == 1 && json_eq_cells(&rows[0], &row.values)
                    }
                    (
                        WireNdjsonRecord::Terminal(envelope),
                        Some(row_batch::Body::Terminal(frame)),
                    ) => wire(proto::proto_to_terminal_envelope(&frame))? == envelope,
                    _ => false,
                },
            )
        }
        (Error, _) => {
            let folded = wire(consume_json_failure(wire(decode_error_response(j))?))?;
            Ok(wire(consume_proto_failure(&decoded(pb)?))? == folded)
        }
        // Field by field; framing is excluded (`request.framing_ndjson.pb` is `mode_read.pb`).
        (Request, _) => {
            let (json, request) = (wire(decode_request(j))?, decoded::<RunRequest>(pb)?);
            let handle = request.query_handle.as_ref();
            let handle = wire(handle.map(proto::proto_query_handle_to_wire).transpose())?;
            let deadline = request.requested_deadline.as_ref();
            let deadline = deadline.map(|d| WireRequestedDeadline {
                timeout_ms: d.timeout_ms,
            });
            let mode = wire(proto::proto_execution_mode(request.mode))?;
            Ok((json.format_version, &json.statement, json.mode)
                == (
                    WireVersion(request.format_version),
                    &request.statement,
                    mode,
                )
                && (Some(json.query_handle), json.requested_deadline) == (handle, deadline)
                && json.params == wire(proto::run_request_params(&request))?)
        }
        (Health, _) => both_ways::<HealthResponse, _>(
            decode_health_response(j),
            pb,
            proto::proto_health_to_wire,
            proto::wire_health_to_proto,
        ),
        (Admin, "schema") => {
            let schema = proto::wire_schema_to_proto(&wire(decode_schema_response(j))?);
            Ok(schema == decoded::<SchemaResponse>(pb)?)
        }
        (Control, "query_handle") => both_ways::<QueryHandle, _>(
            from_json::<WireQueryHandle>(text(j)),
            pb,
            proto::proto_query_handle_to_wire,
            proto::wire_query_handle_to_proto,
        ),
        (Control, "cancel_request") => both_ways::<CancelRequest, _>(
            decode_cancel_request(j),
            pb,
            proto::proto_to_cancel_request,
            proto::wire_cancel_request_to_proto,
        ),
        (Control, "cancel_response") => both_ways::<CancelResponse, _>(
            from_json::<WireCancelResponse>(text(j)),
            pb,
            proto::proto_to_cancel_response,
            proto::wire_cancel_response_to_proto,
        ),
        (Control, "deadline_effective" | "deadline_clamped") => both_ways::<EffectiveDeadline, _>(
            from_json::<WireEffectiveDeadline>(text(j)),
            pb,
            |deadline| Ok(proto::proto_effective_deadline_to_wire(deadline)),
            proto::wire_effective_deadline_to_proto,
        ),
        (Control, "capability_advertisement") => both_ways::<CapabilityAdvertisement, _>(
            from_json::<WireCapabilityAdvertisement>(text(j)),
            pb,
            proto::proto_to_capability_advertisement,
            proto::wire_capability_advertisement_to_proto,
        ),
        // The consumer fold, then the converter pair: the fold drops the handle and the deadline.
        (Control, terminal) if terminal.starts_with("terminal_") => {
            let envelope = wire(decode_terminal_envelope(j))?;
            let folded = wire(fold_terminal_envelope(envelope.clone()))?;
            Ok(wire(consume_proto_terminal(&decoded(pb)?))? == folded
                && both_ways::<TerminalEnvelope, _>(
                    Ok(envelope),
                    pb,
                    proto::proto_to_terminal_envelope,
                    proto::wire_terminal_envelope_to_proto,
                )?)
        }
        // Both refused by their class rows' strict decoders (the 1c copies).
        (Control, rewrite) if rewrite.starts_with("unsupported_version_") => {
            let class = rewrite.trim_start_matches("unsupported_version_");
            let refused = Err(format!("{:?}", WireError::UnsupportedVersion));
            Ok(versioned(&JSON_VERSIONED, class)(j) == refused
                && versioned(&PROTOBUF_VERSIONED, class)(pb) == refused)
        }
        _ => panic!("{}: no twin fold", json.id),
    }
}

/// The `.protobuf` cases with no JSON sibling.
const PROTOBUF_ONLY: [&str; 3] = [
    "control.bound_value_bytes_exact.protobuf",
    "control.bound_value_bytes_one_over.protobuf",
    "control.unsupported_version_cancel_response.protobuf",
];

/// `(JSON, protobuf)` for every `.protobuf` case with a sibling, in manifest order.
fn twin_pairs(cases: &[FixtureCase]) -> Vec<(&FixtureCase, &FixtureCase)> {
    let by_id: BTreeMap<&str, &FixtureCase> =
        cases.iter().map(|case| (case.id.as_str(), case)).collect();
    let (mut pairs, mut only) = (Vec::new(), Vec::new());
    for pb in cases
        .iter()
        .filter(|c| c.encoding == FixtureEncoding::Protobuf)
    {
        let sibling = pb.id.strip_suffix(".protobuf");
        let sibling = sibling.unwrap_or_else(|| panic!("{}: no .protobuf suffix", pb.id));
        match by_id.get(sibling) {
            Some(json) => pairs.push((*json, pb)),
            None => only.push(pb.id.as_str()),
        }
    }
    assert_eq!(only, PROTOBUF_ONLY);
    pairs
}

#[test]
fn every_protobuf_case_has_its_json_twin_except_three() {
    let cases = all_cases();
    let mut counts = BTreeMap::new();
    for (json, pb) in twin_pairs(&cases) {
        assert_eq!(json.encoding, FixtureEncoding::Json, "{}", json.id);
        assert_eq!(class(json) == Class::Invalid, class(pb) == Class::Invalid);
        let unsupported = name(json).starts_with("unsupported_version_");
        assert_eq!(class(json) == Class::Invalid, unsupported, "{}", json.id);
        let key = if unsupported {
            "unsupported_version"
        } else {
            family_str(json.family)
        };
        *counts.entry(key).or_insert(0) += 1;
    }
    // 94 valid pairs and 6 unsupported-version pairs.
    let expected = BTreeMap::from([
        ("admin", 1),
        ("cell", 12),
        ("control", 13),
        ("error", 43),
        ("health", 2),
        ("ndjson", 3),
        ("request", 6),
        ("response", 5),
        ("unsupported_version", 6),
        ("value", 9),
    ]);
    assert_eq!(counts, expected);
}

#[test]
fn json_and_protobuf_twins_fold_equal() {
    let cases = all_cases();
    let pairs = twin_pairs(&cases);
    for (json, pb) in &pairs {
        assert_eq!(twins_fold(json, &pb.bytes), Ok(true), "{}", pb.id);
    }
    assert_eq!(pairs.len(), 100);

    // D3: within a group, a JSON case folded against the next pair's twin is not equal.
    let mut groups: BTreeMap<&str, Vec<_>> = BTreeMap::new();
    for (json, pb) in pairs
        .into_iter()
        .filter(|(json, _)| class(json) != Class::Invalid)
    {
        let group = match json.family {
            FixtureFamily::Control if name(json).starts_with("terminal_") => "terminal",
            FixtureFamily::Control if name(json).starts_with("deadline_") => "deadline",
            FixtureFamily::Control | FixtureFamily::Admin => continue,
            family => family_str(family),
        };
        groups.entry(group).or_default().push((json, pb));
    }
    let mut rotated = 0;
    for group in groups.values() {
        for (i, (json, _)) in group.iter().enumerate() {
            let (_, next) = group[(i + 1) % group.len()];
            assert_ne!(
                twins_fold(json, &next.bytes),
                Ok(true),
                "{} {}",
                json.id,
                next.id
            );
            rotated += 1;
        }
    }
    // 94 valid pairs less 4 control documents, 1 admin.
    assert_eq!(rotated, 89);
}
