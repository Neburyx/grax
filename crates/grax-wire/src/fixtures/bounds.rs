//! The Control family's boundary and version cases: each versioned document class
//! rewritten to the version before the current one, in every encoding a strict in-crate decoder
//! refuses it in; the non-canonical spellings; and the encoded-byte bounds, each at its limit and
//! one over.

use serde_json::json;

use super::build::{json_case, protobuf_bytes_case, protobuf_case};
use super::health_admin::advertisement;
use super::seed::checked;
use super::{FixtureCase, FixtureEncoding, FixtureFamily};
use crate::{
    proto, WireCell, WireVersion, MAX_CAPABILITY_ENTRIES, MAX_NESTING_DEPTH, MAX_VALUE_BYTES,
};

/// The version of the refused cases: the one before the current one.
const PRIOR: u32 = WireVersion::CURRENT.0 - 1;

/// `(class, the valid case rewritten)`. `WireCancelResponse` has no strict JSON decoder (its derive
/// accepts any version), so it has no JSON row.
const JSON: [(&str, &str); 19] = [
    ("request", "request.mode_read"),
    ("response", "response.committed"),
    ("error_response", "error.invalid_argument"),
    ("terminal_envelope", "control.terminal_clean"),
    ("cancel_request", "control.cancel_request"),
    (
        "capability_advertisement",
        "control.capability_advertisement",
    ),
    ("health_response", "health.capability_populated"),
    ("readiness_response", "health.readiness_populated"),
    ("index_ddl_request", "admin.index_ddl_request"),
    ("index_job", "admin.index_job"),
    ("index_list", "admin.index_list"),
    ("schema_response", "admin.schema"),
    ("ndjson_header", "ndjson.header"),
    ("ndjson_terminal", "ndjson.terminal_clean"),
    ("operation_refusal", "admin.operation_refusal_busy_reads"),
    ("compaction_request", "admin.compaction_request"),
    ("compaction_report", "admin.compaction_report_completed"),
    ("backup_request", "admin.backup_request"),
    ("backup_report", "admin.backup_report"),
];

type Rewrite = fn(&[u8]) -> Vec<u8>;

/// `(class, the valid case rewritten, rewrite)`. `RunRequest` and `AdminRequest` are checked only
/// by the server, and nothing in-crate decodes `SchemaResponse`, so none of them has a row.
const PROTOBUF: [(&str, &str, Rewrite); 7] = [
    ("response", "response.committed.protobuf", |b| {
        reversioned(b, |m: &mut proto::RowBatch| m.format_version = PRIOR)
    }),
    ("error_response", "error.invalid_argument.protobuf", |b| {
        reversioned(b, |m: &mut proto::ErrorDetail| m.format_version = PRIOR)
    }),
    (
        "terminal_envelope",
        "control.terminal_clean.protobuf",
        |b| {
            reversioned(b, |m: &mut proto::TerminalEnvelope| {
                m.format_version = PRIOR
            })
        },
    ),
    ("cancel_request", "control.cancel_request.protobuf", |b| {
        reversioned(b, |m: &mut proto::CancelRequest| m.format_version = PRIOR)
    }),
    ("cancel_response", "control.cancel_response.protobuf", |b| {
        reversioned(b, |m: &mut proto::CancelResponse| m.format_version = PRIOR)
    }),
    (
        "capability_advertisement",
        "control.capability_advertisement.protobuf",
        |b| {
            reversioned(b, |m: &mut proto::CapabilityAdvertisement| {
                m.format_version = PRIOR
            })
        },
    ),
    (
        "health_response",
        "health.capability_populated.protobuf",
        |b| reversioned(b, |m: &mut proto::HealthResponse| m.format_version = PRIOR),
    ),
];

pub(super) fn cases(valid: &[FixtureCase]) -> Vec<FixtureCase> {
    let mut cases = Vec::new();
    for (class, id) in JSON {
        let name = format!("unsupported_version_{class}");
        cases.push(raw_json_case(&name, json_reversioned(source(valid, id))));
    }
    for (class, id, rewrite) in PROTOBUF {
        let name = format!("unsupported_version_{class}");
        let bytes = rewrite(source(valid, id));
        cases.push(protobuf_bytes_case(FixtureFamily::Control, &name, bytes));
    }
    for (name, text) in NON_CANONICAL {
        let name = format!("non_canonical_{name}");
        cases.push(raw_json_case(&name, text.as_bytes().to_vec()));
    }
    capability_entry_cases(&mut cases);
    depth_cases(&mut cases);
    value_byte_cases(&mut cases);
    cases
}

/// `(what, text)`: the non-canonical spelling of a value that has a canonical one.
const NON_CANONICAL: [(&str, &str); 9] = [
    ("base64_unpadded", r#"{"$grax":"bytes","v":"SGVsbG8"}"#),
    (
        "base64_trailing_bits",
        r#"{"$grax":"bytes","v":"SGVsbG9="}"#,
    ),
    ("int_tag_safe", r#"{"$grax":"int","v":"1"}"#),
    (
        "int_tag_leading_zero",
        r#"{"$grax":"int","v":"09007199254740992"}"#,
    ),
    ("int_native_unsafe", "9007199254740992"),
    ("f64_spelling", r#"{"$grax":"f64","v":"NaN"}"#),
    (
        "map_escape_unreserved",
        r#"{"$grax":"map","v":{"plain":1}}"#,
    ),
    (
        "id_leading_zero",
        r#"{"$grax":"node","v":{"db":"00000000000000000000000000001234","id":"042","labels":[],"props":{}}}"#,
    ),
    (
        "uuid_uppercase",
        r#"{"$grax":"node","v":{"db":"0000000000000000000000000000ABCD","id":"42","labels":[],"props":{}}}"#,
    ),
];

/// `exact` goes through `to_json`, so its ids are byte-sorted (U-39) and it deviates from the
/// tier-3 file in entry order only (U-61); `one_over` is tier 3's generic document, in loop order.
fn capability_entry_cases(cases: &mut Vec<FixtureCase>) {
    let ids: Vec<String> = (0..=MAX_CAPABILITY_ENTRIES)
        .map(|i| format!("cap.fixture.{i}"))
        .collect();
    let exact: Vec<(&str, &[(&str, &str)])> = ids[..MAX_CAPABILITY_ENTRIES]
        .iter()
        .map(|id| (id.as_str(), &[][..]))
        .collect();
    let exact = advertisement(&exact);
    cases.push(json_case(
        FixtureFamily::Control,
        "bound_capability_entries_exact",
        &exact,
    ));
    let entries: Vec<serde_json::Value> = ids
        .iter()
        .map(|id| json!({"id": id, "metadata": {"reserved": {}}}))
        .collect();
    let one_over = json!({"entries": entries, "format_version": WireVersion::CURRENT.0});
    let bytes = serde_json::to_vec(&one_over).expect("the one-over document encodes");
    cases.push(raw_json_case("bound_capability_entries_one_over", bytes));
}

/// JSON only: no protobuf fixture may nest past the decodable bounds (U-44, F5).
fn depth_cases(cases: &mut Vec<FixtureCase>) {
    let exact = (0..MAX_NESTING_DEPTH).fold(WireCell::Int(1), |cell, _| WireCell::List(vec![cell]));
    cases.push(json_case(
        FixtureFamily::Control,
        "bound_cell_depth_exact",
        &exact,
    ));
    let levels = MAX_NESTING_DEPTH + 1;
    let one_over = format!("{}1{}", "[".repeat(levels), "]".repeat(levels));
    cases.push(raw_json_case(
        "bound_cell_depth_one_over",
        one_over.into_bytes(),
    ));
}

/// A string cell (F5), so the decoded cell still fits if re-emitted as JSON (e.g. a W6b twin fold).
/// `string_value` is field 5 (a one-byte key) and a length in `[2^14, 2^21)` is a three-byte varint,
/// hence the 4.
fn value_byte_cases(cases: &mut Vec<FixtureCase>) {
    let string = |len| WireCell::Str("x".repeat(len));
    let exact = checked(&string(MAX_VALUE_BYTES - 4));
    cases.push(protobuf_case(
        FixtureFamily::Control,
        "bound_value_bytes_exact",
        &exact,
    ));
    let one_over = proto::wire_cell_to_value(&string(MAX_VALUE_BYTES - 3));
    cases.push(protobuf_case(
        FixtureFamily::Control,
        "bound_value_bytes_one_over",
        &one_over,
    ));
}

fn source<'a>(valid: &'a [FixtureCase], id: &str) -> &'a [u8] {
    valid
        .iter()
        .find(|case| case.id == id)
        .map(|case| case.bytes.as_slice())
        .expect("the valid case to rewrite exists")
}

/// A Control JSON case whose bytes no checked encoder would produce.
fn raw_json_case(name: &str, bytes: Vec<u8>) -> FixtureCase {
    FixtureCase {
        family: FixtureFamily::Control,
        encoding: FixtureEncoding::Json,
        id: format!("control.{name}"),
        path: format!("control/{name}.json"),
        bytes,
    }
}

/// Tier 3's rewrite: generic, so the keys come out alphabetically.
fn json_reversioned(bytes: &[u8]) -> Vec<u8> {
    let mut document: serde_json::Value =
        serde_json::from_slice(bytes).expect("a valid case is JSON");
    document["format_version"] = serde_json::Value::from(PRIOR);
    serde_json::to_vec(&document).expect("a reversioned document encodes")
}

fn reversioned<M: prost::Message + Default>(bytes: &[u8], set: fn(&mut M)) -> Vec<u8> {
    let mut message = M::decode(bytes).expect("a valid twin decodes");
    set(&mut message);
    message.encode_to_vec()
}
