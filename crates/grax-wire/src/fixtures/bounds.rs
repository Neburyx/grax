//! The Control family's boundary and version cases (division §3.6): each versioned document class
//! rewritten to `format_version` 1, in every encoding a strict in-crate decoder refuses it in.

use super::build::protobuf_bytes_case;
use super::{FixtureCase, FixtureEncoding, FixtureFamily};
use crate::proto;

/// `(class, the valid case rewritten)`. `WireCancelResponse` has no strict JSON decoder (its derive
/// accepts any version), so it has no JSON row.
const JSON: [(&str, &str); 13] = [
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
    ("index_ddl_request", "admin.index_ddl_request"),
    ("index_job", "admin.index_job"),
    ("index_list", "admin.index_list"),
    ("schema_response", "admin.schema"),
    ("ndjson_header", "ndjson.header"),
    ("ndjson_terminal", "ndjson.terminal_clean"),
];

type Rewrite = fn(&[u8]) -> Vec<u8>;

/// `(class, the valid case rewritten, rewrite)`. `RunRequest` and `AdminRequest` are checked only
/// by the server, and nothing in-crate decodes `SchemaResponse`, so none of them has a row.
const PROTOBUF: [(&str, &str, Rewrite); 7] = [
    ("response", "response.committed.protobuf", |b| {
        reversioned(b, |m: &mut proto::RowBatch| m.format_version = 1)
    }),
    ("error_response", "error.invalid_argument.protobuf", |b| {
        reversioned(b, |m: &mut proto::ErrorDetail| m.format_version = 1)
    }),
    (
        "terminal_envelope",
        "control.terminal_clean.protobuf",
        |b| reversioned(b, |m: &mut proto::TerminalEnvelope| m.format_version = 1),
    ),
    ("cancel_request", "control.cancel_request.protobuf", |b| {
        reversioned(b, |m: &mut proto::CancelRequest| m.format_version = 1)
    }),
    ("cancel_response", "control.cancel_response.protobuf", |b| {
        reversioned(b, |m: &mut proto::CancelResponse| m.format_version = 1)
    }),
    (
        "capability_advertisement",
        "control.capability_advertisement.protobuf",
        |b| {
            reversioned(b, |m: &mut proto::CapabilityAdvertisement| {
                m.format_version = 1
            })
        },
    ),
    (
        "health_response",
        "health.capability_populated.protobuf",
        |b| reversioned(b, |m: &mut proto::HealthResponse| m.format_version = 1),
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
    cases
}

fn source<'a>(valid: &'a [FixtureCase], id: &str) -> &'a [u8] {
    valid
        .iter()
        .find(|case| case.id == id)
        .map(|case| case.bytes.as_slice())
        .unwrap_or_else(|| panic!("no valid case {id} to rewrite"))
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
    let mut document: serde_json::Value = serde_json::from_slice(bytes)
        .unwrap_or_else(|error| panic!("a valid case is not JSON: {error}"));
    document["format_version"] = serde_json::Value::from(1);
    serde_json::to_vec(&document).unwrap_or_else(|error| panic!("{error}"))
}

fn reversioned<M: prost::Message + Default>(bytes: &[u8], set: fn(&mut M)) -> Vec<u8> {
    let mut message =
        M::decode(bytes).unwrap_or_else(|error| panic!("a valid twin does not decode: {error}"));
    set(&mut message);
    message.encode_to_vec()
}
