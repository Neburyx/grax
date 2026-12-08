//! The case builders and the naming rule: `<family>.<name>` at `<family>/<name>.json`, and the
//! protobuf twin `<family>.<name>.protobuf` at `<family>/<name>.pb`.

use serde::Serialize;

use super::{FixtureCase, FixtureEncoding, FixtureFamily};
use crate::{encode_ndjson_record, to_json, WireNdjsonRecord};

fn family_name(family: FixtureFamily) -> &'static str {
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

/// One JSON document, encoded by the production encoder.
pub(super) fn json_case(family: FixtureFamily, name: &str, value: &impl Serialize) -> FixtureCase {
    let family_name = family_name(family);
    let id = format!("{family_name}.{name}");
    let bytes = to_json(value)
        .unwrap_or_else(|error| panic!("fixture {id} does not encode: {error}"))
        .into_bytes();
    FixtureCase {
        family,
        encoding: FixtureEncoding::Json,
        path: format!("{family_name}/{name}.json"),
        id,
        bytes,
    }
}

/// One protobuf message, the twin of the JSON case with the same `name`.
pub(super) fn protobuf_case(
    family: FixtureFamily,
    name: &str,
    message: &impl prost::Message,
) -> FixtureCase {
    protobuf_bytes_case(family, name, message.encode_to_vec())
}

/// A protobuf twin whose bytes the server encodes through its own helper.
pub(super) fn protobuf_bytes_case(
    family: FixtureFamily,
    name: &str,
    bytes: Vec<u8>,
) -> FixtureCase {
    let family_name = family_name(family);
    FixtureCase {
        family,
        encoding: FixtureEncoding::Protobuf,
        id: format!("{family_name}.{name}.protobuf"),
        path: format!("{family_name}/{name}.pb"),
        bytes,
    }
}

/// A multi-record stream at `<family>/<name>.ndjson`, framed by the server's own record encoder, so
/// every line, the last included, ends with a newline.
pub(super) fn ndjson_stream_case(
    family: FixtureFamily,
    name: &str,
    records: &[WireNdjsonRecord],
) -> FixtureCase {
    let family_name = family_name(family);
    let id = format!("{family_name}.{name}");
    let bytes = records
        .iter()
        .map(|record| {
            encode_ndjson_record(record)
                .unwrap_or_else(|error| panic!("fixture {id} does not encode: {error}"))
        })
        .collect::<String>()
        .into_bytes();
    FixtureCase {
        family,
        encoding: FixtureEncoding::Json,
        path: format!("{family_name}/{name}.ndjson"),
        id,
        bytes,
    }
}

/// The producer's one sort: by id, in `String` byte order, as the testkit loader checks it.
pub(super) fn sorted(mut cases: Vec<FixtureCase>) -> Vec<FixtureCase> {
    cases.sort_by(|left, right| left.id.cmp(&right.id));
    cases
}
