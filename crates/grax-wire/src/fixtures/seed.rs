//! The seed families. Request documents, each with its `RunRequest` twin.

use std::collections::BTreeMap;

use super::build::{json_case, protobuf_case};
use super::{FixtureCase, FixtureFamily};
use crate::proto::{self, ExecutionMode, Parameter, RequestedDeadline, RunRequest};
use crate::{
    WireCell, WireExecutionMode, WireFramingPreference, WireQueryHandle, WireRequest,
    WireRequestedDeadline, WireVersion, WIRE_VERSION,
};

const HANDLE: [u8; 16] = [
    0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff,
];

pub(super) fn cases() -> Vec<FixtureCase> {
    let mut cases = Vec::new();
    request_cases(&mut cases);
    cases
}

fn request_cases(cases: &mut Vec<FixtureCase>) {
    use WireExecutionMode::{Auto, Read, Write};
    use WireFramingPreference::{Json, Ndjson};
    let one = "RETURN 1 AS n";
    let params = BTreeMap::from([
        ("b".to_owned(), WireCell::Bool(true)),
        ("f".to_owned(), WireCell::Float(1.5)),
        ("i".to_owned(), WireCell::Int(42)),
        (
            "l".to_owned(),
            WireCell::List(vec![WireCell::Int(1), WireCell::Str("two".to_owned())]),
        ),
        (
            "m".to_owned(),
            WireCell::Map(BTreeMap::from([("k".to_owned(), WireCell::Int(3))])),
        ),
        ("n".to_owned(), WireCell::Null),
        ("s".to_owned(), WireCell::Str("text".to_owned())),
    ]);
    let name = BTreeMap::from([("name".to_owned(), WireCell::Str("fixture".to_owned()))]);
    let deadline = Some(WireRequestedDeadline { timeout_ms: 5_000 });
    let requests = [
        ("mode_auto", Auto, Json, one, BTreeMap::new(), None),
        ("mode_read", Read, Json, one, BTreeMap::new(), None),
        (
            "mode_write",
            Write,
            Json,
            "CREATE (:Fixture {name: $name})",
            name,
            None,
        ),
        ("framing_ndjson", Read, Ndjson, one, BTreeMap::new(), None),
        ("params", Read, Json, "RETURN $i AS i", params, None),
        (
            "requested_deadline",
            Read,
            Json,
            one,
            BTreeMap::new(),
            deadline,
        ),
    ];
    for (name, mode, framing, statement, params, requested_deadline) in requests {
        let request = WireRequest {
            query_handle: WireQueryHandle::from_bytes(HANDLE),
            requested_deadline,
            statement: statement.to_owned(),
            params,
            mode,
            framing,
            format_version: WireVersion::CURRENT,
        };
        cases.push(json_case(FixtureFamily::Request, name, &request));
        cases.push(protobuf_case(
            FixtureFamily::Request,
            name,
            &run_request(&request),
        ));
    }
}

/// Built field by field as a client builds it: no wire → protobuf request conversion exists, and
/// `RunRequest` has no framing field (gRPC `Run` always streams).
fn run_request(request: &WireRequest) -> RunRequest {
    let mode = match request.mode {
        WireExecutionMode::Auto => ExecutionMode::Auto,
        WireExecutionMode::Read => ExecutionMode::Read,
        WireExecutionMode::Write => ExecutionMode::Write,
    };
    RunRequest {
        format_version: WIRE_VERSION.0,
        statement: request.statement.clone(),
        parameters: request
            .params
            .iter()
            .map(|(name, cell)| Parameter {
                name: name.clone(),
                value: Some(
                    proto::wire_cell_to_checked_value(cell).unwrap_or_else(|error| {
                        panic!("parameter {name} does not encode: {error}")
                    }),
                ),
            })
            .collect(),
        mode: mode as i32,
        query_handle: Some(proto::wire_query_handle_to_proto(&request.query_handle)),
        requested_deadline: request
            .requested_deadline
            .map(|deadline| RequestedDeadline {
                timeout_ms: deadline.timeout_ms,
            }),
    }
}
