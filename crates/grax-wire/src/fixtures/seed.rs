//! The seed families: Request documents with their `RunRequest` twins, native values and the
//! value refusal boundary, and result cells. Value and Cell twins are `proto::Value`s.

use std::collections::BTreeMap;

use super::build::{json_case, protobuf_case};
use super::{FixtureCase, FixtureFamily};
use crate::proto::{self, ExecutionMode, Parameter, RequestedDeadline, RunRequest};
use crate::{
    WireCell, WireEdge, WireExecutionMode, WireFramingPreference, WireNode, WirePath,
    WireQueryHandle, WireRequest, WireRequestedDeadline, WireValue, WireVersion, WIRE_VERSION,
};
use grax_core::{DatabaseId, EdgeId, NodeId};

pub(super) const HANDLE: [u8; 16] = [
    0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff,
];

pub(super) fn cases() -> Vec<FixtureCase> {
    let mut cases = Vec::new();
    request_cases(&mut cases);
    value_cases(&mut cases);
    cell_cases(&mut cases);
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
                value: Some(checked(cell, name)),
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

/// A twin's value; a refusal here is a producer bug.
pub(super) fn checked(cell: &WireCell, what: &str) -> proto::Value {
    proto::wire_cell_to_checked_value(cell)
        .unwrap_or_else(|error| panic!("{what} does not encode: {error}"))
}

fn value_cases(cases: &mut Vec<FixtureCase>) {
    use WireValue::{Bool, Float, Int, List, Map, Null, Str};
    const MAX_SAFE: i64 = (1 << 53) - 1;
    let values = [
        ("null", Null),
        ("bool", Bool(true)),
        ("int_max_safe", Int(MAX_SAFE)),
        ("int_min_safe", Int(-MAX_SAFE)),
        ("float", Float(1.5)),
        ("float_zero", Float(0.0)),
        ("string", Str("text".to_owned())),
        ("list", List(vec![Int(1), Str("two".to_owned()), Null])),
        (
            "map",
            Map(BTreeMap::from([
                (
                    "a".to_owned(),
                    Map(BTreeMap::from([("b".to_owned(), List(vec![Bool(true)]))])),
                ),
                ("k".to_owned(), Int(3)),
            ])),
        ),
    ];
    for (name, value) in values {
        cases.push(json_case(FixtureFamily::Value, name, &value));
        let twin = checked(&native_cell(&value), name);
        cases.push(protobuf_case(FixtureFamily::Value, name, &twin));
    }
    // Well-formed cells outside the native model, encoded as cells; JSON only (division §3.6).
    let refusals = [
        ("refuse_unsafe_int", WireCell::Int(MAX_SAFE + 1)),
        ("refuse_inf", WireCell::Float(f64::INFINITY)),
        ("refuse_neg_zero", WireCell::Float(-0.0)),
        (
            "refuse_nested_neg_zero",
            WireCell::List(vec![WireCell::Float(-0.0)]),
        ),
        (
            "refuse_reserved_key",
            WireCell::Map(BTreeMap::from([(
                "$grax-user".to_owned(),
                WireCell::Int(1),
            )])),
        ),
        ("refuse_bytes", WireCell::Bytes(vec![0])),
    ];
    for (name, cell) in refusals {
        cases.push(json_case(FixtureFamily::Value, name, &cell));
    }
}

fn native_cell(value: &WireValue) -> WireCell {
    match value {
        WireValue::Null => WireCell::Null,
        WireValue::Bool(b) => WireCell::Bool(*b),
        WireValue::Int(n) => WireCell::Int(*n),
        WireValue::Float(f) => WireCell::Float(*f),
        WireValue::Str(s) => WireCell::Str(s.clone()),
        WireValue::List(items) => WireCell::List(items.iter().map(native_cell).collect()),
        WireValue::Map(map) => WireCell::Map(
            map.iter()
                .map(|(key, value)| (key.clone(), native_cell(value)))
                .collect(),
        ),
    }
}

/// The spec examples (spec :137-208, database `…1234`), a minimal path, and the database UUID
/// case, whose id spans every hex digit with the high bit set.
fn cell_cases(cases: &mut Vec<FixtureCase>) {
    let db = DatabaseId(0x1234);
    let props = |entries: Vec<(&str, WireCell)>| -> BTreeMap<String, WireCell> {
        entries
            .into_iter()
            .map(|(key, value)| (key.to_owned(), value))
            .collect()
    };
    let node = |db, id, labels: &[&str], props| {
        WireCell::Node(WireNode {
            db,
            id: NodeId(id),
            labels: labels.iter().map(|label| (*label).to_owned()).collect(),
            props,
        })
    };
    let ada = |props| node(db, 42, &["Person"], props);
    let name = |name: &str| WireCell::Str(name.to_owned());
    let cells = [
        (
            "node",
            ada(props(vec![
                ("age", WireCell::Int(36)),
                ("name", name("Ada")),
            ])),
        ),
        (
            "edge",
            WireCell::Edge(WireEdge {
                db,
                id: EdgeId(5),
                ty: "KNOWS".to_owned(),
                src: NodeId(42),
                dst: NodeId(43),
                props: props(vec![("since", WireCell::Int(2026))]),
            }),
        ),
        (
            "path",
            WireCell::Path(WirePath {
                db,
                nodes: vec![NodeId(42), NodeId(43)],
                edges: vec![EdgeId(5)],
            }),
        ),
        (
            "collect_node",
            WireCell::List(vec![
                ada(props(vec![("name", name("Ada"))])),
                node(db, 43, &["Person"], props(vec![("name", name("Grace"))])),
            ]),
        ),
        ("int_unsafe", WireCell::Int(1 << 53)),
        ("str_lookalike", name("9007199254740992")),
        ("float_neg_zero", WireCell::Float(-0.0)),
        ("float_nan", WireCell::Float(f64::NAN)),
        ("bytes", WireCell::Bytes(vec![0x00, 0x01, 0x02, 0xff])),
        (
            "map_escape",
            WireCell::Map(props(vec![
                ("$grax-user", name("literal")),
                ("plain", WireCell::Int(1)),
            ])),
        ),
        (
            "path_single_node",
            WireCell::Path(WirePath {
                db,
                nodes: vec![NodeId(42)],
                edges: Vec::new(),
            }),
        ),
        (
            "database_uuid",
            node(
                DatabaseId(0xfedc_ba98_7654_3210_0123_4567_89ab_cdef),
                1,
                &[],
                BTreeMap::new(),
            ),
        ),
    ];
    for (name, cell) in cells {
        cases.push(json_case(FixtureFamily::Cell, name, &cell));
        cases.push(protobuf_case(
            FixtureFamily::Cell,
            name,
            &checked(&cell, name),
        ));
    }
}
