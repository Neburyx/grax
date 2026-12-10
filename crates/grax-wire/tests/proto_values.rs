//! Criterion 2b (division `plan/restore/stories/W4-division.md` W4-4): the protobuf value
//! conversions under spec :642-679, both `run_request_params` constraints, and the U-44
//! characterization. U-44 is decided by the owner (2026-12-07, "Keep 64, log for later"): depth 64
//! is enforced in both directions, and the decodable-depth tests below characterize the raw codec
//! gap. The checked response converter refuses cells past it (H1), and a gRPC Run request past it
//! gets a typed `InvalidArgument` at the decode boundary (H2).

use std::collections::BTreeMap;

use grax_core::{DatabaseId, EdgeId, NodeId};
use grax_wire::proto::{self, value::Kind, MapEntry, RowBatch, RunRequest, Value};
use grax_wire::{
    convert_wire_params, from_json, to_json, WireCell, WireEdge, WireError, WireNode, WirePath,
    MAX_VALUE_BYTES,
};
use prost::Message;

const SPEC: &str = include_str!("../../../spec/wire-format.md");

/// U-44 characterization (measured by `protobuf_decodable_depth_is_measured`): the deepest list
/// and map cells that decode as a `Row` value inside a `RowBatch` under prost's 100-level decode
/// limit (a list level costs 2 message levels, a map level 3). W5's parity generators stay at or
/// below these.
const PROTOBUF_DECODABLE_LIST_DEPTH: usize = 48;
const PROTOBUF_DECODABLE_MAP_DEPTH: usize = 32;
/// The same bounds for a `Parameter` value inside a `RunRequest` (one message level shallower,
/// which does not reach the next cell level). Past them the server's gRPC Run ingress answers
/// `InvalidArgument` (H2).
const RUN_REQUEST_DECODABLE_LIST_DEPTH: usize = 48;
const RUN_REQUEST_DECODABLE_MAP_DEPTH: usize = 32;
// The row batch is never the looser context, so its bounds are the carve-out.
const _: () = assert!(PROTOBUF_DECODABLE_LIST_DEPTH <= RUN_REQUEST_DECODABLE_LIST_DEPTH);
const _: () = assert!(PROTOBUF_DECODABLE_MAP_DEPTH <= RUN_REQUEST_DECODABLE_MAP_DEPTH);

// ---------------------------------------------------------------------------------------------
// Builders
// ---------------------------------------------------------------------------------------------

fn db(n: u128) -> DatabaseId {
    DatabaseId(n)
}

/// A cell whose deepest value (a `Null`) sits at depth `depth`.
fn nested_list(depth: usize) -> WireCell {
    (0..depth).fold(WireCell::Null, |cell, _| WireCell::List(vec![cell]))
}

fn nested_map(depth: usize) -> WireCell {
    (0..depth).fold(WireCell::Null, |cell, _| {
        WireCell::Map(BTreeMap::from([("k".to_owned(), cell)]))
    })
}

fn props(entries: &[(&str, WireCell)]) -> BTreeMap<String, WireCell> {
    entries
        .iter()
        .map(|(key, cell)| ((*key).to_owned(), cell.clone()))
        .collect()
}

fn node(props: BTreeMap<String, WireCell>) -> WireCell {
    WireCell::Node(WireNode {
        db: db(7),
        id: NodeId(3),
        labels: vec!["Person".to_owned(), "Admin".to_owned()],
        props,
    })
}

fn edge(props: BTreeMap<String, WireCell>) -> WireCell {
    WireCell::Edge(WireEdge {
        db: db(7),
        id: EdgeId(9),
        ty: "KNOWS".to_owned(),
        src: NodeId(3),
        dst: NodeId(4),
        props,
    })
}

fn path() -> WireCell {
    WireCell::Path(WirePath {
        db: db(u128::MAX - 1),
        nodes: vec![NodeId(1), NodeId(2), NodeId(u64::MAX)],
        edges: vec![EdgeId(5), EdgeId(u64::MAX)],
    })
}

fn value(kind: Kind) -> Value {
    Value { kind: Some(kind) }
}

fn entry(key: &str, value: Option<Value>) -> MapEntry {
    MapEntry {
        key: key.to_owned(),
        value,
    }
}

fn int(n: i64) -> Value {
    value(Kind::IntValue(n))
}

fn big_bytes(len: usize) -> Value {
    value(Kind::BytesValue(vec![0xab; len]))
}

fn proto_list(values: Vec<Value>) -> Value {
    value(Kind::ListValue(proto::ListValue { values }))
}

fn proto_map(entries: Vec<MapEntry>) -> Value {
    value(Kind::MapValue(proto::MapValue { entries }))
}

fn proto_node(db: Vec<u8>, properties: Vec<MapEntry>) -> Value {
    value(Kind::Node(proto::Node {
        db,
        id: 1,
        labels: vec![],
        properties,
    }))
}

fn proto_edge(db: Vec<u8>, properties: Vec<MapEntry>) -> Value {
    value(Kind::Edge(proto::Edge {
        db,
        id: 1,
        r#type: "T".to_owned(),
        src: 1,
        dst: 2,
        properties,
    }))
}

fn proto_path(db: Vec<u8>, nodes: usize, edges: usize) -> Value {
    value(Kind::Path(proto::Path {
        db,
        nodes: vec![1; nodes],
        edges: vec![2; edges],
    }))
}

/// Encode, decode as bytes, convert back.
fn through_bytes(cell: &WireCell) -> Result<WireCell, WireError> {
    let bytes = proto::wire_cell_to_value(cell).encode_to_vec();
    proto::value_to_wire_cell(&Value::decode(bytes.as_slice()).expect("decodes"))
}

/// One sample per `WireCell` variant.
fn samples() -> Vec<WireCell> {
    vec![
        WireCell::Null,
        WireCell::Bool(true),
        WireCell::Int(-7),
        WireCell::Float(1.5),
        WireCell::Str("s".to_owned()),
        WireCell::Bytes(vec![1, 2]),
        WireCell::List(vec![WireCell::Int(1), WireCell::Null, nested_list(3)]),
        WireCell::Map(props(&[("a", WireCell::Int(1)), ("b", nested_map(2))])),
        node(props(&[
            ("age", WireCell::Int(30)),
            ("tags", nested_list(2)),
        ])),
        edge(props(&[("since", WireCell::Float(-0.0))])),
        path(),
    ]
}

fn variant_name(cell: &WireCell) -> &'static str {
    match cell {
        WireCell::Null => "Null",
        WireCell::Bool(_) => "Bool",
        WireCell::Int(_) => "Int",
        WireCell::Float(_) => "Float",
        WireCell::Str(_) => "Str",
        WireCell::Bytes(_) => "Bytes",
        WireCell::List(_) => "List",
        WireCell::Map(_) => "Map",
        WireCell::Node(_) => "Node",
        WireCell::Edge(_) => "Edge",
        WireCell::Path(_) => "Path",
    }
}

fn arm_number(kind: &Kind) -> u32 {
    match kind {
        Kind::NullValue(_) => 1,
        Kind::BoolValue(_) => 2,
        Kind::IntValue(_) => 3,
        Kind::DoubleValue(_) => 4,
        Kind::StringValue(_) => 5,
        Kind::BytesValue(_) => 6,
        Kind::ListValue(_) => 7,
        Kind::MapValue(_) => 8,
        Kind::Node(_) => 9,
        Kind::Edge(_) => 10,
        Kind::Path(_) => 11,
    }
}

/// The spec :646-658 table as `logical WireCell name → arm number`.
fn spec_arms() -> BTreeMap<String, u32> {
    let header = "| # | case | logical `WireCell` |";
    let mut lines = SPEC.lines().skip_while(|line| line.trim() != header);
    assert!(lines.next().is_some(), "spec has no `{header}` table");
    lines.next().expect("separator row");
    let arms: BTreeMap<String, u32> = lines
        .take_while(|line| line.starts_with('|'))
        .map(|row| {
            let columns: Vec<&str> = row.trim().trim_matches('|').split('|').collect();
            let [number, _, cell] = columns[..] else {
                panic!("spec arm row `{row}` does not have 3 columns");
            };
            (
                cell.trim().trim_matches('`').to_owned(),
                number.trim().parse().expect("arm number"),
            )
        })
        .collect();
    assert_eq!(arms.len(), 11, "11 distinct WireCell cases");
    arms
}

// ---------------------------------------------------------------------------------------------
// Representation
// ---------------------------------------------------------------------------------------------

#[test]
fn every_cell_variant_round_trips_through_bytes() {
    for cell in samples() {
        // tests/phase5_gate.rs:6235-6238: `value_to_wire_cell(&wire_cell_to_value(&cell))`.
        assert_eq!(
            proto::value_to_wire_cell(&proto::wire_cell_to_value(&cell)).as_ref(),
            Ok(&cell)
        );
        assert_eq!(through_bytes(&cell), Ok(cell.clone()), "{cell:?}");
    }
}

#[test]
fn cell_variants_map_to_the_spec_arms() {
    let arms = spec_arms();
    let samples = samples();
    assert_eq!(samples.len(), arms.len());
    for cell in samples {
        let encoded = proto::wire_cell_to_value(&cell);
        let kind = encoded.kind.as_ref().expect("a kind is always set");
        assert_eq!(
            Some(&arm_number(kind)),
            arms.get(variant_name(&cell)),
            "{cell:?}"
        );
    }
}

#[test]
fn integers_are_native() {
    for n in [i64::MIN, i64::MAX, (1 << 53) + 1, -((1 << 53) + 1), 0] {
        let encoded = proto::wire_cell_to_value(&WireCell::Int(n));
        assert_eq!(encoded.kind, Some(Kind::IntValue(n)));
        assert_eq!(through_bytes(&WireCell::Int(n)), Ok(WireCell::Int(n)));
    }
}

#[test]
fn doubles_are_bit_exact() {
    let bits = [
        0x7ff8_0000_0000_0001, // quiet NaN with a payload
        0x7ff0_0000_0000_0001, // signalling NaN
        0xfff8_0000_0000_0000, // -NaN
        f64::INFINITY.to_bits(),
        f64::NEG_INFINITY.to_bits(),
        (-0.0f64).to_bits(),
        1, // smallest subnormal
        f64::MAX.to_bits(),
    ];
    for bits in bits {
        let cell = WireCell::Float(f64::from_bits(bits));
        let Some(Kind::DoubleValue(encoded)) = proto::wire_cell_to_value(&cell).kind else {
            panic!("a float is a double_value");
        };
        assert_eq!(encoded.to_bits(), bits);
        let Ok(WireCell::Float(decoded)) = through_bytes(&cell) else {
            panic!("a double_value is a float");
        };
        assert_eq!(decoded.to_bits(), bits, "{bits:#x}");
    }
}

#[test]
fn bytes_are_raw() {
    let raw = vec![0xff, 0xfe, 0x00, 0x80];
    let cell = WireCell::Bytes(raw.clone());
    assert_eq!(
        proto::wire_cell_to_value(&cell).kind,
        Some(Kind::BytesValue(raw))
    );
    assert_eq!(through_bytes(&cell), Ok(cell));
}

#[test]
fn maps_encode_ascending_and_decode_in_any_order() {
    let map = props(&[
        ("zeta", WireCell::Int(1)),
        ("$grax", WireCell::Str("literal".to_owned())),
        ("$graxv", WireCell::Null),
        ("alpha", WireCell::Bool(false)),
    ]);
    let Some(Kind::MapValue(encoded)) = proto::wire_cell_to_value(&WireCell::Map(map.clone())).kind
    else {
        panic!("a map is a map_value");
    };
    let keys: Vec<&str> = encoded.entries.iter().map(|e| e.key.as_str()).collect();
    assert_eq!(keys, ["$grax", "$graxv", "alpha", "zeta"]);

    let mut reversed = encoded.entries.clone();
    reversed.reverse();
    let mut rotated = encoded.entries.clone();
    rotated.rotate_left(1);
    for entries in [reversed.clone(), rotated] {
        assert_eq!(
            proto::value_to_wire_cell(&proto_map(entries)),
            Ok(WireCell::Map(map.clone()))
        );
    }

    let Some(Kind::Node(encoded)) = proto::wire_cell_to_value(&node(map.clone())).kind else {
        panic!("a node is a node");
    };
    let keys: Vec<&str> = encoded.properties.iter().map(|e| e.key.as_str()).collect();
    assert_eq!(keys, ["$grax", "$graxv", "alpha", "zeta"]);
    let Ok(WireCell::Node(decoded)) = proto::value_to_wire_cell(&proto_node(vec![0; 16], reversed))
    else {
        panic!("properties in any order decode");
    };
    assert_eq!(decoded.props, map);
}

#[test]
fn database_id_is_sixteen_big_endian_bytes() {
    let mut one = [0u8; 16];
    one[15] = 1;
    let cells = [
        WireCell::Node(WireNode {
            db: db(1),
            id: NodeId(0),
            labels: vec![],
            props: BTreeMap::new(),
        }),
        WireCell::Edge(WireEdge {
            db: db(1),
            id: EdgeId(0),
            ty: String::new(),
            src: NodeId(0),
            dst: NodeId(0),
            props: BTreeMap::new(),
        }),
        WireCell::Path(WirePath {
            db: db(1),
            nodes: vec![NodeId(0)],
            edges: vec![],
        }),
    ];
    for cell in cells {
        let encoded_db = match proto::wire_cell_to_value(&cell).kind {
            Some(Kind::Node(n)) => n.db,
            Some(Kind::Edge(e)) => e.db,
            Some(Kind::Path(p)) => p.db,
            other => panic!("unexpected {other:?}"),
        };
        assert_eq!(encoded_db, one);
        assert_eq!(through_bytes(&cell), Ok(cell));
    }
    let high = 0x8000_0000_0000_0000_0000_0000_0000_0001u128;
    let Some(Kind::Path(encoded)) = proto::wire_cell_to_value(&WireCell::Path(WirePath {
        db: db(high),
        nodes: vec![NodeId(1)],
        edges: vec![],
    }))
    .kind
    else {
        panic!("a path is a path");
    };
    assert_eq!(encoded.db, high.to_be_bytes());
    assert_eq!(through_bytes(&path()), Ok(path()));
}

// ---------------------------------------------------------------------------------------------
// Rejections
// ---------------------------------------------------------------------------------------------

#[test]
fn missing_kind_is_an_invalid_envelope() {
    let missing = Value { kind: None };
    for bad in [
        missing.clone(),
        proto_list(vec![int(1), missing.clone()]),
        proto_map(vec![entry("a", Some(missing.clone()))]),
        proto_list(vec![proto_list(vec![missing])]),
    ] {
        assert_eq!(
            proto::value_to_wire_cell(&bad),
            Err(WireError::InvalidEnvelope)
        );
    }
}

#[test]
fn duplicates_are_rejected() {
    let twice = || vec![entry("a", Some(int(1))), entry("a", Some(int(2)))];
    for bad in [
        proto_map(twice()),
        proto_node(vec![0; 16], twice()),
        proto_edge(vec![0; 16], twice()),
        proto_list(vec![proto_map(twice())]),
    ] {
        assert_eq!(
            proto::value_to_wire_cell(&bad),
            Err(WireError::DuplicateKey)
        );
    }
}

#[test]
fn entity_shape_faults_are_invalid_entity() {
    for len in [0, 15, 17] {
        for bad in [
            proto_node(vec![0; len], vec![]),
            proto_edge(vec![0; len], vec![]),
            proto_path(vec![0; len], 1, 0),
        ] {
            assert_eq!(
                proto::value_to_wire_cell(&bad),
                Err(WireError::InvalidEntity),
                "{len}"
            );
        }
    }
    for (nodes, edges) in [(0, 0), (1, 1), (3, 1), (2, 2)] {
        assert_eq!(
            proto::value_to_wire_cell(&proto_path(vec![0; 16], nodes, edges)),
            Err(WireError::InvalidEntity),
            "{nodes} nodes, {edges} edges"
        );
    }
    assert!(proto::value_to_wire_cell(&proto_path(vec![0; 16], 3, 2)).is_ok());
}

#[test]
fn absent_property_value_is_rejected_without_panic() {
    let deep = proto::wire_cell_to_value(&nested_list(64));
    for build in [proto_node, proto_edge] {
        assert_eq!(
            proto::value_to_wire_cell(&build(vec![0; 16], vec![entry("p", None)])),
            Err(WireError::InvalidEnvelope)
        );
        // The preflight skips the absent value; the sibling's depth 65 wins (depth first).
        assert_eq!(
            proto::value_to_wire_cell(&build(
                vec![0; 16],
                vec![entry("p", None), entry("q", Some(deep.clone()))]
            )),
            Err(WireError::NestingTooDeep)
        );
    }
    assert_eq!(
        proto::value_to_wire_cell(&proto_map(vec![entry("p", None)])),
        Err(WireError::InvalidEnvelope)
    );
}

// ---------------------------------------------------------------------------------------------
// Limits (constraints 1–2) and precedence
// ---------------------------------------------------------------------------------------------

#[test]
fn depth_64_is_accepted_and_65_rejected() {
    for (depth, expected) in [(64, true), (65, false)] {
        let check = |cell: WireCell| {
            let result = proto::value_to_wire_cell(&proto::wire_cell_to_value(&cell));
            match expected {
                true => assert_eq!(result, Ok(cell)),
                false => assert_eq!(result, Err(WireError::NestingTooDeep)),
            }
        };
        check(nested_list(depth));
        check(nested_map(depth));
        // A property value is one level below its entity.
        check(node(props(&[("p", nested_list(depth - 1))])));
        check(edge(props(&[("p", nested_map(depth - 1))])));
        check(WireCell::List(vec![node(props(&[(
            "p",
            nested_list(depth - 2),
        )]))]));
    }
}

/// A bytes value whose protobuf encoding is exactly `len` bytes.
fn bytes_value_of_encoded_len(len: usize) -> Value {
    let found = (len.saturating_sub(8)..len)
        .map(big_bytes)
        .find(|value| value.encoded_len() == len)
        .expect("a payload length hits the target");
    assert_eq!(found.encoded_len(), len);
    found
}

#[test]
fn size_limit_is_exact() {
    let at_cap = bytes_value_of_encoded_len(MAX_VALUE_BYTES);
    assert!(proto::value_to_wire_cell(&at_cap).is_ok());
    let over = bytes_value_of_encoded_len(MAX_VALUE_BYTES + 1);
    assert_eq!(
        proto::value_to_wire_cell(&over),
        Err(WireError::ValueTooLarge)
    );

    // Raw bytes count unexpanded: base64 makes this cell too large for JSON, not for protobuf.
    let cell = WireCell::Bytes(vec![0xab; 800_000]);
    assert_eq!(to_json(&cell), Err(WireError::ValueTooLarge));
    assert_eq!(
        proto::value_to_wire_cell(&proto::wire_cell_to_value(&cell)),
        Ok(cell)
    );
}

#[test]
fn limit_precedence_is_depth_then_size_then_structure() {
    let deep = proto::wire_cell_to_value(&nested_list(65));
    let huge = big_bytes(MAX_VALUE_BYTES);
    let missing = Value { kind: None };
    let cases = [
        (
            proto_list(vec![deep.clone(), huge.clone()]),
            WireError::NestingTooDeep,
        ),
        (
            proto_list(vec![missing.clone(), huge.clone()]),
            WireError::ValueTooLarge,
        ),
        (
            proto_map(vec![
                entry("a", Some(int(1))),
                entry("a", Some(int(2))),
                entry("b", Some(deep.clone())),
            ]),
            WireError::NestingTooDeep,
        ),
        (
            proto_list(vec![proto_path(vec![0; 3], 1, 1), huge]),
            WireError::ValueTooLarge,
        ),
        (proto_list(vec![missing, deep]), WireError::NestingTooDeep),
    ];
    for (bad, expected) in cases {
        assert_eq!(proto::value_to_wire_cell(&bad), Err(expected.clone()));
    }
}

#[test]
fn run_request_params_matches_the_consumer_shape() {
    let parameter = |name: &str, value: Option<Value>| proto::Parameter {
        name: name.to_owned(),
        value,
    };
    let request = |parameters| RunRequest {
        statement: "RETURN $a AS a".to_owned(),
        parameters,
        ..Default::default()
    };

    // grpc.rs:1329-1330.
    let good = request(vec![
        parameter(
            "b",
            Some(proto::wire_cell_to_value(&WireCell::Str("x".to_owned()))),
        ),
        parameter("a", Some(proto::wire_cell_to_value(&WireCell::Int(1)))),
    ]);
    let cells = proto::run_request_params(&good).expect("valid parameters");
    assert_eq!(
        cells,
        BTreeMap::from([
            ("a".to_owned(), WireCell::Int(1)),
            ("b".to_owned(), WireCell::Str("x".to_owned())),
        ])
    );
    let params = convert_wire_params(&cells).expect("plain values convert");
    assert_eq!(params.len(), 2);
    assert!(matches!(params["a"], grax_core::Value::Int(1)));

    let cases = [
        (
            vec![parameter("p", Some(int(1))), parameter("p", Some(int(2)))],
            WireError::DuplicateKey,
        ),
        (vec![parameter("p", None)], WireError::InvalidEnvelope),
        (
            vec![parameter("p", Some(Value { kind: None }))],
            WireError::InvalidEnvelope,
        ),
        (
            vec![parameter(
                "p",
                Some(proto::wire_cell_to_value(&nested_map(65))),
            )],
            WireError::NestingTooDeep,
        ),
        (
            vec![parameter("p", Some(big_bytes(MAX_VALUE_BYTES)))],
            WireError::ValueTooLarge,
        ),
        (
            vec![parameter("p", Some(proto_map(vec![entry("k", None)])))],
            WireError::InvalidEnvelope,
        ),
    ];
    for (parameters, expected) in cases {
        assert_eq!(
            proto::run_request_params(&request(parameters)),
            Err(expected.clone())
        );
        assert_eq!(expected.code(), grax_core::ErrorCode::InvalidArgument);
    }

    let deepest = request(vec![parameter(
        "p",
        Some(proto::wire_cell_to_value(&nested_list(64))),
    )]);
    assert!(proto::run_request_params(&deepest).is_ok());

    // An entity parameter passes here; `convert_wire_params` is the one that rejects it.
    let entity = request(vec![parameter(
        "n",
        Some(proto::wire_cell_to_value(&path())),
    )]);
    let cells = proto::run_request_params(&entity).expect("entities pass through");
    assert_eq!(
        convert_wire_params(&cells).err(),
        Some(WireError::InvalidEntity)
    );
}

#[test]
fn row_to_wire_cells_matches_the_consumer_shape() {
    // phase5_fixture_corpus.rs:644-647.
    let row = proto::Row {
        values: vec![proto::wire_cell_to_value(&WireCell::Str("a".to_string()))],
    };
    let cells = proto::row_to_wire_cells(&row).expect("must convert");
    assert_eq!(cells, vec![WireCell::Str("a".to_string())]);

    let cells: Vec<WireCell> = samples();
    let row = proto::Row {
        values: cells.iter().map(proto::wire_cell_to_value).collect(),
    };
    assert_eq!(proto::row_to_wire_cells(&row), Ok(cells));

    let bad = proto::Row {
        values: vec![int(1), Value { kind: None }],
    };
    assert_eq!(
        proto::row_to_wire_cells(&bad),
        Err(WireError::InvalidEnvelope)
    );
}

// ---------------------------------------------------------------------------------------------
// U-44 characterization (owner decision 2026-12-07: "Keep 64, log for later")
// ---------------------------------------------------------------------------------------------

fn row_batch_with(cell: &WireCell) -> RowBatch {
    RowBatch {
        format_version: 2,
        handle: None,
        body: Some(proto::row_batch::Body::Rows(proto::Rows {
            rows: vec![proto::Row {
                values: vec![proto::wire_cell_to_value(cell)],
            }],
        })),
    }
}

fn row_batch_decodes(cell: &WireCell) -> bool {
    let batch = row_batch_with(cell);
    let decoded = RowBatch::decode(batch.encode_to_vec().as_slice());
    decoded.is_ok_and(|decoded| {
        assert_eq!(decoded, batch);
        true
    })
}

fn run_request_decodes(cell: &WireCell) -> bool {
    let request = RunRequest {
        parameters: vec![proto::Parameter {
            name: "p".to_owned(),
            value: Some(proto::wire_cell_to_value(cell)),
        }],
        ..Default::default()
    };
    let decoded = RunRequest::decode(request.encode_to_vec().as_slice());
    decoded.is_ok_and(|decoded| {
        assert_eq!(decoded, request);
        true
    })
}

/// The deepest cell that decodes, asserting a single threshold below `MAX_NESTING_DEPTH`.
fn decodable_bound(decodes: fn(&WireCell) -> bool, build: fn(usize) -> WireCell) -> usize {
    let results: Vec<bool> = (0..=64).map(|depth| decodes(&build(depth))).collect();
    let bound = results
        .iter()
        .rposition(|&ok| ok)
        .expect("a shallow cell decodes");
    assert!(results[..=bound].iter().all(|&ok| ok), "{results:?}");
    assert!(results[bound + 1..].iter().all(|&ok| !ok), "{results:?}");
    assert!(
        bound < 64,
        "no gap below MAX_NESTING_DEPTH: U-44 would be moot"
    );
    bound
}

#[test]
fn protobuf_decodable_depth_is_measured() {
    let measured = [
        decodable_bound(row_batch_decodes, nested_list),
        decodable_bound(row_batch_decodes, nested_map),
        decodable_bound(run_request_decodes, nested_list),
        decodable_bound(run_request_decodes, nested_map),
    ];
    assert_eq!(
        measured,
        [
            PROTOBUF_DECODABLE_LIST_DEPTH,
            PROTOBUF_DECODABLE_MAP_DEPTH,
            RUN_REQUEST_DECODABLE_LIST_DEPTH,
            RUN_REQUEST_DECODABLE_MAP_DEPTH,
        ]
    );
}

/// The raw U-44 codec gap: a spec-valid cell one level past the decodable bound is valid JSON,
/// converts to protobuf both ways in memory (unchecked), and still cannot be decoded from a
/// `RowBatch`. It stays characterization: the checked response converter refuses such a cell (H1).
#[test]
fn cells_past_the_decodable_bound_are_valid_json_but_undecodable_protobuf() {
    for cell in [
        nested_list(PROTOBUF_DECODABLE_LIST_DEPTH + 1),
        nested_map(PROTOBUF_DECODABLE_MAP_DEPTH + 1),
    ] {
        assert_eq!(cell.validate(), Ok(()));
        let json = to_json(&cell).expect("valid JSON");
        assert_eq!(from_json::<WireCell>(&json), Ok(cell.clone()));
        assert_eq!(
            proto::value_to_wire_cell(&proto::wire_cell_to_value(&cell)),
            Ok(cell.clone())
        );
        let bytes = row_batch_with(&cell).encode_to_vec();
        assert!(RowBatch::decode(bytes.as_slice()).is_err());
    }
}
