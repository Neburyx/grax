//! The size limits of a request's parameters, at each limit and one byte over it, on the JSON and
//! the protobuf form. An answer value keeps its own limit.

use std::collections::BTreeMap;

use grax_wire::proto::{self, value::Kind};
use grax_wire::{
    decode_request, decode_request_with_limit, to_json, WireCell, WireError, WireExecutionMode,
    WireFramingPreference, WireQueryHandle, WireRequest, MAX_NESTING_DEPTH, MAX_PARAMETER_BYTES,
    MAX_VALUE_BYTES, WIRE_VERSION,
};
use prost::Message as _;

const TOO_LARGE: Result<(), WireError> = Err(WireError::ValueTooLarge);

/// The request holding one parameter written as `span`.
fn body(span: &str) -> Vec<u8> {
    format!(
        "{{\"format_version\":{},\"query_handle\":\"{}\",\"statement\":\"RETURN $p\",\
         \"mode\":\"read\",\"framing\":\"json\",\"params\":{{\"p\":{span}}}}}",
        WIRE_VERSION.0,
        WireQueryHandle::from_bytes([1; 16]).as_str(),
    )
    .into_bytes()
}

fn json(span: &str) -> Result<(), WireError> {
    decode_request(&body(span)).map(drop)
}

/// A JSON string of `len` bytes, its quotes included.
fn text(len: usize) -> String {
    format!("\"{}\"", "x".repeat(len - 2))
}

/// A JSON list of `len` bytes made of texts that are each within their own limit.
fn list(len: usize) -> String {
    const ITEM: usize = 1_000_000;
    let full = (len - 2) / (ITEM + 1);
    let mut items = vec![text(ITEM); full];
    items.push(text(len - 2 - full * (ITEM + 1)));
    let span = format!("[{}]", items.join(","));
    assert_eq!(span.len(), len);
    span
}

/// A `bytes` envelope of `len` bytes; `len - 24` must be a multiple of 4.
fn bytes(len: usize) -> String {
    let span = format!("{{\"$grax\":\"bytes\",\"v\":\"{}\"}}", "A".repeat(len - 24));
    assert_eq!(span.len(), len);
    span
}

#[test]
fn a_list_or_map_parameter_is_held_to_the_parameter_limit() {
    assert_eq!(MAX_PARAMETER_BYTES, 16 << 20);
    // A list, a map, and the escape of a map, which is a map too.
    let around = [
        ("", ""),
        ("{\"k\":", "}"),
        ("{\"$grax\":\"map\",\"v\":{\"$graxk\":", "}}"),
    ];
    for (open, close) in around {
        let span = |len: usize| format!("{open}{}{close}", list(len - open.len() - close.len()));
        assert_eq!(json(&span(MAX_PARAMETER_BYTES)), Ok(()));
        assert_eq!(json(&span(MAX_PARAMETER_BYTES + 1)), TOO_LARGE);
    }
}

#[test]
fn a_text_bytes_or_key_keeps_the_value_limit_wherever_it_is() {
    let wraps: [fn(String) -> String; 4] = [
        |v| v,
        |v| format!("[1,{v}]"),
        |v| format!("{{\"a\":{v}}}"),
        |v| format!("[[{{\"a\":[{v}]}}]]"),
    ];
    for wrap in wraps {
        assert_eq!(json(&wrap(text(MAX_VALUE_BYTES))), Ok(()));
        assert_eq!(json(&wrap(text(MAX_VALUE_BYTES + 1))), TOO_LARGE);
        assert_eq!(json(&wrap(bytes(MAX_VALUE_BYTES))), Ok(()));
        assert_eq!(json(&wrap(bytes(MAX_VALUE_BYTES + 4))), TOO_LARGE);
    }
    let keyed = |len: usize| format!("{{{}:1}}", text(len));
    assert_eq!(json(&keyed(MAX_VALUE_BYTES)), Ok(()));
    assert_eq!(json(&keyed(MAX_VALUE_BYTES + 1)), TOO_LARGE);
    // Every other envelope is one value, and an entity stays refused by its size first.
    let node = format!(
        "{{\"$grax\":\"node\",\"v\":{{\"db\":\"{}\",\"id\":\"1\",\"labels\":[{},{}],\"props\":{{}}}}}}",
        "0".repeat(32),
        text(600_000),
        text(600_000),
    );
    assert_eq!(json(&node), TOO_LARGE);
}

#[test]
fn a_long_envelope_is_refused_before_its_tag_or_payload_is_parsed() {
    // The lone surrogate fails a parse, so the size error shows that none was made.
    let long = format!("\"{}\\ud800\"", "x".repeat(3 << 20));
    assert!(matches!(json("\"\\ud800\""), Err(WireError::Codec(_))));
    for span in [
        format!("{{\"$grax\":{long},\"v\":1}}"),
        format!("{{\"$grax\":\"map\",\"v\":{long}}}"),
        format!("{{\"$grax\":[{long}],\"v\":1}}"),
        format!("{{\"$grax\":\"map\",\"v\":[{long}]}}"),
        format!("{{\"$grax\":\"int\",\"v\":{long}}}"),
        format!("{{\"$grax\":\"map\",\"v\":{long},\"w\":1}}"),
    ] {
        assert_eq!(json(&span), TOO_LARGE);
    }
}

#[test]
fn another_limit_can_be_passed_to_the_decoding() {
    let decode = |span: &str, limit| decode_request_with_limit(&body(span), limit).map(drop);
    let limit = 2 * MAX_VALUE_BYTES;
    assert_eq!(decode(&list(limit), limit), Ok(()));
    assert_eq!(decode(&list(limit + 1), limit), TOO_LARGE);
    assert_eq!(json(&list(limit + 1)), Ok(()));
    // The protobuf form takes the passed limit too.
    let over = list_of(vec![string(1_000_000); 3]);
    assert!(over.encoded_len() > limit);
    assert_eq!(run(over.clone()), Ok(()));
    let request = run_of(over);
    let read = proto::run_request_params_with_limit(&request, limit);
    assert_eq!(read.map(drop), TOO_LARGE);
    // Below the value limit it acts as the value limit.
    assert_eq!(decode(&text(MAX_VALUE_BYTES), 0), Ok(()));
    assert_eq!(decode(&list(MAX_VALUE_BYTES + 1), 0), TOO_LARGE);
}

#[test]
fn the_nesting_limit_of_a_parameter_is_unchanged() {
    let nested = |depth| format!("{}1{}", "[".repeat(depth), "]".repeat(depth));
    assert_eq!(json(&nested(MAX_NESTING_DEPTH)), Ok(()));
    assert_eq!(
        json(&nested(MAX_NESTING_DEPTH + 1)),
        Err(WireError::NestingTooDeep)
    );
}

fn request(cell: WireCell) -> WireRequest {
    WireRequest {
        query_handle: WireQueryHandle::from_bytes([1; 16]),
        requested_deadline: None,
        statement: "RETURN $p".to_owned(),
        params: BTreeMap::from([("p".to_owned(), cell)]),
        mode: WireExecutionMode::Read,
        framing: WireFramingPreference::Json,
        format_version: WIRE_VERSION,
    }
}

fn str_of(len: usize) -> WireCell {
    WireCell::Str("x".repeat(len - 2))
}

/// The cell of [`list`].
fn list_cell(len: usize) -> WireCell {
    let mut request = decode_request_with_limit(&body(&list(len)), len).unwrap();
    request.params.remove("p").unwrap()
}

#[test]
fn a_request_is_encoded_under_the_same_limits() {
    let encode = |cell| to_json(&request(cell));
    let answer = to_json(&list_cell(MAX_VALUE_BYTES + 1));
    assert_eq!(answer, Err(WireError::ValueTooLarge));
    let exact = list_cell(MAX_PARAMETER_BYTES);
    let sent = encode(exact.clone()).unwrap();
    assert_eq!(decode_request(sent.as_bytes()), Ok(request(exact)));
    let over = list_cell(MAX_PARAMETER_BYTES + 1);
    assert_eq!(encode(over), Err(WireError::ValueTooLarge));
    let inside = |len| WireCell::List(vec![str_of(len)]);
    assert!(encode(inside(MAX_VALUE_BYTES)).is_ok());
    assert_eq!(
        encode(inside(MAX_VALUE_BYTES + 1)),
        Err(WireError::ValueTooLarge)
    );
    let keyed = WireCell::Map(BTreeMap::from([(
        "k".repeat(MAX_VALUE_BYTES),
        WireCell::Null,
    )]));
    assert_eq!(encode(keyed), Err(WireError::ValueTooLarge));
}

fn value(kind: Kind) -> proto::Value {
    proto::Value { kind: Some(kind) }
}

fn run(p: proto::Value) -> Result<(), WireError> {
    proto::run_request_params(&run_of(p)).map(drop)
}

fn run_of(p: proto::Value) -> proto::RunRequest {
    proto::RunRequest {
        parameters: vec![proto::Parameter {
            name: "p".to_owned(),
            value: Some(p),
        }],
        ..Default::default()
    }
}

/// A protobuf text of `len` bytes encodes, near the value limit, to `len + 4`.
fn string(len: usize) -> proto::Value {
    value(Kind::StringValue("x".repeat(len)))
}

fn list_of(values: Vec<proto::Value>) -> proto::Value {
    value(Kind::ListValue(proto::ListValue { values }))
}

fn map_of(key: String, v: proto::Value) -> proto::Value {
    let entries = vec![proto::MapEntry {
        key,
        value: Some(v),
    }];
    value(Kind::MapValue(proto::MapValue { entries }))
}

#[test]
fn a_protobuf_list_or_map_parameter_is_held_to_the_parameter_limit() {
    let wraps: [fn(proto::Value) -> proto::Value; 2] = [|v| v, |v| map_of("k".to_owned(), v)];
    for wrap in wraps {
        let made = |last| {
            let mut items = vec![string(1_000_000); 16];
            items.push(string(last));
            wrap(list_of(items))
        };
        let short = made(500_000).encoded_len();
        for (len, expected) in [
            (MAX_PARAMETER_BYTES, Ok(())),
            (MAX_PARAMETER_BYTES + 1, TOO_LARGE),
        ] {
            let sized = made(500_000 + len - short);
            assert_eq!(sized.encoded_len(), len);
            assert_eq!(run(sized), expected);
        }
    }
}

#[test]
fn a_protobuf_text_bytes_or_key_keeps_the_value_limit_wherever_it_is() {
    let wraps: [fn(proto::Value) -> proto::Value; 3] = [
        |v| v,
        |v| list_of(vec![v]),
        |v| list_of(vec![map_of("a".to_owned(), list_of(vec![v]))]),
    ];
    let exact = MAX_VALUE_BYTES - 4;
    assert_eq!(string(exact).encoded_len(), MAX_VALUE_BYTES);
    for wrap in wraps {
        for (len, expected) in [(exact, Ok(())), (exact + 1, TOO_LARGE)] {
            assert_eq!(run(wrap(string(len))), expected);
            let bytes = value(Kind::BytesValue(vec![0; len]));
            assert_eq!(run(wrap(bytes)), expected);
        }
    }
    let keyed = |len| map_of("k".repeat(len), value(Kind::IntValue(1)));
    assert_eq!(run(keyed(exact)), Ok(()));
    assert_eq!(run(keyed(exact + 1)), TOO_LARGE);
}
