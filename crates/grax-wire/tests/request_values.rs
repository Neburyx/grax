//! `decode_query_request` and `run_request_values` against the two-step decoding they stand for,
//! `decode_request` or `run_request_params` followed by `convert_wire_params`: the same values and
//! the same errors, their text and position included.

use std::collections::{BTreeMap, BTreeSet};

use grax_core::Value;
use grax_wire::proto::{self, value::Kind};
use grax_wire::{
    convert_wire_params, decode_query_request, decode_query_request_with_limit,
    decode_request_with_limit, WireError, WireQueryHandle, MAX_NESTING_DEPTH, MAX_PARAMETER_BYTES,
    MAX_VALUE_BYTES, WIRE_VERSION,
};
use proptest::prelude::*;
use proptest::strategy::ValueTree;
use proptest::test_runner::TestRunner;
use prost::Message as _;

/// The request whose `params` member is written as `params`.
fn body(params: &str) -> Vec<u8> {
    format!(
        "{{\"format_version\":{},\"query_handle\":\"{}\",\"statement\":\"RETURN $p\",\
         \"mode\":\"read\",\"framing\":\"json\",\"params\":{params}}}",
        WIRE_VERSION.0,
        WireQueryHandle::from_bytes([1; 16]).as_str(),
    )
    .into_bytes()
}

/// Every text, byte value and list holds no more than it needs.
fn assert_exact(value: &Value) {
    match value {
        Value::Null | Value::Bool(_) | Value::Int(_) | Value::Float(_) => {}
        Value::Str(s) => assert_eq!(s.capacity(), s.len()),
        Value::Bytes(b) => assert_eq!(b.capacity(), b.len()),
        Value::List(items) => {
            assert_eq!(items.capacity(), items.len());
            items.iter().for_each(assert_exact);
        }
        Value::Map(map) => map.iter().for_each(|(key, value)| {
            assert_eq!(key.capacity(), key.len());
            assert_exact(value);
        }),
    }
}

/// The bits of every NaN, which all print alike; any other float is told apart as it prints.
fn nan_bits(value: &Value, bits: &mut Vec<u64>) {
    match value {
        Value::Float(f) if f.is_nan() => bits.push(f.to_bits()),
        Value::List(items) => items.iter().for_each(|item| nan_bits(item, bits)),
        Value::Map(map) => map.values().for_each(|item| nan_bits(item, bits)),
        _ => {}
    }
}

/// The parameters in name order, in a form that tells `-0.0` from `0.0`, `1` from `1.0` and one
/// NaN from another.
fn shown<'a>(params: impl IntoIterator<Item = (&'a String, &'a Value)>) -> String {
    let ordered: BTreeMap<_, _> = params.into_iter().collect();
    let mut bits = Vec::new();
    ordered
        .values()
        .for_each(|value| nan_bits(value, &mut bits));
    if bits.is_empty() {
        format!("{ordered:?}")
    } else {
        format!("{ordered:?} {bits:x?}")
    }
}

/// Decodes `bytes` both ways, requires one outcome and gives it.
fn same_json(bytes: &[u8], limit: usize) -> Result<String, WireError> {
    let old = decode_request_with_limit(bytes, limit).map(|request| {
        let params = convert_wire_params(&request.params).map(|p| shown(&p));
        let head = format!(
            "{:?}",
            (
                request.query_handle,
                request.requested_deadline,
                request.statement,
                request.mode,
                request.framing
            )
        );
        (head, params)
    });
    let new = decode_query_request_with_limit(bytes, limit).map(|request| {
        let params = request.params.map(|params| {
            params.iter().for_each(|(name, value)| {
                assert_eq!(name.capacity(), name.len());
                assert_exact(value);
            });
            shown(&params)
        });
        let head = format!(
            "{:?}",
            (
                request.query_handle,
                request.requested_deadline,
                request.statement,
                request.mode,
                request.framing
            )
        );
        (head, params)
    });
    let text = || String::from_utf8_lossy(&bytes[..bytes.len().min(600)]).into_owned();
    assert_eq!(new, old, "{}", text());
    // An entity's refusal comes after the request has decoded, so it is kept apart.
    match new {
        Ok((_, Ok(params))) => Ok(params),
        Ok((_, Err(error))) => Err(error),
        Err(error) => Err(error),
    }
}

fn same_span(span: &str) -> Result<String, WireError> {
    same_json(&body(&format!("{{\"p\":{span}}}")), MAX_PARAMETER_BYTES)
}

const DB: &str = "\"000000000000000000000000000000ff\"";

fn node(props: &str) -> String {
    format!(
        "{{\"$grax\":\"node\",\"v\":{{\"db\":{DB},\"id\":\"1\",\"labels\":[\"L\"],\"props\":{props}}}}}"
    )
}

fn edge(props: &str) -> String {
    format!(
        "{{\"v\":{{\"db\":{DB},\"id\":\"1\",\"type\":\"T\",\"src\":\"2\",\"dst\":\"3\",\"props\":{props}}},\"$grax\":\"edge\"}}"
    )
}

/// Spans that between them reach every branch of the decoding.
fn corpus() -> Vec<String> {
    let mut spans: Vec<String> = [
        "null",
        "true",
        "false",
        "0",
        "-0",
        "1",
        "-7",
        "1.0",
        "-0.0",
        "0.0",
        "1e0",
        "1E+3",
        "1e-400",
        "1e400",
        "-1e400",
        "2.5e-3",
        "9007199254740991",
        "-9007199254740991",
        "9007199254740992",
        "18446744073709551615",
        "18446744073709551616",
        "-9223372036854775809",
        "123456789012345678901234567890",
        r#""""#,
        r#""x""#,
        "\"é\"",
        r#""\u00e9\n\"""#,
        r#""\ud83d\ude00""#,
        r#""\ud800""#,
        r#""\udc00""#,
        r#""$grax""#,
        "[]",
        " [ ] ",
        "[1,2,3]",
        "[[],[[]],{}]",
        "[1 , \"a,]}\" ,\t{\"a\" : [ ] }\n]",
        "{}",
        r#"{"b":1,"a":2}"#,
        r#"{"a":1,"a":2}"#,
        r#"{"a":1,"\u0061":2}"#,
        r#"{"a":1,"\ud800":2}"#,
        "{\"a\":1,\n \"\\ud800\":2}",
        r#"{"a":{"a":1,"a":2},"a":3}"#,
        // The members are taken in key order, so the fault under "a" wins.
        r#"{"b":1e400,"a":9007199254740992}"#,
        r#"[1e400,9007199254740992]"#,
        r#"{"$graxa":1}"#,
        r#"{"a":{"$graxa":1}}"#,
        r#"{"$grax":"int","v":"9007199254740992"}"#,
        r#"{"v":"-9223372036854775808","$grax":"int"}"#,
        r#"{"$grax":"int","v":"1"}"#,
        r#"{"$grax":"int","v":"+9007199254740992"}"#,
        r#"{"$grax":"int","v":9007199254740992}"#,
        r#"{"$grax":"int","v":[[[[1]]]]}"#,
        r#"{"$grax":"int","v":{"a":1,"a":1}}"#,
        r#"{"$grax":"f64","v":"nan"}"#,
        r#"{"$grax":"f64","v":"inf"}"#,
        r#"{"$grax":"f64","v":"-inf"}"#,
        r#"{"$grax":"f64","v":"-0"}"#,
        r#"{"$grax":"f64","v":"1"}"#,
        r#"{"$grax":"bytes","v":""}"#,
        r#"{"$grax":"bytes","v":"AQI="}"#,
        r#"{"$grax":"bytes","v":"AQID"}"#,
        r#"{"$grax":"bytes","v":"AQ"}"#,
        r#"{"$grax":"bytes","v":1}"#,
        r#"{"$grax":"map","v":{"$grax":1,"a":[1]}}"#,
        r#"{"$grax":"map","v":{"a":1}}"#,
        r#"{"$grax":"map","v":[1]}"#,
        r#"{"$grax":"map","v":1e400}"#,
        r#"{"$grax":"map","v":"\ud800"}"#,
        r#"{"$grax":"map","v":{"$graxa":1,"$graxa":2}}"#,
        r#"{"$grax":"unknown","v":{"a":1,"a":2}}"#,
        r#"{"$grax":1,"v":1}"#,
        r#"{"$grax":[1],"v":1}"#,
        r#"{"$grax":{"a":1,"a":2},"v":1}"#,
        r#"{"$grax":1e400,"v":1}"#,
        r#"{"$grax":"\ud800","v":1}"#,
        r#"{"$grax":"int"}"#,
        r#"{"$grax":"int","v":"1","w":1}"#,
        r#"{"$grax":"int","$grax":"int","v":"1"}"#,
        r#"{"$grax":"path","v":1}"#,
        r#"{"$grax":"node","v":[1]}"#,
        r#"{"$grax":"node","v":{"db":1,"db":1}}"#,
        r#"{"$grax":"node","v":{}}"#,
    ]
    .into_iter()
    .map(str::to_owned)
    .collect();
    let path = |nodes: &str| {
        format!("{{\"$grax\":\"path\",\"v\":{{\"db\":{DB},\"nodes\":{nodes},\"edges\":[\"1\"]}}}}")
    };
    let good = [node("{\"a\":[1]}"), edge("{}"), path("[\"1\",\"2\"]")];
    for entity in &good {
        // The entity alone, then with a fault after it, which wins.
        spans.push(entity.clone());
        spans.push(format!("[{entity},9007199254740992]"));
        spans.push(format!("[{entity},1]"));
    }
    spans.push(path("[\"1\"]"));
    spans.push(path("[\"01\",\"2\"]"));
    for props in ["1", "[]", "\"\\ud800\"", "{\"a\":9007199254740992}"] {
        spans.push(node(props));
        spans.push(edge(props));
    }
    let whole = node("{}");
    for (from, to) in [
        (DB, "\"00\""),
        (DB, "1"),
        (DB, "[1]"),
        (DB, "{\"a\":1,\"a\":1}"),
        ("\"id\":\"1\"", "\"id\":\"01\""),
        ("[\"L\"]", "[1]"),
        ("[\"L\"]", "\"L\""),
        ("[\"L\"]", "{}"),
        ("\"labels\"", "\"label\""),
        ("\"props\":{}", "\"props\":{},\"more\":1"),
    ] {
        spans.push(whole.replacen(from, to, 1));
    }
    spans
}

#[test]
fn every_span_of_the_corpus_decodes_as_before() {
    for span in corpus() {
        let _ = same_span(&span);
        // One level down in a list and in a map, and beside a second parameter.
        let _ = same_span(&format!("[0,{span}]"));
        let _ = same_span(&format!("{{\"k\":{span}}}"));
        for params in [
            format!("{{\"z\":9007199254740992,\"p\":{span}}}"),
            format!("{{\"p\":{span},\"a\":{}}}", node("{}")),
            format!(" {{ \"p\" : {span} }} "),
        ] {
            let _ = same_json(&body(&params), MAX_PARAMETER_BYTES);
        }
    }
}

#[test]
fn numbers_keep_their_forms() {
    assert_eq!(same_span("-0.0"), Err(WireError::InvalidEnvelope));
    assert_eq!(same_span("1.0").unwrap(), r#"{"p": Float(1.0)}"#);
    assert_eq!(same_span("1E+3").unwrap(), r#"{"p": Float(1000.0)}"#);
    assert_eq!(
        same_span("18446744073709551616"),
        Err(WireError::InvalidTaggedInt)
    );
    assert_eq!(
        same_span(r#"{"$grax":"f64","v":"-0"}"#).unwrap(),
        r#"{"p": Float(-0.0)}"#
    );
    assert_eq!(same_span(&node("{}")), Err(WireError::InvalidEntity));
}

#[test]
fn requests_that_fail_before_or_at_params_decode_as_before() {
    for params in [
        "[]",
        "null",
        "1",
        "1e400",
        "\"x\"",
        "\"\\ud800\"",
        "{\"\\ud800\":1}",
    ] {
        let _ = same_json(&body(params), MAX_PARAMETER_BYTES);
    }
    for params in [
        "{\"b\":1,\"a\":1,\"b\":2}",
        "{\"b\":9007199254740992,\"a\":1e400}",
    ] {
        assert!(same_json(&body(params), MAX_PARAMETER_BYTES).is_err());
    }
    let mut invalid = body("{\"p\":\"?\"}");
    let at = invalid.iter().rposition(|b| *b == b'?').unwrap();
    invalid[at] = 0xff;
    assert!(same_json(&invalid, MAX_PARAMETER_BYTES).is_err());
    assert!(same_json(b"{\"format_version\":3}", MAX_PARAMETER_BYTES).is_err());
    let whole = body("{}");
    assert!(same_json(&whole[..whole.len() - 1], MAX_PARAMETER_BYTES).is_err());
    assert!(decode_query_request(&whole)
        .unwrap()
        .params
        .unwrap()
        .is_empty());
}

#[test]
fn nesting_is_held_to_the_same_depth() {
    let wraps: [(&str, &str); 3] = [
        ("[", "]"),
        ("{\"k\":", "}"),
        ("{\"$grax\":\"map\",\"v\":{\"$graxk\":", "}}"),
    ];
    let mut outcomes = BTreeSet::new();
    for (open, close) in wraps {
        for depth in MAX_NESTING_DEPTH - 2..=MAX_NESTING_DEPTH + 2 {
            for leaf in ["1", "[]", "{}", &node("{\"a\":[[1]]}"), "1e400"] {
                let span = format!("{}{leaf}{}", open.repeat(depth), close.repeat(depth));
                outcomes.insert(format!("{:?}", same_span(&span).map(drop)));
            }
        }
    }
    assert!(outcomes.contains("Ok(())"));
    assert!(outcomes.contains("Err(NestingTooDeep)"));
    // Far deeper than any recursion could follow.
    let deep = format!("{}{}", "[".repeat(1 << 20), "]".repeat(1 << 20));
    assert_eq!(same_span(&deep), Err(WireError::NestingTooDeep));
}

#[test]
fn sizes_are_held_to_the_same_limits() {
    let text = |len: usize| format!("\"{}\"", "x".repeat(len - 2));
    let bytes = |len: usize| format!("{{\"$grax\":\"bytes\",\"v\":\"{}\"}}", "A".repeat(len - 24));
    let long = text(2 * MAX_VALUE_BYTES);
    let mut spans = vec![
        text(MAX_VALUE_BYTES),
        text(MAX_VALUE_BYTES + 1),
        bytes(MAX_VALUE_BYTES),
        bytes(MAX_VALUE_BYTES + 4),
        format!("{{{}:1}}", text(MAX_VALUE_BYTES)),
        format!("{{{}:1}}", text(MAX_VALUE_BYTES + 1)),
        node(&format!("{{\"a\":{}}}", text(MAX_VALUE_BYTES - 200))),
        node(&format!("{{\"a\":{long}}}")),
        format!("{{\"$grax\":\"map\",\"v\":{{\"$graxk\":{long}}}}}"),
        format!(
            "{{\"$grax\":\"map\",\"v\":{{\"$graxk\":[{0},{0}]}}}}",
            text(600_000)
        ),
    ];
    for envelope in [
        format!("{{\"$grax\":{long},\"v\":1}}"),
        format!("{{\"$grax\":\"map\",\"v\":{long}}}"),
        format!("{{\"$grax\":[{long}],\"v\":1}}"),
        format!("{{\"$grax\":\"map\",\"v\":[{long}]}}"),
        format!("{{\"$grax\":\"int\",\"v\":{long}}}"),
        format!("{{\"$grax\":\"map\",\"v\":{long},\"w\":1}}"),
    ] {
        spans.push(envelope);
    }
    for span in &spans {
        let _ = same_span(span);
        let _ = same_span(&format!("[1,{span}]"));
    }
    let list = format!("[{0},{0},{0}]", text(1_000_000));
    let params = body(&format!("{{\"p\":{list}}}"));
    assert!(same_json(&params, list.len()).is_ok());
    assert_eq!(
        same_json(&params, list.len() - 1),
        Err(WireError::ValueTooLarge)
    );
    assert!(same_json(&body(&format!("{{\"p\":{}}}", text(MAX_VALUE_BYTES))), 0).is_ok());
}

#[test]
fn a_long_envelope_whose_short_tag_is_no_string_is_refused_as_too_large() {
    let long = format!("\"{}\"", "x".repeat(MAX_VALUE_BYTES / 2));
    for tag in ["1", "[\"map\"]"] {
        // The payload takes the envelope over the value limit; the tag stays far below it.
        let span = format!("{{\"$grax\":{tag},\"v\":[{long},{long}]}}");
        assert_eq!(same_span(&span), Err(WireError::ValueTooLarge), "{tag}");
    }
}

fn pick(choices: &'static [&'static str]) -> impl Strategy<Value = String> {
    proptest::sample::select(choices).prop_map(str::to_owned)
}

fn object(members: Vec<(String, String)>) -> String {
    let members: Vec<_> = members
        .into_iter()
        .map(|(key, value)| format!("{key}:{value}"))
        .collect();
    format!("{{{}}}", members.join(","))
}

/// A span of JSON, mostly well formed as a cell.
fn span() -> impl Strategy<Value = String> {
    let leaf = prop_oneof![
        8 => pick(&["null", "true", "0", "-7", "1.5", "\"x\"", "\"é\"", "\"\\n\"", "[]", "{}"]),
        1 => pick(&["-0", "-0.0", "1e3", "1e400", "9007199254740992", "18446744073709551616",
            "\"\\ud800\""]),
        1 => pick(&[r#"{"$grax":"int","v":"9007199254740992"}"#, r#"{"$grax":"f64","v":"nan"}"#,
            r#"{"$grax":"bytes","v":"AQI="}"#, r#"{"$grax":"int","v":"1"}"#]),
    ];
    leaf.prop_recursive(5, 40, 4, |inner| {
        let key = prop_oneof![
            12 => pick(&["\"a\"", "\"b\"", "\"c\"", "\"d\""]),
            1 => pick(&["\"\\u0061\"", "\"$grax\"", "\"$graxk\"", "\"v\"", "\"\\udc00\""]),
        ];
        let members = proptest::collection::vec((key, inner.clone()), 0..4).boxed();
        let tag = prop_oneof![
            8 => pick(&["\"map\"", "\"node\"", "\"edge\""]),
            1 => pick(&["\"path\"", "\"int\"", "\"zz\"", "1", "[]"]),
        ];
        let escaped = members.clone().prop_map(|mut members| {
            members.push(("\"$graxk\"".to_owned(), "1".to_owned()));
            object(members)
        });
        // An entity's members, now and then one of them replaced, dropped or added.
        let entity = (
            any::<bool>(),
            members.clone(),
            proptest::option::weighted(0.15, (0..6usize, proptest::option::of(inner.clone()))),
        )
            .prop_map(|(is_node, props, fault)| {
                let mut members: Vec<(String, String)> = vec![("db", DB), ("id", "\"1\"")]
                    .into_iter()
                    .map(|(k, v)| (format!("\"{k}\""), v.to_owned()))
                    .collect();
                if is_node {
                    members.push(("\"labels\"".into(), "[\"L\"]".into()));
                } else {
                    for (k, v) in [("type", "\"T\""), ("src", "\"2\""), ("dst", "\"3\"")] {
                        members.push((format!("\"{k}\""), v.to_owned()));
                    }
                }
                members.push(("\"props\"".into(), object(props)));
                if let Some((at, value)) = fault {
                    let at = at % members.len();
                    match value {
                        Some(value) => members[at].1 = value,
                        None => drop(members.remove(at)),
                    }
                }
                let tag = if is_node { "\"node\"" } else { "\"edge\"" };
                object(vec![
                    ("\"$grax\"".to_owned(), tag.to_owned()),
                    ("\"v\"".to_owned(), object(members)),
                ])
            });
        prop_oneof![
            3 => proptest::collection::vec(inner.clone(), 0..4)
                .prop_map(|items| format!("[{}]", items.join(" , "))),
            3 => members.prop_map(object),
            1 => (tag, prop_oneof![escaped.clone(), inner.clone()], any::<bool>()).prop_map(
                |(tag, payload, tag_first)| {
                    let mut members = vec![
                        ("\"$grax\"".to_owned(), tag),
                        ("\"v\"".to_owned(), payload),
                    ];
                    if !tag_first {
                        members.reverse();
                    }
                    object(members)
                }
            ),
            1 => escaped.prop_map(|map| format!("{{\"$grax\":\"map\",\"v\":{map}}}")),
            2 => entity,
        ]
    })
}

/// A request body, now and then with a byte of it changed or its end cut off.
fn request_bytes() -> impl Strategy<Value = Vec<u8>> {
    let params = proptest::collection::vec((pick(&["\"p\"", "\"q\"", "\"a\""]), span()), 0..3);
    let damage = proptest::option::weighted(0.1, (any::<prop::sample::Index>(), any::<u8>()));
    (params, damage).prop_map(|(params, damage)| {
        let mut bytes = body(&object(params));
        if let Some((at, byte)) = damage {
            let at = at.index(bytes.len());
            if byte < 32 {
                bytes.truncate(at);
            } else {
                bytes[at] = byte;
            }
        }
        bytes
    })
}

/// The name of an outcome, without a codec error's text.
fn kind(outcome: &Result<String, WireError>) -> String {
    match outcome {
        Ok(_) => "Ok".to_owned(),
        Err(WireError::Codec(_)) => "Codec".to_owned(),
        Err(error) => format!("{error:?}"),
    }
}

#[test]
fn generated_requests_decode_as_before() {
    let mut runner = TestRunner::deterministic();
    let strategy = request_bytes();
    let mut seen = BTreeMap::new();
    for _ in 0..20_000 {
        let bytes = strategy.new_tree(&mut runner).unwrap().current();
        *seen
            .entry(kind(&same_json(&bytes, MAX_PARAMETER_BYTES)))
            .or_insert(0) += 1;
    }
    // Each outcome the generator is meant to reach was compared many times.
    for expected in [
        "Ok",
        "Codec",
        "DuplicateKey",
        "InvalidEntity",
        "InvalidEnvelope",
        "InvalidTaggedInt",
        "MapEscapeRequired",
        "UnknownTag",
    ] {
        assert!(seen.get(expected) >= Some(&20), "{expected}: {seen:?}");
    }
}

fn proto_value() -> impl Strategy<Value = proto::Value> {
    let value = |kind| proto::Value { kind: Some(kind) };
    let db = || prop_oneof![9 => Just(vec![0u8; 16]), 1 => Just(vec![0u8; 3])];
    let leaf = prop_oneof![
        1 => Just(proto::Value { kind: None }),
        3 => Just(value(Kind::NullValue(proto::NullValue {}))),
        3 => any::<bool>().prop_map(move |b| value(Kind::BoolValue(b))),
        3 => any::<i64>().prop_map(move |n| value(Kind::IntValue(n))),
        3 => any::<f64>().prop_map(move |f| value(Kind::DoubleValue(f))),
        3 => ".{0,4}".prop_map(move |s| value(Kind::StringValue(s))),
        3 => proptest::collection::vec(any::<u8>(), 0..4)
            .prop_map(move |b| value(Kind::BytesValue(b))),
        1 => (db(), 0..3usize).prop_map(move |(db, edges)| value(Kind::Path(proto::Path {
            db,
            nodes: vec![1, 2],
            edges: vec![3; edges],
        }))),
    ];
    leaf.prop_recursive(4, 40, 14, move |inner| {
        let entry = ("[a-n]", proptest::option::weighted(0.95, inner.clone()))
            .prop_map(|(key, value)| proto::MapEntry { key, value });
        let entries = proptest::collection::vec(entry, 0..14).boxed();
        prop_oneof![
            3 => proptest::collection::vec(inner, 0..4)
                .prop_map(move |values| value(Kind::ListValue(proto::ListValue { values }))),
            3 => entries
                .clone()
                .prop_map(move |entries| value(Kind::MapValue(proto::MapValue { entries }))),
            1 => (db(), entries.clone()).prop_map(move |(db, properties)| {
                value(Kind::Node(proto::Node {
                    db,
                    id: 1,
                    labels: vec!["L".to_owned()],
                    properties,
                }))
            }),
            1 => (db(), entries).prop_map(move |(db, properties)| {
                value(Kind::Edge(proto::Edge {
                    db,
                    id: 1,
                    r#type: "T".to_owned(),
                    src: 2,
                    dst: 3,
                    properties,
                }))
            }),
        ]
    })
}

fn parameters() -> impl Strategy<Value = Vec<proto::Parameter>> {
    let parameter = ("[pqr]", proptest::option::weighted(0.95, proto_value()))
        .prop_map(|(name, value)| proto::Parameter { name, value });
    proptest::collection::vec(parameter, 0..3)
}

fn same_proto(parameters: Vec<proto::Parameter>, limit: usize) -> Result<String, WireError> {
    let request = proto::RunRequest {
        parameters: parameters.clone(),
        ..Default::default()
    };
    // As a server receives them: decoded from bytes, so that no text holds more than it needs.
    // Nesting past the codec's own limit cannot be decoded and is converted as built.
    let decoded = proto::RunRequest::decode(request.encode_to_vec().as_slice());
    let exact = decoded.is_ok();
    let parameters = decoded.map_or(parameters, |decoded| decoded.parameters);
    let old = proto::run_request_params_with_limit(&request, limit)
        .and_then(|cells| convert_wire_params(&cells))
        .map(|params| shown(&params));
    let new = proto::run_request_values_with_limit(parameters, limit).map(|params| {
        if exact {
            params.iter().for_each(|(name, value)| {
                assert_eq!(name.capacity(), name.len());
                assert_exact(value);
            });
        }
        shown(&params)
    });
    assert_eq!(new, old, "{:?}", request.parameters);
    new
}

#[test]
fn generated_protobuf_parameters_convert_as_before() {
    let mut runner = TestRunner::deterministic();
    let strategy = parameters();
    let mut seen = BTreeMap::new();
    for _ in 0..20_000 {
        let parameters = strategy.new_tree(&mut runner).unwrap().current();
        *seen
            .entry(kind(&same_proto(parameters, MAX_PARAMETER_BYTES)))
            .or_insert(0) += 1;
    }
    for expected in ["Ok", "DuplicateKey", "InvalidEntity", "InvalidEnvelope"] {
        assert!(seen.get(expected) >= Some(&50), "{expected}: {seen:?}");
    }
}

#[test]
fn protobuf_limits_and_precedence_are_as_before() {
    let value = |kind| proto::Value { kind: Some(kind) };
    let parameter = |name: &str, v: proto::Value| proto::Parameter {
        name: name.to_owned(),
        value: Some(v),
    };
    let null = || value(Kind::NullValue(proto::NullValue {}));
    let nested = |depth| {
        (0..depth).fold(null(), |inner, _| {
            value(Kind::ListValue(proto::ListValue {
                values: vec![inner],
            }))
        })
    };
    for depth in [MAX_NESTING_DEPTH, MAX_NESTING_DEPTH + 1] {
        let _ = same_proto(vec![parameter("p", nested(depth))], MAX_PARAMETER_BYTES);
    }
    let string = |len| value(Kind::StringValue("x".repeat(len)));
    for len in [MAX_VALUE_BYTES - 4, MAX_VALUE_BYTES - 3] {
        let _ = same_proto(vec![parameter("p", string(len))], MAX_PARAMETER_BYTES);
        let keyed = value(Kind::MapValue(proto::MapValue {
            entries: vec![proto::MapEntry {
                key: "k".repeat(len),
                value: Some(null()),
            }],
        }));
        let _ = same_proto(vec![parameter("p", keyed)], MAX_PARAMETER_BYTES);
    }
    // A map over one node, which is rebuilt.
    let entries = (0..100)
        .map(|n| proto::MapEntry {
            key: format!("{n:03}"),
            value: Some(null()),
        })
        .collect();
    let map = value(Kind::MapValue(proto::MapValue { entries }));
    assert!(same_proto(vec![parameter("p", map)], MAX_PARAMETER_BYTES).is_ok());
    // An entity is refused only after the parameters behind it have passed.
    let path = value(Kind::Path(proto::Path {
        db: vec![0; 16],
        nodes: vec![1],
        edges: vec![],
    }));
    let both = vec![
        parameter("a", path.clone()),
        parameter("b", proto::Value { kind: None }),
    ];
    assert_eq!(
        same_proto(both, MAX_PARAMETER_BYTES),
        Err(WireError::InvalidEnvelope)
    );
    assert_eq!(
        same_proto(vec![parameter("a", path)], MAX_PARAMETER_BYTES),
        Err(WireError::InvalidEntity)
    );
}

#[test]
fn protobuf_floats_keep_their_bits() {
    let value = |kind| proto::Value { kind: Some(kind) };
    // Quiet, negative, signalling, with a payload, and every bit set.
    for bits in [
        0x7ff8_0000_0000_0000_u64,
        0xfff8_0000_0000_0000,
        0x7ff0_0000_0000_0001,
        0x7ff8_dead_beef_0001,
        u64::MAX,
    ] {
        let float = value(Kind::DoubleValue(f64::from_bits(bits)));
        let list = value(Kind::ListValue(proto::ListValue {
            values: vec![float.clone()],
        }));
        let map = value(Kind::MapValue(proto::MapValue {
            entries: vec![proto::MapEntry {
                key: "k".to_owned(),
                value: Some(float.clone()),
            }],
        }));
        let parameters: Vec<_> = [("a", float), ("b", list), ("c", map)]
            .into_iter()
            .map(|(name, v)| proto::Parameter {
                name: name.to_owned(),
                value: Some(v),
            })
            .collect();
        assert!(same_proto(parameters.clone(), MAX_PARAMETER_BYTES).is_ok());
        let params = proto::run_request_values(parameters).unwrap();
        let mut kept = Vec::new();
        for name in ["a", "b", "c"] {
            nan_bits(&params[name], &mut kept);
        }
        assert_eq!(kept, [bits; 3]);
    }
}

#[test]
fn protobuf_size_and_depth_are_refused_where_they_should_be() {
    let value = |kind| proto::Value { kind: Some(kind) };
    let parameter = |name: &str, v: proto::Value| proto::Parameter {
        name: name.to_owned(),
        value: Some(v),
    };
    let null = || value(Kind::NullValue(proto::NullValue {}));
    let string = || value(Kind::StringValue("x".repeat(700_000)));
    let list = |values| value(Kind::ListValue(proto::ListValue { values }));
    let size = |v: &proto::Value| v.encoded_len();
    // What the call itself answers, after it has been compared with the two-step conversion.
    let outcome =
        |parameters: Vec<proto::Parameter>, limit| same_proto(parameters, limit).map(drop);

    let long = list(vec![string(), string()]);
    let limit = size(&long);
    assert!(limit > MAX_VALUE_BYTES);
    assert_eq!(outcome(vec![parameter("p", long.clone())], limit), Ok(()));
    assert_eq!(
        outcome(vec![parameter("p", long.clone())], limit - 1),
        Err(WireError::ValueTooLarge)
    );
    // Beside a fault of structure the earlier parameter wins.
    let absent = proto::Parameter {
        name: "q".to_owned(),
        value: None,
    };
    assert_eq!(
        outcome(
            vec![parameter("p", long.clone()), absent.clone()],
            limit - 1
        ),
        Err(WireError::ValueTooLarge)
    );
    assert_eq!(
        outcome(vec![absent, parameter("p", long)], limit - 1),
        Err(WireError::InvalidEnvelope)
    );
    // Within one parameter the size comes before a repeated key.
    let entry = || proto::MapEntry {
        key: "k".to_owned(),
        value: Some(string()),
    };
    let repeated = value(Kind::MapValue(proto::MapValue {
        entries: vec![entry(), entry()],
    }));
    let limit = size(&repeated);
    assert_eq!(
        outcome(vec![parameter("p", repeated.clone())], limit),
        Err(WireError::DuplicateKey)
    );
    assert_eq!(
        outcome(vec![parameter("p", repeated)], limit - 1),
        Err(WireError::ValueTooLarge)
    );

    let nested = |depth, leaf: proto::Value| (0..depth).fold(leaf, |inner, _| list(vec![inner]));
    assert_eq!(
        outcome(
            vec![parameter("p", nested(MAX_NESTING_DEPTH, null()))],
            MAX_VALUE_BYTES
        ),
        Ok(())
    );
    assert_eq!(
        outcome(
            vec![parameter("p", nested(MAX_NESTING_DEPTH + 1, null()))],
            MAX_VALUE_BYTES
        ),
        Err(WireError::NestingTooDeep)
    );
    // Too deep and too large: the depth is looked at first.
    let both = nested(MAX_NESTING_DEPTH + 1, list(vec![string(), string()]));
    assert_eq!(
        outcome(vec![parameter("p", both)], MAX_VALUE_BYTES),
        Err(WireError::NestingTooDeep)
    );
}
