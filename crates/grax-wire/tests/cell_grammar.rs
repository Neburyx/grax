//! Criterion 2a-ii: `from_json` decodes non-entity cells strictly and round-trips them byte-exact
//! (spec :8-73).

use std::collections::BTreeMap;

use grax_wire::{from_json, to_json, WireCell, WireError};
use proptest::prelude::*;
use serde::{Deserialize, Serialize, Serializer};

fn map(entries: &[(&str, WireCell)]) -> WireCell {
    WireCell::Map(
        entries
            .iter()
            .map(|(key, value)| ((*key).to_owned(), value.clone()))
            .collect::<BTreeMap<_, _>>(),
    )
}

fn str_cell(s: &str) -> WireCell {
    WireCell::Str(s.to_owned())
}

fn assert_round_trips(cases: &[(&str, WireCell)]) {
    for (json, cell) in cases {
        let decoded = from_json::<WireCell>(json).unwrap_or_else(|e| panic!("{json}: {e:?}"));
        assert_eq!(&decoded, cell, "{json}");
        assert_eq!(to_json(&decoded).unwrap(), *json);
    }
}

fn assert_rejects(cases: &[(&str, WireError)]) {
    for (json, expected) in cases {
        assert_eq!(
            from_json::<WireCell>(json).unwrap_err(),
            *expected,
            "{json}"
        );
    }
}

/// `depth` nested `map` escapes around `0`: two JSON objects per cell level.
fn nested_map_escapes(depth: usize) -> (String, WireCell) {
    let mut json = "0".to_owned();
    let mut cell = WireCell::Int(0);
    for _ in 0..depth {
        json = format!(r#"{{"$grax":"map","v":{{"$grax-k":{json}}}}}"#);
        cell = map(&[("$grax-k", cell)]);
    }
    (json, cell)
}

#[test]
fn spec_non_entity_examples_round_trip_byte_exact() {
    assert_round_trips(&[
        (
            r#"{"$grax":"int","v":"9007199254740992"}"#,
            WireCell::Int(9_007_199_254_740_992),
        ),
        (r#""9007199254740992""#, str_cell("9007199254740992")),
        (r#"{"$grax":"f64","v":"-0"}"#, WireCell::Float(-0.0)),
        (r#"{"$grax":"f64","v":"nan"}"#, WireCell::Float(f64::NAN)),
        (
            r#"{"$grax":"bytes","v":"AAEC/w=="}"#,
            WireCell::Bytes(vec![0x00, 0x01, 0x02, 0xff]),
        ),
        (
            r#"{"$grax":"map","v":{"$grax-user":"literal","plain":1}}"#,
            map(&[
                ("$grax-user", str_cell("literal")),
                ("plain", WireCell::Int(1)),
            ]),
        ),
    ]);
    assert_ne!(
        from_json::<WireCell>(r#"{"$grax":"int","v":"9007199254740992"}"#).unwrap(),
        from_json::<WireCell>(r#""9007199254740992""#).unwrap()
    );
}

#[test]
fn phase5_gate_non_entity_rows_round_trip() {
    // grax-server/tests/phase5_gate.rs:889-941, the non-entity rows.
    assert_round_trips(&[
        (
            r#"{"$grax":"int","v":"9007199254740992"}"#,
            WireCell::Int(9_007_199_254_740_992),
        ),
        (r#""9007199254740992""#, str_cell("9007199254740992")),
        ("0.0", WireCell::Float(0.0)),
        (r#"{"$grax":"f64","v":"-0"}"#, WireCell::Float(-0.0)),
        (r#"{"$grax":"f64","v":"nan"}"#, WireCell::Float(f64::NAN)),
        (
            r#"{"$grax":"f64","v":"inf"}"#,
            WireCell::Float(f64::INFINITY),
        ),
        (
            r#"{"$grax":"f64","v":"-inf"}"#,
            WireCell::Float(f64::NEG_INFINITY),
        ),
        (
            r#"{"$grax":"bytes","v":"3q2+7w=="}"#,
            WireCell::Bytes(vec![0xde, 0xad, 0xbe, 0xef]),
        ),
        (
            r#"{"$grax":"map","v":{"$grax-user":"literal"}}"#,
            map(&[("$grax-user", str_cell("literal"))]),
        ),
    ]);
    let positive = from_json::<WireCell>("0.0").unwrap();
    let negative = from_json::<WireCell>(r#"{"$grax":"f64","v":"-0"}"#).unwrap();
    assert_ne!(positive, negative);
}

#[test]
fn phase5_gate_rejections_are_typed() {
    // grax-server/tests/phase5_gate.rs:943-979.
    assert_rejects(&[
        (r#"{"$grax":"mystery","v":1}"#, WireError::UnknownTag),
        (
            r#"{"$grax":"int","v":"9007199254740992","x":0}"#,
            WireError::InvalidEnvelope,
        ),
        (r#"{"$grax":"int"}"#, WireError::InvalidEnvelope),
        (
            r#"{"$grax":"int","$grax":"int","v":"9007199254740992"}"#,
            WireError::DuplicateKey,
        ),
        (
            r#"{"$grax":"bytes","v":"AQI"}"#,
            WireError::NonCanonicalBase64,
        ),
        (
            r#"{"$grax":"int","v":"09007199254740992"}"#,
            WireError::InvalidTaggedInt,
        ),
        (r#"{"$grax":"int","v":"7"}"#, WireError::InvalidTaggedInt),
        (r#"{"$grax-user":1}"#, WireError::MapEscapeRequired),
    ]);
}

#[test]
fn duplicate_keys_are_rejected_at_every_site() {
    assert_rejects(&[
        (
            r#"{"$grax":"int","v":"9007199254740992","v":"9007199254740993"}"#,
            WireError::DuplicateKey,
        ),
        (r#"{"a":1,"a":2}"#, WireError::DuplicateKey),
        (
            r#"{"$grax":"map","v":{"$grax-k":1,"$grax-k":2}}"#,
            WireError::DuplicateKey,
        ),
        (r#"[0,{"a":{"b":1,"b":1}}]"#, WireError::DuplicateKey),
    ]);
}

#[test]
fn envelope_member_and_tag_faults() {
    assert_rejects(&[
        (r#"{"$grax":"f64"}"#, WireError::InvalidEnvelope),
        (r#"{"$grax":"f64","w":"nan"}"#, WireError::InvalidEnvelope),
        (
            r#"{"v":"nan","$grax":"f64","w":2}"#,
            WireError::InvalidEnvelope,
        ),
        (r#"{"$grax":1,"v":"x"}"#, WireError::InvalidEnvelope),
        (r#"{"$grax":null,"v":"x"}"#, WireError::InvalidEnvelope),
        (r#"{"$grax":["int"],"v":"x"}"#, WireError::InvalidEnvelope),
        (
            r#"{"$grax":"INT","v":"9007199254740992"}"#,
            WireError::UnknownTag,
        ),
        (r#"{"$grax":"","v":1}"#, WireError::UnknownTag),
        (
            r#"{"$grax":"mystery","v":{"a":1,"a":2}}"#,
            WireError::UnknownTag,
        ),
        (r#"{"$grax":"mystery","v":1e400}"#, WireError::UnknownTag),
    ]);
}

#[test]
fn tagged_payload_faults() {
    let mut cases = Vec::new();
    for bad in [
        "7",
        "-9007199254740991",
        "0",
        "-0",
        "+9007199254740992",
        "09007199254740992",
        "9223372036854775808",
        "",
        "1e16",
        " 9007199254740992",
    ] {
        cases.push((
            format!(r#"{{"$grax":"int","v":"{bad}"}}"#),
            WireError::InvalidTaggedInt,
        ));
    }
    for bad in ["NaN", "Infinity", "+inf", "0", "-0.0", "1.5", ""] {
        cases.push((
            format!(r#"{{"$grax":"f64","v":"{bad}"}}"#),
            WireError::InvalidEnvelope,
        ));
    }
    for bad in ["AQI", "AQJ=", "AQI==", "-_8=", "AQI=\\n"] {
        cases.push((
            format!(r#"{{"$grax":"bytes","v":"{bad}"}}"#),
            WireError::NonCanonicalBase64,
        ));
    }
    for (tag, payload) in [
        ("int", "9007199254740992"),
        ("f64", "0"),
        ("bytes", "[1]"),
        ("map", "[1]"),
        ("map", r#"{"plain":1}"#),
        ("map", "{}"),
    ] {
        cases.push((
            format!(r#"{{"$grax":"{tag}","v":{payload}}}"#),
            WireError::InvalidEnvelope,
        ));
    }
    let cases: Vec<(&str, WireError)> = cases
        .iter()
        .map(|(json, error)| (json.as_str(), error.clone()))
        .collect();
    assert_rejects(&cases);
}

#[test]
fn unescaped_reserved_keys_are_rejected() {
    assert_rejects(&[
        (r#"{"$grax-user":1}"#, WireError::MapEscapeRequired),
        (r#"{"plain":1,"$graxy":2}"#, WireError::MapEscapeRequired),
        (r#"[{"$grax-k":1}]"#, WireError::MapEscapeRequired),
        (
            r#"{"$grax":"map","v":{"$grax-k":{"$grax-j":1}}}"#,
            WireError::MapEscapeRequired,
        ),
    ]);
}

#[test]
fn bare_non_canonical_numbers_are_rejected() {
    assert_rejects(&[
        ("9007199254740992", WireError::InvalidTaggedInt),
        ("-9007199254740992", WireError::InvalidTaggedInt),
        ("18446744073709551615", WireError::InvalidTaggedInt),
        ("18446744073709551616", WireError::InvalidTaggedInt),
        ("-9223372036854775809", WireError::InvalidTaggedInt),
        ("-0", WireError::InvalidEnvelope),
        ("-0.0", WireError::InvalidEnvelope),
        ("-1e-400", WireError::InvalidEnvelope),
    ]);
}

#[test]
fn accepted_edge_cases() {
    assert_round_trips(&[
        ("9007199254740991", WireCell::Int(9_007_199_254_740_991)),
        ("-9007199254740991", WireCell::Int(-9_007_199_254_740_991)),
        (
            r#"{"$grax":"int","v":"-9223372036854775808"}"#,
            WireCell::Int(i64::MIN),
        ),
        (
            r#"{"$grax":"int","v":"9223372036854775807"}"#,
            WireCell::Int(i64::MAX),
        ),
        (r#""$grax""#, str_cell("$grax")),
        (
            r#"{"$grax":"map","v":{"$grax":1}}"#,
            map(&[("$grax", WireCell::Int(1))]),
        ),
        (
            r#"[null,true,{"a$grax":[]}]"#,
            WireCell::List(vec![
                WireCell::Null,
                WireCell::Bool(true),
                map(&[("a$grax", WireCell::List(Vec::new()))]),
            ]),
        ),
    ]);
}

#[test]
fn syntax_failures_surface_as_codec_errors() {
    let oversized = "x".repeat(3 << 20);
    for json in ["", "xxx", "[1,]", "1 2", r#"{"a":}"#, oversized.as_str()] {
        assert!(
            matches!(from_json::<WireCell>(json), Err(WireError::Codec(_))),
            "{}",
            &json[..json.len().min(16)]
        );
    }
}

#[derive(Debug, Deserialize)]
struct Holder {
    cell: WireCell,
    cells: Vec<WireCell>,
}

#[test]
fn wire_cell_inside_containers_uses_the_owned_span_entry() {
    let json = r#"{"cell":{"$grax":"bytes","v":"AQ=="},"cells":[1,{"$grax":"f64","v":"inf"}]}"#;
    let expected_cells = vec![WireCell::Int(1), WireCell::Float(f64::INFINITY)];

    let borrowed: Holder = from_json(json).unwrap();
    assert_eq!(borrowed.cell, WireCell::Bytes(vec![1]));
    assert_eq!(borrowed.cells, expected_cells);

    let streamed: Holder = serde_json::from_reader(json.as_bytes()).unwrap();
    assert_eq!(streamed.cell, WireCell::Bytes(vec![1]));
    assert_eq!(streamed.cells, expected_cells);

    assert_eq!(
        from_json::<Holder>(r#"{"cell":{"a":1,"a":2},"cells":[]}"#).unwrap_err(),
        WireError::DuplicateKey
    );
    assert_eq!(
        from_json::<Holder>(r#"{"cell":0,"cells":[{"$grax":"mystery","v":1}]}"#).unwrap_err(),
        WireError::UnknownTag
    );
    assert_eq!(
        from_json::<Vec<WireCell>>(r#"[{"$grax":"f64","v":"-0"},"x"]"#).unwrap(),
        vec![WireCell::Float(-0.0), str_cell("x")]
    );
}

#[test]
fn depth_64_map_escapes_and_lists_decode() {
    let (json, cell) = nested_map_escapes(64);
    assert!(
        serde_json::from_str::<serde_json::Value>(&json).is_err(),
        "64 map escapes must exceed serde_json's own recursion limit"
    );
    assert_round_trips(&[(json.as_str(), cell.clone())]);

    let holder: Holder = from_json(&format!(r#"{{"cell":{json},"cells":[{json}]}}"#)).unwrap();
    assert_eq!(holder.cell, cell);
    assert_eq!(holder.cells, vec![cell]);

    let mut list = WireCell::Int(0);
    for _ in 0..64 {
        list = WireCell::List(vec![list]);
    }
    let lists = format!("{}0{}", "[".repeat(64), "]".repeat(64));
    assert_round_trips(&[(lists.as_str(), list)]);
}

struct FailingValue;

impl Serialize for FailingValue {
    fn serialize<S: Serializer>(&self, _: S) -> Result<S::Ok, S::Error> {
        Err(serde::ser::Error::custom("refused"))
    }
}

#[test]
fn to_json_maps_serializer_failures_to_codec() {
    assert_eq!(
        to_json(&FailingValue).unwrap_err(),
        WireError::Codec("refused".to_owned())
    );
}

/// Finite floats with short decimals, which serde_json's default parser reproduces exactly, plus
/// the four exceptional values.
fn float_strategy() -> impl Strategy<Value = f64> {
    prop_oneof![
        (-(1i32 << 20)..(1 << 20), 0u32..10).prop_map(|(m, k)| f64::from(m) / f64::from(1u32 << k)),
        Just(f64::NAN),
        Just(f64::INFINITY),
        Just(f64::NEG_INFINITY),
        Just(-0.0),
    ]
}

fn cell_strategy() -> impl Strategy<Value = WireCell> {
    let leaf = prop_oneof![
        Just(WireCell::Null),
        any::<bool>().prop_map(WireCell::Bool),
        any::<i64>().prop_map(WireCell::Int),
        float_strategy().prop_map(WireCell::Float),
        any::<String>().prop_map(WireCell::Str),
        proptest::collection::vec(any::<u8>(), 0..16).prop_map(WireCell::Bytes),
    ];
    leaf.prop_recursive(4, 48, 6, |inner| {
        prop_oneof![
            proptest::collection::vec(inner.clone(), 0..6).prop_map(WireCell::List),
            proptest::collection::btree_map("[a-z]{0,4}|\\$grax[a-z-]{0,4}", inner, 0..6)
                .prop_map(WireCell::Map),
        ]
    })
}

proptest! {
    #[test]
    fn non_entity_cells_round_trip(cell in cell_strategy()) {
        let json = to_json(&cell).unwrap();
        let decoded = from_json::<WireCell>(&json).unwrap();
        prop_assert_eq!(&decoded, &cell);
        prop_assert_eq!(to_json(&decoded).unwrap(), json);
    }
}
