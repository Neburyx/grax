//! Criterion 2a-i: `to_json` encodes every non-entity `WireCell` canonically (spec :8-73).

use std::collections::BTreeMap;
use std::path::PathBuf;

use grax_wire::{to_json, WireCell};

fn spec_text() -> String {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../spec/wire-format.md");
    std::fs::read_to_string(&path)
        .unwrap_or_else(|e| panic!("failed to read `{}`: {e}", path.display()))
}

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

fn assert_encodes(cases: &[(WireCell, &str)]) {
    for (cell, exact) in cases {
        assert_eq!(to_json(cell).unwrap(), *exact, "{cell:?}");
    }
}

#[test]
fn spec_non_entity_examples_encode_byte_exact() {
    // spec :169-208, the four non-entity examples.
    let examples = [
        (
            WireCell::Int(9_007_199_254_740_992),
            r#"{"$grax":"int","v":"9007199254740992"}"#,
        ),
        (str_cell("9007199254740992"), r#""9007199254740992""#),
        (WireCell::Float(-0.0), r#"{"$grax":"f64","v":"-0"}"#),
        (WireCell::Float(f64::NAN), r#"{"$grax":"f64","v":"nan"}"#),
        (
            WireCell::Bytes(vec![0x00, 0x01, 0x02, 0xff]),
            r#"{"$grax":"bytes","v":"AAEC/w=="}"#,
        ),
        (
            map(&[
                ("$grax-user", str_cell("literal")),
                ("plain", WireCell::Int(1)),
            ]),
            r#"{"$grax":"map","v":{"$grax-user":"literal","plain":1}}"#,
        ),
    ];
    let spec = spec_text();
    for (_, exact) in &examples {
        assert!(spec.contains(exact), "{exact} is not a spec example");
    }
    assert_encodes(&examples);
    // The prose of the exceptional-float example (spec :186-187).
    assert_encodes(&[
        (WireCell::Float(0.0), "0.0"),
        (
            WireCell::Float(f64::INFINITY),
            r#"{"$grax":"f64","v":"inf"}"#,
        ),
        (
            WireCell::Float(f64::NEG_INFINITY),
            r#"{"$grax":"f64","v":"-inf"}"#,
        ),
    ]);
}

#[test]
fn phase5_gate_non_entity_rows_encode_byte_exact() {
    // grax-server/tests/phase5_gate.rs:889-928, the non-entity rows.
    assert_encodes(&[
        (
            WireCell::Int(9_007_199_254_740_992),
            r#"{"$grax":"int","v":"9007199254740992"}"#,
        ),
        (str_cell("9007199254740992"), r#""9007199254740992""#),
        (WireCell::Float(0.0), "0.0"),
        (WireCell::Float(-0.0), r#"{"$grax":"f64","v":"-0"}"#),
        (WireCell::Float(f64::NAN), r#"{"$grax":"f64","v":"nan"}"#),
        (
            WireCell::Float(f64::INFINITY),
            r#"{"$grax":"f64","v":"inf"}"#,
        ),
        (
            WireCell::Float(f64::NEG_INFINITY),
            r#"{"$grax":"f64","v":"-inf"}"#,
        ),
        (
            WireCell::Bytes(vec![0xde, 0xad, 0xbe, 0xef]),
            r#"{"$grax":"bytes","v":"3q2+7w=="}"#,
        ),
        (
            map(&[("$grax-user", str_cell("literal"))]),
            r#"{"$grax":"map","v":{"$grax-user":"literal"}}"#,
        ),
    ]);
}

#[test]
fn native_values_lists_and_maps_encode_natively() {
    const MAX_SAFE: i64 = (1 << 53) - 1;
    assert_encodes(&[
        (WireCell::Null, "null"),
        (WireCell::Bool(true), "true"),
        (WireCell::Bool(false), "false"),
        (WireCell::Int(MAX_SAFE), "9007199254740991"),
        (WireCell::Int(-MAX_SAFE), "-9007199254740991"),
        (
            WireCell::Int(MAX_SAFE + 1),
            r#"{"$grax":"int","v":"9007199254740992"}"#,
        ),
        (
            WireCell::Int(-MAX_SAFE - 1),
            r#"{"$grax":"int","v":"-9007199254740992"}"#,
        ),
        (
            WireCell::Int(i64::MIN),
            r#"{"$grax":"int","v":"-9223372036854775808"}"#,
        ),
        (
            WireCell::Int(i64::MAX),
            r#"{"$grax":"int","v":"9223372036854775807"}"#,
        ),
        (WireCell::Float(1.5), "1.5"),
        (WireCell::Bytes(Vec::new()), r#"{"$grax":"bytes","v":""}"#),
        (
            WireCell::List(vec![
                WireCell::Int(1),
                WireCell::Bytes(vec![1]),
                WireCell::List(Vec::new()),
            ]),
            r#"[1,{"$grax":"bytes","v":"AQ=="},[]]"#,
        ),
        (
            map(&[("a$grax", WireCell::Int(1)), ("b", WireCell::Null)]),
            r#"{"a$grax":1,"b":null}"#,
        ),
        (
            map(&[("$grax", WireCell::Int(1))]),
            r#"{"$grax":"map","v":{"$grax":1}}"#,
        ),
        (
            map(&[(
                "outer",
                WireCell::List(vec![map(&[("$grax-k", map(&[("plain", WireCell::Null)]))])]),
            )]),
            r#"{"outer":[{"$grax":"map","v":{"$grax-k":{"plain":null}}}]}"#,
        ),
    ]);
}

#[test]
fn float_equality_is_bitwise() {
    assert_eq!(WireCell::Float(f64::NAN), WireCell::Float(f64::NAN));
    assert_ne!(WireCell::Float(0.0), WireCell::Float(-0.0));
    assert_eq!(
        WireCell::List(vec![WireCell::Float(f64::NAN)]),
        WireCell::List(vec![WireCell::Float(f64::NAN)])
    );
    assert_ne!(
        WireCell::List(vec![WireCell::Float(0.0)]),
        WireCell::List(vec![WireCell::Float(-0.0)])
    );
    assert_ne!(WireCell::Int(1), WireCell::Float(1.0));
}
