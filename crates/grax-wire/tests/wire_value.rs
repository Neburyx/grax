//! Criterion 2c: the native value model `WireValue` (tier 3).

use std::collections::BTreeMap;

use grax_wire::{from_json, to_json, WireError, WireValue, MAX_NESTING_DEPTH, MAX_VALUE_BYTES};
use serde::{Deserialize, Serialize};

#[derive(Debug, PartialEq, Serialize, Deserialize)]
struct Holder {
    v: WireValue,
}

fn map(entries: &[(&str, WireValue)]) -> WireValue {
    WireValue::Map(
        entries
            .iter()
            .map(|(key, value)| ((*key).to_owned(), value.clone()))
            .collect(),
    )
}

fn nested_lists(depth: usize) -> (String, WireValue) {
    let mut value = WireValue::Int(0);
    for _ in 0..depth {
        value = WireValue::List(vec![value]);
    }
    (
        format!("{}0{}", "[".repeat(depth), "]".repeat(depth)),
        value,
    )
}

#[test]
fn native_values_round_trip() {
    let cases = [
        ("null", WireValue::Null),
        ("true", WireValue::Bool(true)),
        ("0", WireValue::Int(0)),
        ("9007199254740991", WireValue::Int(9_007_199_254_740_991)),
        ("-9007199254740991", WireValue::Int(-9_007_199_254_740_991)),
        ("1.5", WireValue::Float(1.5)),
        (r#""$grax""#, WireValue::Str("$grax".to_owned())),
        ("[]", WireValue::List(vec![])),
        ("{}", WireValue::Map(BTreeMap::new())),
        (
            r#"[1,[2,{"k":null}]]"#,
            WireValue::List(vec![
                WireValue::Int(1),
                WireValue::List(vec![WireValue::Int(2), map(&[("k", WireValue::Null)])]),
            ]),
        ),
        (
            r#"{"a":{"b":[false]}}"#,
            map(&[(
                "a",
                map(&[("b", WireValue::List(vec![WireValue::Bool(false)]))]),
            )]),
        ),
    ];
    for (json, value) in cases {
        assert_eq!(from_json::<WireValue>(json), Ok(value.clone()), "{json}");
        assert_eq!(to_json(&value).as_deref(), Ok(json), "{json}");
        let held = format!(r#"{{"v":{json}}}"#);
        assert_eq!(from_json::<Holder>(&held), Ok(Holder { v: value.clone() }));
        assert_eq!(to_json(&Holder { v: value }), Ok(held));
    }
}

#[test]
fn non_native_values_are_refused_on_decode() {
    let refused = [
        "9007199254740992",
        "-9007199254740992",
        "18446744073709551616",
        "-0.0",
        "-0",
        r#"{"$grax":"int","v":"9007199254740992"}"#,
        r#"{"$grax":"f64","v":"nan"}"#,
        r#"{"$grax":"f64","v":"inf"}"#,
        r#"{"$grax":"f64","v":"-inf"}"#,
        r#"{"$grax":"f64","v":"-0"}"#,
        r#"{"$grax":"bytes","v":"AA=="}"#,
        r#"{"$grax":"map","v":{"$grax":1}}"#,
        r#"{"$grax":"node","v":{"db":"00000000000000000000000000000001","id":"1","labels":[],"props":{}}}"#,
        r#"{"$grax":"edge","v":{"db":"00000000000000000000000000000001","id":"1","type":"T","src":"1","dst":"2","props":{}}}"#,
        r#"{"$grax":"path","v":{"db":"00000000000000000000000000000001","nodes":["1"],"edges":[]}}"#,
        r#"{"$grax":"int"}"#,
        r#"{"$grax":"mystery","v":1}"#,
        r#"{"$grax":"bytes","v":"AB=="}"#,
        r#"{"$grax-k":1}"#,
    ];
    for json in refused {
        for wrapped in [
            json.to_owned(),
            format!("[1,{json}]"),
            format!(r#"{{"a":{{"b":{json}}}}}"#),
        ] {
            assert_eq!(
                from_json::<WireValue>(&wrapped),
                Err(WireError::UnsupportedValue),
                "{wrapped}"
            );
        }
        assert_eq!(
            from_json::<Holder>(&format!(r#"{{"v":{json}}}"#)),
            Err(WireError::UnsupportedValue),
            "{json}"
        );
    }
}

#[test]
fn non_native_values_are_refused_on_encode() {
    let refused = [
        WireValue::Int(9_007_199_254_740_992),
        WireValue::Int(-9_007_199_254_740_992),
        WireValue::Int(i64::MIN),
        WireValue::Float(f64::NAN),
        WireValue::Float(f64::INFINITY),
        WireValue::Float(f64::NEG_INFINITY),
        WireValue::Float(-0.0),
        map(&[("$grax", WireValue::Null)]),
        map(&[("$grax-x", WireValue::Null)]),
    ];
    for value in refused {
        for wrapped in [
            value.clone(),
            WireValue::List(vec![WireValue::Int(1), value.clone()]),
            map(&[("a", map(&[("b", value.clone())]))]),
        ] {
            assert_eq!(
                wrapped.validate(),
                Err(WireError::UnsupportedValue),
                "{wrapped:?}"
            );
            assert_eq!(
                to_json(&wrapped),
                Err(WireError::UnsupportedValue),
                "{wrapped:?}"
            );
        }
        assert_eq!(
            to_json(&Holder { v: value }),
            Err(WireError::UnsupportedValue)
        );
    }
}

#[test]
fn limits_and_structural_errors_pass_through() {
    let (json, value) = nested_lists(MAX_NESTING_DEPTH);
    assert_eq!(from_json::<WireValue>(&json), Ok(value.clone()));
    assert_eq!(to_json(&value), Ok(json));
    assert_eq!(value.validate(), Ok(()));

    let (json, value) = nested_lists(MAX_NESTING_DEPTH + 1);
    assert_eq!(
        from_json::<WireValue>(&json),
        Err(WireError::NestingTooDeep)
    );
    assert_eq!(to_json(&value), Err(WireError::NestingTooDeep));
    assert_eq!(value.validate(), Err(WireError::NestingTooDeep));

    let long = "x".repeat(MAX_VALUE_BYTES + 1);
    assert_eq!(
        from_json::<WireValue>(&format!("\"{long}\"")),
        Err(WireError::ValueTooLarge)
    );
    assert_eq!(
        to_json(&WireValue::Str(long)),
        Err(WireError::ValueTooLarge)
    );

    assert_eq!(
        from_json::<WireValue>(r#"{"a":1,"a":2}"#),
        Err(WireError::DuplicateKey)
    );
    assert!(matches!(
        from_json::<WireValue>("[1,"),
        Err(WireError::Codec(_))
    ));
}

#[test]
fn float_equality_is_bitwise() {
    assert_eq!(WireValue::Float(f64::NAN), WireValue::Float(f64::NAN));
    assert_ne!(WireValue::Float(0.0), WireValue::Float(-0.0));
}

#[test]
fn values_of_different_kinds_are_never_equal() {
    let kinds = [
        WireValue::Null,
        WireValue::Bool(false),
        WireValue::Int(0),
        WireValue::Float(0.0),
        WireValue::Str(String::new()),
        WireValue::List(Vec::new()),
        WireValue::Map(BTreeMap::new()),
    ];
    for (i, left) in kinds.iter().enumerate() {
        for (j, right) in kinds.iter().enumerate() {
            assert_eq!(left == right, i == j, "{left:?} == {right:?}");
        }
    }
}
