//! External integration coverage for `grax_cli::render_value` — proves the library target is live
//! and its public formatter is usable from outside the crate.

#![forbid(unsafe_code)]

use std::collections::BTreeMap;

use grax::Value;
use grax_cli::render_value;

#[test]
fn renders_scalar_value_families_with_locked_spelling() {
    assert_eq!(render_value(&Value::Null), "null");
    assert_eq!(render_value(&Value::Bool(false)), "false");
    assert_eq!(render_value(&Value::Bool(true)), "true");

    assert_eq!(render_value(&Value::Int(i64::MIN)), "-9223372036854775808");
    assert_eq!(render_value(&Value::Int(i64::MAX)), "9223372036854775807");

    // A normal fractional float already has a decimal point in its default spelling.
    assert_eq!(render_value(&Value::Float(3.5)), "3.5");
    // An integral finite float has neither a decimal point nor an exponent by default, so `.0`
    // must be appended to keep it visibly distinct from an `Int`.
    assert_eq!(render_value(&Value::Float(4.0)), "4.0");

    // Every NaN bit pattern — regardless of payload or sign bit — renders to one canonical token.
    let nan_standard = f64::NAN;
    let nan_custom_payload = f64::from_bits(0x7ff8_0000_0000_0001);
    let nan_negative_sign = f64::from_bits(0xfff8_0000_0000_0001);
    assert!(nan_standard.is_nan() && nan_custom_payload.is_nan() && nan_negative_sign.is_nan());
    assert_eq!(render_value(&Value::Float(nan_standard)), "NaN");
    assert_eq!(render_value(&Value::Float(nan_custom_payload)), "NaN");
    assert_eq!(render_value(&Value::Float(nan_negative_sign)), "NaN");

    assert_eq!(render_value(&Value::Float(f64::INFINITY)), "Infinity");
    assert_eq!(render_value(&Value::Float(f64::NEG_INFINITY)), "-Infinity");

    assert_eq!(render_value(&Value::Float(0.0)), "0.0");
    assert_eq!(render_value(&Value::Float(-0.0)), "-0.0");

    // The five special outputs are pairwise distinct.
    let special: BTreeMap<&str, String> = BTreeMap::from([
        ("nan", render_value(&Value::Float(f64::NAN))),
        ("+inf", render_value(&Value::Float(f64::INFINITY))),
        ("-inf", render_value(&Value::Float(f64::NEG_INFINITY))),
        ("+zero", render_value(&Value::Float(0.0))),
        ("-zero", render_value(&Value::Float(-0.0))),
    ]);
    let distinct: std::collections::BTreeSet<&String> = special.values().collect();
    assert_eq!(
        distinct.len(),
        5,
        "special float outputs must be pairwise distinct: {special:?}"
    );
}

#[test]
fn renders_strings_and_bytes_without_ambiguity() {
    assert_eq!(render_value(&Value::Str(String::new())), "\"\"");
    assert_eq!(render_value(&Value::Str("hello".to_string())), "\"hello\"");

    // Quote, backslash, newline, carriage return, and tab each get a dedicated escape.
    assert_eq!(
        render_value(&Value::Str("a\"b\\c\nd\re\tf".to_string())),
        "\"a\\\"b\\\\c\\nd\\re\\tf\""
    );

    // Every other Unicode control character (here: NUL, SOH, and DEL) escapes as `\u{hex}`.
    assert_eq!(
        render_value(&Value::Str("\u{0}\u{1}\u{7f}".to_string())),
        "\"\\u{0}\\u{1}\\u{7f}\""
    );

    // Literal, non-ASCII Unicode renders unescaped.
    assert_eq!(
        render_value(&Value::Str("héllo→世界".to_string())),
        "\"héllo→世界\""
    );

    assert_eq!(render_value(&Value::Bytes(Vec::new())), "0x");
    assert_eq!(render_value(&Value::Bytes(vec![0x00, 0x01])), "0x0001");
    assert_eq!(render_value(&Value::Bytes(vec![0xff, 0x80])), "0xff80");

    // Every possible byte value, in order, with leading zeroes preserved per byte.
    let all_bytes: Vec<u8> = (0u16..=255).map(|b| b as u8).collect();
    let expected_all_bytes = "0x000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f\
202122232425262728292a2b2c2d2e2f303132333435363738393a3b3c3d3e3f404142434445464748494a4b4c4d4e4f\
505152535455565758595a5b5c5d5e5f606162636465666768696a6b6c6d6e6f707172737475767778797a7b7c7d7e7f\
808182838485868788898a8b8c8d8e8f909192939495969798999a9b9c9d9e9fa0a1a2a3a4a5a6a7a8a9aaabacadaeaf\
b0b1b2b3b4b5b6b7b8b9babbbcbdbebfc0c1c2c3c4c5c6c7c8c9cacbcccdcecfd0d1d2d3d4d5d6d7d8d9dadbdcdddedfe0\
e1e2e3e4e5e6e7e8e9eaebecedeeeff0f1f2f3f4f5f6f7f8f9fafbfcfdfeff";
    assert_eq!(render_value(&Value::Bytes(all_bytes)), expected_all_bytes);
}

#[test]
fn renders_lists_and_maps_recursively_in_stable_order() {
    assert_eq!(render_value(&Value::List(Vec::new())), "[]");
    assert_eq!(render_value(&Value::Map(BTreeMap::new())), "{}");

    // A key containing an embedded double quote, built character-by-character so the expected
    // rendered form is unambiguous rather than hand-escaped in a source literal.
    let mut quote_key = String::new();
    quote_key.push('a');
    quote_key.push('"');
    let mut quote_key_rendered = String::new();
    quote_key_rendered.push('"');
    quote_key_rendered.push('a');
    quote_key_rendered.push('\\');
    quote_key_rendered.push('"');
    quote_key_rendered.push('"');

    // Insert in reverse of the final lexical order (`"a\"" < "b"`) to prove output order follows
    // `BTreeMap` iteration, not insertion order.
    let mut entries = BTreeMap::new();
    entries.insert("b".to_string(), Value::Int(2));
    entries.insert(quote_key, Value::Str("v".to_string()));

    let fixture = Value::List(vec![
        Value::Map(entries),
        Value::List(vec![Value::Null, Value::Bool(true)]),
    ]);

    let mut expected = String::new();
    expected.push('[');
    expected.push('{');
    expected.push_str(&quote_key_rendered);
    expected.push_str(": \"v\", \"b\": 2");
    expected.push('}');
    expected.push_str(", [null, true]]");

    assert_eq!(render_value(&fixture), expected);
}

#[test]
fn renders_deep_valid_nesting_without_truncation() {
    let mut inner = BTreeMap::new();
    inner.insert("y".to_string(), Value::Int(1));
    let mut outer = BTreeMap::new();
    outer.insert("x".to_string(), Value::List(vec![Value::Map(inner)]));
    let deep = Value::List(vec![Value::Map(outer)]);

    let expected = "[{\"x\": [{\"y\": 1}]}]";
    assert_eq!(render_value(&deep), expected);
    // Calling twice on the same owned value proves the formatter has no hidden mutable state.
    assert_eq!(render_value(&deep), expected);
}
