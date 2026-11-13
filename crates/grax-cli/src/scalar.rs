//! Deterministic, infallible human-readable rendering for `grax::Value`.

use std::collections::BTreeMap;
use std::fmt::Write as _;

use grax::Value;

/// Render any property value deterministically as a human-readable string.
///
/// Handles every `Value` variant, recursing through nested `List`/`Map` values, and gives `NaN`,
/// `Infinity`, `-Infinity`, `0.0`, and `-0.0` five distinct, explicit spellings rather than relying
/// on `f64`'s default `Display`. This is a display convention only — the output need not be
/// re-parseable as a Cypher-subset literal.
pub fn render_value(value: &Value) -> String {
    let mut out = String::new();
    append_value(&mut out, value);
    out
}

fn append_value(out: &mut String, value: &Value) {
    match value {
        Value::Null => out.push_str("null"),
        Value::Bool(b) => out.push_str(if *b { "true" } else { "false" }),
        Value::Int(i) => append_int(out, *i),
        Value::Float(f) => append_float(out, *f),
        Value::Str(s) => append_string_literal(out, s),
        Value::Bytes(bytes) => append_bytes(out, bytes),
        Value::List(items) => append_list(out, items),
        Value::Map(map) => append_map(out, map),
    }
}

fn append_int(out: &mut String, i: i64) {
    write!(out, "{i}").expect("String writes never fail");
}

fn append_float(out: &mut String, f: f64) {
    if f.is_nan() {
        out.push_str("NaN");
        return;
    }
    if f.is_infinite() {
        out.push_str(if f.is_sign_negative() {
            "-Infinity"
        } else {
            "Infinity"
        });
        return;
    }
    // `f` is finite here, so this compares exact numeric zero (true for both +0.0 and -0.0 under
    // IEEE 754); the sign is then recovered explicitly rather than trusted to default formatting.
    #[allow(clippy::float_cmp)]
    let is_zero = f == 0.0;
    if is_zero {
        out.push_str(if f.is_sign_negative() { "-0.0" } else { "0.0" });
        return;
    }
    let start = out.len();
    write!(out, "{f}").expect("String writes never fail");
    let rendered = &out[start..];
    if !rendered.contains('.') && !rendered.contains('e') && !rendered.contains('E') {
        out.push_str(".0");
    }
}

fn append_string_literal(out: &mut String, s: &str) {
    out.push('"');
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if c.is_control() => {
                write!(out, "\\u{{{:x}}}", c as u32).expect("String writes never fail");
            }
            c => out.push(c),
        }
    }
    out.push('"');
}

fn append_bytes(out: &mut String, bytes: &[u8]) {
    out.push_str("0x");
    for b in bytes {
        write!(out, "{b:02x}").expect("String writes never fail");
    }
}

fn append_list(out: &mut String, items: &[Value]) {
    out.push('[');
    for (i, item) in items.iter().enumerate() {
        if i > 0 {
            out.push_str(", ");
        }
        append_value(out, item);
    }
    out.push(']');
}

fn append_map(out: &mut String, map: &BTreeMap<String, Value>) {
    out.push('{');
    for (i, (key, value)) in map.iter().enumerate() {
        if i > 0 {
            out.push_str(", ");
        }
        append_string_literal(out, key);
        out.push_str(": ");
        append_value(out, value);
    }
    out.push('}');
}
