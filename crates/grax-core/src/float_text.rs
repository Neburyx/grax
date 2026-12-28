//! The text of a float, shared by the command-line client's values and `+` on a string.

use std::fmt::Write as _;

/// Append `f` to `out` as a plain decimal with no exponent: the shortest digits that read back as
/// `f`, always with a fraction part (`1.0`, `-0.0`), or `NaN`, `Infinity`, `-Infinity`.
pub fn append_float(out: &mut String, f: f64) {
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

#[cfg(test)]
mod tests {
    use super::append_float;

    #[test]
    fn floats_are_written_in_full_and_appended() {
        let table = [
            (0.0, "0.0".to_string()),
            (-0.0, "-0.0".into()),
            (1.0, "1.0".into()),
            (-2.5, "-2.5".into()),
            (0.1, "0.1".into()),
            (1.000_000_000_000_000_2, "1.0000000000000002".into()),
            (1e21, "1000000000000000000000.0".into()),
            (1e300, format!("1{}.0", "0".repeat(300))),
            (5e-324, format!("0.{}5", "0".repeat(323))),
            (f64::NAN, "NaN".into()),
            (f64::INFINITY, "Infinity".into()),
            (f64::NEG_INFINITY, "-Infinity".into()),
        ];
        for (value, text) in table {
            let mut out = String::from("x");
            append_float(&mut out, value);
            assert_eq!(out, format!("x{text}"));
        }
    }
}
