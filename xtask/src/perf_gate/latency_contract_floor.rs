//! The latency floor expression of HF-1, HF-2 and HF-4: `p99 < N ms`.
//!
//! The cell's markdown emphasis is stripped, then the expression must lead it: `p99`, `<`, a positive
//! decimal number of milliseconds, and the unit `ms` followed by a word boundary (end, or a character
//! that is not alphanumeric). Anything after that is prose and ignored. The bound is converted to
//! nanoseconds exactly; a value that is not a whole number of nanoseconds, zero, or overflows is
//! rejected rather than rounded.

use std::fmt;

use super::contract_table::strip_emphasis;

/// An exclusive upper bound on p99 latency.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LatencyFloor {
    pub below_nanos: u64,
}

/// Why the floor cell is not a latency expression.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MalformedFloor {
    pub text: String,
    pub why: &'static str,
}

impl fmt::Display for MalformedFloor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "malformed floor {:?}: {}", self.text, self.why)
    }
}

/// Consume `token` after optional whitespace.
pub(crate) fn expect<'a>(rest: &'a str, token: &str) -> Option<&'a str> {
    rest.trim_start().strip_prefix(token)
}

/// Whether `rest` begins at a word boundary.
pub(crate) fn at_boundary(rest: &str) -> bool {
    rest.chars().next().is_none_or(|c| !c.is_alphanumeric())
}

/// Parse a positive decimal of milliseconds as exact nanoseconds.
fn milliseconds_as_nanos(number: &str) -> Option<u64> {
    let (whole, fraction) = number.split_once('.').unwrap_or((number, ""));
    if whole.is_empty() || !whole.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    if number.contains('.') && fraction.is_empty() {
        return None;
    }
    if !fraction.bytes().all(|b| b.is_ascii_digit()) || fraction.len() > 6 {
        return None;
    }
    let whole: u64 = whole.parse().ok()?;
    let padded = format!("{fraction:0<6}");
    let fraction: u64 = padded.parse().ok()?;
    whole.checked_mul(1_000_000)?.checked_add(fraction)
}

/// Parse a latency floor cell.
pub fn parse(cell: &str) -> Result<LatencyFloor, MalformedFloor> {
    let malformed = |why| MalformedFloor {
        text: cell.to_owned(),
        why,
    };
    let text = strip_emphasis(cell);
    let rest = expect(&text, "p99").ok_or_else(|| malformed("expected `p99`"))?;
    if !at_boundary(rest) {
        return Err(malformed("expected `p99`"));
    }
    let rest = expect(rest, "<").ok_or_else(|| malformed("expected `<`"))?;
    if rest.starts_with('=') {
        return Err(malformed("expected a strict `<`"));
    }
    let rest = rest.trim_start();
    let end = rest
        .find(|c: char| !(c.is_ascii_digit() || c == '.'))
        .unwrap_or(rest.len());
    let below_nanos =
        milliseconds_as_nanos(&rest[..end]).ok_or_else(|| malformed("expected a number of ms"))?;
    if below_nanos == 0 {
        return Err(malformed("the floor must be positive"));
    }
    let rest = expect(&rest[end..], "ms").ok_or_else(|| malformed("expected the unit `ms`"))?;
    if !at_boundary(rest) {
        return Err(malformed("expected the unit `ms`"));
    }
    Ok(LatencyFloor { below_nanos })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_spec_forms_parse_with_trailing_prose() {
        assert_eq!(
            parse("**p99 < 1 ms** (in-process, single query)"),
            Ok(LatencyFloor {
                below_nanos: 1_000_000
            })
        );
        assert_eq!(
            parse("**p99 < 2 ms**").map(|f| f.below_nanos),
            Ok(2_000_000)
        );
        assert_eq!(
            parse("**p99 < 5 ms**").map(|f| f.below_nanos),
            Ok(5_000_000)
        );
        assert_eq!(parse("p99<0.5ms").map(|f| f.below_nanos), Ok(500_000));
        assert_eq!(
            parse("p99 < 1.000001 ms, hot").map(|f| f.below_nanos),
            Ok(1_000_001)
        );
    }

    #[test]
    fn malformed_expressions_are_rejected() {
        for cell in [
            "",
            "p95 < 1 ms",
            "p999 < 1 ms",
            "p99 <= 1 ms",
            "p99 ≤ 1 ms",
            "p99 > 1 ms",
            "p99 < ms",
            "p99 < 0 ms",
            "p99 < 0.0 ms",
            "p99 < 1. ms",
            "p99 < .5 ms",
            "p99 < 1.0000001 ms",
            "p99 < 1 s",
            "p99 < 1 msec",
            "p99 < 1 ms2",
            "p99 < 1 µs",
            "p99 < 99999999999999999999 ms",
            "about p99 < 1 ms",
        ] {
            let error = parse(cell).expect_err(cell);
            assert!(!error.to_string().contains('\n'), "{error}");
        }
    }
}
