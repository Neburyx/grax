//! The throughput floor expression of HF-3: `≥ N edges/sec`.
//!
//! The cell's markdown emphasis is stripped, then the expression must lead it: `≥`, a positive whole
//! number (digits, optionally grouped by commas in threes), and the unit `edges/sec` followed by a word
//! boundary. Anything after that is prose and ignored.

use super::contract_table::strip_emphasis;
use super::latency_contract_floor::{at_boundary, expect, MalformedFloor};

/// An inclusive lower bound on edges per second.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ThroughputFloor {
    pub at_least_edges_per_sec: u64,
}

/// The unit a throughput witness must carry for this floor.
pub const UNIT: &str = "edges";

/// Digits, optionally grouped `d{1,3}(,ddd)*`.
fn grouped_number(number: &str) -> Option<u64> {
    if number.contains(',') {
        let mut groups = number.split(',');
        let first = groups.next()?;
        if first.is_empty() || first.len() > 3 {
            return None;
        }
        if groups.clone().any(|group| group.len() != 3) {
            return None;
        }
    }
    let digits = number.replace(',', "");
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    digits.parse().ok()
}

/// Parse a throughput floor cell.
pub fn parse(cell: &str) -> Result<ThroughputFloor, MalformedFloor> {
    let malformed = |why| MalformedFloor {
        text: cell.to_owned(),
        why,
    };
    let text = strip_emphasis(cell);
    let rest = expect(&text, "≥").ok_or_else(|| malformed("expected `≥`"))?;
    let rest = rest.trim_start();
    let end = rest
        .find(|c: char| !(c.is_ascii_digit() || c == ','))
        .unwrap_or(rest.len());
    let at_least_edges_per_sec =
        grouped_number(&rest[..end]).ok_or_else(|| malformed("expected a whole number"))?;
    if at_least_edges_per_sec == 0 {
        return Err(malformed("the floor must be positive"));
    }
    let rest = expect(&rest[end..], "edges/sec")
        .ok_or_else(|| malformed("expected the unit `edges/sec`"))?;
    if !at_boundary(rest) {
        return Err(malformed("expected the unit `edges/sec`"));
    }
    Ok(ThroughputFloor {
        at_least_edges_per_sec,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_spec_form_parses() {
        assert_eq!(
            parse("**≥ 50,000 edges/sec**"),
            Ok(ThroughputFloor {
                at_least_edges_per_sec: 50_000
            })
        );
        assert_eq!(
            parse("≥ 1,234,567 edges/sec (batched)").map(|f| f.at_least_edges_per_sec),
            Ok(1_234_567)
        );
        assert_eq!(
            parse("≥50000 edges/sec.").map(|f| f.at_least_edges_per_sec),
            Ok(50_000)
        );
    }

    #[test]
    fn malformed_expressions_are_rejected() {
        for cell in [
            "",
            "> 50,000 edges/sec",
            ">= 50,000 edges/sec",
            "≥ edges/sec",
            "≥ 0 edges/sec",
            "≥ 50,00 edges/sec",
            "≥ 5000,000 edges/sec",
            "≥ ,500 edges/sec",
            "≥ 50,000, edges/sec",
            "≥ 50.5 edges/sec",
            "≥ 50,000 edges",
            "≥ 50,000 edges/second",
            "≥ 50,000 nodes/sec",
            "≥ 99999999999999999999999 edges/sec",
        ] {
            let error = parse(cell).expect_err(cell);
            assert!(!error.to_string().contains('\n'), "{error}");
        }
    }
}
