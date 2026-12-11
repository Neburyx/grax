//! The deterministic report.
//!
//! The report renders a header (baseline, contract, measured commit), one line per floor with its
//! obligation, evidence, disposition and reason, and a policy line. The policy verdict is recomputed
//! from the matrix at render time rather than trusted: a report that claims `allowed` over a blocked
//! matrix (or `blocked` over an all-`Pass` one) is rejected, never printed.

use std::fmt;

use super::args::ON_MISS_POLICY;
use super::floor_decisions::Disposition;
use super::matrix::{policy_allows, Matrix};

/// What the report is about.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReportContext {
    pub baseline: String,
    pub contract: String,
    pub commit_id: String,
}

/// A matrix with its claimed policy verdict.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Report {
    pub context: ReportContext,
    pub matrix: Matrix,
    pub allowed: bool,
}

impl Report {
    /// A report whose verdict is the matrix's.
    pub fn new(context: ReportContext, matrix: Matrix) -> Report {
        let allowed = policy_allows(&matrix);
        Report {
            context,
            matrix,
            allowed,
        }
    }
}

/// Why a report cannot be rendered.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReportError {
    VerdictDisagreesWithMatrix { claimed: bool, recomputed: bool },
}

impl fmt::Display for ReportError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ReportError::VerdictDisagreesWithMatrix {
                claimed,
                recomputed,
            } => write!(
                f,
                "report verdict claims allowed={claimed}, but the matrix gives allowed={recomputed}"
            ),
        }
    }
}

/// Render the report, recomputing its verdict.
pub fn render(report: &Report) -> Result<String, ReportError> {
    let recomputed = policy_allows(&report.matrix);
    if report.allowed != recomputed {
        return Err(ReportError::VerdictDisagreesWithMatrix {
            claimed: report.allowed,
            recomputed,
        });
    }
    let context = &report.context;
    let mut text = format!(
        "perf-gate: baseline {:?}, contract {:?}, measured at {:?}\n",
        context.baseline, context.contract, context.commit_id
    );
    for row in &report.matrix.rows {
        text.push_str(&format!(
            "perf-gate {}: {} | {:?} | obligation {} | evidence {} | {}\n",
            row.floor, row.disposition, row.property, row.obligation, row.evidence, row.reason
        ));
    }
    let passed = report
        .matrix
        .rows
        .iter()
        .filter(|row| row.disposition == Disposition::Pass)
        .count();
    let total = report.matrix.rows.len();
    if recomputed {
        text.push_str(&format!(
            "perf-gate: {ON_MISS_POLICY}: allowed ({passed}/{total} pass)\n"
        ));
    } else {
        let blocking = report
            .matrix
            .rows
            .iter()
            .filter(|row| row.disposition != Disposition::Pass)
            .map(|row| format!("{} {}", row.floor, row.disposition))
            .collect::<Vec<_>>();
        text.push_str(&format!(
            "perf-gate: {ON_MISS_POLICY}: blocked ({passed}/{total} pass; {}); an ADR amendment is required\n",
            if blocking.is_empty() {
                "no floor evaluated".to_owned()
            } else {
                blocking.join(", ")
            }
        ));
    }
    Ok(text)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::perf_gate::baseline::fixtures;
    use crate::perf_gate::matrix::tests::{hf4_miss, matrix_of};

    fn context() -> ReportContext {
        ReportContext {
            baseline: "p5".to_owned(),
            contract: "spec/perf-contract.md".to_owned(),
            commit_id: "abc".to_owned(),
        }
    }

    const PASS_GOLDEN: &str = "\
perf-gate: baseline \"p5\", contract \"spec/perf-contract.md\", measured at \"abc\"
perf-gate HF-1: Pass | \"Point lookup by index, hot\" | obligation p99 < 1 ms | evidence p99 900000 ns over 1 samples | p99 is below the floor
perf-gate HF-2: Pass | \"1-hop expansion, hot, moderate degree (≤ ~100)\" | obligation p99 < 2 ms | evidence p99 1800000 ns over 1 samples | p99 is below the floor
perf-gate HF-3: Pass | \"Sustained single-writer ingest, hot, batched commits\" | obligation ≥ 50000 edges/sec | evidence 60000 \"edges\" in 1000000000 ns | the rate meets the floor
perf-gate HF-4: Pass | \"Single small commit latency (`Immediate` fsync)\" | obligation p99 < 5 ms | evidence p99 4500000 ns over 1 samples | p99 is below the floor
perf-gate HF-5: Pass | \"Engine memory ceiling\" | obligation engine-owned RSS ≤ a nonzero configured ceiling | evidence RSS 200000000 B, ceiling 512000000 B | RSS is within the ceiling
perf-gate HF-6: Pass | \"Larger-than-cache correctness & liveness\" | obligation dataset > cache; checksum equal; Completed; peak ≤ HF-5 ceiling; cache metadata coherent | evidence dataset 2000000000 B, cache 256000000 B, checksum equal, Completed, peak 300000000 B | correct, complete and within the HF-5 ceiling
perf-gate: require-adr-amendment: allowed (6/6 pass)
";

    #[test]
    fn the_pass_report_matches_its_golden_text() {
        let report = Report::new(context(), matrix_of(&fixtures::observations("abc")));
        assert!(report.allowed);
        assert_eq!(render(&report).expect("renders"), PASS_GOLDEN);
    }

    #[test]
    fn the_miss_report_matches_its_golden_text() {
        let report = Report::new(context(), matrix_of(&hf4_miss()));
        assert!(!report.allowed);
        let text = render(&report).expect("renders");
        let lines = text.lines().collect::<Vec<_>>();
        assert_eq!(lines.len(), 8);
        assert_eq!(
            lines[4],
            "perf-gate HF-4: Miss | \"Single small commit latency (`Immediate` fsync)\" | obligation p99 < 5 ms | evidence p99 6000000 ns over 1 samples | p99 is not below the floor"
        );
        assert_eq!(
            lines[7],
            "perf-gate: require-adr-amendment: blocked (5/6 pass; HF-4 Miss); an ADR amendment is required"
        );
        // Every other line is the pass report's.
        let golden = PASS_GOLDEN.lines().collect::<Vec<_>>();
        for at in [0, 1, 2, 3, 5, 6] {
            assert_eq!(lines[at], golden[at]);
        }
    }

    #[test]
    fn a_verdict_that_disagrees_with_the_matrix_is_rejected() {
        let mut blocked = Report::new(context(), matrix_of(&hf4_miss()));
        blocked.allowed = true;
        assert_eq!(
            render(&blocked),
            Err(ReportError::VerdictDisagreesWithMatrix {
                claimed: true,
                recomputed: false,
            })
        );
        let mut allowed = Report::new(context(), matrix_of(&fixtures::observations("abc")));
        allowed.allowed = false;
        assert!(render(&allowed).is_err());
        // An empty matrix is blocked, never allowed.
        let empty = Report::new(context(), Matrix { rows: Vec::new() });
        assert!(!empty.allowed);
        assert!(render(&empty)
            .expect("renders")
            .ends_with("blocked (0/0 pass; no floor evaluated); an ADR amendment is required\n"));
    }
}
