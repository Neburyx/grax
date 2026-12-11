//! The disposition matrix and the `require-adr-amendment` policy.
//!
//! One row per requested floor, in contract order: the floor, its contract property, the obligation it
//! was judged against, the measured evidence, the disposition and the reason. The policy allows a run
//! only when the matrix is non-empty and every disposition is `Pass`; a `Miss`, `Incomparable` or
//! `NotQualified` row blocks it and requires an ADR amendment.

use super::args::HardFloor;
use super::floor_binding::{BoundFloor, Obligation};
use super::floor_decisions::{decide, Disposition};

/// One floor's row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MatrixRow {
    pub floor: HardFloor,
    pub property: String,
    pub obligation: String,
    pub evidence: String,
    pub disposition: Disposition,
    pub reason: String,
}

/// The matrix, in contract order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Matrix {
    pub rows: Vec<MatrixRow>,
}

/// Milliseconds from nanoseconds, exactly, with trailing zeros trimmed.
fn milliseconds(nanos: u64) -> String {
    let (whole, fraction) = (nanos / 1_000_000, nanos % 1_000_000);
    if fraction == 0 {
        whole.to_string()
    } else {
        let fraction = format!("{fraction:06}");
        format!("{whole}.{}", fraction.trim_end_matches('0'))
    }
}

/// The obligation as one line of report text.
pub fn render_obligation(obligation: &Obligation) -> String {
    match obligation {
        Obligation::Latency(floor) => format!("p99 < {} ms", milliseconds(floor.below_nanos)),
        Obligation::Throughput(floor) => format!("≥ {} edges/sec", floor.at_least_edges_per_sec),
        Obligation::RssWithinCeiling => "engine-owned RSS ≤ a nonzero configured ceiling".to_owned(),
        Obligation::LargerThanCache => {
            "dataset > cache; checksum equal; Completed; peak ≤ HF-5 ceiling; cache metadata coherent"
                .to_owned()
        }
    }
}

/// Decide every bound floor.
pub fn build(bound: &[BoundFloor<'_>]) -> Matrix {
    Matrix {
        rows: bound
            .iter()
            .map(|floor| {
                let decision = decide(floor);
                MatrixRow {
                    floor: floor.floor,
                    property: floor.property.clone(),
                    obligation: render_obligation(&floor.obligation),
                    evidence: decision.evidence,
                    disposition: decision.disposition,
                    reason: decision.reason,
                }
            })
            .collect(),
    }
}

/// Whether `require-adr-amendment` allows the run: a non-empty, all-`Pass` matrix.
pub fn policy_allows(matrix: &Matrix) -> bool {
    !matrix.rows.is_empty()
        && matrix
            .rows
            .iter()
            .all(|row| row.disposition == Disposition::Pass)
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::feature_policy::workspace_root;
    use crate::perf_gate::baseline::fixtures;
    use crate::perf_gate::contract_table::{self, tests::SPEC};
    use crate::perf_gate::evidence::{EvidenceKind, Observation};
    use crate::perf_gate::evidence_index::index;
    use crate::perf_gate::floor_binding::bind;

    /// The matrix for `bundle` against the real spec, every floor requested.
    pub(crate) fn matrix_of(bundle: &[Observation]) -> Matrix {
        let evidence = index(bundle, &HardFloor::ALL).expect("index");
        let spec = contract_table::load(&workspace_root(), SPEC, &HardFloor::ALL).expect("spec");
        build(&bind(&evidence, &spec).expect("binds"))
    }

    /// The fixture bundle with HF-4's p99 at 6 ms: a miss.
    pub(crate) fn hf4_miss() -> Vec<Observation> {
        let mut bundle = fixtures::observations("abc");
        bundle[4].evidence.kind =
            EvidenceKind::Latency(crate::perf_gate::evidence::LatencyEvidence {
                p99_nanos: 6_000_000,
                samples_nanos: vec![6_000_000],
            });
        bundle
    }

    #[test]
    fn the_fixture_passes_every_floor_and_the_policy_allows_it() {
        let matrix = matrix_of(&fixtures::observations("abc"));
        assert_eq!(matrix.rows.len(), 6);
        assert!(
            matrix
                .rows
                .iter()
                .all(|row| row.disposition == Disposition::Pass),
            "{matrix:#?}"
        );
        assert!(policy_allows(&matrix));
        assert_eq!(matrix.rows[0].obligation, "p99 < 1 ms");
        assert_eq!(matrix.rows[2].obligation, "≥ 50000 edges/sec");
    }

    #[test]
    fn any_non_pass_disposition_blocks_the_policy() {
        let matrix = matrix_of(&hf4_miss());
        assert_eq!(matrix.rows[3].disposition, Disposition::Miss);
        assert!(!policy_allows(&matrix));
        for disposition in [
            Disposition::Incomparable,
            Disposition::NotQualified,
            Disposition::Miss,
        ] {
            let mut matrix = matrix_of(&fixtures::observations("abc"));
            matrix.rows[5].disposition = disposition;
            assert!(!policy_allows(&matrix), "{disposition}");
        }
        assert!(!policy_allows(&Matrix { rows: Vec::new() }));
    }

    #[test]
    fn milliseconds_render_exactly() {
        assert_eq!(milliseconds(1_000_000), "1");
        assert_eq!(milliseconds(500_000), "0.5");
        assert_eq!(milliseconds(1_000_001), "1.000001");
        assert_eq!(milliseconds(5_092_834), "5.092834");
    }
}
