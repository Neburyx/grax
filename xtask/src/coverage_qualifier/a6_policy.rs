//! S10: A6 qualifies only by recomputing the raw measurements. The strict verdict needs 100% of
//! lines and branches; under ADR-074 a raw FAIL still qualifies when at most the budgeted absolute
//! counts (13 lines, 3 branches) stay uncovered. The claimed verdict is never consulted, and an
//! artifact without a budget (written before ADR-074) is judged on the literal floor.

use super::artifact::Artifact;
use super::{
    defect, fail, measured, miss, thresholds_match, totals, Finding, Qualification, Verdict,
};
use crate::coverage::profile::A6;
use crate::coverage::summary::raw_verdict;

/// The one receipt: the bare strict command, whose byproduct export the producer reads.
pub const A6_RECEIPT: &str = "cargo run -p xtask -- coverage --profile a6";

pub fn qualify(artifact: &Artifact) -> Qualification {
    let receipt = match artifact.receipts.as_slice() {
        [only] if only.command == A6_RECEIPT => only,
        [only] => {
            return Qualification::unmeasured(fail(format!(
                "receipt `{}` is not `{A6_RECEIPT}`",
                only.command
            )))
        }
        other => {
            return Qualification::unmeasured(fail(format!(
                "{} receipts, expected exactly one",
                other.len()
            )))
        }
    };
    if receipt.exit_code == -1 {
        return Qualification::unmeasured(Verdict::Incomplete(
            "the coverage receipt did not exit normally".to_owned(),
        ));
    }
    if let Err(why) = thresholds_match(artifact, &A6) {
        return Qualification::unmeasured(fail(why));
    }
    if !artifact.baseline.is_empty() {
        return Qualification::unmeasured(fail(format!(
            "baseline `{}` must be empty for A6",
            artifact.baseline
        )));
    }
    let totals = match totals(artifact) {
        Ok(totals) => totals,
        Err(why) => return Qualification::unmeasured(fail(why)),
    };
    let raw = match raw_verdict(&totals, &A6) {
        Ok(raw) => raw,
        Err(error) => {
            return Qualification::unmeasured(fail(format!("invalid measurements: {error}")))
        }
    };
    let measured = Some((totals, raw));
    let expected_exit = if raw.pass { 0 } else { 1 };
    if receipt.exit_code != expected_exit {
        return Qualification {
            measured,
            verdict: fail(format!(
                "the receipt exited {} but the recomputed raw verdict implies {expected_exit}",
                receipt.exit_code
            )),
        };
    }
    let thresholds = &artifact.thresholds;
    let verdict = if raw.pass {
        Verdict::Pass
    } else {
        match (
            thresholds.max_uncovered_lines,
            thresholds.max_uncovered_branches,
        ) {
            (Some(lines), Some(branches))
                if totals.uncovered_lines() <= lines && totals.uncovered_branches() <= branches =>
            {
                Verdict::Pass
            }
            (Some(lines), Some(branches)) => fail(format!(
                "{} uncovered lines and {} uncovered branches exceed the ADR-074 budget of {lines} and {branches}",
                totals.uncovered_lines(),
                totals.uncovered_branches()
            )),
            _ => fail(format!(
                "raw FAIL with no residue budget: {} uncovered lines, {} uncovered branches",
                totals.uncovered_lines(),
                totals.uncovered_branches()
            )),
        }
    };
    Qualification { measured, verdict }
}

/// S20: every A6 check, each failing one tagged. A raw FAIL outside the budget (or with no budget,
/// a legacy payload) is a measured miss; everything else is a defect.
pub fn checks(artifact: &Artifact) -> Vec<Finding> {
    let mut findings = Vec::new();
    let receipt = match artifact.receipts.as_slice() {
        [only] if only.command == A6_RECEIPT => Some(only),
        other => {
            findings.push(defect(format!(
                "the receipts {:?} are not exactly [`{A6_RECEIPT}`]",
                other.iter().map(|r| r.command.as_str()).collect::<Vec<_>>()
            )));
            None
        }
    };
    for receipt in artifact.receipts.iter().filter(|r| r.exit_code == -1) {
        findings.push(defect(format!(
            "`{}` did not exit normally",
            receipt.command
        )));
    }
    if let Err(why) = thresholds_match(artifact, &A6) {
        findings.push(defect(why));
    }
    // A budget is compiled whole or absent whole (a legacy payload); half of one is neither.
    if artifact.thresholds.max_uncovered_lines.is_some()
        != artifact.thresholds.max_uncovered_branches.is_some()
    {
        findings.push(defect(format!(
            "a partial budget {:?} is neither the compiled nor a legacy one",
            artifact.thresholds
        )));
    }
    if !artifact.baseline.is_empty() {
        findings.push(defect(format!(
            "baseline `{}` must be empty for A6",
            artifact.baseline
        )));
    }
    match measured(artifact, &A6) {
        Ok((totals, raw)) => {
            if let Some(receipt) = receipt.filter(|r| r.exit_code != -1) {
                let expected_exit = i32::from(!raw.pass);
                if receipt.exit_code != expected_exit {
                    findings.push(defect(format!(
                        "the receipt exited {} but the recomputed raw verdict implies {expected_exit}",
                        receipt.exit_code
                    )));
                }
            }
            let thresholds = &artifact.thresholds;
            let within = match (
                thresholds.max_uncovered_lines,
                thresholds.max_uncovered_branches,
            ) {
                (Some(lines), Some(branches)) => {
                    totals.uncovered_lines() <= lines && totals.uncovered_branches() <= branches
                }
                _ => false,
            };
            if !raw.pass && !within {
                findings.push(miss(format!(
                    "{} uncovered lines and {} uncovered branches are outside the budget",
                    totals.uncovered_lines(),
                    totals.uncovered_branches()
                )));
            }
        }
        Err(why) => findings.push(defect(why)),
    }
    findings
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::coverage_qualifier::artifact::{ClaimedVerdict, Measurements, Receipt, Thresholds};
    use crate::coverage_qualifier::provenance::tests::artifact;

    fn receipt(exit_code: i32) -> Receipt {
        Receipt {
            command: A6_RECEIPT.to_owned(),
            exit_code,
        }
    }

    fn measured(lines: (u64, u64), branches: (u64, u64)) -> Measurements {
        Measurements {
            lines_covered: lines.0,
            lines_total: lines.1,
            branches_covered: branches.0,
            branches_total: branches.1,
        }
    }

    /// An A6 artifact whose receipt exit agrees with the raw verdict.
    fn a6(lines: (u64, u64), branches: (u64, u64)) -> Artifact {
        let exit = i32::from(!(lines.0 == lines.1 && branches.0 == branches.1));
        artifact(&A6, measured(lines, branches), vec![receipt(exit)])
    }

    fn verdict(artifact: &Artifact) -> Verdict {
        qualify(artifact).verdict
    }

    fn is_fail(verdict: &Verdict, needle: &str) -> bool {
        matches!(verdict, Verdict::Fail(why) if why.contains(needle))
    }

    #[test]
    fn regression_fixture_qualifies_within_budget() {
        let historical = qualify(&a6((2160, 2173), (229, 232)));
        let (totals, raw) = historical.measured.expect("measured");
        assert_eq!(
            (totals.uncovered_lines(), totals.uncovered_branches()),
            (13, 3)
        );
        assert!(!raw.pass, "the strict verdict stays FAIL");
        assert_eq!(historical.verdict, Verdict::Pass);
        assert!(is_fail(
            &verdict(&a6((2159, 2173), (229, 232))),
            "14 uncovered lines"
        ));
        assert!(is_fail(
            &verdict(&a6((2160, 2173), (228, 232))),
            "4 uncovered branches"
        ));
    }

    #[test]
    fn budget_boundaries() {
        assert_eq!(verdict(&a6((87, 100), (7, 10))), Verdict::Pass, "13/3");
        assert!(is_fail(
            &verdict(&a6((86, 100), (7, 10))),
            "exceed the ADR-074 budget"
        ));
        assert!(is_fail(
            &verdict(&a6((87, 100), (6, 10))),
            "exceed the ADR-074 budget"
        ));
    }

    #[test]
    fn raw_pass_qualifies() {
        let pass = qualify(&a6((100, 100), (10, 10)));
        assert!(pass.measured.expect("measured").1.pass);
        assert_eq!(pass.verdict, Verdict::Pass);
    }

    #[test]
    fn minus_one_receipt_is_incomplete() {
        let mut run = a6((100, 100), (10, 10));
        run.receipts = vec![receipt(-1)];
        assert!(matches!(verdict(&run), Verdict::Incomplete(_)));
    }

    #[test]
    fn minus_one_takes_precedence_over_later_failures() {
        let mut thresholds = a6((86, 100), (7, 10));
        thresholds.thresholds.min_lines = 99;
        let mut invalid = a6((100, 100), (10, 10));
        invalid.measurements.lines_covered = 101;
        for mut run in [thresholds, invalid] {
            run.receipts = vec![receipt(-1)];
            assert!(matches!(verdict(&run), Verdict::Incomplete(_)));
        }
    }

    #[test]
    fn a6_baseline_must_be_empty() {
        let mut run = a6((100, 100), (10, 10));
        run.baseline = "52f3449d1d8b814a8ae86942198d26a9ece98947".to_owned();
        assert!(is_fail(&verdict(&run), "must be empty for A6"));
    }

    #[test]
    fn normal_nonzero_exit_is_not_incomplete() {
        let run = a6((2160, 2173), (229, 232));
        assert_eq!(run.receipts[0].exit_code, 1);
        assert_eq!(verdict(&run), Verdict::Pass);
    }

    #[test]
    fn exit_status_must_agree_with_raw() {
        let mut lied = a6((2160, 2173), (229, 232));
        lied.receipts = vec![receipt(0)];
        assert!(is_fail(&verdict(&lied), "implies 1"));
        let mut odd = a6((100, 100), (10, 10));
        odd.receipts = vec![receipt(2)];
        assert!(is_fail(&verdict(&odd), "implies 0"));
    }

    #[test]
    fn claimed_verdict_never_rescues() {
        let mut over = a6((86, 100), (7, 10));
        over.claimed_verdict = ClaimedVerdict::Pass;
        assert!(matches!(verdict(&over), Verdict::Fail(_)));
        let mut under = a6((100, 100), (10, 10));
        under.claimed_verdict = ClaimedVerdict::Fail;
        assert_eq!(verdict(&under), Verdict::Pass);
    }

    #[test]
    fn legacy_artifact_without_budget_uses_literal_floor() {
        for (lines, branches) in [(None, None), (Some(13), None), (None, Some(3))] {
            let mut legacy = a6((87, 100), (7, 10));
            legacy.thresholds.max_uncovered_lines = lines;
            legacy.thresholds.max_uncovered_branches = branches;
            assert!(
                is_fail(&verdict(&legacy), "no residue budget"),
                "{lines:?}/{branches:?}"
            );
        }
        let mut legacy_pass = a6((100, 100), (10, 10));
        legacy_pass.thresholds.max_uncovered_lines = None;
        legacy_pass.thresholds.max_uncovered_branches = None;
        assert_eq!(verdict(&legacy_pass), Verdict::Pass);
    }

    #[test]
    fn thresholds_must_match_profile() {
        let edits: [fn(&mut Thresholds); 4] = [
            |t| t.min_lines = 99,
            |t| t.min_branches = 0,
            |t| t.max_uncovered_lines = Some(14),
            |t| t.max_uncovered_branches = Some(4),
        ];
        for edit in edits {
            let mut run = a6((87, 100), (7, 10));
            edit(&mut run.thresholds);
            let qualified = qualify(&run);
            assert!(is_fail(&qualified.verdict, "do not match the compiled"));
            assert_eq!(qualified.measured, None);
        }
    }

    #[test]
    fn receipt_count_and_text() {
        let mut none = a6((100, 100), (10, 10));
        none.receipts.clear();
        assert!(is_fail(&verdict(&none), "0 receipts"));
        let mut two = a6((100, 100), (10, 10));
        two.receipts.push(receipt(0));
        assert!(is_fail(&verdict(&two), "2 receipts"));
        let mut wrong = a6((100, 100), (10, 10));
        wrong.receipts[0].command = format!("{A6_RECEIPT} --json-out x.json");
        assert!(is_fail(&verdict(&wrong), "is not"));
    }

    #[test]
    fn invalid_measurements_fail() {
        for (lines, branches) in [
            ((11, 10), (1, 1)),
            ((0, 0), (1, 1)),
            ((1, 1), (2, 1)),
            ((1, 1), (0, 0)),
        ] {
            let mut run = artifact(&A6, measured(lines, branches), vec![receipt(1)]);
            run.receipts = vec![receipt(1)];
            let qualified = qualify(&run);
            assert!(
                is_fail(&qualified.verdict, "invalid measurements"),
                "{lines:?} {branches:?}"
            );
            assert_eq!(qualified.measured, None);
        }
    }
}
