//! S11: A5 qualifies only at 80% of lines or more (recomputed in u128, no residue budget), with
//! exactly the two receipts -- the locked coverage run and the changed-line check against the
//! owner-decided base -- both complete and passing, and the representative test selected.

use super::artifact::Artifact;
use super::{
    defect, fail, measured, miss, thresholds_match, totals, Finding, Qualification, Verdict,
};
use crate::coverage::profile::A5;
use crate::coverage::summary::raw_verdict;

/// Where the A5 producer has the strict command write its export.
pub const A5_EXPORT: &str = "target/llvm-cov/phase5.json";

/// Owner decision 2026-12-11 (M5 division Q3): the repository root.
pub const A5_DIFF_BASE: &str = "05e398e6b6482cf2270313f5f7b2444559306a57";

/// The first receipt: the strict command with `--json-out`.
pub const A5_COVERAGE_RECEIPT: &str =
    "cargo run -p xtask -- coverage --profile a5 --json-out target/llvm-cov/phase5.json";

/// The second receipt: the changed-line floor over the same export, at the profile's line floor.
pub fn a5_diff_receipt() -> String {
    format!(
        "cargo run -p xtask -- coverage-diff --input {A5_EXPORT} --base {A5_DIFF_BASE} --min-lines {}",
        A5.min_lines
    )
}

pub fn qualify(artifact: &Artifact) -> Qualification {
    let expected = [A5_COVERAGE_RECEIPT.to_owned(), a5_diff_receipt()];
    if artifact.receipts.len() != expected.len() {
        return Qualification::unmeasured(fail(format!(
            "{} receipts, expected exactly {}",
            artifact.receipts.len(),
            expected.len()
        )));
    }
    for (index, (receipt, text)) in artifact.receipts.iter().zip(&expected).enumerate() {
        if receipt.command != *text {
            return Qualification::unmeasured(fail(format!(
                "receipt {} `{}` is not `{text}`",
                index + 1,
                receipt.command
            )));
        }
    }
    if let Some(receipt) = artifact.receipts.iter().find(|r| r.exit_code == -1) {
        return Qualification::unmeasured(Verdict::Incomplete(format!(
            "`{}` did not exit normally",
            receipt.command
        )));
    }
    if artifact.baseline != A5_DIFF_BASE {
        return Qualification::unmeasured(fail(format!(
            "baseline `{}` is not `{A5_DIFF_BASE}`",
            artifact.baseline
        )));
    }
    if let Err(why) = thresholds_match(artifact, &A5) {
        return Qualification::unmeasured(fail(why));
    }
    let totals = match totals(artifact) {
        Ok(totals) => totals,
        Err(why) => return Qualification::unmeasured(fail(why)),
    };
    let raw = match raw_verdict(&totals, &A5) {
        Ok(raw) => raw,
        Err(error) => {
            return Qualification::unmeasured(fail(format!("invalid measurements: {error}")))
        }
    };
    let measured = Some((totals, raw));
    let representative = artifact
        .selected_tests
        .iter()
        .any(|test| test.split_once(' ').map(|(_, name)| name) == Some(A5.representative_test));
    let verdict = if !raw.pass {
        let (covered, total) = totals.lines();
        fail(format!(
            "lines {covered}/{total} are below the {}% floor",
            A5.min_lines
        ))
    } else if !representative {
        fail(format!(
            "the representative test `{}` is not selected",
            A5.representative_test
        ))
    } else if artifact.receipts[0].exit_code != 0 {
        fail(format!(
            "the coverage receipt exited {} but the recomputed raw verdict passes",
            artifact.receipts[0].exit_code
        ))
    } else if artifact.receipts[1].exit_code != 0 {
        fail(format!(
            "the changed-line receipt exited {}",
            artifact.receipts[1].exit_code
        ))
    } else {
        Verdict::Pass
    };
    Qualification { measured, verdict }
}

/// S20: every A5 check, each failing one tagged. A line-floor miss and a changed-line receipt that
/// exited 1 are measured misses; the gate confirms the latter from the retained streams. Everything
/// else, including any receipt that did not exit normally, is a defect.
pub fn checks(artifact: &Artifact) -> Vec<Finding> {
    let mut findings = Vec::new();
    let expected = [A5_COVERAGE_RECEIPT.to_owned(), a5_diff_receipt()];
    let receipts_ok = artifact.receipts.len() == expected.len()
        && artifact
            .receipts
            .iter()
            .zip(&expected)
            .all(|(receipt, text)| receipt.command == *text);
    if !receipts_ok {
        findings.push(defect(format!(
            "the receipts {:?} are not exactly {expected:?}",
            artifact
                .receipts
                .iter()
                .map(|r| r.command.as_str())
                .collect::<Vec<_>>()
        )));
    }
    for receipt in artifact.receipts.iter().filter(|r| r.exit_code == -1) {
        findings.push(defect(format!(
            "`{}` did not exit normally",
            receipt.command
        )));
    }
    if artifact.baseline != A5_DIFF_BASE {
        findings.push(defect(format!(
            "baseline `{}` is not `{A5_DIFF_BASE}`",
            artifact.baseline
        )));
    }
    if let Err(why) = thresholds_match(artifact, &A5) {
        findings.push(defect(why));
    }
    let raw = match measured(artifact, &A5) {
        Ok((totals, raw)) => {
            if !raw.pass {
                let (covered, total) = totals.lines();
                findings.push(miss(format!(
                    "lines {covered}/{total} are below the {}% floor",
                    A5.min_lines
                )));
            }
            Some(raw)
        }
        Err(why) => {
            findings.push(defect(why));
            None
        }
    };
    let representative = artifact
        .selected_tests
        .iter()
        .any(|test| test.split_once(' ').map(|(_, name)| name) == Some(A5.representative_test));
    if !representative {
        findings.push(defect(format!(
            "the representative test `{}` is not selected",
            A5.representative_test
        )));
    }
    if receipts_ok {
        let coverage = artifact.receipts[0].exit_code;
        if let Some(raw) = raw {
            let expected_exit = i32::from(!raw.pass);
            if coverage != expected_exit && coverage != -1 {
                findings.push(defect(format!(
                    "the coverage receipt exited {coverage} but the recomputed raw verdict implies {expected_exit}"
                )));
            }
        }
        match artifact.receipts[1].exit_code {
            0 | -1 => {}
            1 => findings.push(miss("the changed-line receipt exited 1")),
            other => findings.push(defect(format!("the changed-line receipt exited {other}"))),
        }
    }
    findings
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::coverage_qualifier::artifact::{Measurements, Receipt};
    use crate::coverage_qualifier::provenance::tests::artifact;

    fn receipts(coverage: i32, diff: i32) -> Vec<Receipt> {
        vec![
            Receipt {
                command: A5_COVERAGE_RECEIPT.to_owned(),
                exit_code: coverage,
            },
            Receipt {
                command: a5_diff_receipt(),
                exit_code: diff,
            },
        ]
    }

    fn a5(covered: u64, total: u64) -> Artifact {
        let exit = i32::from(u128::from(covered) * 100 < 80 * u128::from(total));
        let mut run = artifact(
            &A5,
            Measurements {
                lines_covered: covered,
                lines_total: total,
                branches_covered: 0,
                branches_total: 0,
            },
            receipts(exit, 0),
        );
        run.baseline = A5_DIFF_BASE.to_owned();
        run
    }

    fn is_fail(artifact: &Artifact, needle: &str) -> bool {
        matches!(qualify(artifact).verdict, Verdict::Fail(why) if why.contains(needle))
    }

    #[test]
    fn receipt_texts_are_pinned() {
        assert_eq!(
            a5_diff_receipt(),
            "cargo run -p xtask -- coverage-diff --input target/llvm-cov/phase5.json \
             --base 05e398e6b6482cf2270313f5f7b2444559306a57 --min-lines 80"
        );
        assert!(A5_COVERAGE_RECEIPT.ends_with(&format!("--json-out {A5_EXPORT}")));
    }

    #[test]
    fn qualifies_at_or_above_80_percent() {
        for (covered, total) in [(80, 100), (4, 5), (31122, 31122)] {
            let qualified = qualify(&a5(covered, total));
            assert_eq!(qualified.verdict, Verdict::Pass, "{covered}/{total}");
            assert!(qualified.measured.expect("measured").1.pass);
        }
    }

    #[test]
    fn below_the_floor_fails() {
        assert!(is_fail(&a5(79, 100), "below the 80% floor"));
        let p3_smoke = qualify(&a5(18403, 31122));
        assert!(!p3_smoke.measured.expect("measured").1.pass);
        assert!(matches!(p3_smoke.verdict, Verdict::Fail(_)));
    }

    #[test]
    fn incomplete_diff_receipt() {
        let mut run = a5(90, 100);
        run.receipts = receipts(0, -1);
        assert!(
            matches!(qualify(&run).verdict, Verdict::Incomplete(why) if why.contains("coverage-diff"))
        );
        run.receipts = receipts(-1, 0);
        assert!(matches!(qualify(&run).verdict, Verdict::Incomplete(_)));
    }

    #[test]
    fn wrong_receipt_count() {
        for count in [0, 1, 3] {
            let mut run = a5(90, 100);
            run.receipts = receipts(0, 0).into_iter().cycle().take(count).collect();
            assert!(is_fail(&run, &format!("{count} receipts")), "{count}");
        }
    }

    #[test]
    fn wrong_receipt_text() {
        let mut run = a5(90, 100);
        run.receipts[1].command = a5_diff_receipt().replace("--min-lines 80", "--min-lines 70");
        assert!(is_fail(&run, "receipt 2"));
        let mut bare = a5(90, 100);
        bare.receipts[0].command = "cargo run -p xtask -- coverage --profile a5".to_owned();
        assert!(is_fail(&bare, "receipt 1"));
    }

    #[test]
    fn wrong_order() {
        let mut run = a5(90, 100);
        run.receipts.reverse();
        assert!(is_fail(&run, "receipt 1"));
    }

    #[test]
    fn wrong_baseline() {
        for base in ["", "05e398e", "33b532f"] {
            let mut run = a5(90, 100);
            run.baseline = base.to_owned();
            assert!(is_fail(&run, "baseline"), "{base}");
        }
    }

    #[test]
    fn missing_representative_test() {
        let mut run = a5(90, 100);
        run.selected_tests = vec![
            "grax-server::phase5_gate other_test".to_owned(),
            A5.representative_test.to_owned(),
        ];
        assert!(is_fail(&run, "representative"));
    }

    #[test]
    fn overflow_scale_measurements() {
        let max = u64::MAX;
        assert_eq!(qualify(&a5(max, max)).verdict, Verdict::Pass);
        let just_below = max / 100 * 79;
        assert!(is_fail(&a5(just_below, max), "below the 80% floor"));
        let mut invalid = a5(90, 100);
        invalid.measurements.lines_covered = max;
        assert!(is_fail(&invalid, "invalid measurements"));
    }

    #[test]
    fn nonzero_receipt_exit_fails() {
        let mut coverage = a5(90, 100);
        coverage.receipts = receipts(1, 0);
        assert!(is_fail(&coverage, "coverage receipt exited 1"));
        let mut diff = a5(90, 100);
        diff.receipts = receipts(0, 1);
        assert!(is_fail(&diff, "changed-line receipt exited 1"));
    }

    #[test]
    fn thresholds_must_match_profile() {
        let mut floor = a5(90, 100);
        floor.thresholds.min_lines = 70;
        assert!(is_fail(&floor, "do not match the compiled"));
        let mut budget = a5(90, 100);
        budget.thresholds.max_uncovered_lines = Some(13);
        assert!(is_fail(&budget, "do not match the compiled"));
    }
}
