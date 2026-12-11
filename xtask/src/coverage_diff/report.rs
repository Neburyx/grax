//! S15: the changed-line decision. A `DiffReport` exists only through `decide`, so every report
//! carries a real, non-vacuous ratio and the floor it was judged against.

use std::path::Path;

use serde_json::Value;

use super::git_changes::{ChangeSet, Exclusion};
use super::line_coverage::{measure, ChangedLineCoverage, FileLines};
use super::llvm_lines::export_lines;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DiffReport {
    base: String,
    head: String,
    min_lines: u32,
    coverage: ChangedLineCoverage,
    files: Vec<FileLines>,
    exclusions: Vec<Exclusion>,
    pass: bool,
}

/// Judge the changed production lines of `changes` against `export` at `min_lines` percent.
pub fn decide(
    changes: &ChangeSet,
    export: &Value,
    root: &Path,
    min_lines: u32,
) -> Result<DiffReport, String> {
    if min_lines > 100 {
        return Err(format!("--min-lines {min_lines} is not a percentage"));
    }
    let lines = export_lines(export, root)?;
    let (covered, total, files) = measure(changes, &lines)?;
    let coverage = ChangedLineCoverage::new(covered, total)?;
    let pass = coverage.meets(min_lines)?;
    Ok(DiffReport {
        base: changes.base.clone(),
        head: changes.head.clone(),
        min_lines,
        coverage,
        files,
        exclusions: changes.exclusions.clone(),
        pass,
    })
}

impl DiffReport {
    pub fn pass(&self) -> bool {
        self.pass
    }

    pub fn coverage(&self) -> ChangedLineCoverage {
        self.coverage
    }

    pub fn render(&self) -> Vec<String> {
        let covered = self.coverage.covered();
        let total = self.coverage.total();
        let percent = covered as f64 * 100.0 / total as f64;
        let mut lines = vec![
            format!("base {}; head {}", self.base, self.head),
            format!(
                "changed lines {covered}/{total} covered ({percent:.2}%); floor {}%",
                self.min_lines
            ),
        ];
        for file in &self.files {
            lines.push(format!(
                "file {}: changed {}, executable {}, covered {}, uncovered lines {}, \
                 not executable {}",
                file.path,
                file.changed,
                file.mapped,
                file.covered,
                list(&file.uncovered),
                list(&file.unmapped)
            ));
        }
        for exclusion in &self.exclusions {
            lines.push(format!("excluded {}: {}", exclusion.path, exclusion.reason));
        }
        lines.push(if self.pass { "PASS" } else { "FAIL" }.to_owned());
        lines
            .into_iter()
            .map(|line| format!("coverage-diff: {line}"))
            .collect()
    }
}

fn list(lines: &[u32]) -> String {
    if lines.is_empty() {
        "none".to_owned()
    } else {
        lines
            .iter()
            .map(u32::to_string)
            .collect::<Vec<_>>()
            .join(",")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::coverage_diff::llvm_lines::tests::{seg, END, ENTRY};
    use crate::coverage_diff::path_identity::RepoPath;
    use serde_json::json;
    use std::collections::{BTreeMap, BTreeSet};

    const ROOT: &str = "/work/repo";

    fn changes(files: &[(&str, &[u32])]) -> ChangeSet {
        ChangeSet {
            base: "b".repeat(40),
            head: "h".repeat(40),
            added: files
                .iter()
                .map(|(path, lines)| {
                    (
                        RepoPath::parse(path).expect("path"),
                        lines.iter().copied().collect::<BTreeSet<u32>>(),
                    )
                })
                .collect::<BTreeMap<_, _>>(),
            exclusions: vec![Exclusion {
                path: "crates/grax/tests/t.rs".to_owned(),
                reason: "outside src/ (tests, benches, examples, build scripts)".to_owned(),
            }],
        }
    }

    /// `crates/grax/src/lib.rs`: lines 1-10 mapped, 1-8 executed and 9-10 not; 11 is a comment.
    fn export() -> Value {
        json!({ "data": [ { "files": [ {
            "filename": format!("{ROOT}/crates/grax/src/lib.rs"),
            "segments": [
                seg(1, 1, 3, ENTRY),
                seg(8, 20, 0, END),
                seg(9, 1, 0, ENTRY),
                seg(10, 9, 0, END),
            ],
        } ] } ] })
    }

    fn decide_on(files: &[(&str, &[u32])], min: u32) -> Result<DiffReport, String> {
        decide(&changes(files), &export(), Path::new(ROOT), min)
    }

    #[test]
    fn changed_line_floor() {
        let lib = "crates/grax/src/lib.rs";
        // 8 of 10 executable changed lines covered: exactly 80%; line 11 is not executable.
        let exact = decide_on(&[(lib, &[1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11])], 80).expect("decides");
        assert!(exact.pass());
        assert_eq!(
            (exact.coverage().covered(), exact.coverage().total()),
            (8, 10)
        );
        let below = decide_on(&[(lib, &[1, 2, 3, 4, 5, 6, 7, 9, 10])], 80).expect("decides");
        assert!(!below.pass(), "7/9 is below 80%");
        let error =
            decide_on(&[(lib, &[1]), ("crates/grax/src/absent.rs", &[1])], 80).expect_err("absent");
        assert!(
            error.contains("`crates/grax/src/absent.rs` is absent from the export"),
            "{error}"
        );
        let comments_only = decide_on(&[(lib, &[11, 12])], 80).expect_err("zero");
        assert!(comments_only.contains("zero denominator"));
        assert!(decide_on(&[(lib, &[1])], 101)
            .expect_err("percent")
            .contains("not a percentage"));
        // A file with no added lines is not looked up at all.
        assert!(decide_on(
            &[(lib, &[1]), ("crates/grax/src/deleted_lines.rs", &[])],
            80
        )
        .is_ok());
    }

    #[test]
    fn report_has_a_private_constructor_and_renders_every_part() {
        let report = decide_on(&[("crates/grax/src/lib.rs", &[2, 9, 11])], 80).expect("decides");
        assert_eq!(
            report.render(),
            [
                format!(
                    "coverage-diff: base {}; head {}",
                    "b".repeat(40),
                    "h".repeat(40)
                ),
                "coverage-diff: changed lines 1/2 covered (50.00%); floor 80%".to_owned(),
                "coverage-diff: file crates/grax/src/lib.rs: changed 3, executable 2, covered 1, \
                 uncovered lines 9, not executable 11"
                    .to_owned(),
                "coverage-diff: excluded crates/grax/tests/t.rs: outside src/ (tests, benches, \
                 examples, build scripts)"
                    .to_owned(),
                "coverage-diff: FAIL".to_owned(),
            ]
        );
    }
}
