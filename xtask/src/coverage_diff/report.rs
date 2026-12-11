//! S15/S16: the changed-line decision. A `DiffReport` exists only through `decide`, so every report
//! carries either a real ratio or the justified vacuous 0 of 0 with its exemptions, and the floor
//! it was judged against.

use std::path::Path;

use serde_json::Value;

use super::git_changes::{ChangeSet, Exclusion};
use super::line_coverage::{measure, AbsentLines, ChangedLineCoverage, FileLines};
use super::llvm_lines::export_lines;
use super::path_identity::RepoPath;
use super::region_free::RegionFree;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DiffReport {
    base: String,
    head: String,
    min_lines: u32,
    coverage: ChangedLineCoverage,
    files: Vec<FileLines>,
    absent: Vec<AbsentLines>,
    region_free: Vec<RegionFree>,
    exclusions: Vec<Exclusion>,
    pass: bool,
}

/// Judge the changed production lines of `changes` against `export` at `min_lines` percent.
/// `source` reads a changed file's committed text, for the region-free proof of absent files.
pub fn decide(
    changes: &ChangeSet,
    export: &Value,
    root: &Path,
    min_lines: u32,
    source: &mut dyn FnMut(&RepoPath) -> Result<String, String>,
) -> Result<DiffReport, String> {
    if min_lines > 100 {
        return Err(format!("--min-lines {min_lines} is not a percentage"));
    }
    let lines = export_lines(export, root)?;
    let measured = measure(changes, &lines, source)?;
    let coverage = measured.coverage()?;
    let pass = coverage.meets(min_lines)?;
    Ok(DiffReport {
        base: changes.base.clone(),
        head: changes.head.clone(),
        min_lines,
        coverage,
        files: measured.files,
        absent: measured.absent,
        region_free: measured.region_free,
        exclusions: changes.exclusions.clone(),
        pass,
    })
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

impl DiffReport {
    pub fn pass(&self) -> bool {
        self.pass
    }

    pub fn coverage(&self) -> ChangedLineCoverage {
        self.coverage
    }

    pub fn base(&self) -> &str {
        &self.base
    }

    /// The commit the changed lines were taken from; a producer binds it to the measured commit.
    pub fn head(&self) -> &str {
        &self.head
    }

    pub fn region_free(&self) -> &[RegionFree] {
        &self.region_free
    }

    pub fn render(&self) -> Vec<String> {
        let covered = self.coverage.covered();
        let total = self.coverage.total();
        let ratio = if self.coverage.is_vacuous() {
            "changed lines 0/0 covered (vacuous: every changed line is in a region-free file)"
                .to_owned()
        } else {
            let percent = covered as f64 * 100.0 / total as f64;
            format!("changed lines {covered}/{total} covered ({percent:.2}%)")
        };
        let mut lines = vec![
            format!("base {}; head {}", self.base, self.head),
            format!("{ratio}; floor {}%", self.min_lines),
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
        for absent in &self.absent {
            let file = &absent.lines;
            lines.push(format!(
                "absent {}: changed {}, executable {}, covered 0, uncovered lines {}, \
                 not executable {}; {}",
                file.path,
                file.changed,
                file.mapped,
                list(&file.uncovered),
                list(&file.unmapped),
                absent.reason
            ));
        }
        for exempt in &self.region_free {
            lines.push(format!(
                "region-free {}: changed {}, absent from the export, declaration-only",
                exempt.path(),
                exempt.changed()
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::coverage_diff::llvm_lines::tests::{seg, END, ENTRY};
    use serde_json::json;
    use std::collections::{BTreeMap, BTreeSet};

    const ROOT: &str = "/work/repo";
    const LIB: &str = "crates/grax/src/lib.rs";
    const DECL: &str = "crates/grax/src/decl.rs";
    const CODE: &str = "crates/grax/src/code.rs";
    const BROKEN: &str = "crates/grax/src/broken.rs";
    const VERBATIM: &str = "crates/grax/src/verbatim.rs";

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
            "filename": format!("{ROOT}/{LIB}"),
            "segments": [
                seg(1, 1, 3, ENTRY),
                seg(8, 20, 0, END),
                seg(9, 1, 0, ENTRY),
                seg(10, 9, 0, END),
            ],
        } ] } ] })
    }

    /// Committed sources of the files absent from the export.
    fn source(path: &RepoPath) -> Result<String, String> {
        match path.as_str() {
            DECL => Ok("/// Docs.\n#[derive(Debug)]\npub struct Decl { pub id: u64 }\n".to_owned()),
            CODE => Ok("pub fn run<T>(t: T) -> T {\n    t\n}\npub struct Plain;\n".to_owned()),
            BROKEN => Ok("fn {".to_owned()),
            VERBATIM => Ok("macro m() {}\n".to_owned()),
            other => Err(format!("no committed `{other}`")),
        }
    }

    fn decide_on(files: &[(&str, &[u32])], min: u32) -> Result<DiffReport, String> {
        decide(
            &changes(files),
            &export(),
            Path::new(ROOT),
            min,
            &mut source,
        )
    }

    #[test]
    fn changed_line_floor() {
        // 8 of 10 executable changed lines covered: exactly 80%; line 11 is not executable.
        let exact = decide_on(&[(LIB, &[1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11])], 80).expect("decides");
        assert!(exact.pass());
        assert_eq!(
            (exact.coverage().covered(), exact.coverage().total()),
            (8, 10)
        );
        let below = decide_on(&[(LIB, &[1, 2, 3, 4, 5, 6, 7, 9, 10])], 80).expect("decides");
        assert!(!below.pass(), "7/9 is below 80%");
        assert!(decide_on(&[(LIB, &[1])], 101)
            .expect_err("percent")
            .contains("not a percentage"));
        // A file with no added lines is not looked up at all.
        assert!(decide_on(
            &[(LIB, &[1]), ("crates/grax/src/deleted_lines.rs", &[])],
            80
        )
        .is_ok());
        assert_eq!(
            (exact.base(), exact.head()),
            ("b".repeat(40).as_str(), "h".repeat(40).as_str())
        );
    }

    #[test]
    fn absent_files_need_the_syntax_proof() {
        // An absent declaration-only file is exempt and listed; the ratio comes from the rest.
        let mixed = decide_on(&[(LIB, &[9]), (DECL, &[1, 2, 3])], 80).expect("decides");
        assert_eq!(
            (mixed.coverage().covered(), mixed.coverage().total()),
            (0, 1)
        );
        assert!(!mixed.pass());
        assert_eq!(mixed.region_free().len(), 1);
        // An absent file with real code (D1): its added executable lines are uncovered.
        let counted = decide_on(&[(LIB, &[1]), (CODE, &[1, 2, 3, 4])], 80).expect("decides");
        assert_eq!(
            (counted.coverage().covered(), counted.coverage().total()),
            (1, 4)
        );
        assert!(!counted.pass());
        assert!(counted.render().contains(
            &"coverage-diff: absent crates/grax/src/code.rs: changed 4, executable 3, covered 0, \
              uncovered lines 1,2,3, not executable 4; not declaration-only: it has a function body"
                .to_owned()
        ));
        // Absent with code but no counted added line: it joins the file set, so zero is an error.
        let error = decide_on(&[(CODE, &[4])], 80).expect_err("zero");
        assert!(error.contains("zero denominator"), "{error}");
        // Unparsable or unparsed sources stay errors.
        for (path, why) in [
            (BROKEN, "does not parse"),
            (VERBATIM, "unparsed item tokens"),
        ] {
            let error = decide_on(&[(LIB, &[1]), (path, &[1])], 80).expect_err(why);
            assert!(error.contains(why), "{error}");
        }
        // An absent file whose committed text cannot be read is an error.
        let error = decide_on(&[(LIB, &[1]), ("crates/grax/src/gone.rs", &[1])], 80)
            .expect_err("unreadable");
        assert!(error.contains("no committed"), "{error}");
    }

    #[test]
    fn vacuous_pass_only_from_region_free_files() {
        let vacuous = decide_on(&[(DECL, &[1, 2, 3])], 100).expect("justified");
        assert!(vacuous.pass() && vacuous.coverage().is_vacuous());
        assert_eq!(
            vacuous.render()[1..3],
            [
                "coverage-diff: changed lines 0/0 covered (vacuous: every changed line is in a \
                 region-free file); floor 100%"
                    .to_owned(),
                "coverage-diff: region-free crates/grax/src/decl.rs: changed 3, absent from the \
                 export, declaration-only"
                    .to_owned(),
            ]
        );
        // A comment-only change to a measured file is a zero denominator, never a vacuous PASS,
        // even beside a region-free file.
        for files in [&[(LIB, &[11, 12][..])][..], &[(LIB, &[11]), (DECL, &[1])]] {
            let error = decide_on(files, 80).expect_err("comment-only");
            assert!(error.contains("zero denominator"), "{files:?}: {error}");
        }
        // No changed production line at all: nothing is proven, so nothing passes.
        let error = decide_on(&[], 80).expect_err("nothing changed");
        assert!(error.contains("nothing is proven region-free"), "{error}");
    }

    #[test]
    fn report_has_a_private_constructor_and_renders_every_part() {
        let report = decide_on(&[(LIB, &[2, 9, 11]), (DECL, &[2])], 80).expect("decides");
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
                "coverage-diff: region-free crates/grax/src/decl.rs: changed 1, absent from the \
                 export, declaration-only"
                    .to_owned(),
                "coverage-diff: excluded crates/grax/tests/t.rs: outside src/ (tests, benches, \
                 examples, build scripts)"
                    .to_owned(),
                "coverage-diff: FAIL".to_owned(),
            ]
        );
    }
}
