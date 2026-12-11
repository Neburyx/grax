//! Totals of an `llvm-cov export` summary over a profile's scope crates, and the raw verdict.
//! Every count comes from external JSON, so sums are checked; a path is either canonically
//! resolvable inside the repository or rejected, never partially normalized.

use std::fmt;
use std::path::{Component, Path};

use serde_json::Value;

use super::profile::{crate_dir, Profile};

/// A validated measurement: covered never exceeds total and there is at least one line, so the
/// raw verdict can never pass vacuously and the uncovered counts cannot underflow.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Totals {
    lines_covered: u64,
    lines_total: u64,
    branches_covered: u64,
    branches_total: u64,
}

impl Totals {
    pub fn new(
        lines_covered: u64,
        lines_total: u64,
        branches_covered: u64,
        branches_total: u64,
    ) -> Result<Self, SummaryError> {
        if lines_covered > lines_total || branches_covered > branches_total {
            return Err(SummaryError::Malformed(format!(
                "covered exceeds total: lines {lines_covered}/{lines_total}, branches {branches_covered}/{branches_total}"
            )));
        }
        if lines_total == 0 {
            return Err(SummaryError::ZeroLines);
        }
        Ok(Self {
            lines_covered,
            lines_total,
            branches_covered,
            branches_total,
        })
    }

    pub fn lines(&self) -> (u64, u64) {
        (self.lines_covered, self.lines_total)
    }

    pub fn branches(&self) -> (u64, u64) {
        (self.branches_covered, self.branches_total)
    }

    pub fn uncovered_lines(&self) -> u64 {
        self.lines_total - self.lines_covered
    }

    pub fn uncovered_branches(&self) -> u64 {
        self.branches_total - self.branches_covered
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Summary {
    pub totals: Totals,
    /// In-scope files, repository-relative, in export order.
    pub files: Vec<String>,
    pub excluded: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SummaryError {
    Malformed(String),
    NoInScopeFiles {
        root: String,
        excluded: usize,
    },
    ZeroLines,
    /// The profile gates branches but the in-scope files have none: the claim cannot be substantiated.
    ZeroBranches,
    Overflow,
    PathEscapesRoot(String),
}

impl fmt::Display for SummaryError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Malformed(why) => write!(f, "malformed llvm-cov export: {why}"),
            Self::NoInScopeFiles { root, excluded } => write!(
                f,
                "invalid measurement: no in-scope file in the export \
                 ({excluded} excluded; repository root {root})"
            ),
            Self::ZeroLines => f.write_str("invalid measurement: the in-scope files have no lines"),
            Self::ZeroBranches => {
                f.write_str("invalid measurement: the profile gates branches but there are none")
            }
            Self::Overflow => f.write_str("invalid measurement: totals overflow"),
            Self::PathEscapesRoot(path) => write!(f, "export path `{path}` escapes the repository"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PathClass {
    InScope(String),
    OtherWorkspace(String),
    Foreign,
}

/// Classify one export filename against the repository root and the scope crates.
pub fn classify(
    filename: &str,
    repo_root: &Path,
    scope_crates: &[&str],
) -> Result<PathClass, SummaryError> {
    let path = Path::new(filename);
    let relative = if path.is_absolute() {
        let root = lexical(repo_root, filename)?;
        let full = lexical(path, filename)?;
        match full.strip_prefix(root.as_slice()) {
            Some(rest) => rest.to_vec(),
            None => return Ok(PathClass::Foreign),
        }
    } else {
        lexical(path, filename)?
    };
    let joined = relative.join("/");
    let in_scope = scope_crates.iter().any(|krate| {
        let prefix = format!("{}/src/", crate_dir(krate));
        joined.starts_with(&prefix)
    });
    Ok(if in_scope {
        PathClass::InScope(joined)
    } else {
        PathClass::OtherWorkspace(joined)
    })
}

/// Lexical normalization: empty and `.` segments vanish, `..` pops; popping past the start is an
/// escape, never silently absorbed.
fn lexical(path: &Path, original: &str) -> Result<Vec<String>, SummaryError> {
    let mut parts: Vec<String> = Vec::new();
    for component in path.components() {
        match component {
            Component::Normal(part) => parts.push(part.to_string_lossy().into_owned()),
            Component::CurDir | Component::RootDir | Component::Prefix(_) => {}
            Component::ParentDir => {
                if parts.pop().is_none() {
                    return Err(SummaryError::PathEscapesRoot(original.to_owned()));
                }
            }
        }
    }
    Ok(parts)
}

fn count(summary: &Value, kind: &str, file: &str) -> Result<(u64, u64), SummaryError> {
    let field = |name: &str| {
        summary
            .get(kind)
            .and_then(|counts| counts.get(name))
            .and_then(Value::as_u64)
            .ok_or_else(|| {
                SummaryError::Malformed(format!(
                    "`{file}` lacks an integer `summary.{kind}.{name}`"
                ))
            })
    };
    let (total, covered) = (field("count")?, field("covered")?);
    if covered > total {
        return Err(SummaryError::Malformed(format!(
            "`{file}` covers {covered} of {total} {kind}"
        )));
    }
    Ok((covered, total))
}

pub fn summarize(
    export: &Value,
    repo_root: &Path,
    profile: &Profile,
) -> Result<Summary, SummaryError> {
    let files = match export
        .get("data")
        .and_then(Value::as_array)
        .map(Vec::as_slice)
    {
        Some([only]) => only
            .get("files")
            .and_then(Value::as_array)
            .ok_or_else(|| SummaryError::Malformed("`data[0].files` is not an array".to_owned()))?,
        _ => {
            return Err(SummaryError::Malformed(
                "`data` is not a one-element array".to_owned(),
            ))
        }
    };
    let gates_branches = profile.min_branches.is_some();
    let mut sums = [0u64; 4];
    let mut in_scope: Vec<String> = Vec::new();
    let mut excluded = 0;
    for file in files {
        let name = file
            .get("filename")
            .and_then(Value::as_str)
            .ok_or_else(|| SummaryError::Malformed("a file entry lacks `filename`".to_owned()))?;
        let summary = file
            .get("summary")
            .ok_or_else(|| SummaryError::Malformed(format!("`{name}` lacks `summary`")))?;
        let lines = count(summary, "lines", name)?;
        let branches = if gates_branches {
            count(summary, "branches", name)?
        } else {
            (0, 0)
        };
        match classify(name, repo_root, profile.scope_crates)? {
            PathClass::InScope(relative) => {
                if in_scope.contains(&relative) {
                    return Err(SummaryError::Malformed(format!(
                        "`{relative}` appears twice in the export"
                    )));
                }
                for (sum, value) in sums
                    .iter_mut()
                    .zip([lines.0, lines.1, branches.0, branches.1])
                {
                    *sum = sum.checked_add(value).ok_or(SummaryError::Overflow)?;
                }
                in_scope.push(relative);
            }
            PathClass::OtherWorkspace(_) | PathClass::Foreign => excluded += 1,
        }
    }
    if in_scope.is_empty() {
        return Err(SummaryError::NoInScopeFiles {
            root: repo_root.display().to_string(),
            excluded,
        });
    }
    let totals = Totals::new(sums[0], sums[1], sums[2], sums[3])?;
    if gates_branches && sums[3] == 0 {
        return Err(SummaryError::ZeroBranches);
    }
    Ok(Summary {
        totals,
        files: in_scope,
        excluded,
    })
}

/// The strict verdict: the literal floors only. The ADR-074 budget is never consulted here.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RawVerdict {
    pub lines_pass: bool,
    pub branches_pass: Option<bool>,
    pub pass: bool,
}

fn meets(covered: u64, total: u64, min_percent: u32) -> bool {
    u128::from(covered) * 100 >= u128::from(min_percent) * u128::from(total)
}

/// A branch-gated profile with no branches cannot be judged, so it is an error, not a pass.
pub fn raw_verdict(totals: &Totals, profile: &Profile) -> Result<RawVerdict, SummaryError> {
    let lines_pass = meets(totals.lines_covered, totals.lines_total, profile.min_lines);
    let branches_pass = match profile.min_branches {
        Some(_) if totals.branches_total == 0 => return Err(SummaryError::ZeroBranches),
        Some(min) => Some(meets(totals.branches_covered, totals.branches_total, min)),
        None => None,
    };
    Ok(RawVerdict {
        lines_pass,
        branches_pass,
        pass: lines_pass && branches_pass.unwrap_or(true),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::coverage::profile::{A5, A6};
    use serde_json::json;

    const ROOT: &str = "/work/repo";

    fn entry(name: &str, lines: (u64, u64), branches: (u64, u64)) -> Value {
        json!({ "filename": name, "summary": {
            "lines": { "count": lines.1, "covered": lines.0 },
            "branches": { "count": branches.1, "covered": branches.0 } } })
    }

    fn export(files: Vec<Value>) -> Value {
        json!({ "type": "llvm.coverage.json.export", "data": [ { "files": files } ] })
    }

    #[test]
    fn a6_sums_only_wire_src_files() {
        let summary = summarize(
            &export(vec![
                entry("/work/repo/crates/grax-wire/src/lib.rs", (90, 100), (9, 10)),
                entry("crates/grax-wire/src/cell.rs", (10, 10), (1, 2)),
                entry(
                    "/work/repo/crates/grax-core/src/value.rs",
                    (1, 500),
                    (0, 50),
                ),
                entry("/work/repo/crates/grax-wire/tests/leaf.rs", (0, 40), (0, 4)),
                entry(
                    "/home/u/.cargo/registry/src/x/prost/src/lib.rs",
                    (0, 9),
                    (0, 1),
                ),
                entry("/rustc/abc/library/core/src/option.rs", (0, 9), (0, 1)),
            ]),
            Path::new(ROOT),
            &A6,
        )
        .expect("valid");
        assert_eq!(
            summary.totals,
            Totals {
                lines_covered: 100,
                lines_total: 110,
                branches_covered: 10,
                branches_total: 12
            }
        );
        assert_eq!(
            summary.files,
            [
                "crates/grax-wire/src/lib.rs",
                "crates/grax-wire/src/cell.rs"
            ]
        );
        assert_eq!(summary.excluded, 4);
        assert_eq!(
            (
                summary.totals.uncovered_lines(),
                summary.totals.uncovered_branches()
            ),
            (10, 2)
        );
    }

    #[test]
    fn paths_normalize_to_root() {
        let root = Path::new(ROOT);
        let scope = ["grax-wire"];
        for name in [
            "/work/repo/crates/grax-wire/src/lib.rs",
            "/work/repo/./crates//grax-wire/src/lib.rs",
            "crates/grax-wire/src/lib.rs",
            "./crates/grax-wire/src/lib.rs",
            "/work/repo/crates/grax-core/../grax-wire/src/lib.rs",
        ] {
            assert_eq!(
                classify(name, root, &scope),
                Ok(PathClass::InScope("crates/grax-wire/src/lib.rs".to_owned())),
                "{name}"
            );
        }
        assert_eq!(
            classify(
                "/work/repo/crates/grax/src/db.rs",
                root,
                &A5.scope_crates[..1]
            ),
            Ok(PathClass::InScope("crates/grax/src/db.rs".to_owned()))
        );
        assert_eq!(
            classify("/work/repo/crates/grax-wire-extra/src/lib.rs", root, &scope),
            Ok(PathClass::OtherWorkspace(
                "crates/grax-wire-extra/src/lib.rs".to_owned()
            ))
        );
        assert_eq!(
            classify("/elsewhere/crates/grax-wire/src/lib.rs", root, &scope),
            Ok(PathClass::Foreign)
        );
    }

    #[test]
    fn escaping_dotdot_is_rejected() {
        for name in [
            "../crates/grax-wire/src/lib.rs",
            "/work/repo/../../../etc/x.rs",
            "crates/../../x.rs",
        ] {
            assert!(
                matches!(
                    classify(name, Path::new(ROOT), &["grax-wire"]),
                    Err(SummaryError::PathEscapesRoot(_))
                ),
                "{name}"
            );
        }
    }

    #[test]
    fn empty_scope_zero_lines_zero_branches_rejected() {
        let root = Path::new(ROOT);
        let foreign = export(vec![entry("/rustc/x/lib.rs", (1, 1), (1, 1))]);
        assert_eq!(
            summarize(&foreign, root, &A6),
            Err(SummaryError::NoInScopeFiles {
                root: ROOT.to_owned(),
                excluded: 1
            })
        );
        let respelled = export(vec![entry(
            "/private/work/repo/crates/grax-wire/src/lib.rs",
            (1, 1),
            (1, 1),
        )]);
        assert!(
            matches!(
                summarize(&respelled, root, &A6),
                Err(SummaryError::NoInScopeFiles { .. })
            ),
            "a differently spelled root never yields a partial sum"
        );
        let no_lines = export(vec![entry("crates/grax-wire/src/lib.rs", (0, 0), (1, 1))]);
        assert_eq!(
            summarize(&no_lines, root, &A6),
            Err(SummaryError::ZeroLines)
        );
        let no_branches = export(vec![entry("crates/grax-wire/src/lib.rs", (1, 1), (0, 0))]);
        assert_eq!(
            summarize(&no_branches, root, &A6),
            Err(SummaryError::ZeroBranches)
        );
        let a5 = export(vec![entry("crates/grax/src/lib.rs", (1, 1), (0, 0))]);
        assert!(
            summarize(&a5, root, &A5).is_ok(),
            "A5 does not gate branches"
        );
    }

    #[test]
    fn summation_overflow_is_rejected() {
        let big = u64::MAX - 1;
        let overflow = export(vec![
            entry("crates/grax-wire/src/a.rs", (big, big), (1, 1)),
            entry("crates/grax-wire/src/b.rs", (big, big), (1, 1)),
        ]);
        assert_eq!(
            summarize(&overflow, Path::new(ROOT), &A6),
            Err(SummaryError::Overflow)
        );
    }

    #[test]
    fn malformed_exports_rejected() {
        let root = Path::new(ROOT);
        let good = entry("crates/grax-wire/src/lib.rs", (1, 1), (1, 1));
        let cases = [
            json!({}),
            json!({ "data": [] }),
            json!({ "data": [ { "files": [] }, { "files": [] } ] }),
            json!({ "data": [ { "files": {} } ] }),
            export(vec![json!({ "summary": good["summary"].clone() })]),
            export(vec![json!({ "filename": "crates/grax-wire/src/lib.rs" })]),
            export(vec![entry("crates/grax-wire/src/lib.rs", (2, 1), (1, 1))]),
            export(vec![json!({ "filename": "crates/grax-wire/src/lib.rs",
                "summary": { "lines": { "count": "1", "covered": 1 }, "branches": { "count": 1, "covered": 1 } } })]),
            export(vec![json!({ "filename": "crates/grax-wire/src/lib.rs",
                "summary": { "lines": { "count": 1, "covered": 1 } } })]),
            export(vec![
                entry("./crates/grax-wire/src/lib.rs", (1, 1), (1, 1)),
                entry("/work/repo/crates/grax-wire/src/lib.rs", (1, 1), (1, 1)),
            ]),
        ];
        for case in cases {
            assert!(
                matches!(summarize(&case, root, &A6), Err(SummaryError::Malformed(_))),
                "{case}"
            );
        }
    }

    fn totals(lines: (u64, u64), branches: (u64, u64)) -> Totals {
        Totals::new(lines.0, lines.1, branches.0, branches.1).expect("valid totals")
    }

    #[test]
    fn within_budget_measurement_is_still_raw_fail() {
        let historical = totals((2160, 2173), (229, 232));
        assert_eq!(
            (
                historical.uncovered_lines(),
                historical.uncovered_branches()
            ),
            (13, 3)
        );
        assert_eq!(
            raw_verdict(&historical, &A6),
            Ok(RawVerdict {
                lines_pass: false,
                branches_pass: Some(false),
                pass: false
            })
        );
    }

    #[test]
    fn raw_verdict_boundaries() {
        let lines = |covered, total| totals((covered, total), (0, 0));
        let pass = |t: Totals| raw_verdict(&t, &A5).expect("judged").pass;
        assert!(pass(lines(80, 100)));
        assert!(!pass(lines(7999, 10000)));
        assert_eq!(
            raw_verdict(&lines(80, 100), &A5)
                .expect("judged")
                .branches_pass,
            None
        );
        let max = u64::MAX;
        assert!(pass(lines(max, max)));
        assert!(!pass(lines(max / 10 * 7, max)));
        assert!(
            raw_verdict(&totals((5, 5), (2, 2)), &A6)
                .expect("judged")
                .pass
        );
    }

    #[test]
    fn invalid_totals_never_pass() {
        assert_eq!(Totals::new(0, 0, 0, 0), Err(SummaryError::ZeroLines));
        assert!(matches!(
            Totals::new(2, 1, 0, 0),
            Err(SummaryError::Malformed(_))
        ));
        assert!(matches!(
            Totals::new(1, 1, 3, 2),
            Err(SummaryError::Malformed(_))
        ));
        assert_eq!(
            raw_verdict(&totals((1, 1), (0, 0)), &A6),
            Err(SummaryError::ZeroBranches)
        );
    }
}
