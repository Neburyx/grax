//! Changed-line coverage of the work not yet pushed, printed after the coverage stage from the A5
//! export. It reports only: nothing here can fail the gate. The enforced changed-line floor is the
//! A5 policy's own, against its fixed base.

use std::path::{Path, PathBuf};

use crate::coverage::profile::A5;
use crate::coverage_diff::args::DiffArgs;
use crate::coverage_diff::command::diff;
use crate::coverage_diff::git_base::{git_stdout, resolve_commit};
use crate::coverage_diff::git_changes::changed_lines;

/// The variable with which the caller names the base. A gate machine gets `HEAD` alone, so it
/// has no `origin/main` to fall back on.
pub const BASE_ENV: &str = "GRAX_COVERAGE_BASE";
/// The base without the variable: `main` as last pushed.
pub const PUSHED_MAIN: &str = "refs/remotes/origin/main";
/// The floor the figure is shown against.
const FLOOR: u32 = 80;

/// The lines to print for the export at `input`, against the merge base of `HEAD` and the base.
pub fn report(root: &Path, input: &str, given: Option<&str>) -> Vec<String> {
    let rev = given.filter(|rev| !rev.is_empty()).unwrap_or(PUSHED_MAIN);
    lines(root, input, rev)
        .unwrap_or_else(|why| vec![format!("no figure against `{rev}`: {why}")])
        .into_iter()
        .map(|line| format!("gate: unpushed coverage (report only): {line}"))
        .collect()
}

fn lines(root: &Path, input: &str, rev: &str) -> Result<Vec<String>, String> {
    let hint = |why| format!("{why}; name a base with {BASE_ENV}=<commit>");
    let base = resolve_commit(root, rev).map_err(hint)?;
    let base = git_stdout(root, &["merge-base", &base, "HEAD"])?
        .trim()
        .to_owned();
    // A change with no production line has no ratio, which `diff` treats as an error.
    if changed_lines(root, &base, &A5)?.added.is_empty() {
        return Ok(vec![format!("base {base}: no changed production file")]);
    }
    let args = DiffArgs {
        input: PathBuf::from(input),
        base,
        min_lines: FLOOR,
    };
    let report = diff(root, &args)?;
    let mut lines = report.render();
    // The verdict line would read as the gate's own.
    lines.pop();
    lines.retain(|line| !line.starts_with("coverage-diff: excluded "));
    if !report.pass() {
        lines.push(format!("below {FLOOR}%; not enforced"));
    }
    Ok(lines)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::coverage_diff::llvm_lines::tests::{seg, END, ENTRY};
    use crate::coverage_diff::test_repo::TempRepo;
    use serde_json::json;

    const LIB: &str = "crates/grax/src/lib.rs";

    /// A branch adding one uncovered line to `lib.rs`, with `main` moved on since it started;
    /// returns the repository and the tip of that `main`.
    fn fixture(tag: &str) -> (TempRepo, String) {
        let repo = TempRepo::new(tag);
        repo.write(LIB, "fn a() {}\n");
        repo.write(".gitignore", "/out\n");
        let start = repo.commit("start");
        repo.write("crates/grax/src/other.rs", "fn o() {}\n");
        let main = repo.commit("main moves");
        repo.git(&["checkout", "-q", &start]);
        repo.write(LIB, "fn a() {}\nfn b() {}\n");
        repo.commit("branch");
        let root = std::fs::canonicalize(repo.path()).expect("canonical");
        let export = json!({ "data": [ { "files": [ {
            "filename": root.join(LIB).display().to_string(),
            "segments": [
                seg(1, 1, 1, ENTRY), seg(1, 10, 0, END),
                seg(2, 1, 0, ENTRY), seg(2, 10, 0, END),
            ],
        } ] } ] });
        std::fs::create_dir_all(repo.path().join("out")).expect("out");
        std::fs::write(repo.path().join("out/e.json"), export.to_string()).expect("export");
        (repo, main)
    }

    fn joined(repo: &TempRepo, given: Option<&str>) -> String {
        report(repo.path(), "out/e.json", given).join("\n")
    }

    #[test]
    fn the_figure_counts_only_the_branch_since_it_left_the_base() {
        let (repo, main) = fixture("unpushed");
        let given = joined(&repo, Some(&main));
        assert!(given.contains("changed lines 0/1 covered"), "{given}");
        assert!(given.ends_with("below 80%; not enforced"), "{given}");
        assert!(
            !given.contains("other.rs") && !given.contains("FAIL"),
            "{given}"
        );

        repo.git(&["update-ref", PUSHED_MAIN, &main]);
        assert_eq!(joined(&repo, None), given);
        assert_eq!(joined(&repo, Some("")), given);
    }

    #[test]
    fn a_missing_base_or_an_unchanged_tree_is_a_line_and_no_failure() {
        let (repo, _) = fixture("nobase");
        let missing = joined(&repo, None);
        assert!(missing.contains("no figure against"), "{missing}");
        assert!(missing.contains(BASE_ENV), "{missing}");
        let same = joined(&repo, Some("HEAD"));
        assert!(same.ends_with("no changed production file"), "{same}");
    }
}
