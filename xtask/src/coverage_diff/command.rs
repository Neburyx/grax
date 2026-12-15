//! S17: `cargo xtask coverage-diff --input <export> --base <rev> --min-lines <N>`. Exit 0 on a
//! PASS decision, 1 on a FAIL decision or when no decision can be reached (stderr then starts
//! `coverage-diff: ERROR:`), 2 on a usage error before any I/O.

use std::ffi::OsString;
use std::path::Path;

use serde_json::Value;

use super::args;
use super::git_changes::{changed_lines, read_blob};
use super::report::{decide, DiffReport};
use crate::coverage::profile::A5;

/// The decision for parsed arguments; `Err` when it cannot be reached.
pub fn diff(root: &Path, parsed: &args::DiffArgs) -> Result<DiffReport, String> {
    let input = if parsed.input.is_absolute() {
        parsed.input.clone()
    } else {
        root.join(&parsed.input)
    };
    let text = std::fs::read_to_string(&input)
        .map_err(|error| format!("cannot read `{}`: {error}", input.display()))?;
    let export: Value = serde_json::from_str(&text)
        .map_err(|error| format!("`{}` is not JSON: {error}", input.display()))?;
    let changes = changed_lines(root, &parsed.base, &A5)?;
    let head = changes.head.clone();
    decide(&changes, &export, root, parsed.min_lines, &mut |path| {
        read_blob(root, &head, path)
    })
}

pub fn execute(root: &Path, args: &[OsString]) -> (i32, Vec<String>, Vec<String>) {
    let parsed = match args::parse(args) {
        Ok(parsed) => parsed,
        Err(error) => return (2, Vec::new(), vec![format!("coverage-diff: {error}")]),
    };
    match diff(root, &parsed) {
        Ok(report) => (
            if report.pass() { 0 } else { 1 },
            report.render(),
            Vec::new(),
        ),
        Err(why) => {
            // One line, whatever git printed, so a consumer can match the prefix.
            let why = why.lines().map(str::trim).collect::<Vec<_>>().join("; ");
            (1, Vec::new(), vec![format!("coverage-diff: ERROR: {why}")])
        }
    }
}

pub fn run(args: &[OsString]) -> i32 {
    let root = crate::feature_policy::workspace_root();
    let (code, out, err) = execute(&root, args);
    for line in out {
        println!("{line}");
    }
    for line in err {
        eprintln!("{line}");
    }
    code
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::coverage_diff::llvm_lines::tests::{seg, END, ENTRY};
    use crate::coverage_diff::test_repo::TempRepo;
    use serde_json::json;

    fn args(list: &[&str]) -> Vec<OsString> {
        list.iter().map(OsString::from).collect()
    }

    /// A repo whose head adds lines 2-3 to `lib.rs` and a declaration-only `decl.rs`, plus an
    /// export (relative `--input`) in which line 2 executed and line 3 did not.
    fn fixture(tag: &str) -> (TempRepo, String) {
        let repo = TempRepo::new(tag);
        repo.write("crates/grax/src/lib.rs", "fn a() {}\n");
        let base = repo.commit("base");
        repo.write(
            "crates/grax/src/lib.rs",
            "fn a() {}\nfn b() {}\nfn c() {}\n",
        );
        repo.write("crates/grax/src/decl.rs", "pub struct Decl;\n");
        repo.write("crates/grax/tests/t.rs", "fn t() {}\n");
        repo.commit("head");
        let root = std::fs::canonicalize(repo.path()).expect("canonical");
        let export = json!({ "data": [ { "files": [ {
            "filename": root.join("crates/grax/src/lib.rs").display().to_string(),
            "segments": [
                seg(1, 1, 1, ENTRY), seg(1, 10, 0, END),
                seg(2, 1, 1, ENTRY), seg(2, 10, 0, END),
                seg(3, 1, 0, ENTRY), seg(3, 10, 0, END),
            ],
        } ] } ] });
        std::fs::create_dir_all(repo.path().join("out")).expect("out");
        std::fs::write(repo.path().join("out/export.json"), export.to_string()).expect("export");
        // `lib.rs` absent: its changed lines have code (D1: counted as uncovered). Lines 2-3
        // unmapped: a zero denominator.
        let absent = json!({ "data": [ { "files": [] } ] });
        std::fs::write(repo.path().join("out/code.json"), absent.to_string()).expect("code");
        let comments = json!({ "data": [ { "files": [ {
            "filename": root.join("crates/grax/src/lib.rs").display().to_string(),
            "segments": [seg(1, 1, 1, ENTRY), seg(1, 10, 0, END)],
        } ] } ] });
        std::fs::write(repo.path().join("out/comments.json"), comments.to_string())
            .expect("comments");
        (repo, base)
    }

    #[test]
    fn decides_against_a_temp_repo() {
        let (repo, base) = fixture("command");
        let run = |min: &str| {
            execute(
                repo.path(),
                &args(&[
                    "--input",
                    "out/export.json",
                    "--base",
                    &base,
                    "--min-lines",
                    min,
                ]),
            )
        };
        let (code, out, err) = run("50");
        assert_eq!((code, err.len()), (0, 0), "{err:?}");
        assert_eq!(
            out[1],
            "coverage-diff: changed lines 1/2 covered (50.00%); floor 50%"
        );
        assert!(out
            .iter()
            .any(|l| l.starts_with("coverage-diff: region-free crates/grax/src/decl.rs")));
        assert!(out
            .iter()
            .any(|l| l.starts_with("coverage-diff: excluded crates/grax/tests/t.rs")));
        assert_eq!(out.last().map(String::as_str), Some("coverage-diff: PASS"));
        let (code, out, _) = run("51");
        assert_eq!(
            (code, out.last().map(String::as_str)),
            (1, Some("coverage-diff: FAIL"))
        );
    }

    #[test]
    fn a_backend_gated_file_is_excluded_with_its_reason_in_the_receipt() {
        let repo = TempRepo::new("gated");
        repo.write("crates/grax-storage/src/lib.rs", "pub mod kv;\n");
        repo.write("crates/grax-storage/src/kv/mod.rs", "pub fn a() {}\n");
        let base = repo.commit("base");
        repo.write(
            "crates/grax-storage/src/kv/mod.rs",
            "pub fn a() {}\n#[cfg(feature = \"backend-rocksdb\")]\nmod rocks_impl;\npub fn b() {}\n",
        );
        repo.write(
            "crates/grax-storage/src/kv/rocks_impl/mod.rs",
            "pub fn x() {}\npub fn y() {}\n",
        );
        repo.commit("head");
        let root = std::fs::canonicalize(repo.path()).expect("canonical");
        let export = json!({ "data": [ { "files": [ {
            "filename": root.join("crates/grax-storage/src/kv/mod.rs").display().to_string(),
            "segments": [
                seg(1, 1, 1, ENTRY), seg(1, 10, 0, END),
                seg(2, 1, 1, ENTRY), seg(2, 10, 0, END),
                seg(3, 1, 1, ENTRY), seg(3, 10, 0, END),
                seg(4, 1, 1, ENTRY), seg(4, 10, 0, END),
            ],
        } ] } ] });
        std::fs::write(repo.path().join("export.json"), export.to_string()).expect("export");
        let (code, out, err) = execute(
            repo.path(),
            &args(&[
                "--input",
                "export.json",
                "--base",
                &base,
                "--min-lines",
                "80",
            ]),
        );
        assert_eq!((code, err.len()), (0, 0), "{err:?}");
        assert!(out.contains(
            &"coverage-diff: excluded crates/grax-storage/src/kv/rocks_impl/mod.rs: gated solely on feature \
              \"backend-rocksdb\""
                .to_owned()
        ));
        assert!(
            out.iter().all(|line| !line
                .starts_with("coverage-diff: file crates/grax-storage/src/kv/rocks_impl/mod.rs")),
            "its lines are not measured: {out:?}"
        );
        assert_eq!(
            out[1],
            "coverage-diff: changed lines 3/3 covered (100.00%); floor 80%"
        );
    }

    #[test]
    fn undecidable_runs_exit_1_with_an_error() {
        let (repo, base) = fixture("errors");
        for (input, rev, why) in [
            ("out/missing.json", base.as_str(), "cannot read"),
            ("crates/grax/src/lib.rs", base.as_str(), "is not JSON"),
            ("out/export.json", "no-such-rev", "cannot resolve"),
            ("out/comments.json", base.as_str(), "zero denominator"),
        ] {
            let list = ["--input", input, "--base", rev, "--min-lines", "80"];
            let (code, out, err) = execute(repo.path(), &args(&list));
            assert_eq!((code, out.len(), err.len()), (1, 0, 1), "{list:?}");
            assert!(
                err[0].starts_with("coverage-diff: ERROR: ") && err[0].contains(why),
                "{err:?}"
            );
            assert!(!err[0].contains('\n'), "one line: {err:?}");
        }
    }

    #[test]
    fn absent_code_is_a_decided_fail() {
        // `lib.rs` absent from the export with code (D1): lines 2-3 counted as uncovered.
        let (repo, base) = fixture("absent");
        let list = [
            "--input",
            "out/code.json",
            "--base",
            &base,
            "--min-lines",
            "1",
        ];
        let (code, out, err) = execute(repo.path(), &args(&list));
        assert_eq!((code, err.len()), (1, 0), "{err:?}");
        assert_eq!(
            out[1],
            "coverage-diff: changed lines 0/2 covered (0.00%); floor 1%"
        );
        assert!(out.iter().any(|l| l.starts_with(
            "coverage-diff: absent crates/grax/src/lib.rs: changed 2, executable 2, covered 0, \
             uncovered lines 2,3"
        )));
        assert_eq!(out.last().map(String::as_str), Some("coverage-diff: FAIL"));
    }

    #[test]
    fn usage_errors_exit_2_before_any_io() {
        let missing = Path::new("/nonexistent/xtask-coverage-diff-root");
        for list in [
            &[][..],
            &["--input", "x"],
            &["--input", "x", "--base", "b", "--min-lines", "101"],
        ] {
            let (code, out, err) = execute(missing, &args(list));
            assert_eq!((code, out.len(), err.len()), (2, 0, 1), "{list:?}");
            assert!(err[0].starts_with("coverage-diff: "), "{err:?}");
        }
    }
}
