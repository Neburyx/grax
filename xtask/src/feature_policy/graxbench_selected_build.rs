//! The benchmark harness, built with the second backend selected.
//!
//! The harness has one binary that writes raw rows through the first engine's own crate, and that
//! crate is a dependency of the harness only behind `backend-<engine>`. A build that selects the second
//! backend therefore must not contain the crate, and every target the build does contain must compile
//! without it. The default build cannot show that: it has the crate, so a raw use in the lib, in
//! another binary, in an example or in a test target compiles there. This check compiles every target
//! of the harness with the second backend selected, in a target directory of its own (as the refused
//! storage builds do), and the compiler decides: an import of the engine crate outside the gated binary
//! is an unresolved import and fails the build, whatever the path form, alias, macro or `extern crate`.
//!
//! The first engine's name is spelled only at run time here (see `perf_gate::seam_guard`).

use std::process::Command;

use super::resolved_graph::Selection;
use super::{workspace_root, Violation, ENGINE};

const PACKAGE: &str = "graxbench";

/// The directory under `target/` the check builds into. It is its own, so the check never waits on the
/// build lock of the process that invoked the stage and never invalidates another policy build.
pub const TARGET_DIR: &str = "feature-policy-graxbench-rocksdb";

/// How many compiler errors a violation quotes.
const QUOTED_ERRORS: usize = 4;

/// The arguments of the check: every target of the harness (library, binaries, examples, tests and any
/// benchmark target), the second backend selected and no default features, from `target_dir`.
pub fn selected_build_args(target_dir: &str) -> Vec<String> {
    ["check", "--locked", "--color", "never", "-p", PACKAGE]
        .into_iter()
        .chain(["--all-targets"])
        .chain(Selection::Rocksdb.args().iter().copied())
        .chain(["--target-dir", target_dir])
        .map(str::to_owned)
        .collect()
}

/// The compiler errors worth quoting: each `error` line (the final "could not compile" summary only
/// when nothing else is present), with the location line that follows it, and the last lines of
/// output when no error line exists.
fn quoted_errors(stderr: &str) -> String {
    let lines: Vec<&str> = stderr.lines().collect();
    let is_error = |line: &&str| line.starts_with("error");
    let mut chosen: Vec<usize> = (0..lines.len())
        .filter(|&index| is_error(&lines[index]) && !lines[index].contains("could not compile"))
        .collect();
    if chosen.is_empty() {
        chosen = (0..lines.len())
            .filter(|&index| is_error(&lines[index]))
            .collect();
    }
    let quoted: Vec<String> = chosen
        .into_iter()
        .take(QUOTED_ERRORS)
        .map(|index| match lines.get(index + 1) {
            Some(next) if next.trim_start().starts_with("-->") => {
                format!("{} {}", lines[index], next.trim())
            }
            _ => lines[index].to_owned(),
        })
        .collect();
    if !quoted.is_empty() {
        return quoted.join(" | ");
    }
    let tail: Vec<&str> = lines
        .iter()
        .rev()
        .filter(|line| !line.trim().is_empty())
        .take(QUOTED_ERRORS)
        .copied()
        .collect();
    if tail.is_empty() {
        "no output".to_owned()
    } else {
        tail.into_iter().rev().collect::<Vec<_>>().join(" | ")
    }
}

/// Judges one compile of the harness with the second backend selected: it must succeed. A failure is a
/// violation that quotes the compiler's errors, and says so when one of them names the engine crate.
pub fn check_selected_build(success: bool, stderr: &str) -> Option<Violation> {
    if success {
        return None;
    }
    let label = Selection::Rocksdb.label();
    let names_engine = stderr
        .lines()
        .filter(|line| line.starts_with("error"))
        .any(|line| line.contains(ENGINE));
    Some(Violation(format!(
        "{PACKAGE} does not compile with the {label} selection{}: {}",
        if names_engine {
            " (the engine crate is used outside its gated target)"
        } else {
            ""
        },
        quoted_errors(stderr)
    )))
}

/// Compiles the harness with the second backend selected. A spawn failure is a violation, never a
/// pass.
pub fn graxbench_selected_build_violations() -> Vec<Violation> {
    let cargo = std::env::var_os("CARGO").unwrap_or_else(|| "cargo".into());
    let root = workspace_root();
    let target_dir = root.join("target").join(TARGET_DIR);
    let output = Command::new(cargo)
        .args(selected_build_args(&target_dir.to_string_lossy()))
        .current_dir(&root)
        .output();
    match output {
        Ok(output) => check_selected_build(
            output.status.success(),
            &String::from_utf8_lossy(&output.stderr),
        )
        .into_iter()
        .collect(),
        Err(error) => vec![Violation(format!(
            "cannot run the {PACKAGE} build with the {} selection: {error}",
            Selection::Rocksdb.label()
        ))],
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The compiler's output for a raw use of the engine crate in a target that does not have it.
    fn unresolved_import_stderr() -> String {
        format!(
            "   Compiling {PACKAGE} v0.0.0 (/w/bench/graxbench)\n\
             error[E0432]: unresolved import `{ENGINE}`\n \
             --> bench/graxbench/src/bin/db-space.rs:3:5\n  |\n\
             3 | use {ENGINE}::Database;\n  |     ^^^^^ use of unresolved module or unlinked \
             crate `{ENGINE}`\n\n\
             For more information about this error, try `rustc --explain E0432`.\n\
             error: could not compile `{PACKAGE}` (bin \"db-space\") due to 1 previous error\n"
        )
    }

    #[test]
    fn a_successful_selected_build_passes() {
        assert_eq!(check_selected_build(true, ""), None);
        assert_eq!(check_selected_build(true, "warning: unused\n"), None);
    }

    #[test]
    fn a_failed_selected_build_is_a_violation_carrying_the_marked_error() {
        let violation = check_selected_build(false, &unresolved_import_stderr()).expect("rejected");
        assert_eq!(
            violation.0,
            format!(
                "{PACKAGE} does not compile with the rocksdb selection (the engine crate is used \
                 outside its gated target): error[E0432]: unresolved import `{ENGINE}` \
                 --> bench/graxbench/src/bin/db-space.rs:3:5"
            )
        );
    }

    #[test]
    fn a_build_failing_on_the_engine_crate_says_so() {
        let planted = [
            format!("error[E0433]: failed to resolve: use of unresolved module or unlinked crate `{ENGINE}`\n"),
            format!("error[E0463]: can't find crate for `{ENGINE}`\n"),
            unresolved_import_stderr(),
        ];
        for stderr in planted {
            let violation = check_selected_build(false, &stderr).expect("rejected");
            assert!(
                violation.0.contains("outside its gated target"),
                "{violation}"
            );
        }
    }

    #[test]
    fn a_build_failing_for_another_reason_is_a_violation_without_the_engine_note() {
        let violation = check_selected_build(
            false,
            "error: failed to select a version for `some-crate`\n\
             error: could not compile `graxbench` due to 1 previous error\n",
        )
        .expect("rejected");
        assert_eq!(
            violation.0,
            format!(
                "{PACKAGE} does not compile with the rocksdb selection: error: failed to select \
                 a version for `some-crate`"
            )
        );
    }

    #[test]
    fn a_failed_build_without_output_is_still_a_violation() {
        let violation = check_selected_build(false, "").expect("rejected");
        assert!(violation.0.ends_with(": no output"), "{violation}");
        let violation = check_selected_build(false, "killed\n\nby a signal\n").expect("rejected");
        assert!(
            violation.0.ends_with(": killed | by a signal"),
            "{violation}"
        );
        let violation = check_selected_build(
            false,
            "error: could not compile `graxbench` due to 1 previous error\n",
        )
        .expect("rejected");
        assert!(
            violation.0.contains("error: could not compile"),
            "{violation}"
        );
    }

    #[test]
    fn at_most_four_errors_are_quoted() {
        let stderr: String = (0..9).map(|n| format!("error: problem {n}\n")).collect();
        let violation = check_selected_build(false, &stderr).expect("rejected");
        assert!(violation
            .0
            .ends_with("problem 0 | error: problem 1 | error: problem 2 | error: problem 3"));
    }

    #[test]
    fn the_selected_build_command_is_pinned() {
        assert_eq!(
            selected_build_args("/w/target/dir"),
            [
                "check",
                "--locked",
                "--color",
                "never",
                "-p",
                "graxbench",
                "--all-targets",
                "--no-default-features",
                "--features",
                "backend-rocksdb",
                "--target-dir",
                "/w/target/dir",
            ]
        );
    }

    #[test]
    fn the_live_graxbench_compiles_under_the_second_backend_selection() {
        assert_eq!(graxbench_selected_build_violations(), Vec::new());
    }
}
