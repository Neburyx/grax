//! The Python tests. Cargo's test legs run only some of them, `bench/py/test_write_*.py` through
//! `bench/graxbench/tests/write_verdicts.rs`, so all are listed and run here too. They use the
//! standard library only.
//!
//! The count of a file is the tests it ran and did not skip. Some tests are skipped below a Python
//! version, so the count depends on the interpreter: an older one than the machine's that filled
//! the test-count record counts fewer, and the gate reports a drop.

use std::path::Path;
use std::process::Stdio;

/// The test files, relative to the workspace root. Each is run as a script, so a missing file fails.
pub const TEST_FILES: [&str; 19] = [
    "bench/py/test_claim_sweep.py",
    "bench/py/test_run_admit.py",
    "bench/py/test_run_attempts.py",
    "bench/py/test_run_conditions.py",
    "bench/py/test_run_machine.py",
    "bench/py/test_run_one.py",
    "bench/py/test_run_plan.py",
    "bench/py/test_run_sets.py",
    "bench/py/test_run_shapes.py",
    "bench/py/test_write_admission.py",
    "bench/py/test_write_collect.py",
    "bench/py/test_write_conform.py",
    "bench/py/test_write_flags.py",
    "bench/py/test_write_hypothesis.py",
    "bench/py/test_write_lists.py",
    "bench/py/test_write_report.py",
    "bench/py/test_write_rows.py",
    "bench/py/test_write_runs.py",
    "scripts/test_grax_load.py",
];

/// The oldest Python the tests have passed on.
pub const MIN_VERSION: (u32, u32) = (3, 9);

const VERSION_PROBE: &str = "import sys; print('%d.%d' % sys.version_info[:2])";

/// Accepts the probe's output, `<major>.<minor>`, from [`MIN_VERSION`] on.
pub fn check_version(printed: &str) -> Result<(), String> {
    let printed = printed.trim();
    let version = printed
        .split_once('.')
        .and_then(|(major, minor)| Some((major.parse().ok()?, minor.parse().ok()?)))
        .ok_or_else(|| format!("python3 printed `{printed}` instead of its version"))?;
    let (major, minor) = MIN_VERSION;
    if version < MIN_VERSION {
        return Err(format!(
            "the Python tests need Python {major}.{minor} or later; found {printed}"
        ));
    }
    Ok(())
}

/// The count in unittest's `Ran N tests in ...` line, if there is one.
fn tests_run(stderr: &str) -> Option<u64> {
    stderr.lines().rev().find_map(|line| {
        let (count, rest) = line.strip_prefix("Ran ")?.split_once(' ')?;
        (rest.starts_with("test ") || rest.starts_with("tests ")).then(|| count.parse().ok())?
    })
}

/// The `skipped=N` of unittest's closing `OK (...)` line, or 0.
fn tests_skipped(stderr: &str) -> u64 {
    stderr
        .lines()
        .rev()
        .find_map(|line| {
            let notes = line.strip_prefix("OK (")?.strip_suffix(')')?;
            notes
                .split(", ")
                .find_map(|note| note.strip_prefix("skipped=")?.parse().ok())
        })
        .unwrap_or(0)
}

/// Runs one test file, echoing what it prints, and returns how many tests it ran without
/// skipping. It passes only if it exits 0 and reports at least one test: a file that has lost its
/// call to `unittest.main` exits 0 having run nothing.
fn run_file(python: &str, root: &Path, file: &str) -> Result<u64, String> {
    let output = super::command(python, root)
        .args(["-B", file])
        .stdout(Stdio::inherit())
        .stderr(Stdio::piped())
        .output()
        .map_err(|error| format!("cannot run `{python} {file}`: {error}"))?;
    let stderr = String::from_utf8_lossy(&output.stderr);
    eprint!("{stderr}");
    if !output.status.success() {
        return Err(format!("{file} failed"));
    }
    match tests_run(&stderr) {
        Some(tests @ 1..) => Ok(tests.saturating_sub(tests_skipped(&stderr))),
        _ => Err(format!("{file} ran no tests")),
    }
}

/// Checks `python`'s version, then runs every file of [`TEST_FILES`] under `root`; returns the
/// tests each file ran.
pub fn run(python: &str, root: &Path) -> Result<Vec<(&'static str, u64)>, String> {
    // `-B` keeps `__pycache__` out of the tree.
    let interpreter = || super::command(python, root);
    let cannot_run = |error| format!("cannot run `{python}`, which the Python tests need: {error}");
    let probe = interpreter()
        .args(["-B", "-c", VERSION_PROBE])
        .output()
        .map_err(cannot_run)?;
    if !probe.status.success() {
        return Err(format!(
            "`{python}` could not print its version: {}",
            String::from_utf8_lossy(&probe.stderr)
        ));
    }
    check_version(&String::from_utf8_lossy(&probe.stdout))?;
    let mut ran = Vec::new();
    let mut failed = Vec::new();
    for file in TEST_FILES {
        match run_file(python, root, file) {
            Ok(tests) => ran.push((file, tests)),
            Err(error) => failed.push(error),
        }
    }
    if failed.is_empty() {
        println!("gate: python-tests: {} files pass", TEST_FILES.len());
        Ok(ran)
    } else {
        Err(format!("Python tests failed: {}", failed.join("; ")))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::feature_policy::workspace_root;

    #[test]
    fn the_version_floor_is_enforced() {
        for accepted in ["3.9\n", "3.12", "3.15", "4.0"] {
            assert_eq!(check_version(accepted), Ok(()), "{accepted}");
        }
        for old in ["3.8", "2.7"] {
            let error = check_version(old).unwrap_err();
            assert!(error.contains("3.9 or later"), "{error}");
            assert!(error.contains(old), "{error}");
        }
        for garbled in ["", "3", "three.nine"] {
            assert!(check_version(garbled).is_err(), "{garbled}");
        }
    }

    #[test]
    fn a_file_passes_only_if_it_succeeds_and_runs_a_test() {
        let root = std::env::temp_dir().join(format!("xtask-python-{}", std::process::id()));
        std::fs::create_dir_all(&root).unwrap();
        let case = |name: &str, body: &str, main: bool| {
            let main = if main { "unittest.main()\n" } else { "" };
            let source = format!("import unittest\nclass T(unittest.TestCase):\n{body}\n{main}");
            std::fs::write(root.join(name), source).unwrap();
            run_file("python3", &root, name)
        };
        let passing = "    def test_a(self): pass";
        assert_eq!(case("passes.py", passing, true), Ok(1));
        let skipping = "    def test_a(self): pass\n    def test_b(self): self.skipTest('x')";
        assert_eq!(case("skips.py", skipping, true), Ok(1));
        let failing = "    def test_a(self): self.fail()";
        assert_eq!(
            case("fails.py", failing, true),
            Err("fails.py failed".to_owned())
        );
        // Python 3.12 and later exit non-zero for an empty run; earlier versions exit 0.
        let error = case("empty.py", "    pass", true).unwrap_err();
        assert!(error.starts_with("empty.py "), "{error}");
        assert_eq!(
            case("cut.py", passing, false),
            Err("cut.py ran no tests".to_owned())
        );
        std::fs::remove_dir_all(&root).unwrap();
    }

    #[test]
    fn the_count_of_tests_run_is_read_from_the_report() {
        assert_eq!(tests_run("..\nRan 2 tests in 0.1s\n\nOK\n"), Some(2));
        assert_eq!(tests_run("Ran 1 test in 0.1s\n"), Some(1));
        assert_eq!(tests_run("Ran 0 tests in 0.0s\n"), Some(0));
        assert_eq!(tests_run("Ran the server\nOK\n"), None);
    }

    #[test]
    fn skipped_tests_are_read_from_the_closing_line() {
        assert_eq!(tests_skipped("Ran 5 tests in 0.1s\n\nOK (skipped=2)\n"), 2);
        assert_eq!(tests_skipped("OK (skipped=1, expected failures=3)\n"), 1);
        assert_eq!(tests_skipped("OK (expected failures=3)\n"), 0);
        assert_eq!(tests_skipped("Ran 1 test in 0.1s\n\nOK\n"), 0);
    }

    #[test]
    fn a_missing_interpreter_fails_and_says_why() {
        let error = run("grax-no-such-python", &workspace_root()).unwrap_err();
        assert!(error.contains("grax-no-such-python"), "{error}");
        assert!(error.contains("the Python tests need"), "{error}");
    }

    #[test]
    fn every_python_test_file_is_listed() {
        let root = workspace_root();
        let mut found = Vec::new();
        for dir in ["bench/py", "scripts"] {
            for entry in std::fs::read_dir(root.join(dir)).unwrap() {
                let name = entry.unwrap().file_name().into_string().unwrap();
                if name.starts_with("test_") && name.ends_with(".py") {
                    found.push(format!("{dir}/{name}"));
                }
            }
        }
        found.sort();
        assert_eq!(found, TEST_FILES);
    }
}
