//! The Python tests, which no cargo leg runs. They use the standard library only.

use std::path::Path;

/// The test files, relative to the workspace root. Each is run as a script, so a missing file fails.
pub const TEST_FILES: [&str; 2] = ["bench/py/test_claim_sweep.py", "scripts/test_grax_load.py"];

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

/// Checks `python`'s version, then runs every file of [`TEST_FILES`] under `root`.
pub fn run(python: &str, root: &Path) -> Result<(), String> {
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
    let mut failed = Vec::new();
    for file in TEST_FILES {
        let status = interpreter()
            .args(["-B", file])
            .status()
            .map_err(cannot_run)?;
        if !status.success() {
            failed.push(file);
        }
    }
    if failed.is_empty() {
        println!("gate: python-tests: {} files pass", TEST_FILES.len());
        Ok(())
    } else {
        Err(format!("Python tests failed in {}", failed.join(", ")))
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
