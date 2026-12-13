//! The census: the unfiltered all-targets check. Every target must compile; there is no allowance
//! for a target that does not.

const PREFIX: &str = "error: could not compile ";

pub const ARGS: [&str; 8] = [
    "check",
    "--locked",
    "--workspace",
    "--all-targets",
    "--keep-going",
    "--color",
    "never",
    "--message-format=human",
];

/// Parses one `could not compile` line into `(package, test)`. Only test targets may be keys.
fn key(line: &str) -> Option<(String, String)> {
    let rest = line.strip_prefix(PREFIX)?.strip_prefix('`')?;
    let (package, rest) = rest.split_once('`')?;
    let rest = rest.strip_prefix(" (test \"")?;
    let (name, _trailing) = rest.split_once("\")")?;
    if package.is_empty() || name.is_empty() || name.contains('"') {
        return None;
    }
    Some((package.to_owned(), name.to_owned()))
}

/// Checks the census: the check must succeed, and no target may have failed to compile.
pub fn evaluate(code: Option<i32>, stderr: &str) -> Result<(), String> {
    // A signal or a startup failure says nothing about which targets compile.
    if code != Some(0) && code != Some(101) {
        return Err(format!("cargo check exited {code:?}, not 0 or 101"));
    }
    let mut failed = None;
    for line in stderr.lines() {
        let line = line.trim_end();
        if line.starts_with(PREFIX) {
            let key = key(line).ok_or_else(|| format!("not a test compile key: {line}"))?;
            failed.get_or_insert(key);
        }
    }
    if let Some((package, name)) = failed {
        return Err(format!("compile failure: {package} test {name}"));
    }
    if code != Some(0) {
        return Err(format!(
            "cargo check exited {code:?} but no compile failure was reported"
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    const FAILING: &str =
        "error: could not compile `grax-example` (test \"example_target\") due to 1 previous error";

    #[test]
    fn a_clean_check_passes() {
        assert_eq!(
            evaluate(Some(0), "   Compiling grax-example\nwarning: x\n"),
            Ok(())
        );
    }

    #[test]
    fn a_non_compiling_test_target_fails_the_stage() {
        let stderr = format!(
            "   Compiling grax-example\n{FAILING}\nwarning: build failed, waiting for other jobs\n"
        );
        assert_eq!(
            evaluate(Some(101), &stderr).unwrap_err(),
            "compile failure: grax-example test example_target"
        );
        // Even a status that claims success cannot hide an observed failure.
        assert_eq!(
            evaluate(Some(0), FAILING).unwrap_err(),
            "compile failure: grax-example test example_target"
        );
    }

    #[test]
    fn the_first_of_several_failures_is_named() {
        let stderr = format!(
            "{FAILING}\nerror: could not compile `grax-core` (test \"other\") due to 2 previous errors\n"
        );
        assert_eq!(
            evaluate(Some(101), &stderr).unwrap_err(),
            "compile failure: grax-example test example_target"
        );
    }

    #[test]
    fn a_non_test_failure_always_fails() {
        for line in [
            "error: could not compile `grax-example` (lib) due to 1 previous error",
            "error: could not compile `grax-example` (lib test) due to 1 previous error",
            "error: could not compile `graxbench` (bin \"grax-read\")",
            "error: could not compile `grax-core` (build script)",
            "error: could not compile `grax-core`",
        ] {
            assert_eq!(
                evaluate(Some(101), line).unwrap_err(),
                format!("not a test compile key: {line}")
            );
        }
    }

    #[test]
    fn the_exit_status_must_be_zero_or_agree_with_a_report() {
        assert_eq!(
            evaluate(None, "").unwrap_err(),
            "cargo check exited None, not 0 or 101"
        );
        assert_eq!(
            evaluate(Some(1), "").unwrap_err(),
            "cargo check exited Some(1), not 0 or 101"
        );
        assert_eq!(
            evaluate(Some(101), "").unwrap_err(),
            "cargo check exited Some(101) but no compile failure was reported"
        );
    }
}
