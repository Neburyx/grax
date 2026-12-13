//! The inverse stages: every runtime exclusion must still exist, run and fail. A passing or
//! missing excluded test is a stale exclusion.

use super::runtime::{query_targets, RuntimeExclusion, NEXTEST, V8_COUNT};
use super::targets::Selection;

/// nextest's exit code when the run completed with failing tests.
const TESTS_FAILED: i32 = 100;

#[derive(Debug, PartialEq, Eq)]
pub struct Summary {
    pub run: usize,
    pub passed: usize,
    pub failed: usize,
}

/// Splits on `, ` outside parentheses, so `3 passed (1 slow, 2 flaky)` stays one field.
fn fields(text: &str) -> Vec<&str> {
    let mut fields = Vec::new();
    let (mut depth, mut start) = (0usize, 0);
    for (index, byte) in text.bytes().enumerate() {
        match byte {
            b'(' => depth += 1,
            b')' => depth = depth.saturating_sub(1),
            b',' if depth == 0 => {
                fields.push(&text[start..index]);
                start = index + 1;
            }
            _ => {}
        }
    }
    fields.push(&text[start..]);
    fields
}

fn count(text: &str) -> Result<(usize, &str), String> {
    let unreadable = || format!("unreadable summary field `{}`", text.trim());
    let (number, label) = text.trim().split_once(' ').ok_or_else(unreadable)?;
    let number = number.parse().map_err(|_| unreadable())?;
    // Only a slowness annotation, e.g. `3 passed (1 slow)`, leaves the outcome clean; a leaky,
    // flaky or unknown annotation does not.
    let label = match label.split_once(" (") {
        None => label,
        Some((label, annotation)) => {
            let inner = annotation.strip_suffix(')').ok_or_else(unreadable)?;
            let slow_only = inner.split(", ").all(|part| {
                part.strip_suffix(" slow")
                    .is_some_and(|n| n.parse::<usize>().is_ok())
            });
            if !slow_only {
                return Err(format!("unexpected annotation in `{}`", text.trim()));
            }
            label
        }
    };
    Ok((number, label))
}

/// Parses nextest's final `Summary [..] N tests run: P passed, F failed, S skipped` line. Any
/// field other than passed, failed and skipped (a timeout, an exec failure, a flaky or leaky
/// test) fails, so only clean outcomes count.
pub fn summary(output: &str) -> Result<Summary, String> {
    let line = output
        .lines()
        .map(str::trim_start)
        .rfind(|line| line.starts_with("Summary ["))
        .ok_or("no nextest summary line")?;
    let rest = line
        .split_once("] ")
        .map(|(_, rest)| rest)
        .ok_or_else(|| format!("unreadable summary `{line}`"))?;
    let (head, fields) = rest
        .split_once(": ")
        .ok_or_else(|| format!("unreadable summary `{line}`"))?;
    let (run, label) = count(head)?;
    if label != "test run" && label != "tests run" {
        return Err(format!("unreadable summary `{line}`"));
    }
    let mut summary = Summary {
        run,
        passed: 0,
        failed: 0,
    };
    for field in self::fields(fields) {
        match count(field)? {
            (n, "passed") => summary.passed = n,
            (n, "failed") => summary.failed = n,
            (_, "skipped") => {}
            _ => return Err(format!("unexpected outcome `{}` in `{line}`", field.trim())),
        }
    }
    Ok(summary)
}

/// Every one of `expected` selected tests ran and failed, and nothing else ran.
fn all_failed(code: Option<i32>, output: &str, expected: usize) -> Result<(), String> {
    let summary = summary(output)?;
    let wanted = Summary {
        run: expected,
        passed: 0,
        failed: expected,
    };
    if summary != wanted {
        return Err(format!(
            "stale exclusion: expected {expected} run and {expected} failed, got {} run, {} passed, {} failed",
            summary.run, summary.passed, summary.failed
        ));
    }
    if code != Some(TESTS_FAILED) {
        return Err(format!(
            "nextest exited {code:?}, not {TESTS_FAILED}, for a failing run"
        ));
    }
    Ok(())
}

/// The captured inverse runs pin their presentation: no color codes in the summary line, and
/// every failure's output shown so its cause can be read.
const CAPTURED: [&str; 4] = ["--color", "never", "--failure-output", "immediate"];

fn captured_base() -> Vec<String> {
    NEXTEST
        .iter()
        .chain(&CAPTURED)
        .map(|arg| (*arg).to_owned())
        .collect()
}

pub fn testkit_args(exclusion: &RuntimeExclusion) -> Vec<String> {
    let mut args = captured_base();
    args.extend(["-p", exclusion.package, "--test", exclusion.binary, "-E"].map(String::from));
    args.push(format!("test(={})", exclusion.test));
    args
}

/// The one excluded test ran, failed, and its output shows every recorded cause.
pub fn check_testkit(
    exclusion: &RuntimeExclusion,
    code: Option<i32>,
    output: &str,
) -> Result<(), String> {
    let name = format!("{} {}", exclusion.binary, exclusion.test);
    all_failed(code, output, 1).map_err(|error| format!("{name}: {error}"))?;
    for cause in exclusion.causes {
        if !output.contains(cause) {
            return Err(format!(
                "{name}: failed without its recorded cause `{cause}`"
            ));
        }
    }
    Ok(())
}

/// The number of tests the V8 filterset names.
pub fn v8_terms(v8: &str) -> usize {
    v8.matches("test(=").count()
}

/// Exactly the V8 complement over the query leg's targets.
pub fn v8_args(selection: &Selection, v8: &str) -> Vec<String> {
    let mut args = captured_base();
    query_targets(&mut args, selection);
    args.push("-E".to_owned());
    args.push(format!("not ({v8})"));
    args
}

pub fn check_v8(v8: &str, code: Option<i32>, output: &str) -> Result<(), String> {
    let terms = v8_terms(v8);
    if terms != V8_COUNT {
        return Err(format!(
            "the V8 filterset names {terms} tests, not the recorded {V8_COUNT}"
        ));
    }
    all_failed(code, output, V8_COUNT)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::gate::runtime::TESTKIT;

    fn out(summary: &str, body: &str) -> String {
        format!("    Starting 1 test\n{body}\n------------\n     Summary [   0.007s] {summary}\n")
    }

    #[test]
    fn the_summary_parser_reads_real_lines() {
        assert_eq!(
            summary(&out("1 test run: 0 passed, 1 failed, 11 skipped", "")),
            Ok(Summary {
                run: 1,
                passed: 0,
                failed: 1
            })
        );
        assert_eq!(
            summary(&out(
                "3480 tests run: 3476 passed (2 slow), 4 failed, 22 skipped",
                ""
            )),
            Ok(Summary {
                run: 3480,
                passed: 3476,
                failed: 4
            })
        );
        assert_eq!(
            summary(&out("118 tests run: 0 passed, 118 failed, 488 skipped", "")),
            Ok(Summary {
                run: 118,
                passed: 0,
                failed: 118
            })
        );
        assert_eq!(
            summary(&out("3 tests run: 3 passed (1 slow, 2 flaky)", "")).unwrap_err(),
            "unexpected annotation in `3 passed (1 slow, 2 flaky)`"
        );
        assert!(summary("no summary here").is_err());
        assert!(
            summary(&out("2 tests run: 0 passed, 1 failed, 1 timed out", ""))
                .unwrap_err()
                .starts_with("unexpected outcome `1 timed out`")
        );
    }

    fn entity() -> &'static RuntimeExclusion {
        &TESTKIT[0]
    }

    const ENTITY_FAIL: &str = "thread 'entity_semantics_match_vectors' panicked at crates/grax-testkit/tests/phase0c_prop.rs:1:1:\ntestkit/vectors/entity.json: No such file or directory";

    #[test]
    fn a_testkit_exclusion_failing_for_its_cause_passes() {
        let output = out("1 test run: 0 passed, 1 failed, 11 skipped", ENTITY_FAIL);
        assert_eq!(check_testkit(entity(), Some(100), &output), Ok(()));
        assert_eq!(
            testkit_args(entity()).join(" "),
            "nextest run --locked --profile default --no-fail-fast --no-tests=fail \
             --color never --failure-output immediate -p grax-testkit --test phase0c_prop -E test(=entity_semantics_match_vectors)"
        );
    }

    #[test]
    fn a_passing_missing_or_wrong_cause_testkit_exclusion_is_stale() {
        let passing = out("1 test run: 1 passed, 11 skipped", "");
        assert!(check_testkit(entity(), Some(0), &passing)
            .unwrap_err()
            .contains(
                "stale exclusion: expected 1 run and 1 failed, got 1 run, 1 passed, 0 failed"
            ));
        let missing = out("0 tests run: 0 passed, 12 skipped", "");
        assert!(check_testkit(entity(), Some(4), &missing)
            .unwrap_err()
            .contains("stale exclusion"));
        let wrong = out(
            "1 test run: 0 passed, 1 failed, 11 skipped",
            "panicked at crates/grax-testkit/tests/phase0c_gate.rs:52:5:\nassertion failed",
        );
        assert_eq!(
            check_testkit(entity(), Some(100), &wrong).unwrap_err(),
            "phase0c_prop entity_semantics_match_vectors: failed without its recorded cause `testkit/vectors/entity.json: No such file or directory`"
        );
        let output = out("1 test run: 0 passed, 1 failed, 11 skipped", ENTITY_FAIL);
        assert!(check_testkit(entity(), Some(1), &output)
            .unwrap_err()
            .contains("nextest exited Some(1)"));
    }

    fn v8() -> String {
        let terms: Vec<String> = (0..V8_COUNT).map(|i| format!("test(=t{i})")).collect();
        format!(
            "not (\n(binary_id(grax-query) & ({}))\n)",
            terms.join(" | ")
        )
    }

    #[test]
    fn the_v8_inverse_requires_every_recorded_test_to_fail() {
        let v8 = v8();
        let n = V8_COUNT;
        let all = out(
            &format!("{n} tests run: 0 passed, {n} failed, 488 skipped"),
            "",
        );
        assert_eq!(check_v8(&v8, Some(100), &all), Ok(()));
        let one_passes = out(
            &format!("{n} tests run: 1 passed, {} failed, 488 skipped", n - 1),
            "",
        );
        assert!(check_v8(&v8, Some(100), &one_passes)
            .unwrap_err()
            .starts_with("stale exclusion"));
        let leaky = out(
            &format!("{n} tests run: 0 passed, {n} failed (1 due to being leaky), 488 skipped"),
            "",
        );
        assert_eq!(
            check_v8(&v8, Some(100), &leaky).unwrap_err(),
            format!("unexpected annotation in `{n} failed (1 due to being leaky)`")
        );
        let one_missing = out(
            &format!(
                "{} tests run: 0 passed, {} failed, 488 skipped",
                n - 1,
                n - 1
            ),
            "",
        );
        assert!(check_v8(&v8, Some(100), &one_missing)
            .unwrap_err()
            .starts_with("stale exclusion"));
        let shrunk = v8
            .replacen(" | test(=t0)", "", 1)
            .replacen("test(=t0) | ", "", 1);
        assert_eq!(
            check_v8(&shrunk, Some(100), &all).unwrap_err(),
            format!(
                "the V8 filterset names {} tests, not the recorded {n}",
                n - 1
            )
        );
        let selection = Selection {
            query_tests: vec!["phase4_agg".to_owned()],
        };
        let args = v8_args(&selection, "not (x)");
        assert_eq!(
            args[7..].join(" "),
            "--color never --failure-output immediate -p grax-query --lib --test phase4_agg -E not (not (x))"
        );
        assert_eq!(args.last().unwrap(), "not (not (x))");
    }
}
