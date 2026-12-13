//! `coverage-diff --input <export> --base <rev> --min-lines <N>`: all three are required, each
//! exactly once, as separate tokens; anything else is a usage error.

use std::ffi::OsString;
use std::fmt;
use std::path::PathBuf;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DiffArgs {
    pub input: PathBuf,
    pub base: String,
    pub min_lines: u32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UsageError(pub String);

impl fmt::Display for UsageError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

const USAGE: &str = "usage: coverage-diff --input <export> --base <rev> --min-lines <0-100>";

fn usage(why: impl fmt::Display) -> UsageError {
    UsageError(format!("{why} ({USAGE})"))
}

pub fn parse(args: &[OsString]) -> Result<DiffArgs, UsageError> {
    let mut input = None;
    let mut base = None;
    let mut min_lines = None;
    let mut tokens = args.iter();
    while let Some(token) = tokens.next() {
        let token = utf8(token)?;
        let slot_taken = match token {
            "--input" => input
                .replace(PathBuf::from(value_of(token, tokens.next())?))
                .is_some(),
            "--base" => base
                .replace(value_of(token, tokens.next())?.to_owned())
                .is_some(),
            "--min-lines" => {
                let value = value_of(token, tokens.next())?;
                let percent = value
                    .bytes()
                    .all(|b| b.is_ascii_digit())
                    .then(|| value.parse::<u32>().ok())
                    .flatten()
                    .filter(|n| *n <= 100)
                    .ok_or_else(|| usage(format!("`--min-lines {value}` is not 0 to 100")))?;
                min_lines.replace(percent).is_some()
            }
            other => return Err(usage(format!("unexpected argument `{other}`"))),
        };
        if slot_taken {
            return Err(usage(format!("`{token}` given twice")));
        }
    }
    match (input, base, min_lines) {
        (Some(input), Some(base), Some(min_lines)) => Ok(DiffArgs {
            input,
            base,
            min_lines,
        }),
        _ => Err(usage(
            "`--input`, `--base` and `--min-lines` are all required",
        )),
    }
}

fn utf8(token: &OsString) -> Result<&str, UsageError> {
    token
        .to_str()
        .ok_or_else(|| usage(format!("argument {token:?} is not UTF-8")))
}

/// A flag-shaped or empty token in value position is a missing value, never a literal.
fn value_of<'a>(flag: &str, next: Option<&'a OsString>) -> Result<&'a str, UsageError> {
    match next.map(utf8).transpose()? {
        Some(value) if !value.starts_with('-') && !value.is_empty() => Ok(value),
        _ => Err(usage(format!("`{flag}` needs a value"))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn run(args: &[&str]) -> Result<DiffArgs, UsageError> {
        parse(&args.iter().map(OsString::from).collect::<Vec<_>>())
    }

    #[test]
    fn accepts_the_three_arguments_in_any_order() {
        let expected = Ok(DiffArgs {
            input: PathBuf::from("target/llvm-cov/phase5.json"),
            base: "05e398e".to_owned(),
            min_lines: 80,
        });
        assert_eq!(
            run(&[
                "--input",
                "target/llvm-cov/phase5.json",
                "--base",
                "05e398e",
                "--min-lines",
                "80"
            ]),
            expected
        );
        assert_eq!(
            run(&[
                "--min-lines",
                "80",
                "--base",
                "05e398e",
                "--input",
                "target/llvm-cov/phase5.json"
            ]),
            expected
        );
        for edge in ["0", "100", "080"] {
            assert!(
                run(&["--input", "x", "--base", "b", "--min-lines", edge]).is_ok(),
                "{edge}"
            );
        }
    }

    #[test]
    fn argument_matrix_is_strict() {
        let full = ["--input", "x.json", "--base", "main", "--min-lines", "80"];
        for (args, why) in [
            (&[][..], "all required"),
            (&full[..4], "all required"),
            (&full[2..], "all required"),
            (&["--input", "x.json", "--min-lines", "80"], "all required"),
            (&["--input"], "needs a value"),
            (
                &["--input", "--base", "main", "--min-lines", "80"],
                "needs a value",
            ),
            (
                &["--input", "", "--base", "main", "--min-lines", "80"],
                "needs a value",
            ),
            (
                &["--input", "x", "--base", "-HEAD", "--min-lines", "80"],
                "needs a value",
            ),
            (
                &["--input", "x", "--base", "main", "--min-lines", "101"],
                "not 0 to 100",
            ),
            (
                &["--input", "x", "--base", "main", "--min-lines", "+80"],
                "not 0 to 100",
            ),
            (
                &["--input", "x", "--base", "main", "--min-lines", "8.5"],
                "not 0 to 100",
            ),
            (
                &[
                    "--input",
                    "x",
                    "--base",
                    "main",
                    "--min-lines",
                    "99999999999",
                ],
                "not 0 to 100",
            ),
            (
                &["--input", "x", "--base", "main", "--min-lines", "-1"],
                "needs a value",
            ),
            (
                &["--input=x", "--base", "main", "--min-lines", "80"],
                "unexpected argument",
            ),
            (
                &[
                    "--input",
                    "x",
                    "--input",
                    "y",
                    "--base",
                    "b",
                    "--min-lines",
                    "80",
                ],
                "given twice",
            ),
            (
                &[
                    "--input",
                    "x",
                    "--base",
                    "b",
                    "--base",
                    "c",
                    "--min-lines",
                    "80",
                ],
                "given twice",
            ),
            (
                &[
                    "--input",
                    "x",
                    "--base",
                    "b",
                    "--min-lines",
                    "8",
                    "--min-lines",
                    "9",
                ],
                "given twice",
            ),
            (
                &[
                    "--input",
                    "x",
                    "--base",
                    "b",
                    "--min-lines",
                    "80",
                    "--profile",
                ],
                "unexpected",
            ),
            (
                &["--input", "x", "--base", "b", "--min-lines", "80", "extra"],
                "unexpected",
            ),
        ] {
            let error = run(args).expect_err(why);
            assert!(
                error.0.contains(why) && error.0.contains("usage:"),
                "{args:?}: {error}"
            );
        }
    }

    #[cfg(unix)]
    #[test]
    fn non_utf8_is_rejected() {
        use std::os::unix::ffi::OsStringExt;
        let bad = OsString::from_vec(vec![0x66, 0xff]);
        let error = parse(&[OsString::from("--input"), bad]).expect_err("non-utf-8");
        assert!(error.0.contains("not UTF-8"), "{error}");
    }
}
