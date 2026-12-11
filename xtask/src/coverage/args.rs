//! `coverage --profile <a5|a6> [--json-out <path>]`. The only required argument selects a locked
//! profile; there is deliberately no way to set a threshold, filter or package from the shell.

use std::ffi::OsString;
use std::fmt;
use std::path::PathBuf;

use super::profile::ProfileId;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CoverageArgs {
    pub profile: ProfileId,
    pub json_out: Option<PathBuf>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UsageError(pub String);

impl fmt::Display for UsageError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Flags that look like acceptance parameters. They are rejected with a message saying why, never
/// ignored.
pub const THRESHOLD_LIKE_FLAGS: [&str; 9] = [
    "--min-lines",
    "--min-branches",
    "--filter",
    "--package",
    "-p",
    "--fail-under-lines",
    "--fail-under-branches",
    "--max-uncovered-lines",
    "--max-uncovered-branches",
];

pub fn parse(args: &[OsString]) -> Result<CoverageArgs, UsageError> {
    let mut profile = None;
    let mut json_out = None;
    let mut tokens = args.iter();
    while let Some(token) = tokens.next() {
        let token = utf8(token)?;
        match token {
            "--profile" => {
                let value = value_of(token, tokens.next())?;
                let id = ProfileId::parse(value).ok_or_else(|| {
                    UsageError(format!("unknown coverage profile `{value}` (a5 or a6)"))
                })?;
                if profile.replace(id).is_some() {
                    return Err(UsageError("`--profile` given twice".to_owned()));
                }
            }
            "--json-out" => {
                let value = value_of(token, tokens.next())?;
                if json_out.replace(PathBuf::from(value)).is_some() {
                    return Err(UsageError("`--json-out` given twice".to_owned()));
                }
            }
            flag if THRESHOLD_LIKE_FLAGS
                .contains(&flag.split_once('=').map_or(flag, |(name, _)| name)) =>
            {
                return Err(UsageError(format!(
                    "`{flag}` is not accepted: thresholds, filters and packages are compiled constants"
                )));
            }
            other => return Err(UsageError(format!("unexpected argument `{other}`"))),
        }
    }
    let profile =
        profile.ok_or_else(|| UsageError("`--profile <a5|a6>` is required".to_owned()))?;
    Ok(CoverageArgs { profile, json_out })
}

fn utf8(token: &OsString) -> Result<&str, UsageError> {
    token
        .to_str()
        .ok_or_else(|| UsageError(format!("argument {token:?} is not UTF-8")))
}

/// A flag-shaped token in value position is a missing value, never a literal: otherwise
/// `--json-out --min-lines` would smuggle the forbidden flag in as an output path.
fn value_of<'a>(flag: &str, next: Option<&'a OsString>) -> Result<&'a str, UsageError> {
    match next.map(utf8).transpose()? {
        Some(value) if !value.starts_with('-') && !value.is_empty() => Ok(value),
        _ => Err(UsageError(format!("`{flag}` needs a value"))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn run(args: &[&str]) -> Result<CoverageArgs, UsageError> {
        parse(&args.iter().map(OsString::from).collect::<Vec<_>>())
    }

    #[test]
    fn accepts_profile_and_optional_json_out() {
        assert_eq!(
            run(&["--profile", "a6"]),
            Ok(CoverageArgs {
                profile: ProfileId::A6,
                json_out: None
            })
        );
        assert_eq!(
            run(&["--json-out", "out/a5.json", "--profile", "a5"]),
            Ok(CoverageArgs {
                profile: ProfileId::A5,
                json_out: Some(PathBuf::from("out/a5.json"))
            })
        );
    }

    #[test]
    fn threshold_flags_are_rejected() {
        for flag in THRESHOLD_LIKE_FLAGS {
            let error = run(&["--profile", "a5", flag, "50"]).expect_err(flag);
            assert!(error.0.contains("compiled constants"), "{flag}: {error}");
            let joined = format!("{flag}=50");
            let error = run(&["--profile", "a5", &joined]).expect_err("joined form");
            assert!(error.0.contains("compiled constants"), "{joined}: {error}");
        }
    }

    #[test]
    fn unknown_profile_and_missing_values_are_rejected() {
        assert!(run(&["--profile", "a7"])
            .expect_err("a7")
            .0
            .contains("unknown coverage profile"));
        assert!(run(&["--profile"])
            .expect_err("missing")
            .0
            .contains("needs a value"));
        assert!(run(&["--profile", "a5", "--json-out"]).is_err());
        assert!(run(&[]).expect_err("none").0.contains("is required"));
        assert!(run(&["--json-out", "x.json"])
            .expect_err("no profile")
            .0
            .contains("is required"));
    }

    #[test]
    fn flag_shaped_value_is_a_missing_value() {
        for args in [
            &["--profile", "a5", "--json-out", "--min-lines"][..],
            &["--json-out", "--profile", "a5"],
            &["--profile", "--json-out", "x"],
            &["--profile", "a5", "--json-out", ""],
        ] {
            assert!(
                run(args)
                    .expect_err("flag value")
                    .0
                    .contains("needs a value"),
                "{args:?}"
            );
        }
    }

    #[test]
    fn duplicates_and_extra_tokens_are_rejected() {
        assert!(run(&["--profile", "a5", "--profile", "a6"])
            .expect_err("dup")
            .0
            .contains("twice"));
        assert!(run(&["--profile", "a5", "--json-out", "a", "--json-out", "b"]).is_err());
        for joined in ["--profile=a5", "--json-out=x.json"] {
            assert!(run(&["--profile", "a6", joined])
                .expect_err(joined)
                .0
                .contains("unexpected"));
        }
        assert!(run(&["--profile", "a5", "extra"])
            .expect_err("extra")
            .0
            .contains("unexpected"));
        #[cfg(unix)]
        {
            use std::os::unix::ffi::OsStringExt;
            let bad = OsString::from_vec(vec![0xff]);
            assert!(parse(&[OsString::from("--profile"), bad]).is_err());
        }
    }
}
