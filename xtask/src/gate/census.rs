//! The census: the unfiltered all-targets check, whose compile failures must equal the
//! census-blocked exclusion class.

use std::collections::BTreeSet;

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

/// Checks the census against the allowed set. Returns the observed keys.
pub fn evaluate(
    code: Option<i32>,
    stderr: &str,
    allowed: &BTreeSet<(String, String)>,
) -> Result<BTreeSet<(String, String)>, String> {
    // A signal or a startup failure says nothing about which targets compile.
    if code != Some(0) && code != Some(101) {
        return Err(format!("cargo check exited {code:?}, not 0 or 101"));
    }
    let mut observed = BTreeSet::new();
    for line in stderr.lines() {
        let line = line.trim_end();
        if line.starts_with(PREFIX) {
            let key = key(line).ok_or_else(|| format!("not a test compile key: {line}"))?;
            observed.insert(key);
        }
    }
    if let Some((package, name)) = observed.difference(allowed).next() {
        return Err(format!("unexpected compile failure: {package} test {name}"));
    }
    if let Some((package, name)) = allowed.difference(&observed).next() {
        return Err(format!(
            "stale exclusion: {package} test {name} now compiles"
        ));
    }
    let expected = if observed.is_empty() { 0 } else { 101 };
    if code != Some(expected) {
        return Err(format!(
            "cargo check exited {code:?} but {} compile keys were observed",
            observed.len()
        ));
    }
    Ok(observed)
}

#[cfg(test)]
mod tests {
    use super::*;

    const REAL: &str =
        "error: could not compile `grax-query` (test \"phase6b_slice3\") due to 1 previous error";

    fn set(keys: &[(&str, &str)]) -> BTreeSet<(String, String)> {
        keys.iter()
            .map(|(p, n)| ((*p).to_owned(), (*n).to_owned()))
            .collect()
    }

    fn allowed() -> BTreeSet<(String, String)> {
        set(&[("grax-query", "phase6b_slice3")])
    }

    #[test]
    fn the_recorded_census_matches_the_blocked_class() {
        let stderr = format!("   Compiling grax-query\nwarning: x\n{REAL}\nwarning: build failed, waiting for other jobs\n");
        assert_eq!(evaluate(Some(101), &stderr, &allowed()), Ok(allowed()));
        assert_eq!(allowed(), crate::gate::targets::census_blocked());
    }

    #[test]
    fn an_extra_key_is_unexpected() {
        let stderr = format!(
            "{REAL}\nerror: could not compile `grax-core` (test \"other\") due to 2 previous errors\n"
        );
        assert_eq!(
            evaluate(Some(101), &stderr, &allowed()).unwrap_err(),
            "unexpected compile failure: grax-core test other"
        );
    }

    #[test]
    fn a_missing_key_is_a_stale_exclusion() {
        let stale = "stale exclusion: grax-query test phase6b_slice3 now compiles";
        assert_eq!(evaluate(Some(0), "", &allowed()).unwrap_err(), stale);
        let other = "error: could not compile `grax-query` (test \"phase4\")\n";
        assert_eq!(
            evaluate(
                Some(101),
                other,
                &set(&[("grax-query", "phase4"), ("grax-query", "phase6b_slice3")])
            )
            .unwrap_err(),
            stale
        );
    }

    #[test]
    fn a_non_test_failure_is_never_allowed() {
        for line in [
            "error: could not compile `grax-query` (lib) due to 1 previous error",
            "error: could not compile `grax-query` (lib test) due to 1 previous error",
            "error: could not compile `graxbench` (bin \"grax-read\")",
            "error: could not compile `grax-core` (build script)",
            "error: could not compile `grax-core`",
        ] {
            assert_eq!(
                evaluate(Some(101), line, &allowed()).unwrap_err(),
                format!("not a test compile key: {line}")
            );
        }
    }

    #[test]
    fn the_exit_status_must_agree_with_the_keys() {
        assert!(evaluate(Some(0), REAL, &allowed()).is_err());
        assert_eq!(
            evaluate(None, "", &allowed()).unwrap_err(),
            "cargo check exited None, not 0 or 101"
        );
        assert_eq!(
            evaluate(Some(1), "", &allowed()).unwrap_err(),
            "cargo check exited Some(1), not 0 or 101"
        );
        assert!(evaluate(Some(1), REAL, &allowed()).is_err());
        assert!(evaluate(Some(101), "", &set(&[])).is_err());
        assert_eq!(evaluate(Some(0), "", &set(&[])), Ok(set(&[])));
    }
}
