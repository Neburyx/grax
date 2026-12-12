//! The coverage stage: `coverage-produce` in process on the invoking revision, then its class
//! lines. A6 must be `pass`; A5 `pass` or `recorded miss`. The strict `coverage --profile` exits
//! stay supplements of the hand-built gate.

/// The value of the one `coverage-produce <profile>: class <value>` line; missing or repeated
/// fails.
fn class<'a>(out: &'a [String], profile: &str) -> Result<&'a str, String> {
    let prefix = format!("coverage-produce {profile}: class ");
    let mut classes = out.iter().filter_map(|line| line.strip_prefix(&prefix));
    match (classes.next(), classes.next()) {
        (Some(class), None) => Ok(class),
        (None, _) => Err(format!("no {profile} class line")),
        (Some(_), Some(_)) => Err(format!("more than one {profile} class line")),
    }
}

/// Checks the producer's exit, output and error lines.
pub fn check(code: i32, out: &[String], err: &[String]) -> Result<(), String> {
    if let Some(line) = err.iter().find(|line| line.starts_with("coverage-produce")) {
        return Err(format!("the producer reported: {line}"));
    }
    if code != 0 {
        return Err(format!("coverage-produce exited {code}"));
    }
    if let Some(line) = out
        .iter()
        .find(|line| line.starts_with("coverage-produce ") && line.contains(": defect "))
    {
        return Err(format!("the producer reported: {line}"));
    }
    match class(out, "a6")? {
        "pass" => {}
        other => return Err(format!("a6 is `{other}`, not `pass`")),
    }
    match class(out, "a5")? {
        "pass" | "recorded miss" => Ok(()),
        other => Err(format!("a5 is `{other}`, not `pass` or `recorded miss`")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn lines(list: &[&str]) -> Vec<String> {
        list.iter().map(|line| (*line).to_owned()).collect()
    }

    const MISS: &str = "coverage-produce a5: miss lines 50/100 are below the 80% floor";

    #[test]
    fn a_recorded_a5_miss_with_a6_passing_passes() {
        let out = lines(&[
            "report text",
            "coverage-produce a5: class recorded miss",
            MISS,
            "coverage-produce a6: class pass",
        ]);
        assert_eq!(check(0, &out, &[]), Ok(()));
        let both = lines(&[
            "coverage-produce a5: class pass",
            "coverage-produce a6: class pass",
        ]);
        assert_eq!(check(0, &both, &[]), Ok(()));
    }

    #[test]
    fn red_a_missing_line_a_refusal_or_an_a6_miss_fails() {
        let red = lines(&[
            "coverage-produce a5: class red",
            "coverage-produce a6: class pass",
        ]);
        assert_eq!(
            check(1, &red, &[]).unwrap_err(),
            "coverage-produce exited 1"
        );
        assert_eq!(
            check(0, &red, &[]).unwrap_err(),
            "a5 is `red`, not `pass` or `recorded miss`"
        );
        let a6_miss = lines(&[
            "coverage-produce a5: class pass",
            "coverage-produce a6: class recorded miss",
        ]);
        assert_eq!(
            check(0, &a6_miss, &[]).unwrap_err(),
            "a6 is `recorded miss`, not `pass`"
        );
        let missing = lines(&["coverage-produce a6: class pass"]);
        assert_eq!(check(0, &missing, &[]).unwrap_err(), "no a5 class line");
        let twice = lines(&[
            "coverage-produce a5: class pass",
            "coverage-produce a6: class pass",
            "coverage-produce a6: class pass",
        ]);
        assert_eq!(
            check(0, &twice, &[]).unwrap_err(),
            "more than one a6 class line"
        );
        let refused = lines(&["coverage-produce: refused: the tree is dirty at the start: ?? x"]);
        assert_eq!(
            check(1, &[], &refused).unwrap_err(),
            "the producer reported: coverage-produce: refused: the tree is dirty at the start: ?? x"
        );
        let passing = lines(&[
            "coverage-produce a5: class recorded miss",
            "coverage-produce a6: class pass",
        ]);
        let leg = lines(&["coverage-produce a6: leg failed: nextest list failed"]);
        assert_eq!(
            check(0, &passing, &leg).unwrap_err(),
            "the producer reported: coverage-produce a6: leg failed: nextest list failed"
        );
        // Receipt output also reaches stderr; only the producer's own lines veto.
        let receipt = lines(&["   Compiling grax-core", "error: test failed"]);
        assert_eq!(check(0, &passing, &receipt), Ok(()));
        let defect = lines(&[
            "coverage-produce a5: class pass",
            "coverage-produce a5: defect the ladder says pass but the checks found []",
            "coverage-produce a6: class pass",
        ]);
        assert!(check(0, &defect, &[])
            .unwrap_err()
            .starts_with("the producer reported: coverage-produce a5: defect"));
    }
}
