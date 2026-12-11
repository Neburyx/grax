//! Baseline freshness: the evidence was measured at exactly the checked-out commit.
//!
//! The witnesses' agreed `commit_id` must equal `git rev-parse --verify HEAD` exactly. Ancestry is not
//! freshness: evidence from an ancestor or a descendant of `HEAD` is stale, and so is an abbreviated
//! id. The only subprocess is git, through the hermetic `coverage_diff::git_base` wrapper.

use std::fmt;
use std::path::Path;

use crate::coverage_diff::git_base::git_stdout;

/// Why the evidence is not fresh.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FreshnessError {
    HeadUnavailable(String),
    Stale { evidence: String, head: String },
}

impl fmt::Display for FreshnessError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            FreshnessError::HeadUnavailable(why) => write!(f, "cannot read HEAD: {why:?}"),
            FreshnessError::Stale { evidence, head } => write!(
                f,
                "stale evidence: measured at {evidence:?}, but HEAD is {head}"
            ),
        }
    }
}

/// The checked-out commit at `root`.
pub fn head(root: &Path) -> Result<String, FreshnessError> {
    git_stdout(root, &["rev-parse", "--verify", "HEAD"])
        .map(|text| text.trim().to_owned())
        .map_err(FreshnessError::HeadUnavailable)
}

/// Check that `commit_id` is exactly `HEAD` at `root`.
pub fn check(root: &Path, commit_id: &str) -> Result<(), FreshnessError> {
    let head = head(root)?;
    if commit_id != head {
        return Err(FreshnessError::Stale {
            evidence: commit_id.to_owned(),
            head,
        });
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::coverage_diff::test_repo::TempRepo;

    fn commit(repo: &TempRepo, name: &str) -> String {
        std::fs::write(repo.root.join(name), name).expect("write");
        repo.git(&["add", name]);
        repo.git(&["commit", "-q", "-m", name]);
        repo.git(&["rev-parse", "HEAD"]).trim().to_owned()
    }

    #[test]
    fn only_the_exact_head_is_fresh() {
        let repo = TempRepo::new("perf-gate-freshness");
        let first = commit(&repo, "a");
        let second = commit(&repo, "b");
        assert_eq!(check(&repo.root, &second), Ok(()));
        // An ancestor of HEAD is stale.
        assert_eq!(
            check(&repo.root, &first),
            Err(FreshnessError::Stale {
                evidence: first.clone(),
                head: second.clone(),
            })
        );
        // An abbreviation, a different case or surrounding whitespace is not HEAD.
        for variant in [
            second[..12].to_owned(),
            second.to_ascii_uppercase(),
            format!("{second}\n"),
        ] {
            assert!(
                matches!(
                    check(&repo.root, &variant),
                    Err(FreshnessError::Stale { .. })
                ),
                "{variant:?}"
            );
        }
        // A descendant of HEAD is stale too.
        repo.git(&["checkout", "-q", &first]);
        assert_eq!(
            check(&repo.root, &second),
            Err(FreshnessError::Stale {
                evidence: second.clone(),
                head: first.clone(),
            })
        );
        let text = check(&repo.root, &second).expect_err("stale").to_string();
        assert!(text.starts_with("stale evidence: "), "{text}");
    }

    #[test]
    fn a_repository_without_head_cannot_be_fresh() {
        let repo = TempRepo::new("perf-gate-freshness-empty");
        assert!(matches!(
            check(&repo.root, "abc"),
            Err(FreshnessError::HeadUnavailable(_))
        ));
    }
}
