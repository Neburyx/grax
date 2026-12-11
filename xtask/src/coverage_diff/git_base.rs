//! Hermetic git at the workspace root, and commit resolution that fails closed.

use std::path::Path;
use std::process::Command;

use crate::coverage_qualifier::provenance::GIT_LOCATION_ENV;

/// Environment that would change what git reads or how pathspecs match.
const GIT_BEHAVIOUR_ENV: [&str; 6] = [
    "GIT_CONFIG_PARAMETERS",
    "GIT_CONFIG_COUNT",
    "GIT_LITERAL_PATHSPECS",
    "GIT_GLOB_PATHSPECS",
    "GIT_NOGLOB_PATHSPECS",
    "GIT_ICASE_PATHSPECS",
];

/// `git --no-optional-locks -C <root>` that never inherits a repository location, command-line
/// configuration or pathspec mode from the environment, and never quotes paths.
pub fn git(root: &Path) -> Command {
    let mut command = Command::new("git");
    for name in GIT_LOCATION_ENV.iter().chain(&GIT_BEHAVIOUR_ENV) {
        command.env_remove(name);
    }
    command
        .arg("--no-optional-locks")
        .arg("-C")
        .arg(root)
        .args(["-c", "core.quotePath=false"]);
    command
}

/// Run git and return stdout; a spawn failure, non-zero exit or non-UTF-8 output is an error.
pub fn git_stdout(root: &Path, args: &[&str]) -> Result<String, String> {
    let output = git(root)
        .args(args)
        .output()
        .map_err(|error| format!("cannot run git: {error}"))?;
    if !output.status.success() {
        return Err(format!(
            "`git {}` failed ({}): {}",
            args.join(" "),
            output.status,
            String::from_utf8_lossy(&output.stderr).trim()
        ));
    }
    String::from_utf8(output.stdout)
        .map_err(|_| format!("`git {}` printed non-UTF-8", args.join(" ")))
}

fn is_commit_id(text: &str) -> bool {
    text.len() == 40
        && text
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

/// `rev` as a full commit id, through `rev-parse --verify --end-of-options <rev>^{commit}`.
pub fn resolve_commit(root: &Path, rev: &str) -> Result<String, String> {
    if rev.is_empty() {
        return Err("the base revision is empty".to_owned());
    }
    let spec = format!("{rev}^{{commit}}");
    let text = git_stdout(root, &["rev-parse", "--verify", "--end-of-options", &spec])
        .map_err(|why| format!("cannot resolve `{rev}` to a commit: {why}"))?;
    let commit = text.trim();
    if is_commit_id(commit) {
        Ok(commit.to_owned())
    } else {
        Err(format!("`{rev}` resolved to `{commit}`, not a commit id"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::coverage_diff::test_repo::TempRepo;

    #[test]
    fn base_resolution_fails_closed() {
        let repo = TempRepo::new("base");
        assert!(resolve_commit(repo.path(), "HEAD").is_err(), "unborn HEAD");
        repo.write("a.txt", "a\n");
        let first = repo.commit("first");
        assert_eq!(resolve_commit(repo.path(), "HEAD"), Ok(first.clone()));
        assert_eq!(resolve_commit(repo.path(), &first[..7]), Ok(first.clone()));
        let blob = repo.git(&["rev-parse", "HEAD:a.txt"]).trim().to_owned();
        for bad in ["", "no-such-rev", "--all", blob.as_str()] {
            assert!(resolve_commit(repo.path(), bad).is_err(), "{bad:?}");
        }
    }
}
