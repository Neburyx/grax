//! S9: an artifact describes this revision, this toolchain and this compiled selection, or it is
//! stale. The expectations are resolved before any artifact is read; failing to resolve them is
//! UNAVAILABLE, never a claim about the artifact.

use std::path::PathBuf;
use std::process::Command;

use super::artifact::Artifact;
use crate::coverage::profile::{selection_identity, Channel, Profile};
use crate::coverage::toolchain::{self, SystemProbe};

/// External facts provenance is checked against; injected in tests.
pub trait Resolver {
    /// The invoking `HEAD` commit, 40 lowercase hex characters.
    fn head(&mut self) -> Result<String, String>;
    /// The whole `rustc -vV` identity of the channel's toolchain.
    fn toolchain(&mut self, channel: Channel) -> Result<String, String>;
}

/// Variables that would point `git` at another repository than `-C <root>`; never inherited.
pub const GIT_LOCATION_ENV: [&str; 5] = [
    "GIT_DIR",
    "GIT_WORK_TREE",
    "GIT_INDEX_FILE",
    "GIT_OBJECT_DIRECTORY",
    "GIT_COMMON_DIR",
];

/// `git` at the repository root and the coverage toolchain preflight.
pub struct SystemResolver {
    pub root: PathBuf,
}

fn is_commit_id(text: &str) -> bool {
    text.len() == 40
        && text
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

impl Resolver for SystemResolver {
    fn head(&mut self) -> Result<String, String> {
        let mut command = Command::new("git");
        for name in GIT_LOCATION_ENV {
            command.env_remove(name);
        }
        let output = command
            .arg("-C")
            .arg(&self.root)
            .args(["rev-parse", "--verify", "--end-of-options", "HEAD^{commit}"])
            .output()
            .map_err(|error| format!("cannot run git: {error}"))?;
        if !output.status.success() {
            return Err(format!(
                "`git rev-parse HEAD` failed ({}): {}",
                output.status,
                String::from_utf8_lossy(&output.stderr).trim()
            ));
        }
        let text = String::from_utf8(output.stdout)
            .map_err(|_| "`git rev-parse HEAD` printed non-UTF-8".to_owned())?;
        let commit = text.trim();
        if is_commit_id(commit) {
            Ok(commit.to_owned())
        } else {
            Err(format!("`git rev-parse HEAD` printed `{commit}`"))
        }
    }

    fn toolchain(&mut self, channel: Channel) -> Result<String, String> {
        toolchain::resolve(&mut SystemProbe, channel)
            .map(|tools| tools.rustc_identity)
            .map_err(|error| error.to_string())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Expected {
    pub commit: String,
    pub toolchain: String,
    pub selection: String,
}

/// A prerequisite that could not be resolved: the ladder's UNAVAILABLE, distinct from a stale
/// artifact (`check`'s `Err`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Unavailable(pub String);

/// The prerequisites, resolved before any artifact lookup.
pub fn expected(resolver: &mut dyn Resolver, profile: &Profile) -> Result<Expected, Unavailable> {
    let commit = resolver
        .head()
        .map_err(|why| Unavailable(format!("HEAD: {why}")))?;
    if !is_commit_id(&commit) {
        return Err(Unavailable(format!("HEAD: `{commit}` is not a commit id")));
    }
    let toolchain = resolver
        .toolchain(profile.channel)
        .map_err(|why| Unavailable(format!("toolchain: {why}")))?;
    Ok(Expected {
        commit,
        toolchain,
        selection: selection_identity(profile),
    })
}

fn same<T: PartialEq + std::fmt::Debug>(
    field: &str,
    artifact: T,
    expected: T,
) -> Result<(), String> {
    if artifact == expected {
        Ok(())
    } else {
        Err(format!(
            "{field} {artifact:?} does not match the expected {expected:?}"
        ))
    }
}

/// `Err` names the first mismatch: the artifact is stale or its provenance is invalid.
pub fn check(artifact: &Artifact, profile: &Profile, expected: &Expected) -> Result<(), String> {
    same(
        "source_commit",
        artifact.source_commit.as_str(),
        expected.commit.as_str(),
    )?;
    same(
        "toolchain",
        artifact.toolchain.as_str(),
        expected.toolchain.as_str(),
    )?;
    same(
        "selection",
        artifact.selection.as_str(),
        expected.selection.as_str(),
    )?;
    same("profile", artifact.profile.as_str(), profile.id.name())?;
    same(
        "packages",
        artifact.packages.as_slice(),
        &owned(profile.packages)[..],
    )?;
    same("filter", artifact.filter.as_str(), profile.filter)?;
    same(
        "source_scope",
        artifact.source_scope.as_slice(),
        &owned(profile.scope_crates)[..],
    )?;
    same(
        "instrumentation",
        artifact.instrumentation.as_str(),
        profile.instrumentation.name(),
    )
}

fn owned(items: &[&str]) -> Vec<String> {
    items.iter().map(|item| (*item).to_owned()).collect()
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::coverage::profile::{A5, A6};
    use crate::coverage_qualifier::artifact::{
        ClaimedVerdict, Measurements, Receipt, Thresholds, SCHEMA_VERSION,
    };
    use std::fs;

    pub(crate) const COMMIT: &str = "0123456789abcdef0123456789abcdef01234567";

    pub(crate) fn identity(channel: Channel) -> String {
        match channel {
            Channel::Default => "rustc 1.90.0 (fixture)\nhost: host".to_owned(),
            Channel::Nightly => "rustc 1.102.0-nightly (fixture)\nhost: host".to_owned(),
        }
    }

    /// A provenance-consistent artifact for `profile` with the given measurements and receipts.
    pub(crate) fn artifact(
        profile: &Profile,
        measurements: Measurements,
        receipts: Vec<Receipt>,
    ) -> Artifact {
        Artifact {
            schema_version: SCHEMA_VERSION,
            profile: profile.id.name().to_owned(),
            packages: owned(profile.packages),
            filter: profile.filter.to_owned(),
            source_scope: owned(profile.scope_crates),
            selection: selection_identity(profile),
            toolchain: identity(profile.channel),
            instrumentation: profile.instrumentation.name().to_owned(),
            baseline: String::new(),
            thresholds: Thresholds::for_profile(profile),
            measurements,
            claimed_verdict: ClaimedVerdict::Fail,
            selected_tests: vec![format!("pkg::bin {}", profile.representative_test)],
            receipts,
            source_commit: COMMIT.to_owned(),
        }
    }

    struct Fake {
        head: Result<String, String>,
        toolchain: Result<(), String>,
    }

    impl Resolver for Fake {
        fn head(&mut self) -> Result<String, String> {
            self.head.clone()
        }
        fn toolchain(&mut self, channel: Channel) -> Result<String, String> {
            self.toolchain.clone().map(|()| identity(channel))
        }
    }

    fn good() -> Fake {
        Fake {
            head: Ok(COMMIT.to_owned()),
            toolchain: Ok(()),
        }
    }

    fn measurements() -> Measurements {
        Measurements {
            lines_covered: 1,
            lines_total: 1,
            branches_covered: 1,
            branches_total: 1,
        }
    }

    fn git(dir: &std::path::Path, args: &[&str]) {
        let mut command = Command::new("git");
        for name in GIT_LOCATION_ENV {
            command.env_remove(name);
        }
        let status = command
            .arg("-C")
            .arg(dir)
            .args([
                "-c",
                "user.name=fixture",
                "-c",
                "user.email=fixture@example.invalid",
                "-c",
                "commit.gpgsign=false",
                "-c",
                "init.defaultBranch=main",
            ])
            .args(args)
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .status()
            .expect("git runs");
        assert!(status.success(), "git {args:?}");
    }

    #[test]
    fn system_resolver_reads_head_of_a_temp_repo() {
        let root = std::env::temp_dir().join(format!("xtask-prov-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(&root).expect("dir");
        git(&root, &["init", "-q"]);
        let mut resolver = SystemResolver { root: root.clone() };
        assert!(resolver.head().is_err(), "an unborn HEAD fails closed");
        fs::write(root.join("file"), b"x").expect("write");
        git(&root, &["add", "file"]);
        git(&root, &["commit", "-q", "-m", "fixture"]);
        let head = resolver.head().expect("resolves");
        assert!(is_commit_id(&head), "{head}");
        let output = Command::new("git")
            .arg("-C")
            .arg(&root)
            .args(["log", "-1", "--format=%H"])
            .output()
            .expect("git log");
        assert_eq!(head, String::from_utf8_lossy(&output.stdout).trim());
        let missing = SystemResolver {
            root: root.join("absent"),
        }
        .head();
        assert!(missing.is_err());
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn expected_fails_closed_as_unavailable() {
        let mut no_head = good();
        no_head.head = Err("not a repository".to_owned());
        assert!(expected(&mut no_head, &A6)
            .expect_err("head")
            .0
            .starts_with("HEAD: "));
        let mut bad_head = good();
        bad_head.head = Ok("HEAD".to_owned());
        assert!(expected(&mut bad_head, &A6)
            .expect_err("id")
            .0
            .contains("not a commit id"));
        let mut no_tools = good();
        no_tools.toolchain = Err("llvm-tools missing".to_owned());
        assert!(expected(&mut no_tools, &A6)
            .expect_err("toolchain")
            .0
            .starts_with("toolchain: "));
        let resolved = expected(&mut good(), &A5).expect("resolves");
        assert_eq!(
            resolved,
            Expected {
                commit: COMMIT.to_owned(),
                toolchain: identity(Channel::Default),
                selection: selection_identity(&A5),
            }
        );
    }

    #[test]
    fn matching_artifact_passes_provenance() {
        for profile in [&A5, &A6] {
            let expected = expected(&mut good(), profile).expect("resolves");
            let artifact = artifact(profile, measurements(), Vec::new());
            assert_eq!(check(&artifact, profile, &expected), Ok(()));
        }
    }

    #[test]
    fn an_artifact_of_the_previous_a5_selection_is_stale() {
        let expected = expected(&mut good(), &A5).expect("resolves");
        let mut previous = artifact(&A5, measurements(), Vec::new());
        let (head, _) = previous
            .selection
            .split_once(" features=")
            .expect("the identity ends in its features");
        previous.selection = format!("{head} features=all");
        let error = check(&previous, &A5, &expected).expect_err("stale");
        assert!(error.starts_with("selection "), "{error}");
        let current = artifact(&A5, measurements(), Vec::new());
        assert_eq!(check(&current, &A5, &expected), Ok(()));
    }

    type Edit = Box<dyn Fn(&mut Artifact)>;

    #[test]
    fn each_mismatch_is_rejected() {
        let expected = expected(&mut good(), &A6).expect("resolves");
        let edits: Vec<(&str, Edit)> = vec![
            (
                "source_commit",
                Box::new(|a| a.source_commit = "f".repeat(40)),
            ),
            (
                "toolchain",
                Box::new(|a| a.toolchain = identity(Channel::Default)),
            ),
            (
                "selection",
                Box::new(|a| a.selection = selection_identity(&A5)),
            ),
            ("profile", Box::new(|a| a.profile = "a5".to_owned())),
            (
                "packages",
                Box::new(|a| a.packages.push("grax-core".to_owned())),
            ),
            (
                "filter",
                Box::new(|a| a.filter = "binary(phase5_prop)".to_owned()),
            ),
            ("source_scope", Box::new(|a| a.source_scope.clear())),
            (
                "instrumentation",
                Box::new(|a| a.instrumentation = "lines".to_owned()),
            ),
        ];
        for (field, edit) in edits {
            let mut stale = artifact(&A6, measurements(), Vec::new());
            edit(&mut stale);
            let error = check(&stale, &A6, &expected).expect_err(field);
            assert!(error.starts_with(&format!("{field} ")), "{field}: {error}");
        }
    }
}
