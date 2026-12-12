//! `cargo xtask gate [0c|6|all]`: the workspace acceptance gate.
//!
//! Every accepted form runs one recipe. The phase is only a label: [`stages`] takes no phase, so
//! no form can run a different check. Anything else is a usage error that runs nothing.

use std::ffi::OsString;
use std::io::Write;
use std::path::Path;
use std::process::Command;

use crate::coverage_qualifier::provenance::GIT_LOCATION_ENV;
use crate::feature_policy::workspace_root;
use crate::wire_contract::CORPUS_DIR;

pub const USAGE: &str = "usage: cargo xtask gate [0c|6|all]";

/// The accepted gate labels. Bare `gate` is `0c`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Phase {
    P0c,
    P6,
    All,
}

impl Phase {
    pub fn label(self) -> &'static str {
        match self {
            Phase::P0c => "0c",
            Phase::P6 => "6",
            Phase::All => "all",
        }
    }
}

/// The arguments after `gate`; `None` for every form outside the closed set.
pub fn parse(rest: &[OsString]) -> Option<Phase> {
    match rest {
        [] => Some(Phase::P0c),
        [phase] if phase == "0c" => Some(Phase::P0c),
        [phase] if phase == "6" => Some(Phase::P6),
        [phase] if phase == "all" => Some(Phase::All),
        _ => None,
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Action {
    /// `$CARGO <args>` at the workspace root, output inherited.
    Cargo(Vec<&'static str>),
    FeaturePolicy,
    WireContract,
    /// The committed wire corpus has no tracked, untracked or ignored change.
    WireCorpusClean,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Stage {
    pub name: &'static str,
    pub action: Action,
}

/// The recipe, in order.
pub fn stages() -> Vec<Stage> {
    vec![
        Stage {
            name: "fmt",
            action: Action::Cargo(vec!["fmt", "--all", "--check"]),
        },
        Stage {
            name: "build",
            action: Action::Cargo(vec!["build", "--locked", "--workspace"]),
        },
        Stage {
            name: "feature-policy",
            action: Action::FeaturePolicy,
        },
        Stage {
            name: "wire-contract",
            action: Action::WireContract,
        },
        Stage {
            name: "wire-corpus-clean",
            action: Action::WireCorpusClean,
        },
    ]
}

/// Performs one stage; `true` when it passed.
pub trait Runner {
    fn run(&mut self, stage: &Stage) -> bool;
}

/// Runs the stages in order and stops at the first failure, then reports every stage's status.
pub fn execute(
    label: &str,
    stages: &[Stage],
    runner: &mut impl Runner,
    out: &mut impl Write,
) -> bool {
    let mut statuses = vec!["not run"; stages.len()];
    let _ = writeln!(out, "gate {label}: {} stages", stages.len());
    let _ = out.flush();
    for (stage, status) in stages.iter().zip(statuses.iter_mut()) {
        let passed = runner.run(stage);
        *status = if passed { "pass" } else { "fail" };
        let _ = writeln!(out, "gate {label}: {}: {status}", stage.name);
        let _ = out.flush();
        if !passed {
            break;
        }
    }
    let _ = writeln!(out, "gate {label}: summary");
    for (stage, status) in stages.iter().zip(&statuses) {
        let _ = writeln!(out, "gate {label}:   {}: {status}", stage.name);
    }
    let passed = statuses.iter().all(|status| *status == "pass");
    let _ = writeln!(
        out,
        "gate {label}: {}",
        if passed { "PASS" } else { "FAIL" }
    );
    passed
}

/// The variables every child, including those of the in-process stages, must see.
pub const CHILD_ENV: [(&str, &str); 2] = [("INSTA_UPDATE", "no"), ("LC_ALL", "C")];

fn command(program: impl AsRef<std::ffi::OsStr>, root: &Path) -> Command {
    let mut command = Command::new(program);
    command.current_dir(root).envs(CHILD_ENV);
    command
}

fn cargo() -> Command {
    command(
        std::env::var_os("CARGO").unwrap_or_else(|| "cargo".into()),
        &workspace_root(),
    )
}

/// Runs `command` to completion with inherited output; a spawn failure is reported and fails.
fn succeeds(mut command: Command, shown: &str) -> bool {
    match command.status() {
        Ok(status) => status.success(),
        Err(error) => {
            eprintln!("gate: cannot run `{shown}`: {error}");
            false
        }
    }
}

/// `dir` (relative to `root`) equals `HEAD` and has no untracked or ignored file. Untracked files
/// are requested explicitly so a `status.showUntrackedFiles=no` configuration cannot hide them.
pub fn corpus_is_clean(root: &Path, dir: &str) -> Result<(), String> {
    // An inherited `GIT_DIR`, `GIT_WORK_TREE` or index override would point git at another
    // checkout, so both commands discover the repository from `root` alone.
    let git = || {
        let mut git = command("git", root);
        for name in GIT_LOCATION_ENV {
            git.env_remove(name);
        }
        git
    };
    let mut diff = git();
    diff.args(["diff", "--quiet", "HEAD", "--", dir]);
    match diff.status() {
        Ok(status) if status.success() => {}
        Ok(_) => return Err(format!("{dir} differs from HEAD")),
        Err(error) => return Err(format!("cannot run `git diff`: {error}")),
    }
    let mut status = git();
    status.args([
        "status",
        "--porcelain",
        "--untracked-files=all",
        "--ignored",
        "--",
        dir,
    ]);
    match status.output() {
        Ok(output) if output.status.success() && output.stdout.is_empty() => Ok(()),
        Ok(output) if output.status.success() => Err(format!(
            "{dir} has untracked or ignored files:\n{}",
            String::from_utf8_lossy(&output.stdout)
        )),
        Ok(output) => Err(format!(
            "`git status` failed: {}",
            String::from_utf8_lossy(&output.stderr)
        )),
        Err(error) => Err(format!("cannot run `git status`: {error}")),
    }
}

/// The real stage effects, at the workspace root.
pub struct SystemRunner;

impl Runner for SystemRunner {
    fn run(&mut self, stage: &Stage) -> bool {
        match &stage.action {
            Action::Cargo(args) => {
                let mut cargo = cargo();
                cargo.args(args);
                succeeds(cargo, &format!("cargo {}", args.join(" ")))
            }
            Action::FeaturePolicy => crate::feature_policy::run(),
            Action::WireContract => crate::wire_contract::run(),
            Action::WireCorpusClean => match corpus_is_clean(&workspace_root(), CORPUS_DIR) {
                Ok(()) => true,
                Err(error) => {
                    eprintln!("gate: {error}");
                    false
                }
            },
        }
    }
}

/// Runs the recipe for `phase`: exit 0 on pass, 1 on a failed stage. The binary parses the
/// arguments and sets [`CHILD_ENV`] in its own environment first.
pub fn run(phase: Phase) -> i32 {
    let passed = execute(
        phase.label(),
        &stages(),
        &mut SystemRunner,
        &mut std::io::stdout(),
    );
    if passed {
        0
    } else {
        1
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::coverage_diff::test_repo::TempRepo;

    fn args(list: &[&str]) -> Vec<OsString> {
        list.iter().map(OsString::from).collect()
    }

    #[test]
    fn parse_accepts_exactly_the_closed_set() {
        assert_eq!(parse(&args(&[])), Some(Phase::P0c));
        assert_eq!(parse(&args(&["0c"])), Some(Phase::P0c));
        assert_eq!(parse(&args(&["6"])), Some(Phase::P6));
        assert_eq!(parse(&args(&["all"])), Some(Phase::All));
        for rejected in [
            &["6x"][..],
            &["07"],
            &["5"],
            &["ALL"],
            &[""],
            &[" 6"],
            &["0c", "x"],
            &["all", "all"],
        ] {
            assert_eq!(parse(&args(rejected)), None, "{rejected:?}");
        }
    }

    /// Records the stages it was asked to run and fails the named one.
    struct Fake {
        fail: Option<&'static str>,
        ran: Vec<&'static str>,
    }

    impl Runner for Fake {
        fn run(&mut self, stage: &Stage) -> bool {
            self.ran.push(stage.name);
            self.fail != Some(stage.name)
        }
    }

    fn names() -> Vec<&'static str> {
        stages().iter().map(|stage| stage.name).collect()
    }

    #[test]
    fn every_stage_runs_in_order_when_all_pass() {
        let mut fake = Fake {
            fail: None,
            ran: Vec::new(),
        };
        let mut out = Vec::new();
        assert!(execute("6", &stages(), &mut fake, &mut out));
        assert_eq!(fake.ran, names());
        let out = String::from_utf8(out).unwrap();
        assert!(out.starts_with(&format!("gate 6: {} stages\n", names().len())));
        assert!(out.ends_with("gate 6: PASS\n"));
        for name in names() {
            assert!(out.contains(&format!("gate 6:   {name}: pass\n")), "{out}");
        }
    }

    #[test]
    fn a_failed_stage_stops_the_gate_and_the_rest_are_not_run() {
        let mut fake = Fake {
            fail: Some("feature-policy"),
            ran: Vec::new(),
        };
        let mut out = Vec::new();
        assert!(!execute("all", &stages(), &mut fake, &mut out));
        assert_eq!(fake.ran, ["fmt", "build", "feature-policy"]);
        let out = String::from_utf8(out).unwrap();
        assert!(out.contains("gate all: feature-policy: fail\n"));
        assert!(out.contains("gate all:   wire-contract: not run\n"));
        assert!(out.contains("gate all:   wire-corpus-clean: not run\n"));
        assert!(out.ends_with("gate all: FAIL\n"));
    }

    #[test]
    fn the_recipe_has_the_policy_stages_after_the_build() {
        assert_eq!(
            names(),
            [
                "fmt",
                "build",
                "feature-policy",
                "wire-contract",
                "wire-corpus-clean"
            ]
        );
        assert_eq!(
            stages()[1].action,
            Action::Cargo(vec!["build", "--locked", "--workspace"])
        );
    }

    #[test]
    fn the_corpus_check_sees_untracked_and_ignored_files_whatever_the_config() {
        let repo = TempRepo::new("gate-corpus");
        repo.git(&["config", "status.showUntrackedFiles", "no"]);
        repo.write("fixtures/a.json", "{}");
        repo.write(".gitignore", "*.tmp\n");
        repo.git(&["add", "."]);
        repo.git(&["commit", "-q", "-m", "base"]);
        let root = &repo.root;
        assert_eq!(corpus_is_clean(root, "fixtures"), Ok(()));

        repo.write("fixtures/new.json", "{}");
        let error = corpus_is_clean(root, "fixtures").unwrap_err();
        assert!(error.contains("fixtures/new.json"), "{error}");
        std::fs::remove_file(root.join("fixtures/new.json")).unwrap();

        repo.write("fixtures/scratch.tmp", "");
        let error = corpus_is_clean(root, "fixtures").unwrap_err();
        assert!(error.contains("fixtures/scratch.tmp"), "{error}");
        std::fs::remove_file(root.join("fixtures/scratch.tmp")).unwrap();

        repo.write("fixtures/a.json", "[]");
        assert_eq!(
            corpus_is_clean(root, "fixtures"),
            Err("fixtures differs from HEAD".to_owned())
        );
    }

    #[test]
    fn every_phase_gets_the_same_recipe() {
        // `stages` takes no phase, so this holds by construction; the reports differ only in
        // their label.
        let report = |phase: Phase| {
            let mut fake = Fake {
                fail: None,
                ran: Vec::new(),
            };
            let mut out = Vec::new();
            execute(phase.label(), &stages(), &mut fake, &mut out);
            String::from_utf8(out)
                .unwrap()
                .replace(&format!("gate {}:", phase.label()), "gate _:")
        };
        let first = report(Phase::P0c);
        for phase in [Phase::P6, Phase::All] {
            assert_eq!(report(phase), first);
        }
    }
}
