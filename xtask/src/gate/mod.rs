//! `cargo xtask gate [0c|6|all]`: the workspace acceptance gate.
//!
//! Every accepted form runs one recipe. The phase is only a label: [`stages`] takes no phase, so
//! no form can run a different check. Anything else is a usage error that runs nothing.

pub mod branch_diff;
pub mod census;
pub mod counts;
pub mod coverage;
pub mod doctest;
pub mod ignores;
pub mod python;
pub mod runtime;
pub mod targets;

use std::ffi::OsString;
use std::io::Write;
use std::path::Path;
use std::process::Command;

use crate::coverage_qualifier::a5_policy::A5_EXPORT;
use crate::coverage_qualifier::provenance::GIT_LOCATION_ENV;
use crate::feature_policy::workspace_root;
use crate::wire_contract::CORPUS_DIR;
use runtime::RuntimeLeg;
use targets::{Leg, Selection};

pub const USAGE: &str = "usage: cargo xtask gate [0c|6|all]";
pub const CI_USAGE: &str = "usage: cargo xtask ci";

/// The accepted gate labels. Bare `gate` is `0c`; `Ci` is `cargo xtask ci`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Phase {
    P0c,
    P6,
    All,
    Ci,
}

impl Phase {
    pub fn label(self) -> &'static str {
        match self {
            Phase::P0c => "0c",
            Phase::P6 => "6",
            Phase::All => "all",
            Phase::Ci => "ci",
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
    /// The unfiltered all-targets check; every target must compile.
    Census,
    /// `$CARGO <args>` at the workspace root, output inherited.
    Cargo(Vec<&'static str>),
    /// The exclusions match `cargo metadata`, every selection is nonempty, and no target of a gated
    /// package is left out of a clippy or runtime leg.
    Targets,
    /// One warnings-denied Clippy leg over the validated selection.
    Clippy(Leg),
    /// One nextest leg.
    Runtime(RuntimeLeg),
    /// The product packages resolve no `edge-id-skip`, then its own test runs.
    EdgeIdSkip,
    /// `cargo test --doc`, one library package per invocation.
    Doctests,
    /// The Python tests, one `python3` per file.
    PythonTests,
    /// `coverage-produce` in process; both A6 and A5 must be `pass`.
    Coverage,
    /// No count of this run is below the committed record.
    TestCounts,
    FeaturePolicy,
    /// Every part of the shipped programs has its licence and notices.
    Notices,
    WireContract,
    /// The release server holds none of the listed seam texts.
    ProductionBinary,
    /// The committed wire corpus has no tracked, untracked or ignored change.
    WireCorpusClean,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Stage {
    pub name: &'static str,
    pub action: Action,
}

/// The recipe, in order; `ci` (`release`) adds a locked release build as its own last stage.
pub fn stages(release: bool) -> Vec<Stage> {
    let clippy = |name, leg| Stage {
        name,
        action: Action::Clippy(leg),
    };
    let mut stages = vec![
        Stage {
            name: "census",
            action: Action::Census,
        },
        Stage {
            name: "fmt",
            action: Action::Cargo(vec!["fmt", "--all", "--check"]),
        },
        Stage {
            name: "notices",
            action: Action::Notices,
        },
        Stage {
            name: "build",
            action: Action::Cargo(vec!["build", "--locked", "--workspace"]),
        },
        Stage {
            name: "build-examples",
            action: Action::Cargo(vec!["build", "--locked", "-p", "graxbench", "--examples"]),
        },
        Stage {
            name: "targets",
            action: Action::Targets,
        },
        clippy("clippy-workspace", Leg::Workspace),
        clippy("clippy-query", Leg::Query),
        clippy("clippy-query-unit", Leg::QueryUnit),
        clippy("clippy-bench", Leg::Bench),
        clippy("clippy-bench-unit", Leg::BenchUnit),
        clippy("clippy-control-test", Leg::ControlTest),
        clippy("clippy-edge-id-skip", Leg::EdgeIdSkip),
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
        Stage {
            name: "production-binary",
            action: Action::ProductionBinary,
        },
        // The compile-fail test builds its own dependency graph, including the storage engine,
        // under its own flags. Run on a cold build folder inside the workspace leg, that build
        // outlasts the nextest slow-test limit. Building it here, outside any limit, leaves the
        // leg a warm cache to reuse; the limit and the test are unchanged.
        Stage {
            name: "trybuild-warm",
            action: Action::Cargo(vec![
                "test",
                "--locked",
                "-p",
                "grax-testkit",
                "--test",
                "trybuild",
            ]),
        },
        Stage {
            name: "runtime-workspace",
            action: Action::Runtime(RuntimeLeg::Workspace),
        },
        Stage {
            name: "runtime-bench",
            action: Action::Runtime(RuntimeLeg::Bench),
        },
        Stage {
            name: "runtime-query",
            action: Action::Runtime(RuntimeLeg::Query),
        },
        Stage {
            name: "runtime-control-test",
            action: Action::Runtime(RuntimeLeg::ControlTest),
        },
        // A release build is held to a smaller stack than a debug build, so these run in both.
        Stage {
            name: "release-statement-height",
            action: Action::Cargo(vec![
                "nextest",
                "run",
                "--locked",
                "--release",
                "-p",
                "grax-query",
                "--test",
                "statement_height",
            ]),
        },
        Stage {
            name: "runtime-edge-id-skip",
            action: Action::EdgeIdSkip,
        },
        Stage {
            name: "doctests",
            action: Action::Doctests,
        },
        Stage {
            name: "python-tests",
            action: Action::PythonTests,
        },
        Stage {
            name: "coverage",
            action: Action::Coverage,
        },
        // Last, so that a log holds every count and every other result when this one fails.
        Stage {
            name: counts::STAGE,
            action: Action::TestCounts,
        },
    ];
    if release {
        stages.push(Stage {
            name: "release",
            action: Action::Cargo(vec!["build", "--locked", "--workspace", "--release"]),
        });
    }
    stages
}

/// Performs one stage; `true` when it passed.
pub trait Runner {
    fn run(&mut self, stage: &Stage) -> bool;

    /// What a passed stage did not check, repeated next to the verdict.
    fn notes(&self) -> &[String] {
        &[]
    }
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
    for note in runner.notes() {
        let _ = writeln!(out, "gate {label}: {note}");
    }
    let _ = writeln!(
        out,
        "gate {label}: {}",
        if passed { "PASS" } else { "FAIL" }
    );
    passed
}

/// The variables every child, including those of the in-process stages, must see.
/// insta honors either force variable over `INSTA_UPDATE=no`, so both are pinned off.
pub const CHILD_ENV: [(&str, &str); 4] = [
    ("INSTA_UPDATE", "no"),
    ("INSTA_FORCE_UPDATE", "0"),
    ("INSTA_FORCE_UPDATE_SNAPSHOTS", "0"),
    ("LC_ALL", "C"),
];

/// Of the variables named, those that carry a test-runner, build-profile or compiler-flag setting
/// from outside the gate, such as `NEXTEST_RETRIES`, which passes a test that failed first. The
/// binary removes them from its own environment, which every child inherits; the coverage stage
/// sets its own `RUSTFLAGS`. Kept: the test thread count and the debug-info level, which the build
/// machines set and which change no result. Only variables are covered, not what a personal
/// `~/.cargo` configuration file sets.
pub fn outside_settings(names: impl IntoIterator<Item = OsString>) -> Vec<OsString> {
    names
        .into_iter()
        .filter(|name| {
            let name = name.to_string_lossy();
            let runner = name.starts_with("NEXTEST_") && name != "NEXTEST_TEST_THREADS";
            let profile = name.starts_with("CARGO_PROFILE_") && !name.ends_with("_DEBUG");
            let flags = matches!(
                &*name,
                "RUSTFLAGS" | "CARGO_ENCODED_RUSTFLAGS" | "CARGO_BUILD_RUSTFLAGS"
            ) || (name.starts_with("CARGO_TARGET_") && name.ends_with("_RUSTFLAGS"));
            runner || profile || flags
        })
        .collect()
}

fn command(program: impl AsRef<std::ffi::OsStr>, root: &Path) -> Command {
    let mut command = Command::new(program);
    command.current_dir(root).envs(CHILD_ENV);
    command
}

pub(crate) fn cargo() -> Command {
    let mut cargo = command(
        std::env::var_os("CARGO").unwrap_or_else(|| "cargo".into()),
        &workspace_root(),
    );
    // `TRYBUILD=overwrite` would bless drifted UI fixtures into the tree instead of failing.
    cargo.env_remove("TRYBUILD");
    cargo
}

fn runtime_leg(leg: RuntimeLeg, stage: &str, counted: &mut counts::Counts) -> bool {
    let prepared = selection().and_then(|selection| {
        if leg == RuntimeLeg::ControlTest {
            control_test_selection(&selection)?;
        }
        ignored_preflight(leg, &selection)?;
        Ok(runtime::nextest_args(leg, &selection))
    });
    match prepared {
        Ok(args) => {
            let mut cargo = cargo();
            cargo.args(&args);
            succeeds(cargo, &format!("cargo {}", args.join(" ")))
                && reported(count_tests(&args, stage, counted))
        }
        Err(error) => reported(Err(error)),
    }
}

/// Counts, per package, the tests that the `nextest run` of `args` selects.
fn count_tests(args: &[String], stage: &str, counted: &mut counts::Counts) -> Result<(), String> {
    let listing = listing(&runtime::listing_of(args))?;
    for (package, tests) in counts::listed(&listing) {
        counts::add(counted, stage, &package, tests);
    }
    Ok(())
}

/// What the gate's output calls a runtime leg.
fn leg_name(leg: RuntimeLeg) -> String {
    match leg {
        RuntimeLeg::ControlTest => "control-test".to_owned(),
        other => format!("{other:?}").to_lowercase(),
    }
}

/// The leg's preflight: the ignored tests nextest lists with the leg's own selection equal the
/// recorded set, and (once, with the workspace leg) the workspace-wide skip-marker scan passes.
fn ignored_preflight(leg: RuntimeLeg, selection: &Selection) -> Result<(), String> {
    let listing = listing(&ignores::ignored_list_args(leg, selection))?;
    let name = leg_name(leg);
    let expected = ignores::expected_ignored(leg);
    ignores::check_ignored(&name, &expected, &listing)?;
    println!(
        "gate: {name} leg: {} ignored test(s), equal to the recorded set",
        expected.len()
    );
    if leg == RuntimeLeg::Workspace {
        ignores::scan(&workspace_root())?;
        println!(
            "gate: no skip marker beyond the one allowed assertion; the conditional pass is pinned"
        );
    }
    Ok(())
}

/// The `nextest list` output for `args`, from the workspace root.
fn listing(args: &[String]) -> Result<String, String> {
    let mut cargo = cargo();
    cargo.args(args);
    let output = cargo
        .output()
        .map_err(|error| format!("cannot run `cargo {}`: {error}", args.join(" ")))?;
    if !output.status.success() {
        return Err(format!(
            "`cargo {}` failed: {}",
            args.join(" "),
            String::from_utf8_lossy(&output.stderr)
        ));
    }
    Ok(String::from_utf8_lossy(&output.stdout).into_owned())
}

/// The `control-test` leg's listing must hold tests the default listing lacks.
fn control_test_selection(selection: &Selection) -> Result<(), String> {
    let list = |features| {
        listing(&runtime::list_args(
            RuntimeLeg::ControlTest,
            selection,
            features,
        ))
    };
    let extra = runtime::feature_only_tests(&list(true)?, &list(false)?)?;
    println!(
        "gate: {} leg selects {} tests the default listing lacks",
        leg_name(RuntimeLeg::ControlTest),
        extra.len()
    );
    Ok(())
}

/// Stops at the first failure.
fn edge_id_skip(stage: &str, counted: &mut counts::Counts) -> bool {
    let absent = crate::feature_policy::edge_id_skip_violations();
    for violation in &absent {
        eprintln!("gate: {violation}");
    }
    // Two of the runs are of one package, so the counts are summed before they are recorded.
    let mut tests = std::collections::BTreeMap::new();
    let passed = absent.is_empty()
        && runtime::edge_id_skip_runs().iter().all(|args| {
            let mut cargo = cargo();
            cargo.args(args);
            succeeds(cargo, &format!("cargo {}", args.join(" ")))
                && reported(listing(&runtime::listing_of(args)).map(|listing| {
                    for (package, count) in counts::listed(&listing) {
                        *tests.entry(package).or_insert(0) += count;
                    }
                }))
        });
    if passed {
        for (package, count) in tests {
            counts::add(counted, stage, &package, count);
        }
    }
    passed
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

/// Reads `cargo metadata --no-deps` and validates the exclusions against it.
fn selection() -> Result<Selection, String> {
    Selection::from_metadata(&metadata()?)
}

/// `cargo metadata --no-deps` at the workspace root, parsed.
fn metadata() -> Result<serde_json::Value, String> {
    let mut metadata = cargo();
    metadata.args(["metadata", "--locked", "--format-version", "1", "--no-deps"]);
    let output = metadata
        .output()
        .map_err(|error| format!("cannot run `cargo metadata`: {error}"))?;
    if !output.status.success() {
        return Err(format!(
            "`cargo metadata` failed: {}",
            String::from_utf8_lossy(&output.stderr)
        ));
    }
    serde_json::from_slice(&output.stdout)
        .map_err(|error| format!("`cargo metadata` output does not parse: {error}"))
}

/// Runs every library package's doctests, then fails if any package failed.
fn doctests(stage: &str, counted: &mut counts::Counts) -> Result<(), String> {
    let packages = doctest::packages(&metadata()?)?;
    let mut failed = Vec::new();
    for package in &packages {
        let args = doctest::args(package);
        let mut cargo = cargo();
        // Captured to count the tests that passed, then echoed.
        let output = cargo
            .args(&args)
            .stderr(std::process::Stdio::inherit())
            .output()
            .map_err(|error| format!("cannot run `cargo {}`: {error}", args.join(" ")))?;
        let stdout = String::from_utf8_lossy(&output.stdout);
        print!("{stdout}");
        if output.status.success() {
            counts::add(counted, stage, package, counts::passed(&stdout));
        } else {
            failed.push(package.as_str());
        }
    }
    if failed.is_empty() {
        println!("gate: doctests: {} packages pass", packages.len());
        Ok(())
    } else {
        Err(format!("doctests failed in {}", failed.join(", ")))
    }
}

/// `coverage-produce` with its real legs, echoing its report and class lines.
fn coverage() -> Result<(), String> {
    use crate::coverage_qualifier::produce_command::{execute, SystemLegs, SystemRepo};
    use crate::coverage_qualifier::provenance::SystemResolver;
    let root = workspace_root();
    let (code, out, err) = execute(
        &root,
        &[],
        &mut SystemLegs { root: root.clone() },
        &mut SystemRepo { root: root.clone() },
        &mut SystemResolver { root: root.clone() },
    );
    for line in &out {
        println!("{line}");
    }
    for line in &err {
        eprintln!("{line}");
    }
    coverage::check(code, &out, &err)?;
    let base = std::env::var(branch_diff::BASE_ENV).ok();
    for line in branch_diff::report(&root, A5_EXPORT, base.as_deref()) {
        println!("{line}");
    }
    Ok(())
}

/// Runs the census check, capturing stderr; any target that fails to compile fails the stage.
fn census() -> Result<(), String> {
    let mut check = cargo();
    check
        .args(census::ARGS)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::inherit());
    let output = check
        .output()
        .map_err(|error| format!("cannot run `cargo check`: {error}"))?;
    let stderr = String::from_utf8_lossy(&output.stderr);
    match census::evaluate(output.status.code(), &stderr) {
        Ok(()) => {
            println!("gate: census: every target compiles (0 allowed keys)");
            Ok(())
        }
        Err(error) => {
            eprint!("{stderr}");
            Err(error)
        }
    }
}

fn reported(result: Result<(), String>) -> bool {
    match result {
        Ok(()) => true,
        Err(error) => {
            eprintln!("gate: {error}");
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

/// The real stage effects, at the workspace root, with the tests counted so far.
#[derive(Default)]
pub struct SystemRunner {
    counted: counts::Counts,
    notes: Vec<String>,
}

impl Runner for SystemRunner {
    fn notes(&self) -> &[String] {
        &self.notes
    }

    fn run(&mut self, stage: &Stage) -> bool {
        match &stage.action {
            Action::Cargo(args) => {
                let mut cargo = cargo();
                cargo.args(args);
                let passed = succeeds(cargo, &format!("cargo {}", args.join(" ")));
                if !(passed && args.starts_with(&["nextest", "run"])) {
                    return passed;
                }
                let args: Vec<String> = args.iter().map(|arg| (*arg).to_owned()).collect();
                reported(count_tests(&args, stage.name, &mut self.counted))
            }
            Action::Census => reported(census()),
            Action::Targets => reported(metadata().and_then(|metadata| {
                let selection = Selection::from_metadata(&metadata)?;
                targets::verify(&metadata, &selection)
            })),
            Action::Clippy(leg) => match selection() {
                Ok(selection) => {
                    let args = targets::clippy_args(*leg, &selection);
                    let mut cargo = cargo();
                    cargo.args(&args);
                    succeeds(cargo, &format!("cargo {}", args.join(" ")))
                }
                Err(error) => reported(Err(error)),
            },
            Action::FeaturePolicy => crate::feature_policy::run(),
            Action::Notices => crate::notices::run(&["check".into()]) == 0,
            Action::WireContract => crate::wire_contract::run(),
            Action::ProductionBinary => crate::production_binary::run(),
            Action::WireCorpusClean => reported(corpus_is_clean(&workspace_root(), CORPUS_DIR)),
            Action::Runtime(leg) => runtime_leg(*leg, stage.name, &mut self.counted),
            Action::EdgeIdSkip => edge_id_skip(stage.name, &mut self.counted),
            Action::Doctests => reported(doctests(stage.name, &mut self.counted)),
            Action::PythonTests => {
                reported(python::run("python3", &workspace_root()).map(|files| {
                    for (file, tests) in files {
                        counts::add(&mut self.counted, stage.name, file, tests);
                    }
                }))
            }
            Action::TestCounts => reported(
                counts::check(&workspace_root(), &self.counted).map(|note| self.notes.extend(note)),
            ),
            Action::Coverage => reported(coverage()),
        }
    }
}

/// Runs the recipe for `phase`: exit 0 on pass, 1 on a failed stage. The binary parses the
/// arguments and sets [`CHILD_ENV`] in its own environment first.
pub fn run(phase: Phase) -> i32 {
    let passed = execute(
        phase.label(),
        &stages(phase == Phase::Ci),
        &mut SystemRunner::default(),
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
        stages(false).iter().map(|stage| stage.name).collect()
    }

    #[test]
    fn every_stage_runs_in_order_when_all_pass() {
        let mut fake = Fake {
            fail: None,
            ran: Vec::new(),
        };
        let mut out = Vec::new();
        assert!(execute("6", &stages(false), &mut fake, &mut out));
        assert_eq!(fake.ran, names());
        let out = String::from_utf8(out).unwrap();
        assert!(out.starts_with(&format!("gate 6: {} stages\n", names().len())));
        assert!(out.ends_with("gate 6: PASS\n"));
        for name in names() {
            assert!(out.contains(&format!("gate 6:   {name}: pass\n")), "{out}");
        }
    }

    /// Passes every stage and has one note.
    struct Noted(Vec<String>);

    impl Runner for Noted {
        fn run(&mut self, _: &Stage) -> bool {
            true
        }

        fn notes(&self) -> &[String] {
            &self.0
        }
    }

    #[test]
    fn a_note_is_printed_next_to_the_verdict() {
        let mut out = Vec::new();
        let mut noted = Noted(vec!["test-counts: NOT CHECKED: why".to_owned()]);
        assert!(execute("all", &stages(false), &mut noted, &mut out));
        let out = String::from_utf8(out).unwrap();
        assert!(
            out.ends_with("gate all: test-counts: NOT CHECKED: why\ngate all: PASS\n"),
            "{out}"
        );
    }

    #[test]
    fn a_failed_stage_stops_the_gate_and_the_rest_are_not_run() {
        let mut fake = Fake {
            fail: Some("feature-policy"),
            ran: Vec::new(),
        };
        let mut out = Vec::new();
        assert!(!execute("all", &stages(false), &mut fake, &mut out));
        let expected: Vec<_> = names()
            .into_iter()
            .take_while(|name| *name != "wire-contract")
            .collect();
        assert_eq!(fake.ran, expected);
        assert_eq!(expected.last(), Some(&"feature-policy"));
        let out = String::from_utf8(out).unwrap();
        assert!(out.contains("gate all: feature-policy: fail\n"));
        assert!(out.contains("gate all:   wire-contract: not run\n"));
        assert!(out.contains("gate all:   wire-corpus-clean: not run\n"));
        assert!(out.ends_with("gate all: FAIL\n"));
    }

    #[test]
    fn the_recipe_runs_the_census_first_and_lints_before_the_policy_stages() {
        assert_eq!(
            names(),
            [
                "census",
                "fmt",
                "notices",
                "build",
                "build-examples",
                "targets",
                "clippy-workspace",
                "clippy-query",
                "clippy-query-unit",
                "clippy-bench",
                "clippy-bench-unit",
                "clippy-control-test",
                "clippy-edge-id-skip",
                "feature-policy",
                "wire-contract",
                "wire-corpus-clean",
                "production-binary",
                "trybuild-warm",
                "runtime-workspace",
                "runtime-bench",
                "runtime-query",
                "runtime-control-test",
                "release-statement-height",
                "runtime-edge-id-skip",
                "doctests",
                "python-tests",
                "coverage",
                "test-counts"
            ]
        );
        assert_eq!(stages(false)[0].action, Action::Census);
        assert_eq!(
            stages(false)[3].action,
            Action::Cargo(vec!["build", "--locked", "--workspace"])
        );
    }

    #[test]
    fn the_recipe_runs_every_runtime_leg_and_the_doctests_once() {
        let recipe = stages(false);
        let count = |wanted: Action| recipe.iter().filter(|stage| stage.action == wanted).count();
        for leg in RuntimeLeg::ALL {
            assert_eq!(count(Action::Runtime(leg)), 1, "{leg:?}");
        }
        assert_eq!(count(Action::Doctests), 1);
    }

    #[test]
    fn the_compile_fail_dependencies_are_built_once_before_the_workspace_leg() {
        let recipe = stages(false);
        let position = |name: &str| recipe.iter().position(|stage| stage.name == name).unwrap();
        assert_eq!(position("trybuild-warm") + 1, position("runtime-workspace"));
        assert_eq!(
            recipe[position("trybuild-warm")].action,
            Action::Cargo(vec![
                "test",
                "--locked",
                "-p",
                "grax-testkit",
                "--test",
                "trybuild",
            ])
        );
    }

    #[test]
    fn every_runtime_stage_is_named_for_its_leg() {
        let runtime: Vec<Stage> = stages(false)
            .into_iter()
            .filter(|stage| matches!(stage.action, Action::Runtime(..)))
            .collect();
        assert_eq!(runtime.len(), RuntimeLeg::ALL.len());
        for stage in runtime {
            let Action::Runtime(leg) = stage.action else {
                unreachable!("filtered to runtime stages");
            };
            assert_eq!(stage.name, format!("runtime-{}", leg_name(leg)));
        }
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
    fn every_cargo_child_gets_the_snapshot_and_fixture_write_guards() {
        let cargo = cargo();
        let envs: Vec<_> = cargo.get_envs().collect();
        for (key, value) in CHILD_ENV {
            assert!(
                envs.contains(&(std::ffi::OsStr::new(key), Some(std::ffi::OsStr::new(value)))),
                "{key}"
            );
        }
        assert!(envs.contains(&(std::ffi::OsStr::new("TRYBUILD"), None)));
        let pinned: Vec<_> = CHILD_ENV.iter().map(|(key, _)| *key).collect();
        for key in [
            "INSTA_UPDATE",
            "INSTA_FORCE_UPDATE",
            "INSTA_FORCE_UPDATE_SNAPSHOTS",
        ] {
            assert!(pinned.contains(&key), "{key}");
        }
    }

    #[test]
    fn only_ci_adds_the_release_build_and_it_is_last() {
        let ci = stages(true);
        assert_eq!(ci[..ci.len() - 1], stages(false)[..]);
        let release = ci.last().unwrap();
        assert_eq!(release.name, "release");
        assert_eq!(
            release.action,
            Action::Cargo(vec!["build", "--locked", "--workspace", "--release"])
        );
        assert!(stages(false).iter().all(|stage| stage.name != "release"));
        assert_eq!(Phase::Ci.label(), "ci");
        assert_eq!(parse(&args(&["ci"])), None);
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
            execute(phase.label(), &stages(false), &mut fake, &mut out);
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
