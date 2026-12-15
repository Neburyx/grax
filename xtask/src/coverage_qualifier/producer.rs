//! The producers. Each one clears its stale outputs first, runs the policy's exact receipt
//! commands, reads the fresh export, and publishes `target/xtask-coverage/<profile>/artifact.json`
//! with the raw measurements and the receipts' exit codes. The policies judge the artifact later;
//! a producer only refuses to publish what is not a measurement (a receipt that did not exit
//! normally, or a missing export).
//!
//! A5 also keeps the diff receipt's stdout and stderr byte-exact beside its artifact
//! (`a5/diff.stdout`, `a5/diff.stderr`): the artifact records only exit codes, and the gate
//! tells a decided changed-line FAIL from an ERROR by these streams, never by the exit code.

use std::ffi::OsString;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::process::{Command, ExitStatus, Stdio};

use super::a5_policy::{a5_diff_receipt, A5_COVERAGE_RECEIPT, A5_DIFF_BASE, A5_EXPORT};
use super::a6_policy::A6_RECEIPT;
use super::artifact::{
    encode, Artifact, ClaimedVerdict, Measurements, Receipt, Thresholds, SCHEMA_VERSION,
};
use super::provenance::{Resolver, GIT_LOCATION_ENV};
use super::snapshot::artifact_path;
use crate::coverage::args::{self as coverage_args, CoverageArgs};
use crate::coverage::command::{cargo_step, list_args, run_args, ProfilePaths, Runner};
use crate::coverage::nextest_list;
use crate::coverage::profile::{selection_identity, Features, Profile, ProfileId, A5, A6};
use crate::coverage::summary::{self, RawVerdict, Summary};
use crate::coverage::toolchain::Tools;
use crate::coverage_diff::args::{self as diff_args, DiffArgs};

/// Every receipt command starts with exactly these words.
pub const RECEIPT_PREFIX: [&str; 5] = ["cargo", "run", "-p", "xtask", "--"];

/// Set on each receipt process: cargo's own status lines (`Compiling`, `Finished`, `Running`)
/// would otherwise land in the retained diff stderr, which a decided result leaves empty. The
/// receipt's command text is unchanged. This does not silence compiler diagnostics cargo replays,
/// so a non-empty stderr stays possible; S20 classifies any decided result with a non-empty
/// stderr as inconsistent streams, which is red (fail closed). The variables also reach the
/// coverage receipt's nested cargo and nextest steps, where they change only terminal output.
pub const RECEIPT_ENV: [(&str, &str); 2] =
    [("CARGO_TERM_QUIET", "true"), ("CARGO_TERM_COLOR", "never")];

/// A receipt's exit code and both output streams, byte-exact.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Captured {
    /// `-1` when the process did not exit normally.
    pub exit_code: i32,
    pub stdout: Vec<u8>,
    pub stderr: Vec<u8>,
}

/// The receipt processes; injected in tests.
pub trait Receipts {
    /// Run with stdout passed through to stderr and stderr inherited; the exit code, `-1` when the
    /// process did not exit normally. `Err` only when it cannot start.
    fn run(&mut self, argv: &[String]) -> Result<i32, String>;
    /// Run with both streams captured. `Err` only when it cannot start.
    fn capture(&mut self, argv: &[String]) -> Result<Captured, String>;
}

/// The system receipts: each runs at the workspace root, with the git location variables removed.
pub struct SystemReceipts {
    pub root: PathBuf,
}

fn exit_code(status: ExitStatus) -> i32 {
    status.code().unwrap_or(-1)
}

impl SystemReceipts {
    fn command(&self, argv: &[String]) -> Result<Command, String> {
        let (program, args) = argv
            .split_first()
            .ok_or_else(|| "an empty receipt".to_owned())?;
        let mut command = Command::new(program);
        command
            .args(args)
            .current_dir(&self.root)
            .stdin(Stdio::null());
        for name in GIT_LOCATION_ENV {
            command.env_remove(name);
        }
        command.envs(RECEIPT_ENV);
        Ok(command)
    }
}

impl Receipts for SystemReceipts {
    fn run(&mut self, argv: &[String]) -> Result<i32, String> {
        let status = self
            .command(argv)?
            .stdout(Stdio::from(io::stderr()))
            .stderr(Stdio::inherit())
            .status()
            .map_err(|error| format!("cannot run `{}`: {error}", argv.join(" ")))?;
        Ok(exit_code(status))
    }

    fn capture(&mut self, argv: &[String]) -> Result<Captured, String> {
        let output = self
            .command(argv)?
            .output()
            .map_err(|error| format!("cannot run `{}`: {error}", argv.join(" ")))?;
        Ok(Captured {
            exit_code: exit_code(output.status),
            stdout: output.stdout,
            stderr: output.stderr,
        })
    }
}

/// The words of a receipt's text after the fixed prefix and the stage name. The text is split on
/// single spaces, so the argv joined with spaces is the text again.
fn stage_words<'a>(text: &'a str, stage: &str) -> Result<(Vec<String>, Vec<OsString>), String> {
    let words: Vec<&'a str> = text.split(' ').collect();
    if words.iter().any(|word| word.is_empty()) {
        return Err(format!("receipt `{text}` has an empty word"));
    }
    let fixed = RECEIPT_PREFIX.len();
    if words.len() <= fixed || words[..fixed] != RECEIPT_PREFIX || words[fixed] != stage {
        return Err(format!(
            "receipt `{text}` does not start with `{} {stage}`",
            RECEIPT_PREFIX.join(" ")
        ));
    }
    let rest = words[fixed + 1..].iter().map(OsString::from).collect();
    Ok((words.into_iter().map(str::to_owned).collect(), rest))
}

/// The argv of a `coverage` receipt, accepted only when the command's own parser reads it as
/// exactly `profile` with exactly `json_out`.
pub fn coverage_receipt(
    text: &str,
    profile: ProfileId,
    json_out: Option<&str>,
) -> Result<Vec<String>, String> {
    let (argv, rest) = stage_words(text, "coverage")?;
    let parsed =
        coverage_args::parse(&rest).map_err(|error| format!("receipt `{text}`: {error}"))?;
    let expected = CoverageArgs {
        profile,
        json_out: json_out.map(PathBuf::from),
    };
    if parsed != expected {
        return Err(format!(
            "receipt `{text}` parses as {parsed:?}, not {expected:?}"
        ));
    }
    Ok(argv)
}

/// The argv of the A5 `coverage-diff` receipt, accepted only when the command's own parser reads it
/// as the A5 export, the A5 base and the A5 line floor.
pub fn diff_receipt(text: &str) -> Result<Vec<String>, String> {
    let (argv, rest) = stage_words(text, "coverage-diff")?;
    let parsed = diff_args::parse(&rest).map_err(|error| format!("receipt `{text}`: {error}"))?;
    let expected = DiffArgs {
        input: PathBuf::from(A5_EXPORT),
        base: A5_DIFF_BASE.to_owned(),
        min_lines: A5.min_lines,
    };
    if parsed != expected {
        return Err(format!(
            "receipt `{text}` parses as {parsed:?}, not {expected:?}"
        ));
    }
    Ok(argv)
}

const LIST_PREFIX: [&str; 4] = ["nextest", "list", "--message-format", "json"];
const RUN_PREFIX: [&str; 4] = ["nextest", "run", "--no-fail-fast", "--no-tests=fail"];

/// The producer's `nextest list` and the command's `nextest run` select the same tests: the same
/// arguments after their fixed prefixes, carrying the profile's feature selection and, for an
/// explicit list, not widened by `--all-features`.
pub fn selection_agrees(profile: &Profile, list: &[String], run: &[String]) -> Result<(), String> {
    let strip = |args: &[String], prefix: &[&str]| -> Option<Vec<String>> {
        let head: Vec<&str> = args.iter().take(prefix.len()).map(String::as_str).collect();
        (head == prefix).then(|| args[prefix.len()..].to_vec())
    };
    let (Some(listed), Some(ran)) = (strip(list, &LIST_PREFIX), strip(run, &RUN_PREFIX)) else {
        return Err(format!(
            "unexpected nextest argv: list `{}`, run `{}`",
            list.join(" "),
            run.join(" ")
        ));
    };
    if listed != ran {
        return Err(format!(
            "the listed selection `{}` is not the run selection `{}`",
            listed.join(" "),
            ran.join(" ")
        ));
    }
    let features = profile.features.cargo_args();
    if !listed
        .windows(features.len())
        .any(|words| words == features)
    {
        return Err(format!(
            "the selection `{}` lacks `{}`",
            listed.join(" "),
            features.join(" ")
        ));
    }
    if matches!(profile.features, Features::Listed(_))
        && listed.iter().any(|arg| arg == "--all-features")
    {
        return Err(format!(
            "the selection `{}` widens the explicit feature list with `--all-features`",
            listed.join(" ")
        ));
    }
    Ok(())
}

/// What a producer published.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Produced {
    pub artifact: Artifact,
    pub path: PathBuf,
}

/// The A5 diff receipt's retained streams, beside the A5 artifact.
pub fn diff_stream_paths(root: &Path) -> (PathBuf, PathBuf) {
    let dir = artifact_path(root, ProfileId::A5)
        .parent()
        .expect("the artifact path has a parent")
        .to_path_buf();
    (dir.join("diff.stdout"), dir.join("diff.stderr"))
}

fn remove_if_present(path: &Path) -> io::Result<()> {
    match fs::remove_file(path) {
        Err(error)
            if matches!(
                error.kind(),
                io::ErrorKind::NotFound | io::ErrorKind::NotADirectory
            ) =>
        {
            Ok(())
        }
        other => other,
    }
}

fn clear(paths: &[&Path]) -> Result<(), String> {
    for path in paths {
        remove_if_present(path)
            .map_err(|error| format!("clear: cannot remove {}: {error}", path.display()))?;
    }
    Ok(())
}

fn normal_exit(text: &str, exit_code: i32) -> Result<(), String> {
    if exit_code == -1 {
        Err(format!("receipt: `{text}` did not exit normally"))
    } else {
        Ok(())
    }
}

/// The export a receipt left behind. It was cleared before the receipt, so finding none means
/// the run did not measure, whatever its exit code.
fn read_export(
    root: &Path,
    profile: &Profile,
    path: &Path,
    receipt: &str,
    exit_code: i32,
) -> Result<(Summary, RawVerdict), String> {
    let text = match fs::read_to_string(path) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            return Err(format!(
                "export: {} is absent after `{receipt}` exited {exit_code}",
                path.display()
            ))
        }
        Err(error) => return Err(format!("export: cannot read {}: {error}", path.display())),
        Ok(text) => text,
    };
    let export: serde_json::Value = serde_json::from_str(&text)
        .map_err(|error| format!("export: {} is not JSON: {error}", path.display()))?;
    let summary =
        summary::summarize(&export, root, profile).map_err(|error| format!("export: {error}"))?;
    let verdict = summary::raw_verdict(&summary.totals, profile)
        .map_err(|error| format!("export: {error}"))?;
    Ok((summary, verdict))
}

/// The selected tests, listed with the command's own selection arguments over the profile's
/// isolated build.
fn selected_tests(
    runner: &mut dyn Runner,
    root: &Path,
    tools: &Tools,
    profile: &Profile,
) -> Result<Vec<String>, String> {
    let list = list_args(profile);
    selection_agrees(profile, &list, &run_args(profile)).map_err(|why| format!("list: {why}"))?;
    let step = cargo_step(profile, tools, &ProfilePaths::new(root, profile.id), list);
    let listing = runner
        .capture(&step)
        .map_err(|why| format!("list: {why}"))?;
    let suites = nextest_list::parse(&listing).map_err(|why| format!("list: {why}"))?;
    Ok(nextest_list::selected_tests(&suites))
}

fn owned(items: &[&str]) -> Vec<String> {
    items.iter().map(|item| (*item).to_owned()).collect()
}

struct Facts {
    commit: String,
    tools: Tools,
    summary: Summary,
    verdict: RawVerdict,
    selected_tests: Vec<String>,
}

fn artifact(profile: &Profile, baseline: &str, facts: Facts, receipts: Vec<Receipt>) -> Artifact {
    let (lines_covered, lines_total) = facts.summary.totals.lines();
    let (branches_covered, branches_total) = facts.summary.totals.branches();
    Artifact {
        schema_version: SCHEMA_VERSION,
        profile: profile.id.name().to_owned(),
        packages: owned(profile.packages),
        filter: profile.filter.to_owned(),
        source_scope: owned(profile.scope_crates),
        selection: selection_identity(profile),
        toolchain: facts.tools.rustc_identity,
        instrumentation: profile.instrumentation.name().to_owned(),
        baseline: baseline.to_owned(),
        thresholds: Thresholds::for_profile(profile),
        measurements: Measurements {
            lines_covered,
            lines_total,
            branches_covered,
            branches_total,
        },
        claimed_verdict: if facts.verdict.pass {
            ClaimedVerdict::Pass
        } else {
            ClaimedVerdict::Fail
        },
        selected_tests: facts.selected_tests,
        receipts,
        source_commit: facts.commit,
    }
}

/// Write the retained files, then the artifact; on any failure remove everything written, so a
/// failed publish never leaves a partial set behind.
fn publish(
    path: &Path,
    artifact: Artifact,
    retained: &[(&Path, &[u8])],
) -> Result<Produced, String> {
    let text = encode(&artifact);
    let files: Vec<(&Path, &[u8])> = retained
        .iter()
        .copied()
        .chain(std::iter::once((path, text.as_bytes())))
        .collect();
    let written = files.iter().try_for_each(|(file, bytes)| {
        if let Some(parent) = file.parent() {
            fs::create_dir_all(parent)?;
        }
        fs::write(file, bytes)
    });
    if let Err(error) = written {
        let mut message = format!("publish: {error}");
        for (file, _) in &files {
            if let Err(cleanup) = remove_if_present(file) {
                message.push_str(&format!(
                    "; and cannot remove {}: {cleanup}",
                    file.display()
                ));
            }
        }
        return Err(message);
    }
    Ok(Produced {
        artifact,
        path: path.to_path_buf(),
    })
}

fn head(resolver: &mut dyn Resolver) -> Result<String, String> {
    resolver.head().map_err(|why| format!("HEAD: {why}"))
}

fn tools(runner: &mut dyn Runner, profile: &Profile) -> Result<Tools, String> {
    runner
        .tools(profile.channel)
        .map_err(|why| format!("toolchain: {why}"))
}

/// S18: clear the byproduct and the artifact, run the bare A6 receipt, and publish what its fresh
/// byproduct measured. A normal non-zero exit with a fresh byproduct is a raw FAIL to publish.
pub fn produce_a6(
    root: &Path,
    runner: &mut dyn Runner,
    resolver: &mut dyn Resolver,
    receipts: &mut dyn Receipts,
) -> Result<Produced, String> {
    let profile = &A6;
    let argv = coverage_receipt(A6_RECEIPT, profile.id, None)?;
    let byproduct = ProfilePaths::new(root, profile.id).export;
    let path = artifact_path(root, profile.id);
    clear(&[&byproduct, &path])?;
    let commit = head(resolver)?;
    let tools = tools(runner, profile)?;

    let exit_code = receipts
        .run(&argv)
        .map_err(|why| format!("receipt: {why}"))?;
    normal_exit(A6_RECEIPT, exit_code)?;
    let (summary, verdict) = read_export(root, profile, &byproduct, A6_RECEIPT, exit_code)?;
    let selected_tests = selected_tests(runner, root, &tools, profile)?;

    let facts = Facts {
        commit,
        tools,
        summary,
        verdict,
        selected_tests,
    };
    let receipts = vec![Receipt {
        command: A6_RECEIPT.to_owned(),
        exit_code,
    }];
    publish(&path, artifact(profile, "", facts, receipts), &[])
}

const DIFF_PREFIX: &str = "coverage-diff: ";

/// The diff receipt measured this commit. A decided result -- exit 0, or stdout ending `PASS` or
/// `FAIL` -- must open with exactly one `base <A5 base>; head <commit>`, and any such line must
/// name exactly these. Exit 0 must also end with `PASS`, because the A5 policy reads a zero exit as
/// a passing changed-line receipt. This binds; it does not classify FAIL versus ERROR.
fn bind_head(exit_code: i32, stdout: &[u8], commit: &str) -> Result<(), String> {
    let text = String::from_utf8_lossy(stdout);
    let lines: Vec<&str> = text.lines().collect();
    let expected = format!("{DIFF_PREFIX}base {A5_DIFF_BASE}; head {commit}");
    let heads: Vec<&str> = lines
        .iter()
        .copied()
        .filter(|line| line.starts_with(&format!("{DIFF_PREFIX}base ")))
        .collect();
    if let Some(other) = heads.iter().find(|line| **line != expected) {
        return Err(format!(
            "diff: the receipt reported `{other}`, not `{expected}`"
        ));
    }
    let last = lines.last().and_then(|line| line.strip_prefix(DIFF_PREFIX));
    if exit_code == 0 && last != Some("PASS") {
        return Err(format!(
            "diff: the receipt exited 0 but its stdout does not end with `{DIFF_PREFIX}PASS`"
        ));
    }
    // Exit 0 already ends with `PASS` here, so it is decided.
    let decided = matches!(last, Some("PASS" | "FAIL"));
    if decided && (heads.len() != 1 || lines.first() != Some(&expected.as_str())) {
        return Err(format!(
            "diff: a decided result does not open with exactly one `{expected}`"
        ));
    }
    Ok(())
}

/// S19: clear the export, the artifact and the retained streams; run the coverage receipt, then
/// the diff receipt over its export; bind the diff's head to the measured `HEAD`; publish the
/// streams byte-exact and the artifact. The policies decide what the exit codes mean.
pub fn produce_a5(
    root: &Path,
    runner: &mut dyn Runner,
    resolver: &mut dyn Resolver,
    receipts: &mut dyn Receipts,
) -> Result<Produced, String> {
    let profile = &A5;
    let coverage_argv = coverage_receipt(A5_COVERAGE_RECEIPT, profile.id, Some(A5_EXPORT))?;
    let diff_text = a5_diff_receipt();
    let diff_argv = diff_receipt(&diff_text)?;
    let export = root.join(A5_EXPORT);
    let path = artifact_path(root, profile.id);
    let (stdout_path, stderr_path) = diff_stream_paths(root);
    clear(&[&export, &path, &stdout_path, &stderr_path])?;
    let commit = head(resolver)?;
    let tools = tools(runner, profile)?;

    let coverage_exit = receipts
        .run(&coverage_argv)
        .map_err(|why| format!("receipt: {why}"))?;
    normal_exit(A5_COVERAGE_RECEIPT, coverage_exit)?;
    let (summary, verdict) =
        read_export(root, profile, &export, A5_COVERAGE_RECEIPT, coverage_exit)?;
    let diff = receipts
        .capture(&diff_argv)
        .map_err(|why| format!("receipt: {why}"))?;
    normal_exit(&diff_text, diff.exit_code)?;
    bind_head(diff.exit_code, &diff.stdout, &commit)?;
    let selected_tests = selected_tests(runner, root, &tools, profile)?;

    let facts = Facts {
        commit,
        tools,
        summary,
        verdict,
        selected_tests,
    };
    let receipts = vec![
        Receipt {
            command: A5_COVERAGE_RECEIPT.to_owned(),
            exit_code: coverage_exit,
        },
        Receipt {
            command: diff_text,
            exit_code: diff.exit_code,
        },
    ];
    publish(
        &path,
        artifact(profile, A5_DIFF_BASE, facts, receipts),
        &[(&stdout_path, &diff.stdout), (&stderr_path, &diff.stderr)],
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::coverage::command::Step;
    use crate::coverage::nextest_list::tests::listing;
    use crate::coverage::profile::Channel;
    use crate::coverage_qualifier::a5_policy;
    use crate::coverage_qualifier::a6_policy;
    use crate::coverage_qualifier::provenance::tests::COMMIT;
    use crate::coverage_qualifier::report::tests::FakeResolver;
    use crate::coverage_qualifier::snapshot::Snapshot;
    use serde_json::json;

    /// Removes a test's temp root when the test ends, pass or fail.
    struct Cleanup(PathBuf);

    impl Drop for Cleanup {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn temp_root(tag: &str) -> PathBuf {
        let root = std::env::temp_dir().join(format!("xtask-produce-{tag}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(&root).expect("temp root");
        root
    }

    fn tools(channel: Channel) -> Tools {
        let name = match channel {
            Channel::Default => "default",
            Channel::Nightly => "nightly",
        };
        let sysroot = PathBuf::from(format!("/sys/{name}"));
        let bin = sysroot.join("lib/rustlib/host/bin");
        Tools {
            rustc_identity: format!("rustc {name} (fixture)\nhost: host\nLLVM version: 20.1.0"),
            sysroot,
            host: "host".to_owned(),
            llvm_profdata: bin.join("llvm-profdata"),
            llvm_cov: bin.join("llvm-cov"),
            llvm_major: 20,
        }
    }

    fn export_text(
        root: &Path,
        profile: &Profile,
        lines: (u64, u64),
        branches: (u64, u64),
    ) -> String {
        let file = root
            .join("crates")
            .join(profile.scope_crates[0])
            .join("src/lib.rs");
        json!({ "type": "llvm.coverage.json.export", "data": [ { "files": [ {
            "filename": file.to_string_lossy(),
            "summary": {
                "lines": { "count": lines.1, "covered": lines.0 },
                "branches": { "count": branches.1, "covered": branches.0 } } } ] } ] })
        .to_string()
    }

    /// The toolchain and `nextest list` steps.
    struct FakeRunner {
        profile: &'static Profile,
        steps: Vec<Step>,
    }

    impl Runner for FakeRunner {
        fn tools(&mut self, channel: Channel) -> Result<Tools, String> {
            Ok(tools(channel))
        }

        fn capture(&mut self, step: &Step) -> Result<String, String> {
            self.steps.push(step.clone());
            assert_eq!(step.args[..2], ["nextest", "list"]);
            Ok(listing(&[(
                "pkg::rep",
                "/b/rep",
                &[
                    (self.profile.representative_test, "matches", false),
                    ("unrelated", "mismatch", false),
                ],
            )]))
        }

        fn run(&mut self, step: &Step) -> Result<(), String> {
            panic!("a producer runs no step directly: {}", step.render());
        }
    }

    /// The scripted receipts. Each `run` asserts the stale files are already gone, then writes the
    /// fresh export (when scripted) and returns the scripted exit code.
    struct FakeReceipts {
        gone: Vec<PathBuf>,
        export: Option<(PathBuf, String)>,
        run_exit: i32,
        diff: Captured,
        calls: Vec<Vec<String>>,
        gone_checked: bool,
    }

    impl Receipts for FakeReceipts {
        fn run(&mut self, argv: &[String]) -> Result<i32, String> {
            for path in &self.gone {
                assert!(!path.exists(), "{} is stale at the receipt", path.display());
            }
            self.gone_checked = true;
            self.calls.push(argv.to_vec());
            if let Some((path, text)) = &self.export {
                fs::create_dir_all(path.parent().expect("parent")).expect("dir");
                fs::write(path, text).expect("write export");
            }
            Ok(self.run_exit)
        }

        fn capture(&mut self, argv: &[String]) -> Result<Captured, String> {
            self.calls.push(argv.to_vec());
            Ok(self.diff.clone())
        }
    }

    fn plant(path: &Path) {
        fs::create_dir_all(path.parent().expect("parent")).expect("dir");
        fs::write(path, b"stale").expect("plant");
    }

    fn a6_setup(
        tag: &str,
        exit: i32,
        fresh: Option<((u64, u64), (u64, u64))>,
    ) -> (PathBuf, FakeReceipts) {
        let root = temp_root(tag);
        let byproduct = ProfilePaths::new(&root, ProfileId::A6).export;
        let artifact = artifact_path(&root, ProfileId::A6);
        plant(&byproduct);
        plant(&artifact);
        let receipts = FakeReceipts {
            gone: vec![byproduct.clone(), artifact],
            export: fresh
                .map(|(lines, branches)| (byproduct, export_text(&root, &A6, lines, branches))),
            run_exit: exit,
            diff: Captured {
                exit_code: 0,
                stdout: Vec::new(),
                stderr: Vec::new(),
            },
            calls: Vec::new(),
            gone_checked: false,
        };
        (root, receipts)
    }

    fn produce_a6_with(
        root: &Path,
        receipts: &mut FakeReceipts,
    ) -> (Result<Produced, String>, FakeRunner) {
        let mut runner = FakeRunner {
            profile: &A6,
            steps: Vec::new(),
        };
        let result = produce_a6(root, &mut runner, &mut FakeResolver::good(), receipts);
        (result, runner)
    }

    fn loaded(path: &Path) -> Artifact {
        match Snapshot::load(path) {
            Snapshot::Loaded(artifact) => *artifact,
            other => panic!("not loaded: {other:?}"),
        }
    }

    #[test]
    fn a6_clears_stale_files_before_the_receipt_and_publishes_the_fresh_byproduct() {
        let (root, mut receipts) = a6_setup("a6-pass", 0, Some(((10, 10), (4, 4))));
        let _cleanup = Cleanup(root.clone());
        let (result, runner) = produce_a6_with(&root, &mut receipts);
        let produced = result.expect("published");
        assert!(
            receipts.gone_checked,
            "the receipt ran with the stale files gone"
        );
        assert_eq!(
            receipts.calls,
            vec![A6_RECEIPT.split(' ').map(str::to_owned).collect::<Vec<_>>()]
        );
        let artifact = loaded(&produced.path);
        assert_eq!(artifact, produced.artifact);
        assert_eq!(
            produced.path,
            root.join("target/xtask-coverage/a6/artifact.json")
        );
        assert_eq!(artifact.baseline, "");
        assert_eq!(artifact.toolchain, tools(Channel::Nightly).rustc_identity);
        assert_eq!(artifact.instrumentation, "lines+branches");
        assert_eq!(artifact.selection, selection_identity(&A6));
        assert_eq!(artifact.thresholds, Thresholds::for_profile(&A6));
        assert_eq!(artifact.source_commit, COMMIT);
        assert_eq!(artifact.claimed_verdict, ClaimedVerdict::Pass);
        assert_eq!(
            artifact.measurements,
            Measurements {
                lines_covered: 10,
                lines_total: 10,
                branches_covered: 4,
                branches_total: 4
            }
        );
        assert_eq!(
            artifact.selected_tests,
            vec![format!("pkg::rep {}", A6.representative_test)]
        );
        assert_eq!(
            artifact.receipts,
            vec![Receipt {
                command: A6_RECEIPT.to_owned(),
                exit_code: 0
            }]
        );
        // The list step is the command's own, over the profile's isolated build.
        let paths = ProfilePaths::new(&root, ProfileId::A6);
        assert_eq!(
            runner.steps,
            vec![cargo_step(
                &A6,
                &tools(Channel::Nightly),
                &paths,
                list_args(&A6)
            )]
        );
        assert_eq!(
            a6_policy::qualify(&artifact).verdict,
            crate::coverage_qualifier::Verdict::Pass
        );
    }

    #[test]
    fn a6_normal_nonzero_exit_with_a_fresh_byproduct_is_published_as_a_raw_fail() {
        let (root, mut receipts) = a6_setup("a6-fail", 1, Some(((3349, 3393), (204, 210))));
        let _cleanup = Cleanup(root.clone());
        let (result, _) = produce_a6_with(&root, &mut receipts);
        let artifact = loaded(&result.expect("published").path);
        assert_eq!(artifact.claimed_verdict, ClaimedVerdict::Fail);
        assert_eq!(artifact.receipts[0].exit_code, 1);
        let qualification = a6_policy::qualify(&artifact);
        let (_, raw) = qualification.measured.expect("measured");
        assert!(!raw.pass);
        assert!(matches!(
            qualification.verdict,
            crate::coverage_qualifier::Verdict::Fail(why) if why.contains("exceed the ADR-074 budget")
        ));
    }

    #[test]
    fn a6_nonzero_exit_without_a_byproduct_fails_and_publishes_nothing() {
        let (root, mut receipts) = a6_setup("a6-absent", 1, None);
        let _cleanup = Cleanup(root.clone());
        let (result, runner) = produce_a6_with(&root, &mut receipts);
        let error = result.expect_err("no measurement");
        assert!(
            error.starts_with("export: ") && error.contains("is absent after"),
            "{error}"
        );
        assert!(!artifact_path(&root, ProfileId::A6).exists());
        assert!(
            runner.steps.is_empty(),
            "nothing listed after a failed receipt"
        );
    }

    #[test]
    fn a6_receipt_that_did_not_exit_normally_is_rejected_even_with_a_byproduct() {
        let (root, mut receipts) = a6_setup("a6-signal", -1, Some(((10, 10), (4, 4))));
        let _cleanup = Cleanup(root.clone());
        let (result, _) = produce_a6_with(&root, &mut receipts);
        let error = result.expect_err("rejected");
        assert!(error.contains("did not exit normally"), "{error}");
        assert!(!artifact_path(&root, ProfileId::A6).exists());
    }

    // -- A5 --

    fn diff_head_line(commit: &str) -> String {
        format!("coverage-diff: base {A5_DIFF_BASE}; head {commit}\n")
    }

    /// A decided FAIL, with one `absent` line far longer than any line buffer.
    fn decided_fail() -> Captured {
        let uncovered: Vec<String> = (1..=4000).map(|line| line.to_string()).collect();
        let stdout = format!(
            "{}coverage-diff: changed lines 1299/2625 covered (49.49%); floor 80%\n\
             coverage-diff: absent crates/grax/src/builder.rs: changed 4000, executable 4000, \
             covered 0, uncovered lines {}, not executable none; no instrumented region\n\
             coverage-diff: FAIL\n",
            diff_head_line(COMMIT),
            uncovered.join(",")
        );
        Captured {
            exit_code: 1,
            stdout: stdout.into_bytes(),
            stderr: Vec::new(),
        }
    }

    fn diff_error() -> Captured {
        Captured {
            exit_code: 1,
            stdout: Vec::new(),
            stderr: b"coverage-diff: ERROR: crates/grax/src/x.rs: unparsable \xff source\n"
                .to_vec(),
        }
    }

    fn a5_setup(tag: &str, exit: i32, fresh: bool, diff: Captured) -> (PathBuf, FakeReceipts) {
        let root = temp_root(tag);
        let export = root.join(A5_EXPORT);
        let artifact = artifact_path(&root, ProfileId::A5);
        let (stdout, stderr) = diff_stream_paths(&root);
        for path in [&export, &artifact, &stdout, &stderr] {
            plant(path);
        }
        let receipts = FakeReceipts {
            gone: vec![export.clone(), artifact, stdout, stderr],
            export: fresh.then(|| (export, export_text(&root, &A5, (591, 1000), (0, 0)))),
            run_exit: exit,
            diff,
            calls: Vec::new(),
            gone_checked: false,
        };
        (root, receipts)
    }

    fn produce_a5_with(
        root: &Path,
        receipts: &mut FakeReceipts,
    ) -> (Result<Produced, String>, FakeRunner) {
        let mut runner = FakeRunner {
            profile: &A5,
            steps: Vec::new(),
        };
        let result = produce_a5(root, &mut runner, &mut FakeResolver::good(), receipts);
        (result, runner)
    }

    fn words(text: &str) -> Vec<String> {
        text.split(' ').map(str::to_owned).collect()
    }

    #[test]
    fn a5_clears_the_stale_export_before_the_first_receipt_and_runs_the_policy_text() {
        let (root, mut receipts) = a5_setup("a5-order", 1, true, decided_fail());
        let _cleanup = Cleanup(root.clone());
        let (result, runner) = produce_a5_with(&root, &mut receipts);
        let produced = result.expect("published");
        assert!(
            receipts.gone_checked,
            "the first receipt ran with the stale export gone"
        );
        // The argv is the policy text, word for word, in order.
        assert_eq!(
            receipts.calls,
            vec![words(A5_COVERAGE_RECEIPT), words(&a5_diff_receipt())]
        );
        let artifact = loaded(&produced.path);
        assert_eq!(
            artifact.receipts,
            vec![
                Receipt {
                    command: A5_COVERAGE_RECEIPT.to_owned(),
                    exit_code: 1
                },
                Receipt {
                    command: a5_diff_receipt(),
                    exit_code: 1
                },
            ]
        );
        assert_eq!(artifact.baseline, A5_DIFF_BASE);
        assert_eq!(artifact.source_commit, COMMIT);
        assert_eq!(artifact.instrumentation, "lines");
        assert_eq!(artifact.toolchain, tools(Channel::Default).rustc_identity);
        assert_eq!(artifact.claimed_verdict, ClaimedVerdict::Fail);
        // The policy reads it: a measured line-floor miss with every receipt complete.
        let qualification = a5_policy::qualify(&artifact);
        assert!(qualification.measured.is_some());
        // The A5 selection is the command's own, with its explicit features.
        let paths = ProfilePaths::new(&root, ProfileId::A5);
        let list = runner.steps.last().expect("listed");
        assert_eq!(
            *list,
            cargo_step(&A5, &tools(Channel::Default), &paths, list_args(&A5))
        );
        assert!(list
            .args
            .windows(2)
            .any(|pair| pair == A5.features.cargo_args()));
        assert!(!list.args.iter().any(|arg| arg == "--all-features"));
    }

    #[test]
    fn a5_retains_a_decided_fail_byte_exact() {
        let diff = decided_fail();
        let (root, mut receipts) = a5_setup("a5-fail", 1, true, diff.clone());
        let _cleanup = Cleanup(root.clone());
        let (result, _) = produce_a5_with(&root, &mut receipts);
        result.expect("published");
        let (stdout, stderr) = diff_stream_paths(&root);
        assert_eq!(stdout, root.join("target/xtask-coverage/a5/diff.stdout"));
        assert_eq!(fs::read(&stdout).expect("stdout"), diff.stdout);
        assert_eq!(fs::read(&stderr).expect("stderr"), diff.stderr);
    }

    #[test]
    fn a5_retains_an_error_byte_exact() {
        let diff = diff_error();
        let (root, mut receipts) = a5_setup("a5-error", 1, true, diff.clone());
        let _cleanup = Cleanup(root.clone());
        let (result, _) = produce_a5_with(&root, &mut receipts);
        let artifact = loaded(&result.expect("published").path);
        assert_eq!(artifact.receipts[1].exit_code, 1);
        let (stdout, stderr) = diff_stream_paths(&root);
        assert_eq!(fs::read(&stdout).expect("stdout"), diff.stdout);
        assert_eq!(fs::read(&stderr).expect("stderr"), diff.stderr);
    }

    #[test]
    fn a5_diff_head_must_be_the_measured_head() {
        let mut other = decided_fail();
        let text = String::from_utf8(other.stdout).expect("utf8");
        other.stdout = text.replace(COMMIT, &"f".repeat(40)).into_bytes();
        let (root, mut receipts) = a5_setup("a5-head", 1, true, other);
        let _cleanup = Cleanup(root.clone());
        let (result, _) = produce_a5_with(&root, &mut receipts);
        let error = result.expect_err("unbound head");
        assert!(error.starts_with("diff: "), "{error}");
        let (stdout, stderr) = diff_stream_paths(&root);
        for path in [artifact_path(&root, ProfileId::A5), stdout, stderr] {
            assert!(!path.exists(), "{} published", path.display());
        }
    }

    #[test]
    fn a5_decided_result_without_its_head_line_is_refused() {
        let pass = Captured {
            exit_code: 0,
            stdout: b"coverage-diff: changed lines 1/1 covered (100.00%); floor 80%\ncoverage-diff: PASS\n".to_vec(),
            stderr: Vec::new(),
        };
        let (root, mut receipts) = a5_setup("a5-nohead", 0, true, pass);
        let _cleanup = Cleanup(root.clone());
        let (result, _) = produce_a5_with(&root, &mut receipts);
        assert!(result.expect_err("no head").contains("does not open with"));
        assert!(bind_head(1, &decided_fail().stdout, COMMIT).is_ok());
        assert!(bind_head(1, &diff_error().stdout, COMMIT).is_ok());
        let twice = format!(
            "{}{}",
            diff_head_line(COMMIT),
            String::from_utf8(decided_fail().stdout).unwrap()
        );
        assert!(bind_head(1, twice.as_bytes(), COMMIT).is_err());
    }

    #[test]
    fn a5_zero_exit_diff_must_be_a_bound_pass() {
        let head_pass = format!("{}coverage-diff: PASS\n", diff_head_line(COMMIT));
        let cases: [(&[u8], &str); 4] = [
            (b"", "does not end with"),
            (b"coverage-diff: PASS\n", "does not open with"),
            (b"coverage-diff: FAIL\n", "does not end with"),
            (b"coverage-diff: PASS\ntrailing\n", "does not end with"),
        ];
        for (index, (stdout, needle)) in cases.into_iter().enumerate() {
            let diff = Captured {
                exit_code: 0,
                stdout: stdout.to_vec(),
                stderr: Vec::new(),
            };
            let (root, mut receipts) = a5_setup(&format!("a5-zero{index}"), 0, true, diff);
            let _cleanup = Cleanup(root.clone());
            let error = produce_a5_with(&root, &mut receipts)
                .0
                .expect_err("refused");
            assert!(error.contains(needle), "{index}: {error}");
            let (out, err) = diff_stream_paths(&root);
            for path in [artifact_path(&root, ProfileId::A5), out, err] {
                assert!(!path.exists(), "{} published", path.display());
            }
        }
        let pass = Captured {
            exit_code: 0,
            stdout: head_pass.into_bytes(),
            stderr: Vec::new(),
        };
        let (root, mut receipts) = a5_setup("a5-zero-ok", 0, true, pass);
        let _cleanup = Cleanup(root.clone());
        let artifact = loaded(
            &produce_a5_with(&root, &mut receipts)
                .0
                .expect("bound pass")
                .path,
        );
        assert_eq!(artifact.receipts[1].exit_code, 0);
    }

    #[test]
    fn a5_nonzero_coverage_exit_without_an_export_fails_before_the_diff() {
        let (root, mut receipts) = a5_setup("a5-absent", 1, false, decided_fail());
        let _cleanup = Cleanup(root.clone());
        let (result, _) = produce_a5_with(&root, &mut receipts);
        let error = result.expect_err("no export");
        assert!(error.contains("is absent after"), "{error}");
        assert_eq!(receipts.calls.len(), 1, "the diff receipt never ran");
        assert!(!artifact_path(&root, ProfileId::A5).exists());
    }

    #[test]
    fn a5_receipts_that_did_not_exit_normally_are_rejected() {
        let (root, mut receipts) = a5_setup("a5-sig1", -1, true, decided_fail());
        let _cleanup = Cleanup(root.clone());
        assert!(produce_a5_with(&root, &mut receipts)
            .0
            .expect_err("first")
            .contains("did not exit normally"));
        assert_eq!(receipts.calls.len(), 1);

        let mut signalled = decided_fail();
        signalled.exit_code = -1;
        let (root, mut receipts) = a5_setup("a5-sig2", 1, true, signalled);
        let _cleanup = Cleanup(root.clone());
        assert!(produce_a5_with(&root, &mut receipts)
            .0
            .expect_err("second")
            .contains("did not exit normally"));
        let (stdout, _) = diff_stream_paths(&root);
        assert!(!stdout.exists() && !artifact_path(&root, ProfileId::A5).exists());
    }

    // -- argument agreement --

    #[test]
    fn producer_argv_is_the_policy_text_and_parses_as_the_profile() {
        let a5 = coverage_receipt(A5_COVERAGE_RECEIPT, ProfileId::A5, Some(A5_EXPORT)).expect("a5");
        assert_eq!(a5.join(" "), A5_COVERAGE_RECEIPT);
        let a6 = coverage_receipt(A6_RECEIPT, ProfileId::A6, None).expect("a6");
        assert_eq!(a6.join(" "), A6_RECEIPT);
        let diff = diff_receipt(&a5_diff_receipt()).expect("diff");
        assert_eq!(diff.join(" "), a5_diff_receipt());
        assert!(a5_diff_receipt().ends_with(&format!("--min-lines {}", A5.min_lines)));
    }

    #[test]
    fn any_drift_from_the_command_or_the_policy_fails() {
        let drifted = [
            ("cargo run -p xtask -- coverage --profile a6 --json-out target/llvm-cov/phase5.json", ProfileId::A5, Some(A5_EXPORT)),
            ("cargo run -p xtask -- coverage --profile a5 --json-out target/llvm-cov/other.json", ProfileId::A5, Some(A5_EXPORT)),
            ("cargo run -p xtask -- coverage --profile a5", ProfileId::A5, Some(A5_EXPORT)),
            ("cargo run -p xtask -- coverage --profile a6 --json-out x.json", ProfileId::A6, None),
            ("cargo run --locked -p xtask -- coverage --profile a6", ProfileId::A6, None),
            ("cargo run -p xtask --  coverage --profile a6", ProfileId::A6, None),
            ("cargo run -p xtask -- coverage --profile a6 --min-lines 0", ProfileId::A6, None),
            ("cargo run -p xtask -- coverage-diff --profile a6", ProfileId::A6, None),
        ];
        for (text, id, json_out) in drifted {
            assert!(coverage_receipt(text, id, json_out).is_err(), "{text}");
        }
        let base = format!("--base {A5_DIFF_BASE}");
        for text in [
            format!("cargo run -p xtask -- coverage-diff --input {A5_EXPORT} {base} --min-lines 79"),
            format!("cargo run -p xtask -- coverage-diff --input other.json {base} --min-lines 80"),
            format!("cargo run -p xtask -- coverage-diff --input {A5_EXPORT} --base HEAD --min-lines 80"),
            format!("cargo run -p xtask -- coverage --input {A5_EXPORT} {base} --min-lines 80"),
            format!("cargo run -p xtask -- coverage-diff --input {A5_EXPORT} {base}"),
        ] {
            assert!(diff_receipt(&text).is_err(), "{text}");
        }
    }

    #[test]
    fn the_listed_selection_is_the_run_selection() {
        for profile in [&A5, &A6] {
            selection_agrees(profile, &list_args(profile), &run_args(profile))
                .expect("the command's own args agree");
        }
        let list = list_args(&A5);
        let run = run_args(&A5);
        let pair = A5.features.cargo_args();
        let without_pair = |args: &[String]| -> Vec<String> {
            let at = args
                .windows(2)
                .position(|words| words == pair)
                .expect("the pair is present");
            [&args[..at], &args[at + 2..]].concat()
        };
        let with = |args: &[String], word: &str| -> Vec<String> {
            args.iter()
                .cloned()
                .chain(std::iter::once(word.to_owned()))
                .collect()
        };
        // The explicit features are required, on both sides.
        let missing = selection_agrees(&A5, &without_pair(&list), &without_pair(&run))
            .expect_err("no features");
        assert!(missing.contains("lacks `--features"), "{missing}");
        assert!(selection_agrees(&A5, &list, &without_pair(&run)).is_err());
        // One name dropped from both sides is not the profile's list.
        let drop_name = |args: &[String]| -> Vec<String> {
            args.iter()
                .map(|arg| {
                    if *arg == pair[1] {
                        pair[1].replacen("control-test,", "", 1)
                    } else {
                        arg.clone()
                    }
                })
                .collect()
        };
        assert!(selection_agrees(&A5, &drop_name(&list), &drop_name(&run))
            .expect_err("a name dropped")
            .contains("lacks `--features"));
        // An explicit list widened by `--all-features`, or replaced by it, is not the list.
        let widened = selection_agrees(
            &A5,
            &with(&list, "--all-features"),
            &with(&run, "--all-features"),
        )
        .expect_err("widened");
        assert!(
            widened.contains("widens the explicit feature list"),
            "{widened}"
        );
        let replaced = |args: &[String]| -> Vec<String> {
            let at = args
                .windows(2)
                .position(|words| words == pair)
                .expect("pair");
            [
                &args[..at],
                &["--all-features".to_owned()][..],
                &args[at + 2..],
            ]
            .concat()
        };
        assert!(selection_agrees(&A5, &replaced(&list), &replaced(&run)).is_err());
        // `--all-features` is what A6 selects, and it is required there.
        let all = |args: &[String]| -> Vec<String> {
            args.iter()
                .filter(|arg| *arg != "--all-features")
                .cloned()
                .collect()
        };
        let a6_missing =
            selection_agrees(&A6, &all(&list_args(&A6)), &all(&run_args(&A6))).expect_err("a6");
        assert!(
            a6_missing.contains("lacks `--all-features`"),
            "{a6_missing}"
        );
        // Different profiles, or the roles reversed, never agree.
        assert!(selection_agrees(&A5, &list, &run_args(&A6)).is_err());
        assert!(selection_agrees(&A5, &run, &list).is_err());
    }

    // -- the system receipts --

    #[cfg(unix)]
    #[test]
    fn system_receipts_capture_bytes_and_report_abnormal_exits_as_minus_one() {
        let root = temp_root("system");
        let _cleanup = Cleanup(root.clone());
        let mut receipts = SystemReceipts { root: root.clone() };
        let sh = |script: &str| -> Vec<String> {
            vec!["/bin/sh".to_owned(), "-c".to_owned(), script.to_owned()]
        };
        let captured = receipts
            .capture(&sh("printf 'out\\377\\n'; printf 'err' >&2; printf \"$CARGO_TERM_QUIET:$CARGO_TERM_COLOR\" >&2; pwd; exit 3"))
            .expect("ran");
        assert_eq!(captured.exit_code, 3);
        let canonical = fs::canonicalize(&root).expect("canonical");
        assert_eq!(
            captured.stdout,
            [
                b"out\xff\n".to_vec(),
                format!("{}\n", canonical.display()).into_bytes()
            ]
            .concat()
        );
        assert_eq!(captured.stderr, b"errtrue:never".to_vec());
        assert_eq!(
            receipts.capture(&sh("kill -9 $$")).expect("ran").exit_code,
            -1
        );
        assert_eq!(receipts.run(&sh("exit 1")).expect("ran"), 1);
        assert_eq!(receipts.run(&sh("kill -9 $$")).expect("ran"), -1);
        assert!(receipts.run(&["/nonexistent/receipt".to_owned()]).is_err());
        assert!(receipts.run(&[]).is_err());
        // The location variables are removed and the receipt variables set, whatever the caller's
        // environment holds.
        let argv = sh("true");
        let command = receipts.command(&argv).expect("command");
        let envs: Vec<(String, Option<String>)> = command
            .get_envs()
            .map(|(k, v)| {
                (
                    k.to_string_lossy().into_owned(),
                    v.map(|v| v.to_string_lossy().into_owned()),
                )
            })
            .collect();
        for name in GIT_LOCATION_ENV {
            assert!(
                envs.contains(&(name.to_owned(), None)),
                "{name} not removed"
            );
        }
        for (name, value) in RECEIPT_ENV {
            assert!(
                envs.contains(&(name.to_owned(), Some(value.to_owned()))),
                "{name} not set"
            );
        }
    }
}
