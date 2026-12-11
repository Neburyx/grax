//! S20-S21: `cargo xtask coverage-produce`. It takes no arguments. It refuses a dirty tree, runs the
//! A5 leg then the A6 leg, and refuses to publish if `HEAD` or the tracked status moved during the
//! legs. Then it prints the `coverage-qualify` report and one gate class per profile (division §7):
//! `pass`, `recorded miss` or `red`. The class evaluates every policy check and, for A5, the diff
//! receipt's retained streams; the ladder text is unchanged.

use std::ffi::OsString;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};

use super::producer::{self, diff_stream_paths, Produced, SystemReceipts};
use super::provenance::{Resolver, SystemResolver};
use super::report::{evaluate, render, FailKind, ProfileReport, Rung};
use super::snapshot::{artifact_path, Snapshot};
use super::{a5_policy, a6_policy, produce_args, Finding, Tag};
use crate::coverage::command::SystemRunner;
use crate::coverage::profile::{Profile, ProfileId, A5, A6};
use crate::coverage_diff::git_base::git_stdout;

/// The two producer legs; injected in tests.
pub trait Legs {
    fn a5(&mut self) -> Result<Produced, String>;
    fn a6(&mut self) -> Result<Produced, String>;
}

/// The repository identity the drift refusal compares; injected in tests.
pub trait Repo {
    fn head(&mut self) -> Result<String, String>;
    /// `git status` in porcelain form: empty when clean. Untracked (not ignored) files count only
    /// with `untracked`.
    fn status(&mut self, untracked: bool) -> Result<String, String>;
}

/// The real legs, each with its own system effects at the workspace root.
pub struct SystemLegs {
    pub root: PathBuf,
}

impl Legs for SystemLegs {
    fn a5(&mut self) -> Result<Produced, String> {
        let root = self.root.clone();
        producer::produce_a5(
            &root,
            &mut SystemRunner { root: root.clone() },
            &mut SystemResolver { root: root.clone() },
            &mut SystemReceipts { root: root.clone() },
        )
    }

    fn a6(&mut self) -> Result<Produced, String> {
        let root = self.root.clone();
        producer::produce_a6(
            &root,
            &mut SystemRunner { root: root.clone() },
            &mut SystemResolver { root: root.clone() },
            &mut SystemReceipts { root: root.clone() },
        )
    }
}

/// `git` at the workspace root, with the location variables and config injection removed.
pub struct SystemRepo {
    pub root: PathBuf,
}

impl Repo for SystemRepo {
    fn head(&mut self) -> Result<String, String> {
        git_stdout(
            &self.root,
            &["rev-parse", "--verify", "--end-of-options", "HEAD^{commit}"],
        )
        .map(|text| text.trim().to_owned())
    }

    fn status(&mut self, untracked: bool) -> Result<String, String> {
        git_stdout(
            &self.root,
            &[
                "status",
                "--porcelain=v1",
                "-z",
                if untracked {
                    "--untracked-files=all"
                } else {
                    "--untracked-files=no"
                },
                "--ignore-submodules=none",
            ],
        )
    }
}

/// The gate class of one profile (division §7).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Class {
    Pass,
    RecordedMiss,
    Red,
}

impl Class {
    pub fn name(&self) -> &'static str {
        match self {
            Self::Pass => "pass",
            Self::RecordedMiss => "recorded miss",
            Self::Red => "red",
        }
    }
}

/// A class with every reason that led to it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Classification {
    pub class: Class,
    pub reasons: Vec<Finding>,
}

fn red(why: impl Into<String>) -> Classification {
    Classification {
        class: Class::Red,
        reasons: vec![Finding {
            tag: Tag::Defect,
            why: why.into(),
        }],
    }
}

fn read_stream(path: &Path) -> Result<Vec<u8>, String> {
    fs::read(path).map_err(|error| format!("cannot read {}: {error}", path.display()))
}

/// The A5 diff receipt's retained streams agree with its exit code: exit 0 is a decided `PASS`,
/// exit 1 a decided `FAIL`, each with an empty stderr. An `ERROR` (any stderr), a missing stream or
/// any other exit is inconsistent, and red even when the line floor also missed.
fn diff_streams_consistent(root: &Path, exit_code: i32) -> Result<(), String> {
    let (stdout_path, stderr_path) = diff_stream_paths(root);
    let stdout = read_stream(&stdout_path)?;
    let stderr = read_stream(&stderr_path)?;
    if !stderr.is_empty() {
        return Err(format!(
            "the changed-line receipt wrote to stderr: {}",
            String::from_utf8_lossy(&stderr)
                .lines()
                .next()
                .unwrap_or("")
        ));
    }
    let text = String::from_utf8_lossy(&stdout);
    let last = text.lines().last().unwrap_or("");
    let expected = match exit_code {
        0 => "coverage-diff: PASS",
        1 => "coverage-diff: FAIL",
        other => return Err(format!("the changed-line receipt exited {other}")),
    };
    if last == expected {
        Ok(())
    } else {
        Err(format!(
            "the changed-line receipt exited {exit_code} but its stdout ends `{last}`, not `{expected}`"
        ))
    }
}

/// Division §7: anything but a current artifact judged by its policy is red; any defect is red;
/// A5's retained streams must agree with its diff receipt; a failure made only of misses is a
/// recorded miss; no failing check is a pass.
pub fn classify(root: &Path, profile: &Profile, report: &ProfileReport) -> Classification {
    match &report.rung {
        Rung::Pass | Rung::Fail(FailKind::Policy, _) => {}
        other => return red(format!("qualified {other}")),
    }
    let artifact = match Snapshot::load(&artifact_path(root, profile.id)) {
        Snapshot::Loaded(artifact) => artifact,
        other => {
            return red(format!(
                "the artifact changed after qualification: {other:?}"
            ))
        }
    };
    let findings = match profile.id {
        ProfileId::A5 => a5_policy::checks(&artifact),
        ProfileId::A6 => a6_policy::checks(&artifact),
    };
    let mut reasons = findings.clone();
    let mut defective = findings.iter().any(|finding| finding.tag == Tag::Defect);
    if profile.id == ProfileId::A5 {
        if let Some(diff) = artifact.receipts.get(1) {
            if let Err(why) = diff_streams_consistent(root, diff.exit_code) {
                reasons.push(Finding {
                    tag: Tag::Defect,
                    why,
                });
                defective = true;
            }
        }
    }
    let class = match (&report.rung, findings.is_empty(), defective) {
        (_, _, true) => Class::Red,
        (Rung::Pass, true, false) => Class::Pass,
        (Rung::Fail(..), false, false) => Class::RecordedMiss,
        // The ladder and the checks disagree: never trusted.
        (rung, _, false) => {
            reasons.push(Finding {
                tag: Tag::Defect,
                why: format!("the ladder says {rung} but the checks found {findings:?}"),
            });
            Class::Red
        }
    };
    Classification { class, reasons }
}

pub fn render_class(profile: &Profile, classification: &Classification) -> Vec<String> {
    let name = profile.id.name();
    std::iter::once(format!(
        "coverage-produce {name}: class {}",
        classification.class.name()
    ))
    .chain(classification.reasons.iter().map(|finding| {
        format!(
            "coverage-produce {name}: {} {}",
            finding.tag.name(),
            finding.why.lines().collect::<Vec<_>>().join(" | ")
        )
    }))
    .collect()
}

fn remove_if_present(path: &Path) -> io::Result<()> {
    match fs::remove_file(path) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        other => other,
    }
}

/// The files the legs publish; removed when the run drifted. The intermediate exports (the A5
/// `--json-out` export and the A6 byproduct) are deliberately not among them: no qualifier reads
/// them, and each producer clears its own before its next run.
fn published(root: &Path) -> Vec<PathBuf> {
    let (stdout, stderr) = diff_stream_paths(root);
    vec![
        artifact_path(root, ProfileId::A5),
        stdout,
        stderr,
        artifact_path(root, ProfileId::A6),
    ]
}

/// Exit 0 when neither profile is red, 1 otherwise (or on a refusal), 2 on any argument.
pub fn execute(
    root: &Path,
    args: &[OsString],
    legs: &mut dyn Legs,
    repo: &mut dyn Repo,
    resolver: &mut dyn Resolver,
) -> (i32, Vec<String>, Vec<String>) {
    if let Err(error) = produce_args::parse(args) {
        return (2, Vec::new(), vec![format!("coverage-produce: {error}")]);
    }
    let refused = |why: String| {
        (
            1,
            Vec::new(),
            vec![format!("coverage-produce: refused: {why}")],
        )
    };
    // Dirty at the start means any change, untracked files included: they could be compiled.
    let before = match (repo.head(), repo.status(true)) {
        (Ok(head), Ok(status)) => (head, status),
        (Err(why), _) | (_, Err(why)) => {
            return refused(format!("cannot read the repository: {why}"))
        }
    };
    if !before.1.is_empty() {
        return refused(format!(
            "the tree is dirty at the start: {}",
            before.1.replace('\0', " ")
        ));
    }

    let mut err = Vec::new();
    // A5 first, then A6; a failed leg publishes nothing and its profile qualifies MISSING (red).
    let results = [("a5", legs.a5()), ("a6", legs.a6())];
    for (name, result) in results {
        if let Err(why) = result {
            err.push(format!("coverage-produce {name}: leg failed: {why}"));
        }
    }

    // The legs write only ignored paths, so after them the status, untracked files included,
    // must still be empty: a new untracked test or source file could have entered the measurement.
    let after = (repo.head(), repo.status(true));
    let drift = match &after {
        (Ok(head), Ok(status)) if *head == before.0 && *status == before.1 => None,
        (Ok(head), Ok(status)) => Some(format!(
            "HEAD {} -> {head}, status `{}` -> `{}`",
            before.0,
            before.1.replace('\0', " "),
            status.replace('\0', " ")
        )),
        (Err(why), _) | (_, Err(why)) => Some(format!("cannot re-read the repository: {why}")),
    };
    if let Some(why) = drift {
        for path in published(root) {
            if let Err(error) = remove_if_present(&path) {
                err.push(format!(
                    "coverage-produce: and cannot remove {}: {error}",
                    path.display()
                ));
            }
        }
        err.push(format!(
            "coverage-produce: refused to publish: the repository moved during the run ({why})"
        ));
        return (1, Vec::new(), err);
    }

    let mut out = Vec::new();
    let mut any_red = false;
    let reports = [&A5, &A6].map(|profile| (profile, evaluate(resolver, root, profile)));
    for (_, report) in &reports {
        out.extend(render(report));
    }
    for (profile, report) in &reports {
        let classification = classify(root, profile, report);
        any_red |= classification.class == Class::Red;
        out.extend(render_class(profile, &classification));
    }
    (i32::from(any_red), out, err)
}

pub fn run(args: &[OsString]) -> i32 {
    let root = crate::feature_policy::workspace_root();
    let (code, out, err) = execute(
        &root,
        args,
        &mut SystemLegs { root: root.clone() },
        &mut SystemRepo { root: root.clone() },
        &mut SystemResolver { root: root.clone() },
    );
    for line in out {
        println!("{line}");
    }
    for line in err {
        eprintln!("{line}");
    }
    code
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::coverage_diff::test_repo::TempRepo;
    use crate::coverage_qualifier::a5_policy::a5_diff_receipt;
    use crate::coverage_qualifier::artifact::{encode, Artifact, Measurements, Receipt};
    use crate::coverage_qualifier::report::tests::{passing, publish, temp_root, FakeResolver};

    const FAIL_STDOUT: &str = "coverage-diff: base x; head y\ncoverage-diff: FAIL\n";
    const PASS_STDOUT: &str = "coverage-diff: base x; head y\ncoverage-diff: PASS\n";

    fn write_streams(root: &Path, stdout: &str, stderr: &str) {
        let (out, err) = diff_stream_paths(root);
        fs::create_dir_all(out.parent().expect("parent")).expect("dir");
        fs::write(out, stdout).expect("stdout");
        fs::write(err, stderr).expect("stderr");
    }

    /// A5 at `covered`/100 lines, with the coverage receipt's exit agreeing with the floor.
    fn a5(covered: u64, diff_exit: i32) -> Artifact {
        let mut run = passing(&A5);
        run.measurements.lines_covered = covered;
        run.receipts[0].exit_code = i32::from(covered < 80);
        run.receipts[1].exit_code = diff_exit;
        run
    }

    /// A6 with `uncovered` lines of 100 and 4/4 branches.
    fn a6(uncovered: u64) -> Artifact {
        let mut run = passing(&A6);
        run.measurements.lines_covered = 100 - uncovered;
        run.receipts[0].exit_code = i32::from(uncovered > 0);
        run
    }

    fn class_of(
        tag: &str,
        profile: &Profile,
        artifact: &Artifact,
        streams: Option<(&str, &str)>,
    ) -> Classification {
        let root = temp_root(&format!("class-{tag}"));
        publish(&root, profile.id, &encode(artifact));
        if let Some((stdout, stderr)) = streams {
            write_streams(&root, stdout, stderr);
        }
        let report = evaluate(&mut FakeResolver::good(), &root, profile);
        let classification = classify(&root, profile, &report);
        let _ = fs::remove_dir_all(&root);
        classification
    }

    fn reasons(classification: &Classification) -> Vec<(Tag, &str)> {
        classification
            .reasons
            .iter()
            .map(|finding| (finding.tag, finding.why.as_str()))
            .collect()
    }

    #[test]
    fn a5_classes() {
        let pass = Some((PASS_STDOUT, ""));
        let fail = Some((FAIL_STDOUT, ""));
        let cases = [
            ("a5-pass", a5(90, 0), pass, Class::Pass),
            ("a5-floor", a5(50, 0), pass, Class::RecordedMiss),
            ("a5-diff-fail", a5(90, 1), fail, Class::RecordedMiss),
            ("a5-both", a5(50, 1), fail, Class::RecordedMiss),
            // A line-floor miss must not mask a diff ERROR.
            (
                "a5-floor-masks-error",
                a5(50, 1),
                Some(("", "coverage-diff: ERROR: no export\n")),
                Class::Red,
            ),
            ("a5-streams-missing", a5(50, 1), None, Class::Red),
            ("a5-streams-disagree", a5(90, 1), pass, Class::Red),
            ("a5-diff-exit-2", a5(50, 2), fail, Class::Red),
            ("a5-incomplete", a5(50, -1), fail, Class::Red),
            (
                "a5-no-representative",
                {
                    let mut run = a5(50, 1);
                    run.selected_tests.clear();
                    run
                },
                fail,
                Class::Red,
            ),
        ];
        for (tag, artifact, streams, class) in cases {
            let got = class_of(tag, &A5, &artifact, streams);
            assert_eq!(got.class, class, "{tag}: {:?}", got.reasons);
            if tag == "a5-floor-masks-error" {
                assert_eq!(
                    reasons(&got),
                    [
                        (Tag::Miss, "lines 50/100 are below the 80% floor"),
                        (Tag::Miss, "the changed-line receipt exited 1"),
                        (
                            Tag::Defect,
                            "the changed-line receipt wrote to stderr: coverage-diff: ERROR: no export"
                        ),
                    ]
                );
            }
        }
    }

    #[test]
    fn a5_red_for_receipts_baseline_thresholds_and_exit() {
        let fail = Some((FAIL_STDOUT, ""));
        let mut wrong_order = a5(50, 1);
        wrong_order.receipts.reverse();
        let mut wrong_baseline = a5(50, 1);
        wrong_baseline.baseline = "HEAD".to_owned();
        let mut wrong_thresholds = a5(50, 1);
        wrong_thresholds.thresholds.min_lines = 70;
        let mut exit_disagrees = a5(50, 1);
        exit_disagrees.receipts[0].exit_code = 0;
        let mut short = a5(50, 1);
        short.receipts.pop();
        for (tag, artifact) in [
            ("order", wrong_order),
            ("baseline", wrong_baseline),
            ("thresholds", wrong_thresholds),
            ("exit", exit_disagrees),
            ("count", short),
        ] {
            let got = class_of(&format!("a5-red-{tag}"), &A5, &artifact, fail);
            assert_eq!(got.class, Class::Red, "{tag}: {:?}", got.reasons);
        }
    }

    #[test]
    fn a6_classes() {
        let mut no_budget = a6(20);
        no_budget.thresholds.max_uncovered_lines = None;
        no_budget.thresholds.max_uncovered_branches = None;
        let mut exit_disagrees = a6(20);
        exit_disagrees.receipts[0].exit_code = 0;
        let mut wrong_receipt = a6(0);
        wrong_receipt.receipts[0].command =
            "cargo run -p xtask -- coverage --profile a5".to_owned();
        let mut baseline = a6(0);
        baseline.baseline = "HEAD".to_owned();
        let mut totals = a6(0);
        totals.measurements.lines_covered = 101;
        let mut partial_budget = a6(20);
        partial_budget.thresholds.max_uncovered_branches = None;
        let mut incomplete = a6(20);
        incomplete.receipts[0].exit_code = -1;
        for (tag, artifact, class) in [
            ("a6-pass", a6(0), Class::Pass),
            ("a6-within", a6(13), Class::Pass),
            ("a6-over", a6(14), Class::RecordedMiss),
            ("a6-legacy", no_budget, Class::RecordedMiss),
            ("a6-partial-budget", partial_budget, Class::Red),
            ("a6-exit", exit_disagrees, Class::Red),
            ("a6-receipt", wrong_receipt, Class::Red),
            ("a6-baseline", baseline, Class::Red),
            ("a6-totals", totals, Class::Red),
            ("a6-incomplete", incomplete, Class::Red),
        ] {
            let got = class_of(tag, &A6, &artifact, None);
            assert_eq!(got.class, class, "{tag}: {:?}", got.reasons);
        }
    }

    #[test]
    fn missing_stale_and_unavailable_are_red() {
        for profile in [&A5, &A6] {
            let root = temp_root(&format!("ladder-red-{}", profile.id.name()));
            let missing = evaluate(&mut FakeResolver::good(), &root, profile);
            assert_eq!(classify(&root, profile, &missing).class, Class::Red);
            let mut stale = passing(profile);
            stale.source_commit = "0".repeat(40);
            publish(&root, profile.id, &encode(&stale));
            write_streams(&root, PASS_STDOUT, "");
            let report = evaluate(&mut FakeResolver::good(), &root, profile);
            assert_eq!(classify(&root, profile, &report).class, Class::Red);
            let mut resolver = FakeResolver::good();
            resolver.head = Err("no repository".to_owned());
            let report = evaluate(&mut resolver, &root, profile);
            assert_eq!(classify(&root, profile, &report).class, Class::Red);
            let _ = fs::remove_dir_all(&root);
        }
    }

    /// Each finding, in order, has the tag and a distinctive part of its reason.
    fn assert_tagged(findings: &[Finding], expected: &[(Tag, &str)]) {
        assert_eq!(findings.len(), expected.len(), "{findings:#?}");
        for (finding, (tag, needle)) in findings.iter().zip(expected) {
            assert!(
                finding.tag == *tag && finding.why.contains(needle),
                "{finding:?} is not {tag:?} `{needle}`"
            );
        }
    }

    #[test]
    fn every_failing_check_is_tagged() {
        use Tag::{Defect, Miss};
        // One artifact failing every A5 check at once: each one is reported, not only the first.
        let mut a5_all = a5(50, 1);
        a5_all.baseline = "HEAD".to_owned();
        a5_all.thresholds.min_lines = 70;
        a5_all.selected_tests.clear();
        a5_all.receipts[0].exit_code = 0;
        assert_tagged(
            &a5_policy::checks(&a5_all),
            &[
                (Defect, "baseline `HEAD`"),
                (Defect, "thresholds"),
                (Miss, "lines 50/100 are below the 80% floor"),
                (Defect, "representative test"),
                (
                    Defect,
                    "coverage receipt exited 0 but the recomputed raw verdict implies 1",
                ),
                (Miss, "changed-line receipt exited 1"),
            ],
        );
        let mut a5_receipts = a5(90, 0);
        a5_receipts.receipts.push(Receipt {
            command: a5_diff_receipt(),
            exit_code: -1,
        });
        assert_tagged(
            &a5_policy::checks(&a5_receipts),
            &[
                (Defect, "are not exactly"),
                (Defect, "did not exit normally"),
            ],
        );
        let mut a5_diff_2 = a5(90, 2);
        a5_diff_2.receipts[0].exit_code = 1;
        assert_tagged(
            &a5_policy::checks(&a5_diff_2),
            &[
                (
                    Defect,
                    "coverage receipt exited 1 but the recomputed raw verdict implies 0",
                ),
                (Defect, "changed-line receipt exited 2"),
            ],
        );
        let mut a5_bad_totals = a5(90, 0);
        a5_bad_totals.measurements.lines_covered = 101;
        assert_tagged(
            &a5_policy::checks(&a5_bad_totals),
            &[(Defect, "invalid measurements")],
        );
        assert!(a5_policy::checks(&a5(90, 0)).is_empty());

        let mut a6_all = a6(20);
        a6_all.receipts.push(Receipt {
            command: A6_RECEIPT_TEXT.to_owned(),
            exit_code: -1,
        });
        a6_all.thresholds.min_lines = 99;
        a6_all.thresholds.max_uncovered_branches = None;
        a6_all.baseline = "HEAD".to_owned();
        // The budget miss is still reported beside the defects.
        assert_tagged(
            &a6_policy::checks(&a6_all),
            &[
                (Defect, "are not exactly"),
                (Defect, "did not exit normally"),
                (Defect, "thresholds"),
                (Defect, "partial budget"),
                (Defect, "baseline `HEAD` must be empty"),
                (
                    Miss,
                    "20 uncovered lines and 0 uncovered branches are outside the budget",
                ),
            ],
        );
        let mut a6_measured = a6(20);
        a6_measured.receipts[0].exit_code = 0;
        assert_tagged(
            &a6_policy::checks(&a6_measured),
            &[
                (
                    Defect,
                    "receipt exited 0 but the recomputed raw verdict implies 1",
                ),
                (Miss, "outside the budget"),
            ],
        );
        let mut a6_bad_totals = a6(0);
        a6_bad_totals.measurements = Measurements {
            lines_covered: 2,
            lines_total: 1,
            branches_covered: 0,
            branches_total: 0,
        };
        assert_tagged(
            &a6_policy::checks(&a6_bad_totals),
            &[(Defect, "invalid measurements")],
        );
        assert!(a6_policy::checks(&a6(13)).is_empty());
    }

    const A6_RECEIPT_TEXT: &str = super::super::a6_policy::A6_RECEIPT;

    /// Legs that publish fixed artifacts, logging the order and optionally running a hook.
    struct FakeLegs<'a> {
        root: PathBuf,
        log: Vec<&'static str>,
        a5: Result<Artifact, String>,
        a6: Result<Artifact, String>,
        streams: (&'static str, &'static str),
        hook: Option<Box<dyn FnMut() + 'a>>,
    }

    impl FakeLegs<'_> {
        fn new(root: &Path) -> Self {
            Self {
                root: root.to_path_buf(),
                log: Vec::new(),
                a5: Ok(a5(90, 0)),
                a6: Ok(a6(0)),
                streams: (PASS_STDOUT, ""),
                hook: None,
            }
        }
    }

    impl Legs for FakeLegs<'_> {
        fn a5(&mut self) -> Result<Produced, String> {
            self.log.push("a5");
            let artifact = self.a5.clone()?;
            publish(&self.root, ProfileId::A5, &encode(&artifact));
            write_streams(&self.root, self.streams.0, self.streams.1);
            Ok(Produced {
                artifact,
                path: artifact_path(&self.root, ProfileId::A5),
            })
        }

        fn a6(&mut self) -> Result<Produced, String> {
            self.log.push("a6");
            if let Some(hook) = self.hook.as_mut() {
                hook();
            }
            let artifact = self.a6.clone()?;
            publish(&self.root, ProfileId::A6, &encode(&artifact));
            Ok(Produced {
                artifact,
                path: artifact_path(&self.root, ProfileId::A6),
            })
        }
    }

    /// A repository whose answers are scripted per call.
    struct FakeRepo {
        heads: Vec<Result<String, String>>,
        statuses: Vec<Result<String, String>>,
        calls: usize,
    }

    impl FakeRepo {
        fn clean() -> Self {
            Self {
                heads: vec![Ok("h".to_owned()), Ok("h".to_owned())],
                statuses: vec![Ok(String::new()), Ok(String::new())],
                calls: 0,
            }
        }
    }

    impl Repo for FakeRepo {
        fn head(&mut self) -> Result<String, String> {
            self.calls += 1;
            self.heads.remove(0)
        }
        fn status(&mut self, _untracked: bool) -> Result<String, String> {
            self.calls += 1;
            self.statuses.remove(0)
        }
    }

    fn produce(
        root: &Path,
        args: &[&str],
        legs: &mut dyn Legs,
        repo: &mut dyn Repo,
    ) -> (i32, Vec<String>, Vec<String>) {
        let args: Vec<OsString> = args.iter().map(OsString::from).collect();
        execute(root, &args, legs, repo, &mut FakeResolver::good())
    }

    #[test]
    fn any_argument_is_refused_before_any_io() {
        let root = temp_root("produce-args");
        for args in [&["--profile"][..], &["a5"], &[""]] {
            let mut legs = FakeLegs::new(&root);
            let mut repo = FakeRepo::clean();
            let (code, out, err) = produce(&root, args, &mut legs, &mut repo);
            assert_eq!((code, out.len(), err.len()), (2, 0, 1), "{args:?}");
            assert!(err[0].starts_with("coverage-produce: takes no arguments"));
            assert!(legs.log.is_empty());
            assert_eq!(repo.calls, 0);
        }
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn runs_a5_then_a6_then_reports_and_classifies() {
        let root = temp_root("produce-order");
        let mut legs = FakeLegs::new(&root);
        legs.a5 = Ok(a5(50, 1));
        legs.a6 = Ok(a6(13));
        legs.streams = (FAIL_STDOUT, "");
        let (code, out, err) = produce(&root, &[], &mut legs, &mut FakeRepo::clean());
        assert_eq!(legs.log, ["a5", "a6"]);
        assert_eq!(code, 0, "{out:#?} {err:#?}");
        assert!(err.is_empty(), "{err:?}");
        // The coverage-qualify report, unchanged, then one class per profile.
        let report: Vec<_> = [&A5, &A6]
            .iter()
            .flat_map(|profile| render(&evaluate(&mut FakeResolver::good(), &root, profile)))
            .collect();
        assert_eq!(out[..report.len()], report[..]);
        let classes: Vec<_> = out
            .iter()
            .filter(|line| line.contains(": class "))
            .cloned()
            .collect();
        assert_eq!(
            classes,
            [
                "coverage-produce a5: class recorded miss",
                "coverage-produce a6: class pass"
            ]
        );
        assert!(out.contains(
            &"coverage-produce a5: miss lines 50/100 are below the 80% floor".to_owned()
        ));
        assert!(
            out.contains(&"coverage-produce a5: miss the changed-line receipt exited 1".to_owned())
        );
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn a_red_profile_or_failed_leg_exits_1() {
        let root = temp_root("produce-red");
        let mut legs = FakeLegs::new(&root);
        legs.a5 = Err("nextest list failed".to_owned());
        let (code, out, err) = produce(&root, &[], &mut legs, &mut FakeRepo::clean());
        assert_eq!(
            legs.log,
            ["a5", "a6"],
            "A6 still runs after a failed A5 leg"
        );
        assert_eq!(code, 1);
        assert_eq!(
            err,
            ["coverage-produce a5: leg failed: nextest list failed"]
        );
        assert!(out.contains(&"coverage-produce a5: class red".to_owned()));
        assert!(out.contains(&"coverage-produce a6: class pass".to_owned()));
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn unreadable_or_dirty_repository_refuses_before_the_legs() {
        let root = temp_root("produce-dirty");
        let mut dirty = FakeRepo::clean();
        dirty.statuses[0] = Ok("?? new.rs\0".to_owned());
        let mut unreadable = FakeRepo::clean();
        unreadable.heads[0] = Err("not a repository".to_owned());
        for (mut repo, needle) in [
            (dirty, "dirty at the start: ?? new.rs"),
            (unreadable, "not a repository"),
        ] {
            let mut legs = FakeLegs::new(&root);
            let (code, out, err) = produce(&root, &[], &mut legs, &mut repo);
            assert_eq!((code, out.len()), (1, 0));
            assert!(
                err[0].starts_with("coverage-produce: refused: ") && err[0].contains(needle),
                "{err:?}"
            );
            assert!(legs.log.is_empty());
        }
        let _ = fs::remove_dir_all(&root);
    }

    fn assert_refused(
        root: &Path,
        (code, out, err): (i32, Vec<String>, Vec<String>),
        needle: &str,
    ) {
        assert_eq!((code, out.len()), (1, 0), "{err:?}");
        let last = err.last().expect("a refusal");
        assert!(
            last.starts_with("coverage-produce: refused to publish: ") && last.contains(needle),
            "{err:?}"
        );
        for path in published(root) {
            assert!(!path.exists(), "{} survived", path.display());
        }
    }

    #[test]
    fn drift_during_the_legs_refuses_and_unpublishes() {
        let root = temp_root("produce-drift");
        let mut moved = FakeRepo::clean();
        moved.heads[1] = Ok("g".to_owned());
        let mut touched = FakeRepo::clean();
        touched.statuses[1] = Ok(" M src/lib.rs\0".to_owned());
        let mut lost = FakeRepo::clean();
        lost.statuses[1] = Err("index locked".to_owned());
        for (mut repo, needle) in [
            (moved, "HEAD h -> g"),
            (touched, " M src/lib.rs"),
            (lost, "cannot re-read the repository: index locked"),
        ] {
            let mut legs = FakeLegs::new(&root);
            let result = produce(&root, &[], &mut legs, &mut repo);
            assert_refused(&root, result, needle);
        }
        let _ = fs::remove_dir_all(&root);
    }

    /// S21 against a real repository mutated by the A6 leg; the artifacts live under the ignored
    /// `target/`, so publishing them is not itself drift.
    #[test]
    fn a_real_repository_mutated_during_the_run_is_refused() {
        let repo = TempRepo::new("produce-drift");
        repo.write(".gitignore", "target/\n");
        repo.write("src/lib.rs", "pub fn f() {}\n");
        repo.commit("base");
        let root = repo.path().to_path_buf();

        // A clean run publishes.
        let mut legs = FakeLegs::new(&root);
        let (code, _, err) = produce(
            &root,
            &[],
            &mut legs,
            &mut SystemRepo { root: root.clone() },
        );
        assert_eq!(code, 0, "{err:?}");
        assert!(artifact_path(&root, ProfileId::A6).exists());

        // An untracked file at the start is dirty.
        repo.write("src/new.rs", "\n");
        let mut legs = FakeLegs::new(&root);
        let (code, _, err) = produce(
            &root,
            &[],
            &mut legs,
            &mut SystemRepo { root: root.clone() },
        );
        assert_eq!(code, 1);
        assert!(err[0].contains("dirty at the start"), "{err:?}");
        assert!(legs.log.is_empty());
        fs::remove_file(root.join("src/new.rs")).expect("remove");

        // A tracked edit during the legs.
        let mut legs = FakeLegs::new(&root);
        legs.hook = Some(Box::new(|| repo.write("src/lib.rs", "pub fn g() {}\n")));
        let result = produce(
            &root,
            &[],
            &mut legs,
            &mut SystemRepo { root: root.clone() },
        );
        assert_refused(&root, result, "src/lib.rs");
        repo.git(&["checkout", "--", "src/lib.rs"]);

        // An untracked file during the legs, such as a test cargo would discover.
        let mut legs = FakeLegs::new(&root);
        legs.hook = Some(Box::new(|| repo.write("tests/new.rs", "\n")));
        let result = produce(
            &root,
            &[],
            &mut legs,
            &mut SystemRepo { root: root.clone() },
        );
        assert_refused(&root, result, "tests/new.rs");
        fs::remove_dir_all(root.join("tests")).expect("remove");

        // A commit during the legs.
        let mut legs = FakeLegs::new(&root);
        legs.hook = Some(Box::new(|| {
            repo.commit("moved");
        }));
        let result = produce(
            &root,
            &[],
            &mut legs,
            &mut SystemRepo { root: root.clone() },
        );
        assert_refused(&root, result, "HEAD ");
    }
}
