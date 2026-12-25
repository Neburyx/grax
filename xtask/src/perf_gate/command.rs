//! `cargo xtask perf-gate`: the command.
//!
//! The arguments are parsed first, before any I/O; a usage error exits 2. The repository root is then
//! `git rev-parse --show-toplevel` from the current directory, and every path is resolved against it.
//! Form B (`--r10`) compares two report directories (`r10`): a completed comparison prints its report
//! on stdout and exits 0 when every metric is within tolerance, 1 on a regression beyond it; an
//! unavailable baseline, missing evidence or a provenance (workload identity) mismatch is one
//! `perf-gate r10: …` line on stderr and exit 1.
//! Form A runs the hard-floor pipeline in the division's order:
//!
//! 1. sidecar ingress (`target/phase5-evidence/<name>.json`);
//! 2. coherence; 3. the requested index; 4. latency integrity of the requested latency witnesses;
//! 5. witness metadata; 6. provenance agreement; 7. freshness against `HEAD`;
//! 8. the contract table; 9. binding; 10. decisions, matrix and policy; 11. the report.
//!
//! A stage that fails prints exactly one stable diagnostic line, `perf-gate <stage>: <why>`, on stderr
//! and exits 1, with nothing on stdout. A completed run prints the report on stdout and exits 0 when
//! the `require-adr-amendment` policy allows it, 1 when it is blocked. The command runs no benchmark;
//! its only subprocess is git.

use std::ffi::OsString;
use std::path::{Path, PathBuf};

use super::args::{self, HardFloor, HardFloorArgs, Invocation};
use super::evidence::{EvidenceKind, Observation};
use super::evidence_index::RequestedEvidence;
use super::report::{Report, ReportContext};
use super::{
    baseline, baseline_freshness, contract_table, evidence_coherence, evidence_index,
    floor_binding, latency_percentile, matrix, provenance_agreement, r10, report, witness_metadata,
};
use crate::coverage_diff::git_base::git_stdout;

/// The command's usage text.
pub const USAGE: &str = "usage: cargo xtask perf-gate --baseline p5 --contract <path> \
     --hard-floors <HF-1,...> --on-miss require-adr-amendment | perf-gate --r10 --before <dir> --after <dir>";

/// The first line of every report: what the reports compared do not say.
const NOTE: &str =
    "The output names no storage engine and is not for comparisons or published figures.";

/// What one invocation printed and how it exited.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Outcome {
    pub code: i32,
    pub stdout: String,
    pub stderr: String,
}

impl Outcome {
    fn failed(stage: &str, why: impl std::fmt::Display) -> Outcome {
        Outcome {
            code: 1,
            stdout: String::new(),
            stderr: format!("perf-gate {stage}: {why}\n"),
        }
    }

    fn usage(why: impl std::fmt::Display) -> Outcome {
        Outcome {
            code: 2,
            stdout: String::new(),
            stderr: format!("perf-gate: {why}\n{USAGE}\n"),
        }
    }
}

/// The repository root containing `cwd`.
fn repository_root(cwd: &Path) -> Result<PathBuf, String> {
    let text = git_stdout(cwd, &["rev-parse", "--show-toplevel"])?;
    let root = text.trim_end_matches(['\n', '\r']);
    if root.is_empty() {
        return Err("git printed no top-level directory".to_owned());
    }
    Ok(PathBuf::from(root))
}

/// The requested witnesses' metadata, in contract order.
fn witnesses<'a>(
    requested: &RequestedEvidence<'a>,
) -> Vec<(HardFloor, &'a super::evidence::ReproducibilityMetadata)> {
    requested
        .entries()
        .iter()
        .map(|(floor, observation)| (*floor, &observation.metadata))
        .collect()
}

fn hard_floors(root: &Path, args: &HardFloorArgs) -> Outcome {
    let bundle: Vec<Observation> = match baseline::load(root, &args.baseline) {
        Ok(bundle) => bundle,
        Err(error) => return Outcome::failed("sidecar", error),
    };
    if let Err(error) = evidence_coherence::check(&bundle, &args.hard_floors) {
        return Outcome::failed("coherence", error);
    }
    let requested = match evidence_index::index(&bundle, &args.hard_floors) {
        Ok(requested) => requested,
        Err(error) => return Outcome::failed("index", error),
    };
    for (floor, observation) in requested.entries() {
        if let EvidenceKind::Latency(latency) = &observation.evidence.kind {
            if let Err(error) = latency_percentile::check(*floor, latency) {
                return Outcome::failed("latency", error);
            }
        }
    }
    let witnesses = witnesses(&requested);
    for (floor, metadata) in &witnesses {
        if let Err(error) = witness_metadata::check(*floor, metadata) {
            return Outcome::failed("metadata", error);
        }
    }
    if let Err(error) = provenance_agreement::check(&witnesses) {
        return Outcome::failed("provenance", error);
    }
    // Agreement has made every requested witness's commit the same, and the arguments and the index
    // make the list non-empty, so this branch is unreachable; it fails closed rather than panicking.
    let Some((_, first)) = witnesses.first() else {
        return Outcome::failed("index", "no hard floor requested");
    };
    let commit_id = first.commit_id.clone();
    if let Err(error) = baseline_freshness::check(root, &commit_id) {
        return Outcome::failed("freshness", error);
    }
    let table = match contract_table::load(root, &args.contract, &args.hard_floors) {
        Ok(table) => table,
        Err(error) => return Outcome::failed("contract", error),
    };
    let bound = match floor_binding::bind(&requested, &table) {
        Ok(bound) => bound,
        Err(error) => return Outcome::failed("binding", error),
    };
    let report = Report::new(
        ReportContext {
            baseline: args.baseline.clone(),
            contract: args.contract.clone(),
            commit_id,
        },
        matrix::build(&bound),
    );
    match report::render(&report) {
        Ok(text) => Outcome {
            code: if report.allowed { 0 } else { 1 },
            stdout: format!("{NOTE}\n{text}"),
            stderr: String::new(),
        },
        Err(error) => Outcome::failed("report", error),
    }
}

/// Form B: compare the two report directories; exit 0 only when every metric is within tolerance.
fn r10_comparison(root: &Path, before: &str, after: &str) -> Outcome {
    match r10::compare(root, before, after) {
        Ok(comparison) => Outcome {
            code: if comparison.passed() { 0 } else { 1 },
            stdout: format!("{NOTE}\n{}", comparison.render(before, after)),
            stderr: String::new(),
        },
        Err(error) => Outcome::failed("r10", error),
    }
}

/// Run one invocation from `cwd`.
pub fn execute(cwd: &Path, args: &[OsString]) -> Outcome {
    let mut strings = Vec::new();
    for arg in args {
        match arg.to_str() {
            Some(text) => strings.push(text.to_owned()),
            None => return Outcome::usage(format!("argument {arg:?} is not UTF-8")),
        }
    }
    let invocation = match args::parse(&strings) {
        Ok(invocation) => invocation,
        Err(error) => return Outcome::usage(error),
    };
    let root = match repository_root(cwd) {
        Ok(root) => root,
        Err(why) => return Outcome::failed("root", format!("{why:?}")),
    };
    match invocation {
        Invocation::HardFloors(args) => hard_floors(&root, &args),
        Invocation::R10(args) => r10_comparison(&root, &args.before, &args.after),
    }
}

/// The executable entry point: run from the current directory and print the outcome.
pub fn run(args: &[OsString]) -> i32 {
    let outcome = match std::env::current_dir() {
        Ok(cwd) => execute(&cwd, args),
        Err(error) => Outcome::failed("root", format!("{:?}", error.to_string())),
    };
    print!("{}", outcome.stdout);
    eprint!("{}", outcome.stderr);
    outcome.code
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::coverage_diff::test_repo::TempRepo;
    use crate::feature_policy::workspace_root;
    use crate::perf_gate::baseline::{fixtures, sidecar_path};
    use serde_json::{json, Value};

    /// A temp git repository with the real contract committed at `spec/perf-contract.md`.
    pub(crate) struct Fixture {
        pub repo: TempRepo,
        pub head: String,
    }

    impl Fixture {
        pub(crate) fn new(tag: &str) -> Fixture {
            let repo = TempRepo::new(&format!("perf-gate-command-{tag}"));
            let spec = std::fs::read_to_string(workspace_root().join("spec/perf-contract.md"))
                .expect("the real contract");
            std::fs::create_dir_all(repo.root.join("spec")).expect("spec dir");
            std::fs::write(repo.root.join("spec/perf-contract.md"), spec).expect("write");
            repo.git(&["add", "spec/perf-contract.md"]);
            repo.git(&["commit", "-q", "-m", "contract"]);
            let head = repo.git(&["rev-parse", "HEAD"]).trim().to_owned();
            Fixture { repo, head }
        }

        pub(crate) fn write_sidecar(&self, text: &str) {
            let path = sidecar_path(&self.repo.root, "p5");
            std::fs::create_dir_all(path.parent().expect("parent")).expect("dir");
            std::fs::write(path, text).expect("write sidecar");
        }

        pub(crate) fn bundle(&self) -> Value {
            fixtures::bundle(&self.head)
        }

        pub(crate) fn run(&self, args: &[&str]) -> Outcome {
            let args = args.iter().map(OsString::from).collect::<Vec<_>>();
            execute(&self.repo.root, &args)
        }
    }

    pub(crate) const FORM_A: [&str; 8] = [
        "--baseline",
        "p5",
        "--contract",
        "spec/perf-contract.md",
        "--hard-floors",
        "HF-1,HF-2,HF-3,HF-4,HF-5,HF-6",
        "--on-miss",
        "require-adr-amendment",
    ];

    fn failed_at(outcome: &Outcome, stage: &str) {
        assert_eq!(outcome.code, 1, "{outcome:?}");
        assert_eq!(outcome.stdout, "", "{outcome:?}");
        assert!(
            outcome.stderr.starts_with(&format!("perf-gate {stage}: ")),
            "{outcome:?}"
        );
        assert_eq!(outcome.stderr.lines().count(), 1, "{outcome:?}");
    }

    #[test]
    fn a_passing_sidecar_at_head_prints_the_report_and_exits_0() {
        let fixture = Fixture::new("pass");
        fixture.write_sidecar(&fixture.bundle().to_string());
        let outcome = fixture.run(&FORM_A);
        assert_eq!(outcome.code, 0, "{outcome:?}");
        assert_eq!(outcome.stderr, "");
        assert_eq!(outcome.stdout.lines().count(), 9);
        assert_eq!(
            outcome.stdout.lines().next(),
            Some("The output names no storage engine and is not for comparisons or published figures.")
        );
        assert!(outcome
            .stdout
            .ends_with("require-adr-amendment: allowed (6/6 pass)\n"));
        // A subset of floors, run from a subdirectory, resolves the same root.
        let sub = fixture.repo.root.join("spec");
        let args = [
            "--baseline",
            "p5",
            "--contract",
            "spec/perf-contract.md",
            "--hard-floors",
            "HF-3",
            "--on-miss",
            "require-adr-amendment",
        ]
        .map(OsString::from);
        let outcome = execute(&sub, &args);
        assert_eq!(outcome.code, 0, "{outcome:?}");
        assert!(
            outcome.stdout.ends_with("allowed (1/1 pass)\n"),
            "{outcome:?}"
        );
    }

    #[test]
    fn a_floor_miss_prints_the_blocked_report_and_exits_1() {
        let fixture = Fixture::new("miss");
        let mut bundle = fixture.bundle();
        bundle[4]["evidence"]["kind"] =
            json!({"Latency": {"p99_nanos": 6_000_000, "samples_nanos": [6_000_000]}});
        fixture.write_sidecar(&bundle.to_string());
        let outcome = fixture.run(&FORM_A);
        assert_eq!(outcome.code, 1, "{outcome:?}");
        assert_eq!(outcome.stderr, "");
        assert!(
            outcome.stdout.contains("perf-gate HF-4: Miss | "),
            "{outcome:?}"
        );
        assert!(outcome
            .stdout
            .ends_with("blocked (5/6 pass; HF-4 Miss); an ADR amendment is required\n"));
    }

    #[test]
    fn a_missing_sidecar_is_missing_evidence() {
        let fixture = Fixture::new("missing");
        let outcome = fixture.run(&FORM_A);
        failed_at(&outcome, "sidecar");
        assert!(outcome.stderr.contains("missing evidence"), "{outcome:?}");
    }

    #[test]
    fn malformed_json_fails_at_the_sidecar() {
        let fixture = Fixture::new("malformed");
        fixture.write_sidecar("[{\"metadata\": ");
        failed_at(&fixture.run(&FORM_A), "sidecar");
    }

    #[test]
    fn a_stale_commit_fails_freshness() {
        let fixture = Fixture::new("stale");
        fixture.write_sidecar(&fixture.bundle().to_string());
        std::fs::write(fixture.repo.root.join("later"), "x").expect("write");
        fixture.repo.git(&["add", "later"]);
        fixture.repo.git(&["commit", "-q", "-m", "later"]);
        failed_at(&fixture.run(&FORM_A), "freshness");
    }

    #[test]
    fn a_provenance_disagreement_and_an_unacknowledged_host_fail_provenance() {
        let fixture = Fixture::new("provenance");
        let mut bundle = fixture.bundle();
        bundle[5]["metadata"]["storage_medium"] = json!("sata-ssd");
        fixture.write_sidecar(&bundle.to_string());
        let outcome = fixture.run(&FORM_A);
        failed_at(&outcome, "provenance");
        assert!(
            outcome
                .stderr
                .contains("provenance mismatch: storage_medium"),
            "{outcome:?}"
        );
        let mut bundle = fixture.bundle();
        for at in 0..8 {
            bundle[at]["metadata"]["dedicated_host_acknowledged"] = json!(false);
        }
        fixture.write_sidecar(&bundle.to_string());
        failed_at(&fixture.run(&FORM_A), "provenance");
        // An unrequested witness that disagrees does not matter.
        let mut bundle = fixture.bundle();
        bundle[6]["metadata"]["platform"] = json!("elsewhere");
        fixture.write_sidecar(&bundle.to_string());
        let mut args = FORM_A;
        args[5] = "HF-1,HF-2";
        assert_eq!(fixture.run(&args).code, 0);
    }

    /// One planted edit to the sidecar bundle.
    type Plant = fn(&mut Value);

    #[test]
    fn each_other_stage_reports_its_own_failure() {
        let fixture = Fixture::new("stages");
        let cases: [(Plant, &str); 5] = [
            (
                |b| b[1]["evidence"]["schema_version"] = json!(2),
                "coherence",
            ),
            (
                |b| {
                    let witness = b[2].clone();
                    b.as_array_mut().expect("array").push(witness);
                },
                "index",
            ),
            (
                |b| b[1]["evidence"]["kind"]["Latency"]["p99_nanos"] = json!(1),
                "latency",
            ),
            (|b| b[3]["metadata"]["concurrency"] = json!(0), "metadata"),
            (
                |b| {
                    b.as_array_mut().expect("array").remove(6);
                },
                "index",
            ),
        ];
        for (edit, stage) in cases {
            let mut bundle = fixture.bundle();
            edit(&mut bundle);
            fixture.write_sidecar(&bundle.to_string());
            failed_at(&fixture.run(&FORM_A), stage);
        }
        fixture.write_sidecar(&fixture.bundle().to_string());
        let mut args = FORM_A;
        args[3] = "spec/absent.md";
        failed_at(&fixture.run(&args), "contract");
    }

    #[test]
    fn usage_errors_exit_2_before_any_io() {
        // Not a repository and no sidecar: a usage error is still reported first.
        let nowhere = std::env::temp_dir().join("xtask-perf-gate-no-such-dir");
        let outcome = execute(&nowhere, &[OsString::from("--baseline")]);
        assert_eq!(outcome.code, 2, "{outcome:?}");
        assert!(outcome
            .stderr
            .starts_with("perf-gate: --baseline needs a value\n"));
        assert!(outcome.stderr.ends_with(&format!("{USAGE}\n")));
        assert_eq!(execute(&nowhere, &[]).code, 2);
    }

    #[test]
    fn outside_a_repository_fails_at_the_root() {
        let nowhere =
            std::env::temp_dir().join(format!("xtask-perf-gate-missing-{}", std::process::id()));
        let args = FORM_A.map(OsString::from);
        failed_at(&execute(&nowhere, &args), "root");
    }

    #[test]
    fn the_r10_form_covers_its_cases_from_the_repository_root() {
        use crate::perf_gate::r10::fixtures::{grax_read, imdb_load, write_side};
        let fixture = Fixture::new("r10");
        let root = &fixture.repo.root;
        let r10 = [
            "--r10",
            "--before",
            "target/r10/before",
            "--after",
            "target/r10/after",
        ];
        // No baseline captured: baseline unavailable, never a pass.
        let outcome = fixture.run(&r10);
        failed_at(&outcome, "r10");
        assert!(
            outcome
                .stderr
                .starts_with("perf-gate r10: baseline unavailable: "),
            "{outcome:?}"
        );
        // Before captured, after not: missing evidence.
        write_side(root, "target/r10/before", &imdb_load(), &grax_read());
        let outcome = fixture.run(&r10);
        failed_at(&outcome, "r10");
        assert!(
            outcome
                .stderr
                .starts_with("perf-gate r10: missing evidence: "),
            "{outcome:?}"
        );
        // Within tolerance, run from a subdirectory: the paths resolve against the root.
        write_side(root, "target/r10/after", &imdb_load(), &grax_read());
        let args = r10.map(OsString::from);
        let outcome = execute(&root.join("spec"), &args);
        assert_eq!(
            (outcome.code, outcome.stderr.as_str()),
            (0, ""),
            "{outcome:?}"
        );
        assert!(outcome
            .stdout
            .ends_with("perf-gate r10: pass (7/7 within tolerance)\n"));
        assert_eq!(outcome.stdout.lines().next(), Some(NOTE));
        // A threshold miss prints the comparison and exits 1.
        let mut load = imdb_load();
        load["title_rate_per_sec"] = json!(400.0);
        write_side(root, "target/r10/after", &load, &grax_read());
        let outcome = fixture.run(&r10);
        assert_eq!(
            (outcome.code, outcome.stderr.as_str()),
            (1, ""),
            "{outcome:?}"
        );
        assert!(outcome.stdout.contains(
            "title_rate_per_sec (higher is better): before 500, after 400: regression beyond 5%"
        ));
        // A workload-identity difference is a provenance mismatch.
        let mut load = imdb_load();
        load["batch"] = json!(1000);
        write_side(root, "target/r10/after", &load, &grax_read());
        let outcome = fixture.run(&r10);
        failed_at(&outcome, "r10");
        assert!(
            outcome
                .stderr
                .starts_with("perf-gate r10: provenance mismatch: imdb-load.json:batch"),
            "{outcome:?}"
        );
    }
}
