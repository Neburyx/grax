//! S12: the qualification ladder. Each profile is judged on its own, and the first rung that
//! applies is reported:
//!
//! 1. UNAVAILABLE -- the expected HEAD or toolchain could not be resolved (before any lookup);
//! 2. MISSING -- no artifact;
//! 3. FAIL (artifact) -- the artifact cannot be read or decoded;
//! 4. FAIL (provenance) -- the artifact is stale. A stale artifact describes another revision,
//!    toolchain or selection, so nothing it says about completion applies, not even a `-1`;
//! 5. INCOMPLETE, FAIL (policy) or PASS -- the profile's policy.
//!
//! The recomputed raw measurement is always shown apart from the qualified rung.

use std::fmt;
use std::path::{Path, PathBuf};

use super::artifact::Receipt;
use super::provenance::{self, Resolver};
use super::snapshot::{artifact_path, Snapshot};
use super::{a5_policy, a6_policy, Verdict};
use crate::coverage::profile::{Profile, ProfileId};
use crate::coverage::summary::{RawVerdict, Totals};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FailKind {
    /// The artifact file cannot be read or decoded.
    Artifact,
    /// The artifact is stale or its provenance is invalid.
    Provenance,
    /// The profile's policy rejected a current artifact: a measured miss, or a structural or
    /// receipt defect. The gate tells the two apart with `coverage-produce`'s class (S20), which
    /// evaluates every check rather than the first one this rung reports.
    Policy,
}

impl FailKind {
    pub fn name(self) -> &'static str {
        match self {
            Self::Artifact => "artifact",
            Self::Provenance => "provenance",
            Self::Policy => "policy",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Rung {
    Unavailable(String),
    Missing,
    Incomplete(String),
    Fail(FailKind, String),
    Pass,
}

impl fmt::Display for Rung {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unavailable(why) => write!(f, "UNAVAILABLE ({why})"),
            Self::Missing => f.write_str("MISSING"),
            Self::Incomplete(why) => write!(f, "INCOMPLETE ({why})"),
            Self::Fail(kind, why) => write!(f, "FAIL({}: {why})", kind.name()),
            Self::Pass => f.write_str("PASS"),
        }
    }
}

/// `None` renders `unknown`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProfileReport {
    pub profile: ProfileId,
    pub path: PathBuf,
    pub rung: Rung,
    pub artifact_exists: Option<bool>,
    pub command_ran: Option<bool>,
    pub receipts: Vec<Receipt>,
    pub measured: Option<(Totals, RawVerdict)>,
}

fn qualify(profile: &Profile, artifact: &super::artifact::Artifact) -> super::Qualification {
    match profile.id {
        ProfileId::A5 => a5_policy::qualify(artifact),
        ProfileId::A6 => a6_policy::qualify(artifact),
    }
}

pub fn evaluate(resolver: &mut dyn Resolver, root: &Path, profile: &Profile) -> ProfileReport {
    let path = artifact_path(root, profile.id);
    let mut report = ProfileReport {
        profile: profile.id,
        path: path.clone(),
        rung: Rung::Missing,
        artifact_exists: None,
        command_ran: None,
        receipts: Vec::new(),
        measured: None,
    };
    let expected = match provenance::expected(resolver, profile) {
        Ok(expected) => expected,
        Err(unavailable) => {
            report.rung = Rung::Unavailable(unavailable.0);
            return report;
        }
    };
    let artifact = match Snapshot::load(&path) {
        Snapshot::Missing => {
            report.artifact_exists = Some(false);
            report.command_ran = Some(false);
            return report;
        }
        Snapshot::Unreadable(why) | Snapshot::Malformed(why) => {
            report.artifact_exists = Some(true);
            report.rung = Rung::Fail(FailKind::Artifact, why);
            return report;
        }
        Snapshot::Loaded(artifact) => artifact,
    };
    report.artifact_exists = Some(true);
    report.command_ran = Some(!artifact.receipts.is_empty());
    report.receipts = artifact.receipts.clone();
    if let Err(why) = provenance::check(&artifact, profile, &expected) {
        report.rung = Rung::Fail(FailKind::Provenance, why);
        return report;
    }
    let qualification = qualify(profile, &artifact);
    report.measured = qualification.measured;
    report.rung = match qualification.verdict {
        Verdict::Pass => Rung::Pass,
        Verdict::Fail(why) => Rung::Fail(FailKind::Policy, why),
        Verdict::Incomplete(why) => Rung::Incomplete(why),
    };
    report
}

fn known(value: Option<bool>) -> &'static str {
    match value {
        Some(true) => "yes",
        Some(false) => "no",
        None => "unknown",
    }
}

/// One line: a reason quoted from a child's stderr may span several.
fn one_line(text: String) -> String {
    text.lines().collect::<Vec<_>>().join(" | ")
}

pub fn render(report: &ProfileReport) -> Vec<String> {
    let rung = one_line(report.rung.to_string());
    let mut lines = vec![
        rung.clone(),
        format!("artifact {}", report.path.display()),
        format!("artifact-exists: {}", known(report.artifact_exists)),
        format!("command-ran: {}", known(report.command_ran)),
    ];
    for receipt in &report.receipts {
        lines.push(one_line(format!(
            "receipt: `{}` exit {}",
            receipt.command, receipt.exit_code
        )));
    }
    lines.push(match &report.measured {
        None => "raw: not measured".to_owned(),
        Some((totals, raw)) => {
            let (lc, lt) = totals.lines();
            let (bc, bt) = totals.branches();
            format!(
                "raw: lines {lc}/{lt} ({} uncovered), branches {bc}/{bt} ({} uncovered), raw verdict {}",
                totals.uncovered_lines(),
                totals.uncovered_branches(),
                if raw.pass { "PASS" } else { "FAIL" }
            )
        }
    });
    lines.push(format!("qualified: {rung}"));
    let name = report.profile.name();
    lines
        .into_iter()
        .map(|line| format!("coverage-qualify {name}: {line}"))
        .collect()
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::coverage::profile::{Channel, A5, A6};
    use crate::coverage_qualifier::a5_policy::{
        a5_diff_receipt, A5_COVERAGE_RECEIPT, A5_DIFF_BASE,
    };
    use crate::coverage_qualifier::a6_policy::A6_RECEIPT;
    use crate::coverage_qualifier::artifact::{encode, Artifact, Measurements};
    use crate::coverage_qualifier::provenance::tests::{artifact, identity, COMMIT};
    use std::fs;

    /// A resolver that counts its calls.
    pub(crate) struct FakeResolver {
        pub head: Result<String, String>,
        pub toolchain: Result<(), String>,
        pub calls: usize,
    }

    impl FakeResolver {
        pub(crate) fn good() -> Self {
            Self {
                head: Ok(COMMIT.to_owned()),
                toolchain: Ok(()),
                calls: 0,
            }
        }
    }

    impl Resolver for FakeResolver {
        fn head(&mut self) -> Result<String, String> {
            self.calls += 1;
            self.head.clone()
        }
        fn toolchain(&mut self, channel: Channel) -> Result<String, String> {
            self.calls += 1;
            self.toolchain.clone().map(|()| identity(channel))
        }
    }

    fn receipt(command: &str, exit_code: i32) -> Receipt {
        Receipt {
            command: command.to_owned(),
            exit_code,
        }
    }

    fn lines(covered: u64, total: u64, branches: (u64, u64)) -> Measurements {
        Measurements {
            lines_covered: covered,
            lines_total: total,
            branches_covered: branches.0,
            branches_total: branches.1,
        }
    }

    /// A current, complete artifact that qualifies.
    pub(crate) fn passing(profile: &Profile) -> Artifact {
        match profile.id {
            ProfileId::A5 => {
                let mut run = artifact(
                    &A5,
                    lines(90, 100, (0, 0)),
                    vec![
                        receipt(A5_COVERAGE_RECEIPT, 0),
                        receipt(&a5_diff_receipt(), 0),
                    ],
                );
                run.baseline = A5_DIFF_BASE.to_owned();
                run
            }
            ProfileId::A6 => artifact(&A6, lines(100, 100, (4, 4)), vec![receipt(A6_RECEIPT, 0)]),
        }
    }

    pub(crate) fn temp_root(tag: &str) -> PathBuf {
        let root = std::env::temp_dir().join(format!("xtask-ladder-{tag}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(&root).expect("root");
        root
    }

    pub(crate) fn publish(root: &Path, id: ProfileId, text: &str) {
        let path = artifact_path(root, id);
        fs::create_dir_all(path.parent().expect("parent")).expect("dir");
        fs::write(path, text).expect("write");
    }

    fn evaluate_with(root: &Path, profile: &Profile, resolver: &mut FakeResolver) -> ProfileReport {
        evaluate(resolver, root, profile)
    }

    #[test]
    fn every_rung_is_reachable() {
        for profile in [&A5, &A6] {
            let name = profile.id.name();
            let root = temp_root(&format!("rungs-{name}"));

            let mut no_head = FakeResolver::good();
            no_head.head = Err("not a repository".to_owned());
            let mut no_tools = FakeResolver::good();
            no_tools.toolchain = Err("llvm-tools missing".to_owned());
            for mut resolver in [no_head, no_tools] {
                // Neither a valid artifact nor an unreadable one is looked at.
                publish(&root, profile.id, &encode(&passing(profile)));
                let report = evaluate_with(&root, profile, &mut resolver);
                assert!(matches!(report.rung, Rung::Unavailable(_)), "{name}");
                fs::remove_file(artifact_path(&root, profile.id)).expect("remove");
                fs::create_dir_all(artifact_path(&root, profile.id)).expect("dir in the way");
                let report = evaluate_with(&root, profile, &mut resolver);
                fs::remove_dir(artifact_path(&root, profile.id)).expect("remove");
                publish(&root, profile.id, &encode(&passing(profile)));
                assert!(matches!(report.rung, Rung::Unavailable(_)), "{name}");
                assert_eq!((report.artifact_exists, report.command_ran), (None, None));
                let text = render(&report);
                assert!(text.contains(&format!(
                    "coverage-qualify {name}: artifact-exists: unknown"
                )));
                assert!(text.contains(&format!("coverage-qualify {name}: command-ran: unknown")));
            }

            fs::remove_file(artifact_path(&root, profile.id)).expect("remove");
            let missing = evaluate_with(&root, profile, &mut FakeResolver::good());
            assert_eq!(missing.rung, Rung::Missing);
            assert_eq!(
                (missing.artifact_exists, missing.command_ran),
                (Some(false), Some(false))
            );

            publish(&root, profile.id, "{ not json");
            let malformed = evaluate_with(&root, profile, &mut FakeResolver::good());
            assert!(matches!(malformed.rung, Rung::Fail(FailKind::Artifact, _)));
            assert_eq!(
                (malformed.artifact_exists, malformed.command_ran),
                (Some(true), None)
            );
            fs::remove_file(artifact_path(&root, profile.id)).expect("remove");
            fs::create_dir_all(artifact_path(&root, profile.id)).expect("dir in the way");
            let unreadable = evaluate_with(&root, profile, &mut FakeResolver::good());
            assert!(
                matches!(unreadable.rung, Rung::Fail(FailKind::Artifact, ref why) if why.contains("cannot read"))
            );
            fs::remove_dir(artifact_path(&root, profile.id)).expect("remove");

            let mut stale = passing(profile);
            stale.source_commit = "f".repeat(40);
            publish(&root, profile.id, &encode(&stale));
            let report = evaluate_with(&root, profile, &mut FakeResolver::good());
            assert!(
                matches!(report.rung, Rung::Fail(FailKind::Provenance, ref why) if why.starts_with("source_commit"))
            );

            let mut incomplete = passing(profile);
            incomplete.receipts[0].exit_code = -1;
            publish(&root, profile.id, &encode(&incomplete));
            let report = evaluate_with(&root, profile, &mut FakeResolver::good());
            assert!(
                matches!(report.rung, Rung::Incomplete(_)),
                "{name}: {:?}",
                report.rung
            );

            let mut miss = passing(profile);
            miss.measurements.lines_covered = 1;
            miss.receipts[0].exit_code = 1;
            publish(&root, profile.id, &encode(&miss));
            let report = evaluate_with(&root, profile, &mut FakeResolver::good());
            assert!(
                matches!(report.rung, Rung::Fail(FailKind::Policy, _)),
                "{name}: {:?}",
                report.rung
            );
            assert!(!report.measured.expect("measured").1.pass);

            publish(&root, profile.id, &encode(&passing(profile)));
            let report = evaluate_with(&root, profile, &mut FakeResolver::good());
            assert_eq!(report.rung, Rung::Pass, "{name}");
            assert_eq!(
                (report.artifact_exists, report.command_ran),
                (Some(true), Some(true))
            );
            assert_eq!(render(&report)[0], format!("coverage-qualify {name}: PASS"));
            let _ = fs::remove_dir_all(&root);
        }
    }

    #[test]
    fn stale_provenance_wins_over_incomplete() {
        let root = temp_root("stale-incomplete");
        let mut run = passing(&A6);
        run.receipts[0].exit_code = -1;
        run.toolchain = identity(Channel::Default);
        publish(&root, ProfileId::A6, &encode(&run));
        let report = evaluate(&mut FakeResolver::good(), &root, &A6);
        assert!(
            matches!(report.rung, Rung::Fail(FailKind::Provenance, ref why) if why.starts_with("toolchain"))
        );
        assert_eq!(report.measured, None);
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn multi_line_reasons_keep_the_line_prefix() {
        let root = temp_root("multiline");
        let mut resolver = FakeResolver::good();
        resolver.toolchain = Err("error: toolchain not installed\nhelp: install it".to_owned());
        let text = render(&evaluate(&mut resolver, &root, &A6));
        assert!(
            text.iter()
                .all(|line| line.starts_with("coverage-qualify a6: ")),
            "{text:?}"
        );
        assert!(
            text[0].contains("not installed | help: install it"),
            "{text:?}"
        );
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn malformed_a5_does_not_affect_a6() {
        let root = temp_root("independent");
        publish(&root, ProfileId::A5, "[]");
        publish(&root, ProfileId::A6, &encode(&passing(&A6)));
        let a5 = evaluate(&mut FakeResolver::good(), &root, &A5);
        let a6 = evaluate(&mut FakeResolver::good(), &root, &A6);
        assert!(matches!(a5.rung, Rung::Fail(FailKind::Artifact, _)));
        assert_eq!(a6.rung, Rung::Pass);
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn raw_and_qualified_render_separately() {
        let root = temp_root("render");
        let run = artifact(
            &A6,
            lines(2160, 2173, (229, 232)),
            vec![receipt(A6_RECEIPT, 1)],
        );
        publish(&root, ProfileId::A6, &encode(&run));
        let text = render(&evaluate(&mut FakeResolver::good(), &root, &A6));
        let path = artifact_path(&root, ProfileId::A6);
        assert_eq!(
            text,
            [
                "coverage-qualify a6: PASS".to_owned(),
                format!("coverage-qualify a6: artifact {}", path.display()),
                "coverage-qualify a6: artifact-exists: yes".to_owned(),
                "coverage-qualify a6: command-ran: yes".to_owned(),
                format!("coverage-qualify a6: receipt: `{A6_RECEIPT}` exit 1"),
                "coverage-qualify a6: raw: lines 2160/2173 (13 uncovered), branches 229/232 \
                 (3 uncovered), raw verdict FAIL"
                    .to_owned(),
                "coverage-qualify a6: qualified: PASS".to_owned(),
            ]
        );
        let _ = fs::remove_dir_all(&root);
    }
}
