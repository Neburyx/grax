//! The locked A5/A6 coverage profiles. Every parameter that defines an acceptance criterion is a
//! constant here, never a command-line argument, so a shell invocation cannot relax it (ADR-072).
//! The A6 residue budget (ADR-074) is read only by qualification; the strict command ignores it.

use crate::feature_policy::BACKEND_FEATURE;

/// Which acceptance criterion a run measures.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProfileId {
    A5,
    A6,
}

impl ProfileId {
    pub fn name(self) -> &'static str {
        match self {
            Self::A5 => "a5",
            Self::A6 => "a6",
        }
    }

    pub fn parse(name: &str) -> Option<Self> {
        match name {
            "a5" => Some(Self::A5),
            "a6" => Some(Self::A6),
            _ => None,
        }
    }
}

/// The toolchain a profile builds with. `Default` is whatever unqualified `rustc` resolves to
/// (`rust-toolchain.toml`); the exact nightly identity is recorded per run, not pinned here.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Channel {
    Default,
    Nightly,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Instrumentation {
    Lines,
    /// Branch coverage is nightly-only.
    LinesAndBranches,
}

impl Instrumentation {
    /// The artifact spelling.
    pub fn name(self) -> &'static str {
        match self {
            Self::Lines => "lines",
            Self::LinesAndBranches => "lines+branches",
        }
    }
}

/// Which targets of the profile's packages the instrumented run compiles.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CompileScope {
    /// The intended scope: every target of every profile package.
    AllPackageTargets,
}

/// How a profile selects cargo features.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Features {
    /// Every feature of the selected packages (`--all-features`).
    All,
    /// Exactly these names, each enabled on every selected package that declares it, with default
    /// features left on. Plain names, not `package/feature`: cargo resolves that form against the
    /// dependencies of the selected packages, so outside dev builds it does not reach a selected
    /// package that no other selected package depends on.
    Listed(&'static [&'static str]),
}

impl Features {
    /// The arguments that select them; never empty.
    pub fn cargo_args(self) -> Vec<String> {
        match self {
            Self::All => vec!["--all-features".to_owned()],
            Self::Listed(names) => vec!["--features".to_owned(), names.join(",")],
        }
    }

    fn identity(self) -> String {
        match self {
            Self::All => "all".to_owned(),
            Self::Listed(names) => names.join(","),
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub struct Profile {
    pub id: ProfileId,
    pub packages: &'static [&'static str],
    /// The nextest filter expression.
    pub filter: &'static str,
    /// A test the selection must contain, so a filter that silently matches nothing relevant fails.
    pub representative_test: &'static str,
    /// The crates whose `src` files are measured; linked dependencies are excluded.
    pub scope_crates: &'static [&'static str],
    pub compile: CompileScope,
    pub features: Features,
    pub instrumentation: Instrumentation,
    pub channel: Channel,
    /// Raw floor, percent of lines.
    pub min_lines: u32,
    /// Raw floor, percent of branches; `None` when branches are not gated.
    pub min_branches: Option<u32>,
    /// ADR-074: absolute counts of already-itemized residue a qualified run may leave uncovered.
    pub max_uncovered_lines: Option<u64>,
    pub max_uncovered_branches: Option<u64>,
}

/// Six packages, measured over every integration-test binary of those packages. Lib unit-test binaries are
/// excluded: they compile `#[cfg(test)]` code into the measured `src` files and would inflate the figure.
pub const A5_PACKAGES: [&str; 6] = [
    "grax",
    "grax-index",
    "grax-query",
    "grax-server",
    "grax-storage",
    "grax-traverse",
];

/// Every feature the A5 packages declare, `default` aside, less [`A5_EXCLUDED_FEATURES`]; a test holds
/// this to the manifests.
pub const A5_FEATURES: [&str; 4] = [
    BACKEND_FEATURE,
    "control-test",
    "fault-injection",
    "occupier-hold",
];

/// Declared features the A5 selection deliberately leaves out, each with its reason. A5 measures the
/// default backend; the other backend is mutually exclusive with it, so selecting both fails to
/// compile, and its adapter is kept out of the changed-line scope by the gating proof instead.
pub const A5_EXCLUDED_FEATURES: [(&str, &str); 1] = [(
    "backend-rocksdb",
    "selecting it with the default backend is a compile error, and the adapter it enables has no \
     coverage selection of its own",
)];

pub const A5: Profile = Profile {
    id: ProfileId::A5,
    packages: &A5_PACKAGES,
    filter: "kind(test)",
    representative_test: "phase5_gate::grpc_surface_is_run_schema_health_only",
    scope_crates: &A5_PACKAGES,
    compile: CompileScope::AllPackageTargets,
    features: Features::Listed(&A5_FEATURES),
    instrumentation: Instrumentation::Lines,
    channel: Channel::Default,
    min_lines: 80,
    min_branches: None,
    max_uncovered_lines: None,
    max_uncovered_branches: None,
};

/// Owner decision 2026-12-11 (M5 division Q2): the whole restored `grax-wire` suite.
pub const A6: Profile = Profile {
    id: ProfileId::A6,
    packages: &["grax-wire"],
    filter: "all()",
    representative_test: "wire_parity_embedded_json_protobuf",
    scope_crates: &["grax-wire"],
    compile: CompileScope::AllPackageTargets,
    features: Features::All,
    instrumentation: Instrumentation::LinesAndBranches,
    channel: Channel::Nightly,
    min_lines: 100,
    min_branches: Some(100),
    max_uncovered_lines: Some(13),
    max_uncovered_branches: Some(3),
};

pub fn profile(id: ProfileId) -> &'static Profile {
    match id {
        ProfileId::A5 => &A5,
        ProfileId::A6 => &A6,
    }
}

/// The compiled selection as one stable line, from constants only: what an artifact's `selection`
/// must equal (S9).
pub fn selection_identity(profile: &Profile) -> String {
    let compile = match profile.compile {
        CompileScope::AllPackageTargets => "all-package-targets",
    };
    format!(
        "profile={} packages={} filter={} compile={compile} features={}",
        profile.id.name(),
        profile.packages.join(","),
        profile.filter,
        profile.features.identity(),
    )
}

/// The workspace directory of a profile package (every one lives at `crates/<package>`).
pub fn crate_dir(package: &str) -> String {
    format!("crates/{package}")
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeSet;

    #[test]
    fn profiles_pin_every_acceptance_parameter() {
        assert_eq!(
            A5.packages,
            [
                "grax",
                "grax-index",
                "grax-query",
                "grax-server",
                "grax-storage",
                "grax-traverse"
            ]
        );
        assert_eq!(A5.scope_crates, A5.packages);
        assert_eq!(
            (A5.filter, A5.representative_test),
            (
                "kind(test)",
                "phase5_gate::grpc_surface_is_run_schema_health_only"
            )
        );
        assert_eq!(
            (A5.compile, A5.instrumentation, A5.channel),
            (
                CompileScope::AllPackageTargets,
                Instrumentation::Lines,
                Channel::Default
            )
        );
        assert_eq!((A5.min_lines, A5.min_branches), (80, None));
        assert_eq!(A5.features, Features::Listed(&A5_FEATURES));
        assert!(A5_EXCLUDED_FEATURES
            .iter()
            .all(|(name, reason)| !A5_FEATURES.contains(name) && !reason.is_empty()));
        assert_eq!(A6.features, Features::All);
        assert_eq!(
            (A6.packages, A6.scope_crates),
            (&["grax-wire"][..], &["grax-wire"][..])
        );
        assert_eq!(
            (A6.filter, A6.representative_test),
            ("all()", "wire_parity_embedded_json_protobuf")
        );
        assert_eq!(
            (A6.compile, A6.instrumentation, A6.channel),
            (
                CompileScope::AllPackageTargets,
                Instrumentation::LinesAndBranches,
                Channel::Nightly
            )
        );
        assert_eq!((A6.min_lines, A6.min_branches), (100, Some(100)));
        for id in [ProfileId::A5, ProfileId::A6] {
            assert_eq!(profile(id).id, id);
            assert_eq!(ProfileId::parse(id.name()), Some(id));
        }
        assert_eq!(ProfileId::parse("a7"), None);
    }

    #[test]
    fn instrumentation_names_are_pinned() {
        assert_eq!(
            (A5.instrumentation.name(), A6.instrumentation.name()),
            ("lines", "lines+branches")
        );
    }

    #[test]
    fn selection_identity_is_stable() {
        assert_eq!(
            selection_identity(&A5),
            format!(
                "profile=a5 packages=grax,grax-index,grax-query,grax-server,grax-storage,grax-traverse \
                 filter=kind(test) compile=all-package-targets \
                 features={BACKEND_FEATURE},control-test,fault-injection,occupier-hold"
            )
        );
        assert_eq!(
            selection_identity(&A6),
            "profile=a6 packages=grax-wire filter=all() compile=all-package-targets features=all"
        );
    }

    #[test]
    fn feature_selection_words_are_pinned() {
        assert_eq!(Features::All.cargo_args(), ["--all-features"]);
        assert_eq!(Features::All.identity(), "all");
        let listed = Features::Listed(&["x", "y"]);
        assert_eq!(listed.cargo_args(), ["--features", "x,y"]);
        assert_eq!(listed.identity(), "x,y");
        let mut ordered = A5_FEATURES.to_vec();
        ordered.sort_unstable();
        ordered.dedup();
        assert_eq!(ordered, A5_FEATURES, "sorted and unique");
        assert_eq!(
            A5.features.cargo_args(),
            ["--features".to_owned(), A5_FEATURES.join(",")]
        );
    }

    /// The feature names `packages` declare in `cargo metadata --no-deps` output, `default` aside.
    fn declared_features(
        metadata: &serde_json::Value,
        packages: &[&str],
    ) -> Result<BTreeSet<String>, String> {
        let listed = metadata["packages"]
            .as_array()
            .ok_or("the metadata has no `packages` array")?;
        let mut declared = BTreeSet::new();
        for package in packages {
            let entry = listed
                .iter()
                .find(|entry| entry["name"] == *package)
                .ok_or_else(|| format!("`{package}` is not in the metadata"))?;
            let features = entry["features"]
                .as_object()
                .ok_or_else(|| format!("`{package}` has no `features` table"))?;
            declared.extend(features.keys().filter(|name| *name != "default").cloned());
        }
        Ok(declared)
    }

    /// What an explicit list gets wrong against the manifests, given the declared features it leaves
    /// out on purpose; nothing for `--all-features`.
    fn feature_drift(
        profile: &Profile,
        excluded: &[&str],
        metadata: &serde_json::Value,
    ) -> Result<Vec<String>, String> {
        let Features::Listed(names) = profile.features else {
            return Ok(Vec::new());
        };
        let declared = declared_features(metadata, profile.packages)?;
        let listed: BTreeSet<String> = names.iter().map(|name| (*name).to_owned()).collect();
        let excluded: BTreeSet<String> = excluded.iter().map(|name| (*name).to_owned()).collect();
        Ok(declared
            .difference(&listed)
            .filter(|name| !excluded.contains(*name))
            .map(|name| format!("declared but not listed: {name}"))
            .chain(
                listed
                    .difference(&declared)
                    .map(|name| format!("listed but not declared: {name}")),
            )
            .chain(
                excluded
                    .intersection(&listed)
                    .map(|name| format!("excluded but listed: {name}")),
            )
            .chain(
                excluded
                    .difference(&declared)
                    .map(|name| format!("excluded but not declared: {name}")),
            )
            .collect())
    }

    fn excluded_names(profile: &Profile) -> Vec<&'static str> {
        if profile.id == ProfileId::A5 {
            A5_EXCLUDED_FEATURES.iter().map(|(name, _)| *name).collect()
        } else {
            Vec::new()
        }
    }

    #[test]
    fn explicit_features_cover_every_declared_feature() {
        let text = crate::feature_policy::cargo_stdout(&[
            "metadata",
            "--locked",
            "--no-deps",
            "--format-version",
            "1",
        ])
        .unwrap_or_else(|violation| panic!("{}", violation.0));
        let metadata: serde_json::Value = serde_json::from_str(&text).expect("metadata is JSON");
        for profile in [&A5, &A6] {
            assert_eq!(
                feature_drift(profile, &excluded_names(profile), &metadata),
                Ok(Vec::new()),
                "{}",
                profile.id.name()
            );
        }
    }

    #[test]
    fn feature_drift_names_what_the_list_gets_wrong() {
        let metadata = serde_json::json!({ "packages": [
            { "name": "p", "features": { "default": ["a"], "a": [], "b": [] } },
            { "name": "q", "features": {} },
        ] });
        let drift_excluding = |names: &'static [&'static str],
                               excluded: &[&str],
                               packages: &'static [&'static str]| {
            feature_drift(
                &Profile {
                    packages,
                    features: Features::Listed(names),
                    ..A5
                },
                excluded,
                &metadata,
            )
        };
        let drift = |names: &'static [&'static str], packages: &'static [&'static str]| {
            drift_excluding(names, &[], packages)
        };
        assert_eq!(drift(&["a", "b"], &["p", "q"]), Ok(Vec::new()));
        assert_eq!(
            drift(&["a"], &["p", "q"]),
            Ok(vec!["declared but not listed: b".to_owned()])
        );
        assert_eq!(
            drift(&["a", "b", "c"], &["p"]),
            Ok(vec!["listed but not declared: c".to_owned()])
        );
        assert!(drift(&["a", "b"], &["p", "absent"]).is_err());
        assert_eq!(drift_excluding(&["a"], &["b"], &["p", "q"]), Ok(Vec::new()));
        assert_eq!(
            drift_excluding(&["a", "b"], &["b"], &["p"]),
            Ok(vec!["excluded but listed: b".to_owned()])
        );
        assert_eq!(
            drift_excluding(&["a", "b"], &["z"], &["p"]),
            Ok(vec!["excluded but not declared: z".to_owned()])
        );
        assert!(declared_features(&serde_json::json!({}), &["p"]).is_err());
        let all = Profile {
            packages: &["p"],
            features: Features::All,
            ..A5
        };
        assert_eq!(feature_drift(&all, &[], &metadata), Ok(Vec::new()));
    }

    #[test]
    fn budget_only_on_a6_and_never_a_floor() {
        assert_eq!(
            (A5.max_uncovered_lines, A5.max_uncovered_branches),
            (None, None)
        );
        assert_eq!(
            (A6.max_uncovered_lines, A6.max_uncovered_branches),
            (Some(13), Some(3))
        );
        assert_eq!(
            (A6.min_lines, A6.min_branches),
            (100, Some(100)),
            "the floor never moves"
        );
    }

    fn normalized(line: &str) -> String {
        line.split_whitespace().collect::<Vec<_>>().join(" ")
    }

    #[test]
    fn skill_coverage_lines_match_the_constants() {
        let path =
            crate::feature_policy::workspace_root().join(".claude/skills/grax-build-test/SKILL.md");
        let skill = std::fs::read_to_string(path).expect("read the grax-build-test skill");
        let lines: Vec<String> = skill.lines().map(normalized).collect();
        let count = match A5.packages.len() {
            6 => "six",
            other => panic!("no number word for {other} packages"),
        };
        let expected = [
            format!(
                "cargo run -p xtask -- coverage --profile {} # {} coverage gate (>={}% lines, {count} packages)",
                A5.id.name(),
                A5.id.name().to_uppercase(),
                A5.min_lines
            ),
            format!(
                "cargo run -p xtask -- coverage --profile {} # {} coverage gate ({}% lines+branches, {})",
                A6.id.name(),
                A6.id.name().to_uppercase(),
                A6.min_lines,
                A6.packages.join(", ")
            ),
        ];
        for line in expected {
            assert!(lines.contains(&line), "SKILL.md lacks `{line}`");
        }
        assert_eq!(
            A6.min_branches,
            Some(A6.min_lines),
            "the skill states one figure for both"
        );
        assert_eq!(A6.channel, Channel::Nightly);
        let prose = normalized(&skill);
        let install = format!(
            "`--profile {}` needs the nightly toolchain (branch coverage is nightly-only): \
             `rustup toolchain install nightly && {}`",
            A6.id.name(),
            crate::coverage::toolchain::remediation(A6.channel)
        );
        assert!(prose.contains(&install), "SKILL.md lacks `{install}`");
    }
}
