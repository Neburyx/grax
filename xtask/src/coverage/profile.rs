//! The locked A5/A6 coverage profiles. Every parameter that defines an acceptance criterion is a
//! constant here, never a command-line argument, so a shell invocation cannot relax it (ADR-072).
//! The A6 residue budget (ADR-074) is read only by qualification; the strict command ignores it.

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

/// One cargo target of one package.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TargetRef {
    pub package: &'static str,
    pub target: &'static str,
}

/// S6 (interim): the census-blocked test targets inside A5's scope. They cannot compile until M9
/// (the storage inventory inputs) and M11 (query `phase6b_slice3`, deferred) restore their inputs,
/// so A5 compiles an explicit list without them. Removing an entry is an automation-lane edit.
pub const A5_INTERIM_EXCLUSIONS: [TargetRef; 2] = [
    TargetRef {
        package: "grax-query",
        target: "phase6b_slice3",
    },
    TargetRef {
        package: "grax-storage",
        target: "phase_r_slice4b_closed_inventory",
    },
];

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
    /// Targets of the intended scope left out until their inputs are restored (S6).
    pub interim_exclusions: &'static [TargetRef],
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

/// Owner decision 2026-12-11 (M5 division Q1): six packages, the Phase 5 test binaries.
pub const A5_PACKAGES: [&str; 6] = [
    "grax",
    "grax-index",
    "grax-query",
    "grax-server",
    "grax-storage",
    "grax-traverse",
];

pub const A5: Profile = Profile {
    id: ProfileId::A5,
    packages: &A5_PACKAGES,
    filter: "binary(/^phase5_/)",
    representative_test: "phase5_gate::grpc_surface_is_run_schema_health_only",
    scope_crates: &A5_PACKAGES,
    compile: CompileScope::AllPackageTargets,
    interim_exclusions: &A5_INTERIM_EXCLUSIONS,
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
    interim_exclusions: &[],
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
    let excluded = if profile.interim_exclusions.is_empty() {
        "none".to_owned()
    } else {
        profile
            .interim_exclusions
            .iter()
            .map(|t| format!("{}/{}", t.package, t.target))
            .collect::<Vec<_>>()
            .join(",")
    };
    format!(
        "profile={} packages={} filter={} compile={compile} features=all exclude={excluded}",
        profile.id.name(),
        profile.packages.join(","),
        profile.filter,
    )
}

/// The workspace directory of a profile package (every one lives at `crates/<package>`).
pub fn crate_dir(package: &str) -> String {
    format!("crates/{package}")
}

#[cfg(test)]
mod tests {
    use super::*;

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
                "binary(/^phase5_/)",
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
    fn a5_exclusions_are_pinned() {
        assert_eq!(
            A5.interim_exclusions
                .iter()
                .map(|t| (t.package, t.target))
                .collect::<Vec<_>>(),
            [
                ("grax-query", "phase6b_slice3"),
                ("grax-storage", "phase_r_slice4b_closed_inventory")
            ]
        );
        assert!(A5
            .interim_exclusions
            .iter()
            .all(|t| A5.packages.contains(&t.package)));
        assert!(A6.interim_exclusions.is_empty());
    }

    #[test]
    fn selection_identity_is_stable() {
        assert_eq!(
            selection_identity(&A5),
            "profile=a5 packages=grax,grax-index,grax-query,grax-server,grax-storage,grax-traverse \
             filter=binary(/^phase5_/) compile=all-package-targets features=all \
             exclude=grax-query/phase6b_slice3,grax-storage/phase_r_slice4b_closed_inventory"
        );
        assert_eq!(
            selection_identity(&A6),
            "profile=a6 packages=grax-wire filter=all() compile=all-package-targets features=all \
             exclude=none"
        );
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
