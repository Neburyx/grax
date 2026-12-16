//! The runtime legs: ordinary nextest over the workspace, the `graxbench` library, binaries and test
//! targets, the query package's library and test targets, and `grax-traverse` with `control-test`.
//! Each leg runs once per storage backend; [`Backend`] adds that backend's feature arguments.

use super::targets::Selection;
pub use crate::feature_policy::resolved_graph::Selection as Backend;

/// Every nextest child starts with this, as in the hand-built gate.
pub const NEXTEST: [&str; 7] = [
    "nextest",
    "run",
    "--locked",
    "--profile",
    "default",
    "--no-fail-fast",
    "--no-tests=fail",
];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RuntimeLeg {
    Workspace,
    Bench,
    Query,
    /// `grax-traverse` with its `control-test` feature on, which no other leg turns on. The leg
    /// turns the feature on itself: a dev-dependency self-reference would also reach doctests,
    /// where unifying it breaks that crate's `compile_fail` witnesses (see `doctest`).
    ControlTest,
}

impl RuntimeLeg {
    pub const ALL: [RuntimeLeg; 4] = [
        RuntimeLeg::Workspace,
        RuntimeLeg::Bench,
        RuntimeLeg::Query,
        RuntimeLeg::ControlTest,
    ];
}

fn base() -> Vec<String> {
    NEXTEST.map(String::from).to_vec()
}

fn extend(args: &mut Vec<String>, items: &[&str]) {
    args.extend(items.iter().map(|item| (*item).to_owned()));
}

/// The query package's library and every selected test target.
pub fn query_targets(args: &mut Vec<String>, selection: &Selection) {
    extend(args, &["-p", "grax-query", "--lib"]);
    for test in &selection.query_tests {
        extend(args, &["--test", test]);
    }
}

/// The package, target and feature arguments a leg selects, shared by its run and its listing.
fn leg_selection(
    leg: RuntimeLeg,
    backend: Backend,
    selection: &Selection,
    features: bool,
) -> Vec<String> {
    let mut args = Vec::new();
    match leg {
        RuntimeLeg::Workspace => extend(
            &mut args,
            &[
                "--workspace",
                "--exclude",
                "grax-query",
                "--exclude",
                "graxbench",
            ],
        ),
        RuntimeLeg::Bench => {
            extend(&mut args, &["-p", "graxbench", "--lib", "--bins"]);
            for test in &selection.bench_tests {
                extend(&mut args, &["--test", test]);
            }
        }
        RuntimeLeg::Query => query_targets(&mut args, selection),
        RuntimeLeg::ControlTest => {
            extend(&mut args, &["-p", "grax-traverse"]);
            if features {
                extend(&mut args, &["--features", "control-test"]);
            }
        }
    }
    extend(&mut args, backend.args());
    args
}

pub fn nextest_args(leg: RuntimeLeg, backend: Backend, selection: &Selection) -> Vec<String> {
    let mut args = base();
    args.extend(leg_selection(leg, backend, selection, true));
    args
}

/// `nextest list` over exactly the tests the leg runs, or, for `ControlTest`, over the same
/// selection with the feature off.
pub fn list_args(
    leg: RuntimeLeg,
    backend: Backend,
    selection: &Selection,
    features: bool,
) -> Vec<String> {
    let mut args: Vec<String> = ["nextest", "list", "--locked", "--message-format", "oneline"]
        .map(String::from)
        .to_vec();
    args.extend(leg_selection(leg, backend, selection, features));
    args
}

/// The tests only the feature adds: listed with it on, absent with it off. Empty means the leg
/// would run nothing the default legs do not, which fails. The leg runs every listed test, so
/// each of these is in its run set.
pub fn feature_only_tests(with: &str, without: &str) -> Result<Vec<String>, String> {
    let ids = |listing: &str| -> std::collections::BTreeSet<String> {
        listing
            .lines()
            .filter_map(|line| {
                let mut words = line.split_whitespace();
                Some(format!("{} {}", words.next()?, words.next()?))
            })
            .collect()
    };
    let (with, without) = (ids(with), ids(without));
    let extra: Vec<String> = with.difference(&without).cloned().collect();
    if extra.is_empty() {
        return Err("control-test leg: the feature adds no test to the listing".to_owned());
    }
    Ok(extra)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn selection() -> Selection {
        Selection {
            query_tests: vec!["phase4_agg".to_owned(), "phase6b_gate".to_owned()],
            bench_tests: vec!["end_to_end".to_owned(), "spec_parity".to_owned()],
            bench_examples: vec!["probe-edge-creation".to_owned()],
        }
    }

    const HEAD: &str = "nextest run --locked --profile default --no-fail-fast --no-tests=fail";

    #[test]
    fn the_workspace_leg_runs_every_test_outside_the_two_excluded_packages() {
        let args = nextest_args(RuntimeLeg::Workspace, Backend::Default, &selection());
        assert_eq!(
            args,
            HEAD.split(' ')
                .chain([
                    "--workspace",
                    "--exclude",
                    "grax-query",
                    "--exclude",
                    "graxbench",
                ])
                .collect::<Vec<_>>()
        );
    }

    #[test]
    fn the_bench_and_query_legs_select_their_targets() {
        assert_eq!(
            nextest_args(RuntimeLeg::Bench, Backend::Default, &selection()).join(" "),
            format!("{HEAD} -p graxbench --lib --bins --test end_to_end --test spec_parity")
        );
        assert_eq!(
            nextest_args(RuntimeLeg::Query, Backend::Default, &selection()).join(" "),
            format!("{HEAD} -p grax-query --lib --test phase4_agg --test phase6b_gate")
        );
    }

    #[test]
    fn the_control_test_leg_turns_the_feature_on_for_one_package_only() {
        assert_eq!(
            nextest_args(RuntimeLeg::ControlTest, Backend::Default, &selection()).join(" "),
            format!("{HEAD} -p grax-traverse --features control-test")
        );
        assert_eq!(
            list_args(RuntimeLeg::ControlTest, Backend::Default, &selection(), true).join(" "),
            "nextest list --locked --message-format oneline -p grax-traverse --features control-test"
        );
        assert_eq!(
            list_args(
                RuntimeLeg::ControlTest,
                Backend::Default,
                &selection(),
                false
            )
            .join(" "),
            "nextest list --locked --message-format oneline -p grax-traverse"
        );
    }

    #[test]
    fn a_rocksdb_leg_is_the_default_leg_plus_the_backend_arguments() {
        const ROCKSDB: &str = "--no-default-features --features backend-rocksdb";
        for leg in RuntimeLeg::ALL {
            let run = |backend| nextest_args(leg, backend, &selection()).join(" ");
            assert_eq!(
                run(Backend::Rocksdb),
                format!("{} {ROCKSDB}", run(Backend::Default)),
                "{leg:?}"
            );
            for features in [true, false] {
                let list = |backend| list_args(leg, backend, &selection(), features).join(" ");
                assert_eq!(
                    list(Backend::Rocksdb),
                    format!("{} {ROCKSDB}", list(Backend::Default)),
                    "{leg:?}"
                );
            }
        }
        assert_eq!(
            nextest_args(RuntimeLeg::ControlTest, Backend::Rocksdb, &selection()).join(" "),
            format!("{HEAD} -p grax-traverse --features control-test {ROCKSDB}")
        );
    }

    #[test]
    fn the_feature_only_set_is_the_listing_difference_and_may_not_be_empty() {
        let without = "grax-traverse::a t1\ngrax-traverse::a t2 extra words\n";
        let with = "grax-traverse::a t1\ngrax-traverse::a t2\ngrax-traverse::scan_local s1\n\
                    grax-traverse::scan_local s2\n";
        assert_eq!(
            feature_only_tests(with, without).unwrap(),
            [
                "grax-traverse::scan_local s1",
                "grax-traverse::scan_local s2"
            ]
        );
        assert_eq!(
            feature_only_tests(without, without).unwrap_err(),
            "control-test leg: the feature adds no test to the listing"
        );
        assert!(feature_only_tests("", "").is_err());
    }
}
