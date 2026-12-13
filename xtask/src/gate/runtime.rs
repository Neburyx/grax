//! The runtime legs: ordinary nextest over the workspace, the `graxbench` library and binaries, and
//! the query package's library and test targets.

use super::targets::Selection;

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

pub fn nextest_args(leg: RuntimeLeg, selection: &Selection) -> Vec<String> {
    let mut args = base();
    match leg {
        RuntimeLeg::Workspace => {
            extend(
                &mut args,
                &[
                    "--workspace",
                    "--exclude",
                    "grax-query",
                    "--exclude",
                    "graxbench",
                ],
            );
        }
        RuntimeLeg::Bench => extend(&mut args, &["-p", "graxbench", "--lib", "--bins"]),
        RuntimeLeg::Query => query_targets(&mut args, selection),
    }
    args
}

#[cfg(test)]
mod tests {
    use super::*;

    fn selection() -> Selection {
        Selection {
            query_tests: vec!["phase4_agg".to_owned(), "phase6b_gate".to_owned()],
        }
    }

    const HEAD: &str = "nextest run --locked --profile default --no-fail-fast --no-tests=fail";

    #[test]
    fn the_workspace_leg_runs_every_test_outside_the_two_excluded_packages() {
        let args = nextest_args(RuntimeLeg::Workspace, &selection());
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
            nextest_args(RuntimeLeg::Bench, &selection()).join(" "),
            format!("{HEAD} -p graxbench --lib --bins")
        );
        assert_eq!(
            nextest_args(RuntimeLeg::Query, &selection()).join(" "),
            format!("{HEAD} -p grax-query --lib --test phase4_agg --test phase6b_gate")
        );
    }
}
