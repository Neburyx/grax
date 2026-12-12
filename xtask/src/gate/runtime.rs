//! The runtime legs: ordinary nextest over the workspace with the exact testkit exclusions, the
//! `graxbench` library and binaries, and the query leg under the frozen V8 filterset.

use std::path::Path;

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

/// A test the ordinary leg excludes, with the substrings its failure must show.
#[derive(Clone, Copy, Debug)]
pub struct RuntimeExclusion {
    pub package: &'static str,
    pub binary: &'static str,
    pub test: &'static str,
    pub causes: &'static [&'static str],
    pub reason: &'static str,
}

/// The testkit runtime exclusions (owner Q2), each scoped to its binary.
pub const TESTKIT: [RuntimeExclusion; 4] = [
    RuntimeExclusion {
        package: "grax-testkit",
        binary: "phase0c_gate",
        test: "claude_md_has_commands",
        causes: &["tests/phase0c_gate.rs:48:", "kind: NotFound"],
        reason: "root CLAUDE.md absent",
    },
    RuntimeExclusion {
        package: "grax-testkit",
        binary: "phase0c_prop",
        test: "entity_semantics_match_vectors",
        causes: &["testkit/vectors/entity.json: No such file or directory"],
        reason: "testkit/vectors/entity.json absent",
    },
    RuntimeExclusion {
        package: "grax-testkit",
        binary: "phase0c_prop",
        test: "regimes_match_vectors",
        causes: &["testkit/vectors/eq.json: No such file or directory"],
        reason: "eq.json absent, the first of its missing inputs",
    },
    RuntimeExclusion {
        package: "grax-testkit",
        binary: "trybuild",
        test: "id_type_safety",
        causes: &["test tests/ui/retained_product_no_get_mut.rs ... mismatch"],
        reason: "rustc 1.90 diagnostic drift in retained_product_no_get_mut.stderr",
    },
];

impl RuntimeExclusion {
    pub fn filter(&self) -> String {
        format!(
            "(binary_id({}::{}) & test(={}))",
            self.package, self.binary, self.test
        )
    }
}

/// The union of the testkit exclusions, one binary-scoped term each.
pub fn testkit_filter() -> String {
    TESTKIT
        .iter()
        .map(RuntimeExclusion::filter)
        .collect::<Vec<_>>()
        .join(" | ")
}

/// The frozen V8 baseline, relative to the workspace root.
pub const V8_FILTERSET: &str = "plan/restore/V/V8-baseline.filterset";

/// The number of tests V8 recorded as failing.
pub const V8_COUNT: usize = 118;

/// Reads the V8 filterset from the tree; a missing or blank file fails.
pub fn read_v8(root: &Path) -> Result<String, String> {
    let path = root.join(V8_FILTERSET);
    let text = std::fs::read_to_string(&path)
        .map_err(|error| format!("cannot read {V8_FILTERSET}: {error}"))?;
    let text = text.trim();
    if text.is_empty() {
        return Err(format!("{V8_FILTERSET} is empty"));
    }
    Ok(text.to_owned())
}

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

pub fn nextest_args(leg: RuntimeLeg, selection: &Selection, v8: &str) -> Vec<String> {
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
                    "-E",
                ],
            );
            args.push(format!("not ({})", testkit_filter()));
        }
        RuntimeLeg::Bench => extend(&mut args, &["-p", "graxbench", "--lib", "--bins"]),
        RuntimeLeg::Query => {
            query_targets(&mut args, selection);
            args.push("-E".to_owned());
            args.push(v8.to_owned());
        }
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
    fn the_workspace_leg_excludes_exactly_the_four_binary_scoped_tests() {
        let args = nextest_args(RuntimeLeg::Workspace, &selection(), "unused");
        assert_eq!(
            args,
            HEAD.split(' ')
                .chain([
                    "--workspace",
                    "--exclude",
                    "grax-query",
                    "--exclude",
                    "graxbench",
                    "-E",
                    "not ((binary_id(grax-testkit::phase0c_gate) & test(=claude_md_has_commands)) \
                     | (binary_id(grax-testkit::phase0c_prop) & test(=entity_semantics_match_vectors)) \
                     | (binary_id(grax-testkit::phase0c_prop) & test(=regimes_match_vectors)) \
                     | (binary_id(grax-testkit::trybuild) & test(=id_type_safety)))",
                ])
                .collect::<Vec<_>>()
        );
    }

    #[test]
    fn the_bench_and_query_legs_select_their_targets() {
        assert_eq!(
            nextest_args(RuntimeLeg::Bench, &selection(), "unused").join(" "),
            format!("{HEAD} -p graxbench --lib --bins")
        );
        let args = nextest_args(RuntimeLeg::Query, &selection(), "not (x)");
        assert_eq!(
            args[..args.len() - 1].join(" "),
            format!("{HEAD} -p grax-query --lib --test phase4_agg --test phase6b_gate -E")
        );
        // The filterset is one argument, never split.
        assert_eq!(args.last().unwrap(), "not (x)");
    }

    #[test]
    fn a_missing_or_blank_filterset_fails() {
        let dir = std::env::temp_dir().join(format!("gate-v8-{}", std::process::id()));
        let file = dir.join(V8_FILTERSET);
        std::fs::create_dir_all(file.parent().unwrap()).unwrap();
        let _ = std::fs::remove_file(&file);
        assert!(read_v8(&dir).unwrap_err().starts_with("cannot read "));
        std::fs::write(&file, " \n\t\n").unwrap();
        assert_eq!(
            read_v8(&dir).unwrap_err(),
            format!("{V8_FILTERSET} is empty")
        );
        std::fs::write(&file, "not (x)\n").unwrap();
        assert_eq!(read_v8(&dir).unwrap(), "not (x)");
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn the_real_filterset_names_the_recorded_count() {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap();
        let v8 = read_v8(root).unwrap();
        assert_eq!(super::super::inverse::v8_terms(&v8), V8_COUNT);
    }
}
