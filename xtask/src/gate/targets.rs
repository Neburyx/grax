//! The gate's compile and selection exclusions, checked against `cargo metadata`, and the Clippy
//! legs they produce.

use serde_json::Value;

/// A recorded exclusion: a target the gate compiles but neither lints nor runs. The list is empty
/// and a new entry fails the unrecorded-exclusion check unless it is recorded here.
#[derive(Clone, Copy, Debug)]
pub struct Exclusion {
    pub package: &'static str,
    pub kind: &'static str,
    pub name: &'static str,
    pub reason: &'static str,
}

pub const EXCLUSIONS: [Exclusion; 0] = [];

/// The packages whose targets the gate selects one by one; every other package is linted and run
/// as a whole.
const GATED_PACKAGES: [&str; 2] = ["grax-query", "graxbench"];

/// What the selectively linted packages contribute, validated against the metadata.
#[derive(Debug, PartialEq, Eq)]
pub struct Selection {
    /// `grax-query` test targets outside the exclusions, in metadata order.
    pub query_tests: Vec<String>,
    /// `graxbench` test targets outside the exclusions, in metadata order.
    pub bench_tests: Vec<String>,
    /// `graxbench` example targets outside the exclusions, in metadata order.
    pub bench_examples: Vec<String>,
}

type Target = (String, String, String);

/// `(package, kind, name)` of every target, with one entry per kind.
fn targets(metadata: &Value) -> Result<Vec<Target>, String> {
    let packages = metadata["packages"]
        .as_array()
        .ok_or("cargo metadata has no packages array")?;
    let mut all = Vec::new();
    for package in packages {
        let name = package["name"].as_str().ok_or("a package has no name")?;
        let targets = package["targets"]
            .as_array()
            .ok_or_else(|| format!("package {name} has no targets array"))?;
        for target in targets {
            let target_name = target["name"]
                .as_str()
                .ok_or_else(|| format!("a {name} target has no name"))?;
            let kinds = target["kind"]
                .as_array()
                .ok_or_else(|| format!("{name} target {target_name} has no kind"))?;
            if kinds.is_empty() {
                return Err(format!(
                    "{name} target {target_name} has an empty kind list"
                ));
            }
            for kind in kinds {
                let kind = kind
                    .as_str()
                    .ok_or_else(|| format!("{name} target {target_name} has a non-string kind"))?;
                all.push((name.to_owned(), kind.to_owned(), target_name.to_owned()));
            }
        }
    }
    Ok(all)
}

fn excluded(exclusions: &[Exclusion], package: &str, kind: &str, name: &str) -> bool {
    exclusions.iter().any(|exclusion| {
        exclusion.package == package && exclusion.kind == kind && exclusion.name == name
    })
}

impl Selection {
    pub fn from_metadata(metadata: &Value) -> Result<Self, String> {
        Self::from_metadata_with(metadata, &EXCLUSIONS)
    }

    fn from_metadata_with(metadata: &Value, exclusions: &[Exclusion]) -> Result<Self, String> {
        let all = targets(metadata)?;
        for exclusion in exclusions {
            let matches = all
                .iter()
                .filter(|(package, kind, name)| {
                    package == exclusion.package && kind == exclusion.kind && name == exclusion.name
                })
                .count();
            if matches != 1 {
                return Err(format!(
                    "stale exclusion: {} {} {} matches {matches} targets",
                    exclusion.package, exclusion.kind, exclusion.name
                ));
            }
        }
        let has = |package: &str, kind: &str| {
            all.iter()
                .any(|(p, k, _)| p.as_str() == package && k.as_str() == kind)
        };
        for (package, kind, name) in &all {
            let unclassified = match package.as_str() {
                "graxbench" => {
                    !matches!(kind.as_str(), "lib" | "bin" | "test" | "example")
                        && !excluded(exclusions, package, kind, name)
                }
                "grax-query" => kind != "lib" && kind != "test",
                _ => false,
            };
            if unclassified {
                return Err(format!(
                    "unclassified target: {package} {kind} {name} is neither selected nor excluded"
                ));
            }
        }
        let named = |wanted_package: &str, wanted_kind: &str| -> Vec<String> {
            all.iter()
                .filter(|(package, kind, name)| {
                    package == wanted_package
                        && kind == wanted_kind
                        && !excluded(exclusions, package, kind, name)
                })
                .map(|(_, _, name)| name.clone())
                .collect()
        };
        let query_tests = named("grax-query", "test");
        let bench_tests = named("graxbench", "test");
        let bench_examples = named("graxbench", "example");
        for (what, present) in [
            ("grax-query library", has("grax-query", "lib")),
            ("grax-query test target", !query_tests.is_empty()),
            ("graxbench library", has("graxbench", "lib")),
            ("graxbench binary", has("graxbench", "bin")),
        ] {
            if !present {
                return Err(format!("empty selection: no {what}"));
            }
        }
        Ok(Self {
            query_tests,
            bench_tests,
            bench_examples,
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Leg {
    Workspace,
    Query,
    QueryUnit,
    Bench,
    BenchUnit,
    /// `grax-traverse` with its `control-test` feature on, so its gated code is linted.
    ControlTest,
    /// `grax-storage` and `graxbench` with their `edge-id-skip` feature on, likewise.
    EdgeIdSkip,
}

pub fn clippy_args(leg: Leg, selection: &Selection) -> Vec<String> {
    let mut args: Vec<String> = ["clippy", "--locked"].map(String::from).to_vec();
    let push = |args: &mut Vec<String>, items: &[&str]| {
        args.extend(items.iter().map(|item| (*item).to_owned()));
    };
    match leg {
        Leg::Workspace => push(
            &mut args,
            &[
                "--workspace",
                "--exclude",
                "grax-query",
                "--exclude",
                "graxbench",
                "--all-targets",
            ],
        ),
        Leg::Query => {
            push(&mut args, &["-p", "grax-query", "--lib"]);
            for test in &selection.query_tests {
                push(&mut args, &["--test", test]);
            }
        }
        Leg::QueryUnit => push(
            &mut args,
            &["-p", "grax-query", "--lib", "--profile", "test"],
        ),
        Leg::Bench => {
            push(&mut args, &["-p", "graxbench", "--lib", "--bins"]);
            for test in &selection.bench_tests {
                push(&mut args, &["--test", test]);
            }
            for example in &selection.bench_examples {
                push(&mut args, &["--example", example]);
            }
        }
        Leg::BenchUnit => push(
            &mut args,
            &["-p", "graxbench", "--lib", "--bins", "--profile", "test"],
        ),
        Leg::ControlTest => push(
            &mut args,
            &[
                "-p",
                "grax-traverse",
                "--all-targets",
                "--features",
                "control-test",
            ],
        ),
        Leg::EdgeIdSkip => push(
            &mut args,
            &[
                "-p",
                "grax-storage",
                "-p",
                "graxbench",
                "--lib",
                "--bin",
                "paired-driver",
                "--features",
                "grax-storage/edge-id-skip,graxbench/edge-id-skip",
                "--profile",
                "test",
            ],
        ),
    }
    push(&mut args, &["--no-deps", "--", "-D", "warnings"]);
    args
}

/// The arguments a leg uses to select one target of this kind; `None` for kinds no leg selects.
fn selector(kind: &str, name: &str) -> Option<Vec<String>> {
    match kind {
        "lib" => Some(vec!["--lib".to_owned()]),
        "bin" => Some(vec!["--bins".to_owned()]),
        "test" => Some(vec!["--test".to_owned(), name.to_owned()]),
        "example" => Some(vec!["--example".to_owned(), name.to_owned()]),
        _ => None,
    }
}

fn selects(args: &[String], package: &str, selector: &[String]) -> bool {
    args.windows(2).any(|pair| pair == ["-p", package])
        && args
            .windows(selector.len())
            .any(|window| window == selector)
}

/// Every target of a gated package outside the recorded exclusions that some clippy leg does not
/// lint, or (library, binary and test targets) some runtime leg does not run. Each is an
/// unrecorded exclusion, so a leg that drops a target fails instead of silently shrinking.
pub fn unrecorded_exclusions(
    metadata: &Value,
    exclusions: &[Exclusion],
    clippy: &[Vec<String>],
    nextest: &[Vec<String>],
) -> Result<Vec<String>, String> {
    let mut missing = Vec::new();
    for (package, kind, name) in targets(metadata)? {
        if !GATED_PACKAGES.contains(&package.as_str())
            || excluded(exclusions, &package, &kind, &name)
        {
            continue;
        }
        let Some(selector) = selector(&kind, &name) else {
            continue;
        };
        if !clippy.iter().any(|args| selects(args, &package, &selector)) {
            missing.push(format!(
                "{package} {kind} {name} is not linted by any clippy leg"
            ));
        }
        if kind != "example"
            && !nextest
                .iter()
                .any(|args| selects(args, &package, &selector))
        {
            missing.push(format!(
                "{package} {kind} {name} is not run by any runtime leg"
            ));
        }
    }
    Ok(missing)
}

/// The legs the unrecorded-exclusion check covers: clippy argument lists and nextest argument
/// lists, as the gate builds them.
fn checked_legs(selection: &Selection) -> (Vec<Vec<String>>, Vec<Vec<String>>) {
    use super::runtime::{nextest_args, RuntimeLeg};
    let clippy = [Leg::Query, Leg::Bench]
        .into_iter()
        .map(|leg| clippy_args(leg, selection))
        .collect();
    let nextest = [RuntimeLeg::Query, RuntimeLeg::Bench]
        .into_iter()
        .map(|leg| nextest_args(leg, selection))
        .collect();
    (clippy, nextest)
}

fn verify_with(
    metadata: &Value,
    exclusions: &[Exclusion],
    selection: &Selection,
) -> Result<(), String> {
    let (clippy, nextest) = checked_legs(selection);
    let missing = unrecorded_exclusions(metadata, exclusions, &clippy, &nextest)?;
    if missing.is_empty() {
        Ok(())
    } else {
        Err(format!("unrecorded exclusion: {}", missing.join("; ")))
    }
}

/// The unrecorded-exclusion check over the legs the gate really builds.
pub fn verify(metadata: &Value, selection: &Selection) -> Result<(), String> {
    verify_with(metadata, &EXCLUSIONS, selection)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn target(kind: &str, name: &str) -> Value {
        json!({ "kind": [kind], "name": name })
    }

    /// Two selectable query tests, a graxbench library, binary, two tests and an example.
    fn fixture() -> Value {
        let query = vec![
            target("lib", "grax_query"),
            target("test", "phase4_agg"),
            target("test", "phase4_scan"),
            target("test", "phase6b_gate"),
        ];
        let bench = vec![
            target("lib", "graxbench"),
            target("bin", "grax-read"),
            target("test", "end_to_end"),
            target("test", "spec_parity"),
            target("example", "probe-edge-creation"),
        ];
        let other = vec![target("lib", "grax_core"), target("bench", "smoke")];
        json!({ "packages": [
            { "name": "grax-core", "targets": other },
            { "name": "grax-query", "targets": query },
            { "name": "graxbench", "targets": bench },
        ]})
    }

    fn targets_of<'a>(metadata: &'a mut Value, package: &str) -> &'a mut Vec<Value> {
        metadata["packages"]
            .as_array_mut()
            .unwrap()
            .iter_mut()
            .find(|p| p["name"] == package)
            .unwrap()["targets"]
            .as_array_mut()
            .unwrap()
    }

    #[test]
    fn a_complete_fixture_selects_and_builds_every_leg() {
        let selection = Selection::from_metadata(&fixture()).unwrap();
        assert_eq!(
            selection.query_tests,
            ["phase4_agg", "phase4_scan", "phase6b_gate"]
        );
        assert_eq!(selection.bench_tests, ["end_to_end", "spec_parity"]);
        assert_eq!(selection.bench_examples, ["probe-edge-creation"]);
        assert_eq!(verify(&fixture(), &selection), Ok(()));
        let tail = "--no-deps -- -D warnings";
        let expect = |leg, middle: &str| {
            assert_eq!(
                clippy_args(leg, &selection).join(" "),
                format!("clippy --locked {middle} {tail}")
            );
        };
        expect(
            Leg::Workspace,
            "--workspace --exclude grax-query --exclude graxbench --all-targets",
        );
        expect(
            Leg::Query,
            "-p grax-query --lib --test phase4_agg --test phase4_scan --test phase6b_gate",
        );
        expect(Leg::QueryUnit, "-p grax-query --lib --profile test");
        expect(
            Leg::Bench,
            "-p graxbench --lib --bins --test end_to_end --test spec_parity \
             --example probe-edge-creation",
        );
        expect(Leg::BenchUnit, "-p graxbench --lib --bins --profile test");
        expect(
            Leg::ControlTest,
            "-p grax-traverse --all-targets --features control-test",
        );
        expect(
            Leg::EdgeIdSkip,
            "-p grax-storage -p graxbench --lib --bin paired-driver --features \
             grax-storage/edge-id-skip,graxbench/edge-id-skip --profile test",
        );
    }

    fn args(line: &str) -> Vec<String> {
        line.split(' ').map(String::from).collect()
    }

    #[test]
    fn a_target_dropped_from_a_leg_is_an_unrecorded_exclusion() {
        let metadata = fixture();
        let selection = Selection::from_metadata(&metadata).unwrap();
        let (clippy, nextest) = checked_legs(&selection);
        assert_eq!(
            unrecorded_exclusions(&metadata, &[], &clippy, &nextest),
            Ok(vec![])
        );

        let without = |legs: &[Vec<String>], dropped: &str| -> Vec<Vec<String>> {
            legs.iter()
                .map(|leg| {
                    let mut leg = leg.clone();
                    if let Some(at) = leg.iter().position(|arg| arg == dropped) {
                        leg.drain(at - 1..=at);
                    }
                    leg
                })
                .collect()
        };
        assert_eq!(
            unrecorded_exclusions(&metadata, &[], &without(&clippy, "spec_parity"), &nextest),
            Ok(vec![
                "graxbench test spec_parity is not linted by any clippy leg".to_owned()
            ])
        );
        assert_eq!(
            unrecorded_exclusions(&metadata, &[], &clippy, &without(&nextest, "spec_parity")),
            Ok(vec![
                "graxbench test spec_parity is not run by any runtime leg".to_owned()
            ])
        );
        assert_eq!(
            unrecorded_exclusions(
                &metadata,
                &[],
                &without(&clippy, "probe-edge-creation"),
                &nextest
            ),
            Ok(vec![
                "graxbench example probe-edge-creation is not linted by any clippy leg".to_owned()
            ])
        );
        // A leg for another package does not cover the target, and an unselected library fails.
        let other_package = vec![args("clippy -p grax-core --test spec_parity")];
        let missing =
            unrecorded_exclusions(&metadata, &[], &other_package, &[args("nextest run")]).unwrap();
        assert!(missing
            .contains(&"graxbench test spec_parity is not linted by any clippy leg".to_owned()));
        assert!(
            missing.contains(&"graxbench lib graxbench is not run by any runtime leg".to_owned())
        );
    }

    const RECORDED: Exclusion = Exclusion {
        package: "graxbench",
        kind: "test",
        name: "spec_parity",
        reason: "recorded for the fixture",
    };

    #[test]
    fn a_recorded_exclusion_is_left_out_of_the_legs_and_must_still_exist() {
        let metadata = fixture();
        let selection = Selection::from_metadata_with(&metadata, &[RECORDED]).unwrap();
        assert_eq!(selection.bench_tests, ["end_to_end"]);
        let (clippy, nextest) = checked_legs(&selection);
        assert!(clippy
            .iter()
            .chain(&nextest)
            .all(|leg| !leg.contains(&"spec_parity".to_owned())));
        assert_eq!(verify_with(&metadata, &[RECORDED], &selection), Ok(()));
        // The same selection without the record leaves the target unlinted and unrun.
        let error = verify_with(&metadata, &[], &selection).unwrap_err();
        assert!(error.starts_with("unrecorded exclusion: "), "{error}");
        assert!(error.contains("graxbench test spec_parity is not linted by any clippy leg"));
        assert!(error.contains("graxbench test spec_parity is not run by any runtime leg"));

        let mut vanished = fixture();
        targets_of(&mut vanished, "graxbench").retain(|t| t["name"] != "spec_parity");
        assert_eq!(
            Selection::from_metadata_with(&vanished, &[RECORDED]).unwrap_err(),
            "stale exclusion: graxbench test spec_parity matches 0 targets"
        );
    }

    #[test]
    fn an_unclassified_target_fails() {
        for (package, kind, name) in [
            ("graxbench", "bench", "new_bench"),
            ("graxbench", "cdylib", "new_cdylib"),
            ("grax-query", "example", "new_example"),
            ("grax-query", "bench", "new_bench"),
        ] {
            let mut metadata = fixture();
            targets_of(&mut metadata, package).push(target(kind, name));
            assert_eq!(
                Selection::from_metadata(&metadata).unwrap_err(),
                format!(
                    "unclassified target: {package} {kind} {name} is neither selected nor excluded"
                ),
            );
        }
    }

    #[test]
    fn an_empty_selection_fails() {
        let mut metadata = fixture();
        targets_of(&mut metadata, "grax-query").retain(|t| t["kind"][0] != "test");
        assert_eq!(
            Selection::from_metadata(&metadata).unwrap_err(),
            "empty selection: no grax-query test target"
        );
        let mut metadata = fixture();
        targets_of(&mut metadata, "graxbench").retain(|t| t["kind"][0] != "bin");
        assert_eq!(
            Selection::from_metadata(&metadata).unwrap_err(),
            "empty selection: no graxbench binary"
        );
        let metadata = json!({ "packages": [] });
        assert_eq!(
            Selection::from_metadata(&metadata).unwrap_err(),
            "empty selection: no grax-query library"
        );
    }

    #[test]
    fn a_second_unselectable_kind_cannot_escape_classification() {
        let mut metadata = fixture();
        targets_of(&mut metadata, "graxbench")
            .push(json!({ "kind": ["lib", "cdylib"], "name": "graxbench" }));
        assert_eq!(
            Selection::from_metadata(&metadata).unwrap_err(),
            "unclassified target: graxbench cdylib graxbench is neither selected nor excluded"
        );
    }

    #[test]
    fn malformed_metadata_fails() {
        assert_eq!(
            Selection::from_metadata(&json!({})).unwrap_err(),
            "cargo metadata has no packages array"
        );
        for package in ["grax-query", "graxbench"] {
            let mut metadata = fixture();
            targets_of(&mut metadata, package).push(json!({ "kind": [], "name": "hidden" }));
            assert_eq!(
                Selection::from_metadata(&metadata).unwrap_err(),
                format!("{package} target hidden has an empty kind list")
            );
        }
    }
}
