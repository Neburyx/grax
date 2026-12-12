//! The gate's compile and selection exclusions, checked against `cargo metadata`, and the Clippy
//! legs they produce.

use std::collections::BTreeSet;

use serde_json::Value;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Class {
    /// Does not compile; the census must observe exactly this class.
    CensusBlocked,
    /// OS-2: compiles, but the gate neither lints nor runs it.
    Os2,
    /// OS-2 inside the gate; the hand-built M1–M3 clauses lint and run it as a supplement.
    Os2SupplementVerified,
}

#[derive(Clone, Copy, Debug)]
pub struct Exclusion {
    pub package: &'static str,
    pub kind: &'static str,
    pub name: &'static str,
    pub class: Class,
    pub reason: &'static str,
}

const MANIFEST: &str = "absent plan/v1/6b benchmark manifest; M11 deferred (owner Q3)";
const OS2: &str = "OS-2: graxbench verified as library plus binaries; M8 carry";
const OS2_SUPPLEMENT: &str = "OS-2: linted and run by the hand-built M1-M3 supplements";

const fn bench_test(name: &'static str, class: Class, reason: &'static str) -> Exclusion {
    Exclusion {
        package: "graxbench",
        kind: "test",
        name,
        class,
        reason,
    }
}

pub const EXCLUSIONS: [Exclusion; 25] = [
    Exclusion {
        package: "grax-query",
        kind: "test",
        name: "phase6b_slice3",
        class: Class::CensusBlocked,
        reason: MANIFEST,
    },
    bench_test(
        "restore_m1_read_smoke",
        Class::Os2SupplementVerified,
        OS2_SUPPLEMENT,
    ),
    bench_test(
        "phase6b_http_read_clients",
        Class::Os2SupplementVerified,
        OS2_SUPPLEMENT,
    ),
    bench_test(
        "phase6b_r15_producers",
        Class::Os2SupplementVerified,
        OS2_SUPPLEMENT,
    ),
    bench_test(
        "phase6b_r16_grax_producers",
        Class::Os2SupplementVerified,
        OS2_SUPPLEMENT,
    ),
    bench_test(
        "phase_r_slice7c_benchmark_measurements",
        Class::Os2SupplementVerified,
        OS2_SUPPLEMENT,
    ),
    bench_test(
        "phase_r_slice7b_incremental_lifecycle",
        Class::Os2SupplementVerified,
        OS2_SUPPLEMENT,
    ),
    bench_test("end_to_end", Class::Os2, OS2),
    bench_test("phase0_slice1_artifact_admission", Class::Os2, OS2),
    bench_test("phase6b_diff", Class::Os2, OS2),
    bench_test("phase6b_final_orchestration", Class::Os2, OS2),
    bench_test("phase6b_r15_acceptance", Class::Os2, OS2),
    bench_test("phase6b_r15_evidence", Class::Os2, OS2),
    bench_test("phase6b_r15_isolation", Class::Os2, OS2),
    bench_test("phase6b_r15_resource_envelope", Class::Os2, OS2),
    bench_test("phase6b_r16_bolt_producer", Class::Os2, OS2),
    bench_test("phase6b_r16_evidence", Class::Os2, OS2),
    bench_test("phase6b_r16_isolation", Class::Os2, OS2),
    bench_test("phase6b_r16_package", Class::Os2, OS2),
    bench_test("phase6b_r16_parity", Class::Os2, OS2),
    bench_test("phase6b_r16_resume", Class::Os2, OS2),
    bench_test("phase6b_report_artifact", Class::Os2, OS2),
    bench_test("phase6b_report_producers", Class::Os2, OS2),
    bench_test("spec_parity", Class::Os2, OS2),
    Exclusion {
        package: "graxbench",
        kind: "example",
        name: "probe-edge-creation",
        class: Class::Os2,
        reason: OS2,
    },
];

/// The census's allowed set: `(package, test)` of every census-blocked exclusion.
pub fn census_blocked() -> BTreeSet<(String, String)> {
    EXCLUSIONS
        .iter()
        .filter(|exclusion| exclusion.class == Class::CensusBlocked)
        .map(|exclusion| (exclusion.package.to_owned(), exclusion.name.to_owned()))
        .collect()
}

/// What the selectively linted packages contribute, validated against the metadata.
#[derive(Debug, PartialEq, Eq)]
pub struct Selection {
    /// `grax-query` test targets outside the exclusions, in metadata order.
    pub query_tests: Vec<String>,
}

/// `(package, kind, name)` of every target, with one entry per kind.
fn targets(metadata: &Value) -> Result<Vec<(String, String, String)>, String> {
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

fn excluded(package: &str, kind: &str, name: &str) -> bool {
    EXCLUSIONS.iter().any(|exclusion| {
        exclusion.package == package && exclusion.kind == kind && exclusion.name == name
    })
}

impl Selection {
    pub fn from_metadata(metadata: &Value) -> Result<Self, String> {
        let all = targets(metadata)?;
        for exclusion in &EXCLUSIONS {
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
                "graxbench" => kind != "lib" && kind != "bin" && !excluded(package, kind, name),
                "grax-query" => kind != "lib" && kind != "test",
                _ => false,
            };
            if unclassified {
                return Err(format!(
                    "unclassified target: {package} {kind} {name} is neither selected nor excluded"
                ));
            }
        }
        let query_tests: Vec<String> = all
            .iter()
            .filter(|(package, kind, name)| {
                package == "grax-query" && kind == "test" && !excluded(package, kind, name)
            })
            .map(|(_, _, name)| name.clone())
            .collect();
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
        Ok(Self { query_tests })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Leg {
    Workspace,
    Query,
    QueryUnit,
    Bench,
    BenchUnit,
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
        Leg::Bench => push(&mut args, &["-p", "graxbench", "--lib", "--bins"]),
        Leg::BenchUnit => push(
            &mut args,
            &["-p", "graxbench", "--lib", "--bins", "--profile", "test"],
        ),
    }
    push(&mut args, &["--no-deps", "--", "-D", "warnings"]);
    args
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn target(kind: &str, name: &str) -> Value {
        json!({ "kind": [kind], "name": name })
    }

    /// Every excluded target, two selectable query tests, and a graxbench library and binary.
    fn fixture() -> Value {
        let mut query = vec![
            target("lib", "grax_query"),
            target("test", "phase4_agg"),
            target("test", "phase6b_slice3"),
            target("test", "phase6b_gate"),
        ];
        let mut bench = vec![target("lib", "graxbench"), target("bin", "grax-read")];
        for exclusion in EXCLUSIONS.iter().filter(|e| e.package == "graxbench") {
            bench.push(target(exclusion.kind, exclusion.name));
        }
        let other = vec![target("lib", "grax_core"), target("bench", "smoke")];
        query.shrink_to_fit();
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
    fn the_exclusion_classes_have_the_decided_membership() {
        let count = |class| EXCLUSIONS.iter().filter(|e| e.class == class).count();
        assert_eq!(count(Class::CensusBlocked), 1);
        assert_eq!(count(Class::Os2SupplementVerified), 6);
        assert_eq!(count(Class::Os2), 18);
        let unique: BTreeSet<_> = EXCLUSIONS
            .iter()
            .map(|e| (e.package, e.kind, e.name))
            .collect();
        assert_eq!(unique.len(), EXCLUSIONS.len());
        assert_eq!(
            census_blocked(),
            BTreeSet::from([("grax-query".to_owned(), "phase6b_slice3".to_owned())])
        );
    }

    #[test]
    fn a_complete_fixture_selects_and_builds_every_leg() {
        let selection = Selection::from_metadata(&fixture()).unwrap();
        assert_eq!(selection.query_tests, ["phase4_agg", "phase6b_gate"]);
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
            "-p grax-query --lib --test phase4_agg --test phase6b_gate",
        );
        expect(Leg::QueryUnit, "-p grax-query --lib --profile test");
        expect(Leg::Bench, "-p graxbench --lib --bins");
        expect(Leg::BenchUnit, "-p graxbench --lib --bins --profile test");
    }

    #[test]
    fn a_vanished_exclusion_is_stale() {
        let mut metadata = fixture();
        targets_of(&mut metadata, "graxbench").retain(|t| t["name"] != "spec_parity");
        assert_eq!(
            Selection::from_metadata(&metadata).unwrap_err(),
            "stale exclusion: graxbench test spec_parity matches 0 targets"
        );
        let mut metadata = fixture();
        targets_of(&mut metadata, "grax-query").retain(|t| t["name"] != "phase6b_slice3");
        assert!(Selection::from_metadata(&metadata)
            .unwrap_err()
            .starts_with("stale exclusion: grax-query test phase6b_slice3"));
    }

    #[test]
    fn an_unclassified_target_fails() {
        for (package, kind, name) in [
            ("graxbench", "test", "new_integration"),
            ("graxbench", "example", "new_example"),
            ("graxbench", "bench", "new_bench"),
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
        targets_of(&mut metadata, "grax-query")
            .retain(|t| t["kind"][0] != "test" || t["name"] == "phase6b_slice3");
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
        assert!(Selection::from_metadata(&metadata)
            .unwrap_err()
            .starts_with("stale exclusion: grax-query test phase6b_slice3"));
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
