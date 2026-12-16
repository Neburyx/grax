//! The benchmark harness's reviewed shape: its target list and its dependency names.
//!
//! `graxbench` is not a product, but it is the one package whose manifest lists a binary that writes
//! raw engine rows. That binary is built only when the engine's backend feature is selected
//! (`required-features`), so a build that selects another backend does not contain it. This rule
//! pins every target of the package (kind and name, and the features a target requires) and every
//! dependency (kind and name) against a committed expectation, so a new target, a dropped gate or a
//! new dependency is a reviewed change and never a silent one.
//!
//! It reads `cargo metadata --no-deps`, the same evidence the support-forwarding rule reads. The
//! engine's name is spelled only at run time (see `perf_gate::seam_guard`), which is why the
//! expectation is a table here and not a text fixture.

use std::collections::BTreeSet;

use super::{cargo_stdout, check_pinned, Violation, BACKEND_FEATURE, ENGINE};

const PACKAGE: &str = "graxbench";

/// The one target that needs the engine's backend feature.
const GATED_TARGET: (&str, &str) = ("bin", "adjacency-key-ceiling");

/// Every target the package has, as (kind, name).
const TARGETS: [(&str, &str); 41] = [
    ("lib", "graxbench"),
    ("bin", "adjacency-key-ceiling"),
    ("bin", "db-space"),
    ("bin", "gen-csv"),
    ("bin", "grax-edge-ceiling"),
    ("bin", "grax-load"),
    ("bin", "grax-read"),
    ("bin", "grax-serve"),
    ("bin", "grax-write"),
    ("bin", "imdb-incremental"),
    ("bin", "imdb-incremental-unwind"),
    ("bin", "imdb-load"),
    ("bin", "imdb-load-rich"),
    ("bin", "imdb-load-rich-unwind"),
    ("bin", "imdb-load-unwind"),
    ("bin", "imdb-read"),
    ("bin", "pair-probe"),
    ("example", "probe-edge-creation"),
    ("test", "end_to_end"),
    ("test", "phase0_slice1_artifact_admission"),
    ("test", "phase6b_diff"),
    ("test", "phase6b_final_orchestration"),
    ("test", "phase6b_http_read_clients"),
    ("test", "phase6b_r15_acceptance"),
    ("test", "phase6b_r15_evidence"),
    ("test", "phase6b_r15_isolation"),
    ("test", "phase6b_r15_producers"),
    ("test", "phase6b_r15_resource_envelope"),
    ("test", "phase6b_r16_bolt_producer"),
    ("test", "phase6b_r16_evidence"),
    ("test", "phase6b_r16_grax_producers"),
    ("test", "phase6b_r16_isolation"),
    ("test", "phase6b_r16_package"),
    ("test", "phase6b_r16_parity"),
    ("test", "phase6b_r16_resume"),
    ("test", "phase6b_report_artifact"),
    ("test", "phase6b_report_producers"),
    ("test", "phase_r_slice7b_incremental_lifecycle"),
    ("test", "phase_r_slice7c_benchmark_measurements"),
    ("test", "restore_m1_read_smoke"),
    ("test", "spec_parity"),
];

/// Every normal dependency, by name; the engine crate is added at run time.
const NORMAL_DEPENDENCIES: [&str; 10] = [
    "grax",
    "grax-core",
    "grax-index",
    "grax-query",
    "grax-server",
    "grax-storage",
    "grax-traverse",
    "serde",
    "serde_json",
    "tokio",
];

/// Every dev dependency, by name.
const DEV_DEPENDENCIES: [&str; 1] = ["grax-testkit"];

fn target_line(kind: &str, name: &str, required: &[String]) -> String {
    if required.is_empty() {
        format!("target {kind} {name}")
    } else {
        format!("target {kind} {name} requires {}", required.join(","))
    }
}

/// The reviewed shape, one line per target and per dependency.
pub fn expected_shape() -> String {
    let mut lines: Vec<String> = TARGETS
        .iter()
        .map(|&(kind, name)| {
            let required = if (kind, name) == GATED_TARGET {
                vec![BACKEND_FEATURE.to_owned()]
            } else {
                Vec::new()
            };
            target_line(kind, name, &required)
        })
        .collect();
    lines.extend(
        NORMAL_DEPENDENCIES
            .iter()
            .chain(std::iter::once(&ENGINE))
            .map(|name| format!("dependency normal {name}")),
    );
    lines.extend(
        DEV_DEPENDENCIES
            .iter()
            .map(|name| format!("dependency dev {name}")),
    );
    lines.sort();
    lines.join("\n") + "\n"
}

/// The package's live shape from `cargo metadata --no-deps` output, in the same line form. Anything
/// missing or ill-typed is a violation, never an empty result.
pub fn live_shape(json: &str) -> Result<String, Violation> {
    let malformed = |what: String| Violation(format!("malformed cargo metadata: {what}"));
    let document: serde_json::Value =
        serde_json::from_str(json).map_err(|error| malformed(error.to_string()))?;
    let packages = document["packages"]
        .as_array()
        .ok_or_else(|| malformed("no `packages` array".to_owned()))?;
    let package = packages
        .iter()
        .find(|package| package["name"] == PACKAGE)
        .ok_or_else(|| {
            Violation(format!(
                "incomplete graph evidence: {PACKAGE} is not in the cargo metadata packages"
            ))
        })?;
    let strings = |value: &serde_json::Value, what: &str| -> Result<Vec<String>, Violation> {
        value
            .as_array()
            .ok_or_else(|| malformed(format!("{what} is not a list")))?
            .iter()
            .map(|item| {
                item.as_str()
                    .map(str::to_owned)
                    .ok_or_else(|| malformed(format!("{what} has a non-text member")))
            })
            .collect()
    };
    let mut lines = BTreeSet::new();
    let targets = package["targets"]
        .as_array()
        .ok_or_else(|| malformed(format!("`{PACKAGE}` has no `targets` array")))?;
    for target in targets {
        let name = target["name"]
            .as_str()
            .ok_or_else(|| malformed("a target has no name".to_owned()))?;
        let kind = strings(&target["kind"], &format!("target `{name}` kind"))?.join(",");
        let mut required = match target.get("required-features") {
            None | Some(serde_json::Value::Null) => Vec::new(),
            Some(value) => strings(value, &format!("target `{name}` required-features"))?,
        };
        required.sort();
        lines.insert(target_line(&kind, name, &required));
    }
    let dependencies = package["dependencies"]
        .as_array()
        .ok_or_else(|| malformed(format!("`{PACKAGE}` has no `dependencies` array")))?;
    for dependency in dependencies {
        let name = dependency["name"]
            .as_str()
            .ok_or_else(|| malformed("a dependency has no name".to_owned()))?;
        let kind = match dependency.get("kind") {
            Some(serde_json::Value::Null) => "normal",
            Some(serde_json::Value::String(kind)) if kind == "dev" => "dev",
            Some(serde_json::Value::String(kind)) if kind == "build" => "build",
            _ => {
                return Err(malformed(format!(
                    "dependency `{name}` has an unknown kind"
                )))
            }
        };
        lines.insert(format!("dependency {kind} {name}"));
    }
    Ok(lines.into_iter().collect::<Vec<_>>().join("\n") + "\n")
}

/// The live shape must equal the reviewed one.
pub fn check_shape(json: &str) -> Vec<Violation> {
    match live_shape(json) {
        Ok(live) => check_pinned(
            &format!("the reviewed {PACKAGE} target and dependency list"),
            &expected_shape(),
            &live,
        )
        .into_iter()
        .collect(),
        Err(violation) => vec![violation],
    }
}

/// The rule over live evidence.
pub fn graxbench_shape_violations() -> Vec<Violation> {
    match cargo_stdout(&["metadata", "--locked", "--no-deps", "--format-version", "1"]) {
        Ok(json) => check_shape(&json),
        Err(violation) => vec![violation],
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{json, Value};

    /// A metadata document whose `graxbench` package has exactly the reviewed shape.
    fn correct() -> Value {
        let targets: Vec<Value> = TARGETS
            .iter()
            .map(|&(kind, name)| {
                let mut target = json!({ "name": name, "kind": [kind] });
                if (kind, name) == GATED_TARGET {
                    target["required-features"] = json!([BACKEND_FEATURE]);
                }
                target
            })
            .collect();
        let dependency = |name: &str, kind: Value| json!({ "name": name, "kind": kind });
        let mut dependencies: Vec<Value> = NORMAL_DEPENDENCIES
            .iter()
            .chain(std::iter::once(&ENGINE))
            .map(|name| dependency(name, Value::Null))
            .collect();
        dependencies.extend(
            DEV_DEPENDENCIES
                .iter()
                .map(|name| dependency(name, json!("dev"))),
        );
        json!({ "packages": [
            { "name": "unrelated", "targets": [], "dependencies": [] },
            { "name": PACKAGE, "targets": targets, "dependencies": dependencies },
        ] })
    }

    fn package(document: &mut Value) -> &mut Value {
        &mut document["packages"][1]
    }

    fn violations(document: &Value) -> Vec<Violation> {
        check_shape(&document.to_string())
    }

    fn only_message(document: &Value) -> String {
        let found = violations(document);
        assert_eq!(found.len(), 1, "{found:?}");
        found[0].0.clone()
    }

    #[test]
    fn the_reviewed_shape_passes_and_is_canonical() {
        assert_eq!(violations(&correct()), Vec::new());
        assert_eq!(
            live_shape(&correct().to_string()).unwrap(),
            expected_shape()
        );
        let expected = expected_shape();
        assert_eq!(expected.lines().count(), 41 + 11 + 1);
        assert!(expected.contains(&format!(
            "target bin adjacency-key-ceiling requires {BACKEND_FEATURE}\n"
        )));
    }

    #[test]
    fn a_new_or_missing_target_is_rejected() {
        let mut document = correct();
        package(&mut document)["targets"]
            .as_array_mut()
            .unwrap()
            .push(json!({ "name": "another-bin", "kind": ["bin"] }));
        assert!(only_message(&document).contains("target bin another-bin"));

        let mut document = correct();
        package(&mut document)["targets"]
            .as_array_mut()
            .unwrap()
            .remove(2);
        assert!(only_message(&document).contains("target bin db-space"));
    }

    #[test]
    fn a_target_that_changes_kind_is_rejected() {
        let mut document = correct();
        package(&mut document)["targets"][2]["kind"] = json!(["example"]);
        let message = only_message(&document);
        assert!(message.contains("target bin db-space"), "{message}");
        assert!(message.contains("target example db-space"), "{message}");
    }

    #[test]
    fn the_gated_target_must_keep_exactly_its_required_feature() {
        let mut document = correct();
        let gated = &mut package(&mut document)["targets"][1];
        gated.as_object_mut().unwrap().remove("required-features");
        assert!(only_message(&document).contains("adjacency-key-ceiling"));

        let mut document = correct();
        package(&mut document)["targets"][1]["required-features"] = json!(["default"]);
        assert!(only_message(&document).contains("requires default"));

        let mut document = correct();
        package(&mut document)["targets"][1]["required-features"] =
            json!([BACKEND_FEATURE, "extra"]);
        assert!(only_message(&document).contains("extra"));

        let mut document = correct();
        package(&mut document)["targets"][3]["required-features"] = json!([BACKEND_FEATURE]);
        assert!(only_message(&document).contains("target bin gen-csv requires"));
    }

    #[test]
    fn a_new_missing_or_changed_dependency_is_rejected() {
        let mut document = correct();
        package(&mut document)["dependencies"]
            .as_array_mut()
            .unwrap()
            .push(json!({ "name": "another-crate", "kind": null }));
        assert!(only_message(&document).contains("dependency normal another-crate"));

        let mut document = correct();
        package(&mut document)["dependencies"]
            .as_array_mut()
            .unwrap()
            .remove(0);
        assert!(only_message(&document).contains("\"dependency normal grax\""));

        let mut document = correct();
        package(&mut document)["dependencies"][0]["kind"] = json!("build");
        let message = only_message(&document);
        assert!(message.contains("dependency build grax"), "{message}");
    }

    #[test]
    fn missing_or_ill_typed_evidence_is_a_violation() {
        let mut document = correct();
        document["packages"].as_array_mut().unwrap().remove(1);
        assert!(only_message(&document).contains("incomplete graph evidence"));

        let mut document = correct();
        package(&mut document)
            .as_object_mut()
            .unwrap()
            .remove("targets");
        assert!(only_message(&document).contains("no `targets` array"));

        let mut document = correct();
        package(&mut document)["targets"][0]["kind"] = json!("lib");
        assert!(only_message(&document).contains("is not a list"));

        let mut document = correct();
        package(&mut document)["dependencies"][0]["kind"] = json!("surprise");
        assert!(only_message(&document).contains("unknown kind"));

        assert!(check_shape("not json")[0]
            .0
            .contains("malformed cargo metadata"));
        assert!(check_shape("{}")[0].0.contains("no `packages` array"));
    }
}
