//! Who may depend on an engine crate.
//!
//! `rocksdb` is a direct dependency of the storage layer alone, and neither the engine-free core nor
//! wire reaches an engine by any path. The removed engine is declared by no package and resolves
//! nowhere. The form of the `rocksdb` declaration is pinned by [`super::check_rocksdb_declaration`].
//!
//! The evidence is read twice. The declarations in `cargo metadata --no-deps` show a dependency that
//! never resolves, such as an optional one nothing enables; the resolved graph shows who really
//! depends on each engine, by edge kind, so a dev or build edge or a new dependent is seen even if
//! its declaration looks harmless. A rule over the packages that a test-only feature enables is not
//! made here.

use std::collections::BTreeSet;

use super::resolved_graph::{load_resolved, ResolvedGraph};
use super::{cargo_stdout, DependencyKind, Violation, REMOVED_ENGINE, ROCKSDB, STORAGE};

/// The packages that may depend on `rocksdb`: the storage layer alone. The check also requires each
/// of them in `cargo metadata`, so evidence with no packages cannot pass.
pub const OWNERS: [&str; 1] = [STORAGE];

/// The engine-free leaves: no path from either reaches an engine.
pub const LEAVES: [&str; 2] = ["grax-core", "grax-wire"];

/// One declaration of the removed engine as a dependency.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EngineDeclaration {
    pub package: String,
    pub kind: DependencyKind,
}

/// The workspace packages and every declaration of the removed engine among their dependency tables.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct OwnershipEvidence {
    pub packages: BTreeSet<String>,
    pub declarations: Vec<EngineDeclaration>,
}

fn kind_name(kind: DependencyKind) -> &'static str {
    match kind {
        DependencyKind::Normal => "normal",
        DependencyKind::Dev => "dev",
        DependencyKind::Build => "build",
    }
}

/// Read `cargo metadata --no-deps` output. Anything missing or ill-typed is a violation, never an
/// empty result.
pub fn parse_engine_declarations(json: &str) -> Result<OwnershipEvidence, Violation> {
    let malformed = |what: &str| Violation(format!("malformed cargo metadata: {what}"));
    let document: serde_json::Value =
        serde_json::from_str(json).map_err(|error| malformed(&error.to_string()))?;
    let packages = document["packages"]
        .as_array()
        .ok_or_else(|| malformed("no `packages` array"))?;
    let mut evidence = OwnershipEvidence::default();
    for package in packages {
        let name = package["name"]
            .as_str()
            .ok_or_else(|| malformed("a package has no name"))?;
        evidence.packages.insert(name.to_owned());
        let dependencies = package["dependencies"]
            .as_array()
            .ok_or_else(|| malformed(&format!("`{name}` has no `dependencies` array")))?;
        for dependency in dependencies {
            if dependency["name"].as_str() != Some(REMOVED_ENGINE) {
                continue;
            }
            let field = |key: &str| malformed(&format!("`{name}` {REMOVED_ENGINE} lacks `{key}`"));
            // Cargo always emits the key: a missing one is not the same as `null`.
            let kind = match dependency.get("kind") {
                Some(serde_json::Value::Null) => DependencyKind::Normal,
                Some(serde_json::Value::String(kind)) if kind == "dev" => DependencyKind::Dev,
                Some(serde_json::Value::String(kind)) if kind == "build" => DependencyKind::Build,
                _ => return Err(field("kind")),
            };
            evidence.declarations.push(EngineDeclaration {
                package: name.to_owned(),
                kind,
            });
        }
    }
    Ok(evidence)
}

/// No package declares the removed engine, in any dependency table.
pub fn check_engine_declarations(evidence: &OwnershipEvidence) -> Vec<Violation> {
    let mut violations = Vec::new();
    for owner in OWNERS {
        if !evidence.packages.contains(owner) {
            violations.push(Violation(format!(
                "incomplete graph evidence: {owner} is not in the cargo metadata packages"
            )));
        }
    }
    violations.extend(evidence.declarations.iter().map(|declaration| {
        Violation(format!(
            "{} declares {REMOVED_ENGINE} ({} dependency), which no package may",
            declaration.package,
            kind_name(declaration.kind)
        ))
    }));
    violations
}

/// The direct dependents `rocksdb` must have, with their edge kinds.
fn expected_dependents() -> BTreeSet<(&'static str, &'static str)> {
    OWNERS.iter().map(|owner| (*owner, "normal")).collect()
}

/// In the resolved graph, `rocksdb`'s direct dependents are exactly the owners, each through a normal
/// edge, and the removed engine does not resolve. Edges are compared as a set, so an edge written both
/// plainly and for a target counts once.
pub fn check_engine_dependents(graph: &ResolvedGraph) -> Vec<Violation> {
    let mut violations = Vec::new();
    let actual: BTreeSet<(&str, &str)> = graph
        .dependents(ROCKSDB)
        .into_iter()
        .map(|(name, kind)| (name, kind_name(kind)))
        .collect();
    let expected = expected_dependents();
    for (name, kind) in actual.difference(&expected) {
        violations.push(Violation(format!(
            "{name} depends on {ROCKSDB} ({kind}), which only {} may",
            expected
                .iter()
                .map(|(owner, _)| *owner)
                .collect::<Vec<_>>()
                .join(" and ")
        )));
    }
    for (name, kind) in expected.difference(&actual) {
        violations.push(Violation(format!(
            "{name} no longer depends on {ROCKSDB} ({kind})"
        )));
    }
    if graph.packages.contains(REMOVED_ENGINE) {
        let dependents: BTreeSet<String> = graph
            .dependents(REMOVED_ENGINE)
            .into_iter()
            .map(|(name, kind)| format!("{name} ({})", kind_name(kind)))
            .collect();
        violations.push(Violation(format!(
            "{REMOVED_ENGINE} resolves (direct dependents: {})",
            dependents.into_iter().collect::<Vec<_>>().join(", ")
        )));
    }
    violations
}

/// Every package reachable from `start` through an edge of any kind, `start` excluded.
fn reachable<'a>(graph: &'a ResolvedGraph, start: &str) -> BTreeSet<&'a str> {
    let mut seen: BTreeSet<&str> = BTreeSet::new();
    let mut pending = vec![start];
    while let Some(current) = pending.pop() {
        for (from, to, _) in &graph.edges {
            if from == current && to != start && seen.insert(to.as_str()) {
                pending.push(to.as_str());
            }
        }
    }
    seen
}

/// Neither engine-free leaf reaches an engine through any edge, whatever its kind. A leaf that is not
/// in the graph is incomplete evidence, never a pass.
pub fn check_engine_free_leaves(graph: &ResolvedGraph) -> Vec<Violation> {
    let mut violations = Vec::new();
    for leaf in LEAVES {
        if !graph.packages.contains(leaf) {
            violations.push(Violation(format!(
                "incomplete graph evidence: {leaf} is not in the resolve"
            )));
            continue;
        }
        let reached = reachable(graph, leaf);
        for engine in [REMOVED_ENGINE, ROCKSDB] {
            if reached.contains(engine) {
                violations.push(Violation(format!(
                    "{leaf} reaches {engine}, but must stay engine-free"
                )));
            }
        }
    }
    violations
}

/// The ownership rules over live evidence: the declarations, then the resolve.
pub fn engine_ownership_violations() -> Vec<Violation> {
    let mut violations = Vec::new();
    match cargo_stdout(&["metadata", "--locked", "--no-deps", "--format-version", "1"])
        .and_then(|json| parse_engine_declarations(&json))
    {
        Ok(evidence) => violations.extend(check_engine_declarations(&evidence)),
        Err(error) => violations.push(error),
    }
    match load_resolved() {
        Ok(graph) => {
            violations.extend(check_engine_dependents(&graph));
            violations.extend(check_engine_free_leaves(&graph));
        }
        Err(error) => violations.push(error),
    }
    violations
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{json, Value};

    const BENCH: &str = "graxbench";
    const CLI: &str = "grax-cli";

    const FOREIGN: [&str; 6] = [
        "grax",
        "grax-core",
        "grax-wire",
        "grax-query",
        "grax-server",
        "grax-testkit",
    ];

    fn engine_dependency(name: &str, kind: Value) -> Value {
        json!({ "name": name, "kind": kind })
    }

    fn package(name: &str, dependencies: Vec<Value>) -> Value {
        json!({ "name": name, "dependencies": dependencies })
    }

    /// A metadata document with the reviewed ownership: the storage layer declares `rocksdb` and no
    /// package declares the removed engine.
    fn correct() -> Value {
        let mut packages = vec![
            package(STORAGE, vec![engine_dependency(ROCKSDB, Value::Null)]),
            package(BENCH, vec![]),
            package(CLI, vec![]),
        ];
        for name in FOREIGN {
            packages.push(package(name, vec![]));
        }
        json!({ "packages": packages })
    }

    fn package_mut<'a>(document: &'a mut Value, name: &str) -> &'a mut Value {
        document["packages"]
            .as_array_mut()
            .unwrap()
            .iter_mut()
            .find(|package| package["name"] == name)
            .unwrap()
    }

    fn violations(document: &Value) -> Vec<Violation> {
        check_engine_declarations(&parse_engine_declarations(&document.to_string()).unwrap())
    }

    fn only_message(document: &Value) -> String {
        let found = violations(document);
        assert_eq!(found.len(), 1, "{found:?}");
        found[0].0.clone()
    }

    #[test]
    fn the_reviewed_ownership_passes() {
        assert_eq!(violations(&correct()), Vec::new());
    }

    #[test]
    fn no_package_declares_the_removed_engine() {
        for name in [STORAGE, BENCH, CLI].into_iter().chain(FOREIGN) {
            for (kind, shown) in [
                (Value::Null, "normal"),
                (json!("dev"), "dev"),
                (json!("build"), "build"),
            ] {
                let mut document = correct();
                package_mut(&mut document, name)["dependencies"] =
                    json!([engine_dependency(REMOVED_ENGINE, kind)]);
                assert_eq!(
                    only_message(&document),
                    format!(
                        "{name} declares {REMOVED_ENGINE} ({shown} dependency), which no package may"
                    )
                );
            }
        }
    }

    #[test]
    fn metadata_without_an_owner_is_incomplete_evidence() {
        for owner in OWNERS {
            let mut document = correct();
            document["packages"]
                .as_array_mut()
                .unwrap()
                .retain(|package| package["name"] != owner);
            assert!(only_message(&document).contains("incomplete graph evidence"));
        }
    }

    #[test]
    fn malformed_declaration_evidence_is_rejected() {
        assert!(parse_engine_declarations("not json").is_err());
        assert!(parse_engine_declarations("{}").is_err());
        assert!(parse_engine_declarations(r#"{"packages": [{"dependencies": []}]}"#).is_err());
        let mut no_dependencies = correct();
        package_mut(&mut no_dependencies, STORAGE)
            .as_object_mut()
            .unwrap()
            .remove("dependencies");
        assert!(parse_engine_declarations(&no_dependencies.to_string()).is_err());
        for kind in [Some(json!("surprise")), None] {
            let mut declaration = engine_dependency(REMOVED_ENGINE, Value::Null);
            match kind {
                Some(kind) => declaration["kind"] = kind,
                None => {
                    declaration.as_object_mut().unwrap().remove("kind");
                }
            }
            let mut document = correct();
            package_mut(&mut document, STORAGE)["dependencies"] = json!([declaration]);
            assert!(parse_engine_declarations(&document.to_string()).is_err());
        }
    }

    use DependencyKind::{Build, Dev, Normal};

    fn graph(edges: &[(&str, &str, DependencyKind)]) -> ResolvedGraph {
        let mut packages: BTreeSet<String> = [LEAVES[0], LEAVES[1]]
            .into_iter()
            .map(str::to_owned)
            .collect();
        let mut resolved = ResolvedGraph::default();
        for (from, to, kind) in edges {
            packages.insert((*from).to_owned());
            packages.insert((*to).to_owned());
            resolved
                .edges
                .push(((*from).to_owned(), (*to).to_owned(), *kind));
        }
        resolved.packages = packages;
        resolved
    }

    fn reviewed() -> ResolvedGraph {
        graph(&[
            (LEAVES[1], LEAVES[0], Normal),
            (BENCH, STORAGE, Normal),
            (STORAGE, ROCKSDB, Normal),
        ])
    }

    fn graph_with(extra: &[(&str, &str, DependencyKind)]) -> ResolvedGraph {
        let mut resolved = reviewed();
        for (from, to, kind) in extra {
            resolved.packages.insert((*from).to_owned());
            resolved.packages.insert((*to).to_owned());
            resolved
                .edges
                .push(((*from).to_owned(), (*to).to_owned(), *kind));
        }
        resolved
    }

    #[test]
    fn the_expected_dependents_pass() {
        let resolved = reviewed();
        assert_eq!(check_engine_dependents(&resolved), Vec::new());
        assert_eq!(check_engine_free_leaves(&resolved), Vec::new());
    }

    #[test]
    fn a_second_dependent_of_an_engine_is_rejected() {
        for kind in [Normal, Dev, Build] {
            let resolved = graph_with(&[("grax-query", ROCKSDB, kind)]);
            let found = check_engine_dependents(&resolved);
            assert_eq!(found.len(), 1, "{found:?}");
            assert!(
                found[0].0.starts_with(&format!(
                    "grax-query depends on {ROCKSDB} ({})",
                    kind_name(kind)
                )),
                "{found:?}"
            );
        }
    }

    #[test]
    fn the_benchmark_harness_depending_on_the_engine_is_rejected() {
        let resolved = graph_with(&[(BENCH, ROCKSDB, Normal)]);
        let found = check_engine_dependents(&resolved);
        assert_eq!(
            found,
            [Violation(format!(
                "{BENCH} depends on {ROCKSDB} (normal), which only {STORAGE} may"
            ))]
        );
    }

    #[test]
    fn a_missing_or_reclassified_owner_dependent_is_rejected() {
        let mut resolved = reviewed();
        resolved
            .edges
            .retain(|(from, to, _)| !(from == STORAGE && to == ROCKSDB));
        let found = check_engine_dependents(&resolved);
        assert_eq!(found.len(), 1);
        assert!(found[0]
            .0
            .contains(&format!("{STORAGE} no longer depends on {ROCKSDB}")));

        for kind in [Dev, Build] {
            let mut resolved = reviewed();
            resolved
                .edges
                .iter_mut()
                .filter(|(_, to, _)| to == ROCKSDB)
                .for_each(|edge| edge.2 = kind);
            let found = check_engine_dependents(&resolved);
            assert_eq!(found.len(), 2, "{found:?}");
            assert!(found
                .iter()
                .any(|violation| violation.0.contains("no longer depends")));
            assert!(found
                .iter()
                .any(|violation| violation.0.contains(&format!("({})", kind_name(kind)))));
        }

        assert_eq!(check_engine_dependents(&ResolvedGraph::default()).len(), 1);
    }

    #[test]
    fn the_removed_engine_resolving_is_rejected() {
        let resolved = graph_with(&[(STORAGE, REMOVED_ENGINE, Normal)]);
        let found = check_engine_dependents(&resolved);
        assert_eq!(
            found,
            [Violation(format!(
                "{REMOVED_ENGINE} resolves (direct dependents: {STORAGE} (normal))"
            ))]
        );
    }

    #[test]
    fn an_edge_listed_twice_counts_once() {
        let mut resolved = reviewed();
        resolved
            .edges
            .push((STORAGE.to_owned(), ROCKSDB.to_owned(), Normal));
        assert_eq!(check_engine_dependents(&resolved), Vec::new());
    }

    #[test]
    fn a_leaf_reaching_an_engine_is_rejected() {
        // The wire leaf depends on the core leaf, so a path from the core reaches the engine from both.
        for engine in [REMOVED_ENGINE, ROCKSDB] {
            for leaf in LEAVES {
                let leaves_reaching = if leaf == LEAVES[0] { 2 } else { 1 };
                let direct = graph_with(&[(leaf, engine, Dev)]);
                let found = check_engine_free_leaves(&direct);
                assert_eq!(found.len(), leaves_reaching, "{found:?}");
                assert!(
                    found.contains(&Violation(format!(
                        "{leaf} reaches {engine}, but must stay engine-free"
                    ))),
                    "{found:?}"
                );
                let chained = graph_with(&[
                    (leaf, "helper", Normal),
                    ("helper", "inner", Build),
                    ("inner", engine, Normal),
                ]);
                assert_eq!(check_engine_free_leaves(&chained).len(), leaves_reaching);
            }
        }
    }

    #[test]
    fn a_leaf_missing_from_the_resolve_is_incomplete_evidence() {
        let mut resolved = reviewed();
        resolved.packages.remove(LEAVES[0]);
        let found = check_engine_free_leaves(&resolved);
        assert_eq!(found.len(), 1);
        assert!(found[0].0.starts_with("incomplete graph evidence"));
    }

    #[test]
    fn the_live_workspace_satisfies_the_ownership_policy() {
        assert_eq!(engine_ownership_violations(), Vec::new());
    }
}
