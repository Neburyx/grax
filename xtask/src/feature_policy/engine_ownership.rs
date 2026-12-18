//! Who may depend on an engine crate: the ownership of the first engine.
//!
//! The first engine is a direct dependency of the storage layer alone, which reaches it through
//! `backend-<engine>`. No other package declares it, in any kind (the CLI says so in its own words),
//! and neither does the engine-free core or wire reach it by any path. The second engine is declared by
//! the storage layer alone too and is pinned by [`super::check_rocksdb_declaration`].
//!
//! The owners are read twice. The declarations in `cargo metadata --no-deps` show the form (optional,
//! normal, plain) and the features that enable the dependency; the resolved graph under each selection
//! shows who really depends on each engine, by edge kind, so a dev or build edge or a new dependent is
//! seen even if its declaration looks harmless. A rule over the packages that a test-only feature
//! enables is not made here.

use std::collections::{BTreeMap, BTreeSet};

use super::resolved_graph::{load_resolved, ResolvedGraph, Selection};
use super::{cargo_stdout, DependencyKind, Violation, BACKEND_FEATURE, ENGINE, ROCKSDB, STORAGE};

const CLI: &str = "grax-cli";

/// The packages that may declare the first engine: the storage layer.
pub const OWNERS: [&str; 1] = [STORAGE];

/// The engine-free leaves: no path from either reaches an engine.
pub const LEAVES: [&str; 2] = ["grax-core", "grax-wire"];

/// One declaration of the first engine as a dependency.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EngineDeclaration {
    pub package: String,
    pub kind: DependencyKind,
    pub optional: bool,
    pub target: Option<String>,
    pub renamed: bool,
}

/// The workspace packages, every declaration of the first engine among their dependency tables, and,
/// per package, the features whose entries name the engine.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct OwnershipEvidence {
    pub packages: BTreeSet<String>,
    pub declarations: Vec<EngineDeclaration>,
    pub engine_features: BTreeMap<String, BTreeSet<String>>,
}

fn kind_name(kind: DependencyKind) -> &'static str {
    match kind {
        DependencyKind::Normal => "normal",
        DependencyKind::Dev => "dev",
        DependencyKind::Build => "build",
    }
}

/// Whether a feature entry names the engine crate: `dep:<engine>`, `<engine>`, `<engine>/..` or
/// `<engine>?/..`.
fn names_engine(entry: &str) -> bool {
    let entry = entry.strip_prefix("dep:").unwrap_or(entry);
    let head = entry.split('/').next().unwrap_or(entry);
    head.strip_suffix('?').unwrap_or(head) == ENGINE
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
        let features = package["features"]
            .as_object()
            .ok_or_else(|| malformed(&format!("`{name}` has no `features` table")))?;
        for (feature, entries) in features {
            let entries = entries
                .as_array()
                .ok_or_else(|| malformed(&format!("`{name}` feature `{feature}` is not a list")))?;
            for entry in entries {
                let entry = entry.as_str().ok_or_else(|| {
                    malformed(&format!(
                        "`{name}` feature `{feature}` has a non-text entry"
                    ))
                })?;
                if names_engine(entry) {
                    evidence
                        .engine_features
                        .entry(name.to_owned())
                        .or_default()
                        .insert(feature.clone());
                }
            }
        }
        let dependencies = package["dependencies"]
            .as_array()
            .ok_or_else(|| malformed(&format!("`{name}` has no `dependencies` array")))?;
        for dependency in dependencies {
            if dependency["name"].as_str() != Some(ENGINE) {
                continue;
            }
            let field = |key: &str| malformed(&format!("`{name}` {ENGINE} lacks `{key}`"));
            // A key Cargo always emits must be present: a missing one is not the same as `null`.
            let nullable = |key: &str| match dependency.get(key) {
                Some(serde_json::Value::Null) => Ok(None),
                Some(serde_json::Value::String(text)) => Ok(Some(text.as_str())),
                _ => Err(field(key)),
            };
            let kind = match nullable("kind")? {
                None => DependencyKind::Normal,
                Some("dev") => DependencyKind::Dev,
                Some("build") => DependencyKind::Build,
                Some(_) => return Err(field("kind")),
            };
            evidence.declarations.push(EngineDeclaration {
                package: name.to_owned(),
                kind,
                optional: dependency["optional"]
                    .as_bool()
                    .ok_or_else(|| field("optional"))?,
                target: nullable("target")?.map(str::to_owned),
                renamed: nullable("rename")?.is_some(),
            });
        }
    }
    Ok(evidence)
}

/// Only the storage layer declares the first engine, once, as a plain optional normal dependency, and
/// `backend-<engine>` is its one feature that enables it. The CLI declares no engine crate.
pub fn check_engine_declarations(evidence: &OwnershipEvidence) -> Vec<Violation> {
    let mut violations = Vec::new();
    for owner in OWNERS {
        if !evidence.packages.contains(owner) {
            violations.push(Violation(format!(
                "incomplete graph evidence: {owner} is not in the cargo metadata packages"
            )));
        }
    }
    for declaration in &evidence.declarations {
        if OWNERS.contains(&declaration.package.as_str()) {
            continue;
        }
        let kind = kind_name(declaration.kind);
        violations.push(Violation(if declaration.package == CLI {
            format!("{CLI} declares {ENGINE} ({kind} dependency): the CLI declares no engine crate")
        } else {
            format!(
                "{} declares {ENGINE} ({kind} dependency), which only {STORAGE} may",
                declaration.package
            )
        }));
    }
    for owner in OWNERS
        .into_iter()
        .filter(|owner| evidence.packages.contains(*owner))
    {
        let own: Vec<&EngineDeclaration> = evidence
            .declarations
            .iter()
            .filter(|declaration| declaration.package == owner)
            .collect();
        match own.as_slice() {
            [] => violations.push(Violation(format!(
                "incomplete graph evidence: {owner} does not declare {ENGINE}"
            ))),
            [declaration] => {
                let form_ok = declaration.target.is_none()
                    && !declaration.renamed
                    && declaration.kind == DependencyKind::Normal
                    && declaration.optional;
                if !form_ok {
                    violations.push(Violation(format!(
                        "{owner} declares {ENGINE} as {} (optional: {}, target: {:?}, renamed: \
                         {}); only a plain optional normal dependency is allowed",
                        kind_name(declaration.kind),
                        declaration.optional,
                        declaration.target,
                        declaration.renamed
                    )));
                }
            }
            _ => violations.push(Violation(format!(
                "{owner} declares {ENGINE} {} times (exactly once is allowed)",
                own.len()
            ))),
        }
        let enabling = evidence
            .engine_features
            .get(owner)
            .cloned()
            .unwrap_or_default();
        for feature in enabling
            .iter()
            .filter(|feature| *feature != BACKEND_FEATURE)
        {
            violations.push(Violation(format!(
                "{owner} feature {feature} enables {ENGINE}; only {BACKEND_FEATURE} may"
            )));
        }
        if !enabling.contains(BACKEND_FEATURE) {
            violations.push(Violation(format!(
                "{owner} feature {BACKEND_FEATURE} does not enable {ENGINE}"
            )));
        }
    }
    violations
}

/// The direct dependents the selected engine must have, with their edge kinds.
fn expected_dependents() -> BTreeSet<(&'static str, &'static str)> {
    OWNERS.iter().map(|owner| (*owner, "normal")).collect()
}

/// In the resolved graph under `selection`, the selected engine's direct dependents are exactly the
/// owners, each through a normal edge, and the other engine does not resolve. Edges are compared as a
/// set, so an edge written both plainly and for a target counts once.
pub fn check_engine_dependents(selection: Selection, graph: &ResolvedGraph) -> Vec<Violation> {
    let mut violations = Vec::new();
    let label = selection.label();
    let engine = selection.engine();
    let actual: BTreeSet<(&str, &str)> = graph
        .dependents(engine)
        .into_iter()
        .map(|(name, kind)| (name, kind_name(kind)))
        .collect();
    let expected = expected_dependents();
    for (name, kind) in actual.difference(&expected) {
        violations.push(Violation(format!(
            "{name} depends on {engine} ({kind}) in the {label} selection, which only {} may",
            expected
                .iter()
                .map(|(owner, _)| *owner)
                .collect::<Vec<_>>()
                .join(" and ")
        )));
    }
    for (name, kind) in expected.difference(&actual) {
        violations.push(Violation(format!(
            "{name} no longer depends on {engine} ({kind}) in the {label} selection"
        )));
    }
    let other = selection.other_engine();
    if graph.packages.contains(other) {
        let dependents: BTreeSet<String> = graph
            .dependents(other)
            .into_iter()
            .map(|(name, kind)| format!("{name} ({})", kind_name(kind)))
            .collect();
        violations.push(Violation(format!(
            "{other} resolves in the {label} selection (direct dependents: {})",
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
pub fn check_engine_free_leaves(selection: Selection, graph: &ResolvedGraph) -> Vec<Violation> {
    let mut violations = Vec::new();
    for leaf in LEAVES {
        if !graph.packages.contains(leaf) {
            violations.push(Violation(format!(
                "incomplete graph evidence: {leaf} is not in the {} resolve",
                selection.label()
            )));
            continue;
        }
        let reached = reachable(graph, leaf);
        for engine in [ENGINE, ROCKSDB] {
            if reached.contains(engine) {
                violations.push(Violation(format!(
                    "{leaf} reaches {engine} in the {} selection, but must stay engine-free",
                    selection.label()
                )));
            }
        }
    }
    violations
}

/// The ownership rules over live evidence: the declarations, then each selection's resolve.
pub fn engine_ownership_violations() -> Vec<Violation> {
    let mut violations = Vec::new();
    match cargo_stdout(&["metadata", "--locked", "--no-deps", "--format-version", "1"])
        .and_then(|json| parse_engine_declarations(&json))
    {
        Ok(evidence) => violations.extend(check_engine_declarations(&evidence)),
        Err(error) => violations.push(error),
    }
    for selection in Selection::ALL {
        match load_resolved(selection) {
            Ok(graph) => {
                violations.extend(check_engine_dependents(selection, &graph));
                violations.extend(check_engine_free_leaves(selection, &graph));
            }
            Err(error) => violations.push(error),
        }
    }
    violations
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{json, Value};

    const BENCH: &str = "graxbench";

    const FOREIGN: [&str; 6] = [
        "grax",
        "grax-core",
        "grax-wire",
        "grax-query",
        "grax-server",
        "grax-testkit",
    ];

    fn engine_dependency(kind: Value, optional: bool) -> Value {
        json!({
            "name": ENGINE, "kind": kind, "optional": optional, "target": null, "rename": null,
        })
    }

    fn package(name: &str, features: Value, dependencies: Vec<Value>) -> Value {
        json!({ "name": name, "features": features, "dependencies": dependencies })
    }

    /// A metadata document with the reviewed ownership: the storage layer declares the engine, optional
    /// and enabled by the backend feature alone, and the harness only forwards its selection.
    fn correct() -> Value {
        let engine_entry = format!("dep:{ENGINE}");
        let mut packages = vec![
            package(
                STORAGE,
                json!({
                    BACKEND_FEATURE: [engine_entry],
                    "backend-rocksdb": ["dep:rocksdb"],
                    "default": [BACKEND_FEATURE],
                }),
                vec![
                    engine_dependency(Value::Null, true),
                    json!({ "name": ROCKSDB, "kind": null, "optional": true }),
                ],
            ),
            package(
                BENCH,
                json!({
                    BACKEND_FEATURE: [format!("{STORAGE}/{BACKEND_FEATURE}")],
                    "backend-rocksdb": [format!("{STORAGE}/backend-rocksdb")],
                    "default": [BACKEND_FEATURE],
                }),
                vec![],
            ),
            package(CLI, json!({ "default": [BACKEND_FEATURE] }), vec![]),
        ];
        for name in FOREIGN {
            packages.push(package(name, json!({}), vec![]));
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
    fn a_raw_engine_dependency_in_another_package_is_rejected() {
        for name in FOREIGN {
            let mut document = correct();
            package_mut(&mut document, name)["dependencies"] =
                json!([engine_dependency(Value::Null, false)]);
            let message = only_message(&document);
            assert_eq!(
                message,
                format!("{name} declares {ENGINE} (normal dependency), which only {STORAGE} may")
            );
        }
    }

    #[test]
    fn the_benchmark_harness_declaring_the_engine_is_rejected() {
        let mut document = correct();
        package_mut(&mut document, BENCH)["dependencies"] =
            json!([engine_dependency(Value::Null, true)]);
        package_mut(&mut document, BENCH)["features"][BACKEND_FEATURE] = json!([
            format!("dep:{ENGINE}"),
            format!("{STORAGE}/{BACKEND_FEATURE}")
        ]);
        assert_eq!(
            only_message(&document),
            format!("{BENCH} declares {ENGINE} (normal dependency), which only {STORAGE} may")
        );
    }

    #[test]
    fn a_dev_dependency_on_the_engine_is_rejected() {
        for (name, kind) in [
            ("grax-query", "dev"),
            ("grax", "dev"),
            ("grax-testkit", "build"),
        ] {
            let mut document = correct();
            package_mut(&mut document, name)["dependencies"] =
                json!([engine_dependency(json!(kind), false)]);
            let message = only_message(&document);
            assert!(message.contains(&format!("{name} declares {ENGINE} ({kind} dependency)")));
        }
    }

    #[test]
    fn the_cli_declaring_the_engine_gets_its_own_message() {
        for kind in [Value::Null, json!("dev"), json!("build")] {
            let mut document = correct();
            package_mut(&mut document, CLI)["dependencies"] =
                json!([engine_dependency(kind, true)]);
            let message = only_message(&document);
            assert!(
                message.contains("the CLI declares no engine crate"),
                "{message}"
            );
            assert!(message.starts_with(CLI), "{message}");
        }
    }

    #[test]
    fn an_owner_must_declare_the_engine_as_a_plain_optional_normal_dependency() {
        for owner in OWNERS {
            let mut document = correct();
            package_mut(&mut document, owner)["dependencies"][0]["optional"] = json!(false);
            assert!(only_message(&document).contains("optional: false"));
            for (key, value) in [
                ("kind", json!("dev")),
                ("kind", json!("build")),
                ("target", json!("cfg(unix)")),
                ("rename", json!("other_name")),
            ] {
                let mut document = correct();
                package_mut(&mut document, owner)["dependencies"][0][key] = value;
                let message = only_message(&document);
                assert!(
                    message.contains("only a plain optional normal dependency"),
                    "{message}"
                );
                assert!(message.starts_with(owner), "{message}");
            }
        }
    }

    #[test]
    fn the_engine_must_be_enabled_by_the_backend_feature_alone() {
        let entry = format!("dep:{ENGINE}");
        for owner in OWNERS {
            for planted in ["backend-rocksdb", "default"] {
                let mut document = correct();
                package_mut(&mut document, owner)["features"][planted]
                    .as_array_mut()
                    .unwrap()
                    .push(json!(entry));
                let message = only_message(&document);
                assert_eq!(
                    message,
                    format!(
                        "{owner} feature {planted} enables {ENGINE}; only {BACKEND_FEATURE} may"
                    )
                );
            }
            for planted in [
                format!("{ENGINE}/extra"),
                format!("{ENGINE}?/extra"),
                ENGINE.to_owned(),
            ] {
                let mut document = correct();
                package_mut(&mut document, owner)["features"]["default"]
                    .as_array_mut()
                    .unwrap()
                    .push(json!(planted));
                assert!(only_message(&document).contains("feature default enables"));
            }
            let mut document = correct();
            package_mut(&mut document, owner)["features"][BACKEND_FEATURE] =
                json!([format!("{STORAGE}/{BACKEND_FEATURE}")]);
            assert_eq!(
                only_message(&document),
                format!("{owner} feature {BACKEND_FEATURE} does not enable {ENGINE}")
            );
        }
        let mut document = correct();
        package_mut(&mut document, STORAGE)["features"]["backend-rocksdb"] =
            json!(["dep:rocksdb", entry.clone()]);
        package_mut(&mut document, STORAGE)["features"]["default"] =
            json!([BACKEND_FEATURE, entry]);
        assert_eq!(violations(&document).len(), 2);
    }

    #[test]
    fn an_owner_declaring_twice_or_not_at_all_is_rejected() {
        for owner in OWNERS {
            let mut document = correct();
            package_mut(&mut document, owner)["dependencies"] = json!([
                engine_dependency(Value::Null, true),
                engine_dependency(json!("dev"), true),
            ]);
            let message = only_message(&document);
            assert!(
                message.contains(&format!("declares {ENGINE} 2 times")),
                "{message}"
            );

            let mut document = correct();
            package_mut(&mut document, owner)["dependencies"] = json!([]);
            assert!(only_message(&document).contains("does not declare"));

            let mut document = correct();
            document["packages"]
                .as_array_mut()
                .unwrap()
                .retain(|package| package["name"] != owner);
            let found = violations(&document);
            assert!(
                found
                    .iter()
                    .any(|violation| violation.0.contains("incomplete graph evidence")),
                "{found:?}"
            );
        }
    }

    #[test]
    fn malformed_declaration_evidence_is_rejected() {
        assert!(parse_engine_declarations("not json").is_err());
        assert!(parse_engine_declarations("{}").is_err());
        let mut no_features = correct();
        package_mut(&mut no_features, STORAGE)
            .as_object_mut()
            .unwrap()
            .remove("features");
        assert!(parse_engine_declarations(&no_features.to_string()).is_err());
        let mut no_dependencies = correct();
        package_mut(&mut no_dependencies, STORAGE)
            .as_object_mut()
            .unwrap()
            .remove("dependencies");
        assert!(parse_engine_declarations(&no_dependencies.to_string()).is_err());
        let mut odd_kind = correct();
        package_mut(&mut odd_kind, STORAGE)["dependencies"][0]["kind"] = json!("surprise");
        assert!(parse_engine_declarations(&odd_kind.to_string()).is_err());
        let mut no_optional = correct();
        package_mut(&mut no_optional, STORAGE)["dependencies"][0]
            .as_object_mut()
            .unwrap()
            .remove("optional");
        assert!(parse_engine_declarations(&no_optional.to_string()).is_err());
        let mut odd_entry = correct();
        package_mut(&mut odd_entry, STORAGE)["features"]["default"] = json!([7]);
        assert!(parse_engine_declarations(&odd_entry.to_string()).is_err());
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

    fn reviewed(selection: Selection) -> ResolvedGraph {
        graph(&[
            (LEAVES[1], LEAVES[0], Normal),
            (BENCH, STORAGE, Normal),
            (STORAGE, selection.engine(), Normal),
        ])
    }

    fn graph_with(selection: Selection, extra: &[(&str, &str, DependencyKind)]) -> ResolvedGraph {
        let mut resolved = reviewed(selection);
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
    fn the_expected_dependents_pass_in_both_selections() {
        for selection in Selection::ALL {
            let resolved = reviewed(selection);
            assert_eq!(check_engine_dependents(selection, &resolved), Vec::new());
            assert_eq!(check_engine_free_leaves(selection, &resolved), Vec::new());
        }
    }

    #[test]
    fn a_second_dependent_of_an_engine_is_rejected() {
        for selection in Selection::ALL {
            for kind in [Normal, Dev, Build] {
                let resolved = graph_with(selection, &[("grax-query", selection.engine(), kind)]);
                let found = check_engine_dependents(selection, &resolved);
                assert_eq!(found.len(), 1, "{found:?}");
                assert!(
                    found[0].0.starts_with(&format!(
                        "grax-query depends on {} ({})",
                        selection.engine(),
                        kind_name(kind)
                    )),
                    "{found:?}"
                );
                assert!(found[0].0.contains(selection.label()));
            }
        }
    }

    #[test]
    fn the_benchmark_harness_depending_on_the_engine_is_rejected() {
        let resolved = graph_with(Selection::Default, &[(BENCH, ENGINE, Normal)]);
        let found = check_engine_dependents(Selection::Default, &resolved);
        assert_eq!(
            found,
            [Violation(format!(
                "{BENCH} depends on {ENGINE} (normal) in the default selection, which only \
                 {STORAGE} may"
            ))]
        );
    }

    #[test]
    fn a_missing_or_reclassified_owner_dependent_is_rejected() {
        let mut resolved = reviewed(Selection::Default);
        resolved
            .edges
            .retain(|(from, to, _)| !(from == STORAGE && to == ENGINE));
        let found = check_engine_dependents(Selection::Default, &resolved);
        assert_eq!(found.len(), 1);
        assert!(found[0]
            .0
            .contains(&format!("{STORAGE} no longer depends on {ENGINE}")));

        for kind in [Dev, Build] {
            let mut resolved = reviewed(Selection::Rocksdb);
            resolved
                .edges
                .iter_mut()
                .filter(|(_, to, _)| to == ROCKSDB)
                .for_each(|edge| edge.2 = kind);
            let found = check_engine_dependents(Selection::Rocksdb, &resolved);
            assert_eq!(found.len(), 2, "{found:?}");
            assert!(found
                .iter()
                .any(|violation| violation.0.contains("no longer depends")));
            assert!(found
                .iter()
                .any(|violation| violation.0.contains(&format!("({})", kind_name(kind)))));
        }

        let empty = ResolvedGraph::default();
        assert!(!check_engine_dependents(Selection::Default, &empty).is_empty());
        assert_eq!(check_engine_dependents(Selection::Rocksdb, &empty).len(), 1);
    }

    #[test]
    fn the_other_engine_resolving_in_a_selection_is_rejected() {
        for selection in Selection::ALL {
            let resolved = graph_with(selection, &[(STORAGE, selection.other_engine(), Normal)]);
            let found = check_engine_dependents(selection, &resolved);
            assert_eq!(found.len(), 1, "{found:?}");
            assert_eq!(
                found[0].0,
                format!(
                    "{} resolves in the {} selection (direct dependents: {STORAGE} (normal))",
                    selection.other_engine(),
                    selection.label()
                )
            );
        }
    }

    #[test]
    fn an_edge_listed_twice_counts_once() {
        let mut resolved = reviewed(Selection::Default);
        resolved
            .edges
            .push((STORAGE.to_owned(), ENGINE.to_owned(), Normal));
        assert_eq!(
            check_engine_dependents(Selection::Default, &resolved),
            Vec::new()
        );
    }

    #[test]
    fn a_leaf_reaching_an_engine_is_rejected() {
        // The wire leaf depends on the core leaf, so a path from the core reaches the engine from both.
        for engine in [ENGINE, ROCKSDB] {
            for leaf in LEAVES {
                let leaves_reaching = if leaf == LEAVES[0] { 2 } else { 1 };
                let direct = graph_with(Selection::Default, &[(leaf, engine, Dev)]);
                let found = check_engine_free_leaves(Selection::Default, &direct);
                assert_eq!(found.len(), leaves_reaching, "{found:?}");
                assert!(
                    found.contains(&Violation(format!(
                        "{leaf} reaches {engine} in the default selection, but must stay engine-free"
                    ))),
                    "{found:?}"
                );
                let chained = graph_with(
                    Selection::Rocksdb,
                    &[
                        (leaf, "helper", Normal),
                        ("helper", "inner", Build),
                        ("inner", engine, Normal),
                    ],
                );
                assert_eq!(
                    check_engine_free_leaves(Selection::Rocksdb, &chained).len(),
                    leaves_reaching
                );
            }
        }
    }

    #[test]
    fn a_leaf_missing_from_the_resolve_is_incomplete_evidence() {
        let mut resolved = reviewed(Selection::Default);
        resolved.packages.remove(LEAVES[0]);
        let found = check_engine_free_leaves(Selection::Default, &resolved);
        assert_eq!(found.len(), 1);
        assert!(found[0].0.starts_with("incomplete graph evidence"));
    }

    #[test]
    fn the_live_workspace_satisfies_the_ownership_policy() {
        assert_eq!(engine_ownership_violations(), Vec::new());
    }
}
