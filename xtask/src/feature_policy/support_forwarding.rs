//! Confinement of the test-only features along the packages that reach `grax-storage`: the consumers
//! (`grax-testkit`, `grax-index`, `grax-topology`, `grax-traverse`, `grax-query`, `grax-import`,
//! `grax`, `grax-cli`, `grax-server` and the benchmark harness), and `grax-storage`'s own dev edges.
//!
//! A test-only feature (`fault-injection`, `control-test`, `host-selectors`, `occupier-hold`,
//! `edge-id-skip`, `test-hooks`) is requested only by a pinned dependency edge, and no feature table turns one on,
//! except as [`FORWARDS`] pins. Both are read from the declarations in `cargo metadata`, so an
//! unreviewed edge, a feature request on an edge, or a `default` that enables a test feature is
//! visible there. The support crates' own builds are also read from the resolved graph in
//! `cargo tree`: what `grax-storage` actually resolves in them.
//!
//! The edges are written as path dependencies with `default-features = false`, because a member's
//! `default-features = false` on a `workspace = true` inherit is ignored.

use std::collections::{BTreeMap, BTreeSet};

use super::{
    cargo_stdout, keep_all, live_facts, names_with_label, DependencyKind, Facts, Read, RootedQuery,
    Violation, STORAGE,
};

/// A package that reaches `grax-storage`, with the test-only features it declares. Each must forward
/// what [`FORWARDS`] pins for it and otherwise nothing, and the package may declare no other feature.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Consumer {
    pub name: &'static str,
    pub features: &'static [&'static str],
}

const fn consumer(name: &'static str) -> Consumer {
    Consumer {
        name,
        features: &[],
    }
}

/// The packages that reach `grax-storage`.
pub const CONSUMERS: [Consumer; 10] = [
    consumer("grax-testkit"),
    consumer("grax-index"),
    consumer("grax-topology"),
    Consumer {
        name: "grax-traverse",
        features: &["control-test"],
    },
    Consumer {
        name: "grax-query",
        features: &["test-hooks"],
    },
    consumer("grax-import"),
    consumer("grax"),
    consumer("grax-cli"),
    Consumer {
        name: "grax-server",
        features: &["host-selectors", "occupier-hold"],
    },
    Consumer {
        name: "graxbench",
        features: &["edge-id-skip"],
    },
];

/// The test-only features that turn one on: (package, its feature, the member). The harness's is off
/// by default, like the storage feature it names, so that no ordinary build has either.
pub const FORWARDS: [(&str, &str, &str); 1] =
    [("graxbench", "edge-id-skip", "grax-storage/edge-id-skip")];

/// Whether a dependency on `name` makes the dependent backend-aware: `grax-storage` and every
/// consumer.
fn backend_aware(name: &str) -> bool {
    name == STORAGE || CONSUMERS.iter().any(|consumer| consumer.name == name)
}

/// One dependency edge that must be written out without `grax-storage`'s defaults.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Edge {
    pub from: &'static str,
    pub to: &'static str,
    pub kind: DependencyKind,
    /// The only features the edge may enable.
    pub features: &'static [&'static str],
}

const fn edge(from: &'static str, to: &'static str, kind: DependencyKind) -> Edge {
    with_features(from, to, kind, &[])
}

const fn with_features(
    from: &'static str,
    to: &'static str,
    kind: DependencyKind,
    features: &'static [&'static str],
) -> Edge {
    Edge {
        from,
        to,
        kind,
        features,
    }
}

/// Every dependency edge to a backend-aware package, pinned: `grax-storage`'s dev edges (including
/// its self-reference, which enables the test-only `fault-injection` feature), and each consumer's
/// edges to `grax-storage` and to the other consumers. An edge that is not listed fails the rule, so
/// a new one is a reviewed change.
pub const EDGES: [Edge; 50] = [
    edge(STORAGE, "grax-testkit", DependencyKind::Dev),
    edge(STORAGE, "grax-index", DependencyKind::Dev),
    edge(STORAGE, "grax-topology", DependencyKind::Dev),
    with_features(STORAGE, STORAGE, DependencyKind::Dev, &["fault-injection"]),
    edge("grax-testkit", "grax-topology", DependencyKind::Normal),
    edge("grax-testkit", STORAGE, DependencyKind::Normal),
    edge("grax-testkit", "grax", DependencyKind::Dev),
    edge("grax-index", STORAGE, DependencyKind::Normal),
    edge("grax-index", "grax-testkit", DependencyKind::Dev),
    edge("grax-topology", STORAGE, DependencyKind::Normal),
    edge("grax-traverse", STORAGE, DependencyKind::Normal),
    edge("grax-traverse", "grax-topology", DependencyKind::Normal),
    edge("grax-traverse", "grax-testkit", DependencyKind::Dev),
    edge("grax-query", "grax-index", DependencyKind::Normal),
    edge("grax-query", STORAGE, DependencyKind::Normal),
    edge("grax-query", "grax-topology", DependencyKind::Normal),
    edge("grax-query", "grax-traverse", DependencyKind::Normal),
    with_features(
        "grax-query",
        STORAGE,
        DependencyKind::Dev,
        &["fault-injection"],
    ),
    edge("grax-query", "grax-testkit", DependencyKind::Dev),
    with_features(
        "grax-query",
        "grax-traverse",
        DependencyKind::Dev,
        &["control-test"],
    ),
    edge("grax-import", "grax-query", DependencyKind::Normal),
    edge("grax-import", STORAGE, DependencyKind::Normal),
    with_features(
        "grax-import",
        STORAGE,
        DependencyKind::Dev,
        &["fault-injection"],
    ),
    edge("grax", "grax-index", DependencyKind::Normal),
    edge("grax", "grax-query", DependencyKind::Normal),
    edge("grax", STORAGE, DependencyKind::Normal),
    edge("grax", "grax-topology", DependencyKind::Normal),
    edge("grax", "grax-traverse", DependencyKind::Normal),
    with_features("grax", STORAGE, DependencyKind::Dev, &["fault-injection"]),
    edge("grax", "grax-testkit", DependencyKind::Dev),
    edge("grax-cli", "grax", DependencyKind::Normal),
    edge("grax-cli", "grax-import", DependencyKind::Normal),
    edge("grax-cli", "grax-query", DependencyKind::Normal),
    edge("grax-cli", STORAGE, DependencyKind::Normal),
    edge("grax-cli", "grax-testkit", DependencyKind::Dev),
    edge("grax-server", "grax", DependencyKind::Normal),
    edge("grax-server", "grax-query", DependencyKind::Normal),
    edge("grax-server", STORAGE, DependencyKind::Normal),
    edge("grax-server", "grax-cli", DependencyKind::Dev),
    with_features(
        "grax-server",
        "grax-query",
        DependencyKind::Dev,
        &["test-hooks"],
    ),
    with_features(
        "grax-server",
        "grax-server",
        DependencyKind::Dev,
        &["host-selectors", "occupier-hold"],
    ),
    with_features(
        "grax-server",
        STORAGE,
        DependencyKind::Dev,
        &["fault-injection"],
    ),
    edge("grax-server", "grax-testkit", DependencyKind::Dev),
    edge("graxbench", "grax", DependencyKind::Normal),
    edge("graxbench", "grax-index", DependencyKind::Normal),
    edge("graxbench", "grax-query", DependencyKind::Normal),
    edge("graxbench", "grax-server", DependencyKind::Normal),
    edge("graxbench", STORAGE, DependencyKind::Normal),
    edge("graxbench", "grax-traverse", DependencyKind::Normal),
    edge("graxbench", "grax-testkit", DependencyKind::Dev),
];

/// One dependency declaration between the packages this rule covers, as `cargo metadata` reports it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeclaredEdge {
    pub from: String,
    pub to: String,
    pub kind: DependencyKind,
    pub optional: bool,
    pub default_features: bool,
    pub features: BTreeSet<String>,
    pub target: Option<String>,
    pub renamed: bool,
}

/// Every package's feature table and the declarations among the packages the rule names.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ManifestEvidence {
    pub features: BTreeMap<String, BTreeMap<String, BTreeSet<String>>>,
    pub edges: Vec<DeclaredEdge>,
}

/// Read `cargo metadata --no-deps` output. Anything missing or ill-typed is a violation, never an
/// empty result.
pub fn parse_manifest_evidence(json: &str) -> Result<ManifestEvidence, Violation> {
    let malformed = |what: &str| Violation(format!("malformed cargo metadata: {what}"));
    let document: serde_json::Value =
        serde_json::from_str(json).map_err(|error| malformed(&error.to_string()))?;
    let packages = document["packages"]
        .as_array()
        .ok_or_else(|| malformed("no `packages` array"))?;
    let mut evidence = ManifestEvidence::default();
    for package in packages {
        let from = package["name"]
            .as_str()
            .ok_or_else(|| malformed("a package has no name"))?;
        let table = package["features"]
            .as_object()
            .ok_or_else(|| malformed(&format!("`{from}` has no `features` object")))?;
        let mut features = BTreeMap::new();
        for (feature, members) in table {
            let members = members
                .as_array()
                .ok_or_else(|| malformed(&format!("`{from}` feature `{feature}` is not a list")))?
                .iter()
                .map(|member| {
                    member.as_str().map(str::to_owned).ok_or_else(|| {
                        malformed(&format!(
                            "`{from}` feature `{feature}` has a non-text member"
                        ))
                    })
                })
                .collect::<Result<BTreeSet<_>, _>>()?;
            features.insert(feature.clone(), members);
        }
        evidence.features.insert(from.to_owned(), features);
        let dependencies = package["dependencies"]
            .as_array()
            .ok_or_else(|| malformed(&format!("`{from}` has no `dependencies` array")))?;
        for dependency in dependencies {
            let to = dependency["name"]
                .as_str()
                .ok_or_else(|| malformed(&format!("`{from}` has a dependency with no name")))?;
            if !backend_aware(to) {
                continue;
            }
            let field = |key: &str| malformed(&format!("`{from}` -> `{to}` lacks `{key}`"));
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
            let features = dependency["features"]
                .as_array()
                .ok_or_else(|| field("features"))?
                .iter()
                .map(|feature| {
                    feature
                        .as_str()
                        .map(str::to_owned)
                        .ok_or_else(|| field("features"))
                })
                .collect::<Result<BTreeSet<_>, _>>()?;
            evidence.edges.push(DeclaredEdge {
                from: from.to_owned(),
                to: to.to_owned(),
                kind,
                optional: dependency["optional"]
                    .as_bool()
                    .ok_or_else(|| field("optional"))?,
                default_features: dependency["uses_default_features"]
                    .as_bool()
                    .ok_or_else(|| field("uses_default_features"))?,
                features,
                target: nullable("target")?.map(str::to_owned),
                renamed: nullable("rename")?.is_some(),
            });
        }
    }
    Ok(evidence)
}

fn expected_feature_table(consumer: &Consumer) -> BTreeMap<String, BTreeSet<String>> {
    consumer
        .features
        .iter()
        .map(|feature| {
            let members = FORWARDS
                .iter()
                .filter(|(from, name, _)| *from == consumer.name && name == feature)
                .map(|(_, _, member)| (*member).to_owned())
                .collect();
            ((*feature).to_owned(), members)
        })
        .collect()
}

/// Each consumer declares exactly its named test-only features, each forwarding what is pinned.
/// Every pinned edge is declared once, plainly, without defaults and with only the features it is
/// allowed, and no other edge reaches a package that reaches `grax-storage`.
pub fn check_support_forwarding(evidence: &ManifestEvidence) -> Vec<Violation> {
    let mut violations = Vec::new();
    for consumer in &CONSUMERS {
        let name = consumer.name;
        let Some(table) = evidence.features.get(name) else {
            violations.push(Violation(format!(
                "incomplete graph evidence: {name} is not in the cargo metadata packages"
            )));
            continue;
        };
        let expected = expected_feature_table(consumer);
        for (feature, members) in &expected {
            match table.get(feature) {
                None => violations.push(Violation(format!("{name} lacks feature `{feature}`"))),
                Some(actual) if actual != members => violations.push(Violation(format!(
                    "{name} feature `{feature}` is {actual:?}, not {members:?}"
                ))),
                Some(_) => {}
            }
        }
        for feature in table
            .keys()
            .filter(|feature| !expected.contains_key(*feature))
        {
            violations.push(Violation(format!(
                "{name} declares feature `{feature}`, which is not allowed"
            )));
        }
    }
    for edge in &EDGES {
        let subject = format!("{} -> {} ({:?})", edge.from, edge.to, edge.kind);
        let declared: Vec<&DeclaredEdge> = evidence
            .edges
            .iter()
            .filter(|declared| {
                declared.from == edge.from && declared.to == edge.to && declared.kind == edge.kind
            })
            .collect();
        let declared = match declared.as_slice() {
            [declared] => *declared,
            [] => {
                violations.push(Violation(format!(
                    "incomplete graph evidence: no declaration of {subject}"
                )));
                continue;
            }
            _ => {
                violations.push(Violation(format!(
                    "{subject} is declared {} times (exactly once is allowed)",
                    declared.len()
                )));
                continue;
            }
        };
        if declared.optional || declared.renamed || declared.target.is_some() {
            violations.push(Violation(format!(
                "{subject} is declared optional, renamed or target-scoped (optional: {}, target: \
                 {:?}, renamed: {}); only a plain dependency is allowed",
                declared.optional, declared.target, declared.renamed
            )));
        }
        if declared.default_features {
            violations.push(Violation(format!(
                "{subject} enables the default features of its target; write the edge as a path \
                 dependency with `default-features = false` (an inherited edge cannot)"
            )));
        }
        let allowed: BTreeSet<String> = edge.features.iter().map(|f| (*f).to_owned()).collect();
        if declared.features != allowed {
            violations.push(Violation(format!(
                "{subject} enables features {:?}, not {allowed:?}",
                declared.features
            )));
        }
    }
    for declared in &evidence.edges {
        let pinned = EDGES.iter().any(|edge| {
            edge.from == declared.from && edge.to == declared.to && edge.kind == declared.kind
        });
        if !pinned {
            violations.push(Violation(format!(
                "{} -> {} ({:?}) is an edge to a backend-aware package that is not pinned; pin it in a \
                 reviewed change, written as a path dependency with `default-features = false`",
                declared.from, declared.to, declared.kind
            )));
        }
    }
    violations
}

/// `grax-storage`'s inverse feature tree in the per-package builds of the support crates. The
/// dev-inclusive builds are the ones that reach `grax-testkit` (from `grax-index`) and the facade
/// (from `grax-testkit`); neither may resolve a feature of `grax-storage`.
#[rustfmt::skip]
pub const RESOLUTION_QUERIES: [RootedQuery; 5] = [
    RootedQuery { label: "grax-testkit-normal", root: STORAGE, read: Read::RootFeatures,
        args: &["-p", "grax-testkit", "-e", "normal,features", "--target", "all", "-i", STORAGE] },
    RootedQuery { label: "grax-index-normal", root: STORAGE, read: Read::RootFeatures,
        args: &["-p", "grax-index", "-e", "normal,features", "--target", "all", "-i", STORAGE] },
    RootedQuery { label: "grax-topology-normal", root: STORAGE, read: Read::RootFeatures,
        args: &["-p", "grax-topology", "-e", "normal,features", "--target", "all", "-i", STORAGE] },
    RootedQuery { label: "grax-index-dev", root: STORAGE, read: Read::RootFeatures,
        args: &["-p", "grax-index", "-e", "normal,dev,features", "--target", "all", "-i", STORAGE] },
    RootedQuery { label: "grax-testkit-dev", root: STORAGE, read: Read::RootFeatures,
        args: &["-p", "grax-testkit", "-e", "normal,dev,features", "--target", "all", "-i", STORAGE] },
];

/// The server's own features in its normal build.
pub const SERVER_QUERY: [RootedQuery; 1] = [RootedQuery {
    label: "grax-server-normal",
    root: "grax-server",
    read: Read::RootFeatures,
    args: &[
        "-p",
        "grax-server",
        "-e",
        "normal,features",
        "--target",
        "all",
        "-i",
        "grax-server",
    ],
}];

/// The normal build of `grax-server` has none of its test seams, `host-selectors` with the rest.
pub fn check_server_resolution(facts: &Facts) -> Vec<Violation> {
    names_with_label(facts, SERVER_QUERY[0].label)
        .filter(|feature| *feature != "default")
        .map(|feature| {
            Violation(format!(
                "grax-server feature {feature} is enabled but not allowed (grax-server-normal \
                 resolution)"
            ))
        })
        .collect()
}

/// In each pinned build `grax-storage` resolves no feature: neither its `default` nor a test feature.
/// A query that does not reach `grax-storage` fails as incomplete evidence before this rule.
pub fn check_support_resolution(facts: &Facts) -> Vec<Violation> {
    let mut violations = Vec::new();
    for query in &RESOLUTION_QUERIES {
        for feature in names_with_label(facts, query.label) {
            violations.push(Violation(format!(
                "{STORAGE} feature {feature} is enabled but not allowed ({} resolution)",
                query.label
            )));
        }
    }
    violations
}

/// The declarations, then the resolution, over live evidence.
pub fn support_forwarding_violations() -> Vec<Violation> {
    let mut violations = Vec::new();
    match cargo_stdout(&["metadata", "--locked", "--no-deps", "--format-version", "1"])
        .and_then(|json| parse_manifest_evidence(&json))
    {
        Ok(evidence) => violations.extend(check_support_forwarding(&evidence)),
        Err(error) => violations.push(error),
    }
    match live_facts(&RESOLUTION_QUERIES, keep_all) {
        Ok(facts) => violations.extend(check_support_resolution(&facts)),
        Err(errors) => violations.extend(errors),
    }
    match live_facts(&SERVER_QUERY, keep_all) {
        Ok(facts) => violations.extend(check_server_resolution(&facts)),
        Err(errors) => violations.extend(errors),
    }
    violations
}

#[cfg(test)]
mod tests {
    use super::super::{parse_feature_tree, query_facts};
    use super::*;
    use serde_json::{json, Value};

    fn dependency(edge: &Edge) -> Value {
        let kind = match edge.kind {
            DependencyKind::Normal => Value::Null,
            DependencyKind::Dev => json!("dev"),
            DependencyKind::Build => json!("build"),
        };
        json!({
            "name": edge.to,
            "req": "*",
            "kind": kind,
            "optional": false,
            "uses_default_features": false,
            "features": edge.features,
            "target": null,
            "rename": null,
        })
    }

    fn package(name: &str) -> Value {
        let mut features = json!({});
        if let Some(consumer) = CONSUMERS.iter().find(|consumer| consumer.name == name) {
            for (feature, members) in expected_feature_table(consumer) {
                features[feature] = json!(members);
            }
        }
        let dependencies: Vec<Value> = EDGES
            .iter()
            .filter(|edge| edge.from == name)
            .map(dependency)
            .collect();
        json!({ "name": name, "features": features, "dependencies": dependencies })
    }

    fn correct() -> Value {
        let packages: Vec<Value> = std::iter::once(STORAGE)
            .chain(CONSUMERS.iter().map(|consumer| consumer.name))
            .map(package)
            .collect();
        json!({ "packages": packages })
    }

    fn parse(document: &Value) -> Result<ManifestEvidence, Violation> {
        parse_manifest_evidence(&document.to_string())
    }

    fn violations(document: &Value) -> Vec<Violation> {
        check_support_forwarding(&parse(document).expect("well-formed metadata"))
    }

    fn package_mut<'a>(document: &'a mut Value, name: &str) -> &'a mut Value {
        document["packages"]
            .as_array_mut()
            .unwrap()
            .iter_mut()
            .find(|package| package["name"] == name)
            .unwrap()
    }

    fn dependency_mut<'a>(
        document: &'a mut Value,
        from: &str,
        to: &str,
        kind: Value,
    ) -> &'a mut Value {
        package_mut(document, from)["dependencies"]
            .as_array_mut()
            .unwrap()
            .iter_mut()
            .find(|dependency| dependency["name"] == to && dependency["kind"] == kind)
            .unwrap()
    }

    fn messages(violations: Vec<Violation>) -> Vec<String> {
        violations
            .into_iter()
            .map(|violation| violation.0)
            .collect()
    }

    #[test]
    fn the_committed_shape_passes() {
        assert_eq!(violations(&correct()), Vec::new());
    }

    #[test]
    fn the_live_workspace_manifests_satisfy_the_rule() {
        let json = cargo_stdout(&["metadata", "--locked", "--no-deps", "--format-version", "1"])
            .expect("cargo metadata runs");
        let evidence = parse_manifest_evidence(&json).expect("live metadata parses");
        assert_eq!(check_support_forwarding(&evidence), Vec::new());
    }

    #[test]
    fn an_inherited_edge_is_rejected() {
        for edge in &EDGES {
            let mut document = correct();
            let kind = match edge.kind {
                DependencyKind::Dev => json!("dev"),
                _ => Value::Null,
            };
            dependency_mut(&mut document, edge.from, edge.to, kind)["uses_default_features"] =
                json!(true);
            let found = messages(violations(&document));
            assert_eq!(found.len(), 1, "{edge:?}: {found:?}");
            assert!(
                found[0].starts_with(&format!(
                    "{} -> {} ({:?}) enables the default features",
                    edge.from, edge.to, edge.kind
                )),
                "{found:?}"
            );
        }
    }

    #[test]
    fn a_missing_or_duplicated_edge_is_rejected() {
        let mut missing = correct();
        package_mut(&mut missing, "grax-index")["dependencies"] = json!([]);
        let found = messages(violations(&missing));
        assert_eq!(found.len(), 2, "{found:?}");
        assert!(found.iter().all(|message| message
            .starts_with("incomplete graph evidence: no declaration of grax-index -> ")));

        let mut doubled = correct();
        let copy = dependency_mut(&mut doubled, "grax-topology", STORAGE, Value::Null).clone();
        package_mut(&mut doubled, "grax-topology")["dependencies"]
            .as_array_mut()
            .unwrap()
            .push(copy);
        assert_eq!(
            messages(violations(&doubled)),
            ["grax-topology -> grax-storage (Normal) is declared 2 times (exactly once is allowed)"]
        );
    }

    #[test]
    fn an_optional_renamed_or_target_scoped_edge_is_rejected() {
        for (key, value) in [
            ("optional", json!(true)),
            ("rename", json!("other")),
            ("target", json!("cfg(unix)")),
        ] {
            let mut document = correct();
            dependency_mut(&mut document, "grax-testkit", STORAGE, Value::Null)[key] = value;
            let found = messages(violations(&document));
            assert_eq!(found.len(), 1, "{key}: {found:?}");
            assert!(
                found[0].contains("optional, renamed or target-scoped"),
                "{found:?}"
            );
        }
    }

    #[test]
    fn a_changed_feature_set_on_an_edge_is_rejected() {
        let mut dropped = correct();
        dependency_mut(&mut dropped, STORAGE, STORAGE, json!("dev"))["features"] = json!([]);
        let mut added = correct();
        dependency_mut(&mut added, "grax-index", STORAGE, Value::Null)["features"] =
            json!(["fault-injection"]);
        for document in [dropped, added] {
            let found = messages(violations(&document));
            assert_eq!(found.len(), 1, "{found:?}");
            assert!(found[0].contains("enables features"), "{found:?}");
        }
    }

    #[test]
    fn an_extra_feature_in_a_consumer_is_rejected() {
        for consumer in CONSUMERS {
            let name = consumer.name;
            let mut document = correct();
            package_mut(&mut document, name)["features"]["extra"] = json!([]);
            assert_eq!(
                messages(violations(&document)),
                [format!(
                    "{name} declares feature `extra`, which is not allowed"
                )]
            );
        }
    }

    #[test]
    fn a_named_extra_must_exist_and_forward_only_what_is_pinned() {
        for consumer in CONSUMERS
            .iter()
            .filter(|consumer| !consumer.features.is_empty())
        {
            let name = consumer.name;
            for feature in consumer.features {
                let mut missing = correct();
                package_mut(&mut missing, name)["features"]
                    .as_object_mut()
                    .unwrap()
                    .remove(*feature);
                assert_eq!(
                    messages(violations(&missing)),
                    [format!("{name} lacks feature `{feature}`")]
                );
                let mut forwarding = correct();
                package_mut(&mut forwarding, name)["features"][*feature] =
                    json!([format!("{STORAGE}/fault-injection")]);
                let found = messages(violations(&forwarding));
                assert_eq!(found.len(), 1, "{name} {feature}: {found:?}");
                assert!(
                    found[0].starts_with(&format!("{name} feature `{feature}` is")),
                    "{found:?}"
                );
            }
        }
    }

    #[test]
    fn a_default_that_turns_on_a_test_feature_is_rejected() {
        for (name, member) in [
            ("grax-server", "occupier-hold".to_owned()),
            ("grax-traverse", "control-test".to_owned()),
            ("grax-query", format!("{STORAGE}/fault-injection")),
        ] {
            let mut document = correct();
            package_mut(&mut document, name)["features"]["default"] = json!([member]);
            assert_eq!(
                messages(violations(&document)),
                [format!(
                    "{name} declares feature `default`, which is not allowed"
                )]
            );
        }
    }

    #[test]
    fn a_new_edge_that_requests_fault_injection_is_rejected() {
        let mut document = correct();
        package_mut(&mut document, "grax-topology")["dependencies"]
            .as_array_mut()
            .unwrap()
            .push(json!({
                "name": STORAGE, "req": "*", "kind": "dev", "optional": false,
                "uses_default_features": false, "features": ["fault-injection"], "target": null,
                "rename": null,
            }));
        let found = messages(violations(&document));
        assert_eq!(found.len(), 1, "{found:?}");
        assert!(
            found[0].starts_with(
                "grax-topology -> grax-storage (Dev) is an edge to a backend-aware package that is \
                 not pinned"
            ),
            "{found:?}"
        );
    }

    #[test]
    fn an_unpinned_edge_to_a_backend_aware_package_is_rejected() {
        let inherited = |to: &str| {
            json!({
                "name": to, "req": "*", "kind": null, "optional": false,
                "uses_default_features": true, "features": [], "target": null, "rename": null,
            })
        };
        let mut from_a_consumer = correct();
        package_mut(&mut from_a_consumer, "grax-topology")["dependencies"]
            .as_array_mut()
            .unwrap()
            .push(inherited("grax-query"));
        let mut from_a_stranger = correct();
        from_a_stranger["packages"]
            .as_array_mut()
            .unwrap()
            .push(json!({
                "name": "stray", "features": {}, "dependencies": [inherited(STORAGE)],
            }));
        for (document, edge) in [
            (from_a_consumer, "grax-topology -> grax-query (Normal)"),
            (from_a_stranger, "stray -> grax-storage (Normal)"),
        ] {
            assert_eq!(
                messages(violations(&document)),
                [format!(
                    "{edge} is an edge to a backend-aware package that is not pinned; pin it in a \
                     reviewed change, written as a path dependency with `default-features = false`"
                )]
            );
        }
    }

    #[test]
    fn an_edge_to_a_package_that_is_not_backend_aware_is_ignored() {
        let mut document = correct();
        package_mut(&mut document, "grax-query")["dependencies"]
            .as_array_mut()
            .unwrap()
            .push(json!({
                "name": "grax-core", "req": "*", "kind": null, "optional": false,
                "uses_default_features": true, "features": [], "target": null, "rename": null,
            }));
        assert_eq!(violations(&document), Vec::new());
    }

    #[test]
    fn the_pinned_edges_join_only_backend_aware_packages_and_are_unique() {
        let mut seen = BTreeSet::new();
        for edge in &EDGES {
            assert!(
                backend_aware(edge.from) && backend_aware(edge.to),
                "{edge:?}"
            );
            assert!(
                seen.insert((edge.from, edge.to, edge.kind as u8)),
                "{edge:?}"
            );
        }
    }

    #[test]
    fn malformed_metadata_is_incomplete_evidence() {
        assert!(parse_manifest_evidence("not json").is_err());
        assert!(parse_manifest_evidence("{}").is_err());

        let mut no_dependencies = correct();
        package_mut(&mut no_dependencies, "grax-index")
            .as_object_mut()
            .unwrap()
            .remove("dependencies");
        assert!(parse(&no_dependencies).is_err());

        let mut no_flag = correct();
        dependency_mut(&mut no_flag, "grax-index", STORAGE, Value::Null)
            .as_object_mut()
            .unwrap()
            .remove("uses_default_features");
        assert!(parse(&no_flag).is_err());

        let mut no_features = correct();
        package_mut(&mut no_features, "grax-index")
            .as_object_mut()
            .unwrap()
            .remove("features");
        assert!(parse(&no_features).is_err());

        let absent = json!({ "packages": [package(STORAGE), package("grax-index")] });
        let found = messages(violations(&absent));
        assert!(found.contains(
            &"incomplete graph evidence: grax-testkit is not in the cargo metadata packages"
                .to_owned()
        ));
        assert!(found.contains(
            &"incomplete graph evidence: grax-topology is not in the cargo metadata packages"
                .to_owned()
        ));
    }

    #[test]
    fn the_expected_support_resolution_passes() {
        assert_eq!(check_support_resolution(&Facts::new()), Vec::new());
    }

    #[test]
    fn a_resolved_default_or_test_feature_is_rejected() {
        for extra in ["default", "fault-injection"] {
            let facts = Facts::from([("grax-index-dev".to_owned(), extra.to_owned())]);
            assert_eq!(
                messages(check_support_resolution(&facts)),
                [format!(
                    "{STORAGE} feature {extra} is enabled but not allowed (grax-index-dev resolution)"
                )]
            );
        }
    }

    /// The facts of one support query over a tree as `cargo tree` prints it.
    fn read_tree(query: &RootedQuery, tree: &str) -> Result<Facts, Violation> {
        query_facts(&parse_feature_tree(tree)?, query, keep_all)
    }

    #[test]
    fn a_planted_tree_that_resolves_fault_injection_fails_from_raw_text() {
        let tree = format!(
            "0{STORAGE} v0.1.0 (/w)\n\
             1{STORAGE} feature \"fault-injection\"\n\
             2grax-index v0.1.0 (/w)\n"
        );
        let query = &RESOLUTION_QUERIES[3];
        let facts = read_tree(query, &tree).expect("rooted");
        assert_eq!(
            check_support_resolution(&facts),
            [Violation(format!(
                "{STORAGE} feature fault-injection is enabled but not allowed (grax-index-dev \
                 resolution)"
            ))]
        );
    }

    #[test]
    fn a_selector_feature_in_the_normal_server_build_is_rejected() {
        let query = &SERVER_QUERY[0];
        assert_eq!(
            query.command_args().join(" "),
            "tree --locked --prefix depth --color never -p grax-server -e normal,features \
             --target all -i grax-server"
        );
        let normal = "0grax-server v0.1.0 (/w)\n1grax-server feature \"default\" (command-line)\n";
        let facts = read_tree(query, normal).expect("rooted");
        assert_eq!(check_server_resolution(&facts), []);
        let planted = format!("{normal}1grax-server feature \"host-selectors\"\n");
        let facts = read_tree(query, &planted).expect("rooted");
        assert_eq!(
            check_server_resolution(&facts),
            [Violation(
                "grax-server feature host-selectors is enabled but not allowed \
                 (grax-server-normal resolution)"
                    .to_owned()
            )]
        );
    }

    #[test]
    fn a_query_that_does_not_reach_storage_is_incomplete_evidence() {
        let query = &RESOLUTION_QUERIES[2];
        assert_eq!(
            read_tree(query, &format!("0{STORAGE} v0.1.0 (/w)\n")),
            Ok(Facts::new())
        );
        assert_eq!(
            read_tree(query, ""),
            Err(Violation("cargo tree produced no package lines".to_owned()))
        );
        let elsewhere = read_tree(query, "0grax-topology v0.1.0 (/w)\n").expect_err("another root");
        assert!(
            elsewhere.0.starts_with("incomplete graph evidence"),
            "{elsewhere:?}"
        );
    }

    #[test]
    fn the_resolution_queries_pin_their_packages_kinds_and_target() {
        let joined: Vec<String> = RESOLUTION_QUERIES
            .iter()
            .map(|query| query.command_args().join(" "))
            .collect();
        let prefix = "tree --locked --prefix depth --color never";
        assert_eq!(
            joined,
            [
                format!("{prefix} -p grax-testkit -e normal,features --target all -i grax-storage"),
                format!("{prefix} -p grax-index -e normal,features --target all -i grax-storage"),
                format!(
                    "{prefix} -p grax-topology -e normal,features --target all -i grax-storage"
                ),
                format!(
                    "{prefix} -p grax-index -e normal,dev,features --target all -i grax-storage"
                ),
                format!(
                    "{prefix} -p grax-testkit -e normal,dev,features --target all -i grax-storage"
                ),
            ]
        );
    }
}
