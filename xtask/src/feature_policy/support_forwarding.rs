//! The storage-backend forwarding of the support crates (`grax-testkit`, `grax-index`,
//! `grax-topology`), of `grax-traverse`'s edges, and of `grax-storage`'s own dev edges.
//!
//! These edges are written out as path dependencies with `default-features = false`, because a
//! member's `default-features = false` on a `workspace = true` inherit is ignored. Each support crate
//! then selects the backend through its own `default` feature, which forwards `grax-storage`'s
//! backend feature, and through one non-default feature per further backend, which forwards that
//! backend's feature the same way. Two readings keep that true: the declarations in
//! `cargo metadata` (an edge that enables defaults, or a feature table that drifts, is visible
//! there) and the resolution in `cargo tree` (what `grax-storage` actually resolves in the
//! per-package builds).

use std::collections::{BTreeMap, BTreeSet};

use super::{
    cargo_stdout, keep_all, live_facts, names_with_label, DependencyKind, Facts, Read, RootedQuery,
    Violation, BACKEND_FEATURE, ROCKSDB_BACKEND_FEATURE, STORAGE,
};

/// The crates that forward the backend selection to `grax-storage`.
pub const SUPPORT_CRATES: [&str; 3] = ["grax-testkit", "grax-index", "grax-topology"];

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
    Edge {
        from,
        to,
        kind,
        features: &[],
    }
}

/// `grax-storage`'s dev edges (including its self-reference, which enables the test-only
/// `fault-injection` feature), the support crates' edges to each other, the three normal edges back
/// to `grax-storage`, the edges `grax-traverse` takes on `grax-storage`, `grax-topology` and
/// `grax-testkit`, and the two dev edges that close the support crates' test graphs
/// (`grax-index` on `grax-testkit`, `grax-testkit` on `grax`).
pub const EDGES: [Edge; 15] = [
    edge(STORAGE, "grax-testkit", DependencyKind::Dev),
    edge(STORAGE, "grax-index", DependencyKind::Dev),
    edge(STORAGE, "grax-topology", DependencyKind::Dev),
    Edge {
        from: STORAGE,
        to: STORAGE,
        kind: DependencyKind::Dev,
        features: &["fault-injection"],
    },
    edge("grax-testkit", "grax-index", DependencyKind::Normal),
    edge("grax-testkit", "grax-topology", DependencyKind::Normal),
    edge("grax-testkit", STORAGE, DependencyKind::Normal),
    edge("grax-testkit", "grax", DependencyKind::Dev),
    edge("grax-index", "grax-topology", DependencyKind::Normal),
    edge("grax-index", STORAGE, DependencyKind::Normal),
    edge("grax-index", "grax-testkit", DependencyKind::Dev),
    edge("grax-topology", STORAGE, DependencyKind::Normal),
    edge("grax-traverse", STORAGE, DependencyKind::Normal),
    edge("grax-traverse", "grax-topology", DependencyKind::Normal),
    edge("grax-traverse", "grax-testkit", DependencyKind::Dev),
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

fn covered(name: &str) -> bool {
    EDGES
        .iter()
        .any(|edge| edge.from == name || edge.to == name)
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
            if !(covered(from) && covered(to)) {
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

fn expected_feature_table() -> BTreeMap<String, BTreeSet<String>> {
    BTreeMap::from([
        (
            "default".to_owned(),
            BTreeSet::from([BACKEND_FEATURE.to_owned()]),
        ),
        (
            BACKEND_FEATURE.to_owned(),
            BTreeSet::from([format!("{STORAGE}/{BACKEND_FEATURE}")]),
        ),
        (
            ROCKSDB_BACKEND_FEATURE.to_owned(),
            BTreeSet::from([format!("{STORAGE}/{ROCKSDB_BACKEND_FEATURE}")]),
        ),
    ])
}

/// Each support crate has exactly the `default` feature and the two backend features, each backend
/// feature forwarding `grax-storage`'s, and every covered edge is declared once, plainly, without
/// defaults and with only the features it is allowed.
pub fn check_support_forwarding(evidence: &ManifestEvidence) -> Vec<Violation> {
    let mut violations = Vec::new();
    let expected = expected_feature_table();
    for name in SUPPORT_CRATES {
        let Some(table) = evidence.features.get(name) else {
            violations.push(Violation(format!(
                "incomplete graph evidence: {name} is not in the cargo metadata packages"
            )));
            continue;
        };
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
    violations
}

/// `grax-storage`'s inverse feature tree in the per-package builds of the support crates. The
/// dev-inclusive builds are the ones that reach `grax-testkit` (from `grax-index`) and the facade
/// (from `grax-testkit`); both dev edges are written without defaults, so neither build resolves
/// anything but the selected backend.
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

/// In each pinned build `grax-storage` resolves its backend feature and nothing else: not its
/// `default`, and no test feature.
pub fn check_support_resolution(facts: &Facts) -> Vec<Violation> {
    let mut violations = Vec::new();
    for query in &RESOLUTION_QUERIES {
        let actual: BTreeSet<&str> = names_with_label(facts, query.label).collect();
        if actual.is_empty() {
            violations.push(Violation(format!(
                "incomplete graph evidence: no resolved {STORAGE} feature in the `{}` query",
                query.label
            )));
            continue;
        }
        if !actual.contains(BACKEND_FEATURE) {
            violations.push(Violation(format!(
                "{STORAGE} feature {BACKEND_FEATURE} is not enabled ({} resolution)",
                query.label
            )));
        }
        for feature in actual.iter().filter(|feature| **feature != BACKEND_FEATURE) {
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
    violations
}

#[cfg(test)]
mod tests {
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
        let features = if SUPPORT_CRATES.contains(&name) {
            json!({
                "default": [BACKEND_FEATURE],
                BACKEND_FEATURE: [format!("{STORAGE}/{BACKEND_FEATURE}")],
                ROCKSDB_BACKEND_FEATURE: [format!("{STORAGE}/{ROCKSDB_BACKEND_FEATURE}")],
            })
        } else {
            json!({})
        };
        let dependencies: Vec<Value> = EDGES
            .iter()
            .filter(|edge| edge.from == name)
            .map(dependency)
            .collect();
        json!({ "name": name, "features": features, "dependencies": dependencies })
    }

    fn correct() -> Value {
        let names = [
            STORAGE,
            "grax-testkit",
            "grax-index",
            "grax-topology",
            "grax-traverse",
            "grax",
        ];
        json!({ "packages": names.map(package) })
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
        assert_eq!(found.len(), 3, "{found:?}");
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
    fn a_missing_default_or_forward_is_rejected() {
        let mut no_default = correct();
        package_mut(&mut no_default, "grax-topology")["features"]
            .as_object_mut()
            .unwrap()
            .remove("default");
        assert_eq!(
            messages(violations(&no_default)),
            ["grax-topology lacks feature `default`"]
        );
        let mut no_forward = correct();
        package_mut(&mut no_forward, "grax-index")["features"]
            .as_object_mut()
            .unwrap()
            .remove(BACKEND_FEATURE);
        assert_eq!(
            messages(violations(&no_forward)),
            [format!("grax-index lacks feature `{BACKEND_FEATURE}`")]
        );
    }

    #[test]
    fn a_forward_to_the_wrong_member_is_rejected() {
        let mut document = correct();
        package_mut(&mut document, "grax-testkit")["features"][BACKEND_FEATURE] =
            json!(["grax-index/other"]);
        let found = messages(violations(&document));
        assert_eq!(found.len(), 1, "{found:?}");
        assert!(found[0].starts_with(&format!("grax-testkit feature `{BACKEND_FEATURE}` is")));
    }

    #[test]
    fn a_missing_second_backend_forward_is_rejected() {
        for name in SUPPORT_CRATES {
            let mut document = correct();
            package_mut(&mut document, name)["features"]
                .as_object_mut()
                .unwrap()
                .remove(ROCKSDB_BACKEND_FEATURE);
            assert_eq!(
                messages(violations(&document)),
                [format!("{name} lacks feature `{ROCKSDB_BACKEND_FEATURE}`")]
            );
        }
    }

    #[test]
    fn a_second_backend_forward_to_the_wrong_member_is_rejected() {
        for wrong in [
            json!(["grax-index/other"]),
            json!([format!("{STORAGE}/{BACKEND_FEATURE}")]),
            json!([
                format!("{STORAGE}/{ROCKSDB_BACKEND_FEATURE}"),
                format!("{STORAGE}/{BACKEND_FEATURE}")
            ]),
        ] {
            let mut document = correct();
            package_mut(&mut document, "grax-index")["features"][ROCKSDB_BACKEND_FEATURE] =
                wrong.clone();
            let found = messages(violations(&document));
            assert_eq!(found.len(), 1, "{wrong}: {found:?}");
            assert!(
                found[0].starts_with(&format!(
                    "grax-index feature `{ROCKSDB_BACKEND_FEATURE}` is"
                )),
                "{found:?}"
            );
        }
    }

    #[test]
    fn an_extra_feature_in_a_support_crate_is_rejected() {
        let mut document = correct();
        package_mut(&mut document, "grax-index")["features"]["extra"] = json!([]);
        assert_eq!(
            messages(violations(&document)),
            ["grax-index declares feature `extra`, which is not allowed"]
        );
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

    fn resolution_facts() -> Facts {
        RESOLUTION_QUERIES
            .iter()
            .map(|query| (query.label.to_owned(), BACKEND_FEATURE.to_owned()))
            .collect()
    }

    #[test]
    fn the_expected_support_resolution_passes() {
        assert_eq!(check_support_resolution(&resolution_facts()), Vec::new());
    }

    #[test]
    fn a_resolved_default_or_test_feature_is_rejected() {
        for extra in ["default", "fault-injection"] {
            let mut facts = resolution_facts();
            facts.insert(("grax-index-normal".to_owned(), extra.to_owned()));
            assert_eq!(
                messages(check_support_resolution(&facts)),
                [format!(
                    "{STORAGE} feature {extra} is enabled but not allowed (grax-index-normal resolution)"
                )]
            );
        }
    }

    #[test]
    fn a_missing_backend_is_rejected() {
        let mut facts = resolution_facts();
        assert!(facts.remove(&("grax-index-dev".to_owned(), BACKEND_FEATURE.to_owned())));
        facts.insert(("grax-index-dev".to_owned(), "default".to_owned()));
        assert_eq!(
            messages(check_support_resolution(&facts)),
            [
                format!("{STORAGE} feature {BACKEND_FEATURE} is not enabled (grax-index-dev resolution)"),
                format!("{STORAGE} feature default is enabled but not allowed (grax-index-dev resolution)"),
            ]
        );
    }

    #[test]
    fn an_empty_query_is_incomplete_evidence() {
        let mut facts = resolution_facts();
        assert!(facts.remove(&(
            "grax-topology-normal".to_owned(),
            BACKEND_FEATURE.to_owned()
        )));
        assert_eq!(
            messages(check_support_resolution(&facts)),
            ["incomplete graph evidence: no resolved grax-storage feature in the `grax-topology-normal` query"]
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
