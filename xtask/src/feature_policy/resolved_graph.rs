//! A backend selection and the dependency graph Cargo resolves for the whole workspace under it.
//!
//! This is evidence only, with no policy: [`Selection`] names the two selections a build can make
//! (the default, and `--no-default-features --features backend-rocksdb`), and [`ResolvedGraph`] is
//! the `resolve` section of `cargo metadata` under one of them, with every direct dependency edge
//! and its kind. Unlike `cargo tree -i`, `cargo metadata` reports a package that is absent from a
//! selection as an empty set and not as a failed query, and it names each direct dependent with
//! its edge kind (normal, dev or build), which a rule that must say who brought a crate in needs.

use std::collections::{BTreeMap, BTreeSet};

use super::{
    cargo_stdout, DependencyKind, Violation, BACKEND_FEATURE, ENGINE, ROCKSDB,
    ROCKSDB_BACKEND_FEATURE,
};

/// A backend selection: the default build, or the RocksDB selection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Selection {
    Default,
    Rocksdb,
}

impl Selection {
    pub const ALL: [Selection; 2] = [Selection::Default, Selection::Rocksdb];

    /// The cargo arguments that make the selection.
    pub fn args(self) -> &'static [&'static str] {
        match self {
            Selection::Default => &[],
            Selection::Rocksdb => &[
                "--no-default-features",
                "--features",
                ROCKSDB_BACKEND_FEATURE,
            ],
        }
    }

    /// The `grax-storage` feature the selection forwards.
    pub fn backend(self) -> &'static str {
        match self {
            Selection::Default => BACKEND_FEATURE,
            Selection::Rocksdb => ROCKSDB_BACKEND_FEATURE,
        }
    }

    /// The engine crate the selection must resolve.
    pub fn engine(self) -> &'static str {
        match self {
            Selection::Default => ENGINE,
            Selection::Rocksdb => ROCKSDB,
        }
    }

    /// The engine crate the selection must not resolve.
    pub fn other_engine(self) -> &'static str {
        match self {
            Selection::Default => ROCKSDB,
            Selection::Rocksdb => ENGINE,
        }
    }

    /// The selection's name in messages.
    pub fn label(self) -> &'static str {
        match self {
            Selection::Default => "default",
            Selection::Rocksdb => "rocksdb",
        }
    }
}

/// The resolved dependency graph of the whole workspace under one selection: the packages it
/// contains and each direct dependency edge with its kind, as `(dependent, dependency, kind)`.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ResolvedGraph {
    pub packages: BTreeSet<String>,
    pub edges: Vec<(String, String, DependencyKind)>,
}

impl ResolvedGraph {
    /// The packages that directly depend on `name`, with the kind of each edge.
    pub fn dependents(&self, name: &str) -> Vec<(&str, DependencyKind)> {
        self.edges
            .iter()
            .filter(|(_, to, _)| to == name)
            .map(|(from, _, kind)| (from.as_str(), *kind))
            .collect()
    }
}

/// Read `cargo metadata` output (without `--no-deps`). Anything missing or ill-typed is a
/// violation, never an empty graph.
pub fn parse_resolved(json: &str) -> Result<ResolvedGraph, Violation> {
    let malformed = |what: &str| Violation(format!("malformed cargo metadata: {what}"));
    let document: serde_json::Value =
        serde_json::from_str(json).map_err(|error| malformed(&error.to_string()))?;
    let mut names: BTreeMap<&str, &str> = BTreeMap::new();
    for package in document["packages"]
        .as_array()
        .ok_or_else(|| malformed("no `packages` array"))?
    {
        match (package["id"].as_str(), package["name"].as_str()) {
            (Some(id), Some(name)) => names.insert(id, name),
            _ => return Err(malformed("a package has no id or name")),
        };
    }
    let name_of = |id: &serde_json::Value| {
        id.as_str()
            .and_then(|id| names.get(id).copied())
            .ok_or_else(|| malformed("a resolve entry names an unknown package"))
    };
    let nodes = document["resolve"]["nodes"]
        .as_array()
        .ok_or_else(|| malformed("no `resolve.nodes` array"))?;
    let mut graph = ResolvedGraph::default();
    for node in nodes {
        let from = name_of(&node["id"])?;
        graph.packages.insert(from.to_owned());
        let dependencies = node["deps"]
            .as_array()
            .ok_or_else(|| malformed(&format!("`{from}` has no `deps` array")))?;
        for dependency in dependencies {
            let to = name_of(&dependency["pkg"])?;
            let kinds = dependency["dep_kinds"]
                .as_array()
                .ok_or_else(|| malformed(&format!("`{from}` -> `{to}` has no `dep_kinds`")))?;
            for kind in kinds {
                let kind = match kind.get("kind") {
                    Some(serde_json::Value::Null) => DependencyKind::Normal,
                    Some(serde_json::Value::String(kind)) if kind == "dev" => DependencyKind::Dev,
                    Some(serde_json::Value::String(kind)) if kind == "build" => {
                        DependencyKind::Build
                    }
                    _ => {
                        return Err(malformed(&format!(
                            "`{from}` -> `{to}` has an unknown kind"
                        )))
                    }
                };
                graph.edges.push((from.to_owned(), to.to_owned(), kind));
            }
        }
    }
    Ok(graph)
}

/// The resolved graph of the whole workspace under a selection, from `cargo metadata --locked`.
pub fn load_resolved(selection: Selection) -> Result<ResolvedGraph, Violation> {
    let mut args = vec!["metadata", "--locked", "--format-version", "1"];
    args.extend(selection.args());
    parse_resolved(&cargo_stdout(&args)?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn resolved_json() -> serde_json::Value {
        json!({
            "packages": [
                { "id": "a 0.1.0", "name": "grax-storage" },
                { "id": "b 0.1.0", "name": "grax-query" },
                { "id": "c 1.0.0", "name": ROCKSDB },
            ],
            "resolve": { "nodes": [
                { "id": "a 0.1.0", "deps": [
                    { "pkg": "c 1.0.0", "dep_kinds": [{ "kind": null, "target": null }] },
                ] },
                { "id": "b 0.1.0", "deps": [
                    { "pkg": "a 0.1.0", "dep_kinds": [
                        { "kind": null, "target": null }, { "kind": "dev", "target": null },
                    ] },
                ] },
                { "id": "c 1.0.0", "deps": [] },
            ] },
        })
    }

    #[test]
    fn a_selection_names_its_flags_backend_and_engines() {
        assert!(Selection::Default.args().is_empty());
        assert_eq!(
            Selection::Rocksdb.args(),
            [
                "--no-default-features",
                "--features",
                ROCKSDB_BACKEND_FEATURE
            ]
        );
        for selection in Selection::ALL {
            assert_ne!(selection.engine(), selection.other_engine());
            assert_eq!(
                selection.other_engine(),
                Selection::ALL
                    .into_iter()
                    .find(|other| *other != selection)
                    .unwrap()
                    .engine()
            );
        }
        assert_eq!(Selection::Default.backend(), BACKEND_FEATURE);
        assert_eq!(Selection::Rocksdb.backend(), ROCKSDB_BACKEND_FEATURE);
        assert_eq!(Selection::Rocksdb.engine(), ROCKSDB);
    }

    #[test]
    fn resolved_metadata_gives_packages_and_direct_dependents_by_kind() {
        let graph = parse_resolved(&resolved_json().to_string()).unwrap();
        assert_eq!(
            graph.packages,
            BTreeSet::from([
                "grax-storage".to_owned(),
                "grax-query".to_owned(),
                ROCKSDB.to_owned()
            ])
        );
        assert_eq!(
            graph.dependents(ROCKSDB),
            [("grax-storage", DependencyKind::Normal)]
        );
        assert_eq!(
            graph.dependents("grax-storage"),
            [
                ("grax-query", DependencyKind::Normal),
                ("grax-query", DependencyKind::Dev)
            ]
        );
        assert_eq!(graph.dependents("grax-query"), []);
    }

    #[test]
    fn malformed_resolved_metadata_is_rejected() {
        assert!(parse_resolved("not json").is_err());
        assert!(parse_resolved("{}").is_err());
        let mut unknown = resolved_json();
        unknown["resolve"]["nodes"][0]["deps"][0]["pkg"] = json!("nowhere 1.0.0");
        assert!(parse_resolved(&unknown.to_string()).is_err());
        let mut odd_kind = resolved_json();
        odd_kind["resolve"]["nodes"][1]["deps"][0]["dep_kinds"][0]["kind"] = json!("surprise");
        assert!(parse_resolved(&odd_kind.to_string()).is_err());
        let mut no_deps = resolved_json();
        no_deps["resolve"]["nodes"][0]
            .as_object_mut()
            .unwrap()
            .remove("deps");
        assert!(parse_resolved(&no_deps.to_string()).is_err());
    }
}
