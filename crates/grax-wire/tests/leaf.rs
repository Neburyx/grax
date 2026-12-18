//! Criterion 1: `grax-wire` stays a leaf over `grax-core`.

use std::collections::BTreeSet;
use std::process::Command;

use serde_json::Value;

const NORMAL: [&str; 5] = ["base64", "grax-core", "prost", "serde", "serde_json"];

const FORBIDDEN: [&str; 11] = [
    "grax-query",
    "grax",
    "grax-server",
    "grax-storage",
    "grax-traverse",
    "grax-index",
    "tokio",
    "tonic",
    "thiserror",
    concat!("re", "db"),
    concat!("rocks", "db"),
];

/// One declared dependency: `(name, kind, features, uses default features)`; `kind` is `None` for
/// normal ones.
type Declared = (String, Option<String>, Vec<String>, bool);

fn declared_dependencies() -> Vec<Declared> {
    let manifest = concat!(env!("CARGO_MANIFEST_DIR"), "/Cargo.toml");
    // `--no-deps` lists declared dependencies without resolving the graph.
    let output = Command::new(env!("CARGO"))
        .args([
            "metadata",
            "--format-version",
            "1",
            "--no-deps",
            "--offline",
            "--locked",
            "--manifest-path",
            manifest,
        ])
        .output()
        .expect("run cargo metadata");
    assert!(
        output.status.success(),
        "cargo metadata failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let metadata: Value = serde_json::from_slice(&output.stdout).expect("metadata is JSON");
    let package = metadata["packages"]
        .as_array()
        .expect("packages array")
        .iter()
        .find(|package| package["name"] == "grax-wire")
        .expect("grax-wire is a workspace member");
    package["dependencies"]
        .as_array()
        .expect("dependencies array")
        .iter()
        .map(|dependency| {
            let name = dependency["name"].as_str().expect("name").to_owned();
            let kind = dependency["kind"].as_str().map(str::to_owned);
            let features = dependency["features"]
                .as_array()
                .expect("features array")
                .iter()
                .map(|feature| feature.as_str().expect("feature name").to_owned())
                .collect();
            let default_features = dependency["uses_default_features"]
                .as_bool()
                .expect("uses_default_features flag");
            (name, kind, features, default_features)
        })
        .collect()
}

#[test]
fn leaf_crate_has_no_query_facade_server_or_runtime_dependency() {
    let dependencies = declared_dependencies();
    let features_of = |wanted: &str| {
        dependencies
            .iter()
            .find(|(name, kind, _, _)| name == wanted && kind.is_none())
            .map(|(_, _, features, _)| features.clone())
            .unwrap_or_else(|| panic!("`{wanted}` is not a normal dependency"))
    };

    let normal: BTreeSet<&str> = dependencies
        .iter()
        .filter(|(_, kind, _, _)| kind.is_none())
        .map(|(name, _, _, _)| name.as_str())
        .collect();
    assert_eq!(normal, BTreeSet::from(NORMAL));
    assert!(features_of("serde_json").iter().any(|f| f == "raw_value"));
    assert!(features_of("serde").iter().any(|f| f == "derive"));
    // prost keeps its decode recursion limit: `no-recursion-limit` would unify into grax-server's
    // decode of untrusted request bodies.
    assert!(features_of("prost")
        .iter()
        .all(|f| f != "no-recursion-limit"));
    assert!(
        dependencies
            .iter()
            .any(|(name, kind, _, default)| name == "prost" && kind.is_none() && *default),
        "prost must keep its default features"
    );

    assert!(
        dependencies
            .iter()
            .any(|(_, kind, _, _)| kind.as_deref() == Some("dev")),
        "the kind filter must see the dev-dependencies"
    );
    let forbidden = forbidden_dependencies(&dependencies);
    assert!(
        forbidden.is_empty(),
        "forbidden dependencies: {forbidden:?}"
    );
}

/// The declared dependencies that [`FORBIDDEN`] bans, of any kind.
fn forbidden_dependencies(dependencies: &[Declared]) -> Vec<&Declared> {
    dependencies
        .iter()
        .filter(|(name, _, _, _)| FORBIDDEN.contains(&name.as_str()))
        .collect()
}

#[test]
fn forbidden_list_rejects_a_planted_engine() {
    let declared = |name: &str, kind: Option<&str>| -> Declared {
        (name.to_owned(), kind.map(str::to_owned), Vec::new(), true)
    };
    for engine in [concat!("re", "db"), concat!("rocks", "db")] {
        for kind in [None, Some("dev"), Some("build")] {
            let planted = [declared("grax-core", None), declared(engine, kind)];
            assert_eq!(forbidden_dependencies(&planted), [&planted[1]], "{kind:?}");
        }
    }
}
