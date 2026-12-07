//! Criterion 1: `grax-wire` stays a leaf over `grax-core` (division §3 dependency set).

use std::collections::BTreeSet;
use std::process::Command;

use serde_json::Value;

const NORMAL: [&str; 4] = ["base64", "grax-core", "serde", "serde_json"];

const FORBIDDEN: [&str; 10] = [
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
];

/// grax-wire's declared dependencies as `(name, kind, features)`; `kind` is `None` for normal ones.
fn declared_dependencies() -> Vec<(String, Option<String>, Vec<String>)> {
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
            (name, kind, features)
        })
        .collect()
}

#[test]
fn leaf_crate_has_no_query_facade_server_or_runtime_dependency() {
    let dependencies = declared_dependencies();
    let features_of = |wanted: &str| {
        dependencies
            .iter()
            .find(|(name, kind, _)| name == wanted && kind.is_none())
            .map(|(_, _, features)| features.clone())
            .unwrap_or_else(|| panic!("`{wanted}` is not a normal dependency"))
    };

    let normal: BTreeSet<&str> = dependencies
        .iter()
        .filter(|(_, kind, _)| kind.is_none())
        .map(|(name, _, _)| name.as_str())
        .collect();
    assert_eq!(normal, BTreeSet::from(NORMAL));
    assert!(features_of("serde_json").iter().any(|f| f == "raw_value"));
    assert!(features_of("serde").iter().any(|f| f == "derive"));

    assert!(
        dependencies
            .iter()
            .any(|(_, kind, _)| kind.as_deref() == Some("dev")),
        "the kind filter must see the dev-dependencies"
    );
    let forbidden: Vec<_> = dependencies
        .iter()
        .filter(|(name, _, _)| FORBIDDEN.contains(&name.as_str()))
        .collect();
    assert!(
        forbidden.is_empty(),
        "forbidden dependencies: {forbidden:?}"
    );
}
