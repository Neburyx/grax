//! Doctests, one library package per invocation. A workspace-wide run unifies features: it turns
//! on `grax-traverse`'s `control-test`, which breaks that crate's `compile_fail` witnesses.

use serde_json::Value;

/// Every workspace package with a library target, in metadata order. None is an empty selection.
pub fn packages(metadata: &Value) -> Result<Vec<String>, String> {
    let packages = metadata["packages"]
        .as_array()
        .ok_or("cargo metadata has no packages array")?;
    let mut libraries = Vec::new();
    for package in packages {
        let name = package["name"].as_str().ok_or("a package has no name")?;
        let targets = package["targets"]
            .as_array()
            .ok_or_else(|| format!("package {name} has no targets array"))?;
        let has_library = targets.iter().any(|target| {
            target["kind"].as_array().is_some_and(|kinds| {
                kinds
                    .iter()
                    .any(|kind| matches!(kind.as_str(), Some("lib" | "rlib" | "proc-macro")))
            })
        });
        if has_library {
            libraries.push(name.to_owned());
        }
    }
    if libraries.is_empty() {
        return Err("empty selection: no library package for doctests".to_owned());
    }
    Ok(libraries)
}

pub fn args(package: &str) -> Vec<String> {
    ["test", "--locked", "--doc", "-p", package]
        .map(String::from)
        .to_vec()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn every_library_package_gets_its_own_invocation() {
        let metadata = json!({ "packages": [
            { "name": "grax-core", "targets": [{ "kind": ["lib"], "name": "grax_core" }] },
            { "name": "tool", "targets": [{ "kind": ["bin"], "name": "tool" }] },
            { "name": "grax-traverse", "targets": [
                { "kind": ["lib"], "name": "grax_traverse" },
                { "kind": ["test"], "name": "t" },
            ]},
            { "name": "derive", "targets": [{ "kind": ["proc-macro"], "name": "derive" }] },
        ]});
        let packages = packages(&metadata).unwrap();
        assert_eq!(packages, ["grax-core", "grax-traverse", "derive"]);
        assert_eq!(
            args("grax-traverse").join(" "),
            "test --locked --doc -p grax-traverse"
        );
    }

    #[test]
    fn no_library_package_is_an_empty_selection() {
        let metadata = json!({ "packages": [
            { "name": "tool", "targets": [{ "kind": ["bin"], "name": "tool" }] },
        ]});
        assert_eq!(
            packages(&metadata).unwrap_err(),
            "empty selection: no library package for doctests"
        );
        assert!(packages(&json!({})).is_err());
    }
}
