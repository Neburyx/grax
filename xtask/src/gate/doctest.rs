//! Doctests, one library package per invocation. A workspace-wide run unifies features: it turns
//! on `grax-traverse`'s `control-test`, which breaks that crate's `compile_fail` witnesses.

use serde_json::Value;

use super::runtime::Backend;

/// Every workspace package with a library target, in metadata order; on RocksDB, only those that
/// declare the backend's feature, since the rest depend on no backend and cargo rejects the flag
/// on them. None is an empty selection.
pub fn packages(metadata: &Value, backend: Backend) -> Result<Vec<String>, String> {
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
        let selectable =
            backend == Backend::Default || package["features"].get(backend.backend()).is_some();
        if has_library && selectable {
            libraries.push(name.to_owned());
        }
    }
    if libraries.is_empty() {
        return Err("empty selection: no library package for doctests".to_owned());
    }
    Ok(libraries)
}

pub fn args(package: &str, backend: Backend) -> Vec<String> {
    let mut args = ["test", "--locked", "--doc", "-p", package]
        .map(String::from)
        .to_vec();
    args.extend(backend.args().iter().map(|arg| (*arg).to_owned()));
    args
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
        let packages = packages(&metadata, Backend::Default).unwrap();
        assert_eq!(packages, ["grax-core", "grax-traverse", "derive"]);
        assert_eq!(
            args("grax-traverse", Backend::Default).join(" "),
            "test --locked --doc -p grax-traverse"
        );
    }

    #[test]
    fn rocksdb_doctests_take_the_library_packages_that_have_the_feature() {
        let lib = json!([{ "kind": ["lib"], "name": "l" }]);
        let metadata = json!({ "packages": [
            { "name": "grax-core", "targets": lib, "features": {} },
            { "name": "grax-storage", "targets": lib,
              "features": { "backend-rocksdb": ["dep:rocksdb"] } },
            { "name": "tool", "targets": [{ "kind": ["bin"], "name": "tool" }],
              "features": { "backend-rocksdb": [] } },
        ]});
        assert_eq!(
            packages(&metadata, Backend::Rocksdb).unwrap(),
            ["grax-storage"]
        );
        assert_eq!(
            args("grax-storage", Backend::Rocksdb).join(" "),
            "test --locked --doc -p grax-storage --no-default-features --features backend-rocksdb"
        );
    }

    #[test]
    fn no_library_package_is_an_empty_selection() {
        let metadata = json!({ "packages": [
            { "name": "tool", "targets": [{ "kind": ["bin"], "name": "tool" }] },
        ]});
        for backend in Backend::ALL {
            assert_eq!(
                packages(&metadata, backend).unwrap_err(),
                "empty selection: no library package for doctests"
            );
            assert!(packages(&json!({}), backend).is_err());
        }
    }
}
