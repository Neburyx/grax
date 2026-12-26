//! The manifests outside the main workspace.
//!
//! The other rules read the main workspace only, so a package excluded from it could ask for a
//! test-only feature unseen. No excluded manifest may, apart from the one pinned here: the store
//! read-back program, which stays unpublished, excluded and unused by the main workspace.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

use serde_json::Value;

use super::{cargo_stdout, workspace_root, Violation, STORAGE};

const TEST_FEATURES: [&str; 4] = [
    "control-test",
    "fault-injection",
    "host-selectors",
    "occupier-hold",
];

/// The pinned manifest, relative to the root, and what it asks of `grax-storage`: one normal
/// dependency, without defaults, with these features.
const READBACK: &str = "bench/readback-rocks/Cargo.toml";
const READBACK_PACKAGE: &str = "rocks-readback";
const READBACK_FEATURES: [&str; 1] = ["fault-injection"];

/// An excluded manifest, relative to the root, and its package from `cargo metadata --no-deps`.
pub type Excluded = (String, Value);

fn text<'a>(value: &'a Value, key: &str) -> &'a str {
    value[key].as_str().unwrap_or_default()
}

fn list<'a>(value: &'a Value, key: &str) -> impl Iterator<Item = &'a Value> {
    value[key].as_array().into_iter().flatten()
}

/// Every way `package` asks for a test-only feature, by dependency or by feature table.
fn requests(package: &Value) -> Vec<String> {
    let test_only = |feature: &str| TEST_FEATURES.contains(&feature);
    let mut found = Vec::new();
    for dependency in list(package, "dependencies") {
        let mut asked = list(dependency, "features").filter_map(Value::as_str);
        if let Some(feature) = asked.find(|feature| test_only(feature)) {
            found.push(format!("{} with {feature}", text(dependency, "name")));
        }
    }
    for (table, members) in package["features"].as_object().into_iter().flatten() {
        let mut members = members.as_array().into_iter().flatten();
        if let Some(member) = members.find_map(|member| {
            let member = member.as_str()?;
            test_only(member.split_once('/')?.1).then_some(member)
        }) {
            found.push(format!("feature {table} turns on {member}"));
        }
    }
    found
}

/// The rule over the `excluded` manifests and the main workspace's `cargo metadata --no-deps`.
pub fn check_excluded(excluded: &[Excluded], main: &Value) -> Vec<Violation> {
    let mut violations = Vec::new();
    let mut refuse = |what: String| violations.push(Violation(what));

    for (manifest, package) in excluded.iter().filter(|(manifest, _)| manifest != READBACK) {
        for request in requests(package) {
            refuse(format!(
                "{manifest} asks for a test-only feature and is not pinned: {request}"
            ));
        }
    }

    // A package that joins the main workspace is not among the excluded ones.
    match excluded.iter().find(|(manifest, _)| manifest == READBACK) {
        None => refuse(format!(
            "{READBACK} is pinned but is not outside the main workspace"
        )),
        Some((_, package)) => {
            if !package["publish"].as_array().is_some_and(Vec::is_empty) {
                refuse(format!("{READBACK} must be `publish = false`"));
            }
            let storage: Vec<&Value> = list(package, "dependencies")
                .filter(|dependency| text(dependency, "name") == STORAGE)
                .collect();
            let pinned = matches!(storage.as_slice(), [only]
                if only["kind"].is_null()
                    && only["uses_default_features"] == false
                    && list(only, "features").filter_map(Value::as_str).eq(READBACK_FEATURES));
            if !pinned || requests(package).len() != 1 {
                refuse(format!(
                    "{READBACK} must ask for exactly {READBACK_FEATURES:?}, from one normal \
                     dependency on {STORAGE} without defaults"
                ));
            }
        }
    }

    for package in list(main, "packages") {
        if list(package, "dependencies")
            .any(|dependency| text(dependency, "name") == READBACK_PACKAGE)
        {
            refuse(format!(
                "{} depends on {READBACK_PACKAGE}",
                text(package, "name")
            ));
        }
    }
    violations
}

/// Every `Cargo.toml` under `folder`, links, hidden folders and build folders left out.
fn manifests(folder: &Path, found: &mut Vec<PathBuf>) -> std::io::Result<()> {
    for entry in std::fs::read_dir(folder)? {
        let entry = entry?;
        let name = entry.file_name();
        let name = name.to_string_lossy();
        let kind = entry.file_type()?;
        if kind.is_dir() && !name.starts_with('.') && name != "target" && name != "node_modules" {
            manifests(&entry.path(), found)?;
        } else if kind.is_file() && name == "Cargo.toml" {
            found.push(entry.path());
        }
    }
    Ok(())
}

fn metadata(manifest: &str) -> Result<Value, Violation> {
    let json = cargo_stdout(&[
        "metadata",
        "--no-deps",
        "--format-version",
        "1",
        "--manifest-path",
        manifest,
    ])?;
    serde_json::from_str(&json)
        .map_err(|error| Violation(format!("malformed cargo metadata for {manifest}: {error}")))
}

/// The excluded packages of the tree at `root`, and the main workspace's metadata.
fn read(root: &Path) -> Result<(Vec<Excluded>, Value), Violation> {
    let relative = |path: &Path| {
        let path = path.strip_prefix(root).unwrap_or(path);
        path.to_string_lossy().replace('\\', "/")
    };
    let relative_of = |package: &Value| relative(Path::new(text(package, "manifest_path")));
    let main = metadata("Cargo.toml")?;
    let members: BTreeSet<String> = list(&main, "packages").map(relative_of).collect();
    let mut found = Vec::new();
    manifests(root, &mut found)
        .map_err(|error| Violation(format!("cannot walk the tree: {error}")))?;
    let mut excluded = Vec::new();
    for manifest in found.iter().map(|path| relative(path)) {
        if manifest == "Cargo.toml" || members.contains(&manifest) {
            continue;
        }
        // A virtual manifest has no package of its own; the walk finds its members.
        let document = metadata(&manifest)?;
        let package = list(&document, "packages").find(|package| relative_of(package) == manifest);
        excluded.extend(package.map(|package| (manifest.clone(), package.clone())));
    }
    Ok((excluded, main))
}

/// The rule over the live tree.
pub fn excluded_workspace_violations() -> Vec<Violation> {
    match read(&workspace_root()) {
        Ok((excluded, main)) => check_excluded(&excluded, &main),
        Err(violation) => vec![violation],
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn dependency(name: &str, features: &[&str]) -> Value {
        json!({ "name": name, "kind": null, "uses_default_features": false, "features": features })
    }

    fn excluded(manifest: &str, dependencies: Value) -> Excluded {
        let package = json!({ "publish": [], "features": {}, "dependencies": dependencies });
        (manifest.to_owned(), package)
    }

    fn readback() -> Excluded {
        excluded(READBACK, json!([dependency(STORAGE, &["fault-injection"])]))
    }

    fn main_with(dependencies: Value) -> Value {
        json!({ "packages": [{ "name": "graxbench", "dependencies": dependencies }] })
    }

    fn assert_refused(excluded: &[Excluded], main: &Value, expected: &str) {
        let found = check_excluded(excluded, main);
        assert!(
            found.iter().any(|violation| violation.0.contains(expected)),
            "no `{expected}` in {found:?}"
        );
    }

    #[test]
    fn the_tree_passes_and_its_excluded_manifests_are_found() {
        let (found, main) = read(&workspace_root()).expect("the tree is read");
        let manifests: Vec<&str> = found
            .iter()
            .map(|(manifest, _)| manifest.as_str())
            .collect();
        for expected in [READBACK, "crates/grax-storage/fuzz/Cargo.toml"] {
            assert!(manifests.contains(&expected), "{manifests:?}");
        }
        assert_eq!(check_excluded(&found, &main), []);
    }

    #[test]
    fn another_request_by_the_read_back_program_is_rejected() {
        for more in [
            json!([dependency(STORAGE, &["fault-injection", "control-test"])]),
            json!([
                dependency(STORAGE, &["fault-injection"]),
                dependency("grax-server", &["host-selectors"]),
            ]),
        ] {
            let changed = excluded(READBACK, more);
            assert_refused(&[changed], &main_with(json!([])), "must ask for exactly");
        }
    }

    #[test]
    fn a_publishable_read_back_program_is_rejected() {
        let mut published = readback();
        published.1["publish"] = Value::Null;
        assert_refused(&[published], &main_with(json!([])), "publish = false");
    }

    #[test]
    fn a_read_back_program_that_joins_the_main_workspace_is_rejected() {
        assert_refused(&[], &main_with(json!([])), "not outside the main workspace");
    }

    #[test]
    fn a_main_workspace_dependency_on_the_read_back_program_is_rejected() {
        let main = main_with(json!([dependency(READBACK_PACKAGE, &[])]));
        assert_refused(&[readback()], &main, "graxbench depends on");
    }

    #[test]
    fn another_excluded_manifest_with_a_test_feature_is_rejected() {
        let other = excluded(
            "bench/other/Cargo.toml",
            json!([dependency(STORAGE, &["fault-injection"])]),
        );
        let main = main_with(json!([]));
        assert_refused(&[readback(), other], &main, "is not pinned");
        let mut forwarding = excluded("spikes/x/Cargo.toml", json!([]));
        forwarding.1["features"] = json!({ "default": ["grax-server?/occupier-hold"] });
        assert_refused(&[readback(), forwarding], &main, "turns on");
    }
}
