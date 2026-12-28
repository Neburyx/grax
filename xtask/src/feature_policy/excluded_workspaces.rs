//! The manifests outside the main workspace.
//!
//! The other rules read the main workspace only, so a package excluded from it could ask for one of
//! Grax's test-only features unseen. Every tracked `Cargo.toml` outside it is read here. None may ask
//! for such a feature of the Grax package that declares it, apart from the one pinned here: the store
//! read-back program, which stays unpublished, excluded and unused. A path dependency of one of these
//! manifests must lead to another that is read, so that no support crate is left out.
//!
//! The scope is those features. Features of other packages, `tokio`'s `test-util` among them, are
//! not looked at here, and neither is a `[patch]` table.

use std::collections::BTreeMap;
use std::path::Path;
use std::process::Command;

use serde_json::Value;

use super::support_forwarding::CONSUMERS;
use super::{workspace_root, Violation, STORAGE};

/// The pinned manifest and its package, and what it asks of `grax-storage`: one unconditional
/// normal dependency on the crate in this tree, without defaults, with these features.
const READBACK: &str = "bench/readback-rocks/Cargo.toml";
const READBACK_PACKAGE: &str = "rocks-readback";
const READBACK_FEATURES: [&str; 1] = ["fault-injection"];

fn text<'a>(value: &'a Value, key: &str) -> &'a str {
    value[key].as_str().unwrap_or_default()
}

fn list<'a>(value: &'a Value, key: &str) -> impl Iterator<Item = &'a Value> {
    value[key].as_array().into_iter().flatten()
}

/// Whether `package` is a Grax package that declares the test-only `feature`.
fn test_only(package: &str, feature: &str) -> bool {
    (package == STORAGE && feature == "fault-injection")
        || CONSUMERS
            .iter()
            .any(|one| one.name == package && one.features.contains(&feature))
}

/// Every way `package` asks for a test-only feature, by dependency or by feature table.
fn requests(package: &Value) -> Vec<String> {
    let mut found = Vec::new();
    // What the feature table calls each dependency, and the package it is.
    let mut called = BTreeMap::new();
    for dependency in list(package, "dependencies") {
        let name = text(dependency, "name");
        called.insert(dependency["rename"].as_str().unwrap_or(name), name);
        for feature in list(dependency, "features").filter_map(Value::as_str) {
            if test_only(name, feature) {
                found.push(format!("{name} with {feature}"));
            }
        }
    }
    for (table, members) in package["features"].as_object().into_iter().flatten() {
        for member in members.as_array().into_iter().flatten() {
            let Some((key, feature)) = member.as_str().and_then(|m| m.split_once('/')) else {
                continue;
            };
            let key = key.trim_end_matches('?');
            if called.get(key).is_some_and(|name| test_only(name, feature)) {
                found.push(format!("feature {table} turns on {key}/{feature}"));
            }
        }
    }
    found
}

/// `path` under `root`, with `/` separators; a path outside `root` stays whole.
fn relative(root: &Path, path: &str) -> String {
    let path = Path::new(path);
    let path = path.strip_prefix(root).unwrap_or(path);
    path.to_string_lossy().replace('\\', "/")
}

/// The manifests each path dependency of `package` leads to.
fn path_dependencies<'a>(root: &'a Path, package: &'a Value) -> impl Iterator<Item = String> + 'a {
    list(package, "dependencies")
        .filter_map(|dependency| dependency["path"].as_str())
        .map(move |path| format!("{}/Cargo.toml", relative(root, path)))
}

fn metadata(root: &Path, manifest: &str) -> Result<Value, Violation> {
    let fail = |why: String| Violation(format!("cannot read {manifest}: {why}"));
    let output = Command::new(std::env::var_os("CARGO").unwrap_or_else(|| "cargo".into()))
        .args([
            "metadata",
            "--no-deps",
            "--offline",
            "--format-version",
            "1",
        ])
        .args(["--manifest-path", manifest])
        .current_dir(root)
        .output()
        .map_err(|error| fail(error.to_string()))?;
    if !output.status.success() {
        return Err(fail(String::from_utf8_lossy(&output.stderr).into_owned()));
    }
    serde_json::from_slice(&output.stdout).map_err(|error| fail(error.to_string()))
}

/// Every tracked `Cargo.toml` of the repository at `root`, wherever it lies.
fn tracked_manifests(root: &Path) -> Result<Vec<String>, Violation> {
    let fail = |why: String| {
        Violation(format!(
            "cannot list the tracked manifests with `git`: {why}"
        ))
    };
    let output = Command::new("git")
        .args(["ls-files", "-z", "--", ":(glob)**/Cargo.toml"])
        .current_dir(root)
        // A hook sets these, and they would make `git` list another tree than `root`.
        .env_remove("GIT_DIR")
        .env_remove("GIT_WORK_TREE")
        .output()
        .map_err(|error| fail(error.to_string()))?;
    if !output.status.success() {
        return Err(fail(String::from_utf8_lossy(&output.stderr).into_owned()));
    }
    let names = String::from_utf8(output.stdout).map_err(|error| fail(error.to_string()))?;
    Ok(names.split_terminator('\0').map(str::to_owned).collect())
}

/// The rule over the repository at `root`, whose tracked manifests are `manifests`.
fn check(root: &Path, manifests: &[String]) -> Result<Vec<Violation>, Violation> {
    let root = root
        .canonicalize()
        .map_err(|error| Violation(format!("cannot read {}: {error}", root.display())))?;
    let root = root.as_path();
    let main = metadata(root, "Cargo.toml")?;
    let manifest_of = |package: &Value| relative(root, text(package, "manifest_path"));
    let members: Vec<String> = list(&main, "packages").map(manifest_of).collect();
    let readback_folder = READBACK.trim_end_matches("/Cargo.toml");
    let storage_manifest = format!("crates/{STORAGE}/Cargo.toml");
    let mut violations = Vec::new();
    let mut refuse = |what: String| violations.push(Violation(what));
    let mut readback_seen = false;

    let mut packages: Vec<(String, Value)> = Vec::new();
    for manifest in manifests {
        if manifest == "Cargo.toml" || members.contains(manifest) {
            continue;
        }
        let document = metadata(root, manifest)?;
        let package = list(&document, "packages")
            .find(|package| manifest_of(package) == *manifest)
            .cloned();
        match package {
            Some(package) => packages.push((manifest.clone(), package)),
            None => {
                let folder = relative(root, text(&document, "workspace_root"));
                if format!("{folder}/Cargo.toml") != *manifest {
                    refuse(format!("{manifest} has no package and is not a workspace"));
                }
            }
        }
    }

    for (manifest, package) in &packages {
        for led_to in path_dependencies(root, package) {
            if !manifests.contains(&led_to) && !members.contains(&led_to) {
                refuse(format!(
                    "{manifest} depends on {led_to}, which is not tracked"
                ));
            }
        }
        if manifest != READBACK {
            for request in requests(package) {
                refuse(format!(
                    "{manifest} asks for a test-only feature and is not pinned: {request}"
                ));
            }
            continue;
        }
        readback_seen = true;
        if text(package, "name") != READBACK_PACKAGE {
            refuse(format!("{READBACK} must hold {READBACK_PACKAGE}"));
        }
        if !package["publish"].as_array().is_some_and(Vec::is_empty) {
            refuse(format!("{READBACK} must be `publish = false`"));
        }
        let storage: Vec<&Value> = list(package, "dependencies")
            .filter(|dependency| text(dependency, "name") == STORAGE)
            .collect();
        let pinned = matches!(storage.as_slice(), [only]
            if only["kind"].is_null()
                && only["target"].is_null()
                && only["optional"] == false
                && only["uses_default_features"] == false
                && only["path"].as_str().is_some_and(|path| {
                    format!("{}/Cargo.toml", relative(root, path)) == storage_manifest
                })
                && list(only, "features").filter_map(Value::as_str).eq(READBACK_FEATURES));
        if !pinned || requests(package).len() != 1 {
            refuse(format!(
                "{READBACK} must ask for exactly {READBACK_FEATURES:?}, from one unconditional \
                 normal dependency on {storage_manifest} without defaults"
            ));
        }
    }
    if !readback_seen {
        refuse(format!(
            "{READBACK} is pinned but is not outside the main workspace"
        ));
    }

    let in_main = list(&main, "packages").map(|package| (manifest_of(package), package));
    let outside = packages
        .iter()
        .map(|(manifest, package)| (manifest.clone(), package));
    for (manifest, package) in in_main.chain(outside) {
        if path_dependencies(root, package).any(|led_to| led_to == READBACK) {
            refuse(format!("{manifest} depends on {readback_folder}"));
        }
    }
    Ok(violations)
}

/// The rule over the live tree.
pub fn excluded_workspace_violations() -> Vec<Violation> {
    let root = workspace_root();
    tracked_manifests(&root)
        .and_then(|manifests| check(&root, &manifests))
        .unwrap_or_else(|violation| vec![violation])
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;

    /// A temporary folder, removed with what it holds.
    struct Scratch(PathBuf);

    impl Scratch {
        fn new() -> Self {
            static MADE: AtomicUsize = AtomicUsize::new(0);
            let number = MADE.fetch_add(1, Ordering::Relaxed);
            let name = format!("xtask-excluded-{}-{number}", std::process::id());
            let path = std::env::temp_dir().join(name);
            std::fs::create_dir_all(&path).expect("a folder");
            Self(path)
        }
    }

    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    const STORAGE_EDGE: &str = "grax-storage = { path = \"../../crates/grax-storage\", \
        default-features = false, features = [\"fault-injection\"] }";

    /// A small repository: a main workspace, the read-back program, a virtual workspace, and the
    /// manifests of `more`, each with its text after the package name; those of `untracked` are on
    /// disk only. The read-back program is publishable if its dependencies begin with `#publishable`.
    /// Returns what is refused.
    fn refused(
        readback: (&str, &str),
        main_dependencies: &str,
        more: &[(&str, &str)],
        untracked: &[&str],
    ) -> String {
        let root = Scratch::new();
        let write = |file: &str, text: &str| {
            let path = root.0.join(file);
            std::fs::create_dir_all(path.parent().expect("a folder")).expect("folders");
            std::fs::write(path, text).expect("a file");
        };
        let mut manifests = vec!["Cargo.toml".to_owned(), "spikes/Cargo.toml".to_owned()];
        write(
            "Cargo.toml",
            "[workspace]\nmembers = [\"crates/*\"]\nexclude = [\"bench\", \"spikes\"]\n",
        );
        write("spikes/Cargo.toml", "[workspace]\n");
        let mut package = |folder: &str, name: &str, rest: &str| {
            let manifest = format!("{folder}/Cargo.toml");
            write(
                &manifest,
                &format!("[package]\nname = \"{name}\"\nversion = \"0.0.0\"\n{rest}"),
            );
            write(&format!("{folder}/src/lib.rs"), "");
            manifests.push(manifest);
        };
        package(
            "crates/grax-storage",
            STORAGE,
            "[features]\nfault-injection = []\n",
        );
        package(
            "crates/grax",
            "grax",
            &format!("[dependencies]\n{main_dependencies}\n"),
        );
        let (name, dependencies) = readback;
        let publish = if dependencies.starts_with("#publishable") {
            ""
        } else {
            "publish = false\n"
        };
        package(
            "bench/readback-rocks",
            name,
            &format!("{publish}[workspace]\n{dependencies}\n"),
        );
        for (folder, rest) in more {
            let name = folder.rsplit('/').next().expect("a name");
            package(folder, name, &format!("[workspace]\n{rest}\n"));
        }
        manifests.retain(|one| {
            !untracked
                .iter()
                .any(|folder| one.starts_with(&format!("{folder}/")))
        });
        let found = check(&root.0, &manifests).expect("the manifests are read");
        found
            .iter()
            .map(|violation| violation.0.as_str())
            .collect::<Vec<_>>()
            .join("\n")
    }

    fn pinned() -> String {
        format!("[dependencies]\n{STORAGE_EDGE}")
    }

    fn refused_with(more: &[(&str, &str)]) -> String {
        refused((READBACK_PACKAGE, &pinned()), "", more, &[])
    }

    #[test]
    fn the_tree_passes_and_git_lists_its_excluded_manifests() {
        let manifests = tracked_manifests(&workspace_root()).expect("git");
        for expected in [READBACK, "crates/grax-storage/fuzz/Cargo.toml"] {
            assert!(manifests.iter().any(|one| one == expected), "{manifests:?}");
        }
        assert_eq!(excluded_workspace_violations(), []);
    }

    #[test]
    fn a_folder_that_git_cannot_list_is_refused() {
        let folder = Scratch::new();
        // A folder that is not there fails wherever temporary files are kept.
        let error = tracked_manifests(&folder.0.join("absent")).expect_err("no such folder");
        assert!(
            error.0.contains("tracked manifests with `git`"),
            "{error:?}"
        );
    }

    #[test]
    fn the_pinned_read_back_program_passes() {
        assert_eq!(refused_with(&[]), "");
    }

    #[test]
    fn a_renamed_read_back_program_that_the_main_workspace_uses_is_rejected() {
        let found = refused(
            ("other-name", &pinned()),
            "other-name = { path = \"../../bench/readback-rocks\" }",
            &[],
            &[],
        );
        assert!(found.contains("must hold rocks-readback"), "{found}");
        assert!(
            found.contains("crates/grax/Cargo.toml depends on bench/readback-rocks"),
            "{found}"
        );
    }

    #[test]
    fn a_target_specific_request_by_the_read_back_program_is_rejected() {
        let edge = format!("[target.'cfg(unix)'.dependencies]\n{STORAGE_EDGE}");
        let found = refused((READBACK_PACKAGE, &edge), "", &[], &[]);
        assert!(found.contains("must ask for exactly"), "{found}");
    }

    #[test]
    fn a_publishable_read_back_program_is_rejected() {
        let publishable = format!("#publishable\n{}", pinned());
        let found = refused((READBACK_PACKAGE, &publishable), "", &[], &[]);
        assert_eq!(found, format!("{READBACK} must be `publish = false`"));
    }

    #[test]
    fn a_second_feature_on_the_pinned_edge_is_rejected() {
        let edge = pinned().replace("\"fault-injection\"", "\"fault-injection\", \"other\"");
        let found = refused((READBACK_PACKAGE, &edge), "", &[], &[]);
        assert!(found.contains("must ask for exactly"), "{found}");
    }

    #[test]
    fn a_read_back_program_that_is_not_read_as_excluded_is_rejected() {
        let folder = READBACK.trim_end_matches("/Cargo.toml");
        let found = refused((READBACK_PACKAGE, &pinned()), "", &[], &[folder]);
        assert_eq!(
            found,
            format!("{READBACK} is pinned but is not outside the main workspace")
        );
    }

    #[test]
    fn weak_forwarding_is_rejected() {
        let found = refused_with(&[(
            "bench/tool",
            "[dependencies]\nstore = { package = \"grax-storage\", path = \
             \"../../crates/grax-storage\", optional = true }\n\
             [features]\nextra = [\"store?/fault-injection\"]",
        )]);
        assert!(found.contains("turns on store/fault-injection"), "{found}");
    }

    #[test]
    fn a_hidden_support_crate_is_read_or_refused() {
        let tool = (
            "bench/tool",
            "[dependencies]\nsupport = { path = \"../.support/support\" }",
        );
        let support = (
            "bench/.support/support",
            "[dependencies]\ngrax-storage = { path = \"../../../crates/grax-storage\", \
             features = [\"fault-injection\"] }",
        );
        let found = refused_with(&[tool, support]);
        assert!(
            found.contains("bench/.support/support/Cargo.toml asks"),
            "{found}"
        );
        let found = refused(
            (READBACK_PACKAGE, &pinned()),
            "",
            &[tool, support],
            &[support.0],
        );
        assert!(found.contains("which is not tracked"), "{found}");
    }

    #[test]
    fn a_feature_of_the_same_name_in_another_package_is_accepted() {
        let tool = (
            "bench/tool",
            "[dependencies]\nother = { path = \"../other\", features = [\"fault-injection\"] }",
        );
        let other = ("bench/other", "[features]\nfault-injection = []");
        assert_eq!(refused_with(&[tool, other]), "");
    }

    #[test]
    fn a_second_tool_that_uses_the_read_back_program_is_rejected() {
        let found = refused_with(&[(
            "bench/tool",
            "[dependencies]\nrocks-readback = { path = \"../readback-rocks\" }",
        )]);
        assert_eq!(
            found,
            "bench/tool/Cargo.toml depends on bench/readback-rocks"
        );
    }
}
