//! `cargo xtask release`: checks made when a release is built.

use std::ffi::OsString;
use std::path::Path;

use serde_json::Value;

use crate::feature_policy::workspace_root;

const USAGE: &str = "usage: cargo xtask release check-version <tag>";

/// The one member that keeps a version of its own: a benchmark program that no release holds.
const OWN_VERSION_ALLOWED: &str = "graxbench";

pub fn run(args: &[OsString]) -> i32 {
    if let [what, ..] = args {
        if ["archive", "smoke", "floor"].iter().any(|own| what == own) {
            return crate::archive::run(args);
        }
    }
    let tag = match args {
        [what, tag] if what == "check-version" => tag.to_str(),
        _ => None,
    };
    let Some(tag) = tag else {
        eprintln!("{USAGE}");
        return 2;
    };
    match check_version(&workspace_root(), tag) {
        Ok(()) => {
            println!("release check-version: {tag} is the version of the workspace");
            0
        }
        Err(problems) => {
            for problem in problems {
                eprintln!("release check-version: {problem}");
            }
            1
        }
    }
}

/// `tag` is `v` and the workspace version, and every member takes that version. Gives every
/// problem found.
fn check_version(root: &Path, tag: &str) -> Result<(), Vec<String>> {
    let manifest = read_manifest(&root.join("Cargo.toml")).map_err(|error| vec![error])?;
    let version = manifest
        .get("workspace")
        .and_then(|workspace| workspace.get("package"))
        .and_then(|package| package.get("version"))
        .and_then(toml::Value::as_str)
        .ok_or_else(|| vec!["Cargo.toml has no workspace.package.version".to_owned()])?;
    let mut problems = Vec::new();
    if tag != format!("v{version}") {
        problems.push(format!(
            "the tag `{tag}` is not `v{version}`, the version of the workspace"
        ));
    }
    for (name, path) in members(root).map_err(|error| vec![error])? {
        if name == OWN_VERSION_ALLOWED {
            continue;
        }
        match read_manifest(&path) {
            Ok(manifest) if inherits_version(&manifest) => {}
            Ok(_) => problems.push(format!(
                "the crate `{name}` does not take its version from the workspace \
                 (`version.workspace = true`)"
            )),
            Err(error) => problems.push(error),
        }
    }
    match problems.is_empty() {
        true => Ok(()),
        false => Err(problems),
    }
}

fn inherits_version(manifest: &toml::Value) -> bool {
    manifest
        .get("package")
        .and_then(|package| package.get("version"))
        .and_then(|version| version.get("workspace"))
        .and_then(toml::Value::as_bool)
        == Some(true)
}

fn read_manifest(path: &Path) -> Result<toml::Value, String> {
    let text = std::fs::read_to_string(path)
        .map_err(|error| format!("{} is not read: {error}", path.display()))?;
    toml::from_str(&text).map_err(|error| format!("{} is not TOML: {error}", path.display()))
}

/// The name and manifest of every member of the workspace at `root`.
fn members(root: &Path) -> Result<Vec<(String, std::path::PathBuf)>, String> {
    let output = crate::gate::cargo()
        .args(["metadata", "--format-version=1", "--no-deps", "--locked"])
        .arg("--manifest-path")
        .arg(root.join("Cargo.toml"))
        .output()
        .map_err(|error| format!("cargo metadata does not start: {error}"))?;
    if !output.status.success() {
        let said = String::from_utf8_lossy(&output.stderr);
        return Err(format!("cargo metadata failed: {said}"));
    }
    let metadata: Value = serde_json::from_slice(&output.stdout)
        .map_err(|error| format!("cargo metadata is not JSON: {error}"))?;
    let packages = metadata["packages"]
        .as_array()
        .ok_or("cargo metadata has no packages")?;
    packages
        .iter()
        .map(|package| {
            let name = package["name"].as_str().ok_or("a package has no name")?;
            let manifest = package["manifest_path"]
                .as_str()
                .ok_or("a package has no manifest path")?;
            Ok((name.to_owned(), manifest.into()))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::{SystemTime, UNIX_EPOCH};

    use super::*;

    /// A workspace in a folder of its own, removed when dropped.
    struct Workspace(PathBuf);

    impl Workspace {
        /// Version 1.2.3, with one member for each `(folder, package name, version line)`.
        fn new(tag: &str, members: &[(&str, &str, &str)]) -> Self {
            static MADE: AtomicUsize = AtomicUsize::new(0);
            let number = MADE.fetch_add(1, Ordering::Relaxed);
            let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
            let name = format!(
                "xtask-release-{tag}-{}-{number}-{}",
                std::process::id(),
                now.as_nanos()
            );
            let root = std::env::temp_dir().join(name);
            fs::create_dir(&root).expect("a new folder");
            let workspace = Self(root);
            let write = |path: &str, text: String| {
                let path = workspace.0.join(path);
                fs::create_dir_all(path.parent().unwrap()).unwrap();
                fs::write(path, text).unwrap();
            };
            let folders: Vec<_> = members.iter().map(|member| member.0).collect();
            write(
                "Cargo.toml",
                format!(
                    "[workspace]\nresolver = \"2\"\nmembers = {folders:?}\n\
                     [workspace.package]\nversion = \"1.2.3\"\n"
                ),
            );
            write("Cargo.lock", lock(members));
            for (folder, name, version) in members {
                write(
                    &format!("{folder}/Cargo.toml"),
                    format!("[package]\nname = \"{name}\"\n{version}\n"),
                );
                write(&format!("{folder}/src/lib.rs"), String::new());
            }
            workspace
        }
    }

    impl Drop for Workspace {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn lock(members: &[(&str, &str, &str)]) -> String {
        let mut members = members.to_vec();
        members.sort_unstable_by_key(|member| member.1);
        let mut text = "version = 4\n".to_owned();
        for (_, name, line) in members {
            // A member without a version is 0.0.0.
            let version = match line {
                "" => "0.0.0",
                _ => line.split('"').nth(1).unwrap_or("1.2.3"),
            };
            text += &format!("\n[[package]]\nname = \"{name}\"\nversion = \"{version}\"\n");
        }
        text
    }

    const INHERITED: &str = "version.workspace = true";

    #[test]
    fn only_v_and_the_workspace_version_is_accepted() {
        let workspace = Workspace::new("tag", &[("crates/one", "one", INHERITED)]);
        assert_eq!(check_version(&workspace.0, "v1.2.3"), Ok(()));
        for tag in [
            "1.2.3",
            "v1.2",
            "v1.2.30",
            "v1.2.3-rc.1",
            "V1.2.3",
            "v1.2.4",
            "",
        ] {
            let problems = check_version(&workspace.0, tag).expect_err(tag);
            assert_eq!(problems.len(), 1, "{problems:?}");
            assert!(problems[0].contains("`v1.2.3`"), "{problems:?}");
        }
    }

    #[test]
    fn a_crate_with_its_own_version_is_named_even_when_it_is_the_same() {
        // The exempt name and two of the others stand in folders of another name.
        let members = [
            ("crates/bench", "graxbench", "version = \"0.0.0\""),
            ("crates/graxbench", "disguised", "version = \"9.0.0\""),
            ("crates/inherits", "inherits", INHERITED),
            ("crates/same", "same", "version = \"1.2.3\""),
            ("crates/silent", "silent", ""),
            ("tools/outside", "outside", "version = \"9.0.0\""),
        ];
        let workspace = Workspace::new("own", &members);
        let mut problems = check_version(&workspace.0, "v1.2.3").expect_err("four crates");
        problems.sort();
        let named = ["disguised", "outside", "same", "silent"].map(|name| {
            format!(
                "the crate `{name}` does not take its version from the workspace \
                 (`version.workspace = true`)"
            )
        });
        assert_eq!(problems, named);
    }

    #[test]
    fn this_workspace_passes_with_its_own_tag() {
        let tag = format!("v{}", env!("CARGO_PKG_VERSION"));
        assert_eq!(check_version(&workspace_root(), &tag), Ok(()));
    }

    #[test]
    fn arguments_other_than_one_tag_are_a_usage_error() {
        let args = |list: &[&str]| list.iter().map(OsString::from).collect::<Vec<_>>();
        for list in [
            &[][..],
            &["check-version"],
            &["check-version", "v1", "v2"],
            &["x", "v1"],
        ] {
            assert_eq!(run(&args(list)), 2, "{list:?}");
        }
    }
}
