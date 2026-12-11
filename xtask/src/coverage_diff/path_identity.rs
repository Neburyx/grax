//! One spelling for a repository file: `/`-separated, relative to the root, with no empty, `.` or
//! `..` component. Windows syntax (a backslash or a drive prefix), absolute paths, control
//! characters and git's quoted form are rejected rather than guessed at.

use std::fmt;
use std::path::{Component, Path};

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RepoPath(String);

impl RepoPath {
    pub fn parse(text: &str) -> Result<Self, String> {
        let reject = |why: &str| Err(format!("path `{}` {why}", text.escape_debug()));
        if text.is_empty() {
            return reject("is empty");
        }
        if text.starts_with('"') {
            return reject("is quoted by git");
        }
        if text.contains('\\') {
            return reject("uses a backslash (Windows path syntax)");
        }
        let bytes = text.as_bytes();
        if bytes.len() >= 2 && bytes[0].is_ascii_alphabetic() && bytes[1] == b':' {
            return reject("has a drive prefix (Windows path syntax)");
        }
        if text.starts_with('/') {
            return reject("is absolute");
        }
        if text.chars().any(char::is_control) {
            return reject("contains a control character");
        }
        if text
            .split('/')
            .any(|part| part.is_empty() || part == "." || part == "..")
        {
            return reject("has an empty, `.` or `..` component");
        }
        Ok(Self(text.to_owned()))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// An llvm-cov export filename (absolute, or relative to the root) as a repository path;
    /// `None` when it lies outside the root. Both sides are canonicalized when they exist, so a
    /// symlinked spelling of the root (macOS `/tmp` and `/private/tmp`) still matches; otherwise
    /// they are normalized lexically.
    pub fn from_export(filename: &str, root: &Path) -> Option<Self> {
        let path = Path::new(filename);
        let joined = if path.is_absolute() {
            path.to_path_buf()
        } else {
            root.join(path)
        };
        // Canonical against canonical first; a name that no longer exists stays lexical, so it
        // is also tried against the lexical root.
        let normal = resolved(&joined)?;
        let lexical_root = lexical(root)?;
        let canonical_root = resolved(root)?;
        let relative = normal
            .strip_prefix(&canonical_root)
            .or_else(|_| normal.strip_prefix(&lexical_root))
            .ok()?;
        let text = relative
            .components()
            .map(|component| component.as_os_str().to_str())
            .collect::<Option<Vec<_>>>()?
            .join("/");
        Self::parse(&text).ok()
    }
}

fn resolved(path: &Path) -> Option<std::path::PathBuf> {
    std::fs::canonicalize(path).ok().or_else(|| lexical(path))
}

/// Resolve `.` and `..` without touching the file system; `None` when `..` escapes the top.
fn lexical(path: &Path) -> Option<std::path::PathBuf> {
    let mut out = std::path::PathBuf::new();
    for component in path.components() {
        match component {
            Component::CurDir => {}
            Component::ParentDir => {
                if !out.pop() {
                    return None;
                }
            }
            other => out.push(other.as_os_str()),
        }
    }
    Some(out)
}

impl fmt::Display for RepoPath {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn repo_paths_reject_windows_and_escapes() {
        assert_eq!(
            RepoPath::parse("crates/grax/src/lib.rs").map(|p| p.to_string()),
            Ok("crates/grax/src/lib.rs".to_owned())
        );
        for bad in [
            "",
            "crates\\grax\\src\\lib.rs",
            "C:/repo/lib.rs",
            "c:lib.rs",
            "/abs/lib.rs",
            "crates//lib.rs",
            "crates/./lib.rs",
            "crates/../lib.rs",
            "crates/lib.rs/",
            "\"crates/odd\\303\\251.rs\"",
            "crates/tab\tname.rs",
        ] {
            assert!(RepoPath::parse(bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn export_names_map_into_the_root() {
        let root = Path::new("/work/repo");
        let path = |name: &str| RepoPath::from_export(name, root).map(|p| p.to_string());
        assert_eq!(
            path("/work/repo/crates/grax/src/lib.rs"),
            Some("crates/grax/src/lib.rs".to_owned())
        );
        assert_eq!(
            path("/work/repo/crates/grax/../grax/src/./db.rs"),
            Some("crates/grax/src/db.rs".to_owned())
        );
        assert_eq!(
            path("crates/grax/src/lib.rs"),
            Some("crates/grax/src/lib.rs".to_owned())
        );
        assert_eq!(path("/home/u/.cargo/registry/src/x/lib.rs"), None);
        assert_eq!(path("/work/repo-other/crates/lib.rs"), None);
        assert_eq!(path("/work/repo/../outside.rs"), None);
    }

    #[cfg(unix)]
    #[test]
    fn symlinked_roots_match_their_canonical_spelling() {
        let base = std::env::temp_dir().join(format!("xtask-canon-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&base);
        let real = base.join("real");
        std::fs::create_dir_all(real.join("crates/grax/src")).expect("dirs");
        std::fs::write(real.join("crates/grax/src/lib.rs"), "").expect("file");
        let link = base.join("link");
        std::os::unix::fs::symlink(&real, &link).expect("symlink");
        let canonical = std::fs::canonicalize(&real).expect("canonical");
        let name = |root: &Path, file: &str| {
            root.join("crates/grax/src")
                .join(file)
                .display()
                .to_string()
        };
        for (filename, root, expected) in [
            (
                name(&canonical, "lib.rs"),
                link.as_path(),
                "crates/grax/src/lib.rs",
            ),
            (
                name(&link, "lib.rs"),
                canonical.as_path(),
                "crates/grax/src/lib.rs",
            ),
            (
                name(&link, "lib.rs"),
                link.as_path(),
                "crates/grax/src/lib.rs",
            ),
            // A name that no longer exists, under the symlinked spelling of the root.
            (
                name(&link, "gone.rs"),
                link.as_path(),
                "crates/grax/src/gone.rs",
            ),
        ] {
            assert_eq!(
                RepoPath::from_export(&filename, root).map(|p| p.to_string()),
                Some(expected.to_owned()),
                "{filename} under {}",
                root.display()
            );
        }
        let _ = std::fs::remove_dir_all(&base);
    }
}
