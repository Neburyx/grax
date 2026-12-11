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
    /// `None` when it lies outside the root.
    pub fn from_export(filename: &str, root: &Path) -> Option<Self> {
        let path = Path::new(filename);
        let joined = if path.is_absolute() {
            path.to_path_buf()
        } else {
            root.join(path)
        };
        let normal = lexical(&joined)?;
        let root = lexical(root)?;
        let relative = normal.strip_prefix(&root).ok()?;
        let text = relative
            .components()
            .map(|component| component.as_os_str().to_str())
            .collect::<Option<Vec<_>>>()?
            .join("/");
        Self::parse(&text).ok()
    }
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
}
