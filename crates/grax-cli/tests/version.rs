//! `grax --version` names the program and its version and needs no database.
//!
//! A test build names no commit: the line with one is tested beside `version_line`, and a built
//! release is where the commit itself can be checked.
#![forbid(unsafe_code)]

use std::path::PathBuf;
use std::process::{Command, Output, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

/// A folder of the test's own, removed when dropped.
struct Folder(PathBuf);

impl Folder {
    fn new() -> Self {
        static MADE: AtomicUsize = AtomicUsize::new(0);
        let number = MADE.fetch_add(1, Ordering::Relaxed);
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("a clock");
        let name = format!(
            "grax-version-{}-{number}-{}",
            std::process::id(),
            now.as_nanos()
        );
        let path = std::env::temp_dir().join(name);
        std::fs::create_dir(&path).expect("a new folder");
        Self(path)
    }

    fn entries(&self) -> usize {
        std::fs::read_dir(&self.0).expect("the folder").count()
    }
}

impl Drop for Folder {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn grax(args: &[&str], folder: &std::path::Path) -> Output {
    Command::new(env!("CARGO_BIN_EXE_grax"))
        .args(args)
        .current_dir(folder)
        .stdin(Stdio::null())
        .output()
        .expect("grax starts")
}

#[test]
fn version_prints_one_line_and_touches_nothing() {
    let folder = Folder::new();

    let version = grax(&["--version"], &folder.0);
    let more = grax(&["--version", "extra"], &folder.0);
    let left = folder.entries();

    let commit = option_env!("GRAX_BUILD_COMMIT").filter(|commit| !commit.is_empty());
    let commit = commit.map_or(String::new(), |commit| format!(" (commit {commit})"));
    let expected = format!("grax {}{commit}\n", env!("CARGO_PKG_VERSION"));
    assert_eq!(version.status.code(), Some(0));
    assert_eq!(String::from_utf8_lossy(&version.stdout), expected);
    assert_eq!(String::from_utf8_lossy(&version.stderr), "");

    assert_eq!(more.status.code(), Some(1));
    assert_eq!(more.stdout, b"");
    let usage = String::from_utf8_lossy(&more.stderr);
    assert!(usage.starts_with("Usage: grax "), "{usage}");
    assert!(usage.ends_with("\n       grax --version\n"), "{usage}");
    assert_eq!(left, 0);
}

#[test]
fn after_open_the_word_is_a_path() {
    let folder = Folder::new();

    let opened = grax(&["open", "--version"], &folder.0);

    let said = String::from_utf8_lossy(&opened.stderr);
    assert_eq!(opened.status.code(), Some(1), "{said}");
    assert!(
        said.contains("failed to open database \"--version\""),
        "{said}"
    );
    assert_eq!(String::from_utf8_lossy(&opened.stdout), "");
}

#[test]
fn a_version_that_cannot_be_written_fails() {
    let folder = Folder::new();
    let (reader, writer) = std::io::pipe().expect("a pipe");
    drop(reader);

    let status = Command::new(env!("CARGO_BIN_EXE_grax"))
        .arg("--version")
        .current_dir(&folder.0)
        .stdin(Stdio::null())
        .stdout(writer)
        .stderr(Stdio::null())
        .status()
        .expect("grax starts");

    assert_eq!(status.code(), Some(1));
}
