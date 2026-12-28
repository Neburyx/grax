//! `cargo xtask production-binary`: the release server holds none of the listed seam texts.
//!
//! It builds the server as it ships and reads the binary for the texts of the server's
//! `host/seam_texts.rs`. That none is found says something only because it also builds the same
//! profile with the seam features and finds every one there. It says nothing about code that
//! holds none of those texts.
//!
//! Both builds use the one target directory, so that what they share is compiled once. Each binary
//! is read as soon as it is built, and the production build is last, so that it is what stays.
//!
//! The production build also builds `grax`, and the two programs of that build are then started
//! (see `shipped_programs`).

use std::path::{Path, PathBuf};
use std::process::Stdio;

use crate::feature_policy::Violation;

#[path = "../../crates/grax-server/src/host/seam_texts.rs"]
mod seam_texts;

/// Text every build of the server holds, so that a file that is not the server does not pass.
const SERVER: &str = "event=starting";

const SEAM_FEATURES: &str =
    "host-selectors,occupier-hold,grax-storage/fault-injection,grax-query/test-hooks";

fn markers() -> impl Iterator<Item = &'static str> {
    let names = seam_texts::NAMES.iter().chain(&seam_texts::SERVING_NAMES);
    names.chain(&seam_texts::TEXTS).copied()
}

/// Which markers the server at `path` holds, and which it lacks.
fn scan(path: &Path) -> Result<(Vec<&'static str>, Vec<&'static str>), Violation> {
    let binary = std::fs::read(path)
        .map_err(|error| Violation(format!("{} is not read: {error}", path.display())))?;
    // Lossy text keeps every listed text whole, and searching it is quick in a debug xtask.
    let text = String::from_utf8_lossy(&binary);
    let holds = |wanted: &str| text.contains(wanted);
    if !holds(SERVER) {
        return Err(Violation(format!(
            "{} lacks `{SERVER}`, so it is not the server",
            path.display()
        )));
    }
    Ok(markers().partition(|marker| holds(marker)))
}

const SERVER_BUILD: [&str; 4] = ["-p", "grax-server", "--bin", "grax-server"];
const PRODUCTION_BUILD: [&str; 4] = ["-p", "grax-cli", "--bin", "grax"];

/// Build in release, with `args` after the server's, and give what Cargo said of the artifacts.
fn build(args: &[&str]) -> Result<String, Violation> {
    let output = crate::gate::cargo()
        .args(["build", "--locked", "--release"])
        .args(SERVER_BUILD)
        .arg("--message-format=json-render-diagnostics")
        .args(args)
        .stderr(Stdio::inherit())
        .output();
    let failed = || Violation("the server did not build".to_owned());
    let output = output.map_err(|_| failed())?;
    if !output.status.success() {
        return Err(failed());
    }
    Ok(String::from_utf8_lossy(&output.stdout).into_owned())
}

/// The `executable` of `program` among the messages of a build.
fn executable(messages: &str, program: &str) -> Result<PathBuf, Violation> {
    messages
        .lines()
        .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
        .filter(|message| message["reason"] == "compiler-artifact")
        .filter(|message| message["target"]["name"] == program)
        .find_map(|message| message["executable"].as_str().map(PathBuf::from))
        .ok_or_else(|| Violation(format!("Cargo named no {program} binary")))
}

fn check() -> Result<Vec<Violation>, Violation> {
    let seams = build(&["--features", SEAM_FEATURES])?;
    let (_, lacked) = scan(&executable(&seams, "grax-server")?)?;
    let mut violations: Vec<_> = lacked
        .into_iter()
        .map(|marker| {
            Violation(format!(
                "a release server with the seams lacks `{marker}`, so its absence shows nothing"
            ))
        })
        .collect();
    let production = build(&PRODUCTION_BUILD)?;
    let server = executable(&production, "grax-server")?;
    let (found, _) = scan(&server)?;
    violations.extend(
        found
            .into_iter()
            .map(|marker| Violation(format!("the release server holds the seam text `{marker}`"))),
    );
    // A program that fails is one more violation, and does not hide what the scans found.
    let started = executable(&production, "grax")
        .and_then(|repl| crate::shipped_programs::check(&server, &repl));
    violations.extend(started.err());
    Ok(violations)
}

/// Whether the release server is free of the listed texts and the release programs work; says
/// what is wrong.
pub fn run() -> bool {
    let violations = check().unwrap_or_else(|violation| vec![violation]);
    for violation in &violations {
        println!("production-binary: {}", violation.0);
    }
    if violations.is_empty() {
        println!("production-binary: ok");
    }
    violations.is_empty()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_scan_tells_held_from_lacked_and_refuses_what_is_not_the_server() {
        let path = std::env::temp_dir().join(format!("xtask-scan-{}", std::process::id()));
        assert!(scan(&path).is_err(), "a missing file");
        std::fs::write(&path, "another program").unwrap();
        assert!(scan(&path).is_err(), "not the server");
        std::fs::write(&path, SERVER).unwrap();
        let (found, lacked) = scan(&path).unwrap();
        assert_eq!((found.len(), lacked.len()), (0, markers().count()));
        for marker in markers() {
            std::fs::write(&path, format!("{SERVER}..{marker}..")).unwrap();
            assert!(scan(&path).unwrap().0.contains(&marker), "{marker}");
        }
        std::fs::remove_file(&path).unwrap();
    }

    #[test]
    fn the_binary_is_the_one_cargo_names_for_the_server() {
        let messages = concat!(
            r#"{"reason":"compiler-artifact","target":{"name":"grax-server"},"executable":null}"#,
            "\n",
            r#"{"reason":"compiler-artifact","target":{"name":"grax-server"},"executable":"/t/s"}"#,
            "\n",
        );
        assert_eq!(
            executable(messages, "grax-server"),
            Ok(PathBuf::from("/t/s"))
        );
        assert!(executable(messages, "grax").is_err());
        assert!(executable("not json", "grax-server").is_err());
    }
}
