//! The ignored-test and conditional-skip preflight of the runtime legs.
//!
//! The set of tests the gate does not run is kept closed by two checks:
//!
//! * Before each runtime leg, the ignored tests that nextest lists for the leg's own selection must be
//!   exactly a recorded set, compared by binary and test name. A surplus, a gap or a swap fails the leg.
//! * Across the workspace sources, a line carrying the skip marker is an error, apart from one exact line
//!   in one `grax-server` test file that checks no such marker is ever emitted. The single conditional pass
//!   that is allowed (a Windows-only measurement test) is also pinned by file and name.
//!
//! The source scan shows that marked early exits are absent and that the allowed conditional pass still
//! exists as declared. It cannot see a conditional pass that carries no marker.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

use super::runtime::RuntimeLeg;

/// The skip marker, assembled so this file never contains it contiguously and so cannot match its own
/// scan.
pub fn marker() -> String {
    ["SKIP", ":"].concat()
}

/// The ignored tests each leg is expected to list, as `binary_id test_name`.
pub fn expected_ignored(leg: RuntimeLeg) -> &'static [&'static str] {
    match leg {
        // The checked-corpus writer: run by hand to regenerate the committed fixtures.
        RuntimeLeg::Workspace => &["grax-wire::fixture_corpus regenerate_checked_corpus"],
        // The Neo4j differential: needs an external server.
        RuntimeLeg::Bench => &[BENCH_NEO4J_DIFFERENTIAL],
        RuntimeLeg::Query | RuntimeLeg::ControlTest => &[],
    }
}

/// The bench leg's one ignored test: the differential against a live Neo4j server.
pub const BENCH_NEO4J_DIFFERENTIAL: &str =
    "graxbench::phase6b_diff phase6b_diff::unbound_create_vs_neo4j";

/// `nextest list` arguments for the ignored tests of a leg: the leg's own listing selection with only
/// the ignored tests shown.
pub fn ignored_list_args(leg: RuntimeLeg, selection: &super::targets::Selection) -> Vec<String> {
    let mut args = super::runtime::list_args(leg, selection, true);
    // The run pins the `default` profile; the listing pins it too so an inherited NEXTEST_PROFILE cannot
    // change which tests count as ignored.
    args.extend(["--profile", super::runtime::NEXTEST[4]].map(String::from));
    args.extend(["--run-ignored", "ignored-only"].map(String::from));
    args
}

/// The `binary_id test_name` identities of a oneline listing. A line with fewer than two words is
/// not an identity and is ignored, as in `runtime::feature_only_tests`.
pub fn identities(listing: &str) -> BTreeSet<String> {
    listing
        .lines()
        .filter_map(|line| {
            let mut words = line.split_whitespace();
            Some(format!("{} {}", words.next()?, words.next()?))
        })
        .collect()
}

/// The listing equals the expected set exactly.
pub fn check_ignored(leg: &str, expected: &[&str], listing: &str) -> Result<(), String> {
    let found = identities(listing);
    let expected: BTreeSet<String> = expected.iter().map(|id| (*id).to_owned()).collect();
    let extra: Vec<&String> = found.difference(&expected).collect();
    let missing: Vec<&String> = expected.difference(&found).collect();
    if extra.is_empty() && missing.is_empty() {
        return Ok(());
    }
    Err(format!(
        "{leg} leg: the ignored tests differ from the recorded set; unexpected {extra:?}, missing {missing:?}"
    ))
}

/// Every `.rs` file under the scanned roots (`crates/*`, `bench/graxbench`, `xtask`), as paths relative to
/// `root`, sorted. The roots hold sources only: Cargo's build output lives under the workspace `target`.
pub fn scanned_files(root: &Path) -> Result<Vec<PathBuf>, String> {
    fn walk(dir: &Path, out: &mut Vec<PathBuf>) -> Result<(), String> {
        let entries = std::fs::read_dir(dir)
            .map_err(|error| format!("cannot read {}: {error}", dir.display()))?;
        for entry in entries {
            let path = entry.map_err(|error| error.to_string())?.path();
            if path.is_dir() {
                walk(&path, out)?;
            } else if path.extension().is_some_and(|ext| ext == "rs") {
                out.push(path);
            }
        }
        Ok(())
    }
    let mut files = Vec::new();
    let crates = root.join("crates");
    let members = std::fs::read_dir(&crates)
        .map_err(|error| format!("cannot read {}: {error}", crates.display()))?;
    for member in members {
        let path = member.map_err(|error| error.to_string())?.path();
        if path.is_dir() {
            walk(&path, &mut files)?;
        }
    }
    for fixed in ["bench/graxbench", "xtask"] {
        walk(&root.join(fixed), &mut files)?;
    }
    let mut relative: Vec<PathBuf> = files
        .into_iter()
        .map(|path| path.strip_prefix(root).unwrap_or(&path).to_path_buf())
        .collect();
    relative.sort();
    Ok(relative)
}

/// The one allowed marker occurrence: the `grax-server` assertion that no skip directive is emitted.
pub const ALLOWED_FILE: &str = "crates/grax-server/tests/phase6_gate.rs";

pub fn allowed_line() -> String {
    format!("!message.contains(\"{}\"),", marker())
}

/// Every `(file, trimmed line)` that holds the marker, from `(file, source)` pairs.
pub fn marker_lines(sources: &[(PathBuf, String)]) -> Vec<(PathBuf, String)> {
    let marker = marker();
    let mut found = Vec::new();
    for (file, source) in sources {
        for line in source.lines() {
            if line.contains(&marker) {
                found.push((file.clone(), line.trim().to_owned()));
            }
        }
    }
    found
}

/// The marker appears exactly once, at the allowed file and line content, and nowhere else.
pub fn check_markers(found: &[(PathBuf, String)]) -> Result<(), String> {
    let allowed = (PathBuf::from(ALLOWED_FILE), allowed_line());
    let others: Vec<&(PathBuf, String)> = found.iter().filter(|hit| **hit != allowed).collect();
    if !others.is_empty() {
        return Err(format!(
            "a skip marker line other than the one allowed assertion exists: {others:?}"
        ));
    }
    let count = found.iter().filter(|hit| **hit == allowed).count();
    if count != 1 {
        return Err(format!(
            "the allowed assertion in {ALLOWED_FILE} must appear exactly once, found {count}"
        ));
    }
    Ok(())
}

/// The Windows-only measurement test that is the one recorded conditional pass.
pub const CONDITIONAL_PASS_FILE: &str = "crates/grax-storage/tests/phase_r_slice7c_measurements.rs";
pub const CONDITIONAL_PASS_TEST: &str =
    "windows_directory_measurement_does_not_follow_an_external_reparse_point";

/// The named test is still declared at the top level of the named file, with exactly the attributes
/// `#[cfg(windows)]` and `#[test]` and no others. The file is parsed, so a commented-out declaration or
/// an extra `cfg` that switches the test off does not satisfy it.
pub fn check_conditional_pass(source: &str) -> Result<(), String> {
    let file = syn::parse_file(source)
        .map_err(|error| format!("{CONDITIONAL_PASS_FILE} does not parse: {error}"))?;
    // A crate-level `cfg` or `cfg_attr` could switch the whole file off on the one host that runs the test.
    for attribute in &file.attrs {
        let name = attribute.path();
        if name.is_ident("cfg") || name.is_ident("cfg_attr") {
            return Err(format!(
                "{CONDITIONAL_PASS_FILE}: a crate-level cfg or cfg_attr could remove the pinned test"
            ));
        }
    }
    let function = file.items.iter().find_map(|item| match item {
        syn::Item::Fn(function) if function.sig.ident == CONDITIONAL_PASS_TEST => Some(function),
        _ => None,
    });
    let Some(function) = function else {
        return Err(format!(
            "{CONDITIONAL_PASS_FILE}: the recorded conditional-pass test {CONDITIONAL_PASS_TEST} is not declared at the top level"
        ));
    };
    let attributes: Vec<String> = function
        .attrs
        .iter()
        .map(|attribute| match &attribute.meta {
            syn::Meta::Path(path) if path.is_ident("test") => "test".to_owned(),
            syn::Meta::List(list) if list.path.is_ident("cfg") => {
                format!("cfg({})", list.tokens)
            }
            _ => "other".to_owned(),
        })
        .collect();
    if attributes != ["cfg(windows)", "test"] {
        return Err(format!(
            "{CONDITIONAL_PASS_FILE}: {CONDITIONAL_PASS_TEST} must carry exactly cfg(windows) and test, found {attributes:?}"
        ));
    }
    Ok(())
}

/// The workspace-wide scan: markers and the pinned conditional pass.
pub fn scan(root: &Path) -> Result<(), String> {
    let mut sources = Vec::new();
    for relative in scanned_files(root)? {
        let text = std::fs::read_to_string(root.join(&relative))
            .map_err(|error| format!("cannot read {}: {error}", relative.display()))?;
        sources.push((relative, text));
    }
    check_markers(&marker_lines(&sources))?;
    let pinned = sources
        .iter()
        .find(|(file, _)| file == Path::new(CONDITIONAL_PASS_FILE))
        .ok_or_else(|| format!("{CONDITIONAL_PASS_FILE} is missing"))?;
    check_conditional_pass(&pinned.1)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn line(file: &str, text: &str) -> (PathBuf, String) {
        (PathBuf::from(file), text.to_owned())
    }

    #[test]
    fn the_listing_must_equal_the_expected_set_by_identity() {
        let expected = ["a::t one", "b::t two"];
        let listing = "a::t one\nb::t two (extra words)\n";
        assert!(check_ignored("workspace", &expected, listing).is_ok());
        // An extra identity.
        let extra = format!("{listing}c::t three\n");
        let error = check_ignored("workspace", &expected, &extra).unwrap_err();
        assert!(error.contains("c::t three"), "{error}");
        // A missing identity.
        let error = check_ignored("workspace", &expected, "a::t one\n").unwrap_err();
        assert!(error.contains("b::t two"), "{error}");
        // A substituted identity: same count, different test.
        let error = check_ignored("workspace", &expected, "a::t one\nb::t other\n").unwrap_err();
        assert!(
            error.contains("b::t other") && error.contains("b::t two"),
            "{error}"
        );
        // Same test name in another binary is a different identity.
        assert!(check_ignored("workspace", &expected, "a::t one\nz::t two\n").is_err());
    }

    #[test]
    fn a_leg_with_no_expected_ignores_rejects_any_listing() {
        assert!(check_ignored("query", &[], "").is_ok());
        assert!(check_ignored("query", &[], "q::t x\n").is_err());
    }

    #[test]
    fn the_expected_sets_are_the_recorded_ones() {
        assert_eq!(
            expected_ignored(RuntimeLeg::Workspace),
            ["grax-wire::fixture_corpus regenerate_checked_corpus"]
        );
        assert_eq!(
            expected_ignored(RuntimeLeg::Bench),
            [BENCH_NEO4J_DIFFERENTIAL]
        );
        assert!(expected_ignored(RuntimeLeg::Query).is_empty());
        assert!(expected_ignored(RuntimeLeg::ControlTest).is_empty());
    }

    #[test]
    fn the_ignored_listing_uses_the_legs_own_selection() {
        let selection = super::super::targets::Selection {
            query_tests: vec!["q".to_owned()],
            bench_tests: vec!["b".to_owned()],
            bench_examples: vec![],
        };
        for leg in [
            RuntimeLeg::Workspace,
            RuntimeLeg::Bench,
            RuntimeLeg::Query,
            RuntimeLeg::ControlTest,
        ] {
            let args = ignored_list_args(leg, &selection);
            let plain = super::super::runtime::list_args(leg, &selection, true);
            assert_eq!(args[..plain.len()], plain[..], "{leg:?}");
            assert_eq!(
                args[plain.len()..],
                ["--profile", "default", "--run-ignored", "ignored-only"],
                "{leg:?}"
            );
            // The run's own profile argument is the one the listing uses.
            let run = super::super::runtime::nextest_args(leg, &selection);
            let at = run.iter().position(|arg| arg == "--profile").unwrap();
            assert_eq!(run[at + 1], "default", "{leg:?}");
        }
    }

    #[test]
    fn only_the_one_allowed_assertion_may_hold_the_marker() {
        let allowed = line(ALLOWED_FILE, &allowed_line());
        assert!(check_markers(std::slice::from_ref(&allowed)).is_ok());
        // Any other marker line fails, including in the allowed file with other content.
        let skip = format!("eprintln!(\"{} reason\");", marker());
        let elsewhere = line("crates/grax-server/src/grpc.rs", &skip);
        assert!(check_markers(&[allowed.clone(), elsewhere]).is_err());
        let same_file = line(ALLOWED_FILE, &skip);
        assert!(check_markers(&[allowed.clone(), same_file]).is_err());
        // A file whose name merely contains a backslash is not the allowed file (where a backslash is
        // an ordinary file-name character).
        #[cfg(unix)]
        {
            let aliased = line("crates/grax-server/tests\\phase6_gate.rs", &allowed_line());
            assert!(check_markers(&[aliased]).is_err());
        }
        // The allowed content in another file is not allowed.
        let moved = line("crates/grax-server/src/grpc.rs", &allowed_line());
        assert!(check_markers(&[allowed.clone(), moved]).is_err());
        // The allowed assertion must still exist, exactly once.
        assert!(check_markers(&[]).is_err());
        assert!(check_markers(&[allowed.clone(), allowed]).is_err());
    }

    #[test]
    fn marker_lines_reports_file_and_trimmed_content() {
        let text = format!("fn a() {{}}\n    let x = \"{} y\";\n", marker());
        let found = marker_lines(&[(PathBuf::from("f.rs"), text)]);
        assert_eq!(
            found,
            [line("f.rs", &format!("let x = \"{} y\";", marker()))]
        );
    }

    #[test]
    fn the_conditional_pass_is_pinned_by_file_and_test_identity() {
        let good = format!("#[cfg(windows)]\n#[test]\nfn {CONDITIONAL_PASS_TEST}() {{\n}}\n");
        assert!(check_conditional_pass(&good).is_ok());
        // Renamed or removed.
        assert!(check_conditional_pass("fn other() {}\n").is_err());
        // No longer Windows-only (it would then be a conditional pass on every host).
        let ungated = format!("#[test]\nfn {CONDITIONAL_PASS_TEST}() {{\n}}\n");
        assert!(check_conditional_pass(&ungated).is_err());
        let wrong_gate = format!("#[cfg(unix)]\n#[test]\nfn {CONDITIONAL_PASS_TEST}() {{\n}}\n");
        assert!(check_conditional_pass(&wrong_gate).is_err());
        // A commented-out declaration does not count.
        let commented = format!(
            "/*\n#[cfg(windows)]\n#[test]\nfn {CONDITIONAL_PASS_TEST}() {{\n}}\n*/\nfn other() {{}}\n"
        );
        assert!(check_conditional_pass(&commented).is_err());
        // An extra attribute that switches the test off does not count.
        let switched_off = format!(
            "#[cfg(any())]\n#[cfg(windows)]\n#[test]\nfn {CONDITIONAL_PASS_TEST}() {{\n}}\n"
        );
        assert!(check_conditional_pass(&switched_off).is_err());
        // Nested in a module is not the top-level declaration.
        let nested = format!(
            "mod inner {{\n#[cfg(windows)]\n#[test]\nfn {CONDITIONAL_PASS_TEST}() {{\n}}\n}}\n"
        );
        assert!(check_conditional_pass(&nested).is_err());
        // A crate-level attribute that could switch the file off fails.
        let crate_level = format!(
            "#![cfg_attr(windows, cfg(any()))]\n#[cfg(windows)]\n#[test]\nfn {CONDITIONAL_PASS_TEST}() {{\n}}\n"
        );
        assert!(check_conditional_pass(&crate_level).is_err());
        let crate_cfg = format!(
            "#![cfg(unix)]\n#[cfg(windows)]\n#[test]\nfn {CONDITIONAL_PASS_TEST}() {{\n}}\n"
        );
        assert!(check_conditional_pass(&crate_cfg).is_err());
        // Source that does not parse fails rather than passes.
        assert!(check_conditional_pass("fn {").is_err());
    }

    #[test]
    fn the_real_tree_passes_the_scan() {
        let root = crate::feature_policy::workspace_root();
        scan(&root).expect("the workspace has no unexpected skip marker and keeps its pinned pass");
    }

    #[test]
    fn the_scan_covers_the_listed_roots() {
        let root = crate::feature_policy::workspace_root();
        let files: Vec<PathBuf> = scanned_files(&root).unwrap();
        for expected in [
            ALLOWED_FILE,
            "bench/graxbench/tests/phase6b_r16_isolation.rs",
            "xtask/src/gate/ignores.rs",
            CONDITIONAL_PASS_FILE,
        ] {
            assert!(
                files.iter().any(|file| file == Path::new(expected)),
                "{expected}"
            );
        }
    }
}
