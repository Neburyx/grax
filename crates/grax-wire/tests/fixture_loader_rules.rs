//! Criterion 3 (story W6a-8): the testkit loader's rules (`grax-testkit/src/fixtures.rs:23-151`,
//! `tests/phase5_fixture_discovery.rs:76-85`) re-asserted in-crate: the pinned directory, the
//! manifest shape, unique and strictly sorted ids, every declared path present and nothing
//! undeclared, the family and encoding strings, and the extensions. Each rule runs over the real
//! corpus and is self-tested on a planted temp-dir corpus.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU32, Ordering};

use grax_wire::fixtures::{all_cases, FixtureEncoding, FixtureFamily};
use serde_json::{json, Value};

/// One manifest entry as the loader reads it: `(id, family, encoding, path)`.
type Entry = (String, FixtureFamily, FixtureEncoding, String);

fn corpus_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("fixtures/v2")
}

/// Copied from `grax-testkit/src/fixtures.rs:27-40` (division §3.1 copy rule), returning the
/// testkit's panic message as an error.
fn parse_family(name: &str) -> Result<FixtureFamily, String> {
    Ok(match name {
        "request" => FixtureFamily::Request,
        "value" => FixtureFamily::Value,
        "cell" => FixtureFamily::Cell,
        "control" => FixtureFamily::Control,
        "response" => FixtureFamily::Response,
        "ndjson" => FixtureFamily::Ndjson,
        "error" => FixtureFamily::Error,
        "health" => FixtureFamily::Health,
        "admin" => FixtureFamily::Admin,
        other => {
            return Err(format!(
                "unrecognized fixture family in manifest.json: {other}"
            ))
        }
    })
}

/// Copied from `grax-testkit/src/fixtures.rs:42-47`.
fn parse_encoding(name: &str) -> Result<FixtureEncoding, String> {
    match name {
        "json" => Ok(FixtureEncoding::Json),
        "protobuf" => Ok(FixtureEncoding::Protobuf),
        other => Err(format!(
            "unrecognized fixture encoding in manifest.json: {other}"
        )),
    }
}

/// Copied verbatim from `grax-testkit/src/fixtures.rs:52-78`: it excludes only `manifest.json`.
fn walk_relative_files_sorted(root: &Path) -> Vec<String> {
    fn walk(dir: &Path, root: &Path, out: &mut Vec<String>) {
        for entry in
            std::fs::read_dir(dir).unwrap_or_else(|e| panic!("read_dir {}: {e}", dir.display()))
        {
            let entry = entry.unwrap_or_else(|e| panic!("dir entry under {}: {e}", dir.display()));
            let path = entry.path();
            if path.is_dir() {
                walk(&path, root, out);
            } else {
                let rel = path
                    .strip_prefix(root)
                    .expect("walked path is under root")
                    .to_str()
                    .expect("fixture paths are valid UTF-8")
                    .replace('\\', "/");
                if rel != "manifest.json" {
                    out.push(rel);
                }
            }
        }
    }
    let mut out = Vec::new();
    walk(root, root, &mut out);
    out.sort();
    out
}

/// Copied from `grax-testkit/src/fixtures.rs:83-87`.
fn required_str<'a>(entry: &'a Value, field: &str) -> Result<&'a str, String> {
    entry[field]
        .as_str()
        .ok_or_else(|| format!("manifest entry missing string field {field:?}: {entry}"))
}

/// `discover_fixture_artifacts` (`grax-testkit/src/fixtures.rs:97-151`) rule for rule and in the
/// same order, returning the first violation instead of panicking, then the discovery test's
/// extension rule. Bytes are not read: byte equality is `fixture_corpus.rs`'s.
fn load(root: &Path) -> Result<Vec<Entry>, String> {
    // :99-106
    let text = std::fs::read_to_string(root.join("manifest.json"))
        .map_err(|e| format!("read manifest.json: {e}"))?;
    let manifest: Value =
        serde_json::from_str(&text).map_err(|e| format!("parse manifest.json: {e}"))?;
    let entries = manifest
        .as_array()
        .ok_or_else(|| format!("manifest.json must be a JSON array, got {manifest}"))?;

    // :108-115
    let mut seen_ids = BTreeSet::new();
    for entry in entries {
        let id = required_str(entry, "id")?;
        if !seen_ids.insert(id) {
            return Err(format!("duplicate manifest id: {id}"));
        }
    }
    // :116-120
    let ids = entries
        .iter()
        .map(|entry| required_str(entry, "id"))
        .collect::<Result<Vec<_>, _>>()?;
    if !ids.windows(2).all(|pair| pair[0] < pair[1]) {
        return Err("manifest.json entries must be strictly sorted by id".to_owned());
    }

    // :122-132
    let mut declared = entries
        .iter()
        .map(|entry| required_str(entry, "path").map(str::to_owned))
        .collect::<Result<Vec<_>, _>>()?;
    declared.sort();
    let physical = walk_relative_files_sorted(root);
    if physical != declared {
        return Err(format!(
            "the corpus directory must hold exactly the declared paths: on disk {physical:?}, \
             declared {declared:?}"
        ));
    }

    // :134-150: every entry is parsed before any extension is checked.
    let loaded = entries
        .iter()
        .map(|entry| {
            Ok((
                required_str(entry, "id")?.to_owned(),
                parse_family(required_str(entry, "family")?)?,
                parse_encoding(required_str(entry, "encoding")?)?,
                required_str(entry, "path")?.to_owned(),
            ))
        })
        .collect::<Result<Vec<Entry>, String>>()?;

    // `phase5_fixture_discovery.rs:76-85`
    for (_, _, _, path) in &loaded {
        if !(path.ends_with(".json") || path.ends_with(".ndjson") || path.ends_with(".pb")) {
            return Err(format!(
                "{path} must be a JSON, NDJSON or protobuf artifact"
            ));
        }
    }
    Ok(loaded)
}

/// A fresh directory under the system temp dir, removed on drop (including during a panic).
/// Adapted from `tests/source_inventory.rs:139-172` (DV-2: no clock in the name; a stale
/// directory is removed first).
struct TempTree(PathBuf);

impl TempTree {
    fn new(tag: &str) -> Self {
        static COUNTER: AtomicU32 = AtomicU32::new(0);
        let dir = std::env::temp_dir().join(format!(
            "grax-wire-loader-{tag}-{}-{}",
            std::process::id(),
            COUNTER.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir(&dir)
            .unwrap_or_else(|e| panic!("failed to create `{}`: {e}", dir.display()));
        Self(dir)
    }

    fn write(&self, rel: &str, bytes: &[u8]) {
        let path = self.0.join(rel);
        std::fs::create_dir_all(path.parent().expect("a planted file has a parent"))
            .expect("create a planted directory");
        std::fs::write(&path, bytes).expect("write a planted file");
    }
}

impl Drop for TempTree {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Plants `manifest` and `files` (each with placeholder bytes) in a fresh tree and loads it.
fn load_planted(tag: &str, manifest: &Value, files: &[&str]) -> Result<Vec<Entry>, String> {
    let tree = TempTree::new(tag);
    tree.write("manifest.json", manifest.to_string().as_bytes());
    for file in files {
        tree.write(file, b"{}");
    }
    load(&tree.0)
}

fn entry(id: &str, family: &str, encoding: &str, path: &str) -> Value {
    json!({ "id": id, "family": family, "encoding": encoding, "path": path })
}

#[test]
fn corpus_directory_is_the_testkit_pinned_directory() {
    let crate_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
    let testkit_dir = crate_dir.join("../grax-testkit");
    let source = std::fs::read_to_string(testkit_dir.join("src/fixtures.rs"))
        .expect("read grax-testkit/src/fixtures.rs");
    let pinned = "/../grax-wire/fixtures/v2";
    assert!(
        source.contains(&format!(
            "concat!(env!(\"CARGO_MANIFEST_DIR\"), \"{pinned}\")"
        )),
        "GRAX_WIRE_FIXTURE_DIR no longer resolves to {pinned} under the testkit"
    );
    // The testkit's `concat!` appends to its own manifest directory as text.
    let resolved = PathBuf::from(format!("{}{pinned}", testkit_dir.display()));
    assert_eq!(
        resolved
            .canonicalize()
            .expect("the pinned directory exists"),
        corpus_dir().canonicalize().expect("the corpus exists"),
    );
}

#[test]
fn real_corpus_satisfies_the_loader_rules() {
    let loaded = load(&corpus_dir()).unwrap_or_else(|e| panic!("the real corpus: {e}"));
    let produced: Vec<Entry> = all_cases()
        .into_iter()
        .map(|case| (case.id, case.family, case.encoding, case.path))
        .collect();
    assert!(!loaded.is_empty(), "the corpus is checked in");
    assert_eq!(
        loaded, produced,
        "each manifest entry parses to the producer's family and encoding for its id"
    );
}

#[test]
fn loader_rules_reject_each_planted_violation() {
    let json_entry = entry("cell.a", "cell", "json", "cell/a.json");
    let pb_entry = entry("cell.a.protobuf", "cell", "protobuf", "cell/a.pb");
    let base = json!([json_entry, pb_entry]);
    let files = ["cell/a.json", "cell/a.pb"];
    assert_eq!(
        load_planted("base", &base, &files).map(|entries| entries.len()),
        Ok(2),
        "the unplanted corpus loads"
    );

    let rows: [(&str, Value, &[&str], &str); 9] = [
        (
            "not_an_array",
            json!({ "cases": [json_entry] }),
            &files,
            "must be a JSON array",
        ),
        (
            "missing_field",
            json!([{ "id": "cell.a", "family": "cell", "encoding": "json" }]),
            &files[..1],
            "missing string field \"path\"",
        ),
        (
            "duplicate_id",
            json!([json_entry, entry("cell.a", "cell", "protobuf", "cell/a.pb")]),
            &files,
            "duplicate manifest id: cell.a",
        ),
        (
            "out_of_order",
            json!([pb_entry, json_entry]),
            &files,
            "strictly sorted",
        ),
        (
            "undeclared_file",
            base.clone(),
            &["cell/a.json", "cell/a.pb", "cell/extra.json"],
            "exactly the declared paths",
        ),
        (
            "missing_file",
            base.clone(),
            &files[..1],
            "exactly the declared paths",
        ),
        (
            "unknown_family",
            json!([entry("cell.a", "cells", "json", "cell/a.json")]),
            &files[..1],
            "unrecognized fixture family in manifest.json: cells",
        ),
        (
            "unknown_encoding",
            json!([entry("cell.a", "cell", "proto", "cell/a.json")]),
            &files[..1],
            "unrecognized fixture encoding in manifest.json: proto",
        ),
        (
            "ts_file",
            json!([entry("cell.a", "cell", "json", "cell/a.ts")]),
            &["cell/a.ts"],
            "cell/a.ts must be a JSON, NDJSON or protobuf artifact",
        ),
    ];
    for (tag, manifest, planted, expected) in rows {
        match load_planted(tag, &manifest, planted) {
            Ok(_) => panic!("{tag}: the planted violation was accepted"),
            Err(error) => assert!(
                error.contains(expected),
                "{tag}: expected {expected:?}, got {error:?}"
            ),
        }
    }
}
