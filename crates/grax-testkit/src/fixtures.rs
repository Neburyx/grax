//! Downstream Rust discovery of the generated `grax-wire` fixture corpus (Stage S3a-g, Story 6,
//! AC-g5).
//!
//! Mirrors [`crate::vectors::VECTORS_DIR`]'s own pinned-path convention -- but points at
//! `grax-wire`'s own generated corpus, a **sibling crate directory**, not the repo-root P0A vectors
//! that `vectors.rs` loads. The two stay entirely separate and unrelated.
//!
//! [`discover_fixture_artifacts`] returns `grax-wire`'s own [`grax_wire::fixtures::FixtureCase`] --
//! never a second, `grax-testkit`-owned logical fixture DTO. `manifest.json` is deserialized through
//! the fully generic `serde_json::Value` (never a typed struct of our own), whose four string fields
//! are read and immediately validated on the spot -- so no second descriptor type exists anywhere in
//! this crate, even privately. The loader physically enumerates the checked-in corpus directory
//! (rejecting any file `manifest.json` does not declare, and any declared path the directory does not
//! contain), validates `manifest.json` itself has no duplicate id and is sorted by id, and parses
//! each entry's `family`/`encoding` strings into the real typed enums -- so a caller that needs the
//! full logical/typed value never has to re-derive it from a second definition here.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

use grax_wire::fixtures::{FixtureCase, FixtureEncoding, FixtureFamily};

/// Pinned sibling path to `grax-wire`'s own generated corpus (Stage S3a-g, Stories 1-4).
pub const GRAX_WIRE_FIXTURE_DIR: &str =
    concat!(env!("CARGO_MANIFEST_DIR"), "/../grax-wire/fixtures/v2");

fn parse_family(name: &str) -> FixtureFamily {
    match name {
        "request" => FixtureFamily::Request,
        "value" => FixtureFamily::Value,
        "cell" => FixtureFamily::Cell,
        "control" => FixtureFamily::Control,
        "response" => FixtureFamily::Response,
        "ndjson" => FixtureFamily::Ndjson,
        "error" => FixtureFamily::Error,
        "health" => FixtureFamily::Health,
        "admin" => FixtureFamily::Admin,
        other => panic!("unrecognized fixture family in manifest.json: {other}"),
    }
}

fn parse_encoding(name: &str) -> FixtureEncoding {
    match name {
        "json" => FixtureEncoding::Json,
        "protobuf" => FixtureEncoding::Protobuf,
        other => panic!("unrecognized fixture encoding in manifest.json: {other}"),
    }
}

/// Every regular file under `root`, as a path relative to `root` (forward-slash separated), in
/// sorted order, excluding `manifest.json` itself (metadata, not a fixture artifact).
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

/// Read one required string field out of a generic manifest entry `Value`, panicking with the raw
/// entry on a missing/non-string field -- the only "shape" this loader assumes, checked on the spot
/// rather than through a typed intermediate struct.
fn required_str<'a>(entry: &'a serde_json::Value, field: &str) -> &'a str {
    entry[field]
        .as_str()
        .unwrap_or_else(|| panic!("manifest entry missing string field {field:?}: {entry}"))
}

/// Discover every manifest entry in `grax-wire`'s checked-in corpus, returning `grax-wire`'s own
/// [`FixtureCase`] values (never a second fixture DTO). Reads `manifest.json` as a generic
/// `serde_json::Value` array (never a typed struct of our own), validates it has no duplicate id and
/// is strictly sorted by id, physically walks the corpus directory and asserts its file set is
/// EXACTLY the manifest's declared paths (rejecting any unmanifested extra file and any
/// declared-but-missing one), then reads each file's bytes from disk. This loader owns identity
/// (id/path/family/encoding) consistency; it deliberately does NOT re-verify byte content against the
/// canonical producer -- Story 2's own gate-run byte-for-byte drift check already owns that.
pub fn discover_fixture_artifacts() -> Vec<FixtureCase> {
    let root = PathBuf::from(GRAX_WIRE_FIXTURE_DIR);
    let manifest_path = root.join("manifest.json");
    let text = std::fs::read_to_string(&manifest_path)
        .unwrap_or_else(|e| panic!("read {}: {e}", manifest_path.display()));
    let manifest: serde_json::Value = serde_json::from_str(&text)
        .unwrap_or_else(|e| panic!("parse {}: {e}", manifest_path.display()));
    let entries = manifest
        .as_array()
        .unwrap_or_else(|| panic!("manifest.json must be a JSON array, got {manifest}"));

    let mut seen_ids = BTreeSet::new();
    for entry in entries {
        let id = required_str(entry, "id");
        assert!(
            seen_ids.insert(id.to_string()),
            "duplicate manifest id: {id}"
        );
    }
    let ids_in_order: Vec<&str> = entries.iter().map(|e| required_str(e, "id")).collect();
    assert!(
        ids_in_order.windows(2).all(|pair| pair[0] < pair[1]),
        "manifest.json entries must be strictly sorted by id"
    );

    let physical = walk_relative_files_sorted(&root);
    let mut declared_paths: Vec<String> = entries
        .iter()
        .map(|e| required_str(e, "path").to_string())
        .collect();
    declared_paths.sort();
    assert_eq!(
        physical, declared_paths,
        "the physical corpus directory must contain EXACTLY the manifest's declared paths -- no \
         unmanifested extra file, none missing"
    );

    entries
        .iter()
        .map(|entry| {
            let id = required_str(entry, "id").to_string();
            let family = parse_family(required_str(entry, "family"));
            let encoding = parse_encoding(required_str(entry, "encoding"));
            let path = required_str(entry, "path").to_string();
            let bytes =
                std::fs::read(root.join(&path)).unwrap_or_else(|e| panic!("read {path}: {e}"));
            FixtureCase {
                family,
                encoding,
                id,
                path,
                bytes,
            }
        })
        .collect()
}
