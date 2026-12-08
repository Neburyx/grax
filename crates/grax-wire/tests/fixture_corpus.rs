//! Criterion 2 (story W6a-7): the checked-in corpus under `fixtures/v2/` equals the producer byte
//! for byte, `manifest.json` included, with no extra or missing file; its extensions; the
//! test-only regeneration path; and the A1 addition, a checked-in `.pb` that is not UTF-8 (F4).
//!
//! Regenerate after any producer change with
//! `cargo nextest run -p grax-wire --config-file plan/restore/nextest-restore.toml --run-ignored only regenerate_checked_corpus`.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

use grax_wire::fixtures::{all_cases, FixtureCase, FixtureEncoding, FixtureFamily};
use serde_json::json;

const REGENERATE: &str = "regenerate with `cargo nextest run -p grax-wire --config-file \
     plan/restore/nextest-restore.toml --run-ignored only regenerate_checked_corpus`";

/// The directory `grax-testkit/src/fixtures.rs:24-25` pins as `GRAX_WIRE_FIXTURE_DIR`.
fn corpus_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("fixtures/v2")
}

/// Copied from `grax-testkit/src/fixtures.rs:27-40`, reversed (division §3.1 copy rule).
fn family_str(family: FixtureFamily) -> &'static str {
    match family {
        FixtureFamily::Request => "request",
        FixtureFamily::Value => "value",
        FixtureFamily::Cell => "cell",
        FixtureFamily::Control => "control",
        FixtureFamily::Response => "response",
        FixtureFamily::Ndjson => "ndjson",
        FixtureFamily::Error => "error",
        FixtureFamily::Health => "health",
        FixtureFamily::Admin => "admin",
    }
}

/// Copied from `grax-testkit/src/fixtures.rs:42-47`, reversed.
fn encoding_str(encoding: FixtureEncoding) -> &'static str {
    match encoding {
        FixtureEncoding::Json => "json",
        FixtureEncoding::Protobuf => "protobuf",
    }
}

/// The manifest (division §3.7, OQ-2): one generic object per case in `all_cases()` order, keys
/// alphabetical (`preserve_order` is off), pretty-printed, with one trailing newline.
fn render_manifest(cases: &[FixtureCase]) -> Vec<u8> {
    let entries: Vec<serde_json::Value> = cases
        .iter()
        .map(|case| {
            json!({
                "id": case.id,
                "family": family_str(case.family),
                "encoding": encoding_str(case.encoding),
                "path": case.path,
            })
        })
        .collect();
    let mut text = serde_json::to_string_pretty(&entries).expect("a manifest renders");
    text.push('\n');
    text.into_bytes()
}

/// Copied verbatim from `grax-testkit/src/fixtures.rs:52-78`: it excludes only `manifest.json`,
/// exactly as the loader does, so the two walks can never disagree (division Risk 6).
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

#[test]
fn real_checked_corpus_matches_its_canonical_producer() {
    let root = corpus_dir();
    let cases = all_cases();

    let physical: BTreeSet<String> = walk_relative_files_sorted(&root).into_iter().collect();
    let produced: BTreeSet<String> = cases.iter().map(|case| case.path.clone()).collect();
    assert_eq!(produced.len(), cases.len(), "producer paths are unique");
    let extra = physical.difference(&produced).next();
    let missing = produced.difference(&physical).next();
    assert!(
        extra.is_none() && missing.is_none(),
        "the corpus file set differs from the producer: first extra {extra:?}, first missing \
         {missing:?}; {REGENERATE}"
    );

    for case in &cases {
        let on_disk = std::fs::read(root.join(&case.path))
            .unwrap_or_else(|e| panic!("read {}: {e}", case.path));
        assert!(
            on_disk == case.bytes,
            "{} differs from the producer ({} bytes on disk, {} produced); {REGENERATE}",
            case.path,
            on_disk.len(),
            case.bytes.len()
        );
    }

    let manifest = std::fs::read(root.join("manifest.json")).expect("read manifest.json");
    assert!(
        manifest == render_manifest(&cases),
        "manifest.json differs from the rendered manifest; {REGENERATE}"
    );
}

/// The only writer of the corpus (division §3.7, OQ-3). It never runs in the gate.
#[test]
#[ignore = "rewrites fixtures/v2 from the producer; run by hand"]
fn regenerate_checked_corpus() {
    let root = corpus_dir();
    if root.exists() {
        std::fs::remove_dir_all(&root).expect("remove the old corpus");
    }
    let cases = all_cases();
    for case in &cases {
        let path = root.join(&case.path);
        std::fs::create_dir_all(path.parent().expect("a case path has a family directory"))
            .expect("create a family directory");
        std::fs::write(&path, &case.bytes).expect("write a case file");
    }
    std::fs::write(root.join("manifest.json"), render_manifest(&cases)).expect("write manifest");
}

#[test]
fn corpus_extensions_are_json_ndjson_or_pb_and_protobuf_is_pb() {
    let physical = walk_relative_files_sorted(&corpus_dir());
    assert!(!physical.is_empty(), "the corpus is checked in");
    for path in &physical {
        assert!(
            path.ends_with(".json") || path.ends_with(".ndjson") || path.ends_with(".pb"),
            "{path} is not .json, .ndjson or .pb"
        );
    }
    for case in all_cases() {
        assert_eq!(
            case.encoding == FixtureEncoding::Protobuf,
            case.path.ends_with(".pb"),
            "{}: a file is .pb exactly when its encoding is protobuf",
            case.id
        );
    }
}

/// The closed inventory's `slice8h6_terminal_audit` needs a tracked non-UTF-8 `.pb` (F4). Short
/// `ErrorDetail` files are ASCII; `health/capability_populated.pb`, whose `config_fingerprint`
/// varint starts `EF FD`, is the expected witness.
#[test]
fn a_checked_in_pb_file_is_not_utf8() {
    let root = corpus_dir();
    let pb: Vec<String> = walk_relative_files_sorted(&root)
        .into_iter()
        .filter(|path| path.ends_with(".pb"))
        .collect();
    let witnesses = pb
        .iter()
        .filter(|path| {
            let bytes = std::fs::read(root.join(path)).expect("read a .pb file");
            std::str::from_utf8(&bytes).is_err()
        })
        .count();
    assert!(
        witnesses > 0,
        "none of the {} checked-in .pb files is non-UTF-8",
        pb.len()
    );
}
