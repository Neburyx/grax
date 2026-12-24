//! Keeps the committed reference files a fixed record.
//!
//! Every file under `testkit/reference/` is pinned by a digest of its bytes. The files and rows
//! recorded while the reference engine was in the tree are listed in a manifest whose own digest
//! is fixed here. A recorded row outside that list must say that it was recorded from the reference
//! tag, whether or not its file is pinned, and a row without a test may hold only its reason.
//!
//! The digest detects edits; it does not resist a deliberate one that changes a file and its pin
//! together. Review is what catches that.

use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use serde_json::Value as Json;

use super::Row;

const TAG_COMMIT: &str = "60fb0bfcbc9764b9611e55b7be28ba238981e9bd";

/// The provenance fields a row recorded from the tag carries, with the value each must have.
/// `build` is the Cargo feature that selected the engine.
const TAG_MARKS: [(&str, &str); 6] = [
    ("tag", "redb-final"),
    ("tag_commit", TAG_COMMIT),
    ("grax_commit", TAG_COMMIT),
    ("engine", "redb"),
    ("redb", "4.2.0"),
    ("build", "backend-redb"),
];

const HISTORICAL_DIGEST: &str = "fnv1a64:b383aa2e26f4e36b";

/// The two manifests, as text.
#[derive(Clone, Debug)]
pub struct Pins {
    /// `file <digest> <path>` and `row <family> <row> <fixture>` lines.
    pub historical: String,
    /// `file <digest> <path>` lines.
    pub tag_recorded: String,
}

impl Pins {
    pub fn committed() -> Self {
        Self {
            historical: include_str!(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/../../testkit/reference-pins/historical.txt"
            ))
            .to_owned(),
            tag_recorded: include_str!(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/../../testkit/reference-pins/tag-recorded.txt"
            ))
            .to_owned(),
        }
    }
}

/// One way the reference files fail to be the fixed record. Paths are relative to the reference
/// directory, with `/` between parts.
#[derive(Debug, Eq, PartialEq)]
pub enum Violation {
    HistoricalManifestAltered,
    BadManifestLine(String),
    PinnedTwice(String),
    Unpinned(String),
    Absent(String),
    Altered(String),
    /// A row of the historical list that is no longer registered, as `family/row`.
    RowRemoved(String),
    /// The fixture of a row recorded from the tag is absent or is not JSON.
    Unreadable(String),
    /// A row without a test, as `family/row`, holds something besides its reason.
    NotOnlyReason(String),
    /// A provenance field of a row recorded from the tag is missing or wrong.
    Mark {
        row: String,
        field: &'static str,
        found: Option<String>,
    },
}

pub fn file_digest(bytes: &[u8]) -> String {
    super::fnv1a64(bytes.iter().copied())
}

/// Every violation in `dir`, the registry `rows` and `pins`. Empty means the record holds.
/// Panics if the directory or a file it lists cannot be read.
pub fn check(dir: &Path, rows: &[Row], pins: &Pins) -> Vec<Violation> {
    let mut violations = Vec::new();
    if file_digest(pins.historical.as_bytes()) != HISTORICAL_DIGEST {
        violations.push(Violation::HistoricalManifestAltered);
    }

    let mut pinned = BTreeMap::new();
    let mut historical_rows = BTreeSet::new();
    for (manifest, historical) in [(&pins.historical, true), (&pins.tag_recorded, false)] {
        for line in manifest.lines() {
            match line.split_whitespace().collect::<Vec<_>>()[..] {
                [] | ["#", ..] => {}
                ["file", digest, path] => match pinned.entry(path) {
                    Entry::Vacant(first) => {
                        first.insert((digest, historical));
                    }
                    Entry::Occupied(_) => {
                        violations.push(Violation::PinnedTwice(path.to_owned()));
                    }
                },
                ["row", family, row, fixture] if historical => {
                    historical_rows.insert((family, row, fixture));
                }
                _ => violations.push(Violation::BadManifestLine(line.to_owned())),
            }
        }
    }

    let mut present = BTreeSet::new();
    files(dir, "", &mut present);
    for path in &present {
        let bytes = std::fs::read(dir.join(path)).expect("read a reference file");
        match pinned.get(path.as_str()) {
            None => violations.push(Violation::Unpinned(path.clone())),
            Some((digest, _)) if file_digest(&bytes) != *digest => {
                violations.push(Violation::Altered(path.clone()));
            }
            Some(_) => {}
        }
    }
    for path in pinned.keys().filter(|path| !present.contains(**path)) {
        violations.push(Violation::Absent((*path).to_owned()));
    }

    let registered: BTreeSet<_> = rows.iter().map(|r| (r.family, r.row, r.fixture)).collect();
    for (family, row, _) in historical_rows.difference(&registered) {
        violations.push(Violation::RowRemoved(format!("{family}/{row}")));
    }
    for row in rows {
        // A listed row that reads a file the historical list does not hold is a new recording.
        let historical = historical_rows.contains(&(row.family, row.row, row.fixture))
            && row.files(Path::new("")).all(|file| {
                file.to_str()
                    .and_then(|file| pinned.get(file.replace('\\', "/").as_str()))
                    .is_some_and(|&(_, historical)| historical)
            });
        if row.test.is_none() {
            check_reason_only(dir, row, &mut violations);
        } else if !historical {
            check_marks(dir, row, &mut violations);
        }
    }
    violations
}

/// The row's fixture, or `None` after recording that it cannot be read.
fn fixture(dir: &Path, row: &Row, violations: &mut Vec<Violation>) -> Option<Json> {
    let json = std::fs::read(row.path(dir))
        .ok()
        .and_then(|bytes| serde_json::from_slice(&bytes).ok());
    if json.is_none() {
        violations.push(Violation::Unreadable(format!(
            "{}/{}.json",
            row.family, row.fixture
        )));
    }
    json
}

fn check_reason_only(dir: &Path, row: &Row, violations: &mut Vec<Violation>) {
    let Some(json) = fixture(dir, row, violations) else {
        return;
    };
    let reason_only = json.as_object().is_some_and(|fields| {
        fields.keys().map(String::as_str).collect::<BTreeSet<_>>()
            == BTreeSet::from(["no_reference", "row"])
    });
    if row.binary || !reason_only {
        violations.push(Violation::NotOnlyReason(format!(
            "{}/{}",
            row.family, row.row
        )));
    }
}

fn check_marks(dir: &Path, row: &Row, violations: &mut Vec<Violation>) {
    let Some(json) = fixture(dir, row, violations) else {
        return;
    };
    for (field, wanted) in TAG_MARKS {
        let found = json["provenance"][field].as_str();
        if found != Some(wanted) {
            violations.push(Violation::Mark {
                row: format!("{}/{}", row.family, row.row),
                field,
                found: found.map(str::to_owned),
            });
        }
    }
}

fn files(dir: &Path, prefix: &str, found: &mut BTreeSet<String>) {
    for entry in std::fs::read_dir(dir.join(prefix)).expect("read the reference directory") {
        let entry = entry.expect("directory entry");
        let name = entry.file_name().to_string_lossy().into_owned();
        let path = if prefix.is_empty() {
            name.clone()
        } else {
            format!("{prefix}/{name}")
        };
        if entry.file_type().expect("file type").is_dir() {
            files(dir, &path, found);
        } else if name != ".DS_Store" {
            found.insert(path);
        }
    }
}
