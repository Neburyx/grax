//! The registry of reference rows and the files under `testkit/reference/` name the same set, and
//! the files are the fixed record.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use grax_testkit::reference::provenance::{self, Pins};
use grax_testkit::reference::{self, REFERENCE_DIR, ROWS};

fn files(dir: &Path, found: &mut BTreeSet<PathBuf>) {
    for entry in std::fs::read_dir(dir).expect("read the reference directory") {
        let entry = entry.expect("directory entry");
        if entry.file_type().expect("file type").is_dir() {
            files(&entry.path(), found);
        } else if entry.file_name() != ".DS_Store" {
            found.insert(entry.path());
        }
    }
}

#[test]
fn registry_equals_the_fixture_files() {
    let root = Path::new(REFERENCE_DIR);
    let mut found = BTreeSet::new();
    files(root, &mut found);
    let registered: BTreeSet<PathBuf> = ROWS.iter().flat_map(|r| r.files(root)).collect();

    let missing: Vec<_> = registered.difference(&found).collect();
    let extra: Vec<_> = found.difference(&registered).collect();
    assert!(
        missing.is_empty() && extra.is_empty(),
        "missing {missing:?}, unregistered {extra:?}"
    );

    let rows: BTreeSet<_> = ROWS.iter().map(|r| (r.family, r.row)).collect();
    assert_eq!(rows.len(), ROWS.len(), "a row is registered twice");
    let checked: Vec<_> = ROWS
        .iter()
        .filter_map(|r| Some((r.target, r.test?)))
        .collect();
    let tests: BTreeSet<_> = checked.iter().collect();
    assert_eq!(tests.len(), checked.len(), "a test checks two rows");

    let mut shared = BTreeMap::new();
    for row in ROWS {
        let kind = (row.family, row.target, row.binary, row.test.is_some());
        let first = shared.entry(row.path(root)).or_insert(kind);
        assert_eq!(*first, kind, "{}: rows sharing a fixture differ", row.row);
    }

    assert_eq!(provenance::check(root, ROWS, &Pins::committed()), []);
}

#[test]
fn every_row_without_a_test_says_why() {
    for row in ROWS.iter().filter(|r| r.test.is_none()) {
        if let Err(refusal) = reference::no_reference_reason(Path::new(REFERENCE_DIR), row) {
            panic!("{}/{}: {refusal}", row.family, row.row);
        }
    }
}
