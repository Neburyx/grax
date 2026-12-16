//! The registry of reference rows and the files under `testkit/reference/` name the same set.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

use grax_testkit::reference::{REFERENCE_DIR, ROWS};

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
    let tests: BTreeSet<_> = ROWS.iter().map(|r| (r.target, r.test)).collect();
    assert_eq!(rows.len(), ROWS.len(), "a row is registered twice");
    assert_eq!(tests.len(), ROWS.len(), "a test checks two rows");
}
