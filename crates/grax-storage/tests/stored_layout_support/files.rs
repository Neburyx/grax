//! The files in a store's directory and the family options the engine records there.
//!
//! Only what the stored format promises is pinned: the comparator, no merge operator, no prefix
//! extractor, no blob files, and the families and rows. Compression, filters and block size are
//! deliberately not pinned: they may change without a format change. File numbers and contents are
//! not pinned either.

use std::path::Path;

use grax_storage::Database;
use grax_testkit::TemporaryDatabaseTarget;

use super::expected::{DEFAULT_FAMILY, FAMILIES};

/// Each pinned family option and its value as the engine writes it.
const PINNED_OPTIONS: [(&str, &str); 4] = [
    ("comparator", "leveldb.BytewiseComparator"),
    ("merge_operator", "nullptr"),
    ("prefix_extractor", "nullptr"),
    ("enable_blob_files", "false"),
];

fn is_number(text: &str) -> bool {
    !text.is_empty() && text.bytes().all(|byte| byte.is_ascii_digit())
}

/// Whether the engine names a file of a store like this. A blob file is not one: values are kept
/// with their keys.
fn is_engine_name(name: &str) -> bool {
    let numbered = |prefix: &str, temporary: bool| {
        name.strip_prefix(prefix).is_some_and(|rest| {
            is_number(rest) || temporary && rest.strip_suffix(".dbtmp").is_some_and(is_number)
        })
    };
    matches!(name, "LOCK" | "CURRENT" | "IDENTITY" | "LOG" | "LOG.old")
        || numbered("LOG.old.", false)
        || numbered("MANIFEST-", false)
        || numbered("OPTIONS-", true)
        || numbered("COMPACTION_PROGRESS-", true)
        || name.split_once('.').is_some_and(|(stem, extension)| {
            is_number(stem) && matches!(extension, "sst" | "ldb" | "log" | "dbtmp")
        })
}

/// A line for every entry of a closed store's directory that is not a regular engine file.
pub fn file_drift(directory: &Path) -> Vec<String> {
    let mut lines = Vec::new();
    for entry in std::fs::read_dir(directory).unwrap() {
        let entry = entry.unwrap();
        let name = entry.file_name();
        let fault = if !entry.file_type().unwrap().is_file() {
            "is not a regular file"
        } else if !name.to_str().is_some_and(is_engine_name) {
            "is not an engine file"
        } else {
            continue;
        };
        lines.push(format!(
            "stored layout drift in the store directory: {name:?} {fault}"
        ));
    }
    lines.sort();
    lines
}

/// The newest completed options file of a closed store.
pub fn options_text(directory: &Path) -> String {
    let number = |name: &str| {
        let digits = name.strip_prefix("OPTIONS-")?;
        is_number(digits).then(|| digits.parse::<u64>().unwrap())
    };
    let newest = std::fs::read_dir(directory)
        .unwrap()
        .filter_map(|entry| entry.unwrap().file_name().into_string().ok())
        .filter_map(|name| Some((number(&name)?, name)))
        .max()
        .expect("an options file");
    std::fs::read_to_string(directory.join(newest.1)).unwrap()
}

/// A line for each family whose section or pinned option is absent, repeated or different, and for
/// each section of a family that is not listed.
pub fn options_drift(text: &str) -> Vec<String> {
    let drift = |what: String| format!("stored layout drift in the engine options: {what}");
    // Each family section with the lines up to the next section.
    let mut sections: Vec<(&str, Vec<&str>)> = Vec::new();
    let mut in_family = false;
    for line in text.lines().map(str::trim) {
        if line.starts_with('[') {
            let name = line
                .strip_prefix("[CFOptions \"")
                .and_then(|rest| rest.strip_suffix("\"]"));
            in_family = name.is_some();
            sections.extend(name.map(|name| (name, Vec::new())));
        } else if in_family {
            sections.last_mut().unwrap().1.push(line);
        }
    }

    let names: Vec<&str> = FAMILIES
        .iter()
        .map(|(name, ..)| *name)
        .chain([DEFAULT_FAMILY.0])
        .collect();
    let mut lines: Vec<String> = sections
        .iter()
        .filter(|(name, _)| !names.contains(name))
        .map(|(name, _)| drift(format!("family `{name}` is not expected")))
        .collect();
    for name in names {
        let found: Vec<_> = sections
            .iter()
            .filter(|(found, _)| *found == name)
            .collect();
        let [(_, entries)] = found[..] else {
            let count = found.len();
            lines.push(drift(format!("family `{name}` has {count} sections")));
            continue;
        };
        for (option, value) in PINNED_OPTIONS {
            let values: Vec<&str> = entries
                .iter()
                .filter_map(|entry| entry.split_once('='))
                .filter(|(key, _)| *key == option)
                .map(|(_, value)| value)
                .collect();
            if values != [value] {
                lines.push(drift(format!(
                    "family `{name}`: `{option}` is {values:?}, expected \"{value}\""
                )));
            }
        }
    }
    lines
}

/// The store is one that only `create` and `open` have touched: a native open writes its own
/// options file.
#[test]
fn a_created_and_reopened_store_keeps_the_pinned_options_and_files() {
    let target = TemporaryDatabaseTarget::reserve("stored-layout-options").unwrap();
    let pinned = || {
        let mut lines = file_drift(target.path());
        lines.extend(options_drift(&options_text(target.path())));
        assert!(lines.is_empty(), "{}", lines.join("\n"));
    };
    drop(Database::create(target.path()).unwrap());
    pinned();
    drop(Database::open(target.path()).unwrap());
    pinned();
}
