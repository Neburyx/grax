//! Each part of the guard reports an altered observation. The expected sets are never altered.

use grax_storage::Database;
use grax_testkit::TemporaryDatabaseTarget;

use super::constants::constant_drift;
use super::files::{options_drift, options_text};
use super::{drift_line, native, put_closed, Store};

#[test]
fn a_changed_missing_or_extra_row_is_reported() {
    let mut store = Store::create();
    let path = store.target.path().to_owned();
    let key: &[u8] = b"commit_seq";
    let [kept, changed] = [0u64.to_be_bytes(), 1u64.to_be_bytes()];
    assert!(store.drift().is_empty());

    put_closed(&path, "meta", &[(key, &changed)]);
    assert_eq!(
        store.drift(),
        [drift_line("meta", key, Some(&kept), Some(&changed))]
    );

    {
        let db = native(&path);
        db.delete_cf(&db.cf_handle("meta").unwrap(), key).unwrap();
    }
    assert_eq!(store.drift(), [drift_line("meta", key, Some(&kept), None)]);
    put_closed(&path, "meta", &[(key, &kept)]);

    put_closed(&path, "nodes", &[(&[7], &[8])]);
    assert_eq!(store.drift(), [drift_line("nodes", &[7], None, Some(&[8]))]);
    let db = native(&path);
    db.delete_cf(&db.cf_handle("nodes").unwrap(), [7]).unwrap();
}

#[test]
fn an_extra_family_is_reported() {
    let mut store = Store::create();
    let path = store.target.path().to_owned();
    assert!(store.drift().is_empty());
    native(&path)
        .create_cf("surprise", &rocksdb::Options::default())
        .unwrap();
    let drift = store.drift();
    assert_eq!(drift.len(), 1, "{drift:?}");
    assert!(drift[0].starts_with("stored layout drift in the family list:"));
    assert!(drift[0].contains("\"surprise\""));
    native(&path).drop_cf("surprise").unwrap();
}

/// The engine deletes some of the files it did not make when the rows are read, which is why the
/// files are looked at first.
fn remove_if_left(path: &std::path::Path) {
    if path.symlink_metadata().is_ok() {
        std::fs::remove_file(path).unwrap();
    }
}

/// Through the checkpoint every script uses.
#[test]
fn a_file_the_engine_does_not_own_is_reported() {
    let mut store = Store::create();
    let path = store.target.path().to_owned();
    let line = |name: &str, fault: &str| {
        format!("stored layout drift in the store directory: \"{name}\" {fault}")
    };
    for name in [
        "grax.sidecar",
        "900006.blob",
        "MANIFEST-",
        "MANIFEST-7x",
        "OPTIONS-7.tmp",
        "LOG.old.x",
        ".sst",
    ] {
        std::fs::write(path.join(name), []).unwrap();
        assert_eq!(store.drift(), [line(name, "is not an engine file")]);
        remove_if_left(&path.join(name));
    }

    // Engine names, but not regular files. The engine numbers its new files past the largest
    // number in the directory, so each planted number is far above the one planted before.
    std::fs::create_dir(path.join("910000.sst")).unwrap();
    assert_eq!(store.drift(), [line("910000.sst", "is not a regular file")]);
    std::fs::remove_dir(path.join("910000.sst")).unwrap();
    #[cfg(unix)]
    {
        std::os::unix::fs::symlink("CURRENT", path.join("920000.sst")).unwrap();
        assert_eq!(store.drift(), [line("920000.sst", "is not a regular file")]);
        remove_if_left(&path.join("920000.sst"));
    }
    assert!(store.drift().is_empty());
}

#[test]
fn a_missing_or_wrong_engine_option_is_reported() {
    let target = TemporaryDatabaseTarget::reserve("stored-layout-options").unwrap();
    drop(Database::create(target.path()).unwrap());
    let text = options_text(target.path());
    assert!(options_drift(&text).is_empty());

    let section = "[CFOptions \"nodes\"]";
    let (before, from) = text.split_at(text.find(section).expect("the section"));
    let drift = |what: &str| format!("stored layout drift in the engine options: {what}");

    let renamed = text.replace(section, "[CFOptions \"surprise\"]");
    assert_eq!(
        options_drift(&renamed),
        [
            drift("family `surprise` is not expected"),
            drift("family `nodes` has 0 sections"),
        ]
    );
    let repeated = format!("{text}\n{section}\n");
    assert_eq!(
        options_drift(&repeated),
        [drift("family `nodes` has 2 sections")]
    );

    // Listed again, so that an option dropped from the guard is noticed.
    for (option, value) in [
        ("comparator", "leveldb.BytewiseComparator"),
        ("merge_operator", "nullptr"),
        ("prefix_extractor", "nullptr"),
        ("enable_blob_files", "false"),
    ] {
        let entry = format!("  {option}={value}\n");
        assert!(from.contains(&entry), "{entry:?}");
        let expected = |found: &str| {
            drift(&format!(
                "family `nodes`: `{option}` is {found}, expected \"{value}\""
            ))
        };
        for (replacement, found) in [
            (String::new(), "[]".to_owned()),
            (format!("  {option}=other\n"), "[\"other\"]".to_owned()),
            (entry.repeat(2), format!("[\"{value}\", \"{value}\"]")),
        ] {
            let altered = format!("{before}{}", from.replacen(&entry, &replacement, 1));
            assert_eq!(options_drift(&altered), [expected(&found)]);
        }
    }
}

#[test]
fn a_changed_or_added_key_constant_is_reported() {
    let source = include_str!("../../src/tables.rs");
    let drift = |what: &str| format!("stored layout drift in the `meta` key names: {what}");
    assert!(constant_drift(source).is_empty());

    let changed = source.replacen("\"uuid\"", "\"uid\"", 1);
    assert_eq!(
        constant_drift(&changed),
        [
            drift("`M_UUID` = \"uid\" is not listed"),
            drift("`M_UUID` = \"uuid\" is listed and not declared"),
        ]
    );

    let added = format!("{source}\npub(crate) const\n    M_ADDED\n    : &str =\n    \"added\";\n");
    assert_eq!(
        constant_drift(&added),
        [drift("`M_ADDED` = \"added\" is not listed")]
    );
    let repeated = format!("{source}\nconst M_UUID: &str = \"uuid\";\n");
    assert_eq!(
        constant_drift(&repeated),
        [drift("`M_UUID` = \"uuid\" is not listed")]
    );
}
