#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::Duration;

use grax_storage::{Database, MeasurementAvailability};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};

/// `None` when `result` failed because a file vanished: the observation is then unstable. Any other
/// failure is a test failure.
fn present<T>(result: std::io::Result<T>) -> Option<T> {
    result
        .map_err(|error| assert_eq!(error.kind(), std::io::ErrorKind::NotFound, "{error}"))
        .ok()
}

/// The `(name, length)` of every top-level regular `<digits>.log` file of `store`, written
/// independently of the production filter. `None` when an entry vanishes while it is listed.
fn wal_inventory(store: &Path) -> Option<Vec<(String, u64)>> {
    let mut files = Vec::new();
    for entry in present(std::fs::read_dir(store))? {
        let entry = present(entry)?;
        let Ok(name) = entry.file_name().into_string() else {
            continue;
        };
        let digits = name.strip_suffix(".log").unwrap_or("");
        if !digits.is_empty()
            && digits.bytes().all(|byte| byte.is_ascii_digit())
            && digits.parse::<u64>().is_ok()
        {
            let metadata = present(entry.metadata())?;
            if metadata.is_file() {
                files.push((name, metadata.len()));
            }
        }
    }
    files.sort();
    Some(files)
}

/// Asserts that the reported log bytes equal the log files present, measured between two equal
/// inventories. A changed inventory or a vanished file is an unstable observation and is retried; a
/// stable mismatch fails at once, and so does an inventory that never stabilises. Returns the
/// summed length, which may be zero.
fn assert_wal_matches_files(database: &Database, store: &Path) -> u64 {
    for _ in 0..20 {
        let Some(before) = wal_inventory(store) else {
            std::thread::sleep(Duration::from_millis(10));
            continue;
        };
        let measured = database.lifecycle_measurements().unwrap().wal_bytes;
        if wal_inventory(store).as_ref() != Some(&before) {
            std::thread::sleep(Duration::from_millis(10));
            continue;
        }
        let sum = before.iter().map(|(_, len)| len).sum();
        assert_eq!(measured, MeasurementAvailability::Available(sum));
        return sum;
    }
    panic!(
        "the log file inventory of {} never stabilised",
        store.display()
    );
}

fn commit_one_node(database: &Database) {
    database.create_node(Vec::new(), BTreeMap::new()).unwrap();
}

#[test]
fn wal_bytes_are_positive_after_a_write_and_equal_the_top_level_log_files_of_a_quiet_store() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("wal-quiet").unwrap());
    let store = authority.path().unwrap();
    let mut owned =
        OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    commit_one_node(owned.handle());

    assert!(assert_wal_matches_files(owned.handle(), &store) > 0);

    // A flush may replace the written log with an empty one, so zero is a legal quiet figure.
    owned.handle_mut().maintain().unwrap();
    assert_wal_matches_files(owned.handle(), &store);

    owned.close().unwrap();
}

/// Removes an unrecognised file the engine leaves behind, so destroying the store can succeed even
/// when the test fails part way.
struct RemoveOnDrop(PathBuf);

impl Drop for RemoveOnDrop {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

/// Asserts that the engine log, at least one rotated predecessor and the stray file are all nonempty.
fn assert_excluded_files_are_nonempty(store: &Path) {
    let length = |name: &str| std::fs::metadata(store.join(name)).unwrap().len();
    assert!(length("LOG") > 0);
    assert_eq!(length("notes.log"), 1000);
    let old: Vec<u64> = std::fs::read_dir(store)
        .unwrap()
        .map(|entry| entry.unwrap())
        .filter(|entry| entry.file_name().to_string_lossy().starts_with("LOG.old."))
        .map(|entry| entry.metadata().unwrap().len())
        .collect();
    assert!(!old.is_empty() && old.iter().all(|len| *len > 0), "{old:?}");
}

#[test]
fn names_outside_the_log_grammar_are_not_counted() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("wal-excluded").unwrap());
    let store = authority.path().unwrap();
    let first = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    commit_one_node(first.handle());
    // Dropping the handle keeps the cleanup authority, and reopening makes the engine rotate
    // `LOG` into `LOG.old.*`.
    drop(first);
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::open(path)).unwrap();
    let _stray = RemoveOnDrop(store.join("notes.log"));
    std::fs::write(store.join("notes.log"), vec![b'x'; 1000]).unwrap();

    assert_excluded_files_are_nonempty(&store);
    assert_wal_matches_files(owned.handle(), &store);
    assert_excluded_files_are_nonempty(&store);

    // `close` destroys the store, and the engine leaves unrecognised files behind.
    std::fs::remove_file(store.join("notes.log")).unwrap();
    owned.close().unwrap();
}
