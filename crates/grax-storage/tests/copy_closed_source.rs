//! A copy is refused unless the source is a closed store: its engine lock is held by no one else
//! and its lock file is a single-link, empty, regular file. A refusal creates nothing and leaves
//! the source, and any other store's lock, as it was. Platforms with anchored copy only.
#![cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android"))]
#![forbid(unsafe_code)]

mod contender;
mod holder;
mod tree_snapshot;

use std::io::ErrorKind;
use std::os::unix::fs::{symlink, MetadataExt};
use std::path::Path;
use std::process::Command;
use std::time::Duration;

use contender::{run_open_contender, Outcome};
use grax_storage::{copy_database, Database, StorageError};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use holder::Holder;
use tree_snapshot::{assert_same, await_quiet, observe, snapshot, Observation, Sandbox, Snapshot};

const HOLD_ENTRY: &str = "hold_db_child_entrypoint";
const CONTENDER_ENTRY: &str = "contender_child_entrypoint";
const READY: Duration = Duration::from_secs(10);
const RELEASE: Duration = Duration::from_secs(15);
/// What a copy of a closed store says until directory copy is enabled.
const ADMITTED: &str = "copying a directory database is not supported";

#[test]
fn hold_db_child_entrypoint() {
    holder::child_body();
}

#[test]
fn contender_child_entrypoint() {
    contender::child_body();
}

fn refusal(source: &Path, destination: &Path) -> String {
    match copy_database(source, destination) {
        Err(StorageError::Io(text)) => text,
        other => panic!("expected an I/O refusal, got {other:?}"),
    }
}

/// A closed store and the guard that removes it by unlinking, never through the engine: the guard
/// exists before the store is created, so a test that fails with a lock file replaced by an alias of
/// another store's lock cannot reach native destruction.
fn closed_store(tag: &str) -> (TemporaryCleanupAuthority, Sandbox) {
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
    let sandbox = Sandbox::new(authority.clone());
    drop(OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap());
    (authority, sandbox)
}

/// The names beside the store, where a staging directory would appear.
fn inventory(store: &Path) -> Vec<std::ffi::OsString> {
    let mut names: Vec<_> = std::fs::read_dir(store.parent().unwrap())
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .collect();
    names.sort();
    names
}

/// A store's tree without its information logs, which a failed open by another process may rotate.
fn data_files(store: &Path) -> Snapshot {
    let mut tree = snapshot(store);
    tree.retain(|name, _| {
        let file = name
            .file_name()
            .and_then(|name| name.to_str())
            .unwrap_or("");
        file != "LOG" && !file.starts_with("LOG.old.")
    });
    tree
}

/// What a lock path is, from metadata alone: identity, link count and length.
fn shape(path: &Path) -> Option<(u64, u64, u64, u64)> {
    match std::fs::symlink_metadata(path) {
        Ok(m) => Some((m.dev(), m.ino(), m.nlink(), m.len())),
        Err(error) if error.kind() == ErrorKind::NotFound => None,
        Err(error) => panic!("{}: {error}", path.display()),
    }
}

/// Removes whatever is at `lock` without following it.
fn clear(lock: &Path) {
    match std::fs::symlink_metadata(lock) {
        Ok(m) if m.is_dir() => std::fs::remove_dir(lock).unwrap(),
        Ok(_) => std::fs::remove_file(lock).unwrap(),
        Err(error) if error.kind() == ErrorKind::NotFound => {}
        Err(error) => panic!("{}: {error}", lock.display()),
    }
}

/// A plain empty lock file, created exclusively where nothing is left.
fn plain_lock(lock: &Path) {
    clear(lock);
    std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(lock)
        .unwrap();
}

/// Makes the lock file of the named shape and says what a refusal must name.
fn malform(shape: &str, lock: &Path, alias: &Path) -> &'static str {
    clear(lock);
    match shape {
        "absent" => "is missing",
        "bytes" => {
            std::fs::write(lock, b"x").unwrap();
            "is not empty"
        }
        "linked" => {
            plain_lock(lock);
            std::fs::hard_link(lock, alias).unwrap();
            "has other links"
        }
        _ => {
            match shape {
                "directory" => std::fs::create_dir(lock).unwrap(),
                "symlink" => symlink("IDENTITY", lock).unwrap(),
                _ => assert!(Command::new("mkfifo").arg(lock).status().unwrap().success()),
            }
            "is not a regular file"
        }
    }
}

#[test]
fn a_store_held_by_another_process_is_refused_and_nothing_is_created() {
    let (authority, sandbox) = closed_store("copy-held");
    let path = authority.path().unwrap();
    let canonical = std::fs::canonicalize(&path).unwrap();
    let destination = path.with_extension("copy");
    let mut holder = Holder::start(sandbox, authority, HOLD_ENTRY, true);
    holder.record(&destination);
    holder.await_ready(READY);
    await_quiet(&path);

    let (before, names) = (snapshot(&path), inventory(&path));
    let error = copy_database(&path, &destination).unwrap_err();
    holder.assert_alive();
    assert!(
        matches!(&error, StorageError::DatabaseBusy { path } if *path == canonical),
        "{error:?}"
    );
    assert!(!destination.exists());
    assert_eq!(inventory(&path), names);
    // The refused attempt may rotate `LOG` through the incumbent; nothing else may change.
    assert!(matches!(
        observe(&before, &snapshot(&path)),
        Observation::Exact | Observation::LogAppended { .. }
    ));

    holder.release_and_reap(RELEASE);
    assert!(refusal(&path, &destination).contains(ADMITTED));
    assert!(!destination.exists());
    holder.finish().unwrap();
}

/// Typed refusals with the store left as it was, for each way a lock file can be malformed. That
/// the shared lock inode is never opened is shown by the next test, not here.
#[test]
fn a_lock_file_that_is_not_a_single_empty_regular_file_is_refused_untouched() {
    let (authority, mut sandbox) = closed_store("copy-lock-shapes");
    let store = authority.path().unwrap();
    let destination = store.with_extension("copy");
    let alias = store.with_extension("alias");
    let lock = store.join("LOCK");
    sandbox.record(&destination);
    sandbox.record(&alias);
    assert!(refusal(&store, &destination).contains(ADMITTED));

    for name in ["absent", "directory", "symlink", "fifo", "bytes", "linked"] {
        let reason = malform(name, &lock, &alias);
        let (before, names, lock_before) = (snapshot(&store), inventory(&store), shape(&lock));
        let text = refusal(&store, &destination);
        assert!(
            text.contains("not a closed store") && text.contains(reason),
            "{name}: {text}"
        );
        assert!(!destination.exists(), "{name}");
        assert_eq!(
            inventory(&store),
            names,
            "{name}: no staging entry may appear"
        );
        assert_eq!(shape(&lock), lock_before, "{name}");
        assert_same(&before, &snapshot(&store), name);
        if name == "linked" {
            assert_eq!(shape(&alias), lock_before, "{name}");
            std::fs::remove_file(&alias).unwrap();
        }
        plain_lock(&lock);
    }
    assert!(refusal(&store, &destination).contains(ADMITTED));
    sandbox.finish().unwrap();
}

#[test]
fn a_source_lock_linked_to_an_incumbent_store_is_refused_and_the_incumbent_stays_locked() {
    let incumbent_authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("copy-incumbent").unwrap());
    let incumbent =
        OwnedTemporaryDatabase::create(&incumbent_authority, |path| Database::create(path))
            .unwrap();
    let incumbent_path = incumbent_authority.path().unwrap();
    let held = incumbent_path.join("LOCK");
    // The source's guard is installed before its lock file is touched and removes by unlinking.
    let (source_authority, mut sandbox) = closed_store("copy-linked-source");
    let source = source_authority.path().unwrap();
    let destination = source.with_extension("copy");
    let lock = source.join("LOCK");
    sandbox.record(&destination);
    assert_eq!(
        run_open_contender(&incumbent_authority, CONTENDER_ENTRY),
        Outcome::Busy
    );
    await_quiet(&incumbent_path);

    std::fs::remove_file(&lock).unwrap();
    std::fs::hard_link(&held, &lock).unwrap();
    // The shared inode is empty and has two links, so the snapshots below cannot open it.
    let linked = shape(&held);
    assert!(matches!(linked, Some((_, _, 2, 0))), "{linked:?}");
    let (source_before, names) = (snapshot(&source), inventory(&source));
    let data_before = data_files(&incumbent_path);
    let text = refusal(&source, &destination);
    assert!(text.contains("has other links"), "{text}");
    assert!(!destination.exists());
    assert_eq!(inventory(&source), names);
    assert_eq!((shape(&held), shape(&lock)), (linked, linked));
    assert_same(&source_before, &snapshot(&source), "source");
    assert_same(&data_before, &data_files(&incumbent_path), "incumbent data");
    // Opening and closing the shared lock inode here would have released the incumbent's lock.
    assert_eq!(
        run_open_contender(&incumbent_authority, CONTENDER_ENTRY),
        Outcome::Busy
    );

    // The released incumbent is an admitted source: the call returns having released its guard,
    // so an independent process can open it. The authority that honours the child's lease stays.
    drop(incumbent);
    std::fs::remove_file(&lock).unwrap();
    assert!(refusal(&incumbent_path, &destination).contains(ADMITTED));
    assert!(!destination.exists());
    assert_eq!(
        run_open_contender(&incumbent_authority, CONTENDER_ENTRY),
        Outcome::Opened
    );
    sandbox.finish().unwrap();
    incumbent_authority.checked_cleanup().unwrap();
}
