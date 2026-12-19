//! Multiprocess ownership gate (durability.md §4). A **genuine second process** holding the
//! database makes our `open` report [`StorageError::DatabaseBusy`] — the same error a same-process
//! second open gets from the advisory `PathLock` (the engine's own cross-process lock on the store
//! is mapped to the uniform busy contract). The symlink-alias case is checked cross-process too
//! (canonicalization resolves the alias to the same inode). A destroy of a store another process
//! holds is refused the same way, and leaves the store as it was.
#![cfg(unix)]
#![forbid(unsafe_code)]

mod holder;
mod tree_snapshot;

use grax_storage::{destroy_database, Database, StorageError};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use holder::Holder;
use std::time::Duration;
use tree_snapshot::{await_quiet, observe, snapshot, Observation, Sandbox};

const ENTRY: &str = "hold_db_child_entrypoint";
const READY: Duration = Duration::from_secs(10);
const RELEASE: Duration = Duration::from_secs(15);

/// `Result<Database, _>::unwrap_err` is unavailable (`Database` has no `Debug`); extract the error.
fn open_err(r: Result<Database, StorageError>) -> StorageError {
    match r {
        Ok(_) => panic!("expected open to fail"),
        Err(e) => e,
    }
}

/// The child entry point; the parent starts it with the store's path in the environment.
#[test]
fn hold_db_child_entrypoint() {
    holder::child_body();
}

/// A fresh closed store under its own cleanup authority. The cleanup guard exists before the store
/// does, so a creation that fails part way is still cleaned up, and it is then handed to the holder.
fn closed_store(tag: &str) -> (TemporaryCleanupAuthority, Sandbox) {
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
    let sandbox = Sandbox::new(authority.clone());
    drop(OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap());
    (authority, sandbox)
}

#[test]
fn second_process_and_symlink_alias_get_database_busy() {
    let (authority, sandbox) = closed_store("hold");
    let path = authority.path().unwrap();
    let mut holder = Holder::start(sandbox, authority, ENTRY, false);
    holder.await_ready(READY); // child now holds (and has locked) the database

    // A genuine second process holds it → our open surfaces DatabaseBusy.
    let err = open_err(Database::open(&path));
    assert!(
        matches!(err, StorageError::DatabaseBusy { .. }),
        "cross-process second open must be DatabaseBusy, got {err:?}"
    );

    // A symlink alias resolves to the same inode → also DatabaseBusy cross-process.
    let alias = path.with_extension("alias");
    holder.record(&alias);
    std::os::unix::fs::symlink(&path, &alias).unwrap();
    let err2 = open_err(Database::open(&alias));
    assert!(
        matches!(err2, StorageError::DatabaseBusy { .. }),
        "cross-process open via a symlink alias must be DatabaseBusy, got {err2:?}"
    );

    // Release the child; once it is gone, the path is openable again.
    holder.release_and_reap(RELEASE);
    drop(Database::open(&path).expect("path must be free after the holder exits"));
    holder.finish().unwrap();
}

#[test]
fn destroy_of_a_store_held_by_another_process_is_refused_twice_and_removes_nothing_then_succeeds_after_the_holder_exits(
) {
    let (authority, sandbox) = closed_store("hold-destroy");
    let path = authority.path().unwrap();
    let canonical = std::fs::canonicalize(&path).unwrap();
    let mut holder = Holder::start(sandbox, authority, ENTRY, true);
    holder.await_ready(READY);
    await_quiet(&path);

    let mut exact = 0;
    let mut previous = None;
    for round in 1..=2 {
        let baseline = snapshot(&path);
        if let Some(earlier) = &previous {
            // What the incumbent wrote between the refusals must not have been taken back.
            observe(earlier, &baseline);
        }
        let error = destroy_database(&path).unwrap_err();
        let after = snapshot(&path);
        holder.assert_alive();
        assert!(
            matches!(&error, StorageError::DatabaseBusy { path } if *path == canonical),
            "refusal {round}: {error:?}"
        );
        match observe(&baseline, &after) {
            Observation::Exact => exact += 1,
            Observation::LogAppended { bytes } => {
                println!("refusal {round}: the holder appended {bytes} bytes to its log")
            }
        }
        previous = Some(after);
    }
    println!("refusals that changed nothing at all: {exact} of 2");
    assert!(
        exact >= 1,
        "no refusal could be shown to leave the store exactly as it was"
    );

    holder.release_and_reap(RELEASE);
    destroy_database(&path).unwrap();
    let gone = std::fs::symlink_metadata(&path).unwrap_err();
    assert_eq!(gone.kind(), std::io::ErrorKind::NotFound);
    holder.finish().unwrap();
}
