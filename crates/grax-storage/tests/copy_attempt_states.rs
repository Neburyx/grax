//! What a copy attempt leaves behind. A store attempt is a private directory that holds only its
//! engine lock and no seal, it is published as it is, and a failed attempt removes only what it
//! made. Platforms with anchored copy only.
#![cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android"))]
#![forbid(unsafe_code)]

mod tree_snapshot;

use std::ffi::OsString;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};

use grax_storage::{copy_database_probed, CopyProbe, Database, StorageError};
use grax_testkit::{TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use tree_snapshot::{await_quiet, observe, snapshot, Observation, Sandbox};

/// A private root that the sandbox removes recursively, by unlinking and never through the engine,
/// holding a closed store named `source`; every endpoint and any staging entry sits inside it.
fn closed_store(tag: &str) -> (PathBuf, Sandbox) {
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
    let root = authority.path().unwrap();
    let sandbox = Sandbox::new(authority);
    std::fs::create_dir(&root).unwrap();
    drop(Database::create(root.join("source")).unwrap());
    await_quiet(&root.join("source"));
    (root, sandbox)
}

fn names(directory: &Path) -> Vec<OsString> {
    let mut names: Vec<_> = std::fs::read_dir(directory)
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .collect();
    names.sort();
    names
}

#[test]
fn a_store_attempt_is_published_holding_only_its_lock() {
    let (root, mut sandbox) = closed_store("attempt-published");
    let (source, destination) = (root.join("source"), root.join("copy"));
    sandbox.record(&destination);
    let before = snapshot(&source);

    let probe = CopyProbe {
        state_only: true,
        ..CopyProbe::default()
    };
    copy_database_probed(&source, &destination, probe).unwrap();

    assert_eq!(observe(&before, &snapshot(&source)), Observation::Exact);
    assert_eq!(names(&destination), ["LOCK"]);
    let lock = std::fs::symlink_metadata(destination.join("LOCK")).unwrap();
    assert!(lock.is_file() && lock.len() == 0 && lock.nlink() == 1);
    assert_eq!(destination.metadata().unwrap().mode() & 0o777, 0o700);
    assert_eq!(names(&root), ["copy", "source"]);
    sandbox.finish().unwrap();
}

#[test]
fn a_destination_that_appears_during_the_copy_is_kept_and_the_attempt_removed() {
    let (root, mut sandbox) = closed_store("attempt-destination-appears");
    let (source, destination) = (root.join("source"), root.join("copy"));
    sandbox.record(&destination);
    let before = snapshot(&source);
    let planted = destination.clone();
    let probe = CopyProbe {
        after_source_locked: Some(Box::new(move |_| {
            std::fs::create_dir(&planted)
                .and_then(|()| std::fs::write(planted.join("theirs"), b"theirs"))
                .map_err(|error| StorageError::Io(error.to_string()))
        })),
        state_only: true,
    };

    let error = copy_database_probed(&source, &destination, probe).unwrap_err();

    // Publication was attempted and refused by the no-replace rename. The whole text is checked,
    // so an appended cleanup error would fail it too.
    let refusal = StorageError::Io(rustix::io::Errno::EXIST.to_string());
    let expected = format!(
        "copy publication to {} failed: {refusal}",
        destination.display()
    );
    assert!(
        matches!(&error, StorageError::Io(text) if *text == expected),
        "{error:?}"
    );
    assert_eq!(observe(&before, &snapshot(&source)), Observation::Exact);
    assert_eq!(names(&destination), ["theirs"]);
    assert_eq!(
        std::fs::read(destination.join("theirs")).unwrap(),
        b"theirs"
    );
    assert_eq!(names(&root), ["copy", "source"]);
    sandbox.finish().unwrap();
}
