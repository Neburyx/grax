//! `copy_database` from a source file that cannot be read.
#![cfg(unix)]

use grax_storage::{copy_database, destroy_database, Database, StorageError};
use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

static NEXT: AtomicU64 = AtomicU64::new(0);

fn unique_dir(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().canonicalize().unwrap().join(format!(
        "grax-copy-{tag}-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir(&dir).unwrap();
    dir
}

#[cfg_attr(
    feature = "backend-rocksdb",
    ignore = "copying a directory database is not implemented on this engine, and this test copies one"
)]
#[test]
fn copy_of_unreadable_source_fails_and_leaves_nothing_in_destination_dir() {
    let source_dir = unique_dir("src");
    let dest_dir = unique_dir("dst");
    let source = source_dir.join("db");
    let destination = dest_dir.join("copy");

    drop(Database::create(&source).unwrap());
    std::fs::set_permissions(&source, std::fs::Permissions::from_mode(0o000)).unwrap();
    // Fails closed rather than skipping: a process that ignores file modes (root) cannot run this test.
    let enforced = std::fs::File::open(&source).is_err();
    if !enforced {
        std::fs::set_permissions(&source, std::fs::Permissions::from_mode(0o600)).unwrap();
        destroy_database(&source).unwrap();
        std::fs::remove_dir_all(&source_dir).unwrap();
        std::fs::remove_dir_all(&dest_dir).unwrap();
        panic!("file modes are not enforced for this process; run the test as a non-root user");
    }

    let result = copy_database(&source, &destination);

    std::fs::set_permissions(&source, std::fs::Permissions::from_mode(0o600)).unwrap();
    assert!(
        matches!(result, Err(StorageError::Io(_))),
        "expected an I/O error, got {result:?}"
    );
    assert!(!destination.exists(), "no destination file may remain");
    let leftovers: Vec<_> = std::fs::read_dir(&dest_dir)
        .unwrap()
        .map(|e| e.unwrap().file_name())
        .collect();
    assert!(leftovers.is_empty(), "leftover entries: {leftovers:?}");

    // The source is intact and still copyable once readable again.
    copy_database(&source, &destination).unwrap();
    destroy_database(&destination).unwrap();
    destroy_database(&source).unwrap();
    std::fs::remove_dir_all(source_dir).unwrap();
    std::fs::remove_dir_all(dest_dir).unwrap();
}
