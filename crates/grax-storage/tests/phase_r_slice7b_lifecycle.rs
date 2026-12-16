#![forbid(unsafe_code)]

use grax_storage::{copy_database, destroy_database, Database, StorageError};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

static NEXT_PATH: AtomicU64 = AtomicU64::new(0);

fn temp_path(tag: &str) -> PathBuf {
    std::env::temp_dir().canonicalize().unwrap().join(format!(
        "grax-r7b-{tag}-{}-{}",
        std::process::id(),
        NEXT_PATH.fetch_add(1, Ordering::Relaxed)
    ))
}

fn destroy_error(path: impl AsRef<Path>) -> StorageError {
    destroy_database(path).expect_err("destruction must fail")
}

fn copy_error(source: impl AsRef<Path>, destination: impl AsRef<Path>) -> StorageError {
    copy_database(source, destination).expect_err("copy must fail")
}

#[test]
fn selected_copy_requires_an_existing_source_and_absent_destination() {
    let missing = temp_path("copy-missing-source");
    let destination = temp_path("copy-missing-destination");
    assert!(matches!(
        copy_error(&missing, &destination),
        StorageError::Io(_)
    ));
    assert!(!destination.exists());

    let source = temp_path("copy-existing-source");
    let existing = temp_path("copy-existing-destination");
    let source_db = Database::create(&source).unwrap();
    drop(source_db);
    std::fs::write(&existing, b"ordinary existing bytes").unwrap();
    assert!(matches!(
        copy_error(&source, &existing),
        StorageError::Io(_)
    ));
    assert_eq!(
        std::fs::read(&existing).unwrap(),
        b"ordinary existing bytes"
    );

    destroy_database(source).unwrap();
    std::fs::remove_file(existing).unwrap();
}

#[cfg_attr(
    feature = "backend-rocksdb",
    ignore = "copying a directory database is not implemented on this engine, and this test copies one"
)]
#[test]
fn selected_copy_refuses_live_endpoints_and_releases_both_locks_for_retry() {
    let source = temp_path("copy-live-source");
    let destination = temp_path("copy-after-live-source");
    let source_db = Database::create(&source).unwrap();
    assert!(matches!(
        copy_error(&source, &destination),
        StorageError::DatabaseBusy { .. }
    ));
    assert!(!destination.exists());
    drop(source_db);
    copy_database(&source, &destination).unwrap();
    destroy_database(&destination).unwrap();

    let live_destination = temp_path("copy-live-destination");
    let destination_db = Database::create(&live_destination).unwrap();
    assert!(matches!(
        copy_error(&source, &live_destination),
        StorageError::DatabaseBusy { .. }
    ));
    drop(destination_db);
    destroy_database(&live_destination).unwrap();
    copy_database(&source, &live_destination).unwrap();

    destroy_database(source).unwrap();
    destroy_database(live_destination).unwrap();
}

#[cfg(unix)]
#[cfg_attr(
    feature = "backend-rocksdb",
    ignore = "a database is a directory on this engine; this test handles it as a single file (file check, read, unlink or hard link)"
)]
#[test]
fn selected_copy_refuses_same_alias_and_wrong_kind_endpoints() {
    use std::os::unix::fs::symlink;
    use std::process::Command;

    let source = temp_path("copy-alias-source");
    let alias = temp_path("copy-source-alias");
    let missing_destination = temp_path("copy-wrong-kind-destination");
    let database = Database::create(&source).unwrap();
    drop(database);
    assert!(matches!(copy_error(&source, &source), StorageError::Io(_)));
    symlink(&source, &alias).unwrap();
    assert!(matches!(copy_error(&source, &alias), StorageError::Io(_)));
    assert!(source.is_file());
    assert!(alias.symlink_metadata().unwrap().file_type().is_symlink());
    std::fs::remove_file(alias).unwrap();
    let hardlink = temp_path("copy-source-hardlink");
    std::fs::hard_link(&source, &hardlink).unwrap();
    assert!(matches!(
        copy_error(&source, &missing_destination),
        StorageError::UnsupportedFile
    ));
    assert!(!missing_destination.exists());
    std::fs::remove_file(hardlink).unwrap();

    let directory = temp_path("copy-source-directory");
    std::fs::create_dir(&directory).unwrap();
    assert!(matches!(
        copy_error(&directory, &missing_destination),
        StorageError::Io(_)
    ));
    assert!(!missing_destination.exists());

    let directory_destination = temp_path("copy-directory-destination");
    std::fs::create_dir(&directory_destination).unwrap();
    assert!(matches!(
        copy_error(&source, &directory_destination),
        StorageError::Io(_)
    ));
    assert!(directory_destination.is_dir());

    let fifo = temp_path("copy-source-fifo");
    assert!(Command::new("mkfifo")
        .arg(&fifo)
        .status()
        .unwrap()
        .success());
    assert!(matches!(
        copy_error(&fifo, &missing_destination),
        StorageError::Io(_)
    ));
    assert!(fifo.symlink_metadata().is_ok());
    assert!(!missing_destination.exists());

    std::fs::remove_dir(directory).unwrap();
    std::fs::remove_dir(directory_destination).unwrap();
    std::fs::remove_file(fifo).unwrap();
    destroy_database(source).unwrap();
}

#[cfg(unix)]
#[cfg_attr(
    feature = "backend-rocksdb",
    ignore = "a database is a directory on this engine; this test handles it as a single file (file check, read, unlink or hard link)"
)]
#[test]
fn selected_copy_refuses_symlinked_parent_spellings_without_mutation() {
    use std::os::unix::fs::symlink;

    let parent = temp_path("copy-real-parent");
    let alias_parent = temp_path("copy-parent-alias");
    let source = parent.join("source.graxdb");
    let destination = parent.join("destination.graxdb");
    std::fs::create_dir(&parent).unwrap();
    let database = Database::create(&source).unwrap();
    drop(database);
    let source_bytes = std::fs::read(&source).unwrap();
    symlink(&parent, &alias_parent).unwrap();

    assert!(matches!(
        copy_error(alias_parent.join("source.graxdb"), &destination),
        StorageError::Io(_)
    ));
    assert!(matches!(
        copy_error(&source, alias_parent.join("destination.graxdb")),
        StorageError::Io(_)
    ));
    assert_eq!(std::fs::read(&source).unwrap(), source_bytes);
    assert!(!destination.exists());

    std::fs::remove_file(alias_parent).unwrap();
    destroy_database(source).unwrap();
    std::fs::remove_dir(parent).unwrap();
}

#[cfg(unix)]
#[cfg_attr(
    feature = "backend-rocksdb",
    ignore = "a database is a directory on this engine and this test reads it as a single file; it also copies a database, which is not implemented on this engine"
)]
#[test]
fn selected_copy_permission_failure_preserves_source_and_releases_locks_when_enforced() {
    use std::os::unix::fs::PermissionsExt;

    let source = temp_path("copy-permission-source");
    let parent = temp_path("copy-permission-parent");
    let destination = parent.join("database.graxdb");
    let database = Database::create(&source).unwrap();
    drop(database);
    let source_bytes = std::fs::read(&source).unwrap();
    std::fs::create_dir(&parent).unwrap();
    std::fs::set_permissions(&parent, std::fs::Permissions::from_mode(0o500)).unwrap();
    let result = copy_database(&source, &destination);
    std::fs::set_permissions(&parent, std::fs::Permissions::from_mode(0o700)).unwrap();

    assert_eq!(std::fs::read(&source).unwrap(), source_bytes);
    match result {
        Err(StorageError::Io(_)) => {
            assert!(!destination.exists());
            copy_database(&source, &destination).unwrap();
        }
        Ok(()) => assert!(destination.is_file()),
        Err(error) => panic!("permission attempt returned unexpected error: {error}"),
    }

    destroy_database(source).unwrap();
    destroy_database(destination).unwrap();
    std::fs::remove_dir(parent).unwrap();
}

#[cfg_attr(
    feature = "backend-rocksdb",
    ignore = "a database is a directory on this engine; this test handles it as a single file (file check, read, unlink or hard link)"
)]
#[test]
fn selected_destroy_is_idempotent_for_missing_and_removes_a_closed_database_file() {
    let path = temp_path("closed-file");
    destroy_database(&path).unwrap();

    let database = Database::create(&path).unwrap();
    drop(database);
    assert!(path.is_file());

    destroy_database(&path).unwrap();
    assert!(!path.exists());
    destroy_database(&path).unwrap();

    let replacement = Database::create(&path).unwrap();
    drop(replacement);
    destroy_database(&path).unwrap();
}

#[cfg_attr(
    feature = "backend-rocksdb",
    ignore = "a database is a directory on this engine; this test handles it as a single file (file check, read, unlink or hard link)"
)]
#[test]
fn selected_destroy_refuses_a_live_database_and_releases_the_failed_admission() {
    let path = temp_path("live-file");
    let database = Database::create(&path).unwrap();

    assert!(matches!(
        destroy_error(&path),
        StorageError::DatabaseBusy { .. }
    ));
    assert!(path.is_file());

    drop(database);
    destroy_database(&path).unwrap();
    assert!(!path.exists());
}

#[test]
fn selected_destroy_refuses_a_directory_and_preserves_its_contents_and_sibling() {
    let directory = temp_path("directory");
    let child = directory.join("inside.txt");
    let sibling = temp_path("ordinary-sibling.txt");
    std::fs::create_dir(&directory).unwrap();
    std::fs::write(&child, b"inside").unwrap();
    std::fs::write(&sibling, b"ordinary").unwrap();

    assert!(matches!(destroy_error(&directory), StorageError::Io(_)));
    assert_eq!(std::fs::read(&child).unwrap(), b"inside");
    assert_eq!(std::fs::read(&sibling).unwrap(), b"ordinary");

    std::fs::remove_file(child).unwrap();
    std::fs::remove_dir(directory).unwrap();
    std::fs::remove_file(sibling).unwrap();
}

#[cfg(unix)]
#[cfg_attr(
    feature = "backend-rocksdb",
    ignore = "a database is a directory on this engine; this test handles it as a single file (file check, read, unlink or hard link)"
)]
#[test]
fn selected_destroy_refuses_symlink_and_hardlink_spellings_without_unlinking_them() {
    use std::os::unix::fs::symlink;

    let target = temp_path("linked-target");
    let symlink_path = temp_path("symlink");
    let hardlink_path = temp_path("hardlink");
    let database = Database::create(&target).unwrap();
    drop(database);
    symlink(&target, &symlink_path).unwrap();

    assert!(matches!(destroy_error(&symlink_path), StorageError::Io(_)));
    assert!(symlink_path
        .symlink_metadata()
        .unwrap()
        .file_type()
        .is_symlink());
    assert!(target.is_file());

    std::fs::hard_link(&target, &hardlink_path).unwrap();
    assert!(matches!(
        destroy_error(&target),
        StorageError::UnsupportedFile
    ));
    assert!(target.is_file());
    assert!(hardlink_path.is_file());

    std::fs::remove_file(symlink_path).unwrap();
    std::fs::remove_file(hardlink_path).unwrap();
    destroy_database(target).unwrap();
}

#[cfg(unix)]
#[cfg_attr(
    feature = "backend-rocksdb",
    ignore = "a database is a directory on this engine; this test handles it as a single file (file check, read, unlink or hard link)"
)]
#[test]
fn selected_destroy_alias_of_a_live_database_reports_the_canonical_busy_identity() {
    use std::os::unix::fs::symlink;

    let target = temp_path("live-alias-target");
    let alias = temp_path("live-alias");
    let database = Database::create(&target).unwrap();
    symlink(&target, &alias).unwrap();

    let error = destroy_error(&alias);
    assert!(matches!(error, StorageError::DatabaseBusy { .. }));
    assert!(target.is_file());
    assert!(alias.symlink_metadata().unwrap().file_type().is_symlink());

    drop(database);
    std::fs::remove_file(alias).unwrap();
    destroy_database(target).unwrap();
}

#[cfg(unix)]
#[cfg_attr(
    feature = "backend-rocksdb",
    ignore = "a database is a directory on this engine; this test handles it as a single file (file check, read, unlink or hard link)"
)]
#[test]
fn selected_destroy_refuses_a_symlinked_parent_without_touching_the_target_tree() {
    use std::os::unix::fs::symlink;

    let outside = temp_path("outside-directory");
    let alias = temp_path("outside-alias");
    let target = outside.join("database.graxdb");
    let sibling = outside.join("ordinary.txt");
    std::fs::create_dir(&outside).unwrap();
    let database = Database::create(&target).unwrap();
    drop(database);
    std::fs::write(&sibling, b"ordinary").unwrap();
    symlink(&outside, &alias).unwrap();

    assert!(matches!(
        destroy_error(alias.join("database.graxdb")),
        StorageError::Io(_)
    ));
    assert!(target.is_file());
    assert_eq!(std::fs::read(&sibling).unwrap(), b"ordinary");

    std::fs::remove_file(alias).unwrap();
    destroy_database(target).unwrap();
    std::fs::remove_file(sibling).unwrap();
    std::fs::remove_dir(outside).unwrap();
}

#[cfg(unix)]
#[test]
fn selected_destroy_refuses_fifo_without_replacing_or_unlinking_it() {
    use std::process::Command;

    let fifo = temp_path("fifo");
    assert!(Command::new("mkfifo")
        .arg(&fifo)
        .status()
        .unwrap()
        .success());

    assert!(matches!(destroy_error(&fifo), StorageError::Io(_)));
    assert!(fifo.symlink_metadata().is_ok());

    std::fs::remove_file(fifo).unwrap();
}

#[cfg(unix)]
#[cfg_attr(
    feature = "backend-rocksdb",
    ignore = "a database is a directory on this engine; this test handles it as a single file (file check, read, unlink or hard link)"
)]
#[test]
fn selected_destroy_permission_failure_preserves_files_and_releases_the_lock() {
    use std::os::unix::fs::PermissionsExt;

    let parent = temp_path("inaccessible-parent");
    let target = parent.join("database.graxdb");
    let sibling = parent.join("ordinary.txt");
    std::fs::create_dir(&parent).unwrap();
    let database = Database::create(&target).unwrap();
    drop(database);
    std::fs::write(&sibling, b"ordinary").unwrap();

    std::fs::set_permissions(&parent, std::fs::Permissions::from_mode(0o500)).unwrap();
    let result = destroy_database(&target);
    std::fs::set_permissions(&parent, std::fs::Permissions::from_mode(0o700)).unwrap();

    assert!(matches!(result, Err(StorageError::Io(_))));
    assert!(target.is_file());
    assert_eq!(std::fs::read(&sibling).unwrap(), b"ordinary");

    destroy_database(target).unwrap();
    std::fs::remove_file(sibling).unwrap();
    std::fs::remove_dir(parent).unwrap();
}
