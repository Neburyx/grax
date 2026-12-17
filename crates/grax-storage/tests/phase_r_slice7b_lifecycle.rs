#![forbid(unsafe_code)]

use grax_storage::{copy_database, destroy_database, Database, StorageError};
#[cfg(unix)]
use std::collections::BTreeMap;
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

/// Asserts an I/O refusal for the stated reason. The variant alone does not tell the refusals
/// apart, and an engine without directory copy refuses every copy that gets that far.
#[cfg(unix)]
fn assert_refused(error: StorageError, reason: &str) {
    assert!(
        matches!(&error, StorageError::Io(text) if text.contains(reason)),
        "expected a refusal containing {reason:?}, got {error:?}"
    );
}

/// How a source that is not the engine's database shape is refused.
#[cfg(all(unix, feature = "backend-redb"))]
const WRONG_SOURCE_KIND: &str = "copy source is not a file";
#[cfg(all(unix, feature = "backend-rocksdb"))]
const WRONG_SOURCE_KIND: &str = "copying a directory database is not supported";

/// Whether `path` holds a database in the selected engine's shape: a file, or a store directory.
fn assert_database_present(path: &Path) {
    #[cfg(feature = "backend-redb")]
    assert!(path.is_file(), "no database file at {}", path.display());
    #[cfg(feature = "backend-rocksdb")]
    assert!(
        path.join("CURRENT").is_file(),
        "no store directory at {}",
        path.display()
    );
}

/// Every byte at `path`, whichever shape it has: a file's contents, or every entry under a
/// directory (`None` for a subdirectory).
#[cfg(unix)]
fn snapshot(path: &Path) -> BTreeMap<PathBuf, Option<Vec<u8>>> {
    fn walk(root: &Path, path: &Path, out: &mut BTreeMap<PathBuf, Option<Vec<u8>>>) {
        let name = path.strip_prefix(root).unwrap().to_path_buf();
        if path.is_dir() {
            out.insert(name, None);
            for entry in std::fs::read_dir(path).unwrap() {
                walk(root, &entry.unwrap().path(), out);
            }
        } else {
            out.insert(name, Some(std::fs::read(path).unwrap()));
        }
    }
    let mut out = BTreeMap::new();
    walk(path, path, &mut out);
    out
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
    destroy_database(&destination).unwrap();

    let live_destination = temp_path("copy-live-destination");
    let destination_db = Database::create(&live_destination).unwrap();
    assert!(matches!(
        copy_error(&source, &live_destination),
        StorageError::DatabaseBusy { .. }
    ));
    drop(destination_db);
    destroy_database(&live_destination).unwrap();

    destroy_database(source).unwrap();
}

#[cfg_attr(
    feature = "backend-rocksdb",
    ignore = "copying a directory database is not implemented on this engine, and this test copies one"
)]
#[test]
fn selected_copy_succeeds_after_live_endpoints_close() {
    let source = temp_path("copy-closed-source");
    let destination = temp_path("copy-after-closed-source");
    let source_db = Database::create(&source).unwrap();
    assert!(matches!(
        copy_error(&source, &destination),
        StorageError::DatabaseBusy { .. }
    ));
    drop(source_db);
    copy_database(&source, &destination).unwrap();
    destroy_database(&destination).unwrap();

    let live_destination = temp_path("copy-closed-destination");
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
#[test]
fn selected_copy_refuses_same_alias_and_wrong_kind_endpoints() {
    use std::os::unix::fs::symlink;
    use std::process::Command;

    let source = temp_path("copy-alias-source");
    let alias = temp_path("copy-source-alias");
    let missing_destination = temp_path("copy-wrong-kind-destination");
    let database = Database::create(&source).unwrap();
    drop(database);
    let before = snapshot(&source);
    assert_refused(copy_error(&source, &source), "the same database");
    symlink(&source, &alias).unwrap();
    assert_refused(copy_error(&source, &alias), "the same database");
    assert_database_present(&source);
    assert_eq!(snapshot(&source), before);
    assert!(alias.symlink_metadata().unwrap().file_type().is_symlink());
    std::fs::remove_file(alias).unwrap();
    // A directory cannot be hard linked.
    #[cfg(feature = "backend-redb")]
    {
        let hardlink = temp_path("copy-source-hardlink");
        std::fs::hard_link(&source, &hardlink).unwrap();
        assert!(matches!(
            copy_error(&source, &missing_destination),
            StorageError::UnsupportedFile
        ));
        assert!(!missing_destination.exists());
        std::fs::remove_file(hardlink).unwrap();
    }

    let directory = temp_path("copy-source-directory");
    std::fs::create_dir(&directory).unwrap();
    assert_refused(
        copy_error(&directory, &missing_destination),
        WRONG_SOURCE_KIND,
    );
    assert!(!missing_destination.exists());

    let directory_destination = temp_path("copy-directory-destination");
    std::fs::create_dir(&directory_destination).unwrap();
    assert_refused(
        copy_error(&source, &directory_destination),
        "destination already exists",
    );
    assert!(directory_destination.is_dir());

    let fifo = temp_path("copy-source-fifo");
    assert!(Command::new("mkfifo")
        .arg(&fifo)
        .status()
        .unwrap()
        .success());
    assert_refused(copy_error(&fifo, &missing_destination), WRONG_SOURCE_KIND);
    assert!(fifo.symlink_metadata().is_ok());
    assert!(!missing_destination.exists());

    std::fs::remove_dir(directory).unwrap();
    std::fs::remove_dir(directory_destination).unwrap();
    std::fs::remove_file(fifo).unwrap();
    destroy_database(source).unwrap();
}

#[cfg(unix)]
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
    let before = snapshot(&source);
    symlink(&parent, &alias_parent).unwrap();

    assert_refused(
        copy_error(alias_parent.join("source.graxdb"), &destination),
        "must not traverse symlinks",
    );
    assert_refused(
        copy_error(&source, alias_parent.join("destination.graxdb")),
        "must not traverse symlinks",
    );
    assert_eq!(snapshot(&source), before);
    assert!(!destination.exists());

    std::fs::remove_file(alias_parent).unwrap();
    destroy_database(source).unwrap();
    std::fs::remove_dir(parent).unwrap();
}

#[cfg(unix)]
#[cfg_attr(
    feature = "backend-rocksdb",
    ignore = "copying a directory database is not implemented on this engine, and this test copies one"
)]
#[test]
fn selected_copy_permission_failure_preserves_source_and_releases_locks_when_enforced() {
    use std::os::unix::fs::PermissionsExt;

    let source = temp_path("copy-permission-source");
    let parent = temp_path("copy-permission-parent");
    let destination = parent.join("database.graxdb");
    let database = Database::create(&source).unwrap();
    drop(database);
    let before = snapshot(&source);
    std::fs::create_dir(&parent).unwrap();
    std::fs::set_permissions(&parent, std::fs::Permissions::from_mode(0o500)).unwrap();
    let result = copy_database(&source, &destination);
    std::fs::set_permissions(&parent, std::fs::Permissions::from_mode(0o700)).unwrap();

    assert_eq!(snapshot(&source), before);
    match result {
        Err(StorageError::Io(_)) => {
            assert!(!destination.exists());
            copy_database(&source, &destination).unwrap();
        }
        Ok(()) => assert_database_present(&destination),
        Err(error) => panic!("permission attempt returned unexpected error: {error}"),
    }

    destroy_database(source).unwrap();
    destroy_database(destination).unwrap();
    std::fs::remove_dir(parent).unwrap();
}

#[test]
fn selected_destroy_is_idempotent_for_missing_and_removes_a_closed_database_file() {
    let path = temp_path("closed-file");
    destroy_database(&path).unwrap();

    let database = Database::create(&path).unwrap();
    drop(database);
    assert_database_present(&path);

    destroy_database(&path).unwrap();
    assert!(!path.exists());
    destroy_database(&path).unwrap();

    let replacement = Database::create(&path).unwrap();
    drop(replacement);
    destroy_database(&path).unwrap();
}

#[test]
fn selected_destroy_refuses_a_live_database_and_releases_the_failed_admission() {
    let path = temp_path("live-file");
    let database = Database::create(&path).unwrap();

    assert!(matches!(
        destroy_error(&path),
        StorageError::DatabaseBusy { .. }
    ));
    assert_database_present(&path);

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
#[test]
fn selected_destroy_refuses_symlink_and_hardlink_spellings_without_unlinking_them() {
    use std::os::unix::fs::symlink;

    let target = temp_path("linked-target");
    let symlink_path = temp_path("symlink");
    #[cfg(feature = "backend-redb")]
    let hardlink_path = temp_path("hardlink");
    let database = Database::create(&target).unwrap();
    drop(database);
    let before = snapshot(&target);
    symlink(&target, &symlink_path).unwrap();

    assert!(matches!(destroy_error(&symlink_path), StorageError::Io(_)));
    assert!(symlink_path
        .symlink_metadata()
        .unwrap()
        .file_type()
        .is_symlink());
    assert_database_present(&target);
    assert_eq!(snapshot(&target), before);

    // A directory cannot be hard linked.
    #[cfg(feature = "backend-redb")]
    {
        std::fs::hard_link(&target, &hardlink_path).unwrap();
        assert!(matches!(
            destroy_error(&target),
            StorageError::UnsupportedFile
        ));
        assert!(target.is_file());
        assert!(hardlink_path.is_file());
        std::fs::remove_file(hardlink_path).unwrap();
    }

    std::fs::remove_file(symlink_path).unwrap();
    destroy_database(target).unwrap();
}

#[cfg(unix)]
#[test]
fn selected_destroy_alias_of_a_live_database_reports_the_canonical_busy_identity() {
    use std::os::unix::fs::symlink;

    let target = temp_path("live-alias-target");
    let alias = temp_path("live-alias");
    let database = Database::create(&target).unwrap();
    symlink(&target, &alias).unwrap();

    let error = destroy_error(&alias);
    assert!(matches!(error, StorageError::DatabaseBusy { .. }));
    assert_database_present(&target);
    assert!(alias.symlink_metadata().unwrap().file_type().is_symlink());

    drop(database);
    std::fs::remove_file(alias).unwrap();
    destroy_database(target).unwrap();
}

#[cfg(unix)]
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
    let before = snapshot(&target);
    symlink(&outside, &alias).unwrap();

    assert!(matches!(
        destroy_error(alias.join("database.graxdb")),
        StorageError::Io(_)
    ));
    assert_database_present(&target);
    assert_eq!(snapshot(&target), before);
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

/// `path` with `suffix` appended to its text, which `Path::join` would normalise.
#[cfg(unix)]
fn spelled(path: &Path, suffix: &str) -> PathBuf {
    let mut text = path.as_os_str().to_owned();
    text.push(suffix);
    PathBuf::from(text)
}

/// A directory cannot be removed through a spelling that ends in `.` or `..`, so nothing may be
/// removed through one either. A database file has no such spelling: the path lookup fails.
#[cfg(unix)]
#[test]
fn selected_destroy_refuses_dot_suffixed_spellings_without_removing_anything() {
    let parent = temp_path("dot-suffix");
    let target = parent.join("database");
    std::fs::create_dir(&parent).unwrap();
    drop(Database::create(&target).unwrap());
    // Gives `..` something to climb out of; a database file cannot hold one.
    #[cfg(feature = "backend-rocksdb")]
    std::fs::create_dir(target.join("inner")).unwrap();
    let before = snapshot(&target);

    for suffix in ["/.", "/./", "/inner/.."] {
        let error = destroy_error(spelled(&target, suffix));
        assert!(matches!(error, StorageError::Io(_)), "{suffix}: {error:?}");
        assert_eq!(snapshot(&target), before, "{suffix}");
    }

    #[cfg(feature = "backend-rocksdb")]
    std::fs::remove_dir(target.join("inner")).unwrap();
    destroy_database(&target).unwrap();
    std::fs::remove_dir(parent).unwrap();
}

/// A trailing slash names a directory, so it removes a store and is refused for a database file.
#[cfg(unix)]
#[test]
fn selected_destroy_with_a_trailing_slash_follows_the_database_shape() {
    let target = temp_path("trailing-slash");
    drop(Database::create(&target).unwrap());

    #[cfg(feature = "backend-redb")]
    {
        let before = snapshot(&target);
        let error = destroy_error(spelled(&target, "/"));
        assert!(matches!(error, StorageError::Io(_)), "{error:?}");
        assert_eq!(snapshot(&target), before);
        destroy_database(&target).unwrap();
    }
    #[cfg(feature = "backend-rocksdb")]
    destroy_database(spelled(&target, "/")).unwrap();
    assert!(!target.exists());
}

/// The working directory belongs to the process, so a child makes each call.
#[cfg(all(unix, feature = "backend-rocksdb"))]
#[test]
fn selected_destroy_refuses_the_current_directory_without_removing_anything() {
    const SPELLING: &str = "GRAX_DESTROY_SPELLING";
    const REFUSED: i32 = 17;
    if let Some(spelling) = std::env::var_os(SPELLING) {
        let refused = matches!(destroy_database(spelling), Err(StorageError::Io(_)));
        std::process::exit(if refused { REFUSED } else { 1 });
    }

    let parent = temp_path("current-directory");
    let target = parent.join("database");
    let inner = target.join("inner");
    std::fs::create_dir(&parent).unwrap();
    drop(Database::create(&target).unwrap());
    std::fs::create_dir(&inner).unwrap();
    let before = snapshot(&target);

    for (directory, spelling) in [(&target, "."), (&target, "./"), (&inner, "..")] {
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "selected_destroy_refuses_the_current_directory_without_removing_anything",
            ])
            .env(SPELLING, spelling)
            .current_dir(directory)
            .status()
            .unwrap();
        assert_eq!(status.code(), Some(REFUSED), "{spelling}");
        assert_eq!(snapshot(&target), before, "{spelling}");
    }

    std::fs::remove_dir(inner).unwrap();
    destroy_database(&target).unwrap();
    std::fs::remove_dir(parent).unwrap();
}

#[cfg(unix)]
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
    let before = snapshot(&target);

    std::fs::set_permissions(&parent, std::fs::Permissions::from_mode(0o500)).unwrap();
    // Fails closed rather than skipping: a process that ignores file modes (root) cannot run
    // this test.
    if std::fs::File::create(parent.join("probe")).is_ok() {
        std::fs::set_permissions(&parent, std::fs::Permissions::from_mode(0o700)).unwrap();
        std::fs::remove_dir_all(&parent).unwrap();
        panic!("file modes are not enforced for this process; run the test as a non-root user");
    }
    let result = destroy_database(&target);
    std::fs::set_permissions(&parent, std::fs::Permissions::from_mode(0o700)).unwrap();

    assert!(matches!(result, Err(StorageError::Io(_))), "{result:?}");
    assert_database_present(&target);
    assert_eq!(snapshot(&target), before);
    assert_eq!(std::fs::read(&sibling).unwrap(), b"ordinary");

    destroy_database(&target).unwrap();
    assert!(!target.exists());
    std::fs::remove_file(sibling).unwrap();
    std::fs::remove_dir(parent).unwrap();
}
