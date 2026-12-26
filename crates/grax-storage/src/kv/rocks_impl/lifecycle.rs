//! RocksDB database lifecycle: a database is a directory the engine owns. No ownership token or
//! marker file is involved; destroying proves the directory is a complete store by its own
//! column-family list and then removes only what the engine recognises as its own.

use std::path::Path;

use crate::kv::identity::{refuse_existing_target, reject_foreign_shape, EngineIdentity};
use crate::kv::lifecycle::{
    measure_target_physical_bytes, path_traverses_symlink, resolve_portable_target,
    ClosedSourceGuard, DatabaseCopyAttempt, DatabaseLifecycle, DatabaseTarget, DatabaseTargetKind,
    PayloadStep,
};
use crate::StorageError;

use super::definitions::{destroy_native, is_complete_family_set, listed_families};
use super::status::{engine_status, Site};

pub(crate) struct RocksDatabaseLifecycle;

impl DatabaseLifecycle for RocksDatabaseLifecycle {
    const ENGINE: EngineIdentity = EngineIdentity::RocksDb;

    fn resolve_target(path: &Path) -> Result<DatabaseTarget, StorageError> {
        resolve_portable_target(path)
    }

    fn validate_create(target: &DatabaseTarget) -> Result<(), StorageError> {
        match target {
            DatabaseTarget::Missing { .. } => Ok(()),
            _ => Err(refuse_existing_target(target, Self::ENGINE)),
        }
    }

    fn validate_open(target: &DatabaseTarget) -> Result<(), StorageError> {
        reject_foreign_shape(target, Self::ENGINE)?;
        match target {
            DatabaseTarget::ExistingDirectory { .. } => Ok(()),
            DatabaseTarget::Missing { .. } => Err(StorageError::Io(format!(
                "database directory does not exist: {}",
                target.path().display()
            ))),
            _ => Err(StorageError::Io(format!(
                "database target is not a directory: {}",
                target.path().display()
            ))),
        }
    }

    fn accepts_existing_target_kind(kind: DatabaseTargetKind) -> bool {
        kind == DatabaseTargetKind::Directory
    }

    fn admit_closed_source(source: &DatabaseTarget) -> Result<ClosedSourceGuard, StorageError> {
        match source {
            DatabaseTarget::ExistingDirectory { .. } => ClosedSourceGuard::acquire(source, "LOCK"),
            _ => Err(StorageError::Io(format!(
                "copy source is not a directory database: {}",
                source.path().display()
            ))),
        }
    }

    fn validate_copy_source(
        source: &DatabaseTarget,
        guard: &ClosedSourceGuard,
    ) -> Result<(), StorageError> {
        #[cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android"))]
        {
            let path = source.path();
            super::copy_inventory::require_owned_files(path, guard)?;
            let site = Site::ManifestListing {
                shape_recognised: true,
                path,
            };
            let listed = listed_families(path).map_err(|error| engine_status(&error, site))?;
            if !is_complete_family_set(&listed) {
                return Err(StorageError::Io(format!(
                    "copy source column families are not exactly the Grax set: {}",
                    path.display()
                )));
            }
            Ok(())
        }
        #[cfg(not(any(target_vendor = "apple", target_os = "linux", target_os = "android")))]
        {
            let _ = guard;
            Err(copy_unsupported(source.path()))
        }
    }

    fn create_copy_attempt(
        destination: &DatabaseTarget,
    ) -> Result<DatabaseCopyAttempt, StorageError> {
        DatabaseCopyAttempt::create_store(destination.lock_identity())
    }

    fn copy_closed(
        source: &DatabaseTarget,
        guard: &ClosedSourceGuard,
        attempt: &mut DatabaseCopyAttempt,
        before_entry: &mut dyn FnMut(&Path) -> Result<(), StorageError>,
        step: &mut dyn FnMut(PayloadStep, &Path) -> std::io::Result<()>,
    ) -> Result<(), StorageError> {
        #[cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android"))]
        {
            let staging = attempt.staging_directory()?;
            super::copy_files::copy_owned_files(source.path(), guard, staging, before_entry, step)
        }
        #[cfg(not(any(target_vendor = "apple", target_os = "linux", target_os = "android")))]
        {
            let _ = (guard, attempt, before_entry, step);
            Err(copy_unsupported(source.path()))
        }
    }

    fn checkpoint_name_allowed(name: &str) -> bool {
        #[cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android"))]
        {
            super::copy_inventory::owned_name(name)
        }
        #[cfg(not(any(target_vendor = "apple", target_os = "linux", target_os = "android")))]
        {
            let _ = name;
            false
        }
    }

    fn destroy(target: &DatabaseTarget) -> Result<(), StorageError> {
        if path_traverses_symlink(target.path())? {
            return Err(StorageError::Io(format!(
                "refusing to destroy database through symlink {}",
                target.path().display()
            )));
        }
        match target {
            DatabaseTarget::Missing { .. } => Ok(()),
            DatabaseTarget::ExistingDirectory { .. } => destroy_complete_store(target.path()),
            _ => Err(StorageError::Io(format!(
                "database target is not a directory: {}",
                target.path().display()
            ))),
        }
    }

    fn physical_bytes(target: &DatabaseTarget) -> Result<u64, StorageError> {
        measure_target_physical_bytes(target)
    }
}

/// A directory database is copied only where the copy can be anchored. Refusing creates no
/// destination.
#[cfg(not(any(target_vendor = "apple", target_os = "linux", target_os = "android")))]
fn copy_unsupported(path: &Path) -> StorageError {
    StorageError::Io(format!(
        "copying a directory database is not supported: {}",
        path.display()
    ))
}

/// Destroys the store at `path` only if its column-family list is exactly the Grax set. The
/// engine's own destroy takes the store's `LOCK` and removes only files it recognises, and the
/// directory is then removed without recursion, so a file the engine does not own is never
/// deleted.
///
/// On Unix a removal that would be stopped part way is refused before anything is removed; see
/// [`require_removable`]. Those checks do not see everything that can stop a removal, so the
/// removal still reports what it left behind.
///
/// The list is read before the engine takes its lock, and both act on the path, not on a handle to
/// the directory that was checked. The path must therefore keep naming the same directory for the
/// duration of the call: a process that can swap the path in that window already controls its
/// parent.
fn destroy_complete_store(path: &Path) -> Result<(), StorageError> {
    destroy_complete_store_with(path, read_removal_facts)
}

/// [`destroy_complete_store`] with the reader of the removal facts, so a test can supply them.
fn destroy_complete_store_with(
    path: &Path,
    read_facts: impl FnOnce(&Path) -> Result<RemovalFacts, StorageError>,
) -> Result<(), StorageError> {
    let listed = listed_families(path).map_err(|error| {
        match engine_status(&error, Site::Destroy(path)) {
            StorageError::Io(_) => StorageError::Io(format!(
                "refusing to destroy a directory that is not a Grax store: {}",
                path.display()
            )),
            classified => classified,
        }
    })?;
    if !is_complete_family_set(&listed) {
        return Err(StorageError::Io(format!(
            "refusing to destroy a directory whose column families are not exactly the Grax set: {}",
            path.display()
        )));
    }
    #[cfg(unix)]
    require_removable(path, read_facts)?;
    #[cfg(not(unix))]
    let _ = read_facts;
    destroy_native(path).map_err(|error| engine_status(&error, Site::Destroy(path)))?;
    match std::fs::remove_dir(path) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(StorageError::Io(format!(
            "store files were removed but the directory holds files the engine does not own: {}: {error}",
            path.display()
        ))),
    }
}

/// What decides, besides write access, whether the store's directory can be removed.
#[derive(Clone, Copy, Debug, Default)]
#[cfg_attr(not(unix), allow(dead_code))]
struct RemovalFacts {
    mount_point: bool,
    parent_sticky: bool,
    euid: u32,
    store_uid: u32,
    parent_uid: u32,
    overrides_sticky: bool,
}

impl RemovalFacts {
    /// In a sticky directory only the entry's owner, the directory's owner or a privileged process
    /// removes an entry.
    #[cfg_attr(not(unix), allow(dead_code))]
    fn sticky_blocks_removal(&self) -> bool {
        self.parent_sticky
            && self.euid != self.store_uid
            && self.euid != self.parent_uid
            && !self.overrides_sticky
    }
}

/// The directory that holds `store`'s entry. A bare relative name has an empty parent, which the
/// system calls do not accept.
#[cfg(unix)]
fn removal_parent(store: &Path) -> &Path {
    match store.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent,
        _ => Path::new("."),
    }
}

#[cfg(unix)]
fn read_removal_facts(store: &Path) -> Result<RemovalFacts, StorageError> {
    use std::os::unix::fs::MetadataExt;

    let unread = |path: &Path, error: std::io::Error| {
        StorageError::Io(format!(
            "cannot destroy {}: cannot check {}: {error}",
            store.display(),
            path.display()
        ))
    };
    let parent = removal_parent(store);
    let own = std::fs::symlink_metadata(store).map_err(|error| unread(store, error))?;
    let holder = std::fs::symlink_metadata(parent).map_err(|error| unread(parent, error))?;
    let euid = rustix::process::geteuid();
    // The capability, not the user id, overrides sticky on Linux: root in a container may lack it.
    // A set that cannot be read counts as not holding it.
    #[cfg(any(target_os = "linux", target_os = "android"))]
    let overrides_sticky = rustix::thread::capabilities(None).is_ok_and(|sets| {
        sets.effective
            .contains(rustix::thread::CapabilitySet::FOWNER)
    });
    #[cfg(not(any(target_os = "linux", target_os = "android")))]
    let overrides_sticky = euid.is_root();
    Ok(RemovalFacts {
        mount_point: is_mount_point(store).map_err(|error| unread(store, error))?,
        parent_sticky: holder.mode() & 0o1000 != 0,
        euid: euid.as_raw(),
        store_uid: own.uid(),
        parent_uid: holder.uid(),
        overrides_sticky,
    })
}

#[cfg(not(unix))]
fn read_removal_facts(_: &Path) -> Result<RemovalFacts, StorageError> {
    Ok(RemovalFacts::default())
}

/// Whether the directory at `store` is the root of a mount.
#[cfg(unix)]
fn is_mount_point(store: &Path) -> std::io::Result<bool> {
    use std::os::unix::fs::MetadataExt;

    // Linux 5.8 and later answer directly, a bind mount from the same filesystem included. The
    // answer is used alone: a btrfs subvolume has its own device id and is not a mount.
    #[cfg(any(target_os = "linux", target_os = "android"))]
    {
        use rustix::fs::{statx, AtFlags, StatxAttributes, StatxFlags, CWD};

        match statx(CWD, store, AtFlags::SYMLINK_NOFOLLOW, StatxFlags::empty()) {
            Ok(status)
                if status
                    .stx_attributes_mask
                    .contains(StatxAttributes::MOUNT_ROOT) =>
            {
                return Ok(status.stx_attributes.contains(StatxAttributes::MOUNT_ROOT));
            }
            Ok(_) | Err(rustix::io::Errno::NOSYS) => {}
            Err(error) => return Err(error.into()),
        }
    }
    // Otherwise a mount shows as another device than the directory above, or, at the filesystem
    // root, as being its own parent.
    let own = std::fs::symlink_metadata(store)?;
    let above = std::fs::symlink_metadata(store.join(".."))?;
    Ok(own.dev() != above.dev() || own.ino() == above.ino())
}

/// Removing a store unlinks files in its directory and then the directory from its parent, so both
/// must be writable and searchable for the process's effective ids, and the path must be one that
/// the system can remove a directory by. A directory that is a mount point cannot be removed, nor
/// can an entry of a sticky parent by a process that neither owns it or the parent nor overrides
/// the bit.
///
/// The answer is advisory: a mount, mode or owner can change afterwards. The effective user id
/// stands for the filesystem user id. In a user namespace the capability that overrides sticky
/// does not reach an owner the namespace does not map, and that case is not refused. A network
/// filesystem may decide differently on the server. Without the direct answer (Linux before 5.8,
/// and other systems) a bind mount from the same filesystem is not seen. Before Linux 5.8 a btrfs
/// subvolume is also refused as a mount point.
#[cfg(unix)]
fn require_removable(
    store: &Path,
    read_facts: impl FnOnce(&Path) -> Result<RemovalFacts, StorageError>,
) -> Result<(), StorageError> {
    use rustix::fs::{accessat, Access, AtFlags, CWD};

    // A directory cannot be removed by a path ending in `.` or `..`. `Path::components` drops a
    // trailing `.`, so the text is read directly.
    let mut spelled = store.as_os_str().as_encoded_bytes();
    while let Some(shorter) = spelled.strip_suffix(b"/") {
        spelled = shorter;
    }
    if matches!(
        spelled.rsplit(|byte| *byte == b'/').next(),
        Some(b"." | b"..")
    ) {
        return Err(StorageError::Io(format!(
            "cannot destroy {}: a path ending in `.` or `..` cannot be removed, name the directory",
            store.display()
        )));
    }

    let parent = removal_parent(store);
    for directory in [parent, store] {
        accessat(
            CWD,
            directory,
            Access::WRITE_OK | Access::EXEC_OK,
            AtFlags::EACCESS,
        )
        .map_err(|error| {
            StorageError::Io(format!(
                "cannot destroy {}: no write access to {}: {}",
                store.display(),
                directory.display(),
                std::io::Error::from(error)
            ))
        })?;
    }

    let facts = read_facts(store)?;
    if facts.mount_point {
        return Err(StorageError::Io(format!(
            "cannot destroy {}: it is a mount point",
            store.display()
        )));
    }
    if facts.sticky_blocks_removal() {
        return Err(StorageError::Io(format!(
            "cannot destroy {}: {} has the sticky bit and this user owns neither it nor the store",
            store.display(),
            parent.display()
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::super::definitions::open_or_create_native;
    use super::super::scratch::{fabricate_store, tree_contents, ScratchDir};
    use super::*;
    use crate::kv::identity::rejection_support::{
        assert_rejected_open_is_inert, assert_reopens_with_id, assert_shape_migration_required,
        assert_target_exists, tree_bytes, REDB_HEADER,
    };
    use crate::kv::identity::{
        shaped_engine, CompatibilityMismatch, DetectedIdentity, IntendedIdentity, LayoutFinding,
        RecordedEngine,
    };
    use crate::kv::owner::DatabaseOwner;
    use crate::kv::rocks_impl::RocksDatabaseOwner;
    use crate::lock::PathLock;
    use crate::Database;

    fn resolve(path: &Path) -> DatabaseTarget {
        RocksDatabaseLifecycle::resolve_target(path).unwrap()
    }

    fn expect_err<T>(result: Result<T, StorageError>) -> StorageError {
        match result {
            Ok(_) => panic!("expected an error"),
            Err(error) => error,
        }
    }

    #[test]
    fn existing_kind_acceptance_is_directory_only() {
        assert!(RocksDatabaseLifecycle::accepts_existing_target_kind(
            DatabaseTargetKind::Directory
        ));
        assert!(!RocksDatabaseLifecycle::accepts_existing_target_kind(
            DatabaseTargetKind::File
        ));
        assert!(!RocksDatabaseLifecycle::accepts_existing_target_kind(
            DatabaseTargetKind::Other
        ));
    }

    #[test]
    fn resolve_validate_create_and_open_by_kind() {
        let dir = ScratchDir::new();
        let file = dir.root().join("file");
        std::fs::write(&file, b"x").unwrap();

        let missing = resolve(&dir.store());
        assert_eq!(missing.kind(), None);
        assert!(RocksDatabaseLifecycle::validate_create(&missing).is_ok());
        assert!(RocksDatabaseLifecycle::validate_open(&missing).is_err());

        let directory = resolve(dir.root());
        assert_eq!(directory.kind(), Some(DatabaseTargetKind::Directory));
        assert!(matches!(
            RocksDatabaseLifecycle::validate_create(&directory),
            Err(StorageError::TargetExists { .. })
        ));
        assert!(RocksDatabaseLifecycle::validate_open(&directory).is_ok());

        let file = resolve(&file);
        assert_eq!(file.kind(), Some(DatabaseTargetKind::File));
        assert!(matches!(
            RocksDatabaseLifecycle::validate_create(&file),
            Err(StorageError::TargetExists { .. })
        ));
        assert!(RocksDatabaseLifecycle::validate_open(&file).is_err());
    }

    #[test]
    fn create_refuses_every_existing_target_with_the_typed_identity() {
        let dir = ScratchDir::new();
        let rocks = EngineIdentity::RocksDb;
        let directory = DatabaseTargetKind::Directory;

        let missing = resolve(&dir.store());
        assert!(RocksDatabaseLifecycle::validate_create(&missing).is_ok());

        let store = dir.root().join("complete-store");
        drop(open_or_create_native(&store).unwrap());
        let empty = dir.root().join("empty-directory");
        std::fs::create_dir(&empty).unwrap();
        let unmarked = dir.root().join("directory-without-current");
        std::fs::create_dir(&unmarked).unwrap();
        std::fs::write(unmarked.join("LOCK"), b"").unwrap();
        std::fs::write(unmarked.join("MANIFEST-000001"), b"manifest").unwrap();
        let garbage = dir.root().join("garbage");
        std::fs::write(&garbage, b"not a database").unwrap();
        let redb_file = dir.root().join("redb-file");
        std::fs::write(&redb_file, REDB_HEADER).unwrap();
        let before = tree_bytes(dir.root());

        let refused = |path: &std::path::Path| {
            RocksDatabaseLifecycle::validate_create(&resolve(path)).unwrap_err()
        };
        assert_target_exists(
            &refused(&store),
            rocks,
            directory,
            RecordedEngine::FromShape(rocks),
        );
        assert_target_exists(&refused(&empty), rocks, directory, RecordedEngine::NotRead);
        assert_target_exists(
            &refused(&unmarked),
            rocks,
            directory,
            RecordedEngine::NotRead,
        );
        assert_target_exists(
            &refused(&garbage),
            rocks,
            DatabaseTargetKind::File,
            RecordedEngine::NotRead,
        );
        assert_shape_migration_required(
            &refused(&redb_file),
            rocks,
            DatabaseTargetKind::File,
            EngineIdentity::Redb,
        );

        assert_eq!(tree_bytes(dir.root()), before);

        // A FIFO is refused too and is never opened (opening one for reading would block).
        #[cfg(unix)]
        {
            use std::os::unix::fs::FileTypeExt;

            let fifo = dir.root().join("fifo");
            assert!(std::process::Command::new("mkfifo")
                .arg(&fifo)
                .status()
                .unwrap()
                .success());
            assert_target_exists(
                &refused(&fifo),
                rocks,
                DatabaseTargetKind::Other,
                RecordedEngine::NotRead,
            );
            assert!(std::fs::symlink_metadata(&fifo)
                .unwrap()
                .file_type()
                .is_fifo());
        }
    }

    #[test]
    fn destroy_removes_a_complete_store_and_its_directory() {
        let dir = ScratchDir::new();
        drop(open_or_create_native(&dir.store()).unwrap());
        RocksDatabaseLifecycle::destroy(&resolve(&dir.store())).unwrap();
        assert!(!dir.store().exists());
        assert!(tree_contents(dir.root()).is_empty());
    }

    #[test]
    fn destroy_of_a_missing_target_succeeds() {
        let dir = ScratchDir::new();
        RocksDatabaseLifecycle::destroy(&resolve(&dir.store())).unwrap();
    }

    #[test]
    fn destroy_refuses_a_file_target() {
        let dir = ScratchDir::new();
        let file = dir.root().join("file");
        std::fs::write(&file, b"x").unwrap();
        assert!(RocksDatabaseLifecycle::destroy(&resolve(&file)).is_err());
        assert_eq!(std::fs::read(&file).unwrap(), b"x");
    }

    #[test]
    fn destroy_refuses_what_is_not_a_complete_store() {
        let dir = ScratchDir::new();
        let empty = dir.root().join("empty");
        std::fs::create_dir(&empty).unwrap();
        let short = dir.root().join("one-family-missing");
        fabricate_store(&short, Some("nodes"), None);
        let extra = dir.root().join("one-extra-family");
        fabricate_store(&extra, None, Some("extra"));

        let before = tree_contents(dir.root());
        for path in [&empty, &short, &extra] {
            let error = expect_err(RocksDatabaseLifecycle::destroy(&resolve(path)));
            assert!(
                matches!(&error, StorageError::Io(text) if text.starts_with("refusing to destroy")),
                "{error:?}"
            );
        }
        assert_eq!(tree_contents(dir.root()), before);
    }

    #[cfg(unix)]
    #[test]
    fn destroy_without_write_access_removes_nothing() {
        use std::os::unix::fs::PermissionsExt;

        let set_mode = |path: &Path, mode: u32| {
            std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap();
        };
        let dir = ScratchDir::new();
        let parent = dir.root().join("parent");
        std::fs::create_dir(&parent).unwrap();
        let store = parent.join("store");
        drop(open_or_create_native(&store).unwrap());
        let before = tree_contents(dir.root());

        for locked in [&parent, &store] {
            set_mode(locked, 0o500);
            // Fails closed rather than skipping: a process that ignores file modes (root) cannot
            // run this test.
            let enforced = std::fs::File::create(locked.join("probe")).is_err();
            let result = RocksDatabaseLifecycle::destroy(&resolve(&store));
            set_mode(locked, 0o700);
            assert!(enforced, "file modes are not enforced for this process");

            let error = expect_err(result);
            assert!(
                matches!(&error, StorageError::Io(text) if text.starts_with("cannot destroy")),
                "{error:?}"
            );
            assert_eq!(tree_contents(dir.root()), before);
        }

        RocksDatabaseLifecycle::destroy(&resolve(&store)).unwrap();
        assert!(!store.exists());
    }

    #[cfg(unix)]
    #[test]
    fn removal_access_reads_an_empty_parent_as_the_current_directory() {
        // The test's working directory is the package root, which holds `src`.
        require_removable(Path::new("src"), read_removal_facts).unwrap();
    }

    /// Runs `destroy` over a real store with supplied facts and expects exactly `refusal`, with
    /// nothing removed.
    #[cfg(unix)]
    fn assert_refused_with(
        dir: &ScratchDir,
        facts: Result<RemovalFacts, StorageError>,
        refusal: &str,
    ) {
        let before = tree_contents(dir.root());
        let error = expect_err(destroy_complete_store_with(&dir.store(), |_| facts));
        assert!(
            matches!(&error, StorageError::Io(text) if text == refusal),
            "{error:?}"
        );
        assert_eq!(tree_contents(dir.root()), before);
    }

    #[cfg(unix)]
    #[test]
    fn destroy_of_a_mount_point_removes_nothing() {
        let dir = ScratchDir::new();
        drop(open_or_create_native(&dir.store()).unwrap());
        let facts = RemovalFacts {
            mount_point: true,
            ..RemovalFacts::default()
        };
        let refusal = format!(
            "cannot destroy {}: it is a mount point",
            dir.store().display()
        );
        assert_refused_with(&dir, Ok(facts), &refusal);
    }

    #[cfg(unix)]
    #[test]
    fn destroy_blocked_by_a_sticky_parent_removes_nothing() {
        let dir = ScratchDir::new();
        drop(open_or_create_native(&dir.store()).unwrap());
        let facts = RemovalFacts {
            parent_sticky: true,
            euid: 1,
            store_uid: 2,
            parent_uid: 3,
            ..RemovalFacts::default()
        };
        let refusal = format!(
            "cannot destroy {}: {} has the sticky bit and this user owns neither it nor the store",
            dir.store().display(),
            dir.root().display()
        );
        assert_refused_with(&dir, Ok(facts), &refusal);
    }

    #[cfg(unix)]
    #[test]
    fn destroy_with_an_unread_removal_fact_removes_nothing() {
        let dir = ScratchDir::new();
        drop(open_or_create_native(&dir.store()).unwrap());
        let unread = StorageError::Io("unread".to_owned());
        assert_refused_with(&dir, Err(unread), "unread");

        let missing = dir.root().join("missing");
        let error = expect_err(read_removal_facts(&missing));
        let start = format!("cannot destroy {0}: cannot check {0}: ", missing.display());
        assert!(
            matches!(&error, StorageError::Io(text) if text.starts_with(&start)),
            "{error:?}"
        );
    }

    #[test]
    fn sticky_blocks_only_a_user_who_owns_neither_and_cannot_override() {
        let blocked = RemovalFacts {
            parent_sticky: true,
            euid: 1,
            store_uid: 2,
            parent_uid: 3,
            ..RemovalFacts::default()
        };
        assert!(blocked.sticky_blocks_removal());
        for allowed in [
            RemovalFacts {
                parent_sticky: false,
                ..blocked
            },
            RemovalFacts {
                store_uid: 1,
                ..blocked
            },
            RemovalFacts {
                parent_uid: 1,
                ..blocked
            },
            RemovalFacts {
                overrides_sticky: true,
                ..blocked
            },
        ] {
            assert!(!allowed.sticky_blocks_removal(), "{allowed:?}");
        }
    }

    #[cfg(unix)]
    #[test]
    fn the_reader_tells_a_mounted_directory_from_an_ordinary_one() {
        #[cfg(any(target_os = "linux", target_os = "android"))]
        let kernel_filesystem = "/proc";
        #[cfg(not(any(target_os = "linux", target_os = "android")))]
        let kernel_filesystem = "/dev";

        for mounted in ["/", kernel_filesystem] {
            let facts = read_removal_facts(Path::new(mounted)).unwrap();
            assert!(facts.mount_point, "{mounted}");
        }
        let dir = ScratchDir::new();
        std::fs::create_dir(dir.store()).unwrap();
        assert!(!read_removal_facts(&dir.store()).unwrap().mount_point);
    }

    #[cfg(unix)]
    #[test]
    fn destroy_removes_an_owned_store_from_an_owned_sticky_parent() {
        use std::os::unix::fs::PermissionsExt;

        let dir = ScratchDir::new();
        drop(open_or_create_native(&dir.store()).unwrap());
        std::fs::set_permissions(dir.root(), std::fs::Permissions::from_mode(0o1700)).unwrap();
        let facts = read_removal_facts(&dir.store()).unwrap();
        assert!(facts.parent_sticky);
        assert_eq!(
            (facts.store_uid, facts.parent_uid),
            (facts.euid, facts.euid)
        );

        RocksDatabaseLifecycle::destroy(&resolve(&dir.store())).unwrap();
        assert!(!dir.store().exists());
    }

    /// The parent here is `/tmp` itself: sticky and another user's, so only owning the store
    /// permits the removal. Fails closed for a process that owns `/tmp`.
    #[cfg(unix)]
    #[test]
    fn destroy_removes_an_owned_store_directly_under_the_shared_temporary_directory() {
        struct Remove(std::path::PathBuf);
        impl Drop for Remove {
            fn drop(&mut self) {
                let _ = std::fs::remove_dir_all(&self.0);
            }
        }

        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let store = Path::new("/tmp")
            .canonicalize()
            .unwrap()
            .join(format!("grax-rocks-shared-{}-{nanos}", std::process::id()));
        assert!(!store.exists());
        let _remove = Remove(store.clone());
        drop(open_or_create_native(&store).unwrap());

        let facts = read_removal_facts(&store).unwrap();
        assert!(facts.parent_sticky);
        assert_eq!(facts.store_uid, facts.euid);
        assert_ne!(facts.parent_uid, facts.euid);

        crate::destroy_database(&store).unwrap();
        assert!(!store.exists());
    }

    #[test]
    fn destroy_of_a_live_store_is_refused_and_the_store_survives() {
        let dir = ScratchDir::new();
        let owner = RocksDatabaseOwner::create(&resolve(&dir.store()), 0).unwrap();
        let target = resolve(&dir.store());
        let error = expect_err(RocksDatabaseLifecycle::destroy(&target));
        assert!(
            matches!(&error, StorageError::DatabaseBusy { path } if path == target.path()),
            "{error:?}"
        );
        drop(owner);
        assert!(RocksDatabaseOwner::open(&resolve(&dir.store()), 0).is_ok());
    }

    #[test]
    fn fixture_cleanup_shape_removes_store_then_sandbox() {
        let sandbox = ScratchDir::new();
        let store = sandbox.root().join("database.graxdb");
        drop(RocksDatabaseOwner::create(&resolve(&store), 0).unwrap());

        let target = resolve(&store);
        let lock = PathLock::acquire(&target).unwrap();
        RocksDatabaseLifecycle::destroy(&target).unwrap();
        drop(lock);
        std::fs::remove_dir(sandbox.root()).unwrap();
        assert!(!sandbox.root().exists());
    }

    #[test]
    fn physical_bytes_sums_the_stores_regular_files() {
        let dir = ScratchDir::new();
        drop(open_or_create_native(&dir.store()).unwrap());
        let expected: u64 = std::fs::read_dir(dir.store())
            .unwrap()
            .map(|entry| entry.unwrap().metadata().unwrap())
            .inspect(|metadata| assert!(metadata.is_file()))
            .map(|metadata| metadata.len())
            .sum();
        assert!(expected > 0);
        assert_eq!(
            RocksDatabaseLifecycle::physical_bytes(&resolve(&dir.store())).unwrap(),
            expected
        );
    }

    #[test]
    fn the_adapter_copies_a_closed_store_and_a_consumed_attempt_has_nowhere_to_copy() {
        let dir = ScratchDir::new();
        drop(open_or_create_native(&dir.store()).unwrap());
        let destination = dir.root().join("copy");
        let before = tree_contents(dir.root());

        #[cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android"))]
        {
            let source = resolve(&dir.store());
            let guard = ClosedSourceGuard::acquire(&source, "LOCK").unwrap();
            RocksDatabaseLifecycle::validate_copy_source(&source, &guard).unwrap();
            let copy = |attempt: &mut DatabaseCopyAttempt| {
                RocksDatabaseLifecycle::copy_closed(
                    &source,
                    &guard,
                    attempt,
                    &mut |_| Ok(()),
                    &mut |_, _| Ok(()),
                )
            };
            assert!(copy(&mut DatabaseCopyAttempt::Directory { ownership: None }).is_err());
            let target = resolve(&destination);
            let mut attempt = RocksDatabaseLifecycle::create_copy_attempt(&target).unwrap();
            copy(&mut attempt).unwrap();
            attempt.cleanup().unwrap();
        }

        assert!(!destination.exists());
        assert_eq!(tree_contents(dir.root()), before);
    }

    fn open_error(path: &Path) -> StorageError {
        match Database::open(path) {
            Ok(_) => panic!("open must be rejected"),
            Err(error) => error,
        }
    }

    #[test]
    fn a_file_with_the_redb_header_is_rejected_at_open_with_the_typed_identity_and_left_unchanged()
    {
        let dir = ScratchDir::new();
        let path = dir.store();
        std::fs::write(&path, REDB_HEADER).unwrap();

        assert_rejected_open_is_inert(&path, tree_bytes, |error| {
            assert_eq!(error.code(), grax_core::ErrorCode::MigrationRequired);
            match error {
                StorageError::MigrationRequired {
                    found,
                    expected,
                    compatibility,
                } => {
                    assert_eq!((*found, *expected), (0, 5));
                    assert_eq!(
                        **compatibility,
                        CompatibilityMismatch {
                            intended: IntendedIdentity {
                                engine: EngineIdentity::RocksDb,
                                schema: 5,
                            },
                            detected: DetectedIdentity {
                                target_kind: Some(DatabaseTargetKind::File),
                                engine: RecordedEngine::FromShape(EngineIdentity::Redb),
                                schema: None,
                                layout: LayoutFinding::NotInspected,
                            },
                        }
                    );
                }
                other => panic!("unexpected error {other:?}"),
            }
        });

        // The test, never Grax, removes the file; a real store then takes its place.
        std::fs::remove_file(&path).unwrap();
        let id = Database::create(&path).unwrap().database_id();
        assert_reopens_with_id(&path, id);
    }

    #[test]
    fn unclaimed_targets_keep_their_untyped_open_refusals() {
        let dir = ScratchDir::new();
        let garbage = dir.root().join("garbage");
        std::fs::write(&garbage, b"not a database").unwrap();
        let empty = dir.root().join("empty");
        std::fs::create_dir(&empty).unwrap();
        let before = tree_bytes(dir.root());

        let error = open_error(&garbage);
        assert!(
            matches!(&error, StorageError::Io(text) if text.starts_with("database target is not a directory")),
            "{error:?}"
        );
        let error = open_error(&empty);
        assert!(
            matches!(&error, StorageError::Io(text) if text.starts_with("not a Grax column-family store")),
            "{error:?}"
        );
        assert_eq!(tree_bytes(dir.root()), before);
    }

    #[test]
    fn a_created_store_is_recognised_by_its_marker_and_admitted() {
        let dir = ScratchDir::new();
        drop(Database::create(dir.store()).unwrap());

        assert!(dir.store().join("CURRENT").is_file());
        let target = resolve(&dir.store());
        assert_eq!(shaped_engine(&target), Some(EngineIdentity::RocksDb));
        RocksDatabaseLifecycle::validate_open(&target).unwrap();
    }
}
