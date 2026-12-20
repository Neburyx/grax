//! Online backup of a live store. The engine's checkpoint is taken into a child of a pinned,
//! private staging directory, locked as this call's own, moved up beside the staging lock and
//! published like a copy.
//!
//! The child is touched only under a lock this call created itself. A lock that cannot be
//! established that way, or any mismatch of identity, keeps the staging directory and removes
//! nothing from it. Only a staging directory with no child of the checkpoint is removed.

#[cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android"))]
pub(crate) use anchored::backup_store;

#[cfg(not(any(target_vendor = "apple", target_os = "linux", target_os = "android")))]
pub(crate) fn backup_store<O, L>(
    _owner: &O,
    _source: &std::path::Path,
    _destination: &std::path::Path,
    _lane: impl FnOnce() -> Result<(L, u64), crate::StorageError>,
) -> Result<u64, crate::StorageError> {
    Err(crate::StorageError::Io(
        "safe anchored directory copy is unavailable on this platform".to_owned(),
    ))
}

#[cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android"))]
mod anchored {
    use std::fs::File;
    use std::os::fd::{AsFd, OwnedFd};
    use std::path::Path;

    use rustix::fs::{
        fcntl_lock, fstat, openat, renameat_with, statat, unlinkat, AtFlags, Dir, FileType,
        FlockOperation, Mode, OFlags, RenameFlags, Stat,
    };
    use rustix::io::Errno;

    use crate::kv::lifecycle::{
        copy_failure_with_cleanup, copy_io_error, directory_flags, ensure_lock_shape,
        path_traverses_symlink, remove_open_directory_contents, retained_or_unknown, unverified,
        validate_locked_copy_target, validate_owned_directory, widen_identity, DatabaseCopyAttempt,
        DatabaseLifecycle, DatabaseTarget, OwnedDirectoryTarget, SelectedDatabaseLifecycle,
    };
    use crate::kv::owner::DatabaseOwner;
    use crate::{lock::PathLock, StorageError};

    /// The directory the engine makes, and the name it stages it under.
    const CHILD: &str = "checkpoint";
    const CHILD_TEMPORARY: &str = "checkpoint.tmp";
    /// Where `CURRENT` waits while the rest moves, so no half-moved store ever names a manifest.
    const HIDDEN: &str = "CURRENT.pending";

    /// What the call does with the staging directory after a failure.
    enum Fate {
        /// Empty the child if this call holds it, then remove the staging directory when no child
        /// name remains.
        Dispose,
        /// Remove nothing and name the staging directory.
        Retain,
        /// The error already says what is known.
        Final,
    }

    type Failure = (StorageError, Fate);

    fn dispose(error: StorageError) -> Failure {
        (error, Fate::Dispose)
    }

    fn retain(error: StorageError) -> Failure {
        (error, Fate::Retain)
    }

    /// This process's claims on the two names the engine may create in the staging directory,
    /// held until the call returns so that no quarantine can be entered through them unclaimed.
    struct ChildNames {
        _directory: PathLock,
        _temporary: PathLock,
    }

    impl ChildNames {
        fn register(owned: &OwnedDirectoryTarget) -> Result<Self, StorageError> {
            let claim = |name: &str| {
                PathLock::acquire(&DatabaseTarget::Missing {
                    path: owned.path.join(name),
                    lock_identity: owned.lock_identity.join(name),
                })
            };
            Ok(Self {
                _directory: claim(CHILD)?,
                _temporary: claim(CHILD_TEMPORARY)?,
            })
        }
    }

    /// The checkpoint directory, open, with the `LOCK` this call created in it and holds.
    struct LockedChild {
        directory: OwnedFd,
        lock: File,
        identity: (u64, u64),
        lock_identity: (u64, u64),
    }

    impl LockedChild {
        /// The name still reaches the held directory, and `LOCK` still reaches the held lock as
        /// its only link.
        fn verify(&self, owned: &OwnedDirectoryTarget) -> Result<(), StorageError> {
            verify_named(owned, self.identity)?;
            let named = statat(&self.directory, "LOCK", AtFlags::SYMLINK_NOFOLLOW)
                .map_err(copy_io_error)?;
            if identity_of(&named) != self.lock_identity || named.st_nlink != 1 {
                return Err(changed());
            }
            Ok(())
        }
    }

    fn changed() -> StorageError {
        StorageError::Io("the checkpoint changed while it was held".to_owned())
    }

    /// The name of the child still reaches the directory with `identity`.
    fn verify_named(
        owned: &OwnedDirectoryTarget,
        identity: (u64, u64),
    ) -> Result<(), StorageError> {
        let named =
            statat(&owned.pin.0, CHILD, AtFlags::SYMLINK_NOFOLLOW).map_err(copy_io_error)?;
        if identity_of(&named) == identity {
            Ok(())
        } else {
            Err(changed())
        }
    }

    #[derive(Default)]
    struct State {
        names: Option<ChildNames>,
        child: Option<LockedChild>,
    }

    fn identity_of(status: &Stat) -> (u64, u64) {
        (widen_identity(status.st_dev), widen_identity(status.st_ino))
    }

    /// Whether nothing is named `name` in the staging directory; a status that cannot be read is
    /// an error, never absence.
    fn absent(owned: &OwnedDirectoryTarget, name: &str) -> Result<bool, StorageError> {
        match statat(&owned.pin.0, name, AtFlags::SYMLINK_NOFOLLOW) {
            Ok(_) => Ok(false),
            Err(Errno::NOENT) => Ok(true),
            Err(error) => Err(copy_io_error(error)),
        }
    }

    /// Backs up a live store, whose engine `owner` holds `source`, into `destination`. `lane`
    /// takes the write lane and the cut under it; the guard it returns is released once the child
    /// is locked and the checkpoint is no longer being read. Returns the cut.
    pub(crate) fn backup_store<O: DatabaseOwner, L>(
        owner: &O,
        source: &Path,
        destination: &Path,
        lane: impl FnOnce() -> Result<(L, u64), StorageError>,
    ) -> Result<u64, StorageError> {
        let (_destination_claim, target) = admit(source, destination)?;
        let (guard, cut) = lane()?;
        let mut guard = Some(guard);
        let mut attempt = DatabaseCopyAttempt::create_store(target.lock_identity())?;
        let mut state = State::default();
        match run(owner, &mut attempt, &target, &mut guard, &mut state) {
            Ok(()) => Ok(cut),
            Err((error, fate)) => Err(settle(&mut attempt, error, fate, state.child.take())),
        }
    }

    /// Resolves both ends, refuses a destination that is the source, inside it, reached through a
    /// link or already there, and claims the destination before looking at it again.
    fn admit(
        source: &Path,
        destination: &Path,
    ) -> Result<(PathLock, DatabaseTarget), StorageError> {
        let source = SelectedDatabaseLifecycle::resolve_target(source)?;
        let destination = SelectedDatabaseLifecycle::resolve_target(destination)?;
        if source.lock_identity() == destination.lock_identity() {
            return Err(StorageError::Io(format!(
                "backup destination is the source database: {}",
                source.lock_identity().display()
            )));
        }
        if destination
            .lock_identity()
            .starts_with(source.lock_identity())
        {
            return Err(StorageError::Io(format!(
                "backup destination is inside the source: {}",
                destination.path().display()
            )));
        }
        let claim = PathLock::acquire(&destination)?;
        let locked = SelectedDatabaseLifecycle::resolve_target(destination.path())?;
        validate_locked_copy_target(&destination, &locked, "destination")?;
        if path_traverses_symlink(locked.path())? {
            return Err(StorageError::Io(
                "backup destination must not traverse symlinks".to_owned(),
            ));
        }
        if locked.kind().is_some() {
            return Err(StorageError::Io(format!(
                "backup destination already exists: {}",
                locked.path().display()
            )));
        }
        Ok((claim, locked))
    }

    fn check(owned: &OwnedDirectoryTarget) -> Result<(), Failure> {
        validate_owned_directory(&owned.path, owned)
            .map_err(|error| (unverified(error, &owned.path, owned), Fate::Final))
    }

    fn run<O: DatabaseOwner, L>(
        owner: &O,
        attempt: &mut DatabaseCopyAttempt,
        target: &DatabaseTarget,
        lane: &mut Option<L>,
        state: &mut State,
    ) -> Result<(), Failure> {
        let owned = attempt.directory_ownership().map_err(retain)?;
        for name in [CHILD, CHILD_TEMPORARY] {
            if !absent(owned, name).map_err(retain)? {
                return Err(retain(StorageError::Io(format!(
                    "backup staging already holds {name}"
                ))));
            }
        }
        // Another caller may have claimed or created a name since the check above, and the
        // engine empties a staging name it finds without taking that store's lock. So the names
        // are checked again under this call's claims, and any doubt keeps the directory.
        state.names = Some(ChildNames::register(owned).map_err(retain)?);
        for name in [CHILD, CHILD_TEMPORARY] {
            if !absent(owned, name).map_err(retain)? {
                return Err(retain(StorageError::Io(format!(
                    "backup staging gained {name} before the checkpoint"
                ))));
            }
        }
        check(owned)?;
        let engine = owner.checkpoint(&owned.path.join(CHILD));
        // Looked at whatever the engine returned: a staging path renamed away must not be taken
        // for one that was removed.
        match (engine, check(owned)) {
            (engine, Err((invalid, fate))) => {
                return Err(match engine {
                    Err(error) => (StorageError::Io(format!("{error}; {invalid}")), fate),
                    Ok(()) => (invalid, fate),
                })
            }
            (Err(error), Ok(())) => return Err(dispose(error)),
            (Ok(()), Ok(())) => {}
        }
        let child = state.child.insert(lock_child(owned).map_err(retain)?);
        child.verify(owned).map_err(retain)?;
        // The checkpoint is complete and held by this call, so writers may proceed.
        drop(lane.take());
        move_up(owned, child)?;
        if let Some(child) = state.child.take() {
            empty_and_remove_child(owned, child, false).map_err(retain)?;
        }
        attempt
            .finish_payload_with(&mut |_| Ok(()))
            .map_err(dispose)?;
        attempt
            .publish_with(target.path(), target.lock_identity(), &mut |_, _| Ok(()))
            .map_err(dispose)
    }

    /// Opens the checkpoint directory and creates, locks and verifies a `LOCK` in it. The create
    /// is exclusive, so a `LOCK` that was already there is never opened.
    fn lock_child(owned: &OwnedDirectoryTarget) -> Result<LockedChild, StorageError> {
        let parent = &owned.pin.0;
        let directory =
            openat(parent, CHILD, directory_flags(), Mode::empty()).map_err(copy_io_error)?;
        let status = fstat(&directory).map_err(copy_io_error)?;
        if status.st_dev != fstat(parent).map_err(copy_io_error)?.st_dev {
            return Err(StorageError::Io(
                "the checkpoint is not on the staging device".to_owned(),
            ));
        }
        let flags =
            OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL | OFlags::NOFOLLOW | OFlags::CLOEXEC;
        let lock = File::from(
            openat(&directory, "LOCK", flags, Mode::from_raw_mode(0o600)).map_err(copy_io_error)?,
        );
        fcntl_lock(&lock, FlockOperation::NonBlockingLockExclusive).map_err(copy_io_error)?;
        let held = fstat(&lock).map_err(copy_io_error)?;
        ensure_lock_shape(&held, &owned.path.join(CHILD).join("LOCK"))?;
        let named = statat(&directory, "LOCK", AtFlags::SYMLINK_NOFOLLOW).map_err(copy_io_error)?;
        if identity_of(&named) != identity_of(&held) {
            return Err(StorageError::Io(
                "the checkpoint's LOCK changed while it was locked".to_owned(),
            ));
        }
        if !absent(owned, CHILD_TEMPORARY)? {
            return Err(StorageError::Io(format!(
                "the engine left {CHILD_TEMPORARY} beside the checkpoint"
            )));
        }
        Ok(LockedChild {
            directory,
            lock,
            identity: identity_of(&status),
            lock_identity: identity_of(&held),
        })
    }

    fn move_entry(
        from: &impl AsFd,
        from_name: &str,
        to: &impl AsFd,
        to_name: &str,
    ) -> Result<(), StorageError> {
        renameat_with(from, from_name, to, to_name, RenameFlags::NOREPLACE).map_err(copy_io_error)
    }

    /// Validates every entry of the child first, then moves them into the staging directory with
    /// `CURRENT` last, so the staging directory names no manifest until all its files are there.
    ///
    /// A failure of ownership (the lock is missing or is not the held one, the child or its lock
    /// was replaced) keeps the staging directory; a refused entry, or a failed move, under the
    /// verified lock is disposed of, which verifies ownership again first.
    fn move_up(owned: &OwnedDirectoryTarget, child: &LockedChild) -> Result<(), Failure> {
        let refuse = |name: &str, reason: &str| {
            dispose(StorageError::Io(format!(
                "checkpoint entry {name:?} {reason}"
            )))
        };
        let mut payload = Vec::new();
        let mut lock_seen = false;
        for entry in Dir::read_from(&child.directory)
            .map_err(copy_io_error)
            .map_err(retain)?
        {
            let entry = entry.map_err(copy_io_error).map_err(retain)?;
            let name = entry.file_name();
            if matches!(name.to_bytes(), b"." | b"..") {
                continue;
            }
            let status = statat(&child.directory, name, AtFlags::SYMLINK_NOFOLLOW)
                .map_err(copy_io_error)
                .map_err(retain)?;
            if name.to_bytes() == b"LOCK" {
                if identity_of(&status) != child.lock_identity {
                    return Err(retain(StorageError::Io(
                        "checkpoint entry \"LOCK\" is not the lock this call holds".to_owned(),
                    )));
                }
                lock_seen = true;
                continue;
            }
            let Ok(text) = name.to_str() else {
                return Err(refuse(&name.to_string_lossy(), "is not valid UTF-8"));
            };
            if !FileType::from_raw_mode(status.st_mode).is_file()
                || !SelectedDatabaseLifecycle::checkpoint_name_allowed(text)
            {
                return Err(refuse(text, "is not an engine file"));
            }
            if text == "CURRENT" && status.st_size == 0 {
                return Err(refuse(text, "is empty"));
            }
            payload.push(text.to_owned());
        }
        if !lock_seen {
            return Err(retain(StorageError::Io(
                "checkpoint entry \"LOCK\" is missing from the checkpoint".to_owned(),
            )));
        }
        if !payload.iter().any(|name| name == "CURRENT") {
            return Err(refuse("CURRENT", "is missing"));
        }
        child.verify(owned).map_err(retain)?;
        let from = &child.directory;
        move_entry(from, "CURRENT", from, HIDDEN).map_err(dispose)?;
        for name in payload.iter().filter(|name| *name != "CURRENT") {
            move_entry(from, name, &owned.pin.0, name).map_err(dispose)?;
        }
        move_entry(from, HIDDEN, &owned.pin.0, "CURRENT").map_err(dispose)
    }

    /// Removes the child under the lock this call holds. On a failure route `CURRENT` goes first,
    /// so a child that is left cannot be opened as a store. The lock is unlinked with the rest
    /// through the held descriptor and closed afterwards; nothing here opens a file by name.
    fn empty_and_remove_child(
        owned: &OwnedDirectoryTarget,
        child: LockedChild,
        failure: bool,
    ) -> Result<(), StorageError> {
        child.verify(owned)?;
        let LockedChild {
            directory,
            lock,
            identity,
            ..
        } = child;
        let parent = &owned.pin.0;
        if failure {
            for name in ["CURRENT", HIDDEN] {
                match unlinkat(&directory, name, AtFlags::empty()) {
                    Ok(()) | Err(Errno::NOENT) => {}
                    Err(error) => return Err(copy_io_error(error)),
                }
            }
        }
        remove_open_directory_contents(
            &directory,
            &owned.path.join(CHILD),
            false,
            &mut |_| Ok(()),
        )?;
        drop(lock);
        verify_named(owned, identity)?;
        unlinkat(parent, CHILD, AtFlags::REMOVEDIR).map_err(copy_io_error)?;
        if absent(owned, CHILD)? && absent(owned, CHILD_TEMPORARY)? {
            Ok(())
        } else {
            Err(changed())
        }
    }

    /// The error of a failed backup, with the staging directory dealt with as `fate` says. The
    /// directory is removed only when no child name remains; otherwise it is kept and named.
    fn settle(
        attempt: &mut DatabaseCopyAttempt,
        mut error: StorageError,
        mut fate: Fate,
        child: Option<LockedChild>,
    ) -> StorageError {
        let Ok((path, identity)) = attempt
            .directory_ownership()
            .map(|owned| (owned.path.clone(), owned.identity))
        else {
            return error;
        };
        let held = child.filter(|_| matches!(fate, Fate::Dispose));
        if let Some(child) = held {
            let removal = attempt
                .directory_ownership()
                .and_then(|owned| empty_and_remove_child(owned, child, true));
            if let Err(removal) = removal {
                error = StorageError::Io(format!(
                    "{error}; removing the checkpoint failed: {removal}"
                ));
                fate = Fate::Retain;
            }
        }
        let children_gone = || {
            attempt.directory_ownership().is_ok_and(|owned| {
                absent(owned, CHILD).unwrap_or(false)
                    && absent(owned, CHILD_TEMPORARY).unwrap_or(false)
            })
        };
        match fate {
            Fate::Final => error,
            Fate::Dispose if children_gone() => {
                copy_failure_with_cleanup(error, attempt, &mut |attempt| attempt.cleanup())
            }
            Fate::Dispose | Fate::Retain => retained_or_unknown(error, &path, identity),
        }
    }
}
