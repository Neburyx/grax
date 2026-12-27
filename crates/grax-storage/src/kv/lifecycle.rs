//! Backend-neutral database-target resolution and lifecycle selection.

use super::identity::EngineIdentity;
use crate::{lock::PathLock, StorageError};
use std::path::{Path, PathBuf};

mod backup;
pub(crate) use backup::{backup_store, backup_supported, Bounds};
pub use backup::{BackupProbe, BackupStep};
#[cfg(any(test, feature = "fault-injection"))]
pub use backup::{SpaceCheck, StepHook};

/// Storage-neutral backing kind for an existing database target.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DatabaseTargetKind {
    File,
    Directory,
    Other,
}

/// Whether a backend can account for one lifecycle measurement.
///
/// An attempted observation still returns [`StorageError`]; `Unavailable` means the selected
/// backend has no such metric, never that observation failed or produced zero.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MeasurementAvailability<T> {
    Available(T),
    Unavailable,
}

/// Successful result of a bounded physical-maintenance operation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MaintenanceOutcome {
    WorkPerformed,
    AlreadyAtFixedPoint,
}

/// Runs `compact_once` until it reports no work, in at most eight passes. An error from any pass
/// propagates even after an earlier pass performed work.
pub(crate) fn maintain_to_fixed_point(
    mut compact_once: impl FnMut() -> Result<bool, StorageError>,
) -> Result<MaintenanceOutcome, StorageError> {
    let mut work_performed = false;
    for _ in 0..8 {
        if compact_once()? {
            work_performed = true;
        } else {
            break;
        }
    }
    Ok(if work_performed {
        MaintenanceOutcome::WorkPerformed
    } else {
        MaintenanceOutcome::AlreadyAtFixedPoint
    })
}

/// One resolved database target and the canonical identity used by the process-local path lock.
///
/// The variants retain target kind without making create/open policy part of resolution. The
/// selected lifecycle decides which kinds are valid for an operation in a later admission step.
pub(crate) enum DatabaseTarget {
    Missing {
        path: PathBuf,
        lock_identity: PathBuf,
    },
    ExistingFile {
        path: PathBuf,
        lock_identity: PathBuf,
        identity: TargetIdentity,
    },
    ExistingDirectory {
        path: PathBuf,
        lock_identity: PathBuf,
        identity: TargetIdentity,
    },
    ExistingOther {
        path: PathBuf,
        lock_identity: PathBuf,
        identity: TargetIdentity,
    },
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub(crate) enum TargetIdentity {
    #[cfg(unix)]
    Unix(DirectoryIdentity),
    #[cfg(windows)]
    Windows(fence_windows::FileIdentity),
    #[cfg(not(any(unix, windows)))]
    Unsupported,
}

pub(crate) enum DatabaseCopyAttempt {
    Directory {
        ownership: Option<OwnedDirectoryTarget>,
    },
}

impl DatabaseCopyAttempt {
    #[cfg(test)]
    fn create_directory(destination: &Path) -> Result<Self, StorageError> {
        Ok(Self::Directory {
            ownership: Some(create_owned_directory_attempt(destination)?),
        })
    }

    /// A private, pinned staging directory for a store, holding only its engine lock: created once,
    /// locked and flushed through the descriptor the attempt keeps. No seal is written.
    pub(crate) fn create_store(destination: &Path) -> Result<Self, StorageError> {
        Self::create_store_with(destination, &mut |_| Ok(()))
    }

    /// [`Self::create_store`] with a step that runs once the directory exists and before it is
    /// pinned; an error there is a pin failure.
    fn create_store_with(
        destination: &Path,
        before_pin: &mut impl FnMut(&Path) -> Result<(), StorageError>,
    ) -> Result<Self, StorageError> {
        Ok(Self::Directory {
            ownership: Some(create_owned_directory_attempt_with(
                destination,
                true,
                before_pin,
                &mut |_| Ok(()),
            )?),
        })
    }

    /// Flushes a store attempt's lock file through its held descriptor, then the staging directory.
    #[cfg(test)]
    fn finish_payload(&mut self) -> Result<(), StorageError> {
        self.finish_payload_with(&mut |_| Ok(()))
    }

    /// [`Self::finish_payload`] with a step that runs with the staging directory once the lock is
    /// flushed and before the directory is.
    fn finish_payload_with(
        &mut self,
        before_directory: &mut dyn FnMut(&Path) -> Result<(), StorageError>,
    ) -> Result<(), StorageError> {
        match self {
            Self::Directory { ownership } => {
                let Some(owned) = ownership.as_ref() else {
                    return Ok(());
                };
                if let Some(lock) = owned.lock.as_ref() {
                    lock.sync_all().map_err(copy_io_error)?;
                }
                before_directory(&owned.path)?;
                owned.pin.sync()
            }
        }
    }

    #[cfg(test)]
    fn publish(
        &mut self,
        destination: &Path,
        destination_lock_identity: &Path,
    ) -> Result<(), StorageError> {
        self.publish_with(destination, destination_lock_identity, &mut |_, _| Ok(()))
    }

    /// [`Self::publish`] with a step run at each place in publishing, before the system call.
    fn publish_with(
        &mut self,
        destination: &Path,
        destination_lock_identity: &Path,
        at: &mut impl FnMut(PublicationStep, &Path) -> Result<(), StorageError>,
    ) -> Result<(), StorageError> {
        match self {
            Self::Directory { ownership } => {
                let owned = ownership.as_mut().ok_or_else(|| {
                    StorageError::Io("directory copy attempt was already consumed".to_owned())
                })?;
                let failed = |error| {
                    with_context(error, |error| {
                        format!(
                            "copy publication to {} failed: {error}",
                            destination.display()
                        )
                    })
                };
                // What the step did is looked at before the rename: it may have replaced the directory.
                at(PublicationStep::Rename, &owned.path).map_err(failed)?;
                validate_owned_directory(&owned.path, owned)?;
                rename_no_replace(&owned.path, destination).map_err(failed)?;
                owned.path = destination.to_path_buf();
                owned.lock_identity = destination_lock_identity.to_path_buf();
                owned.registration = None;
                at(PublicationStep::ParentFlush, destination)
                    .and_then(|()| flush_parent(destination_lock_identity))
            }
        }
    }

    /// Removes what the attempt made: under its staging claim, or once published under the copy's.
    pub(crate) fn cleanup(&mut self) -> Result<(), StorageError> {
        self.cleanup_with(&mut |_, _| Ok(()))
    }

    /// [`Self::cleanup`] with a step run at each place in a published attempt's rollback; the
    /// removal of an attempt not yet published runs none.
    fn cleanup_with(
        &mut self,
        at: &mut impl FnMut(PublicationStep, &Path) -> Result<(), StorageError>,
    ) -> Result<(), StorageError> {
        match self {
            Self::Directory { ownership } => {
                let owned = ownership.as_ref().ok_or_else(|| {
                    StorageError::Io("directory copy attempt was already consumed".to_owned())
                })?;
                match owned.registration {
                    Some(_) => destroy_owned_directory(owned),
                    None => roll_back_published(owned, at),
                }
            }
        }
    }

    /// The pinned staging directory of a store attempt, to create the copied files in.
    #[cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android"))]
    pub(crate) fn staging_directory(&self) -> Result<std::os::fd::BorrowedFd<'_>, StorageError> {
        Ok(std::os::fd::AsFd::as_fd(&self.directory_ownership()?.pin.0))
    }

    #[cfg(any(test, feature = "fault-injection"))]
    fn staging_path(&self) -> &Path {
        match self {
            Self::Directory { ownership } => {
                &ownership
                    .as_ref()
                    .expect("test directory attempt remains owned")
                    .path
            }
        }
    }

    #[cfg(any(
        test,
        feature = "fault-injection",
        target_vendor = "apple",
        target_os = "linux",
        target_os = "android"
    ))]
    fn directory_ownership(&self) -> Result<&OwnedDirectoryTarget, StorageError> {
        match self {
            Self::Directory {
                ownership: Some(owned),
            } => Ok(owned),
            Self::Directory { ownership: None } => Err(StorageError::Io(
                "directory copy attempt was already consumed".to_owned(),
            )),
        }
    }

    #[cfg(test)]
    fn into_directory_ownership(mut self) -> Result<OwnedDirectoryTarget, StorageError> {
        match &mut self {
            Self::Directory { ownership } => ownership.take().ok_or_else(|| {
                StorageError::Io("directory copy attempt was already consumed".to_owned())
            }),
        }
    }
}

impl DatabaseTarget {
    pub(crate) fn path(&self) -> &Path {
        match self {
            Self::Missing { path, .. }
            | Self::ExistingFile { path, .. }
            | Self::ExistingDirectory { path, .. }
            | Self::ExistingOther { path, .. } => path,
        }
    }

    pub(crate) fn lock_identity(&self) -> &Path {
        match self {
            Self::Missing { lock_identity, .. }
            | Self::ExistingFile { lock_identity, .. }
            | Self::ExistingDirectory { lock_identity, .. }
            | Self::ExistingOther { lock_identity, .. } => lock_identity,
        }
    }

    pub(crate) fn kind(&self) -> Option<DatabaseTargetKind> {
        match self {
            Self::Missing { .. } => None,
            Self::ExistingFile { .. } => Some(DatabaseTargetKind::File),
            Self::ExistingDirectory { .. } => Some(DatabaseTargetKind::Directory),
            Self::ExistingOther { .. } => Some(DatabaseTargetKind::Other),
        }
    }

    fn identity(&self) -> Option<TargetIdentity> {
        match self {
            Self::Missing { .. } => None,
            Self::ExistingFile { identity, .. }
            | Self::ExistingDirectory { identity, .. }
            | Self::ExistingOther { identity, .. } => Some(*identity),
        }
    }
}

/// The selected database lifecycle's path-resolution surface.
pub(crate) trait DatabaseLifecycle {
    /// The engine this lifecycle implements; created databases record it in their metadata.
    const ENGINE: EngineIdentity;

    fn resolve_target(path: &Path) -> Result<DatabaseTarget, StorageError>;
    fn validate_create(target: &DatabaseTarget) -> Result<(), StorageError>;
    fn validate_open(target: &DatabaseTarget) -> Result<(), StorageError>;
    fn accepts_existing_target_kind(kind: DatabaseTargetKind) -> bool;
    /// Locks `source` as a closed store for the whole copy; the guard releases the lock on drop.
    fn admit_closed_source(source: &DatabaseTarget) -> Result<ClosedSourceGuard, StorageError>;
    fn validate_copy_source(
        source: &DatabaseTarget,
        guard: &ClosedSourceGuard,
    ) -> Result<(), StorageError>;
    fn create_copy_attempt(
        destination: &DatabaseTarget,
    ) -> Result<DatabaseCopyAttempt, StorageError>;
    /// Copies the closed source's files into the attempt's staging directory, calling
    /// `before_entry` with each source file's path before anything is opened or created for it,
    /// and `step` at the places [`PayloadStep`] names.
    fn copy_closed(
        source: &DatabaseTarget,
        guard: &ClosedSourceGuard,
        attempt: &mut DatabaseCopyAttempt,
        before_entry: &mut dyn FnMut(&Path) -> Result<(), StorageError>,
        step: &mut dyn FnMut(PayloadStep, &Path) -> std::io::Result<()>,
    ) -> Result<(), StorageError>;
    fn destroy(target: &DatabaseTarget) -> Result<(), StorageError>;
    fn physical_bytes(target: &DatabaseTarget) -> Result<u64, StorageError>;
    /// Whether the engine's checkpoint may hold a file of this whole name. The store's own lock
    /// file is never one.
    #[cfg_attr(
        not(any(target_vendor = "apple", target_os = "linux", target_os = "android")),
        expect(dead_code, reason = "only the anchored backup asks")
    )]
    fn checkpoint_name_allowed(name: &str) -> bool;
}

pub(crate) type SelectedDatabaseLifecycle = super::rocks_impl::RocksDatabaseLifecycle;

pub struct OwnedDirectoryTarget {
    path: PathBuf,
    lock_identity: PathBuf,
    /// Absent for a store attempt: a store holds only what the engine owns, so ownership is the
    /// pinned identity alone.
    seal: Option<[u8; 32]>,
    identity: DirectoryIdentity,
    pin: DirectoryPin,
    /// The engine lock a store attempt creates once, takes, and holds until the token is dropped.
    lock: Option<std::fs::File>,
    /// Quarantined pathnames still holding residue; released after the lock descriptor above.
    #[cfg(not(windows))]
    quarantine: std::sync::Mutex<Vec<PathLock>>,
    /// This process's claim on the staging pathname, held from allocation until publication. A
    /// token that holds it is its own cleanup authority and does not claim the path again.
    registration: Option<PathLock>,
}

/// A directory made by an exclusive create and pinned, so that a later removal takes only that
/// directory and never one that replaced it.
pub(crate) struct OwnedFolder {
    path: PathBuf,
    identity: DirectoryIdentity,
    pin: DirectoryPin,
}

impl OwnedFolder {
    /// Fails if anything is at `path`. A directory that cannot be pinned, or that is not empty once
    /// pinned, is left in place.
    pub(crate) fn create(path: &Path) -> Result<Self, StorageError> {
        std::fs::create_dir(path).map_err(|error| {
            StorageError::Io(format!("cannot create {}: {error}", path.display()))
        })?;
        let (pin, identity) = open_directory_pin(path).map_err(|error| {
            StorageError::Io(format!("{error}; left in place: {}", path.display()))
        })?;
        let io = |error| StorageError::Io(format!("cannot list {}: {error}", path.display()));
        if std::fs::read_dir(path).map_err(io)?.next().is_some() {
            return Err(StorageError::Io(format!(
                "new directory is not empty, left in place: {}",
                path.display()
            )));
        }
        Ok(Self {
            path: path.to_path_buf(),
            identity,
            pin,
        })
    }

    pub(crate) fn path(&self) -> &Path {
        &self.path
    }

    /// Whether the path still names the directory that was made.
    pub(crate) fn verify(&self) -> Result<(), StorageError> {
        self.pin.verify(self.identity)?;
        if opened_directory_identity(&self.path)? != self.identity {
            return Err(StorageError::Io(format!(
                "directory was replaced: {}",
                self.path.display()
            )));
        }
        Ok(())
    }

    /// What the path holds now.
    pub(crate) fn now(&self) -> FolderNow {
        match std::fs::symlink_metadata(&self.path) {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => FolderNow::Replaced,
            Ok(metadata) if !metadata.is_dir() => FolderNow::Replaced,
            Err(_) => FolderNow::Unknown,
            Ok(_) => match opened_directory_identity(&self.path) {
                Ok(identity) if identity == self.identity => FolderNow::Ours,
                Ok(_) => FolderNow::Replaced,
                Err(_) => FolderNow::Unknown,
            },
        }
    }

    /// Removes the directory and its files, only while it can be verified. A directory that holds
    /// anything but plain files with names that `ours` accepts is left as it is.
    pub(crate) fn remove(&self, ours: fn(&str) -> bool) -> Result<(), StorageError> {
        self.verify()?;
        let io = |error: std::io::Error| StorageError::Io(error.to_string());
        let mut files = Vec::new();
        for entry in std::fs::read_dir(&self.path).map_err(io)? {
            let entry = entry.map_err(io)?;
            let named = entry.file_name().to_str().is_some_and(ours);
            if !named || !entry.file_type().map_err(io)?.is_file() {
                return Err(StorageError::Io("holds what is not the load's".to_owned()));
            }
            files.push(entry.path());
        }
        self.remove_with(&files)
    }

    /// Removes `files`, then the directory if that leaves it empty, only while it can be verified.
    pub(crate) fn remove_with(&self, files: &[PathBuf]) -> Result<(), StorageError> {
        self.verify()?;
        let io = |error: std::io::Error| StorageError::Io(error.to_string());
        for file in files {
            match std::fs::remove_file(file) {
                Err(error) if error.kind() != std::io::ErrorKind::NotFound => {
                    return Err(io(error))
                }
                _ => {}
            }
        }
        std::fs::remove_dir(&self.path).map_err(io)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum FolderNow {
    Ours,
    Replaced,
    Unknown,
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub(crate) struct DirectoryIdentity {
    volume: u64,
    object: u64,
}

/// Widen a raw `st_dev` / `st_ino` value to `u64`, sign-extending signed types as `as u64` does.
#[cfg(unix)]
fn widen_identity(raw: impl Into<i128>) -> u64 {
    raw.into() as u64
}

/// An open directory descriptor held for the life of an ownership token. While it is open the
/// filesystem cannot hand the claimed directory's inode to a replacement, because a freed inode can
/// be reused immediately on some filesystems. This relies on the filesystem keeping live
/// `(st_dev, st_ino)` pairs unique, as POSIX requires; some FUSE and overlay filesystems do not.
#[cfg(unix)]
struct DirectoryPin(std::os::fd::OwnedFd);

#[cfg(not(unix))]
struct DirectoryPin;

impl DirectoryPin {
    #[cfg(unix)]
    fn verify(&self, expected: DirectoryIdentity) -> Result<(), StorageError> {
        let stat =
            rustix::fs::fstat(&self.0).map_err(|error| StorageError::Io(error.to_string()))?;
        if (DirectoryIdentity {
            volume: widen_identity(stat.st_dev),
            object: widen_identity(stat.st_ino),
        }) != expected
        {
            return Err(StorageError::Io(
                "owned directory pin identity changed".to_owned(),
            ));
        }
        Ok(())
    }

    #[cfg(not(unix))]
    fn verify(&self, _expected: DirectoryIdentity) -> Result<(), StorageError> {
        Ok(())
    }

    #[cfg(unix)]
    fn sync(&self) -> Result<(), StorageError> {
        rustix::fs::fsync(&self.0).map_err(copy_io_error)
    }

    #[cfg(not(unix))]
    fn sync(&self) -> Result<(), StorageError> {
        Ok(())
    }

    #[cfg(all(
        test,
        any(target_vendor = "apple", target_os = "linux", target_os = "android")
    ))]
    fn try_clone(&self) -> Result<Self, StorageError> {
        self.0
            .try_clone()
            .map(Self)
            .map_err(|error| StorageError::Io(error.to_string()))
    }
}

const OWNED_DIRECTORY_SEAL: &str = ".grax-owned-directory-seal";

/// Whether the selected database implementation accepts an existing target of `kind`.
pub fn selected_database_accepts_existing_target_kind(kind: DatabaseTargetKind) -> bool {
    SelectedDatabaseLifecycle::accepts_existing_target_kind(kind)
}

/// Observe the aggregate physical bytes of one selected database target.
///
/// Files report their exact length. Directories sum contained regular files through a bounded,
/// no-follow traversal; aliases do not contribute their targets' bytes.
///
/// On Unix a regular file's size is read through metadata and the file is never opened, so a
/// measurement cannot release a lock this process holds on it, and a regular file the process could
/// not open for reading is measured too, a file target included. Other platforms are unchanged.
///
/// A directory may be changing while it is walked, so its figure is an observation, not a snapshot:
/// an entry that disappears is left out, and one that is replaced is either left out or counted as
/// it is found. The directory named by `path` must be the same one before and after the walk.
pub fn database_physical_bytes(path: impl AsRef<Path>) -> Result<u64, StorageError> {
    let target = SelectedDatabaseLifecycle::resolve_target(path.as_ref())?;
    if path_traverses_symlink(target.path())? {
        return Err(StorageError::Io(format!(
            "refusing to measure database through symlink {}",
            target.path().display()
        )));
    }
    SelectedDatabaseLifecycle::physical_bytes(&target)
}

/// Destroy one closed database target through the selected storage lifecycle.
///
/// On Unix a store that is a mount point, or that a sticky parent keeps this user from removing, is
/// refused with nothing removed, as is one without the needed write access.
pub fn destroy_database(path: impl AsRef<Path>) -> Result<(), StorageError> {
    let target = SelectedDatabaseLifecycle::resolve_target(path.as_ref())?;
    let _path_lock = PathLock::acquire(&target)?;
    SelectedDatabaseLifecycle::destroy(&target)
}

/// Copy one closed database through the selected storage lifecycle, into a new directory that
/// holds only the engine's own files; the copy of a complete Grax store opens as the same
/// database. A platform that cannot anchor the copy refuses it before anything is locked or
/// created; a failed copy removes only its own staging directory.
///
/// Before anything is created, the call takes this process's exclusive engine lock on the source
/// store's `LOCK` file, through a descriptor opened by name without following links, and holds it
/// until it returns. The file is classified by status before it is opened and must be a
/// single-link, empty, regular file, or the source is refused as not a closed store; another
/// process holding the lock is `DatabaseBusy`. Once the lock is held, before publication and after
/// the final flush, the call checks that the source path still names the directory it pinned and
/// that the name `LOCK` still reaches the locked file as its only link. A replacement it detects
/// keeps the copy from completing, but a process that opens a replacement lock file may be
/// admitted before the check detects it. These checks, like the rest of the copy, assume that the
/// source and destination parents name the same directories for the whole call.
///
/// The source directory must hold only files the engine owns, found by status without following
/// links. Any other entry, a symlink or a subdirectory included, is refused by name, and so is a
/// destination inside the source. A directory that holds a complete set of column families copies
/// as it is: a complete Grax store opens as the same database, while a directory left by an
/// interrupted create copies as one and need not open. Source files other than `LOCK` that are
/// hard-linked elsewhere are copied by content and do not stop the copy, so another clone that
/// still writes a shared file is not detected.
///
/// What the guard does not cover (accepted residue):
/// 1. Two stores in one process whose `LOCK` names reach one inode by symlink or hard link,
///    including a nonempty file serving as a lock inode.
/// 2. Bind mounts and other aliases that give one directory two canonical paths.
/// 3. Engine behaviour that places no emptiness requirement on a lock inode.
/// 4. Non-Grax code in the process that opens and closes lock inodes.
/// 5. An external `ln` to the source `LOCK` during the copy.
/// 6. A failed native open by another process can create or rotate `LOG` and `LOG.old.<n>` before
///    it reaches the lock, so changes to those files are not evidence of a copy fault.
///
/// A failure before publication removes only the attempt's own staging directory. After
/// publication the destination is rolled back, and ends absent and durable; absent with durability
/// unproven, when the parent flush fails; partly removed, with the rest left in a
/// `.grax-destroy-<id>` directory and never put back; retained as the filled attempt directory,
/// whose contents and durability are not asserted, when the rollback rename fails; or in a state
/// the error calls unknown. A cleanup failure is reported with the failure that caused it and names
/// what is kept (`retained at <path>`). A destination that another actor created independently is
/// not removed: an object found not to be the attempt's directory before it is moved aside stays
/// in place and the error says it was replaced; one found after it was moved aside is put back by
/// a no-replace rename, and when that fails it stays at the `.grax-destroy-<id>` location the error
/// names. When the content is removed but its `.grax-destroy-<id>` directory cannot be, that
/// directory remains, empty. A full device is `NoSpace` when cleanup succeeded, and an I/O error
/// naming both failures when it did not.
///
/// A `.grax-copy-dir-*` or `.grax-destroy-*` directory beside the destination is deleted by hand
/// only after confirming that its attempt is abandoned; an unlocked or absent `LOCK` alone is not
/// enough.
pub fn copy_database(
    source: impl AsRef<Path>,
    destination: impl AsRef<Path>,
) -> Result<(), StorageError> {
    copy_database_with(
        directory_copy_supported(),
        source.as_ref(),
        destination.as_ref(),
        &mut |source, guard, attempt| {
            SelectedDatabaseLifecycle::copy_closed(
                source,
                guard,
                attempt,
                &mut |_| Ok(()),
                &mut |_, _| Ok(()),
            )
        },
        &mut SelectedDatabaseLifecycle::create_copy_attempt,
        &mut DatabaseCopyAttempt::cleanup,
        &mut |_, _| Ok(()),
    )
}

/// A place in copying a file where a test may act or fail the copy, with an error as the system
/// would give it: a full device is the one the copy classifies.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PayloadStep {
    /// The destination file is about to be created.
    #[cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android"))]
    Create,
    /// The destination exists and the source's bytes are about to be read and written.
    #[cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android"))]
    Copy,
    /// The file's bytes are written and it is about to be flushed.
    #[cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android"))]
    Flush,
    /// Every file is copied, the staging lock is flushed and the staging directory is next.
    #[cfg(any(test, feature = "fault-injection"))]
    Directory,
}

/// A test closure run at each [`PayloadStep`] with the file's path (the staging directory's for
/// the last); an error ends the copy as if the system had given it.
#[cfg(any(test, feature = "fault-injection"))]
#[doc(hidden)]
pub type PayloadHook<'a> = Box<dyn FnMut(PayloadStep, &Path) -> std::io::Result<()> + 'a>;

/// A test closure run with the source path while the copy holds the source.
#[cfg(any(test, feature = "fault-injection"))]
#[doc(hidden)]
pub type SourceLockedHook<'a> = Box<dyn FnMut(&Path) -> Result<(), StorageError> + 'a>;

/// What a test runs inside one copy call.
#[cfg(any(test, feature = "fault-injection"))]
#[doc(hidden)]
#[derive(Default)]
pub struct CopyProbe<'a> {
    /// Runs with the source path once the source is locked as a closed store, while the lock is
    /// held; an error ends the copy.
    pub after_source_locked: Option<SourceLockedHook<'a>>,
    /// Skips the payload step: after admission, which still reads the source's `CURRENT` and
    /// manifest, the copy makes the staging store directory and publishes it as it is, for tests
    /// of what an attempt leaves. No source file is opened for the copy itself.
    pub state_only: bool,
    /// Copies the source's files into an attempt made here, where a step can fail it, instead of
    /// one made through the lifecycle. Ignored with `state_only`.
    pub copy_files: bool,
    /// Runs with each source file's path before the copy opens or creates anything for it; an
    /// error ends the copy.
    pub before_entry: Option<SourceLockedHook<'a>>,
    /// Runs at each place in copying a file, with the file's path; see [`PayloadStep`].
    pub at_payload: Option<PayloadHook<'a>>,
    /// With `state_only` or `copy_files`, which make the attempt here: fail it at this step.
    pub fail_at: Option<AttemptStep>,
    /// When the probe makes the attempt: runs with the staging directory once it exists, while it
    /// holds the directory.
    pub after_attempt_created: Option<AttemptHook<'a>>,
    /// Runs with the destination once published and flushed, before the last check of the source.
    pub after_published: Option<AttemptHook<'a>>,
    /// Runs at each [`PublicationStep`], with the path it concerns; an error fails that step. The
    /// steps of a rollback run only for an attempt that was published.
    pub at_publication: Option<PublicationHook<'a>>,
    /// Runs with the staging directory when a failed attempt that was not published is about to be
    /// removed; a published attempt's rollback has no hook here.
    pub before_cleanup: Option<AttemptHook<'a>>,
}

/// A test closure run at each [`PublicationStep`].
#[cfg(any(test, feature = "fault-injection"))]
#[doc(hidden)]
pub type PublicationHook<'a> =
    Box<dyn FnMut(PublicationStep, &Path) -> Result<(), StorageError> + 'a>;

/// A closure run with a path.
#[cfg(any(test, feature = "fault-injection"))]
#[doc(hidden)]
pub type AttemptHook<'a> = Box<dyn FnMut(&Path) + 'a>;

/// A step of allocating the staging directory at which a probed copy, state-only or with its real
/// payload, can be made to fail.
#[cfg(any(test, feature = "fault-injection"))]
#[doc(hidden)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AttemptStep {
    /// Before the directory is created: nothing exists afterwards.
    Allocate,
    /// After it is created and before it is pinned: it is kept, unverified.
    Pin,
}

/// [`copy_database`] with a probe, for tests that need to act while the source is held.
#[cfg(any(test, feature = "fault-injection"))]
#[doc(hidden)]
pub fn copy_database_probed(
    source: impl AsRef<Path>,
    destination: impl AsRef<Path>,
    mut probe: CopyProbe<'_>,
) -> Result<(), StorageError> {
    let (state_only, direct) = (probe.state_only, probe.state_only || probe.copy_files);
    let at_payload = std::cell::RefCell::new(probe.at_payload.take());
    let at_publication = std::cell::RefCell::new(probe.at_publication.take());
    let publication = |step, path: &Path| match at_publication.borrow_mut().as_mut() {
        Some(hook) => hook(step, path),
        None => Ok(()),
    };
    copy_database_with(
        directory_copy_supported(),
        source.as_ref(),
        destination.as_ref(),
        &mut |source, guard, attempt| match state_only {
            true => Ok(()),
            false => {
                let mut entry = |path: &Path| match probe.before_entry.as_mut() {
                    Some(hook) => hook(path),
                    None => Ok(()),
                };
                let mut step = |step, path: &Path| match at_payload.borrow_mut().as_mut() {
                    Some(hook) => hook(step, path),
                    None => Ok(()),
                };
                SelectedDatabaseLifecycle::copy_closed(
                    source, guard, attempt, &mut entry, &mut step,
                )
            }
        },
        &mut |destination| {
            if !direct {
                return SelectedDatabaseLifecycle::create_copy_attempt(destination);
            }
            let injected = |step| StorageError::Io(format!("injected failure at {step:?}"));
            if probe.fail_at == Some(AttemptStep::Allocate) {
                return Err(injected(AttemptStep::Allocate));
            }
            let attempt =
                DatabaseCopyAttempt::create_store_with(destination.lock_identity(), &mut |_| {
                    match probe.fail_at {
                        Some(AttemptStep::Pin) => Err(injected(AttemptStep::Pin)),
                        _ => Ok(()),
                    }
                })?;
            if let Some(hook) = probe.after_attempt_created.as_mut() {
                hook(attempt.staging_path());
            }
            Ok(attempt)
        },
        &mut |attempt| {
            let staged = attempt
                .directory_ownership()
                .is_ok_and(|owned| owned.registration.is_some());
            if let Some(hook) = probe.before_cleanup.as_mut().filter(|_| staged) {
                hook(attempt.staging_path());
            }
            attempt.cleanup_with(&mut |step, path| publication(step, path))
        },
        &mut |point, path| match point {
            CopyPoint::SourceLocked => match probe.after_source_locked.as_mut() {
                Some(hook) => hook(source.as_ref()),
                None => Ok(()),
            },
            CopyPoint::Publication(step) => publication(step, path),
            CopyPoint::Directory => match at_payload.borrow_mut().as_mut() {
                Some(hook) => hook(PayloadStep::Directory, path).map_err(copy_io_error),
                None => Ok(()),
            },
            CopyPoint::Published => {
                if let Some(hook) = probe.after_published.as_mut() {
                    hook(destination.as_ref());
                }
                Ok(())
            }
        },
    )
}

/// A place in publishing a copy, or in rolling a published one back, where a test may act or fail
/// the step before its system call runs; the default does nothing.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PublicationStep {
    /// The no-replace rename of the staging directory to the destination.
    Rename,
    /// The destination exists; the directory holding it is about to be flushed.
    ParentFlush,
    /// A rollback made its quarantine directory and is about to claim the pathname inside it.
    #[cfg(not(windows))]
    QuarantineRegistration,
    /// The pathname is claimed; the destination is about to be renamed into the quarantine.
    #[cfg(not(windows))]
    QuarantineRename,
    /// The attempt's directory is in the quarantine and has not been checked.
    #[cfg(not(windows))]
    Quarantined,
    /// An entry of the quarantined tree is about to be removed (the entry's path).
    Removal,
    /// The tree is removed; the parent directory is about to be flushed.
    RollbackFlush,
}

/// A point in a copy at which the caller may act, and fail the copy, given the path it concerns.
enum CopyPoint {
    /// A step of publishing the copy.
    #[cfg(any(test, feature = "fault-injection"))]
    Publication(PublicationStep),
    /// The source is locked as a closed store.
    SourceLocked,
    /// Published and the parent flushed; the last check of the source is still to come.
    Published,
    /// The payload and the staging lock are flushed; the staging directory is next.
    Directory,
}

fn copy_database_with(
    supported: bool,
    source_path: &Path,
    destination_path: &Path,
    copy_payload: &mut impl FnMut(
        &DatabaseTarget,
        &ClosedSourceGuard,
        &mut DatabaseCopyAttempt,
    ) -> Result<(), StorageError>,
    create_attempt: &mut impl FnMut(&DatabaseTarget) -> Result<DatabaseCopyAttempt, StorageError>,
    cleanup: &mut impl FnMut(&mut DatabaseCopyAttempt) -> Result<(), StorageError>,
    at: &mut impl FnMut(CopyPoint, &Path) -> Result<(), StorageError>,
) -> Result<(), StorageError> {
    if !supported {
        return Err(StorageError::Io(
            "safe anchored directory copy is unavailable on this platform".to_owned(),
        ));
    }
    let source = SelectedDatabaseLifecycle::resolve_target(source_path)?;
    let destination = SelectedDatabaseLifecycle::resolve_target(destination_path)?;
    if source.lock_identity() == destination.lock_identity() {
        return Err(StorageError::Io(format!(
            "copy source and destination resolve to the same database: {}",
            source.lock_identity().display()
        )));
    }
    if destination
        .lock_identity()
        .starts_with(source.lock_identity())
    {
        return Err(StorageError::Io(format!(
            "copy destination is inside the source: {}",
            destination.path().display()
        )));
    }
    let (_first_lock, _second_lock) = acquire_copy_locks(&source, &destination)?;
    let locked_source = SelectedDatabaseLifecycle::resolve_target(source.path())?;
    let locked_destination = SelectedDatabaseLifecycle::resolve_target(destination.path())?;
    validate_locked_copy_target(&source, &locked_source, "source")?;
    validate_locked_copy_target(&destination, &locked_destination, "destination")?;
    if path_traverses_symlink(locked_source.path())?
        || path_traverses_symlink(locked_destination.path())?
    {
        return Err(StorageError::Io(
            "copy endpoints must not traverse symlinks".to_owned(),
        ));
    }
    if locked_source.kind().is_none() {
        return Err(StorageError::Io(format!(
            "copy source does not exist: {}",
            locked_source.path().display()
        )));
    }
    if locked_destination.kind().is_some() {
        return Err(StorageError::Io(format!(
            "copy destination already exists: {}",
            locked_destination.path().display()
        )));
    }
    let closed_source = SelectedDatabaseLifecycle::admit_closed_source(&locked_source)?;
    at(CopyPoint::SourceLocked, locked_source.path())?;
    // Nothing run while the lock was held may have replaced the named directory or lock.
    closed_source.revalidate()?;
    SelectedDatabaseLifecycle::validate_copy_source(&locked_source, &closed_source)?;

    let mut attempt = create_attempt(&locked_destination)?;
    let payload_result = copy_payload(&locked_source, &closed_source, &mut attempt)
        .and_then(|()| {
            attempt.finish_payload_with(&mut |staging| at(CopyPoint::Directory, staging))
        })
        .and_then(|()| closed_source.revalidate());
    if let Err(error) = payload_result {
        return cleanup_after_copy_failure(error, &mut attempt, cleanup);
    }
    // Whatever ran at the rename step is looked at before anything is published.
    let mut publication = |step, path: &Path| {
        #[cfg(any(test, feature = "fault-injection"))]
        at(CopyPoint::Publication(step), path)?;
        #[cfg(not(any(test, feature = "fault-injection")))]
        let _ = path;
        match step {
            PublicationStep::Rename => closed_source.revalidate(),
            _ => Ok(()),
        }
    };
    let published = attempt
        .publish_with(
            locked_destination.path(),
            locked_destination.lock_identity(),
            &mut publication,
        )
        .and_then(|()| at(CopyPoint::Published, locked_destination.path()))
        .and_then(|()| closed_source.revalidate());
    if let Err(error) = published {
        return cleanup_after_copy_failure(error, &mut attempt, cleanup);
    }
    Ok(())
}

const MAX_MEASUREMENT_DEPTH: usize = 256;
const MAX_MEASUREMENT_ENTRIES: usize = 1_000_000;

#[derive(Clone, Copy)]
struct MeasurementLimits {
    max_depth: usize,
    max_entries: usize,
}

struct MeasurementBudget {
    limits: MeasurementLimits,
    entries: usize,
}

impl MeasurementBudget {
    fn observe_entry(&mut self, path: &Path) -> Result<(), StorageError> {
        self.entries = self.entries.checked_add(1).ok_or_else(|| {
            StorageError::Io("database measurement entry counter overflowed".to_owned())
        })?;
        if self.entries > self.limits.max_entries {
            return Err(StorageError::Io(format!(
                "database measurement entry bound exceeded at {}",
                path.display()
            )));
        }
        Ok(())
    }

    fn descend(&self, depth: usize, path: &Path) -> Result<usize, StorageError> {
        let child_depth = depth.checked_add(1).ok_or_else(|| {
            StorageError::Io("database measurement depth counter overflowed".to_owned())
        })?;
        if child_depth > self.limits.max_depth {
            return Err(StorageError::Io(format!(
                "database measurement depth bound exceeded at {}",
                path.display()
            )));
        }
        Ok(child_depth)
    }
}

fn production_limits() -> MeasurementLimits {
    MeasurementLimits {
        max_depth: MAX_MEASUREMENT_DEPTH,
        max_entries: MAX_MEASUREMENT_ENTRIES,
    }
}

pub(super) fn measure_target_physical_bytes(target: &DatabaseTarget) -> Result<u64, StorageError> {
    measure_target_physical_bytes_with(
        target,
        production_limits(),
        &mut |_| Ok(()),
        &mut |_, bytes| Ok(bytes),
    )
}

/// Whether `name` is a live write-ahead-log file name of the engine: a nonempty run of ASCII digits
/// that fits a `u64`, then `.log`.
fn is_wal_file_name(name: &str) -> bool {
    match name.strip_suffix(".log") {
        Some(digits) => {
            !digits.is_empty()
                && digits.bytes().all(|byte| byte.is_ascii_digit())
                && digits.parse::<u64>().is_ok()
        }
        None => false,
    }
}

/// Size mapper that keeps the bytes of write-ahead-log files directly under `root` and maps every
/// other file (other names, nested files, non-UTF-8 names) to zero.
fn wal_size_mapper<'a>(root: &'a Path) -> impl FnMut(&Path, u64) -> Result<u64, StorageError> + 'a {
    move |path, bytes| {
        let is_wal = path.parent() == Some(root)
            && path
                .file_name()
                .and_then(std::ffi::OsStr::to_str)
                .is_some_and(is_wal_file_name);
        Ok(if is_wal { bytes } else { 0 })
    }
}

fn measure_target_wal_bytes_with(
    target: &DatabaseTarget,
    limits: MeasurementLimits,
    before_open: &mut impl FnMut(&Path) -> Result<(), StorageError>,
) -> Result<u64, StorageError> {
    measure_target_physical_bytes_with(
        target,
        limits,
        before_open,
        &mut wal_size_mapper(target.path()),
    )
}

/// Bytes of the write-ahead-log files directly under the store directory, through the same bounded,
/// no-follow walk as the physical measurement. Like it, an observation of a live directory rather
/// than a snapshot: exact for a quiet store.
pub(super) fn measure_target_wal_bytes(target: &DatabaseTarget) -> Result<u64, StorageError> {
    measure_target_wal_bytes_with(target, production_limits(), &mut |_| Ok(()))
}

fn measure_target_physical_bytes_with(
    target: &DatabaseTarget,
    limits: MeasurementLimits,
    before_open: &mut impl FnMut(&Path) -> Result<(), StorageError>,
    map_file_size: &mut impl FnMut(&Path, u64) -> Result<u64, StorageError>,
) -> Result<u64, StorageError> {
    match target {
        DatabaseTarget::ExistingFile { path, .. } => measure_file_physical_bytes(
            path,
            target.identity().expect("existing target identity"),
            before_open,
            map_file_size,
        ),
        DatabaseTarget::ExistingDirectory { path, .. } => measure_directory_physical_bytes(
            path,
            target.identity().expect("existing target identity"),
            limits,
            before_open,
            map_file_size,
        ),
        DatabaseTarget::Missing { path, .. } => Err(StorageError::Io(format!(
            "database measurement target does not exist: {}",
            path.display()
        ))),
        DatabaseTarget::ExistingOther { path, .. } => Err(StorageError::Io(format!(
            "unsupported database measurement target: {}",
            path.display()
        ))),
    }
}

fn add_measured_file(
    total: &mut u64,
    path: &Path,
    bytes: u64,
    map_file_size: &mut impl FnMut(&Path, u64) -> Result<u64, StorageError>,
) -> Result<(), StorageError> {
    let bytes = map_file_size(path, bytes)?;
    *total = total.checked_add(bytes).ok_or_else(|| {
        StorageError::Io(format!(
            "database physical-byte total overflowed at {}",
            path.display()
        ))
    })?;
    Ok(())
}

#[cfg(unix)]
fn measure_file_physical_bytes(
    path: &Path,
    expected_identity: TargetIdentity,
    before_open: &mut impl FnMut(&Path) -> Result<(), StorageError>,
    map_file_size: &mut impl FnMut(&Path, u64) -> Result<u64, StorageError>,
) -> Result<u64, StorageError> {
    use rustix::fs::FileType;
    before_open(path)?;
    let observed = stat_unix_measurement_path(path)?;
    ensure_unix_target_identity(expected_identity, &observed, path)?;
    if !FileType::from_raw_mode(observed.st_mode).is_file() {
        return Err(StorageError::Io(format!(
            "database measurement target is not a regular file: {}",
            path.display()
        )));
    }
    let bytes = u64::try_from(observed.st_size).map_err(|_| {
        StorageError::Io(format!(
            "database measurement reported a negative file size: {}",
            path.display()
        ))
    })?;
    // A second, independent walk: the path must still name what was observed, parents included.
    let current = stat_unix_measurement_path(path)?;
    ensure_unix_stat_unchanged(&observed, &current, path)?;
    map_file_size(path, bytes)
}

#[cfg(unix)]
fn measure_directory_physical_bytes(
    root: &Path,
    expected_identity: TargetIdentity,
    limits: MeasurementLimits,
    before_open: &mut impl FnMut(&Path) -> Result<(), StorageError>,
    map_file_size: &mut impl FnMut(&Path, u64) -> Result<u64, StorageError>,
) -> Result<u64, StorageError> {
    use rustix::fs::{fstat, OFlags};
    before_open(root)?;
    let flags = OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC;
    let directory = open_unix_measurement_path(root, flags)?;
    let observed = fstat(&directory).map_err(|error| StorageError::Io(error.to_string()))?;
    ensure_unix_target_identity(expected_identity, &observed, root)?;
    let mut budget = MeasurementBudget { limits, entries: 0 };
    let total =
        measure_open_directory_bytes(&directory, root, 0, &mut budget, before_open, map_file_size)?;
    // The contents may have moved on; the path must still name the admitted directory.
    let reopened = open_unix_measurement_path(root, flags)?;
    let current = fstat(&reopened).map_err(|error| StorageError::Io(error.to_string()))?;
    ensure_unix_target_identity(expected_identity, &current, root)?;
    Ok(total)
}

/// The no-follow status of the final name of `path`, read through a fresh walk of its parents. No
/// descriptor survives the call, and the file itself is never opened.
#[cfg(unix)]
fn stat_unix_measurement_path(path: &Path) -> Result<rustix::fs::Stat, StorageError> {
    use rustix::fs::{statat, AtFlags, OFlags};
    let parent = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let name = path.file_name().ok_or_else(|| {
        StorageError::Io(format!(
            "database measurement target has no final name: {}",
            path.display()
        ))
    })?;
    let directory = open_unix_measurement_path(
        parent,
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
    )?;
    statat(&directory, name, AtFlags::SYMLINK_NOFOLLOW)
        .map_err(|error| StorageError::Io(error.to_string()))
}

#[cfg(unix)]
fn open_unix_measurement_path(
    path: &Path,
    final_flags: rustix::fs::OFlags,
) -> Result<std::os::fd::OwnedFd, StorageError> {
    use rustix::fs::{open, openat, Mode, OFlags};
    use std::path::Component;

    let anchor = if path.is_absolute() {
        Path::new("/")
    } else {
        Path::new(".")
    };
    let mut current = open(
        anchor,
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::empty(),
    )
    .map_err(|error| StorageError::Io(error.to_string()))?;
    let components = path
        .components()
        .filter_map(|component| match component {
            Component::RootDir | Component::CurDir => None,
            Component::Normal(name) => Some(name),
            Component::ParentDir => Some(std::ffi::OsStr::new("..")),
            Component::Prefix(_) => None,
        })
        .collect::<Vec<_>>();
    for (index, component) in components.iter().enumerate() {
        let flags = if index + 1 == components.len() {
            final_flags
        } else {
            OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC
        };
        current = openat(&current, *component, flags, Mode::empty())
            .map_err(|error| StorageError::Io(error.to_string()))?;
    }
    Ok(current)
}

#[cfg(unix)]
fn ensure_unix_target_identity(
    expected: TargetIdentity,
    observed: &rustix::fs::Stat,
    path: &Path,
) -> Result<(), StorageError> {
    let TargetIdentity::Unix(expected) = expected;
    if widen_identity(observed.st_dev) != expected.volume || observed.st_ino != expected.object {
        return Err(StorageError::Io(format!(
            "database measurement target identity changed: {}",
            path.display()
        )));
    }
    Ok(())
}

#[cfg(unix)]
fn measure_open_directory_bytes(
    directory: &impl std::os::fd::AsFd,
    display_path: &Path,
    depth: usize,
    budget: &mut MeasurementBudget,
    before_open: &mut impl FnMut(&Path) -> Result<(), StorageError>,
    map_file_size: &mut impl FnMut(&Path, u64) -> Result<u64, StorageError>,
) -> Result<u64, StorageError> {
    use rustix::fs::{openat, statat, AtFlags, Dir, FileType, Mode, OFlags};
    use rustix::io::Errno;
    use std::os::unix::ffi::OsStrExt;
    // `NOENT` while listing means this directory was removed after it was opened.
    let entries = match Dir::read_from(directory) {
        Ok(entries) => entries,
        Err(Errno::NOENT) => return Ok(0),
        Err(error) => return Err(io_error(error)),
    };
    let mut total = 0u64;
    for entry in entries {
        let entry = match entry {
            Ok(entry) => entry,
            Err(Errno::NOENT) => break,
            Err(error) => return Err(io_error(error)),
        };
        let name = entry.file_name();
        if name.to_bytes() == b"." || name.to_bytes() == b".." {
            continue;
        }
        let entry_path = display_path.join(std::ffi::OsStr::from_bytes(name.to_bytes()));
        budget.observe_entry(&entry_path)?;
        let listed_kind = match statat(directory, name, AtFlags::SYMLINK_NOFOLLOW) {
            Ok(listed) => FileType::from_raw_mode(listed.st_mode),
            Err(Errno::NOENT) => continue,
            Err(error) => return Err(io_error(error)),
        };
        before_open(&entry_path)?;
        if listed_kind.is_symlink() {
            continue;
        }
        if !listed_kind.is_file() && !listed_kind.is_dir() {
            return Err(unsupported_measurement_entry(&entry_path));
        }
        // The entry is observed anew after the hook, so what it has become is what is counted. A
        // regular file is never opened: closing a descriptor on it could release a lock the process
        // holds on that inode.
        let observed = match statat(directory, name, AtFlags::SYMLINK_NOFOLLOW) {
            Ok(observed) => observed,
            Err(Errno::NOENT) => continue,
            Err(error) => return Err(io_error(error)),
        };
        let observed_kind = FileType::from_raw_mode(observed.st_mode);
        if observed_kind.is_symlink() {
            continue;
        }
        if observed_kind.is_dir() {
            let flags = OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC;
            let child = match openat(directory, name, flags, Mode::empty()) {
                Ok(child) => child,
                // Removed, or replaced by something else since it was observed.
                Err(Errno::NOENT | Errno::LOOP | Errno::NOTDIR) => continue,
                Err(error) => return Err(io_error(error)),
            };
            let child_depth = budget.descend(depth, &entry_path)?;
            let bytes = measure_open_directory_bytes(
                &child,
                &entry_path,
                child_depth,
                budget,
                before_open,
                map_file_size,
            )?;
            total = total.checked_add(bytes).ok_or_else(|| {
                StorageError::Io(format!(
                    "database physical-byte total overflowed at {}",
                    entry_path.display()
                ))
            })?;
        } else if observed_kind.is_file() {
            let bytes = u64::try_from(observed.st_size).map_err(|_| {
                StorageError::Io(format!(
                    "database measurement reported a negative file size: {}",
                    entry_path.display()
                ))
            })?;
            add_measured_file(&mut total, &entry_path, bytes, map_file_size)?;
        } else {
            return Err(unsupported_measurement_entry(&entry_path));
        }
    }
    Ok(total)
}

#[cfg(unix)]
fn unsupported_measurement_entry(path: &Path) -> StorageError {
    StorageError::Io(format!(
        "unsupported database measurement entry: {}",
        path.display()
    ))
}

#[cfg(unix)]
fn ensure_unix_stat_unchanged(
    before: &rustix::fs::Stat,
    after: &rustix::fs::Stat,
    path: &Path,
) -> Result<(), StorageError> {
    if before.st_dev != after.st_dev
        || before.st_ino != after.st_ino
        || before.st_mode != after.st_mode
        || before.st_size != after.st_size
        || before.st_mtime != after.st_mtime
        || before.st_mtime_nsec != after.st_mtime_nsec
        || before.st_ctime != after.st_ctime
        || before.st_ctime_nsec != after.st_ctime_nsec
    {
        return Err(StorageError::Io(format!(
            "database measurement entry changed during traversal: {}",
            path.display()
        )));
    }
    Ok(())
}

#[cfg(windows)]
fn measure_file_physical_bytes(
    path: &Path,
    expected_identity: TargetIdentity,
    before_open: &mut impl FnMut(&Path) -> Result<(), StorageError>,
    map_file_size: &mut impl FnMut(&Path, u64) -> Result<u64, StorageError>,
) -> Result<u64, StorageError> {
    use fence_windows::NodeKind;
    let (parent, name) = measurement_parent_and_name(path)?;
    let root = fence_windows::RootHandle::open(parent).map_err(io_error)?;
    let entry = windows_named_entry(root.directory(), name)?;
    before_open(path)?;
    let child = root.directory().open_child(&entry).map_err(io_error)?;
    let observed = child.metadata();
    let TargetIdentity::Windows(expected_identity) = expected_identity;
    if observed.identity != expected_identity {
        return Err(StorageError::Io(format!(
            "database measurement target identity changed: {}",
            path.display()
        )));
    }
    ensure_windows_entry_matches(&entry, observed, path)?;
    if observed.kind != NodeKind::RegularFile {
        return Err(StorageError::Io(format!(
            "database measurement target is not a regular file: {}",
            path.display()
        )));
    }
    if child.refresh_metadata().map_err(io_error)? != observed {
        return Err(StorageError::Io(format!(
            "database measurement entry changed during traversal: {}",
            path.display()
        )));
    }
    child.verify_path_identity().map_err(io_error)?;
    let current = root.directory().open_child(&entry).map_err(io_error)?;
    ensure_windows_entry_matches(&entry, current.metadata(), path)?;
    if current.metadata() != observed {
        return Err(StorageError::Io(format!(
            "database measurement entry changed during traversal: {}",
            path.display()
        )));
    }
    map_file_size(path, observed.size)
}

#[cfg(windows)]
fn measure_directory_physical_bytes(
    path: &Path,
    expected_identity: TargetIdentity,
    limits: MeasurementLimits,
    before_open: &mut impl FnMut(&Path) -> Result<(), StorageError>,
    map_file_size: &mut impl FnMut(&Path, u64) -> Result<u64, StorageError>,
) -> Result<u64, StorageError> {
    use fence_windows::NodeKind;
    let (parent, name) = measurement_parent_and_name(path)?;
    let root = fence_windows::RootHandle::open(parent).map_err(io_error)?;
    let entry = windows_named_entry(root.directory(), name)?;
    before_open(path)?;
    let child = root.directory().open_child(&entry).map_err(io_error)?;
    let observed = child.metadata();
    let TargetIdentity::Windows(expected_identity) = expected_identity;
    if observed.identity != expected_identity || observed.kind != NodeKind::Directory {
        return Err(StorageError::Io(format!(
            "database measurement target identity changed: {}",
            path.display()
        )));
    }
    let directory = child.into_directory().map_err(io_error)?;
    let entries = directory.entries().map_err(io_error)?;
    let mut budget = MeasurementBudget { limits, entries: 0 };
    let total = measure_windows_directory_bytes(
        &directory,
        entries,
        path,
        0,
        &mut budget,
        before_open,
        map_file_size,
    )?;
    // The contents may have moved on; the path must still name the admitted directory.
    let entry = windows_named_entry(root.directory(), name)?;
    let current = root.directory().open_child(&entry).map_err(io_error)?;
    let current = current.metadata();
    if current.identity != expected_identity || current.kind != NodeKind::Directory {
        return Err(StorageError::Io(format!(
            "database measurement target identity changed: {}",
            path.display()
        )));
    }
    Ok(total)
}

#[cfg(windows)]
fn measure_windows_directory_bytes(
    directory: &fence_windows::DirectoryHandle,
    entries: impl IntoIterator<Item = fence_windows::DirectoryEntry>,
    display_path: &Path,
    depth: usize,
    budget: &mut MeasurementBudget,
    before_open: &mut impl FnMut(&Path) -> Result<(), StorageError>,
    map_file_size: &mut impl FnMut(&Path, u64) -> Result<u64, StorageError>,
) -> Result<u64, StorageError> {
    use fence_windows::NodeKind;
    let mut total = 0u64;
    for entry in entries {
        let entry_path = display_path.join(&entry.name);
        budget.observe_entry(&entry_path)?;
        before_open(&entry_path)?;
        let child = match directory.open_child(&entry) {
            Ok(child) => child,
            Err(error) if windows_entry_still_listed(directory, &entry) => {
                return Err(io_error(error));
            }
            Err(_) => continue,
        };
        // The name may have been reused since it was listed: only the handle is trusted.
        let observed = child.metadata();
        match observed.kind {
            NodeKind::ReparsePoint => {}
            NodeKind::RegularFile => {
                add_measured_file(&mut total, &entry_path, observed.size, map_file_size)?;
            }
            NodeKind::Directory => {
                let child_depth = budget.descend(depth, &entry_path)?;
                let listed = child
                    .into_directory()
                    .map_err(io_error)
                    .and_then(|child_directory| {
                        let entries = child_directory.entries().map_err(io_error)?;
                        Ok((child_directory, entries))
                    });
                let (child_directory, child_entries) = match listed {
                    Ok(listed) => listed,
                    Err(error) if windows_entry_still_listed(directory, &entry) => {
                        return Err(error);
                    }
                    Err(_) => continue,
                };
                let bytes = measure_windows_directory_bytes(
                    &child_directory,
                    child_entries,
                    &entry_path,
                    child_depth,
                    budget,
                    before_open,
                    map_file_size,
                )?;
                total = total.checked_add(bytes).ok_or_else(|| {
                    StorageError::Io(format!(
                        "database physical-byte total overflowed at {}",
                        entry_path.display()
                    ))
                })?;
            }
        }
    }
    Ok(total)
}

/// Whether the same file is still listed under the same name. A parent that cannot be listed
/// counts as yes, so the failure that led here is reported.
#[cfg(windows)]
fn windows_entry_still_listed(
    directory: &fence_windows::DirectoryHandle,
    entry: &fence_windows::DirectoryEntry,
) -> bool {
    match directory.entries() {
        Ok(entries) => entries
            .into_iter()
            .any(|current| current.name == entry.name && current.file_id == entry.file_id),
        Err(_) => true,
    }
}

#[cfg(windows)]
fn windows_named_entry(
    directory: &fence_windows::DirectoryHandle,
    name: &std::ffi::OsStr,
) -> Result<fence_windows::DirectoryEntry, StorageError> {
    directory
        .entries()
        .map_err(io_error)?
        .into_iter()
        .find(|entry| entry.name == name)
        .ok_or_else(|| StorageError::Io("database measurement target changed".to_owned()))
}

#[cfg(windows)]
fn ensure_windows_entry_matches(
    entry: &fence_windows::DirectoryEntry,
    opened: fence_windows::NodeMetadata,
    path: &Path,
) -> Result<(), StorageError> {
    if entry.file_id != opened.identity.file_id
        || entry.attributes != opened.attributes
        || entry.reparse_tag != opened.reparse_tag
        || entry.size != opened.size
        || entry.allocation_size != opened.allocation_size
        || entry.creation_time != opened.creation_time
        || entry.last_write_time != opened.last_write_time
        || entry.change_time != opened.change_time
    {
        return Err(StorageError::Io(format!(
            "database measurement entry changed between enumeration and open: {}",
            path.display()
        )));
    }
    Ok(())
}

#[cfg(windows)]
fn measurement_parent_and_name(path: &Path) -> Result<(&Path, &std::ffi::OsStr), StorageError> {
    let parent = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let name = path.file_name().ok_or_else(|| {
        StorageError::Io(format!(
            "database measurement target has no final name: {}",
            path.display()
        ))
    })?;
    Ok((parent, name))
}

#[cfg(not(any(unix, windows)))]
fn measure_file_physical_bytes(
    path: &Path,
    _expected_identity: TargetIdentity,
    _before_open: &mut impl FnMut(&Path) -> Result<(), StorageError>,
    _map_file_size: &mut impl FnMut(&Path, u64) -> Result<u64, StorageError>,
) -> Result<u64, StorageError> {
    Err(StorageError::Io(format!(
        "safe file measurement is unavailable on this platform: {}",
        path.display()
    )))
}

#[cfg(not(any(unix, windows)))]
fn measure_directory_physical_bytes(
    path: &Path,
    _expected_identity: TargetIdentity,
    _limits: MeasurementLimits,
    _before_open: &mut impl FnMut(&Path) -> Result<(), StorageError>,
    _map_file_size: &mut impl FnMut(&Path, u64) -> Result<u64, StorageError>,
) -> Result<u64, StorageError> {
    Err(StorageError::Io(format!(
        "safe directory measurement is unavailable on this platform: {}",
        path.display()
    )))
}

#[cfg(test)]
fn copy_owned_directory(
    source: &OwnedDirectoryTarget,
    destination: &Path,
) -> Result<OwnedDirectoryTarget, StorageError> {
    copy_owned_directory_with(
        source,
        destination,
        &mut |source, destination| {
            copy_owned_directory_payload(source, destination, &mut |_| Ok(()))
        },
        &mut |destination| DatabaseCopyAttempt::create_directory(destination.path()),
        &mut DatabaseCopyAttempt::cleanup,
    )
}

#[cfg(test)]
fn copy_owned_directory_with(
    source_ownership: &OwnedDirectoryTarget,
    destination_path: &Path,
    copy_payload: &mut impl FnMut(
        &OwnedDirectoryTarget,
        &OwnedDirectoryTarget,
    ) -> Result<(), StorageError>,
    create_attempt: &mut impl FnMut(&DatabaseTarget) -> Result<DatabaseCopyAttempt, StorageError>,
    cleanup: &mut impl FnMut(&mut DatabaseCopyAttempt) -> Result<(), StorageError>,
) -> Result<OwnedDirectoryTarget, StorageError> {
    if !directory_copy_supported() {
        return Err(StorageError::Io(
            "safe anchored directory copy is unavailable on this platform".to_owned(),
        ));
    }
    let source = resolve_portable_target(&source_ownership.path)?;
    let destination = resolve_portable_target(destination_path)?;
    if source.path() != source_ownership.path
        || source.lock_identity() != source_ownership.lock_identity
        || source.lock_identity() == destination.lock_identity()
        || destination.path() != destination.lock_identity()
        || destination.path().parent().is_none()
        || path_traverses_symlink(source.path())?
        || path_traverses_symlink(destination.path())?
    {
        return Err(StorageError::Io(
            "owned directory copy requires distinct exact canonical endpoints".to_owned(),
        ));
    }
    let (_first_lock, _second_lock) = acquire_copy_locks(&source, &destination)?;
    let locked_source = resolve_portable_target(source.path())?;
    let locked_destination = resolve_portable_target(destination.path())?;
    validate_locked_copy_target(&source, &locked_source, "source")?;
    validate_locked_copy_target(&destination, &locked_destination, "destination")?;
    validate_owned_directory(locked_source.path(), source_ownership)?;
    if !matches!(locked_destination, DatabaseTarget::Missing { .. }) {
        return Err(StorageError::Io(format!(
            "directory copy destination already exists: {}",
            locked_destination.path().display()
        )));
    }

    let mut attempt = create_attempt(&locked_destination)?;
    let payload_result = copy_payload(source_ownership, attempt.directory_ownership()?)
        .and_then(|()| attempt.finish_payload());
    if let Err(error) = payload_result {
        return Err(copy_failure_with_cleanup(error, &mut attempt, cleanup));
    }
    if let Err(error) = attempt.publish(
        locked_destination.path(),
        locked_destination.lock_identity(),
    ) {
        return Err(copy_failure_with_cleanup(error, &mut attempt, cleanup));
    }
    attempt.into_directory_ownership()
}

const fn directory_copy_supported() -> bool {
    cfg!(any(
        target_vendor = "apple",
        target_os = "linux",
        target_os = "android"
    ))
}

#[cfg(all(
    test,
    any(target_vendor = "apple", target_os = "linux", target_os = "android")
))]
fn copy_owned_directory_payload(
    source: &OwnedDirectoryTarget,
    destination: &OwnedDirectoryTarget,
    before_entry: &mut impl FnMut(&Path) -> Result<(), StorageError>,
) -> Result<(), StorageError> {
    use rustix::fs::{open, Mode, OFlags};
    let flags = OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC;
    let source_fd = open(&source.path, flags, Mode::empty())
        .map_err(|error| StorageError::Io(error.to_string()))?;
    let destination_fd = open(&destination.path, flags, Mode::empty())
        .map_err(|error| StorageError::Io(error.to_string()))?;
    validate_open_owned_directory(&source_fd, source)?;
    validate_open_owned_directory(&destination_fd, destination)?;
    copy_open_directory_contents(
        &source_fd,
        &destination_fd,
        &source.path,
        true,
        before_entry,
    )
}

#[cfg(all(
    test,
    any(target_vendor = "apple", target_os = "linux", target_os = "android")
))]
fn validate_open_owned_directory(
    directory: &impl std::os::fd::AsFd,
    ownership: &OwnedDirectoryTarget,
) -> Result<(), StorageError> {
    use rustix::fs::{fstat, openat, FileType, Mode, OFlags};
    use std::io::Read;
    let expected = ownership.seal.ok_or_else(|| {
        StorageError::Io(format!(
            "directory has no seal to read: {}",
            ownership.path.display()
        ))
    })?;
    let stat = fstat(directory).map_err(|error| StorageError::Io(error.to_string()))?;
    if widen_identity(stat.st_dev) != ownership.identity.volume
        || widen_identity(stat.st_ino) != ownership.identity.object
    {
        return Err(StorageError::Io(format!(
            "opened directory identity changed: {}",
            ownership.path.display()
        )));
    }
    let seal_fd = openat(
        directory,
        OWNED_DIRECTORY_SEAL,
        OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC,
        Mode::empty(),
    )
    .map_err(|error| StorageError::Io(error.to_string()))?;
    let seal_stat = fstat(&seal_fd).map_err(|error| StorageError::Io(error.to_string()))?;
    if !FileType::from_raw_mode(seal_stat.st_mode).is_file() {
        return Err(StorageError::Io(format!(
            "opened directory seal changed kind: {}",
            ownership.path.display()
        )));
    }
    let mut seal_file = std::fs::File::from(seal_fd);
    let mut seal = Vec::new();
    seal_file.read_to_end(&mut seal).map_err(io_error)?;
    if seal != expected {
        return Err(StorageError::Io(format!(
            "opened directory seal does not match: {}",
            ownership.path.display()
        )));
    }
    Ok(())
}

#[cfg(all(
    test,
    any(target_vendor = "apple", target_os = "linux", target_os = "android")
))]
fn copy_open_directory_contents(
    source: &impl std::os::fd::AsFd,
    destination: &impl std::os::fd::AsFd,
    display_path: &Path,
    owned_root: bool,
    before_entry: &mut impl FnMut(&Path) -> Result<(), StorageError>,
) -> Result<(), StorageError> {
    use rustix::fs::{
        fstat, mkdirat, openat, readlinkat, statat, symlinkat, AtFlags, Dir, FileType, Mode, OFlags,
    };
    use std::os::unix::ffi::OsStrExt;
    let entries = Dir::read_from(source).map_err(|error| StorageError::Io(error.to_string()))?;
    for entry in entries {
        let entry = entry.map_err(|error| StorageError::Io(error.to_string()))?;
        let name = entry.file_name();
        if name.to_bytes() == b"." || name.to_bytes() == b".." {
            continue;
        }
        if owned_root && name.to_bytes() == OWNED_DIRECTORY_SEAL.as_bytes() {
            continue;
        }
        let entry_path = display_path.join(std::ffi::OsStr::from_bytes(name.to_bytes()));
        let snapshot = statat(source, name, AtFlags::SYMLINK_NOFOLLOW)
            .map_err(|error| StorageError::Io(error.to_string()))?;
        let snapshot_kind = FileType::from_raw_mode(snapshot.st_mode);
        if !snapshot_kind.is_file() && !snapshot_kind.is_dir() && !snapshot_kind.is_symlink() {
            return Err(StorageError::Io(format!(
                "unsupported directory-copy entry: {}",
                entry_path.display()
            )));
        }
        before_entry(&entry_path)?;
        if snapshot_kind.is_symlink() {
            let link = readlinkat(source, name, Vec::new())
                .map_err(|error| StorageError::Io(error.to_string()))?;
            let after = statat(source, name, AtFlags::SYMLINK_NOFOLLOW)
                .map_err(|error| StorageError::Io(error.to_string()))?;
            if snapshot.st_dev != after.st_dev
                || snapshot.st_ino != after.st_ino
                || FileType::from_raw_mode(after.st_mode) != snapshot_kind
            {
                return Err(StorageError::Io(format!(
                    "directory-copy entry changed during traversal: {}",
                    entry_path.display()
                )));
            }
            symlinkat(&link, destination, name)
                .map_err(|error| StorageError::Io(error.to_string()))?;
            continue;
        }

        let source_flags = OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC;
        let source_child = openat(source, name, source_flags, Mode::empty())
            .map_err(|error| StorageError::Io(error.to_string()))?;
        let opened = fstat(&source_child).map_err(|error| StorageError::Io(error.to_string()))?;
        let kind = FileType::from_raw_mode(opened.st_mode);
        if snapshot.st_dev != opened.st_dev
            || snapshot.st_ino != opened.st_ino
            || snapshot_kind != kind
        {
            return Err(StorageError::Io(format!(
                "directory-copy entry changed during traversal: {}",
                entry_path.display()
            )));
        }
        if kind.is_dir() {
            mkdirat(destination, name, Mode::from_raw_mode(0o700))
                .map_err(|error| StorageError::Io(error.to_string()))?;
            let flags = OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC;
            let destination_child = openat(destination, name, flags, Mode::empty())
                .map_err(|error| StorageError::Io(error.to_string()))?;
            copy_open_directory_contents(
                &source_child,
                &destination_child,
                &entry_path,
                false,
                before_entry,
            )?;
        } else if kind.is_file() {
            let destination_flags =
                OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL | OFlags::NOFOLLOW | OFlags::CLOEXEC;
            let destination_file = openat(
                destination,
                name,
                destination_flags,
                Mode::from_raw_mode(0o600),
            )
            .map_err(|error| StorageError::Io(error.to_string()))?;
            let mut source_file = std::fs::File::from(source_child);
            let mut destination_file = std::fs::File::from(destination_file);
            std::io::copy(&mut source_file, &mut destination_file).map_err(io_error)?;
            destination_file.sync_all().map_err(io_error)?;
        } else {
            unreachable!("supported snapshot kind was checked before opening")
        }
    }
    Ok(())
}

#[cfg(all(
    test,
    not(any(target_vendor = "apple", target_os = "linux", target_os = "android"))
))]
fn copy_owned_directory_payload(
    _source: &OwnedDirectoryTarget,
    _destination: &OwnedDirectoryTarget,
    _before_entry: &mut impl FnMut(&Path) -> Result<(), StorageError>,
) -> Result<(), StorageError> {
    Err(StorageError::Io(
        "safe anchored directory copy is unavailable on this platform".to_owned(),
    ))
}

/// While this value lives, this process holds the engine's exclusive lock on the source's `LOCK`
/// inode, taken through a descriptor opened by name without following links, and the source
/// directory is pinned. A `LOCK` that is not a single-link, empty, regular file is refused by
/// status before it is opened. `revalidate` detects replacement of the named directory or `LOCK`
/// and so prevents successful completion. The path is assumed to keep naming the same directory.
/// Whether the directory is a valid store is a separate step, and same-process aliasing between
/// stores and bind mounts are accepted residue (see `copy_database`). Dropping the value closes
/// the descriptor and releases the lock.
#[cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android"))]
pub(crate) struct ClosedSourceGuard {
    path: PathBuf,
    lock_name: &'static str,
    directory: std::os::fd::OwnedFd,
    lock: std::os::fd::OwnedFd,
}

#[cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android"))]
impl ClosedSourceGuard {
    /// Pins `source`, checks the lock file's shape by status, opens and locks it, and revalidates.
    /// A lock held elsewhere is `DatabaseBusy`; a source that is not a closed store is refused.
    pub(crate) fn acquire(
        source: &DatabaseTarget,
        lock_name: &'static str,
    ) -> Result<Self, StorageError> {
        use rustix::fs::{
            fcntl_lock, fstat, openat, statat, AtFlags, FlockOperation, Mode, OFlags,
        };
        use rustix::io::Errno;
        let path = source.path();
        let Some(TargetIdentity::Unix(expected)) = source.identity() else {
            return Err(source_changed(path, "directory"));
        };
        let directory = open_unix_measurement_path(path, directory_flags())?;
        let pinned = fstat(&directory).map_err(io_error)?;
        if (widen_identity(pinned.st_dev), pinned.st_ino) != (expected.volume, expected.object) {
            return Err(source_changed(path, "directory"));
        }
        let named = match statat(&directory, lock_name, AtFlags::SYMLINK_NOFOLLOW) {
            Ok(named) => named,
            Err(Errno::NOENT) => return Err(not_closed(path, "is missing")),
            Err(error) => return Err(io_error(error)),
        };
        ensure_lock_shape(&named, path)?;
        let flags = OFlags::RDWR | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC;
        let lock = openat(&directory, lock_name, flags, Mode::empty()).map_err(io_error)?;
        let held = fstat(&lock).map_err(io_error)?;
        if (held.st_dev, held.st_ino) != (named.st_dev, named.st_ino) {
            return Err(source_changed(path, "LOCK"));
        }
        ensure_lock_shape(&held, path)?;
        match fcntl_lock(&lock, FlockOperation::NonBlockingLockExclusive) {
            Ok(()) => {}
            Err(Errno::AGAIN | Errno::ACCESS) => {
                return Err(StorageError::DatabaseBusy {
                    path: path.to_path_buf(),
                })
            }
            Err(error) => return Err(io_error(error)),
        }
        let guard = Self {
            path: path.to_path_buf(),
            lock_name,
            directory,
            lock,
        };
        guard.revalidate()?;
        Ok(guard)
    }

    /// The pinned source directory, for scans that must not follow a link out of it.
    pub(crate) fn directory(&self) -> std::os::fd::BorrowedFd<'_> {
        std::os::fd::AsFd::as_fd(&self.directory)
    }

    /// The path still names the pinned directory, and the name still reaches the locked file as its
    /// only link. A failure means the lock held is no longer the one a new opener would meet.
    pub(crate) fn revalidate(&self) -> Result<(), StorageError> {
        use rustix::fs::{fstat, statat, AtFlags};
        let pinned = fstat(&self.directory).map_err(io_error)?;
        let named_directory = open_unix_measurement_path(&self.path, directory_flags())
            .and_then(|named| fstat(&named).map_err(io_error))
            .map_err(|_| source_changed(&self.path, "directory"))?;
        if (pinned.st_dev, pinned.st_ino) != (named_directory.st_dev, named_directory.st_ino) {
            return Err(source_changed(&self.path, "directory"));
        }
        let held = fstat(&self.lock).map_err(io_error)?;
        let named = statat(&self.directory, self.lock_name, AtFlags::SYMLINK_NOFOLLOW)
            .map_err(|_| source_changed(&self.path, "LOCK"))?;
        if (held.st_dev, held.st_ino) != (named.st_dev, named.st_ino) || named.st_nlink != 1 {
            return Err(source_changed(&self.path, "LOCK"));
        }
        Ok(())
    }
}

#[cfg(not(any(target_vendor = "apple", target_os = "linux", target_os = "android")))]
pub(crate) struct ClosedSourceGuard;

#[cfg(not(any(target_vendor = "apple", target_os = "linux", target_os = "android")))]
impl ClosedSourceGuard {
    pub(crate) fn acquire(_: &DatabaseTarget, _: &'static str) -> Result<Self, StorageError> {
        Err(StorageError::Io(
            "safe anchored directory copy is unavailable on this platform".to_owned(),
        ))
    }

    pub(crate) fn revalidate(&self) -> Result<(), StorageError> {
        Ok(())
    }
}

/// A closed store's lock file is a regular file with one link and no bytes.
#[cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android"))]
fn ensure_lock_shape(status: &rustix::fs::Stat, path: &Path) -> Result<(), StorageError> {
    use rustix::fs::FileType;
    if !FileType::from_raw_mode(status.st_mode).is_file() {
        Err(not_closed(path, "is not a regular file"))
    } else if status.st_nlink != 1 {
        Err(not_closed(path, "has other links"))
    } else if status.st_size != 0 {
        Err(not_closed(path, "is not empty"))
    } else {
        Ok(())
    }
}

#[cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android"))]
fn not_closed(path: &Path, reason: &str) -> StorageError {
    StorageError::Io(format!(
        "copy source is not a closed store, its LOCK {reason}: {}",
        path.display()
    ))
}

#[cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android"))]
fn source_changed(path: &Path, what: &str) -> StorageError {
    StorageError::Io(format!(
        "copy source {what} changed while it was held: {}",
        path.display()
    ))
}

#[cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android"))]
fn directory_flags() -> rustix::fs::OFlags {
    use rustix::fs::OFlags;
    OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC
}

fn acquire_copy_locks(
    source: &DatabaseTarget,
    destination: &DatabaseTarget,
) -> Result<(PathLock, PathLock), StorageError> {
    let (first, second) = if source.lock_identity() < destination.lock_identity() {
        (source, destination)
    } else {
        (destination, source)
    };
    let first_lock = PathLock::acquire(first)?;
    let second_lock = PathLock::acquire(second)?;
    Ok((first_lock, second_lock))
}

fn validate_locked_copy_target(
    before_lock: &DatabaseTarget,
    after_lock: &DatabaseTarget,
    endpoint: &str,
) -> Result<(), StorageError> {
    if before_lock.lock_identity() != after_lock.lock_identity()
        || before_lock.kind() != after_lock.kind()
    {
        return Err(StorageError::Io(format!(
            "copy {endpoint} changed during admission: {}",
            before_lock.path().display()
        )));
    }
    Ok(())
}

#[cfg(test)]
fn create_owned_directory_attempt(
    destination: &Path,
) -> Result<OwnedDirectoryTarget, StorageError> {
    create_owned_directory_attempt_with(destination, false, &mut |_| Ok(()), &mut |_| Ok(()))
}

/// Makes a private, pinned staging directory beside `destination`. A sealed directory (`store`
/// false) gets a random seal file; a store gets its engine lock instead and no seal.
fn create_owned_directory_attempt_with(
    destination: &Path,
    store: bool,
    before_pin: &mut impl FnMut(&Path) -> Result<(), StorageError>,
    after_create: &mut impl FnMut(&Path) -> Result<(), StorageError>,
) -> Result<OwnedDirectoryTarget, StorageError> {
    let parent = destination
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let canonical_parent = parent
        .canonicalize()
        .map_err(|error| StorageError::Io(format!("canonicalize {}: {error}", parent.display())))?;
    for _ in 0..16 {
        let mut random = [0u8; 16];
        getrandom::getrandom(&mut random)
            .map_err(|error| StorageError::Io(format!("OS RNG: {error}")))?;
        let suffix: String = random.iter().map(|byte| format!("{byte:02x}")).collect();
        let name = format!(".grax-copy-dir-{suffix}");
        let staging = parent.join(&name);
        // The name is claimed before the directory exists, under the canonical parent and the
        // candidate name as they will be, so nothing can claim it in between.
        let lock_identity = canonical_parent.join(&name);
        let missing = DatabaseTarget::Missing {
            path: staging.clone(),
            lock_identity: lock_identity.clone(),
        };
        let registration = match PathLock::acquire(&missing) {
            Ok(claim) => claim,
            Err(StorageError::DatabaseBusy { .. }) => continue,
            Err(error) => return Err(error),
        };
        let mut builder = std::fs::DirBuilder::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            builder.mode(0o700);
        }
        match builder.create(&staging) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(error) => return Err(copy_io_error(error)),
        }
        let (pin, identity) = match before_pin(&staging).and_then(|()| open_directory_pin(&staging))
        {
            Ok(opened) => opened,
            Err(error) => {
                return Err(StorageError::Io(format!(
                    "{error}; retaining unverified private directory attempt {}",
                    staging.display()
                )));
            }
        };
        if let Err(error) = after_create(&staging) {
            let cleanup = remove_owned_directory_in_place(&staging, identity, &mut |_| Ok(()));
            return Err(combine_allocation_failure(
                error, cleanup, &staging, identity,
            ));
        }
        let (seal, lock) = match install_marker(&staging, &pin, store) {
            Ok(marker) => marker,
            Err(error) => {
                let cleanup = remove_owned_directory_in_place(&staging, identity, &mut |_| Ok(()));
                return Err(combine_allocation_failure(
                    error, cleanup, &staging, identity,
                ));
            }
        };
        let ownership = OwnedDirectoryTarget {
            path: staging.clone(),
            lock_identity,
            seal,
            identity,
            pin,
            lock,
            #[cfg(not(windows))]
            quarantine: Default::default(),
            registration: Some(registration),
        };
        if let Err(error) = validate_owned_directory(&staging, &ownership) {
            let cleanup = remove_owned_directory_in_place(&staging, identity, &mut |_| Ok(()));
            return Err(combine_allocation_failure(
                error, cleanup, &staging, identity,
            ));
        }
        return Ok(ownership);
    }
    Err(StorageError::Io(
        "could not allocate private directory copy attempt".to_owned(),
    ))
}

/// What a new attempt directory holds to show it is ours: a random seal file, or for a store its
/// engine lock, created once and exclusively through the pinned directory, taken, and kept held
/// through the descriptor returned.
fn install_marker(
    staging: &Path,
    pin: &DirectoryPin,
    store: bool,
) -> Result<(Option<[u8; 32]>, Option<std::fs::File>), StorageError> {
    if store {
        return create_store_lock(pin).map(|lock| (None, Some(lock)));
    }
    let mut seal = [0u8; 32];
    getrandom::getrandom(&mut seal)
        .map_err(|error| StorageError::Io(format!("OS RNG: {error}")))?;
    let mut seal_file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(staging.join(OWNED_DIRECTORY_SEAL))
        .map_err(io_error)?;
    std::io::Write::write_all(&mut seal_file, &seal).map_err(io_error)?;
    seal_file.sync_all().map_err(io_error)?;
    Ok((Some(seal), None))
}

#[cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android"))]
fn create_store_lock(pin: &DirectoryPin) -> Result<std::fs::File, StorageError> {
    use rustix::fs::{fcntl_lock, openat, FlockOperation, Mode, OFlags};
    let flags = OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL | OFlags::NOFOLLOW | OFlags::CLOEXEC;
    let fd = openat(&pin.0, "LOCK", flags, Mode::from_raw_mode(0o600)).map_err(copy_io_error)?;
    let lock = std::fs::File::from(fd);
    fcntl_lock(&lock, FlockOperation::NonBlockingLockExclusive).map_err(io_error)?;
    Ok(lock)
}

#[cfg(not(any(target_vendor = "apple", target_os = "linux", target_os = "android")))]
fn create_store_lock(_pin: &DirectoryPin) -> Result<std::fs::File, StorageError> {
    Err(StorageError::Io(
        "safe anchored directory copy is unavailable on this platform".to_owned(),
    ))
}

fn combine_allocation_failure(
    primary: StorageError,
    cleanup: Result<(), StorageError>,
    staging: &Path,
    identity: DirectoryIdentity,
) -> StorageError {
    match cleanup {
        Ok(()) => primary,
        Err(cleanup_error) => retained_or_unknown(
            StorageError::Io(format!(
                "{primary}; directory attempt allocation cleanup also failed: {cleanup_error}"
            )),
            staging,
            identity,
        ),
    }
}

fn cleanup_after_copy_failure(
    primary: StorageError,
    attempt: &mut DatabaseCopyAttempt,
    cleanup: &mut impl FnMut(&mut DatabaseCopyAttempt) -> Result<(), StorageError>,
) -> Result<(), StorageError> {
    Err(copy_failure_with_cleanup(primary, attempt, cleanup))
}

fn copy_failure_with_cleanup(
    primary: StorageError,
    attempt: &mut DatabaseCopyAttempt,
    cleanup: &mut impl FnMut(&mut DatabaseCopyAttempt) -> Result<(), StorageError>,
) -> StorageError {
    match cleanup(attempt) {
        Ok(()) => primary,
        Err(cleanup_error) => StorageError::Io(format!(
            "{primary}; copy staging cleanup also failed: {cleanup_error}"
        )),
    }
}

/// The bytes free to an unprivileged writer on the file system `status` describes: the blocks
/// free to it (not those free to a privileged one, and not the file system's size), each as large
/// as the fragment size the counts are in. `None` when the product does not fit.
#[cfg(unix)]
pub(super) fn unprivileged_free_bytes(status: &rustix::fs::StatVfs) -> Option<u64> {
    status.f_bavail.checked_mul(status.f_frsize)
}

pub(super) fn io_error(error: impl std::fmt::Display) -> StorageError {
    StorageError::Io(error.to_string())
}

/// A failed system call as a storage error: a full device is [`StorageError::NoSpace`], so the
/// copy reports it as the store-degraded condition it is; anything else keeps its text.
pub(super) fn copy_io_error(error: impl Into<std::io::Error>) -> StorageError {
    let error = error.into();
    match error.kind() {
        std::io::ErrorKind::StorageFull => StorageError::NoSpace,
        _ => StorageError::Io(error.to_string()),
    }
}

/// A failure with the context a message gives it, except a full device, which stays the typed
/// error it is.
fn with_context(
    error: StorageError,
    context: impl FnOnce(&StorageError) -> String,
) -> StorageError {
    match error {
        StorageError::NoSpace => error,
        other => StorageError::Io(context(&other)),
    }
}

#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "private owned-directory fixture authority; production directory attempts use direct transactional allocation"
    )
)]
pub fn claim_owned_directory(path: &Path) -> Result<OwnedDirectoryTarget, StorageError> {
    let missing = resolve_portable_target(path)?;
    if !matches!(missing, DatabaseTarget::Missing { .. })
        || missing.path() != missing.lock_identity()
        || missing.path().parent().is_none()
        || path_traverses_symlink(path)?
    {
        return Err(StorageError::Io(format!(
            "owned directory root must be an absent exact canonical target: {}",
            path.display()
        )));
    }

    let mut seal = [0u8; 32];
    getrandom::getrandom(&mut seal)
        .map_err(|error| StorageError::Io(format!("OS RNG: {error}")))?;
    let staging = create_private_staging(
        path.parent().expect("claim validation requires a parent"),
        ".grax-claim",
    )?;
    let (pin, identity) = open_directory_pin(&staging)?;
    let seal_path = staging.join(OWNED_DIRECTORY_SEAL);
    let mut seal_file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&seal_path)
        .map_err(|error| StorageError::Io(error.to_string()))?;
    std::io::Write::write_all(&mut seal_file, &seal)
        .map_err(|error| StorageError::Io(error.to_string()))?;
    seal_file
        .sync_all()
        .map_err(|error| StorageError::Io(error.to_string()))?;
    if opened_directory_identity(&staging)? != identity {
        return Err(StorageError::Io(format!(
            "private directory identity changed before publication: {}",
            staging.display()
        )));
    }
    rename_no_replace(&staging, path)?;

    let created = resolve_portable_target(path)?;
    let DatabaseTarget::ExistingDirectory { lock_identity, .. } = created else {
        return Err(StorageError::Io(format!(
            "owned directory root did not become a directory: {}",
            path.display()
        )));
    };
    let ownership = OwnedDirectoryTarget {
        path: path.to_path_buf(),
        lock_identity,
        seal: Some(seal),
        identity,
        pin,
        lock: None,
        #[cfg(not(windows))]
        quarantine: Default::default(),
        registration: None,
    };
    validate_owned_directory(path, &ownership)?;
    Ok(ownership)
}

#[cfg(test)]
thread_local! {
    /// The paths whose parent this thread flushed.
    pub(crate) static FLUSHED_PARENTS_OF: std::cell::RefCell<Vec<PathBuf>> = Default::default();
}

/// Flushes the directory holding `path`; only a directory is opened (never a file put there).
pub(crate) fn flush_parent(path: &Path) -> Result<(), StorageError> {
    let parent = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    open_directory_pin(parent)
        .and_then(|(pin, _)| pin.sync())
        .map_err(|error| {
            with_context(error, |error| {
                format!("flush of {}: {error}", parent.display())
            })
        })
        .inspect(|()| {
            #[cfg(test)]
            FLUSHED_PARENTS_OF.with_borrow_mut(|paths| paths.push(path.to_path_buf()));
        })
}

/// Removes a published attempt under the copy's own claim on it, never restoring; flushes after.
fn roll_back_published(
    owned: &OwnedDirectoryTarget,
    at: &mut impl FnMut(PublicationStep, &Path) -> Result<(), StorageError>,
) -> Result<(), StorageError> {
    let target = resolve_portable_target(&owned.path)
        .map_err(|error| unverified(error, &owned.path, owned))?;
    destroy_directory_payload_with(&target, owned, false, at)?;
    at(PublicationStep::RollbackFlush, &owned.path)
        .and_then(|()| flush_parent(&owned.lock_identity))
}

pub fn destroy_owned_directory(ownership: &OwnedDirectoryTarget) -> Result<(), StorageError> {
    destroy_owned_directory_with_hook(ownership, &mut |_, _| Ok(()))
}

fn destroy_owned_directory_with_hook(
    ownership: &OwnedDirectoryTarget,
    at: &mut impl FnMut(PublicationStep, &Path) -> Result<(), StorageError>,
) -> Result<(), StorageError> {
    let target = resolve_portable_target(&ownership.path)
        .map_err(|error| retained_or_unknown(error, &ownership.path, ownership.identity))?;
    let _path_lock = match ownership.registration {
        Some(_) => None,
        None => Some(PathLock::acquire(&target)?),
    };
    // A sealed fixture directory that is part removed is put back; a store attempt never is.
    let restore = ownership.seal.is_some();
    destroy_directory_payload_with(&target, ownership, restore, at)
}

pub(super) fn path_traverses_symlink(path: &Path) -> Result<bool, StorageError> {
    let absolute = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()
            .map_err(|error| StorageError::Io(error.to_string()))?
            .join(path)
    };
    let mut traversed = PathBuf::new();
    for component in absolute.components() {
        traversed.push(component.as_os_str());
        match std::fs::symlink_metadata(&traversed) {
            Ok(metadata) if metadata.file_type().is_symlink() => return Ok(true),
            Ok(_) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(false),
            Err(error) => return Err(StorageError::Io(error.to_string())),
        }
    }
    Ok(false)
}

#[cfg(test)]
pub(super) fn destroy_directory_target(
    target: &DatabaseTarget,
    ownership: Option<&OwnedDirectoryTarget>,
) -> Result<(), StorageError> {
    let Some(ownership) = ownership else {
        return Err(StorageError::Io(format!(
            "directory database target is not owned: {}",
            target.path().display()
        )));
    };
    destroy_directory_payload_with(target, ownership, ownership.seal.is_some(), &mut |_, _| {
        Ok(())
    })
}

fn destroy_directory_payload_with(
    target: &DatabaseTarget,
    ownership: &OwnedDirectoryTarget,
    restore: bool,
    at: &mut impl FnMut(PublicationStep, &Path) -> Result<(), StorageError>,
) -> Result<(), StorageError> {
    // Every check made before anything is moved reports what is at the path, or that it is unknown.
    let unchecked = |error| unverified(error, target.path(), ownership);
    if path_traverses_symlink(target.path()).map_err(unchecked)?
        || target.path() != ownership.path
        || target.lock_identity() != ownership.lock_identity
        || target.path().parent().is_none()
    {
        return Err(unchecked(StorageError::Io(format!(
            "directory ownership does not match exact target {}",
            target.path().display()
        ))));
    }
    match target {
        DatabaseTarget::Missing { .. } => Ok(()),
        DatabaseTarget::ExistingDirectory { .. } => {
            validate_owned_directory(target.path(), ownership).map_err(unchecked)?;
            quarantine_and_remove_owned_directory(target.path(), ownership, restore, at)
        }
        DatabaseTarget::ExistingFile { .. } | DatabaseTarget::ExistingOther { .. } => {
            Err(unchecked(StorageError::Io(format!(
                "owned directory target changed kind: {}",
                target.path().display()
            ))))
        }
    }
}

fn validate_owned_directory(
    root: &Path,
    ownership: &OwnedDirectoryTarget,
) -> Result<(), StorageError> {
    ownership.pin.verify(ownership.identity)?;
    if opened_directory_identity(root)? != ownership.identity {
        return Err(StorageError::Io(format!(
            "owned directory identity changed: {}",
            root.display()
        )));
    }
    let Some(seal) = &ownership.seal else {
        return Ok(());
    };
    let seal_path = root.join(OWNED_DIRECTORY_SEAL);
    let metadata = std::fs::symlink_metadata(&seal_path)
        .map_err(|error| StorageError::Io(error.to_string()))?;
    if !metadata.file_type().is_file()
        || std::fs::read(&seal_path).map_err(|error| StorageError::Io(error.to_string()))? != *seal
    {
        return Err(StorageError::Io(format!(
            "directory ownership seal does not match target {}",
            root.display()
        )));
    }
    Ok(())
}

#[cfg(not(windows))]
fn quarantine_and_remove_owned_directory(
    root: &Path,
    ownership: &OwnedDirectoryTarget,
    restore: bool,
    at: &mut impl FnMut(PublicationStep, &Path) -> Result<(), StorageError>,
) -> Result<(), StorageError> {
    let parent = root.parent().ok_or_else(|| {
        StorageError::Io(format!(
            "refusing to destroy filesystem root {}",
            root.display()
        ))
    })?;
    let quarantine = create_private_staging(parent, ".grax-destroy")
        .map_err(|error| retained_or_unknown(error, root, ownership.identity))?;
    let staged = quarantine.join("database-root");
    // Claimed before anything is moved in; if residue is left, the token keeps the claim.
    let registration = at(PublicationStep::QuarantineRegistration, &quarantine)
        .and_then(|()| register_quarantine(ownership, &quarantine, &staged))
        .map_err(|error| unmoved(error, root, ownership, &quarantine))?;
    let moved =
        at(PublicationStep::QuarantineRename, root).and_then(|()| rename_no_replace(root, &staged));
    if let Err(error) = moved {
        let removed = std::fs::remove_dir(&quarantine);
        let error = unmoved(error, root, ownership, &quarantine);
        return Err(match removed {
            Ok(()) => error,
            Err(failure) => StorageError::Io(format!(
                "{error}; quarantine removal also failed: {failure}"
            )),
        });
    }
    let checked = at(PublicationStep::Quarantined, &staged)
        .and_then(|()| validate_owned_directory(&staged, ownership));
    if let Err(error) = checked {
        let result = settle_removal(Err(error), &staged, root, ownership.identity, restore);
        let removed = std::fs::remove_dir(&quarantine);
        let result = after_quarantine(
            result,
            removed.map_err(|error| StorageError::Io(error.to_string())),
            &quarantine,
        );
        keep_claim(ownership, registration, &staged);
        return result;
    }

    let result = remove_and_settle(&staged, root, ownership, restore, at);
    let quarantine_result =
        std::fs::remove_dir(&quarantine).map_err(|error| StorageError::Io(error.to_string()));
    let result = after_quarantine(result, quarantine_result, &quarantine);
    keep_claim(ownership, registration, &staged);
    result
}

/// Composes the outcome of the removal with that of removing the quarantine directory.
#[cfg(not(windows))]
fn after_quarantine(
    result: Result<(), StorageError>,
    removed: Result<(), StorageError>,
    quarantine: &Path,
) -> Result<(), StorageError> {
    match (result, removed) {
        (result, Ok(())) => result,
        (Ok(()), Err(error)) => Err(retained_at(error, quarantine)),
        (Err(first), Err(error)) => Err(StorageError::Io(format!(
            "{first}; quarantine removal also failed: {}",
            retained_at(error, quarantine)
        ))),
    }
}

#[cfg(windows)]
fn quarantine_and_remove_owned_directory(
    root: &Path,
    ownership: &OwnedDirectoryTarget,
    restore: bool,
    at: &mut impl FnMut(PublicationStep, &Path) -> Result<(), StorageError>,
) -> Result<(), StorageError> {
    let parent = root.parent().ok_or_else(|| {
        StorageError::Io(format!(
            "refusing to destroy filesystem root {}",
            root.display()
        ))
    })?;
    let staged = random_private_sibling(parent, ".grax-destroy")?;
    rename_no_replace(root, &staged)?;
    if let Err(error) = validate_owned_directory(&staged, ownership) {
        let _ = rename_no_replace(&staged, root);
        return Err(error);
    }

    remove_and_settle(&staged, root, ownership, restore, at)
}

/// Claims `staged` inside `quarantine` under the owned directory's canonical parent.
#[cfg(not(windows))]
fn register_quarantine(
    ownership: &OwnedDirectoryTarget,
    quarantine: &Path,
    staged: &Path,
) -> Result<PathLock, StorageError> {
    let canonical = ownership
        .lock_identity
        .parent()
        .zip(quarantine.file_name())
        .map(|(parent, name)| parent.join(name).join("database-root"))
        .ok_or_else(|| StorageError::Io("quarantine has no canonical parent".to_owned()))?;
    PathLock::acquire(&DatabaseTarget::Missing {
        path: staged.to_path_buf(),
        lock_identity: canonical,
    })
}

/// Removes the quarantined tree. A failure leaves it for [`settle_removal`] to classify.
fn remove_and_settle(
    staged: &Path,
    root: &Path,
    ownership: &OwnedDirectoryTarget,
    restore: bool,
    at: &mut impl FnMut(PublicationStep, &Path) -> Result<(), StorageError>,
) -> Result<(), StorageError> {
    let result = remove_owned_directory_in_place(staged, ownership.identity, &mut |entry| {
        at(PublicationStep::Removal, entry)
    });
    settle_removal(result, staged, root, ownership.identity, restore)
}

/// After a failed removal, what is at `staged` decides. Nothing there: done. An object that is not
/// the attempt's directory, or any object when `restore`, is put back at `root` without replacing
/// anything, and a failed putting back is reported. Its own half-removed directory stays, named.
fn settle_removal(
    result: Result<(), StorageError>,
    staged: &Path,
    root: &Path,
    identity: DirectoryIdentity,
    restore: bool,
) -> Result<(), StorageError> {
    let Err(error) = result else {
        return Ok(());
    };
    match (is_gone(staged), is_not_ours(staged, identity) || restore) {
        (true, _) => Err(error),
        (false, true) => Err(restoration_report(
            error,
            rename_no_replace(staged, root),
            root,
            staged,
            identity,
        )),
        (false, false) => Err(retained_or_unknown(error, staged, identity)),
    }
}

/// Whether `path` is known not to be the directory with `identity` (unreadable is not known).
fn is_not_ours(path: &Path, identity: DirectoryIdentity) -> bool {
    match std::fs::symlink_metadata(path) {
        Ok(metadata) if !metadata.is_dir() => true,
        Ok(_) => matches!(open_directory_pin(path), Ok((_, found)) if found != identity),
        Err(_) => false,
    }
}

/// `error`, and if putting `staged` back at `root` failed: that failure, what it is, where it is.
fn restoration_report(
    error: StorageError,
    restored: Result<(), StorageError>,
    root: &Path,
    staged: &Path,
    identity: DirectoryIdentity,
) -> StorageError {
    let Err(failure) = restored else {
        return error;
    };
    let what = match is_not_ours(staged, identity) {
        true => "an object that is not the attempt's directory",
        false => "an object whose identity is not established",
    };
    retained_at(
        StorageError::Io(format!(
            "{error}; restoring {what} to {} failed: {failure}",
            root.display()
        )),
        staged,
    )
}

/// `error`, with where what it was acting on remains.
fn retained_at(error: StorageError, location: &Path) -> StorageError {
    StorageError::Io(format!("{error}; retained at {}", location.display()))
}

/// `error`, with where the attempt remains only when `path` still is its directory; otherwise that
/// the state of `path` is unknown, so another object there is never named as the attempt.
fn retained_or_unknown(
    error: StorageError,
    path: &Path,
    identity: DirectoryIdentity,
) -> StorageError {
    match opened_directory_identity(path) {
        Ok(found) if found == identity => retained_at(error, path),
        _ => StorageError::Io(format!("{error}; state of {} unknown", path.display())),
    }
}

/// `error`, naming `location` as well when something is still there.
#[cfg(not(windows))]
fn retained_if_present(error: StorageError, location: &Path) -> StorageError {
    match is_gone(location) {
        true => error,
        false => retained_at(error, location),
    }
}

/// `error` for a failed check before the move: `replaced` if known not ours, else state unknown.
fn unverified(error: StorageError, path: &Path, ownership: &OwnedDirectoryTarget) -> StorageError {
    let what = match ownership.registration {
        Some(_) => "staging directory",
        None => "destination",
    };
    match is_not_ours(path, ownership.identity) {
        true => StorageError::Io(format!("{what} replaced: {error}")),
        false => StorageError::Io(format!("{error}; state of {} unknown", path.display())),
    }
}

/// `error` for a failure before the move: where the directory remains, and the quarantine if any.
#[cfg(not(windows))]
fn unmoved(
    error: StorageError,
    root: &Path,
    ownership: &OwnedDirectoryTarget,
    quarantine: &Path,
) -> StorageError {
    retained_if_present(
        retained_or_unknown(error, root, ownership.identity),
        quarantine,
    )
}

/// Hands the claim on the quarantined pathname to the token when something remains at `staged`.
#[cfg(not(windows))]
fn keep_claim(ownership: &OwnedDirectoryTarget, claim: PathLock, staged: &Path) {
    if !is_gone(staged) {
        let mut kept = ownership
            .quarantine
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        kept.push(claim);
    }
}

/// Whether nothing is at `path`; a path whose status cannot be read counts as still there.
fn is_gone(path: &Path) -> bool {
    matches!(
        std::fs::symlink_metadata(path),
        Err(status) if status.kind() == std::io::ErrorKind::NotFound
    )
}

#[cfg(windows)]
fn random_private_sibling(parent: &Path, prefix: &str) -> Result<PathBuf, StorageError> {
    let mut random = [0u8; 16];
    getrandom::getrandom(&mut random)
        .map_err(|error| StorageError::Io(format!("OS RNG: {error}")))?;
    let suffix: String = random.iter().map(|byte| format!("{byte:02x}")).collect();
    Ok(parent.join(format!("{prefix}-{suffix}")))
}

fn create_private_staging(parent: &Path, prefix: &str) -> Result<PathBuf, StorageError> {
    for _ in 0..16 {
        let mut random = [0u8; 16];
        getrandom::getrandom(&mut random)
            .map_err(|error| StorageError::Io(format!("OS RNG: {error}")))?;
        let suffix: String = random.iter().map(|byte| format!("{byte:02x}")).collect();
        let path = parent.join(format!("{prefix}-{suffix}"));
        let mut builder = std::fs::DirBuilder::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            builder.mode(0o700);
        }
        match builder.create(&path) {
            Ok(()) => return Ok(path),
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(error) => return Err(StorageError::Io(error.to_string())),
        }
    }
    Err(StorageError::Io(
        "could not allocate private destruction quarantine".to_owned(),
    ))
}

#[cfg(any(
    target_vendor = "apple",
    target_os = "linux",
    target_os = "android",
    target_os = "redox"
))]
fn rename_no_replace(source: &Path, destination: &Path) -> Result<(), StorageError> {
    use rustix::fs::{renameat_with, RenameFlags, CWD};
    renameat_with(CWD, source, CWD, destination, RenameFlags::NOREPLACE).map_err(
        |error| match error {
            rustix::io::Errno::NOSPC => StorageError::NoSpace,
            other => StorageError::Io(other.to_string()),
        },
    )
}

#[cfg(windows)]
fn rename_no_replace(source: &Path, destination: &Path) -> Result<(), StorageError> {
    use fence_windows::MutationRoot;

    let source_parent = source.parent().ok_or_else(|| {
        StorageError::Io(format!("rename source has no parent: {}", source.display()))
    })?;
    if destination.parent() != Some(source_parent) {
        return Err(StorageError::Io(format!(
            "Windows no-replace rename requires one parent: {} -> {}",
            source.display(),
            destination.display()
        )));
    }
    let source_name = source.file_name().ok_or_else(|| {
        StorageError::Io(format!(
            "rename source has no final name: {}",
            source.display()
        ))
    })?;
    let destination_name = destination.file_name().ok_or_else(|| {
        StorageError::Io(format!(
            "rename destination has no final name: {}",
            destination.display()
        ))
    })?;
    let parent = MutationRoot::open(source_parent).map_err(io_error)?;
    parent
        .directory()
        .rename_child_noreplace(source_name, destination_name)
        .map_err(io_error)
}

#[cfg(not(any(
    target_vendor = "apple",
    target_os = "linux",
    target_os = "android",
    target_os = "redox",
    windows
)))]
fn rename_no_replace(_source: &Path, _destination: &Path) -> Result<(), StorageError> {
    Err(StorageError::Io(
        "atomic no-replace directory publication is unavailable on this platform".to_owned(),
    ))
}

#[cfg(unix)]
fn open_directory_pin(path: &Path) -> Result<(DirectoryPin, DirectoryIdentity), StorageError> {
    use rustix::fs::{fstat, open, Mode, OFlags};
    let fd = open(
        path,
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::empty(),
    )
    .map_err(|error| StorageError::Io(error.to_string()))?;
    let stat = fstat(&fd).map_err(|error| StorageError::Io(error.to_string()))?;
    let identity = DirectoryIdentity {
        volume: widen_identity(stat.st_dev),
        object: widen_identity(stat.st_ino),
    };
    Ok((DirectoryPin(fd), identity))
}

#[cfg(not(unix))]
fn open_directory_pin(path: &Path) -> Result<(DirectoryPin, DirectoryIdentity), StorageError> {
    opened_directory_identity(path).map(|identity| (DirectoryPin, identity))
}

#[cfg(unix)]
fn opened_directory_identity(path: &Path) -> Result<DirectoryIdentity, StorageError> {
    open_directory_pin(path).map(|(_, identity)| identity)
}

#[cfg(windows)]
fn opened_directory_identity(path: &Path) -> Result<DirectoryIdentity, StorageError> {
    use std::os::windows::fs::MetadataExt;
    let metadata = std::fs::metadata(path).map_err(|error| StorageError::Io(error.to_string()))?;
    Ok(DirectoryIdentity {
        volume: metadata.volume_serial_number().ok_or_else(|| {
            StorageError::Io(format!(
                "directory volume identity unavailable: {}",
                path.display()
            ))
        })? as u64,
        object: metadata.file_index().ok_or_else(|| {
            StorageError::Io(format!(
                "directory file identity unavailable: {}",
                path.display()
            ))
        })?,
    })
}

#[cfg(not(any(unix, windows)))]
fn opened_directory_identity(path: &Path) -> Result<DirectoryIdentity, StorageError> {
    Err(StorageError::Io(format!(
        "stable directory identity is unavailable on this platform: {}",
        path.display()
    )))
}

#[cfg(unix)]
fn remove_owned_directory_in_place(
    root: &Path,
    identity: DirectoryIdentity,
    before_remove: &mut impl FnMut(&Path) -> Result<(), StorageError>,
) -> Result<(), StorageError> {
    use rustix::fs::{fstat, open, openat, statat, unlinkat, AtFlags, Mode, OFlags};
    let parent = root.parent().ok_or_else(|| {
        StorageError::Io(format!(
            "refusing to destroy filesystem root {}",
            root.display()
        ))
    })?;
    let name = root.file_name().ok_or_else(|| {
        StorageError::Io(format!(
            "directory target has no final component: {}",
            root.display()
        ))
    })?;
    let flags = OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC;
    let parent_fd =
        open(parent, flags, Mode::empty()).map_err(|error| StorageError::Io(error.to_string()))?;
    let root_fd = openat(&parent_fd, name, flags, Mode::empty())
        .map_err(|error| StorageError::Io(error.to_string()))?;
    let stat = fstat(&root_fd).map_err(|error| StorageError::Io(error.to_string()))?;
    if widen_identity(stat.st_dev) != identity.volume
        || widen_identity(stat.st_ino) != identity.object
    {
        return Err(StorageError::Io(format!(
            "owned directory identity changed: {}",
            root.display()
        )));
    }
    remove_open_directory_contents(&root_fd, root, true, before_remove)?;
    let final_stat = statat(&parent_fd, name, AtFlags::SYMLINK_NOFOLLOW)
        .map_err(|error| StorageError::Io(error.to_string()))?;
    if widen_identity(final_stat.st_dev) != identity.volume
        || widen_identity(final_stat.st_ino) != identity.object
    {
        return Err(StorageError::Io(format!(
            "owned directory identity changed before removal: {}",
            root.display()
        )));
    }
    unlinkat(&parent_fd, name, AtFlags::REMOVEDIR)
        .map_err(|error| StorageError::Io(error.to_string()))
}

#[cfg(unix)]
fn remove_open_directory_contents(
    directory: &impl std::os::fd::AsFd,
    display_path: &Path,
    owned_root: bool,
    before_remove: &mut impl FnMut(&Path) -> Result<(), StorageError>,
) -> Result<(), StorageError> {
    use rustix::fs::{openat, unlinkat, AtFlags, Dir, Mode, OFlags};
    use std::os::unix::ffi::OsStrExt;
    let flags = OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC;
    let entries = Dir::read_from(directory).map_err(|error| StorageError::Io(error.to_string()))?;
    let mut retained_seal = None;
    for entry in entries {
        let entry = entry.map_err(|error| StorageError::Io(error.to_string()))?;
        let name = entry.file_name();
        if name.to_bytes() == b"." || name.to_bytes() == b".." {
            continue;
        }
        if owned_root && name.to_bytes() == OWNED_DIRECTORY_SEAL.as_bytes() {
            retained_seal = Some(name.to_owned());
            continue;
        }
        let entry_path = display_path.join(std::ffi::OsStr::from_bytes(name.to_bytes()));
        before_remove(&entry_path)?;
        match openat(directory, name, flags, Mode::empty()) {
            Ok(child) => {
                remove_open_directory_contents(&child, &entry_path, false, before_remove)?;
                unlinkat(directory, name, AtFlags::REMOVEDIR)
                    .map_err(|error| StorageError::Io(error.to_string()))?;
            }
            Err(_) => unlinkat(directory, name, AtFlags::empty())
                .map_err(|error| StorageError::Io(error.to_string()))?,
        }
    }
    if let Some(seal) = retained_seal {
        unlinkat(directory, &seal, AtFlags::empty())
            .map_err(|error| StorageError::Io(error.to_string()))?;
    }
    Ok(())
}

#[cfg(not(unix))]
fn remove_owned_directory_in_place(
    root: &Path,
    identity: DirectoryIdentity,
    before_remove: &mut impl FnMut(&Path) -> Result<(), StorageError>,
) -> Result<(), StorageError> {
    if opened_directory_identity(root)? != identity {
        return Err(StorageError::Io(format!(
            "owned directory identity changed: {}",
            root.display()
        )));
    }
    before_remove(root)?;
    std::fs::remove_dir_all(root).map_err(|error| StorageError::Io(error.to_string()))
}

pub(super) fn resolve_portable_target(path: &Path) -> Result<DatabaseTarget, StorageError> {
    let path = path.to_path_buf();
    let lock_identity = canonical_lock_identity(&path)?;
    match std::fs::metadata(&path) {
        Ok(metadata) if metadata.is_file() => {
            let identity = resolved_target_identity(&metadata, &path)?;
            Ok(DatabaseTarget::ExistingFile {
                path,
                lock_identity,
                identity,
            })
        }
        Ok(metadata) if metadata.is_dir() => {
            let identity = resolved_target_identity(&metadata, &path)?;
            Ok(DatabaseTarget::ExistingDirectory {
                path,
                lock_identity,
                identity,
            })
        }
        Ok(metadata) => {
            let identity = resolved_target_identity(&metadata, &path)?;
            Ok(DatabaseTarget::ExistingOther {
                path,
                lock_identity,
                identity,
            })
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(DatabaseTarget::Missing {
            path,
            lock_identity,
        }),
        Err(error) => Err(StorageError::Io(error.to_string())),
    }
}

#[cfg(unix)]
fn resolved_target_identity(
    metadata: &std::fs::Metadata,
    _path: &Path,
) -> Result<TargetIdentity, StorageError> {
    use std::os::unix::fs::MetadataExt;
    Ok(TargetIdentity::Unix(DirectoryIdentity {
        volume: metadata.dev(),
        object: metadata.ino(),
    }))
}

#[cfg(windows)]
fn resolved_target_identity(
    _metadata: &std::fs::Metadata,
    path: &Path,
) -> Result<TargetIdentity, StorageError> {
    let identity = if let Ok((parent, name)) = measurement_parent_and_name(path) {
        let root = fence_windows::RootHandle::open(parent).map_err(io_error)?;
        let entry = windows_named_entry(root.directory(), name)?;
        root.directory()
            .open_child(&entry)
            .map_err(io_error)?
            .metadata()
            .identity
    } else {
        fence_windows::RootHandle::open(path)
            .map_err(io_error)?
            .directory()
            .metadata()
            .identity
    };
    Ok(TargetIdentity::Windows(identity))
}

#[cfg(not(any(unix, windows)))]
fn resolved_target_identity(
    _metadata: &std::fs::Metadata,
    _path: &Path,
) -> Result<TargetIdentity, StorageError> {
    Ok(TargetIdentity::Unsupported)
}

fn canonical_lock_identity(path: &Path) -> Result<PathBuf, StorageError> {
    if let Ok(canonical) = path.canonicalize() {
        return Ok(canonical);
    }
    let parent = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let file_name = path
        .file_name()
        .ok_or_else(|| StorageError::Io(format!("path {} has no file name", path.display())))?;
    let canonical_parent = parent
        .canonicalize()
        .map_err(|error| StorageError::Io(format!("canonicalize {}: {error}", parent.display())))?;
    Ok(canonical_parent.join(file_name))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::kv::identity::rejection_support::ScratchRoot;
    use grax_testkit::{TemporaryCleanupAuthority, TemporaryDatabaseTarget};
    use std::sync::atomic::{AtomicU64, Ordering};

    static NEXT_PATH: AtomicU64 = AtomicU64::new(0);

    #[test]
    fn a_full_device_stays_typed_and_other_failures_keep_their_context() {
        let full = std::io::Error::from(std::io::ErrorKind::StorageFull);
        assert!(matches!(copy_io_error(full), StorageError::NoSpace));
        let other = copy_io_error(std::io::Error::other("refused"));
        assert!(matches!(&other, StorageError::Io(text) if text == "refused"));
        let context = |error: &StorageError| format!("flush of /x: {error}");
        assert!(matches!(
            with_context(StorageError::NoSpace, context),
            StorageError::NoSpace
        ));
        let described = with_context(other, context);
        assert!(
            matches!(&described, StorageError::Io(text) if text == "flush of /x: io error: refused")
        );
    }

    fn temp_path(tag: &str) -> PathBuf {
        std::env::temp_dir().canonicalize().unwrap().join(format!(
            "grax-r7a-lifecycle-{}-{tag}-{}",
            std::process::id(),
            NEXT_PATH.fetch_add(1, Ordering::Relaxed)
        ))
    }

    #[cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android"))]
    fn create_fifo(path: &Path) {
        #[cfg(any(target_os = "linux", target_os = "android"))]
        {
            use rustix::fs::{mkfifoat, Mode, CWD};
            mkfifoat(CWD, path, Mode::from_raw_mode(0o600)).unwrap();
        }
        #[cfg(target_vendor = "apple")]
        assert!(std::process::Command::new("mkfifo")
            .arg(path)
            .status()
            .unwrap()
            .success());
    }

    #[cfg(not(any(target_vendor = "apple", target_os = "linux", target_os = "android")))]
    fn fixture_pin() -> DirectoryPin {
        #[cfg(unix)]
        {
            open_directory_pin(&std::env::temp_dir().canonicalize().unwrap())
                .unwrap()
                .0
        }
        #[cfg(not(unix))]
        {
            DirectoryPin
        }
    }

    #[test]
    fn maintenance_truth_table_is_bounded_and_preserves_errors() {
        let mut first_false_calls = 0;
        assert_eq!(
            maintain_to_fixed_point(|| {
                first_false_calls += 1;
                Ok(false)
            })
            .unwrap(),
            MaintenanceOutcome::AlreadyAtFixedPoint
        );
        assert_eq!(first_false_calls, 1);

        let mut changed_then_fixed = [true, false].into_iter();
        assert_eq!(
            maintain_to_fixed_point(|| Ok(changed_then_fixed.next().unwrap())).unwrap(),
            MaintenanceOutcome::WorkPerformed
        );
        assert!(changed_then_fixed.next().is_none());

        let mut bounded_calls = 0;
        assert_eq!(
            maintain_to_fixed_point(|| {
                bounded_calls += 1;
                Ok(true)
            })
            .unwrap(),
            MaintenanceOutcome::WorkPerformed
        );
        assert_eq!(bounded_calls, 8);

        let first_error =
            maintain_to_fixed_point(|| Err(StorageError::Io("first maintenance error".to_owned())))
                .unwrap_err();
        assert!(matches!(
            first_error,
            StorageError::Io(message) if message == "first maintenance error"
        ));

        let mut partial_calls = 0;
        let partial_error = maintain_to_fixed_point(|| {
            partial_calls += 1;
            if partial_calls == 1 {
                Ok(true)
            } else {
                Err(StorageError::Io("partial maintenance error".to_owned()))
            }
        })
        .unwrap_err();
        assert_eq!(partial_calls, 2);
        assert!(matches!(
            partial_error,
            StorageError::Io(message) if message == "partial maintenance error"
        ));
    }

    #[cfg(unix)]
    #[test]
    fn widen_identity_sign_extends_like_as_u64() {
        for raw in [i32::MIN, -1, 0, 1, i32::MAX] {
            assert_eq!(widen_identity(raw), raw as u64);
        }
        for raw in [0, 1, u64::MAX, u64::from(u32::MAX) + 1] {
            assert_eq!(widen_identity(raw), raw);
        }
    }

    impl OwnedDirectoryTarget {
        fn target(&self) -> Result<DatabaseTarget, StorageError> {
            resolve_portable_target(&self.path)
        }
    }

    #[test]
    fn directory_measurement_bounds_depth_and_entry_count() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("measurement-bounds").unwrap(),
        );
        let root = authority.path().unwrap();
        std::fs::create_dir_all(root.join("nested")).unwrap();
        std::fs::write(root.join("nested/file"), b"bytes").unwrap();
        let target = resolve_portable_target(&root).unwrap();

        let entry_error = measure_target_physical_bytes_with(
            &target,
            MeasurementLimits {
                max_depth: 8,
                max_entries: 0,
            },
            &mut |_| Ok(()),
            &mut |_, bytes| Ok(bytes),
        )
        .unwrap_err();
        assert!(matches!(entry_error, StorageError::Io(_)));

        let depth_error = measure_target_physical_bytes_with(
            &target,
            MeasurementLimits {
                max_depth: 0,
                max_entries: 8,
            },
            &mut |_| Ok(()),
            &mut |_, bytes| Ok(bytes),
        )
        .unwrap_err();
        assert!(matches!(depth_error, StorageError::Io(_)));

        std::fs::remove_dir_all(&root).unwrap();
        authority.checked_cleanup().unwrap();
    }

    #[test]
    fn directory_measurement_reports_injected_error_and_checked_sum_overflow() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("measurement-errors").unwrap(),
        );
        let root = authority.path().unwrap();
        std::fs::create_dir(&root).unwrap();
        std::fs::write(root.join("one"), b"1").unwrap();
        std::fs::write(root.join("two"), b"2").unwrap();
        let target = resolve_portable_target(&root).unwrap();
        let limits = MeasurementLimits {
            max_depth: 8,
            max_entries: 8,
        };

        let injected = measure_target_physical_bytes_with(
            &target,
            limits,
            &mut |_| Err(StorageError::Io("injected unreadable entry".to_owned())),
            &mut |_, bytes| Ok(bytes),
        )
        .unwrap_err();
        assert!(injected.to_string().contains("injected unreadable entry"));

        let mut seen = 0usize;
        let overflow =
            measure_target_physical_bytes_with(&target, limits, &mut |_| Ok(()), &mut |_, _| {
                seen += 1;
                Ok(if seen == 1 { u64::MAX } else { 1 })
            })
            .unwrap_err();
        assert!(overflow.to_string().contains("overflowed"));

        std::fs::remove_dir_all(&root).unwrap();
        authority.checked_cleanup().unwrap();
    }

    #[cfg(unix)]
    fn measure_with_hook(
        target: &DatabaseTarget,
        before_open: &mut impl FnMut(&Path) -> Result<(), StorageError>,
    ) -> Result<u64, StorageError> {
        measure_target_physical_bytes_with(
            target,
            MeasurementLimits {
                max_depth: 8,
                max_entries: 8,
            },
            before_open,
            &mut |_, bytes| Ok(bytes),
        )
    }

    /// Restores access to the one deliberately sealed file (if any) and removes the tree however
    /// the test ends. Directories are left as they are and no link is followed.
    #[cfg(unix)]
    struct Tree {
        root: PathBuf,
        sealed: Option<PathBuf>,
    }

    #[cfg(unix)]
    impl Tree {
        fn new(root: &Path) -> Self {
            Self {
                root: root.to_path_buf(),
                sealed: None,
            }
        }
    }

    #[cfg(unix)]
    impl Drop for Tree {
        fn drop(&mut self) {
            use std::os::unix::fs::PermissionsExt;
            if let Some(sealed) = &self.sealed {
                let _ = std::fs::set_permissions(sealed, std::fs::Permissions::from_mode(0o600));
            }
            let removed = std::fs::remove_dir_all(&self.root);
            if !std::thread::panicking() {
                removed.unwrap();
            }
        }
    }

    #[test]
    fn an_unsupported_platform_is_refused_before_any_lock_or_allocation() {
        let root = ScratchRoot::new();
        let (source, destination) = (root.child("source"), root.child("destination"));
        std::fs::create_dir(&source).unwrap();
        let held = PathLock::acquire(&resolve_portable_target(&source).unwrap()).unwrap();
        let mut refuse =
            |_: &DatabaseTarget, _: &ClosedSourceGuard, _: &mut DatabaseCopyAttempt| unreachable!();
        let mut allocate =
            |_: &DatabaseTarget| -> Result<DatabaseCopyAttempt, StorageError> { unreachable!() };
        let mut clean = |_: &mut DatabaseCopyAttempt| unreachable!();
        // A lock held on the source would answer busy if the platform were checked after it.
        let error = copy_database_with(
            false,
            &source,
            &destination,
            &mut refuse,
            &mut allocate,
            &mut clean,
            &mut |_, _| Ok(()),
        )
        .unwrap_err();
        assert!(
            matches!(&error, StorageError::Io(text) if text.contains("unavailable on this platform"))
        );
        assert!(!destination.exists());
        drop(held);
    }

    #[cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android"))]
    #[test]
    fn revalidation_refuses_a_replaced_directory_lock_or_extra_link() {
        let root = temp_path("guard-revalidate");
        std::fs::create_dir(&root).unwrap();
        let _tree = Tree::new(&root);
        let store = root.join("store");
        for case in ["lock", "link", "directory"] {
            std::fs::create_dir(&store).unwrap();
            std::fs::write(store.join("LOCK"), b"").unwrap();
            let target = resolve_portable_target(&store).unwrap();
            let guard = ClosedSourceGuard::acquire(&target, "LOCK").unwrap();
            guard.revalidate().unwrap();
            match case {
                "lock" => {
                    std::fs::rename(store.join("LOCK"), root.join("old")).unwrap();
                    std::fs::write(store.join("LOCK"), b"").unwrap();
                }
                "link" => std::fs::hard_link(store.join("LOCK"), root.join("alias")).unwrap(),
                _ => std::fs::rename(&store, root.join("moved")).unwrap(),
            }
            let error = guard.revalidate().unwrap_err();
            let what = if case == "directory" {
                "directory"
            } else {
                "LOCK"
            };
            assert!(
                matches!(&error, StorageError::Io(text) if text.contains(&format!("copy source {what} changed while it was held"))),
                "{case}: {error:?}"
            );
            drop(guard);
            std::fs::remove_dir_all(&root).unwrap();
            std::fs::create_dir(&root).unwrap();
        }
    }

    #[cfg(unix)]
    #[test]
    fn directory_and_file_measurement_count_a_regular_file_that_cannot_be_read() {
        use std::os::unix::fs::PermissionsExt;
        let root = temp_path("unreadable");
        std::fs::create_dir(&root).unwrap();
        let mut tree = Tree::new(&root);
        std::fs::write(root.join("open"), b"12345").unwrap();
        let sealed = root.join("sealed");
        std::fs::write(&sealed, b"1234567").unwrap();
        tree.sealed = Some(sealed.clone());
        std::fs::set_permissions(&sealed, std::fs::Permissions::from_mode(0o000)).unwrap();
        // The premise is asserted: a privileged run would read the file and prove nothing.
        assert_eq!(
            std::fs::File::open(&sealed).unwrap_err().kind(),
            std::io::ErrorKind::PermissionDenied
        );

        let directory = resolve_portable_target(&root).unwrap();
        assert_eq!(measure_with_hook(&directory, &mut |_| Ok(())).unwrap(), 12);
        let file = resolve_portable_target(&sealed).unwrap();
        assert_eq!(measure_with_hook(&file, &mut |_| Ok(())).unwrap(), 7);
    }

    #[cfg(unix)]
    #[test]
    fn fresh_parent_observation_follows_the_path_not_a_held_directory() {
        use std::os::unix::fs::MetadataExt;
        let root = temp_path("fresh-parent");
        std::fs::create_dir(&root).unwrap();
        let _tree = Tree::new(&root);
        let parent = root.join("p");
        let file = parent.join("f");
        std::fs::create_dir(&parent).unwrap();
        std::fs::write(&file, b"first").unwrap();

        // The status follows the path: a replaced parent shows a different file.
        let before = stat_unix_measurement_path(&file).unwrap();
        std::fs::rename(&parent, root.join("moved")).unwrap();
        std::fs::create_dir(&parent).unwrap();
        std::fs::write(&file, b"second").unwrap();
        let after = stat_unix_measurement_path(&file).unwrap();
        assert_ne!(
            (widen_identity(before.st_dev), before.st_ino),
            (widen_identity(after.st_dev), after.st_ino)
        );
        assert_eq!(std::fs::metadata(&file).unwrap().ino(), after.st_ino);

        // A bare relative name resolves against the working directory (the crate root under test); a symlinked parent component is refused.
        assert!(stat_unix_measurement_path(Path::new("Cargo.toml")).is_ok());
        std::os::unix::fs::symlink(&parent, root.join("link")).unwrap();
        assert!(stat_unix_measurement_path(&root.join("link").join("f")).is_err());

        // Measuring a resolved file whose parent is replaced afterwards is refused.
        let target = resolve_portable_target(&file).unwrap();
        std::fs::rename(&parent, root.join("moved-again")).unwrap();
        std::fs::create_dir(&parent).unwrap();
        std::fs::write(&file, b"third").unwrap();
        match measure_with_hook(&target, &mut |_| Ok(())) {
            Err(StorageError::Io(text)) => {
                assert!(
                    text.contains("database measurement target identity changed"),
                    "{text}"
                )
            }
            other => panic!("unexpected result: {other:?}"),
        }
    }

    #[cfg(unix)]
    #[test]
    fn directory_measurement_skips_entries_deleted_during_the_walk() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("measurement-delete").unwrap(),
        );
        let root = authority.path().unwrap();
        std::fs::create_dir(&root).unwrap();
        std::fs::write(root.join("kept"), b"kept").unwrap();
        let doomed = ["one", "two", "three"].map(|name| root.join(name));
        for path in &doomed {
            std::fs::write(path, b"doomed").unwrap();
        }
        let target = resolve_portable_target(&root).unwrap();

        // The walker looks each listed name up before it calls the hook, so only one doomed entry
        // reaches it: that one vanishes before its open, the other two between the listing and
        // their lookup.
        let mut visited = 0usize;
        let bytes = measure_with_hook(&target, &mut |path| {
            if doomed.iter().any(|entry| entry == path) {
                visited += 1;
                for entry in &doomed {
                    std::fs::remove_file(entry).unwrap();
                }
            }
            Ok(())
        })
        .unwrap();
        assert_eq!((visited, bytes), (1, 4));

        // A subdirectory removed before its open, then one removed while its entries are visited.
        let sub = root.join("sub");
        for remove_at_child in [false, true] {
            std::fs::create_dir(&sub).unwrap();
            std::fs::write(sub.join("a"), b"a").unwrap();
            std::fs::write(sub.join("b"), b"b").unwrap();
            let mut removed = false;
            let bytes = measure_with_hook(&target, &mut |path| {
                let reached = if remove_at_child {
                    path.parent() == Some(sub.as_path())
                } else {
                    path == sub
                };
                if reached && !removed {
                    std::fs::remove_dir_all(&sub).unwrap();
                    removed = true;
                }
                Ok(())
            })
            .unwrap();
            assert!(removed);
            assert_eq!(bytes, 4);
        }

        std::fs::remove_dir_all(&root).unwrap();
        authority.checked_cleanup().unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn directory_measurement_reads_replaced_entries_as_they_now_are() {
        use std::io::Write;

        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("measurement-replace").unwrap(),
        );
        let root = authority.path().unwrap();
        std::fs::create_dir(&root).unwrap();
        for name in ["renamed-over", "grown", "becomes-directory"] {
            std::fs::write(root.join(name), b"old").unwrap();
        }
        std::fs::create_dir(root.join("becomes-file")).unwrap();
        let target = resolve_portable_target(&root).unwrap();
        let mut visited = 0usize;

        let bytes = measure_with_hook(&target, &mut |path| {
            if path.parent() != Some(root.as_path()) {
                return Ok(());
            }
            visited += 1;
            match path.file_name().and_then(std::ffi::OsStr::to_str) {
                Some("renamed-over") => {
                    let staged = root.join("staged");
                    std::fs::write(&staged, b"replacement").unwrap();
                    std::fs::rename(&staged, path).unwrap();
                }
                Some("grown") => std::fs::OpenOptions::new()
                    .append(true)
                    .open(path)
                    .unwrap()
                    .write_all(b"er")
                    .unwrap(),
                Some("becomes-directory") => {
                    std::fs::remove_file(path).unwrap();
                    std::fs::create_dir(path).unwrap();
                    std::fs::write(path.join("child"), b"child").unwrap();
                }
                Some("becomes-file") => {
                    std::fs::remove_dir(path).unwrap();
                    std::fs::write(path, b"file now").unwrap();
                }
                other => panic!("unexpected entry {other:?}"),
            }
            Ok(())
        })
        .unwrap();
        assert_eq!(visited, 4);
        assert_eq!(bytes, 11 + 5 + 5 + 8);

        std::fs::remove_dir_all(&root).unwrap();
        authority.checked_cleanup().unwrap();
    }

    #[test]
    fn wal_names_follow_the_engine_grammar() {
        for name in "000007.log 7.log 18446744073709551615.log".split(' ') {
            assert!(is_wal_file_name(name), "{name}");
        }
        let refused =
            ".log 7.log.bak 7abc.log +7.log 18446744073709551616.log LOG LOG.old.1 notes.log 7.sst";
        for name in refused.split(' ') {
            assert!(!is_wal_file_name(name), "{name}");
        }
    }

    #[cfg(unix)]
    fn wal_root(tag: &str) -> PathBuf {
        let root = temp_path(tag);
        std::fs::create_dir(&root).unwrap();
        root
    }

    #[cfg(unix)]
    fn wal_bytes_with(
        root: &Path,
        limits: MeasurementLimits,
        before_open: &mut impl FnMut(&Path) -> Result<(), StorageError>,
    ) -> Result<u64, StorageError> {
        measure_target_wal_bytes_with(&resolve_portable_target(root).unwrap(), limits, before_open)
    }

    #[cfg(unix)]
    fn limits(max_depth: usize, max_entries: usize) -> MeasurementLimits {
        MeasurementLimits {
            max_depth,
            max_entries,
        }
    }

    #[cfg(unix)]
    #[test]
    fn wal_measurement_counts_only_top_level_grammar_files() {
        use std::os::unix::ffi::OsStrExt;

        let root = wal_root("wal-top-level");
        for (name, len) in [("1.log", 3), ("000007.log", 5)] {
            std::fs::write(root.join(name), vec![0u8; len]).unwrap();
        }
        for name in [".log", "7.log.bak", "7abc.log", "LOG", "notes.log"] {
            std::fs::write(root.join(name), b"x").unwrap();
        }
        std::fs::create_dir(root.join("sub")).unwrap();
        std::fs::write(root.join("sub/3.log"), [0u8; 100]).unwrap();
        std::fs::create_dir(root.join("9.log")).unwrap();
        std::fs::write(root.join("9.log/10.log"), [0u8; 100]).unwrap();

        let bytes = wal_bytes_with(&root, limits(8, 64), &mut |_| Ok(())).unwrap();
        assert_eq!(bytes, 8);

        // Some file systems refuse such a name, so the mapper is asked directly.
        let odd = root.join(std::ffi::OsStr::from_bytes(b"\xff7.log"));
        assert_eq!(wal_size_mapper(&root)(&odd, 100).unwrap(), 0);

        std::fs::remove_dir_all(root).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn wal_measurement_counts_surviving_files_when_one_is_removed_during_the_walk() {
        let root = wal_root("wal-removed");
        for (name, len) in [("000001.log", 3), ("000002.log", 5), ("000003.log", 7)] {
            std::fs::write(root.join(name), vec![0u8; len]).unwrap();
        }
        let doomed = root.join("000001.log");
        let mut removed = false;

        let bytes = wal_bytes_with(&root, limits(8, 8), &mut |path| {
            if path == doomed {
                std::fs::remove_file(path).unwrap();
                removed = true;
            }
            Ok(())
        })
        .unwrap();
        assert!(removed && !doomed.exists());
        assert_eq!(bytes, 12);

        std::fs::remove_dir_all(root).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn wal_measurement_does_not_follow_a_wal_named_file_replaced_by_a_symlink() {
        use std::os::unix::fs::symlink;

        let outside = temp_path("wal-swap-outside");
        std::fs::write(&outside, [0u8; 100]).unwrap();
        let root = wal_root("wal-swap");
        std::fs::write(root.join("000001.log"), [0u8; 3]).unwrap();
        std::fs::write(root.join("000002.log"), [0u8; 5]).unwrap();
        let swapped_path = root.join("000002.log");
        let mut swapped = false;

        let bytes = wal_bytes_with(&root, limits(8, 8), &mut |path| {
            if path == swapped_path {
                std::fs::remove_file(path).unwrap();
                symlink(&outside, path).unwrap();
                swapped = true;
            }
            Ok(())
        })
        .unwrap();
        assert!(swapped);
        assert!(std::fs::symlink_metadata(&swapped_path)
            .unwrap()
            .file_type()
            .is_symlink());
        assert_eq!(bytes, 3);

        std::fs::remove_dir_all(root).unwrap();
        std::fs::remove_file(outside).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn wal_measurement_counts_excluded_entries_toward_the_entry_bound() {
        let root = wal_root("wal-entries");
        std::fs::write(root.join("1.log"), [0u8; 2]).unwrap();
        for name in ["LOG", "LOG.old.1", "notes.log", "a.sst"] {
            std::fs::write(root.join(name), b"x").unwrap();
        }
        std::fs::create_dir(root.join("d")).unwrap();
        let entries = std::fs::read_dir(&root).unwrap().count();
        assert!(entries > 1);

        assert_eq!(
            wal_bytes_with(&root, limits(8, entries), &mut |_| Ok(())).unwrap(),
            2
        );
        let error = wal_bytes_with(&root, limits(8, entries - 1), &mut |_| Ok(())).unwrap_err();
        assert!(
            matches!(&error, StorageError::Io(text)
                if text.contains("database measurement entry bound exceeded")),
            "{error:?}"
        );

        std::fs::remove_dir_all(root).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn wal_measurement_enforces_the_depth_bound_through_the_wal_helper() {
        let production = production_limits();
        assert_eq!(production.max_depth, MAX_MEASUREMENT_DEPTH);
        assert_eq!(production.max_entries, MAX_MEASUREMENT_ENTRIES);

        let root = wal_root("wal-depth");
        std::fs::write(root.join("1.log"), [0u8; 4]).unwrap();
        let mut nested = root.clone();
        for _ in 0..3 {
            nested.push("d");
            std::fs::create_dir(&nested).unwrap();
        }
        assert_eq!(
            wal_bytes_with(&root, limits(3, 64), &mut |_| Ok(())).unwrap(),
            4
        );
        nested.push("d");
        std::fs::create_dir(&nested).unwrap();
        let error = wal_bytes_with(&root, limits(3, 64), &mut |_| Ok(())).unwrap_err();
        assert!(
            matches!(&error, StorageError::Io(text)
                if text.contains("database measurement depth bound exceeded")),
            "{error:?}"
        );

        std::fs::remove_dir_all(root).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn directory_measurement_does_not_follow_a_link_swapped_in_during_the_walk() {
        use std::os::unix::fs::symlink;

        let outside = temp_path("measurement-swap-outside");
        std::fs::create_dir(&outside).unwrap();
        std::fs::write(outside.join("big"), [0u8; 100]).unwrap();
        let root = temp_path("measurement-swap");
        std::fs::create_dir(&root).unwrap();
        std::fs::write(root.join("kept"), b"kept").unwrap();
        std::fs::write(root.join("file"), b"file").unwrap();
        std::fs::create_dir(root.join("directory")).unwrap();
        std::fs::write(root.join("directory/inner"), b"inner").unwrap();
        let target = resolve_portable_target(&root).unwrap();
        let mut swapped = 0usize;

        let bytes = measure_with_hook(&target, &mut |path| {
            if path == root.join("file") {
                std::fs::remove_file(path).unwrap();
                symlink(outside.join("big"), path).unwrap();
                swapped += 1;
            } else if path == root.join("directory") {
                std::fs::remove_dir_all(path).unwrap();
                symlink(&outside, path).unwrap();
                swapped += 1;
            }
            Ok(())
        })
        .unwrap();
        assert_eq!((swapped, bytes), (2, 4));

        std::fs::remove_dir_all(root).unwrap();
        std::fs::remove_dir_all(outside).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn directory_measurement_rejects_root_replacement_during_the_walk() {
        let root = temp_path("measurement-walk-root");
        let original = temp_path("measurement-walk-root-original");
        std::fs::create_dir(&root).unwrap();
        std::fs::write(root.join("value"), b"original").unwrap();
        let target = resolve_portable_target(&root).unwrap();
        let mut replaced = false;

        let error = measure_with_hook(&target, &mut |path| {
            if path == root.join("value") {
                std::fs::rename(&root, &original).unwrap();
                std::fs::create_dir(&root).unwrap();
                replaced = true;
            }
            Ok(())
        })
        .unwrap_err();
        assert!(replaced);
        assert!(error.to_string().contains("identity changed"));

        std::fs::remove_dir_all(root).unwrap();
        std::fs::remove_dir_all(original).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn directory_measurement_treats_a_removed_directory_as_empty() {
        let root = temp_path("measurement-removed");
        std::fs::create_dir(&root).unwrap();
        let (pin, _) = open_directory_pin(&root).unwrap();
        std::fs::remove_dir(&root).unwrap();
        let mut budget = MeasurementBudget {
            limits: MeasurementLimits {
                max_depth: 8,
                max_entries: 8,
            },
            entries: 0,
        };

        let bytes = measure_open_directory_bytes(
            &pin.0,
            &root,
            0,
            &mut budget,
            &mut |_| Ok(()),
            &mut |_, bytes| Ok(bytes),
        )
        .unwrap();
        assert_eq!(bytes, 0);
    }

    #[cfg(unix)]
    #[test]
    fn directory_measurement_rejects_root_replacement_before_open() {
        let root = temp_path("measurement-root-race");
        let original = temp_path("measurement-root-race-original");
        let replacement = temp_path("measurement-root-race-replacement");
        std::fs::create_dir(&root).unwrap();
        std::fs::write(root.join("value"), b"original").unwrap();
        std::fs::create_dir(&replacement).unwrap();
        std::fs::write(replacement.join("value"), b"replacement").unwrap();
        let target = resolve_portable_target(&root).unwrap();
        let mut replaced = false;

        let error = measure_target_physical_bytes_with(
            &target,
            MeasurementLimits {
                max_depth: 8,
                max_entries: 8,
            },
            &mut |path| {
                if path == root && !replaced {
                    std::fs::rename(&root, &original).unwrap();
                    std::fs::rename(&replacement, &root).unwrap();
                    replaced = true;
                }
                Ok(())
            },
            &mut |_, bytes| Ok(bytes),
        )
        .unwrap_err();
        assert!(error.to_string().contains("identity changed"));

        std::fs::remove_dir_all(root).unwrap();
        std::fs::remove_dir_all(original).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn directory_measurement_rejects_ancestor_replacement_with_alias_before_open() {
        use std::os::unix::fs::symlink;

        let parent = temp_path("measurement-ancestor-race");
        let original_parent = temp_path("measurement-ancestor-race-original");
        let outside_parent = temp_path("measurement-ancestor-race-outside");
        let root = parent.join("database");
        std::fs::create_dir_all(&root).unwrap();
        std::fs::write(root.join("value"), b"original").unwrap();
        std::fs::create_dir_all(outside_parent.join("database")).unwrap();
        std::fs::write(outside_parent.join("database/value"), b"outside").unwrap();
        let target = resolve_portable_target(&root).unwrap();
        let mut replaced = false;

        let error = measure_target_physical_bytes_with(
            &target,
            MeasurementLimits {
                max_depth: 8,
                max_entries: 8,
            },
            &mut |path| {
                if path == root && !replaced {
                    std::fs::rename(&parent, &original_parent).unwrap();
                    symlink(&outside_parent, &parent).unwrap();
                    replaced = true;
                }
                Ok(())
            },
            &mut |_, bytes| Ok(bytes),
        )
        .unwrap_err();
        assert!(matches!(error, StorageError::Io(_)));

        std::fs::remove_file(&parent).unwrap();
        std::fs::rename(&original_parent, &parent).unwrap();
        std::fs::remove_dir_all(parent).unwrap();
        std::fs::remove_dir_all(outside_parent).unwrap();
    }

    #[test]
    fn owned_directory_destruction_removes_a_nested_tree_and_is_idempotent() {
        let root = temp_path("owned-directory-tree");
        let ownership = claim_owned_directory(&root).unwrap();
        std::fs::create_dir_all(root.join("a/b")).unwrap();
        std::fs::write(root.join("top"), b"top").unwrap();
        std::fs::write(root.join("a/b/deep"), b"deep").unwrap();

        destroy_owned_directory(&ownership).unwrap();
        assert!(!root.exists());
        destroy_owned_directory(&ownership).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn owned_directory_destruction_unlinks_an_internal_symlink_without_following_it() {
        use std::os::unix::fs::symlink;

        let root = temp_path("owned-directory-symlink");
        let outside = temp_path("owned-directory-outside");
        let ownership = claim_owned_directory(&root).unwrap();
        std::fs::create_dir(&outside).unwrap();
        std::fs::write(outside.join("survivor"), b"outside").unwrap();
        symlink(&outside, root.join("external-link")).unwrap();

        destroy_owned_directory(&ownership).unwrap();
        assert!(!root.exists());
        assert_eq!(std::fs::read(outside.join("survivor")).unwrap(), b"outside");

        std::fs::remove_file(outside.join("survivor")).unwrap();
        std::fs::remove_dir(outside).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn owned_directory_capability_refuses_roots_and_symlinked_parent_spellings() {
        use std::os::unix::fs::symlink;

        assert!(claim_owned_directory(Path::new("/")).is_err());

        let real_parent = temp_path("owned-directory-real-parent");
        let alias_parent = temp_path("owned-directory-alias-parent");
        std::fs::create_dir(&real_parent).unwrap();
        symlink(&real_parent, &alias_parent).unwrap();
        assert!(claim_owned_directory(&alias_parent.join("database")).is_err());
        assert!(!real_parent.join("database").exists());

        std::fs::remove_file(alias_parent).unwrap();
        std::fs::remove_dir(real_parent).unwrap();
    }

    #[test]
    fn owned_directory_destruction_refuses_token_mismatch_and_replaced_kind() {
        let first_root = temp_path("owned-directory-first");
        let second_root = temp_path("owned-directory-second");
        let first = claim_owned_directory(&first_root).unwrap();
        let second = claim_owned_directory(&second_root).unwrap();

        assert!(destroy_directory_target(&second.target().unwrap(), Some(&first)).is_err());
        assert!(first_root.is_dir());
        assert!(second_root.is_dir());

        std::fs::remove_dir_all(&first_root).unwrap();
        std::fs::write(&first_root, b"replacement").unwrap();
        assert!(destroy_owned_directory(&first).is_err());
        assert_eq!(std::fs::read(&first_root).unwrap(), b"replacement");

        std::fs::remove_file(first_root).unwrap();
        std::fs::create_dir(&first.path).unwrap();
        std::fs::write(first.path.join(OWNED_DIRECTORY_SEAL), first.seal.unwrap()).unwrap();
        assert!(destroy_owned_directory(&first).is_err());
        assert!(first.path.is_dir());
        assert_eq!(
            std::fs::read(first.path.join(OWNED_DIRECTORY_SEAL)).unwrap(),
            first.seal.unwrap()
        );

        std::fs::remove_dir_all(&first.path).unwrap();
        destroy_owned_directory(&second).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn owned_directory_failure_releases_the_canonical_lock_for_retry() {
        let parent = temp_path("owned-directory-failure-parent");
        let root = parent.join("database");
        let outside = parent.join("outside");
        std::fs::create_dir(&parent).unwrap();
        std::fs::write(&outside, b"outside").unwrap();
        let ownership = claim_owned_directory(&root).unwrap();
        std::fs::write(root.join("first"), b"first payload").unwrap();
        std::fs::write(root.join("second"), b"second payload").unwrap();
        let mut visited = 0;
        let mut fail = |step, _path: &Path| {
            visited += usize::from(step == PublicationStep::Removal);
            if visited == 2 {
                Err(StorageError::Io("injected in-traversal failure".to_owned()))
            } else {
                Ok(())
            }
        };

        assert!(destroy_owned_directory_with_hook(&ownership, &mut fail).is_err());
        assert!(root.is_dir());
        assert!(root.join(OWNED_DIRECTORY_SEAL).is_file());
        assert_eq!(std::fs::read(&outside).unwrap(), b"outside");
        assert!(std::fs::read_dir(&parent)
            .unwrap()
            .filter_map(Result::ok)
            .all(|entry| !entry
                .file_name()
                .to_string_lossy()
                .starts_with(".grax-destroy-")));

        destroy_owned_directory(&ownership).unwrap();
        assert!(!root.exists());
        assert_eq!(std::fs::read(&outside).unwrap(), b"outside");
        std::fs::remove_file(outside).unwrap();
        std::fs::remove_dir(parent).unwrap();
    }

    #[cfg(windows)]
    #[test]
    fn owned_directory_windows_failure_restores_quarantine_and_releases_lock() {
        let parent = temp_path("owned-directory-windows-failure-parent");
        let root = parent.join("database");
        let outside = parent.join("outside");
        std::fs::create_dir(&parent).unwrap();
        std::fs::write(&outside, b"outside").unwrap();
        let ownership = claim_owned_directory(&root).unwrap();
        std::fs::write(root.join("payload"), b"payload").unwrap();
        let mut fail = |step, _path: &Path| match step {
            PublicationStep::Removal => Err(StorageError::Io(
                "injected post-quarantine failure".to_owned(),
            )),
            _ => Ok(()),
        };

        assert!(destroy_owned_directory_with_hook(&ownership, &mut fail).is_err());
        assert!(root.join(OWNED_DIRECTORY_SEAL).is_file());
        assert!(root.join("payload").is_file());
        assert_eq!(std::fs::read(&outside).unwrap(), b"outside");
        assert!(std::fs::read_dir(&parent)
            .unwrap()
            .filter_map(Result::ok)
            .all(|entry| !entry
                .file_name()
                .to_string_lossy()
                .starts_with(".grax-destroy-")));

        destroy_owned_directory(&ownership).unwrap();
        assert!(!root.exists());
        assert_eq!(std::fs::read(&outside).unwrap(), b"outside");
        std::fs::remove_file(outside).unwrap();
        std::fs::remove_dir(parent).unwrap();
    }

    #[test]
    fn owned_directory_claim_refuses_relative_and_parent_component_spellings() {
        let absolute = temp_path("owned-directory-exact-spelling");
        let parent = absolute.parent().unwrap();
        let name = absolute.file_name().unwrap();
        let relative = PathBuf::from(name);
        assert!(claim_owned_directory(&relative).is_err());
        assert!(!relative.exists());

        let intermediate = parent.join(format!(
            "grax-r7b-parent-component-{}-{}",
            std::process::id(),
            NEXT_PATH.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir(&intermediate).unwrap();
        let parent_spelling = intermediate.join("..").join(name);
        assert!(claim_owned_directory(&parent_spelling).is_err());
        assert!(!absolute.exists());
        std::fs::remove_dir(intermediate).unwrap();
    }

    #[cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android"))]
    #[test]
    fn owned_directory_copy_preserves_complete_nested_tree_and_distinct_authority() {
        let parent = temp_path("owned-directory-copy-parent");
        let source_root = parent.join("source");
        let destination_root = parent.join("destination");
        std::fs::create_dir(&parent).unwrap();
        let source = claim_owned_directory(&source_root).unwrap();
        std::fs::create_dir_all(source_root.join("a/b")).unwrap();
        std::fs::write(source_root.join("top"), b"top bytes").unwrap();
        std::fs::write(source_root.join("a/b/deep"), b"deep bytes").unwrap();

        let destination = copy_owned_directory(&source, &destination_root).unwrap();
        assert_eq!(
            std::fs::read(destination_root.join("top")).unwrap(),
            b"top bytes"
        );
        assert_eq!(
            std::fs::read(destination_root.join("a/b/deep")).unwrap(),
            b"deep bytes"
        );
        assert_ne!(source.seal, destination.seal);
        assert_eq!(
            std::fs::read(source_root.join("top")).unwrap(),
            b"top bytes"
        );

        destroy_owned_directory(&destination).unwrap();
        assert!(!destination_root.exists());
        assert_eq!(
            std::fs::read(source_root.join("top")).unwrap(),
            b"top bytes"
        );
        destroy_owned_directory(&source).unwrap();
        std::fs::remove_dir(parent).unwrap();
    }

    #[cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android"))]
    #[test]
    fn owned_directory_copy_recreates_symlinks_without_following_external_targets() {
        use std::os::unix::fs::symlink;

        let parent = temp_path("owned-directory-copy-links-parent");
        let source_root = parent.join("source");
        let destination_root = parent.join("destination");
        let outside = parent.join("outside");
        std::fs::create_dir(&parent).unwrap();
        std::fs::create_dir(&outside).unwrap();
        std::fs::write(outside.join("survivor"), b"outside bytes").unwrap();
        let outside_file = parent.join("outside-file");
        std::fs::write(&outside_file, b"outside file bytes").unwrap();
        let source = claim_owned_directory(&source_root).unwrap();
        symlink(&outside, source_root.join("outside-link")).unwrap();
        symlink(&outside_file, source_root.join("outside-file-link")).unwrap();
        symlink("missing-relative", source_root.join("dangling-link")).unwrap();

        let destination = copy_owned_directory(&source, &destination_root).unwrap();
        assert_eq!(
            std::fs::read_link(destination_root.join("outside-link")).unwrap(),
            outside
        );
        assert_eq!(
            std::fs::read_link(destination_root.join("dangling-link")).unwrap(),
            PathBuf::from("missing-relative")
        );
        assert_eq!(
            std::fs::read_link(destination_root.join("outside-file-link")).unwrap(),
            outside_file
        );
        destroy_owned_directory(&destination).unwrap();
        assert_eq!(
            std::fs::read(outside.join("survivor")).unwrap(),
            b"outside bytes"
        );
        assert_eq!(std::fs::read(&outside_file).unwrap(), b"outside file bytes");
        assert!(source_root.join("outside-link").symlink_metadata().is_ok());

        destroy_owned_directory(&source).unwrap();
        std::fs::remove_file(outside.join("survivor")).unwrap();
        std::fs::remove_dir(outside).unwrap();
        std::fs::remove_file(outside_file).unwrap();
        std::fs::remove_dir(parent).unwrap();
    }

    #[cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android"))]
    #[test]
    fn owned_directory_copy_partial_traversal_failure_rolls_back_and_retries() {
        let parent = temp_path("owned-directory-copy-failure-parent");
        let source_root = parent.join("source");
        let destination_root = parent.join("destination");
        std::fs::create_dir(&parent).unwrap();
        let source = claim_owned_directory(&source_root).unwrap();
        std::fs::write(source_root.join("first"), b"first").unwrap();
        std::fs::write(source_root.join("second"), b"second").unwrap();
        let mut visited = 0;
        let mut payload = |source: &OwnedDirectoryTarget, destination: &OwnedDirectoryTarget| {
            copy_owned_directory_payload(source, destination, &mut |_entry| {
                visited += 1;
                if visited == 2 {
                    Err(StorageError::Io(
                        "injected directory traversal failure".to_owned(),
                    ))
                } else {
                    Ok(())
                }
            })
        };

        let result = copy_owned_directory_with(
            &source,
            &destination_root,
            &mut payload,
            &mut |destination| DatabaseCopyAttempt::create_directory(destination.path()),
            &mut DatabaseCopyAttempt::cleanup,
        );
        assert!(matches!(
            result,
            Err(StorageError::Io(message)) if message.contains("traversal failure")
        ));
        assert!(!destination_root.exists());
        assert_eq!(std::fs::read(source_root.join("first")).unwrap(), b"first");
        assert!(std::fs::read_dir(&parent)
            .unwrap()
            .filter_map(Result::ok)
            .all(|entry| !entry
                .file_name()
                .to_string_lossy()
                .starts_with(".grax-copy-dir-")));

        let destination = copy_owned_directory(&source, &destination_root).unwrap();
        destroy_owned_directory(&destination).unwrap();
        destroy_owned_directory(&source).unwrap();
        std::fs::remove_dir(parent).unwrap();
    }

    #[cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android"))]
    #[test]
    fn owned_directory_copy_cleanup_failure_retains_only_attempt_authority() {
        let parent = temp_path("owned-directory-copy-cleanup-parent");
        let source_root = parent.join("source");
        let destination_root = parent.join("destination");
        std::fs::create_dir(&parent).unwrap();
        let source = claim_owned_directory(&source_root).unwrap();
        std::fs::write(source_root.join("payload"), b"source payload").unwrap();
        let mut retained = None;
        let mut payload = |_source: &OwnedDirectoryTarget, destination: &OwnedDirectoryTarget| {
            std::fs::write(destination.path.join("partial"), b"partial").map_err(io_error)?;
            Err(StorageError::Io(
                "injected directory payload failure".to_owned(),
            ))
        };
        let mut cleanup = |attempt: &mut DatabaseCopyAttempt| {
            match attempt {
                DatabaseCopyAttempt::Directory { ownership } => retained = ownership.take(),
            }
            Err(StorageError::Io(
                "injected directory cleanup failure".to_owned(),
            ))
        };

        let result = copy_owned_directory_with(
            &source,
            &destination_root,
            &mut payload,
            &mut |destination| DatabaseCopyAttempt::create_directory(destination.path()),
            &mut cleanup,
        );
        assert!(matches!(
            result,
            Err(StorageError::Io(message))
                if message.contains("payload failure") && message.contains("cleanup failure")
        ));
        assert!(!destination_root.exists());
        assert_eq!(
            std::fs::read(source_root.join("payload")).unwrap(),
            b"source payload"
        );
        let retained = retained.expect("failed cleanup retains exact attempt authority");
        assert!(retained.path.is_dir());
        assert!(retained
            .path
            .file_name()
            .unwrap()
            .to_string_lossy()
            .starts_with(".grax-copy-dir-"));
        destroy_owned_directory(&retained).unwrap();

        destroy_owned_directory(&source).unwrap();
        std::fs::remove_dir(parent).unwrap();
    }

    #[cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android"))]
    #[test]
    fn owned_directory_copy_refuses_unsafe_endpoints_and_unsupported_entries() {
        use std::os::unix::fs::symlink;

        let parent = temp_path("owned-directory-copy-admission-parent");
        let source_root = parent.join("source");
        let other_root = parent.join("other");
        let destination_root = parent.join("destination");
        std::fs::create_dir(&parent).unwrap();
        let source = claim_owned_directory(&source_root).unwrap();
        let other = claim_owned_directory(&other_root).unwrap();
        std::fs::write(source_root.join("payload"), b"source payload").unwrap();

        assert!(copy_owned_directory(&source, &source_root).is_err());
        let mismatched = OwnedDirectoryTarget {
            path: source.path.clone(),
            lock_identity: source.lock_identity.clone(),
            seal: other.seal,
            identity: other.identity,
            pin: other.pin.try_clone().unwrap(),
            lock: None,
            #[cfg(not(windows))]
            quarantine: Default::default(),
            registration: None,
        };
        assert!(copy_owned_directory(&mismatched, &destination_root).is_err());
        assert!(!destination_root.exists());

        std::fs::write(&destination_root, b"existing sentinel").unwrap();
        assert!(copy_owned_directory(&source, &destination_root).is_err());
        assert_eq!(
            std::fs::read(&destination_root).unwrap(),
            b"existing sentinel"
        );
        std::fs::remove_file(&destination_root).unwrap();
        std::fs::create_dir(&destination_root).unwrap();
        assert!(copy_owned_directory(&source, &destination_root).is_err());
        assert!(destination_root.is_dir());
        std::fs::remove_dir(&destination_root).unwrap();

        let relative_destination = PathBuf::from(format!(
            "grax-relative-copy-{}-{}",
            std::process::id(),
            NEXT_PATH.fetch_add(1, Ordering::Relaxed)
        ));
        assert!(copy_owned_directory(&source, &relative_destination).is_err());
        assert!(!relative_destination.exists());

        let component = parent.join("component");
        std::fs::create_dir(&component).unwrap();
        assert!(copy_owned_directory(&source, &component.join("..").join("destination")).is_err());
        assert!(!destination_root.exists());

        let alias_parent = temp_path("owned-directory-copy-parent-alias");
        symlink(&parent, &alias_parent).unwrap();
        assert!(copy_owned_directory(&source, &alias_parent.join("destination")).is_err());
        assert!(!destination_root.exists());
        std::fs::remove_file(alias_parent).unwrap();

        let fifo = source_root.join("unsupported-fifo");
        create_fifo(&fifo);
        assert!(copy_owned_directory(&source, &destination_root).is_err());
        assert!(!destination_root.exists());
        assert!(fifo.symlink_metadata().is_ok());
        assert_eq!(
            std::fs::read(source_root.join("payload")).unwrap(),
            b"source payload"
        );

        std::fs::remove_file(fifo).unwrap();
        let socket = source_root.join("unsupported-socket");
        // macOS limits the bind spelling to a short sockaddr_un path. Bind under /tmp, then move
        // the socket node into the owned tree; traversal must reject its kind before opening it.
        let socket_bind = Path::new("/tmp").join(format!(
            "grax-r7b-socket-{}-{}",
            std::process::id(),
            NEXT_PATH.fetch_add(1, Ordering::Relaxed)
        ));
        let listener = std::os::unix::net::UnixListener::bind(&socket_bind).unwrap();
        std::fs::rename(&socket_bind, &socket).unwrap();
        assert!(copy_owned_directory(&source, &destination_root).is_err());
        assert!(!destination_root.exists());
        assert!(socket.symlink_metadata().is_ok());
        drop(listener);
        std::fs::remove_file(socket).unwrap();
        std::fs::remove_dir(component).unwrap();
        destroy_owned_directory(&source).unwrap();
        destroy_owned_directory(&other).unwrap();
        std::fs::remove_dir(parent).unwrap();
    }

    #[cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android"))]
    #[test]
    fn owned_directory_copy_entry_and_publication_failures_preserve_requested_destination() {
        let parent = temp_path("owned-directory-copy-publication-parent");
        let source_root = parent.join("source");
        let destination_root = parent.join("destination");
        std::fs::create_dir(&parent).unwrap();
        let source = claim_owned_directory(&source_root).unwrap();
        std::fs::write(source_root.join("payload"), b"source payload").unwrap();

        let mut conflicting_entry =
            |source: &OwnedDirectoryTarget, destination: &OwnedDirectoryTarget| {
                std::fs::write(destination.path.join("payload"), b"attempt conflict")
                    .map_err(io_error)?;
                copy_owned_directory_payload(source, destination, &mut |_| Ok(()))
            };
        assert!(copy_owned_directory_with(
            &source,
            &destination_root,
            &mut conflicting_entry,
            &mut |destination| DatabaseCopyAttempt::create_directory(destination.path()),
            &mut DatabaseCopyAttempt::cleanup,
        )
        .is_err());
        assert!(!destination_root.exists());
        assert_eq!(
            std::fs::read(source_root.join("payload")).unwrap(),
            b"source payload"
        );

        let mut publication_race =
            |source: &OwnedDirectoryTarget, destination: &OwnedDirectoryTarget| {
                copy_owned_directory_payload(source, destination, &mut |_| Ok(()))?;
                std::fs::create_dir(&destination_root).map_err(io_error)?;
                std::fs::write(destination_root.join("sentinel"), b"pre-existing").map_err(io_error)
            };
        assert!(copy_owned_directory_with(
            &source,
            &destination_root,
            &mut publication_race,
            &mut |destination| DatabaseCopyAttempt::create_directory(destination.path()),
            &mut DatabaseCopyAttempt::cleanup,
        )
        .is_err());
        assert_eq!(
            std::fs::read(destination_root.join("sentinel")).unwrap(),
            b"pre-existing"
        );
        assert_eq!(
            std::fs::read(source_root.join("payload")).unwrap(),
            b"source payload"
        );

        std::fs::remove_file(destination_root.join("sentinel")).unwrap();
        std::fs::remove_dir(&destination_root).unwrap();
        let destination = copy_owned_directory(&source, &destination_root).unwrap();
        destroy_owned_directory(&destination).unwrap();
        destroy_owned_directory(&source).unwrap();
        std::fs::remove_dir(parent).unwrap();
    }

    #[cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android"))]
    #[test]
    fn owned_directory_copy_detects_root_and_child_identity_exchange() {
        let parent = temp_path("owned-directory-copy-race-parent");
        let source_root = parent.join("source");
        let moved_source = parent.join("moved-source");
        let destination_root = parent.join("destination");
        std::fs::create_dir(&parent).unwrap();
        let source = claim_owned_directory(&source_root).unwrap();
        std::fs::write(source_root.join("victim"), b"original").unwrap();

        let mut swap_root = |source: &OwnedDirectoryTarget, destination: &OwnedDirectoryTarget| {
            std::fs::rename(&source.path, &moved_source).map_err(io_error)?;
            std::fs::create_dir(&source.path).map_err(io_error)?;
            std::fs::write(source.path.join(OWNED_DIRECTORY_SEAL), source.seal.unwrap())
                .map_err(io_error)?;
            copy_owned_directory_payload(source, destination, &mut |_| Ok(()))
        };
        let result = copy_owned_directory_with(
            &source,
            &destination_root,
            &mut swap_root,
            &mut |destination| DatabaseCopyAttempt::create_directory(destination.path()),
            &mut DatabaseCopyAttempt::cleanup,
        );
        assert!(matches!(result, Err(StorageError::Io(_))));
        assert!(!destination_root.exists());
        std::fs::remove_dir_all(&source_root).unwrap();
        std::fs::rename(&moved_source, &source_root).unwrap();

        let mut swapped = false;
        let result = copy_owned_directory_with(
            &source,
            &destination_root,
            &mut |source, destination| {
                copy_owned_directory_payload(source, destination, &mut |entry| {
                    if entry.file_name() == Some(std::ffi::OsStr::new("victim")) {
                        std::fs::remove_file(entry).map_err(io_error)?;
                        create_fifo(entry);
                        swapped = true;
                    }
                    Ok(())
                })
            },
            &mut |destination| DatabaseCopyAttempt::create_directory(destination.path()),
            &mut DatabaseCopyAttempt::cleanup,
        );
        assert!(swapped);
        assert!(matches!(result, Err(StorageError::Io(_))));
        assert!(!destination_root.exists());
        std::fs::remove_file(source_root.join("victim")).unwrap();
        std::fs::write(source_root.join("victim"), b"original").unwrap();

        let destination = copy_owned_directory(&source, &destination_root).unwrap();
        destroy_owned_directory(&destination).unwrap();
        destroy_owned_directory(&source).unwrap();
        std::fs::remove_dir(parent).unwrap();
    }

    #[cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android"))]
    #[test]
    fn owned_directory_copy_lock_and_allocation_failures_release_for_retry() {
        let parent = temp_path("owned-directory-copy-lock-parent");
        let source_root = parent.join("source");
        let destination_root = parent.join("destination");
        std::fs::create_dir(&parent).unwrap();
        let source = claim_owned_directory(&source_root).unwrap();
        std::fs::write(source_root.join("payload"), b"source payload").unwrap();

        let held = PathLock::acquire(&source.target().unwrap()).unwrap();
        assert!(matches!(
            copy_owned_directory(&source, &destination_root),
            Err(StorageError::DatabaseBusy { .. })
        ));
        drop(held);

        let mut payload_called = false;
        let result = copy_owned_directory_with(
            &source,
            &destination_root,
            &mut |_source, _destination| {
                payload_called = true;
                Ok(())
            },
            &mut |_destination| {
                Err(StorageError::Io(
                    "injected directory allocation permission failure".to_owned(),
                ))
            },
            &mut |_attempt| Ok(()),
        );
        assert!(matches!(
            result,
            Err(StorageError::Io(message)) if message.contains("allocation permission")
        ));
        assert!(!payload_called);
        assert!(!destination_root.exists());
        let allocation_result = create_owned_directory_attempt_with(
            &destination_root,
            false,
            &mut |_| Ok(()),
            &mut |_created| {
                Err(StorageError::Io(
                    "injected post-create allocation failure".to_owned(),
                ))
            },
        );
        assert!(matches!(
            allocation_result,
            Err(StorageError::Io(message)) if message.contains("post-create allocation")
        ));
        assert!(std::fs::read_dir(&parent)
            .unwrap()
            .filter_map(Result::ok)
            .all(|entry| !entry
                .file_name()
                .to_string_lossy()
                .starts_with(".grax-copy-dir-")));

        let destination = copy_owned_directory(&source, &destination_root).unwrap();
        destroy_owned_directory(&destination).unwrap();
        destroy_owned_directory(&source).unwrap();
        std::fs::remove_dir(parent).unwrap();
    }

    #[cfg(all(
        unix,
        any(target_vendor = "apple", target_os = "linux", target_os = "android")
    ))]
    #[test]
    fn owned_directory_copy_permission_failure_is_safe_when_enforced() {
        use std::os::unix::fs::PermissionsExt;

        let parent = temp_path("owned-directory-copy-permission-parent");
        let source_root = parent.join("source");
        let destination_root = parent.join("destination");
        std::fs::create_dir(&parent).unwrap();
        let source = claim_owned_directory(&source_root).unwrap();
        std::fs::write(source_root.join("payload"), b"source payload").unwrap();
        std::fs::set_permissions(&parent, std::fs::Permissions::from_mode(0o500)).unwrap();
        let result = copy_owned_directory(&source, &destination_root);
        std::fs::set_permissions(&parent, std::fs::Permissions::from_mode(0o700)).unwrap();

        match result {
            Err(StorageError::Io(_)) => assert!(!destination_root.exists()),
            Ok(destination) => {
                assert_eq!(
                    std::fs::read(destination_root.join("payload")).unwrap(),
                    b"source payload"
                );
                destroy_owned_directory(&destination).unwrap();
            }
            Err(error) => panic!("permission attempt returned unexpected error: {error}"),
        }
        assert_eq!(
            std::fs::read(source_root.join("payload")).unwrap(),
            b"source payload"
        );
        let destination = copy_owned_directory(&source, &destination_root).unwrap();
        destroy_owned_directory(&destination).unwrap();
        destroy_owned_directory(&source).unwrap();
        std::fs::remove_dir(parent).unwrap();
    }

    #[cfg(not(any(target_vendor = "apple", target_os = "linux", target_os = "android")))]
    #[test]
    fn owned_directory_copy_fails_closed_before_attempt_on_unsupported_platforms() {
        let source_path = temp_path("unsupported-directory-copy-source");
        let destination = temp_path("unsupported-directory-copy-destination");
        let source = OwnedDirectoryTarget {
            path: source_path.clone(),
            lock_identity: source_path,
            seal: Some([0; 32]),
            identity: DirectoryIdentity {
                volume: 0,
                object: 0,
            },
            pin: fixture_pin(),
            lock: None,
            #[cfg(not(windows))]
            quarantine: Default::default(),
            registration: None,
        };

        assert!(matches!(
            copy_owned_directory(&source, &destination),
            Err(StorageError::Io(message)) if message.contains("unavailable")
        ));
        assert!(!destination.exists());
    }

    #[test]
    fn selected_lifecycle_classifies_file_directory_and_missing_targets() {
        let file_authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("file").unwrap());
        let file = file_authority.path().unwrap();
        let directory = temp_path("directory");
        let missing = temp_path("missing");
        std::fs::write(&file, b"fixture").unwrap();
        std::fs::create_dir(&directory).unwrap();

        assert!(matches!(
            SelectedDatabaseLifecycle::resolve_target(&file).unwrap(),
            DatabaseTarget::ExistingFile { .. }
        ));
        assert!(matches!(
            SelectedDatabaseLifecycle::resolve_target(&directory).unwrap(),
            DatabaseTarget::ExistingDirectory { .. }
        ));
        assert!(matches!(
            SelectedDatabaseLifecycle::resolve_target(&missing).unwrap(),
            DatabaseTarget::Missing { .. }
        ));

        std::fs::remove_file(&file).unwrap();
        file_authority.checked_cleanup().unwrap();
        std::fs::remove_dir(directory).unwrap();
    }

    #[test]
    fn missing_target_identity_is_stable_under_its_canonical_parent() {
        let target = temp_path("stable-missing");
        let first = SelectedDatabaseLifecycle::resolve_target(&target).unwrap();
        let second = SelectedDatabaseLifecycle::resolve_target(&target).unwrap();
        assert_eq!(first.lock_identity(), second.lock_identity());
        assert_eq!(first.path(), target);
        assert!(!target.exists());
    }

    #[cfg(unix)]
    #[test]
    fn existing_symlink_and_canonical_target_share_lock_identity() {
        use std::os::unix::fs::symlink;

        let target_authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("alias-target").unwrap(),
        );
        let target = target_authority.path().unwrap();
        let alias = temp_path("alias-link");
        std::fs::write(&target, b"fixture").unwrap();
        symlink(&target, &alias).unwrap();

        let direct = SelectedDatabaseLifecycle::resolve_target(&target).unwrap();
        let linked = SelectedDatabaseLifecycle::resolve_target(&alias).unwrap();
        assert_eq!(direct.lock_identity(), linked.lock_identity());

        std::fs::remove_file(alias).unwrap();
        std::fs::remove_file(&target).unwrap();
        target_authority.checked_cleanup().unwrap();
    }

    #[test]
    fn invalid_parent_remains_a_typed_io_error() {
        let missing_parent = temp_path("missing-parent").join("database.graxdb");
        assert!(matches!(
            SelectedDatabaseLifecycle::resolve_target(&missing_parent),
            Err(StorageError::Io(message)) if message.contains("canonicalize")
        ));
    }

    #[cfg(unix)]
    #[test]
    fn existing_filesystem_root_preserves_direct_canonical_identity() {
        let target = SelectedDatabaseLifecycle::resolve_target(Path::new("/")).unwrap();
        assert!(matches!(target, DatabaseTarget::ExistingDirectory { .. }));
        assert_eq!(target.lock_identity(), Path::new("/"));
    }

    /// A closed database made by the selected engine, beside the path a copy is to publish and a
    /// file the copy does not own.
    #[cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android"))]
    struct CopyFixture {
        root: super::super::identity::rejection_support::ScratchRoot,
        source: PathBuf,
        destination: PathBuf,
        source_before: std::collections::BTreeMap<PathBuf, Option<Vec<u8>>>,
    }

    #[cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android"))]
    impl CopyFixture {
        fn new() -> Self {
            let root = super::super::identity::rejection_support::ScratchRoot::new();
            let source = root.child("source");
            drop(crate::Database::create(&source).unwrap());
            std::fs::write(root.child("bystander"), b"not the copy's").unwrap();
            let source_before = super::super::identity::rejection_support::tree_bytes(&source);
            Self {
                destination: root.child("destination"),
                root,
                source,
                source_before,
            }
        }

        fn assert_source_and_bystander_unchanged(&self) {
            assert_eq!(
                super::super::identity::rejection_support::tree_bytes(&self.source),
                self.source_before
            );
            assert_eq!(
                std::fs::read(self.root.child("bystander")).unwrap(),
                b"not the copy's"
            );
        }

        /// The names beside the endpoints that a copy attempt made.
        fn staging_entries(&self) -> Vec<PathBuf> {
            std::fs::read_dir(self.root.child(""))
                .unwrap()
                .map(|entry| entry.unwrap().path())
                .filter(|path| {
                    path.file_name().is_some_and(|name| {
                        let name = name.to_string_lossy();
                        name.starts_with(".grax-copy-") || name.starts_with(".grax-destroy-")
                    })
                })
                .collect()
        }

        /// Both endpoints can be locked and copied again.
        fn assert_copies_now(&self) {
            copy_database(&self.source, &self.destination).unwrap();
            drop(crate::Database::open(&self.destination).unwrap());
        }
    }

    #[cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android"))]
    #[test]
    fn a_store_attempt_is_private_pinned_and_removed_by_identity() {
        use std::os::unix::fs::PermissionsExt;
        let fixture = CopyFixture::new();
        let mut attempt = DatabaseCopyAttempt::create_store(&fixture.destination).unwrap();
        let staging = attempt.staging_path().to_path_buf();
        let owned = attempt.directory_ownership().unwrap();
        assert!(owned.seal.is_none() && owned.lock.is_some());
        owned.pin.verify(owned.identity).unwrap();
        let mode = std::fs::metadata(&staging).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o700);
        let held: Vec<_> = std::fs::read_dir(&staging)
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();
        assert_eq!(held, ["LOCK"]);
        assert_eq!(std::fs::metadata(staging.join("LOCK")).unwrap().len(), 0);
        attempt.finish_payload().unwrap();

        // A directory that is not the pinned one is never removed, whatever it holds.
        let moved = fixture.root.child("moved");
        std::fs::rename(&staging, &moved).unwrap();
        std::fs::create_dir(&staging).unwrap();
        std::fs::write(staging.join("theirs"), b"theirs").unwrap();
        assert!(attempt.cleanup().is_err());
        assert_eq!(std::fs::read(staging.join("theirs")).unwrap(), b"theirs");
        std::fs::remove_dir_all(&staging).unwrap();
        std::fs::rename(&moved, &staging).unwrap();
        attempt.cleanup().unwrap();
        assert!(fixture.staging_entries().is_empty());
        assert!(!fixture.destination.exists());
    }

    #[cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android"))]
    #[test]
    fn a_store_attempt_in_a_missing_parent_creates_nothing() {
        let fixture = CopyFixture::new();
        let before = names(&fixture.root.child(""));
        let destination = fixture.root.child("missing").join("destination");
        let result = DatabaseCopyAttempt::create_store(&destination);
        assert!(matches!(result, Err(StorageError::Io(text)) if text.contains("No such file")));
        assert_eq!(names(&fixture.root.child("")), before);
    }

    #[cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android"))]
    #[test]
    fn a_store_attempt_whose_directory_cannot_be_made_creates_nothing() {
        let fixture = CopyFixture::new();
        let before = names(&fixture.root.child(""));
        let destination = fixture.root.child("bystander").join("destination");
        let result = DatabaseCopyAttempt::create_store(&destination);
        assert!(matches!(result, Err(StorageError::Io(text)) if text.contains("Not a directory")));
        assert_eq!(names(&fixture.root.child("")), before);
    }

    #[cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android"))]
    #[test]
    fn a_store_attempt_whose_lock_already_exists_fails_and_removes_its_directory() {
        let fixture = CopyFixture::new();
        let before = names(&fixture.root.child(""));
        let mut planted = false;
        let result = create_owned_directory_attempt_with(
            &fixture.destination,
            true,
            &mut |_| Ok(()),
            &mut |dir| {
                std::fs::File::create_new(dir.join("LOCK")).map_err(io_error)?;
                planted = true;
                Ok(())
            },
        );
        assert!(planted, "the planted LOCK must have been created first");
        assert!(matches!(result, Err(StorageError::Io(text)) if text.contains("File exists")));
        assert_eq!(names(&fixture.root.child("")), before);
    }

    #[cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android"))]
    #[test]
    fn a_store_attempt_creates_its_lock_in_the_pinned_directory_not_at_the_name() {
        let fixture = CopyFixture::new();
        let moved = fixture.root.child("moved");
        let result = create_owned_directory_attempt_with(
            &fixture.destination,
            true,
            &mut |_| Ok(()),
            &mut |dir| {
                std::fs::rename(dir, &moved).map_err(io_error)?;
                std::fs::create_dir(dir).map_err(io_error)?;
                std::fs::write(dir.join("theirs"), b"theirs").map_err(io_error)
            },
        );
        let Err(StorageError::Io(text)) = result else {
            panic!("an attempt whose directory was replaced must fail");
        };
        assert!(text.contains("identity changed"), "{text}");
        assert!(text.contains("allocation cleanup also failed"), "{text}");
        let impostor: Vec<_> = fixture.staging_entries();
        assert_eq!(impostor.len(), 1);
        // The attempt moved away; what stands at its name is not named as the retained attempt.
        assert!(!text.contains("retained at"), "{text}");
        assert!(
            text.ends_with(&format!("state of {} unknown", impostor[0].display())),
            "{text}"
        );
        assert_eq!(names(&moved), ["LOCK"]);
        assert_eq!(names(&impostor[0]), ["theirs"]);
        assert_eq!(
            std::fs::read(impostor[0].join("theirs")).unwrap(),
            b"theirs"
        );
    }

    #[cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android"))]
    #[test]
    fn a_published_store_attempt_is_removed_completely_by_the_native_destroy() {
        let fixture = CopyFixture::new();
        let root = fixture.root.child("");
        let mut attempt = DatabaseCopyAttempt::create_store(&fixture.destination).unwrap();
        for entry in std::fs::read_dir(&fixture.source).unwrap() {
            let name = entry.unwrap().file_name();
            if name != "LOCK" {
                let staged = attempt.staging_path().join(&name);
                std::fs::copy(fixture.source.join(&name), staged).unwrap();
            }
        }
        attempt.finish_payload().unwrap();
        let staging = attempt.staging_path().to_path_buf();
        attempt
            .publish(&fixture.destination, &fixture.destination)
            .unwrap();
        // Publication released the staging claim, before the attempt is dropped.
        assert!(PathLock::acquire(&resolve_portable_target(&staging).unwrap()).is_ok());
        drop(attempt);
        assert_eq!(names(&fixture.destination), names(&fixture.source));
        assert_eq!(names(&root), ["bystander", "destination", "source"]);
        drop(crate::Database::open(&fixture.destination).unwrap());

        destroy_database(&fixture.destination).unwrap();
        assert_eq!(names(&root), ["bystander", "source"]);
        fixture.assert_source_and_bystander_unchanged();
    }

    #[cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android"))]
    #[test]
    fn a_store_attempt_is_claimed_before_it_is_pinned_and_a_pin_failure_leaves_no_claim() {
        let fixture = CopyFixture::new();
        let mut seen = None;
        let result = create_owned_directory_attempt_with(
            &fixture.destination,
            true,
            &mut |staging| {
                let claim = PathLock::acquire(&resolve_portable_target(staging)?);
                seen = Some((staging.to_path_buf(), claim.is_err()));
                Err(StorageError::Io("stop at pin".to_owned()))
            },
            &mut |_| Ok(()),
        );
        let (staging, was_claimed) = seen.expect("the pin step runs");
        assert!(was_claimed);
        let Err(StorageError::Io(text)) = result else {
            panic!("a pin failure must fail the allocation");
        };
        let kept = format!(
            "retaining unverified private directory attempt {}",
            staging.display()
        );
        assert!(
            text.contains("stop at pin") && text.contains(&kept),
            "{text}"
        );
        assert!(names(&staging).is_empty());
        assert!(PathLock::acquire(&resolve_portable_target(&staging).unwrap()).is_ok());
    }

    /// Lets one entry be removed and refuses the rest; each call checks the quarantine is claimed.
    #[cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android"))]
    fn fail_after_one() -> impl FnMut(PublicationStep, &Path) -> Result<(), StorageError> {
        let mut calls = 0;
        move |step, entry| {
            if step != PublicationStep::Removal {
                return Ok(());
            }
            let quarantined = resolve_portable_target(entry.parent().unwrap())?;
            let claim = PathLock::acquire(&quarantined);
            assert!(matches!(claim, Err(StorageError::DatabaseBusy { .. })));
            calls += 1;
            match calls {
                1 => Ok(()),
                _ => Err(StorageError::Io("injected removal failure".to_owned())),
            }
        }
    }

    #[cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android"))]
    #[test]
    fn a_part_removed_store_attempt_stays_where_it_is_named_and_a_sealed_one_goes_back() {
        let fixture = CopyFixture::new();
        let root = fixture.root.child("");
        let plant = |dir: &Path| {
            for name in ["a", "b", "c"] {
                std::fs::write(dir.join(name), name).unwrap();
            }
        };

        let sealed = create_owned_directory_attempt(&fixture.destination).unwrap();
        plant(&sealed.path);
        let result = destroy_owned_directory_with_hook(&sealed, &mut fail_after_one());
        assert!(
            matches!(result, Err(StorageError::Io(text)) if text == "injected removal failure")
        );
        assert_eq!(names(&sealed.path).len(), 3);
        assert!(!names(&root)
            .iter()
            .any(|name| name.to_string_lossy().starts_with(".grax-destroy-")));
        std::fs::remove_dir_all(&sealed.path).unwrap();
        let before = names(&root);

        let store = create_owned_directory_attempt_with(
            &fixture.destination,
            true,
            &mut |_| Ok(()),
            &mut |_| Ok(()),
        )
        .unwrap();
        plant(&store.path);
        let Err(StorageError::Io(text)) =
            destroy_owned_directory_with_hook(&store, &mut fail_after_one())
        else {
            panic!("a refused removal must fail");
        };
        assert!(!store.path.exists());
        let quarantine: Vec<_> = names(&root)
            .into_iter()
            .filter(|name| name.to_string_lossy().starts_with(".grax-destroy-"))
            .collect();
        assert_eq!(quarantine.len(), 1);
        let residue = root.join(&quarantine[0]).join("database-root");
        // Both failures are reported: the removal's, and the quarantine's, which holds the residue.
        let first = format!(
            "io error: io error: injected removal failure; retained at {}; quarantine removal also failed: ",
            residue.display()
        );
        let last = format!("; retained at {}", root.join(&quarantine[0]).display());
        assert!(text.starts_with(&first) && text.ends_with(&last), "{text}");
        assert!(text.to_lowercase().contains("not empty"), "{text}");
        let left = names(&residue);
        assert_eq!(left.len(), 3, "one of LOCK, a, b and c was removed");
        assert!(left
            .iter()
            .all(|name| ["LOCK", "a", "b", "c"].iter().any(|known| name == known)));
        let mut expected = before;
        expected.extend(quarantine);
        expected.sort();
        assert_eq!(names(&root), expected);
        // The residue keeps its pathname claimed for as long as the attempt holds its lock.
        let claim = || PathLock::acquire(&resolve_portable_target(&residue).unwrap());
        assert!(matches!(claim(), Err(StorageError::DatabaseBusy { .. })));
        drop(store);
        assert!(claim().is_ok());

        // A rollback never puts part-removed content back, even for a sealed token.
        let sealed = create_owned_directory_attempt(&fixture.destination).unwrap();
        plant(&sealed.path);
        let target = resolve_portable_target(&sealed.path).unwrap();
        let result = destroy_directory_payload_with(&target, &sealed, false, &mut fail_after_one());
        assert!(matches!(result, Err(StorageError::Io(text)) if text.contains("retained at")));
        assert!(!sealed.path.exists());
    }

    /// A directory made unreadable, made readable again when it is restored or on unwind.
    #[cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android"))]
    struct Unreadable(Option<PathBuf>);

    #[cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android"))]
    impl Unreadable {
        fn make(path: PathBuf) -> Self {
            use std::os::unix::fs::PermissionsExt;
            let guard = Self(Some(path));
            let path = guard.0.as_ref().unwrap();
            std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o000)).unwrap();
            guard
        }

        fn restore(mut self) -> PathBuf {
            use std::os::unix::fs::PermissionsExt;
            let path = self.0.as_ref().unwrap();
            std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700)).unwrap();
            self.0.take().unwrap()
        }
    }

    #[cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android"))]
    impl Drop for Unreadable {
        fn drop(&mut self) {
            use std::os::unix::fs::PermissionsExt;
            if let Some(path) = self.0.take() {
                let _ = std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700));
            }
        }
    }

    #[cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android"))]
    #[test]
    fn a_quarantined_directory_whose_identity_cannot_be_established_is_not_reported_as_retained() {
        let fixture = CopyFixture::new();
        let store = create_owned_directory_attempt_with(
            &fixture.destination,
            true,
            &mut |_| Ok(()),
            &mut |_| Ok(()),
        )
        .unwrap();
        let mut sealed_off = None;
        let result = destroy_owned_directory_with_hook(&store, &mut |step, entry| {
            if step != PublicationStep::Quarantined {
                return Ok(());
            }
            sealed_off = Some(Unreadable::make(entry.parent().unwrap().to_path_buf()));
            Err(StorageError::Io("stop after the move".to_owned()))
        });
        let quarantine = sealed_off.expect("the directory was quarantined").restore();
        let staged = quarantine.join("database-root");
        let Err(StorageError::Io(text)) = result else {
            panic!("a failed check must fail the removal");
        };
        assert!(text.contains("stop after the move; state of"), "{text}");
        assert!(
            text.contains(&format!("state of {} unknown", staged.display())),
            "{text}"
        );
        assert!(
            !text.contains(&format!("retained at {}", staged.display())),
            "{text}"
        );
        assert!(staged.is_dir(), "the directory is left where it was moved");
    }

    #[cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android"))]
    #[test]
    fn a_published_attempt_is_rolled_back_under_the_claim_the_copy_holds() {
        let fixture = CopyFixture::new();
        let before = names(&fixture.root.child(""));
        let mut attempt = DatabaseCopyAttempt::create_store(&fixture.destination).unwrap();
        attempt.finish_payload().unwrap();
        let held = PathLock::acquire(&resolve_portable_target(&fixture.destination).unwrap());
        attempt
            .publish(&fixture.destination, &fixture.destination)
            .unwrap();
        assert_eq!(names(&fixture.destination), ["LOCK"]);
        // A removal that claims the path itself would refuse itself against the copy's claim.
        let claiming = destroy_owned_directory(attempt.directory_ownership().unwrap());
        assert!(matches!(claiming, Err(StorageError::DatabaseBusy { .. })));

        attempt.cleanup().unwrap();

        drop(held);
        assert_eq!(names(&fixture.root.child("")), before);
    }

    #[cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android"))]
    #[test]
    fn a_rollback_never_removes_a_destination_that_was_replaced() {
        let fixture = CopyFixture::new();
        let mut attempt = DatabaseCopyAttempt::create_store(&fixture.destination).unwrap();
        attempt
            .publish(&fixture.destination, &fixture.destination)
            .unwrap();
        let moved = fixture.root.child("moved");
        std::fs::rename(&fixture.destination, &moved).unwrap();
        std::fs::create_dir(&fixture.destination).unwrap();
        std::fs::write(fixture.destination.join("theirs"), b"theirs").unwrap();

        let refused = |attempt: &mut DatabaseCopyAttempt| {
            let result = attempt.cleanup();
            assert!(
                matches!(result, Err(StorageError::Io(text)) if text.contains("destination replaced"))
            );
            assert_eq!(names(&moved), ["LOCK"]);
        };

        refused(&mut attempt);
        assert_eq!(names(&fixture.destination), ["theirs"]);

        // A regular file, then a symbolic link, put there instead: refused the same way.
        std::fs::remove_dir_all(&fixture.destination).unwrap();
        std::fs::write(&fixture.destination, b"theirs").unwrap();
        refused(&mut attempt);
        assert_eq!(std::fs::read(&fixture.destination).unwrap(), b"theirs");
        std::fs::remove_file(&fixture.destination).unwrap();
        std::os::unix::fs::symlink(&moved, &fixture.destination).unwrap();
        refused(&mut attempt);
        assert_eq!(std::fs::read_link(&fixture.destination).unwrap(), moved);
    }

    #[cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android"))]
    #[test]
    fn a_replaced_object_found_before_any_removal_is_put_back_even_for_a_store_attempt() {
        let fixture = CopyFixture::new();
        let store = DatabaseCopyAttempt::create_store(&fixture.destination).unwrap();
        let owned = store.directory_ownership().unwrap();
        let (origin, staged) = (fixture.root.child("origin"), fixture.root.child("staged"));
        std::fs::create_dir(&staged).unwrap();
        std::fs::write(staged.join("theirs"), b"theirs").unwrap();

        let result = remove_and_settle(&staged, &origin, owned, false, &mut |_, _| Ok(()));

        assert!(
            matches!(result, Err(StorageError::Io(text)) if text.contains("identity changed") && !text.contains("retained"))
        );
        assert!(!staged.exists());
        assert_eq!(std::fs::read(origin.join("theirs")).unwrap(), b"theirs");
    }

    #[cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android"))]
    #[test]
    fn a_mismatched_object_goes_back_and_a_failed_putting_back_reports_its_error() {
        let fixture = CopyFixture::new();
        let store = DatabaseCopyAttempt::create_store(&fixture.destination).unwrap();
        let owned = store.directory_ownership().unwrap();
        // Found after the quarantine rename: the object goes back where it was.
        let other = fixture.root.child("other");
        std::fs::create_dir(&other).unwrap();
        std::fs::write(other.join("theirs"), b"theirs").unwrap();
        let result =
            quarantine_and_remove_owned_directory(&other, owned, false, &mut |_, _| Ok(()));
        assert!(matches!(result, Err(StorageError::Io(text)) if text.contains("identity changed")));
        assert_eq!(std::fs::read(other.join("theirs")).unwrap(), b"theirs");
        assert!(!fixture.root.child("").read_dir().unwrap().any(|entry| {
            entry
                .unwrap()
                .file_name()
                .to_string_lossy()
                .starts_with(".grax-destroy-")
        }));

        // Found after a failed removal, with the origin taken: the failure is reported.
        let (origin, staged) = (fixture.root.child("origin"), fixture.root.child("staged"));
        std::fs::create_dir(&staged).unwrap();
        std::fs::write(staged.join("theirs"), b"theirs").unwrap();
        std::fs::create_dir(&origin).unwrap();

        let result = remove_and_settle(&staged, &origin, owned, false, &mut |_, _| Ok(()));
        let Err(StorageError::Io(text)) = result else {
            panic!("a refused restoration must fail");
        };
        assert!(text.contains("identity changed"), "{text}");
        assert!(
            text.contains("an object that is not the attempt's directory"),
            "{text}"
        );
        let exist = rustix::io::Errno::EXIST.to_string();
        let failed = format!("to {} failed: io error: {exist}", origin.display());
        assert!(text.contains(&failed), "{text}");
        assert!(
            text.ends_with(&format!("; retained at {}", staged.display())),
            "{text}"
        );
        assert_eq!(std::fs::read(staged.join("theirs")).unwrap(), b"theirs");
        assert!(names(&origin).is_empty());
    }

    #[cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android"))]
    fn names(directory: &Path) -> Vec<std::ffi::OsString> {
        let mut names: Vec<_> = std::fs::read_dir(directory)
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();
        names.sort();
        names
    }

    #[cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android"))]
    fn write_partial_payload(attempt: &DatabaseCopyAttempt) -> Result<(), StorageError> {
        std::fs::write(attempt.staging_path().join("partial"), b"partial").map_err(io_error)
    }

    #[cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android"))]
    #[test]
    fn failed_partial_directory_copy_removes_only_its_staging_directory_and_releases_locks() {
        let fixture = CopyFixture::new();
        let mut staging = None;
        let mut partial =
            |_: &DatabaseTarget, _: &ClosedSourceGuard, attempt: &mut DatabaseCopyAttempt| {
                write_partial_payload(attempt)?;
                staging = Some(attempt.staging_path().to_path_buf());
                Err(StorageError::Io("injected mid-copy failure".to_owned()))
            };

        let result = copy_database_with(
            directory_copy_supported(),
            &fixture.source,
            &fixture.destination,
            &mut partial,
            &mut |destination| DatabaseCopyAttempt::create_directory(destination.path()),
            &mut DatabaseCopyAttempt::cleanup,
            &mut |_, _| Ok(()),
        );
        assert!(matches!(result, Err(StorageError::Io(message)) if message.contains("mid-copy")));
        assert!(!staging.expect("the payload ran").exists());
        assert!(fixture.staging_entries().is_empty());
        assert!(!fixture.destination.exists());
        fixture.assert_source_and_bystander_unchanged();
        fixture.assert_copies_now();
    }

    #[cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android"))]
    #[test]
    fn directory_cleanup_failure_never_publishes_or_removes_the_requested_destination() {
        let fixture = CopyFixture::new();
        let mut residue = None;
        let mut partial =
            |_: &DatabaseTarget, _: &ClosedSourceGuard, attempt: &mut DatabaseCopyAttempt| {
                write_partial_payload(attempt)?;
                Err(StorageError::Io("injected payload failure".to_owned()))
            };
        let mut cleanup = |attempt: &mut DatabaseCopyAttempt| {
            residue = Some(attempt.staging_path().to_path_buf());
            Err(StorageError::Io("injected cleanup failure".to_owned()))
        };

        let result = copy_database_with(
            directory_copy_supported(),
            &fixture.source,
            &fixture.destination,
            &mut partial,
            &mut |destination| DatabaseCopyAttempt::create_directory(destination.path()),
            &mut cleanup,
            &mut |_, _| Ok(()),
        );
        assert!(matches!(
            result,
            Err(StorageError::Io(message))
                if message.contains("payload failure") && message.contains("cleanup failure")
        ));
        assert!(!fixture.destination.exists());
        fixture.assert_source_and_bystander_unchanged();
        let residue = residue.expect("cleanup receives the attempt-owned staging path");
        assert_eq!(fixture.staging_entries(), vec![residue.clone()]);
        assert_eq!(std::fs::read(residue.join("partial")).unwrap(), b"partial");

        std::fs::remove_dir_all(residue).unwrap();
        fixture.assert_copies_now();
    }

    #[cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android"))]
    #[test]
    fn staging_failure_on_a_real_store_preserves_it_and_lock_reuse() {
        let fixture = CopyFixture::new();
        let mut payload_called = false;
        let mut payload =
            |_: &DatabaseTarget, _: &ClosedSourceGuard, _: &mut DatabaseCopyAttempt| {
                payload_called = true;
                Ok(())
            };
        let mut fail_staging = |_destination: &DatabaseTarget| {
            Err(StorageError::Io(
                "injected staging permission failure".to_owned(),
            ))
        };

        let result = copy_database_with(
            directory_copy_supported(),
            &fixture.source,
            &fixture.destination,
            &mut payload,
            &mut fail_staging,
            &mut |_staging| Ok(()),
            &mut |_, _| Ok(()),
        );
        assert!(matches!(
            result,
            Err(StorageError::Io(message)) if message.contains("staging permission")
        ));
        assert!(!payload_called);
        assert!(fixture.staging_entries().is_empty());
        assert!(!fixture.destination.exists());
        fixture.assert_source_and_bystander_unchanged();
        fixture.assert_copies_now();
    }

    #[cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android"))]
    #[test]
    fn destination_created_during_a_directory_payload_is_preserved_and_staging_is_cleaned() {
        let fixture = CopyFixture::new();
        let mut payload =
            |_: &DatabaseTarget, _: &ClosedSourceGuard, attempt: &mut DatabaseCopyAttempt| {
                write_partial_payload(attempt)?;
                std::fs::write(&fixture.destination, b"sentinel destination").map_err(io_error)
            };

        let result = copy_database_with(
            directory_copy_supported(),
            &fixture.source,
            &fixture.destination,
            &mut payload,
            &mut |destination| DatabaseCopyAttempt::create_directory(destination.path()),
            &mut DatabaseCopyAttempt::cleanup,
            &mut |_, _| Ok(()),
        );
        assert!(matches!(result, Err(StorageError::Io(_))));
        assert_eq!(
            std::fs::read(&fixture.destination).unwrap(),
            b"sentinel destination"
        );
        assert!(fixture.staging_entries().is_empty());
        fixture.assert_source_and_bystander_unchanged();

        std::fs::remove_file(&fixture.destination).unwrap();
        fixture.assert_copies_now();
    }
}
