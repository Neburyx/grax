//! Copies a closed source's files into the staging directory of a store attempt. Every file is
//! found by status without following links, and one with no bytes is created empty and is never
//! opened: its inode may be another store's engine lock reached by an alias, and closing a
//! descriptor on it would release that lock for this process. The source's own `LOCK` is the
//! guard's and the destination's is the attempt's, so neither is touched.

use std::ffi::OsStr;
use std::os::fd::BorrowedFd;
use std::os::unix::ffi::OsStrExt;
use std::path::Path;

use rustix::fs::{fstat, openat, statat, AtFlags, Dir, FileType, Mode, OFlags, Stat};

use super::copy_inventory::{owned_name, refused};
use crate::kv::lifecycle::{copy_io_error, ClosedSourceGuard, PayloadStep};
use crate::StorageError;

/// Copies each engine file of the pinned source directory into `staging`, flushing each through
/// its own descriptor. `before_entry` runs with a file's path before anything is opened or created
/// for it. An entry that is no longer an engine file was replaced after it was checked.
pub(super) fn copy_owned_files(
    source: &Path,
    guard: &ClosedSourceGuard,
    staging: BorrowedFd<'_>,
    before_entry: &mut dyn FnMut(&Path) -> Result<(), StorageError>,
    step: &mut dyn FnMut(PayloadStep, &Path) -> std::io::Result<()>,
) -> Result<(), StorageError> {
    let directory = guard.directory();
    for entry in Dir::read_from(directory).map_err(copy_io_error)? {
        let entry = entry.map_err(copy_io_error)?;
        let name = entry.file_name();
        if matches!(name.to_bytes(), b"." | b".." | b"LOCK") {
            continue;
        }
        let path = source.join(OsStr::from_bytes(name.to_bytes()));
        // What the hook may change is looked at again after it ran, before anything is opened.
        let observe = || {
            let status = statat(directory, name, AtFlags::SYMLINK_NOFOLLOW).map_err(|error| {
                match copy_io_error(error) {
                    StorageError::NoSpace => StorageError::NoSpace,
                    _ => refused(&path, &format!("entry cannot be examined: {error}")),
                }
            })?;
            match FileType::from_raw_mode(status.st_mode).is_file()
                && name.to_str().is_ok_and(owned_name)
            {
                true => Ok(status),
                false => Err(refused(&path, "entry changed after it was checked")),
            }
        };
        let examined = observe()?;
        let key = |status: &Stat| (status.st_dev, status.st_ino, status.st_size);
        // Whatever ran since it was looked at may have replaced it: nothing is decided or opened
        // on what an earlier look found.
        let unchanged = || match observe() {
            Ok(status) if key(&status) == key(&examined) => Ok(status),
            Ok(_) => Err(refused(&path, "entry changed while the copy was paused")),
            Err(error) => Err(error),
        };
        before_entry(&path)?;
        unchanged()?;
        let flags = OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL | OFlags::NOFOLLOW;
        step(PayloadStep::Create, &path).map_err(copy_io_error)?;
        let created = openat(
            staging,
            name,
            flags | OFlags::CLOEXEC,
            Mode::from_raw_mode(0o600),
        )
        .map_err(copy_io_error)?;
        let mut created = std::fs::File::from(created);
        if unchanged()?.st_size > 0 {
            step(PayloadStep::Copy, &path).map_err(copy_io_error)?;
            unchanged()?;
            copy_bytes(directory, name, &examined, &path, &mut created)?;
        }
        step(PayloadStep::Flush, &path).map_err(copy_io_error)?;
        created.sync_all().map_err(copy_io_error)?;
    }
    Ok(())
}

/// Copies the file `name`, opened without following links and required to be the file that was
/// examined.
fn copy_bytes(
    directory: BorrowedFd<'_>,
    name: &std::ffi::CStr,
    examined: &Stat,
    path: &Path,
    created: &mut std::fs::File,
) -> Result<(), StorageError> {
    let flags = OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC;
    let opened = openat(directory, name, flags, Mode::empty()).map_err(copy_io_error)?;
    let held = fstat(&opened).map_err(copy_io_error)?;
    if (held.st_dev, held.st_ino) != (examined.st_dev, examined.st_ino)
        || !FileType::from_raw_mode(held.st_mode).is_file()
    {
        return Err(refused(path, "entry changed while it was copied"));
    }
    std::io::copy(&mut std::fs::File::from(opened), created).map_err(copy_io_error)?;
    Ok(())
}
