//! What a copy source may hold: only files the engine owns, found by status without following
//! links, with a `CURRENT` that names a nonempty manifest. Nothing but `CURRENT` is opened. The
//! source's own engine lock is the guard's and is never opened here. Closing the descriptor on
//! `CURRENT` could release a lock this process holds only if that inode were another store's lock
//! inode, reached by an alias the copy accepts as residue.
//!
//! The entries are examined once, before the engine lists the column families by reading `CURRENT`
//! and the manifest by path. The two steps assume the entries keep their identity in between, the
//! stable-path assumption of the whole copy; nothing here enforces it.

use std::ffi::OsStr;
use std::io::Read;
use std::os::unix::ffi::OsStrExt;
use std::path::Path;

use rustix::fs::{fstat, openat, statat, AtFlags, Dir, FileType, Mode, OFlags};
use rustix::io::Errno;

use crate::kv::lifecycle::{io_error, ClosedSourceGuard};
use crate::StorageError;

/// One to twenty ASCII digits that fit a `u64`. Zero padding is the engine's own.
fn number(text: &str) -> bool {
    (1..=20).contains(&text.len())
        && text.bytes().all(|byte| byte.is_ascii_digit())
        && text.parse::<u64>().is_ok()
}

/// Whether the engine writes a file of this whole name, or leaves it behind as recognised residue.
/// `LOCK` belongs to the guard and is not asked about.
pub(super) fn owned_name(name: &str) -> bool {
    let numbered = |prefix: &str, temporary: bool| {
        name.strip_prefix(prefix).is_some_and(|rest| {
            number(rest) || (temporary && rest.strip_suffix(".dbtmp").is_some_and(number))
        })
    };
    matches!(name, "CURRENT" | "IDENTITY" | "LOG" | "LOG.old")
        || numbered("LOG.old.", false)
        || numbered("MANIFEST-", false)
        || numbered("OPTIONS-", true)
        || numbered("COMPACTION_PROGRESS-", true)
        || name.split_once('.').is_some_and(|(stem, extension)| {
            number(stem) && matches!(extension, "sst" | "ldb" | "log" | "blob" | "dbtmp")
        })
}

/// The path is written escaped, so names that are not UTF-8 stay distinct in the message.
pub(super) fn refused(path: &Path, reason: &str) -> StorageError {
    StorageError::Io(format!(
        "copy source is not a copyable store, {reason}: {path:?}"
    ))
}

/// Refuses, naming the entry, anything in the pinned source directory that the engine does not
/// own, and a `CURRENT` that does not name a nonempty manifest. Read before the engine is asked
/// anything, because the engine follows links.
pub(super) fn require_owned_files(
    source: &Path,
    guard: &ClosedSourceGuard,
) -> Result<(), StorageError> {
    let directory = guard.directory();
    for entry in Dir::read_from(directory).map_err(io_error)? {
        let entry = entry.map_err(io_error)?;
        let name = entry.file_name();
        if matches!(name.to_bytes(), b"." | b".." | b"LOCK") {
            continue;
        }
        let status = statat(directory, name, AtFlags::SYMLINK_NOFOLLOW).map_err(io_error)?;
        let kind = FileType::from_raw_mode(status.st_mode);
        let reason = if kind.is_symlink() {
            "entry is a symlink"
        } else if kind.is_dir() {
            "entry is a subdirectory"
        } else if !kind.is_file() {
            "entry is not a regular file"
        } else if !name.to_str().is_ok_and(owned_name) {
            "entry is not an engine file"
        } else {
            continue;
        };
        return Err(refused(
            &source.join(OsStr::from_bytes(name.to_bytes())),
            reason,
        ));
    }
    let nonempty = |name: &str| {
        let reason = match statat(directory, name, AtFlags::SYMLINK_NOFOLLOW) {
            Ok(found) if FileType::from_raw_mode(found.st_mode).is_file() && found.st_size > 0 => {
                return Ok(found)
            }
            Ok(_) => "is empty or not a regular file",
            Err(Errno::NOENT) => "is missing",
            Err(error) => return Err(io_error(error)),
        };
        Err(refused(&source.join(name), &format!("{name} {reason}")))
    };
    let current = source.join("CURRENT");
    let status = nonempty("CURRENT")?;
    let flags = OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC;
    let file = openat(directory, "CURRENT", flags, Mode::empty()).map_err(io_error)?;
    let held = fstat(&file).map_err(io_error)?;
    if (held.st_dev, held.st_ino) != (status.st_dev, status.st_ino)
        || !FileType::from_raw_mode(held.st_mode).is_file()
    {
        return Err(refused(&current, "CURRENT changed while it was read"));
    }
    let mut text = Vec::new();
    std::fs::File::from(file)
        .take(64)
        .read_to_end(&mut text)
        .map_err(io_error)?;
    let manifest = std::str::from_utf8(&text)
        .ok()
        .and_then(|text| text.strip_suffix('\n'))
        .filter(|name| name.strip_prefix("MANIFEST-").is_some_and(number))
        .ok_or_else(|| refused(&current, "CURRENT does not name a manifest"))?;
    nonempty(manifest)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn refusals_name_entries_that_are_not_utf8_without_loss() {
        let name = |lead: u8| Path::new("/store").join(OsStr::from_bytes(&[lead, b'.', b'x']));
        let (first, second) = (refused(&name(0xff), "r"), refused(&name(0xfe), "r"));
        let (StorageError::Io(first), StorageError::Io(second)) = (first, second) else {
            panic!("refusals are I/O errors");
        };
        assert_ne!(first, second);
        assert!(first.contains("\\xFF.x"), "{first}");
        assert!(second.contains("\\xFE.x"), "{second}");
    }
}
