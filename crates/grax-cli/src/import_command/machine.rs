//! What the import asks the machine: the free bytes of a volume, and the memory there is.

use std::io;
use std::path::Path;

/// The bytes this user may still write on the volume of `folder`.
pub(super) fn free_bytes(folder: &Path) -> io::Result<u64> {
    let volume = rustix::fs::statvfs(folder)?;
    Ok(volume.f_bavail.saturating_mul(volume.f_frsize))
}

/// Half of the memory of the machine, or of what its control group may have if that is less.
pub(super) fn default_memory() -> Option<usize> {
    usize::try_from(grax_storage::machine_memory()? / 2).ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn this_machine_says_how_much_memory_and_room_it_has() {
        assert!(default_memory().is_some_and(|memory| memory > 1 << 20));
        assert!(free_bytes(&std::env::temp_dir()).unwrap() > 0);
    }
}
