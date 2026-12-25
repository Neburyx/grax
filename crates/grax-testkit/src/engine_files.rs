//! The names of the storage engine's files, for a test that puts something in the way of one.

use std::path::{Path, PathBuf};

/// Every table file number that the next flush of the store at `path` can use, as paths not yet
/// taken.
///
/// # Panics
///
/// If `path` cannot be read or holds none of the engine's numbered files.
pub fn next_table_files(path: &Path) -> Vec<PathBuf> {
    let newest = std::fs::read_dir(path)
        .unwrap()
        .filter_map(|entry| {
            let name = entry.unwrap().file_name().into_string().unwrap();
            // The engine's numbered files; its old information logs end in a time stamp.
            let number = name
                .strip_suffix(".sst")
                .or_else(|| name.strip_suffix(".log"))
                .or_else(|| name.strip_prefix("MANIFEST-"))
                .or_else(|| name.strip_prefix("OPTIONS-"))?;
            number.parse::<u64>().ok()
        })
        .max()
        .unwrap();
    (newest + 1..=newest + 40)
        .map(|number| path.join(format!("{number:06}.sst")))
        .collect()
}
