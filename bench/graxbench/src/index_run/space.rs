//! The disk space a closed store holds, file by file.

use std::collections::BTreeMap;
use std::fs;
use std::io::{self, Write};
use std::os::unix::fs::MetadataExt;
use std::path::Path;

use serde_json::{json, Value};

use super::{write_line, RunError};

pub(super) fn record(
    out: &mut dyn Write,
    at: &str,
    store: &Path,
    fixed_point: Option<bool>,
) -> Result<(), RunError> {
    let mut line = json!({"event": "space", "at": at, "files": files(store)});
    if let Some(reached) = fixed_point {
        line["fixed_point"] = reached.into();
    }
    write_line(out, line)
}

/// Allocated bytes of every file of the store, by its path within it, or `unread` if any cannot be
/// read.
fn files(store: &Path) -> Value {
    let mut found = BTreeMap::new();
    match add(store, store, &mut found) {
        Ok(()) => json!(found),
        Err(_) => json!("unread"),
    }
}

fn add(store: &Path, at: &Path, found: &mut BTreeMap<String, u64>) -> io::Result<()> {
    let metadata = fs::symlink_metadata(at)?;
    if metadata.is_dir() {
        for entry in fs::read_dir(at)? {
            add(store, &entry?.path(), found)?;
        }
        return Ok(());
    }
    // A store that is one file is listed by that file's name.
    let name = match at.strip_prefix(store) {
        Ok(inner) if !inner.as_os_str().is_empty() => inner,
        _ => Path::new(at.file_name().unwrap_or_default()),
    };
    // `blocks` counts 512-byte units whatever the filesystem's block size.
    found.insert(name.to_string_lossy().into_owned(), metadata.blocks() * 512);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use grax_testkit::TemporaryDatabaseTarget;

    #[test]
    fn every_file_is_listed_with_its_allocated_bytes_and_a_missing_store_is_unread() {
        let mut reserved = TemporaryDatabaseTarget::reserve("index-run-space").unwrap();
        let store = reserved.path().to_owned();
        assert_eq!(files(&store), json!("unread"));
        fs::create_dir_all(store.join("inner")).unwrap();
        fs::write(store.join("empty"), []).unwrap();
        fs::write(store.join("inner/full"), [1; 9_000]).unwrap();
        let allocated = fs::metadata(store.join("inner/full")).unwrap().blocks() * 512;
        assert!(allocated >= 9_000);
        assert_eq!(files(&store), json!({"empty": 0, "inner/full": allocated}));
        assert_eq!(files(&store.join("inner/full")), json!({"full": allocated}));
        fs::remove_dir_all(store).unwrap();
        reserved.cleanup().unwrap();
    }
}
