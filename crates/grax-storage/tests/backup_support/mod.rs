//! Shared by the backup tests: a sandbox directory, a populated source store that has been
//! compacted into table files, and readers of the rows a store holds. Unix only.
// Each test crate that includes this module uses only some of what it offers.
#![allow(dead_code)]

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use grax_core::{PropKeyId, RelTypeId, Value};
use grax_storage::Database;
use grax_testkit::{TemporaryCleanupAuthority, TemporaryDatabaseTarget};

/// A directory that holds one test's stores and is removed with it.
pub struct Workspace {
    authority: TemporaryCleanupAuthority,
    pub root: PathBuf,
}

impl Workspace {
    pub fn new(tag: &str) -> Self {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
        let root = authority.path().unwrap();
        std::fs::create_dir(&root).unwrap();
        Self { authority, root }
    }

    pub fn path(&self, name: &str) -> PathBuf {
        self.root.join(name)
    }

    /// The names directly under the sandbox, sorted.
    pub fn names(&self) -> Vec<String> {
        names(&self.root)
    }
}

impl Drop for Workspace {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
        let _ = self.authority.checked_cleanup();
    }
}

/// The names in `directory`, sorted.
pub fn names(directory: &Path) -> Vec<String> {
    let mut names: Vec<_> = std::fs::read_dir(directory)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    names.sort();
    names
}

/// A new store at `path` with a few committed rows, flushed and compacted so its data is in
/// table files and nothing waits in a memtable.
pub fn quiet_source(path: &Path) -> Database {
    let mut database = Database::create(path).unwrap();
    let props = |text: &str| BTreeMap::from([(PropKeyId(1), Value::Str(text.to_owned()))]);
    let first = database.create_node(vec![], props("first")).unwrap();
    let second = database.create_node(vec![], props("second")).unwrap();
    database
        .create_edge(first, second, RelTypeId(0), props("edge"))
        .unwrap();
    database.compact_for_test().unwrap();
    await_quiet(path);
    database
}

/// Waits until the files of the store, which the engine's background work still appends to after
/// a compaction, have kept one total size for a third of a second, so sizes read from the
/// directory stay put.
fn await_quiet(store: &Path) {
    // A file that compaction removes between the listing and the read counts as nothing.
    let total = || -> u64 {
        names(store)
            .iter()
            .map(|name| {
                std::fs::metadata(store.join(name)).map_or_else(
                    |error| match error.kind() {
                        std::io::ErrorKind::NotFound => 0,
                        _ => panic!("{name}: {error}"),
                    },
                    |status| status.len(),
                )
            })
            .sum()
    };
    let give_up = std::time::Instant::now() + std::time::Duration::from_secs(10);
    let (mut last, mut steady) = (total(), 0);
    while steady < 10 {
        assert!(
            std::time::Instant::now() < give_up,
            "the store never went quiet"
        );
        std::thread::sleep(std::time::Duration::from_millis(30));
        let now = total();
        steady = if now == last { steady + 1 } else { 0 };
        last = now;
    }
}

/// The rows of a store by family, as the store reports them.
pub type Rows = [(&'static str, Vec<(Vec<u8>, Vec<u8>)>)];

/// The value of one `meta` row.
pub fn meta(rows: &Rows, key: &str) -> Vec<u8> {
    let (_, meta) = rows.iter().find(|(name, _)| *name == "meta").unwrap();
    let (_, value) = meta.iter().find(|(k, _)| k == key.as_bytes()).unwrap();
    value.clone()
}

/// The bytes of the files a backup counts besides the memtables: write-ahead logs, manifests,
/// option files and `CURRENT`, summed independently of the library.
pub fn log_and_manifest_bytes(store: &Path) -> u64 {
    names(store)
        .iter()
        .filter(|name| {
            name.ends_with(".log")
                || name.starts_with("MANIFEST-")
                || name.starts_with("OPTIONS-")
                || *name == "CURRENT"
        })
        .map(|name| match std::fs::symlink_metadata(store.join(name)) {
            Ok(status) => status.len(),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => 0,
            Err(error) => panic!("{name}: {error}"),
        })
        .sum()
}

/// What a backup must find free beyond an estimate of `estimate` bytes.
pub fn margin(estimate: u64) -> u64 {
    (estimate / 32).max(1 << 20)
}
