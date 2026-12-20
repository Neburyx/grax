//! Shared by the backup tests: a sandbox directory, a populated source store that has been
//! compacted into table files, and readers of the rows a store holds. Unix only.
// Each test crate that includes this module uses only some of what it offers.
#![allow(dead_code)]

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use grax_core::{PropKeyId, RelTypeId, Value};
use grax_storage::tables::M_UUID;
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
pub fn await_quiet(store: &Path) {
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
/// The rows of a store, owned.
pub type OwnedRows = Vec<(&'static str, Vec<(Vec<u8>, Vec<u8>)>)>;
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

/// One transaction of `rows` new nodes whose property text starts with `tag`; the commit's
/// sequence number.
pub fn commit_batch(database: &Database, tag: &str, rows: usize) -> u64 {
    let write = database.begin_write().unwrap();
    for row in 0..rows {
        let text = Value::Str(format!("{tag}-{row}"));
        write
            .create_node(vec![], BTreeMap::from([(PropKeyId(1), text)]))
            .unwrap();
    }
    write.commit().unwrap()
}

/// The rows a store holds without the row that names the store itself, so two stores built by
/// the same commits compare equal.
pub fn rows_without_identity(database: &Database) -> OwnedRows {
    let mut rows = database.store_rows_for_test().unwrap();
    for (name, family) in &mut rows {
        if *name == "meta" {
            family.retain(|(key, _)| key.as_slice() != M_UUID.as_bytes());
        }
    }
    rows
}

/// The oracle: a new quiet store at `path` given the same `commits` (a tag and a row count
/// each), and the rows it holds.
pub fn replay_rows(path: &Path, commits: &[(&str, usize)]) -> OwnedRows {
    let oracle = quiet_source(path);
    for (tag, rows) in commits {
        commit_batch(&oracle, tag, *rows);
    }
    rows_without_identity(&oracle)
}

/// The table files in `store`, by name.
pub fn table_files(store: &Path) -> std::collections::BTreeSet<String> {
    names(store)
        .into_iter()
        .filter(|name| name.ends_with(".sst"))
        .collect()
}

/// The device and inode of `path`, without following a link.
pub fn identity(path: &Path) -> (u64, u64) {
    use std::os::unix::fs::MetadataExt;
    let status = std::fs::symlink_metadata(path).unwrap();
    (status.dev(), status.ino())
}

/// What `directory` holds, from `stat` alone: how many regular files, their total size and how
/// many of them are linked (more than one link, or the same file under the same name in `other`).
pub fn walk(directory: &Path, other: &Path, skip_lock: bool) -> (u64, u64, u64) {
    use std::os::unix::fs::MetadataExt;
    let (mut files, mut bytes, mut linked) = (0, 0, 0);
    for name in names(directory) {
        if skip_lock && name == "LOCK" {
            continue;
        }
        let path = directory.join(&name);
        let status = std::fs::symlink_metadata(&path).unwrap();
        assert!(status.is_file(), "{name} is not a regular file");
        files += 1;
        bytes += status.len();
        let same = std::fs::symlink_metadata(other.join(&name))
            .is_ok_and(|twin| (twin.dev(), twin.ino()) == (status.dev(), status.ino()));
        linked += u64::from(status.nlink() > 1 || same);
    }
    (files, bytes, linked)
}

/// Reads the commit once, which the engine answers with background work on the tables, then
/// waits until the set of table files has not changed for half a second, so a set taken after
/// it is the set the engine holds when the next call begins.
pub fn settle_tables(database: &Database, store: &Path) {
    database.commit_seq().unwrap();
    let give_up = std::time::Instant::now() + std::time::Duration::from_secs(10);
    let (mut last, mut since) = (table_files(store), std::time::Instant::now());
    while since.elapsed() < std::time::Duration::from_millis(500) {
        assert!(
            std::time::Instant::now() < give_up,
            "the table files never settled"
        );
        std::thread::sleep(std::time::Duration::from_millis(25));
        let now = table_files(store);
        if now != last {
            (last, since) = (now, std::time::Instant::now());
        }
    }
}
