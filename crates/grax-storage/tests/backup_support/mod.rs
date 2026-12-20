//! Shared by the backup tests: a sandbox directory, a populated source store that has been
//! compacted into table files, and readers of the rows a store holds. Unix only.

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
    database
}

/// The rows of a store by family, as the store reports them.
pub type Rows = [(&'static str, Vec<(Vec<u8>, Vec<u8>)>)];

/// The value of one `meta` row.
pub fn meta(rows: &Rows, key: &str) -> Vec<u8> {
    let (_, meta) = rows.iter().find(|(name, _)| *name == "meta").unwrap();
    let (_, value) = meta.iter().find(|(k, _)| k == key.as_bytes()).unwrap();
    value.clone()
}
