//! Test support: private scratch directories, byte-exact tree contents, and stores fabricated
//! with a chosen family set.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use rocksdb::ColumnFamilyDescriptor;

use crate::kv::family::CfId;

use super::definitions::{
    column_family_name, default_resources, family_names, recovery_options, NativeDb,
    DEFAULT_WAL_FLUSH_TRIGGER_BYTES,
};

static NEXT_DIR: AtomicU64 = AtomicU64::new(0);

/// A unique, canonical directory removed on drop, so a failing test leaves nothing behind. The
/// path is canonical because destroy, copy and measurement refuse a path through a symlink, and
/// the system temporary directory is one on some platforms.
pub(super) struct ScratchDir(PathBuf);

impl ScratchDir {
    pub(super) fn new() -> Self {
        let path = std::env::temp_dir().canonicalize().unwrap().join(format!(
            "grax-rocks-{}-{}",
            std::process::id(),
            NEXT_DIR.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir(&path).unwrap();
        Self(path)
    }

    pub(super) fn root(&self) -> &Path {
        &self.0
    }

    /// An absent child path for a database.
    pub(super) fn store(&self) -> PathBuf {
        self.0.join("store")
    }
}

impl Drop for ScratchDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Every entry under `path`: `None` for a directory, the full contents for a file. Two equal
/// results mean the tree is byte-for-byte the same.
pub(super) fn tree_contents(path: &Path) -> BTreeMap<PathBuf, Option<Vec<u8>>> {
    fn walk(root: &Path, dir: &Path, out: &mut BTreeMap<PathBuf, Option<Vec<u8>>>) {
        for entry in std::fs::read_dir(dir).unwrap() {
            let entry = entry.unwrap();
            let relative = entry.path().strip_prefix(root).unwrap().to_path_buf();
            if entry.file_type().unwrap().is_dir() {
                out.insert(relative, None);
                walk(root, &entry.path(), out);
            } else {
                out.insert(relative, Some(std::fs::read(entry.path()).unwrap()));
            }
        }
    }
    let mut out = BTreeMap::new();
    walk(path, path, &mut out);
    out
}

/// Create a store at `path` holding the expected families minus `skip` plus `extra`, then close it.
pub(super) fn fabricate_store(path: &Path, skip: Option<&str>, extra: Option<&str>) {
    let resources = default_resources();
    let mut options = recovery_options(DEFAULT_WAL_FLUSH_TRIGGER_BYTES, &resources).unwrap();
    options.create_if_missing(true);
    options.create_missing_column_families(true);
    let descriptors: Vec<_> = family_names()
        .filter(|name| Some(*name) != skip)
        .map(str::to_owned)
        .chain(extra.map(str::to_owned))
        .map(|name| {
            // A name that is no Grax family, `default` included, takes the settings of `default`.
            let family = CfId::ALL
                .into_iter()
                .find(|id| column_family_name(*id) == name);
            ColumnFamilyDescriptor::new(name, resources.family_options(family))
        })
        .collect();
    drop(NativeDb::open_cf_descriptors(&options, path, descriptors).unwrap());
}
