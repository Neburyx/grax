//! Private RocksDB column-family layout. Each family's name is sourced from the neutral [`CfId`]
//! descriptor, so a persisted column family's name and its `CfId` identity cannot drift apart.

use std::path::Path;

use rocksdb::{
    ColumnFamilyDescriptor, MultiThreaded, OptimisticTransactionDB, Options,
    DEFAULT_COLUMN_FAMILY_NAME,
};

use crate::kv::family::CfId;

pub(super) type NativeDb = OptimisticTransactionDB<MultiThreaded>;

pub(super) const fn column_family_name(id: CfId) -> &'static str {
    id.descriptor().name
}

/// `default` first, then the 24 families in `CfId::ALL` order. The engine requires `default` to be
/// opened on every open; Grax never writes it.
pub(super) fn column_family_descriptors() -> Vec<ColumnFamilyDescriptor> {
    std::iter::once(DEFAULT_COLUMN_FAMILY_NAME)
        .chain(CfId::ALL.map(column_family_name))
        .map(|name| ColumnFamilyDescriptor::new(name, Options::default()))
        .collect()
}

/// Creating open: missing families are created. It must not become the production open, where a
/// missing family has to fail rather than be repaired.
pub(super) fn open_or_create_native(path: &Path) -> Result<NativeDb, rocksdb::Error> {
    let mut options = Options::default();
    options.create_if_missing(true);
    options.create_missing_column_families(true);
    NativeDb::open_cf_descriptors(&options, path, column_family_descriptors())
}

/// Whether the `default` family holds no row.
#[cfg(test)]
pub(super) fn default_family_is_empty(db: &NativeDb) -> Result<bool, rocksdb::Error> {
    match db.iterator(rocksdb::IteratorMode::Start).next() {
        None => Ok(true),
        Some(Ok(_)) => Ok(false),
        Some(Err(error)) => Err(error),
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeSet, HashMap};
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, Ordering};

    use super::*;

    const EXPECTED_NAMES: [&str; 24] = [
        "meta",
        "nodes",
        "edges",
        "label_fwd",
        "label_rev",
        "reltype_fwd",
        "reltype_rev",
        "propkey_fwd",
        "propkey_rev",
        "out_adj",
        "in_adj",
        "out_pair",
        "label_index",
        "degree",
        "stat_label_count",
        "stat_reltype_count",
        "self_loop_degree",
        "index_by_definition",
        "index_catalog",
        "prop_index",
        "index_next_generation",
        "stat_index_entry_count",
        "stat_index_distinct_count",
        "index_jobs",
    ];

    static NEXT_DIR: AtomicU64 = AtomicU64::new(0);

    /// A unique directory removed on drop, so a failing test leaves nothing behind.
    struct ScratchDir(PathBuf);

    impl ScratchDir {
        fn new() -> Self {
            let path = std::env::temp_dir().join(format!(
                "grax-rocks-layout-{}-{}",
                std::process::id(),
                NEXT_DIR.fetch_add(1, Ordering::Relaxed)
            ));
            std::fs::create_dir(&path).unwrap();
            Self(path)
        }

        fn store(&self) -> PathBuf {
            self.0.join("store")
        }
    }

    impl Drop for ScratchDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn expected_with_default() -> BTreeSet<String> {
        EXPECTED_NAMES
            .iter()
            .chain(&[DEFAULT_COLUMN_FAMILY_NAME])
            .map(|name| (*name).to_owned())
            .collect()
    }

    fn listed(path: &Path) -> Vec<String> {
        NativeDb::list_cf(&Options::default(), path).unwrap()
    }

    #[test]
    fn cf_names_are_the_24_descriptor_names_in_inventory_order() {
        assert_eq!(CfId::ALL.map(column_family_name), EXPECTED_NAMES);
        for id in CfId::ALL {
            assert_eq!(column_family_name(id), id.descriptor().name);
        }
    }

    #[test]
    fn cf_mapping_is_one_to_one_over_the_inventory() {
        let inverse: HashMap<&str, CfId> = CfId::ALL
            .into_iter()
            .map(|id| (column_family_name(id), id))
            .collect();
        assert_eq!(inverse.len(), 24);
        assert!(!inverse.contains_key(DEFAULT_COLUMN_FAMILY_NAME));
        assert_eq!(EXPECTED_NAMES.map(|name| inverse[name]), CfId::ALL);
    }

    #[test]
    fn descriptor_list_is_default_plus_the_24_families() {
        let descriptors = column_family_descriptors();
        let names: Vec<&str> = descriptors
            .iter()
            .map(ColumnFamilyDescriptor::name)
            .collect();
        assert_eq!(names.len(), 25);
        assert_eq!(names[0], DEFAULT_COLUMN_FAMILY_NAME);
        assert_eq!(names[1..], EXPECTED_NAMES);
    }

    #[test]
    fn created_store_lists_exactly_the_24_families_and_default() {
        let dir = ScratchDir::new();
        drop(open_or_create_native(&dir.store()).unwrap());
        let names = listed(&dir.store());
        assert_eq!(names.len(), 25);
        assert_eq!(
            names.into_iter().collect::<BTreeSet<_>>(),
            expected_with_default()
        );
    }

    #[test]
    fn default_family_is_empty_after_create() {
        let dir = ScratchDir::new();
        let db = open_or_create_native(&dir.store()).unwrap();
        assert!(default_family_is_empty(&db).unwrap());
    }

    #[test]
    fn default_family_is_empty_after_native_writes_to_every_family() {
        let dir = ScratchDir::new();
        let db = open_or_create_native(&dir.store()).unwrap();
        for id in CfId::ALL {
            let name = column_family_name(id);
            let cf = db.cf_handle(name).unwrap();
            db.put_cf(&cf, name.as_bytes(), b"native").unwrap();
        }
        for id in CfId::ALL {
            let name = column_family_name(id);
            let cf = db.cf_handle(name).unwrap();
            assert_eq!(
                db.get_cf(&cf, name.as_bytes()).unwrap().as_deref(),
                Some(&b"native"[..])
            );
            for other in CfId::ALL.into_iter().filter(|other| *other != id) {
                assert_eq!(
                    db.get_cf(&cf, column_family_name(other).as_bytes())
                        .unwrap(),
                    None
                );
            }
        }
        assert!(default_family_is_empty(&db).unwrap());
        drop(db);
        let db = open_or_create_native(&dir.store()).unwrap();
        assert!(default_family_is_empty(&db).unwrap());
    }

    #[test]
    fn the_default_probe_detects_a_row_in_default() {
        let dir = ScratchDir::new();
        let db = open_or_create_native(&dir.store()).unwrap();
        db.put(b"key", b"value").unwrap();
        assert!(!default_family_is_empty(&db).unwrap());
    }

    #[test]
    fn reopening_a_created_store_keeps_the_same_families() {
        let dir = ScratchDir::new();
        drop(open_or_create_native(&dir.store()).unwrap());
        let db = open_or_create_native(&dir.store()).unwrap();
        assert!(default_family_is_empty(&db).unwrap());
        drop(db);
        assert_eq!(
            listed(&dir.store()).into_iter().collect::<BTreeSet<_>>(),
            expected_with_default()
        );
    }
}
