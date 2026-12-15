//! Private RocksDB column-family layout and the native create, open, list and destroy primitives.
//! Each family's name is sourced from the neutral [`CfId`] descriptor, so a persisted column
//! family's name and its `CfId` identity cannot drift apart.

use std::path::Path;

use rocksdb::{
    ColumnFamilyDescriptor, MultiThreaded, OptimisticTransactionDB, Options, Transaction,
    DEFAULT_COLUMN_FAMILY_NAME,
};

use crate::kv::family::CfId;
use crate::StorageError;

use super::{busy_or_io, target_exists};

pub(super) type NativeDb = OptimisticTransactionDB<MultiThreaded>;
pub(super) type NativeTxn<'a> = Transaction<'a, NativeDb>;

pub(super) const fn column_family_name(id: CfId) -> &'static str {
    id.descriptor().name
}

/// `default` first, then the 24 families in `CfId::ALL` order.
pub(super) fn family_names() -> impl Iterator<Item = &'static str> {
    std::iter::once(DEFAULT_COLUMN_FAMILY_NAME).chain(CfId::ALL.map(column_family_name))
}

/// The engine requires `default` to be opened on every open; Grax never writes it.
pub(super) fn column_family_descriptors() -> Vec<ColumnFamilyDescriptor> {
    family_names()
        .map(|name| ColumnFamilyDescriptor::new(name, Options::default()))
        .collect()
}

/// The first expected family absent from `listed`, in inventory order.
pub(super) fn first_missing_family(listed: &[String]) -> Option<&'static str> {
    family_names().find(|name| !listed.iter().any(|found| found == name))
}

/// Whether `listed` is exactly the expected set: nothing missing and nothing extra.
pub(super) fn is_complete_family_set(listed: &[String]) -> bool {
    first_missing_family(listed).is_none() && listed.len() == family_names().count()
}

/// The families recorded in the store's manifest. Reads metadata only and creates nothing.
pub(super) fn listed_families(path: &Path) -> Result<Vec<String>, rocksdb::Error> {
    NativeDb::list_cf(&Options::default(), path)
}

/// Creating open for a path that must not hold a store: the engine itself refuses an existing one.
pub(super) fn create_native(path: &Path) -> Result<NativeDb, rocksdb::Error> {
    let mut options = Options::default();
    options.create_if_missing(true);
    options.create_missing_column_families(true);
    options.set_error_if_exists(true);
    NativeDb::open_cf_descriptors(&options, path, column_family_descriptors())
}

/// Creates a store at a leaf that did not exist: the leaf directory is reserved first with a
/// create that fails if anything is there, so a directory that appeared after the caller's check
/// is refused rather than adopted. The parent must already exist. A failed create removes the
/// reservation, but only while the path still names the directory that was reserved (see
/// [`Reservation`]) and only while it is empty.
///
/// The native create acts on the path by name. Like [`open_native`] and the lifecycle's destroy,
/// this assumes the path keeps naming the same directory for the duration of the call; a process
/// that can swap the path in that window already controls its parent.
pub(super) fn create_reserved(path: &Path) -> Result<NativeDb, StorageError> {
    create_reserved_with(path, create_native)
}

fn create_reserved_with(
    path: &Path,
    native: impl FnOnce(&Path) -> Result<NativeDb, rocksdb::Error>,
) -> Result<NativeDb, StorageError> {
    match std::fs::create_dir(path) {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
            return Err(target_exists(path));
        }
        Err(error) => return Err(StorageError::Io(error.to_string())),
    }
    let reservation = Reservation::of(path);
    native(path).map_err(|error| {
        reservation.release(path);
        busy_or_io(path, &error)
    })
}

/// The identity of the directory a create reserved, so that cleanup removes only that directory.
/// On unix it is the device and inode read without following a link. Elsewhere no identity is
/// read and cleanup removes the path if it is empty, as it did before the identity existed.
struct Reservation(#[cfg(unix)] Option<(u64, u64)>);

impl Reservation {
    fn of(path: &Path) -> Self {
        #[cfg(unix)]
        {
            Self(directory_identity(path))
        }
        #[cfg(not(unix))]
        {
            let _ = path;
            Self()
        }
    }

    /// Removes the reserved directory if the path still names it and it is empty. A directory that
    /// replaced it is left alone, and `remove_dir` never removes a non-empty one. The identity is
    /// checked before the removal, not atomically with it: a replacement inside that window is the
    /// stable-path precondition of [`create_reserved`].
    fn release(&self, path: &Path) {
        #[cfg(unix)]
        if self.0.is_none() || directory_identity(path) != self.0 {
            return;
        }
        let _ = std::fs::remove_dir(path);
    }
}

#[cfg(unix)]
fn directory_identity(path: &Path) -> Option<(u64, u64)> {
    use std::os::unix::fs::MetadataExt;
    let metadata = std::fs::symlink_metadata(path).ok()?;
    metadata.is_dir().then(|| (metadata.dev(), metadata.ino()))
}

/// Strict open: neither the store nor a family may be created. The binding would create a missing
/// directory itself before the engine looks, so the directory is checked again here, immediately
/// before the native open. The remaining window between that check and the binding's own directory
/// creation is not closed: the path must keep naming the same directory for the duration of the
/// open, the same stable-path precondition as create and destroy.
pub(super) fn open_native(path: &Path) -> Result<NativeDb, StorageError> {
    if !std::fs::metadata(path).is_ok_and(|metadata| metadata.is_dir()) {
        return Err(StorageError::Io(format!(
            "database directory does not exist: {}",
            path.display()
        )));
    }
    let mut options = Options::default();
    options.create_if_missing(false);
    options.create_missing_column_families(false);
    NativeDb::open_cf_descriptors(&options, path, column_family_descriptors())
        .map_err(|error| busy_or_io(path, &error))
}

/// Removes the files the engine itself recognises as its own; refuses a store that is open
/// anywhere because it takes the engine's `LOCK`.
pub(super) fn destroy_native(path: &Path) -> Result<(), rocksdb::Error> {
    NativeDb::destroy(&Options::default(), path)
}

/// Creating open that also accepts an existing store. Fabricates stores in tests.
#[cfg(test)]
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

    use super::super::scratch::{tree_contents, ScratchDir};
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

    #[test]
    fn family_set_checks_report_missing_and_extra_families() {
        let mut listed: Vec<String> = family_names().map(str::to_owned).collect();
        assert_eq!(first_missing_family(&listed), None);
        assert!(is_complete_family_set(&listed));
        listed.push("extra".to_owned());
        assert_eq!(first_missing_family(&listed), None);
        assert!(!is_complete_family_set(&listed));
        listed.retain(|name| name != "extra" && name != "edges");
        assert_eq!(first_missing_family(&listed), Some("edges"));
        assert!(!is_complete_family_set(&listed));
        assert_eq!(first_missing_family(&[]), Some(DEFAULT_COLUMN_FAMILY_NAME));
    }

    fn text_of(error: StorageError) -> String {
        match error {
            StorageError::Io(text) => text,
            other => panic!("expected an I/O error, found {other:?}"),
        }
    }

    #[test]
    fn create_reserved_builds_a_complete_store_at_a_missing_leaf() {
        let dir = ScratchDir::new();
        drop(create_reserved(&dir.store()).unwrap());
        assert_eq!(
            listed(&dir.store()).into_iter().collect::<BTreeSet<_>>(),
            expected_with_default()
        );
    }

    #[test]
    fn create_reserved_refuses_an_empty_directory_that_is_already_there_and_leaves_it() {
        let dir = ScratchDir::new();
        std::fs::create_dir(dir.store()).unwrap();
        let before = tree_contents(dir.root());

        let text = text_of(create_reserved(&dir.store()).err().unwrap());
        assert!(
            text.starts_with("database target already exists: "),
            "{text}"
        );
        assert!(dir.store().is_dir());
        assert_eq!(tree_contents(dir.root()), before);
        assert!(std::fs::read_dir(dir.store()).unwrap().next().is_none());
    }

    #[test]
    fn create_reserved_refuses_a_foreign_directory_and_a_file_and_leaves_them() {
        let dir = ScratchDir::new();
        let foreign = dir.root().join("foreign");
        std::fs::create_dir(&foreign).unwrap();
        std::fs::write(foreign.join("keep"), b"foreign bytes").unwrap();
        let file = dir.root().join("file");
        std::fs::write(&file, b"not a store").unwrap();
        let before = tree_contents(dir.root());

        for path in [&foreign, &file] {
            let text = text_of(create_reserved(path).err().unwrap());
            assert!(
                text.starts_with("database target already exists: "),
                "{text}"
            );
        }
        assert_eq!(tree_contents(dir.root()), before);
    }

    #[test]
    fn a_failed_create_removes_its_own_empty_reservation_only() {
        let dir = ScratchDir::new();
        let blocker = dir.root().join("blocker");
        std::fs::write(&blocker, b"a file, not a directory").unwrap();

        let store = dir.root().join("empty-reservation");
        let failing = |_: &Path| create_native(&blocker.join("child"));
        assert!(create_reserved_with(&store, failing).is_err());
        assert!(!store.exists());

        let kept = dir.root().join("reservation-with-a-file");
        let failing = |path: &Path| {
            std::fs::write(path.join("foreign"), b"foreign bytes").unwrap();
            create_native(&blocker.join("child"))
        };
        assert!(create_reserved_with(&kept, failing).is_err());
        assert_eq!(
            std::fs::read(kept.join("foreign")).unwrap(),
            b"foreign bytes"
        );
        assert_eq!(std::fs::read_dir(&kept).unwrap().count(), 1);
        assert_eq!(std::fs::read(&blocker).unwrap(), b"a file, not a directory");
    }

    #[cfg(unix)]
    #[test]
    fn a_failed_create_leaves_a_directory_that_replaced_its_reservation() {
        let dir = ScratchDir::new();
        let blocker = dir.root().join("blocker");
        std::fs::write(&blocker, b"a file, not a directory").unwrap();

        let store = dir.root().join("store");
        let moved = dir.root().join("moved-reservation");
        let replace_then_fail = |path: &Path| {
            std::fs::rename(path, &moved).unwrap();
            std::fs::create_dir(path).unwrap();
            create_native(&blocker.join("child"))
        };
        assert!(create_reserved_with(&store, replace_then_fail).is_err());
        assert!(store.is_dir(), "the replacement was removed");
        assert!(std::fs::read_dir(&store).unwrap().next().is_none());
        assert!(moved.is_dir(), "the original reservation was touched");

        let linked = dir.root().join("linked");
        let target = dir.root().join("link-target");
        std::fs::create_dir(&target).unwrap();
        let link_then_fail = |path: &Path| {
            std::fs::remove_dir(path).unwrap();
            std::os::unix::fs::symlink(&target, path).unwrap();
            create_native(&blocker.join("child"))
        };
        assert!(create_reserved_with(&linked, link_then_fail).is_err());
        assert!(std::fs::symlink_metadata(&linked).unwrap().is_symlink());
        assert!(target.is_dir());
    }

    #[test]
    fn a_failed_create_in_a_missing_parent_creates_no_directory() {
        let dir = ScratchDir::new();
        let store = dir.root().join("missing-parent").join("store");
        assert!(create_reserved(&store).is_err());
        assert!(!dir.root().join("missing-parent").exists());
    }

    #[test]
    fn strict_open_of_a_directory_that_is_gone_creates_nothing() {
        let dir = ScratchDir::new();
        let text = text_of(open_native(&dir.store()).err().unwrap());
        assert!(
            text.starts_with("database directory does not exist: "),
            "{text}"
        );
        assert!(!dir.store().exists());

        let file = dir.root().join("file");
        std::fs::write(&file, b"not a directory").unwrap();
        assert!(open_native(&file).is_err());
        assert_eq!(std::fs::read(&file).unwrap(), b"not a directory");
    }
}
