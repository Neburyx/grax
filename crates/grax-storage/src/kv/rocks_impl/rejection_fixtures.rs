//! Fixtures for stores that an open refuses, for tests here and in other crates: fabricate one,
//! edit a closed one, and read what a refused open must leave as it was. No signature names the
//! engine.
//!
//! Each public entry holds path admission, so none touches a store this process has open. The
//! engine is opened, so the directory gains the engine's own housekeeping files.

use std::path::Path;

use rocksdb::ColumnFamilyDescriptor;

use super::{
    definitions::{
        column_family_name, create_reserved_around, default_resources, family_names,
        listed_families, open_native, recovery_options, NativeDb, StoreResources,
        DEFAULT_WAL_FLUSH_TRIGGER_BYTES,
    },
    lifecycle::RocksDatabaseLifecycle,
};
use crate::{
    kv::{family::CfId, lifecycle::DatabaseLifecycle},
    lock::DatabaseAdmission,
    tables, StorageError,
};

type Rows = Vec<(Vec<u8>, Vec<u8>)>;

/// A store that [`fabricate_refused_store`] can make. None of them holds a row.
#[doc(hidden)]
#[derive(Debug, Clone, Copy)]
pub enum RefusedStore<'a> {
    /// The expected families without the named one.
    MissingFamily(&'a str),
    /// The expected families and one more of this name.
    ExtraFamily(&'a str),
    /// Every expected family and nothing initialized, as an interrupted create leaves.
    Uninitialized,
}

/// One change [`mutate_closed_store`] can make to a store.
#[doc(hidden)]
#[derive(Debug, Clone, Copy)]
pub enum StoreEdit<'a> {
    /// Stores these bytes as the engine value, or removes the value.
    StoredEngine(Option<&'a [u8]>),
    RemoveSchemaVersion,
    /// Writes one row into the engine's reserved family, which holds none otherwise.
    ReservedRow(&'a [u8], &'a [u8]),
}

/// The identity-relevant state of a closed store: its listed families, every row of every family,
/// and the rows of the reserved family. Never the tree's bytes, since the engine writes
/// housekeeping files on every open.
#[doc(hidden)]
#[derive(Debug, PartialEq, Eq)]
pub struct StoreFingerprint {
    pub(super) families: Vec<String>,
    pub(super) rows: Vec<Vec<(Vec<u8>, Vec<u8>)>>,
    pub(super) default_rows: Vec<(Vec<u8>, Vec<u8>)>,
}

/// Creates a store of `shape` at `path`, which must not exist and whose parent must.
///
/// # Errors
/// `InvalidArgument` if the missing family is not an expected one or is the reserved one, or if the
/// extra family is one a store already has; nothing is created. `TargetExists` if anything is at
/// `path`, and the errors of path admission and of the create.
#[doc(hidden)]
pub fn fabricate_refused_store(
    path: impl AsRef<Path>,
    shape: RefusedStore<'_>,
) -> Result<(), StorageError> {
    let (skip, extra) = match shape {
        RefusedStore::MissingFamily(name) => (Some(name), None),
        RefusedStore::ExtraFamily(name) => (None, Some(name)),
        RefusedStore::Uninitialized => (None, None),
    };
    // The engine adds its reserved family by itself, so a store cannot be made without it.
    let expected = |name: &str| family_names().any(|family| family == name);
    let skips_nothing = skip.is_some_and(|name| {
        !expected(name)
            || family_names()
                .next()
                .is_some_and(|reserved| reserved == name)
    });
    if skips_nothing || extra.is_some_and(expected) {
        return Err(StorageError::InvalidArgument {
            reason: "the family name makes no refused store",
        });
    }
    let target = RocksDatabaseLifecycle::resolve_target(path.as_ref())?;
    let admission = DatabaseAdmission::acquire(target)?;
    let resources = default_resources();
    let store = create_reserved_around(
        admission.target().path(),
        || Ok(()),
        |path| open_family_set(path, skip, extra, &resources),
        || Ok(()),
    )?;
    // The engine closes before the path registration is released.
    drop(store);
    drop(admission);
    Ok(())
}

/// Applies `edit` to the existing, closed store at `path`. It never creates a store.
///
/// # Errors
/// If there is no store at `path`, if it cannot be opened with the expected families, or if the
/// write fails, and the errors of path admission.
#[doc(hidden)]
pub fn mutate_closed_store(
    path: impl AsRef<Path>,
    edit: StoreEdit<'_>,
) -> Result<(), StorageError> {
    with_closed_store(path.as_ref(), |path| {
        let resources = default_resources();
        let store = open_native(path, DEFAULT_WAL_FLUSH_TRIGGER_BYTES, &resources)?;
        apply_edit(&store, edit).map_err(|error| StorageError::Io(error.to_string()))
    })
}

/// The fingerprint of the existing, closed store at `path`. It never creates a store.
///
/// A store with a missing or an extra family cannot be opened, so it has no fingerprint. Reading
/// one writes into the directory, so it does not go between two comparisons of the tree's bytes.
///
/// # Errors
/// If there is no store at `path`, if it cannot be opened with the expected families or if a row
/// cannot be read, and the errors of path admission.
#[doc(hidden)]
pub fn closed_store_fingerprint(path: impl AsRef<Path>) -> Result<StoreFingerprint, StorageError> {
    with_closed_store(path.as_ref(), read_fingerprint)
}

/// Runs `run` on the directory of an existing store, under path admission.
fn with_closed_store<T>(
    path: &Path,
    run: impl FnOnce(&Path) -> Result<T, StorageError>,
) -> Result<T, StorageError> {
    let target = RocksDatabaseLifecycle::resolve_target(path)?;
    let admission = DatabaseAdmission::acquire(target)?;
    RocksDatabaseLifecycle::validate_open(admission.target())?;
    let path = admission.target().path();
    // Listing the families writes nothing, so a directory that is no store is refused before an
    // open could write into it.
    listed_families(path).map_err(|error| StorageError::Io(error.to_string()))?;
    run(path)
}

fn read_fingerprint(path: &Path) -> Result<StoreFingerprint, StorageError> {
    let mut families =
        listed_families(path).map_err(|error| StorageError::Io(error.to_string()))?;
    families.sort();
    let native = open_native(path, DEFAULT_WAL_FLUSH_TRIGGER_BYTES, &default_resources())?;
    let read = |error: rocksdb::Error| StorageError::Io(error.to_string());
    let rows = CfId::ALL
        .into_iter()
        .map(|family| family_rows(&native, family))
        .collect::<Result<_, _>>()
        .map_err(read)?;
    let default_rows = reserved_rows(&native).map_err(read)?;
    Ok(StoreFingerprint {
        families,
        rows,
        default_rows,
    })
}

/// Opens the engine at `path`, creating the expected families minus `skip` plus `extra`.
fn open_family_set(
    path: &Path,
    skip: Option<&str>,
    extra: Option<&str>,
    resources: &StoreResources,
) -> Result<NativeDb, rocksdb::Error> {
    let mut options = recovery_options(DEFAULT_WAL_FLUSH_TRIGGER_BYTES, resources)?;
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
    NativeDb::open_cf_descriptors(&options, path, descriptors)
}

/// The only writes of these fixtures.
fn apply_edit(db: &NativeDb, edit: StoreEdit<'_>) -> Result<(), rocksdb::Error> {
    let meta = db
        .cf_handle(column_family_name(CfId::Meta))
        .expect("a store opened with every family has `meta`");
    let engine = tables::M_STORAGE_ENGINE.as_bytes();
    match edit {
        StoreEdit::StoredEngine(Some(value)) => db.put_cf(&meta, engine, value),
        StoreEdit::StoredEngine(None) => db.delete_cf(&meta, engine),
        StoreEdit::RemoveSchemaVersion => db.delete_cf(&meta, tables::M_SCHEMA_VERSION.as_bytes()),
        StoreEdit::ReservedRow(key, value) => db.put(key, value),
    }
}

/// Every row of one family.
fn family_rows(db: &NativeDb, family: CfId) -> Result<Rows, rocksdb::Error> {
    let handle = db
        .cf_handle(column_family_name(family))
        .expect("a store opened with every family has this one");
    db.iterator_cf(&handle, rocksdb::IteratorMode::Start)
        .map(|row| row.map(|(key, value)| (key.to_vec(), value.to_vec())))
        .collect()
}

/// Every row of the `default` family.
fn reserved_rows(db: &NativeDb) -> Result<Rows, rocksdb::Error> {
    db.iterator(rocksdb::IteratorMode::Start)
        .map(|row| row.map(|(key, value)| (key.to_vec(), value.to_vec())))
        .collect()
}

/// [`family_rows`] for a test of a sound store.
#[cfg(test)]
pub(super) fn raw_rows(db: &NativeDb, family: CfId) -> Rows {
    family_rows(db, family).unwrap()
}

/// [`reserved_rows`] for a test of a sound store.
#[cfg(test)]
pub(super) fn raw_default_rows(db: &NativeDb) -> Rows {
    reserved_rows(db).unwrap()
}

/// Create a store at `path` holding the expected families minus `skip` plus `extra`, then close it.
#[cfg(test)]
pub(super) fn fabricate_store(path: &Path, skip: Option<&str>, extra: Option<&str>) {
    drop(open_family_set(path, skip, extra, &default_resources()).unwrap());
}

/// [`closed_store_fingerprint`] without admission, for a test that holds the path to itself.
#[cfg(test)]
pub(super) fn rocks_fingerprint(path: &Path) -> StoreFingerprint {
    read_fingerprint(path).unwrap()
}

#[cfg(test)]
mod tests {
    use super::super::{
        fixtures::damaged_nodes_store,
        scratch::{tree_contents, ScratchDir},
    };
    use super::*;
    use crate::Database;

    fn created(dir: &ScratchDir) {
        drop(Database::create(dir.store()).unwrap());
    }

    fn open_error(path: &Path) -> StorageError {
        Database::open(path)
            .map(drop)
            .expect_err("the store opened")
    }

    #[test]
    fn fabricate_refuses_an_existing_target_and_changes_nothing() {
        let dir = ScratchDir::new();
        let store = dir.root().join("store");
        drop(Database::create(&store).unwrap());
        let empty = dir.root().join("empty");
        std::fs::create_dir(&empty).unwrap();
        let file = dir.root().join("file");
        std::fs::write(&file, b"kept").unwrap();

        let before = tree_contents(dir.root());
        for path in [&store, &empty, &file] {
            let refused = fabricate_refused_store(path, RefusedStore::Uninitialized);
            assert!(
                matches!(refused, Err(StorageError::TargetExists { .. })),
                "{refused:?}"
            );
        }
        assert_eq!(tree_contents(dir.root()), before);
    }

    #[test]
    fn a_family_name_that_makes_no_refused_store_is_refused_and_creates_nothing() {
        let dir = ScratchDir::new();
        let reserved = family_names().next().unwrap();
        let shapes = [
            RefusedStore::MissingFamily("index_job"),
            RefusedStore::MissingFamily(reserved),
            RefusedStore::ExtraFamily(reserved),
            RefusedStore::ExtraFamily("index_jobs"),
        ];
        for shape in shapes {
            let refused = fabricate_refused_store(dir.store(), shape);
            assert!(
                matches!(refused, Err(StorageError::InvalidArgument { .. })),
                "{shape:?}: {refused:?}"
            );
        }
        assert!(!dir.store().exists());
    }

    #[test]
    fn a_row_that_cannot_be_read_is_an_error_of_the_fingerprint() {
        let dir = ScratchDir::new();
        drop(damaged_nodes_store(&dir));
        let read = closed_store_fingerprint(dir.store());
        assert!(matches!(read, Err(StorageError::Io(_))), "{read:?}");
    }

    #[test]
    fn a_closed_store_entry_refuses_what_is_no_store_and_creates_nothing() {
        let dir = ScratchDir::new();
        let absent = dir.root().join("absent");
        let empty = dir.root().join("empty");
        std::fs::create_dir(&empty).unwrap();

        let before = tree_contents(dir.root());
        for path in [&absent, &empty] {
            assert!(mutate_closed_store(path, StoreEdit::RemoveSchemaVersion).is_err());
            assert!(closed_store_fingerprint(path).is_err());
        }
        assert_eq!(tree_contents(dir.root()), before);
    }

    #[test]
    fn no_entry_touches_a_store_that_is_open() {
        let dir = ScratchDir::new();
        let database = Database::create(dir.store()).unwrap();
        // A refusal by the engine's own lock comes after it has written into the directory.
        let before = tree_contents(dir.root());
        let fabricated = fabricate_refused_store(dir.store(), RefusedStore::Uninitialized);
        let mutated = mutate_closed_store(dir.store(), StoreEdit::RemoveSchemaVersion);
        let read = closed_store_fingerprint(dir.store()).map(drop);
        for refused in [fabricated, mutated, read] {
            assert!(
                matches!(refused, Err(StorageError::DatabaseBusy { .. })),
                "{refused:?}"
            );
        }
        assert_eq!(tree_contents(dir.root()), before);
        drop(database);
        drop(Database::open(dir.store()).unwrap());
    }

    #[test]
    fn the_fingerprint_keeps_through_a_reopen_and_shows_a_changed_row() {
        let dir = ScratchDir::new();
        created(&dir);
        let before = closed_store_fingerprint(dir.store()).unwrap();
        drop(Database::open(dir.store()).unwrap());
        assert_eq!(closed_store_fingerprint(dir.store()).unwrap(), before);

        mutate_closed_store(dir.store(), StoreEdit::ReservedRow(b"key", b"value")).unwrap();
        let after = closed_store_fingerprint(dir.store()).unwrap();
        assert_eq!(after.default_rows, [(b"key".to_vec(), b"value".to_vec())]);
        assert_eq!(
            (&after.families, &after.rows),
            (&before.families, &before.rows)
        );
        assert_ne!(after, before);

        let before = after;
        mutate_closed_store(dir.store(), StoreEdit::StoredEngine(Some(b"redb"))).unwrap();
        let after = closed_store_fingerprint(dir.store()).unwrap();
        assert_eq!(
            (&after.families, &after.default_rows),
            (&before.families, &before.default_rows)
        );
        assert_ne!(after.rows, before.rows);
    }

    #[test]
    fn each_shape_and_edit_makes_a_store_that_open_refuses() {
        let shapes = [
            (RefusedStore::MissingFamily("index_jobs"), "layout: Missing"),
            (RefusedStore::ExtraFamily("foreign"), "layout: Extra"),
            (RefusedStore::Uninitialized, "engine: NotRecorded"),
        ];
        for (shape, finding) in shapes {
            let dir = ScratchDir::new();
            fabricate_refused_store(dir.store(), shape).unwrap();
            let error = format!("{:?}", open_error(&dir.store()));
            assert!(
                error.starts_with("MigrationRequired") && error.contains(finding),
                "{shape:?}: {error}"
            );
        }

        let current = format!("found: {},", tables::SCHEMA_VERSION);
        let edits: [(_, &[&str]); 4] = [
            (
                StoreEdit::StoredEngine(None),
                &[&current, "engine: NotRecorded"],
            ),
            (
                StoreEdit::StoredEngine(Some(b"redb")),
                &["engine: Recorded(Redb)"],
            ),
            (
                StoreEdit::RemoveSchemaVersion,
                &[
                    "found: 0,",
                    "engine: Recorded(RocksDb)",
                    "layout: NotInspected",
                ],
            ),
            (
                StoreEdit::ReservedRow(b"key", b"value"),
                &["layout: ReservedNotEmpty"],
            ),
        ];
        for (edit, findings) in edits {
            let dir = ScratchDir::new();
            created(&dir);
            mutate_closed_store(dir.store(), edit).unwrap();
            let error = format!("{:?}", open_error(&dir.store()));
            assert!(
                error.starts_with("MigrationRequired")
                    && findings.iter().all(|finding| error.contains(finding)),
                "{edit:?}: {error}"
            );
        }
    }
}
