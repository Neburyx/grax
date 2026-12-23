//! Destroy of a store the engine only partly owns, destroy under a parent that cannot be written
//! while another process holds the store, and a store whose table files are hard-linked into
//! another directory. Unix only.
#![cfg(unix)]
#![forbid(unsafe_code)]

mod holder;
mod tree_snapshot;

use std::collections::BTreeMap;
use std::io::{ErrorKind, Write};
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use grax_storage::{
    database_physical_bytes, destroy_database, Database, MaintenanceOutcome,
    MeasurementAvailability, StorageError,
};
use grax_testkit::{TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use holder::Holder;
use tree_snapshot::{assert_same, await_quiet, observe, snapshot, Sandbox};

const ENTRY: &str = "destroy_holder_child_entrypoint";
const READY: Duration = Duration::from_secs(10);
const RELEASE: Duration = Duration::from_secs(15);

/// The child entry point for the holder started by the permission test.
#[test]
fn destroy_holder_child_entrypoint() {
    holder::child_body();
}

/// A cleanup authority and its guard; the guard exists before anything is created under it.
fn reserve(tag: &str) -> (TemporaryCleanupAuthority, Sandbox) {
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
    let sandbox = Sandbox::new(authority.clone());
    (authority, sandbox)
}

fn assert_absent(path: &Path) {
    let error = std::fs::symlink_metadata(path).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::NotFound, "{}", path.display());
}

fn names_in(dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    names.sort();
    names
}

/// A store holding some rows and flushed to table files; returns the sorted names of its live tables.
fn store_with_tables(path: &Path) -> Vec<String> {
    let database = Database::create(path).unwrap();
    for _ in 0..200 {
        database.create_node(Vec::new(), BTreeMap::new()).unwrap();
    }
    let settled =
        (0..3).any(|_| database.maintain().unwrap() == MaintenanceOutcome::AlreadyAtFixedPoint);
    assert!(settled, "maintenance did not settle within three calls");
    drop(database);
    // A reopen purges the tables the maintenance left obsolete, so those that remain are live.
    // Each cycle's first maintenance waits out whatever background work the open scheduled, and
    // must find nothing to change; the store counts as settled once the table set also stays the
    // same across two consecutive cycles (the strongest check the public maintenance outcome gives).
    // These reopens write no open record, which would add a table at every cycle.
    let mut previous: Option<Vec<String>> = None;
    for _ in 0..5 {
        let reopened = Database::open_untracked_for_test(path).unwrap();
        let quiet = reopened.maintain().unwrap() == MaintenanceOutcome::AlreadyAtFixedPoint;
        drop(reopened);
        let tables: Vec<String> = names_in(path)
            .into_iter()
            .filter(|name| name.ends_with(".sst"))
            .collect();
        assert!(!tables.is_empty(), "the store has no table files");
        if quiet && previous.as_ref() == Some(&tables) {
            return tables_after_an_ordinary_open(path);
        }
        previous = Some(tables);
    }
    panic!("the store's table files did not settle within five reopen cycles");
}

/// An open writes a record, after which the engine rewrites a bottom-level table once, when a
/// snapshot is released. That happens here, so the tables returned are ones a later open keeps.
fn tables_after_an_ordinary_open(path: &Path) -> Vec<String> {
    let database = Database::open(path).unwrap();
    database.lifecycle_measurements().unwrap();
    database.settle_background_work_for_test().unwrap();
    drop(database);
    names_in(path)
        .into_iter()
        .filter(|name| name.ends_with(".sst"))
        .collect()
}

#[test]
fn destroy_removes_every_engine_file_and_leaves_an_unowned_file_and_its_directory_then_the_path_is_reusable(
) {
    let (authority, mut sandbox) = reserve("unowned");
    let path = authority.path().unwrap();
    drop(Database::create(&path).unwrap());
    drop(Database::open(&path).unwrap());
    let names = names_in(&path);
    assert!(names.iter().any(|name| name == "LOG"), "{names:?}");
    assert!(
        names.iter().any(|name| name.starts_with("LOG.old.")),
        "{names:?}"
    );

    let unowned = path.join("unowned.txt");
    sandbox.record(&unowned);
    std::fs::write(&unowned, b"not the engine's").unwrap();
    let before = snapshot(&path);

    let error = destroy_database(&path).unwrap_err();
    assert!(
        matches!(&error, StorageError::Io(text) if text.contains("does not own")),
        "{error:?}"
    );
    let after = snapshot(&path);
    let keys: Vec<_> = after.keys().map(|key| key.to_str().unwrap()).collect();
    assert_eq!(keys, [".", "unowned.txt"]);
    let (root_before, root_after) = (&before[Path::new(".")], &after[Path::new(".")]);
    assert_eq!(
        (root_before.device, root_before.inode),
        (root_after.device, root_after.inode),
        "the directory was replaced"
    );
    assert_eq!(
        after[Path::new("unowned.txt")],
        before[Path::new("unowned.txt")]
    );

    // The path is usable again once the residue is removed.
    std::fs::remove_file(&unowned).unwrap();
    std::fs::remove_dir(&path).unwrap();
    drop(Database::create(&path).unwrap());
    destroy_database(&path).unwrap();
    assert_absent(&path);
    sandbox.finish().unwrap();
}

/// Puts a directory's saved permissions back: checked on the normal path, and on a failure the
/// sandbox is kept, the child is still ended, and only then is the problem reported.
struct ParentLock {
    holder: Option<Holder>,
    parent: PathBuf,
    saved: Option<std::fs::Permissions>,
}

impl ParentLock {
    fn holder(&mut self) -> &mut Holder {
        self.holder.as_mut().unwrap()
    }

    fn lock(&mut self, mode: u32) {
        self.saved = Some(std::fs::metadata(&self.parent).unwrap().permissions());
        std::fs::set_permissions(&self.parent, std::fs::Permissions::from_mode(mode)).unwrap();
    }

    fn restore(&mut self) -> std::io::Result<()> {
        if let Some(saved) = &self.saved {
            std::fs::set_permissions(&self.parent, saved.clone())?;
            self.saved = None;
        }
        Ok(())
    }
}

impl Drop for ParentLock {
    fn drop(&mut self) {
        if let Err(error) = self.restore() {
            if let Some(holder) = self.holder.as_mut() {
                holder.preserve_sandbox();
            }
            drop(self.holder.take());
            let _ = writeln!(
                std::io::stderr(),
                "permissions not restored on {}: {error}",
                self.parent.display()
            );
        }
    }
}

#[test]
fn destroy_under_a_non_writable_parent_is_an_io_refusal_and_not_busy_while_another_process_holds_the_store(
) {
    let (authority, sandbox) = reserve("hold-parent");
    let path = authority.path().unwrap();
    drop(Database::create(&path).unwrap());
    let parent = path.parent().unwrap().to_path_buf();
    let holder = Holder::start(sandbox, authority, ENTRY, true);
    let mut lock = ParentLock {
        holder: Some(holder),
        parent: parent.clone(),
        saved: None,
    };
    lock.holder().await_ready(READY);
    await_quiet(&path);

    let probe = parent.join("probe");
    lock.holder().record(&probe);
    lock.lock(0o500);
    // Fails closed: a process that ignores file modes (root) cannot run this test.
    let denied = std::fs::File::create(&probe).unwrap_err();
    assert_eq!(denied.kind(), ErrorKind::PermissionDenied, "{denied:?}");

    let baseline = snapshot(&path);
    let error = destroy_database(&path).unwrap_err();
    let after = snapshot(&path);
    lock.holder().assert_alive();
    match &error {
        StorageError::Io(text) => assert!(text.contains("no write access"), "{text}"),
        other => panic!("expected an Io refusal, got {other:?}"),
    }
    println!(
        "destroy under a non-writable parent: {:?}",
        observe(&baseline, &after)
    );

    lock.restore().unwrap();
    lock.holder().release_and_reap(RELEASE);
    destroy_database(&path).unwrap();
    assert_absent(&path);
    lock.holder().finish().unwrap();
}

/// `(device, inode)` of each named file in `dir`.
fn identities(dir: &Path, names: &[String]) -> BTreeMap<String, (u64, u64)> {
    names
        .iter()
        .map(|name| {
            let metadata = std::fs::symlink_metadata(dir.join(name)).unwrap();
            (name.clone(), (metadata.dev(), metadata.ino()))
        })
        .collect()
}

/// Every linked name still names the same inode in both directories, and nothing else does.
fn assert_links(store: &Path, other: &Path, linked: &BTreeMap<String, (u64, u64)>) {
    for (name, identity) in linked {
        for dir in [store, other] {
            let metadata = std::fs::symlink_metadata(dir.join(name)).unwrap();
            assert_eq!(
                (metadata.dev(), metadata.ino()),
                *identity,
                "{name} in {}",
                dir.display()
            );
            assert_eq!(metadata.nlink(), 2, "{name} in {}", dir.display());
        }
    }
}

type Inventory = BTreeMap<String, (u64, u64, u64)>;
type Linked = BTreeMap<String, (u64, u64)>;

/// What one observation phase keeps checking: both directories, the linked tables, the other
/// directory as it was, and one absolute deadline shared by every retry loop of the phase.
struct Watch<'a> {
    store: &'a Path,
    other: &'a Path,
    linked: &'a Linked,
    other_before: &'a tree_snapshot::Snapshot,
    deadline: Instant,
}

impl Watch<'_> {
    fn within_deadline(&self, what: &str) {
        assert!(Instant::now() <= self.deadline, "{what}");
    }

    /// Waits out the rest of one retry interval; the deadline has to be ahead.
    fn pause(&self, what: &str) {
        let remaining = self.deadline.saturating_duration_since(Instant::now());
        assert!(!remaining.is_zero(), "{what}");
        std::thread::sleep(remaining.min(Duration::from_millis(20)));
    }

    /// The linked tables still name their inodes and the other directory is as it was.
    fn unaltered(&self, what: &str) {
        self.within_deadline("the check started after the deadline");
        assert_links(self.store, self.other, self.linked);
        assert_same(self.other_before, &snapshot(self.other), what);
        self.within_deadline("the check finished after the deadline");
    }

    /// `(device, inode, length)` of every entry of `dir`, each a regular file, with every linked
    /// table validated before the observation is accepted or retried. An ordinary entry of the open
    /// store that vanishes while it is read makes the observation unstable (`None`); in the other
    /// directory nothing may vanish, appear or be replaced, and every other error fails at once.
    fn inventory(&self, dir: &Path, open_store: bool) -> Option<Inventory> {
        let mut out = Inventory::new();
        let mut vanished = false;
        for entry in std::fs::read_dir(dir).unwrap() {
            let entry = entry.unwrap();
            let name = entry.file_name().into_string().unwrap();
            match std::fs::symlink_metadata(entry.path()) {
                Ok(metadata) => {
                    assert!(metadata.is_file(), "{name} is not a regular file");
                    let identity = (metadata.dev(), metadata.ino());
                    match self.linked.get(&name) {
                        Some(expected) => {
                            assert_eq!(identity, *expected, "{name} was replaced");
                            // Only ordinary entries of the open store may change; a linked table
                            // that grew or shrank was altered, and a retry must not hide that.
                            let original = &self.other_before[Path::new(&name)];
                            assert_eq!(metadata.len(), original.length, "{name} changed length");
                        }
                        None => assert!(open_store, "{name} appeared in {}", dir.display()),
                    }
                    out.insert(name, (identity.0, identity.1, metadata.len()));
                }
                Err(error)
                    if error.kind() == ErrorKind::NotFound
                        && open_store
                        && !self.linked.contains_key(&name) =>
                {
                    vanished = true;
                }
                Err(error) => panic!("{name}: {error}"),
            }
        }
        for name in self.linked.keys() {
            assert!(
                out.contains_key(name),
                "linked table {name} disappeared from {}",
                dir.display()
            );
        }
        (!vanished).then_some(out)
    }

    fn stable_inventory(&self, dir: &Path, open_store: bool) -> Inventory {
        loop {
            self.within_deadline("the inventory started after the deadline");
            let first = self.inventory(dir, open_store);
            let second = self.inventory(dir, open_store);
            self.within_deadline("the inventory was observed after the deadline");
            if let (Some(first), Some(second)) = (first, second) {
                if first == second {
                    return first;
                }
            }
            self.pause("the directory inventory never stabilised");
        }
    }

    /// Brackets each measurement attempt between two stable inventories, and checks the linked
    /// tables and the other directory right after every attempt, retries included. Once the
    /// inventories agree the measurement must equal their summed lengths, which is returned.
    fn assert_measured(&self, dir: &Path, open_store: bool, measure: impl Fn() -> u64) -> u64 {
        loop {
            let before = self.stable_inventory(dir, open_store);
            let measured = measure();
            self.unaltered("the other directory after a measurement");
            let after = self.stable_inventory(dir, open_store);
            self.within_deadline("the measurement finished after the deadline");
            if before == after {
                let sum: u64 = before.values().map(|(_, _, length)| length).sum();
                assert_eq!(measured, sum, "measurement of {}", dir.display());
                return sum;
            }
            self.pause("the measurement never stabilised");
        }
    }
}

#[test]
fn a_store_whose_table_files_are_hard_linked_elsewhere_opens_measures_and_destroys_without_altering_the_other_directory(
) {
    let (authority, mut sandbox) = reserve("hard-links");
    let store = authority.path().unwrap();
    let other = store.with_file_name("linked");
    sandbox.record(&other);
    std::fs::create_dir(&other).unwrap();
    let names = store_with_tables(&store);
    for name in &names {
        sandbox.record(&other.join(name));
        std::fs::hard_link(store.join(name), other.join(name)).unwrap();
    }
    let linked = identities(&other, &names);
    assert_links(&store, &other, &linked);
    let other_before = snapshot(&other);

    let watch = Watch {
        store: &store,
        other: &other,
        linked: &linked,
        other_before: &other_before,
        deadline: Instant::now() + Duration::from_secs(20),
    };
    let database = Database::open(&store).unwrap();
    watch.unaltered("the other directory after the open");

    watch.assert_measured(&store, true, || {
        let measurements = database.lifecycle_measurements().unwrap();
        assert!(
            matches!(
                measurements.wal_bytes,
                MeasurementAvailability::Available(_)
            ),
            "{measurements:?}"
        );
        measurements.physical_bytes
    });
    watch.assert_measured(&store, true, || database_physical_bytes(&store).unwrap());
    let other_total =
        watch.assert_measured(&other, false, || database_physical_bytes(&other).unwrap());
    // The shared tables are counted in each directory that names them.
    let in_store = watch.stable_inventory(&store, true);
    let shared: u64 = names.iter().map(|name| in_store[name].2).sum();
    assert!(other_total > 0);
    assert_eq!(other_total, shared);
    watch.unaltered("the other directory after the measurements");

    drop(database);
    assert_links(&store, &other, &linked);
    destroy_database(&store).unwrap();
    assert_absent(&store);
    assert_same(
        &other_before,
        &snapshot(&other),
        "the other directory after the destroy",
    );
    for name in &names {
        assert_eq!(
            std::fs::symlink_metadata(other.join(name)).unwrap().nlink(),
            1,
            "{name}"
        );
    }
    sandbox.finish().unwrap();
}
