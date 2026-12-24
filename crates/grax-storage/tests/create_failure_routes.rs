//! A create that fails at each point where Grax controls it leaves nothing the record does not
//! name, and releases the path registration and the engine's lock. Unix only.
#![cfg(unix)]
#![forbid(unsafe_code)]

mod tree_snapshot;

use std::io::{ErrorKind, Write};
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use grax_core::PropMap;
use grax_storage::{
    database_physical_bytes, destroy_database, CreateStep, Database, FaultPlan,
    MeasurementAvailability, StorageError,
};
use grax_testkit::{TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use tree_snapshot::{assert_same, await_quiet, observe, snapshot, Observation, Sandbox, Snapshot};

const COMMIT_FAILURE: &str = "create-route-commit-failure";

/// A cleanup authority and its guard; the guard exists before anything is created under it.
fn reserve(tag: &str) -> (TemporaryCleanupAuthority, Sandbox) {
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
    let sandbox = Sandbox::new(authority.clone());
    (authority, sandbox)
}

fn failure(result: Result<Database, StorageError>) -> StorageError {
    match result {
        Ok(_) => panic!("the create succeeded"),
        Err(error) => error,
    }
}

fn assert_absent(path: &Path) {
    let error = std::fs::symlink_metadata(path).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::NotFound, "{}", path.display());
}

/// A store that is usable: it takes a write and gives it back.
fn use_and_drop(database: Database) {
    let node = database.create_node(Vec::new(), PropMap::new()).unwrap();
    assert!(database.node(node).unwrap().is_some());
}

/// The create reached the engine and stopped before the store was initialised: the directory holds
/// only regular engine files, the open reaches the schema check (so the engine's lock was
/// released) and rejects the store for lacking one, every family is there with no row, and destroy
/// removes the whole leftover. `inventory` was taken right after the failure, before any reopen.
fn assert_destroyable_leftover(what: &str, store: &Path, inventory: &Snapshot) {
    let names: Vec<_> = inventory
        .keys()
        .map(|name| name.display().to_string())
        .collect();
    println!("{what}: leftover {names:?}");
    for (name, entry) in inventory
        .iter()
        .filter(|(name, _)| name.as_path() != Path::new("."))
    {
        assert_eq!(entry.kind, "file", "{}", name.display());
    }
    assert!(inventory.contains_key(Path::new("CURRENT")));
    let error = match Database::open(store) {
        Ok(_) => panic!("the leftover opened"),
        Err(error) => error,
    };
    assert!(
        matches!(error, StorageError::MigrationRequired { found: 0, .. }),
        "{error:?}"
    );
    let rows = Database::closed_store_rows_for_test(store).unwrap();
    assert_eq!(rows.len(), 25);
    assert!(rows.iter().all(|(_, family)| family.is_empty()));
    destroy_database(store).unwrap();
    assert_absent(store);
}

/// The store's parent holds nothing but the store.
fn assert_only_child(parent: &Path, store: &Path) {
    let names: Vec<_> = std::fs::read_dir(parent)
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .collect();
    assert_eq!(names, [store.file_name().unwrap()], "{names:?}");
}

#[test]
fn a_create_in_a_missing_parent_is_an_io_refusal_that_creates_nothing_and_leaves_the_path_free() {
    let (authority, mut sandbox) = reserve("missing-parent");
    let root = authority.path().unwrap().parent().unwrap().to_path_buf();
    let missing = root.join("missing");
    let path = missing.join("store");
    let before = snapshot(&root);
    sandbox.record(&missing);
    sandbox.record(&path);

    let error = failure(Database::create(&path));
    assert!(matches!(error, StorageError::Io(_)), "{error:?}");
    assert_absent(&missing);
    assert_same(&before, &snapshot(&root), "the enclosing directory");

    std::fs::create_dir(&missing).unwrap();
    use_and_drop(Database::create(&path).unwrap());
    destroy_database(&path).unwrap();
    assert_absent(&path);
    sandbox.finish().unwrap();
}

#[test]
fn a_failure_after_the_reservation_removes_the_reservation_and_releases_both_locks() {
    let (authority, mut sandbox) = reserve("after-reservation");
    let path = authority.path().unwrap();
    let parent = path.parent().unwrap().to_path_buf();
    let before = snapshot(&parent);
    let plan = FaultPlan::new();
    plan.arm_create_step_failure(CreateStep::AfterReservation);

    let error = failure(Database::create_with_fault_plan_for_test(
        &path,
        plan.clone(),
    ));
    let StorageError::Io(text) = &error else {
        panic!("not an I/O error: {error:?}");
    };
    assert!(text.contains("AfterReservation"), "{text}");
    assert_absent(&path);
    assert_same(
        &before,
        &snapshot(&parent),
        "the parent after the failed create",
    );

    // The same plan creates now: the step was consumed once, and nothing is left held.
    use_and_drop(Database::create_with_fault_plan_for_test(&path, plan).unwrap());
    destroy_database(&path).unwrap();
    assert_absent(&path);
    sandbox.finish().unwrap();
}

#[test]
fn a_failure_after_the_engine_create_leaves_a_destroyable_leftover_and_releases_both_locks() {
    let (authority, mut sandbox) = reserve("after-engine-create");
    let path = authority.path().unwrap();
    let plan = FaultPlan::new();
    plan.arm_create_step_failure(CreateStep::AfterEngineCreate);

    let error = failure(Database::create_with_fault_plan_for_test(
        &path,
        plan.clone(),
    ));
    let inventory = snapshot(&path);
    let StorageError::Io(text) = &error else {
        panic!("not an I/O error: {error:?}");
    };
    assert!(text.contains("AfterEngineCreate"), "{text}");
    assert_only_child(path.parent().unwrap(), &path);
    assert_destroyable_leftover("after the engine create", &path, &inventory);

    use_and_drop(Database::create_with_fault_plan_for_test(&path, plan).unwrap());
    destroy_database(&path).unwrap();
    assert_absent(&path);
    sandbox.finish().unwrap();
}

#[test]
fn a_failed_initialization_commit_leaves_a_destroyable_leftover_and_releases_both_locks() {
    let (authority, mut sandbox) = reserve("initialization-commit");
    let path = authority.path().unwrap();
    let plan = FaultPlan::new();
    plan.arm_next_commit_failure_with_payload(COMMIT_FAILURE);

    let error = failure(Database::create_with_fault_plan_for_test(&path, plan));
    let inventory = snapshot(&path);
    assert!(
        matches!(&error, StorageError::Io(text) if text == COMMIT_FAILURE),
        "{error:?}"
    );
    assert_only_child(path.parent().unwrap(), &path);
    assert_destroyable_leftover("after the initialization commit", &path, &inventory);

    use_and_drop(Database::create(&path).unwrap());
    destroy_database(&path).unwrap();
    assert_absent(&path);
    sandbox.finish().unwrap();
}

/// The sum of the top-level `<digits>.log` files of a quiet store, each classified without
/// following links; any I/O error fails.
fn wal_sum(store: &Path) -> u64 {
    let mut sum = 0u64;
    for entry in std::fs::read_dir(store).unwrap() {
        let entry = entry.unwrap();
        let name = entry.file_name().into_string().unwrap();
        let numbered = name.strip_suffix(".log").is_some_and(|stem| {
            !stem.is_empty()
                && stem.bytes().all(|byte| byte.is_ascii_digit())
                && stem.parse::<u64>().is_ok()
        });
        if numbered {
            let metadata = std::fs::symlink_metadata(entry.path()).unwrap();
            assert!(metadata.is_file(), "{name} is not a regular file");
            sum = sum.checked_add(metadata.len()).unwrap();
        }
    }
    sum
}

/// A live store created through an ancestor alias is measured against its canonical directory.
/// Every measurement and the independent log sum sit inside one bracket of fingerprints; a bracket
/// the incumbent's own log appended to is taken again, within one deadline.
fn assert_live_store_through_the_alias(database: &Database, canonical: &Path, alias: &Path) {
    await_quiet(canonical);
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        assert!(Instant::now() <= deadline, "no quiet observation");
        let before = snapshot(canonical);
        let measurements = database.lifecycle_measurements().unwrap();
        let physical = database_physical_bytes(canonical).unwrap();
        let refusal = database_physical_bytes(alias).unwrap_err();
        let logs = wal_sum(canonical);
        let after = snapshot(canonical);
        assert!(Instant::now() <= deadline, "the observation finished late");
        if observe(&before, &after) != Observation::Exact {
            continue;
        }
        assert!(Instant::now() <= deadline, "no exact observation in time");
        assert!(refusal.to_string().contains("through symlink"), "{refusal}");
        let files = before
            .values()
            .filter(|entry| entry.kind == "file")
            .try_fold(0u64, |sum, entry| sum.checked_add(entry.length))
            .unwrap();
        assert_eq!(measurements.physical_bytes, files);
        assert_eq!(physical, files);
        assert_eq!(
            measurements.wal_bytes,
            MeasurementAvailability::Available(logs)
        );
        break;
    }
    for spelling in [canonical, alias] {
        let error = failure(Database::create(spelling));
        assert!(
            matches!(&error, StorageError::DatabaseBusy { path } if path == canonical),
            "{}: {error:?}",
            spelling.display()
        );
    }
}

#[test]
fn the_fault_constructor_creates_behind_an_ancestor_alias_exactly_as_the_ordinary_constructor_does()
{
    let (authority, mut sandbox) = reserve("alias-parity");
    let store = authority.path().unwrap();
    let parent = std::fs::canonicalize(store.parent().unwrap()).unwrap();
    let alias_parent = parent.join("alias");
    sandbox.record(&alias_parent);
    std::os::unix::fs::symlink(&parent, &alias_parent).unwrap();

    let name = store.file_name().unwrap();
    let ordinary = parent.join(name);
    let ordinary_alias = alias_parent.join(name);
    let faulting = parent.join("fault-constructed");
    let faulting_alias = alias_parent.join("fault-constructed");
    sandbox.record(&faulting);
    sandbox.record(&faulting_alias);

    let database = Database::create(&ordinary_alias).unwrap();
    assert_live_store_through_the_alias(&database, &ordinary, &ordinary_alias);
    drop(database);
    destroy_database(&ordinary).unwrap();
    assert_absent(&ordinary);

    let database =
        Database::create_with_fault_plan_for_test(&faulting_alias, FaultPlan::new()).unwrap();
    assert_live_store_through_the_alias(&database, &faulting, &faulting_alias);
    drop(database);
    destroy_database(&faulting).unwrap();
    assert_absent(&faulting);
    sandbox.finish().unwrap();
}

/// A directory made read-only for a test. It owns the cleanup guard and the parent's original
/// permissions, saved before they are changed, and gives them back on every path out.
struct ReadOnlyParent {
    sandbox: Option<Sandbox>,
    parent: PathBuf,
    saved: Option<std::fs::Permissions>,
}

impl ReadOnlyParent {
    fn new(sandbox: Sandbox, parent: PathBuf) -> Self {
        Self {
            sandbox: Some(sandbox),
            parent,
            saved: None,
        }
    }

    fn record(&mut self, path: &Path) {
        self.sandbox.as_mut().unwrap().record(path);
    }

    fn lock(&mut self) {
        self.saved = Some(std::fs::metadata(&self.parent).unwrap().permissions());
        std::fs::set_permissions(&self.parent, std::fs::Permissions::from_mode(0o555)).unwrap();
    }

    fn restore(&mut self) -> std::io::Result<()> {
        if let Some(saved) = &self.saved {
            std::fs::set_permissions(&self.parent, saved.clone())?;
            self.saved = None;
        }
        Ok(())
    }

    fn finish(&mut self) -> Result<(), String> {
        self.restore().map_err(|error| error.to_string())?;
        self.sandbox.as_mut().map_or(Ok(()), Sandbox::finish)
    }
}

impl Drop for ReadOnlyParent {
    fn drop(&mut self) {
        if self.restore().or_else(|_| self.restore()).is_err() {
            // The sandbox itself is kept, not only its authority: a dropped sandbox would try to
            // clean up around a directory that cannot be written.
            std::mem::forget(self.sandbox.take());
            let _ = writeln!(
                std::io::stderr(),
                "could not restore the permissions of {}",
                self.parent.display()
            );
        }
    }
}

#[test]
fn a_reservation_that_the_filesystem_refuses_under_enforced_permissions_is_an_io_refusal_that_releases_the_path(
) {
    let (authority, sandbox) = reserve("read-only-parent");
    let store = authority.path().unwrap();
    let parent = store.parent().unwrap().to_path_buf();
    let mut guard = ReadOnlyParent::new(sandbox, parent.clone());
    let probe = parent.join("probe");
    guard.record(&probe);
    guard.lock();
    // Fails closed: a parent that can still be written (running as root) makes this panic.
    let denied = std::fs::File::create(&probe).unwrap_err();
    assert_eq!(denied.kind(), ErrorKind::PermissionDenied, "{denied}");

    let before = snapshot(&parent);
    let error = failure(Database::create(&store));
    assert!(matches!(error, StorageError::Io(_)), "{error:?}");
    assert_same(
        &before,
        &snapshot(&parent),
        "the parent after the refused create",
    );

    guard.restore().unwrap();
    use_and_drop(Database::create(&store).unwrap());
    destroy_database(&store).unwrap();
    assert_absent(&store);
    guard.finish().unwrap();
}
