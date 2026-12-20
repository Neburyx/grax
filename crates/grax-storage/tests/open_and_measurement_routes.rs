//! What an open that is refused after the engine started, a measurement that fails with a snapshot
//! held, and an open that loses to another owner leave behind. Unix only.
#![cfg(unix)]
#![forbid(unsafe_code)]

mod contender;
mod holder;
mod tree_snapshot;

use std::collections::BTreeMap;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::Duration;

use contender::{run_open_contender, Outcome};
use grax_core::{PropMap, Value};
use grax_storage::{
    database_physical_bytes, destroy_database, CompatibilityMismatch, Database,
    MeasurementAvailability, StorageError,
};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use holder::Holder;
use tree_snapshot::{
    assert_same, await_quiet, observe, snapshot, Entry, Observation, Sandbox, Snapshot,
};

const ENTRY: &str = "open_holder_child_entrypoint";
const READY: Duration = Duration::from_secs(10);
const RELEASE: Duration = Duration::from_secs(15);

const CONTENDER_ENTRY: &str = "open_contender_child_entrypoint";

type Rows = Vec<(&'static str, Vec<(Vec<u8>, Vec<u8>)>)>;

/// The child entry point for the holder started by the refused-open test.
#[test]
fn open_holder_child_entrypoint() {
    holder::child_body();
}

/// The child entry point for the contender started by the snapshot test.
#[test]
fn open_contender_child_entrypoint() {
    contender::child_body();
}

/// A cleanup authority and its guard; the guard exists before anything is created under it.
fn reserve(tag: &str) -> (TemporaryCleanupAuthority, Sandbox) {
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
    let sandbox = Sandbox::new(authority.clone());
    (authority, sandbox)
}

/// Writes that stay in the write-ahead log until the store is next opened.
fn populate(database: &Database) {
    let write = database.begin_write().unwrap();
    let label = write.intern_label("Person").unwrap();
    let key = write.intern_propkey("name").unwrap();
    let knows = write.intern_reltype("KNOWS").unwrap();
    let props = PropMap::from([(key, Value::Str("ada".to_owned()))]);
    let nodes: Vec<_> = (0..20)
        .map(|_| write.create_node(vec![label], props.clone()).unwrap())
        .collect();
    write.create_edge(nodes[0], nodes[1], knows, props).unwrap();
    write.commit().unwrap();
}

fn assert_absent(path: &Path) {
    let error = std::fs::symlink_metadata(path).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::NotFound, "{}", path.display());
}

fn open_error(path: &Path) -> StorageError {
    match Database::open(path) {
        Ok(_) => panic!("{} opened", path.display()),
        Err(error) => error,
    }
}

/// `(found, expected, the whole error)` of an open that must be rejected for its schema.
fn migration_required(path: &Path) -> (u64, u64, CompatibilityMismatch) {
    let error = open_error(path);
    match &error {
        StorageError::MigrationRequired {
            found,
            expected,
            compatibility,
        } => (*found, *expected, **compatibility),
        other => panic!("not a schema rejection: {other:?}"),
    }
}

fn meta<'a>(rows: &'a mut Rows, key: &str) -> &'a mut Vec<u8> {
    let (_, family) = rows.iter_mut().find(|(name, _)| *name == "meta").unwrap();
    &mut family
        .iter_mut()
        .find(|(k, _)| k == key.as_bytes())
        .unwrap_or_else(|| panic!("no meta row {key}"))
        .1
}

fn decode(bytes: &[u8]) -> u64 {
    u64::from_be_bytes(bytes.try_into().unwrap())
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Kind {
    Current,
    Lock,
    Identity,
    Manifest,
    Options,
    Wal,
    Table,
    Log,
    OldLog,
}

fn digits(text: &str) -> bool {
    text.bytes().all(|byte| byte.is_ascii_digit()) && text.parse::<u64>().is_ok()
}

/// Classifies an entry of a store directory by the names the engine gives its files; any other
/// name fails the test.
fn kind_of(name: &Path) -> Kind {
    let name = name.to_str().unwrap();
    match name {
        "CURRENT" => Kind::Current,
        "LOCK" => Kind::Lock,
        "IDENTITY" => Kind::Identity,
        "LOG" => Kind::Log,
        _ if name.strip_prefix("MANIFEST-").is_some_and(digits) => Kind::Manifest,
        _ if name.strip_prefix("OPTIONS-").is_some_and(digits) => Kind::Options,
        _ if name.strip_suffix(".log").is_some_and(digits) => Kind::Wal,
        _ if name.strip_suffix(".sst").is_some_and(digits) => Kind::Table,
        _ if name.strip_prefix("LOG.old.").is_some_and(digits) => Kind::OldLog,
        _ => panic!("not an engine file name: {name}"),
    }
}

#[derive(Debug)]
struct Effects {
    added: Vec<String>,
    removed: Vec<String>,
    changed: Vec<String>,
}

/// What opening a store natively may change in its directory: the directory itself keeps its
/// identity; every entry is a regular file with an engine name; `LOCK`, `IDENTITY` and every table
/// or log of the write-ahead kind that survives are untouched; `CURRENT` is replaced by renaming a
/// temporary over it; the manifest, options and information logs may change; recovery may add
/// tables, logs and manifests and remove obsolete ones.
fn assert_recovery_effects(before: &Snapshot, after: &Snapshot) -> Effects {
    let root = Path::new(".");
    let (old, new) = (&before[root], &after[root]);
    assert_eq!(
        (old.device, old.inode, old.mode),
        (new.device, new.inode, new.mode),
        "the store directory was replaced"
    );
    for snapshot in [before, after] {
        for (name, entry) in snapshot.iter().filter(|(name, _)| name.as_path() != root) {
            kind_of(name);
            assert_eq!(entry.kind, "file", "{}", name.display());
        }
    }
    assert_eq!(after[Path::new("CURRENT")].kind, "file");
    let mut effects = Effects {
        added: Vec::new(),
        removed: Vec::new(),
        changed: Vec::new(),
    };
    for (name, old) in before.iter().filter(|(name, _)| name.as_path() != root) {
        let text = name.display().to_string();
        match after.get(name) {
            None => {
                assert!(
                    matches!(
                        kind_of(name),
                        Kind::Table | Kind::Wal | Kind::Manifest | Kind::Options | Kind::OldLog
                    ),
                    "{text} was removed"
                );
                effects.removed.push(text);
            }
            Some(new) if new != old => {
                assert!(
                    matches!(
                        kind_of(name),
                        Kind::Current | Kind::Manifest | Kind::Options | Kind::Log | Kind::OldLog
                    ),
                    "{text} changed in place"
                );
                effects.changed.push(text);
            }
            Some(_) => {}
        }
    }
    for name in after
        .keys()
        .filter(|name| name.as_path() != root && !before.contains_key(*name))
    {
        assert!(
            !matches!(
                kind_of(name),
                Kind::Current | Kind::Lock | Kind::Identity | Kind::Log
            ),
            "{} appeared",
            name.display()
        );
        effects.added.push(name.display().to_string());
    }
    effects
}

fn identity(entry: &Entry) -> (u64, u64) {
    (entry.device, entry.inode)
}

/// A log that kept its identity and mode: the incumbent's own file may only have grown by appends,
/// every other one is equal in full.
fn preserved(old: &Entry, new: &Entry, incumbent: (u64, u64), what: &str) {
    assert_eq!(identity(old), identity(new), "{what}: replaced");
    assert_eq!(old.mode, new.mode, "{what}: mode");
    if identity(old) == incumbent {
        assert!(
            new.bytes
                .as_deref()
                .unwrap()
                .starts_with(old.bytes.as_deref().unwrap()),
            "{what}: the incumbent's log changed other than by an append"
        );
    } else {
        assert_eq!(old, new, "{what}: changed");
    }
}

fn is_log(name: &Path) -> bool {
    name.to_string_lossy().starts_with("LOG")
}

fn outside_logs(snapshot: &Snapshot) -> Snapshot {
    snapshot
        .iter()
        .filter(|(name, _)| name.as_path() != Path::new(".") && !is_log(name))
        .map(|(name, entry)| (name.clone(), entry.clone()))
        .collect()
}

/// What a contender that lost the engine's lock, or no contender at all, may have done to a store
/// held elsewhere: exactly `rotations` information logs were set aside, each one the file that was
/// the current `LOG` before and equal to it (the incumbent's own may also have grown by appends), a
/// new regular `LOG` with an identity of its own took its place, every earlier set-aside log is
/// preserved, and nothing outside the logs changed. The directory keeps its identity and mode; its
/// length may change.
fn assert_log_step(before: &Snapshot, after: &Snapshot, incumbent: (u64, u64), rotations: usize) {
    let root = Path::new(".");
    let (old, new) = (&before[root], &after[root]);
    assert_eq!(
        (old.device, old.inode, old.mode),
        (new.device, new.inode, new.mode),
        "the store directory was replaced"
    );
    let set_aside = |snapshot: &Snapshot| -> Vec<PathBuf> {
        snapshot
            .keys()
            .filter(|name| is_log(name) && kind_of(name) == Kind::OldLog)
            .cloned()
            .collect()
    };
    let (had, has) = (set_aside(before), set_aside(after));
    let added: Vec<_> = has.iter().filter(|name| !had.contains(name)).collect();
    assert_eq!(added.len(), rotations, "set-aside logs added: {added:?}");
    for name in &had {
        let kept = after
            .get(name)
            .unwrap_or_else(|| panic!("{} disappeared", name.display()));
        preserved(&before[name], kept, incumbent, &name.display().to_string());
    }
    for name in before
        .keys()
        .chain(after.keys())
        .filter(|name| is_log(name))
    {
        let entry = after.get(name).or_else(|| before.get(name)).unwrap();
        assert_eq!(entry.kind, "file", "{}", name.display());
    }
    let held = |snapshot: &Snapshot| {
        snapshot
            .iter()
            .filter(|(name, entry)| {
                is_log(name) && kind_of(name) == Kind::OldLog && identity(entry) == incumbent
            })
            .count()
    };
    let (current, now) = (&before[Path::new("LOG")], &after[Path::new("LOG")]);
    assert_eq!(
        held(after),
        1,
        "the incumbent's log must sit under exactly one set-aside name once it is rotated"
    );
    assert_eq!(now.kind, "file", "LOG");
    match added.first() {
        None => preserved(current, now, incumbent, "LOG"),
        Some(rotated) => {
            preserved(current, &after[*rotated], incumbent, "the rotated log");
            let known: Vec<_> = before
                .iter()
                .filter(|(name, _)| is_log(name))
                .map(|(_, entry)| identity(entry))
                .collect();
            assert!(!known.contains(&identity(now)), "the new LOG reuses a log");
        }
    }
    assert_same(
        &outside_logs(before),
        &outside_logs(after),
        "entries outside the logs",
    );
}

fn mkfifo(path: &Path) {
    assert!(Command::new("mkfifo").arg(path).status().unwrap().success());
}

#[test]
fn a_native_open_followed_by_a_schema_rejection_preserves_the_rows_and_the_family_set_and_is_repeatable(
) {
    let (authority, mut sandbox) = reserve("schema-rejection");
    let store = authority.path().unwrap();
    let database = Database::create(&store).unwrap();
    populate(&database);
    let rows0 = database.store_rows_for_test().unwrap();
    database.tamper_schema_version_for_test(1).unwrap();
    let rows1 = database.store_rows_for_test().unwrap();
    drop(database);

    // Built from the rows before the tamper and the value written, never from the rows after it.
    let mut expected1 = rows0.clone();
    let schema = decode(meta(&mut expected1, "schema_version"));
    let sequence = decode(meta(&mut expected1, "commit_seq"));
    *meta(&mut expected1, "schema_version") = 1u64.to_be_bytes().to_vec();
    *meta(&mut expected1, "commit_seq") = sequence.checked_add(1).unwrap().to_be_bytes().to_vec();
    assert_eq!(rows1, expected1);
    assert_eq!(rows0.len(), 24);

    let files0 = snapshot(&store);
    assert!(
        files0.iter().any(|(name, entry)| {
            name.as_path() != Path::new(".") && kind_of(name) == Kind::Wal && entry.length > 0
        }),
        "no write-ahead log holds the writes"
    );
    let first = migration_required(&store);
    assert_eq!((first.0, first.1), (1, schema));
    let files1 = snapshot(&store);
    let effects = assert_recovery_effects(&files0, &files1);
    println!("first rejection: {effects:?}");
    assert!(
        effects.added.iter().any(|name| name.ends_with(".sst")),
        "recovery wrote no table: {effects:?}"
    );

    assert_eq!(migration_required(&store), first);
    let files2 = snapshot(&store);
    println!(
        "second rejection: {:?}",
        assert_recovery_effects(&files1, &files2)
    );

    // The reader opens the engine itself, so it runs after every directory observation.
    let rows2 = Database::closed_store_rows_for_test(&store).unwrap();
    assert_eq!(rows2, rows1);

    destroy_database(&store).unwrap();
    assert_absent(&store);
    let recreated = Database::create(&store).unwrap();
    recreated.create_node(Vec::new(), PropMap::new()).unwrap();
    drop(recreated);
    destroy_database(&store).unwrap();
    assert_absent(&store);
    sandbox.finish().unwrap();
}

#[test]
fn a_failed_measurement_releases_its_snapshot_and_the_store_stays_usable() {
    let (authority, mut sandbox) = reserve("failed-measurement");
    let store = authority.path().unwrap();
    let database = Database::create(&store).unwrap();
    populate(&database);
    await_quiet(&store);
    let prior = database.open_read_txn_count();
    assert_eq!(prior, 0);

    let fifo = store.join("measure.fifo");
    sandbox.record(&fifo);
    mkfifo(&fifo);
    let canonical_fifo = std::fs::canonicalize(&store).unwrap().join("measure.fifo");
    let planted = snapshot(&store)[Path::new("measure.fifo")].clone();
    assert_eq!(planted.kind, "other");

    let failures: [&dyn Fn() -> Result<(), StorageError>; 2] =
        [&|| database.lifecycle_measurements().map(drop), &|| {
            database_physical_bytes(&store).map(drop)
        }];
    for measure in failures {
        let before = snapshot(&store);
        let error = measure().unwrap_err();
        let after = snapshot(&store);
        let StorageError::Io(text) = &error else {
            panic!("not an I/O error: {error:?}");
        };
        assert!(
            text.contains("unsupported database measurement entry")
                && text.contains(&canonical_fifo.display().to_string()),
            "{text}"
        );
        assert!(matches!(
            observe(&before, &after),
            Observation::Exact | Observation::LogAppended { .. }
        ));
        assert_eq!(after[Path::new("measure.fifo")], planted);
        assert_eq!(database.open_read_txn_count(), prior);
    }

    std::fs::remove_file(&fifo).unwrap();
    let measurements = database.lifecycle_measurements().unwrap();
    assert!(
        matches!(
            measurements.wal_bytes,
            MeasurementAvailability::Available(_)
        ),
        "{measurements:?}"
    );
    assert_eq!(database.open_read_txn_count(), prior);
    database.maintain().unwrap();

    // A snapshot that is kept makes the same probes move, so they can see a lease that was not
    // released.
    let held = database.snapshot_read().unwrap();
    assert_eq!(database.open_read_txn_count(), prior + 1);
    let no_wait = grax_storage::MaintenanceLimits {
        drain_timeout: Duration::ZERO,
        ..grax_storage::MaintenanceLimits::default()
    };
    assert!(matches!(
        database.maintain_with(no_wait),
        Err(grax_storage::MaintenanceError::Busy(_))
    ));
    drop(held);
    assert_eq!(database.open_read_txn_count(), prior);
    database.maintain().unwrap();

    drop(database);
    drop(Database::open(&store).unwrap());
    destroy_database(&store).unwrap();
    assert_absent(&store);
    sandbox.finish().unwrap();
}

#[test]
fn a_refused_open_by_another_process_renames_only_the_holders_log_and_ownership_is_free_after_the_holder_exits(
) {
    let (authority, sandbox) = reserve("refused-open");
    let store = authority.path().unwrap();
    let database = Database::create(&store).unwrap();
    populate(&database);
    let rows_before = database.store_rows_for_test().unwrap();
    drop(database);
    let canonical = std::fs::canonicalize(&store).unwrap();

    let mut holder = Holder::start(sandbox, authority, ENTRY, true);
    holder.await_ready(READY);
    await_quiet(&store);
    let incumbent = identity(&snapshot(&store)[Path::new("LOG")]);

    let alias = store.with_extension("alias");
    holder.record(&alias);
    std::os::unix::fs::symlink(&store, &alias).unwrap();

    let mut previous: Option<Snapshot> = None;
    for (round, path) in [(1, &store), (2, &alias)] {
        let before = snapshot(&store);
        if round == 1 {
            assert_eq!(identity(&before[Path::new("LOG")]), incumbent);
        }
        if let Some(earlier) = &previous {
            // Nothing is set aside between the refusals.
            assert_log_step(earlier, &before, incumbent, 0);
        }
        let error = open_error(path);
        let after = snapshot(&store);
        holder.assert_alive();
        let expected_path = if round == 1 {
            canonical.clone()
        } else {
            alias.clone()
        };
        assert!(
            matches!(&error, StorageError::DatabaseBusy { path } if *path == expected_path),
            "refusal {round}: {error:?}"
        );
        assert_log_step(&before, &after, incumbent, 1);
        previous = Some(after);
    }

    holder.release_and_reap(RELEASE);
    let database = Database::open(&store).unwrap();
    assert_eq!(database.store_rows_for_test().unwrap(), rows_before);
    drop(database);
    holder.finish().unwrap();
}

#[test]
fn a_same_process_contender_is_refused_before_the_engine_is_touched_and_the_incumbent_keeps_ownership(
) {
    let (authority, mut sandbox) = reserve("contender");
    let store = authority.path().unwrap();
    let database = Database::create(&store).unwrap();
    populate(&database);
    await_quiet(&store);
    let sequence = database.commit_seq().unwrap();

    let alias = store.with_extension("alias");
    sandbox.record(&alias);
    std::os::unix::fs::symlink(&store, &alias).unwrap();
    for path in [&store, &alias] {
        let before = snapshot(&store);
        let error = open_error(path);
        let after = snapshot(&store);
        assert!(
            matches!(error, StorageError::DatabaseBusy { .. }),
            "{}: {error:?}",
            path.display()
        );
        // A rotated log would mean the engine was reached; an append by the incumbent is fine.
        assert!(matches!(
            observe(&before, &after),
            Observation::Exact | Observation::LogAppended { .. }
        ));
    }

    let added = database.create_node(Vec::new(), PropMap::new()).unwrap();
    assert_eq!(database.commit_seq().unwrap(), sequence + 1);
    assert!(database.node(added).unwrap().is_some());
    let rows: BTreeMap<_, _> = database
        .store_rows_for_test()
        .unwrap()
        .into_iter()
        .collect();
    assert!(!rows["nodes"].is_empty());
    let before = snapshot(&store);
    let refused = destroy_database(&store);
    let after = snapshot(&store);
    assert!(matches!(refused, Err(StorageError::DatabaseBusy { .. })));
    assert!(matches!(
        observe(&before, &after),
        Observation::Exact | Observation::LogAppended { .. }
    ));
    drop(database);
    drop(Database::open(&store).unwrap());
    destroy_database(&store).unwrap();
    assert_absent(&store);
    sandbox.finish().unwrap();
}

#[test]
fn a_snapshot_of_a_live_store_keeps_its_engine_lock() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("snapshot-lock").unwrap());
    let store = authority.path().unwrap();
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();

    // The snapshot reads every regular file of the open store; the empty `LOCK` must be among them
    // and must not be opened.
    let tree = snapshot(&store);
    let lock = tree
        .get(Path::new("LOCK"))
        .expect("the snapshot lists LOCK");
    assert_eq!((lock.kind.as_str(), lock.length), ("file", 0));
    assert_eq!(lock.bytes.as_deref(), Some(&[][..]));
    assert_eq!(
        run_open_contender(&authority, CONTENDER_ENTRY),
        Outcome::Busy,
        "the snapshot released the store's lock"
    );

    drop(owned);
    assert_eq!(
        run_open_contender(&authority, CONTENDER_ENTRY),
        Outcome::Opened
    );
    authority.checked_cleanup().unwrap();
}
