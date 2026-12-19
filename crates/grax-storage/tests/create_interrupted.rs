//! A create that is ended in a child process at each point Grax controls leaves one of three
//! things: no target, an unfinished target that open rejects and create will not adopt, or a
//! complete store. The leftovers are cleared by destroy, or by hand where destroy refuses them.
//! Directories fabricated by the test to stand for what the engine's own create could leave are
//! classification evidence only: no crash produced them. Unix only.
#![cfg(unix)]
#![forbid(unsafe_code)]

mod commit_matrix;

use std::collections::BTreeMap;
use std::ffi::OsString;
use std::io::{ErrorKind, Read, Write};
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::process::ExitStatus;
use std::time::{Duration, Instant};

use commit_matrix::process::{assert_aborted, assert_killed, spawn_child, BOUND};
use commit_matrix::{assert_inventory, be8, diff, Rows};
use grax_core::{LabelId, PropKeyId, PropMap, Value};
use grax_storage::tables::{
    M_COMMIT_SEQ, M_EDGE_COUNT, M_MAX_DEGREE_UPPER_BOUND, M_NEXT_EDGE, M_NEXT_INDEX,
    M_NEXT_INDEX_JOB, M_NEXT_LABEL, M_NEXT_NODE, M_NEXT_PROPKEY, M_NEXT_RELTYPE, M_NODE_COUNT,
    M_SCHEMA_VERSION, M_STORAGE_ENGINE, M_UUID, SCHEMA_VERSION,
};
use grax_storage::{
    destroy_database, CompatibilityMismatch, CreateStep, Database, DatabaseTargetKind,
    DetectedIdentity, EngineIdentity, FaultPlan, IntendedIdentity, LayoutFinding, RecordedEngine,
    StorageError,
};
use grax_testkit::{
    RunningTemporaryProcess, TemporaryCleanupAuthority, TemporaryDatabaseTarget,
    TemporaryProcessWaitTimeoutError, TerminatedTemporaryProcess,
};

const ENTRY: &str = "create_interrupted_child_entrypoint";
const STEP_MARKER: &str = "create-step";
const HELD: &str = "held";
const REFERENCE: &str = "reference-store";
const EXIT_NOT_ABORTED: i32 = 3;
const EXIT_UNKNOWN_SCENARIO: i32 = 4;
const EXIT_NO_ARRIVAL: i32 = 5;
const EXIT_WORKER_ENDED: i32 = 6;
const EXIT_NOT_KILLED: i32 = 7;
const EXIT_MARKER_FAILED: i32 = 8;
/// The held child's own limits, so a barrier that never fills or a kill that never comes ends it
/// with a code of its own and never with a signal.
const ARRIVAL_BOUND: Duration = Duration::from_secs(30);
const KILL_BOUND: Duration = Duration::from_secs(120);

/// The child: arms its scenario and creates. Run without the scenario variable it does nothing,
/// so the parent never trusts an exit status alone; a create that comes back instead of ending
/// the process exits with a code of its own.
#[test]
fn create_interrupted_child_entrypoint() {
    let Ok(scenario) = std::env::var("GRAX_CRASH_SCENARIO") else {
        return;
    };
    let store = PathBuf::from(std::env::var("GRAX_CRASH_DB").expect("GRAX_CRASH_DB"));
    match scenario.as_str() {
        "before-reservation" => abort_at(&store, CreateStep::BeforeReservation),
        "after-reservation" => abort_at(&store, CreateStep::AfterReservation),
        "after-engine-create" => abort_at(&store, CreateStep::AfterEngineCreate),
        "after-init-commit" => abort_at(&store, CreateStep::AfterInitCommit),
        "held-initialization-commit" => hold_initialization_commit(&store),
        _ => std::process::exit(EXIT_UNKNOWN_SCENARIO),
    }
}

fn abort_at(store: &Path, step: CreateStep) -> ! {
    let plan = FaultPlan::new();
    plan.arm_create_step_abort(step, store.with_file_name(STEP_MARKER));
    let _ = Database::create_with_fault_plan_for_test(store, plan);
    std::process::exit(EXIT_NOT_ABORTED)
}

/// Publishes the held marker. It ends with the rename, so nothing that can fail runs after the
/// parent is able to see the marker.
fn publish_held(store: &Path) -> std::io::Result<()> {
    let temporary = store.with_file_name(format!("{HELD}.tmp"));
    std::fs::File::create(&temporary)?.sync_all()?;
    std::fs::rename(&temporary, store.with_file_name(HELD))
}

/// Holds the initialization commit at the barrier and waits to be killed. Nothing here panics
/// while the worker is held: a panic would wait in the scope for a worker that never returns, so
/// every failure leaves through an exit code, which ends every thread.
fn hold_initialization_commit(store: &Path) -> ! {
    let plan = FaultPlan::new();
    plan.arm_blocked_commit();
    std::thread::scope(|scope| {
        let worker = scope.spawn(|| Database::create_with_fault_plan_for_test(store, plan.clone()));
        let arrival_deadline = Instant::now() + ARRIVAL_BOUND;
        while plan.blocked_commit_arrivals() == 0 {
            let remaining = arrival_deadline.saturating_duration_since(Instant::now());
            if worker.is_finished() {
                std::process::exit(EXIT_WORKER_ENDED);
            }
            if remaining.is_zero() {
                std::process::exit(EXIT_NO_ARRIVAL);
            }
            std::thread::sleep(remaining.min(Duration::from_millis(1)));
        }
        // An arrival seen only after the bound is no evidence of a prompt hold.
        if worker.is_finished() {
            std::process::exit(EXIT_WORKER_ENDED);
        }
        if Instant::now() > arrival_deadline {
            std::process::exit(EXIT_NO_ARRIVAL);
        }
        if publish_held(store).is_err() {
            std::process::exit(EXIT_MARKER_FAILED);
        }
        let kill_deadline = Instant::now() + KILL_BOUND;
        loop {
            let remaining = kill_deadline.saturating_duration_since(Instant::now());
            if worker.is_finished() {
                std::process::exit(EXIT_WORKER_ENDED);
            }
            if remaining.is_zero() {
                std::process::exit(EXIT_NOT_KILLED);
            }
            std::thread::sleep(remaining.min(Duration::from_millis(10)));
        }
    });
    std::process::exit(EXIT_NOT_KILLED)
}

/// Removes a path without following a link; only a path that is already gone is tolerated.
fn remove_without_following(path: &Path) -> std::io::Result<()> {
    match std::fs::symlink_metadata(path) {
        Ok(metadata) if metadata.is_dir() => std::fs::remove_dir_all(path),
        Ok(_) => std::fs::remove_file(path),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error),
    }
}

fn assert_absent(path: &Path) {
    let error = std::fs::symlink_metadata(path).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::NotFound, "{}", path.display());
}

/// Reads a regular file without following a link. The metadata and the bytes come from the one
/// opened handle, which must be the file the path named just before.
fn read_nofollow(path: &Path) -> std::io::Result<(std::fs::Metadata, Vec<u8>)> {
    let listed = std::fs::symlink_metadata(path)?;
    assert!(listed.is_file(), "{} is not a regular file", path.display());
    let mut file = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(rustix::fs::OFlags::NOFOLLOW.bits() as i32)
        .open(path)?;
    let opened = file.metadata()?;
    assert_eq!((opened.dev(), opened.ino()), (listed.dev(), listed.ino()));
    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes)?;
    Ok((opened, bytes))
}

/// Whether the marker `name` beside `store` exists. Absence is recognised only as `NotFound`;
/// a present marker must be a regular file with exactly the expected bytes.
fn marker_present(store: &Path, name: &str, expected: &[u8]) -> bool {
    let path = store.with_file_name(name);
    match read_nofollow(&path) {
        Err(error) if error.kind() == ErrorKind::NotFound => false,
        Err(error) => panic!("{}: {error}", path.display()),
        Ok((_, bytes)) => {
            assert_eq!(bytes, expected, "{}", path.display());
            true
        }
    }
}

/// Owns the child and everything it leaves, from before the child is spawned. Teardown is
/// retryable: each piece of state is consumed only once its step has succeeded.
struct CrashFixture {
    authority: TemporaryCleanupAuthority,
    store: PathBuf,
    running: Option<RunningTemporaryProcess>,
    terminated: Option<TerminatedTemporaryProcess>,
    released: Option<TemporaryCleanupAuthority>,
    deadline: Option<Instant>,
    records: Vec<PathBuf>,
    target_removed: bool,
    cleaned: bool,
}

impl CrashFixture {
    fn new() -> Self {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("create-interrupted").unwrap(),
        );
        let store = authority.path().unwrap();
        let records = [STEP_MARKER, HELD]
            .into_iter()
            .flat_map(|name| [name.to_owned(), format!("{name}.tmp")])
            .map(|name| store.with_file_name(name))
            .collect();
        Self {
            authority,
            store,
            running: None,
            terminated: None,
            released: None,
            deadline: None,
            records,
            target_removed: false,
            cleaned: false,
        }
    }

    /// A path beside the target, recorded for removal before anything is created at it.
    fn sibling(&mut self, name: &str) -> PathBuf {
        let path = self.store.with_file_name(name);
        self.records.push(path.clone());
        path
    }

    /// Starts the child and fixes the one deadline every later wait and the kill share.
    fn spawn(&mut self, scenario: &str) {
        self.deadline = Some(Instant::now() + BOUND);
        self.running = Some(spawn_child(&self.authority, ENTRY, scenario));
    }

    fn deadline(&self) -> Instant {
        self.deadline.expect("no child was spawned")
    }

    /// One wait of at most 20 ms, capped to what remains of the deadline. The handle stays in
    /// `running` after a timed-out slice and after a wait error; a child that ended is returned.
    fn wait_slice(&mut self) -> Option<TerminatedTemporaryProcess> {
        let remaining = self.deadline().saturating_duration_since(Instant::now());
        let child = self.running.take().expect("no live child");
        if remaining.is_zero() {
            self.running = Some(child);
            panic!("the child did not finish within {BOUND:?}");
        }
        match child.wait_timeout(remaining.min(Duration::from_millis(20))) {
            Ok(ended) => Some(ended),
            Err(TemporaryProcessWaitTimeoutError::TimedOut(still)) => {
                self.running = Some(still);
                None
            }
            Err(TemporaryProcessWaitTimeoutError::Wait(error)) => {
                let message = error.source().to_string();
                self.running = Some(error.into_running());
                panic!("waiting for the child failed: {message}");
            }
        }
    }

    /// Reads the exit status of the stored terminal and releases its lease at once, so nothing
    /// later runs with it held.
    fn release_terminal(&mut self) -> ExitStatus {
        let ended = self.terminated.take().expect("no ended child");
        let status = ended.status();
        self.released = Some(ended.into_authority());
        status
    }

    /// Waits for the child to end by itself. The terminal is stored before the deadline is
    /// checked, so a late end fails with it retained.
    fn end_child(&mut self) -> ExitStatus {
        let ended = loop {
            if let Some(ended) = self.wait_slice() {
                break ended;
            }
        };
        self.terminated = Some(ended);
        assert!(
            Instant::now() <= self.deadline(),
            "the child ended too late"
        );
        self.release_terminal()
    }

    /// Waits until the child has published its held marker and is still running.
    fn await_held(&mut self) {
        while !marker_present(&self.store, HELD, b"") {
            assert!(Instant::now() <= self.deadline(), "no held marker in time");
            if let Some(ended) = self.wait_slice() {
                self.terminated = Some(ended);
                let status = self.release_terminal();
                panic!("the child ended before its held marker: {status:?}");
            }
        }
        assert!(
            Instant::now() <= self.deadline(),
            "the held marker came too late"
        );
        // A marker from a child that has already ended is not evidence of a held child.
        let child = self.running.take().expect("no live child");
        match child.wait_timeout(Duration::ZERO) {
            Err(TemporaryProcessWaitTimeoutError::TimedOut(still)) => self.running = Some(still),
            Ok(ended) => {
                self.terminated = Some(ended);
                let status = self.release_terminal();
                panic!("the child had ended after its held marker: {status:?}");
            }
            Err(TemporaryProcessWaitTimeoutError::Wait(error)) => {
                let message = error.source().to_string();
                self.running = Some(error.into_running());
                panic!("waiting for the child failed: {message}");
            }
        }
        assert!(
            Instant::now() <= self.deadline(),
            "the held child was confirmed too late"
        );
    }

    /// Kills the held child and confirms it ended, within the same deadline.
    fn kill_child(&mut self) -> ExitStatus {
        assert!(
            Instant::now() < self.deadline(),
            "no time left to end the child"
        );
        let child = self.running.take().expect("no live child");
        match child.kill_and_wait() {
            Ok(ended) => self.terminated = Some(ended),
            Err(error) => {
                let message = error.source().to_string();
                self.running = Some(error.into_running());
                panic!("the child is not terminated: {message}");
            }
        }
        assert!(
            Instant::now() <= self.deadline(),
            "the child ended too late"
        );
        self.release_terminal()
    }

    fn teardown(&mut self) -> Result<(), String> {
        if self.cleaned {
            return Ok(());
        }
        if let Some(running) = self.running.take() {
            match running.kill_and_wait() {
                Ok(ended) => {
                    // Written without any call that can panic: this runs during unwinding.
                    let _ = writeln!(
                        std::io::stderr(),
                        "reaped a live child with {:?} under {}",
                        ended.status(),
                        self.store
                            .parent()
                            .map_or(PathBuf::new(), Path::to_path_buf)
                            .display()
                    );
                    self.terminated = Some(ended);
                }
                Err(error) => {
                    let message = error.source().to_string();
                    self.running = Some(error.into_running());
                    return Err(format!("the child is not terminated: {message}"));
                }
            }
        }
        if let Some(ended) = self.terminated.take() {
            self.released = Some(ended.into_authority());
        }
        while let Some(record) = self.records.last() {
            remove_without_following(record)
                .map_err(|error| format!("{}: {error}", record.display()))?;
            self.records.pop();
        }
        if !self.target_removed {
            remove_without_following(&self.store)
                .map_err(|error| format!("{}: {error}", self.store.display()))?;
            self.target_removed = true;
        }
        self.released = None;
        self.authority
            .checked_cleanup()
            .map_err(|error| error.to_string())?;
        self.cleaned = true;
        Ok(())
    }

    fn finish(&mut self) -> Result<(), String> {
        self.teardown()
    }
}

impl Drop for CrashFixture {
    fn drop(&mut self) {
        if let Err(error) = self.teardown() {
            // Everything unresolved is kept, so the testkit fallback cannot destroy a store
            // around a leftover; the report cannot panic.
            std::mem::forget(self.running.take());
            std::mem::forget(self.terminated.take());
            std::mem::forget(self.released.take());
            std::mem::forget(self.authority.clone());
            let _ = writeln!(
                std::io::stderr(),
                "fixture left behind at {}: {error}",
                self.store.display()
            );
        }
    }
}

/// Runs `scenario`, which must end by the abort, and checks the marker it published beside the
/// target: complete, naming `step`, with no temporary left and nothing inside the target.
fn abort_and_check(fixture: &mut CrashFixture, scenario: &str, step: &str) {
    fixture.spawn(scenario);
    assert_aborted(fixture.end_child());
    let store = &fixture.store;
    assert!(marker_present(store, STEP_MARKER, step.as_bytes()));
    assert_absent(&store.with_file_name(format!("{STEP_MARKER}.tmp")));
    assert_absent(&store.join(STEP_MARKER));
}

/// The sandbox holds exactly `names`.
fn assert_entries(parent: &Path, names: &[&std::ffi::OsStr]) {
    let mut found: Vec<OsString> = std::fs::read_dir(parent)
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .collect();
    found.sort();
    let mut expected: Vec<OsString> = names.iter().map(|name| (*name).to_owned()).collect();
    expected.sort();
    assert_eq!(found, expected);
}

/// Everything about a directory a refusal could change: its own identity and, for each entry,
/// kind, length, identity and contents. Entries are read without following links.
/// `kind`, length, `(device, inode)` and contents of one entry.
type Entry = (&'static str, u64, (u64, u64), Vec<u8>);

#[derive(Debug, PartialEq)]
struct Fingerprint {
    root: (u64, u64, u32),
    entries: BTreeMap<OsString, Entry>,
}

fn fingerprint(directory: &Path) -> Fingerprint {
    let root = std::fs::symlink_metadata(directory).unwrap();
    assert!(root.is_dir(), "{}", directory.display());
    let mut entries = BTreeMap::new();
    for entry in std::fs::read_dir(directory).unwrap() {
        let entry = entry.unwrap();
        let path = entry.path();
        let metadata = std::fs::symlink_metadata(&path).unwrap();
        let (kind, metadata, contents) = if metadata.is_file() {
            let (opened, bytes) = read_nofollow(&path).unwrap();
            ("file", opened, bytes)
        } else if metadata.is_symlink() {
            let target = std::fs::read_link(&path).unwrap();
            (
                "link",
                metadata,
                target.as_os_str().as_encoded_bytes().to_vec(),
            )
        } else {
            panic!("unexpected entry {}", path.display());
        };
        entries.insert(
            entry.file_name(),
            (
                kind,
                metadata.len(),
                (metadata.dev(), metadata.ino()),
                contents,
            ),
        );
    }
    Fingerprint {
        root: (root.dev(), root.ino(), root.mode()),
        entries,
    }
}

fn print_inventory(label: &str, found: &Fingerprint) {
    let names: Vec<_> = found
        .entries
        .iter()
        .map(|(name, (kind, len, _, _))| format!("{} {kind} {len}", name.to_string_lossy()))
        .collect();
    println!("{label}: {names:?}");
}

fn refusal<T>(result: Result<T, StorageError>) -> StorageError {
    match result {
        Ok(_) => panic!("the operation succeeded"),
        Err(error) => error,
    }
}

/// What a create at an existing directory must report: the typed refusal naming this build's
/// intent and the directory found, with the engine the shape names, no schema and no layout read.
/// The directory is exactly as `before` recorded it.
fn assert_create_refused(path: &Path, before: &Fingerprint, engine: RecordedEngine) {
    let error = refusal(Database::create(path));
    let StorageError::TargetExists { compatibility } = &error else {
        panic!("not a typed refusal: {error:?}");
    };
    assert_eq!(
        **compatibility,
        mismatch(engine, LayoutFinding::NotInspected, None)
    );
    assert_eq!(&fingerprint(path), before);
}

fn mismatch(
    detected_engine: RecordedEngine,
    layout: LayoutFinding,
    schema: Option<u64>,
) -> CompatibilityMismatch {
    CompatibilityMismatch {
        intended: IntendedIdentity {
            engine: EngineIdentity::RocksDb,
            schema: u64::from(SCHEMA_VERSION),
        },
        detected: DetectedIdentity {
            target_kind: Some(DatabaseTargetKind::Directory),
            engine: detected_engine,
            schema,
            layout,
        },
    }
}

/// A store that takes a write and reads it back, then is dropped.
fn use_and_drop(database: Database) {
    let node = database.create_node(Vec::new(), PropMap::new()).unwrap();
    assert!(database.node(node).unwrap().is_some());
}

/// A store is created at the free path, used, and destroyed.
fn recreate_and_destroy(path: &Path) {
    use_and_drop(Database::create(path).unwrap());
    destroy_database(path).unwrap();
    assert_absent(path);
}

/// What a create stopped after the engine and before the initialization leaves: regular engine
/// files including `CURRENT` and `LOCK`; open reaches the schema check and finds none (so the
/// engine's lock was released with the process); every family exists and is empty. Create is
/// refused first, before anything reopens the engine, and destroy then removes the whole
/// leftover, after which create succeeds.
fn assert_unfinished_store_cleared(label: &str, store: &Path) {
    let before = fingerprint(store);
    print_inventory(label, &before);
    assert!(before.entries.values().all(|entry| entry.0 == "file"));
    for name in ["CURRENT", "LOCK"] {
        assert!(
            before.entries.contains_key(std::ffi::OsStr::new(name)),
            "{name}"
        );
    }
    assert_create_refused(
        store,
        &before,
        RecordedEngine::FromShape(EngineIdentity::RocksDb),
    );

    // The initialization is missing: no engine recorded, no schema, no layout finding.
    let error = refusal(Database::open(store));
    let StorageError::MigrationRequired {
        found,
        expected,
        compatibility,
    } = &error
    else {
        panic!("not a migration refusal: {error:?}");
    };
    assert_eq!((*found, *expected), (0, u64::from(SCHEMA_VERSION)));
    assert_eq!(
        **compatibility,
        mismatch(
            RecordedEngine::NotRecorded,
            LayoutFinding::NotInspected,
            None
        )
    );
    let rows = Database::closed_store_rows_for_test(store).unwrap();
    assert_inventory(&rows);
    assert!(rows.iter().all(|(_, family)| family.is_empty()));

    // Destroy succeeds only on exactly the 24 Grax families plus the engine's `default`.
    destroy_database(store).unwrap();
    assert_absent(store);
    recreate_and_destroy(store);
}

#[test]
fn an_abort_after_the_reservation_leaves_an_empty_directory_that_open_refuses_and_create_will_not_adopt_and_manual_removal_frees_the_path(
) {
    let mut fixture = CrashFixture::new();
    let store = fixture.store.clone();
    abort_and_check(&mut fixture, "after-reservation", "AfterReservation");

    // The empty reserved directory shows the engine had not run.
    let reserved = std::fs::symlink_metadata(&store).unwrap();
    assert!(reserved.is_dir());
    let identity = (reserved.dev(), reserved.ino(), reserved.mode());
    let unchanged = || {
        let now = std::fs::symlink_metadata(&store).unwrap();
        assert!(now.is_dir());
        assert_eq!((now.dev(), now.ino(), now.mode()), identity);
        assert_eq!(std::fs::read_dir(&store).unwrap().count(), 0);
    };
    unchanged();

    let Err(error) = Database::open(&store) else {
        panic!("the reserved directory opened");
    };
    assert!(
        matches!(&error, StorageError::Io(text) if text.contains("not a Grax")),
        "{error:?}"
    );
    unchanged();

    assert_create_refused(&store, &fingerprint(&store), RecordedEngine::NotRead);
    unchanged();

    let error = destroy_database(&store).unwrap_err();
    let named = std::fs::canonicalize(&store).unwrap().display().to_string();
    assert!(
        matches!(&error, StorageError::Io(text)
            if text.contains("refusing to destroy a directory that is not a Grax store")
                && text.contains(&named)),
        "{error:?}"
    );
    unchanged();

    // Manual removal is what clears it.
    std::fs::remove_dir(&store).unwrap();
    let database = Database::create(&store).unwrap();
    database.create_node(Vec::new(), PropMap::new()).unwrap();
    drop(database);
    destroy_database(&store).unwrap();
    assert_absent(&store);
    fixture.finish().unwrap();
}

#[test]
fn an_abort_before_the_reservation_leaves_no_target_and_the_path_stays_free() {
    let mut fixture = CrashFixture::new();
    let store = fixture.store.clone();
    abort_and_check(&mut fixture, "before-reservation", "BeforeReservation");

    assert_absent(&store);
    assert_entries(store.parent().unwrap(), &[STEP_MARKER.as_ref()]);
    let error = refusal(Database::open(&store));
    assert!(
        matches!(&error, StorageError::Io(text) if text.contains("does not exist")),
        "{error:?}"
    );
    assert_absent(&store);
    destroy_database(&store).unwrap();
    assert_absent(&store);

    recreate_and_destroy(&store);
    fixture.finish().unwrap();
}

#[test]
fn an_abort_after_the_engine_create_leaves_a_store_without_its_initialization_that_create_will_not_adopt_and_destroy_clears(
) {
    let mut fixture = CrashFixture::new();
    let store = fixture.store.clone();
    abort_and_check(&mut fixture, "after-engine-create", "AfterEngineCreate");

    assert_entries(
        store.parent().unwrap(),
        &[store.file_name().unwrap(), STEP_MARKER.as_ref()],
    );
    assert_unfinished_store_cleared("after the engine create", &store);
    fixture.finish().unwrap();
}

#[test]
fn a_kill_while_the_initialization_commit_is_held_leaves_the_same_unfinished_store_that_create_will_not_adopt_and_destroy_clears(
) {
    let mut fixture = CrashFixture::new();
    let store = fixture.store.clone();
    fixture.spawn("held-initialization-commit");
    fixture.await_held();
    assert_killed(fixture.kill_child());

    // The kill, not an abort, ended the child.
    assert!(marker_present(&store, HELD, b""));
    assert_absent(&store.with_file_name(STEP_MARKER));
    assert_entries(
        store.parent().unwrap(),
        &[store.file_name().unwrap(), HELD.as_ref()],
    );
    assert_unfinished_store_cleared("after the held initialization commit", &store);
    fixture.finish().unwrap();
}

/// The rows of the `meta` family as a map.
fn meta_rows(rows: &Rows) -> BTreeMap<Vec<u8>, Vec<u8>> {
    let (_, meta) = rows.iter().find(|(name, _)| *name == "meta").unwrap();
    meta.iter().cloned().collect()
}

/// The `meta` rows a fresh store holds apart from its uuid, built from the stored names and
/// values themselves and not read from any store.
fn fresh_meta_without_uuid() -> BTreeMap<Vec<u8>, Vec<u8>> {
    let mut expected = BTreeMap::new();
    expected.insert(
        M_SCHEMA_VERSION.as_bytes().to_vec(),
        be8(u64::from(SCHEMA_VERSION)).to_vec(),
    );
    expected.insert(M_STORAGE_ENGINE.as_bytes().to_vec(), b"rocksdb".to_vec());
    for key in [
        M_COMMIT_SEQ,
        M_NEXT_NODE,
        M_NEXT_EDGE,
        M_NEXT_LABEL,
        M_NEXT_RELTYPE,
        M_NEXT_PROPKEY,
        M_NEXT_INDEX,
        M_NEXT_INDEX_JOB,
        M_NODE_COUNT,
        M_EDGE_COUNT,
        M_MAX_DEGREE_UPPER_BOUND,
    ] {
        expected.insert(key.as_bytes().to_vec(), be8(0).to_vec());
    }
    expected
}

/// The two row sets differ in the uuid row alone.
fn assert_differ_only_in_uuid(fresh: &Rows, interrupted: &Rows) {
    let change = diff(fresh, interrupted);
    assert!(
        change.added.is_empty() && change.removed.is_empty(),
        "{change:?}"
    );
    assert_eq!(change.changed.len(), 1, "{change:?}");
    let (family, key, old, new) = &change.changed[0];
    assert_eq!((*family, key.as_slice()), ("meta", M_UUID.as_bytes()));
    assert_eq!((old.len(), new.len()), (16, 16));
    assert_ne!(old, new);
}

#[test]
fn an_abort_after_the_initialization_commit_leaves_a_complete_store_equal_to_a_fresh_one_apart_from_its_uuid(
) {
    let mut fixture = CrashFixture::new();
    let store = fixture.store.clone();
    let reference = fixture.sibling(REFERENCE);
    abort_and_check(&mut fixture, "after-init-commit", "AfterInitCommit");

    let fresh = Database::create(&reference).unwrap();
    // The public open validates schema, engine and families: an unfinished store fails here.
    let interrupted = Database::open(&store).unwrap();
    let fresh_rows = fresh.store_rows_for_test().unwrap();
    let rows = interrupted.store_rows_for_test().unwrap();
    assert_inventory(&fresh_rows);
    assert_inventory(&rows);

    let mut meta = meta_rows(&rows);
    let uuid = meta.remove(M_UUID.as_bytes()).expect("a uuid row");
    assert_eq!(uuid.len(), 16);
    assert_eq!(meta, fresh_meta_without_uuid());
    assert!(rows
        .iter()
        .filter(|(name, _)| *name != "meta")
        .all(|(_, family)| family.is_empty()));
    assert_differ_only_in_uuid(&fresh_rows, &rows);
    assert_eq!(interrupted.commit_seq().unwrap(), 0);

    // The first mutation is an ordinary one, and does the same to both stores.
    let (labels, props) = (
        vec![LabelId(1)],
        PropMap::from([(PropKeyId(1), Value::Int(7))]),
    );
    let node = interrupted
        .create_node(labels.clone(), props.clone())
        .unwrap();
    let read = interrupted
        .node(node)
        .unwrap()
        .expect("the node reads back");
    assert_eq!(read.id, node);
    assert_eq!(read.labels, labels);
    assert_eq!(read.props.len(), 1);
    assert!(matches!(read.props.get(&PropKeyId(1)), Some(Value::Int(7))));
    assert_eq!(interrupted.commit_seq().unwrap(), 1);
    let same = fresh.create_node(labels, props).unwrap();
    assert_eq!(same, node);
    let rows = interrupted.store_rows_for_test().unwrap();
    assert_eq!(meta_rows(&rows)[M_COMMIT_SEQ.as_bytes()], be8(1));
    assert_differ_only_in_uuid(&fresh.store_rows_for_test().unwrap(), &rows);

    drop(interrupted);
    drop(fresh);
    destroy_database(&store).unwrap();
    destroy_database(&reference).unwrap();
    assert_absent(&store);
    assert_absent(&reference);
    fixture.finish().unwrap();
}

/// Open, create and destroy each refuse the fabricated directory and leave it exactly as it was.
fn assert_refused_untouched(
    path: &Path,
    engine: RecordedEngine,
    open: impl Fn(&StorageError) -> bool,
    destroy: &str,
) {
    let before = fingerprint(path);
    print_inventory("fabricated", &before);

    let error = refusal(Database::open(path));
    assert!(open(&error), "{error:?}");
    assert_eq!(fingerprint(path), before);

    assert_create_refused(path, &before, engine);

    let error = refusal(destroy_database(path));
    let named = std::fs::canonicalize(path).unwrap().display().to_string();
    assert!(
        matches!(&error, StorageError::Io(text) if text.contains(destroy) && text.contains(&named)),
        "{error:?}"
    );
    assert_eq!(fingerprint(path), before);

    // Only removal by hand clears it.
    remove_without_following(path).unwrap();
    assert_absent(path);
    recreate_and_destroy(path);
}

#[test]
fn a_fabricated_lock_only_directory_is_refused_by_open_create_and_destroy_and_cleared_by_hand() {
    let mut fixture = CrashFixture::new();
    let path = fixture.sibling("lock-only");
    std::fs::create_dir(&path).unwrap();
    std::fs::write(path.join("LOCK"), b"").unwrap();
    assert_refused_untouched(
        &path,
        RecordedEngine::NotRead,
        |error| matches!(error, StorageError::Io(text) if text.contains("not a Grax")),
        "refusing to destroy a directory that is not a Grax store",
    );
    fixture.finish().unwrap();
}

#[test]
fn a_fabricated_default_family_only_store_is_refused_by_open_create_and_destroy_and_cleared_by_hand(
) {
    let mut fixture = CrashFixture::new();
    let path = fixture.sibling("default-only");
    {
        let mut options = rocksdb::Options::default();
        options.create_if_missing(true);
        drop(rocksdb::DB::open(&options, &path).unwrap());
    }
    // The closed directory holds exactly the engine's own `default` family.
    let listed = rocksdb::DB::list_cf(&rocksdb::Options::default(), &path).unwrap();
    assert_eq!(listed, ["default"]);
    let names = fingerprint(&path).entries;
    for name in ["CURRENT", "LOCK"] {
        assert!(names.contains_key(std::ffi::OsStr::new(name)), "{name}");
    }
    assert!(names
        .keys()
        .any(|name| name.to_string_lossy().starts_with("MANIFEST-")));

    assert_refused_untouched(
        &path,
        RecordedEngine::FromShape(EngineIdentity::RocksDb),
        |error| {
            matches!(error, StorageError::MigrationRequired { compatibility, .. }
                if matches!(compatibility.detected.layout,
                    LayoutFinding::Missing { count: 24, first: "meta" }))
        },
        "refusing to destroy a directory whose column families are not exactly the Grax set",
    );
    fixture.finish().unwrap();
}
