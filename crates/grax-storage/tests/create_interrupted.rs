//! A create that is aborted in a child process right after its directory was reserved leaves an
//! empty directory that open and destroy refuse, that create will not adopt, and that only manual
//! removal clears. Unix only.
#![cfg(unix)]
#![forbid(unsafe_code)]

mod commit_matrix;

use std::io::{ErrorKind, Write};
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::process::ExitStatus;
use std::time::{Duration, Instant};

use commit_matrix::process::{assert_aborted, spawn_child, BOUND};
use grax_core::PropMap;
use grax_storage::{
    destroy_database, CreateStep, Database, DatabaseTargetKind, FaultPlan, StorageError,
};
use grax_testkit::{
    RunningTemporaryProcess, TemporaryCleanupAuthority, TemporaryDatabaseTarget,
    TemporaryProcessWaitTimeoutError, TerminatedTemporaryProcess,
};

const ENTRY: &str = "create_interrupted_child_entrypoint";
const MARKER: &str = "reservation-abort";
const EXIT_NOT_ABORTED: i32 = 3;
const EXIT_UNKNOWN_SCENARIO: i32 = 4;

/// The child: arms the abort for its scenario and creates. Run without the scenario variable it
/// does nothing, so the parent never trusts an exit status alone; a create that comes back instead
/// of aborting ends with a code of its own.
#[test]
fn create_interrupted_child_entrypoint() {
    let Ok(scenario) = std::env::var("GRAX_CRASH_SCENARIO") else {
        return;
    };
    let store = PathBuf::from(std::env::var("GRAX_CRASH_DB").expect("GRAX_CRASH_DB"));
    match scenario.as_str() {
        "after-reservation" => {
            let plan = FaultPlan::new();
            plan.arm_create_step_abort(CreateStep::AfterReservation, store.with_file_name(MARKER));
            let _ = Database::create_with_fault_plan_for_test(&store, plan);
            std::process::exit(EXIT_NOT_ABORTED);
        }
        _ => std::process::exit(EXIT_UNKNOWN_SCENARIO),
    }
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

/// Owns the child and everything it leaves, from before the child is spawned. Teardown is
/// retryable: each piece of state is consumed only once its step has succeeded.
struct CrashFixture {
    authority: TemporaryCleanupAuthority,
    store: PathBuf,
    running: Option<RunningTemporaryProcess>,
    terminated: Option<TerminatedTemporaryProcess>,
    released: Option<TemporaryCleanupAuthority>,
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
        let records = [MARKER.to_owned(), format!("{MARKER}.tmp")]
            .map(|name| store.with_file_name(name))
            .into();
        Self {
            authority,
            store,
            running: None,
            terminated: None,
            released: None,
            records,
            target_removed: false,
            cleaned: false,
        }
    }

    fn spawn(&mut self, scenario: &str) {
        self.running = Some(spawn_child(&self.authority, ENTRY, scenario));
    }

    /// Waits for the child under one absolute deadline. The handle is kept on a timeout and on a
    /// wait error, the terminal is stored before the deadline is checked, and the terminal's lease
    /// is released at once so that nothing later runs with it held.
    fn end_child(&mut self) -> ExitStatus {
        let deadline = Instant::now() + BOUND;
        let mut child = self.running.take().expect("no child was spawned");
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                self.running = Some(child);
                panic!("the child did not end within {BOUND:?}");
            }
            match child.wait_timeout(remaining.min(Duration::from_millis(20))) {
                Ok(ended) => {
                    self.terminated = Some(ended);
                    break;
                }
                Err(TemporaryProcessWaitTimeoutError::TimedOut(still)) => child = still,
                Err(TemporaryProcessWaitTimeoutError::Wait(error)) => {
                    let message = error.source().to_string();
                    self.running = Some(error.into_running());
                    panic!("waiting for the child failed: {message}");
                }
            }
        }
        assert!(Instant::now() <= deadline, "the child ended too late");
        let ended = self.terminated.take().unwrap();
        let status = ended.status();
        self.released = Some(ended.into_authority());
        status
    }

    fn teardown(&mut self) -> Result<(), String> {
        if self.cleaned {
            return Ok(());
        }
        if let Some(running) = self.running.take() {
            match running.kill_and_wait() {
                Ok(ended) => self.terminated = Some(ended),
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

#[test]
fn an_abort_after_the_reservation_leaves_an_empty_directory_that_open_refuses_and_create_will_not_adopt_and_manual_removal_frees_the_path(
) {
    let mut fixture = CrashFixture::new();
    let store = fixture.store.clone();
    fixture.spawn("after-reservation");
    assert_aborted(fixture.end_child());

    // The marker shows the abort happened at the step, beside the target and complete.
    let marker = store.with_file_name(MARKER);
    assert!(std::fs::symlink_metadata(&marker).unwrap().is_file());
    assert_eq!(std::fs::read(&marker).unwrap(), b"AfterReservation");
    assert_absent(&store.with_file_name(format!("{MARKER}.tmp")));
    assert_absent(&store.join(MARKER));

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

    let Err(error) = Database::create(&store) else {
        panic!("create adopted the reserved directory");
    };
    let StorageError::TargetExists { compatibility } = &error else {
        panic!("not a typed refusal: {error:?}");
    };
    assert_eq!(
        compatibility.detected.target_kind,
        Some(DatabaseTargetKind::Directory)
    );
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
