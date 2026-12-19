//! Two processes create at the same fresh path through the public API: exactly one store results,
//! and the other creator is refused with the typed error. Unix only.
#![cfg(unix)]
#![forbid(unsafe_code)]

mod commit_matrix;

use std::io::{ErrorKind, Write};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use commit_matrix::process::{publish, spawn_child};
use commit_matrix::Rows;
use grax_core::ErrorCode;
use grax_storage::tables::{M_UUID, SCHEMA_VERSION};
use grax_storage::{
    Database, DatabaseTargetKind, EngineIdentity, LayoutFinding, RecordedEngine, StorageError,
};
use grax_testkit::{
    RunningTemporaryProcess, TemporaryCleanupAuthority, TemporaryDatabaseTarget,
    TemporaryProcessWaitTimeoutError, TerminatedTemporaryProcess,
};

const ENTRY: &str = "create_race_child_entrypoint";
const NAMES: [&str; 5] = ["ready-a", "ready-b", "go", "result-a", "result-b"];

/// The record `name` beside the store: `None` only when it is not there yet.
fn read_record(store: &Path, name: &str) -> Option<Vec<u8>> {
    match std::fs::read(store.with_file_name(name)) {
        Ok(bytes) => Some(bytes),
        Err(error) if error.kind() == ErrorKind::NotFound => None,
        Err(error) => panic!("{name}: {error}"),
    }
}

/// The child: publish readiness, wait for the start marker, create once, publish the outcome. Run
/// without its environment it does nothing, so the parent never trusts an exit status alone.
#[test]
fn create_race_child_entrypoint() {
    let Ok(name) = std::env::var("GRAX_CRASH_SCENARIO") else {
        return;
    };
    let store = PathBuf::from(std::env::var("GRAX_CRASH_DB").expect("GRAX_CRASH_DB"));
    publish(&store, &format!("ready-{name}"), b"ready");
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        match std::fs::metadata(store.with_file_name("go")) {
            Ok(_) => break,
            Err(error) if error.kind() == ErrorKind::NotFound => {}
            Err(error) => panic!("go marker: {error}"),
        }
        let remaining = deadline.saturating_duration_since(Instant::now());
        assert!(!remaining.is_zero(), "no start marker");
        std::thread::sleep(remaining.min(Duration::from_millis(1)));
    }
    assert!(Instant::now() <= deadline, "the start marker came too late");
    let record = match Database::create(&store) {
        Ok(database) => {
            let id = database.database_id().0;
            drop(database);
            format!("created {id:032x}")
        }
        Err(error) => match &error {
            StorageError::TargetExists { compatibility } => {
                let (intended, detected) = (compatibility.intended, compatibility.detected);
                assert_eq!(error.code(), ErrorCode::InvalidArgument);
                assert_eq!(detected.target_kind, Some(DatabaseTargetKind::Directory));
                assert_eq!(intended.engine, EngineIdentity::RocksDb);
                assert_eq!(intended.schema, u64::from(SCHEMA_VERSION));
                assert_eq!(detected.schema, None);
                assert_eq!(detected.layout, LayoutFinding::NotInspected);
                assert!(matches!(
                    detected.engine,
                    RecordedEngine::NotRead | RecordedEngine::FromShape(EngineIdentity::RocksDb)
                ));
                "refused".to_owned()
            }
            other => panic!("unexpected refusal {other:?}"),
        },
    };
    publish(&store, &format!("result-{name}"), record.as_bytes());
}

/// Owns everything a round creates, from before the first child is spawned. Teardown is retryable:
/// state is dropped only once its step has succeeded.
struct RaceFixture {
    authority: TemporaryCleanupAuthority,
    store: PathBuf,
    running: Vec<RunningTemporaryProcess>,
    terminated: Vec<TerminatedTemporaryProcess>,
    records: Vec<PathBuf>,
    reopened: Option<Database>,
    reference_authority: Option<TemporaryCleanupAuthority>,
    reference_store: Option<PathBuf>,
    reference: Option<Database>,
    cleaned: bool,
}

impl RaceFixture {
    fn new() -> Self {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("create-race").unwrap(),
        );
        let store = authority.path().unwrap();
        Self {
            authority,
            running: Vec::new(),
            terminated: Vec::new(),
            records: NAMES
                .iter()
                .flat_map(|name| {
                    ["", ".tmp"].map(|suffix| store.with_file_name(format!("{name}{suffix}")))
                })
                .collect(),
            store,
            reopened: None,
            reference_authority: None,
            reference_store: None,
            reference: None,
            cleaned: false,
        }
    }

    fn spawn(&mut self, name: &str) {
        let child = spawn_child(&self.authority, ENTRY, name);
        self.running.push(child);
    }

    /// Give every running child one `pause` to end; those that have ended move to `terminated`.
    fn advance(&mut self, pause: Duration) {
        let mut pending = std::mem::take(&mut self.running);
        while let Some(child) = pending.pop() {
            match child.wait_timeout(pause) {
                Ok(ended) => self.terminated.push(ended),
                Err(TemporaryProcessWaitTimeoutError::TimedOut(child)) => self.running.push(child),
                Err(TemporaryProcessWaitTimeoutError::Wait(error)) => {
                    let message = error.source().to_string();
                    self.running.push(error.into_running());
                    self.running.append(&mut pending);
                    panic!("waiting for a child failed: {message}");
                }
            }
        }
    }

    /// Retryable, and a no-op once it has succeeded: each step's record is consumed when the step
    /// succeeds, so nothing already removed is removed again.
    fn teardown(&mut self) -> Result<(), String> {
        if self.cleaned {
            return Ok(());
        }
        self.reopened = None;
        self.reference = None;
        while let Some(child) = self.running.pop() {
            match child.kill_and_wait() {
                Ok(ended) => self.terminated.push(ended),
                Err(error) => {
                    let message = error.source().to_string();
                    self.running.push(error.into_running());
                    return Err(format!("a child is not terminated: {message}"));
                }
            }
        }
        drop(
            self.terminated
                .drain(..)
                .map(TerminatedTemporaryProcess::into_authority)
                .collect::<Vec<_>>(),
        );
        while let Some(record) = self.records.last() {
            match std::fs::remove_file(record) {
                Err(error) if error.kind() != ErrorKind::NotFound => {
                    return Err(format!("{}: {error}", record.display()));
                }
                _ => {}
            }
            self.records.pop();
        }
        let reference = self
            .reference_authority
            .as_ref()
            .map(|authority| authority.checked_cleanup());
        let winner = self.authority.checked_cleanup();
        if matches!(reference, Some(Ok(()))) {
            self.reference_authority = None;
            self.reference_store = None;
        }
        if let Some(Err(error)) = reference {
            return Err(error.to_string());
        }
        winner.map_err(|error| error.to_string())?;
        self.cleaned = true;
        Ok(())
    }

    /// The fixture paths that cleanup has not yet removed.
    fn leftovers(&self) -> String {
        let mut paths = vec![self.store.display().to_string()];
        paths.extend(
            self.reference_store
                .iter()
                .map(|path| path.display().to_string()),
        );
        paths.join(", ")
    }
}

impl Drop for RaceFixture {
    fn drop(&mut self) {
        if let Err(error) = self.teardown() {
            // Leaked clones keep the testkit fallback from destroying a store around a leftover.
            std::mem::forget(self.authority.clone());
            std::mem::forget(self.reference_authority.clone());
            let _ = writeln!(
                std::io::stderr(),
                "fixture left behind at {}: {error}",
                self.leftovers()
            );
        }
    }
}

fn known_name(name: &str) -> bool {
    let digits = |text: &str| {
        !text.is_empty()
            && text.bytes().all(|byte| byte.is_ascii_digit())
            && text.parse::<u64>().is_ok()
    };
    matches!(name, "CURRENT" | "LOCK" | "IDENTITY" | "LOG")
        || name.strip_prefix("MANIFEST-").is_some_and(digits)
        || name.strip_prefix("OPTIONS-").is_some_and(digits)
        || name.strip_prefix("LOG.old.").is_some_and(digits)
        || name.strip_suffix(".log").is_some_and(digits)
        || name.strip_suffix(".sst").is_some_and(digits)
}

/// Every entry of the closed store is a regular file with a name the engine writes.
fn assert_inventory(store: &Path) {
    let mut current = false;
    for entry in std::fs::read_dir(store).unwrap() {
        let entry = entry.unwrap();
        let name = entry.file_name().into_string().unwrap();
        let kind = std::fs::symlink_metadata(entry.path()).unwrap().file_type();
        assert!(
            kind.is_file() && known_name(&name),
            "unexpected entry {name}: {kind:?}"
        );
        current |= name == "CURRENT";
    }
    assert!(current, "the store has no CURRENT");
}

/// The rows with the one lineage UUID value zeroed, and that value.
fn normalise(mut rows: Rows) -> (Rows, Vec<u8>) {
    let mut found = Vec::new();
    for (family, entries) in &mut rows {
        for (key, value) in entries.iter_mut() {
            if *family == "meta" && key.as_slice() == M_UUID.as_bytes() {
                assert_eq!(value.len(), 16);
                found.push(std::mem::replace(value, vec![0; 16]));
            }
        }
    }
    assert_eq!(found.len(), 1, "exactly one UUID row");
    (rows, found.remove(0))
}

fn run_round(fixture: &mut RaceFixture) {
    fixture.spawn("a");
    fixture.spawn("b");
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        fixture.advance(Duration::ZERO);
        assert_eq!(
            fixture.terminated.len(),
            0,
            "a child ended before the start"
        );
        let ready = ["ready-a", "ready-b"]
            .iter()
            .all(|name| read_record(&fixture.store, name).is_some());
        let remaining = deadline.saturating_duration_since(Instant::now());
        assert!(!remaining.is_zero(), "the children were not ready in time");
        if ready {
            break;
        }
        std::thread::sleep(remaining.min(Duration::from_millis(5)));
    }
    // Both children must still be running at the moment the start marker is published.
    fixture.advance(Duration::ZERO);
    assert_eq!((fixture.running.len(), fixture.terminated.len()), (2, 0));
    publish(&fixture.store, "go", b"go");
    let deadline = Instant::now() + Duration::from_secs(60);
    while !fixture.running.is_empty() {
        let remaining = deadline.saturating_duration_since(Instant::now());
        assert!(!remaining.is_zero(), "a child did not end in time");
        fixture.advance(remaining.min(Duration::from_millis(20)));
    }
    assert!(Instant::now() <= deadline, "the children ended too late");
    for child in &fixture.terminated {
        assert!(child.status().success(), "{:?}", child.status());
    }

    let records: Vec<String> = ["result-a", "result-b"]
        .map(|name| {
            let bytes = read_record(&fixture.store, name).expect("a result record");
            String::from_utf8(bytes).unwrap()
        })
        .into();
    let created: Vec<_> = records
        .iter()
        .filter_map(|r| r.strip_prefix("created "))
        .collect();
    let refused = records.iter().filter(|record| *record == "refused").count();
    assert_eq!((created.len(), refused), (1, 1), "{records:?}");
    let winner_id = u128::from_str_radix(created[0], 16).unwrap();

    assert_inventory(&fixture.store);
    let reopened = Database::open(&fixture.store).unwrap();
    assert_eq!(reopened.database_id().0, winner_id);
    let winner_rows = reopened.store_rows_for_test().unwrap();
    fixture.reopened = Some(reopened);

    let reference_authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("create-race-reference").unwrap(),
    );
    let reference_path = reference_authority.path().unwrap();
    fixture.reference_store = Some(reference_path.clone());
    fixture.reference_authority = Some(reference_authority);
    drop(Database::create(&reference_path).unwrap());
    let reference = Database::open(&reference_path).unwrap();
    let reference_rows = reference.store_rows_for_test().unwrap();
    fixture.reference = Some(reference);

    let ((winner_rows, winner_uuid), (reference_rows, reference_uuid)) =
        (normalise(winner_rows), normalise(reference_rows));
    assert_eq!(winner_rows, reference_rows);
    assert_ne!(winner_uuid, reference_uuid);
}

#[test]
fn two_processes_creating_the_same_path_one_wins_and_the_other_is_refused_typed() {
    for _ in 0..4 {
        let mut fixture = RaceFixture::new();
        run_round(&mut fixture);
        fixture.teardown().unwrap();
    }
}
