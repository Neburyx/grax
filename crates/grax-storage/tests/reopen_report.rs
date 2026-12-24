//! A reopen reports the native open attempt and the log in front of it against a stated budget, and
//! a failed open says how far it got. Committed data that was never flushed needs recovery, which
//! the tests show independently before they open: no table file, and log bytes. A budget is
//! reported and never enforced.
#![cfg(unix)]

mod commit_matrix;

use commit_matrix::process::{
    assert_aborted, publish_baseline, read_baseline, spawn_child, terminate_within, Published,
    BASELINE, BOUND,
};
use commit_matrix::sets::{apply, SETS};
use grax_core::{MemoryGovernor, MemoryOwner};
use grax_storage::{
    BudgetCheck, Database, MeasurementAvailability, MemoryConfig, OpenPhase, OpenReport,
    RecoveryBudget, StorageError, WriteLimits,
};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use std::path::{Path, PathBuf};
use std::time::Duration;

const ENTRY: &str = "reopen_report_child_entrypoint";

/// The child: commits one family set without flushing, publishes what it holds, and aborts.
#[test]
fn reopen_report_child_entrypoint() {
    let Ok(scenario) = std::env::var("GRAX_CRASH_SCENARIO") else {
        return;
    };
    let path = PathBuf::from(std::env::var("GRAX_CRASH_DB").expect("GRAX_CRASH_DB"));
    let set = &SETS[scenario.parse::<usize>().expect("a set number")];
    let db = Database::create(&path).expect("child create");
    (set.setup)(&db);
    apply(&db, &set.mutation).expect("child commit");
    publish_baseline(&path, &db);
    std::process::abort();
}

/// The names and sizes of the files of `directory` with `extension`.
fn files_with(directory: &Path, extension: &str) -> Vec<(String, u64)> {
    let mut found: Vec<_> = std::fs::read_dir(directory)
        .unwrap()
        .map(|entry| entry.unwrap())
        .filter(|entry| entry.path().extension().is_some_and(|e| e == extension))
        .map(|entry| {
            (
                entry.file_name().to_string_lossy().into_owned(),
                entry.metadata().unwrap().len(),
            )
        })
        .collect();
    found.sort();
    found
}

fn log_bytes(directory: &Path) -> u64 {
    files_with(directory, "log")
        .iter()
        .map(|(_, size)| size)
        .sum()
}

/// What the parent shows before it opens: the data is committed and only in the log.
fn assert_needs_recovery(directory: &Path) -> u64 {
    assert!(files_with(directory, "sst").is_empty(), "no table file");
    let bytes = log_bytes(directory);
    assert!(bytes > 0, "the log holds the committed data");
    bytes
}

/// Opens with a report and keeps the open handle owned, so the store is cleaned up.
fn open_reported(
    authority: &TemporaryCleanupAuthority,
    budget: RecoveryBudget,
) -> (OwnedTemporaryDatabase<Database>, OpenReport) {
    let mut report = None;
    let owned = OwnedTemporaryDatabase::create(authority, |path| {
        let (db, seen) = Database::open_reported(path, budget).map_err(|error| error.error)?;
        report = Some(seen);
        Ok::<_, StorageError>(db)
    })
    .unwrap();
    (owned, report.unwrap())
}

fn assert_within_both(report: &OpenReport, bytes: u64) {
    assert_eq!(report.budget, RecoveryBudget::default());
    assert_eq!(
        report.log_bytes_before_open,
        MeasurementAvailability::Available(bytes)
    );
    assert_eq!(
        report.elapsed_check,
        BudgetCheck::Within,
        "{:?}",
        report.elapsed
    );
    assert_eq!(report.log_bytes_check, BudgetCheck::Within);
    assert_eq!(report.replay_volume, MeasurementAvailability::Unavailable);
    assert!(report.disk_headroom.is_ok(), "{:?}", report.disk_headroom);
}

#[test]
fn an_aborted_process_needs_recovery_and_its_reopen_is_within_both_budgets() {
    for (index, set) in SETS.iter().enumerate() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("reopen-abort").unwrap(),
        );
        let path = authority.path().unwrap();
        let published = Published::new(&path, &[BASELINE]);
        let running = spawn_child(&authority, ENTRY, &index.to_string());
        let terminated = terminate_within(running, BOUND);
        assert_aborted(terminated.status());
        let authority = terminated.into_authority();
        let baseline = read_baseline(&path);
        drop(published);

        let bytes = assert_needs_recovery(&path);
        let (owned, report) = open_reported(&authority, RecoveryBudget::default());
        assert_within_both(&report, bytes);
        let db = owned.handle();
        assert_eq!(db.store_rows_for_test().unwrap(), baseline, "{}", set.name);
        assert_eq!(
            db.commit_seq().unwrap(),
            set.setup_commits + 1,
            "{}",
            set.name
        );
        db.verify_consistency_for_test().unwrap();
        owned.close().unwrap();
    }
}

/// A released store, never closed, whose committed data is only in its log, with the rows and sequence it held.
fn released_with_unflushed_data(
    tag: &str,
) -> (TemporaryCleanupAuthority, commit_matrix::Rows, u64, u64) {
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
    let path = authority.path().unwrap();
    let set = &SETS[0];
    let db = Database::create(&path).unwrap();
    (set.setup)(&db);
    apply(&db, &set.mutation).unwrap();
    let rows = db.store_rows_for_test().unwrap();
    let sequence = db.commit_seq().unwrap();
    let held = assert_needs_recovery(&path);
    drop(db);
    // A dropped handle flushes nothing: recovery is still needed.
    assert_eq!(assert_needs_recovery(&path), held);
    (authority, rows, sequence, held)
}

#[test]
fn an_explicit_close_leaves_nothing_for_recovery() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("reopen-flushed").unwrap());
    let path = authority.path().unwrap();
    let set = &SETS[0];
    let db = Database::create(&path).unwrap();
    (set.setup)(&db);
    apply(&db, &set.mutation).unwrap();
    let rows = db.store_rows_for_test().unwrap();
    assert_needs_recovery(&path);
    db.close().unwrap();
    assert!(
        !files_with(&path, "sst").is_empty(),
        "the rows are in table files"
    );
    // Nothing is only in a log: the store reads the same with every log emptied.
    for (log, _) in files_with(&path, "log") {
        std::fs::File::create(path.join(log)).unwrap();
    }
    let (owned, _) = open_reported(&authority, RecoveryBudget::default());
    assert_eq!(owned.handle().store_rows_for_test().unwrap(), rows);
    owned.close().unwrap();
}

#[test]
fn a_dropped_store_needs_recovery_and_its_reopen_is_within_both_budgets() {
    let (authority, rows, sequence, bytes) = released_with_unflushed_data("reopen-drop");
    let (owned, report) = open_reported(&authority, RecoveryBudget::default());
    assert_within_both(&report, bytes);
    let db = owned.handle();
    assert_eq!(db.store_rows_for_test().unwrap(), rows);
    assert_eq!(db.commit_seq().unwrap(), sequence);
    db.verify_consistency_for_test().unwrap();
    owned.close().unwrap();
}

#[test]
fn a_budget_that_is_passed_is_reported_and_the_open_still_succeeds() {
    let (authority, rows, _, bytes) = released_with_unflushed_data("reopen-exceeded");
    let budget = RecoveryBudget {
        max_elapsed: Duration::ZERO,
        max_log_bytes: bytes - 1,
    };
    let (owned, report) = open_reported(&authority, budget);
    assert_eq!(report.budget, budget);
    assert_eq!(report.elapsed_check, BudgetCheck::Exceeded);
    assert_eq!(report.log_bytes_check, BudgetCheck::Exceeded);
    assert_eq!(owned.handle().store_rows_for_test().unwrap(), rows);
    owned.close().unwrap();
}

#[test]
fn a_failed_open_says_how_far_it_got() {
    let budget = RecoveryBudget::default();
    // Held elsewhere: refused before the engine was asked.
    let (authority, _, _, _) = released_with_unflushed_data("reopen-failed");
    let path = authority.path().unwrap();
    let (held, _) = Database::open_reported(&path, budget).unwrap();
    let error = Database::open_reported(&path, budget).err().unwrap();
    assert!(
        matches!(error.error, StorageError::DatabaseBusy { .. }),
        "{error}"
    );
    assert_eq!(
        (error.phase, error.elapsed),
        (OpenPhase::BeforeEngine, None)
    );
    assert_eq!(error.budget, budget);
    held.close().unwrap();

    // A log that ends inside its last commit: the engine's own open refuses it. This store has
    // never been opened since the data was committed.
    let (authority, _, _, _) = released_with_unflushed_data("reopen-truncated");
    let path = authority.path().unwrap();
    let log = files_with(&path, "log").pop().expect("a log file");
    let log = path.join(log.0);
    let length = std::fs::metadata(&log).unwrap().len();
    std::fs::OpenOptions::new()
        .write(true)
        .open(&log)
        .unwrap()
        .set_len(length - 1)
        .unwrap();
    // The engine's own open refusing the log is a different failure route from one after the
    // engine opened: both fixed reservations were taken before it and must be released.
    let held = MemoryGovernor::new(MemoryConfig::default().total_ceiling);
    let refused = Database::open_with_governor_for_test(
        &path,
        WriteLimits::default(),
        MemoryConfig::default(),
        held.clone(),
    )
    .err()
    .expect("the open succeeded");
    assert_eq!(refused.phase, OpenPhase::EngineOpen, "{refused}");
    assert!(
        matches!(refused.error, StorageError::Corrupt(_)),
        "{refused}"
    );
    assert_eq!(
        held.in_use(),
        0,
        "reservations after the engine refused the log"
    );
    assert_eq!(held.in_use_by(MemoryOwner::StoreCache), 0);
    assert_eq!(held.in_use_by(MemoryOwner::Dictionaries), 0);
    let error = Database::open_reported(&path, budget).err().unwrap();
    assert!(matches!(error.error, StorageError::Corrupt(_)), "{error}");
    assert_eq!(error.phase, OpenPhase::EngineOpen);
    assert!(error.elapsed.is_some());
    assert!(matches!(error.into_error(), StorageError::Corrupt(_)));
}

#[test]
fn a_check_that_fails_after_recovery_carries_the_native_open_time() {
    let (authority, _, _, _) = released_with_unflushed_data("reopen-after-engine");
    let path = authority.path().unwrap();
    Database::plant_malformed_schema_version_for_test(&path).unwrap();
    let error = Database::open_reported(&path, RecoveryBudget::default())
        .err()
        .unwrap();
    assert_eq!(error.phase, OpenPhase::AfterEngine, "{error}");
    assert!(error.elapsed.is_some());
    // An ordinary open fails the same way, with the same error.
    let ordinary = Database::open(&path).err().unwrap();
    assert_eq!(error.into_error().to_string(), ordinary.to_string());
}
