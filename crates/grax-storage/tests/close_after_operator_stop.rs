//! A close after a cancelled compaction, a cancelled backup or a seal for shutdown writes what is
//! held in memory to the table files: with every write-ahead log emptied afterwards, the next open
//! still holds every commit.
#![cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android"))]
#![forbid(unsafe_code)]

use std::path::Path;
use std::time::Duration;
use std::{fs, thread};

use grax_core::{CancellationToken, LabelId, NodeId, PropMap};
use grax_storage::{
    BackupLimits, BackupProbe, BackupStep, CloseCause, CloseLimits, Database, FaultPlan,
    MaintenanceEnd, MaintenanceError, MaintenanceLimits, MaintenancePoint, StepHook, StorageError,
};
use grax_testkit::TemporaryDatabaseTarget;

/// Far above any wait these tests should take.
const WITHIN: Duration = Duration::from_secs(10);

fn create(tag: &str) -> (TemporaryDatabaseTarget, Database, FaultPlan) {
    let target = TemporaryDatabaseTarget::reserve(tag).unwrap();
    let plan = FaultPlan::new();
    let db = Database::create_with_fault_plan_for_test(target.path(), plan.clone()).unwrap();
    (target, db, plan)
}

fn commit(db: &Database, nodes: &mut Vec<NodeId>) {
    for _ in 0..3 {
        let label = LabelId(1 + nodes.len() as u32);
        nodes.push(db.create_node(vec![label], PropMap::new()).unwrap());
    }
}

/// Closes the database, empties every log and opens it again: only the table files can still hold
/// the commits.
fn close_and_find_all(mut target: TemporaryDatabaseTarget, db: Database, nodes: &[NodeId]) {
    db.close_with(CloseLimits::default())
        .unwrap_or_else(|refused| panic!("{refused}"));
    empty_logs(target.path());
    let db = Database::open(target.path()).unwrap();
    assert_eq!(db.commit_seq().unwrap(), nodes.len() as u64);
    assert_eq!(db.node_count().unwrap(), nodes.len() as u64);
    for &id in nodes {
        assert!(db.node(id).unwrap().is_some(), "{id:?}");
    }
    db.verify_consistency_for_test().unwrap();
    db.close().unwrap();
    target.cleanup().unwrap();
}

fn empty_logs(path: &Path) {
    let logs: Vec<_> = fs::read_dir(path)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.extension().is_some_and(|e| e == "log"))
        .collect();
    assert!(!logs.is_empty());
    for log in logs {
        fs::File::create(log).unwrap();
    }
}

#[test]
fn a_close_after_a_compaction_cancelled_before_it_began_flushes() {
    let (target, db, _plan) = create("close-after-unbegun-run");
    let mut nodes = Vec::new();
    commit(&db, &mut nodes);
    let token = CancellationToken::new();
    token.cancel();
    let cancelled = db.maintain_with_cancel(MaintenanceLimits::default(), &token);
    assert!(
        matches!(
            cancelled,
            Err(MaintenanceError::Storage(StorageError::Cancelled))
        ),
        "{cancelled:?}"
    );
    close_and_find_all(target, db, &nodes);
}

#[test]
fn a_close_after_a_compaction_cancelled_between_steps_flushes() {
    let (target, db, plan) = create("close-after-stopped-run");
    let mut nodes = Vec::new();
    commit(&db, &mut nodes);
    thread::scope(|scope| {
        let hold = plan.arm_maintenance_pause(MaintenancePoint::BetweenSteps);
        let token = CancellationToken::new();
        let (run_db, stop) = (&db, token.clone());
        let run =
            scope.spawn(move || run_db.maintain_with_cancel(MaintenanceLimits::default(), &stop));
        assert!(hold.wait_until_paused(WITHIN));
        token.cancel();
        hold.release();
        let report = run.join().unwrap().unwrap();
        assert!(
            matches!(report.end, MaintenanceEnd::Stopped { .. }),
            "{report:?}"
        );
    });
    // The stopped run flushed some of what it found; these are only in memory and the log.
    commit(&db, &mut nodes);
    close_and_find_all(target, db, &nodes);
}

#[test]
fn a_close_after_a_cancelled_backup_flushes() {
    for cancel_at in [BackupStep::Allocated, BackupStep::Publish] {
        let (target, db, _plan) = create("close-after-backup");
        let mut nodes = Vec::new();
        commit(&db, &mut nodes);
        let token = CancellationToken::new();
        let stop = token.clone();
        let mut probe = BackupProbe {
            at_step: Some(StepHook::new(move |reached| {
                if reached == cancel_at {
                    stop.cancel();
                }
            })),
            ..Default::default()
        };
        let destination = target.path().with_extension("backup");
        let cancelled =
            db.backup_probed_with_cancel(&destination, BackupLimits::default(), &mut probe, &token);
        assert!(
            matches!(cancelled, Err(StorageError::Cancelled)),
            "{cancel_at:?}: {cancelled:?}"
        );
        assert!(!destination.exists());
        // A backup that got as far as its checkpoint may have flushed; these it cannot have.
        commit(&db, &mut nodes);
        close_and_find_all(target, db, &nodes);
    }
}

/// A seal ends no read a caller holds, so the close is refused until it ends.
#[test]
fn a_sealed_database_with_an_open_read_refuses_close_and_flushes_once_it_ends() {
    let (target, db, _plan) = create("close-sealed-read-open");
    let mut nodes = Vec::new();
    commit(&db, &mut nodes);
    db.seal_for_shutdown();
    let read = db.snapshot_read().unwrap();
    let table_files = count_table_files(target.path());
    let refused = db
        .close_with(CloseLimits::default())
        .expect_err("closed under an open read");
    assert!(
        matches!(refused.cause(), CloseCause::Refused(_)),
        "{refused}"
    );
    // A refused close changes nothing.
    assert_eq!(count_table_files(target.path()), table_files);
    let db = refused.into_database();
    drop(read);
    close_and_find_all(target, db, &nodes);
}

fn count_table_files(path: &Path) -> usize {
    fs::read_dir(path)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.extension().is_some_and(|e| e == "sst"))
        .count()
}

/// A sealed run keeps new reads refused after it ends. That holds nothing, so the close goes on.
#[test]
fn a_sealed_database_with_reads_kept_closed_closes_and_flushes() {
    let (target, db, plan) = create("close-sealed-reads-closed");
    let mut nodes = Vec::new();
    commit(&db, &mut nodes);
    thread::scope(|scope| {
        let hold = plan.arm_maintenance_pause(MaintenancePoint::InRun);
        let run_db = &db;
        let run = scope.spawn(move || run_db.maintain_with(MaintenanceLimits::default()));
        assert!(hold.wait_until_paused(WITHIN));
        db.seal_for_shutdown();
        hold.release();
        run.join().unwrap().unwrap();
    });
    // The run wrote the earlier commits to table files; these are only in memory and the log.
    commit(&db, &mut nodes);
    assert!(db.reads_held_by_maintenance());
    assert!(db.snapshot_read().map(drop).is_err());
    close_and_find_all(target, db, &nodes);
}
