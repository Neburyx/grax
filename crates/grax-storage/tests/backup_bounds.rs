//! A backup runs alone, waits for the write lane and runs for no longer than its limits say, and
//! a limit that runs out at any step leaves no destination and no staging directory. Platforms
//! with anchored copy only.
#![cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android"))]
#![forbid(unsafe_code)]

mod backup_support;
#[expect(
    dead_code,
    reason = "the backup tests use only part of the contender helpers"
)]
mod contender;

use std::time::{Duration, Instant};

use backup_support::{
    assert_flat, assert_reusable, quiet_source, watch_cleanup, Baseline, Workspace, BOUND,
};
use grax_core::{CancellationToken, Deadline};
use grax_storage::{BackupLimits, BackupProbe, BackupStep, Database, StorageError, WriteLimits};

const STEPS: [BackupStep; 11] = [
    BackupStep::Entry,
    BackupStep::Admitted,
    BackupStep::LaneHeld,
    BackupStep::Preflighted,
    BackupStep::Allocated,
    BackupStep::BeforeEngine,
    BackupStep::EngineReturned,
    BackupStep::Inspect,
    BackupStep::MoveUp,
    BackupStep::Flush,
    BackupStep::Publish,
];

fn limits(lane_wait: Duration, time_limit: Duration) -> BackupLimits {
    BackupLimits {
        lane_wait,
        time_limit,
    }
}

/// The common checks after a refused call, and the original absent destination taking a
/// create and a backup.
fn assert_free(baseline: Baseline, database: &Database, work: &Workspace, destination: &str) {
    baseline.assert_untouched(database, work);
    assert_reusable(database, &work.path(destination));
}

#[test]
fn a_second_backup_is_busy_while_the_first_waits_for_the_lane() {
    let work = Workspace::new("backup-claim");
    let database = quiet_source(&work.path("source"));
    let baseline = Baseline::capture(&database);
    let held = database.begin_write().unwrap();
    std::thread::scope(|scope| {
        let first = scope.spawn(|| database.backup(work.path("first")));
        let give_up = Instant::now() + Duration::from_secs(10);
        while database.write_gate_waiters().foreground == 0 {
            assert!(Instant::now() < give_up, "the first backup never queued");
            std::thread::sleep(Duration::from_millis(5));
        }
        let error = database.backup(work.path("second")).unwrap_err();
        assert!(matches!(error, StorageError::Busy { .. }), "{error}");
        drop(held);
        first.join().unwrap().unwrap();
    });
    assert_eq!(work.names(), ["first", "source"]);
    assert_free(baseline, &database, &work, "second");
}

#[test]
fn a_lane_wait_that_runs_out_refuses_and_releases_everything() {
    let work = Workspace::new("backup-lane-wait");
    let database = quiet_source(&work.path("source"));
    let baseline = Baseline::capture(&database);
    let held = database.begin_write().unwrap();
    let error = database
        .backup_with(
            work.path("backup"),
            limits(Duration::from_millis(50), Duration::from_secs(60)),
        )
        .unwrap_err();
    assert!(matches!(error, StorageError::DeadlineExceeded), "{error}");
    assert_eq!(work.names(), ["source"]);
    drop(held);
    assert_free(baseline, &database, &work, "backup");
}

#[test]
fn a_full_foreground_queue_refuses_with_busy_and_creates_nothing() {
    let work = Workspace::new("backup-queue-full");
    let source = work.path("source");
    drop(quiet_source(&source));
    let database = Database::open_with_limits(
        &source,
        WriteLimits {
            max_write_waiters: 1,
            ..Default::default()
        },
    )
    .unwrap();
    let baseline = Baseline::capture(&database);
    let held = database.begin_write().unwrap();
    std::thread::scope(|scope| {
        let queued = scope.spawn(|| {
            let cancel = CancellationToken::new();
            drop(database.begin_write_controlled(&cancel, Some(Deadline::after(BOUND))))
        });
        let give_up = Instant::now() + BOUND;
        while database.write_gate_waiters().foreground == 0 {
            assert!(Instant::now() < give_up, "the writer never queued");
            std::thread::sleep(Duration::from_millis(5));
        }
        let error = database.backup(work.path("backup")).unwrap_err();
        assert!(matches!(error, StorageError::Busy { .. }), "{error}");
        assert_eq!(work.names(), ["source"]);
        drop(held);
        queued.join().unwrap();
    });
    assert_free(baseline, &database, &work, "backup");
}

#[test]
fn zero_and_oversized_limits_are_refused_before_anything_is_created() {
    let work = Workspace::new("backup-limits");
    let database = quiet_source(&work.path("source"));
    let minute = Duration::from_secs(60);
    for (given, oversized) in [
        (limits(Duration::ZERO, minute), false),
        (limits(minute, Duration::ZERO), false),
        (limits(Duration::MAX, minute), true),
        (limits(minute, Duration::MAX), true),
    ] {
        let baseline = Baseline::capture(&database);
        let error = database
            .backup_with(work.path("backup"), given)
            .unwrap_err();
        match oversized {
            false => assert!(matches!(error, StorageError::DeadlineExceeded), "{error}"),
            true => assert!(matches!(error, StorageError::Io(_)), "{error}"),
        }
        assert_eq!(work.names(), ["source"]);
        assert_free(baseline, &database, &work, "backup");
    }
}

#[test]
fn expiry_at_each_boundary_leaves_no_destination_and_no_staging() {
    let work = Workspace::new("backup-expiry");
    let database = quiet_source(&work.path("source"));
    let mut whole = BackupProbe::default();
    database
        .backup_probed(work.path("whole"), BackupLimits::default(), &mut whole)
        .unwrap();
    assert_eq!(whole.reached, STEPS);
    assert_eq!(whole.engine_calls, 1);
    for (index, step) in STEPS.into_iter().enumerate() {
        let baseline = Baseline::capture(&database);
        let mut probe = BackupProbe {
            expire_at: Some(step),
            ..Default::default()
        };
        let cleanups = watch_cleanup(&mut probe);
        let error = database
            .backup_probed(work.path("backup"), BackupLimits::default(), &mut probe)
            .unwrap_err();
        assert!(
            matches!(error, StorageError::DeadlineExceeded),
            "{step:?}: {error}"
        );
        assert_eq!(probe.reached, STEPS[..=index], "{step:?}");
        let engine_reached = step as usize > BackupStep::BeforeEngine as usize;
        assert_eq!(probe.engine_calls, u64::from(engine_reached), "{step:?}");
        assert_eq!(work.names(), ["source", "whole"], "{step:?}");
        assert_flat(&cleanups, &format!("{step:?}"));
        // A cleanup ran at every step from the staging directory's creation on.
        let staged = step as usize >= BackupStep::Allocated as usize;
        assert_eq!(!cleanups.lock().unwrap().is_empty(), staged, "{step:?}");
        assert_free(baseline, &database, &work, "backup");
    }
    database.backup(work.path("backup")).unwrap();
}

#[test]
fn a_deadline_that_passes_after_publication_does_not_undo_it() {
    let work = Workspace::new("backup-after-publish");
    let database = quiet_source(&work.path("source"));
    let baseline = Baseline::capture(&database);
    let mut probe = BackupProbe {
        expire_after_publish: true,
        ..Default::default()
    };
    let report = database
        .backup_probed(work.path("backup"), BackupLimits::default(), &mut probe)
        .unwrap();
    assert!(probe.expired);
    assert_eq!(probe.reached.last(), Some(&BackupStep::Publish));
    assert_eq!(
        Database::open(work.path("backup"))
            .unwrap()
            .commit_seq()
            .unwrap(),
        report.commit_seq
    );
    assert_eq!(work.names(), ["backup", "source"]);
    baseline.assert_untouched(&database, &work);
}

#[test]
fn a_backup_is_refused_at_the_read_cap_before_anything_is_created() {
    let work = Workspace::new("backup-read-cap");
    let source = work.path("source");
    drop(quiet_source(&source));
    let database = Database::open_with_limits(
        &source,
        WriteLimits {
            max_open_read_txns: 2,
            ..Default::default()
        },
    )
    .unwrap();
    let baseline = Baseline::capture(&database);
    let held = database.snapshot_read().unwrap();
    let error = database.backup(work.path("backup")).unwrap_err();
    assert!(matches!(error, StorageError::Busy { .. }), "{error}");
    assert_eq!(database.open_read_txn_count(), 2);
    assert_eq!(work.names(), ["source"]);
    drop(held);
    assert_free(baseline, &database, &work, "backup");
}
