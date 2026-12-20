//! A backup and a maintenance run both take the foreground write lane, so they never overlap: the
//! one that arrives second queues behind the first. The backup reads its cut while it holds the
//! lane, where maintenance never has reads closed, and the backup itself never closes reads.
//! Platforms with anchored copy only.
#![cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android"))]
#![forbid(unsafe_code)]

mod backup_support;
#[expect(
    dead_code,
    reason = "the backup tests use only part of the contender helpers"
)]
mod contender;

use std::sync::mpsc::{channel, Receiver};
use std::time::{Duration, Instant};

use backup_support::{commit_batch, Workspace};
use grax_storage::{
    BackupLimits, BackupProbe, BackupStep, Database, FaultPlan, MaintenancePoint, StepHook,
    StorageError,
};

const WAIT: Duration = Duration::from_secs(30);

fn source(work: &Workspace, plan: &FaultPlan) -> (Database, u64) {
    let database =
        Database::create_with_fault_plan_for_test(work.path("source"), plan.clone()).unwrap();
    let seq = commit_batch(&database, "rows", 3);
    (database, seq)
}

fn wait_for_queue(database: &Database, what: &str) {
    let give_up = Instant::now() + WAIT;
    while database.write_gate_waiters().foreground != 1 {
        assert!(Instant::now() < give_up, "{what}");
        std::thread::sleep(Duration::from_millis(2));
    }
}

fn reads_refused(database: &Database) -> bool {
    matches!(database.commit_seq(), Err(StorageError::Busy { .. }))
}

#[test]
fn a_backup_arriving_during_maintenance_queues_and_its_cut_read_is_not_refused() {
    let work = Workspace::new("backup-after-maintenance");
    let plan = FaultPlan::new();
    let (database, s1) = source(&work, &plan);
    let backup = work.path("backup");

    let pause = plan.arm_maintenance_pause(MaintenancePoint::InRun);
    let report = std::thread::scope(|scope| {
        let maintaining = scope.spawn(|| database.maintain());
        assert!(pause.wait_until_paused(WAIT), "maintenance never ran");
        assert!(reads_refused(&database));

        let backing = scope.spawn(|| database.backup(&backup));
        wait_for_queue(&database, "the backup never queued behind maintenance");
        assert!(!backing.is_finished());
        assert!(reads_refused(&database));

        pause.release();
        maintaining.join().unwrap().unwrap();
        backing.join().unwrap().unwrap()
    });

    assert_eq!(report.commit_seq, s1);
    assert_eq!(database.commit_seq().unwrap(), s1);
    let reopened = Database::open(&backup).unwrap();
    assert_eq!(reopened.commit_seq().unwrap(), s1);
    work.assert_lane_free(&database);
}

#[test]
fn maintenance_arriving_during_a_backup_queues_and_reads_stay_open() {
    let work = Workspace::new("maintenance-after-backup");
    let plan = FaultPlan::new();
    let (database, s1) = source(&work, &plan);
    let backup = work.path("backup");

    let (held_tx, held) = channel();
    let (go, resume) = channel::<()>();
    let mut probe = BackupProbe {
        at_step: Some(StepHook::new(move |step| {
            if step == BackupStep::LaneHeld {
                held_tx.send(()).unwrap();
                wait_for(&resume, "the maintenance run queueing");
            }
        })),
        ..Default::default()
    };

    let report = std::thread::scope(|scope| {
        let backing =
            scope.spawn(|| database.backup_probed(&backup, BackupLimits::default(), &mut probe));
        wait_for(&held, "the lane being held");
        // The backup closes no reads: they work while it holds the lane.
        assert_eq!(database.commit_seq().unwrap(), s1);
        drop(database.snapshot_read().unwrap());

        let maintaining = scope.spawn(|| database.maintain());
        wait_for_queue(&database, "maintenance never queued behind the backup");
        assert!(!maintaining.is_finished());
        assert_eq!(database.commit_seq().unwrap(), s1);

        go.send(()).unwrap();
        let report = backing.join().unwrap().unwrap();
        maintaining.join().unwrap().unwrap();
        report
    });

    assert_eq!(report.commit_seq, s1);
    assert_eq!(probe.engine_calls, 1);
    assert!(!reads_refused(&database));
    assert_eq!(Database::open(&backup).unwrap().commit_seq().unwrap(), s1);
    work.assert_lane_free(&database);
}

fn wait_for(received: &Receiver<()>, what: &str) {
    received
        .recv_timeout(WAIT)
        .unwrap_or_else(|_| panic!("{what} never happened"));
}
