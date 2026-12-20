//! A commit that queues behind the write lane while a backup holds it is not in the backup: the
//! backup is the store at the cut, whatever commits while the checkpoint is being finished.
//! Platforms with anchored copy only.
#![cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android"))]
#![forbid(unsafe_code)]

mod backup_support;
#[expect(
    dead_code,
    reason = "the backup tests use only part of the contender helpers"
)]
mod contender;

use std::collections::BTreeMap;
use std::sync::mpsc::{channel, Receiver};
use std::time::{Duration, Instant};

use backup_support::{
    commit_batch, meta, quiet_source, replay_rows, rows_without_identity, Workspace,
};
use grax_core::{CancellationToken, Deadline, PropKeyId, Value};
use grax_storage::tables::M_COMMIT_SEQ;
use grax_storage::{BackupLimits, BackupProbe, BackupStep, Database, StepHook};

const ROWS: usize = 3;
const WAIT: Duration = Duration::from_secs(30);

fn wait_for(received: &Receiver<()>, what: &str) {
    received
        .recv_timeout(WAIT)
        .unwrap_or_else(|_| panic!("{what} never happened"));
}

#[test]
fn a_commit_queued_behind_the_cut_is_not_in_the_backup() {
    let work = Workspace::new("backup-concurrent");
    let (source, backup) = (work.path("source"), work.path("backup"));
    let database = quiet_source(&source);
    let s1 = commit_batch(&database, "m1", ROWS);

    let (held_tx, held) = channel();
    let (go_held, resume_held) = channel::<()>();
    let (released_tx, released) = channel();
    let (go_released, resume_released) = channel::<()>();
    let mut probe = BackupProbe {
        at_step: Some(StepHook::new(move |step| match step {
            BackupStep::LaneHeld => {
                held_tx.send(()).unwrap();
                wait_for(&resume_held, "the writer queueing");
            }
            BackupStep::LaneReleased => {
                released_tx.send(()).unwrap();
                wait_for(&resume_released, "the writer committing");
            }
            _ => {}
        })),
        ..Default::default()
    };

    let (report, s2) = std::thread::scope(|scope| {
        let backing =
            scope.spawn(|| database.backup_probed(&backup, BackupLimits::default(), &mut probe));
        wait_for(&held, "the lane being held");
        // Admitted by a controlled write with a deadline, and reported through a channel, so
        // no wait on it is unbounded.
        let (done_tx, done) = channel();
        let shared = &database;
        let writer = scope.spawn(move || {
            let write = shared
                .begin_write_controlled(&CancellationToken::new(), Some(Deadline::after(WAIT)))
                .unwrap();
            for row in 0..ROWS {
                let text = Value::Str(format!("w2-{row}"));
                write
                    .create_node(vec![], BTreeMap::from([(PropKeyId(1), text)]))
                    .unwrap();
            }
            done_tx.send(write.commit().unwrap()).unwrap();
        });
        let give_up = Instant::now() + Duration::from_secs(10);
        while database.write_gate_waiters().foreground == 0 {
            assert!(Instant::now() < give_up, "the writer never queued");
            std::thread::sleep(Duration::from_millis(2));
        }
        go_held.send(()).unwrap();
        wait_for(&released, "the lane being released");
        // The writer can commit only now, and the backup is parked until it has.
        let s2 = done.recv_timeout(WAIT).expect("the writer never committed");
        writer.join().unwrap();
        go_released.send(()).unwrap();
        (backing.join().unwrap().unwrap(), s2)
    });
    let s3 = commit_batch(&database, "late", ROWS);

    assert!(s1 < s2 && s2 < s3, "{s1} {s2} {s3}");
    assert_eq!(report.commit_seq, s1);
    assert_eq!(probe.engine_calls, 1);
    assert_eq!(report.database_id, database.database_id());

    let reopened = Database::open(&backup).unwrap();
    assert_eq!(reopened.database_id(), database.database_id());
    assert_eq!(reopened.commit_seq().unwrap(), s1);
    let rows = rows_without_identity(&reopened);
    assert_eq!(meta(&rows, M_COMMIT_SEQ), s1.to_be_bytes());
    assert_eq!(rows, replay_rows(&work.path("oracle-cut"), &[("m1", ROWS)]));
    reopened.verify_consistency_for_test().unwrap();

    let everything = [("m1", ROWS), ("w2", ROWS), ("late", ROWS)];
    assert_eq!(
        rows_without_identity(&database),
        replay_rows(&work.path("oracle-all"), &everything)
    );
}
