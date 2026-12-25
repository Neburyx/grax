//! A close that fails before its last step returns the handle usable with the path still held, and
//! a retry closes. Failures are injected at each step: a log sync that fails, a wait that times out
//! or fails otherwise, a limit that is spent at each check, and a panic at each engine step.
#![cfg(unix)]

mod close_support;
mod commit_matrix;

use close_support::{close_with_within_bound, close_within_bound, refused, vector, OWNERS};
use commit_matrix::Rows;
use grax_core::PropMap;
use grax_storage::{
    CloseCause, CloseError, CloseFaultPoint, CloseLimits, CloseStep, Database, FaultPlan,
    FaultStatusKind, StorageError,
};
use grax_testkit::TemporaryDatabaseTarget;
use std::sync::mpsc;
use std::thread;
use std::time::Duration;

/// Every family's rows and the commit sequence: what a failed close must leave as it was.
type State = (Rows, u64);

fn state(db: &Database) -> State {
    (db.store_rows_for_test().unwrap(), db.commit_seq().unwrap())
}

/// A database with three nodes, a plan that is still unarmed, and the state before any fault.
fn armed(tag: &str) -> (TemporaryDatabaseTarget, Database, FaultPlan, State) {
    let target = TemporaryDatabaseTarget::reserve(tag).unwrap();
    let plan = FaultPlan::new();
    let db = Database::create_with_fault_plan_for_test(target.path(), plan.clone()).unwrap();
    for _ in 0..3 {
        db.create_node(vec![], PropMap::new()).unwrap();
    }
    let before = state(&db);
    (target, db, plan, before)
}

/// The failed close kept everything: the path is still held, and the handle reads what it did.
fn retained(target: &TemporaryDatabaseTarget, error: CloseError, before: &State) -> Database {
    assert!(error.limit() >= Duration::from_secs(1));
    let _ = error.elapsed();
    assert!(
        matches!(
            Database::open(target.path()),
            Err(StorageError::DatabaseBusy { .. })
        ),
        "the path is still held"
    );
    let db = error.into_database();
    assert_eq!(&state(&db), before, "the refusal changed nothing");
    db
}

/// Closes for real and shows the governor at zero and the path free.
fn closes_and_frees(target: &mut TemporaryDatabaseTarget, db: Database, before: &State) {
    let governor = db.governor().clone();
    close_within_bound(db).unwrap();
    assert_eq!(vector(&governor), (0, vec![0; OWNERS.len()]));
    let reopened = Database::open(target.path()).unwrap();
    assert_eq!(&state(&reopened), before, "the reopen shows the same store");
    drop(reopened);
    target.cleanup().unwrap();
}

#[test]
fn a_failed_flush_request_is_reported_and_the_commits_are_kept() {
    let (mut target, db, plan, before) = armed("close-flush-failure");
    plan.arm_close_flush_failure();
    let error = refused(close_within_bound(db));
    assert!(matches!(
        error.cause(),
        CloseCause::Storage {
            step: CloseStep::FlushMemtables,
            ..
        }
    ));
    assert!(
        error
            .to_string()
            .ends_with("; commits not yet in table files stay in the synced write-ahead log"),
        "{error}"
    );
    // Dropping the handle releases the path, and the log still holds what was not flushed.
    drop(error.into_database());
    let db = Database::open(target.path()).unwrap();
    assert_eq!(state(&db), before);
    closes_and_frees(&mut target, db, &before);
}

#[test]
fn a_failed_log_sync_returns_the_handle_and_a_retry_closes() {
    let (mut target, db, plan, before) = armed("close-sync-failure");
    plan.arm_close_sync_failure();
    let error = refused(close_within_bound(db));
    assert!(matches!(
        error.cause(),
        CloseCause::Storage {
            step: CloseStep::SyncLog,
            error: StorageError::Io(_)
        }
    ));
    let db = retained(&target, error, &before);
    closes_and_frees(&mut target, db, &before);
}

#[test]
fn a_wait_that_times_out_is_a_spent_limit_and_any_other_status_is_the_steps_error() {
    let (mut target, db, plan, before) = armed("close-wait-status");
    plan.arm_close_wait_status(FaultStatusKind::TimedOut);
    let error = refused(close_within_bound(db));
    assert!(matches!(
        error.cause(),
        CloseCause::LimitSpent(CloseStep::WaitBackground)
    ));
    let db = retained(&target, error, &before);
    assert!(db.write_refusal().is_none(), "a timeout records nothing");

    plan.arm_close_wait_status(FaultStatusKind::Io);
    let error = refused(close_within_bound(db));
    assert!(matches!(
        error.cause(),
        CloseCause::Storage {
            step: CloseStep::WaitBackground,
            error: StorageError::BackgroundFailure(_)
        }
    ));
    let db = retained(&target, error, &before);
    assert!(refuses_writes_for(&db, |cause| matches!(
        cause,
        StorageError::BackgroundFailure(_)
    )));

    plan.arm_close_wait_status(FaultStatusKind::Corruption);
    let error = refused(close_within_bound(db));
    assert!(matches!(
        error.cause(),
        CloseCause::Storage {
            step: CloseStep::WaitBackground,
            error: StorageError::Corrupt(_)
        }
    ));
    let db = retained(&target, error, &before);
    assert!(refuses_writes_for(&db, |cause| matches!(
        cause,
        StorageError::Corrupt(_)
    )));
    closes_and_frees(&mut target, db, &before);
}

fn refuses_writes_for(db: &Database, expected: fn(&StorageError) -> bool) -> bool {
    matches!(db.write_refusal(), Some(StorageError::WriteRefused { cause }) if expected(&cause))
}

#[test]
fn a_limit_spent_at_any_check_returns_the_handle_and_the_next_close_goes_on() {
    let (mut target, mut db, plan, before) = armed("close-expiry");
    for step in [
        CloseStep::Entry,
        CloseStep::SyncLog,
        CloseStep::FlushMemtables,
        CloseStep::WaitBackground,
        CloseStep::DiskHeadroom,
        CloseStep::BeforeTeardown,
    ] {
        plan.arm_close_expiry_before(step);
        let error = refused(close_within_bound(db));
        match error.cause() {
            CloseCause::LimitSpent(spent) => assert_eq!(*spent, step),
            other => panic!("{step:?}: {other:?}"),
        }
        db = retained(&target, error, &before);
    }
    closes_and_frees(&mut target, db, &before);
}

#[test]
fn a_panic_at_each_engine_step_releases_the_path_and_the_governor_once() {
    for point in [
        CloseFaultPoint::SyncLog,
        CloseFaultPoint::FlushMemtables,
        CloseFaultPoint::WaitBackground,
    ] {
        let (mut target, db, plan, before) = armed("close-panic");
        let governor = db.governor().clone();
        plan.arm_close_panic(point);
        let (sender, receiver) = mpsc::channel();
        let worker = thread::spawn(move || {
            let _ = sender.send(db.close().is_ok());
        });
        // The worker unwinds without answering, so the channel is closed when it ends.
        assert_eq!(
            receiver.recv_timeout(Duration::from_secs(60)),
            Err(mpsc::RecvTimeoutError::Disconnected),
            "{point:?}"
        );
        let payload = worker.join().expect_err("the close panicked");
        let said = payload.downcast_ref::<&str>().copied().unwrap_or_default();
        let at = match point {
            CloseFaultPoint::SyncLog => "log sync",
            CloseFaultPoint::FlushMemtables => "flush request",
            CloseFaultPoint::WaitBackground => "wait",
        };
        assert!(said.contains(at), "{point:?}: {said}");
        assert_eq!(vector(&governor), (0, vec![0; OWNERS.len()]), "{point:?}");
        let reopened = Database::open(target.path()).unwrap();
        assert_eq!(state(&reopened), before, "{point:?}");
        drop(reopened);
        target.cleanup().unwrap();
    }
}

/// Every table file number the store's next flush can use, as paths not yet taken.
fn next_table_files(path: &std::path::Path) -> Vec<std::path::PathBuf> {
    let newest = std::fs::read_dir(path)
        .unwrap()
        .filter_map(|entry| {
            let name = entry.unwrap().file_name().into_string().unwrap();
            // The engine's numbered files; its old information logs end in a time stamp.
            let number = name
                .strip_suffix(".sst")
                .or_else(|| name.strip_suffix(".log"))
                .or_else(|| name.strip_prefix("MANIFEST-"))
                .or_else(|| name.strip_prefix("OPTIONS-"))?;
            number.parse::<u64>().ok()
        })
        .max()
        .unwrap();
    (newest + 1..=newest + 40)
        .map(|number| path.join(format!("{number:06}.sst")))
        .collect()
}

/// The engine accepts the flush and then cannot write it: directories stand where its table files
/// would go, which stops a privileged user too.
#[test]
fn a_flush_that_fails_after_it_was_accepted_is_reported_by_the_wait() {
    let (mut target, db, _plan, before) = armed("close-flush-job-failure");
    db.settle_background_work_for_test().unwrap();
    let blocked = next_table_files(target.path());
    for file in &blocked {
        std::fs::create_dir(file).unwrap();
    }
    let error = refused(close_within_bound(db));
    assert!(
        matches!(
            error.cause(),
            CloseCause::Storage {
                step: CloseStep::WaitBackground,
                ..
            }
        ),
        "{error}"
    );
    assert!(error.to_string().contains("flush or compaction"), "{error}");
    drop(error.into_database());
    for file in &blocked {
        std::fs::remove_dir(file).unwrap();
    }
    let db = Database::open(target.path()).unwrap();
    assert_eq!(state(&db), before);
    closes_and_frees(&mut target, db, &before);
}

/// Opens a pipe for both ends and takes its name away. `None` if the engine removed it first.
fn release(pipe: &std::path::Path) -> Option<std::fs::File> {
    let gone = |error: std::io::Error| {
        assert_eq!(error.kind(), std::io::ErrorKind::NotFound, "{error}");
    };
    let held = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(pipe)
        .map_err(gone)
        .ok();
    let _ = std::fs::remove_file(pipe).map_err(gone);
    held
}

/// The engine accepts the flush and its write does not return: its table files are pipes that
/// nothing reads until the close has given up.
#[test]
fn a_flush_that_runs_past_the_limit_is_a_spent_limit_at_the_wait() {
    let (mut target, db, _plan, before) = armed("close-flush-job-slow");
    db.settle_background_work_for_test().unwrap();
    let pipes = next_table_files(target.path());
    let made = std::process::Command::new("mkfifo")
        .args(&pipes)
        .status()
        .unwrap();
    assert!(made.success());
    let limits = CloseLimits {
        time_limit: Duration::from_secs(2),
    };
    let error = refused(close_with_within_bound(db, limits));
    assert!(
        matches!(
            error.cause(),
            CloseCause::LimitSpent(CloseStep::WaitBackground)
        ),
        "{error}"
    );
    // Holding each pipe open lets the blocked write go on, and taking its name away makes the
    // engine's later read of the file fail, so the job ends.
    let held: Vec<_> = pipes.iter().filter_map(|pipe| release(pipe)).collect();
    drop(error.into_database());
    drop(held);
    let db = Database::open(target.path()).unwrap();
    assert_eq!(state(&db), before);
    closes_and_frees(&mut target, db, &before);
}

const STUCK_ENTRY: &str = "a_stuck_close_child_entrypoint";
const STUCK_DB: &str = "GRAX_STUCK_CLOSE_DB";

/// Commits three nodes, closes with a flush that cannot finish, says what it committed, then
/// destroys the handle, which does not return.
#[test]
fn a_stuck_close_child_entrypoint() {
    let Ok(path) = std::env::var(STUCK_DB) else {
        return;
    };
    let path = std::path::PathBuf::from(path);
    let db = Database::create(&path).unwrap();
    let nodes: Vec<String> = (0..3)
        .map(|_| {
            db.create_node(vec![], PropMap::new())
                .unwrap()
                .0
                .to_string()
        })
        .collect();
    db.settle_background_work_for_test().unwrap();
    let made = std::process::Command::new("mkfifo")
        .args(next_table_files(&path))
        .status()
        .unwrap();
    assert!(made.success());
    let limits = CloseLimits {
        time_limit: Duration::from_secs(2),
    };
    let error = refused(db.close_with(limits));
    assert!(matches!(
        error.cause(),
        CloseCause::LimitSpent(CloseStep::WaitBackground)
    ));
    let said = path.with_extension("said");
    std::fs::write(path.with_extension("saying"), nodes.join(" ")).unwrap();
    std::fs::rename(path.with_extension("saying"), said).unwrap();
    drop(error.into_database());
}

/// A process stuck destroying the handle of a close that ran out of time loses nothing when it is
/// killed.
#[test]
fn killing_a_process_stuck_after_a_timed_out_close_keeps_every_commit() {
    let mut target = TemporaryDatabaseTarget::reserve("close-stuck-killed").unwrap();
    let said = target.path().with_extension("said");
    let mut child = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", STUCK_ENTRY, "--nocapture"])
        .env(STUCK_DB, target.path())
        .spawn()
        .unwrap();
    let began = std::time::Instant::now();
    while !said.exists() && began.elapsed() < Duration::from_secs(60) {
        assert!(child.try_wait().unwrap().is_none(), "the child ended early");
        thread::sleep(Duration::from_millis(50));
    }
    // Time enough for the drop to return, if it were going to.
    thread::sleep(Duration::from_secs(1));
    let still_running = child.try_wait().unwrap().is_none();
    child.kill().unwrap();
    child.wait().unwrap();
    assert!(still_running, "the handle's destruction is held up");
    let nodes = std::fs::read_to_string(&said).unwrap();
    std::fs::remove_file(said).unwrap();
    for entry in std::fs::read_dir(target.path()).unwrap() {
        let entry = entry.unwrap();
        if std::os::unix::fs::FileTypeExt::is_fifo(&entry.file_type().unwrap()) {
            std::fs::remove_file(entry.path()).unwrap();
        }
    }
    let db = Database::open(target.path()).unwrap();
    for id in nodes.split(' ') {
        let id = grax_core::NodeId(id.parse().unwrap());
        assert!(db.node(id).unwrap().is_some(), "{id:?}");
    }
    drop(db);
    target.cleanup().unwrap();
}
