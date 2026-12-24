//! What losing a write-ahead log costs, by how the store's life ended.
//!
//! A maintenance run that stops on its limit can leave two live logs. A clean close writes what is
//! held in memory to the table files, so no commit is then only in a log: an emptied log loses
//! nothing and a removed one is refused.
//!
//! A process that ends without a close keeps both logs. If the newer one is then removed or
//! emptied, the store opens with no error and without the commits that log held. That is a known
//! gap, recorded so that a change to it is noticed; it is not a promise.

#[cfg(unix)]
mod commit_matrix;

use std::path::{Path, PathBuf};
use std::time::Duration;
use std::{fs, io};

use grax_core::{LabelId, NodeId, PropKeyId, PropMap, Value};
use grax_storage::{
    CloseCause, CloseStep, Database, FaultPlan, MaintenanceEnd, MaintenanceLimits,
    MaintenanceStage, MaintenanceStep, StoppedAt, StorageError,
};
use grax_testkit::TemporaryDatabaseTarget;

/// Commits before the stopped maintenance run, held by the older log.
const OLDER: usize = 5;
/// Commits in all.
const ALL: usize = 8;

/// Every write-ahead log of a store, oldest first, with its bytes. The engine names logs by a
/// rising, zero-padded number.
type Logs = Vec<(String, Vec<u8>)>;

fn logs(path: &Path) -> Logs {
    let mut found: Logs = fs::read_dir(path)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.extension().is_some_and(|e| e == "log"))
        .map(|path| {
            let name = path.file_name().unwrap().to_string_lossy().into_owned();
            (name, fs::read(&path).unwrap())
        })
        .collect();
    found.sort();
    found
}

/// What commit `index` wrote: one label and one property that differ per commit.
fn contents(index: usize) -> (Vec<LabelId>, PropMap) {
    let props = PropMap::from([(PropKeyId(1), Value::Int(100 + index as i64))]);
    (vec![LabelId(1 + index as u32)], props)
}

fn commit(db: &Database, index: usize) -> NodeId {
    let (labels, props) = contents(index);
    db.create_node(labels, props).unwrap()
}

/// Leaves an open store, created with `plan`, holding two live logs: the older with the first
/// [`OLDER`] commits and the newer with the rest. The caller chooses how the store's life ends.
fn write_two_logs(db: &Database, path: &Path, plan: &FaultPlan) -> Vec<NodeId> {
    let mut nodes: Vec<NodeId> = (0..OLDER).map(|i| commit(db, i)).collect();

    // The limit runs out right after the first family's flush, so no other family is flushed and
    // the log holding these commits stays live.
    plan.arm_run_expiry_after_admission(MaintenanceStep::Flush, 0);
    let limits = MaintenanceLimits {
        run_limit: Some(Duration::from_secs(3600)),
        ..MaintenanceLimits::default()
    };
    let report = db.maintain_with(limits).unwrap();
    assert_eq!(
        report.end,
        MaintenanceEnd::Stopped {
            at: StoppedAt {
                pass: 1,
                family: "meta",
                stage: MaintenanceStage::Compaction,
            },
            files_changed: Ok(true),
        }
    );

    let before = logs(path);
    nodes.extend((OLDER..ALL).map(|i| commit(db, i)));
    let after = logs(path);
    assert_eq!(before.len(), 2, "{:?}", names(&before));
    assert_eq!(names(&after), names(&before));
    assert!(after.iter().all(|(_, bytes)| !bytes.is_empty()));
    assert_eq!(after[0], before[0], "the older log is not written again");
    assert!(
        after[1].1.len() > before[1].1.len(),
        "the newer log takes the later commits"
    );
    nodes
}

fn names(logs: &Logs) -> Vec<&str> {
    logs.iter().map(|(name, _)| name.as_str()).collect()
}

fn copy_dir(from: &Path, to: &Path) -> io::Result<()> {
    fs::create_dir_all(to)?;
    for entry in fs::read_dir(from)? {
        let entry = entry?;
        let target = to.join(entry.file_name());
        if entry.file_type()?.is_dir() {
            copy_dir(&entry.path(), &target)?;
        } else {
            fs::copy(entry.path(), target)?;
        }
    }
    Ok(())
}

/// A copy of the store at `from`, verified to hold the same logs.
fn copy_of(from: &Path, tag: &str) -> (TemporaryDatabaseTarget, PathBuf) {
    let target = TemporaryDatabaseTarget::reserve(tag).unwrap();
    let path = target.path().to_path_buf();
    copy_dir(from, &path).unwrap();
    assert_eq!(logs(&path), logs(from));
    (target, path)
}

/// The store at `path` opens and holds exactly the first `commits` commits of `nodes`.
fn assert_opens_with(path: &Path, nodes: &[NodeId], commits: usize) {
    let db = Database::open(path).unwrap();
    assert_eq!(db.commit_seq().unwrap(), commits as u64);
    assert_eq!(db.node_count().unwrap(), commits as u64);
    for (index, &id) in nodes.iter().enumerate() {
        let found = db.node(id).unwrap();
        if index >= commits {
            assert!(found.is_none(), "commit {index} is absent");
            continue;
        }
        let node = found.expect("a kept commit is present");
        let (labels, props) = contents(index);
        // `Value` has no equality; its debug text is exact for these integer values.
        assert_eq!((node.id, node.labels), (id, labels));
        assert_eq!(format!("{:?}", node.props), format!("{props:?}"));
    }
    db.verify_consistency_for_test().unwrap();
    db.close().unwrap();
}

/// The one log of a store, which a flush leaves behind.
fn only_log(path: &Path) -> (String, Vec<u8>) {
    let mut found = logs(path);
    assert_eq!(found.len(), 1, "{:?}", names(&found));
    found.remove(0)
}

#[test]
fn after_a_clean_close_an_emptied_log_loses_nothing_and_a_removed_one_is_refused() {
    let mut source = TemporaryDatabaseTarget::reserve("two-logs-closed").unwrap();
    let plan = FaultPlan::new();
    let db = Database::create_with_fault_plan_for_test(source.path(), plan.clone()).unwrap();
    let nodes = write_two_logs(&db, source.path(), &plan);
    let open = logs(source.path());
    db.close().unwrap();
    let (log, _) = only_log(source.path());
    assert!(
        open.iter().all(|(name, _)| *name != log),
        "the logs that held the commits are gone"
    );

    let (mut whole, path) = copy_of(source.path(), "closed-whole");
    assert_opens_with(&path, &nodes, ALL);
    whole.cleanup().unwrap();

    let (mut emptied, path) = copy_of(source.path(), "closed-log-emptied");
    fs::File::create(path.join(&log)).unwrap();
    assert_opens_with(&path, &nodes, ALL);
    emptied.cleanup().unwrap();

    let (mut removed, path) = copy_of(source.path(), "closed-log-removed");
    fs::remove_file(path.join(&log)).unwrap();
    assert!(logs(&path).is_empty());
    assert_refused_as_corrupt(&path);
    removed.cleanup().unwrap();

    source.cleanup().unwrap();
}

fn assert_refused_as_corrupt(path: &Path) {
    match Database::open(path).err() {
        Some(StorageError::Corrupt(_)) => {}
        other => panic!("expected a refused open, got {other:?}"),
    }
}

/// A close that stops at its flush step keeps both logs, and with them every commit.
#[test]
fn a_close_whose_time_runs_out_before_the_flush_keeps_every_commit() {
    let mut source = TemporaryDatabaseTarget::reserve("two-logs-expired").unwrap();
    let plan = FaultPlan::new();
    let db = Database::create_with_fault_plan_for_test(source.path(), plan.clone()).unwrap();
    let nodes = write_two_logs(&db, source.path(), &plan);
    let open = logs(source.path());
    plan.arm_close_expiry_before(CloseStep::FlushMemtables);
    let error = db.close().expect_err("the limit is spent");
    assert!(matches!(
        error.cause(),
        CloseCause::LimitSpent(CloseStep::FlushMemtables)
    ));
    drop(error.into_database());
    assert_eq!(logs(source.path()), open);
    assert_opens_with(source.path(), &nodes, ALL);
    source.cleanup().unwrap();
}

#[cfg(unix)]
mod without_a_close {
    use super::*;
    use crate::commit_matrix::process::{assert_aborted, spawn_child, terminate_within, BOUND};
    use grax_testkit::TemporaryCleanupAuthority;

    const ENTRY: &str = "without_a_close::two_logs_child_entrypoint";

    #[test]
    fn two_logs_child_entrypoint() {
        let Ok(_) = std::env::var("GRAX_CRASH_SCENARIO") else {
            return;
        };
        let path = PathBuf::from(std::env::var("GRAX_CRASH_DB").expect("GRAX_CRASH_DB"));
        let plan = FaultPlan::new();
        let db = Database::create_with_fault_plan_for_test(&path, plan.clone()).unwrap();
        write_two_logs(&db, &path, &plan);
        std::process::abort();
    }

    #[test]
    fn known_gap_losing_the_newer_log_after_an_abort_drops_its_commits_without_an_error() {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("two-logs").unwrap());
        let source = authority.path().unwrap();
        let running = spawn_child(&authority, ENTRY, "abort");
        let terminated = terminate_within(running, BOUND);
        assert_aborted(terminated.status());
        let _authority = terminated.into_authority();
        // Ids are given out in order, so a second store names the nodes the child made.
        let mut twin = TemporaryDatabaseTarget::reserve("two-logs-twin").unwrap();
        let db = Database::create(twin.path()).unwrap();
        let nodes: Vec<NodeId> = (0..ALL).map(|i| commit(&db, i)).collect();
        drop(db);
        twin.cleanup().unwrap();
        let closed = logs(&source);
        let [(older, older_bytes), (newer, newer_bytes)] = &closed[..] else {
            panic!("two logs: {:?}", names(&closed));
        };

        let (mut whole, path) = copy_of(&source, "two-logs-whole");
        assert_opens_with(&path, &nodes, ALL);
        whole.cleanup().unwrap();

        let (mut removed, path) = copy_of(&source, "two-logs-newer-removed");
        fs::remove_file(path.join(newer)).unwrap();
        assert_eq!(logs(&path), [(older.clone(), older_bytes.clone())]);
        assert_opens_with(&path, &nodes, OLDER);
        removed.cleanup().unwrap();

        let (mut emptied, path) = copy_of(&source, "two-logs-newer-emptied");
        fs::File::create(path.join(newer)).unwrap();
        assert_eq!(
            logs(&path),
            [
                (older.clone(), older_bytes.clone()),
                (newer.clone(), Vec::new())
            ]
        );
        assert_opens_with(&path, &nodes, OLDER);
        emptied.cleanup().unwrap();

        let (mut refused, path) = copy_of(&source, "two-logs-older-removed");
        fs::remove_file(path.join(older)).unwrap();
        assert_eq!(logs(&path), [(newer.clone(), newer_bytes.clone())]);
        assert_refused_as_corrupt(&path);
        refused.cleanup().unwrap();
    }
}
