//! Whether a store takes writes and can be read, as its two checks find it.

mod maintenance_support;

use std::{path::Path, process::Command};

use grax_core::{LabelId, NodeId, PropKeyId, PropMap, RelTypeId, Value};
use grax_storage::{
    Database, FaultPlan, FaultSite, FaultStatusKind, StorageError, StorageHealthState,
    StoreReadCheck, StoreWriteCheck, TraversalScanProduct,
};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use maintenance_support::create;

/// Names the store directory to the child that runs out of room in its log.
const CHILD_STORE: &str = "GRAX_STORE_CHECKS_CHILD";

fn row() -> PropMap {
    PropMap::from([(PropKeyId(1), Value::Int(7))])
}

fn passes_both(db: &Database) {
    let write = db.can_accept_write();
    assert!(matches!(write, StoreWriteCheck::Passed), "{write:?}");
    let read = db.can_read();
    assert!(matches!(read, StoreReadCheck::Passed), "{read:?}");
}

/// The bytes in the write-ahead log files of the store at `path`.
fn log_bytes(path: &Path) -> u64 {
    files_ending(path, ".log")
        .iter()
        .map(|file| std::fs::metadata(file).unwrap().len())
        .sum()
}

fn files_ending(path: &Path, suffix: &str) -> Vec<std::path::PathBuf> {
    std::fs::read_dir(path)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|file| file.to_str().is_some_and(|name| name.ends_with(suffix)))
        .collect()
}

#[test]
fn a_healthy_store_passes_and_the_checks_write_nothing() {
    let store = create("checks-healthy", &FaultPlan::new());
    let db = store.owned.handle();
    db.create_node(vec![LabelId(1)], row()).unwrap();
    let (rows, logged) = (db.store_rows_for_test().unwrap(), log_bytes(&store.path));
    assert!(logged > 0);

    passes_both(db);
    // Neither takes the write lane.
    let writer = db.begin_write().unwrap();
    passes_both(db);
    drop(writer);

    assert_eq!(db.store_rows_for_test().unwrap(), rows);
    assert_eq!(log_bytes(&store.path), logged);
    assert!(!db.latest_commit_failed_io());
    assert!(db.write_refusal().is_none());
}

#[test]
fn a_recorded_failure_answers_for_the_engine() {
    let store = create("checks-latched", &FaultPlan::new());
    let db = store.owned.handle();
    db.create_node(vec![LabelId(1)], row()).unwrap();

    // The engine itself is healthy, so each refusal below comes from the record.
    let _ = db.report_status_for_test(FaultStatusKind::Io, "IO error: x", FaultSite::Flush);
    assert!(matches!(
        db.can_accept_write(),
        StoreWriteCheck::Refused(StorageError::BackgroundFailure("flush"))
    ));
    assert!(matches!(db.can_read(), StoreReadCheck::Passed));

    let _ = db.report_status_for_test(
        FaultStatusKind::Corruption,
        "Corruption: x",
        FaultSite::Read,
    );
    assert!(matches!(
        db.can_accept_write(),
        StoreWriteCheck::Refused(StorageError::Corrupt(_))
    ));
    assert!(matches!(
        db.can_read(),
        StoreReadCheck::Failed(StorageError::Corrupt(_))
    ));
}

/// The store says it is healthy while every read fails: only the read check sees it.
#[test]
fn every_read_failing_is_seen_by_the_read_check_until_reads_work_again() {
    let store = create("checks-reads", &FaultPlan::new());
    let db = store.owned.handle();
    let node = db.create_node(vec![LabelId(1)], row()).unwrap();
    let other = db.create_node(vec![LabelId(1)], row()).unwrap();
    db.create_edge(node, other, RelTypeId(1), PropMap::new())
        .unwrap();

    let reads = || -> [(&str, Result<(), StorageError>); 4] {
        [
            ("point read", db.node(node).map(drop)),
            ("traversal", db.out_neighbors(node).map(drop)),
            (
                "iterator",
                db.snapshot_read().and_then(|view| {
                    view.all_nodes_cursor(None)?
                        .try_for_each(|row| row.map(drop))
                }),
            ),
            (
                "read in a write",
                db.create_edge(node, other, RelTypeId(2), PropMap::new())
                    .map(drop),
            ),
        ]
    };

    db.force_read_failures_for_test(true);
    for (name, outcome) in reads() {
        assert!(
            matches!(outcome, Err(StorageError::Io(_))),
            "{name}: {outcome:?}"
        );
    }
    assert!(matches!(
        db.can_read(),
        StoreReadCheck::Failed(StorageError::Io(_))
    ));
    assert_eq!(db.storage_health().state, StorageHealthState::Healthy);
    assert!(db.write_refusal().is_none(), "nothing is recorded");

    db.force_read_failures_for_test(false);
    for (name, outcome) in reads() {
        outcome.unwrap_or_else(|error| panic!("{name}: {error:?}"));
    }
    passes_both(db);
}

#[test]
fn many_deleted_rows_leave_the_read_check_passing() {
    let store = create("checks-deleted", &FaultPlan::new());
    let db = store.owned.handle();
    let writer = db.begin_write().unwrap();
    for _ in 0..3_000 {
        writer.create_node(Vec::new(), PropMap::new()).unwrap();
    }
    writer.commit().unwrap();
    // Every node, the fixture's own included, so no live one comes before the deleted ones.
    let nodes: Vec<u64> = db
        .snapshot_read()
        .unwrap()
        .all_nodes_cursor(None)
        .unwrap()
        .map(Result::unwrap)
        .collect();
    let writer = db.begin_write().unwrap();
    for node in nodes {
        writer.delete_node(NodeId(node)).unwrap();
    }
    writer.commit().unwrap();
    assert_eq!(db.node_count().unwrap(), 0);

    passes_both(db);
}

/// The child's half of the test below: it commits until the log cannot grow, then asks.
#[test]
fn log_limit_child_entrypoint() {
    let Some(path) = std::env::var_os(CHILD_STORE) else {
        return;
    };
    let db = Database::create(path).unwrap();
    let value = PropMap::from([(PropKeyId(1), Value::Str("x".repeat(32 * 1024)))]);
    let failed = (0..1_000).find_map(|_| db.create_node(Vec::new(), value.clone()).err());
    assert!(
        matches!(&failed, Some(StorageError::CommitUnknown { cause }) if matches!(**cause, StorageError::Io(_))),
        "{failed:?}"
    );
    assert!(
        db.write_refusal().is_none(),
        "the engine answers, not the record"
    );

    let check = db.can_accept_write();
    assert!(
        matches!(check, StoreWriteCheck::Refused(StorageError::Io(_))),
        "{check:?}"
    );
    assert!(db.write_refusal().is_none(), "the check records nothing");
    assert!(db.create_node(Vec::new(), PropMap::new()).is_err());
    println!("child: refused");
}

/// A file size limit, set by the shell of a child process, makes an append to the log fail. The
/// check is not logged and still reports it.
#[cfg(unix)]
#[test]
fn a_failed_log_append_is_refused_by_the_unlogged_check() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("checks-log").unwrap());
    let output = Command::new("sh")
        // `XFSZ` is ignored, so that the write fails instead of the signal ending the process.
        .args(["-c", "trap '' XFSZ; ulimit -f 1024; exec \"$0\" \"$@\""])
        .arg(std::env::current_exe().unwrap())
        .args(["--exact", "log_limit_child_entrypoint", "--nocapture"])
        .env(CHILD_STORE, authority.path().unwrap())
        .output()
        .unwrap();
    let shown = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success() && shown.contains("child: refused"),
        "{shown}{}",
        String::from_utf8_lossy(&output.stderr)
    );
    authority.checked_cleanup().unwrap();
}

#[test]
fn a_passed_write_check_leaves_nothing_flushed_on_drop_and_loses_no_commit() {
    let close = |checked: bool| {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("checks-close").unwrap(),
        );
        let copy = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("checks-close-copy").unwrap(),
        );
        let path = authority.path().unwrap().to_path_buf();
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        owned.handle().create_node(vec![LabelId(1)], row()).unwrap();
        if checked {
            passes_both(owned.handle());
        }
        let rows = owned.handle().store_rows_for_test().unwrap();
        // A backup holds the same rows whether or not the check ran before it.
        owned.handle().backup(copy.path().unwrap()).unwrap();
        let restored = Database::open(copy.path().unwrap()).unwrap();
        assert_eq!(restored.store_rows_for_test().unwrap(), rows);
        drop(restored);
        owned.handle().create_node(vec![LabelId(2)], row()).unwrap();
        let rows = owned.handle().store_rows_for_test().unwrap();

        // Releasing the snapshot of that read lets the engine compact the flushed tables, which
        // writes new ones. Wait for that work, so that a table named only after the drop is the
        // drop's own.
        owned.handle().settle_background_work_for_test().unwrap();

        let before = files_ending(&path, ".sst");
        drop(owned);
        let written: Vec<_> = files_ending(&path, ".sst")
            .into_iter()
            .filter(|table| !before.contains(table))
            .collect();

        let reopened = Database::open(&path).unwrap();
        assert_eq!(reopened.store_rows_for_test().unwrap(), rows);
        drop(reopened);
        copy.checked_cleanup().unwrap();
        written
    };

    for checked in [false, true] {
        let written = close(checked);
        assert!(
            written.is_empty(),
            "a drop flushes nothing, checked: {checked}, wrote {written:?}"
        );
    }
}

/// A compaction holds the write lane and refuses new reads. Neither check nor the health reading
/// goes through either, so none of them says that it is under way.
#[test]
fn the_checks_pass_while_a_compaction_holds_the_lane_and_refuses_reads() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("checks-maintenance").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    db.create_node(vec![LabelId(1)], row()).unwrap();
    let (during, seen) = std::sync::mpsc::channel();
    let held = db.clone();
    db.on_next_read_drain_for_test(move || {
        assert!(held.reads_held_by_maintenance());
        let read = held.begin_read();
        assert!(matches!(read, Err(StorageError::Busy { .. })));
        passes_both(&held);
        assert_eq!(held.storage_health().state, StorageHealthState::Healthy);
        assert!(!held.latest_commit_failed_io());
        during.send(()).unwrap();
    });

    db.maintain().unwrap();

    seen.try_recv().expect("the checks ran during the run");
    assert!(!db.reads_held_by_maintenance());
}
