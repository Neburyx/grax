//! SIGKILL/crash durability gate (phase-1, ADR-036). A child process performs a scripted workload
//! and **hard-aborts** (`process::abort()` — no destructors, no graceful database close, faithfully a
//! crash) at a labeled point; the parent reopens and asserts the recovered state.
//!
//! **Ground truth is the reopened, persisted state (`commit_seq` + data), never a log stream**
//! (ADR-036): every acked commit is present, no partial/torn commit survives, `commit_seq` equals
//! exactly the number of committed writes, and no dangling B/E/degree/label-index/stats state is
//! left (a torn `create_edge` must leave zero of its adjacency/pair/degree/self-loop entries — the
//! Mutation Coordinator writes them all in one durable commit, so that commit is all-or-nothing).
//!
//! Also injects a disk-full fault mid-commit (a neutral `FaultPlan` armed with a zero-remaining
//! semantic byte budget, consumed by the selected backend on every write) and asserts the failed
//! commit leaves a consistent database.
#![cfg(unix)]

use grax_core::{RelTypeId, Value};
use grax_storage::Database;
use grax_testkit::{
    OwnedTemporaryDatabase, RunningTemporaryProcess, TemporaryCleanupAuthority,
    TemporaryDatabaseTarget,
};
use std::collections::BTreeMap;
use std::os::unix::process::ExitStatusExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
type Props = BTreeMap<grax_core::PropKeyId, Value>;

// ---- child dispatch -------------------------------------------------------------------------

/// When spawned with `GRAX_CRASH_SCENARIO` set, this "test" is the crash child: it runs the named
/// workload against `GRAX_CRASH_DB` and aborts. Run normally (no env var) it is a trivial pass, so
/// it is harmless in the ordinary suite.
#[test]
fn crash_child_entrypoint() {
    let Ok(scenario) = std::env::var("GRAX_CRASH_SCENARIO") else {
        return;
    };
    let path = PathBuf::from(std::env::var("GRAX_CRASH_DB").expect("GRAX_CRASH_DB"));
    run_child(&scenario, &path);
}

fn run_child(scenario: &str, path: &Path) -> ! {
    let db = Database::create(path).expect("child create");
    match scenario {
        // 5 nodes + a 4-edge chain, all auto-committed (durable) before the crash.
        "commit_then_abort" | "crash_between_commit_and_log" => {
            let n: Vec<_> = (0..5)
                .map(|_| db.create_node(vec![], Props::new()).unwrap())
                .collect();
            if scenario == "commit_then_abort" {
                for w in n.windows(2) {
                    db.create_edge(w[0], w[1], RelTypeId(0), Props::new())
                        .unwrap();
                }
            }
            // `crash_between_commit_and_log`: die immediately after the last durable commit
            // returns — the reopened state is the oracle, not any (never-written) log line.
        }
        // An open write txn that is never committed: the crash must leave nothing.
        "uncommitted_single" => {
            let w = db.begin_write().unwrap();
            let _ = w.create_node(vec![], Props::new()).unwrap();
            // fall through to abort with `w` still open and uncommitted
        }
        // A multi-statement write txn (nodes + edges) never committed: atomicity means none leak.
        "uncommitted_multi" => {
            let w = db.begin_write().unwrap();
            let a = w.create_node(vec![], Props::new()).unwrap();
            let b = w.create_node(vec![], Props::new()).unwrap();
            let c = w.create_node(vec![], Props::new()).unwrap();
            let _ = w.create_edge(a, b, RelTypeId(0), Props::new()).unwrap();
            let _ = w.create_edge(b, c, RelTypeId(0), Props::new()).unwrap();
        }
        // A committed prefix, then an uncommitted tail: only the prefix may survive.
        "committed_prefix_then_uncommitted" => {
            let a = db.create_node(vec![], Props::new()).unwrap();
            let b = db.create_node(vec![], Props::new()).unwrap();
            let w = db.begin_write().unwrap();
            let _ = w.create_node(vec![], Props::new()).unwrap();
            let _ = w.create_edge(a, b, RelTypeId(0), Props::new()).unwrap();
        }
        other => panic!("unknown crash scenario: {other}"),
    }
    std::process::abort();
}

// ---- parent harness -------------------------------------------------------------------------

/// Spawn this test binary as the crash child for `scenario`; return the child's exit status and the
/// surviving cleanup authority over the database path it wrote (recoverable for reopen/inspection
/// via [`OwnedTemporaryDatabase::create`] once the terminal is confirmed).
fn spawn_child(scenario: &str) -> (std::process::ExitStatus, TemporaryCleanupAuthority) {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(scenario).unwrap());
    let exe = std::env::current_exe().expect("current_exe");
    let running = RunningTemporaryProcess::spawn(&authority, |path| {
        Command::new(&exe)
            .args([
                "--exact",
                "crash_child_entrypoint",
                "--nocapture",
                "--test-threads=1",
            ])
            .env("GRAX_CRASH_SCENARIO", scenario)
            .env("GRAX_CRASH_DB", path)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
    })
    .expect("spawn crash child");
    let terminated = running.wait().expect("wait for crash child");
    let status = terminated.status();
    (status, terminated.into_authority())
}

/// Assert the child died by a signal (aborted), not a clean exit.
fn assert_crashed(status: std::process::ExitStatus) {
    assert!(
        !status.success() && status.code().is_none(),
        "child must be killed by a signal (abort), got {status:?}"
    );
    assert!(status.signal().is_some(), "expected a terminating signal");
}

#[test]
fn committed_writes_survive_crash() {
    let (status, authority) = spawn_child("commit_then_abort");
    assert_crashed(status);

    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::open(path))
        .expect("reopen after crash");
    let db = owned.handle();
    assert_eq!(db.node_count().unwrap(), 5, "all committed nodes present");
    assert_eq!(db.edge_count().unwrap(), 4, "all committed edges present");
    // 5 node commits + 4 edge commits = 9 write commits (create's meta init leaves commit_seq at 0)
    assert_eq!(
        db.commit_seq().unwrap(),
        9,
        "commit_seq == committed-write count"
    );
    db.verify_consistency_for_test()
        .expect("no torn/partial state; counters agree with data");

    owned.close().unwrap();
}

#[test]
fn crash_between_commit_and_log_uses_state_not_logs() {
    let (status, authority) = spawn_child("crash_between_commit_and_log");
    assert_crashed(status);

    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::open(path))
        .expect("reopen after crash");
    let db = owned.handle();
    // Ground truth = the persisted commit_seq/data, never a (never-written) log line (ADR-036).
    assert_eq!(db.node_count().unwrap(), 5);
    assert_eq!(db.commit_seq().unwrap(), 5);
    db.verify_consistency_for_test().unwrap();

    owned.close().unwrap();
}

#[test]
fn uncommitted_single_write_vanishes_on_crash() {
    let (status, authority) = spawn_child("uncommitted_single");
    assert_crashed(status);

    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::open(path))
        .expect("reopen after crash");
    let db = owned.handle();
    assert_eq!(
        db.node_count().unwrap(),
        0,
        "uncommitted node must not persist"
    );
    assert_eq!(db.edge_count().unwrap(), 0);
    assert_eq!(
        db.commit_seq().unwrap(),
        0,
        "no commit advanced the sequence"
    );
    db.verify_consistency_for_test().unwrap();

    owned.close().unwrap();
}

#[test]
fn uncommitted_multi_statement_txn_is_all_or_nothing() {
    let (status, authority) = spawn_child("uncommitted_multi");
    assert_crashed(status);

    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::open(path))
        .expect("reopen after crash");
    let db = owned.handle();
    // A torn create_edge is impossible: none of the 3 nodes / 2 edges (nor any adjacency/pair/
    // degree/self-loop entry) survives an uncommitted multi-statement txn.
    assert_eq!(db.node_count().unwrap(), 0);
    assert_eq!(db.edge_count().unwrap(), 0);
    assert_eq!(db.commit_seq().unwrap(), 0);
    db.verify_consistency_for_test().unwrap();

    owned.close().unwrap();
}

#[test]
fn committed_prefix_survives_and_uncommitted_tail_vanishes() {
    let (status, authority) = spawn_child("committed_prefix_then_uncommitted");
    assert_crashed(status);

    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::open(path))
        .expect("reopen after crash");
    let db = owned.handle();
    // Exactly the 2 committed nodes; the uncommitted node + edge left zero trace.
    assert_eq!(db.node_count().unwrap(), 2);
    assert_eq!(db.edge_count().unwrap(), 0);
    assert_eq!(db.commit_seq().unwrap(), 2);
    db.verify_consistency_for_test().unwrap();

    owned.close().unwrap();
}

// ---- disk-full injection --------------------------------------------------------------------

fn big_props() -> Props {
    let mut p = Props::new();
    p.insert(grax_core::PropKeyId(1), Value::Bytes(vec![0u8; 64 * 1024]));
    p
}

#[test]
fn disk_full_mid_commit_leaves_consistent_db() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("diskfull").unwrap());
    let plan = grax_storage::FaultPlan::new();
    let owned = OwnedTemporaryDatabase::create(&authority, |path| {
        Database::create_with_fault_plan_for_test(path, plan.clone())
    })
    .unwrap();
    let db = owned.handle();

    // Durable baseline.
    let a = db.create_node(vec![], Props::new()).unwrap();
    let b = db.create_node(vec![], Props::new()).unwrap();
    db.create_edge(a, b, RelTypeId(0), Props::new()).unwrap();
    let seq_baseline = db.commit_seq().unwrap();
    let nodes_baseline = db.node_count().unwrap();
    db.verify_consistency_for_test().unwrap();

    // Arm: a zero remaining semantic byte budget rejects every subsequent write of any positive
    // size outright -- not a file-growth rule (a real disk that merely cannot grow would still allow
    // an in-place rewrite of already-allocated space; this budget allows none at all), but a stronger
    // and sufficient semantic stand-in for it.
    plan.arm_no_space_after_bytes(0);

    // Keep committing large writes until one fails because the budget is exhausted (the loop and its
    // assertion message below predate this pass's neutral accounting and are preserved unchanged;
    // with a zero budget the very first iteration already fails).
    let mut hit_disk_full = false;
    for _ in 0..10_000 {
        if db.create_node(vec![], big_props()).is_err() {
            hit_disk_full = true;
            break;
        }
    }
    assert!(
        hit_disk_full,
        "a commit must eventually fail once the file cannot grow"
    );
    drop(owned); // release the path lock + backend

    // Reopen with the normal file backend: the failed commit left a consistent database. The armed
    // zero-remaining budget rejects every write after baseline, so no commit can partially succeed --
    // the reopened state must equal the baseline exactly, not merely never regress.
    let owned2 = OwnedTemporaryDatabase::create(&authority, |path| Database::open(path))
        .expect("reopen after disk-full");
    let db2 = owned2.handle();
    db2.verify_consistency_for_test()
        .expect("disk-full commit left no partial/torn state");
    assert_eq!(
        db2.commit_seq().unwrap(),
        seq_baseline,
        "no commit can have landed after the budget was exhausted"
    );
    assert_eq!(db2.node_count().unwrap(), nodes_baseline);
    // The baseline graph is still fully readable.
    assert!(db2.node(a).unwrap().is_some());
    assert!(db2.node(b).unwrap().is_some());

    owned2.close().unwrap();
}
