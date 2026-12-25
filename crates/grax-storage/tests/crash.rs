//! Process-abort durability gate (ADR-036). A child process performs a scripted workload
//! and **hard-aborts** (`process::abort()` — no destructors, no graceful database close, faithfully a
//! crash) at a labeled point; the parent reopens and asserts the recovered state.
//!
//! **Ground truth is the reopened, persisted state (`commit_seq` + data), never a log stream**
//! (ADR-036): every acked commit is present, no uncommitted write survives, `commit_seq` counts
//! exactly the commits made, and every adjacency, pair, degree, self-loop, label, count and
//! property-index row agrees with the node and edge records. The workloads write labelled nodes
//! under an online property index.
//!
//! Also injects a no-space fault (a neutral `FaultPlan` armed with a zero-remaining semantic byte
//! budget, which refuses every commit before it reaches the engine) and asserts the refused commit
//! leaves a consistent database.
#![cfg(unix)]

mod commit_matrix;

use commit_matrix::process::{assert_aborted, terminate_within, BOUND};
use grax_core::{ErrorCode, LabelId, PropKeyId, RelTypeId, Value};
use grax_storage::{Database, IndexReadProduct, IndexState, SegmentOutcome, StorageError};
use grax_testkit::{
    OwnedTemporaryDatabase, RunningTemporaryProcess, TemporaryCleanupAuthority,
    TemporaryDatabaseTarget,
};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
type Props = BTreeMap<PropKeyId, Value>;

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

const LABEL: LabelId = LabelId(1);
const PROP: PropKeyId = PropKeyId(2);

/// Brings the index the workloads write under online, before their first write.
fn index_online(db: &Database) {
    let job = db.create_index(LABEL, PROP).expect("create index");
    while db.run_index_job_segment(job, 8).expect("build index") == SegmentOutcome::Progressed {}
    assert_index_online(db);
}

fn assert_index_online(db: &Database) {
    let view = db.snapshot_read().unwrap();
    let (id, generation) = view
        .index_definition(LABEL.get(), PROP.get())
        .unwrap()
        .expect("the index is defined");
    let row = view.index_catalog(id.get(), generation.get()).unwrap();
    assert_eq!(row.map(|row| row.state), Some(IndexState::Online));
}

/// What [`index_online`] adds to `commit_seq`, read from a store that nothing else wrote.
fn setup_commits() -> u64 {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("crash-setup").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    index_online(owned.handle());
    let commits = owned.handle().commit_seq().unwrap();
    owned.close().unwrap();
    commits
}

/// The indexed property of a workload node; the nodes share three values.
fn indexed(value: i64) -> Props {
    Props::from([(PROP, Value::Int(value % 3))])
}

fn run_child(scenario: &str, path: &Path) -> ! {
    let db = Database::create(path).expect("child create");
    index_online(&db);
    match scenario {
        // 5 nodes, then a 4-edge chain and a self-loop, all auto-committed before the crash.
        "commit_then_abort" | "crash_between_commit_and_log" => {
            let n: Vec<_> = (0..5)
                .map(|i| db.create_node(vec![LABEL], indexed(i)).unwrap())
                .collect();
            if scenario == "commit_then_abort" {
                for w in n.windows(2) {
                    db.create_edge(w[0], w[1], RelTypeId(0), Props::new())
                        .unwrap();
                }
                db.create_edge(n[0], n[0], RelTypeId(0), Props::new())
                    .unwrap();
            }
            // `crash_between_commit_and_log`: die immediately after the last durable commit
            // returns — the reopened state is the oracle, not any (never-written) log line.
        }
        // An open write txn that is never committed: the crash must leave nothing.
        "uncommitted_single" => {
            let w = db.begin_write().unwrap();
            let _ = w.create_node(vec![LABEL], indexed(0)).unwrap();
            // abort with `w` still bound: the transaction is live, never rolled back
            std::process::abort();
        }
        // A multi-statement write txn (nodes + edges) never committed: atomicity means none leak.
        "uncommitted_multi" => {
            let w = db.begin_write().unwrap();
            let a = w.create_node(vec![LABEL], indexed(0)).unwrap();
            let b = w.create_node(vec![LABEL], indexed(1)).unwrap();
            let c = w.create_node(vec![LABEL], indexed(2)).unwrap();
            let _ = w.create_edge(a, b, RelTypeId(0), Props::new()).unwrap();
            let _ = w.create_edge(b, c, RelTypeId(0), Props::new()).unwrap();
            let _ = w.create_edge(c, c, RelTypeId(0), Props::new()).unwrap();
            std::process::abort();
        }
        // A committed prefix, then an uncommitted tail: only the prefix may survive.
        "committed_prefix_then_uncommitted" => {
            let a = db.create_node(vec![LABEL], indexed(0)).unwrap();
            let b = db.create_node(vec![LABEL], indexed(1)).unwrap();
            let w = db.begin_write().unwrap();
            let _ = w.create_node(vec![LABEL], indexed(2)).unwrap();
            let _ = w.create_edge(a, b, RelTypeId(0), Props::new()).unwrap();
            std::process::abort();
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
    let terminated = terminate_within(running, BOUND);
    let status = terminated.status();
    (status, terminated.into_authority())
}

/// Assert the child ended by SIGABRT.
fn assert_crashed(status: std::process::ExitStatus) {
    assert_aborted(status);
}

#[test]
fn committed_writes_survive_crash() {
    let (status, authority) = spawn_child("commit_then_abort");
    assert_crashed(status);

    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::open(path))
        .expect("reopen after crash");
    let db = owned.handle();
    assert_index_online(db);
    assert_eq!(db.node_count().unwrap(), 5, "all committed nodes present");
    assert_eq!(db.edge_count().unwrap(), 5, "all committed edges present");
    // 5 node commits + 5 edge commits after the index's own
    assert_eq!(
        db.commit_seq().unwrap(),
        setup_commits() + 10,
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
    assert_index_online(db);
    // Ground truth = the persisted commit_seq/data, never a (never-written) log line (ADR-036).
    assert_eq!(db.node_count().unwrap(), 5);
    assert_eq!(db.commit_seq().unwrap(), setup_commits() + 5);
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
    assert_index_online(db);
    assert_eq!(
        db.node_count().unwrap(),
        0,
        "uncommitted node must not persist"
    );
    assert_eq!(db.edge_count().unwrap(), 0);
    assert_eq!(
        db.commit_seq().unwrap(),
        setup_commits(),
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
    assert_index_online(db);
    // A torn create_edge is impossible: none of the 3 nodes / 3 edges (nor any adjacency/pair/
    // degree/self-loop entry) survives an uncommitted multi-statement txn.
    assert_eq!(db.node_count().unwrap(), 0);
    assert_eq!(db.edge_count().unwrap(), 0);
    assert_eq!(db.commit_seq().unwrap(), setup_commits());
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
    assert_index_online(db);
    // Exactly the 2 committed nodes; the uncommitted node + edge left zero trace.
    assert_eq!(db.node_count().unwrap(), 2);
    assert_eq!(db.edge_count().unwrap(), 0);
    assert_eq!(db.commit_seq().unwrap(), setup_commits() + 2);
    db.verify_consistency_for_test().unwrap();

    owned.close().unwrap();
}

// ---- disk-full injection --------------------------------------------------------------------

fn big_props() -> Props {
    let mut p = indexed(0);
    p.insert(PropKeyId(1), Value::Bytes(vec![0u8; 64 * 1024]));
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
    index_online(db);
    let a = db.create_node(vec![LABEL], indexed(0)).unwrap();
    let b = db.create_node(vec![LABEL], indexed(1)).unwrap();
    db.create_edge(a, b, RelTypeId(0), Props::new()).unwrap();
    let seq_baseline = db.commit_seq().unwrap();
    let nodes_baseline = db.node_count().unwrap();
    db.verify_consistency_for_test().unwrap();

    // Arm: a zero remaining semantic byte budget refuses every later commit before the engine.
    plan.arm_no_space_after_bytes(0);

    // Commit large writes until one is refused; with a zero budget the first one already is.
    let mut hit_disk_full = false;
    for _ in 0..10_000 {
        if let Err(error) = db.create_node(vec![LABEL], big_props()) {
            assert!(
                matches!(error, StorageError::NoSpace),
                "the refusal is a typed no-space outcome: {error:?}"
            );
            assert_eq!(error.code(), ErrorCode::IoError);
            hit_disk_full = true;
            break;
        }
    }
    assert!(
        hit_disk_full,
        "a commit must be refused once the budget is exhausted"
    );
    drop(owned); // release the path lock + backend

    // Reopen without a plan: the refused commit left a consistent database. The zero budget
    // refused every commit after the baseline, so the reopened state must equal the baseline
    // exactly, not merely never regress.
    let owned2 = OwnedTemporaryDatabase::create(&authority, |path| Database::open(path))
        .expect("reopen after disk-full");
    let db2 = owned2.handle();
    assert_index_online(db2);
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
