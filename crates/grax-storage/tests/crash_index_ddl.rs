//! `phase3_gate::crash_index_job_consistent` (P3 scope item 6, ADR-060): a SIGKILL-equivalent hard
//! abort mid-backfill or mid-cleanup must leave the generation/job durably consistent -- resumable
//! from exactly where the last committed segment left off, never falsely terminalized, and never
//! seek-offered while not `Online` -- mirroring `tests/crash.rs`'s child-process/hard-abort pattern
//! (ADR-036) applied to index DDL instead of plain CRUD.
#![cfg(unix)]

use grax_core::{LabelId, PropKeyId, Value};
use grax_index::{prop_seek, IndexKey, Predicate};
use grax_storage::{Database, IndexReadProduct, IndexState, JobStatus, SegmentOutcome};
use grax_testkit::{
    OwnedTemporaryDatabase, RunningTemporaryProcess, TemporaryCleanupAuthority,
    TemporaryDatabaseTarget,
};
use std::collections::BTreeMap;
use std::os::unix::process::ExitStatusExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

type Props = BTreeMap<PropKeyId, Value>;

const LABEL: LabelId = LabelId(1);
const PROP: PropKeyId = PropKeyId(1);
const N: u64 = 20;

// ---- child dispatch -------------------------------------------------------------------------

/// When spawned with `GRAX_CRASH_SCENARIO` set, this "test" is the crash child: it runs the named
/// workload against `GRAX_CRASH_DB` and hard-aborts. Run normally (no env var) it is a trivial pass.
#[test]
fn crash_child_entrypoint() {
    let Ok(scenario) = std::env::var("GRAX_CRASH_SCENARIO") else {
        return;
    };
    let path = PathBuf::from(std::env::var("GRAX_CRASH_DB").expect("GRAX_CRASH_DB"));
    run_child(&scenario, &path);
}

fn seed_nodes(db: &Database) {
    for i in 0..N {
        let mut props = Props::new();
        props.insert(PROP, Value::Int(i as i64));
        db.create_node(vec![LABEL], props).unwrap();
    }
}

fn run_child(scenario: &str, path: &Path) -> ! {
    let db = Database::create(path).expect("child create");
    match scenario {
        // Backfill left mid-flight: two 3-node segments commit (6 of 20 nodes indexed), then abort
        // with the generation still `Building` and a real, non-`None` watermark.
        "crash_mid_backfill" => {
            seed_nodes(&db);
            let job_id = db.create_index(LABEL, PROP).unwrap();
            for _ in 0..2 {
                let outcome = db.run_index_job_segment(job_id, 3).unwrap();
                assert_eq!(
                    outcome,
                    SegmentOutcome::Progressed,
                    "must not finish in 2 segments"
                );
            }
        }
        // Cleanup left mid-flight: backfill fully completes (Online), then DROP INDEX, then two
        // small cleanup segments commit before abort, leaving the generation still `Dropping`.
        "crash_mid_drop_cleanup" => {
            seed_nodes(&db);
            let create_job = db.create_index(LABEL, PROP).unwrap();
            while db.run_index_job_segment(create_job, 100).unwrap() == SegmentOutcome::Progressed {
            }
            let drop_job = db.drop_index(LABEL, PROP).unwrap();
            for _ in 0..2 {
                let outcome = db.run_index_job_segment(drop_job, 3).unwrap();
                assert_eq!(
                    outcome,
                    SegmentOutcome::Progressed,
                    "must not finish in 2 segments"
                );
            }
        }
        other => panic!("unknown crash scenario: {other}"),
    }
    std::process::abort();
}

// ---- parent harness -------------------------------------------------------------------------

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

fn assert_crashed(status: std::process::ExitStatus) {
    assert!(
        !status.success() && status.code().is_none(),
        "child must be killed by a signal (abort), got {status:?}"
    );
    assert!(status.signal().is_some(), "expected a terminating signal");
}

#[test]
fn crash_mid_backfill_resumes_from_watermark_and_reaches_online() {
    let (status, authority) = spawn_child("crash_mid_backfill");
    assert_crashed(status);

    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::open(path))
        .expect("reopen after crash");
    let db = owned.handle();
    db.verify_consistency_for_test()
        .expect("the base CRUD state (nodes) survives independently of index state");

    let (index_id, generation) = db
        .snapshot_read()
        .unwrap()
        .index_definition(LABEL.get(), PROP.get())
        .unwrap()
        .expect("CREATE INDEX's own commit landed before the abort");
    let row = db
        .snapshot_read()
        .unwrap()
        .index_catalog(index_id.get(), generation.get())
        .unwrap()
        .unwrap();
    assert_eq!(
        row.state,
        IndexState::Building,
        "the crash happened mid-backfill; nothing falsely terminalized it"
    );
    assert!(
        row.watermark.is_some(),
        "the two segments that committed before the crash advanced the durable watermark"
    );
    assert!(
        row.watermark.unwrap() < N - 1,
        "the crash must have happened before backfill actually finished"
    );

    // "Only ONLINE is usable": a still-Building generation, even fresh off a crash-reopen, is
    // never seek-offered.
    let view = db.snapshot_read().unwrap();
    let key = IndexKey {
        label: LABEL,
        prop: PROP,
    };
    assert!(prop_seek(&view, key, &Predicate::Eq(Value::Int(0)), None)
        .unwrap()
        .is_none());
    drop(view);

    // Resume: driving further segments continues from the durable watermark (not from scratch)
    // and reaches Online with every node indexed exactly once.
    let job_id = row.job_id.unwrap();
    loop {
        match db.run_index_job_segment(job_id, 100).unwrap() {
            SegmentOutcome::Progressed => continue,
            SegmentOutcome::Completed => break,
            SegmentOutcome::NoOp => panic!("a Building job discovered fresh must never be a no-op"),
        }
    }
    let view = db.snapshot_read().unwrap();
    let final_row = view
        .index_catalog(index_id.get(), generation.get())
        .unwrap()
        .unwrap();
    assert_eq!(final_row.state, IndexState::Online);
    assert_eq!(
        view.index_entry_count(index_id.get(), generation.get())
            .unwrap(),
        N,
        "every node indexed exactly once -- not lost, and no duplicate physical entries \
         (the durable partial watermark asserted above is what resume actually continues from)"
    );

    drop(view);
    owned.close().unwrap();
}

#[test]
fn crash_mid_drop_cleanup_resumes_and_reaches_removed() {
    let (status, authority) = spawn_child("crash_mid_drop_cleanup");
    assert_crashed(status);

    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::open(path))
        .expect("reopen after crash");
    let db = owned.handle();
    db.verify_consistency_for_test().unwrap();

    // `DROP INDEX` already withdrew `index_by_definition` before the crash, so the surviving
    // cleanup job is discovered the same way the scheduler would on any ordinary reopen: a fresh
    // catalog scan, not a remembered id (there is nothing else `Dropping` in this database).
    let due = db.due_index_jobs().unwrap();
    assert_eq!(
        due.len(),
        1,
        "exactly the one in-flight cleanup job survives the crash"
    );
    let job_id = due[0];
    let job = db
        .snapshot_read()
        .unwrap()
        .index_job(job_id.get())
        .unwrap()
        .unwrap();
    assert_eq!(job.status, JobStatus::Dropping);

    let row_before = db
        .snapshot_read()
        .unwrap()
        .index_catalog(job.index_id.get(), job.generation.get())
        .unwrap()
        .unwrap();
    assert_eq!(row_before.state, IndexState::Dropping);

    loop {
        match db.run_index_job_segment(job_id, 100).unwrap() {
            SegmentOutcome::Progressed => continue,
            SegmentOutcome::Completed => break,
            SegmentOutcome::NoOp => panic!("a Dropping job discovered fresh must never be a no-op"),
        }
    }

    let view = db.snapshot_read().unwrap();
    assert_eq!(
        view.index_job(job_id.get()).unwrap().unwrap().status,
        JobStatus::Removed
    );
    assert_eq!(
        view.index_catalog(job.index_id.get(), job.generation.get())
            .unwrap(),
        None,
        "a fully cleaned-up generation has nothing left to catalog"
    );

    drop(view);
    owned.close().unwrap();
}
