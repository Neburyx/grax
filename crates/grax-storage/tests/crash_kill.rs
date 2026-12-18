//! A process killed with SIGKILL while its commit is held at the fault barrier leaves every
//! stored row as it was, for each family set. The child holds the commit and publishes a `held`
//! marker only after it observed the commit at the barrier; the parent kills it from outside.
#![cfg(unix)]

mod commit_matrix;

use commit_matrix::process::{
    assert_killed, await_marker, publish, publish_baseline, read_baseline, spawn_child, Published,
    BASELINE, BOUND,
};
use commit_matrix::sets::{apply, SETS};
use commit_matrix::{assert_inventory, diff};
use grax_storage::{Database, FaultPlan};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use std::path::PathBuf;
use std::time::{Duration, Instant};

const ENTRY: &str = "crash_kill_child_entrypoint";
const HELD: &str = "held";
/// The child's own limits, so a missing barrier arrival or a missing kill ends it with a
/// distinct exit code and never with SIGKILL.
const ARRIVAL_BOUND: Duration = Duration::from_secs(30);
const KILL_BOUND: Duration = Duration::from_secs(120);
const EXIT_NO_ARRIVAL: i32 = 3;
const EXIT_NOT_KILLED: i32 = 4;
const EXIT_WORKER_ENDED: i32 = 5;

/// When spawned with `GRAX_CRASH_SCENARIO` set to a set number this is the child; otherwise it
/// passes without doing anything.
#[test]
fn crash_kill_child_entrypoint() {
    let Ok(scenario) = std::env::var("GRAX_CRASH_SCENARIO") else {
        return;
    };
    let path = PathBuf::from(std::env::var("GRAX_CRASH_DB").expect("GRAX_CRASH_DB"));
    let set = &SETS[scenario.parse::<usize>().expect("a set number")];
    // Unarmed during setup: a held setup commit would never finish.
    let plan = FaultPlan::new();
    let db = Database::create_with_fault_plan_for_test(&path, plan.clone()).expect("child create");
    (set.setup)(&db);
    publish_baseline(&path, &db);
    plan.arm_blocked_commit();
    std::thread::scope(|scope| {
        let worker = scope.spawn(|| apply(&db, &set.mutation));
        let start = Instant::now();
        while plan.blocked_commit_arrivals() == 0 {
            if worker.is_finished() {
                std::process::exit(EXIT_WORKER_ENDED);
            }
            if start.elapsed() > ARRIVAL_BOUND {
                std::process::exit(EXIT_NO_ARRIVAL);
            }
            std::thread::sleep(Duration::from_millis(1));
        }
        // The commit is at the barrier only while its worker has not returned or panicked.
        if worker.is_finished() {
            std::process::exit(EXIT_WORKER_ENDED);
        }
        publish(&path, HELD, b"");
        let start = Instant::now();
        while start.elapsed() < KILL_BOUND {
            if worker.is_finished() {
                std::process::exit(EXIT_WORKER_ENDED);
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        std::process::exit(EXIT_NOT_KILLED);
    });
}

fn kill_leaves_nothing(index: usize) {
    let set = &SETS[index];
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("crash-kill").unwrap());
    let path = authority.path().unwrap();
    let published = Published::new(&path, &[HELD, BASELINE]);
    let running = spawn_child(&authority, ENTRY, &index.to_string());
    let running = await_marker(running, &path, HELD, BOUND);
    let terminated = running
        .kill_and_wait()
        .expect("the child must be terminated");
    assert_killed(terminated.status());
    let authority = terminated.into_authority();

    let baseline = read_baseline(&path);
    assert_inventory(&baseline);
    drop(published);

    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::open(path))
        .expect("reopen after the kill");
    let db = owned.handle();
    assert_eq!(
        db.store_rows_for_test().unwrap(),
        baseline,
        "{}: rows after the kill",
        set.name
    );
    assert_eq!(db.commit_seq().unwrap(), set.setup_commits);
    db.verify_consistency_for_test().unwrap();
    assert_eq!(
        apply(db, &set.mutation).unwrap(),
        set.setup_commits + 1,
        "{}: a following commit",
        set.name
    );
    assert_eq!(
        diff(&baseline, &db.store_rows_for_test().unwrap()),
        (set.expected)()
    );
    owned.close().unwrap();
}

#[test]
fn a_kill_while_a_commit_is_held_leaves_nothing_for_a_graph_write() {
    kill_leaves_nothing(0);
}

#[test]
fn a_kill_while_a_commit_is_held_leaves_nothing_for_an_index_bearing_write() {
    kill_leaves_nothing(1);
}

#[test]
fn a_kill_while_a_commit_is_held_leaves_nothing_for_a_registration() {
    kill_leaves_nothing(2);
}

#[test]
fn a_kill_while_a_commit_is_held_leaves_nothing_for_a_bulk_delete() {
    kill_leaves_nothing(3);
}
