//! A panic at commit leaves every stored row as it was and publishes nothing, for each family
//! set. A handle is not claimed usable for a retry after a panic; the next commit is made on the
//! reopened store.

mod commit_matrix;

use commit_matrix::failure::{
    arm_panic, assert_lane_free, assert_names_absent, assert_nothing_left, attempt_panics, reopen,
    start, Panic,
};
use commit_matrix::sets::{apply, Set, SETS};

fn panic_leaves_nothing(set: &Set, kind: Panic) {
    let leg = start(set, "commit-panic");
    let catalog = leg.owned.handle().catalog().unwrap();
    assert_names_absent(&catalog);
    let payload = format!("injected panic: {}", set.name);
    let notified = arm_panic(&leg, &kind, &payload);
    attempt_panics(&leg, set, &kind, &payload, &notified);
    assert_nothing_left(&leg, set);
    assert_names_absent(&catalog);
    assert_lane_free(&leg);
    assert_nothing_left(&leg, set);
    drop(catalog);
    let baseline = leg.baseline.clone();
    let (reopened, _authority) = reopen(leg);
    let db = reopened.handle();
    assert_eq!(
        db.store_rows_for_test().unwrap(),
        baseline,
        "{}: rows after the reopen",
        set.name
    );
    assert_eq!(db.commit_seq().unwrap(), set.setup_commits);
    assert_eq!(
        apply(db, &set.mutation).unwrap(),
        set.setup_commits + 1,
        "{}: a following commit",
        set.name
    );
    assert_eq!(db.commit_seq().unwrap(), set.setup_commits + 1);
}

#[test]
fn a_named_thread_commit_panic_leaves_nothing_for_a_graph_write() {
    panic_leaves_nothing(&SETS[0], Panic::NamedThread);
}

#[test]
fn a_named_thread_commit_panic_leaves_nothing_for_an_index_bearing_write() {
    panic_leaves_nothing(&SETS[1], Panic::NamedThread);
}

#[test]
fn a_named_thread_commit_panic_leaves_nothing_for_a_registration() {
    panic_leaves_nothing(&SETS[2], Panic::NamedThread);
}

#[test]
fn a_named_thread_commit_panic_leaves_nothing_for_a_bulk_delete() {
    panic_leaves_nothing(&SETS[3], Panic::NamedThread);
}

#[test]
fn a_durability_stage_panic_leaves_nothing_for_a_graph_write() {
    panic_leaves_nothing(&SETS[0], Panic::DurabilityStage);
}

#[test]
fn a_durability_stage_panic_leaves_nothing_for_an_index_bearing_write() {
    panic_leaves_nothing(&SETS[1], Panic::DurabilityStage);
}

#[test]
fn a_durability_stage_panic_leaves_nothing_for_a_registration() {
    panic_leaves_nothing(&SETS[2], Panic::DurabilityStage);
}

#[test]
fn a_durability_stage_panic_leaves_nothing_for_a_bulk_delete() {
    panic_leaves_nothing(&SETS[3], Panic::DurabilityStage);
}
