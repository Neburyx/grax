//! An injected commit failure leaves every stored row as it was and publishes nothing, for each
//! family set; a retry on the same handle then commits exactly the set's expected change.

mod commit_matrix;

use commit_matrix::failure::{
    arm, assert_lane_free, assert_names_absent, assert_nothing_left, assert_retry_whole,
    attempt_fails, reopen, start, Arm,
};
use commit_matrix::sets::{apply, Set, SETS};

/// A failure leaves the live handle clean, the lane free, and a reopened store as it was; a
/// commit then succeeds.
fn failure_leaves_nothing(set: &Set, arm_with: Arm) {
    let leg = start(set, "commit-failure");
    let catalog = leg.owned.handle().catalog().unwrap();
    assert_names_absent(&catalog);
    let expected = arm(&leg, &arm_with);
    attempt_fails(&leg, set, &expected);
    assert_nothing_left(&leg, set);
    assert_names_absent(&catalog);
    assert_lane_free(&leg);
    assert_nothing_left(&leg, set);
    if matches!(arm_with, Arm::Intermittent) {
        attempt_fails(&leg, set, &expected);
        assert_nothing_left(&leg, set);
        assert_lane_free(&leg);
        assert_nothing_left(&leg, set);
    }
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

/// A one-shot failure, the same observations as above, then the same mutation again on the same
/// handle.
fn retry_commits_the_change(set: &Set) {
    let leg = start(set, "commit-retry");
    let catalog = leg.owned.handle().catalog().unwrap();
    assert_names_absent(&catalog);
    let expected = arm(
        &leg,
        &Arm::OneShot(format!("injected failure before retry: {}", set.name)),
    );
    attempt_fails(&leg, set, &expected);
    assert_nothing_left(&leg, set);
    assert_names_absent(&catalog);
    assert_lane_free(&leg);
    assert_nothing_left(&leg, set);
    drop(catalog);
    assert_eq!(
        apply(leg.owned.handle(), &set.mutation).unwrap(),
        set.setup_commits + 1
    );
    assert_retry_whole(leg, set);
}

fn payload(set: &Set) -> Arm {
    Arm::OneShot(format!("injected failure: {}", set.name))
}

#[test]
fn a_one_shot_failure_leaves_nothing_for_a_graph_write() {
    failure_leaves_nothing(&SETS[0], payload(&SETS[0]));
}

#[test]
fn a_one_shot_failure_leaves_nothing_for_an_index_bearing_write() {
    failure_leaves_nothing(&SETS[1], payload(&SETS[1]));
}

#[test]
fn a_one_shot_failure_leaves_nothing_for_a_registration() {
    failure_leaves_nothing(&SETS[2], payload(&SETS[2]));
}

#[test]
fn a_one_shot_failure_leaves_nothing_for_a_bulk_delete() {
    failure_leaves_nothing(&SETS[3], payload(&SETS[3]));
}

#[test]
fn an_intermittent_failure_leaves_nothing_for_a_graph_write() {
    failure_leaves_nothing(&SETS[0], Arm::Intermittent);
}

#[test]
fn an_intermittent_failure_leaves_nothing_for_a_bulk_delete() {
    failure_leaves_nothing(&SETS[3], Arm::Intermittent);
}

#[test]
fn a_retry_after_a_failure_commits_the_expected_change_for_a_graph_write() {
    retry_commits_the_change(&SETS[0]);
}

#[test]
fn a_retry_after_a_failure_commits_the_expected_change_for_an_index_bearing_write() {
    retry_commits_the_change(&SETS[1]);
}

#[test]
fn a_retry_after_a_failure_commits_the_expected_change_for_a_registration() {
    retry_commits_the_change(&SETS[2]);
}

#[test]
fn a_retry_after_a_failure_commits_the_expected_change_for_a_bulk_delete() {
    retry_commits_the_change(&SETS[3]);
}
