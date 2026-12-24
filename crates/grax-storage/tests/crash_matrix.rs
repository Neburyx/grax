//! A process that aborts with a change staged in a live write transaction leaves every stored row
//! as it was, for each family set. The child publishes its baseline rows and a `staged` marker
//! before it aborts; the parent requires the marker, the baseline and SIGABRT together.
#![cfg(unix)]

mod commit_matrix;

use commit_matrix::process::{
    assert_aborted, decode_rows, encode_rows, publish, publish_baseline, read_baseline,
    read_published, spawn_child, terminate_within, Published, BASELINE, BOUND,
};
use commit_matrix::sets::{apply, stage, SETS};
use commit_matrix::{assert_inventory, diff};
use grax_storage::Database;
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use std::path::PathBuf;

const ENTRY: &str = "crash_matrix_child_entrypoint";
const COMMITTED: &str = "committed";
const STAGED: &str = "staged";

/// When spawned with `GRAX_CRASH_SCENARIO` set to a set number this is the child; otherwise it
/// passes without doing anything.
#[test]
fn crash_matrix_child_entrypoint() {
    let Ok(scenario) = std::env::var("GRAX_CRASH_SCENARIO") else {
        return;
    };
    let path = PathBuf::from(std::env::var("GRAX_CRASH_DB").expect("GRAX_CRASH_DB"));
    let (boundary, number) = scenario.split_once(':').expect("boundary:set");
    let set = &SETS[number.parse::<usize>().expect("a set number")];
    let db = Database::create(&path).expect("child create");
    (set.setup)(&db);
    publish_baseline(&path, &db);
    match boundary {
        "committed" => {
            let sequence = apply(&db, &set.mutation).expect("the child's commit");
            publish(&path, COMMITTED, sequence.to_string().as_bytes());
        }
        "staged" => {
            // The transaction stays bound until the process ends.
            let _staged = stage(&db, &set.mutation);
            publish(&path, STAGED, b"");
            std::process::abort();
        }
        other => panic!("unknown boundary {other}"),
    }
    std::process::abort();
}

fn abort_leaves_nothing(index: usize) {
    let set = &SETS[index];
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("crash-matrix").unwrap());
    let path = authority.path().unwrap();
    let published = Published::new(&path, &[STAGED, COMMITTED, BASELINE]);
    let running = spawn_child(&authority, ENTRY, &format!("staged:{index}"));
    let terminated = terminate_within(running, BOUND);
    assert_aborted(terminated.status());
    let authority = terminated.into_authority();

    assert!(
        read_published(&path, STAGED).is_some(),
        "{}: the child reached the boundary",
        set.name
    );
    let baseline = read_baseline(&path);
    assert_inventory(&baseline);
    drop(published);

    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::open(path))
        .expect("reopen after the abort");
    let db = owned.handle();
    assert_eq!(
        db.store_rows_for_test().unwrap(),
        baseline,
        "{}: rows after the abort",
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
fn an_abort_with_a_staged_graph_write_leaves_every_row_unchanged() {
    abort_leaves_nothing(0);
}

#[test]
fn an_abort_with_a_staged_index_bearing_write_leaves_every_row_unchanged() {
    abort_leaves_nothing(1);
}

#[test]
fn an_abort_with_a_staged_registration_leaves_every_row_unchanged() {
    abort_leaves_nothing(2);
}

#[test]
fn an_abort_with_a_staged_bulk_delete_leaves_every_row_unchanged() {
    abort_leaves_nothing(3);
}

/// The child commits, publishes the sequence the commit returned, and aborts: the whole change
/// is there after a strict reopen.
fn abort_after_commit_keeps_everything(index: usize) {
    let set = &SETS[index];
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("crash-after-commit").unwrap(),
    );
    let path = authority.path().unwrap();
    let published = Published::new(&path, &[STAGED, COMMITTED, BASELINE]);
    let running = spawn_child(&authority, ENTRY, &format!("committed:{index}"));
    let terminated = terminate_within(running, BOUND);
    assert_aborted(terminated.status());
    let authority = terminated.into_authority();

    let marker = read_published(&path, COMMITTED).expect("the child's commit marker");
    assert_eq!(
        marker,
        (set.setup_commits + 1).to_string().into_bytes(),
        "{}: the sequence the commit returned",
        set.name
    );
    let baseline = read_baseline(&path);
    drop(published);

    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::open(path))
        .expect("reopen after the abort");
    let db = owned.handle();
    let after = db.store_rows_for_test().unwrap();
    assert_eq!(
        diff(&baseline, &after),
        (set.expected)(),
        "{}: all of the change",
        set.name
    );
    assert_eq!(db.commit_seq().unwrap(), set.setup_commits + 1);
    db.verify_consistency_for_test().unwrap();
    db.create_node(vec![], grax_core::PropMap::new()).unwrap();
    assert_eq!(
        db.commit_seq().unwrap(),
        set.setup_commits + 2,
        "{}: a following commit",
        set.name
    );
    owned.close().unwrap();
}

#[test]
fn an_abort_after_a_commit_keeps_the_whole_change_for_a_graph_write() {
    abort_after_commit_keeps_everything(0);
}

#[test]
fn an_abort_after_a_commit_keeps_the_whole_change_for_an_index_bearing_write() {
    abort_after_commit_keeps_everything(1);
}

#[test]
fn an_abort_after_a_commit_keeps_the_whole_change_for_a_registration() {
    abort_after_commit_keeps_everything(2);
}

#[test]
fn an_abort_after_a_commit_keeps_the_whole_change_for_a_bulk_delete() {
    abort_after_commit_keeps_everything(3);
}

/// The baseline file carries every row, a changed byte shows up as a difference, and a file
/// whose families are not exactly the 25 is refused on both sides.
#[test]
fn the_baseline_file_round_trips_detects_a_change_and_refuses_a_bad_inventory() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("baseline-codec").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    (SETS[0].setup)(owned.handle());
    let rows = owned.handle().store_rows_for_test().unwrap();
    let bytes = encode_rows(&rows).unwrap();
    assert_eq!(decode_rows(&bytes).unwrap(), rows);
    let mut changed = bytes.clone();
    *changed.last_mut().unwrap() ^= 1;
    assert_ne!(decode_rows(&changed).unwrap(), rows);

    let mut omitted = rows.clone();
    omitted.remove(3);
    assert!(encode_rows(&omitted).is_err(), "an omitted family");
    let mut misnamed = rows.clone();
    misnamed[3].0 = "label_fwd_renamed";
    assert!(encode_rows(&misnamed).is_err(), "a misnamed family");
    // Swap the header names `nodes` and `edges` (both valid, the same length, at bytes 7..12 and
    // 13..18): only the order check can refuse this.
    let mut swapped = bytes.clone();
    assert_eq!(&swapped[7..12], b"nodes");
    assert_eq!(&swapped[13..18], b"edges");
    swapped[7..12].copy_from_slice(b"edges");
    swapped[13..18].copy_from_slice(b"nodes");
    let refusal = decode_rows(&swapped).unwrap_err();
    assert!(
        refusal.contains("in order"),
        "the order check refused it: {refusal}"
    );
    assert!(decode_rows(&bytes[..10]).is_err(), "a truncated header");
    owned.close().unwrap();
}
