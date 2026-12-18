//! A committed transaction is visible after a reopen in full, row for row: the rows of every
//! family differ from the rows before it by exactly the change the set defines, and a reopen
//! shows the same rows. Each store is compared with its own earlier rows.

mod commit_matrix;

use commit_matrix::{
    assert_inventory, diff,
    sets::{apply, Set, SETS},
};
use grax_storage::Database;
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};

fn commit_is_whole(set: &Set) {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("commit-whole").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    (set.setup)(db);
    assert_eq!(
        db.commit_seq().unwrap(),
        set.setup_commits,
        "{}: setup commits",
        set.name
    );
    let before = db.store_rows_for_test().unwrap();
    assert_inventory(&before);

    assert_eq!(
        apply(db, &set.mutation).unwrap(),
        set.setup_commits + 1,
        "{}: one commit",
        set.name
    );
    assert_eq!(db.commit_seq().unwrap(), set.setup_commits + 1);
    let after = db.store_rows_for_test().unwrap();
    assert_inventory(&after);
    let expected = (set.expected)();
    assert_eq!(
        diff(&before, &after),
        expected,
        "{}: rows after the commit",
        set.name
    );
    db.verify_consistency_for_test().unwrap();
    drop(owned);

    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::open(path)).unwrap();
    let reopened = owned.handle().store_rows_for_test().unwrap();
    assert_eq!(
        reopened, after,
        "{}: a reopen shows the same rows",
        set.name
    );
    assert_eq!(
        diff(&before, &reopened),
        expected,
        "{}: rows after the reopen",
        set.name
    );
    assert_eq!(owned.handle().commit_seq().unwrap(), set.setup_commits + 1);
    owned.close().unwrap();
}

#[test]
fn a_graph_write_is_whole_after_the_commit_and_after_a_reopen() {
    commit_is_whole(&SETS[0]);
}

#[test]
fn an_index_bearing_graph_write_is_whole_after_the_commit_and_after_a_reopen() {
    commit_is_whole(&SETS[1]);
}

#[test]
fn a_registration_is_whole_after_the_commit_and_after_a_reopen() {
    commit_is_whole(&SETS[2]);
}

#[test]
fn a_bulk_delete_is_whole_after_the_commit_and_after_a_reopen() {
    commit_is_whole(&SETS[3]);
}

/// An unexpected row change in a family the set leaves alone makes the comparison fail, so the
/// comparison is sensitive to every family it observes.
#[test]
fn a_stray_row_in_an_unaffected_family_fails_the_comparison() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("commit-stray").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    let set = &SETS[0];
    (set.setup)(db);
    let before = db.store_rows_for_test().unwrap();
    apply(db, &set.mutation).unwrap();
    let mut after = db.store_rows_for_test().unwrap();
    assert_eq!(diff(&before, &after), (set.expected)());
    let family = after
        .iter_mut()
        .find(|(name, _)| *name == "label_fwd")
        .unwrap();
    family.1.push((b"stray".to_vec(), vec![0, 0, 0, 9]));
    assert_ne!(diff(&before, &after), (set.expected)());
}
