//! A held read transaction resolves names through its own snapshot, on both execution paths.
//!
//! Names committed after the read opened must not leak into it through the shared dictionary
//! cache; a fresh read sees them.
#![forbid(unsafe_code)]

use grax::{
    params, Database, LabelId, PropMap, ReadTxn, ResultCell, ResultSet, Value, WriteLimits,
};
use grax_storage::{Catalog, RefCatalog, SnapshotRead};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};

const LABELS: &str = "MATCH (n) RETURN labels(n)";

fn open(tag: &str) -> OwnedTemporaryDatabase<Database> {
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
    OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap()
}

/// One node that carries label id 0 before any label name exists; storage accepts the id first.
fn seed_unnamed_label(db: &Database) {
    let w = db.storage().begin_write().unwrap();
    w.create_node(vec![LabelId(0)], PropMap::new()).unwrap();
    w.commit().unwrap();
}

/// Interns the first label name, which takes id 0, and publishes it to the shared cache.
fn name_the_label(db: &Database) {
    let w = db.storage().begin_write().unwrap();
    assert_eq!(w.intern_label("Person").unwrap(), LabelId(0));
    w.commit().unwrap();
}

fn label_lists(rows: impl IntoIterator<Item = Vec<ResultCell>>) -> Vec<Vec<String>> {
    rows.into_iter()
        .map(|row| match &row[0] {
            ResultCell::Value(Value::List(items)) => items
                .iter()
                .map(|item| match item {
                    Value::Str(name) => name.clone(),
                    other => panic!("expected a name, got {other:?}"),
                })
                .collect(),
            other => panic!("expected a list cell, got {other:?}"),
        })
        .collect()
}

fn drain(mut result: ResultSet) -> Vec<Vec<ResultCell>> {
    let mut rows = Vec::new();
    while let Some(batch) = result.next_batch().unwrap() {
        rows.extend(batch);
    }
    result.close();
    rows
}

#[test]
fn held_read_does_not_see_a_name_committed_after_it_opened_on_either_path() {
    let owned = open("held-read-names");
    let db = owned.handle();
    seed_unnamed_label(db);

    // Eager path first, then the same held transaction moves into the streaming path.
    let held = db.begin_read().unwrap();
    name_the_label(db);
    assert_eq!(
        label_lists(held.run(LABELS, params! {}).unwrap().rows),
        vec![Vec::<String>::new()],
        "an eager read on the held snapshot cannot name a label committed after it opened"
    );
    assert_eq!(
        label_lists(drain(held.stream(LABELS, params! {}).unwrap())),
        vec![Vec::<String>::new()],
        "the streaming path resolves through the held snapshot too"
    );

    let fresh = db.begin_read().unwrap();
    assert_eq!(
        label_lists(fresh.run(LABELS, params! {}).unwrap().rows),
        vec![vec!["Person".to_owned()]]
    );
    assert_eq!(
        label_lists(drain(fresh.stream(LABELS, params! {}).unwrap())),
        vec![vec!["Person".to_owned()]]
    );
    owned.close().unwrap();
}

#[test]
fn held_read_accessor_borrows_its_snapshot_and_ignores_later_commits() {
    let owned = open("held-read-accessor");
    let db = owned.handle();
    let held = db.begin_read().unwrap();

    // Pins the return type the streaming path takes its execution catalog from.
    let held_catalog: RefCatalog<'_, SnapshotRead> = held.catalog();

    let (label, rel, prop) = {
        let mut w = db.begin_write().unwrap();
        w.run("CREATE (:Later {later: 1})-[:LATER]->(:Later)", params! {})
            .unwrap();
        let cat = w.catalog();
        let ids = (
            cat.label_id("Later").unwrap().unwrap(),
            cat.reltype_id("LATER").unwrap().unwrap(),
            cat.propkey_id("later").unwrap().unwrap(),
        );
        drop(cat);
        w.commit().unwrap();
        ids
    };
    assert_eq!(held_catalog.label_id("Later").unwrap(), None);
    assert_eq!(held_catalog.label_name(label).unwrap(), None);
    assert_eq!(held_catalog.reltype_id("LATER").unwrap(), None);
    assert_eq!(held_catalog.reltype_name(rel).unwrap(), None);
    assert_eq!(held_catalog.propkey_id("later").unwrap(), None);
    assert_eq!(held_catalog.propkey_name(prop).unwrap(), None);

    let fresh: ReadTxn = db.begin_read().unwrap();
    let fresh_catalog = fresh.catalog();
    assert_eq!(fresh_catalog.label_id("Later").unwrap(), Some(label));
    assert_eq!(
        fresh_catalog.label_name(label).unwrap().as_deref(),
        Some("Later")
    );
    assert_eq!(fresh_catalog.reltype_id("LATER").unwrap(), Some(rel));
    assert_eq!(
        fresh_catalog.reltype_name(rel).unwrap().as_deref(),
        Some("LATER")
    );
    assert_eq!(fresh_catalog.propkey_id("later").unwrap(), Some(prop));
    assert_eq!(
        fresh_catalog.propkey_name(prop).unwrap().as_deref(),
        Some("later")
    );
    drop(fresh);
    drop(held);
    owned.close().unwrap();
}

/// With one read slot, the held transaction is the only snapshot there can be: a path that opened a
/// second one (an owning catalog, say) would be refused, and a refusal is not a pass.
#[test]
fn held_read_needs_no_second_snapshot_on_either_path() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("held-read-slot").unwrap());
    let limits = WriteLimits {
        max_open_read_txns: 1,
        ..WriteLimits::default()
    };
    let owned = OwnedTemporaryDatabase::create(&authority, |path| {
        Database::create_with_limits(path, limits)
    })
    .unwrap();
    let db = owned.handle();
    // The background scheduler reads through counted snapshots that would contend for the one slot.
    db.begin_shutdown();
    db.join().unwrap();
    seed_unnamed_label(db);

    let held = db.begin_read().unwrap();
    assert!(
        db.begin_read().is_err(),
        "the held read occupies the only slot"
    );
    assert_eq!(held.run(LABELS, params! {}).unwrap().rows.len(), 1);
    assert_eq!(drain(held.stream(LABELS, params! {}).unwrap()).len(), 1);
    owned.close().unwrap();
}
