//! A write whose governed growth is refused fails with the typed resource error, changes nothing
//! that was committed, and leaves the database able to commit the next write.
#![cfg(unix)]

use grax_core::{DatabaseId, MemoryOwner, PropKeyId, RelTypeId, Reservation, ResourceLimit, Value};
use grax_storage::{Database, StorageError, TopologyReadProduct, WriteTxn};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use std::collections::BTreeMap;
use std::fmt::Debug;

type Props = BTreeMap<PropKeyId, Value>;

/// The accumulator's reservation for the three new keys of a first edge: two degrees and a
/// relationship-type count, 64 bytes each.
const ACCUMULATOR_BYTES: usize = 3 * 64;

fn open(tag: &str) -> OwnedTemporaryDatabase<Database> {
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
    OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap()
}

/// Occupy all of the governor's headroom except `keep` bytes.
fn squeeze(db: &Database, keep: usize) -> Reservation {
    let gov = db.governor();
    let free = gov.cap() - gov.in_use();
    gov.try_reserve(MemoryOwner::Query, free - keep).unwrap()
}

fn overlay(db: &Database) -> usize {
    db.governor().in_use_by(MemoryOwner::WriteOverlay)
}

/// Commit sequence, node count and edge count: what a refused write must leave alone.
fn committed(db: &Database) -> (u64, u64, u64) {
    let seq = db.commit_seq().unwrap();
    (seq, db.node_count().unwrap(), db.edge_count().unwrap())
}

/// The write-overlay refusal carried by `result`.
fn refusal<T: Debug>(result: Result<T, StorageError>) -> ResourceLimit {
    match result {
        Err(StorageError::Resource(limit)) if limit.owner == MemoryOwner::WriteOverlay => {
            assert_eq!(limit.in_use, limit.cap, "the refusal consumed all headroom");
            limit
        }
        other => panic!("expected a refused write charge, got {other:?}"),
    }
}

/// The poisoned transaction commits nothing and returns the stored refusal; the governor then
/// holds nothing for it.
fn assert_rolled_back(
    db: &Database,
    w: WriteTxn<'_>,
    limit: &ResourceLimit,
    before: (u64, u64, u64),
) {
    assert!(w.is_poisoned());
    assert!(matches!(w.commit(), Err(StorageError::Resource(stored)) if &stored == limit));
    assert_eq!(overlay(db), 0);
    assert_eq!(committed(db), before);
}

fn assert_next_write_commits(db: &Database, before: (u64, u64, u64)) {
    let next = db.begin_write().unwrap();
    next.create_node(vec![], Props::new()).unwrap();
    next.commit().unwrap();
    assert_eq!(committed(db), (before.0 + 1, before.1 + 1, before.2));
}

#[test]
fn first_charge_refused_is_typed_and_poisons() {
    let owned = open("refusal-first");
    let db = owned.handle();
    let before = committed(db);
    let w = db.begin_write().unwrap();
    let squeeze = squeeze(db, 0);
    assert!(db
        .governor()
        .try_reserve(MemoryOwner::WriteOverlay, 1)
        .is_err());
    let limit = refusal(w.create_node(vec![], Props::new()));
    assert_eq!(w.mutation_progress(), (0, 0));
    assert_eq!(overlay(db), 0);
    drop(squeeze);
    assert_rolled_back(db, w, &limit, before);
    assert_next_write_commits(db, before);
    owned.close().unwrap();
}

#[test]
fn growth_refused_after_a_charged_prefix() {
    let owned = open("refusal-prefix");
    let db = owned.handle();
    let before = committed(db);
    let w = db.begin_write().unwrap();
    w.create_node(vec![], Props::new()).unwrap();
    let prefix = w.mutation_progress();
    let held = overlay(db);
    assert!(
        held > 0 && held == prefix.1 as usize,
        "a charged prefix is held"
    );
    let squeeze = squeeze(db, 0);
    let limit = refusal(w.create_node(vec![], Props::new()));
    assert_eq!(w.mutation_progress(), prefix);
    assert_eq!(overlay(db), held);
    drop(squeeze);
    assert_rolled_back(db, w, &limit, before);
    assert_next_write_commits(db, before);
    owned.close().unwrap();
}

#[test]
fn ingest_charge_refused_after_accumulator_admission() {
    let owned = open("refusal-ingest");
    let db = owned.handle();
    let before = committed(db);
    let rows = db.store_rows_for_test().unwrap();
    let w = db.begin_write().unwrap();
    let a = w.create_node(vec![], Props::new()).unwrap();
    let b = w.create_node(vec![], Props::new()).unwrap();
    let progress = w.mutation_progress();
    let held = overlay(db);
    assert!(
        held > 0 && held == progress.1 as usize,
        "a charged prefix is held"
    );
    let squeeze = squeeze(db, ACCUMULATOR_BYTES);
    let gov = db.governor();
    assert!(gov
        .try_reserve(MemoryOwner::WriteOverlay, ACCUMULATOR_BYTES + 1)
        .is_err());
    drop(
        gov.try_reserve(MemoryOwner::WriteOverlay, ACCUMULATOR_BYTES)
            .unwrap(),
    );
    let limit = refusal(w.ingest(|batch| batch.create_edge(a, b, RelTypeId(0), Props::new())));
    assert_eq!(w.mutation_progress(), progress);
    assert_eq!(
        overlay(db),
        held,
        "the flush released the accumulator's reservation"
    );
    // The accumulator was admitted and flushed, so the refusal is the pending charge and the
    // transaction's reads stay available.
    {
        let read = w.local_read();
        assert_eq!(read.degree(a.get(), 0, Some(0)).unwrap(), 1);
        assert!(read.node(b, DatabaseId(0)).unwrap().is_some());
    }
    drop(squeeze);
    assert_rolled_back(db, w, &limit, before);
    assert_eq!(db.store_rows_for_test().unwrap(), rows);
    assert_next_write_commits(db, before);
    owned.close().unwrap();
}

#[test]
fn a_refused_write_leaves_rows_and_counters_unchanged_and_the_next_write_commits() {
    let owned = open("refusal-unchanged");
    let db = owned.handle();
    let mut props = Props::new();
    props.insert(PropKeyId(1), Value::Int(7));
    let keep = db.create_node(vec![], props).unwrap();
    let before = committed(db);
    let rows = db.store_rows_for_test().unwrap();
    let w = db.begin_write().unwrap();
    let staged = w.create_node(vec![], Props::new()).unwrap();
    assert!(overlay(db) > 0 && overlay(db) == w.mutation_progress().1 as usize);
    let squeeze = squeeze(db, 0);
    let limit = refusal(w.create_node(vec![], Props::new()));
    drop(squeeze);
    assert_rolled_back(db, w, &limit, before);
    assert_eq!(db.store_rows_for_test().unwrap(), rows);
    assert!(
        db.node(staged).unwrap().is_none(),
        "the staged prefix was rolled back"
    );
    let kept = db.node(keep).unwrap().unwrap();
    assert!(matches!(kept.props.get(&PropKeyId(1)), Some(Value::Int(7))));
    assert_next_write_commits(db, before);
    owned.close().unwrap();
}

#[test]
fn a_refused_write_leaves_reads_available() {
    let owned = open("refusal-reads");
    let db = owned.handle();
    let keep = db.create_node(vec![], Props::new()).unwrap();
    let w = db.begin_write().unwrap();
    let staged = w.create_node(vec![], Props::new()).unwrap();
    assert!(overlay(db) > 0 && overlay(db) == w.mutation_progress().1 as usize);
    let squeeze = squeeze(db, 0);
    refusal(w.create_node(vec![], Props::new()));
    assert!(w.is_poisoned());
    {
        // The refused node was already written into the transaction before its charge failed.
        let read = w.local_read();
        assert!(read.node(keep, DatabaseId(0)).unwrap().is_some());
        assert!(read.node(staged, DatabaseId(0)).unwrap().is_some());
        assert_eq!(read.node_count().unwrap(), 3);
    }
    drop((squeeze, w));
    assert_eq!(db.node_count().unwrap(), 1);
    owned.close().unwrap();
}

#[test]
fn commit_returns_the_stored_refusal() {
    let owned = open("refusal-stored");
    let db = owned.handle();
    let before = committed(db);
    let w = db.begin_write().unwrap();
    let squeeze = squeeze(db, 0);
    let limit = refusal(w.create_node(vec![], Props::new()));
    // With headroom restored a fresh charge would succeed, so only a stored refusal can fail here.
    drop(squeeze);
    let again = w.create_node(vec![], Props::new());
    assert!(matches!(again, Err(StorageError::Resource(ref stored)) if stored == &limit));
    let ingest = w.ingest(|_| Ok(()));
    assert!(matches!(ingest, Err(StorageError::Resource(ref stored)) if stored == &limit));
    assert_rolled_back(db, w, &limit, before);
    owned.close().unwrap();
}
