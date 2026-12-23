//! A failure after edge creation has allocated its id leaves the transaction rollback-only.

use std::cell::RefCell;
use std::panic::{catch_unwind, AssertUnwindSafe};

use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};

use super::*;

const TY: RelTypeId = RelTypeId(0);
const UNWOUND: &str = "edge creation unwound before it completed";

enum Injection {
    Fail(StorageError),
    Panic,
}

thread_local! {
    static INJECTION: RefCell<Option<Injection>> = const { RefCell::new(None) };
}

/// Runs as the last step of an edge creation on this thread, once per armed injection.
pub(super) fn at_end_of_creation() -> Result<(), StorageError> {
    match INJECTION.with(|slot| slot.borrow_mut().take()) {
        None => Ok(()),
        Some(Injection::Fail(error)) => Err(error),
        Some(Injection::Panic) => panic!("injected panic at the end of edge creation"),
    }
}

fn arm(injection: Injection) {
    INJECTION.with(|slot| *slot.borrow_mut() = Some(injection));
}

/// A store with two nodes and no edge.
fn two_nodes(tag: &str) -> (OwnedTemporaryDatabase<Database>, NodeId, NodeId) {
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    let a = db.create_node(vec![], PropMap::new()).unwrap();
    let b = db.create_node(vec![], PropMap::new()).unwrap();
    (owned, a, b)
}

/// Commits one raw row, to set up a counter no public write can reach.
fn plant(db: &Database, family: CfId, key: LogicalValue<'_>, value: LogicalValue<'_>) {
    let w = db.begin_write().unwrap();
    {
        let mut tables = w.batch_core().unwrap();
        tables.blind_put(family, key, value).unwrap();
    }
    w.commit().unwrap();
}

/// Creates one edge `a -> b`, explicitly or in a bulk ingest.
fn create(w: &WriteTxn<'_>, bulk: bool, a: NodeId, b: NodeId) -> Result<EdgeId, StorageError> {
    if bulk {
        w.ingest(|batch| batch.create_edge(a, b, TY, PropMap::new()))
    } else {
        w.create_edge(a, b, TY, PropMap::new())
    }
}

/// Reads through an already held handle and a new one, then `commit`, all give `expected`, and the
/// store holds `before`.
fn assert_rollback_only(db: &Database, w: WriteTxn<'_>, expected: &str, before: &StoreRows) {
    assert!(w.is_poisoned());
    {
        let held = w.local_read();
        for read in [held.edge_count(), w.local_read().node_count()] {
            assert_eq!(format!("{:?}", read.unwrap_err()), expected);
        }
    }
    let error = w.commit().unwrap_err();
    assert_eq!(format!("{error:?}"), expected);
    assert_eq!(&db.store_rows_for_test().unwrap(), before);
}

/// The edge count is the first one raised after the id allocation: only the id has advanced.
#[test]
fn a_malformed_edge_count_leaves_the_transaction_rollback_only() {
    for bulk in [false, true] {
        let (owned, a, b) = two_nodes("half-edge-malformed");
        let db = owned.handle();
        plant(
            db,
            CfId::Meta,
            LogicalValue::Utf8(M_EDGE_COUNT),
            LogicalValue::Bytes(&[0; 7]),
        );
        let before = db.store_rows_for_test().unwrap();

        let w = db.begin_write().unwrap();
        let held = w.local_read();
        let error = create(&w, bulk, a, b).unwrap_err();
        assert!(matches!(error, StorageError::Codec(_)), "{error:?}");
        let expected = format!("{error:?}");
        assert_eq!(format!("{:?}", held.node_count().unwrap_err()), expected);
        assert_rollback_only(db, w, &expected, &before);
        owned.close().unwrap();
    }
}

#[test]
fn a_late_creation_failure_keeps_its_own_error() {
    for bulk in [false, true] {
        for injected in [
            StorageError::NoSpace,
            StorageError::Corrupt("injected".into()),
        ] {
            let (owned, a, b) = two_nodes("half-edge-late-error");
            let db = owned.handle();
            let before = db.store_rows_for_test().unwrap();
            let expected = format!("{injected:?}");

            let w = db.begin_write().unwrap();
            arm(Injection::Fail(injected));
            let error = create(&w, bulk, a, b).unwrap_err();
            assert_eq!(format!("{error:?}"), expected);
            assert_rollback_only(db, w, &expected, &before);
            owned.close().unwrap();
        }
    }
}

#[test]
fn a_caught_panic_in_edge_creation_leaves_the_transaction_rollback_only() {
    let expected = format!("{:?}", StorageError::CounterOverflow(UNWOUND));
    for bulk in [false, true] {
        let (owned, a, b) = two_nodes("half-edge-panic");
        let db = owned.handle();
        let before = db.store_rows_for_test().unwrap();

        let w = db.begin_write().unwrap();
        arm(Injection::Panic);
        if bulk {
            // Caught inside the closure, so the flush succeeds and the batch's drop adds nothing.
            w.ingest(|batch| {
                let caught = catch_unwind(AssertUnwindSafe(|| {
                    batch.create_edge(a, b, TY, PropMap::new())
                }));
                assert!(caught.is_err());
                Ok(())
            })
            .unwrap();
        } else {
            let caught = catch_unwind(AssertUnwindSafe(|| create(&w, false, a, b)));
            assert!(caught.is_err());
        }
        assert_rollback_only(db, w, &expected, &before);
        owned.close().unwrap();
    }
}

#[test]
fn an_explicit_counter_overflow_after_allocation_refuses_the_commit() {
    let degree = |a: NodeId| k_degree(a.get(), 0, TY.get());
    for counter in ["stat_edge_count", "degree"] {
        let (owned, a, b) = two_nodes("half-edge-overflow");
        let db = owned.handle();
        let max = u64::MAX.to_be_bytes();
        let name = if counter == "degree" {
            let key = degree(a);
            plant(
                db,
                CfId::Degree,
                LogicalValue::Bytes(&key),
                LogicalValue::U64(u64::MAX),
            );
            "degree"
        } else {
            plant(
                db,
                CfId::Meta,
                LogicalValue::Utf8(M_EDGE_COUNT),
                LogicalValue::Bytes(&max),
            );
            M_EDGE_COUNT
        };
        let before = db.store_rows_for_test().unwrap();
        let expected = format!("{:?}", StorageError::CounterOverflow(name));

        let w = db.begin_write().unwrap();
        let error = create(&w, false, a, b).unwrap_err();
        assert_eq!(format!("{error:?}"), expected);
        assert_rollback_only(db, w, &expected, &before);
        owned.close().unwrap();
    }
}

#[test]
fn edge_id_exhaustion_is_retryable_only_outside_a_bulk_ingest() {
    for bulk in [false, true] {
        let (owned, a, b) = two_nodes("half-edge-allocator");
        let db = owned.handle();
        plant(
            db,
            CfId::Meta,
            LogicalValue::Utf8(M_NEXT_EDGE),
            LogicalValue::Bytes(&(u64::MAX - 1).to_be_bytes()),
        );
        let before = db.store_rows_for_test().unwrap();
        let expected = format!("{:?}", StorageError::CounterOverflow(M_NEXT_EDGE));

        let w = db.begin_write().unwrap();
        let first = create(&w, bulk, a, b).unwrap();
        let error = create(&w, bulk, a, b).unwrap_err();
        assert_eq!(format!("{error:?}"), expected);
        if bulk {
            assert_rollback_only(db, w, &expected, &before);
        } else {
            w.commit().unwrap();
            assert_eq!(db.edge(first).unwrap().unwrap().id, first);
            assert_eq!(db.edge_count().unwrap(), 1);
        }
        owned.close().unwrap();
    }
}

#[test]
fn ingest_returns_the_creation_error_when_the_flush_fails_too() {
    let (owned, a, b) = two_nodes("half-edge-flush");
    let db = owned.handle();
    plant(
        db,
        CfId::StatReltypeCount,
        LogicalValue::U32(TY.get()),
        LogicalValue::U64(u64::MAX),
    );
    let before = db.store_rows_for_test().unwrap();
    let expected = format!("{:?}", StorageError::NoSpace);

    let w = db.begin_write().unwrap();
    let error = w
        .ingest(|batch| {
            batch.create_edge(a, b, TY, PropMap::new())?;
            arm(Injection::Fail(StorageError::NoSpace));
            batch.create_edge(a, b, TY, PropMap::new())
        })
        .unwrap_err();
    assert_eq!(format!("{error:?}"), expected);
    assert_rollback_only(db, w, &expected, &before);
    owned.close().unwrap();
}
