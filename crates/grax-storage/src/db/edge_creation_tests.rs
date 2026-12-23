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

/// Runs inside an edge creation on this thread, after every other write and just before the created
/// count is raised, once per armed injection.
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

/// The number a `meta` row holds; a missing row is a failure, not zero.
fn meta_row(db: &Database, key: &str) -> u64 {
    let rows = db.store_rows_for_test().unwrap();
    let (_, meta) = rows.iter().find(|(family, _)| *family == "meta").unwrap();
    let (_, value) = meta
        .iter()
        .find(|(name, _)| name == key.as_bytes())
        .unwrap_or_else(|| panic!("no meta row {key}"));
    u64::from_be_bytes(value.as_slice().try_into().unwrap())
}

fn plant_meta(db: &Database, key: &'static str, value: u64) {
    plant(
        db,
        CfId::Meta,
        LogicalValue::Utf8(key),
        LogicalValue::Bytes(&value.to_be_bytes()),
    );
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

#[test]
fn the_degree_bound_counts_creations_not_edge_ids() {
    let (owned, a, b) = two_nodes("created-bound");
    let db = owned.handle();
    db.create_edge(a, b, TY, PropMap::new()).unwrap();
    plant_meta(db, M_MAX_DEGREE_BASELINE, 5);
    plant_meta(db, M_MAX_DEGREE_BASELINE_CREATED, 1);
    plant_meta(db, M_NEXT_EDGE, 1_000);
    for _ in 0..3 {
        db.create_edge(a, a, TY, PropMap::new()).unwrap();
    }
    assert_eq!(db.max_degree_upper_bound().unwrap(), 5 + 2 * 3);
    owned.close().unwrap();
}

#[test]
fn every_creation_path_counts_and_the_count_survives_a_reopen() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("created-paths").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    let a = db.create_node(vec![], PropMap::new()).unwrap();
    // Ids far from the count, so one cannot stand in for the other.
    plant_meta(db, M_NEXT_EDGE, 500);

    db.create_edge(a, a, TY, PropMap::new()).unwrap();
    assert_eq!(meta_row(db, M_EDGES_CREATED), 1);
    let w = db.begin_write().unwrap();
    create(&w, false, a, a).unwrap();
    create(&w, false, a, a).unwrap();
    w.commit().unwrap();
    assert_eq!(meta_row(db, M_EDGES_CREATED), 3);
    let w = db.begin_write().unwrap();
    w.ingest(|batch| {
        for _ in 0..3 {
            batch.create_edge(a, a, TY, PropMap::new())?;
        }
        Ok(())
    })
    .unwrap();
    w.commit().unwrap();
    assert_eq!(meta_row(db, M_EDGES_CREATED), 6);
    // Not `close`, which would consume the cleanup authority the reopen needs.
    drop(owned);

    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::open(path)).unwrap();
    let db = owned.handle();
    assert_eq!(meta_row(db, M_EDGES_CREATED), 6);
    db.create_edge(a, a, TY, PropMap::new()).unwrap();
    assert_eq!(meta_row(db, M_EDGES_CREATED), 7);
    owned.close().unwrap();
}

#[test]
fn deleting_edges_never_lowers_the_created_count() {
    let (owned, a, b) = two_nodes("created-delete");
    let db = owned.handle();
    let edges: Vec<EdgeId> = (0..3)
        .map(|_| db.create_edge(a, b, TY, PropMap::new()).unwrap())
        .collect();
    db.delete_edge(edges[0]).unwrap();
    db.delete_edge(edges[1]).unwrap();
    assert_eq!(meta_row(db, M_EDGES_CREATED), 3);
    db.create_edge(a, b, TY, PropMap::new()).unwrap();
    assert_eq!(meta_row(db, M_EDGES_CREATED), 4);
    assert_eq!(meta_row(db, M_EDGE_COUNT), 2);
    owned.close().unwrap();
}

#[test]
fn a_commit_reported_as_failed_after_applying_keeps_the_count_with_its_edge() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("created-after-commit").unwrap(),
    );
    let plan = crate::FaultPlan::new();
    let owned = OwnedTemporaryDatabase::create(&authority, |path| {
        Database::create_with_fault_plan_for_test(path, plan.clone())
    })
    .unwrap();
    let db = owned.handle();
    let a = db.create_node(vec![], PropMap::new()).unwrap();
    plan.arm_after_commit_failure();
    assert!(db.create_edge(a, a, TY, PropMap::new()).is_err());
    // Not `close`, which would consume the cleanup authority the reopen needs.
    drop(owned);

    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::open(path)).unwrap();
    let db = owned.handle();
    let record = EdgeRecord {
        src: a,
        dst: a,
        ty: TY,
        props: Default::default(),
    };
    let rows = db.store_rows_for_test().unwrap();
    let (_, edges) = rows.iter().find(|(family, _)| *family == "edges").unwrap();
    assert_eq!(
        edges,
        &[(0u64.to_be_bytes().to_vec(), encode(&record).unwrap())]
    );
    for key in [M_NEXT_EDGE, M_EDGE_COUNT, M_EDGES_CREATED] {
        assert_eq!(meta_row(db, key), 1, "{key}");
    }
    owned.close().unwrap();
}

#[test]
fn a_created_count_that_cannot_be_raised_leaves_nothing_behind() {
    let full = u64::MAX.to_be_bytes();
    let short = [0; 7];
    for stored in [&full[..], &short[..]] {
        let (owned, a, b) = two_nodes("created-unraisable");
        let db = owned.handle();
        plant(
            db,
            CfId::Meta,
            LogicalValue::Utf8(M_EDGES_CREATED),
            LogicalValue::Bytes(stored),
        );
        let before = db.store_rows_for_test().unwrap();
        let typed = |error: &StorageError| match error {
            StorageError::CounterOverflow(name) => stored.len() == 8 && *name == M_EDGES_CREATED,
            StorageError::Codec(_) => stored.len() == 7,
            _ => false,
        };

        for bulk in [false, true] {
            let w = db.begin_write().unwrap();
            let error = create(&w, bulk, a, b).unwrap_err();
            assert!(typed(&error), "{error:?}");
            assert_rollback_only(db, w, &format!("{error:?}"), &before);
        }
        let seq = db.commit_seq().unwrap();
        let error = db.create_edge(a, b, TY, PropMap::new()).unwrap_err();
        assert!(typed(&error), "{error:?}");
        assert_eq!(db.commit_seq().unwrap(), seq);
        assert_eq!(db.store_rows_for_test().unwrap(), before);
        owned.close().unwrap();
    }
}

#[test]
fn each_edge_charges_its_logical_bytes() {
    for bulk in [false, true] {
        let (owned, a, b) = two_nodes("created-charge");
        let db = owned.handle();
        // One edge with no property, then a self-loop, which also charges its own counter.
        for (dst, charged) in [(b, (8, 174)), (a, (9, 194))] {
            let w = db.begin_write().unwrap();
            create(&w, bulk, a, dst).unwrap();
            assert_eq!(w.mutation_progress(), charged);
            w.commit().unwrap();
        }
        owned.close().unwrap();
    }
}
