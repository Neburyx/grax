//! A write that fails or unwinds after staging a row leaves the transaction rollback-only; one that
//! staged nothing can be retried.

use std::panic::{catch_unwind, resume_unwind, AssertUnwindSafe};

use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};

use super::*;

const TY: RelTypeId = RelTypeId(0);
const LABEL: LabelId = LabelId(0);
const OTHER: LabelId = LabelId(1);
const PROP: PropKeyId = PropKeyId(0);
const SECOND: PropKeyId = PropKeyId(1);
const INDEX: IndexId = IndexId(7);
const GENERATION: Generation = Generation(1);
const ORDER_KEY: &[u8] = b"key";
const INGEST_UNWOUND: &str = "ingest closure unwound before its deferred counters were flushed";

type Write = fn(&WriteTxn<'_>, &Fixture) -> Result<(), StorageError>;

struct Fixture {
    /// Carries [`LABEL`], both properties and no relationship.
    lone: NodeId,
    /// Source of `edge` and of a self-loop.
    hub: NodeId,
    other: NodeId,
    edge: EdgeId,
}

/// A store whose `(LABEL, PROP)` is indexed, so node writes also stage index rows.
fn fixture(db: &Database) -> Fixture {
    db.create_index(LABEL, PROP).unwrap();
    let props: PropMap = [(PROP, Value::Int(1)), (SECOND, Value::Int(2))]
        .into_iter()
        .collect();
    let lone = db.create_node(vec![LABEL], props.clone()).unwrap();
    let hub = db.create_node(vec![LABEL], props).unwrap();
    let other = db.create_node(vec![], PropMap::new()).unwrap();
    let edge = db.create_edge(hub, other, TY, PropMap::new()).unwrap();
    db.create_edge(hub, hub, TY, PropMap::new()).unwrap();
    let w = db.begin_write().unwrap();
    w.prop_index_insert(INDEX, GENERATION, ORDER_KEY, lone)
        .unwrap();
    w.commit().unwrap();
    Fixture {
        lone,
        hub,
        other,
        edge,
    }
}

fn owned(tag: &str) -> OwnedTemporaryDatabase<Database> {
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
    OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap()
}

/// Runs a bulk create, catching an unwind inside the closure so that the counter flush still runs,
/// then lets it continue.
fn bulk(
    w: &WriteTxn<'_>,
    create: impl FnOnce(&mut Batch<'_, '_>) -> Result<(), StorageError>,
) -> Result<(), StorageError> {
    let mut unwound = None;
    let result = w.ingest(|batch| {
        catch_unwind(AssertUnwindSafe(|| create(batch))).unwrap_or_else(|payload| {
            unwound = Some(payload);
            Ok(())
        })
    });
    if let Some(payload) = unwound {
        resume_unwind(payload);
    }
    result
}

fn node_props() -> PropMap {
    [(PROP, Value::Int(3))].into_iter().collect()
}

/// Every write that stages more than one row.
const WRITES: [(&str, Write); 18] = [
    ("intern_label", |w, _| w.intern_label("new").map(drop)),
    ("intern_reltype", |w, _| w.intern_reltype("new").map(drop)),
    ("intern_propkey", |w, _| w.intern_propkey("new").map(drop)),
    ("create_node", |w, _| {
        w.create_node(vec![LABEL], node_props()).map(drop)
    }),
    ("bulk create_node", |w, _| {
        bulk(w, |b| b.create_node(vec![LABEL], node_props()).map(drop))
    }),
    ("create_edge", |w, f| {
        w.create_edge(f.lone, f.other, TY, PropMap::new()).map(drop)
    }),
    ("bulk create_edge", |w, f| {
        bulk(w, |b| {
            b.create_edge(f.lone, f.other, TY, PropMap::new()).map(drop)
        })
    }),
    ("delete_edge", |w, f| w.delete_edge(f.edge)),
    ("delete_node", |w, f| w.delete_node(f.lone)),
    ("detach_delete", |w, f| w.detach_delete(f.hub)),
    ("add_label", |w, f| w.add_label(f.lone, OTHER)),
    ("remove_label", |w, f| w.remove_label(f.lone, LABEL)),
    ("set_node_prop", |w, f| {
        w.set_node_prop(f.lone, PROP, Value::Int(9))
    }),
    ("remove_node_prop", |w, f| w.remove_node_prop(f.lone, PROP)),
    ("prop_index_insert", |w, f| {
        w.prop_index_insert(INDEX, GENERATION, b"new", f.hub)
    }),
    ("prop_index_remove", |w, f| {
        w.prop_index_remove(INDEX, GENERATION, ORDER_KEY, f.lone)
    }),
    ("create_index", |w, _| {
        w.create_index_impl(OTHER, PROP).map(drop)
    }),
    ("drop_index", |w, _| {
        w.drop_index_impl(LABEL, PROP).map(drop)
    }),
];

/// Reads and `commit` give `expected`, and the store holds `before`.
fn assert_rollback_only(db: &Database, w: WriteTxn<'_>, expected: &str, before: &StoreRows) {
    assert!(w.is_poisoned(), "{expected}");
    let read = w.local_read().node_count().unwrap_err();
    assert_eq!(format!("{read:?}"), expected);
    let commit = w.commit().unwrap_err();
    assert_eq!(format!("{commit:?}"), expected);
    assert_eq!(&db.store_rows_for_test().unwrap(), before);
}

/// Fails or unwinds `write` once after every number of rows it stages, from none to all but one.
fn sweep(name: &str, write: Write, unwind: bool) {
    let mut rows = 0;
    loop {
        let owned = owned("partial-write");
        let db = owned.handle();
        let f = fixture(db);
        let before = db.store_rows_for_test().unwrap();
        let w = db.begin_write().unwrap();
        let injected = (!unwind).then_some(StorageError::NoSpace);
        w.session().staged_rows().fail_after(rows, injected);
        let outcome = catch_unwind(AssertUnwindSafe(|| write(&w, &f)));
        if w.session().staged_rows().disarm() {
            outcome.unwrap().unwrap();
            break;
        }
        match &outcome {
            Ok(result) => assert!(
                matches!(result, Err(StorageError::NoSpace)) && !unwind,
                "{name} after {rows}: {result:?}"
            ),
            Err(_) => assert!(unwind, "{name} after {rows}"),
        }
        if rows == 0 {
            assert!(!w.is_poisoned(), "{name}: nothing was staged");
            write(&w, &f).unwrap();
            w.commit().unwrap();
        } else {
            let expected = if !unwind {
                StorageError::NoSpace
            } else if matches!(
                w.local_read().node_count(),
                Err(StorageError::CounterOverflow(INGEST_UNWOUND))
            ) {
                // The unwind came from the counter flush itself, after the closure.
                assert_eq!(name, "bulk create_edge");
                StorageError::CounterOverflow(INGEST_UNWOUND)
            } else {
                StorageError::CounterOverflow("a write unwound before it completed")
            };
            assert_rollback_only(db, w, &format!("{expected:?}"), &before);
        }
        owned.close().unwrap();
        rows += 1;
    }
    assert!(rows >= 2, "{name} stages {rows} row(s)");
}

#[test]
fn an_error_after_a_staged_row_leaves_the_transaction_rollback_only() {
    for (name, write) in WRITES {
        sweep(name, write, false);
    }
}

#[test]
fn an_unwind_after_a_staged_row_leaves_the_transaction_rollback_only() {
    for (name, write) in WRITES {
        sweep(name, write, true);
    }
}

/// Removing a property reads the index only after the node record is staged.
#[test]
fn a_failed_index_read_after_the_node_is_staged_keeps_its_own_error() {
    let owned = owned("partial-write-index-read");
    let db = owned.handle();
    let f = fixture(db);
    let w = db.begin_write().unwrap();
    {
        let mut tables = w.batch().unwrap();
        let (index_id, generation) =
            batch_lookup_index_definition(&tables, LABEL.get(), PROP.get())
                .unwrap()
                .unwrap();
        tables
            .blind_put(
                CfId::IndexCatalog,
                LogicalValue::Bytes(&k_gen(index_id, generation)),
                LogicalValue::Bytes(b"not a catalog row"),
            )
            .unwrap();
    }
    w.commit().unwrap();
    let before = db.store_rows_for_test().unwrap();

    let w = db.begin_write().unwrap();
    let error = w.remove_node_prop(f.lone, PROP).unwrap_err();
    assert!(
        matches!(error, StorageError::Codec(_) | StorageError::Corrupt(_)),
        "{error:?}"
    );
    assert_eq!(w.mutation_progress(), (0, 0), "nothing is charged");
    assert_rollback_only(db, w, &format!("{error:?}"), &before);
    owned.close().unwrap();
}

/// A relationship row that names an edge between other nodes makes the node still look connected
/// after its relationships are gone: a detach-delete reports a damaged store. A plain delete cannot
/// tell that row from a relationship and refuses as it does for any connected node.
#[test]
fn a_detach_delete_that_fails_at_the_node_leaves_the_transaction_rollback_only() {
    let owned = owned("partial-write-detach");
    let db = owned.handle();
    let f = fixture(db);
    db.plant_stray_adjacency_for_test(f.lone, TY, f.edge)
        .unwrap();
    let before = db.store_rows_for_test().unwrap();

    let w = db.begin_write().unwrap();
    let plain = w.delete_node(f.lone).unwrap_err();
    assert!(matches!(plain, StorageError::NodeHasEdges(_)), "{plain:?}");
    assert!(!w.is_poisoned(), "nothing was staged");
    let error = w.detach_delete(f.lone).unwrap_err();
    assert!(matches!(error, StorageError::Corrupt(_)), "{error:?}");
    assert_rollback_only(db, w, &format!("{error:?}"), &before);

    let auto_commit = db.detach_delete(f.lone).unwrap_err();
    assert!(
        matches!(auto_commit, StorageError::Corrupt(_)),
        "{auto_commit:?}"
    );
    assert_eq!(db.store_rows_for_test().unwrap(), before);
    owned.close().unwrap();
}

/// A relationship row that names a relationship with no record is damage too. As the only row, it
/// is found before anything is staged. A plain relationship delete of that id still finds nothing.
#[test]
fn a_detach_delete_that_finds_a_row_with_no_relationship_reports_a_damaged_store() {
    let owned = owned("partial-write-detach-absent");
    let db = owned.handle();
    let f = fixture(db);
    let absent = EdgeId(u64::MAX - 1);
    db.plant_stray_adjacency_for_test(f.lone, TY, absent)
        .unwrap();
    let before = db.store_rows_for_test().unwrap();

    let w = db.begin_write().unwrap();
    let plain = w.delete_edge(absent).unwrap_err();
    assert!(matches!(plain, StorageError::MissingEdge(_)), "{plain:?}");
    let error = w.detach_delete(f.lone).unwrap_err();
    assert!(matches!(error, StorageError::Corrupt(_)), "{error:?}");
    assert!(!w.is_poisoned(), "nothing was staged");
    drop(w);
    assert_eq!(db.store_rows_for_test().unwrap(), before);
    owned.close().unwrap();
}

/// A bulk ingest whose counter flush fails, or that unwinds, after an earlier failure keeps the
/// earlier error, and reads stop because the counters are incomplete.
#[test]
fn a_failed_or_skipped_counter_flush_keeps_the_first_error() {
    for unwind in [false, true] {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("partial-write-first-error").unwrap(),
        );
        // Room for the first edge's charge only.
        let limits = WriteLimits {
            max_write_mutations: 10,
            ..WriteLimits::default()
        };
        let owned = OwnedTemporaryDatabase::create(&authority, |path| {
            Database::create_with_limits(path, limits)
        })
        .unwrap();
        let db = owned.handle();
        let a = db.create_node(vec![], PropMap::new()).unwrap();
        let b = db.create_node(vec![], PropMap::new()).unwrap();

        let w = db.begin_write().unwrap();
        let outcome = catch_unwind(AssertUnwindSafe(|| {
            w.ingest(|batch| {
                batch.create_edge(a, b, TY, PropMap::new())?;
                let refused = batch.create_edge(a, b, TY, PropMap::new());
                assert!(matches!(refused, Err(StorageError::WriteTooLarge { .. })));
                if unwind {
                    panic!("injected panic in the ingest closure");
                }
                // The next row written is the flush's first.
                w.session()
                    .staged_rows()
                    .fail_after(0, Some(StorageError::NoSpace));
                Ok(())
            })
        }));
        if !unwind {
            let returned = outcome.unwrap();
            assert!(
                matches!(returned, Err(StorageError::WriteTooLarge { .. })),
                "{returned:?}"
            );
        }
        for error in [
            w.local_read().edge_count().unwrap_err(),
            w.commit().unwrap_err(),
        ] {
            assert!(
                matches!(error, StorageError::WriteTooLarge { .. }),
                "unwind {unwind}: {error:?}"
            );
        }
        owned.close().unwrap();
    }
}

#[test]
fn a_refusal_before_anything_is_staged_can_be_retried() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("partial-write-refusals").unwrap(),
    );
    let limits = WriteLimits {
        max_detach_relationships: 1,
        ..WriteLimits::default()
    };
    let owned = OwnedTemporaryDatabase::create(&authority, |path| {
        Database::create_with_limits(path, limits)
    })
    .unwrap();
    let db = owned.handle();
    let f = fixture(db);
    let missing = NodeId(u64::MAX - 1);

    let w = db.begin_write().unwrap();
    let refused = [
        w.delete_node(f.hub),
        w.detach_delete(f.hub),
        w.delete_edge(EdgeId(u64::MAX - 1)),
        w.add_label(missing, OTHER),
        w.remove_label(missing, LABEL),
        w.set_node_prop(missing, PROP, Value::Int(1)),
        w.remove_node_prop(missing, PROP),
        w.set_edge_prop(EdgeId(u64::MAX - 1), PROP, Value::Int(1)),
        w.create_edge(missing, f.hub, TY, PropMap::new()).map(drop),
        w.ingest(|b| b.create_edge(missing, f.hub, TY, PropMap::new()).map(drop)),
        w.create_index_impl(LABEL, PROP).map(drop),
        w.drop_index_impl(OTHER, PROP).map(drop),
    ];
    for (at, result) in refused.into_iter().enumerate() {
        assert!(result.is_err(), "refusal {at}");
    }
    assert!(!w.is_poisoned());
    let kept = w.create_node(vec![], PropMap::new()).unwrap();
    w.commit().unwrap();
    assert!(db.node(kept).unwrap().is_some());
    assert!(db.node(f.hub).unwrap().is_some());
    owned.close().unwrap();
}

/// A value an `Online` index cannot hold is refused before the write stages anything, so only that
/// write fails and the transaction goes on.
#[test]
fn an_unencodable_value_is_refused_with_nothing_staged() {
    fn unindexable() -> PropMap {
        [(PROP, Value::List(vec![]))].into_iter().collect()
    }
    struct Targets {
        lone: NodeId,
        other: NodeId,
    }
    type Refused = fn(&WriteTxn<'_>, &Targets) -> Result<(), StorageError>;
    let writes: [(&str, Refused); 4] = [
        ("create_node", |w, _| {
            w.create_node(vec![LABEL], unindexable()).map(drop)
        }),
        ("bulk create_node", |w, _| {
            bulk(w, |b| b.create_node(vec![LABEL], unindexable()).map(drop))
        }),
        ("add_label", |w, f| w.add_label(f.other, LABEL)),
        ("set_node_prop", |w, f| {
            w.set_node_prop(f.lone, PROP, Value::List(vec![]))
        }),
    ];
    for (name, write) in writes {
        let owned = owned("unencodable-write");
        let db = owned.handle();
        let job = db.create_index(LABEL, PROP).unwrap();
        while db.run_index_job_segment(job, 16).unwrap() == SegmentOutcome::Progressed {}
        let lone = db.create_node(vec![LABEL], node_props()).unwrap();
        // No label yet, and a value the index will refuse once it has the label.
        let other = db.create_node(vec![], unindexable()).unwrap();
        let f = Targets { lone, other };
        let w = db.begin_write().unwrap();
        let earlier = w.create_node(vec![], PropMap::new()).unwrap();
        let progress = w.mutation_progress();
        let staged = w.session().staged_rows().count();

        let err = write(&w, &f).unwrap_err();

        assert!(
            matches!(err, StorageError::IndexEncodingError { label: LABEL, .. }),
            "{name}: {err:?}"
        );
        if let StorageError::IndexEncodingError { node, .. } = err {
            let expected = match name {
                "add_label" => f.other,
                "set_node_prop" => f.lone,
                _ => NodeId(earlier.0 + 1),
            };
            assert_eq!(node, expected, "{name}");
        }
        assert_eq!(w.mutation_progress(), progress, "{name}");
        assert_eq!(w.session().staged_rows().count(), staged, "{name}");
        assert!(!w.is_poisoned(), "{name}");
        let later = w.create_node(vec![], PropMap::new()).unwrap();
        assert_eq!(later, NodeId(earlier.0 + 1), "{name}: no id was spent");
        w.commit().unwrap();
        assert!(db.node(later).unwrap().is_some(), "{name}");
        owned.close().unwrap();
    }
}
