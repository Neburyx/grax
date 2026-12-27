//! Slice-3 gates: `prop_seek`/`PropIndex` against a directly-seeded `prop_index` generation
//! (Eq incl. `1`↔`1.0` unification, range across bound kinds, `STARTS WITH`), predicate-aware
//! `cardinality`, non-`Online` generations are never offered, provably-empty predicates short-circuit
//! without erroring, RYOW through a write-view, and governed-seek reservation lifecycle.
//!
//! This slice is read-only (`grax-index` crate docs): there is no Coordinator diffing (Slice 4) or
//! DDL orchestration (Slice 6) yet, so [`seed_online_index`] registers the catalog/`prop_index` rows
//! directly through `grax-storage`'s primitives rather than through node property mutations.
#![cfg(unix)]

use grax_core::{LabelId, MemoryGovernor, NodeId, PropKeyId, Value};
use grax_index::{
    prepare_prop_seek, prepare_selected_prop_seek, prop_seek, selected_index_status, EstimateBasis,
    Index, IndexKey, Predicate, PrepareOutcome, PropIndex, RangeBound, SelectedIndex,
    SelectedIndexStatus,
};
use grax_storage::{
    order_key, CatalogRow, Database, Generation, IndexId, IndexState, StorageError,
};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::ops::Bound;

type Props = BTreeMap<PropKeyId, Value>;

/// Register one `Online` generation for `(label, prop)` and insert `entries` into it, all in one
/// commit.
fn seed_online_index(
    db: &Database,
    label: LabelId,
    prop: PropKeyId,
    entries: &[(Value, NodeId)],
) -> (IndexId, Generation) {
    let w = db.begin_write().unwrap();
    let index_id = w.next_index_id().unwrap();
    let generation = w.next_generation(index_id).unwrap();
    w.set_index_definition(label, prop, index_id, generation)
        .unwrap();
    w.set_index_catalog(
        index_id,
        generation,
        &CatalogRow {
            state: IndexState::Online,
            error: None,
            watermark: None,
            job_id: None,
        },
    )
    .unwrap();
    for (v, node) in entries {
        let enc = order_key::encode(v).unwrap();
        w.prop_index_insert(index_id, generation, &enc, *node)
            .unwrap();
    }
    w.commit().unwrap();
    (index_id, generation)
}

fn seek_nodes(db: &Database, key: IndexKey, predicate: &Predicate) -> BTreeSet<u64> {
    let view = db.snapshot_read().unwrap();
    prop_seek(&view, key, predicate, None)
        .unwrap()
        .expect("an Online index must be offered")
        .map(|r| r.unwrap().get())
        .collect()
}

#[test]
fn eq_seek_finds_exact_matches_including_int_and_float_unification() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("prop-seek-eq").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let n1 = db.create_node(vec![], Props::new()).unwrap();
    let n2 = db.create_node(vec![], Props::new()).unwrap();
    let n3 = db.create_node(vec![], Props::new()).unwrap();
    let key = IndexKey {
        label: LabelId(1),
        prop: PropKeyId(1),
    };
    seed_online_index(
        db,
        key.label,
        key.prop,
        &[
            (Value::Int(42), n1),
            (Value::Float(42.0), n2),
            (Value::Int(7), n3),
        ],
    );

    let via_int = seek_nodes(db, key, &Predicate::Eq(Value::Int(42)));
    assert_eq!(
        via_int,
        BTreeSet::from([n1.get(), n2.get()]),
        "Eq(42) must also find the node stored as 42.0 (unified numeric OrderKey domain)"
    );
    let via_float = seek_nodes(db, key, &Predicate::Eq(Value::Float(42.0)));
    assert_eq!(
        via_float, via_int,
        "Eq(42.0) must find the same set as Eq(42)"
    );

    drop(borrowed);
    owned.close().unwrap();
}

#[test]
fn range_seek_matches_brute_force_oracle_across_bound_kinds() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("prop-seek-range").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let key = IndexKey {
        label: LabelId(1),
        prop: PropKeyId(1),
    };
    let mut entries = Vec::new();
    let mut oracle = Vec::new();
    for i in 0..20i64 {
        let n = db.create_node(vec![], Props::new()).unwrap();
        entries.push((Value::Int(i), n));
        oracle.push((i, n.get()));
    }
    seed_online_index(db, key.label, key.prop, &entries);
    let view = db.snapshot_read().unwrap();

    #[allow(clippy::type_complexity)]
    let cases: Vec<(Bound<Value>, Bound<Value>, fn(i64) -> bool)> = vec![
        (
            Bound::Included(Value::Int(5)),
            Bound::Included(Value::Int(10)),
            |v| (5..=10).contains(&v),
        ),
        (
            Bound::Excluded(Value::Int(5)),
            Bound::Included(Value::Int(10)),
            |v| (6..=10).contains(&v),
        ),
        (
            Bound::Included(Value::Int(5)),
            Bound::Excluded(Value::Int(10)),
            |v| (5..10).contains(&v),
        ),
        (Bound::Unbounded, Bound::Included(Value::Int(3)), |v| v <= 3),
        (Bound::Excluded(Value::Int(15)), Bound::Unbounded, |v| {
            v > 15
        }),
        (Bound::Unbounded, Bound::Unbounded, |_| true),
    ];

    for (lo, hi, expect) in cases {
        let want: BTreeSet<u64> = oracle
            .iter()
            .filter(|(v, _)| expect(*v))
            .map(|(_, n)| *n)
            .collect();
        let got: BTreeSet<u64> = prop_seek(&view, key, &Predicate::Range { lo, hi }, None)
            .unwrap()
            .unwrap()
            .map(|r| r.unwrap().get())
            .collect();
        assert_eq!(got, want);
    }

    drop(view);
    drop(borrowed);
    owned.close().unwrap();
}

#[test]
fn a_seek_never_yields_an_entry_its_predicate_is_false_for_because_of_nan() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("prop-seek-nan").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let key = IndexKey {
        label: LabelId(1),
        prop: PropKeyId(1),
    };
    let one = db.create_node(vec![], Props::new()).unwrap();
    let nan = db.create_node(vec![], Props::new()).unwrap();
    let infinity = db.create_node(vec![], Props::new()).unwrap();
    seed_online_index(
        db,
        key.label,
        key.prop,
        &[
            (Value::Int(1), one),
            (Value::Float(f64::NAN), nan),
            (Value::Float(f64::INFINITY), infinity),
        ],
    );

    let not_a_number = || Value::Float(f64::NAN);
    let range = |lo, hi| Predicate::Range { lo, hi };
    for asks_nan in [
        Predicate::Eq(not_a_number()),
        range(Bound::Unbounded, Bound::Excluded(not_a_number())),
        range(Bound::Unbounded, Bound::Included(not_a_number())),
        range(Bound::Included(not_a_number()), Bound::Unbounded),
        range(Bound::Excluded(not_a_number()), Bound::Unbounded),
        range(
            Bound::Excluded(Value::Int(0)),
            Bound::Included(not_a_number()),
        ),
    ] {
        assert!(
            seek_nodes(db, key, &asks_nan).is_empty(),
            "{asks_nan:?} is true of nothing"
        );
    }
    // `NaN` sorts above every number and compares with none, so an open end stops before it.
    assert_eq!(
        seek_nodes(
            db,
            key,
            &range(Bound::Included(Value::Int(1)), Bound::Unbounded)
        ),
        BTreeSet::from([one.get(), infinity.get()])
    );
    assert!(seek_nodes(
        db,
        key,
        &range(
            Bound::Excluded(Value::Float(f64::INFINITY)),
            Bound::Unbounded
        )
    )
    .is_empty());

    drop(borrowed);
    owned.close().unwrap();
}

#[test]
fn prefix_seek_matches_brute_force_oracle() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("prop-seek-prefix").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let key = IndexKey {
        label: LabelId(1),
        prop: PropKeyId(1),
    };
    let words = ["ant", "ant hill", "anteater", "bee", "beetle", ""];
    let mut entries = Vec::new();
    let mut oracle = Vec::new();
    for w in words {
        let n = db.create_node(vec![], Props::new()).unwrap();
        entries.push((Value::Str(w.to_string()), n));
        oracle.push((w.to_string(), n.get()));
    }
    seed_online_index(db, key.label, key.prop, &entries);
    let view = db.snapshot_read().unwrap();

    for prefix in ["ant", "", "bee", "zzz"] {
        let want: BTreeSet<u64> = oracle
            .iter()
            .filter(|(s, _)| s.starts_with(prefix))
            .map(|(_, n)| *n)
            .collect();
        let got: BTreeSet<u64> =
            prop_seek(&view, key, &Predicate::Prefix(prefix.to_string()), None)
                .unwrap()
                .unwrap()
                .map(|r| r.unwrap().get())
                .collect();
        assert_eq!(got, want, "prefix {prefix:?}");
    }

    drop(view);
    drop(borrowed);
    owned.close().unwrap();
}

#[test]
fn non_online_index_is_never_offered() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("prop-seek-not-online").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let key = IndexKey {
        label: LabelId(1),
        prop: PropKeyId(1),
    };

    // No definition registered at all.
    {
        let view = db.snapshot_read().unwrap();
        assert!(prop_seek(&view, key, &Predicate::Eq(Value::Int(1)), None)
            .unwrap()
            .is_none());
        let idx = PropIndex::new(&view);
        assert_eq!(
            idx.cardinality(key, EstimateBasis::Concrete(&Predicate::Eq(Value::Int(1)))),
            None
        );
        assert!(!idx.is_online(key));
    }

    // Registered but still Building.
    let w = db.begin_write().unwrap();
    let index_id = w.next_index_id().unwrap();
    let generation = w.next_generation(index_id).unwrap();
    w.set_index_definition(key.label, key.prop, index_id, generation)
        .unwrap();
    w.set_index_catalog(
        index_id,
        generation,
        &CatalogRow {
            state: IndexState::Building,
            error: None,
            watermark: None,
            job_id: None,
        },
    )
    .unwrap();
    w.commit().unwrap();

    {
        let view = db.snapshot_read().unwrap();
        assert!(prop_seek(&view, key, &Predicate::Eq(Value::Int(1)), None)
            .unwrap()
            .is_none());
        assert!(!PropIndex::new(&view).is_online(key));
    }

    drop(borrowed);
    owned.close().unwrap();
}

#[test]
fn preparation_separates_availability_empty_and_each_oversized_range_end() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("prop-seek-prepare-outcomes").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let key = IndexKey {
        label: LabelId(1),
        prop: PropKeyId(1),
    };
    let n1 = db.create_node(vec![], Props::new()).unwrap();
    let n2 = db.create_node(vec![], Props::new()).unwrap();
    seed_online_index(
        db,
        key.label,
        key.prop,
        &[(Value::Int(1), n1), (Value::Int(2), n2)],
    );
    let view = db.snapshot_read().unwrap();

    let prepared = match prepare_prop_seek(
        &view,
        key,
        &Predicate::Range {
            lo: Bound::Included(Value::Int(1)),
            hi: Bound::Unbounded,
        },
    )
    .unwrap()
    .unwrap()
    {
        PrepareOutcome::Prepared(prepared) => prepared,
        other => panic!("ordinary range must prepare, got {other:?}"),
    };
    for _ in 0..2 {
        let seen: BTreeSet<_> = prepared
            .open(&view, None)
            .unwrap()
            .map(|item| item.unwrap().get())
            .collect();
        assert_eq!(seen, BTreeSet::from([n1.get(), n2.get()]));
    }

    assert!(matches!(
        prepare_prop_seek(
            &view,
            key,
            &Predicate::Range {
                lo: Bound::Included(Value::Bytes(vec![1])),
                hi: Bound::Unbounded,
            },
        )
        .unwrap(),
        Some(PrepareOutcome::ProvablyEmpty)
    ));
    assert!(matches!(
        prepare_prop_seek(
            &view,
            key,
            &Predicate::Range {
                lo: Bound::Included(Value::Int(9)),
                hi: Bound::Included(Value::Int(3)),
            },
        )
        .unwrap(),
        Some(PrepareOutcome::ProvablyEmpty)
    ));

    let huge = Value::Str("x".repeat(order_key::MAX_INDEX_KEY_BYTES));
    assert!(matches!(
        prepare_prop_seek(
            &view,
            key,
            &Predicate::Range {
                lo: Bound::Included(huge.clone()),
                hi: Bound::Unbounded,
            },
        )
        .unwrap(),
        Some(PrepareOutcome::BoundUnusable {
            bound: RangeBound::Lower
        })
    ));
    assert!(matches!(
        prepare_prop_seek(
            &view,
            key,
            &Predicate::Range {
                lo: Bound::Unbounded,
                hi: Bound::Excluded(huge),
            },
        )
        .unwrap(),
        Some(PrepareOutcome::BoundUnusable {
            bound: RangeBound::Upper
        })
    ));

    let unavailable = IndexKey {
        label: LabelId(99),
        prop: PropKeyId(99),
    };
    assert!(
        prepare_prop_seek(&view, unavailable, &Predicate::Eq(Value::Int(1)))
            .unwrap()
            .is_none()
    );

    drop(view);
    drop(borrowed);
    owned.close().unwrap();
}

#[test]
fn single_ended_ranges_are_clamped_to_the_bound_values_type_domain() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("prop-seek-type-domain-clamp").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let key = IndexKey {
        label: LabelId(1),
        prop: PropKeyId(1),
    };
    let bool_false = db.create_node(vec![], Props::new()).unwrap();
    let bool_true = db.create_node(vec![], Props::new()).unwrap();
    let negative = db.create_node(vec![], Props::new()).unwrap();
    let zero = db.create_node(vec![], Props::new()).unwrap();
    let positive = db.create_node(vec![], Props::new()).unwrap();
    let apple = db.create_node(vec![], Props::new()).unwrap();
    let bee = db.create_node(vec![], Props::new()).unwrap();
    seed_online_index(
        db,
        key.label,
        key.prop,
        &[
            (Value::Bool(false), bool_false),
            (Value::Bool(true), bool_true),
            (Value::Int(-1), negative),
            (Value::Int(0), zero),
            (Value::Int(1), positive),
            (Value::Str("apple".into()), apple),
            (Value::Str("bee".into()), bee),
        ],
    );

    assert_eq!(
        seek_nodes(
            db,
            key,
            &Predicate::Range {
                lo: Bound::Excluded(Value::Bool(false)),
                hi: Bound::Unbounded,
            },
        ),
        BTreeSet::from([bool_true.get()]),
        "a Bool lower bound must not sweep the Number or String domains"
    );
    assert_eq!(
        seek_nodes(
            db,
            key,
            &Predicate::Range {
                lo: Bound::Included(Value::Int(0)),
                hi: Bound::Unbounded,
            },
        ),
        BTreeSet::from([zero.get(), positive.get()]),
        "a Number lower bound must not sweep the String domain"
    );
    assert_eq!(
        seek_nodes(
            db,
            key,
            &Predicate::Range {
                lo: Bound::Unbounded,
                hi: Bound::Excluded(Value::Str("bee".into())),
            },
        ),
        BTreeSet::from([apple.get()]),
        "a String upper bound must not sweep the Bool or Number domains"
    );

    drop(borrowed);
    owned.close().unwrap();
}

#[test]
fn cardinality_eq_divides_by_distinct_count_range_and_prefix_use_total() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("prop-seek-cardinality").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let key = IndexKey {
        label: LabelId(1),
        prop: PropKeyId(1),
    };
    let mut entries = Vec::new();
    for v in [1, 1, 1, 2, 2, 3] {
        let n = db.create_node(vec![], Props::new()).unwrap();
        entries.push((Value::Int(v), n));
    }
    seed_online_index(db, key.label, key.prop, &entries);
    let view = db.snapshot_read().unwrap();
    let idx = PropIndex::new(&view);

    assert_eq!(
        idx.cardinality(key, EstimateBasis::Concrete(&Predicate::Eq(Value::Int(1)))),
        Some(2),
        "6 entries / 3 distinct values = 2"
    );
    assert_eq!(
        idx.cardinality(key, EstimateBasis::Equality),
        Some(2),
        "the value-independent equality basis mirrors a concrete Eq's own arithmetic exactly"
    );
    assert_eq!(
        idx.cardinality(
            key,
            EstimateBasis::Concrete(&Predicate::Range {
                lo: Bound::Unbounded,
                hi: Bound::Unbounded
            })
        ),
        Some(6),
        "range uses the total entry count, never under-estimating"
    );
    assert_eq!(
        idx.cardinality(key, EstimateBasis::Range),
        Some(6),
        "the deferred range basis mirrors a concrete Range exactly"
    );
    assert_eq!(
        idx.cardinality(
            key,
            EstimateBasis::Concrete(&Predicate::Prefix("x".to_string()))
        ),
        Some(6),
        "prefix uses the total entry count, never under-estimating"
    );
    assert_eq!(
        idx.cardinality(key, EstimateBasis::Prefix),
        Some(6),
        "the deferred prefix basis mirrors a concrete Prefix exactly"
    );

    let offline = IndexKey {
        label: LabelId(99),
        prop: PropKeyId(99),
    };
    assert_eq!(idx.cardinality(offline, EstimateBasis::Range), None);
    assert_eq!(idx.cardinality(offline, EstimateBasis::Prefix), None);

    drop(view);
    drop(borrowed);
    owned.close().unwrap();
}

#[test]
fn provably_empty_predicates_yield_no_candidates_without_erroring() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("prop-seek-provably-empty").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let key = IndexKey {
        label: LabelId(1),
        prop: PropKeyId(1),
    };
    let n = db.create_node(vec![], Props::new()).unwrap();
    seed_online_index(db, key.label, key.prop, &[(Value::Int(1), n)]);
    let view = db.snapshot_read().unwrap();

    let seen: Vec<_> = prop_seek(&view, key, &Predicate::Eq(Value::Null), None)
        .unwrap()
        .expect("still an Online index -- just an unencodable predicate value")
        .collect();
    assert!(
        seen.is_empty(),
        "Null is not indexable; nothing indexed could ever equal it"
    );

    let huge = "x".repeat(order_key::MAX_INDEX_KEY_BYTES + 10);
    let seen: Vec<_> = prop_seek(&view, key, &Predicate::Prefix(huge), None)
        .unwrap()
        .unwrap()
        .collect();
    assert!(
        seen.is_empty(),
        "an over-cap STARTS WITH prefix can never match a real encoded key"
    );

    drop(view);
    drop(borrowed);
    owned.close().unwrap();
}

#[test]
fn seek_reads_through_a_write_view_ryow() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("prop-seek-ryow").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let key = IndexKey {
        label: LabelId(1),
        prop: PropKeyId(1),
    };
    let w = db.begin_write().unwrap();
    let index_id = w.next_index_id().unwrap();
    let generation = w.next_generation(index_id).unwrap();
    w.set_index_definition(key.label, key.prop, index_id, generation)
        .unwrap();
    w.set_index_catalog(
        index_id,
        generation,
        &CatalogRow {
            state: IndexState::Online,
            error: None,
            watermark: None,
            job_id: None,
        },
    )
    .unwrap();
    let n = w.create_node(vec![], Props::new()).unwrap();
    let enc = order_key::encode(&Value::Int(9)).unwrap();
    w.prop_index_insert(index_id, generation, &enc, n).unwrap();

    {
        let view = w.local_read();
        let seen: BTreeSet<u64> = prop_seek(&view, key, &Predicate::Eq(Value::Int(9)), None)
            .unwrap()
            .unwrap()
            .map(|r| r.unwrap().get())
            .collect();
        assert_eq!(
            seen,
            BTreeSet::from([n.get()]),
            "an uncommitted registration+insert in the same WriteTxn must be visible to a seek over its own view"
        );
    }

    w.commit().unwrap();
    drop(borrowed);
    owned.close().unwrap();
}

#[test]
fn governed_seek_charges_and_releases_a_reservation() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("prop-seek-governed").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let key = IndexKey {
        label: LabelId(1),
        prop: PropKeyId(1),
    };
    let n = db.create_node(vec![], Props::new()).unwrap();
    seed_online_index(db, key.label, key.prop, &[(Value::Int(1), n)]);

    let gov = MemoryGovernor::new(1 << 20);
    let view = db.snapshot_read().unwrap();
    let seek = prop_seek(&view, key, &Predicate::Eq(Value::Int(1)), Some(&gov))
        .unwrap()
        .unwrap();
    assert!(
        gov.in_use() > 0,
        "a governed seek must hold a live reservation"
    );
    drop(seek);
    assert_eq!(
        gov.in_use(),
        0,
        "the reservation releases when the seek drops"
    );

    drop(view);
    drop(borrowed);
    owned.close().unwrap();
}

#[test]
fn exact_target_validation_separates_unavailability_from_typed_failures() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("prop-seek-exact-target-status").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let key = IndexKey {
        label: LabelId(7),
        prop: PropKeyId(9),
    };

    let absent = SelectedIndex {
        key,
        index_id: IndexId(99),
        generation: Generation(1),
    };
    assert_eq!(
        selected_index_status(&db.snapshot_read().unwrap(), absent).unwrap(),
        SelectedIndexStatus::Unavailable
    );

    let w = db.begin_write().unwrap();
    let index_id = w.next_index_id().unwrap();
    let generation = w.next_generation(index_id).unwrap();
    w.set_index_definition(key.label, key.prop, index_id, generation)
        .unwrap();
    w.commit().unwrap();
    let selected = SelectedIndex {
        key,
        index_id,
        generation,
    };

    let view = db.snapshot_read().unwrap();
    assert!(matches!(
        selected_index_status(&view, selected),
        Err(grax_index::IndexError::Storage(StorageError::Corrupt(message)))
            if message.contains("no catalog row")
    ));
    drop(view);

    let w = db.begin_write().unwrap();
    w.set_index_catalog(
        index_id,
        generation,
        &CatalogRow {
            state: IndexState::Building,
            error: None,
            watermark: None,
            job_id: None,
        },
    )
    .unwrap();
    w.commit().unwrap();
    assert_eq!(
        selected_index_status(&db.snapshot_read().unwrap(), selected).unwrap(),
        SelectedIndexStatus::Unavailable
    );

    let w = db.begin_write().unwrap();
    w.set_index_catalog(
        index_id,
        generation,
        &CatalogRow {
            state: IndexState::Online,
            error: None,
            watermark: None,
            job_id: None,
        },
    )
    .unwrap();
    let replacement_id = w.next_index_id().unwrap();
    let replacement_generation = w.next_generation(replacement_id).unwrap();
    w.set_index_definition(key.label, key.prop, replacement_id, replacement_generation)
        .unwrap();
    w.set_index_catalog(
        replacement_id,
        replacement_generation,
        &CatalogRow {
            state: IndexState::Online,
            error: None,
            watermark: None,
            job_id: None,
        },
    )
    .unwrap();
    w.commit().unwrap();
    assert_eq!(
        selected_index_status(&db.snapshot_read().unwrap(), selected).unwrap(),
        SelectedIndexStatus::Unavailable
    );

    drop(borrowed);
    owned.close().unwrap();
}

#[test]
fn exact_target_preparation_never_re_resolves_and_cursor_errors_remain_typed() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("prop-seek-exact-target-prepare").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let key = IndexKey {
        label: LabelId(1),
        prop: PropKeyId(2),
    };
    let node = db.create_node(vec![], Props::new()).unwrap();
    let (index_id, generation) =
        seed_online_index(db, key.label, key.prop, &[(Value::Int(5), node)]);
    let selected = SelectedIndex {
        key,
        index_id,
        generation,
    };
    let view = db.snapshot_read().unwrap();
    assert_eq!(
        PropIndex::new(&view).selected_index(key),
        Some(selected),
        "planner selection must retain the exact mapped id and generation"
    );
    let PrepareOutcome::Prepared(prepared) =
        prepare_selected_prop_seek(selected, &Predicate::Eq(Value::Int(5)))
    else {
        panic!("an indexable equality must prepare");
    };

    assert_eq!(
        prepared
            .open(&view, None)
            .unwrap()
            .map(|item| item.unwrap().get())
            .collect::<Vec<_>>(),
        vec![node.get()]
    );
    let err = match prepared.open(&view, Some(&MemoryGovernor::new(0))) {
        Ok(_) => panic!("a zero-cap governor must reject cursor reservation"),
        Err(error) => error,
    };
    assert!(matches!(
        err,
        grax_index::IndexError::Storage(StorageError::Resource(_))
    ));

    drop(view);
    drop(borrowed);
    owned.close().unwrap();
}
