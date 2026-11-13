//! Phase 4 slice 11 gate: physical lowering (`plan/4/phase-4-slices.md` slice 11) — seed/scan
//! classification (`AllNodesScan`/`LabelScan`/`IndexSeekScan`) and post-seed-selection edge
//! classification (`Expand`/`ExpandInto`/`VarLengthExpand{target}`). Like `phase4_seed.rs`, this
//! rule's *seed choice* comes from a real optimized plan, so every test runs the full pipeline
//! (parse → bind → lower → push_down_filters → select_seed_and_order → lower_physical) against a
//! small real, on-disk `Database` (`Index::is_online` needs a real snapshot product; a `FakeStorage`
//! supplies only names).

use std::collections::{BTreeMap, BTreeSet};

use grax_core::{DatabaseId, LabelId, PropKeyId, PropMap, RelTypeId};
use grax_index::PropIndex;
use grax_query::{
    bind_statement, lower_physical, lower_statement, parse_statement, push_down_filters,
    select_seed_and_order, BoundStatement, PhysicalCloseTarget, PhysicalOp,
    PhysicalParsedStatement, PhysicalPlan, PhysicalStatement, PhysicalVarTarget, SeekAtom,
    SeekSource, Slot, ValueSource,
};
use grax_storage::{CatalogRow, Database, IndexState};
use grax_testkit::{
    FakeStorage, OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget,
};

fn catalog() -> FakeStorage {
    let mut s = FakeStorage::new(DatabaseId(1));
    s.intern_label("Person", 1);
    s.intern_label("Company", 2);
    s.intern_label("Employee", 3);
    s.intern_reltype("KNOWS", 1);
    s.intern_reltype("WORKS_AT", 2);
    s.intern_propkey("name", 1);
    s.intern_propkey("age", 2);
    s.intern_propkey("id", 3);
    s
}

fn seed_online_index(
    db: &Database,
    label: LabelId,
    prop: PropKeyId,
    value: grax_core::Value,
    count: u64,
) {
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
    let enc = grax_storage::order_key::encode(&value).unwrap();
    for i in 0..count {
        w.prop_index_insert(index_id, generation, &enc, grax_core::NodeId(20_000 + i))
            .unwrap();
    }
    w.commit().unwrap();
}

fn physical_plan(db: &Database, src: &str) -> PhysicalParsedStatement {
    let parsed = parse_statement(src).expect("fixture must parse");
    let bound = bind_statement(&parsed, &catalog()).expect("fixture must bind");
    let logical = lower_statement(&bound);
    let (scopes, carried): (Vec<BTreeMap<String, Slot>>, Vec<BTreeSet<Slot>>) =
        match &bound.statement {
            BoundStatement::Query(q) => q
                .segments
                .iter()
                .map(|s| (s.scope.clone(), s.carried.clone()))
                .unzip(),
            _ => (Vec::new(), Vec::new()),
        };
    let pushed = push_down_filters(logical, &scopes);
    let view = db.snapshot_read().unwrap();
    // Planning reads the real on-disk `db`'s own `Catalog`, matching `stats`/`index`'s own
    // real-storage-backed construction (Core-P6B sub-slice 3a, Story 4) -- distinct from this
    // fixture's own name-only `FakeStorage` binder catalog above.
    let catalog = db.catalog().unwrap();
    let stats = grax_storage::StoreGraphStats::new(&view);
    let index = PropIndex::new(&view);
    let seeded = select_seed_and_order(pushed, &carried, &stats, &catalog, &index)
        .expect("planning must not hit storage errors");
    lower_physical(seeded, &index)
}

fn only_segment_op(stmt: &PhysicalParsedStatement) -> &PhysicalOp {
    let PhysicalStatement::Query(q) = &stmt.statement else {
        panic!("expected a Query statement")
    };
    assert_eq!(q.segments.len(), 1, "expected exactly one segment");
    match &q.segments[0] {
        PhysicalPlan::Scan(op) => op,
        PhysicalPlan::Projection { input, .. } => match &**input {
            PhysicalPlan::Scan(op) => op,
            other => panic!("expected Scan under Projection, got {other:?}"),
        },
        other => panic!("expected Scan or Projection->Scan, got {other:?}"),
    }
}

#[test]
fn no_label_lowers_to_all_nodes_scan() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("all-nodes").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    db.create_node(vec![], PropMap::new()).unwrap();

    let plan = physical_plan(db, "MATCH (a) RETURN a");
    match only_segment_op(&plan) {
        PhysicalOp::AllNodesScan { slot, .. } => assert_eq!(*slot, Slot(0)),
        other => panic!("expected AllNodesScan, got {other:?}"),
    }

    drop(borrowed);
    owned.close().unwrap();
}

#[test]
fn single_known_label_lowers_to_label_scan_with_no_residual_labels() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("label-scan").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    db.create_node(vec![LabelId(1)], PropMap::new()).unwrap();

    let plan = physical_plan(db, "MATCH (a:Person) RETURN a");
    match only_segment_op(&plan) {
        PhysicalOp::LabelScan {
            label,
            residual_labels,
            slot,
            ..
        } => {
            assert_eq!(*label, LabelId(1));
            assert!(residual_labels.is_empty());
            assert_eq!(*slot, Slot(0));
        }
        other => panic!("expected LabelScan, got {other:?}"),
    }

    drop(borrowed);
    owned.close().unwrap();
}

#[test]
fn multi_label_pattern_picks_smallest_label_id_residuals_the_rest() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("multi-label").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    db.create_node(vec![LabelId(1), LabelId(3)], PropMap::new())
        .unwrap();

    // Person=1, Employee=3 -- neither indexed, so this falls to the label tier; smallest LabelId
    // (1, Person) drives the scan, Employee(3) is the residual.
    let plan = physical_plan(db, "MATCH (a:Person:Employee) RETURN a");
    match only_segment_op(&plan) {
        PhysicalOp::LabelScan {
            label,
            residual_labels,
            ..
        } => {
            assert_eq!(*label, LabelId(1));
            assert_eq!(residual_labels, &vec![LabelId(3)]);
        }
        other => panic!("expected LabelScan, got {other:?}"),
    }

    drop(borrowed);
    owned.close().unwrap();
}

#[test]
fn inline_equality_filter_with_online_index_lowers_to_index_seek_scan() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("index-seek").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    db.create_node(vec![LabelId(1)], PropMap::new()).unwrap();
    seed_online_index(
        db,
        LabelId(1),
        PropKeyId(1),
        grax_core::Value::Str("Ada".to_string()),
        3,
    );

    let plan = physical_plan(db, "MATCH (a:Person {name: 'Ada'}) RETURN a");
    match only_segment_op(&plan) {
        PhysicalOp::IndexSeekScan {
            key,
            seek,
            residual_labels,
            prop_filters,
            ..
        } => {
            assert_eq!(key.label, LabelId(1));
            assert_eq!(key.prop, PropKeyId(1));
            assert!(matches!(
                seek,
                SeekSource::Conjuncts(atoms)
                    if matches!(atoms.as_slice(), [SeekAtom::Eq(ValueSource::Literal(_))])
            ));
            assert!(residual_labels.is_empty());
            // ADR-050: the matched prop_filters entry is never dropped, even though it also became
            // the seek predicate.
            assert_eq!(prop_filters.len(), 1);
        }
        other => panic!("expected IndexSeekScan, got {other:?}"),
    }

    drop(borrowed);
    owned.close().unwrap();
}

/// Core-P6B sub-slice 3a, Story 1: with two properties each individually eligible for the
/// index-seek tier, physical lowering must pick the exact same lowest-cardinality winner
/// `optimize::index_seek_candidate` selects for seed ranking (the two can never disagree, since both
/// call the identical enumeration) — proven here end-to-end through the real
/// `select_seed_and_order` -> `lower_physical` pipeline, complementing `optimize.rs`'s own exhaustive
/// in-crate unit coverage of the selection algorithm itself.
#[test]
fn lowest_cardinality_property_wins_the_index_seek_when_two_qualify() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("lowest-cardinality-wins").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    db.create_node(vec![LabelId(1)], PropMap::new()).unwrap();
    // age (PropKeyId 2): 20 entries, one distinct value -> Eq-cardinality 20.
    seed_online_index(db, LabelId(1), PropKeyId(2), grax_core::Value::Int(30), 20);
    // name (PropKeyId 1): 5 entries, one distinct value -> Eq-cardinality 5, the winner.
    seed_online_index(
        db,
        LabelId(1),
        PropKeyId(1),
        grax_core::Value::Str("Ada".to_string()),
        5,
    );

    let plan = physical_plan(db, "MATCH (a:Person {age: 30, name: 'Ada'}) RETURN a");
    match only_segment_op(&plan) {
        PhysicalOp::IndexSeekScan {
            key, prop_filters, ..
        } => {
            assert_eq!(
                key.prop,
                PropKeyId(1),
                "the lower-Eq-cardinality property (name) must win, not the pattern-first one (age)"
            );
            assert_eq!(
                prop_filters.len(),
                2,
                "both inline properties remain as residual checks (ADR-050), including the losing one"
            );
        }
        other => panic!("expected IndexSeekScan, got {other:?}"),
    }

    drop(borrowed);
    owned.close().unwrap();
}

#[test]
fn unknown_label_short_circuits_to_empty_scan() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("unknown-label").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    db.create_node(vec![], PropMap::new()).unwrap();

    // "Ghost" was never interned in `catalog()` -- FakeStorage::label_id returns None, so the
    // binder resolves it to BoundLabel::Unknown, not an error.
    let plan = physical_plan(db, "MATCH (a:Ghost) RETURN a");
    match only_segment_op(&plan) {
        PhysicalOp::EmptyScan { .. } => {}
        other => panic!("expected EmptyScan, got {other:?}"),
    }

    drop(borrowed);
    owned.close().unwrap();
}

#[test]
fn write_only_query_with_no_match_lowers_to_unit() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("unit").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();

    let plan = physical_plan(db, "CREATE (n:Person {name: 'Ada'})");
    let PhysicalStatement::Query(q) = &plan.statement else {
        panic!("expected a Query statement")
    };
    let PhysicalPlan::Create { input, .. } = &q.segments[0] else {
        panic!("expected Create at the top")
    };
    match &**input {
        PhysicalPlan::Scan(PhysicalOp::Unit { .. }) => {}
        other => panic!("expected Scan(Unit), got {other:?}"),
    }

    drop(borrowed);
    owned.close().unwrap();
}

#[test]
fn fresh_two_hop_pattern_lowers_to_a_scan_wrapped_expand_with_targets_own_filters_attached() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("fresh-expand").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    db.create_node(vec![LabelId(1)], PropMap::new()).unwrap();
    // Several Company nodes so label_cardinality(Person)=1 beats label_cardinality(Company),
    // making `a` the unambiguous, cheaper seed (this test is about a *forward* Expand attaching
    // the target's own filters, not the from/to swap -- that's `cyclic_pattern_...`/`multi_anchor_
    // ...`'s job).
    for _ in 0..5 {
        db.create_node(vec![LabelId(2)], PropMap::new()).unwrap();
    }

    let plan = physical_plan(
        db,
        "MATCH (a:Person)-[:KNOWS]->(b:Company {name: 'Acme'}) RETURN a, b",
    );
    match only_segment_op(&plan) {
        PhysicalOp::Expand {
            child,
            from,
            to,
            rel_type,
            to_prop_filters,
            edge_prop_filters,
            ..
        } => {
            assert_eq!(*from, Slot(0));
            assert_eq!(*to, Slot(1));
            assert!(matches!(
                rel_type,
                grax_query::BoundRelType::Known(RelTypeId(1))
            ));
            assert!(edge_prop_filters.is_empty());
            assert_eq!(
                to_prop_filters.len(),
                1,
                "b's own inline {{name:'Acme'}} filter must be attached to the Expand that binds it"
            );
            match &**child {
                PhysicalOp::LabelScan { label, .. } => assert_eq!(*label, LabelId(1)),
                other => panic!("expected LabelScan child, got {other:?}"),
            }
        }
        other => panic!("expected Expand, got {other:?}"),
    }

    drop(borrowed);
    owned.close().unwrap();
}

#[test]
fn cyclic_pattern_classifies_the_back_edge_as_expand_into_a_plain_slot() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("cyclic").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    db.create_node(vec![LabelId(1)], PropMap::new()).unwrap();

    let plan = physical_plan(
        db,
        "MATCH (a:Person)-[:KNOWS]->(b:Person)-[:KNOWS]->(a) RETURN a, b",
    );
    match only_segment_op(&plan) {
        PhysicalOp::ExpandInto {
            from,
            target,
            child,
            ..
        } => {
            assert_eq!(
                *from,
                Slot(1),
                "the back-edge drives from b (the freshly-bound side)"
            );
            match target {
                PhysicalCloseTarget::Slot(s) => assert_eq!(*s, Slot(0), "closes back onto a"),
                other => panic!("expected Slot target, got {other:?}"),
            }
            match &**child {
                PhysicalOp::Expand { .. } => {}
                other => panic!("expected an Expand beneath the ExpandInto, got {other:?}"),
            }
        }
        other => panic!("expected ExpandInto, got {other:?}"),
    }

    drop(borrowed);
    owned.close().unwrap();
}

#[test]
fn carried_seed_with_no_own_filter_feeds_directly_into_expand_with_a_unit_child() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("carried-plain").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    db.create_node(vec![LabelId(1)], PropMap::new()).unwrap();

    let plan = physical_plan(
        db,
        "MATCH (a:Person) WITH a MATCH (a)-[:KNOWS]->(b:Person) RETURN a, b",
    );
    let PhysicalStatement::Query(q) = &plan.statement else {
        panic!("expected a Query statement")
    };
    let PhysicalPlan::Projection { input, .. } = &q.segments[1] else {
        panic!("expected Projection at the top of the second segment")
    };
    let PhysicalPlan::Scan(op) = &**input else {
        panic!("expected Scan under Projection")
    };
    match op {
        PhysicalOp::Expand { from, child, .. } => {
            assert_eq!(
                *from,
                Slot(0),
                "a is the carried anchor, driving the Expand"
            );
            match &**child {
                PhysicalOp::Unit { .. } => {}
                other => {
                    panic!("expected a Unit child (no scan for a carried anchor), got {other:?}")
                }
            }
        }
        other => panic!("expected Expand directly at the top, got {other:?}"),
    }

    drop(borrowed);
    owned.close().unwrap();
}

#[test]
fn carried_seed_with_its_own_inline_filter_wraps_in_a_residual_filter() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("carried-filtered").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    db.create_node(vec![LabelId(1)], PropMap::new()).unwrap();

    let plan = physical_plan(
        db,
        "MATCH (a:Person) WITH a MATCH (a {name: 'Ada'})-[:KNOWS]->(b) RETURN a, b",
    );
    let PhysicalStatement::Query(q) = &plan.statement else {
        panic!("expected a Query statement")
    };
    let PhysicalPlan::Projection { input, .. } = &q.segments[1] else {
        panic!("expected Projection at the top of the second segment")
    };
    let PhysicalPlan::Scan(op) = &**input else {
        panic!("expected Scan under Projection")
    };
    match op {
        PhysicalOp::Expand { child, .. } => match &**child {
            PhysicalOp::ResidualFilter {
                child: inner,
                prop_filters,
                ..
            } => {
                assert_eq!(prop_filters.len(), 1, "a's own {{name:'Ada'}} filter");
                match &**inner {
                    PhysicalOp::Unit { .. } => {}
                    other => panic!("expected Unit beneath the ResidualFilter, got {other:?}"),
                }
            }
            other => panic!("expected ResidualFilter child, got {other:?}"),
        },
        other => panic!("expected Expand directly at the top, got {other:?}"),
    }

    drop(borrowed);
    owned.close().unwrap();
}

#[test]
fn fresh_var_length_pattern_lowers_to_var_length_expand_with_any_target() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("varlen-any").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    db.create_node(vec![LabelId(1)], PropMap::new()).unwrap();

    let plan = physical_plan(db, "MATCH (a:Person)-[:KNOWS*1..3]->(b) RETURN a, b");
    match only_segment_op(&plan) {
        PhysicalOp::VarLengthExpand {
            target, min, max, ..
        } => {
            assert!(matches!(target, PhysicalVarTarget::Any));
            assert_eq!(*min, Some(1));
            assert_eq!(*max, Some(3));
        }
        other => panic!("expected VarLengthExpand, got {other:?}"),
    }

    drop(borrowed);
    owned.close().unwrap();
}

#[test]
fn cyclic_var_length_pattern_lowers_to_var_length_expand_with_node_target() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("varlen-node").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    db.create_node(vec![LabelId(1)], PropMap::new()).unwrap();

    let plan = physical_plan(db, "MATCH (a:Person)-[:KNOWS*1..3]->(a) RETURN a");
    match only_segment_op(&plan) {
        PhysicalOp::VarLengthExpand { target, .. } => match target {
            PhysicalVarTarget::Node(s) => assert_eq!(*s, Slot(0)),
            other => panic!("expected Node target, got {other:?}"),
        },
        other => panic!("expected VarLengthExpand, got {other:?}"),
    }

    drop(borrowed);
    owned.close().unwrap();
}

#[test]
fn expand_target_label_is_preserved_when_target_has_only_a_label() {
    // Regression for the slice-11 blocker: `(b:Company)` reached via Expand had its label
    // silently dropped — `to_labels` was missing from the operator entirely, so an executor would
    // match any neighbor via KNOWS, not only Company-labeled ones.
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("expand-target-label").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    db.create_node(vec![LabelId(1)], PropMap::new()).unwrap();
    for _ in 0..5 {
        db.create_node(vec![LabelId(2)], PropMap::new()).unwrap();
    }

    let plan = physical_plan(db, "MATCH (a:Person)-[:KNOWS]->(b:Company) RETURN a, b");
    match only_segment_op(&plan) {
        PhysicalOp::Expand {
            to,
            to_prop_filters,
            to_labels,
            ..
        } => {
            assert_eq!(*to, Slot(1), "b is the expand target");
            assert!(
                to_prop_filters.is_empty(),
                "b has no inline property filter"
            );
            assert_eq!(
                to_labels,
                &vec![LabelId(2)],
                "b's Company label must be preserved in to_labels on the Expand"
            );
        }
        other => panic!("expected Expand, got {other:?}"),
    }

    drop(borrowed);
    owned.close().unwrap();
}

#[test]
fn multi_anchor_pair_closes_with_a_build_set_target_and_correct_direction() {
    // Same fixture shape as `phase4_seed.rs`'s `multi_anchor_bound_endpoint`: two Online indexes,
    // `a` (Eq-card 5) wins Build, `b` (Eq-card 20) is Probe. `b` drives (it's the one with a real
    // scan node); the middle `m` is bound by an Expand from `b`; the edge `m -> a` (as *written*,
    // `(a)-[:KNOWS]->(m)`, so physically `m`'s edge to `a` is the reverse of the written direction)
    // must close as a BuildSet targeting `a`, with the direction inverted from how `a->m` was
    // written (Outgoing) to how `m` must search for it (Incoming).
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("multi-anchor").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    for _ in 0..20 {
        db.create_node(vec![LabelId(1)], PropMap::new()).unwrap();
    }
    for _ in 0..50 {
        db.create_node(vec![LabelId(2)], PropMap::new()).unwrap();
    }
    seed_online_index(db, LabelId(1), PropKeyId(3), grax_core::Value::Int(1), 5);
    seed_online_index(db, LabelId(2), PropKeyId(3), grax_core::Value::Int(2), 20);

    let plan = physical_plan(
        db,
        "MATCH (a:Person {id: 1})-[:KNOWS]->(m)-[:KNOWS]->(b:Company {id: 2}) RETURN a, m, b",
    );
    match only_segment_op(&plan) {
        PhysicalOp::ExpandInto {
            from,
            target,
            direction,
            child,
            ..
        } => {
            assert_eq!(
                *from,
                Slot(1),
                "drives from m, the side an Expand just bound"
            );
            match target {
                PhysicalCloseTarget::BuildSet { key, to_slot, .. } => {
                    assert_eq!(key.label, LabelId(1));
                    assert_eq!(*to_slot, Slot(0), "closes into a, the Build anchor");
                }
                other => panic!("expected a BuildSet target, got {other:?}"),
            }
            assert_eq!(
                *direction,
                grax_core::Direction::Incoming,
                "written as a->m (Outgoing); closing from m back onto a inverts it"
            );
            match &**child {
                PhysicalOp::Expand { from, to, .. } => {
                    assert_eq!(*from, Slot(2), "the probe seed, b");
                    assert_eq!(*to, Slot(1), "the freshly-bound middle node, m");
                }
                other => {
                    panic!("expected an Expand (b -> m) beneath the ExpandInto, got {other:?}")
                }
            }
        }
        other => panic!("expected ExpandInto, got {other:?}"),
    }

    drop(borrowed);
    owned.close().unwrap();
}
