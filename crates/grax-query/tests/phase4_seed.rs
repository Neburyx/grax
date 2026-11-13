//! Phase 4 slice 9 gate: the optimizer's seed-selection + expansion-order rule
//! (`plan/4/phase-4-slices.md` slice 9) and the `WITH`-segment fold (carried variables as free,
//! pre-bound seeds, ADR-066). Unlike `phase4_logical.rs`'s filter-pushdown tests, this rule reads
//! live storage (`GraphStats`/`Index`), so every test here opens a small real, on-disk `Database` --
//! a `FakeStorage` can supply names (`Catalog`), but not cardinality/degree statistics.

use std::collections::{BTreeMap, BTreeSet};

use grax_core::{DatabaseId, LabelId, PropKeyId, PropMap, RelTypeId};
use grax_index::PropIndex;
use grax_query::{
    bind_statement, lower_statement, parse_statement, push_down_filters, select_seed_and_order,
    BoundStatement, LogicalParsedStatement, LogicalPlan, LogicalStatement, PlanStep, SeedKind,
    Slot,
};
use grax_storage::{order_key, CatalogRow, Database, IndexState};
use grax_testkit::{
    FakeStorage, OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget,
};

fn catalog() -> FakeStorage {
    let mut s = FakeStorage::new(DatabaseId(1));
    s.intern_label("Person", 1);
    s.intern_label("Company", 2);
    s.intern_reltype("KNOWS", 1);
    s.intern_reltype("WORKS_AT", 2);
    s.intern_propkey("name", 1);
    s.intern_propkey("age", 2);
    s.intern_propkey("id", 3);
    s
}

/// Registers one `Online` `(label, prop)` generation with `count` entries, every one keyed under
/// the same encoded `value` -- so the index's Eq-cardinality estimate, `total / distinct`, is
/// exactly `count` (one distinct value). Mirrors `grax-index/tests/prop_seek.rs`'s own
/// `seed_online_index` helper: this slice is read-only against the index catalog (DDL execution is
/// slice 16), so tests register rows directly through `grax-storage`'s primitives.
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
    let enc = order_key::encode(&value).unwrap();
    for i in 0..count {
        w.prop_index_insert(index_id, generation, &enc, grax_core::NodeId(10_000 + i))
            .unwrap();
    }
    w.commit().unwrap();
}

/// Runs the full pipeline through both optimizer rules in the pipeline's stated order (filter
/// pushdown, then seed selection) against a real `db`.
fn optimized_plan(db: &Database, src: &str) -> LogicalParsedStatement {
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
    // Planning (unlike this fixture's own binding above) reads the real on-disk `db`'s own
    // `Catalog`, matching `stats`/`index`'s own real-storage-backed construction -- pushed-equality
    // property-name resolution (Core-P6B sub-slice 3a, Story 4) needs a genuine, snapshot-backed
    // catalog, not the name-only `FakeStorage` this file's binder-focused tests otherwise use.
    let catalog = db.catalog().unwrap();
    let stats = grax_storage::StoreGraphStats::new(&view);
    let index = PropIndex::new(&view);
    select_seed_and_order(pushed, &carried, &stats, &catalog, &index)
        .expect("planning must not hit storage errors")
}

fn only_segment(stmt: &LogicalParsedStatement) -> &LogicalPlan {
    let LogicalStatement::Query(q) = &stmt.statement else {
        panic!("expected a Query statement")
    };
    assert_eq!(q.segments.len(), 1, "expected exactly one segment");
    &q.segments[0]
}

fn pattern_graph(plan: &LogicalPlan) -> &grax_query::PatternGraphPlan {
    match plan {
        LogicalPlan::PatternScan(g) => g,
        LogicalPlan::Projection { input, .. } => pattern_graph(input),
        LogicalPlan::Selection { input, .. } => pattern_graph(input),
        other => panic!("expected to find a PatternScan, got {other:?}"),
    }
}

#[test]
fn planner_deterministic() {
    // ADR-068: planning is a pure function of (bound AST, catalog snapshot, stats snapshot) -- no
    // clock, no RNG, no hidden state. Running it twice against the identical fixture must produce
    // byte-identical output (`LogicalPlan` can't derive `PartialEq` -- it transitively contains
    // `Expr`, which deliberately has none -- so compare via `Debug` string equality instead).
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("deterministic").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let a = db.create_node(vec![LabelId(1)], PropMap::new()).unwrap();
    let b = db.create_node(vec![LabelId(1)], PropMap::new()).unwrap();
    db.create_edge(a, b, RelTypeId(1), PropMap::new()).unwrap();

    let src = "MATCH (a:Person)-[:KNOWS]->(b:Person) WHERE a.age > 21 RETURN a, b";
    let first = format!("{:?}", optimized_plan(db, src));
    let second = format!("{:?}", optimized_plan(db, src));
    assert_eq!(first, second);

    drop(borrowed);
    owned.close().unwrap();
}

#[test]
fn with_segment_planning() {
    // The post-`WITH` seed *is* the upstream stream (`plan/4/phase-4-query-language.md`): `a` arrives
    // already bound from the first part, so the second part's plan must anchor on it directly, with
    // no cardinality-ranked scan -- even though `b` also carries a `Person` label and would
    // otherwise be a plausible ranked candidate too.
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("with-segment").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    db.create_node(vec![LabelId(1)], PropMap::new()).unwrap();

    let plan = optimized_plan(
        db,
        "MATCH (a:Person) WITH a MATCH (a)-[:KNOWS]->(b:Person) RETURN a, b",
    );
    let LogicalStatement::Query(q) = &plan.statement else {
        panic!("expected a Query statement")
    };
    assert_eq!(q.segments.len(), 2);

    let first_graph = pattern_graph(&q.segments[0]);
    assert_eq!(
        first_graph.order,
        vec![PlanStep::Seed {
            slot: Slot(0),
            kind: SeedKind::Ranked
        }],
        "the first, carried-free part ranks its own single candidate"
    );

    let second_graph = pattern_graph(&q.segments[1]);
    assert_eq!(
        second_graph.order[0],
        PlanStep::Seed {
            slot: Slot(0),
            kind: SeedKind::Carried
        },
        "the second part's seed is the carried `a`, not a ranked choice"
    );
    assert_eq!(
        second_graph.order.len(),
        2,
        "seed + one Expand for the KNOWS edge"
    );
    assert!(matches!(second_graph.order[1], PlanStep::Expand { .. }));

    drop(borrowed);
    owned.close().unwrap();
}

#[test]
fn expansion_order_uses_stats() {
    // Seed is pinned deterministically to `a` (Person's label cardinality is far lower than
    // Company's, and `a`'s slot -- 0 -- also wins any tie against `b`, which shares the `Person`
    // label). From `a`, two fresh edges compete: KNOWS (low reltype_count) must be scheduled before
    // WORKS_AT (high reltype_count) -- a lower estimated target cardinality wins (ADR-068).
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("expansion-order").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    db.create_node(vec![LabelId(1)], PropMap::new()).unwrap(); // label_cardinality(Person) = 1
    for _ in 0..20 {
        db.create_node(vec![LabelId(2)], PropMap::new()).unwrap(); // label_cardinality(Company) = 20
    }
    let n0 = db.create_node(vec![], PropMap::new()).unwrap();
    let n1 = db.create_node(vec![], PropMap::new()).unwrap();
    db.create_edge(n0, n1, RelTypeId(1), PropMap::new())
        .unwrap(); // reltype_count(KNOWS) = 1
    for _ in 0..5 {
        db.create_edge(n0, n1, RelTypeId(2), PropMap::new())
            .unwrap(); // reltype_count(WORKS_AT) = 5
    }

    let plan = optimized_plan(
        db,
        "MATCH (a:Person)-[:KNOWS]->(b:Person), (a)-[:WORKS_AT]->(c:Company) RETURN a, b, c",
    );
    let graph = pattern_graph(only_segment(&plan));

    assert_eq!(
        graph.order[0],
        PlanStep::Seed {
            slot: Slot(0),
            kind: SeedKind::Ranked
        },
        "a (Person, cardinality 1, and slot 0) must win the seed contest"
    );
    let knows_rel = graph
        .relationships
        .iter()
        .position(|r| matches!(&r.rel_type, grax_query::BoundRelType::Known(RelTypeId(1))))
        .unwrap();
    let works_at_rel = graph
        .relationships
        .iter()
        .position(|r| matches!(&r.rel_type, grax_query::BoundRelType::Known(RelTypeId(2))))
        .unwrap();
    let knows_step = graph
        .order
        .iter()
        .position(|s| matches!(s, PlanStep::Expand { rel_index } if *rel_index == knows_rel))
        .expect("KNOWS must be scheduled as an Expand");
    let works_at_step = graph
        .order
        .iter()
        .position(|s| matches!(s, PlanStep::Expand { rel_index } if *rel_index == works_at_rel))
        .expect("WORKS_AT must be scheduled as an Expand");
    assert!(
        knows_step < works_at_step,
        "the lower-avg-degree relationship type (KNOWS) must be scheduled before the higher one \
         (WORKS_AT)"
    );

    drop(borrowed);
    owned.close().unwrap();
}

#[test]
fn seed_selection_prefers_index_seek_over_cheaper_label_cardinality() {
    // `b`'s own label (`Company`, cardinality 5) is numerically *cheaper* than `a`'s label
    // (`Person`, cardinality 20) -- without indexing, `b` would win the seed contest. But `a` has an
    // inline equality property filter with an `Online` index registered (Eq-cardinality 10, still
    // numerically *higher* than `b`'s 5), and ADR-068's ranking is index-seek **over** label-scan as
    // a strict tier order, not a raw-number free-for-all: `a` must win regardless.
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("index-seek-tier").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    for _ in 0..20 {
        db.create_node(vec![LabelId(1)], PropMap::new()).unwrap(); // label_cardinality(Person) = 20
    }
    for _ in 0..5 {
        db.create_node(vec![LabelId(2)], PropMap::new()).unwrap(); // label_cardinality(Company) = 5
    }
    seed_online_index(
        db,
        LabelId(1),
        PropKeyId(1),
        grax_core::Value::Str("Ada".to_string()),
        10,
    ); // (Person, name) Eq-cardinality = 10

    let plan = optimized_plan(
        db,
        "MATCH (a:Person {name: 'Ada'})-[:KNOWS]->(b:Company) RETURN a, b",
    );
    let graph = pattern_graph(only_segment(&plan));
    assert_eq!(
        graph.order[0],
        PlanStep::Seed {
            slot: Slot(0),
            kind: SeedKind::Ranked
        },
        "a's index-seek tier must beat b's numerically-lower label-scan tier"
    );

    drop(borrowed);
    owned.close().unwrap();
}

#[test]
fn multi_anchor_bound_endpoint() {
    // ADR-067/slice 10: a connected pattern with *two* selective, index-seekable endpoints is
    // anchored from both ends, not just the single cheapest one. `a` has an Online (Person, id)
    // index (Eq-cardinality 5); `b` has an Online (Company, id) index (Eq-cardinality 20) -- both
    // qualify for the index-seek tier, so both anchor: `a` (lower cardinality) is Build, `b` is
    // Probe. `m` is fresh from both anchors at the start; whichever anchor's edge to `m` is
    // scheduled first (KNOWS, the only rel type here, ties on avg_degree between the two edges --
    // tie-break falls to rel_index, so the KNOWS edge from `a` wins) becomes an Expand binding `m`;
    // the *other* anchor's edge to the now-bound `m` then closes, exactly like the two-carried-
    // anchor case in `cyclic_pattern_with_two_carried_anchors_needs_no_ranking`, but for two fresh
    // ranked anchors instead of two carried ones.
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("multi-anchor").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    for _ in 0..50 {
        db.create_node(vec![LabelId(1)], PropMap::new()).unwrap(); // label_cardinality(Person) = 50
    }
    for _ in 0..50 {
        db.create_node(vec![LabelId(2)], PropMap::new()).unwrap(); // label_cardinality(Company) = 50
    }
    seed_online_index(db, LabelId(1), PropKeyId(3), grax_core::Value::Int(1), 5); // (Person, id) Eq-cardinality = 5
    seed_online_index(db, LabelId(2), PropKeyId(3), grax_core::Value::Int(2), 20); // (Company, id) Eq-cardinality = 20

    let plan = optimized_plan(
        db,
        "MATCH (a:Person {id: 1})-[:KNOWS]->(m)-[:KNOWS]->(b:Company {id: 2}) RETURN a, m, b",
    );
    let graph = pattern_graph(only_segment(&plan));

    let seeds: Vec<&PlanStep> = graph
        .order
        .iter()
        .filter(|s| matches!(s, PlanStep::Seed { .. }))
        .collect();
    assert_eq!(seeds.len(), 2, "both selective endpoints anchor the walk");
    assert_eq!(
        *seeds[0],
        PlanStep::Seed {
            slot: Slot(0),
            kind: SeedKind::Build
        },
        "a (Eq-cardinality 5) is the pair's cheaper, Build side"
    );
    assert_eq!(
        *seeds[1],
        PlanStep::Seed {
            slot: Slot(2),
            kind: SeedKind::Probe
        },
        "b (Eq-cardinality 20) is the pair's Probe side"
    );

    assert_eq!(
        graph
            .order
            .iter()
            .filter(|s| matches!(s, PlanStep::Expand { .. }))
            .count(),
        1,
        "m is bound by exactly one Expand, from whichever anchor's edge is scheduled first"
    );
    assert_eq!(
        graph
            .order
            .iter()
            .filter(|s| matches!(s, PlanStep::Close { .. }))
            .count(),
        1,
        "the other anchor's edge to the now-bound m closes rather than expanding again"
    );

    drop(borrowed);
    owned.close().unwrap();
}

#[test]
fn multi_anchor_does_not_apply_when_only_one_endpoint_is_indexed() {
    // Sanity check for the `< 2` branch: only `a` is indexed here (`b` has no inline property
    // filter at all, so it never even reaches `seed_rank`'s index-seek check) -- this must fall
    // back to slice 9's plain single-seed ranking, not a spurious Build/Probe pair.
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("multi-anchor-single").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    db.create_node(vec![LabelId(1)], PropMap::new()).unwrap();
    seed_online_index(db, LabelId(1), PropKeyId(3), grax_core::Value::Int(1), 3);

    let plan = optimized_plan(
        db,
        "MATCH (a:Person {id: 1})-[:KNOWS]->(b:Company) RETURN a, b",
    );
    let graph = pattern_graph(only_segment(&plan));
    assert_eq!(
        graph
            .order
            .iter()
            .filter(|s| matches!(s, PlanStep::Seed { .. }))
            .count(),
        1,
        "only one candidate qualifies for the index-seek tier, so this is a plain single seed"
    );
    assert_eq!(
        graph.order[0],
        PlanStep::Seed {
            slot: Slot(0),
            kind: SeedKind::Ranked
        }
    );

    drop(borrowed);
    owned.close().unwrap();
}

#[test]
fn cyclic_pattern_with_two_carried_anchors_needs_no_ranking() {
    // Two carried variables reappearing in one fresh pattern (`WITH a, c MATCH (a)-[:KNOWS]->(b)-
    // [:KNOWS]->(c)`) both pre-bind for free, with no ranking contention (this is *not* ADR-067's
    // multi-anchor machinery -- both are already concrete, bound-per-row values, not two competing
    // fresh index seeks). (`a` and `c` must already be connected in the *first* part -- ADR-066
    // rejects a carried-scope segment whose own fresh pattern doesn't touch the carried scope, so
    // `a`/`c` can't be introduced as an unconnected comma pattern there either.)
    //
    // Once the walk expands `a`'s edge to reach the still-fresh `b`, `b` becomes bound -- and the
    // *other* edge (`b`-`c`) now has both endpoints bound (`b` freshly, `c` since the start), so it
    // is correctly scheduled as a `Close`, not a second `Expand`. This is the same mechanism a
    // cycle/repeated-variable back-edge uses, just triggered by a carried anchor instead.
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("two-carried").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    db.create_node(vec![LabelId(1)], PropMap::new()).unwrap();

    let plan = optimized_plan(
        db,
        "MATCH (a:Person)-[:KNOWS]->(c:Person) WITH a, c \
         MATCH (a)-[:KNOWS]->(b)-[:KNOWS]->(c) RETURN a, b, c",
    );
    let LogicalStatement::Query(q) = &plan.statement else {
        panic!("expected a Query statement")
    };
    let second_graph = pattern_graph(&q.segments[1]);

    let seeds: Vec<&PlanStep> = second_graph
        .order
        .iter()
        .filter(|s| matches!(s, PlanStep::Seed { .. }))
        .collect();
    assert_eq!(
        seeds.len(),
        2,
        "both carried slots seed the walk, no ranking needed"
    );
    assert!(seeds.iter().all(|s| matches!(
        s,
        PlanStep::Seed {
            kind: SeedKind::Carried,
            ..
        }
    )));
    assert_eq!(
        second_graph
            .order
            .iter()
            .filter(|s| matches!(s, PlanStep::Expand { .. }))
            .count(),
        1,
        "only the first edge to reach the still-fresh b is an Expand"
    );
    assert_eq!(
        second_graph
            .order
            .iter()
            .filter(|s| matches!(s, PlanStep::Close { .. }))
            .count(),
        1,
        "once b is bound by the Expand, the edge from the other carried anchor to b closes"
    );

    drop(borrowed);
    owned.close().unwrap();
}

#[test]
fn empty_pattern_write_only_segment_has_no_order() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("empty-pattern").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();

    let plan = optimized_plan(db, "CREATE (n:Person {name: 'Ada'})");
    let LogicalPlan::Create { input, .. } = only_segment(&plan) else {
        panic!("expected Create directly at the top")
    };
    let LogicalPlan::PatternScan(graph) = &**input else {
        panic!("expected PatternScan under Create")
    };
    assert!(graph.scans.is_empty());
    assert!(graph.order.is_empty());

    drop(borrowed);
    owned.close().unwrap();
}
