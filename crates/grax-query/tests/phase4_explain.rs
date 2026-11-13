//! Phase 4 slice 12 gate: `EXPLAIN` plan-document rendering (`plan/4/phase-4-slices.md` slice 12;
//! ADR-064). Like `phase4_physical.rs`, every test runs the full pipeline (parse → bind → lower →
//! push_down_filters → select_seed_and_order → lower_physical → render_plan) against a small real,
//! on-disk `Database`, since seed classification depends on `Index::is_online`.

use std::collections::{BTreeMap, BTreeSet};

use grax_core::{DatabaseId, LabelId, PropKeyId, PropMap};
use grax_index::PropIndex;
use grax_query::{
    bind_statement, lower_physical, lower_statement, parse_statement, push_down_filters,
    render_plan, select_seed_and_order, BoundStatement, PlanDocument, PlanNode, Slot,
    StatementModifier,
};
use grax_storage::{CatalogRow, Database, IndexState, TraversalScanProduct};
use grax_testkit::{
    FakeStorage, OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget,
};

fn catalog() -> FakeStorage {
    let mut s = FakeStorage::new(DatabaseId(1));
    s.intern_label("Person", 1);
    s.intern_label("Company", 2);
    s.intern_reltype("KNOWS", 1);
    s.intern_propkey("name", 1);
    s.intern_propkey("age", 2);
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

fn explain_plan(db: &Database, src: &str) -> PlanDocument {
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
    let physical = lower_physical(seeded, &index);
    render_plan(&physical)
}

fn only_root(doc: &PlanDocument) -> &PlanNode {
    assert_eq!(doc.segments.len(), 1, "expected exactly one segment");
    &doc.segments[0]
}

/// Depth-first: the outermost `Projection`/`Filter`/etc. wrapper nodes down to the pattern tree's
/// own root. Used by tests that only care about the scan/expand shape, not the projection wrapper.
fn find_by_name<'a>(node: &'a PlanNode, name: &str) -> Option<&'a PlanNode> {
    if node.name == name {
        return Some(node);
    }
    node.children.iter().find_map(|c| find_by_name(c, name))
}

fn has_arg(node: &PlanNode, key: &str, needle: &str) -> bool {
    node.args
        .iter()
        .any(|(k, v)| k == key && v.contains(needle))
}

#[test]
fn explain_index_vs_scan() {
    // Same pattern text, planned twice against the same fixture data -- once with no index (falls
    // to LabelScan), once with an online index on the same label/prop (IndexSeekScan). This is the
    // differential ADR-064/phase4-slices.md's own test name names: EXPLAIN's shape moves with the
    // index, not with the query text.
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("index-vs-scan").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    db.create_node(vec![LabelId(1)], PropMap::new()).unwrap();

    let without_index = explain_plan(db, "MATCH (a:Person {name: 'Ada'}) RETURN a");
    let scan = find_by_name(only_root(&without_index), "LabelScan")
        .expect("no index online yet -- expected a LabelScan");
    assert!(has_arg(scan, "label", "LabelId(1)"));

    seed_online_index(
        db,
        LabelId(1),
        PropKeyId(1),
        grax_core::Value::Str("Ada".to_string()),
        3,
    );
    let with_index = explain_plan(db, "MATCH (a:Person {name: 'Ada'}) RETURN a");
    let seek = find_by_name(only_root(&with_index), "IndexSeekScan")
        .expect("index now online -- expected an IndexSeekScan");
    assert!(has_arg(seek, "key", "LabelId(1)"));
    assert!(
        find_by_name(only_root(&with_index), "LabelScan").is_none(),
        "should not also contain a LabelScan once the index is used"
    );

    drop(borrowed);
    owned.close().unwrap();
}

/// Core-P6B sub-slice 3a, Story 2: the deferred `SeekSource` an `IndexSeekScan` now carries in place
/// of a concrete `Predicate` must render exactly as stably as the concrete predicate it replaces
/// (ADR-068: planning is a pure function of one snapshot, no clock/RNG/hidden state), and the
/// promoted equality's own original expression must still be present as a residual check, per
/// ADR-050 — the same invariant `explain_index_vs_scan` above establishes for the pre-3a concrete
/// case, now re-proven for the equality-only deferred representation.
#[test]
fn explain_index_seek_is_stable_and_retains_its_residual() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("seek-stable-residual").unwrap(),
    );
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

    let src = "MATCH (a:Person {name: 'Ada'}) RETURN a";
    let first = format!("{:?}", explain_plan(db, src));
    let second = format!("{:?}", explain_plan(db, src));
    assert_eq!(
        first, second,
        "repeated EXPLAIN over the same fixture must be byte-identical"
    );

    let doc = explain_plan(db, src);
    let seek = find_by_name(only_root(&doc), "IndexSeekScan")
        .expect("index is online -- expected an IndexSeekScan");
    assert!(
        has_arg(seek, "predicate", "Eq"),
        "the deferred seek source must still render as an equality predicate"
    );
    assert!(
        has_arg(seek, "prop_filters", "PropKeyId(1)"),
        "the promoted equality's own inline prop_filters entry must remain as a residual check, \
         not be dropped as \"already applied\" (ADR-050)"
    );

    drop(borrowed);
    owned.close().unwrap();
}

#[test]
fn explain_expand_into() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("expand-into").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    db.create_node(vec![LabelId(1)], PropMap::new()).unwrap();

    let doc = explain_plan(
        db,
        "MATCH (a:Person)-[:KNOWS]->(b:Person)-[:KNOWS]->(a) RETURN a, b",
    );
    let into = find_by_name(only_root(&doc), "ExpandInto")
        .expect("the cyclic back-edge must classify as ExpandInto");
    assert!(
        has_arg(into, "target", "Slot(0)"),
        "expected the back-edge to close onto a's slot, got args: {:?}",
        into.args
    );
    assert!(
        find_by_name(only_root(&doc), "Expand").is_some(),
        "the first hop should still be an ordinary Expand"
    );

    drop(borrowed);
    owned.close().unwrap();
}

#[test]
fn explain_write_is_side_effect_free() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("write-side-effect-free").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let count_before = db
        .snapshot_read()
        .unwrap()
        .all_nodes_cursor(None)
        .unwrap()
        .count();
    assert_eq!(count_before, 0);

    // "BrandNewLabel" is deliberately absent from `catalog()` -- CREATE is allowed to name a label
    // that doesn't exist yet (interning happens only at real Mutation Coordinator execution, slice
    // 15/16); EXPLAIN must render it exactly as symbolic (BoundLabel::Unknown) as the binder left
    // it, never intern it as a side effect of planning.
    let parsed = parse_statement("EXPLAIN CREATE (n:BrandNewLabel {name: 'Ada'})").unwrap();
    let bound = bind_statement(&parsed, &catalog()).unwrap();
    assert_eq!(bound.modifier, Some(StatementModifier::Explain));
    let logical = lower_statement(&bound);
    let pushed = push_down_filters(logical, &[BTreeMap::new()]);
    let view = db.snapshot_read().unwrap();
    let catalog = db.catalog().unwrap();
    let stats = grax_storage::StoreGraphStats::new(&view);
    let index = PropIndex::new(&view);
    let seeded =
        select_seed_and_order(pushed, &[BTreeSet::new()], &stats, &catalog, &index).unwrap();
    let physical = lower_physical(seeded, &index);
    let doc = render_plan(&physical);

    assert_eq!(doc.modifier, Some(StatementModifier::Explain));
    let root = only_root(&doc);
    assert_eq!(root.name, "Create");
    assert!(
        root.args
            .iter()
            .any(|(_, v)| v.contains("BrandNewLabel") && v.contains("Unknown")),
        "expected the plan to carry BrandNewLabel symbolically, got args: {:?}",
        root.args
    );

    let count_after = db
        .snapshot_read()
        .unwrap()
        .all_nodes_cursor(None)
        .unwrap()
        .count();
    assert_eq!(count_after, 0, "EXPLAIN CREATE must write nothing");

    drop(view);
    drop(catalog);
    drop(borrowed);
    owned.close().unwrap();
}

#[test]
fn explain_profile_prefix_parse() {
    // EXPLAIN/PROFILE are statement prefixes only -- the rendered operator tree is identical either
    // way (or with no prefix at all); only PlanDocument::modifier differs. PROFILE's own execution
    // semantics (rows/work counters) are slice 17's; this slice only confirms the prefix threads
    // through to the plan document uniformly (ADR-064: "flows uniformly through Session::run").
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("profile-prefix").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    db.create_node(vec![LabelId(1)], PropMap::new()).unwrap();

    let plain = explain_plan(db, "MATCH (a:Person) RETURN a");
    let explained = explain_plan(db, "EXPLAIN MATCH (a:Person) RETURN a");
    let profiled = explain_plan(db, "PROFILE MATCH (a:Person) RETURN a");

    assert_eq!(plain.modifier, None);
    assert_eq!(explained.modifier, Some(StatementModifier::Explain));
    assert_eq!(profiled.modifier, Some(StatementModifier::Profile));

    // Same operator-tree shape regardless of prefix -- a fingerprint of names/topology only, not a
    // full field comparison: the source text's byte offsets shift by the prefix's own length
    // ("EXPLAIN "/"PROFILE " vs no prefix), which leaks into every Expr's embedded Span and would
    // make a literal PlanNode equality spuriously fail despite the classification being identical.
    fn shape(node: &PlanNode) -> String {
        let children: Vec<String> = node.children.iter().map(shape).collect();
        format!("{}[{}]", node.name, children.join(","))
    }
    assert_eq!(shape(&plain.segments[0]), shape(&explained.segments[0]));
    assert_eq!(shape(&plain.segments[0]), shape(&profiled.segments[0]));

    drop(borrowed);
    owned.close().unwrap();
}

#[test]
fn var_length_expand_names_reflect_target_shape() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("varlen-names").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    db.create_node(vec![LabelId(1)], PropMap::new()).unwrap();

    let fresh = explain_plan(db, "MATCH (a:Person)-[:KNOWS*1..3]->(b) RETURN a, b");
    assert!(
        find_by_name(only_root(&fresh), "VarLengthExpand").is_some(),
        "a fresh target should render as VarLengthExpand"
    );
    assert!(find_by_name(only_root(&fresh), "VarLengthExpandInto").is_none());

    let cyclic = explain_plan(db, "MATCH (a:Person)-[:KNOWS*1..3]->(a) RETURN a");
    assert!(
        find_by_name(only_root(&cyclic), "VarLengthExpandInto").is_some(),
        "a bound (Node) target should render as VarLengthExpandInto, not VarLengthExpand"
    );
    assert!(find_by_name(only_root(&cyclic), "VarLengthExpand").is_none());

    drop(borrowed);
    owned.close().unwrap();
}

#[test]
fn ddl_statement_renders_as_a_single_childless_node() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("ddl-node").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();

    let doc = explain_plan(db, "CREATE INDEX ON :Person(name)");
    assert_eq!(doc.segments.len(), 1);
    let node = &doc.segments[0];
    assert_eq!(node.name, "CreateIndex");
    assert!(node.children.is_empty());
    assert!(has_arg(node, "label", "Known(LabelId(1))"));
    assert!(has_arg(node, "prop", "Known(PropKeyId(1))"));

    drop(borrowed);
    owned.close().unwrap();
}

#[test]
fn multi_segment_query_renders_one_root_per_with_segment() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("multi-segment").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    db.create_node(vec![LabelId(1)], PropMap::new()).unwrap();

    let doc = explain_plan(
        db,
        "MATCH (a:Person) WITH a MATCH (a)-[:KNOWS]->(b:Person) RETURN a, b",
    );
    assert_eq!(
        doc.segments.len(),
        2,
        "one plan root per WITH-delimited segment"
    );
    // Second segment's own pattern starts from the carried `a`, so its Expand's `from` is a's slot.
    let expand = find_by_name(&doc.segments[1], "Expand").expect("expected an Expand");
    assert!(has_arg(expand, "from", "Slot(0)"));

    drop(borrowed);
    owned.close().unwrap();
}

#[test]
fn cross_segment_ids_are_continuous_and_non_overlapping() {
    // Review finding (slice 12): `next_id` is one counter shared across every segment's own
    // render_physical_plan call in `render_plan`, so a later WITH-segment's ids must never overlap
    // or reset -- the addressing scheme slice 17's PROFILE annotations key off needs global
    // uniqueness across the whole document, not just within one segment.
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("cross-segment-ids").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    db.create_node(vec![LabelId(1)], PropMap::new()).unwrap();

    let doc = explain_plan(
        db,
        "MATCH (a:Person) WITH a MATCH (a)-[:KNOWS]->(b:Person) RETURN a, b",
    );
    assert_eq!(doc.segments.len(), 2);

    let mut seg0_ids = Vec::new();
    collect_ids(&doc.segments[0], &mut seg0_ids);
    let mut seg1_ids = Vec::new();
    collect_ids(&doc.segments[1], &mut seg1_ids);

    assert!(!seg0_ids.is_empty() && !seg1_ids.is_empty());
    let seg0_max = *seg0_ids.iter().max().unwrap();
    let seg1_min = *seg1_ids.iter().min().unwrap();
    assert!(
        seg0_max < seg1_min,
        "segment 0's ids {seg0_ids:?} must all precede segment 1's ids {seg1_ids:?}"
    );

    let mut all_ids = seg0_ids;
    all_ids.extend(seg1_ids);
    let mut sorted = all_ids.clone();
    sorted.sort_unstable();
    sorted.dedup();
    assert_eq!(
        sorted.len(),
        all_ids.len(),
        "ids must be unique across the whole document, not just within one segment"
    );

    drop(borrowed);
    owned.close().unwrap();
}

fn collect_ids(node: &PlanNode, out: &mut Vec<usize>) {
    out.push(node.id);
    for child in &node.children {
        collect_ids(child, out);
    }
}

#[test]
fn residual_cross_variable_where_renders_as_filter() {
    // `a.age = b.age` references two different pattern variables, so push_down_filters cannot push
    // it into either scan -- it must survive as a residual LogicalPlan::Selection, which renders
    // here as a "Filter" node wrapping the pattern's own Expand/Scan chain (explain.rs's untested
    // PhysicalPlan::Selection arm, per the slice 12 review's follow-up-coverage finding).
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("residual-filter").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    db.create_node(vec![LabelId(1)], PropMap::new()).unwrap();

    let doc = explain_plan(
        db,
        "MATCH (a:Person)-[:KNOWS]->(b:Person) WHERE a.age = b.age RETURN a, b",
    );
    let root = only_root(&doc);
    assert_eq!(
        root.name, "Projection",
        "RETURN still wraps everything at the very top"
    );
    let filter = find_by_name(root, "Filter")
        .expect("a cross-variable WHERE conjunct must survive as a residual Filter");
    assert!(
        has_arg(filter, "predicate", "age"),
        "expected the residual predicate to mention the compared property, got args: {:?}",
        filter.args
    );
    assert!(
        find_by_name(filter, "Expand").is_some(),
        "the Filter must still wrap the pattern's own Expand chain"
    );

    drop(borrowed);
    owned.close().unwrap();
}

#[test]
fn aggregate_projection_renders_as_aggregate() {
    // `RETURN count(a)` makes the segment's projection an aggregate (bind.rs's
    // `expr_contains_aggregate`), which lowers to LogicalPlan::Aggregate -- explain.rs's untested
    // PhysicalPlan::Aggregate arm, per the slice 12 review's follow-up-coverage finding.
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("aggregate").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    db.create_node(vec![LabelId(1)], PropMap::new()).unwrap();

    let doc = explain_plan(db, "MATCH (a:Person) RETURN count(a) AS n");
    let root = only_root(&doc);
    assert_eq!(root.name, "Aggregate");
    assert!(
        has_arg(root, "items", "is_aggregate: true"),
        "expected the count(a) item to be marked is_aggregate, got args: {:?}",
        root.args
    );

    drop(borrowed);
    owned.close().unwrap();
}

#[test]
fn plan_node_ids_are_preorder_and_unique() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("preorder-ids").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    db.create_node(vec![LabelId(1)], PropMap::new()).unwrap();

    let doc = explain_plan(
        db,
        "MATCH (a:Person)-[:KNOWS]->(b:Person)-[:KNOWS]->(a) RETURN a, b",
    );
    let root = only_root(&doc);

    let mut seen = Vec::new();
    collect_ids(root, &mut seen);
    let mut sorted = seen.clone();
    sorted.sort_unstable();
    sorted.dedup();
    assert_eq!(sorted.len(), seen.len(), "every id must be unique");

    fn assert_preorder(node: &PlanNode) {
        for child in &node.children {
            assert!(
                node.id < child.id,
                "parent {} (id {}) must have a smaller id than child {} (id {})",
                node.name,
                node.id,
                child.name,
                child.id
            );
            assert_preorder(child);
        }
    }
    assert_preorder(root);

    drop(borrowed);
    owned.close().unwrap();
}

#[test]
fn plan_document_display_renders_without_panicking() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("display").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    db.create_node(vec![LabelId(1)], PropMap::new()).unwrap();

    let doc = explain_plan(db, "MATCH (a:Person)-[:KNOWS]->(b) RETURN a, b");
    let text = format!("{doc}");
    assert!(text.contains("Expand"));
    assert!(text.contains("LabelScan"));

    drop(borrowed);
    owned.close().unwrap();
}
