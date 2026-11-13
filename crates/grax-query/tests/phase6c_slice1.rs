//! Core-P6B Slice 1, sub-slice 1c, Story 1 gate: the uncorrelated inline-literal independent-anchor
//! `CREATE` becomes a real capability (ADR-078's `ApplySeek` family, ADR-079's R01/R02/R03, ADR-082's
//! admission grammar). 1b's own `phase6b_slice1.rs` proves admission and the inert-marker shape for
//! every axis-A/axis-B case; this file proves the narrow eligible subset now executes for real, and
//! that everything else still stops at the marker exactly as 1b left it.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use grax_core::{LabelId, MemoryGovernor, NodeId, PropKeyId, ResultCell, Value};
use grax_index::PropIndex;
use grax_query::{
    bind_statement, execute, execute_profile_and_commit, execute_write_and_commit, lower_physical,
    lower_statement, parse_statement, push_down_filters, render_plan, select_seed_and_order,
    BindError, BoundParsedStatement, BoundStatement, ExecError, Expr, LogicalPlan, PhysicalOp,
    PhysicalParsedStatement, PlanNode, ProfileOutcome, ProfiledNode, ResultSet, SeekAtom,
    SeekSource, Slot, ValueSource,
};
use grax_storage::{
    Catalog, CatalogRow, Database, IndexState, StoreGraphStats, TopologyReadProduct,
};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_topology::StoreProductTopology;
use grax_traverse::{Caps, TraverseError};

fn schema(db: &Database) {
    let w = db.begin_write().unwrap();
    w.intern_label("Person").unwrap();
    w.intern_propkey("key").unwrap();
    w.intern_propkey("age").unwrap();
    w.intern_propkey("tag").unwrap();
    w.intern_propkey("name").unwrap();
    w.commit().unwrap();
}

/// Registers **one** `Online` `(label, prop)` index generation carrying every `(value, node)` entry
/// given -- mirrors `phase6b_slice3.rs`'s own same-named helper. Core-P6B sub-slice 3a, Story 5's
/// pushed-equality `ApplySeek` bridge tests need this to prove `populate_applyseek_selection`
/// genuinely promotes a pushed conjunct to a real index seek, not merely that the segment is admitted.
fn seed_online_index(db: &Database, label: LabelId, prop: PropKeyId, entries: &[(Value, NodeId)]) {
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
    for (value, node) in entries {
        let enc = grax_storage::order_key::encode(value).unwrap();
        w.prop_index_insert(index_id, generation, &enc, *node)
            .unwrap();
    }
    w.commit().unwrap();
}

fn bind_only(db: &Database, src: &str) -> Result<BoundParsedStatement, BindError> {
    let parsed = parse_statement(src).expect("must parse");
    let catalog = db.catalog().unwrap();
    bind_statement(&parsed, &catalog)
}

fn scopes_and_carried(
    bound: &BoundParsedStatement,
) -> (Vec<BTreeMap<String, Slot>>, Vec<BTreeSet<Slot>>) {
    match &bound.statement {
        BoundStatement::Query(q) => q
            .segments
            .iter()
            .map(|s| (s.scope.clone(), s.carried.clone()))
            .unzip(),
        _ => (Vec::new(), Vec::new()),
    }
}

fn plan(db: &Database, src: &str) -> (PhysicalParsedStatement, Vec<BTreeMap<String, Slot>>) {
    let bound = bind_only(db, src).expect("must bind");
    let (scopes, carried) = scopes_and_carried(&bound);
    let logical = lower_statement(&bound);
    let pushed = push_down_filters(logical, &scopes);
    let view = db.snapshot_read().unwrap();
    let stats = StoreGraphStats::new(&view);
    let index = PropIndex::new(&view);
    let catalog = db.catalog().unwrap();
    let seeded =
        select_seed_and_order(pushed, &carried, &stats, &catalog, &index).expect("plan ok");
    let physical = lower_physical(seeded, &index);
    (physical, scopes)
}

fn run(db: &Database, src: &str) -> Result<ResultSet, ExecError> {
    let (physical, scopes) = plan(db, src);
    let topo = StoreProductTopology::new(db.snapshot_read().unwrap());
    let catalog = db.catalog().unwrap();
    let gov = MemoryGovernor::new(1 << 20);
    execute(
        &physical,
        &scopes,
        &topo,
        &catalog,
        &HashMap::new(),
        db.database_id(),
        &gov,
        Caps::default(),
    )
}

/// Plans and executes `src` as a **write** statement against a fresh `WriteTxn`, committing only on
/// success -- `execute_write_and_commit` owns the whole commit/rollback lifecycle.
fn run_write_and_commit(db: &Database, src: &str) -> Result<ResultSet, ExecError> {
    let bound = bind_only(db, src).expect("must bind");
    let (scopes, carried) = scopes_and_carried(&bound);
    let logical = lower_statement(&bound);
    let pushed = push_down_filters(logical, &scopes);
    let w = db.begin_write().unwrap();
    let view = w.local_read();
    let stats = StoreGraphStats::new(&view);
    let index = PropIndex::new(&view);
    let catalog = db.catalog().unwrap();
    let seeded =
        select_seed_and_order(pushed, &carried, &stats, &catalog, &index).expect("plan ok");
    let physical = lower_physical(seeded, &index);
    let gov = MemoryGovernor::new(1 << 20);
    execute_write_and_commit(
        &physical,
        &scopes,
        w,
        &HashMap::new(),
        db.database_id(),
        &gov,
        Caps::default(),
        None,
        None,
    )
}

/// Like [`run_write_and_commit`], but with caller-supplied `params` -- Core-P6B sub-slice 3a, Story
/// 5's own parameter-anchored `ApplySeek` bridge tests need a real bound value for `$x`, which
/// `run_write_and_commit`'s own hard-coded `&HashMap::new()` cannot supply.
fn run_write_and_commit_with_params(
    db: &Database,
    src: &str,
    params: &HashMap<String, Value>,
) -> Result<ResultSet, ExecError> {
    let bound = bind_only(db, src).expect("must bind");
    let (scopes, carried) = scopes_and_carried(&bound);
    let logical = lower_statement(&bound);
    let pushed = push_down_filters(logical, &scopes);
    let w = db.begin_write().unwrap();
    let view = w.local_read();
    let stats = StoreGraphStats::new(&view);
    let index = PropIndex::new(&view);
    let catalog = db.catalog().unwrap();
    let seeded =
        select_seed_and_order(pushed, &carried, &stats, &catalog, &index).expect("plan ok");
    let physical = lower_physical(seeded, &index);
    let gov = MemoryGovernor::new(1 << 20);
    execute_write_and_commit(
        &physical,
        &scopes,
        w,
        params,
        db.database_id(),
        &gov,
        Caps::default(),
        None,
        None,
    )
}

/// Like [`run_write_and_commit`], but drives `src` through `execute_profile_and_commit` under
/// caller-supplied `gov`/`caps` -- lets a test exercise a pre-mutation rejection (a composed-frontier
/// cap breach or a governor byte refusal) while capturing the real annotated `PROFILE` tree,
/// following exactly `execute_profile_and_commit`'s own "auto-commit on `Complete`, roll back on
/// `Partial`/`Failed`" discipline, so a rejected leg here is provably never durable.
fn run_profile_write_and_commit(
    db: &Database,
    src: &str,
    gov: &MemoryGovernor,
    caps: Caps,
) -> ProfileOutcome {
    let bound = bind_only(db, src).expect("must bind");
    let (scopes, carried) = scopes_and_carried(&bound);
    let logical = lower_statement(&bound);
    let pushed = push_down_filters(logical, &scopes);
    let w = db.begin_write().unwrap();
    let view = w.local_read();
    let stats = StoreGraphStats::new(&view);
    let index = PropIndex::new(&view);
    let catalog = db.catalog().unwrap();
    let seeded =
        select_seed_and_order(pushed, &carried, &stats, &catalog, &index).expect("plan ok");
    let physical = lower_physical(seeded, &index);
    execute_profile_and_commit(
        &physical,
        &scopes,
        w,
        &HashMap::new(),
        db.database_id(),
        gov,
        caps,
    )
}

/// Depth-first search for at least one node in `root` (or its children) with `rows > 0` -- proves
/// real resolution work happened somewhere in the tree before a later failure, mirroring
/// `phase5_statement.rs`'s own `any_public_node_has_work` precedent for the identical "did anything
/// real happen before the failure" question, just against `rows` instead of `work`.
fn any_profiled_node_has_rows(node: &ProfiledNode) -> bool {
    node.rows > 0 || node.children.iter().any(any_profiled_node_has_rows)
}

/// The *final* segment's own leaf `Scan` op -- descends through whatever `Selection`/`Projection`/
/// `Create`/etc. wraps it (mirrors `phase6b_slice1.rs`'s own identically-named, identically-shaped
/// helper -- this crate keeps no shared test-support module, so each gate file carries its own copy).
fn descend_to_scan_op(plan: &grax_query::PhysicalPlan) -> &PhysicalOp {
    use grax_query::PhysicalPlan;
    match plan {
        PhysicalPlan::Scan(op) => op,
        PhysicalPlan::Selection { input, .. }
        | PhysicalPlan::Projection { input, .. }
        | PhysicalPlan::Aggregate { input, .. }
        | PhysicalPlan::OrderBy { input, .. }
        | PhysicalPlan::Skip { input, .. }
        | PhysicalPlan::Limit { input, .. }
        | PhysicalPlan::Create { input, .. }
        | PhysicalPlan::SetProp { input, .. }
        | PhysicalPlan::Remove { input, .. }
        | PhysicalPlan::Delete { input, .. } => descend_to_scan_op(input),
    }
}

fn segment_scan_op(physical: &PhysicalParsedStatement) -> &PhysicalOp {
    use grax_query::PhysicalStatement;
    let PhysicalStatement::Query(q) = &physical.statement else {
        panic!("expected a query statement");
    };
    descend_to_scan_op(q.segments.last().expect("at least one segment"))
}

/// Like [`segment_scan_op`], but for the segment at `idx` -- needed to inspect a cross-`WITH`
/// bridge's *origin* segment's own plan shape (its `ApplySeek`'s own driving `child` is always
/// `Unit`, since the origin's own scan already ran as that earlier segment's own plan; see
/// `cross_with_bridge_is_promoted_to_applyseek_driving_from_the_earlier_part`'s own doc).
fn segment_scan_op_at(physical: &PhysicalParsedStatement, idx: usize) -> &PhysicalOp {
    use grax_query::PhysicalStatement;
    let PhysicalStatement::Query(q) = &physical.statement else {
        panic!("expected a query statement");
    };
    descend_to_scan_op(q.segments.get(idx).expect("segment at idx must exist"))
}

/// The `pushed_where` field of any of the three seed-scan `PhysicalOp` variants
/// (`IndexSeekScan`/`LabelScan`/`AllNodesScan`) -- lets a test confirm a residual conjunct genuinely
/// reached the `ApplySeek` graph's own pushdown, not merely that execution happens to filter it
/// correctly somewhere else.
fn pushed_where_of(op: &PhysicalOp) -> &[Expr] {
    match op {
        PhysicalOp::IndexSeekScan { pushed_where, .. }
        | PhysicalOp::LabelScan { pushed_where, .. }
        | PhysicalOp::AllNodesScan { pushed_where, .. } => pushed_where,
        other => panic!("expected a seed-scan variant, got {other:?}"),
    }
}

fn int_at(rs: &ResultSet, r: usize, c: usize) -> i64 {
    match &rs.rows[r][c] {
        ResultCell::Value(Value::Int(n)) => *n,
        other => panic!("row {r} col {c}: expected Int, got {other:?}"),
    }
}

fn ints(rs: &ResultSet, c: usize) -> Vec<i64> {
    let mut out: Vec<i64> = (0..rs.rows.len()).map(|r| int_at(rs, r, c)).collect();
    out.sort_unstable();
    out
}

/// Depth-first search for the first node in `root` whose name is `name`.
fn find_node<'a>(root: &'a PlanNode, name: &str) -> Option<&'a PlanNode> {
    if root.name == name {
        return Some(root);
    }
    root.children.iter().find_map(|c| find_node(c, name))
}

fn seed_persons(db: &Database, key: i64, count: usize) {
    for _ in 0..count {
        run_write_and_commit(db, &format!("CREATE (:Person {{key: {key}}})")).expect("seed ok");
    }
}

/// Like [`seed_persons`], but each created node also carries a distinct `tag` -- lets a test
/// distinguish individual nodes that intentionally share the same `key` (the duplicate-key case),
/// so it can assert the *exact* resolved endpoint pairing rather than only a row/edge count.
fn seed_persons_tagged(db: &Database, key: i64, tags: &[i64]) {
    for &tag in tags {
        run_write_and_commit(db, &format!("CREATE (:Person {{key: {key}, tag: {tag}}})"))
            .expect("seed ok");
    }
}

/// Runs `src` (a two-column `RETURN`) and returns its rows as a sorted `(i64, i64)` multiset.
fn read_pairs(db: &Database, src: &str) -> Vec<(i64, i64)> {
    let rs = run(db, src).expect("read pairs");
    let mut out: Vec<(i64, i64)> = (0..rs.rows.len())
        .map(|r| (int_at(&rs, r, 0), int_at(&rs, r, 1)))
        .collect();
    out.sort_unstable();
    out
}

/// The full cross product of `driving_tags x applied_tags`, sorted -- the reference oracle
/// [`read_pairs`]'s result must match exactly.
fn reference_cross_product(driving_tags: &[i64], applied_tags: &[i64]) -> Vec<(i64, i64)> {
    let mut out: Vec<(i64, i64)> = driving_tags
        .iter()
        .flat_map(|&d| applied_tags.iter().map(move |&a| (d, a)))
        .collect();
    out.sort_unstable();
    out
}

#[test]
fn eligible_literal_bridge_lowers_to_single_child_applyseek() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("eligible-shape").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);

    let src = "MATCH (a:Person {key: 1}), (b:Person {key: 2}) CREATE (a)-[:R]->(b)";
    let (physical, _) = plan(db, src);
    assert!(
        matches!(segment_scan_op(&physical), PhysicalOp::ApplySeek { .. }),
        "an eligible literal-literal comma bridge must lower to ApplySeek"
    );

    let doc = render_plan(&physical);
    let root = doc.segments.last().expect("segment");
    let node = find_node(root, "ApplySeek").expect("EXPLAIN must render an ApplySeek node");
    assert_eq!(
        node.children.len(),
        1,
        "ApplySeek renders exactly one plan child -- `applied` is data, never a second plan child"
    );

    owned.close().unwrap();
}

#[test]
fn one_by_one_literal_bridge_creates_exactly_one_relationship() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("one-by-one").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);
    seed_persons(db, 1, 1);
    seed_persons(db, 2, 1);

    let base_edges = db.edge_count().unwrap();
    run_write_and_commit(
        db,
        "MATCH (a:Person {key: 1}), (b:Person {key: 2}) CREATE (a)-[:REL]->(b)",
    )
    .expect("eligible bridge must execute");
    assert_eq!(db.edge_count().unwrap(), base_edges + 1);
    drop(owned);

    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::open(path)).unwrap();

    let reopened = owned.handle();
    let rs = run(
        reopened,
        "MATCH (a:Person {key: 1})-[:REL]->(b:Person {key: 2}) RETURN b.key",
    )
    .expect("read after reopen");
    assert_eq!(ints(&rs, 0), vec![2]);

    owned.close().unwrap();
}

#[test]
fn literal_bridge_multiplicity_matches_reference_cross_product() {
    // 0/1/many on each side, against a hand-written reference cross-product oracle -- ADR-079's own
    // R03 multiplicity table verbatim: zero matches on either side -> zero rows, no error; 1x1 -> one
    // relationship; multiple -> the full bounded cross product. Each seeded node carries a distinct
    // `tag` so the assertion can compare the *exact* resolved `(driving_tag, applied_tag)` multiset
    // against the reference cross product, not merely a total count that duplicated/missing
    // pairings could also satisfy.
    for &driving_count in &[0i64, 1, 3] {
        for &applied_count in &[0i64, 1, 2] {
            let authority = TemporaryCleanupAuthority::new(
                TemporaryDatabaseTarget::reserve(&format!(
                    "multiplicity-{driving_count}-{applied_count}"
                ))
                .unwrap(),
            );
            let owned =
                OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
            let db = owned.handle();
            schema(db);
            let driving_tags: Vec<i64> = (0..driving_count).collect();
            let applied_tags: Vec<i64> = (100..100 + applied_count).collect();
            seed_persons_tagged(db, 10, &driving_tags);
            seed_persons_tagged(db, 20, &applied_tags);

            run_write_and_commit(
                db,
                "MATCH (a:Person {key: 10}), (b:Person {key: 20}) CREATE (a)-[:X]->(b)",
            )
            .expect("eligible bridge must execute for every cardinality combination");

            let actual = read_pairs(
                db,
                "MATCH (a:Person {key: 10})-[:X]->(b:Person {key: 20}) RETURN a.tag, b.tag",
            );
            let expected = reference_cross_product(&driving_tags, &applied_tags);
            assert_eq!(
                actual, expected,
                "driving={driving_count} applied={applied_count}: exact pairing mismatch"
            );
            assert_eq!(db.edge_count().unwrap(), expected.len() as u64);

            owned.close().unwrap();
        }
    }
}

#[test]
fn literal_bridge_duplicate_keys_are_not_deduplicated() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("duplicate-keys").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);
    let driving_tags: Vec<i64> = (0..2).collect();
    let applied_tags: Vec<i64> = (100..103).collect();
    seed_persons_tagged(db, 1, &driving_tags);
    seed_persons_tagged(db, 2, &applied_tags);

    run_write_and_commit(
        db,
        "MATCH (a:Person {key: 1}), (b:Person {key: 2}) CREATE (a)-[:R]->(b)",
    )
    .expect("eligible bridge must execute");

    let actual = read_pairs(
        db,
        "MATCH (a:Person {key: 1})-[:R]->(b:Person {key: 2}) RETURN a.tag, b.tag",
    );
    let expected = reference_cross_product(&driving_tags, &applied_tags);
    assert_eq!(
        actual, expected,
        "every matching pair on both sides must participate exactly once, none deduplicated or missing"
    );
    owned.close().unwrap();
}

#[test]
fn literal_bridge_shared_node_creates_a_self_loop() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("self-loop").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);
    // Exactly one Person satisfies both `a`'s and `b`'s predicate -- the same physical node.
    seed_persons(db, 1, 1);

    run_write_and_commit(
        db,
        "MATCH (a:Person {key: 1}), (b:Person {key: 1}) CREATE (a)-[:LOOP]->(b)",
    )
    .expect("eligible bridge must execute even when both anchors resolve to the same node");

    let forward = run(
        db,
        "MATCH (a:Person {key: 1})-[:LOOP]->(b:Person {key: 1}) RETURN a.key",
    )
    .expect("forward traversal");
    assert_eq!(forward.rows.len(), 1, "exactly one self-referencing edge");

    let backward = run(
        db,
        "MATCH (b:Person {key: 1})<-[:LOOP]-(a:Person {key: 1}) RETURN b.key",
    )
    .expect("reverse traversal");
    assert_eq!(
        backward.rows.len(),
        1,
        "the self-loop must be observable from both adjacency directions"
    );

    owned.close().unwrap();
}

#[test]
fn literal_bridge_repeated_execution_creates_parallel_edges() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("parallel-edges").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);
    seed_persons(db, 1, 1);
    seed_persons(db, 2, 1);

    let src = "MATCH (a:Person {key: 1}), (b:Person {key: 2}) CREATE (a)-[:R]->(b)";
    run_write_and_commit(db, src).expect("first execution");
    run_write_and_commit(db, src).expect("second execution");

    let rs = run(
        db,
        "MATCH (a:Person {key: 1})-[:R]->(b:Person {key: 2}) RETURN a.key",
    )
    .expect("read");
    assert_eq!(
        rs.rows.len(),
        2,
        "repeated execution creates fresh parallel edges, neither deduplicated nor overwritten"
    );

    owned.close().unwrap();
}

#[test]
fn unrelated_third_component_keeps_the_whole_segment_unsupported() {
    // `d` is excluded from ADR-082 clause 4's ceiling (its `age` is read as `a`'s own upstream
    // value-anchor source, and `d` is never touched by the CREATE) -- so bind-time admission
    // succeeds even though `d` is re-listed via a bare `MATCH (d)` in *this* segment (ordinary
    // carried-identity re-reference, not a fresh independent anchor). That re-listing is exactly
    // what makes `d` a third RAW node in `seg.pattern` alongside `a`/`b`, structurally identical to
    // the confound this story's classifier must close. In practice this fixture crosses a `WITH`
    // boundary, so `same_part_bridge`'s own nonempty-`seg.carried` guard rejects it first (`a`/`b`
    // are both matched in this one part, so the same-part branch applies, and that branch requires
    // an empty carried set regardless of any literal check) -- the *component* guard is proven
    // independently by `logical.rs`'s own
    // `applyseek_classifier_tests::three_raw_components_reject_even_when_every_other_criterion_holds`
    // unit test, which hand-constructs a carried-free fixture bind.rs cannot currently produce. This
    // integration-level test still matters: it proves the *end-to-end* outcome (whole segment stays
    // `Unsupported`, nothing partially executes) for a real, bind-reachable statement, regardless of
    // which specific criterion fires.
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("three-component-confound").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);

    let src = "MATCH (d:Person {key: 3}) WITH d \
               MATCH (d), (a:Person {key: 1, age: d.age}), (b:Person {key: 2}) \
               CREATE (a)-[:R]->(b) RETURN a.key, b.key";
    bind_only(db, src)
        .expect("d's exclusion from the ceiling must let this three-raw-component form bind");

    let (physical, _) = plan(db, src);
    assert!(
        matches!(segment_scan_op(&physical), PhysicalOp::Unsupported { .. }),
        "a genuinely third raw component must keep the whole segment marker-backed, not ApplySeek"
    );

    let err = run(db, src).unwrap_err();
    assert!(
        matches!(err, ExecError::Unsupported(_)),
        "execution must fail wholesale, never partially create the a-b relationship"
    );
    assert_eq!(
        db.edge_count().unwrap(),
        0,
        "no relationship may be created when the segment stays Unsupported"
    );

    owned.close().unwrap();
}

/// Asserts `src`'s final segment lowers to the inert marker, never `ApplySeek` -- the meaningful
/// check for "stays unsupported": unlike `run(db, src).unwrap_err()`, which returns
/// `ExecError::Unsupported` for *any* CREATE-containing statement run through the read-only
/// `execute()` entrypoint regardless of the physical plan shape (`compile_create`'s own
/// `write_txn()` check fires with the identical error variant when there is no `WriteTxn`), this
/// inspects `segment_scan_op` directly and so cannot pass for the wrong reason.
fn assert_stays_marker_backed(db: &Database, src: &str) {
    let (physical, _) = plan(db, src);
    assert!(
        matches!(segment_scan_op(&physical), PhysicalOp::Unsupported { .. }),
        "expected the marker for {src:?}, got {:?}",
        segment_scan_op(&physical)
    );
}

#[test]
fn correlated_and_where_forms_remain_unsupported() {
    // Core-P6B sub-slice 3a, Story 5 note: the comma-layout's own inline-`$`-parameter and
    // inline-literal-plus-non-equality-residual cases used to live here (this test's own former
    // name), but both now qualify for real `ApplySeek` execution -- see
    // `inline_parameter_bridge_is_promoted_to_applyseek` below. Every case remaining here is
    // unaffected by Story 5's widened checks (each rejected by its own, independent, still-unchanged
    // reason).
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("remain-unsupported").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);

    // Carried (WITH-derived) value anchor on one side: `k` is an `ExprKind::Variable`, never a
    // literal or a statement parameter -- `value_source_candidate` (Stories 1-4's own recognition,
    // reused verbatim by `slot_established_as_anchor`) never accepts it.
    let carried = "WITH 1 AS k MATCH (a:Person {key: 5}), (b:Person {key: k}) CREATE (a)-[:R]->(b)";
    bind_only(db, carried).expect("carried-value-anchored bridge must still bind");
    assert_stays_marker_backed(db, carried);

    // Both sides value-anchored via WITH.
    let both_carried = "WITH 1 AS j, 2 AS k MATCH (a:Person {key: j}), (b:Person {key: k}) \
                         CREATE (a)-[:R]->(b)";
    bind_only(db, both_carried).expect("both-value-anchored bridge must still bind");
    assert_stays_marker_backed(db, both_carried);

    // Top-level WHERE-spelled equality with no CREATE at all -- axis-B's own, structurally different
    // admission path (`classify_uncorrelated_literal_bridge`'s own check (1), "exactly one CREATE
    // write clause," rejects this before any of Story 5's own widened checks ever run).
    let where_form = "WITH 1 AS k MATCH (a:Person) WHERE a.key = k RETURN a";
    bind_only(db, where_form).expect("axis-B WHERE form must still bind");
    assert_stays_marker_backed(db, where_form);

    // Supplemental-literal correlated: `a` carries a genuine qualifying literal (`key: 1`) *and* a
    // second, carried-derived prop (`age: c.age`) on the same node -- rejected twice over:
    // `same_part_bridge`'s own nonempty-`seg.carried` guard (this segment has nonempty `seg.carried`,
    // since `c` crossed the `WITH`) rejects the whole segment regardless of the extra literal, and
    // `slot_established_as_anchor`'s own "every inline property must be literal-or-parameter" check
    // independently rejects `a`'s `age: c.age` (a `PropertyAccess`, never eligible) even if the
    // `seg.carried` guard were somehow bypassed.
    let supplemental_literal_correlated = "MATCH (c:Person {key: 9}) WITH c \
         MATCH (a:Person {key: 1, age: c.age}), (b:Person {key: 2}) CREATE (a)-[:R]->(b)";
    bind_only(db, supplemental_literal_correlated)
        .expect("supplemental-literal correlated bridge must still bind");
    assert_stays_marker_backed(db, supplemental_literal_correlated);

    owned.close().unwrap();
}

#[test]
fn same_part_chained_match_bridge_is_promoted_to_applyseek() {
    // Story 2 generalizes Story 1's single-`MATCH` comma-only classifier to the chained-`MATCH`
    // layout -- same-part `MATCH` clauses fold into one `seg.pattern` regardless of clause count, so
    // this fixture is structurally identical to the comma case at bind time. See
    // `phase6b_slice1.rs::same_part_chained_match_bridge_is_promoted_to_applyseek` for the
    // corresponding bind-level flip; this test proves the plan/EXPLAIN shape and multiplicity match
    // the comma layout's own reference-product oracle exactly.
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("chained-match-promoted").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);

    let src = "MATCH (a:Person {key: 1}) MATCH (b:Person {key: 2}) CREATE (a)-[:R]->(b)";
    bind_only(db, src).expect("a same-part chained-MATCH bridge must still bind");
    let (physical, _) = plan(db, src);
    assert!(
        matches!(segment_scan_op(&physical), PhysicalOp::ApplySeek { .. }),
        "an eligible chained-MATCH inline-literal bridge must lower to a real ApplySeek"
    );

    owned.close().unwrap();
}

#[test]
fn chained_match_bridge_multiplicity_matches_comma_layout() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("chained-match-multiplicity").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);

    seed_persons_tagged(db, 1, &[10, 11, 12]);
    seed_persons_tagged(db, 2, &[20, 21]);

    run_write_and_commit(
        db,
        "MATCH (a:Person {key: 1}) MATCH (b:Person {key: 2}) CREATE (a)-[:R]->(b)",
    )
    .expect("chained-MATCH bridge must execute");

    let pairs = read_pairs(
        db,
        "MATCH (a:Person {key: 1})-[:R]->(b:Person {key: 2}) RETURN a.tag, b.tag",
    );
    assert_eq!(pairs, reference_cross_product(&[10, 11, 12], &[20, 21]));

    owned.close().unwrap();
}

#[test]
fn chained_match_correlated_forms_remain_unsupported() {
    // Round-1 Story 2 review correction: the division's own text requires repeating the
    // carried/mixed marker negatives "in each binder-admitted layout," not just comma (Story 1's own
    // `correlated_and_where_forms_remain_unsupported` above) -- this is the chained-`MATCH` layout's
    // own copy. Core-P6B sub-slice 3a, Story 5 note: this test's own inline-`$`-parameter and
    // inline-literal-plus-non-equality-residual cases moved to
    // `inline_parameter_bridge_is_promoted_to_applyseek` (both now qualify); every case remaining
    // here is unaffected by Story 5's widened checks.
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("chained-match-negatives").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);

    let carried =
        "WITH 1 AS k MATCH (a:Person {key: 5}) MATCH (b:Person {key: k}) CREATE (a)-[:R]->(b)";
    bind_only(db, carried).expect("carried-value-anchored chained-MATCH bridge must still bind");
    assert_stays_marker_backed(db, carried);

    let both_carried = "WITH 1 AS j, 2 AS k MATCH (a:Person {key: j}) MATCH (b:Person {key: k}) \
                         CREATE (a)-[:R]->(b)";
    bind_only(db, both_carried).expect("both-value-anchored chained-MATCH bridge must still bind");
    assert_stays_marker_backed(db, both_carried);

    owned.close().unwrap();
}

#[test]
fn same_part_relationship_confound_keeps_the_whole_segment_unsupported() {
    // `a`'s own raw component in `seg.pattern` also contains `x`/the `S` relationship -- `a` is only
    // reachable *through* `x` via `S`, a requirement `ApplySeek`'s physical lowering (which only ever
    // seeks the one named `a` slot's own scan, via `lower_seed_scan`) would otherwise silently drop
    // from execution, creating `a`-`b` relationships for every `:Person{key:1}` node regardless of
    // whether it actually has an incoming `S` from some `x` -- a genuine semantic change from the
    // original `MATCH`. Closed by requiring the whole segment's read pattern to contain zero
    // relationships at all (round 2: the earlier singleton-component check alone missed the
    // self-loop variant below).
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("relationship-confound").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);

    let src = "MATCH (x:Person)-[:S]->(a:Person {key: 1}), (b:Person {key: 2}) \
               CREATE (a)-[:R]->(b)";
    bind_only(db, src).expect("must still bind (2 raw components, as before)");
    assert_stays_marker_backed(db, src);

    owned.close().unwrap();
}

#[test]
fn self_loop_relationship_confound_keeps_the_whole_segment_unsupported() {
    // `a`'s own component stays a size-1 *singleton* even though `S` is a real self-loop
    // relationship on `a` -- a self-loop edge's two ends are the same slot, so it never enlarges the
    // BFS component the singleton check alone would have inspected. Closed by requiring zero
    // relationships anywhere in the segment (criterion 5), which subsumes the singleton check.
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("self-loop-confound").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);

    let src = "MATCH (a:Person {key: 1})-[:S]->(a), (b:Person {key: 2}) CREATE (a)-[:R]->(b)";
    bind_only(db, src).expect("must still bind (2 raw components)");
    assert_stays_marker_backed(db, src);

    owned.close().unwrap();
}

#[test]
fn reversed_create_direction_still_drives_from_the_source_first_anchor() {
    // The locked "first-anchor-child" contract (`plan/v1/6b/stories/1c-division.md`'s Story 2
    // section): driving/applied order is derived from *source* (MATCH) position, never from which
    // endpoint the `CREATE` clause happens to name first. `CREATE (b)-[:R]->(a)` against
    // `MATCH (a {...}), (b {...})` must still drive from `a`.
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("reversed-create-direction").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);
    seed_persons(db, 1, 1);
    seed_persons(db, 2, 1);

    let src = "MATCH (a:Person {key: 1}), (b:Person {key: 2}) CREATE (b)-[:R]->(a)";
    let bound = bind_only(db, src).expect("must bind");
    let logical = lower_statement(&bound);
    let grax_query::LogicalStatement::Query(q) = logical.statement else {
        panic!("expected a logical query statement");
    };
    let seg = q.segments.last().expect("segment");
    let LogicalPlan::Create { input, .. } = seg else {
        panic!("expected the segment's plan to be a Create wrapping the bridge, got {seg:?}");
    };
    let LogicalPlan::ApplySeek { driving_slot, .. } = input.as_ref() else {
        panic!("expected the eligible bridge's read side to lower to ApplySeek, got {input:?}");
    };
    let (scopes, _) = scopes_and_carried(&bound);
    let a_slot = *scopes
        .last()
        .expect("segment")
        .get("a")
        .expect("a is in scope");
    assert_eq!(
        *driving_slot, a_slot,
        "the driving slot must be `a` (first in source order), even though CREATE names `b` first"
    );

    // The relationship's own direction is unaffected by which anchor drives -- it still runs
    // b -> a exactly as written.
    run_write_and_commit(db, src).expect("eligible bridge must execute");
    let rs = run(
        db,
        "MATCH (b:Person {key: 2})-[:R]->(a:Person {key: 1}) RETURN a.key",
    )
    .expect("read");
    assert_eq!(
        rs.rows.len(),
        1,
        "the b->a relationship must exist exactly as written"
    );

    owned.close().unwrap();
}

#[test]
fn unknown_label_anchor_yields_zero_relationships_not_an_unrestricted_scan() {
    // `:Missing` is never interned -- `slot_known_labels` drops `BoundLabel::Unknown` entries rather
    // than treating them as "no label filter," so without the `has_unknown_name` short-circuit this
    // would wrongly lower to an `AllNodesScan` filtered only by `key`, matching every `Person` node
    // regardless of the (nonexistent) `:Missing` label. Mirrors `lower_pattern`'s own identical,
    // already-established precedent for the ordinary connected-pattern path.
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("unknown-label-anchor").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);
    seed_persons(db, 1, 1);
    seed_persons(db, 2, 1);

    let src = "MATCH (a:Missing {key: 1}), (b:Person {key: 2}) CREATE (a)-[:R]->(b)";
    bind_only(db, src).expect("must still bind");
    let (physical, _) = plan(db, src);
    assert!(
        matches!(segment_scan_op(&physical), PhysicalOp::EmptyScan { .. }),
        "an unknown-label anchor must lower to a provably-empty scan, not ApplySeek"
    );

    run_write_and_commit(db, src).expect("must execute (R03: zero matches, zero rows, no error)");
    assert_eq!(
        db.edge_count().unwrap(),
        0,
        "an unknown label can match no node, so no relationship may be created -- not every Person"
    );

    owned.close().unwrap();
}

#[test]
fn untyped_relationship_is_not_promoted_to_applyseek() {
    // `compile_create`'s `resolve_rel_type` always rejects `BoundRelType::Any` -- an eligible-
    // looking bridge whose `CREATE` omits a relationship type must never promote to `ApplySeek` for
    // a shape that can never actually execute.
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("untyped-relationship").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);

    let src = "MATCH (a:Person {key: 1}), (b:Person {key: 2}) CREATE (a)-[]->(b)";
    bind_only(db, src).expect("must still bind");
    assert_stays_marker_backed(db, src);

    owned.close().unwrap();
}

#[test]
fn undirected_relationship_is_not_promoted_to_applyseek() {
    // `compile_create` always rejects `PatternDirection::Either` -- an otherwise-eligible bridge
    // whose `CREATE` omits a direction must never promote to `ApplySeek` for a shape that can never
    // actually execute.
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("undirected-relationship").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);

    let src = "MATCH (a:Person {key: 1}), (b:Person {key: 2}) CREATE (a)-[:R]-(b)";
    bind_only(db, src).expect("must still bind");
    assert_stays_marker_backed(db, src);

    owned.close().unwrap();
}

#[test]
fn read_only_disjoint_pattern_still_fails_admission() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("read-only-disjoint").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);

    // No bridging CREATE and no WITH-derived value anchor -- disjoint-pattern admission has no basis
    // at all here, unaffected by this story.
    let src = "MATCH (a:Person {key: 1}), (b:Person {key: 2}) RETURN a.key, b.key";
    let err = bind_only(db, src).unwrap_err();
    assert!(
        matches!(err, BindError::PatternNotConnected { .. }),
        "a read-only disjoint pattern must still fail binder admission, got {err:?}"
    );

    owned.close().unwrap();
}

#[test]
fn ordinary_connected_create_still_never_lowers_to_applyseek() {
    // The S0.6 diagnostic shape, reasserted locally (phase6b_slice1.rs's own
    // `ordinary_connected_create_is_not_reclassified` is this story's upstream regression guard;
    // this file adds the stronger, ApplySeek-specific assertion the new operator's existence makes
    // meaningful).
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("ordinary-connected").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);

    let seed = "CREATE (a:Person {key: 10})-[:OLD]->(b:Person {key: 11})";
    run_write_and_commit(db, seed).expect("seed must commit");

    let src = "MATCH (a:Person {key: 10})-[:OLD]->(b:Person {key: 11}) CREATE (a)-[:NEW]->(b)";
    let (physical, _) = plan(db, src);
    assert!(
        !matches!(segment_scan_op(&physical), PhysicalOp::ApplySeek { .. }),
        "an ordinary connected CREATE must never lower to ApplySeek"
    );

    run_write_and_commit(db, src).expect("an ordinary connected CREATE must still execute");
    assert_eq!(
        db.edge_count().unwrap(),
        2,
        "the pre-existing OLD edge plus the newly created NEW edge"
    );

    owned.close().unwrap();
}

#[test]
fn logical_plan_apply_seek_variant_is_produced_for_the_eligible_bridge() {
    // Cross-checks the classifier's own output at the logical layer, one level below the physical
    // assertions above -- `lower_segment` must choose `LogicalPlan::ApplySeek` over
    // `LogicalPlan::Unsupported` for the eligible shape.
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("logical-shape").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);

    let bound = bind_only(
        db,
        "MATCH (a:Person {key: 1}), (b:Person {key: 2}) CREATE (a)-[:R]->(b)",
    )
    .expect("must bind");
    let logical = lower_statement(&bound);
    let grax_query::LogicalStatement::Query(q) = logical.statement else {
        panic!("expected a logical query statement");
    };
    let seg = q.segments.last().expect("segment");
    let LogicalPlan::Create { input, .. } = seg else {
        panic!("expected the segment's plan to be a Create wrapping the bridge, got {seg:?}");
    };
    assert!(
        matches!(input.as_ref(), LogicalPlan::ApplySeek { .. }),
        "the eligible bridge's read side must lower to LogicalPlan::ApplySeek"
    );

    owned.close().unwrap();
}

#[test]
fn cross_with_bridge_is_promoted_to_applyseek_driving_from_the_earlier_part() {
    // Story 2's cross-`WITH` generalization: `a` is matched in the earlier part and carried in via
    // `WITH a`; `b` is matched in the CREATE-owning part. Physical lowering must produce an
    // `ApplySeek` whose one child is `Unit` (the incoming stream from `a`'s own part), never a scan
    // of `a` itself -- `a`'s own scan already ran as that earlier part's own `PatternScan`.
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("cross-with-promoted").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);

    let src = "MATCH (a:Person {key: 1}) WITH a MATCH (b:Person {key: 2}) CREATE (a)-[:R]->(b)";
    let (physical, _) = plan(db, src);
    let PhysicalOp::ApplySeek { child, .. } = segment_scan_op(&physical) else {
        panic!(
            "an eligible cross-WITH inline-literal bridge must lower to ApplySeek, got {:?}",
            segment_scan_op(&physical)
        );
    };
    assert!(
        matches!(child.as_ref(), PhysicalOp::Unit { .. }),
        "the cross-WITH bridge's driving child must be Unit (the incoming stream), got {child:?}"
    );

    owned.close().unwrap();
}

#[test]
fn cross_with_bridge_multiplicity_matches_comma_layout() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("cross-with-multiplicity").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);

    seed_persons_tagged(db, 1, &[10, 11, 12]);
    seed_persons_tagged(db, 2, &[20, 21]);

    run_write_and_commit(
        db,
        "MATCH (a:Person {key: 1}) WITH a MATCH (b:Person {key: 2}) CREATE (a)-[:R]->(b)",
    )
    .expect("cross-WITH bridge must execute");

    let pairs = read_pairs(
        db,
        "MATCH (a:Person {key: 1})-[:R]->(b:Person {key: 2}) RETURN a.tag, b.tag",
    );
    assert_eq!(pairs, reference_cross_product(&[10, 11, 12], &[20, 21]));

    owned.close().unwrap();
}

#[test]
fn cross_with_bridge_reversed_create_direction_still_drives_from_the_carried_origin() {
    // Holistic slice-1 audit finding: `classify_uncorrelated_literal_bridge`'s cross-`WITH` match
    // arm has two symmetric branches -- `(true, false) if carried(slot_y)` (the CREATE clause's own
    // *first*-named endpoint is local to this part, its second-named endpoint is the carried one)
    // and `(false, true) if carried(slot_x)` (the reverse). Every other cross-WITH test in this file
    // and in `phase6b_slice1.rs` writes `CREATE (a)-[:R]->(b)` with the carried endpoint named
    // first, exercising only the second branch -- the first branch was a real, shipped, but wholly
    // untested execution path. `CREATE (b)-[:R]->(a)` below (`b` local, named first; `a` carried,
    // named second) exercises the other one, mirroring the same-part
    // `reversed_create_direction_still_drives_from_the_source_first_anchor`'s own "source order,
    // never CREATE-written order, decides driving/applied" contract for the cross-WITH layout.
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("cross-with-reversed-direction").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);

    seed_persons_tagged(db, 1, &[10, 11, 12]);
    seed_persons_tagged(db, 2, &[20, 21]);

    let src = "MATCH (a:Person {key: 1}) WITH a MATCH (b:Person {key: 2}) CREATE (b)-[:R]->(a)";

    let bound = bind_only(db, src).expect("must bind");
    let logical = lower_statement(&bound);
    let grax_query::LogicalStatement::Query(q) = logical.statement else {
        panic!("expected a logical query statement");
    };
    let seg = q.segments.last().expect("segment");
    let LogicalPlan::Create { input, .. } = seg else {
        panic!("expected the segment's plan to be a Create wrapping the bridge, got {seg:?}");
    };
    let LogicalPlan::ApplySeek { driving_slot, .. } = input.as_ref() else {
        panic!(
            "expected the eligible cross-WITH bridge's read side to lower to ApplySeek, got {input:?}"
        );
    };
    let (scopes, _) = scopes_and_carried(&bound);
    let a_slot = *scopes
        .last()
        .expect("segment")
        .get("a")
        .expect("a is in scope");
    assert_eq!(
        *driving_slot, a_slot,
        "the driving slot must be `a` (matched in the earlier part), even though CREATE names \
         `b` first"
    );

    run_write_and_commit(db, src)
        .expect("eligible reversed-direction cross-WITH bridge must execute");

    let pairs = read_pairs(
        db,
        "MATCH (b:Person {key: 2})-[:R]->(a:Person {key: 1}) RETURN a.tag, b.tag",
    );
    assert_eq!(
        pairs,
        reference_cross_product(&[10, 11, 12], &[20, 21]),
        "the b->a relationship must exist for every pairing, exactly as written"
    );

    owned.close().unwrap();
}

#[test]
fn cross_with_correlated_forms_dispatch_only_the_completed_mixed_order() {
    // Round-1 Story 2 review correction: the division's own text requires repeating the
    // carried/mixed marker negatives "in each binder-admitted layout" -- this is the cross-`WITH`
    // layout's own copy, including a driving-(origin)-side carried-value case that has no analogue in
    // the comma/chained matrices at all (there is no "origin part" for those layouts). Core-P6B
    // sub-slice 3a, Story 5 note: this test's own inline-`$`-parameter (applied side) and
    // inline-literal-plus-non-equality-residual cases moved to
    // `inline_parameter_bridge_is_promoted_to_applyseek` (both now qualify); every case remaining
    // here is unaffected by Story 5's widened checks.
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("cross-with-negatives").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);

    // Carried-value-anchored on the local (applied) side.
    let carried_applied = "MATCH (a:Person {key: 1}) WITH a, 1 AS k MATCH (b:Person {key: k}) \
                            CREATE (a)-[:R]->(b)";
    bind_only(db, carried_applied)
        .expect("carried-value-anchored applied-side cross-WITH bridge must still bind");
    assert_stays_marker_backed(db, carried_applied);

    // Sub-slice 3c Pass 4 completes this mixed order: the correlated driving endpoint already ran
    // in the prior segment, so the final segment preserves that incoming row and applies `b`'s
    // statement-resolved literal anchor.
    let carried_driving = "WITH 1 AS k MATCH (a:Person {key: k}) WITH a MATCH (b:Person {key: 2}) \
                            CREATE (a)-[:R]->(b)";
    bind_only(db, carried_driving)
        .expect("carried-value-anchored driving-side cross-WITH bridge must bind");
    let (physical, _) = plan(db, carried_driving);
    assert!(matches!(
        segment_scan_op(&physical),
        PhysicalOp::ApplySeek { child, .. } if matches!(&**child, PhysicalOp::Unit { .. })
    ));

    // Both sides value-anchored.
    let both_carried = "WITH 1 AS j, 2 AS k MATCH (a:Person {key: j}) WITH a, k \
                         MATCH (b:Person {key: k}) CREATE (a)-[:R]->(b)";
    bind_only(db, both_carried).expect("both-value-anchored cross-WITH bridge must still bind");
    assert_stays_marker_backed(db, both_carried);

    owned.close().unwrap();
}

/// Core-P6B sub-slice 3a, Story 5: an inline statement-parameter anchor (`{key: $x}`) is exactly as
/// uncorrelated as an inline literal -- `value_source_candidate`'s own literal-or-parameter line,
/// reused by `slot_established_as_anchor`, admits it in every binder-admitted layout this file's own
/// negative tests used to reject it in (comma, chained-`MATCH`, cross-`WITH` applied side), plus a
/// cross-`WITH` origin-side case with no prior analogue at all.
#[test]
fn inline_parameter_bridge_is_promoted_to_applyseek() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("inline-parameter-promoted").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);
    let mut params = HashMap::new();
    params.insert("x".to_string(), Value::Int(1));

    // Comma layout.
    {
        let src = "MATCH (a:Person {key: $x}), (b:Person {key: 2}) CREATE (a)-[:R]->(b)";
        let (physical, _) = plan(db, src);
        assert!(
            matches!(segment_scan_op(&physical), PhysicalOp::ApplySeek { .. }),
            "a comma-layout inline-parameter-anchored bridge must promote to ApplySeek, got {:?}",
            segment_scan_op(&physical)
        );
        seed_persons(db, 1, 1);
        seed_persons(db, 2, 1);
        let base_edges = db.edge_count().unwrap();
        run_write_and_commit_with_params(db, src, &params)
            .expect("inline-parameter-anchored bridge must execute");
        assert_eq!(db.edge_count().unwrap(), base_edges + 1);
    }

    // Chained-`MATCH` layout.
    {
        let src = "MATCH (a:Person {key: $x}) MATCH (b:Person {key: 2}) CREATE (a)-[:R]->(b)";
        let (physical, _) = plan(db, src);
        assert!(
            matches!(segment_scan_op(&physical), PhysicalOp::ApplySeek { .. }),
            "a chained-MATCH inline-parameter-anchored bridge must promote to ApplySeek, got {:?}",
            segment_scan_op(&physical)
        );
        let base_edges = db.edge_count().unwrap();
        run_write_and_commit_with_params(db, src, &params)
            .expect("inline-parameter-anchored chained-MATCH bridge must execute");
        assert_eq!(db.edge_count().unwrap(), base_edges + 1);
    }

    // Cross-`WITH`, parameter on the local (applied) side.
    {
        let src =
            "MATCH (a:Person {key: 1}) WITH a MATCH (b:Person {key: $x}) CREATE (a)-[:R]->(b)";
        let mut applied_params = HashMap::new();
        applied_params.insert("x".to_string(), Value::Int(2));
        let (physical, _) = plan(db, src);
        assert!(
            matches!(segment_scan_op(&physical), PhysicalOp::ApplySeek { .. }),
            "a cross-WITH applied-side inline-parameter-anchored bridge must promote to ApplySeek, \
             got {:?}",
            segment_scan_op(&physical)
        );
        let base_edges = db.edge_count().unwrap();
        run_write_and_commit_with_params(db, src, &applied_params)
            .expect("cross-WITH applied-side inline-parameter-anchored bridge must execute");
        assert_eq!(db.edge_count().unwrap(), base_edges + 1);
    }

    // Cross-`WITH`, parameter on the driving (origin) side -- no prior analogue in this file at all.
    {
        let src =
            "MATCH (a:Person {key: $x}) WITH a MATCH (b:Person {key: 2}) CREATE (a)-[:R]->(b)";
        let (physical, _) = plan(db, src);
        assert!(
            matches!(segment_scan_op(&physical), PhysicalOp::ApplySeek { .. }),
            "a cross-WITH origin-side inline-parameter-anchored bridge must promote to ApplySeek, \
             got {:?}",
            segment_scan_op(&physical)
        );
        let base_edges = db.edge_count().unwrap();
        run_write_and_commit_with_params(db, src, &params)
            .expect("cross-WITH origin-side inline-parameter-anchored bridge must execute");
        assert_eq!(db.edge_count().unwrap(), base_edges + 1);
    }

    owned.close().unwrap();
}

/// Core-P6B sub-slice 3a, Story 5: an inline literal/parameter anchor already establishes a slot, so
/// a *non-equality* residual conjunct on that same slot (e.g. `a.age > 0`) rides along safely as an
/// ordinary post-seek check -- exactly like `PatternScan`'s own established residual-filter behavior
/// -- rather than disqualifying the whole segment the way *any* `WHERE` used to (before this pass, in
/// every one of comma/chained-`MATCH`/cross-`WITH` layouts).
#[test]
fn inline_literal_with_non_equality_residual_is_promoted_to_applyseek() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("residual-alongside-literal").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);
    let person = db.catalog().unwrap().label_id("Person").unwrap().unwrap();
    let key = db.catalog().unwrap().propkey_id("key").unwrap().unwrap();
    let age = db.catalog().unwrap().propkey_id("age").unwrap().unwrap();

    // `a` (age=10) qualifies via `key: 1`; `age > 0` must pass. A second `key: 1` node with
    // `age = -1` must be excluded by the residual, proving it is genuinely enforced, not merely
    // present-but-vacuous. Covers all three binder-admitted layouts (comma, chained-`MATCH`,
    // cross-`WITH`), asserting in each case that the residual conjunct is genuinely present in the
    // seed's own `pushed_where` (the `ApplySeek` graph-pushdown contract itself), not merely that
    // execution happens to filter it correctly somewhere.
    let good = db
        .create_node(
            vec![person],
            grax_core::PropMap::from([(key, Value::Int(1)), (age, Value::Int(10))]),
        )
        .unwrap();
    let excluded = db
        .create_node(
            vec![person],
            grax_core::PropMap::from([(key, Value::Int(1)), (age, Value::Int(-1))]),
        )
        .unwrap();
    seed_persons(db, 2, 1);

    // Comma layout: residual on the driving slot `a`.
    {
        let src =
            "MATCH (a:Person {key: 1}), (b:Person {key: 2}) WHERE a.age > 0 CREATE (a)-[:COMMA]->(b)";
        let (physical, _) = plan(db, src);
        match segment_scan_op(&physical) {
            PhysicalOp::ApplySeek { child, .. } => {
                assert_eq!(
                    pushed_where_of(child).len(),
                    1,
                    "the residual must be pushed onto the driving slot's own seed, got {child:?}"
                );
            }
            other => panic!("expected ApplySeek, got {other:?}"),
        }
        run_write_and_commit(db, src).expect("residual-qualified comma-layout bridge must execute");
        let pairs = read_pairs(
            db,
            "MATCH (a:Person {key: 1})-[:COMMA]->(b:Person {key: 2}) RETURN a.age, b.key",
        );
        assert_eq!(
            pairs,
            vec![(10, 2)],
            "only the age>0 node must have driven the bridge; excluded={excluded:?}, good={good:?}"
        );
    }

    // Chained-`MATCH` layout: residual on the driving slot `a`. A distinct relationship type
    // (`:CHAINED`) keeps this sub-case's own read query from also matching the comma sub-case's
    // already-committed edge between the same (key: 1)/(key: 2) node pair.
    {
        let src = "MATCH (a:Person {key: 1}) MATCH (b:Person {key: 2}) WHERE a.age > 0 \
                   CREATE (a)-[:CHAINED]->(b)";
        let (physical, _) = plan(db, src);
        match segment_scan_op(&physical) {
            PhysicalOp::ApplySeek { child, .. } => {
                assert_eq!(
                    pushed_where_of(child).len(),
                    1,
                    "the residual must be pushed onto the driving slot's own seed, got {child:?}"
                );
            }
            other => panic!("expected ApplySeek, got {other:?}"),
        }
        run_write_and_commit(db, src)
            .expect("residual-qualified chained-MATCH bridge must execute");
        let pairs = read_pairs(
            db,
            "MATCH (a:Person {key: 1})-[:CHAINED]->(b:Person {key: 2}) RETURN a.age, b.key",
        );
        assert_eq!(
            pairs,
            vec![(10, 2)],
            "only the age>0 node must have driven the chained-MATCH bridge"
        );
    }

    // Cross-`WITH` layout: residual on the local (applied) slot `b` -- exercises
    // `compile_applied_seek`'s own residual-check path, not the driving child's. A distinct
    // relationship type (`:CROSSWITH`) for the same reason as the chained-MATCH sub-case above.
    {
        let extra_good = db
            .create_node(
                vec![person],
                grax_core::PropMap::from([(key, Value::Int(2)), (age, Value::Int(30))]),
            )
            .unwrap();
        let extra_excluded = db
            .create_node(
                vec![person],
                grax_core::PropMap::from([(key, Value::Int(2)), (age, Value::Int(-30))]),
            )
            .unwrap();
        let src = "MATCH (a:Person {key: 1}) WITH a MATCH (b:Person {key: 2}) WHERE b.age > 0 \
                   CREATE (a)-[:CROSSWITH]->(b)";
        let (physical, _) = plan(db, src);
        match segment_scan_op(&physical) {
            PhysicalOp::ApplySeek { applied, .. } => {
                assert_eq!(
                    pushed_where_of(applied).len(),
                    1,
                    "the residual must be pushed onto the applied slot's own seed, got {applied:?}"
                );
            }
            other => panic!("expected ApplySeek, got {other:?}"),
        }
        run_write_and_commit(db, src).expect("residual-qualified cross-WITH bridge must execute");
        let pairs = read_pairs(
            db,
            "MATCH (a:Person {key: 1})-[:CROSSWITH]->(b:Person {key: 2}) RETURN a.key, b.age",
        );
        assert!(
            pairs.contains(&(1, 30)) && !pairs.iter().any(|&(_, age)| age == -30),
            "only the age>0 applied-side node must have qualified; \
             extra_good={extra_good:?} extra_excluded={extra_excluded:?}, pairs={pairs:?}"
        );
    }

    owned.close().unwrap();
}

/// Core-P6B sub-slice 3a, Story 5: a bridge endpoint anchored *solely* by a pushed-`WHERE` equality
/// (no inline property at all) qualifies exactly like an inline one, in either operand order and for
/// both a literal and a statement-parameter value -- and, with a genuinely `Online` index registered,
/// `populate_applyseek_selection` promotes it to a real `IndexSeekScan`, not merely admitting the
/// segment.
#[test]
fn pushed_equality_bridge_is_promoted_to_applyseek() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("pushed-equality-promoted").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);
    let person = db.catalog().unwrap().label_id("Person").unwrap().unwrap();
    let key = db.catalog().unwrap().propkey_id("key").unwrap().unwrap();

    let a1 = db
        .create_node(
            vec![person],
            grax_core::PropMap::from([(key, Value::Int(1))]),
        )
        .unwrap();
    seed_online_index(db, person, key, &[(Value::Int(1), a1)]);
    seed_persons(db, 2, 1);

    // Property-on-the-left, literal.
    {
        let src = "MATCH (a:Person), (b:Person {key: 2}) WHERE a.key = 1 CREATE (a)-[:R]->(b)";
        let (physical, _) = plan(db, src);
        match segment_scan_op(&physical) {
            PhysicalOp::ApplySeek { child, .. } => match &**child {
                PhysicalOp::IndexSeekScan {
                    key: seek_key,
                    seek,
                    ..
                } => {
                    assert_eq!(seek_key.label, person);
                    assert!(matches!(
                        seek,
                        SeekSource::Conjuncts(atoms)
                            if matches!(atoms.as_slice(), [SeekAtom::Eq(ValueSource::Literal(Value::Int(1)))])
                    ));
                }
                other => panic!("expected an IndexSeekScan child, got {other:?}"),
            },
            other => panic!("expected ApplySeek, got {other:?}"),
        }
        let base_edges = db.edge_count().unwrap();
        run_write_and_commit(db, src).expect("pushed-literal-equality bridge must execute");
        assert_eq!(db.edge_count().unwrap(), base_edges + 1);
    }

    // Property-on-the-right (reversed operand order), literal.
    {
        let src = "MATCH (a:Person), (b:Person {key: 2}) WHERE 1 = a.key CREATE (a)-[:R]->(b)";
        let (physical, _) = plan(db, src);
        match segment_scan_op(&physical) {
            PhysicalOp::ApplySeek { child, .. } => {
                assert!(matches!(&**child, PhysicalOp::IndexSeekScan { .. }));
            }
            other => panic!("expected ApplySeek, got {other:?}"),
        }
        let base_edges = db.edge_count().unwrap();
        run_write_and_commit(db, src)
            .expect("reversed pushed-literal-equality bridge must execute");
        assert_eq!(db.edge_count().unwrap(), base_edges + 1);
    }

    // Pushed statement-parameter equality.
    {
        let src = "MATCH (a:Person), (b:Person {key: 2}) WHERE a.key = $x CREATE (a)-[:R]->(b)";
        let (physical, _) = plan(db, src);
        match segment_scan_op(&physical) {
            PhysicalOp::ApplySeek { child, .. } => match &**child {
                PhysicalOp::IndexSeekScan { seek, .. } => {
                    assert!(matches!(
                        seek,
                        SeekSource::Conjuncts(atoms)
                            if matches!(atoms.as_slice(), [SeekAtom::Eq(ValueSource::Parameter(name))] if name == "x")
                    ));
                }
                other => panic!("expected an IndexSeekScan child, got {other:?}"),
            },
            other => panic!("expected ApplySeek, got {other:?}"),
        }
        let mut params = HashMap::new();
        params.insert("x".to_string(), Value::Int(1));
        let base_edges = db.edge_count().unwrap();
        run_write_and_commit_with_params(db, src, &params)
            .expect("pushed-parameter-equality bridge must execute");
        assert_eq!(db.edge_count().unwrap(), base_edges + 1);
    }

    // Cross-`WITH` *origin*-side pushed statement-parameter equality -- Story 5's own scope text
    // explicitly names "an originating segment whose anchor is established by a qualifying inline or
    // pushed literal/parameter equality," distinct from the applied (local) side already covered by
    // the inline cross-WITH tests elsewhere in this file.
    {
        let src =
            "MATCH (a:Person) WHERE a.key = $x WITH a MATCH (b:Person {key: 2}) CREATE (a)-[:R]->(b)";
        let (physical, _) = plan(db, src);
        // The bridge segment's own `ApplySeek` always has a `Unit` driving child in a cross-WITH
        // bridge (the origin's own scan already ran as *that* earlier segment's own plan -- see
        // `cross_with_bridge_is_promoted_to_applyseek_driving_from_the_earlier_part`'s own doc); the
        // pushed-equality promotion is only visible on the *origin* segment's own plan (index 0).
        match segment_scan_op(&physical) {
            PhysicalOp::ApplySeek { child, .. } => {
                assert!(
                    matches!(&**child, PhysicalOp::Unit { .. }),
                    "the cross-WITH bridge's driving child must be Unit, got {child:?}"
                );
            }
            other => panic!("expected ApplySeek, got {other:?}"),
        }
        match segment_scan_op_at(&physical, 0) {
            PhysicalOp::IndexSeekScan { key: seek_key, .. } => {
                assert_eq!(seek_key.label, person);
            }
            other => panic!("expected the origin segment's own IndexSeekScan, got {other:?}"),
        }
        let mut params = HashMap::new();
        params.insert("x".to_string(), Value::Int(1));
        let base_edges = db.edge_count().unwrap();
        run_write_and_commit_with_params(db, src, &params)
            .expect("cross-WITH origin-side pushed-parameter-equality bridge must execute");
        assert_eq!(db.edge_count().unwrap(), base_edges + 1);
    }

    // Applied-side pushed literal equality -- the driving slot (`b`, first in source order) is
    // inline-anchored, and the *applied* slot (`a`, second in source order) is anchored solely via a
    // pushed equality. Exercises `compile_applied_seek`'s own `IndexSeekScan` arm specifically (the
    // driving side always goes through the generic `compile_op`, a different function), which every
    // sub-case above happens to leave untested.
    {
        let src = "MATCH (b:Person {key: 2}), (a:Person) WHERE a.key = 1 CREATE (a)-[:R]->(b)";
        let (physical, _) = plan(db, src);
        match segment_scan_op(&physical) {
            PhysicalOp::ApplySeek { applied, .. } => match &**applied {
                PhysicalOp::IndexSeekScan {
                    key: seek_key,
                    seek,
                    ..
                } => {
                    assert_eq!(seek_key.label, person);
                    assert!(matches!(
                        seek,
                        SeekSource::Conjuncts(atoms)
                            if matches!(atoms.as_slice(), [SeekAtom::Eq(ValueSource::Literal(Value::Int(1)))])
                    ));
                }
                other => panic!("expected an IndexSeekScan applied anchor, got {other:?}"),
            },
            other => panic!("expected ApplySeek, got {other:?}"),
        }
        let base_edges = db.edge_count().unwrap();
        run_write_and_commit(db, src).expect("applied-side pushed-equality bridge must execute");
        assert_eq!(db.edge_count().unwrap(), base_edges + 1);
    }

    owned.close().unwrap();
}

/// Core-P6B sub-slice 3b, Story 17: the existing uncorrelated bridge admits the same parameter Range
/// and Prefix sources as an ordinary seed. Both cases exercise the applied-side
/// `compile_applied_seek` arm with two driving rows, and retain every source atom in the residual.
#[test]
fn pushed_range_and_prefix_bridges_are_promoted_to_applyseek() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("pushed-range-prefix-bridge").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);
    let catalog = db.catalog().unwrap();
    let person = catalog.label_id("Person").unwrap().unwrap();
    let key = catalog.propkey_id("key").unwrap().unwrap();
    let tag = catalog.propkey_id("tag").unwrap().unwrap();
    let name = catalog.propkey_id("name").unwrap().unwrap();
    drop(catalog);

    let a1 = db
        .create_node(
            vec![person],
            grax_core::PropMap::from([
                (key, Value::Int(1)),
                (name, Value::Str("alpha".to_string())),
            ]),
        )
        .unwrap();
    let a2 = db
        .create_node(
            vec![person],
            grax_core::PropMap::from([
                (key, Value::Int(2)),
                (name, Value::Str("alpine".to_string())),
            ]),
        )
        .unwrap();
    let a3 = db
        .create_node(
            vec![person],
            grax_core::PropMap::from([
                (key, Value::Int(3)),
                (name, Value::Str("beta".to_string())),
            ]),
        )
        .unwrap();
    let b1 = db
        .create_node(
            vec![person],
            grax_core::PropMap::from([(tag, Value::Int(9))]),
        )
        .unwrap();
    let b2 = db
        .create_node(
            vec![person],
            grax_core::PropMap::from([(tag, Value::Int(9))]),
        )
        .unwrap();
    seed_online_index(
        db,
        person,
        key,
        &[
            (Value::Int(1), a1),
            (Value::Int(2), a2),
            (Value::Int(3), a3),
        ],
    );
    seed_online_index(
        db,
        person,
        name,
        &[
            (Value::Str("alpha".to_string()), a1),
            (Value::Str("alpine".to_string()), a2),
            (Value::Str("beta".to_string()), a3),
        ],
    );
    seed_online_index(db, person, tag, &[(Value::Int(9), b1), (Value::Int(9), b2)]);

    let range = "MATCH (b:Person {tag: 9}), (a:Person) \
                 WHERE a.key >= $lo AND a.key < $hi CREATE (a)-[:R]->(b)";
    let (physical, _) = plan(db, range);
    match segment_scan_op(&physical) {
        PhysicalOp::ApplySeek { applied, .. } => match &**applied {
            PhysicalOp::IndexSeekScan {
                key: selected,
                seek,
                pushed_where,
                ..
            } => {
                assert_eq!(selected.prop, key);
                assert!(matches!(
                    seek,
                    SeekSource::Conjuncts(atoms)
                        if matches!(atoms.as_slice(), [SeekAtom::Lower { .. }, SeekAtom::Upper { .. }])
                ));
                assert_eq!(pushed_where.len(), 2);
            }
            other => panic!("expected an applied Range IndexSeekScan, got {other:?}"),
        },
        other => panic!("expected a Range ApplySeek bridge, got {other:?}"),
    }
    let range_params = HashMap::from([
        ("lo".to_string(), Value::Int(2)),
        ("hi".to_string(), Value::Int(3)),
    ]);
    let base_edges = db.edge_count().unwrap();
    run_write_and_commit_with_params(db, range, &range_params)
        .expect("parameter Range bridge must execute");
    assert_eq!(db.edge_count().unwrap(), base_edges + 2);

    let prefix = "MATCH (b:Person {tag: 9}), (a:Person) \
                  WHERE a.name STARTS WITH $prefix CREATE (a)-[:P]->(b)";
    let (physical, _) = plan(db, prefix);
    match segment_scan_op(&physical) {
        PhysicalOp::ApplySeek { applied, .. } => match &**applied {
            PhysicalOp::IndexSeekScan {
                key: selected,
                seek,
                pushed_where,
                ..
            } => {
                assert_eq!(selected.prop, name);
                assert!(matches!(
                    seek,
                    SeekSource::Conjuncts(atoms)
                        if matches!(atoms.as_slice(), [SeekAtom::Prefix(ValueSource::Parameter(value))] if value == "prefix")
                ));
                assert_eq!(pushed_where.len(), 1);
            }
            other => panic!("expected an applied Prefix IndexSeekScan, got {other:?}"),
        },
        other => panic!("expected a Prefix ApplySeek bridge, got {other:?}"),
    }
    let prefix_params = HashMap::from([("prefix".to_string(), Value::Str("al".to_string()))]);
    let base_edges = db.edge_count().unwrap();
    run_write_and_commit_with_params(db, prefix, &prefix_params)
        .expect("parameter Prefix bridge must execute");
    assert_eq!(db.edge_count().unwrap(), base_edges + 4);

    owned.close().unwrap();
}

/// A property-derived Range source is correlated across the two bridge endpoints. Story 17 widens
/// only statement-resolved literal/parameter sources, so this remains on the inert marker path.
#[test]
fn correlated_range_source_remains_marker_backed() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("correlated-range-bridge").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);

    let src = "MATCH (a:Person), (b:Person {key: 2}) WHERE a.key > b.key CREATE (a)-[:R]->(b)";
    bind_only(db, src).expect("must still bind");
    assert_stays_marker_backed(db, src);

    owned.close().unwrap();
}

/// Core-P6B sub-slice 3a, Story 5: a `WHERE` conjunct referencing a genuinely distinct, non-zero
/// `Slot` -- a computed scalar carried in via `WITH a, a.age AS c` (`effective_scope` gives *every*
/// scope entry, including a plain computed alias, a real `Slot` -- never zero, unlike a statement
/// parameter) -- that is neither the driving nor the applied endpoint, alongside an otherwise-eligible
/// bridge, must keep the whole segment marker-backed. Proves `where_conjuncts_reference_only`'s
/// whole-segment gate genuinely rejects a *real*, unrelated slot reference, not merely a
/// trivially-zero one (see the sibling zero-slot test below for that narrower case). `c` is derived
/// from `a`'s own property, not a fresh node pattern, specifically so the fixture itself can still
/// bind: a genuinely disjoint fresh node reference here (e.g. `MATCH (c:Person) ... WHERE c.key = 9`)
/// cannot even reach this check at all -- `bind_statement` itself already rejects the whole query with
/// `BindError::PatternNotConnected` at an earlier, structurally separate whole-query connectivity
/// gate, confirmed directly: it was the reason an earlier draft of this fixture, and this whole file's
/// own analogous cross-`WITH`-origin sibling test, could not use a fresh node either.
#[test]
fn unrelated_carried_slot_conjunct_keeps_the_whole_segment_unsupported() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("unrelated-carried-slot-conjunct").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);

    let src = "MATCH (a:Person {key: 1}) WITH a, a.age AS c MATCH (b:Person {key: 2}) \
               WHERE c > 0 CREATE (a)-[:R]->(b)";
    bind_only(db, src).expect("must still bind");
    assert_stays_marker_backed(db, src);

    owned.close().unwrap();
}

/// Core-P6B sub-slice 3a, Story 5: a `WHERE` conjunct referencing a statement parameter (`$c`,
/// resolving to *zero* slots -- `collect_variable_names` explicitly skips `ExprKind::Parameter`, so
/// `referenced_slots` never sees it at all), alongside an otherwise-eligible same-part bridge, must
/// also keep the whole segment marker-backed -- the same `where_conjuncts_reference_only` gate as the
/// sibling test above, exercised against a *zero*-slot conjunct instead of a genuinely distinct one.
/// Deliberately conservative, not a correctness-enforcement gap: a parameter-only conjunct is not
/// actually *correlated* (disabling this check does not leave `$c = 1` silently unenforced -- it would
/// remain the segment's own residual `Selection`, evaluated correctly against the bound parameter,
/// same as any other statement-parameter comparison elsewhere in this codebase), but this gate does
/// not special-case it, matching the acceptance criterion's own narrow "literal/parameter and
/// pushed-equality" framing rather than the widest theoretically-safe surface.
#[test]
fn unrelated_zero_slot_conjunct_keeps_the_whole_segment_unsupported() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("unrelated-zero-slot-conjunct").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);

    let src = "MATCH (a:Person {key: 1}), (b:Person {key: 2}) WHERE $c = 1 CREATE (a)-[:R]->(b)";
    bind_only(db, src).expect("must still bind");
    assert_stays_marker_backed(db, src);

    owned.close().unwrap();
}

/// Core-P6B sub-slice 3a, Story 5: the analogous zero-referenced-slot rejection at a cross-`WITH`
/// bridge's own *origin* segment (not the bridge-owning segment) -- proves the same
/// `where_conjuncts_reference_only` gate `cross_with_origin` now runs on the origin's own `WHERE`,
/// independent of the bridge segment's own gate. Uses a statement parameter (`$c`) as the zero-slot
/// conjunct: every fixture attempted with a genuinely distinct *node or computed-scalar `Slot`* in
/// this exact position (an ordinary `MATCH`-only origin segment, not the `CREATE`-owning bridge
/// segment) failed to even *bind* at all, with `BindError::PatternNotConnected` -- confirmed directly
/// by trying both a fresh disjoint node and a `WITH`-computed scalar derived from an unrelated node
/// (unlike the bridge-owning segment, which does have a working computed-scalar analogue; see the
/// sibling `unrelated_carried_slot_conjunct_keeps_the_whole_segment_unsupported` test above) -- so a
/// statement parameter is the only reachable way to exercise this specific check in isolation.
/// Deliberately conservative, not a correctness-enforcement gap: this rejection is not preventing an
/// otherwise-unenforced correlated read -- disabling the check (verified directly) does not leave
/// `$c = 1` silently unenforced; it would remain the origin segment's own residual `Selection`,
/// evaluated correctly against the bound parameter before the `CREATE` ever runs, same as any other
/// statement-parameter comparison elsewhere in this codebase. This gate simply does not special-case
/// a zero-slot conjunct, matching the acceptance criterion's own narrow "literal/parameter and
/// pushed-equality" framing rather than the widest theoretically-safe surface.
#[test]
fn unrelated_zero_slot_conjunct_at_the_origin_keeps_the_whole_segment_unsupported() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("unrelated-carried-conjunct-origin").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);

    let src = "MATCH (a:Person {key: 1}) WHERE $c = 1 WITH a MATCH (b:Person {key: 2}) \
               CREATE (a)-[:R]->(b)";
    bind_only(db, src).expect("must still bind");
    assert_stays_marker_backed(db, src);

    owned.close().unwrap();
}

#[test]
fn multi_hop_with_carried_anchor_is_promoted_to_applyseek() {
    // Round-1 Story 2 review correction: the division's "find the first endpoint's `MATCH`-origin
    // anchor in the earlier `BoundSegment`" does not imply adjacency. `a` is carried through **two**
    // `WITH`s here (the middle segment, `WITH a`, has no `MATCH` of its own at all -- a pure
    // pass-through) -- `cross_with_origin` walks backward through it to `a`'s real origin and must
    // still promote.
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("multi-hop-with-promoted").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);

    let src =
        "MATCH (a:Person {key: 1}) WITH a WITH a MATCH (b:Person {key: 2}) CREATE (a)-[:R]->(b)";
    let (physical, _) = plan(db, src);
    assert!(
        matches!(segment_scan_op(&physical), PhysicalOp::ApplySeek { .. }),
        "a driving anchor carried through two WITHs must still promote to ApplySeek, got {:?}",
        segment_scan_op(&physical)
    );

    seed_persons_tagged(db, 1, &[10, 11]);
    seed_persons_tagged(db, 2, &[20]);
    run_write_and_commit(db, src).expect("multi-hop-carried bridge must execute");
    let pairs = read_pairs(
        db,
        "MATCH (a:Person {key: 1})-[:R]->(b:Person {key: 2}) RETURN a.tag, b.tag",
    );
    assert_eq!(pairs, reference_cross_product(&[10, 11], &[20]));

    owned.close().unwrap();
}

#[test]
fn with_chain_re_match_of_a_non_literal_origin_is_not_promoted_to_applyseek() {
    // Round-2 Story 2 review finding: `a` is genuinely parameter-anchored at its own true origin
    // (segment 0), then *re-matched* one hop later with an inline literal (`tag: 10`) -- physical
    // lowering treats that re-match as a `ResidualFilter` on the already-bound `a`, never a fresh
    // literal-driven scan, so the walk-back must not mistake the re-match's own part for `a`'s real
    // origin (which is not literal at all) and must not silently ignore the re-match's own filter
    // either. The whole segment must stay marker-backed.
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("with-chain-rematch").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);

    let src = "MATCH (a:Person {key: $x}) WITH a MATCH (a {tag: 10}) WITH a \
               MATCH (b:Person {key: 2}) CREATE (a)-[:R]->(b)";
    bind_only(db, src).expect("a re-matched carried anchor must still bind through axis-A");
    assert_stays_marker_backed(db, src);

    owned.close().unwrap();
}

#[test]
fn with_chain_intervening_projection_where_is_not_promoted_to_applyseek() {
    // Round-2 Story 2 review finding: a trailing `WITH ... WHERE ...` attaches its `WHERE` to
    // `BoundSegment::projection`, never to a `BoundMatchClause` -- the walk-back's own `WHERE` guard
    // must inspect both, not just match-clause `WHERE`s, or it would walk straight through a part
    // that actually filters which `a` rows get carried forward, silently admitting rows the real
    // query would have filtered out.
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("with-chain-projection-where").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);

    let src = "MATCH (a:Person {key: 1}) WITH a WHERE a.age > 0 WITH a \
               MATCH (b:Person {key: 2}) CREATE (a)-[:R]->(b)";
    bind_only(db, src).expect("a filtering intervening WITH must still bind through axis-A");
    assert_stays_marker_backed(db, src);

    owned.close().unwrap();
}

/// Asserts `rs` has exactly one row whose three columns are `Node(a)`, `Node(b)`, `Edge(r)` with
/// `r.src == a.id`, `r.dst == b.id` -- and that a fresh read-back of the committed relationship (via
/// ordinary `MATCH` on `rel_type`, independent of this statement's own projection) resolves to the
/// exact same edge id, so the projected identity is proven against the actually-committed store, not
/// merely internally self-consistent. `rel_type` is parameterized (round-1 Story 2 review correction)
/// so a test with more than one `CREATE` against the same `(key: 1)`/`(key: 2)` node pair can give
/// each relationship its own type, keeping "exactly one `rel_type` edge between this pair" true for
/// every call even when earlier calls already committed a different-typed parallel edge.
fn assert_projects_endpoints_and_named_relationship(db: &Database, rs: &ResultSet, rel_type: &str) {
    assert_eq!(
        rs.rows.len(),
        1,
        "exactly one pairing, exactly one projected row"
    );
    let row = &rs.rows[0];
    let a_id = match &row[0] {
        ResultCell::Node(n) => n.id,
        other => panic!("expected column 0 to be a Node, got {other:?}"),
    };
    let b_id = match &row[1] {
        ResultCell::Node(n) => n.id,
        other => panic!("expected column 1 to be a Node, got {other:?}"),
    };
    let edge = match &row[2] {
        ResultCell::Edge(e) => e.clone(),
        other => panic!("expected column 2 to be an Edge, got {other:?}"),
    };
    assert_eq!(
        edge.src, a_id,
        "the projected relationship must start at the projected `a`"
    );
    assert_eq!(
        edge.dst, b_id,
        "the projected relationship must end at the projected `b`"
    );

    let reread = run(
        db,
        &format!("MATCH (x:Person {{key: 1}})-[e:{rel_type}]->(y:Person {{key: 2}}) RETURN e"),
    )
    .expect("read back the committed relationship");
    assert_eq!(
        reread.rows.len(),
        1,
        "exactly one {rel_type} edge must exist between this pair"
    );
    let reread_id = match &reread.rows[0][0] {
        ResultCell::Edge(e) => e.id,
        other => panic!("expected an Edge, got {other:?}"),
    };
    assert_eq!(
        reread_id, edge.id,
        "the projected edge must be the exact same edge a fresh MATCH finds in the committed store"
    );
}

#[test]
fn comma_layout_terminal_return_projects_endpoints_and_named_relationship() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("comma-terminal-return").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);
    seed_persons(db, 1, 1);
    seed_persons(db, 2, 1);

    let rs = run_write_and_commit(
        db,
        "MATCH (a:Person {key: 1}), (b:Person {key: 2}) CREATE (a)-[r:R]->(b) RETURN a, b, r",
    )
    .expect("comma bridge with a named relationship must execute and project");
    assert_projects_endpoints_and_named_relationship(db, &rs, "R");

    owned.close().unwrap();
}

#[test]
fn comma_layout_terminal_with_then_return_projects_endpoints_and_named_relationship() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("comma-terminal-with-return").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);
    seed_persons(db, 1, 1);
    seed_persons(db, 2, 1);

    let rs = run_write_and_commit(
        db,
        "MATCH (a:Person {key: 1}), (b:Person {key: 2}) CREATE (a)-[r:R]->(b) \
         WITH a, b, r RETURN a, b, r",
    )
    .expect("comma bridge must re-project through an intervening WITH");
    assert_projects_endpoints_and_named_relationship(db, &rs, "R");

    owned.close().unwrap();
}

#[test]
fn chained_match_layout_terminal_projection_projects_endpoints_and_named_relationship() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("chained-match-terminal").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);
    seed_persons(db, 1, 1);
    seed_persons(db, 2, 1);

    let rs = run_write_and_commit(
        db,
        "MATCH (a:Person {key: 1}) MATCH (b:Person {key: 2}) CREATE (a)-[r:R]->(b) RETURN a, b, r",
    )
    .expect("chained-MATCH bridge with a named relationship must execute and project");
    assert_projects_endpoints_and_named_relationship(db, &rs, "R");

    let rs = run_write_and_commit(
        db,
        "MATCH (a:Person {key: 1}) MATCH (b:Person {key: 2}) CREATE (a)-[r2:R2]->(b) \
         WITH a, b, r2 RETURN a, b, r2",
    )
    .expect("chained-MATCH bridge must re-project through an intervening WITH");
    assert_projects_endpoints_and_named_relationship(db, &rs, "R2");

    owned.close().unwrap();
}

#[test]
fn cross_with_layout_terminal_projection_projects_endpoints_and_named_relationship() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("cross-with-terminal").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);
    seed_persons(db, 1, 1);
    seed_persons(db, 2, 1);

    let rs = run_write_and_commit(
        db,
        "MATCH (a:Person {key: 1}) WITH a MATCH (b:Person {key: 2}) CREATE (a)-[r:R]->(b) \
         RETURN a, b, r",
    )
    .expect("cross-WITH bridge with a named relationship must execute and project");
    assert_projects_endpoints_and_named_relationship(db, &rs, "R");

    let rs = run_write_and_commit(
        db,
        "MATCH (a:Person {key: 1}) WITH a MATCH (b:Person {key: 2}) CREATE (a)-[r2:R2]->(b) \
         WITH a, b, r2 RETURN a, b, r2",
    )
    .expect("cross-WITH bridge must re-project through an intervening WITH");
    assert_projects_endpoints_and_named_relationship(db, &rs, "R2");

    owned.close().unwrap();
}

// ============================================================================================
// Story 3 round-1 review correction: the composed-frontier row-cap and actual-byte governor
// refusal legs each need real-storage-level proof (not just the grax-traverse-only synthetic
// proof `applyseek.rs`'s own private test seam supplies) that a pre-mutation rejection through the
// real ApplySeek/Create/WriteTxn pipeline leaves no relationship/adjacency/commit_seq effect, and
// that PROFILE work over the real physical tree shows genuine anchor resolution before the
// rejection. Both legs are reachable with ordinary real data (no synthetic injection needed) --
// only the two checked-arithmetic overflow arms `applyseek.rs`'s own private seam owns are
// genuinely unreachable this way.
//
// Round-2 correction: the original pass only checked `edge_count`/`commit_seq`. The division's own
// text additionally names adjacency (both directions), the endpoint-pair index (no matching pair
// findable via a fresh seek), type/statistics counters (the `R` type never durably interned, node
// count unaffected), and full total/per-owner governor restoration -- every check below is new.
// ============================================================================================

/// A full point-in-time reading of `gov`: the grand total plus the two owners this story's own
/// pre-mutation rejection legs can plausibly touch (`Query`, for real storage-cursor
/// materialization, and `EagerFrontier`, for the composed-frontier buffer itself) -- narrower than
/// `phase5_statement.rs`'s own all-13-owner `governor_snapshot` (this story's own rejected legs
/// never reach any other owner), but the same "total, not just one owner" principle.
fn governor_snapshot(gov: &MemoryGovernor) -> (usize, usize, usize) {
    (
        gov.in_use(),
        gov.in_use_by(grax_core::MemoryOwner::Query),
        gov.in_use_by(grax_core::MemoryOwner::EagerFrontier),
    )
}

/// Interns `name` as a real relationship type up front, in its own committed `WriteTxn` -- used
/// only by this story's own 2 rejection-leg tests below, never the shared `schema()` every other
/// test in this file also uses (the successful-retry test needs no pre-interning: it never checks
/// adjacency/statistics after a rejection, only write-txn/read-txn/wake-count state). Without this,
/// `MATCH (..)-[:R]->(..)` binds `:R` as `BoundRelType::Unknown` (never yet interned), which
/// `lower_physical_plan` short-circuits to a provably-empty `EmptyScan` (R03's own "zero matches ->
/// zero rows" rule, the same short-circuit `unknown_label_anchor_yields_zero_relationships_not_an_unrestricted_scan`
/// exercises for labels). An adjacency `MATCH` against an uninterned type is *vacuously* empty
/// regardless of whether a rejected leg behaved correctly at all -- it never reaches a real
/// index/adjacency read. Interning the type first makes it `BoundRelType::Known`, so the same
/// `MATCH` becomes a genuine adjacency lookup that only reads empty because no edge of that type
/// actually exists.
fn intern_reltype(db: &Database, name: &str) {
    let w = db.begin_write().unwrap();
    w.intern_reltype(name).unwrap();
    w.commit().unwrap();
}

/// The ids of every `:Person` node with the given `key`, via a real `MATCH` -- used to enumerate
/// the driving/applied node pairs for a direct raw endpoint-pair-index check.
fn node_ids(db: &Database, key: i64) -> Vec<grax_core::NodeId> {
    run(db, &format!("MATCH (n:Person {{key: {key}}}) RETURN n"))
        .unwrap()
        .rows
        .into_iter()
        .map(|row| match &row[0] {
            ResultCell::Node(n) => n.id,
            other => panic!("expected a Node, got {other:?}"),
        })
        .collect()
}

/// Asserts `db` shows none of `src`'s effects for the `(key: 1)`-`(key: 2)` pair after a rejected
/// leg: unchanged `commit_seq`/node count, zero matching relationships via ordinary `MATCH` in
/// *either* direction (a real base-adjacency read via `Expand`/`Topology::neighbors`, since
/// `rel_type` is pre-interned -- confirmed by direct inspection this fixture has no property index
/// and therefore never lowers to `ExpandInto`/`edges_between`, so this alone does **not** exercise
/// the endpoint-pair index), a **direct** raw `TopologyReadProduct::pair` check over every
/// driving/applied node
/// combination through `OUT_PAIR` in both orientations (the actual endpoint-pair-index proof, bypassing
/// planning entirely), and the relationship type's own real statistics counter
/// (`Database::reltype_count`) at zero (`rel_type` is deliberately pre-interned by the caller via
/// [`intern_reltype`], so its *interning status* proves nothing about whether a rejected leg
/// created an edge -- only the count does).
fn assert_rejected_leg_leaves_no_effect(
    db: &Database,
    base_seq: u64,
    base_nodes: u64,
    rel_type: &str,
) {
    assert_eq!(
        db.commit_seq().unwrap(),
        base_seq,
        "a rejected leg must never advance commit_seq"
    );
    assert_eq!(
        db.edge_count().unwrap(),
        0,
        "a rejected leg must leave no relationship durable"
    );
    assert_eq!(
        db.node_count().unwrap(),
        base_nodes,
        "a rejected leg must create no node either"
    );
    assert!(
        run(
            db,
            &format!("MATCH (a:Person {{key: 1}})-[:{rel_type}]->(b:Person {{key: 2}}) RETURN a"),
        )
        .unwrap()
        .rows
        .is_empty(),
        "outgoing base-adjacency for the pair must show no relationship after a rejected leg -- a \
         real adjacency read, since `rel_type` is pre-interned (never BoundRelType::Unknown/EmptyScan)"
    );
    assert!(
        run(
            db,
            &format!("MATCH (b:Person {{key: 2}})<-[:{rel_type}]-(a:Person {{key: 1}}) RETURN a"),
        )
        .unwrap()
        .rows
        .is_empty(),
        "incoming base-adjacency for the pair must show no relationship after a rejected leg"
    );
    let cat = db.catalog().unwrap();
    let rel_type_id = cat
        .reltype_id(rel_type)
        .unwrap()
        .expect("pre-interned by the caller, must already resolve");
    assert_eq!(
        db.reltype_count(rel_type_id).unwrap(),
        0,
        "the relationship type's own statistics counter must show zero instances after a \
         rejected leg"
    );

    // Round-4 review correction: the two MATCH-based adjacency checks above go through ordinary
    // planning, which -- confirmed by direct inspection -- lowers this fixture (no property index
    // on `key`) to `Expand` over base out/in adjacency, never `ExpandInto`/`edges_between`. They
    // therefore never touch the `OUT_PAIR` endpoint-pair index table at all. This direct
    // `TopologyReadProduct::pair` check is the real endpoint-pair-index proof the division names,
    // over every driving/applied node combination, in both stored directions.
    //
    // Round-5 review correction: `pair(from, into, ty, false)` is the incoming-direction probe --
    // it asks for edges *into* `from` *from* `into`, i.e. `into -> from`. Observing a would-be
    // `a -> b` edge through it therefore requires `pair(b, a, ty, false)`, not
    // `pair(a, b, ty, false)` (an earlier draft of this check used the latter, which actually asks
    // "does a `b -> a` edge exist?" -- the wrong question). The incoming probe now reaches the same
    // single `OUT_PAIR` table with its arguments swapped, so both assertions below read one table.
    let view = db.snapshot_read().unwrap();
    for a in node_ids(db, 1) {
        for b in node_ids(db, 2) {
            assert!(
                view.pair(a.get(), b.get(), Some(rel_type_id.get()), true)
                    .unwrap()
                    .is_empty(),
                "OUT_PAIR must show no {a:?}->{b:?} edge of this type after a rejected leg"
            );
            assert!(
                view.pair(b.get(), a.get(), Some(rel_type_id.get()), false)
                    .unwrap()
                    .is_empty(),
                "the incoming probe must show no {a:?}->{b:?} edge of this type after a rejected leg"
            );
        }
    }
}

#[test]
fn resource_cap_breach_reports_a_partial_profile_and_leaves_no_relationship_set() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("resource-cap-breach-profile").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);
    intern_reltype(db, "R");
    seed_persons_tagged(db, 1, &[10, 11]);
    seed_persons_tagged(db, 2, &[20, 21]);

    let base_seq = db.commit_seq().unwrap();
    let base_nodes = db.node_count().unwrap();
    let base_wakes = db.post_commit_wake_count();
    let gov = MemoryGovernor::new(1 << 20);
    let before = governor_snapshot(&gov);
    // A real 2x2 = 4 product, one row beyond a cap of 3.
    let outcome = run_profile_write_and_commit(
        db,
        "MATCH (a:Person {key: 1}), (b:Person {key: 2}) CREATE (a)-[:R]->(b)",
        &gov,
        Caps {
            max_rows: 3,
            ..Caps::default()
        },
    );
    match outcome {
        ProfileOutcome::Partial { plan, error } => {
            assert!(
                matches!(error, ExecError::Traverse(TraverseError::Cap(_))),
                "expected a Cap error, got {error:?}"
            );
            assert!(
                plan.segments.iter().any(any_profiled_node_has_rows),
                "the PROFILE tree must show real driving-anchor resolution work before the cap \
                 rejected the statement"
            );
        }
        other => panic!("expected ProfileOutcome::Partial, got {other:?}"),
    }

    assert_eq!(
        governor_snapshot(&gov),
        before,
        "total and per-owner (Query, EagerFrontier) governor usage must fully return to its \
         pre-attempt baseline after a rejected leg"
    );
    assert_eq!(
        db.post_commit_wake_count(),
        base_wakes,
        "a rejected leg must never wake the post-commit scheduler"
    );
    assert_rejected_leg_leaves_no_effect(db, base_seq, base_nodes, "R");

    drop(owned);
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::open(path)).unwrap();
    let reopened = owned.handle();
    assert_eq!(reopened.commit_seq().unwrap(), base_seq);
    assert_eq!(reopened.edge_count().unwrap(), 0);
    owned.close().unwrap();
}

#[test]
fn byte_governor_refusal_reports_a_partial_profile_and_leaves_no_relationship_set() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("byte-refusal-profile").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);
    intern_reltype(db, "R");
    seed_persons_tagged(db, 1, &[10, 11]);
    seed_persons_tagged(db, 2, &[20, 21]);

    let base_seq = db.commit_seq().unwrap();
    let base_nodes = db.node_count().unwrap();
    let base_wakes = db.post_commit_wake_count();
    // Deliberately tiny: real storage-cursor resolution for the driving anchor still succeeds
    // (the PROFILE tree shows real rows), but the frontier's own `EagerFrontier` byte reservation
    // does not.
    let gov = MemoryGovernor::new(8300);
    let before = governor_snapshot(&gov);
    let outcome = run_profile_write_and_commit(
        db,
        "MATCH (a:Person {key: 1}), (b:Person {key: 2}) CREATE (a)-[:R]->(b)",
        &gov,
        Caps::default(),
    );
    match outcome {
        ProfileOutcome::Partial { plan, error } => {
            let ExecError::Traverse(TraverseError::Resource(limit)) = &error else {
                panic!("expected a Resource (governor) refusal, got {error:?}");
            };
            assert_eq!(
                limit.owner,
                grax_core::MemoryOwner::EagerFrontier,
                "the refusal must be the composed frontier's own EagerFrontier growth, not an \
                 earlier storage-cursor reservation under a different owner, got {limit:?}"
            );
            assert!(
                plan.segments.iter().any(any_profiled_node_has_rows),
                "the PROFILE tree must show real driving-anchor resolution work before the byte \
                 refusal"
            );
        }
        other => panic!("expected ProfileOutcome::Partial, got {other:?}"),
    }

    assert_eq!(
        governor_snapshot(&gov),
        before,
        "total and per-owner (Query, EagerFrontier) governor usage must fully return to its \
         pre-attempt baseline after a rejected leg"
    );
    assert_eq!(
        db.post_commit_wake_count(),
        base_wakes,
        "a rejected leg must never wake the post-commit scheduler"
    );
    assert_rejected_leg_leaves_no_effect(db, base_seq, base_nodes, "R");

    drop(owned);
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::open(path)).unwrap();
    let reopened = owned.handle();
    assert_eq!(reopened.commit_seq().unwrap(), base_seq);
    assert_eq!(reopened.edge_count().unwrap(), 0);
    owned.close().unwrap();
}

#[test]
fn successful_retry_after_a_rejected_leg_leaks_no_cursor_or_writer_lane_state() {
    // Round-2 review finding: the grax-traverse-only retry test is synthetic (no real storage
    // cursor/writer lane exists there at all), so it cannot prove this half of the division's own
    // "a successful retry proves no leaked reservation, cursor, or writer-lane state." This test
    // proves it at the real-storage level instead: a rejected leg on a real `Database`, then a
    // fresh successful statement on the *same* `Database`, asserting no leaked read/write-txn
    // registration before the retry and an exact, uninflated edge count for the retry alone.
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("successful-retry-real-storage").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    schema(db);
    seed_persons_tagged(db, 1, &[10, 11]);
    seed_persons_tagged(db, 2, &[20, 21]);

    let base_wakes = db.post_commit_wake_count();
    let gov = MemoryGovernor::new(1 << 20);
    let rejected = run_profile_write_and_commit(
        db,
        "MATCH (a:Person {key: 1}), (b:Person {key: 2}) CREATE (a)-[:R]->(b)",
        &gov,
        Caps {
            max_rows: 3,
            ..Caps::default()
        },
    );
    assert!(
        matches!(rejected, ProfileOutcome::Partial { .. }),
        "expected the rejected leg to report Partial, got {rejected:?}"
    );

    assert!(
        !db.write_txn_active(),
        "the rejected leg's own WriteTxn must be unregistered before the retry"
    );
    assert_eq!(
        db.open_read_txn_count(),
        0,
        "the rejected leg must release every read-view owner before the retry"
    );
    assert_eq!(
        db.post_commit_wake_count(),
        base_wakes,
        "a rejected leg never wakes the post-commit scheduler"
    );

    // A fresh, successful statement on the identical `Database` (`run_write_and_commit` constructs
    // its own fresh governor internally, unrelated to the rejected leg's own `gov` above -- this
    // test's own claim is about `db`-level cursor/writer-lane state, not governor identity, which
    // is deliberately irrelevant here). The write/read-txn/wake-count checks just above are asserted
    // directly against `db` itself, not against either governor.
    let rs = run_write_and_commit(
        db,
        "MATCH (a:Person {key: 1}), (b:Person {key: 2}) CREATE (a)-[:R2]->(b)",
    )
    .expect("the retry must succeed cleanly, unaffected by the earlier rejected leg");
    assert_eq!(
        rs.rows.len(),
        4,
        "the retry's own real 2x2 product must fully commit"
    );
    assert_eq!(
        db.edge_count().unwrap(),
        4,
        "exactly the retry's own 4 relationships must exist -- nothing leaked from the rejected leg"
    );

    owned.close().unwrap();
}
