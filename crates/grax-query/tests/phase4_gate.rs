//! Phase 4 slice 19a gate: `optimizer_preserves_results` (`plan/4/phase-4-slices.md` slice 19).
//! ADR-068's whole contract is "a bad order is only slower, never wrong" — this file is what holds
//! that accountable: the same statement, planned once through the real cost-based
//! `select_seed_and_order` and once through the deliberately naive, cost-blind
//! `select_naive_seed_and_order` (which picks a different seed and a different expansion order
//! whenever there's a choice to make), must produce identical result sets end to end.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use grax_core::{MemoryGovernor, PropMap, Value};
use grax_index::PropIndex;
use grax_query::{
    bind_statement, execute, lower_physical, lower_statement, parse_statement, push_down_filters,
    render_plan, select_naive_seed_and_order, select_seed_and_order, BoundStatement,
    PhysicalParsedStatement, ResultSet, Slot,
};
use grax_storage::{Catalog, Database, StoreGraphStats};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_topology::StoreProductTopology;
use grax_traverse::Caps;

fn props(pairs: &[(grax_core::PropKeyId, Value)]) -> PropMap {
    pairs.iter().cloned().collect()
}

enum Optimizer {
    CostBased,
    Naive,
}

/// Bind/lower/plan `src` through either the real optimizer or its naive sibling.
fn plan_only(
    db: &Database,
    src: &str,
    which: Optimizer,
) -> (PhysicalParsedStatement, Vec<BTreeMap<String, Slot>>) {
    let parsed = parse_statement(src).expect("must parse");
    let catalog = db.catalog().unwrap();
    let bound = bind_statement(&parsed, &catalog).expect("must bind");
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
    let stats = StoreGraphStats::new(&view);
    let index = PropIndex::new(&view);
    let seeded = match which {
        Optimizer::CostBased => {
            select_seed_and_order(pushed, &carried, &stats, &catalog, &index).expect("plan ok")
        }
        Optimizer::Naive => select_naive_seed_and_order(pushed, &carried),
    };
    let physical: PhysicalParsedStatement = lower_physical(seeded, &index);
    (physical, scopes)
}

/// Bind/lower/plan `src` through either the real optimizer or its naive sibling, then execute.
fn run(db: &Database, src: &str, which: Optimizer) -> ResultSet {
    run_with_params(db, src, which, &HashMap::new())
}

fn run_with_params(
    db: &Database,
    src: &str,
    which: Optimizer,
    params: &HashMap<String, Value>,
) -> ResultSet {
    let (physical, scopes) = plan_only(db, src, which);

    let topo = StoreProductTopology::new(db.snapshot_read().unwrap());
    let catalog2 = db.catalog().unwrap();
    let gov = MemoryGovernor::new(1 << 20);
    execute(
        &physical,
        &scopes,
        &topo,
        &catalog2,
        params,
        db.database_id(),
        &gov,
        Caps::default(),
    )
    .expect("execution ok")
}

/// Every row rendered to its `Debug` text, sorted — a bag comparison (order-independent), matching
/// `phase-4-query-language.md`'s qualified differential-testing semantics for a statement with no
/// `ORDER BY` (this file's statements are all bare `MATCH ... RETURN`, no `ORDER BY`/`LIMIT`/`SKIP`,
/// so unqualified bag comparison is the correct rule here, not a shortcut).
fn bag(rs: &ResultSet) -> Vec<String> {
    let mut out: Vec<String> = rs.rows.iter().map(|r| format!("{r:?}")).collect();
    out.sort_unstable();
    out
}

fn assert_same_results(db: &Database, src: &str) {
    let optimized = run(db, src, Optimizer::CostBased);
    let naive = run(db, src, Optimizer::Naive);
    assert_eq!(
        optimized.columns, naive.columns,
        "column shape must match regardless of plan: {src}"
    );
    assert_eq!(
        bag(&optimized),
        bag(&naive),
        "optimized vs. naive plan disagree on results for: {src}"
    );
}

/// [`assert_same_results`] plus review-caught load-bearing proof that the two plans actually
/// *differ* in shape — without this, "same results" is true for the trivial, useless reason that
/// both sides compiled to the identical plan (a real risk here: with every candidate tied on label/
/// cardinality, the cost-based rule's tie-break and the naive rule's fixed choice coincide by
/// construction, so several of this file's own patterns need a deliberately skewed inline filter,
/// like the ones below, before there is any real choice for the two rules to disagree over).
fn assert_same_results_and_differing_plan(db: &Database, src: &str) {
    assert_same_results(db, src);
    let (optimized, _) = plan_only(db, src, Optimizer::CostBased);
    let (naive, _) = plan_only(db, src, Optimizer::Naive);
    assert_ne!(
        format!("{}", render_plan(&optimized)),
        format!("{}", render_plan(&naive)),
        "the cost-based and naive plans must genuinely differ for: {src}"
    );
}

/// A small graph with two labels/rel-types and an online index on `Person.name`, so a fresh seed
/// candidate genuinely has a choice between an index-seek, a label-scan, and (for the naive rule)
/// neither — the choices `cap.a3.index_seek.inline_literal_equality` identifies and the two rules
/// are expected to disagree on.
fn build_fixture(tag: &str) -> (OwnedTemporaryDatabase<Database>, grax_core::PropKeyId) {
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    let w = db.begin_write().unwrap();
    let person = w.intern_label("Person").unwrap();
    let company = w.intern_label("Company").unwrap();
    let knows = w.intern_reltype("KNOWS").unwrap();
    let works_at = w.intern_reltype("WORKS_AT").unwrap();
    let name = w.intern_propkey("name").unwrap();
    w.commit().unwrap();

    let job = db.create_index(person, name).unwrap();
    let gov = MemoryGovernor::new(1 << 20);
    loop {
        match db.run_index_job_segment(job, 64).unwrap() {
            grax_storage::SegmentOutcome::Completed => break,
            grax_storage::SegmentOutcome::NoOp => panic!("index job never progressed"),
            grax_storage::SegmentOutcome::Progressed => continue,
        }
    }
    drop(gov);

    let alice = db
        .create_node(vec![person], props(&[(name, Value::Str("Alice".into()))]))
        .unwrap();
    let bob = db
        .create_node(vec![person], props(&[(name, Value::Str("Bob".into()))]))
        .unwrap();
    let carol = db
        .create_node(vec![person], props(&[(name, Value::Str("Carol".into()))]))
        .unwrap();
    let acme = db
        .create_node(vec![company], props(&[(name, Value::Str("Acme".into()))]))
        .unwrap();

    db.create_edge(alice, bob, knows, PropMap::new()).unwrap();
    db.create_edge(bob, carol, knows, PropMap::new()).unwrap();
    db.create_edge(carol, alice, knows, PropMap::new()).unwrap(); // closes the triangle
    db.create_edge(alice, acme, works_at, PropMap::new())
        .unwrap();
    db.create_edge(bob, acme, works_at, PropMap::new()).unwrap();

    (owned, name)
}

#[test]
fn optimizer_preserves_results_single_node() {
    // No seed *choice* is possible for a single-variable pattern — both rules must pick this one
    // node regardless of ranking, so this can never demonstrate a genuine divergence (review-caught:
    // don't mistake it for one). Kept anyway as a trivial-case correctness check for the naive rule.
    let (fx, _name) = build_fixture("single-node");
    assert_same_results(fx.handle(), "MATCH (p:Person) RETURN p");
    fx.close().unwrap();
}

#[test]
fn optimizer_preserves_results_indexed_seed() {
    // Same "no choice possible" structural note as `single_node` — one variable, one seed either way.
    let (fx, _name) = build_fixture("indexed-seed");
    assert_same_results(fx.handle(), "MATCH (p:Person {name: 'Alice'}) RETURN p");
    fx.close().unwrap();
}

#[test]
fn optimizer_preserves_results_one_hop() {
    // `b`'s inline indexed filter is what forces a genuine divergence: without it, `a`/`b` tie on
    // label cardinality and *both* rules fall back to the same "smallest slot" tie-break — the naive
    // rule's fixed rule and the cost-based rule's own tie-break coincide whenever there's no other
    // signal to break the tie (review-caught: the un-filtered version of this query was silently
    // vacuous, always compiling to the identical plan on both sides).
    let (fx, _name) = build_fixture("one-hop");
    assert_same_results_and_differing_plan(
        fx.handle(),
        "MATCH (a:Person)-[:KNOWS]->(b:Person {name: 'Bob'}) RETURN a, b",
    );
    fx.close().unwrap();
}

#[test]
fn optimizer_preserves_results_two_hop_chain() {
    // Same fix as `one_hop`: `c`'s inline filter breaks the label-cardinality tie that would
    // otherwise make both rules pick the same "smallest slot" seed (`a`).
    let (fx, _name) = build_fixture("two-hop-chain");
    assert_same_results_and_differing_plan(
        fx.handle(),
        "MATCH (a:Person)-[:KNOWS]->(b:Person)-[:KNOWS]->(c:Person {name: 'Carol'}) \
         RETURN a, b, c",
    );
    fx.close().unwrap();
}

#[test]
fn optimizer_preserves_results_triangle_cycle() {
    // Same fix as `one_hop`/`two_hop_chain` — see `triangle_index_changes_seed` (below) for the
    // detailed walk-through of exactly which relationship's classification flips as a result.
    let (fx, _name) = build_fixture("triangle");
    assert_same_results_and_differing_plan(
        fx.handle(),
        "MATCH (a:Person)-[:KNOWS]->(b:Person)-[:KNOWS]->(c:Person {name: 'Carol'})\
         -[:KNOWS]->(a) RETURN a, b, c",
    );
    fx.close().unwrap();
}

#[test]
fn optimizer_preserves_results_two_indexed_endpoints() {
    // Both `a` and `b` carry an inline indexed-property filter — the ADR-067 multi-anchor tier the
    // real optimizer specifically targets; the naive rule never anchors a pair at all.
    let (fx, _name) = build_fixture("two-indexed");
    assert_same_results_and_differing_plan(
        fx.handle(),
        "MATCH (a:Person {name: 'Alice'})-[:KNOWS]->(b:Person {name: 'Bob'}) RETURN a, b",
    );
    fx.close().unwrap();
}

#[test]
fn optimizer_preserves_results_cross_label_one_hop() {
    // No inline filter needed here: `Person`/`Company` are two genuinely different-cardinality
    // labels in `build_fixture` (3 vs. 1), so the cost-based rule's tier-1 label-cardinality ranking
    // already prefers `c` (the rarer label) over the naive rule's fixed "smallest slot" (`a`).
    let (fx, _name) = build_fixture("cross-label");
    assert_same_results_and_differing_plan(
        fx.handle(),
        "MATCH (a:Person)-[:WORKS_AT]->(c:Company) RETURN a, c",
    );
    fx.close().unwrap();
}

#[test]
fn optimizer_preserves_results_with_carried_anchor() {
    // A second segment's pattern starts from a carried variable (`b`) — the `SeedKind::Carried`
    // branch in both `compute_order` and `compute_naive_order`, distinct from the fresh-component
    // ranking path every other test here exercises. Structurally "no choice possible" like
    // `single_node`/`indexed_seed`: a carried slot is always seeded identically by both rules, and
    // the one remaining fresh slot (`c`) has only one edge to reach it — kept as a trivial-case
    // correctness check for the carried-anchor code path, not a divergence demonstration.
    let (fx, _name) = build_fixture("with-carried");
    assert_same_results(
        fx.handle(),
        "MATCH (a:Person)-[:KNOWS]->(b:Person) WITH b MATCH (b)-[:WORKS_AT]->(c:Company) \
         RETURN b, c",
    );
    fx.close().unwrap();
}

// ================================================================================================
// triangle_index_changes_seed (slice 19c; `plan/4/phase-4-query-language.md`'s own "seed changes the
// spanning tree" scenario): a 3-node/3-edge cycle, planned once before an index exists (label-scan
// tier, tie-broken to the pattern's smallest slot) and once after (the filtered node's index-seek
// tier wins instead) — results must be identical even though the chosen seed, and therefore which
// relationship the walk classifies as the *closing* one, genuinely differs under
// `cap.a3.index_seek.inline_literal_equality` and `cap.a3.index_seek.result_parity`.
// ================================================================================================

#[test]
fn triangle_index_changes_seed() {
    // `c`'s inline filter is the only thing that can ever promote it to the index-seek tier — `a`
    // and `b` are otherwise the same label/cardinality, so *before* the index exists the smallest-
    // slot tie-break (`a`, introduced first) wins; *after*, `c`'s tier-0 index-seek candidacy beats
    // everyone else's tier-1 label-scan, regardless of slot order. One database throughout (not two
    // separate fixtures) so a bag comparison of hydrated rows never has to account for two different
    // `DatabaseId`s stamped onto otherwise-identical node snapshots.
    let src = "MATCH (a:Person)-[:KNOWS]->(b:Person)-[:KNOWS]->(c:Person {name: 'Carol'})\
               -[:KNOWS]->(a) RETURN a, b, c";

    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("triangle-index").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let w = db.begin_write().unwrap();
    let person = w.intern_label("Person").unwrap();
    let knows = w.intern_reltype("KNOWS").unwrap();
    let name = w.intern_propkey("name").unwrap();
    w.commit().unwrap();
    let a = db
        .create_node(vec![person], props(&[(name, Value::Str("Alice".into()))]))
        .unwrap();
    let b = db
        .create_node(vec![person], props(&[(name, Value::Str("Bob".into()))]))
        .unwrap();
    let c = db
        .create_node(vec![person], props(&[(name, Value::Str("Carol".into()))]))
        .unwrap();
    db.create_edge(a, b, knows, PropMap::new()).unwrap();
    db.create_edge(b, c, knows, PropMap::new()).unwrap();
    db.create_edge(c, a, knows, PropMap::new()).unwrap();

    let before_result = run(db, src, Optimizer::CostBased);
    let (before_physical, _) = plan_only(db, src, Optimizer::CostBased);
    let before_plan = format!("{}", render_plan(&before_physical));

    let job = db.create_index(person, name).unwrap();
    loop {
        match db.run_index_job_segment(job, 64).unwrap() {
            grax_storage::SegmentOutcome::Completed => break,
            grax_storage::SegmentOutcome::NoOp => panic!("index job never progressed"),
            grax_storage::SegmentOutcome::Progressed => continue,
        }
    }

    let after_result = run(db, src, Optimizer::CostBased);
    let (after_physical, _) = plan_only(db, src, Optimizer::CostBased);
    let after_plan = format!("{}", render_plan(&after_physical));

    assert_ne!(
        before_plan, after_plan,
        "the index's presence must genuinely change the chosen plan shape"
    );
    assert_eq!(
        bag(&before_result),
        bag(&after_result),
        "the same triangle must match identically regardless of which node seeded the walk"
    );

    drop(borrowed);
    owned.close().unwrap();
}

// ================================================================================================
// multi_anchor_matches_single_seed (slice 19c; ADR-067): the same connected pattern, planned once
// where *two* endpoints qualify for the index-seek tier (triggering the multi-anchor `Build`/`Probe`
// pairing) and once where only *one* does (falling back to slice 9's plain single-seed ranking) —
// results must agree regardless of which of the two seeding strategies ADR-067 selects.
// ================================================================================================

#[test]
fn multi_anchor_matches_single_seed() {
    let (fx, _name) = build_fixture("multi-anchor");
    let both_indexed =
        "MATCH (a:Person {name: 'Alice'})-[:KNOWS]->(b:Person {name: 'Bob'}) RETURN a, b";
    let one_indexed = "MATCH (a:Person {name: 'Alice'})-[:KNOWS]->(b:Person) RETURN a, b";

    let (multi_anchor_physical, _) = plan_only(fx.handle(), both_indexed, Optimizer::CostBased);
    let (single_seed_physical, _) = plan_only(fx.handle(), one_indexed, Optimizer::CostBased);
    assert_ne!(
        format!("{}", render_plan(&multi_anchor_physical)),
        format!("{}", render_plan(&single_seed_physical)),
        "a second qualifying endpoint must genuinely change the plan shape (ADR-067 kicking in)"
    );

    // The `one_indexed` query's own match set already contains everything relevant: since `b`'s
    // extra filter in `both_indexed` only ever *removes* rows (never adds), the two are directly
    // comparable by filtering `one_indexed`'s bag down to rows where `b` is also literally "Bob" —
    // proving the multi-anchor plan didn't drop or duplicate anything the single-seed plan found.
    let multi = run(fx.handle(), both_indexed, Optimizer::CostBased);
    let single = run(fx.handle(), one_indexed, Optimizer::CostBased);
    let single_filtered_to_bob: Vec<String> = single
        .rows
        .iter()
        .filter(|row| match &row[1] {
            grax_core::ResultCell::Node(n) => n
                .props
                .get(&fx_name_prop(fx.handle()))
                .map(|v| matches!(v, Value::Str(s) if s == "Bob"))
                .unwrap_or(false),
            _ => false,
        })
        .map(|r| format!("{r:?}"))
        .collect();
    let mut single_filtered_to_bob = single_filtered_to_bob;
    single_filtered_to_bob.sort_unstable();
    assert_eq!(bag(&multi), single_filtered_to_bob);
    fx.close().unwrap();
}

fn fx_name_prop(db: &Database) -> grax_core::PropKeyId {
    db.catalog().unwrap().propkey_id("name").unwrap().unwrap()
}

// ================================================================================================
// index_residual_matches_scan (slice 19c; ADR-050): equality ordering's edge cases (NaN, ±Inf,
// -0.0/0.0, mixed Int/Float) must match identically whether the seek runs through an *online* index
// (candidate generation + residual re-filter) or falls back to a full label-scan (residual filter
// only, no index at all) — the residual filter is the one piece of logic both paths share, so this
// differential is really asking "does that shared residual filter, not the index, decide the
// answer."
// ================================================================================================

#[test]
fn index_residual_matches_scan() {
    // **Scope note (review-caught, fixed):** `index_seek_candidate` (`optimize.rs`) only ever seeds
    // off an *inline pattern-property* filter whose value is a bare `ExprKind::Literal` — never a
    // `WHERE`-pushed conjunct (`pushed_where`) and never a *parameter* (`ExprKind::Parameter`), even
    // written inline (`{score: $probe}`). And this grammar has no literal syntax for NaN/±Inf at
    // all, and never folds a unary-negated literal (`-0.0`) back into a bare `Literal` (confirmed
    // against `parser.rs`'s `parse_prefix`: `-x` always parses to `Unary{Neg, x}`). So NaN/±Inf/
    // -0.0/`NULL`/an absent property can *never* reach `IndexSeekScan` through any query surface
    // this grammar exposes — there is no seek-vs-scan differential to run for them; the original
    // parameter-based version of this test silently ran the identical `LabelScan`+residual plan on
    // both "sides," proving nothing about the index-seek path at all (verified empirically: dumping
    // the physical plan for `WHERE p.score = $probe` shows `LabelScan` whether or not the index is
    // online). Those values' *comparison-ordering* correctness is independently covered at the
    // `grax-core`/`grax-storage` level (`total_order_laws`, `order_key`'s own proptest +
    // `orderkey.rs`'s libFuzzer oracle) — this test's real, exercisable job is the ADR-050 residual
    // re-filter for values that *do* reach a seek: non-negative literal-expressible ones, spanning
    // exactly the mixed-numeric/cross-type equality cases ADR-050 cares about.
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("residual-edge-cases").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let w = db.begin_write().unwrap();
    let person = w.intern_label("Person").unwrap();
    let score = w.intern_propkey("score").unwrap();
    w.commit().unwrap();

    let values = [
        Value::Int(0),
        Value::Float(0.0),
        Value::Int(1),
        Value::Float(1.0),
        Value::Str("0".to_string()),
        Value::Str("1".to_string()),
    ];
    for v in &values {
        db.create_node(vec![person], props(&[(score, v.clone())]))
            .unwrap();
    }
    // A node with no `score` property at all — the property is absent, not `Null`-valued; still a
    // legitimate residual-filter case even though it can never itself be *probed for*.
    db.create_node(vec![person], PropMap::new()).unwrap();

    for probe in &values {
        let src = format!(
            "MATCH (p:Person {{score: {}}}) RETURN p",
            inline_literal(probe)
        );

        let scan_bag = bag(&run(db, &src, Optimizer::CostBased));
        let (scan_physical, _) = plan_only(db, &src, Optimizer::CostBased);
        assert!(
            !format!("{}", render_plan(&scan_physical)).contains("IndexSeekScan"),
            "expected a label-scan before the index exists, for probe {probe:?}"
        );

        let job = db.create_index(person, score).unwrap();
        loop {
            match db.run_index_job_segment(job, 64).unwrap() {
                grax_storage::SegmentOutcome::Completed => break,
                grax_storage::SegmentOutcome::NoOp => panic!("index job never progressed"),
                grax_storage::SegmentOutcome::Progressed => continue,
            }
        }
        let seek_bag = bag(&run(db, &src, Optimizer::CostBased));
        let (seek_physical, _) = plan_only(db, &src, Optimizer::CostBased);
        assert!(
            format!("{}", render_plan(&seek_physical)).contains("IndexSeekScan"),
            "expected an index-seek once the index is online, for probe {probe:?}"
        );

        let drop_job = db.drop_index(person, score).unwrap();
        loop {
            match db.run_index_job_segment(drop_job, 64).unwrap() {
                grax_storage::SegmentOutcome::Completed => break,
                grax_storage::SegmentOutcome::NoOp => panic!("drop job never progressed"),
                grax_storage::SegmentOutcome::Progressed => continue,
            }
        }

        assert_eq!(
            scan_bag, seek_bag,
            "label-scan+residual vs. index-seek+residual disagree for probe {probe:?}"
        );
    }

    drop(borrowed);
    owned.close().unwrap();
}

/// A bare Cypher literal for the handful of forms `index_residual_matches_scan` needs — every one
/// of them a genuine, unwrapped `ExprKind::Literal` (never behind a `Unary`/`Parameter`), which is
/// the specific thing `index_seek_candidate` requires to treat it as a seek candidate at all.
fn inline_literal(v: &Value) -> String {
    match v {
        Value::Int(n) => n.to_string(),
        Value::Float(f) => format!("{f:?}"),
        Value::Str(s) => format!("'{s}'"),
        other => panic!("no non-negative literal form for {other:?}"),
    }
}

// ================================================================================================
// order_independent_results (slice 19c): the same connected pattern, written in genuinely different
// *textual* orders (forward vs. reversed traversal direction; a single `MATCH` vs. the identical
// relationships split across two `MATCH` clauses in the opposite order) — all planned and executed
// through the ordinary, real optimizer — must agree. Unlike `optimizer_preserves_results` (which
// varies the *planner's* seed/order choice for one fixed statement), this is about the statement's
// own *written* order never mattering either, since `select_seed_and_order` re-derives its own
// order from the bound pattern graph, not from however the source text happened to spell it.
// ================================================================================================

#[test]
fn order_independent_results() {
    let (fx, _name) = build_fixture("order-independent");

    let forward = run(
        fx.handle(),
        "MATCH (a:Person)-[:KNOWS]->(b:Person)-[:KNOWS]->(c:Person) RETURN a, b, c",
        Optimizer::CostBased,
    );
    let reversed_direction = run(
        fx.handle(),
        "MATCH (c:Person)<-[:KNOWS]-(b:Person)<-[:KNOWS]-(a:Person) RETURN a, b, c",
        Optimizer::CostBased,
    );
    let split_clauses_reordered = run(
        fx.handle(),
        "MATCH (b:Person)-[:KNOWS]->(c:Person) MATCH (a:Person)-[:KNOWS]->(b) RETURN a, b, c",
        Optimizer::CostBased,
    );

    assert_eq!(forward.columns, reversed_direction.columns);
    assert_eq!(forward.columns, split_clauses_reordered.columns);
    assert_eq!(
        bag(&forward),
        bag(&reversed_direction),
        "writing the same pattern's traversal direction backwards must not change results"
    );
    assert_eq!(
        bag(&forward),
        bag(&split_clauses_reordered),
        "splitting the same relationships across MATCH clauses in a different order must not \
         change results"
    );
    fx.close().unwrap();
}

// ================================================================================================
// order_by_matches_regardless_of_plan (review-caught coverage gap): every differential above
// compares result *bags* (`phase-4-query-language.md`'s own rule for a statement with no `ORDER
// BY`) — none of them are order-*sensitive*. `ORDER BY`'s whole contract is a specific row
// *sequence*; this is the one differential in this file that actually compares sequences, not
// bags, proving `Sort`'s output is identical (not just set-equal) regardless of which plan (the
// real optimizer's or the naive rule's) fed rows into it.
// ================================================================================================

#[test]
fn order_by_matches_regardless_of_plan() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("order-by-sequence").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let w = db.begin_write().unwrap();
    let person = w.intern_label("Person").unwrap();
    let knows = w.intern_reltype("KNOWS").unwrap();
    let age = w.intern_propkey("age").unwrap();
    let name = w.intern_propkey("name").unwrap();
    w.commit().unwrap();

    // Every `a` knows the same `hub` (whose inline filter is what forces the cost-based rule's
    // index-seek tier to pick `hub` as seed, while the naive rule still picks `a`'s own smallest
    // slot — the identical divergence-forcing shape `optimizer_preserves_results_one_hop` already
    // relies on) — so the two plans genuinely scan/produce rows in different orders, and `ORDER BY`
    // must still normalize both to the identical ascending-by-age *sequence*, not just the same set.
    let job = db.create_index(person, name).unwrap();
    loop {
        match db.run_index_job_segment(job, 64).unwrap() {
            grax_storage::SegmentOutcome::Completed => break,
            grax_storage::SegmentOutcome::NoOp => panic!("index job never progressed"),
            grax_storage::SegmentOutcome::Progressed => continue,
        }
    }
    let hub = db
        .create_node(vec![person], props(&[(name, Value::Str("Hub".into()))]))
        .unwrap();
    for (n, a) in [("Carol", 42), ("Alice", 7), ("Bob", 99), ("Dana", 15)] {
        let leaf = db
            .create_node(
                vec![person],
                props(&[(name, Value::Str(n.to_string())), (age, Value::Int(a))]),
            )
            .unwrap();
        db.create_edge(leaf, hub, knows, PropMap::new()).unwrap();
    }

    let src = "MATCH (a:Person)-[:KNOWS]->(b:Person {name: 'Hub'}) RETURN a.name ORDER BY a.age";
    let (optimized_physical, _) = plan_only(db, src, Optimizer::CostBased);
    let (naive_physical, _) = plan_only(db, src, Optimizer::Naive);
    assert_ne!(
        format!("{}", render_plan(&optimized_physical)),
        format!("{}", render_plan(&naive_physical)),
        "the two plans must genuinely differ, or this isn't testing plan-independence at all"
    );

    let optimized = run(db, src, Optimizer::CostBased);
    let naive = run(db, src, Optimizer::Naive);

    let names = |rs: &ResultSet| -> Vec<String> {
        rs.rows
            .iter()
            .map(|row| match &row[0] {
                grax_core::ResultCell::Value(Value::Str(s)) => s.clone(),
                other => panic!("expected Str, got {other:?}"),
            })
            .collect()
    };
    let expected = vec!["Alice", "Dana", "Carol", "Bob"] // ascending by age: 7, 15, 42, 99
        .into_iter()
        .map(String::from)
        .collect::<Vec<_>>();
    assert_eq!(
        names(&optimized),
        expected,
        "ORDER BY must sort ascending by age"
    );
    assert_eq!(
        names(&naive),
        expected,
        "ORDER BY's row *sequence* (not just the row set) must be identical regardless of which \
         plan fed rows into Sort"
    );

    drop(borrowed);
    owned.close().unwrap();
}
