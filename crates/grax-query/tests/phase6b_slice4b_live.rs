//! Core-P6B Slice 4, sub-slice 4b, Pass 6 (Stories 14-15): the flip. `PhysicalOp::ApplyUnwind`'s
//! compiler arm constructs the real `grax_traverse::ApplyUnwind`, so `UNWIND` executes for the first
//! time (R12), and the live operator is attributed exactly once to its own plan node in
//! `EXPLAIN`/`PROFILE`, in plan pre-order, on both the read and the writer lane (R27), under
//! `cap.a4.unwind.subset` and `cap.a4.plan_shape.unwind_generator`.
//!
//! Story 16's transaction/commit-boundary certification needs real commits and reopens, so it lives
//! in `grax`'s own `phase6b_slice4b_commit_truth.rs` rather than here.
//!
//! Pass 2's `phase6b_slice4b.rs` remains the plan-shape-conditional-`Caps` file; this one is
//! execution and attribution only.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use grax_core::{MemoryGovernor, PropMap, ResultCell, Value};
use grax_index::PropIndex;
use grax_query::{
    bind_statement, execute, execute_profile, execute_profile_and_commit, execute_write_and_commit,
    lower_physical, lower_statement, parse_statement, push_down_filters, render_plan,
    select_seed_and_order, BoundParsedStatement, BoundStatement, ExecError,
    PhysicalParsedStatement, ProfileOutcome, ProfiledNode, ResultSet, Slot,
};
use grax_storage::{Database, StoreGraphStats};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_topology::StoreProductTopology;
use grax_traverse::Caps;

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

/// Mirrors `phase6b_slice4a.rs`'s own `plan` helper exactly (no shared test-support module exists
/// between this crate's phase test files).
fn plan(db: &Database, src: &str) -> (PhysicalParsedStatement, Vec<BTreeMap<String, Slot>>) {
    let parsed = parse_statement(src).expect("must parse");
    let catalog = db.catalog().unwrap();
    let bound = bind_statement(&parsed, &catalog).expect("must bind");
    let (scopes, carried) = scopes_and_carried(&bound);
    let logical = lower_statement(&bound);
    let pushed = push_down_filters(logical, &scopes);
    let view = db.snapshot_read().unwrap();
    let stats = StoreGraphStats::new(&view);
    let index = PropIndex::new(&view);
    let seeded =
        select_seed_and_order(pushed, &carried, &stats, &catalog, &index).expect("plan ok");
    (lower_physical(seeded, &index), scopes)
}

fn run(db: &Database, src: &str, p: &HashMap<String, Value>) -> Result<ResultSet, ExecError> {
    let (physical, scopes) = plan(db, src);
    let topo = StoreProductTopology::new(db.snapshot_read().unwrap());
    let catalog = db.catalog().unwrap();
    let gov = MemoryGovernor::new(1 << 20);
    execute(
        &physical,
        &scopes,
        &topo,
        &catalog,
        p,
        db.database_id(),
        &gov,
        Caps::default(),
    )
}

fn run_profile(db: &Database, src: &str, p: &HashMap<String, Value>) -> ProfileOutcome {
    let (physical, scopes) = plan(db, src);
    let topo = StoreProductTopology::new(db.snapshot_read().unwrap());
    let catalog = db.catalog().unwrap();
    let gov = MemoryGovernor::new(1 << 20);
    execute_profile(
        &physical,
        &scopes,
        &topo,
        &catalog,
        p,
        db.database_id(),
        &gov,
        Caps::default(),
    )
}

fn run_write(db: &Database, src: &str, p: &HashMap<String, Value>) -> Result<ResultSet, ExecError> {
    let parsed = parse_statement(src).expect("must parse");
    let catalog = db.catalog().unwrap();
    let bound = bind_statement(&parsed, &catalog).expect("must bind");
    let (scopes, carried) = scopes_and_carried(&bound);
    let logical = lower_statement(&bound);
    let pushed = push_down_filters(logical, &scopes);
    let w = db.begin_write().unwrap();
    let view = w.local_read();
    let stats = StoreGraphStats::new(&view);
    let index = PropIndex::new(&view);
    let seeded =
        select_seed_and_order(pushed, &carried, &stats, &catalog, &index).expect("plan ok");
    let physical = lower_physical(seeded, &index);
    let gov = MemoryGovernor::new(1 << 20);
    execute_write_and_commit(
        &physical,
        &scopes,
        w,
        p,
        db.database_id(),
        &gov,
        Caps::default(),
        None,
        None,
    )
}

/// The genuine **writer-lane** profiler, which R27 names explicitly. Not `execute_profile`: the
/// read-lane profiler deflects a write plan through `Compiler::write_txn`'s own guard
/// (`Unsupported("a write statement must be executed via execute_write")`), so profiling an
/// `UNWIND`-led write has to go through the commit-owning drive.
fn run_write_profile(db: &Database, src: &str, p: &HashMap<String, Value>) -> ProfileOutcome {
    let parsed = parse_statement(src).expect("must parse");
    let catalog = db.catalog().unwrap();
    let bound = bind_statement(&parsed, &catalog).expect("must bind");
    let (scopes, carried) = scopes_and_carried(&bound);
    let logical = lower_statement(&bound);
    let pushed = push_down_filters(logical, &scopes);
    let w = db.begin_write().unwrap();
    let view = w.local_read();
    let stats = StoreGraphStats::new(&view);
    let index = PropIndex::new(&view);
    let seeded =
        select_seed_and_order(pushed, &carried, &stats, &catalog, &index).expect("plan ok");
    let physical = lower_physical(seeded, &index);
    let gov = MemoryGovernor::new(1 << 20);
    execute_profile_and_commit(
        &physical,
        &scopes,
        w,
        p,
        db.database_id(),
        &gov,
        Caps::default(),
    )
}

fn params(entries: &[(&str, Value)]) -> HashMap<String, Value> {
    entries
        .iter()
        .map(|(k, v)| (k.to_string(), v.clone()))
        .collect()
}

/// **Structural** `Value` equality: same variant recursively, floats compared by bit pattern.
///
/// Deliberately NOT `ResultCell::total_cmp`, which normalizes *semantically* (round-4 review
/// finding). `Value`'s own `tag_rank` puts `Int` and `Float` in "one unified Number domain", so
/// `total_cmp` reports `Int(7)` equal to `Float(7.0)` — recursively inside containers — and can
/// equate a `ResultCell::Value(Value::Map(..))` with a `ResultCell::Map(..)`. That makes it unable
/// to detect a representation change, which is precisely what "the scalar is bound through
/// unchanged" has to mean. `Value` has no `PartialEq` at all by design (see `grax_core::value`), so
/// this comparator is the test-local stand-in.
fn same_value(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Null, Value::Null) => true,
        (Value::Bool(x), Value::Bool(y)) => x == y,
        (Value::Int(x), Value::Int(y)) => x == y,
        // Bit-exact, so a NaN payload change or a -0.0/0.0 swap is a difference.
        (Value::Float(x), Value::Float(y)) => x.to_bits() == y.to_bits(),
        (Value::Str(x), Value::Str(y)) => x == y,
        (Value::Bytes(x), Value::Bytes(y)) => x == y,
        (Value::List(x), Value::List(y)) => {
            x.len() == y.len() && x.iter().zip(y.iter()).all(|(p, q)| same_value(p, q))
        }
        (Value::Map(x), Value::Map(y)) => {
            x.len() == y.len()
                && x.iter()
                    .zip(y.iter())
                    .all(|((k1, v1), (k2, v2))| k1 == k2 && same_value(v1, v2))
        }
        _ => false,
    }
}

fn ints(rs: &ResultSet, col: usize) -> Vec<i64> {
    rs.rows
        .iter()
        .map(|r| match &r[col] {
            ResultCell::Value(Value::Int(n)) => *n,
            other => panic!("expected an Int cell, got {other:?}"),
        })
        .collect()
}

/// Every node in `doc`'s own segments, in plan pre-order (the exact order `render_plan` numbered
/// them and `annotate` indexed them by).
fn preorder(nodes: &[ProfiledNode]) -> Vec<&ProfiledNode> {
    fn walk<'a>(n: &'a ProfiledNode, out: &mut Vec<&'a ProfiledNode>) {
        out.push(n);
        for c in &n.children {
            walk(c, out);
        }
    }
    let mut out = Vec::new();
    for n in nodes {
        walk(n, &mut out);
    }
    out
}

fn seed_nodes(db: &Database, n: usize) {
    let w = db.begin_write().unwrap();
    for _ in 0..n {
        w.create_node(Vec::new(), PropMap::new()).unwrap();
    }
    w.commit().unwrap();
}

// ================================================================================================
// Story 14: the compiler arm is live (R12).
// ================================================================================================

#[test]
fn live_leading_unwind_emits_one_row_per_item_in_stored_order() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("live-leading").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();

    let p = params(&[(
        "rows",
        Value::List(vec![Value::Int(10), Value::Int(20), Value::Int(30)]),
    )]);
    let rs = run(db, "UNWIND $rows AS r RETURN r", &p).expect("must execute");
    assert_eq!(rs.columns, vec!["r".to_string()]);
    assert_eq!(ints(&rs, 0), vec![10, 20, 30]);

    owned.close().unwrap();
}

#[test]
fn live_null_and_empty_list_emit_zero_rows() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("live-zero").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();

    for source in [Value::Null, Value::List(Vec::new())] {
        let p = params(&[("rows", source.clone())]);
        let rs = run(db, "UNWIND $rows AS r RETURN r", &p).expect("must execute");
        assert_eq!(
            rs.rows.len(),
            0,
            "ADR-083: null and an empty list both emit zero rows, got {source:?}"
        );
    }

    owned.close().unwrap();
}

/// ADR-083's implicit-singleton wrap: any non-list, non-null source emits exactly one row — and
/// that row must carry the scalar **unchanged**.
///
/// Round-3/4 review findings: asserting only the row count is too weak, and a
/// semantically-normalizing comparison is too weak as well. A multi-entry `Map` is the
/// case that makes it matter — an implementation that wrongly unwound map *entries* would emit one
/// row for a single-entry map and pass a count-only check, so the map here has three entries and
/// its contents are compared exactly. Every other variant is round-tripped for the same reason.
#[test]
fn live_scalar_source_emits_exactly_one_row_per_value_variant() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("live-scalar").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();

    let mut map = std::collections::BTreeMap::new();
    map.insert("a".to_string(), Value::Int(1));
    map.insert("b".to_string(), Value::Str("two".to_string()));
    map.insert("c".to_string(), Value::Bool(true));

    for source in [
        Value::Int(7),
        Value::Float(1.5),
        Value::Str("x".to_string()),
        Value::Bool(false),
        Value::Bytes(vec![1, 2]),
        Value::Map(map),
    ] {
        let p = params(&[("rows", source.clone())]);
        let rs = run(db, "UNWIND $rows AS r RETURN r", &p).expect("must execute");
        assert_eq!(rs.rows.len(), 1, "expected exactly one row for {source:?}");
        // The outer variant must be `ResultCell::Value` (this `match`), and the payload must be
        // structurally identical (`same_value`) -- not merely semantically equivalent.
        match &rs.rows[0][0] {
            ResultCell::Value(got) => assert!(
                same_value(got, &source),
                "the scalar must be bound through unchanged, not transformed or destructured: \
                 expected {source:?}, got {got:?}"
            ),
            other => panic!("expected a plain Value cell for {source:?}, got {other:?}"),
        }
    }

    owned.close().unwrap();
}

#[test]
fn live_heterogeneous_list_preserves_order_and_per_item_type() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("live-hetero").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();

    let p = params(&[(
        "rows",
        Value::List(vec![
            Value::Int(1),
            Value::Str("a".to_string()),
            Value::Bool(true),
            Value::Null,
        ]),
    )]);
    let rs = run(db, "UNWIND $rows AS r RETURN r", &p).expect("must execute");
    assert_eq!(rs.rows.len(), 4);
    assert!(matches!(rs.rows[0][0], ResultCell::Value(Value::Int(1))));
    assert!(matches!(&rs.rows[1][0], ResultCell::Value(Value::Str(s)) if s == "a"));
    assert!(matches!(
        rs.rows[2][0],
        ResultCell::Value(Value::Bool(true))
    ));
    assert!(matches!(rs.rows[3][0], ResultCell::Value(Value::Null)));

    owned.close().unwrap();
}

#[test]
fn live_post_with_unwind_consumes_the_real_carried_stream() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("live-post-with").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    seed_nodes(db, 3);

    // The generator's driving child is the `Unit` idiom, which pulls `Compiler::incoming` -- the
    // previous segment's real stream. With 3 carried rows and a 2-item list that is 6 rows, which
    // no fixed single-row placeholder child could produce.
    let p = params(&[("rows", Value::List(vec![Value::Int(1), Value::Int(2)]))]);
    let rs = run(db, "MATCH (a) WITH a UNWIND $rows AS r RETURN r", &p).expect("must execute");
    assert_eq!(
        ints(&rs, 0),
        vec![1, 2, 1, 2, 1, 2],
        "one full generator pass per carried row, in order"
    );

    owned.close().unwrap();
}

#[test]
fn live_nested_unwind_reevaluates_its_source_once_per_outer_row() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("live-nested").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();

    // ADR-083's nested shape: the inner source is a property of the outer generator's own carried
    // value, so a differently-sized list per outer row proves per-row re-evaluation rather than a
    // single cached evaluation.
    let mut row_a = std::collections::BTreeMap::new();
    row_a.insert(
        "items".to_string(),
        Value::List(vec![Value::Int(1), Value::Int(2)]),
    );
    let mut row_b = std::collections::BTreeMap::new();
    row_b.insert("items".to_string(), Value::List(vec![Value::Int(9)]));
    let p = params(&[(
        "rows",
        Value::List(vec![Value::Map(row_a), Value::Map(row_b)]),
    )]);

    let rs = run(
        db,
        "UNWIND $rows AS r WITH r UNWIND r.items AS i RETURN i",
        &p,
    )
    .expect("must execute");
    assert_eq!(
        ints(&rs, 0),
        vec![1, 2, 9],
        "the inner generator must re-evaluate r.items per outer row"
    );

    owned.close().unwrap();
}

#[test]
fn live_missing_source_parameter_still_reports_unknown_parameter() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("live-unknown-param").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();

    // `collect_params_op` pre-validates the generator's own source expression ahead of `compile_op`,
    // so activating the arm must not turn a missing parameter into a silent null-yields-zero-rows
    // success. This pins the contract the flip inherits rather than establishes.
    let err = run(db, "UNWIND $rows AS r RETURN r", &HashMap::new()).unwrap_err();
    match err {
        ExecError::UnknownParameter(name) => assert_eq!(name, "rows"),
        other => panic!("expected UnknownParameter, got {other:?}"),
    }

    owned.close().unwrap();
}

#[test]
fn live_unwind_led_write_creates_one_node_per_generated_row() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("live-write").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    {
        let w = db.begin_write().unwrap();
        w.intern_propkey("v").unwrap();
        w.commit().unwrap();
    }

    let before = db.node_count().unwrap();
    let p = params(&[(
        "rows",
        Value::List(vec![Value::Int(1), Value::Int(2), Value::Int(3)]),
    )]);
    run_write(db, "UNWIND $rows AS r CREATE (n {v: r})", &p).expect("must execute and commit");
    assert_eq!(db.node_count().unwrap(), before + 3);

    owned.close().unwrap();
}

// ================================================================================================
// Story 15: 1:1 plan/profile attribution (R27).
// ================================================================================================

#[test]
fn profile_attributes_the_generator_once_to_its_own_node() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("attr-once").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();

    let p = params(&[(
        "rows",
        Value::List(vec![
            Value::Int(1),
            Value::Int(2),
            Value::Int(3),
            Value::Int(4),
        ]),
    )]);
    let outcome = run_profile(db, "UNWIND $rows AS r RETURN r", &p);
    let doc = match outcome {
        ProfileOutcome::Complete { plan, .. } => plan,
        other => panic!("expected Complete, got {other:?}"),
    };

    let nodes = preorder(&doc.segments);
    let generators: Vec<&&ProfiledNode> =
        nodes.iter().filter(|n| n.name == "ApplyUnwind").collect();
    assert_eq!(
        generators.len(),
        1,
        "exactly one ApplyUnwind node, never a second root or a duplicated generator"
    );
    assert_eq!(
        generators[0].rows, 4,
        "the generator's own node carries its own emitted row count"
    );
    assert!(
        !nodes
            .iter()
            .any(|n| n.name.contains("Scan") || n.name.contains("Seek")),
        "the generator must never be attributed as a storage scan or a seek: {:?}",
        nodes.iter().map(|n| &n.name).collect::<Vec<_>>()
    );

    owned.close().unwrap();
}

/// The `EmptyScan`-wrapped generator's own *semantic* guarantee: zero rows, and a completed
/// profile rather than a refusal.
///
/// Deliberately does NOT claim to prove pre-order attribution alignment (Codex round-1 finding on
/// this pass): `annotate_node` copies each node's `name`/`id` from the plan document regardless of
/// `node_groups`, so no comparison between a profiled tree and `render_plan` can detect group
/// drift. That invariant is owned by `execute.rs`'s own
/// `every_rendered_plan_node_reserves_its_own_group_including_an_unwind_bearing_empty_scan`, which
/// asserts the group vector directly and is mutation-verified against the drift it names.
#[test]
fn empty_scan_wrapped_generator_completes_with_zero_rows() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("attr-drift").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    {
        let w = db.begin_write().unwrap();
        w.intern_label("Person").unwrap();
        w.commit().unwrap();
    }
    seed_nodes(db, 2);

    // `NeverInterned` is deliberately never interned, so this segment's pattern is provably empty
    // and the generator attaches to `PhysicalOp::EmptyScan`. That arm contributes an operator of its
    // own now (a zero-bound `Limit` short-circuit), so the compiler's node groups stay aligned with
    // `render_plan`'s pre-order. If the arm skipped its group instead, every node from `EmptyScan`
    // onward would read a neighbour's counters -- silently, since `annotate_node` indexes rather
    // than validates.
    let src = "MATCH (a) WITH a UNWIND $rows AS r MATCH (a:NeverInterned) RETURN a, r";
    let p = params(&[("rows", Value::List(vec![Value::Int(1), Value::Int(2)]))]);

    let outcome = run_profile(db, src, &p);
    let doc = match outcome {
        ProfileOutcome::Complete { result, plan } => {
            assert_eq!(
                result.rows.len(),
                0,
                "a provably-empty pattern yields no rows"
            );
            plan
        }
        other => panic!("expected Complete, got {other:?}"),
    };

    // The profiled document is rendered from the plan, so this confirms the profile carries the
    // whole plan tree for this shape (no node dropped, no second root) -- it does NOT and cannot
    // confirm counter attribution; see this test's own doc comment.
    let statement = render_plan(&plan(db, src).0);
    let plan_names: Vec<String> = {
        fn walk(n: &grax_query::PlanNode, out: &mut Vec<String>) {
            out.push(n.name.clone());
            for c in &n.children {
                walk(c, out);
            }
        }
        let mut out = Vec::new();
        for n in &statement.segments {
            walk(n, &mut out);
        }
        out
    };
    let profiled = preorder(&doc.segments);
    let profiled_names: Vec<String> = profiled.iter().map(|n| n.name.clone()).collect();
    assert_eq!(
        profiled_names, plan_names,
        "the profiled document must carry the whole plan tree for this shape"
    );
    let ids: Vec<usize> = profiled.iter().map(|n| n.id).collect();
    assert_eq!(
        ids,
        (0..profiled.len()).collect::<Vec<_>>(),
        "pre-order ids must be dense and gapless -- the numbering PROFILE indexes by"
    );

    owned.close().unwrap();
}

#[test]
fn explain_still_shows_one_generator_with_the_expected_driving_child() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("explain-live").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    seed_nodes(db, 1);

    // Leading: no driving child at all.
    let leading = render_plan(&plan(db, "UNWIND $rows AS r RETURN r").0);
    let n = preorder_plan(&leading);
    let gen: Vec<_> = n.iter().filter(|x| x.name == "ApplyUnwind").collect();
    assert_eq!(gen.len(), 1);
    assert!(
        gen[0].children.is_empty(),
        "a leading generator has no driving child"
    );

    // Post-`WITH`: exactly one driving child, the ordinary `Unit` idiom -- never a second branch.
    let post = render_plan(&plan(db, "MATCH (a) WITH a UNWIND $rows AS r RETURN r").0);
    let n = preorder_plan(&post);
    let gen: Vec<_> = n.iter().filter(|x| x.name == "ApplyUnwind").collect();
    assert_eq!(gen.len(), 1);
    assert_eq!(gen[0].children.len(), 1, "exactly one driving child");
    assert_eq!(
        gen[0].children[0].name, "Unit",
        "and that child is the ordinary carried-stream `Unit` idiom -- never a scan, a seek, or a \
         second pattern branch"
    );

    owned.close().unwrap();
}

fn preorder_plan(doc: &grax_query::PlanDocument) -> Vec<&grax_query::PlanNode> {
    fn walk<'a>(n: &'a grax_query::PlanNode, out: &mut Vec<&'a grax_query::PlanNode>) {
        out.push(n);
        for c in &n.children {
            walk(c, out);
        }
    }
    let mut out = Vec::new();
    for n in &doc.segments {
        walk(n, &mut out);
    }
    out
}

#[test]
fn profile_unwind_led_write_attributes_the_generator_beneath_the_write_frontier() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("attr-write").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    {
        let w = db.begin_write().unwrap();
        w.intern_propkey("v").unwrap();
        w.commit().unwrap();
    }

    let before = db.node_count().unwrap();
    let p = params(&[("rows", Value::List(vec![Value::Int(1), Value::Int(2)]))]);
    let outcome = run_write_profile(db, "UNWIND $rows AS r CREATE (n {v: r})", &p);
    // Must be `Complete`, not `Partial`: accepting `Partial` would let this pass even if the drive
    // failed and rolled back, which is the opposite of proving writer-lane attribution.
    let doc = match outcome {
        ProfileOutcome::Complete { plan, .. } => plan,
        other => panic!("expected Complete on the writer lane, got {other:?}"),
    };
    assert_eq!(
        db.node_count().unwrap(),
        before + 2,
        "the profiled write must actually have committed its mutations"
    );

    let nodes = preorder(&doc.segments);
    let names: Vec<&String> = nodes.iter().map(|n| &n.name).collect();
    let gen_at = names
        .iter()
        .position(|n| *n == "ApplyUnwind")
        .expect("the generator must appear in an UNWIND-led write's plan");
    let create_at = names
        .iter()
        .position(|n| n.contains("Create"))
        .expect("the write clause must appear");
    assert!(
        create_at < gen_at,
        "the write clause is the ancestor and the generator its descendant, so the generator is \
         drained by the eager frontier before any mutation: {names:?}"
    );
    assert_eq!(
        names.iter().filter(|n| **n == "ApplyUnwind").count(),
        1,
        "exactly one generator node on the writer lane too: {names:?}"
    );
    // The counters, not just the shape: the generator's own node must carry the two rows it
    // actually emitted. Without this the test would pass against a generator attributed zero rows,
    // or attributed to the wrong node entirely.
    assert_eq!(
        nodes[gen_at].rows, 2,
        "the generator's own writer-lane node must carry its own emitted row count"
    );

    owned.close().unwrap();
}
