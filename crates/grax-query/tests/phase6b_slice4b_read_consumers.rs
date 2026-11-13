//! Core-P6B Slice 4, sub-slice 4b, Pass 7 (Story 18, proof-only): **read**-consumer proof scope for
//! the carried `UNWIND` value under `cap.a4.unwind.subset` and
//! `cap.a4.plan_shape.unwind_generator`.
//!
//! **The consumers split in two, and the split is not obvious from the story's wording.** The
//! division asks to "prove the carried value behaves identically in `MATCH` property maps,
//! `WHERE`, `RETURN`, `WITH`". In 4b only the last two *execute*:
//!
//! - `RETURN` / `WITH` — real execution proofs.
//! - `MATCH` property maps / `WHERE` over the carried value — these make the pattern an **axis-B
//!   value-anchor form**, which routes to `LogicalPlan::Unsupported`'s marker and awaits **Slice
//!   3**. The sub-slice says so itself (`phase-6b-slice-4-sub-slices.md:365-367`): the frozen
//!   `UNWIND` → `MATCH` → `MATCH` → `CREATE` shape "is admitted even though its correlated seeks
//!   await Slice 3", and C4/R16 are listed as *contributing*, not owned, criteria; see
//!   `cap.a3.index_seek.correlated` and `cap.a3.plan_shape.value_anchored_seeding`.
//!
//! So for those two consumers this file proves **admission and refusal truth** rather than
//! execution: the grammar accepts the carried value in that position, the generator survives into
//! the physical plan beneath the marker, and execution refuses with the stable Slice-3 reason. The
//! wrong outcomes that guarantee excludes are the ones worth excluding — a panic, a spurious empty
//! success, or a plan that quietly dropped the generator. The last of those is precisely the class
//! of defect Pass 6's `EmptyScan` bug turned out to be, so it is asserted directly here.
//!
//! `a_non_unwind_match_property_map_still_executes` is the control that makes the refusals
//! attributable to value-anchoring rather than to property maps in general.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use grax_core::{MemoryGovernor, PropMap, ResultCell, Value};
use grax_index::PropIndex;
use grax_query::{
    bind_statement, execute, lower_physical, lower_statement, parse_statement, push_down_filters,
    render_plan, select_seed_and_order, BoundParsedStatement, BoundStatement, ExecError,
    PhysicalParsedStatement, ResultSet, Slot,
};
use grax_storage::{Catalog, CatalogRow, Database, IndexState, StoreGraphStats};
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

/// Plan-node names in pre-order.
fn plan_names(db: &Database, src: &str) -> Vec<String> {
    fn walk(n: &grax_query::PlanNode, out: &mut Vec<String>) {
        out.push(n.name.clone());
        for c in &n.children {
            walk(c, out);
        }
    }
    let mut out = Vec::new();
    for n in &render_plan(&plan(db, src).0).segments {
        walk(n, &mut out);
    }
    out
}

/// Every row's first column as an `i64`, in emitted order.
fn int_col(rs: &ResultSet) -> Vec<i64> {
    rs.rows
        .iter()
        .map(|row| match &row[0] {
            ResultCell::Value(Value::Int(n)) => *n,
            other => panic!("expected an Int cell, got {other:?}"),
        })
        .collect()
}

fn rows(items: Vec<Value>) -> HashMap<String, Value> {
    let mut p = HashMap::new();
    p.insert("rows".to_string(), Value::List(items));
    p
}

/// Two `:Person` nodes keyed `"a"`/`"b"`, so a value-anchored `MATCH` has something it *could*
/// match if it were executable — the refusals below are then about planning, not about an empty
/// graph.
fn seed(db: &Database, indexed: bool) {
    let w = db.begin_write().unwrap();
    let person = w.intern_label("Person").unwrap();
    let key = w.intern_propkey("key").unwrap();
    w.intern_reltype("KNOWS").unwrap();
    w.intern_propkey("weight").unwrap();
    let mut entries = Vec::new();
    for name in ["a", "b"] {
        let mut m = PropMap::new();
        let value = Value::Str(name.into());
        m.insert(key, value.clone());
        let node = w.create_node(vec![person], m).unwrap();
        entries.push((value, node));
    }
    w.commit().unwrap();
    if indexed {
        let w = db.begin_write().unwrap();
        let index_id = w.next_index_id().unwrap();
        let generation = w.next_generation(index_id).unwrap();
        w.set_index_definition(person, key, index_id, generation)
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
            let encoded = grax_storage::order_key::encode(&value).unwrap();
            w.prop_index_insert(index_id, generation, &encoded, node)
                .unwrap();
        }
        w.commit().unwrap();
    }
}

/// The shared shape of an "admitted but awaiting Slice 3" outcome: binds, keeps its generator in
/// the physical plan under the marker, and refuses at execution with the independent-anchor reason
/// — never a panic, never an empty success.
fn assert_admitted_but_slice3_deferred(db: &Database, src: &str, also_expect: &[&str]) {
    let names = plan_names(db, src);
    assert!(
        names.iter().any(|n| n == "ApplyUnwind"),
        "{src}: the generator must survive into the physical plan, not be dropped: {names:?}"
    );
    assert!(
        names.iter().any(|n| n == "Unsupported"),
        "{src}: a value-anchored pattern must route to the marker: {names:?}"
    );
    for want in also_expect {
        assert!(
            names.iter().any(|n| n == want),
            "{src}: expected a {want} node in the plan: {names:?}"
        );
    }

    let p = rows(vec![Value::Str("a".into()), Value::Str("b".into())]);
    match run(db, src, &p) {
        Err(ExecError::Unsupported(reason)) => assert!(
            reason.contains("independently anchored"),
            "{src}: must refuse with the stable Slice-3 independent-anchor reason, got {reason:?}"
        ),
        Ok(rs) => panic!(
            "{src}: must not silently succeed -- a spurious empty/partial success is exactly the \
             wrong outcome here, got {} rows",
            rs.rows.len()
        ),
        Err(other) => panic!("{src}: expected Unsupported, got {other:?}"),
    }
}

// ================================================================================================
// Consumers that execute today: RETURN and WITH.
// ================================================================================================

#[test]
fn return_and_with_consume_the_carried_value_live() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("return-with").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    seed(db, false);

    // Bare `RETURN r` -- values, not merely the count: a regression emitting the right number of
    // rows with a repeated or wrong value would pass a count-only assertion.
    let rs = run(
        db,
        "UNWIND $rows AS r RETURN r",
        &rows(vec![Value::Int(1), Value::Int(2)]),
    )
    .expect("must execute");
    assert_eq!(int_col(&rs), vec![1, 2]);

    // `RETURN r.k` -- a property read off the carried map value.
    let mut m = BTreeMap::new();
    m.insert("k".to_string(), Value::Int(41));
    let rs = run(
        db,
        "UNWIND $rows AS r RETURN r.k",
        &rows(vec![Value::Map(m)]),
    )
    .expect("must execute");
    assert_eq!(rs.rows.len(), 1);
    assert!(matches!(rs.rows[0][0], ResultCell::Value(Value::Int(41))));

    // `WITH` carrying it forward, then returning it.
    let rs = run(
        db,
        "UNWIND $rows AS r WITH r RETURN r",
        &rows(vec![Value::Int(5), Value::Int(6), Value::Int(7)]),
    )
    .expect("must execute");
    assert_eq!(int_col(&rs), vec![5, 6, 7]);

    // A `WITH`-projected expression *over* the carried value: still an ordinary value consumer.
    let rs = run(
        db,
        "UNWIND $rows AS r WITH r + 1 AS q RETURN q",
        &rows(vec![Value::Int(1), Value::Int(2)]),
    )
    .expect("must execute");
    assert_eq!(
        int_col(&rs),
        vec![2, 3],
        "the carried value is an ordinary operand"
    );

    drop(borrowed);
    owned.close().unwrap();
}

// ================================================================================================
// Consumers admitted by the grammar but deferred to Slice 3.
// ================================================================================================

#[test]
fn match_property_map_admits_the_carried_value_and_refuses_via_the_slice3_marker() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("match-propmap").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    seed(db, false);

    // Binds (no BindError) -- `plan` would panic on a bind failure -- and then behaves as an
    // admitted-but-deferred shape.
    assert_admitted_but_slice3_deferred(
        db,
        "UNWIND $rows AS r MATCH (a:Person {key: r}) RETURN a",
        &[],
    );

    drop(borrowed);
    owned.close().unwrap();
}

#[test]
fn where_over_the_carried_value_admits_and_refuses_the_same_way() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("where").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    seed(db, false);

    // The `Filter` assertion proves the predicate was planned rather than discarded on the way to
    // the marker.
    assert_admitted_but_slice3_deferred(
        db,
        "UNWIND $rows AS r MATCH (a:Person) WHERE a.key = r RETURN a",
        &["Filter"],
    );

    drop(borrowed);
    owned.close().unwrap();
}

/// The frozen R16 relationship-create workload, verbatim from
/// `plan/v1/6b/phase-6b-comparison-grade-core.md:90`, including the `{weight: r.w}` relationship
/// property projection. Slice 3's correlated seek machinery is now present under
/// `cap.a3.index_seek.correlated` and `cap.a3.plan_shape.value_anchored_seeding`, so this pins the
/// live composed plan and write result.
///
/// Three separate claims, each asserted rather than implied (round-1 review finding: an earlier
/// draft asserted only the plan-name vector, which proves neither of the other two):
///
/// 1. the plan is `Create` over two indexed applies over the generator;
/// 2. the `{weight: r.w}` relationship property **survived into the bound clause** — checked by
///    destructuring the `Create` clause's own edge props, not inferred from the node names; and
/// 3. the write lane executes and commits the exact relationship.
#[test]
fn the_frozen_two_match_create_shape_is_admitted_and_keeps_its_generator() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("frozen-r16").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    seed(db, true);

    let src = "UNWIND $rows AS r MATCH (a:Person {key: r.s}) MATCH (b:Person {key: r.d}) \
               CREATE (a)-[:KNOWS {weight: r.w}]->(b)";

    // (1) plan shape
    let names = plan_names(db, src);
    assert_eq!(
        names,
        vec![
            "Create".to_string(),
            "ApplySeek".to_string(),
            "ApplySeek".to_string(),
            "ApplyUnwind".to_string()
        ],
        "the frozen shape must plan as Create over two applies over the generator"
    );

    // (2) the carried relationship property survived into the bound CREATE clause
    let (physical, scopes) = plan(db, src);
    let clause = match &physical.statement {
        grax_query::PhysicalStatement::Query(q) => {
            let seg = q.segments.last().expect("a segment");
            match seg {
                grax_query::PhysicalPlan::Create { clause, .. } => clause.clone(),
                other => panic!("expected a Create plan, got {other:?}"),
            }
        }
        other => panic!("expected a Query statement, got {other:?}"),
    };
    let path0 = clause.patterns.first().expect("one CREATE path");
    let (edge, _dst) = path0.steps.first().expect("one relationship step");
    assert_eq!(
        edge.props.len(),
        1,
        "exactly the one projected relationship property, nothing lost or added: {:?}",
        edge.props
    );
    let (key, weight) = &edge.props[0];
    let weight_id = db
        .catalog()
        .unwrap()
        .propkey_id("weight")
        .unwrap()
        .expect("`weight` is interned by the seed");
    assert!(
        matches!(key, grax_query::BoundPropKey::Known(id) if *id == weight_id),
        "the projected key must be the interned `weight`, got {key:?}"
    );
    // And it is specifically a property access over the generator's own carried variable.
    match &weight.kind {
        grax_query::ExprKind::PropertyAccess(base, key) => {
            assert_eq!(key, "w", "the projected key");
            assert!(
                matches!(&base.kind, grax_query::ExprKind::Variable(v) if v == "r"),
                "over the UNWIND-origin variable, got {:?}",
                base.kind
            );
        }
        other => panic!("expected r.w as a PropertyAccess, got {other:?}"),
    }

    // (3) the WRITE lane executes and commits the exact relationship.
    let w = db.begin_write().unwrap();
    let gov = MemoryGovernor::new(1 << 20);
    let mut row = BTreeMap::new();
    row.insert("s".to_string(), Value::Str("a".into()));
    row.insert("d".to_string(), Value::Str("b".into()));
    row.insert("w".to_string(), Value::Int(3));
    let mut p = HashMap::new();
    p.insert("rows".to_string(), Value::List(vec![Value::Map(row)]));
    grax_query::execute_write_and_commit(
        &physical,
        &scopes,
        w,
        &p,
        db.database_id(),
        &gov,
        Caps::default(),
        None,
        None,
    )
    .expect("the frozen shape's two correlated seeks execute");
    assert_eq!(
        db.edge_count().unwrap(),
        1,
        "the exact relationship must commit"
    );

    drop(borrowed);
    owned.close().unwrap();
}

/// Control: the *same* `MATCH` property-map shape without `UNWIND` executes normally. Without this,
/// the refusals above would not be attributable to value-anchoring — they could equally indicate
/// that property-map matching is broken generally.
#[test]
fn a_non_unwind_match_property_map_still_executes() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("control-propmap").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    seed(db, false);

    let rs = run(db, "MATCH (a:Person {key: 'a'}) RETURN a", &HashMap::new())
        .expect("a literal-anchored property map must still execute");
    assert_eq!(
        rs.rows.len(),
        1,
        "exactly the one seeded node keyed 'a' -- so the graph and the property-map path both work"
    );

    let names = plan_names(db, "MATCH (a:Person {key: 'a'}) RETURN a");
    assert!(
        !names.iter().any(|n| n == "Unsupported"),
        "the control must NOT route to the marker: {names:?}"
    );

    drop(borrowed);
    owned.close().unwrap();
}

/// `eval`'s `var.key` fast path must be indistinguishable from the general path.
///
/// `ExprKind::PropertyAccess` short-circuits when its base is an `ExprKind::Variable`, handing
/// `read_property` a *borrow* of the frame slot instead of the owned deep clone the general path
/// produces (that clone is the whole `UNWIND` row map, once per property read — O(P^2) per row).
/// The two must agree, so this drives the same map through both: `WITH $m AS m RETURN m.k` binds
/// a variable (fast path) while `RETURN $m.k` keeps a `Parameter` base (general path). Asserting
/// they match — rather than asserting either one's value alone — is what pins the equivalence the
/// fast path rests on; every other test in this file exercises one path or the other, never both
/// against one input.
#[test]
fn variable_and_parameter_property_access_agree() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("propaccess-equivalence").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();

    let mut nested = BTreeMap::new();
    nested.insert("inner".to_string(), Value::Int(7));
    let mut m = BTreeMap::new();
    m.insert("k".to_string(), Value::Int(41));
    m.insert("nested".to_string(), Value::Map(nested));
    let mut p = HashMap::new();
    p.insert("m".to_string(), Value::Map(m));

    // A present key, an absent key (missing ≡ null), and a nested map value — the three shapes
    // whose handling differs between `read_property`'s branches.
    for suffix in ["k", "absent", "nested"] {
        let via_variable = run(db, &format!("WITH $m AS m RETURN m.{suffix}"), &p)
            .unwrap_or_else(|e| panic!("variable base must execute for {suffix}: {e:?}"));
        let via_parameter = run(db, &format!("RETURN $m.{suffix}"), &p)
            .unwrap_or_else(|e| panic!("parameter base must execute for {suffix}: {e:?}"));
        // Compare `Debug` renderings. That is the *right* comparison here, not a fallback:
        // `Value` deliberately does not derive `PartialEq` (see its type doc — a derived one
        // would make `Int(1) != Float(1.0)` and `NaN != NaN` in the wrong places), and
        // `grax_core::cmp` is the wrong tool too, being 3-valued and semantic: it yields
        // `Unknown` for `Null` vs `Null` (so the `absent` case could not be asserted at all) and
        // `True` for `Int(1)` vs `Float(1.0)` (masking exactly the type regression this guards).
        // Debug rendering is injective over the shapes used here — `Int`/`Null`/`BTreeMap`, whose
        // key order is deterministic — so it is the structural comparison this needs.
        assert_eq!(
            format!("{:?}", via_variable.rows),
            format!("{:?}", via_parameter.rows),
            "the `var.{suffix}` fast path and the general `$m.{suffix}` path must agree"
        );
        assert_eq!(via_variable.rows.len(), 1, "one row for {suffix}");
    }

    // Pin the actual values too, so an equivalence that degraded to "both wrong" still fails.
    let present = run(db, "WITH $m AS m RETURN m.k", &p).expect("must execute");
    assert!(
        matches!(present.rows[0][0], ResultCell::Value(Value::Int(41))),
        "present key must read through: {:?}",
        present.rows[0][0]
    );
    let absent = run(db, "WITH $m AS m RETURN m.absent", &p).expect("must execute");
    assert!(
        matches!(absent.rows[0][0], ResultCell::Value(Value::Null)),
        "an absent key is NULL, not an error: {:?}",
        absent.rows[0][0]
    );

    drop(borrowed);
    owned.close().unwrap();
}
