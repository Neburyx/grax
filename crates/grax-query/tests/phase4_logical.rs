//! Phase 4 slice 7 gates: the logical plan + the filter-pushdown rule. Two
//! kinds of test here: snapshots of the naive, pre-pushdown shape
//! `lower_statement` produces, and assertions on what `push_down_filters`
//! actually relocates.

use std::collections::BTreeMap;

use grax_core::DatabaseId;
use grax_query::{
    bind_statement, lower_statement, parse_statement, push_down_filters, BoundStatement,
    LogicalParsedStatement, LogicalPlan, LogicalStatement, Slot,
};
use grax_testkit::FakeStorage;

fn catalog() -> FakeStorage {
    let mut s = FakeStorage::new(DatabaseId(1));
    s.intern_label("Person", 1);
    s.intern_reltype("KNOWS", 1);
    s.intern_propkey("name", 1);
    s.intern_propkey("age", 2);
    s.intern_propkey("since", 3);
    s
}

fn naive_plan(src: &str) -> LogicalParsedStatement {
    let parsed = parse_statement(src).expect("fixture must parse");
    let bound = bind_statement(&parsed, &catalog()).expect("fixture must bind");
    lower_statement(&bound)
}

/// Binds+lowers `src`, then runs the filter-pushdown rule using each segment's own bound scope --
/// the one piece of binder output (`BoundSegment::scope`) the rule needs to map a `WHERE`
/// conjunct's free variable names back to slots.
fn optimized_plan(src: &str) -> LogicalParsedStatement {
    let parsed = parse_statement(src).expect("fixture must parse");
    let bound = bind_statement(&parsed, &catalog()).expect("fixture must bind");
    let logical = lower_statement(&bound);
    let scopes: Vec<BTreeMap<String, Slot>> = match &bound.statement {
        BoundStatement::Query(q) => q.segments.iter().map(|s| s.scope.clone()).collect(),
        _ => Vec::new(),
    };
    push_down_filters(logical, &scopes)
}

fn only_segment(stmt: &LogicalParsedStatement) -> &LogicalPlan {
    let LogicalStatement::Query(q) = &stmt.statement else {
        panic!("expected a Query statement")
    };
    assert_eq!(q.segments.len(), 1, "expected exactly one segment");
    &q.segments[0]
}

// ============================================================================================
// Naive (pre-pushdown) logical-plan snapshots.
// ============================================================================================

#[test]
fn plan_simple_match_return_has_no_selection() {
    let plan = naive_plan("MATCH (a:Person) RETURN a");
    insta::assert_debug_snapshot!(plan);
    assert!(matches!(
        only_segment(&plan),
        LogicalPlan::Projection { .. }
    ));
}

#[test]
fn plan_with_where_stays_unpushed_as_one_combined_selection() {
    let plan = naive_plan(
        "MATCH (a:Person)-[:KNOWS]->(b:Person) WHERE a.age > 21 AND b.name = 'x' RETURN a, b",
    );
    insta::assert_debug_snapshot!(plan);
    let LogicalPlan::Projection { input, .. } = only_segment(&plan) else {
        panic!("expected Projection at the top")
    };
    assert!(matches!(**input, LogicalPlan::Selection { .. }));
}

#[test]
fn plan_two_match_clauses_where_combines_into_one_selection() {
    // Two separate MATCH clauses in one part, each with its own WHERE -- the naive plan ANDs them
    // into a single Selection (pushdown, tested below, is what actually splits them apart again).
    let plan = naive_plan(
        "MATCH (a:Person) WHERE a.age > 21 MATCH (a)-[:KNOWS]->(b:Person) WHERE b.name = 'x' RETURN a, b",
    );
    insta::assert_debug_snapshot!(plan);
}

#[test]
fn plan_aggregate_detected_for_a_count_call() {
    let plan = naive_plan("MATCH (a:Person) RETURN count(a)");
    insta::assert_debug_snapshot!(plan);
    assert!(matches!(only_segment(&plan), LogicalPlan::Aggregate { .. }));
}

#[test]
fn plan_projection_without_aggregate_stays_a_projection() {
    let plan = naive_plan("MATCH (a:Person) RETURN a.age");
    assert!(matches!(
        only_segment(&plan),
        LogicalPlan::Projection { .. }
    ));
}

#[test]
fn plan_mixed_aggregate_and_plain_items_tags_each_correctly() {
    let plan = naive_plan("MATCH (a:Person) RETURN a.name, count(a)");
    insta::assert_debug_snapshot!(plan);
    let LogicalPlan::Aggregate { items, .. } = only_segment(&plan) else {
        panic!("expected Aggregate at the top")
    };
    assert_eq!(items.len(), 2);
    assert!(!items[0].is_aggregate);
    assert!(items[1].is_aggregate);
}

#[test]
fn plan_aggregate_nested_inside_arithmetic_is_still_detected() {
    // `count(a) + 1` -- the aggregate call isn't the item's own top-level expr, it's nested one
    // level inside a Binary; `expr_contains_aggregate` must still find it.
    let plan = naive_plan("MATCH (a:Person) RETURN count(a) + 1");
    assert!(matches!(only_segment(&plan), LogicalPlan::Aggregate { .. }));
}

#[test]
fn plan_order_by_skip_limit_stack_above_projection() {
    let plan = naive_plan("MATCH (a:Person) RETURN a ORDER BY a.age SKIP 1 LIMIT 5");
    insta::assert_debug_snapshot!(plan);
    let LogicalPlan::Limit { input, .. } = only_segment(&plan) else {
        panic!("expected Limit at the top")
    };
    let LogicalPlan::Skip { input, .. } = &**input else {
        panic!("expected Skip under Limit")
    };
    let LogicalPlan::OrderBy { input, .. } = &**input else {
        panic!("expected OrderBy under Skip")
    };
    assert!(matches!(**input, LogicalPlan::Projection { .. }));
}

#[test]
fn plan_write_clauses_stack_in_source_order() {
    let plan = naive_plan("MATCH (a:Person) SET a.age = 1 REMOVE a.name DETACH DELETE a");
    insta::assert_debug_snapshot!(plan);
    let LogicalPlan::Delete { input, .. } = only_segment(&plan) else {
        panic!("expected Delete at the top (last write clause in source order)")
    };
    let LogicalPlan::Remove { input, .. } = &**input else {
        panic!("expected Remove under Delete")
    };
    let LogicalPlan::SetProp { input, .. } = &**input else {
        panic!("expected SetProp under Remove")
    };
    assert!(matches!(**input, LogicalPlan::PatternScan(_)));
}

#[test]
fn plan_create_write_only_has_no_projection_wrapper() {
    let plan = naive_plan("CREATE (n:Person {name: 'Ann'})");
    insta::assert_debug_snapshot!(plan);
    let LogicalPlan::Create { input, .. } = only_segment(&plan) else {
        panic!("expected Create at the top")
    };
    assert!(matches!(**input, LogicalPlan::PatternScan(_)));
}

#[test]
fn plan_with_where_sits_above_projection_not_the_pattern_scan() {
    let plan = naive_plan("MATCH (a:Person) WITH a.age AS n WHERE n > 21 RETURN n");
    insta::assert_debug_snapshot!(plan);
    let LogicalStatement::Query(q) = &plan.statement else {
        panic!("expected a Query statement")
    };
    // Segment 0 is the WITH part: Selection(WHERE n > 21) directly wraps Projection.
    let LogicalPlan::Selection { input, .. } = &q.segments[0] else {
        panic!("expected the WITH's own trailing WHERE as a Selection at the top of segment 0")
    };
    assert!(matches!(**input, LogicalPlan::Projection { .. }));
}

#[test]
fn plan_with_where_applies_after_order_by_skip_limit_not_before() {
    // User-confirmed semantics (no ADR pins this; genuinely ambiguous grammar structure -- `Where`
    // sits outside `ProjectionBody` in `WithClause`, applied to whatever the already-windowed
    // projection produced): `WHERE` is the *outermost* wrapper, sitting above `Limit`, not directly
    // above `Projection`.
    let plan =
        naive_plan("MATCH (a:Person) WITH a ORDER BY a.age LIMIT 2 WHERE a.age > 30 RETURN a");
    insta::assert_debug_snapshot!(plan);
    let LogicalStatement::Query(q) = &plan.statement else {
        panic!("expected a Query statement")
    };
    let LogicalPlan::Selection { input, .. } = &q.segments[0] else {
        panic!("expected WHERE as the outermost node of segment 0")
    };
    let LogicalPlan::Limit { input, .. } = &**input else {
        panic!("expected Limit directly under WHERE")
    };
    let LogicalPlan::OrderBy { input, .. } = &**input else {
        panic!("expected OrderBy directly under Limit")
    };
    assert!(matches!(**input, LogicalPlan::Projection { .. }));
}

#[test]
fn plan_multi_segment_query_has_one_logical_plan_per_part() {
    let plan = naive_plan("MATCH (a:Person) WITH a MATCH (a)-[:KNOWS]->(b:Person) RETURN a, b");
    let LogicalStatement::Query(q) = &plan.statement else {
        panic!("expected a Query statement")
    };
    assert_eq!(q.segments.len(), 2);
}

#[test]
fn plan_ddl_create_index_is_a_passthrough() {
    let plan = naive_plan("CREATE INDEX ON :Person(age)");
    insta::assert_debug_snapshot!(plan);
    assert!(matches!(plan.statement, LogicalStatement::CreateIndex(_)));
}

#[test]
fn plan_ddl_drop_index_is_a_passthrough() {
    let plan = naive_plan("DROP INDEX ON :Person(age)");
    insta::assert_debug_snapshot!(plan);
    assert!(matches!(plan.statement, LogicalStatement::DropIndex(_)));
}

// ============================================================================================
// Filter pushdown.
// ============================================================================================

#[test]
fn pushdown_single_var_conjunct_lands_on_its_scan_and_removes_the_selection() {
    let plan = optimized_plan("MATCH (a:Person) WHERE a.age > 21 RETURN a");
    insta::assert_debug_snapshot!(plan);
    // No Selection survives -- the whole WHERE was exactly one single-slot conjunct.
    let LogicalPlan::Projection { input, .. } = only_segment(&plan) else {
        panic!("expected Projection directly at the top")
    };
    let LogicalPlan::PatternScan(graph) = &**input else {
        panic!("expected PatternScan directly under Projection -- Selection should be gone")
    };
    assert_eq!(graph.scans[0].pushed_where.len(), 1);
}

#[test]
fn pushdown_conjunct_on_a_relationship_variable_lands_on_the_relationship_not_a_scan() {
    let plan =
        optimized_plan("MATCH (a:Person)-[r:KNOWS]->(b:Person) WHERE r.since > 2000 RETURN r");
    insta::assert_debug_snapshot!(plan);
    let LogicalPlan::Projection { input, .. } = only_segment(&plan) else {
        panic!("expected Projection directly at the top")
    };
    let LogicalPlan::PatternScan(graph) = &**input else {
        panic!("expected PatternScan directly under Projection")
    };
    assert!(graph.scans.iter().all(|s| s.pushed_where.is_empty()));
    assert_eq!(graph.relationships[0].pushed_where.len(), 1);
}

#[test]
fn pushdown_multi_var_conjunct_stays_residual() {
    let plan =
        optimized_plan("MATCH (a:Person)-[:KNOWS]->(b:Person) WHERE a.age > b.age RETURN a, b");
    insta::assert_debug_snapshot!(plan);
    let LogicalPlan::Projection { input, .. } = only_segment(&plan) else {
        panic!("expected Projection directly at the top")
    };
    assert!(
        matches!(**input, LogicalPlan::Selection { .. }),
        "a two-variable predicate cannot be pushed onto any single scan/relationship"
    );
}

#[test]
fn pushdown_splits_a_mixed_conjunction_correctly() {
    // Three conjuncts: two single-slot (pushable) and one two-slot (must stay residual).
    let plan = optimized_plan(
        "MATCH (a:Person)-[:KNOWS]->(b:Person) WHERE a.age > 21 AND b.name = 'x' AND a.age > b.age RETURN a, b",
    );
    insta::assert_debug_snapshot!(plan);
    let LogicalPlan::Projection { input, .. } = only_segment(&plan) else {
        panic!("expected Projection directly at the top")
    };
    let LogicalPlan::Selection { input, .. } = &**input else {
        panic!("expected a residual Selection for the a.age > b.age conjunct")
    };
    let LogicalPlan::PatternScan(graph) = &**input else {
        panic!("expected PatternScan under the residual Selection")
    };
    let total_pushed: usize = graph.scans.iter().map(|s| s.pushed_where.len()).sum();
    assert_eq!(
        total_pushed, 2,
        "the two single-slot conjuncts should both be pushed"
    );
}

#[test]
fn pushdown_holds_a_repeated_slots_conjunct_once() {
    // `a` occurs twice (a cyclic pattern) -- both BoundNode/LogicalScan entries share Slot(0).
    // Physical lowering reads a slot's filters from all its occurrences together, so one copy of a
    // WHERE conjunct on `a` is enough.
    let plan = optimized_plan(
        "MATCH (a:Person)-[:KNOWS]->(b:Person)-[:KNOWS]->(a) WHERE a.age > 21 RETURN a, b",
    );
    insta::assert_debug_snapshot!(plan);
    let LogicalPlan::Projection { input, .. } = only_segment(&plan) else {
        panic!("expected Projection directly at the top")
    };
    let LogicalPlan::PatternScan(graph) = &**input else {
        panic!("expected PatternScan directly under Projection")
    };
    let a_occurrences: Vec<_> = graph.scans.iter().filter(|s| s.slot == Slot(0)).collect();
    assert_eq!(a_occurrences.len(), 2, "slot 0 (a) should appear twice");
    let held: usize = a_occurrences.iter().map(|s| s.pushed_where.len()).sum();
    assert_eq!(held, 1);
}

#[test]
fn pushdown_cyclic_pattern_with_conjuncts_on_two_different_slots() {
    // Combines the two properties `pushdown_holds_a_repeated_slots_conjunct_once` and
    // `pushdown_splits_a_mixed_conjunction_correctly` exercise separately: a repeated slot (`a`
    // occurs twice, a cyclic pattern) *and* multiple single-slot conjuncts on two different
    // variables in the same WHERE. Every conjunct here is single-slot, so the whole Selection
    // should be consumed -- nothing residual.
    let plan = optimized_plan(
        "MATCH (a:Person)-[:KNOWS]->(b:Person)-[:KNOWS]->(a) \
         WHERE a.age > 21 AND b.name = 'x' AND a.since < 100 RETURN a, b",
    );
    insta::assert_debug_snapshot!(plan);
    let LogicalPlan::Projection { input, .. } = only_segment(&plan) else {
        panic!("expected Projection directly at the top")
    };
    let LogicalPlan::PatternScan(graph) = &**input else {
        panic!("expected PatternScan directly under Projection -- every conjunct is single-slot, so no residual Selection should remain")
    };
    let a_occurrences: Vec<_> = graph.scans.iter().filter(|s| s.slot == Slot(0)).collect();
    assert_eq!(a_occurrences.len(), 2, "slot 0 (a) should appear twice");
    let held: usize = a_occurrences.iter().map(|s| s.pushed_where.len()).sum();
    assert_eq!(
        held, 2,
        "each of a's conjuncts (age > 21, since < 100) is held once"
    );
    let b_occurrences: Vec<_> = graph.scans.iter().filter(|s| s.slot == Slot(1)).collect();
    assert_eq!(b_occurrences.len(), 1, "slot 1 (b) should appear once");
    assert_eq!(
        b_occurrences[0].pushed_where.len(),
        1,
        "b's conjunct (name = 'x') must be pushed onto b's own scan"
    );
}

#[test]
fn pushdown_holds_each_conjunct_once_however_often_the_pattern_names_its_node() {
    for matches in [1, 50, 200] {
        let src = "MATCH (n:Person) WHERE n.age > 1 ".repeat(matches) + "RETURN n";
        let plan = optimized_plan(&src);
        let LogicalPlan::Projection { input, .. } = only_segment(&plan) else {
            panic!("expected Projection directly at the top")
        };
        let LogicalPlan::PatternScan(graph) = &**input else {
            panic!("expected PatternScan directly under Projection")
        };
        assert_eq!(graph.scans.len(), matches);
        let copies: usize = graph.scans.iter().map(|s| s.pushed_where.len()).sum();
        assert_eq!(copies, matches);
    }
}

#[test]
fn pushdown_does_not_reach_through_a_projection_boundary() {
    // WITH's own trailing WHERE sits above a Projection, not directly above a PatternScan -- the
    // rule must leave it exactly where it was.
    let plan = optimized_plan("MATCH (a:Person) WITH a.age AS n WHERE n > 21 RETURN n");
    let LogicalStatement::Query(q) = &plan.statement else {
        panic!("expected a Query statement")
    };
    let LogicalPlan::Selection { input, .. } = &q.segments[0] else {
        panic!("expected the WITH's own WHERE to remain a Selection")
    };
    assert!(matches!(**input, LogicalPlan::Projection { .. }));
}

#[test]
fn pushdown_leaves_pattern_prop_map_filters_untouched() {
    // `{age: 21}` was already exactly where it belongs at bind time -- pushdown doesn't need to
    // (and doesn't) touch prop_filters, only pushed_where.
    let plan = optimized_plan("MATCH (a:Person {age: 21}) RETURN a");
    let LogicalPlan::Projection { input, .. } = only_segment(&plan) else {
        panic!("expected Projection directly at the top")
    };
    let LogicalPlan::PatternScan(graph) = &**input else {
        panic!("expected PatternScan directly under Projection (no WHERE at all here)")
    };
    assert_eq!(graph.scans[0].prop_filters.len(), 1);
    assert!(graph.scans[0].pushed_where.is_empty());
}

#[test]
fn pushdown_on_a_write_only_query_with_no_where_is_a_no_op() {
    let plan = optimized_plan("CREATE (n:Person {name: 'Ann'})");
    insta::assert_debug_snapshot!(plan);
}

#[test]
fn pushdown_zero_slot_constant_conjunct_stays_residual() {
    // `1 > 0` references no variable at all -- not pushable onto any scan, but also not an error;
    // it just stays behind as a (trivially useless, but not this rule's job to fold) residual.
    let plan = optimized_plan("MATCH (a:Person) WHERE 1 > 0 RETURN a");
    let LogicalPlan::Projection { input, .. } = only_segment(&plan) else {
        panic!("expected Projection directly at the top")
    };
    assert!(matches!(**input, LogicalPlan::Selection { .. }));
}

#[test]
fn pushdown_reaches_through_a_write_clause_to_the_pattern_scan_beneath_it() {
    // The Selection sits below SET in `lower_segment`'s own construction order, so pushdown must
    // still find it after recursing through the SetProp wrapper.
    let plan = optimized_plan("MATCH (a:Person) WHERE a.age > 21 SET a.name = 'x' RETURN a");
    let LogicalPlan::Projection { input, .. } = only_segment(&plan) else {
        panic!("expected Projection directly at the top")
    };
    let LogicalPlan::SetProp { input, .. } = &**input else {
        panic!("expected SetProp directly under Projection")
    };
    let LogicalPlan::PatternScan(graph) = &**input else {
        panic!("expected PatternScan directly under SetProp -- the Selection should be gone")
    };
    assert_eq!(graph.scans[0].pushed_where.len(), 1);
}

// ============================================================================================
// Aggregate detection through expression shapes that don't obviously "contain a function call."
// ============================================================================================

#[test]
fn aggregate_detected_through_list_literal() {
    let plan = naive_plan("MATCH (a:Person) RETURN [a.age, count(a)]");
    assert!(matches!(only_segment(&plan), LogicalPlan::Aggregate { .. }));
}

#[test]
fn aggregate_detected_through_in_list() {
    let plan = naive_plan("MATCH (a:Person) RETURN a.age IN [count(a)]");
    assert!(matches!(only_segment(&plan), LogicalPlan::Aggregate { .. }));
}

#[test]
fn aggregate_detected_through_is_null() {
    let plan = naive_plan("MATCH (a:Person) RETURN count(a) IS NULL");
    assert!(matches!(only_segment(&plan), LogicalPlan::Aggregate { .. }));
}
