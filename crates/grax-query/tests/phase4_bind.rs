//! Phase 4 slice 6 gates: the binder. Test names follow the whole-phase naming where a direct
//! match exists (`reject_disjoint_patterns`, `connectivity_across_segments`,
//! `unknown_label_empty`, `unknown_name_errors`) even though these are slice-level unit/snapshot
//! tests here, not the eventual whole-phase `phase4_gate` integration suite (slice 19) those names
//! are ultimately reserved for.
//!
//! Uses `grax_testkit::FakeStorage` as the [`Catalog`] under test -- the same fake P0C already
//! established for storage/topology round-trip tests, extended here (`intern_reltype`/
//! `intern_propkey`) rather than hand-rolling a second fake `Catalog` impl.

use grax_core::DatabaseId;
use grax_query::{bind_statement, parse_statement, BindError, BoundStatement, BoundWriteClause};
use grax_testkit::FakeStorage;

/// A small pre-seeded catalog: label `Person` = 1, reltype `KNOWS` = 1, propkeys `name` = 1,
/// `age` = 2. Deliberately does **not** intern `Company`/`WORKS_AT`/`salary` -- tests that need an
/// "unknown name" reach for one of those instead of inventing a fresh unseeded string, so it's
/// obvious at a glance which names are meant to resolve and which aren't.
fn catalog() -> FakeStorage {
    let mut s = FakeStorage::new(DatabaseId(1));
    s.intern_label("Person", 1);
    s.intern_reltype("KNOWS", 1);
    s.intern_propkey("name", 1);
    s.intern_propkey("age", 2);
    s
}

fn bind(src: &str) -> Result<grax_query::BoundParsedStatement, BindError> {
    let parsed = parse_statement(src).expect("fixture must parse");
    bind_statement(&parsed, &catalog())
}

// ============================================================================================
// Golden bound-AST snapshots.
// ============================================================================================

#[test]
fn bind_simple_match_return() {
    let bound = bind("MATCH (a:Person) RETURN a").unwrap();
    insta::assert_debug_snapshot!(bound);
}

#[test]
fn bind_resolves_known_label_reltype_propkey() {
    let bound = bind("MATCH (a:Person {name: 'Ann'})-[:KNOWS]->(b) RETURN b").unwrap();
    insta::assert_debug_snapshot!(bound);
}

#[test]
fn bind_cyclic_pattern_shares_one_slot() {
    // (a) appears twice -- both BoundNode entries must carry the *same* Slot.
    let bound = bind("MATCH (a:Person)-[:KNOWS]->(b)-[:KNOWS]->(a) RETURN a, b").unwrap();
    insta::assert_debug_snapshot!(bound);
}

#[test]
fn bind_with_pass_through_keeps_the_same_slot() {
    // `a`'s slot in the second part's pattern must equal its slot in the first -- this is the
    // structural version of "carried variables are the upstream row, not a re-scan."
    let bound = bind("MATCH (a:Person) WITH a MATCH (a)-[:KNOWS]->(b) RETURN a, b").unwrap();
    insta::assert_debug_snapshot!(bound);
}

#[test]
fn bind_with_rename_keeps_the_same_slot() {
    let bound = bind("MATCH (a:Person) WITH a AS p MATCH (p)-[:KNOWS]->(b) RETURN p, b").unwrap();
    insta::assert_debug_snapshot!(bound);
}

#[test]
fn bind_with_computed_alias_gets_a_fresh_slot() {
    let bound = bind("MATCH (a:Person) WITH a.age + 1 AS next_age RETURN next_age").unwrap();
    insta::assert_debug_snapshot!(bound);
}

#[test]
fn bind_return_order_by_own_alias() {
    // Real Cypher lets RETURN's ORDER BY reference an alias the same RETURN just introduced --
    // exercises `bind_return_clause`'s `combined` scope.
    let bound = bind("MATCH (a:Person) RETURN a.age AS n ORDER BY n").unwrap();
    insta::assert_debug_snapshot!(bound);
}

#[test]
fn bind_create_write_only() {
    let bound = bind("CREATE (n:Person {name: 'Ann'})").unwrap();
    insta::assert_debug_snapshot!(bound);
}

#[test]
fn bind_create_reuses_a_bound_variable() {
    let bound = bind("MATCH (a:Person) CREATE (a)-[:KNOWS]->(b:Person) RETURN b").unwrap();
    insta::assert_debug_snapshot!(bound);
    // Structural check on the write clause directly: the reused node is `Reused`, the new one is
    // `Fresh` -- see the match below rather than relying solely on eyeballing the snapshot.
    let BoundStatement::Query(q) = &bound.statement else {
        panic!("expected a Query statement")
    };
    let BoundWriteClause::Create(c) = &q.segments[0].writes[0] else {
        panic!("expected a Create write clause")
    };
    assert!(matches!(
        c.patterns[0].start.binding,
        grax_query::NodeBinding::Reused(_)
    ));
    let (_, second_node) = &c.patterns[0].steps[0];
    assert!(matches!(
        second_node.binding,
        grax_query::NodeBinding::Fresh(_)
    ));
}

#[test]
fn bind_set_remove_delete() {
    let bound =
        bind("MATCH (a:Person) SET a.age = 30, a:Person REMOVE a.name DETACH DELETE a").unwrap();
    insta::assert_debug_snapshot!(bound);
}

#[test]
fn bind_create_index_and_drop_index() {
    let bound = bind_statement(
        &parse_statement("CREATE INDEX ON :Person(age)").unwrap(),
        &catalog(),
    )
    .unwrap();
    insta::assert_debug_snapshot!(bound);
    let bound = bind_statement(
        &parse_statement("DROP INDEX ON :Person(age)").unwrap(),
        &catalog(),
    )
    .unwrap();
    insta::assert_debug_snapshot!(bound);
}

// ============================================================================================
// `reject_disjoint_patterns` (ADR-066) -- comma pattern, multi-MATCH in one part, fresh pattern
// after a WITH; a pattern connecting to a carried variable is accepted, not rejected.
// ============================================================================================

#[test]
fn reject_disjoint_patterns_comma() {
    let err = bind("MATCH (a:Person), (b:Person) RETURN a, b").unwrap_err();
    insta::assert_debug_snapshot!(err);
    insta::assert_snapshot!(err.to_string());
}

#[test]
fn reject_disjoint_patterns_multiple_match_clauses() {
    let err = bind("MATCH (a:Person) MATCH (b:Person) RETURN a, b").unwrap_err();
    insta::assert_debug_snapshot!(err);
    insta::assert_snapshot!(err.to_string());
}

#[test]
fn reject_disjoint_patterns_fresh_after_with() {
    let err = bind("MATCH (a:Person) WITH a MATCH (b:Person) RETURN a, b").unwrap_err();
    insta::assert_debug_snapshot!(err);
    insta::assert_snapshot!(err.to_string());
}

#[test]
fn connectivity_across_segments() {
    // `(a)-[:KNOWS]->(b)` connects to the carried `a` -- an expand-per-input-row, not a join, so
    // this must bind successfully (not `PatternNotConnected`).
    let bound = bind("MATCH (a:Person) WITH a MATCH (a)-[:KNOWS]->(b:Person) RETURN a, b").unwrap();
    insta::assert_debug_snapshot!(bound);
}

#[test]
fn connectivity_is_structural_not_predicate_aware() {
    // ADR-066's documented Cypher divergence: a WHERE equality tying a fresh pattern to a carried
    // variable does NOT count as connectivity -- still rejected.
    let err = bind("MATCH (a:Person) WITH a MATCH (b:Person) WHERE b = a RETURN a, b").unwrap_err();
    insta::assert_debug_snapshot!(err);
    insta::assert_snapshot!(err.to_string());
}

#[test]
fn a_single_bare_node_pattern_is_trivially_connected() {
    // A lone node with no relationship steps at all is one component by definition -- distinct
    // from `bind_simple_match_return` (same shape, different motivating reason: this one is
    // pinned specifically because `check_connectivity` must not fire on a single-vertex graph.
    let bound = bind("MATCH (n) RETURN n").unwrap();
    insta::assert_debug_snapshot!(bound);
}

#[test]
fn zero_match_segment_skips_connectivity_entirely() {
    let bound = bind("WITH 1 AS x RETURN x").unwrap();
    insta::assert_debug_snapshot!(bound);
}

// ============================================================================================
// `unknown_label_empty` -- unknown label/rel-type/prop-key in a read pattern is not an error.
// ============================================================================================

#[test]
fn unknown_label_empty() {
    let bound = bind("MATCH (a:Company) RETURN a").unwrap();
    let BoundStatement::Query(q) = &bound.statement else {
        panic!("expected a Query statement")
    };
    assert!(q.segments[0].pattern.has_unknown_name());
    insta::assert_debug_snapshot!(bound);
}

#[test]
fn unknown_reltype_empty() {
    let bound = bind("MATCH (a:Person)-[:WORKS_AT]->(b) RETURN b").unwrap();
    let BoundStatement::Query(q) = &bound.statement else {
        panic!("expected a Query statement")
    };
    assert!(q.segments[0].pattern.has_unknown_name());
}

#[test]
fn unknown_propkey_in_pattern_empty() {
    let bound = bind("MATCH (a:Person {salary: 100000}) RETURN a").unwrap();
    let BoundStatement::Query(q) = &bound.statement else {
        panic!("expected a Query statement")
    };
    assert!(q.segments[0].pattern.has_unknown_name());
}

#[test]
fn known_names_are_not_flagged_unknown() {
    let bound = bind("MATCH (a:Person {name: 'Ann'})-[:KNOWS]->(b) RETURN b").unwrap();
    let BoundStatement::Query(q) = &bound.statement else {
        panic!("expected a Query statement")
    };
    assert!(!q.segments[0].pattern.has_unknown_name());
}

#[test]
fn unknown_label_in_create_is_also_not_an_error() {
    // Write-position names stay symbolic (interned by the Coordinator at execution) --
    // an unresolved label there is exactly as unremarkable as in a read pattern.
    let bound = bind("CREATE (n:Company {name: 'Acme'})").unwrap();
    insta::assert_debug_snapshot!(bound);
}

#[test]
fn unknown_names_in_ddl_are_also_not_an_error() {
    let bound = bind_statement(
        &parse_statement("CREATE INDEX ON :Company(salary)").unwrap(),
        &catalog(),
    )
    .unwrap();
    insta::assert_debug_snapshot!(bound);
}

// ============================================================================================
// `unknown_name_errors` -- undefined variable / unknown function *does* error.
// ============================================================================================

#[test]
fn unknown_name_errors_undefined_variable_in_where() {
    let err = bind("MATCH (a:Person) WHERE b.age > 21 RETURN a").unwrap_err();
    insta::assert_debug_snapshot!(err);
    insta::assert_snapshot!(err.to_string());
}

#[test]
fn unknown_name_errors_undefined_variable_in_return() {
    let err = bind("MATCH (a:Person) RETURN b").unwrap_err();
    insta::assert_debug_snapshot!(err);
    insta::assert_snapshot!(err.to_string());
}

#[test]
fn unknown_name_errors_unknown_function() {
    let err = bind("MATCH (a:Person) RETURN nope(a)").unwrap_err();
    insta::assert_debug_snapshot!(err);
    insta::assert_snapshot!(err.to_string());
}

#[test]
fn known_scalar_and_aggregate_function_names_are_accepted() {
    let bound =
        bind("MATCH (a:Person) RETURN id(a), labels(a), coalesce(a.name, 'x'), count(a)").unwrap();
    insta::assert_debug_snapshot!(bound);
}

#[test]
fn wildcard_valid_only_for_count() {
    let bound = bind("MATCH (a:Person) RETURN count(*)").unwrap();
    insta::assert_debug_snapshot!(bound);
    let err = bind("MATCH (a:Person) RETURN sum(*)").unwrap_err();
    insta::assert_debug_snapshot!(err);
    insta::assert_snapshot!(err.to_string());
}

#[test]
fn undefined_variable_in_set_target() {
    let err = bind("MATCH (a:Person) SET b.age = 1").unwrap_err();
    insta::assert_debug_snapshot!(err);
    insta::assert_snapshot!(err.to_string());
}

#[test]
fn undefined_variable_in_remove_target() {
    let err = bind("MATCH (a:Person) REMOVE b.age").unwrap_err();
    insta::assert_debug_snapshot!(err);
    insta::assert_snapshot!(err.to_string());
}

#[test]
fn undefined_variable_in_delete_target() {
    let err = bind("MATCH (a:Person) DELETE b").unwrap_err();
    insta::assert_debug_snapshot!(err);
    insta::assert_snapshot!(err.to_string());
}

#[test]
fn undefined_variable_in_set_value_expression() {
    let err = bind("MATCH (a:Person) SET a.age = b.age").unwrap_err();
    insta::assert_debug_snapshot!(err);
    insta::assert_snapshot!(err.to_string());
}

// ============================================================================================
// Variable-reuse rules: cyclic node reuse is fine; relationship reuse, node/edge kind conflicts,
// and CREATE re-declaration are all `VariableAlreadyBound`.
// ============================================================================================

#[test]
fn reusing_a_relationship_variable_is_rejected() {
    let err = bind("MATCH (a:Person)-[r:KNOWS]->(b)-[r:KNOWS]->(c) RETURN r").unwrap_err();
    insta::assert_debug_snapshot!(err);
    insta::assert_snapshot!(err.to_string());
}

#[test]
fn a_name_cannot_switch_between_node_and_edge_kind() {
    let err = bind("MATCH (a:Person)-[a:KNOWS]->(b) RETURN a").unwrap_err();
    insta::assert_debug_snapshot!(err);
    insta::assert_snapshot!(err.to_string());
}

#[test]
fn create_redeclaring_an_existing_variables_shape_is_rejected() {
    let err = bind("MATCH (a:Person) CREATE (a:Company)").unwrap_err();
    insta::assert_debug_snapshot!(err);
    insta::assert_snapshot!(err.to_string());
}

#[test]
fn create_reusing_a_bare_variable_with_no_new_shape_is_fine() {
    // `(a)` with no labels/props is a pure attachment point, not a re-declaration.
    let bound = bind("MATCH (a:Person) CREATE (a)-[:KNOWS]->(b:Person)").unwrap();
    insta::assert_debug_snapshot!(bound);
}

#[test]
fn create_var_length_relationship_is_rejected() {
    let err = bind("MATCH (a:Person) CREATE (a)-[:KNOWS*1..3]->(b:Person)").unwrap_err();
    insta::assert_debug_snapshot!(err);
    insta::assert_snapshot!(err.to_string());
}

// ============================================================================================
// WITH scoping edge cases.
// ============================================================================================

#[test]
fn with_item_without_alias_or_bare_variable_needs_an_alias() {
    let err = bind("MATCH (a:Person) WITH a.age + 1 RETURN a").unwrap_err();
    insta::assert_debug_snapshot!(err);
    insta::assert_snapshot!(err.to_string());
}

#[test]
fn with_hides_variables_it_does_not_carry_forward() {
    // `a` is not projected by the WITH, so it's out of scope afterward.
    let err = bind("MATCH (a:Person) WITH 1 AS x RETURN a").unwrap_err();
    insta::assert_debug_snapshot!(err);
    insta::assert_snapshot!(err.to_string());
}

#[test]
fn duplicate_alias_in_one_with_is_rejected() {
    let err = bind("MATCH (a:Person) WITH a.age AS x, a.name AS x RETURN x").unwrap_err();
    insta::assert_debug_snapshot!(err);
    insta::assert_snapshot!(err.to_string());
}

#[test]
fn duplicate_alias_in_one_return_is_rejected() {
    let err = bind("MATCH (a:Person) RETURN a.age AS x, a.name AS x").unwrap_err();
    insta::assert_debug_snapshot!(err);
    insta::assert_snapshot!(err.to_string());
}

#[test]
fn with_where_binds_against_the_new_scope() {
    let bound = bind("MATCH (a:Person) WITH a.age AS n WHERE n > 21 RETURN n").unwrap();
    insta::assert_debug_snapshot!(bound);
}

#[test]
fn with_where_referencing_the_old_scope_is_undefined() {
    let err = bind("MATCH (a:Person) WITH a.age AS n WHERE a.name = 'x' RETURN n").unwrap_err();
    insta::assert_debug_snapshot!(err);
    insta::assert_snapshot!(err.to_string());
}

// ============================================================================================
// Property-map *values* are real expressions and must be validated like any other -- a fixed
// bug found by review: `resolve_props` originally cloned each value through unchecked.
// ============================================================================================

#[test]
fn match_node_prop_map_value_can_reference_another_bound_variable() {
    let bound = bind("MATCH (a:Person)-[:KNOWS]->(b:Person {name: a.name}) RETURN b").unwrap();
    insta::assert_debug_snapshot!(bound);
}

#[test]
fn undefined_variable_in_match_node_prop_map_value() {
    let err = bind("MATCH (a:Person {name: b}) RETURN a").unwrap_err();
    insta::assert_debug_snapshot!(err);
    insta::assert_snapshot!(err.to_string());
}

#[test]
fn undefined_variable_in_match_rel_prop_map_value() {
    let err = bind("MATCH (a:Person)-[:KNOWS {since: c}]->(b) RETURN a").unwrap_err();
    insta::assert_debug_snapshot!(err);
    insta::assert_snapshot!(err.to_string());
}

#[test]
fn undefined_variable_in_create_node_prop_map_value() {
    let err = bind("CREATE (a:Person {name: zzz})").unwrap_err();
    insta::assert_debug_snapshot!(err);
    insta::assert_snapshot!(err.to_string());
}

#[test]
fn undefined_variable_in_set_replace_properties_value() {
    let err = bind("MATCH (a:Person) SET a = {name: zzz}").unwrap_err();
    insta::assert_debug_snapshot!(err);
    insta::assert_snapshot!(err.to_string());
}

#[test]
fn undefined_variable_in_set_merge_properties_value() {
    let err = bind("MATCH (a:Person) SET a += {name: zzz}").unwrap_err();
    insta::assert_debug_snapshot!(err);
    insta::assert_snapshot!(err.to_string());
}

#[test]
fn unknown_function_in_a_prop_map_value() {
    let err = bind("MATCH (a:Person {name: nope(1)}) RETURN a").unwrap_err();
    insta::assert_debug_snapshot!(err);
    insta::assert_snapshot!(err.to_string());
}

// ============================================================================================
// An aggregate has no value for a single row, so a `WHERE` may not call one.
// ============================================================================================

#[test]
fn an_aggregate_in_where_is_rejected() {
    // Each statement, with the aggregate call the error must point at.
    let cases = [
        ("MATCH (a:Person) WHERE count(a) > 0 RETURN a", "count(a)"),
        ("MATCH (a:Person) WHERE count(*) > 0 RETURN a", "count(*)"),
        (
            "MATCH (a:Person) WHERE sum(a.age) > 0 RETURN a",
            "sum(a.age)",
        ),
        (
            "MATCH (a:Person) WHERE avg(a.age) > 0 RETURN a",
            "avg(a.age)",
        ),
        (
            "MATCH (a:Person) WHERE min(a.age) > 0 RETURN a",
            "min(a.age)",
        ),
        (
            "MATCH (a:Person) WHERE max(a.age) > 0 RETURN a",
            "max(a.age)",
        ),
        (
            "MATCH (a:Person) WHERE a.age IN collect(a.age) RETURN a",
            "collect(a.age)",
        ),
        (
            "MATCH (a:Person) WHERE a.age > 1 AND NOT count(a) IS NULL RETURN a",
            "count(a)",
        ),
        (
            "MATCH (a:Person) WHERE coalesce(min(a.age), 0) = 1 RETURN a",
            "min(a.age)",
        ),
        (
            "MATCH (a:Person) WITH a WHERE count(*) > 0 RETURN a",
            "count(*)",
        ),
        (
            "MATCH (a:Person) WITH a, count(a) AS c WHERE count(c) > 0 RETURN a",
            "count(c)",
        ),
        (
            "MATCH (a:Person) WITH a MATCH (a)-[:KNOWS]->(b) WHERE max(b.age) > 0 RETURN a",
            "max(b.age)",
        ),
    ];
    for (src, call) in cases {
        match bind(src) {
            Err(BindError::AggregateNotAllowed { place, span }) => {
                assert_eq!(place, "WHERE", "{src}");
                assert_eq!(&src[span.start..span.end], call, "{src}");
            }
            other => panic!("{src}: expected AggregateNotAllowed, got {other:?}"),
        }
    }
}

#[test]
fn an_aggregate_outside_where_and_its_alias_inside_where_bind() {
    for src in [
        "MATCH (a:Person) WHERE a.age > 0 RETURN count(a)",
        "MATCH (a:Person) WITH count(a) AS c WHERE c > 0 RETURN c",
        "MATCH (a:Person) WITH a, count(*) AS c WHERE c > 0 AND a.age > 0 RETURN a",
    ] {
        bind(src).unwrap_or_else(|e| panic!("{src}: {e}"));
    }
}

#[test]
fn an_aggregate_in_a_property_map_set_or_delete_is_rejected() {
    // Each statement, with the construct the error must name and the call it must point at.
    let map = "a property map";
    let cases = [
        ("MATCH (a:Person {age: count(a)}) RETURN a", map, "count(a)"),
        (
            "MATCH (a:Person)-[:KNOWS {age: max(a.age)}]->(b) RETURN a",
            map,
            "max(a.age)",
        ),
        ("CREATE (:Person {age: count(*)})", map, "count(*)"),
        (
            "MATCH (a:Person) CREATE (a)-[:KNOWS {age: sum(a.age)}]->(:Person)",
            map,
            "sum(a.age)",
        ),
        (
            "MATCH (a:Person) SET a = {age: avg(a.age)}",
            map,
            "avg(a.age)",
        ),
        (
            "MATCH (a:Person) SET a += {age: min(a.age)}",
            map,
            "min(a.age)",
        ),
        ("MATCH (a:Person) SET a.age = count(a)", "SET", "count(a)"),
        (
            "MATCH (a:Person) SET a.age = coalesce(max(a.age), 1)",
            "SET",
            "max(a.age)",
        ),
        ("MATCH (a:Person) DELETE count(a)", "DELETE", "count(a)"),
        (
            "MATCH (a:Person) DETACH DELETE a, collect(a)",
            "DELETE",
            "collect(a)",
        ),
        (
            "MATCH (a:Person) SET a.age = count(a) WITH a RETURN a",
            "SET",
            "count(a)",
        ),
    ];
    for (src, expected_place, call) in cases {
        match bind(src) {
            Err(BindError::AggregateNotAllowed { place, span }) => {
                assert_eq!(place, expected_place, "{src}");
                assert_eq!(&src[span.start..span.end], call, "{src}");
            }
            other => panic!("{src}: expected AggregateNotAllowed, got {other:?}"),
        }
    }
}

#[test]
fn an_aggregate_alias_can_be_written_and_an_aggregating_projection_still_binds() {
    for src in [
        "MATCH (a:Person) WITH a, count(*) AS c SET a.age = c",
        "MATCH (a:Person) WITH count(a) AS c CREATE (:Person {age: c})",
        "MATCH (a:Person {age: 1}) SET a.age = 2 RETURN count(a)",
        "CREATE (a:Person) RETURN count(a)",
        "MATCH (a:Person) RETURN a.name, count(*) ORDER BY count(*)",
        "MATCH (a:Person) WITH a.name AS n, count(*) AS c ORDER BY count(*) RETURN n, c",
    ] {
        bind(src).unwrap_or_else(|e| panic!("{src}: {e}"));
    }
}

#[test]
fn an_aggregate_in_skip_or_limit_is_rejected() {
    // `coalesce` would otherwise swallow the aggregate's NULL and run with the fallback.
    let cases = [
        (
            "MATCH (a:Person) RETURN a LIMIT coalesce(count(*), 1)",
            "LIMIT",
            "count(*)",
        ),
        (
            "MATCH (a:Person) RETURN a SKIP coalesce(count(a), 0)",
            "SKIP",
            "count(a)",
        ),
        (
            "MATCH (a:Person) RETURN a LIMIT count(a)",
            "LIMIT",
            "count(a)",
        ),
        (
            "MATCH (a:Person) WITH a SKIP max(a.age) RETURN a",
            "SKIP",
            "max(a.age)",
        ),
        (
            "MATCH (a:Person) WITH a.age AS n LIMIT coalesce(min(n), 1) RETURN n",
            "LIMIT",
            "min(n)",
        ),
    ];
    for (src, expected_place, call) in cases {
        match bind(src) {
            Err(BindError::AggregateNotAllowed { place, span }) => {
                assert_eq!(place, expected_place, "{src}");
                assert_eq!(&src[span.start..span.end], call, "{src}");
            }
            other => panic!("{src}: expected AggregateNotAllowed, got {other:?}"),
        }
    }
}

#[test]
fn a_variable_in_skip_or_limit_is_rejected() {
    // Each statement, with the clause the error must name and the variable it must point at.
    // `coalesce` would otherwise swallow the variable's NULL and run with the fallback.
    let cases = [
        (
            "MATCH (a:Person) RETURN a LIMIT coalesce(a.age, 1)",
            "LIMIT",
            "a",
        ),
        (
            "MATCH (a:Person) RETURN a SKIP coalesce(a.age, 0)",
            "SKIP",
            "a",
        ),
        ("MATCH (a:Person) RETURN a LIMIT a.age", "LIMIT", "a"),
        ("MATCH (a:Person) RETURN a SKIP 1 + a.age", "SKIP", "a"),
        (
            "MATCH (a:Person) RETURN count(*) AS c LIMIT coalesce(c, 5)",
            "LIMIT",
            "c",
        ),
        (
            "MATCH (a:Person) RETURN a.age AS n SKIP coalesce(n, 0)",
            "SKIP",
            "n",
        ),
        (
            "MATCH (a:Person) WITH a LIMIT coalesce(a.age, 1) RETURN a",
            "LIMIT",
            "a",
        ),
        (
            "MATCH (a:Person) WITH a.age AS n SKIP coalesce(n, 0) RETURN n",
            "SKIP",
            "n",
        ),
        ("WITH 1 AS k RETURN k LIMIT k", "LIMIT", "k"),
    ];
    for (src, expected_place, variable) in cases {
        match bind(src) {
            Err(BindError::VariableNotAllowed { name, place, span }) => {
                assert_eq!(name, variable, "{src}");
                assert_eq!(place, expected_place, "{src}");
                assert_eq!(&src[span.start..span.end], variable, "{src}");
            }
            other => panic!("{src}: expected VariableNotAllowed, got {other:?}"),
        }
    }
}

#[test]
fn literals_parameters_and_expressions_over_them_bind_in_skip_and_limit() {
    for src in [
        "MATCH (a:Person) RETURN a SKIP 1 LIMIT 2",
        "MATCH (a:Person) RETURN a SKIP $s LIMIT $l",
        "MATCH (a:Person) RETURN a LIMIT 1 + 1",
        "MATCH (a:Person) RETURN a LIMIT coalesce($l, 10)",
        "MATCH (a:Person) WITH a SKIP $s + 1 LIMIT coalesce($l, 2) RETURN a",
    ] {
        bind(src).unwrap_or_else(|e| panic!("{src}: {e}"));
    }
}
