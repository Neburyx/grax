//! Phase 4 slice 18a gate: the normalized-statement renderer + plan hash (ADR-038): literals are
//! redacted, and the plan hash is stable per plan but independent of literal values.

use grax_index::PropIndex;
use grax_query::{
    bind_statement, lower_physical, lower_statement, normalize, parse_statement, plan_hash,
    push_down_filters, select_seed_and_order,
};
use grax_storage::Database;
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};

#[test]
fn normalize_redacts_an_inline_pattern_property_literal() {
    let src = r#"MATCH (n:Person {ssn: "123-45-6789"}) RETURN n"#;
    let got = normalize(src);
    assert_eq!(got, r#"MATCH (n:Person {ssn: ?}) RETURN n"#);
    assert!(!got.contains("123-45-6789"));
}

#[test]
fn normalize_redacts_a_where_literal() {
    let src = "MATCH (n:Person) WHERE n.age > 42 RETURN n";
    let got = normalize(src);
    assert_eq!(got, "MATCH (n:Person) WHERE n.age > ? RETURN n");
}

#[test]
fn normalize_redacts_set_and_create_property_literals() {
    let src = r#"CREATE (n:Person {name: "Ada"}) SET n.age = 37"#;
    let got = normalize(src);
    assert_eq!(got, r#"CREATE (n:Person {name: ?}) SET n.age = ?"#);
}

#[test]
fn normalize_redacts_skip_and_limit_literals() {
    let src = "MATCH (n) RETURN n SKIP 5 LIMIT 10";
    let got = normalize(src);
    assert_eq!(got, "MATCH (n) RETURN n SKIP ? LIMIT ?");
}

#[test]
fn normalize_redacts_bool_and_null_literals() {
    let src = "CREATE (n {active: true, deleted_at: null})";
    let got = normalize(src);
    assert_eq!(got, "CREATE (n {active: ?, deleted_at: ?})");
}

#[test]
fn normalize_preserves_parameters_variables_and_keywords_verbatim() {
    let src = "MATCH (a:Person)-[:KNOWS]->(b:Person) WHERE b.name = $name RETURN a, b.name";
    let got = normalize(src);
    // No literal anywhere in this statement, so it must be byte-for-byte unchanged — proving the
    // redactor doesn't touch parameter names, variables, labels, or keywords.
    assert_eq!(got, src);
}

#[test]
fn normalize_never_leaks_a_string_literal_even_with_escaped_quotes() {
    let src = r#"CREATE (n {secret: "it's a \"secret\""})"#;
    let got = normalize(src);
    assert!(
        !got.contains("secret\""),
        "the literal's contents must not survive redaction"
    );
    assert_eq!(got, "CREATE (n {secret: ?})");
}

#[test]
fn normalize_on_unparseable_source_degrades_to_a_safe_placeholder_not_raw_text() {
    // An unterminated string literal: the lexer itself rejects this, but the fallback must never
    // fall through to logging the raw (potentially still-secret-bearing) source text.
    let src = r#"CREATE (n {secret: "unterminated"#;
    let got = normalize(src);
    assert_eq!(got, "<unparseable statement>");
    assert!(!got.contains("unterminated"));
}

/// Plan a statement all the way to a `PhysicalParsedStatement` for `plan_hash` testing.
fn plan_of(db: &Database, src: &str) -> grax_query::PhysicalParsedStatement {
    let parsed = parse_statement(src).expect("must parse");
    let catalog = db.catalog().unwrap();
    let bound = bind_statement(&parsed, &catalog).expect("must bind");
    let logical = lower_statement(&bound);
    let scopes: Vec<_> = match &bound.statement {
        grax_query::BoundStatement::Query(q) => {
            q.segments.iter().map(|s| s.scope.clone()).collect()
        }
        _ => Vec::new(),
    };
    let pushed = push_down_filters(logical, &scopes);
    let view = db.snapshot_read().unwrap();
    let stats = grax_storage::StoreGraphStats::new(&view);
    let index = PropIndex::new(&view);
    let carried: Vec<_> = match &bound.statement {
        grax_query::BoundStatement::Query(q) => {
            q.segments.iter().map(|s| s.carried.clone()).collect()
        }
        _ => Vec::new(),
    };
    let seeded =
        select_seed_and_order(pushed, &carried, &stats, &catalog, &index).expect("plan ok");
    lower_physical(seeded, &index)
}

#[test]
fn plan_hash_is_stable_for_the_identical_statement() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("hash-stable").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let physical = plan_of(db, "MATCH (n:Person) RETURN n");
    let doc = grax_query::render_plan(&physical);
    let h1 = plan_hash(&doc);
    let h2 = plan_hash(&plan_hash_doc(db, "MATCH (n:Person) RETURN n"));
    assert_eq!(h1, h2);
    drop(borrowed);
    owned.close().unwrap();
}

fn plan_hash_doc(db: &Database, src: &str) -> grax_query::PlanDocument {
    let physical = plan_of(db, src);
    grax_query::render_plan(&physical)
}

#[test]
fn plan_hash_differs_for_a_structurally_different_plan() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("hash-differs").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let h_match = plan_hash(&plan_hash_doc(db, "MATCH (n:Person) RETURN n"));
    let h_create = plan_hash(&plan_hash_doc(db, "CREATE (n:Person) RETURN n"));
    assert_ne!(h_match, h_create);
    drop(borrowed);
    owned.close().unwrap();
}

#[test]
fn plan_hash_is_the_same_regardless_of_which_literal_value_was_used() {
    // Two statements differing only in a literal's *value* (not its plan shape) hash identically —
    // the plan hash correlates by *shape*, matching the fact that literals are never part of the
    // plan document's args in a way that would make two otherwise-identical statements collide
    // differently just because of a secret's value. (If this ever changes, a plan hash could leak
    // information about a literal's value via hash correlation — worth pinning down explicitly.)
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("hash-value-independent").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let h1 = plan_hash(&plan_hash_doc(
        db,
        "MATCH (n:Person) WHERE n.age = 42 RETURN n",
    ));
    let h2 = plan_hash(&plan_hash_doc(
        db,
        "MATCH (n:Person) WHERE n.age = 99 RETURN n",
    ));
    assert_eq!(
        h1, h2,
        "plan hash must key off plan shape, not a residual filter's literal value"
    );
    drop(borrowed);
    owned.close().unwrap();
}
