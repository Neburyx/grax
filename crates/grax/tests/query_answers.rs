//! What statements answer and store when a value cannot be computed, or a `CREATE` map reads
//! what is not there yet.

use grax::{params, Database, ErrorCode};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};

fn with_db(test: impl FnOnce(&Database)) {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("query-answers").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    test(owned.handle());
    owned.close().unwrap();
}

fn run(db: &Database, statement: &str) {
    db.session().run(statement, params! {}).expect(statement);
}

/// Every row of `statement`, each cell rendered, in sorted order.
fn rows(db: &Database, statement: &str) -> Vec<String> {
    let mut rows: Vec<String> = db
        .session()
        .run(statement, params! {})
        .expect(statement)
        .rows
        .iter()
        .map(|row| format!("{row:?}"))
        .collect();
    rows.sort();
    rows
}

fn count(db: &Database, statement: &str) -> usize {
    rows(db, statement).len()
}

fn refused(db: &Database, statement: &str) -> ErrorCode {
    match db.session().run(statement, params! {}) {
        Ok(result) => panic!("{statement}: answered {} rows", result.rows.len()),
        Err(error) => error.code(),
    }
}

const TWO_NODES: &str =
    "CREATE (:P {k: 1, c: 1, s: 'a'}), (:P {k: 2, c: 9223372036854775807, s: 'b'})";

#[test]
fn an_overflow_or_a_division_by_zero_in_a_write_changes_nothing() {
    with_db(|db| {
        run(db, TWO_NODES);
        let stored = "MATCH (n:P) RETURN n";
        let before = rows(db, stored);
        for statement in [
            "MATCH (n:P) SET n.c = n.c + 1",
            "MATCH (n:P) SET n.c = n.c * 9223372036854775807",
            "MATCH (n:P) SET n.c = -9223372036854775807 - n.c",
            "MATCH (n:P) SET n.c = n.c / 0",
            "MATCH (n:P) SET n.c = n.c % 0",
            "MATCH (n:P) SET n.d = -(-9223372036854775807 - 1)",
            "MATCH (n:P) SET n += {c: n.c / 0}",
            "MATCH (n:P) SET n = {c: n.c / 0}",
            "MATCH (n:P) WITH n, n.c + 1 AS v SET n.c = v",
            "MATCH (n:P) WITH n.k AS k, n, max(n.c / 0) AS v SET n.c = v",
            "MATCH (n:P) WITH n, sum(n.c) AS s, n.c / 0 AS v SET n.c = v",
            "MATCH (n:P) SET n.seen = 1 WITH n, n.c / 0 AS v SET n.c = v",
            "CREATE (:Q {v: 1 / 0})",
            "CREATE (:Q), (:Q)-[:R {v: 1 % 0}]->(:Q)",
        ] {
            assert_eq!(
                refused(db, statement),
                ErrorCode::ArithmeticOverflow,
                "{statement}"
            );
            assert_eq!(rows(db, stored), before, "{statement}");
            assert_eq!(count(db, "MATCH (n:Q) RETURN n"), 0, "{statement}");
        }
    });
}

#[test]
fn a_value_of_the_wrong_type_in_a_write_changes_nothing() {
    with_db(|db| {
        run(db, TWO_NODES);
        let stored = "MATCH (n:P) RETURN n";
        let before = rows(db, stored);
        for value in [
            "n.s - 1",
            "n.c + true",
            "-n.s",
            "NOT n.c",
            "n.c AND true",
            "n.c OR false",
            "n.s.length",
            "id(n.c)",
            "id(n, n)",
            "labels(n.c)",
            "type(n)",
            "keys(n.c)",
            "properties(n.c)",
        ] {
            let statement = format!("MATCH (n:P) SET n.c = {value}");
            assert_eq!(refused(db, &statement), ErrorCode::TypeError, "{statement}");
            assert_eq!(rows(db, stored), before, "{statement}");
        }
    });
}

#[test]
fn null_still_removes_and_reads_still_answer_null() {
    with_db(|db| {
        run(db, "CREATE (:P {k: 1, c: 0, d: 5})");
        run(db, "MATCH (n:P) SET n.d = n.missing + 1");
        assert_eq!(count(db, "MATCH (n:P) WHERE n.d IS NULL RETURN n"), 1);
        assert_eq!(rows(db, "MATCH (n:P) RETURN 1 / n.c"), ["[Value(Null)]"]);
        for statement in [
            "MATCH (n:P) WHERE 1 / n.c IS NULL RETURN n",
            "MATCH (n:P) WITH n, 1 / n.c AS v WHERE v IS NULL RETURN n",
            "MATCH (n:P) WHERE 1 / n.c IS NULL SET n.seen = true RETURN n",
            "MATCH (n:P) SET n.seen = true RETURN 1 / n.c",
        ] {
            assert_eq!(count(db, statement), 1, "{statement}");
        }
        run(db, "MATCH (n:P) SET n.r = (-9223372036854775807 - 1) % -1");
        assert_eq!(count(db, "MATCH (n:P {r: 0}) RETURN n"), 1);
    });
}

#[test]
fn a_comparison_of_other_types_is_null_in_reads_and_writes() {
    with_db(|db| {
        run(db, "CREATE (:P {s: 'a', p: 1})");
        for test in [
            "1 < 'a'",
            "1 <= 'a'",
            "1 > 'a'",
            "1 >= 'a'",
            "n.s STARTS WITH 1",
            "n.s ENDS WITH 1",
            "1 CONTAINS n.s",
        ] {
            let read = format!("MATCH (n:P) RETURN {test}");
            assert_eq!(rows(db, &read), ["[Value(Null)]"], "{read}");
            run(db, "MATCH (n:P) SET n.p = 1");
            run(db, &format!("MATCH (n:P) SET n.p = {test}"));
            assert_eq!(
                rows(db, "MATCH (n:P) RETURN n.p"),
                ["[Value(Null)]"],
                "{test}"
            );
        }
    });
}

#[test]
fn delete_of_a_value_that_cannot_be_computed_is_an_error() {
    with_db(|db| {
        run(db, "CREATE (:P {s: 'a'})");
        let nodes = "MATCH (n) RETURN n";
        let before = rows(db, nodes);
        assert_eq!(
            refused(db, "MATCH (n:P) DETACH DELETE 1 / 0"),
            ErrorCode::ArithmeticOverflow
        );
        assert_eq!(
            refused(db, "MATCH (n:P) DELETE n.s.length"),
            ErrorCode::TypeError
        );
        run(db, "MATCH (n:P) DELETE null");
        run(db, "MATCH (n:P) DELETE n.missing");
        assert_eq!(rows(db, nodes), before);
    });
}

#[test]
fn a_create_map_cannot_read_what_the_same_clause_creates() {
    with_db(|db| {
        run(db, "CREATE (:P {k: 1, y: 5})");
        let nodes = "MATCH (n) RETURN n";
        let before = rows(db, nodes);
        for statement in [
            "CREATE (a:P {x: a.y})",
            "CREATE (a:P)-[r:R {w: 2}]->(b:Q {v: r.w})",
            "CREATE (a:P {x: b.y}), (b:Q {y: 1})",
            "CREATE (a:P {y: 1}), (b:Q {v: a.y})",
            "CREATE (a:P)-[r:R {w: r.w}]->(:Q)",
            "MATCH (m:P) CREATE (m)-[r:R {w: 2}]->(:Q {v: [r.w]})",
        ] {
            assert_eq!(
                refused(db, statement),
                ErrorCode::UndefinedVariable,
                "{statement}"
            );
            assert_eq!(rows(db, nodes), before, "{statement}");
        }
        run(db, "MATCH (m:P) CREATE (:Q {v: m.y})");
        run(db, "CREATE (a:A {y: 7}) CREATE (:Q {v: a.y})");
        assert_eq!(count(db, "MATCH (n:Q {v: 5}) RETURN n"), 1);
        assert_eq!(count(db, "MATCH (n:Q {v: 7}) RETURN n"), 1);
    });
}
