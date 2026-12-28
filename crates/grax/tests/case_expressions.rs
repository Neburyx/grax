//! What `CASE` answers (`spec/query-language.md` 5.10): which branch is taken and which parts are
//! evaluated at all, in both forms, and the same expression wherever an expression may stand.
//!
//! That the simple form evaluates its operand once is not tested: an expression has no effect and
//! gives the same value each time on a row, so no statement can tell once from twice.

use std::time::{Duration, Instant};

use grax::{params, Database, IndexState, ResultCell, Value};
use grax_core::{CancellationToken, StatementOutcome};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};

fn with_db(test: impl FnOnce(&Database)) {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("case-expressions").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    test(owned.handle());
    owned.close().unwrap();
}

/// The rows of `statement`, or the error it fails with. `Debug` separates `Int` from `Float`.
fn answer(db: &Database, statement: &str) -> String {
    let parameters = params! { "nan" => Value::Float(f64::NAN), "one" => Value::Int(1) };
    match db.session().run(statement, parameters) {
        Ok(result) => format!("{:?}", result.rows),
        Err(error) => format!("error: {error}"),
    }
}

/// The rows of one column each holding `values`.
fn column(values: &[Value]) -> String {
    let rows: Vec<Vec<ResultCell>> = values
        .iter()
        .map(|value| vec![ResultCell::Value(value.clone())])
        .collect();
    format!("{rows:?}")
}

fn int(value: i64) -> Value {
    Value::Int(value)
}

fn text(value: &str) -> Value {
    Value::Str(value.to_owned())
}

const NULL: Value = Value::Null;

fn check(db: &Database, table: &[(&str, Value)]) {
    let mut wrong = Vec::new();
    for (statement, expected) in table {
        let expected = column(std::slice::from_ref(expected));
        let actual = answer(db, statement);
        if actual != expected {
            wrong.push(format!("{statement}: expected {expected}, got {actual}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[test]
fn the_first_branch_that_matches_is_taken() {
    with_db(|db| {
        check(
            db,
            &[
                ("RETURN CASE WHEN true THEN 1 WHEN true THEN 2 END", int(1)),
                (
                    "RETURN CASE WHEN false THEN 1 WHEN true THEN 2 ELSE 3 END",
                    int(2),
                ),
                ("RETURN CASE WHEN false THEN 1 ELSE 3 END", int(3)),
                ("RETURN CASE WHEN false THEN 1 END", NULL),
                ("RETURN CASE WHEN null THEN 1 ELSE 2 END", int(2)),
                ("RETURN CASE WHEN 'true' THEN 1 ELSE 2 END", int(2)),
                (
                    "RETURN CASE 2 WHEN 1 THEN 'a' WHEN 2 THEN 'b' END",
                    text("b"),
                ),
                ("RETURN CASE 3 WHEN 1 THEN 'a' END", NULL),
                ("RETURN CASE null WHEN null THEN 1 ELSE 2 END", int(2)),
                ("RETURN CASE 1 WHEN null THEN 1 ELSE 2 END", int(2)),
                ("RETURN CASE 1 WHEN 1.0 THEN 1 ELSE 2 END", int(1)),
                ("RETURN CASE $nan WHEN $nan THEN 1 ELSE 2 END", int(2)),
                ("RETURN CASE '1' WHEN 1 THEN 1 ELSE 2 END", int(2)),
                ("RETURN CASE [1] WHEN 1 THEN 1 WHEN [1] THEN 2 END", int(2)),
                ("RETURN CASE WHEN true THEN 'a' ELSE 2 END", text("a")),
                (
                    "RETURN CASE WHEN false THEN 'a' ELSE 2.5 END",
                    Value::Float(2.5),
                ),
                ("RETURN CASE $one WHEN 1 THEN $one + 1 END", int(2)),
            ],
        );
        assert!(answer(db, "RETURN CASE WHEN false THEN $absent END").starts_with("error"));
    });
}

#[test]
fn only_the_branch_taken_is_evaluated() {
    with_db(|db| {
        // In a statement that writes, dividing by zero fails.
        let write = |value: &str| format!("CREATE (n:T {{v: {value}}}) RETURN n.v");
        let failure = answer(db, &write("1 / 0"));
        assert!(failure.starts_with("error"), "{failure}");
        let unreached = [
            "CASE WHEN false THEN 1 / 0 ELSE 1 END",
            "CASE WHEN true THEN 1 WHEN 1 / 0 = 1 THEN 2 END",
            "CASE WHEN true THEN 1 ELSE 1 / 0 END",
            "CASE 1 WHEN 1 THEN 1 WHEN 1 / 0 THEN 2 END",
            "CASE 2 WHEN 1 THEN 1 / 0 ELSE 1 END",
        ];
        for value in unreached {
            assert_eq!(answer(db, &write(value)), column(&[int(1)]), "{value}");
        }
        let reached = [
            "CASE WHEN true THEN 1 / 0 END",
            "CASE WHEN 1 / 0 = 1 THEN 1 END",
            "CASE WHEN false THEN 1 ELSE 1 / 0 END",
            "CASE 1 / 0 WHEN 1 THEN 1 END",
            "CASE 1 WHEN 1 / 0 THEN 1 END",
        ];
        for value in reached {
            assert_eq!(answer(db, &write(value)), failure, "{value}");
        }
    });
}

#[test]
fn a_predicate_of_another_type_fails_where_a_writing_statement_fails() {
    const CASE: &str = "CASE WHEN 1 THEN 2 ELSE 3 END";
    with_db(|db| {
        let stored = || answer(db, "MATCH (n:T) RETURN count(n)");
        for tail in [
            format!("WITH {CASE} AS v RETURN v"),
            format!("WITH sum({CASE}) AS v RETURN v"),
            format!("WITH 1 AS v ORDER BY {CASE} RETURN v"),
        ] {
            let got = answer(db, &format!("CREATE (:T) {tail}"));
            assert!(
                got.ends_with("a value of the wrong type for CASE WHEN"),
                "{tail}: {got}"
            );
            assert_eq!(stored(), column(&[int(0)]), "{tail}");
        }
        // In a `WHERE` and in a last `RETURN` it does not match.
        assert_eq!(
            answer(
                db,
                &format!("CREATE (:T) WITH 1 AS v WHERE {CASE} = 3 RETURN v")
            ),
            column(&[int(1)])
        );
        assert_eq!(
            answer(db, &format!("CREATE (:T) RETURN {CASE}")),
            column(&[int(3)])
        );
        assert_eq!(stored(), column(&[int(2)]));
    });
}

#[test]
fn order_by_takes_only_the_same_case_as_a_column() {
    const CASE: &str = "CASE x WHEN 1 THEN 'b' ELSE 'c' END";
    with_db(|db| {
        // With an aggregate, a key has to be one of the columns.
        let ordered = |key: &str| {
            answer(
                db,
                &format!("UNWIND [2, 1] AS x RETURN {CASE}, count(*) ORDER BY {key}"),
            )
        };
        let rows = r#"[[Value(Str("b")), Value(Int(1))], [Value(Str("c")), Value(Int(1))]]"#;
        assert_eq!(ordered(CASE), rows);
        for other in [
            "CASE x + 1 WHEN 1 THEN 'b' ELSE 'c' END",
            "CASE x WHEN 2 THEN 'b' ELSE 'c' END",
            "CASE x WHEN 1 THEN 'd' ELSE 'c' END",
            "CASE x WHEN 1 THEN 'b' ELSE 'd' END",
            "CASE x WHEN 1 THEN 'b' END",
            "CASE WHEN x THEN 'b' ELSE 'c' END",
        ] {
            let got = ordered(other);
            assert!(got.starts_with("error"), "{other}: {got}");
        }
        let simple = "CASE x WHEN 1 THEN 2 END";
        let searched = "CASE WHEN x THEN 1 ELSE 2 END";
        for (returned, key) in [(simple, searched), (searched, simple)] {
            let got = answer(
                db,
                &format!("UNWIND [true] AS x RETURN {returned}, count(*) ORDER BY {key}"),
            );
            assert!(got.starts_with("error"), "{returned} / {key}: {got}");
        }
    });
}

#[test]
fn the_words_are_names_where_no_case_can_be() {
    with_db(|db| {
        answer(db, "CREATE (:case {case: 'ab', end: 1})");
        check(
            db,
            &[
                ("WITH 5 AS case RETURN case", int(5)),
                ("WITH 5 AS case RETURN case - 1", int(4)),
                ("WITH 5 AS case RETURN case * 2", int(10)),
                ("WITH 5 AS case RETURN case IN [5]", Value::Bool(true)),
                ("WITH 5 AS case RETURN case IS NULL", Value::Bool(false)),
                (
                    "WITH 'ab' AS case RETURN case CONTAINS 'b'",
                    Value::Bool(true),
                ),
                (
                    "WITH 'ab' AS case RETURN case STARTS WITH 'a'",
                    Value::Bool(true),
                ),
                ("MATCH (case:case) RETURN case.case", text("ab")),
                ("MATCH (case) RETURN case:case", Value::Bool(true)),
                ("MATCH (n:case) RETURN n.end AS end", int(1)),
                ("WITH 1 AS end RETURN CASE WHEN true THEN end END", int(1)),
                (
                    "WITH 1 AS then RETURN CASE WHEN then = 1 THEN then END",
                    int(1),
                ),
                ("WITH 1 AS end RETURN CASE end WHEN 1 THEN 2 END", int(2)),
                (
                    "WITH 1 AS when RETURN CASE (when) WHEN 1 THEN 2 END",
                    int(2),
                ),
                (
                    "WITH 1 AS case RETURN CASE (case) WHEN 1 THEN (case) END",
                    int(1),
                ),
                (
                    "WITH false AS x RETURN CASE NOT x WHEN true THEN 2 END",
                    int(2),
                ),
                ("RETURN CASE (-1) WHEN -1 THEN 2 END", int(2)),
                ("RETURN CASE 'a' WHEN 'a' THEN 2 END", int(2)),
            ],
        );
        assert_eq!(
            answer(db, "UNWIND [1, 2] AS case RETURN case ORDER BY case DESC"),
            column(&[int(2), int(1)])
        );
    });
}

/// An index is built after `CREATE INDEX` returns; a statement planned before then scans.
fn wait_for_indexes(db: &Database) {
    let started = Instant::now();
    while db
        .indexes()
        .expect("indexes")
        .value()
        .iter()
        .any(|index| index.state != IndexState::Online)
    {
        assert!(started.elapsed() < Duration::from_secs(60), "index build");
        std::thread::sleep(Duration::from_millis(5));
    }
}

fn seeks(db: &Database, statement: &str) -> bool {
    let mut write = db.begin_write().unwrap();
    let outcome = write
        .run_statement_controlled(
            &format!("EXPLAIN {statement}"),
            params! { "one" => Value::Int(1) },
            &CancellationToken::new(),
            None,
        )
        .unwrap();
    let StatementOutcome::Plan { plan } = outcome else {
        panic!("expected a plan for {statement}");
    };
    format!("{plan:?}").contains("IndexSeekScan")
}

#[test]
fn a_comparison_with_a_case_answers_alike_with_an_index() {
    with_db(|db| {
        answer(db, "UNWIND [1, 2, 3] AS v CREATE (:P {p: v, q: v - 1})");
        // The filter, and whether it looks a value up: only a literal or a parameter is ever sought,
        // so never the value of a `CASE`, though the rest of a condition may hold one.
        let filters = [
            ("n.p = CASE WHEN true THEN 2 END", false),
            ("CASE $one WHEN 1 THEN 2 END = n.p", false),
            ("n.p = CASE WHEN false THEN 2 END", false),
            ("n.p = CASE n.q WHEN 1 THEN 2 ELSE 3 END", false),
            ("CASE WHEN n.q = 0 THEN 1 ELSE n.q END = n.p", false),
            ("n.p = 2 AND n.q = CASE WHEN true THEN 1 END", true),
            ("n.p = 3 AND CASE n.q WHEN 2 THEN true END", true),
        ];
        let statement =
            |filter: &str| format!("MATCH (n:P) WHERE {filter} RETURN n.p ORDER BY n.p");
        let without: Vec<String> = filters
            .iter()
            .map(|(filter, _)| answer(db, &statement(filter)))
            .collect();
        db.session()
            .run_statement_controlled(
                "CREATE INDEX ON :P(p)",
                params! {},
                &CancellationToken::new(),
                None,
            )
            .expect("create the index");
        wait_for_indexes(db);
        assert_eq!(db.indexes().expect("indexes").value().len(), 1);
        for ((filter, seek), without) in filters.iter().zip(&without) {
            assert_eq!(&answer(db, &statement(filter)), without, "{filter}");
            assert_eq!(seeks(db, &statement(filter)), *seek, "{filter}");
        }
        assert_eq!(
            without,
            [
                column(&[int(2)]),
                column(&[int(2)]),
                column(&[]),
                column(&[int(2), int(3)]),
                column(&[int(1)]),
                column(&[int(2)]),
                column(&[int(3)]),
            ]
        );
    });
}

#[test]
fn counting_a_case_leaves_its_nulls_out() {
    with_db(|db| {
        answer(db, "UNWIND [1, 2, 3] AS v CREATE (:C {v: v})");
        check(
            db,
            &[
                ("MATCH (n:C) RETURN count(n)", int(3)),
                (
                    "MATCH (n:C) RETURN count(CASE WHEN n.v > 1 THEN n END)",
                    int(2),
                ),
                (
                    "MATCH (n:C) RETURN count(CASE n.v WHEN 1 THEN 1 END)",
                    int(1),
                ),
            ],
        );
    });
}

/// A name that stands in one part of a `CASE` and nowhere else is found in each of the parts.
#[test]
fn a_name_in_one_part_of_a_case_is_read() {
    // `@` is the part under test, which is 1; the answer is then as given.
    let parts = [
        ("CASE @ WHEN 1 THEN 10 ELSE 20 END", 10),
        ("CASE 1 WHEN @ THEN 10 ELSE 20 END", 10),
        ("CASE 1 WHEN 1 THEN @ ELSE 20 END", 1),
        ("CASE 1 WHEN 2 THEN 10 ELSE @ END", 1),
    ];
    with_db(|db| {
        answer(db, "CREATE (:A {v: 0})-[:R]->(:B {v: 1})");
        for (case, expected) in parts {
            let with = |name: &str| case.replace('@', name);
            check(
                db,
                &[
                    (
                        &format!("MATCH (b:B) RETURN {}", with("b.v")),
                        int(expected),
                    ),
                    (&format!("RETURN {}", with("$one")), int(expected)),
                    // A filter may not move to before the pattern binds what it reads.
                    (
                        &format!(
                            "MATCH (a:A)-[:R]->(b:B) WHERE {} = {expected} RETURN a.v",
                            with("b.v")
                        ),
                        int(0),
                    ),
                    (
                        &format!("MATCH (b:B) WITH b.v AS y RETURN DISTINCT {}", with("y")),
                        int(expected),
                    ),
                ],
            );
            for name in ["nope", "$absent"] {
                let got = answer(db, &format!("RETURN {}", with(name)));
                assert!(got.starts_with("error"), "{case} with {name}: {got}");
            }
        }
        let unbound = answer(db, "RETURN CASE WHEN false THEN nope END");
        assert!(unbound.contains("nope"), "{unbound}");
    });
}

#[test]
fn a_case_groups_and_is_aggregated_but_holds_no_aggregate() {
    with_db(|db| {
        assert_eq!(
            answer(
                db,
                "UNWIND [1, 2, 3, 4] AS x \
                 RETURN CASE WHEN x > 2 THEN 'big' ELSE 'small' END AS size, \
                 sum(CASE WHEN x % 2 = 0 THEN x ELSE 0 END), \
                 collect(CASE x WHEN 1 THEN 'one' WHEN 3 THEN 'three' END) ORDER BY size"
            ),
            r#"[[Value(Str("big")), Value(Int(4)), List([Value(Str("three"))])], "#.to_owned()
                + r#"[Value(Str("small")), Value(Int(2)), List([Value(Str("one"))])]]"#
        );
        // As a column, it is refused as an aggregate inside any expression is, with no position.
        let refused = answer(db, "UNWIND [1] AS x RETURN coalesce(count(x), 0)");
        assert!(refused.starts_with("error"), "{refused}");
        for statement in [
            "UNWIND [1] AS x RETURN CASE WHEN count(x) > 0 THEN 1 END",
            "UNWIND [1] AS x RETURN CASE x WHEN 1 THEN sum(x) END",
            "UNWIND [1] AS x RETURN CASE x WHEN 1 THEN 1 ELSE max(x) END",
            "UNWIND [1] AS x RETURN CASE count(x) WHEN 1 THEN 2 END",
        ] {
            assert_eq!(answer(db, statement), refused, "{statement}");
        }
        // Where no aggregate may stand at all, the position is the call's.
        for (statement, aggregate) in [
            (
                "MATCH (n) WHERE CASE WHEN count(n) > 0 THEN true END RETURN n",
                "count(n)",
            ),
            (
                "MATCH (n) SET n.x = CASE n.x WHEN 1 THEN 1 ELSE max(n.x) END",
                "max(n.x)",
            ),
        ] {
            let start = statement.find(aggregate).unwrap();
            let at = format!("at {start}..{}", start + aggregate.len());
            let got = answer(db, statement);
            assert!(got.ends_with(&at), "{statement}: {got}");
        }
    });
}

/// As through `coalesce`, a node that came through a `CASE` and a `WITH` can be written to.
#[test]
fn a_node_taken_from_a_case_by_with_can_be_set() {
    with_db(|db| {
        answer(db, "CREATE (:S)");
        answer(
            db,
            "MATCH (n:S) WITH CASE WHEN true THEN n END AS m SET m.x = 1",
        );
        assert_eq!(answer(db, "MATCH (n:S) RETURN n.x"), column(&[int(1)]));
    });
}
