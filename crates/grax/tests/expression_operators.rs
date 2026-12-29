//! What `+`, `-`, `*`, `/`, `%`, unary minus, `NOT`, `AND`, `OR`, `IN`, `IS NOT NULL`, `ENDS WITH`,
//! `CONTAINS` and the label test answer, across value types, `NULL` and numeric limits. Precedence is
//! `spec/query-language.md` 3.1; the float cases are IEEE-754 `binary64` (`spec/value-semantics.md`);
//! apart from the wrong-type rule below, the expected values follow openCypher.
//!
//! Arithmetic, `NOT`, the string tests and the label test answer `NULL` when given `NULL`; `AND`,
//! `OR` and `IN` are three-valued, and `IS NOT NULL` is never `NULL`. That arithmetic, `NOT` and the
//! string tests answer `NULL` for a value of the wrong type is Grax's rule for a statement that only
//! reads, which every statement in the operator table is. The text a float takes when `+` joins it
//! to a string is Grax's rule too (`spec/query-language.md` 5.10).
//!
//! Left out: integer overflow and integer division or remainder by zero, whose answer depends on
//! whether the statement writes.

use std::collections::HashMap;

use grax::{params, Database, ResultCell, Value};
use grax_core::ErrorCode;
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};

fn with_db(test: impl FnOnce(&Database)) {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("expression-operators").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    test(owned.handle());
    owned.close().unwrap();
}

fn parameters() -> HashMap<String, Value> {
    params! {
        "nan" => Value::Float(f64::NAN),
        "inf" => Value::Float(f64::INFINITY),
        "bytes" => Value::Bytes(vec![1]),
        "map" => Value::Map(Default::default()),
        "text" => Value::Str("abc".to_owned()),
        "rows" => Value::Map([
            ("a", int(1)),
            ("nested", list(vec![list(vec![int(1)])])),
            ("sub", Value::Map([("b".to_owned(), list(vec![int(1), int(2)]))].into())),
            ("two", list(vec![int(1), int(2)])),
            ("three", list(vec![int(3)])),
            ("t", Value::Str("x".to_owned())),
            ("gap", list(vec![Value::Null, int(2)])),
        ]
        .map(|(k, v)| (k.to_owned(), v))
        .into()),
    }
}

fn int(value: i64) -> Value {
    Value::Int(value)
}

fn float(value: f64) -> Value {
    Value::Float(value)
}

fn list(items: Vec<Value>) -> Value {
    Value::List(items)
}

const TRUE: Value = Value::Bool(true);
const FALSE: Value = Value::Bool(false);
const NULL: Value = Value::Null;

#[test]
fn operators_answer_across_types_null_and_limits() {
    let table: &[(&str, Value)] = &[
        // Subtraction.
        ("10 - 3", int(7)),
        ("3 - 10", int(-7)),
        ("10 - 3 - 2", int(5)),
        ("5.5 - 2.0", float(3.5)),
        ("5 - 2.5", float(2.5)),
        ("2.5 - 5", float(-2.5)),
        ("null - 1", NULL),
        ("1 - null", NULL),
        ("'a' - 1", NULL),
        ("true - 1", NULL),
        ("[1, 2] - 1", NULL),
        ("$map - 1", NULL),
        ("$bytes - 1", NULL),
        ("9223372036854775807 - 1", int(i64::MAX - 1)),
        ("-9223372036854775807 - 1", int(i64::MIN)),
        ("9007199254740993 - 1", int(9_007_199_254_740_992)),
        ("-1e308 - 1e308", float(f64::NEG_INFINITY)),
        ("$inf - $inf", float(f64::NAN)),
        // Multiplication.
        ("6 * 7", int(42)),
        ("-6 * 7", int(-42)),
        ("1.5 * 2.0", float(3.0)),
        ("3 * 0.5", float(1.5)),
        ("0.5 * 3", float(1.5)),
        ("null * 2", NULL),
        ("'a' * 2", NULL),
        ("2 * false", NULL),
        ("3037000499 * 3037000499", int(9_223_372_030_926_249_001)),
        ("9223372036854775807 * 1", int(i64::MAX)),
        ("1e308 * 10", float(f64::INFINITY)),
        ("$nan * 0", float(f64::NAN)),
        // Division: integers truncate toward zero.
        ("7 / 2", int(3)),
        ("-7 / 2", int(-3)),
        ("7 / -2", int(-3)),
        ("12 / 3 / 2", int(2)),
        ("0 / 5", int(0)),
        ("7.0 / 2.0", float(3.5)),
        ("7 / 2.0", float(3.5)),
        ("7.0 / 2", float(3.5)),
        ("null / 2", NULL),
        ("2 / null", NULL),
        ("'6' / 2", NULL),
        ("(-9223372036854775807 - 1) / 1", int(i64::MIN)),
        ("1.0 / 0.0", float(f64::INFINITY)),
        ("-1.0 / 0.0", float(f64::NEG_INFINITY)),
        ("1 / -0.0", float(f64::NEG_INFINITY)),
        ("1.0 / 0", float(f64::INFINITY)),
        ("0.0 / 0.0", float(f64::NAN)),
        // Remainder: the sign of the dividend.
        ("7 % 3", int(1)),
        ("-7 % 3", int(-1)),
        ("7 % -3", int(1)),
        ("6 % 3", int(0)),
        ("7.5 % 2.0", float(1.5)),
        ("-7.5 % 2", float(-1.5)),
        ("7 % 2.5", float(2.0)),
        ("null % 2", NULL),
        ("'a' % 2", NULL),
        ("(-9223372036854775807 - 1) % 2", int(0)),
        ("1.0 % 0.0", float(f64::NAN)),
        // Unary minus.
        ("-(5)", int(-5)),
        ("- -5", int(5)),
        ("-(2.5)", float(-2.5)),
        ("-(0.0)", float(-0.0)),
        ("-$inf", float(f64::NEG_INFINITY)),
        ("-9223372036854775807", int(-i64::MAX)),
        ("-(-9223372036854775807)", int(i64::MAX)),
        ("-null", NULL),
        ("-'a'", NULL),
        ("-true", NULL),
        ("-[1]", NULL),
        ("-2 * 3 + 1", int(-5)),
        // Precedence between the arithmetic levels.
        ("12 / 4 * 3 - 2 * 4", int(1)),
        ("12 / 4 * (3 - 2 * 4)", int(-15)),
        ("2 + 7 % 3 * 2", int(4)),
        // NOT.
        ("NOT true", FALSE),
        ("NOT false", TRUE),
        ("NOT null", NULL),
        ("NOT NOT true", TRUE),
        ("NOT NOT null", NULL),
        ("NOT 1", NULL),
        ("NOT 'true'", NULL),
        ("NOT []", NULL),
        ("NOT 1 = 2", TRUE),
        ("NOT false AND false", FALSE),
        // AND.
        ("true AND true", TRUE),
        ("true AND false", FALSE),
        ("false AND true", FALSE),
        ("false AND false", FALSE),
        ("true AND null", NULL),
        ("null AND true", NULL),
        ("false AND null", FALSE),
        ("null AND false", FALSE),
        ("null AND null", NULL),
        // OR.
        ("false OR false", FALSE),
        ("true OR false", TRUE),
        ("false OR true", TRUE),
        ("true OR true", TRUE),
        ("true OR null", TRUE),
        ("null OR true", TRUE),
        ("false OR null", NULL),
        ("null OR false", NULL),
        ("null OR null", NULL),
        // IN.
        ("1 IN [1, null]", TRUE),
        ("2 IN [1, null]", NULL),
        ("2 IN [1]", FALSE),
        ("null IN [1]", NULL),
        ("null IN []", FALSE),
        ("1 IN null", NULL),
        // IS NOT NULL.
        ("1 IS NOT NULL", TRUE),
        ("null IS NOT NULL", FALSE),
        // ENDS WITH.
        ("'abc' ENDS WITH 'bc'", TRUE),
        ("'abc' ENDS WITH 'abc'", TRUE),
        ("'abc' ENDS WITH 'ab'", FALSE),
        ("'abc' ENDS WITH 'b'", FALSE),
        ("'abc' ENDS WITH 'BC'", FALSE),
        ("'bc' ENDS WITH 'abc'", FALSE),
        ("'abc' ENDS WITH ''", TRUE),
        ("'' ENDS WITH 'a'", FALSE),
        ("'naïve' ENDS WITH 'ïve'", TRUE),
        ("$text ENDS WITH 'c'", TRUE),
        ("null ENDS WITH 'a'", NULL),
        ("'a' ENDS WITH null", NULL),
        ("12 ENDS WITH '2'", NULL),
        ("'12' ENDS WITH 2", NULL),
        ("['a'] ENDS WITH 'a'", NULL),
        // CONTAINS.
        ("'abc' CONTAINS 'b'", TRUE),
        ("'abc' CONTAINS 'bc'", TRUE),
        ("'abc' CONTAINS 'abc'", TRUE),
        ("'abc' CONTAINS 'ac'", FALSE),
        ("'abc' CONTAINS 'B'", FALSE),
        ("'b' CONTAINS 'abc'", FALSE),
        ("'abc' CONTAINS ''", TRUE),
        ("'' CONTAINS ''", TRUE),
        ("'naïve' CONTAINS 'ï'", TRUE),
        ("null CONTAINS 'a'", NULL),
        ("'a' CONTAINS null", NULL),
        ("true CONTAINS 'r'", NULL),
        ("['a'] CONTAINS 'a'", NULL),
        ("NOT 'abc' CONTAINS 'z'", TRUE),
        // The label test of NULL.
        ("null:P", NULL),
    ];

    with_db(|db| {
        let mut wrong = Vec::new();
        for (expression, expected) in table {
            let statement = format!("RETURN {expression}");
            // `Debug` separates `Int` from `Float` and `-0.0` from `0.0`, and matches `NaN`.
            let expected = format!("{:?}", [[ResultCell::Value(expected.clone())]]);
            let actual = match db.session().run(&statement, parameters()) {
                Ok(result) => format!("{:?}", result.rows),
                Err(error) => format!("error: {error}"),
            };
            if actual != expected {
                wrong.push(format!("{expression}: expected {expected}, got {actual}"));
            }
        }
        assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    });
}

/// A list that is held already is compared, and copied into another list, from where it is.
#[test]
fn in_and_list_literals_read_held_values_as_computed_ones() {
    with_db(|db| {
        let run = |statement: &str| {
            db.session().run(statement, parameters()).expect("write");
        };
        let ints = |xs: &[i64]| Value::List(xs.iter().copied().map(int).collect());
        run("CREATE (:Held {list: [1, null], pair: [1, 2], payload: $rows})");
        for (statement, expected) in [
            // The right side: a stored property, a variable, a map member and a computed list.
            ("MATCH (n:Held) RETURN 1 IN n.list", TRUE),
            ("MATCH (n:Held) RETURN 2 IN n.list", NULL),
            ("MATCH (n:Held) RETURN 3 IN n.pair", FALSE),
            // A member of a stored map.
            ("MATCH (n:Held) RETURN 2 IN n.payload.two", TRUE),
            (
                "MATCH (n:Held) RETURN [n.payload.a, n.payload.no] = [1, null]",
                NULL,
            ),
            (
                "MATCH (n:Held) WITH n UNWIND [n.payload.two] AS y RETURN y = [1, 2]",
                TRUE,
            ),
            (
                "MATCH (n:Held) WITH n, [[1, 2]] AS x RETURN n.pair IN x",
                TRUE,
            ),
            (
                "MATCH (n:Held) WITH n, [[1, 3]] AS x RETURN n.pair IN x",
                FALSE,
            ),
            ("UNWIND [$rows] AS m RETURN [1.0] IN m.nested", TRUE),
            ("UNWIND [$rows] AS m RETURN [1] IN m.missing", NULL),
            // A match after a null is still found.
            ("UNWIND [$rows] AS m RETURN 2 IN m.gap", TRUE),
            ("WITH 1 AS x RETURN 1 IN x", FALSE),
            // Items of a list literal and of an unwound one.
            ("WITH [1] AS x RETURN [x, x] = [[1], [1.0]]", TRUE),
            (
                "WITH [1] AS x UNWIND [x, x] AS y WITH x, collect(y) AS ys RETURN ys = [x, x]",
                TRUE,
            ),
            ("UNWIND [$rows] AS m RETURN [m.a, m.b] = [1, null]", NULL),
            ("UNWIND [$rows] AS m RETURN [m.a, 'x'] = [1, 'x']", TRUE),
            ("UNWIND [$rows] AS m RETURN [m.sub.b] = [[1, 2]]", TRUE),
        ] {
            let rows = db
                .session()
                .run(statement, parameters())
                .expect(statement)
                .rows;
            let ResultCell::Value(got) = &rows[0][0] else {
                panic!("{statement}: {rows:?}");
            };
            assert_eq!(format!("{got:?}"), format!("{expected:?}"), "{statement}");
        }
        // What is stored from a map or a list is what was there.
        run("MATCH (n:Held) WITH n, $rows AS m SET n.pair = m.two, n.text = m.t");
        run("UNWIND [$rows] AS m CREATE (:Made {list: m.three, both: [m.three, m.three]})");
        assert_values(db, "MATCH (n:Held) RETURN n.pair", &[ints(&[1, 2])]);
        assert_values(
            db,
            "MATCH (n:Held) RETURN n.text",
            &[Value::Str("x".into())],
        );
        assert_values(db, "MATCH (n:Made) RETURN n.list", &[ints(&[3])]);
        let both = Value::List(vec![ints(&[3]), ints(&[3])]);
        assert_values(db, "MATCH (n:Made) RETURN n.both", &[both]);
    });
}

/// The `tag` of every node `a` that `filter` keeps, sorted.
fn names(db: &Database, filter: &str) -> Vec<String> {
    let statement = format!("MATCH (a) WHERE {filter} RETURN a.tag");
    let mut names: Vec<String> = db
        .session()
        .run(&statement, params! {})
        .expect(&statement)
        .rows
        .iter()
        .map(|row| match &row[0] {
            ResultCell::Value(Value::Str(tag)) => tag.clone(),
            other => panic!("{statement}: {other:?}"),
        })
        .collect();
    names.sort();
    names
}

#[test]
fn filters_on_stored_nodes_keep_exactly_the_rows_that_are_true() {
    let table: &[(&str, &[&str])] = &[
        // The label test.
        ("a:P", &["p", "pq"]),
        ("a:Q", &["pq", "q"]),
        ("a:P:Q", &["pq"]),
        ("a:Q:P", &["pq"]),
        ("a:P:P", &["p", "pq"]),
        ("a:p", &[]),
        ("a:Missing", &[]),
        ("a:P:Missing", &[]),
        ("NOT a:P", &["bare", "q"]),
        ("NOT a:Missing", &["bare", "p", "pq", "q"]),
        ("a:P AND NOT a:Q", &["p"]),
        ("a:P OR a:Q", &["p", "pq", "q"]),
        // String tests and arithmetic on stored properties; `bare` has neither `s` nor `n`.
        ("a.s ENDS WITH 'na'", &["p"]),
        ("NOT a.s ENDS WITH 'na'", &["pq", "q"]),
        ("a.s CONTAINS 'an'", &["p", "pq"]),
        ("NOT a.s CONTAINS 'an'", &["q"]),
        ("a.n - 1 = 1", &["q"]),
        ("a.n * 2 = 6", &["pq"]),
        ("a.n / 2 = 1", &["pq", "q"]),
        ("a.n % 2 = 1", &["p", "pq"]),
        ("-a.n = -2", &["q"]),
        // An entity is the wrong type for every one of these operators.
        ("(NOT a) IS NULL", &["bare", "p", "pq", "q"]),
        ("(a CONTAINS 'p') IS NULL", &["bare", "p", "pq", "q"]),
        ("(a ENDS WITH 'p') IS NULL", &["bare", "p", "pq", "q"]),
        ("(a - 1) IS NULL", &["bare", "p", "pq", "q"]),
        ("(-a) IS NULL", &["bare", "p", "pq", "q"]),
    ];

    with_db(|db| {
        db.session()
            .run(
                "CREATE (:P {tag: 'p', s: 'banana', n: 1}), (:Q {tag: 'q', s: 'cherry', n: 2}), \
                 (:P:Q {tag: 'pq', s: 'mango', n: 3}), ({tag: 'bare'})",
                params! {},
            )
            .expect("seed");
        let mut wrong = Vec::new();
        for (filter, expected) in table {
            let actual = names(db, filter);
            if actual != *expected {
                wrong.push(format!("{filter}: expected {expected:?}, got {actual:?}"));
            }
        }
        assert!(wrong.is_empty(), "{}", wrong.join("\n"));

        // The label test as a returned value: `false`, not `NULL`, for a node without the label.
        let mut answers: Vec<String> = db
            .session()
            .run("MATCH (a) RETURN a.tag, a:P", params! {})
            .expect("label test")
            .rows
            .iter()
            .map(|row| format!("{row:?}"))
            .collect();
        answers.sort();
        let mut expected =
            [("p", TRUE), ("q", FALSE), ("pq", TRUE), ("bare", FALSE)].map(|(tag, has_label)| {
                let tag = Value::Str(tag.to_owned());
                format!(
                    "{:?}",
                    [ResultCell::Value(tag), ResultCell::Value(has_label)]
                )
            });
        expected.sort();
        assert_eq!(answers, expected);
    });
}

/// The rows of `statement`, or the code of the error it fails with.
fn outcome(db: &Database, statement: &str) -> Result<Vec<Vec<ResultCell>>, ErrorCode> {
    match db.session().run(statement, params! {}) {
        Ok(result) => Ok(result.rows),
        Err(error) => Err(error.code()),
    }
}

fn values(db: &Database, statement: &str) -> Vec<Value> {
    outcome(db, statement)
        .unwrap_or_else(|code| panic!("{statement}: {code:?}"))
        .into_iter()
        .map(|row| match row.into_iter().next() {
            Some(ResultCell::Value(value)) => value,
            other => panic!("{statement}: {other:?}"),
        })
        .collect()
}

fn assert_values(db: &Database, statement: &str, expected: &[Value]) {
    let actual = values(db, statement);
    assert_eq!(
        format!("{actual:?}"),
        format!("{expected:?}"),
        "{statement}"
    );
}

/// One `KNOWS` and one `LIKES` relationship.
fn seed_relationships(db: &Database) {
    db.session()
        .run(
            "CREATE (:P)-[:KNOWS]->(:P), (:P)-[:LIKES]->(:P)",
            params! {},
        )
        .expect("seed");
}

#[test]
fn a_label_test_on_a_relationship_asks_for_its_type() {
    // The expression, its value on `KNOWS` and its value on `LIKES`.
    let table: &[(&str, Value, Value)] = &[
        ("r:KNOWS", TRUE, FALSE),
        ("NOT r:KNOWS", FALSE, TRUE),
        ("r:knows", FALSE, FALSE),
        ("r:Missing", FALSE, FALSE),
        ("NOT r:Missing", TRUE, TRUE),
        ("r:KNOWS:KNOWS", TRUE, FALSE),
        ("r:KNOWS:LIKES", FALSE, FALSE),
    ];
    with_db(|db| {
        seed_relationships(db);
        for (expression, knows, likes) in table {
            for (ty, expected) in [("KNOWS", knows), ("LIKES", likes)] {
                let returned = format!("MATCH ()-[r:{ty}]->() RETURN {expression}");
                assert_values(db, &returned, std::slice::from_ref(expected));
                let kept = format!("MATCH ()-[r:{ty}]->() WHERE {expression} RETURN 1");
                let rows = usize::from(matches!(expected, Value::Bool(true)));
                assert_eq!(values(db, &kept).len(), rows, "{kept}");
            }
        }
    });
}

#[test]
fn a_label_test_on_a_value_that_is_no_entity_fails_when_it_is_run() {
    with_db(|db| {
        for expression in ["$map:A", "$int:A", "coalesce(1):A"] {
            let error = db
                .session()
                .run(
                    &format!("RETURN {expression}"),
                    params! { "map" => Value::Map(Default::default()), "int" => int(1) },
                )
                .expect_err(expression);
            assert_eq!(error.code(), ErrorCode::TypeError, "{expression}");
        }
    });
}

/// Written against types that no statement before these had stored.
#[test]
fn a_label_test_sees_a_type_first_created_by_the_same_statement() {
    with_db(|db| {
        assert_values(db, "CREATE ()-[s:FIRST]->() RETURN s:FIRST", &[TRUE]);
        assert_values(
            db,
            "CREATE ()-[s:SECOND]->() WITH s WHERE s:SECOND RETURN 1",
            &[int(1)],
        );
        assert_values(
            db,
            "CREATE (a)-[s:THIRD]->() SET a.found = s:THIRD RETURN a.found",
            &[TRUE],
        );
    });
}

#[test]
fn a_writing_statement_filters_and_stores_by_relationship_type() {
    with_db(|db| {
        seed_relationships(db);
        outcome(db, "MATCH (a)-[r]->() SET a.knows = r:KNOWS").expect("set");
        assert_values(
            db,
            "MATCH (a)-[r]->() WHERE a.knows RETURN type(r)",
            &[Value::Str("KNOWS".to_owned())],
        );
        assert!(matches!(
            outcome(db, "MATCH (a)-[r]->() SET a.bad = coalesce(1):KNOWS"),
            Err(ErrorCode::TypeError)
        ));
        assert!(values(db, "MATCH (a) WHERE a.bad IS NOT NULL RETURN 1").is_empty());
        outcome(db, "MATCH ()-[r]->() WHERE r:KNOWS DELETE r").expect("delete");
        assert_values(
            db,
            "MATCH ()-[r]->() RETURN type(r)",
            &[Value::Str("LIKES".to_owned())],
        );
    });
}

#[test]
fn a_label_test_on_a_deleted_relationship_answers_as_on_a_deleted_node() {
    with_db(|db| {
        for tail in ["RETURN v:NAME", "WITH v RETURN v:NAME", "RETURN v:Missing"] {
            seed_relationships(db);
            let node = format!("MATCH (v:P) DETACH DELETE v {}", tail.replace("NAME", "P"));
            let relationship = format!(
                "MATCH ()-[v:KNOWS]->() DELETE v {}",
                tail.replace("NAME", "KNOWS")
            );
            let on_node = outcome(db, &node);
            assert!(
                matches!(on_node, Err(ErrorCode::NodeNotFound)),
                "{node}: {on_node:?}"
            );
            seed_relationships(db);
            let on_relationship = outcome(db, &relationship);
            assert!(
                matches!(on_relationship, Err(ErrorCode::EdgeNotFound)),
                "{relationship}: {on_relationship:?}"
            );
        }
    });
}

/// Floats beside the text each is written as when `+` joins it to a string: the value, a literal
/// expression that gives it, and the text.
fn joined_floats() -> Vec<(f64, &'static str, String)> {
    let zeros = |count| "0".repeat(count);
    vec![
        (1.0, "1.0", "1.0".into()),
        (-0.0, "-0.0", "-0.0".into()),
        (0.1, "0.1", "0.1".into()),
        (
            1.000_000_000_000_000_2,
            "1.0000000000000002",
            "1.0000000000000002".into(),
        ),
        (1e21, "1e21", "1000000000000000000000.0".into()),
        (1e300, "1e300", format!("1{}.0", zeros(300))),
        (5e-324, "5e-324", format!("0.{}5", zeros(323))),
        (f64::NAN, "0.0 / 0.0", "NaN".into()),
        (f64::INFINITY, "1.0 / 0.0", "Infinity".into()),
        (f64::NEG_INFINITY, "-1.0 / 0.0", "-Infinity".into()),
    ]
}

#[test]
fn a_float_joined_to_a_string_is_written_the_same_from_every_source() {
    with_db(|db| {
        let mut wrong = Vec::new();
        let mut check = |statement: &str, params: HashMap<String, Value>, text: &str| {
            let expected = format!(
                "{:?}",
                [[
                    ResultCell::Value(Value::Str(format!("a{text}"))),
                    ResultCell::Value(Value::Str(format!("{text}a"))),
                ]]
            );
            let actual = match db.session().run(statement, params) {
                Ok(result) => format!("{:?}", result.rows),
                Err(error) => format!("error: {error}"),
            };
            if actual != expected {
                wrong.push(format!("{statement}: expected {expected}, got {actual}"));
            }
        };
        for (case, (value, literal, text)) in joined_floats().into_iter().enumerate() {
            let case = case as i64;
            check(
                &format!("RETURN 'a' + ({literal}), ({literal}) + 'a'"),
                params! {},
                &text,
            );
            check(
                "RETURN 'a' + $v, $v + 'a'",
                params! { "v" => float(value) },
                &text,
            );
            db.session()
                .run(
                    "CREATE (:F {case: $case, v: $v})",
                    params! { "case" => int(case), "v" => float(value) },
                )
                .unwrap();
            check(
                "MATCH (n) WHERE n.case = $case RETURN 'a' + n.v, n.v + 'a'",
                params! { "case" => int(case) },
                &text,
            );
        }
        assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    });
}

#[test]
fn a_written_and_a_filtered_string_use_the_same_float_text() {
    with_db(|db| {
        let run = |statement: &str| db.session().run(statement, params! {}).unwrap().rows;
        run("CREATE (:F {v: 1.0})");
        let expect = |rows: Vec<Vec<ResultCell>>, value: Value| {
            assert_eq!(
                format!("{rows:?}"),
                format!("{:?}", [[ResultCell::Value(value)]])
            );
        };
        expect(
            run("MATCH (n) SET n.s = 'a' + n.v RETURN n.s"),
            Value::Str("a1.0".into()),
        );
        expect(
            run("MATCH (n) WHERE n.s = 'a' + 1.0 RETURN n.v"),
            float(1.0),
        );
    });
}

#[test]
fn plus_on_other_operands_is_unchanged() {
    let table: &[(&str, Value)] = &[
        ("'a' + 1", Value::Str("a1".into())),
        ("1 + 'a'", Value::Str("1a".into())),
        (
            "'a' + -9223372036854775807",
            Value::Str("a-9223372036854775807".into()),
        ),
        ("'a' + true", Value::Str("atrue".into())),
        ("false + 'a'", Value::Str("falsea".into())),
        ("'a' + 'b'", Value::Str("ab".into())),
        ("'a' + null", NULL),
        ("null + 'a'", NULL),
        ("'a' + [1.0]", NULL),
        ("1 + 1", int(2)),
        ("1 + 1.5", float(2.5)),
        ("1.0 + null", NULL),
    ];
    with_db(|db| {
        for (expression, expected) in table {
            let rows = db
                .session()
                .run(&format!("RETURN {expression}"), params! {})
                .unwrap()
                .rows;
            let expected = format!("{:?}", [[ResultCell::Value(expected.clone())]]);
            assert_eq!(format!("{rows:?}"), expected, "{expression}");
        }
    });
}
