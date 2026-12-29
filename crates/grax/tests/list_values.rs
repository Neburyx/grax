//! What `+` answers when a side is a list, and `size()` of a list
//! (`spec/query-language.md` 5.10).

use grax::{params, Database, ResultCell, Value};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};

fn with_db(test: impl FnOnce(&Database)) {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("list-values").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    test(owned.handle());
    owned.close().unwrap();
}

/// `cell` as one value: a list is the same one whether it was computed or read.
fn plain(cell: &ResultCell) -> Option<Value> {
    match cell {
        ResultCell::Value(value) => Some(value.clone()),
        ResultCell::List(items) => items
            .iter()
            .map(plain)
            .collect::<Option<_>>()
            .map(Value::List),
        _ => None,
    }
}

/// The rows of `statement`, or the error it fails with. `Debug` separates `Int` from `Float`.
fn answer(db: &Database, statement: &str) -> String {
    let text = |t: &str| Value::Str(t.to_owned());
    let parameters = params! {
        "xs" => Value::List(vec![Value::Int(1), Value::Int(2)]),
        "m" => Value::Map([("xs".to_owned(), Value::List(vec![text("m")]))].into())
    };
    match db.session().run(statement, parameters) {
        Ok(result) => {
            let row = |row: &Vec<ResultCell>| row.iter().map(plain).collect::<Vec<_>>();
            format!("{:?}", result.rows.iter().map(row).collect::<Vec<_>>())
        }
        Err(error) => format!("error: {error}"),
    }
}

/// Each statement answers as `RETURN` of the value written beside it does.
fn check(db: &Database, table: &[(&str, &str)]) {
    let mut wrong = Vec::new();
    for (statement, value) in table {
        let expected = answer(db, &format!("RETURN {value}"));
        let actual = answer(db, statement);
        assert!(!expected.starts_with("error"), "{value}: {expected}");
        if actual != expected {
            wrong.push(format!("{statement}: expected {expected}, got {actual}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[test]
fn a_list_is_joined_appended_to_and_prepended_to() {
    with_db(|db| {
        check(
            db,
            &[
                ("RETURN [1] + [2, 3]", "[1, 2, 3]"),
                ("RETURN [] + []", "[]"),
                ("RETURN [1] + 2", "[1, 2]"),
                ("RETURN 0 + [1]", "[0, 1]"),
                ("RETURN [1] + [[2]]", "[1, [2]]"),
                ("RETURN [[1]] + [2]", "[[1], 2]"),
                ("RETURN 'a' + [1.0]", "['a', 1.0]"),
                ("RETURN [1] + 'a'", "[1, 'a']"),
                ("RETURN true + []", "[true]"),
                ("RETURN [1] + [null]", "[1, null]"),
                ("RETURN [1] + null", "null"),
                ("RETURN null + [1]", "null"),
                ("RETURN $xs + $xs", "[1, 2, 1, 2]"),
                ("RETURN $xs + [3] + $m.xs", "[1, 2, 3, 'm']"),
                ("RETURN 0 + $xs", "[0, 1, 2]"),
                ("RETURN size($m + [])", "1"),
                ("RETURN coalesce(null, $m).xs + 1", "['m', 1]"),
                ("RETURN CASE WHEN true THEN $m END.xs", "['m']"),
                ("RETURN coalesce(null, $xs).gone", "null"),
                ("RETURN coalesce($xs, []) + 3", "[1, 2, 3]"),
                ("RETURN CASE 1 WHEN 1 THEN $xs END + 3", "[1, 2, 3]"),
                ("RETURN 2 IN [1] + [2]", "true"),
                ("RETURN coalesce([1] + null, 'none')", "'none'"),
                ("UNWIND [1, 1] AS x RETURN DISTINCT [x] + x AS l", "[1, 1]"),
                (
                    "UNWIND [2, 1] AS x WITH [0] + x AS l ORDER BY l LIMIT 1 RETURN l",
                    "[0, 1]",
                ),
            ],
        );
        assert_eq!(
            answer(
                db,
                "UNWIND [1, 2] + 3 AS x RETURN [] + 1 AS k, count(x) ORDER BY k"
            ),
            answer(db, "RETURN [1], 3"),
        );
    });
}

#[test]
fn a_stored_list_grows_and_a_refused_write_stores_nothing() {
    with_db(|db| {
        answer(db, "CREATE (:P {tags: ['a']})-[:R]->()");
        let tags = "MATCH (n:P) RETURN n.tags";
        answer(db, "MATCH (n:P) SET n.tags = n.tags + 'b'");
        check(db, &[(tags, "['a', 'b']")]);
        answer(db, "MATCH (n:P) SET n.tags = 'z' + n.tags + n.tags");
        check(db, &[(tags, "['z', 'a', 'b', 'a', 'b']")]);
        check(db, &[("MATCH (n:P) RETURN size(n.tags)", "5")]);
        // A node or relationship is a value in a list, but cannot be stored.
        check(
            db,
            &[("MATCH (n:P)-[r]->(m) RETURN size([n] + r + m)", "3")],
        );
        let kept = answer(db, tags);
        for refused in [
            "CREATE (:Made) WITH 1 AS one MATCH (n:P) SET n.tags = n.tags + n",
            "MATCH (n:P) SET n.tags = [], n.size = size('a')",
            "MATCH (n:P) SET n.tags = [] CREATE (:Made {size: size(1)})",
        ] {
            assert!(answer(db, refused).starts_with("error"), "{refused}");
        }
        assert_eq!(answer(db, tags), kept);
        check(db, &[("MATCH (n:Made) RETURN count(n)", "0")]);
    });
}

#[test]
fn size_is_the_length_of_a_list() {
    with_db(|db| {
        answer(db, "CREATE (:P {tags: ['a', 'b']})-[:R]->()");
        check(
            db,
            &[
                ("RETURN size([])", "0"),
                ("RETURN size([1, [2, 3]])", "2"),
                ("RETURN size($xs)", "2"),
                ("RETURN size($m.xs)", "1"),
                ("RETURN size(null)", "null"),
                ("MATCH (n:P) RETURN size(n.tags)", "2"),
                ("MATCH (n:P) RETURN size(n.gone)", "null"),
                (
                    "UNWIND [1, 2] AS x WITH collect(x) AS l RETURN size(l)",
                    "2",
                ),
                ("MATCH (:P)-[r*1..2]->() RETURN size(r)", "1"),
            ],
        );
    });
}

#[test]
fn size_of_anything_else_is_a_wrong_value() {
    with_db(|db| {
        for wrong in [
            "size('ab')",
            "size(1)",
            "size(true)",
            "size($m)",
            "size()",
            "size([1], [2])",
        ] {
            // Only selecting or returning rows.
            for read in [
                format!("RETURN {wrong}"),
                format!("WITH {wrong} AS s RETURN s"),
                format!("CREATE () RETURN {wrong}"),
            ] {
                check(db, &[(&read, "null")]);
            }
            check(
                db,
                &[(
                    &format!("WITH 1 AS one WHERE {wrong} IS NULL RETURN one"),
                    "1",
                )],
            );
            for write in [
                format!("CREATE (:Made {{s: {wrong}}})"),
                format!("CREATE (:Made) WITH {wrong} AS s RETURN s"),
                format!("CREATE (:Made) WITH 1 AS one UNWIND {wrong} AS s RETURN s"),
                format!("CREATE (:Made) WITH 1 AS one ORDER BY {wrong} RETURN one"),
            ] {
                assert!(answer(db, &write).starts_with("error"), "{write}");
            }
        }
        check(db, &[("MATCH (n:Made) RETURN count(n)", "0")]);
        let aggregate = answer(db, "UNWIND [1] AS x RETURN size(collect(x))");
        assert!(aggregate.starts_with("error"), "{aggregate}");
    });
}
