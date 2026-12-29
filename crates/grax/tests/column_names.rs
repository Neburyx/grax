//! The name of a column without an alias, which is its source text (`spec/query-language.md` 5.4),
//! and function names written in any case (5.10).

use grax::{params, Database};
use grax_core::{CancellationToken, StatementOutcome};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};

fn with_db(test: impl FnOnce(&Database)) {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("column-names").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    db.session()
        .run("CREATE (:P {name: 'a', tags: [1]})-[:R]->(:P)", params! {})
        .unwrap();
    test(db);
    owned.close().unwrap();
}

fn columns(db: &Database, statement: &str) -> Vec<String> {
    let result = db.session().run(statement, params! { "p" => 1 });
    match result {
        Ok(result) => result.columns,
        Err(error) => panic!("{statement}: {error}"),
    }
}

fn rows(db: &Database, statement: &str) -> String {
    match db.session().run(statement, params! {}) {
        Ok(result) => format!("{:?}", result.rows),
        Err(error) => format!("error: {error}"),
    }
}

/// The plan of `statement`, as text.
fn plan(db: &Database, statement: &str) -> String {
    let outcome = db.session().run_statement_controlled(
        statement,
        params! {},
        &CancellationToken::new(),
        None,
    );
    match outcome {
        Ok(StatementOutcome::Plan { plan }) => format!("{plan:?}"),
        other => panic!("{statement}: {other:?}"),
    }
}

#[test]
fn an_item_without_an_alias_is_named_by_its_text() {
    with_db(|db| {
        let table = [
            ("n . name", "n . name"),
            ("(n.name)", "(n.name)"),
            ("n.name", "n.name"),
            ("n", "n"),
            ("$p", "$p"),
            ("$p  +  1", "$p + 1"),
            ("id(n)   +  1", "id(n) + 1"),
            ("1 + \n 2", "1 + 2"),
            ("1 + \r\n 2", "1 + 2"),
            ("1 + \r 2", "1 + 2"),
            ("1 /*x*/ + 2", "1 + 2"),
            ("1/*x*/+2", "1 +2"),
            ("1 + // c \n 2", "1 + 2"),
            ("\"a  b\"", "\"a  b\""),
            ("\"a\nb\"", "\"a b\""),
            ("\"a\r\nb\"", "\"a  b\""),
            ("'a\t\u{1b}\u{9b}b'", "'a   b'"),
            ("-1", "-1"),
            ("size([1,  2])", "size([1, 2])"),
        ];
        for (item, name) in table {
            let statement = format!("MATCH (n:P)-[r]->() RETURN {item}");
            assert_eq!(columns(db, &statement), [name], "{statement}");
        }
        // Equal names are not refused, and an alias is taken as it is.
        assert_eq!(
            columns(db, "RETURN 1 + 1, 1 + 1, 1  +  1 AS two"),
            ["1 + 1", "1 + 1", "two"]
        );
        let alias = "a".repeat(2_000);
        assert_eq!(
            columns(db, &format!("RETURN 1 AS {alias}")),
            [alias.as_str()]
        );
        // Counted from the stored totals, and by walking.
        for statement in [
            "MATCH (n) RETURN count( * )",
            "MATCH (n) WHERE n.name = 'a' RETURN count( * )",
        ] {
            assert_eq!(columns(db, statement), ["count( * )"], "{statement}");
        }
    });
}

#[test]
fn a_long_name_is_cut_at_a_character() {
    with_db(|db| {
        let name = |item: &str| columns(db, &format!("RETURN {item}")).remove(0);
        let fits = format!("'{}'", "a".repeat(1022));
        assert_eq!(name(&fits), fits);
        let over = format!("'{}'", "a".repeat(1023));
        assert_eq!(name(&over), format!("{}...", &over[..1021]));
        // The cut would fall inside the 510th two-byte character.
        let accented = format!("'a{}'", "é".repeat(600));
        assert_eq!(name(&accented), format!("'a{}...", "é".repeat(509)));
        // Across many tokens.
        let listed = format!("[{}0]", "0, ".repeat(600));
        assert_eq!(name(&listed), format!("{}...", &listed[..1021]));
    });
}

#[test]
fn a_function_is_named_in_any_case() {
    with_db(|db| {
        let same = [
            ("RETURN COUNT(*)", "RETURN count(*)"),
            ("MATCH (n) RETURN Id(n)", "MATCH (n) RETURN id(n)"),
            (
                "MATCH ()-[r]->() RETURN TYPE(r)",
                "MATCH ()-[r]->() RETURN type(r)",
            ),
            (
                "MATCH (n:P) RETURN LABELS(n), Keys(n), PROPERTIES(n), COALESCE(n.x, 1)",
                "MATCH (n:P) RETURN labels(n), keys(n), properties(n), coalesce(n.x, 1)",
            ),
            (
                "MATCH (n:P) RETURN Collect(n.name), SUM(1), Avg(1), MIN(1), Max(1)",
                "MATCH (n:P) RETURN collect(n.name), sum(1), avg(1), min(1), max(1)",
            ),
            (
                "MATCH (n:P) WITH n.tags AS l RETURN Size(l), SiZe(l)",
                "MATCH (n:P) WITH n.tags AS l RETURN size(l), size(l)",
            ),
            (
                "MATCH (n) RETURN n.name AS k, count(*) ORDER BY COUNT(*), k",
                "MATCH (n) RETURN n.name AS k, count(*) ORDER BY count(*), k",
            ),
        ];
        for (written, plain) in same {
            assert!(!rows(db, plain).starts_with("error"), "{plain}");
            assert_eq!(rows(db, written), rows(db, plain), "{written}");
        }
        // A lookup by id is planned as one.
        let by_id = plan(db, "EXPLAIN MATCH (n) WHERE ID(n) = 1 RETURN n");
        assert!(by_id.contains("NodeByIdSeek"), "{by_id}");
        assert_eq!(
            by_id,
            plan(db, "EXPLAIN MATCH (n) WHERE id(n) = 1 RETURN n")
        );
        // The column shows what was written.
        assert_eq!(columns(db, "RETURN COUNT(*)"), ["COUNT(*)"]);
        // Another name keeps its case, and variables their own.
        assert!(rows(db, "RETURN Foo()").contains("Foo"));
        assert!(rows(db, "WITH 1 AS a RETURN A").starts_with("error"));
    });
}

/// Only the item's written text is checked; the plan still shows expressions, literals included.
#[test]
fn an_items_written_text_is_not_in_the_plan() {
    with_db(|db| {
        for statement in [
            "EXPLAIN MATCH (n) RETURN id(n)   +  71",
            "EXPLAIN MATCH (n) RETURN count( n ), n.name  +  71",
        ] {
            let plan = plan(db, statement);
            for text in ["+ 71", "+  71", "count( n )", "written"] {
                assert!(!plan.contains(text), "{statement}: {plan}");
            }
        }
    });
}
