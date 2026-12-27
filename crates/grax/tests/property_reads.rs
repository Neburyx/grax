//! A property read takes one value out of a stored record: absent properties, unknown names, and
//! names that get their first id inside the running statement or its transaction.

use grax::{params, Database, ResultCell, Value};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};

fn database(name: &str) -> OwnedTemporaryDatabase<Database> {
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(name).unwrap());
    OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap()
}

/// Each row's cells, `None` for a null.
fn integers(rows: Vec<Vec<ResultCell>>) -> Vec<Vec<Option<i64>>> {
    let cell = |cell| match cell {
        ResultCell::Value(Value::Int(i)) => Some(i),
        ResultCell::Value(Value::Null) => None,
        other => panic!("not an integer: {other:?}"),
    };
    rows.into_iter()
        .map(|row| row.into_iter().map(cell).collect())
        .collect()
}

#[test]
fn several_properties_absent_ones_and_unknown_names() {
    let owned = database("property-reads");
    let db = owned.handle();
    let session = db.session();
    session
        .run(
            "CREATE (:T {a: 1, b: 10, s: 'x'})-[:R {w: 5}]->(:T {a: 2})",
            params! {},
        )
        .unwrap();
    let read = |src: &str| integers(session.run(src, params! {}).unwrap().rows);
    assert_eq!(
        read("MATCH (n:T) RETURN n.a, n.b, n.never, n.a ORDER BY n.a"),
        [
            [Some(1), Some(10), None, Some(1)],
            [Some(2), None, None, Some(2)]
        ]
    );
    assert_eq!(
        read("MATCH (:T)-[r:R]->() RETURN r.w, r.a, r.never"),
        [[Some(5), None, None]]
    );
    assert_eq!(
        read("MATCH (n:T {a: 1})-[r:R {w: 5}]->(m) WHERE n.b = 10 AND m.b IS NULL RETURN m.a"),
        [[Some(2)]]
    );
    owned.close().unwrap();
}

#[test]
fn a_name_first_written_by_the_statement_or_transaction_is_read() {
    let owned = database("property-reads-new-name");
    let db = owned.handle();
    let session = db.session();
    session.run("CREATE (:T), (:T)", params! {}).unwrap();

    // The name has no id when the statement starts and gets one before it is read.
    let rows = session
        .run("MATCH (n:T) SET n.fresh = 3 RETURN n.fresh", params! {})
        .unwrap()
        .rows;
    assert_eq!(integers(rows), [[Some(3)], [Some(3)]]);

    // The same statement reads a name as missing and then gives it its id.
    let rows = session
        .run(
            "MATCH (n:T) WHERE n.first IS NULL SET n.first = 5 RETURN n.first",
            params! {},
        )
        .unwrap()
        .rows;
    assert_eq!(integers(rows), [[Some(5)], [Some(5)]]);

    let mut tx = db.begin_write().unwrap();
    let count = "MATCH (n:T) WHERE n.later = 4 RETURN count(*)";
    let before = tx.run(count, params! {}).unwrap().rows;
    assert_eq!(integers(before), [[Some(0)]]);
    tx.run("MATCH (n:T) SET n.later = 4", params! {}).unwrap();
    let after = tx.run(count, params! {}).unwrap().rows;
    assert_eq!(integers(after), [[Some(2)]]);
    tx.commit().unwrap();
    owned.close().unwrap();
}
