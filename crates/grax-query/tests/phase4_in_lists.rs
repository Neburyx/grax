//! `IN` over a parameter or a written list, wherever a statement reads it.

use std::collections::HashMap;
use std::num::NonZeroUsize;

use grax_core::{MemoryGovernor, PropMap, RowBatch, Value};
use grax_query::{execute_chunked_into_sink, parse_statement, prepare_statement, Caps, ChunkSink};
use grax_storage::{Database, RefCatalog};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_topology::StoreProductTopology;
use grax_traverse::NoProfile;

#[derive(Default)]
struct Rows(Vec<String>);

impl ChunkSink for Rows {
    fn columns(&mut self, _: Vec<String>) {}

    fn batch(&mut self, batch: RowBatch) {
        self.0
            .extend(batch.rows().iter().map(|row| format!("{row:?}")));
    }
}

fn answer(db: &Database, src: &str, list: &[Value]) -> Vec<String> {
    let values = HashMap::from([("list".to_owned(), Value::List(list.to_vec()))]);
    let view = db.snapshot_read().unwrap();
    let prepared = prepare_statement(&parse_statement(src).unwrap(), &view).unwrap();
    let topology = StoreProductTopology::new(db.snapshot_read().unwrap());
    let governor = MemoryGovernor::new(1 << 26);
    let mut rows = Rows::default();
    execute_chunked_into_sink(
        &prepared.physical,
        &prepared.scopes,
        &topology,
        &RefCatalog::new(&view),
        &values,
        db.database_id(),
        &governor,
        Caps::default(),
        None,
        NonZeroUsize::MIN,
        &NoProfile,
        &mut rows,
    )
    .unwrap();
    assert_eq!(governor.in_use(), 0);
    rows.0
}

#[test]
fn a_list_answers_the_same_in_every_clause() {
    let target = TemporaryDatabaseTarget::reserve("in-lists").unwrap();
    let authority = TemporaryCleanupAuthority::new(target);
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    let write = db.begin_write().unwrap();
    let label = write.intern_label("T").unwrap();
    let key = write.intern_propkey("n").unwrap();
    for i in 0..30 {
        let props = PropMap::from([(key, Value::Int(i))]);
        write.create_node(vec![label], props).unwrap();
    }
    // One node without the property.
    write.create_node(vec![label], PropMap::new()).unwrap();
    write.commit().unwrap();

    // 10,000 values with each of 0, 2, .. 18 many times, one of them as a float.
    let mut long: Vec<Value> = (0..10_000).map(|i| Value::Int(i % 10 * 2)).collect();
    long.push(Value::Float(21.0));
    let count = |filter: &str, list: &[Value]| {
        let src = format!("MATCH (t:T) WHERE {filter} RETURN t.n");
        answer(db, &src, list).len()
    };
    assert_eq!(count("t.n IN $list", &long), 11);
    assert_eq!(count("NOT t.n IN $list", &long), 19);
    assert_eq!(count("t.n IN [1, 1, 2.0, 'x', null]", &[]), 2);
    assert_eq!(count("NOT t.n IN [1, 2]", &[]), 28);
    // With a null in the list, a value not found is unknown, so `NOT IN` keeps nothing.
    assert_eq!(count("NOT t.n IN $list", &[Value::Int(1), Value::Null]), 0);
    assert_eq!(count("NOT t.n IN $list", &[]), 31);
    // A list of lists is walked.
    assert_eq!(
        count("[t.n] IN $list", &[Value::List(vec![Value::Int(3)])]),
        1
    );

    let returned = answer(
        db,
        "MATCH (t:T) WHERE t.n = 2 RETURN t.n IN $list, NOT t.n IN $list, null IN $list, 1 IN $list",
        &long,
    );
    let expected = answer(
        db,
        "MATCH (t:T) WHERE t.n = 2 RETURN true, false, null, false",
        &[],
    );
    assert_eq!(returned, expected);
    let sorted = answer(
        db,
        "MATCH (t:T) WHERE t.n < 4 RETURN t.n ORDER BY t.n IN $list DESC, t.n",
        &[Value::Int(3), Value::Int(1)],
    );
    let expected = answer(
        db,
        "MATCH (t:T) WHERE t.n < 4 RETURN t.n ORDER BY t.n % 2 DESC, t.n",
        &[],
    );
    assert_eq!(sorted, expected);
    owned.close().unwrap();
}
