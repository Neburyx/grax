//! `ORDER BY` under a `LIMIT` keeps only the rows the limit can take.

use std::collections::HashMap;

use grax_core::{MemoryGovernor, PropMap, Value};
use grax_query::{execute, parse_statement, prepare_statement, Caps, ExecError};
use grax_storage::{Database, RefCatalog, WriteTxn};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_topology::StoreProductTopology;

/// 3000 nodes: `a` ties in runs and is sometimes absent or `NaN`, `u` is each node's own.
fn nodes(write: &WriteTxn<'_>) {
    let label = write.intern_label("P").unwrap();
    let a = write.intern_propkey("a").unwrap();
    let u = write.intern_propkey("u").unwrap();
    for i in 0..3000_i64 {
        let mut props = PropMap::from([(u, Value::Int(i))]);
        match i % 7 {
            0 => {}
            1 => {
                props.insert(a, Value::Float(f64::NAN));
            }
            _ => {
                props.insert(a, Value::Int(i * 31 % 11));
            }
        }
        write.create_node(vec![label], props).unwrap();
    }
}

fn run(
    db: &Database,
    src: &str,
    params: &HashMap<String, Value>,
    bytes: usize,
) -> Result<Vec<String>, ExecError> {
    let topology = StoreProductTopology::new(db.snapshot_read().unwrap());
    let parsed = parse_statement(src).unwrap();
    let prepared = prepare_statement(&parsed, topology.read()).unwrap();
    let result = execute(
        &prepared.physical,
        &prepared.scopes,
        &topology,
        &RefCatalog::new(topology.read()),
        params,
        db.database_id(),
        &MemoryGovernor::new(bytes),
        Caps::default(),
    )?;
    Ok(result.rows.iter().map(|row| format!("{row:?}")).collect())
}

#[test]
fn a_limit_takes_the_same_rows_from_a_sort_that_keeps_no_more() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("top-rows").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    let write = db.begin_write().unwrap();
    nodes(&write);
    write.commit().unwrap();

    let none = HashMap::new();
    for sorted in [
        "MATCH (n:P) RETURN n.a, n.u ORDER BY n.a",
        "MATCH (n:P) RETURN n.a, n.u ORDER BY n.a DESC, n.u",
        "MATCH (n:P) RETURN DISTINCT n.a AS a ORDER BY a DESC",
        "MATCH (n:P) RETURN n.a AS a, count(*) AS c ORDER BY c DESC, a",
        "MATCH (n:P) WITH n.a AS a, n.u AS u ORDER BY a RETURN a, u",
    ] {
        let all = run(db, sorted, &none, 1 << 24).unwrap();
        for (skip, limit) in [(0, 0), (0, 1), (0, 10), (5, 3), (2995, 10), (0, 1 << 40)] {
            // The `WITH` statement takes its rows at the `WITH`.
            let tail = format!(" SKIP $skip LIMIT {limit}");
            let src = match sorted.split_once(" RETURN a, u") {
                Some((with, _)) => format!("{with}{tail} RETURN a, u"),
                None => format!("{sorted}{tail}"),
            };
            let params = HashMap::from([("skip".to_owned(), Value::Int(skip as i64))]);
            let wanted: Vec<_> = all.iter().skip(skip).take(limit).cloned().collect();
            assert_eq!(run(db, &src, &params, 1 << 24).unwrap(), wanted, "{src}");
        }
    }

    // All the rows do not fit in this memory; ten of them do.
    let sorted = "MATCH (n:P) RETURN n.u AS u ORDER BY u DESC";
    let cap = 1 << 17;
    assert!(run(db, sorted, &none, cap).is_err());
    let params = HashMap::from([("limit".to_owned(), Value::Int(10))]);
    let ten = run(db, &format!("{sorted} LIMIT $limit"), &params, cap).unwrap();
    assert_eq!(ten.len(), 10);
    assert!(ten[0].contains("2999"), "{ten:?}");
    owned.close().unwrap();
}

#[test]
fn each_of_two_sorts_keeps_what_its_own_limit_takes() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("two-sorts").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    let write = db.begin_write().unwrap();
    nodes(&write);
    write.commit().unwrap();

    let none = HashMap::new();
    let all = |src: &str| run(db, src, &none, 1 << 24).unwrap();
    // The last five of `u`, and of those the first two; then the last two, both of them.
    for (inner, outer, wanted) in [(5, 2, [2995, 2996]), (2, 5, [2998, 2999])] {
        let src = format!(
            "MATCH (n:P) WITH n.u AS u ORDER BY u DESC LIMIT {inner} \
             RETURN u ORDER BY u LIMIT {outer}"
        );
        let same = format!("MATCH (n:P) WHERE n.u IN {wanted:?} RETURN n.u AS u ORDER BY u");
        assert_eq!(all(&src), all(&same), "{src}");
    }
    owned.close().unwrap();
}
