//! What an index entry proves is not tested again, so a node that is only counted is not read. The
//! answers must be the ones the same statements give without the index, for every kind of value.

use std::collections::HashMap;

use grax_core::{LabelId, MemoryGovernor, PropKeyId, PropMap, ResultCell, Value};
use grax_query::{execute, parse_statement, prepare_statement, render_plan, Caps, ExecError};
use grax_storage::{
    Database, QueryReadProduct, RefCatalog, SegmentOutcome, TopologyReadProduct, WriteTxn,
};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_topology::StoreProductTopology;

type Params = HashMap<String, Value>;

struct Graph {
    owned: OwnedTemporaryDatabase<Database>,
    _authority: TemporaryCleanupAuthority,
    p: LabelId,
    q: LabelId,
    x: PropKeyId,
    u: PropKeyId,
}

fn text(s: &str) -> Value {
    Value::Str(s.to_string())
}

/// The values of `x`. `None` is a node without it.
fn values() -> Vec<Option<Value>> {
    let mut values: Vec<Option<Value>> = [i64::MIN, -1, 0, 5, 6, (1 << 53) + 1, i64::MAX]
        .map(|n| Some(Value::Int(n)))
        .into();
    values.extend(
        [
            f64::NEG_INFINITY,
            -0.0,
            0.0,
            2.5,
            5.0,
            (1u64 << 53) as f64,
            (1u64 << 63) as f64,
            f64::INFINITY,
            f64::NAN,
            -f64::NAN,
        ]
        .map(|n| Some(Value::Float(n))),
    );
    values.extend(["", "a", "a\0", "ab", "b"].map(|s| Some(text(s))));
    values.extend([true, false].map(|b| Some(Value::Bool(b))));
    values.extend([None, None]);
    values
}

/// Every node is a `:P` with a `u` of its own; every other one is a `:Q` too.
fn create(
    write: &WriteTxn<'_>,
    graph: (LabelId, LabelId, PropKeyId, PropKeyId),
    from: i64,
) -> Vec<grax_core::NodeId> {
    let (p, q, x, u) = graph;
    (from..)
        .zip(values())
        .map(|(i, value)| {
            let mut props = PropMap::from([(u, Value::Int(i))]);
            if let Some(value) = value {
                props.insert(x, value);
            }
            let labels = if i % 2 == 0 { vec![p, q] } else { vec![p] };
            write.create_node(labels, props).unwrap()
        })
        .collect()
}

fn graph(tag: &'static str) -> Graph {
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    let write = db.begin_write().unwrap();
    let p = write.intern_label("P").unwrap();
    let q = write.intern_label("Q").unwrap();
    let x = write.intern_propkey("x").unwrap();
    let u = write.intern_propkey("u").unwrap();
    let r = write.intern_reltype("R").unwrap();
    let nodes = create(&write, (p, q, x, u), 0);
    for from in &nodes {
        for to in &nodes {
            write.create_edge(*from, *to, r, PropMap::new()).unwrap();
        }
    }
    write.commit().unwrap();
    Graph {
        owned,
        _authority: authority,
        p,
        q,
        x,
        u,
    }
}

fn index(db: &Database) {
    let job = db.create_index_named("P", "x").unwrap().job_id;
    let outcome = db.run_index_job_segment(job, u64::MAX).unwrap();
    assert_eq!(outcome, SegmentOutcome::Completed);
}

/// What a statement answered: its rows in no particular order, its plan, and the node records it
/// asked the engine for.
struct Answer {
    rows: Vec<String>,
    plan: String,
    reads: u64,
}

fn run_on<R>(
    db: &Database,
    read: R,
    node_reads: fn(&R) -> u64,
    src: &str,
    params: &Params,
) -> Result<Answer, ExecError>
where
    R: QueryReadProduct + TopologyReadProduct,
{
    let parsed = parse_statement(src).unwrap();
    let topology = StoreProductTopology::new(read);
    let prepared = prepare_statement(&parsed, topology.read()).unwrap();
    let catalog = RefCatalog::new(topology.read());
    let governor = MemoryGovernor::new(1 << 24);
    let before = node_reads(topology.read());
    let result = execute(
        &prepared.physical,
        &prepared.scopes,
        &topology,
        &catalog,
        params,
        db.database_id(),
        &governor,
        Caps::default(),
    )?;
    let mut rows: Vec<String> = result
        .rows
        .iter()
        .map(|row| {
            row.iter()
                .map(|cell| match cell {
                    ResultCell::Value(value) => format!("{value:?}"),
                    other => panic!("{src}: {other:?}"),
                })
                .collect::<Vec<_>>()
                .join(",")
        })
        .collect();
    rows.sort();
    Ok(Answer {
        rows,
        plan: render_plan(&prepared.physical).to_string(),
        reads: node_reads(topology.read()) - before,
    })
}

fn run(db: &Database, src: &str, params: &Params) -> Answer {
    let read = db.snapshot_read().unwrap();
    run_on(db, read, |r| r.node_reads_for_test(), src, params).unwrap()
}

/// What a write transaction that has made a second set of the same nodes reads.
fn run_after_own_writes(graph: &Graph, cases: &[(String, Params)]) -> Vec<Answer> {
    let db = graph.owned.handle();
    let write = db.begin_write().unwrap();
    create(&write, (graph.p, graph.q, graph.x, graph.u), 100);
    let answers = cases
        .iter()
        .map(|(src, params)| {
            let read = write.local_read();
            run_on(db, read, |_| 0, src, params).unwrap()
        })
        .collect();
    write.rollback();
    answers
}

fn params(values: &[Value]) -> Params {
    ["v", "w", "z"]
        .iter()
        .zip(values)
        .map(|(name, value)| (name.to_string(), value.clone()))
        .collect()
}

/// Every statement under test, each returning the `u` of its hits.
fn cases() -> Vec<(String, Params)> {
    let long = text(&"b".repeat(3000));
    let sought = [
        Value::Int(0),
        Value::Int(5),
        Value::Int(i64::MAX),
        Value::Float(-0.0),
        Value::Float(2.5),
        Value::Float(5.0),
        Value::Float((1u64 << 53) as f64),
        Value::Float(f64::NAN),
        Value::Float(f64::INFINITY),
        Value::Float(f64::NEG_INFINITY),
        text(""),
        text("a"),
        long.clone(),
        Value::Bool(true),
        Value::Null,
        Value::List(vec![Value::Int(5)]),
    ];
    let mut cases = Vec::new();
    let mut add = |filter: &str, values: &[Value]| {
        cases.push((
            format!("MATCH (n:P) WHERE {filter} RETURN n.u"),
            params(values),
        ));
    };
    for v in &sought {
        for filter in [
            "n.x = $v",
            "n.x > $v",
            "n.x >= $v",
            "n.x < $v",
            "n.x <= $v",
            "$v < n.x",
            "n.x STARTS WITH $v",
            "n.x = $v AND n.x > 0",
            "n.x = $v AND n:Q",
        ] {
            add(filter, std::slice::from_ref(v));
        }
        for w in &sought {
            for filter in [
                "n.x > $v AND n.x <= $w",
                "n.x >= $v AND n.x >= $w",
                "n.x < $v AND n.x <= $w",
                "n.x = $v AND n.x = $w",
                "n.x STARTS WITH $v AND n.x STARTS WITH $w",
            ] {
                add(filter, &[v.clone(), w.clone()]);
            }
        }
    }
    for filter in [
        "n.x = 5",
        "n.x = 5.0",
        "n.x = -0.0",
        "n.x = 0.0 / 0.0",
        "n.x >= 0.0 / 0.0",
        "n.x > 0.0 / 0.0",
        "n.x > -1",
        "n.x >= 5",
        "n.x >= 'a'",
        "n.x STARTS WITH 'a'",
        "n.x = true",
        "n.x > 0 AND n.x > 'a'",
    ] {
        add(filter, &[]);
    }
    for v in &sought {
        cases.push((
            "MATCH (n:P {x: $v}) RETURN n.u".to_string(),
            params(std::slice::from_ref(v)),
        ));
    }
    cases
}

#[test]
fn the_index_changes_no_answer_for_any_kind_of_value() {
    let graph = graph("index-answers-values");
    let db = graph.owned.handle();
    let cases = cases();
    let plain: Vec<_> = cases
        .iter()
        .map(|(src, params)| run(db, src, params))
        .collect();
    let plain_written = run_after_own_writes(&graph, &cases);
    index(db);
    let written = run_after_own_writes(&graph, &cases);
    let mut sought = 0;
    for (i, (src, params)) in cases.iter().enumerate() {
        let indexed = run(db, src, params);
        sought += usize::from(indexed.plan.contains("IndexSeekScan"));
        assert_eq!(indexed.rows, plain[i].rows, "{src} {params:?}");
        assert_eq!(
            written[i].rows, plain_written[i].rows,
            "after own writes: {src} {params:?}"
        );
    }
    assert!(sought > cases.len() * 9 / 10, "{sought} of {}", cases.len());

    // An open range over numbers leaves out `NaN` without the filter that used to.
    let open = run(
        db,
        "MATCH (n:P) WHERE n.x >= $v RETURN count(*)",
        &params(&[Value::Float(f64::NEG_INFINITY)]),
    );
    assert_eq!((open.rows, open.reads), (vec!["Int(15)".to_string()], 0));
    graph.owned.close().unwrap();
}

#[test]
fn only_what_the_entry_does_not_prove_reads_the_node() {
    let graph = graph("index-answers-reads");
    let db = graph.owned.handle();
    index(db);
    let long = text(&"b".repeat(3000));
    let count = |filter: &str, values: &[Value]| {
        let src = format!("MATCH (n:P) WHERE {filter} RETURN count(*)");
        let answer = run(db, &src, &params(values));
        assert!(answer.plan.contains("IndexSeekScan"), "{src}");
        answer
    };
    for (filter, values) in [
        ("n.x = 5", vec![]),
        ("n.x = $v", vec![Value::Float(5.0)]),
        ("n.x = $v", vec![text("a")]),
        ("n.x = $v", vec![Value::Bool(true)]),
        ("n.x >= 0", vec![]),
        ("n.x < $v", vec![text("b")]),
        ("n.x > $v AND n.x <= $w", vec![Value::Int(0), Value::Int(6)]),
        (
            "n.x >= $v AND n.x >= $w",
            vec![Value::Int(0), Value::Int(5)],
        ),
        ("n.x STARTS WITH 'a'", vec![]),
        ("n.x = 5 AND n.x = $v", vec![Value::Float(5.0)]),
    ] {
        let answer = count(filter, &values);
        assert_ne!(answer.rows, ["Int(0)"], "{filter}");
        assert_eq!(answer.reads, 0, "{filter} {values:?}");
    }
    let inline = run(db, "MATCH (n:P {x: 5}) RETURN count(*)", &Params::new());
    assert_eq!((inline.rows, inline.reads), (vec!["Int(2)".to_string()], 0));

    // Each of these leaves a test on the node, or asks it for more.
    for (filter, values) in [
        ("n.x = 5 AND n.x > 0", vec![]),
        ("n.x = 5 AND n:Q", vec![]),
        ("n.x = 5 AND n.u >= 0", vec![]),
        // The end too long for a key is not part of the seek, so it is still tested.
        ("n.x >= 'a' AND n.x < $v", vec![long]),
    ] {
        assert!(count(filter, &values).reads > 0, "{filter}");
    }
    let returned = run(db, "MATCH (n:P) WHERE n.x = 5 RETURN n.u", &Params::new());
    assert_eq!(returned.reads, 2);
    graph.owned.close().unwrap();
}

#[test]
fn a_far_node_taken_from_an_index_is_not_read_either() {
    let graph = graph("index-answers-far");
    let db = graph.owned.handle();
    // Each statement with the operator and the target its plan shows for the set.
    let statements = [
        (
            "MATCH (a:P {x: 5})-[:R]->(b:P {x: 6}) RETURN count(*)",
            "ExpandInto",
            "BuildSet {",
        ),
        (
            "MATCH (a:P), (b:P) WHERE a.x = 5 AND b.x >= 0 MATCH (a)-[:R]->(b) RETURN count(*)",
            "ExpandInto",
            "BuildSet {",
        ),
        (
            "MATCH (a:P {x: 5})-[:R*1..2]->(b:P {x: 6}) RETURN count(*)",
            "VarLengthExpandInto",
            "Set {",
        ),
    ];
    let plain = statements.map(|(src, ..)| run(db, src, &Params::new()).rows);
    index(db);
    for ((src, operator, target), plain) in statements.into_iter().zip(plain) {
        let indexed = run(db, src, &Params::new());
        assert_eq!(indexed.rows, plain, "{src}");
        let shown = &indexed.plan;
        assert!(shown.contains(operator), "{src}: {shown}");
        assert!(shown.contains(target), "{src}: {shown}");
        assert_eq!(indexed.reads, 0, "{src}: {shown}");
    }
    graph.owned.close().unwrap();
}

#[test]
fn a_seek_applied_to_each_row_is_answered_by_its_entries_too() {
    let graph = graph("index-answers-applied");
    let db = graph.owned.handle();
    index(db);
    // Only the two hits of `a` are read: its value is sought anew for each row and so is tested.
    // `d` is answered by its entry.
    for (v, hits) in [
        (Value::Int(5), 2),
        (Value::Float(f64::NAN), 0),
        (Value::Null, 0),
    ] {
        let answer = run(
            db,
            "MATCH (d:P {x: 6}) WITH $v AS k MATCH (a:P {x: k}) RETURN count(*)",
            &params(std::slice::from_ref(&v)),
        );
        assert!(answer.plan.contains("ApplySeek"), "{}", answer.plan);
        assert_eq!(answer.rows, [format!("Int({hits})")], "{v:?}");
        assert_eq!(answer.reads, hits, "{v:?}");
    }
    graph.owned.close().unwrap();
}

#[test]
fn a_seek_whose_index_is_gone_tests_every_filter() {
    let graph = graph("index-answers-dropped");
    let db = graph.owned.handle();
    let src = "MATCH (n:P) WHERE n.x >= 5 RETURN n.u";
    let plain = run(db, src, &Params::new()).rows;
    index(db);
    let parsed = parse_statement(src).unwrap();
    let prepared = prepare_statement(&parsed, &db.snapshot_read().unwrap()).unwrap();
    assert!(render_plan(&prepared.physical)
        .to_string()
        .contains("IndexSeekScan"));
    db.drop_index(graph.p, graph.x).unwrap();
    // Scoped, so the read is over before the database is closed.
    {
        let topology = StoreProductTopology::new(db.snapshot_read().unwrap());
        let catalog = RefCatalog::new(topology.read());
        let result = execute(
            &prepared.physical,
            &prepared.scopes,
            &topology,
            &catalog,
            &Params::new(),
            db.database_id(),
            &MemoryGovernor::new(1 << 24),
            Caps::default(),
        )
        .unwrap();
        assert_eq!(result.rows.len(), plain.len());
    }
    graph.owned.close().unwrap();
}

/// `IN` lists of 1, 1,000 and 10,000 values with duplicates, and the awkward ones.
fn lists() -> Vec<Value> {
    let mixed: Vec<Value> = values().into_iter().flatten().collect();
    let long = |len: i64| {
        let numbers = (0..len).map(|i| Value::Int(i % (len / 3)));
        let mut list: Vec<Value> = mixed.iter().cloned().chain(numbers).collect();
        list.truncate(len as usize);
        list
    };
    [
        vec![Value::Int(5)],
        long(1_000),
        long(10_000),
        vec![],
        vec![Value::Null],
        vec![Value::Float(f64::NAN)],
        vec![text(&"b".repeat(3000)), Value::Int(5)],
        vec![Value::List(vec![Value::Int(1)]), Value::Int(5)],
        vec![Value::Float(5.0), Value::Int(5), Value::Null],
    ]
    .map(Value::List)
    .into_iter()
    .chain([Value::Null, Value::Int(5)])
    .collect()
}

#[test]
fn a_sought_list_answers_as_the_scan_does() {
    let graph = graph("index-answers-list");
    let db = graph.owned.handle();
    let statements = [
        "MATCH (n:P) WHERE n.x IN $v RETURN n.u",
        "MATCH (n:P) WHERE n.x IN $v AND n.x IN $w RETURN n.u",
        "MATCH (n:P) WHERE n.x IN $v AND n.x > 0 RETURN n.u",
        "MATCH (n:P) WHERE n.x IN $v AND n.x = 5 RETURN n.u",
        "MATCH (n:P) WHERE n.x IN [6, $w, 'a', null] AND n.x IN $v RETURN n.u",
        "MATCH (a:P {u: 3})-[:R]->(n:P) WHERE n.x IN $v RETURN n.u",
    ];
    let cases: Vec<(String, Params)> = lists()
        .into_iter()
        .flat_map(|list| {
            let values = params(&[list, Value::List(vec![Value::Int(5), text("a")])]);
            statements.map(|src| (src.to_string(), values.clone()))
        })
        .collect();
    let plain: Vec<_> = cases.iter().map(|(s, p)| run(db, s, p).rows).collect();
    let written: Vec<_> = run_after_own_writes(&graph, &cases);
    index(db);
    for ((src, values), plain) in cases.iter().zip(&plain) {
        let indexed = run(db, src, values);
        assert_eq!(&indexed.rows, plain, "{src} {:?}", values["v"]);
    }
    let sought = run(db, statements[0], &cases[0].1);
    assert!(sought.plan.contains("IndexSeekScan"), "{}", sought.plan);
    for (indexed, plain) in run_after_own_writes(&graph, &cases).iter().zip(written) {
        assert_eq!(indexed.rows, plain.rows, "{}", indexed.plan);
    }
    graph.owned.close().unwrap();
}

#[test]
fn a_count_over_a_sought_list_reads_no_node() {
    let graph = graph("index-answers-list-reads");
    let db = graph.owned.handle();
    index(db);
    let count = |filter: &str, values: &[Value]| {
        let src = format!("MATCH (n:P) WHERE {filter} RETURN count(*)");
        let answer = run(db, &src, &params(values));
        assert!(answer.plan.contains("IndexSeekScan"), "{src}");
        answer
    };
    let list = |items: &[i64]| Value::List(items.iter().map(|&i| Value::Int(i)).collect());
    for (filter, values) in [
        ("n.x IN $v", vec![list(&[5, 6, 5, 99])]),
        ("n.x IN [5, $v, null]", vec![text("a")]),
        ("n.x IN $v AND n.x IN $w", vec![list(&[5]), list(&[6, 5])]),
        ("n.x = 5 AND n.x IN $v", vec![list(&[5, 6])]),
    ] {
        let answer = count(filter, &values);
        assert_ne!(answer.rows, ["Int(0)"], "{filter}");
        assert_eq!(answer.reads, 0, "{filter} {values:?}");
    }
    // A list the seek was not made from, and does not cover, is still tested.
    let other = count("n.x IN $v AND n.x IN $w", &[list(&[5]), list(&[6, 7])]);
    assert_eq!(other.rows, ["Int(0)"]);
    assert!(other.reads > 0);
    graph.owned.close().unwrap();
}
