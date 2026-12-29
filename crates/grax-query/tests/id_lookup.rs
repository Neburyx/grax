//! A walk started by id gives the rows of the walk it replaces. Each statement is planned twice:
//! as written, and with `id(n) + 0` for `id(n)`, which means the same and is not recognised.

use std::collections::HashMap;

use grax_core::{MemoryGovernor, NodeId, PropMap, Value};
use grax_query::{
    execute, execute_ddl, execute_write, parse_statement, prepare_statement,
    prepare_statement_with_values, prepare_write_statement_with_values, render_plan, Caps,
    PlanNode, PreparedStatement, ResultSet,
};
use grax_storage::{Database, SegmentOutcome};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_topology::StoreProductTopology;

type Params = HashMap<String, Value>;

const NODES: u64 = 40;

/// Forty nodes of two labels with relationships of two types spread over them by a fixed rule,
/// self loops and parallel ones among them, and three nodes deleted so that the ids have gaps.
/// In `u` every value differs. `kind` has one value on 1 node, one on 16 and one on 17.
fn with_graph(indexed: bool, check: impl FnOnce(&Database)) {
    let target = TemporaryDatabaseTarget::reserve("id-lookup").expect("reserve");
    let authority = TemporaryCleanupAuthority::new(target);
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    let w = db.begin_write().unwrap();
    let labels = [w.intern_label("A").unwrap(), w.intern_label("B").unwrap()];
    let types = [
        w.intern_reltype("R").unwrap(),
        w.intern_reltype("S").unwrap(),
    ];
    let key = |name| w.intern_propkey(name).unwrap();
    let (u, kind, group) = (key("u"), key("kind"), key("group"));
    key("rare");
    let nodes: Vec<NodeId> = (0..NODES)
        .map(|i| {
            let mut props =
                PropMap::from([(u, Value::Int(i as i64)), (group, Value::Int(i as i64 % 3))]);
            let shared = match i {
                0 => Some("one"),
                1..=16 => Some("sixteen"),
                17..=33 => Some("seventeen"),
                _ => None,
            };
            if let Some(shared) = shared {
                props.insert(kind, Value::Str(shared.into()));
            }
            w.create_node(vec![labels[(i % 2) as usize]], props)
                .unwrap()
        })
        .collect();
    for i in 0..NODES * 3 {
        let (from, to) = (i * 7 % NODES, (i * 7 % NODES + i / 11) % NODES);
        let rel = types[(i % 2) as usize];
        w.create_edge(
            nodes[from as usize],
            nodes[to as usize],
            rel,
            PropMap::new(),
        )
        .unwrap();
    }
    for dead in [5, 20, 39] {
        w.detach_delete(nodes[dead]).unwrap();
    }
    w.commit().unwrap();
    if indexed {
        // No node has `rare`.
        for prop in ["u", "kind", "rare"] {
            for label in ["A", "B"] {
                let src = format!("CREATE INDEX ON :{label}({prop})");
                let view = db.snapshot_read().unwrap();
                let prepared = prepare_statement(&parse_statement(&src).unwrap(), &view).unwrap();
                drop(view);
                let job = execute_ddl(&prepared.physical, db).unwrap().job_id;
                while db.run_index_job_segment(job, 4096).unwrap() == SegmentOutcome::Progressed {}
            }
        }
    }
    check(db);
    owned.close().unwrap();
}

/// `ID[n]` as `id(n)`, or as the same value in a form no lookup takes.
fn form(template: &str, by_id: bool) -> String {
    let mut parts = template.split("ID[");
    let mut src = parts.next().unwrap().to_owned();
    for part in parts {
        let (name, rest) = part.split_once(']').unwrap();
        if by_id {
            src += &format!("id({name}){rest}");
        } else {
            src += &format!("(id({name}) + 0){rest}");
        }
    }
    src
}

/// The names of the plan's steps, outermost first.
fn steps(prepared: &PreparedStatement) -> Vec<String> {
    fn walk(node: &PlanNode, out: &mut Vec<String>) {
        out.push(node.name.to_string());
        node.children.iter().for_each(|child| walk(child, out));
    }
    let mut out = Vec::new();
    for segment in &render_plan(&prepared.physical).segments {
        walk(segment, &mut out);
    }
    out
}

fn looks_up(prepared: &PreparedStatement) -> bool {
    steps(prepared).iter().any(|step| step == "NodeByIdSeek")
}

/// The plan and the rows, sorted: row order is unspecified without `ORDER BY`.
fn read(db: &Database, src: &str, params: &Params) -> (PreparedStatement, Vec<String>) {
    let view = db.snapshot_read().unwrap();
    let parsed = parse_statement(src).expect(src);
    let prepared = prepare_statement_with_values(&parsed, &view, params).expect(src);
    let topology = StoreProductTopology::new(view);
    let governor = MemoryGovernor::new(1 << 24);
    let result = execute(
        &prepared.physical,
        &prepared.scopes,
        &topology,
        &db.catalog().unwrap(),
        params,
        db.database_id(),
        &governor,
        Caps::default(),
    )
    .expect(src);
    (prepared, sorted(&result))
}

fn sorted(result: &ResultSet) -> Vec<String> {
    let mut rows: Vec<String> = result.rows.iter().map(|row| format!("{row:?}")).collect();
    rows.sort();
    rows
}

/// Both forms give the same rows; only the recognised one looks a node up. Returns the row count.
fn same(db: &Database, template: &str, params: &Params) -> usize {
    let (old, want) = read(db, &form(template, false), params);
    let (new, got) = read(db, &form(template, true), params);
    assert!(!looks_up(&old), "{template}");
    assert!(looks_up(&new), "{template}: {:?}", steps(&new));
    assert_eq!(got, want, "{template} {params:?}");
    got.len()
}

fn params<const N: usize>(pairs: [(&str, Value); N]) -> Params {
    pairs.map(|(name, value)| (name.to_owned(), value)).into()
}

fn int(value: i64) -> Value {
    Value::Int(value)
}

/// The id of the node made `i`th, as `id()` gives it.
fn nth(db: &Database, i: i64) -> Value {
    let (_, rows) = read(
        db,
        "MATCH (n {u: $i}) RETURN id(n)",
        &params([("i", int(i))]),
    );
    let digits: String = rows[0].chars().filter(char::is_ascii_digit).collect();
    int(digits.parse().unwrap())
}

#[test]
fn every_kind_of_value_finds_what_the_filter_finds() {
    with_graph(false, |db| {
        let seven = match nth(db, 7) {
            Value::Int(id) => id,
            other => panic!("{other:?}"),
        };
        let values = [
            int(seven),
            nth(db, 0),
            int(999),
            int(-1),
            Value::Float(seven as f64),
            Value::Float(-0.0),
            Value::Float(2.5),
            Value::Float(f64::NAN),
            Value::Float(f64::INFINITY),
            Value::Float(1e30),
            Value::Str(seven.to_string()),
            Value::Bool(true),
            Value::Null,
            Value::Bytes(vec![1]),
            Value::List(vec![int(seven)]),
            Value::List(vec![int(seven), int(seven), Value::Float(seven as f64)]),
            Value::List(vec![Value::Null, Value::Str("3".into()), nth(db, 3)]),
            Value::List(Vec::new()),
        ];
        let mut found = 0;
        for value in values {
            let given = params([("x", value)]);
            for template in [
                "MATCH (n) WHERE ID[n] = $x RETURN id(n), n.u",
                "MATCH (n) WHERE ID[n] IN $x RETURN id(n), n.u",
                "MATCH (n) WHERE ID[n] IN [1, 2, $x] RETURN id(n), n.u",
            ] {
                found += same(db, template, &given);
            }
        }
        assert!(found > 40, "the values find nodes: {found}");
    });
}

#[test]
fn every_shape_of_walk_gives_the_same_rows_with_and_without_an_index() {
    for indexed in [false, true] {
        with_graph(indexed, |db| {
            let all = Value::List((0..45).map(int).collect());
            let given = params([("xs", all), ("x", nth(db, 7)), ("y", nth(db, 14))]);
            for template in [
                "MATCH (n:A) WHERE ID[n] IN $xs RETURN n.u",
                "MATCH (n {group: 1}) WHERE $x = ID[n] RETURN n.u",
                "MATCH (n) WHERE ID[n] IN $xs AND ID[n] = $x AND n.group <> 9 RETURN n.u",
                "MATCH (a)-[r:R]->(b) WHERE ID[a] IN $xs RETURN id(a), id(r), id(b)",
                "MATCH (a)-[r]->(b:B) WHERE ID[b] IN $xs RETURN id(a), id(r), id(b)",
                "MATCH (a)<-[r]-(b) WHERE ID[a] IN $xs RETURN id(a), id(r), id(b)",
                "MATCH (a)-[r]-(b) WHERE ID[a] IN $xs RETURN id(a), id(r), id(b)",
                "MATCH (a)-[r]->(a) WHERE ID[a] IN $xs RETURN id(a), id(r)",
                "MATCH (a)-[r]->(b)-[s]->(a) WHERE ID[a] IN $xs RETURN id(a), id(r), id(s)",
                "MATCH (a)-[r]->(b)-[s]->(c) WHERE ID[b] = $x RETURN id(a), id(r), id(s), id(c)",
                "MATCH (a)-[:R*1..3]->(b) WHERE ID[b] = $y RETURN id(a), id(b)",
                "MATCH (a)-[r]->(b)-[:R*0..2]->(a) WHERE ID[a] IN $xs RETURN id(a), id(r)",
                "MATCH (a)-[r]->(b) WHERE ID[a] = $x AND ID[b] IN $xs RETURN id(r), id(b)",
                "MATCH (a)-[r]->(b) WHERE ID[b] = $y AND b.group = 2 RETURN id(r), a.u",
                "MATCH (a)-[r]->(b) WHERE ID[b] IN $xs AND a.u < b.u RETURN id(r)",
                "MATCH (a {kind: 'seventeen'})-[r]->(b) WHERE ID[b] IN $xs RETURN id(r)",
                "MATCH (a:A)-[r]->(b:B) WHERE ID[b] = $y AND a.u >= 0 RETURN id(r)",
                "MATCH (a)-[r]->(b) WHERE ID[a] IN $xs RETURN count(*), sum(b.u)",
                "MATCH (a)-[r]->(b) WHERE ID[a] IN $xs RETURN id(r) ORDER BY id(r) LIMIT 5",
                "MATCH (a) WHERE ID[a] = $x WITH a MATCH (a)-[r]->(b) RETURN id(r)",
            ] {
                same(db, template, &given);
            }
            // Which rows are kept is open without `ORDER BY`; how many is not.
            let limited = "MATCH (a)-[r]->(b) WHERE ID[b] IN $xs RETURN id(r) LIMIT 4";
            let (_, old) = read(db, &form(limited, false), &given);
            let (new, got) = read(db, &form(limited, true), &given);
            assert!(looks_up(&new));
            assert_eq!((old.len(), got.len()), (4, 4));
        });
    }
}

/// An index seek keeps its start when it is known to return at most 16 rows.
#[test]
fn an_index_seek_known_to_return_few_rows_keeps_its_start() {
    with_graph(true, |db| {
        let text = |value: &str| Value::Str(value.into());
        let given = params([("x", nth(db, 7))]);
        let kept = |condition: &str, values: &Params, limit: &str| {
            let src = format!(
                "MATCH (a:B)-[r]->(b) WHERE {condition} AND id(b) = $x RETURN id(r){limit}"
            );
            let mut values = values.clone();
            values.extend(given.clone());
            !looks_up(&read(db, &src, &values).0)
        };
        let none = Params::new();
        // Label `B` has the odd ones, 7 of the 16 and 9 of the 17 that share a value.
        for (condition, want) in [
            ("a.u = 3", true),
            ("a.kind = 'sixteen'", true),
            ("a.kind = 'seventeen'", true),
            ("a.rare = 1", true),
            ("a.kind = 'absent'", false),
            ("a.u IN [1, 3]", true),
            ("a.kind IN ['sixteen']", true),
            ("a.u > 3", false),
            ("a.kind STARTS WITH 'one'", false),
        ] {
            assert_eq!(kept(condition, &none, ""), want, "{condition}");
            assert_eq!(
                kept(condition, &none, " LIMIT 1"),
                want,
                "{condition} LIMIT"
            );
        }
        // Odd values are under `B`, but for the deleted 5.
        let odd = |n| (1..).step_by(2).filter(|&u| u != 5).take(n);
        let list = |n| Value::List(odd(n).map(int).collect());
        assert!(kept("a.u IN $l", &params([("l", list(16))]), ""));
        assert!(!kept("a.u IN $l", &params([("l", list(17))]), ""));
        assert!(kept("a.kind = $k", &params([("k", text("sixteen"))]), ""));
        // Planned without the values: every `u` differs, so one value has one row at most.
        let view = db.snapshot_read().unwrap();
        let src = "MATCH (a:B)-[r]->(b) WHERE a.u = $u AND id(b) = $x RETURN id(r)";
        let unknown = prepare_statement(&parse_statement(src).unwrap(), &view).unwrap();
        assert!(!looks_up(&unknown));
    });
}

/// With every value under one label: up to 16 rows are few, for one value or a list together, and
/// more take the start from an index seek and from a pair of them.
#[test]
fn sixteen_rows_are_few_and_seventeen_are_not() {
    with_graph(false, |db| {
        let w = db.begin_write().unwrap();
        let label = w.intern_label("C").unwrap();
        let key = w.intern_propkey("kind").unwrap();
        let counts = [
            ("seven", 7),
            ("eight", 8),
            ("nine", 9),
            ("sixteen", 16),
            ("seventeen", 17),
        ];
        for (value, count) in counts {
            for _ in 0..count {
                let props = PropMap::from([(key, Value::Str(value.into()))]);
                w.create_node(vec![label], props).unwrap();
            }
        }
        w.commit().unwrap();
        let view = db.snapshot_read().unwrap();
        let ddl = parse_statement("CREATE INDEX ON :C(kind)").unwrap();
        let prepared = prepare_statement(&ddl, &view).unwrap();
        drop(view);
        let job = execute_ddl(&prepared.physical, db).unwrap().job_id;
        while db.run_index_job_segment(job, 4096).unwrap() == SegmentOutcome::Progressed {}

        for (condition, kept) in [
            ("n.kind = 'sixteen'", true),
            ("n.kind = 'seventeen'", false),
            ("n.kind IN ['nine', 'seven']", true),
            ("n.kind IN ['nine', 'eight']", false),
            ("n.kind IN ['nine', 'nine']", true),
        ] {
            let src = format!("MATCH (n:C) WHERE {condition} AND id(n) = 1 RETURN id(n)");
            assert_eq!(
                !looks_up(&read(db, &src, &Params::new()).0),
                kept,
                "{condition}"
            );
        }
        // Without the value, the counts allow one value 57 - 5 + 1 rows.
        let view = db.snapshot_read().unwrap();
        let src = "MATCH (n:C {kind: $k}) WHERE id(n) = 1 RETURN id(n)";
        let unknown = prepare_statement(&parse_statement(src).unwrap(), &view).unwrap();
        assert!(looks_up(&unknown));

        let pair = "MATCH (a:C {kind: 'seventeen'})-[r]->(b:C {kind: 'seventeen'})";
        let none = Params::new();
        let (two_ends, _) = read(db, &format!("{pair} RETURN id(r)"), &none);
        assert!(!looks_up(&two_ends));
        let (one_id, _) = read(db, &format!("{pair} WHERE id(b) = 1 RETURN id(r)"), &none);
        assert!(looks_up(&one_id), "{:?}", steps(&one_id));
    });
}

#[test]
fn the_start_is_the_equality_then_the_first_written_and_some_patterns_have_none() {
    with_graph(true, |db| {
        let given = params([("x", nth(db, 7)), ("xs", Value::List(vec![nth(db, 14)]))]);
        let start = |src: &str| {
            let view = db.snapshot_read().unwrap();
            let parsed = parse_statement(src).unwrap();
            let prepared = prepare_statement_with_values(&parsed, &view, &given).unwrap();
            let plan = render_plan(&prepared.physical);
            let mut node = &plan.segments[0];
            while let Some(child) = node.children.first() {
                node = child;
            }
            let ids = node.args.iter().find(|arg| arg.0 == "ids");
            (node.name.to_string(), ids.map(|arg| arg.1.clone()))
        };
        for (condition, source) in [
            ("id(a) IN $xs AND id(b) = $x", "[Equals(Parameter(\"x\"))]"),
            ("id(b) = $x AND id(a) = 1", "[Equals(Literal(Int(1)))]"),
            (
                "id(b) IN [2] AND id(a) IN $xs",
                "[In(Whole(Parameter(\"xs\")))]",
            ),
        ] {
            let src = format!("MATCH (a)-[r]->(b) WHERE {condition} RETURN id(r)");
            assert_eq!(start(&src).1.as_deref(), Some(source), "{condition}");
        }
        for src in [
            "MATCH (a:Nobody) WHERE id(a) = 1 RETURN id(a)",
            "MATCH (a)-[:R*1..2]->(b)-[:R*1..2]->(c) WHERE id(a) = 1 RETURN id(c)",
            "MATCH (a)-[:R*1..2 {u: a.u}]->(b) WHERE id(a) = 1 RETURN id(b)",
            "MATCH (a)-[r]->(b) WHERE id(r) = 1 RETURN id(b)",
            "MATCH (a) WITH a MATCH (a)-[r]->(b) WHERE id(b) = 1 RETURN id(r)",
            "MATCH (a) WHERE id(a) = 1 OR id(a) = 2 RETURN id(a)",
        ] {
            assert!(!start(src).0.starts_with("NodeById"), "{src}");
        }
    });
}

/// A cycle back to the node looked up does not test its id again.
#[test]
fn a_cycle_back_to_the_start_drops_the_id_condition() {
    with_graph(false, |db| {
        let view = db.snapshot_read().unwrap();
        for src in [
            "MATCH (a)-[r]->(b)-[s]->(a) WHERE id(a) = $x RETURN id(r)",
            "MATCH (a)-[r]->(b)-[:R*1..2]->(a) WHERE id(a) = $x RETURN id(r)",
        ] {
            let prepared = prepare_statement(&parse_statement(src).unwrap(), &view).unwrap();
            let plan = format!("{:?}", render_plan(&prepared.physical));
            assert_eq!(plan.matches("Parameter").count(), 1, "{plan}");
        }
    });
}

/// What was refused or left unplanned stays so.
#[test]
fn statements_refused_today_stay_refused() {
    with_graph(false, |db| {
        let view = db.snapshot_read().unwrap();
        let refused = |src: &str| {
            let parsed = parse_statement(src).expect(src);
            match prepare_statement(&parsed, &view) {
                Err(error) => error.to_string(),
                Ok(prepared) => format!("{:?}", steps(&prepared)),
            }
        };
        let unwound = "UNWIND [1] AS r MATCH (n) WHERE ID[n] = 1 RETURN n, r";
        assert_eq!(
            refused(&form(unwound, true)),
            refused(&form(unwound, false))
        );
        assert!(!refused(&form(unwound, true)).starts_with('['));
        let bridge = "MATCH (a), (b) WHERE ID[a] = 1 AND ID[b] = 2 CREATE (a)-[:R]->(b)";
        assert_eq!(refused(&form(bridge, true)), refused(&form(bridge, false)));
        assert!(refused(&form(bridge, true)).contains("Unsupported"));
    });
}

/// Runs the statements in one transaction and returns their rows, or the first error, and the
/// graph after.
fn write(statements: &[&str], by_id: bool, params: &Params) -> (Vec<String>, Vec<String>) {
    let mut out = (Vec::new(), Vec::new());
    with_graph(false, |db| {
        let write = db.begin_write().unwrap();
        for template in statements {
            let src = form(template, by_id);
            let parsed = parse_statement(&src).expect(&src);
            let prepared =
                prepare_write_statement_with_values(&parsed, &write, params).expect(&src);
            assert_eq!(looks_up(&prepared), by_id, "{src}");
            let topology = StoreProductTopology::new(write.local_read());
            let governor = MemoryGovernor::new(1 << 24);
            let result = execute_write(
                &prepared.physical,
                &prepared.scopes,
                &topology,
                &db.catalog().unwrap(),
                &write,
                params,
                db.database_id(),
                &governor,
                Caps::default(),
                None,
                None,
            );
            match result {
                Ok(result) => out.0.extend(sorted(&result)),
                Err(error) => {
                    out.0.push(format!("{:?}", error.code()));
                    return;
                }
            }
        }
        write.commit().unwrap();
        for src in [
            "MATCH (n) RETURN id(n), labels(n), n.u, n.group, n.seen",
            "MATCH (a)-[r]->(b) RETURN id(a), id(r), type(r), id(b)",
        ] {
            out.1.extend(read(db, src, params).1);
        }
    });
    out
}

#[test]
fn writes_leave_the_same_graph() {
    let ids = Value::List(vec![int(2), int(8), int(9), int(999)]);
    let given = params([("xs", ids), ("x", int(8))]);
    let statements: [&[&str]; 7] = [
        &["MATCH (n) WHERE ID[n] IN $xs SET n.seen = 1 RETURN id(n)"],
        &["MATCH (n) WHERE ID[n] = $x REMOVE n.group"],
        &["MATCH (a)-[r]->(b) WHERE ID[b] = $x DELETE r"],
        &["MATCH (n) WHERE ID[n] IN $xs DETACH DELETE n"],
        &["MATCH (a) WHERE ID[a] IN $xs CREATE (a)-[:T]->(:C {u: 100})"],
        // Deleted in the transaction, it is not found again in it.
        &[
            "MATCH (n) WHERE ID[n] = $x DETACH DELETE n",
            "MATCH (n) WHERE ID[n] IN $xs SET n.seen = 1 RETURN id(n)",
        ],
        &["MATCH (n) WHERE ID[n] = $x DELETE n"],
    ];
    for statements in statements {
        let old = write(statements, false, &given);
        assert_eq!(write(statements, true, &given), old, "{statements:?}");
        assert!(!old.0.is_empty() || !old.1.is_empty());
    }
}
