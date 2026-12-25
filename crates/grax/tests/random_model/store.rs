//! The same graph in a database, run through the public interface only.

use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, Instant};

use grax::{params, CancellationToken, Database, ErrorCode, ResultCell, Value};
use grax_core::StatementOutcome;
use grax_storage::IndexState;
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};

use crate::*;

pub const INDEXES: [(&str, &str); 4] = [("A", "k"), ("B", "k"), ("A", "j"), ("B", "j")];

pub struct Store(pub OwnedTemporaryDatabase<Database>);

/// A panic inside a statement is a wrong answer, to be reported with the statement like any other.
pub fn caught<T>(run: impl FnOnce() -> Result<T, grax::Error>) -> Result<T, ErrorCode> {
    match std::panic::catch_unwind(std::panic::AssertUnwindSafe(run)) {
        Ok(result) => result.map_err(|e| e.code()),
        Err(_) => Err(ErrorCode::InternalError),
    }
}

impl Store {
    pub fn new(indexes: &[(&str, &str)], graph: &Graph) -> Store {
        let target = TemporaryDatabaseTarget::reserve("random-model").unwrap();
        let authority = TemporaryCleanupAuthority::new(target);
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let store = Store(owned);
        for (label, key) in indexes {
            let ddl = format!("CREATE INDEX ON :{label}({key})");
            store.outcome(&ddl).expect("create index");
        }
        if graph.nodes.iter().any(Option::is_some) {
            store.run(&graph.create_text()).expect("create the graph");
        }
        let started = Instant::now();
        while store
            .0
            .handle()
            .indexes()
            .expect("indexes")
            .value()
            .iter()
            .any(|i| i.state != IndexState::Online)
        {
            assert!(started.elapsed() < Duration::from_secs(60), "index build");
            std::thread::sleep(Duration::from_millis(1));
        }
        store
    }

    pub fn outcome(&self, src: &str) -> Result<StatementOutcome, ErrorCode> {
        let session = self.0.handle().session();
        caught(|| {
            session.run_statement_controlled(src, params! {}, &CancellationToken::new(), None)
        })
    }

    /// The rows, sorted; a cell that is not a null, an integer or a list of integers panics.
    pub fn run(&self, src: &str) -> Result<Vec<Vec<V>>, ErrorCode> {
        let result = caught(|| self.0.handle().session().run(src, params! {}));
        let int = |v: &Value| match v {
            Value::Int(i) => *i,
            other => panic!("not an integer: {other:?} from {src}"),
        };
        let mut rows: Vec<Vec<V>> = result?
            .rows
            .iter()
            .map(|row| {
                row.iter()
                    .map(|cell| match cell {
                        ResultCell::Value(Value::Null) => V::Null,
                        ResultCell::Value(Value::Int(i)) => V::Int(*i),
                        ResultCell::Value(Value::List(l)) => V::List(l.iter().map(int).collect()),
                        ResultCell::List(l) => V::List(
                            l.iter()
                                .map(|c| match c {
                                    ResultCell::Value(v) => int(v),
                                    other => panic!("not a value: {other:?} from {src}"),
                                })
                                .collect(),
                        ),
                        other => panic!("unexpected cell {other:?} from {src}"),
                    })
                    .collect()
            })
            .collect();
        rows.sort();
        Ok(rows)
    }

    /// The whole stored graph in the canonical form of [`Graph::canonical`], reading the property
    /// names that `expected` holds beside the usual ones.
    pub fn canonical(&self, expected: &Graph) -> Vec<String> {
        let rows = |src: &str| self.run(src).unwrap_or_else(|e| panic!("{e:?}: {src}"));
        let mut graph = Graph::default();
        let mut at = BTreeMap::new();
        let mut keys = BTreeSet::from(["uid", "k", "j", "l", "x"]);
        for node in expected.nodes.iter().flatten() {
            keys.extend(node.props.keys());
        }
        let items: Vec<String> = keys.iter().map(|k| format!("n.{k}")).collect();
        for row in rows(&format!("MATCH (n) RETURN id(n), {}", items.join(", "))) {
            let mut node = Node::default();
            for (&key, value) in keys.iter().zip(&row[1..]) {
                if *value != V::Null {
                    node.props.insert(key, value.clone());
                }
            }
            at.insert(row[0].clone(), graph.nodes.len());
            graph.nodes.push(Some(node));
        }
        for label in LABELS {
            for row in rows(&format!("MATCH (n:{label}) RETURN id(n)")) {
                let node = graph.nodes[at[&row[0]]].as_mut().expect("node");
                node.labels.insert(label);
            }
        }
        for ty in TYPES {
            let query = format!("MATCH (a)-[r:{ty}]->(b) RETURN id(a), id(b), r.eid, r.w");
            for row in rows(&query) {
                let mut props = Props::new();
                for (key, value) in ["eid", "w"].into_iter().zip(&row[2..]) {
                    if *value != V::Null {
                        props.insert(key, value.clone());
                    }
                }
                let (from, to) = (at[&row[0]], at[&row[1]]);
                graph.rels.push(Some(Rel {
                    ty,
                    from,
                    to,
                    props,
                }));
            }
        }
        graph.canonical()
    }

    pub fn close(self) {
        self.0.close().unwrap();
    }
}
