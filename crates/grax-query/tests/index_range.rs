//! An index seek reads its candidates as the plan pulls them: the plan picks it, the rows and their
//! order are the index's, a long range holds only its cursor's charge, and it ends with the rows
//! that are wanted.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::num::NonZeroUsize;

use grax_core::{
    CancellationToken, ErrorCode, LabelId, MemoryGovernor, MemoryOwner, NodeId, PropKeyId, PropMap,
    ResultCell, RowBatch, Value,
};
use grax_index::PropIndex;
use grax_query::{
    bind_statement, execute_chunked_into_sink, execute_profile, execute_write_and_commit,
    lower_physical, lower_statement, parse_statement, push_down_filters, render_plan,
    select_seed_and_order, BoundStatement, ChunkSink, ExecError, PhysicalParsedStatement,
    ProfileOutcome, ProfiledNode, Slot,
};
use grax_storage::{Database, SegmentOutcome, StoreGraphStats};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_topology::StoreProductTopology;
use grax_traverse::cursor_liveness::{live_cursors, take_mutation_samples};
use grax_traverse::{Caps, NoProfile, TraverseError};

struct People {
    owned: OwnedTemporaryDatabase<Database>,
    _authority: TemporaryCleanupAuthority,
    k: PropKeyId,
    /// `(k, name, node id)` in creation order; each node's `u` is its place here.
    nodes: Vec<(i64, String, u64)>,
}

/// `count` people, each with an indexed `k` and `name` and a `u` of its own. `key` gives the `i`th
/// person's values.
fn people(tag: &'static str, count: i64, key: impl Fn(i64) -> (i64, String)) -> People {
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    let w = db.begin_write().unwrap();
    let person: LabelId = w.intern_label("Person").unwrap();
    let k = w.intern_propkey("k").unwrap();
    let name = w.intern_propkey("name").unwrap();
    let u = w.intern_propkey("u").unwrap();
    let mut nodes = Vec::new();
    for i in 0..count {
        let (value, text) = key(i);
        let props: PropMap = [
            (k, Value::Int(value)),
            (name, Value::Str(text.clone())),
            (u, Value::Int(i)),
        ]
        .into_iter()
        .collect();
        let id = w.create_node(vec![person], props).unwrap();
        nodes.push((value, text, id.0));
    }
    w.commit().unwrap();
    for property in ["k", "name"] {
        let job = db.create_index_named("Person", property).unwrap().job_id;
        let outcome = db.run_index_job_segment(job, u64::MAX).unwrap();
        assert_eq!(outcome, SegmentOutcome::Completed);
    }
    People {
        owned,
        _authority: authority,
        k,
        nodes,
    }
}

fn plan(db: &Database, src: &str) -> (PhysicalParsedStatement, Vec<BTreeMap<String, Slot>>) {
    let parsed = parse_statement(src).expect("must parse");
    let catalog = db.catalog().unwrap();
    let bound = bind_statement(&parsed, &catalog).expect("must bind");
    let logical = lower_statement(&bound);
    let (scopes, carried): (Vec<BTreeMap<String, Slot>>, Vec<BTreeSet<Slot>>) =
        match &bound.statement {
            BoundStatement::Query(q) => q
                .segments
                .iter()
                .map(|s| (s.scope.clone(), s.carried.clone()))
                .unzip(),
            _ => (Vec::new(), Vec::new()),
        };
    let pushed = push_down_filters(logical, &scopes);
    let view = db.snapshot_read().unwrap();
    let stats = StoreGraphStats::new(&view);
    let index = PropIndex::new(&view);
    let seeded =
        select_seed_and_order(pushed, &carried, &stats, &catalog, &index).expect("plan ok");
    (lower_physical(seeded, &index), scopes)
}

fn assert_seeks(physical: &PhysicalParsedStatement, src: &str) {
    let shown = render_plan(physical).to_string();
    assert!(shown.contains("IndexSeekScan"), "{src}: {shown}");
}

/// Collects the integers of the first column, calling `during` on each batch.
struct Sink<F> {
    columns: usize,
    seen: Vec<i64>,
    during: F,
}

impl<F: FnMut()> ChunkSink for Sink<F> {
    fn columns(&mut self, columns: Vec<String>) {
        self.columns = columns.len();
    }

    fn batch(&mut self, batch: RowBatch) {
        for row in batch.rows() {
            match &row[0] {
                ResultCell::Value(Value::Int(n)) => self.seen.push(*n),
                other => panic!("expected an integer, got {other:?}"),
            }
        }
        (self.during)();
    }
}

/// Streams `src`, which must seek, in batches of `batch` rows.
fn stream(
    db: &Database,
    src: &str,
    params: &HashMap<String, Value>,
    governor: &MemoryGovernor,
    cancel: Option<CancellationToken>,
    batch: usize,
    during: impl FnMut(),
) -> (Result<(), ExecError>, Vec<i64>) {
    let (physical, scopes) = plan(db, src);
    assert_seeks(&physical, src);
    let topology = StoreProductTopology::new(db.snapshot_read().unwrap());
    let catalog = db.catalog().unwrap();
    let mut sink = Sink {
        columns: 0,
        seen: Vec::new(),
        during,
    };
    let result = execute_chunked_into_sink(
        &physical,
        &scopes,
        &topology,
        &catalog,
        params,
        db.database_id(),
        governor,
        Caps::default(),
        cancel,
        NonZeroUsize::new(batch).unwrap(),
        &NoProfile,
        &mut sink,
    );
    assert_eq!(sink.columns, 1, "the columns come first");
    (result, sink.seen)
}

#[test]
fn the_benchmark_range_statement_picks_the_index_seek() {
    let p = people("range-plan", 3000, |i| (i, format!("n{i}")));
    for src in [
        "MATCH (n:Person) WHERE n.k >= 10 AND n.k < 1010 RETURN count(*) AS n",
        "MATCH (n:Person) WHERE n.k >= $lo AND n.k < $hi RETURN count(*) AS n",
    ] {
        let (physical, _) = plan(p.owned.handle(), src);
        assert_seeks(&physical, src);
    }
    p.owned.close().unwrap();
}

#[test]
fn a_seek_answers_in_the_indexes_order() {
    // Keys repeat and run against the creation order, so value order differs from id order.
    let names = ["bo", "ada", "al", "cy", "abe"];
    let p = people("range-order", 60, |i| {
        ((59 - i) % 13, names[(i % 5) as usize].to_string())
    });
    let db = p.owned.handle();
    // What the index gives: by the sought value, then by node id. Each row is told by its `u`.
    let by_key = |keep: &dyn Fn(i64) -> bool| {
        let mut rows: Vec<(i64, u64, i64)> = (0..)
            .zip(&p.nodes)
            .filter(|(_, (k, _, _))| keep(*k))
            .map(|(u, (k, _, id))| (*k, *id, u))
            .collect();
        rows.sort();
        rows.into_iter().map(|(_, _, u)| u).collect::<Vec<i64>>()
    };
    let by_name = |keep: &dyn Fn(&str) -> bool| {
        let mut rows: Vec<(&str, u64, i64)> = (0..)
            .zip(&p.nodes)
            .filter(|(_, (_, name, _))| keep(name))
            .map(|(u, (_, name, id))| (name.as_str(), *id, u))
            .collect();
        rows.sort();
        rows.into_iter().map(|(_, _, u)| u).collect::<Vec<i64>>()
    };
    let cases: [(&str, Vec<i64>); 7] = [
        ("n.k = 5", by_key(&|k| k == 5)),
        ("n.k >= 3 AND n.k < 9", by_key(&|k| (3..9).contains(&k))),
        ("n.k > 3", by_key(&|k| k > 3)),
        ("n.k <= 4", by_key(&|k| k <= 4)),
        (
            "n.k >= 2 AND n.k >= 4 AND n.k < 8",
            by_key(&|k| (4..8).contains(&k)),
        ),
        ("n.name = 'al'", by_name(&|n| n == "al")),
        ("n.name STARTS WITH 'a'", by_name(&|n| n.starts_with('a'))),
    ];
    for (predicate, expected) in cases {
        let src = format!("MATCH (n:Person) WHERE {predicate} RETURN n.u AS u");
        let gov = MemoryGovernor::new(1 << 20);
        let (result, seen) = stream(db, &src, &HashMap::new(), &gov, None, 7, || {});
        result.unwrap();
        assert!(!expected.is_empty(), "{predicate}");
        assert_eq!(seen, expected, "{predicate}");
    }
    p.owned.close().unwrap();
}

const LONG: &str = "MATCH (n:Person) WHERE n.k >= 0 AND n.k < $hi RETURN n.k AS k";

fn below(hi: i64) -> HashMap<String, Value> {
    HashMap::from([("hi".to_string(), Value::Int(hi))])
}

#[test]
fn a_long_range_holds_one_cursor_and_no_more_the_longer_it_is() {
    let p = people("range-charge", 4000, |i| (i, String::new()));
    let db = p.owned.handle();
    let most_held = |hi: i64| {
        let gov = MemoryGovernor::new(1 << 20);
        let mut held = Vec::new();
        let (result, seen) = stream(db, LONG, &below(hi), &gov, None, 100, || {
            held.push((live_cursors(), gov.in_use_by(MemoryOwner::Query)));
        });
        result.unwrap();
        assert_eq!(seen.len() as i64, hi);
        // The cursor is open and charged while rows are still to come. The batch in hand is
        // charged apart, to the output.
        let (first_live, first_bytes) = held[0];
        assert_eq!(first_live, 1);
        assert!(first_bytes > 0);
        assert_eq!((live_cursors(), gov.in_use()), (0, 0), "released");
        held.iter().map(|(_, bytes)| *bytes).max().unwrap()
    };
    assert_eq!(most_held(4000), most_held(400));
    p.owned.close().unwrap();
}

#[test]
fn a_seek_the_budget_cannot_open_is_refused_before_any_row() {
    let p = people("range-refused", 10, |i| (i, String::new()));
    let db = p.owned.handle();
    let gov = MemoryGovernor::new(1024);
    let mut batches = 0;
    let (result, _) = stream(db, LONG, &below(10), &gov, None, 100, || batches += 1);
    let refused = result.expect_err("the cursor does not fit");
    assert_eq!(refused.code(), ErrorCode::ResourceLimit, "{refused:?}");
    assert_eq!(batches, 0);
    assert_eq!((live_cursors(), gov.in_use()), (0, 0));
    // A seek that is never pulled opens nothing, so it fits.
    let none = format!("{LONG} LIMIT 0");
    let (result, seen) = stream(db, &none, &below(10), &gov, None, 100, || {});
    result.unwrap();
    assert!(seen.is_empty());
    p.owned.close().unwrap();
}

#[test]
fn a_cancel_during_a_range_ends_it_and_releases_the_cursor() {
    let p = people("range-cancel", 2000, |i| (i, String::new()));
    let gov = MemoryGovernor::new(1 << 20);
    let cancel = CancellationToken::new();
    let during = cancel.clone();
    let (result, seen) = stream(
        p.owned.handle(),
        LONG,
        &below(2000),
        &gov,
        Some(cancel),
        100,
        || {
            assert_eq!(live_cursors(), 1);
            during.cancel();
        },
    );
    assert!(
        matches!(result, Err(ExecError::Traverse(TraverseError::Cancelled))),
        "{result:?}"
    );
    assert_eq!(seen.len(), 100);
    assert_eq!((live_cursors(), gov.in_use()), (0, 0));
    p.owned.close().unwrap();
}

/// The `(rows, work)` of the profiled index seek under `src`.
fn seek_profile(db: &Database, src: &str) -> (u64, u64) {
    fn find(node: &ProfiledNode) -> Option<(u64, u64)> {
        if node.name == "IndexSeekScan" {
            return Some((node.rows, node.work));
        }
        node.children.iter().find_map(find)
    }
    let (physical, scopes) = plan(db, src);
    let topology = StoreProductTopology::new(db.snapshot_read().unwrap());
    let catalog = db.catalog().unwrap();
    let gov = MemoryGovernor::new(1 << 20);
    let outcome = execute_profile(
        &physical,
        &scopes,
        &topology,
        &catalog,
        &HashMap::new(),
        db.database_id(),
        &gov,
        Caps::default(),
    );
    let ProfileOutcome::Complete { plan, .. } = outcome else {
        panic!("{src}: {outcome:?}");
    };
    plan.segments.iter().find_map(find).expect("an index seek")
}

#[test]
fn a_limit_ends_the_read() {
    let p = people("range-limit", 500, |i| (i, String::new()));
    let db = p.owned.handle();
    let all = "MATCH (n:Person) WHERE n.k >= 0 RETURN n.k AS k";
    // One unit of work for the candidate read, one for the predicate checked on it.
    assert_eq!(seek_profile(db, all), (500, 1000));
    assert_eq!(seek_profile(db, &format!("{all} LIMIT 3")), (3, 6));
    p.owned.close().unwrap();
}

/// Runs `src`, which must seek, and commits it. The answer is how many cursors were open at each
/// change it made.
fn write(db: &Database, src: &str) -> Vec<usize> {
    let (physical, scopes) = plan(db, src);
    assert_seeks(&physical, src);
    let gov = MemoryGovernor::new(1 << 20);
    take_mutation_samples();
    execute_write_and_commit(
        &physical,
        &scopes,
        db.begin_write().unwrap(),
        &HashMap::new(),
        db.database_id(),
        &gov,
        Caps::default(),
        None,
        None,
    )
    .unwrap();
    assert_eq!(gov.in_use(), 0);
    take_mutation_samples()
}

/// The `k` of each person of `p` that is still stored, in creation order.
fn keys(p: &People) -> Vec<i64> {
    let db = p.owned.handle();
    let view = db.snapshot_read().unwrap();
    p.nodes
        .iter()
        .filter_map(|(_, _, id)| view.node(NodeId(*id), db.database_id()).unwrap())
        .map(|node| match node.props.get(&p.k) {
            Some(Value::Int(k)) => *k,
            other => panic!("expected an integer, got {other:?}"),
        })
        .collect()
}

#[test]
fn a_write_under_a_range_changes_each_node_once_with_the_cursor_closed() {
    let p = people("range-write", 20, |i| (i, String::new()));
    let db = p.owned.handle();
    // Each new key is inside the range again.
    let samples = write(
        db,
        "MATCH (n:Person) WHERE n.k >= 0 AND n.k < 1000 SET n.k = n.k + 100",
    );
    assert_eq!(samples, vec![0; 20]);
    assert_eq!(keys(&p), (100..120).collect::<Vec<_>>());
    // A `LIMIT` leaves the range unfinished when the write starts.
    let samples = write(
        db,
        "MATCH (n:Person) WHERE n.k >= 0 WITH n LIMIT 2 SET n.k = n.k + 1000",
    );
    assert_eq!(samples, vec![0; 2]);
    let mut expected: Vec<i64> = (100..120).collect();
    expected[0] += 1000;
    expected[1] += 1000;
    assert_eq!(keys(&p), expected);
    p.owned.close().unwrap();
}

#[test]
fn a_delete_under_a_limited_range_starts_with_the_cursor_closed() {
    let p = people("range-delete", 6, |i| (i, String::new()));
    let db = p.owned.handle();
    let samples = write(
        db,
        "MATCH (n:Person) WHERE n.k >= 0 WITH n LIMIT 2 DELETE n",
    );
    assert_eq!(samples, vec![0; 2]);
    assert_eq!(keys(&p), [2, 3, 4, 5]);
    let w = db.begin_write().unwrap();
    let knows = w.intern_reltype("KNOWS").unwrap();
    w.create_edge(
        NodeId(p.nodes[2].2),
        NodeId(p.nodes[5].2),
        knows,
        PropMap::new(),
    )
    .unwrap();
    w.commit().unwrap();
    let samples = write(
        db,
        "MATCH (n:Person) WHERE n.k >= 0 WITH n LIMIT 2 DETACH DELETE n",
    );
    // One change for each node, which takes its relationships with it.
    assert_eq!(samples, vec![0; 2]);
    assert_eq!(keys(&p), [4, 5]);
    assert_eq!(db.snapshot_read().unwrap().edge_count().unwrap(), 0);
    p.owned.close().unwrap();
}

#[test]
fn a_create_straight_over_a_repeated_seek_makes_each_pair_once() {
    let p = people("range-apply", 8, |i| (i, String::new()));
    let db = p.owned.handle();
    let src = "MATCH (a:Person), (b:Person) \
               WHERE a.k >= 0 AND a.k < 3 AND b.k >= 5 AND b.k < 7 \
               CREATE (a)-[:KNOWS]->(b)";
    let w = db.begin_write().unwrap();
    w.intern_reltype("KNOWS").unwrap();
    w.commit().unwrap();
    // The `CREATE` reads the applied seek itself, with nothing between them.
    let shown = render_plan(&plan(db, src).0).to_string();
    let below_create = shown
        .lines()
        .skip_while(|line| !line.trim_start().starts_with("Create"))
        .nth(1)
        .unwrap_or_else(|| panic!("{shown}"));
    assert!(
        below_create.trim_start().starts_with("ApplySeek"),
        "{shown}"
    );
    assert_eq!(write(db, src), vec![0; 6]);
    assert_eq!(db.snapshot_read().unwrap().edge_count().unwrap(), 6);
    p.owned.close().unwrap();
}
