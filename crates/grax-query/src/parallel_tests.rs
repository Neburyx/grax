use std::cell::Cell;
use std::collections::HashMap;

use grax_core::{CancellationToken, MemoryGovernor, PropMap, Value};
use grax_storage::{Database, RefCatalog};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_topology::StoreProductTopology;
use grax_traverse::control_test::take_group_openings;
use grax_traverse::{Caps, Folded, TraverseError};

use super::Failed;
use crate::node_grouping::tests::PROVEN;
use crate::{execute_on_threads, parse_statement, prepare_statement, ExecError};

thread_local! {
    /// Stands in for [`super::LEADING_ROWS`].
    pub(super) static LEADING: Cell<Option<u64>> = const { Cell::new(None) };
    pub(super) static FAILING: Cell<&'static [usize]> = const { Cell::new(&[]) };
    pub(super) static CANCEL_AT: Cell<Option<usize>> = const { Cell::new(None) };
    /// The parts this thread has taken in.
    pub(super) static PARTS: Cell<u64> = const { Cell::new(0) };
    /// The split folds this thread has gone back to folding itself.
    pub(super) static REFUSALS: Cell<u64> = const { Cell::new(0) };
    /// The node records the threads of this thread's last split fold asked for.
    pub(super) static RECORD_READS: Cell<u64> = const { Cell::new(0) };
}

/// The part's fold, or for a chunk that is to fail an error that says which it is.
pub(super) fn failed(
    failing: &[usize],
    chunk: usize,
    part: Result<Folded, Failed>,
) -> Result<Folded, Failed> {
    match failing.iter().position(|&at| at == chunk) {
        Some(0) => Err(Failed::Error(TraverseError::Dangling("lower chunk"))),
        Some(_) => Err(Failed::Error(TraverseError::Dangling("higher chunk"))),
        None => part,
    }
}

/// Cancels the statement as a worker comes to the chunk `at`.
pub(super) fn cancel(at: Option<usize>, chunk: usize, token: &Option<CancellationToken>) {
    if let Some(token) = token.as_ref().filter(|_| at == Some(chunk)) {
        token.cancel();
    }
}

const PEOPLE: i64 = 600;

/// People who each made two to four of 97 films, so that the films are met from every chunk.
fn films(body: impl FnOnce(&Database)) {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("parallel").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    let write = db.begin_write().unwrap();
    let person = write.intern_label("Person").unwrap();
    let film = write.intern_label("Film").unwrap();
    let made = write.intern_reltype("MADE").unwrap();
    let name = write.intern_propkey("name").unwrap();
    let year = write.intern_propkey("year").unwrap();
    let code = write.intern_propkey("code").unwrap();
    let mixed = write.intern_propkey("mixed").unwrap();
    let weight = write.intern_propkey("weight").unwrap();
    // Values that group together without being the same, and two that do not.
    let kinds = [
        Value::Int(1),
        Value::Float(1.0),
        Value::Float(f64::NAN),
        Value::Float(-0.0),
        Value::Float(0.0),
        Value::Float(2.5),
    ];
    let films: Vec<_> = (0..97i64)
        .map(|i| {
            let of = kinds[usize::try_from(i % 6).unwrap()].clone();
            let props = PropMap::from([(year, Value::Int(1900 + i % 13)), (mixed, of)]);
            write.create_node(vec![film], props).unwrap()
        })
        .collect();
    for i in 0..PEOPLE {
        let props = PropMap::from([
            (name, Value::Int(i % 29)),
            (code, Value::Int(i)),
            (weight, Value::Float(0.1 * i as f64)),
        ]);
        let from = write.create_node(vec![person], props).unwrap();
        for k in 0..2 + i % 3 {
            let to = films[usize::try_from((i * 7 + k * 31) % 97).unwrap()];
            write.create_edge(from, to, made, PropMap::new()).unwrap();
        }
    }
    write.commit().unwrap();
    body(db);
}

/// The rows of `src` on `threads` threads, and how many parts were taken in.
fn run(
    db: &Database,
    src: &str,
    threads: usize,
    memory: usize,
    cancel: Option<&CancellationToken>,
) -> (Result<String, ExecError>, u64) {
    let read = db.snapshot_read().unwrap();
    let prepared = prepare_statement(&parse_statement(src).unwrap(), &read).unwrap();
    let topology = StoreProductTopology::new(read);
    let catalog = RefCatalog::new(topology.read());
    let params = HashMap::from([(
        "years".to_owned(),
        Value::List(vec![Value::Int(1901), Value::Int(1905)]),
    )]);
    let governor = MemoryGovernor::new(memory);
    PARTS.set(0);
    let result = execute_on_threads(
        threads,
        &prepared.physical,
        &prepared.scopes,
        &topology,
        &catalog,
        &params,
        db.database_id(),
        &governor,
        Caps::default(),
        cancel,
        None,
    )
    .map(|result| format!("{:?}", result.rows));
    assert_eq!(governor.in_use(), 0, "{src}");
    (result, PARTS.get())
}

const QUERIES: [&str; 6] = [
    "MATCH (f:Film) RETURN f.year AS year, count(*)",
    "MATCH (p:Person)-[:MADE]->(f:Film) \
     WITH p.name AS name, count(*) AS films RETURN count(*), sum(films), max(films)",
    "MATCH (p:Person)-[:MADE]->(f:Film) RETURN f.year, count(*), min(p.name), max(p.name), \
     sum(p.name), avg(p.name), count(p.name)",
    "MATCH (p:Person)-[:MADE]->(f:Film) RETURN count(*), min(f.year)",
    "MATCH (p:Person)-[:MADE]->(f:Film) RETURN f.year, collect(p.name)",
    "MATCH (p:Person)-[:MADE]->(f:Film) WHERE f.year > 1903 RETURN f, count(*)",
];

#[test]
fn any_number_of_threads_gives_the_rows_of_one() {
    films(|db| {
        LEADING.set(Some(16));
        for src in QUERIES {
            let (one, parts) = run(db, src, 1, 1 << 26, None);
            assert_eq!(parts, 0);
            for threads in [2, 4, 8] {
                REFUSALS.set(0);
                let (many, parts) = run(db, src, threads, 1 << 26, None);
                assert_eq!(many.as_ref().unwrap(), one.as_ref().unwrap(), "{src}");
                assert!(parts > 1, "{src}: {parts} parts");
                assert_eq!(REFUSALS.get(), 0, "{src}");
            }
        }
        LEADING.set(None);
        // Under the leading rows, one thread does it all.
        assert_eq!(run(db, QUERIES[1], 8, 1 << 26, None).1, 0);
    });
}

/// Nodes of different parts have keys that are equal without being the same.
#[test]
fn equal_keys_of_different_nodes_are_one_group_and_floats_add_alike_on_any_threads() {
    films(|db| {
        LEADING.set(Some(16));
        let exact = "MATCH (p:Person)-[:MADE]->(f:Film) \
                     RETURN f.mixed, count(*), min(p.code), max(f.mixed)";
        let float = "MATCH (p:Person)-[:MADE]->(f:Film) \
                     RETURN f.mixed, sum(p.weight), avg(p.weight)";
        let (one, _) = run(db, exact, 1, 1 << 26, None);
        let (two, _) = run(db, float, 2, 1 << 26, None);
        let (one, two) = (one.unwrap(), two.unwrap());
        for threads in [2, 4, 8] {
            REFUSALS.set(0);
            let (many, parts) = run(db, exact, threads, 1 << 26, None);
            assert_eq!(many.unwrap(), one, "{threads}");
            assert!(parts > 1, "{parts} parts");
            assert_eq!(run(db, float, threads, 1 << 26, None).0.unwrap(), two);
            assert_eq!(REFUSALS.get(), 0);
        }
        LEADING.set(None);
    });
}

#[test]
fn a_list_parameter_keeps_the_fold_on_one_thread() {
    films(|db| {
        LEADING.set(Some(16));
        let src = "MATCH (p:Person)-[:MADE]->(f:Film) WHERE f.year IN $years RETURN count(*)";
        let (one, _) = run(db, src, 1, 1 << 26, None);
        let (many, parts) = run(db, src, 4, 1 << 26, None);
        assert_eq!(many.unwrap(), one.unwrap());
        assert_eq!(parts, 0);
    });
}

#[test]
fn memory_refused_to_the_parts_gives_the_answer_of_one_thread() {
    films(|db| {
        LEADING.set(Some(16));
        let src = QUERIES[5];
        let expected = run(db, src, 1, 1 << 26, None).0.unwrap();
        let (mut answered, mut fell_back) = (0, 0);
        for memory in (4_000..400_000).step_by(1_999) {
            let (one, _) = run(db, src, 1, memory, None);
            if one.is_err() {
                continue;
            }
            REFUSALS.set(0);
            let (many, _) = run(db, src, 4, memory, None);
            assert_eq!(many.unwrap(), expected, "memory {memory}");
            answered += 1;
            fell_back += REFUSALS.get();
        }
        assert!(
            fell_back > 0 && answered > fell_back,
            "{answered} {fell_back}"
        );
    });
}

#[test]
fn the_error_of_the_lowest_chunk_and_a_cancel_end_a_split_fold() {
    films(|db| {
        LEADING.set(Some(16));
        // Whichever thread finishes first, the lower of the two chunks names the error.
        FAILING.set(&[20, 21]);
        for _ in 0..20 {
            let (result, _) = run(db, QUERIES[1], 8, 1 << 26, None);
            let error = result.unwrap_err().to_string();
            assert!(error.contains("lower chunk"), "{error}");
        }
        FAILING.set(&[]);

        // Cancelled by a worker, so after the workers have started.
        let token = CancellationToken::new();
        CANCEL_AT.set(Some(20));
        let (result, _) = run(db, QUERIES[1], 4, 1 << 26, Some(&token));
        CANCEL_AT.set(None);
        assert!(token.is_cancelled());
        assert!(matches!(
            result,
            Err(ExecError::Traverse(TraverseError::Cancelled))
        ));
    });
}

#[test]
fn the_parts_answer_a_label_test_from_the_shared_set() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("parallel").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    let write = db.begin_write().unwrap();
    let a = write.intern_label("A").unwrap();
    let b = write.intern_label("B").unwrap();
    let r = write.intern_reltype("R").unwrap();
    // More `:B` than `:A`, so that the statement starts at `:A` and tests `:B` at the far end.
    for _ in 0..500 {
        write.create_node(vec![b], PropMap::new()).unwrap();
    }
    for _ in 0..3000 {
        let to = write.create_node(vec![b], PropMap::new()).unwrap();
        let from = write.create_node(vec![a], PropMap::new()).unwrap();
        write.create_edge(from, to, r, PropMap::new()).unwrap();
    }
    write.commit().unwrap();
    LEADING.set(Some(16));
    let src = "MATCH (x:A)-[:R]->(y:B) RETURN count(*)";
    let (one, _) = run(db, src, 1, 1 << 26, None);
    let (many, parts) = run(db, src, 4, 1 << 26, None);
    LEADING.set(None);
    assert_eq!(many.unwrap(), one.unwrap());
    assert!(parts > 1, "{parts} parts");
    // Those of the leading chunk, which has fewer tests than build a set.
    let reads = RECORD_READS.get();
    assert!(reads <= 64, "{reads} node records read");
}

#[test]
fn the_groups_of_a_unique_key_are_opened_directly_after_the_parts() {
    films(|db| {
        let job = db.create_index_named("Person", "code").unwrap().job_id;
        db.run_index_job_segment(job, u64::MAX).unwrap();

        LEADING.set(Some(16));
        let src = "MATCH (p:Person)-[:MADE]->(f:Film) RETURN p.code, count(*)";
        let (one, _) = run(db, src, 1, 1 << 26, None);
        PROVEN.set(None);
        take_group_openings();
        let (many, parts) = run(db, src, 4, 1 << 26, None);
        LEADING.set(None);
        assert_eq!(many.unwrap(), one.unwrap());
        assert!(parts > 1, "{parts} parts");
        assert_eq!(PROVEN.get(), Some(0));
        assert_eq!(take_group_openings(), (600, 0));
    });
}

/// The parts read the records as one scan would, and give what the label counts.
#[test]
fn a_label_read_from_its_records_splits_and_gives_the_rows_of_one() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("parallel").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    let write = db.begin_write().unwrap();
    let label = write.intern_label("T").unwrap();
    let kind = write.intern_propkey("kind").unwrap();
    for i in 0..3000i64 {
        let props = PropMap::from([(kind, Value::Int(i % 7))]);
        write.create_node(vec![label], props).unwrap();
    }
    write.commit().unwrap();
    LEADING.set(Some(16));
    let src = "MATCH (t:T) RETURN t.kind AS kind, count(*) ORDER BY kind";
    let (one, _) = run(db, src, 1, 1 << 26, None);
    for threads in [2, 4, 8] {
        REFUSALS.set(0);
        let (many, parts) = run(db, src, threads, 1 << 26, None);
        assert_eq!(many.as_ref().unwrap(), one.as_ref().unwrap());
        assert!(parts > 1, "{parts} parts");
        assert_eq!(REFUSALS.get(), 0);
    }
    LEADING.set(None);
}

#[test]
fn a_count_that_the_parts_did_not_reach_matters_once_one_took_the_pass() {
    let scanned = super::Scanned::default();
    scanned.add((7, false));
    assert!(scanned.agrees_with(9));
    scanned.add((1, true));
    assert!(!scanned.agrees_with(9));
    assert!(scanned.agrees_with(8));
}
