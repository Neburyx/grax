#![cfg(test)]

use std::cell::Cell;
use std::collections::HashMap;
use std::num::NonZeroUsize;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use grax_core::{CancellationToken, MemoryGovernor, PropMap, Value};
use grax_storage::{Database, RefCatalog};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_topology::StoreProductTopology;
use grax_traverse::control_test::take_group_openings;
use grax_traverse::{Caps, Folded, NoProfile, TraverseError};

use super::{Failed, Halt, QueryThreads, Scanned};
use crate::node_grouping::tests::PROVEN;
use crate::{
    execute_chunked_into_sink_logged_on, execute_on_threads, parse_statement, prepare_statement,
    ChunkSink, ExecError, QueryLogCtx,
};

thread_local! {
    /// Stands in for [`super::LEADING_ROWS`].
    pub(super) static LEADING: Cell<Option<u64>> = const { Cell::new(None) };
    /// Stands in for [`super::LEAST_SPLIT_NODES`].
    pub(super) static LEAST_NODES: Cell<Option<u64>> = const { Cell::new(None) };
    pub(super) static FAILING: Cell<&'static [usize]> = const { Cell::new(&[]) };
    pub(super) static CANCEL_AT: Cell<Option<usize>> = const { Cell::new(None) };
    /// The parts this thread has taken in.
    pub(super) static PARTS: Cell<u64> = const { Cell::new(0) };
    /// The split folds this thread has gone back to folding itself.
    pub(super) static REFUSALS: Cell<u64> = const { Cell::new(0) };
    /// The node records the threads of this thread's last split fold asked for.
    pub(super) static RECORD_READS: Cell<u64> = const { Cell::new(0) };
    /// The workers, the sets they built and the halted folds of that fold.
    static SEEN: Cell<(u64, u64, u64)> = const { Cell::new((0, 0, 0)) };
    /// The workers that panicked by a fault and the rows they answered from a set, of that fold.
    static BY_WORKERS: Cell<(u64, u64)> = const { Cell::new((0, 0)) };
    pub(super) static FAULTS: Cell<Faults> = Cell::new(Faults::default());
    pub(super) static REFUSED_SPAWN: Cell<Option<usize>> = const { Cell::new(None) };
}

/// What befalls threads as they come to chunks.
#[derive(Clone, Copy, Default)]
pub(super) struct Faults {
    /// A worker panics at each of these chunks.
    panic_at: &'static [usize],
    /// The leading thread panics at this one.
    lead_panic_at: Option<usize>,
    /// The fold of this chunk waits until it is stopped.
    hold_at: Option<usize>,
    /// This chunk waits until that one is held.
    after_held: Option<usize>,
    /// Set once a fold is held.
    held: Option<&'static AtomicBool>,
    /// The statement's thread panics as it takes in this chunk, its threads still running.
    absorb_panic_at: Option<usize>,
}

fn wait_for(done: impl Fn() -> bool) {
    let bound = Instant::now() + Duration::from_secs(20);
    while !done() {
        assert!(Instant::now() < bound, "waited too long");
        std::thread::yield_now();
    }
}

impl Faults {
    pub(super) fn absorb(self, chunk: usize) {
        assert!(self.absorb_panic_at != Some(chunk), "secret {chunk}");
    }

    pub(super) fn lead(self, chunk: usize) {
        assert!(self.lead_panic_at != Some(chunk), "secret {chunk}");
    }

    pub(super) fn come_to(self, chunk: usize, halt: &Halt, scanned: &Scanned) {
        if self.hold_at == Some(chunk) {
            scanned.holding.store(true, Ordering::SeqCst);
            if let Some(held) = self.held {
                held.store(true, Ordering::SeqCst);
            }
            wait_for(|| halt.tokens[chunk].is_cancelled());
            scanned.halted.fetch_add(1, Ordering::Relaxed);
        }
        if self.after_held == Some(chunk) {
            wait_for(|| scanned.holding.load(Ordering::SeqCst));
        }
        if self.panic_at.contains(&chunk) {
            // None panics before all have come to theirs, so that all of them do. A fault counts
            // once its wait is over, so that one timed out does not.
            scanned.arrived.fetch_add(1, Ordering::SeqCst);
            let all = self.panic_at.len() as u64;
            wait_for(|| scanned.arrived.load(Ordering::SeqCst) == all);
            scanned.panics.fetch_add(1, Ordering::SeqCst);
            panic!("secret {chunk}");
        }
    }
}

/// What a worker's sets came to, since it had built `built` and answered `hits` rows.
pub(super) fn used(scanned: &Scanned, built: u32, hits: u32) {
    let (now_built, now_hits) = crate::eval::SET_USE.get();
    let add = |to: &AtomicU64, of: u32| to.fetch_add(u64::from(of), Ordering::Relaxed);
    add(&scanned.sets_built, now_built - built);
    add(&scanned.set_hits, now_hits - hits);
}

/// Keeps what the last split fold of this thread counted.
pub(super) fn seen(scanned: &Scanned) {
    let read = |of: &AtomicU64| of.load(Ordering::Relaxed);
    RECORD_READS.set(read(&scanned.record_reads));
    SEEN.set((
        read(&scanned.workers),
        read(&scanned.sets_built),
        read(&scanned.halted),
    ));
    BY_WORKERS.set((read(&scanned.panics), read(&scanned.set_hits)));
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
    let governor = MemoryGovernor::new(memory);
    let result = run_charging(db, src, threads, &governor, cancel);
    assert_eq!(governor.in_use(), 0, "{src}");
    (result, PARTS.get())
}

fn run_charging(
    db: &Database,
    src: &str,
    threads: usize,
    governor: &MemoryGovernor,
    cancel: Option<&CancellationToken>,
) -> Result<String, ExecError> {
    let read = db.snapshot_read().unwrap();
    let prepared = prepare_statement(&parse_statement(src).unwrap(), &read).unwrap();
    let topology = StoreProductTopology::new(read);
    let catalog = RefCatalog::new(topology.read());
    let years = Value::List(vec![Value::Int(1901), Value::Int(1905)]);
    let params = HashMap::from([
        ("years".to_owned(), years),
        ("long".to_owned(), Value::Str("x".repeat(70 << 10))),
    ]);
    PARTS.set(0);
    execute_on_threads(
        threads,
        &prepared.physical,
        &prepared.scopes,
        &topology,
        &catalog,
        &params,
        db.database_id(),
        governor,
        Caps::default(),
        cancel,
        None,
    )
    .map(|result| format!("{:?}", result.rows))
}

#[derive(Default)]
struct Rows(Vec<Vec<grax_core::ResultCell>>);

impl ChunkSink for Rows {
    fn columns(&mut self, _columns: Vec<String>) {}

    fn batch(&mut self, batch: grax_core::RowBatch) {
        self.0.extend(batch.into_rows());
    }
}

/// The rows of `src` as a server with `threads` reads it.
fn run_shared(
    db: &Database,
    src: &str,
    threads: &Arc<QueryThreads>,
    cancel: Option<&CancellationToken>,
) -> Result<String, ExecError> {
    let governor = MemoryGovernor::new(1 << 26);
    let read = db.snapshot_read().unwrap();
    let prepared = prepare_statement(&parse_statement(src).unwrap(), &read).unwrap();
    let topology = StoreProductTopology::new(read);
    let catalog = RefCatalog::new(topology.read());
    let params = HashMap::new();
    let mut rows = Rows::default();
    PARTS.set(0);
    SEEN.set((0, 0, 0));
    let result = execute_chunked_into_sink_logged_on(
        src,
        &prepared.physical,
        &prepared.scopes,
        topology.read(),
        &topology,
        &catalog,
        &params,
        db.database_id(),
        &governor,
        Caps::default(),
        cancel.cloned(),
        NonZeroUsize::MIN,
        &NoProfile,
        QueryLogCtx::with_request_id(None),
        &mut rows,
        Some(Arc::clone(threads)),
    );
    assert_eq!(governor.in_use(), 0, "{src}");
    result.map(|()| format!("{:?}", rows.0))
}

#[test]
fn what_is_free_is_taken_in_fours_or_more_and_given_back() {
    let threads = QueryThreads::new(8, 5);
    let held = threads.take(8).unwrap();
    assert_eq!((held.extra, threads.free()), (5, 0));
    assert!(threads.take(8).is_none());
    drop(held);
    assert_eq!((threads.free(), threads.splits()), (5, 1));
    let few = QueryThreads::new(8, 2);
    assert!(few.take(8).is_none());
    assert_eq!((few.free(), few.splits()), (2, 0));
}

#[test]
fn a_server_s_threads_give_the_same_rows_whether_any_are_free() {
    films(|db| {
        LEADING.set(Some(16));
        LEAST_NODES.set(Some(0));
        for src in [QUERIES[1], QUERIES[2]] {
            let one = run_shared(db, src, &Arc::new(QueryThreads::new(1, 7)), None).unwrap();
            // None free, too few free for a split, and enough.
            for (extra, workers) in [(0, 1), (2, 1), (7, 8)] {
                let threads = Arc::new(QueryThreads::new(8, extra));
                assert_eq!(run_shared(db, src, &threads, None).unwrap(), one, "{src}");
                assert!(PARTS.get() > 1, "{src}");
                assert_eq!(SEEN.get().0, workers, "{src}: {extra} free");
                assert_eq!(threads.splits(), u64::from(workers > 1));
                assert_eq!(threads.free(), extra);
            }
        }
        // Set to fewer than four, or a label under the least, nothing is cut at all.
        for (each, least) in [(2, Some(0)), (3, Some(0)), (8, None)] {
            LEAST_NODES.set(least);
            let threads = Arc::new(QueryThreads::new(each, 7));
            run_shared(db, QUERIES[1], &threads, None).unwrap();
            assert_eq!((PARTS.get(), threads.splits()), (0, 0), "{each} {least:?}");
        }
        LEAST_NODES.set(None);
        LEADING.set(None);
    });
}

#[test]
fn a_server_s_threads_are_given_back_however_a_statement_ends() {
    films(|db| {
        LEADING.set(Some(16));
        LEAST_NODES.set(Some(0));
        let threads = Arc::new(QueryThreads::new(8, 7));
        let run = |cancel: Option<&CancellationToken>| {
            catch_unwind(AssertUnwindSafe(|| {
                run_shared(db, QUERIES[1], &threads, cancel)
            }))
        };
        let given_back = |ended: &str| assert_eq!(threads.free(), 7, "{ended}");

        FAILING.set(&[20]);
        assert!(run(None).unwrap().is_err());
        given_back("error");
        FAILING.set(&[]);

        CANCEL_AT.set(Some(30));
        assert!(run(Some(&CancellationToken::new())).unwrap().is_err());
        given_back("cancel");
        CANCEL_AT.set(None);

        for (faults, ended) in [
            (
                Faults {
                    panic_at: &[20],
                    ..Faults::default()
                },
                "a worker's panic",
            ),
            (
                Faults {
                    lead_panic_at: Some(0),
                    ..Faults::default()
                },
                "a panic in the lead",
            ),
            (
                Faults {
                    absorb_panic_at: Some(20),
                    ..Faults::default()
                },
                "a panic of the statement's thread while it holds them",
            ),
        ] {
            FAULTS.set(faults);
            assert!(run(None).is_err(), "{ended}");
            given_back(ended);
        }
        FAULTS.set(Faults::default());
        assert_eq!(threads.splits(), 4);
        LEAST_NODES.set(None);
        LEADING.set(None);
    });
}

const QUERIES: [&str; 7] = [
    "MATCH (f:Film) RETURN f.year AS year, count(*)",
    "MATCH (p:Person)-[:MADE]->(f:Film) \
     WITH p.name AS name, count(*) AS films RETURN count(*), sum(films), max(films)",
    "MATCH (p:Person)-[:MADE]->(f:Film) RETURN f.year, count(*), min(p.name), max(p.name), \
     sum(p.name), avg(p.name), count(p.name)",
    "MATCH (p:Person)-[:MADE]->(f:Film) RETURN count(*), min(f.year)",
    "MATCH (p:Person)-[:MADE]->(f:Film) RETURN f.year, collect(p.name)",
    "MATCH (p:Person)-[:MADE]->(f:Film) WHERE f.year > 1903 RETURN f, count(*)",
    "MATCH (p:Person)-[:MADE]->(f:Film) \
     RETURN CASE WHEN f.year > 1905 THEN 'late' ELSE f.year END, \
     sum(CASE p.name WHEN 0 THEN 1 ELSE 2 END), collect(CASE WHEN p.name = 1 THEN p.code END)",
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
fn a_list_parameter_is_hashed_once_and_read_by_the_threads() {
    films(|db| {
        LEADING.set(Some(16));
        let src = "MATCH (p:Person)-[:MADE]->(f:Film) WHERE f.year IN $years RETURN count(*)";
        let (one, _) = run(db, src, 1, 1 << 26, None);
        let before = crate::eval::SET_USE.get().0;
        let (many, parts) = run(db, src, 4, 1 << 26, None);
        assert_eq!(many.unwrap(), one.unwrap());
        assert!(parts > 1, "{parts} parts");
        let (workers, built, _) = SEEN.get();
        assert_eq!((workers, built), (4, 0));
        // The lead built the one set, on this thread, and the workers answered from it.
        assert_eq!(crate::eval::SET_USE.get().0 - before, 1);
        assert!(BY_WORKERS.get().1 > 0);
        LEADING.set(None);
    });
}

#[test]
fn a_statement_starts_no_more_than_sixteen_threads() {
    films(|db| {
        LEADING.set(Some(16));
        let (result, _) = run(db, QUERIES[1], 64, 1 << 26, None);
        result.unwrap();
        assert_eq!(SEEN.get().0, 16);
        LEADING.set(None);
    });
}

#[test]
fn a_thread_that_does_not_start_leaves_the_answer_of_one() {
    films(|db| {
        LEADING.set(Some(16));
        let (one, _) = run(db, QUERIES[1], 1, 1 << 26, None);
        let one = one.unwrap();
        for nth in [0, 2] {
            REFUSED_SPAWN.set(Some(nth));
            REFUSALS.set(0);
            let (many, _) = run(db, QUERIES[1], 4, 1 << 26, None);
            assert_eq!(many.unwrap(), one, "thread {nth}");
            assert_eq!(REFUSALS.get(), 1);
        }
        // The log gives the threads that did fold.
        LEAST_NODES.set(Some(0));
        for (nth, logged) in [(Some(2), " threads=1 "), (None, " threads=4 ")] {
            REFUSED_SPAWN.set(nth);
            let log = Arc::new(Mutex::new(Vec::new()));
            let sink = Arc::clone(&log);
            let subscriber = tracing_subscriber::fmt()
                .with_ansi(false)
                .with_writer(move || Written(Arc::clone(&sink)))
                .finish();
            tracing::subscriber::with_default(subscriber, || {
                run_shared(db, QUERIES[1], &Arc::new(QueryThreads::new(4, 3)), None).unwrap()
            });
            let log = String::from_utf8(log.lock().unwrap().clone()).unwrap();
            assert!(log.contains(logged), "{log}");
        }
        LEAST_NODES.set(None);
        LEADING.set(None);
    });
}

struct Written(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for Written {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// A worker's panic is raised again on the statement's thread, under a message of its own; where
/// it was is what the hook of a server sees to, see `grax-server`'s.
#[test]
fn a_panic_in_any_thread_ends_the_statement_as_one_of_its_own_thread() {
    films(|db| {
        LEADING.set(Some(16));
        let (one, _) = run(db, QUERIES[1], 1, 1 << 26, None);
        let one = one.unwrap();
        let faults = Faults::default();
        // In the lead; in a worker; and in two while the first worker's fold, which the
        // statement's thread waits for, is still under way.
        let beside = Faults {
            panic_at: &[20, 21],
            hold_at: Some(1),
            after_held: Some(20),
            ..faults
        };
        let cases = [
            Faults {
                lead_panic_at: Some(0),
                ..faults
            },
            Faults {
                panic_at: &[20],
                ..faults
            },
            beside,
        ];
        for (at, faults) in cases.into_iter().enumerate() {
            FAULTS.set(faults);
            let governor = MemoryGovernor::new(1 << 26);
            let run = || run_charging(db, QUERIES[1], 8, &governor, None);
            let ended = catch_unwind(AssertUnwindSafe(run));
            let payload = ended.expect_err("a panic");
            let said = payload
                .downcast_ref::<&str>()
                .map(ToString::to_string)
                .or_else(|| payload.downcast_ref::<String>().cloned());
            let by_worker = faults.lead_panic_at.is_none();
            let relayed = if by_worker {
                "a query thread panicked"
            } else {
                "secret 0"
            };
            assert_eq!(said.as_deref(), Some(relayed), "case {at}");
            if by_worker {
                let fired = (BY_WORKERS.get().0, SEEN.get().2 == 1);
                let meant = (faults.panic_at.len() as u64, faults.hold_at.is_some());
                assert_eq!(fired, meant, "case {at}");
            }
            assert_eq!(governor.in_use(), 0, "case {at}");
        }
        FAULTS.set(faults);
        assert_eq!(run(db, QUERIES[1], 8, 1 << 26, None).0.unwrap(), one);
        LEADING.set(None);
    });
}

/// A chunk past the one that failed is stopped on its way; one before it is not.
#[test]
fn a_failed_chunk_stops_the_folds_after_it() {
    films(|db| {
        LEADING.set(Some(16));
        FAILING.set(&[20]);
        FAULTS.set(Faults {
            hold_at: Some(21),
            after_held: Some(20),
            ..Faults::default()
        });
        let (result, _) = run(db, QUERIES[1], 8, 1 << 26, None);
        assert!(result.unwrap_err().to_string().contains("lower chunk"));
        assert_eq!(SEEN.get().2, 1);

        // A cancel stops it too.
        FAILING.set(&[]);
        FAULTS.set(Faults {
            hold_at: Some(21),
            ..Faults::default()
        });
        let token = CancellationToken::new();
        CANCEL_AT.set(Some(30));
        let (result, _) = run(db, QUERIES[1], 8, 1 << 26, Some(&token));
        CANCEL_AT.set(None);
        assert!(matches!(
            result,
            Err(ExecError::Traverse(TraverseError::Cancelled))
        ));
        assert_eq!(SEEN.get().2, 1);
        FAULTS.set(Faults::default());
        LEADING.set(None);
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
            if let Err(one) = one {
                let (many, _) = run(db, src, 4, memory, None);
                let refused = many.unwrap_err().to_string();
                assert_eq!(refused, one.to_string(), "memory {memory}");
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

/// One row's first key is long enough to be charged, and its second takes far more while it is
/// made. A limit that has room for the second alone is refused, by the first's charge.
///
/// It shows that a split statement is refused for that charge and leaves nothing charged, and not
/// whether a worker or the thread that takes over made it.
#[test]
fn a_thread_charges_a_row_s_key_while_it_makes_the_next_and_leaves_nothing() {
    films(|db| {
        LEADING.set(Some(16));
        let four = format!("({})", ["$long"; 4].join(" + "));
        let joined = [four.as_str(); 4].join(" + ");
        // Person 400 made one film of 1906.
        let statement = |first: &str| {
            format!(
                "MATCH (p:Person)-[:MADE]->(f:Film) RETURN \
                 CASE WHEN p.code = 400 AND f.year = 1906 THEN {first} ELSE f.year END AS a, \
                 CASE WHEN p.code = 400 AND f.year = 1906 \
                     THEN ({joined}) STARTS WITH 'y' ELSE false END AS b, \
                 count(*)"
            )
        };
        // What one thread takes where the first key holds nothing. Threads take a little more.
        let roomy = MemoryGovernor::new(1 << 26);
        run_charging(db, &statement("''"), 1, &roomy, None).unwrap();
        let governor = MemoryGovernor::new(roomy.peak() + 2 * (70 << 10));
        SEEN.set((0, 0, 0));
        REFUSALS.set(0);
        let error = run_charging(db, &statement(&four), 4, &governor, None).unwrap_err();
        assert!(
            matches!(error, ExecError::Traverse(TraverseError::Resource(_))),
            "{error}"
        );
        // The split fold was refused, and so was the one thread that took over.
        assert!(SEEN.get().0 > 0, "not split");
        assert_eq!(REFUSALS.get(), 1);
        assert_eq!(governor.in_use(), 0);
        LEADING.set(None);
    });
}

/// The workers look at the statement's cancel themselves: a callback that was there first, and
/// does not return, holds up no fold.
#[test]
fn a_cancel_ends_a_split_fold_whatever_its_callbacks_do() {
    static HELD: AtomicBool = AtomicBool::new(false);
    static ENDED: AtomicBool = AtomicBool::new(false);
    films(|db| {
        LEADING.set(Some(16));
        // The first chunk a worker takes: the statement's thread has nothing to take in before it.
        FAULTS.set(Faults {
            hold_at: Some(1),
            held: Some(&HELD),
            ..Faults::default()
        });
        let token = CancellationToken::new();
        // Longer than the held worker waits, so that a cancel which waits for this fails.
        let _blocking = token.register(|| {
            let bound = Instant::now() + Duration::from_secs(60);
            while !ENDED.load(Ordering::SeqCst) && Instant::now() < bound {
                std::thread::yield_now();
            }
        });
        let cancelling = token.clone();
        let canceller = std::thread::Builder::new()
            // A statement thread's name: the thread check reads this file and lists every other.
            .name("grax-query".to_owned())
            .stack_size(grax_core::STATEMENT_THREAD_STACK_BYTES)
            .spawn(move || {
                wait_for(|| HELD.load(Ordering::SeqCst));
                cancelling.cancel();
            })
            .unwrap();
        let (result, _) = run(db, QUERIES[1], 8, 1 << 26, Some(&token));
        ENDED.store(true, Ordering::SeqCst);
        assert!(matches!(
            result,
            Err(ExecError::Traverse(TraverseError::Cancelled))
        ));
        canceller.join().unwrap();
        FAULTS.set(Faults::default());
        LEADING.set(None);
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

/// Statements and graphs of the shapes a split fold takes, with property values from the
/// testkit's generator.
mod generated {
    use proptest::prelude::*;

    use super::*;

    const PATTERNS: [&str; 3] = [
        "(p:P)-[:R]->(q)",
        "(p:P)<-[:R]-(q)",
        "(p:P)-[:R]->(m)<-[:R]-(q)",
    ];
    const FILTERS: [&str; 4] = [
        "",
        "WHERE p.n % 3 = 0",
        "WHERE q.v IS NOT NULL",
        "WHERE q.n IN $years",
    ];
    const KEYS: [&str; 5] = ["", "p.v, ", "q.v, ", "p.n % 7 AS k, ", "q, "];
    const EXACT: [&str; 6] = [
        "count(*)",
        "count(q.v)",
        "min(q.v)",
        "max(p.v)",
        "sum(p.n)",
        "collect(p.n)",
    ];
    const FLOAT: [&str; 2] = ["sum(p.w)", "avg(p.w)"];

    /// A graph of `p.n.len()` `:P` nodes and as many `:Q`, and the relationships `p` makes.
    fn graph(db: &Database, values: &[Value], picks: &[(usize, usize, usize)]) {
        let write = db.begin_write().unwrap();
        let (p, q) = (
            write.intern_label("P").unwrap(),
            write.intern_label("Q").unwrap(),
        );
        let r = write.intern_reltype("R").unwrap();
        let [n, v, w] = ["n", "v", "w"].map(|key| write.intern_propkey(key).unwrap());
        let others: Vec<_> = (0..picks.len())
            .map(|i| {
                let mut props = PropMap::from([(n, Value::Int(1900 + i as i64 % 13))]);
                props.extend(
                    values
                        .get(i % (values.len() + 1))
                        .map(|value| (v, value.clone())),
                );
                write.create_node(vec![q], props).unwrap()
            })
            .collect();
        for (i, &(value, to, edges)) in picks.iter().enumerate() {
            let mut props = PropMap::from([
                (n, Value::Int(i as i64)),
                (w, Value::Float(0.1 * value as f64 + i as f64 / 7.0)),
            ]);
            props.extend(
                values
                    .get(value % (values.len() + 1))
                    .map(|value| (v, value.clone())),
            );
            let from = write.create_node(vec![p], props).unwrap();
            for k in 0..edges {
                let to = others[(to + k * 31) % others.len()];
                write.create_edge(from, to, r, PropMap::new()).unwrap();
            }
        }
        write.commit().unwrap();
    }

    proptest! {
        #![proptest_config(ProptestConfig { cases: 24, ..ProptestConfig::default() })]

        #[test]
        fn any_number_of_threads_gives_the_rows_of_one_over_generated_graphs(
            values in prop::collection::vec(grax_testkit::gen::arb_value(), 1..8),
            picks in prop::collection::vec((0..64usize, 0..400usize, 0..4usize), 150..400),
            statements in prop::collection::vec(
                (
                    0..PATTERNS.len(),
                    0..FILTERS.len(),
                    0..KEYS.len(),
                    prop::sample::subsequence(EXACT.to_vec(), 1..4),
                    0..FLOAT.len(),
                ),
                6,
            ),
        ) {
            let authority = TemporaryCleanupAuthority::new(
                TemporaryDatabaseTarget::reserve("parallel-gen").unwrap(),
            );
            let owned =
                OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
            let db = owned.handle();
            graph(db, &values, &picks);
            LEADING.set(Some(8));
            let mut taken = 0;
            // The drawn statements may all match nothing; this one has a row for every edge.
            let matching = (0, 0, 0, vec!["count(*)"], 0);
            for (pattern, filter, key, exact, float) in statements.into_iter().chain([matching]) {
                let pattern = PATTERNS[pattern];
                let (filter, key) = (FILTERS[filter], KEYS[key]);
                let exact = format!("MATCH {pattern} {filter} RETURN {key}{}", exact.join(", "));
                let float = format!("MATCH {pattern} {filter} RETURN {key}{}", FLOAT[float]);
                let one = run(db, &exact, 1, 1 << 26, None).0.map_err(|e| e.to_string());
                let mut floats = None;
                for threads in [2, 4, 8] {
                    let (many, parts) = run(db, &exact, threads, 1 << 26, None);
                    taken += parts;
                    prop_assert_eq!(&many.map_err(|e| e.to_string()), &one, "{}", &exact);
                    let many = run(db, &float, threads, 1 << 26, None).0.map_err(|e| e.to_string());
                    let first = floats.get_or_insert_with(|| many.clone());
                    prop_assert_eq!(&many, &*first, "{}", &float);
                }
            }
            LEADING.set(None);
            prop_assert!(taken > 0, "no statement was split");
        }
    }
}
