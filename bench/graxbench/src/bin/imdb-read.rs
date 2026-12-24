//! Embedded (in-process) read workloads over a loaded IMDB-derived database, timed per operation
//! across `--threads` workers that share one cursor, at the benchmark's memory budget.
//!
//! The statements are byte-identical to `bench/py/read_imdb_http.py`'s, literal-interpolated with no
//! `$params`; `read_imdb_neo4j.py` sends the same shapes with `$params`. The runs differ by
//! transport and engine, not by query shape.
//! Probe keys are drawn uniformly from the first column of `--titles`/`--persons`.
//!
//! The output names no storage engine and is not for comparisons or published figures.
#![forbid(unsafe_code)]

use grax::Database;
use graxbench::{hash2, Budget, Stats};
use std::io::{BufRead, BufReader};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Instant;

const SEED: u64 = 0x1D8B_1234_5678_9ABC;
/// A low-cardinality, real IMDB domain -- `titleType`, deliberately NOT indexed (only `tconst`/
/// `nconst` are), so `unindexed_scan` forces a full `:Title` label scan + filter, the counterpart of
/// the synthetic harness's `country_count`.
const TITLE_TYPES: [&str; 5] = ["movie", "tvSeries", "tvMovie", "tvMiniSeries", "video"];
/// Workloads whose statement does not depend on the sampled title/person key -- full scans and
/// whole-graph counts. Run at most `SCAN_OPS` times each: repeating a full scan thousands of times
/// adds nothing.
const SCAN_WORKLOADS: [&str; 4] = [
    "unindexed_scan",
    "count_titles",
    "count_persons",
    "count_edges",
];
const SCAN_OPS: usize = 20;
const WARMUP: usize = 3;
const WORKLOADS: [&str; 11] = [
    "point_lookup_title",
    "point_lookup_person",
    "cast_of_title",
    "filmography_of_person",
    "co_stars",
    "three_hop",
    "degree",
    "unindexed_scan",
    "count_titles",
    "count_persons",
    "count_edges",
];

/// The statement for one operation: `title` and `person` are the sampled probe keys, `i` the
/// operation's index in the workload.
fn statement(workload: &str, title: &str, person: &str, i: usize) -> String {
    match workload {
        "point_lookup_title" => format!(
            "MATCH (t:Title {{tconst: '{title}'}}) RETURN t.primaryTitle AS name, t.startYear AS year"
        ),
        "point_lookup_person" => {
            format!("MATCH (p:Person {{nconst: '{person}'}}) RETURN p.primaryName AS name")
        }
        "cast_of_title" => format!(
            "MATCH (t:Title {{tconst: '{title}'}})<-[:ACTED_IN]-(p:Person) RETURN p.nconst AS id"
        ),
        "filmography_of_person" => format!(
            "MATCH (p:Person {{nconst: '{person}'}})-[:ACTED_IN]->(t:Title) RETURN t.tconst AS id"
        ),
        // co-stars: everyone who shares a title with the person (with multiplicity).
        "co_stars" => format!(
            "MATCH (p:Person {{nconst: '{person}'}})-[:ACTED_IN]->(:Title)<-[:ACTED_IN]-(co:Person) RETURN count(*) AS n"
        ),
        // three-hop: the OTHER titles a person's co-stars have appeared in.
        "three_hop" => format!(
            "MATCH (p:Person {{nconst: '{person}'}})-[:ACTED_IN]->(:Title)<-[:ACTED_IN]-(:Person)-[:ACTED_IN]->(t:Title) RETURN count(*) AS n"
        ),
        "degree" => format!(
            "MATCH (p:Person {{nconst: '{person}'}})-[]-(x) RETURN count(*) AS n"
        ),
        // full `:Title` label scan filtered on a non-indexed property, cycling through a small
        // fixed domain so repeated ops are not all identical queries.
        "unindexed_scan" => {
            let tt = TITLE_TYPES[i % TITLE_TYPES.len()];
            format!("MATCH (t:Title) WHERE t.titleType = '{tt}' RETURN count(*) AS n")
        }
        "count_titles" => "MATCH (t:Title) RETURN count(*) AS n".to_string(),
        "count_persons" => "MATCH (p:Person) RETURN count(*) AS n".to_string(),
        "count_edges" => "MATCH ()-[]->() RETURN count(*) AS n".to_string(),
        other => panic!("no statement for workload {other:?}"),
    }
}

/// The first tab-separated column of every data row (the header row is skipped).
fn first_column(path: &str) -> Vec<String> {
    let file = std::fs::File::open(path).unwrap_or_else(|e| panic!("open {path}: {e}"));
    let keys: Vec<String> = BufReader::new(file)
        .lines()
        .skip(1)
        .map(|line| {
            let line = line.unwrap_or_else(|e| panic!("read {path}: {e}"));
            line.split('\t').next().unwrap_or_default().to_string()
        })
        .filter(|key| !key.is_empty())
        .collect();
    assert!(!keys.is_empty(), "{path}: no probe keys");
    keys
}

/// `count` keys drawn uniformly from `pool` by a SplitMix64 stream; `stream` separates the title
/// and person draws so neither perturbs the other.
fn sample_keys(pool: &[String], stream: u64, count: usize) -> Vec<String> {
    (0..count as u64)
        .map(|i| pool[(hash2(SEED, stream, i) % pool.len() as u64) as usize].clone())
        .collect()
}

fn run_workload(
    db: &Arc<Database>,
    workload: &'static str,
    (titles, persons): (&[String], &[String]),
    ops: usize,
    threads: usize,
) -> Stats {
    let title_keys = Arc::new(sample_keys(titles, 1, ops));
    let person_keys = Arc::new(sample_keys(persons, 2, ops));
    let run = |db: &Database, i: usize| {
        let stmt = statement(workload, &title_keys[i], &person_keys[i], i);
        db.session()
            .run(&stmt, Default::default())
            .unwrap_or_else(|e| panic!("{workload} op {i}: {e}"))
            .rows
            .len() as u64
    };
    for i in 0..WARMUP.min(ops) {
        run(db, i);
    }

    let cursor = Arc::new(AtomicUsize::new(0));
    let t0 = Instant::now();
    let workers: Vec<_> = (0..threads)
        .map(|_| {
            let (db, cursor) = (Arc::clone(db), Arc::clone(&cursor));
            let (title_keys, person_keys) = (Arc::clone(&title_keys), Arc::clone(&person_keys));
            std::thread::spawn(move || {
                let mut samples = Vec::new();
                let mut rows = 0u64;
                loop {
                    let i = cursor.fetch_add(1, Ordering::Relaxed);
                    if i >= ops {
                        break;
                    }
                    let stmt = statement(workload, &title_keys[i], &person_keys[i], i);
                    let t = Instant::now();
                    let result = db
                        .session()
                        .run(&stmt, Default::default())
                        .unwrap_or_else(|e| panic!("{workload} op {i}: {e}"));
                    samples.push(t.elapsed());
                    rows += result.rows.len() as u64;
                }
                (samples, rows)
            })
        })
        .collect();
    let mut samples = Vec::with_capacity(ops);
    let mut rows_total = 0u64;
    for worker in workers {
        let (worker_samples, worker_rows) = worker.join().expect("read worker panicked");
        samples.extend(worker_samples);
        rows_total += worker_rows;
    }
    Stats::from_samples(samples, t0.elapsed(), rows_total)
}

fn main() {
    let mut db_path: Option<String> = None;
    let mut titles: Option<String> = None;
    let mut persons: Option<String> = None;
    let mut ops = 2000usize;
    let mut threads = 1usize;
    let mut workloads: Vec<&'static str> = WORKLOADS.to_vec();
    let mut ceiling_mib = 11 * 1024usize;
    let mut cache_mib = 4 * 1024usize;
    let mut out: Option<String> = None;
    let mut it = std::env::args().skip(1);
    while let Some(k) = it.next() {
        let mut v = || it.next().expect("missing value");
        match k.as_str() {
            "--db" => db_path = Some(v()),
            "--titles" => titles = Some(v()),
            "--persons" => persons = Some(v()),
            "--ops" => ops = v().parse().unwrap(),
            "--threads" => threads = v().parse().unwrap(),
            "--workloads" => {
                workloads = v()
                    .split(',')
                    .map(|w| {
                        *WORKLOADS
                            .iter()
                            .find(|known| **known == w)
                            .unwrap_or_else(|| panic!("unknown workload {w}"))
                    })
                    .collect()
            }
            "--ceiling-mib" => ceiling_mib = v().parse().unwrap(),
            "--cache-mib" => cache_mib = v().parse().unwrap(),
            "--out" => out = Some(v()),
            other => panic!("unknown arg {other}"),
        }
    }
    let db_path = db_path.expect("--db is required");
    let titles = first_column(&titles.expect("--titles is required"));
    let persons = first_column(&persons.expect("--persons is required"));
    assert!(
        ops > 0 && threads > 0,
        "--ops and --threads must be positive"
    );
    eprintln!(
        "probe pools: {} titles, {} persons",
        titles.len(),
        persons.len()
    );

    let db = Arc::new(graxbench::open_db(
        &db_path,
        Budget {
            ceiling_mib,
            cache_mib,
        },
    ));
    let mut results = serde_json::Map::new();
    for workload in workloads {
        let n_ops = if SCAN_WORKLOADS.contains(&workload) {
            ops.min(SCAN_OPS)
        } else {
            ops
        };
        let stats = run_workload(&db, workload, (&titles, &persons), n_ops, threads);
        eprintln!(
            "{workload:<24} t={threads} ops={} {:.3} ms p50 / {:.3} p99 / {:.0} ops/s",
            stats.ops, stats.p50_ms, stats.p99_ms, stats.ops_per_sec
        );
        results.insert(
            workload.to_string(),
            serde_json::to_value(&stats).expect("Stats serialize"),
        );
    }

    let report = serde_json::json!({
        "dataset": "imdb",
        "engine": "grax",
        "transport": "embedded",
        "db": db_path,
        "threads": threads,
        "probe_pool": {"titles": titles.len(), "persons": persons.len()},
        "memory": {"ceiling_mib": ceiling_mib, "store_cache_mib": cache_mib, "redb_cache_mib": cache_mib},
        "workloads": results,
    });
    let text = serde_json::to_string_pretty(&report).unwrap();
    println!("{text}");
    if let Some(p) = out {
        std::fs::write(p, text).unwrap();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_workload_has_a_statement_and_scans_are_key_free() {
        for workload in WORKLOADS {
            let a = statement(workload, "tt1", "nm1", 0);
            let b = statement(workload, "tt2", "nm2", 0);
            assert!(a.starts_with("MATCH "), "{workload}: {a}");
            assert_eq!(a == b, SCAN_WORKLOADS.contains(&workload), "{workload}");
        }
        let domain: Vec<String> = (0..TITLE_TYPES.len())
            .map(|i| statement("unindexed_scan", "", "", i))
            .collect();
        assert!(domain.iter().zip(TITLE_TYPES).all(|(s, tt)| s.contains(tt)));
    }

    /// Every statement, byte for byte, as `read_imdb_http.py`'s `statement()` produces it for title
    /// `tt9`, person `nm9` and operation 1; the key-free ones are also found verbatim in that file.
    #[test]
    fn statements_match_the_http_counterpart_text() {
        let expected = [
            (
                "point_lookup_title",
                "MATCH (t:Title {tconst: 'tt9'}) RETURN t.primaryTitle AS name, t.startYear AS year",
            ),
            (
                "point_lookup_person",
                "MATCH (p:Person {nconst: 'nm9'}) RETURN p.primaryName AS name",
            ),
            (
                "cast_of_title",
                "MATCH (t:Title {tconst: 'tt9'})<-[:ACTED_IN]-(p:Person) RETURN p.nconst AS id",
            ),
            (
                "filmography_of_person",
                "MATCH (p:Person {nconst: 'nm9'})-[:ACTED_IN]->(t:Title) RETURN t.tconst AS id",
            ),
            (
                "co_stars",
                "MATCH (p:Person {nconst: 'nm9'})-[:ACTED_IN]->(:Title)<-[:ACTED_IN]-(co:Person) \
                 RETURN count(*) AS n",
            ),
            (
                "three_hop",
                "MATCH (p:Person {nconst: 'nm9'})-[:ACTED_IN]->(:Title)<-[:ACTED_IN]-(:Person)\
                 -[:ACTED_IN]->(t:Title) RETURN count(*) AS n",
            ),
            (
                "degree",
                "MATCH (p:Person {nconst: 'nm9'})-[]-(x) RETURN count(*) AS n",
            ),
            (
                "unindexed_scan",
                "MATCH (t:Title) WHERE t.titleType = 'tvSeries' RETURN count(*) AS n",
            ),
            ("count_titles", "MATCH (t:Title) RETURN count(*) AS n"),
            ("count_persons", "MATCH (p:Person) RETURN count(*) AS n"),
            ("count_edges", "MATCH ()-[]->() RETURN count(*) AS n"),
        ];
        assert_eq!(expected.map(|(w, _)| w), WORKLOADS);
        for (workload, text) in expected {
            assert_eq!(statement(workload, "tt9", "nm9", 1), text, "{workload}");
        }
        let python = include_str!("../../../py/read_imdb_http.py");
        for (_, text) in &expected[8..] {
            assert!(python.contains(text), "{text}");
        }
    }

    #[test]
    fn key_sampling_is_deterministic_and_stream_separated() {
        let pool: Vec<String> = (0..50).map(|i| format!("k{i}")).collect();
        assert_eq!(sample_keys(&pool, 1, 30), sample_keys(&pool, 1, 30));
        assert_ne!(sample_keys(&pool, 1, 30), sample_keys(&pool, 2, 30));
        assert!(sample_keys(&pool, 1, 30).iter().all(|k| pool.contains(k)));
    }
}
