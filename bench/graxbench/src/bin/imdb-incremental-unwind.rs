//! Incremental edge writes into an already-large graph, driven through the query language's
//! `UNWIND ... MATCH ... CREATE` path rather than the direct `WriteTxn::ingest` storage API.
//!
//! The UNWIND counterpart of `imdb-incremental.rs`. That binary hands `NodeId`s straight to
//! `create_edge`, which has no Neo4j equivalent; this one resolves both endpoints per row through
//! indexed `MATCH`es, which is the shape a client actually writes and the shape the Neo4j
//! counterparts (`bench/py/write_batchsize_neo4j.py`, `write_concurrency_neo4j.py`) send byte for
//! byte, so the two engines are compared on one statement.
//!
//! Each arm resets a fresh closed copy of the loaded rich base, opens it, samples a pool of existing
//! endpoint keys, and inserts `--edges-per-arm` new edges between keys drawn from that pool. The
//! reset, the sampling and the close all sit outside the counter and timer window.
//! `--report-every N` prints running throughput and per-commit latency every N commits, so decay
//! within one arm is observed directly instead of being read off a sweep of transaction size. One
//! `session().run()` is one auto-commit transaction, so `--arms` is rows per statement.
//!
//! The output names no storage engine and is not for comparisons or published figures.
#![forbid(unsafe_code)]

use grax::{params, NodeId, Value};
use graxbench::{phase_amplification, read_counters, splitmix64, Budget, Stats};
use std::collections::BTreeMap;
use std::time::Instant;

fn main() {
    let mut base = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../data/imdb-rich-unwind.db"
    )
    .to_string();
    let mut work = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../data/imdb-incr-unwind.db"
    )
    .to_string();
    let mut arms: Vec<u64> = vec![1, 10, 100, 1000];
    let mut edges_per_arm = 20_000u64;
    let mut label = "Person".to_string();
    let mut key_prop = "nconst".to_string();
    let mut reltype = "KNOWS".to_string();
    let mut pool_target = 200_000u64;
    let mut ceiling_mib = 11 * 1024usize;
    let mut cache_mib = 4 * 1024usize;
    let mut device = "nvme1n1".to_string();
    // Durable bytes one edge adds, measured on the bulk ingest run; the same reference
    // `imdb-incremental.rs` divides by, so the two drivers' amplification figures share a basis.
    let mut durable_bytes_per_edge = 525.0f64;
    let mut report_every = 0u64;
    let mut out: Option<String> = None;
    let mut it = std::env::args().skip(1);
    while let Some(k) = it.next() {
        let mut v = || it.next().expect("missing value");
        match k.as_str() {
            "--base" => base = v(),
            "--work" => work = v(),
            "--arms" => arms = v().split(',').map(|s| s.parse().unwrap()).collect(),
            "--edges-per-arm" => edges_per_arm = v().parse().unwrap(),
            "--label" => label = v(),
            "--key-prop" => key_prop = v(),
            "--reltype" => reltype = v(),
            "--pool" => pool_target = v().parse().unwrap(),
            "--ceiling-mib" => ceiling_mib = v().parse().unwrap(),
            "--cache-mib" => cache_mib = v().parse().unwrap(),
            "--device" => device = v(),
            "--durable-bytes-per-edge" => durable_bytes_per_edge = v().parse().unwrap(),
            "--report-every" => report_every = v().parse().unwrap(),
            "--out" => out = Some(v()),
            other => panic!("unknown arg {other}"),
        }
    }
    let budget = Budget {
        ceiling_mib,
        cache_mib,
    };
    // A relationship type and a label are pattern tokens, not runtime values, so the statement is
    // built once per run rather than parameterized.
    let stmt = format!(
        "UNWIND $rows AS r \
         MATCH (a:{label} {{{key_prop}: r.a}}) \
         MATCH (b:{label} {{{key_prop}: r.b}}) \
         CREATE (a)-[:{reltype}]->(b)"
    );
    eprintln!("statement: {stmt}");
    let base_bytes = grax_storage::database_physical_bytes(&base)
        .unwrap_or_else(|e| panic!("base db {base}: {e}"));
    eprintln!(
        "base graph: {} ({:.2} GiB)",
        base,
        base_bytes as f64 / (1u64 << 30) as f64
    );

    let mut results = serde_json::Map::new();
    for &txn_rows in &arms {
        // Fresh copy per arm, outside the counter window, so every arm sees the identical tree and
        // the copy's own device writes are not attributed to the measurement.
        graxbench::reset_closed_database(&base, &work)
            .expect("reset work database from closed base");

        let db = graxbench::open_db(&work, budget);
        let (node_count, edges_before) = {
            let v = db.storage().snapshot_read().expect("snapshot read");
            (
                v.node_count().expect("node count"),
                v.edge_count().expect("edge count"),
            )
        };

        // The endpoint key pool, sampled from the opened copy before the counter window: random node
        // ids across the whole id space, kept when the node carries `label` and a string `key_prop`.
        // Scattered rather than contiguous, for the same reason as `imdb-incremental.rs`'s hot subset.
        let pool: Vec<String> = {
            let v = db.storage().snapshot_read().expect("snapshot read");
            let dict = |kind, name: &str| {
                v.dict_id_raw(kind, name)
                    .expect("dictionary lookup")
                    .unwrap_or_else(|| panic!("{name} is not in the base dictionary"))
            };
            let label_id = dict(grax_storage::DictKind::Label, &label);
            let key_id = dict(grax_storage::DictKind::PropKey, &key_prop);
            let database = db.storage().database_id();
            let mut pool = Vec::new();
            let mut probe = 0u64;
            while (pool.len() as u64) < pool_target && probe < pool_target.saturating_mul(20) {
                let id = splitmix64(0x9001_0000_0000_0001u64 ^ probe) % (node_count + 1);
                probe += 1;
                let Some(node) = v.node(NodeId(id), database).expect("node read") else {
                    continue;
                };
                if !node.labels.iter().any(|l| l.0 == label_id) {
                    continue;
                }
                if let Some(Value::Str(key)) = node
                    .props
                    .iter()
                    .find(|(p, _)| p.0 == key_id)
                    .map(|(_, value)| value)
                {
                    pool.push(key.clone());
                }
            }
            assert!(
                !pool.is_empty(),
                "no {label}.{key_prop} keys found in {probe} probes"
            );
            pool
        };
        let pool_size = pool.len() as u64;
        let endpoints: Vec<(String, String)> = (0..edges_per_arm)
            .map(|i| {
                let a = &pool[(splitmix64(0x1CA5_EED0_0000_0001u64 ^ i) % pool_size) as usize];
                let b = &pool[(splitmix64(0x1CB5_EED0_0000_0002u64 ^ i) % pool_size) as usize];
                (a.clone(), b.clone())
            })
            .collect();
        eprintln!("txn={txn_rows} pool: {pool_size} {label}.{key_prop} keys");

        let before = read_counters(&work, &device).expect("read physical-I/O counters");
        let mut samples = Vec::with_capacity((edges_per_arm / txn_rows) as usize + 1);
        let t0 = Instant::now();
        let mut written = 0u64;
        let mut commit_n = 0u64;
        let mut i = 0usize;
        while i < endpoints.len() {
            let end = (i + txn_rows as usize).min(endpoints.len());
            let rows: Vec<Value> = endpoints[i..end]
                .iter()
                .map(|(a, b)| {
                    Value::Map(BTreeMap::from([
                        ("a".to_string(), Value::Str(a.clone())),
                        ("b".to_string(), Value::Str(b.clone())),
                    ]))
                })
                .collect();
            let t = Instant::now();
            db.session()
                .run(&stmt, params! { "rows" => Value::List(rows) })
                .unwrap_or_else(|e| panic!("unwind write failed: {e}"));
            let elapsed = t.elapsed();
            samples.push(elapsed);
            written += (end - i) as u64;
            i = end;
            commit_n += 1;
            if report_every > 0 && commit_n.is_multiple_of(report_every) {
                eprintln!(
                    "  txn={txn_rows} commit {commit_n:>6} ({written:>9}/{edges_per_arm} edges) \
                     this-commit {:>9.3} ms cumulative {:>8.0} edges/s",
                    elapsed.as_secs_f64() * 1000.0,
                    written as f64 / t0.elapsed().as_secs_f64(),
                );
            }
        }
        let wall = t0.elapsed();
        let after = read_counters(&work, &device).expect("read physical-I/O counters");
        let edges_after = db
            .storage()
            .snapshot_read()
            .expect("snapshot read")
            .edge_count()
            .expect("edge count");
        assert_eq!(
            edges_after - edges_before,
            written,
            "every row must have created exactly one edge"
        );

        let stats = Stats::from_samples(samples, wall, written);
        let amp = phase_amplification(&format!("txn={txn_rows}"), before, after)
            .expect("compute write amplification");
        let proc_bytes = amp["process_write_bytes"].as_u64().unwrap_or(0);
        let per_edge = proc_bytes as f64 / written as f64;
        eprintln!(
            "txn={txn_rows:<6} {:>8.0} edges/s  p50 {:>8.3} ms  p99 {:>8.3} ms  {:>9.0} B/edge",
            written as f64 / wall.as_secs_f64(),
            stats.p50_ms,
            stats.p99_ms,
            per_edge,
        );

        results.insert(
            format!("txn={txn_rows}"),
            serde_json::json!({
                "txn_rows": txn_rows,
                "pool_keys": pool_size,
                "edges_written": written,
                "wall_secs": wall.as_secs_f64(),
                "edges_per_sec": written as f64 / wall.as_secs_f64(),
                "commits": stats.ops,
                "commit_p50_ms": stats.p50_ms,
                "commit_p90_ms": stats.p90_ms,
                "commit_p99_ms": stats.p99_ms,
                "commit_max_ms": stats.max_ms,
                "bytes_written_per_edge": per_edge,
                "amplification_vs_durable_bytes_per_edge": per_edge / durable_bytes_per_edge,
                "raw_counters": amp,
            }),
        );
        drop(db);
        grax_storage::destroy_database(&work).expect("destroy closed work database");
    }

    let report = serde_json::json!({
        "dataset": "imdb-rich",
        "mode": "unwind",
        "measurement": "incremental edge writes into an already-large graph, via UNWIND MATCH/CREATE",
        "statement": stmt,
        "base_db": base,
        "base_db_bytes": base_bytes,
        "edges_per_arm": edges_per_arm,
        "durable_bytes_per_edge_reference": durable_bytes_per_edge,
        "memory": {"ceiling_mib": ceiling_mib, "store_cache_mib": cache_mib, "redb_cache_mib": cache_mib},
        "device": device,
        "arms": results,
    });
    let text = serde_json::to_string_pretty(&report).unwrap();
    println!("{text}");
    if let Some(p) = out {
        std::fs::write(p, text).unwrap();
    }
}

#[cfg(test)]
mod tests {
    //! The Slice 7b driver contract and the cross-engine statement identity, checked against this
    //! file's own text. Contract needles are split with `concat!` so this module adds no occurrence
    //! of any string it counts or orders.

    const SOURCE: &str = include_str!(concat!("imdb-incremental-un", "wind.rs"));
    const COUNTERPARTS: [&str; 3] = [
        include_str!("../../../py/write_batchsize_neo4j.py"),
        include_str!("../../../py/write_concurrency_neo4j.py"),
        include_str!("../../../py/write_concurrency_http.py"),
    ];

    fn first(needle: &str) -> usize {
        SOURCE
            .find(needle)
            .unwrap_or_else(|| panic!("missing source contract: {needle}"))
    }

    #[test]
    fn lifecycle_work_stays_outside_the_measured_window() {
        let order = [
            concat!("database_physical", "_bytes(&base)"),
            concat!("reset_closed", "_database"),
            concat!("let db = graxbench", "::open_db"),
            concat!("let before = read", "_counters"),
            concat!("let t0 = Instant", "::now()"),
            concat!("let after = read", "_counters"),
            concat!("results", ".insert("),
            concat!("drop", "(db);"),
            concat!("destroy_database", "(&work)"),
        ];
        for needle in order {
            assert_eq!(SOURCE.matches(needle).count(), 1, "{needle}");
        }
        let positions: Vec<usize> = order.iter().map(|needle| first(needle)).collect();
        assert!(positions.windows(2).all(|w| w[0] < w[1]), "{order:?}");
        for needle in [
            concat!("\"dataset\": ", "\"imdb-rich\""),
            concat!("\"mode\": \"un", "wind\""),
            concat!("\"base_db_bytes\": ", "base_bytes"),
        ] {
            first(needle);
        }
        for needle in [
            concat!("std::fs", "::copy"),
            concat!("std::fs", "::remove_file"),
            concat!("std::fs::metadata", "(&base)"),
        ] {
            assert!(!SOURCE.contains(needle), "{needle}");
        }
    }

    #[test]
    fn counter_reads_fail_closed_before_any_publication() {
        let reads: Vec<usize> = SOURCE
            .match_indices(concat!("= read", "_counters(&work, &device)"))
            .map(|(at, _)| at)
            .collect();
        assert_eq!(reads.len(), 2);
        let publish = [
            first(concat!("println!(\"{text}\"", ");")),
            first(concat!("std::fs::write", "(p, text)")),
        ];
        for at in reads {
            let line_end = at + SOURCE[at..].find('\n').unwrap();
            assert!(SOURCE[at..line_end].contains(".expect("));
            assert!(publish.iter().all(|&p| at < p));
        }
    }

    /// The statement `main` formats, with its default label, key and type, is byte-identical to every
    /// Python counterpart's `STMT`.
    #[test]
    fn default_statement_matches_the_python_counterparts() {
        for default in [
            "let mut label = \"Person\".to_string();",
            "let mut key_prop = \"nconst\".to_string();",
            "let mut reltype = \"KNOWS\".to_string();",
        ] {
            first(default);
        }
        let start = first(concat!("let stmt = ", "format!(\n")) + "let stmt = format!(\n".len();
        let literal = SOURCE[start..].trim_start();
        let literal = &literal[1..literal[1..].find("\"\n").unwrap() + 1];
        let mut statement = String::new();
        let mut lines = literal.split('\n');
        statement.push_str(lines.next().unwrap());
        for line in lines {
            statement = statement.strip_suffix('\\').unwrap().to_string();
            statement.push_str(line.trim_start());
        }
        let statement = statement
            .replace("{label}", "Person")
            .replace("{key_prop}", "nconst")
            .replace("{reltype}", "KNOWS")
            .replace("{{", "{")
            .replace("}}", "}");

        for driver in COUNTERPARTS {
            let python = driver
                .split_once("STMT = (")
                .unwrap()
                .1
                .split_once("\")\n")
                .unwrap()
                .0;
            let python: String = python
                .split('"')
                .skip(1)
                .step_by(2)
                .collect::<Vec<_>>()
                .concat();
            assert_eq!(statement, python);
        }
    }
}
