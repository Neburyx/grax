//! Incremental edge writes into an already-large loaded IMDB graph: the cost a live graph pays per
//! commit, which bulk loading amortizes away.
//!
//! Every bulk amplification figure comes from 10,000-edge batches, where one root-to-leaf rewrite
//! cascade is shared by thousands of edges. A workload taking continuous edge inserts gets no such
//! sharing, and this driver measures that case directly. Each arm resets its own fresh closed copy of
//! the loaded base, opens it, and inserts `--edges-per-arm` new `KNOWS` edges between existing nodes,
//! `txn` edges per transaction, so every arm starts from the identical tree. The reset, the open and
//! the close all sit outside the counter and timer window, so the copy's own writes never reach the
//! process write counter the per-edge figure divides (the device counter is device-wide).
//!
//! Two axes are swept as a cross product:
//!
//! - `--arms`: edges per transaction (default `1,10,100,1000`).
//! - `--working-sets`: the size of the hot node subset the endpoints are drawn from, scattered
//!   randomly over the whole id space; `0` draws the pool over the whole node space, the
//!   uniformly-random control (default `0`).
//!
//! Per arm the report records edges/s, commit latency percentiles, physical bytes written per edge,
//! and that figure divided by a measured reference of the durable bytes one edge adds
//! (`--durable-bytes-per-edge`, default 525). Physical-write counters come from the process and
//! block-device statistics, so a host without them fails at the first counter read instead of
//! publishing a figure.
//!
//! Reproduce with `imdb-incremental --base <loaded.db> --arms 1,10,100,1000 --edges-per-arm 20000`;
//! the report is printed to stdout and, with `--out`, written to that path once every arm has run.
//!
//! The two axes are expected to interact rather than act independently: redb's in-place fast path
//! fires only for a page **already dirtied in the current transaction**, so a 1-edge transaction
//! can never reuse a dirty page no matter how tight the working set. Locality should therefore pay
//! only in combination with batching. Measuring the cross product is what tests that.
#![forbid(unsafe_code)]

use grax::PropMap;
use graxbench::{phase_amplification, read_counters, splitmix64, Budget, Stats};
use std::time::Instant;

fn main() {
    let mut base = concat!(env!("CARGO_MANIFEST_DIR"), "/../../data/imdb-42-ingest.db").to_string();
    let mut work = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../data/imdb-incremental.db"
    )
    .to_string();
    let mut arms: Vec<u64> = vec![1, 10, 100, 1000];
    // `0` is a sentinel meaning "the whole node space" (the uniformly-random control).
    let mut working_sets: Vec<u64> = vec![0];
    let mut edges_per_arm = 20_000u64;
    let mut ceiling_mib = 11 * 1024usize;
    let mut cache_mib = 4 * 1024usize;
    let mut device = "nvme1n1".to_string();
    // Durable bytes one edge adds, measured on the bulk ingest run
    // (`imdb_load_ingest_2m_redb420.json`: 3.50 GiB db growth / 7,154,861 edges). Used as the
    // amplification denominator because at incremental volumes the FILE barely grows -- redb reuses
    // freed pages -- so file growth is ~0 and useless as a denominator. Dividing by this reference
    // reproduces the known 17.7x for the bulk arm, which is what validates the metric.
    let mut durable_bytes_per_edge = 525.0f64;
    let mut out: Option<String> = None;
    let mut it = std::env::args().skip(1);
    while let Some(k) = it.next() {
        let mut v = || it.next().expect("missing value");
        match k.as_str() {
            "--base" => base = v(),
            "--work" => work = v(),
            "--arms" => arms = v().split(',').map(|s| s.parse().unwrap()).collect(),
            "--working-sets" => working_sets = v().split(',').map(|s| s.parse().unwrap()).collect(),
            "--edges-per-arm" => edges_per_arm = v().parse().unwrap(),
            "--ceiling-mib" => ceiling_mib = v().parse().unwrap(),
            "--cache-mib" => cache_mib = v().parse().unwrap(),
            "--device" => device = v(),
            "--durable-bytes-per-edge" => durable_bytes_per_edge = v().parse().unwrap(),
            "--out" => out = Some(v()),
            other => panic!("unknown arg {other}"),
        }
    }
    let budget = Budget {
        ceiling_mib,
        cache_mib,
    };

    let base_bytes = grax_storage::database_physical_bytes(&base)
        .unwrap_or_else(|e| panic!("base db {base}: {e}"));
    eprintln!(
        "base graph: {} ({:.2} GiB)",
        base,
        base_bytes as f64 / (1u64 << 30) as f64
    );

    let mut results = serde_json::Map::new();
    for &ws in &working_sets {
        for &txn_edges in &arms {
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
            let dict = graxbench::intern(&db);

            // The hot subset. Chosen randomly across the whole id space rather than as a contiguous
            // run, because nodes a live workload has "recently touched" were created at different times
            // and are scattered through the key space -- a contiguous pool would flatter the result by
            // making the adjacency pages artificially adjacent.
            let pool_size = if ws == 0 {
                node_count
            } else {
                ws.min(node_count)
            };
            let pool: Vec<u64> = (0..pool_size)
                .map(|i| splitmix64(0x9001_0000_0000_0001u64 ^ i) % node_count + 1)
                .collect();
            let endpoints: Vec<(u64, u64)> = (0..edges_per_arm)
                .map(|i| {
                    let s = pool[(splitmix64(0x1CA5_EED0_0000_0001u64 ^ i) % pool_size) as usize];
                    let d = pool[(splitmix64(0x1CB5_EED0_0000_0002u64 ^ i) % pool_size) as usize];
                    (s, d)
                })
                .collect();

            let before = read_counters(&work, &device).expect("read physical-I/O counters");
            let mut samples = Vec::with_capacity((edges_per_arm / txn_edges) as usize + 1);
            let t0 = Instant::now();
            let mut written = 0u64;
            let mut i = 0usize;
            while i < endpoints.len() {
                let end = (i + txn_edges as usize).min(endpoints.len());
                let t = Instant::now();
                let w = db.storage().begin_write().expect("begin write");
                w.ingest(|b| {
                    for &(s, d) in &endpoints[i..end] {
                        b.create_edge(
                            grax::NodeId(s),
                            grax::NodeId(d),
                            dict.knows,
                            PropMap::new(),
                        )?;
                    }
                    Ok(())
                })
                .expect("ingest");
                w.commit().expect("commit");
                samples.push(t.elapsed());
                written += (end - i) as u64;
                i = end;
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
                "every attempted edge must have been created"
            );

            let stats = Stats::from_samples(samples, wall, written);
            let amp = phase_amplification(&format!("txn={txn_edges}"), before, after)
                .expect("compute write amplification");
            // Per-edge physical cost is the figure that matters for a live graph: bulk amortization is
            // exactly what an incremental workload does not get.
            let proc_bytes = amp["process_write_bytes"].as_u64().unwrap_or(0);
            let per_edge = proc_bytes as f64 / written as f64;
            let amp_vs_durable = per_edge / durable_bytes_per_edge;
            let ws_label = if ws == 0 {
                "all".to_string()
            } else {
                ws.to_string()
            };
            eprintln!(
                "ws={ws_label:<9} txn={txn_edges:<5} {:>8.0} edges/s  p50 {:>7.3} ms  \
             {:>9.0} B/edge  {:>5.0}x amplification",
                written as f64 / wall.as_secs_f64(),
                stats.p50_ms,
                per_edge,
                amp_vs_durable,
            );

            results.insert(
                format!("ws={ws_label},txn={txn_edges}"),
                serde_json::json!({
                    "working_set": if ws == 0 { node_count } else { ws },
                    "working_set_is_whole_graph": ws == 0,
                    "txn_edges": txn_edges,
                    "edges_written": written,
                    "wall_secs": wall.as_secs_f64(),
                    "edges_per_sec": written as f64 / wall.as_secs_f64(),
                    "commits": stats.ops,
                    "commit_p50_ms": stats.p50_ms,
                    "commit_p90_ms": stats.p90_ms,
                    "commit_p99_ms": stats.p99_ms,
                    "commit_max_ms": stats.max_ms,
                    "bytes_written_per_edge": per_edge,
                    "amplification_vs_durable_bytes_per_edge": amp_vs_durable,
                    // Retained for completeness, but its `*_amplification` ratios are null at these
                    // volumes: the file does not measurably grow, so the denominator is ~0.
                    "raw_counters": amp,
                }),
            );
            drop(db);
            grax_storage::destroy_database(&work).expect("destroy closed work database");
        }
    }

    let report = serde_json::json!({
        "dataset": "imdb",
        "measurement": "incremental edge writes into an already-large graph",
        "base_db": base,
        "base_db_bytes": base_bytes,
        "edges_per_arm": edges_per_arm,
        "durable_bytes_per_edge_reference": durable_bytes_per_edge,
        "working_sets": working_sets,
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
    //! The Slice 7b driver contract, checked against this file's own text. The needles are split with
    //! `concat!` so this module adds no occurrence of any string it counts or orders.

    const SOURCE: &str = include_str!("imdb-incremental.rs");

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
    }

    #[test]
    fn counter_reads_fail_closed_before_any_publication() {
        // Both counter reads `expect` their result, and both precede the stdout report and the
        // `--out` write, so a host without counters panics before anything is published.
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
            assert!(
                SOURCE[at..line_end].contains(".expect("),
                "{}",
                &SOURCE[at..line_end]
            );
            assert!(publish.iter().all(|&p| at < p));
        }
    }

    #[test]
    fn report_carries_the_dataset_and_base_size_bindings() {
        for needle in [
            concat!("\"dataset\": ", "\"imdb\""),
            concat!("\"working_sets\"", ":"),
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
}
