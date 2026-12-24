//! Endpoint-pair lookup probe: samples real edges from a loaded database, checks the pair swap
//! identity for every one of them, then times warm `pair` lookups in both orientations.
//!
//! Schema v2 keeps one endpoint-pair table, `OUT_PAIR`, keyed `(src, dst, type, edge)`.
//! `TopologyReadProduct::pair(a, b, ty, outgoing)` answers the incoming orientation from the same
//! table by swapping the endpoints, so for a real edge `a -> b` of type `t`:
//!
//! - `pair(a, b, t, outgoing)` lists the edge;
//! - `pair(b, a, t, incoming)` lists exactly the same entries;
//! - `pair(b, a, t, outgoing)` and `pair(a, b, t, incoming)` agree as well (both list the
//!   reverse-direction edges, usually none).
//!
//! Every sampled edge is checked against all three before any timing. An earlier investigation used
//! this probe to compare layouts with and without a separate `IN_PAIR` table; that table no longer
//! exists, so this probe measures the current single-table layout only.
//!
//! The run is warm: one untimed pass over every sample, then one timed outgoing and one timed
//! incoming lookup per sample. Each direction reports the shared `Stats` shape (p50, p90, p99).
//!
//! Usage: `pair-probe --db PATH [--samples N] [--ceiling-mib N] [--cache-mib N] [--out FILE]`.
//!
//! The output names no storage engine and is not for comparisons or published figures.
#![forbid(unsafe_code)]

use grax::EdgeId;
use grax_storage::{SnapshotRead, TopologyReadProduct};
use graxbench::{splitmix64, Budget, Stats};
use std::time::{Duration, Instant};

const SAMPLE_SEED: u64 = 0x9A1B_0000_0000_0001;

/// One sampled edge: `(edge id, source, destination, relationship type)`.
type Sample = (u64, u64, u64, u32);

fn main() {
    let mut db_path: Option<String> = None;
    let mut samples = 20_000usize;
    let mut ceiling_mib = 11 * 1024usize;
    let mut cache_mib = 4 * 1024usize;
    let mut out: Option<String> = None;
    let mut it = std::env::args().skip(1);
    while let Some(k) = it.next() {
        let mut v = || it.next().expect("missing value");
        match k.as_str() {
            "--db" => db_path = Some(v()),
            "--samples" => samples = v().parse().unwrap(),
            "--ceiling-mib" => ceiling_mib = v().parse().unwrap(),
            "--cache-mib" => cache_mib = v().parse().unwrap(),
            "--out" => out = Some(v()),
            other => panic!("unknown arg {other}"),
        }
    }
    let db_path = db_path.expect("--db is required");
    assert!(samples > 0, "--samples must be at least 1");
    let budget = Budget {
        ceiling_mib,
        cache_mib,
    };

    let db = graxbench::open_db(&db_path, budget);
    let view = db.storage().snapshot_read().expect("snapshot read");
    let edge_count = view.edge_count().expect("edge count");
    assert!(
        edge_count > 0,
        "pair-probe needs a loaded database with edges; {db_path} has none"
    );
    let sampled = sample_edges(&view, db.storage().database_id(), edge_count, samples);
    assert!(
        !sampled.is_empty(),
        "no live edge found in {} draws over {db_path}",
        samples.saturating_mul(20)
    );
    eprintln!(
        "sampled {} edges of {edge_count} ({} requested)",
        sampled.len(),
        samples
    );

    for &sample in &sampled {
        check_swap_identity(&view, sample);
    }
    eprintln!(
        "swap identity holds for all {} sampled edges",
        sampled.len()
    );

    // Warm pass: touch every page the timed pass will read.
    for &(_, src, dst, ty) in &sampled {
        view.pair(src, dst, Some(ty), true)
            .expect("warm outgoing pair");
        view.pair(dst, src, Some(ty), false)
            .expect("warm incoming pair");
    }

    let outgoing = time_direction(&view, &sampled, true);
    let incoming = time_direction(&view, &sampled, false);
    eprintln!(
        "outgoing p50 {:.3} ms, incoming p50 {:.3} ms",
        outgoing.p50_ms, incoming.p50_ms
    );

    let report = serde_json::json!({
        "db": db_path,
        "samples_requested": samples,
        "sampled_edges": sampled.len(),
        "memory": {"ceiling_mib": ceiling_mib, "store_cache_mib": cache_mib},
        "identity_checked": sampled.len(),
        "outgoing": outgoing,
        "incoming": incoming,
    });
    let text = serde_json::to_string_pretty(&report).unwrap();
    println!("{text}");
    if let Some(p) = out {
        std::fs::write(p, text).unwrap();
    }
}

/// Up to `want` live edges, drawn deterministically over the edge-id space `0..=edge_count` and
/// kept when the id resolves to a live edge. Bounded at `20 * want` draws so a sparse id space
/// cannot loop forever; duplicates are possible and harmless.
fn sample_edges(
    view: &SnapshotRead,
    database: grax::DatabaseId,
    edge_count: u64,
    want: usize,
) -> Vec<Sample> {
    let mut sampled = Vec::with_capacity(want);
    let mut draw = 0u64;
    let max_draws = (want as u64).saturating_mul(20);
    while sampled.len() < want && draw < max_draws {
        let id = splitmix64(SAMPLE_SEED ^ draw) % (edge_count + 1);
        draw += 1;
        if let Some(edge) = view.edge(EdgeId(id), database).expect("edge read") {
            sampled.push((edge.id.0, edge.src.0, edge.dst.0, edge.ty.0));
        }
    }
    sampled
}

/// Panic with the offending edge unless all three orientation identities hold for it.
fn check_swap_identity(view: &SnapshotRead, (edge, src, dst, ty): Sample) {
    let out_fwd = view.pair(src, dst, Some(ty), true).expect("outgoing pair");
    assert!(
        out_fwd.contains(&(edge, ty)),
        "edge {edge} ({src} -> {dst}, type {ty}) is missing from its own outgoing pair lookup"
    );
    let in_swapped = view.pair(dst, src, Some(ty), false).expect("incoming pair");
    assert_eq!(
        in_swapped, out_fwd,
        "edge {edge}: incoming pair({dst}, {src}) differs from outgoing pair({src}, {dst})"
    );
    let out_rev = view
        .pair(dst, src, Some(ty), true)
        .expect("reverse outgoing pair");
    let in_fwd = view
        .pair(src, dst, Some(ty), false)
        .expect("reverse incoming pair");
    assert_eq!(
        in_fwd, out_rev,
        "edge {edge}: incoming pair({src}, {dst}) differs from outgoing pair({dst}, {src})"
    );
}

/// One timed lookup per sample in one orientation: `outgoing` probes `pair(src, dst)`, incoming
/// probes the swapped `pair(dst, src)`. Both resolve the same `OUT_PAIR` range.
fn time_direction(view: &SnapshotRead, sampled: &[Sample], outgoing: bool) -> Stats {
    let mut latencies: Vec<Duration> = Vec::with_capacity(sampled.len());
    let mut rows = 0u64;
    let wall = Instant::now();
    for &(_, src, dst, ty) in sampled {
        let (a, b) = if outgoing { (src, dst) } else { (dst, src) };
        let t = Instant::now();
        let hits = view.pair(a, b, Some(ty), outgoing).expect("timed pair");
        latencies.push(t.elapsed());
        rows += hits.len() as u64;
    }
    Stats::from_samples(latencies, wall.elapsed(), rows)
}

#[cfg(test)]
mod tests {
    use super::*;
    use grax::PropMap;
    use graxbench::{create_db, intern, load_limits, load_nodes_batch, Spec};
    use std::path::{Path, PathBuf};

    fn scratch_path(name: &str) -> PathBuf {
        std::fs::canonicalize(std::env::temp_dir())
            .unwrap()
            .join(format!("pair-probe-test-{}-{name}.db", std::process::id()))
    }

    const TEST_BUDGET: Budget = Budget {
        ceiling_mib: 512,
        cache_mib: 64,
    };

    /// A 40-node graph with one edge per node to `(i * 7 + 3) % 40`, plus one reverse edge
    /// `3 -> 0` and one parallel edge `0 -> 3`, so the identities see lists of length 0, 1 and 2.
    fn build_fixture(path: &Path) -> (grax::Database, Vec<grax::NodeId>, u32) {
        let db = create_db(
            &path.to_string_lossy(),
            TEST_BUDGET,
            load_limits(1_000_000, 64),
        );
        let dict = intern(&db);
        let spec = Spec::new(40, 1);
        let (_, ids) = load_nodes_batch(&db, &dict, &spec, 40, false);
        let w = db.storage().begin_write().unwrap();
        w.ingest(|b| {
            for i in 0..40usize {
                b.create_edge(ids[i], ids[(i * 7 + 3) % 40], dict.knows, PropMap::new())?;
            }
            b.create_edge(ids[3], ids[0], dict.knows, PropMap::new())?;
            b.create_edge(ids[0], ids[3], dict.knows, PropMap::new())?;
            Ok(())
        })
        .unwrap();
        w.commit().unwrap();
        (db, ids, dict.knows.0)
    }

    #[test]
    fn every_sampled_edge_satisfies_the_swap_identity() {
        let path = scratch_path("identity");
        let _ = grax_storage::destroy_database(&path);
        let (db, ids, ty) = build_fixture(&path);
        let view = db.storage().snapshot_read().unwrap();
        let edges = view.edge_count().unwrap();
        assert_eq!(edges, 42);
        let sampled = sample_edges(&view, db.storage().database_id(), edges, 200);
        assert_eq!(sampled.len(), 200);
        for &sample in &sampled {
            check_swap_identity(&view, sample);
        }

        let (n0, n3) = (ids[0].0, ids[3].0);
        assert_eq!(view.pair(n0, n3, Some(ty), true).unwrap().len(), 2);
        assert_eq!(view.pair(n3, n0, Some(ty), true).unwrap().len(), 1);
        assert_eq!(
            view.pair(n3, n0, Some(ty), false).unwrap(),
            view.pair(n0, n3, Some(ty), true).unwrap()
        );

        let outgoing = time_direction(&view, &sampled, true);
        let incoming = time_direction(&view, &sampled, false);
        assert_eq!(outgoing.ops, 200);
        assert_eq!(outgoing.rows_total, incoming.rows_total);
        drop(view);
        drop(db);
        grax_storage::destroy_database(&path).unwrap();
    }

    #[test]
    fn sampling_is_deterministic_and_bounded() {
        let path = scratch_path("sampling");
        let _ = grax_storage::destroy_database(&path);
        let (db, _, _) = build_fixture(&path);
        let view = db.storage().snapshot_read().unwrap();
        let database = db.storage().database_id();
        let first = sample_edges(&view, database, 42, 50);
        assert_eq!(first, sample_edges(&view, database, 42, 50));
        assert!(first.iter().all(|&(id, ..)| id <= 42));
        // A huge id space with only 42 live edges stops after the bounded number of draws.
        let sparse = sample_edges(&view, database, u64::MAX - 1, 5);
        assert!(sparse.len() < 5);
        drop(view);
        drop(db);
        grax_storage::destroy_database(&path).unwrap();
    }
}
