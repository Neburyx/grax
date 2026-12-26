//! Ad-hoc **stress / overload** exploration. All three rows run in the default test runner
//! (`stress_batched_ingest_throughput` and `stress_supernode_scaling` at a reduced scale,
//! `stress_overload_write_cap` at its own small cap). For throughput numbers that mean something, run them in
//! `--release`: a debug build is ~10–30× slower and CPU-bound on debug codegen (not the engine):
//!   `cargo test --release -p grax-storage --test stress_report -- --include-ignored --nocapture --test-threads=1`
//! Throughput and latency are printed, not compared, and the bounded-write guards are confirmed to
//! fire under overload. Numbers are **indicative** on this dev laptop (macOS `F_FULLFSYNC`);
//! authoritative wall-clock is the pinned NVMe bench host.
//! Temporary targets resolve under `env::temp_dir()`, which is `tmpfs` (RAM-backed) on some hosts
//! where `fsync` never reaches durable media. Point `TMPDIR` at a real filesystem before collecting
//! comparable measurements (ADR-077).
#![cfg(unix)]

use grax_core::{Direction, RelTypeId};
use grax_storage::{database_physical_bytes, Database, StorageError, WriteLimits};
use grax_testkit::{
    datasets, OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget,
};
use grax_topology::{StoreProductTopology, Topology};
use std::collections::BTreeMap;
use std::time::Instant;

type Props = BTreeMap<grax_core::PropKeyId, grax_core::Value>;

fn mib(bytes: u64) -> f64 {
    bytes as f64 / (1024.0 * 1024.0)
}

/// Sustained **batched** ingest (the HF-3-relevant number — not the per-commit-fsync figure the
/// micro-bench shows). Batching amortizes the `Immediate` fsync over 5 000 edges/commit.
#[test]
fn stress_batched_ingest_throughput() {
    // Ten commits of 5 000 edges: the batched path is still exercised repeatedly, and the counts are
    // exact at any size. Throughput is printed, not compared.
    const NODES: u64 = 50_000;
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("ingest").unwrap());
    let path = authority.path().unwrap();
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();

    let t = Instant::now();
    let (nodes, edges) = datasets::build_chain(db, NODES).unwrap();
    let elapsed = t.elapsed();

    let file = database_physical_bytes(&path).unwrap();
    let eps = edges as f64 / elapsed.as_secs_f64();
    let nps = nodes as f64 / elapsed.as_secs_f64();
    eprintln!(
        "\n=== BATCHED INGEST ({nodes} nodes + {edges} edges, 5000/commit) ===\n\
         wall = {:.2}s | {:.0} edges/sec | {:.0} nodes/sec | file = {:.1} MiB\n\
         (HF-3 target ≥ 50,000 edges/sec — indicative on laptop; bench-host authoritative)",
        elapsed.as_secs_f64(),
        eps,
        nps,
        mib(file),
    );
    assert_eq!(db.node_count().unwrap(), nodes);
    assert_eq!(db.edge_count().unwrap(), edges);
    owned.close().unwrap();
}

/// A **massive supernode** — the fixture that separates O(1) from O(degree). Times the three access
/// patterns on the same hot node.
#[test]
fn stress_supernode_scaling() {
    // Large enough that the hub's degree dwarfs any per-call overhead (the O(1) degree against the
    // O(degree) scan still differ by orders of magnitude); the assertions are exact at any size.
    const DEGREE: u64 = 50_000;
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("supernode").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();

    let t = Instant::now();
    let (hub, leaves) = datasets::build_supernode(db, DEGREE).unwrap();
    let build = t.elapsed();
    let one_leaf = *leaves.last().unwrap();

    let topo = StoreProductTopology::new(db.snapshot_read().unwrap());

    // (a) O(1) degree via counters — should be microseconds regardless of degree.
    let t = Instant::now();
    let deg = topo.degree(hub, Direction::Outgoing, None).unwrap();
    let t_degree = t.elapsed();

    // (b) bound-endpoint edges_between via the E index — ~sub-µs prefix scan on a supernode.
    let t = Instant::now();
    let between: usize = topo
        .edges_between(hub, one_leaf, Direction::Outgoing, None)
        .unwrap()
        .count();
    let t_between = t.elapsed();

    // (c) full streaming neighbor scan — O(degree), but 0 alloc/neighbor (no Vec materialization).
    let t = Instant::now();
    let mut scanned = 0u64;
    for item in topo.neighbors(hub, Direction::Outgoing, None).unwrap() {
        item.unwrap();
        scanned += 1;
    }
    let t_scan = t.elapsed();

    eprintln!(
        "\n=== SUPERNODE (out-degree {DEGREE}) ===\n\
         build            = {:.2}s\n\
         degree(Out) O(1) = {:>10.3?}  -> {deg}\n\
         edges_between E  = {:>10.3?}  -> {between} match (of {DEGREE} incident)\n\
         full scan O(deg) = {:>10.3?}  -> {scanned} neighbors ({:.0} neighbors/sec, streaming)\n\
         => degree is ~{:.0}x faster than the full scan for the same node",
        build.as_secs_f64(),
        t_degree,
        t_between,
        t_scan,
        scanned as f64 / t_scan.as_secs_f64(),
        t_scan.as_secs_f64() / t_degree.as_secs_f64().max(1e-9),
    );
    assert_eq!(deg, DEGREE);
    assert_eq!(between, 1);
    assert_eq!(scanned, DEGREE);
    drop(topo);
    owned.close().unwrap();
}

/// **Overload the bounded-write guard**: pour edges into a *single* `WriteTxn` until the cumulative
/// `max_write_mutations` cap trips — the txn must go rollback-only (`WriteTooLarge`), not OOM or
/// corrupt. Proves the back-pressure contract under a hostile single transaction.
#[test]
fn stress_overload_write_cap() {
    // a low cap so we trip it fast
    let limits = WriteLimits {
        max_write_mutations: 100_000,
        ..WriteLimits::default()
    };
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("cap").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| {
        Database::create_with_limits(path, limits)
    })
    .unwrap();
    let db = owned.handle();
    let (a, b);
    {
        let w = db.begin_write().unwrap();
        a = w.create_node(vec![], Props::new()).unwrap();
        b = w.create_node(vec![], Props::new()).unwrap();
        w.commit().unwrap();
    }

    let w = db.begin_write().unwrap();
    let mut created = 0u64;
    let mut tripped = None;
    for _ in 0..1_000_000u64 {
        match w.create_edge(a, b, RelTypeId(0), Props::new()) {
            Ok(_) => created += 1,
            Err(e) => {
                tripped = Some(e);
                break;
            }
        }
    }
    let poisoned = w.commit();

    eprintln!(
        "\n=== OVERLOAD WRITE CAP (max_write_mutations = 100,000) ===\n\
         accepted {created} edges into one txn, then tripped: {:?}\n\
         commit after trip: {:?} (must refuse — rollback-only)",
        tripped.as_ref().map(|e| format!("{e}")),
        poisoned.as_ref().map(|_| "OK").map_err(|e| format!("{e}")),
    );
    assert!(matches!(tripped, Some(StorageError::WriteTooLarge { .. })));
    assert!(poisoned.is_err(), "a poisoned txn must refuse to commit");

    // the store is untouched by the rejected mega-txn
    assert_eq!(db.node_count().unwrap(), 2);
    assert_eq!(db.edge_count().unwrap(), 0);
    db.verify_consistency_for_test().unwrap();
    owned.close().unwrap();
}
