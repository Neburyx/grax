//! Phase-1 wall-clock benches (criterion) for the B+E hot paths (perf-contract §1). **Wall-clock is
//! device-sensitive**: these are the HF-1..HF-4 candidates but their authoritative pass/fail lives on
//! the pinned NVMe bench host (ADR-020) — on this dev laptop (Apple M3 Max, macOS `F_FULLFSYNC`) the
//! numbers are **indicative only** (HF-4 already measured AT RISK in P0B). Run with
//! `cargo bench -p grax-storage -- --save-baseline p1` to track regressions.
//!
//! - `ingest_edges`          → HF-3 (≥ 50,000 edges/sec, sustained single-writer, batched)
//! - `expand_1hop`           → HF-2 (1-hop expansion p99 < 2 ms, degree ≤ ~100)
//! - `commit_latency`        → HF-4 (single small commit `Immediate` fsync p99 < 5 ms)
//! - `edges_between_supernode` → bound-endpoint E-index lookup on a supernode (~0.4 µs target)
//!
//! The output names no storage engine and is not for comparisons or published figures.

use criterion::{criterion_group, criterion_main, BatchSize, Criterion, Throughput};
use grax_core::{Direction, NodeId, RelTypeId};
use grax_storage::Database;
use grax_testkit::{
    datasets, OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget,
};
use grax_topology::{StoreProductTopology, Topology};
use std::collections::BTreeMap;
use std::hint::black_box;

type Props = BTreeMap<grax_core::PropKeyId, grax_core::Value>;

/// HF-3: sustained single-writer ingest throughput (each `create_edge` = one `Immediate` commit).
fn ingest_edges(c: &mut Criterion) {
    let mut group = c.benchmark_group("ingest");
    group.throughput(Throughput::Elements(1));
    group.bench_function("create_edge_committed", |b| {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("ingest").unwrap());
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        {
            let db = owned.handle();
            let a = db.create_node(vec![], Props::new()).unwrap();
            let d = db.create_node(vec![], Props::new()).unwrap();
            b.iter(|| {
                db.create_edge(black_box(a), black_box(d), RelTypeId(0), Props::new())
                    .unwrap();
            });
        }
        owned.close().unwrap();
    });
    group.finish();
}

/// HF-2: one-hop expansion over a moderate-degree node via the streaming `Topology::neighbors`.
fn expand_1hop(c: &mut Criterion) {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("expand").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    {
        let db = owned.handle();
        let (hub, _) = datasets::build_supernode(db, 100).unwrap();

        c.bench_function("expand_1hop_degree_100", |b| {
            b.iter(|| {
                let topo = StoreProductTopology::new(db.snapshot_read().unwrap());
                let mut n = 0u64;
                for item in topo
                    .neighbors(black_box(hub), Direction::Outgoing, None)
                    .unwrap()
                {
                    let _ = black_box(item.unwrap());
                    n += 1;
                }
                black_box(n)
            });
        });
    }
    owned.close().unwrap();
}

/// HF-4: single small commit latency (fsync-bound — the metric most sensitive to the host device).
fn commit_latency(c: &mut Criterion) {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("commit").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    {
        let db = owned.handle();
        c.bench_function("single_node_commit", |b| {
            b.iter_batched(
                || (),
                |()| {
                    db.create_node(black_box(vec![]), Props::new()).unwrap();
                },
                BatchSize::SmallInput,
            );
        });
    }
    owned.close().unwrap();
}

/// Bound-endpoint `edges_between` on a supernode: the E index turns an O(degree) scan into a ~0.4 µs
/// prefix scan (ADR-057).
fn edges_between_supernode(c: &mut Criterion) {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("between").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    {
        let db = owned.handle();
        let (hub, leaves) = datasets::build_supernode(db, 5_000).unwrap();
        let leaf: NodeId = *leaves.last().unwrap();

        c.bench_function("edges_between_supernode_5k", |b| {
            b.iter(|| {
                let topo = StoreProductTopology::new(db.snapshot_read().unwrap());
                let mut n = 0u64;
                for item in topo
                    .edges_between(black_box(hub), black_box(leaf), Direction::Outgoing, None)
                    .unwrap()
                {
                    let _ = black_box(item.unwrap());
                    n += 1;
                }
                black_box(n)
            });
        });
    }
    owned.close().unwrap();
}

criterion_group!(
    benches,
    ingest_edges,
    expand_1hop,
    commit_latency,
    edges_between_supernode
);
criterion_main!(benches);
