//! Allocations-per-operation gate (phase-1, perf-contract §2 — **machine-independent**, the P0B
//! Spike-2 counting-allocator metric). Two properties that must hold regardless of host:
//! 1. a neighbor scan allocates **~O(1)**, not O(degree) — the streaming `Neighbors` cursor must not
//!    re-materialize the adjacency into a `Vec` (allocations must be *sublinear* in degree);
//! 2. ingest allocations-per-edge are bounded (a regression tripwire on the Coordinator write path).
#![cfg(unix)]

use grax_core::{Direction, NodeId, RelTypeId};
use grax_storage::Database;
use grax_testkit::{
    datasets, OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget,
};
use grax_topology::{StoreProductTopology, Topology};
use std::alloc::{GlobalAlloc, Layout, System};
use std::collections::BTreeMap;
use std::hint::black_box;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

type Props = BTreeMap<grax_core::PropKeyId, grax_core::Value>;

// ---- arm-gated counting global allocator (mirrors P0B Spike 2) -------------------------------
static ALLOCS: AtomicU64 = AtomicU64::new(0);
static ARMED: AtomicBool = AtomicBool::new(false);

struct Counting;
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        if ARMED.load(Ordering::Relaxed) {
            ALLOCS.fetch_add(1, Ordering::Relaxed);
        }
        System.alloc(layout)
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        System.dealloc(ptr, layout)
    }
    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        if ARMED.load(Ordering::Relaxed) {
            ALLOCS.fetch_add(1, Ordering::Relaxed);
        }
        System.realloc(ptr, layout, new_size)
    }
}

#[global_allocator]
static GLOBAL: Counting = Counting;

fn reset_arm() {
    ALLOCS.store(0, Ordering::Relaxed);
    ARMED.store(true, Ordering::Relaxed);
}
fn disarm() -> u64 {
    ARMED.store(false, Ordering::Relaxed);
    ALLOCS.load(Ordering::Relaxed)
}

/// Allocations to fully iterate the outgoing neighbors of `hub` through the real `Topology`.
fn scan_allocs(db: &Database, hub: NodeId) -> u64 {
    reset_arm();
    let topo = StoreProductTopology::new(db.snapshot_read().unwrap());
    let mut n = 0u64;
    for item in topo.neighbors(hub, Direction::Outgoing, None).unwrap() {
        black_box(item.unwrap());
        n += 1;
    }
    let allocs = disarm();
    assert!(n > 0);
    allocs
}

// NOTE: both measurements live in **one** `#[test]` on purpose — the counting allocator is
// process-global, so a *second* concurrently-running test thread in this binary would pollute the
// armed window. One test ⇒ no other thread runs during measurement.
#[test]
fn allocation_per_operation_gates() {
    neighbor_scan_is_sublinear_in_degree();
    ingest_alloc_per_edge_is_bounded();
    ingest_alloc_per_edge_batched();
}

fn neighbor_scan_is_sublinear_in_degree() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("scan").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    let (small, _) = datasets::build_supernode(db, 64).unwrap();
    let (large, _) = datasets::build_supernode(db, 1024).unwrap();

    // warm once (first scan may allocate one-time caches) then measure
    let _ = scan_allocs(db, small);
    let a_small = scan_allocs(db, small);
    let a_large = scan_allocs(db, large);

    let extra_neighbors = 1024 - 64;
    let extra_allocs = a_large.saturating_sub(a_small);
    eprintln!(
        "[alloc:scan] degree64={a_small} allocs, degree1024={a_large} allocs; \
         marginal over {extra_neighbors} extra neighbors = {extra_allocs} allocs \
         ({:.4} alloc/neighbor)",
        extra_allocs as f64 / extra_neighbors as f64
    );
    // O(degree) would be ~1 alloc/neighbor (the old Vec). Streaming must be far sublinear.
    assert!(
        extra_allocs * 4 < extra_neighbors,
        "neighbor scan allocates ~O(degree) ({extra_allocs} allocs for {extra_neighbors} extra neighbors) — cursor not streaming?"
    );

    owned.close().unwrap();
}

fn ingest_alloc_per_edge_is_bounded() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("ingest").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    // a small pool of endpoints
    let mut nodes = Vec::new();
    {
        let w = db.begin_write().unwrap();
        for _ in 0..16 {
            nodes.push(w.create_node(vec![], Props::new()).unwrap());
        }
        w.commit().unwrap();
    }

    const EDGES: u64 = 4_000;
    reset_arm();
    let w = db.begin_write().unwrap();
    for i in 0..EDGES {
        let a = nodes[(i % nodes.len() as u64) as usize];
        let b = nodes[((i + 1) % nodes.len() as u64) as usize];
        w.create_edge(a, b, RelTypeId(0), Props::new()).unwrap();
    }
    let allocs = disarm();
    w.commit().unwrap();

    let per_edge = allocs as f64 / EDGES as f64;
    eprintln!("[alloc:ingest] {allocs} allocs / {EDGES} edges = {per_edge:.1} alloc/edge");
    // Regression tripwire (not a contract floor): the Coordinator's per-edge write path currently
    // re-opens ~9 tables per edge (each `open_table` allocates) + postcard-encodes the record
    // (~112 alloc/edge measured). Caching open table handles across ops within a `WriteTxn` is a
    // future optimization; this guards against a *gross* regression.
    assert!(
        per_edge <= 150.0,
        "ingest alloc/edge {per_edge:.1} regressed past 150"
    );

    owned.close().unwrap();
}

/// `alloc_ops::ingest_alloc_per_edge_batched` (`phase-3-indexing.md`): the same workload as
/// [`ingest_alloc_per_edge_is_bounded`], but through `WriteTxn::ingest` (P3 slice 5), which opens
/// every table **once** for the whole batch instead of once per `create_edge` call. Must sit well
/// below the unbatched path's ~112 alloc/edge.
fn ingest_alloc_per_edge_batched() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("ingest-batched").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    let mut nodes = Vec::new();
    {
        let w = db.begin_write().unwrap();
        for _ in 0..16 {
            nodes.push(w.create_node(vec![], Props::new()).unwrap());
        }
        w.commit().unwrap();
    }

    const EDGES: u64 = 4_000;
    reset_arm();
    let w = db.begin_write().unwrap();
    w.ingest(|b| {
        for i in 0..EDGES {
            let a = nodes[(i % nodes.len() as u64) as usize];
            let bb = nodes[((i + 1) % nodes.len() as u64) as usize];
            b.create_edge(a, bb, RelTypeId(0), Props::new())?;
        }
        Ok(())
    })
    .unwrap();
    let allocs = disarm();
    w.commit().unwrap();

    let per_edge = allocs as f64 / EDGES as f64;
    eprintln!("[alloc:ingest-batched] {allocs} allocs / {EDGES} edges = {per_edge:.1} alloc/edge");
    // Ceiling set from the real post-implementation measurement (`phase-3-indexing.md` acceptance
    // row), not asserted in advance: ~8.6 alloc/edge measured (release build) -- a ~13x reduction
    // from the unbatched path's ~112.5/edge, since every table is opened once for the whole batch
    // instead of once per `create_edge` call. The remaining allocs are per-op (record postcard
    // encode, key `Vec`s) that batching the table opens can't remove. Same ~1.3-1.75x headroom over
    // the measured value as the unbatched gate above (150 over ~112.5).
    assert!(
        per_edge <= 15.0,
        "batched ingest alloc/edge {per_edge:.1} regressed past 15"
    );

    owned.close().unwrap();
}
