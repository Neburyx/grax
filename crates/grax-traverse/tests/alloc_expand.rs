//! `alloc_expand` (V3 division F7, OQ-2): `Expand` adds **zero** allocations per relationship over
//! the bare counted topology stream. The storage stream itself allocates sublinearly in degree
//! (`grax-storage/tests/alloc_ops.rs`), so the assertion compares marginals: between hubs of N and
//! 2N relationships, the operator's marginal minus the bare stream's marginal is 0.
//!
//! The allocator counts process-wide, so this binary holds exactly one `#[test]`. Fixture build,
//! topology and operator construction, and owner cleanup stay outside the armed window.

use std::alloc::{GlobalAlloc, Layout, System};
use std::hint::black_box;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use grax_core::{Direction, MemoryGovernor, NodeId};
use grax_storage::{Database, SnapshotRead};
use grax_testkit::{
    datasets, OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget,
};
use grax_topology::{StoreProductTopology, Topology};
use grax_traverse::{Caps, ExecCtx, Expand, Frame, NoProfile, NodesByIds, OpId, Operator};

static ALLOCS: AtomicU64 = AtomicU64::new(0);
static ARMED: AtomicBool = AtomicBool::new(false);

struct Counting;

// Delegates every call to `System`; only counts while armed.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        if ARMED.load(Ordering::Relaxed) {
            ALLOCS.fetch_add(1, Ordering::Relaxed);
        }
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        if ARMED.load(Ordering::Relaxed) {
            ALLOCS.fetch_add(1, Ordering::Relaxed);
        }
        unsafe { System.realloc(ptr, layout, new_size) }
    }
}

#[global_allocator]
static GLOBAL: Counting = Counting;

fn counted(body: impl FnOnce()) -> u64 {
    ALLOCS.store(0, Ordering::Relaxed);
    ARMED.store(true, Ordering::Relaxed);
    body();
    ARMED.store(false, Ordering::Relaxed);
    ALLOCS.load(Ordering::Relaxed)
}

type Topo = StoreProductTopology<SnapshotRead>;

/// Allocations and items to drain `hub`'s outgoing stream through the topology directly.
fn bare(topo: &Topo, hub: NodeId) -> (u64, u64) {
    let mut items = 0u64;
    let allocs = counted(|| {
        let stream = topo
            .neighbors(hub, Direction::Outgoing, None)
            .expect("open");
        for item in stream {
            black_box(item.expect("item"));
            items += 1;
        }
    });
    (allocs, items)
}

/// Allocations and rows to drive `Expand` over `hub` to its end.
fn operator(topo: &Topo, hub: NodeId) -> (u64, u64) {
    let gov = MemoryGovernor::new(1 << 20);
    let ctx = ExecCtx::new(&NoProfile, &gov, Caps::default());
    let input = Box::new(NodesByIds::new(OpId(0), vec![hub], 0));
    let mut op = Expand::new(OpId(1), input, topo, 0, 1, 2, Direction::Outgoing, None);
    let mut frame = Frame::new(3, 1);
    let mut rows = 0u64;
    let allocs = counted(|| {
        while op.next(&mut frame, &ctx).expect("pull") {
            rows += 1;
        }
    });
    (allocs, rows)
}

/// Warms once, then measures; the drive must see exactly `degree` relationships.
fn measure(f: impl Fn(&Topo, NodeId) -> (u64, u64), topo: &Topo, hub: NodeId, degree: u64) -> u64 {
    f(topo, hub);
    let (allocs, seen) = f(topo, hub);
    assert_eq!(seen, degree, "every relationship of the hub is driven");
    allocs
}

#[test]
fn expand_is_zero_marginal_alloc_per_relationship() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("alloc-expand").expect("reserve"),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path))
        .expect("create the database");
    let db = owned.handle();
    let (small, _) = datasets::build_supernode(db, 64).expect("hub of 64");
    let (large, _) = datasets::build_supernode(db, 128).expect("hub of 128");
    let topo = StoreProductTopology::new(db.snapshot_read().expect("snapshot"));

    let (bare_small, bare_large) = (
        measure(bare, &topo, small, 64),
        measure(bare, &topo, large, 128),
    );
    let (op_small, op_large) = (
        measure(operator, &topo, small, 64),
        measure(operator, &topo, large, 128),
    );
    eprintln!(
        "[alloc:expand] bare 64={bare_small} 128={bare_large}; Expand 64={op_small} 128={op_large}"
    );
    let bare_marginal = bare_large as i64 - bare_small as i64;
    let op_marginal = op_large as i64 - op_small as i64;
    assert_eq!(
        op_marginal - bare_marginal,
        0,
        "Expand allocates per relationship beyond its topology stream"
    );

    drop(topo);
    owned.close().expect("close");
}
