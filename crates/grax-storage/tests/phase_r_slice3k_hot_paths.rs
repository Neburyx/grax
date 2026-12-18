//! Phase R Slice 3k allocation/lifetime closure for both explicit read products and all four
//! storage cursor families. Allocation windows are process-global, so this binary deliberately has
//! one test and performs all setup before arming the counter.
#![cfg(unix)]

use grax_core::{MemoryGovernor, MemoryOwner, PropKeyId, PropMap, Value};
use grax_storage::{
    order_key, tables, CatalogRow, Database, IndexReadProduct, IndexState, QueryReadProduct,
    StorageError, TopologyReadProduct, TraversalScanProduct,
};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use std::alloc::{GlobalAlloc, Layout, System};
use std::collections::BTreeMap;
use std::hint::black_box;
use std::ops::Bound;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

static ALLOCS: AtomicU64 = AtomicU64::new(0);
static ALLOCATED_BYTES: AtomicU64 = AtomicU64::new(0);
static ARMED: AtomicBool = AtomicBool::new(false);

struct Counting;

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        if ARMED.load(Ordering::Relaxed) {
            ALLOCS.fetch_add(1, Ordering::Relaxed);
            ALLOCATED_BYTES.fetch_add(layout.size() as u64, Ordering::Relaxed);
        }
        System.alloc(layout)
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        System.dealloc(ptr, layout)
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        if ARMED.load(Ordering::Relaxed) {
            ALLOCS.fetch_add(1, Ordering::Relaxed);
            ALLOCATED_BYTES.fetch_add(new_size as u64, Ordering::Relaxed);
        }
        System.realloc(ptr, layout, new_size)
    }
}

#[global_allocator]
static GLOBAL: Counting = Counting;

#[derive(Clone, Copy, Debug)]
struct AllocationStats {
    calls: u64,
    bytes: u64,
}

fn measure<T>(operation: impl FnOnce() -> T) -> (T, AllocationStats) {
    ALLOCS.store(0, Ordering::Relaxed);
    ALLOCATED_BYTES.store(0, Ordering::Relaxed);
    ARMED.store(true, Ordering::Relaxed);
    let result = operation();
    ARMED.store(false, Ordering::Relaxed);
    (
        result,
        AllocationStats {
            calls: ALLOCS.load(Ordering::Relaxed),
            bytes: ALLOCATED_BYTES.load(Ordering::Relaxed),
        },
    )
}

fn measure_cursor<I, T>(open: impl FnOnce() -> Result<I, StorageError>) -> (usize, AllocationStats)
where
    I: Iterator<Item = Result<T, StorageError>>,
{
    measure(|| {
        let mut cursor = open().unwrap();
        let mut count = 0;
        for item in cursor.by_ref() {
            black_box(item.unwrap());
            count += 1;
        }
        assert!(cursor.next().is_none());
        assert!(cursor.next().is_none());
        count
    })
}

struct Fixture {
    owned: OwnedTemporaryDatabase<Database>,
    subject: grax_core::NodeId,
    hub: grax_core::NodeId,
    label: grax_core::LabelId,
    prop: PropKeyId,
    lo: Vec<u8>,
    hi: Vec<u8>,
    cursor_items: usize,
    node_items: usize,
    payload_len: usize,
}

fn build_fixture(tag: &str, cursor_items: usize, payload_len: usize) -> Fixture {
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle();
    let write = db.begin_write().unwrap();
    let label = write.intern_label("Measured").unwrap();
    let rel = write.intern_reltype("MEASURED_REL").unwrap();
    let prop = write.intern_propkey("measured_value").unwrap();
    let subject = write
        .create_node(
            Vec::new(),
            BTreeMap::from([(prop, Value::Bytes(vec![0x5a; payload_len]))]),
        )
        .unwrap();
    let hub = write.create_node(Vec::new(), PropMap::new()).unwrap();
    let index_id = write.next_index_id().unwrap();
    let generation = write.next_generation(index_id).unwrap();
    write
        .set_index_definition(label, prop, index_id, generation)
        .unwrap();
    write
        .set_index_catalog(
            index_id,
            generation,
            &CatalogRow {
                state: IndexState::Online,
                error: None,
                watermark: None,
                job_id: None,
            },
        )
        .unwrap();

    let mut first = None;
    let mut last = None;
    for value in 0..cursor_items {
        let node = write
            .create_node(
                vec![label],
                BTreeMap::from([(prop, Value::Int(value as i64))]),
            )
            .unwrap();
        write.create_edge(hub, node, rel, PropMap::new()).unwrap();
        write.create_edge(node, hub, rel, PropMap::new()).unwrap();
        let encoded = order_key::encode(&Value::Int(value as i64)).unwrap();
        write
            .prop_index_insert(index_id, generation, &encoded, node)
            .unwrap();
        let key = tables::k_prop_index(index_id.get(), generation.get(), &encoded, node.get());
        first.get_or_insert_with(|| key.clone());
        last = Some(key);
    }
    write.commit().unwrap();
    Fixture {
        owned,
        subject,
        hub,
        label,
        prop,
        lo: first.unwrap(),
        hi: last.unwrap(),
        cursor_items,
        node_items: cursor_items + 2,
        payload_len,
    }
}

#[derive(Clone, Copy)]
struct ProductMeasurements {
    raw_point: AllocationStats,
    hydrated_point: AllocationStats,
    out: AllocationStats,
    incoming: AllocationStats,
    label: AllocationStats,
    nodes: AllocationStats,
    prop: AllocationStats,
}

fn assert_payload(node: &grax_core::NodeSnapshot, prop: PropKeyId, expected: usize) {
    match node.props.get(&prop) {
        Some(Value::Bytes(bytes)) => assert_eq!(bytes.len(), expected),
        other => panic!("expected bytes property, got {other:?}"),
    }
}

fn measure_snapshot(fixture: &Fixture) -> ProductMeasurements {
    let db = fixture.owned.handle();
    let baseline = db.open_read_txn_count();
    let snapshot = fixture.owned.retain(|db| db.snapshot_read().unwrap());
    assert_eq!(db.open_read_txn_count(), baseline + 1);
    let database_id = db.database_id();

    let (peeked, raw_point) = measure(|| {
        black_box(
            QueryReadProduct::peek_node_extra_bytes(snapshot.get(), fixture.subject, database_id)
                .unwrap(),
        )
    });
    assert!(peeked.is_some());
    let (node, hydrated_point) = measure(|| {
        QueryReadProduct::node(snapshot.get(), fixture.subject, database_id)
            .unwrap()
            .unwrap()
    });
    assert_payload(&node, fixture.prop, fixture.payload_len);

    let governor = MemoryGovernor::new(64 * 1024);
    let (out_count, out) = measure_cursor(|| {
        snapshot
            .get()
            .out_cursor(fixture.hub.get(), None, Some(&governor))
    });
    let (incoming_count, incoming) = measure_cursor(|| {
        snapshot
            .get()
            .in_cursor(fixture.hub.get(), None, Some(&governor))
    });
    let (label_count, label) = measure_cursor(|| {
        snapshot
            .get()
            .label_cursor(fixture.label.get(), Some(&governor))
    });
    let (node_count, nodes) = measure_cursor(|| snapshot.get().all_nodes_cursor(Some(&governor)));
    let (prop_count, prop) = measure_cursor(|| {
        snapshot.get().prop_index_cursor(
            Bound::Included(fixture.lo.as_slice()),
            Bound::Included(fixture.hi.as_slice()),
            Some(&governor),
        )
    });
    assert_eq!(out_count, fixture.cursor_items);
    assert_eq!(incoming_count, fixture.cursor_items);
    assert_eq!(label_count, fixture.cursor_items);
    assert_eq!(node_count, fixture.node_items);
    assert_eq!(prop_count, fixture.cursor_items);
    assert_eq!(governor.in_use_by(MemoryOwner::Query), 0);

    let (_, _) = measure(|| {
        let mut cursor = snapshot
            .get()
            .all_nodes_cursor(Some(&governor))
            .expect("early-drop cursor opens");
        black_box(cursor.next().unwrap().unwrap());
        drop(cursor);
    });
    assert_eq!(governor.in_use_by(MemoryOwner::Query), 0);
    drop(snapshot);
    assert_eq!(db.open_read_txn_count(), baseline);

    ProductMeasurements {
        raw_point,
        hydrated_point,
        out,
        incoming,
        label,
        nodes,
        prop,
    }
}

fn measure_local(fixture: &Fixture) -> ProductMeasurements {
    let borrowed = fixture.owned.borrow();
    let db = borrowed.handle();
    let baseline = db.open_read_txn_count();
    let write = db.begin_write().unwrap();
    let local = write.local_read();
    let database_id = db.database_id();

    let (peeked, raw_point) = measure(|| {
        black_box(
            QueryReadProduct::peek_node_extra_bytes(&local, fixture.subject, database_id).unwrap(),
        )
    });
    assert!(peeked.is_some());
    let (node, hydrated_point) = measure(|| {
        QueryReadProduct::node(&local, fixture.subject, database_id)
            .unwrap()
            .unwrap()
    });
    assert_payload(&node, fixture.prop, fixture.payload_len);

    let governor = MemoryGovernor::new(64 * 1024);
    let (out_count, out) =
        measure_cursor(|| local.out_cursor(fixture.hub.get(), None, Some(&governor)));
    let (incoming_count, incoming) =
        measure_cursor(|| local.in_cursor(fixture.hub.get(), None, Some(&governor)));
    let (label_count, label) =
        measure_cursor(|| local.label_cursor(fixture.label.get(), Some(&governor)));
    let (node_count, nodes) = measure_cursor(|| local.all_nodes_cursor(Some(&governor)));
    let (prop_count, prop) = measure_cursor(|| {
        local.prop_index_cursor(
            Bound::Included(fixture.lo.as_slice()),
            Bound::Included(fixture.hi.as_slice()),
            Some(&governor),
        )
    });
    assert_eq!(out_count, fixture.cursor_items);
    assert_eq!(incoming_count, fixture.cursor_items);
    assert_eq!(label_count, fixture.cursor_items);
    assert_eq!(node_count, fixture.node_items);
    assert_eq!(prop_count, fixture.cursor_items);
    assert_eq!(governor.in_use_by(MemoryOwner::Query), 0);

    let (_, _) = measure(|| {
        let mut cursor = local
            .label_cursor(fixture.label.get(), Some(&governor))
            .expect("early-drop cursor opens");
        black_box(cursor.next().unwrap().unwrap());
        drop(cursor);
    });
    assert_eq!(governor.in_use_by(MemoryOwner::Query), 0);
    write.create_node(Vec::new(), PropMap::new()).unwrap();
    {
        let _ends_here = local;
    }
    write.rollback();
    assert_eq!(db.open_read_txn_count(), baseline);
    drop(borrowed);

    ProductMeasurements {
        raw_point,
        hydrated_point,
        out,
        incoming,
        label,
        nodes,
        prop,
    }
}

fn assert_streaming(
    name: &str,
    small: AllocationStats,
    large: AllocationStats,
    extra_items: usize,
) {
    let marginal_calls = large.calls.saturating_sub(small.calls);
    let marginal_bytes = large.bytes.saturating_sub(small.bytes);
    eprintln!(
        "[r3k:{name}] small={small:?}, large={large:?}, marginal calls={marginal_calls}, marginal bytes={marginal_bytes}"
    );
    assert!(
        marginal_calls.saturating_mul(8) < extra_items as u64,
        "{name} allocation calls scale with cursor items: {marginal_calls} calls for {extra_items} extra items"
    );
    assert!(
        marginal_bytes < (extra_items as u64).saturating_mul(4),
        "{name} allocated bytes scale like a materialized remaining range: {marginal_bytes} bytes for {extra_items} extra items"
    );
}

fn assert_point_bounds(
    name: &str,
    small: ProductMeasurements,
    large: ProductMeasurements,
    payload_delta: usize,
) {
    let raw_marginal = large.raw_point.bytes.saturating_sub(small.raw_point.bytes);
    let hydrated_marginal = large
        .hydrated_point
        .bytes
        .saturating_sub(small.hydrated_point.bytes);
    eprintln!(
        "[r3k:{name}:point] raw small={:?}, raw large={:?}; hydrated small={:?}, hydrated large={:?}",
        small.raw_point, large.raw_point, small.hydrated_point, large.hydrated_point
    );
    assert!(
        raw_marginal < (payload_delta as u64 / 8),
        "{name} raw guarded point inspection copied payload-sized bytes: {raw_marginal}"
    );
    assert!(
        hydrated_marginal < (payload_delta as u64).saturating_mul(3) / 2,
        "{name} hydrated point read appears to retain both decoded output and a copied encoded buffer: {hydrated_marginal}"
    );
}

#[test]
fn both_products_keep_point_values_bounded_and_all_cursor_families_streaming() {
    const SMALL_ITEMS: usize = 16;
    const LARGE_ITEMS: usize = 256;
    const SMALL_PAYLOAD: usize = 32;
    const LARGE_PAYLOAD: usize = 32 * 1024;

    let small = build_fixture("small", SMALL_ITEMS, SMALL_PAYLOAD);
    let large = build_fixture("large", LARGE_ITEMS, LARGE_PAYLOAD);

    let _ = measure_snapshot(&small);
    let _ = measure_snapshot(&large);
    let snapshot_small = measure_snapshot(&small);
    let snapshot_large = measure_snapshot(&large);

    let _ = measure_local(&small);
    let _ = measure_local(&large);
    let local_small = measure_local(&small);
    let local_large = measure_local(&large);

    let extra_cursor_items = LARGE_ITEMS - SMALL_ITEMS;
    let extra_node_items = large.node_items - small.node_items;
    let payload_delta = LARGE_PAYLOAD - SMALL_PAYLOAD;

    assert_point_bounds("snapshot", snapshot_small, snapshot_large, payload_delta);
    assert_point_bounds("local", local_small, local_large, payload_delta);

    for (name, small_stats, large_stats, extra) in [
        (
            "snapshot-out",
            snapshot_small.out,
            snapshot_large.out,
            extra_cursor_items,
        ),
        (
            "snapshot-in",
            snapshot_small.incoming,
            snapshot_large.incoming,
            extra_cursor_items,
        ),
        (
            "snapshot-label",
            snapshot_small.label,
            snapshot_large.label,
            extra_cursor_items,
        ),
        (
            "snapshot-nodes",
            snapshot_small.nodes,
            snapshot_large.nodes,
            extra_node_items,
        ),
        (
            "snapshot-prop",
            snapshot_small.prop,
            snapshot_large.prop,
            extra_cursor_items,
        ),
        (
            "local-out",
            local_small.out,
            local_large.out,
            extra_cursor_items,
        ),
        (
            "local-in",
            local_small.incoming,
            local_large.incoming,
            extra_cursor_items,
        ),
        (
            "local-label",
            local_small.label,
            local_large.label,
            extra_cursor_items,
        ),
        (
            "local-nodes",
            local_small.nodes,
            local_large.nodes,
            extra_node_items,
        ),
        (
            "local-prop",
            local_small.prop,
            local_large.prop,
            extra_cursor_items,
        ),
    ] {
        assert_streaming(name, small_stats, large_stats, extra);
    }

    // A refused cursor copies none of its endpoints: the refusal comes before the scan owns them.
    // The ceiling is below the fixed charge, so the old order (copy and open, then charge) would
    // have copied the endpoint before it was refused.
    let endpoint = vec![0x7Fu8; 1 << 20];
    let refusing = MemoryGovernor::new(4095);
    let held = large.owned.handle().snapshot_read().unwrap();
    let (refused, refusal) = measure(|| {
        held.prop_index_cursor(
            Bound::Included(&endpoint[..]),
            Bound::Unbounded,
            Some(&refusing),
        )
        .err()
    });
    assert_refused_without_copying("snapshot", refused, refusal, &endpoint, &refusing);
    drop(held);
    let write = large.owned.handle().begin_write().unwrap();
    let local = write.local_read();
    let (refused, refusal) = measure(|| {
        local
            .prop_index_cursor(
                Bound::Included(&endpoint[..]),
                Bound::Unbounded,
                Some(&refusing),
            )
            .err()
    });
    assert_refused_without_copying("local", refused, refusal, &endpoint, &refusing);
    drop(write);

    let Fixture {
        owned: small_owned, ..
    } = small;
    let Fixture {
        owned: large_owned, ..
    } = large;
    small_owned.close().unwrap();
    large_owned.close().unwrap();
}

fn assert_refused_without_copying(
    name: &str,
    refused: Option<StorageError>,
    refusal: AllocationStats,
    endpoint: &[u8],
    governor: &MemoryGovernor,
) {
    assert!(
        matches!(refused, Some(StorageError::Resource(_))),
        "{name}: {refused:?}"
    );
    assert!(
        refusal.bytes < endpoint.len() as u64 / 8,
        "{name}: a refused cursor allocated {} bytes for a {} byte endpoint",
        refusal.bytes,
        endpoint.len()
    );
    assert_eq!(governor.in_use_by(MemoryOwner::Query), 0, "{name}");
}
