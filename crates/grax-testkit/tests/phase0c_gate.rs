//! P0C acceptance gate: seams, enum dispatch, governor scope, write-gate, logging, and hygiene.

use grax_core::resource::{MemoryGovernor, MemoryOwner};
use grax_core::{DatabaseId, Direction, NodeId, PropMap, RelTypeId, ResultCell, Value};
use grax_storage::{Database, SnapshotRead, Storage};
use grax_testkit::fakes::{FakeStorage, FakeTopology};
use grax_testkit::TemporaryDatabaseTarget;
use grax_topology::{StoreProductTopology, Topology, TopologyImpl};
use std::path::PathBuf;

fn workspace_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..")
}

// ---- hygiene ------------------------------------------------------------------------------

#[test]
fn forbids_unsafe_in_all_crates() {
    let root = workspace_root();
    let entries = [
        "crates/grax-core/src/lib.rs",
        "crates/grax-storage/src/lib.rs",
        "crates/grax-topology/src/lib.rs",
        "crates/grax-index/src/lib.rs",
        "crates/grax-traverse/src/lib.rs",
        "crates/grax-query/src/lib.rs",
        "crates/grax-server/src/lib.rs",
        "crates/grax-server/src/main.rs",
        "crates/grax/src/lib.rs",
        "crates/grax-testkit/src/lib.rs",
        "crates/grax-cli/src/main.rs",
        "crates/grax-cli/src/lib.rs",
        "xtask/src/main.rs",
    ];
    for e in entries {
        let text = std::fs::read_to_string(root.join(e)).unwrap_or_else(|_| panic!("read {e}"));
        assert!(
            text.contains("#![forbid(unsafe_code)]"),
            "{e} missing #![forbid(unsafe_code)]"
        );
    }
}

#[test]
fn claude_md_has_commands() {
    // Build/test/lint/bench/coverage commands were moved out of CLAUDE.md into the on-demand
    // `grax-build-test` skill (so they don't sit in context every session) -- CLAUDE.md itself now
    // only needs to point there, not contain the literal command text.
    let text = std::fs::read_to_string(workspace_root().join("CLAUDE.md")).unwrap();
    assert!(
        text.contains("grax-build-test"),
        "CLAUDE.md must point to the grax-build-test skill for build/test/bench commands"
    );
}

// ---- topology seam ------------------------------------------------------------------------

#[test]
fn topology_edges_between_seam() {
    let mut f = FakeTopology::new();
    f.add_edge(1, 5, 5, 0); // self-loop
    f.add_edge(2, 5, 6, 0); // out 5->6
    f.add_edge(3, 7, 5, 0); // in  7->5

    let count = |d, t| {
        f.neighbors(NodeId(5), d, t)
            .unwrap()
            .filter(|r| r.is_ok())
            .count()
    };
    assert_eq!(count(Direction::Outgoing, None), 2); // self + 5->6
    assert_eq!(count(Direction::Incoming, None), 2); // self + 7->5
    assert_eq!(count(Direction::Both, None), 3); // self counted ONCE

    // degree equals the count of successful neighbor items
    assert_eq!(f.degree(NodeId(5), Direction::Both, None).unwrap(), 3);

    // self-loop under Both emits once as Outgoing
    let selfloop: Vec<_> = f
        .edges_between(NodeId(5), NodeId(5), Direction::Both, None)
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    assert_eq!(selfloop.len(), 1);
    assert_eq!(selfloop[0].dir, Direction::Outgoing);

    // typed vs untyped edges_between
    assert_eq!(
        f.edges_between(
            NodeId(5),
            NodeId(6),
            Direction::Outgoing,
            Some(RelTypeId(0))
        )
        .unwrap()
        .count(),
        1
    );
    assert_eq!(
        f.edges_between(
            NodeId(5),
            NodeId(6),
            Direction::Outgoing,
            Some(RelTypeId(1))
        )
        .unwrap()
        .count(),
        0
    );
}

#[test]
fn topology_error_propagation() {
    let mut f = FakeTopology::new();
    f.add_edge(1, 5, 6, 0);
    f.inject_fault(5); // mid-iteration fault
    let items: Vec<_> = f
        .neighbors(NodeId(5), Direction::Outgoing, None)
        .unwrap()
        .collect();
    // an Err item is yielded — never a silent empty/end-of-range
    assert!(
        items.iter().any(|r| r.is_err()),
        "fault must surface as a typed Err item"
    );
}

#[test]
fn topology_enum_dispatch_and_fake_is_not_a_variant() {
    fn accepts_production_enum(_: &TopologyImpl<SnapshotRead>) {}

    let mut target = TemporaryDatabaseTarget::reserve("topology-enum").unwrap();
    let db = Database::create(target.path()).unwrap();
    let production = TopologyImpl::Store(StoreProductTopology::new(db.snapshot_read().unwrap()));
    accepts_production_enum(&production);
    assert_eq!(
        production.degree(NodeId(1), Direction::Both, None).unwrap(),
        0
    );

    // The test fake is used only through the generic topology contract.
    fn neighbor_count<T: Topology>(t: &T, n: u64) -> usize {
        t.neighbors(NodeId(n), Direction::Both, None)
            .unwrap()
            .filter(|r| r.is_ok())
            .count()
    }
    let mut f = FakeTopology::new();
    f.add_edge(1, 1, 2, 0);
    assert_eq!(neighbor_count(&f, 1), 1);
    assert_ne!(
        std::any::type_name::<FakeTopology>(),
        std::any::type_name::<TopologyImpl<SnapshotRead>>()
    );
    drop(production);
    drop(db);
    target.cleanup().unwrap();
}

// ---- read-view seam -----------------------------------------------------------------------

#[test]
fn snapshot_product_holds_one_counted_read() {
    let mut target = TemporaryDatabaseTarget::reserve("snapshot-product").unwrap();
    let db = Database::create(target.path()).unwrap();
    let baseline = db.open_read_txn_count();
    let snapshot = db.snapshot_read().unwrap();
    assert_eq!(db.open_read_txn_count(), baseline + 1);
    drop(snapshot);
    assert_eq!(db.open_read_txn_count(), baseline);
    drop(db);
    target.cleanup().unwrap();
}

// ---- governor scope -----------------------------------------------------------------------

#[test]
fn governor_per_database() {
    let a = MemoryGovernor::new(1000);
    let b = MemoryGovernor::new(1000);
    let _r = a.try_reserve(MemoryOwner::Query, 900).unwrap();
    assert_eq!(a.in_use(), 900);
    assert_eq!(
        b.in_use(),
        0,
        "separate databases have independent governors"
    );
}

#[test]
fn governor_injectable_shared() {
    let shared = MemoryGovernor::new(1000);
    let db_a = shared.clone();
    let db_b = shared.clone();
    let _r = db_a.try_reserve(MemoryOwner::Query, 900).unwrap();
    assert_eq!(
        db_b.in_use(),
        900,
        "an injected governor spans both databases"
    );
    assert!(
        db_b.try_reserve(MemoryOwner::Query, 200).is_err(),
        "shared ceiling enforced across both"
    );
}

// ---- write-gate seam ----------------------------------------------------------------------

// The raw `WriteGate`/`WritePermit` are crate-private to `grax-storage` since Phase 5 Slice 03 — no
// dependency crate can construct a gate, forge a permit, or acquire directly. The only controlled
// entrance is `Database::begin_write`/`begin_write_controlled`, so this seam is now exercised through
// `Database`: acquiring the sole write lane, releasing it on drop, and reacquiring it. (The full
// FIFO/cancellation/deadline contract has its own gate `crates/grax-storage/tests/phase5_gate.rs`.)
#[test]
fn write_gate_seam_via_database() {
    let target = TemporaryDatabaseTarget::reserve("write-gate-seam").unwrap();
    let sandbox = target
        .path()
        .parent()
        .expect("reserved target has a sandbox")
        .to_path_buf();
    let db = Database::create(target.path()).unwrap();

    // Acquire the write lane, release it on drop, reacquire it — the single-writer seam.
    let w = db.begin_write().unwrap();
    drop(w);
    let w2 = db.begin_write().unwrap();
    w2.commit().unwrap();

    drop(db);
    drop(target);
    assert!(!sandbox.exists(), "fallback removes the exact sandbox");
}

// ---- storage roundtrip + resultcell entities ----------------------------------------------

#[test]
fn fake_storage_roundtrip() {
    let db = DatabaseId(7);
    let mut s = FakeStorage::new(db);
    let mut props = PropMap::new();
    props.insert(grax_core::PropKeyId(1), Value::Int(42));
    s.put_node(1, vec![10], props);
    let n = s.node(NodeId(1)).unwrap().expect("node present");
    assert_eq!(n.db, db);
    assert_eq!(n.id, NodeId(1));
    assert!(s.node(NodeId(999)).unwrap().is_none());
    assert_eq!(s.database_id(), db);
}

#[test]
fn resultcell_holds_entities() {
    // `collect(node)` shape: a List (and Map) holding entities must be representable + comparable.
    let node = ResultCell::Node(grax_core::NodeSnapshot {
        db: DatabaseId(1),
        id: NodeId(1),
        labels: vec![],
        props: PropMap::new(),
    });
    let list = ResultCell::List(vec![ResultCell::Value(Value::Int(1)), node.clone()]);
    assert_eq!(list.total_cmp(&list), std::cmp::Ordering::Equal);
    let mut m = std::collections::BTreeMap::new();
    m.insert("n".to_string(), node);
    let _map = ResultCell::Map(m);
}

// ---- logging seam -------------------------------------------------------------------------

#[test]
fn logging_sink_nonblocking_and_reservation() {
    use grax::log::{LogConfig, LogSink};
    use std::io::Write;
    let gov = MemoryGovernor::new(512 * 1024 * 1024);
    let cfg = LogConfig {
        channel_capacity: 8,
        max_log_event_bytes: 64,
    };
    let sink = LogSink::with_writer(&gov, cfg, std::io::sink()).unwrap();
    // the fixed Logging reservation is charged
    assert!(gov.in_use_by(MemoryOwner::Logging) > 0);
    let mut w = sink.writer();
    // enqueue does not block the caller (returns immediately)
    for _ in 0..100 {
        w.write_all(b"event").unwrap();
    }
    // impossible config is rejected up front
    let tiny = MemoryGovernor::new(16);
    assert!(LogSink::new(&tiny, LogConfig::default()).is_err());
}
