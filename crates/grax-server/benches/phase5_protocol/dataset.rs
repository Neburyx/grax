//! One deterministic seeded benchmark dataset/index builder (21c-S10).
//!
//! [`build_dataset`] creates `node_count` nodes (each with a distinct `key` property `0..node_count`)
//! and `node_count * edges_per_node` directed edges (each node's out-edges targeting other nodes via a
//! deterministic, seed-derived offset, never a self-loop — but each edge's target is chosen
//! INDEPENDENTLY, so two of a node's edges MAY land on the same target, an explicitly permitted
//! multi-edge; see below) in ONE storage write transaction (batched via `WriteTxn::ingest` — the SAME
//! purpose-built bulk path `grax-testkit`'s own dataset builders already use, so table handles are opened
//! once per commit rather than once per `create_node`/`create_edge` call), then registers a property
//! index over `(label, key)` and waits for it to reach [`IndexState::Online`]. It returns a
//! [`DatasetFingerprint`] whose `PartialEq` derive is this story's own proving mechanism: two
//! `build_dataset` calls against the SAME [`DatasetProfile`] (against two separate, freshly-created
//! databases) must produce two EQUAL fingerprints.
//!
//! **Why a node's out-edges MAY repeat a target (multi-edges, not distinct-neighbor sampling):** each
//! edge's target is drawn independently via `splitmix64(seed, i, j)` — this deliberately does NOT sample
//! WITHOUT replacement, so two of node `i`'s `edges_per_node` edges can share the same `dst_key`. This is
//! an explicitly permitted multi-edge (this repository's data model places no uniqueness constraint on
//! `(src, dst, type)`), not a bug: the per-node OUT-DEGREE fact this story reads back
//! (`sample_node_out_degree`, via the storage layer's own maintained edge counter) is unaffected — it
//! counts EDGES, not distinct neighbors — and the `structure_checksum` still captures every edge
//! (including a repeated target) exactly once per edge actually created.
//!
//! **Why the fingerprint is KEY-based, not raw-`NodeId`-based:** every edge is recorded by its two
//! endpoints' `key` PROPERTY VALUES (`0..node_count`, chosen by this module), never by whatever raw
//! `NodeId` the storage layer happens to assign — so [`DatasetFingerprint::structure_checksum`] is
//! provably reproducible across two separate builds independent of any `NodeId`-allocation detail.
//!
//! **Why point-lookup/one-hop reads are not run here:** this dataset's SHAPE covers both target access
//! patterns (an `Online` index makes every node reachable by a point lookup via an ordered index seek —
//! `grax-index`'s `prop_seek`, a storage range seek through the `PROP_INDEX` table, not a full scan and NOT
//! a claimed `O(1)` lookup; every node has a real, uniform, moderate out-degree suitable for one-hop
//! traversal) — but running those reads as a benchmark is later stories' job (S11's workload derivation;
//! 21c-S24's HF-1 witness / a later story's HF-2 witness measurement legs). This story's own job is
//! strictly construction determinism.

use grax::{Database, LabelId, PropKeyId, PropMap, Value};
use grax_storage::IndexReadProduct;

/// A deterministic dataset construction profile: node count, per-node out-degree, and an explicit seed
/// together fully determine the graph [`build_dataset`] builds — no other input affects its shape.
pub(crate) struct DatasetProfile {
    /// Must be >= 2 (a single node has no valid non-self-loop target) — [`build_dataset`] asserts this
    /// precondition rather than silently degrading.
    pub(crate) node_count: u32,
    pub(crate) edges_per_node: u32,
    pub(crate) seed: u64,
}

/// Facts about a built dataset. Two [`build_dataset`] calls against the SAME [`DatasetProfile`] (against
/// two separate, freshly-created databases) must produce two EQUAL `DatasetFingerprint`s.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DatasetFingerprint {
    pub(crate) node_count: u64,
    pub(crate) edge_count: u64,
    /// Read back from the index's own maintained live-entry-count statistic
    /// (the snapshot product's `index_entry_count`, backed by `STAT_INDEX_ENTRY_COUNT` — distinct from
    /// `INDEX_CATALOG`'s row, which only carries lifecycle state) — an independently re-derived fact, not
    /// an echo of `node_count`, though it is EXPECTED to equal it (every node has a distinct, indexed
    /// `key`).
    pub(crate) index_entry_count: u64,
    /// Read back via the storage layer's own maintained `O(1)` degree counter for the node whose `key`
    /// property is `0` — an independently re-derived fact, not an echo of `edges_per_node`, though it is
    /// EXPECTED to equal it (every node is constructed with exactly `edges_per_node` out-edges).
    pub(crate) sample_node_out_degree: u64,
    /// FNV-1a-64 over the canonically-sorted, KEY-based `(src_key, dst_key)` edge list (see module doc).
    pub(crate) structure_checksum: u64,
}

/// Deterministically builds one dataset against `db` per `profile`, waits for its property index to reach
/// [`IndexState::Online`](grax_storage::IndexState::Online), and returns its [`DatasetFingerprint`]. Panics
/// on any genuine, unrecoverable construction failure (matching 21c-S9's own established
/// fixture-setup-panics-on-unrecoverable-failure precedent) — this is test/bench-environment setup, not a
/// validated-input scenario a caller should recover from.
pub(crate) fn build_dataset(db: &Database, profile: &DatasetProfile) -> DatasetFingerprint {
    assert!(
        profile.node_count >= 2,
        "DatasetProfile::node_count must be >= 2"
    );

    let w = db
        .storage()
        .begin_write()
        .expect("beginning the dataset write transaction succeeds");
    let label = w
        .intern_label("BenchNode")
        .expect("interning the bench node label succeeds");
    let key_prop = w
        .intern_propkey("key")
        .expect("interning the bench key propkey succeeds");
    let rel = w
        .intern_reltype("BENCH_EDGE")
        .expect("interning the bench rel type succeeds");

    // Batched via `WriteTxn::ingest` — the same purpose-built bulk path `grax-testkit`'s own dataset
    // builders (`crates/grax-testkit/src/datasets.rs`) already use, so every table this loop needs is
    // opened ONCE for the whole batch rather than once per `create_node`/`create_edge` call.
    let mut node_ids = Vec::with_capacity(profile.node_count as usize);
    let mut edges: Vec<(u32, u32)> =
        Vec::with_capacity((profile.node_count * profile.edges_per_node) as usize);
    w.ingest(|batch| {
        for i in 0..profile.node_count {
            let mut props = PropMap::new();
            props.insert(key_prop, Value::Int(i64::from(i)));
            node_ids.push(batch.create_node(vec![label], props)?);
        }
        for i in 0..profile.node_count {
            for j in 0..profile.edges_per_node {
                // Deterministic, seed-derived, never-self-loop target: `offset` is drawn from
                // `1..=node_count-1` so `dst_key != i`, then wrapped into range. Each edge's target is
                // chosen INDEPENDENTLY (not sampled without replacement), so a node's edges may repeat a
                // target — an explicitly permitted multi-edge (see module doc).
                let mixed = splitmix64(profile.seed ^ (u64::from(i) << 32) ^ u64::from(j));
                let offset = 1 + (mixed % u64::from(profile.node_count - 1)) as u32;
                let dst_key = (i + offset) % profile.node_count;
                batch.create_edge(
                    node_ids[i as usize],
                    node_ids[dst_key as usize],
                    rel,
                    PropMap::new(),
                )?;
                edges.push((i, dst_key));
            }
        }
        Ok(())
    })
    .expect("ingesting the dataset's nodes and edges succeeds");
    w.commit()
        .expect("committing the dataset write transaction succeeds");

    // Capture the durable wake sequence before registration so the post-commit wake published by
    // `create_index` can be identified exactly below.
    let wakes_before_index = db.post_commit_wake_count();
    db.create_index(label, key_prop)
        .expect("registering the bench key index succeeds");
    let index_wake = db.post_commit_wake_count();
    assert_eq!(
        index_wake,
        wakes_before_index + 1,
        "creating the dataset index publishes exactly one scheduler wake"
    );
    wait_for_index_online(db, label, key_prop);

    let view = db
        .storage()
        .snapshot_read()
        .expect("opening a read view succeeds");
    let (index_id, generation) = view
        .index_definition(label.get(), key_prop.get())
        .expect("reading the index definition succeeds")
        .expect("the index definition exists after create_index");
    let index_entry_count = view
        .index_entry_count(index_id.get(), generation.get())
        .expect("reading the index entry count succeeds");

    const OUTGOING: u8 = 0; // per `Database::degree`'s own doc: "dir: 0 = outgoing, 1 = incoming"
    let sample_node_out_degree = db
        .storage()
        .degree(node_ids[0], OUTGOING, rel)
        .expect("reading the sample node's out-degree succeeds");

    // A live `read_view` is itself a caller-owned snapshot, so it must be gone before the builder's
    // final scheduler barrier and return. Dropped explicitly rather than left to end-of-scope so the
    // resource-release ordering remains visible.
    drop(view);

    edges.sort_unstable();
    let mut checksum = FNV_OFFSET_BASIS;
    for (src_key, dst_key) in &edges {
        checksum = fnv1a64(checksum, &src_key.to_le_bytes());
        checksum = fnv1a64(checksum, &dst_key.to_le_bytes());
    }

    // Everything the barrier must not be followed by is finished FIRST (round-8 review finding): the
    // fingerprint's `edge_count` is precomputed and both large local `Vec`s are dropped explicitly
    // here, because their deallocation would otherwise run after the barrier — on the way out of this
    // function — handing the scheduler thread one more opportunity to resume and open a snapshot.
    let edge_count = edges.len() as u64;
    drop(edges);
    drop(node_ids);

    // The barrier is the genuinely LAST operation before returning: once the exact index wake's
    // completion watermark is published, a full later scheduler scan has found no work left, so
    // teardown cannot mistake one of its transient read snapshots for a caller leak. Nothing but the
    // struct construction below follows it, and that reads only `Copy` scalars already computed.
    wait_for_scheduler_wake_completion(db, index_wake);

    DatasetFingerprint {
        node_count: u64::from(profile.node_count),
        edge_count,
        index_entry_count,
        sample_node_out_degree,
        structure_checksum: checksum,
    }
}

/// Busy-waits (bounded, never sleeping) for the scheduler to publish completion of the exact
/// post-commit wake emitted by `create_index`. The scheduler advances this correlated watermark only
/// after a scan that began after observing that wake finds no work left; generic idle epochs and
/// spurious condition-variable returns cannot satisfy it. This closes the teardown race that
/// snapshot-count polling could only make unlikely: an `Online` index can be published before the
/// same tick releases its final maintenance snapshot.
///
/// This wait belongs in dataset setup, not teardown. No caller-owned read transaction or reservation
/// exists here, whereas delaying teardown's first strict accounting reads could mask a real resource
/// released concurrently by the caller. A deadline preserves the harness's fail-closed behavior if
/// the scheduler panics or cannot complete the tick.
fn wait_for_scheduler_wake_completion(db: &Database, wake_id: u64) {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    while db.scheduler_completed_post_commit_wake() < wake_id {
        assert!(
            std::time::Instant::now() < deadline,
            "the index scheduler did not completely drain dataset index wake {wake_id} within the \
             deadline (completed wake: {}, scheduler state: {:?})",
            db.scheduler_completed_post_commit_wake(),
            db.scheduler_state()
        );
        std::thread::yield_now();
    }
}

/// Busy-wait (yielding, never sleeping) until the `(label, prop)` index reaches
/// [`IndexState::Online`](grax_storage::IndexState::Online), matching `crates/grax/tests/
/// phase5_scheduler.rs`'s own `wait_until`/`index_is_online` pattern. A generous failsafe deadline is a
/// deadlock guard only — a passing run satisfies this in milliseconds.
fn wait_for_index_online(db: &Database, label: LabelId, prop: PropKeyId) {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        let view = db
            .storage()
            .snapshot_read()
            .expect("opening a read view succeeds");
        if let Some((index_id, generation)) = view
            .index_definition(label.get(), prop.get())
            .expect("reading the index definition succeeds")
        {
            if let Some(row) = view
                .index_catalog(index_id.get(), generation.get())
                .expect("reading the index catalog succeeds")
            {
                if row.state == grax_storage::IndexState::Online {
                    return;
                }
            }
        }
        if std::time::Instant::now() >= deadline {
            panic!("the bench key index did not reach Online within the failsafe deadline");
        }
        std::thread::yield_now();
    }
}

/// Sebastiano Vigna's public-domain `splitmix64` finalizer — a small, well-known, deterministic mixing
/// function. Used ONLY to derive a reproducible per-`(seed, i, j)` edge-target offset; not a
/// cryptographic or statistical-quality PRNG claim, and not used anywhere durability/security-relevant.
fn splitmix64(mut state: u64) -> u64 {
    state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
    let mut z = state;
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

const FNV_OFFSET_BASIS: u64 = 0xcbf2_9ce4_8422_2325;
const FNV_PRIME: u64 = 0x0000_0100_0000_01b3;

/// FNV-1a-64 — the SAME well-known constants `ServerConfig::fingerprint` (`crates/grax-server/src/
/// config.rs`, a production file out of this story's scope) already uses, independently re-implemented
/// here rather than reused/exposed from that production file (this sub-slice's dev/bench-only boundary).
fn fnv1a64(mut hash: u64, bytes: &[u8]) -> u64 {
    for &byte in bytes {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(FNV_PRIME);
    }
    hash
}
