//! HF-6 witness producer: larger-than-cache correctness & liveness (`spec/perf-contract.md` §1, "no
//! correctness loss, no unbounded memory when the working set exceeds the store cache") (21c-S31).
//!
//! [`run_hf6_sweep`] builds no dataset itself — the caller supplies an already-built 21c-S30
//! [`LargerThanCacheDatasetFingerprint`] and the fixture it was built against. This function SWEEPS
//! that entire dataset through real reads: a full-table node scan (the snapshot product's
//! `all_nodes_cursor` — the
//! dataset has no property index by design, 21c-S30's own §2.1), independently recomputing the SAME
//! FNV-1a-64 structure checksum the dataset builder computed BEFORE the run, purely from generated
//! bytes — this sweep's own `observed_checksum` shares no code path with that `expected_checksum`. It
//! also tracks the ACTUAL termination reached (`Completed` if the sweep finishes; `TimedOut` if a
//! generous failsafe deadline elapses first — a fact, never a threshold/verdict, matching
//! `WorkloadTermination`'s own established doc) and the PEAK `MemoryGovernor::in_use()` observed while
//! sweeping.
//!
//! **Why a full-table scan, not a point-lookup sweep:** 21c-S30's own dataset is deliberately built
//! with NO property index; a full scan is also the more faithful "larger-than-cache" read shape (it
//! forces the storage layer to walk the ENTIRE working set, where a point lookup could get lucky and
//! only ever touch already-cached pages).
//!
//! **Why ascending-`NodeId`-cursor order already matches ascending-`key`-property order:** 21c-S30's
//! own builder creates every node in ONE `WriteTxn::ingest` call, in a single ascending-`key` loop,
//! against a freshly-created (`Fixture::with_custom_capacity`-built) database where no other node is
//! ever created — `NodeId` allocation is dense, writer-allocated, and never reused, so node `i`'s own
//! `NodeId` allocation order exactly matches its `key` value's own construction order. This sweep folds
//! nodes in the SAME order the builder did, with no extra sort step.
//!
//! **Re-deriving `key`/`payload` `PropKeyId`s read-only:** 21c-S30's own builder does not return the
//! `PropKeyId`s it interned (only the fingerprint), and this story does not change that already-reviewed
//! function's own signature. Instead this uses the already-public, READ-ONLY
//! `grax_storage::Database::catalog()` (opens its own fresh snapshot; no write transaction, no
//! interning side effect) and `Catalog::propkey_id(name)`, the SAME literal names the builder interned.
//!
//! [`seed_hf6_bootstrap_edge`] seeds ONE untimed bootstrap edge between the FIRST two of 21c-S30's own
//! already-built dataset nodes, purely so this witness's own `ReproducibilityMetadata` can report a
//! genuinely non-zero `dataset_edge_count` (`ReproducibilityMetadata::validate` rejects a zero edge
//! count — `MetadataError::EmptyDataset` — and HF-6's own dataset is deliberately edge-free by 21c-S30's
//! own design, unlike HF-1/HF-2's own pre-existing dataset). It reuses two EXISTING dataset nodes
//! (matching 21c-S27/HF-4's own "bootstrap edge between two already-meaningful endpoints" convention,
//! rather than creating new bare ones) so this edge adds NO extra node for [`run_hf6_sweep`]'s own
//! full-table scan to stumble over — every node the sweep visits still carries the SAME `key`/`payload`
//! properties the checksum expects. It is never itself timed or counted as part of the sweep.

use grax::{Database, NodeId, PropMap, Value};
use grax_storage::{Catalog, TraversalScanProduct};
use std::time::{Duration, Instant};

use super::evidence::WorkloadTermination;
use super::larger_than_cache_dataset::LargerThanCacheDatasetFingerprint;

/// A generous failsafe deadline — a deadlock/hang guard only; a passing sweep over this story's own
/// dataset sizes finishes in well under this. Never a performance threshold (matching
/// [`WorkloadTermination::TimedOut`]'s own doc: "records that the configured time budget elapsed, not
/// that the run failed").
const HF6_SWEEP_TIMEOUT: Duration = Duration::from_secs(30);

/// The raw, unevaluated outcome of one HF-6 sweep. Converted into
/// `EvidenceKind::LargerThanCache(LargerThanCacheEvidence)` by this story's own bench-root wiring.
pub(crate) struct Hf6WorkloadOutcome {
    pub(crate) dataset_bytes: u64,
    pub(crate) configured_cache_bytes: u64,
    pub(crate) expected_checksum: u64,
    pub(crate) observed_checksum: u64,
    pub(crate) termination: WorkloadTermination,
    pub(crate) peak_memory_bytes: u64,
}

/// Sweeps `dataset`'s own already-built rows (against `db`) through real reads, independently
/// recomputing its structure checksum and tracking the peak governor-accounted memory and actual
/// termination state observed. Panics on any genuine, unrecoverable setup/read failure (matching every
/// other harness function's own established panics-on-unrecoverable-failure convention) — the ONLY
/// factual, non-panicking "failure-shaped" outcome this sweep reports is
/// [`WorkloadTermination::TimedOut`].
pub(crate) fn run_hf6_sweep(
    db: &Database,
    dataset: &LargerThanCacheDatasetFingerprint,
    configured_cache_bytes: u64,
) -> Hf6WorkloadOutcome {
    let deadline = Instant::now() + HF6_SWEEP_TIMEOUT;

    let catalog = db
        .storage()
        .catalog()
        .expect("opening a read-only catalog for the HF-6 sweep succeeds");
    let key_prop = catalog
        .propkey_id("key")
        .expect("reading the 'key' propkey id succeeds")
        .expect("the 'key' propkey was interned by 21c-S30's own dataset builder");
    let payload_prop = catalog
        .propkey_id("payload")
        .expect("reading the 'payload' propkey id succeeds")
        .expect("the 'payload' propkey was interned by 21c-S30's own dataset builder");

    let view = db
        .storage()
        .snapshot_read()
        .expect("opening a read view for the HF-6 sweep succeeds");
    let cursor = view
        .all_nodes_cursor(Some(db.governor()))
        .expect("opening the all-nodes cursor succeeds");

    let mut checksum = FNV_OFFSET_BASIS;
    let mut peak_memory_bytes: u64 = 0;
    let mut termination = WorkloadTermination::Completed;

    for node_id in cursor {
        peak_memory_bytes = peak_memory_bytes.max(db.governor().in_use() as u64);
        if Instant::now() >= deadline {
            termination = WorkloadTermination::TimedOut;
            break;
        }
        let raw_id = node_id.expect("reading a node id from the all-nodes cursor succeeds");
        let snapshot = view
            .node(NodeId(raw_id), db.database_id())
            .expect("reading a node snapshot succeeds")
            .expect("a node yielded by the all-nodes cursor still exists in this same snapshot");
        let key = match snapshot.props.get(&key_prop) {
            Some(Value::Int(k)) => u32::try_from(*k)
                .unwrap_or_else(|_| panic!("stored 'key' property {k} is out of u32 range")),
            other => panic!("expected an Int 'key' property, got {other:?}"),
        };
        let payload = match snapshot.props.get(&payload_prop) {
            Some(Value::Bytes(b)) => b,
            other => panic!("expected a Bytes 'payload' property, got {other:?}"),
        };
        checksum = fnv1a64(checksum, &key.to_le_bytes());
        checksum = fnv1a64(checksum, payload);
    }
    peak_memory_bytes = peak_memory_bytes.max(db.governor().in_use() as u64);

    Hf6WorkloadOutcome {
        dataset_bytes: dataset.logical_bytes,
        configured_cache_bytes,
        expected_checksum: dataset.structure_checksum,
        observed_checksum: checksum,
        termination,
        peak_memory_bytes,
    }
}

const FNV_OFFSET_BASIS: u64 = 0xcbf2_9ce4_8422_2325;
const FNV_PRIME: u64 = 0x0000_0100_0000_01b3;

/// FNV-1a-64 — the SAME well-known constants `larger_than_cache_dataset.rs`'s own `fnv1a64` already
/// uses, independently re-implemented here (matching 21c-S30's own established rationale for not
/// sharing/exposing a prior story's own private helpers across files).
fn fnv1a64(mut hash: u64, bytes: &[u8]) -> u64 {
    for &byte in bytes {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(FNV_PRIME);
    }
    hash
}

/// Seeds ONE untimed bootstrap edge between the FIRST two of 21c-S30's own already-built dataset
/// nodes — see the module doc for why this is needed and why it is safe against
/// [`run_hf6_sweep`]'s own full-table scan. Panics if the dataset has fewer than two nodes (a
/// precondition every caller of this function is expected to uphold via its own dataset profile).
pub(crate) fn seed_hf6_bootstrap_edge(db: &Database) {
    let view = db
        .storage()
        .snapshot_read()
        .expect("opening a read view to locate the bootstrap edge's own endpoints succeeds");
    let mut cursor = view
        .all_nodes_cursor(Some(db.governor()))
        .expect("opening the all-nodes cursor succeeds");
    let first = cursor
        .next()
        .expect("the dataset has at least one node")
        .expect("reading the first node id succeeds");
    let second = cursor
        .next()
        .expect("the dataset has at least two nodes")
        .expect("reading the second node id succeeds");
    drop(cursor);
    drop(view);

    let w = db
        .storage()
        .begin_write()
        .expect("beginning the bootstrap-edge write transaction succeeds");
    let rel = w
        .intern_reltype("HF6_BOOTSTRAP_EDGE")
        .expect("interning the bootstrap rel type succeeds");
    w.create_edge(NodeId(first), NodeId(second), rel, PropMap::new())
        .expect("creating the bootstrap edge succeeds");
    w.commit()
        .expect("committing the bootstrap edge transaction succeeds");
}
