//! Engine-neutral schema: meta keys, the schema version and order-preserving big-endian key codecs.
//! The persisted table layout itself (B + E)
//! is private to the engine adapter (`kv/rocks_impl/definitions.rs`): ordinary storage reaches
//! every family through `CfId` and the neutral `kv` traits.

// ---- meta keys -----------------------------------------------------------------------------
pub const M_SCHEMA_VERSION: &str = "schema_version";
pub const M_UUID: &str = "uuid";
/// The name of the storage engine that created the database, as plain UTF-8 text.
pub const M_STORAGE_ENGINE: &str = "storage_engine";
pub const M_COMMIT_SEQ: &str = "commit_seq";
pub const M_NEXT_NODE: &str = "next_node_id";
pub const M_NEXT_EDGE: &str = "next_edge_id";
pub const M_NEXT_LABEL: &str = "next_label_id";
pub const M_NEXT_RELTYPE: &str = "next_reltype_id";
pub const M_NEXT_PROPKEY: &str = "next_propkey_id";
pub const M_NEXT_INDEX: &str = "next_index_id";
pub const M_NEXT_INDEX_JOB: &str = "next_index_job_id";
pub const M_NODE_COUNT: &str = "stat_node_count";
pub const M_EDGE_COUNT: &str = "stat_edge_count";
/// Edges ever created: raised with each creation and never lowered by a deletion. Separate from
/// [`M_NEXT_EDGE`], which allocates ids.
pub const M_EDGES_CREATED: &str = "stat_edges_created";
/// The exact max total degree observed by a full recompute, paired with the **`M_EDGES_CREATED` value
/// of the snapshot that recompute SCANNED** — not the value at the instant it published.
/// `QueryReadProduct::max_degree_upper_bound` derives its conservative bound from this pair plus the edges
/// *created* since (see that method — anchoring to the monotonic `M_EDGES_CREATED` rather than the live
/// `M_EDGE_COUNT` is load-bearing for soundness under mixed add/delete workloads, and that method's
/// doc gives the counterexample).
///
/// **Scan-time, not publish-time — this distinction is load-bearing and easy to get backwards.**
/// A recompute is not instantaneous: it scans a snapshot, then publishes. Edges committed in that
/// gap are invisible to the scan, so `baseline` does not account for them; anchoring at the
/// publish-time `M_EDGES_CREATED` would make the formula skip them too, under-reporting by exactly the
/// gap. Concretely: scan observes `baseline = 2` at `M_EDGES_CREATED = 11`; 10 self-loops commit before
/// publication (true max is now 22); publishing `(2, 21)` yields `2 + 2*(21-21) = 2`, a violated
/// bound. Publishing `(2, 11)` — the scan's own anchor — yields `2 + 2*(21-11) = 22`, correct. A
/// recompute may alternatively anchor at publish time *if* it inflates `baseline` by the gap
/// itself, but publishing the scan's anchor is simpler and is the intended contract here.
///
/// Written ONLY by a recompute, never by `create_edge`/`delete_edge` — that is the entire point of
/// the pair. Absent (both defaulting to 0) until the first recompute ever runs, which is safe: the
/// bound then degenerates to `2 * edges-ever-created`, valid because every edge contributes exactly
/// two adjacency entries in total, so no single node can hold more than all of them.
pub const M_MAX_DEGREE_BASELINE: &str = "stat_max_degree_baseline";
pub const M_MAX_DEGREE_BASELINE_CREATED: &str = "stat_max_degree_baseline_edges_created";

/// The Grax on-disk schema/codec version (distinct from the selected backend's file format).
///
/// Version 2 removes the redundant `in_pair` and `node_total_degree` tables and replaces exact
/// write-time maximum-degree maintenance with the conservative baseline/allocator formula from
/// ADR-062. This is intentionally incompatible with version 1: opening across the boundary must
/// return `MigrationRequired`, which also prevents an older binary from reading stale legacy
/// mirrors after a version-2 writer has committed.
///
/// Version 3 keeps the version-2 layout and adds the `storage_engine` meta key, which records
/// which storage engine created the database. A database of an older schema is not migrated:
/// opening it returns `MigrationRequired`. So does opening a database whose recorded engine is
/// missing, is another engine's, or is not recognised, whatever its schema.
///
/// Version 4 counts the edges ever created in their own `meta` key, anchors the degree baseline to
/// that count instead of to the edge-id allocator, and drops the unused upper-bound key.
///
/// Version 5 stores the number of entries of each indexed value in its own family.
pub const SCHEMA_VERSION: u32 = 5;

// ---- key codecs (big-endian => byte order == numeric order) --------------------------------
#[inline]
pub fn k_out(src: u64, ty: u32, edge: u64) -> [u8; 20] {
    let mut k = [0u8; 20];
    k[0..8].copy_from_slice(&src.to_be_bytes());
    k[8..12].copy_from_slice(&ty.to_be_bytes());
    k[12..20].copy_from_slice(&edge.to_be_bytes());
    k
}
#[inline]
pub fn k_pair(a: u64, b: u64, ty: u32, edge: u64) -> [u8; 28] {
    let mut k = [0u8; 28];
    k[0..8].copy_from_slice(&a.to_be_bytes());
    k[8..16].copy_from_slice(&b.to_be_bytes());
    k[16..20].copy_from_slice(&ty.to_be_bytes());
    k[20..28].copy_from_slice(&edge.to_be_bytes());
    k
}
#[inline]
pub fn k_label(label: u32, node: u64) -> [u8; 12] {
    let mut k = [0u8; 12];
    k[0..4].copy_from_slice(&label.to_be_bytes());
    k[4..12].copy_from_slice(&node.to_be_bytes());
    k
}
#[inline]
pub fn k_degree(node: u64, dir: u8, ty: u32) -> [u8; 13] {
    let mut k = [0u8; 13];
    k[0..8].copy_from_slice(&node.to_be_bytes());
    k[8] = dir;
    k[9..13].copy_from_slice(&ty.to_be_bytes());
    k
}

/// `(node, type)` key for `self_loop_degree` (big-endian: node then type, so a node's per-type
/// self-loop counts form one contiguous prefix range for the untyped sum).
#[inline]
pub fn k_node_ty(node: u64, ty: u32) -> [u8; 12] {
    let mut k = [0u8; 12];
    k[0..8].copy_from_slice(&node.to_be_bytes());
    k[8..12].copy_from_slice(&ty.to_be_bytes());
    k
}

/// Extract `(type, edge)` from a 20-byte `out_adj`/`in_adj` key.
#[inline]
pub fn split_out(key: &[u8; 20]) -> (u32, u64) {
    let ty = u32::from_be_bytes(key[8..12].try_into().unwrap());
    let edge = u64::from_be_bytes(key[12..20].try_into().unwrap());
    (ty, edge)
}

/// Extract the `node` id from a `label_index` key (the `label` half is already known — it's fixed
/// for the whole prefix range a label seek scans).
#[inline]
pub fn split_label(key: &[u8; 12]) -> u64 {
    u64::from_be_bytes(key[4..12].try_into().unwrap())
}

/// `(LabelId, PropKeyId)` key for `index_by_definition`.
#[inline]
pub fn k_index_def(label: u32, prop: u32) -> [u8; 8] {
    let mut k = [0u8; 8];
    k[0..4].copy_from_slice(&label.to_be_bytes());
    k[4..8].copy_from_slice(&prop.to_be_bytes());
    k
}

/// `(IndexId, Generation)` key for `index_catalog`, and the generation-prefix shared by every
/// `prop_index` entry of that generation. Also reused verbatim as `index_by_definition`'s value
/// shape — one encoding, three uses, all the same pair of `u32`s.
#[inline]
pub fn k_gen(index_id: u32, generation: u32) -> [u8; 8] {
    let mut k = [0u8; 8];
    k[0..4].copy_from_slice(&index_id.to_be_bytes());
    k[4..8].copy_from_slice(&generation.to_be_bytes());
    k
}

/// Inverse of [`k_gen`]: extract `(IndexId, Generation)`.
#[inline]
pub fn split_gen(key: &[u8; 8]) -> (u32, u32) {
    let index_id = u32::from_be_bytes(key[0..4].try_into().unwrap());
    let generation = u32::from_be_bytes(key[4..8].try_into().unwrap());
    (index_id, generation)
}

/// The full physical `prop_index` key: [`k_gen`]'s prefix, followed by the caller's already-encoded
/// `OrderKey` bytes (self-terminating, so concatenation introduces no ambiguity — see
/// `order_key.rs`), followed by the `NodeId` tiebreaker.
#[inline]
pub fn k_prop_index(index_id: u32, generation: u32, order_key: &[u8], node: u64) -> Vec<u8> {
    let mut k = Vec::with_capacity(8 + order_key.len() + 8);
    k.extend_from_slice(&k_gen(index_id, generation));
    k.extend_from_slice(order_key);
    k.extend_from_slice(&node.to_be_bytes());
    k
}

/// Extract the trailing `NodeId` from a `prop_index` key (always its last 8 bytes, regardless of
/// the variable-length `OrderKey` portion that precedes it).
#[inline]
pub fn split_prop_index_node(key: &[u8]) -> u64 {
    let n = key.len();
    u64::from_be_bytes(key[n - 8..n].try_into().unwrap())
}

/// The shortest persisted `prop_index` key: the 8-byte generation prefix, the shortest order key
/// (a tag and one byte) and the 8-byte node.
const MIN_PROP_INDEX_KEY: usize = 8 + 2 + 8;

/// [`split_prop_index_node`] for a key read from storage: `None` when the key is too short to hold
/// the generation prefix, an order key and a node.
#[inline]
pub(crate) fn try_split_prop_index_node(key: &[u8]) -> Option<u64> {
    (key.len() >= MIN_PROP_INDEX_KEY).then(|| split_prop_index_node(key))
}
