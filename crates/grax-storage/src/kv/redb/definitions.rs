//! Private redb table layout (B + E) (Phase R Slice 5 sub-slice 5f Stories 4-5; originally
//! documented in `01-architecture.md §3`, P0B `spike-report.md`). redb 4.2.0: COW B-trees over file
//! I/O + user-space cache (ADR-055). Each definition's name is sourced from the neutral [`CfId`]
//! descriptor instead of a literal string, so a persisted table's name and its `CfId` identity can
//! never drift apart. Ordinary storage never names these directly -- it reaches every family through
//! `CfId` and the neutral `kv` traits; only [`super::RedbInitializationSession`] (create/init),
//! [`super::RedbSnapshot`] (validation/traversal/point-reads), [`super::RedbWriteSession`], and
//! [`super::RedbMutationBatch`] open them.

use redb::TableDefinition;

use crate::kv::family::CfId;

// ---- meta / records / dictionaries ---------------------------------------------------------
/// Grax-owned metadata: schema version, database UUID, `commit_seq`, id counters.
pub(super) const META: TableDefinition<&str, &[u8]> =
    TableDefinition::new(CfId::Meta.descriptor().name);
/// `NodeId -> postcard(NodeRecord)`.
pub(super) const NODES: TableDefinition<u64, &[u8]> =
    TableDefinition::new(CfId::Nodes.descriptor().name);
/// `EdgeId -> postcard(EdgeRecord)`.
pub(super) const EDGES: TableDefinition<u64, &[u8]> =
    TableDefinition::new(CfId::Edges.descriptor().name);

/// label name -> id and reverse; likewise reltype / propkey.
pub(super) const LABEL_FWD: TableDefinition<&str, u32> =
    TableDefinition::new(CfId::LabelFwd.descriptor().name);
pub(super) const LABEL_REV: TableDefinition<u32, &str> =
    TableDefinition::new(CfId::LabelRev.descriptor().name);
pub(super) const RELTYPE_FWD: TableDefinition<&str, u32> =
    TableDefinition::new(CfId::ReltypeFwd.descriptor().name);
pub(super) const RELTYPE_REV: TableDefinition<u32, &str> =
    TableDefinition::new(CfId::ReltypeRev.descriptor().name);
pub(super) const PROPKEY_FWD: TableDefinition<&str, u32> =
    TableDefinition::new(CfId::PropkeyFwd.descriptor().name);
pub(super) const PROPKEY_REV: TableDefinition<u32, &str> =
    TableDefinition::new(CfId::PropkeyRev.descriptor().name);

// ---- adjacency: base B (neighbor-id in value) ----------------------------------------------
/// `out_adj[(src,type,edge)] = dst` -- one ordered scan yields the neighbor with no edge fetch.
pub(super) const OUT_ADJ: TableDefinition<&[u8; 20], u64> =
    TableDefinition::new(CfId::OutAdj.descriptor().name);
/// `in_adj[(dst,type,edge)] = src` -- the incoming mirror.
pub(super) const IN_ADJ: TableDefinition<&[u8; 20], u64> =
    TableDefinition::new(CfId::InAdj.descriptor().name);

// ---- adjacency: endpoint-pair index E ------------------------------------------------------
/// `out_pair[(src,dst,type,edge)] = ()` -- typed & untyped `edges_between` prefix scan.
pub(super) const OUT_PAIR: TableDefinition<&[u8; 28], ()> =
    TableDefinition::new(CfId::OutPair.descriptor().name);
// `in_pair[(dst,src,type,edge)]` -- REMOVED. It mirrored `OUT_PAIR` keyed from the destination,
// but ADR-057 specifies a single endpoint-pair table `(src,dst,type,edge)` and the mirror was
// redundant: `OUT_PAIR` prefix `(b, a)` enumerates exactly the stored `b -> a` edges that a
// `dst`-keyed prefix `(a, b)` would have. `TopologyReadProduct::pair` serves the incoming direction by
// swapping its arguments. The mirror cost one **random-position** insert per edge -- the expensive
// kind under copy-on-write -- for no read capability.

// ---- mandatory label index + degree counters ----------------------------------------------
/// `label_index[(LabelId, NodeId)] = ()` -- maintained as a base-storage invariant (no P3 backfill).
pub(super) const LABEL_INDEX: TableDefinition<&[u8; 12], ()> =
    TableDefinition::new(CfId::LabelIndex.descriptor().name);
/// `degree[(node, dir, type)] = count` -- `degree()` in O(1) (dir: 0=out, 1=in).
pub(super) const DEGREE: TableDefinition<&[u8; 13], u64> =
    TableDefinition::new(CfId::Degree.descriptor().name);

// ---- graph statistics for planning (ADR-062) -----------------------------------------------
/// `stat_label_count[LabelId] = count` -- exact live cardinality of nodes carrying that label.
pub(super) const STAT_LABEL_COUNT: TableDefinition<u32, u64> =
    TableDefinition::new(CfId::StatLabelCount.descriptor().name);
/// `stat_reltype_count[RelTypeId] = count` -- exact live edge count of that type. Also *is* the
/// exact degree-sum for that type in either direction (every edge contributes exactly one to some
/// node's out-degree and exactly one to some node's in-degree, self-loops included), so a separate
/// degree-sum table is unnecessary -- it is derived from this one.
pub(super) const STAT_RELTYPE_COUNT: TableDefinition<u32, u64> =
    TableDefinition::new(CfId::StatReltypeCount.descriptor().name);
// `node_total_degree[NodeId]` -- REMOVED (`plan/node-total-degree-relaxation-plan.md`). It held each
// node's exact out+in adjacency-entry count, maintained by TWO random-position B-tree writes per
// edge (one per endpoint) on insert and two more on delete, for one consumer: deriving
// `max_degree_upper_bound`. That bound's contract was already `>=` actual, never equality
// (`prop_oracle.rs` asserts it as an upper bound), and its global counter was already documented as
// stale-high after deletes -- so exactness on the INSERT side alone was buying nothing the contract
// promised. `QueryReadProduct::max_degree_upper_bound` derives a conservative bound from
// `M_MAX_DEGREE_BASELINE` + `2 * (edges since that baseline)` instead; see that method for the
// proof that `+2` per edge is always sufficient. Measured 18-27% fewer bytes written per edge.
/// `self_loop_degree[(node, type)] = count` -- number of self-loop edges (`src == dst == node`) of
/// that type. Makes `Topology::degree(Both)` O(1): `out + in - self_loops` with a point-get (typed)
/// or a per-node prefix-sum (untyped), replacing the previous `(n,n)` E-pair scan whose cost grew
/// with the self-loop count (ADR-017/062).
pub(super) const SELF_LOOP_DEGREE: TableDefinition<&[u8; 12], u64> =
    TableDefinition::new(CfId::SelfLoopDegree.descriptor().name);

// ---- scalar property index catalog + physical index (P3 scope items 2 & 6) -----------------
/// `(LabelId,PropKeyId) -> (IndexId,Generation)` -- the one current logical definition, if any.
/// Value bytes are `k_gen`'s own shape (an `(IndexId,Generation)` pair reused verbatim, not a
/// separately-defined encoding).
pub(super) const INDEX_BY_DEFINITION: TableDefinition<&[u8; 8], &[u8; 8]> =
    TableDefinition::new(CfId::IndexByDefinition.descriptor().name);
/// `(IndexId,Generation) -> postcard(CatalogRow)` -- durable generation state/error (ADR-060).
pub(super) const INDEX_CATALOG: TableDefinition<&[u8; 8], &[u8]> =
    TableDefinition::new(CfId::IndexCatalog.descriptor().name);
/// `(IndexId,Generation,OrderKey(value),NodeId) -> ()` -- the physical scalar property index. A
/// variable-length key (`OrderKey` has no fixed width), unlike every other composite key in this
/// module -- hence `&[u8]` rather than a fixed `&[u8;N]` array.
pub(super) const PROP_INDEX: TableDefinition<&[u8], ()> =
    TableDefinition::new(CfId::PropIndex.descriptor().name);
/// `IndexId -> next Generation to allocate` -- one checked counter per logical index (ADR-060: a
/// retry after `FAILED`/`DROPPING` bumps this so the new build never revisits the old generation's
/// physical keys). Native `u32` key/value (point-lookup only, no range scan, so no byte-array
/// encoding is needed here unlike the range-scanned tables above).
pub(super) const INDEX_NEXT_GENERATION: TableDefinition<u32, u32> =
    TableDefinition::new(CfId::IndexNextGeneration.descriptor().name);
/// `(IndexId,Generation) -> exact live entry count` -- maintained stat backing the `Eq`/`Range`
/// cardinality formula (`phase-3-indexing.md` scope item 7).
pub(super) const STAT_INDEX_ENTRY_COUNT: TableDefinition<&[u8; 8], u64> =
    TableDefinition::new(CfId::StatIndexEntryCount.descriptor().name);
/// `(IndexId,Generation) -> exact live distinct-encoded-value count` -- maintained stat; `Eq`
/// cardinality divides `STAT_INDEX_ENTRY_COUNT` by this.
pub(super) const STAT_INDEX_DISTINCT_COUNT: TableDefinition<&[u8; 8], u64> =
    TableDefinition::new(CfId::StatIndexDistinctCount.descriptor().name);
/// `IndexJobId -> postcard(JobRecord)` -- durable DDL job history (ADR-060). Native `u32` key used
/// for point reads and maintenance/history full scans. Numeric allocation order is chronological,
/// which makes the lowest ids the oldest terminal rows selected by history pruning.
pub(super) const INDEX_JOBS: TableDefinition<u32, &[u8]> =
    TableDefinition::new(CfId::IndexJobs.descriptor().name);
