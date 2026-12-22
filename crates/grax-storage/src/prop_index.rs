//! Property-index catalog domain types (P3 scope items 2 & 6): [`IndexId`]/[`Generation`] identify
//! one physical scalar-property-index generation; [`IndexState`]/[`CatalogRow`] are the durable
//! generation state `index_catalog` stores. [`IndexJobId`]/[`JobKind`]/[`JobStatus`]/[`JobRecord`]
//! are the durable `index_jobs` history DDL will drive (ADR-060) — this slice only defines their
//! shape; nothing yet allocates or transitions a job. The physical `prop_index` table, its key
//! codec ([`crate::tables::k_prop_index`]), and DDL orchestration live elsewhere — this module only
//! owns these shapes.

use grax_core::{LabelId, PropKeyId};
use serde::{Deserialize, Serialize};

/// Identifies one scalar property index's logical definition — dictionary-style, dense,
/// writer-allocated, `u32`-bounded like `LabelId`/`PropKeyId` (ADR-060/052).
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct IndexId(pub u32);

impl IndexId {
    #[inline]
    pub const fn get(self) -> u32 {
        self.0
    }
}

impl std::fmt::Debug for IndexId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "IndexId({})", self.0)
    }
}

/// One `IndexId`'s build attempt: bumped on every retry after `Failed`/`Dropping`, so a retried
/// build never revisits — and a reader never sees — a stale generation's physical keys (ADR-060).
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct Generation(pub u32);

impl Generation {
    #[inline]
    pub const fn get(self) -> u32 {
        self.0
    }
}

impl std::fmt::Debug for Generation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Generation({})", self.0)
    }
}

/// A property-index generation's durable lifecycle state (ADR-060). Only `Online` is offered to
/// the planner as a seek source; `Building`'s physical keys are not queryable.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum IndexState {
    Building,
    Online,
    Failed,
    Dropping,
}

/// The durable `index_catalog` row for one `(IndexId, Generation)`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct CatalogRow {
    pub state: IndexState,
    /// Set when `state` is `Failed` — the stable error from the mutation/backfill batch that
    /// couldn't encode some node's value (ADR-030/060).
    pub error: Option<String>,
    /// The segmented scheduler's resume point (ADR-060). While `Building`, the last `NodeId` a
    /// committed batch finished scanning (`label_index`-ordered, so backfill resumes at
    /// `watermark + 1`). While cleaning up a `Failed`/`Dropping` generation, the count of
    /// `prop_index` entries a committed batch has removed so far -- `prop_index` orders by encoded
    /// value first, not by node, so cleanup has no NodeId-shaped resume point; it always rescans the
    /// generation's key prefix from its start, and deleting entries as it goes advances that scan
    /// for free, so this count is progress observability only in that phase, not a positional
    /// cursor. `None` means no batch has committed yet. A row is never `Building` and
    /// cleanup-pending at once (`state` is a single enum), so one field safely serves both phases.
    pub watermark: Option<u64>,
    /// The job currently driving this generation: the `Create` job while `Building`, the `Drop`
    /// (cleanup) job while `Dropping`. Lets `DROP INDEX` synchronously cancel an in-flight
    /// `Building` create job in the same commit as the withdrawal (ADR-060: "atomically ...
    /// cancels an in-flight BUILDING create job") without a table scan over `index_jobs`. `None`
    /// for an `Online` generation once nothing is actively driving it.
    pub job_id: Option<IndexJobId>,
}

/// Identifies one durable `index_jobs` row — dense, writer-allocated, `u32`-bounded like
/// `IndexId`/`Generation` (ADR-060).
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct IndexJobId(pub u32);

impl IndexJobId {
    #[inline]
    pub const fn get(self) -> u32 {
        self.0
    }
}

impl std::fmt::Debug for IndexJobId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "IndexJobId({})", self.0)
    }
}

/// Whether an `index_jobs` row is driving a `CREATE INDEX` (build) or a `DROP INDEX` (cleanup)
/// (ADR-060). Determines which half of [`JobStatus`] is valid for that row.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum JobKind {
    Create,
    Drop,
}

/// A durable `index_jobs` row's lifecycle status (ADR-060). A `Create` job moves
/// `Building -> Online | Failed | Cancelled`; a `Drop` job moves `Dropping -> Removed`. `Building`/
/// `Dropping` are the only non-terminal statuses; `max_index_job_history` bounds terminal rows,
/// never active ones. A terminal row that a `Failed` generation's catalog row names counts toward
/// the bound but is kept until that generation is reclaimed or dropped.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum JobStatus {
    Building,
    Online,
    Failed,
    Cancelled,
    Dropping,
    Removed,
}

impl JobStatus {
    /// Terminal statuses are the only ones eligible for `max_index_job_history` pruning
    /// (`Building`/`Dropping` — the two in-progress statuses — are never pruned), and a terminal
    /// row is still kept while a `Failed` generation's catalog row names it.
    pub const fn is_terminal(self) -> bool {
        !matches!(self, JobStatus::Building | JobStatus::Dropping)
    }
}

/// The durable `index_jobs` row for one [`IndexJobId`]. Carries the logical target (`label`/`prop`)
/// directly, not just `index_id`/`generation` — `DROP INDEX` withdraws `index_by_definition`'s
/// mapping, so a job's own record is the only place that target survives lookup once dropped.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct JobRecord {
    pub kind: JobKind,
    pub index_id: IndexId,
    pub generation: Generation,
    pub label: LabelId,
    pub prop: PropKeyId,
    pub status: JobStatus,
    pub error: Option<String>,
    /// Mirrors the driving `CatalogRow::watermark` at the time of the last committed step, kept in
    /// sync so a job's progress is observable without cross-referencing the catalog table.
    pub progress: Option<u64>,
}

/// The typed outcome of one single-transaction index-DDL registration (Phase 5 Slice 04a/14c):
/// everything a caller needs to describe the just-registered index job without a
/// follow-up read snapshot. Produced by the name-aware [`crate::Database::create_index_named`]
/// (`CREATE INDEX`) and by [`crate::Database::drop_index_registered`] (`DROP INDEX`), and returned in
/// either case only after that registering transaction has durably committed. Runtime/query/transport-neutral —
/// it carries plain owned domain values (an [`IndexJobId`] and the exact [`JobRecord`] the
/// transaction wrote), holds no selected-engine guard or borrow, and derives the ordinary owned
/// traits tests need. The query layer (04d) builds its `DdlOutcome` from this; storage stays free of
/// query/wire types.
#[derive(Clone, Debug, PartialEq)]
pub struct IndexRegistration {
    /// The durable `index_jobs` id of the `Create` (or `Drop`) job this registration allocated.
    pub job_id: IndexJobId,
    /// The exact [`JobRecord`] the registering transaction wrote, read back from its own write view
    /// before commit. It already carries `kind`/`status`/`label`/`prop`/`index_id`/`generation`, so
    /// the resolved `LabelId`/`PropKeyId` and `(IndexId, Generation)` need not be duplicated here.
    pub record: JobRecord,
}

/// One CURRENT logical index definition (Phase 5 Slice 18.2). Produced by the CHARGED
/// [`crate::SnapshotRead::list_index_definitions`] by iterating `index_by_definition` (which holds ONLY
/// current mappings — a `DROP INDEX` withdraws its entry) in ascending `(label_id, prop_id)` order
/// and joining `index_catalog` for the generation's [`IndexState`]. Carries plain ids + the native
/// state (no names, no counts); the server resolves label/property names and maps the state to the
/// wire enum. Fully `Copy` (all fixed-size fields, no heap).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct IndexDefinitionRow {
    /// The indexed node label.
    pub label: LabelId,
    /// The indexed property key.
    pub prop: PropKeyId,
    /// The current generation's index id.
    pub index_id: IndexId,
    /// The current generation.
    pub generation: Generation,
    /// The generation's durable lifecycle state.
    pub state: IndexState,
}

/// A storage-owned, dictionary-name-resolved projection of one durable `index_jobs` row (Phase 5
/// Slice 18.1). Produced by the CHARGED [`crate::SnapshotRead::index_job_projection`]: the raw job
/// record plus its target label/property names resolved from the reverse dictionary tables through
/// the SAME snapshot, so a caller (the server's admin `GET /index-jobs/{id}`) never re-opens a second
/// snapshot to resolve names. Runtime/query/transport-neutral — plain owned domain values, no
/// selected-engine guard or borrow. A missing reverse-dictionary name is a dangling mapping and
/// surfaces as [`crate::StorageError::Corrupt`], never a silently empty name.
#[derive(Clone, Debug, PartialEq)]
pub struct IndexJobProjection {
    /// The exact durable [`JobRecord`].
    pub record: JobRecord,
    /// The job's target node-label name, resolved through this view's snapshot.
    pub label_name: String,
    /// The job's target property-key name, resolved through this view's snapshot.
    pub property_name: String,
}
