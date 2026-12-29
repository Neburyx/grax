//! The in-process facade's `Database`/`Session`/`WriteTxn`/`ResultSet` surface.
//! [`Session::run`] runs one statement in auto-commit:
//! a read query drives the read pipeline against a single fresh snapshot (binding, planning, and
//! execution all read one point-in-time — no plan/execute skew); a write query
//! (`CREATE`/`SET`/`REMOVE`/`DELETE`) drives the write pipeline through a fresh `WriteTxn` opened
//! *before* binding, so binding reads the transaction's own view (ADR-065), and commits on success
//! / rolls back on any error. [`Database::begin_write`] opens an explicit, multi-statement
//! [`WriteTxn`] whose statements read their own uncommitted writes; write statements are eager
//! (match frontier buffered before mutation — Halloween-safe). Every executed statement emits one
//! redacted query-log event (ADR-038); every query reserves against the storage engine's single
//! shared memory governor (ADR-058/070). [`Session::run`]/`run_controlled`/`stream`, `ReadTxn`, and
//! `WriteTxn::run`/`run_controlled` stay row-only by design and return before executing an
//! `EXPLAIN`/`PROFILE` prefix; the two `run_statement_controlled` methods preserve either modifier
//! (Phase 6 Slice 6a: `EXPLAIN` plans without executing, side-effect-free,
//! ADR-064; `PROFILE` executes and reports per-operator metrics).
//! [`Session::run_statement_controlled`] is the auto-commit one (a wrapped write commits durably on
//! its own); [`WriteTxn::run_statement_controlled`] is the explicit-transaction one (a wrapped write
//! observes the transaction's own uncommitted state and persists only at
//! [`WriteTxn::commit`] -- and a `PROFILE`-wrapped index DDL takes the `DdlRequiresAutoCommit`
//! path, leaving the transaction rollback-only, matching direct DDL).
//! [`Session::run_statement_controlled_with_diagnostics`]/
//! [`WriteTxn::run_statement_controlled_with_diagnostics`] (Core-P6B R05) are additive siblings of
//! the two methods above: identical behavior, but the success payload also carries the engine's
//! orthogonal diagnostics collection (empty when none applies). The original two methods are now
//! thin projections of these siblings and change no existing caller's behavior.
//! Configured
//! bounded-write caps ([`WriteLimits`]) apply to every explicit [`WriteTxn`] and auto-commit write on
//! a handle built via [`Database::create_with_limits`]/[`Database::open_with_limits`]; auto-commit
//! index DDL through [`Session::run`] still surfaces a clean error (its dedicated auto-commit path
//! lands in slice 5.2b). The facade is cloneable and every clone shares exactly one index scheduler;
//! the final clone shuts it down and joins it without an async runtime.

mod health;
mod maintenance;

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::Path;
use std::sync::Arc;
use std::time::Instant;

use grax_core::{
    ActiveServiceClaim, ActiveServiceGuard, CancellationToken, DatabaseId, Deadline, EdgeId,
    EdgeSnapshot, LabelId, MemoryGovernor, MemoryOwner, NodeId, NodeSnapshot, PropKeyId,
    Reservation, Value,
};
use grax_index::PropIndex;
use grax_query::{
    bind_statement, default_caps_for, dispatch_parsed_statement_controlled,
    execute_dispatched_statement, execute_logged_controlled_product,
    execute_profile_and_commit_logged_controlled, execute_profile_logged_controlled_product,
    execute_write_and_commit_logged_with, execute_write_and_commit_logged_with_entry,
    execute_write_and_commit_logged_with_fallible_entry, execute_write_logged_controlled_product,
    execute_write_product, first_unbound_parameter, intern_names_matched_after_written,
    lower_physical, lower_statement, parse_statement, prepare_statement_with_values,
    prepare_write_statement_with_values, push_down_filters, render_plan_logged,
    select_seed_and_order, BoundParsedStatement, BoundStatement, DispatchError, ParsedStatement,
    PendingQueryLog, PhysicalParsedStatement, PrepareError, Query, QueryLogCtx,
    ResultSet as CollectedResultSet, Slot, Statement, StatementClass, StatementModifier,
};
use grax_storage::{
    CloseError, CloseLimits, CloseReport, Database as StorageDatabase, IndexJobId, IndexScheduler,
    IndexSummary, IndexSummaryUnavailable, RefCatalog, SchedulerConfig, SchedulerState,
    SnapshotRead, StoreGraphStats, WriteGateTurns, WriteGateWaiters, WriteLimits,
};
use grax_topology::TopologyImpl;

use crate::admin::{AdminRead, IndexDescriptorView, IndexJobView, SchemaView};
use crate::result_set::{stream_on, ResultSet};
use crate::{Error, Result};

/// Shared facade state. The scheduler owns its own cloned storage handle, while storage retains only
/// a weak scheduler-wake registration, so this ownership graph has no `Arc` cycle.
struct FacadeInner {
    scheduler: IndexScheduler,
    storage: StorageDatabase,
    /// The open database's one-active-service claim, a clone of
    /// [`StorageDatabase::serving_claim`](grax_storage::Database::serving_claim), so every facade
    /// over one open database shares it. It holds no server type, so the facade→claim graph never
    /// cycles.
    service_claim: ActiveServiceClaim,
}

/// A snapshot of a [`Database`]'s fixed memory capacity (ADR-070), consumed by the `grax-server`
/// startup validator (Phase 5 Slice 09b) to check ADR-070's concurrency-covering inequality (that
/// `total_ceiling` covers `store_cache` + `fixed_floors` + `write_lane` + `max_read_concurrency` *
/// `min_per_query_budget`). Each field reads its authoritative source directly (never a re-derived
/// constant): `total_ceiling` is the [`MemoryGovernor`] cap, `store_cache` and `fixed_floors` are the
/// actual live fixed reservations, `write_lane` is the configured `WriteLimits::max_write_bytes`
/// and `max_open_read_txns` is the configured `WriteLimits` bound. `store_cache` and `fixed_floors`
/// are **distinct** ADR-070 terms and must not be summed into a single floor.
#[derive(Clone, Copy, Debug)]
pub struct DatabaseCapacity {
    /// The per-database ceiling on what the [`MemoryGovernor`] will reserve: the governor's cap. It
    /// bounds reservations, not resident memory; native-engine memory beyond the cache is reported
    /// by the memory observation, not reserved or limited here.
    pub total_ceiling: usize,
    /// The selected store's fixed budget reservation, shared by its block cache and write buffers
    /// (`MemoryOwner::StoreCache`).
    pub store_cache: usize,
    /// The non-`store_cache` fixed floors: the dictionary read cache reservation only. No
    /// reservation is held for native overhead.
    pub fixed_floors: usize,
    /// The write lane: `WriteLimits::max_write_bytes`, the bytes a foreground write transaction may
    /// reserve from the governor while it grows.
    pub write_lane: usize,
    /// The configured limit on the number of concurrently-open read snapshots
    /// (`WriteLimits::max_open_read_txns`): a count, which implies no limit on their bytes.
    pub max_open_read_txns: u64,
}

/// An open Grax database — the cloneable in-process entry point. Every clone shares one storage core,
/// one index scheduler, and one engine-wide [`MemoryGovernor`].
#[derive(Clone)]
pub struct Database {
    inner: Arc<FacadeInner>,
}

impl Database {
    /// Create a brand-new database at `path`. **Fails with [`Error::AlreadyExists`] if anything
    /// already exists at `path`**, checked here before the storage layer is reached. The storage
    /// create also refuses an existing target (it never replaces, truncates, re-keys or adopts
    /// one), so a path that appears between the check and the create is refused too. Use
    /// [`Database::open`] for an existing db.
    pub fn create(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref();
        if path.exists() {
            return Err(Error::AlreadyExists(path.to_path_buf()));
        }
        Self::assemble(StorageDatabase::create(path)?, SchedulerConfig::default())
    }

    /// Create or safely reopen a database with an explicit scheduler configuration.
    ///
    /// This compatibility constructor predates the strictly exclusive [`Database::create`]. When
    /// `path` exists it uses [`StorageDatabase::open`] so persisted lineage and durable scheduler
    /// work remain intact; it never invokes low-level `create` on an existing file.
    pub fn create_with_scheduler_config(
        path: impl AsRef<Path>,
        config: SchedulerConfig,
    ) -> Result<Self> {
        let path = path.as_ref();
        let storage = if path.exists() {
            StorageDatabase::open(path)?
        } else {
            StorageDatabase::create(path)?
        };
        Self::assemble(storage, config)
    }

    /// Create a brand-new database with explicit bounded-write caps ([`WriteLimits`]) applied to
    /// every explicit [`WriteTxn`] and auto-commit write on this handle (and every clone of it).
    ///
    /// **Exclusive** like [`Database::create`]: it errors with [`Error::AlreadyExists`] if anything
    /// already exists at `path`, checked here before the storage layer is reached. The underlying
    /// [`StorageDatabase::create_with_limits`](grax_storage::Database::create_with_limits) also
    /// refuses an existing target (it never replaces, truncates, re-keys or adopts one), so a path
    /// that appears between the check and the create is refused too. Use
    /// [`Database::open_with_limits`] for an existing database.
    pub fn create_with_limits(path: impl AsRef<Path>, limits: WriteLimits) -> Result<Self> {
        let path = path.as_ref();
        if path.exists() {
            return Err(Error::AlreadyExists(path.to_path_buf()));
        }
        Self::assemble(
            StorageDatabase::create_with_limits(path, limits)?,
            SchedulerConfig::default(),
        )
    }

    /// Open an existing database at `path` and start its index scheduler.
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        Self::open_with_scheduler_config(path, SchedulerConfig::default())
    }

    /// [`Database::open`] with an explicit scheduler configuration.
    pub fn open_with_scheduler_config(
        path: impl AsRef<Path>,
        config: SchedulerConfig,
    ) -> Result<Self> {
        Self::assemble(StorageDatabase::open(path)?, config)
    }

    /// Open an existing database with explicit bounded-write caps ([`WriteLimits`]) applied to every
    /// explicit [`WriteTxn`] and auto-commit write on this handle (and every clone of it).
    pub fn open_with_limits(path: impl AsRef<Path>, limits: WriteLimits) -> Result<Self> {
        Self::assemble(
            StorageDatabase::open_with_limits(path, limits)?,
            SchedulerConfig::default(),
        )
    }

    fn assemble(storage: StorageDatabase, config: SchedulerConfig) -> Result<Self> {
        let service_claim = storage.serving_claim().clone();
        let scheduler = IndexScheduler::spawn_with_config(Arc::new(storage.clone()), config)?;
        #[cfg(test)]
        tests::panic_after_scheduler_start_if_armed(&scheduler);
        Ok(Database {
            inner: Arc::new(FacadeInner {
                scheduler,
                storage,
                service_claim,
            }),
        })
    }

    /// Build a facade over a storage database the caller has created or opened, and start its
    /// index scheduler. For a caller that configures the handle itself or keeps its open report.
    ///
    /// Pass a clone to keep the handle. A construction that fails, or panics, releases its shares
    /// and settles any scheduler it started, and the caller's handle stays usable; index
    /// maintenance that scheduler had already committed may persist. While the caller keeps a clone after success, the
    /// database stays open when the facade is dropped, and a storage close of the clone is refused
    /// as shared while the facade lives. A second facade over the same database cannot start while
    /// the first one's scheduler is registered, and shares its serving claim.
    ///
    /// Before closing the facade with [`Database::close_with`], drop any clone you kept. If storage
    /// refuses that close, carry on with the storage handle the error gives back.
    pub fn from_storage(storage: StorageDatabase, config: SchedulerConfig) -> Result<Database> {
        Self::assemble(storage, config)
    }

    /// Build a facade [`Database`] over an already-constructed [`grax_storage::Database`] backend
    /// (Phase 5 Slice 11a). A **non-generic** test constructor: it delegates to the private
    /// [`Database::assemble`] with the default [`SchedulerConfig`], so a downstream test crate can wrap
    /// a custom storage backend — e.g. one built via
    /// `grax_storage::Database::create_with_fault_plan_for_test(..)` — in the full facade surface
    /// without `grax` gaining a direct dependency on the concrete engine crate (the backend is
    /// constructed on the caller's side and handed in by value). `#[doc(hidden)]`: it is a testing
    /// seam, not part of the stable public API.
    #[doc(hidden)]
    pub fn from_storage_for_test(storage: grax_storage::Database) -> Result<Database> {
        Self::from_storage_with_scheduler_config_for_test(storage, SchedulerConfig::default())
    }

    /// [`Database::from_storage_for_test`] with an explicit [`SchedulerConfig`], for a test or
    /// benchmark harness that must control the index scheduler's cadence on a custom storage backend.
    ///
    /// The cadence-fixed sibling exists because `from_storage_for_test` hard-codes the default
    /// cadence, leaving a harness that wraps a custom backend unable to quiesce the scheduler at all —
    /// its periodic maintenance tick opens its own counted read snapshots, which a harness comparing
    /// database-wide snapshot counts across a fixture's lifetime cannot distinguish from a genuine
    /// caller leak (21c-S33). Additive and `#[doc(hidden)]`: a testing seam, not part of the stable
    /// public API, and it changes no existing caller's behaviour.
    #[doc(hidden)]
    pub fn from_storage_with_scheduler_config_for_test(
        storage: grax_storage::Database,
        scheduler_config: SchedulerConfig,
    ) -> Result<Database> {
        Self::assemble(storage, scheduler_config)
    }

    /// Open a read/auto-commit [`Session`]. Sessions are cheap, stateless handles (v1 has no
    /// session-pinned transaction — that is a deferred enhancement, ADR-019); create as many as
    /// needed.
    pub fn session(&self) -> Session<'_> {
        Session {
            db: self,
            correlation_id: None,
        }
    }

    /// Begin an explicit, multi-statement write transaction (ADR-065). Statements run through
    /// [`WriteTxn::run`] read the transaction's own uncommitted writes; nothing is durable until
    /// [`WriteTxn::commit`]. Dropping (or [`WriteTxn::rollback`]) without committing aborts. Only
    /// one writer exists at a time (the storage `WriteGate`), so this blocks until the lane is free.
    pub fn begin_write(&self) -> Result<WriteTxn<'_>> {
        Ok(WriteTxn {
            db: self,
            inner: Some(self.inner.storage.begin_write()?),
            failed: false,
            correlation_id: None,
        })
    }

    /// Begin an explicit, multi-statement read transaction over one held point-in-time snapshot
    /// (ADR-065). Every [`ReadTxn::run`] reads the **same** snapshot, so repeated reads are
    /// internally consistent and never observe a concurrent commit. The snapshot lease releases
    /// deterministically when the [`ReadTxn`] drops (observable via
    /// [`StorageDatabase::open_read_txn_count`](grax_storage::Database::open_read_txn_count)).
    ///
    /// This owns one selected [`SnapshotRead`] (no second snapshot is opened) in a product topology
    /// plus a cheap `Arc` clone of the facade, so the returned handle is genuinely `Send + 'static`
    /// and non-self-referential — not a lifetime workaround.
    pub fn begin_read(&self) -> Result<ReadTxn> {
        let topo = TopologyImpl::store(self.inner.storage.snapshot_read()?);
        Ok(ReadTxn {
            db: self.clone(),
            topo,
        })
    }

    /// The underlying storage handle. This is the seam the server (`grax-server`) wraps for
    /// its writer lane and read executor, and a direct escape hatch for advanced use and compact
    /// test-fixture setup (interning a schema + laying down a base graph in one commit). Ordinary
    /// in-process use goes through [`Session`] and [`WriteTxn`].
    pub fn storage(&self) -> &StorageDatabase {
        &self.inner.storage
    }

    /// This database's shared, engine-wide memory governor (ADR-058/070) — the same one storage
    /// charges its caches/dictionaries against, so every query reserves against one real ceiling.
    pub fn governor(&self) -> &MemoryGovernor {
        self.inner.storage.governor()
    }

    /// Attempt to claim this database's single transport-neutral serving slot for a service keyed by
    /// the caller-supplied `fingerprint` (Phase 5 Slice 09a). Succeeds and returns an RAII
    /// [`ActiveServiceGuard`] (dropping it releases the claim) if no service is currently active;
    /// otherwise refuses with `Error::Core(`[`CoreError::AlreadyServing`](grax_core::CoreError::AlreadyServing)`)`
    /// — whose [`Error::code`](crate::Error::code) is
    /// [`ErrorCode::AlreadyServing`](grax_core::ErrorCode::AlreadyServing) — **before** any service is
    /// allocated. The claim is shared across every clone of this [`Database`] (one per database). 09a
    /// only STORES the opaque `fingerprint`; deriving it is 09b's concern.
    pub fn try_claim_service(&self, fingerprint: u64) -> Result<ActiveServiceGuard> {
        Ok(self.inner.service_claim.try_claim(fingerprint)?)
    }

    /// Whether a serving claim is currently active on this database (released by the guard's drop).
    /// Shared across clones.
    pub fn is_serving(&self) -> bool {
        self.inner.service_claim.is_active()
    }

    /// The `fingerprint` recorded at the last successful serving claim, or `None` if none has been
    /// granted yet. Retained after release (introspection/diagnostics).
    pub fn service_fingerprint(&self) -> Option<u64> {
        self.inner.service_claim.fingerprint()
    }

    /// The monotonic count of successful serving-claim GRANTS on this database (Phase 5 Slice 09a) —
    /// incremented once each time a claim wins the idle→active transition, never decremented on
    /// release and never incremented on an `AlreadyServing` refusal. The public
    /// "service-allocation observer" the 09c duplicate-start test reads to prove a refused second
    /// start never allocated a second service.
    pub fn service_claim_grants(&self) -> u64 {
        self.inner.service_claim.grants()
    }

    /// Record that a service has FULLY completed startup on this database (Phase 5 Slice 20.2):
    /// `grax-server`'s `ExecutionService::start` calls this exactly once, only after every fallible
    /// startup step has already succeeded. Idempotent and monotonic — once true, always true,
    /// regardless of later shutdowns or claim releases. `#[doc(hidden)]`: a `grax-server`-internal
    /// seam, not part of the stable in-process API.
    #[doc(hidden)]
    pub fn mark_service_started(&self) {
        self.inner.service_claim.mark_service_started();
    }

    /// Whether a service has ever fully completed startup on this database. Distinct from
    /// [`Database::service_claim_grants`], which counts every WON claim regardless of whether the
    /// caller's remaining startup work then succeeds — this is what lets `ExecutionService::start`
    /// distinguish "a real prior service ran here and later stopped" from "an earlier claim attempt
    /// won, then failed to fully start, before this one." `#[doc(hidden)]`: a `grax-server`-internal
    /// seam, not part of the stable in-process API.
    #[doc(hidden)]
    pub fn has_ever_started_service(&self) -> bool {
        self.inner.service_claim.has_ever_started_service()
    }

    /// The configured bound on concurrently-open read snapshots for this database
    /// (`WriteLimits::max_open_read_txns`) — the cap, not the live count. 09b's startup guard
    /// validates `max_read_concurrency` against this.
    pub fn max_open_read_txns(&self) -> u64 {
        self.inner.storage.max_open_read_txns()
    }

    /// A snapshot of this database's fixed memory capacity (ADR-070), for the `grax-server` startup
    /// validator (Phase 5 Slice 09b). Each field reads its authoritative source directly:
    /// `total_ceiling` is the governor ceiling, `store_cache`/`fixed_floors` are the actual live fixed
    /// reservations, `write_lane` is the configured `max_write_bytes`, and `max_open_read_txns` is the
    /// configured `WriteLimits` bound. `store_cache` and `fixed_floors` are kept DISTINCT (never summed), since ADR-070's concurrency-covering
    /// inequality treats them as separate terms.
    pub fn memory_capacity(&self) -> DatabaseCapacity {
        DatabaseCapacity {
            total_ceiling: self.governor().cap(),
            store_cache: self.inner.storage.block_cache_bytes(),
            fixed_floors: self.inner.storage.fixed_floor_bytes(),
            write_lane: self.inner.storage.write_lane_bytes(),
            max_open_read_txns: self.inner.storage.max_open_read_txns(),
        }
    }

    /// Governed, one-shot enumeration of every currently interned label, relationship type, and
    /// property key (Phase 6 Slice 4a). Opens exactly one fresh read snapshot, charges a
    /// `MemoryOwner::Query` reservation for the returned names, and resolves nothing else — the
    /// returned [`AdminRead`] keeps that reservation alive for as long as the caller retains the
    /// [`SchemaView`]. The read snapshot itself is released before this call returns (only the
    /// resolved names and their charge are retained), so `:schema` never holds a counted
    /// read-transaction slot open after the command completes.
    pub fn schema(&self) -> Result<AdminRead<SchemaView>> {
        self.admin_read(|view, reservation| {
            Ok(SchemaView {
                labels: view.list_labels(reservation)?,
                relationship_types: view.list_relationship_types(reservation)?,
                property_keys: view.list_property_keys(reservation)?,
            })
        })
    }

    /// Governed, one-shot enumeration of every current logical `(label, property)` index mapping
    /// (Phase 6 Slice 4a, Story 2). Opens exactly one fresh read snapshot (via the same
    /// [`Database::admin_read`] helper `schema()` uses, unchanged), enumerates the logical catalog
    /// through `list_index_definitions`, then resolves each definition's label/property name
    /// through the SAME snapshot. A definition whose label or property id has no dictionary name is
    /// a dangling mapping and surfaces as [`grax_storage::StorageError::Corrupt`] — never silently
    /// skipped or defaulted.
    pub fn indexes(&self) -> Result<AdminRead<Vec<IndexDescriptorView>>> {
        self.admin_read(|view, reservation| {
            let defs = view.list_index_definitions(reservation)?;
            let descriptors_cap = defs
                .len()
                .saturating_mul(std::mem::size_of::<IndexDescriptorView>());
            reservation.try_grow(descriptors_cap)?;
            let mut out = Vec::with_capacity(defs.len());
            for def in &defs {
                let label = view
                    .charged_label_name(def.label, reservation)?
                    .ok_or_else(|| {
                        grax_storage::StorageError::Corrupt(format!(
                            "index definition label {:?} has no dictionary name",
                            def.label
                        ))
                    })?;
                let property = view
                    .charged_property_name(def.prop, reservation)?
                    .ok_or_else(|| {
                        grax_storage::StorageError::Corrupt(format!(
                            "index definition property {:?} has no dictionary name",
                            def.prop
                        ))
                    })?;
                out.push(IndexDescriptorView {
                    label,
                    property,
                    index_id: def.index_id.get(),
                    generation: def.generation.get(),
                    state: def.state,
                });
            }
            let defs_cap = defs
                .len()
                .saturating_mul(std::mem::size_of::<grax_storage::IndexDefinitionRow>());
            drop(defs);
            reservation.shrink(defs_cap);
            Ok(out)
        })
    }

    /// Governed, one-shot lookup of one durable asynchronous index job (Phase 6 Slice 4b). Opens
    /// exactly one fresh read snapshot (via the same [`Database::admin_read`] helper `schema()`/
    /// `indexes()` use, unchanged), calls `SnapshotRead::index_job_projection` (which already resolves
    /// the job's target label/property names through the SAME snapshot — no separate resolution
    /// loop is needed here, unlike `indexes()`), and converts the job's status to the public
    /// [`IndexJobState`](grax_core::IndexJobState) through the single authoritative
    /// [`grax_query::job_state_to_public`]. `Ok(None)` means no such job (pruned or never-existing)
    /// and is an ordinary result, never converted to a failure. A dangling label/property
    /// dictionary mapping already surfaces as [`grax_storage::StorageError::Corrupt`] from inside
    /// `index_job_projection` itself.
    pub fn index_job(&self, job_id: u32) -> Result<AdminRead<Option<IndexJobView>>> {
        self.admin_read(|view, reservation| {
            let Some(projection) = view.index_job_projection(job_id, reservation)? else {
                return Ok(None);
            };
            let record = projection.record;
            Ok(Some(IndexJobView {
                job_id,
                kind: record.kind,
                index_id: record.index_id.get(),
                generation: record.generation.get(),
                label: projection.label_name,
                property: projection.property_name,
                state: grax_query::job_state_to_public(record.status),
                error: record.error,
                progress: record.progress,
            }))
        })
    }

    /// Open one fresh explicit snapshot, charge a zero-byte `MemoryOwner::Query` reservation, and run
    /// `project` against both. On success the snapshot drops (releasing its counted lease) while
    /// `project`'s own charged growth on `reservation` survives inside the returned [`AdminRead`];
    /// on failure — a `try_grow` refusal or a storage error partway through `project` — the
    /// reservation (and any charge already grown onto it) releases via `Drop`, and no partial
    /// value ever escapes: `project`'s `?`-chained field initializers mean a failure drops every
    /// field already computed before returning `Err`.
    fn admin_read<T>(
        &self,
        project: impl FnOnce(
            &SnapshotRead,
            &mut Reservation,
        ) -> std::result::Result<T, grax_storage::StorageError>,
    ) -> Result<AdminRead<T>> {
        let snapshot = self.inner.storage.snapshot_read()?;
        let mut reservation = self.governor().try_reserve(MemoryOwner::Query, 0)?;
        let value = project(&snapshot, &mut reservation)?;
        Ok(AdminRead::new(value, reservation))
    }

    /// Index generations by state, index jobs by kind and status, and the cleanup backlog, all
    /// at one commit. See [`grax_storage::Database::index_summary`]; an async caller must run it
    /// on a blocking thread.
    pub fn index_summary(
        &self,
        row_budget: u64,
    ) -> std::result::Result<IndexSummary, IndexSummaryUnavailable> {
        self.inner.storage.index_summary(row_budget)
    }

    /// This database's stable lineage id (ADR-043/045).
    pub fn database_id(&self) -> DatabaseId {
        self.inner.storage.database_id()
    }

    /// This facade's scheduler identity, stable across clones.
    pub fn scheduler_id(&self) -> u64 {
        self.inner.scheduler.id()
    }

    /// The scheduler's current lifecycle state.
    pub fn scheduler_state(&self) -> SchedulerState {
        self.inner.scheduler.state()
    }

    /// How many times the scheduler worker has entered its idle wait.
    pub fn scheduler_idle_waits(&self) -> u64 {
        self.inner.scheduler.idle_waits()
    }

    /// Highest storage post-commit wake followed by a complete scheduler scan with no work left.
    #[doc(hidden)]
    pub fn scheduler_completed_post_commit_wake(&self) -> u64 {
        self.inner.scheduler.completed_post_commit_wake()
    }

    /// How many bounded maintenance segments the scheduler has started.
    pub fn scheduler_segments_started(&self) -> u64 {
        self.inner.scheduler.segments_started()
    }

    /// Number of successful post-commit DDL wake publications on this backend.
    pub fn post_commit_wake_count(&self) -> u64 {
        self.inner.storage.post_commit_wake_count()
    }

    /// Passive, read-only snapshot of the one shared write gate's grant activity (Slice 20.1,
    /// ADR-025): total and per-class grant counts plus each class's most-recent grant sequence.
    /// Diagnostic introspection for deterministic fairness tests; it neither exposes nor can acquire
    /// the crate-private write gate.
    pub fn write_gate_turns(&self) -> WriteGateTurns {
        self.inner.storage.write_gate_turns()
    }

    /// Passive, read-only snapshot of the one shared write gate's current queue composition (Slice
    /// 20.1): queued foreground count and whether the reserved maintenance slot is queued. Diagnostic
    /// introspection for deterministic fairness tests; it neither exposes nor can acquire the gate.
    pub fn write_gate_waiters(&self) -> WriteGateWaiters {
        self.inner.storage.write_gate_waiters()
    }

    /// Nudge the scheduler to rescan now.
    pub fn wake(&self) {
        self.inner.scheduler.wake();
    }

    /// Request scheduler shutdown without blocking.
    pub fn begin_shutdown(&self) {
        self.inner.scheduler.begin_shutdown();
    }

    /// Join the scheduler worker, reporting a worker panic.
    pub fn join(&self) -> Result<()> {
        self.inner.scheduler.join().map_err(Error::from)
    }

    /// Close this database, releasing its path for another open in this process. It needs the
    /// only facade handle.
    ///
    /// While another exists (a clone or a [`ReadTxn`], including the one a stream owns) the close
    /// is refused as [`DatabaseCloseError::Held`] and nothing is stopped. The counts it carries are
    /// read after the refusal is decided: another thread may have dropped a handle or a read by
    /// then, so either can be lower than what refused the close, down to zero.
    ///
    /// Otherwise the index scheduler is stopped and joined, and then the storage database closes
    /// under `limits`, as
    /// [`grax_storage::Database::close_with`](grax_storage::Database::close_with) describes. The
    /// join waits for maintenance the scheduler has already started, which may still commit; it
    /// has no time limit and `limits` does not cover it.
    ///
    /// A panic of the scheduler's worker is not reported here. To see it, call
    /// [`Database::begin_shutdown`], then [`Database::join`], keep its result, and then close.
    /// `join` alone waits without end for a healthy worker, which nothing has asked to stop. A
    /// close that is then refused as `Held` leaves the scheduler stopped.
    ///
    /// The elapsed time of the [`CloseReport`], and of a storage refusal, measures the storage
    /// phase only, not the join. Destroying the storage handle is part of that phase and may take
    /// it past the limit.
    ///
    /// A storage refusal is [`DatabaseCloseError::Storage`] and gives the storage handle back.
    /// The scheduler stays stopped. Close that handle again, or build a new facade over it with
    /// [`Database::from_storage`], which shares the same serving claim. A storage failure at a close
    /// step can leave the handle refusing every write until a new open (see
    /// [`grax_storage::Database::write_refusal`]); dropping it frees the path.
    pub fn close_with(
        self,
        limits: CloseLimits,
    ) -> std::result::Result<CloseReport, DatabaseCloseError> {
        match Arc::try_unwrap(self.inner) {
            Ok(FacadeInner {
                scheduler,
                storage,
                service_claim: _,
            }) => {
                #[cfg(test)]
                tests::report_about_to_settle();
                // Dropping the scheduler joins it and releases its share of the storage database.
                drop(scheduler);
                storage
                    .close_with(limits)
                    .map_err(DatabaseCloseError::Storage)
            }
            Err(inner) => {
                let facade_holders = Arc::strong_count(&inner).saturating_sub(1);
                let open_reads = inner.storage.open_read_txn_count();
                Err(DatabaseCloseError::Held {
                    database: Database { inner },
                    facade_holders,
                    open_reads,
                })
            }
        }
    }

    /// Register a property index and publish the post-commit scheduler wake.
    pub fn create_index(&self, label: LabelId, prop: PropKeyId) -> Result<IndexJobId> {
        Ok(self.inner.storage.create_index(label, prop)?)
    }

    /// Drop a property index and publish the post-commit scheduler wake.
    pub fn drop_index(&self, label: LabelId, prop: PropKeyId) -> Result<IndexJobId> {
        Ok(self.inner.storage.drop_index(label, prop)?)
    }
}

/// Why [`Database::close_with`] did not close. Each variant gives a handle back. After a storage
/// failure at a close step, the handle of [`DatabaseCloseError::Storage`] can refuse every write
/// until a new open; ask its `write_refusal`. Dropping it frees the path.
#[derive(thiserror::Error)]
#[non_exhaustive]
pub enum DatabaseCloseError {
    /// Another facade handle exists: a clone or a [`ReadTxn`], including the one a stream owns.
    /// Nothing was stopped.
    #[error(
        "close refused: the facade was shared ({facade_holders} other handles and {open_reads} open \
         reads observed)"
    )]
    Held {
        /// The facade, as it was before the call.
        database: Database,
        /// How many facade handles other than `database` were seen.
        facade_holders: usize,
        /// How many reads were seen open.
        open_reads: u64,
    },
    /// The scheduler was stopped and storage then did not close. The error carries the storage
    /// handle, and the path is still held.
    #[error(transparent)]
    Storage(CloseError),
}

impl std::fmt::Debug for DatabaseCloseError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Held {
                facade_holders,
                open_reads,
                ..
            } => f
                .debug_struct("Held")
                .field("facade_holders", facade_holders)
                .field("open_reads", open_reads)
                .finish_non_exhaustive(),
            Self::Storage(error) => f.debug_tuple("Storage").field(error).finish(),
        }
    }
}

/// An auto-commit session over a [`Database`]. Each [`Session::run`] is one statement in its own
/// transaction.
pub struct Session<'db> {
    db: &'db Database,
    /// An optional caller-supplied correlation id (Phase 5 Slice 16a). Owned as `Option<Arc<str>>`
    /// so it can be borrowed (`.as_deref()`) into the query-log leaf and, on the streaming path,
    /// owned onward by the producer across the thread boundary. `None` for a plain
    /// [`Database::session`]; set via [`Session::with_correlation_id`].
    correlation_id: Option<Arc<str>>,
}

impl<'db> Session<'db> {
    /// Attach a caller-supplied correlation id to this session (Phase 5 Slice 16a;
    /// embedders who want access↔query joinability may carry the
    /// same id an HTTP/gRPC handler would generate). It is recorded as the raw `request_id` event
    /// field on every query-log line produced by a [`Session::run`]/[`Session::stream`] on the
    /// returned session — never a span field, never a rendered `Option`. Consuming builder.
    pub fn with_correlation_id(self, id: impl Into<Arc<str>>) -> Session<'db> {
        Session {
            db: self.db,
            correlation_id: Some(id.into()),
        }
    }

    /// Run one statement in auto-commit and return its full result set. `params` supplies any
    /// `$name` the statement references (build it with [`params!`](crate::params)).
    ///
    /// A **read** query drives the read pipeline against a single fresh snapshot. A **write** query
    /// (`CREATE`/`SET`/`REMOVE`/`DELETE`) drives the write pipeline through a fresh `WriteTxn` that
    /// commits on success and rolls back on any error (so a partial, non-poisoning mutation is never
    /// durably persisted). Index DDL (`CREATE`/`DROP INDEX`) is auto-commit-only but still surfaces
    /// a clean `Error` here — its dedicated auto-commit path lands in slice 5.2b; never a panic.
    ///
    /// An `EXPLAIN`/`PROFILE` prefix returns before execution through this method's row-only
    /// boundary (Phase 6 Slice 6a); use [`Session::run_statement_controlled`] for an outcome that
    /// preserves either modifier instead.
    pub fn run(&self, src: &str, params: HashMap<String, Value>) -> Result<CollectedResultSet> {
        let parsed = parse_statement(src)?;
        if parsed.modifier.is_some() {
            return Err(explain_profile_unsupported_session());
        }
        let request_id = self.correlation_id.as_deref();
        if is_write_statement(&parsed) {
            run_write_autocommit(self.db, src, &parsed, &params, request_id)
        } else {
            // Read queries produce rows; DDL takes the read pipeline's typed error path. Neither
            // branch mutates or panics here.
            run_read(self.db, src, &parsed, &params, request_id)
        }
    }

    /// [`Session::run`] plus an opt-in, caller-supplied [`CancellationToken`]/[`Deadline`] (Phase 6
    /// Slice 2c). A read drives through the same cancel-aware primitive that lets a caller stop a
    /// long-running query before normal completion, release its resources, and observe exactly the
    /// typed cancellation error a fired token or expired deadline produces. A classified write now
    /// routes through the existing cancellation-aware auto-commit write drive: a cancellation
    /// observed before durable commit aborts the drive and rolls back (`Err`, no durable mutation);
    /// one observed only after commit has entered its non-interruptible phase cannot retract that
    /// outcome (`Ok`, the write is durable) — the storage pre-commit check
    /// ([`grax_storage::WriteTxn::commit_with_entry`]) is checked exactly once, before this drive's
    /// commit-entry hook ever runs. Same parse-once classification and `EXPLAIN`/`PROFILE` rejection
    /// as [`Session::run`].
    pub fn run_controlled(
        &self,
        src: &str,
        params: HashMap<String, Value>,
        cancel: &CancellationToken,
        deadline: Option<Deadline>,
    ) -> Result<CollectedResultSet> {
        self.run_controlled_with_entry(src, params, cancel, deadline, || {})
    }

    /// [`Session::run_controlled`] plus a commit-entry callback (Phase 5 Slice 20.3-Q19's hook,
    /// threaded through here for this sub-slice's own test seam — production always calls this via
    /// [`Session::run_controlled`] with a no-op closure). Module-private: only this file's own
    /// tests call it directly with a real closure, mirroring how [`drive_write_autocommit`]/
    /// [`drive_write_autocommit_with_entry`] already split the identical concern one layer down —
    /// no thread-local or other global mutable test state.
    fn run_controlled_with_entry(
        &self,
        src: &str,
        params: HashMap<String, Value>,
        cancel: &CancellationToken,
        deadline: Option<Deadline>,
        on_commit_entry: impl FnOnce(),
    ) -> Result<CollectedResultSet> {
        let parsed = parse_statement(src)?;
        if parsed.modifier.is_some() {
            return Err(explain_profile_unsupported_session());
        }
        let request_id = self.correlation_id.as_deref();
        if is_write_statement(&parsed) {
            run_write_autocommit_controlled_with_entry(
                self.db,
                src,
                &parsed,
                &params,
                cancel,
                deadline,
                request_id,
                on_commit_entry,
            )
            .map(|(result, _diagnostics)| result)
        } else {
            run_read_controlled(self.db, src, &parsed, &params, request_id, cancel, deadline)
        }
    }

    /// [`Session::run_controlled`] plus an outcome-aware, diagnostics-aware return shape:
    /// [`grax_core::StatementSuccess`] pairs a `grax_core::StatementOutcome` -- distinguishing
    /// `Rows` (a read) from `Write` (an ordinary auto-commit write) from `Ddl` (a durable index-job
    /// registration -- Phase 6 Slice 4d) from `Plan` (an `EXPLAIN`/`PROFILE` result -- Phase 6
    /// Slice 6a Story 2), rather than collapsing everything into one tabular [`CollectedResultSet`]
    /// -- with the engine's orthogonal success-diagnostic collection (Core-P6B R05). Every
    /// `None`-modifier arm computes its outcome exactly as the legacy
    /// [`Session::run_statement_controlled`] wrapper's own `None` arm always did (this method *is*
    /// that wrapper's original body, relocated here and widened to also carry diagnostics): the
    /// `Read`/`Write` arms call the exact same controlled execution helpers `run_controlled` already
    /// uses (`run_read_controlled`/
    /// `run_write_autocommit_controlled_with_entry`); the `Ddl` arm
    /// (Phase 6 Slice 4d Story 3) dispatches and executes through the shared
    /// `grax_query::dispatch_parsed_statement_controlled`/`execute_dispatched_statement` pipeline,
    /// as `grax-server`'s writer lane does: it waits for the write lane, held also by a run of
    /// maintenance, and `cancel` or `deadline` can refuse it until its commit begins, and nothing is
    /// then stored.
    ///
    /// `EXPLAIN`/`PROFILE` (Phase 6 Slice 6a Story 2) are handled per-class rather than as a single
    /// blanket pre-check, because [`grax_query::ParsedStatement::class`] forces `Read` for **every**
    /// `EXPLAIN` regardless of what it wraps (even `EXPLAIN CREATE INDEX`), so a `Write`/`Ddl` arm
    /// can never observe `Some(StatementModifier::Explain)` -- that combination is unreachable by
    /// the classifier's own contract, not merely by convention (its `Write` arm below asserts this
    /// with `unreachable!` rather than a silent wildcard, matching this method's existing
    /// exhaustive-match discipline). `EXPLAIN` never executes (it plans over a fresh read
    /// snapshot, of index DDL too). `PROFILE` over a `Read`/`Write` statement threads
    /// `cancel`/`deadline` through Story 1's new controlled profile adapters exactly like the
    /// `None`-modifier arms do; a `PROFILE`-wrapped DDL returns `Error::ProfileFailed` with no
    /// snapshot or transaction ever opened
    /// (`profile_on_ddl_is_failed`, ADR-064) -- deferred to the `WriteTxn` plan-outcome boundary
    /// story for its own `:begin`-scoped half; this method's own idle half is AC6's only
    /// prerequisite here, not its completing owner.
    ///
    /// `Session::run`/`Session::run_controlled`/`Session::stream` are not touched by this method's
    /// EXPLAIN/PROFILE addition: they take their fixed row-only error path for any modifier by
    /// design (Story 1's own characterization test). [`WriteTxn::run`]/[`WriteTxn::run_controlled`]
    /// take the same path — their own outcome-capable
    /// counterpart is [`WriteTxn::run_statement_controlled`] (Phase 6 Slice 6a Story 7), which is
    /// this method's explicit-transaction sibling: same three modifier arms, but a `PROFILE` there
    /// drives against the caller's already-open transaction and commits nothing on its own, whereas
    /// this method's `Write`+`PROFILE` arm owns and commits a fresh auto-commit write.
    /// `ReadTxn`/streaming paths return before any modifier reaches the query engine,
    /// all, and gain no outcome-capable boundary in this release.
    pub fn run_statement_controlled_with_diagnostics(
        &self,
        src: &str,
        params: HashMap<String, Value>,
        cancel: &CancellationToken,
        deadline: Option<Deadline>,
    ) -> Result<grax_core::StatementSuccess> {
        let parsed = parse_statement(src)?;
        let request_id = self.correlation_id.as_deref();
        match parsed.class() {
            StatementClass::Read => match parsed.modifier {
                None => {
                    let result = run_read_controlled(
                        self.db, src, &parsed, &params, request_id, cancel, deadline,
                    )?;
                    Ok(grax_core::StatementSuccess {
                        outcome: grax_query::result_set_into_rows_outcome(result),
                        diagnostics: Vec::new(),
                    })
                }
                Some(StatementModifier::Explain) => {
                    let snapshot = self.db.storage().snapshot_read()?;
                    let prepared = prepare_statement_with_values(&parsed, &snapshot, &params)?;
                    Ok(grax_core::StatementSuccess {
                        outcome: render_plan_logged(
                            src,
                            &prepared.physical,
                            &params,
                            QueryLogCtx::with_request_id(request_id),
                        ),
                        diagnostics: prepared.diagnostics,
                    })
                }
                Some(StatementModifier::Profile) => {
                    let snapshot = self.db.storage().snapshot_read()?;
                    let prepared = prepare_statement_with_values(&parsed, &snapshot, &params)?;
                    let diagnostics = prepared.diagnostics.clone();
                    let topo = TopologyImpl::store(snapshot);
                    let catalog = RefCatalog::new(topo.read());
                    let outcome = execute_profile_logged_controlled_product::<
                        _,
                        _,
                        grax_storage::LocalRead<'_>,
                    >(
                        src,
                        &prepared.physical,
                        &prepared.scopes,
                        topo.read(),
                        &topo,
                        &catalog,
                        None,
                        None,
                        &params,
                        self.db.storage().database_id(),
                        self.db.governor(),
                        default_caps_for(&prepared.physical),
                        QueryLogCtx::with_request_id(request_id),
                        Some(cancel),
                        deadline,
                    );
                    profile_outcome_into_result(outcome).map(|outcome| {
                        grax_core::StatementSuccess {
                            outcome,
                            diagnostics,
                        }
                    })
                }
            },
            StatementClass::Write => match parsed.modifier {
                None => {
                    let (result, diagnostics) = run_write_autocommit_controlled_with_entry(
                        self.db,
                        src,
                        &parsed,
                        &params,
                        cancel,
                        deadline,
                        request_id,
                        || {},
                    )?;
                    Ok(grax_core::StatementSuccess {
                        outcome: grax_query::result_set_into_write_outcome(result),
                        diagnostics,
                    })
                }
                Some(StatementModifier::Profile) => {
                    let write = self.db.storage().begin_write_controlled(cancel, deadline)?;
                    let prepared = prepare_write_statement_with_values(&parsed, &write, &params)?;
                    let diagnostics = prepared.diagnostics.clone();
                    let outcome = execute_profile_and_commit_logged_controlled(
                        src,
                        &prepared.physical,
                        &prepared.scopes,
                        write,
                        &params,
                        self.db.storage().database_id(),
                        self.db.governor(),
                        default_caps_for(&prepared.physical),
                        QueryLogCtx::with_request_id(request_id),
                        Some(cancel),
                        deadline,
                    );
                    profile_outcome_into_result(outcome).map(|outcome| {
                        grax_core::StatementSuccess {
                            outcome,
                            diagnostics,
                        }
                    })
                }
                Some(StatementModifier::Explain) => unreachable!(
                    "ParsedStatement::class() forces Read for every EXPLAIN, so an \
                     EXPLAIN-modified statement can never classify as Write"
                ),
            },
            StatementClass::Ddl => match parsed.modifier {
                None => {
                    // The dispatch's `Parse` failure is structurally unreachable
                    // here: it is only ever produced by re-parsing raw source
                    // (`dispatch_statement`), and this call passes an already-parsed
                    // `ParsedStatement`. All three arms are still matched exhaustively rather
                    // than wildcarded, since `DispatchError` carries no such guarantee in its own
                    // type.
                    let dispatched = dispatch_parsed_statement_controlled(
                        self.db.storage(),
                        parsed,
                        cancel,
                        deadline,
                    )
                    .map_err(|e| match e {
                        DispatchError::Parse(e) => Error::Parse(e),
                        DispatchError::Storage(e) => Error::Storage(e),
                        DispatchError::Prepare(e) => Error::Prepare(e),
                    })?;
                    let diagnostics = dispatched.diagnostics().to_vec();
                    let caps = dispatched.default_caps();
                    execute_dispatched_statement(
                        src,
                        dispatched,
                        &params,
                        self.db.governor(),
                        caps,
                        QueryLogCtx::with_request_id(request_id),
                    )
                    .map(|outcome| grax_core::StatementSuccess {
                        outcome,
                        diagnostics,
                    })
                    .map_err(|failure| Error::DdlFailed(failure.code))
                }
                Some(StatementModifier::Explain) => unreachable!(
                    "ParsedStatement::class() forces Read for every EXPLAIN -- including \
                     `EXPLAIN CREATE INDEX`, which therefore reaches the Read + Explain arm above, \
                     never this one. Asserted rather than implemented (Phase 6 Slice 6a Pass P7, \
                     holistic-review finding 4), matching the Write + Explain arm's own \
                     `unreachable!` and this method's doc comment, which already stated the \
                     combination was unreachable while an earlier revision nonetheless carried a \
                     full snapshot/prepare/render body here. The existing \
                     `run_statement_controlled_explain_over_write_and_ddl_never_mutates` and \
                     `idle_explain_of_index_ddl_leaves_the_index_list_unchanged` tests are the \
                     control: were this arm reachable, they would panic here instead of passing."
                ),
                Some(StatementModifier::Profile) => {
                    // The `profile_on_ddl_is_failed` path (ADR-064): DDL has no
                    // profiled operator tree, so this opens no snapshot and no transaction and
                    // registers no job. Reuses the exact `ErrorCode` `grax-query`'s own
                    // query-error-to-code mapping already assigns this case, so it classifies
                    // identically to `grax-server` for the same statement shape. Not logged,
                    // matching every other modifier error's existing (pre-6a)
                    // behavior of never reaching a `log_query` call. AC6's active-transaction
                    // half is the `WriteTxn` plan-outcome boundary story's job, not this one's.
                    Err(Error::ProfileFailed(grax_core::StatementFailure::new(
                        grax_core::ErrorCode::UnsupportedStatement,
                    )))
                }
            },
        }
    }

    /// Thin projection of [`Session::run_statement_controlled_with_diagnostics`] (Core-P6B R05) for
    /// every caller that does not need diagnostics -- identical behavior to before that method
    /// existed, since this delegates to the exact same implementation and discards only the
    /// orthogonal diagnostics collection.
    pub fn run_statement_controlled(
        &self,
        src: &str,
        params: HashMap<String, Value>,
        cancel: &CancellationToken,
        deadline: Option<Deadline>,
    ) -> Result<grax_core::StatementOutcome> {
        self.run_statement_controlled_with_diagnostics(src, params, cancel, deadline)
            .map(|success| success.outcome)
    }

    /// Stream one **read** statement in auto-commit, returning a channel-backed
    /// [`ResultSet`](crate::ResultSet) the caller drains batch-by-batch (Phase 5 Slice 08c). A fresh
    /// read snapshot is opened and moved onto a bounded producer thread; the whole statement runs
    /// against that one point-in-time (no plan/execute skew). On the successful/idle path the snapshot
    /// lease is held for the stream's life and released on
    /// [`ResultSet::close`](crate::ResultSet::close)/drop; on a terminal execution error (or a
    /// producer panic) the producer self-exits and the lease releases early, so
    /// [`StorageDatabase::open_read_txn_count`](grax_storage::Database::open_read_txn_count) is the
    /// authoritative lease state.
    ///
    /// Parse-once, read-only. An `EXPLAIN`/`PROFILE` prefix takes [`Session::run`]'s error path —
    /// this method stays row-only by design; use [`Session::run_statement_controlled`] for the
    /// equivalent statement instead of streaming. **Streaming is over a read snapshot with no
    /// writer**, so a write statement
    /// (`CREATE`/`SET`/`REMOVE`/`DELETE`) returns [`Error::WriteInReadTxn`], while index DDL
    /// (`CREATE`/`DROP INDEX`) returns [`Error::DdlInReadTxn`] (BINDING #11). This is an *intentional*
    /// divergence from [`Session::run`], which routes DDL through the read pipeline to a clean
    /// `Unsupported`: the streaming path is snapshot-read-only by construction (the 08b producer
    /// compiles with `write: None`), so it uses the same code-carrying admission gate [`ReadTxn::run`]
    /// uses rather than the auto-commit routing `run` has. A compile/bind error surfaces synchronously
    /// from this call (parity with `run`), because it blocks on the producer's first message.
    pub fn stream(&self, src: &str, params: HashMap<String, Value>) -> Result<ResultSet> {
        let parsed = parse_statement(src)?;
        if parsed.modifier.is_some() {
            return Err(explain_profile_unsupported_session());
        }
        if is_write_statement(&parsed) {
            return Err(Error::WriteInReadTxn);
        }
        if matches!(
            parsed.statement,
            Statement::CreateIndex(_) | Statement::DropIndex(_)
        ) {
            return Err(Error::DdlInReadTxn);
        }
        // Open the counted read snapshot only after the statement passes the admission gates, so a
        // rejected statement never leases one.
        let rtxn = self.db.begin_read()?;
        stream_on(rtxn, src, parsed, params, self.correlation_id.as_deref())
    }
}

/// An explicit, multi-statement read transaction over one held point-in-time snapshot (ADR-065).
/// Every [`ReadTxn::run`] reads the **same** snapshot, so repeated reads are internally consistent
/// and never observe a concurrent commit. `Send + 'static` — it owns its explicit snapshot product
/// in a product topology and a cheap `Arc` clone of the facade, so
/// it can move across threads / be held by a producer (Slice 08) and is genuinely
/// non-self-referential, not a lifetime workaround. The snapshot lease releases deterministically on
/// drop (observable via
/// [`StorageDatabase::open_read_txn_count`](grax_storage::Database::open_read_txn_count)).
pub struct ReadTxn {
    /// Owned `Arc` clone of the facade — keeps storage/governor/lineage reachable and makes the
    /// handle `'static` (borrows nothing).
    db: Database,
    /// Owns one explicit snapshot product. Reused by every read and producer transfer.
    topo: TopologyImpl<SnapshotRead>,
}

// `ReadTxn` must be `Send + 'static` for the Phase 5 producer-thread seam (Slice 08); assert it at
// compile time (mirroring the storage layer's own assertion). If this ever regresses (e.g. a
// borrowed field creeps in), the crate fails to compile rather than silently losing the guarantee.
const _: fn() = || {
    fn assert_send_static<T: Send + 'static>() {}
    assert_send_static::<ReadTxn>();
};

impl ReadTxn {
    /// Borrow a catalog tied to this transaction's already-held snapshot.
    ///
    /// This opens no snapshot and is intended for consumers that must resolve ids before moving
    /// owned result data across the transaction boundary.
    pub fn catalog(&self) -> RefCatalog<'_, SnapshotRead> {
        RefCatalog::new(self.topo.read())
    }

    /// Run one read statement against this transaction's held snapshot and return its full result
    /// set. Because the snapshot is held, repeated `run` calls are internally consistent (they never
    /// observe a concurrent commit). Takes `&self` — reads do not mutate the held snapshot.
    ///
    /// A write statement (`CREATE`/`SET`/`REMOVE`/`DELETE`) or index DDL (`CREATE`/`DROP INDEX`) is
    /// returned up front with a clear, code-carrying [`Error::WriteInReadTxn`] /
    /// [`Error::DdlInReadTxn`] (no mutation, no panic): a read transaction holds no writer, and DDL
    /// is auto-commit-only (ADR-029). This is an admission
    /// gate, not a second execution path — a legitimate read then takes the *same* sink-backed path
    /// [`Session::run`]'s reads take (via the shared `run_read_on` recipe), against the held
    /// snapshot instead of a fresh one. An `EXPLAIN`/`PROFILE` prefix returns before execution: no plan-capable
    /// boundary exists on `ReadTxn` in this release; use [`Session::run_statement_controlled`] for
    /// the equivalent statement in auto-commit mode. None of these rejections disturb the held
    /// snapshot, so the `ReadTxn` stays usable.
    pub fn run(&self, src: &str, params: HashMap<String, Value>) -> Result<CollectedResultSet> {
        let parsed = parse_statement(src)?;
        if parsed.modifier.is_some() {
            return Err(explain_profile_unsupported_read_txn());
        }
        // Up-front admission gate (modeled on the EXPLAIN/PROFILE check): a read transaction has no
        // writer, so writes and DDL return before any bind/plan work — not a parallel path.
        if is_write_statement(&parsed) {
            return Err(Error::WriteInReadTxn);
        }
        if matches!(
            parsed.statement,
            Statement::CreateIndex(_) | Statement::DropIndex(_)
        ) {
            return Err(Error::DdlInReadTxn);
        }
        // ReadTxn is out of the Session/WriteTxn correlation-carrier scope (Phase 5 Slice 16a): no
        // caller-supplied id, so the query-log line's `request_id` is empty.
        run_read_on(
            &self.db, &self.topo, src, &parsed, &params, None, None, None,
        )
    }

    /// Stream one **read** statement over this transaction's held snapshot, returning a channel-backed
    /// [`ResultSet`](crate::ResultSet) the caller drains batch-by-batch (Phase 5 Slice 08c).
    ///
    /// **Consumes `self`** (unlike [`ReadTxn::run`], which takes `&self`): the producer thread must
    /// OWN the held snapshot to move its lease onto a `'static` thread — a borrow could not, and
    /// opening a second snapshot or forging a self-reference is forbidden. So streaming hands this
    /// transaction's snapshot to the producer and reuses it (no extra lease). On the successful/idle
    /// path that lease is held for the stream's life and released on
    /// [`ResultSet::close`](crate::ResultSet::close)/drop; on a terminal execution error (or a
    /// producer panic) the producer self-exits and the lease releases early, so
    /// [`StorageDatabase::open_read_txn_count`](grax_storage::Database::open_read_txn_count) is the
    /// authoritative lease state.
    ///
    /// Parse-once, read-only, with the same admission gates and intentional DDL/write error path as
    /// [`Session::stream`] (BINDING #11): `EXPLAIN`/`PROFILE` (no plan-capable boundary exists on
    /// `ReadTxn` in this release), writes ([`Error::WriteInReadTxn`]), and index DDL
    /// ([`Error::DdlInReadTxn`]) return immediately. Because `self` is consumed, such a
    /// statement drops this `ReadTxn` (its snapshot lease releases) — the transaction is spent by the
    /// `stream` attempt whether or not it was admitted.
    pub fn stream(self, src: &str, params: HashMap<String, Value>) -> Result<ResultSet> {
        let parsed = parse_statement(src)?;
        if parsed.modifier.is_some() {
            return Err(explain_profile_unsupported_read_txn());
        }
        if is_write_statement(&parsed) {
            return Err(Error::WriteInReadTxn);
        }
        if matches!(
            parsed.statement,
            Statement::CreateIndex(_) | Statement::DropIndex(_)
        ) {
            return Err(Error::DdlInReadTxn);
        }
        // ReadTxn is out of the Session/WriteTxn correlation-carrier scope (Phase 5 Slice 16a).
        stream_on(self, src, parsed, params, None)
    }

    /// The held snapshot's topology, for the fluent P2 API (Phase 5 Slice 07c, [`crate::fluent`]).
    /// `pub(crate)`: `ReadTxn`'s fields are `db`-module-private, so the sibling `fluent` module
    /// seeds a [`grax_traverse::Plan`] against the transaction's topology through this accessor. The
    /// returned borrow keeps the exact selected snapshot product tied to the transaction owner.
    pub(crate) fn topo(&self) -> &TopologyImpl<SnapshotRead> {
        &self.topo
    }

    /// The exact snapshot product the facade transaction owns.
    pub(crate) fn read(&self) -> &SnapshotRead {
        self.topo.read()
    }

    /// This read transaction's owning facade [`Database`] (for `database_id()`/`governor()` when the
    /// fluent path drives through [`grax_query::drive_plan_into_sink`]). `pub(crate)` for the same
    /// module-privacy reason as [`ReadTxn::topo`].
    pub(crate) fn database(&self) -> &Database {
        &self.db
    }
}

/// The error for an `EXPLAIN`/`PROFILE` statement submitted through `Session::run`/
/// `run_controlled`/`stream`, which stay row-only by design (Phase 6 Slice 6a Story 2) and never
/// gain plan capability themselves. Points the caller at the sibling that does.
fn explain_profile_unsupported_session() -> Error {
    Error::Unsupported(
        "Session::run/run_controlled/stream returns Error::Unsupported for EXPLAIN/PROFILE and \
         stays row-only by design; use Session::run_statement_controlled, which returns \
         StatementOutcome::Plan (EXPLAIN plans without executing; PROFILE executes and reports \
         per-operator metrics, ADR-064)",
    )
}

/// The error for an `EXPLAIN`/`PROFILE` statement submitted through an explicit [`ReadTxn`], which
/// gains no plan-capable boundary of its own in Phase 6 Slice 6a. Points the caller at the
/// auto-commit boundary that does, for the equivalent statement.
fn explain_profile_unsupported_read_txn() -> Error {
    Error::Unsupported(
        "An explicit ReadTxn returns Error::Unsupported for EXPLAIN/PROFILE; use \
         Session::run_statement_controlled for the equivalent statement in auto-commit mode",
    )
}

/// The error for an `EXPLAIN`/`PROFILE` statement submitted through [`WriteTxn::run`]/
/// [`WriteTxn::run_controlled`], which stay row-only by design, mirroring
/// [`explain_profile_unsupported_session`]'s own permanent characterization of
/// [`Session::run`]/[`Session::run_controlled`]. [`WriteTxn::run_statement_controlled`] (Phase 6
/// Slice 6a, Story 7) is the real, outcome-capable alternative this message now names.
fn explain_profile_unsupported_write_txn() -> Error {
    Error::Unsupported(
        "WriteTxn::run/run_controlled returns Error::Unsupported for EXPLAIN/PROFILE and stays \
         row-only by design; use WriteTxn::run_statement_controlled, which returns \
         StatementOutcome::Plan (EXPLAIN plans without executing; PROFILE executes against this \
         transaction's own uncommitted view without auto-committing, ADR-064)",
    )
}

/// Whether a parsed statement carries any write clause (`CREATE`/`SET`/`REMOVE`/`DELETE`) in its
/// final part or any earlier `WITH`-segment. Index DDL is **not** a write clause (it is a distinct
/// `Statement` variant handled via the auto-commit DDL path), so it returns `false` here.
fn is_write_statement(parsed: &ParsedStatement) -> bool {
    match &parsed.statement {
        Statement::Query(q) => query_has_writes(q),
        Statement::CreateIndex(_) | Statement::DropIndex(_) => false,
    }
}

fn query_has_writes(q: &Query) -> bool {
    !q.writes.is_empty() || q.segments.iter().any(|s| !s.writes.is_empty())
}

/// The binder's per-segment variable→[`Slot`] scopes and carried-slot sets, parallel to the
/// physical plan's segments. Empty for a non-`Query` statement (e.g. DDL).
fn segment_scopes(
    bound: &BoundParsedStatement,
) -> (Vec<BTreeMap<String, Slot>>, Vec<BTreeSet<Slot>>) {
    match &bound.statement {
        BoundStatement::Query(q) => q
            .segments
            .iter()
            .map(|s| (s.scope.clone(), s.carried.clone()))
            .unzip(),
        _ => (Vec::new(), Vec::new()),
    }
}

/// Drive the read pipeline end-to-end (bind → logical → pushdown → seed/order → physical → execute)
/// against a **freshly opened** snapshot and return owned rows. This is the auto-commit read entry
/// (`Session::run`): it opens one point-in-time snapshot, wraps it in a topology, and hands off to
/// the shared [`run_read_on`] recipe — so it and the explicit [`ReadTxn::run`] (held snapshot) take
/// the *identical* bind→plan→sink execution path, differing only in where the snapshot comes from.
fn run_read(
    db: &Database,
    src: &str,
    parsed: &ParsedStatement,
    params: &HashMap<String, Value>,
    request_id: Option<&str>,
) -> Result<CollectedResultSet> {
    // Own one explicit snapshot in a product topology so every stage reads the same source.
    let topo = TopologyImpl::store(db.storage().snapshot_read()?);
    run_read_on(db, &topo, src, parsed, params, request_id, None, None)
}

/// [`run_read`] plus a caller-supplied [`CancellationToken`]/[`Deadline`] (Phase 6 Slice 2c), for
/// [`Session::run_controlled`]'s read arm. Structurally identical to `run_read` (same one-snapshot
/// opener), differing only in threading real controls into [`run_read_on`] instead of `None, None`.
fn run_read_controlled(
    db: &Database,
    src: &str,
    parsed: &ParsedStatement,
    params: &HashMap<String, Value>,
    request_id: Option<&str>,
    cancel: &CancellationToken,
    deadline: Option<Deadline>,
) -> Result<CollectedResultSet> {
    let topo = TopologyImpl::store(db.storage().snapshot_read()?);
    run_read_on(
        db,
        &topo,
        src,
        parsed,
        params,
        request_id,
        Some(cancel),
        deadline,
    )
}

/// Project a [`grax_query::ProfileOutcome`] into this facade's own success/failure boundary (Phase
/// 6 Slice 6a Story 2; ADR-064's partial-`PROFILE` rule) — the `grax`-side counterpart of
/// `grax-query::dispatch`'s private `profile_outcome_into_result`, which targets
/// `grax_core::StatementFailure` directly rather than this facade's own [`Error`]. `Complete`
/// carries the annotated plan forward as a success; `Partial` keeps its already-collected
/// annotated plan in [`Error::ProfileFailed`] via [`grax_core::StatementFailure::with_partial_plan`]
/// rather than discarding it; `Failed` never had a plan to report, so it uses the ordinary
/// [`grax_core::StatementFailure::new`].
fn profile_outcome_into_result(
    outcome: grax_query::ProfileOutcome,
) -> Result<grax_core::StatementOutcome> {
    match outcome {
        grax_query::ProfileOutcome::Complete { plan, .. } => {
            Ok(grax_core::StatementOutcome::Plan { plan: plan.into() })
        }
        grax_query::ProfileOutcome::Partial { plan, error } => Err(Error::ProfileFailed(
            grax_core::StatementFailure::with_partial_plan(error.code(), plan.into()),
        )),
        grax_query::ProfileOutcome::Failed(error) => Err(Error::ProfileFailed(
            grax_core::StatementFailure::new(error.code()),
        )),
    }
}

/// The shared read recipe: bind → logical → pushdown → seed/order → physical → execute over an
/// **already-built topology**, emitting one (redacted) query-log event (ADR-038) whether it
/// succeeds or fails. Every stage's error folds into [`Error`] via `?`. Both the auto-commit read
/// ([`run_read`], fresh per-call snapshot) and the explicit [`ReadTxn::run`] (one held snapshot
/// reused across runs) call this — one execution path, not two (directly analogous to
/// [`run_in_write_txn`] for the write side).
///
/// The whole statement runs against **one** read snapshot: `topo`'s view backs binding (through a
/// borrowing [`RefCatalog`](grax_storage::RefCatalog)), planning (graph stats + property-index
/// catalog), and execution (the topology's scan/seek/property-read snapshot **and** the execution
/// catalog, both reading that same view). Because name resolution and graph reads share one
/// point-in-time, a concurrent commit can never make binding and execution disagree about which
/// labels/properties exist (no plan/execute snapshot skew, ADR-065).
#[allow(clippy::too_many_arguments)]
fn run_read_on(
    db: &Database,
    topo: &TopologyImpl<SnapshotRead>,
    src: &str,
    parsed: &ParsedStatement,
    params: &HashMap<String, Value>,
    request_id: Option<&str>,
    cancel: Option<&CancellationToken>,
    deadline: Option<Deadline>,
) -> Result<CollectedResultSet> {
    let read = topo.read();
    // The eager facade historically exposes a bind failure directly as `Error::Bind`, unlike the
    // streaming producer's deliberate `Error::Prepare(PrepareError::Bind(_))` boundary. Preserve
    // that public error/source-span contract while using the canonical product preparation core.
    let prepared =
        prepare_statement_with_values(parsed, read, params).map_err(|error| match error {
            PrepareError::Bind(error) => Error::Bind(error),
            PrepareError::Storage(error) => Error::Storage(error),
        })?;
    let catalog = RefCatalog::new(read);
    let result = execute_logged_controlled_product(
        src,
        &prepared.physical,
        &prepared.scopes,
        read,
        topo,
        &catalog,
        params,
        db.storage().database_id(),
        db.governor(),
        default_caps_for(&prepared.physical),
        QueryLogCtx::with_request_id(request_id),
        cancel,
        deadline,
    )?;
    Ok(result)
}

/// The one shared bind→plan→physical assembly both write recipes flow through (ADR-065
/// read-your-own-writes). Binds through the selected transaction-local product with
/// **`bind_statement`**
/// (→ [`crate::Error::Bind`], never `prepare_statement`/[`crate::Error::Prepare`]), then plans against
/// the transaction's own local product so an earlier statement's uncommitted writes are visible.
/// Returns the per-segment scopes and the owned physical statement the executor drives, so a caller
/// may end its local borrow and move the write owner into its existing terminal afterward. Extracted
/// from `run_write_autocommit`/`run_in_write_txn` so there is exactly ONE such assembly (Phase 5
/// Slice 11a).
#[allow(clippy::type_complexity)]
fn assemble_write_plan(
    write: &grax_storage::WriteTxn<'_>,
    parsed: &ParsedStatement,
    src: &str,
    params: &HashMap<String, Value>,
) -> Result<(
    Vec<BTreeMap<String, Slot>>,
    PhysicalParsedStatement,
    Vec<grax_core::Diagnostic>,
)> {
    let unbound = || first_unbound_parameter(src, params);
    if let Some(name) =
        intern_names_matched_after_written(parsed, write, unbound).map_err(|error| match error {
            PrepareError::Bind(error) => Error::Bind(error),
            PrepareError::Storage(error) => Error::Storage(error),
        })?
    {
        return Err(Error::Exec(grax_query::ExecError::UnknownParameter(name)));
    }
    let local = write.local_read();
    let read = &local;
    let catalog = RefCatalog::new(read);
    let bound = bind_statement(parsed, &catalog)?;
    let diagnostics = bound.diagnostics.clone();
    let logical = lower_statement(&bound);
    let (scopes, carried) = segment_scopes(&bound);
    let pushed = push_down_filters(logical, &scopes);

    let stats = StoreGraphStats::new(read);
    let index = PropIndex::new(read);
    let seeded = select_seed_and_order(pushed, &carried, &stats, &catalog, &index)?;
    let physical = lower_physical(seeded, &index);
    Ok((scopes, physical, diagnostics))
}

/// Drive one **auto-commit write** statement to completion against an ALREADY-OPEN storage
/// [`grax_storage::WriteTxn`], consuming and committing it — the single shared write drive the in-process
/// auto-commit path and (later) the Phase 5 server writer lane both flow through (Phase 5 Slice 11a).
///
/// Runs the shared [`assemble_write_plan`] bind→plan assembly against `write`'s own view (so binding
/// reads the transaction's own uncommitted writes, ADR-065), then hands the already-open `write` to
/// [`execute_write_and_commit_logged`], which commits on `Ok`, rolls back on any `Err` (never
/// persisting a partial mutation), and emits exactly one query-log event. Returns the same collected
/// [`CollectedResultSet`] the in-process auto-commit path returns.
///
/// **Single transaction owner.** `write` must already be open — the caller holds the sole write-gate
/// permit — and this function takes it **by value**: it NEVER opens or reacquires the write gate (a
/// second acquire against a held permit self-deadlocks). It is the only place that commits/rolls this
/// transaction back.
///
/// **Opt-in cooperative control.** `cancel`/`deadline`, when `Some`, are threaded into the single
/// execute+commit drive and observed per-row by the write breakers (cancel takes precedence over
/// deadline). A cancelled/deadline-aborted drive returns `Err`, so the transaction rolls back and
/// nothing durable lands (Halloween-safe). When both are `None` the drive is byte-identical to the
/// pre-11a in-process auto-commit write.
#[allow(clippy::too_many_arguments)]
pub fn drive_write_autocommit(
    db: &Database,
    write: grax_storage::WriteTxn<'_>,
    src: &str,
    parsed: &ParsedStatement,
    params: &HashMap<String, Value>,
    cancel: Option<&CancellationToken>,
    deadline: Option<Deadline>,
    request_id: Option<&str>,
) -> Result<CollectedResultSet> {
    drive_write_autocommit_with(
        db,
        write,
        src,
        parsed,
        params,
        cancel,
        deadline,
        request_id,
        |_, _| (),
    )
    .map(|(result, ())| result)
}

/// [`drive_write_autocommit`] plus one owned value materialized from the live write catalog before
/// the transaction commits.
#[allow(clippy::too_many_arguments)]
pub fn drive_write_autocommit_with<R>(
    db: &Database,
    write: grax_storage::WriteTxn<'_>,
    src: &str,
    parsed: &ParsedStatement,
    params: &HashMap<String, Value>,
    cancel: Option<&CancellationToken>,
    deadline: Option<Deadline>,
    request_id: Option<&str>,
    map: impl FnOnce(&CollectedResultSet, &dyn grax_storage::Catalog) -> R,
) -> Result<(CollectedResultSet, R)> {
    // Plan through the exact local product, then end its lexical borrow before moving the one write
    // owner into the existing product-backed commit/rollback terminal below.
    let (scopes, physical, _diagnostics) = assemble_write_plan(&write, parsed, src, params)?;
    let result = execute_write_and_commit_logged_with(
        src,
        &physical,
        &scopes,
        write,
        params,
        db.storage().database_id(),
        db.governor(),
        default_caps_for(&physical),
        QueryLogCtx::with_request_id(request_id),
        cancel,
        deadline,
        map,
    )?;
    Ok(result)
}

/// Entry-aware counterpart of [`drive_write_autocommit_with`] (Phase 5 Slice 20.3-Q19): threads
/// `on_commit_entry` to `WriteTxn::commit_with_entry` through the canonical execute/logged path.
/// `drive_write_autocommit_with` is a no-op-callback wrapper over this function.
#[doc(hidden)]
#[allow(clippy::too_many_arguments)]
pub fn drive_write_autocommit_with_entry<R>(
    db: &Database,
    write: grax_storage::WriteTxn<'_>,
    src: &str,
    parsed: &ParsedStatement,
    params: &HashMap<String, Value>,
    cancel: Option<&CancellationToken>,
    deadline: Option<Deadline>,
    request_id: Option<&str>,
    map: impl FnOnce(&CollectedResultSet, &dyn grax_storage::Catalog) -> R,
    on_commit_entry: impl FnOnce(),
) -> Result<(CollectedResultSet, R)> {
    drive_write_autocommit_with_fallible_entry(
        db,
        write,
        src,
        parsed,
        params,
        cancel,
        deadline,
        request_id,
        map,
        || {
            on_commit_entry();
            Ok(())
        },
    )
}

/// [`drive_write_autocommit_with_entry`] whose commit-entry callback may **refuse** (S3a-c Story 8).
/// A refusal aborts before the durable commit — no mutation lands — and surfaces as the callback's
/// own `StorageError`. `drive_write_autocommit_with_entry` is an infallible-callback wrapper over
/// this function, so the two share one body and cannot drift.
#[doc(hidden)]
#[allow(clippy::too_many_arguments)]
pub fn drive_write_autocommit_with_fallible_entry<R>(
    db: &Database,
    write: grax_storage::WriteTxn<'_>,
    src: &str,
    parsed: &ParsedStatement,
    params: &HashMap<String, Value>,
    cancel: Option<&CancellationToken>,
    deadline: Option<Deadline>,
    request_id: Option<&str>,
    map: impl FnOnce(&CollectedResultSet, &dyn grax_storage::Catalog) -> R,
    on_commit_entry: impl FnOnce() -> std::result::Result<(), grax_storage::StorageError>,
) -> Result<(CollectedResultSet, R)> {
    let (scopes, physical, _diagnostics) = assemble_write_plan(&write, parsed, src, params)?;
    let result = execute_write_and_commit_logged_with_fallible_entry(
        src,
        &physical,
        &scopes,
        write,
        params,
        db.storage().database_id(),
        db.governor(),
        default_caps_for(&physical),
        QueryLogCtx::with_request_id(request_id),
        cancel,
        deadline,
        map,
        on_commit_entry,
    )?;
    Ok(result)
}

/// One coalesced write-batch member's statement drive.
/// Runs `parsed` against an ALREADY-OPEN `write` **by
/// reference** and makes **no commit/rollback decision** — unlike every other `drive_write_*`
/// function in this module, which each own a `WriteTxn` outright and always commit-on-`Ok`/
/// rollback-on-`Err` themselves. A batch's physical commit is a separate, later step shared by every
/// member (`grax-server`'s `process_batch` calls this once per member, classifies each result via
/// [`grax_storage::WriteTxn::mutation_progress`], then commits or rolls back the ONE shared `write`
/// itself, exactly once, only after every member has run) — so ownership of that decision cannot
/// live here.
///
/// Mirrors [`assemble_write_plan`] + the product-backed controlled logged write seam (the same two
/// steps every other `drive_write_*` function in this module composes), simply stopping short of
/// the commit call. It makes no query event: a run leaves its event in `log`, for the caller to
/// make once the shared transaction has ended.
///
/// **Not wrapped in `catch_unwind`.** Every other drive function in this module is caught by its
/// *caller* exactly once, immediately around itself (`grax-server`'s `process_job`/`process_batch`
/// own the `ExecutionUnitPanicGuard`/`catch_unwind` machinery — private to that crate). For a batch
/// specifically, the caller must be the one to catch each member's own call, because only the
/// caller knows whether other members already share the same `write` and must be rolled back
/// rather than have their own panic guard/log emitted redundantly.
#[allow(clippy::too_many_arguments)]
pub fn drive_write_batch_member(
    db: &Database,
    write: &grax_storage::WriteTxn<'_>,
    src: &str,
    parsed: &ParsedStatement,
    params: &HashMap<String, Value>,
    cancel: Option<&CancellationToken>,
    deadline: Option<Deadline>,
    log: &mut Option<PendingQueryLog>,
) -> Result<CollectedResultSet> {
    let (scopes, physical, _diagnostics) = assemble_write_plan(write, parsed, src, params)?;
    let local = write.local_read();
    let topo = TopologyImpl::store(local);
    let catalog = RefCatalog::new(topo.read());
    let start = Instant::now();
    let result = execute_write_product(
        &physical,
        &scopes,
        topo.read(),
        &topo,
        &catalog,
        topo.read(),
        write,
        params,
        db.storage().database_id(),
        db.governor(),
        default_caps_for(&physical),
        cancel,
        deadline,
    );
    let outcome = result.as_ref().map(|rs| rs.rows.len() as u64);
    *log = Some(PendingQueryLog::new(physical, start.elapsed(), outcome));
    Ok(result?)
}

/// Drive one **auto-commit write** statement. The `WriteTxn` is opened **first**, so binding and
/// planning both read through the transaction's own view (ADR-065): a concurrent commit between
/// parse and execution can no longer make binding classify a name as unknown while the execution
/// snapshot already has it. Converged onto [`drive_write_autocommit`] (Phase 5 Slice 11a): it opens
/// the write gate here and hands the open transaction to the one shared drive, attaching neither a
/// cancel token nor a deadline (opt-in — in-process `Session::run` never interrupts a write).
fn run_write_autocommit(
    db: &Database,
    src: &str,
    parsed: &ParsedStatement,
    params: &HashMap<String, Value>,
    request_id: Option<&str>,
) -> Result<CollectedResultSet> {
    let write = db.storage().begin_write()?;
    drive_write_autocommit(db, write, src, parsed, params, None, None, request_id)
}

/// [`run_write_autocommit`] plus a caller-supplied [`CancellationToken`]/[`Deadline`] and commit-
/// entry hook (Phase 6 Slice 2c), for [`Session::run_controlled_with_entry`]. Opens the write
/// transaction through [`grax_storage::Database::begin_write_controlled`] (cancel-aware while
/// waiting for the shared write lane), then mirrors [`drive_write_autocommit_with_entry`]'s own
/// two-step assemble/commit body directly (see the Core-P6B R05 note below for why it mirrors
/// rather than calls that function) — the identical assembly/commit machinery
/// [`run_write_autocommit`] uses, differing only in a real (not `None`) token/deadline and a real
/// (not no-op) commit-entry hook.
///
/// **Core-P6B R05:** returns the diagnostics `assemble_write_plan` produced alongside the result,
/// so its caller can surface them. It inlines `drive_write_autocommit_with_entry`'s own two-step
/// body (assemble, then execute+commit) rather than calling it, because that function's own public/
/// `grax-server`-shared signature has no room for a diagnostics element and must not change.
#[allow(clippy::too_many_arguments)]
fn run_write_autocommit_controlled_with_entry(
    db: &Database,
    src: &str,
    parsed: &ParsedStatement,
    params: &HashMap<String, Value>,
    cancel: &CancellationToken,
    deadline: Option<Deadline>,
    request_id: Option<&str>,
    on_commit_entry: impl FnOnce(),
) -> Result<(CollectedResultSet, Vec<grax_core::Diagnostic>)> {
    let write = db.storage().begin_write_controlled(cancel, deadline)?;
    let (scopes, physical, diagnostics) = assemble_write_plan(&write, parsed, src, params)?;
    let (result, ()) = execute_write_and_commit_logged_with_entry(
        src,
        &physical,
        &scopes,
        write,
        params,
        db.storage().database_id(),
        db.governor(),
        default_caps_for(&physical),
        QueryLogCtx::with_request_id(request_id),
        Some(cancel),
        deadline,
        |_, _| (),
        on_commit_entry,
    )?;
    Ok((result, diagnostics))
}

/// An explicit, multi-statement write transaction (ADR-065). Statements run through [`WriteTxn::run`]
/// observe this transaction's own uncommitted writes (read-your-own-writes) and each mutate eagerly
/// (match frontier buffered before mutation — Halloween-safe). Nothing is durable until
/// [`WriteTxn::commit`]; dropping or [`WriteTxn::rollback`] aborts. Per the executor contract, once
/// **any** `run` *executes* and errors, the transaction is **rollback-only** — a further `run` and
/// `commit` both refuse with [`Error::RollbackOnly`], so a partial mutation can never be committed.
pub struct WriteTxn<'db> {
    db: &'db Database,
    inner: Option<grax_storage::WriteTxn<'db>>,
    failed: bool,
    /// An optional caller-supplied correlation id (Phase 5 Slice 16a). Recorded as the raw
    /// `request_id` query-log field on every [`WriteTxn::run`] against this transaction; `None` for a
    /// plain [`Database::begin_write`]. Set via [`WriteTxn::with_correlation_id`].
    correlation_id: Option<Arc<str>>,
}

impl<'db> WriteTxn<'db> {
    /// Borrow the live underlying storage transaction. Every other method already reaches this
    /// exact `.expect()` inline (see `run`); pulled out once so `catalog`/`node`/`edge` don't repeat
    /// it a third and fourth time. Panics only if called after `commit`/`rollback` consumed
    /// `self.inner` -- impossible through the public API, since both take `self` by value.
    fn live(&self) -> &grax_storage::WriteTxn<'db> {
        self.inner
            .as_ref()
            .expect("live transaction (commit/rollback consumes it)")
    }

    /// Attach a caller-supplied correlation id to this explicit write transaction (Phase 5 Slice
    /// 16a; the same id is accepted on both `Session` **and** `WriteTxn`). Recorded as
    /// the raw `request_id` event field on every query-log line a [`WriteTxn::run`] on the returned
    /// transaction produces. Consuming builder.
    pub fn with_correlation_id(self, id: impl Into<Arc<str>>) -> WriteTxn<'db> {
        WriteTxn {
            db: self.db,
            inner: self.inner,
            failed: self.failed,
            correlation_id: Some(id.into()),
        }
    }

    /// Run one statement inside this transaction. Reads (and the match part of a write) see the
    /// transaction's own uncommitted writes. On any **execution** error the transaction becomes
    /// rollback-only; a parse error or an `EXPLAIN`/`PROFILE` rejection does *not* poison it
    /// (nothing was executed, so retrying with a valid statement is safe).
    ///
    /// **Row-only, permanently.** This method rejects any `EXPLAIN`/`PROFILE` prefix by design and
    /// always will. Use [`WriteTxn::run_statement_controlled`] for those instead: it returns a
    /// [`grax_core::StatementOutcome`], so an `EXPLAIN` yields
    /// [`StatementOutcome::Plan`](grax_core::StatementOutcome::Plan) without executing, and a
    /// `PROFILE` executes against this transaction's own uncommitted view without auto-committing
    /// (Phase 6 Slice 6a; ADR-064).
    pub fn run(&mut self, src: &str, params: HashMap<String, Value>) -> Result<CollectedResultSet> {
        if self.failed {
            return Err(Error::RollbackOnly);
        }
        let parsed = parse_statement(src)?;
        if parsed.modifier.is_some() {
            return Err(explain_profile_unsupported_write_txn());
        }
        let request_id = self.correlation_id.as_deref();
        let write = self.live();
        match run_in_write_txn(self.db, write, src, &parsed, &params, request_id) {
            Ok(rs) => Ok(rs),
            Err(e) => {
                // Executor contract: never commit after *any* execution error — a statement can
                // fail after some mutations already landed in the uncommitted write txn.
                self.failed = true;
                Err(e)
            }
        }
    }

    /// [`WriteTxn::run`] plus opt-in cooperative cancellation/deadline control (Phase 6 Slice 4c,
    /// Story 5) -- mirrors [`Session::run_controlled`]'s shape, but (unlike that method, which opens
    /// a fresh write-gate permit per auto-commit statement) never touches the write gate: this
    /// transaction already holds its one permit from [`Database::begin_write`], and re-acquiring it
    /// would self-deadlock (see `drive_write_autocommit`'s own doc comment on exactly this hazard).
    /// Poisoning is identical to [`WriteTxn::run`] in every respect: only an **execution** error
    /// (from `run_in_write_txn_controlled`, including a typed `Cancelled`) sets `self.failed = true`;
    /// a parse error or an `EXPLAIN`/`PROFILE` rejection returns before that point (via `?` or an
    /// early `return`) and does not poison it, matching `run`'s own contract that nothing was
    /// executed yet. This sub-slice's own text ("makes the block rollback-only exactly like any
    /// other execution error") is about that same execution boundary, not every possible `Err` this
    /// method can return.
    ///
    /// **Row-only, permanently** — like [`WriteTxn::run`]. Use
    /// [`WriteTxn::run_statement_controlled`] for `EXPLAIN`/`PROFILE`: same cancellation/deadline
    /// control, but it returns a [`grax_core::StatementOutcome`] instead of rows (Phase 6 Slice 6a;
    /// ADR-064).
    pub fn run_controlled(
        &mut self,
        src: &str,
        params: HashMap<String, Value>,
        cancel: &CancellationToken,
        deadline: Option<Deadline>,
    ) -> Result<CollectedResultSet> {
        if self.failed {
            return Err(Error::RollbackOnly);
        }
        let parsed = parse_statement(src)?;
        if parsed.modifier.is_some() {
            return Err(explain_profile_unsupported_write_txn());
        }
        let request_id = self.correlation_id.as_deref();
        let write = self.live();
        match run_in_write_txn_controlled(
            self.db, write, src, &parsed, &params, request_id, cancel, deadline,
        ) {
            Ok((rs, _diagnostics)) => Ok(rs),
            Err(e) => {
                self.failed = true;
                Err(e)
            }
        }
    }

    /// The outcome-preserving, diagnostics-aware counterpart of [`WriteTxn::run_controlled`]
    /// (Phase 6 Slice 6a, Story 7; widened for Core-P6B R05), the `WriteTxn`-side analogue of
    /// [`Session::run_statement_controlled_with_diagnostics`]. `None`-modifier statements compute
    /// their outcome identically to `run_controlled` -- this method *is* the legacy
    /// [`WriteTxn::run_statement_controlled`] wrapper's original body, relocated here and widened --
    /// except the result is a [`grax_core::StatementSuccess`] pairing a `grax_core::StatementOutcome`
    /// (`Rows` for a read, `Write` for a write, via the same class distinction
    /// [`is_write_statement`] uses) with the engine's orthogonal success-diagnostic collection,
    /// instead of a bare [`CollectedResultSet`].
    ///
    /// `EXPLAIN` (any class) plans over this transaction's own uncommitted view
    /// (read-your-own-writes) and never executes -- it neither sets `self.failed` on any path nor
    /// opens any storage handle beyond the one this transaction already holds (AC4's
    /// "non-poisoning... side-effect-free"). `PROFILE` drives via the *borrowed*-write adapter
    /// ([`execute_profile_logged_controlled_product`], never the commit-owning
    /// [`execute_profile_and_commit_logged_controlled`] [`Session`]'s own `Write`-class `PROFILE`
    /// arm uses) against `self.live()` directly -- it never opens or commits a second write, and
    /// never re-acquires the write gate (see `run_controlled`'s own doc comment on that hazard).
    /// Because the borrowed write is genuinely live, [`grax_query::compile_query`]'s existing
    /// `write.is_some()` guard fires exactly as it already does for a direct (unmodified)
    /// `CREATE INDEX`/`DROP INDEX` reaching it through this same transaction: a `PROFILE`-wrapped
    /// index DDL statement fails as `Error::ProfileFailed` (`ErrorCode::DdlRequiresAutoCommit` --
    /// `ExecError::DdlRequiresAutoCommit`'s own code mapping, AC6's own named code; distinct from
    /// Session's idle `PROFILE`-DDL rejection, which hardcodes `ErrorCode::UnsupportedStatement`
    /// directly with no live write ever in play) with no snapshot opened beyond this transaction's
    /// own and no job ever registered (AC6).
    ///
    /// **Poisoning matrix.** A `parse` failure never poisons (nothing was ever bound, matching
    /// `run`/`run_controlled`). `EXPLAIN` never poisons on *any* path, including a bind/plan
    /// failure -- it never executes, which AC4 requires explicitly. Every other failure poisons,
    /// which for the `None` arm is exactly `run_controlled`'s own pre-existing behavior (its helper
    /// performs bind+plan internally, so a bind failure there already poisoned) and for `PROFILE`
    /// deliberately matches it: a `PROFILE` bind/plan failure poisons just as the same failure does
    /// for the same statement without the prefix, so one transaction can never poison or not poison
    /// for the same class of failure purely because of a `PROFILE` prefix. That includes the
    /// permanent DDL rejection above -- "matching direct DDL" per AC6's own text.
    ///
    /// `EXPLAIN` interns no names, so where a later part matches a name only an earlier part
    /// writes, the plan it shows matches nothing there, while running the statement does.
    pub fn run_statement_controlled_with_diagnostics(
        &mut self,
        src: &str,
        params: HashMap<String, Value>,
        cancel: &CancellationToken,
        deadline: Option<Deadline>,
    ) -> Result<grax_core::StatementSuccess> {
        if self.failed {
            return Err(Error::RollbackOnly);
        }
        let parsed = parse_statement(src)?;
        let request_id = self.correlation_id.as_deref();
        match parsed.modifier {
            None => {
                let write = self.live();
                match run_in_write_txn_controlled(
                    self.db, write, src, &parsed, &params, request_id, cancel, deadline,
                ) {
                    Ok((result, diagnostics)) => Ok(grax_core::StatementSuccess {
                        outcome: if is_write_statement(&parsed) {
                            grax_query::result_set_into_write_outcome(result)
                        } else {
                            grax_query::result_set_into_rows_outcome(result)
                        },
                        diagnostics,
                    }),
                    Err(e) => {
                        self.failed = true;
                        Err(e)
                    }
                }
            }
            Some(StatementModifier::Explain) => {
                let read = self.live().local_read();
                let prepared = prepare_statement_with_values(&parsed, &read, &params)?;
                Ok(grax_core::StatementSuccess {
                    outcome: render_plan_logged(
                        src,
                        &prepared.physical,
                        &params,
                        QueryLogCtx::with_request_id(request_id),
                    ),
                    diagnostics: prepared.diagnostics,
                })
            }
            Some(StatementModifier::Profile) => {
                // `db` is copied out of `self` up front, and every borrow taken through
                // `self.live()` is confined to this inner block, so the poisoning write below
                // (which needs `&mut self`) can follow it.
                //
                // `prepare_statement`'s own failure is folded INTO this block's `Err` rather than
                // `?`-returned ahead of it, so a `PROFILE` bind/plan failure poisons exactly like
                // the identical failure already does under the `None` arm above -- there,
                // `run_in_write_txn_controlled` performs bind+plan internally
                // (`assemble_write_plan`), so its own bind failure reaches that arm's generic
                // poisoning `Err` branch. Routing `PROFILE`'s prepare failure anywhere else would
                // make one transaction poison or not poison for the *same class* of failure purely
                // by whether the statement carried a `PROFILE` prefix. `EXPLAIN` is deliberately
                // different (it stays non-poisoning on every path, including prepare): it never
                // executes at all, which AC4 requires explicitly; `PROFILE` does execute (ADR-064),
                // so an attempt that dies in its own pipeline is an execution attempt.
                let db = self.db;
                let result = {
                    let write = self.live();
                    let prepared = prepare_write_statement_with_values(&parsed, write, &params);
                    let local = write.local_read();
                    match prepared {
                        Ok(prepared) => {
                            let diagnostics = prepared.diagnostics.clone();
                            let topo = TopologyImpl::store(local);
                            let catalog = RefCatalog::new(topo.read());
                            let outcome = execute_profile_logged_controlled_product(
                                src,
                                &prepared.physical,
                                &prepared.scopes,
                                topo.read(),
                                &topo,
                                &catalog,
                                Some(write),
                                Some(topo.read()),
                                &params,
                                db.storage().database_id(),
                                db.governor(),
                                default_caps_for(&prepared.physical),
                                QueryLogCtx::with_request_id(request_id),
                                Some(cancel),
                                deadline,
                            );
                            profile_outcome_into_result(outcome).map(|outcome| {
                                grax_core::StatementSuccess {
                                    outcome,
                                    diagnostics,
                                }
                            })
                        }
                        Err(e) => Err(Error::from(e)),
                    }
                };
                if result.is_err() {
                    self.failed = true;
                }
                result
            }
        }
    }

    /// Thin projection of [`WriteTxn::run_statement_controlled_with_diagnostics`] (Core-P6B R05) for
    /// every caller that does not need diagnostics -- identical behavior to before that method
    /// existed, since this delegates to the exact same implementation and discards only the
    /// orthogonal diagnostics collection.
    pub fn run_statement_controlled(
        &mut self,
        src: &str,
        params: HashMap<String, Value>,
        cancel: &CancellationToken,
        deadline: Option<Deadline>,
    ) -> Result<grax_core::StatementOutcome> {
        self.run_statement_controlled_with_diagnostics(src, params, cancel, deadline)
            .map(|success| success.outcome)
    }

    /// A read-only [`grax_storage::Catalog`] reading through this transaction's own uncommitted
    /// view (read-your-own-writes) -- the write-side counterpart of [`ReadTxn::catalog`]. Unlike
    /// [`StorageDatabase::catalog`](grax_storage::Database::catalog), this opens no new snapshot: it
    /// reads through the transaction's already-open view, so it is infallible.
    pub fn catalog(&self) -> grax_storage::StoreCatalog<'db, '_> {
        self.live().catalog()
    }

    /// Read a node record as a hydrated snapshot through this transaction's own uncommitted view
    /// (read-your-own-writes) -- the write-side counterpart of
    /// [`StorageDatabase::node`](grax_storage::Database::node), which always reads a fresh
    /// *committed* snapshot instead. Returns [`Error`] like every other fallible method on this
    /// facade (the underlying [`grax_storage::StorageError`] converts via the existing
    /// [`Error::Storage`] wrapping) -- `grax-cli`'s own `RenderSource`/`RenderError` boundary is
    /// where that gets normalized against `grax_storage::Database::node`'s differently-shaped
    /// (raw-`StorageError`) return, not here.
    pub fn node(&self, id: NodeId) -> Result<Option<NodeSnapshot>> {
        let read = self.live().local_read();
        Ok(read.node(id, self.db.storage().database_id())?)
    }

    /// Read an edge record as a hydrated snapshot through this transaction's own uncommitted view
    /// -- the write-side counterpart of
    /// [`StorageDatabase::edge`](grax_storage::Database::edge). Same error-type rationale as
    /// [`Self::node`].
    pub fn edge(&self, id: EdgeId) -> Result<Option<EdgeSnapshot>> {
        let read = self.live().local_read();
        Ok(read.edge(id, self.db.storage().database_id())?)
    }

    /// Commit all statements atomically. Refuses (rolls back instead) if the transaction is
    /// rollback-only after an earlier error.
    pub fn commit(mut self) -> Result<()> {
        let inner = self.inner.take().expect("live transaction");
        if self.failed {
            inner.rollback();
            return Err(Error::RollbackOnly);
        }
        inner.commit()?;
        Ok(())
    }

    /// Discard all statements. Always succeeds.
    pub fn rollback(mut self) {
        if let Some(inner) = self.inner.take() {
            inner.rollback();
        }
    }
}

/// Bind + plan + execute one already-parsed statement through an explicit `WriteTxn`, reading (bind,
/// plan, and execute) entirely through the transaction's own view so earlier statements' uncommitted
/// writes are visible (ADR-065), and emitting one query-log event (ADR-038). Does not commit — the
/// caller owns the transaction lifecycle.
fn run_in_write_txn(
    db: &Database,
    write: &grax_storage::WriteTxn<'_>,
    src: &str,
    parsed: &ParsedStatement,
    params: &HashMap<String, Value>,
    request_id: Option<&str>,
) -> Result<CollectedResultSet> {
    // Same one shared bind→plan assembly as the auto-commit path (Phase 5 Slice 11a), on this
    // explicit transaction's local product from bind through execution.
    let (scopes, physical, _diagnostics) = assemble_write_plan(write, parsed, src, params)?;
    let local = write.local_read();
    let topo = TopologyImpl::store(local);
    let catalog = RefCatalog::new(topo.read());
    let result = execute_write_logged_controlled_product(
        src,
        &physical,
        &scopes,
        topo.read(),
        &topo,
        &catalog,
        topo.read(),
        write,
        params,
        db.storage().database_id(),
        db.governor(),
        default_caps_for(&physical),
        QueryLogCtx::with_request_id(request_id),
        None,
        None,
    )?;
    Ok(result)
}

/// [`run_in_write_txn`] plus opt-in cooperative cancellation/deadline control (Phase 6 Slice 4c,
/// Story 5) -- the write-side counterpart of `run_read_controlled`. Threads `cancel`/`deadline`
/// through to the controlled product logged write seam, reusing the identical bind→plan assembly
/// and query-log emission `run_in_write_txn` already has.
///
/// **Core-P6B R05:** returns the diagnostics `assemble_write_plan` produced alongside the result, so
/// its caller can surface them; existing callers that don't need them discard the second element.
#[allow(clippy::too_many_arguments)]
fn run_in_write_txn_controlled(
    db: &Database,
    write: &grax_storage::WriteTxn<'_>,
    src: &str,
    parsed: &ParsedStatement,
    params: &HashMap<String, Value>,
    request_id: Option<&str>,
    cancel: &CancellationToken,
    deadline: Option<Deadline>,
) -> Result<(CollectedResultSet, Vec<grax_core::Diagnostic>)> {
    let (scopes, physical, diagnostics) = assemble_write_plan(write, parsed, src, params)?;
    let local = write.local_read();
    let topo = TopologyImpl::store(local);
    let catalog = RefCatalog::new(topo.read());
    let result = execute_write_logged_controlled_product(
        src,
        &physical,
        &scopes,
        topo.read(),
        &topo,
        &catalog,
        topo.read(),
        write,
        params,
        db.storage().database_id(),
        db.governor(),
        default_caps_for(&physical),
        QueryLogCtx::with_request_id(request_id),
        Some(cancel),
        deadline,
    )?;
    Ok((result, diagnostics))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::Cell;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::mpsc;
    use std::time::{Duration, Instant};

    use grax_testkit::{
        OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget,
    };

    thread_local! {
        /// Armed for one facade assembly on this thread.
        static PANIC_AFTER_SCHEDULER_START: Cell<bool> = const { Cell::new(false) };
    }

    const AFTER_SCHEDULER_START: &str = "armed panic after the scheduler started";

    pub(super) fn panic_after_scheduler_start_if_armed(scheduler: &IndexScheduler) {
        if PANIC_AFTER_SCHEDULER_START.take() {
            assert_eq!(scheduler.state(), SchedulerState::Running);
            panic!("{AFTER_SCHEDULER_START}");
        }
    }

    thread_local! {
        /// Told once, by a close on this thread that is about to settle its scheduler.
        static ABOUT_TO_SETTLE: Cell<Option<mpsc::Sender<()>>> = const { Cell::new(None) };
    }

    pub(super) fn report_about_to_settle() {
        if let Some(about) = ABOUT_TO_SETTLE.take() {
            about.send(()).unwrap();
        }
    }

    fn wait_until(what: &str, mut reached: impl FnMut() -> bool) {
        let deadline = Instant::now() + Duration::from_secs(30);
        while !reached() {
            assert!(Instant::now() < deadline, "never happened: {what}");
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    /// Releases the segment gate when dropped, also by a failed assertion.
    struct ReleaseSegmentGate(StorageDatabase);

    impl Drop for ReleaseSegmentGate {
        fn drop(&mut self) {
            self.0.release_segment_gate_for_test();
        }
    }

    /// Releases the commit barrier when dropped, also by a failed assertion.
    struct ReleaseCommit(grax_storage::FaultPlan);

    impl Drop for ReleaseCommit {
        fn drop(&mut self) {
            self.0.release_blocked_commit();
        }
    }

    fn job_progress(storage: &StorageDatabase, job: u32) -> Option<u64> {
        let snapshot = storage.snapshot_read().unwrap();
        snapshot.index_job(job).unwrap().unwrap().progress
    }

    /// Hold the commit of a backfill segment, close, and release the commit.
    fn close_while_a_segment_commit_is_held(path: &std::path::Path) {
        let plan = grax_storage::FaultPlan::new();
        let handle = StorageDatabase::create_with_fault_plan_for_test(path, plan.clone()).unwrap();
        let governor = handle.governor().clone();
        let one_entry_segments = SchedulerConfig {
            batch_size: 1,
            ..SchedulerConfig::default()
        };
        let database = Database::from_storage(handle, one_entry_segments).unwrap();
        for value in 0..2 {
            database
                .session()
                .run(&format!("CREATE (:P {{v: {value}}})"), Default::default())
                .unwrap();
        }
        // Each guard is declared after the database, so an unwind releases before it joins, and
        // before what it releases is armed. The index job that gives the worker a segment to hold
        // is registered last.
        let gate = ReleaseSegmentGate(database.storage().clone());
        gate.0.arm_segment_gate_for_test();
        let job = gate.0.create_index_named("P", "v").unwrap().job_id.get();
        wait_until("a segment at its gate", || {
            gate.0.segment_gate_arrivals_for_test() > 0
        });
        let commit = ReleaseCommit(plan.clone());
        plan.arm_blocked_commit();
        drop(gate);
        wait_until("the segment's commit at its barrier", || {
            plan.blocked_commit_arrivals() > 0
        });
        assert_eq!(job_progress(database.storage(), job), None);

        let (settling, about_to_settle) = mpsc::channel();
        let (done, closed) = mpsc::channel();
        // The closer gets the database only once it runs: a failed spawn destroys its closure,
        // and destroying the database there would join the held worker before the release.
        let (hand_over, handed) = mpsc::channel::<Database>();
        let closer = std::thread::Builder::new()
            .spawn(move || {
                let database = handed.recv_timeout(Duration::from_secs(30)).unwrap();
                ABOUT_TO_SETTLE.set(Some(settling));
                let result = database.close_with(Default::default());
                done.send(result.map(drop).map_err(|error| error.to_string()))
                    .unwrap();
            })
            .unwrap();
        if let Err(mpsc::SendError(database)) = hand_over.send(database) {
            drop(commit);
            drop(database);
            panic!("the closer stopped before it was given the database");
        }
        about_to_settle
            .recv_timeout(Duration::from_secs(30))
            .expect("the close never came to settle its scheduler");
        assert_eq!(
            closed.recv_timeout(Duration::from_secs(1)),
            Err(mpsc::RecvTimeoutError::Timeout),
            "the close finished while a commit was held"
        );
        drop(commit);
        closed
            .recv_timeout(Duration::from_secs(30))
            .expect("the close did not finish")
            .unwrap();
        closer.join().unwrap();
        assert_eq!(governor.in_use(), 0);

        let reopened = StorageDatabase::open(path).unwrap();
        assert!(job_progress(&reopened, job).is_some());
        assert_eq!(reopened.node_count().unwrap(), 2);
        reopened.close_with(Default::default()).unwrap();
    }

    const INDEX_STATEMENTS: [&str; 2] = ["CREATE INDEX ON :P(v)", "DROP INDEX ON :P(kept)"];

    /// Run `test` over a database with one index, `:P(kept)`, whose faults `plan` arms.
    fn with_one_index(name: &str, test: impl FnOnce(&Database, &grax_storage::FaultPlan)) {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(name).unwrap());
        let plan = grax_storage::FaultPlan::new();
        let handle = StorageDatabase::create_with_fault_plan_for_test(
            authority.path().unwrap(),
            plan.clone(),
        )
        .unwrap();
        let database = Database::from_storage(handle, SchedulerConfig::default()).unwrap();
        database.storage().create_index_named("P", "kept").unwrap();
        test(&database, &plan);
        drop(database);
        authority.checked_cleanup().unwrap();
    }

    fn indexed_properties(database: &Database) -> Vec<String> {
        let indexes = database.indexes().unwrap();
        indexes
            .value()
            .iter()
            .map(|index| index.property.clone())
            .collect()
    }

    /// Wait until `statement` queues for the write lane; fail if it ends without doing so.
    fn wait_for_the_lane<T>(database: &Database, statement: &std::thread::ScopedJoinHandle<'_, T>) {
        wait_until("the statement queued for the write lane", || {
            assert!(!statement.is_finished(), "ended without waiting");
            database.storage().write_gate_waiters().foreground == 1
        });
    }

    fn run_index_statement(
        database: &Database,
        src: &str,
        cancel: &CancellationToken,
        deadline: Option<Deadline>,
    ) -> Result<()> {
        database
            .session()
            .run_statement_controlled_with_diagnostics(src, HashMap::new(), cancel, deadline)
            .map(drop)
    }

    #[test]
    fn an_index_statement_waits_for_a_compaction() {
        for (src, after) in INDEX_STATEMENTS.into_iter().zip([&["kept", "v"][..], &[]]) {
            with_one_index("facade-ddl-compaction", |database, plan| {
                std::thread::scope(|scope| {
                    // Dropped by a failed assertion, which releases the run before the joins.
                    let pause = plan.arm_maintenance_pause(grax_storage::MaintenancePoint::InRun);
                    let run = scope.spawn(|| {
                        database
                            .storage()
                            .maintain_with_cancel(Default::default(), &CancellationToken::new())
                    });
                    assert!(pause.wait_until_paused(Duration::from_secs(30)));
                    let statement = scope.spawn(|| {
                        run_index_statement(database, src, &CancellationToken::new(), None)
                    });
                    wait_for_the_lane(database, &statement);
                    pause.release();
                    run.join().unwrap().expect("a report");
                    statement.join().unwrap().expect(src);
                });
                assert_eq!(indexed_properties(database), after, "{src}");
            });
        }
    }

    #[test]
    fn an_index_statement_waiting_for_the_lane_is_refused_by_cancel_or_deadline() {
        for src in INDEX_STATEMENTS {
            for expires in [false, true] {
                with_one_index("facade-ddl-refused", |database, _| {
                    let cancel = CancellationToken::new();
                    std::thread::scope(|scope| {
                        // Dropped by a failed assertion, which frees the lane before the join.
                        let held = database.storage().begin_write().unwrap();
                        // Long enough for the statement to queue before it expires.
                        let deadline = expires.then(|| Deadline::after(Duration::from_secs(10)));
                        let cancel = &cancel;
                        let statement = scope
                            .spawn(move || run_index_statement(database, src, cancel, deadline));
                        wait_for_the_lane(database, &statement);
                        if !expires {
                            cancel.cancel();
                        }
                        // It ends while the lane is still held, so it cannot have stored anything.
                        wait_until("the statement's refusal", || statement.is_finished());
                        let refused = statement.join().unwrap().expect_err(src);
                        let code = if expires {
                            grax_core::ErrorCode::DeadlineExceeded
                        } else {
                            grax_core::ErrorCode::Cancelled
                        };
                        assert_eq!(refused.code(), code, "{src}");
                        drop(held);
                    });
                    assert_eq!(indexed_properties(database), ["kept"], "{src}");
                });
            }
        }
    }

    #[test]
    fn a_close_waits_for_a_commit_the_scheduler_has_begun() {
        let (done, finished) = mpsc::channel();
        let scenario = std::thread::spawn(move || {
            let authority = TemporaryCleanupAuthority::new(
                TemporaryDatabaseTarget::reserve("facade-close-held-commit").unwrap(),
            );
            close_while_a_segment_commit_is_held(&authority.path().unwrap());
            authority.checked_cleanup().unwrap();
            done.send(()).unwrap();
        });
        match finished.recv_timeout(Duration::from_secs(90)) {
            Ok(()) => scenario.join().unwrap(),
            Err(mpsc::RecvTimeoutError::Disconnected) => {
                std::panic::resume_unwind(scenario.join().unwrap_err())
            }
            Err(mpsc::RecvTimeoutError::Timeout) => panic!("the scenario did not finish"),
        }
    }

    /// Start a facade over a clone of `handle`, panic once its scheduler runs, and check that the
    /// handle is still usable, the reservations are recovered and a scheduler starts again.
    fn panic_while_starting_then_start_again(handle: &StorageDatabase) {
        let committed = handle.create_node(Vec::new(), Default::default()).unwrap();
        let reserved = handle.governor().in_use();
        let clone = handle.clone();
        PANIC_AFTER_SCHEDULER_START.set(true);
        let payload = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            Database::from_storage(clone, SchedulerConfig::default()).map(drop)
        }))
        .expect_err("the armed panic did not fire");
        assert_eq!(
            payload.downcast_ref::<String>().map(String::as_str),
            Some(AFTER_SCHEDULER_START)
        );
        assert_eq!(handle.governor().in_use(), reserved);
        assert!(handle.node(committed).unwrap().is_some());

        let database = Database::from_storage(handle.clone(), SchedulerConfig::default()).unwrap();
        drop(database.try_claim_service(1).unwrap());
    }

    #[test]
    fn a_panic_after_the_scheduler_starts_leaves_the_callers_handle_usable() {
        let (done, finished) = mpsc::channel();
        let scenario = std::thread::spawn(move || {
            let authority = TemporaryCleanupAuthority::new(
                TemporaryDatabaseTarget::reserve("facade-start-panic").unwrap(),
            );
            let path = authority.path().unwrap();
            for reopen in [false, true] {
                let handle = if reopen {
                    StorageDatabase::open(&path).unwrap()
                } else {
                    StorageDatabase::create(&path).unwrap()
                };
                panic_while_starting_then_start_again(&handle);
                // Refused if the unwound or the dropped facade still held a share or a scheduler.
                handle.close_with(Default::default()).unwrap();
            }
            authority.checked_cleanup().unwrap();
            done.send(()).unwrap();
        });
        match finished.recv_timeout(Duration::from_secs(60)) {
            Ok(()) => scenario.join().unwrap(),
            Err(mpsc::RecvTimeoutError::Disconnected) => {
                std::panic::resume_unwind(scenario.join().unwrap_err())
            }
            Err(mpsc::RecvTimeoutError::Timeout) => panic!("the scenario did not finish"),
        }
    }

    /// AC3, pre-commit half: a token cancelled before the call even starts never reaches the write
    /// drive at all — [`grax_storage::Database::begin_write_controlled`] eagerly checks the token
    /// before acquiring the write-gate permit, regardless of contention, so a pre-fired token is
    /// caught here as [`grax_storage::StorageError::Cancelled`] — one layer earlier than the
    /// drive's own per-row breaker check (the layer the existing
    /// `controlled_create_drive_cancel_preserves_source_and_rolls_back`,
    /// `crates/grax/tests/embedded_gate.rs`, exercises via the lower-level `drive_write_autocommit`
    /// primitive on an already-open, uncontrolled transaction). Both are valid, typed "cancelled
    /// before durable commit" outcomes; this test proves the gate-wait layer through the real
    /// public `Session::run_controlled`.
    #[test]
    fn controlled_facade_write_cancel_after_open_rolls_back() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("write-cancel-open").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        let token = CancellationToken::new();
        token.cancel();

        let result = db.session().run_controlled(
            "CREATE (:MarkerControlledWriteCancelOpen)",
            HashMap::new(),
            &token,
            None,
        );
        let err = result.expect_err("a pre-cancelled controlled write must fail");
        assert!(
            matches!(err, Error::Storage(grax_storage::StorageError::Cancelled)),
            "expected the exact nested source Storage(Cancelled), got {err:?}"
        );
        assert_eq!(err.code(), grax_core::ErrorCode::Cancelled);

        drop(owned);
        let reopened_owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::open(path)).unwrap();
        let reopened = reopened_owned.handle();
        let rows = reopened
            .session()
            .run(
                "MATCH (n:MarkerControlledWriteCancelOpen) RETURN n",
                HashMap::new(),
            )
            .unwrap();
        assert_eq!(
            rows.rows.len(),
            0,
            "the cancelled CREATE must not be durable"
        );
        reopened_owned.close().unwrap();
    }

    /// Core-P6B R05: the authority hazard statement's diagnostic reaches
    /// `Session::run_statement_controlled_with_diagnostics` and describes a genuine, committed
    /// mutation — not merely a bind-time artifact.
    #[test]
    fn run_statement_controlled_with_diagnostics_surfaces_the_authority_diagnostic() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("diagnostics-session-authority").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        let token = CancellationToken::new();
        db.session()
            .run("CREATE (:Person {key: 1})", HashMap::new())
            .unwrap();
        db.session()
            .run("CREATE (:Person {key: 2})", HashMap::new())
            .unwrap();

        let success = db
            .session()
            .run_statement_controlled_with_diagnostics(
                "MATCH (a:Person {key: 1}) CREATE (a)-[:KNOWS]->(b:Person {key: 2})",
                HashMap::new(),
                &token,
                None,
            )
            .expect("the authority statement must succeed");
        assert_eq!(success.diagnostics.len(), 1);
        assert_eq!(
            success.diagnostics[0].identity(),
            grax_core::DiagnosticIdentity::UnboundCreateNode
        );
        assert!(matches!(
            success.outcome,
            grax_core::StatementOutcome::Write { .. }
        ));

        let rows = db
            .session()
            .run(
                "MATCH (x:Person {key: 1})-[:KNOWS]->(y:Person {key: 2}) RETURN y",
                HashMap::new(),
            )
            .unwrap();
        assert_eq!(
            rows.rows.len(),
            1,
            "the diagnostic-carrying statement must have genuinely committed"
        );

        owned.close().unwrap();
    }

    /// Core-P6B R05: the same diagnostic reaches `WriteTxn::run_statement_controlled_with_
    /// diagnostics` *before* commit, and the mutation is durable only once `commit()` is called
    /// explicitly.
    #[test]
    fn write_txn_run_statement_controlled_with_diagnostics_surfaces_before_commit() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("diagnostics-writetxn-authority").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        let token = CancellationToken::new();
        db.session()
            .run("CREATE (:Person {key: 1})", HashMap::new())
            .unwrap();
        db.session()
            .run("CREATE (:Person {key: 2})", HashMap::new())
            .unwrap();

        let mut wtx = db.begin_write().unwrap();
        let success = wtx
            .run_statement_controlled_with_diagnostics(
                "MATCH (a:Person {key: 1}) CREATE (a)-[:KNOWS]->(b:Person {key: 2})",
                HashMap::new(),
                &token,
                None,
            )
            .expect("the authority statement must succeed inside the explicit transaction");
        assert_eq!(success.diagnostics.len(), 1);
        assert_eq!(
            success.diagnostics[0].identity(),
            grax_core::DiagnosticIdentity::UnboundCreateNode
        );
        wtx.commit().unwrap();

        let rows = db
            .session()
            .run(
                "MATCH (x:Person {key: 1})-[:KNOWS]->(y:Person {key: 2}) RETURN y",
                HashMap::new(),
            )
            .unwrap();
        assert_eq!(rows.rows.len(), 1, "the explicit commit must have landed");

        owned.close().unwrap();
    }

    /// Core-P6B R05: the legacy `Session::run_statement_controlled` (now a thin projection) must
    /// produce the same `StatementOutcome` shape as `.outcome` from the diagnostics-aware sibling
    /// for the diagnostic-triggering **authority (ordinary-write)** statement — the read-only-vs-
    /// write split matters because the Write arm is exactly where `run_statement_controlled_with_
    /// diagnostics`'s body diverges most from the legacy method (it captures diagnostics from
    /// `run_write_autocommit_controlled_with_entry`'s rewritten, diagnostics-carrying return, not
    /// merely a projection). Uses two independently-seeded databases with the identical shape so a
    /// meaningful equality check (returned property values, not `NodeId`s, which differ per
    /// database) proves both paths commit the same real mutation.
    #[test]
    fn legacy_session_write_matches_the_diagnostics_aware_sibling_for_the_authority_statement() {
        let authority =
            "MATCH (a:Person {key: 1}) CREATE (a)-[:KNOWS]->(b:Person {key: 2}) RETURN a.key, b.key";
        let token = CancellationToken::new();

        let legacy_authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("diagnostics-legacy-write-parity-legacy").unwrap(),
        );
        let legacy_owned =
            OwnedTemporaryDatabase::create(&legacy_authority, |path| Database::create(path))
                .unwrap();
        let legacy_db = legacy_owned.handle();
        legacy_db
            .session()
            .run("CREATE (:Person {key: 1})", HashMap::new())
            .unwrap();
        legacy_db
            .session()
            .run("CREATE (:Person {key: 2})", HashMap::new())
            .unwrap();
        let legacy_outcome = legacy_db
            .session()
            .run_statement_controlled(authority, HashMap::new(), &token, None)
            .unwrap();

        let diag_authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("diagnostics-legacy-write-parity-diag").unwrap(),
        );
        let diag_owned =
            OwnedTemporaryDatabase::create(&diag_authority, |path| Database::create(path)).unwrap();
        let diag_db = diag_owned.handle();
        diag_db
            .session()
            .run("CREATE (:Person {key: 1})", HashMap::new())
            .unwrap();
        diag_db
            .session()
            .run("CREATE (:Person {key: 2})", HashMap::new())
            .unwrap();
        let diag_success = diag_db
            .session()
            .run_statement_controlled_with_diagnostics(authority, HashMap::new(), &token, None)
            .unwrap();
        assert_eq!(diag_success.diagnostics.len(), 1);

        match (&legacy_outcome, &diag_success.outcome) {
            (
                grax_core::StatementOutcome::Write {
                    columns: c1,
                    rows: r1,
                },
                grax_core::StatementOutcome::Write {
                    columns: c2,
                    rows: r2,
                },
            ) => {
                assert_eq!(c1, c2);
                assert_eq!(
                    format!("{r1:?}"),
                    format!("{r2:?}"),
                    "both paths must return the same property values"
                );
            }
            other => panic!("expected both to be Write, got {other:?}"),
        }
        assert_eq!(
            legacy_db
                .session()
                .run("MATCH (n:Person) RETURN n", HashMap::new())
                .unwrap()
                .rows
                .len(),
            3
        );
        assert_eq!(
            diag_db
                .session()
                .run("MATCH (n:Person) RETURN n", HashMap::new())
                .unwrap()
                .rows
                .len(),
            3
        );

        legacy_owned.close().unwrap();
        diag_owned.close().unwrap();
    }

    /// [`legacy_session_write_matches_the_diagnostics_aware_sibling_for_the_authority_statement`]'s
    /// exact counterpart for the explicit-transaction (`WriteTxn`) pair, which threads diagnostics
    /// through a structurally different path (`run_in_write_txn_controlled`, not `run_write_
    /// autocommit_controlled_with_entry`).
    #[test]
    fn legacy_write_txn_matches_the_diagnostics_aware_sibling_for_the_authority_statement() {
        let authority =
            "MATCH (a:Person {key: 1}) CREATE (a)-[:KNOWS]->(b:Person {key: 2}) RETURN a.key, b.key";
        let token = CancellationToken::new();

        let legacy_authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("diagnostics-legacy-writetxn-parity-legacy").unwrap(),
        );
        let legacy_owned =
            OwnedTemporaryDatabase::create(&legacy_authority, |path| Database::create(path))
                .unwrap();
        let legacy_db = legacy_owned.handle();
        legacy_db
            .session()
            .run("CREATE (:Person {key: 1})", HashMap::new())
            .unwrap();
        legacy_db
            .session()
            .run("CREATE (:Person {key: 2})", HashMap::new())
            .unwrap();
        let mut legacy_wtx = legacy_db.begin_write().unwrap();
        let legacy_outcome = legacy_wtx
            .run_statement_controlled(authority, HashMap::new(), &token, None)
            .unwrap();
        legacy_wtx.commit().unwrap();

        let diag_authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("diagnostics-legacy-writetxn-parity-diag").unwrap(),
        );
        let diag_owned =
            OwnedTemporaryDatabase::create(&diag_authority, |path| Database::create(path)).unwrap();
        let diag_db = diag_owned.handle();
        diag_db
            .session()
            .run("CREATE (:Person {key: 1})", HashMap::new())
            .unwrap();
        diag_db
            .session()
            .run("CREATE (:Person {key: 2})", HashMap::new())
            .unwrap();
        let mut diag_wtx = diag_db.begin_write().unwrap();
        let diag_success = diag_wtx
            .run_statement_controlled_with_diagnostics(authority, HashMap::new(), &token, None)
            .unwrap();
        assert_eq!(diag_success.diagnostics.len(), 1);
        diag_wtx.commit().unwrap();

        match (&legacy_outcome, &diag_success.outcome) {
            (
                grax_core::StatementOutcome::Write {
                    columns: c1,
                    rows: r1,
                },
                grax_core::StatementOutcome::Write {
                    columns: c2,
                    rows: r2,
                },
            ) => {
                assert_eq!(c1, c2);
                assert_eq!(
                    format!("{r1:?}"),
                    format!("{r2:?}"),
                    "both paths must return the same property values"
                );
            }
            other => panic!("expected both to be Write, got {other:?}"),
        }
        assert_eq!(
            legacy_db
                .session()
                .run("MATCH (n:Person) RETURN n", HashMap::new())
                .unwrap()
                .rows
                .len(),
            3
        );
        assert_eq!(
            diag_db
                .session()
                .run("MATCH (n:Person) RETURN n", HashMap::new())
                .unwrap()
                .rows
                .len(),
            3
        );

        legacy_owned.close().unwrap();
        diag_owned.close().unwrap();
    }

    /// Core-P6B R05: the legacy `Session::run_statement_controlled` (now a thin projection) must
    /// produce a byte-identical `StatementOutcome` to `.outcome` from the diagnostics-aware sibling
    /// for a **non**-triggering statement too — proving the relocation changed no observable legacy
    /// behavior on the ordinary read path. See
    /// [`legacy_write_txn_read_matches_the_diagnostics_aware_siblings_outcome`] for `WriteTxn`'s
    /// exact counterpart.
    #[test]
    fn legacy_session_read_matches_the_diagnostics_aware_siblings_outcome() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("diagnostics-legacy-parity").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        let token = CancellationToken::new();
        db.session()
            .run("CREATE (:Person {key: 1})", HashMap::new())
            .unwrap();

        // Non-triggering statement (already-bound endpoint): legacy and diagnostics-aware outcomes
        // must agree, and the diagnostics collection must be empty.
        let legacy = db
            .session()
            .run_statement_controlled(
                "MATCH (a:Person {key: 1}) RETURN a",
                HashMap::new(),
                &token,
                None,
            )
            .unwrap();
        let with_diag = db
            .session()
            .run_statement_controlled_with_diagnostics(
                "MATCH (a:Person {key: 1}) RETURN a",
                HashMap::new(),
                &token,
                None,
            )
            .unwrap();
        assert!(with_diag.diagnostics.is_empty());
        match (&legacy, &with_diag.outcome) {
            (
                grax_core::StatementOutcome::Rows {
                    columns: c1,
                    rows: r1,
                },
                grax_core::StatementOutcome::Rows {
                    columns: c2,
                    rows: r2,
                },
            ) => {
                assert_eq!(c1, c2);
                assert_eq!(
                    format!("{r1:?}"),
                    format!("{r2:?}"),
                    "both paths must return the exact same row content, not merely the same count \
                     (same database, same statement, so a genuine content match is expected)"
                );
            }
            other => panic!("expected both to be Rows, got {other:?}"),
        }

        owned.close().unwrap();
    }

    /// [`legacy_session_read_matches_the_diagnostics_aware_siblings_outcome`]'s exact `WriteTxn`
    /// counterpart — that test only exercises `Session`, and `WriteTxn`'s legacy `run_statement_
    /// controlled` threads its `None` arm through `run_in_write_txn_controlled`, a structurally
    /// different function from `Session`'s `run_read_controlled`, so it needs its own proof.
    #[test]
    fn legacy_write_txn_read_matches_the_diagnostics_aware_siblings_outcome() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("diagnostics-legacy-writetxn-read-parity").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        let token = CancellationToken::new();
        db.session()
            .run("CREATE (:Person {key: 1})", HashMap::new())
            .unwrap();

        let mut legacy_wtx = db.begin_write().unwrap();
        let legacy = legacy_wtx
            .run_statement_controlled(
                "MATCH (a:Person {key: 1}) RETURN a",
                HashMap::new(),
                &token,
                None,
            )
            .unwrap();
        legacy_wtx.rollback();

        let mut diag_wtx = db.begin_write().unwrap();
        let with_diag = diag_wtx
            .run_statement_controlled_with_diagnostics(
                "MATCH (a:Person {key: 1}) RETURN a",
                HashMap::new(),
                &token,
                None,
            )
            .unwrap();
        diag_wtx.rollback();

        assert!(with_diag.diagnostics.is_empty());
        match (&legacy, &with_diag.outcome) {
            (
                grax_core::StatementOutcome::Rows {
                    columns: c1,
                    rows: r1,
                },
                grax_core::StatementOutcome::Rows {
                    columns: c2,
                    rows: r2,
                },
            ) => {
                assert_eq!(c1, c2);
                assert_eq!(
                    format!("{r1:?}"),
                    format!("{r2:?}"),
                    "both paths must return the exact same row content"
                );
            }
            other => panic!("expected both to be Rows, got {other:?}"),
        }

        owned.close().unwrap();
    }

    /// Core-P6B R05: a statement that binds successfully (and would qualify for a diagnostic) but
    /// fails during execution must return `Err`, never a `StatementSuccess` — the diagnostic must
    /// never leak out through a failure path.
    #[test]
    fn run_statement_controlled_with_diagnostics_never_succeeds_on_execution_failure() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("diagnostics-execution-failure").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        let token = CancellationToken::new();

        // `key` is never interned in this fresh database, so `WHERE a.key = $missing` in a plain
        // read is fine, but referencing an unknown parameter in a qualifying CREATE fails at
        // execution (unknown parameter), after a successful bind that already produced a
        // diagnostic -- exactly the "bound but fails to execute" shape this test needs.
        let result = db.session().run_statement_controlled_with_diagnostics(
            "CREATE (n:Person {key: $missing})",
            HashMap::new(),
            &token,
            None,
        );
        assert!(
            result.is_err(),
            "a statement referencing an unbound parameter must fail, got {result:?}"
        );

        owned.close().unwrap();
    }

    /// Core-P6B R05: a pre-cancelled attempt on a diagnostic-qualifying statement remains a typed
    /// cancellation, never a stale/leaked `StatementSuccess`.
    #[test]
    fn run_statement_controlled_with_diagnostics_pre_cancelled_write_never_succeeds() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("diagnostics-pre-cancelled").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        let token = CancellationToken::new();
        token.cancel();
        db.session()
            .run("CREATE (:Person {key: 1})", HashMap::new())
            .unwrap();
        db.session()
            .run("CREATE (:Person {key: 2})", HashMap::new())
            .unwrap();

        let result = db.session().run_statement_controlled_with_diagnostics(
            "MATCH (a:Person {key: 1}) CREATE (a)-[:KNOWS]->(b:Person {key: 2})",
            HashMap::new(),
            &token,
            None,
        );
        let err = result.expect_err("a pre-cancelled qualifying write must fail");
        assert!(
            matches!(err, Error::Storage(grax_storage::StorageError::Cancelled)),
            "expected the exact nested source Storage(Cancelled), got {err:?}"
        );

        owned.close().unwrap();
    }

    /// Core-P6B R05: a failed diagnostic-qualifying statement inside an explicit `WriteTxn` retains
    /// its established rollback-only poisoning behavior — a later `run`/`commit` on the same
    /// transaction refuses, exactly as it would for any other execution failure.
    #[test]
    fn write_txn_run_statement_controlled_with_diagnostics_failure_poisons_the_transaction() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("diagnostics-writetxn-poison").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        let token = CancellationToken::new();

        let mut wtx = db.begin_write().unwrap();
        let result = wtx.run_statement_controlled_with_diagnostics(
            "CREATE (n:Person {key: $missing})",
            HashMap::new(),
            &token,
            None,
        );
        assert!(result.is_err(), "execution failure must return Err");

        let follow_up = wtx.run("CREATE (:Person {key: 3})", HashMap::new());
        assert!(
            matches!(follow_up, Err(Error::RollbackOnly)),
            "the transaction must be poisoned after the failed statement, got {follow_up:?}"
        );

        wtx.rollback();
        owned.close().unwrap();
    }

    /// Core-P6B R05: `EXPLAIN`/`PROFILE`/DDL branches remain exhaustively covered under the
    /// diagnostics-aware sibling. Each of *these particular* statements carries an empty
    /// collection because none of them contains a qualifying `CREATE` occurrence at all -- not
    /// because the `EXPLAIN`/`PROFILE`/`Ddl` shape itself is immune to the diagnostic (it is not:
    /// see `run_statement_controlled_with_diagnostics_explain_over_a_qualifying_create_carries_the_
    /// diagnostic` immediately below, which proves the opposite for `EXPLAIN`).
    #[test]
    fn run_statement_controlled_with_diagnostics_non_write_branches_carry_no_diagnostic() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("diagnostics-non-write-branches").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        let token = CancellationToken::new();
        db.session()
            .run("CREATE (:Person {key: 1})", HashMap::new())
            .unwrap();

        let explained = db
            .session()
            .run_statement_controlled_with_diagnostics(
                "EXPLAIN MATCH (a:Person {key: 1}) RETURN a",
                HashMap::new(),
                &token,
                None,
            )
            .unwrap();
        assert!(explained.diagnostics.is_empty());
        assert!(matches!(
            explained.outcome,
            grax_core::StatementOutcome::Plan { .. }
        ));

        let profiled = db
            .session()
            .run_statement_controlled_with_diagnostics(
                "PROFILE MATCH (a:Person {key: 1}) RETURN a",
                HashMap::new(),
                &token,
                None,
            )
            .unwrap();
        assert!(profiled.diagnostics.is_empty());

        let ddl = db
            .session()
            .run_statement_controlled_with_diagnostics(
                "CREATE INDEX ON :Person(key)",
                HashMap::new(),
                &token,
                None,
            )
            .unwrap();
        assert!(ddl.diagnostics.is_empty());
        assert!(matches!(
            ddl.outcome,
            grax_core::StatementOutcome::Ddl { .. }
        ));

        owned.close().unwrap();
    }

    /// Core-P6B R05: the reverse of the previous test's premise -- `EXPLAIN` over a statement that
    /// *does* contain a qualifying `CREATE` occurrence carries the real diagnostic, proving the
    /// `Explain` arm's `prepared.diagnostics` threading is not merely dead code that happens to see
    /// only empty collections in this file's other tests. `EXPLAIN` never executes, so this also
    /// confirms the diagnostic is a genuine bind-time fact, observable even when nothing commits.
    #[test]
    fn run_statement_controlled_with_diagnostics_explain_over_a_qualifying_create_carries_the_diagnostic(
    ) {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("diagnostics-explain-qualifying-create").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        let token = CancellationToken::new();
        db.session()
            .run("CREATE (:Person {key: 1})", HashMap::new())
            .unwrap();
        db.session()
            .run("CREATE (:Person {key: 2})", HashMap::new())
            .unwrap();

        let explained = db
            .session()
            .run_statement_controlled_with_diagnostics(
                "EXPLAIN MATCH (a:Person {key: 1}) CREATE (a)-[:KNOWS]->(b:Person {key: 2})",
                HashMap::new(),
                &token,
                None,
            )
            .unwrap();
        assert_eq!(explained.diagnostics.len(), 1);
        assert_eq!(
            explained.diagnostics[0].identity(),
            grax_core::DiagnosticIdentity::UnboundCreateNode
        );
        assert!(matches!(
            explained.outcome,
            grax_core::StatementOutcome::Plan { .. }
        ));

        // EXPLAIN never executes: no relationship was actually created.
        let rows = db
            .session()
            .run(
                "MATCH (x:Person {key: 1})-[:KNOWS]->(y:Person {key: 2}) RETURN y",
                HashMap::new(),
            )
            .unwrap();
        assert_eq!(
            rows.rows.len(),
            0,
            "EXPLAIN must not have executed the CREATE"
        );

        owned.close().unwrap();
    }

    /// The `Session`-side `EXPLAIN`-over-a-qualifying-`CREATE` test above has this exact `WriteTxn`
    /// counterpart because that test only exercises `Session`, and `WriteTxn`'s `Explain` arm
    /// threads diagnostics through a structurally different path (its own `prepare_statement` call
    /// against the transaction's own uncommitted view, not `Session`'s fresh read snapshot), so it
    /// needs its own proof rather than being assumed from `Session`'s.
    #[test]
    fn write_txn_run_statement_controlled_with_diagnostics_explain_over_a_qualifying_create_carries_the_diagnostic(
    ) {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("diagnostics-writetxn-explain-qualifying-create")
                .unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        let token = CancellationToken::new();
        db.session()
            .run("CREATE (:Person {key: 1})", HashMap::new())
            .unwrap();
        db.session()
            .run("CREATE (:Person {key: 2})", HashMap::new())
            .unwrap();

        let mut wtx = db.begin_write().unwrap();
        let explained = wtx
            .run_statement_controlled_with_diagnostics(
                "EXPLAIN MATCH (a:Person {key: 1}) CREATE (a)-[:KNOWS]->(b:Person {key: 2})",
                HashMap::new(),
                &token,
                None,
            )
            .unwrap();
        assert_eq!(explained.diagnostics.len(), 1);
        assert_eq!(
            explained.diagnostics[0].identity(),
            grax_core::DiagnosticIdentity::UnboundCreateNode
        );
        assert!(matches!(
            explained.outcome,
            grax_core::StatementOutcome::Plan { .. }
        ));

        // Check through the *same live, uncommitted* transaction before rollback -- checking only
        // after rollback would be vacuous, since rollback discards a real staged mutation too, not
        // just a correctly-non-executed EXPLAIN.
        let staged = wtx
            .run(
                "MATCH (x:Person {key: 1})-[:KNOWS]->(y:Person {key: 2}) RETURN y",
                HashMap::new(),
            )
            .unwrap();
        assert_eq!(
            staged.rows.len(),
            0,
            "EXPLAIN must not have staged the CREATE in the live transaction"
        );
        wtx.rollback();

        let rows = db
            .session()
            .run(
                "MATCH (x:Person {key: 1})-[:KNOWS]->(y:Person {key: 2}) RETURN y",
                HashMap::new(),
            )
            .unwrap();
        assert_eq!(
            rows.rows.len(),
            0,
            "EXPLAIN must not have executed the CREATE"
        );

        owned.close().unwrap();
    }

    /// Core-P6B R05: the `Profile` arm's diagnostics threading (captured from `PreparedStatement::
    /// diagnostics` before the profile executes) genuinely carries a real diagnostic too, not only
    /// `Explain`'s -- proven on `Session`, whose `Write`+`PROFILE` arm owns and commits a fresh
    /// auto-commit write, so this also confirms the diagnostic survives a real commit under
    /// `PROFILE`.
    #[test]
    fn run_statement_controlled_with_diagnostics_profile_over_a_qualifying_create_carries_the_diagnostic(
    ) {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("diagnostics-profile-qualifying-create").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        let token = CancellationToken::new();
        db.session()
            .run("CREATE (:Person {key: 1})", HashMap::new())
            .unwrap();
        db.session()
            .run("CREATE (:Person {key: 2})", HashMap::new())
            .unwrap();

        let profiled = db
            .session()
            .run_statement_controlled_with_diagnostics(
                "PROFILE MATCH (a:Person {key: 1}) CREATE (a)-[:KNOWS]->(b:Person {key: 2})",
                HashMap::new(),
                &token,
                None,
            )
            .unwrap();
        assert_eq!(profiled.diagnostics.len(), 1);
        assert_eq!(
            profiled.diagnostics[0].identity(),
            grax_core::DiagnosticIdentity::UnboundCreateNode
        );

        let rows = db
            .session()
            .run(
                "MATCH (x:Person {key: 1})-[:KNOWS]->(y:Person {key: 2}) RETURN y",
                HashMap::new(),
            )
            .unwrap();
        assert_eq!(
            rows.rows.len(),
            1,
            "PROFILE over a write executes and commits, unlike EXPLAIN"
        );

        owned.close().unwrap();
    }

    /// AC3, post-commit half: a token fired *inside* `on_commit_entry` cannot retroactively affect
    /// `WriteTxn::commit_with_entry`'s pre-commit check, which already ran and passed before
    /// `on_commit_entry` is ever invoked (`crates/grax-storage/src/db.rs`) — the call must return
    /// `Ok`, never a false `Cancelled`, and the mutation must be durable.
    #[test]
    fn controlled_facade_write_cancel_at_commit_entry_keeps_definitive_success() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("write-cancel-entry").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        let token = CancellationToken::new();
        let fired = AtomicUsize::new(0);

        let result = db.session().run_controlled_with_entry(
            "CREATE (:MarkerControlledWriteCommitEntry)",
            HashMap::new(),
            &token,
            None,
            || {
                fired.fetch_add(1, Ordering::SeqCst);
                token.cancel();
            },
        );
        assert!(
            result.is_ok(),
            "a token fired at commit-entry must not retroactively become Cancelled, got {result:?}"
        );
        assert_eq!(
            fired.load(Ordering::SeqCst),
            1,
            "the commit-entry hook must fire exactly once"
        );

        let rows = db
            .session()
            .run(
                "MATCH (n:MarkerControlledWriteCommitEntry) RETURN n",
                HashMap::new(),
            )
            .unwrap();
        assert_eq!(
            rows.rows.len(),
            1,
            "the mutation must be visible immediately after a definitive commit"
        );

        drop(owned);
        let reopened_owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::open(path)).unwrap();
        let reopened = reopened_owned.handle();
        let rows = reopened
            .session()
            .run(
                "MATCH (n:MarkerControlledWriteCommitEntry) RETURN n",
                HashMap::new(),
            )
            .unwrap();
        assert_eq!(
            rows.rows.len(),
            1,
            "the mutation must remain present after reopen"
        );
        reopened_owned.close().unwrap();
    }

    // ---- Phase 6 Slice 4a: `Database::schema()` ---------------------------------------------

    #[test]
    fn schema_empty_database_returns_zero_count_dictionaries() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("schema-empty").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();

        let schema = db.schema().unwrap();
        assert!(schema.value().labels.is_empty());
        assert!(schema.value().relationship_types.is_empty());
        assert!(schema.value().property_keys.is_empty());

        drop(schema);
        owned.close().unwrap();
    }

    #[test]
    fn schema_reflects_insertion_order_not_lexical_order() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("schema-order").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();

        let w = db.storage().begin_write().unwrap();
        w.intern_label("Zebra").unwrap();
        w.intern_label("Alpha").unwrap();
        w.intern_reltype("ZKNOWS").unwrap();
        w.intern_reltype("AKNOWS").unwrap();
        w.intern_propkey("zprop").unwrap();
        w.intern_propkey("aprop").unwrap();
        w.commit().unwrap();

        let schema = db.schema().unwrap();
        assert_eq!(schema.value().labels, vec!["Zebra", "Alpha"]);
        assert_eq!(schema.value().relationship_types, vec!["ZKNOWS", "AKNOWS"]);
        assert_eq!(schema.value().property_keys, vec!["zprop", "aprop"]);

        drop(schema);
        owned.close().unwrap();
    }

    /// AC3, the real proof: `admin_read`'s `SnapshotRead` is one MVCC snapshot, so a commit that lands
    /// *while that snapshot is still open* (between two enumeration calls made against it) must not
    /// be observed by either call. A test that only checks the value *after* `schema()` already
    /// returned (see `schema_snapshot_is_isolated_from_a_later_commit` below) cannot distinguish
    /// this from three independent per-call snapshots or a cached result — this test calls the
    /// private `admin_read` helper directly so the commit can land strictly between two calls
    /// sharing the same `&SnapshotRead`.
    #[test]
    fn admin_read_shares_one_snapshot_immune_to_a_commit_that_lands_mid_projection() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("admin-read-mid-commit-isolation").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();

        let w = db.storage().begin_write().unwrap();
        w.intern_label("Before").unwrap();
        w.commit().unwrap();

        let result = db
            .admin_read(|view, reservation| {
                let first = view.list_labels(reservation)?;
                // A second write transaction commits a new label while `view`'s snapshot is still
                // open. A genuinely isolated snapshot must not see it on a later read of the SAME
                // view.
                let w2 = db.storage().begin_write().unwrap();
                w2.intern_label("After").unwrap();
                w2.commit().unwrap();
                let second = view.list_labels(reservation)?;
                Ok((first, second))
            })
            .unwrap();

        assert_eq!(result.value().0, vec!["Before"]);
        assert_eq!(
            result.value().1,
            vec!["Before"],
            "the same open SnapshotRead must not observe a commit that landed while it was open"
        );

        drop(result);
        owned.close().unwrap();
    }

    /// AC3, secondary check: a `SchemaView` already returned by `schema()` must not observe a
    /// commit that lands after `schema()` itself returned. Weaker than the test above (any
    /// already-materialized value would pass this, snapshot-based or not) but still a real
    /// regression guard on the returned value's immutability.
    #[test]
    fn schema_snapshot_is_isolated_from_a_later_commit() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("schema-snapshot-isolated").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();

        let w = db.storage().begin_write().unwrap();
        w.intern_label("Before").unwrap();
        w.commit().unwrap();

        let schema = db.schema().unwrap();
        assert_eq!(schema.value().labels, vec!["Before"]);

        let w = db.storage().begin_write().unwrap();
        w.intern_label("After").unwrap();
        w.commit().unwrap();

        // The already-returned projection must be unaffected by the commit above.
        assert_eq!(schema.value().labels, vec!["Before"]);

        drop(schema);
        owned.close().unwrap();
    }

    #[test]
    fn schema_reservation_accounting_charges_and_releases_on_drop() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("schema-reservation-accounting").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();

        let w = db.storage().begin_write().unwrap();
        w.intern_label("Charged").unwrap();
        w.commit().unwrap();

        let baseline = db.governor().in_use_by(MemoryOwner::Query);
        let schema = db.schema().unwrap();
        assert!(
            db.governor().in_use_by(MemoryOwner::Query) > baseline,
            "a populated schema must charge a nonzero Query reservation while retained"
        );
        drop(schema);
        assert_eq!(
            db.governor().in_use_by(MemoryOwner::Query),
            baseline,
            "dropping the AdminRead must release its charge in full"
        );

        owned.close().unwrap();
    }

    /// A local no-op [`grax_storage::EffectsSink`] for test construction only.
    /// `grax_storage::NoopEffectsSink` itself is not re-exported past the crate boundary (only the
    /// `EffectsSink` trait is), so this story's resource-refusal test -- which must call
    /// `grax_storage::Database::create_with_config` directly to supply a custom `MemoryConfig` --
    /// defines its own trivial discard-everything sink rather than widening `grax-storage`'s public
    /// surface for a test-only need.
    struct DiscardEffects;
    impl grax_storage::EffectsSink for DiscardEffects {
        fn consume(&self, _effects: grax_storage::CommitEffects) {}
    }

    /// Write limits whose lane (4 MiB) fits the tests' 8 MiB ceiling beside their 2 MiB store cache and
    /// the 1 MiB dictionary floor; the 256 MiB default lane would be refused at create.
    fn small_lane_limits() -> WriteLimits {
        WriteLimits {
            max_write_bytes: 4 << 20,
            ..WriteLimits::default()
        }
    }

    /// AC5: a governor refusal partway through `schema()` must release every byte already charged
    /// by the calls that succeeded *before* the failing one -- a genuine partial-charge unwind, not
    /// merely a call that fails before charging anything. Seeds one label ("X") and one relationship
    /// type ("Y") so `list_labels` fully succeeds (charging `size_of::<String>() + "X".len()` = 25
    /// bytes on a 64-bit target: 24 for the one-entry `Vec<String>` capacity, 1 for the name itself)
    /// before `list_relationship_types`'s own first `try_grow(24)` (its own one-entry `Vec<String>`
    /// capacity charge) fails -- constructed via the same tiny-`MemoryConfig` technique
    /// `grax-storage`'s own `memory_config_valid_reserves_store_cache_from_the_stated_ceiling` test
    /// already establishes, plus a synthetic reservation that leaves exactly 30 bytes of headroom:
    /// enough for `list_labels`'s 25, not enough for `list_relationship_types`'s next 24.
    #[test]
    fn schema_resource_refusal_releases_partial_charge_and_produces_no_result() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("schema-resource-refusal").unwrap(),
        );
        let memory = grax_storage::MemoryConfig {
            total_ceiling: 32 << 20,
            store_cache: 16 << 20,
            write_buffer_percent: grax_storage::MemoryConfig::DEFAULT_WRITE_BUFFER_PERCENT,
            thresholds: grax_storage::PressureThresholds::default(),
        };
        let owned = OwnedTemporaryDatabase::create(&authority, |path| {
            let storage = grax_storage::Database::create_with_config(
                path,
                small_lane_limits(),
                memory,
                Box::new(DiscardEffects),
            )?;
            Database::from_storage_for_test(storage)
        })
        .unwrap();
        let db = owned.handle();

        let w = db.storage().begin_write().unwrap();
        w.intern_label("X").unwrap();
        w.intern_reltype("Y").unwrap();
        w.commit().unwrap();

        let mut hog = db.governor().try_reserve(MemoryOwner::Query, 0).unwrap();
        let headroom = db.governor().cap() - db.governor().in_use();
        const SLACK: usize = 30; // 25 for list_labels to fully succeed, 5 left (< 24) to fail next.
        hog.try_grow(headroom - SLACK).unwrap();
        let pinned_use = db.governor().in_use();

        let result = db.schema();
        let err = result.expect_err("an exhausted governor must fail schema()");
        assert!(
            matches!(err, Error::Storage(grax_storage::StorageError::Resource(_))),
            "expected the exact nested source Storage(Resource(_)), got {err:?}"
        );

        assert_eq!(
            db.governor().in_use_by(MemoryOwner::Query),
            hog.bytes(),
            "the failed schema() call must release list_labels' own already-charged 25 bytes, \
             leaking nothing beyond the hog's own charge"
        );
        assert_eq!(
            db.governor().in_use(),
            pinned_use,
            "the failed schema() call must not have changed total usage at all, net of its own \
             charge-then-release"
        );

        drop(hog);
        assert_eq!(
            db.governor().in_use(),
            db.governor().cap() - headroom,
            "dropping the hog must return the governor to its pre-hog baseline"
        );

        owned.close().unwrap();
    }

    // ---- Phase 6 Slice 4a, Story 2: `Database::indexes()` ------------------------------------

    #[test]
    fn indexes_empty_database_returns_zero_count() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("indexes-empty").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();

        let indexes = db.indexes().unwrap();
        assert!(indexes.value().is_empty());

        drop(indexes);
        owned.close().unwrap();
    }

    /// AC2: the returned descriptor's label/property/index_id/generation are cross-validated
    /// against the `IndexRegistration` `create_index_named` itself returned -- never hardcoded
    /// literal ids, which would be brittle against unrelated allocator changes.
    #[test]
    fn indexes_resolves_label_and_property_names_and_catalog_metadata() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("indexes-resolve").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        db.begin_shutdown();
        db.join().unwrap();

        let registration = db.storage().create_index_named("Person", "age").unwrap();

        let indexes = db.indexes().unwrap();
        assert_eq!(indexes.value().len(), 1);
        let descriptor = &indexes.value()[0];
        assert_eq!(descriptor.label, "Person");
        assert_eq!(descriptor.property, "age");
        assert_eq!(descriptor.index_id, registration.record.index_id.get());
        assert_eq!(descriptor.generation, registration.record.generation.get());
        assert_eq!(descriptor.state, crate::IndexState::Building);

        drop(indexes);
        owned.close().unwrap();
    }

    /// AC2: the returned order follows ascending `(label_id, prop_id)` -- neither alphabetical
    /// name order nor index-creation order. "Zebra" is interned before "Alpha" (so it gets the
    /// smaller `LabelId`), but the *Alpha* index is created first and the *Zebra* index second;
    /// the result must still list Zebra's index first.
    #[test]
    fn indexes_reflects_ascending_label_prop_order_not_creation_order() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("indexes-order").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        db.begin_shutdown();
        db.join().unwrap();

        let w = db.storage().begin_write().unwrap();
        w.intern_label("Zebra").unwrap();
        w.intern_label("Alpha").unwrap();
        w.intern_propkey("prop").unwrap();
        w.commit().unwrap();

        // Alpha's index is registered first, Zebra's second -- the opposite of both alphabetical
        // and label-id order.
        db.storage().create_index_named("Alpha", "prop").unwrap();
        db.storage().create_index_named("Zebra", "prop").unwrap();

        let indexes = db.indexes().unwrap();
        assert_eq!(indexes.value().len(), 2);
        assert_eq!(
            indexes.value()[0].label,
            "Zebra",
            "Zebra has the smaller LabelId (interned first) and must sort first, regardless of \
             alphabetical or creation order"
        );
        assert_eq!(indexes.value()[1].label, "Alpha");

        drop(indexes);
        owned.close().unwrap();
    }

    /// AC3, the real proof (mirrors `admin_read_shares_one_snapshot_immune_to_a_commit_that_lands_mid_projection`
    /// for `list_labels`, but exercises `list_index_definitions` -- a genuinely different code
    /// path): a second `CREATE INDEX` commits strictly *between* two `list_index_definitions`
    /// calls sharing the same `&SnapshotRead`, and the later call must not observe it.
    #[test]
    fn admin_read_index_projection_shares_one_snapshot_immune_to_a_commit_that_lands_mid_projection(
    ) {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("admin-read-index-mid-commit-isolation").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        db.begin_shutdown();
        db.join().unwrap();

        db.storage().create_index_named("Before", "prop").unwrap();

        let result = db
            .admin_read(|view, reservation| {
                let first = view.list_index_definitions(reservation)?;
                db.storage().create_index_named("After", "prop").unwrap();
                let second = view.list_index_definitions(reservation)?;
                Ok((first.len(), second.len()))
            })
            .unwrap();

        assert_eq!(result.value().0, 1);
        assert_eq!(
            result.value().1,
            1,
            "the same open SnapshotRead must not observe an index committed while it was open"
        );

        drop(result);
        owned.close().unwrap();
    }

    #[test]
    fn indexes_reservation_accounting_charges_and_releases_on_drop() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("indexes-reservation-accounting").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        db.begin_shutdown();
        db.join().unwrap();
        db.storage().create_index_named("Person", "age").unwrap();

        let baseline = db.governor().in_use_by(MemoryOwner::Query);
        let indexes = db.indexes().unwrap();
        assert!(
            db.governor().in_use_by(MemoryOwner::Query) > baseline,
            "a populated index listing must charge a nonzero Query reservation while retained"
        );
        drop(indexes);
        assert_eq!(
            db.governor().in_use_by(MemoryOwner::Query),
            baseline,
            "dropping the AdminRead must release its charge in full"
        );

        owned.close().unwrap();
    }

    /// AC5: a definition whose LABEL id has no dictionary name is a dangling mapping, surfacing as
    /// `StorageError::Corrupt` -- never silently skipped or defaulted. This is genuinely reachable
    /// through the public API: unlike `create_index_named` (which interns both names in the same
    /// transaction), the numeric-id `create_index` performs no dictionary validation at all -- the
    /// existing `grax-storage` test `prune_never_removes_an_active_job_even_if_it_is_the_oldest`
    /// (`crates/grax-storage/tests/index_job_history.rs`) already registers
    /// `LabelId(99)`/`PropKeyId(99)` on a completely fresh database with the same technique used
    /// here.
    #[test]
    fn indexes_dangling_label_dictionary_name_is_corrupt() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("indexes-dangling-label").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        db.begin_shutdown();
        db.join().unwrap();

        let w = db.storage().begin_write().unwrap();
        let prop = w.intern_propkey("age").unwrap();
        w.commit().unwrap();
        // A never-interned LabelId paired with a genuinely interned PropKeyId.
        db.storage().create_index(LabelId(999_999), prop).unwrap();

        let err = db
            .indexes()
            .expect_err("a dangling label dictionary mapping must fail indexes()");
        assert!(
            matches!(err, Error::Storage(grax_storage::StorageError::Corrupt(_))),
            "expected the exact nested source Storage(Corrupt(_)), got {err:?}"
        );

        owned.close().unwrap();
    }

    /// AC5: the same as above, but for the PROPERTY id -- a distinct, independently-taken branch
    /// in `indexes()`'s own resolution loop.
    #[test]
    fn indexes_dangling_property_dictionary_name_is_corrupt() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("indexes-dangling-property").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        db.begin_shutdown();
        db.join().unwrap();

        let w = db.storage().begin_write().unwrap();
        let label = w.intern_label("Person").unwrap();
        w.commit().unwrap();
        // A genuinely interned LabelId paired with a never-interned PropKeyId.
        db.storage()
            .create_index(label, PropKeyId(999_999))
            .unwrap();

        let err = db
            .indexes()
            .expect_err("a dangling property dictionary mapping must fail indexes()");
        assert!(
            matches!(err, Error::Storage(grax_storage::StorageError::Corrupt(_))),
            "expected the exact nested source Storage(Corrupt(_)), got {err:?}"
        );

        owned.close().unwrap();
    }

    /// AC5: a governor refusal partway through `indexes()` must release every byte already charged
    /// by the calls that succeeded *before* the failing one. Seeds two index definitions (on two
    /// distinct single-character label/property pairs) and leaves exactly 200 bytes of governor
    /// slack, empirically derived from this workspace's own byte-charging formulas
    /// (`std::mem::size_of::<IndexDefinitionRow>()` = 20, `std::mem::size_of::<IndexDescriptorView>()`
    /// = 64, `std::mem::size_of::<String>()` = 24 on this target -- confirmed via a local
    /// `cargo test -- --nocapture` size probe, not guessed):
    ///
    /// - `list_index_definitions` for 2 entries: `collect_index_defs`'s own internal `quad(2*16=32)`
    ///   charge is retained (not shrunk) through the rest of the function; `rows(2*20=40)` grows on
    ///   top of that, running total 72. Phase 2's `charged_index_state` then reserves and
    ///   immediately releases one small transient encoded-`CatalogRow` charge per entry (a handful
    ///   of bytes each, momentary and non-cumulative -- released before the next entry's own charge,
    ///   so it never coexists with a peer). This transient blip is comfortably absorbed by the slack
    ///   remaining below 200 and never becomes the failure point; it is noted here only so this
    ///   comment doesn't silently omit a real intermediate charge. Once phase 2 finishes,
    ///   `list_index_definitions` drops its internal quad `Vec` and shrinks the 32-byte quad charge
    ///   back off, netting to a **traveling** charge of 40 on the return value.
    /// - This story's own `descriptors_cap` grow: `2 * 64 = 128`. Running total 168, comfortably
    ///   under 200 -- **succeeds**.
    /// - The first label name ("A", 1 byte): `1 + 24 = 25`. Running total 193 -- **succeeds** (7
    ///   bytes of slack left).
    /// - The first property name ("a", 1 byte): needs another 25, but only 7 remain --
    ///   **fails here**, after three real, successful charging steps already landed on the same
    ///   reservation. The assertions below destructure the resulting `ResourceLimit` and check its
    ///   `requested`/`cap`/`in_use` fields directly, so this test would fail (not just
    ///   coincidentally pass) if the failure point ever shifted to a different call.
    #[test]
    fn indexes_resource_refusal_releases_partial_charge_and_produces_no_result() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("indexes-resource-refusal").unwrap(),
        );
        let memory = grax_storage::MemoryConfig {
            total_ceiling: 32 << 20,
            store_cache: 16 << 20,
            write_buffer_percent: grax_storage::MemoryConfig::DEFAULT_WRITE_BUFFER_PERCENT,
            thresholds: grax_storage::PressureThresholds::default(),
        };
        let owned = OwnedTemporaryDatabase::create(&authority, |path| {
            let storage = grax_storage::Database::create_with_config(
                path,
                small_lane_limits(),
                memory,
                Box::new(DiscardEffects),
            )?;
            Database::from_storage_for_test(storage)
        })
        .unwrap();
        let db = owned.handle();
        db.begin_shutdown();
        db.join().unwrap();

        db.storage().create_index_named("A", "a").unwrap();
        db.storage().create_index_named("B", "b").unwrap();

        let mut hog = db.governor().try_reserve(MemoryOwner::Query, 0).unwrap();
        let headroom = db.governor().cap() - db.governor().in_use();
        const SLACK: usize = 200;
        hog.try_grow(headroom - SLACK).unwrap();
        let pinned_use = db.governor().in_use();

        let result = db.indexes();
        let err = result.expect_err("an exhausted governor must fail indexes()");
        let Error::Storage(grax_storage::StorageError::Resource(limit)) = &err else {
            panic!("expected the exact nested source Storage(Resource(_)), got {err:?}");
        };
        assert_eq!(
            limit.requested, 25,
            "expected the failure at the property name's own 25-byte charge (1 for \"a\".len() + \
             24 for size_of::<String>()), not some other call"
        );
        assert_eq!(
            limit.cap - limit.in_use,
            7,
            "expected exactly 7 bytes of slack to remain at the moment of failure -- the property \
             name's 25-byte request against that 7-byte remainder is what proves the failure landed \
             specifically after list_index_definitions (40), descriptors_cap (128), and the label \
             name (25) had already succeeded, not merely 'some resource error occurred somewhere'"
        );

        assert_eq!(
            db.governor().in_use_by(MemoryOwner::Query),
            hog.bytes(),
            "the failed indexes() call must release every byte the three successful steps \
             already charged, leaking nothing beyond the hog's own charge"
        );
        assert_eq!(
            db.governor().in_use(),
            pinned_use,
            "the failed indexes() call must not have changed total usage at all, net of its own \
             charge-then-release"
        );

        drop(hog);
        assert_eq!(
            db.governor().in_use(),
            db.governor().cap() - headroom,
            "dropping the hog must return the governor to its pre-hog baseline"
        );

        owned.close().unwrap();
    }

    // ---- Phase 6 Slice 4b: `Database::index_job()` -------------------------------------------

    #[test]
    fn index_job_reports_building_state_for_an_undriven_create_job() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("index-job-building").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        db.begin_shutdown();
        db.join().unwrap();

        let registration = db.storage().create_index_named("Person", "age").unwrap();

        let admin = db.index_job(registration.job_id.get()).unwrap();
        let view = admin.value().as_ref().expect("job must exist");
        assert_eq!(view.state, grax_core::IndexJobState::Building);
        assert_eq!(view.kind, grax_storage::JobKind::Create);

        drop(admin);
        owned.close().unwrap();
    }

    #[test]
    fn index_job_reports_dropping_state_for_an_undriven_drop_job() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("index-job-dropping").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        db.begin_shutdown();
        db.join().unwrap();

        let registration = db.storage().create_index_named("Person", "age").unwrap();
        loop {
            let outcome = db
                .storage()
                .run_index_job_segment(registration.job_id, 100)
                .unwrap();
            if outcome != grax_storage::SegmentOutcome::Progressed {
                break;
            }
        }

        let drop_registration = db
            .storage()
            .drop_index_registered(registration.record.label, registration.record.prop)
            .unwrap();

        let admin = db.index_job(drop_registration.job_id.get()).unwrap();
        let view = admin.value().as_ref().expect("job must exist");
        assert_eq!(view.state, grax_core::IndexJobState::Dropping);
        assert_eq!(view.kind, grax_storage::JobKind::Drop);

        drop(admin);
        owned.close().unwrap();
    }

    #[test]
    fn index_job_reports_online_state_after_a_completed_backfill() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("index-job-online").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        db.begin_shutdown();
        db.join().unwrap();

        let registration = db.storage().create_index_named("Person", "age").unwrap();
        loop {
            let outcome = db
                .storage()
                .run_index_job_segment(registration.job_id, 100)
                .unwrap();
            if outcome != grax_storage::SegmentOutcome::Progressed {
                break;
            }
        }

        let admin = db.index_job(registration.job_id.get()).unwrap();
        let view = admin.value().as_ref().expect("job must exist");
        assert_eq!(view.state, grax_core::IndexJobState::Online);

        drop(admin);
        owned.close().unwrap();
    }

    /// AC3: a `FAILED` fixture must expose BOTH its retained error and its retained progress.
    /// Constructed via the direct `set_index_job` overwrite (the same technique
    /// `crates/grax-storage/tests/phase5_ddl.rs`'s own
    /// `index_job_projection_charges_the_error_string_bytes` test already establishes) rather than
    /// a real backfill failure, so both fields are known, deterministic values -- not whatever a
    /// real unencodable-value backfill happens to leave behind.
    #[test]
    fn index_job_reports_failed_state_with_retained_error_and_progress() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("index-job-failed").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        db.begin_shutdown();
        db.join().unwrap();

        let registration = db.storage().create_index_named("Person", "age").unwrap();
        let w = db.storage().begin_write().unwrap();
        w.set_index_job(
            registration.job_id,
            &grax_storage::JobRecord {
                status: grax_storage::JobStatus::Failed,
                error: Some("value cannot be encoded".to_string()),
                progress: Some(7),
                ..registration.record.clone()
            },
        )
        .unwrap();
        w.commit().unwrap();

        let admin = db.index_job(registration.job_id.get()).unwrap();
        let view = admin.value().as_ref().expect("job must exist");
        assert_eq!(view.state, grax_core::IndexJobState::Failed);
        assert_eq!(view.error.as_deref(), Some("value cannot be encoded"));
        assert_eq!(view.progress, Some(7));

        drop(admin);
        owned.close().unwrap();
    }

    /// AC3: a `CANCELLED` job (a create job superseded by a drop while still `Building`) remains
    /// queryable while its terminal history row is retained.
    #[test]
    fn index_job_reports_cancelled_state_for_a_dropped_building_job() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("index-job-cancelled").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        db.begin_shutdown();
        db.join().unwrap();

        let registration = db.storage().create_index_named("Person", "age").unwrap();
        let create_job = registration.job_id;
        db.storage()
            .drop_index_registered(registration.record.label, registration.record.prop)
            .unwrap();

        let admin = db.index_job(create_job.get()).unwrap();
        let view = admin.value().as_ref().expect("job must exist");
        assert_eq!(view.state, grax_core::IndexJobState::Cancelled);
        assert_eq!(view.kind, grax_storage::JobKind::Create);

        drop(admin);
        owned.close().unwrap();
    }

    /// AC3: a `REMOVED` job (a drop cleanup driven to completion) remains queryable while its
    /// terminal history row is retained.
    #[test]
    fn index_job_reports_removed_state_after_a_completed_drop_cleanup() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("index-job-removed").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        db.begin_shutdown();
        db.join().unwrap();

        let registration = db.storage().create_index_named("Person", "age").unwrap();
        loop {
            let outcome = db
                .storage()
                .run_index_job_segment(registration.job_id, 100)
                .unwrap();
            if outcome != grax_storage::SegmentOutcome::Progressed {
                break;
            }
        }

        let drop_registration = db
            .storage()
            .drop_index_registered(registration.record.label, registration.record.prop)
            .unwrap();
        loop {
            let outcome = db
                .storage()
                .run_index_job_segment(drop_registration.job_id, 100)
                .unwrap();
            if outcome != grax_storage::SegmentOutcome::Progressed {
                break;
            }
        }

        let admin = db.index_job(drop_registration.job_id.get()).unwrap();
        let view = admin.value().as_ref().expect("job must exist");
        assert_eq!(view.state, grax_core::IndexJobState::Removed);
        assert_eq!(view.kind, grax_storage::JobKind::Drop);

        drop(admin);
        owned.close().unwrap();
    }

    /// AC2: every field is populated from the real registration, cross-validated rather than
    /// hardcoded, and absent progress/error render as `None`, never invented.
    #[test]
    fn index_job_resolves_target_names_and_metadata() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("index-job-resolve").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        db.begin_shutdown();
        db.join().unwrap();

        let registration = db.storage().create_index_named("Person", "age").unwrap();

        let admin = db.index_job(registration.job_id.get()).unwrap();
        let view = admin.value().as_ref().expect("job must exist");
        assert_eq!(view.job_id, registration.job_id.get());
        assert_eq!(view.label, "Person");
        assert_eq!(view.property, "age");
        assert_eq!(view.index_id, registration.record.index_id.get());
        assert_eq!(view.generation, registration.record.generation.get());
        assert_eq!(view.kind, grax_storage::JobKind::Create);
        assert_eq!(view.state, grax_core::IndexJobState::Building);
        assert_eq!(view.progress, None);
        assert_eq!(view.error, None);

        drop(admin);
        owned.close().unwrap();
    }

    /// AC4: a never-registered job id is an ordinary `None`, not an error -- the same normal
    /// not-found outcome a genuinely pruned id also produces (proved directly, not merely inferred
    /// from this code path, by
    /// `crates/grax-cli/tests/local_open_dispatch.rs::index_job_command_reports_not_found_for_a_genuinely_pruned_id`,
    /// added in Story 6.4b-S2). Testing the pruning *mechanism* itself (retention-bound selection,
    /// ordering, exact count) remains out of scope -- `grax-storage`'s own `index_job_history.rs`
    /// suite already covers that.
    #[test]
    fn index_job_returns_none_for_a_never_existing_id() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("index-job-none").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();

        let admin = db.index_job(999_999).unwrap();
        assert!(admin.value().is_none());

        drop(admin);
        owned.close().unwrap();
    }

    /// A dangling LABEL dictionary mapping is `Corrupt`, reachable through the public API exactly
    /// like sub-slice 4a's own corrected precedent: the numeric-id `create_index` performs no
    /// dictionary validation at all.
    #[test]
    fn index_job_dangling_label_dictionary_name_is_corrupt() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("index-job-dangling-label").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        db.begin_shutdown();
        db.join().unwrap();

        let w = db.storage().begin_write().unwrap();
        let prop = w.intern_propkey("age").unwrap();
        w.commit().unwrap();
        let job_id = db.storage().create_index(LabelId(999_999), prop).unwrap();

        let err = db
            .index_job(job_id.get())
            .expect_err("a dangling label dictionary mapping must fail index_job()");
        assert!(
            matches!(err, Error::Storage(grax_storage::StorageError::Corrupt(_))),
            "expected the exact nested source Storage(Corrupt(_)), got {err:?}"
        );

        owned.close().unwrap();
    }

    /// The same as above, but for the PROPERTY id -- a distinct, independently-taken branch inside
    /// `index_job_projection`'s own name resolution.
    #[test]
    fn index_job_dangling_property_dictionary_name_is_corrupt() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("index-job-dangling-property").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        db.begin_shutdown();
        db.join().unwrap();

        let w = db.storage().begin_write().unwrap();
        let label = w.intern_label("Person").unwrap();
        w.commit().unwrap();
        let job_id = db
            .storage()
            .create_index(label, PropKeyId(999_999))
            .unwrap();

        let err = db
            .index_job(job_id.get())
            .expect_err("a dangling property dictionary mapping must fail index_job()");
        assert!(
            matches!(err, Error::Storage(grax_storage::StorageError::Corrupt(_))),
            "expected the exact nested source Storage(Corrupt(_)), got {err:?}"
        );

        owned.close().unwrap();
    }

    #[test]
    fn index_job_reservation_accounting_charges_and_releases_on_drop() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("index-job-reservation-accounting").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        db.begin_shutdown();
        db.join().unwrap();
        let registration = db.storage().create_index_named("Person", "age").unwrap();

        let baseline = db.governor().in_use_by(MemoryOwner::Query);
        let admin = db.index_job(registration.job_id.get()).unwrap();
        assert!(
            db.governor().in_use_by(MemoryOwner::Query) > baseline,
            "a populated job lookup must charge a nonzero Query reservation while retained"
        );
        drop(admin);
        assert_eq!(
            db.governor().in_use_by(MemoryOwner::Query),
            baseline,
            "dropping the AdminRead must release its charge in full"
        );

        owned.close().unwrap();
    }

    /// One-snapshot proof (the sub-slice's own "Failure/concurrency/durability concerns" text: "the
    /// command reports the coherent state/progress/error tuple it actually read" -- not one of the
    /// five numbered ACs, which cover state rendering, identification, FAILED/CANCELLED/REMOVED
    /// retention, argument validation, and the sole conversion source respectively): commits a
    /// second, unrelated job registration strictly BETWEEN two `index_job_projection` calls sharing
    /// the same `&SnapshotRead`, then looks up the NEWLY committed
    /// job's own id (not the original one) through that same still-open view and asserts it is
    /// `None` -- proving the view genuinely didn't observe the commit, not merely that an unrelated
    /// job's own already-fixed status happened to read the same both times (a round-1 review
    /// finding: the original version of this test queried only the original, never-mutated job id
    /// on both reads, which would have passed even with zero snapshot isolation at all) --
    /// mirroring `admin_read_shares_one_snapshot_immune_to_a_commit_that_lands_mid_projection`
    /// (schema) and
    /// `admin_read_index_projection_shares_one_snapshot_immune_to_a_commit_that_lands_mid_projection`
    /// (indexes), but exercising `index_job_projection`'s own distinct code path.
    #[test]
    fn admin_read_index_job_projection_shares_one_snapshot_immune_to_a_commit_that_lands_mid_projection(
    ) {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("admin-read-index-job-mid-commit-isolation").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        db.begin_shutdown();
        db.join().unwrap();

        let registration = db.storage().create_index_named("Person", "age").unwrap();
        let job_id = registration.job_id;

        let result = db
            .admin_read(|view, reservation| {
                let original = view.index_job_projection(job_id.get(), reservation)?;
                // A second, unrelated job commits while `view`'s snapshot is still open.
                let new_registration = db.storage().create_index_named("Company", "size").unwrap();
                let new_seen_through_old_view =
                    view.index_job_projection(new_registration.job_id.get(), reservation)?;
                Ok((
                    original.map(|p| p.record.status),
                    new_seen_through_old_view.is_some(),
                ))
            })
            .unwrap();

        assert_eq!(result.value().0, Some(grax_storage::JobStatus::Building));
        assert!(
            !result.value().1,
            "the same open SnapshotRead must not observe a job committed while it was still open"
        );

        drop(result);
        owned.close().unwrap();
    }

    /// Resource refusal (the sub-slice's own concerns text: "resource... failures emit no partial
    /// status" -- not AC5, which is specifically about the sole authoritative state-conversion
    /// source): a governor refusal partway through `index_job()` must release every
    /// byte already charged by whatever succeeded first. See the doc comment on
    /// `indexes_resource_refusal_releases_partial_charge_and_produces_no_result` for the general
    /// technique. Exact arithmetic for one job with single-character label/property names ("A"/
    /// "a"), derived directly from `index_job_projection`'s own implementation
    /// (`crates/grax-storage/src/lib.rs`), not guessed:
    /// - `charged_decode_job` charges the job record's encoded `raw_len` transiently, then shrinks
    ///   back to `record.error.len()` = 0 (this job's `error` is `None`) -- net contribution: 0,
    ///   though its own momentary peak must still fit in the slack.
    /// - The label name charge ("A"): `1 + size_of::<String>() (24)` = 25 bytes -- succeeds first.
    /// - The property name charge ("a"): needs another 25 bytes. With 40 bytes of total slack and
    ///   25 already spent on the label, only 15 remain -- **fails here**, after two real
    ///   preceding steps (the record decode's transient peak, and the label charge) already
    ///   succeeded.
    #[test]
    fn index_job_resource_refusal_releases_partial_charge_and_produces_no_result() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("index-job-resource-refusal").unwrap(),
        );
        let memory = grax_storage::MemoryConfig {
            total_ceiling: 32 << 20,
            store_cache: 16 << 20,
            write_buffer_percent: grax_storage::MemoryConfig::DEFAULT_WRITE_BUFFER_PERCENT,
            thresholds: grax_storage::PressureThresholds::default(),
        };
        let owned = OwnedTemporaryDatabase::create(&authority, |path| {
            let storage = grax_storage::Database::create_with_config(
                path,
                small_lane_limits(),
                memory,
                Box::new(DiscardEffects),
            )?;
            Database::from_storage_for_test(storage)
        })
        .unwrap();
        let db = owned.handle();
        db.begin_shutdown();
        db.join().unwrap();

        let registration = db.storage().create_index_named("A", "a").unwrap();

        let mut hog = db.governor().try_reserve(MemoryOwner::Query, 0).unwrap();
        let headroom = db.governor().cap() - db.governor().in_use();
        const SLACK: usize = 40;
        hog.try_grow(headroom - SLACK).unwrap();
        let pinned_use = db.governor().in_use();

        let result = db.index_job(registration.job_id.get());
        let err = result.expect_err("an exhausted governor must fail index_job()");
        let Error::Storage(grax_storage::StorageError::Resource(limit)) = &err else {
            panic!("expected the exact nested source Storage(Resource(_)), got {err:?}");
        };
        assert_eq!(
            limit.requested, 25,
            "expected the failure at the property name's own 25-byte charge (1 for \"a\".len() + \
             24 for size_of::<String>()), after the job record's own transient charge fully shrank \
             back to 0 (no retained error heap) and the label name's own 25-byte charge succeeded"
        );
        assert_eq!(
            limit.cap - limit.in_use,
            15,
            "expected exactly 15 bytes of slack to remain at the moment of failure (40 total \
             slack minus the label name's already-succeeded 25-byte charge)"
        );

        assert_eq!(
            db.governor().in_use_by(MemoryOwner::Query),
            hog.bytes(),
            "the failed index_job() call must leak no charge beyond the hog's own"
        );
        assert_eq!(
            db.governor().in_use(),
            pinned_use,
            "the failed index_job() call must not have changed total usage at all, net of its own \
             charge-then-release"
        );

        drop(hog);
        assert_eq!(
            db.governor().in_use(),
            db.governor().cap() - headroom,
            "dropping the hog must return the governor to its pre-hog baseline"
        );

        owned.close().unwrap();
    }
}
