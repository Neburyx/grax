//! The embedded [`crate::backend::Backend`] implementation (Phase 6 Slice 5, Stories 8-16): the
//! only implementation this sub-slice adds. `EmbeddedBackend<'db>` *borrows* an already-open
//! [`grax::Database`] (via [`open_database`], the one place this crate calls `grax::Database::open`
//! in production code) and holds `Option<grax::WriteTxn<'db>>` in a [`RefCell`] -- interior
//! mutability because every `Backend` method takes `&self`. It does *not* own the database (an
//! owned-plus-borrowing-into-itself struct would be self-referential, which safe Rust cannot
//! express directly): the caller constructs `EmbeddedBackend::new(&database)` borrowing an
//! already-owned database value, so the transaction can borrow the identical lifetime without
//! `EmbeddedBackend` borrowing from itself.
//!
//! `statement_worker` is a child module of this one (not a crate-root sibling): its production
//! spawn entry point, `spawn_execution_worker`, is `pub(super)` -- adapter-private, reachable only
//! from within this module -- so nothing outside `embedded_backend` can bypass [`Backend`] and reach
//! the concrete worker directly. [`WorkerSlot`] and [`WorkerOutcome`] stay shell-visible (re-exported
//! below) since `main.rs` still owns and drains a `WorkerSlot` directly, and matches on
//! `WorkerOutcome` after joining one.
//!
//! **Who owns the database value and where `EmbeddedBackend::new` is actually called** (Phase 6
//! Slice 5, sub-slice 5d, Story 2a): `main()` never holds a raw `grax::Database`, nor calls
//! `EmbeddedBackend::new` itself -- it holds [`OpenedDatabase`] (by way of its own `PreparedTarget`
//! enum), a newtype defined in this module specifically so `main.rs`'s own production code can own a
//! database value without spelling `grax::Database` as a concrete type anywhere in its own source
//! (`crates/grax-cli/tests/backend_boundary.rs`'s Story 24 invariant scans production code only --
//! `#[cfg(test)]` fixture code across the crate is exempt and unaffected, and keeps
//! constructing/operating on a `grax::Database` directly for its own setup via the still-unwrapped
//! [`open_database`], as it always has). [`open_prepared_database`] opens one for `main()`'s own
//! `PreparedTarget::Embedded` variant; [`OpenedDatabase::visit`] is the one place
//! `EmbeddedBackend::new(&database)` is actually called today, constructing the adapter fresh for
//! the caller's one target visit and lending it by reference. The `Backend` trait deliberately never
//! exposes a raw `grax::Database` (that would defeat its own backend-neutrality), so this crate has
//! no accessor for it on `EmbeddedBackend` at all. Administration (`:schema`/`:indexes`/`:index-job`,
//! Phase 6 Slice 5 Stories 11-13) is fully migrated: each method below copies its `AdminRead<...>`
//! projection into the canonical `grax_wire` DTO while the projection is still alive (`AdminRead<T>`
//! itself holds no live storage view, only the already-materialized `T` plus a memory reservation,
//! so this is a plain conversion, not a lifetime-sensitive one), then lets the `AdminRead` drop.
//! Shutdown (Phase 6 Slice 5, Story 16) is fully migrated too: [`Backend::shutdown`] is the sole
//! remaining `grax::Database::begin_shutdown`/`join` call in this crate's own production/shared-
//! shell code. `main.rs` calls it under two conventions (Phase 6 Slice 5, sub-slice 5d, Story 4 adds
//! the second; see [`Backend::shutdown`]'s own doc comment for the full contract): a real process
//! exit, where the caller has already marked the cancellation registry `ShuttingDown` and joined any
//! in-flight statement worker first; or a serial target switch (`attempt_switch`), which deliberately
//! does neither, since the shell itself is not exiting and dispatch's own synchronous/serial nature
//! already guarantees nothing is in flight at the point a switch can be requested.

use std::cell::RefCell;
use std::path::Path;

use grax::CancellationToken;
use grax_cli::{
    render_json_from_storage, render_ndjson_from_storage, render_table_from_storage_timed,
    TimingSelection,
};
use grax_wire::{WireIndexJob, WireIndexList, WireSchemaResponse};

use crate::backend::{Backend, BackendError, RenderedStatement};
use crate::statement_control::{ControlRegistry, Generation};
use crate::{FormatSelection, PresentationOptions, StatementFailure};

// `#[path]`, not a bare `mod statement_worker;`: the file stays at its existing crate-root-sibling
// path (`src/statement_worker.rs`, per Story 8's own touch list) while its *module* nests under
// `embedded_backend` for `spawn_execution_worker`'s narrowed `pub(super)` visibility to apply.
#[path = "statement_worker.rs"]
mod statement_worker;

pub(crate) use statement_worker::{WorkerOutcome, WorkerSlot};

/// Open `path` -- the one place this crate calls `grax::Database::open` in production code. Returns
/// the owned handle directly, not wrapped in `EmbeddedBackend`, so the database's owner and its
/// borrower are two distinct bindings with the borrower never outliving the owner. Its one
/// production caller today, [`open_prepared_database`], wraps the returned handle in
/// [`OpenedDatabase`] rather than constructing `EmbeddedBackend::new(&database)` directly (that
/// happens later, once per visit, inside [`OpenedDatabase::visit`]); its `#[cfg(test)]` callers in
/// this module still construct `EmbeddedBackend::new(&database)` directly against the raw handle, as
/// they always have.
pub(crate) fn open_database(path: &Path) -> Result<grax::Database, grax::Error> {
    grax::Database::open(path)
}

/// An opened embedded database, owned outside any borrowing adapter (Phase 6 Slice 5, sub-slice 5d,
/// Story 2a). Exists so `main.rs`'s own `PreparedTarget` enum can own a database value across a
/// runtime target switch (Story 4) without itself spelling `grax::Database` -- this crate's own
/// backend-boundary
/// invariant (`crates/grax-cli/tests/backend_boundary.rs`, Story 24) confines every concrete
/// `grax::Database`/`Session`/`WriteTxn` reference in production code to this module (plus
/// `statement_worker.rs`/`render_source.rs`'s own documented exceptions). `main.rs` never reaches
/// into this type's own field; it only moves the value between [`open_prepared_database`] and
/// [`OpenedDatabase::visit`].
pub(crate) struct OpenedDatabase(grax::Database);

impl OpenedDatabase {
    /// Construct one `EmbeddedBackend<'db>` borrowing this database for the full visit and run `f`
    /// against it (Phase 6 Slice 5, sub-slice 5d, Story 2a) -- the adapter is constructed once per
    /// residence, so an explicit transaction still spans arbitrarily many statements on it.
    pub(crate) fn visit<R>(&self, f: impl FnOnce(&EmbeddedBackend<'_>) -> R) -> R {
        f(&EmbeddedBackend::new(&self.0))
    }
}

/// Open `path` for `main.rs`'s own `PreparedTarget::Embedded` variant (Phase 6 Slice 5, sub-slice
/// 5d, Story 2a) -- identical to [`open_database`] except for the owned wrapper it returns, so
/// `main.rs` can hold the result without spelling `grax::Database` itself.
pub(crate) fn open_prepared_database(path: &Path) -> Result<OpenedDatabase, grax::Error> {
    open_database(path).map(OpenedDatabase)
}

pub(crate) struct EmbeddedBackend<'db> {
    database: &'db grax::Database,
    txn: RefCell<Option<grax::WriteTxn<'db>>>,
}

impl<'db> EmbeddedBackend<'db> {
    /// Wrap an already-open database handle by reference.
    pub(crate) fn new(database: &'db grax::Database) -> Self {
        Self {
            database,
            txn: RefCell::new(None),
        }
    }

    /// Test-only direct access to the active transaction, for tests that need to drive or inspect it
    /// at a lower level than the `Backend` trait exposes (e.g. a raw read-back after a statement
    /// dispatched through [`Backend::execute_active_statement`], to prove a mutation is visible).
    /// Panics if no transaction is active -- callers are expected to have called
    /// [`Backend::begin_transaction`] first.
    #[cfg(test)]
    pub(crate) fn with_transaction<R>(&self, f: impl FnOnce(&mut grax::WriteTxn<'db>) -> R) -> R {
        let mut txn = self.txn.borrow_mut();
        f(txn
            .as_mut()
            .expect("with_transaction called with no active transaction"))
    }
}

impl<'db> Backend for EmbeddedBackend<'db> {
    fn execute_idle_statement(
        &self,
        executable: String,
        cancel: CancellationToken,
        control: &ControlRegistry,
        generation: Generation,
        presentation: PresentationOptions,
        tap: crate::ObservationTap,
    ) -> std::thread::JoinHandle<WorkerOutcome> {
        statement_worker::spawn_execution_worker(
            self.database,
            executable,
            cancel,
            control,
            generation,
            presentation,
            tap,
        )
    }

    /// Phase 6b Slice 4, sub-slice 4i, Story 3: the real embedded override. Spawning never
    /// synchronously fails for this backend -- exactly like `execute_idle_statement` above, whose
    /// return type carries no `Result` at all -- so any execution failure surfaces later, inside the
    /// joined `WorkerOutcome::Failed`, never as a spawn-time `Err`.
    fn execute_unwind_rows(
        &self,
        rows: Vec<grax_core::Value>,
        consumer_clause: String,
        cancel: CancellationToken,
        control: &ControlRegistry,
        generation: Generation,
        presentation: PresentationOptions,
        tap: crate::ObservationTap,
    ) -> Result<std::thread::JoinHandle<WorkerOutcome>, BackendError> {
        Ok(statement_worker::spawn_unwind_rows_worker(
            self.database,
            rows,
            consumer_clause,
            cancel,
            control,
            generation,
            presentation,
            tap,
        ))
    }

    fn begin_transaction(&self) -> Result<(), BackendError> {
        let mut txn = self.txn.borrow_mut();
        debug_assert!(
            txn.is_none(),
            "begin_transaction called while a transaction is already active -- the caller must \
             check transaction_is_active first"
        );
        *txn = Some(self.database.begin_write()?);
        Ok(())
    }

    fn transaction_is_active(&self) -> bool {
        self.txn.borrow().is_some()
    }

    fn transaction_capable(&self) -> bool {
        true
    }

    fn commit_transaction(&self) -> Result<(), BackendError> {
        let active = self
            .txn
            .borrow_mut()
            .take()
            .expect("commit_transaction called with no active transaction");
        active.commit().map_err(BackendError::Embedded)
    }

    fn rollback_transaction(&self) {
        if let Some(active) = self.txn.borrow_mut().take() {
            active.rollback();
        }
    }

    fn admit_statement(&self, _executable: &str) -> Result<(), String> {
        Ok(())
    }

    fn execute_active_statement(
        &self,
        executable: &str,
        cancel: &CancellationToken,
        presentation: PresentationOptions,
        tap: &crate::ObservationTap,
    ) -> Result<RenderedStatement, StatementFailure> {
        let PresentationOptions { format, timing } = presentation;
        let mut txn = self.txn.borrow_mut();
        let active = txn
            .as_mut()
            .expect("execute_active_statement called with no active transaction");
        let started = std::time::Instant::now();
        let success = active
            .run_statement_controlled_with_diagnostics(
                executable,
                std::collections::HashMap::new(),
                cancel,
                None,
            )
            .map_err(StatementFailure::Execution)?;
        let elapsed = started.elapsed();
        let diagnostics = success.diagnostics;
        let rendered: Result<String, StatementFailure> = match success.outcome {
            grax_core::StatementOutcome::Rows { columns, rows }
            | grax_core::StatementOutcome::Write { columns, rows } => {
                let result = grax::CollectedResultSet { columns, rows };
                match format {
                    FormatSelection::Table => {
                        render_table_from_storage_timed(&result, elapsed, &*active, timing, tap)
                            .map_err(StatementFailure::Rendering)
                    }
                    FormatSelection::Json => render_json_from_storage(&result, &*active, tap)
                        .map_err(|e| StatementFailure::Rendering(e.into())),
                    FormatSelection::Ndjson => render_ndjson_from_storage(&result, &*active, tap)
                        .map_err(|e| StatementFailure::Rendering(e.into())),
                }
            }
            grax_core::StatementOutcome::Plan { plan } => {
                let doc: grax_wire::WirePlanDocument = plan.into();
                match format {
                    FormatSelection::Table => {
                        let summary =
                            (timing == TimingSelection::On).then(|| grax_cli::PlanSummary {
                                kind: crate::plan_summary_kind(executable),
                                elapsed,
                            });
                        Ok(grax_cli::render_plan_table_timed(&doc, summary))
                    }
                    FormatSelection::Json => grax_cli::render_plan_json(&doc)
                        .map_err(|e| StatementFailure::Rendering(e.into())),
                    FormatSelection::Ndjson => grax_cli::render_plan_ndjson(&doc)
                        .map_err(|e| StatementFailure::Rendering(e.into())),
                }
            }
            grax_core::StatementOutcome::Ddl { .. } => unreachable!(
                "WriteTxn::run_statement_controlled never returns a successful Ddl outcome: index \
                 DDL against a live write transaction always fails as an execution error \
                 (compile_query's write.is_some() guard, Phase 6 Slice 6a Story 7) -- DDL cannot \
                 run inside an active transaction at all, matching this file's own pre-existing \
                 Tabular-only routing precedent"
            ),
        };
        rendered.map(|rendered| RenderedStatement {
            rendered,
            diagnostics,
        })
    }

    fn schema(&self) -> Result<WireSchemaResponse, BackendError> {
        let admin = self.database.schema()?;
        Ok(grax_cli::schema_to_wire(admin.value()))
    }

    fn indexes(&self) -> Result<WireIndexList, BackendError> {
        let admin = self.database.indexes()?;
        Ok(grax_cli::indexes_to_wire(admin.value()))
    }

    fn index_job(&self, job_id: u32) -> Result<Option<WireIndexJob>, BackendError> {
        let admin = self.database.index_job(job_id)?;
        Ok(admin.value().as_ref().map(grax_cli::index_job_to_wire))
    }

    fn shutdown(&self) -> Result<(), BackendError> {
        self.database.begin_shutdown();
        self.database.join().map_err(BackendError::Embedded)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use grax_testkit::{
        OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget,
    };

    /// A fresh no-op observation tap for tests with no observation-behavior of their own to assert
    /// (Phase 6 Slice 7, sub-slice 7a, Story 4).
    fn discard_tap() -> grax_cli::ObservationTap {
        grax_cli::ObservationTap::new(grax_cli::DiscardObservation)
    }

    fn storage_database(
        tag: &str,
    ) -> (
        TemporaryCleanupAuthority,
        OwnedTemporaryDatabase<grax_storage::Database>,
        std::path::PathBuf,
    ) {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
        let path = authority.path().unwrap();
        let database =
            OwnedTemporaryDatabase::create(&authority, |path| grax_storage::Database::create(path))
                .unwrap();
        (authority, database, path)
    }

    fn open_owned_database(
        authority: &TemporaryCleanupAuthority,
    ) -> OwnedTemporaryDatabase<grax::Database> {
        OwnedTemporaryDatabase::create(authority, open_database).unwrap()
    }

    fn open_owned_database_with_limits(
        authority: &TemporaryCleanupAuthority,
        limits: grax::WriteLimits,
    ) -> OwnedTemporaryDatabase<grax::Database> {
        OwnedTemporaryDatabase::create(authority, |path| {
            grax::Database::open_with_limits(path, limits)
        })
        .unwrap()
    }

    /// Phase 6 Slice 5, Story 15 (AC3): a schema/index-list/job presentation obtained through
    /// `Backend::schema`/`indexes`/`index_job` is already a fully owned `grax-wire` value with no
    /// lifetime parameter of its own -- structurally guaranteed by the type (`WireSchemaResponse`/
    /// `WireIndexList`/`WireIndexJob` hold only `String`/`Vec<String>`/primitive fields), but proven
    /// here directly rather than left as an unverified type-level claim: obtain all three, drop the
    /// backend and its database owner, then render every value obtained beforehand.
    #[test]
    fn administration_presentations_outlive_the_backend_and_database_owner() {
        let (path_authority, database_seed, _path) =
            storage_database("admin-presentation-lifetime");
        let db = database_seed.handle();
        let registration = db.create_index_named("Person", "age").unwrap();
        let job_id = registration.job_id.get();
        drop(database_seed);

        let database = open_owned_database(&path_authority);
        let backend = EmbeddedBackend::new(database.handle());

        let schema = backend.schema().unwrap();
        let indexes = backend.indexes().unwrap();
        let job = backend
            .index_job(job_id)
            .unwrap()
            .expect("the just-registered job must exist");

        drop(backend);
        database.close().unwrap();

        assert_eq!(
            grax_cli::render_schema(&schema),
            "Labels (1):\n  \"Person\"\nRelationship types (0):\nProperty keys (1):\n  \"age\""
        );
        assert!(grax_cli::render_indexes(&indexes).contains("label=\"Person\" property=\"age\""));
        assert!(grax_cli::render_index_job(&job).contains(&format!("Job {job_id}: kind=CREATE")));
    }

    /// Phase 6 Slice 5, Story 16: `Backend::shutdown` (the embedded implementation's own
    /// `begin_shutdown`/`join` sequence) actually stops the index scheduler. Ported from `main.rs`'s
    /// own pre-Story-16 `shutdown_scheduler_stops_a_running_scheduler`, which tested the now-deleted
    /// free function of the same behavior directly against `grax::Database`; this version drives the
    /// identical check through the trait method `main.rs`'s shutdown paths now call instead.
    #[test]
    fn shutdown_stops_a_running_scheduler() {
        let (path_authority, database_seed, _path) = storage_database("shutdown");
        drop(database_seed);

        let database = open_owned_database(&path_authority);
        assert_eq!(
            database.handle().scheduler_state(),
            grax::SchedulerState::Running
        );

        let backend = EmbeddedBackend::new(database.handle());
        assert!(backend.shutdown().is_ok());
        assert_eq!(
            database.handle().scheduler_state(),
            grax::SchedulerState::Stopped
        );

        drop(backend);
        database.close().unwrap();
    }

    // ============================================================================================
    // Phase 6 Slice 6, sub-slice 6c, Story 1: active embedded timing on/off end to end
    // ============================================================================================

    #[test]
    fn active_timing_off_omits_elapsed_from_a_rendered_row_but_timing_on_keeps_it() {
        let (path_authority, database_seed, _path) = storage_database("active-timing");
        drop(database_seed);
        let database = open_owned_database(&path_authority);
        let backend = EmbeddedBackend::new(database.handle());
        let cancel = CancellationToken::new();

        backend.begin_transaction().unwrap();
        let rendered_off = backend
            .execute_active_statement(
                "RETURN 1",
                &cancel,
                PresentationOptions {
                    format: FormatSelection::Table,
                    timing: TimingSelection::Off,
                },
                &discard_tap(),
            )
            .unwrap_or_else(|_| panic!("expected a rendered row"))
            .rendered;
        assert!(
            !rendered_off.contains("Elapsed"),
            "timing off must omit the elapsed component, got: {rendered_off:?}"
        );
        assert!(
            rendered_off.contains("Rows: 1"),
            "timing off must still keep the row count, got: {rendered_off:?}"
        );

        let rendered_on = backend
            .execute_active_statement(
                "RETURN 1",
                &cancel,
                PresentationOptions {
                    format: FormatSelection::Table,
                    timing: TimingSelection::On,
                },
                &discard_tap(),
            )
            .unwrap_or_else(|_| panic!("expected a rendered row"))
            .rendered;
        assert!(
            rendered_on.contains("Elapsed"),
            "timing on must keep the existing elapsed component, got: {rendered_on:?}"
        );

        backend.commit_transaction().unwrap();
        drop(backend);
        drop(rendered_on);
        drop(rendered_off);
        database.close().unwrap();
    }

    // ============================================================================================
    // Phase 6 Slice 6, sub-slice 6c, Story 3: active embedded EXPLAIN/PROFILE summary on/off
    // ============================================================================================

    #[test]
    fn active_explain_summary_appears_only_when_timing_is_on() {
        let (path_authority, database_seed, _path) = storage_database("active-explain-summary");
        drop(database_seed);
        let database = open_owned_database(&path_authority);
        let backend = EmbeddedBackend::new(database.handle());
        let cancel = CancellationToken::new();

        backend.begin_transaction().unwrap();
        let off = backend
            .execute_active_statement(
                "EXPLAIN RETURN 1",
                &cancel,
                PresentationOptions {
                    format: FormatSelection::Table,
                    timing: TimingSelection::Off,
                },
                &discard_tap(),
            )
            .unwrap_or_else(|_| panic!("expected a rendered plan"))
            .rendered;
        assert!(
            !off.contains("Planning elapsed"),
            "timing off must omit the Planning elapsed summary, got: {off:?}"
        );

        let on = backend
            .execute_active_statement(
                "EXPLAIN RETURN 1",
                &cancel,
                PresentationOptions {
                    format: FormatSelection::Table,
                    timing: TimingSelection::On,
                },
                &discard_tap(),
            )
            .unwrap_or_else(|_| panic!("expected a rendered plan"))
            .rendered;
        assert!(
            on.contains("Planning elapsed"),
            "timing on must show the Planning elapsed summary, got: {on:?}"
        );

        backend.commit_transaction().unwrap();
        drop(backend);
        drop(on);
        drop(off);
        database.close().unwrap();
    }

    #[test]
    fn active_profile_summary_appears_only_when_timing_is_on_and_per_node_metrics_stay_visible() {
        let (path_authority, database_seed, _path) = storage_database("active-profile-summary");
        drop(database_seed);
        let database = open_owned_database(&path_authority);
        let backend = EmbeddedBackend::new(database.handle());
        let cancel = CancellationToken::new();

        backend.begin_transaction().unwrap();
        let off = backend
            .execute_active_statement(
                "PROFILE RETURN 1",
                &cancel,
                PresentationOptions {
                    format: FormatSelection::Table,
                    timing: TimingSelection::Off,
                },
                &discard_tap(),
            )
            .unwrap_or_else(|_| panic!("expected a rendered plan"))
            .rendered;
        assert!(
            !off.contains("PROFILE elapsed"),
            "timing off must omit the PROFILE elapsed summary, got: {off:?}"
        );
        for marker in ["rows=", "work=", "time="] {
            assert!(
                off.contains(marker),
                "per-node metrics must remain visible with timing off, got: {off:?}"
            );
        }

        let on = backend
            .execute_active_statement(
                "PROFILE RETURN 1",
                &cancel,
                PresentationOptions {
                    format: FormatSelection::Table,
                    timing: TimingSelection::On,
                },
                &discard_tap(),
            )
            .unwrap_or_else(|_| panic!("expected a rendered plan"))
            .rendered;
        assert!(
            on.contains("PROFILE elapsed"),
            "timing on must show the PROFILE elapsed summary, got: {on:?}"
        );
        for marker in ["rows=", "work=", "time="] {
            assert!(
                on.contains(marker),
                "per-node metrics must remain visible alongside the summary, got: {on:?}"
            );
        }

        backend.commit_transaction().unwrap();
        drop(backend);
        drop(on);
        drop(off);
        database.close().unwrap();
    }

    // ============================================================================================
    // Phase 6 Slice 6a, Pass P4, Story 8 (AC4): active embedded transaction plan success path
    // ============================================================================================

    #[test]
    fn active_explain_renders_a_plan_and_leaves_the_transaction_usable() {
        let (path_authority, database_seed, _path) = storage_database("active-explain");
        drop(database_seed);
        let database = open_owned_database(&path_authority);
        let backend = EmbeddedBackend::new(database.handle());
        let cancel = CancellationToken::new();

        backend.begin_transaction().unwrap();
        let rendered = backend
            .execute_active_statement(
                "EXPLAIN MATCH (n) RETURN n",
                &cancel,
                PresentationOptions::new(FormatSelection::Table),
                &discard_tap(),
            )
            .unwrap_or_else(|_| panic!("expected a rendered plan"))
            .rendered;
        for marker in ["rows=", "work=", "time="] {
            assert!(
                !rendered.contains(marker),
                "an EXPLAIN plan must carry no profile block, got: {rendered:?}"
            );
        }

        // Non-poisoning: a further statement on the same transaction still succeeds.
        let second = backend.execute_active_statement(
            "RETURN 1",
            &cancel,
            PresentationOptions::new(FormatSelection::Table),
            &discard_tap(),
        );
        assert!(
            second.is_ok(),
            "EXPLAIN must not poison the active transaction"
        );

        backend.commit_transaction().unwrap();
        drop(backend);
        drop(rendered);
        database.close().unwrap();
    }

    // ============================================================================================
    // Core-P6B Slice 2, sub-slice 2b, Story 4: diagnostics ride along the active-transaction path
    // ============================================================================================

    /// Core-P6B R05: the authority hazard statement's diagnostic reaches `RenderedStatement.
    /// diagnostics` through the active (`WriteTxn`) transaction path, and the rendered text itself
    /// carries no warning identity or message text in any of the three renderable formats -- this
    /// story threads diagnostics through a separate field and adds no rendering (that is Story 5's
    /// job).
    #[test]
    fn active_transaction_surfaces_the_authority_diagnostic_with_no_warning_text_in_any_rendered_format(
    ) {
        let (path_authority, database_seed, _path) =
            storage_database("active-authority-diagnostic");
        drop(database_seed);
        let database = open_owned_database(&path_authority);
        database
            .handle()
            .session()
            .run(
                "CREATE (:Person {key: 1})",
                std::collections::HashMap::new(),
            )
            .unwrap();
        database
            .handle()
            .session()
            .run(
                "CREATE (:Person {key: 2})",
                std::collections::HashMap::new(),
            )
            .unwrap();
        let backend = EmbeddedBackend::new(database.handle());
        let cancel = CancellationToken::new();

        backend.begin_transaction().unwrap();
        for format in [
            FormatSelection::Table,
            FormatSelection::Json,
            FormatSelection::Ndjson,
        ] {
            let RenderedStatement {
                rendered,
                diagnostics,
            } = backend
                .execute_active_statement(
                    "MATCH (a:Person {key: 1}) CREATE (a)-[:KNOWS]->(b:Person {key: 2})",
                    &cancel,
                    PresentationOptions::new(format),
                    &discard_tap(),
                )
                .unwrap_or_else(|_| {
                    panic!("expected the authority statement to succeed in {format:?} format")
                });

            assert_eq!(
                diagnostics.len(),
                1,
                "expected exactly the one authority diagnostic in {format:?} format"
            );
            assert_eq!(
                diagnostics[0].identity(),
                grax_core::DiagnosticIdentity::UnboundCreateNode
            );
            assert!(
                !rendered.contains(diagnostics[0].identity().as_str()),
                "the rendered {format:?} output must not leak the diagnostic identity string, \
                 got: {rendered:?}"
            );
            assert!(
                !rendered.contains(diagnostics[0].message()),
                "the rendered {format:?} output must not leak the diagnostic message text, got: \
                 {rendered:?}"
            );
        }

        backend.commit_transaction().unwrap();
        drop(backend);
        database.close().unwrap();
    }

    /// Core-P6B R05: an ordinary statement with no qualifying `CREATE` occurrence carries an empty
    /// `RenderedStatement.diagnostics` through the same active-transaction path -- the trigger is a
    /// bind-time fact, not a default-on annotation, so the common case must genuinely be empty, not
    /// merely unobserved.
    #[test]
    fn active_transaction_carries_no_diagnostics_for_an_unqualified_statement() {
        let (path_authority, database_seed, _path) =
            storage_database("active-unqualified-no-diagnostics");
        drop(database_seed);
        let database = open_owned_database(&path_authority);
        let backend = EmbeddedBackend::new(database.handle());
        let cancel = CancellationToken::new();

        backend.begin_transaction().unwrap();
        let RenderedStatement { diagnostics, .. } = backend
            .execute_active_statement(
                "RETURN 1",
                &cancel,
                PresentationOptions::new(FormatSelection::Table),
                &discard_tap(),
            )
            .unwrap_or_else(|_| panic!("expected RETURN 1 to succeed"));
        assert!(
            diagnostics.is_empty(),
            "an unqualified statement must carry no diagnostic, got: {diagnostics:?}"
        );

        backend.commit_transaction().unwrap();
        drop(backend);
        database.close().unwrap();
    }

    /// AC4's own literal direction (round-1 review findings 3/4): the profiled write **observes
    /// prior uncommitted changes**. An ordinary, unprefixed `CREATE` lands `:Seed` first; the
    /// profiled statement then `MATCH`es it and creates a second node *through* it, so its own
    /// mutation is impossible unless the earlier uncommitted node was visible. A regression that
    /// made `PROFILE` read a committed snapshot would render a plan with `rows=0` and create
    /// nothing, failing the row assertion below rather than passing silently.
    #[test]
    fn active_profile_of_a_write_observes_uncommitted_state_and_persists_only_after_commit() {
        let (path_authority, database_seed, _path) =
            storage_database("active-profile-write-commit");
        drop(database_seed);
        let database = open_owned_database(&path_authority);
        let backend = EmbeddedBackend::new(database.handle());
        let cancel = CancellationToken::new();

        backend.begin_transaction().unwrap();

        // An ordinary, unprefixed write inside this transaction -- uncommitted.
        backend
            .execute_active_statement(
                "CREATE (:Seed)",
                &cancel,
                PresentationOptions::new(FormatSelection::Table),
                &discard_tap(),
            )
            .unwrap_or_else(|_| panic!("expected the seed write to succeed"));

        // The profiled write depends on that uncommitted node being visible.
        let rendered = backend
            .execute_active_statement(
                "PROFILE MATCH (s:Seed) CREATE (s)-[:LINKS]->(:Derived)",
                &cancel,
                PresentationOptions::new(FormatSelection::Table),
                &discard_tap(),
            )
            .unwrap_or_else(|_| panic!("expected a rendered profiled plan"))
            .rendered;
        for marker in ["rows=", "work=", "time="] {
            assert!(
                rendered.contains(marker),
                "a PROFILE plan must carry a profile block, got: {rendered:?}"
            );
        }

        // The profiled write's own mutation landed -- only possible if its MATCH resolved against
        // the transaction's own uncommitted view.
        let seen = backend
            .execute_active_statement(
                "MATCH (:Seed)-[:LINKS]->(d:Derived) RETURN d",
                &cancel,
                PresentationOptions::new(FormatSelection::Table),
                &discard_tap(),
            )
            .unwrap_or_else(|_| panic!("expected a rendered read"))
            .rendered;
        assert!(
            seen.contains("\n\nRows: 1 | Elapsed: "),
            "the PROFILE-wrapped write must have observed the prior uncommitted node and created \
             its edge/node through it, got: {seen:?}"
        );

        backend.commit_transaction().unwrap();
        drop(backend);
        drop(seen);
        drop(rendered);
        drop(database);

        let reopened = open_owned_database(&path_authority);
        assert_eq!(
            reopened
                .handle()
                .storage()
                .snapshot_read()
                .unwrap()
                .node_count()
                .unwrap(),
            2,
            "both the ordinary and the PROFILE-wrapped write must persist once :commit is issued"
        );
        reopened.close().unwrap();
    }

    /// Round-1 review finding 5: an earlier version of this test started from an empty database and
    /// reopened at zero, so a plan-only/no-op `PROFILE` that created nothing would have passed it
    /// just as well. It now proves the node genuinely EXISTED transaction-locally first, so the
    /// post-rollback zero is real evidence of discard rather than of absence.
    #[test]
    fn active_profile_write_disappears_after_rollback() {
        let (path_authority, database_seed, _path) =
            storage_database("active-profile-write-rollback");
        drop(database_seed);
        let database = open_owned_database(&path_authority);
        let backend = EmbeddedBackend::new(database.handle());
        let cancel = CancellationToken::new();

        backend.begin_transaction().unwrap();
        backend
            .execute_active_statement(
                "PROFILE CREATE (:Marker)",
                &cancel,
                PresentationOptions::new(FormatSelection::Table),
                &discard_tap(),
            )
            .unwrap_or_else(|_| panic!("expected a rendered profiled plan"));

        // The node exists transaction-locally BEFORE the rollback -- without this, the assertion
        // after reopen could not distinguish "discarded" from "never created".
        let before_rollback = backend
            .execute_active_statement(
                "MATCH (n:Marker) RETURN n",
                &cancel,
                PresentationOptions::new(FormatSelection::Table),
                &discard_tap(),
            )
            .unwrap_or_else(|_| panic!("expected a rendered read"))
            .rendered;
        assert!(
            before_rollback.contains("\n\nRows: 1 | Elapsed: "),
            "the PROFILE-wrapped write must exist transaction-locally before the rollback, got: \
             {before_rollback:?}"
        );

        backend.rollback_transaction();
        drop(backend);
        drop(before_rollback);
        drop(database);

        let reopened = open_owned_database(&path_authority);
        assert_eq!(
            reopened
                .handle()
                .storage()
                .snapshot_read()
                .unwrap()
                .node_count()
                .unwrap(),
            0,
            "a rolled-back PROFILE-wrapped write must never persist"
        );
        reopened.close().unwrap();
    }

    #[test]
    fn active_profile_of_ddl_is_rejected_and_leaves_the_transaction_rollback_only() {
        let (path_authority, database_seed, _path) = storage_database("active-profile-ddl");
        drop(database_seed);
        let database = open_owned_database(&path_authority);
        let backend = EmbeddedBackend::new(database.handle());
        let cancel = CancellationToken::new();

        backend.begin_transaction().unwrap();
        let rejected = backend.execute_active_statement(
            "PROFILE CREATE INDEX ON :Person(name)",
            &cancel,
            PresentationOptions::new(FormatSelection::Table),
            &discard_tap(),
        );
        assert!(
            matches!(rejected, Err(StatementFailure::Execution(_))),
            "expected Err(StatementFailure::Execution(_))"
        );

        // Poisoned: a further statement on the same transaction is rejected too.
        let second = backend.execute_active_statement(
            "RETURN 1",
            &cancel,
            PresentationOptions::new(FormatSelection::Table),
            &discard_tap(),
        );
        assert!(
            second.is_err(),
            "expected the active transaction to be poisoned"
        );

        let committed = backend.commit_transaction();
        assert!(
            committed.is_err(),
            "a transaction poisoned by a rejected PROFILE DDL must not commit"
        );

        drop(backend);
        drop(database);

        let reopened = open_owned_database(&path_authority);
        assert!(
            reopened.handle().indexes().unwrap().value().is_empty(),
            "PROFILE-wrapped CREATE INDEX must never register an index"
        );
        // Job id 0 specifically (round-1 review finding 5), following
        // `embedded_gate.rs`'s own `legacy_ddl_boundary_is_permanent_and_creates_no_durable_job`
        // precedent: ids allocate sequentially from 0, so id 0's absence is the decisive proof that
        // no durable job row was written. This is a *different table* from the one `indexes()`
        // enumerates (which does list `Building` definitions too), so asserting both covers the
        // index-mapping and the durable-job side independently (comment corrected per round-2
        // finding 3).
        assert!(
            reopened.handle().index_job(0).unwrap().value().is_none(),
            "PROFILE-wrapped CREATE INDEX must never register a durable job row"
        );
        reopened.close().unwrap();
    }

    // ============================================================================================
    // Phase 6 Slice 6a, Pass P5, Story 9 (AC5): partial-plan failure, end-to-end through this seam
    // ============================================================================================

    /// The one test proving AC5's whole chain end to end through the real CLI seam rather than a
    /// hand-built fixture: a genuine engine-produced `ProfileOutcome::Partial` (a mid-drive
    /// `TypeError` after real counters were collected) arrives here as
    /// `StatementFailure::Execution` (failure status), and rendering it through the production
    /// failure-presentation seam yields both the annotated partial tree and the typed error line.
    #[test]
    fn active_partial_profile_failure_renders_the_partial_tree_and_reports_failure() {
        const SRC: &str =
            "PROFILE MATCH (a:Marker) CREATE (x:Ghost {ok: 1})-[:KNOWS]->(y:Ghost {bad: a})";

        let (path_authority, database_seed, _path) = storage_database("active-partial-profile");
        let db = database_seed.handle();
        // Seed one :Marker so the profiled MATCH yields a row and the drive genuinely starts,
        // collecting real counters before the property-value type error aborts it.
        let w = db.begin_write().unwrap();
        let marker = w.intern_label("Marker").unwrap();
        w.commit().unwrap();
        db.create_node(vec![marker], grax::PropMap::new()).unwrap();
        drop(database_seed);

        let database = open_owned_database(&path_authority);
        let backend = EmbeddedBackend::new(database.handle());
        let cancel = CancellationToken::new();

        backend.begin_transaction().unwrap();
        let failure = match backend.execute_active_statement(
            SRC,
            &cancel,
            PresentationOptions::new(FormatSelection::Table),
            &discard_tap(),
        ) {
            Err(StatementFailure::Execution(e)) => e,
            Err(_) => panic!("expected StatementFailure::Execution, got another failure kind"),
            Ok(rendered) => panic!("expected the profiled write to fail, got Ok({rendered:?})"),
        };
        assert_eq!(
            failure.code(),
            grax_core::ErrorCode::TypeError,
            "a mid-drive NotAPropertyValue must classify as TypeError"
        );

        // Rendered through the production presentation seam `main.rs`'s own
        // `statement_diagnostic_line` uses for exactly this failure variant.
        let rendered = grax_cli::render_execution_diagnostic(&failure, SRC);
        assert!(
            rendered.contains("rows="),
            "the diagnostic must include the annotated partial tree, got: {rendered:?}"
        );
        // Round-1 review finding 3: a bare `rows=` check would still pass if a regression zeroed
        // every real counter. At least one rendered node must carry a nonzero count, proving the
        // drive genuinely ran before failing.
        assert!(
            rendered.lines().any(|l| {
                l.split_whitespace().any(|tok| {
                    tok.strip_prefix("rows=")
                        .or_else(|| tok.strip_prefix("work="))
                        .and_then(|n| n.parse::<u64>().ok())
                        .is_some_and(|n| n > 0)
                })
            }),
            "the rendered partial tree must carry at least one nonzero rows/work counter, got: \
             {rendered:?}"
        );
        assert!(
            rendered.lines().next_back().is_some_and(
                |l| l == "error: statement failed: PROFILE execution failed: TypeError"
            ),
            "the diagnostic must end on the typed error line, got: {rendered:?}"
        );

        // Phase 6 Slice 6, sub-slice 6c, Story 4 (AC2): the timing-aware entry point, with a
        // caller-observed elapsed duration, inserts the summary between the tree and the error --
        // the tree/error content and ordering are otherwise identical to the `None` case above.
        let rendered_timed = grax_cli::render_execution_diagnostic_timed(
            &failure,
            SRC,
            Some(std::time::Duration::from_millis(5)),
        );
        assert!(
            rendered_timed.contains("PROFILE elapsed: 5ms"),
            "timing on must show the PROFILE elapsed summary, got: {rendered_timed:?}"
        );
        let lines: Vec<&str> = rendered_timed.lines().collect();
        let summary_pos = lines
            .iter()
            .position(|l| *l == "PROFILE elapsed: 5ms")
            .expect("the summary line must be present");
        assert_eq!(
            lines[summary_pos + 1],
            "error: statement failed: PROFILE execution failed: TypeError",
            "the summary must appear immediately before the typed error, got: {rendered_timed:?}"
        );
        assert!(
            lines[..summary_pos].iter().any(|l| l.contains("rows=")),
            "per-node metrics must remain visible alongside the summary, got: {rendered_timed:?}"
        );
        let rendered_no_elapsed = grax_cli::render_execution_diagnostic_timed(&failure, SRC, None);
        assert_eq!(
            rendered_no_elapsed, rendered,
            "None must reproduce render_execution_diagnostic's own exact output"
        );

        // AC5's transaction-truth half at this seam: rollback-only, refuses to commit.
        assert!(
            backend
                .execute_active_statement(
                    "RETURN 1",
                    &cancel,
                    PresentationOptions::new(FormatSelection::Table),
                    &discard_tap()
                )
                .is_err(),
            "a partial-plan PROFILE failure must leave the active transaction rollback-only"
        );
        assert!(
            backend.commit_transaction().is_err(),
            "a transaction poisoned by a partial-plan PROFILE failure must not commit"
        );

        drop(backend);
        drop(lines);
        drop(rendered_no_elapsed);
        drop(rendered_timed);
        drop(rendered);
        drop(failure);
        drop(database);

        let reopened = open_owned_database(&path_authority);
        let ghosts = reopened
            .handle()
            .session()
            .run("MATCH (g:Ghost) RETURN g", std::collections::HashMap::new())
            .unwrap();
        assert_eq!(
            ghosts.rows.len(),
            0,
            "no node from the failed profiled write may survive"
        );
        drop(ghosts);
        reopened.close().unwrap();
    }

    // ============================================================================================
    // Phase 6 Slice 6a, Pass P6, Story 9b [proof-only] (completes AC8): the not-externally-
    // reachable half of the CLI embedded legacy-compatibility closeout.
    //
    // `spawn_execution_worker` is `pub(super)` and `EmbeddedBackend` is `pub(crate)`, so the idle
    // worker and the active backend cannot be driven from an integration test at all -- these live
    // here by structural necessity, not preference (the externally-reachable presentation half is
    // in `crates/grax-cli/tests/embedded_compatibility.rs`).
    // ============================================================================================

    /// Every non-plan statement class -- read, write, and index DDL -- still renders its own landed
    /// shape through the real idle worker, in all three formats. Pass P3 added a third
    /// `match format {}` block to `run_controlled_and_render` for the new `Plan` arm; this proves the
    /// two pre-existing arms still behave for every class and format they were landed for.
    #[test]
    fn non_plan_idle_statements_keep_their_meanings_in_every_format() {
        let (path_authority, database_seed, _path) = storage_database("compat-idle-nonplan");
        let db = database_seed.handle();
        let w = db.begin_write().unwrap();
        let marker = w.intern_label("Marker").unwrap();
        // One property per DDL format case below: `CREATE INDEX` on an *already-indexed* property
        // fails, so each format needs its own target rather than repeating one.
        w.intern_propkey("name").unwrap();
        w.intern_propkey("nick").unwrap();
        w.intern_propkey("alias").unwrap();
        w.commit().unwrap();
        db.create_node(vec![marker], grax::PropMap::new()).unwrap();
        drop(database_seed);
        let database = open_owned_database(&path_authority);

        let run = |src: &str, presentation: PresentationOptions| -> String {
            let control = ControlRegistry::new();
            let (generation, cancel) = control.publish_pending();
            let handle = statement_worker::spawn_execution_worker(
                database.handle(),
                src.to_string(),
                cancel,
                &control,
                generation,
                presentation,
                discard_tap(),
            );
            match handle.join().expect("the worker must not panic") {
                WorkerOutcome::Rendered(RenderedStatement { rendered, .. }) => rendered,
                WorkerOutcome::Failed(_) => panic!("expected {src:?} to succeed, got Failed"),
                WorkerOutcome::CancellationWon => panic!("expected {src:?} to succeed"),
            }
        };

        // --- READ: tabular footer in table form; Rows envelope in JSON; record framing in NDJSON.
        let read_table = run(
            "MATCH (n:Marker) RETURN n",
            PresentationOptions::new(FormatSelection::Table),
        );
        assert!(
            read_table.contains("\n\nRows: 1 | Elapsed: "),
            "a read's table form must keep its landed one-row footer, got {read_table:?}"
        );
        assert!(
            !read_table.contains("rows="),
            "a non-plan read must never render plan profile markers, got {read_table:?}"
        );
        // JSON: the actual CONTENT, not merely the tagged variant (round-2 review finding 2 -- a
        // regression emitting valid-but-wrong fields would have passed a variant-only check). The
        // node cell embeds a per-database UUID, so the row is asserted structurally rather than
        // byte-for-byte, but every field that is deterministic is pinned.
        let read_json = run(
            "MATCH (n:Marker) RETURN n",
            PresentationOptions::new(FormatSelection::Json),
        );
        let decoded: grax_wire::WireResponse = grax_wire::from_json(&read_json).unwrap();
        assert_eq!(decoded.format_version, grax_wire::WireVersion::CURRENT);
        match decoded.body {
            grax_wire::WireResponseBody::Rows {
                columns,
                rows,
                stats,
            } => {
                assert_eq!(columns, vec!["n".to_string()], "landed column list");
                assert_eq!(stats.rows_returned, 1, "landed rows_returned");
                assert_eq!(rows.len(), 1, "landed row count");
                assert_eq!(rows[0].len(), 1, "landed cell count for the single row");
                match &rows[0][0] {
                    grax_wire::WireCell::Node(node) => assert_eq!(
                        node.labels,
                        vec!["Marker".to_string()],
                        "the row's node cell must carry the landed label"
                    ),
                    other => panic!("expected a Node cell, got {other:?}"),
                }
            }
            other => panic!("a read must encode as WireResponseBody::Rows, got {other:?}"),
        }

        // NDJSON: the actual three-record framing, not merely "differs from JSON" (which malformed
        // output would also satisfy). Each record is decoded and checked for its own landed content.
        let read_ndjson = run(
            "MATCH (n:Marker) RETURN n",
            PresentationOptions::new(FormatSelection::Ndjson),
        );
        let records: Vec<grax_wire::WireNdjsonRecord> = read_ndjson
            .lines()
            .map(|l| grax_wire::from_json(l).expect("every NDJSON line must be a valid record"))
            .collect();
        assert_eq!(
            records.len(),
            3,
            "landed header/row/stats framing: {records:?}"
        );
        match &records[0] {
            grax_wire::WireNdjsonRecord::Header(h) => {
                assert_eq!(h.format_version, grax_wire::WireVersion::CURRENT);
                assert_eq!(h.columns, vec!["n".to_string()]);
            }
            other => panic!("record 0 must be a header, got {other:?}"),
        }
        match &records[1] {
            grax_wire::WireNdjsonRecord::Row(r) => {
                assert_eq!(r.values.len(), 1, "the row record carries one cell");
                assert!(
                    matches!(&r.values[0], grax_wire::WireCell::Node(n)
                        if n.labels == vec!["Marker".to_string()]),
                    "the row record's cell must be the landed node, got {:?}",
                    r.values[0]
                );
            }
            other => panic!("record 1 must be a row, got {other:?}"),
        }
        match &records[2] {
            grax_wire::WireNdjsonRecord::Terminal(envelope) => match &envelope.body {
                grax_wire::WireTerminalBody::Clean { stats } => {
                    assert_eq!(stats.rows_returned, 1)
                }
                other => panic!("record 2's terminal must be Clean, got {other:?}"),
            },
            other => panic!("record 2 must be a terminal, got {other:?}"),
        }

        // --- WRITE: the same tabular family as a read (a write shares `EngineResult::Tabular`), in
        // all three formats. The row count IS pinned (round-1 review finding 3: an earlier version
        // accepted any count, and AC8's "result meanings" genuinely covers it) -- a bare `CREATE`
        // with no `RETURN` yields exactly one row, which is this path's landed behavior.
        let write_table = run(
            "CREATE (:Marker)",
            PresentationOptions::new(FormatSelection::Table),
        );
        assert!(
            write_table.contains("Rows: 1 | Elapsed: "),
            "a bare CREATE's table form must keep its landed one-row footer, got {write_table:?}"
        );
        assert!(
            !write_table.contains("rows="),
            "a non-plan write must never render plan profile markers, got {write_table:?}"
        );
        // A write with no RETURN carries no entity cells at all, so BOTH its machine forms are fully
        // deterministic and are pinned **byte-for-byte** (round-2 review finding 2). The landed
        // shape is one *zero-width* row -- `"rows":[[]]`, not `"rows":[]` -- which a regression
        // collapsing it to zero rows, or widening it, would fail here.
        let write_json = run(
            "CREATE (:Marker)",
            PresentationOptions::new(FormatSelection::Json),
        );
        assert_eq!(
            write_json,
            "{\"format_version\":2,\"handle\":null,\"effective_deadline\":null,\"body\":{\"kind\":\"rows\",\"columns\":[],\"rows\":[[]],\
             \"stats\":{\"rows_returned\":1}}}",
            "a write's JSON must keep its landed byte-exact envelope"
        );
        // Compared as ONE exact string, not via `.lines()` (round-3 review finding 1): `.lines()`
        // normalizes away both the required trailing newline on the final record and any `\r\n`
        // rewriting, so a regression dropping the last terminator -- or emitting CRLF -- would have
        // passed. `grax-wire`'s encoder defines each record as compact JSON followed by `'\n'`,
        // including the last, and that is exactly what this pins.
        let write_ndjson = run(
            "CREATE (:Marker)",
            PresentationOptions::new(FormatSelection::Ndjson),
        );
        assert_eq!(
            write_ndjson,
            "{\"kind\":\"header\",\"format_version\":2,\"columns\":[]}\n\
             {\"kind\":\"row\",\"values\":[]}\n\
             {\"kind\":\"terminal\",\"format_version\":2,\"handle\":null,\"effective_deadline\":null,\
             \"body\":{\"kind\":\"clean\",\"stats\":{\"rows_returned\":1}}}\n",
            "a write's NDJSON must keep its landed byte-exact three-record framing, each record \
             newline-terminated"
        );

        // --- DDL: the registration line, never a tabular footer and never a plan.
        // The landed shape is `render_ddl_table`'s own -- `Job N: index_id=.. generation=.. state=..`
        // (NOT the admin `:index-job` command's `kind=` form, which is `render_index_job`, a
        // different renderer for a different surface).
        // The EXACT landed string, not field-name substrings (round-4 review finding 2 -- a
        // substring check would have accepted `Job 999: index_id=999 generation=999 state=FAILED`).
        // Every value is deterministic: this is the FIRST registration against a fresh database, so
        // both counters allocate from 0 (reads, ordinary writes, and dictionary interning consume
        // neither), a new index's first generation is 0, and the registration captures `BUILDING`
        // before any scheduler progress can change the durable row.
        let ddl_table = run(
            "CREATE INDEX ON :Marker(name)",
            PresentationOptions::new(FormatSelection::Table),
        );
        assert_eq!(
            ddl_table, "Job 0: index_id=0 generation=0 state=BUILDING",
            "a DDL registration's table form must keep its landed exact string"
        );
        assert!(
            !ddl_table.contains("Rows: ") && !ddl_table.contains("rows="),
            "a DDL registration must render neither a tabular footer nor a plan, got {ddl_table:?}"
        );
        // DDL machine forms: the FIELDS, not merely the tagged variant (round-2 review finding 2).
        // Job/index ids are allocated sequentially from 0 and each `run` above consumed one, so the
        // exact values are deterministic for this fixture and are pinned; `state` is the landed
        // freshly-registered value.
        // Byte-exact, like the write's machine forms and the table form above (round-4 review
        // finding 2): the second registration takes job/index id 1, generation 0, state Building.
        let ddl_json = run(
            "CREATE INDEX ON :Marker(nick)",
            PresentationOptions::new(FormatSelection::Json),
        );
        assert_eq!(
            ddl_json,
            "{\"format_version\":2,\"handle\":null,\"effective_deadline\":null,\"body\":{\"kind\":\"ddl\",\"job_id\":1,\"index_id\":1,\
             \"generation\":0,\"state\":\"building\"}}",
            "index DDL's JSON must keep its landed byte-exact envelope"
        );
        // DDL's NDJSON delegates to its own JSON (the landed no-rows-to-stream convention), unlike
        // the tabular family above -- completing the 3x3 class-by-format matrix (round-1 finding 3).
        // Asserted as a single line, which is what "delegates rather than frames records" means
        // concretely, plus its own decoded fields.
        // Also byte-exact (round-4 review finding 2): `from_json` tolerates trailing whitespace and
        // `.lines().count()` stays 1, so neither a wrong `generation`/`format_version` nor an
        // appended newline would have been caught before. DDL's NDJSON is landed as the *identical*,
        // NON-newline-terminated document its JSON produces -- the no-rows-to-stream delegation --
        // and exact equality pins delegation, content, and framing in one assertion.
        let ddl_ndjson = run(
            "CREATE INDEX ON :Marker(alias)",
            PresentationOptions::new(FormatSelection::Ndjson),
        );
        assert_eq!(
            ddl_ndjson,
            "{\"format_version\":2,\"handle\":null,\"effective_deadline\":null,\"body\":{\"kind\":\"ddl\",\"job_id\":2,\"index_id\":2,\
             \"generation\":0,\"state\":\"building\"}}",
            "index DDL's NDJSON must be the identical, non-newline-terminated JSON document"
        );

        drop(ddl_ndjson);
        drop(ddl_json);
        drop(ddl_table);
        drop(write_ndjson);
        drop(write_json);
        drop(write_table);
        drop(records);
        drop(read_ndjson);
        drop(read_json);
        drop(read_table);
        database.close().unwrap();
    }

    /// Non-plan statements inside an active `:begin` still keep their landed meanings AND the landed
    /// transaction semantics: read-your-own-writes before commit, durable after commit. Pass P4
    /// rewrote `execute_active_statement`'s whole body; this proves its pre-existing non-plan arm
    /// survived that rewrite.
    #[test]
    fn non_plan_active_statements_keep_their_meanings_and_transaction_semantics() {
        let (path_authority, database_seed, _path) = storage_database("compat-active-nonplan");
        drop(database_seed);
        let database = open_owned_database(&path_authority);
        let backend = EmbeddedBackend::new(database.handle());
        let cancel = CancellationToken::new();

        backend.begin_transaction().unwrap();
        let write = backend
            .execute_active_statement(
                "CREATE (:Marker)",
                &cancel,
                PresentationOptions::new(FormatSelection::Table),
                &discard_tap(),
            )
            .unwrap_or_else(|_| panic!("the write must succeed"))
            .rendered;
        // The landed rendered output, not merely "no plan markers" (round-2 review finding 2). A
        // write with no RETURN has no columns and one zero-width row, so the table body is three
        // empty lines (empty header, empty separator, empty row) before the footer. `Elapsed:` is
        // wall-clock, so the deterministic prefix is pinned exactly and only the timing suffix is
        // left open.
        const FOOTER: &str = "\n\n\nRows: 1 | Elapsed: ";
        let elapsed = write.strip_prefix(FOOTER).unwrap_or_else(|| {
            panic!(
                "an active write must render exactly its landed empty-body + one-zero-width-row \
                 footer, got {write:?}"
            )
        });
        // `starts_with` alone would admit an empty or garbage duration (round-3 review finding 2):
        // a regression dropping or replacing the elapsed value after calling the canonical renderer
        // would pass the routing scan, the renderer's own unit tests, AND a prefix check. The value
        // itself is wall-clock and unpredictable, so what is pinned is that it is present and
        // genuinely conforms to `Duration`'s own `Debug` grammar.
        //
        // Round-4 review finding 1: an earlier version checked only a leading digit plus
        // `ends_with` one of `ns`/`µs`/`ms`/`s` -- but since EVERY unit ends in `s`, that collapsed
        // to `ends_with('s')` and accepted `"1 seconds"`, `"1garbages"`, `"1..2ms"`, `"5.s"`. This
        // strips exactly one unit (longest first, so `ms` is never mistaken for a bare `s`) and then
        // validates the numeric remainder outright. `Duration`'s `Debug` emits exactly these four
        // units, always with a leading digit; zero renders `0ns` and there is no sub-nanosecond form.
        let numeric = ["ns", "\u{b5}s", "ms", "s"]
            .into_iter()
            .find_map(|unit| elapsed.strip_suffix(unit))
            .unwrap_or_else(|| {
                panic!("the elapsed value must end in a Duration unit, got {elapsed:?}")
            });
        let mut parts = numeric.split('.');
        let whole = parts.next().unwrap_or_default();
        let frac = parts.next();
        assert!(
            parts.next().is_none()
                && !whole.is_empty()
                && whole.bytes().all(|b| b.is_ascii_digit())
                && frac.is_none_or(|f| !f.is_empty() && f.bytes().all(|b| b.is_ascii_digit())),
            "the elapsed value must be Duration-debug numeric (digits, at most one decimal point \
             with digits on both sides), got {elapsed:?}"
        );
        assert!(
            !write.contains("rows="),
            "a non-plan write must never render plan profile markers, got {write:?}"
        );

        // Read-your-own-writes, pre-commit.
        let read = backend
            .execute_active_statement(
                "MATCH (n:Marker) RETURN n",
                &cancel,
                PresentationOptions::new(FormatSelection::Table),
                &discard_tap(),
            )
            .unwrap_or_else(|_| panic!("the read must succeed"))
            .rendered;
        assert!(
            read.contains("\n\nRows: 1 | Elapsed: "),
            "a non-plan read must see the transaction's own uncommitted write, got {read:?}"
        );

        // ...and INVISIBLE from outside the transaction (round-1 review finding 4): without this, a
        // non-plan statement accidentally routed through auto-commit would satisfy the test.
        // `database` is the same handle the backend borrows, and `snapshot_read()` sees committed state
        // only, so a zero here is exactly the "not yet durable" proof.
        assert_eq!(
            database
                .handle()
                .storage()
                .snapshot_read()
                .unwrap()
                .node_count()
                .unwrap(),
            0,
            "an uncommitted non-plan write must not be visible to a committed-state read"
        );

        backend.commit_transaction().unwrap();
        drop(backend);
        drop(read);
        drop(write);
        drop(database);

        let reopened = open_owned_database(&path_authority);
        assert_eq!(
            reopened
                .handle()
                .storage()
                .snapshot_read()
                .unwrap()
                .node_count()
                .unwrap(),
            1,
            "the committed non-plan write must be durable"
        );
        reopened.close().unwrap();
    }

    /// The rollback branch of the landed non-plan transaction semantics (round-1 review finding 4:
    /// an earlier version of this pass covered only the commit branch, so a regression making
    /// `rollback_transaction` a no-op -- or auto-committing each statement -- would have gone
    /// unnoticed). Its own test rather than a second phase of the commit one, since the two need
    /// separate databases: a committed write would otherwise pollute the rollback assertion.
    #[test]
    fn non_plan_active_write_is_discarded_by_rollback() {
        let (path_authority, database_seed, _path) = storage_database("compat-active-rollback");
        drop(database_seed);
        let database = open_owned_database(&path_authority);
        let backend = EmbeddedBackend::new(database.handle());
        let cancel = CancellationToken::new();

        backend.begin_transaction().unwrap();
        backend
            .execute_active_statement(
                "CREATE (:Marker)",
                &cancel,
                PresentationOptions::new(FormatSelection::Table),
                &discard_tap(),
            )
            .unwrap_or_else(|_| panic!("the write must succeed"));

        // It really exists transaction-locally first, so the post-rollback zero below is evidence of
        // discard rather than of the write never having happened at all.
        let seen = backend
            .execute_active_statement(
                "MATCH (n:Marker) RETURN n",
                &cancel,
                PresentationOptions::new(FormatSelection::Table),
                &discard_tap(),
            )
            .unwrap_or_else(|_| panic!("the read must succeed"))
            .rendered;
        assert!(
            seen.contains("\n\nRows: 1 | Elapsed: "),
            "the write must exist transaction-locally before the rollback, got {seen:?}"
        );

        backend.rollback_transaction();
        assert!(
            !backend.transaction_is_active(),
            "rollback must clear the active transaction"
        );
        drop(backend);
        drop(seen);
        drop(database);

        let reopened = open_owned_database(&path_authority);
        assert_eq!(
            reopened
                .handle()
                .storage()
                .snapshot_read()
                .unwrap()
                .node_count()
                .unwrap(),
            0,
            "a rolled-back non-plan write must never persist"
        );
        reopened.close().unwrap();
    }

    /// A pre-fired token on a **non-plan** statement still produces the landed cancellation outcome
    /// through the worker's own registry arbitration -- unchanged by Pass P3's new `Plan` arm, which
    /// sits downstream of the same `claim_terminal` decision.
    #[test]
    fn non_plan_idle_cancellation_still_works() {
        let (path_authority, database_seed, _path) = storage_database("compat-idle-cancel");
        drop(database_seed);
        let database = open_owned_database(&path_authority);

        let control = ControlRegistry::new();
        let (generation, cancel) = control.publish_pending();
        // Fire the token before the worker starts, so the engine observes it at its very first
        // cooperative check -- the deterministic pre-cancelled shape, with no timing race.
        cancel.cancel();
        let handle = statement_worker::spawn_execution_worker(
            database.handle(),
            "MATCH (n) RETURN n".to_string(),
            cancel,
            &control,
            generation,
            PresentationOptions::new(FormatSelection::Table),
            discard_tap(),
        );
        // The EXACT landed outcome, not merely "not Rendered" (round-1 review finding 5: accepting
        // any `Failed(_)` would also accept a parse error, a rendering error, or an unrelated
        // execution failure, none of which prove cancellation).
        //
        // The token is fired directly WITHOUT a registry `cancel_running()` claim, so the registry
        // still grants this generation's terminal publication and the worker returns the engine's
        // own typed result rather than `CancellationWon`. That is the stronger assertion of the two:
        // it pins that the *engine* genuinely observed the token and produced its own typed
        // cancellation -- exactly the landed cooperative-cancellation contract -- rather than merely
        // that the shell suppressed a display. (The registry-race path, which does yield
        // `CancellationWon`, is already covered by this module's own Story 6/7/8 tests.)
        match handle.join().expect("the worker must not panic") {
            WorkerOutcome::Failed(diagnostic) => match &diagnostic.failure {
                StatementFailure::Execution(e) => {
                    // `Exec(Traverse(_))`, not `Storage(_)`: a *read*'s cooperative check lives in
                    // the traversal operators, so the token is observed there. (A pre-cancelled
                    // *write* fails earlier, at write-gate acquisition, as `Storage(Cancelled)` --
                    // Pass P1 pinned that distinct path.)
                    assert!(
                        matches!(e, grax::Error::Exec(grax_query::ExecError::Traverse(_))),
                        "a pre-cancelled read must fail in the traversal layer, got {e:?}"
                    );
                    // The outer shape plus `code()` is NOT enough on its own (round-2 review finding
                    // 3): at least three distinct `TraverseError` paths map to `ErrorCode::Cancelled`
                    // -- the direct `Cancelled`, `Storage(StorageError::Cancelled)`, and
                    // `Topology(TopologyError::Storage(StorageError::Cancelled))` -- and those are
                    // observably different error shapes. Since `grax-traverse` is deliberately not a
                    // `grax-cli` dependency (one-way direction) and this pass will not add an edge
                    // for a test's convenience, the inner identity is pinned instead by its exact
                    // stable rendered text: the nested variants each add their own context to the
                    // message, so only the direct `TraverseError::Cancelled` renders exactly this.
                    assert_eq!(
                        crate::diagnostic_message(&diagnostic.failure),
                        "execution cancelled",
                        "a pre-cancelled read must be the traversal layer's own direct Cancelled, \
                         not a nested storage/topology cancellation (which render differently)"
                    );
                    assert_eq!(
                        e.code(),
                        grax_core::ErrorCode::Cancelled,
                        "and must classify as ErrorCode::Cancelled through the public code()"
                    );
                    assert_eq!(
                        diagnostic.source, "MATCH (n) RETURN n",
                        "the diagnostic must carry the statement's own source text"
                    );
                }
                other => panic!(
                    "a pre-cancelled read must fail at execution, not as {:?}",
                    std::mem::discriminant(other)
                ),
            },
            WorkerOutcome::Rendered(s) => {
                panic!("a pre-cancelled read must not render a normal result, got {s:?}")
            }
            WorkerOutcome::CancellationWon => panic!(
                "with no registry cancel_running() claim, the worker must return the engine's own                  typed failure rather than CancellationWon"
            ),
        }

        database.close().unwrap();
    }

    /// An ordinary (unprefixed) execution failure inside `:begin` still leaves the transaction
    /// rollback-only. Pass P4 proved this for its *new* `EXPLAIN`/`PROFILE` arms; this proves the
    /// pre-existing non-plan arm, which shares the same `WriteTxn::failed` flag, was not disturbed.
    #[test]
    fn non_plan_active_execution_failure_still_poisons_the_transaction() {
        let (path_authority, database_seed, _path) = storage_database("compat-active-poison");
        drop(database_seed);
        let database = open_owned_database(&path_authority);
        let backend = EmbeddedBackend::new(database.handle());
        let cancel = CancellationToken::new();

        backend.begin_transaction().unwrap();
        // A mid-drive type error: a property value that is not a valid stored `Value`.
        let failed = backend.execute_active_statement(
            "CREATE (x:Ghost {ok: 1}) WITH x MATCH (a) CREATE (:Ghost {bad: a})",
            &cancel,
            PresentationOptions::new(FormatSelection::Table),
            &discard_tap(),
        );
        assert!(
            failed.is_err(),
            "the statement must fail at execution, not succeed"
        );
        assert!(
            backend
                .execute_active_statement(
                    "RETURN 1",
                    &cancel,
                    PresentationOptions::new(FormatSelection::Table),
                    &discard_tap()
                )
                .is_err(),
            "an ordinary execution failure must leave the transaction rollback-only"
        );
        assert!(
            backend.commit_transaction().is_err(),
            "a poisoned transaction must refuse to commit"
        );

        drop(backend);
        drop(database);

        let reopened = open_owned_database(&path_authority);
        assert_eq!(
            reopened
                .handle()
                .storage()
                .snapshot_read()
                .unwrap()
                .node_count()
                .unwrap(),
            0,
            "nothing from the poisoned transaction may persist"
        );
        reopened.close().unwrap();
    }

    /// Phase 6b Slice 4, sub-slice 4i, Story 3: a real read consumer clause, dispatched through
    /// `Backend::execute_unwind_rows` on a real `EmbeddedBackend`, renders correctly -- the
    /// trait-boundary proof that the real embedded override actually reaches the Story-1 helper,
    /// not just the lower-level worker function this module's other new tests exercise directly.
    #[test]
    fn execute_unwind_rows_renders_a_read_result_through_the_real_facade() {
        let (path_authority, database_seed, _path) = storage_database("unwind-rows-read");
        drop(database_seed);
        let database = open_owned_database(&path_authority);
        let backend = EmbeddedBackend::new(database.handle());

        let control = ControlRegistry::new();
        let (generation, cancel) = control.publish_pending();
        let handle = backend
            .execute_unwind_rows(
                vec![grax_core::Value::Int(3), grax_core::Value::Int(1)],
                "RETURN r".to_string(),
                cancel,
                &control,
                generation,
                PresentationOptions::new(FormatSelection::Table),
                discard_tap(),
            )
            .expect("the embedded backend never fails to spawn");
        match handle.join().expect("worker must not panic") {
            WorkerOutcome::Rendered(RenderedStatement { rendered, .. }) => {
                assert!(
                    rendered.contains("Rows: 2 | Elapsed: "),
                    "expected a two-row rendered table, got: {rendered:?}"
                );
            }
            WorkerOutcome::Failed(diagnostic) => {
                panic!(
                    "expected Rendered, got Failed: {}",
                    crate::diagnostic_message(&diagnostic.failure)
                )
            }
            WorkerOutcome::CancellationWon => panic!("expected Rendered, got CancellationWon"),
        }
        drop(backend);
        database.close().unwrap();
    }

    /// Phase 6b Slice 4, sub-slice 4i, Story 3: a real, engine-produced success diagnostic (not a
    /// simulated one) survives through the row-list path unmodified. `CREATE (n:Marker {key: r})`
    /// binds a genuinely fresh, shaped node variable `n` -- the exact existing trigger for
    /// `DiagnosticIdentity::UnboundCreateNode` this module's own
    /// `active_transaction_carries_no_diagnostics_for_an_unqualified_statement`'s sibling tests
    /// already use for the ordinary-statement path.
    #[test]
    fn execute_unwind_rows_carries_a_real_success_diagnostic() {
        let (path_authority, database_seed, _path) = storage_database("unwind-rows-diagnostic");
        let w = database_seed.handle().begin_write().unwrap();
        w.intern_label("Marker").unwrap();
        w.intern_propkey("key").unwrap();
        w.commit().unwrap();
        drop(database_seed);
        let database = open_owned_database(&path_authority);
        let backend = EmbeddedBackend::new(database.handle());

        let control = ControlRegistry::new();
        let (generation, cancel) = control.publish_pending();
        let handle = backend
            .execute_unwind_rows(
                vec![grax_core::Value::Str("x".into())],
                "CREATE (n:Marker {key: r})".to_string(),
                cancel,
                &control,
                generation,
                PresentationOptions::new(FormatSelection::Table),
                discard_tap(),
            )
            .expect("the embedded backend never fails to spawn");
        match handle.join().expect("worker must not panic") {
            WorkerOutcome::Rendered(RenderedStatement { diagnostics, .. }) => {
                assert_eq!(
                    diagnostics.len(),
                    1,
                    "expected exactly the one unbound-create diagnostic"
                );
                assert_eq!(
                    diagnostics[0].identity(),
                    grax_core::DiagnosticIdentity::UnboundCreateNode
                );
            }
            WorkerOutcome::Failed(diagnostic) => panic!(
                "expected Rendered, got Failed: {}",
                crate::diagnostic_message(&diagnostic.failure)
            ),
            WorkerOutcome::CancellationWon => panic!("expected Rendered, got CancellationWon"),
        }
        drop(backend);
        database.close().unwrap();
    }

    /// Phase 6b Slice 4, sub-slice 4i, Story 3: a real write consumer clause, dispatched through
    /// `Backend::execute_unwind_rows`, commits durably -- proven by reopening the database, not by
    /// reading through the still-open handle (which cannot distinguish a genuinely committed write
    /// from one visible only within this process).
    #[test]
    fn execute_unwind_rows_write_commits_durably_and_survives_reopen() {
        let (path_authority, database_seed, _path) = storage_database("unwind-rows-write-durable");
        let w = database_seed.handle().begin_write().unwrap();
        w.intern_label("Person").unwrap();
        w.intern_propkey("key").unwrap();
        w.commit().unwrap();
        drop(database_seed);
        let database = open_owned_database(&path_authority);
        let backend = EmbeddedBackend::new(database.handle());

        let control = ControlRegistry::new();
        let (generation, cancel) = control.publish_pending();
        let handle = backend
            .execute_unwind_rows(
                vec![
                    grax_core::Value::Str("a".into()),
                    grax_core::Value::Str("b".into()),
                ],
                "CREATE (:Person {key: r})".to_string(),
                cancel,
                &control,
                generation,
                PresentationOptions::new(FormatSelection::Table),
                discard_tap(),
            )
            .expect("the embedded backend never fails to spawn");
        match handle.join().expect("worker must not panic") {
            WorkerOutcome::Rendered(_) => {}
            WorkerOutcome::Failed(diagnostic) => {
                panic!(
                    "expected Rendered, got Failed: {}",
                    crate::diagnostic_message(&diagnostic.failure)
                )
            }
            WorkerOutcome::CancellationWon => panic!("expected Rendered, got CancellationWon"),
        }

        drop(backend);
        drop(database);
        let reopened = open_owned_database(&path_authority);
        let result = reopened
            .handle()
            .session()
            .run(
                "MATCH (p:Person) RETURN p",
                std::collections::HashMap::new(),
            )
            .expect("read after reopen must succeed");
        assert_eq!(
            result.rows.len(),
            2,
            "both created nodes must be durably present after reopen"
        );
        drop(result);
        reopened.close().unwrap();
    }

    /// Phase 6b Slice 4, sub-slice 4i, Story 3: a genuine mid-execution engine failure (`DELETE r`
    /// on a carried scalar, not an entity) surfaces typed and unmodified through
    /// `WorkerOutcome::Failed`, reached through the real trait boundary. Every row in this
    /// statement takes the identical failing clause, so nothing is ever staged before the failure
    /// -- this proves classification parity, not rollback of a staged prior mutation (a
    /// same-clause-every-row failure gives rollback nothing to discard); see
    /// `execute_unwind_rows_execution_failure_after_a_staged_mutation_rolls_back` below for the
    /// genuine staged-prefix rollback proof, mirroring the identical distinction Story 1's own
    /// `grax` test suite already draws between its analogous two tests.
    #[test]
    fn execute_unwind_rows_execution_failure_classifies_correctly() {
        let (path_authority, database_seed, _path) = storage_database("unwind-rows-exec-failure");
        drop(database_seed);
        let database = open_owned_database(&path_authority);
        let backend = EmbeddedBackend::new(database.handle());

        let control = ControlRegistry::new();
        let (generation, cancel) = control.publish_pending();
        let handle = backend
            .execute_unwind_rows(
                vec![grax_core::Value::Str("x".into())],
                "DELETE r".to_string(),
                cancel,
                &control,
                generation,
                PresentationOptions::new(FormatSelection::Table),
                discard_tap(),
            )
            .expect("the embedded backend never fails to spawn");
        match handle.join().expect("worker must not panic") {
            WorkerOutcome::Failed(diagnostic) => {
                match &diagnostic.failure {
                    StatementFailure::Execution(e) => {
                        // `grax-cli` has no direct dependency on `grax-traverse`, so the inner
                        // `TraverseError` variant is matched via a wildcard (the same idiom this
                        // module's own pre-existing tests already use, e.g.
                        // `non_plan_active_execution_failure_still_poisons_the_transaction`);
                        // `.code()` pins the exact classification instead.
                        assert!(
                            matches!(e, grax::Error::Exec(grax_query::ExecError::Traverse(_))),
                            "expected a Traverse execution error, got {e:?}"
                        );
                        assert_eq!(e.code(), grax_core::ErrorCode::TypeError);
                    }
                    other => panic!(
                        "expected StatementFailure::Execution, got: {}",
                        crate::diagnostic_message(other)
                    ),
                }
                assert_eq!(
                    diagnostic.source, "DELETE r",
                    "the diagnostic's source must be exactly the caller-supplied consumer \
                     clause -- never a row value and never the synthesized UNWIND $rows AS r \
                     prefix"
                );
            }
            WorkerOutcome::Rendered(_) => panic!("deleting a carried value must fail"),
            WorkerOutcome::CancellationWon => {
                panic!("no cancellation was ever requested; the failure must be reported")
            }
        }

        drop(backend);
        drop(database);
        let reopened = open_owned_database(&path_authority);
        assert_eq!(
            reopened
                .handle()
                .storage()
                .snapshot_read()
                .unwrap()
                .node_count()
                .unwrap(),
            0,
            "the rejected DELETE must not have committed anything"
        );
        reopened.close().unwrap();
    }

    /// Phase 6b Slice 4, sub-slice 4i, Story 3: a genuine later-row failure with a staged prefix,
    /// reached through the real `Backend::execute_unwind_rows` trait boundary -- mirroring Story
    /// 1's own `grax`-level
    /// `execution_failure_after_a_staged_mutation_rolls_back_identically_to_ordinary_statement`
    /// exactly, one layer up. Row 1's `CREATE (:Person {key: r})` (cost 4 per this codebase's own
    /// measured `WRITE_FAMILIES`/`STAGED_PREFIX_LIMITS` derivation in
    /// `crates/grax/tests/phase6b_slice4b_statement_truth.rs`) fully completes and would be
    /// persisted if committed, then row 2's own `CREATE` crosses the configured
    /// `max_write_mutations` budget and fails. A positive control proves the limit genuinely
    /// admits one full row on its own first -- without it, zero persisted nodes after the failure
    /// would not be evidence of rollback (it could just mean the limit is too tight for anything
    /// to ever land).
    #[test]
    fn execute_unwind_rows_execution_failure_after_a_staged_mutation_rolls_back() {
        let (path_authority, database_seed, _path) =
            storage_database("unwind-rows-exec-failure-staged");
        let limits = grax::WriteLimits {
            max_write_mutations: 4,
            ..grax::WriteLimits::default()
        };

        // Pre-intern the label/propkey under unlimited default caps -- interning a never-before-
        // seen label/propkey is itself a chargeable mutation, so a tightened budget must not have
        // to pay for that too (matching Story 1's own `schema(&db)` helper in
        // `crates/grax/tests/phase6b_slice4i_unwind_rows.rs`, which does the identical thing for
        // the exact same reason).
        let w = database_seed.handle().begin_write().unwrap();
        w.intern_label("Person").unwrap();
        w.intern_propkey("key").unwrap();
        w.commit().unwrap();
        drop(database_seed);

        {
            let control_db = open_owned_database_with_limits(&path_authority, limits);
            let control_backend = EmbeddedBackend::new(control_db.handle());
            let control_registry = ControlRegistry::new();
            let (generation, cancel) = control_registry.publish_pending();
            let handle = control_backend
                .execute_unwind_rows(
                    vec![grax_core::Value::Str("control".into())],
                    "CREATE (:Person {key: r})".to_string(),
                    cancel,
                    &control_registry,
                    generation,
                    PresentationOptions::new(FormatSelection::Table),
                    discard_tap(),
                )
                .expect("the embedded backend never fails to spawn");
            match handle.join().expect("worker must not panic") {
                WorkerOutcome::Rendered(_) => {}
                WorkerOutcome::Failed(diagnostic) => panic!(
                    "one row must succeed at max_write_mutations=4, got: {}",
                    crate::diagnostic_message(&diagnostic.failure)
                ),
                WorkerOutcome::CancellationWon => {
                    panic!("no cancellation was ever requested; the control row must succeed")
                }
            }
            assert_eq!(
                control_db
                    .handle()
                    .storage()
                    .snapshot_read()
                    .unwrap()
                    .node_count()
                    .unwrap(),
                1,
                "the control row must have committed"
            );
            drop(control_backend);
            // Wipe the control's own node, not the whole file: the label/propkey interning must
            // survive into the real two-row phase below (re-interning would itself cost mutations
            // against the same tightened budget, exactly the confound the pre-interning step
            // above exists to avoid).
            control_db
                .handle()
                .session()
                .run(
                    "MATCH (p:Person) DELETE p",
                    std::collections::HashMap::new(),
                )
                .expect("wiping the control row must succeed");
            drop(control_db);
        }

        let database = open_owned_database_with_limits(&path_authority, limits);
        let backend = EmbeddedBackend::new(database.handle());

        let control = ControlRegistry::new();
        let (generation, cancel) = control.publish_pending();
        let handle = backend
            .execute_unwind_rows(
                vec![
                    grax_core::Value::Str("staged".into()),
                    grax_core::Value::Str("overflow".into()),
                ],
                "CREATE (:Person {key: r})".to_string(),
                cancel,
                &control,
                generation,
                PresentationOptions::new(FormatSelection::Table),
                discard_tap(),
            )
            .expect("the embedded backend never fails to spawn");
        match handle.join().expect("worker must not panic") {
            WorkerOutcome::Failed(diagnostic) => match &diagnostic.failure {
                StatementFailure::Execution(e) => {
                    assert_eq!(e.code(), grax_core::ErrorCode::WriteTooLarge);
                }
                other => panic!(
                    "expected StatementFailure::Execution, got: {}",
                    crate::diagnostic_message(other)
                ),
            },
            WorkerOutcome::Rendered(_) => panic!("crossing max_write_mutations must fail on row 2"),
            WorkerOutcome::CancellationWon => {
                panic!("no cancellation was ever requested; the failure must be reported")
            }
        }
        assert_eq!(
            database
                .handle()
                .storage()
                .snapshot_read()
                .unwrap()
                .node_count()
                .unwrap(),
            0,
            "rollback must discard row 1's already-staged CREATE, not just skip row 2's"
        );

        drop(backend);
        drop(database);
        let reopened = open_owned_database_with_limits(&path_authority, limits);
        assert_eq!(
            reopened
                .handle()
                .storage()
                .snapshot_read()
                .unwrap()
                .node_count()
                .unwrap(),
            0,
            "durably no effect after reopen -- the staged row 1 mutation never survived to disk"
        );
        reopened.close().unwrap();
    }

    /// A store whose recorded schema version is not this build's is rejected by both open
    /// functions, hands back no database, and leaves the path free for the next attempt.
    #[test]
    fn schema_tampered_store_is_rejected_by_the_cli_open_paths_and_releases_the_path() {
        fn assert_migration_required(error: &grax::Error) {
            assert_eq!(error.code(), grax_core::ErrorCode::MigrationRequired);
            assert!(
                matches!(
                    error,
                    grax::Error::Storage(grax_storage::StorageError::MigrationRequired {
                        found: 1,
                        expected,
                        ..
                    }) if *expected == grax_storage::tables::SCHEMA_VERSION as u64
                ),
                "{error:?}"
            );
        }

        let (authority, database, path) = storage_database("cli-rejected-open");
        database.handle().tamper_schema_version_for_test(1).unwrap();
        drop(database);

        // Each open function, twice: a rejection leaves no handle and no lock behind, so the next
        // attempt reports the same typed error and never a busy path.
        for _ in 0..2 {
            match open_database(&path) {
                Ok(_) => panic!("open_database must be rejected"),
                Err(error) => assert_migration_required(&error),
            }
            match open_prepared_database(&path) {
                Ok(_) => panic!("open_prepared_database must be rejected"),
                Err(error) => assert_migration_required(&error),
            }
        }
        authority.checked_cleanup().unwrap();
    }

    /// A database shaped like another engine's is rejected by both open functions with the typed
    /// diagnostic, hands back no database, and leaves the path free for the next attempt. The
    /// planted shape, the intended engine and the detected engine follow the selected engine.
    #[test]
    fn another_engines_database_is_rejected_by_the_cli_open_paths_and_releases_the_path() {
        use grax_storage::{DatabaseTargetKind, EngineIdentity};

        /// The nine header bytes of a redb file, written out here rather than imported.
        const REDB_HEADER: [u8; 9] = [0x72, 0x65, 0x64, 0x62, 0x1A, 0x0A, 0xA9, 0x0D, 0x0A];

        struct Foreign {
            selected: EngineIdentity,
            kind: DatabaseTargetKind,
            engine: EngineIdentity,
        }

        // The engine this build selects, read from the intended side of a mismatch the selected
        // engine builds for itself.
        let selected = match grax_storage::StorageError::migration_required_for_test(
            0,
            grax_storage::tables::SCHEMA_VERSION as u64,
        ) {
            grax_storage::StorageError::MigrationRequired { compatibility, .. } => {
                compatibility.intended.engine
            }
            other => panic!("unexpected error {other:?}"),
        };
        let opens_a_file =
            grax_storage::selected_database_accepts_existing_target_kind(DatabaseTargetKind::File);
        assert_eq!(
            opens_a_file,
            selected == EngineIdentity::Redb,
            "the selected engine and the target kind it accepts disagree"
        );
        let foreign = if opens_a_file {
            Foreign {
                selected,
                kind: DatabaseTargetKind::Directory,
                engine: EngineIdentity::RocksDb,
            }
        } else {
            Foreign {
                selected,
                kind: DatabaseTargetKind::File,
                engine: EngineIdentity::Redb,
            }
        };

        let assert_foreign_shape = |error: &grax::Error| {
            assert_eq!(error.code(), grax_core::ErrorCode::MigrationRequired);
            match error {
                grax::Error::Storage(grax_storage::StorageError::MigrationRequired {
                    found,
                    expected,
                    compatibility,
                }) => {
                    assert_eq!(
                        (*found, *expected),
                        (0, grax_storage::tables::SCHEMA_VERSION as u64)
                    );
                    assert_eq!(compatibility.intended.engine, foreign.selected);
                    assert_eq!(
                        compatibility.detected,
                        grax_storage::DetectedIdentity {
                            target_kind: Some(foreign.kind),
                            engine: grax_storage::RecordedEngine::FromShape(foreign.engine),
                            schema: None,
                            layout: grax_storage::LayoutFinding::NotInspected,
                        }
                    );
                }
                other => panic!("unexpected error {other:?}"),
            }
        };

        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("cli-shaped-open").unwrap(),
        );
        let path = authority.path().unwrap();
        match foreign.kind {
            DatabaseTargetKind::Directory => {
                std::fs::create_dir(&path).unwrap();
                std::fs::write(path.join("CURRENT"), b"MANIFEST-000001\n").unwrap();
            }
            DatabaseTargetKind::File => std::fs::write(&path, REDB_HEADER).unwrap(),
            DatabaseTargetKind::Other => {
                unreachable!("the planted target is a file or a directory")
            }
        }

        for _ in 0..2 {
            match open_database(&path) {
                Ok(_) => panic!("open_database must be rejected"),
                Err(error) => assert_foreign_shape(&error),
            }
            match open_prepared_database(&path) {
                Ok(_) => panic!("open_prepared_database must be rejected"),
                Err(error) => assert_foreign_shape(&error),
            }
        }

        // The test, never Grax, removes the planted target; a real store can then take its place.
        match foreign.kind {
            DatabaseTargetKind::Directory => {
                assert!(path.join("CURRENT").is_file());
                std::fs::remove_file(path.join("CURRENT")).unwrap();
                std::fs::remove_dir(&path).unwrap();
            }
            DatabaseTargetKind::File => {
                assert_eq!(std::fs::read(&path).unwrap(), REDB_HEADER);
                std::fs::remove_file(&path).unwrap();
            }
            DatabaseTargetKind::Other => {
                unreachable!("the planted target is a file or a directory")
            }
        }
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| grax_storage::Database::create(path))
                .unwrap();
        owned.close().unwrap();
    }
}
