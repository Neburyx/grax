//! `execute_ddl` — `CREATE INDEX`/`DROP INDEX` execution. DDL never becomes an operator tree:
//! the statement goes straight to `grax-storage`, which registers a durable index job and
//! returns it.
//!
//! **Why this is not just another arm of [`crate::execute::execute_write`]:** every read/write
//! entrypoint in [`crate::execute`] is built around a [`grax_storage::WriteTxn`] (or a read-only
//! explicit read product) — neither carries a handle to the owning
//! [`grax_storage::Database`]. `Database::create_index`/`drop_index` are themselves auto-commit-only
//! (storage's own doc: "there is no `WriteTxn::create_index`") — they open and commit their own
//! internal `WriteTxn`. So DDL categorically cannot run through the existing entrypoints; it needs
//! the `&Database` handle directly, which is what this function takes.

use grax_storage::{Database, IndexJobId, IndexStatement, JobRecord};

use crate::bind::{BoundCreateIndexStatement, BoundDropIndexStatement};
use crate::execute::ExecError;
use crate::physical::{PhysicalParsedStatement, PhysicalStatement};

/// The result of executing one DDL statement: the durable job it registered, plus that job's
/// record, captured from the registering transaction's own view (the job is registered in the
/// same storage transaction that commits) and returned only after that commit has succeeded.
#[derive(Clone, Debug, PartialEq)]
pub struct DdlOutcome {
    pub job_id: IndexJobId,
    pub job: JobRecord,
}

/// Execute a `CREATE INDEX` statement through the accepted storage-owned, name-aware registration
/// (Phase 5 Slice 04d): [`Database::create_index_named`] resolves or interns both names, registers
/// the ADR-060 generation/catalog/job, and durably commits — all in **one** `WriteGate` acquisition
/// and **one** storage transaction — returning the typed [`grax_storage::IndexRegistration`] only
/// after that commit succeeds. The [`DdlOutcome`] is built directly from that owned result.
///
/// This replaces the old `resolve_names -> commit names -> create_index(ids) -> commit job ->
/// fetch_job` sequence (which committed twice for two unknown names and could report a follow-up
/// read error after the job had already committed). There is now no CREATE-side name-interning
/// transaction, numeric [`Database::create_index`] call, or post-registration `read_view`/catalog
/// lookup: the job is visible only because storage returned it after `WriteTxn::commit` succeeded
/// (ADR-041/048/060). The original source spellings come from the bound statement (retained for both
/// `Known` and `Unknown` bindings), never a query-time reverse dictionary lookup.
pub fn execute_create_index(
    db: &Database,
    stmt: &BoundCreateIndexStatement,
) -> Result<DdlOutcome, ExecError> {
    let registration = db.create_index_named(&stmt.source_label, &stmt.source_prop)?;
    Ok(DdlOutcome {
        job_id: registration.job_id,
        job: registration.record,
    })
}

/// Execute a `DROP INDEX` statement through [`Database::drop_index_named`], which resolves both
/// names, withdraws the current definition, cancels an in-flight create job and captures the
/// cleanup job's record in **one** transaction. A drop that fails therefore stores nothing, and a
/// drop that committed cannot be reported as failed by a later read (ADR-037/041/048/060).
pub fn execute_drop_index(
    db: &Database,
    stmt: &BoundDropIndexStatement,
) -> Result<DdlOutcome, ExecError> {
    let registration = db.drop_index_named(&stmt.source_label, &stmt.source_prop)?;
    Ok(DdlOutcome {
        job_id: registration.job_id,
        job: registration.record,
    })
}

/// Look up a durable DDL job's current record by id — the query-layer surface a caller polls to
/// observe a `Building -> Online|Failed|Cancelled` / `Dropping -> Removed` transition
/// (the actual segment-by-segment progress is driven by
/// `Database::run_index_job_segment`/`IndexScheduler`, outside this crate's scope). Unlike a
/// registering commit's own in-transaction record read (where a missing row is corruption),
/// `Ok(None)` is a normal outcome here (the job id never existed, or its terminal row has since been
/// pruned by `Database::prune_index_job_history`) — not a corruption signal.
pub fn ddl_job_status(db: &Database, job_id: IndexJobId) -> Result<Option<JobRecord>, ExecError> {
    Ok(db.snapshot_read()?.index_job(job_id.get())?)
}

/// [`execute_ddl`] in the transaction `statement` already holds, which it commits.
pub(crate) fn execute_ddl_in(
    physical: &PhysicalParsedStatement,
    statement: IndexStatement<'_>,
) -> Result<DdlOutcome, ExecError> {
    let registration = match &physical.statement {
        PhysicalStatement::CreateIndex(c) => statement.create(&c.source_label, &c.source_prop)?,
        PhysicalStatement::DropIndex(d) => statement.drop_index(&d.source_label, &d.source_prop)?,
        PhysicalStatement::Query(_) => {
            return Err(ExecError::Unsupported(
                "execute_ddl called with a non-DDL statement",
            ))
        }
    };
    Ok(DdlOutcome {
        job_id: registration.job_id,
        job: registration.record,
    })
}

/// Execute a DDL statement (`CREATE INDEX`/`DROP INDEX`) in auto-commit mode — the **only** way to
/// run DDL: unlike [`crate::execute::execute`]/`execute_write`/`execute_write_and_commit`, this
/// takes the storage [`Database`] handle directly rather than a write transaction/read product, since
/// `Database::create_index`/`drop_index` manage their own commit internally. A non-DDL
/// `physical.statement` is a caller error (route it through `execute`/`execute_write` instead).
pub fn execute_ddl(
    physical: &PhysicalParsedStatement,
    db: &Database,
) -> Result<DdlOutcome, ExecError> {
    match &physical.statement {
        PhysicalStatement::CreateIndex(c) => execute_create_index(db, c),
        PhysicalStatement::DropIndex(d) => execute_drop_index(db, d),
        PhysicalStatement::Query(_) => Err(ExecError::Unsupported(
            "execute_ddl called on a non-DDL statement",
        )),
    }
}
