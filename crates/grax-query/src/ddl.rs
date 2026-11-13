//! `execute_ddl` — `CREATE INDEX`/`DROP INDEX` execution (`plan/4/phase-4-slices.md` slice 16a;
//! `plan/4/phase-4-query-language.md` design-detail step 6: "DDL statements bypass the operator tree
//! and call `grax-storage`'s durable index-job DDL ... directly").
//!
//! **Why this is not just another arm of [`crate::execute::execute_write`]:** every read/write
//! entrypoint in [`crate::execute`] is built around a [`grax_storage::WriteTxn`] (or a read-only
//! explicit read product) — neither carries a handle to the owning
//! [`grax_storage::Database`]. `Database::create_index`/`drop_index` are themselves auto-commit-only
//! (storage's own doc: "there is no `WriteTxn::create_index`") — they open and commit their own
//! internal `WriteTxn`. So DDL categorically cannot run through the existing entrypoints; it needs
//! the `&Database` handle directly, which is what this function takes.

use grax_core::{LabelId, PropKeyId};
use grax_storage::{Database, IndexJobId, IndexReadProduct, JobRecord, StorageError};

use crate::bind::{BoundCreateIndexStatement, BoundDropIndexStatement, BoundLabel, BoundPropKey};
use crate::execute::ExecError;
use crate::physical::{PhysicalParsedStatement, PhysicalStatement};

/// The result of executing one DDL statement: the durable job it registered, plus that job's
/// record as observed immediately after the registering commit (`plan/4/phase-4-query-language.md`:
/// "each statement atomically registers `BUILDING`/`DROPPING` and returns `IndexJobId` + state").
#[derive(Clone, Debug, PartialEq)]
pub struct DdlOutcome {
    pub job_id: IndexJobId,
    pub job: JobRecord,
}

/// Resolve `label`/`prop` for a `DROP INDEX` without durably interning either name when no index
/// actually exists for it. A `DROP INDEX` naming a never-interned label/prop is *guaranteed* to
/// fail (an index can't exist over names nothing has interned); interning first would durably burn a
/// fresh, never-reusable dictionary entry (ADR: ids are monotonic, no reuse) on a statement that was
/// always going to error. Interns provisionally inside one `WriteTxn`, checks `index_definition`
/// against that *same* uncommitted view, and only commits if an index is actually there to drop —
/// otherwise rolls back (no durable side effect at all) and reports [`StorageError::IndexNotFound`]
/// with the resolved-but-never-persisted ids. When the index does exist, the names were necessarily
/// already interned by whatever created it, so `intern_label`/`intern_propkey` here are
/// cache-fast-path reads, not new allocations — the commit in that branch is a no-op over the
/// dictionary tables. Short-circuits when both names are already `Known` — no interning risk to guard
/// against, so there's nothing to gain from the extra `WriteTxn`; `execute_drop_index`'s own
/// `drop_index` call reports `IndexNotFound` correctly either way.
///
/// This is the DROP counterpart to CREATE's atomic name-aware storage registration (Slice 04d): DROP
/// keeps this query-side resolve+check because storage has no accepted typed, name-aware DROP
/// registration primitive; do not broaden Slice 04 to add one.
fn resolve_names_for_drop(
    db: &Database,
    label: &BoundLabel,
    prop: &BoundPropKey,
) -> Result<(LabelId, PropKeyId), StorageError> {
    if let (BoundLabel::Known(l), BoundPropKey::Known(p)) = (label, prop) {
        return Ok((*l, *p));
    }
    let w = db.begin_write()?;
    let l = match label {
        BoundLabel::Known(id) => *id,
        BoundLabel::Unknown(name) => w.intern_label(name)?,
    };
    let p = match prop {
        BoundPropKey::Known(id) => *id,
        BoundPropKey::Unknown(name) => w.intern_propkey(name)?,
    };
    if w.local_read().index_definition(l.get(), p.get())?.is_none() {
        w.rollback();
        return Err(StorageError::IndexNotFound { label: l, prop: p });
    }
    w.commit()?;
    Ok((l, p))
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

/// Execute a `DROP INDEX` statement through the storage-owned, record-returning registration (Phase 5
/// Slice 14c): [`resolve_names_for_drop`] resolves the target label/prop (interning only when an index
/// actually exists to drop, never durably burning a dictionary entry on a doomed statement), then
/// [`Database::drop_index_registered`] withdraws the current definition, cancels an in-flight create
/// job, and captures the spawned cleanup job's record — all in **one** registering transaction —
/// returning the typed [`grax_storage::IndexRegistration`] only after that commit succeeds. The
/// [`DdlOutcome`] is built directly from that owned result.
///
/// This replaces the old `drop_index -> fetch_job` sequence, whose `fetch_job` was a **separate,
/// fallible** post-commit read: if it failed (or the job became terminal and was pruned between commit
/// and fetch), a durably-committed drop was reported as an error even though the mutation had already
/// landed. There is now no post-commit `read_view`/`index_job` lookup at all — the cleanup job is
/// visible only because storage returned it after `WriteTxn::commit` succeeded (ADR-041/048/060) —
/// making `execute_drop_index` structurally parallel to [`execute_create_index`] and closing the
/// commit-then-fail gap by construction (Principle 4 / ADR-037).
pub fn execute_drop_index(
    db: &Database,
    stmt: &BoundDropIndexStatement,
) -> Result<DdlOutcome, ExecError> {
    let (label, prop) = resolve_names_for_drop(db, &stmt.label, &stmt.prop)?;
    let registration = db.drop_index_registered(label, prop)?;
    Ok(DdlOutcome {
        job_id: registration.job_id,
        job: registration.record,
    })
}

/// Look up a durable DDL job's current record by id — the query-layer surface a caller polls to
/// observe a `Building -> Online|Failed|Cancelled` / `Dropping -> Removed` transition
/// (`plan/4/phase-4-slices.md` slice 16c; the actual segment-by-segment progress is driven by
/// `Database::run_index_job_segment`/`IndexScheduler`, outside this crate's scope). Unlike a
/// registering commit's own in-transaction record read (where a missing row is corruption),
/// `Ok(None)` is a normal outcome here (the job id never existed, or its terminal row has since been
/// pruned by `Database::prune_index_job_history`) — not a corruption signal.
pub fn ddl_job_status(db: &Database, job_id: IndexJobId) -> Result<Option<JobRecord>, ExecError> {
    Ok(db.snapshot_read()?.index_job(job_id.get())?)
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
