//! Phase 5 Slice 05c — the parse-once, class-driven preparation boundary.
//!
//! This is the one place source becomes a routed, prepared statement:
//!
//! ```text
//! source text
//!   -> parse exactly once            (dispatch_statement, the raw-source convenience)
//!   -> ParsedStatement::class()      (05a: the single classification source of truth)
//!   -> acquire the class-appropriate transaction/view  (before any bind/plan)
//!   -> prepare_statement over that exact view          (05b)
//!   -> return the prepared value paired with the correct lifecycle owner
//! ```
//!
//! [`dispatch_parsed_statement`] is the structural no-reparse seam: it consumes an already-parsed
//! [`ParsedStatement`] and has no source string it could ever parse again, so reparsing inside a lane
//! is impossible by construction. [`dispatch_statement`] is the only function that parses, and it
//! parses exactly once.
//!
//! Routing is driven **entirely** by [`ParsedStatement::class`] (05a) — this module never inspects
//! AST variants, modifiers, write vectors, or DDL syntax itself. Consequently `EXPLAIN` (always
//! `Read`) never acquires a `WriteTxn`, and `PROFILE` inherits its wrapped statement's class.
//!
//! [`dispatch_statement`]/[`dispatch_parsed_statement`] prepare and route only — they never execute,
//! mutate, commit, or log. Phase 5 Slice 05f3 adds [`execute_dispatched_statement`], the synchronous
//! adapter that *consumes* an already-[`DispatchedStatement`] and drives it to a core-owned
//! [`grax_core::StatementOutcome`]/[`grax_core::StatementFailure`] — the one place a dispatched value
//! is executed, rendered, or logged.
//!
//! **Review correction (post-05f3):** [`DispatchedStatement`] is opaque — its fields, including which
//! [`Database`] it was dispatched against, are private. Only this module can construct one (at the
//! single point [`dispatch_parsed_statement`] selects a class/transaction), and the only public
//! operations are [`DispatchedStatement::lane`] (introspection) and passing the value by value into
//! [`execute_dispatched_statement`]. Two consequences: (1) [`execute_dispatched_statement`] takes no
//! separate `&Database` — the exact backend a statement was dispatched against travels with it, so
//! there is no argument a caller could mismatch and no way to stamp one database's records/DDL with
//! another's identity; (2) no downstream code can destructure a live snapshot/`WriteTxn` out,
//! tamper with it and reconstruct an inconsistent value — every
//! invariant this module relies on when executing is therefore enforced by construction, not by a
//! caller's good behavior.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;

use grax_core::{CancellationToken, Deadline, MemoryGovernor, StatementFailure};
use grax_core::{PublicPlanArg, StatementOutcome, Value};
use grax_storage::{Database, IndexStatement, RefCatalog, SnapshotRead};
use grax_storage::{StorageError, WriteTxn};
use grax_topology::TopologyImpl;
use grax_traverse::Caps;

use crate::ddl::{execute_ddl, execute_ddl_in};
use crate::execute::{
    execute_logged_product, execute_profile_and_commit_logged, execute_profile_logged_read_product,
    execute_write_and_commit_logged, ExecError, DDL_VIA_NON_DDL_ENTRYPOINT,
};
use crate::explain::render_plan_with_caps;
use crate::outcome::{result_set_into_rows_outcome, result_set_into_write_outcome};
use crate::parallel::{self, QueryThreads};
use crate::parser::{parse_statement, ParseError};
use crate::physical::PhysicalParsedStatement;
use crate::prepare::{
    prepare_statement_with_product, prepare_write_statement, PrepareError, PreparedStatement,
};
use crate::profile::ProfileOutcome;
use crate::querylog::{log_query, QueryLogCtx};
use crate::statement::{ParsedStatement, StatementClass, StatementModifier};

/// A prepared statement paired with the transaction lifecycle its class selected and the exact
/// [`Database`] backend that selected it — exactly what 05f execution consumes. Deliberately not
/// `Clone`/`Copy`/`Debug`: it owns live snapshot/write-transaction handles that must not be
/// duplicated, and dropping any variant deterministically releases its registry slot / write permit
/// through the existing transaction RAII.
// The `Write` variant is larger than the others because it holds a real `WriteTxn` — an inherent
// cost of retaining the live transaction, not incidental data. This value is short-lived (created by
// dispatch, immediately matched, then consumed or dropped by the caller), so boxing the transaction
// would add a heap allocation on every dispatch to save stack that is never held long — the same
// tradeoff `PhysicalPlan` documents for its own unboxed large variant. The difference is accepted.
#[allow(clippy::large_enum_variant)]
enum DispatchedInner<'db> {
    /// A read (or any `EXPLAIN`, or a read `PROFILE`): prepared against the explicit snapshot
    /// retained here — the same product execution reads through, never dropped and reopened.
    Read {
        snapshot: SnapshotRead,
        prepared: PreparedStatement,
    },
    /// A write (or a write `PROFILE`): the [`WriteTxn`] was opened **before** bind/plan and its
    /// own-view drove preparation (ADR-065 read-your-own-writes), even when this statement interned
    /// nothing during preparation. The same transaction is retained for 05f to execute + commit.
    Write {
        txn: WriteTxn<'db>,
        prepared: PreparedStatement,
    },
    /// `CREATE`/`DROP INDEX` (or a DDL `PROFILE`). Without a control it is prepared through a
    /// temporary counted read snapshot, released before returning, and 05f runs it on storage's
    /// atomic auto-commit path from the retained `db` (`execute_ddl`, ADR-029). Under a control it
    /// holds the write lane in `statement`, which 05f commits.
    Ddl {
        prepared: PreparedStatement,
        statement: Option<IndexStatement<'db>>,
    },
}

/// The `split` argument of the plan of an `EXPLAIN` or `PROFILE`.
#[derive(Debug, Clone, Copy)]
pub struct SplitNote {
    /// The steps from the first segment's root to the aggregation.
    steps: usize,
    value: &'static str,
}

impl SplitNote {
    /// Adds the argument to the plan of `result`, a failed `PROFILE`'s partial one included.
    pub fn add_to(self, result: &mut Result<StatementOutcome, StatementFailure>) {
        let plan = match result {
            Ok(StatementOutcome::Plan { plan }) => Some(plan),
            Ok(_) => None,
            Err(failure) => failure.partial_plan.as_mut(),
        };
        let mut node = plan.and_then(|plan| plan.segments.first_mut());
        for _ in 0..self.steps {
            node = node.and_then(|node| node.children.first_mut());
        }
        if let Some(node) = node {
            node.args.push(PublicPlanArg {
                name: "split".to_owned(),
                value: self.value.to_owned(),
            });
        }
    }
}

/// The routed, prepared value dispatch produces. Opaque on purpose (review correction, see this
/// module's top doc): `db`/`inner` are private, so no caller outside this module can read, replace,
/// or reconstruct either field — the only public operations are [`DispatchedStatement::lane`] and
/// consuming the value whole via [`execute_dispatched_statement`]. This is what makes the exact
/// backend a statement was prepared against travel *with* the value instead of being a second,
/// independently suppliable argument that could name a different database.
pub struct DispatchedStatement<'db> {
    db: &'db Database,
    inner: DispatchedInner<'db>,
}

impl<'db> DispatchedStatement<'db> {
    /// What this statement's plan says of a split on a server with `threads`: only an `EXPLAIN`
    /// or `PROFILE` of a read that such a server would split says anything. Ask before the
    /// statement is executed, for it reads the snapshot the statement holds.
    pub fn split_note(&self, threads: &Arc<QueryThreads>) -> Option<SplitNote> {
        let DispatchedInner::Read { snapshot, prepared } = &self.inner else {
            return None;
        };
        let value = match prepared.physical.modifier? {
            StatementModifier::Explain => "id ranges",
            StatementModifier::Profile => "not under PROFILE",
        };
        let steps = parallel::split_at(snapshot, &prepared.physical, threads)?;
        Some(SplitNote { steps, value })
    }

    /// The [`StatementClass`] lane [`dispatch_parsed_statement`] selected for this statement —
    /// read-only introspection that exposes no transaction, view, prepared statement, or database
    /// handle.
    pub fn lane(&self) -> StatementClass {
        match &self.inner {
            DispatchedInner::Read { .. } => StatementClass::Read,
            DispatchedInner::Write { .. } => StatementClass::Write,
            DispatchedInner::Ddl { .. } => StatementClass::Ddl,
        }
    }

    /// The success-diagnostic collection this statement's binding produced (Core-P6B R05) —
    /// read-only introspection mirroring [`lane`](Self::lane)'s own contract: exposes no
    /// transaction, view, prepared statement, or database handle. `grax-server` never calls this
    /// (it has no need to yet); sub-slice 2d is the first consumer this accessor exists for, and the
    /// embedded `grax` facade reaches diagnostics through its own separate path for the ordinary-
    /// write case (sub-slice 2b's Story 3), not through this accessor.
    pub fn diagnostics(&self) -> &[grax_core::Diagnostic] {
        match &self.inner {
            DispatchedInner::Read { prepared, .. } => &prepared.diagnostics,
            DispatchedInner::Write { prepared, .. } => &prepared.diagnostics,
            DispatchedInner::Ddl { prepared, .. } => &prepared.diagnostics,
        }
    }

    /// Sub-slice 4b (ADR-084, R13): the finite-if-`ApplyUnwind`, `Caps::default()`-otherwise value
    /// a caller who cannot see the underlying physical plan (this type's own deliberate opacity,
    /// see this module's top doc) should pass to [`execute_dispatched_statement`] as `caps` — the
    /// standard plan-shape-conditional decision, computed via [`crate::physical::default_caps_for`]
    /// against the plan retained internally. Mirrors [`lane`](Self::lane)/[`diagnostics`]
    /// (Self::diagnostics)'s own contract: read-only introspection exposing no transaction, view,
    /// prepared statement, or database handle — only the one derived `Caps` value. A caller that
    /// deliberately wants a different `Caps` (e.g. a test exercising a custom cap) still supplies
    /// its own value directly to `execute_dispatched_statement`; this accessor only supplies the
    /// standard default for callers with no other way to compute it.
    pub fn default_caps(&self) -> Caps {
        let physical = match &self.inner {
            DispatchedInner::Read { prepared, .. } => &prepared.physical,
            DispatchedInner::Write { prepared, .. } => &prepared.physical,
            DispatchedInner::Ddl { prepared, .. } => &prepared.physical,
        };
        crate::physical::default_caps_for(physical)
    }
}

/// A dispatch failure, preserving the originating error family without flattening or stringifying
/// it. The owner-local, exhaustive `ErrorCode` mapping is supplied by [`DispatchError::code`]
/// (Phase 5 Slice 05e3e).
#[derive(Debug, thiserror::Error)]
pub enum DispatchError {
    /// The one source parse ([`dispatch_statement`]) failed. `dispatch_parsed_statement` never
    /// produces this — it takes an already-parsed value.
    #[error("parse failed: {0}")]
    Parse(#[source] ParseError),
    /// Acquiring the class-appropriate read snapshot or write transaction failed (e.g. read
    /// admission saturated -> [`StorageError::Busy`]).
    #[error("transaction acquisition failed: {0}")]
    Storage(#[source] StorageError),
    /// Selected-view bind/plan ([`prepare_statement`]) failed.
    #[error("preparation failed: {0}")]
    Prepare(#[source] PrepareError),
}

impl DispatchError {
    /// Phase 5 Slice 05e3e: exhaustive, no wildcard. Every arm delegates to its typed source's own
    /// classification rather than duplicating a lower mapping here.
    pub const fn code(&self) -> grax_core::ErrorCode {
        match self {
            DispatchError::Parse(source) => source.code(),
            DispatchError::Storage(source) => source.code(),
            DispatchError::Prepare(source) => source.code(),
        }
    }
}

/// Parse `src` **exactly once** and forward the owned [`ParsedStatement`] straight into
/// [`dispatch_parsed_statement`]. This is the only parser call in the dispatch path; there is no
/// second parse for logging, classification, normalization, errors, or a lane.
pub fn dispatch_statement<'db>(
    db: &'db Database,
    src: &str,
) -> Result<DispatchedStatement<'db>, DispatchError> {
    let parsed = parse_statement(src).map_err(DispatchError::Parse)?;
    dispatch_parsed_statement(db, parsed)
}

/// Route an already-parsed statement by its snapshot-free [`class`](ParsedStatement::class), open the
/// class-appropriate transaction/view, and prepare the *same* parsed value through it (never a
/// reconstructed, normalized, serialized, or reparsed one).
///
/// Acquisition always precedes bind/plan, so no class ever binds or plans before its selected
/// transaction/view exists. On any error the acquired snapshot/`WriteTxn` local is dropped by
/// ordinary RAII, releasing its read slot / write permit and aborting the uncommitted write — no
/// `catch_unwind`, manual storage cleanup, or detached task.
pub fn dispatch_parsed_statement<'db>(
    db: &'db Database,
    parsed: ParsedStatement,
) -> Result<DispatchedStatement<'db>, DispatchError> {
    dispatch(db, parsed, None)
}

/// [`dispatch_parsed_statement`] for a caller that shares the database with others: `CREATE INDEX`
/// and `DROP INDEX` wait for the write lane, as writes do, instead of reading before it, which a
/// run of maintenance refuses. They hold it from here until [`execute_dispatched_statement`] has
/// committed them. `cancel` or `deadline` can refuse them until that commit begins, and nothing is
/// then stored. Other statements are dispatched as [`dispatch_parsed_statement`] does, under no
/// control.
pub fn dispatch_parsed_statement_controlled<'db>(
    db: &'db Database,
    parsed: ParsedStatement,
    cancel: &CancellationToken,
    deadline: Option<Deadline>,
) -> Result<DispatchedStatement<'db>, DispatchError> {
    dispatch(db, parsed, Some((cancel, deadline)))
}

fn dispatch<'db>(
    db: &'db Database,
    parsed: ParsedStatement,
    control: Option<(&CancellationToken, Option<Deadline>)>,
) -> Result<DispatchedStatement<'db>, DispatchError> {
    // Classify before touching storage; route exhaustively with no fallback/wildcard.
    match parsed.class() {
        StatementClass::Read => {
            let snapshot = db.snapshot_read().map_err(DispatchError::Storage)?;
            let prepared = prepare_statement_with_product(&parsed, &snapshot)
                .map_err(DispatchError::Prepare)?;
            Ok(DispatchedStatement {
                db,
                inner: DispatchedInner::Read { snapshot, prepared },
            })
        }
        StatementClass::Write => {
            // Open the WriteTxn BEFORE bind/plan and prepare through its own-view (ADR-065), even if
            // this statement interns nothing while preparing. The same transaction is retained.
            let txn = db.begin_write().map_err(DispatchError::Storage)?;
            let prepared =
                prepare_write_statement(&parsed, &txn).map_err(DispatchError::Prepare)?;
            Ok(DispatchedStatement {
                db,
                inner: DispatchedInner::Write { txn, prepared },
            })
        }
        StatementClass::Ddl => {
            // A store that refuses writes answers first: a read could fail with another error.
            if let (None, Some(refusal)) = (parsed.modifier, db.write_refusal()) {
                return Err(DispatchError::Storage(refusal));
            }
            let statement = match (control, parsed.modifier) {
                // Planned and committed in one hold of the write lane.
                (Some((cancel, deadline)), None) => Some(
                    db.begin_index_statement(cancel, deadline)
                        .map_err(DispatchError::Storage)?,
                ),
                // DDL plans over a temporary counted read snapshot, released before returning.
                _ => None,
            };
            let prepared = match &statement {
                Some(statement) => prepare_statement_with_product(&parsed, &statement.view()),
                None => {
                    let snapshot = db.snapshot_read().map_err(DispatchError::Storage)?;
                    prepare_statement_with_product(&parsed, &snapshot)
                }
            }
            .map_err(DispatchError::Prepare)?;
            Ok(DispatchedStatement {
                db,
                inner: DispatchedInner::Ddl {
                    prepared,
                    statement,
                },
            })
        }
    }
}

/// Render `physical` (never executes, never fails) and emit exactly one query-log event through the
/// existing fixed-label [`log_query`] seam — the smallest composition every `EXPLAIN` lane (a read, a
/// write, or DDL) shares, since rendering has no logged wrapper of its own the way
/// `execute_logged`/`execute_write_and_commit_logged`/`execute_profile_logged` do. Always logs
/// `Ok(0)`: a plan-only render produces no rows, and it cannot fail, so there is no `ExecError` to
/// report.
fn render_and_log(
    src: &str,
    physical: &PhysicalParsedStatement,
    params: &HashMap<String, Value>,
    caps: Caps,
    ctx: QueryLogCtx<'_>,
) -> StatementOutcome {
    let start = Instant::now();
    let doc = render_plan_with_caps(physical, caps);
    log_query(src, params, physical, start.elapsed(), Ok(0), ctx);
    StatementOutcome::Plan { plan: doc.into() }
}

/// Project a [`ProfileOutcome`] into the public success/failure boundary (ADR-064's partial-PROFILE
/// rule): `Complete` carries the
/// annotated plan forward as a success; `Partial` keeps its already-collected annotated plan in
/// [`StatementFailure::with_partial_plan`] rather than discarding it; `Failed` never had a plan to
/// report, so it uses the ordinary [`StatementFailure::new`].
fn profile_outcome_into_result(
    outcome: ProfileOutcome,
) -> Result<StatementOutcome, StatementFailure> {
    match outcome {
        ProfileOutcome::Complete { plan, .. } => Ok(StatementOutcome::Plan { plan: plan.into() }),
        ProfileOutcome::Partial { plan, error } => Err(StatementFailure::with_partial_plan(
            error.code(),
            plan.into(),
        )),
        ProfileOutcome::Failed(error) => Err(StatementFailure::new(error.code())),
    }
}

/// Phase 5 Slice 05f3: the synchronous outcome-producing adapter over an already-dispatched
/// statement ([`dispatch_statement`]/[`dispatch_parsed_statement`], 05c). Consumes `dispatched` by
/// value and matches its retained lane against the prepared physical statement's `EXPLAIN`/`PROFILE`
/// modifier **exhaustively, with no fallback**:
/// plain read/write/DDL execute through the existing logged executors; any
/// `EXPLAIN` renders only and never mutates; `PROFILE` read/write execute through the existing
/// logged profiling executors; `PROFILE`-wrapped DDL preserves the accepted `profile_on_ddl_is_failed`
/// contract (ADR-064) by never executing/mutating and never inventing metrics.
///
/// `src` is taken only for [`crate::redact::normalize`]/query-log correlation — this function never
/// parses it (the statement was already parsed once, by whichever `dispatch_*` call produced
/// `dispatched`). There is deliberately **no** separate `&Database` parameter (review correction):
/// `dispatched` already carries the exact backend it was prepared against, opaquely, and this
/// function only ever reads that embedded handle — supplying [`Database::database_id`] to every
/// executor and the only handle atomic DDL (`execute_ddl`) can run through. A caller therefore has no
/// argument through which a *different* database's identity could reach this statement's execution,
/// commit, or entity lineage.
///
/// **One selected snapshot.** A `Read` lane moves its retained [`SnapshotRead`] into a
/// [`TopologyImpl`] and builds [`RefCatalog`] from that topology's exact product — never a
/// second `Database::snapshot_read`/`read_view`/`begin_read`. Because `DispatchedStatement` is
/// opaque, the only snapshot that reaches this point is the one explicit product
/// [`dispatch_parsed_statement`] opened and used for preparation. A `Write`
/// lane's retained [`WriteTxn`] is consumed directly by [`execute_write_and_commit_logged`]/
/// [`execute_profile_and_commit_logged`], which own its whole commit-or-rollback discipline; an
/// `EXPLAIN`-wrapped write instead rolls it back unexecuted. Every borrow this function creates is
/// scoped to the arm that uses it, so the retained read slot / write permit is always zero by the
/// time this function returns — a returned [`StatementOutcome`]/[`StatementFailure`] never holds a
/// transaction, view, or catalog borrow.
pub fn execute_dispatched_statement<'db>(
    src: &str,
    dispatched: DispatchedStatement<'db>,
    params: &HashMap<String, Value>,
    governor: &MemoryGovernor,
    caps: Caps,
    ctx: QueryLogCtx<'_>,
) -> Result<StatementOutcome, StatementFailure> {
    let DispatchedStatement { db, inner } = dispatched;
    match inner {
        DispatchedInner::Read { snapshot, prepared } => match prepared.physical.modifier {
            None => {
                let topo = TopologyImpl::store(snapshot);
                let catalog = RefCatalog::new(topo.read());
                execute_logged_product(
                    src,
                    &prepared.physical,
                    &prepared.scopes,
                    topo.read(),
                    &topo,
                    &catalog,
                    params,
                    db.database_id(),
                    governor,
                    caps,
                    ctx,
                )
                .map(result_set_into_rows_outcome)
                .map_err(|e| StatementFailure::new(e.code()))
            }
            Some(StatementModifier::Explain) => {
                // EXPLAIN never executes: release the retained read slot without ever building a
                // topology/catalog over it.
                drop(snapshot);
                Ok(render_and_log(src, &prepared.physical, params, caps, ctx))
            }
            Some(StatementModifier::Profile) => {
                let topo = TopologyImpl::store(snapshot);
                let catalog = RefCatalog::new(topo.read());
                let outcome = execute_profile_logged_read_product(
                    src,
                    &prepared.physical,
                    &prepared.scopes,
                    topo.read(),
                    &topo,
                    &catalog,
                    params,
                    db.database_id(),
                    governor,
                    caps,
                    ctx,
                );
                profile_outcome_into_result(outcome)
            }
        },
        DispatchedInner::Write { txn, prepared } => match prepared.physical.modifier {
            None => execute_write_and_commit_logged(
                src,
                &prepared.physical,
                &prepared.scopes,
                txn,
                params,
                db.database_id(),
                governor,
                caps,
                ctx,
                // Slice 11a: this dispatch entry attaches no cancel token / deadline (the controlled
                // server writer lane wires them in a later slice); `None, None` = pre-11a behavior.
                None,
                None,
            )
            .map(result_set_into_write_outcome)
            .map_err(|e| StatementFailure::new(e.code())),
            Some(StatementModifier::Explain) => {
                // Defensive total case: normal dispatch never produces a Write-lane EXPLAIN (it
                // forces the Read class), but stay total/side-effect-free anyway -- render only, and
                // roll back the retained WriteTxn rather than ever running/committing it.
                txn.rollback();
                Ok(render_and_log(src, &prepared.physical, params, caps, ctx))
            }
            Some(StatementModifier::Profile) => {
                let outcome = execute_profile_and_commit_logged(
                    src,
                    &prepared.physical,
                    &prepared.scopes,
                    txn,
                    params,
                    db.database_id(),
                    governor,
                    caps,
                    ctx,
                );
                profile_outcome_into_result(outcome)
            }
        },
        DispatchedInner::Ddl {
            prepared,
            statement,
        } => match prepared.physical.modifier {
            None => {
                let start = Instant::now();
                let result = match statement {
                    Some(statement) => execute_ddl_in(&prepared.physical, statement),
                    None => execute_ddl(&prepared.physical, db),
                };
                let for_log: Result<u64, &ExecError> = result.as_ref().map(|_| 0u64);
                log_query(
                    src,
                    params,
                    &prepared.physical,
                    start.elapsed(),
                    for_log,
                    ctx,
                );
                result
                    .map(StatementOutcome::from)
                    .map_err(|e| StatementFailure::new(e.code()))
            }
            Some(StatementModifier::Explain) => {
                // Defensive total case: normal dispatch never produces a Ddl-lane EXPLAIN either, but
                // render only and never touch storage.
                Ok(render_and_log(src, &prepared.physical, params, caps, ctx))
            }
            Some(StatementModifier::Profile) => {
                // ADR-064's `profile_on_ddl_is_failed`: DDL has no profiled operator tree, so this
                // must never execute/mutate or invent rows/work/time. Report the exact same stable
                // failure a PROFILE-wrapped DDL produces if routed through a non-DDL execution
                // entrypoint (`crate::execute::compile_query`'s own `write.is_none()` arm) -- there is
                // no live topology/catalog to compile through here (DDL's temporary read snapshot was
                // already released by dispatch), so this constructs that identical error directly
                // rather than opening a fresh, unnecessary snapshot only to reject it.
                let start = Instant::now();
                let error = ExecError::Unsupported(DDL_VIA_NON_DDL_ENTRYPOINT);
                log_query(
                    src,
                    params,
                    &prepared.physical,
                    start.elapsed(),
                    Err(&error),
                    ctx,
                );
                Err(StatementFailure::new(error.code()))
            }
        },
    }
}

/// Phase 5 Slice 05f5: the one raw-source convenience, composing the accepted lower engine without
/// duplicating any of it:
///
/// ```text
/// dispatch_statement(db, src)             // the sole parse, class, acquisition, bind, and plan
///   -> map DispatchError::code() into StatementFailure::new(code)
///   -> execute_dispatched_statement(...)  // 05f3/05f4's adapter, called exactly once
///   -> owned StatementOutcome or owned StatementFailure
/// ```
///
/// [`dispatch_statement`] remains the sole parser on this path — `src` is parsed exactly once,
/// inside that call, and passed through unparsed a second time only so
/// [`execute_dispatched_statement`] can normalize/log it. A dispatch failure's
/// [`DispatchError::code`] maps directly into [`StatementFailure::new`]: there is no second match on
/// `ParseError`/`PrepareError`/`StorageError`, no reformatted/stringified/inferred code, and — because
/// a dispatch failure never reached a physical statement — no partial plan and no query-log event.
/// Every other behavior (transaction selection before bind/plan, EXPLAIN/PROFILE routing, commit
/// discipline, sanitized logging) is exactly whatever [`dispatch_statement`] and
/// [`execute_dispatched_statement`] already do; this function adds no branch, policy, retry, or
/// second governor/logger/mapping of its own. The returned value is owned and holds no borrow of
/// `db`, `src`, `params`, or `governor` (see [`execute_dispatched_statement`]'s own ownership note).
pub fn execute_statement(
    db: &Database,
    src: &str,
    params: &HashMap<String, Value>,
    governor: &MemoryGovernor,
    caps: Caps,
    ctx: QueryLogCtx<'_>,
) -> Result<StatementOutcome, StatementFailure> {
    let dispatched = dispatch_statement(db, src).map_err(|e| StatementFailure::new(e.code()))?;
    execute_dispatched_statement(src, dispatched, params, governor, caps, ctx)
}

// ---- Review correction: adapter-level defensive-arm proofs -------------------------------------
//
// Normal dispatch (`dispatch_statement`/`dispatch_parsed_statement`) never produces a `Write` or
// `Ddl` lane carrying an `EXPLAIN` modifier -- `ParsedStatement::class` always routes any `EXPLAIN`
// to the `Read` lane. Now that `DispatchedStatement` is opaque, that combination can no longer be
// constructed from outside this module at all (this closes a hole: it used to be
// publicly destructurable/reconstructible). These two lanes' `Some(StatementModifier::Explain)`
// arms are therefore unreachable through any public safe input -- but `execute_dispatched_statement`
// still matches every modifier exhaustively, so these in-crate unit tests construct the combination
// directly (same-module access to `DispatchedInner`'s private fields) to prove those defensive arms
// themselves stay total and side-effect-free: an `EXPLAIN` never executes or mutates, whichever
// lane it arrives in.
#[cfg(test)]
mod phase5_tests {
    use super::*;
    use grax_storage::Catalog;
    use grax_testkit::{
        OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget,
    };
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::Arc;

    /// A minimal `tracing::Subscriber` that only counts `grax_query::querylog` events -- enough to
    /// prove "exactly one log event" here without duplicating the full field-capturing subscriber
    /// `tests/phase5_statement.rs` uses (a separate integration-test compilation unit that cannot
    /// share code with this in-crate unit test).
    struct QueryLogEventCounter(Arc<AtomicU64>);

    impl tracing::Subscriber for QueryLogEventCounter {
        fn enabled(&self, _metadata: &tracing::Metadata<'_>) -> bool {
            true
        }
        fn new_span(&self, _span: &tracing::span::Attributes<'_>) -> tracing::span::Id {
            tracing::span::Id::from_u64(1)
        }
        fn record(&self, _span: &tracing::span::Id, _values: &tracing::span::Record<'_>) {}
        fn record_follows_from(&self, _span: &tracing::span::Id, _follows: &tracing::span::Id) {}
        fn event(&self, event: &tracing::Event<'_>) {
            if event.metadata().target() == "grax_query::querylog" {
                self.0.fetch_add(1, Ordering::AcqRel);
            }
        }
        fn enter(&self, _span: &tracing::span::Id) {}
        fn exit(&self, _span: &tracing::span::Id) {}
    }

    fn count_query_log_events(f: impl FnOnce()) -> u64 {
        let count = Arc::new(AtomicU64::new(0));
        let sub = QueryLogEventCounter(count.clone());
        tracing::subscriber::with_default(sub, f);
        count.load(Ordering::Acquire)
    }

    #[test]
    fn a_dispatched_index_statement_stores_nothing_once_cancelled_or_expired() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("ddl-control").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let borrowed = owned.borrow();
        let db = borrowed.handle();
        let governor = MemoryGovernor::new(1 << 20);
        let params = HashMap::new();
        db.create_index_named("L", "kept")
            .expect("an index to drop");
        for src in ["CREATE INDEX ON :L(name)", "DROP INDEX ON :L(kept)"] {
            let cancel = CancellationToken::new();
            let expired = Some(Deadline::after(std::time::Duration::ZERO));
            let refused = dispatch_parsed_statement_controlled(
                db,
                parse_statement(src).expect("parse"),
                &cancel,
                expired,
            );
            assert!(
                matches!(
                    refused,
                    Err(DispatchError::Storage(StorageError::DeadlineExceeded))
                ),
                "{src}"
            );

            let dispatched = dispatch_parsed_statement_controlled(
                db,
                parse_statement(src).expect("parse"),
                &cancel,
                None,
            )
            .expect("dispatched");
            assert!(
                db.write_txn_active(),
                "{src}: the lane is held until it commits"
            );
            let before = db.commit_seq().expect("commit seq");
            cancel.cancel();
            let failure = execute_dispatched_statement(
                src,
                dispatched,
                &params,
                &governor,
                Caps::default(),
                QueryLogCtx::default(),
            )
            .expect_err("cancelled");
            assert_eq!(failure.code, grax_core::ErrorCode::Cancelled, "{src}");
            assert_eq!(db.commit_seq().expect("commit seq"), before, "{src}");
        }
        drop(borrowed);
        owned.close().unwrap();
    }

    /// Run `forced` through the adapter under the event counter and hand back fully owned results —
    /// an explicit function boundary with no `'db` in its return type, so the borrow `forced` holds
    /// on its embedded `Database` provably ends when this call returns.
    fn run_forced(
        src: &str,
        forced: DispatchedStatement<'_>,
        params: &HashMap<String, Value>,
        governor: &MemoryGovernor,
    ) -> (Result<StatementOutcome, StatementFailure>, u64) {
        let mut outcome = None;
        let log_events = count_query_log_events(|| {
            outcome = Some(execute_dispatched_statement(
                src,
                forced,
                params,
                governor,
                Caps::default(),
                QueryLogCtx::default(),
            ));
        });
        (
            outcome.expect("the adapter must run exactly once"),
            log_events,
        )
    }

    #[test]
    fn write_lane_with_explain_modifier_renders_only_and_rolls_back() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("write-explain").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let borrowed = owned.borrow();
        let db = borrowed.handle();
        let src = "CREATE (n:GhostWriteExplain05f3 {tag: 'x'})";

        let parsed = parse_statement(src).unwrap();
        let mut dispatched = dispatch_parsed_statement(db, parsed).unwrap();
        match &mut dispatched.inner {
            DispatchedInner::Write { prepared, .. } => {
                prepared.physical.modifier = Some(StatementModifier::Explain);
            }
            _ => panic!("a plain CREATE must dispatch to the Write lane"),
        }

        let governor = MemoryGovernor::new(1 << 20);
        let params: HashMap<String, Value> = HashMap::new();
        let base_seq = db.commit_seq().unwrap();
        let base_nodes = db.node_count().unwrap();

        let (outcome, log_events) = run_forced(src, dispatched, &params, &governor);

        match outcome {
            Ok(StatementOutcome::Plan { plan }) => {
                assert!(!plan.segments.is_empty(), "a rendered plan is never empty");
            }
            other => panic!("expected StatementOutcome::Plan, got {other:?}"),
        }
        assert_eq!(log_events, 1, "exactly one query-log event");
        assert!(
            !db.write_txn_active(),
            "the retained WriteTxn was rolled back and released, never committed"
        );
        assert_eq!(
            db.commit_seq().unwrap(),
            base_seq,
            "a defensive Write+EXPLAIN never commits"
        );
        assert_eq!(
            db.node_count().unwrap(),
            base_nodes,
            "a defensive Write+EXPLAIN never mutates"
        );
        let view = db.snapshot_read().unwrap();
        assert!(
            RefCatalog::new(&view)
                .label_id("GhostWriteExplain05f3")
                .unwrap()
                .is_none(),
            "a defensive Write+EXPLAIN must not intern the label it renders"
        );
        drop(view);

        drop(borrowed);
        owned.close().unwrap();
    }

    #[test]
    fn ddl_lane_with_explain_modifier_renders_only_and_never_touches_storage() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("ddl-explain").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let borrowed = owned.borrow();
        let db = borrowed.handle();
        let src = "CREATE INDEX ON :GhostDdlExplain05f3(propx05f3)";

        let parsed = parse_statement(src).unwrap();
        let mut dispatched = dispatch_parsed_statement(db, parsed).unwrap();
        match &mut dispatched.inner {
            DispatchedInner::Ddl { prepared, .. } => {
                prepared.physical.modifier = Some(StatementModifier::Explain);
            }
            _ => panic!("a plain CREATE INDEX must dispatch to the Ddl lane"),
        }

        let governor = MemoryGovernor::new(1 << 20);
        let params: HashMap<String, Value> = HashMap::new();
        let base_seq = db.commit_seq().unwrap();
        let base_wakes = db.post_commit_wake_count();

        let (outcome, log_events) = run_forced(src, dispatched, &params, &governor);

        match outcome {
            Ok(StatementOutcome::Plan { plan }) => {
                assert!(!plan.segments.is_empty(), "a rendered plan is never empty");
            }
            other => panic!("expected StatementOutcome::Plan, got {other:?}"),
        }
        assert_eq!(log_events, 1, "exactly one query-log event");
        assert_eq!(
            db.open_read_txn_count(),
            0,
            "a defensive Ddl+EXPLAIN retains no read snapshot"
        );
        assert!(
            !db.write_txn_active(),
            "a defensive Ddl+EXPLAIN never opens a WriteTxn"
        );
        assert_eq!(
            db.commit_seq().unwrap(),
            base_seq,
            "a defensive Ddl+EXPLAIN never commits"
        );
        assert_eq!(
            db.post_commit_wake_count(),
            base_wakes,
            "a defensive Ddl+EXPLAIN never wakes the scheduler"
        );
        let view = db.snapshot_read().unwrap();
        let cat = RefCatalog::new(&view);
        assert!(
            cat.label_id("GhostDdlExplain05f3").unwrap().is_none(),
            "a defensive Ddl+EXPLAIN must not intern the label it renders"
        );
        assert!(
            cat.propkey_id("propx05f3").unwrap().is_none(),
            "a defensive Ddl+EXPLAIN must not intern the property key it renders"
        );
        drop(view);

        drop(borrowed);
        owned.close().unwrap();
    }
}
