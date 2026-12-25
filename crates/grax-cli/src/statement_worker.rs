//! The joinable execution worker (Phase 6 Slice 2d, Story 1). Moves one statement's embedded
//! execution off the shell/editor thread onto its own thread, through a controlled engine call
//! rather than the uncontrolled `Session::run` the shell used before this story: every statement
//! class -- `Read`, `Write` (Phase 6 Slice 4d Story 6), and `Ddl` for both `CREATE INDEX` (Story 7)
//! and `DROP INDEX` (Story 9) -- calls `Session::run_statement_controlled`; `grax-cli` calls the
//! legacy `Session::run_controlled` nowhere at all as of Story 9 (it remains fully intact and
//! unchanged as a stable part of `grax`'s own public API, per Story 1's own
//! characterization -- only this crate's own use of it disappeared). `run_statement_controlled`'s
//! own `Read`/`Write` arms call the identical controlled helpers a direct `run_controlled` call
//! would have called, so those two classes share one cancellation guarantee; its `Ddl` arm (used by
//! both DDL verbs) is different -- a single pre-dispatch cancellation/deadline check, then
//! dispatch/execute with no further mid-drive controlled helper, since no such helper exists for
//! DDL anywhere in the codebase. `grax::Session<'db>` borrows `&'db grax::Database` and cannot cross
//! a thread boundary
//! on its own; the worker instead clones `Database` (cheap -- `Arc`-backed) and constructs a fresh
//! `Session` *inside* the spawned thread, mirroring the pattern already proven in
//! `crates/grax/tests/embedded_gate.rs`'s `controlled_facade_cancels_inflight_read_logs_once_and_releases_resources`.
//! The token passed in has a real owner -- the shell's `statement_control::ControlRegistry` mints one
//! per dispatch (Story 2) -- and, since Story 3 (`Running`) and Story 4 (`Pending`), a real trigger:
//! the terminal shell's SIGINT handler fires it through `ControlRegistry::cancel_running` while this
//! worker is `Running` or while the slot is still `Pending` (i.e. the token arrives pre-cancelled),
//! so the engine call below can return the engine's typed cancellation instead of a result.

use std::collections::HashMap;
use std::time::Instant;

use grax::CancellationToken;
use grax_cli::{render_json_from_storage, render_ndjson_from_storage, TimingSelection};

use crate::backend::RenderedStatement;
#[cfg(test)]
use crate::diagnostic_message;
use crate::presentation::ResultText;
use crate::statement_control::{ControlRegistry, Generation};
use crate::table::shell::render_table_from_storage_timed;
use crate::{FormatSelection, PresentationOptions, StatementDiagnostic, StatementFailure};

/// One statement's outcome once its worker has completed. A worker **panic** is not represented
/// here -- that is `std::thread::JoinHandle::join`'s own `Err`, and the caller treats it as a
/// terminal shell failure (mirroring the existing treatment of a table-write I/O failure), never a
/// recoverable [`StatementFailure`].
pub(crate) enum WorkerOutcome {
    Rendered(RenderedStatement),
    /// Phase 6 Slice 5, Story 7: bundles the failure with its own owned source-line text, so a
    /// caller can report it without a second, separately-threaded copy of the statement's source.
    Failed(StatementDiagnostic),
    /// Story 7 (AC5): `cancel_running` claimed `TerminalCancelled` before this worker called
    /// `publish_terminal`. The shell discards whatever the engine returned and continues to the
    /// next prompt without printing an error or a result.
    CancellationWon,
}

/// Shell-owned at-most-one joinable handle for the current statement's worker. The shell stores a
/// handle immediately after spawning and takes/joins it immediately in the normal completion path,
/// so the slot is always empty when an explicit shutdown seam is reached. The shutdown paths
/// (Story 9) still check the slot as a defensive measure and join any remaining handle before
/// calling `Backend::shutdown` (Phase 6 Slice 5, Story 16).
pub(crate) struct WorkerSlot(Option<std::thread::JoinHandle<WorkerOutcome>>);

impl WorkerSlot {
    pub(crate) fn new() -> Self {
        Self(None)
    }

    /// Store one joinable handle. In production the slot is always empty here (the prior handle was
    /// taken and joined inline before this statement was dispatched). `debug_assert!` catches
    /// violations in test builds; release builds trust the shell's serial invariant.
    pub(crate) fn store(&mut self, handle: std::thread::JoinHandle<WorkerOutcome>) {
        debug_assert!(
            self.0.is_none(),
            "WorkerSlot::store called with an existing handle"
        );
        self.0 = Some(handle);
    }

    /// Take and join any pending handle. Returns `None` when the slot is empty (the common case at
    /// shutdown time). The `Box<dyn Any + Send>` in the `Err` branch is the same panic payload type
    /// `dispatch_line`'s existing panic arm receives.
    pub(crate) fn take_and_join(&mut self) -> Option<std::thread::Result<WorkerOutcome>> {
        self.0.take().map(|h| h.join())
    }
}

/// Derive the statement class by re-parsing the executable source. Returns `Read` if the parse
/// fails (in which case the engine will also fail, producing `Failed` not `Rendered`, so the
/// conservative fallback is safe and the class is never used for the durable-write override path).
/// Phase 6 Slice 4d Stories 6-9: every class this function can return now routes through
/// `Session::run_statement_controlled` in `run_controlled_and_render`, so this function need not
/// (and, since Story 9, no longer does) distinguish which literal DDL verb a `Ddl`-classified
/// statement is -- that distinction mattered only while `CREATE INDEX` and `DROP INDEX` routed
/// differently (Stories 7-8).
fn classify_statement(executable: &str) -> grax_query::StatementClass {
    grax_query::parse_statement(executable)
        .map(|parsed| parsed.class())
        .unwrap_or(grax_query::StatementClass::Read)
}

/// Phase 6 Slice 4d, Story 5: the one arbitration decision every worker body makes after computing
/// its outcome -- whether a successful, durable statement (`Write` or `Ddl`) should override a
/// cancellation that was already claimed for this generation. `class` is taken as a parameter
/// (Phase 6 Slice 4d Story 6) rather than re-derived internally: every call site already has it from
/// [`run_controlled_and_render`]'s own return value, which classifies once and returns the result
/// solely for this durable-result-arbitration/cancellation use (Stories 6-9 route every class
/// through the same `Session::run_statement_controlled` call unconditionally, so `class` no longer
/// decides routing at all -- only this decision), so re-parsing here would be a needless second
/// `classify_statement` call per statement. `Ddl` joins `Write` here so that a successful `CREATE
/// INDEX`/`DROP INDEX` (Phase 6 Slice 4d Stories 7/9) wins a late cancellation exactly as a
/// successful write already does (AC6's own precedent).
fn claim_terminal(
    control: &ControlRegistry,
    generation: Generation,
    engine_ok: bool,
    class: grax_query::StatementClass,
) -> bool {
    let durable = engine_ok
        && matches!(
            class,
            grax_query::StatementClass::Write | grax_query::StatementClass::Ddl
        );
    if durable {
        control.publish_terminal_authoritative(generation)
    } else {
        control.publish_terminal(generation)
    }
}

/// A rendering failure after a statement that commits on its own says nothing about the commit, so
/// it is reported as one that happened.
fn mark_committed(
    outcome: WorkerOutcome,
    engine_ok: bool,
    class: grax_query::StatementClass,
) -> WorkerOutcome {
    match outcome {
        WorkerOutcome::Failed(StatementDiagnostic {
            failure: StatementFailure::Rendering(error),
            source,
            elapsed,
        }) if engine_ok && class != grax_query::StatementClass::Read => {
            WorkerOutcome::Failed(StatementDiagnostic {
                failure: StatementFailure::CommittedNotShown(error),
                source,
                elapsed,
            })
        }
        other => other,
    }
}

/// Spawn one statement's execution onto a joinable worker thread. `database` and `control` are both
/// cloned into the worker (each cheap -- `Arc`-backed); a fresh `Session` is constructed there (see this
/// module's top doc). The worker's own first action is transitioning `generation` to `Running`, before
/// `before_execute` and before any engine call. After computing the `WorkerOutcome` the worker calls
/// [`ControlRegistry::publish_terminal`] (Story 6) before returning. `before_execute` runs immediately
/// after the `Running` transition; production always passes `|| {}` (see [`spawn_execution_worker`]).
/// Test-only builds use it to observe/gate the worker at a point where the transition has provably
/// already happened, without an artificial sleep.
#[allow(clippy::too_many_arguments)]
fn spawn_execution_worker_with_hook(
    database: &grax::Database,
    executable: String,
    cancel: CancellationToken,
    control: &ControlRegistry,
    generation: Generation,
    presentation: PresentationOptions,
    tap: crate::ObservationTap,
    before_execute: impl FnOnce() + Send + 'static,
) -> std::thread::JoinHandle<WorkerOutcome> {
    let database = database.clone();
    let control = control.clone();
    crate::spawn_statement_thread(move || {
        control.begin_running(generation);
        before_execute();
        let (outcome, engine_ok, class) =
            run_controlled_and_render(&database, &executable, &cancel, presentation, &tap);
        // AC6: a write that committed (engine_ok) before the token fire must override
        // TerminalCancelled even if rendering then failed. Use engine_ok, not the Rendered
        // variant, so a durable commit followed by a rendering failure still reports the failure
        // rather than suppressing it as CancellationWon.
        let terminal_claimed = claim_terminal(&control, generation, engine_ok, class);
        if terminal_claimed {
            outcome
        } else {
            WorkerOutcome::CancellationWon
        }
    })
}

/// Test-only variant of [`spawn_execution_worker_with_hook`] that runs `after_terminal` AFTER
/// [`ControlRegistry::publish_terminal`] and BEFORE the thread exits. This gives a test a
/// deterministic window to observe/gate the worker while the slot is `Terminal` — the essential
/// proof point for Story 6 (AC4): `cancel_running` must be inert in that window.
#[cfg(test)]
#[allow(clippy::too_many_arguments)]
fn spawn_execution_worker_with_post_hook(
    database: &grax::Database,
    executable: String,
    cancel: CancellationToken,
    control: &ControlRegistry,
    generation: Generation,
    presentation: PresentationOptions,
    tap: crate::ObservationTap,
    after_terminal: impl FnOnce() + Send + 'static,
) -> std::thread::JoinHandle<WorkerOutcome> {
    let database = database.clone();
    let control = control.clone();
    std::thread::spawn(move || {
        control.begin_running(generation);
        let (outcome, engine_ok, class) =
            run_controlled_and_render(&database, &executable, &cancel, presentation, &tap);
        let terminal_claimed = claim_terminal(&control, generation, engine_ok, class);
        after_terminal();
        if terminal_claimed {
            outcome
        } else {
            WorkerOutcome::CancellationWon
        }
    })
}

/// Test-only variant that fires `before_publish` AFTER [`run_controlled_and_render`] and BEFORE
/// the publication call ([`ControlRegistry::publish_terminal_authoritative`] or
/// [`ControlRegistry::publish_terminal`]). Used by Story 8's `durable_write_success_wins_late_sigint_once`
/// test to deliver a `cancel_running` claim in the exact window between "engine returned" and
/// "worker published terminal," making the cancellation-too-late ordering deterministic.
#[cfg(test)]
#[allow(clippy::too_many_arguments)]
fn spawn_execution_write_worker_with_pre_publish_hook(
    database: &grax::Database,
    executable: String,
    cancel: CancellationToken,
    control: &ControlRegistry,
    generation: Generation,
    presentation: PresentationOptions,
    tap: crate::ObservationTap,
    before_publish: impl FnOnce() + Send + 'static,
) -> std::thread::JoinHandle<WorkerOutcome> {
    let database = database.clone();
    let control = control.clone();
    std::thread::spawn(move || {
        control.begin_running(generation);
        let (outcome, engine_ok, class) =
            run_controlled_and_render(&database, &executable, &cancel, presentation, &tap);
        before_publish();
        let terminal_claimed = claim_terminal(&control, generation, engine_ok, class);
        if terminal_claimed {
            outcome
        } else {
            WorkerOutcome::CancellationWon
        }
    })
}

/// Test-only variant exposing the engine's own pre-override outcome to a second hook, fired after
/// [`run_controlled_and_render`] returns but before [`claim_terminal`] -- the exact point after
/// which a losing `claim_terminal` call discards `outcome` and substitutes `WorkerOutcome::
/// CancellationWon` in its place (Phase 6 Slice 5, Story 21). For a `Write`/`Ddl` statement,
/// `CancellationWon` already implies `engine_ok == false` (`claim_terminal` routes a successful
/// durable statement through [`ControlRegistry::publish_terminal_authoritative`], which overrides
/// `TerminalCancelled` unconditionally -- a successful write can never be discarded this way).
/// What `CancellationWon` alone still cannot distinguish is *which* non-durable failure occurred:
/// the engine's own genuine, typed `Storage(Cancelled)` error, or some other unrelated execution
/// failure that also happens not to be durable and also happens to lose the same registry race --
/// both collapse to the identical `CancellationWon` value the caller sees. `before_claim` receives
/// `&WorkerOutcome` (borrowed, not moved: the same value is still needed afterward for the possible
/// non-cancelled return path).
#[cfg(test)]
#[allow(clippy::too_many_arguments)] // one hook parameter more than the existing 7-arg variants
fn spawn_execution_worker_with_pre_claim_hook(
    database: &grax::Database,
    executable: String,
    cancel: CancellationToken,
    control: &ControlRegistry,
    generation: Generation,
    presentation: PresentationOptions,
    tap: crate::ObservationTap,
    before_execute: impl FnOnce(bool) + Send + 'static,
    before_claim: impl FnOnce(&WorkerOutcome) + Send + 'static,
) -> std::thread::JoinHandle<WorkerOutcome> {
    let database = database.clone();
    let control = control.clone();
    std::thread::spawn(move || {
        // Unlike spawn_execution_worker_with_hook, this variant's own begin_running result is
        // passed to before_execute (round 2 review finding): a test asserting only that a
        // *second*, redundant begin_running call is rejected cannot tell "already Running" apart
        // from "begin_running always returns false" -- both would reject the second call
        // identically. Exposing the first call's own result closes that gap.
        let began = control.begin_running(generation);
        before_execute(began);
        let (outcome, engine_ok, class) =
            run_controlled_and_render(&database, &executable, &cancel, presentation, &tap);
        before_claim(&outcome);
        let terminal_claimed = claim_terminal(&control, generation, engine_ok, class);
        if terminal_claimed {
            outcome
        } else {
            WorkerOutcome::CancellationWon
        }
    })
}

/// The derived facts a test needs from `run_controlled_and_render`'s own pre-override
/// `WorkerOutcome` (Phase 6 Slice 5, Story 21) -- `Copy`, unlike `WorkerOutcome`/`grax::Error`
/// themselves, so a `before_claim` hook (which only borrows `&WorkerOutcome` for the duration of
/// its own call, on the worker thread) can hand a snapshot back to the test thread through a plain
/// `Arc<Mutex<Option<_>>>` cell without needing either type to implement `Clone`.
#[cfg(test)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct CapturedEngineOutcome {
    /// `true` iff the engine's own call returned exactly `Err(grax::Error::Storage(
    /// grax_storage::StorageError::Cancelled))` -- the engine's own typed cancellation path, not
    /// merely *some* execution failure.
    is_exact_typed_cancellation: bool,
    /// The execution failure's `ErrorCode`, if this outcome was `Failed(Execution(_))`.
    execution_error_code: Option<grax_core::ErrorCode>,
    was_rendered: bool,
}

#[cfg(test)]
fn capture_engine_outcome(outcome: &WorkerOutcome) -> CapturedEngineOutcome {
    match outcome {
        WorkerOutcome::Rendered(_) => CapturedEngineOutcome {
            is_exact_typed_cancellation: false,
            execution_error_code: None,
            was_rendered: true,
        },
        WorkerOutcome::Failed(diagnostic) => match &diagnostic.failure {
            StatementFailure::Execution(e) => CapturedEngineOutcome {
                is_exact_typed_cancellation: matches!(
                    e,
                    grax::Error::Storage(grax_storage::StorageError::Cancelled)
                ),
                execution_error_code: Some(e.code()),
                was_rendered: false,
            },
            StatementFailure::Rendering(_) | StatementFailure::CommittedNotShown(_) => {
                CapturedEngineOutcome {
                    is_exact_typed_cancellation: false,
                    execution_error_code: None,
                    was_rendered: false,
                }
            }
            StatementFailure::Remote(_) => CapturedEngineOutcome {
                is_exact_typed_cancellation: false,
                execution_error_code: None,
                was_rendered: false,
            },
            StatementFailure::RemotePartialProfile { .. } => CapturedEngineOutcome {
                is_exact_typed_cancellation: false,
                execution_error_code: None,
                was_rendered: false,
            },
            StatementFailure::RemoteMutation(_) => CapturedEngineOutcome {
                is_exact_typed_cancellation: false,
                execution_error_code: None,
                was_rendered: false,
            },
            StatementFailure::OutcomeUnknown => CapturedEngineOutcome {
                is_exact_typed_cancellation: false,
                execution_error_code: None,
                was_rendered: false,
            },
        },
        WorkerOutcome::CancellationWon => {
            unreachable!("run_controlled_and_render never returns CancellationWon directly")
        }
    }
}

/// [`spawn_execution_worker_with_hook`] with a no-op hook -- the one production call site.
/// `pub(super)`, not `pub(crate)` (Phase 6 Slice 5, Story 8): adapter-private, reachable only from
/// `embedded_backend` (this module's parent) so no code outside the embedded adapter can bypass
/// `crate::backend::Backend` and reach the concrete worker directly.
pub(super) fn spawn_execution_worker(
    database: &grax::Database,
    executable: String,
    cancel: CancellationToken,
    control: &ControlRegistry,
    generation: Generation,
    presentation: PresentationOptions,
    tap: crate::ObservationTap,
) -> std::thread::JoinHandle<WorkerOutcome> {
    spawn_execution_worker_with_hook(
        database,
        executable,
        cancel,
        control,
        generation,
        presentation,
        tap,
        || {},
    )
}

/// An engine call's successful result, before format-based rendering: either a tabular `Read`/
/// `Write` result, (Phase 6 Slice 4d Stories 7/9) a captured `CREATE INDEX`/`DROP INDEX`
/// registration with no rows to converge into the tabular shape, or (Phase 6 Slice 6a, Story 5a) a
/// structured, versioned plan document produced by `EXPLAIN` or a `Complete` `PROFILE`.
enum EngineResult {
    Tabular(grax::CollectedResultSet),
    Ddl {
        job_id: u32,
        index_id: u32,
        generation: u32,
        state: grax_core::IndexJobState,
    },
    Plan(grax_wire::WirePlanDocument),
}

/// Format-dispatch a plain `Read`/`Write` tabular result -- the one rendering shape shared by
/// [`run_controlled_and_render`]'s own `Tabular` arm and, since Phase 6b Slice 4, sub-slice 4i,
/// Story 3, [`run_unwind_rows_and_render`]'s single outcome shape. Factored out specifically so
/// the crate carries exactly one `match format { ... }` dispatch site for this rendering shape,
/// not two textually-identical ones -- `crates/grax-cli/tests/backend_boundary.rs`'s own
/// `format_routing_pins_each_arm_to_its_own_canonical_shared_renderer`/`graph_rendering_surface_is_closed`
/// tests deliberately count every such block across the crate, so a second, duplicate block would
/// have forced an out-of-scope change to that unrelated test file for either story to land.
fn render_tabular_result(
    result: &grax::CollectedResultSet,
    elapsed: std::time::Duration,
    database: &grax::Database,
    format: FormatSelection,
    timing: TimingSelection,
    tap: &crate::ObservationTap,
) -> Result<ResultText, StatementFailure> {
    match format {
        FormatSelection::Table => {
            render_table_from_storage_timed(result, elapsed, database.storage(), timing, tap)
                .map_err(StatementFailure::Rendering)
        }
        FormatSelection::Json => render_json_from_storage(result, database.storage(), tap)
            .map(ResultText::from)
            .map_err(|e| StatementFailure::Rendering(e.into())),
        FormatSelection::Ndjson => render_ndjson_from_storage(result, database.storage(), tap)
            .map(ResultText::from)
            .map_err(|e| StatementFailure::Rendering(e.into())),
    }
}

/// Run one statement and render its result into whatever format the session selected. Every
/// statement class -- `Read`, `Write`, and (since Phase 6 Slice 4d Story 9) `Ddl`, for both `CREATE
/// INDEX` and `DROP INDEX` -- goes through the outcome-aware `Session::run_statement_controlled`;
/// `grax-cli` calls the legacy `Session::run_controlled` nowhere at all as of this story (it remains
/// fully intact and unchanged as a stable part of `grax`'s own public API, per Story 1's own
/// characterization -- only this crate's own use of it disappears). Returns the outcome, a flag
/// indicating whether the engine returned `Ok` (`engine_ok = true`) -- for a `Write`/`Ddl` statement
/// this means a durable commit, regardless of whether rendering then succeeded -- and the
/// classification itself, so [`claim_terminal`] (Story 5) never needs to re-derive it with a second
/// `classify_statement` call. The durable-write arbitration in the worker bodies uses `engine_ok`,
/// not the `Rendered` variant, so a commit followed by a rendering failure still routes through
/// `publish_terminal_authoritative` (AC6). Machine formats (JSON, NDJSON) do not include elapsed
/// time for a tabular result; only table output does, consistent with the HTTP wire contract (a DDL
/// registration render never includes elapsed time in any format).
fn run_controlled_and_render(
    database: &grax::Database,
    executable: &str,
    cancel: &CancellationToken,
    presentation: PresentationOptions,
    tap: &crate::ObservationTap,
) -> (WorkerOutcome, bool, grax_query::StatementClass) {
    let PresentationOptions { format, timing } = presentation;
    let started = Instant::now();
    let class = classify_statement(executable);
    let outcome: Result<(EngineResult, Vec<grax_core::Diagnostic>), grax::Error> = database
        .session()
        .run_statement_controlled_with_diagnostics(executable, HashMap::new(), cancel, None)
        .map(|success| {
            (
                statement_outcome_into_engine_result(success.outcome),
                success.diagnostics,
            )
        });
    let elapsed = started.elapsed();

    let (outcome, engine_ok) = match outcome.map_err(StatementFailure::Execution) {
        Ok((EngineResult::Tabular(result), diagnostics)) => {
            let rendered = render_tabular_result(&result, elapsed, database, format, timing, tap);
            match rendered {
                Ok(s) => (
                    WorkerOutcome::Rendered(RenderedStatement {
                        rendered: s,
                        diagnostics,
                    }),
                    true,
                ),
                Err(failure) => (
                    WorkerOutcome::Failed(StatementDiagnostic {
                        failure,
                        source: executable.to_string(),
                        elapsed,
                    }),
                    true,
                ),
            }
        }
        Ok((
            EngineResult::Ddl {
                job_id,
                index_id,
                generation,
                state,
            },
            diagnostics,
        )) => {
            let presentation = grax_cli::DdlPresentation {
                job_id,
                index_id,
                generation,
                state: grax_wire::WireIndexJobState::from(state),
            };
            let rendered = match format {
                FormatSelection::Table => Ok(grax_cli::render_ddl_table(&presentation)),
                FormatSelection::Json => grax_cli::render_ddl_json(&presentation)
                    .map_err(|e| StatementFailure::Rendering(e.into())),
                FormatSelection::Ndjson => grax_cli::render_ddl_ndjson(&presentation)
                    .map_err(|e| StatementFailure::Rendering(e.into())),
            };
            match rendered {
                Ok(s) => (
                    WorkerOutcome::Rendered(RenderedStatement {
                        rendered: s.into(),
                        diagnostics,
                    }),
                    true,
                ),
                Err(failure) => (
                    WorkerOutcome::Failed(StatementDiagnostic {
                        failure,
                        source: executable.to_string(),
                        elapsed,
                    }),
                    true,
                ),
            }
        }
        Ok((EngineResult::Plan(doc), diagnostics)) => {
            let rendered = match format {
                FormatSelection::Table => {
                    let summary = (timing == TimingSelection::On).then(|| grax_cli::PlanSummary {
                        kind: crate::plan_summary_kind(executable),
                        elapsed,
                    });
                    Ok(grax_cli::render_plan_table_timed(&doc, summary))
                }
                FormatSelection::Json => grax_cli::render_plan_json(&doc)
                    .map_err(|e| StatementFailure::Rendering(e.into())),
                FormatSelection::Ndjson => grax_cli::render_plan_ndjson(&doc)
                    .map_err(|e| StatementFailure::Rendering(e.into())),
            };
            match rendered {
                Ok(s) => (
                    WorkerOutcome::Rendered(RenderedStatement {
                        rendered: s.into(),
                        diagnostics,
                    }),
                    true,
                ),
                Err(failure) => (
                    WorkerOutcome::Failed(StatementDiagnostic {
                        failure,
                        source: executable.to_string(),
                        elapsed,
                    }),
                    true,
                ),
            }
        }
        Err(failure) => (
            WorkerOutcome::Failed(StatementDiagnostic {
                failure,
                source: executable.to_string(),
                elapsed,
            }),
            false,
        ),
    };
    (mark_committed(outcome, engine_ok, class), engine_ok, class)
}

/// Phase 6 Slice 4d, Stories 6-9: `Session::run_statement_controlled`'s `Read`/`Write`/`Ddl` arms
/// (the last covering both `CREATE INDEX` and `DROP INDEX`, since Story 9) return
/// `StatementOutcome::Rows`/`::Write`/`::Ddl` respectively for a `None`-modifier statement of that
/// class. `Rows`/`Write` share an identical field shape with `CollectedResultSet` (`columns:
/// Vec<String>, rows: Vec<Vec<ResultCell>>` on both sides -- `grax_query::ResultSet`'s own
/// `ResultRow` is `grax-traverse`'s `Vec<ResultCell>` alias), so that branch is a pure move, not a
/// per-cell conversion; `Ddl`'s 4 fields move unchanged into `EngineResult::Ddl`. Phase 6 Slice 6a,
/// Story 5a: `EXPLAIN` (any class) and a `Complete` `PROFILE` both return `StatementOutcome::Plan
/// { plan }` -- converted here via `PublicPlanDocument`'s existing `Into<WirePlanDocument>` (Pass
/// P2 fact 2), the identical conversion `grax-wire`'s own test suite already exercises.
fn statement_outcome_into_engine_result(outcome: grax_core::StatementOutcome) -> EngineResult {
    match outcome {
        grax_core::StatementOutcome::Ddl {
            job_id,
            index_id,
            generation,
            state,
        } => EngineResult::Ddl {
            job_id,
            index_id,
            generation,
            state,
        },
        grax_core::StatementOutcome::Rows { columns, rows }
        | grax_core::StatementOutcome::Write { columns, rows } => {
            EngineResult::Tabular(grax::CollectedResultSet { columns, rows })
        }
        grax_core::StatementOutcome::Plan { plan } => EngineResult::Plan(plan.into()),
    }
}

/// Phase 6b Slice 4, sub-slice 4i, Story 3: the row-list sibling of [`spawn_execution_worker`],
/// reusing every existing rendering/classification/arbitration helper unchanged. `database` and
/// `control` are cloned into the worker exactly as `spawn_execution_worker` already does; the
/// worker's first action is transitioning `generation` to `Running`, before any engine call, and
/// [`claim_terminal`] (unmodified) makes the identical cancellation-versus-durable-commit decision
/// an ordinary statement's worker already makes.
#[allow(clippy::too_many_arguments)]
pub(super) fn spawn_unwind_rows_worker(
    database: &grax::Database,
    rows: Vec<grax_core::Value>,
    consumer_clause: String,
    cancel: CancellationToken,
    control: &ControlRegistry,
    generation: Generation,
    presentation: PresentationOptions,
    tap: crate::ObservationTap,
) -> std::thread::JoinHandle<WorkerOutcome> {
    spawn_unwind_rows_worker_with_hook(
        database,
        rows,
        consumer_clause,
        cancel,
        control,
        generation,
        presentation,
        tap,
        || {},
    )
}

/// [`spawn_unwind_rows_worker`] plus a `before_execute` hook (mirroring
/// [`spawn_execution_worker_with_hook`]'s own identical seam), so a test can observe/gate the
/// worker at a point where the `Running` transition has provably already happened.
#[allow(clippy::too_many_arguments)]
fn spawn_unwind_rows_worker_with_hook(
    database: &grax::Database,
    rows: Vec<grax_core::Value>,
    consumer_clause: String,
    cancel: CancellationToken,
    control: &ControlRegistry,
    generation: Generation,
    presentation: PresentationOptions,
    tap: crate::ObservationTap,
    before_execute: impl FnOnce() + Send + 'static,
) -> std::thread::JoinHandle<WorkerOutcome> {
    let database = database.clone();
    let control = control.clone();
    crate::spawn_statement_thread(move || {
        control.begin_running(generation);
        before_execute();
        let (outcome, engine_ok, class) = run_unwind_rows_and_render(
            &database,
            rows,
            &consumer_clause,
            &cancel,
            presentation,
            &tap,
        );
        let terminal_claimed = claim_terminal(&control, generation, engine_ok, class);
        if terminal_claimed {
            outcome
        } else {
            WorkerOutcome::CancellationWon
        }
    })
}

/// Run one bounded row-list `UNWIND` statement (Story 1's [`grax::Session::run_unwind_rows`]) and
/// render its result -- the row-list sibling of [`run_controlled_and_render`], reusing the same
/// `EngineResult`/format-dispatch shape for the one outcome kind this helper's contract can ever
/// produce. Unlike [`run_controlled_and_render`], there is no raw statement text at this layer to
/// classify: `class` is derived directly from the engine's own `StatementOutcome` tag on success
/// (`Write` vs. `Rows`) -- a strictly more accurate signal than re-parsing text would be, and one
/// that requires retaining no synthesized statement text anywhere in `grax-cli` (the sub-slice's own
/// negative contract). `class`'s value is never consulted by [`claim_terminal`] when `engine_ok` is
/// `false`, so the placeholder `Read` used on the error path is inert by construction.
fn run_unwind_rows_and_render(
    database: &grax::Database,
    rows: Vec<grax_core::Value>,
    consumer_clause: &str,
    cancel: &CancellationToken,
    presentation: PresentationOptions,
    tap: &crate::ObservationTap,
) -> (WorkerOutcome, bool, grax_query::StatementClass) {
    run_unwind_rows_and_render_with_renderer(
        database,
        rows,
        consumer_clause,
        cancel,
        presentation,
        tap,
        render_tabular_result,
    )
}

/// [`run_unwind_rows_and_render`]'s own real body, parameterized over the `Tabular`-result
/// renderer -- production's sole caller ([`run_unwind_rows_and_render`] above) always passes the
/// real [`render_tabular_result`], so this seam changes no production behavior at all; it exists
/// solely so a test can substitute a renderer that deterministically returns `Err(..)` and thereby
/// exercise this function's own real post-render `Err` mapping (the exact line that constructs
/// `StatementDiagnostic { source: consumer_clause.to_string(), .. }`) instead of fabricating that
/// diagnostic independently of any production code path.
#[allow(clippy::too_many_arguments)]
fn run_unwind_rows_and_render_with_renderer(
    database: &grax::Database,
    rows: Vec<grax_core::Value>,
    consumer_clause: &str,
    cancel: &CancellationToken,
    presentation: PresentationOptions,
    tap: &crate::ObservationTap,
    render: impl FnOnce(
        &grax::CollectedResultSet,
        std::time::Duration,
        &grax::Database,
        FormatSelection,
        TimingSelection,
        &crate::ObservationTap,
    ) -> Result<ResultText, StatementFailure>,
) -> (WorkerOutcome, bool, grax_query::StatementClass) {
    let PresentationOptions { format, timing } = presentation;
    let started = Instant::now();
    let raw_result = database
        .session()
        .run_unwind_rows(rows, consumer_clause, cancel, None);
    let class = match &raw_result {
        Ok(success) if matches!(success.outcome, grax_core::StatementOutcome::Write { .. }) => {
            grax_query::StatementClass::Write
        }
        _ => grax_query::StatementClass::Read,
    };
    let outcome: Result<(EngineResult, Vec<grax_core::Diagnostic>), grax::Error> =
        raw_result.map(|success| {
            (
                statement_outcome_into_engine_result(success.outcome),
                success.diagnostics,
            )
        });
    let elapsed = started.elapsed();

    let (outcome, engine_ok) = match outcome.map_err(StatementFailure::Execution) {
        Ok((EngineResult::Tabular(result), diagnostics)) => {
            let rendered = render(&result, elapsed, database, format, timing, tap);
            match rendered {
                Ok(s) => (
                    WorkerOutcome::Rendered(RenderedStatement {
                        rendered: s,
                        diagnostics,
                    }),
                    true,
                ),
                Err(failure) => (
                    WorkerOutcome::Failed(StatementDiagnostic {
                        failure,
                        source: consumer_clause.to_string(),
                        elapsed,
                    }),
                    true,
                ),
            }
        }
        Ok((EngineResult::Ddl { .. }, _)) | Ok((EngineResult::Plan(_), _)) => {
            unreachable!(
                "run_unwind_rows only ever submits a plain Read/Write UNWIND statement -- an \
                 EXPLAIN/PROFILE modifier and DDL are both structurally absent from that shape -- \
                 so its own contract can only ever produce Rows or Write"
            )
        }
        Err(failure) => (
            WorkerOutcome::Failed(StatementDiagnostic {
                failure,
                source: consumer_clause.to_string(),
                elapsed,
            }),
            false,
        ),
    };
    (mark_committed(outcome, engine_ok, class), engine_ok, class)
}

/// The row-list sibling of [`spawn_execution_write_worker_with_pre_publish_hook`]: fires
/// `before_publish` AFTER [`run_unwind_rows_and_render`] returns (write committed if not cancelled)
/// and BEFORE the [`claim_terminal`] publication call, giving a test a deterministic window to
/// deliver a `cancel_running` claim between "engine returned" and "worker published terminal" --
/// the same window `durable_write_wins_late_cancellation_and_a_subsequent_statement_succeeds_on_a_fresh_slot`
/// already proves for an ordinary statement, exercised here for the row-list path instead.
#[cfg(test)]
#[allow(clippy::too_many_arguments)]
fn spawn_unwind_rows_worker_with_pre_publish_hook(
    database: &grax::Database,
    rows: Vec<grax_core::Value>,
    consumer_clause: String,
    cancel: CancellationToken,
    control: &ControlRegistry,
    generation: Generation,
    presentation: PresentationOptions,
    tap: crate::ObservationTap,
    before_publish: impl FnOnce() + Send + 'static,
) -> std::thread::JoinHandle<WorkerOutcome> {
    let database = database.clone();
    let control = control.clone();
    std::thread::spawn(move || {
        control.begin_running(generation);
        let (outcome, engine_ok, class) = run_unwind_rows_and_render(
            &database,
            rows,
            &consumer_clause,
            &cancel,
            presentation,
            &tap,
        );
        before_publish();
        let terminal_claimed = claim_terminal(&control, generation, engine_ok, class);
        if terminal_claimed {
            outcome
        } else {
            WorkerOutcome::CancellationWon
        }
    })
}

/// The row-list sibling of [`spawn_execution_worker_with_pre_claim_hook`]: exposes `begin_running`'s
/// own result to `before_execute`, and the engine's real pre-override `WorkerOutcome` to
/// `before_claim` -- the exact point after which a losing [`claim_terminal`] call discards
/// `outcome` and substitutes `WorkerOutcome::CancellationWon` in its place -- so a test can prove
/// not just that the final result is `CancellationWon`, but that the engine genuinely observed the
/// token and produced its own typed outcome before that substitution happened.
#[cfg(test)]
#[allow(clippy::too_many_arguments)]
fn spawn_unwind_rows_worker_with_pre_claim_hook(
    database: &grax::Database,
    rows: Vec<grax_core::Value>,
    consumer_clause: String,
    cancel: CancellationToken,
    control: &ControlRegistry,
    generation: Generation,
    presentation: PresentationOptions,
    tap: crate::ObservationTap,
    before_execute: impl FnOnce(bool) + Send + 'static,
    before_claim: impl FnOnce(&WorkerOutcome) + Send + 'static,
) -> std::thread::JoinHandle<WorkerOutcome> {
    let database = database.clone();
    let control = control.clone();
    std::thread::spawn(move || {
        let began = control.begin_running(generation);
        before_execute(began);
        let (outcome, engine_ok, class) = run_unwind_rows_and_render(
            &database,
            rows,
            &consumer_clause,
            &cancel,
            presentation,
            &tap,
        );
        before_claim(&outcome);
        let terminal_claimed = claim_terminal(&control, generation, engine_ok, class);
        if terminal_claimed {
            outcome
        } else {
            WorkerOutcome::CancellationWon
        }
    })
}

/// The row-list sibling of [`spawn_write_worker_simulating_render_failure_with_pre_publish_hook`],
/// minus that variant's own arbitration-race hook (not needed here) -- but unlike that precedent
/// (which discards the real outcome and fabricates a replacement `WorkerOutcome` entirely outside
/// any production code path), this variant runs the engine for real and injects a deterministically
/// failing renderer through [`run_unwind_rows_and_render_with_renderer`]'s own real seam, so the
/// production `Err` arm's own `StatementDiagnostic { source: consumer_clause.to_string(), .. }`
/// construction genuinely executes. A regression that changed that line (e.g. to retain
/// synthesized statement text or a row value instead) would make the resulting test fail, which a
/// fabricated-outside-production diagnostic could never do.
#[cfg(test)]
fn spawn_unwind_rows_worker_simulating_render_failure(
    database: &grax::Database,
    rows: Vec<grax_core::Value>,
    consumer_clause: String,
    cancel: CancellationToken,
    control: &ControlRegistry,
    generation: Generation,
) -> std::thread::JoinHandle<WorkerOutcome> {
    let database = database.clone();
    let control = control.clone();
    std::thread::spawn(move || {
        control.begin_running(generation);
        let failing_renderer = |_: &grax::CollectedResultSet,
                                _: std::time::Duration,
                                _: &grax::Database,
                                _: FormatSelection,
                                _: TimingSelection,
                                _: &crate::ObservationTap|
         -> Result<ResultText, StatementFailure> {
            Err(StatementFailure::Rendering(
                grax_cli::RenderError::InvalidPath(grax_cli::PathRenderError::LengthMismatch {
                    nodes: 0,
                    edges: 1,
                }),
            ))
        };
        let (outcome, engine_ok, class) = run_unwind_rows_and_render_with_renderer(
            &database,
            rows,
            &consumer_clause,
            &cancel,
            PresentationOptions::new(FormatSelection::Table),
            &crate::ObservationTap::new(crate::DiscardObservation),
            failing_renderer,
        );
        let terminal_claimed = claim_terminal(&control, generation, engine_ok, class);
        if terminal_claimed {
            outcome
        } else {
            WorkerOutcome::CancellationWon
        }
    })
}

/// Test-only variant that runs the engine for real (write commits if not cancelled), then
/// substitutes a simulated rendering failure before firing the hook. Used to prove that a durable
/// write commit followed by a rendering failure still routes through `publish_terminal_authoritative`
/// (not `publish_terminal`), so the shell returns `Failed(Rendering)` rather than `CancellationWon`.
#[cfg(test)]
fn spawn_write_worker_simulating_render_failure_with_pre_publish_hook(
    database: &grax::Database,
    executable: String,
    cancel: CancellationToken,
    control: &ControlRegistry,
    generation: Generation,
    before_publish: impl FnOnce() + Send + 'static,
) -> std::thread::JoinHandle<WorkerOutcome> {
    let database = database.clone();
    let control = control.clone();
    std::thread::spawn(move || {
        control.begin_running(generation);
        let (_, engine_ok, class) = run_controlled_and_render(
            &database,
            &executable,
            &cancel,
            PresentationOptions::new(FormatSelection::Table),
            &crate::ObservationTap::new(crate::DiscardObservation),
        );
        // Simulate a rendering failure regardless of the actual render outcome.
        let outcome = WorkerOutcome::Failed(StatementDiagnostic {
            failure: StatementFailure::Rendering(grax_cli::RenderError::InvalidPath(
                grax_cli::PathRenderError::LengthMismatch { nodes: 0, edges: 1 },
            )),
            source: executable.to_string(),
            elapsed: std::time::Duration::ZERO,
        });
        before_publish();
        let terminal_claimed = claim_terminal(&control, generation, engine_ok, class);
        if terminal_claimed {
            outcome
        } else {
            WorkerOutcome::CancellationWon
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use grax_testkit::{
        OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget,
    };

    /// A fresh no-op observation tap for tests with no observation-behavior of their own to assert
    /// (Phase 6 Slice 7, sub-slice 7a, Story 4).
    fn discard_tap() -> crate::ObservationTap {
        crate::ObservationTap::new(crate::DiscardObservation)
    }

    fn temporary_database_target(tag: &str) -> (TemporaryCleanupAuthority, std::path::PathBuf) {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
        let path = authority.path().unwrap();
        (authority, path)
    }

    fn create_storage_database(
        authority: &TemporaryCleanupAuthority,
    ) -> OwnedTemporaryDatabase<grax_storage::Database> {
        OwnedTemporaryDatabase::create(authority, |path| grax_storage::Database::create(path))
            .unwrap()
    }

    fn create_database(
        authority: &TemporaryCleanupAuthority,
    ) -> OwnedTemporaryDatabase<grax::Database> {
        OwnedTemporaryDatabase::create(authority, |path| grax::Database::create(path)).unwrap()
    }

    fn open_database(
        authority: &TemporaryCleanupAuthority,
    ) -> OwnedTemporaryDatabase<grax::Database> {
        OwnedTemporaryDatabase::create(authority, |path| grax::Database::open(path)).unwrap()
    }

    #[test]
    fn worker_runs_on_a_distinct_thread_and_returns_owned_rendering() {
        let (authority, _path) = temporary_database_target("distinct-thread");
        let db = create_storage_database(&authority);
        let w = db.handle().begin_write().unwrap();
        let label = w.intern_label("Marker").unwrap();
        w.commit().unwrap();
        db.handle()
            .create_node(vec![label], grax::PropMap::new())
            .unwrap();
        drop(db);
        let database = open_database(&authority);

        let control = ControlRegistry::new();
        let (generation, cancel) = control.publish_pending();
        let calling_thread = std::thread::current().id();
        let (tx, rx) = std::sync::mpsc::channel();
        let handle = spawn_execution_worker_with_hook(
            database.handle(),
            "MATCH (n:Marker) RETURN n".to_string(),
            cancel,
            &control,
            generation,
            PresentationOptions::new(crate::FormatSelection::Table),
            discard_tap(),
            move || {
                let _ = tx.send(std::thread::current().id());
            },
        );

        let worker_thread = rx.recv().expect("the hook must report a thread id");
        assert_ne!(
            worker_thread, calling_thread,
            "the worker must run on a distinct thread from the caller"
        );

        match handle.join().expect("the worker must not panic") {
            WorkerOutcome::Rendered(RenderedStatement { rendered, .. }) => {
                // The delimited "\n\nRows: 1 | Elapsed: " footer specifically proves EXACTLY one
                // matched row (a bare `contains("Rows: 1")` would also match "Rows: 10"/"Rows: 11",
                // and a zero-row result would still render the "n" column header alone).
                assert!(
                    rendered.contains("\n\nRows: 1 | Elapsed: "),
                    "expected exactly one matched row, got: {rendered:?}"
                );
                assert!(
                    rendered.contains("(:Marker)"),
                    "expected the matched node's compact rendering, got: {rendered:?}"
                );
            }
            WorkerOutcome::Failed(_) => panic!("expected a successful render"),
            WorkerOutcome::CancellationWon => panic!("expected a render, not CancellationWon"),
        }

        drop(database);
        authority.checked_cleanup().unwrap();
    }

    // ============================================================================================
    // Core-P6B Slice 2, sub-slice 2b, Story 4: diagnostics ride along the idle worker path
    // ============================================================================================

    /// Core-P6B R05: the authority hazard statement's diagnostic reaches `RenderedStatement.
    /// diagnostics` through the idle (`Session`) worker path -- `run_controlled_and_render` ->
    /// `run_statement_controlled_with_diagnostics` -- and the rendered text itself carries no
    /// warning identity or message text in any of the three renderable formats, since this story
    /// threads diagnostics through a separate field and adds no rendering (that is Story 5's job).
    #[test]
    fn idle_worker_surfaces_the_authority_diagnostic_with_no_warning_text_in_any_rendered_format() {
        let (authority, _path) = temporary_database_target("idle-authority-diagnostic");
        let db = create_database(&authority);
        db.handle()
            .session()
            .run("CREATE (:Person {key: 1})", HashMap::new())
            .unwrap();
        db.handle()
            .session()
            .run("CREATE (:Person {key: 2})", HashMap::new())
            .unwrap();
        drop(db);
        let database = open_database(&authority);

        for format in [
            crate::FormatSelection::Table,
            crate::FormatSelection::Json,
            crate::FormatSelection::Ndjson,
        ] {
            let control = ControlRegistry::new();
            let (generation, cancel) = control.publish_pending();
            let handle = spawn_execution_worker(
                database.handle(),
                "MATCH (a:Person {key: 1}) CREATE (a)-[:KNOWS]->(b:Person {key: 2})".to_string(),
                cancel,
                &control,
                generation,
                PresentationOptions::new(format),
                discard_tap(),
            );

            match handle.join().expect("the worker must not panic") {
                WorkerOutcome::Rendered(RenderedStatement {
                    rendered,
                    diagnostics,
                }) => {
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
                        "the rendered {format:?} output must not leak the diagnostic identity \
                         string, got: {rendered:?}"
                    );
                    assert!(
                        !rendered.contains(diagnostics[0].message()),
                        "the rendered {format:?} output must not leak the diagnostic message \
                         text, got: {rendered:?}"
                    );
                }
                WorkerOutcome::Failed(_) => {
                    panic!("expected the authority statement to succeed in {format:?} format")
                }
                WorkerOutcome::CancellationWon => panic!("expected a render, not CancellationWon"),
            }
        }

        database.close().unwrap();
    }

    /// Core-P6B R05: an ordinary statement with no qualifying `CREATE` occurrence carries an empty
    /// `RenderedStatement.diagnostics` through the same idle worker path -- the trigger is a
    /// bind-time fact, not a default-on annotation, so the common case must genuinely be empty, not
    /// merely unobserved.
    #[test]
    fn idle_worker_carries_no_diagnostics_for_an_unqualified_statement() {
        let (authority, _path) = temporary_database_target("idle-unqualified-no-diagnostics");
        let db = create_storage_database(&authority);
        drop(db);
        let database = open_database(&authority);

        let control = ControlRegistry::new();
        let (generation, cancel) = control.publish_pending();
        let handle = spawn_execution_worker(
            database.handle(),
            "RETURN 1".to_string(),
            cancel,
            &control,
            generation,
            PresentationOptions::new(crate::FormatSelection::Table),
            discard_tap(),
        );

        match handle.join().expect("the worker must not panic") {
            WorkerOutcome::Rendered(RenderedStatement { diagnostics, .. }) => {
                assert!(
                    diagnostics.is_empty(),
                    "an unqualified statement must carry no diagnostic, got: {diagnostics:?}"
                );
            }
            WorkerOutcome::Failed(_) => panic!("expected RETURN 1 to succeed"),
            WorkerOutcome::CancellationWon => panic!("expected a render, not CancellationWon"),
        }

        database.close().unwrap();
    }

    // ============================================================================================
    // Phase 6 Slice 6, sub-slice 6c, Story 1: idle timing on/off end to end
    // ============================================================================================

    #[test]
    fn idle_timing_off_omits_elapsed_from_a_rendered_row_but_timing_on_keeps_it() {
        let (authority, _path) = temporary_database_target("idle-timing");
        let db = create_storage_database(&authority);
        drop(db);
        let database = open_database(&authority);

        let run = |presentation: PresentationOptions| -> String {
            let control = ControlRegistry::new();
            let (generation, cancel) = control.publish_pending();
            let handle = spawn_execution_worker(
                database.handle(),
                "RETURN 1".to_string(),
                cancel,
                &control,
                generation,
                presentation,
                discard_tap(),
            );
            match handle.join().expect("the worker must not panic") {
                WorkerOutcome::Rendered(RenderedStatement { rendered: s, .. }) => s.to_string(),
                WorkerOutcome::Failed(_) => panic!("expected a successful render, got Failed"),
                WorkerOutcome::CancellationWon => {
                    panic!("expected a successful render, got CancellationWon")
                }
            }
        };

        let rendered_off = run(PresentationOptions {
            format: FormatSelection::Table,
            timing: TimingSelection::Off,
        });
        assert!(
            !rendered_off.contains("Elapsed"),
            "timing off must omit the elapsed component, got: {rendered_off:?}"
        );
        assert!(
            rendered_off.contains("Rows: 1"),
            "timing off must still keep the row count, got: {rendered_off:?}"
        );

        let rendered_on = run(PresentationOptions {
            format: FormatSelection::Table,
            timing: TimingSelection::On,
        });
        assert!(
            rendered_on.contains("Elapsed"),
            "timing on must keep the existing elapsed component, got: {rendered_on:?}"
        );

        drop(rendered_on);
        drop(rendered_off);
        database.close().unwrap();
    }

    // ============================================================================================
    // Phase 6 Slice 6, sub-slice 6c, Story 3: idle EXPLAIN/PROFILE summary on/off
    // ============================================================================================

    #[test]
    fn idle_explain_summary_appears_only_when_timing_is_on() {
        let (authority, _path) = temporary_database_target("idle-explain-summary");
        let db = create_storage_database(&authority);
        drop(db);
        let database = open_database(&authority);

        let run = |presentation: PresentationOptions| -> String {
            let control = ControlRegistry::new();
            let (generation, cancel) = control.publish_pending();
            let handle = spawn_execution_worker(
                database.handle(),
                "EXPLAIN RETURN 1".to_string(),
                cancel,
                &control,
                generation,
                presentation,
                discard_tap(),
            );
            match handle.join().expect("the worker must not panic") {
                WorkerOutcome::Rendered(RenderedStatement { rendered: s, .. }) => s.to_string(),
                WorkerOutcome::Failed(_) => panic!("expected a successful render, got Failed"),
                WorkerOutcome::CancellationWon => {
                    panic!("expected a successful render, got CancellationWon")
                }
            }
        };

        let off = run(PresentationOptions {
            format: FormatSelection::Table,
            timing: TimingSelection::Off,
        });
        assert!(
            !off.contains("Planning elapsed"),
            "timing off must omit the Planning elapsed summary, got: {off:?}"
        );

        let on = run(PresentationOptions {
            format: FormatSelection::Table,
            timing: TimingSelection::On,
        });
        assert!(
            on.contains("Planning elapsed"),
            "timing on must show the Planning elapsed summary, got: {on:?}"
        );

        drop(on);
        drop(off);
        database.close().unwrap();
    }

    #[test]
    fn idle_profile_summary_appears_only_when_timing_is_on_and_per_node_metrics_stay_visible() {
        let (authority, _path) = temporary_database_target("idle-profile-summary");
        let db = create_storage_database(&authority);
        drop(db);
        let database = open_database(&authority);

        let run = |presentation: PresentationOptions| -> String {
            let control = ControlRegistry::new();
            let (generation, cancel) = control.publish_pending();
            let handle = spawn_execution_worker(
                database.handle(),
                "PROFILE RETURN 1".to_string(),
                cancel,
                &control,
                generation,
                presentation,
                discard_tap(),
            );
            match handle.join().expect("the worker must not panic") {
                WorkerOutcome::Rendered(RenderedStatement { rendered: s, .. }) => s.to_string(),
                WorkerOutcome::Failed(_) => panic!("expected a successful render, got Failed"),
                WorkerOutcome::CancellationWon => {
                    panic!("expected a successful render, got CancellationWon")
                }
            }
        };

        let off = run(PresentationOptions {
            format: FormatSelection::Table,
            timing: TimingSelection::Off,
        });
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

        let on = run(PresentationOptions {
            format: FormatSelection::Table,
            timing: TimingSelection::On,
        });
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

        drop(on);
        drop(off);
        database.close().unwrap();
    }

    #[test]
    fn worker_stays_gated_until_release_and_join_returns_the_correct_outcome() {
        // Proving that `JoinHandle::join()` *itself* blocks is not observable from outside the
        // worker thread without instrumenting the exact instruction at which it is called. This
        // test instead proves two separately true, externally verifiable properties and relies on
        // `std::thread::JoinHandle::join`'s own documented contract (it returns only once the
        // thread has finished) for the rest: (1) the hook genuinely gates the worker -- it does
        // not finish on its own before release is sent -- and (2) once release is sent, the
        // eventual join yields the correct, fully-computed outcome.
        //
        // Property (1) needs a genuine rendezvous, not a plain channel handoff: a channel `send`
        // immediately followed by a separate blocking `recv` call has a gap between the two
        // statements where the sending thread could be preempted, so an outside observer of the
        // `send` cannot conclude the `recv` was ever reached (this is exactly the flaw an earlier,
        // channel-based version of this test had -- see the plan doc's recorded deviation). A
        // `Mutex` + `Condvar::wait_while` closes that gap: the worker marks `entered` and then
        // hands the *same* `MutexGuard` directly into `wait_while` with no intervening unlock, so
        // std's own atomic unlock-and-park guarantee means the lock is held continuously from
        // "entered is now true" until "the worker is parked waiting for release" -- there is no
        // observable intermediate state. Once this test's own `lock()` call succeeds and observes
        // `entered == true`, the worker is therefore provably already waiting on `released`.
        let (authority, _path) = temporary_database_target("join-blocks");
        let db = create_storage_database(&authority);
        drop(db);
        let database = open_database(&authority);

        struct Gate {
            entered: bool,
            released: bool,
        }
        let gate = std::sync::Arc::new((
            std::sync::Mutex::new(Gate {
                entered: false,
                released: false,
            }),
            std::sync::Condvar::new(),
        ));

        let control = ControlRegistry::new();
        let (generation, cancel) = control.publish_pending();
        let gate_for_hook = gate.clone();
        let handle = spawn_execution_worker_with_hook(
            database.handle(),
            "RETURN 1".to_string(),
            cancel,
            &control,
            generation,
            PresentationOptions::new(crate::FormatSelection::Table),
            discard_tap(),
            move || {
                let (lock, cvar) = &*gate_for_hook;
                let mut state = lock.lock().unwrap();
                state.entered = true;
                cvar.notify_all();
                // `wait_while` consumes `state` and atomically unlocks-and-parks -- no window
                // where the lock is free but the worker has not yet begun waiting.
                let _state = cvar.wait_while(state, |s| !s.released).unwrap();
            },
        );

        // Wait for `entered` under the SAME lock/cvar the hook uses. By the reasoning above, once
        // this succeeds with `entered == true`, the worker is provably already parked on
        // `released`, not merely "not yet finished for some unrelated scheduling reason."
        let (lock, cvar) = &*gate;
        let entered = lock.lock().unwrap();
        let mut state = cvar.wait_while(entered, |s| !s.entered).unwrap();

        // Bounded, non-sleeping poll confirming the worker has NOT finished yet, property (1).
        // This can only under-prove (a slow machine still passes) never spuriously fail: a false
        // "still gated" observation is impossible, since nothing but the release signal below can
        // unblock the hook.
        let deadline = Instant::now() + std::time::Duration::from_millis(200);
        while Instant::now() < deadline {
            assert!(
                !handle.is_finished(),
                "the worker must remain gated until release is sent"
            );
            std::thread::yield_now();
        }

        state.released = true;
        cvar.notify_all();
        drop(state);
        match handle.join().expect("the worker must not panic") {
            WorkerOutcome::Rendered(RenderedStatement { rendered, .. }) => {
                // The exact rendering for `RETURN 1` (confirmed against
                // `local_open_dispatch.rs`'s own `plain_eof_with_incomplete_residual_...` test,
                // which pins the identical statement's output): a one-column table headed `expr`
                // with the single row `1`, then the blank-line-separated row-count footer. A
                // looser `contains('1')` check would also match the footer's own "Rows: 1" text
                // regardless of the actual returned value, so the full prefix is asserted here.
                assert!(
                    rendered.starts_with("expr\n1\n\nRows: 1 | Elapsed: "),
                    "expected the RETURN 1 result in the rendering, got: {rendered:?}"
                );
            }
            WorkerOutcome::Failed(diagnostic) => panic!(
                "expected a successful render, got a failure: {}",
                diagnostic_message(&diagnostic.failure)
            ),
            WorkerOutcome::CancellationWon => panic!("expected a render, not CancellationWon"),
        }

        drop(database);
        authority.checked_cleanup().unwrap();
    }

    #[test]
    fn worker_transitions_its_generation_to_running_before_entering_the_engine() {
        // Proves the transition happens on the REAL production path (this is the same
        // `spawn_execution_worker_with_hook` production calls through, not a reimplementation of its
        // closure), and that it happens before the engine. The `Mutex` + `Condvar::wait_while`
        // rendezvous is what makes "before" observable at all -- see the idiom's full justification on
        // `worker_stays_gated_until_release_and_join_returns_the_correct_outcome` above. Because the
        // worker performs the transition strictly before calling the hook, observing `entered` proves
        // the transition already completed. The registry mutex is a different lock from this gate, and
        // a worker parked in `wait_while` holds neither, so taking the registry lock here cannot
        // deadlock.
        let (authority, _path) = temporary_database_target("worker-marks-running");
        let db = create_storage_database(&authority);
        drop(db);
        let database = open_database(&authority);

        struct Gate {
            entered: bool,
            released: bool,
        }
        let gate = std::sync::Arc::new((
            std::sync::Mutex::new(Gate {
                entered: false,
                released: false,
            }),
            std::sync::Condvar::new(),
        ));

        let control = ControlRegistry::new();
        let (generation, cancel) = control.publish_pending();
        let gate_for_hook = gate.clone();
        let handle = spawn_execution_worker_with_hook(
            database.handle(),
            "RETURN 1".to_string(),
            cancel,
            &control,
            generation,
            PresentationOptions::new(crate::FormatSelection::Table),
            discard_tap(),
            move || {
                let (lock, cvar) = &*gate_for_hook;
                let mut state = lock.lock().unwrap();
                state.entered = true;
                cvar.notify_all();
                let _state = cvar.wait_while(state, |s| !s.released).unwrap();
            },
        );

        let (lock, cvar) = &*gate;
        let entered = lock.lock().unwrap();
        let mut state = cvar.wait_while(entered, |s| !s.entered).unwrap();

        // The slot is neither empty nor superseded here (one generation, published and not yet
        // cleared), so the only remaining reason `begin_running` can reject is that the worker already
        // moved this generation out of `Pending` itself -- exactly what
        // `begin_running_takes_effect_only_once_for_one_generation` pins in `statement_control.rs`.
        assert!(
            !control.begin_running(generation),
            "the worker must already have transitioned its own generation to Running"
        );

        state.released = true;
        cvar.notify_all();
        drop(state);

        match handle.join().expect("the worker must not panic") {
            WorkerOutcome::Rendered(RenderedStatement { rendered, .. }) => assert!(
                rendered.starts_with("expr\n1\n\nRows: 1 | Elapsed: "),
                "expected the RETURN 1 result in the rendering, got: {rendered:?}"
            ),
            WorkerOutcome::Failed(diagnostic) => panic!(
                "expected a successful render, got a failure: {}",
                diagnostic_message(&diagnostic.failure)
            ),
            WorkerOutcome::CancellationWon => panic!("expected a render, not CancellationWon"),
        }

        // The shell-side clear that `dispatch_line` performs after joining: it must still match, which
        // also confirms the generation stayed registered (not cleared) for the worker's whole run.
        assert!(control.clear(generation));

        drop(database);
        authority.checked_cleanup().unwrap();
    }

    /// Story 4 (AC2): a Ctrl-C claim that fires before worker entry pre-cancels the Pending token.
    /// The worker still enters through the real controlled path (`begin_running` →
    /// `run_statement_controlled`) with the already-cancelled token and produces the engine's typed
    /// cancellation rather than a result. After joining, the next generation receives a distinct
    /// fresh token.
    ///
    /// The sequence mirrors exactly what happens in production when SIGINT fires in the
    /// `publish_pending → spawn_execution_worker` gap: the shell's `cancel_running` fires the Pending
    /// token, then `spawn_execution_worker` is called with that now-cancelled token. No gate
    /// mechanism is needed because the ordering is explicit: the call to `cancel_running` precedes
    /// `spawn_execution_worker`, proving the production gap is covered without racing.
    #[test]
    fn fresh_pending_sigint_precancels_before_worker_entry_and_shell_recovers() {
        let (authority, _path) = temporary_database_target("pending-precancel");
        let db = create_storage_database(&authority);
        drop(db);
        let database = open_database(&authority);

        let control = ControlRegistry::new();

        // Step 1: shell publishes the Pending generation (as dispatch_line does before spawning).
        let (generation, cancel) = control.publish_pending();

        // Step 2: the ctrlc thread fires cancel_running while the slot is still Pending (Story 4).
        assert!(
            control.cancel_running(),
            "cancel_running must fire for a Pending statement (Story 4)"
        );

        // Step 3: token is already cancelled before the worker is spawned.
        assert!(
            cancel.is_cancelled(),
            "the Pending slot's token must be fired by the claim"
        );

        // Step 4: spawn the worker with the pre-cancelled token -- it still enters the real
        // controlled path (`begin_running` → `run_statement_controlled`), not a short-circuit.
        let handle = spawn_execution_worker(
            database.handle(),
            "RETURN 1".to_string(),
            cancel,
            &control,
            generation,
            PresentationOptions::new(crate::FormatSelection::Table),
            discard_tap(),
        );

        // Step 5: join and confirm CancellationWon (Story 7: cancel_running claimed
        // TerminalCancelled, so publish_terminal returned false and the worker suppressed its result).
        control.clear(generation);
        match handle.join().expect("the worker must not panic") {
            WorkerOutcome::CancellationWon => {}
            WorkerOutcome::Rendered(RenderedStatement { rendered, .. }) => {
                panic!("expected CancellationWon, not a rendered result: {rendered:?}")
            }
            WorkerOutcome::Failed(diagnostic) => {
                panic!(
                    "expected CancellationWon, not a failure: {}",
                    diagnostic_message(&diagnostic.failure)
                )
            }
        }

        // Step 6: the next generation has a distinct fresh token (criterion C).
        let (_next_generation, next_cancel) = control.publish_pending();
        assert!(
            !next_cancel.is_cancelled(),
            "the next generation must receive a fresh unfired token"
        );

        drop(database);
        authority.checked_cleanup().unwrap();
    }

    /// Story 5 (AC3): the residual-queue path satisfies the same generation-boundary contract as a
    /// fresh readline handoff. The first statement completes normally; the second generation does not
    /// exist until the first is cleared; a Ctrl-C at the second handoff (between `publish_pending`
    /// and `spawn_execution_worker`) pre-cancels only the second; the third generation is fresh.
    ///
    /// **Structural proof that gen2 does not exist while gen1 is active.** The test gates gen1's
    /// worker after its own `begin_running` transition, then calls `control.begin_running(gen1)` from
    /// the test thread and expects `false`. The generation is still registered (not yet cleared), so
    /// the only reason `begin_running` rejects is that the worker already moved it out of `Pending`.
    /// While the worker holds the gate open -- and therefore the slot holds gen1 -- there is no way
    /// for gen2 to exist: `dispatch_line` is serial and `publish_pending(gen2)` happens only after
    /// `clear(gen1)`, which the test thread controls.
    ///
    /// **This mirrors the dispatch_line residual loop exactly.** After the gate releases and gen1
    /// joins, the test calls `publish_pending()` for gen2 (simulating the loop's next-iteration
    /// selection of a residual `Complete` -- `dispatch_line` calls `publish_pending` as its first
    /// action after selecting any `Complete`, including from the residual queue), then fires
    /// `cancel_running()` before spawning gen2's worker -- the same pre-cancel path Story 4
    /// established for the fresh-readline handoff.
    ///
    /// **Role of this test vs. the `dispatch_line`-level injection test.** This test isolates the
    /// ControlRegistry lifecycle: clear gen1 → publish gen2 → cancel gen2 → spawn gen2 → clear gen2
    /// → gen3 fresh. The complementary `dispatch_line_residual_publish_pending_precedes_record_dispatched_hook`
    /// test in `main.rs` verifies the ordering through the real production `dispatch_line` function
    /// by firing `cancel_running()` inside the `record_dispatched` hook on its second (residual) call.
    /// Together the two tests cover different seams: this test owns the gated-worker lifecycle proof;
    /// the injection test owns the publish-before-hook ordering proof through the actual loop code.
    #[test]
    fn residual_pending_sigint_precancels_second_and_does_not_reach_later_prompt() {
        let (authority, _path) = temporary_database_target("residual-precancel");
        let db = create_storage_database(&authority);
        drop(db);
        let database = open_database(&authority);

        let control = ControlRegistry::new();

        // --- Phase 1: first statement runs normally (no SIGINT). ---

        let (gen1, cancel1) = control.publish_pending();
        // Clone before moving into the worker. After gen2 is cancelled we assert this token
        // is still unfired, proving "only the second token" was affected.
        let cancel1_witness = cancel1.clone();

        struct Gate {
            entered: bool,
            released: bool,
        }
        let gate = std::sync::Arc::new((
            std::sync::Mutex::new(Gate {
                entered: false,
                released: false,
            }),
            std::sync::Condvar::new(),
        ));
        let gate_for_hook = gate.clone();
        let handle1 = spawn_execution_worker_with_hook(
            database.handle(),
            "RETURN 1".to_string(),
            cancel1,
            &control,
            gen1,
            PresentationOptions::new(crate::FormatSelection::Table),
            discard_tap(),
            move || {
                let (lock, cvar) = &*gate_for_hook;
                let mut state = lock.lock().unwrap();
                state.entered = true;
                cvar.notify_all();
                // Atomic unlock-and-park: no window between "entered is true" and "worker parked".
                let _state = cvar.wait_while(state, |s| !s.released).unwrap();
            },
        );

        // Wait for gen1 to be provably Running (worker parked on the gate).
        let (lock, cvar) = &*gate;
        let entered = lock.lock().unwrap();
        let mut state = cvar.wait_while(entered, |s| !s.entered).unwrap();

        // Structural proof: the slot holds gen1 (Running), so gen2 does not exist.
        // `begin_running(gen1)` returns false only because the worker already moved gen1 out of
        // Pending -- generation is still registered, not cleared, not superseded.
        assert!(
            !control.begin_running(gen1),
            "gen1 must already be Running: gen2 cannot exist while gen1 occupies the slot"
        );

        // Release gen1; let it complete normally (no cancellation).
        state.released = true;
        cvar.notify_all();
        drop(state);
        match handle1.join().expect("gen1 worker must not panic") {
            WorkerOutcome::Rendered(_) => {}
            WorkerOutcome::Failed(diagnostic) => panic!(
                "gen1 must render successfully (no cancellation): {}",
                diagnostic_message(&diagnostic.failure)
            ),
            WorkerOutcome::CancellationWon => {
                panic!("gen1 must render successfully; cancel_running was not called for gen1")
            }
        }
        assert!(control.clear(gen1), "clear must succeed for gen1");

        // --- Phase 2: select residual → publish gen2 → SIGINT fires gen2 while Pending. ---

        // Simulates dispatch_line looping back and calling publish_pending for the next Complete.
        let (gen2, cancel2) = control.publish_pending();

        // The ctrlc thread fires cancel_running: gen2 is Pending, same AC2 path as Story 4.
        assert!(
            control.cancel_running(),
            "cancel_running must fire for Pending gen2"
        );
        assert!(
            cancel2.is_cancelled(),
            "gen2 token must be pre-cancelled by the claim"
        );

        // Spawn gen2's worker with the pre-cancelled token: it enters through the real controlled
        // path (begin_running → run_statement_controlled) and produces the engine's typed
        // cancellation.
        let handle2 = spawn_execution_worker(
            database.handle(),
            "RETURN 2".to_string(),
            cancel2,
            &control,
            gen2,
            PresentationOptions::new(crate::FormatSelection::Table),
            discard_tap(),
        );
        // Join before clear, mirroring dispatch_line's own `join → clear` lifecycle: the worker
        // must still hold a valid registration (so begin_running can transition it and clear can
        // match it) until after the shell has joined the thread and confirmed its outcome.
        // Story 7: cancel_running claimed TerminalCancelled for gen2 (Pending), so publish_terminal
        // returns false and the worker returns CancellationWon instead of Failed(Execution(Cancelled)).
        match handle2.join().expect("gen2 worker must not panic") {
            WorkerOutcome::CancellationWon => {}
            WorkerOutcome::Rendered(RenderedStatement { rendered, .. }) => {
                panic!("expected CancellationWon, not a rendered result: {rendered:?}")
            }
            WorkerOutcome::Failed(diagnostic) => {
                panic!(
                    "expected CancellationWon, not a failure: {}",
                    diagnostic_message(&diagnostic.failure)
                )
            }
        }
        assert!(
            control.clear(gen2),
            "clear must succeed after joining gen2: the generation must still be registered \
             through the worker's whole run, as in dispatch_line"
        );
        assert!(
            !cancel1_witness.is_cancelled(),
            "gen1's token must remain unfired after gen2's cancellation: \
             cancel_running targets only the current slot generation"
        );

        // --- Phase 3: third statement has a fresh unaffected token (AC3's "no stale cancel"). ---

        let (_gen3, cancel3) = control.publish_pending();
        assert!(
            !cancel3.is_cancelled(),
            "the third generation must receive a fresh unfired token: gen2's cancellation must not reach it"
        );

        drop(database);
        authority.checked_cleanup().unwrap();
    }

    /// Story 6 (AC4): a Ctrl-C arriving after the worker has published terminal state is inert.
    /// Uses `spawn_execution_worker_with_post_hook` to gate the worker thread AFTER
    /// `publish_terminal` and BEFORE the thread exits, giving the test a deterministic window in
    /// which to fire `cancel_running()` and observe it return `false` (Terminal slot, not fired).
    ///
    /// The test also confirms: the token is NOT cancelled; the join returns
    /// `WorkerOutcome::Rendered` with the correct table prefix (exactly one success output); and
    /// `clear` succeeds after join (generation stayed registered through the whole worker run).
    #[test]
    fn success_first_terminal_claim_renders_result_and_sigint_loses() {
        let (authority, _path) = temporary_database_target("success-first-terminal");
        let db = create_storage_database(&authority);
        drop(db);
        let database = open_database(&authority);

        let control = ControlRegistry::new();
        let (gen1, cancel1) = control.publish_pending();

        struct Gate {
            entered: bool,
            released: bool,
        }
        let gate = std::sync::Arc::new((
            std::sync::Mutex::new(Gate {
                entered: false,
                released: false,
            }),
            std::sync::Condvar::new(),
        ));
        let gate_for_hook = gate.clone();

        // Hook fires AFTER publish_terminal, BEFORE thread exit: slot is Terminal at this point.
        let handle = spawn_execution_worker_with_post_hook(
            database.handle(),
            "RETURN 1".to_string(),
            cancel1.clone(),
            &control,
            gen1,
            PresentationOptions::new(crate::FormatSelection::Table),
            discard_tap(),
            move || {
                let (lock, cvar) = &*gate_for_hook;
                let mut state = lock.lock().unwrap();
                state.entered = true;
                cvar.notify_all();
                let _state = cvar.wait_while(state, |s| !s.released).unwrap();
            },
        );

        // Wait for the hook to enter (slot is Terminal).
        let (lock, cvar) = &*gate;
        let entered = lock.lock().unwrap();
        let mut state = cvar.wait_while(entered, |s| !s.entered).unwrap();

        // Concurrent Ctrl-C: must be inert because slot is Terminal (worker claimed first).
        assert!(
            !control.cancel_running(),
            "cancel_running must return false for a Terminal slot (success-first)"
        );
        assert!(
            !cancel1.is_cancelled(),
            "the token must not be fired: success-first terminal claim is immune to Ctrl-C"
        );

        // Release the gate; worker exits; join.
        state.released = true;
        cvar.notify_all();
        drop(state);
        match handle.join().expect("gen1 worker must not panic") {
            WorkerOutcome::Rendered(RenderedStatement { rendered, .. }) => {
                assert!(
                    rendered.starts_with("expr\n1\n\nRows: 1 | Elapsed: "),
                    "expected the RETURN 1 result table and footer exactly once, got: {rendered:?}"
                );
            }
            WorkerOutcome::Failed(diagnostic) => panic!(
                "expected a rendered result (success-first), got failure: {}",
                diagnostic_message(&diagnostic.failure)
            ),
            WorkerOutcome::CancellationWon => panic!(
                "expected a rendered result (success-first, Terminal claimed before cancel), \
                 got CancellationWon"
            ),
        }

        // Shell-side clear: generation must still be registered after the join.
        assert!(
            control.clear(gen1),
            "clear must succeed after joining: generation must remain registered through the whole run"
        );

        drop(database);
        authority.checked_cleanup().unwrap();
    }

    /// Story 7 (AC5): if `cancel_running` claims `TerminalCancelled` before the worker calls
    /// `publish_terminal`, the worker returns `CancellationWon` and the shell suppresses the result.
    ///
    /// Uses `spawn_execution_worker_with_hook` (hook fires AFTER `begin_running`, BEFORE execution).
    /// Inside the hook, `cancel_running` transitions the slot from `Running` to `TerminalCancelled`
    /// and fires the token. The gate then releases, the worker enters the engine with a pre-cancelled
    /// token, `run_controlled_and_render` returns a typed cancellation, and `publish_terminal` sees
    /// `TerminalCancelled` → returns `false` → worker returns `CancellationWon`.
    ///
    /// The Condvar rendezvous guarantees the hook's `cancel_running` call happens strictly before
    /// `run_controlled_and_render`, making the cancellation-first ordering deterministic.
    #[test]
    fn cancellation_first_terminal_claim_worker_returns_cancellation_won() {
        let (authority, _path) = temporary_database_target("cancel-first-terminal");
        let db = create_storage_database(&authority);
        drop(db);
        let database = open_database(&authority);

        let control = ControlRegistry::new();
        let (gen1, cancel1) = control.publish_pending();

        struct Gate {
            entered: bool,
            released: bool,
        }
        let gate = std::sync::Arc::new((
            std::sync::Mutex::new(Gate {
                entered: false,
                released: false,
            }),
            std::sync::Condvar::new(),
        ));
        let gate_for_hook = gate.clone();
        let control_for_hook = control.clone();

        // Hook fires AFTER begin_running (slot is Running), BEFORE execution.
        let handle = spawn_execution_worker_with_hook(
            database.handle(),
            "RETURN 1".to_string(),
            cancel1.clone(),
            &control,
            gen1,
            PresentationOptions::new(crate::FormatSelection::Table),
            discard_tap(),
            move || {
                // SIGINT arrives: slot is Running → transitions to TerminalCancelled, token fired.
                let claimed = control_for_hook.cancel_running();
                let (lock, cvar) = &*gate_for_hook;
                let mut state = lock.lock().unwrap();
                state.entered = claimed;
                cvar.notify_all();
                let _state = cvar.wait_while(state, |s| !s.released).unwrap();
            },
        );

        // Wait for hook to signal that cancel_running has claimed TerminalCancelled.
        let (lock, cvar) = &*gate;
        let entered = lock.lock().unwrap();
        let mut state = cvar.wait_while(entered, |s| !s.entered).unwrap();

        // cancel_running claimed TerminalCancelled and fired the token.
        assert!(
            cancel1.is_cancelled(),
            "the token must be fired by cancel_running (TerminalCancelled claimed)"
        );

        // Release the gate: worker proceeds to run_controlled_and_render with the pre-cancelled token.
        state.released = true;
        cvar.notify_all();
        drop(state);

        // Worker should return CancellationWon (publish_terminal saw TerminalCancelled → false).
        match handle.join().expect("worker must not panic") {
            WorkerOutcome::CancellationWon => {}
            WorkerOutcome::Rendered(RenderedStatement { rendered, .. }) => panic!(
                "expected CancellationWon (cancel-first), got a rendered result: {rendered:?}"
            ),
            WorkerOutcome::Failed(diagnostic) => panic!(
                "expected CancellationWon (cancel-first), got a failure: {}",
                diagnostic_message(&diagnostic.failure)
            ),
        }

        // Shell clears after join: generation must still be registered.
        assert!(
            control.clear(gen1),
            "clear must succeed after joining: generation stays registered through the whole run"
        );

        drop(database);
        authority.checked_cleanup().unwrap();
    }

    /// Phase 6 Slice 5, Story 21 (Running window). Both checks here are about the *same* cancelled
    /// statement A, not a split between A and a later statement B: A's own engine call must genuinely
    /// return the typed `Storage(Cancelled)` error, and A's write must be absent after a genuine
    /// reopen (not a read through the still-open handle, which cannot distinguish a committed write
    /// from an uncommitted one visible only within the same process). `Storage(Cancelled)` is captured via
    /// `spawn_execution_worker_with_pre_claim_hook` before `claim_terminal`'s `CancellationWon`
    /// override could otherwise discard it -- not because a successful write could itself be
    /// mistaken for `CancellationWon` (`claim_terminal` routes a successful `Write`/`Ddl` through
    /// `publish_terminal_authoritative`, which overrides `TerminalCancelled` unconditionally, so
    /// that can never happen), but because `CancellationWon` alone cannot distinguish this specific
    /// typed cancellation from some *other* unrelated, also-non-durable execution failure that
    /// also happens to lose the same registry race -- see the hook's own doc comment for the full
    /// rationale. Separately, `terminal_same_line_second_statement_sigint_recovers_without_stale
    /// _cancel` (`tests/terminal_shell.rs`) already proves, at the PTY/black-box level, that a
    /// *subsequent* statement succeeds after a Running-window cancellation -- so that half is not
    /// new to this crate. What *is* new here is deterministic, internal, generation-level evidence
    /// for it (`assert_ne!`, a rejected stale `clear`, and the exact rendered content), decoupled
    /// from PTY timing and directly against the registration/worker seam this story's own text asks
    /// to prove it through.
    ///
    /// The gate gap this test closes independently of the above: the existing
    /// `cancellation_first_terminal_claim_worker_returns_cancellation_won` hook fires
    /// `cancel_running` unconditionally once entered, never confirming the slot is genuinely
    /// `Running` first (its own `begin_running` call, inside `spawn_execution_worker_with_hook`,
    /// discards its `bool` result). This test's own hook instead captures *both* the genuine first
    /// `begin_running(gen_a)` call's own result (via `spawn_execution_worker_with_pre_claim_hook`'s
    /// `before_execute(bool)` parameter) *and* a second, redundant call's result, asserting the
    /// first is `true` and the second is `false` -- the second call alone cannot distinguish
    /// "already Running" from "begin_running always returns false" (a hypothetical total
    /// regression would satisfy a second-call-only check too), but the two together pin the phase
    /// to genuinely `Running`. Both facts are recorded into the gate under the mutex, never
    /// asserted from inside the hook itself: an assertion panic there would occur on the worker
    /// thread before `entered`/`notify_all` runs, deadlocking the main thread's `wait_while`
    /// instead of reporting a clear failure. Every assertion instead runs on the main thread, after
    /// being genuinely woken.
    #[test]
    fn running_cancellation_is_typed_and_a_subsequent_statement_succeeds_on_a_fresh_slot() {
        let (authority, _path) = temporary_database_target("running-cancel-then-fresh");
        let db = create_storage_database(&authority);
        let w = db.handle().begin_write().unwrap();
        let _ = w.intern_label("Marker").unwrap();
        w.commit().unwrap();
        drop(db);
        let database = open_database(&authority);

        let control = ControlRegistry::new();
        let (gen_a, cancel_a) = control.publish_pending();

        // Every fact the hook (running on the worker thread) observes is recorded here, never
        // asserted there (round 2 review finding): asserting inside the hook would panic on the
        // worker thread before `entered`/`cvar.notify_all()` runs, deadlocking the main test
        // thread's `wait_while` instead of reporting a clear failure. All assertions below happen
        // on the main thread, after being genuinely woken.
        struct Gate {
            entered: bool,
            released: bool,
            first_begin_running_returned: bool,
            second_begin_running_returned: bool,
            cancel_claimed: bool,
        }
        let gate = std::sync::Arc::new((
            std::sync::Mutex::new(Gate {
                entered: false,
                released: false,
                first_begin_running_returned: false,
                second_begin_running_returned: false,
                cancel_claimed: false,
            }),
            std::sync::Condvar::new(),
        ));
        let gate_for_hook = gate.clone();
        let control_for_hook = control.clone();
        let captured: std::sync::Arc<std::sync::Mutex<Option<CapturedEngineOutcome>>> =
            std::sync::Arc::new(std::sync::Mutex::new(None));
        let captured_for_hook = captured.clone();

        // before_execute fires AFTER begin_running (slot is Running), BEFORE the engine call.
        let handle_a = spawn_execution_worker_with_pre_claim_hook(
            database.handle(),
            "CREATE (:Marker)".to_string(),
            cancel_a.clone(),
            &control,
            gen_a,
            PresentationOptions::new(crate::FormatSelection::Table),
            discard_tap(),
            move |first_began| {
                // A second, redundant begin_running call for the same generation is rejected only
                // if the phase is already Running/Terminal/TerminalCancelled -- combined with the
                // *first* call's own result (the genuine Pending -> Running transition), this
                // pins the phase to Running specifically, not merely "not Pending" (round 2 review
                // finding: the second call alone cannot distinguish "already Running" from
                // "begin_running always returns false").
                let second_began = control_for_hook.begin_running(gen_a);
                let claimed = control_for_hook.cancel_running();
                let (lock, cvar) = &*gate_for_hook;
                let mut state = lock.lock().unwrap();
                state.first_begin_running_returned = first_began;
                state.second_begin_running_returned = second_began;
                state.cancel_claimed = claimed;
                state.entered = true;
                cvar.notify_all();
                let _state = cvar.wait_while(state, |s| !s.released).unwrap();
            },
            move |outcome| {
                *captured_for_hook.lock().unwrap() = Some(capture_engine_outcome(outcome));
            },
        );

        let (lock, cvar) = &*gate;
        let entered = lock.lock().unwrap();
        let mut state = cvar.wait_while(entered, |s| !s.entered).unwrap();
        assert!(
            state.first_begin_running_returned,
            "the genuine begin_running(gen_a) call must succeed (Pending -> Running)"
        );
        assert!(
            !state.second_begin_running_returned,
            "the slot must already be Running when the hook's own second call fires"
        );
        assert!(
            state.cancel_claimed,
            "cancel_running must fire for a Running slot"
        );
        assert!(
            cancel_a.is_cancelled(),
            "the token must be fired by cancel_running (TerminalCancelled claimed)"
        );
        state.released = true;
        cvar.notify_all();
        drop(state);

        match handle_a.join().expect("worker must not panic") {
            WorkerOutcome::CancellationWon => {}
            WorkerOutcome::Rendered(RenderedStatement { rendered: r, .. }) => panic!(
                "expected CancellationWon for the Running-cancelled statement, got Rendered: {r:?}"
            ),
            WorkerOutcome::Failed(diagnostic) => panic!(
                "expected CancellationWon for the Running-cancelled statement, got Failed: {}",
                diagnostic_message(&diagnostic.failure)
            ),
        }
        assert!(control.clear(gen_a));

        // Typed engine cancellation: the engine's own pre-override result, captured by the hook
        // above, was exactly Storage(Cancelled) -- not merely some other non-durable execution
        // failure (a successful write can never reach CancellationWon at all: claim_terminal
        // routes it through publish_terminal_authoritative, which overrides TerminalCancelled).
        let captured = captured
            .lock()
            .unwrap()
            .take()
            .expect("the pre-claim hook must have run before the worker returned");
        assert!(
            captured.is_exact_typed_cancellation,
            "expected the engine's own result to be typed Storage(Cancelled), got {captured:?}"
        );
        assert_eq!(
            captured.execution_error_code,
            Some(grax_core::ErrorCode::Cancelled)
        );

        // Not-applied: reopening the database (not reading through the still-open handle, which
        // cannot distinguish a genuinely committed write from one visible only within this
        // process) proves the write never became durable.
        drop(database);
        let database = open_database(&authority);
        let readback = database
            .handle()
            .session()
            .run(
                "MATCH (n:Marker) RETURN n",
                std::collections::HashMap::new(),
            )
            .expect("read must succeed");
        assert_eq!(
            readback.rows.len(),
            0,
            "the cancelled statement's write must not be durable"
        );

        // Statement B: a genuinely fresh generation, dispatched and executed for real through the
        // plain production spawn entry point (nothing races it).
        let (gen_b, cancel_b) = control.publish_pending();
        assert_ne!(
            gen_a, gen_b,
            "the subsequent statement must receive a distinct generation"
        );
        assert!(
            !cancel_b.is_cancelled(),
            "the subsequent statement's own token must be fresh, unaffected by A's cancellation"
        );
        assert!(
            !control.clear(gen_a),
            "gen_a must no longer be the registered generation once gen_b is registered"
        );

        let handle_b = spawn_execution_worker(
            database.handle(),
            "RETURN 1".to_string(),
            cancel_b,
            &control,
            gen_b,
            PresentationOptions::new(crate::FormatSelection::Table),
            discard_tap(),
        );
        match handle_b.join().expect("worker must not panic") {
            WorkerOutcome::Rendered(RenderedStatement { rendered, .. }) => assert!(
                rendered.starts_with("expr\n1\n\nRows: 1 | Elapsed: "),
                "expected the subsequent statement's own rendered result, got: {rendered:?}"
            ),
            WorkerOutcome::CancellationWon => panic!(
                "expected the subsequent statement to render successfully on a fresh slot, got \
                 CancellationWon"
            ),
            WorkerOutcome::Failed(diagnostic) => panic!(
                "expected the subsequent statement to render successfully on a fresh slot, got \
                 Failed: {}",
                diagnostic_message(&diagnostic.failure)
            ),
        }
        assert!(control.clear(gen_b));

        drop(readback);
        drop(database);
        authority.checked_cleanup().unwrap();
    }

    /// Story 8 (AC6), pre-commit cancellation: a Ctrl-C arriving before the engine commits causes
    /// the write to roll back through `run_statement_controlled`'s typed cancellation path. The
    /// mutation must not be present after reopen.
    ///
    /// Uses the Story 4 path (pre-cancel before spawning): `cancel_running` claims `TerminalCancelled`
    /// for the `Pending` slot and fires the token. The worker enters with the pre-cancelled token;
    /// the engine observes it and returns `Err(Cancelled)` without committing. The outcome is
    /// `Failed`, so `publish_terminal` (not `publish_terminal_authoritative`) is used, returns
    /// `false`, and the worker returns `CancellationWon`. After reopen, no mutation is present.
    #[test]
    fn cancelled_controlled_write_before_commit_is_not_durable() {
        let (authority, _path) = temporary_database_target("write-cancel-before-commit");
        let db = create_storage_database(&authority);
        // Intern the label so the CREATE query can be parsed and executed.
        {
            let w = db.handle().begin_write().unwrap();
            let _ = w.intern_label("Marker").unwrap();
            w.commit().unwrap();
        }
        drop(db);
        let database = open_database(&authority);

        let control = ControlRegistry::new();

        // Pre-cancel the Pending slot before the worker starts.
        let (generation, cancel) = control.publish_pending();
        assert!(
            control.cancel_running(),
            "cancel_running must fire for a Pending slot"
        );
        assert!(cancel.is_cancelled(), "token must be pre-fired");

        // Spawn with the pre-cancelled token: the engine observes it and returns Err(Cancelled).
        let handle = spawn_execution_worker(
            database.handle(),
            "CREATE (:Marker)".to_string(),
            cancel,
            &control,
            generation,
            PresentationOptions::new(crate::FormatSelection::Table),
            discard_tap(),
        );

        // join → CancellationWon: pre-cancel claimed TerminalCancelled, publish_terminal returned false.
        match handle.join().expect("worker must not panic") {
            WorkerOutcome::CancellationWon => {}
            WorkerOutcome::Rendered(RenderedStatement { rendered: r, .. }) => {
                panic!("expected CancellationWon, got Rendered: {r:?}")
            }
            WorkerOutcome::Failed(diagnostic) => panic!(
                "expected CancellationWon, got Failed: {}",
                diagnostic_message(&diagnostic.failure)
            ),
        }
        assert!(control.clear(generation));

        // Reopen: the CREATE must not have committed.
        drop(database);
        let database = open_database(&authority);
        let result = database
            .handle()
            .session()
            .run(
                "MATCH (n:Marker) RETURN n",
                std::collections::HashMap::new(),
            )
            .expect("read after reopen must succeed");
        assert_eq!(
            result.rows.len(),
            0,
            "the cancelled write must not be durable: no Marker node should exist"
        );

        drop(result);
        drop(database);
        authority.checked_cleanup().unwrap();
    }

    /// Phase 6 Slice 5, Story 21 (Pending window). Mirrors the Running-window test above (see its
    /// own doc comment for the full "typed engine cancellation/not-applied" rationale, lifted from
    /// this sub-slice's own governing text): statement A's engine call must genuinely return the
    /// typed `Storage(Cancelled)` error (captured via `spawn_execution_worker_with_pre_claim_hook`
    /// before `claim_terminal` could otherwise discard it) and its write must not be durable after
    /// a genuine reopen; a subsequent statement B then dispatches through a distinct, unaffected
    /// generation and succeeds. No gate is needed for this window (per
    /// `cancelled_controlled_write_before_commit_is_not_durable`'s own precedent): `cancel_running`
    /// is called directly by the test thread before `spawn_execution_worker` is ever invoked, so
    /// there is no race to pin.
    #[test]
    fn pending_cancellation_is_typed_and_a_subsequent_statement_succeeds_on_a_fresh_slot() {
        let (authority, _path) = temporary_database_target("pending-cancel-then-fresh");
        let db = create_storage_database(&authority);
        let w = db.handle().begin_write().unwrap();
        let _ = w.intern_label("Marker").unwrap();
        w.commit().unwrap();
        drop(db);
        let database = open_database(&authority);

        let control = ControlRegistry::new();

        // Statement A: pre-cancel the Pending slot before the worker starts.
        let (gen_a, cancel_a) = control.publish_pending();
        assert!(
            control.cancel_running(),
            "cancel_running must fire for a Pending slot"
        );
        assert!(cancel_a.is_cancelled(), "token must be pre-fired");

        let captured: std::sync::Arc<std::sync::Mutex<Option<CapturedEngineOutcome>>> =
            std::sync::Arc::new(std::sync::Mutex::new(None));
        let captured_for_hook = captured.clone();
        let handle_a = spawn_execution_worker_with_pre_claim_hook(
            database.handle(),
            "CREATE (:Marker)".to_string(),
            cancel_a,
            &control,
            gen_a,
            PresentationOptions::new(crate::FormatSelection::Table),
            discard_tap(),
            |began| {
                // The slot was already claimed TerminalCancelled (by cancel_running, above) before
                // the worker ever called begin_running -- pinning this test to the Pending window,
                // not merely "some" window where cancellation happens to win.
                assert!(
                    !began,
                    "begin_running must be rejected: the slot was already TerminalCancelled"
                );
            },
            move |outcome| {
                *captured_for_hook.lock().unwrap() = Some(capture_engine_outcome(outcome));
            },
        );
        match handle_a.join().expect("worker must not panic") {
            WorkerOutcome::CancellationWon => {}
            WorkerOutcome::Rendered(RenderedStatement { rendered: r, .. }) => panic!(
                "expected CancellationWon for the pre-cancelled statement, got Rendered: {r:?}"
            ),
            WorkerOutcome::Failed(diagnostic) => panic!(
                "expected CancellationWon for the pre-cancelled statement, got Failed: {}",
                diagnostic_message(&diagnostic.failure)
            ),
        }
        assert!(control.clear(gen_a));

        // Typed engine cancellation: the engine's own pre-override result was exactly
        // Storage(Cancelled), not merely "some" execution failure.
        let captured = captured
            .lock()
            .unwrap()
            .take()
            .expect("the pre-claim hook must have run before the worker returned");
        assert!(
            captured.is_exact_typed_cancellation,
            "expected the engine's own result to be typed Storage(Cancelled), got {captured:?}"
        );
        assert_eq!(
            captured.execution_error_code,
            Some(grax_core::ErrorCode::Cancelled)
        );

        // Not-applied: reopening the database (not reading through the still-open handle) proves
        // the write never became durable.
        drop(database);
        let database = open_database(&authority);
        let readback = database
            .handle()
            .session()
            .run(
                "MATCH (n:Marker) RETURN n",
                std::collections::HashMap::new(),
            )
            .expect("read must succeed");
        assert_eq!(
            readback.rows.len(),
            0,
            "the cancelled statement's write must not be durable"
        );

        // Statement B: a genuinely fresh generation, dispatched and executed for real through the
        // plain production spawn entry point (nothing races it).
        let (gen_b, cancel_b) = control.publish_pending();
        assert_ne!(
            gen_a, gen_b,
            "the subsequent statement must receive a distinct generation"
        );
        assert!(
            !cancel_b.is_cancelled(),
            "the subsequent statement's own token must be fresh, unaffected by A's cancellation"
        );
        assert!(
            !control.clear(gen_a),
            "gen_a must no longer be the registered generation once gen_b is registered"
        );

        let handle_b = spawn_execution_worker(
            database.handle(),
            "RETURN 1".to_string(),
            cancel_b,
            &control,
            gen_b,
            PresentationOptions::new(crate::FormatSelection::Table),
            discard_tap(),
        );
        match handle_b.join().expect("worker must not panic") {
            WorkerOutcome::Rendered(RenderedStatement { rendered, .. }) => assert!(
                rendered.starts_with("expr\n1\n\nRows: 1 | Elapsed: "),
                "expected the subsequent statement's own rendered result, got: {rendered:?}"
            ),
            WorkerOutcome::CancellationWon => panic!(
                "expected the subsequent statement to render successfully on a fresh slot, got \
                 CancellationWon"
            ),
            WorkerOutcome::Failed(diagnostic) => panic!(
                "expected the subsequent statement to render successfully on a fresh slot, got \
                 Failed: {}",
                diagnostic_message(&diagnostic.failure)
            ),
        }
        assert!(control.clear(gen_b));

        drop(readback);
        drop(database);
        authority.checked_cleanup().unwrap();
    }

    /// Story 8 (AC6), post-commit cancellation: a Ctrl-C arriving after the engine has committed
    /// cannot undo the durable write. The shell must report the write result exactly once.
    ///
    /// Uses `spawn_execution_write_worker_with_pre_publish_hook` to gate the worker AFTER
    /// `run_controlled_and_render` returns `Ok` (write committed) and BEFORE the publication call.
    /// In the gate, `cancel_running` claims `TerminalCancelled`. Then `publish_terminal_authoritative`
    /// overrides it to `Terminal`, returning `true`, and the worker returns `Rendered`.
    /// After reopen, the Marker node is present.
    #[test]
    fn durable_write_success_wins_late_sigint_once() {
        let (authority, _path) = temporary_database_target("write-durable-wins");
        let db = create_storage_database(&authority);
        {
            let w = db.handle().begin_write().unwrap();
            let _ = w.intern_label("Marker").unwrap();
            w.commit().unwrap();
        }
        drop(db);
        let database = open_database(&authority);

        let control = ControlRegistry::new();
        let (gen1, cancel1) = control.publish_pending();

        struct Gate {
            entered: bool,
            released: bool,
        }
        let gate = std::sync::Arc::new((
            std::sync::Mutex::new(Gate {
                entered: false,
                released: false,
            }),
            std::sync::Condvar::new(),
        ));
        let gate_for_hook = gate.clone();
        let control_for_hook = control.clone();

        // Hook fires AFTER run_controlled_and_render (write committed), BEFORE publication.
        let handle = spawn_execution_write_worker_with_pre_publish_hook(
            database.handle(),
            "CREATE (:Marker)".to_string(),
            cancel1.clone(),
            &control,
            gen1,
            PresentationOptions::new(crate::FormatSelection::Table),
            discard_tap(),
            move || {
                // Simulates SIGINT arriving after the commit returned but before the worker published.
                let claimed = control_for_hook.cancel_running();
                let (lock, cvar) = &*gate_for_hook;
                let mut state = lock.lock().unwrap();
                // claimed = true: cancel_running saw Running and claimed TerminalCancelled.
                state.entered = claimed;
                cvar.notify_all();
                let _state = cvar.wait_while(state, |s| !s.released).unwrap();
            },
        );

        // Wait for the hook: write has committed, TerminalCancelled is claimed.
        let (lock, cvar) = &*gate;
        let entered = lock.lock().unwrap();
        let mut state = cvar.wait_while(entered, |s| !s.entered).unwrap();

        assert!(
            cancel1.is_cancelled(),
            "cancel_running must have fired the token (though write already committed)"
        );

        // Release: publish_terminal_authoritative overrides TerminalCancelled → Terminal.
        state.released = true;
        cvar.notify_all();
        drop(state);

        // Worker returns Rendered: durable write overrides the cancellation claim.
        match handle.join().expect("worker must not panic") {
            WorkerOutcome::Rendered(_) => {}
            WorkerOutcome::CancellationWon => {
                panic!("expected Rendered (durable write wins), got CancellationWon")
            }
            WorkerOutcome::Failed(diagnostic) => panic!(
                "expected Rendered (durable write wins), got Failed: {}",
                diagnostic_message(&diagnostic.failure)
            ),
        }
        assert!(control.clear(gen1));

        // Reopen: the CREATE must be present (write was durable).
        drop(database);
        let database = open_database(&authority);
        let result = database
            .handle()
            .session()
            .run(
                "MATCH (n:Marker) RETURN n",
                std::collections::HashMap::new(),
            )
            .expect("read after reopen must succeed");
        assert_eq!(
            result.rows.len(),
            1,
            "the durable write must be present after reopen: exactly one Marker node"
        );

        drop(result);
        drop(database);
        authority.checked_cleanup().unwrap();
    }

    /// Phase 6 Slice 5, Story 22: proves the "returns a usable prompt" half of AC5's late-terminal
    /// window (mirroring Story 21's own two tests for the Pending/Running windows, per the
    /// sub-slice's own governing text: "Local Ctrl-C retains pending/running/late-terminal
    /// arbitration and returns a usable prompt") for a durable *write* specifically. No existing
    /// test in this crate dispatches and executes a statement after a durable write wins a late
    /// cancellation -- `durable_write_success_wins_late_sigint_once` (above, whose setup this test
    /// mirrors exactly) stops once the durable result and generation-clearing are proven.
    #[test]
    fn durable_write_wins_late_cancellation_and_a_subsequent_statement_succeeds_on_a_fresh_slot() {
        let (authority, _path) = temporary_database_target("write-durable-then-fresh");
        let db = create_storage_database(&authority);
        {
            let w = db.handle().begin_write().unwrap();
            let _ = w.intern_label("Marker").unwrap();
            w.commit().unwrap();
        }
        drop(db);
        let database = open_database(&authority);

        let control = ControlRegistry::new();
        let (gen1, cancel1) = control.publish_pending();

        struct Gate {
            entered: bool,
            released: bool,
        }
        let gate = std::sync::Arc::new((
            std::sync::Mutex::new(Gate {
                entered: false,
                released: false,
            }),
            std::sync::Condvar::new(),
        ));
        let gate_for_hook = gate.clone();
        let control_for_hook = control.clone();

        // Hook fires AFTER run_controlled_and_render (write committed), BEFORE publication.
        let handle = spawn_execution_write_worker_with_pre_publish_hook(
            database.handle(),
            "CREATE (:Marker)".to_string(),
            cancel1.clone(),
            &control,
            gen1,
            PresentationOptions::new(crate::FormatSelection::Table),
            discard_tap(),
            move || {
                let claimed = control_for_hook.cancel_running();
                let (lock, cvar) = &*gate_for_hook;
                let mut state = lock.lock().unwrap();
                state.entered = claimed;
                cvar.notify_all();
                let _state = cvar.wait_while(state, |s| !s.released).unwrap();
            },
        );

        let (lock, cvar) = &*gate;
        let entered = lock.lock().unwrap();
        let mut state = cvar.wait_while(entered, |s| !s.entered).unwrap();
        assert!(
            cancel1.is_cancelled(),
            "cancel_running must have fired the token (though write already committed)"
        );
        state.released = true;
        cvar.notify_all();
        drop(state);

        match handle.join().expect("worker must not panic") {
            WorkerOutcome::Rendered(_) => {}
            WorkerOutcome::CancellationWon => {
                panic!("expected Rendered (durable write wins), got CancellationWon")
            }
            WorkerOutcome::Failed(diagnostic) => panic!(
                "expected Rendered (durable write wins), got Failed: {}",
                diagnostic_message(&diagnostic.failure)
            ),
        }
        assert!(control.clear(gen1));

        // Not-applied is not the claim here (the write IS applied -- it wins); reopening still
        // proves durability the same way the mirrored precedent does.
        drop(database);
        let database = open_database(&authority);
        let result = database
            .handle()
            .session()
            .run(
                "MATCH (n:Marker) RETURN n",
                std::collections::HashMap::new(),
            )
            .expect("read after reopen must succeed");
        assert_eq!(
            result.rows.len(),
            1,
            "the durable write must be present after reopen: exactly one Marker node"
        );

        // Statement B: a genuinely fresh generation, dispatched and executed for real.
        let (gen_b, cancel_b) = control.publish_pending();
        assert_ne!(
            gen1, gen_b,
            "the subsequent statement must receive a distinct generation"
        );
        assert!(
            !cancel_b.is_cancelled(),
            "the subsequent statement's own token must be fresh, unaffected by the durable write"
        );
        assert!(
            !control.clear(gen1),
            "gen1 must no longer be the registered generation once gen_b is registered"
        );

        let handle_b = spawn_execution_worker(
            database.handle(),
            "RETURN 1".to_string(),
            cancel_b,
            &control,
            gen_b,
            PresentationOptions::new(crate::FormatSelection::Table),
            discard_tap(),
        );
        match handle_b.join().expect("worker must not panic") {
            WorkerOutcome::Rendered(RenderedStatement { rendered, .. }) => assert!(
                rendered.starts_with("expr\n1\n\nRows: 1 | Elapsed: "),
                "expected the subsequent statement's own rendered result, got: {rendered:?}"
            ),
            WorkerOutcome::CancellationWon => panic!(
                "expected the subsequent statement to render successfully on a fresh slot, got \
                 CancellationWon"
            ),
            WorkerOutcome::Failed(diagnostic) => panic!(
                "expected the subsequent statement to render successfully on a fresh slot, got \
                 Failed: {}",
                diagnostic_message(&diagnostic.failure)
            ),
        }
        assert!(control.clear(gen_b));

        drop(result);
        drop(database);
        authority.checked_cleanup().unwrap();
    }

    /// Story 8 (AC6), render-failure regression: a durable write whose rendering fails must NOT
    /// return `CancellationWon` when `cancel_running` claimed `TerminalCancelled` before publication.
    /// The routing criterion is `engine_ok` (engine returned `Ok`), not the `Rendered` variant, so
    /// a commit followed by a rendering failure still calls `publish_terminal_authoritative`.
    ///
    /// Uses `spawn_write_worker_simulating_render_failure_with_pre_publish_hook` to run a real write
    /// (committing the mutation) and then substitute a simulated rendering failure before the
    /// publication call. `cancel_running` fires in the hook (TerminalCancelled), then
    /// `publish_terminal_authoritative` overrides it. The worker must return `Failed(Rendering)`,
    /// not `CancellationWon`, proving suppression only happens for non-durable outcomes.
    #[test]
    fn durable_write_with_render_failure_still_overrides_terminal_cancelled() {
        let (authority, _path) = temporary_database_target("write-render-fail-durable");
        let db = create_storage_database(&authority);
        {
            let w = db.handle().begin_write().unwrap();
            let _ = w.intern_label("Marker").unwrap();
            w.commit().unwrap();
        }
        drop(db);
        let database = open_database(&authority);

        let control = ControlRegistry::new();
        let (gen1, _cancel1) = control.publish_pending();

        struct Gate {
            entered: bool,
            released: bool,
        }
        let gate = std::sync::Arc::new((
            std::sync::Mutex::new(Gate {
                entered: false,
                released: false,
            }),
            std::sync::Condvar::new(),
        ));
        let gate_for_hook = gate.clone();
        let control_for_hook = control.clone();

        let handle = spawn_write_worker_simulating_render_failure_with_pre_publish_hook(
            database.handle(),
            "CREATE (:Marker)".to_string(),
            _cancel1,
            &control,
            gen1,
            move || {
                let claimed = control_for_hook.cancel_running();
                let (lock, cvar) = &*gate_for_hook;
                let mut state = lock.lock().unwrap();
                state.entered = claimed;
                cvar.notify_all();
                let _state = cvar.wait_while(state, |s| !s.released).unwrap();
            },
        );

        let (lock, cvar) = &*gate;
        let entered = lock.lock().unwrap();
        let mut state = cvar.wait_while(entered, |s| !s.entered).unwrap();
        state.released = true;
        cvar.notify_all();
        drop(state);

        // Worker must return Failed(Rendering), not CancellationWon: engine_ok=true overrides
        // TerminalCancelled even when the subsequent render step failed.
        match handle.join().expect("worker must not panic") {
            WorkerOutcome::Failed(StatementDiagnostic {
                failure: StatementFailure::Rendering(_),
                ..
            }) => {}
            WorkerOutcome::CancellationWon => panic!(
                "expected Failed(Rendering) (durable write overrides TerminalCancelled), \
                 got CancellationWon — engine_ok routing is broken"
            ),
            WorkerOutcome::Rendered(_) => {
                panic!("expected Failed(Rendering) (simulated render failure), got Rendered")
            }
            WorkerOutcome::Failed(diagnostic) => panic!(
                "expected Failed(Rendering) (simulated render failure), got Failed({})",
                diagnostic_message(&diagnostic.failure)
            ),
        }
        assert!(control.clear(gen1));

        database.close().unwrap();
    }

    /// Phase 6 Slice 4d, Story 8 (AC4, post-commit portion): a Ctrl-C arriving after a `CREATE
    /// INDEX`'s registration has already committed cannot undo it -- the shell must report the real
    /// `BUILDING` registration exactly once, through the real production route Story 7 made
    /// reachable (not a synthetic call to `claim_terminal` in isolation, which Story 5's own
    /// truth-table test already covers).
    ///
    /// Uses `spawn_execution_write_worker_with_pre_publish_hook` to gate the worker AFTER
    /// `run_controlled_and_render` returns `Ok` (the registration committed) and BEFORE the
    /// publication call. In the gate, `cancel_running` claims `TerminalCancelled`. Then
    /// `publish_terminal_authoritative` (Story 5's own `Ddl`-inclusive condition) overrides it to
    /// `Terminal`, returning `true`, and the worker returns `Rendered`. After reopen, the index's
    /// catalog row is present.
    #[test]
    fn durable_create_index_wins_late_sigint_once() {
        let (authority, _path) = temporary_database_target("ddl-durable-wins");
        let db = create_storage_database(&authority);
        drop(db);
        let database = open_database(&authority);

        let control = ControlRegistry::new();
        let (gen1, cancel1) = control.publish_pending();

        struct Gate {
            entered: bool,
            released: bool,
        }
        let gate = std::sync::Arc::new((
            std::sync::Mutex::new(Gate {
                entered: false,
                released: false,
            }),
            std::sync::Condvar::new(),
        ));
        let gate_for_hook = gate.clone();
        let control_for_hook = control.clone();

        const MARKER: &str = "S8DdlDurableWinsMarker";
        // Hook fires AFTER run_controlled_and_render (registration committed), BEFORE publication.
        let handle = spawn_execution_write_worker_with_pre_publish_hook(
            database.handle(),
            format!("CREATE INDEX ON :{MARKER}(email)"),
            cancel1.clone(),
            &control,
            gen1,
            PresentationOptions::new(crate::FormatSelection::Table),
            discard_tap(),
            move || {
                // Simulates SIGINT arriving after the commit returned but before the worker
                // published.
                let claimed = control_for_hook.cancel_running();
                let (lock, cvar) = &*gate_for_hook;
                let mut state = lock.lock().unwrap();
                state.entered = claimed;
                cvar.notify_all();
                let _state = cvar.wait_while(state, |s| !s.released).unwrap();
            },
        );

        // Wait for the hook: the registration has committed, TerminalCancelled is claimed.
        let (lock, cvar) = &*gate;
        let entered = lock.lock().unwrap();
        let mut state = cvar.wait_while(entered, |s| !s.entered).unwrap();

        assert!(
            cancel1.is_cancelled(),
            "cancel_running must have fired the token (though the registration already committed)"
        );

        // Release: publish_terminal_authoritative overrides TerminalCancelled -> Terminal.
        state.released = true;
        cvar.notify_all();
        drop(state);

        // Worker returns Rendered: the durable registration overrides the cancellation claim.
        match handle.join().expect("worker must not panic") {
            WorkerOutcome::Rendered(RenderedStatement { rendered: s, .. }) => assert!(
                s.contains("BUILDING"),
                "expected a BUILDING registration render, got: {s:?}"
            ),
            WorkerOutcome::CancellationWon => {
                panic!("expected Rendered (durable DDL registration wins), got CancellationWon")
            }
            WorkerOutcome::Failed(diagnostic) => panic!(
                "expected Rendered (durable DDL registration wins), got Failed: {}",
                diagnostic_message(&diagnostic.failure)
            ),
        }
        assert!(control.clear(gen1));

        // Reopen: the durable JOB row must be present (this is the division's own "durable job
        // row" requirement -- distinct from the catalog's own current-index-definition row, which
        // is asserted too as supplementary proof). A fresh database's very first registered job
        // always gets job id 0 (Story 1's own established fact).
        drop(database);
        let reopened = open_database(&authority);
        assert!(
            reopened.handle().index_job(0).unwrap().value().is_some(),
            "the durable job row must survive reopen"
        );
        assert_eq!(
            reopened.handle().indexes().unwrap().value().len(),
            1,
            "the durably registered index must survive reopen"
        );

        drop(reopened);
        authority.checked_cleanup().unwrap();
    }

    /// Phase 6 Slice 5, Story 22: proves the "returns a usable prompt" half of AC5's late-terminal
    /// window (mirroring Story 21's own two tests, and this file's own `durable_write_wins_late
    /// _cancellation_and_a_subsequent_statement_succeeds_on_a_fresh_slot` above) for a durable
    /// `CREATE INDEX` registration specifically. No existing test in this crate dispatches and
    /// executes a statement after a durable DDL registration wins a late cancellation --
    /// `durable_create_index_wins_late_sigint_once` (above, whose setup this test mirrors exactly)
    /// stops once the durable result and generation-clearing are proven.
    #[test]
    fn durable_create_index_wins_late_cancellation_and_a_subsequent_statement_succeeds_on_a_fresh_slot(
    ) {
        let (authority, _path) = temporary_database_target("ddl-durable-then-fresh");
        let db = create_storage_database(&authority);
        drop(db);
        let database = open_database(&authority);

        let control = ControlRegistry::new();
        let (gen1, cancel1) = control.publish_pending();

        struct Gate {
            entered: bool,
            released: bool,
        }
        let gate = std::sync::Arc::new((
            std::sync::Mutex::new(Gate {
                entered: false,
                released: false,
            }),
            std::sync::Condvar::new(),
        ));
        let gate_for_hook = gate.clone();
        let control_for_hook = control.clone();

        const MARKER: &str = "S22DdlDurableThenFreshMarker";
        let handle = spawn_execution_write_worker_with_pre_publish_hook(
            database.handle(),
            format!("CREATE INDEX ON :{MARKER}(email)"),
            cancel1.clone(),
            &control,
            gen1,
            PresentationOptions::new(crate::FormatSelection::Table),
            discard_tap(),
            move || {
                let claimed = control_for_hook.cancel_running();
                let (lock, cvar) = &*gate_for_hook;
                let mut state = lock.lock().unwrap();
                state.entered = claimed;
                cvar.notify_all();
                let _state = cvar.wait_while(state, |s| !s.released).unwrap();
            },
        );

        let (lock, cvar) = &*gate;
        let entered = lock.lock().unwrap();
        let mut state = cvar.wait_while(entered, |s| !s.entered).unwrap();
        assert!(
            cancel1.is_cancelled(),
            "cancel_running must have fired the token (though the registration already committed)"
        );
        state.released = true;
        cvar.notify_all();
        drop(state);

        match handle.join().expect("worker must not panic") {
            WorkerOutcome::Rendered(RenderedStatement { rendered: s, .. }) => assert!(
                s.contains("BUILDING"),
                "expected a BUILDING registration render, got: {s:?}"
            ),
            WorkerOutcome::CancellationWon => {
                panic!("expected Rendered (durable DDL registration wins), got CancellationWon")
            }
            WorkerOutcome::Failed(diagnostic) => panic!(
                "expected Rendered (durable DDL registration wins), got Failed: {}",
                diagnostic_message(&diagnostic.failure)
            ),
        }
        assert!(control.clear(gen1));

        drop(database);
        let reopened = open_database(&authority);
        assert!(
            reopened.handle().index_job(0).unwrap().value().is_some(),
            "the durable job row must survive reopen"
        );
        assert_eq!(
            reopened.handle().indexes().unwrap().value().len(),
            1,
            "the durably registered index must survive reopen"
        );

        // Statement B: a genuinely fresh generation, dispatched and executed for real.
        let (gen_b, cancel_b) = control.publish_pending();
        assert_ne!(
            gen1, gen_b,
            "the subsequent statement must receive a distinct generation"
        );
        assert!(
            !cancel_b.is_cancelled(),
            "the subsequent statement's own token must be fresh, unaffected by the durable DDL"
        );
        assert!(
            !control.clear(gen1),
            "gen1 must no longer be the registered generation once gen_b is registered"
        );

        let handle_b = spawn_execution_worker(
            reopened.handle(),
            "RETURN 1".to_string(),
            cancel_b,
            &control,
            gen_b,
            PresentationOptions::new(crate::FormatSelection::Table),
            discard_tap(),
        );
        match handle_b.join().expect("worker must not panic") {
            WorkerOutcome::Rendered(RenderedStatement { rendered, .. }) => assert!(
                rendered.starts_with("expr\n1\n\nRows: 1 | Elapsed: "),
                "expected the subsequent statement's own rendered result, got: {rendered:?}"
            ),
            WorkerOutcome::CancellationWon => panic!(
                "expected the subsequent statement to render successfully on a fresh slot, got \
                 CancellationWon"
            ),
            WorkerOutcome::Failed(diagnostic) => panic!(
                "expected the subsequent statement to render successfully on a fresh slot, got \
                 Failed: {}",
                diagnostic_message(&diagnostic.failure)
            ),
        }
        assert!(control.clear(gen_b));

        drop(reopened);
        authority.checked_cleanup().unwrap();
    }

    /// Phase 6 Slice 4d, Story 8 (AC4, post-commit portion), render-failure regression: a durable
    /// `CREATE INDEX` registration whose rendering fails must NOT return `CancellationWon` when
    /// `cancel_running` claimed `TerminalCancelled` before publication. The routing criterion is
    /// `engine_ok` (engine returned `Ok`), not the `Rendered` variant, so a commit followed by a
    /// rendering failure still calls `publish_terminal_authoritative`.
    ///
    /// Uses `spawn_write_worker_simulating_render_failure_with_pre_publish_hook` to run the real
    /// `CREATE INDEX` (committing the registration) and then substitute a simulated rendering
    /// failure before the publication call. `cancel_running` fires in the hook (`TerminalCancelled`),
    /// then `publish_terminal_authoritative` overrides it. The worker must return
    /// `Failed(Rendering)`, not `CancellationWon`, proving suppression only happens for non-durable
    /// outcomes.
    #[test]
    fn durable_create_index_with_render_failure_still_overrides_terminal_cancelled() {
        let (authority, _path) = temporary_database_target("ddl-render-fail-durable");
        let db = create_storage_database(&authority);
        drop(db);
        let database = open_database(&authority);

        let control = ControlRegistry::new();
        let (gen1, cancel1) = control.publish_pending();

        struct Gate {
            entered: bool,
            released: bool,
        }
        let gate = std::sync::Arc::new((
            std::sync::Mutex::new(Gate {
                entered: false,
                released: false,
            }),
            std::sync::Condvar::new(),
        ));
        let gate_for_hook = gate.clone();
        let control_for_hook = control.clone();

        const MARKER: &str = "S8DdlRenderFailDurableMarker";
        let handle = spawn_write_worker_simulating_render_failure_with_pre_publish_hook(
            database.handle(),
            format!("CREATE INDEX ON :{MARKER}(email)"),
            cancel1,
            &control,
            gen1,
            move || {
                let claimed = control_for_hook.cancel_running();
                let (lock, cvar) = &*gate_for_hook;
                let mut state = lock.lock().unwrap();
                state.entered = claimed;
                cvar.notify_all();
                let _state = cvar.wait_while(state, |s| !s.released).unwrap();
            },
        );

        let (lock, cvar) = &*gate;
        let entered = lock.lock().unwrap();
        let mut state = cvar.wait_while(entered, |s| !s.entered).unwrap();
        state.released = true;
        cvar.notify_all();
        drop(state);

        // Worker must return Failed(Rendering), not CancellationWon: engine_ok=true overrides
        // TerminalCancelled even when the subsequent render step failed.
        match handle.join().expect("worker must not panic") {
            WorkerOutcome::Failed(StatementDiagnostic {
                failure: StatementFailure::Rendering(_),
                ..
            }) => {}
            WorkerOutcome::CancellationWon => panic!(
                "expected Failed(Rendering) (durable DDL registration overrides \
                 TerminalCancelled), got CancellationWon -- engine_ok routing is broken"
            ),
            WorkerOutcome::Rendered(_) => {
                panic!("expected Failed(Rendering) (simulated render failure), got Rendered")
            }
            WorkerOutcome::Failed(diagnostic) => panic!(
                "expected Failed(Rendering) (simulated render failure), got Failed({})",
                diagnostic_message(&diagnostic.failure)
            ),
        }
        assert!(control.clear(gen1));

        // The durable JOB row exists despite the simulated rendering failure (the division's own
        // "durable job row" requirement; the catalog row is asserted too as supplementary proof).
        drop(database);
        let reopened = open_database(&authority);
        assert!(
            reopened.handle().index_job(0).unwrap().value().is_some(),
            "the durable job row must survive despite the rendering failure"
        );
        assert_eq!(
            reopened.handle().indexes().unwrap().value().len(),
            1,
            "the durably registered index must survive despite the rendering failure"
        );

        reopened.close().unwrap();
    }

    /// Phase 6 Slice 4d, Story 5: a same-module truth table over `claim_terminal`, driven directly
    /// against a bare `ControlRegistry` with no worker thread and no engine call -- the property
    /// under test is pure arbitration logic. `Phase`/`TerminalCancelled` are module-private in
    /// `statement_control`, so a preclaimed `TerminalCancelled` state is driven the same way every
    /// other test in this crate already does: `publish_pending` -> `begin_running` ->
    /// `cancel_running`. From `Running`, both `publish_terminal` and `publish_terminal_authoritative`
    /// accept the transition, so every `Running`-state cell is expected `true` regardless of
    /// class/`engine_ok` (a regression baseline). From a preclaimed `TerminalCancelled`, only
    /// `publish_terminal_authoritative` (the `Write`/`Ddl` + `engine_ok` route) accepts the override
    /// -- exactly `(Write, true)` and `(Ddl, true)` are expected `true` there; every other
    /// combination stays `false`.
    #[test]
    fn claim_terminal_only_overrides_late_cancellation_for_successful_write_or_ddl() {
        use grax_query::StatementClass;

        // (class, engine_ok, expected from Running, expected from preclaimed TerminalCancelled)
        let cases = [
            (StatementClass::Read, true, true, false),
            (StatementClass::Read, false, true, false),
            (StatementClass::Write, true, true, true),
            (StatementClass::Write, false, true, false),
            (StatementClass::Ddl, true, true, true),
            (StatementClass::Ddl, false, true, false),
        ];

        for (class, engine_ok, expected_from_running, expected_from_cancelled) in cases {
            let control = ControlRegistry::new();
            let (generation, _cancel) = control.publish_pending();
            assert!(control.begin_running(generation));
            let claimed = claim_terminal(&control, generation, engine_ok, class);
            assert_eq!(
                claimed, expected_from_running,
                "from Running: {class:?} engine_ok={engine_ok}"
            );
            assert!(control.clear(generation));

            let control = ControlRegistry::new();
            let (generation, _cancel) = control.publish_pending();
            assert!(control.begin_running(generation));
            assert!(control.cancel_running());
            let claimed = claim_terminal(&control, generation, engine_ok, class);
            assert_eq!(
                claimed, expected_from_cancelled,
                "from preclaimed TerminalCancelled: {class:?} engine_ok={engine_ok}"
            );
            assert!(control.clear(generation));
        }
    }

    // ========================================================================================
    // Phase 6 Slice 6a, Pass P3 -- Story 5a (AC1): idle EXPLAIN plan-outcome consumption
    // ========================================================================================

    #[test]
    fn idle_explain_of_a_read_statement_renders_an_unprofiled_plan_tree() {
        let (authority, _path) = temporary_database_target("explain-read");
        let db = create_storage_database(&authority);
        drop(db);
        let database = open_database(&authority);

        let control = ControlRegistry::new();
        let (generation, cancel) = control.publish_pending();
        let handle = spawn_execution_worker_with_hook(
            database.handle(),
            "EXPLAIN MATCH (n) RETURN n".to_string(),
            cancel,
            &control,
            generation,
            PresentationOptions::new(crate::FormatSelection::Table),
            discard_tap(),
            || {},
        );

        match handle.join().expect("the worker must not panic") {
            WorkerOutcome::Rendered(RenderedStatement { rendered, .. }) => {
                assert!(
                    !rendered.is_empty(),
                    "EXPLAIN must render a non-empty plan tree"
                );
                for marker in ["rows=", "work=", "time="] {
                    assert!(
                        !rendered.contains(marker),
                        "an EXPLAIN plan must carry no profile block, got: {rendered:?}"
                    );
                }
                assert!(
                    !rendered.contains("Rows: ") && !rendered.contains("| Elapsed: "),
                    "EXPLAIN must render through the plan branch, not the tabular branch: \
                     {rendered:?}"
                );
            }
            WorkerOutcome::Failed(_) => panic!("expected a rendered plan, got Failed"),
            WorkerOutcome::CancellationWon => {
                panic!("expected a rendered plan, not CancellationWon")
            }
        }

        database.close().unwrap();
    }

    #[test]
    fn idle_explain_of_a_graph_write_leaves_node_count_unchanged() {
        let (authority, _path) = temporary_database_target("explain-write-residue");
        let db = create_storage_database(&authority);
        drop(db);
        let database = open_database(&authority);
        let before = database
            .handle()
            .storage()
            .snapshot_read()
            .unwrap()
            .node_count()
            .unwrap();

        let control = ControlRegistry::new();
        let (generation, cancel) = control.publish_pending();
        let handle = spawn_execution_worker_with_hook(
            database.handle(),
            "EXPLAIN CREATE (:Person {name: 'Ghost'})".to_string(),
            cancel,
            &control,
            generation,
            PresentationOptions::new(crate::FormatSelection::Table),
            discard_tap(),
            || {},
        );

        match handle.join().expect("the worker must not panic") {
            WorkerOutcome::Rendered(_) => {}
            WorkerOutcome::Failed(_) => panic!("expected a rendered plan, got Failed"),
            WorkerOutcome::CancellationWon => {
                panic!("expected a rendered plan, not CancellationWon")
            }
        }

        let after = database
            .handle()
            .storage()
            .snapshot_read()
            .unwrap()
            .node_count()
            .unwrap();
        assert_eq!(before, after, "EXPLAIN CREATE must never create the node");

        database.close().unwrap();
    }

    #[test]
    fn idle_explain_of_index_ddl_leaves_the_index_list_unchanged() {
        let (authority, _path) = temporary_database_target("explain-ddl-residue");
        let db = create_storage_database(&authority);
        drop(db);
        let database = open_database(&authority);
        let before = database.handle().indexes().unwrap().value().len();

        let control = ControlRegistry::new();
        let (generation, cancel) = control.publish_pending();
        let handle = spawn_execution_worker_with_hook(
            database.handle(),
            "EXPLAIN CREATE INDEX ON :Person(name)".to_string(),
            cancel,
            &control,
            generation,
            PresentationOptions::new(crate::FormatSelection::Table),
            discard_tap(),
            || {},
        );

        match handle.join().expect("the worker must not panic") {
            WorkerOutcome::Rendered(_) => {}
            WorkerOutcome::Failed(_) => panic!("expected a rendered plan, got Failed"),
            WorkerOutcome::CancellationWon => {
                panic!("expected a rendered plan, not CancellationWon")
            }
        }

        let after = database.handle().indexes().unwrap().value().len();
        assert_eq!(
            before, after,
            "EXPLAIN CREATE INDEX must never register an index or job"
        );

        database.close().unwrap();
    }

    #[test]
    fn idle_explain_json_format_round_trips_the_structured_plan_document() {
        let (authority, _path) = temporary_database_target("explain-json");
        let db = create_storage_database(&authority);
        drop(db);
        let database = open_database(&authority);

        let control = ControlRegistry::new();
        let (generation, cancel) = control.publish_pending();
        let handle = spawn_execution_worker_with_hook(
            database.handle(),
            "EXPLAIN MATCH (n) RETURN n".to_string(),
            cancel,
            &control,
            generation,
            PresentationOptions::new(crate::FormatSelection::Json),
            discard_tap(),
            || {},
        );

        match handle.join().expect("the worker must not panic") {
            WorkerOutcome::Rendered(RenderedStatement { rendered, .. }) => {
                let decoded: grax_wire::WireResponse = grax_wire::from_json(&rendered)
                    .expect("EXPLAIN's JSON format must decode as a WireResponse");
                match decoded.body {
                    grax_wire::WireResponseBody::Plan { plan } => {
                        assert!(
                            !plan.segments.is_empty(),
                            "a real physical plan must produce at least one segment"
                        );
                    }
                    other => panic!("expected WireResponseBody::Plan, got {other:?}"),
                }
            }
            WorkerOutcome::Failed(_) => panic!("expected a rendered plan, got Failed"),
            WorkerOutcome::CancellationWon => {
                panic!("expected a rendered plan, not CancellationWon")
            }
        }

        database.close().unwrap();
    }

    // ========================================================================================
    // Phase 6 Slice 6a, Pass P3 -- Story 5b [proof-only] (AC2): idle PROFILE reopen durability.
    // Reuses Story 5a's production `EngineResult::Plan` arm unchanged; adds only PROFILE
    // fixtures and the close-and-reopen durability fixture neither Story 5a test needs.
    // ========================================================================================

    #[test]
    fn idle_profile_of_a_read_statement_renders_a_profiled_plan_tree() {
        let (authority, _path) = temporary_database_target("profile-read");
        let db = create_storage_database(&authority);
        let w = db.handle().begin_write().unwrap();
        let label = w.intern_label("Marker").unwrap();
        w.commit().unwrap();
        db.handle()
            .create_node(vec![label], grax::PropMap::new())
            .unwrap();
        drop(db);
        let database = open_database(&authority);

        let control = ControlRegistry::new();
        let (generation, cancel) = control.publish_pending();
        let handle = spawn_execution_worker_with_hook(
            database.handle(),
            "PROFILE MATCH (n:Marker) RETURN n".to_string(),
            cancel,
            &control,
            generation,
            PresentationOptions::new(crate::FormatSelection::Table),
            discard_tap(),
            || {},
        );

        match handle.join().expect("the worker must not panic") {
            WorkerOutcome::Rendered(RenderedStatement { rendered, .. }) => {
                for marker in ["rows=", "work=", "time="] {
                    assert!(
                        rendered.contains(marker),
                        "a PROFILE plan must carry a profile block (contrast with the \
                         unprofiled EXPLAIN test), got: {rendered:?}"
                    );
                }
            }
            WorkerOutcome::Failed(_) => panic!("expected a rendered profiled plan, got Failed"),
            WorkerOutcome::CancellationWon => {
                panic!("expected a rendered profiled plan, not CancellationWon")
            }
        }

        database.close().unwrap();
    }

    #[test]
    fn idle_profile_of_a_graph_write_commits_durably_and_survives_reopen() {
        let (authority, _path) = temporary_database_target("profile-write-reopen");
        let db = create_storage_database(&authority);
        drop(db);
        let database = open_database(&authority);
        let before = database
            .handle()
            .storage()
            .snapshot_read()
            .unwrap()
            .node_count()
            .unwrap();

        let control = ControlRegistry::new();
        let (generation, cancel) = control.publish_pending();
        let handle = spawn_execution_worker_with_hook(
            database.handle(),
            "PROFILE CREATE (:Reopened)".to_string(),
            cancel,
            &control,
            generation,
            PresentationOptions::new(crate::FormatSelection::Table),
            discard_tap(),
            || {},
        );

        match handle.join().expect("the worker must not panic") {
            WorkerOutcome::Rendered(RenderedStatement { rendered, .. }) => {
                assert!(
                    rendered.contains("rows="),
                    "expected a rendered profiled plan, got: {rendered:?}"
                );
            }
            WorkerOutcome::Failed(_) => panic!("expected a rendered profiled plan, got Failed"),
            WorkerOutcome::CancellationWon => {
                panic!("expected a rendered profiled plan, not CancellationWon")
            }
        }

        let after = database
            .handle()
            .storage()
            .snapshot_read()
            .unwrap()
            .node_count()
            .unwrap();
        assert_eq!(
            after,
            before + 1,
            "the PROFILE-wrapped write must commit durably"
        );

        drop(database);
        let reopened = open_database(&authority);
        let after_reopen = reopened
            .handle()
            .storage()
            .snapshot_read()
            .unwrap()
            .node_count()
            .unwrap();
        assert_eq!(
            after_reopen,
            before + 1,
            "the PROFILE-wrapped write's commit must survive a close-and-reopen"
        );

        reopened.close().unwrap();
    }

    /// Phase 6b Slice 4, sub-slice 4i, Story 3: a row list one past `DEFAULT_APPLY_UNWIND_LIMIT`
    /// is rejected by the Story-1 helper's own pre-submission check, and that rejection surfaces
    /// through the identical `WorkerOutcome::Failed` path any other execution error would -- never
    /// specially suppressed, and never durably-overriding (nothing durable happened).
    #[test]
    fn unwind_rows_over_limit_surfaces_as_an_ordinary_failure() {
        let (authority, _path) = temporary_database_target("unwind-rows-over-limit");
        let db = create_storage_database(&authority);
        drop(db);
        let database = open_database(&authority);

        let control = ControlRegistry::new();
        let (generation, cancel) = control.publish_pending();

        let limit = usize::try_from(grax_query::DEFAULT_APPLY_UNWIND_LIMIT).unwrap();
        let rows: Vec<grax_core::Value> = (0..=limit)
            .map(|i| grax_core::Value::Int(i as i64))
            .collect();
        let handle = spawn_unwind_rows_worker(
            database.handle(),
            rows,
            "RETURN r".to_string(),
            cancel,
            &control,
            generation,
            PresentationOptions::new(crate::FormatSelection::Table),
            discard_tap(),
        );
        match handle.join().expect("worker must not panic") {
            WorkerOutcome::Failed(diagnostic) => {
                match &diagnostic.failure {
                    StatementFailure::Execution(e) => {
                        assert_eq!(e.code(), grax_core::ErrorCode::ResourceLimit);
                    }
                    other => panic!(
                        "expected StatementFailure::Execution, got: {}",
                        diagnostic_message(other)
                    ),
                }
                assert_eq!(
                    diagnostic.source, "RETURN r",
                    "the diagnostic's source must be exactly the caller-supplied consumer \
                     clause -- never a row value and never the synthesized UNWIND $rows AS r \
                     prefix"
                );
            }
            WorkerOutcome::Rendered(_) => panic!("one past the limit must not succeed"),
            WorkerOutcome::CancellationWon => {
                panic!("no cancellation was ever requested; the limit rejection must be reported")
            }
        }

        drop(database);
        authority.checked_cleanup().unwrap();
    }

    /// Phase 6b Slice 4, sub-slice 4i, Story 3: the row-list sibling of
    /// `pending_cancellation_is_typed_and_a_subsequent_statement_succeeds_on_a_fresh_slot`'s own
    /// Pending-window claim. Proves more than the final `CancellationWon` result alone could:
    /// `began` (via `before_execute`) confirms `begin_running` was genuinely rejected because the
    /// slot was already `TerminalCancelled` before the worker ever entered, and `before_claim`
    /// captures the engine's own real, pre-override outcome -- exactly typed
    /// `Storage(Cancelled)`, matching Story 1's own `grax`-level
    /// `cancellation_matches_ordinary_statement_and_nothing_persists` finding that a pre-fired
    /// token on a *write* is observed before any `WriteTxn` is even opened -- proving the engine
    /// genuinely observed the token, not merely that the shell suppressed a display.
    #[test]
    fn unwind_rows_pending_cancellation_yields_cancellation_won() {
        let (authority, _path) = temporary_database_target("unwind-rows-pending-cancel");
        let db = create_storage_database(&authority);
        let w = db.handle().begin_write().unwrap();
        let _ = w.intern_label("Marker").unwrap();
        w.commit().unwrap();
        drop(db);
        let database = open_database(&authority);

        let control = ControlRegistry::new();
        let (generation, cancel) = control.publish_pending();
        assert!(
            control.cancel_running(),
            "cancel_running must fire for a Pending slot"
        );

        let captured: std::sync::Arc<std::sync::Mutex<Option<CapturedEngineOutcome>>> =
            std::sync::Arc::new(std::sync::Mutex::new(None));
        let captured_for_hook = captured.clone();
        let handle = spawn_unwind_rows_worker_with_pre_claim_hook(
            database.handle(),
            vec![grax_core::Value::Str("x".into())],
            "CREATE (:Marker {key: r})".to_string(),
            cancel,
            &control,
            generation,
            PresentationOptions::new(crate::FormatSelection::Table),
            discard_tap(),
            |began| {
                assert!(
                    !began,
                    "begin_running must be rejected: the slot was already TerminalCancelled"
                );
            },
            move |outcome| {
                *captured_for_hook.lock().unwrap() = Some(capture_engine_outcome(outcome));
            },
        );
        match handle.join().expect("worker must not panic") {
            WorkerOutcome::CancellationWon => {}
            WorkerOutcome::Rendered(_) => panic!("expected CancellationWon, got Rendered"),
            WorkerOutcome::Failed(diagnostic) => panic!(
                "expected CancellationWon, got Failed: {}",
                diagnostic_message(&diagnostic.failure)
            ),
        }

        let captured = captured
            .lock()
            .unwrap()
            .take()
            .expect("the pre-claim hook must have run before the worker returned");
        assert!(
            captured.is_exact_typed_cancellation,
            "expected the engine's own result to be typed Storage(Cancelled), got {captured:?}"
        );
        assert_eq!(
            captured.execution_error_code,
            Some(grax_core::ErrorCode::Cancelled)
        );

        drop(database);
        authority.checked_cleanup().unwrap();
    }

    /// Phase 6b Slice 4, sub-slice 4i, Story 3: the row-list sibling of
    /// `durable_write_success_wins_late_sigint_once` -- a write that durably committed before the
    /// registry claim fires still wins over a late cancellation, using the identical gate/condvar
    /// idiom and the identical `claim_terminal` decision, exercised through the row-list path
    /// instead of raw statement text.
    #[test]
    fn unwind_rows_durable_write_wins_late_cancellation() {
        let (authority, _path) = temporary_database_target("unwind-rows-write-durable-wins");
        let db = create_storage_database(&authority);
        {
            let w = db.handle().begin_write().unwrap();
            let _ = w.intern_label("Marker").unwrap();
            w.commit().unwrap();
        }
        drop(db);
        let database = open_database(&authority);

        let control = ControlRegistry::new();
        let (gen1, cancel1) = control.publish_pending();

        struct Gate {
            entered: bool,
            released: bool,
        }
        let gate = std::sync::Arc::new((
            std::sync::Mutex::new(Gate {
                entered: false,
                released: false,
            }),
            std::sync::Condvar::new(),
        ));
        let gate_for_hook = gate.clone();
        let control_for_hook = control.clone();

        // Hook fires AFTER run_unwind_rows_and_render (write committed), BEFORE publication.
        let handle = spawn_unwind_rows_worker_with_pre_publish_hook(
            database.handle(),
            vec![grax_core::Value::Str("x".into())],
            "CREATE (:Marker {key: r})".to_string(),
            cancel1.clone(),
            &control,
            gen1,
            PresentationOptions::new(crate::FormatSelection::Table),
            discard_tap(),
            move || {
                // Simulates a cancellation arriving after the commit returned but before the
                // worker published.
                let claimed = control_for_hook.cancel_running();
                let (lock, cvar) = &*gate_for_hook;
                let mut state = lock.lock().unwrap();
                state.entered = claimed;
                cvar.notify_all();
                let _state = cvar.wait_while(state, |s| !s.released).unwrap();
            },
        );

        let (lock, cvar) = &*gate;
        let entered = lock.lock().unwrap();
        let mut state = cvar.wait_while(entered, |s| !s.entered).unwrap();

        assert!(
            cancel1.is_cancelled(),
            "cancel_running must have fired the token (though write already committed)"
        );

        state.released = true;
        cvar.notify_all();
        drop(state);

        match handle.join().expect("worker must not panic") {
            WorkerOutcome::Rendered(_) => {}
            WorkerOutcome::CancellationWon => {
                panic!("expected Rendered (durable write wins), got CancellationWon")
            }
            WorkerOutcome::Failed(diagnostic) => panic!(
                "expected Rendered (durable write wins), got Failed: {}",
                diagnostic_message(&diagnostic.failure)
            ),
        }
        assert!(control.clear(gen1));

        drop(database);
        let database = open_database(&authority);
        let result = database
            .handle()
            .session()
            .run(
                "MATCH (n:Marker) RETURN n",
                std::collections::HashMap::new(),
            )
            .expect("read after reopen must succeed");
        assert_eq!(
            result.rows.len(),
            1,
            "the durable write must be present after reopen: exactly one Marker node"
        );

        drop(result);
        drop(database);
        authority.checked_cleanup().unwrap();
    }

    /// Phase 6b Slice 4, sub-slice 4i, Story 3: a downstream rendering failure (a failure that
    /// happens after the engine's own call already returned `Ok`, per `run_unwind_rows_and_render`'s
    /// own `Rendered`/`Failed` split -- `engine_ok` reflects the engine outcome alone, not whether
    /// rendering then also succeeded) still carries the exact caller-supplied `consumer_clause` as
    /// its `StatementDiagnostic.source` -- never a row value, and never the `UNWIND $rows AS r`
    /// prefix `grax` synthesizes internally.
    #[test]
    fn unwind_rows_downstream_rendering_failure_carries_the_correct_source() {
        let (authority, _path) = temporary_database_target("unwind-rows-render-failure");
        let db = create_storage_database(&authority);
        drop(db);
        let database = open_database(&authority);

        let control = ControlRegistry::new();
        let (generation, cancel) = control.publish_pending();
        let handle = spawn_unwind_rows_worker_simulating_render_failure(
            database.handle(),
            vec![grax_core::Value::Int(1)],
            "RETURN r".to_string(),
            cancel,
            &control,
            generation,
        );
        match handle.join().expect("worker must not panic") {
            WorkerOutcome::Failed(diagnostic) => {
                assert!(
                    matches!(diagnostic.failure, StatementFailure::Rendering(_)),
                    "expected a Rendering failure"
                );
                assert_eq!(
                    diagnostic.source, "RETURN r",
                    "a downstream rendering failure must still carry exactly the caller-supplied \
                     consumer clause as its source"
                );
            }
            WorkerOutcome::Rendered(_) => {
                panic!("expected the simulated Failed(Rendering) outcome, got Rendered")
            }
            WorkerOutcome::CancellationWon => panic!(
                "expected the simulated Failed(Rendering) outcome; no cancellation was requested"
            ),
        }

        drop(database);
        authority.checked_cleanup().unwrap();
    }
}
