//! The shell-facing backend boundary (Phase 6 Slice 5, Stories 8-16): the operations the shared
//! dispatcher needs to execute statements, control the connection's transaction, inspect
//! schema/index/job administration state, and orchestrate orderly shutdown, independent of which
//! concrete implementation is behind it. The embedded implementation
//! ([`crate::embedded_backend::EmbeddedBackend`]) is the only one this sub-slice adds.
//!
//! Object-safe but not `Send`/`Sync`: the trait object itself never crosses a thread boundary, only
//! the owned worker inputs and the cancellation action passed to [`Backend::execute_idle_statement`]
//! do (mirroring the embedded implementation's own pre-existing worker-thread crossing). No method
//! here ever moves a `grax::WriteTxn` across a thread: [`Backend::execute_active_statement`] runs
//! synchronously on the caller's own thread, exactly like the idle path's worker thread never touches
//! the active transaction. The three administration methods (Stories 11-13) never touch the
//! transaction at all -- each opens and drops its own fresh read snapshot internally, independent of
//! whatever `grax::WriteTxn` may or may not currently be active (proven unaffected by Story 14).

use grax::CancellationToken;
use grax_wire::{WireIndexJob, WireIndexList, WireSchemaResponse};

use crate::embedded_backend::WorkerOutcome;
use crate::presentation::ResultText;
use crate::statement_control::{ControlRegistry, Generation};
use crate::{PresentationOptions, StatementFailure};

/// The `Backend` trait's own connection-neutral error boundary (Phase 6 Slice 5, sub-slice 5b,
/// Story 2). `Embedded` forwards the embedded engine's own [`grax::Error`] verbatim -- byte-identical
/// `Display` text, so every existing `format!("... {error}")` call site (as of Phase 6 Slice 7,
/// sub-slice 7a, Pass P2, these live in this library's own `application.rs`, which formats the text
/// before handing it to the caller-supplied `OutputSink::write_line_err`) needs no change.
#[derive(Debug, thiserror::Error)]
pub(crate) enum BackendError {
    #[error("{0}")]
    Embedded(#[from] grax::Error),
    /// Phase 6 Slice 5, sub-slice 5b, Story 5: a connection-specific typed outcome. Unlike
    /// [`grax::Error::Unsupported`]'s `&'static str`, this owns a `String` naming both the operation
    /// and the connection that returned it.
    #[error("{0}")]
    Unsupported(String),
    /// Phase 6 Slice 5, sub-slice 5b, Cluster 6 (Stories 17-19): a remote administration GET
    /// (`:schema`/`:indexes`/`:index-job`) failed -- a URL/connect/transport error, a well-formed
    /// server-reported failure, or a malformed/unsupported response. Mirrors
    /// [`crate::StatementFailure::Remote`]'s own identical shape and precedent from Story 6's remote
    /// read path: an owned `String` since the exact failure text (naming the URL/status/reason) is
    /// not known until construction, unlike `Unsupported`'s fixed operation/connection framing.
    #[error("{0}")]
    Remote(String),
}

/// A successful statement's rendered text, paired with the engine's orthogonal success-diagnostic
/// collection (Core-P6B R05) — the `Backend`-boundary counterpart of `grax_core::StatementSuccess`,
/// carrying presented output instead of a raw `StatementOutcome`, since rendering
/// happens *inside* both `Backend` implementations, before the shared dispatcher ever sees a result.
/// Not to be confused with [`StatementDiagnostic`](crate::StatementDiagnostic) (a *failure* bundled
/// with its own source context) — `grax_core::Diagnostic` is always referred to by its fully
/// qualified path in this crate for exactly this reason, never imported bare, so the two concepts (a
/// warning on success vs. a failure report) can never be confused at a call site.
#[cfg_attr(test, derive(Debug))]
pub(crate) struct RenderedStatement {
    pub(crate) rendered: ResultText,
    pub(crate) diagnostics: Vec<grax_core::Diagnostic>,
}

impl RenderedStatement {
    /// Convenience for the common case (no diagnostics) — most call sites, especially every
    /// pre-existing test fixture, have nothing to report.
    pub(crate) fn new(rendered: impl Into<ResultText>) -> Self {
        RenderedStatement {
            rendered: rendered.into(),
            diagnostics: Vec::new(),
        }
    }
}

pub(crate) trait Backend {
    /// Execute one statement outside any active transaction ("idle" execution). Mirrors the
    /// embedded implementation's own pre-existing worker-spawn signature exactly: this story only
    /// relocates that call behind the trait, changing nothing about how the shell stores, joins, or
    /// interprets the returned handle.
    fn execute_idle_statement(
        &self,
        executable: String,
        cancel: CancellationToken,
        control: &ControlRegistry,
        generation: Generation,
        presentation: PresentationOptions,
        tap: crate::ObservationTap,
    ) -> std::thread::JoinHandle<WorkerOutcome>;

    /// Start a new transaction. The caller (`:begin`'s own dispatch arm) is expected to have already
    /// checked [`Backend::transaction_capable`] and [`Backend::transaction_is_active`] and rejected
    /// an unsupported or nested `:begin` before calling this; it is not itself responsible for
    /// either user-facing rejection.
    fn begin_transaction(&self) -> Result<(), BackendError>;

    /// Whether a transaction is currently open.
    fn transaction_is_active(&self) -> bool;

    /// Whether this connection's explicit transaction-control path returns `true` (Phase 6 Slice 5,
    /// sub-slice 5b, Story 3). Checked by `dispatch_line`'s own `:begin`/`:commit`/`:rollback` arms
    /// *before* their existing active-state guards: when this returns `false` there, none of
    /// [`Backend::begin_transaction`], [`Backend::commit_transaction`],
    /// [`Backend::rollback_transaction`], or [`Backend::transaction_is_active`] is called from those
    /// three arms specifically -- zero apparent transaction-state change from an explicit
    /// `:begin`/`:commit`/`:rollback` attempt, matching sub-slice 5b's own AC3 ("creates no apparent
    /// transaction state") exactly. The embedded implementation always returns `true`. This guarantee
    /// is scoped to those three meta-command arms alone: `dispatch_line`'s own `:connect` arm (Phase 6
    /// Slice 5, sub-slice 5d, Story 4) calls `transaction_is_active()` unconditionally, regardless of
    /// capability, as its own switch-refusal guard (a plain `false` for an incapable backend, so this
    /// never blocks switching away from one); `attempt_switch` itself calls only
    /// `rollback_transaction()` (already no-op-safe for an incapable backend) and `shutdown()`, never
    /// `transaction_is_active()`. Neither creates apparent transaction state either, just via
    /// different call sites' own contracts rather than this one.
    fn transaction_capable(&self) -> bool;

    /// Commit the active transaction. The caller is expected to have already checked
    /// [`Backend::transaction_is_active`] first (mirroring [`Backend::begin_transaction`]'s own
    /// contract) -- calling this with no active transaction is a caller error, not a recoverable
    /// outcome this method reports.
    fn commit_transaction(&self) -> Result<(), BackendError>;

    /// Discard the active transaction, if any. Unlike [`Backend::begin_transaction`]/
    /// [`Backend::commit_transaction`], this is always safe to call: a no-op when nothing is active,
    /// so shutdown paths can call it unconditionally to clean up whatever transaction (if any) is
    /// still open, exactly as `:rollback`'s own dispatch arm does after its own up-front active check.
    fn rollback_transaction(&self);

    /// Whether `executable` may proceed at all (Phase 6 Slice 5, sub-slice 5b, Story 4), checked by
    /// the shared dispatcher before cancellation-registry publication, dispatch-history recording,
    /// transaction routing, worker creation, or execution of any kind. The embedded implementation
    /// always admits (`Ok(())`) -- it has no reason to reject a statement pre-dispatch. A future
    /// remote implementation's own mutation-rejection policy (sub-slice 5b Story 5) is the first real
    /// rejecting caller. The `Err` payload is the exact diagnostic text to report: this story's own
    /// scope is the dispatcher contract and call-site placement only, not a rejection taxonomy --
    /// whichever story first needs a richer rejection shape evolves this signature then.
    fn admit_statement(&self, executable: &str) -> Result<(), String>;

    /// Execute a bounded row-list `UNWIND` convenience statement outside any active transaction
    /// (Phase 6b Slice 4, sub-slice 4i, Story 2): the row-list sibling of
    /// [`Backend::execute_idle_statement`], routing through the identical worker/outcome machinery
    /// once a concrete backend overrides it (sub-slice 4i, Story 3). The default implementation
    /// declines the operation before creating a worker, changing transaction state, or touching the
    /// network -- a truthful, payload-free `BackendError::Unsupported`, so a backend that never
    /// overrides this (in this sub-slice, every backend but the embedded one) always returns that
    /// same early error instead of dispatching row-list convenience execution. Every row value in
    /// `rows` travels as data, never rendered into
    /// `consumer_clause` or any diagnostic text.
    #[allow(clippy::too_many_arguments)] // mirrors execute_idle_statement's own 7-arg shape plus rows/consumer_clause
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
        let _ = (
            rows,
            consumer_clause,
            cancel,
            control,
            generation,
            presentation,
            tap,
        );
        Err(BackendError::Unsupported(
            "this backend does not provide row-list UNWIND convenience execution".to_string(),
        ))
    }

    /// Run one statement synchronously against the active transaction, on the caller's own thread --
    /// no worker thread, so the borrowed `WriteTxn` never crosses one. The caller is expected to have
    /// already checked [`Backend::transaction_is_active`] first.
    fn execute_active_statement(
        &self,
        executable: &str,
        cancel: &CancellationToken,
        presentation: PresentationOptions,
        tap: &crate::ObservationTap,
    ) -> Result<RenderedStatement, StatementFailure>;

    /// Every currently interned label, relationship type, and property key, as the canonical wire
    /// DTO. Reads only the committed snapshot, independent of any active transaction.
    fn schema(&self) -> Result<WireSchemaResponse, BackendError>;

    /// Every current logical `(label, property)` index mapping, as the canonical wire DTO. Reads
    /// only the committed snapshot, independent of any active transaction.
    fn indexes(&self) -> Result<WireIndexList, BackendError>;

    /// One durable asynchronous index job's full observed state, as the canonical wire DTO, or
    /// `None` if `job_id` names no such job (pruned or never-existing -- an ordinary result, never
    /// a failure). Reads only the committed snapshot, independent of any active transaction.
    fn index_job(&self, job_id: u32) -> Result<Option<WireIndexJob>, BackendError>;

    /// Let Ctrl-C end the three reads above through the shell's cancel registry. Only a backend
    /// that can block on a peer needs it.
    fn interrupt_admin_through(&self, _control: &ControlRegistry) {}

    /// Shut down and join whatever background work this backend owns (the embedded implementation's
    /// index scheduler), translating a worker panic into an `Err`. Two calling conventions exist:
    /// - **An orderly session exit** (`application.rs`'s `shutdown_and_exit`/
    ///   `shutdown_after_incomplete_input` -- shared by every controlled entry and the terminal path
    ///   alike, not exclusively a real OS process exit: `execute_command`/`execute_piped` reach these
    ///   same functions and simply return the resulting `ExitCode` value to their own in-process
    ///   caller, which becomes an actual process exit only when the shipped binary's `main` returns
    ///   it): the caller has already marked the cancellation registry `ShuttingDown` and joined any
    ///   in-flight statement worker first -- this is the last step of that orderly exit, not a
    ///   replacement for those earlier ones.
    /// - **A target switch** (`application.rs`'s `attempt_switch`, Phase 6 Slice 5, sub-slice 5d, Story 4):
    ///   the shell itself is not exiting, so the registry is deliberately left alone (marking it
    ///   `ShuttingDown` has no reset and would permanently disable Ctrl-C for the surviving session).
    ///   This is sound without it because dispatch is fully synchronous/serial: no statement worker is
    ///   ever in flight at the meta-command boundary a switch can only be requested from, so there is
    ///   nothing for a concurrent `ShuttingDown` marker to guard against here.
    fn shutdown(&self) -> Result<(), BackendError>;
}

/// Phase 6 Slice 5, Story 23: a second, minimal `Backend` implementation touching no
/// `grax::Database`/`Session`/`WriteTxn` at all, so a test driving the shared dispatcher through it
/// proves the dispatcher's own behavior is fully determined by the `Backend` trait's contract, not
/// by anything embedded-specific leaking past it. Every method records a descriptive, argument-
/// inclusive string into `calls` before consuming its own one-shot configured response (`.take()`n,
/// `.expect()`ed set) -- a test that triggers a method it forgot to configure fails immediately and
/// legibly, not with a confusing downstream symptom. `transaction_active` is the one piece of real
/// (non-canned) state, mirroring the real embedded implementation's own active/idle routing:
/// `begin_transaction`/`commit_transaction`/`rollback_transaction` flip it, and
/// `transaction_is_active` reads it directly, so one driving test can dispatch `:begin`, a
/// statement, and `:commit` against the same mock and observe it correctly route between
/// `execute_idle_statement`/`execute_active_statement` based on its own prior calls.
#[cfg(test)]
pub(crate) struct TestBackend {
    calls: std::cell::RefCell<Vec<String>>,
    transaction_active: std::cell::Cell<bool>,
    idle_outcome: std::cell::RefCell<Option<WorkerOutcome>>,
    active_result: std::cell::RefCell<Option<Result<RenderedStatement, StatementFailure>>>,
    begin_result: std::cell::RefCell<Option<Result<(), BackendError>>>,
    commit_result: std::cell::RefCell<Option<Result<(), BackendError>>>,
    schema_result: std::cell::RefCell<Option<Result<WireSchemaResponse, BackendError>>>,
    indexes_result: std::cell::RefCell<Option<Result<WireIndexList, BackendError>>>,
    index_job_result: std::cell::RefCell<Option<Result<Option<WireIndexJob>, BackendError>>>,
    shutdown_result: std::cell::RefCell<Option<Result<(), BackendError>>>,
    // Story 3: defaults to `true` (not a must-configure `Option`), unlike every field above --
    // every pre-existing `TestBackend`-driven test was written before transaction capability
    // existed and expects transaction control to work normally without opting in.
    transaction_capable: std::cell::Cell<bool>,
    // Story 4: defaults to admitting (`None` = `Ok(())`), for the identical reason -- no
    // pre-existing test anticipates a pre-dispatch admission gate. Not one-shot/consumed (unlike
    // every `_result` field above): an admission policy is a stable property of the connection, not
    // a single canned response, so it applies to every statement dispatched while set.
    admission_error: std::cell::RefCell<Option<String>>,
    // Phase 6b Slice 4, sub-slice 4i, Story 4b: one canned `execute_unwind_rows` response, covering
    // both the `Ok(handle)` and `Err(BackendError)` cases with a single setter -- unlike
    // `idle_outcome`, which only ever needs to carry a `WorkerOutcome` (its caller has no `Result`
    // to unwrap first).
    unwind_rows_result: std::cell::RefCell<Option<Result<WorkerOutcome, BackendError>>>,
    // Holistic-review fix-up: lets a test prove `finalize_idle_statement`'s own panic-catching arm
    // (`Err(panic) => ...`) is reachable through the real `:unwind` dispatch arm, without needing a
    // genuine engine bug to trigger a real worker panic. Checked before `unwind_rows_result` in
    // `execute_unwind_rows`; every pre-existing test leaves this at its default (`false`).
    unwind_rows_panics: std::cell::Cell<bool>,
}

#[cfg(test)]
impl TestBackend {
    pub(crate) fn new() -> Self {
        Self {
            calls: std::cell::RefCell::new(Vec::new()),
            transaction_active: std::cell::Cell::new(false),
            idle_outcome: std::cell::RefCell::new(None),
            active_result: std::cell::RefCell::new(None),
            begin_result: std::cell::RefCell::new(None),
            commit_result: std::cell::RefCell::new(None),
            schema_result: std::cell::RefCell::new(None),
            indexes_result: std::cell::RefCell::new(None),
            index_job_result: std::cell::RefCell::new(None),
            shutdown_result: std::cell::RefCell::new(None),
            transaction_capable: std::cell::Cell::new(true),
            admission_error: std::cell::RefCell::new(None),
            unwind_rows_result: std::cell::RefCell::new(None),
            unwind_rows_panics: std::cell::Cell::new(false),
        }
    }

    /// A clone of the call log recorded so far, in call order.
    pub(crate) fn calls(&self) -> Vec<String> {
        self.calls.borrow().clone()
    }

    pub(crate) fn set_idle_outcome(&self, outcome: WorkerOutcome) {
        *self.idle_outcome.borrow_mut() = Some(outcome);
    }

    pub(crate) fn set_active_result(&self, result: Result<RenderedStatement, StatementFailure>) {
        *self.active_result.borrow_mut() = Some(result);
    }

    pub(crate) fn set_begin_result(&self, result: Result<(), BackendError>) {
        *self.begin_result.borrow_mut() = Some(result);
    }

    pub(crate) fn set_commit_result(&self, result: Result<(), BackendError>) {
        *self.commit_result.borrow_mut() = Some(result);
    }

    pub(crate) fn set_schema_result(&self, result: Result<WireSchemaResponse, BackendError>) {
        *self.schema_result.borrow_mut() = Some(result);
    }

    pub(crate) fn set_indexes_result(&self, result: Result<WireIndexList, BackendError>) {
        *self.indexes_result.borrow_mut() = Some(result);
    }

    pub(crate) fn set_index_job_result(&self, result: Result<Option<WireIndexJob>, BackendError>) {
        *self.index_job_result.borrow_mut() = Some(result);
    }

    pub(crate) fn set_shutdown_result(&self, result: Result<(), BackendError>) {
        *self.shutdown_result.borrow_mut() = Some(result);
    }

    /// Make [`Backend::transaction_capable`] report `false` for this backend (Story 3). Every
    /// pre-existing test leaves this at its default (`true`).
    pub(crate) fn set_transaction_capable(&self, capable: bool) {
        self.transaction_capable.set(capable);
    }

    /// Make [`Backend::admit_statement`] reject every subsequent statement with `message` (Story 4).
    /// Every pre-existing test leaves this at its default (admit everything).
    pub(crate) fn set_admission_error(&self, message: impl Into<String>) {
        *self.admission_error.borrow_mut() = Some(message.into());
    }

    /// Make [`Backend::execute_unwind_rows`] return `result` on its next call (Phase 6b Slice 4,
    /// sub-slice 4i, Story 4b). Must be called before dispatching `:unwind` against this backend.
    pub(crate) fn set_unwind_rows_result(&self, result: Result<WorkerOutcome, BackendError>) {
        *self.unwind_rows_result.borrow_mut() = Some(result);
    }

    /// Make the next [`Backend::execute_unwind_rows`] call spawn a worker thread that panics
    /// immediately, instead of consulting `unwind_rows_result` (holistic-review fix-up: proves
    /// `finalize_idle_statement`'s panic-catching arm through the real `:unwind` dispatch path).
    /// One-shot, matching `unwind_rows_result`'s own convention: `execute_unwind_rows` consumes
    /// this flag (resets it to `false`) the moment it reads it, so a second review's own finding —
    /// this setter's doc originally said "the next call" while the flag stayed `true` forever — is
    /// now actually true.
    pub(crate) fn set_unwind_rows_panics(&self) {
        self.unwind_rows_panics.set(true);
    }
}

#[cfg(test)]
impl Backend for TestBackend {
    fn execute_idle_statement(
        &self,
        executable: String,
        _cancel: CancellationToken,
        _control: &ControlRegistry,
        _generation: Generation,
        _presentation: PresentationOptions,
        _tap: crate::ObservationTap,
    ) -> std::thread::JoinHandle<WorkerOutcome> {
        self.calls
            .borrow_mut()
            .push(format!("execute_idle_statement({executable:?})"));
        let outcome = self.idle_outcome.borrow_mut().take().expect(
            "TestBackend::set_idle_outcome must be called before dispatching an idle statement",
        );
        std::thread::spawn(move || outcome)
    }

    fn begin_transaction(&self) -> Result<(), BackendError> {
        self.calls
            .borrow_mut()
            .push("begin_transaction()".to_string());
        let result = self
            .begin_result
            .borrow_mut()
            .take()
            .expect("TestBackend::set_begin_result must be called before :begin");
        if result.is_ok() {
            self.transaction_active.set(true);
        }
        result
    }

    fn transaction_is_active(&self) -> bool {
        self.calls
            .borrow_mut()
            .push("transaction_is_active()".to_string());
        self.transaction_active.get()
    }

    fn transaction_capable(&self) -> bool {
        self.calls
            .borrow_mut()
            .push("transaction_capable()".to_string());
        self.transaction_capable.get()
    }

    fn commit_transaction(&self) -> Result<(), BackendError> {
        self.calls
            .borrow_mut()
            .push("commit_transaction()".to_string());
        let result = self
            .commit_result
            .borrow_mut()
            .take()
            .expect("TestBackend::set_commit_result must be called before :commit");
        self.transaction_active.set(false);
        result
    }

    fn rollback_transaction(&self) {
        self.calls
            .borrow_mut()
            .push("rollback_transaction()".to_string());
        self.transaction_active.set(false);
    }

    fn admit_statement(&self, executable: &str) -> Result<(), String> {
        self.calls
            .borrow_mut()
            .push(format!("admit_statement({executable:?})"));
        match &*self.admission_error.borrow() {
            Some(message) => Err(message.clone()),
            None => Ok(()),
        }
    }

    fn execute_active_statement(
        &self,
        executable: &str,
        _cancel: &CancellationToken,
        _presentation: PresentationOptions,
        _tap: &crate::ObservationTap,
    ) -> Result<RenderedStatement, StatementFailure> {
        self.calls
            .borrow_mut()
            .push(format!("execute_active_statement({executable:?})"));
        self.active_result.borrow_mut().take().expect(
            "TestBackend::set_active_result must be called before dispatching an active statement",
        )
    }

    fn schema(&self) -> Result<WireSchemaResponse, BackendError> {
        self.calls.borrow_mut().push("schema()".to_string());
        self.schema_result
            .borrow_mut()
            .take()
            .expect("TestBackend::set_schema_result must be called before :schema")
    }

    fn indexes(&self) -> Result<WireIndexList, BackendError> {
        self.calls.borrow_mut().push("indexes()".to_string());
        self.indexes_result
            .borrow_mut()
            .take()
            .expect("TestBackend::set_indexes_result must be called before :indexes")
    }

    fn index_job(&self, job_id: u32) -> Result<Option<WireIndexJob>, BackendError> {
        self.calls.borrow_mut().push(format!("index_job({job_id})"));
        self.index_job_result
            .borrow_mut()
            .take()
            .expect("TestBackend::set_index_job_result must be called before :index-job")
    }

    fn shutdown(&self) -> Result<(), BackendError> {
        self.calls.borrow_mut().push("shutdown()".to_string());
        self.shutdown_result
            .borrow_mut()
            .take()
            .expect("TestBackend::set_shutdown_result must be called before shutdown")
    }

    fn execute_unwind_rows(
        &self,
        rows: Vec<grax_core::Value>,
        consumer_clause: String,
        _cancel: CancellationToken,
        _control: &ControlRegistry,
        _generation: Generation,
        _presentation: PresentationOptions,
        _tap: crate::ObservationTap,
    ) -> Result<std::thread::JoinHandle<WorkerOutcome>, BackendError> {
        // Records the row *count* and the consumer clause, never a row value -- matching this
        // sub-slice's own negative contract even in test-double code.
        self.calls.borrow_mut().push(format!(
            "execute_unwind_rows(rows.len()={}, {consumer_clause:?})",
            rows.len()
        ));
        if self.unwind_rows_panics.take() {
            return Ok(std::thread::spawn(|| {
                panic!("simulated worker panic (TestBackend::set_unwind_rows_panics)")
            }));
        }
        let result = self.unwind_rows_result.borrow_mut().take().expect(
            "TestBackend::set_unwind_rows_result must be called before dispatching :unwind",
        );
        result.map(|outcome| std::thread::spawn(move || outcome))
    }
}
