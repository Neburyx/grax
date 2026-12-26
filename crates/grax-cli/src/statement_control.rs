//! The shell-owned, generation-checked per-statement control slot (Phase 6 Slice 2d, Stories 2-9).
//! The shell mints one [`Generation`] plus one `grax::CancellationToken` per dispatched statement and
//! registers the generation as `Pending`; the worker transitions it to `Running` as its own first
//! action; after computing its outcome the worker claims `Terminal`; the shell unregisters after
//! joining. Every mutating operation is generation-checked, so a caller holding a superseded
//! generation can never disturb the statement that replaced it -- the property Story 3's signal
//! handler depends on.
//!
//! Story 3 added the one *unkeyed* operation, [`ControlRegistry::cancel_running`]: the SIGINT handler
//! has no generation to present, so it asks for "whatever is registered" instead. Story 4 extended
//! it to fire for both `Pending` and `Running` slots, closing the publish-to-spawn gap. Story 6 adds
//! the `Terminal` phase: once the worker publishes terminal state, `cancel_running` is inert for that
//! generation. Story 7 adds `TerminalCancelled`: `cancel_running` now also claims the terminal slot,
//! completing the two-winner arbitration — exactly one of `publish_terminal` and `cancel_running`
//! transitions the slot to a terminal phase, and the other is rejected.
//!
//! Phase 6 Slice 5, Story 6: `ActiveStatement`'s cancellation field is an erased [`CancelAction`]
//! rather than a concrete `CancellationToken`, so a remote implementation can occupy the same slot
//! without changing any phase-transition logic here. [`LocalCancelAction`] wraps a clone of the same
//! token `publish_pending` still hands back to its caller for the engine call.
//!
//! Sub-slice 5e delivered the second implementation and the design held: `remote_backend`'s own
//! private `RemoteRequestOwner` occupies this same slot for a remote statement, installed by
//! [`ControlRegistry::begin_running_with_replacement`] as the worker goes `Running` (it cannot exist
//! any earlier, since it owns a clone of a live `TcpStream`). No phase-transition logic in this module
//! changed to accommodate it.

use std::sync::{Arc, Mutex};

use grax::CancellationToken;

/// A cancellation action erased behind a trait so the registry's phase-transition logic never
/// depends on which kind of statement -- local, or remote -- it is cancelling. Both implementations
/// have landed: `LocalCancelAction` here, and `remote_backend`'s own private `RemoteRequestOwner`. `Send + Sync`: `ActiveStatement` lives inside `Arc<Mutex<ControlState>>`, cloned into
/// the worker thread -- the same crossing `CancellationToken` itself already makes today.
///
/// Phase 6 Slice 5, sub-slice 5e, Story 1: widened from private to `pub(crate)` so a later story's
/// remote implementation (in `remote_backend.rs`) can occupy this same slot via
/// [`ControlRegistry::begin_running_with_replacement`] without moving that implementation into this
/// module.
pub(crate) trait CancelAction: Send + Sync {
    fn cancel(&self);
}

/// The only implementation in sub-slice 5a: wraps a clone of the same `CancellationToken` handed
/// back to the caller from [`ControlRegistry::publish_pending`]. `CancellationToken` is itself
/// `Arc`-backed, so this wrapper's clone and the caller's own handle share one cancellation state.
struct LocalCancelAction(CancellationToken);

impl CancelAction for LocalCancelAction {
    fn cancel(&self) {
        self.0.cancel();
    }
}

/// One dispatched statement's identity: monotonic and never reused (see [`next_generation`]). Only
/// ever compared, never inspected -- the derived `PartialEq` is the sole read of the inner value, and
/// it is a production read, since both generation-checked operations compare.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Generation(u64);

/// How far the registered statement has got. `Pending` and `Running` are cancellable through
/// [`ControlRegistry::cancel_running`] (Story 4 extended from `Running` only). `Terminal` means
/// the worker claimed the slot first (Story 6); `TerminalCancelled` means `cancel_running`
/// claimed it first (Story 7). Exactly one of the two terminal phases is ever reached per
/// statement: the first claimant wins and the other's call is rejected.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Phase {
    Pending,
    Running,
    /// Worker called [`ControlRegistry::publish_terminal`] after computing its outcome.
    Terminal,
    /// [`ControlRegistry::cancel_running`] claimed the slot before the worker published.
    TerminalCancelled,
}

struct ActiveStatement {
    generation: Generation,
    phase: Phase,
    /// This statement's own erased cancellation action (Story 6). Story 2 stored none, because a
    /// token nothing ever read back out would be a write-only field `-D warnings` rejects; Story 3
    /// is the story that reads it, so the field and its one reader
    /// ([`ControlRegistry::cancel_running`]) land together. Dropped by [`ControlRegistry::clear`],
    /// so no statement's action outlives its registration.
    cancel: Arc<dyn CancelAction>,
}

struct ControlState {
    next: u64,
    active: Option<ActiveStatement>,
    /// Set by [`ControlRegistry::begin_shutdown`] when the shell is joining its last worker before
    /// exiting. Once true, [`ControlRegistry::cancel_running`] is a no-op: a SIGINT during the final
    /// worker join cannot fire a stale token or produce an erroneous cancellation diagnostic.
    shutting_down: bool,
    /// How many [`ControlRegistry::begin_line_dispatch`] guards are alive. A COUNT, not a flag,
    /// because `:source` recurses: `dispatch_line` -> `source_file` -> `dispatch_line`, bounded by
    /// `MAX_SOURCE_DEPTH`. Non-zero means "the shell is executing statements from a line it has
    /// already read", which is exactly the window in which a press must not be dropped -- and,
    /// equally, zero means the shell is at a prompt, where a press must NOT be remembered.
    line_dispatch_depth: usize,
    /// A [`ControlRegistry::cancel_running`] that arrived while `line_dispatch_depth > 0` and found
    /// nothing it could fire. Consumed by the next [`ControlRegistry::register_pending`], which then
    /// registers that statement already-cancelled; cleared unconditionally when the outermost line
    /// dispatch ends, so it can never leak into a statement the user types at a later prompt.
    latched_cancel: bool,
    /// Whether any [`ControlRegistry::cancel_running`] arrived while the current line was being
    /// dispatched, whether or not it found a statement to fire. A `:source`d script reads it to
    /// stop. Kept until [`ControlRegistry::clear_cancel_request`], so that a press during a change of
    /// database, between two dispatches, still stops the script.
    cancel_requested: bool,
}

/// Marks a line's dispatch as in progress for as long as it is alive, so a [`ControlRegistry::
/// cancel_running`] that lands between two of that line's statements is remembered rather than
/// dropped (see [`ControlRegistry::begin_line_dispatch`]).
///
/// RAII rather than paired calls because `dispatch_line` returns from roughly fifteen places, and a
/// missed `end` would leave the registry armed across the following prompt -- exactly the
/// behavior this must not have.
pub(crate) struct LineDispatchGuard {
    registry: ControlRegistry,
}

impl Drop for LineDispatchGuard {
    fn drop(&mut self) {
        // Deliberately NOT `.lock().unwrap()`, unlike every other method here. This runs during
        // unwinding as well as on the normal path, and a panic raised while already unwinding
        // aborts the process -- so a poisoned mutex must not be turned into an abort from a
        // destructor. A poisoned registry is already unusable; failing to decrement it changes
        // nothing that still matters.
        if let Ok(mut state) = self.registry.state.lock() {
            state.line_dispatch_depth = state.line_dispatch_depth.saturating_sub(1);
            if state.line_dispatch_depth == 0 {
                // The outermost line is done. Any press still latched here belongs to a line that
                // has no statements left to deliver it to, so it dies with the line rather than
                // reaching whatever the user types next.
                state.latched_cancel = false;
            }
        }
    }
}

/// The shell's control slot. `Clone` clones the `Arc`, so every holder shares one state -- that is what
/// lets the worker hold it across the thread boundary.
#[derive(Clone)]
pub(crate) struct ControlRegistry {
    state: Arc<Mutex<ControlState>>,
}

/// The exact panic message for a exhausted issuance counter. Hoisted to a `const` so the panic can be
/// raised by [`ControlRegistry::register_pending`] *outside* the registry guard while remaining
/// byte-identical to what callers have always seen.
const GENERATION_EXHAUSTED_PANIC: &str =
    "statement generation counter exhausted: refusing to reuse a generation id";

/// The next issuance-counter value, refusing to wrap -- `None` at the maximum. Deliberately not
/// `+= 1`: release builds disable overflow checks, so an unchecked increment would silently wrap and
/// eventually issue an id twice.
///
/// Returns `Option` rather than panicking itself (Phase 6 Slice 5, sub-slice 5e, Story 13): its only
/// production caller runs under the registry mutex, and Story 1's invariant forbids ANY panicking
/// operation there -- a panic under the guard would poison the mutex and take the whole registry down
/// with it. The caller now detects exhaustion non-panically, releases the guard, and only then panics
/// with [`GENERATION_EXHAUSTED_PANIC`].
fn next_generation(current: u64) -> Option<u64> {
    current.checked_add(1)
}

impl ControlRegistry {
    pub(crate) fn new() -> Self {
        Self {
            state: Arc::new(Mutex::new(ControlState {
                next: 0,
                active: None,
                shutting_down: false,
                line_dispatch_depth: 0,
                latched_cancel: false,
                cancel_requested: false,
            })),
        }
    }

    /// Transition the registry to `ShuttingDown`, making subsequent [`Self::cancel_running`] calls
    /// no-ops. Called by the shutdown paths before joining any remaining worker handle, so a SIGINT
    /// arriving during the final join is inert rather than attempting to cancel a worker whose
    /// outcome is already being consumed.
    pub(crate) fn begin_shutdown(&self) {
        self.state.lock().unwrap().shutting_down = true;
    }

    /// Mark a line's dispatch as in progress until the returned guard is dropped, so a
    /// [`Self::cancel_running`] arriving while this line has statements left to run is delivered to
    /// the next one instead of being silently dropped.
    ///
    /// **The window this closes.** One submitted line can carry several statements, and
    /// `dispatch_pending_statements` runs them one at a time, calling [`Self::clear`] for each
    /// before looping to [`Self::publish_pending`] for the next. Between those two the slot is
    /// EMPTY, and `cancel_running` on an empty slot fires nothing (pinned by
    /// `cancel_running_is_a_no_op_with_no_registered_statement`). A press landing there used to be
    /// lost outright, and the line's next statement then ran with no way to interrupt it -- for an
    /// expensive read, a long uninterruptible wait after the user had already asked for it to stop.
    /// The `Terminal` window (worker finished, shell has not cleared yet) had the same hole for the
    /// same reason. The window is only microseconds of straight-line CPU, but it is real, and a
    /// press is the one input a shell must never drop.
    ///
    /// **Why a latch rather than a wider change.** Consuming the latch makes the next statement's
    /// registration `TerminalCancelled` with its token already fired, which is byte-for-byte the
    /// state a press landing in the publish-to-spawn gap already produces (Story 4/7). So this
    /// reaches no new code path in either backend: the embedded worker's `begin_running` is
    /// rejected, its engine call trips its first cooperative check, and `claim_terminal` loses,
    /// routing the outcome to `CancellationWon`; the remote worker's
    /// [`Self::begin_running_with_replacement`] is rejected and it sends no request at all. What
    /// this does NOT change is whether a cancelled statement stops the REST of its line -- it does
    /// not today for a press that lands on a `Running` statement, and it still does not here. That
    /// is a separate question and deliberately left alone.
    ///
    /// **Why the scope is exactly one line's dispatch.** A press at an idle prompt must stay inert
    /// -- it must never pre-cancel whatever the user types next. `dispatch_line` is only on the
    /// stack once a line has already been read, and `readline` runs strictly outside it (an
    /// incomplete statement returns `LineOutcome::Continue` before the shell reads again), so
    /// arming for this guard's lifetime cannot span a prompt. The guard clears the latch when the
    /// outermost line ends, so even a press with no statement left to receive it dies with its own
    /// line.
    pub(crate) fn begin_line_dispatch(&self) -> LineDispatchGuard {
        let mut state = self.state.lock().unwrap();
        // `saturating_add`, not `+= 1`: an increment cannot panic under this guard (Story 1's
        // invariant), and the real bound is `MAX_SOURCE_DEPTH` anyway.
        state.line_dispatch_depth = state.line_dispatch_depth.saturating_add(1);
        drop(state);
        LineDispatchGuard {
            registry: self.clone(),
        }
    }

    /// Forget earlier presses: called for a line that did not come from a sourced file.
    pub(crate) fn clear_cancel_request(&self) {
        self.state.lock().unwrap().cancel_requested = false;
    }

    /// Whether a press arrived since the last [`Self::clear_cancel_request`].
    pub(crate) fn cancel_requested(&self) -> bool {
        self.state.lock().unwrap().cancel_requested
    }

    /// Test-only, read-only introspection: whether a press is currently latched for the line in
    /// progress. [`Self::cancel_running`]'s own return value deliberately does NOT report latching
    /// (it still means "a registered action was fired", so the tests that use it as evidence a slot
    /// was already `Pending` keep their proof), so this is how a test observes the latch directly.
    #[cfg(test)]
    pub(crate) fn has_latched_cancel(&self) -> bool {
        self.state.lock().unwrap().latched_cancel
    }

    /// Mint this statement's identity, register it as `Pending`, and hand back both it and a fresh,
    /// unfired token. Exactly one token is constructed per statement; the slot keeps a clone and the
    /// caller takes the other. `CancellationToken` is `Arc`-backed, so the two handles share one
    /// cancellation state -- that sharing is precisely what lets [`Self::cancel_running`] stop a
    /// statement whose only other handle is inside the worker thread. The registration replaces
    /// whatever the slot held without reading it first -- the shell is serial, so it is always empty
    /// here, and an unconditional write keeps the operation total.
    pub(crate) fn publish_pending(&self) -> (Generation, CancellationToken) {
        // Constructed before the lock is taken, so the allocation stays out of the critical section;
        // only the cheap `Arc` clone happens inside it.
        let cancel = CancellationToken::new();
        let action: Arc<dyn CancelAction> = Arc::new(LocalCancelAction(cancel.clone()));
        let generation = self.register_pending(action);
        (generation, cancel)
    }

    /// Register `cancel` as the new `Pending` slot, minting and returning its generation. Shared by
    /// [`Self::publish_pending`] (wraps a fresh local token) and the test-only
    /// `Self::publish_pending_with_action` (installs an arbitrary [`CancelAction`], proving
    /// [`Self::cancel_running`] dispatches through the trait rather than a hardcoded token type).
    fn register_pending(&self, cancel: Arc<dyn CancelAction>) -> Generation {
        // Same take-then-drop discipline as `clear` above, for the same reason: this assignment
        // overwrites whatever was registered, so a plain `state.active = Some(..)` would drop the OLD
        // `ActiveStatement` -- and potentially a `RemoteRequestOwner`'s socket -- under the guard.
        // `Option::replace` hands the old value back so it dies outside the critical section.
        let registered = {
            let mut state = self.state.lock().unwrap();
            // Exhaustion is detected NON-PANICALLY here and the panic is raised after the guard is
            // released: panicking under the registry mutex would poison it, which Story 1's invariant
            // forbids absolutely ("no panicking operation ... ever runs while the registry's mutex
            // guard is live"). On exhaustion nothing is written at all, so the existing registration
            // survives intact and the registry stays usable.
            match next_generation(state.next) {
                Some(next) => {
                    let issued = state.next;
                    state.next = next;
                    let generation = Generation(issued);
                    // Consume any press latched earlier in this same line's dispatch
                    // ([`Self::begin_line_dispatch`]). Registering straight into
                    // `TerminalCancelled` with the token fired below is exactly the state a press
                    // landing in the publish-to-spawn gap already produces, so no downstream path
                    // is new. Taken inside the `Some` arm only: on generation exhaustion nothing is
                    // registered, so the latch must survive for whoever registers next.
                    let born_cancelled = std::mem::take(&mut state.latched_cancel);
                    let phase = if born_cancelled {
                        Phase::TerminalCancelled
                    } else {
                        Phase::Pending
                    };
                    // Cloned under the guard, fired outside it -- the same discipline
                    // `cancel_running` uses, and for the same reason: a `CancelAction::cancel` may
                    // run engine wakers or issue a `shutdown(2)`, neither of which may happen while
                    // this mutex is held.
                    let fire = born_cancelled.then(|| Arc::clone(&cancel));
                    let displaced = state.active.replace(ActiveStatement {
                        generation,
                        phase,
                        cancel,
                    });
                    Some((generation, displaced, fire))
                }
                None => None,
            }
        };
        // The guard is released. The exhaustion panic, the destruction of any previous registration,
        // and the latched cancellation's own firing all happen out here, never inside the critical
        // section.
        let Some((generation, displaced, fire)) = registered else {
            panic!("{GENERATION_EXHAUSTED_PANIC}");
        };
        drop(displaced);
        if let Some(cancel) = fire {
            cancel.cancel();
        }
        generation
    }

    /// Test-only registration entry point that installs a caller-supplied [`CancelAction`] instead
    /// of a real local token, so a test can prove [`Self::cancel_running`] invokes whatever action is
    /// registered rather than assuming a concrete `CancellationToken`.
    #[cfg(test)]
    fn publish_pending_with_action(&self, action: Arc<dyn CancelAction>) -> Generation {
        self.register_pending(action)
    }

    /// Transition `generation` from `Pending` to `Running`, reporting whether it took effect. A
    /// superseded generation, an empty slot, an already-`Running` slot, a `Terminal` slot, or a
    /// `TerminalCancelled` slot is rejected: this returns `false` having written nothing.
    /// The `TerminalCancelled` case arises when a Ctrl-C arrived in the publish-to-spawn gap
    /// (Story 4) and already claimed the slot; the worker still runs to completion but `publish_terminal`
    /// will return `false`, signalling it lost.
    pub(crate) fn begin_running(&self, generation: Generation) -> bool {
        let mut state = self.state.lock().unwrap();
        match &mut state.active {
            Some(active) if active.generation == generation => match active.phase {
                Phase::Pending => {
                    active.phase = Phase::Running;
                    true
                }
                Phase::Running | Phase::Terminal | Phase::TerminalCancelled => false,
            },
            _ => false,
        }
    }

    /// Phase 6 Slice 5, sub-slice 5e, Story 1: like [`Self::begin_running`], but additionally
    /// REPLACES the registered generation's own cancellation action with `replacement`, in the SAME
    /// critical section as the `Pending -> Running` transition -- for a backend (a remote request
    /// worker, added by a later story) that cannot construct its own real abort handle until after
    /// `publish_pending` already ran, before a live `TcpStream` exists. Existing embedded workers are
    /// completely unaffected by this method's existence; they keep calling [`Self::begin_running`]
    /// exactly as before.
    ///
    /// On success, returns the DISPLACED action -- already outside the lock, since the whole point of
    /// this method is that dropping the displaced action (which for a real remote request owner,
    /// later, means closing a file descriptor) must never happen while the guard is held. The critical
    /// section only performs the phase check and an in-place `Arc` swap (`mem::replace`), never a
    /// drop; the caller's own drop of the returned `Ok`/`Err` value is what actually runs any
    /// destructor, always after this method has already returned and the guard has already been
    /// released. This is the load-bearing invariant this story's own plan document records verbatim
    /// for later stories to cite: no user code, no panicking operation, and no I/O -- including a
    /// displaced action's own `Drop` impl -- ever runs while the registry's mutex guard is live.
    ///
    /// On rejection (a stale, empty, already-`Running`, `Terminal`, or `TerminalCancelled`
    /// generation), `replacement` is handed back inside the `Err` so it is never silently dropped
    /// under a misleading "it was consumed" impression -- the caller decides what to do with an action
    /// that was never installed.
    ///
    pub(crate) fn begin_running_with_replacement(
        &self,
        generation: Generation,
        replacement: Arc<dyn CancelAction>,
    ) -> Result<Arc<dyn CancelAction>, Arc<dyn CancelAction>> {
        let mut state = self.state.lock().unwrap();
        match &mut state.active {
            Some(active) if active.generation == generation && active.phase == Phase::Pending => {
                active.phase = Phase::Running;
                let displaced = std::mem::replace(&mut active.cancel, replacement);
                drop(state);
                Ok(displaced)
            }
            _ => Err(replacement),
        }
    }

    /// Claim terminal state for `generation`, reporting whether the claim took effect. Called by the
    /// worker after computing its `WorkerOutcome` and before the thread exits. Transitions `Running →
    /// Terminal`; any other state (wrong generation, empty, already `Terminal`) returns `false`.
    ///
    /// A `false` return in story 7 will mean cancellation already claimed the slot first. For story
    /// 6 the return is always `true` from production paths; it is intentionally ignored.
    pub(crate) fn publish_terminal(&self, generation: Generation) -> bool {
        let mut state = self.state.lock().unwrap();
        match &mut state.active {
            Some(active) if active.generation == generation => match active.phase {
                Phase::Running => {
                    active.phase = Phase::Terminal;
                    true
                }
                _ => false,
            },
            _ => false,
        }
    }

    /// Unregister `generation` from either phase, reporting whether it took effect. A stale generation
    /// or an empty slot is rejected: this returns `false` having written nothing, so it can never
    /// unregister the statement that superseded the caller's.
    pub(crate) fn clear(&self, generation: Generation) -> bool {
        // Take-then-drop, NOT `state.active = None` (Phase 6 Slice 5, sub-slice 5e, Story 13): the
        // displaced `ActiveStatement` owns an `Arc<dyn CancelAction>`, and on the common remote path
        // this call holds its LAST strong reference -- so assigning `None` under the guard would run
        // a `RemoteRequestOwner`'s own drop, closing its cloned `TcpStream` with a `close(2)` syscall,
        // while the registry mutex is still held. Story 1's load-bearing invariant forbids exactly
        // that ("no I/O -- INCLUDING a displaced action's own `Drop` impl -- ever runs while the
        // registry's mutex guard is live ... a displaced `RemoteRequestOwner`'s `Drop` closing a file
        // descriptor must never run under this guard"). Story 1 honored it for the action-swap path;
        // this is the same discipline applied to the remaining two paths that lacked it.
        let displaced = {
            let mut state = self.state.lock().unwrap();
            // Evaluated into a `bool` before the take: a `match &state.active` arm would hold an
            // immutable borrow across the mutation.
            let matched = state
                .active
                .as_ref()
                .is_some_and(|active| active.generation == generation);
            if matched {
                state.active.take()
            } else {
                None
            }
        };
        // The guard is released. `displaced` -- and any last `Arc` inside it -- dies here.
        let matched = displaced.is_some();
        drop(displaced);
        matched
    }

    /// Claim terminal state for `generation` on behalf of a caller that already holds independent
    /// evidence its own result outranks a cancellation claim -- reporting whether the claim took
    /// effect. Unlike [`Self::publish_terminal`], this method also transitions `TerminalCancelled →
    /// Terminal`, overriding a prior cancellation claim whose token fired too late to matter.
    ///
    /// The registry itself never inspects or validates that evidence -- it trusts the caller
    /// completely, exactly as it always has. (Phase 6 Slice 4d Story 5) The first caller is the
    /// embedded worker's own durable-write/DDL arbitration: an ordinary write commit, or a committed
    /// `CREATE INDEX`/`DROP INDEX` registration, both computed and known-true *before* this call.
    /// (Phase 6 Slice 5, sub-slice 5e, Story 2) This method was generalized from an
    /// embedded-write-specific name (`publish_terminal_durable_write`) to this one, precisely because
    /// later stories in this same sub-slice (11, 12′) add further callers whose own independent
    /// evidence is a decoded remote server response -- including a successful **read**, which is
    /// never a "write" at all -- so a write-specific name would have misdescribed them.
    ///
    /// Transitions: `Running → Terminal` (same as `publish_terminal`) and
    /// `TerminalCancelled → Terminal` (the override). Any other state -- `Pending`, an already-
    /// `Terminal` slot, an empty slot, or a stale/superseded generation -- returns `false`.
    pub(crate) fn publish_terminal_authoritative(&self, generation: Generation) -> bool {
        let mut state = self.state.lock().unwrap();
        match &mut state.active {
            Some(active) if active.generation == generation => match active.phase {
                Phase::Running | Phase::TerminalCancelled => {
                    active.phase = Phase::Terminal;
                    true
                }
                _ => false,
            },
            _ => false,
        }
    }

    /// Fire the registered `Pending` or `Running` statement's token **and claim the terminal slot**,
    /// reporting whether a claim was made. The only operation that takes no [`Generation`]: the SIGINT
    /// handler has none to present, so the slot itself decides which statement a press can reach.
    ///
    /// An empty slot, a `Terminal` slot, or a `TerminalCancelled` slot fires nothing and returns
    /// `false`. `Terminal` (Story 6) means the worker published first; `TerminalCancelled` means a
    /// previous press already claimed the slot.
    ///
    /// In each of those three fire-nothing cases, if a line's dispatch is in progress
    /// ([`Self::begin_line_dispatch`]) the press is LATCHED for that line's next statement rather
    /// than dropped. The return value deliberately does not report that: `true` continues to mean
    /// strictly "a registered action was fired", which is what lets
    /// `dispatch_line_residual_publish_pending_precedes_record_dispatched_hook` use a `true` return
    /// as evidence the residual's `publish_pending` had already run. Tests observe the latch through
    /// `has_latched_cancel` instead.
    ///
    /// For `Pending` and `Running` slots: the phase is transitioned to `TerminalCancelled` **under
    /// the mutex** (before the lock is released) and the action's `Arc` is cloned in the same
    /// critical section. This single lock acquisition guarantees the transition and the clone are
    /// atomic: `publish_terminal` cannot race in and transition to `Terminal` between "phase read"
    /// and "phase written". The mutex serialises the two: whichever acquires the lock first wins, and
    /// the other is rejected.
    ///
    /// The action is fired **after** the mutex is released, and this is load-bearing for BOTH landed
    /// implementations. For [`LocalCancelAction`], [`CancelAction::cancel`] wakes engine wakers and
    /// invokes registered callbacks; running those under the shell's registry mutex would be a
    /// lock-ordering hazard (nothing registers such a callback today — the point is not to create the
    /// hazard). For sub-slice 5e's remote request owner it matters more concretely: its `cancel()`
    /// issues a real `shutdown(2)` syscall on a cloned socket, which must never run under this guard.
    ///
    /// Releasing the lock first means the selected statement may finish before `cancel()` lands.
    /// That is safe: this holds a clone of one specific statement's action, so it fires only that
    /// statement's — never a successor's — and firing an already-finished local token is inert. A
    /// `true` return means "a registered Pending/Running action was fired and TerminalCancelled was
    /// claimed," not that the engine returned typed cancellation.
    ///
    /// Both `Phase::Pending` and `Phase::Running` are reachable (Story 4). `dispatch_line` calls
    /// `publish_pending` before `spawn_execution_worker`, so a SIGINT in the publish-to-spawn gap
    /// finds a `Pending` slot and claims `TerminalCancelled` for it. `begin_running` is then rejected
    /// on the worker thread (the slot is no longer `Pending`), but the worker still runs — the token
    /// is already fired so the engine observes cancellation promptly and `publish_terminal` returns
    /// `false`, routing the worker's outcome to `CancellationWon`.
    pub(crate) fn cancel_running(&self) -> bool {
        let cancel = {
            let mut state = self.state.lock().unwrap();
            if state.shutting_down {
                // ShuttingDown (Story 9): the shell is joining its last worker before exiting.
                // A SIGINT here cannot cancel or detach; return false without firing any token.
                return false;
            }
            state.cancel_requested = true;
            let claimed = state.active.as_mut().and_then(|active| match active.phase {
                Phase::Terminal | Phase::TerminalCancelled => None,
                _ => {
                    // Claim terminal for cancellation before releasing the mutex, so publish_terminal
                    // cannot race into Terminal on the worker thread between here and cancel().
                    active.phase = Phase::TerminalCancelled;
                    Some(Arc::clone(&active.cancel))
                }
            });
            if claimed.is_none() && state.line_dispatch_depth > 0 {
                // Nothing here to fire -- an empty slot between two of this line's statements, or a
                // slot whose worker already published `Terminal`, or one a previous press already
                // claimed. The line still has statements to come, so remember the press and let
                // `register_pending` deliver it to the next one rather than dropping it. Outside a
                // line's dispatch (`depth == 0`, i.e. at a prompt) this is skipped and the press
                // stays inert, which is what keeps an idle Ctrl-C from pre-cancelling whatever the
                // user types next.
                state.latched_cancel = true;
            }
            claimed
        };
        match cancel {
            Some(cancel) => {
                cancel.cancel();
                true
            }
            None => false,
        }
    }

    /// Test-only, read-only introspection: whether the registry's own single active slot is
    /// currently empty. Compiled only under `#[cfg(test)]` -- adds no production API surface at all.
    /// Phase 6 Slice 5, sub-slice 5d, Story 16 (round-2 review finding): without this, a test-side
    /// `publish_pending()` call cannot distinguish "the previous statement's own generation was
    /// genuinely cleared" from "the previous registration was silently overwritten regardless,"
    /// since `register_pending` replaces `state.active` unconditionally either way.
    #[cfg(test)]
    pub(crate) fn is_idle(&self) -> bool {
        self.state.lock().unwrap().active.is_none()
    }

    /// Test-only, read-only introspection: whether the currently active slot's own registered
    /// action is identical (`Arc::ptr_eq`) to `candidate`. Phase 6 Slice 5, sub-slice 5e, Story 1:
    /// firing behavior alone cannot distinguish "the original action is still installed" from "some
    /// other action is installed" for an absorbing (`Terminal`/`TerminalCancelled`) slot, since
    /// nothing can ever fire again there regardless of which action occupies the field -- this gives
    /// a direct identity check that does not depend on firing at all.
    #[cfg(test)]
    pub(crate) fn active_action_is(&self, candidate: &Arc<dyn CancelAction>) -> bool {
        self.state
            .lock()
            .unwrap()
            .active
            .as_ref()
            .is_some_and(|active| Arc::ptr_eq(&active.cancel, candidate))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// P1: every publication issues a distinct generation and a token no other statement's
    /// cancellation can reach.
    #[test]
    fn publish_pending_issues_a_distinct_generation_and_an_independent_token_each_time() {
        let registry = ControlRegistry::new();

        let (first_generation, first_token) = registry.publish_pending();
        let (second_generation, second_token) = registry.publish_pending();

        assert_ne!(first_generation, second_generation);

        first_token.cancel();
        assert!(first_token.is_cancelled());
        assert!(
            !second_token.is_cancelled(),
            "one statement's cancellation must not reach another statement's token"
        );
    }

    /// P2, away from the boundary: the counter strictly increases.
    #[test]
    fn next_generation_advances_by_one() {
        assert_eq!(next_generation(0), Some(1));
        assert_eq!(next_generation(41), Some(42));
    }

    /// P2 at the boundary. `next_generation` no longer panics itself (Phase 6 Slice 5, sub-slice 5e,
    /// Story 13 moved the panic out to `register_pending`, outside the registry guard, so it cannot
    /// poison the mutex); it reports exhaustion as `None`. The panic itself -- with the identical
    /// message -- is now asserted at the registry level by
    /// `register_pending_exhaustion_panics_outside_the_guard_and_leaves_the_registry_usable`.
    #[test]
    fn next_generation_refuses_to_wrap_at_the_maximum() {
        assert_eq!(next_generation(u64::MAX), None);
    }

    /// P3: a superseded generation cannot transition, and its rejection leaves the generation that
    /// replaced it still `Pending` -- which is what proves the rejected call wrote nothing.
    #[test]
    fn begin_running_is_rejected_for_a_superseded_generation_and_leaves_the_new_one_pending() {
        let registry = ControlRegistry::new();

        let (superseded, _superseded_token) = registry.publish_pending();
        let (current, _current_token) = registry.publish_pending();

        assert!(!registry.begin_running(superseded));
        assert!(registry.begin_running(current));
    }

    /// P3's phase half, and the exact observation the worker-path test relies on.
    #[test]
    fn begin_running_takes_effect_only_once_for_one_generation() {
        let registry = ControlRegistry::new();

        let (generation, _token) = registry.publish_pending();

        assert!(registry.begin_running(generation));
        assert!(!registry.begin_running(generation));
    }

    /// P4: a stale clear is rejected and leaves the generation that replaced it registered.
    #[test]
    fn clear_is_rejected_for_a_superseded_generation_and_leaves_the_new_one_registered() {
        let registry = ControlRegistry::new();

        let (superseded, _superseded_token) = registry.publish_pending();
        let (current, _current_token) = registry.publish_pending();

        assert!(!registry.clear(superseded));
        assert!(registry.begin_running(current));
    }

    /// P4's effective half: a matching clear unregisters, leaving nothing for either operation.
    #[test]
    fn clear_unregisters_the_matching_generation() {
        let registry = ControlRegistry::new();

        let (generation, _token) = registry.publish_pending();

        assert!(registry.clear(generation));
        assert!(!registry.begin_running(generation));
        assert!(!registry.clear(generation));
    }

    /// Story 3, criterion B: a claim reaches the registered running statement's token and no other.
    /// The first generation is published and cleared without ever running, so both tokens are alive and
    /// unfired when the claim is made -- which is what makes "only the registered one fired" an
    /// observation rather than an assumption.
    #[test]
    fn cancel_running_fires_only_the_registered_running_token() {
        let registry = ControlRegistry::new();

        let (earlier, earlier_token) = registry.publish_pending();
        assert!(registry.clear(earlier));
        let (current, current_token) = registry.publish_pending();
        assert!(registry.begin_running(current));

        assert!(registry.cancel_running());

        assert!(current_token.is_cancelled());
        assert!(
            !earlier_token.is_cancelled(),
            "a claim must not reach a statement that is no longer registered"
        );
    }

    /// The gap this closes: with a line's dispatch in progress and the slot momentarily EMPTY (the
    /// state `dispatch_pending_statements` is in between `clear` for one statement and
    /// `publish_pending` for the next), a press must not be lost. It fires nothing -- so
    /// `cancel_running` still reports `false` -- but it is latched, and the line's next statement is
    /// then registered already-cancelled with its token fired, which is exactly the state a press
    /// landing in the publish-to-spawn gap produces.
    #[test]
    fn a_press_between_two_statements_of_one_line_is_latched_onto_the_next_statement() {
        let registry = ControlRegistry::new();
        let line = registry.begin_line_dispatch();

        // Statement 1 runs to completion and is cleared -- the slot is now empty, mid-line.
        let (first, first_token) = registry.publish_pending();
        assert!(registry.begin_running(first));
        assert!(registry.publish_terminal(first));
        assert!(registry.clear(first));

        assert!(
            !registry.cancel_running(),
            "an empty slot still fires nothing, so the return value must stay false"
        );
        assert!(
            !first_token.is_cancelled(),
            "a latched press must never reach the already-finished statement's token"
        );
        assert!(registry.has_latched_cancel());

        // Statement 2 of the same line is born cancelled.
        let (second, second_token) = registry.publish_pending();
        assert!(
            second_token.is_cancelled(),
            "the latched press must fire the next statement's token as it is registered"
        );
        assert!(
            !registry.has_latched_cancel(),
            "the latch is consumed by the statement it was delivered to"
        );
        assert!(
            !registry.begin_running(second),
            "begin_running must be rejected: the slot is already TerminalCancelled"
        );
        assert!(
            !registry.publish_terminal(second),
            "the worker's terminal claim must lose, routing its outcome to CancellationWon"
        );
        assert!(registry.clear(second));

        drop(line);
    }

    /// The other half of the same window: a press arriving while the slot is `Terminal` (the worker
    /// published, the shell has not cleared yet) also had nowhere to go. It is latched for the same
    /// reason and with the same effect.
    #[test]
    fn a_press_on_a_terminal_slot_mid_line_is_latched_rather_than_dropped() {
        let registry = ControlRegistry::new();
        let _line = registry.begin_line_dispatch();

        let (first, _first_token) = registry.publish_pending();
        assert!(registry.begin_running(first));
        assert!(registry.publish_terminal(first));

        assert!(!registry.cancel_running());
        assert!(registry.has_latched_cancel());

        assert!(registry.clear(first));
        let (_second, second_token) = registry.publish_pending();
        assert!(second_token.is_cancelled());
    }

    /// The property that keeps this from being a behavior regression: a press at an idle prompt --
    /// no line dispatch in progress -- must stay completely inert and must NOT pre-cancel whatever
    /// the user types next.
    #[test]
    fn a_press_with_no_line_dispatch_in_progress_never_reaches_a_later_statement() {
        let registry = ControlRegistry::new();

        assert!(!registry.cancel_running());
        assert!(
            !registry.has_latched_cancel(),
            "an idle press must not be remembered at all"
        );

        let (generation, token) = registry.publish_pending();
        assert!(
            !token.is_cancelled(),
            "a statement typed after an idle press must start uncancelled"
        );
        assert!(
            registry.begin_running(generation),
            "and must be able to run normally"
        );
        assert!(registry.clear(generation));
    }

    /// A latched press belongs to its own line. When the outermost dispatch ends with the press
    /// still undelivered (nothing left on that line to receive it), it dies with the line rather
    /// than surviving to the next prompt -- and `:source` recursion is why this is depth-counted:
    /// an inner `dispatch_line` returning must not disarm the outer one.
    #[test]
    fn a_latched_press_is_dropped_when_its_own_line_ends_and_survives_nested_dispatch() {
        let registry = ControlRegistry::new();

        let outer = registry.begin_line_dispatch();
        {
            // `:source` -> `source_file` -> `dispatch_line`: an inner guard over the same registry.
            let inner = registry.begin_line_dispatch();
            assert!(!registry.cancel_running());
            assert!(registry.has_latched_cancel());
            drop(inner);
        }
        assert!(
            registry.has_latched_cancel(),
            "an inner dispatch returning must not disarm the line still in progress around it"
        );

        drop(outer);
        assert!(
            !registry.has_latched_cancel(),
            "the outermost line ending must clear an undelivered press"
        );

        let (_generation, token) = registry.publish_pending();
        assert!(
            !token.is_cancelled(),
            "a statement dispatched after that line ended must start uncancelled"
        );
    }

    /// A press that genuinely fired something must not ALSO latch: one press cancels one statement,
    /// never that statement and its successor too.
    #[test]
    fn a_press_that_fired_a_running_statement_does_not_also_latch() {
        let registry = ControlRegistry::new();
        let _line = registry.begin_line_dispatch();

        let (generation, token) = registry.publish_pending();
        assert!(registry.begin_running(generation));
        assert!(registry.cancel_running());
        assert!(token.is_cancelled());
        assert!(
            !registry.has_latched_cancel(),
            "the press was consumed by the statement it cancelled"
        );

        assert!(registry.clear(generation));
        let (_next, next_token) = registry.publish_pending();
        assert!(
            !next_token.is_cancelled(),
            "one press must not cancel two statements"
        );
    }

    /// Shutdown still wins: `cancel_running` returns early once `begin_shutdown` ran, and must not
    /// latch either -- a press during the final worker join has nothing legitimate to cancel.
    #[test]
    fn a_press_while_shutting_down_neither_fires_nor_latches() {
        let registry = ControlRegistry::new();
        let _line = registry.begin_line_dispatch();
        registry.begin_shutdown();

        assert!(!registry.cancel_running());
        assert!(!registry.has_latched_cancel());
    }

    /// Story 3, criterion C: with nothing registered the handler's claim is inert.
    #[test]
    fn cancel_running_is_a_no_op_with_no_registered_statement() {
        let registry = ControlRegistry::new();

        assert!(!registry.cancel_running());
    }

    /// Story 4, criterion A (AC2): a press arriving between `publish_pending` and the worker's own
    /// `begin_running` now fires the Pending token. This test is the intentional flip of the boundary
    /// Story 3 pinned (the old test was named
    /// `cancel_running_is_rejected_while_the_statement_is_only_pending` and asserted the opposite).
    #[test]
    fn cancel_running_fires_for_a_pending_statement() {
        let registry = ControlRegistry::new();

        let (_pending, token) = registry.publish_pending();

        assert!(registry.cancel_running());
        assert!(token.is_cancelled());
    }

    /// Story 6 (AC4): once the worker publishes terminal state, `cancel_running` is inert — it returns
    /// `false` and does not fire the token. This ensures a Ctrl-C arriving after the worker has
    /// already computed its result cannot add a second effect.
    #[test]
    fn publish_terminal_transitions_running_to_terminal_and_cancel_running_is_inert() {
        let registry = ControlRegistry::new();

        let (generation, token) = registry.publish_pending();
        assert!(registry.begin_running(generation));

        // Worker publishes terminal (simulating the worker calling publish_terminal before exiting).
        assert!(
            registry.publish_terminal(generation),
            "publish_terminal must succeed for a Running generation"
        );

        // Concurrent Ctrl-C after terminal publication: must be inert.
        assert!(
            !registry.cancel_running(),
            "cancel_running must return false for a Terminal slot"
        );
        assert!(
            !token.is_cancelled(),
            "the token must not be fired: the Terminal phase makes cancel_running inert"
        );

        // Shell clears after join.
        assert!(registry.clear(generation));
    }

    /// Story 6: `publish_terminal` is idempotent-rejected for a wrong/cleared generation.
    #[test]
    fn publish_terminal_is_rejected_for_wrong_or_cleared_generation() {
        let registry = ControlRegistry::new();

        let (gen1, _) = registry.publish_pending();
        let (gen2, _) = registry.publish_pending(); // supersedes gen1

        // Wrong generation: gen1 is no longer registered.
        assert!(!registry.publish_terminal(gen1));

        // Correct but not yet Running: still Pending (begin_running not yet called).
        assert!(!registry.publish_terminal(gen2));

        // After Running transition: succeeds.
        assert!(registry.begin_running(gen2));
        assert!(registry.publish_terminal(gen2));

        // Already Terminal: second call is rejected.
        assert!(!registry.publish_terminal(gen2));
    }

    /// Story 7 (AC5), Running case: `cancel_running` claims `TerminalCancelled` and fires the token;
    /// a later `publish_terminal` call sees a non-Running phase and returns `false` — the cancellation
    /// winner is established at mutex-acquisition time, making the race deterministic.
    #[test]
    fn cancel_running_claims_terminal_cancelled_for_a_running_slot_and_publish_terminal_loses() {
        let registry = ControlRegistry::new();

        let (generation, token) = registry.publish_pending();
        assert!(registry.begin_running(generation));

        // SIGINT fires while slot is Running: claims TerminalCancelled, fires token.
        assert!(
            registry.cancel_running(),
            "cancel_running must return true for a Running slot"
        );
        assert!(
            token.is_cancelled(),
            "the token must be fired by cancel_running"
        );

        // Worker's publish_terminal arrives after cancellation claimed the slot: rejected.
        assert!(
            !registry.publish_terminal(generation),
            "publish_terminal must return false when TerminalCancelled is already claimed"
        );

        // Shell clears after join.
        assert!(registry.clear(generation));
    }

    /// Story 7 (AC5), Pending case: a Ctrl-C in the publish-to-spawn gap transitions the slot to
    /// `TerminalCancelled` before the worker ever calls `begin_running`. `begin_running` is then
    /// rejected (returns `false`), `publish_terminal` is also rejected, and `clear` still succeeds.
    #[test]
    fn cancel_running_claims_terminal_cancelled_for_a_pending_slot_and_begin_running_is_rejected() {
        let registry = ControlRegistry::new();

        let (generation, token) = registry.publish_pending();

        // SIGINT fires in the publish-to-spawn gap: slot is still Pending.
        assert!(
            registry.cancel_running(),
            "cancel_running must return true for a Pending slot"
        );
        assert!(
            token.is_cancelled(),
            "the token must be fired by cancel_running even for a Pending slot"
        );

        // Worker eventually calls begin_running: slot is TerminalCancelled, so rejected.
        assert!(
            !registry.begin_running(generation),
            "begin_running must return false once TerminalCancelled is claimed"
        );

        // publish_terminal is also rejected.
        assert!(
            !registry.publish_terminal(generation),
            "publish_terminal must return false for a TerminalCancelled slot"
        );

        // Shell can still clear after join.
        assert!(registry.clear(generation));
    }

    /// Phase 6 Slice 5, sub-slice 5e, Story 2: the complete phase/generation truth table for
    /// [`ControlRegistry::publish_terminal_authoritative`], covering every reachable phase for a
    /// matching generation plus a stale/superseded generation and an empty slot -- six rows total,
    /// each in its own isolated registry so one row's setup can never influence another's. This
    /// replaces the two narrower `publish_terminal_durable_write_*` tests it supersedes byte-for-byte
    /// (their `Running` and `TerminalCancelled` rows survive here unchanged in substance).
    #[test]
    fn publish_terminal_authoritative_truth_table_over_every_phase_and_generation_state() {
        // Row 1 -- Pending: rejected. The registry never allows an authoritative claim before the
        // worker has even reached Running, and rejection must not disturb the Pending registration.
        {
            let registry = ControlRegistry::new();
            let (generation, _token) = registry.publish_pending();

            assert!(
                !registry.publish_terminal_authoritative(generation),
                "a Pending generation must reject an authoritative claim"
            );
            // Not disturbed: the ordinary Pending -> Running transition still succeeds afterward.
            assert!(registry.begin_running(generation));
            assert!(registry.clear(generation));
        }

        // Row 2 -- Running: accepted, transitions to Terminal (absorbing: a second call is rejected).
        {
            let registry = ControlRegistry::new();
            let (generation, _token) = registry.publish_pending();
            assert!(registry.begin_running(generation));

            assert!(
                registry.publish_terminal_authoritative(generation),
                "a Running generation must accept an authoritative claim"
            );
            assert!(
                !registry.publish_terminal_authoritative(generation),
                "Terminal is absorbing: a second authoritative claim must be rejected"
            );
            assert!(registry.clear(generation));
        }

        // Row 3 -- Terminal: rejected. The worker already published first; an authoritative claim
        // arriving after that must find nothing left to claim.
        {
            let registry = ControlRegistry::new();
            let (generation, _token) = registry.publish_pending();
            assert!(registry.begin_running(generation));
            assert!(registry.publish_terminal(generation));

            assert!(
                !registry.publish_terminal_authoritative(generation),
                "an already-Terminal generation must reject an authoritative claim"
            );
            assert!(registry.clear(generation));
        }

        // Row 4 -- TerminalCancelled: ordinary publication still cannot override cancellation (the
        // division's own explicit demand), but the authoritative claim accepts, overriding the
        // cancellation (the override this method exists for). Absorbing afterward, exactly like
        // Row 2's Terminal outcome.
        {
            let registry = ControlRegistry::new();
            let (generation, token) = registry.publish_pending();
            assert!(registry.begin_running(generation));
            assert!(
                registry.cancel_running(),
                "cancel_running must claim TerminalCancelled for a Running slot"
            );
            assert!(token.is_cancelled(), "cancel_running must fire the token");

            assert!(
                !registry.publish_terminal(generation),
                "ordinary publish_terminal must still be rejected for a TerminalCancelled \
                 generation -- only the authoritative claim below may override cancellation"
            );

            assert!(
                registry.publish_terminal_authoritative(generation),
                "a TerminalCancelled generation must accept an authoritative claim (the override)"
            );
            assert!(
                !registry.cancel_running(),
                "cancel_running must be inert once the slot is Terminal"
            );
            assert!(
                !registry.publish_terminal_authoritative(generation),
                "Terminal is absorbing even after an override: a second claim must be rejected"
            );
            assert!(registry.clear(generation));
        }

        // Row 5 -- stale/superseded generation: rejected, and the successor that replaced it is
        // completely undisturbed.
        {
            let registry = ControlRegistry::new();
            let (stale, _stale_token) = registry.publish_pending();
            let (current, _current_token) = registry.publish_pending();

            assert!(
                !registry.publish_terminal_authoritative(stale),
                "a stale/superseded generation must reject an authoritative claim"
            );
            // Not disturbed: the current successor's own Pending -> Running -> Terminal path still
            // works exactly as if the stale call had never happened.
            assert!(registry.begin_running(current));
            assert!(registry.publish_terminal_authoritative(current));
            assert!(registry.clear(current));
        }

        // Row 6 -- empty slot: rejected, and the slot remains provably idle (not merely "some
        // generation was rejected" -- `is_idle` proves nothing was ever installed).
        {
            let registry = ControlRegistry::new();
            let (generation, _token) = registry.publish_pending();
            assert!(registry.clear(generation));

            assert!(
                !registry.publish_terminal_authoritative(generation),
                "an empty slot must reject an authoritative claim"
            );
            assert!(
                registry.is_idle(),
                "a rejected claim against an empty slot must not install anything"
            );
        }
    }

    /// Story 9 (AC7): once the registry is `ShuttingDown`, `cancel_running` is inert regardless of
    /// the slot state. Covers both the Running and Pending cases.
    #[test]
    fn begin_shutdown_makes_cancel_running_inert() {
        let registry = ControlRegistry::new();

        // Running slot case: begin_shutdown while a statement is Running.
        let (generation, token) = registry.publish_pending();
        assert!(registry.begin_running(generation));
        registry.begin_shutdown();

        // SIGINT during the final join: must be inert.
        assert!(
            !registry.cancel_running(),
            "cancel_running must return false after begin_shutdown (Running slot)"
        );
        assert!(
            !token.is_cancelled(),
            "the token must not be fired after begin_shutdown"
        );

        // clear still works (shutdown does not invalidate existing registrations).
        assert!(registry.clear(generation));

        // Empty slot case: begin_shutdown on a fresh registry is also inert.
        let registry2 = ControlRegistry::new();
        registry2.begin_shutdown();
        assert!(
            !registry2.cancel_running(),
            "cancel_running must return false after begin_shutdown (empty slot)"
        );

        // Pending slot case: begin_shutdown while a statement is Pending.
        let registry3 = ControlRegistry::new();
        let (generation3, token3) = registry3.publish_pending();
        registry3.begin_shutdown();
        assert!(
            !registry3.cancel_running(),
            "cancel_running must return false after begin_shutdown (Pending slot)"
        );
        assert!(
            !token3.is_cancelled(),
            "the Pending token must not be fired after begin_shutdown"
        );
        assert!(registry3.clear(generation3));
    }

    /// A cleared statement (empty slot) fires nothing. A superseded statement's own token is never
    /// reachable -- the slot holds the successor, not the superseded registration. With Story 4, if
    /// the successor is `Pending` it IS the current registration and IS fired.
    #[test]
    fn cancel_running_cannot_reach_a_cleared_or_superseded_token() {
        let registry = ControlRegistry::new();

        // Cleared: ran to completion, then unregistered -- slot is empty.
        let (finished, finished_token) = registry.publish_pending();
        assert!(registry.begin_running(finished));
        assert!(registry.clear(finished));
        assert!(!registry.cancel_running(), "empty slot must fire nothing");
        assert!(!finished_token.is_cancelled());

        // Superseded: a running statement replaced in the slot by a Pending successor. The superseded
        // token is not reachable; the Pending successor IS the current registration and is fired
        // (Story 4). `cancel_running` takes no generation -- the slot's own replacement is what
        // makes the superseded token unreachable.
        let (superseded, superseded_token) = registry.publish_pending();
        assert!(registry.begin_running(superseded));
        let (_successor, successor_token) = registry.publish_pending();

        assert!(
            registry.cancel_running(),
            "current Pending successor must be fired"
        );
        assert!(
            !superseded_token.is_cancelled(),
            "the superseded (no longer registered) token must not be reached"
        );
        assert!(
            successor_token.is_cancelled(),
            "the current Pending successor's token must be fired"
        );
    }

    /// Story 6 (AC5): a test-only [`CancelAction`] implementation, installed via
    /// `publish_pending_with_action`, is invoked by `cancel_running` exactly as a real local token
    /// would be -- proving the registry's phase-transition logic genuinely dispatches through the
    /// trait rather than assuming a concrete `CancellationToken`.
    struct RecordingCancelAction {
        fired: Arc<std::sync::atomic::AtomicBool>,
    }

    impl CancelAction for RecordingCancelAction {
        fn cancel(&self) {
            self.fired.store(true, std::sync::atomic::Ordering::SeqCst);
        }
    }

    #[test]
    fn cancel_running_invokes_the_registered_actions_own_cancel_not_a_hardcoded_token() {
        let registry = ControlRegistry::new();
        let fired = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let action: Arc<dyn CancelAction> = Arc::new(RecordingCancelAction {
            fired: Arc::clone(&fired),
        });
        let generation = registry.publish_pending_with_action(action);

        assert!(
            registry.cancel_running(),
            "cancel_running must claim TerminalCancelled for a Pending slot regardless of the \
             action's concrete type"
        );
        assert!(
            fired.load(std::sync::atomic::Ordering::SeqCst),
            "cancel_running must invoke the registered action's own cancel(), proving the registry \
             is erased over CancelAction rather than hardcoded to CancellationToken"
        );

        assert!(registry.clear(generation));
    }

    /// Phase 6 Slice 5, sub-slice 5e, Story 1: for a `Pending` generation, the swap transitions to
    /// `Running` and returns the ORIGINAL action, not the replacement. Firing the returned value must
    /// reach the original, not the replacement; a subsequent `cancel_running()` must then reach the
    /// installed replacement.
    #[test]
    fn begin_running_with_replacement_swaps_the_action_and_returns_the_displaced_one_for_a_pending_generation(
    ) {
        let registry = ControlRegistry::new();
        let original_fired = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let replacement_fired = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let original: Arc<dyn CancelAction> = Arc::new(RecordingCancelAction {
            fired: Arc::clone(&original_fired),
        });
        let replacement: Arc<dyn CancelAction> = Arc::new(RecordingCancelAction {
            fired: Arc::clone(&replacement_fired),
        });
        let generation = registry.publish_pending_with_action(original);

        let displaced = registry
            .begin_running_with_replacement(generation, replacement)
            .unwrap_or_else(|_| panic!("a Pending generation must accept the swap"));
        displaced.cancel();
        assert!(
            original_fired.load(std::sync::atomic::Ordering::SeqCst),
            "the returned value must be the ORIGINAL action, not the replacement"
        );
        assert!(
            !replacement_fired.load(std::sync::atomic::Ordering::SeqCst),
            "firing the displaced (original) action must not reach the replacement"
        );

        // The registry's own active action is now the replacement.
        assert!(registry.cancel_running());
        assert!(
            replacement_fired.load(std::sync::atomic::Ordering::SeqCst),
            "cancel_running, after the swap, must fire the REPLACEMENT action"
        );
    }

    /// Phase 6 Slice 5, sub-slice 5e, Story 1: every rejection path hands `replacement` back inside
    /// `Err` rather than silently dropping it, and leaves the registry's own state completely
    /// unchanged. This proves that directly, by `Arc` identity via
    /// [`ControlRegistry::active_action_is`], rather than indirectly through firing behavior:
    /// firing cannot distinguish "the original action is still installed" from "some other action is
    /// installed" for an absorbing (`Terminal`/`TerminalCancelled`) slot, since nothing can ever fire
    /// again there regardless of which action actually occupies the field. For the empty-slot case,
    /// the direct proof is [`ControlRegistry::is_idle`] instead, since there is no active action to
    /// compare against.
    #[test]
    fn begin_running_with_replacement_rejects_a_stale_or_non_pending_generation_and_leaves_the_original_action_installed(
    ) {
        let registry = ControlRegistry::new();
        let replacement: Arc<dyn CancelAction> = Arc::new(RecordingCancelAction {
            fired: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        });

        // Stale/superseded generation: the CURRENT successor's own original action must remain the
        // exact `Arc` installed -- never overwritten by the replacement offered to the superseded
        // generation.
        let (superseded, _superseded_token) = registry.publish_pending();
        let current_original: Arc<dyn CancelAction> = Arc::new(RecordingCancelAction {
            fired: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        });
        let current = registry.publish_pending_with_action(Arc::clone(&current_original));
        let returned =
            match registry.begin_running_with_replacement(superseded, Arc::clone(&replacement)) {
                Err(returned) => returned,
                Ok(_) => panic!("a stale generation must be rejected"),
            };
        assert!(
            Arc::ptr_eq(&returned, &replacement),
            "the exact same replacement instance must be handed back, not consumed"
        );
        assert!(
            registry.active_action_is(&current_original),
            "the CURRENT successor's own original action must remain installed, identity-checked"
        );
        assert!(registry.begin_running(current));
        assert!(registry.clear(current));

        // Empty slot: proven directly by `is_idle`, not merely by the returned `Err`/`Arc::ptr_eq`
        // shape, so a rejection that spuriously constructed a new registration would be caught.
        let (once_active, _once_token) = registry.publish_pending();
        assert!(registry.clear(once_active));
        let returned =
            match registry.begin_running_with_replacement(once_active, Arc::clone(&replacement)) {
                Err(returned) => returned,
                Ok(_) => panic!("an empty slot must be rejected"),
            };
        assert!(Arc::ptr_eq(&returned, &replacement));
        assert!(
            registry.is_idle(),
            "a rejected call against an empty slot must not install anything"
        );

        // Already-Running generation: the original action's identity must be preserved.
        let running_original: Arc<dyn CancelAction> = Arc::new(RecordingCancelAction {
            fired: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        });
        let running = registry.publish_pending_with_action(Arc::clone(&running_original));
        assert!(registry.begin_running(running));
        let returned =
            match registry.begin_running_with_replacement(running, Arc::clone(&replacement)) {
                Err(returned) => returned,
                Ok(_) => panic!("an already-Running generation must be rejected"),
            };
        assert!(Arc::ptr_eq(&returned, &replacement));
        assert!(
            registry.active_action_is(&running_original),
            "the Running generation's own original action must remain installed, identity-checked"
        );
        assert!(registry.publish_terminal(running));
        assert!(registry.clear(running));

        // Terminal generation: absorbing -- nothing can ever fire again, so identity is the only
        // available proof that the rejection did not overwrite the registered action.
        let terminal_original: Arc<dyn CancelAction> = Arc::new(RecordingCancelAction {
            fired: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        });
        let terminal = registry.publish_pending_with_action(Arc::clone(&terminal_original));
        assert!(registry.begin_running(terminal));
        assert!(registry.publish_terminal(terminal));
        let returned =
            match registry.begin_running_with_replacement(terminal, Arc::clone(&replacement)) {
                Err(returned) => returned,
                Ok(_) => panic!("a Terminal generation must be rejected"),
            };
        assert!(Arc::ptr_eq(&returned, &replacement));
        assert!(
            registry.active_action_is(&terminal_original),
            "a Terminal generation's own original action must remain installed, identity-checked"
        );
        assert!(registry.clear(terminal));

        // TerminalCancelled generation: same absorbing shape.
        let cancelled_original: Arc<dyn CancelAction> = Arc::new(RecordingCancelAction {
            fired: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        });
        let cancelled = registry.publish_pending_with_action(Arc::clone(&cancelled_original));
        assert!(registry.cancel_running());
        let returned =
            match registry.begin_running_with_replacement(cancelled, Arc::clone(&replacement)) {
                Err(returned) => returned,
                Ok(_) => panic!("a TerminalCancelled generation must be rejected"),
            };
        assert!(Arc::ptr_eq(&returned, &replacement));
        assert!(
            registry.active_action_is(&cancelled_original),
            "a TerminalCancelled generation's own original action must remain installed, \
             identity-checked"
        );
        assert!(registry.clear(cancelled));
    }

    /// Phase 6 Slice 5, sub-slice 5e, Story 1: the load-bearing invariant this story's plan document
    /// records for later stories to cite -- the displaced action is never dropped while the
    /// registry's own mutex guard is held. Proven via a `Drop` impl that calls back into the SAME
    /// registry (a read-only method, [`ControlRegistry::is_idle`], which only needs the mutex, not
    /// any specific state) -- if the guard were still held during drop, this call would deadlock on
    /// the very same `std::sync::Mutex`, and the test would hang rather than complete.
    #[test]
    fn begin_running_with_replacement_never_drops_the_displaced_action_while_the_registry_mutex_is_held(
    ) {
        struct ReentrantDropAction {
            registry: ControlRegistry,
        }
        impl CancelAction for ReentrantDropAction {
            fn cancel(&self) {}
        }
        impl Drop for ReentrantDropAction {
            fn drop(&mut self) {
                // Any call that needs the registry's own mutex proves it is not currently held by
                // the caller that is dropping this value -- `is_idle()` is the simplest such call.
                let _ = self.registry.is_idle();
            }
        }

        let registry = ControlRegistry::new();
        let original: Arc<dyn CancelAction> = Arc::new(ReentrantDropAction {
            registry: registry.clone(),
        });
        let generation = registry.publish_pending_with_action(original);

        let replacement: Arc<dyn CancelAction> = Arc::new(RecordingCancelAction {
            fired: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        });
        let displaced = registry
            .begin_running_with_replacement(generation, replacement)
            .unwrap_or_else(|_| panic!("a Pending generation must accept the swap"));
        // Dropping `displaced` here (outside any registry call) would hang if `is_idle()`'s own
        // mutex acquisition inside `Drop::drop` ever raced against a still-held guard from
        // `begin_running_with_replacement` itself -- it does not, because that method already
        // released its guard before returning.
        drop(displaced);
    }

    /// Phase 6 Slice 5, sub-slice 5e, Story 13: the same load-bearing invariant Story 1 proved for the
    /// action-SWAP path, now for `clear` -- which is where the last strong reference to a
    /// `RemoteRequestOwner` actually dies on the common remote path (the worker's own reference is gone
    /// by then), so a `close(2)` on its cloned socket would run under the registry guard if this were
    /// wrong. Same `ReentrantDropAction` technique and same failure mode as Story 1's test: the `Drop`
    /// impl calls back into a method needing the very same non-reentrant `std::sync::Mutex`, so a
    /// violation deadlocks and the test hangs rather than reporting a clean assertion failure.
    #[test]
    fn clear_never_drops_the_displaced_action_while_the_registry_mutex_is_held() {
        struct ReentrantDropAction {
            registry: ControlRegistry,
        }
        impl CancelAction for ReentrantDropAction {
            fn cancel(&self) {}
        }
        impl Drop for ReentrantDropAction {
            fn drop(&mut self) {
                let _ = self.registry.is_idle();
            }
        }

        let registry = ControlRegistry::new();
        let action: Arc<dyn CancelAction> = Arc::new(ReentrantDropAction {
            registry: registry.clone(),
        });
        let generation = registry.publish_pending_with_action(action);
        // The registry now holds the ONLY strong reference, so this `clear` is what destroys it.
        assert!(registry.clear(generation));
        assert!(registry.is_idle());
    }

    /// Phase 6 Slice 5, sub-slice 5e, Story 13: the exhaustion panic is raised OUTSIDE the registry
    /// guard, so it cannot poison the mutex. Drives the counter to `u64::MAX`, catches the panic, and
    /// then proves the registry is still fully usable -- every method below calls
    /// `self.state.lock().unwrap()`, which would itself panic on a poisoned mutex, so their simply
    /// succeeding is the proof. Also proves the failed call wrote NOTHING: the pre-existing
    /// registration is still there with its generation, phase, AND action all intact -- `!is_idle()`
    /// plus a matching `clear` alone would leave the phase and the action unverified, so the survivor
    /// is walked through its whole remaining lifecycle instead (round-3 review finding).
    ///
    /// Expect one panic message on stderr; that is the caught panic, not a failure. (nextest runs each
    /// test in its own process, so the catch cannot disturb any other test.)
    #[test]
    fn register_pending_exhaustion_panics_outside_the_guard_and_leaves_the_registry_usable() {
        let registry = ControlRegistry::new();
        let (existing, existing_token) = registry.publish_pending();
        // Drive the issuance counter to the boundary. `mod tests` is a child module, so it may reach
        // the private state directly -- no production accessor is added for this.
        registry.state.lock().unwrap().next = u64::MAX;

        let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            registry.publish_pending();
        }));
        let payload = panicked.expect_err("an exhausted counter must refuse to issue an id");
        let message = payload
            .downcast_ref::<String>()
            .map(String::as_str)
            .or_else(|| payload.downcast_ref::<&str>().copied())
            .unwrap_or("<non-string panic payload>");
        assert_eq!(
            message, GENERATION_EXHAUSTED_PANIC,
            "the exhaustion panic message must be unchanged by moving it outside the guard"
        );

        // Not poisoned: every call below locks the very same mutex the panic happened near, so their
        // simply returning is the proof. Together they also walk the surviving registration through its
        // whole remaining lifecycle, which is what pins down "the slot is UNCHANGED".
        assert!(
            !registry.is_idle(),
            "the pre-existing registration must survive an exhaustion panic -- the failed call must \
             write nothing at all"
        );
        assert!(
            !existing_token.is_cancelled(),
            "the exhaustion panic must not have fired the surviving statement's cancellation"
        );
        assert!(
            registry.begin_running(existing),
            "the survivor must still be the SAME generation in phase Pending -- `begin_running` \
             returns false for any other generation and for every non-Pending phase, so its \
             succeeding proves the phase was untouched too"
        );
        assert!(
            registry.cancel_running(),
            "the survivor's cancellation action must still be reachable after the panic"
        );
        assert!(
            existing_token.is_cancelled(),
            "and it must be the ORIGINAL action: the token cancelled is the one minted with \
             `existing`, so the slot's `cancel` was never replaced"
        );
        assert!(
            registry.clear(existing),
            "the survivor must still be clearable, so the registry is fully usable after the panic"
        );
        assert!(registry.is_idle());
    }

    /// Phase 6 Slice 5, sub-slice 5e, Story 13: the third and last path that mutates `state.active`.
    /// `publish_pending`/`register_pending` overwrites whatever was registered, so without
    /// take-then-drop it would destroy the previous registration -- and potentially a
    /// `RemoteRequestOwner`'s socket -- under the guard. Reachable in production whenever a statement's
    /// generation was never cleared before the next one is published.
    #[test]
    fn register_pending_never_drops_an_overwritten_action_while_the_registry_mutex_is_held() {
        struct ReentrantDropAction {
            registry: ControlRegistry,
        }
        impl CancelAction for ReentrantDropAction {
            fn cancel(&self) {}
        }
        impl Drop for ReentrantDropAction {
            fn drop(&mut self) {
                let _ = self.registry.is_idle();
            }
        }

        let registry = ControlRegistry::new();
        let first: Arc<dyn CancelAction> = Arc::new(ReentrantDropAction {
            registry: registry.clone(),
        });
        let _first_generation = registry.publish_pending_with_action(first);
        // Deliberately NOT cleared: this second registration overwrites the first, and the registry
        // holds its only strong reference, so this call is what destroys it.
        let second = registry.publish_pending();
        assert!(registry.clear(second.0));
    }

    /// Phase 6 Slice 5, sub-slice 5e, Story 1 (the one-terminal-winner prerequisite for AC6/AC7): two
    /// real OS threads race `cancel_running()` against each other for the SAME Pending generation.
    /// The registry's own mutex already serializes the phase check deterministically; this test
    /// proves that guarantee holds under genuine concurrent contention (not just sequential reasoning
    /// about the code), and that exactly one action invocation and one `true` result occur, never
    /// both.
    #[test]
    fn concurrent_double_claim_for_one_generation_has_exactly_one_winner() {
        let registry = ControlRegistry::new();
        let fire_count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        struct CountingCancelAction {
            count: Arc<std::sync::atomic::AtomicUsize>,
        }
        impl CancelAction for CountingCancelAction {
            fn cancel(&self) {
                self.count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            }
        }
        let action: Arc<dyn CancelAction> = Arc::new(CountingCancelAction {
            count: Arc::clone(&fire_count),
        });
        let _generation = registry.publish_pending_with_action(action);

        let barrier = Arc::new(std::sync::Barrier::new(2));
        let registry_a = registry.clone();
        let barrier_a = Arc::clone(&barrier);
        let handle_a = std::thread::spawn(move || {
            barrier_a.wait();
            registry_a.cancel_running()
        });
        let registry_b = registry.clone();
        let barrier_b = Arc::clone(&barrier);
        let handle_b = std::thread::spawn(move || {
            barrier_b.wait();
            registry_b.cancel_running()
        });
        let result_a = handle_a.join().expect("thread a must not panic");
        let result_b = handle_b.join().expect("thread b must not panic");

        // Threads may race in either order, so only the exclusive-or shape is asserted, not which
        // specific thread won.
        assert!(
            result_a != result_b,
            "exactly one of the two concurrent cancel_running() calls must return true, never both \
             and never neither (got a={result_a}, b={result_b})"
        );
        assert_eq!(
            fire_count.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "the registered action's own cancel() must fire exactly once total, proving the loser \
             observably did nothing"
        );
        assert!(
            !registry.cancel_running(),
            "a third call after the slot is already TerminalCancelled must also find nothing to fire"
        );
    }

    /// Phase 6 Slice 5, sub-slice 5e, Story 1's own division text: "Registry-only tests use a mock
    /// action to race cancellation against replacement. They prove either the old Pending action
    /// fires or the replacement becomes the sole target, never both... callbacks... run outside the
    /// registry mutex." Two real OS threads race `cancel_running()` against
    /// `begin_running_with_replacement()` for the SAME Pending generation, synchronized to start
    /// together via a `Barrier`. The registry's mutex serializes them, so exactly one of two outcomes
    /// occurs:
    ///   (a) cancellation wins the lock first: the ORIGINAL action fires, the swap is rejected
    ///       (`Err`, replacement never installed or invoked).
    ///   (b) the swap wins the lock first: the REPLACEMENT is installed and `cancel_running` --
    ///       running second, now finding a `Running` slot -- fires that installed replacement; the
    ///       displaced original is returned to the caller but never fired by the registry itself.
    /// Both outcomes make `cancel_running()` return `true`, so this test disambiguates by checking
    /// which action's own recording flag actually flipped, not by that shared boolean. Each action's
    /// `cancel()` is also REENTRANT (like the dedicated `ReentrantDropAction` probe above, but firing
    /// from `cancel()` instead of `Drop::drop()`): it calls back into `registry.is_idle()`, which
    /// takes the same mutex -- proving, specifically in this racing scenario and not just the
    /// sequential swap-then-drop scenario the dedicated test above covers, that whichever action
    /// fires does so with the guard already released. A regression that fired under the guard would
    /// hang this test rather than let it complete.
    #[test]
    fn cancel_running_racing_begin_running_with_replacement_has_exactly_one_consistent_outcome() {
        struct ReentrantRecordingCancelAction {
            fired: Arc<std::sync::atomic::AtomicBool>,
            registry: ControlRegistry,
        }
        impl CancelAction for ReentrantRecordingCancelAction {
            fn cancel(&self) {
                self.fired.store(true, std::sync::atomic::Ordering::SeqCst);
                // Deadlocks (hangs the test) if this ever runs while the registry's own mutex guard
                // is still held by the caller invoking `cancel()`.
                let _ = self.registry.is_idle();
            }
        }

        let registry = ControlRegistry::new();
        let original_fired = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let replacement_fired = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let original: Arc<dyn CancelAction> = Arc::new(ReentrantRecordingCancelAction {
            fired: Arc::clone(&original_fired),
            registry: registry.clone(),
        });
        let replacement: Arc<dyn CancelAction> = Arc::new(ReentrantRecordingCancelAction {
            fired: Arc::clone(&replacement_fired),
            registry: registry.clone(),
        });
        let generation = registry.publish_pending_with_action(original);

        let barrier = Arc::new(std::sync::Barrier::new(2));

        let registry_a = registry.clone();
        let barrier_a = Arc::clone(&barrier);
        let handle_a = std::thread::spawn(move || {
            barrier_a.wait();
            registry_a.cancel_running()
        });

        let registry_b = registry.clone();
        let barrier_b = Arc::clone(&barrier);
        let handle_b = std::thread::spawn(move || {
            barrier_b.wait();
            registry_b.begin_running_with_replacement(generation, replacement)
        });

        let cancel_result = handle_a.join().expect("thread a must not panic");
        let swap_result = handle_b.join().expect("thread b must not panic");

        assert!(
            cancel_result,
            "cancel_running must succeed in either race outcome: the slot is Pending or Running \
             throughout, never empty or already terminal"
        );

        let original_fired_now = original_fired.load(std::sync::atomic::Ordering::SeqCst);
        let replacement_fired_now = replacement_fired.load(std::sync::atomic::Ordering::SeqCst);
        assert!(
            original_fired_now != replacement_fired_now,
            "exactly one of the original or replacement action must fire, never both and never \
             neither (original={original_fired_now}, replacement={replacement_fired_now})"
        );

        match swap_result {
            Err(_) => assert!(
                original_fired_now,
                "if the swap was rejected, cancellation must have won the lock first and fired the \
                 still-installed original"
            ),
            Ok(displaced) => {
                assert!(
                    replacement_fired_now,
                    "if the swap succeeded, cancel_running (necessarily running second, against a \
                     now-Running slot) must have fired the newly installed replacement"
                );
                assert!(
                    !original_fired_now,
                    "the displaced original must not have been fired by the registry itself"
                );
                // Dropping the displaced value outside any registry call must not hang: proves the
                // guard was already released before `begin_running_with_replacement` returned, the
                // same invariant the dedicated reentrant-drop test above proves deterministically.
                drop(displaced);
            }
        }
        assert!(registry.clear(generation));
    }
}
