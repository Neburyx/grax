//! Bounded query-handle generation and active/retained lifecycle state for S3a-b.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};
use std::time::{Duration, Instant};

use grax_core::{CancellationToken, ErrorCode};
use grax_wire::{WireQueryHandle, WireTerminalReason};
use tokio::sync::Notify;

use crate::config::NormalizedQueryDeadline;
use crate::ServerConfig;

const HANDLE_BYTES: usize = 16;
const HANDLE_GENERATION_ATTEMPTS: usize = 8;
/// How much longer than the longest possible query deadline a finished query's handle is remembered,
/// so a client resending a request whose response it never saw is refused rather than run again.
const RETENTION_MARGIN: Duration = Duration::from_secs(60);
/// The shortest deadline the retention is computed from. A client waits by the deadline it asked
/// for, not the one the server cut it to, so a server configured with 60 s would otherwise forget a
/// handle after 120 s while the page still waits up to 305 s before resending.
const MIN_CLIENT_WAIT: Duration = Duration::from_secs(300);
const INVALID_REGISTRY_CAPACITY: &str = "query registry capacity overflow";

fn terminal_retention(max_query_deadline: Duration) -> Duration {
    max_query_deadline
        .max(MIN_CLIENT_WAIT)
        .saturating_add(RETENTION_MARGIN)
}

type FillRandom = dyn Fn(&mut [u8; HANDLE_BYTES]) -> Result<(), ()> + Send + Sync;

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub(crate) struct QueryHandle(WireQueryHandle);

impl QueryHandle {
    pub(crate) fn from_wire(handle: WireQueryHandle) -> Self {
        Self(handle)
    }

    #[allow(dead_code)]
    pub(crate) fn as_wire(&self) -> &WireQueryHandle {
        &self.0
    }

    #[cfg(test)]
    fn as_str(&self) -> &str {
        self.0.as_str()
    }

    fn into_wire(self) -> WireQueryHandle {
        self.0
    }
}

#[derive(Clone)]
pub(crate) struct QueryHandleSource {
    fill_random: Arc<FillRandom>,
}

impl QueryHandleSource {
    fn system() -> Self {
        Self {
            fill_random: Arc::new(|bytes| getrandom::getrandom(bytes).map_err(|_| ())),
        }
    }

    #[cfg(test)]
    fn injected<F>(fill_random: F) -> Self
    where
        F: Fn(&mut [u8; HANDLE_BYTES]) -> Result<(), ()> + Send + Sync + 'static,
    {
        Self {
            fill_random: Arc::new(fill_random),
        }
    }

    fn generate_with<T, F>(&self, mut try_candidate: F) -> Result<T, QueryRegistryError>
    where
        F: FnMut(QueryHandle) -> Result<T, QueryRegistryError>,
    {
        for _ in 0..HANDLE_GENERATION_ATTEMPTS {
            let mut bytes = [0; HANDLE_BYTES];
            (self.fill_random)(&mut bytes).map_err(|()| QueryRegistryError::EntropyUnavailable)?;
            let handle = QueryHandle::from_wire(WireQueryHandle::from_bytes(bytes));
            match try_candidate(handle) {
                Err(QueryRegistryError::Collision) => {}
                result => return result,
            }
        }
        Err(QueryRegistryError::GenerationAttemptsExhausted)
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub(crate) struct QueryOwner(u64);

impl QueryOwner {
    pub(crate) const LOOPBACK_ANONYMOUS: Self = Self(0);

    #[cfg(test)]
    pub(crate) const fn for_test(value: u64) -> Self {
        Self(value)
    }
}

#[derive(Clone)]
pub(crate) struct QueryRegistration {
    lease: Arc<QueryRegistrationLease>,
}

struct QueryRegistrationLease {
    registry: Weak<RegistryInner>,
    handle: WireQueryHandle,
    generation: u64,
    terminal: QueryTerminalAuthority,
}

impl QueryRegistration {
    pub(crate) fn retire(&self) -> RetireQueryResult {
        let Some(inner) = self.lease.registry.upgrade() else {
            return RetireQueryResult::Stale;
        };
        QueryRegistry { inner }.retire_identity(&self.lease.handle, self.lease.generation)
    }

    /// Record that this query's job is about to be offered to the writer queue, so from here on it
    /// may have written and its handle is kept longer when the retained tier is full. Without this
    /// call it is known not to have written. Call it before the job can start, never after.
    pub(crate) fn mark_may_have_written(&self) {
        self.lease.terminal.set_may_have_written(true);
    }

    /// Take the mark back. Only for a job the writer queue refused and handed back, which can
    /// never run.
    pub(crate) fn mark_job_refused(&self) {
        self.lease.terminal.set_may_have_written(false);
    }

    /// Claim this query's one terminal. See [`QueryTerminalAuthority`] for the claim-before-signal
    /// contract every claiming producer must obey.
    pub(crate) fn claim_terminal(&self, outcome: QueryTerminalOutcome) -> QueryTerminalClaimResult {
        self.lease.terminal.claim(outcome)
    }

    /// Claim a control-originated cause; `None` once terminal control is closed at the caller's
    /// uncancellable boundary (Stories 8-9).
    pub(crate) fn claim_cause(
        &self,
        outcome: QueryTerminalOutcome,
    ) -> Option<QueryTerminalClaimResult> {
        self.lease.terminal.claim_cause(outcome)
    }

    pub(crate) fn claim_cause_and_cancel(
        &self,
        outcome: QueryTerminalOutcome,
        cancellation: &CancellationToken,
    ) -> Option<QueryTerminalClaimResult> {
        self.lease
            .terminal
            .claim_cause_and_cancel(outcome, cancellation)
    }

    /// Close terminal control at this path's last controllable boundary (Stories 8-9). `Err(winner)`
    /// means a cause already won, so the caller must abort before crossing it.
    pub(crate) fn close_control(&self) -> Result<(), QueryTerminalOutcome> {
        self.lease.terminal.close_control()
    }

    /// Reopen terminal control for work that did not cross the boundary and will be run again.
    pub(crate) fn reopen_control(&self, cancellation: &CancellationToken) {
        self.lease.terminal.reopen_control(cancellation);
    }

    pub(crate) fn has_signal_cause_winner(&self) -> bool {
        matches!(
            self.lease.terminal.winner(),
            Some(QueryTerminalOutcome::Reason(
                WireTerminalReason::Cancelled
                    | WireTerminalReason::Disconnect
                    | WireTerminalReason::AdministrativeTermination
            ))
        )
    }

    pub(crate) async fn wait_for_signal_cause(&self) {
        loop {
            if self.has_signal_cause_winner() {
                return;
            }
            self.lease.terminal.cause_claimed.notified().await;
        }
    }

    /// Mark this query as having genuinely entered the read/write admission pipeline, snapshotting
    /// its already-computed deadline policy in the same call (S3a-c Story 15). Called exactly once,
    /// from `ExecutionService::execute_query_controlled`, immediately after registration+handoff
    /// succeeds.
    pub(crate) fn mark_admitted(&self, effective_deadline: Option<NormalizedQueryDeadline>) {
        self.lease.terminal.mark_admitted(effective_deadline);
    }

    /// Whether [`QueryRegistration::mark_admitted`] was ever called for this query — the sole
    /// reliable signal distinguishing an admitted-then-failed terminal (eligible for
    /// `WireTerminalEnvelope` projection) from a pre-admission failure (S3a-c Story 15).
    pub(crate) fn was_admitted(&self) -> bool {
        self.lease.terminal.was_admitted()
    }

    /// This query's deadline policy, snapshotted at admission (`None` before admission or for a
    /// query with no deadline policy attached).
    pub(crate) fn effective_deadline(&self) -> Option<NormalizedQueryDeadline> {
        self.lease.terminal.effective_deadline()
    }

    /// This query's winning terminal outcome, if any has been claimed yet (S3a-c Story 15's
    /// production consumer; promoted from a prior `#[cfg(test)]`-only accessor).
    pub(crate) fn terminal_outcome(&self) -> Option<QueryTerminalOutcome> {
        self.lease.terminal.winner()
    }

    #[cfg(test)]
    pub(crate) fn handle(&self) -> QueryHandle {
        QueryHandle::from_wire(self.lease.handle.clone())
    }

    #[cfg(test)]
    fn generation(&self) -> u64 {
        self.lease.generation
    }
}

impl std::fmt::Debug for QueryRegistration {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("QueryRegistration")
            .field("handle", &self.lease.handle)
            .field("generation", &self.lease.generation)
            .finish()
    }
}

impl PartialEq for QueryRegistration {
    fn eq(&self, other: &Self) -> bool {
        self.lease.handle == other.lease.handle && self.lease.generation == other.lease.generation
    }
}

impl Eq for QueryRegistration {}

impl Drop for QueryRegistrationLease {
    fn drop(&mut self) {
        if let Some(inner) = self.registry.upgrade() {
            QueryRegistry { inner }.retire_identity(&self.handle, self.generation);
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum QueryRegistryError {
    EntropyUnavailable,
    GenerationAttemptsExhausted,
    GenerationExhausted,
    Capacity,
    Collision,
    #[allow(dead_code)]
    NotControllable,
}

impl QueryRegistryError {
    pub(crate) const fn code(self) -> ErrorCode {
        match self {
            Self::EntropyUnavailable
            | Self::GenerationAttemptsExhausted
            | Self::GenerationExhausted => ErrorCode::ResourceLimit,
            Self::Capacity => ErrorCode::Busy,
            Self::Collision | Self::NotControllable => ErrorCode::InvalidArgument,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[allow(dead_code)]
pub(crate) enum CancelQueryResult {
    Requested,
    AlreadyRequested,
}

/// The one truthful terminal a query resolves to. `Clean` and `Error` are the two outcome CLASSES a
/// production execution path can publish. `Reason` carries one of F16's five causes without widening
/// the error code space.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum QueryTerminalOutcome {
    Clean,
    Error(ErrorCode),
    Reason(WireTerminalReason),
}

impl QueryTerminalOutcome {
    pub(crate) const fn disconnect() -> Self {
        Self::Reason(WireTerminalReason::Disconnect)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum QueryTerminalClaimResult {
    Won,
    Lost(QueryTerminalOutcome),
}

/// The single-winner arbiter for one registered query (AC10). The first claim wins permanently; every
/// later claim observes that immutable winner and publishes nothing of its own.
///
/// **Claim-before-signal contract.** A producer that both claims a terminal and signals other actors
/// (cancelling a token, closing a channel, waking a waiter) MUST claim first and signal only on `Won`.
/// Signalling first would let the woken actor publish its own terminal ahead of the cause that woke
/// it, so the recorded winner would not be the true cause. Story 10 onward relies on this ordering.
///
/// **Control closure (Stories 8-9).** [`QueryTerminalAuthority::close_control`] is the general
/// last-controllable-boundary primitive: it makes "no cause has won" and "no cause can now win" true
/// in the same atomic step. Each writer path calls it at its OWN last controllable instant — a plain
/// write at commit entry (Story 8), a dispatch job immediately before entering the opaque engine
/// (Story 9) — and an `Err` return means a cause already won, so that path must abort rather than
/// cross the boundary. Closure bars CAUSES only: the proceeding path's own publisher must still
/// record its true `Clean`/`Error` outcome through [`QueryTerminalAuthority::claim`].
///
/// A shared commit that is refused before it is entered runs its other members again, so it
/// reopens their control. The first cause that arrived while control was closed is kept and wins
/// at that moment.
#[derive(Clone)]
struct QueryTerminalAuthority {
    state: Arc<Mutex<QueryTerminalState>>,
    cause_claimed: Arc<Notify>,
}

struct QueryTerminalState {
    winner: Option<QueryTerminalOutcome>,
    control_closed: bool,
    /// The first cause that arrived while control was closed, kept in case control is reopened.
    refused_cause: Option<QueryTerminalOutcome>,
    /// Set once, monotonically `false` -> `true`, at the single point this query's registration and
    /// handoff succeeded (`ExecutionService::execute_query_controlled`). Distinguishes an
    /// admitted-then-failed terminal (eligible for `WireTerminalEnvelope` projection, S3a-c Story 15)
    /// from a pre-admission failure (parse/registration/mode-mismatch), which cannot be told apart
    /// from an error code alone — e.g. `ServerWriteError::WriteQueueFull` (post-registration) and an
    /// `AdmissionClosed`-class registration failure (pre-registration) both surface through the same
    /// outer `ServerQueryError::Write` wrapper.
    admitted: bool,
    /// Set just before the query's job is offered to the writer queue, and kept unless the queue
    /// refuses it.
    may_have_written: bool,
    /// The query's already-computed deadline policy, snapshotted at the same admission instant as
    /// `admitted` (S3a-c Story 15's first production reader of `NormalizedQueryDeadline`).
    effective_deadline: Option<NormalizedQueryDeadline>,
}

impl QueryTerminalAuthority {
    fn new() -> Self {
        Self {
            state: Arc::new(Mutex::new(QueryTerminalState {
                winner: None,
                control_closed: false,
                refused_cause: None,
                admitted: false,
                may_have_written: false,
                effective_deadline: None,
            })),
            cause_claimed: Arc::new(Notify::new()),
        }
    }

    fn claim(&self, outcome: QueryTerminalOutcome) -> QueryTerminalClaimResult {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        match state.winner {
            Some(existing) => QueryTerminalClaimResult::Lost(existing),
            None => {
                state.winner = Some(outcome);
                QueryTerminalClaimResult::Won
            }
        }
    }

    /// Claim a control-originated CAUSE. `None` means terminal control is closed: past the caller's
    /// uncancellable boundary the real outcome — not the cause — is the truth, and there is no winner
    /// yet to report, so reporting a `Lost` value would be a fabrication.
    fn claim_cause(&self, outcome: QueryTerminalOutcome) -> Option<QueryTerminalClaimResult> {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        if state.control_closed {
            state.refused_cause.get_or_insert(outcome);
            return None;
        }
        match state.winner {
            Some(existing) => Some(QueryTerminalClaimResult::Lost(existing)),
            None => {
                state.winner = Some(outcome);
                // A dispatch publisher must claim this same mutex before it can send a precomputed
                // result. Wake its competing waiter before releasing the mutex, so a cause winner
                // cannot be briefly invisible while that publisher sends stale success.
                self.cause_claimed.notify_one();
                Some(QueryTerminalClaimResult::Won)
            }
        }
    }

    fn claim_cause_and_cancel(
        &self,
        outcome: QueryTerminalOutcome,
        cancellation: &CancellationToken,
    ) -> Option<QueryTerminalClaimResult> {
        let result = self.claim_cause(outcome);
        if matches!(result, Some(QueryTerminalClaimResult::Won)) {
            cancellation.cancel();
        }
        result
    }

    /// Close terminal control at the caller's own last controllable boundary — commit entry for a
    /// plain write (Story 8), pre-engine entry for a dispatch job (Story 9). `Err(winner)` means a
    /// cause already won, so the caller MUST abort before crossing it; control stays open, because
    /// the work is not proceeding and the existing winner remains the truth.
    fn close_control(&self) -> Result<(), QueryTerminalOutcome> {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(existing) = state.winner {
            return Err(existing);
        }
        state.control_closed = true;
        Ok(())
    }

    /// Undo [`Self::close_control`] for work that was stopped before it crossed the boundary and
    /// will be run again. A cause that arrived in between wins now and cancels the work.
    fn reopen_control(&self, cancellation: &CancellationToken) {
        let won = {
            let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            state.control_closed = false;
            let cause = state
                .refused_cause
                .take()
                .filter(|_| state.winner.is_none());
            if cause.is_some() {
                state.winner = cause;
                self.cause_claimed.notify_one();
            }
            cause.is_some()
        };
        // Outside the lock: cancelling runs the token's callbacks.
        if won {
            cancellation.cancel();
        }
    }

    fn winner(&self) -> Option<QueryTerminalOutcome> {
        self.state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .winner
    }

    fn mark_admitted(&self, effective_deadline: Option<NormalizedQueryDeadline>) {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        state.admitted = true;
        state.effective_deadline = effective_deadline;
    }

    fn set_may_have_written(&self, value: bool) {
        self.state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .may_have_written = value;
    }

    fn may_have_written(&self) -> bool {
        self.state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .may_have_written
    }

    fn was_admitted(&self) -> bool {
        self.state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .admitted
    }

    fn effective_deadline(&self) -> Option<NormalizedQueryDeadline> {
        self.state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .effective_deadline
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum RetireQueryResult {
    Retired,
    Stale,
}

trait RegistryClock: Send + Sync {
    fn now(&self) -> Instant;
}

struct SystemClock;

impl RegistryClock for SystemClock {
    fn now(&self) -> Instant {
        let now = Instant::now();
        #[cfg(test)]
        let now = now + SYSTEM_CLOCK_SKEW.get();
        now
    }
}

#[cfg(test)]
thread_local! {
    static SYSTEM_CLOCK_SKEW: std::cell::Cell<Duration> = const { std::cell::Cell::new(Duration::ZERO) };
}

/// Move the system clock forward, as seen by the calling thread only, so a test can age a real
/// service's retained handles without waiting.
#[cfg(test)]
pub(crate) fn advance_system_clock_for_test(by: Duration) {
    SYSTEM_CLOCK_SKEW.set(SYSTEM_CLOCK_SKEW.get() + by);
}

#[derive(Clone)]
pub(crate) struct QueryRegistry {
    inner: Arc<RegistryInner>,
}

struct RegistryInner {
    state: Mutex<RegistryState>,
    clock: Arc<dyn RegistryClock>,
    source: QueryHandleSource,
    /// Bounds concurrent **in-flight** queries — a genuine resource limit (each active query holds a
    /// read/write admission slot elsewhere in the service). Refusing here is real backpressure.
    active_capacity: usize,
    /// Bounds the **retained** tier: a time-windowed idempotency cache of already-terminal queries,
    /// kept so a client's retry with the same handle is recognized rather than re-executed. This is a
    /// rate-times-duration quantity (arrivals per second × `retention`), not a concurrency bound, so it
    /// is sized independently of `active_capacity` (`ServerConfig::max_retained_queries`) — the two were
    /// previously conflated (`total_capacity = active_capacity * 2`), which let a completed-query cache
    /// filling up at a modest sustained rate (~34/s at the old defaults) refuse *new* admissions with a
    /// misleading `Busy`/"database is busy" error even though nothing was actually busy (`active == 0`).
    /// Exceeding this capacity now evicts a retained entry rather than refusing the new
    /// registration (see `enforce_retained_capacity`): idempotency for a retry is already a best-effort
    /// guarantee bounded by `retention`, so bounding it additionally by load, rather than only by the
    /// clock, is a graceful narrowing of an already-advertised window, not a new weaker contract.
    retained_capacity: usize,
    retention: Duration,
}

struct RegistryState {
    entries: HashMap<WireQueryHandle, RegistryEntry>,
    next_generation: Option<u64>,
    /// Maintained incrementally alongside `entries` (every mutation site updates it under the same
    /// lock) so `ensure_capacity` is `O(1)` rather than an `O(n)` scan-and-count on every registration.
    active_count: usize,
    retained_count: usize,
    /// `(may_have_written, retire_seq) -> handle`. The smallest key is the next eviction candidate
    /// under retained-capacity pressure: every query that could not have written (`false`) sorts
    /// before every one that could, oldest first within each. `O(log n)` peek and remove, never a
    /// scan.
    capacity_order: BTreeMap<(bool, u64), WireQueryHandle>,
    /// `(evict_at, retire_seq) -> handle` for entries with a real TTL (`evict_at: Some`) — ordered by
    /// actual deadline, NOT by retirement order, so a test/administrative early-expiry that jumps one
    /// entry ahead of an earlier-retired one (see `expire_retained`) is still found in `O(log n)`
    /// rather than requiring a full scan. `evict_expired` pops from the front while `deadline <= now`,
    /// so it costs `O(k log n)` for `k` entries actually expired this call (one `O(log n)` removal
    /// each, from this map, `capacity_order`, and `entries`), never `O(n)` in the untouched remainder.
    ttl_order: BTreeMap<(Instant, u64), WireQueryHandle>,
    next_retire_seq: u64,
}

#[allow(dead_code)]
struct RegistryEntry {
    generation: u64,
    owner: QueryOwner,
    terminal: QueryTerminalAuthority,
    state: EntryState,
}

#[allow(dead_code)]
enum EntryState {
    /// The token lives here so it is freed when the query finishes: only a running query can be
    /// cancelled, and a full retained tier would otherwise hold 100,000 of them.
    Active {
        cancel_requested: bool,
        cancellation: CancellationToken,
    },
    /// `retire_seq` is this entry's key in `RegistryState::capacity_order` (and, when `evict_at` is
    /// `Some`, the second component of its key in `ttl_order`) — stored here so any removal or
    /// key-update (`expire_retained`) can address both index structures directly in `O(log n)` instead
    /// of searching for them.
    Retained {
        evict_at: Option<Instant>,
        retire_seq: u64,
    },
}

#[cfg(test)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum QueryEntryState {
    Active,
    Retained,
    Absent,
}

impl QueryRegistry {
    pub(crate) fn for_service(config: &ServerConfig) -> Result<Self, &'static str> {
        let active_capacity = config
            .max_inflight_reads
            .checked_add(config.max_write_queue_depth)
            .and_then(|capacity| capacity.checked_add(1))
            .ok_or(INVALID_REGISTRY_CAPACITY)?;
        Ok(Self::new(
            active_capacity,
            config.max_retained_queries,
            terminal_retention(config.max_query_deadline),
            Arc::new(SystemClock),
            QueryHandleSource::system(),
        ))
    }

    #[cfg(test)]
    pub(crate) fn for_test(active_capacity: usize, retained_capacity: usize) -> Self {
        Self::new(
            active_capacity,
            retained_capacity,
            terminal_retention(ServerConfig::default().max_query_deadline),
            Arc::new(SystemClock),
            QueryHandleSource::system(),
        )
    }

    fn new(
        active_capacity: usize,
        retained_capacity: usize,
        retention: Duration,
        clock: Arc<dyn RegistryClock>,
        source: QueryHandleSource,
    ) -> Self {
        debug_assert!(active_capacity > 0);
        Self {
            inner: Arc::new(RegistryInner {
                state: Mutex::new(RegistryState {
                    entries: HashMap::new(),
                    next_generation: Some(1),
                    active_count: 0,
                    retained_count: 0,
                    capacity_order: BTreeMap::new(),
                    ttl_order: BTreeMap::new(),
                    next_retire_seq: 0,
                }),
                clock,
                source,
                active_capacity,
                retained_capacity,
                retention,
            }),
        }
    }

    pub(crate) fn register(
        &self,
        handle: QueryHandle,
        owner: QueryOwner,
        cancellation: CancellationToken,
    ) -> Result<QueryRegistration, QueryRegistryError> {
        let handle = handle.into_wire();
        let mut state = self.lock_state();
        let now = self.inner.clock.now();
        self.evict_expired(&mut state, now);
        self.ensure_capacity(&state)?;
        if state.entries.contains_key(&handle) {
            return Err(QueryRegistryError::Collision);
        }
        self.insert_entry(&mut state, handle, owner, cancellation)
    }

    pub(crate) fn register_generated(
        &self,
        owner: QueryOwner,
        cancellation: CancellationToken,
    ) -> Result<QueryRegistration, QueryRegistryError> {
        self.inner
            .source
            .generate_with(|handle| self.register(handle, owner, cancellation.clone()))
    }

    pub(crate) fn cancel(
        &self,
        handle: &QueryHandle,
        owner: QueryOwner,
    ) -> Result<CancelQueryResult, QueryRegistryError> {
        let handle = handle.as_wire();
        let (cancellation, terminal) = {
            let mut state = self.lock_state();
            let Some(entry) = state.entries.get_mut(handle) else {
                return Err(QueryRegistryError::NotControllable);
            };
            if entry.owner != owner {
                return Err(QueryRegistryError::NotControllable);
            }
            let EntryState::Active {
                cancel_requested,
                cancellation,
            } = &mut entry.state
            else {
                return Err(QueryRegistryError::NotControllable);
            };
            if *cancel_requested {
                return Ok(CancelQueryResult::AlreadyRequested);
            }
            *cancel_requested = true;
            (cancellation.clone(), entry.terminal.clone())
        };
        match terminal.claim_cause_and_cancel(
            QueryTerminalOutcome::Reason(WireTerminalReason::Cancelled),
            &cancellation,
        ) {
            Some(QueryTerminalClaimResult::Won) => Ok(CancelQueryResult::Requested),
            Some(QueryTerminalClaimResult::Lost(_)) | None => {
                Ok(CancelQueryResult::AlreadyRequested)
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn retire(&self, registration: &QueryRegistration) -> RetireQueryResult {
        self.retire_identity(&registration.lease.handle, registration.lease.generation)
    }

    fn retire_identity(&self, handle: &WireQueryHandle, generation: u64) -> RetireQueryResult {
        let mut state = self.lock_state();
        let now = self.inner.clock.now();
        let may_have_written = {
            let Some(entry) = state.entries.get(handle) else {
                return RetireQueryResult::Stale;
            };
            if entry.generation != generation || !matches!(entry.state, EntryState::Active { .. }) {
                return RetireQueryResult::Stale;
            }
            entry.terminal.may_have_written()
        };
        let evict_at = now.checked_add(self.inner.retention);
        let retire_seq = state.next_retire_seq;
        state.next_retire_seq += 1;
        state
            .entries
            .get_mut(handle)
            .expect("just confirmed present above, under the same lock")
            .state = EntryState::Retained {
            evict_at,
            retire_seq,
        };
        state.active_count -= 1;
        state.retained_count += 1;
        state
            .capacity_order
            .insert((may_have_written, retire_seq), handle.clone());
        if let Some(deadline) = evict_at {
            state
                .ttl_order
                .insert((deadline, retire_seq), handle.clone());
        }
        // Expired entries go before live ones are weighed: eviction order alone would keep an
        // expired write and drop the read that has just finished.
        if state.retained_count > self.inner.retained_capacity {
            self.evict_expired(&mut state, now);
        }
        self.enforce_retained_capacity(&mut state);
        RetireQueryResult::Retired
    }

    /// Remove one retained entry from every structure that indexes it — `entries`,
    /// `capacity_order`, and (if it carried a real deadline) `ttl_order` — so the three never drift
    /// out of sync. The single point both `evict_expired` and `enforce_retained_capacity` route
    /// through.
    fn remove_retained_entry(state: &mut RegistryState, handle: &WireQueryHandle, retire_seq: u64) {
        if let Some(entry) = state.entries.remove(handle) {
            if let EntryState::Retained {
                evict_at: Some(deadline),
                ..
            } = entry.state
            {
                state.ttl_order.remove(&(deadline, retire_seq));
            }
        }
        // `retire_seq` is unique, so at most one of these two keys exists.
        state.capacity_order.remove(&(false, retire_seq));
        state.capacity_order.remove(&(true, retire_seq));
        state.retained_count -= 1;
    }

    /// Evict retained entries in `capacity_order` (queries that could not have written first, then
    /// the rest, oldest first) until `retained_count` is back within `retained_capacity`. Called right after a retirement —
    /// `register` never blocks on this bound, only `ensure_capacity`'s `active_capacity` check does.
    fn enforce_retained_capacity(&self, state: &mut RegistryState) {
        while state.retained_count > self.inner.retained_capacity {
            let Some((&(_, retire_seq), handle)) = state.capacity_order.iter().next() else {
                break; // Defensive: retained_count and capacity_order are kept in lockstep elsewhere.
            };
            let handle = handle.clone();
            Self::remove_retained_entry(state, &handle, retire_seq);
        }
    }

    fn insert_entry(
        &self,
        state: &mut RegistryState,
        handle: WireQueryHandle,
        owner: QueryOwner,
        cancellation: CancellationToken,
    ) -> Result<QueryRegistration, QueryRegistryError> {
        let generation = state
            .next_generation
            .ok_or(QueryRegistryError::GenerationExhausted)?;
        state.next_generation = generation.checked_add(1);
        let registration = QueryRegistration {
            lease: {
                let terminal = QueryTerminalAuthority::new();
                Arc::new(QueryRegistrationLease {
                    registry: Arc::downgrade(&self.inner),
                    handle: handle.clone(),
                    generation,
                    terminal: terminal.clone(),
                })
            },
        };
        let terminal = registration.lease.terminal.clone();
        state.entries.insert(
            handle,
            RegistryEntry {
                generation,
                owner,
                terminal,
                state: EntryState::Active {
                    cancel_requested: false,
                    cancellation,
                },
            },
        );
        state.active_count += 1;
        Ok(registration)
    }

    /// `O(1)`: reads the maintained `active_count`, never scans `entries`. Only bounds concurrent
    /// in-flight queries — the retained (completed-query) tier is never a reason to refuse a new
    /// registration, see `RegistryInner::retained_capacity`'s doc comment.
    fn ensure_capacity(&self, state: &RegistryState) -> Result<(), QueryRegistryError> {
        if state.active_count >= self.inner.active_capacity {
            Err(QueryRegistryError::Capacity)
        } else {
            Ok(())
        }
    }

    /// `O(k log n)` for `k` entries actually expired this call (one `O(log n)` removal per entry,
    /// against `entries`, `capacity_order`, and this map): pops `ttl_order`'s front (smallest
    /// deadline) while it has passed, stopping at the first entry whose deadline hasn't. Correct even
    /// under `expire_retained`'s test-only out-of-order early expiry, because `ttl_order` is keyed by
    /// the actual deadline value, not by retirement order.
    ///
    /// Worst case: a registration (or a retirement that overflows the tier) arriving after
    /// `retention` of inactivity following a busy period can synchronously drain up to `retained_capacity` (100,000 by default) expired
    /// entries here, under this call's mutex hold. Bounded — it can never exceed `retained_capacity`,
    /// since `enforce_retained_capacity` never lets `retained_count` exceed it — but real, and worth
    /// profiling if p99 registration latency after an idle period ever matters operationally.
    fn evict_expired(&self, state: &mut RegistryState, now: Instant) {
        while let Some((&(deadline, retire_seq), handle)) = state.ttl_order.iter().next() {
            if now < deadline {
                break;
            }
            let handle = handle.clone();
            Self::remove_retained_entry(state, &handle, retire_seq);
        }
    }

    fn lock_state(&self) -> MutexGuard<'_, RegistryState> {
        self.inner
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    #[cfg(test)]
    pub(crate) fn counts(&self) -> (usize, usize) {
        let state = self.lock_state();
        state
            .entries
            .values()
            .fold((0, 0), |(active, retained), entry| match entry.state {
                EntryState::Active { .. } => (active + 1, retained),
                EntryState::Retained { .. } => (active, retained + 1),
            })
    }

    #[cfg(test)]
    fn lock_is_available(&self) -> bool {
        self.inner.state.try_lock().is_ok()
    }

    #[cfg(test)]
    pub(crate) fn bounds(&self) -> (usize, usize, Duration) {
        (
            self.inner.active_capacity,
            self.inner.retained_capacity,
            self.inner.retention,
        )
    }

    /// Force one retained entry's deadline to `now`, out of band from its real retirement order —
    /// used to prove `evict_expired` finds an early-forced expiry via `ttl_order`'s deadline
    /// ordering even when an earlier-retired (smaller `retire_seq`) entry is still retained. Must move the entry's `ttl_order` key (`(deadline, retire_seq) -> handle`),
    /// not just mutate the stored `evict_at` field, or the index would point at a deadline the entry
    /// no longer has and `evict_expired` would never find it.
    #[cfg(test)]
    pub(crate) fn expire_retained(&self, handle: &QueryHandle) -> bool {
        let now = self.inner.clock.now();
        let mut state = self.lock_state();
        let wire = handle.as_wire().clone();
        let Some(entry) = state.entries.get(&wire) else {
            return false;
        };
        let EntryState::Retained {
            evict_at,
            retire_seq,
        } = &entry.state
        else {
            return false;
        };
        let (old_evict_at, retire_seq) = (*evict_at, *retire_seq);
        if let Some(old_deadline) = old_evict_at {
            state.ttl_order.remove(&(old_deadline, retire_seq));
        }
        state.ttl_order.insert((now, retire_seq), wire.clone());
        if let Some(RegistryEntry {
            state: EntryState::Retained { evict_at, .. },
            ..
        }) = state.entries.get_mut(&wire)
        {
            *evict_at = Some(now);
        }
        self.evict_expired(&mut state, now);
        !state.entries.contains_key(&wire)
    }

    #[cfg(test)]
    pub(crate) fn state(&self, handle: &QueryHandle) -> QueryEntryState {
        match self.lock_state().entries.get(handle.as_wire()) {
            Some(RegistryEntry {
                state: EntryState::Active { .. },
                ..
            }) => QueryEntryState::Active,
            Some(RegistryEntry {
                state: EntryState::Retained { .. },
                ..
            }) => QueryEntryState::Retained,
            None => QueryEntryState::Absent,
        }
    }

    #[cfg(test)]
    pub(crate) fn retained_handles(&self) -> Vec<QueryHandle> {
        self.lock_state()
            .entries
            .iter()
            .filter(|(_, entry)| matches!(entry.state, EntryState::Retained { .. }))
            .map(|(handle, _)| QueryHandle::from_wire(handle.clone()))
            .collect()
    }

    #[cfg(test)]
    pub(crate) fn terminal_outcome(&self, handle: &QueryHandle) -> Option<QueryTerminalOutcome> {
        let terminal = self
            .lock_state()
            .entries
            .get(handle.as_wire())
            .map(|entry| entry.terminal.clone());
        terminal.and_then(|terminal| terminal.winner())
    }

    #[cfg(test)]
    pub(crate) fn claim_cause(
        &self,
        handle: &QueryHandle,
        outcome: QueryTerminalOutcome,
    ) -> Option<QueryTerminalClaimResult> {
        let terminal = self
            .lock_state()
            .entries
            .get(handle.as_wire())
            .map(|entry| entry.terminal.clone())
            .expect("terminal claim probe requires a live registry entry");
        terminal.claim_cause(outcome)
    }

    #[cfg(test)]
    pub(crate) fn administratively_terminate(
        &self,
        handle: &QueryHandle,
    ) -> Result<Option<QueryTerminalClaimResult>, QueryRegistryError> {
        let (cancellation, terminal) = {
            let state = self.lock_state();
            let Some(entry) = state.entries.get(handle.as_wire()) else {
                return Err(QueryRegistryError::NotControllable);
            };
            let EntryState::Active { cancellation, .. } = &entry.state else {
                return Err(QueryRegistryError::NotControllable);
            };
            (cancellation.clone(), entry.terminal.clone())
        };
        Ok(terminal.claim_cause_and_cancel(
            QueryTerminalOutcome::Reason(WireTerminalReason::AdministrativeTermination),
            &cancellation,
        ))
    }
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::{Barrier, Mutex};
    use std::thread;

    use super::*;

    #[derive(Clone)]
    struct ManualClock {
        now: Arc<Mutex<Instant>>,
    }

    impl ManualClock {
        fn new() -> Self {
            Self {
                now: Arc::new(Mutex::new(Instant::now())),
            }
        }

        fn advance(&self, duration: Duration) {
            let mut now = self.now.lock().unwrap();
            *now = now.checked_add(duration).unwrap();
        }
    }

    impl RegistryClock for ManualClock {
        fn now(&self) -> Instant {
            *self.now.lock().unwrap()
        }
    }

    fn handle(value: u8) -> QueryHandle {
        QueryHandle::from_wire(WireQueryHandle::from_bytes([value; HANDLE_BYTES]))
    }

    fn registry(
        active_capacity: usize,
        retained_capacity: usize,
        retention: Duration,
        clock: &ManualClock,
        source: QueryHandleSource,
    ) -> QueryRegistry {
        QueryRegistry::new(
            active_capacity,
            retained_capacity,
            retention,
            Arc::new(clock.clone()),
            source,
        )
    }

    #[test]
    fn query_registry_handle_source_encodes_exact_canonical_values() {
        assert_eq!(
            WireQueryHandle::from_bytes([0; 16]).as_str(),
            "AAAAAAAAAAAAAAAAAAAAAA"
        );
        assert_eq!(
            WireQueryHandle::from_bytes([u8::MAX; 16]).as_str(),
            "_____________________w"
        );
        assert_eq!(
            WireQueryHandle::from_bytes(std::array::from_fn(|index| index as u8)).as_str(),
            "AAECAwQFBgcICQoLDA0ODw"
        );
        assert_eq!(WireQueryHandle::from_bytes([0; 16]).as_str().len(), 22);
    }

    #[test]
    fn query_registry_handle_source_bounds_collisions_and_entropy_failure() {
        let entropy_failure = QueryHandleSource::injected(|_| Err(()));
        let err = entropy_failure.generate_with(|_| Ok(())).unwrap_err();
        assert_eq!(err, QueryRegistryError::EntropyUnavailable);
        assert_eq!(err.code(), ErrorCode::ResourceLimit);

        let calls = Arc::new(AtomicUsize::new(0));
        let observed = Arc::clone(&calls);
        let collisions = QueryHandleSource::injected(move |bytes| {
            observed.fetch_add(1, Ordering::Relaxed);
            *bytes = [7; HANDLE_BYTES];
            Ok(())
        });
        let err = collisions
            .generate_with::<(), _>(|_| Err(QueryRegistryError::Collision))
            .unwrap_err();
        assert_eq!(err, QueryRegistryError::GenerationAttemptsExhausted);
        assert_eq!(err.code(), ErrorCode::ResourceLimit);
        assert_eq!(calls.load(Ordering::Relaxed), HANDLE_GENERATION_ATTEMPTS);
    }

    #[test]
    fn query_registry_state_machine_retains_evicts_and_blocks_stale_identity() {
        let clock = ManualClock::new();
        let source = QueryHandleSource::injected(|bytes| {
            *bytes = [9; HANDLE_BYTES];
            Ok(())
        });
        let registry = registry(2, 4, Duration::from_secs(5), &clock, source);
        let owner = QueryOwner::LOOPBACK_ANONYMOUS;
        let first_token = CancellationToken::new();
        let first = registry
            .register(handle(1), owner, first_token.clone())
            .unwrap();
        assert_eq!(registry.counts(), (1, 0));
        assert_eq!(
            registry.register(handle(1), owner, CancellationToken::new()),
            Err(QueryRegistryError::Collision)
        );

        assert_eq!(registry.retire(&first), RetireQueryResult::Retired);
        assert_eq!(registry.counts(), (0, 1));
        assert_eq!(
            registry.register(handle(1), owner, CancellationToken::new()),
            Err(QueryRegistryError::Collision)
        );

        clock.advance(Duration::from_secs(5));
        let second_token = CancellationToken::new();
        let second = registry
            .register(handle(1), owner, second_token.clone())
            .unwrap();
        assert_ne!(first.generation(), second.generation());
        assert_eq!(registry.retire(&first), RetireQueryResult::Stale);
        assert_eq!(
            registry.cancel(&second.handle(), owner),
            Ok(CancelQueryResult::Requested)
        );
        assert!(second_token.is_cancelled());
        assert!(!first_token.is_cancelled());
    }

    #[test]
    fn query_registry_enforces_active_capacity_only() {
        // `active_capacity` is the one legitimate resource-based refusal: it protects real
        // concurrent-query state elsewhere in the service. `retained_capacity` here is generous (2)
        // so nothing in this test exercises retained-tier eviction -- see
        // `query_registry_evicts_oldest_retained_under_pressure_never_refuses_new_admission` for that.
        let clock = ManualClock::new();
        let source = QueryHandleSource::injected(|bytes| {
            *bytes = [3; HANDLE_BYTES];
            Ok(())
        });
        let owner = QueryOwner::LOOPBACK_ANONYMOUS;
        let other_owner = QueryOwner(1);

        let active_bound = registry(1, 2, Duration::from_secs(5), &clock, source);
        let token = CancellationToken::new();
        let registration = active_bound
            .register(handle(1), owner, token.clone())
            .unwrap();
        assert_eq!(
            active_bound.cancel(&registration.handle(), other_owner),
            Err(QueryRegistryError::NotControllable)
        );
        assert!(!token.is_cancelled());
        assert_eq!(
            active_bound.register(handle(2), owner, CancellationToken::new()),
            Err(QueryRegistryError::Capacity)
        );
        assert_eq!(
            active_bound.register(handle(1), owner, CancellationToken::new()),
            Err(QueryRegistryError::Capacity)
        );
        assert_eq!(
            active_bound.cancel(&handle(6), owner),
            Err(QueryRegistryError::NotControllable)
        );
    }

    /// The behavior `query_registry_enforces_owner_and_both_capacity_bounds` used to pin was that a
    /// full retained tier refused every *new* registration with `Busy`, even with the active tier
    /// completely empty -- the exact defect this redesign fixes (see `RegistryInner::retained_capacity`'s
    /// doc comment). This test pins the corrected contract instead: a full retained tier evicts its
    /// oldest entry to make room, and a brand-new registration NEVER fails because old, already-
    /// completed queries are cached.
    #[test]
    fn query_registry_evicts_oldest_retained_under_pressure_never_refuses_new_admission() {
        let clock = ManualClock::new();
        let source = QueryHandleSource::injected(|bytes| {
            *bytes = [3; HANDLE_BYTES];
            Ok(())
        });
        let owner = QueryOwner::LOOPBACK_ANONYMOUS;
        // Generous active_capacity so only the retained-tier bound (1) is under test.
        let registry = registry(5, 1, Duration::from_secs(5), &clock, source);

        let oldest = registry
            .register(handle(10), owner, CancellationToken::new())
            .unwrap();
        assert_eq!(registry.retire(&oldest), RetireQueryResult::Retired);
        assert_eq!(registry.counts(), (0, 1));

        // A brand-new registration succeeds even though the retained tier is already at capacity --
        // the old defect would have refused this with `Busy` despite zero active queries.
        let newer = registry
            .register(handle(11), owner, CancellationToken::new())
            .expect("a new registration must never be refused for retained-tier pressure alone");
        assert_eq!(registry.counts(), (1, 1));

        // Retiring the second entry pushes retained_count to 2 > capacity (1): the OLDEST retained
        // entry (`oldest`, smaller retire_seq) is evicted to make room, not the one just retired.
        assert_eq!(registry.retire(&newer), RetireQueryResult::Retired);
        assert_eq!(registry.counts(), (0, 1));
        assert_eq!(registry.state(&oldest.handle()), QueryEntryState::Absent);
        assert_eq!(registry.state(&newer.handle()), QueryEntryState::Retained);

        // The evicted handle is gone from `entries` entirely, so re-registering it is a fresh
        // admission (a new generation), not a collision with a value that merely expired.
        let reused = registry
            .register(handle(10), owner, CancellationToken::new())
            .expect("an evicted handle must be re-registrable, not stuck as a phantom collision");
        assert_ne!(oldest.generation(), reused.generation());
    }

    #[test]
    fn query_registry_generated_registration_retries_live_collision() {
        let clock = ManualClock::new();
        let callback_saw_unlocked = Arc::new(AtomicBool::new(false));
        let registry_slot = Arc::new(Mutex::new(None::<QueryRegistry>));
        let candidates = Arc::new(Mutex::new(VecDeque::from([
            [1; HANDLE_BYTES],
            [2; HANDLE_BYTES],
        ])));
        let scripted = Arc::clone(&candidates);
        let callback_flag = Arc::clone(&callback_saw_unlocked);
        let callback_registry = Arc::clone(&registry_slot);
        let source = QueryHandleSource::injected(move |bytes| {
            let unlocked = callback_registry
                .lock()
                .unwrap()
                .as_ref()
                .is_some_and(QueryRegistry::lock_is_available);
            callback_flag.store(unlocked, Ordering::Release);
            *bytes = scripted.lock().unwrap().pop_front().unwrap();
            Ok(())
        });
        let registry = registry(2, 4, Duration::from_secs(5), &clock, source);
        *registry_slot.lock().unwrap() = Some(registry.clone());
        let owner = QueryOwner::LOOPBACK_ANONYMOUS;
        registry
            .register(handle(1), owner, CancellationToken::new())
            .unwrap();
        let generated = registry
            .register_generated(owner, CancellationToken::new())
            .unwrap();
        assert_eq!(generated.handle().as_str(), handle(2).as_str());
        assert!(candidates.lock().unwrap().is_empty());
        assert!(callback_saw_unlocked.load(Ordering::Acquire));
    }

    #[test]
    fn query_registry_reopened_control_takes_causes_again() {
        let token = CancellationToken::new();
        let authority = QueryTerminalAuthority::new();
        authority.close_control().unwrap();
        authority.reopen_control(&token);
        assert!(!token.is_cancelled());
        let cause = QueryTerminalOutcome::Reason(WireTerminalReason::Cancelled);
        assert!(matches!(
            authority.claim_cause_and_cancel(cause, &token),
            Some(QueryTerminalClaimResult::Won)
        ));
        assert!(token.is_cancelled());
    }

    #[test]
    fn query_registry_reopen_applies_a_kept_cause_outside_the_lock() {
        let token = CancellationToken::new();
        let authority = QueryTerminalAuthority::new();
        authority.close_control().unwrap();
        let cause = QueryTerminalOutcome::Reason(WireTerminalReason::Cancelled);
        assert!(authority.claim_cause_and_cancel(cause, &token).is_none());
        assert!(!token.is_cancelled());

        let seen = Arc::new(Mutex::new(None));
        let (callback_seen, callback_authority) = (Arc::clone(&seen), authority.clone());
        let _subscription = token.register(move || {
            *callback_seen.lock().unwrap() = callback_authority.winner();
        });
        authority.reopen_control(&token);

        assert!(token.is_cancelled());
        assert_eq!(*seen.lock().unwrap(), Some(cause));
    }

    #[test]
    fn query_registry_cancel_callback_runs_outside_lock() {
        let clock = ManualClock::new();
        let source = QueryHandleSource::injected(|bytes| {
            *bytes = [3; HANDLE_BYTES];
            Ok(())
        });
        let registry = registry(1, 2, Duration::from_secs(5), &clock, source);
        let owner = QueryOwner::LOOPBACK_ANONYMOUS;
        let token = CancellationToken::new();
        let registration = registry.register(handle(1), owner, token.clone()).unwrap();

        let callback_saw_unlocked = Arc::new(AtomicBool::new(false));
        let callback_saw_cause = Arc::new(AtomicBool::new(false));
        let callback_count = Arc::new(AtomicUsize::new(0));
        let callback_flag = Arc::clone(&callback_saw_unlocked);
        let callback_cause = Arc::clone(&callback_saw_cause);
        let callback_calls = Arc::clone(&callback_count);
        let callback_registry = registry.clone();
        let callback_handle = registration.handle();
        let _subscription = token.register(move || {
            callback_flag.store(callback_registry.lock_is_available(), Ordering::Release);
            callback_cause.store(
                callback_registry.terminal_outcome(&callback_handle)
                    == Some(QueryTerminalOutcome::Reason(WireTerminalReason::Cancelled)),
                Ordering::Release,
            );
            callback_calls.fetch_add(1, Ordering::AcqRel);
        });

        assert_eq!(
            registry.cancel(&registration.handle(), owner),
            Ok(CancelQueryResult::Requested)
        );
        assert!(token.is_cancelled());
        assert!(callback_saw_unlocked.load(Ordering::Acquire));
        assert!(callback_saw_cause.load(Ordering::Acquire));
        assert_eq!(callback_count.load(Ordering::Acquire), 1);
        assert_eq!(
            registry.cancel(&registration.handle(), owner),
            Ok(CancelQueryResult::AlreadyRequested)
        );
        assert_eq!(callback_count.load(Ordering::Acquire), 1);
    }

    #[test]
    fn query_registry_concurrent_cancel_wins_once() {
        let clock = ManualClock::new();
        let source = QueryHandleSource::injected(|bytes| {
            *bytes = [3; HANDLE_BYTES];
            Ok(())
        });
        let registry = registry(1, 2, Duration::from_secs(5), &clock, source);
        let owner = QueryOwner::LOOPBACK_ANONYMOUS;
        let token = CancellationToken::new();
        let registration = registry.register(handle(1), owner, token.clone()).unwrap();

        let barrier = Arc::new(Barrier::new(3));
        let mut joins = Vec::new();
        for _ in 0..2 {
            let registry = registry.clone();
            let handle = registration.handle().clone();
            let barrier = Arc::clone(&barrier);
            joins.push(thread::spawn(move || {
                barrier.wait();
                registry.cancel(&handle, owner)
            }));
        }
        barrier.wait();
        let results: Vec<_> = joins.into_iter().map(|join| join.join().unwrap()).collect();

        assert_eq!(
            results
                .iter()
                .filter(|result| **result == Ok(CancelQueryResult::Requested))
                .count(),
            1
        );
        assert_eq!(
            results
                .iter()
                .filter(|result| **result == Ok(CancelQueryResult::AlreadyRequested))
                .count(),
            1
        );
        assert!(token.is_cancelled());
        assert_eq!(
            registration.terminal_outcome(),
            Some(QueryTerminalOutcome::Reason(WireTerminalReason::Cancelled))
        );
    }

    #[test]
    fn owner_cancel_loses_without_signalling_to_deadline_or_closed_control() {
        let clock = ManualClock::new();
        let registry = registry(
            2,
            4,
            Duration::from_secs(5),
            &clock,
            QueryHandleSource::injected(|bytes| {
                *bytes = [3; HANDLE_BYTES];
                Ok(())
            }),
        );
        let owner = QueryOwner::LOOPBACK_ANONYMOUS;

        let deadline_token = CancellationToken::new();
        let deadline = registry
            .register(handle(1), owner, deadline_token.clone())
            .unwrap();
        assert_eq!(
            deadline.claim_cause(QueryTerminalOutcome::Reason(WireTerminalReason::Deadline)),
            Some(QueryTerminalClaimResult::Won)
        );
        assert_eq!(
            registry.cancel(&deadline.handle(), owner),
            Ok(CancelQueryResult::AlreadyRequested)
        );
        assert!(!deadline_token.is_cancelled());
        assert_eq!(
            deadline.terminal_outcome(),
            Some(QueryTerminalOutcome::Reason(WireTerminalReason::Deadline))
        );

        let closed_token = CancellationToken::new();
        let closed = registry
            .register(handle(2), owner, closed_token.clone())
            .unwrap();
        assert_eq!(closed.close_control(), Ok(()));
        assert_eq!(
            registry.cancel(&closed.handle(), owner),
            Ok(CancelQueryResult::AlreadyRequested)
        );
        assert!(!closed_token.is_cancelled());
        assert_eq!(closed.terminal_outcome(), None);
    }

    #[test]
    fn cause_signal_helper_signals_only_after_won_and_never_after_lost_or_closed() {
        let clock = ManualClock::new();
        let registry = registry(
            3,
            6,
            Duration::from_secs(5),
            &clock,
            QueryHandleSource::injected(|bytes| {
                *bytes = [3; HANDLE_BYTES];
                Ok(())
            }),
        );
        let owner = QueryOwner::LOOPBACK_ANONYMOUS;

        let won_token = CancellationToken::new();
        let won = registry
            .register(handle(1), owner, won_token.clone())
            .unwrap();
        let saw_winner = Arc::new(AtomicBool::new(false));
        let callback_flag = Arc::clone(&saw_winner);
        let callback_registration = won.clone();
        let _subscription = won_token.register(move || {
            callback_flag.store(
                callback_registration.terminal_outcome()
                    == Some(QueryTerminalOutcome::Reason(WireTerminalReason::Deadline)),
                Ordering::Release,
            );
        });
        assert_eq!(
            won.claim_cause_and_cancel(
                QueryTerminalOutcome::Reason(WireTerminalReason::Deadline),
                &won_token
            ),
            Some(QueryTerminalClaimResult::Won)
        );
        assert!(won_token.is_cancelled());
        assert!(saw_winner.load(Ordering::Acquire));

        let lost_token = CancellationToken::new();
        let lost = registry
            .register(handle(2), owner, lost_token.clone())
            .unwrap();
        assert_eq!(
            lost.claim_cause(QueryTerminalOutcome::Reason(WireTerminalReason::Cancelled)),
            Some(QueryTerminalClaimResult::Won)
        );
        assert!(matches!(
            lost.claim_cause_and_cancel(
                QueryTerminalOutcome::Reason(WireTerminalReason::Deadline),
                &lost_token
            ),
            Some(QueryTerminalClaimResult::Lost(
                QueryTerminalOutcome::Reason(WireTerminalReason::Cancelled)
            ))
        ));
        assert!(!lost_token.is_cancelled());

        let closed_token = CancellationToken::new();
        let closed = registry
            .register(handle(3), owner, closed_token.clone())
            .unwrap();
        assert_eq!(closed.close_control(), Ok(()));
        assert_eq!(
            closed.claim_cause_and_cancel(
                QueryTerminalOutcome::Reason(WireTerminalReason::Deadline),
                &closed_token
            ),
            None
        );
        assert!(!closed_token.is_cancelled());
    }

    #[test]
    fn administrative_termination_claims_before_signalling_and_respects_prior_truth() {
        let clock = ManualClock::new();
        let registry = registry(
            3,
            6,
            Duration::from_secs(5),
            &clock,
            QueryHandleSource::injected(|bytes| {
                *bytes = [4; HANDLE_BYTES];
                Ok(())
            }),
        );
        let owner = QueryOwner::LOOPBACK_ANONYMOUS;

        let won_token = CancellationToken::new();
        let won = registry
            .register(handle(1), owner, won_token.clone())
            .expect("register administrative target");
        let callback_saw_reason = Arc::new(AtomicBool::new(false));
        let callback_flag = Arc::clone(&callback_saw_reason);
        let callback_registration = won.clone();
        let _subscription = won_token.register(move || {
            callback_flag.store(
                callback_registration.terminal_outcome()
                    == Some(QueryTerminalOutcome::Reason(
                        WireTerminalReason::AdministrativeTermination,
                    )),
                Ordering::Release,
            );
        });
        assert_eq!(
            registry.administratively_terminate(&won.handle()),
            Ok(Some(QueryTerminalClaimResult::Won))
        );
        assert!(won_token.is_cancelled());
        assert!(callback_saw_reason.load(Ordering::Acquire));

        let lost_token = CancellationToken::new();
        let lost = registry
            .register(handle(2), owner, lost_token.clone())
            .expect("register prior-winner target");
        assert_eq!(
            lost.claim_cause(QueryTerminalOutcome::Reason(WireTerminalReason::Deadline)),
            Some(QueryTerminalClaimResult::Won)
        );
        assert!(matches!(
            registry.administratively_terminate(&lost.handle()),
            Ok(Some(QueryTerminalClaimResult::Lost(
                QueryTerminalOutcome::Reason(WireTerminalReason::Deadline)
            )))
        ));
        assert!(!lost_token.is_cancelled());

        let closed_token = CancellationToken::new();
        let closed = registry
            .register(handle(3), owner, closed_token.clone())
            .expect("register closed-control target");
        assert_eq!(closed.close_control(), Ok(()));
        assert_eq!(
            registry.administratively_terminate(&closed.handle()),
            Ok(None)
        );
        assert!(!closed_token.is_cancelled());
        assert_eq!(closed.terminal_outcome(), None);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn cause_notification_survives_an_earlier_lifecycle_token_signal() {
        let clock = ManualClock::new();
        let registry = registry(
            1,
            2,
            Duration::from_secs(5),
            &clock,
            QueryHandleSource::injected(|bytes| {
                *bytes = [5; HANDLE_BYTES];
                Ok(())
            }),
        );
        let token = CancellationToken::new();
        let registration = registry
            .register(handle(1), QueryOwner::LOOPBACK_ANONYMOUS, token.clone())
            .expect("register administrative target");

        token.cancel();
        assert_eq!(
            registry.administratively_terminate(&registration.handle()),
            Ok(Some(QueryTerminalClaimResult::Won))
        );
        tokio::time::timeout(Duration::from_secs(1), registration.wait_for_signal_cause())
            .await
            .expect("the cause notification is independent of the already-cancelled token");
        assert_eq!(
            registration.terminal_outcome(),
            Some(QueryTerminalOutcome::Reason(
                WireTerminalReason::AdministrativeTermination
            ))
        );
    }

    #[test]
    fn deadline_and_owner_cancel_race_preserves_one_cause_and_signals_only_cancel() {
        for round in 0..64_u8 {
            let clock = ManualClock::new();
            let registry = registry(
                1,
                2,
                Duration::from_secs(5),
                &clock,
                QueryHandleSource::injected(|bytes| {
                    *bytes = [3; HANDLE_BYTES];
                    Ok(())
                }),
            );
            let owner = QueryOwner::LOOPBACK_ANONYMOUS;
            let token = CancellationToken::new();
            let registration = registry
                .register(handle(round.wrapping_add(1)), owner, token.clone())
                .unwrap();
            let barrier = Arc::new(Barrier::new(3));

            let deadline_registration = registration.clone();
            let deadline_barrier = Arc::clone(&barrier);
            let deadline = thread::spawn(move || {
                deadline_barrier.wait();
                deadline_registration
                    .claim_cause(QueryTerminalOutcome::Reason(WireTerminalReason::Deadline))
            });
            let cancel_registry = registry.clone();
            let cancel_handle = registration.handle();
            let cancel_barrier = Arc::clone(&barrier);
            let cancel = thread::spawn(move || {
                cancel_barrier.wait();
                cancel_registry.cancel(&cancel_handle, owner)
            });

            barrier.wait();
            let deadline_result = deadline.join().unwrap();
            let cancel_result = cancel.join().unwrap().unwrap();
            match registration.terminal_outcome().unwrap() {
                QueryTerminalOutcome::Reason(WireTerminalReason::Deadline) => {
                    assert_eq!(deadline_result, Some(QueryTerminalClaimResult::Won));
                    assert_eq!(cancel_result, CancelQueryResult::AlreadyRequested);
                    assert!(!token.is_cancelled());
                }
                QueryTerminalOutcome::Reason(WireTerminalReason::Cancelled) => {
                    assert!(matches!(
                        deadline_result,
                        Some(QueryTerminalClaimResult::Lost(
                            QueryTerminalOutcome::Reason(WireTerminalReason::Cancelled)
                        ))
                    ));
                    assert_eq!(cancel_result, CancelQueryResult::Requested);
                    assert!(token.is_cancelled());
                }
                other => panic!("unexpected terminal winner: {other:?}"),
            }
        }
    }

    #[test]
    fn commit_entry_closure_refuses_a_prior_winner_and_bars_later_causes() {
        let clock = ManualClock::new();
        let registry = registry(
            8,
            16,
            Duration::from_secs(5),
            &clock,
            QueryHandleSource::injected(|bytes| {
                *bytes = [1; HANDLE_BYTES];
                Ok(())
            }),
        );
        let owner = QueryOwner::LOOPBACK_ANONYMOUS;

        // Virgin authority: closure succeeds, later causes are barred, but the committing write's own
        // publisher still records the true outcome.
        let committing = registry
            .register(handle(1), owner, CancellationToken::new())
            .expect("register committing query");
        assert_eq!(committing.close_control(), Ok(()));
        assert_eq!(
            committing.claim_cause(QueryTerminalOutcome::Reason(WireTerminalReason::Cancelled)),
            None,
            "a cause cannot be recorded once control is closed"
        );
        assert_eq!(committing.terminal_outcome(), None);
        // Idempotent: a repeated closure cannot corrupt the state a retry would re-enter.
        assert_eq!(committing.close_control(), Ok(()));
        assert_eq!(
            committing.claim_terminal(QueryTerminalOutcome::Clean),
            QueryTerminalClaimResult::Won
        );
        assert_eq!(
            committing.terminal_outcome(),
            Some(QueryTerminalOutcome::Clean)
        );

        // A cause that won BEFORE the boundary refuses entry, leaves control open, and keeps its
        // winner — so the caller must abort rather than commit.
        for prior in [
            QueryTerminalOutcome::Reason(WireTerminalReason::Cancelled),
            QueryTerminalOutcome::Reason(WireTerminalReason::Deadline),
            QueryTerminalOutcome::Reason(WireTerminalReason::Disconnect),
        ] {
            let refused = registry
                .register(handle(2), owner, CancellationToken::new())
                .expect("register refusing query");
            assert_eq!(
                refused.claim_cause(prior),
                Some(QueryTerminalClaimResult::Won),
                "control is open before the boundary"
            );
            assert_eq!(refused.close_control(), Err(prior));
            assert_eq!(refused.terminal_outcome(), Some(prior));
            // Control was NOT closed by the refusal: the write is not proceeding, so a further cause
            // simply loses to the existing winner rather than seeing a phantom commit.
            assert_eq!(
                refused.claim_cause(QueryTerminalOutcome::Reason(
                    WireTerminalReason::AdministrativeTermination
                )),
                Some(QueryTerminalClaimResult::Lost(prior))
            );
            assert_eq!(refused.retire(), RetireQueryResult::Retired);
            clock.advance(Duration::from_secs(5));
        }
    }

    #[test]
    fn terminal_winner_is_single_and_immutable_across_concurrent_and_ordered_claims() {
        let clock = ManualClock::new();
        let registry = registry(
            8,
            16,
            Duration::from_secs(5),
            &clock,
            QueryHandleSource::injected(|bytes| {
                *bytes = [1; HANDLE_BYTES];
                Ok(())
            }),
        );
        let owner = QueryOwner::LOOPBACK_ANONYMOUS;

        // Ordered table: the FIRST claim is the permanent winner and every later claim of any other
        // outcome observes exactly that value.
        let ordered = [
            (
                QueryTerminalOutcome::Clean,
                QueryTerminalOutcome::Error(ErrorCode::InternalError),
            ),
            (
                QueryTerminalOutcome::Error(ErrorCode::Cancelled),
                QueryTerminalOutcome::Clean,
            ),
            (
                QueryTerminalOutcome::Error(ErrorCode::DeadlineExceeded),
                QueryTerminalOutcome::Error(ErrorCode::InternalError),
            ),
        ];
        for (index, (first, second)) in ordered.into_iter().enumerate() {
            let registration = registry
                .register(
                    handle(u8::try_from(index).expect("small index")),
                    owner,
                    CancellationToken::new(),
                )
                .expect("register ordered claimant");
            assert_eq!(
                registration.claim_terminal(first),
                QueryTerminalClaimResult::Won
            );
            assert_eq!(
                registration.claim_terminal(second),
                QueryTerminalClaimResult::Lost(first)
            );
            assert_eq!(
                registration.claim_terminal(first),
                QueryTerminalClaimResult::Lost(first)
            );
            assert_eq!(registration.terminal_outcome(), Some(first));
            // The winner outlives the active lifetime: it stays readable through retention.
            assert_eq!(registration.retire(), RetireQueryResult::Retired);
            assert_eq!(
                registry.terminal_outcome(&registration.handle()),
                Some(first)
            );
        }

        // Concurrent table: whichever of the racing pair wins, exactly one wins, the loser sees that
        // same winner, and no later claim can displace it.
        let concurrent = [
            (
                QueryTerminalOutcome::Clean,
                QueryTerminalOutcome::Error(ErrorCode::InternalError),
            ),
            (
                QueryTerminalOutcome::Error(ErrorCode::Cancelled),
                QueryTerminalOutcome::Error(ErrorCode::DeadlineExceeded),
            ),
        ];
        for (index, (left, right)) in concurrent.into_iter().enumerate() {
            let race = registry
                .register(
                    handle(u8::try_from(index + ordered.len()).expect("small index")),
                    owner,
                    CancellationToken::new(),
                )
                .expect("register racing claimant");
            let barrier = Arc::new(Barrier::new(3));
            let claims: Vec<_> = [left, right]
                .into_iter()
                .map(|outcome| {
                    let registration = race.clone();
                    let barrier = Arc::clone(&barrier);
                    thread::spawn(move || {
                        barrier.wait();
                        registration.claim_terminal(outcome)
                    })
                })
                .collect();
            barrier.wait();
            let results: Vec<_> = claims
                .into_iter()
                .map(|claim| claim.join().expect("claim thread"))
                .collect();
            assert_eq!(
                results
                    .iter()
                    .filter(|result| **result == QueryTerminalClaimResult::Won)
                    .count(),
                1
            );
            let winner = race.terminal_outcome().expect("one terminal winner");
            assert!(winner == left || winner == right);
            assert!(results.contains(&QueryTerminalClaimResult::Lost(winner)));
            assert_eq!(
                race.claim_terminal(QueryTerminalOutcome::Clean),
                QueryTerminalClaimResult::Lost(winner)
            );
        }
    }

    #[test]
    fn repeat_after_retirement_is_effect_idempotent_and_matches_terminal_failures() {
        let clock = ManualClock::new();
        let registry = registry(
            2,
            4,
            Duration::from_secs(5),
            &clock,
            QueryHandleSource::injected(|bytes| {
                *bytes = [7; HANDLE_BYTES];
                Ok(())
            }),
        );
        let owner = QueryOwner::LOOPBACK_ANONYMOUS;
        let other = QueryOwner(9);
        let token = CancellationToken::new();
        let transitions = Arc::new(AtomicUsize::new(0));
        let observed = Arc::clone(&transitions);
        let _subscription = token.register(move || {
            observed.fetch_add(1, Ordering::SeqCst);
        });
        let registration = registry.register(handle(1), owner, token.clone()).unwrap();
        let stale = registration.clone();
        let original_handle = registration.handle();
        let original_generation = registration.generation();

        assert_eq!(
            registry.cancel(&registration.handle(), owner),
            Ok(CancelQueryResult::Requested)
        );
        assert_eq!(
            registry.cancel(&registration.handle(), owner),
            Ok(CancelQueryResult::AlreadyRequested)
        );
        assert_eq!(transitions.load(Ordering::SeqCst), 1);
        assert_eq!(registry.retire(&registration), RetireQueryResult::Retired);
        let terminal = Err(QueryRegistryError::NotControllable);
        assert_eq!(registry.cancel(&registration.handle(), owner), terminal);
        assert_eq!(
            registry.state(&registration.handle()),
            QueryEntryState::Retained,
            "repeat after retirement cannot rewrite or remove the terminal entry"
        );
        assert_eq!(registry.cancel(&handle(99), owner), terminal);
        assert_eq!(
            QueryRegistryError::NotControllable.code(),
            ErrorCode::InvalidArgument
        );

        let other_token = CancellationToken::new();
        let other_registration = registry
            .register(handle(2), other, other_token.clone())
            .expect("independent wrong-owner active entry");
        assert_eq!(
            registry.cancel(&other_registration.handle(), owner),
            terminal
        );
        assert!(!other_token.is_cancelled());

        let expired_registration = registry
            .register(handle(3), owner, CancellationToken::new())
            .expect("independent expiring entry");
        assert_eq!(
            registry.retire(&expired_registration),
            RetireQueryResult::Retired
        );
        assert!(registry.expire_retained(&expired_registration.handle()));
        assert_eq!(
            registry.cancel(&expired_registration.handle(), owner),
            terminal
        );

        assert!(registry.expire_retained(&original_handle));
        let later_token = CancellationToken::new();
        let later = registry
            .register(handle(1), owner, later_token.clone())
            .expect("expired handle may be admitted as a later generation");
        assert_ne!(original_generation, later.generation());
        drop(registration);
        drop(stale);
        assert_eq!(registry.state(&later.handle()), QueryEntryState::Active);
        assert!(!later_token.is_cancelled());
        assert_eq!(transitions.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn query_registry_retention_follows_the_query_deadline_with_a_floor() {
        for (max_deadline, still_held_at, forgotten_at) in
            [(300, 305, 360), (60, 305, 360), (900, 955, 960)]
        {
            let registry = QueryRegistry::for_service(&ServerConfig {
                max_query_deadline: Duration::from_secs(max_deadline),
                ..ServerConfig::default()
            })
            .unwrap();
            let owner = QueryOwner::LOOPBACK_ANONYMOUS;
            let resend = || {
                registry
                    .register(handle(1), owner, CancellationToken::new())
                    .map(drop)
            };
            let first = registry
                .register(handle(1), owner, CancellationToken::new())
                .unwrap();
            // A long run: the window counts from the finish, not from the registration.
            advance_system_clock_for_test(Duration::from_secs(400));
            assert_eq!(registry.retire(&first), RetireQueryResult::Retired);

            advance_system_clock_for_test(Duration::from_secs(still_held_at));
            assert_eq!(
                resend(),
                Err(QueryRegistryError::Collision),
                "max deadline {max_deadline}s: refused {still_held_at}s after finishing"
            );
            advance_system_clock_for_test(Duration::from_secs(forgotten_at - still_held_at));
            assert_eq!(
                resend(),
                Ok(()),
                "max deadline {max_deadline}s: forgotten {forgotten_at}s after finishing"
            );
        }
    }

    #[test]
    fn query_registry_full_retained_tier_evicts_reads_before_writes() {
        let clock = ManualClock::new();
        let registry = registry(
            2,
            3,
            Duration::from_secs(360),
            &clock,
            QueryHandleSource::system(),
        );
        let finish = |value: u8, read_only: bool| {
            let registration = registry
                .register(
                    handle(value),
                    QueryOwner::LOOPBACK_ANONYMOUS,
                    CancellationToken::new(),
                )
                .unwrap();
            if !read_only {
                registration.mark_may_have_written();
            }
            assert_eq!(registry.retire(&registration), RetireQueryResult::Retired);
        };
        let held = |values: &[u8]| {
            let state = registry.lock_state();
            assert_eq!(state.retained_count, values.len());
            assert_eq!(state.entries.len(), values.len());
            assert_eq!(state.capacity_order.len(), values.len());
            assert_eq!(state.ttl_order.len(), values.len());
            for &value in values {
                assert!(
                    state.entries.contains_key(handle(value).as_wire()),
                    "handle {value} should be retained"
                );
            }
        };

        finish(1, false);
        for read in 10..30 {
            finish(read, true);
        }
        held(&[1, 28, 29]);
        finish(2, false);
        finish(3, false);
        held(&[1, 2, 3]);
        // Only writes are left, so a new read is the one to go, and then the oldest write.
        finish(30, true);
        held(&[1, 2, 3]);
        finish(4, false);
        held(&[2, 3, 4]);

        clock.advance(Duration::from_secs(360));
        finish(5, true);
        held(&[5]);
    }

    #[test]
    fn query_registry_expired_write_does_not_displace_a_newly_finished_read() {
        let clock = ManualClock::new();
        let registry = registry(
            2,
            1,
            Duration::from_secs(360),
            &clock,
            QueryHandleSource::system(),
        );
        let register = |value: u8| {
            registry.register(
                handle(value),
                QueryOwner::LOOPBACK_ANONYMOUS,
                CancellationToken::new(),
            )
        };
        let write = register(1).unwrap();
        write.mark_may_have_written();
        assert_eq!(registry.retire(&write), RetireQueryResult::Retired);

        clock.advance(Duration::from_secs(359));
        let read = register(2).unwrap();
        clock.advance(Duration::from_secs(2));
        assert_eq!(registry.retire(&read), RetireQueryResult::Retired);

        assert_eq!(registry.state(&handle(2)), QueryEntryState::Retained);
        assert_eq!(registry.state(&handle(1)), QueryEntryState::Absent);
        assert_eq!(register(2).map(drop), Err(QueryRegistryError::Collision));
    }
}
