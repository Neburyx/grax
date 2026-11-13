//! Transport-neutral one-active-service claim (Phase 5 Slice 09a; the binding API amendment at
//! `plan/5/phase-5-slices-v2.md:10-28`, ADR-058/070).
//!
//! A [`ActiveServiceClaim`] is the engine-critical shared cell a database hands to at most one active
//! service at a time (the `grax-server` `ExecutionService` in Slice 09c claims against it). It is
//! deliberately free of any server type: it holds NO `Arc`/`Weak` into `grax-server`, no callback, no
//! transport — only a single synchronized `{ active, fingerprint, grants, service_started }` state.
//! This keeps the amendment's cycle prohibition (the database's shared inner never owns a server
//! object) structural rather than a runtime convention.
//!
//! **One synchronized state, not a bare flag + fingerprint.** The active flag, the recorded config
//! fingerprint, and the monotonic grant counter live behind ONE `Mutex`, so a claim's
//! `active`/`fingerprint`/`grants` always move together in one locked critical section — there is no
//! window where `active == true` is observable with a stale fingerprint. `try_claim` is
//! overflow-safe: it computes the next grant count with checked arithmetic **before** mutating any
//! state, so an overflow returns with the claim UNCHANGED (idle, no guard) rather than panicking under
//! the lock or leaving `active == true` with no guard.
//!
//! **Deterministic RAII release.** A won claim returns an [`ActiveServiceGuard`]; dropping it clears
//! the active flag (idempotent), so a later claim succeeds. The monotonic `grants` counter is NOT
//! decremented on release — it counts idle→active *transitions* for lifetime, so a
//! claim→drop→claim sequence reports `2` grants, and it is the public "service-allocation observer"
//! the service-start path reads to prove a refused second start never allocated a second service.
//!
//! **Poison-tolerant.** Like `crate::cancel`'s latch, this is engine-critical shared state that must
//! never become permanently unusable: a `Mutex` poisoned by an unrelated panic is recovered rather
//! than propagated, since it guards nothing but a small plain-data record.

use crate::error::CoreError;
use std::sync::{Arc, Mutex, MutexGuard};

/// The single synchronized claim state. Behind one `Mutex` so the active flag, the recorded config
/// fingerprint, and the monotonic grant counter never observably diverge (a bare `AtomicBool` plus a
/// separately-updated fingerprint could expose `active == true` with a stale fingerprint).
struct ClaimState {
    /// Whether a service is currently holding the claim. Set true on a winning `try_claim`, cleared
    /// by the guard's drop.
    active: bool,
    /// The fingerprint recorded at the last successful grant; retained after release for
    /// introspection/diagnostics. `None` until the first grant.
    fingerprint: Option<u64>,
    /// The number of idle→active transitions granted over this claim's lifetime. Monotonic — never
    /// decremented on release.
    grants: u64,
    /// Whether a service has ever FULLY completed startup on this database (Phase 5 Slice 20.2).
    /// Deliberately distinct from `grants`, which increments on every won claim regardless of whether
    /// the caller's remaining fallible startup steps (config validation, resource allocation) then
    /// succeed — `grants` alone cannot distinguish "a real prior service ran and later stopped" from
    /// "an earlier claim attempt won, then failed to fully start, before this one." Monotonic: set
    /// once via `mark_service_started`, never cleared.
    service_started: bool,
}

/// Poison-tolerant lock of the claim state (see the module docs) — mirrors `crate::cancel`'s
/// `lock_latch`. The state is a small plain-data record, so recovering a poisoned lock and continuing
/// leaves nothing meaningfully inconsistent.
fn lock_state(state: &Mutex<ClaimState>) -> MutexGuard<'_, ClaimState> {
    state
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// A database's single transport-neutral one-active-service claim. Cloning shares one underlying
/// state (an `Arc`), so a claim stored in a database's shared inner is observed identically by every
/// clone of that database. `Send + Sync + 'static`.
#[derive(Clone)]
pub struct ActiveServiceClaim {
    inner: Arc<Mutex<ClaimState>>,
}

impl Default for ActiveServiceClaim {
    fn default() -> Self {
        Self::new()
    }
}

impl std::fmt::Debug for ActiveServiceClaim {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let state = lock_state(&self.inner);
        f.debug_struct("ActiveServiceClaim")
            .field("active", &state.active)
            .field("fingerprint", &state.fingerprint)
            .field("grants", &state.grants)
            .finish()
    }
}

impl ActiveServiceClaim {
    /// A fresh, unclaimed claim: idle, no fingerprint, zero grants.
    pub fn new() -> Self {
        ActiveServiceClaim {
            inner: Arc::new(Mutex::new(ClaimState {
                active: false,
                fingerprint: None,
                grants: 0,
                service_started: false,
            })),
        }
    }

    /// Win the idle→active transition, recording `fingerprint` and incrementing the monotonic grant
    /// counter, and return an RAII [`ActiveServiceGuard`]; or refuse with [`CoreError::AlreadyServing`]
    /// if a service is already active. One locked critical section — `active` + `fingerprint` +
    /// `grants` move together, so there is no stale-fingerprint window.
    ///
    /// Overflow-safe: the next grant count is computed with `checked_add` **before** any state
    /// mutation, so a `grants` counter already at `u64::MAX` returns [`CoreError::ArithmeticOverflow`]
    /// with the claim left UNCHANGED (still idle, no guard handed out) — it never panics while holding
    /// the mutex and never leaves `active == true` without a live guard.
    pub fn try_claim(&self, fingerprint: u64) -> Result<ActiveServiceGuard, CoreError> {
        let mut state = lock_state(&self.inner);
        if state.active {
            return Err(CoreError::AlreadyServing);
        }
        // Compute the next grant BEFORE mutating anything, so overflow leaves the claim untouched.
        let next_grants = state
            .grants
            .checked_add(1)
            .ok_or(CoreError::ArithmeticOverflow)?;
        state.active = true;
        state.fingerprint = Some(fingerprint);
        state.grants = next_grants;
        Ok(ActiveServiceGuard {
            inner: Arc::clone(&self.inner),
        })
    }

    /// Whether a service currently holds the claim (cleared deterministically by the guard's drop).
    pub fn is_active(&self) -> bool {
        lock_state(&self.inner).active
    }

    /// The fingerprint recorded at the last successful grant, or `None` if none has been granted yet.
    /// Retained after release (introspection/diagnostics).
    pub fn fingerprint(&self) -> Option<u64> {
        lock_state(&self.inner).fingerprint
    }

    /// The monotonic count of successful grants (idle→active transitions) over this claim's lifetime —
    /// never decremented on release, never incremented on an [`CoreError::AlreadyServing`] refusal.
    pub fn grants(&self) -> u64 {
        lock_state(&self.inner).grants
    }

    /// Record that a service has FULLY completed startup on this database (Phase 5 Slice 20.2) — the
    /// caller (`ExecutionService::start`) calls this exactly once, only after every fallible startup
    /// step (claim, scheduler-liveness check, config validation, resource allocation) has already
    /// succeeded. Idempotent and monotonic: once true, always true, regardless of later shutdowns or
    /// claim releases.
    pub fn mark_service_started(&self) {
        lock_state(&self.inner).service_started = true;
    }

    /// Whether a service has ever fully completed startup on this database. Distinct from
    /// [`ActiveServiceClaim::grants`], which counts every WON claim regardless of whether the
    /// caller's remaining startup work then succeeds.
    pub fn has_ever_started_service(&self) -> bool {
        lock_state(&self.inner).service_started
    }
}

/// The RAII release token for a held [`ActiveServiceClaim`]. Dropping it transitions the claim
/// active→false (idempotent; the monotonic grant count and recorded fingerprint are untouched), so a
/// subsequent [`ActiveServiceClaim::try_claim`] succeeds. `Send + Sync + 'static` — the future
/// `ExecutionService` (Slice 09c) holds this guard as a field of the shared `Arc<ExecutionService>`.
#[must_use = "dropping the guard releases the serving claim"]
pub struct ActiveServiceGuard {
    inner: Arc<Mutex<ClaimState>>,
}

impl std::fmt::Debug for ActiveServiceGuard {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // An opaque RAII release token; it exposes no state (its drop releases the claim). Kept
        // field-free so `Debug` acquires no lock.
        f.debug_struct("ActiveServiceGuard").finish()
    }
}

impl Drop for ActiveServiceGuard {
    fn drop(&mut self) {
        // Idempotent release: clear only the active flag. `grants` (monotonic) and the recorded
        // `fingerprint` are deliberately left in place, so introspection still reports the last
        // grant's fingerprint after release.
        lock_state(&self.inner).active = false;
    }
}

// Compile-time proof that both the claim and its guard are `Send + Sync + 'static` (Phase 5 Slice
// 09a): the claim lives in the facade's shared `Arc<FacadeInner>` and the guard becomes a field of
// the shared `Arc<ExecutionService>` (Slice 09c), so both must cross threads AND be shared behind an
// `Arc`. If a `!Send`/`!Sync`/non-`'static` field ever creeps in, this fails to compile rather than
// silently losing the guarantee (mirroring the `ReadTxn`/`CancellationToken` precedents).
const _: fn() = || {
    fn assert_send_sync_static<T: Send + Sync + 'static>() {}
    assert_send_sync_static::<ActiveServiceClaim>();
    assert_send_sync_static::<ActiveServiceGuard>();
};

#[cfg(test)]
mod phase5_tests {
    use super::*;
    use crate::error::ErrorCode;
    use std::sync::Barrier;
    use std::thread;

    #[test]
    fn claim_succeeds_once_and_refuses_a_second() {
        let claim = ActiveServiceClaim::new();
        assert!(!claim.is_active());
        assert_eq!(claim.fingerprint(), None);
        assert_eq!(claim.grants(), 0);

        let guard = claim.try_claim(42).expect("the first claim wins");
        assert!(claim.is_active());
        assert_eq!(claim.fingerprint(), Some(42));
        assert_eq!(claim.grants(), 1);

        // A second claim while active is refused with the concrete typed error, before allocating.
        let err = claim
            .try_claim(99)
            .expect_err("a second claim is refused while active");
        assert!(matches!(err, CoreError::AlreadyServing));
        assert_eq!(err.code(), ErrorCode::AlreadyServing);
        // A refusal never wins the transition, so it never grants and never overwrites the fingerprint.
        assert_eq!(claim.grants(), 1);
        assert_eq!(claim.fingerprint(), Some(42));

        drop(guard);
    }

    #[test]
    fn guard_drop_releases_the_claim_and_grants_are_monotonic() {
        let claim = ActiveServiceClaim::new();

        let guard = claim.try_claim(1).unwrap();
        assert!(claim.is_active());
        assert_eq!(claim.grants(), 1);

        // Deterministic RAII release: dropping the guard makes a subsequent claim succeed.
        drop(guard);
        assert!(!claim.is_active());
        // The fingerprint is retained after release (introspection), grants unchanged by the drop.
        assert_eq!(claim.fingerprint(), Some(1));
        assert_eq!(claim.grants(), 1);

        let guard2 = claim
            .try_claim(2)
            .expect("a fresh claim wins after release");
        assert!(claim.is_active());
        assert_eq!(claim.fingerprint(), Some(2));
        assert_eq!(
            claim.grants(),
            2,
            "grants is monotonic across claim→drop→claim"
        );
        drop(guard2);
    }

    #[test]
    fn barrier_driven_race_yields_exactly_one_winner() {
        const N: usize = 16;
        let claim = ActiveServiceClaim::new();
        let barrier = Arc::new(Barrier::new(N));
        let mut handles = Vec::new();
        for i in 0..N {
            let claim = claim.clone();
            let barrier = Arc::clone(&barrier);
            let fp = 1000 + i as u64;
            handles.push(thread::spawn(move || {
                barrier.wait(); // all threads race the claim at once
                claim.try_claim(fp).ok().map(|guard| (fp, guard))
            }));
        }
        // Collect ALL results first — this retains every winner's guard until every attempt has
        // completed, so a winner can never release early and let a loser win sequentially.
        let winners: Vec<(u64, ActiveServiceGuard)> = handles
            .into_iter()
            .filter_map(|h| h.join().unwrap())
            .collect();

        assert_eq!(
            winners.len(),
            1,
            "exactly one thread wins the idle→active transition"
        );
        let (winner_fp, _guard) = &winners[0];
        assert_eq!(claim.grants(), 1, "exactly one grant across the whole race");
        assert_eq!(
            claim.fingerprint(),
            Some(*winner_fp),
            "the recorded fingerprint is the winner's"
        );
        assert!(claim.is_active());
    }

    #[test]
    fn overflow_at_max_grants_returns_unchanged_and_never_claims() {
        let claim = ActiveServiceClaim::new();
        // Poke the private state to the boundary (this test is in-module).
        {
            let mut state = lock_state(&claim.inner);
            state.grants = u64::MAX;
        }
        let err = claim
            .try_claim(7)
            .expect_err("a claim at u64::MAX grants must overflow rather than wrap");
        assert!(matches!(err, CoreError::ArithmeticOverflow));
        assert_eq!(err.code(), ErrorCode::ArithmeticOverflow);
        // State UNCHANGED: still idle, no fingerprint recorded, grants still at the boundary — the
        // overflow was detected before any mutation, so no guard was ever handed out.
        assert!(!claim.is_active(), "overflow must leave the claim idle");
        assert_eq!(
            claim.fingerprint(),
            None,
            "overflow must not record a fingerprint"
        );
        assert_eq!(
            claim.grants(),
            u64::MAX,
            "overflow must not mutate the grant counter"
        );
    }

    #[test]
    fn claim_and_guard_are_send_sync_static() {
        fn assert_bounds<T: Send + Sync + 'static>() {}
        assert_bounds::<ActiveServiceClaim>();
        assert_bounds::<ActiveServiceGuard>();
    }
}
