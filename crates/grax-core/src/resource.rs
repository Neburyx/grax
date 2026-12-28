//! Per-`Database` memory governor (ADR-058). Engine-wide across one database's subsystems — **not**
//! a process-global static — and optionally injectable to share one ceiling across databases.
//!
//! The governor tracks **budgeted** memory (it does not intercept every allocator call). A
//! [`Reservation`] is a non-cloneable, `Send + 'static` RAII token that releases on drop.

use crate::error::ResourceLimit;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

/// The subsystem a reservation belongs to. Fixed classes reserve at startup and are not
/// reclaimable by Grax; elastic classes reserve-before-grow and release on drop.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum MemoryOwner {
    // ---- fixed (startup) ----
    StoreCache,
    Dictionaries,
    Logging,
    ServerChannels,
    // ---- elastic (per-query/operator) ----
    Query,
    OutputChannel,
    CacheBuild,
    WriteOverlay,
    EffectSet,
    EagerFrontier,
    DetachStaging,
    JobStaging,
    /// One queued writer waiting for the shared `WriteGate` (Phase 5 Slice 03, durability.md §5,
    /// ADR-025). Reserved before a waiter is published into the gate queue and released the instant it
    /// stops waiting (acquire, cancel, deadline, admission failure, error, or unwind); an immediate
    /// acquisition never charges it.
    WriteWaiter,
    /// One `ApplyUnwind` operator instance's own source-value reservation (ADR-084, R13) — distinct
    /// from `EagerFrontier`/`Query` so UNWIND's own byte accounting is independently observable via
    /// `MemoryGovernor::in_use_by`, mirroring `ApplySeek`'s own dedicated `EagerFrontier` attribution
    /// precedent (sub-slice 3c); see `cap.a4.unwind.limits`.
    Unwind,
}

const N_OWNERS: usize = 14;

impl MemoryOwner {
    #[inline]
    fn index(self) -> usize {
        self as usize
    }

    /// Fixed owners reserve at startup and are not dynamically reclaimable by Grax.
    pub fn is_fixed(self) -> bool {
        matches!(
            self,
            MemoryOwner::StoreCache
                | MemoryOwner::Dictionaries
                | MemoryOwner::Logging
                | MemoryOwner::ServerChannels
        )
    }
}

#[derive(Debug)]
struct GovInner {
    cap: usize,
    used: AtomicUsize,
    per_owner: [AtomicUsize; N_OWNERS],
    peak: AtomicUsize,
    peak_per_owner: [AtomicUsize; N_OWNERS],
}

impl GovInner {
    /// Books a grant already added to `used`, which reached `total` by it.
    fn record_grant(&self, owner: MemoryOwner, bytes: usize, total: usize) {
        self.peak.fetch_max(total, Ordering::AcqRel);
        let i = owner.index();
        let held = self.per_owner[i].fetch_add(bytes, Ordering::AcqRel) + bytes;
        self.peak_per_owner[i].fetch_max(held, Ordering::AcqRel);
    }

    /// The owner's count goes down before the total, so the owners never add up to more than
    /// `used` and no owner's peak can pass the cap.
    fn release(&self, owner: MemoryOwner, bytes: usize) {
        self.per_owner[owner.index()].fetch_sub(bytes, Ordering::AcqRel);
        self.used.fetch_sub(bytes, Ordering::AcqRel);
    }
}

/// A per-`Database` memory governor. Cloning shares the same ceiling (inject one clone into each
/// database to share a process ceiling; otherwise each database owns its own).
#[derive(Clone)]
pub struct MemoryGovernor(Arc<GovInner>);

impl MemoryGovernor {
    /// Create a governor with a fixed byte ceiling.
    pub fn new(cap_bytes: usize) -> Self {
        MemoryGovernor(Arc::new(GovInner {
            cap: cap_bytes,
            used: AtomicUsize::new(0),
            per_owner: std::array::from_fn(|_| AtomicUsize::new(0)),
            peak: AtomicUsize::new(0),
            peak_per_owner: std::array::from_fn(|_| AtomicUsize::new(0)),
        }))
    }

    /// The configured ceiling in bytes.
    pub fn cap(&self) -> usize {
        self.0.cap
    }

    /// Whether `self` and `other` are the **same** governor instance — sharing one `Arc<GovInner>`
    /// (one ceiling, one set of counters) — by pointer identity, never a value/ceiling comparison
    /// (two independent governors with equal caps are still distinct). Lets a reused governor's
    /// identity be proven on the public surface (Phase 5 Slice 09a): the service clones the
    /// database-owned governor and later proves `service_gov.is_same(db.governor())`, so it provably
    /// never creates a second budget. Does not expose the private inner `Arc`.
    pub fn is_same(&self, other: &MemoryGovernor) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }

    /// Total currently-reserved bytes across all owners.
    pub fn in_use(&self) -> usize {
        self.0.used.load(Ordering::Acquire)
    }

    /// Currently-reserved bytes for one owner (introspection).
    pub fn in_use_by(&self, owner: MemoryOwner) -> usize {
        self.0.per_owner[owner.index()].load(Ordering::Acquire)
    }

    /// The highest the charged total has reached since this governor was made, which can include
    /// bytes a concurrent release had not finished returning. Releasing never lowers it.
    pub fn peak(&self) -> usize {
        self.0.peak.load(Ordering::Acquire)
    }

    /// The highest one owner's own count has reached since this governor was made. It is a
    /// separate counter from the total, so it need not agree with [`Self::peak`] even when only
    /// one owner is in use.
    pub fn peak_by(&self, owner: MemoryOwner) -> usize {
        self.0.peak_per_owner[owner.index()].load(Ordering::Acquire)
    }

    /// Reserve `bytes`. On success returns an RAII [`Reservation`]; on failure the counters are
    /// left unchanged (checked arithmetic, atomic).
    pub fn try_reserve(
        &self,
        owner: MemoryOwner,
        bytes: usize,
    ) -> Result<Reservation, ResourceLimit> {
        let total = self.raw_grow(owner, bytes)?;
        self.0.record_grant(owner, bytes, total);
        Ok(Reservation {
            inner: self.0.clone(),
            owner,
            bytes,
        })
    }

    /// CAS the global total up by `bytes`, refusing (unchanged) if it would exceed the cap.
    /// Returns the total it reached.
    fn raw_grow(&self, owner: MemoryOwner, bytes: usize) -> Result<usize, ResourceLimit> {
        let g = &self.0;
        let mut cur = g.used.load(Ordering::Acquire);
        loop {
            let next = cur
                .checked_add(bytes)
                .filter(|n| *n <= g.cap)
                .ok_or(ResourceLimit {
                    owner,
                    requested: bytes,
                    in_use: cur,
                    cap: g.cap,
                })?;
            match g
                .used
                .compare_exchange_weak(cur, next, Ordering::AcqRel, Ordering::Acquire)
            {
                Ok(_) => return Ok(next),
                Err(actual) => cur = actual,
            }
        }
    }
}

/// A live memory reservation. Non-cloneable (double-release resistant by construction);
/// `Send + 'static`; releases its bytes on drop.
pub struct Reservation {
    inner: Arc<GovInner>,
    owner: MemoryOwner,
    bytes: usize,
}

impl Reservation {
    /// The owner class of this reservation.
    pub fn owner(&self) -> MemoryOwner {
        self.owner
    }

    /// Currently-held bytes.
    pub fn bytes(&self) -> usize {
        self.bytes
    }

    /// Grow this reservation by `additional` bytes. On failure the reservation is unchanged.
    pub fn try_grow(&mut self, additional: usize) -> Result<(), ResourceLimit> {
        let g = &self.inner;
        let mut cur = g.used.load(Ordering::Acquire);
        let total = loop {
            let next =
                cur.checked_add(additional)
                    .filter(|n| *n <= g.cap)
                    .ok_or(ResourceLimit {
                        owner: self.owner,
                        requested: additional,
                        in_use: cur,
                        cap: g.cap,
                    })?;
            match g
                .used
                .compare_exchange_weak(cur, next, Ordering::AcqRel, Ordering::Acquire)
            {
                Ok(_) => break next,
                Err(actual) => cur = actual,
            }
        };
        g.record_grant(self.owner, additional, total);
        self.bytes += additional;
        Ok(())
    }

    /// Moves up to `bytes` of what this one holds to `to`, a reservation of the same owner from
    /// the same governor. Nothing is released or charged, so it cannot be refused.
    pub fn hand_over(&mut self, to: &mut Reservation, bytes: usize) {
        assert!(Arc::ptr_eq(&self.inner, &to.inner) && self.owner == to.owner);
        let moved = bytes.min(self.bytes);
        self.bytes -= moved;
        to.bytes += moved;
    }

    /// Shrink this reservation by `bytes` (saturating at 0).
    pub fn shrink(&mut self, bytes: usize) {
        let drop_by = bytes.min(self.bytes);
        self.inner.release(self.owner, drop_by);
        self.bytes -= drop_by;
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        if self.bytes > 0 {
            self.inner.release(self.owner, self.bytes);
        }
    }
}

#[cfg(test)]
mod phase5_tests {
    use super::*;

    #[test]
    fn raii_reserve_grow_release() {
        let g = MemoryGovernor::new(1000);
        let fixed = g.try_reserve(MemoryOwner::StoreCache, 600).unwrap();
        assert_eq!(g.in_use(), 600);
        let mut q = g.try_reserve(MemoryOwner::Query, 200).unwrap();
        assert!(q.try_grow(150).is_ok()); // 950
        assert!(q.try_grow(100).is_err()); // 1050 > cap, rejected & unchanged
        assert_eq!(g.in_use(), 950);
        assert!(g.try_reserve(MemoryOwner::Query, 5000).is_err()); // over-cap up front
        assert_eq!(g.in_use(), 950);
        drop(q);
        assert_eq!(g.in_use(), 600); // back to fixed, no leak
        drop(fixed);
        assert_eq!(g.in_use(), 0);
    }

    #[test]
    fn per_owner_introspection() {
        let g = MemoryGovernor::new(1000);
        let _a = g.try_reserve(MemoryOwner::Logging, 100).unwrap();
        let _b = g.try_reserve(MemoryOwner::Query, 50).unwrap();
        let _c = g.try_reserve(MemoryOwner::Unwind, 25).unwrap();
        assert_eq!(g.in_use_by(MemoryOwner::Logging), 100);
        assert_eq!(g.in_use_by(MemoryOwner::Query), 50);
        assert_eq!(
            g.in_use_by(MemoryOwner::Unwind),
            25,
            "Unwind's own byte accounting is independent of Query/Logging"
        );
    }

    #[test]
    fn peaks_follow_grants_and_survive_release() {
        let g = MemoryGovernor::new(1000);
        assert_eq!((g.peak(), g.peak_by(MemoryOwner::Query)), (0, 0));
        let mut q = g.try_reserve(MemoryOwner::Query, 300).unwrap();
        assert_eq!((g.peak(), g.peak_by(MemoryOwner::Query)), (300, 300));
        q.try_grow(200).unwrap();
        assert_eq!((g.peak(), g.peak_by(MemoryOwner::Query)), (500, 500));
        q.shrink(400);
        assert_eq!((g.peak(), g.peak_by(MemoryOwner::Query)), (500, 500));
        drop(q);
        assert_eq!((g.peak(), g.peak_by(MemoryOwner::Query)), (500, 500));

        let _log = g.try_reserve(MemoryOwner::Logging, 100).unwrap();
        assert_eq!((g.peak(), g.peak_by(MemoryOwner::Logging)), (500, 100));
        let mut q = g.try_reserve(MemoryOwner::Query, 450).unwrap();
        assert_eq!((g.peak(), g.peak_by(MemoryOwner::Query)), (550, 500));
        assert!(q.try_grow(451).is_err());
        assert!(g.try_reserve(MemoryOwner::Unwind, 451).is_err());
        assert_eq!(g.peak(), 550);
        assert_eq!(g.peak_by(MemoryOwner::Query), 500);
        assert_eq!(g.peak_by(MemoryOwner::Unwind), 0);
    }

    #[test]
    fn concurrent_peaks_stay_within_cap_and_cover_each_holding() {
        use std::thread;
        const OWNER: MemoryOwner = MemoryOwner::Query;
        let g = MemoryGovernor::new(300);
        let handles: Vec<_> = (0..8)
            .map(|_| {
                let g = g.clone();
                thread::spawn(move || {
                    for _ in 0..100_000 {
                        if let Ok(mut r) = g.try_reserve(OWNER, 100) {
                            let _ = r.try_grow(100);
                            assert!(g.peak() >= r.bytes());
                            assert!(g.peak_by(OWNER) >= r.bytes());
                        }
                    }
                })
            })
            .collect();
        for h in handles {
            h.join().unwrap();
        }
        assert_eq!(g.in_use(), 0);
        assert!(g.peak() <= g.cap(), "total peak {}", g.peak());
        assert!(
            g.peak_by(OWNER) <= g.cap(),
            "owner peak {}",
            g.peak_by(OWNER)
        );
    }

    #[test]
    fn unwind_owner_reserve_grow_release() {
        let g = MemoryGovernor::new(1000);
        let fixed = g.try_reserve(MemoryOwner::StoreCache, 600).unwrap();
        assert_eq!(g.in_use(), 600);
        let mut u = g.try_reserve(MemoryOwner::Unwind, 200).unwrap();
        assert!(u.try_grow(150).is_ok()); // 950
        assert!(u.try_grow(100).is_err()); // 1050 > cap, rejected & unchanged
        assert_eq!(g.in_use(), 950);
        assert_eq!(g.in_use_by(MemoryOwner::Unwind), 350);
        u.shrink(300); // 650 -- the per-row release a nested UNWIND evaluation performs; see `cap.a4.unwind.limits`.
        assert_eq!(u.bytes(), 50);
        assert_eq!(g.in_use(), 650);
        assert_eq!(g.in_use_by(MemoryOwner::Unwind), 50);
        drop(u);
        assert_eq!(g.in_use(), 600, "back to fixed, no leak");
        assert_eq!(g.in_use_by(MemoryOwner::Unwind), 0);
        drop(fixed);
        assert_eq!(g.in_use(), 0);
    }

    #[test]
    fn unwind_owner_is_not_fixed() {
        assert!(!MemoryOwner::Unwind.is_fixed());
    }

    #[test]
    fn reservation_is_send_and_static() {
        fn assert_send<T: Send + 'static>() {}
        assert_send::<Reservation>();
        assert_send::<MemoryGovernor>();
    }

    #[test]
    fn governor_identity_is_pointer_based_not_value_based() {
        let g = MemoryGovernor::new(1000);
        let clone = g.clone();
        assert!(
            g.is_same(&clone),
            "clones share one Arc<GovInner> — same identity"
        );
        assert!(clone.is_same(&g), "is_same is symmetric");
        // Two independent governors with the *same* cap are still distinct identities.
        let other = MemoryGovernor::new(1000);
        assert!(
            !g.is_same(&other),
            "independent governors are never the same identity"
        );
        assert!(!other.is_same(&g));
    }

    #[test]
    fn concurrent_total_never_exceeds_cap() {
        use std::thread;
        let g = MemoryGovernor::new(1000);
        let mut handles = Vec::new();
        for _ in 0..8 {
            let g = g.clone();
            handles.push(thread::spawn(move || {
                for _ in 0..10_000 {
                    if let Ok(r) = g.try_reserve(MemoryOwner::Query, 100) {
                        assert!(g.in_use() <= 1000);
                        drop(r);
                    }
                }
            }));
        }
        for h in handles {
            h.join().unwrap();
        }
        assert_eq!(g.in_use(), 0);
    }
}
