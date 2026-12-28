//! Per-`Database` open-transaction registry (phase-1 items 6/11). Records handle kind / start
//! time / snapshot `commit_seq` and unregisters on drop — success, error, or panic-unwind, exactly
//! once. `max_open_read_txns` bounds concurrent read snapshots (checked, race-free
//! check-and-insert under one lock); write registration is unconditional — the `WriteGate` already
//! limits writers to one at a time — but shares the same registry so P7's exclusive-drain and
//! oldest-snapshot-age telemetry have one seam to read.
#![forbid(unsafe_code)]

use crate::StorageError;
use grax_core::{CancelWaker, CancellationToken};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicU8, Ordering};
use std::sync::{Mutex, PoisonError};
use std::time::{Duration, Instant};

const MAINTENANCE_IDLE: u8 = 0;
const MAINTENANCE_ADMITTING: u8 = 1;
const MAINTENANCE_READS_CLOSED: u8 = 2;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TxnKind {
    Read,
    Write,
}

struct Entry {
    kind: TxnKind,
    start: Instant,
    #[allow(dead_code)] // introspection only for now; P7 reads this for cache-coherence telemetry
    commit_seq: u64,
}

pub struct TxnRegistry {
    next_id: AtomicU64,
    open: Mutex<HashMap<u64, Entry>>,
    max_open_read_txns: u64,
    /// Mirrors the count of `Read` entries in `open`, maintained *only* while `open`'s lock is
    /// held (by `register`/`unregister`) so it never drifts out of sync with the map. Lets
    /// admission checks and read-count introspection be O(1) without scanning/filtering the whole
    /// handle map — `begin_read` calls this on every read-txn open, so under a server with
    /// hundreds of concurrent snapshots an O(n) scan-per-open would be a real hot-path cost.
    read_count: AtomicU64,
    /// Maintenance state; read and written only while `open` is locked.
    maintenance: AtomicU8,
    /// Set once, when the database is sealed for shutdown; read and written only while `open` is
    /// locked, so a claim, the closing of reads and a run's drop each see it or end before it.
    sealed: AtomicBool,
    /// Woken, with `open` held, when the open-read count reaches zero. Only the holder of the one
    /// maintenance claim waits on it, so it has at most one waiter.
    drained: CancelWaker,
    created: Instant,
    /// Nanoseconds after `created` at which the open-read count last reached zero; written only
    /// while `open` is locked and meaningful only while the count is zero.
    zero_since_nanos: AtomicU64,
    /// Times a drain wait was about to park, counted under `open`.
    #[cfg(any(test, feature = "fault-injection"))]
    drain_waits: AtomicU64,
    /// Run once by the next run whose drain wait ends drained.
    #[cfg(any(test, feature = "fault-injection"))]
    drain_hook: Mutex<Option<DrainHook>>,
}

#[cfg(any(test, feature = "fault-injection"))]
type DrainHook = Box<dyn FnOnce() + Send>;

impl TxnRegistry {
    pub fn new(max_open_read_txns: u64) -> Self {
        TxnRegistry {
            next_id: AtomicU64::new(1),
            open: Mutex::new(HashMap::new()),
            max_open_read_txns,
            read_count: AtomicU64::new(0),
            maintenance: AtomicU8::new(MAINTENANCE_IDLE),
            sealed: AtomicBool::new(false),
            drained: CancelWaker::new(),
            created: Instant::now(),
            zero_since_nanos: AtomicU64::new(0),
            #[cfg(any(test, feature = "fault-injection"))]
            drain_waits: AtomicU64::new(0),
            #[cfg(any(test, feature = "fault-injection"))]
            drain_hook: Mutex::new(None),
        }
    }

    /// An unlocked hint that a read slot is currently unavailable; it can be stale under races and
    /// has no production caller. The authoritative, race-free check is
    /// [`TxnRegistry::reserve_read`], which the snapshot lease path uses before it opens anything.
    /// O(1): reads the maintained counter, no lock, no scan.
    pub fn read_admission_would_block(&self) -> bool {
        self.read_count.load(Ordering::Relaxed) >= self.max_open_read_txns
    }

    /// O(1): reads the maintained counter, no lock, no scan.
    pub fn open_read_count(&self) -> u64 {
        self.read_count.load(Ordering::Relaxed)
    }

    /// Register a handle. For `Read`, checks the cap and inserts atomically under one lock
    /// (race-free even across threads, O(1) — no map scan); `Write` registration is
    /// unconditional.
    pub fn register(&self, kind: TxnKind, commit_seq: u64) -> Result<u64, StorageError> {
        let mut map = self.open.lock().unwrap();
        if kind == TxnKind::Read
            && self.read_count.load(Ordering::Relaxed) >= self.max_open_read_txns
        {
            return Err(StorageError::Busy {
                reason: format!("max_open_read_txns ({}) reached", self.max_open_read_txns),
            });
        }
        self.refuse_read_when_closed(kind)?;
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        map.insert(
            id,
            Entry {
                kind,
                start: Instant::now(),
                commit_seq,
            },
        );
        if kind == TxnKind::Read {
            // Still under `map`'s lock: serialized with every other register/unregister, so this
            // can never drift out of sync with the map's actual Read-entry count.
            self.read_count.fetch_add(1, Ordering::Relaxed);
        }
        Ok(id)
    }

    /// Reserve a read slot **before** a snapshot is opened (Slice 01 admission ordering,
    /// durability.md §5). Cap-checked and inserted atomically under one lock — the authoritative,
    /// race-free admission step, so concurrent callers can never transiently open more snapshots
    /// than `max_open_read_txns`. The `commit_seq` is a placeholder until
    /// [`TxnRegistry::record_commit_seq`] fills it in once the snapshot is open. The caller must
    /// release the slot with [`TxnRegistry::unregister`] if it then fails to complete the lease.
    pub fn reserve_read(&self) -> Result<u64, StorageError> {
        let mut map = self.open.lock().unwrap();
        if self.read_count.load(Ordering::Relaxed) >= self.max_open_read_txns {
            return Err(StorageError::Busy {
                reason: format!("max_open_read_txns ({}) reached", self.max_open_read_txns),
            });
        }
        self.refuse_read_when_closed(TxnKind::Read)?;
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        map.insert(
            id,
            Entry {
                kind: TxnKind::Read,
                start: Instant::now(),
                commit_seq: 0,
            },
        );
        // Still under `map`'s lock: serialized with every register/unregister (never drifts).
        self.read_count.fetch_add(1, Ordering::Relaxed);
        Ok(id)
    }

    /// Fill in the visible `commit_seq` for a reserved read slot, once its snapshot is open. A no-op
    /// if the slot was already released (defensive; the lease path never does this).
    pub fn record_commit_seq(&self, id: u64, commit_seq: u64) {
        let mut map = self.open.lock().unwrap();
        if let Some(entry) = map.get_mut(&id) {
            entry.commit_seq = commit_seq;
        }
    }

    pub fn unregister(&self, id: u64) {
        let mut map = self.open.lock().unwrap();
        if let Some(entry) = map.remove(&id) {
            if entry.kind == TxnKind::Read && self.read_count.fetch_sub(1, Ordering::Relaxed) == 1 {
                let nanos = u64::try_from(self.created.elapsed().as_nanos()).unwrap_or(u64::MAX);
                self.zero_since_nanos.store(nanos, Ordering::Relaxed);
                self.drained.wake();
            }
        }
    }

    /// Age of the oldest currently-open **read** snapshot (P7's exclusive-drain seam).
    pub fn oldest_read_age(&self) -> Option<Duration> {
        self.open
            .lock()
            .unwrap()
            .values()
            .filter(|e| e.kind == TxnKind::Read)
            .map(|e| e.start.elapsed())
            .max()
    }

    /// True if a write handle is currently registered (P7's exclusive-drain seam).
    pub fn write_active(&self) -> bool {
        self.open
            .lock()
            .unwrap()
            .values()
            .any(|e| e.kind == TxnKind::Write)
    }
}

impl TxnRegistry {
    fn refuse_read_when_closed(&self, kind: TxnKind) -> Result<(), StorageError> {
        if kind == TxnKind::Read
            && self.maintenance.load(Ordering::Relaxed) == MAINTENANCE_READS_CLOSED
        {
            return Err(StorageError::Busy {
                reason: "maintenance is running: new reads are refused".to_owned(),
            });
        }
        Ok(())
    }

    /// Claims the one maintenance slot. Reads stay admitted until
    /// [`MaintenanceHold::close_reads`].
    pub(crate) fn begin_maintenance(&self) -> Result<MaintenanceHold<'_>, ClaimRefused> {
        let open = self.open.lock().unwrap();
        // Before the claim: a refusal for an occupied slot invites a retry, which a sealed
        // database can never satisfy.
        if self.sealed.load(Ordering::Relaxed) {
            return Err(ClaimRefused::Sealed);
        }
        if self.maintenance.load(Ordering::Relaxed) != MAINTENANCE_IDLE {
            return Err(ClaimRefused::Claimed(self.view_locked(&open)));
        }
        self.maintenance
            .store(MAINTENANCE_ADMITTING, Ordering::Relaxed);
        Ok(MaintenanceHold { registry: self })
    }

    /// Drain waits that went to park so far. A waiter counted here has decided to wait, and a wake
    /// sent from now on is remembered until it parks.
    #[cfg(any(test, feature = "fault-injection"))]
    pub(crate) fn drain_waits(&self) -> u64 {
        let _open = self.open.lock().unwrap();
        self.drain_waits.load(Ordering::Relaxed)
    }

    #[cfg(any(test, feature = "fault-injection"))]
    pub(crate) fn set_drain_hook(&self, hook: DrainHook) {
        *self.drain_hook.lock().unwrap() = Some(hook);
    }

    /// Runs the armed hook, if any, holding no lock.
    #[cfg(any(test, feature = "fault-injection"))]
    pub(crate) fn run_drain_hook(&self) {
        let hook = self.drain_hook.lock().unwrap().take();
        if let Some(hook) = hook {
            hook();
        }
    }

    /// Keeps the registry locked until the guard drops, so that a test can stop a caller there.
    #[cfg(test)]
    pub(crate) fn lock_for_test(&self) -> impl Drop + '_ {
        self.open.lock().unwrap()
    }

    /// The open reads now, without changing admission.
    pub(crate) fn view(&self) -> ReadView {
        let open = self.open.lock().unwrap();
        self.view_locked(&open)
    }

    fn view_locked(&self, open: &HashMap<u64, Entry>) -> ReadView {
        ReadView {
            open_reads: self.read_count.load(Ordering::Relaxed),
            oldest_read_age: open
                .values()
                .filter(|entry| entry.kind == TxnKind::Read)
                .map(|entry| entry.start.elapsed())
                .max(),
        }
    }

    /// Whether new reads are refused for maintenance now.
    pub(crate) fn reads_held(&self) -> bool {
        let _open = self.open.lock().unwrap_or_else(PoisonError::into_inner);
        self.maintenance.load(Ordering::Relaxed) == MAINTENANCE_READS_CLOSED
    }

    /// Marks the database as shutting down; there is no way back.
    pub(crate) fn seal(&self) {
        let _open = self.open.lock().unwrap_or_else(PoisonError::into_inner);
        self.sealed.store(true, Ordering::Relaxed);
    }

    pub(crate) fn sealed(&self) -> bool {
        let _open = self.open.lock().unwrap_or_else(PoisonError::into_inner);
        self.sealed.load(Ordering::Relaxed)
    }

    fn set_maintenance(&self, state: u8) {
        let _open = self.open.lock().unwrap_or_else(PoisonError::into_inner);
        // Reads closed under a seal stay closed and the claim stays held: neither a reopen nor the
        // claim's drop changes the state.
        if self.sealed.load(Ordering::Relaxed)
            && self.maintenance.load(Ordering::Relaxed) == MAINTENANCE_READS_CLOSED
        {
            return;
        }
        self.maintenance.store(state, Ordering::Relaxed);
    }
}

/// Why the maintenance slot was not claimed.
#[derive(Debug)]
pub(crate) enum ClaimRefused {
    /// The database is sealed for shutdown, whether or not the slot is taken.
    Sealed,
    /// Another run holds the slot; what the registry saw when it refused.
    Claimed(ReadView),
}

/// The open reads as one decision saw them.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct ReadView {
    /// Open reads, counting a reservation whose snapshot is not open yet.
    pub(crate) open_reads: u64,
    pub(crate) oldest_read_age: Option<Duration>,
}

/// How a wait for the open reads ended.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Drain {
    Drained,
    /// The deadline passed first. The age is that of the oldest read still open, or `None` when the
    /// last read ended after the deadline.
    Expired {
        oldest_read_age: Option<Duration>,
    },
    /// The caller's token was cancelled first.
    Cancelled,
}

/// The maintenance claim. Dropping it, on every route, lets a later run claim again.
pub(crate) struct MaintenanceHold<'a> {
    registry: &'a TxnRegistry,
}

impl MaintenanceHold<'_> {
    /// Refuses new reads from now on and reports the reads still open, under the lock that admits
    /// a read. `None`, with nothing changed, on a sealed database: a run that has not refused
    /// reads by then never does.
    pub(crate) fn close_reads(&self) -> Option<ReadView> {
        let open = self.registry.open.lock().unwrap();
        if self.registry.sealed.load(Ordering::Relaxed) {
            return None;
        }
        self.registry
            .maintenance
            .store(MAINTENANCE_READS_CLOSED, Ordering::Relaxed);
        Some(self.registry.view_locked(&open))
    }

    /// Waits until no read is open, until `deadline` (never, for `None`) or until `stop` is
    /// cancelled, which wins over the other two. The last read counts as ended in time only if it
    /// ended at or before the deadline, however late this call observes it.
    pub(crate) fn wait_reads_drained(
        &self,
        deadline: Option<Instant>,
        stop: Option<&CancellationToken>,
    ) -> Drain {
        let registry = self.registry;
        // Subscribed before the first look at the token, so a cancellation cannot be missed.
        let _subscription = stop.map(|stop| stop.subscribe(registry.drained.clone()));
        loop {
            let open = registry.open.lock().unwrap();
            if stop.is_some_and(CancellationToken::is_cancelled) {
                return Drain::Cancelled;
            }
            if registry.read_count.load(Ordering::Relaxed) == 0 {
                let ended = registry.created
                    + Duration::from_nanos(registry.zero_since_nanos.load(Ordering::Relaxed));
                return match deadline {
                    Some(deadline) if ended > deadline => Drain::Expired {
                        oldest_read_age: None,
                    },
                    _ => Drain::Drained,
                };
            }
            let left = deadline.map(|deadline| deadline.saturating_duration_since(Instant::now()));
            if left.is_some_and(|left| left.is_zero()) {
                return Drain::Expired {
                    oldest_read_age: registry.view_locked(&open).oldest_read_age,
                };
            }
            #[cfg(any(test, feature = "fault-injection"))]
            registry.drain_waits.fetch_add(1, Ordering::Relaxed);
            drop(open);
            registry.drained.wait(left);
        }
    }

    /// Admits reads again while the claim stays held.
    pub(crate) fn reopen_reads(&self) {
        self.registry.set_maintenance(MAINTENANCE_ADMITTING);
    }
}

impl Drop for MaintenanceHold<'_> {
    fn drop(&mut self) {
        self.registry.set_maintenance(MAINTENANCE_IDLE);
    }
}

#[cfg(test)]
mod phase5_tests {
    use super::*;

    #[test]
    fn read_admission_caps_and_is_race_free_under_one_lock() {
        let reg = TxnRegistry::new(2);
        let a = reg.register(TxnKind::Read, 0).unwrap();
        let _b = reg.register(TxnKind::Read, 0).unwrap();
        assert!(reg.register(TxnKind::Read, 0).is_err());
        reg.unregister(a);
        assert!(reg.register(TxnKind::Read, 0).is_ok());
    }

    #[test]
    fn reserve_read_is_cap_checked_and_releases_exactly_once() {
        let reg = TxnRegistry::new(1);
        let a = reg.reserve_read().unwrap();
        assert_eq!(reg.open_read_count(), 1);
        // at cap → Busy, *before* any snapshot is opened (the caller never opens a read txn).
        assert!(matches!(reg.reserve_read(), Err(StorageError::Busy { .. })));
        assert_eq!(reg.open_read_count(), 1);
        // recording the commit_seq is metadata only; it never changes the count.
        reg.record_commit_seq(a, 42);
        assert_eq!(reg.open_read_count(), 1);
        // unregister releases exactly once; a second unregister of the same id is a no-op (no
        // double-decrement / underflow), matching the RAII-guard + lease-drop ordering.
        reg.unregister(a);
        assert_eq!(reg.open_read_count(), 0);
        reg.unregister(a);
        assert_eq!(reg.open_read_count(), 0);
        // the freed slot is reusable.
        let _b = reg.reserve_read().unwrap();
        assert_eq!(reg.open_read_count(), 1);
    }

    #[test]
    fn write_registration_is_unconditional() {
        let reg = TxnRegistry::new(0); // even a zero read cap never blocks writes
        assert!(reg.register(TxnKind::Write, 0).is_ok());
        assert!(reg.write_active());
    }

    #[test]
    fn maintained_read_count_tracks_map_through_mixed_read_write_churn() {
        let reg = TxnRegistry::new(10);
        assert_eq!(reg.open_read_count(), 0);

        let r1 = reg.register(TxnKind::Read, 0).unwrap();
        let w1 = reg.register(TxnKind::Write, 0).unwrap(); // writes must not affect read_count
        let r2 = reg.register(TxnKind::Read, 0).unwrap();
        assert_eq!(reg.open_read_count(), 2);

        reg.unregister(w1); // unregistering a write must not affect read_count
        assert_eq!(reg.open_read_count(), 2);

        reg.unregister(r1);
        assert_eq!(reg.open_read_count(), 1);
        reg.unregister(r2);
        assert_eq!(reg.open_read_count(), 0);
    }

    #[test]
    fn both_admission_routes_admit_reads_until_the_close_and_after_a_reopen() {
        let reg = TxnRegistry::new(8);
        let hold = reg.begin_maintenance().unwrap();
        let reserved = reg.reserve_read().unwrap();
        let registered = reg.register(TxnKind::Read, 0).unwrap();
        let view = hold.close_reads().unwrap();
        assert_eq!(view.open_reads, 2);
        assert!(view.oldest_read_age.is_some());
        assert!(matches!(reg.reserve_read(), Err(StorageError::Busy { .. })));
        assert!(matches!(
            reg.register(TxnKind::Read, 0),
            Err(StorageError::Busy { .. })
        ));
        assert!(reg.register(TxnKind::Write, 0).is_ok());
        hold.reopen_reads();
        reg.unregister(reserved);
        reg.unregister(registered);
        assert!(reg.reserve_read().is_ok());
        assert!(reg.register(TxnKind::Read, 0).is_ok());
    }

    #[test]
    fn the_claim_outlives_reopened_reads_and_ends_on_drop() {
        let reg = TxnRegistry::new(8);
        let hold = reg.begin_maintenance().unwrap();
        let _read = reg.reserve_read().unwrap();
        hold.close_reads().unwrap();
        hold.reopen_reads();
        let Err(ClaimRefused::Claimed(seen)) = reg.begin_maintenance() else {
            panic!("the slot was free");
        };
        assert_eq!(seen.open_reads, 1);
        assert!(seen.oldest_read_age.is_some());
        drop(hold);
        assert!(reg.begin_maintenance().is_ok());
    }

    const WITHIN: Duration = Duration::from_secs(10);

    /// A claim whose reads are closed with one reserved read open.
    fn closed_with_one_read(reg: &TxnRegistry) -> (MaintenanceHold<'_>, u64) {
        let hold = reg.begin_maintenance().unwrap();
        let read = reg.reserve_read().unwrap();
        assert_eq!(hold.close_reads().unwrap().open_reads, 1);
        (hold, read)
    }

    #[test]
    fn a_read_that_ended_before_the_deadline_drains_though_observed_after_it() {
        let reg = TxnRegistry::new(8);
        let (hold, read) = closed_with_one_read(&reg);
        reg.unregister(read);
        // Taken after the read ended, so the read ended at or before it; then the clock is spun
        // past it, so the deadline has passed when the wait looks.
        let deadline = Instant::now();
        while Instant::now() <= deadline {
            std::hint::spin_loop();
        }
        assert_eq!(
            hold.wait_reads_drained(Some(deadline), None),
            Drain::Drained
        );
        assert_eq!(hold.wait_reads_drained(None, None), Drain::Drained);
    }

    #[test]
    fn a_read_that_ends_after_the_deadline_is_expired_without_an_age() {
        let reg = TxnRegistry::new(8);
        let (hold, read) = closed_with_one_read(&reg);
        let deadline = Instant::now();
        while Instant::now() <= deadline {
            std::hint::spin_loop();
        }
        reg.unregister(read);
        assert_eq!(
            hold.wait_reads_drained(Some(deadline), None),
            Drain::Expired {
                oldest_read_age: None
            }
        );
    }

    #[test]
    fn an_open_read_at_the_deadline_is_expired_with_its_age() {
        let reg = TxnRegistry::new(8);
        let (hold, _read) = closed_with_one_read(&reg);
        let drain = hold.wait_reads_drained(Some(Instant::now()), None);
        assert!(matches!(
            drain,
            Drain::Expired {
                oldest_read_age: Some(_)
            }
        ));
        assert_eq!(reg.open_read_count(), 1);
    }

    #[test]
    fn the_last_read_ending_wakes_a_parked_waiter_with_or_without_a_deadline() {
        // Polling the count takes the registry lock, so a waiter that parked holding it would
        // block the polling thread: the watchdog is a thread that takes no lock.
        let (finished, finished_rx) = std::sync::mpsc::channel();
        let body = std::thread::spawn(move || {
            for deadline in [Some(Instant::now() + 6 * WITHIN), None] {
                let reg = TxnRegistry::new(8);
                let (hold, read) = closed_with_one_read(&reg);
                let (done, done_rx) = std::sync::mpsc::channel();
                std::thread::scope(|scope| {
                    scope.spawn(|| done.send(hold.wait_reads_drained(deadline, None)));
                    // A waiter the count reports has decided to wait; a later wake is remembered.
                    let watchdog = Instant::now() + WITHIN;
                    while reg.drain_waits() == 0 && Instant::now() < watchdog {
                        std::thread::yield_now();
                    }
                    let parked = reg.drain_waits() > 0;
                    // The read ends, and a waiter that missed it is woken again, before any
                    // assertion can unwind into the scope's join.
                    reg.unregister(read);
                    let drain = done_rx.recv_timeout(WITHIN);
                    reg.drained.wake();
                    assert!(parked, "the waiter never parked");
                    assert_eq!(drain, Ok(Drain::Drained));
                });
            }
            let _ = finished.send(());
        });
        if finished_rx.recv_timeout(3 * WITHIN) == Err(std::sync::mpsc::RecvTimeoutError::Timeout) {
            panic!("the drain wait test hung");
        }
        if let Err(failure) = body.join() {
            std::panic::resume_unwind(failure);
        }
    }

    /// A sealed database grants no claim again, so no caller can tell the two states apart; the
    /// seal is still not to hold what it does not have to.
    #[test]
    fn a_seal_keeps_closed_reads_and_nothing_else_of_a_claim() {
        let reg = TxnRegistry::new(1);
        let hold = reg.begin_maintenance().ok().unwrap();
        reg.seal();
        drop(hold);
        assert_eq!(reg.maintenance.load(Ordering::Relaxed), MAINTENANCE_IDLE);

        let reg = TxnRegistry::new(1);
        let hold = reg.begin_maintenance().ok().unwrap();
        assert!(hold.close_reads().is_some());
        reg.seal();
        hold.reopen_reads();
        assert!(reg.reads_held());
        drop(hold);
        assert!(reg.reads_held());
    }
}
