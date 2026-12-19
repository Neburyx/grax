//! Per-`Database` open-transaction registry (phase-1 items 6/11). Records handle kind / start
//! time / snapshot `commit_seq` and unregisters on drop — success, error, or panic-unwind, exactly
//! once. `max_open_read_txns` bounds concurrent read snapshots (checked, race-free
//! check-and-insert under one lock); write registration is unconditional — the `WriteGate` already
//! limits writers to one at a time — but shares the same registry so P7's exclusive-drain and
//! oldest-snapshot-age telemetry have one seam to read.
#![forbid(unsafe_code)]

use crate::StorageError;
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, AtomicU8, Ordering};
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
}

impl TxnRegistry {
    pub fn new(max_open_read_txns: u64) -> Self {
        TxnRegistry {
            next_id: AtomicU64::new(1),
            open: Mutex::new(HashMap::new()),
            max_open_read_txns,
            read_count: AtomicU64::new(0),
            maintenance: AtomicU8::new(MAINTENANCE_IDLE),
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
            if entry.kind == TxnKind::Read {
                self.read_count.fetch_sub(1, Ordering::Relaxed);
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
    /// [`MaintenanceHold::close_reads`]. `Err` carries what the registry saw when it refused.
    pub(crate) fn begin_maintenance(&self) -> Result<MaintenanceHold<'_>, ReadView> {
        let open = self.open.lock().unwrap();
        if self.maintenance.load(Ordering::Relaxed) != MAINTENANCE_IDLE {
            return Err(self.view_locked(&open));
        }
        self.maintenance
            .store(MAINTENANCE_ADMITTING, Ordering::Relaxed);
        Ok(MaintenanceHold { registry: self })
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

    fn set_maintenance(&self, state: u8) {
        let _open = self.open.lock().unwrap_or_else(PoisonError::into_inner);
        self.maintenance.store(state, Ordering::Relaxed);
    }
}

/// The open reads as one decision saw them.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct ReadView {
    /// Open reads, counting a reservation whose snapshot is not open yet.
    pub(crate) open_reads: u64,
    pub(crate) oldest_read_age: Option<Duration>,
}

/// The maintenance claim. Dropping it, on every route, lets a later run claim again.
pub(crate) struct MaintenanceHold<'a> {
    registry: &'a TxnRegistry,
}

impl MaintenanceHold<'_> {
    /// Refuses new reads from now on and reports the reads still open, under the lock that admits
    /// a read.
    pub(crate) fn close_reads(&self) -> ReadView {
        let open = self.registry.open.lock().unwrap();
        self.registry
            .maintenance
            .store(MAINTENANCE_READS_CLOSED, Ordering::Relaxed);
        self.registry.view_locked(&open)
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
        let view = hold.close_reads();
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
        hold.close_reads();
        hold.reopen_reads();
        let seen = reg.begin_maintenance().err().unwrap();
        assert_eq!(seen.open_reads, 1);
        assert!(seen.oldest_read_age.is_some());
        drop(hold);
        assert!(reg.begin_maintenance().is_ok());
    }
}
