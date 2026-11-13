//! The bounded FIFO read-admission front (Phase 5 Slice 10b) — the RAII gate/lease/queue-guard the
//! [`ServerReadExecutor`](crate::read_executor) uses BEFORE it acquires an execution permit.
//!
//! This module is **crate-private** and holds ONLY admission primitives — it is NOT a second executor
//! and NOT a public bypass. `ServerReadExecutor::execute_read` calls [`AdmissionGate::admit`] first,
//! then wraps the (unchanged 10a) execution path.
//!
//! **What admission bounds (BINDING #1).** [`AdmissionGate`] holds a
//! `tokio::sync::Semaphore(max_inflight_reads)` whose `OwnedSemaphorePermit` (the inflight lease) spans
//! the WHOLE read lifetime — queued + executing + until **terminal consumption or handle drop** — so
//! `max_inflight_reads` caps QUEUED + ACTIVE reads together, not the queue length. FIFO ordering of
//! queued reads is provided by the executor's fair execution `Semaphore` (queued reads wait on
//! `acquire_owned`), so there is no external ticket queue and no lock.
//!
//! **Admission order + rollback.** [`AdmissionGate::admit`] performs, in order: `try_acquire_owned` on
//! the inflight semaphore (`NoPermits` → typed `AdmissionFull`; `Closed` → `Internal`) → reserve
//! `min_per_query_budget` under `MemoryOwner::Query` → `checked_mul` the channel-slot bytes (overflow →
//! typed `ArithmeticOverflow`) → reserve them under `MemoryOwner::OutputChannel`. Queue-full is checked
//! BEFORE any memory is charged; every failure `?`-returns and the already-acquired RAII locals (the
//! inflight permit, the first `Reservation`) drop, rolling everything back. A governor refusal is a
//! typed [`ServerReadError::Resource`] (an ADR-027 `ResourceLimit`), DISTINCT from the queue-full
//! `AdmissionFull`.
//!
//! **Cancellation-safety (BINDING #2).** The pieces [`AdmissionGate::admit`] returns
//! ([`AdmissionParts`]) plus the [`QueuedGuard`] are locals in `execute_read` through the
//! execution-permit wait; a future dropped while waiting drops them all — the inflight permit + both
//! reservations release and `read_queue_depth` decrements — and tokio removes the cancelled waiter, so
//! the next FIFO waiter proceeds. No lock, no manual ticket table.

use std::mem::size_of;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use grax_core::{MemoryGovernor, MemoryOwner, Reservation};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, TryAcquireError};

use crate::read_executor::{ServerReadError, ServerReadMessage};

/// The bounded FIFO read-admission gate: the total-inflight semaphore, the queue-depth counter, and the
/// governor + per-query floor it charges at admission. Owned by
/// [`ServerReadExecutor`](crate::read_executor).
pub(crate) struct AdmissionGate {
    /// Permits = `max_inflight_reads`. A read's `OwnedSemaphorePermit` (the inflight lease) is held for
    /// the whole read lifetime — queued + executing + until terminal consumption/handle drop — so this
    /// bounds QUEUED + ACTIVE, not the queue length. Deliberately no stored `max_inflight_reads` field:
    /// the value is needed only at construction (avoids a dead field under `-D warnings`).
    inflight: Arc<Semaphore>,
    /// Live count of reads admitted+reserved but NOT yet holding an execution permit (incl. the FIFO
    /// front waiting on it) — the `read_queue_depth` introspection value, maintained by [`QueuedGuard`].
    queue_depth: Arc<AtomicUsize>,
    /// A pointer-identical clone of `db.governor()` (the ONE shared budget, `is_same` true — never a
    /// second budget), for admission-time reservations.
    governor: MemoryGovernor,
    /// The per-query memory floor reserved under `MemoryOwner::Query` at admission
    /// (`ServerConfig::min_per_query_budget`).
    min_per_query_budget: usize,
}

/// The RAII pieces [`AdmissionGate::admit`] hands back: the inflight lease, the per-query `Query`
/// reservation, and an `Arc`-shared channel-slot reservation (`OutputChannel`). Held as `execute_read`
/// locals through the execution-permit wait, then split into the consumer-side [`AdmissionLease`] and
/// the sender-side slot share (moved into the blocking task).
pub(crate) struct AdmissionParts {
    inflight: OwnedSemaphorePermit,
    query_res: Reservation,
    /// The channel-slot reservation. Shared across the two channel endpoints via `Arc` so it releases
    /// only when BOTH the sender (task) and receiver (handle) shares drop ("held while either endpoint
    /// is alive").
    slot_res: Arc<Reservation>,
}

impl AdmissionParts {
    /// A sender-side channel-slot share, moved into the blocking task's `ChannelChunkSink` (released
    /// when the drive ends). Exactly one such clone is taken per read (the other share is the receiver
    /// side in [`AdmissionLease`]).
    pub(crate) fn sender_slot_share(&self) -> Arc<Reservation> {
        Arc::clone(&self.slot_res)
    }

    /// Consume into the consumer-side [`AdmissionLease`] (inflight lease + `Query` floor + receiver-side
    /// slot share) held by the `ServerReadHandle` and released on terminal consumption/drop.
    pub(crate) fn into_lease(self) -> AdmissionLease {
        AdmissionLease {
            _inflight: self.inflight,
            _query_res: self.query_res,
            _slot_res: self.slot_res,
        }
    }

    /// Consume into just the per-query `Query` [`Reservation`], DROPPING the inflight lease and the
    /// channel-slot `OutputChannel` share (Phase 5 Slice 18.1). A governed admin read
    /// ([`crate::read_executor::ServerReadExecutor::execute_admin_read`]) holds no long-lived streaming
    /// handle and buffers no batches, so it needs neither the inflight slot nor the channel-slot share
    /// once execution begins — but the `Query` reservation must travel with the owned result and
    /// release only when the caller drops it post-encode (ADR-058). This yields exactly that
    /// reservation, which the projection then `try_grow`s to cover the owned job/name bytes.
    pub(crate) fn into_query_reservation(self) -> Reservation {
        // `self.inflight` (the inflight semaphore permit) and `self.slot_res` (the `OutputChannel`
        // share) drop here as `self` is consumed; only `query_res` is returned.
        self.query_res
    }
}

/// The consumer-side admission lease held by the `ServerReadHandle`: dropping it (on terminal
/// consumption OR handle drop) releases the inflight slot, the per-query `Query` floor, and the
/// receiver-side channel-slot share. Every field is held purely for its `Drop` (leading underscores).
pub(crate) struct AdmissionLease {
    _inflight: OwnedSemaphorePermit,
    _query_res: Reservation,
    _slot_res: Arc<Reservation>,
}

/// RAII queue-depth token: increments `read_queue_depth` on construction and decrements on drop. Held
/// as an `execute_read` local from just after the reservations until just after the execution permit is
/// acquired (or until the future is dropped while waiting) — so `read_queue_depth` counts exactly the
/// admitted-but-not-executing reads, including the FIFO front waiting on the permit.
pub(crate) struct QueuedGuard(Arc<AtomicUsize>);

impl QueuedGuard {
    pub(crate) fn new(counter: Arc<AtomicUsize>) -> Self {
        counter.fetch_add(1, Ordering::Relaxed);
        QueuedGuard(counter)
    }
}

impl Drop for QueuedGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

impl AdmissionGate {
    /// Build the gate: an inflight semaphore of `max_inflight_reads` permits, a zeroed queue-depth
    /// counter, the pointer-identical `governor` clone, and the `min_per_query_budget` floor.
    /// `max_inflight_reads` is validated (non-zero, within `Semaphore::MAX_PERMITS`) by
    /// [`ServerConfig::validate`](crate::ServerConfig::validate) before construction.
    pub(crate) fn new(
        max_inflight_reads: usize,
        governor: MemoryGovernor,
        min_per_query_budget: usize,
    ) -> Self {
        AdmissionGate {
            inflight: Arc::new(Semaphore::new(max_inflight_reads)),
            queue_depth: Arc::new(AtomicUsize::new(0)),
            governor,
            min_per_query_budget,
        }
    }

    /// The live `read_queue_depth` (admitted+reserved, no execution permit yet).
    pub(crate) fn queue_depth(&self) -> usize {
        self.queue_depth.load(Ordering::Relaxed)
    }

    /// Test-only: the number of free inflight slots (for rollback assertions — a failed `admit` must
    /// leave this unchanged).
    #[cfg(test)]
    pub(crate) fn inflight_available(&self) -> usize {
        self.inflight.available_permits()
    }

    /// A clone of the queue-depth counter for a [`QueuedGuard`] to maintain.
    pub(crate) fn queue_depth_counter(&self) -> Arc<AtomicUsize> {
        Arc::clone(&self.queue_depth)
    }

    /// Admit one read: bound total in-flight, then reserve the per-query `Query` floor + the channel-slot
    /// `OutputChannel` bytes, in that order (queue-full BEFORE memory). On any failure the already-taken
    /// RAII locals drop, rolling everything back; returns a typed [`ServerReadError`]
    /// (`AdmissionFull`/`Resource`/`ArithmeticOverflow`/`Internal`). Does NOT touch the execution permit
    /// or the `read_queue_depth` counter — those are the executor's (`QueuedGuard` + the execution
    /// semaphore, which provide the FIFO wait).
    pub(crate) fn admit(
        &self,
        batch_channel_capacity: usize,
    ) -> Result<AdmissionParts, ServerReadError> {
        // (1) Total-inflight slot, non-blocking. `NoPermits` = the cap is full → typed AdmissionFull; a
        //     closed semaphore is NOT evidence the cap is full → Internal (there is no shutdown in 10b).
        let inflight = Arc::clone(&self.inflight)
            .try_acquire_owned()
            .map_err(|e| match e {
                TryAcquireError::NoPermits => ServerReadError::AdmissionFull,
                TryAcquireError::Closed => ServerReadError::Internal,
            })?;
        // (2) Per-query `Query` floor. A governor refusal is a typed ResourceLimit (NOT "busy"). On the
        //     `?` return, `inflight` drops → the slot rolls back.
        let query_res = self
            .governor
            .try_reserve(MemoryOwner::Query, self.min_per_query_budget)
            .map_err(ServerReadError::Resource)?;
        // (3) Channel-slot bytes, overflow-checked (reachable — a config-accepted capacity up to
        //     Semaphore::MAX_PERMITS can overflow). On the `?` return, `query_res` + `inflight` roll back.
        let slot_bytes = batch_channel_capacity
            .checked_mul(size_of::<ServerReadMessage>())
            .ok_or(ServerReadError::ArithmeticOverflow)?;
        let slot_res = self
            .governor
            .try_reserve(MemoryOwner::OutputChannel, slot_bytes)
            .map_err(ServerReadError::Resource)?;
        Ok(AdmissionParts {
            inflight,
            query_res,
            slot_res: Arc::new(slot_res),
        })
    }
}
