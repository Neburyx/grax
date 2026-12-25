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
//! the inflight semaphore (`NoPermits` → typed `AdmissionFull`; `Closed` → `Internal`) → `checked_mul`
//! the channel-slot bytes (overflow → typed `ArithmeticOverflow`) → reserve them under
//! `MemoryOwner::OutputChannel`. Queue-full is checked BEFORE any memory is charged.
//!
//! **The query budget goes with the execution slot, not with the place in the queue.** The executor
//! calls [`AdmissionGate::reserve_query_budget`] once a read holds its execution permit, and the
//! reservation is given back with that permit, so at most `max_read_concurrency` streaming or
//! dispatch budgets exist at once. A waiting read and a finished, unread result hold none. (An admin
//! projection's budget goes with its result until the caller has encoded it.) A governor refusal is
//! a typed [`ServerReadError::Resource`] (an ADR-027 `ResourceLimit`), DISTINCT from the queue-full
//! `AdmissionFull`; the returning future drops the permit and every admission piece.
//!
//! **Cancellation-safety (BINDING #2).** The pieces [`AdmissionGate::admit`] returns
//! ([`AdmissionParts`]) plus the [`QueuedGuard`] are locals in `execute_read` through the
//! execution-permit wait; a future dropped while waiting drops them all — the inflight permit + the
//! channel-slot reservation release and `read_queue_depth` decrements — and tokio removes the cancelled waiter, so
//! the next FIFO waiter proceeds. No lock, no manual ticket table.

use std::collections::HashMap;
use std::mem::size_of;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use grax_core::{MemoryGovernor, MemoryOwner, Reservation, Value};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, TryAcquireError};

use crate::read_executor::{ServerReadError, ServerReadMessage};
use crate::writer::ChargedParams;

/// The bounded FIFO read-admission gate: the total-inflight semaphore, the queue-depth counter, and the
/// governor + per-query floor it charges when a read starts to execute. Owned by
/// [`ServerReadExecutor`](crate::read_executor).
pub(crate) struct AdmissionGate {
    /// Permits = `max_inflight_reads`. A read's `OwnedSemaphorePermit` (the inflight lease) is held for
    /// the whole read lifetime — queued + executing + until terminal consumption/handle drop — so this
    /// bounds QUEUED + ACTIVE, not the queue length. Deliberately no stored `max_inflight_reads` field:
    /// the value is needed only at construction (avoids a dead field under `-D warnings`).
    inflight: Arc<Semaphore>,
    /// Live count of reads admitted but NOT yet holding an execution permit (incl. the FIFO
    /// front waiting on it) — the `read_queue_depth` introspection value, maintained by [`QueuedGuard`].
    queue_depth: Arc<AtomicUsize>,
    /// A pointer-identical clone of `db.governor()` (the ONE shared budget, `is_same` true — never a
    /// second budget), for the channel-slot and query-budget reservations.
    governor: MemoryGovernor,
    /// The per-query memory floor reserved under `MemoryOwner::Query` when a read gets its execution
    /// permit (`ServerConfig::min_per_query_budget`).
    min_per_query_budget: usize,
}

/// The RAII pieces [`AdmissionGate::admit`] hands back: the inflight lease and an `Arc`-shared channel-slot reservation (`OutputChannel`). Held as `execute_read`
/// locals through the execution-permit wait, then split into the consumer-side [`AdmissionLease`] and
/// the sender-side slot share (moved into the blocking task).
pub(crate) struct AdmissionParts {
    inflight: OwnedSemaphorePermit,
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

    /// Consume into the consumer-side [`AdmissionLease`] (inflight lease + receiver-side slot share) held by the `ServerReadHandle` and released on terminal consumption/drop.
    pub(crate) fn into_lease(self) -> AdmissionLease {
        AdmissionLease {
            _inflight: self.inflight,
            _slot_res: self.slot_res,
        }
    }
}

/// The consumer-side admission lease held by the `ServerReadHandle`: dropping it releases the
/// inflight slot and the receiver-side channel-slot share. The handle drops it on terminal
/// consumption or with itself, except that a buffered answer takes it and keeps it until the answer
/// has been sent. Every field is held purely for its `Drop` (leading underscores).
pub(crate) struct AdmissionLease {
    _inflight: OwnedSemaphorePermit,
    _slot_res: Arc<Reservation>,
}

/// RAII queue-depth token: increments `read_queue_depth` on construction and decrements on drop. Held
/// as an `execute_read` local from just after admission until just after the execution permit is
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

    /// Charge an admitted read's parameters, for it to hold until it ends.
    pub(crate) fn charge_params(
        &self,
        params: HashMap<String, Value>,
    ) -> Result<ChargedParams, ServerReadError> {
        ChargedParams::new(&self.governor, params).map_err(ServerReadError::Resource)
    }

    /// The live `read_queue_depth` (admitted, no execution permit yet).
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

    /// Reserve the per-query `Query` floor, for a read that holds its execution permit.
    pub(crate) fn reserve_query_budget(&self) -> Result<Reservation, ServerReadError> {
        self.governor
            .try_reserve(MemoryOwner::Query, self.min_per_query_budget)
            .map_err(ServerReadError::Resource)
    }

    /// Admit one read: bound total in-flight, then reserve the channel-slot `OutputChannel` bytes, in
    /// that order (queue-full BEFORE memory). On any failure the already-taken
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
        // (2) Channel-slot bytes, overflow-checked (reachable — a config-accepted capacity up to
        //     Semaphore::MAX_PERMITS can overflow). On the `?` return, `inflight` rolls back.
        let slot_bytes = batch_channel_capacity
            .checked_mul(size_of::<ServerReadMessage>())
            .ok_or(ServerReadError::ArithmeticOverflow)?;
        let slot_res = self
            .governor
            .try_reserve(MemoryOwner::OutputChannel, slot_bytes)
            .map_err(ServerReadError::Resource)?;
        Ok(AdmissionParts {
            inflight,
            slot_res: Arc::new(slot_res),
        })
    }
}
