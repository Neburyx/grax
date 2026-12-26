//! [`ServerConfig`] — the transport-neutral server tuning surface plus its pure,
//! reject-before-serving validation (Phase 5 Slice 09b).
//!
//! Slice 09 established ADR-070 memory/read-cap validation; later slices activated the remaining
//! execution bounds. S3a-c adds the programmatic query-deadline policy and shared normalizer.
//! Transport/listener configuration (sockets, routes, `allow_insecure_remote`) remains separate.

use std::time::Duration;

use grax_core::{Deadline, ErrorCode};

/// The upper bound accepted for [`ServerConfig::max_write_queue_depth`] (Slice 11b). The writer lane's
/// submission queue is a `std::sync::mpsc::sync_channel(max_write_queue_depth)`; there is no
/// tokio-imposed maximum (unlike the read semaphores), so the lane pins its own sane ceiling and
/// rejects anything larger up front. 2^20 queued writes is far beyond any reasonable single-node
/// backpressure point while still ruling out an absurd value.
const MAX_WRITE_QUEUE_DEPTH: usize = 1 << 20;

/// FNV-1a-64 offset basis (Slice 09 ruling #6).
const FNV_OFFSET_BASIS: u64 = 0xcbf2_9ce4_8422_2325;
/// FNV-1a-64 prime (Slice 09 ruling #6).
const FNV_PRIME: u64 = 0x0000_0100_0000_01b3;

/// The reason when `max_read_concurrency == 0` — a zero-permit semaphore would make every
/// `acquire_owned().await` wait forever (Slice 10a). A distinct `&'static str` (never interpolated).
const REASON_ZERO_READ_CONCURRENCY: &str = "max_read_concurrency must be greater than zero";
/// The reason when `batch_channel_capacity == 0` — a zero-capacity bounded `tokio::sync::mpsc`
/// channel panics on construction (Slice 10a).
const REASON_ZERO_BATCH_CAPACITY: &str = "batch_channel_capacity must be greater than zero";
/// The reason when `max_batch_bytes == 0` — no row fits, so every read would be refused.
const REASON_ZERO_BATCH_BYTES: &str = "max_batch_bytes must be greater than zero";
/// The reason when `slow_client_timeout` is zero — a read would be cancelled the first time its row
/// channel is full, however fast the client.
const REASON_ZERO_SLOW_CLIENT_TIMEOUT: &str = "slow_client_timeout must be greater than zero";
/// The reason when `max_inflight_reads == 0` — a zero-permit admission semaphore would reject every
/// read (Slice 10b).
const REASON_ZERO_INFLIGHT: &str = "max_inflight_reads must be greater than zero";
/// The reason when `max_write_queue_depth == 0` — the writer lane's submission queue is a
/// `std::sync::mpsc::sync_channel(max_write_queue_depth)`, and a **zero**-capacity `sync_channel` is a
/// *rendezvous* channel (a `try_send` succeeds only when a receiver is already blocked in `recv`), so a
/// bounded FIFO submission would reject virtually every write. Rejected up front so the lane never
/// constructs a rendezvous channel (Slice 11b). A distinct `&'static str` (never interpolated).
const REASON_ZERO_WRITE_QUEUE: &str = "max_write_queue_depth must be greater than zero";
/// The reason when `max_write_queue_depth` exceeds [`MAX_WRITE_QUEUE_DEPTH`] — an absurd bound is
/// rejected up front rather than reserving a pathologically large submission queue (Slice 11b).
const REASON_WRITE_QUEUE_TOO_LARGE: &str =
    "max_write_queue_depth exceeds the writer lane submission-queue maximum";
/// The reason when `max_write_batch_size == 0` (write-coalescing Story 2) — the writer lane's
/// opportunistic drain (`drain_coalescible_batch`, `writer.rs`) treats this as its size cap; zero
/// would make every drain stop immediately after the triggering job, silently disabling coalescing
/// rather than making the intent ("no batching") explicit and validated.
const REASON_ZERO_WRITE_BATCH: &str = "max_write_batch_size must be greater than zero";
/// The reason when `max_write_batch_size` exceeds `max_write_queue_depth` (write-coalescing Story 2)
/// — a batch cap larger than the submission queue it drains from can never be reached in practice
/// and signals a misconfigured pair of knobs rather than a meaningful larger ceiling.
const REASON_WRITE_BATCH_EXCEEDS_QUEUE: &str =
    "max_write_batch_size must not exceed max_write_queue_depth";
/// The reason when `max_inflight_reads` exceeds `tokio::sync::Semaphore::MAX_PERMITS` — rejected up
/// front rather than letting the admission `Semaphore` constructor panic (Slice 10b).
const REASON_INFLIGHT_TOO_LARGE: &str =
    "max_inflight_reads exceeds tokio::sync::Semaphore::MAX_PERMITS";
/// The reason when `max_read_concurrency` exceeds tokio's semaphore permit maximum
/// (`tokio::sync::Semaphore::MAX_PERMITS`) — rejected up front rather than letting the `Semaphore`
/// constructor panic (Slice 10a).
const REASON_READ_CONCURRENCY_TOO_LARGE: &str =
    "max_read_concurrency exceeds tokio::sync::Semaphore::MAX_PERMITS";
/// The reason when `batch_channel_capacity` exceeds the bounded-`mpsc` capacity maximum (also
/// `tokio::sync::Semaphore::MAX_PERMITS`, the channel's internal permit bound) — rejected up front
/// rather than letting the channel constructor panic (Slice 10a).
const REASON_BATCH_CAPACITY_TOO_LARGE: &str =
    "batch_channel_capacity exceeds tokio's bounded-channel maximum";
/// The reason attached to [`grax::Error::InvalidServerConfig`] when `max_read_concurrency` exceeds
/// the database's `max_open_read_txns`. A distinct `&'static str` (never interpolated) so the
/// read-cap-first ordering is observable at the call site.
const REASON_READ_CAP: &str = "max_read_concurrency exceeds the database's max_open_read_txns";
/// The reason when `max_read_concurrency * min_per_query_budget` overflows `usize` (checked_mul).
const REASON_BUDGET_OVERFLOW: &str = "read-concurrency budget overflow";
/// The reason when summing the memory terms (`store_cache + fixed_floors + write_lane +
/// concurrency`) overflows `usize` (any checked_add site).
const REASON_FLOOR_OVERFLOW: &str = "memory floor sum overflow";
/// The reason when the (non-overflowing) required floor exceeds `total_ceiling` — ADR-070's
/// concurrency-covering inequality is unfunded.
const REASON_UNFUNDED: &str =
    "unfunded read concurrency: total_ceiling < store_cache + fixed_floors + write_lane \
                               + max_read_concurrency * min_per_query_budget";
const REASON_ZERO_DEFAULT_QUERY_DEADLINE: &str = "default_query_deadline must be greater than zero";
const REASON_ZERO_MAX_QUERY_DEADLINE: &str = "max_query_deadline must be greater than zero";
const REASON_FRACTIONAL_QUERY_DEADLINE: &str =
    "query deadline policy must use exact whole milliseconds";
const REASON_QUERY_DEADLINE_TOO_LARGE: &str =
    "query deadline policy exceeds the u64 millisecond maximum";
pub(crate) const REASON_INVERTED_QUERY_DEADLINE: &str =
    "default_query_deadline must not exceed max_query_deadline";

/// The transport-neutral server tuning surface (Phase 5 Slice 09b). Constructed by a host embedding
/// the server; validated once, before serving, against the database's fixed capacity via
/// [`ServerConfig::validate`].
///
/// Derives exactly `Clone` + `Debug` (Slice 09 ruling #6): no `PartialEq`/`Eq`/`Copy` — equality and
/// stable identity across configs are expressed through the deterministic [`ServerConfig::fingerprint`]
/// rather than field-wise `PartialEq`, and it is intentionally not `Copy` (it carries no `Copy` API
/// contract).
#[derive(Clone, Debug)]
pub struct ServerConfig {
    /// The semaphore bound on concurrent `spawn_blocking` read executions (P0B). **Validated** in
    /// Slice 09: it must not exceed the database's `max_open_read_txns`, and it is a term in ADR-070's
    /// concurrency-covering memory inequality.
    pub max_read_concurrency: usize,
    /// The bound on TOTAL in-flight reads — queued, actively executing, or holding a buffered answer
    /// not yet sent: the FIFO admission cap enforced by the bounded admission gate (Slice 10b).
    /// **Validated** intrinsically (non-zero, within `tokio::sync::Semaphore::MAX_PERMITS`;
    /// `< max_read_concurrency` is allowed).
    pub max_inflight_reads: usize,
    /// The per-query memory budget, in bytes. **Validated** in Slice 09 as the multiplicand of the
    /// ADR-070 concurrency-covering term (`max_read_concurrency * min_per_query_budget`).
    pub min_per_query_budget: usize,
    /// The bound on queued writes on the single writer lane (Slice 11). Defined-not-used in Slice 09.
    pub max_write_queue_depth: usize,
    /// The writer lane's opportunistic-drain size cap:
    /// a pure backstop, never a trigger — it only ever
    /// *limits* how large a single physical commit's coalesced batch may grow, it never adds
    /// latency the way a debounce/max-wait would (this design deliberately has no such timer).
    /// **Validated**: non-zero and no larger than `max_write_queue_depth`.
    pub max_write_batch_size: usize,
    /// The bound on the query registry's **retained** tier: the time-windowed idempotency cache of
    /// already-terminal queries (kept from the moment each finishes for the larger of
    /// `max_query_deadline` and 300s, plus 60s: 360s by default. A client waits by the deadline it
    /// asked for, even where the server cut it shorter, and its retry with the same handle must be
    /// refused rather than re-executed), as distinct from
    /// `max_inflight_reads` + `max_write_queue_depth`, which bound *concurrent in-flight* queries — a completely different
    /// quantity (this one is an arrival-rate-times-retention-duration size, not a concurrency size).
    /// Exceeding this evicts a retained entry rather than refusing a new registration (queries that
    /// could not have written go first, oldest first, then the rest): a brand-new query must never be
    /// refused merely because the cache of already-completed queries is full (see `crate::query_registry::RegistryInner::retained_capacity`'s doc comment for the
    /// defect this fixes). No validation floor: `0` is a legitimate, if extreme, "never retain"
    /// configuration — it neither deadlocks nor panics anything, unlike the zero-checked fields above.
    pub max_retained_queries: usize,
    /// The per-query batch-channel capacity for streamed row batches: the bounded row channel's depth
    /// (Slice 10a) AND the multiplicand of the Slice-10b channel-slot memory reservation
    /// (`batch_channel_capacity * size_of::<ServerReadMessage>()` under `OutputChannel`). Validated
    /// intrinsically (non-zero, within tokio's bounded-channel maximum).
    pub batch_channel_capacity: usize,
    /// The maximum serialized batch size, in bytes (Slice 15/wire). Defined-not-used in Slice 09.
    pub max_batch_bytes: usize,
    /// How long a response may wait for its client to take more of it before the read is released
    /// and, where nothing more is taken, the connection closed. For a read handle consumed
    /// directly, how long its row channel may stay full before the read is cancelled.
    pub slow_client_timeout: Duration,
    /// The programmatic deadline applied when a query request supplies no explicit duration.
    /// S3a-e/S3a-f later map validated `grax.toml` schema-v1 input onto this already-live field.
    pub default_query_deadline: Duration,
    /// The programmatic maximum accepted from any transport before policy clamping.
    /// S3a-e/S3a-f later own its config-file representation and precedence.
    pub max_query_deadline: Duration,
}

impl Default for ServerConfig {
    /// The shipped defaults (Slice 09 ruling #6). These are the exact values the fingerprint oracle
    /// and the default-funded validation test are pinned against — do not change without re-pinning
    /// both.
    // `1 * 1024 * 1024` is the ruling-#6 pinned expression for 1 MiB, kept in that form so it reads
    // parallel to the `16 * 1024 * 1024` line above; the leading `1 *` is deliberate, not an
    // identity-op mistake.
    #[allow(clippy::identity_op)]
    fn default() -> Self {
        ServerConfig {
            max_read_concurrency: 8,
            max_inflight_reads: 256,
            min_per_query_budget: 16 * 1024 * 1024,
            max_write_queue_depth: 256,
            // An order of magnitude below max_write_queue_depth
            // (mirroring how that field's own default is framed relative to MAX_WRITE_QUEUE_DEPTH),
            // landing inside the measured sweet spot -- most of the available per-edge byte
            // reduction is already captured by a batch this size, and the worst-case added
            // latency at this cap stays in the tens of milliseconds, not seconds.
            max_write_batch_size: 32,
            // 100_000 entries over the default 360s retention is reached at about 278 query
            // completions/sec, sustained. Above that rate the retained tier's own capacity (not the
            // clock) narrows the idempotency window: reads and requests that never ran lose it first,
            // and statements the writer queue accepted only once they alone exceed the same rate.
            // Overflow evicts and never refuses a new query. A full tier costs roughly 75 MB.
            max_retained_queries: 100_000,
            batch_channel_capacity: 8,
            max_batch_bytes: 1 * 1024 * 1024,
            slow_client_timeout: Duration::from_secs(30),
            default_query_deadline: Duration::from_secs(30),
            max_query_deadline: Duration::from_secs(300),
        }
    }
}

impl ServerConfig {
    /// Reject-before-serving validation against the database's fixed capacity (ADR-070). Checks, in
    /// order:
    ///
    /// 0. **intrinsic runtime bounds** (Slice 10a/10b) — capacity-independent knobs that would deadlock
    ///    or panic a tokio constructor: `max_read_concurrency` must be non-zero (a zero-permit semaphore
    ///    would make every `acquire_owned().await` wait forever) and within
    ///    `tokio::sync::Semaphore::MAX_PERMITS`; `batch_channel_capacity` must be non-zero (a
    ///    zero-capacity bounded `mpsc` panics on construction) and within tokio's bounded-channel
    ///    maximum; `max_inflight_reads` (Slice 10b) must be non-zero (a zero-permit admission semaphore
    ///    rejects every read) and within `Semaphore::MAX_PERMITS` — but `max_inflight_reads <
    ///    max_read_concurrency` is ALLOWED (the inflight cap just becomes the tighter bound);
    ///    `max_write_queue_depth` (Slice 11b) must be non-zero (a zero-capacity `sync_channel` is a
    ///    rendezvous channel, so bounded FIFO write submission would reject nearly every write) and
    ///    within [`MAX_WRITE_QUEUE_DEPTH`]; `max_batch_bytes` and `slow_client_timeout` must be non-zero
    ///    (zero would refuse every row, or cancel a read at its first full channel). Checked FIRST so a structurally-broken knob is a clean
    ///    `InvalidServerConfig` regardless of capacity, never a later runtime panic.
    /// 1. **deadline policy** — default and maximum must be nonzero, exact whole milliseconds,
    ///    losslessly representable as `u64` milliseconds, and ordered default <= maximum.
    /// 2. **read cap** — `max_read_concurrency` must not exceed the database's `max_open_read_txns` (at
    ///    most that many concurrent read snapshots may be open). Run before the memory check so a
    ///    read-cap breach is reported as such even when the memory arithmetic would also fail/overflow.
    /// 3. **concurrency-covering memory inequality** (ADR-070) — `total_ceiling >= store_cache +
    ///    fixed_floors + write_lane + max_read_concurrency * min_per_query_budget`, fully overflow-checked
    ///    (`checked_mul` for the concurrency term; `checked_add` for each floor sum). Equality passes
    ///    (an exactly-funded config is valid).
    ///
    /// Every failure is a [`grax::Error::InvalidServerConfig`] carrying a fixed `&'static str` reason
    /// (config knobs are not secrets, so no value is interpolated — ADR-038); its
    /// [`grax::Error::code`] is [`grax::ErrorCode::InvalidConfiguration`].
    pub fn validate(&self, cap: &grax::DatabaseCapacity) -> grax::Result<()> {
        // (0) intrinsic runtime bounds (Slice 10a) — capacity-independent; checked first so a knob that
        //     would deadlock the semaphore or panic a tokio constructor is a clean rejection.
        if self.max_read_concurrency == 0 {
            return Err(grax::Error::InvalidServerConfig(
                REASON_ZERO_READ_CONCURRENCY,
            ));
        }
        if self.max_read_concurrency > tokio::sync::Semaphore::MAX_PERMITS {
            return Err(grax::Error::InvalidServerConfig(
                REASON_READ_CONCURRENCY_TOO_LARGE,
            ));
        }
        if self.batch_channel_capacity == 0 {
            return Err(grax::Error::InvalidServerConfig(REASON_ZERO_BATCH_CAPACITY));
        }
        if self.batch_channel_capacity > tokio::sync::Semaphore::MAX_PERMITS {
            return Err(grax::Error::InvalidServerConfig(
                REASON_BATCH_CAPACITY_TOO_LARGE,
            ));
        }
        // `max_inflight_reads` (the Slice 10b bounded FIFO admission cap): reject zero (a zero-permit
        // admission semaphore rejects every read) and over-tokio-max (the `Semaphore` constructor would
        // panic). Deliberately NOT rejected: `max_inflight_reads < max_read_concurrency` — that is
        // coherent (the inflight cap just becomes the tighter bound; effective active concurrency is
        // `min(max_inflight_reads, max_read_concurrency)`).
        if self.max_inflight_reads == 0 {
            return Err(grax::Error::InvalidServerConfig(REASON_ZERO_INFLIGHT));
        }
        if self.max_inflight_reads > tokio::sync::Semaphore::MAX_PERMITS {
            return Err(grax::Error::InvalidServerConfig(REASON_INFLIGHT_TOO_LARGE));
        }
        // `max_write_queue_depth` (the Slice 11b bounded FIFO writer-lane submission queue): reject zero
        // (a zero-capacity `sync_channel` is a rendezvous channel — `try_send` would almost always fail,
        // so bounded FIFO submission would reject nearly every write) and over the lane's own sane
        // maximum. Capacity-independent, so it belongs with the other intrinsic runtime bounds here.
        if self.max_write_queue_depth == 0 {
            return Err(grax::Error::InvalidServerConfig(REASON_ZERO_WRITE_QUEUE));
        }
        if self.max_write_queue_depth > MAX_WRITE_QUEUE_DEPTH {
            return Err(grax::Error::InvalidServerConfig(
                REASON_WRITE_QUEUE_TOO_LARGE,
            ));
        }
        // `max_write_batch_size` (write-coalescing Story 2): reject zero (silently disables
        // coalescing rather than expressing "no batching" explicitly) and over the submission
        // queue's own depth (a cap the drain can never reach is a misconfiguration, not a valid
        // larger ceiling). Capacity-independent, so it belongs with the other intrinsic bounds here.
        if self.max_write_batch_size == 0 {
            return Err(grax::Error::InvalidServerConfig(REASON_ZERO_WRITE_BATCH));
        }
        if self.max_write_batch_size > self.max_write_queue_depth {
            return Err(grax::Error::InvalidServerConfig(
                REASON_WRITE_BATCH_EXCEEDS_QUEUE,
            ));
        }
        if self.max_batch_bytes == 0 {
            return Err(grax::Error::InvalidServerConfig(REASON_ZERO_BATCH_BYTES));
        }
        if self.slow_client_timeout.is_zero() {
            return Err(grax::Error::InvalidServerConfig(
                REASON_ZERO_SLOW_CLIENT_TIMEOUT,
            ));
        }
        self.validate_query_deadline_policy()?;
        // (a) read cap — checked FIRST among the capacity-dependent checks so its distinct reason wins
        //     over any memory-calc failure.
        if self.max_read_concurrency as u64 > cap.max_open_read_txns {
            return Err(grax::Error::InvalidServerConfig(REASON_READ_CAP));
        }
        // (b) ADR-070 concurrency-covering inequality, overflow-checked; equality passes.
        let concurrency = self
            .max_read_concurrency
            .checked_mul(self.min_per_query_budget)
            .ok_or(grax::Error::InvalidServerConfig(REASON_BUDGET_OVERFLOW))?;
        let required = cap
            .store_cache
            .checked_add(cap.fixed_floors)
            .and_then(|x| x.checked_add(cap.write_lane))
            .and_then(|x| x.checked_add(concurrency))
            .ok_or(grax::Error::InvalidServerConfig(REASON_FLOOR_OVERFLOW))?;
        if required > cap.total_ceiling {
            return Err(grax::Error::InvalidServerConfig(REASON_UNFUNDED));
        }
        Ok(())
    }

    pub(crate) fn validate_query_deadline_policy(&self) -> grax::Result<()> {
        let default_ms = validate_policy_duration(
            self.default_query_deadline,
            REASON_ZERO_DEFAULT_QUERY_DEADLINE,
        )?;
        let max_ms =
            validate_policy_duration(self.max_query_deadline, REASON_ZERO_MAX_QUERY_DEADLINE)?;
        if default_ms > max_ms {
            return Err(grax::Error::InvalidServerConfig(
                REASON_INVERTED_QUERY_DEADLINE,
            ));
        }
        Ok(())
    }

    /// A stable, deterministic diagnostic fingerprint of this configuration (Slice 09 ruling #6).
    ///
    /// Hand-rolled FNV-1a-64 (offset basis `0xcbf29ce484222325`, prime `0x100000001b3`) over the
    /// canonical byte stream of all eleven fields **in declaration order**: each `usize` as its
    /// `u64` little-endian 8 bytes, then each `Duration` as `as_secs()` (`u64` LE, 8 bytes) followed
    /// by `subsec_nanos()` (`u32` LE, 4 bytes) — 100 bytes total. Deliberately NOT `DefaultHasher`
    /// (whose output is unspecified and unstable across toolchains). This is a pure diagnostic
    /// identity; it never participates in claim admission (that is 09c's concern).
    ///
    /// `max_retained_queries` was added after the original nine-field/84-byte pinning (Slice 09
    /// ruling #6); `max_write_batch_size` (write-coalescing Story 2) after that, at ten fields/92
    /// bytes. Each is a real concurrency/capacity-shaping knob (see its own doc comment), so it
    /// belongs in this diagnostic identity like every other field here, not left out because it
    /// arrived later. The pinned constant in `phase5_config.rs` was recomputed and re-pinned
    /// alongside this change, not hand-derived — see that test's own comment.
    pub fn fingerprint(&self) -> u64 {
        let mut hash = FNV_OFFSET_BASIS;
        // The eight `usize` fields, declaration order, each as u64 LE (8 bytes).
        for field in [
            self.max_read_concurrency as u64,
            self.max_inflight_reads as u64,
            self.min_per_query_budget as u64,
            self.max_write_queue_depth as u64,
            self.max_write_batch_size as u64,
            self.max_retained_queries as u64,
            self.batch_channel_capacity as u64,
            self.max_batch_bytes as u64,
        ] {
            hash = fnv1a(hash, &field.to_le_bytes());
        }
        for duration in [
            self.slow_client_timeout,
            self.default_query_deadline,
            self.max_query_deadline,
        ] {
            hash = fnv1a(hash, &duration.as_secs().to_le_bytes());
            hash = fnv1a(hash, &duration.subsec_nanos().to_le_bytes());
        }
        hash
    }

    pub(crate) fn normalize_query_deadline(
        &self,
        requested_ms: Option<u64>,
    ) -> Result<NormalizedQueryDeadline, ErrorCode> {
        let default_ms = policy_duration_millis(self.default_query_deadline)
            .map_err(|_| ErrorCode::InvalidArgument)?;
        let max_ms = policy_duration_millis(self.max_query_deadline)
            .map_err(|_| ErrorCode::InvalidArgument)?;
        let requested = match requested_ms {
            Some(0) => return Err(ErrorCode::InvalidArgument),
            Some(value) => Some(value),
            None => None,
        };
        let source_ms = requested.unwrap_or(default_ms);
        let effective_ms = source_ms.min(max_ms);
        let deadline = Deadline::after(Duration::from_millis(effective_ms));
        if deadline.instant().is_none() {
            return Err(ErrorCode::InvalidArgument);
        }
        Ok(NormalizedQueryDeadline {
            requested_ms: requested,
            effective_ms,
            clamped: requested.is_some_and(|value| value > max_ms),
            deadline,
        })
    }
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct NormalizedQueryDeadline {
    // `effective_ms`/`clamped` are now genuine production response inputs (S3a-c Story 15's
    // `WireEffectiveDeadline` projection in `http.rs`'s `admitted_terminal_envelope`).
    // `WireEffectiveDeadline` carries no requested-value field, so `requested_ms` has no production
    // consumer yet — read only by this module's and `grpc.rs`'s own dual-source-parity tests.
    #[allow(dead_code)]
    pub(crate) requested_ms: Option<u64>,
    pub(crate) effective_ms: u64,
    pub(crate) clamped: bool,
    pub(crate) deadline: Deadline,
}

pub(crate) fn canonical_timeout_millis(duration: Duration) -> Result<u64, ErrorCode> {
    if duration.is_zero() {
        return Err(ErrorCode::InvalidArgument);
    }
    let millis = duration.as_millis();
    let has_sub_millisecond = !duration.subsec_nanos().is_multiple_of(1_000_000);
    let canonical = millis
        .checked_add(u128::from(has_sub_millisecond))
        .ok_or(ErrorCode::InvalidArgument)?;
    u64::try_from(canonical).map_err(|_| ErrorCode::InvalidArgument)
}

fn validate_policy_duration(duration: Duration, zero_reason: &'static str) -> grax::Result<u64> {
    policy_duration_millis(duration).map_err(|error| {
        grax::Error::InvalidServerConfig(match error {
            PolicyDurationError::Zero => zero_reason,
            PolicyDurationError::FractionalMillisecond => REASON_FRACTIONAL_QUERY_DEADLINE,
            PolicyDurationError::TooLarge => REASON_QUERY_DEADLINE_TOO_LARGE,
        })
    })
}

fn policy_duration_millis(duration: Duration) -> Result<u64, PolicyDurationError> {
    if duration.is_zero() {
        return Err(PolicyDurationError::Zero);
    }
    let millis = u64::try_from(duration.as_millis()).map_err(|_| PolicyDurationError::TooLarge)?;
    if !duration.subsec_nanos().is_multiple_of(1_000_000) {
        return Err(PolicyDurationError::FractionalMillisecond);
    }
    Ok(millis)
}

enum PolicyDurationError {
    Zero,
    FractionalMillisecond,
    TooLarge,
}

/// Fold `bytes` into a running FNV-1a-64 `hash` (XOR-then-multiply per byte). `wrapping_mul` is the
/// specified mod-2^64 multiply, not an overflow bug.
fn fnv1a(mut hash: u64, bytes: &[u8]) -> u64 {
    for &byte in bytes {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(FNV_PRIME);
    }
    hash
}

#[cfg(test)]
mod s3a_c_tests {
    use super::*;

    #[test]
    fn deadline_policy_normalization_defaults_clamps_and_rejects_zero() {
        let config = ServerConfig::default();
        for (requested, expected_requested, effective, clamped) in [
            (None, None, 30_000, false),
            (Some(1), Some(1), 1, false),
            (Some(300_000), Some(300_000), 300_000, false),
            (Some(300_001), Some(300_001), 300_000, true),
            (Some(u64::MAX), Some(u64::MAX), 300_000, true),
        ] {
            let normalized = config
                .normalize_query_deadline(requested)
                .expect("deadline normalizes");
            assert_eq!(normalized.requested_ms, expected_requested);
            assert_eq!(normalized.effective_ms, effective);
            assert_eq!(normalized.clamped, clamped);
            assert!(normalized.deadline.instant().is_some());
        }
        let comfortably_live = config
            .normalize_query_deadline(Some(30_000))
            .expect("long deadline normalizes");
        assert!(!comfortably_live.deadline.is_expired());
        assert_eq!(
            config.normalize_query_deadline(Some(0)).unwrap_err(),
            ErrorCode::InvalidArgument
        );
    }

    #[test]
    fn grpc_timeout_duration_uses_checked_ceiling_milliseconds() {
        for (duration, expected) in [
            (Duration::from_millis(1), 1),
            (Duration::from_nanos(1), 1),
            (Duration::from_micros(1_001), 2),
            (Duration::from_millis(30_000), 30_000),
            (Duration::from_secs(99_999_999), 99_999_999_000),
        ] {
            assert_eq!(canonical_timeout_millis(duration), Ok(expected));
        }
        assert_eq!(
            canonical_timeout_millis(Duration::ZERO),
            Err(ErrorCode::InvalidArgument)
        );
        assert_eq!(
            canonical_timeout_millis(Duration::MAX),
            Err(ErrorCode::InvalidArgument)
        );
    }
}
