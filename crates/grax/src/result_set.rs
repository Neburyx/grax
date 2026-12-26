//! The streaming facade result — [`ResultSet`], a channel-backed consumer handle over a bounded
//! producer thread (Phase 5 Slice 08c). [`Session::stream`](crate::Session::stream) /
//! [`ReadTxn::stream`](crate::ReadTxn::stream) build one; the caller drains it batch-by-batch with
//! [`ResultSet::next_batch`].
//!
//! **One owned producer thread + one bounded channel.** [`stream_on`] reserves the ADR-027
//! channel-slot overhead, opens a bounded [`sync_channel`], moves an 08b [`StreamProducer`] (which
//! OWNS the read snapshot, source text, parsed statement, params, batch size, and cancel token) onto
//! a dedicated thread, and blocks on the first message so a compile/prepare error surfaces
//! synchronously from `stream()` (parity with `run()`) and the columns arrive up front. The producer
//! drives the read query through 08a's `execute_chunked_into_sink_logged` seam, delivering N bounded
//! [`RowBatch`]es over the channel; the `ResultSet` is the consumer side.
//!
//! **Two complementary memory charges (ADR-027).** (a) Each [`RowBatch`] already owns its
//! `MemoryOwner::OutputChannel` reservation for its payload bytes (06a/06b; released by
//! [`RowBatch::into_rows`]/drop as the host takes the rows). (b) 08c adds the *channel-slot overhead*
//! — `EMBEDDED_STREAM_CHANNEL_CAPACITY * size_of::<StreamMsg>()`, reserved once at admission under the
//! same owner and held for the `ResultSet`'s whole life (the `_slot_reservation` field) — a distinct
//! charge from any batch's payload.
//!
//! **Retention.** After the producer finishes driving (sends the terminal `Done`), it does NOT drop
//! its snapshot; it PARKS on the cancel token's no-lost-wake handshake, keeping the read lease held
//! until the consumer closes/drops (which cancels the token). So a short query's snapshot stays
//! retained for a slow/idle consumer without a busy-wait and without a second sync primitive — the
//! park reuses the already-stress-tested [`CancellationToken`]/[`CancelWaker`] path. On an *error*,
//! the producer skips the park and exits immediately (the lease releases at once).
//!
//! **Deadlock-free teardown (`cancel -> drop rx -> join`).** [`ResultSet::close`]/[`Drop`] cancel the
//! token (stopping a mid-drive producer and waking a parked one), then drop the receiver, then join.
//! Dropping the receiver BEFORE join is load-bearing: a [`SyncSender::send`] to a dropped receiver
//! returns `Err` (never blocks), so a producer blocked on a full channel is released and proceeds to
//! teardown; joining first could deadlock against that blocked send. Idempotent via two `take()`s.

use std::collections::HashMap;
use std::mem::size_of;
use std::num::NonZeroUsize;
use std::sync::mpsc::{sync_channel, Receiver, RecvError, SyncSender};
use std::sync::Arc;
use std::thread::JoinHandle;

use grax_core::{CancelWaker, CancellationToken, MemoryOwner, Reservation, RowBatch, Value};
use grax_query::{ChunkSink, ParsedStatement};
use grax_traverse::ResultRow;

use crate::producer::StreamProducer;
use crate::{Error, ReadTxn, Result};

/// Fixed embedded default: the bounded output channel depth (number of in-flight [`StreamMsg`]s
/// before the producer blocks on backpressure). A documented fixed default for the embedded path;
/// configurability is a later slice (5.9/5.10).
pub(crate) const EMBEDDED_STREAM_CHANNEL_CAPACITY: usize = 8;

/// Fixed embedded default: the per-batch row cap handed to the chunked seam (each delivered batch is
/// `<= EMBEDDED_STREAM_BATCH_ROWS` rows). A documented fixed default for the embedded path;
/// configurability is a later slice (5.9/5.10).
pub(crate) const EMBEDDED_STREAM_BATCH_ROWS: usize = 1024;

/// The message protocol over the bounded producer→consumer channel. The FIRST message is always
/// [`StreamMsg::Columns`] (or a terminal [`StreamMsg::Err`] on a compile/prepare failure), because
/// the chunked seam delivers columns exactly once, up front, before any batch; the terminal
/// [`StreamMsg::Done`] is only sent after that.
enum StreamMsg {
    Columns(Vec<String>),
    Batch(RowBatch),
    Done,
    Err(Error),
}

/// A [`ChunkSink`] over the bounded channel: `columns`/`batch` each do a BLOCKING bounded send (so a
/// full channel applies backpressure). If the consumer has disconnected (its `Receiver` dropped), the
/// send fails and the stop is routed through the cancel token — 08a's single-stop-path invariant: a
/// disconnecting consumer stops the drive via the token's next `check_cancelled`, never via a fallible
/// callback.
struct ChannelSink {
    tx: SyncSender<StreamMsg>,
    cancel: CancellationToken,
    /// Test-only after-batch fault (see [`crate::producer::ProducerFault`]); `None`-equivalent
    /// (`ProducerFault::None`) in production. Moved in from the producer by `run_producer`.
    #[cfg(test)]
    fault: crate::producer::ProducerFault,
    /// Test-only one-shot rendezvous signaled immediately before the channel-full send of the 2nd
    /// batch (finding #1). Moved in from the producer by `run_producer`; `take()`n on first fire.
    #[cfg(test)]
    batch_barrier: Option<SyncSender<()>>,
    /// Test-only count of `batch` calls so the fault/barrier fire on the 2nd batch (columns + the
    /// 1st batch already delivered to the consumer).
    #[cfg(test)]
    batches_seen: usize,
}

impl ChunkSink for ChannelSink {
    fn columns(&mut self, columns: Vec<String>) {
        if self.tx.send(StreamMsg::Columns(columns)).is_err() {
            self.cancel.cancel();
        }
    }

    fn batch(&mut self, batch: RowBatch) {
        #[cfg(test)]
        {
            self.batches_seen += 1;
            // After-Columns fault seam (finding #4 branch (b)): on the 2nd batch — columns + the 1st
            // batch already reached the consumer — panic on the REAL send path so `next_batch()`
            // observes it. `run_producer`'s `catch_unwind` isolates + sanitizes it. Compiled out of
            // production.
            if self.fault == crate::producer::ProducerFault::PanicAfterBatch
                && self.batches_seen >= 2
            {
                panic!("grax test: injected stream-producer panic after a batch");
            }
            // Blocked-send barrier (finding #1): one-shot signal immediately before the channel-full
            // send of the 2nd batch, so a test can deterministically drop the consumer while the
            // producer is committed to a send it will block on (proving receiver-drop unblocks/aborts
            // that committed send without a join-first deadlock). Fired on the REAL send path.
            if self.batches_seen >= 2 {
                if let Some(barrier) = self.batch_barrier.take() {
                    let _ = barrier.send(());
                }
            }
        }
        // Blocking bounded send: a full channel blocks the producer here (backpressure) until the
        // consumer drains OR disconnects. On disconnect the send returns `Err`; route the stop
        // through the cancel token so the drive's next `check_cancelled` stops it.
        if self.tx.send(StreamMsg::Batch(batch)).is_err() {
            self.cancel.cancel();
        }
    }
}

/// The producer thread body: drive the statement into the channel, send the terminal message, and —
/// only on success — PARK on the retention handshake until the consumer cancels. A producer-thread
/// panic is isolated here with [`std::panic::catch_unwind`] (finding #3) so it becomes a sanitized
/// terminal error instead of an abnormal channel disconnect.
fn run_producer(
    #[cfg_attr(not(test), allow(unused_mut))] mut producer: StreamProducer,
    tx: SyncSender<StreamMsg>,
    cancel: CancellationToken,
) {
    #[cfg(test)]
    let test_batch_fault = producer.batch_fault();
    #[cfg(test)]
    let test_batch_barrier = producer.take_batch_barrier();
    let mut sink = ChannelSink {
        tx,
        cancel: cancel.clone(),
        #[cfg(test)]
        fault: test_batch_fault,
        #[cfg(test)]
        batch_barrier: test_batch_barrier,
        #[cfg(test)]
        batches_seen: 0,
    };
    // Isolate a producer-thread panic (finding #3, LIGHTER approach — no process panic hook, no
    // thread-local). A panic while driving the query engine (real literals/params in scope) must
    // never (a) end the stream as if it completed cleanly, nor (b) route the raw panic payload
    // through grax's OWN logs. `catch_unwind` turns the unwind into a caught error we sanitize; the
    // process-level stderr print of the panic is the HOST's panic hook (grax does not own it — a host
    // wanting to suppress/redirect it installs its own process hook). Mirrors the production
    // `catch_unwind` idiom in `grax_storage::catalog::DictCache::publish` (a `pub fn`, ADR-038-era):
    // isolate, clean up, do not re-emit the payload.
    //
    // `AssertUnwindSafe` is sound: the only state touched AFTER the catch is immutable reads of
    // `producer`'s `src`/`params` (via `log_panic`) and drops of the poison-free `SyncSender` and the
    // read lease — no logically-inconsistent shared state can be observed across the unwind
    // boundary (nothing this closure mutates is read again except through those infallible drops).
    let result =
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| producer.drive(&mut sink)));
    // Reclaim the sender for the terminal message (the drive is done with the sink).
    let ChannelSink { tx, .. } = sink;

    match result {
        Ok(Ok(())) => {
            // Best-effort terminal `Done` (ignored if the consumer already disconnected).
            let _ = tx.send(StreamMsg::Done);
            // RETENTION HANDSHAKE (BINDING #1: ONLY on a clean Ok). Keep `producer` — and thus its
            // `ReadTxn` and snapshot lease — alive until the consumer closes/drops, which cancels the
            // token. Reuse the `CancellationToken` no-lost-wake park (BINDING #4): subscribe a
            // `CancelWaker`, RE-CHECK `is_cancelled`, then `wait(None)`. The re-check-after-subscribe
            // loses no wake (cancel.rs contract), so a cancel racing the park still releases it — no
            // busy-wait, no new sync primitive.
            if !cancel.is_cancelled() {
                let waker = CancelWaker::new();
                let _sub = cancel.subscribe(waker.clone());
                if !cancel.is_cancelled() {
                    waker.wait(None);
                }
            }
        }
        Ok(Err(e)) => {
            // BINDING #1: on ANY Err (including a compile/prepare failure that returns BEFORE
            // columns), do NOT park — send the terminal `Err` and fall straight through to drop+exit,
            // so the lease releases and the consumer's blocking first-recv / `next_batch` (waiting on
            // this thread) unblocks promptly. A mid-stream `Err` is buffered in the channel, so the
            // consumer still receives it after `tx` drops here. (Parking on an Err would strand a
            // consumer that has already `join`ed on a fresh compile error — the deadlock this fixes.)
            let _ = tx.send(StreamMsg::Err(e));
        }
        Err(_payload) => {
            // Finding #3: the drive PANICKED. Do NOT format or log `_payload` — it can quote a
            // literal or a parameter value (ADR-038). Emit exactly ONE sanitized query-log event
            // (normalized statement + param names + `producer_panicked`, no payload) so operators
            // still see the panicked statement, then send an explicit best-effort terminal
            // `StreamProducerPanicked` (`let _ =`, like the `Done` path) so the consumer surfaces a
            // clean error instead of a silent truncation. Skip the retention park (a panic is
            // terminal) and fall through to drop+exit, releasing the lease at once. The `RecvError`
            // arms in `stream_on_configured`/`next_batch` remain as defensive fallbacks for the (now
            // catch-handled) tx-drop-before-terminal case.
            producer.log_panic();
            let _ = tx.send(StreamMsg::Err(Error::StreamProducerPanicked));
        }
    }
    // `tx` and `producer` drop here -> the `ReadTxn` (and its snapshot lease) release; the thread then
    // exits, so a `join` on it returns.
}

/// Build a streaming [`ResultSet`] over `rtxn`'s held snapshot with the fixed embedded defaults. The
/// shared builder both entry points (`Session::stream`/`ReadTxn::stream`) funnel into after
/// parse+admission-gate.
pub(crate) fn stream_on(
    rtxn: ReadTxn,
    src: &str,
    parsed: ParsedStatement,
    params: HashMap<String, Value>,
    request_id: Option<&str>,
) -> Result<ResultSet> {
    let batch_rows = NonZeroUsize::new(EMBEDDED_STREAM_BATCH_ROWS)
        .expect("EMBEDDED_STREAM_BATCH_ROWS is a nonzero constant");
    stream_on_configured(
        rtxn,
        src,
        parsed,
        params,
        EMBEDDED_STREAM_CHANNEL_CAPACITY,
        batch_rows,
        request_id,
    )
}

/// The real builder, parameterized on the channel capacity and per-batch row cap so in-crate tests
/// can force multi-batch and blocked-send interleavings. [`stream_on`] passes the fixed defaults.
fn stream_on_configured(
    rtxn: ReadTxn,
    src: &str,
    parsed: ParsedStatement,
    params: HashMap<String, Value>,
    channel_capacity: usize,
    batch_rows: NonZeroUsize,
    request_id: Option<&str>,
) -> Result<ResultSet> {
    // (a) ADR-027 channel-slot overhead (BINDING #8): `capacity * size_of::<StreamMsg>()` under
    // `MemoryOwner::OutputChannel` — a charge SEPARATE from each `RowBatch`'s own payload reservation.
    // Held for the `ResultSet`'s whole life (`_slot_reservation`); returns `ResourceLimit` (mapped to
    // `Error::Resource` by `?`) if it doesn't fit, like `LogSink::new`.
    let slot_bytes = channel_capacity.saturating_mul(size_of::<StreamMsg>());
    let slot_reservation = rtxn
        .database()
        .governor()
        .try_reserve(MemoryOwner::OutputChannel, slot_bytes)?;

    // (b) The bounded output channel + the shared cancel token.
    let (tx, rx) = sync_channel::<StreamMsg>(channel_capacity);
    let cancel = CancellationToken::new();

    // (c) The 08b producer bundle owns the snapshot, source text, parsed statement, params, batch
    // size, token, and (Slice 16a) an owned correlation id — every field owned, so it moves onto the
    // thread safely (`Send + 'static`). The borrowed `request_id` is promoted to an owned
    // `Option<Arc<str>>` here so it survives onto the producer thread.
    let producer = StreamProducer::new(
        rtxn,
        src.to_owned(),
        parsed,
        params,
        batch_rows,
        cancel.clone(),
        request_id.map(Arc::from),
    );
    // Test-only fault/barrier injection on the REAL builder path (findings #1/#3/#4): consume the
    // hooks a test armed on THIS (caller) thread just before building the stream, and move them onto
    // the producer bundle *before* it moves to its own thread — so there is no cross-thread visibility
    // problem and no process-global panic state. Compiled out of production.
    #[cfg(test)]
    let producer = phase5_tests::apply_next_test_hooks(producer);

    // (d) Spawn the producer thread. BINDING #7: on spawn failure `spawn` drops the moved closure
    // (and thus `producer` -> the `ReadTxn` lease), and unwinding the `.expect()` drops
    // `slot_reservation` here, so neither the lease nor the slot charge leaks. A documented
    // `.expect()` (matching `log.rs:89`'s `spawn log writer`) is used because the facade `Error` enum
    // carries no I/O variant to map a `std::io::Error` onto, and a failed OS thread spawn is an
    // extraordinary resource-exhaustion condition, not a routine query error.
    let cancel_for_thread = cancel.clone();
    let handle = std::thread::Builder::new()
        .name("grax-stream-producer".into())
        .stack_size(grax_core::STATEMENT_THREAD_STACK_BYTES)
        .spawn(move || run_producer(producer, tx, cancel_for_thread))
        .expect("spawn grax stream producer");

    // (e) Block on the FIRST message: a compile/prepare error surfaces synchronously from `stream()`
    // (parity with `run()`) and `columns` are delivered synchronously. A bounded wait — the producer
    // emits `Columns` right after compile, before the first pull.
    match rx.recv() {
        Ok(StreamMsg::Columns(columns)) => Ok(ResultSet {
            columns,
            rx: Some(rx),
            cancel,
            handle: Some(handle),
            done: false,
            _slot_reservation: slot_reservation,
        }),
        Ok(StreamMsg::Err(e)) => {
            // BINDING #1: on an Err the producer sent `Err` then exited WITHOUT parking, so `join`
            // returns promptly (releasing the lease); no cancel is needed.
            let _ = handle.join();
            Err(e)
        }
        Err(RecvError) => {
            // DEFENSIVE FALLBACK (finding #3): a producer panic is normally CAUGHT by `run_producer`'s
            // `catch_unwind`, which emits a sanitized query-log event and sends an explicit
            // `StreamMsg::Err(StreamProducerPanicked)` — so the `Ok(StreamMsg::Err(_))` arm above is
            // the expected panic path now. This arm only fires if `tx` was somehow dropped before ANY
            // terminal message (e.g. a panic escaping the catch): cancel (defensive) + join (reaps the
            // thread) + return the same clean error — never hang, never silently succeed. grax's own
            // logs stay sanitized; any raw payload on stderr is the HOST's panic hook (grax does not
            // own it — a host wanting to suppress/redirect it installs its own process hook).
            cancel.cancel();
            let _ = handle.join();
            Err(Error::StreamProducerPanicked)
        }
        Ok(StreamMsg::Batch(_)) | Ok(StreamMsg::Done) => {
            // Unreachable by the `ChunkSink` contract: the chunked seam delivers `columns` exactly
            // once, up front, before any `batch`, and our terminal `Done` is only sent AFTER that — so
            // the FIRST message is always `Columns` (or a terminal `Err`). BINDING #10 removes the old
            // "first-message Done = empty result" branch; this arm exists only to keep the `match`
            // exhaustive and to assert the invariant.
            unreachable!("stream producer must send Columns or Err as its first message")
        }
    }
}

/// The **streaming** result of a read query (Phase 5 Slice 08c): a consumer handle over a bounded
/// producer thread. Drain it with [`ResultSet::next_batch`]; [`ResultSet::close`] (or drop) tears the
/// producer down deterministically and releases the snapshot lease.
///
/// **Snapshot retention (successful/idle path).** On the successful/idle path the producer parks
/// holding its read snapshot for the handle's whole life, so a slow/idle consumer keeps a consistent
/// point-in-time until it closes/drops. This is NOT unconditional: on a *terminal execution error*
/// (or a producer panic) the producer skips the park and self-exits, releasing the lease early while
/// this consumer handle may still be alive. The AUTHORITATIVE lease state is therefore
/// [`Database::storage`](crate::Database::storage)`().open_read_txn_count()`, not this handle's mere
/// existence.
///
/// **Owned + `Send + 'static`.** Every field is owned (owned rows arrive as [`RowBatch`]es; the
/// snapshot lives on the producer thread, not in this handle), so a `ResultSet` can move across
/// threads and outlive the `Session`/scope that created it — compile-time asserted below.
pub struct ResultSet {
    /// The result columns, received once up front (the first `StreamMsg::Columns`).
    columns: Vec<String>,
    /// Consumer side of the bounded channel. `Option` so [`ResultSet::shutdown`] can drop it BEFORE
    /// the join (the deadlock-free `cancel -> drop rx -> join` order).
    rx: Option<Receiver<StreamMsg>>,
    /// Shared with the producer; `close`/`Drop` cancels it (stop mid-drive + wake the retention park).
    cancel: CancellationToken,
    /// The producer thread. `None` once joined, so [`ResultSet::shutdown`] is idempotent.
    handle: Option<JoinHandle<()>>,
    /// The consumer observed a terminal `Done`/`Err` (or a mid-stream disconnect) — the stream is
    /// exhausted, so further [`ResultSet::next_batch`] calls return `Ok(None)` without touching the
    /// channel.
    done: bool,
    /// The ADR-027 channel-slot overhead reservation (see the module doc). Held for the handle's whole
    /// life; released when this field drops with the `ResultSet`.
    _slot_reservation: Reservation,
}

// A borrowed field would carry a lifetime and break `Send + 'static`; this is the compile-time proof
// the streaming handle OWNS everything (the snapshot lives on the producer thread) and can move
// across threads / outlive the originating scope — mirroring `ReadTxn`/`StreamProducer`'s own
// assertions. If a borrowed field ever creeps in, the crate fails to compile.
const _: fn() = || {
    fn assert_send_static<T: Send + 'static>() {}
    assert_send_static::<ResultSet>();
};

impl ResultSet {
    /// The result columns — one name per `RETURN` item, delivered synchronously by `stream()`.
    pub fn columns(&self) -> &[String] {
        &self.columns
    }

    /// Receive the next bounded batch of owned, snapshot-free rows, or `Ok(None)` once the stream is
    /// exhausted. `Batch` yields its rows (releasing that batch's payload reservation as the host
    /// takes ownership via [`RowBatch::into_rows`]); a terminal `Done` returns `Ok(None)`; a terminal
    /// `Err` returns that error. A blocking `recv` (bounded backpressure on the producer side, not the
    /// consumer).
    ///
    /// A mid-stream producer panic surfaces as [`Error::StreamProducerPanicked`], NOT a clean end —
    /// this method never silently truncates a stream on a producer panic (finding #3). The panic is
    /// caught on the producer thread and delivered as an explicit sanitized terminal error; a bare
    /// channel disconnect before any terminal message is handled identically as a defensive fallback.
    /// (Only a disconnect *after* a terminal message, or after the stream is already `done`, is a
    /// clean `Ok(None)`.)
    pub fn next_batch(&mut self) -> Result<Option<Vec<ResultRow>>> {
        if self.done {
            return Ok(None);
        }
        let rx = match &self.rx {
            Some(rx) => rx,
            None => return Ok(None), // already shut down
        };
        match rx.recv() {
            Ok(StreamMsg::Batch(batch)) => Ok(Some(batch.into_rows())),
            Ok(StreamMsg::Done) => {
                self.done = true;
                Ok(None)
            }
            Ok(StreamMsg::Err(e)) => {
                self.done = true;
                Err(e)
            }
            Ok(StreamMsg::Columns(_)) => {
                // Unreachable: `columns` is delivered exactly once and consumed by `stream_on`'s
                // first-recv; a second `Columns` can never reach here.
                unreachable!("columns are delivered exactly once, before any batch")
            }
            Err(RecvError) => {
                // DEFENSIVE FALLBACK (finding #3): a mid-stream producer panic is normally CAUGHT by
                // `run_producer`'s `catch_unwind`, which sends an explicit
                // `StreamMsg::Err(StreamProducerPanicked)` — so the `Ok(StreamMsg::Err(_))` arm above
                // is the expected panic path now. A bare `RecvError` BEFORE any terminal message
                // (`tx` dropped without a terminal, e.g. a panic escaping the catch) still surfaces as
                // an Error, never a clean `Ok(None)` end — this method never silently truncates a
                // stream on a producer panic. The eventual close/Drop join reaps the thread; grax's
                // own logs stay sanitized, and any raw payload on stderr is the HOST's panic hook
                // (grax does not own it).
                self.done = true;
                Err(Error::StreamProducerPanicked)
            }
        }
    }

    /// The facade introspection signal (BINDING #12): `true` while the stream has NOT been
    /// closed/dropped (the producer thread is still held), `false` after [`ResultSet::close`]/drop.
    ///
    /// The AUTHORITATIVE lease state is
    /// [`Database::storage`](crate::Database::storage)`().open_read_txn_count()`. On the success/idle
    /// path the producer parks holding the lease, so the two agree (retained + count == baseline+1);
    /// after a terminal `Err` the producer self-exits and the count is authoritative (this may still
    /// report `true` until the handle is closed/joined). It is deliberately NOT a racy `saw_error`
    /// flag — it reports lifecycle state, not a precise lease count.
    pub fn snapshot_retained(&self) -> bool {
        self.handle.is_some()
    }

    /// Explicitly tear the stream down: cancel the producer, drop any buffered batches, join the
    /// thread, and release the snapshot lease and channel-slot charge. Equivalent to dropping the
    /// handle (see [`Drop`]); consuming so the handle cannot be used afterward.
    pub fn close(mut self) {
        self.shutdown();
        // `self` drops here; `Drop` calls `shutdown` again, which is an idempotent no-op.
    }

    /// Idempotent teardown in the deadlock-free order `cancel -> drop rx -> join` (see the module
    /// doc). Called by both [`ResultSet::close`] and [`Drop`].
    fn shutdown(&mut self) {
        // 1) cancel: stop a mid-drive producer AND wake a producer parked on the retention handshake.
        self.cancel.cancel();
        // 2) drop the receiver: releases every buffered batch's payload reservation, AND makes any
        //    `SyncSender::send` a producer is blocked on (a full channel) return `Err` immediately —
        //    so a backpressure-blocked producer unblocks and proceeds to teardown. Dropping rx BEFORE
        //    join is load-bearing: joining first could deadlock against that blocked send.
        self.rx = None;
        // 3) join: the producer, now unblocked/cancelled, drops its `StreamProducer` -> `ReadTxn` ->
        //    snapshot lease, then exits, so `join` returns. `take()` makes this idempotent (a second
        //    shutdown finds `None` and never double-joins).
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
        // `_slot_reservation` drops with `self`, releasing the ADR-027 channel-slot charge.
    }
}

impl Drop for ResultSet {
    fn drop(&mut self) {
        self.shutdown();
    }
}

#[cfg(test)]
mod phase5_tests {
    use super::*;

    use std::collections::BTreeMap;
    use std::sync::{Arc, Mutex};

    use grax_core::{PropMap, ResultCell};
    use grax_testkit::{
        OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget,
    };
    use tracing::field::{Field, Visit};
    use tracing::span::{Attributes, Id, Record};
    use tracing::{Event, Metadata, Subscriber};

    use crate::producer::ProducerFault;
    use crate::{params, Database};

    // ---- test-only fault/barrier injection on the REAL builder path (findings #1/#3/#4) ----------
    //
    // A test arms hooks on ITS OWN thread just before building a stream; `stream_on_configured` reads
    // them (also on the caller thread) and moves them onto the producer bundle before it moves to its
    // own thread. Thread-local + consumed-once, so there is no process-global panic state and no
    // cross-thread visibility problem — this is a `#[cfg(test)]` seam on the real path, not a mock.

    /// The fault + one-shot barrier a subsequent `stream_on_configured` on this thread will arm on its
    /// producer.
    #[derive(Default)]
    struct TestHooks {
        fault: ProducerFault,
        batch_barrier: Option<SyncSender<()>>,
    }

    impl TestHooks {
        const fn empty() -> Self {
            TestHooks {
                fault: ProducerFault::None,
                batch_barrier: None,
            }
        }
    }

    thread_local! {
        static NEXT_TEST_HOOKS: std::cell::RefCell<TestHooks> =
            const { std::cell::RefCell::new(TestHooks::empty()) };
    }

    /// Arm the hooks the NEXT stream build on this thread will apply (consumed exactly once).
    fn set_next_test_hooks(hooks: TestHooks) {
        NEXT_TEST_HOOKS.with(|h| *h.borrow_mut() = hooks);
    }

    /// Consume the armed hooks (if any) and move them onto `producer`. Called by
    /// `stream_on_configured` on the caller thread.
    pub(super) fn apply_next_test_hooks(mut producer: StreamProducer) -> StreamProducer {
        NEXT_TEST_HOOKS.with(|h| {
            let hooks = std::mem::take(&mut *h.borrow_mut());
            producer.arm_fault(hooks.fault);
            if let Some(barrier) = hooks.batch_barrier {
                producer.set_batch_barrier(barrier);
            }
        });
        producer
    }

    /// Create a database with the background index scheduler stopped and joined, so
    /// `open_read_txn_count()` reflects only the read snapshots this test opens. The scheduler's
    /// periodic catalog-scan tick (`due_index_jobs`/reclaim/prune) opens its OWN counted read
    /// snapshots through the same registry (durability.md §5; 21c-S18 bound #4), which otherwise
    /// races these exact-count assertions under load. None of these tests do index/DDL work, so the
    /// scheduler is pure background noise for them — the same reasoning as the controlled-cancel
    /// gates in `embedded_gate.rs`.
    fn create_no_scheduler(
        authority: &TemporaryCleanupAuthority,
    ) -> OwnedTemporaryDatabase<Database> {
        let owned =
            OwnedTemporaryDatabase::create(authority, |path| Database::create(path)).unwrap();
        owned.handle().begin_shutdown();
        owned.handle().join().unwrap();
        owned
    }

    /// Seed a tiny `Person` graph (copied from `embedded_gate.rs`/`producer.rs`):
    /// `(Ada{36}) -[:KNOWS]-> (Grace{45})`, plus a lone `(Alan{41})`.
    fn seed(db: &Database) {
        let w = db.storage().begin_write().unwrap();
        let person = w.intern_label("Person").unwrap();
        let name = w.intern_propkey("name").unwrap();
        let age = w.intern_propkey("age").unwrap();
        let knows = w.intern_reltype("KNOWS").unwrap();

        let mk = |n: &str, a: i64| -> PropMap {
            let mut m = PropMap::new();
            m.insert(name, Value::Str(n.to_owned()));
            m.insert(age, Value::Int(a));
            m
        };
        let ada = w.create_node(vec![person], mk("Ada", 36)).unwrap();
        let grace = w.create_node(vec![person], mk("Grace", 45)).unwrap();
        let _alan = w.create_node(vec![person], mk("Alan", 41)).unwrap();
        w.create_edge(ada, grace, knows, PropMap::new()).unwrap();
        w.commit().unwrap();
    }

    /// Sorted `i64`s from column `col` of a set of rows (row order is unspecified without ORDER BY).
    fn sorted_ints(rows: &[ResultRow], col: usize) -> Vec<i64> {
        let mut v: Vec<i64> = rows
            .iter()
            .map(|row| match &row[col] {
                ResultCell::Value(Value::Int(i)) => *i,
                other => panic!("expected an Int at column {col}, got {other:?}"),
            })
            .collect();
        v.sort();
        v
    }

    #[test]
    fn stream_multi_batch_drains_in_order_equals_eager() {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("multibatch").unwrap());
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        seed(db); // 3 people

        let src = "MATCH (p:Person) RETURN p.age";
        let eager = db.session().run(src, params! {}).unwrap();

        // `batch_rows = 2` over 3 rows -> ceil(3/2) = 2 bounded batches, drained in order.
        let rtxn = db.begin_read().unwrap();
        let parsed = grax_query::parse_statement(src).unwrap();
        let mut rs = stream_on_configured(
            rtxn,
            src,
            parsed,
            params! {},
            EMBEDDED_STREAM_CHANNEL_CAPACITY,
            NonZeroUsize::new(2).unwrap(),
            None,
        )
        .unwrap();

        assert_eq!(rs.columns(), eager.columns.as_slice());
        let mut got: Vec<ResultRow> = Vec::new();
        let mut batch_count = 0;
        while let Some(batch) = rs.next_batch().unwrap() {
            batch_count += 1;
            got.extend(batch);
        }
        assert_eq!(batch_count, 2, "ceil(3/2) = 2 bounded batches");
        assert_eq!(
            sorted_ints(&got, 0),
            sorted_ints(&eager.rows, 0),
            "flattened streamed rows equal the eager rows"
        );
        rs.close();
        owned.close().unwrap();
    }

    /// Finding #1: prove a genuinely BLOCKED producer send is released by the consumer drop, with no
    /// join-before-drop deadlock — deterministically, not by racing the engine. A one-shot barrier on
    /// the REAL `ChannelSink::batch` path signals immediately before the channel-full send of the 2nd
    /// batch, so the test drops the consumer only once the producer is committed to that blocking send.
    #[test]
    fn stream_consumer_disconnect_stops_producer_without_deadlock() {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("disconnect").unwrap());
        let owned = create_no_scheduler(&authority);
        let db = owned.handle();
        seed(db); // 3 people
        let baseline = db.storage().open_read_txn_count();

        // A rendezvous (capacity-0) barrier: the producer's `barrier.send(())` blocks until the test
        // `recv`s, so when `recv` returns the producer has executed past the barrier line and is about
        // to perform (and block on) the channel-full 2nd-batch send.
        let (btx, brx) = sync_channel::<()>(0);
        set_next_test_hooks(TestHooks {
            fault: ProducerFault::None,
            batch_barrier: Some(btx),
        });

        let src = "MATCH (p:Person) RETURN p.age";
        let rtxn = db.begin_read().unwrap();
        let parsed = grax_query::parse_statement(src).unwrap();
        // capacity 1 + batch_rows 1 over a 3-row seed: after `stream_on` receives `Columns`, the
        // producer buffers batch 1 then BLOCKS on the batch-2 `send` (channel full, consumer not
        // draining) — the blocked-send interleaving the barrier makes deterministic.
        let rs = stream_on_configured(
            rtxn,
            src,
            parsed,
            params! {},
            1,
            NonZeroUsize::new(1).unwrap(),
            None,
        )
        .unwrap();
        assert_eq!(db.storage().open_read_txn_count(), baseline + 1);

        // Wait until the producer is committed to its (blocking) batch-2 send.
        brx.recv()
            .expect("producer signals the barrier before its blocked 2nd-batch send");

        // Drop WITHOUT draining: shutdown must cancel -> drop rx (aborting the committed/blocked send)
        // -> join promptly. A wrong order (join before dropping rx) would deadlock and HANG this test.
        drop(rs);
        assert_eq!(
            db.storage().open_read_txn_count(),
            baseline,
            "a disconnecting consumer aborts the producer's committed send and releases the lease (no \
             deadlock)"
        );
        owned.close().unwrap();
    }

    /// Belt-and-suspenders companion to the deterministic barrier test above: a tight stress loop of
    /// build-then-immediately-drop (no draining, no barrier) over a capacity-1 channel, catching any
    /// teardown-ordering regression that only manifests under scheduling jitter.
    #[test]
    fn stream_disconnect_teardown_stress() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("disconnect-stress").unwrap(),
        );
        let owned = create_no_scheduler(&authority);
        let db = owned.handle();
        seed(db); // 3 people
        let baseline = db.storage().open_read_txn_count();

        let src = "MATCH (p:Person) RETURN p.age";
        for _ in 0..64 {
            let rtxn = db.begin_read().unwrap();
            let parsed = grax_query::parse_statement(src).unwrap();
            let rs = stream_on_configured(
                rtxn,
                src,
                parsed,
                params! {},
                1,
                NonZeroUsize::new(1).unwrap(),
                None,
            )
            .unwrap();
            // Drop at an arbitrary point in the producer's progress; teardown must never deadlock.
            drop(rs);
        }
        assert_eq!(
            db.storage().open_read_txn_count(),
            baseline,
            "every stressed build+drop released its lease (no deadlock, no leak)"
        );
        owned.close().unwrap();
    }

    #[test]
    fn stream_compile_error_surfaces_from_stream_and_releases_lease() {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("compileerr").unwrap());
        let owned = create_no_scheduler(&authority);
        let db = owned.handle();
        seed(db);
        let baseline = db.storage().open_read_txn_count();

        // `q` is undefined -> binding fails inside the producer's `prepare_statement`, which returns
        // Err BEFORE any columns. The producer sends `Err` and exits WITHOUT parking (BINDING #1), so
        // the first-recv Err arm joins promptly and `stream()` returns Err with the lease released.
        // (Matched rather than `unwrap_err()`'d so the public `ResultSet` need not implement `Debug`.)
        let err = match db
            .session()
            .stream("MATCH (p:Person) RETURN q.age", params! {})
        {
            Ok(_) => panic!("a bind failure must surface as Err from stream()"),
            Err(e) => e,
        };
        assert!(
            matches!(err, Error::Prepare(_)),
            "a bind failure through the streaming producer surfaces as Error::Prepare, got {err:?}"
        );
        assert_eq!(
            db.storage().open_read_txn_count(),
            baseline,
            "a compile error releases the lease (thread joined, no leak)"
        );
        owned.close().unwrap();
    }

    #[test]
    fn close_and_drop_are_idempotent() {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("idempotent").unwrap());
        let owned = create_no_scheduler(&authority);
        let db = owned.handle();
        seed(db);
        let baseline = db.storage().open_read_txn_count();

        // close() runs shutdown() explicitly, then Drop runs shutdown() again — the two `take()`s make
        // the second a no-op (no double-join, no panic).
        let mut rs = db
            .session()
            .stream("MATCH (p:Person) RETURN p.age", params! {})
            .unwrap();
        while rs.next_batch().unwrap().is_some() {}
        rs.close();
        assert_eq!(
            db.storage().open_read_txn_count(),
            baseline,
            "close releases the lease exactly once"
        );

        // A Drop-only path releases exactly once too.
        {
            let _rs = db
                .session()
                .stream("MATCH (p:Person) RETURN p.age", params! {})
                .unwrap();
            assert_eq!(db.storage().open_read_txn_count(), baseline + 1);
        }
        assert_eq!(
            db.storage().open_read_txn_count(),
            baseline,
            "drop releases the lease exactly once"
        );
        owned.close().unwrap();
    }

    #[test]
    fn readtxn_stream_consumes_self_and_reuses_held_snapshot() {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("rtxnstream").unwrap());
        let owned = create_no_scheduler(&authority);
        let db = owned.handle();
        seed(db);
        let baseline = db.storage().open_read_txn_count();

        let rtxn = db.begin_read().unwrap();
        assert_eq!(db.storage().open_read_txn_count(), baseline + 1);
        // `ReadTxn::stream` CONSUMES the ReadTxn, moving its held snapshot into the producer — it
        // opens no second snapshot.
        let mut rs = rtxn
            .stream("MATCH (p:Person) RETURN p.age", params! {})
            .unwrap();
        assert_eq!(
            db.storage().open_read_txn_count(),
            baseline + 1,
            "ReadTxn::stream reuses the held snapshot (no extra lease)"
        );
        let mut n = 0;
        while let Some(b) = rs.next_batch().unwrap() {
            n += b.len();
        }
        assert_eq!(n, 3);
        rs.close();
        assert_eq!(db.storage().open_read_txn_count(), baseline);
        owned.close().unwrap();
    }

    // ---- query-log parity (carry-forward proof) --------------------------------------------------

    type CapturedEvent = BTreeMap<String, String>;

    #[derive(Clone, Default)]
    struct CapturingSubscriber {
        events: Arc<Mutex<Vec<CapturedEvent>>>,
    }

    struct RecordVisitor<'a>(&'a mut CapturedEvent);

    impl Visit for RecordVisitor<'_> {
        fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
            self.0
                .insert(field.name().to_string(), format!("{value:?}"));
        }
        fn record_str(&mut self, field: &Field, value: &str) {
            self.0.insert(field.name().to_string(), value.to_string());
        }
        fn record_u64(&mut self, field: &Field, value: u64) {
            self.0.insert(field.name().to_string(), value.to_string());
        }
        fn record_i64(&mut self, field: &Field, value: i64) {
            self.0.insert(field.name().to_string(), value.to_string());
        }
        fn record_bool(&mut self, field: &Field, value: bool) {
            self.0.insert(field.name().to_string(), value.to_string());
        }
    }

    impl Subscriber for CapturingSubscriber {
        fn enabled(&self, _metadata: &Metadata<'_>) -> bool {
            true
        }
        fn new_span(&self, _span: &Attributes<'_>) -> Id {
            Id::from_u64(1)
        }
        fn record(&self, _span: &Id, _values: &Record<'_>) {}
        fn record_follows_from(&self, _span: &Id, _follows: &Id) {}
        fn event(&self, event: &Event<'_>) {
            // Only capture query-log events; ignore any other tracing traffic in the process.
            if event.metadata().target() == "grax_query::querylog" {
                let mut fields = CapturedEvent::new();
                event.record(&mut RecordVisitor(&mut fields));
                self.events.lock().unwrap().push(fields);
            }
        }
        fn enter(&self, _span: &Id) {}
        fn exit(&self, _span: &Id) {}
    }

    /// The ONE process-global capturing subscriber for this test binary, installed exactly once
    /// (`OnceLock`), returning the shared events buffer. The streaming query-log event fires on the
    /// producer THREAD, so a thread-local `with_default` would not reach it — a global subscriber is
    /// required. `set_global_default` can only be called once per process, so every querylog test
    /// funnels through this single subscriber and isolates its own traffic by a unique alias/marker in
    /// the normalized statement.
    fn global_captured_events() -> Arc<Mutex<Vec<CapturedEvent>>> {
        use std::sync::OnceLock;
        static EVENTS: OnceLock<Arc<Mutex<Vec<CapturedEvent>>>> = OnceLock::new();
        EVENTS
            .get_or_init(|| {
                let sub = CapturingSubscriber::default();
                let events = sub.events.clone();
                // The unit-test binary installs no other global subscriber, so this init call wins;
                // `let _` tolerates a pre-existing default (the alias-filtered assertions then fail
                // loudly rather than pass vacuously).
                let _ = tracing::subscriber::set_global_default(sub);
                events
            })
            .clone()
    }

    /// Snapshot every captured querylog event whose normalized statement contains `marker`.
    fn events_with_marker(
        events: &Arc<Mutex<Vec<CapturedEvent>>>,
        marker: &str,
    ) -> Vec<CapturedEvent> {
        events
            .lock()
            .unwrap()
            .iter()
            .filter(|e| {
                e.get("normalized_statement")
                    .is_some_and(|s| s.contains(marker))
            })
            .cloned()
            .collect()
    }

    /// Finding #2 (discriminating): a `run()` and a `stream()` of the SAME statement each emit
    /// EXACTLY ONE `grax_query::querylog` event, agreeing on `normalized_statement`/`plan_hash`/
    /// `row_count`/`status`. Proven one-from-each (exactly one after the eager `run()`, then exactly
    /// one ADDITIONAL after `stream().close()`), not two-in-aggregate — so it can no longer pass if
    /// eager emitted twice and streaming zero (or vice versa). A unique alias isolates this test's
    /// events in the shared process-global capture.
    #[test]
    fn stream_query_log_parity() {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("logparity").unwrap());
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        seed(db);

        let events = global_captured_events();

        // A unique alias — `normalize` keeps identifiers verbatim, so exactly this test's events are
        // identifiable amid any process-wide tracing traffic.
        const MARKER: &str = "parity_probe_col";
        let src = "MATCH (p:Person) RETURN p.age AS parity_probe_col";

        // Eager path: emits its event synchronously on THIS thread.
        let eager = db.session().run(src, params! {}).unwrap();
        assert_eq!(eager.rows.len(), 3);

        // EXACTLY ONE event so far — from the eager run() (filtered to this test's alias).
        let after_eager = events_with_marker(&events, MARKER);
        assert_eq!(
            after_eager.len(),
            1,
            "exactly one query-log event after the eager run(): {after_eager:?}"
        );
        let eager_event = after_eager.into_iter().next().unwrap();

        // Streaming path: its event fires on the producer thread when the drive finishes; `close`
        // joins that thread, so by the time it returns the event has fired and been captured.
        let mut rs = db.session().stream(src, params! {}).unwrap();
        let mut n = 0;
        while let Some(b) = rs.next_batch().unwrap() {
            n += b.len();
        }
        assert_eq!(n, 3);
        rs.close();

        // EXACTLY ONE ADDITIONAL event now — from stream() — proving one-from-each.
        let after_stream = events_with_marker(&events, MARKER);
        assert_eq!(
            after_stream.len(),
            2,
            "exactly one ADDITIONAL query-log event after stream().close(): {after_stream:?}"
        );
        let stream_event = after_stream.into_iter().nth(1).unwrap();

        // Parity in KIND: the streaming event agrees with the saved eager event on the redacted fields
        // (ADR-038). Duration is wall-clock (differs under backpressure), so it is NOT compared.
        for field in ["normalized_statement", "plan_hash", "row_count", "status"] {
            assert_eq!(
                eager_event.get(field),
                stream_event.get(field),
                "streaming and eager query-log events must agree on {field}: eager={eager_event:?} \
                 stream={stream_event:?}"
            );
        }
        assert_eq!(stream_event.get("status").map(String::as_str), Some("ok"));
        assert_eq!(stream_event.get("row_count").map(String::as_str), Some("3"));
        owned.close().unwrap();
    }

    /// Finding #3 (sentinel): a producer-thread panic must never leak a raw payload through grax's OWN
    /// surfaces. Plant a secret STRING LITERAL in the source, force a producer panic, and assert the
    /// secret is ABSENT from grax's captured `grax_query::querylog` event (its `normalized_statement`
    /// is redacted to `?`) AND from `StreamProducerPanicked`'s `Display`. Deliberately asserts nothing
    /// about process stderr — the LIGHTER finding-#3 approach does not (and per ADR-038 need not)
    /// suppress the host panic hook's stderr write; only grax's emitted logs must be sanitized.
    #[test]
    fn producer_panic_never_leaks_secret_via_grax_logs_or_error() {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("sentinel").unwrap());
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        seed(db);

        let events = global_captured_events();

        const SECRET: &str = "SUPER_SECRET_SENTINEL_9F3A";
        const MARKER: &str = "sentinel_probe_col";
        // The secret rides as a STRING LITERAL; `normalize` must redact it. A unique alias marks the
        // one event this statement produces.
        let src = format!(
            "MATCH (p:Person) WHERE p.name = '{SECRET}' RETURN p.age AS sentinel_probe_col"
        );

        // Force a producer-thread panic before columns; catch_unwind sanitizes it into a query-log
        // event + an explicit StreamProducerPanicked. The expected panic's default stderr report is
        // left in place: this test asserts only on grax's captured query-log event and on
        // StreamProducerPanicked's Display, never on process stderr (ADR-038), so no process-global
        // panic-hook swap is taken here (an unsynchronized set_hook/restore would race parallel tests).
        set_next_test_hooks(TestHooks {
            fault: ProducerFault::PanicBeforeColumns,
            batch_barrier: None,
        });
        let outcome = db.session().stream(&src, params! {});

        let err = match outcome {
            Ok(_) => panic!("a producer panic must surface as Err from stream()"),
            Err(e) => e,
        };
        assert!(
            matches!(err, Error::StreamProducerPanicked),
            "a producer panic surfaces as StreamProducerPanicked, got {err:?}"
        );
        let display = format!("{err}");
        assert!(
            !display.contains(SECRET),
            "the StreamProducerPanicked Display must not leak the secret literal: {display}"
        );

        // The one sanitized query-log event must not contain the secret in ANY field.
        let mine = events_with_marker(&events, MARKER);
        assert_eq!(
            mine.len(),
            1,
            "exactly one sanitized panic query-log event for this statement: {mine:?}"
        );
        let ev = &mine[0];
        assert_eq!(ev.get("status").map(String::as_str), Some("error"));
        assert_eq!(
            ev.get("error_kind").map(String::as_str),
            Some("producer_panicked")
        );
        for (k, v) in ev.iter() {
            assert!(
                !v.contains(SECRET),
                "query-log field {k}={v:?} must not leak the secret literal"
            );
        }
        owned.close().unwrap();
    }

    /// Finding #4 branch (a): a producer panic BEFORE columns surfaces synchronously from `stream()`
    /// as `StreamProducerPanicked`, the thread is joined, and the read lease + channel-slot charge
    /// return to baseline (no leak on the panic path).
    #[test]
    fn producer_panic_before_columns_surfaces_from_stream_and_releases_resources() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("panicbefore").unwrap(),
        );
        let owned = create_no_scheduler(&authority);
        let db = owned.handle();
        seed(db);
        let baseline = db.storage().open_read_txn_count();
        let gov = db.governor().clone();
        let slot_baseline = gov.in_use_by(MemoryOwner::OutputChannel);

        set_next_test_hooks(TestHooks {
            fault: ProducerFault::PanicBeforeColumns,
            batch_barrier: None,
        });
        let outcome = db
            .session()
            .stream("MATCH (p:Person) RETURN p.age", params! {});

        let err = match outcome {
            Ok(_) => panic!("a before-columns panic must surface synchronously as Err"),
            Err(e) => e,
        };
        assert!(matches!(err, Error::StreamProducerPanicked), "got {err:?}");
        // stream()'s terminal-Err arm joined the producer thread, so both resources are back to
        // baseline the moment stream() returned.
        assert_eq!(
            db.storage().open_read_txn_count(),
            baseline,
            "the read lease is released after a before-columns panic (thread joined)"
        );
        assert_eq!(
            gov.in_use_by(MemoryOwner::OutputChannel),
            slot_baseline,
            "the channel-slot charge is released after a before-columns panic"
        );
        owned.close().unwrap();
    }

    /// Finding #4 branch (b): a producer panic AFTER columns + a delivered batch surfaces from
    /// `next_batch()` as `StreamProducerPanicked` — never a silent `Ok(None)` truncation — and after
    /// `close()` the thread is joined and the lease + channel-slot charge return to baseline.
    #[test]
    fn producer_panic_after_batch_surfaces_from_next_batch_and_releases_resources() {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("panicafter").unwrap());
        let owned = create_no_scheduler(&authority);
        let db = owned.handle();
        seed(db); // 3 rows
        let baseline = db.storage().open_read_txn_count();
        let gov = db.governor().clone();
        let slot_baseline = gov.in_use_by(MemoryOwner::OutputChannel);

        // batch_rows 1 over 3 rows with the default capacity: batch 1 buffers without blocking, then
        // the producer panics on batch 2 (columns + batch 1 already delivered).
        set_next_test_hooks(TestHooks {
            fault: ProducerFault::PanicAfterBatch,
            batch_barrier: None,
        });

        let src = "MATCH (p:Person) RETURN p.age";
        let rtxn = db.begin_read().unwrap();
        let parsed = grax_query::parse_statement(src).unwrap();
        let mut rs = stream_on_configured(
            rtxn,
            src,
            parsed,
            params! {},
            EMBEDDED_STREAM_CHANNEL_CAPACITY,
            NonZeroUsize::new(1).unwrap(),
            None,
        )
        .unwrap();

        // Batch 1 drains cleanly...
        let b1 = rs.next_batch().expect("the first batch drains cleanly");
        assert!(
            b1.is_some(),
            "the first batch is delivered before the panic"
        );
        // ...then the producer panicked on batch 2: next_batch surfaces the sanitized error, never a
        // clean end-of-stream.
        let err = match rs.next_batch() {
            Ok(Some(_)) => panic!("expected the producer panic, not another batch"),
            Ok(None) => panic!("a producer panic must NOT surface as a clean end-of-stream"),
            Err(e) => e,
        };
        assert!(matches!(err, Error::StreamProducerPanicked), "got {err:?}");

        rs.close();
        assert_eq!(
            db.storage().open_read_txn_count(),
            baseline,
            "the read lease is released after an after-batch panic + close (thread joined)"
        );
        assert_eq!(
            gov.in_use_by(MemoryOwner::OutputChannel),
            slot_baseline,
            "the channel-slot charge is released after close"
        );
        owned.close().unwrap();
    }

    /// Finding #9 (exact charge): the ADR-027 channel-slot overhead reserved on stream construction is
    /// EXACTLY `EMBEDDED_STREAM_CHANNEL_CAPACITY * size_of::<StreamMsg>()`, isolated from any batch
    /// payload by using an EMPTY-result query (Columns + Done, zero batches), and released on close.
    #[test]
    fn stream_channel_slot_charge_is_exact_and_released() {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("slotcharge").unwrap());
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        seed(db);
        let gov = db.governor().clone();
        let baseline = gov.in_use_by(MemoryOwner::OutputChannel);

        // Empty result: no `RowBatch` payload charge muddies the delta, so the only OutputChannel
        // charge is the channel-slot overhead.
        let mut rs = db
            .session()
            .stream(
                "MATCH (p:Person) WHERE p.age > 1000 RETURN p.age",
                params! {},
            )
            .unwrap();

        let expected = EMBEDDED_STREAM_CHANNEL_CAPACITY * size_of::<StreamMsg>();
        assert_eq!(
            gov.in_use_by(MemoryOwner::OutputChannel) - baseline,
            expected,
            "the channel-slot charge is exactly capacity * size_of::<StreamMsg>(), separate from any \
             batch payload"
        );
        // Confirm it truly is an empty result (zero batches).
        assert!(
            rs.next_batch().unwrap().is_none(),
            "the query yields zero batches"
        );

        rs.close();
        assert_eq!(
            gov.in_use_by(MemoryOwner::OutputChannel),
            baseline,
            "closing the stream releases the channel-slot charge"
        );
        owned.close().unwrap();
    }

    /// Finding #9 (admission failure): when the governor cannot fit the channel-slot charge, `stream()`
    /// returns `Error::Resource` AND the already-opened read lease is cleaned up (count returns to
    /// baseline — the moved `rtxn` drops on the `?` error path, no leak on the admission-failure path).
    #[test]
    fn stream_insufficient_budget_returns_resource_limit_without_leaking_lease() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("slotnobudget").unwrap(),
        );
        let owned = create_no_scheduler(&authority);
        let db = owned.handle();
        seed(db);
        let gov = db.governor().clone();

        let slot_bytes = EMBEDDED_STREAM_CHANNEL_CAPACITY * size_of::<StreamMsg>();
        let free = gov.cap() - gov.in_use();
        assert!(
            free >= slot_bytes,
            "sanity: there is room for the slot charge before we hog the governor"
        );
        // Leave strictly fewer than `slot_bytes` free, so the stream's slot reservation must fail.
        let _hog = gov
            .try_reserve(MemoryOwner::OutputChannel, free - (slot_bytes - 1))
            .unwrap();

        let baseline = db.storage().open_read_txn_count();
        let err = match db
            .session()
            .stream("MATCH (p:Person) RETURN p.age", params! {})
        {
            Ok(_) => panic!("an insufficient budget must reject stream() with Error::Resource"),
            Err(e) => e,
        };
        assert!(
            matches!(err, Error::Resource(_)),
            "insufficient budget surfaces as Error::Resource, got {err:?}"
        );
        assert_eq!(
            db.storage().open_read_txn_count(),
            baseline,
            "the read lease is cleaned up on the admission-failure path (no leak)"
        );
        drop(_hog);
        owned.close().unwrap();
    }

    /// A witness of the module-level `const _` assertion — documents intent; the `const _` is the real
    /// gate proving `ResultSet: Send + 'static`.
    #[test]
    fn result_set_is_send_static() {
        fn assert_send_static<T: Send + 'static>() {}
        assert_send_static::<ResultSet>();
    }
}
