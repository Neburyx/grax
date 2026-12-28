//! The self-contained streaming execution bundle (Phase 5 Slice 08b).
//!
//! [`StreamProducer`] OWNS everything one read execution needs so it can move onto a producer thread
//! (Slice 08c): the held snapshot (a [`ReadTxn`], which owns an explicit `SnapshotRead` product
//! topology plus a cheap `Arc` clone of the facade — its lease
//! releases deterministically on drop), the owned [`ParsedStatement`], the owned params, the batch
//! size, and a [`CancellationToken`]. Every field is owned; the bundle borrows nothing into itself,
//! so it is genuinely `Send + 'static` and non-self-referential (compile-time asserted below,
//! mirroring [`ReadTxn`]'s own assertion). During [`StreamProducer::drive`] it builds the
//! [`PreparedStatement`] and the execution `RefCatalog` as STACK LOCALS borrowing its own held product
//! and stores neither — the exact non-self-referential borrow pattern the eager `run_read_on` recipe
//! uses.
//!
//! **One engine, two delivery shapes.** `drive` funnels through [`grax_query::execute_chunked_into_sink`],
//! which compiles via the *same* `compile_query` → [`MaterializeResults`](grax_traverse) reserve-before-hydrate
//! core as the eager `execute`/`execute_into_sink` path (Slice 08a's contract). The streaming path is
//! not a divergent second execution/hydration engine — it differs only in batching strategy and
//! delivery shape (N bounded batches through a [`grax_query::ChunkSink`] instead of one terminal
//! batch through an `ExecSink`). Preparation likewise goes through the canonical single-view
//! [`grax_query::prepare_statement_with_values`] (Slice 05b): bind + graph-stats + property-index
//! all read one borrowed product, returning a fully-owned [`PreparedStatement`] that retains no
//! product/lease/catalog
//! borrow.
//!
//! **Read-only by construction.** `execute_chunked_into_sink` compiles with `write: None`, so a write
//! clause (`CREATE`/`SET`/`REMOVE`/`DELETE`) or index DDL reaching it deflects to a clean
//! [`grax_query::ExecError::Unsupported`] rather than mutating or panicking. The up-front,
//! code-carrying admission gate ([`Error::WriteInReadTxn`]/[`Error::DdlInReadTxn`], mirroring
//! `ReadTxn::run`) belongs to Slice 08c's `Session::stream`/`ReadTxn::stream` entry points; 08b only
//! provides the bundle and its synchronous drive.
//!
//! **Error Display divergence (identical code).** A bind failure through the eager path surfaces as
//! [`Error::Bind`]; here — because `drive` prepares through `prepare_statement` — it surfaces as
//! [`Error::Prepare`]`(PrepareError::Bind(_))` (Display "bind failed: …"). Programmatic
//! classification is unaffected: both delegate to the same `BindError::code()`. See [`Error::Prepare`]'s
//! own doc; this is a pre-existing consequence of `run_read_on` inlining the pipeline, not a fork 08b
//! introduces.
//!
//! **Streaming query-log parity (ADR-038).** `drive` runs the statement through
//! [`grax_query::execute_chunked_into_sink_logged_product`] (not the unlogged
//! [`grax_query::execute_chunked_into_sink_product`]), so a streamed statement emits exactly one redacted
//! query-log event — row count + status + duration — on the producer thread when the drive finishes,
//! reaching parity in KIND with the eager `execute_logged` path (Phase 5 Slice 08c closes 08b's
//! deferred gap). The single emission point stays inside `grax-query` (`log_query` is `pub(crate)`).
//! The producer owns its source text (the `src` field) so the event can carry the redacted
//! (normalized) statement without borrowing anything into the bundle.

use std::collections::HashMap;
use std::num::NonZeroUsize;
use std::sync::Arc;

use grax_core::{CancellationToken, Value};
use grax_query::{
    default_caps_for, execute_chunked_into_sink_logged_on, prepare_statement_with_values,
    ChunkSink, ParsedStatement, QueryLogCtx, QueryThreads,
};
use grax_traverse::NoProfile;

use crate::{Error, ReadTxn};

/// Test-only fault injection for the streaming producer (Phase 5 Slice 08c, findings #3/#4). A
/// fixed-string panic on the REAL `drive` / real `ChannelSink::batch` send path — never a mock —
/// mirroring `grax_storage::scheduler`'s `trigger_worker_panic_for_test` seam. Compiled out of every
/// non-test build, so no downstream code can invoke it. `Copy` so it travels as an owned field onto
/// the producer thread with the rest of the bundle.
#[cfg(test)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) enum ProducerFault {
    /// No injected fault (production behavior).
    #[default]
    None,
    /// Panic inside [`StreamProducer::drive`] BEFORE any `columns` are emitted (finding #4 branch
    /// (a)): the synchronous `stream()` first-recv observes it.
    PanicBeforeColumns,
    /// Panic inside `ChannelSink::batch` when delivering the 2nd batch, AFTER `columns` + the 1st
    /// batch already reached the consumer (finding #4 branch (b)): a `next_batch()` observes it.
    PanicAfterBatch,
}

/// A `Send + 'static`, non-self-referential streaming execution bundle: it owns the held snapshot,
/// the source text, the parsed statement, the params, the per-chunk batch size, and the cancellation
/// token needed to drive one read query as a bounded, cancellable, multi-batch stream (Phase 5 Slice
/// 08b; wired to its first callers — `Session::stream`/`ReadTxn::stream` via
/// [`crate::result_set::stream_on`] — in Slice 08c).
pub(crate) struct StreamProducer {
    /// Owns the snapshot lease + explicit product topology + a facade `Arc`; already `Send + 'static`
    /// and non-self-referential (Slice 07a). Reusing it here means the producer OWNS one existing
    /// snapshot rather than opening a second, and its lease releases when the producer drops.
    rtxn: ReadTxn,
    /// The original source text, owned so [`StreamProducer::drive`] can emit the redacted (normalized)
    /// query-log event (ADR-038) without borrowing anything into the bundle (keeps it `'static`).
    src: String,
    /// The already-parsed statement, fully owned and snapshot-free. `drive` prepares it against the
    /// held product; the producer never parses.
    parsed: ParsedStatement,
    /// The owned `$name` bindings the statement references.
    params: HashMap<String, Value>,
    /// The per-chunk row cap handed to the chunked seam (each delivered batch is `<= batch_rows`).
    batch_rows: NonZeroUsize,
    /// Cooperative cancellation, observed per-row/per-chunk inside the seam. `Arc`-backed, so
    /// `Send + Sync + 'static`.
    cancel: CancellationToken,
    /// An optional caller-supplied correlation id (Phase 5 Slice 16a). OWNED as `Option<Arc<str>>`
    /// so it crosses the producer-thread boundary with the rest of the bundle (keeping the struct
    /// `Send + 'static`); borrowed (`.as_deref()`) only at the query-log leaf inside `drive`/
    /// `log_panic`. `None` when no id was supplied.
    correlation_id: Option<Arc<str>>,
    /// Test-only injected fault (see [`ProducerFault`]); `None` in production. An OWNED field so it
    /// travels onto the producer thread with the rest of the bundle.
    #[cfg(test)]
    fault: ProducerFault,
    /// Test-only one-shot rendezvous the real `ChannelSink::batch` signals immediately before the
    /// channel-full send of the 2nd batch (finding #1). Owned here, moved into the `ChannelSink` by
    /// `run_producer` so the barrier lives on the producer thread; `None` in production.
    #[cfg(test)]
    batch_barrier: Option<std::sync::mpsc::SyncSender<()>>,
}

// A borrowed field would carry a lifetime and break `'static`; this is the compile-time proof the
// bundle OWNS (not borrows) its topology/statement/params, mirroring `ReadTxn`'s own assertion. If a
// borrowed field ever creeps in, the crate fails to compile rather than silently losing the guarantee
// the producer-thread seam (Slice 08c) depends on.
const _: fn() = || {
    fn assert_send_static<T: Send + 'static>() {}
    assert_send_static::<StreamProducer>();
};

impl StreamProducer {
    /// Assemble a producer from an already-acquired [`ReadTxn`] (the held snapshot), the source text,
    /// an already-parsed statement, its params, the per-chunk batch size, and a cancellation token.
    /// Slice 08c's `Session::stream`/`ReadTxn::stream` entry points construct the `ReadTxn` and call
    /// this (via [`crate::result_set::stream_on`]). Purely a move of owned inputs into owned fields —
    /// it acquires no snapshot and does no I/O.
    pub(crate) fn new(
        rtxn: ReadTxn,
        src: String,
        parsed: ParsedStatement,
        params: HashMap<String, Value>,
        batch_rows: NonZeroUsize,
        cancel: CancellationToken,
        correlation_id: Option<Arc<str>>,
    ) -> Self {
        StreamProducer {
            rtxn,
            src,
            parsed,
            params,
            batch_rows,
            cancel,
            correlation_id,
            #[cfg(test)]
            fault: ProducerFault::None,
            #[cfg(test)]
            batch_barrier: None,
        }
    }

    /// Arm the crate-only fault seam (test builds only). See [`ProducerFault`].
    #[cfg(test)]
    pub(crate) fn arm_fault(&mut self, fault: ProducerFault) {
        self.fault = fault;
    }

    /// Install the crate-only one-shot batch-send barrier (test builds only; finding #1).
    #[cfg(test)]
    pub(crate) fn set_batch_barrier(&mut self, barrier: std::sync::mpsc::SyncSender<()>) {
        self.batch_barrier = Some(barrier);
    }

    /// The batch-relevant fault (`PanicAfterBatch`), read by `run_producer` to hand into the
    /// `ChannelSink` (test builds only).
    #[cfg(test)]
    pub(crate) fn batch_fault(&self) -> ProducerFault {
        self.fault
    }

    /// Take the batch-send barrier so `run_producer` can move it into the `ChannelSink` (test builds
    /// only).
    #[cfg(test)]
    pub(crate) fn take_batch_barrier(&mut self) -> Option<std::sync::mpsc::SyncSender<()>> {
        self.batch_barrier.take()
    }

    /// Emit the sanitized query-log event for a producer-thread panic (Phase 5 Slice 08c, finding
    /// #3). Called by `run_producer`'s `catch_unwind` handler. Keeps `src`/`params` encapsulated on
    /// the bundle and funnels to grax-query's single querylog emission point
    /// ([`grax_query::log_query_panic`]); the caught panic payload is NEVER formatted or logged here
    /// (ADR-038) — only the normalized statement, parameter names, and a fixed `producer_panicked`
    /// kind are recorded.
    pub(crate) fn log_panic(&self) {
        grax_query::log_query_panic(
            &self.src,
            &self.params,
            QueryLogCtx::with_request_id(self.correlation_id.as_deref()),
            None,
        );
    }

    /// Drive this producer's statement synchronously against its held snapshot, delivering the result
    /// through `sink` as a bounded, cancellable, multi-batch stream: [`ChunkSink::columns`] exactly
    /// once (up front, even for an empty result), then one owned [`grax_core::RowBatch`] per non-empty
    /// chunk (each `<= batch_rows`).
    ///
    /// Takes `&self`, not `self`: the producer must OUTLIVE the drive so Slice 08c can keep the
    /// snapshot retained after a short producer has already finished (idle-snapshot retention is an
    /// 08c requirement); consuming `self` would drop the [`ReadTxn`] and release the lease the instant
    /// `drive` returned. `&self` also matches that reads do not mutate the held snapshot (like
    /// [`ReadTxn::run`]'s `&self`).
    ///
    /// It builds `prepared` and `exec_catalog` as STACK LOCALS borrowing the held product — both live
    /// only for this stack frame, exactly the non-self-referential borrow pattern `run_read_on` uses;
    /// the bundle stores neither. A bind/plan failure surfaces as [`Error::Prepare`] (see the module
    /// doc's Display-divergence note); a write clause / DDL deflects to
    /// [`Error::Exec`]`(ExecError::Unsupported(_))` because the seam compiles with `write: None`; a
    /// fired token stops the drive with an [`Error`] whose [`Error::code`] is
    /// [`grax_core::ErrorCode::Cancelled`].
    pub(crate) fn drive(&self, sink: &mut impl ChunkSink) -> Result<(), Error> {
        // Test-only fault seam (finding #4 branch (a)): a fixed-string panic on the REAL drive path,
        // BEFORE any `columns` are emitted — `run_producer`'s `catch_unwind` isolates + sanitizes it.
        // Compiled out of production; keyed off the owned `fault` field so it travels onto this thread.
        #[cfg(test)]
        if self.fault == ProducerFault::PanicBeforeColumns {
            panic!("grax test: injected stream-producer panic before columns");
        }
        // Delegate to the ONE canonical chunked-read recipe (Phase 5 Slice 10a). The embedded
        // streaming path and grax-server's `spawn_blocking` read executor share EXACTLY this drive —
        // there is no divergent second engine. `StreamProducer` remains a thin, `Send + 'static`,
        // owned bundle whose `drive` is now just: (test fault seam →) `drive_chunked_read` over its
        // held fields. The embedded streaming tests below are the behavior-preservation proof.
        drive_chunked_read(
            &self.rtxn,
            &self.src,
            &self.parsed,
            &self.params,
            self.batch_rows,
            &self.cancel,
            self.correlation_id.as_deref(),
            sink,
        )
    }
}

/// Drive one already-parsed read statement synchronously against an already-open snapshot,
/// delivering the result through `sink` as a bounded, cancellable, multi-batch stream:
/// [`ChunkSink::columns`] exactly once (up front, even for an empty result), then one owned
/// [`grax_core::RowBatch`] per non-empty chunk (each `<= batch_rows`). This is the **single canonical
/// chunked-read recipe** (Phase 5 Slice 10a): both the embedded streaming producer
/// (`StreamProducer::drive`, a crate-private caller) and grax-server's semaphore-bounded
/// `spawn_blocking` read executor funnel through it, so there is one execution/hydration engine, not
/// two.
///
/// The caller owns the two things a snapshot-free bundle cannot: the held [`ReadTxn`] (whose lease
/// releases when the caller drops it) and the [`ParsedStatement`] (parse once, before this call).
/// This function opens no snapshot and parses nothing — it borrows both. It builds the
/// [`PreparedStatement`](grax_query::PreparedStatement) and execution `RefCatalog` as STACK LOCALS
/// over the held product (the exact non-self-referential borrow pattern `run_read_on` uses) and stores
/// neither.
///
/// Same guarantees as the eager path (they share 08a's `compile_query` →
/// [`MaterializeResults`](grax_traverse) reserve-before-hydrate core and the canonical single-view
/// [`prepare_statement`]): a bind/plan failure surfaces as [`Error::Prepare`] (see the module doc's
/// Display-divergence note); a write clause / index DDL reaching the read-only chunked seam
/// (`write: None`) deflects to [`Error::Exec`]`(ExecError::Unsupported(_))` rather than mutating or
/// panicking; a fired `cancel` token stops the drive with an [`Error`] whose [`Error::code`] is
/// [`grax_core::ErrorCode::Cancelled`]. It runs through
/// [`execute_chunked_into_sink_logged`](grax_query::execute_chunked_into_sink_logged) (not the
/// unlogged seam), so the drive emits exactly one redacted query-log event (ADR-038 parity in KIND)
/// on the calling thread when it finishes; the single emission point stays inside `grax-query`.
#[allow(clippy::too_many_arguments)]
pub fn drive_chunked_read(
    rtxn: &ReadTxn,
    src: &str,
    parsed: &ParsedStatement,
    params: &HashMap<String, Value>,
    batch_rows: NonZeroUsize,
    cancel: &CancellationToken,
    request_id: Option<&str>,
    sink: &mut impl ChunkSink,
) -> Result<(), Error> {
    drive_chunked_read_on(
        rtxn, src, parsed, params, batch_rows, cancel, request_id, sink, None,
    )
}

/// [`drive_chunked_read`], whose folds may take a server's free threads.
#[doc(hidden)]
#[allow(clippy::too_many_arguments)]
pub fn drive_chunked_read_on(
    rtxn: &ReadTxn,
    src: &str,
    parsed: &ParsedStatement,
    params: &HashMap<String, Value>,
    batch_rows: NonZeroUsize,
    cancel: &CancellationToken,
    request_id: Option<&str>,
    sink: &mut impl ChunkSink,
    threads: Option<Arc<QueryThreads>>,
) -> Result<(), Error> {
    let topo = rtxn.topo();
    let read = rtxn.read();
    // Canonical single-product prep (bind + stats + index). Owned output retains no product borrow.
    let prepared = prepare_statement_with_values(parsed, read, params)?;
    // The execution catalog borrows the same held snapshot product the topology reads through.
    let exec_catalog = rtxn.catalog();
    // The logged product seam emits one
    // redacted query-log event on the calling thread when the drive finishes (ADR-038 parity in KIND;
    // see the module doc). `&NoProfile` because streaming has no PROFILE requirement; the single
    // log-emission point stays inside `grax-query`.
    execute_chunked_into_sink_logged_on(
        src,
        &prepared.physical,
        &prepared.scopes,
        read,
        topo,
        &exec_catalog,
        params,
        rtxn.database().storage().database_id(),
        rtxn.database().governor(),
        default_caps_for(&prepared.physical),
        Some(cancel.clone()),
        batch_rows,
        &NoProfile,
        QueryLogCtx::with_request_id(request_id),
        sink,
        threads,
    )?;
    Ok(())
}

#[cfg(test)]
mod phase5_tests {
    use super::*;

    use grax_core::{ErrorCode, PropMap, ResultCell, RowBatch};
    use grax_testkit::{
        OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget,
    };

    use crate::Database;

    /// Seed a tiny `Person` graph through the storage seam (copied from `embedded_gate.rs`):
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
    fn sorted_ints(rows: &[Vec<ResultCell>], col: usize) -> Vec<i64> {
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

    /// An in-crate [`ChunkSink`] collector: records how many times `columns` was called (must be
    /// exactly one), the delivered columns, and every batch.
    #[derive(Default)]
    struct CollectSink {
        columns_calls: usize,
        columns: Vec<String>,
        batches: Vec<RowBatch>,
    }

    impl ChunkSink for CollectSink {
        fn columns(&mut self, columns: Vec<String>) {
            self.columns_calls += 1;
            self.columns = columns;
        }
        fn batch(&mut self, batch: RowBatch) {
            self.batches.push(batch);
        }
    }

    fn producer_for(
        db: &Database,
        src: &str,
        batch_rows: usize,
        cancel: CancellationToken,
    ) -> StreamProducer {
        let rtxn = db.begin_read().unwrap();
        let parsed = grax_query::parse_statement(src).unwrap();
        StreamProducer::new(
            rtxn,
            src.to_owned(),
            parsed,
            HashMap::new(),
            NonZeroUsize::new(batch_rows).unwrap(),
            cancel,
            None,
        )
    }

    /// A runtime witness of the compile-time `const _` assertion — documents intent; the `const _`
    /// above is the real gate.
    #[test]
    fn producer_is_send_static() {
        fn assert_send_static<T: Send + 'static>() {}
        assert_send_static::<StreamProducer>();
    }

    #[test]
    fn producer_drives_once_matching_eager() {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("driveonce").unwrap());
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        seed(db); // 3 people

        let src = "MATCH (p:Person) RETURN p.age";

        // Eager reference via a SECOND, independent snapshot (a session auto-commit read).
        let eager = db.session().run(src, HashMap::new()).unwrap();

        // Producer over its own held ReadTxn, batch_rows = 2.
        let producer = producer_for(db, src, 2, CancellationToken::new());
        let mut sink = CollectSink::default();
        producer.drive(&mut sink).unwrap();

        // (a) columns delivered exactly once and equal to the eager columns.
        assert_eq!(sink.columns_calls, 1, "columns delivered exactly once");
        assert_eq!(sink.columns, eager.columns, "streamed columns match eager");

        // (c) exactly ceil(3/2) = 2 batches (proves it genuinely drives the chunked seam).
        assert_eq!(sink.batches.len(), 2, "ceil(3/2) = 2 bounded batches");

        // (b) flattened batch rows equal the eager rows, compared as sorted Vec<i64>.
        let streamed_rows: Vec<Vec<ResultCell>> = sink
            .batches
            .into_iter()
            .flat_map(|b| b.into_rows())
            .collect();
        assert_eq!(
            sorted_ints(&streamed_rows, 0),
            sorted_ints(&eager.rows, 0),
            "streamed rows match eager rows"
        );

        drop(producer);
        owned.close().unwrap();
    }

    #[test]
    fn producer_owns_snapshot_lease_until_drop() {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("lease").unwrap());
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        // Stop+join the background index scheduler before any baseline: its periodic catalog-scan tick
        // opens its own counted read snapshots that would otherwise race the exact `open_read_txn_count()`
        // assertions below under load (durability.md §5; 21c-S18 bound #4). This test does no index/DDL work.
        db.begin_shutdown();
        db.join().unwrap();
        seed(db);

        // BINDING #1: the lease count lives on grax_storage::Database, reached via db.storage().
        let baseline = db.storage().open_read_txn_count();

        let producer = producer_for(
            db,
            "MATCH (p:Person) RETURN p.age",
            2,
            CancellationToken::new(),
        );
        assert_eq!(
            db.storage().open_read_txn_count(),
            baseline + 1,
            "the live producer OWNS exactly one counted read snapshot"
        );

        drop(producer);
        assert_eq!(
            db.storage().open_read_txn_count(),
            baseline,
            "dropping the producer releases its snapshot lease deterministically"
        );

        owned.close().unwrap();
    }

    #[test]
    fn producer_cancellation_is_observed() {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("cancel").unwrap());
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        seed(db);

        // BINDING #2: an ALREADY-cancelled token must reach the seam and stop the drive.
        let token = CancellationToken::new();
        token.cancel();
        let producer = producer_for(db, "MATCH (p:Person) RETURN p.age", 2, token);

        let mut sink = CollectSink::default();
        let err = producer.drive(&mut sink).unwrap_err();
        assert_eq!(
            err.code(),
            ErrorCode::Cancelled,
            "a cancelled token stops the drive with an ErrorCode::Cancelled error"
        );

        drop(producer);
        owned.close().unwrap();
    }

    #[test]
    fn producer_drive_rejects_write_cleanly() {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("write").unwrap());
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        seed(db);

        // A write clause through the read-only chunked seam (write: None) deflects cleanly — no panic.
        let producer = producer_for(
            db,
            "CREATE (:Person {name: 'X', age: 1})",
            2,
            CancellationToken::new(),
        );
        let mut sink = CollectSink::default();
        let err = producer.drive(&mut sink).unwrap_err();
        assert!(
            matches!(err, Error::Exec(grax_query::ExecError::Unsupported(_))),
            "a write clause deflects to Error::Exec(ExecError::Unsupported), got {err:?}"
        );

        drop(producer);
        owned.close().unwrap();
    }
}
