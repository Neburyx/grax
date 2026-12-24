//! Phase 5 server-layer stress tests (22h-s11, first slice).
//!
//! Analogue of `grax-storage/tests/stress_report.rs`/`stress_index.rs`,
//! `grax-traverse/tests/stress_traverse.rs`, and `grax-query/tests/stress_query.rs`, but targeting the
//! Phase 5 server surface (writer lane, read executor, HTTP/gRPC transports, cancellation, shutdown)
//! rather than the single-process storage/query engine.
//!
//! The writer and read stress scenarios open a real temporary database and drive the server layer on it.
//!
//! Lives as a crate-root library module (`#[cfg(test)]`, like [`crate::phase5_gate`]) rather than under
//! `tests/`, for the SAME reason `phase5_gate` does: these tests need the writer's/read-executor's own
//! `#[cfg(test)]` latch/fault hooks ([`crate::writer::WriterHook`]/[`crate::read_executor::TestHook`]),
//! which an external integration test binary cannot see. Tests that need only the PUBLIC API (real
//! listeners, ordinary client traffic) belong in `tests/stress_server.rs` instead — none exist yet in
//! this first slice.
//!
//! **The small tests here are deliberately reduced; the larger sweeps already exist** as the
//! `_full_scale` siblings. The writer-queue sweep runs 19 combinations (five depths; the zero-size
//! wave is skipped) and the read-admission sweep runs 18 after filtering and deduplication. Each
//! combination repeats 3 times by default; 200 and 100 are optional `GRAX_STRESS_REPEATS` settings.
//! The small tests prove the same boundary at 3 points, once each, fast enough for every debug run.
//! Seeded randomization is real, valuable follow-on work, not yet done here.

#[cfg(test)]
mod tests {
    use std::future::Future;
    use std::pin::Pin;
    use std::sync::Arc;
    use std::task::{Context, Poll, Waker};

    use grax::{ActiveServiceGuard, Database};
    use grax_core::{CancellationToken, PropMap, Value};
    use grax_testkit::{
        OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryConstructionError,
        TemporaryDatabaseTarget,
    };
    use std::collections::HashMap;

    use crate::read_executor::{CapLatch, ServerReadExecutor, TestHook};
    use crate::writer::{Latch, ServerWriteError, WriterHook, WriterLane};
    use crate::ServerConfig;

    struct TemporaryPath {
        path: std::path::PathBuf,
        cleanup: TemporaryCleanupAuthority,
    }

    impl Clone for TemporaryPath {
        fn clone(&self) -> Self {
            Self {
                path: self.path.clone(),
                cleanup: self.cleanup.clone(),
            }
        }
    }

    impl std::ops::Deref for TemporaryPath {
        type Target = std::path::Path;

        fn deref(&self) -> &Self::Target {
            &self.path
        }
    }

    impl AsRef<std::path::Path> for TemporaryPath {
        fn as_ref(&self) -> &std::path::Path {
            &self.path
        }
    }

    /// A panic-safe checked-cleanup guard, declared before every database owner and worker.
    struct TempPath(TemporaryPath);
    impl Drop for TempPath {
        fn drop(&mut self) {
            let result = self.0.cleanup.checked_cleanup();
            if !std::thread::panicking() {
                result.expect("clean up temporary database");
            }
        }
    }

    fn tmp_path(tag: &str) -> TemporaryPath {
        let cleanup = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve(&format!("stress-server-{tag}"))
                .expect("reserve temporary database"),
        );
        let path = cleanup.path().expect("reserved path remains available");
        TemporaryPath { path, cleanup }
    }

    struct TemporaryDatabase<H>(OwnedTemporaryDatabase<H>);

    impl<H> TemporaryDatabase<H> {
        fn create<E>(
            path: &TemporaryPath,
            constructor: impl FnOnce(&std::path::Path) -> Result<H, E>,
        ) -> Result<Self, TemporaryConstructionError<E>> {
            OwnedTemporaryDatabase::create(&path.cleanup, constructor).map(Self)
        }
    }

    impl<H> std::ops::Deref for TemporaryDatabase<H> {
        type Target = H;

        fn deref(&self) -> &Self::Target {
            self.0.handle()
        }
    }

    fn claim(db: &Database) -> Arc<ActiveServiceGuard> {
        Arc::new(db.try_claim_service(0).expect("claim the serving slot"))
    }

    fn no_params() -> HashMap<String, Value> {
        HashMap::new()
    }

    fn cfg(max_write_queue_depth: usize) -> ServerConfig {
        ServerConfig {
            max_write_queue_depth,
            ..ServerConfig::default()
        }
    }

    /// Poll a future exactly once with a no-op waker -- the SAME technique `phase5_gate`'s own
    /// `poll_once` uses, re-derived locally.
    fn poll_once<F: Future + Unpin>(fut: &mut F) -> Poll<F::Output> {
        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);
        // Unconstrained: with the task's cooperative budget used up, a budgeted wait can report
        // pending without completing, and the no-op waker never polls it again.
        Pin::new(&mut tokio::task::coop::unconstrained(fut)).poll(&mut cx)
    }

    /// Round-1 review finding: an assertion failure BEFORE the sentinel's own latch is explicitly
    /// opened would otherwise leave the writer thread parked forever, and dropping `WriterLane` joins
    /// that thread -- hanging the whole test binary on panic unwind rather than reporting the real
    /// failure. Declared immediately after the value it guards (panic-safe RAII, matching
    /// `phase5_gate.rs`'s own established `LatchRelease` pattern, re-derived locally): drops BEFORE the
    /// guarded value on unwind (reverse declaration order), opening the latch before that value's own
    /// `Drop` ever tries to join the parked thread.
    struct LatchRelease(Arc<Latch>);
    impl Drop for LatchRelease {
        fn drop(&mut self) {
            self.0.open();
        }
    }

    /// The read-executor analogue of [`LatchRelease`], for [`CapLatch`] -- re-derived locally matching
    /// `phase5_gate.rs`'s own established `CapLatchRelease` pattern.
    struct CapLatchRelease(Arc<CapLatch>);
    impl Drop for CapLatchRelease {
        fn drop(&mut self) {
            self.0.open();
        }
    }

    /// The longest any thread-blocking wait in these tests may last: far above what a loaded host
    /// needs, and below the test runner's own kill limit, so a stuck wait fails here with a message.
    const WAIT_LIMIT: std::time::Duration = std::time::Duration::from_secs(60);

    /// Block on an arrival signal, naming what was awaited if it does not come within [`WAIT_LIMIT`].
    fn await_arrival(arrived: &std::sync::mpsc::Receiver<()>, what: std::fmt::Arguments<'_>) {
        arrived
            .recv_timeout(WAIT_LIMIT)
            .unwrap_or_else(|e| panic!("waited {WAIT_LIMIT:?} for {what}: {e}"));
    }

    /// A start gate for `total` racing participants: [`StartGate::arrive_and_wait`] blocks each
    /// caller until every participant has arrived, then releases all of them together -- giving
    /// `wave` racing threads the SAME "genuinely simultaneous start" property `std::sync::Barrier`
    /// gives on the happy path, but WITHOUT `Barrier`'s fatal failure mode: if fewer than `total`
    /// participants ever arrive (e.g. `std::thread::Scope::spawn` itself panics on OS thread
    /// creation failure partway through spawning a 1,024-thread wave -- round-2 review finding), a
    /// `Barrier` would leave every already-arrived thread waiting forever, which then deadlocks
    /// `std::thread::scope`'s own implicit join of those already-spawned threads during unwind
    /// (before `LatchRelease` ever gets a chance to run). [`StartGate::abort`] force-opens the gate
    /// regardless of arrival count, releasing every waiter immediately; [`StartGateAbortOnUnwind`]
    /// is the RAII guard that calls it, declared as the FIRST local inside the `std::thread::scope`
    /// closure (so it is dropped LAST among that closure's own locals during unwind, but still
    /// strictly BEFORE `thread::scope`'s own external join machinery runs -- a panic inside the
    /// closure body unwinds the closure's OWN stack frame, running every local's `Drop`, before
    /// control ever returns to `thread::scope`'s calling function). On the happy path this
    /// degenerates the "genuinely simultaneous start" guarantee for that one failed wave only,
    /// which is acceptable: the wave was already going to fail/panic in that case, so avoiding a
    /// permanent hang matters more than preserving barrier semantics on an already-doomed run.
    struct StartGate {
        state: std::sync::Mutex<StartGateState>,
        condvar: std::sync::Condvar,
    }

    struct StartGateState {
        arrived: usize,
        total: usize,
        open: bool,
    }

    impl StartGate {
        fn new(total: usize) -> Self {
            StartGate {
                state: std::sync::Mutex::new(StartGateState {
                    arrived: 0,
                    total,
                    open: total == 0,
                }),
                condvar: std::sync::Condvar::new(),
            }
        }

        fn arrive_and_wait(&self) {
            let mut state = self.state.lock().expect("start gate lock");
            state.arrived += 1;
            if state.arrived >= state.total {
                state.open = true;
                self.condvar.notify_all();
                return;
            }
            let (state, wait) = self
                .condvar
                .wait_timeout_while(state, WAIT_LIMIT, |state| !state.open)
                .expect("start gate wait");
            let (arrived, total) = (state.arrived, state.total);
            drop(state);
            assert!(
                !wait.timed_out(),
                "waited {WAIT_LIMIT:?} at the start gate: {arrived} of {total} participants arrived"
            );
        }

        fn abort(&self) {
            let mut state = self.state.lock().expect("start gate lock");
            state.open = true;
            self.condvar.notify_all();
        }
    }

    struct StartGateAbortOnUnwind<'a>(&'a StartGate);
    impl Drop for StartGateAbortOnUnwind<'_> {
        fn drop(&mut self) {
            self.0.abort();
        }
    }

    /// The writer-lane submission queue's own bounded FIFO (`sync_channel(max_write_queue_depth)`)
    /// accepts AT MOST `max_write_queue_depth` queued jobs beyond the one currently being processed --
    /// never more (silent over-admission) and never fewer (spurious rejection while capacity remains).
    ///
    /// This is the scaled-down real-repository version of the full-scale sibling
    /// `stress_writer_queue_boundary_concurrent_waves_full_scale`:
    /// 3 queue depths, 1 wave each, rather than the sweep's 19 depth and wave-size combinations.
    ///
    /// For each depth: hold one "sentinel" job at the entry latch (dequeued -- OUT of the channel's own
    /// buffer -- so the buffer starts genuinely empty), offer `depth + 1` more jobs, and require exactly
    /// `depth` of them to enqueue (`Poll::Pending` on the first poll -- `execute_write`'s own `try_send`
    /// is eagerly polled through its own nested async calls until it reaches this real `try_send`,
    /// which runs during the INITIAL poll, before the first genuine suspension point -- exactly as
    /// `phase5_gate::writer_lane_serialization` already establishes) and exactly 1 to be immediately
    /// rejected
    /// (`ServerWriteError::WriteQueueFull`). Release the sentinel, drain every accepted job, and confirm
    /// capacity genuinely returns (a fresh probe write succeeds) -- proving the rejection was a real,
    /// transient admission boundary, not a wedged or leaked queue slot.
    #[tokio::test]
    async fn stress_writer_queue_boundary_concurrent_waves() {
        for depth in [1usize, 4, 16] {
            let path = tmp_path("queue-boundary");
            let _guard = TempPath(path.clone());
            let db =
                TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");

            let (arrived_tx, arrived_rx) = std::sync::mpsc::channel::<()>();
            let entry = Arc::new(Latch::new(arrived_tx));
            let hook = WriterHook {
                entry_latch: Some(Arc::clone(&entry)),
                ..WriterHook::default()
            };
            let lane = WriterLane::new_with_hook(db.clone(), &cfg(depth), claim(&db), hook)
                .expect("build writer lane");
            // Declared AFTER `lane` (panic-safe RAII: drops before `lane` on unwind, opening the latch
            // before `lane`'s own drop tries to join the parked writer thread -- round-1 review finding).
            let _latch_release = LatchRelease(Arc::clone(&entry));

            // The sentinel: dequeued (counter +1, logged, OUT of the channel buffer), then parks.
            let mut sentinel = Box::pin(lane.execute_write(
                "CREATE (:Sentinel)".into(),
                no_params(),
                CancellationToken::new(),
                None,
            ));
            assert!(
                poll_once(&mut sentinel).is_pending(),
                "depth={depth}: sentinel enqueued, awaiting terminal"
            );
            await_arrival(
                &arrived_rx,
                format_args!("depth={depth}: the sentinel to park at the writer entry latch"),
            );

            // Offer depth+1 MORE jobs -- exactly `depth` must fit in the now-empty buffer, in order,
            // and ONLY the LAST ((depth+1)-th, index `depth`) may be immediately Busy. Asserting on
            // EACH offer's own index (not just the final accepted/rejected totals) is required: a
            // spurious early rejection followed by a later acceptance would satisfy a totals-only check
            // while proving nothing about the real boundary POSITION (round-1 review finding).
            let mut accepted = Vec::new();
            for i in 0..(depth + 1) {
                let mut fut = Box::pin(lane.execute_write(
                    format!("CREATE (:W{i})"),
                    no_params(),
                    CancellationToken::new(),
                    None,
                ));
                match poll_once(&mut fut) {
                    Poll::Pending => {
                        assert!(
                            i < depth,
                            "depth={depth}: offer {i} enqueued, but only the first `depth` offers \
                             should fit"
                        );
                        accepted.push(fut);
                    }
                    Poll::Ready(Err(ServerWriteError::WriteQueueFull)) => {
                        assert_eq!(
                            i, depth,
                            "depth={depth}: offer {i} was rejected, but only the (depth+1)-th \
                             (index {depth}) should be -- a rejection at any earlier index is a \
                             spurious under-admission"
                        );
                    }
                    Poll::Ready(other) => panic!(
                        "depth={depth}: offer {i} resolved immediately with an unexpected result: \
                         {other:?}"
                    ),
                }
            }
            assert_eq!(
                accepted.len(),
                depth,
                "depth={depth}: exactly `depth` more jobs must fit once the sentinel is running"
            );

            // Release the sentinel; every accepted job must still reach a real, committed terminal.
            entry.open();
            sentinel.await.expect("depth={depth}: sentinel terminal");
            for (i, fut) in accepted.into_iter().enumerate() {
                fut.await
                    .unwrap_or_else(|e| panic!("depth={depth}: queued job {i} terminal: {e}"));
            }

            // Capacity genuinely returns -- a fresh probe write succeeds, proving the rejection above
            // was a real, transient admission boundary, not a leaked/wedged queue slot.
            lane.execute_write(
                "CREATE (:Probe)".into(),
                no_params(),
                CancellationToken::new(),
                None,
            )
            .await
            .unwrap_or_else(|e| panic!("depth={depth}: post-drain probe write: {e}"));

            // `_guard` (declared above) runs checked cleanup at the end of this iteration;
            // `db`/`lane` drop first (reverse declaration order), matching `phase5_gate`'s own
            // established `TempPath` convention.
        }
    }

    /// The repeat count for a full-scale sweep, taken from `GRAX_STRESS_REPEATS` when set. It defaults
    /// small so the default suite stays quick on a developer machine; set the variable to the full count
    /// (200 for the writer-queue sweep, 100 for the read-admission sweep) for a dedicated-host run.
    /// A value of zero is rejected: it would make a sweep pass without running a single repetition.
    fn stress_repeats(default: u32) -> u32 {
        repeats_from(
            std::env::var("GRAX_STRESS_REPEATS").ok().as_deref(),
            default,
        )
    }

    /// The decision behind [`stress_repeats`], separate so a synthetic value can drive it.
    fn repeats_from(raw: Option<&str>, default: u32) -> u32 {
        let repeats = raw.and_then(|s| s.parse().ok()).unwrap_or(default);
        assert!(
            repeats > 0,
            "GRAX_STRESS_REPEATS must be at least 1: zero repetitions would pass without running a sweep"
        );
        repeats
    }

    /// A zero repeat count fails instead of letting a sweep pass vacuously; other values pass through.
    #[test]
    fn a_zero_repeat_count_is_rejected() {
        assert_eq!(repeats_from(None, 3), 3);
        assert_eq!(repeats_from(Some("7"), 3), 7);
        assert_eq!(repeats_from(Some("not a number"), 3), 3);
        assert!(std::panic::catch_unwind(|| repeats_from(Some("0"), 3)).is_err());
        assert!(std::panic::catch_unwind(|| repeats_from(None, 0)).is_err());
    }

    /// Full parameter sweep for `stress_writer_queue_boundary_concurrent_waves`:
    /// depths 1, 2, 8, 64, 256; at each depth, wave sizes
    /// `depth-1`, `depth`, `depth+1`, and `4*depth`; [`stress_repeats`] repetitions per point
    /// (default 3; 200 is an optional `GRAX_STRESS_REPEATS` setting).
    ///
    /// Unlike the smaller sibling test above (a caller-sequenced `poll_once`-per-offer loop, one
    /// offer polled to a decision before the next is even constructed), each wave here is offered by
    /// `wave` REAL OS threads (`std::thread::scope`) simultaneously calling `execute_write` and
    /// racing to `try_send` into the SAME shared bounded channel -- genuine concurrent contention,
    /// not a caller-imposed order. Every thread first builds its own future, then waits on a shared
    /// [`StartGate`] (sized to `wave`) so no thread's real poll/race begins until all `wave`
    /// threads are spawned and ready -- without this, an early thread could finish before a later
    /// one even starts, silently degenerating into the same sequential order the smaller sibling
    /// test already covers (round-1 review finding; a plain `std::sync::Barrier` was tried first
    /// but replaced with `StartGate` after round-2 review found a real deadlock risk in Barrier's
    /// all-or-nothing failure mode -- see `StartGate`'s own doc). After the gate opens, each thread
    /// performs exactly one synchronous poll (the same no-op-waker [`poll_once`] technique, needing no
    /// per-thread async runtime) to learn its own offer's IMMEDIATE outcome (enqueued vs.
    /// `WriteQueueFull`), then reports back over a channel; an enqueued (still-pending) future is
    /// sent back whole so it can be driven to its real terminal from the test's own async body once
    /// released. This is real OS-thread parallelism for the moment that matters (the race for the
    /// channel's bounded capacity) even though the codebase's own `rt-multi-thread`-forbidden policy
    /// means the eventual DRIVE/commit of each accepted write still serializes through Tokio's
    /// current-thread test runtime plus the one dedicated writer thread -- exactly as production
    /// always does.
    ///
    /// The total-count invariant (`min(depth, wave)` accepted, the rest immediately rejected) holds
    /// regardless of which specific racing offer wins a slot, so — unlike the smaller sibling test —
    /// this does not assert WHICH offer index is accepted, only the totals.
    ///
    /// Runs in the default suite (a few seconds at the default repeat count). For the full
    /// repeat count set `GRAX_STRESS_REPEATS=200` and run it alone, for example `cargo nextest run
    /// -p grax-server --release -E
    /// 'test(=stress_server::tests::stress_writer_queue_boundary_concurrent_waves_full_scale)'
    /// --no-capture`.
    #[tokio::test]
    async fn stress_writer_queue_boundary_concurrent_waves_full_scale() {
        type WriteResult = Result<crate::StatementOutcome, ServerWriteError>;
        enum Offer<'a> {
            Accepted(Pin<Box<dyn Future<Output = WriteResult> + Send + 'a>>),
            Rejected,
        }

        let repeats = stress_repeats(3);
        for depth in [1usize, 2, 8, 64, 256] {
            let mut waves: Vec<usize> = [depth.saturating_sub(1), depth, depth + 1, 4 * depth]
                .into_iter()
                .filter(|&w| w > 0)
                .collect();
            waves.dedup();
            for wave in waves {
                for rep in 0..repeats {
                    let path = tmp_path("queue-boundary-full");
                    let _guard = TempPath(path.clone());
                    let db = TemporaryDatabase::create(&path, |path| Database::create(path))
                        .expect("create db");

                    let (arrived_tx, arrived_rx) = std::sync::mpsc::channel::<()>();
                    let entry = Arc::new(Latch::new(arrived_tx));
                    let hook = WriterHook {
                        entry_latch: Some(Arc::clone(&entry)),
                        ..WriterHook::default()
                    };
                    let lane = WriterLane::new_with_hook(db.clone(), &cfg(depth), claim(&db), hook)
                        .expect("build writer lane");
                    let _latch_release = LatchRelease(Arc::clone(&entry));

                    let mut sentinel = Box::pin(lane.execute_write(
                        "CREATE (:Sentinel)".into(),
                        no_params(),
                        CancellationToken::new(),
                        None,
                    ));
                    assert!(
                        poll_once(&mut sentinel).is_pending(),
                        "depth={depth},wave={wave},rep={rep}: sentinel enqueued"
                    );
                    await_arrival(
                        &arrived_rx,
                        format_args!(
                            "depth={depth},wave={wave},rep={rep}: the sentinel to park at the \
                             writer entry latch"
                        ),
                    );

                    // `wave` real OS threads race to offer concurrently -- see this test's own doc
                    // comment for why `std::thread::scope` (not `tokio::spawn` on the forbidden
                    // multi-thread runtime) is the only way to get genuine racing here.
                    //
                    // Declared OUTSIDE `std::thread::scope`'s own closure (not as a closure-local),
                    // so its lifetime satisfies `Scope::spawn`'s `'scope` bound -- a value declared
                    // INSIDE the closure body cannot be borrowed by threads spawned from that same
                    // closure (`std::thread::scope`'s own well-known constraint: `'scope` must be
                    // established from a binding that outlives the closure invocation itself).
                    // Sized to `wave` so every thread's OWN offer/poll happens only after ALL `wave`
                    // threads have been spawned and are ready to race -- without this, an
                    // early-spawned thread could finish its poll before a later-spawned one even
                    // starts, degenerating into the same caller-imposed sequential order the
                    // smaller sibling test already covers, rather than proving genuine concurrent
                    // contention for the channel's bounded capacity (round-1 review finding). A
                    // `StartGate`, not a `std::sync::Barrier` -- see its own doc for why a Barrier's
                    // fatal all-or-nothing failure mode is a real deadlock risk here (round-2
                    // review finding).
                    let start = StartGate::new(wave);
                    let accepted: Vec<Pin<Box<dyn Future<Output = WriteResult> + Send + '_>>> =
                        std::thread::scope(|scope| {
                            // Declared FIRST so a panic from `scope.spawn` itself (e.g. OS thread
                            // creation failure at the 1,024-thread wave) unwinds this closure's own
                            // stack -- running this guard's `Drop` -- BEFORE `thread::scope`'s own
                            // external join-all-spawned-threads machinery ever runs, releasing every
                            // already-arrived thread instead of leaving it parked forever.
                            let _abort_on_unwind = StartGateAbortOnUnwind(&start);
                            let (tx, rx) = std::sync::mpsc::channel::<Offer<'_>>();
                            for i in 0..wave {
                                let lane = &lane;
                                let tx = tx.clone();
                                let start = &start;
                                scope.spawn(move || {
                                    let mut fut: Pin<
                                        Box<dyn Future<Output = WriteResult> + Send + '_>,
                                    > = Box::pin(lane.execute_write(
                                        format!("CREATE (:W{i})"),
                                        no_params(),
                                        CancellationToken::new(),
                                        None,
                                    ));
                                    start.arrive_and_wait();
                                    match poll_once(&mut fut) {
                                        Poll::Pending => tx
                                            .send(Offer::Accepted(fut))
                                            .expect("send accepted offer outcome"),
                                        Poll::Ready(Err(ServerWriteError::WriteQueueFull)) => tx
                                            .send(Offer::Rejected)
                                            .expect("send rejected offer outcome"),
                                        Poll::Ready(other) => panic!(
                                            "depth={depth},wave={wave},rep={rep}: unexpected \
                                         immediate offer outcome: {other:?}"
                                        ),
                                    }
                                });
                            }
                            drop(tx);
                            let mut accepted = Vec::new();
                            let mut rejected = 0usize;
                            loop {
                                let offer = match rx.recv_timeout(WAIT_LIMIT) {
                                    Ok(offer) => offer,
                                    Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => break,
                                    Err(e) => panic!(
                                        "depth={depth},wave={wave},rep={rep}: waited \
                                         {WAIT_LIMIT:?} for an offer outcome, {} of {wave} \
                                         received: {e}",
                                        accepted.len() + rejected
                                    ),
                                };
                                match offer {
                                    Offer::Accepted(fut) => accepted.push(fut),
                                    Offer::Rejected => rejected += 1,
                                }
                            }
                            let expected_accepted = depth.min(wave);
                            assert_eq!(
                                accepted.len(),
                                expected_accepted,
                                "depth={depth},wave={wave},rep={rep}: exactly min(depth,wave) \
                             offers must enqueue"
                            );
                            assert_eq!(
                            rejected,
                            wave - expected_accepted,
                            "depth={depth},wave={wave},rep={rep}: every remaining offer must be \
                             immediately rejected"
                        );
                            accepted
                        });

                    // Release the sentinel; every accepted job must still reach a real, committed
                    // terminal (driven here on the test's own single-threaded runtime -- concurrency
                    // already proved above is not needed again for correctness of the drive/commit).
                    entry.open();
                    sentinel
                        .await
                        .expect("depth={depth},wave={wave},rep={rep}: sentinel terminal");
                    for (i, fut) in accepted.into_iter().enumerate() {
                        fut.await.unwrap_or_else(|e| {
                            panic!(
                                "depth={depth},wave={wave},rep={rep}: queued job {i} terminal: {e}"
                            )
                        });
                    }

                    // Capacity genuinely returns after every wave.
                    lane.execute_write(
                        "CREATE (:Probe)".into(),
                        no_params(),
                        CancellationToken::new(),
                        None,
                    )
                    .await
                    .unwrap_or_else(|e| {
                        panic!("depth={depth},wave={wave},rep={rep}: post-drain probe write: {e}")
                    });
                }
            }
        }
    }

    /// Seed a tiny `Person` graph -- re-derived locally rather than shared with `read_executor`'s own
    /// private, module-scoped `seed` helper of the same shape (per-module-independence precedent).
    fn seed(db: &Database) {
        let w = db.storage().begin_write().unwrap();
        let person = w.intern_label("Person").unwrap();
        let name = w.intern_propkey("name").unwrap();
        w.create_node(vec![person], {
            let mut m = PropMap::new();
            m.insert(name, Value::Str("Ada".to_owned()));
            m
        })
        .unwrap();
        w.commit().unwrap();
    }

    /// A test `ServerConfig` with the given execution/admission bounds; other fields default.
    fn read_cfg(
        max_read_concurrency: usize,
        max_inflight_reads: usize,
        batch_channel_capacity: usize,
    ) -> ServerConfig {
        ServerConfig {
            max_read_concurrency,
            max_inflight_reads,
            batch_channel_capacity,
            min_per_query_budget: 4096,
            ..ServerConfig::default()
        }
    }

    async fn drain_read(handle: &mut crate::read_executor::ServerReadHandle) {
        while handle.next_batch().await.expect("clean drain").is_some() {}
    }

    /// The execution-permit cap (`max_read_concurrency`) bounds how many reads may DRIVE
    /// concurrently; every read beyond the cap must wait on the permit rather than execute, and the
    /// live count returns exactly to baseline once every read completes.
    ///
    /// This is the scaled-down real-repository version of the full-scale sibling
    /// `stress_read_admission_cap_matrix_full_scale`: 3 `(concurrency, inflight)` points, 1 wave each,
    /// rather than the sweep's 18 combinations of point and offered count.
    #[tokio::test]
    async fn stress_read_admission_cap_matrix() {
        for (concurrency, inflight) in [(1usize, 4usize), (2, 8), (4, 16)] {
            let path = tmp_path("admission-cap");
            let _guard = TempPath(path.clone());
            let db =
                TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
            seed(&db);

            let (arrived_tx, arrived_rx) = std::sync::mpsc::channel::<()>();
            let latch = Arc::new(CapLatch::new(arrived_tx));
            let mut hook = TestHook::default();
            hook.latch = Some(Arc::clone(&latch));
            let exec = ServerReadExecutor::new_with_hook(
                db.clone(),
                &read_cfg(concurrency, inflight, 8),
                claim(&db),
                hook,
            );
            // Declared AFTER `exec` (panic-safe RAII: an assertion failure while a drive is parked
            // would otherwise leave the parked `spawn_blocking` task stuck forever, potentially
            // hanging Tokio runtime shutdown -- round-1 review finding).
            let _latch_release = CapLatchRelease(Arc::clone(&latch));

            let src = "MATCH (p:Person) RETURN p.name";

            // Launch exactly `concurrency` reads; each returns its handle after `Columns`, then parks
            // in its drive at the shared latch.
            let mut handles = Vec::new();
            for _ in 0..concurrency {
                let handle = exec
                    .execute_read(src.into(), HashMap::new(), CancellationToken::new())
                    .await
                    .unwrap_or_else(|e| {
                        panic!("concurrency={concurrency},inflight={inflight}: read starts: {e}")
                    });
                handles.push(handle);
            }
            for n in 0..concurrency {
                await_arrival(
                    &arrived_rx,
                    format_args!(
                        "concurrency={concurrency},inflight={inflight}: a drive to park, {n} of \
                         {concurrency} parked"
                    ),
                );
            }
            assert_eq!(
                latch.peak(),
                concurrency,
                "concurrency={concurrency},inflight={inflight}: peak in-drive concurrency reaches the cap"
            );
            assert_eq!(
                exec.active_reads(),
                concurrency,
                "concurrency={concurrency},inflight={inflight}: all permits held while parked"
            );

            // One more read beyond the execution cap must wait on the permit -- poll to Pending
            // deterministically rather than opening a snapshot or driving.
            let mut extra =
                Box::pin(exec.execute_read(src.into(), HashMap::new(), CancellationToken::new()));
            assert!(
                poll_once(&mut extra).is_pending(),
                "concurrency={concurrency},inflight={inflight}: a read beyond the cap must wait"
            );
            assert_eq!(
                exec.active_reads(),
                concurrency,
                "concurrency={concurrency},inflight={inflight}: the waiting read holds no permit"
            );

            // Release; the `concurrency` parked drives finish and free their permits.
            latch.open();
            for handle in &mut handles {
                drain_read(handle).await;
            }

            // The extra read now proceeds on a freed permit.
            let mut extra_handle = extra.await.unwrap_or_else(|e| {
                panic!("concurrency={concurrency},inflight={inflight}: extra read proceeds: {e}")
            });
            drain_read(&mut extra_handle).await;

            assert_eq!(
                latch.peak(),
                concurrency,
                "concurrency={concurrency},inflight={inflight}: peak never exceeded the cap"
            );
            assert_eq!(
                exec.active_reads(),
                0,
                "concurrency={concurrency},inflight={inflight}: every permit returns to baseline"
            );
        }
    }

    /// Full parameter-MATRIX sweep of `stress_read_admission_cap_matrix`'s own EXECUTION-CONCURRENCY
    /// boundary -- **this test does NOT validate the
    /// separate `max_inflight_reads` ADMISSION-cap boundary** (`ServerReadError::AdmissionFull`);
    /// see the scope note below for exactly why; that boundary is real, not-yet-done work. What IS
    /// covered: `(max_read_concurrency, max_inflight_reads)` at
    /// `(1,1)`, `(1,8)`, `(2,2)`, `(2,17)`, `(8,8)`, `(8,64)`; at each point, offered-read counts
    /// `cap-1`, `cap`, `cap+1`, `2*cap`, `8*cap` (`cap` = `max_read_concurrency`, matching the
    /// smaller sibling test's own boundary property, generalized here to `expected_running =
    /// concurrency.min(wave)` rather than assuming `wave == concurrency`); [`stress_repeats`]
    /// repetitions per point (default 3; 100 is an optional `GRAX_STRESS_REPEATS` setting).
    ///
    /// **Scope note (deliberate, documented restriction).** An offered count is skipped whenever it
    /// exceeds `max_inflight_reads` for that point (`w > 0 && w <= inflight`) -- offering MORE reads
    /// than the admission cap would trigger
    /// `ServerReadError::AdmissionFull` (whose real precondition is exhausting the
    /// `max_inflight_reads` semaphore), a real, distinct boundary
    /// (queued reads, and reads with work or output still outstanding, hold admission slots)
    /// that neither this test nor its smaller sibling covers. Testing it correctly needs to
    /// classify a THIRD immediate outcome (admission-rejected, not merely pending-on-permit or
    /// parked-in-drive); that is real, valuable, not-yet-done follow-on work. Mixing it in here
    /// under the guise of "scaling up" would silently narrow what "accepted" means without saying so;
    /// skipping those combinations keeps every
    /// assertion below well-defined and honest about what it actually proves.
    ///
    /// Runs in the default suite (a few seconds at the default repeat count). For the full
    /// repeat count set `GRAX_STRESS_REPEATS=100` and run it alone, for example `cargo nextest run
    /// -p grax-server --release -E
    /// 'test(=stress_server::tests::stress_read_admission_cap_matrix_full_scale)' --no-capture`.
    #[tokio::test]
    async fn stress_read_admission_cap_matrix_full_scale() {
        let repeats = stress_repeats(3);
        for (concurrency, inflight) in [(1usize, 1usize), (1, 8), (2, 2), (2, 17), (8, 8), (8, 64)]
        {
            let cap = concurrency;
            let mut waves: Vec<usize> = [cap.saturating_sub(1), cap, cap + 1, 2 * cap, 8 * cap]
                .into_iter()
                .filter(|&w| w > 0 && w <= inflight)
                .collect();
            waves.dedup();
            for wave in waves {
                for rep in 0..repeats {
                    let path = tmp_path("admission-cap-full");
                    let _guard = TempPath(path.clone());
                    let db = TemporaryDatabase::create(&path, |path| Database::create(path))
                        .expect("create db");
                    seed(&db);

                    let (arrived_tx, arrived_rx) = std::sync::mpsc::channel::<()>();
                    let latch = Arc::new(CapLatch::new(arrived_tx));
                    let mut hook = TestHook::default();
                    hook.latch = Some(Arc::clone(&latch));
                    // A second gate, ahead of `Columns`. `latch` alone parks a drive only after it
                    // has published `Columns`, which a fast producer can do before its offer is
                    // first polled, resolving that offer at once.
                    let (held_tx, _held_rx) = std::sync::mpsc::channel::<()>();
                    let pre_columns = Arc::new(CapLatch::new(held_tx));
                    hook.pre_columns_hold = Some(Arc::clone(&pre_columns));
                    let exec = ServerReadExecutor::new_with_hook(
                        db.clone(),
                        &read_cfg(concurrency, inflight, 8),
                        claim(&db),
                        hook,
                    );
                    let _latch_release = CapLatchRelease(Arc::clone(&latch));
                    let _pre_columns_release = CapLatchRelease(Arc::clone(&pre_columns));

                    let src = "MATCH (p:Person) RETURN p.name";
                    let expected_running = concurrency.min(wave);

                    // Start every wave with this task's cooperative budget used up, the state in
                    // which a budgeted offer takes no permit and its drive never arrives. The
                    // bound covers a runtime that sets no budget.
                    for _ in 0..1024 {
                        if !tokio::task::coop::has_budget_remaining() {
                            break;
                        }
                        tokio::task::coop::consume_budget().await;
                    }
                    assert!(
                        !tokio::task::coop::has_budget_remaining(),
                        "the cooperative budget must be used up before the offers"
                    );

                    // Offer all `wave` reads; each must poll to Pending immediately (held before
                    // publishing `Columns` if it got a permit, waiting on the permit semaphore
                    // otherwise -- `wave <= inflight` above rules out an immediate `AdmissionFull`
                    // here).
                    let mut offers = Vec::new();
                    for _ in 0..wave {
                        let mut fut = Box::pin(exec.execute_read(
                            src.into(),
                            HashMap::new(),
                            CancellationToken::new(),
                        ));
                        assert!(
                            poll_once(&mut fut).is_pending(),
                            "concurrency={concurrency},inflight={inflight},wave={wave},rep={rep}: \
                             every offered read must poll pending, never resolve immediately"
                        );
                        offers.push(fut);
                    }
                    // Every offer has been polled, so drives may now publish `Columns`.
                    pre_columns.open();
                    // A permit is counted by the poll that takes it, so the count is already final.
                    assert_eq!(
                        exec.active_reads(),
                        expected_running,
                        "concurrency={concurrency},inflight={inflight},wave={wave},rep={rep}: exactly \
                         min(concurrency, wave) offers must hold a permit after their first poll"
                    );

                    // Exactly `expected_running` reach the shared latch (the rest wait on the
                    // permit semaphore, signaling nothing).
                    for n in 0..expected_running {
                        await_arrival(
                            &arrived_rx,
                            format_args!(
                                "concurrency={concurrency},inflight={inflight},wave={wave},\
                                 rep={rep}: a drive to park, {n} of {expected_running} parked"
                            ),
                        );
                    }
                    assert_eq!(
                        latch.peak(),
                        expected_running,
                        "concurrency={concurrency},inflight={inflight},wave={wave},rep={rep}: \
                         peak in-drive concurrency reaches min(concurrency,wave)"
                    );
                    assert_eq!(
                        exec.active_reads(),
                        expected_running,
                        "concurrency={concurrency},inflight={inflight},wave={wave},rep={rep}: \
                         exactly min(concurrency,wave) permits held"
                    );

                    // Release; every offered read (whether parked or merely waiting) now proceeds
                    // to a real terminal.
                    latch.open();
                    for (i, fut) in offers.into_iter().enumerate() {
                        let mut handle = fut.await.unwrap_or_else(|e| {
                            panic!(
                                "concurrency={concurrency},inflight={inflight},wave={wave},\
                                 rep={rep}: offer {i} proceeds: {e}"
                            )
                        });
                        drain_read(&mut handle).await;
                    }

                    assert_eq!(
                        latch.peak(),
                        expected_running,
                        "concurrency={concurrency},inflight={inflight},wave={wave},rep={rep}: \
                         peak never exceeded min(concurrency,wave)"
                    );
                    assert_eq!(
                        exec.active_reads(),
                        0,
                        "concurrency={concurrency},inflight={inflight},wave={wave},rep={rep}: \
                         every permit returns to baseline"
                    );
                }
            }
        }
    }
}
