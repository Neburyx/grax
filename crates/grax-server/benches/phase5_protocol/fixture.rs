//! The Phase 5 Slice 21c benchmark-owned fixture lifecycle (21c-S9).
//!
//! Bundles ONE temporary, benchmark-owned [`grax::Database`], a REAL started
//! [`grax_server::ExecutionService`] ("the service"), and a dedicated current-thread Tokio runtime
//! (`harness::runtime`, 21c-S2) this fixture uses to drive the service's own public async shutdown
//! bridge. [`Fixture::new`] starts the service with [`ServerConfig::default`]; [`Fixture::with_config`]
//! (21c-S16) starts it with a caller-supplied [`ServerConfig`] instead — a later story's (21c-S17)
//! `read_executor_scaling` curve needs several fixtures, each with a different `max_read_concurrency`,
//! and this is the seam that lets it build one without duplicating this whole construction sequence.
//! [`Fixture::teardown`] is the EXPLICIT lifecycle boundary this story's acceptance requires: it
//! attempts EVERY release step regardless of whether an earlier one failed, aggregating every violation
//! into the returned `Vec<TeardownError>` rather than stopping at the first — so a caller (or a test)
//! learns about every unreleased resource, not just the first one encountered. It verifies BOTH the
//! shared `MemoryGovernor`'s reservation total AND the live open-read-transaction (snapshot) count have
//! stayed at the baselines recorded immediately AFTER the service starts (not before — see below for
//! why); gracefully shuts down the service via `grax_server::shutdown` (round-1 review finding — see
//! this module's own construction rationale below for why an earlier, incorrect design believed no
//! public graceful shutdown path existed); shuts down the dedicated runtime; and closes the fixture's
//! [`OwnedTemporaryDatabase`] through portable checked lifecycle cleanup — AFTER releasing the service
//! and runtime, so on the intended usage (no other live handle anywhere) storage is genuinely closed
//! before destruction is attempted (reporting a genuine cleanup failure, not merely discarding it).
//! This does NOT guarantee no OTHER handle exists elsewhere — a caller that leaks a `ReadTxn` (which
//! owns its own storage-backed view, independent of `Fixture`'s own database owner) past the fixture's
//! own lifetime (a caller bug the snapshot baseline check above already detects and reports) keeps the
//! backing storage open independently of the fixture's own close; checked cleanup reports that refusal.
//! The lifecycle authority's ordinary drop path remains the best-effort fallback for a caller that
//! panics or never calls `teardown`, not the primary, failure-reporting cleanup path.
//!
//! `grax_server::shutdown` (re-exported from `runtime_bridge::shutdown`, `crates/grax-server/src/
//! lib.rs`) is the approved, fully PUBLIC minimal shutdown facade (Phase 5 Slice 20.2-S4d): it runs the
//! service's complete synchronous D7 shutdown coordinator on Tokio's blocking pool and returns a
//! [`ShutdownReport`]. An earlier design of this fixture believed `ExecutionService::shutdown` (which
//! IS `pub(crate)`, invisible to this foreign bench/test crate) was the only shutdown mechanism, and
//! concluded no graceful public path existed — that premise was wrong; `grax_server::shutdown` exists
//! specifically for exactly this kind of external caller.
//!
//! **What each baseline actually detects (round 4 correction):** a leaked
//! [`grax_core::resource::Reservation`] only holds an `Arc<GovInner>` — governor ACCOUNTING, never a
//! storage reference — so it is caught ONLY by the reservation-total check, never by the snapshot check,
//! and never keeps the backing storage file open. A leaked `grax::ReadTxn` owns an actual storage-backed
//! view, so it is caught by the snapshot (`open_read_txn_count`) check AND independently keeps storage
//! open (relevant to the removal-timing note above). Neither check detects a plain, untracked `Database`
//! clone retained past the fixture's own lifetime (e.g. via `fixture.database().clone()`) — such a clone
//! shares the same underlying `Arc`-based storage without opening a transaction or holding a reservation,
//! so it is outside both baselines' detection scope; this fixture does not claim to catch that case.
//!
//! **Why the baseline is recorded AFTER `ExecutionService::start`, not before it:** starting the service
//! reserves several of its own resources up front — e.g. the bounded log's `MemoryOwner::Logging`
//! reservation (`crates/grax/src/log.rs`). These ARE released during graceful shutdown
//! (`BoundedLogController::flush_and_join` explicitly drops that reservation as part of the D7
//! sequence) — a pre-service-start baseline is not "never reclaimable," it is simply STILL HELD at the
//! point `teardown` checks it, which runs BEFORE `grax_server::shutdown` executes. Recording the
//! baseline right after the service starts, and checking it before shutdown runs, instead proves no
//! EXTRA (e.g. elastic per-query) reservation accumulates during the fixture's own idle lifetime between
//! construction and `teardown` — a property of THIS fixture's own usage, deliberately independent of
//! whether `grax-server`'s own shutdown sequence correctly releases what it itself reserved (that is
//! `grax-server`'s own, separately-tested concern).
//!
//! **Why `Fixture` still has no full `Drop` impl:** NOT because skipping `teardown` would otherwise leak
//! forever — `WriterLaneInner::drop` (`crates/grax-server/src/writer.rs`) and `IndexScheduler::drop`
//! (`crates/grax-storage/src/scheduler.rs`) both already provide last-owner, best-effort safety nets that
//! run even on a bare `Fixture` drop. What EXPLICIT `teardown` uniquely provides is the ORDERED,
//! OBSERVABLE D7 shutdown outcome and typed, aggregated error reporting this story's acceptance text
//! asks for — an automatic `Drop` cannot surface a `Result`, so it stays behind the explicit call.

use grax::Database;
use grax_server::{ExecutionService, ServerConfig, ShutdownStatus};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use std::sync::Arc;
use std::time::Duration;

/// A bench-local equivalent of `grax_storage::db::NoopEffectsSink` (21c-S29) — that type exists but is
/// not re-exported from `grax-storage`'s `lib.rs` (only the `EffectsSink` trait is), so
/// [`Fixture::with_custom_capacity`], as an external caller of
/// `grax_storage::Database::create_with_config`, defines its own trivial discarding sink rather than
/// requiring a production-code re-export change for this additive, Standard-triage story.
struct BenchNoopEffectsSink;

impl grax_storage::EffectsSink for BenchNoopEffectsSink {
    fn consume(&self, _effects: grax_storage::CommitEffects) {}
}

/// Why one of [`Fixture::teardown`]'s release steps failed. `teardown` attempts every step regardless of
/// an earlier failure, returning every violation found (never just the first).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TeardownError {
    ReservationNotRestored {
        baseline_bytes: usize,
        observed_bytes: usize,
    },
    SnapshotNotRestored {
        baseline_open_read_txns: u64,
        observed_open_read_txns: u64,
    },
    ServiceShutdownFailed(ShutdownStatus),
    ServiceShutdownTaskFailed,
    TempFileRemovalFailed,
}

/// One benchmark-owned temporary database, a real started execution service, and a dedicated
/// current-thread runtime, torn down explicitly via [`Fixture::teardown`].
/// Matches this repository's established temporary-database convention
/// (`crates/grax-server/tests/phase5_service.rs`). Installed BEFORE `Database::create` is even attempted
/// (see [`Fixture::new`]), so a panic anywhere after this point still cleans up the file.
pub(crate) struct Fixture {
    service: Arc<ExecutionService>,
    runtime: tokio::runtime::Runtime,
    /// The governor's reservation total recorded immediately after the service starts, before any
    /// caller activity — the baseline `teardown` proves is restored (checked BEFORE `grax_server::
    /// shutdown` runs; see the module doc for why this deliberately does not re-verify grax-server's own
    /// shutdown-time release correctness).
    baseline_reserved_bytes: usize,
    /// The live open-read-transaction (snapshot) count recorded at the same moment.
    baseline_open_read_txns: u64,
    db_path: std::path::PathBuf,
    db: OwnedTemporaryDatabase<Database>,
    cleanup_authority: TemporaryCleanupAuthority,
}

/// A scheduler cadence that leaves a short-lived bench/test fixture QUIESCENT: `poll_interval` is set
/// far beyond any fixture's own lifetime, so the index scheduler's PERIODIC maintenance tick — which
/// opens its OWN counted read snapshots through the same database-wide counter every fixture's
/// teardown baseline check reads — never fires while the fixture is alive (21c-S33).
///
/// This does NOT suppress index bring-up: a `create_index` commit publishes a wake that
/// `WakeSignal::wait` consumes IMMEDIATELY, bypassing `poll_interval` entirely (documented in
/// `crates/grax-storage/src/scheduler.rs` and relied on by 21c-S18's own audited runner), so an index
/// still reaches Online exactly as before. It suppresses only the REPEATED, time-driven ticks that
/// have no bearing on a fixture's own workload but can land a scheduler-owned snapshot inside the
/// baseline/teardown comparison window.
fn quiesced_scheduler_config() -> grax::SchedulerConfig {
    grax::SchedulerConfig {
        poll_interval: std::time::Duration::from_secs(3600),
        ..grax::SchedulerConfig::default()
    }
}

/// Blocks (bounded) until this database's index scheduler has completed at least one FULL tick and
/// gone idle, so a baseline captured afterward cannot include a scheduler-owned snapshot from the
/// unavoidable first tick (which fires immediately on spawn regardless of `poll_interval`).
///
/// Bounded by an explicit deadline rather than looping forever: a persistently failing tick never
/// increments `scheduler_idle_waits`, and a panicked scheduler worker could exit without ever doing
/// so — a genuinely stuck scheduler is a real defect a fixture should surface loudly, not hang on.
fn wait_for_first_scheduler_idle(db: &Database) {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while db.scheduler_idle_waits() == 0 {
        assert!(
            std::time::Instant::now() < deadline,
            "the index scheduler did not complete its first tick within the deadline (state: {:?})",
            db.scheduler_state()
        );
        std::thread::yield_now();
    }
}

impl Fixture {
    /// Creates a fresh temporary database, starts a real [`ExecutionService`] against it with
    /// [`ServerConfig::default`], and a dedicated current-thread runtime — a thin convenience wrapper
    /// delegating to [`Fixture::with_config`] (21c-S16).
    pub(crate) fn new() -> Fixture {
        Self::with_config(ServerConfig::default())
    }

    /// Creates a fresh temporary database, starts a real [`ExecutionService`] against it with the
    /// CALLER-SUPPLIED `config` (21c-S16 — [`Fixture::new`]'s own prior hard-coded
    /// `ServerConfig::default()` call is now this function's own default-config special case), and a
    /// dedicated current-thread runtime, recording both reservation and snapshot-count baselines
    /// immediately AFTER the service starts (see the module doc for why). Lets a later story (21c-S17's
    /// `read_executor_scaling` curve) start several fixtures across a run, each with a DIFFERENT
    /// `max_read_concurrency`, without duplicating this whole construction sequence. A thin wrapper
    /// delegating to [`Fixture::with_config_and_scheduler`] (21c-S18) with the QUIESCED index-scheduler
    /// cadence (21c-S33) — not the database's own default — so no periodic maintenance tick fires
    /// during the fixture's lifetime.
    pub(crate) fn with_config(config: ServerConfig) -> Fixture {
        Self::with_config_and_scheduler(config, quiesced_scheduler_config())
    }

    /// Creates a fresh temporary database with the CALLER-SUPPLIED index-scheduler cadence
    /// (`scheduler_config`) as well as the caller-supplied service `config` (21c-S18). The index
    /// scheduler's own periodic maintenance tick (`reclaim_failed_generations`/`due_index_jobs`/history
    /// pruning) opens its OWN counted read snapshots independent of anything this benchmark's own
    /// dispatched reads do — a later story's own concurrency-bound audit (21c-S18's
    /// `run_audited_concurrency_point`) needs to eliminate that source of noise from its own
    /// `open_read_txn_count()` samples, which this constructor lets it do by passing a scheduler
    /// config with a very large `poll_interval` (the scheduler's OWN first tick still runs immediately
    /// on spawn regardless of `poll_interval` — this only suppresses REPEATED ticks during the
    /// fixture's own brief lifetime, which is what an audited caller actually needs, since it
    /// additionally waits for that first tick to go idle before starting its own dispatch — see
    /// `read_executor_scaling.rs`'s own module doc for the full audit design). Uses
    /// `grax::Database::create_with_scheduler_config` (already public) in place of `Database::create`;
    /// otherwise identical to [`Fixture::with_config`].
    pub(crate) fn with_config_and_scheduler(
        config: ServerConfig,
        scheduler_config: grax::SchedulerConfig,
    ) -> Fixture {
        // `env::temp_dir()` resolves to `/tmp`, which is `tmpfs` (RAM-backed) on some hosts — on such
        // a host `fsync` against this file never reaches durable media, silently invalidating any
        // `Durability::Immediate`-sensitive measurement (ADR-077). Collecting `p5`/HF-4 evidence
        // requires `TMPDIR` pointed at a real filesystem first.
        // Installed FIRST — before `Database::create_with_scheduler_config` is even attempted — so a
        // panic anywhere after this point still cleans up the file via `Drop`.
        let cleanup_authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("server-phase5-protocol")
                .expect("reserving the fixture's temporary database target succeeds"),
        );
        let db_path = cleanup_authority
            .path()
            .expect("a newly reserved fixture target is available");
        let db = OwnedTemporaryDatabase::create(&cleanup_authority, |path| {
            Database::create_with_scheduler_config(path, scheduler_config)
        })
        .expect("creating the fixture's temporary database succeeds");
        let runtime = super::runtime::current_thread_runtime();
        let service = ExecutionService::start(db.handle().clone(), config)
            .expect("starting the fixture's execution service succeeds against the given config");
        // Recorded AFTER the service starts and BEFORE `teardown` ever runs `grax_server::shutdown` —
        // see the module doc for why this is the correct comparison point (it proves no EXTRA
        // reservation/snapshot accumulates during the fixture's own idle use, independent of whether
        // grax-server's own shutdown sequence later releases what it itself reserved).
        //
        // Captured only AFTER the scheduler's own unavoidable first tick has completed and gone idle
        // (21c-S33): otherwise the baseline can be taken MID-TICK, recording a
        // scheduler-owned snapshot that is released later, and teardown then reports a FALSE
        // `SnapshotNotRestored` leak. Combined with `quiesced_scheduler_config`'s suppression of
        // repeated ticks, this closes the CONSTRUCTION direction of that race
        // (`baseline: 1, observed: 0` from a mid-tick baseline).
        //
        // The teardown direction (`baseline: 0, observed: 1`) is addressed separately: a
        // `create_index` wake bypasses `poll_interval`, so `dataset::build_dataset` waits for that
        // exact post-commit wake's correlated completion watermark before returning. The scheduler's
        // condition-variable wait rechecks its protected predicate, so a later spurious return cannot
        // start another maintenance tick during the fixture's lifetime.
        wait_for_first_scheduler_idle(db.handle());
        let baseline_reserved_bytes = db.handle().governor().in_use();
        let baseline_open_read_txns = db.handle().storage().open_read_txn_count();

        Fixture {
            service,
            runtime,
            baseline_reserved_bytes,
            baseline_open_read_txns,
            db_path,
            db,
            cleanup_authority,
        }
    }

    /// Default write limits with the write lane (`max_write_bytes`) set to `mib` MiB. A custom
    /// capacity fixture must fund its store cache, the dictionary floor, this lane and its readers
    /// within its small total ceiling, so each caller names the lane it needs.
    pub(crate) fn lane_limits(mib: u64) -> grax_storage::WriteLimits {
        grax_storage::WriteLimits {
            max_write_bytes: mib << 20,
            ..grax_storage::WriteLimits::default()
        }
    }

    /// Creates a fresh temporary database over a CALLER-SUPPLIED [`grax_storage::MemoryConfig`]
    /// (21c-S29), instead of the storage layer's own default — lets a later story (21c-S31's HF-6
    /// larger-than-cache witness) configure a SMALLER-than-default per-database governor ceiling and
    /// store cache, so a bounded, deterministic dataset (21c-S30) can be made genuinely larger than the
    /// cache without needing an enormous, slow-to-build dataset. Builds the underlying
    /// `grax_storage::Database` directly via `grax_storage::Database::create_with_config` (already
    /// `pub`) with the caller's `grax_storage::WriteLimits` and a bench-local no-op `EffectsSink`
    /// ([`BenchNoopEffectsSink`] — `grax_storage::db::NoopEffectsSink` itself is not re-exported from
    /// `grax-storage`'s `lib.rs`), then wraps it into the full `grax::Database` facade via the
    /// `Database::from_storage_with_scheduler_config_for_test` test seam — the additive,
    /// `#[doc(hidden)]` cadence-aware sibling this story adds to `grax` alongside the pre-existing
    /// `from_storage_for_test` (Phase 5 Slice 11a), because that one hard-codes the DEFAULT scheduler
    /// cadence and accepts no cadence argument, leaving this path the only constructor that could not
    /// be quiesced at all. Otherwise identical to
    /// [`Fixture::with_config`]'s own construction sequence (quiesced scheduler cadence, same
    /// baseline-recording sequence, same panicking `.expect` construction-failure convention) — this
    /// story changes only HOW the underlying `grax_storage::Database` is built (via
    /// `create_with_config` instead of `create`).
    pub(crate) fn with_custom_capacity(
        config: ServerConfig,
        memory: grax_storage::MemoryConfig,
        limits: grax_storage::WriteLimits,
    ) -> Fixture {
        // See the `TMPDIR`/`tmpfs` note on `with_config_and_scheduler` above (ADR-077) — same trap.
        // Installed FIRST — before `Database::create_with_config` is even attempted — so a panic
        // anywhere after this point still cleans up the file via `Drop`.
        let cleanup_authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("server-phase5-protocol-capacity")
                .expect("reserving the fixture's custom-capacity target succeeds"),
        );
        let db_path = cleanup_authority
            .path()
            .expect("a newly reserved custom-capacity target is available");
        let db = OwnedTemporaryDatabase::create(&cleanup_authority, |path| {
            let storage = grax_storage::Database::create_with_config(
                path,
                limits,
                memory,
                Box::new(BenchNoopEffectsSink),
            )?;
            // Quiesced like every other constructor (21c-S33). Built through the ADDITIVE production
            // seam `Database::from_storage_with_scheduler_config_for_test` rather than
            // `from_storage_for_test`, which hard-codes the DEFAULT cadence and accepts no cadence
            // argument — leaving this path, which backs the longest-running larger-than-cache and
            // HF-6 fixtures, the only one that could not be quiesced at all.
            Database::from_storage_with_scheduler_config_for_test(
                storage,
                quiesced_scheduler_config(),
            )
        })
        .expect("creating and wrapping the custom-capacity database succeeds");
        let runtime = super::runtime::current_thread_runtime();
        let service = ExecutionService::start(db.handle().clone(), config)
            .expect("starting the fixture's execution service succeeds against the given config");
        // Recorded AFTER the service starts AND after the scheduler's first tick has gone idle,
        // matching every other constructor's own baseline timing (see the module doc, and
        // `wait_for_first_scheduler_idle` for the race this closes).
        wait_for_first_scheduler_idle(db.handle());
        let baseline_reserved_bytes = db.handle().governor().in_use();
        let baseline_open_read_txns = db.handle().storage().open_read_txn_count();

        Fixture {
            service,
            runtime,
            baseline_reserved_bytes,
            baseline_open_read_txns,
            db_path,
            db,
            cleanup_authority,
        }
    }

    /// The fixture's database, for a caller's own use before teardown.
    pub(crate) fn database(&self) -> &Database {
        self.db.handle()
    }

    /// The fixture's real, started execution service, for a caller's own use before teardown.
    pub(crate) fn service(&self) -> &Arc<ExecutionService> {
        &self.service
    }

    /// The fixture's dedicated runtime, for a caller's own async work before teardown.
    pub(crate) fn runtime(&self) -> &tokio::runtime::Runtime {
        &self.runtime
    }

    /// The fixture's temporary database file path.
    pub(crate) fn database_path(&self) -> &std::path::Path {
        &self.db_path
    }

    /// A shared cleanup authority for a caller that deliberately holds an external database product
    /// across [`Self::teardown`] and must retry checked cleanup after releasing it.
    pub(crate) fn cleanup_authority(&self) -> TemporaryCleanupAuthority {
        self.cleanup_authority.clone()
    }

    /// Re-records BOTH baselines at the current instant, replacing whatever
    /// [`Fixture::with_config_and_scheduler`] captured at construction (21c-S18).
    ///
    /// **Why this exists.** Both baselines are captured immediately after `ExecutionService::start`,
    /// while the database's index-scheduler thread may STILL be running its own unavoidable first tick
    /// — whose maintenance work (`reclaim_failed_generations`/`due_index_jobs`/history pruning) opens
    /// its OWN counted read snapshot. A baseline captured at that exact instant records
    /// `open_read_txns = 1` for a snapshot that has nothing to do with the caller, and
    /// [`Fixture::teardown`] then correctly reports `SnapshotNotRestored { baseline: 1, observed: 0 }`
    /// once the scheduler releases it — a FALSE leak report, reproducible at roughly 1-in-12 under
    /// parallel test execution. 21c-S33 has since closed that window for EVERY constructor (they now
    /// wait for the first tick to complete before recording a baseline), so this describes the hazard
    /// this method was built for rather than current constructor behaviour. It remains the right tool
    /// for its actual purpose: a caller that performs its own post-construction setup and has
    /// independently confirmed quiescence can re-anchor both baselines at that proven point.
    ///
    /// A caller that has independently CONFIRMED its fixture is quiescent (21c-S18's audited runner
    /// waits for a fresh `scheduler_idle_waits()` epoch immediately after construction) calls this to
    /// re-anchor both baselines at that proven-quiescent instant. `teardown` then checks a span that
    /// begins at a known-clean point instead of mid-scheduler-tick.
    ///
    /// **Call it as EARLY as quiescence allows — before, not after, the caller's own setup work**
    /// (round-5 review finding). Re-anchoring after setup (dataset/index construction) would silently
    /// absorb any reservation or snapshot that setup leaked into the new baseline, masking a genuine
    /// leak; the governor-ceiling assertion would not catch a below-cap leak either. Used correctly it
    /// does NOT weaken the leak check: it removes only the mid-first-tick pollution window, leaving
    /// the caller's own setup AND its audited window inside the checked span. Fixtures built through
    /// [`Fixture::new`]/[`Fixture::with_config`] do not call this and are unaffected — since 21c-S33
    /// they run the quiesced cadence and already baseline after the first tick.
    pub(crate) fn rebaseline(&mut self) {
        self.baseline_reserved_bytes = self.db.handle().governor().in_use();
        self.baseline_open_read_txns = self.db.handle().storage().open_read_txn_count();
    }

    /// Explicit teardown: attempts every release step regardless of whether an earlier one failed,
    /// returning every violation found in a `Vec<TeardownError>` (empty on full success). Order:
    /// (1) verify the reservation baseline, (2) verify the snapshot (live open-read-transaction) baseline,
    /// (3) gracefully shut down the service via `grax_server::shutdown` on the dedicated runtime, (4) shut
    /// down the dedicated runtime, THEN (5) close the owned database through checked portable cleanup.
    /// `OwnedTemporaryDatabase::close` drops the fixture's own database handle before cleanup, so on the
    /// intended usage — no other live handle anywhere — storage is genuinely closed before destruction
    /// is attempted. This does NOT guarantee cleanup observes a fully closed backend when a CALLER leaks
    /// a `ReadTxn` (which owns its own storage-backed view) past the fixture's own lifetime (exactly the scenario
    /// `fixture_teardown_detects_an_unreleased_reservation_and_an_open_snapshot` constructs): that is a
    /// caller bug the snapshot baseline check above already detects and reports, independent of whatever
    /// the cleanup attempt itself observes. A leaked `Reservation` affects only governor accounting (the
    /// reservation baseline), never storage or cleanup timing.
    pub(crate) fn teardown(self) -> Result<(), Vec<TeardownError>> {
        let mut errors = Vec::new();

        // Read IMMEDIATELY on entry and compared strictly — the committed behaviour, left exactly as
        // it was by 21c-S33 (including this read order). Anything that DELAYS these reads — a
        // convergence wait, or a `join()` that can block while an already-acquired maintenance segment
        // finishes — gives a caller-owned resource held at entry a window to be released by another
        // thread and escape detection, because `Reservation` is `Send + 'static`. Three review rounds
        // rejected exactly such designs; see the story document's rejected-alternatives section.
        //
        // The race is closed outside this function: a quiesced scheduler cadence, a baseline recorded
        // only after the scheduler's first tick completes, and `build_dataset` waiting for the exact
        // `create_index` post-commit wake's completion watermark. The scheduler then remains parked
        // across condition-variable spurious returns because its wait loops on the protected predicate.
        // That keeps teardown's immediate observations strict without confusing scheduler-owned setup
        // activity with caller-owned leaked resources.
        let observed_reserved_bytes = self.db.handle().governor().in_use();

        if observed_reserved_bytes != self.baseline_reserved_bytes {
            errors.push(TeardownError::ReservationNotRestored {
                baseline_bytes: self.baseline_reserved_bytes,
                observed_bytes: observed_reserved_bytes,
            });
        }

        let observed_open_read_txns = self.db.handle().storage().open_read_txn_count();
        if observed_open_read_txns != self.baseline_open_read_txns {
            errors.push(TeardownError::SnapshotNotRestored {
                baseline_open_read_txns: self.baseline_open_read_txns,
                observed_open_read_txns,
            });
        }

        let Fixture {
            service,
            runtime,
            db,
            cleanup_authority,
            ..
        } = self;

        match runtime.block_on(grax_server::shutdown(service)) {
            Ok(report) if report.status() == ShutdownStatus::Stopped => {}
            Ok(report) => errors.push(TeardownError::ServiceShutdownFailed(report.status())),
            Err(_) => errors.push(TeardownError::ServiceShutdownTaskFailed),
        }

        // An explicit, bounded, blocking shutdown — not merely relying on `Runtime`'s own
        // blocking-by-default `Drop` — so this step is genuinely explicit and testable. Attempted
        // regardless of the service-shutdown outcome above.
        runtime.shutdown_timeout(Duration::from_secs(5));

        if db.close().is_err() {
            errors.push(TeardownError::TempFileRemovalFailed);
        }
        drop(cleanup_authority);

        if errors.is_empty() {
            Ok(())
        } else {
            Err(errors)
        }
    }
}
