mod phase5_ddl {
    //! Phase 5 Slice 04a/04b gates for the storage-owned, name-aware `CREATE INDEX` auto-commit
    //! primitive (`Database::create_index_named`).
    //!
    //! **04a (happy path):** the primitive resolves/interns the label + property-key names, registers
    //! the ADR-060 generation/catalog/job, captures the typed [`IndexRegistration`] from that same write
    //! view, and commits **once** — so unknown-name registration advances `commit_seq` by exactly one
    //! (not twice, as the old two-transaction query path did) and can never leave durable names with no
    //! job.
    //!
    //! **04b (failure atomicity):** at every materially distinct pre-commit/durable-commit boundary
    //! (`intern label → intern property key → register definition/catalog/job → durable commit`),
    //! a failure leaves names, id counters, definition, catalog, job, cache overlay, `commit_seq`, and
    //! scheduler wake as one indivisible outcome — the reopened database has **neither names nor job**,
    //! and a later retry produces **both**. The four boundaries are driven by existing public
    //! mechanisms only: `WriteLimits::max_write_mutations` (0/2/4) makes `WriteTxn::charge` refuse after
    //! the first name, after both names, and after the registration writes respectively; and a
    //! backend-neutral `FaultPlan` (Phase R Slice 6 sub-slice 6a) with an armable one-shot commit
    //! failure fails the durable commit after every logical mutation was accepted, via the doc-hidden
    //! `Database::create_with_fault_plan_for_test` constructor and its canonical `kv::redb`
    //! implementation. Absent from ordinary product builds -- gated behind the non-default
    //! `fault-injection` feature (or a crate's own unit tests).
    //!
    //! **04c (post-commit cache/wake ordering):** the one successful order is `durable commit → dictionary
    //! overlay publishes best-effort → post-commit effects boundary → exactly one scheduler wake →
    //! caller receives the committed registration`. Proven via the public `EffectsSink` seam as a
    //! deterministic barrier (cache visible while wake still absent), a budget-skipped publication that
    //! still returns durable success via fallback, and the negative legs (pre-commit/rollback/failed
    //! commit publish neither). The catchable-publication-panic isolation is proven by a crate-only
    //! library unit test beside `DictCache` (`db::phase5_tests::injected_cache_publish_panic_*`), since its
    //! fault seam is `#[cfg(test)]` and unreachable from this integration build.
    //!
    //! Query/facade wiring (04d) remains out of scope; these tests use direct state/ids, `commit_seq`,
    //! `post_commit_wake_count`, and channel/`EffectsSink` barriers — never sleeps/logs/timing guesses.
    #![cfg(unix)]

    use grax_core::{
        CancellationToken, Deadline, LabelId, MemoryOwner, NodeId, PropKeyId, PropMap, RelTypeId,
        Reservation, Value,
    };
    use grax_storage::{
        order_key, tables, Catalog, CatalogRow, CommitEffects, Database, EffectsSink, FaultPlan,
        Generation, IndexId, IndexJobId, IndexReadProduct, IndexState, JobKind, JobRecord,
        JobStatus, SegmentOutcome, StorageError, WriteLimits,
    };
    use grax_testkit::{
        OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget,
    };
    use std::ops::Bound;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{mpsc, Arc, Mutex};
    use std::time::Duration;

    /// Phase R Slice 7g Story 7: a checked-cleanup, lease-protected owned database for DDL tests
    /// that create exactly once with default limits and never reopen.
    fn owned_db(tag: &str) -> OwnedTemporaryDatabase<Database> {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
        OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap()
    }

    /// The canonical Slice 04a proof: both names unknown, one call, exactly one `commit_seq` advance,
    /// returned `Create`/`Building` identity/state agreement, and reopen-visible agreement among both
    /// dictionary directions, `index_by_definition`, `index_catalog`, and `index_jobs` — all from a
    /// single durable transaction, with no follow-up call or maintenance segment.
    #[test]
    fn unknown_names_and_job_register_in_one_write_txn() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("unknown-names-one-txn").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();

        // (1) Fresh database: both names are unknown in the dictionary.
        {
            let cat = db.catalog().unwrap();
            assert_eq!(cat.label_id("Person").unwrap(), None);
            assert_eq!(cat.propkey_id("email").unwrap(), None);
        }

        // (2) Record commit_seq before the call.
        let before = db.commit_seq().unwrap();

        // (3) One invocation of the name-aware storage operation.
        let reg = db.create_index_named("Person", "email").unwrap();

        // (4) commit_seq advanced by exactly one — name interning and job registration did NOT commit
        // as two separate durable transactions (the Slice 04 defect this primitive removes).
        let after = db.commit_seq().unwrap();
        assert_eq!(
        after,
        before + 1,
        "name interning + job registration must commit as ONE transaction (exactly one commit_seq advance)"
    );

        // (5) The returned owned job is exactly a Building Create job whose ids/names agree, and the
        // current definition/catalog row points to the same (IndexId, Generation, IndexJobId).
        assert_eq!(reg.record.kind, JobKind::Create);
        assert_eq!(reg.record.status, JobStatus::Building);
        assert_eq!(reg.record.error, None);
        assert_eq!(reg.record.progress, None);
        let job_id = reg.job_id;
        let index_id = reg.record.index_id;
        let generation = reg.record.generation;

        // Resolve the interned ids and cross-check them against the returned record's own label/prop.
        let (label_id, prop_id) = {
            let cat = db.catalog().unwrap();
            (
                cat.label_id("Person").unwrap().unwrap(),
                cat.propkey_id("email").unwrap().unwrap(),
            )
        };
        assert_eq!(reg.record.label, label_id);
        assert_eq!(reg.record.prop, prop_id);

        {
            let view = db.snapshot_read().unwrap();
            let (def_index_id, def_generation) = view
                .index_definition(label_id.get(), prop_id.get())
                .unwrap()
                .unwrap();
            assert_eq!(
                (def_index_id, def_generation),
                (index_id, generation),
                "index_by_definition must point at the returned (IndexId, Generation)"
            );
            let row = view
                .index_catalog(index_id.get(), generation.get())
                .unwrap()
                .unwrap();
            assert_eq!(row.state, IndexState::Building);
            assert_eq!(row.job_id, Some(job_id));
            assert_eq!(row.watermark, None);
            assert_eq!(row.error, None);
            // The freshly-read job row equals the returned owned record exactly (no post-commit read
            // was needed to build the result; this only confirms they agree).
            let job = view.index_job(job_id.get()).unwrap().unwrap();
            assert_eq!(job, reg.record);
        }

        // (6) Drop and reopen: a fresh handle has an empty dictionary cache, so every lookup below falls
        // back to the durable tables. Both dictionary directions and the durable job/catalog/definition
        // rows still agree with the returned owned result.
        drop(owned);
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::open(path)).unwrap();
        let db = owned.handle();
        {
            let cat = db.catalog().unwrap();
            assert_eq!(cat.label_id("Person").unwrap(), Some(label_id));
            assert_eq!(cat.propkey_id("email").unwrap(), Some(prop_id));
            assert_eq!(cat.label_name(label_id).unwrap().as_deref(), Some("Person"));
            assert_eq!(cat.propkey_name(prop_id).unwrap().as_deref(), Some("email"));
        }
        let view = db.snapshot_read().unwrap();
        assert_eq!(
            view.index_definition(label_id.get(), prop_id.get())
                .unwrap(),
            Some((index_id, generation)),
            "definition survives reopen"
        );
        let row = view
            .index_catalog(index_id.get(), generation.get())
            .unwrap()
            .unwrap();
        assert_eq!(row.state, IndexState::Building);
        assert_eq!(row.job_id, Some(job_id));
        let job = view.index_job(job_id.get()).unwrap().unwrap();
        assert_eq!(
            job, reg.record,
            "durable job row equals the returned owned result after reopen"
        );

        // (7) No second call or manual maintenance segment was needed to make any registration state
        // durable: after reopen the durable state above is complete, and commit_seq is still exactly
        // `before + 1` (reopen does not advance it, and no segment ran).
        assert_eq!(view.commit_seq().unwrap(), before + 1);
        drop(view);

        owned.close().unwrap();
    }

    /// Focused case: when both names already exist in the durable dictionary (and the shared cache)
    /// before the DDL call, the primitive resolves them (interning nothing new) and still registers the
    /// job in exactly one commit, against the preexisting ids. Exercises the "resolve OR intern" branch
    /// of the same single-transaction path.
    #[test]
    fn create_index_named_resolves_preexisting_names_in_one_commit() {
        let owned = owned_db("preexisting-names-one-commit");
        let db = owned.handle();

        // Pre-intern both names in a separate committed transaction, so they exist in both the durable
        // dictionary and the shared cache before the DDL call.
        let (label_id, prop_id) = {
            let w = db.begin_write().unwrap();
            let l = w.intern_label("Person").unwrap();
            let p = w.intern_propkey("email").unwrap();
            w.commit().unwrap();
            (l, p)
        };

        let before = db.commit_seq().unwrap();
        let reg = db.create_index_named("Person", "email").unwrap();
        let after = db.commit_seq().unwrap();

        // Names already existed, so nothing new is interned — the job registration is still exactly one
        // commit, and it resolves to the preexisting ids (not freshly-allocated ones).
        assert_eq!(after, before + 1);
        assert_eq!(reg.record.label, label_id);
        assert_eq!(reg.record.prop, prop_id);
        assert_eq!(reg.record.kind, JobKind::Create);
        assert_eq!(reg.record.status, JobStatus::Building);

        let view = db.snapshot_read().unwrap();
        let (index_id, generation) = view
            .index_definition(label_id.get(), prop_id.get())
            .unwrap()
            .unwrap();
        assert_eq!(
            (index_id, generation),
            (reg.record.index_id, reg.record.generation)
        );
        let row = view
            .index_catalog(index_id.get(), generation.get())
            .unwrap()
            .unwrap();
        assert_eq!(row.state, IndexState::Building);
        assert_eq!(row.job_id, Some(reg.job_id));
        drop(view);

        owned.close().unwrap();
    }

    // ---- Slice 04b: failure atomicity -----------------------------------------------------------

    /// The in-memory handle invariants that hold after *any* failed attempt — including a backend I/O
    /// failure, which redb intentionally poisons the whole handle after ("Previous I/O error occurred.
    /// Please close and re-open the database"), so these must not touch redb. Proves no scheduler wake
    /// fired, the failed write txn was unregistered, and no queued-waiter permit/reservation leaked on
    /// the shared lane. `post_commit_wake_count` (atomic), `write_txn_active` (registry), and the two
    /// waiter accessors (gate/governor) are all pure in-process reads.
    fn assert_no_wake_or_leaked_writer(db: &Database, before_wakes: u64) {
        assert_eq!(
            db.post_commit_wake_count(),
            before_wakes,
            "a failed registration never wakes the scheduler"
        );
        assert!(
            !db.write_txn_active(),
            "the failed write txn was unregistered (no leaked registry entry)"
        );
        assert_eq!(
            db.write_waiter_count(),
            0,
            "no writer left queued on the shared lane"
        );
        assert_eq!(
            db.write_waiter_reserved_bytes(),
            0,
            "no queued-waiter reservation left charged on the governor"
        );
    }

    /// The full still-open-handle invariants for a charge-refusal scenario, whose `WriteTxn` aborted
    /// cleanly (no redb I/O error, so the handle is *not* poisoned and stays fully usable): neither name
    /// resolves (the transaction-local overlay was never published), `commit_seq` is unmoved, the
    /// in-memory state is clean, and the write lane is immediately reusable. Not used for the backend
    /// scenario, where redb refuses these redb-backed reads/writes on the poisoned handle.
    fn assert_failed_attempt_left_handle_clean(db: &Database, before_seq: u64, before_wakes: u64) {
        {
            let cat = db.catalog().unwrap();
            assert_eq!(
                cat.label_id("Person").unwrap(),
                None,
                "a failed attempt must not publish the label name into the cache/dictionary"
            );
            assert_eq!(
                cat.propkey_id("email").unwrap(),
                None,
                "a failed attempt must not publish the property-key name into the cache/dictionary"
            );
        }
        assert_eq!(
            db.commit_seq().unwrap(),
            before_seq,
            "a failed attempt advances no commit"
        );
        assert_no_wake_or_leaked_writer(db, before_wakes);
        // The lane is immediately reusable — the failed attempt leaked no permit or registry entry.
        let w = db.begin_write().unwrap();
        w.rollback();
        assert!(!db.write_txn_active());
    }

    /// After dropping the failed handle, reopen through the normal `Database::open` path and prove the
    /// attempt left **no** durable trace — neither forward nor reverse dictionary mapping, no definition,
    /// catalog generation, or job row, no due job, and an unchanged durable `commit_seq` — then prove the
    /// identical registration now succeeds in exactly one commit and is fully coherent after a *second*
    /// reopen. `baseline_seq` is the durable `commit_seq` before the failed attempt.
    ///
    /// The attempted fresh ids on a fresh database are the first dense allocations (label/prop/index/
    /// generation/job all start at 0), so `LabelId(0)`/`PropKeyId(0)`/`(0,0)`/job `0` are exactly what a
    /// successful attempt *would* have written. We probe their durable **absence** only; we never assert
    /// the rollback consumed or reused an id (counter reuse is not the atomicity contract).
    fn assert_reopen_absent_then_retry_succeeds(
        authority: &TemporaryCleanupAuthority,
        baseline_seq: u64,
    ) {
        let owned = OwnedTemporaryDatabase::create(authority, |path| Database::open(path)).unwrap();
        let db = owned.handle();
        {
            let cat = db.catalog().unwrap();
            assert_eq!(
                cat.label_id("Person").unwrap(),
                None,
                "no forward label mapping survives a rolled-back attempt"
            );
            assert_eq!(
                cat.propkey_id("email").unwrap(),
                None,
                "no forward property-key mapping survives a rolled-back attempt"
            );
            assert_eq!(
                cat.label_name(LabelId(0)).unwrap(),
                None,
                "no reverse label mapping for the attempted fresh id survives"
            );
            assert_eq!(
                cat.propkey_name(PropKeyId(0)).unwrap(),
                None,
                "no reverse property-key mapping for the attempted fresh id survives"
            );
        }
        {
            let view = db.snapshot_read().unwrap();
            assert_eq!(
                view.index_definition(0, 0).unwrap(),
                None,
                "no index definition from the attempt"
            );
            assert_eq!(
                view.index_catalog(0, 0).unwrap(),
                None,
                "no catalog generation from the attempt"
            );
            assert!(
                view.index_job(0).unwrap().is_none(),
                "no job row from the attempt"
            );
        }
        assert!(
            db.due_index_jobs().unwrap().is_empty(),
            "a rolled-back attempt leaves no BUILDING/DROPPING job for a scan to resume"
        );
        assert_eq!(
            db.commit_seq().unwrap(),
            baseline_seq,
            "durable commit_seq stayed at the pre-attempt baseline"
        );

        // The identical registration now succeeds in exactly one commit (ordinary limits/backend).
        let before_retry = db.commit_seq().unwrap();
        let reg = db.create_index_named("Person", "email").unwrap();
        assert_eq!(
            db.commit_seq().unwrap(),
            before_retry + 1,
            "the successful retry is exactly one commit"
        );
        assert_eq!(reg.record.kind, JobKind::Create);
        assert_eq!(reg.record.status, JobStatus::Building);
        drop(owned);

        // Second reopen: both dictionary directions, definition, catalog, and job agree with the result.
        let owned = OwnedTemporaryDatabase::create(authority, |path| Database::open(path)).unwrap();
        let db = owned.handle();
        let (label_id, prop_id) = {
            let cat = db.catalog().unwrap();
            let label_id = cat.label_id("Person").unwrap().unwrap();
            let prop_id = cat.propkey_id("email").unwrap().unwrap();
            assert_eq!(label_id, reg.record.label);
            assert_eq!(prop_id, reg.record.prop);
            assert_eq!(cat.label_name(label_id).unwrap().as_deref(), Some("Person"));
            assert_eq!(cat.propkey_name(prop_id).unwrap().as_deref(), Some("email"));
            (label_id, prop_id)
        };
        let view = db.snapshot_read().unwrap();
        let (index_id, generation) = view
            .index_definition(label_id.get(), prop_id.get())
            .unwrap()
            .unwrap();
        assert_eq!(
            (index_id, generation),
            (reg.record.index_id, reg.record.generation)
        );
        let row = view
            .index_catalog(index_id.get(), generation.get())
            .unwrap()
            .unwrap();
        assert_eq!(row.state, IndexState::Building);
        assert_eq!(row.job_id, Some(reg.job_id));
        let job = view.index_job(reg.job_id.get()).unwrap().unwrap();
        assert_eq!(job, reg.record);
        drop(view);
        drop(owned);
    }

    /// A write-limit boundary scenario: create a fresh database whose `max_write_mutations` cap makes
    /// `WriteTxn::charge` refuse at exactly the intended stage, invoke `create_index_named` once, assert
    /// the typed `WriteTooLarge` whose reason reports the expected cumulative mutation count, then prove
    /// the handle stayed clean, the reopen shows no partial state, and the retry succeeds.
    fn run_write_limit_scenario(max_mutations: u64, expected_reason_fragment: &str, tag: &str) {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
        let limits = WriteLimits {
            max_write_mutations: max_mutations,
            ..WriteLimits::default()
        };
        let owned = OwnedTemporaryDatabase::create(&authority, |path| {
            Database::create_with_limits(path, limits)
        })
        .unwrap();
        let db = owned.handle();

        {
            let cat = db.catalog().unwrap();
            assert_eq!(cat.label_id("Person").unwrap(), None);
            assert_eq!(cat.propkey_id("email").unwrap(), None);
        }
        let before_seq = db.commit_seq().unwrap();
        let before_wakes = db.post_commit_wake_count();

        let err = db.create_index_named("Person", "email").unwrap_err();
        match &err {
        StorageError::WriteTooLarge { reason } => assert!(
            reason.contains(expected_reason_fragment),
            "scenario {tag}: expected WriteTooLarge reason to contain {expected_reason_fragment:?}, \
             got {reason:?}"
        ),
        other => panic!("scenario {tag}: expected WriteTooLarge at the boundary, got {other:?}"),
    }

        assert_failed_attempt_left_handle_clean(db, before_seq, before_wakes);
        drop(owned);
        assert_reopen_absent_then_retry_succeeds(&authority, before_seq);

        authority.checked_cleanup().unwrap();
    }

    /// The sole FI-01 neutral-constructor call site, shared by both the create-path and drop-path
    /// commit-failure scenarios below.
    fn open_backend(
        authority: &TemporaryCleanupAuthority,
    ) -> (OwnedTemporaryDatabase<Database>, FaultPlan) {
        let plan = FaultPlan::new();
        let owned = OwnedTemporaryDatabase::create(authority, |path| {
            Database::create_with_fault_plan_for_test(path, plan.clone())
        })
        .unwrap();
        (owned, plan)
    }

    /// The durable-commit boundary scenario: every logical mutation is accepted (ordinary limits), but
    /// the armed `FaultPlan` fails the durable commit, so `create_index_named` returns an I/O error.
    /// Proves the same indivisible-outcome invariants as the charge-refusal scenarios.
    fn run_commit_backend_failure_scenario(tag: &str) {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
        let (owned, plan) = open_backend(&authority);
        let db = owned.handle();

        let before_seq = db.commit_seq().unwrap();
        let before_wakes = db.post_commit_wake_count();

        // Retain a snapshot-backed catalog from BEFORE the attempt. Its durable read snapshot predates
        // the attempt (so its dictionary fallback can never see the attempt's writes), and its cache
        // reference IS the database's shared `DictCache`. Both names are unknown now; if the failed
        // transaction ever (incorrectly) published its overlay into that shared cache, this same retained
        // catalog would resolve them afterwards — so an errant publish fails the post-failure assertion
        // below. Reopening cannot prove this: a reopened handle has a fresh, empty cache.
        let retained_cat = db.catalog().unwrap();
        assert_eq!(retained_cat.label_id("Person").unwrap(), None);
        assert_eq!(retained_cat.propkey_id("email").unwrap(), None);

        // Arm across exactly the DDL call so the deterministic failure lands during that commit. No
        // explicit disarm is needed: the plan is one-shot and clears itself the moment it fires.
        plan.arm_next_commit_failure();
        let err = db.create_index_named("Person", "email").unwrap_err();
        assert!(
            matches!(err, StorageError::Io(_)),
            "scenario {tag}: expected an I/O error from the failed durable commit, got {err:?}"
        );

        // (a) Overlay never published into the ORIGINAL shared cache: the retained pre-attempt catalog
        // still resolves neither name (a wrongly-published overlay would surface here as a cache hit).
        assert_eq!(
            retained_cat.label_id("Person").unwrap(),
            None,
            "a failed commit must not publish the label name into the original shared cache"
        );
        assert_eq!(
            retained_cat.propkey_id("email").unwrap(),
            None,
            "a failed commit must not publish the property-key name into the original shared cache"
        );

        // (b) No scheduler wake, no leaked write-txn registration, no queued-waiter permit/reservation.
        assert_no_wake_or_leaked_writer(db, before_wakes);

        // (c) The failed transaction released the ORIGINAL active write-gate permit. A deadline-bounded
        // controlled write on the same handle must not be left waiting: had the permit leaked, the
        // bounded wait would surface `DeadlineExceeded`, so the deadline both proves the point and
        // guarantees the test cannot hang. (`write_waiter_count()` alone can't prove this — it counts
        // only queued writers, not a still-held active permit.) What the write then meets is the
        // engine's: redb poisons the handle and refuses it, RocksDB does not.
        let durable_seq = {
            let token = CancellationToken::new();
            let deadline = Deadline::after(Duration::from_secs(5));
            let next = db.begin_write_controlled(&token, Some(deadline));
            if matches!(next, Err(StorageError::DeadlineExceeded)) {
                panic!(
                    "scenario {tag}: begin_write_controlled timed out acquiring the lane — the failed \
                     transaction leaked its write-gate permit"
                );
            }
            #[cfg(feature = "backend-redb")]
            match next {
                Err(StorageError::Io(_)) => before_seq,
                Ok(w) => {
                    w.rollback();
                    panic!("scenario {tag}: begin_write unexpectedly succeeded on the poisoned handle");
                }
                Err(other) => panic!(
                    "scenario {tag}: expected Io from poisoned redb after acquiring the released lane, \
                     got {other:?}"
                ),
            }
            #[cfg(feature = "backend-rocksdb")]
            {
                let w = next.unwrap_or_else(|error| {
                    panic!("scenario {tag}: the next write must succeed, got {error:?}")
                });
                // What the next write sees: nothing of the failed one.
                {
                    let cat = w.catalog();
                    assert_eq!(cat.label_id("Person").unwrap(), None);
                    assert_eq!(cat.propkey_id("email").unwrap(), None);
                }
                {
                    let view = db.snapshot_read().unwrap();
                    assert_eq!(view.index_definition(0, 0).unwrap(), None);
                    assert_eq!(view.index_catalog(0, 0).unwrap(), None);
                    assert!(view.index_job(0).unwrap().is_none());
                }
                assert_eq!(
                    w.commit().unwrap(),
                    before_seq + 1,
                    "scenario {tag}: the next write is the first commit since the failed one"
                );
                before_seq + 1
            }
        };

        // (d) That bounded controlled write released its own permit again on failure — lane fully idle.
        assert_eq!(db.write_waiter_count(), 0);
        assert_eq!(db.write_waiter_reserved_bytes(), 0);

        drop(retained_cat);
        drop(owned);

        // (e) Durable-absence + successful-retry proofs across a normal-backend reopen (unchanged).
        assert_reopen_absent_then_retry_succeeds(&authority, durable_seq);

        authority.checked_cleanup().unwrap();
    }

    /// Canonical Slice 04b matrix: at each materially distinct boundary of
    /// `intern label → intern property key → register → durable commit`, a failure rolls back names and
    /// registration together — the reopened database has neither names nor job, and the identical retry
    /// then produces both. A fresh path/database per scenario prevents one failure from masking another.
    ///
    /// The `2/0`, `4/2`, `10/4` reason fragments are re-derived from the accepted accounting: each fresh
    /// name interning charges 2 mutations (forward + reverse dictionary inserts), and `apply_create_index`
    /// charges 6 (index id + generation + definition + job id + job + catalog), so the cumulative counts
    /// at the three charge-refusal boundaries are 2, 4, and 10 against caps of 0, 2, and 4.
    #[test]
    fn ddl_registration_fault_leaves_no_partial_interning() {
        // 1. Rollback after the first name's uncommitted forward/reverse writes.
        run_write_limit_scenario(0, "mutations 2/0", "fault-after-label");
        // 2. Rollback after both names' uncommitted writes.
        run_write_limit_scenario(2, "mutations 4/2", "fault-after-propkey");
        // 3. Rollback after the definition/catalog/job/counter registration writes exist in the txn.
        run_write_limit_scenario(4, "mutations 10/4", "fault-after-registration");
        // 4. Failure at the durable commit after every logical mutation was accepted.
        run_commit_backend_failure_scenario("fault-at-commit");
    }

    // ---- Slice 04c: cache publishes before the single wake; failures publish neither -------------

    /// A test-local blocking [`EffectsSink`]: on `consume` it signals arrival and then blocks on a
    /// release channel, turning the post-commit effects boundary into a deterministic observation point
    /// that sits exactly between dictionary-cache publication and the scheduler wake in
    /// `WriteTxn::commit`. It holds **no** `Database` clone (that would cycle through
    /// `DatabaseInner.effects_sink`); the test owns the channel endpoints and run counter externally.
    struct BarrierSink {
        /// Signals (once) that `consume` has been entered for the observed commit.
        arrived: mpsc::SyncSender<()>,
        /// Blocks `consume` until the test releases it. The `Mutex` makes the `Receiver` `Sync` (an
        /// `EffectsSink` must be `Send + Sync`); only the single writer inside `consume` ever locks it.
        release: Mutex<mpsc::Receiver<()>>,
        /// How many times `consume` ran — shared with the test to prove exactly-once.
        ran: Arc<AtomicUsize>,
    }

    impl EffectsSink for BarrierSink {
        fn consume(&self, _effects: CommitEffects) {
            self.ran.fetch_add(1, Ordering::AcqRel);
            // Announce arrival (bounded channel: never blocks the writer here).
            let _ = self.arrived.try_send(());
            // Block until released. The timeout is a watchdog that turns a regression (never released)
            // into a bounded failure — it is not the ordering mechanism.
            let rx = self.release.lock().unwrap();
            let _ = rx.recv_timeout(Duration::from_secs(10));
        }
    }

    /// Leg A: before commit, on rollback, and on a failed commit, neither the shared dictionary cache nor
    /// the scheduler wake advances.
    fn leg_a_precommit_rollback_failed_commit_publish_neither() {
        let owned = owned_db("04c-leg-a");
        let db = owned.handle();

        // A snapshot-backed catalog retained before the explicit write: its snapshot predates the write
        // and its cache reference is shared, so a premature publish into the shared cache would show here.
        let retained_cat = db.catalog().unwrap();
        let before_wakes = db.post_commit_wake_count();

        // Intern fresh names inside a still-open WriteTxn.
        let w = db.begin_write().unwrap();
        let _ = w.intern_label("Alpha").unwrap();
        let _ = w.intern_propkey("beta").unwrap();

        // Uncommitted: neither name resolves and no wake fired (the overlay publishes only on commit).
        assert_eq!(
            retained_cat.label_id("Alpha").unwrap(),
            None,
            "no cache publish before commit"
        );
        assert_eq!(retained_cat.propkey_id("beta").unwrap(), None);
        assert_eq!(
            db.post_commit_wake_count(),
            before_wakes,
            "no wake before commit"
        );

        // Roll back: same again — the overlay is dropped untouched.
        w.rollback();
        assert_eq!(
            retained_cat.label_id("Alpha").unwrap(),
            None,
            "no cache publish after rollback"
        );
        assert_eq!(retained_cat.propkey_id("beta").unwrap(), None);
        assert_eq!(
            db.post_commit_wake_count(),
            before_wakes,
            "no wake after rollback"
        );

        drop(retained_cat);
        drop(owned);

        // A failed DDL commit leaves the ORIGINAL cache and wake unchanged plus no durable state. Reuses
        // 04b's canonical named-DDL commit-failure helper (retained pre-attempt catalog on the shared
        // cache + unchanged wake count + reopen durable-absence), independently, without weakening the
        // separately-runnable 04b test.
        run_commit_backend_failure_scenario("04c-leg-a-failed-commit");
    }

    /// Leg B: with a blocking effects sink as the barrier, observe that dictionary-cache publication has
    /// already happened while the scheduler wake has NOT, then release and prove exactly one wake plus a
    /// durable `Create`/`Building` result.
    fn leg_b_cache_visible_while_wake_absent() {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("04c-leg-b").unwrap());
        let (arrived_tx, arrived_rx) = mpsc::sync_channel::<()>(1);
        let (release_tx, release_rx) = mpsc::channel::<()>();
        let ran = Arc::new(AtomicUsize::new(0));
        let sink = Box::new(BarrierSink {
            arrived: arrived_tx,
            release: Mutex::new(release_rx),
            ran: Arc::clone(&ran),
        });
        let owned = OwnedTemporaryDatabase::create(&authority, |path| {
            Database::create_with_limits_and_sink(path, WriteLimits::default(), sink)
        })
        .unwrap();
        let db = owned.handle();

        // Retain a catalog snapshot where both names are unknown; record the baseline wake count.
        let retained_cat = db.catalog().unwrap();
        assert_eq!(retained_cat.label_id("Gamma").unwrap(), None);
        assert_eq!(retained_cat.propkey_id("delta").unwrap(), None);
        let before_wakes = db.post_commit_wake_count();

        // Run the DDL on a worker holding a clone of the same Database (no Database clone in the sink).
        let db_worker = db.clone();
        let handle = std::thread::spawn(move || db_worker.create_index_named("Gamma", "delta"));

        // Wait (bounded) for the sink to report it has entered `consume` for this commit.
        arrived_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("effects sink must be entered after the durable commit");

        // At this barrier the durable commit has landed and the overlay has been published, so the retained
        // OLD-snapshot catalog resolves both names THROUGH THE SHARED CACHE (its snapshot cannot contain
        // them). The wake has not happened yet, and the caller is still blocked inside the commit.
        assert!(
        retained_cat.label_id("Gamma").unwrap().is_some(),
        "cache publication already happened (resolved via the shared cache, not the old snapshot)"
    );
        assert!(retained_cat.propkey_id("delta").unwrap().is_some());
        assert_eq!(
            db.post_commit_wake_count(),
            before_wakes,
            "wake has NOT happened yet — it is strictly after the effects boundary"
        );
        assert!(
            !handle.is_finished(),
            "the caller is still blocked inside the commit boundary"
        );

        // Release the sink, join, and prove the ordering completed correctly.
        release_tx.send(()).unwrap();
        let reg = handle.join().unwrap().unwrap();
        assert_eq!(reg.record.kind, JobKind::Create);
        assert_eq!(reg.record.status, JobStatus::Building);
        assert_eq!(
            db.post_commit_wake_count(),
            before_wakes + 1,
            "exactly one wake after release"
        );
        assert_eq!(
            ran.load(Ordering::Acquire),
            1,
            "the effects sink ran exactly once"
        );

        drop(retained_cat);
        drop(owned);

        // Reopen agrees with the returned registration.
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::open(path)).unwrap();
        let db = owned.handle();
        let (label_id, prop_id) = {
            let cat = db.catalog().unwrap();
            let label_id = cat.label_id("Gamma").unwrap().unwrap();
            let prop_id = cat.propkey_id("delta").unwrap().unwrap();
            assert_eq!(label_id, reg.record.label);
            assert_eq!(prop_id, reg.record.prop);
            (label_id, prop_id)
        };
        let view = db.snapshot_read().unwrap();
        let (index_id, generation) = view
            .index_definition(label_id.get(), prop_id.get())
            .unwrap()
            .unwrap();
        assert_eq!(
            (index_id, generation),
            (reg.record.index_id, reg.record.generation)
        );
        let job = view.index_job(reg.job_id.get()).unwrap().unwrap();
        assert_eq!(job, reg.record);
        drop(view);
        owned.close().unwrap();
    }

    /// Leg C: dictionary names larger than the fixed cache budget are skipped by publication (not
    /// cached), yet the registration still commits durably, wakes exactly once, and resolves via durable
    /// fallback — with every mapping and row (both directions of both dictionaries, the definition, the
    /// catalog row, and the job row) agreeing with the returned registration, both before drop and again
    /// after reopen. Both names are oversized so the skip and the durable-fallback proof cover the label
    /// *and* the property key in both directions.
    fn leg_c_budget_skipped_publication_still_durable() {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("04c-leg-c").unwrap());
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        // ~2 MiB names for BOTH the label and the property key: each is larger than the fixed 1 MiB
        // dictionary-cache budget (so publication is skipped for both) but far below the 256 MiB write cap
        // (so the registration itself commits). Distinct content so the two names never collide.
        let big_label = "L".repeat(2 * 1024 * 1024);
        let big_prop = "P".repeat(2 * 1024 * 1024);

        let retained_cat = db.catalog().unwrap();
        assert_eq!(
            retained_cat.label_id(&big_label).unwrap(),
            None,
            "label unknown before commit"
        );
        assert_eq!(
            retained_cat.propkey_id(&big_prop).unwrap(),
            None,
            "propkey unknown before commit"
        );
        let before_wakes = db.post_commit_wake_count();

        let reg = db.create_index_named(&big_label, &big_prop).unwrap();
        assert_eq!(reg.record.kind, JobKind::Create);
        assert_eq!(reg.record.status, JobStatus::Building);
        assert_eq!(
            db.post_commit_wake_count(),
            before_wakes + 1,
            "exactly one wake"
        );

        // The retained catalog shares the cache: had either oversized name been cached, it would resolve
        // here via the shared cache. Both still miss — proving publication was SKIPPED, not cached. (The
        // test demonstrates the miss directly rather than inferring it from the configured constant.)
        assert_eq!(
            retained_cat.label_id(&big_label).unwrap(),
            None,
            "the oversized label was skipped by publication, not cached"
        );
        assert_eq!(
            retained_cat.propkey_id(&big_prop).unwrap(),
            None,
            "the oversized property key was skipped by publication, not cached"
        );
        // The REVERSE mappings were skipped from the shared cache too: the retained catalog's snapshot
        // predates the registration, so a `None` here (a cache miss with no old-snapshot fallback) proves
        // neither `id -> name` direction was published into the shared cache.
        assert_eq!(
            retained_cat.label_name(reg.record.label).unwrap(),
            None,
            "the oversized label's reverse mapping was skipped from the shared cache"
        );
        assert_eq!(
            retained_cat.propkey_name(reg.record.prop).unwrap(),
            None,
            "the oversized property key's reverse mapping was skipped from the shared cache"
        );
        drop(retained_cat);

        // Before dropping the original database: a fresh catalog resolves BOTH names in BOTH directions
        // via durable fallback, and every registered id/record agrees.
        let fresh_cat = db.catalog().unwrap();
        let label_id = fresh_cat
            .label_id(&big_label)
            .unwrap()
            .expect("oversized label resolves via durable fallback");
        let prop_id = fresh_cat
            .propkey_id(&big_prop)
            .unwrap()
            .expect("oversized propkey resolves via durable fallback");
        assert_eq!(label_id, reg.record.label);
        assert_eq!(prop_id, reg.record.prop);
        assert_eq!(
            fresh_cat.label_name(label_id).unwrap().as_deref(),
            Some(big_label.as_str()),
            "label reverse mapping resolves to the oversized label name"
        );
        assert_eq!(
            fresh_cat.propkey_name(prop_id).unwrap().as_deref(),
            Some(big_prop.as_str()),
            "propkey reverse mapping resolves to the oversized property-key name"
        );
        drop(fresh_cat);

        // Definition, catalog row, and job row all agree with the returned registration and each other.
        let view = db.snapshot_read().unwrap();
        let (index_id, generation) = view
            .index_definition(label_id.get(), prop_id.get())
            .unwrap()
            .expect("index definition exists");
        assert_eq!(
            (index_id, generation),
            (reg.record.index_id, reg.record.generation)
        );
        let row = view
            .index_catalog(index_id.get(), generation.get())
            .unwrap()
            .expect("catalog row exists");
        assert_eq!(row.state, IndexState::Building);
        assert_eq!(row.job_id, Some(reg.job_id));
        let job = view
            .index_job(reg.job_id.get())
            .unwrap()
            .expect("job row exists");
        assert_eq!(job, reg.record);
        // The job row's own identifiers agree with the definition/catalog it drives.
        assert_eq!((job.index_id, job.generation), (index_id, generation));
        assert_eq!((job.label, job.prop), (label_id, prop_id));
        drop(view);
        drop(owned);

        // After reopen (fresh empty cache -> durable fallback), prove all seven facets again against
        // exact identifiers/records from the returned registration.
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::open(path)).unwrap();
        let db = owned.handle();
        let cat = db.catalog().unwrap();
        // (1) label forward, (2) label reverse
        assert_eq!(cat.label_id(&big_label).unwrap(), Some(label_id));
        assert_eq!(
            cat.label_name(label_id).unwrap().as_deref(),
            Some(big_label.as_str())
        );
        // (3) propkey forward, (4) propkey reverse
        assert_eq!(cat.propkey_id(&big_prop).unwrap(), Some(prop_id));
        assert_eq!(
            cat.propkey_name(prop_id).unwrap().as_deref(),
            Some(big_prop.as_str())
        );
        drop(cat);
        let view = db.snapshot_read().unwrap();
        // (5) index definition matches the registered index/generation
        assert_eq!(
            view.index_definition(label_id.get(), prop_id.get())
                .unwrap(),
            Some((reg.record.index_id, reg.record.generation))
        );
        // (6) catalog row has the expected state and job id
        let row = view
            .index_catalog(reg.record.index_id.get(), reg.record.generation.get())
            .unwrap()
            .expect("catalog row exists after reopen");
        assert_eq!(row.state, IndexState::Building);
        assert_eq!(row.job_id, Some(reg.job_id));
        // (7) job row agrees with the returned record
        let job = view
            .index_job(reg.job_id.get())
            .unwrap()
            .expect("job row exists after reopen");
        assert_eq!(job, reg.record);
        drop(view);
        owned.close().unwrap();
    }

    /// Canonical Slice 04c proof: the one successful publication order (commit → cache → effects → exactly
    /// one wake → caller result), the negative legs (before/rollback/failed-commit publish neither), and
    /// best-effort budget-skip still returning durable success.
    #[test]
    fn ddl_commit_publishes_cache_then_wakes_scheduler() {
        leg_a_precommit_rollback_failed_commit_publish_neither();
        leg_b_cache_visible_while_wake_absent();
        leg_c_budget_skipped_publication_still_durable();
    }

    // ---- Slice 18.1: the charged single-job projection ---------------------------------------------

    /// The storage-owned CHARGED single-job projection resolves the job record + its label/property
    /// dictionary names through one snapshot and charges the caller-supplied reservation; an absent job
    /// id is `Ok(None)` with no charge.
    #[test]
    fn index_job_projection_charges_and_resolves_names() {
        let owned = owned_db("job-projection");
        let db = owned.handle();
        let reg = db.create_index_named("Person", "email").unwrap();

        let governor = db.governor().clone();
        let mut res: Reservation = governor.try_reserve(MemoryOwner::Query, 0).unwrap();
        let before = res.bytes();

        let view = db.snapshot_read().unwrap();
        let proj = view
            .index_job_projection(reg.job_id.get(), &mut res)
            .unwrap()
            .expect("the just-registered job projects");
        assert_eq!(
            proj.record, reg.record,
            "the projected record is the durable record"
        );
        assert_eq!(proj.label_name, "Person");
        assert_eq!(proj.property_name, "email");
        assert!(
        res.bytes() > before,
        "the projection reserve-before-copies against the caller's reservation (charged {} -> {})",
        before,
        res.bytes()
    );

        // An absent job id: Ok(None), no charge.
        let mut res_absent: Reservation = governor.try_reserve(MemoryOwner::Query, 0).unwrap();
        assert!(
            view.index_job_projection(9999, &mut res_absent)
                .unwrap()
                .is_none(),
            "an unknown job id projects to None"
        );
        assert_eq!(res_absent.bytes(), 0, "a None projection charges nothing");

        drop(view);
        owned.close().unwrap();
    }

    /// The projection charges the job record's `error`-STRING heap bytes (A9/ADR-058): a job carrying a
    /// long error string is refused at a tight governor bound that comfortably funds a short-error
    /// projection, proving the error bytes (part of the reserved encoded length, charged before the
    /// decode allocates them) are accounted — not silently undercounted.
    #[test]
    fn index_job_projection_charges_the_error_string_bytes() {
        const LONG_ERROR_BYTES: usize = 256 * 1024;
        const HEADROOM: usize = 64 * 1024; // ample for a short-error projection, far below LONG_ERROR_BYTES

        let owned = owned_db("job-projection-error-charge");
        let db = owned.handle();
        let reg = db.create_index_named("Person", "email").unwrap();
        let job_id = reg.job_id;
        let governor = db.governor().clone();

        // Overwrite the job with a Failed record carrying a LONG error string (same label/prop so name
        // resolution still succeeds).
        let long = JobRecord {
            status: JobStatus::Failed,
            error: Some("e".repeat(LONG_ERROR_BYTES)),
            ..reg.record.clone()
        };
        {
            let w = db.begin_write().unwrap();
            w.set_index_job(job_id, &long).unwrap();
            w.commit().unwrap();
        }

        // Long-error projection is REFUSED at the tight bound (the error bytes are charged).
        {
            let hog_bytes = governor
                .cap()
                .saturating_sub(governor.in_use())
                .saturating_sub(HEADROOM);
            let _hog = governor.try_reserve(MemoryOwner::Query, hog_bytes).unwrap();
            let mut res: Reservation = governor.try_reserve(MemoryOwner::Query, 0).unwrap();
            let view = db.snapshot_read().unwrap();
            let err = view
                .index_job_projection(job_id.get(), &mut res)
                .unwrap_err();
            assert!(
                matches!(err, StorageError::Resource(_)),
                "a long error string must be charged and refused at the tight bound, got {err:?}"
            );
        }

        // Control: with a SHORT error, the SAME headroom is ample — proving the refusal above was due to
        // the error-string bytes, not fixed per-projection overhead.
        let short = JobRecord {
            status: JobStatus::Failed,
            error: Some("short".to_string()),
            ..reg.record.clone()
        };
        {
            let w = db.begin_write().unwrap();
            w.set_index_job(job_id, &short).unwrap();
            w.commit().unwrap();
        }
        {
            let hog_bytes = governor
                .cap()
                .saturating_sub(governor.in_use())
                .saturating_sub(HEADROOM);
            let _hog = governor.try_reserve(MemoryOwner::Query, hog_bytes).unwrap();
            let mut res: Reservation = governor.try_reserve(MemoryOwner::Query, 0).unwrap();
            let view = db.snapshot_read().unwrap();
            let proj = view
                .index_job_projection(job_id.get(), &mut res)
                .unwrap()
                .expect("the short-error job projects within the same headroom");
            assert_eq!(proj.record.error.as_deref(), Some("short"));
        }

        owned.close().unwrap();
    }

    /// A job record pointing at a label id with no dictionary entry is a DANGLING reference →
    /// `Corruption` (Phase R Slice 5 sub-slice 5a Story 3 negative-path proof, mirroring
    /// `list_index_definitions_dangling_mapping_is_corrupt`'s established pattern one level down, at
    /// `index_job_projection`'s own dictionary-name resolution rather than `charged_index_state`'s
    /// catalog-row resolution). Overwrites an otherwise-valid job's `label` via the same typed
    /// `set_index_job` overwrite already used above, so name resolution is denied while every other
    /// field (including the durable job row itself) stays well-formed.
    #[test]
    fn index_job_projection_missing_label_name_is_corrupt() {
        let owned = owned_db("job-projection-dangling-label");
        let db = owned.handle();
        let reg = db.create_index_named("Person", "email").unwrap();
        let job_id = reg.job_id;

        let dangling = JobRecord {
            label: LabelId(99_999), // never interned: no LABEL_REV entry
            ..reg.record.clone()
        };
        {
            let w = db.begin_write().unwrap();
            w.set_index_job(job_id, &dangling).unwrap();
            w.commit().unwrap();
        }

        let governor = db.governor().clone();
        let mut res: Reservation = governor.try_reserve(MemoryOwner::Query, 0).unwrap();
        let view = db.snapshot_read().unwrap();
        let err = view
            .index_job_projection(job_id.get(), &mut res)
            .unwrap_err();
        assert!(
            matches!(err, StorageError::Corrupt(_)),
            "a job referencing an unknown label id is Corruption, got {err:?}"
        );
        drop(view);
        owned.close().unwrap();
    }

    /// Same as [`index_job_projection_missing_label_name_is_corrupt`], for the property-key side of
    /// `index_job_projection`'s two symmetric dictionary-name lookups.
    #[test]
    fn index_job_projection_missing_property_name_is_corrupt() {
        let owned = owned_db("job-projection-dangling-prop");
        let db = owned.handle();
        let reg = db.create_index_named("Person", "email").unwrap();
        let job_id = reg.job_id;

        let dangling = JobRecord {
            prop: PropKeyId(99_999), // never interned: no PROPKEY_REV entry
            ..reg.record.clone()
        };
        {
            let w = db.begin_write().unwrap();
            w.set_index_job(job_id, &dangling).unwrap();
            w.commit().unwrap();
        }

        let governor = db.governor().clone();
        let mut res: Reservation = governor.try_reserve(MemoryOwner::Query, 0).unwrap();
        let view = db.snapshot_read().unwrap();
        let err = view
            .index_job_projection(job_id.get(), &mut res)
            .unwrap_err();
        assert!(
            matches!(err, StorageError::Corrupt(_)),
            "a job referencing an unknown property-key id is Corruption, got {err:?}"
        );
        drop(view);
        owned.close().unwrap();
    }

    /// A reserve-before-grow refusal: with a governor already near its ceiling, the projection's
    /// `try_grow` is refused and surfaces as `StorageError::Resource` (→ `ResourceLimit`), never an
    /// ungoverned allocation.
    #[test]
    fn index_job_projection_refuses_when_the_governor_is_exhausted() {
        let owned = owned_db("job-projection-exhausted");
        let db = owned.handle();
        let reg = db.create_index_named("Person", "email").unwrap();

        // Occupy the governor up to (cap - 1) so the projection's first `try_grow` cannot fit.
        let governor = db.governor().clone();
        let headroom = governor
            .cap()
            .saturating_sub(governor.in_use())
            .saturating_sub(1);
        let _hog = governor.try_reserve(MemoryOwner::Query, headroom).unwrap();
        let mut res: Reservation = governor.try_reserve(MemoryOwner::Query, 1).unwrap();

        let view = db.snapshot_read().unwrap();
        let err = view
            .index_job_projection(reg.job_id.get(), &mut res)
            .unwrap_err();
        assert!(
            matches!(err, StorageError::Resource(_)),
            "an exhausted governor refuses the charged projection with Resource, got {err:?}"
        );

        drop(view);
        owned.close().unwrap();
    }

    /// CREATE progress records the last-scanned `NodeId` watermark for EVERY label-scanned node — set
    /// BEFORE the property-presence check — so a label whose nodes all LACK the indexed property still
    /// completes `Online` with `progress == Some(last_scanned_node)`, never `None` (pins `db.rs:4384`/
    /// `4445`).
    #[test]
    fn create_progress_records_last_scanned_node_even_when_no_node_has_the_property() {
        let owned = owned_db("create-progress-no-prop");
        let db = owned.handle();
        let label = LabelId(1);
        let present_prop = PropKeyId(2); // a property the nodes DO carry
        let indexed_prop = PropKeyId(1); // the indexed property — NO node carries it

        let mut last_node = 0u64;
        for _ in 0..3 {
            let mut props = PropMap::new();
            props.insert(present_prop, Value::Int(7));
            last_node = db.create_node(vec![label], props).unwrap().get();
        }

        let job = db.create_index(label, indexed_prop).unwrap();
        // Drive segments to completion.
        loop {
            let outcome = db.run_index_job_segment(job, 10).unwrap();
            if outcome != SegmentOutcome::Progressed {
                break;
            }
        }

        let view = db.snapshot_read().unwrap();
        let rec = view.index_job(job.get()).unwrap().unwrap();
        assert_eq!(rec.status, JobStatus::Online, "the backfill reaches Online");
        assert_eq!(
        rec.progress,
        Some(last_node),
        "progress is the last-scanned NodeId watermark, not None, even though no scanned node has \
         the indexed property"
    );
        drop(view);
        owned.close().unwrap();
    }

    // ---- Slice 18.1: the DROP-registration failure/rollback gate (finding 8) -----------------------

    /// Assert the DURABLE index state is exactly the pre-drop Building arrangement — proving a failed
    /// `drop_index_registered` rolled back every one of its transitions: the logical definition is still
    /// present and points at the same `(index_id, generation)`; the catalog row is still `Building`
    /// driven by the create job (never `Dropping`); the create job is still `Building` (its cancellation
    /// was rolled back); and no cleanup job was ever created (the next dense job id is absent).
    fn assert_drop_rolled_back(
        db: &Database,
        label: LabelId,
        prop: PropKeyId,
        create_job: IndexJobId,
        index_id: IndexId,
        generation: Generation,
    ) {
        let view = db.snapshot_read().unwrap();
        assert_eq!(
            view.index_definition(label.get(), prop.get()).unwrap(),
            Some((index_id, generation)),
            "the logical definition is unchanged (the withdrawal rolled back)"
        );
        let row = view
            .index_catalog(index_id.get(), generation.get())
            .unwrap()
            .unwrap();
        assert_eq!(
            row.state,
            IndexState::Building,
            "the catalog generation is still Building (not Dropping)"
        );
        assert_eq!(
            row.job_id,
            Some(create_job),
            "the catalog is still driven by the create job"
        );
        let job = view.index_job(create_job.get()).unwrap().unwrap();
        assert_eq!(job.kind, JobKind::Create);
        assert_eq!(
            job.status,
            JobStatus::Building,
            "the create job was NOT cancelled — the drop's cancellation rolled back"
        );
        assert!(
            view.index_job(create_job.get() + 1).unwrap().is_none(),
            "no cleanup job was created by the failed drop"
        );
    }

    /// A durably-committed CREATE INDEX (`Building`), then a `drop_index_registered` that fails its
    /// mutation-cap charge (write-cap refusal): the transaction aborts cleanly and every drop transition
    /// rolls back, pre- and post-reopen. The setup runs on an uncapped handle; the drop attempt runs on
    /// a handle reopened with a zero mutation cap so the drop's very first mutation charge is refused.
    fn run_drop_write_cap_scenario() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("drop-rollback-writecap").unwrap(),
        );

        // Setup on an uncapped handle: register a Building create job, then resolve ids and drop the
        // handle.
        let (label, prop, create_job, index_id, generation) = {
            let owned =
                OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
            let db = owned.handle();
            let reg = db.create_index_named("Person", "email").unwrap();
            assert_eq!(reg.record.status, JobStatus::Building);
            let cat = db.catalog().unwrap();
            let label = cat.label_id("Person").unwrap().unwrap();
            let prop = cat.propkey_id("email").unwrap().unwrap();
            (
                label,
                prop,
                reg.job_id,
                reg.record.index_id,
                reg.record.generation,
            )
        };

        // Reopen with a zero mutation cap so the drop's charge is refused (WriteTooLarge).
        let owned = OwnedTemporaryDatabase::create(&authority, |path| {
            Database::open_with_limits(
                path,
                WriteLimits {
                    max_write_mutations: 0,
                    ..WriteLimits::default()
                },
            )
        })
        .unwrap();
        let db = owned.handle();
        let before_seq = db.commit_seq().unwrap();
        let before_wakes = db.post_commit_wake_count();

        let err = db.drop_index_registered(label, prop).unwrap_err();
        assert!(
            matches!(err, StorageError::WriteTooLarge { .. }),
            "a zero mutation cap refuses the drop with WriteTooLarge, got {err:?}"
        );

        // The txn aborted cleanly (no redb poison): assert intact on this handle, then durably on reopen.
        assert_drop_rolled_back(db, label, prop, create_job, index_id, generation);
        assert_eq!(
            db.commit_seq().unwrap(),
            before_seq,
            "a failed drop advances no commit"
        );
        assert_no_wake_or_leaked_writer(db, before_wakes);
        drop(owned);

        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::open(path)).unwrap();
        let db = owned.handle();
        assert_drop_rolled_back(db, label, prop, create_job, index_id, generation);
        // The durable commit_seq did not advance across the failed drop (still the setup baseline).
        assert_eq!(
            db.commit_seq().unwrap(),
            before_seq,
            "the failed drop left the durable commit_seq at the pre-failure baseline across reopen"
        );
        // A retry drop now succeeds, spawns a cleanup job, AND receives the EXACT next job id — proving
        // the failed drop leaked NO job-id counter increment (a leak would hand the retry create_job + 2).
        let drop_reg = db.drop_index_registered(label, prop).unwrap();
        assert_eq!(drop_reg.record.kind, JobKind::Drop);
        assert_eq!(
            drop_reg.job_id.get(),
            create_job.get() + 1,
            "the retry receives exactly the next job id (no leaked counter from the failed drop)"
        );

        owned.close().unwrap();
    }

    /// The durable-commit boundary drop scenario: every logical drop mutation is accepted (ordinary
    /// limits), but the armed `FaultPlan` fails the durable commit, so `drop_index_registered` returns
    /// an I/O error and every transition rolls back. Proven durably across a normal-backend reopen
    /// (redb's poisoned handle cannot be read directly), plus a successful retry.
    fn run_drop_commit_backend_failure_scenario() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("drop-rollback-commitfail").unwrap(),
        );
        let (owned, plan) = open_backend(&authority);
        let db = owned.handle();

        let reg = db.create_index_named("Person", "email").unwrap();
        assert_eq!(reg.record.status, JobStatus::Building);
        let (label, prop) = {
            let cat = db.catalog().unwrap();
            (
                cat.label_id("Person").unwrap().unwrap(),
                cat.propkey_id("email").unwrap().unwrap(),
            )
        };
        // Capture the pre-failure durable commit_seq (backend not yet armed, so this read succeeds).
        let before_seq = db.commit_seq().unwrap();
        let before_wakes = db.post_commit_wake_count();

        plan.arm_next_commit_failure();
        let err = db.drop_index_registered(label, prop).unwrap_err();
        assert!(
            matches!(err, StorageError::Io(_)),
            "expected an I/O error from the failed durable commit, got {err:?}"
        );
        // No scheduler wake, no leaked write-txn registration / queued-waiter reservation.
        assert_no_wake_or_leaked_writer(db, before_wakes);
        drop(owned);

        // Durable intactness across a normal reopen: the create generation is still Building, driven by
        // the create job, with no cleanup job; the durable commit_seq is unchanged; and a retry drop
        // succeeds AND receives the EXACT next job id (a leaked counter would fail these).
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::open(path)).unwrap();
        let db = owned.handle();
        assert_drop_rolled_back(
            db,
            label,
            prop,
            reg.job_id,
            reg.record.index_id,
            reg.record.generation,
        );
        assert_eq!(
        db.commit_seq().unwrap(),
        before_seq,
        "the failed commit left the durable commit_seq at the pre-failure baseline across reopen"
    );
        let drop_reg = db.drop_index_registered(label, prop).unwrap();
        assert_eq!(drop_reg.record.kind, JobKind::Drop);
        assert_eq!(drop_reg.record.status, JobStatus::Dropping);
        assert_eq!(
            drop_reg.job_id.get(),
            reg.job_id.get() + 1,
            "the retry receives exactly the next job id (no leaked counter from the failed commit)"
        );

        owned.close().unwrap();
    }

    /// The DROP-registration failure/rollback gate (Phase 5 Slice 18.1, finding 8): the existing drop
    /// tests prove only successful transitions, so this proves a FAILED `drop_index_registered` leaves
    /// the definition, create job, catalog, create-job cancellation, cleanup job, counters, commit_seq,
    /// and scheduler wake ALL unchanged — via both a write-cap refusal and an injected commit failure.
    #[test]
    fn drop_index_registration_fault_leaves_the_index_intact() {
        run_drop_write_cap_scenario();
        run_drop_commit_backend_failure_scenario();
    }

    // ---- Slice 18.2: charged read-only enumeration on SnapshotRead ---------------------------------

    /// `list_labels`/`list_relationship_types`/`list_property_keys` return every interned name in
    /// ascending DICTIONARY-ID order (NOT alphabetical), charge the reservation, and are snapshot-isolated.
    #[test]
    fn enumeration_lists_interned_names_in_ascending_id_order_with_snapshot_isolation() {
        let owned = owned_db("enum-names");
        let db = owned.handle();
        let governor = db.governor().clone();

        // Intern in a deliberately non-alphabetical order; dense ids make ascending-id order == interning
        // order, so a correct enumeration returns interning order, never alphabetical.
        {
            let w = db.begin_write().unwrap();
            assert_eq!(w.intern_label("Zebra").unwrap(), LabelId(0));
            assert_eq!(w.intern_label("Apple").unwrap(), LabelId(1));
            assert_eq!(w.intern_reltype("KNOWS").unwrap(), RelTypeId(0));
            assert_eq!(w.intern_reltype("ALSO").unwrap(), RelTypeId(1));
            assert_eq!(w.intern_propkey("name").unwrap(), PropKeyId(0));
            assert_eq!(w.intern_propkey("age").unwrap(), PropKeyId(1));
            w.commit().unwrap();
        }

        let view = db.snapshot_read().unwrap();
        let mut res: Reservation = governor.try_reserve(MemoryOwner::Query, 0).unwrap();
        assert_eq!(view.list_labels(&mut res).unwrap(), vec!["Zebra", "Apple"]);
        assert_eq!(
            view.list_relationship_types(&mut res).unwrap(),
            vec!["KNOWS", "ALSO"]
        );
        assert_eq!(
            view.list_property_keys(&mut res).unwrap(),
            vec!["name", "age"]
        );
        assert!(res.bytes() > 0, "the enumeration charged the reservation");
        drop(view);

        // Snapshot isolation: a view held BEFORE a later intern still shows only the earlier set; a fresh
        // view sees the addition.
        let held = db.snapshot_read().unwrap();
        {
            let w = db.begin_write().unwrap();
            assert_eq!(w.intern_label("Mango").unwrap(), LabelId(2));
            w.commit().unwrap();
        }
        let mut res_held: Reservation = governor.try_reserve(MemoryOwner::Query, 0).unwrap();
        assert_eq!(
            held.list_labels(&mut res_held).unwrap(),
            vec!["Zebra", "Apple"],
            "the held snapshot does not see the later intern (isolation)"
        );
        let fresh = db.snapshot_read().unwrap();
        let mut res_fresh: Reservation = governor.try_reserve(MemoryOwner::Query, 0).unwrap();
        assert_eq!(
            fresh.list_labels(&mut res_fresh).unwrap(),
            vec!["Zebra", "Apple", "Mango"],
            "a fresh snapshot sees the later intern"
        );

        drop(held);
        drop(fresh);
        owned.close().unwrap();
    }

    /// `list_index_definitions` returns the CURRENT mappings in ascending `(label_id, prop_id)` order,
    /// reflects the `Building`->`Online` transition, and DROPS a withdrawn definition while its terminal
    /// job persists in `index_jobs`.
    #[test]
    fn list_index_definitions_ascending_states_building_to_online_and_dropped_absent() {
        let owned = owned_db("enum-defs");
        let db = owned.handle();
        let governor = db.governor().clone();

        let (l0, l1, p0, p1) = {
            let w = db.begin_write().unwrap();
            let l0 = w.intern_label("A").unwrap(); // LabelId(0)
            let l1 = w.intern_label("B").unwrap(); // LabelId(1)
            let p0 = w.intern_propkey("x").unwrap(); // PropKeyId(0)
            let p1 = w.intern_propkey("y").unwrap(); // PropKeyId(1)
            w.commit().unwrap();
            (l0, l1, p0, p1)
        };

        // Three NON-diagonal mappings so the correct label-first ordering differs from BOTH insertion
        // order AND a property-first sort:
        //   ascending (label_id, prop_id): (l0,p0), (l0,p1), (l1,p0)
        //   property-first sort would give: (l0,p0), (l1,p0), (l0,p1)  ← distinguishable
        // Create in REVERSE of the expected order to prove re-sorting.
        let job_10 = db.create_index(l1, p0).unwrap(); // (B, x)
        let job_01 = db.create_index(l0, p1).unwrap(); // (A, y)
        let job_00 = db.create_index(l0, p0).unwrap(); // (A, x)

        let view = db.snapshot_read().unwrap();
        let mut res: Reservation = governor.try_reserve(MemoryOwner::Query, 0).unwrap();
        let defs = view.list_index_definitions(&mut res).unwrap();
        // Assert the COMPLETE ordered (label, prop) vector — this distinguishes label-first from
        // property-first sorting (a property-first sort would order (l1,p0) before (l0,p1)).
        let ordered: Vec<(LabelId, PropKeyId)> = defs.iter().map(|d| (d.label, d.prop)).collect();
        assert_eq!(
            ordered,
            vec![(l0, p0), (l0, p1), (l1, p0)],
            "ascending (label_id, prop_id) order, not insertion order or property-first"
        );
        assert!(defs.iter().all(|d| d.state == IndexState::Building));
        drop(view);

        // Building -> Online reflected after backfill (empty labels reach Online immediately).
        for job in [job_00, job_01, job_10] {
            loop {
                if db.run_index_job_segment(job, 16).unwrap() != SegmentOutcome::Progressed {
                    break;
                }
            }
        }
        let view = db.snapshot_read().unwrap();
        let mut res: Reservation = governor.try_reserve(MemoryOwner::Query, 0).unwrap();
        let defs = view.list_index_definitions(&mut res).unwrap();
        assert_eq!(
            defs.iter().map(|d| (d.label, d.prop)).collect::<Vec<_>>(),
            vec![(l0, p0), (l0, p1), (l1, p0)],
            "the order is stable after the Building->Online transition"
        );
        assert!(
            defs.iter().all(|d| d.state == IndexState::Online),
            "the Building->Online transition is reflected"
        );
        drop(view);

        // Drop one index → absent from the enumeration; its terminal cleanup job still persists.
        let drop_job = db.drop_index(l0, p1).unwrap(); // drop the MIDDLE (A, y)
        let view = db.snapshot_read().unwrap();
        let mut res: Reservation = governor.try_reserve(MemoryOwner::Query, 0).unwrap();
        let defs = view.list_index_definitions(&mut res).unwrap();
        assert_eq!(
            defs.iter().map(|d| (d.label, d.prop)).collect::<Vec<_>>(),
            vec![(l0, p0), (l1, p0)],
            "the dropped middle definition is absent; the rest stay in ascending order"
        );
        assert!(
            view.index_job(drop_job.get()).unwrap().is_some(),
            "the dropped generation's terminal job still persists in index_jobs"
        );
        drop(view);
        owned.close().unwrap();
    }

    /// A definition pointing at a generation with no `index_catalog` row is a DANGLING mapping →
    /// `Corruption`.
    #[test]
    fn list_index_definitions_dangling_mapping_is_corrupt() {
        let owned = owned_db("enum-dangling");
        let db = owned.handle();
        let governor = db.governor().clone();
        {
            let w = db.begin_write().unwrap();
            let label = w.intern_label("Person").unwrap();
            let prop = w.intern_propkey("name").unwrap();
            // A definition with NO corresponding catalog row.
            w.set_index_definition(label, prop, IndexId(7), Generation(3))
                .unwrap();
            w.commit().unwrap();
        }
        let view = db.snapshot_read().unwrap();
        let mut res: Reservation = governor.try_reserve(MemoryOwner::Query, 0).unwrap();
        let err = view.list_index_definitions(&mut res).unwrap_err();
        assert!(
            matches!(err, StorageError::Corrupt(_)),
            "a dangling definition is Corruption, got {err:?}"
        );
        drop(view);
        owned.close().unwrap();
    }

    /// Occupy the governor down to exactly `headroom` free bytes.
    fn hog_governor_to(governor: &grax_core::MemoryGovernor, headroom: usize) -> Reservation {
        let hog_bytes = governor
            .cap()
            .saturating_sub(governor.in_use())
            .saturating_sub(headroom);
        governor.try_reserve(MemoryOwner::Query, hog_bytes).unwrap()
    }

    /// Reserve-before-grow, NAME enumeration (Slice 18.2, finding 1): the enumeration charges the
    /// COMPLETE `Vec` backing capacity, not merely the per-name payload. Sized with NONZERO headroom
    /// that comfortably funds the name PAYLOAD (total name bytes) but is far below the payload PLUS the
    /// backing capacity — so it is refused iff the backing capacity is charged. A buggy version charging
    /// only the payload would pass this headroom and SUCCEED, failing the assertion.
    #[test]
    fn name_enumeration_charges_full_backing_capacity() {
        let owned = owned_db("enum-name-backing");
        let db = owned.handle();
        let governor = db.governor().clone();

        // Many short-named labels: payload (total name bytes) is tiny; the Vec backing (count × 24) is
        // the dominant charge.
        const COUNT: usize = 64;
        let mut payload = 0usize;
        {
            let w = db.begin_write().unwrap();
            for i in 0..COUNT {
                let name = format!("L{i}"); // 2-3 bytes
                payload += name.len();
                w.intern_label(&name).unwrap();
            }
            w.commit().unwrap();
        }
        let backing = COUNT * std::mem::size_of::<String>();
        // Headroom: enough for the payload plus HALF the backing, but not the full backing capacity.
        let headroom = payload + backing / 2;

        // Refused iff the full backing capacity is charged.
        {
            let _hog = hog_governor_to(&governor, headroom);
            let view = db.snapshot_read().unwrap();
            let mut res: Reservation = governor.try_reserve(MemoryOwner::Query, 0).unwrap();
            assert!(
                matches!(
                    view.list_labels(&mut res).unwrap_err(),
                    StorageError::Resource(_)
                ),
                "list_labels must charge the full Vec backing capacity (payload={payload}, \
             backing={backing}, headroom={headroom})"
            );
        }
        // Control: with ample headroom the same enumeration succeeds (so the refusal above is the bound,
        // not a broken db).
        {
            let _hog = hog_governor_to(&governor, (payload + backing) * 4);
            let view = db.snapshot_read().unwrap();
            let mut res: Reservation = governor.try_reserve(MemoryOwner::Query, 0).unwrap();
            assert_eq!(view.list_labels(&mut res).unwrap().len(), COUNT);
        }
        owned.close().unwrap();
    }

    /// Reserve-before-grow, INDEX-DEFINITION enumeration (Slice 18.2, finding 1): `list_index_definitions`
    /// charges the COEXISTENCE PEAK — the transient quad `Vec` AND the retained rows `Vec` both alive.
    /// Sized with NONZERO headroom that comfortably funds the RETAINED rows `Vec` alone but is below the
    /// quad+rows coexistence peak — refused iff the coexistence is charged. A version charging only the
    /// retained rows (omitting the quad collection's coexistence) would pass and SUCCEED.
    #[test]
    fn list_index_definitions_charges_the_coexistence_peak() {
        let owned = owned_db("enum-def-coexist");
        let db = owned.handle();
        let governor = db.governor().clone();

        const COUNT: u32 = 48;
        {
            let w = db.begin_write().unwrap();
            for i in 0..COUNT {
                let label = w.intern_label(&format!("L{i}")).unwrap();
                let prop = w.intern_propkey(&format!("p{i}")).unwrap();
                w.set_index_definition(
                    label,
                    prop,
                    grax_storage::IndexId(i),
                    grax_storage::Generation(0),
                )
                .unwrap();
                w.set_index_catalog(
                    grax_storage::IndexId(i),
                    grax_storage::Generation(0),
                    &grax_storage::CatalogRow {
                        state: IndexState::Online,
                        error: None,
                        watermark: None,
                        job_id: None,
                    },
                )
                .unwrap();
            }
            w.commit().unwrap();
        }

        // Measure the RETAINED charge (rows Vec) with an ample governor.
        let retained = {
            let view = db.snapshot_read().unwrap();
            let mut res: Reservation = governor.try_reserve(MemoryOwner::Query, 0).unwrap();
            let defs = view.list_index_definitions(&mut res).unwrap();
            assert_eq!(defs.len(), COUNT as usize);
            res.bytes()
        };
        assert!(retained > 0, "the retained rows Vec is charged");

        // Headroom = retained + half again: funds the retained rows Vec alone, but is below the
        // quad+rows coexistence peak (~1.8 × retained) — so a correct code path is refused here.
        let headroom = retained + retained / 2;
        {
            let _hog = hog_governor_to(&governor, headroom);
            let view = db.snapshot_read().unwrap();
            let mut res: Reservation = governor.try_reserve(MemoryOwner::Query, 0).unwrap();
            assert!(
                matches!(
                    view.list_index_definitions(&mut res).unwrap_err(),
                    StorageError::Resource(_)
                ),
                "list_index_definitions must charge the quad+rows coexistence peak \
             (retained={retained}, headroom={headroom})"
            );
        }
        // Control: ample headroom succeeds.
        {
            let _hog = hog_governor_to(&governor, retained * 4);
            let view = db.snapshot_read().unwrap();
            let mut res: Reservation = governor.try_reserve(MemoryOwner::Query, 0).unwrap();
            assert_eq!(
                view.list_index_definitions(&mut res).unwrap().len(),
                COUNT as usize
            );
        }
        owned.close().unwrap();
    }

    /// `order_key::encode_string_prefix`/`successor` compute a `STARTS WITH` seek's inclusive lower
    /// and exclusive upper bounds; no A5-credited storage test drove the real
    /// `IndexReadProduct::prop_index_cursor` predicate with them. Seeds an `Online` string-property
    /// generation directly (the same established idiom `prop_index_maintenance.rs`/`ingest_batch.rs`
    /// already use), closes and reopens the database to prove durability, then queries the reopened
    /// index by prefix: the exact prefix and every extension of it are returned; an adjacent lexical
    /// value sharing no prefix relationship is not.
    #[test]
    fn reopened_string_prop_index_prefix_cursor_returns_exact_matches_and_extensions_only() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("21f-s11-string-prefix-seek").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        let label = LabelId(1);
        let prop = PropKeyId(1);

        let (index_id, generation) = {
            let w = db.begin_write().unwrap();
            let index_id = w.next_index_id().unwrap();
            let generation = w.next_generation(index_id).unwrap();
            w.set_index_definition(label, prop, index_id, generation)
                .unwrap();
            w.set_index_catalog(
                index_id,
                generation,
                &CatalogRow {
                    state: IndexState::Online,
                    error: None,
                    watermark: None,
                    job_id: None,
                },
            )
            .unwrap();
            w.commit().unwrap();
            (index_id, generation)
        };

        let mk_node = |value: &str| -> NodeId {
            let mut props = PropMap::new();
            props.insert(prop, Value::Str(value.to_string()));
            db.create_node(vec![label], props).unwrap()
        };
        let app_node = mk_node("app");
        let apple_node = mk_node("apple");
        let application_node = mk_node("application");
        let banana_node = mk_node("banana");

        drop(owned);
        let owned2 =
            OwnedTemporaryDatabase::create(&authority, |path| Database::open(path)).unwrap();
        let reopened = owned2.handle();

        let prefix_bytes = order_key::encode_string_prefix("app");
        let lo = tables::k_prop_index(index_id.get(), generation.get(), &prefix_bytes, 0);
        let hi_prefix = order_key::successor(&prefix_bytes)
            .expect("successor is always Some for a real encoded string prefix");
        let hi = tables::k_prop_index(index_id.get(), generation.get(), &hi_prefix, 0);

        let view = reopened.snapshot_read().unwrap();
        let seen: std::collections::BTreeSet<u64> = view
            .prop_index_cursor(
                Bound::Included(lo.as_slice()),
                Bound::Excluded(hi.as_slice()),
                None,
            )
            .unwrap()
            .map(|r| r.unwrap())
            .collect();

        assert!(
            seen.contains(&app_node.get()),
            "the exact prefix value itself must be included, got {seen:?}"
        );
        assert!(
            seen.contains(&apple_node.get()),
            "an extension of the prefix must be included, got {seen:?}"
        );
        assert!(
            seen.contains(&application_node.get()),
            "another extension of the prefix must be included, got {seen:?}"
        );
        assert!(
            !seen.contains(&banana_node.get()),
            "an adjacent lexical value sharing no prefix relationship must be excluded, got {seen:?}"
        );
        assert_eq!(
            seen.len(),
            3,
            "exactly the prefix plus its two extensions, nothing else, got {seen:?}"
        );

        drop(view);
        owned2.close().unwrap();
    }
}
