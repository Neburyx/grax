mod phase5_service {
    //! Phase 5 Slice 09c gate: the shared, transport-neutral `ExecutionService` — claim-before-validate
    //! start, one active service per database, governor reuse by pointer identity, unfunded-config
    //! rejection with RAII claim release, and the shared admission/scheduler/governor introspection.
    //!
    //! Every test opens a real on-disk `grax::Database` and keeps an OBSERVER handle via `db.clone()`,
    //! passing clones into `ExecutionService::start` (which consumes the database by value, ruling #5),
    //! so the test can still query `db.is_serving()`/`service_claim_grants()`/`governor()` after a start
    //! whether it won, was refused, or failed validation. Each database is owned by the generic
    //! testkit lifecycle, so every service and observer clone releases before checked cleanup.

    use std::sync::{Arc, Barrier};
    use std::thread;

    use grax::{CoreError, Database, Error, ErrorCode, MemoryOwner, WriteLimits};
    use grax_server::{ExecutionService, ServerConfig, ServiceState};
    use grax_testkit::{
        OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget,
    };

    struct TemporaryDatabase(Option<OwnedTemporaryDatabase<Database>>);

    impl TemporaryDatabase {
        fn create(tag: &str) -> Self {
            let cleanup = TemporaryCleanupAuthority::new(
                TemporaryDatabaseTarget::reserve(&format!("phase5-service-{tag}")).unwrap(),
            );
            Self(Some(
                OwnedTemporaryDatabase::create(&cleanup, |path| Database::create(path))
                    .expect("create db"),
            ))
        }
    }

    impl std::ops::Deref for TemporaryDatabase {
        type Target = Database;

        fn deref(&self) -> &Self::Target {
            self.0.as_ref().unwrap().handle()
        }
    }

    impl Drop for TemporaryDatabase {
        fn drop(&mut self) {
            let Some(owned) = self.0.take() else {
                return;
            };
            let result = owned.close();
            if !std::thread::panicking() {
                result.expect("close temporary database");
            }
        }
    }

    /// Build a config that PASSES the read-cap check (`max_read_concurrency` well within the database's
    /// `max_open_read_txns`) but FAILS ADR-070's concurrency-covering memory inequality with a
    /// NON-overflowing required total strictly above `total_ceiling` — so the rejection is the ADR-070
    /// MEMORY path, not the read-cap alternative and not a checked-arithmetic overflow (BINDING #2).
    fn unfunded_memory_config(db: &Database) -> ServerConfig {
        let capacity = db.memory_capacity();
        let fixed = capacity.store_cache + capacity.fixed_floors;
        let headroom = capacity.total_ceiling.saturating_sub(fixed);
        // 8 readers sits well within the default 1024 read cap. `8 * (headroom + 1)` is non-overflowing,
        // and makes required = store_cache + fixed_floors + 8*(headroom+1) = total_ceiling + 7*headroom + 8
        // > total_ceiling, so validation fails the inequality (not the read cap, not checked_mul/add).
        ServerConfig {
            max_read_concurrency: 8,
            min_per_query_budget: headroom + 1,
            ..ServerConfig::default()
        }
    }

    // -------------------------------------------------------------------------------------------------
    // 1. Exactly one active service per database (barrier race, retain every attempt before inspecting).
    // -------------------------------------------------------------------------------------------------

    #[test]
    fn database_claim_allows_exactly_one_active_service() {
        /// A thread's outcome reduced to `Send`-safe data: a retained winning `Arc<ExecutionService>`,
        /// or a refusal recorded as plain facts — a `grax::Error` (which need not be `Send`) never
        /// crosses the thread boundary.
        enum Attempt {
            Won(Arc<ExecutionService>),
            Refused {
                already_serving: bool,
                code: ErrorCode,
            },
        }

        let db = TemporaryDatabase::create("one-active");

        const N: usize = 16;
        let barrier = Arc::new(Barrier::new(N));
        let mut handles = Vec::new();
        for _ in 0..N {
            let db = db.clone();
            let barrier = Arc::clone(&barrier);
            handles.push(thread::spawn(move || {
                barrier.wait(); // all threads race `start` at once
                match ExecutionService::start(db, ServerConfig::default()) {
                    Ok(svc) => Attempt::Won(svc),
                    Err(e) => Attempt::Refused {
                        already_serving: matches!(e, Error::Core(CoreError::AlreadyServing)),
                        code: e.code(),
                    },
                }
            }));
        }

        // Collect ALL attempts before inspecting, retaining every winning `Arc` so a winner can never
        // release early and let a loser win the claim sequentially.
        let attempts: Vec<Attempt> = handles.into_iter().map(|h| h.join().unwrap()).collect();

        let mut winners: Vec<Arc<ExecutionService>> = Vec::new();
        for a in attempts {
            match a {
                Attempt::Won(svc) => winners.push(svc),
                Attempt::Refused {
                    already_serving,
                    code,
                } => {
                    assert!(
                        already_serving,
                        "a loser must be Error::Core(CoreError::AlreadyServing)"
                    );
                    assert_eq!(
                        code,
                        ErrorCode::AlreadyServing,
                        "a loser's code() must be AlreadyServing"
                    );
                }
            }
        }

        assert_eq!(winners.len(), 1, "exactly one service wins the claim");
        assert_eq!(
            db.service_claim_grants(),
            1,
            "exactly one grant across the whole race"
        );
        assert!(db.is_serving());

        // Drop the sole winning Arc -> the final Arc drop releases the claim (RAII) -> the db is idle ->
        // a fresh start succeeds and is the second grant.
        let winner = winners.pop().expect("one winner");
        drop(winner);
        assert!(
            !db.is_serving(),
            "the final Arc drop released the serving claim"
        );

        let fresh = ExecutionService::start(db.clone(), ServerConfig::default())
            .expect("a fresh start succeeds after the winner released the claim");
        assert!(db.is_serving());
        assert_eq!(
            db.service_claim_grants(),
            2,
            "a fresh grant after release is the second grant"
        );
        drop(fresh);
    }

    // -------------------------------------------------------------------------------------------------
    // 2. Duplicate start is refused with AlreadyServing BEFORE validation/allocation (BINDING #1).
    // -------------------------------------------------------------------------------------------------

    #[test]
    fn duplicate_start_returns_already_serving_before_service_allocation() {
        let db = TemporaryDatabase::create("dup-start");

        // First start with a funded (default) config succeeds; retain the Arc so the claim stays held.
        let funded = ServerConfig::default();
        let funded_fp = funded.fingerprint();
        let svc =
            ExecutionService::start(db.clone(), funded).expect("first start funds and claims");
        assert!(db.is_serving());
        assert_eq!(db.service_claim_grants(), 1);
        assert_eq!(db.service_fingerprint(), Some(funded_fp));

        let before_in_use = db.governor().in_use();

        // A SECOND start whose config is BOTH different from the first AND independently invalid. If the
        // claim ran AFTER validation, this would surface InvalidConfiguration; because the claim runs
        // FIRST (ruling #1), it is refused with AlreadyServing before validation even executes.
        let cfg2 = unfunded_memory_config(&db);
        assert_ne!(
            cfg2.fingerprint(),
            funded_fp,
            "the second config must differ from the first"
        );
        assert!(
            cfg2.validate(&db.memory_capacity()).is_err(),
            "the second config must independently FAIL validation"
        );

        // `.err().expect(..)` (not `.expect_err`) so the `Ok` type `Arc<ExecutionService>` need not be
        // `Debug`: on the unexpected-`Ok` path the Arc is dropped and `.expect` panics with the message.
        let err = ExecutionService::start(db.clone(), cfg2)
            .err()
            .expect("a second start is refused");
        assert!(
            matches!(err, Error::Core(CoreError::AlreadyServing)),
            "the refusal must be AlreadyServing (claim precedes validate), got {err:?}"
        );
        assert_eq!(
            err.code(),
            ErrorCode::AlreadyServing,
            "the refusal classifies as AlreadyServing, NOT InvalidConfiguration"
        );

        // No second service was allocated: grants stay 1, the recorded fingerprint is still the first's,
        // and the one shared budget is untouched.
        assert_eq!(
            db.service_claim_grants(),
            1,
            "a refused second start never grants a second service"
        );
        assert_eq!(
            db.service_fingerprint(),
            Some(funded_fp),
            "the recorded fingerprint is still the first config's"
        );
        assert_eq!(
            db.governor().in_use(),
            before_in_use,
            "the refused path allocated nothing against the shared governor"
        );

        drop(svc);
    }

    // -------------------------------------------------------------------------------------------------
    // 3. The service reuses the database governor by Arc pointer identity.
    // -------------------------------------------------------------------------------------------------

    #[test]
    fn service_reuses_database_governor_by_arc_pointer_identity() {
        let db = TemporaryDatabase::create("gov-identity");

        let db2 = TemporaryDatabase::create("gov-identity-other");

        let svc =
            ExecutionService::start(db.clone(), ServerConfig::default()).expect("start over db");
        let svc2 =
            ExecutionService::start(db2.clone(), ServerConfig::default()).expect("start over db2");

        // Each service reuses its own database's governor (pointer identity), never a second budget.
        assert!(
            svc.governor().is_same(db.governor()),
            "the service reuses its database's governor (same Arc)"
        );
        assert!(
            svc2.governor().is_same(db2.governor()),
            "the second service reuses its own database's governor"
        );
        // A service's governor is NOT an independent database's governor.
        assert!(
            !svc.governor().is_same(db2.governor()),
            "a service's governor is not an independent database's governor"
        );
        assert!(
            !svc2.governor().is_same(db.governor()),
            "symmetrically, the second service's governor is not the first database's"
        );

        drop(svc);
        drop(svc2);
    }

    // -------------------------------------------------------------------------------------------------
    // 4. An unfunded config is rejected on the ADR-070 memory path; the failed claim is released (#2).
    // -------------------------------------------------------------------------------------------------

    #[test]
    fn startup_rejects_unfunded_read_concurrency() {
        let db = TemporaryDatabase::create("unfunded");

        let unfunded = unfunded_memory_config(&db);
        // The read cap is NOT what fails (concurrency within the cap), so the rejection is the ADR-070
        // concurrency-covering memory inequality (BINDING #2).
        assert!(
            (unfunded.max_read_concurrency as u64) <= db.max_open_read_txns(),
            "max_read_concurrency must be within the read cap so the MEMORY path is what fails"
        );

        // `.err().expect(..)` (not `.expect_err`) so the `Ok` type `Arc<ExecutionService>` need not be
        // `Debug` (see the note in the duplicate-start test).
        let err = ExecutionService::start(db.clone(), unfunded)
            .err()
            .expect("an unfunded start is rejected");
        assert!(
            matches!(err, Error::InvalidServerConfig(_)),
            "the rejection is the ADR-070 memory-inequality InvalidServerConfig, got {err:?}"
        );
        assert_eq!(err.code(), ErrorCode::InvalidConfiguration);

        // The failed startup GRANTED then RELEASED the claim: the grant counter is monotonic (== 1), but
        // the database is idle again, so a later valid start succeeds as the SECOND grant.
        assert_eq!(
            db.service_claim_grants(),
            1,
            "the failed start granted the claim exactly once"
        );
        assert!(
            !db.is_serving(),
            "the failed start released the claim (RAII on the dropped guard)"
        );

        let svc = ExecutionService::start(db.clone(), ServerConfig::default())
            .expect("a valid start succeeds after the failed one released the claim");
        assert!(db.is_serving());
        assert_eq!(
            db.service_claim_grants(),
            2,
            "the valid start after release is the second grant"
        );

        drop(svc);
    }

    #[test]
    fn unfunded_by_the_write_lane_only_is_rejected_and_the_claim_released() {
        // A 700 MiB write lane on the default 1 GiB ceiling: 256 + 1 + 700 = 957 MiB is funded by the
        // database itself. Eight 16 MiB readers satisfy the old inequality (385 MiB) and fail the new one
        // (1085 MiB), so the lane is the only term that rejects the start.
        let cleanup = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("service-write-lane").unwrap(),
        );
        let limits = WriteLimits {
            max_write_bytes: 700 << 20,
            ..WriteLimits::default()
        };
        let owned = OwnedTemporaryDatabase::create(&cleanup, |path| {
            Database::create_with_limits(path, limits)
        })
        .expect("create db with a large write lane");
        let db = owned.handle().clone();
        let capacity = db.memory_capacity();
        assert_eq!(capacity.write_lane, 700 << 20);
        let readers = ServerConfig {
            max_read_concurrency: 8,
            ..ServerConfig::default()
        };
        let without_lane = capacity.store_cache
            + capacity.fixed_floors
            + readers.max_read_concurrency * readers.min_per_query_budget;
        assert!(
            without_lane <= capacity.total_ceiling,
            "the old inequality (no write lane) passes"
        );

        let err = ExecutionService::start(db.clone(), readers)
            .err()
            .expect("a start unfunded only by the write lane is rejected");
        assert!(matches!(err, Error::InvalidServerConfig(_)), "{err:?}");
        assert_eq!(err.code(), ErrorCode::InvalidConfiguration);
        assert_eq!(db.service_claim_grants(), 1);
        assert!(!db.is_serving(), "the rejected start released the claim");

        // Two readers fit beside the lane (989 MiB), so the same database then serves.
        let fits = ServerConfig {
            max_read_concurrency: 2,
            ..ServerConfig::default()
        };
        let svc = ExecutionService::start(db.clone(), fits).expect("a funded start succeeds");
        assert_eq!(db.service_claim_grants(), 2);
        drop(svc);
        drop(db);
        owned.close().unwrap();
    }

    // -------------------------------------------------------------------------------------------------
    // 5. Introspection reports the shared admission/scheduler/governor state (non-vacuous, BINDING #3).
    // -------------------------------------------------------------------------------------------------

    #[test]
    fn introspection_reports_shared_admission_state() {
        let db = TemporaryDatabase::create("introspection");

        let svc =
            ExecutionService::start(db.clone(), ServerConfig::default()).expect("funded start");

        // Lifecycle + zero admission counters (no admission machinery in 09c) + the shared scheduler.
        assert_eq!(svc.state(), ServiceState::Running);
        assert_eq!(svc.active_reads(), 0);
        assert_eq!(svc.active_writes(), 0);
        assert_eq!(svc.read_queue_depth(), 0);
        assert_eq!(
            svc.scheduler_id(),
            db.scheduler_id(),
            "the service shares the one facade scheduler"
        );

        // A real reservation made through the DB governor is reflected in the service's reserved_bytes,
        // proving one shared budget. Non-vacuous: assert the +n delta, then the return to baseline.
        let before = db.governor().in_use();
        let n: usize = 4096;
        assert!(n > 0, "the reservation must be non-vacuous");
        let r = db
            .governor()
            .try_reserve(MemoryOwner::Query, n)
            .expect("reserve n bytes against the shared governor");
        assert_eq!(
            db.governor().in_use(),
            before + n,
            "the reservation raised the shared total by exactly n"
        );
        assert_eq!(
            svc.reserved_bytes(),
            db.governor().in_use(),
            "reserved_bytes reads the same shared governor total"
        );
        drop(r);
        assert_eq!(
            svc.reserved_bytes(),
            before,
            "dropping the reservation returns reserved_bytes to baseline"
        );

        drop(svc);
    }
}
