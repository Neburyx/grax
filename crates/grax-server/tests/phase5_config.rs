mod phase5_config {
    //! Phase 5 Slice 09b — `ServerConfig` reject-before-serving validation + diagnostic fingerprint.
    //!
    //! The pure-validation cases construct **synthetic** `grax::DatabaseCapacity` values directly (its
    //! fields are public), so they need no real database. The one default-funded case (BINDING #4) opens
    //! a real default `grax::Database` and validates the shipped default `ServerConfig` against its live
    //! `memory_capacity()`.

    use std::time::Duration;

    use grax::{DatabaseCapacity, Error, ErrorCode};
    use grax_core::MemoryOwner;
    use grax_server::{ExecutionService, ServerConfig};
    use grax_testkit::{
        OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget,
    };

    /// One mebibyte, in bytes. (Written as `1024 * 1024` — not `1 * MIB` — to avoid `clippy::identity_op`
    /// under `-D warnings`.)
    const MIB: usize = 1024 * 1024;

    /// The exact read-cap reason string emitted when `max_read_concurrency > max_open_read_txns`. Pinned
    /// here so BINDING #2 can prove the read-cap check runs before the memory calc.
    const READ_CAP_REASON: &str = "max_read_concurrency exceeds the database's max_open_read_txns";

    /// Build a synthetic capacity snapshot with no write lane.
    fn cap(
        total_ceiling: usize,
        store_cache: usize,
        fixed_floors: usize,
        max_open_read_txns: u64,
    ) -> DatabaseCapacity {
        cap_with_lane(
            total_ceiling,
            store_cache,
            fixed_floors,
            0,
            max_open_read_txns,
        )
    }

    /// Build a synthetic capacity snapshot with a write lane.
    fn cap_with_lane(
        total_ceiling: usize,
        store_cache: usize,
        fixed_floors: usize,
        write_lane: usize,
        max_open_read_txns: u64,
    ) -> DatabaseCapacity {
        DatabaseCapacity {
            total_ceiling,
            store_cache,
            fixed_floors,
            write_lane,
            max_open_read_txns,
        }
    }

    /// Assert a validation result failed with `InvalidServerConfig`, classified as `InvalidConfiguration`.
    fn assert_invalid_config(result: grax::Result<()>) {
        let err = result.expect_err("expected validation to fail");
        assert!(
            matches!(err, Error::InvalidServerConfig(_)),
            "expected Error::InvalidServerConfig, got {err:?}"
        );
        assert_eq!(err.code(), ErrorCode::InvalidConfiguration);
    }

    // ---------------------------------------------------------------------------------------------
    // Pure validation
    // ---------------------------------------------------------------------------------------------

    #[test]
    fn funded_config_validates_ok() {
        // required = 256 MiB + 1 MiB + 8 * 16 MiB = 385 MiB <= 1024 MiB; 8 <= 128 readers.
        let cfg = ServerConfig {
            max_read_concurrency: 8,
            min_per_query_budget: 16 * MIB,
            ..ServerConfig::default()
        };
        let c = cap(1024 * MIB, 256 * MIB, MIB, 128);
        assert!(cfg.validate(&c).is_ok());
    }

    #[test]
    fn deadline_policy_defaults_and_validation_are_pinned() {
        let defaults = ServerConfig::default();
        assert_eq!(defaults.default_query_deadline, Duration::from_secs(30));
        assert_eq!(defaults.max_query_deadline, Duration::from_secs(300));
        let c = cap(1024 * MIB, 256 * MIB, MIB, 128);

        for (label, cfg, expected) in [
            (
                "zero default",
                ServerConfig {
                    default_query_deadline: Duration::ZERO,
                    ..defaults.clone()
                },
                "default_query_deadline must be greater than zero",
            ),
            (
                "zero maximum",
                ServerConfig {
                    max_query_deadline: Duration::ZERO,
                    ..defaults.clone()
                },
                "max_query_deadline must be greater than zero",
            ),
            (
                "inverted",
                ServerConfig {
                    default_query_deadline: Duration::from_secs(301),
                    ..defaults.clone()
                },
                "default_query_deadline must not exceed max_query_deadline",
            ),
            (
                "fractional millisecond",
                ServerConfig {
                    default_query_deadline: Duration::from_nanos(1),
                    ..defaults.clone()
                },
                "query deadline policy must use exact whole milliseconds",
            ),
            (
                "over u64 milliseconds",
                ServerConfig {
                    max_query_deadline: Duration::new(u64::MAX, 999_000_000),
                    ..defaults.clone()
                },
                "query deadline policy exceeds the u64 millisecond maximum",
            ),
            (
                "Duration::MAX",
                ServerConfig {
                    max_query_deadline: Duration::MAX,
                    ..defaults.clone()
                },
                "query deadline policy exceeds the u64 millisecond maximum",
            ),
        ] {
            match cfg.validate(&c) {
                Err(Error::InvalidServerConfig(reason)) => assert_eq!(reason, expected, "{label}"),
                other => panic!("{label}: expected InvalidServerConfig, got {other:?}"),
            }
        }

        let equal = ServerConfig {
            default_query_deadline: Duration::from_secs(30),
            max_query_deadline: Duration::from_secs(30),
            ..defaults
        };
        assert!(equal.validate(&c).is_ok());
    }

    #[test]
    fn deadline_policy_validation_precedes_capacity_failures() {
        let cfg = ServerConfig {
            default_query_deadline: Duration::ZERO,
            max_read_concurrency: 200,
            min_per_query_budget: usize::MAX,
            ..ServerConfig::default()
        };
        let c = cap(0, 0, 0, 5);
        match cfg.validate(&c) {
            Err(Error::InvalidServerConfig(reason)) => {
                assert_eq!(reason, "default_query_deadline must be greater than zero")
            }
            other => panic!("expected deadline policy failure first, got {other:?}"),
        }
    }

    #[test]
    fn unfunded_config_is_rejected() {
        // required = 256 MiB + 1 MiB + 8 * 200 MiB = 1857 MiB > 1024 MiB.
        let cfg = ServerConfig {
            max_read_concurrency: 8,
            min_per_query_budget: 200 * MIB,
            ..ServerConfig::default()
        };
        let c = cap(1024 * MIB, 256 * MIB, MIB, 128);
        assert_invalid_config(cfg.validate(&c));
    }

    #[test]
    fn read_cap_breach_is_rejected() {
        // 200 concurrent readers requested, but the database permits at most 128.
        let cfg = ServerConfig {
            max_read_concurrency: 200,
            min_per_query_budget: 16 * MIB,
            ..ServerConfig::default()
        };
        let c = cap(1024 * MIB, 256 * MIB, MIB, 128);
        assert_invalid_config(cfg.validate(&c));
    }

    #[test]
    fn exactly_funded_boundary_passes() {
        // required == total_ceiling: 100 + 10 + 3 * 30 = 200 == 200. Equality must pass.
        let cfg = ServerConfig {
            max_read_concurrency: 3,
            min_per_query_budget: 30,
            ..ServerConfig::default()
        };
        let c = cap(200, 100, 10, 8);
        assert!(cfg.validate(&c).is_ok());
    }

    #[test]
    fn write_lane_term_alone_makes_a_config_unfunded() {
        // 8 x 16 MiB readers: 256 + 1 + 128 = 385 MiB passes without a lane, but a 700 MiB lane
        // makes 1085 MiB > 1024 MiB. The lane is the only term that changed.
        let cfg = ServerConfig {
            max_read_concurrency: 8,
            min_per_query_budget: 16 * MIB,
            ..ServerConfig::default()
        };
        assert!(cfg.validate(&cap(1024 * MIB, 256 * MIB, MIB, 128)).is_ok());
        match cfg.validate(&cap_with_lane(1024 * MIB, 256 * MIB, MIB, 700 * MIB, 128)) {
            Err(Error::InvalidServerConfig(msg)) => assert!(msg.contains("write_lane"), "{msg}"),
            other => panic!("expected the unfunded InvalidServerConfig, got {other:?}"),
        }
    }

    #[test]
    fn write_lane_term_equality_passes_and_one_byte_over_fails() {
        // 100 + 10 + 60 (lane) + 3 * 10 = 200 == 200 passes; one more lane byte fails.
        let cfg = ServerConfig {
            max_read_concurrency: 3,
            min_per_query_budget: 10,
            ..ServerConfig::default()
        };
        assert!(cfg.validate(&cap_with_lane(200, 100, 10, 60, 8)).is_ok());
        assert_invalid_config(cfg.validate(&cap_with_lane(200, 100, 10, 61, 8)));
    }

    #[test]
    fn write_lane_addition_overflow_is_rejected() {
        // store_cache + fixed_floors = 10 succeeds, then + write_lane (usize::MAX) overflows.
        let cfg = ServerConfig {
            max_read_concurrency: 1,
            min_per_query_budget: 0,
            ..ServerConfig::default()
        };
        match cfg.validate(&cap_with_lane(usize::MAX, 5, 5, usize::MAX, 1000)) {
            Err(Error::InvalidServerConfig(msg)) => assert_eq!(msg, "memory floor sum overflow"),
            other => panic!("expected the floor-sum overflow InvalidServerConfig, got {other:?}"),
        }
    }

    // ---------------------------------------------------------------------------------------------
    // BINDING #1 — reject the checked_mul overflow AND all three checked_add overflow sites
    // ---------------------------------------------------------------------------------------------

    #[test]
    fn checked_mul_overflow_is_rejected() {
        // max_read_concurrency * min_per_query_budget = 2 * usize::MAX overflows. Read-cap passes first
        // (2 <= 1000), so this reaches — and rejects at — the concurrency-term multiply.
        let cfg = ServerConfig {
            max_read_concurrency: 2,
            min_per_query_budget: usize::MAX,
            ..ServerConfig::default()
        };
        let c = cap(usize::MAX, 0, 0, 1000);
        assert_invalid_config(cfg.validate(&c));
    }

    #[test]
    fn checked_add_store_plus_floors_overflow_is_rejected() {
        // First add site: store_cache.checked_add(fixed_floors) = usize::MAX + 1 overflows. The
        // concurrency term is 0 (1 * 0), so the multiply succeeds and the first add is what fails.
        let cfg = ServerConfig {
            max_read_concurrency: 1,
            min_per_query_budget: 0,
            ..ServerConfig::default()
        };
        let c = cap(usize::MAX, usize::MAX, 1, 1000);
        assert_invalid_config(cfg.validate(&c));
    }

    #[test]
    fn checked_add_plus_concurrency_overflow_is_rejected() {
        // Second add site: (store_cache + fixed_floors) succeeds (usize::MAX - 10 + 5 = usize::MAX - 5),
        // then + concurrency (100) overflows.
        let cfg = ServerConfig {
            max_read_concurrency: 1,
            min_per_query_budget: 100,
            ..ServerConfig::default()
        };
        let c = cap(usize::MAX, usize::MAX - 10, 5, 1000);
        assert_invalid_config(cfg.validate(&c));
    }

    // ---------------------------------------------------------------------------------------------
    // BINDING #2 — read-cap is checked BEFORE the memory calc (observable via the exact reason string)
    // ---------------------------------------------------------------------------------------------

    #[test]
    fn read_cap_is_checked_before_memory_calc() {
        // Breaches the read cap (10 > 5) AND would overflow the concurrency multiply (10 * usize::MAX).
        // If the read-cap check did not run first, the reason would be the budget-overflow string; that
        // it is the read-cap string proves the ordering.
        let cfg = ServerConfig {
            max_read_concurrency: 10,
            min_per_query_budget: usize::MAX,
            ..ServerConfig::default()
        };
        let c = cap(0, 0, 0, 5);
        match cfg.validate(&c) {
            Err(Error::InvalidServerConfig(msg)) => assert_eq!(msg, READ_CAP_REASON),
            other => panic!("expected the read-cap InvalidServerConfig, got {other:?}"),
        }
    }

    // ---------------------------------------------------------------------------------------------
    // BINDING #3 — fingerprint stability oracle, sensitivity, determinism
    // ---------------------------------------------------------------------------------------------

    #[test]
    fn default_fingerprint_matches_pinned_oracle() {
        // FNV-1a-64 over the 100-byte canonical stream of the shipped defaults (eleven fields,
        // following the addition of `max_write_batch_size` -- write-coalescing Story 2, see
        // `ServerConfig::fingerprint`'s doc comment). Re-pinned deliberately alongside that field's
        // addition, not silently: the previous 92-byte/ten-field pin (after `max_retained_queries`)
        // was `0x1677_a961_7c85_de6a`; the 84-byte/nine-field pin before that was
        // `0x32cd_95fe_da3c_2e39`. If this ever fails again without an accompanying field addition,
        // the encoding regressed -- do not silently repin it.
        assert_eq!(ServerConfig::default().fingerprint(), 0x172c_c101_02b2_a00a);
    }

    #[test]
    fn fingerprint_is_sensitive_to_each_field() {
        let base = ServerConfig::default();
        let base_fp = base.fingerprint();

        let mut c = base.clone();
        c.max_read_concurrency += 1;
        assert_ne!(
            c.fingerprint(),
            base_fp,
            "max_read_concurrency must affect the fingerprint"
        );

        let mut c = base.clone();
        c.max_inflight_reads += 1;
        assert_ne!(
            c.fingerprint(),
            base_fp,
            "max_inflight_reads must affect the fingerprint"
        );

        let mut c = base.clone();
        c.min_per_query_budget += 1;
        assert_ne!(
            c.fingerprint(),
            base_fp,
            "min_per_query_budget must affect the fingerprint"
        );

        let mut c = base.clone();
        c.max_write_queue_depth += 1;
        assert_ne!(
            c.fingerprint(),
            base_fp,
            "max_write_queue_depth must affect the fingerprint"
        );

        let mut c = base.clone();
        c.max_write_batch_size += 1;
        assert_ne!(
            c.fingerprint(),
            base_fp,
            "max_write_batch_size must affect the fingerprint"
        );

        let mut c = base.clone();
        c.max_retained_queries += 1;
        assert_ne!(
            c.fingerprint(),
            base_fp,
            "max_retained_queries must affect the fingerprint"
        );

        let mut c = base.clone();
        c.batch_channel_capacity += 1;
        assert_ne!(
            c.fingerprint(),
            base_fp,
            "batch_channel_capacity must affect the fingerprint"
        );

        let mut c = base.clone();
        c.max_batch_bytes += 1;
        assert_ne!(
            c.fingerprint(),
            base_fp,
            "max_batch_bytes must affect the fingerprint"
        );

        let mut c = base.clone();
        c.slow_client_timeout += Duration::from_secs(1);
        assert_ne!(
            c.fingerprint(),
            base_fp,
            "slow_client_timeout seconds must affect the fingerprint"
        );

        // The sub-second nanos component participates too (default nanos = 0), so a millisecond bump that
        // leaves whole seconds unchanged still moves the fingerprint.
        let mut c = base.clone();
        c.slow_client_timeout += Duration::from_millis(1);
        assert_ne!(
            c.fingerprint(),
            base_fp,
            "slow_client_timeout subsec_nanos must affect the fingerprint"
        );

        let mut c = base.clone();
        c.default_query_deadline += Duration::from_millis(1);
        assert_ne!(
            c.fingerprint(),
            base_fp,
            "default_query_deadline must affect the fingerprint"
        );

        let mut c = base;
        c.max_query_deadline += Duration::from_millis(1);
        assert_ne!(
            c.fingerprint(),
            base_fp,
            "max_query_deadline must affect the fingerprint"
        );
    }

    #[test]
    fn fingerprint_is_deterministic() {
        let cfg = ServerConfig::default();
        assert_eq!(cfg.fingerprint(), cfg.clone().fingerprint());
    }

    // ---------------------------------------------------------------------------------------------
    // BINDING #4 — the shipped default config funds a real default database (panic-safe RAII cleanup)
    // ---------------------------------------------------------------------------------------------

    #[test]
    fn default_config_funds_a_real_default_database() {
        let cleanup = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("phase5-config-default").unwrap(),
        );
        let db = OwnedTemporaryDatabase::create(&cleanup, |path| grax::Database::create(path))
            .expect("create default database");

        let capacity = db.handle().memory_capacity();
        assert!(
            ServerConfig::default().validate(&capacity).is_ok(),
            "the shipped default ServerConfig must fund a default Database"
        );
        db.close().unwrap();
    }

    #[test]
    fn a_default_database_funds_31_reads_at_once_and_a_started_service_reserves_no_log_memory() {
        let cleanup = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("read-concurrency-funds").unwrap(),
        );
        let db = OwnedTemporaryDatabase::create(&cleanup, |path| grax::Database::create(path))
            .expect("create default database");
        let reads = |max_read_concurrency| ServerConfig {
            max_read_concurrency,
            ..ServerConfig::default()
        };
        let refused = ExecutionService::start(db.handle().clone(), reads(32));
        assert!(
            matches!(refused, Err(Error::InvalidServerConfig(_))),
            "32 reads are funded"
        );

        let service = ExecutionService::start(db.handle().clone(), reads(31)).expect("31 reads");

        let governor = db.handle().governor();
        assert_eq!(governor.in_use_by(MemoryOwner::Logging), 0);
        drop(service);
        db.close().unwrap();
    }

    // ---------------------------------------------------------------------------------------------
    // Slice 10a — intrinsic runtime bounds (checked BEFORE any capacity-dependent check)
    // ---------------------------------------------------------------------------------------------

    /// The exact reason emitted for a zero `max_read_concurrency` (a zero-permit semaphore would deadlock
    /// every `acquire_owned().await`). Pinned so the intrinsic-bound check is provably what fired.
    const ZERO_READ_CONCURRENCY_REASON: &str = "max_read_concurrency must be greater than zero";
    /// The exact reason emitted for a zero `batch_channel_capacity` (a zero-capacity bounded `mpsc` panics
    /// on construction).
    const ZERO_BATCH_CAPACITY_REASON: &str = "batch_channel_capacity must be greater than zero";

    #[test]
    fn zero_max_read_concurrency_is_rejected() {
        // A zero concurrency would PASS the read cap (0 <= 128) and the memory inequality (0 * budget = 0),
        // so before Slice 10a it validated OK. The intrinsic check (step 0) now rejects it FIRST, with its
        // own distinct reason — proving the ordering, not just the rejection.
        let cfg = ServerConfig {
            max_read_concurrency: 0,
            ..ServerConfig::default()
        };
        let c = cap(1024 * MIB, 256 * MIB, MIB, 128);
        match cfg.validate(&c) {
            Err(Error::InvalidServerConfig(msg)) => assert_eq!(msg, ZERO_READ_CONCURRENCY_REASON),
            other => {
                panic!("expected the zero-read-concurrency InvalidServerConfig, got {other:?}")
            }
        }
        assert_eq!(
            cfg.validate(&c).unwrap_err().code(),
            ErrorCode::InvalidConfiguration
        );
    }

    #[test]
    fn zero_batch_channel_capacity_is_rejected() {
        // `max_read_concurrency` is a valid default (8), so the step-0 read-concurrency checks pass and the
        // zero `batch_channel_capacity` is what the intrinsic check rejects.
        let cfg = ServerConfig {
            batch_channel_capacity: 0,
            ..ServerConfig::default()
        };
        let c = cap(1024 * MIB, 256 * MIB, MIB, 128);
        match cfg.validate(&c) {
            Err(Error::InvalidServerConfig(msg)) => assert_eq!(msg, ZERO_BATCH_CAPACITY_REASON),
            other => panic!("expected the zero-batch-capacity InvalidServerConfig, got {other:?}"),
        }
    }

    #[test]
    fn over_tokio_max_read_concurrency_is_rejected() {
        // `usize::MAX` far exceeds `tokio::sync::Semaphore::MAX_PERMITS` — rejected up front rather than
        // panicking the `Semaphore` constructor. Step 0 fires before the read-cap check.
        let cfg = ServerConfig {
            max_read_concurrency: usize::MAX,
            ..ServerConfig::default()
        };
        let c = cap(1024 * MIB, 256 * MIB, MIB, 128);
        assert_invalid_config(cfg.validate(&c));
    }

    #[test]
    fn over_tokio_max_batch_channel_capacity_is_rejected() {
        // `usize::MAX` exceeds tokio's bounded-channel maximum — rejected rather than panicking the
        // `mpsc::channel` constructor.
        let cfg = ServerConfig {
            batch_channel_capacity: usize::MAX,
            ..ServerConfig::default()
        };
        let c = cap(1024 * MIB, 256 * MIB, MIB, 128);
        assert_invalid_config(cfg.validate(&c));
    }

    #[test]
    fn start_rejects_zero_read_concurrency_and_releases_the_claim() {
        // Through the real `ExecutionService::start`: a structurally-invalid config is rejected, and the
        // claim-before-validate cleanup (Slice 09 ruling #1) still releases the just-won claim so a later
        // valid start succeeds.
        let cleanup = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("phase5-config-zero-start").unwrap(),
        );
        let owned = OwnedTemporaryDatabase::create(&cleanup, |path| grax::Database::create(path))
            .expect("create default database");
        let db = owned.handle().clone();

        let cfg = ServerConfig {
            max_read_concurrency: 0,
            ..ServerConfig::default()
        };
        let err = grax_server::ExecutionService::start(db.clone(), cfg)
            .err()
            .expect("a zero-concurrency start is rejected");
        assert!(matches!(err, Error::InvalidServerConfig(_)), "got {err:?}");
        assert_eq!(err.code(), ErrorCode::InvalidConfiguration);
        assert!(
            !db.is_serving(),
            "the failed validation released the just-won claim (RAII)"
        );

        // A later valid start succeeds, proving the claim was truly released.
        let svc = grax_server::ExecutionService::start(db.clone(), ServerConfig::default())
            .expect("a valid start succeeds after the rejected one released the claim");
        assert!(db.is_serving());
        drop(svc);
        drop(db);
        owned.close().unwrap();
    }

    // ---------------------------------------------------------------------------------------------
    // Slice 10b — max_inflight_reads intrinsic bounds (zero / over-max rejected; < concurrency allowed)
    // ---------------------------------------------------------------------------------------------

    /// The exact reason emitted for a zero `max_inflight_reads` (a zero-permit admission semaphore rejects
    /// every read). Pinned so the intrinsic-bound check is provably what fired.
    const ZERO_INFLIGHT_REASON: &str = "max_inflight_reads must be greater than zero";

    #[test]
    fn zero_max_inflight_reads_is_rejected() {
        // A zero inflight cap admits nothing. It is otherwise funded, so the intrinsic check is what fires.
        let cfg = ServerConfig {
            max_inflight_reads: 0,
            ..ServerConfig::default()
        };
        let c = cap(1024 * MIB, 256 * MIB, MIB, 128);
        match cfg.validate(&c) {
            Err(Error::InvalidServerConfig(msg)) => assert_eq!(msg, ZERO_INFLIGHT_REASON),
            other => panic!("expected the zero-inflight InvalidServerConfig, got {other:?}"),
        }
        assert_eq!(
            cfg.validate(&c).unwrap_err().code(),
            ErrorCode::InvalidConfiguration
        );
    }

    #[test]
    fn zero_max_batch_bytes_is_rejected() {
        // No row fits in zero bytes, so every read would be refused as too large.
        let cfg = ServerConfig {
            max_batch_bytes: 0,
            ..ServerConfig::default()
        };
        let c = cap(1024 * MIB, 256 * MIB, MIB, 128);
        match cfg.validate(&c) {
            Err(Error::InvalidServerConfig(msg)) => {
                assert_eq!(msg, "max_batch_bytes must be greater than zero")
            }
            other => panic!("expected the zero-batch-bytes InvalidServerConfig, got {other:?}"),
        }
        assert_eq!(
            cfg.validate(&c).unwrap_err().code(),
            ErrorCode::InvalidConfiguration
        );
    }

    #[test]
    fn zero_slow_client_timeout_is_rejected() {
        // Zero would cancel a read the first time its row channel is full, however fast the client.
        let cfg = ServerConfig {
            slow_client_timeout: Duration::ZERO,
            ..ServerConfig::default()
        };
        let c = cap(1024 * MIB, 256 * MIB, MIB, 128);
        match cfg.validate(&c) {
            Err(Error::InvalidServerConfig(msg)) => {
                assert_eq!(msg, "slow_client_timeout must be greater than zero")
            }
            other => panic!("expected the zero-slow-client-timeout refusal, got {other:?}"),
        }
        assert_eq!(
            cfg.validate(&c).unwrap_err().code(),
            ErrorCode::InvalidConfiguration
        );
    }

    #[test]
    fn over_tokio_max_inflight_reads_is_rejected() {
        // `usize::MAX` far exceeds `tokio::sync::Semaphore::MAX_PERMITS` — rejected up front rather than
        // panicking the admission `Semaphore` constructor.
        let cfg = ServerConfig {
            max_inflight_reads: usize::MAX,
            ..ServerConfig::default()
        };
        let c = cap(1024 * MIB, 256 * MIB, MIB, 128);
        assert_invalid_config(cfg.validate(&c));
    }

    #[test]
    fn max_inflight_reads_below_concurrency_is_accepted() {
        // Coherent (PR-5): the inflight cap simply becomes the tighter bound; effective active concurrency
        // is min(max_inflight_reads, max_read_concurrency). NOT rejected.
        let cfg = ServerConfig {
            max_read_concurrency: 8,
            max_inflight_reads: 2,
            min_per_query_budget: 16 * MIB,
            ..ServerConfig::default()
        };
        // required = 256 MiB + 1 MiB + 8 * 16 MiB = 385 MiB <= 1024 MiB; 8 <= 128 readers.
        let c = cap(1024 * MIB, 256 * MIB, MIB, 128);
        assert!(
            cfg.validate(&c).is_ok(),
            "max_inflight_reads < max_read_concurrency must be accepted"
        );
    }

    // ---------------------------------------------------------------------------------------------
    // 21f-S12/S13 — max_write_queue_depth intrinsic bounds (zero / over-max rejected)
    // ---------------------------------------------------------------------------------------------

    /// The exact reason emitted for a zero `max_write_queue_depth` (a zero-capacity `sync_channel` is a
    /// rendezvous channel that would reject nearly every write).
    const ZERO_WRITE_QUEUE_REASON: &str = "max_write_queue_depth must be greater than zero";
    /// The exact reason emitted when `max_write_queue_depth` exceeds the writer lane's own submission-
    /// queue maximum, `1 << 20` (`MAX_WRITE_QUEUE_DEPTH` in `grax-server/src/config.rs` — private, so
    /// this test hardcodes its known value rather than importing it, matching this file's own existing
    /// precedent of testing boundary values as literals).
    const WRITE_QUEUE_TOO_LARGE_REASON: &str =
        "max_write_queue_depth exceeds the writer lane submission-queue maximum";
    /// The exact reason emitted for a zero `max_write_batch_size` (write-coalescing Story 2).
    const ZERO_WRITE_BATCH_REASON: &str = "max_write_batch_size must be greater than zero";
    /// The exact reason emitted when `max_write_batch_size` exceeds `max_write_queue_depth`.
    const WRITE_BATCH_EXCEEDS_QUEUE_REASON: &str =
        "max_write_batch_size must not exceed max_write_queue_depth";

    #[test]
    fn zero_max_write_batch_size_is_rejected() {
        let cfg = ServerConfig {
            max_write_batch_size: 0,
            ..ServerConfig::default()
        };
        let c = cap(1024 * MIB, 256 * MIB, MIB, 128);
        match cfg.validate(&c) {
            Err(Error::InvalidServerConfig(msg)) => assert_eq!(msg, ZERO_WRITE_BATCH_REASON),
            other => panic!("expected the zero-write-batch InvalidServerConfig, got {other:?}"),
        }
        assert_eq!(
            cfg.validate(&c).unwrap_err().code(),
            ErrorCode::InvalidConfiguration
        );
    }

    #[test]
    fn max_write_batch_size_exceeding_the_queue_depth_is_rejected() {
        let cfg = ServerConfig {
            max_write_queue_depth: 256,
            max_write_batch_size: 257,
            ..ServerConfig::default()
        };
        let c = cap(1024 * MIB, 256 * MIB, MIB, 128);
        match cfg.validate(&c) {
            Err(Error::InvalidServerConfig(msg)) => {
                assert_eq!(msg, WRITE_BATCH_EXCEEDS_QUEUE_REASON)
            }
            other => {
                panic!("expected the write-batch-exceeds-queue InvalidServerConfig, got {other:?}")
            }
        }
    }

    #[test]
    fn max_write_batch_size_equal_to_the_queue_depth_is_accepted() {
        // Equality passes -- a batch cap exactly as large as the queue it drains from is coherent
        // (never reachable in practice past the depth, but not a misconfiguration).
        let cfg = ServerConfig {
            max_write_queue_depth: 256,
            max_write_batch_size: 256,
            ..ServerConfig::default()
        };
        let c = cap(1024 * MIB, 256 * MIB, MIB, 128);
        assert!(cfg.validate(&c).is_ok());
    }

    #[test]
    fn zero_max_write_queue_depth_is_rejected() {
        // A zero write-queue depth admits nothing. It is otherwise funded, so the intrinsic check is
        // what fires.
        let cfg = ServerConfig {
            max_write_queue_depth: 0,
            ..ServerConfig::default()
        };
        let c = cap(1024 * MIB, 256 * MIB, MIB, 128);
        match cfg.validate(&c) {
            Err(Error::InvalidServerConfig(msg)) => assert_eq!(msg, ZERO_WRITE_QUEUE_REASON),
            other => panic!("expected the zero-write-queue InvalidServerConfig, got {other:?}"),
        }
        assert_eq!(
            cfg.validate(&c).unwrap_err().code(),
            ErrorCode::InvalidConfiguration
        );
    }

    #[test]
    fn max_write_queue_depth_over_the_production_maximum_is_rejected() {
        // One past the writer lane's own known maximum (`1 << 20`) -- an absurd bound rejected up front
        // rather than reserving a pathologically large submission queue.
        let cfg = ServerConfig {
            max_write_queue_depth: (1 << 20) + 1,
            ..ServerConfig::default()
        };
        let c = cap(1024 * MIB, 256 * MIB, MIB, 128);
        match cfg.validate(&c) {
            Err(Error::InvalidServerConfig(msg)) => assert_eq!(msg, WRITE_QUEUE_TOO_LARGE_REASON),
            other => {
                panic!("expected the write-queue-too-large InvalidServerConfig, got {other:?}")
            }
        }
        assert_eq!(
            cfg.validate(&c).unwrap_err().code(),
            ErrorCode::InvalidConfiguration
        );
    }
}
