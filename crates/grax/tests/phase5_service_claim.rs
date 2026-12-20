mod phase5_service_claim {
    //! Phase 5 Slice 09a gate (facade wiring): the transport-neutral one-active-service claim, governor
    //! identity, and the reservation-backed capacity snapshot, all exercised through the public `grax`
    //! facade surface against real on-disk databases.
    //!
    //! The claim/error/overflow/RAII *unit* proofs live in `grax-core` (`serving.rs`, `resource.rs`,
    //! `error.rs`); the storage capacity accessors' custom-`MemoryConfig` backing lives in the
    //! `grax-storage` memory-config unit area. This file proves the facade *wiring*: one claim per
    //! database shared across clones, a barrier race across `Database` clones, governor pointer identity,
    //! and the `DatabaseCapacity` snapshot.

    use std::sync::{Arc, Barrier};
    use std::thread;

    use grax::{CoreError, Database, DatabaseCapacity, Error, ErrorCode, WriteLimits};
    use grax_testkit::{
        OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget,
    };

    #[test]
    fn cloned_database_shares_one_service_claim_with_monotonic_grants() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("shared-claim").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        let db2 = db.clone();

        assert!(!db.is_serving() && !db2.is_serving());
        assert_eq!(db.service_claim_grants(), 0);
        assert_eq!(db.service_fingerprint(), None);

        // A claim taken on one handle is observed on every clone (one claim per database).
        let guard = db.try_claim_service(11).unwrap();
        assert!(
            db.is_serving() && db2.is_serving(),
            "the claim is shared across clones"
        );
        assert_eq!(db.service_claim_grants(), 1);
        assert_eq!(db2.service_fingerprint(), Some(11));

        // A second claim through the CLONE is refused before allocating anything — concrete shape AND code.
        let err = db2.try_claim_service(22).unwrap_err();
        assert!(
            matches!(err, Error::Core(CoreError::AlreadyServing)),
            "a refused claim is Error::Core(CoreError::AlreadyServing), got {err:?}"
        );
        assert_eq!(err.code(), ErrorCode::AlreadyServing);
        assert_eq!(db.service_claim_grants(), 1, "a refused claim never grants");

        // Deterministic RAII release: dropping the guard lets the clone claim, and grants are monotonic.
        drop(guard);
        assert!(!db2.is_serving());
        let guard2 = db2.try_claim_service(22).unwrap();
        assert_eq!(
            db.service_claim_grants(),
            2,
            "a fresh grant after release is the second grant"
        );
        assert_eq!(db.service_fingerprint(), Some(22));
        drop(guard2);

        drop(db2);
        owned.close().unwrap();
    }

    #[test]
    fn barrier_race_across_database_clones_yields_exactly_one_winner() {
        // A won claim's guard, or a refusal reduced to checkable facts (so `grax::Error`, which need not
        // be `Send`, never crosses the thread boundary — only the `Send` guard and plain data do).
        enum Attempt {
            Won {
                fp: u64,
                guard: grax::ActiveServiceGuard,
            },
            Refused {
                core_already_serving: bool,
                code: ErrorCode,
            },
        }

        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("claim-race").unwrap());
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();

        const N: usize = 16;
        let barrier = Arc::new(Barrier::new(N));
        let mut handles = Vec::new();
        for i in 0..N {
            let db = db.clone();
            let barrier = Arc::clone(&barrier);
            let fp = 5000 + i as u64;
            handles.push(thread::spawn(move || {
                barrier.wait(); // all clones race the claim at once
                match db.try_claim_service(fp) {
                    Ok(guard) => Attempt::Won { fp, guard },
                    Err(e) => Attempt::Refused {
                        core_already_serving: matches!(e, Error::Core(CoreError::AlreadyServing)),
                        code: e.code(),
                    },
                }
            }));
        }

        // Collect ALL attempts first — this retains every winning guard until every attempt has
        // completed, so a winner can never release early and let a loser win sequentially (BINDING #2).
        let attempts: Vec<Attempt> = handles.into_iter().map(|h| h.join().unwrap()).collect();

        let mut winners: Vec<(u64, grax::ActiveServiceGuard)> = Vec::new();
        for a in attempts {
            match a {
                Attempt::Won { fp, guard } => winners.push((fp, guard)),
                Attempt::Refused {
                    core_already_serving,
                    code,
                } => {
                    assert!(
                        core_already_serving,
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

        assert_eq!(
            winners.len(),
            1,
            "exactly one clone wins the idle→active transition"
        );
        let (winner_fp, winner_guard) = winners.pop().unwrap();
        assert_eq!(
            db.service_claim_grants(),
            1,
            "exactly one grant across the whole race"
        );
        assert_eq!(
            db.service_fingerprint(),
            Some(winner_fp),
            "the recorded fingerprint is the winner's"
        );
        assert!(db.is_serving());

        // Drop the winner -> the claim releases (deterministic RAII) -> a fresh claim succeeds.
        drop(winner_guard);
        assert!(!db.is_serving());
        let fresh = db.try_claim_service(9999).unwrap();
        assert_eq!(
            db.service_claim_grants(),
            2,
            "a fresh grant after release is the second grant"
        );
        assert_eq!(db.service_fingerprint(), Some(9999));
        drop(fresh);

        owned.close().unwrap();
    }

    #[test]
    fn governor_identity_is_true_across_clones_and_false_across_databases() {
        let authority1 =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("gov-id-1").unwrap());
        let authority2 =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("gov-id-2").unwrap());
        let owned1 =
            OwnedTemporaryDatabase::create(&authority1, |path| Database::create(path)).unwrap();
        let db = owned1.handle();
        let db_clone = db.clone();
        assert!(
            db.governor().is_same(db_clone.governor()),
            "clones of one database share one governor"
        );

        let owned2 =
            OwnedTemporaryDatabase::create(&authority2, |path| Database::create(path)).unwrap();
        let other = owned2.handle();
        assert!(
            !db.governor().is_same(other.governor()),
            "two independent databases never share a governor"
        );

        drop(db_clone);
        owned1.close().unwrap();
        owned2.close().unwrap();
    }

    #[test]
    fn max_open_read_txns_reads_the_configured_non_default_cap() {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("read-cap").unwrap());
        // A non-default cap (the default is 1024), so this proves the accessor reads the configured value.
        let limits = WriteLimits {
            max_open_read_txns: 37,
            ..WriteLimits::default()
        };
        let owned = OwnedTemporaryDatabase::create(&authority, |path| {
            Database::create_with_limits(path, limits)
        })
        .unwrap();
        let db = owned.handle();
        assert_eq!(db.max_open_read_txns(), 37);
        assert_eq!(
            db.memory_capacity().max_open_read_txns,
            37,
            "the capacity snapshot reflects the same configured cap"
        );

        owned.close().unwrap();
    }

    #[test]
    fn memory_capacity_reports_distinct_reservation_backed_terms() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("mem-capacity").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        let cap: DatabaseCapacity = db.memory_capacity();

        // total_ceiling is the governor ceiling by identity.
        assert_eq!(cap.total_ceiling, db.governor().cap());
        // store_cache and the non-store fixed floors are DISTINCT, non-equal terms (never summed): under
        // the default MemoryConfig the store block cache (256 MiB) dwarfs the 1 MiB dict floor.
        assert_ne!(
            cap.store_cache, cap.fixed_floors,
            "store_cache and fixed_floors must stay distinct terms"
        );
        assert!(cap.store_cache > cap.fixed_floors);
        assert!(
            cap.fixed_floors > 0,
            "there is a real non-store fixed floor"
        );
        // The two floors fit under the ceiling (ADR-070's already-validated half).
        assert!(cap.store_cache + cap.fixed_floors <= cap.total_ceiling);
        assert_eq!(cap.max_open_read_txns, db.max_open_read_txns());
        // The default lane is the default `max_write_bytes`, a distinct term from both floors.
        assert_eq!(
            cap.write_lane as u64,
            WriteLimits::default().max_write_bytes
        );
        assert!(cap.store_cache + cap.fixed_floors + cap.write_lane <= cap.total_ceiling);

        owned.close().unwrap();
    }

    #[test]
    fn memory_capacity_reports_a_non_default_write_lane() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("mem-capacity-lane").unwrap(),
        );
        let limits = WriteLimits {
            max_write_bytes: 12 << 20,
            ..WriteLimits::default()
        };
        let owned = OwnedTemporaryDatabase::create(&authority, |path| {
            Database::create_with_limits(path, limits)
        })
        .unwrap();
        let cap = owned.handle().memory_capacity();
        assert_eq!(
            cap.write_lane,
            12 << 20,
            "the lane reads the configured byte cap"
        );
        assert_ne!(
            cap.write_lane as u64,
            WriteLimits::default().max_write_bytes
        );

        owned.close().unwrap();
    }
}
