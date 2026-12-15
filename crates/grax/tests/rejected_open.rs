mod rejected_open {
    //! A store whose recorded schema version is not this build's is rejected by every facade open
    //! shape, hands back no database handle, and leaves the path free to be opened again.
    #![forbid(unsafe_code)]

    use grax::{Error, SchedulerConfig, WriteLimits};
    use grax_core::ErrorCode;
    use grax_storage::{tables::SCHEMA_VERSION, Database as StorageDatabase, StorageError};
    use grax_testkit::{
        OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget,
    };

    fn assert_migration_required(error: &Error) {
        assert_eq!(error.code(), ErrorCode::MigrationRequired);
        assert!(
            matches!(
                error,
                Error::Storage(StorageError::MigrationRequired { found: 1, expected, .. })
                    if *expected == SCHEMA_VERSION as u64
            ),
            "{error:?}"
        );
    }

    fn expect_rejected(result: Result<grax::Database, Error>) -> Error {
        match result {
            Ok(_) => panic!("open must be rejected"),
            Err(error) => error,
        }
    }

    #[test]
    fn schema_tampered_store_is_rejected_by_every_facade_open_path_and_releases_the_path() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("facade-rejected-open").unwrap(),
        );
        let path = authority.path().unwrap();
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| StorageDatabase::create(path))
                .unwrap();
        owned.handle().tamper_schema_version_for_test(1).unwrap();
        drop(owned);

        // Each open shape, twice: a rejection hands back no handle and leaves no lock behind, so
        // the next attempt reports the same typed error and never a busy path.
        for _ in 0..2 {
            assert_migration_required(&expect_rejected(grax::Database::open(&path)));
            assert_migration_required(&expect_rejected(grax::Database::open_with_limits(
                &path,
                WriteLimits::default(),
            )));
            assert_migration_required(&expect_rejected(
                grax::Database::open_with_scheduler_config(&path, SchedulerConfig::default()),
            ));
        }

        // Nothing retains the path: the storage open reports the same typed error, not a busy path.
        let error = match StorageDatabase::open(&path) {
            Ok(_) => panic!("open must be rejected"),
            Err(error) => error,
        };
        assert_eq!(error.code(), ErrorCode::MigrationRequired);
        assert!(
            matches!(
                error,
                StorageError::MigrationRequired { found: 1, expected, .. }
                    if expected == SCHEMA_VERSION as u64
            ),
            "{error:?}"
        );
        authority.checked_cleanup().unwrap();
    }
}
