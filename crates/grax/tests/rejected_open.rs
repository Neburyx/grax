mod rejected_open {
    //! A store whose recorded schema version is not this build's, and a database shaped like another
    //! engine's, are rejected by every facade open shape, hand back no database handle, and
    //! leave the path free to be opened again.
    #![forbid(unsafe_code)]

    use grax::{Error, SchedulerConfig, WriteLimits};
    use grax_core::ErrorCode;
    use grax_storage::{
        selected_database_accepts_existing_target_kind, tables::SCHEMA_VERSION,
        CompatibilityMismatch, Database as StorageDatabase, DatabaseTargetKind, DetectedIdentity,
        EngineIdentity, IntendedIdentity, LayoutFinding, RecordedEngine, StorageError,
    };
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

    /// The nine header bytes of a redb file, written out here rather than imported.
    const REDB_HEADER: [u8; 9] = [0x72, 0x65, 0x64, 0x62, 0x1A, 0x0A, 0xA9, 0x0D, 0x0A];

    /// The engine this build selects, read from the intended side of a mismatch the selected
    /// engine builds for itself.
    fn selected_engine() -> EngineIdentity {
        match StorageError::migration_required_for_test(0, SCHEMA_VERSION as u64) {
            StorageError::MigrationRequired { compatibility, .. } => compatibility.intended.engine,
            other => panic!("unexpected error {other:?}"),
        }
    }

    /// What a rejected open of another engine's database must report.
    struct Foreign {
        selected: EngineIdentity,
        kind: DatabaseTargetKind,
        engine: EngineIdentity,
    }

    /// Plant, at `path`, a database shaped like the one the selected engine does not own: a file
    /// when the selected engine opens a directory, a directory when it opens a file.
    fn plant_other_engines_database(path: &std::path::Path) -> Foreign {
        let selected = selected_engine();
        let opens_a_file = selected_database_accepts_existing_target_kind(DatabaseTargetKind::File);
        assert_eq!(
            opens_a_file,
            selected == EngineIdentity::Redb,
            "the selected engine and the target kind it accepts disagree"
        );
        if opens_a_file {
            std::fs::create_dir(path).unwrap();
            std::fs::write(path.join("CURRENT"), b"MANIFEST-000001\n").unwrap();
            Foreign {
                selected,
                kind: DatabaseTargetKind::Directory,
                engine: EngineIdentity::RocksDb,
            }
        } else {
            std::fs::write(path, REDB_HEADER).unwrap();
            Foreign {
                selected,
                kind: DatabaseTargetKind::File,
                engine: EngineIdentity::Redb,
            }
        }
    }

    fn assert_foreign_shape(error: &StorageError, foreign: &Foreign) {
        assert_eq!(error.code(), ErrorCode::MigrationRequired);
        match error {
            StorageError::MigrationRequired {
                found,
                expected,
                compatibility,
            } => {
                assert_eq!((*found, *expected), (0, SCHEMA_VERSION as u64));
                assert_eq!(
                    **compatibility,
                    CompatibilityMismatch {
                        intended: IntendedIdentity {
                            engine: foreign.selected,
                            schema: SCHEMA_VERSION as u64,
                        },
                        detected: DetectedIdentity {
                            target_kind: Some(foreign.kind),
                            engine: RecordedEngine::FromShape(foreign.engine),
                            schema: None,
                            layout: LayoutFinding::NotInspected,
                        },
                    }
                );
            }
            other => panic!("unexpected error {other:?}"),
        }
    }

    fn assert_facade_foreign_shape(error: &Error, foreign: &Foreign) {
        assert_eq!(error.code(), ErrorCode::MigrationRequired);
        match error {
            Error::Storage(storage) => assert_foreign_shape(storage, foreign),
            other => panic!("unexpected error {other:?}"),
        }
    }

    #[test]
    fn another_engines_database_is_rejected_by_every_facade_open_path_and_releases_the_path() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("facade-shaped-open").unwrap(),
        );
        let path = authority.path().unwrap();
        let foreign = plant_other_engines_database(&path);

        // Each open shape, twice: a rejection hands back no handle and leaves no lock behind.
        for _ in 0..2 {
            assert_facade_foreign_shape(&expect_rejected(grax::Database::open(&path)), &foreign);
            assert_facade_foreign_shape(
                &expect_rejected(grax::Database::open_with_limits(
                    &path,
                    WriteLimits::default(),
                )),
                &foreign,
            );
            assert_facade_foreign_shape(
                &expect_rejected(grax::Database::open_with_scheduler_config(
                    &path,
                    SchedulerConfig::default(),
                )),
                &foreign,
            );
        }
        let error = match StorageDatabase::open(&path) {
            Ok(_) => panic!("open must be rejected"),
            Err(error) => error,
        };
        assert_foreign_shape(&error, &foreign);

        // The target still holds exactly what it did.
        match foreign.kind {
            DatabaseTargetKind::Directory => {
                let names: Vec<_> = std::fs::read_dir(&path)
                    .unwrap()
                    .map(|entry| entry.unwrap().file_name())
                    .collect();
                assert_eq!(names, ["CURRENT"]);
            }
            DatabaseTargetKind::File => assert_eq!(std::fs::read(&path).unwrap(), REDB_HEADER),
            DatabaseTargetKind::Other => {
                unreachable!("the planted target is a file or a directory")
            }
        }

        // The test, never Grax, removes the planted target; a real store can then take its place.
        match foreign.kind {
            DatabaseTargetKind::Directory => {
                std::fs::remove_file(path.join("CURRENT")).unwrap();
                std::fs::remove_dir(&path).unwrap();
            }
            DatabaseTargetKind::File => std::fs::remove_file(&path).unwrap(),
            DatabaseTargetKind::Other => {
                unreachable!("the planted target is a file or a directory")
            }
        }
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| StorageDatabase::create(path))
                .unwrap();
        owned.close().unwrap();
    }
}
