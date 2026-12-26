mod phase5_error {
    //! Phase 5 Slice 05e1 gate: the complete transport-neutral `grax_core::ErrorCode` taxonomy, its
    //! static sanitized `public_message()`, and the exhaustive direct `code()` mappings owned by
    //! `grax-core`/`grax-storage` (`ResourceLimit`, `CoreError`, `StorageError`, `OrderKeyError`,
    //! `SchedulerJoinError`).
    //!
    //! Pure construction/mapping only — no database, temp file, thread, timing, callback, or fault hook.

    use grax_core::{
        CoreError, EdgeId, ErrorCode, LabelId, MemoryOwner, NodeId, PropKeyId, ResourceLimit,
    };
    use grax_storage::order_key::OrderKeyError;
    use grax_storage::{
        CommitOutcome, IndexJobId, MaintenanceProgress, SchedulerJoinError, StorageError,
    };

    /// Exhaustively matches all 42 `ErrorCode` variants with no wildcard and returns a unique static
    /// tag — adding a variant breaks this until it is consciously handled.
    fn tag(code: ErrorCode) -> &'static str {
        match code {
            ErrorCode::SyntaxError => "SyntaxError",
            ErrorCode::UnsupportedStatement => "UnsupportedStatement",
            ErrorCode::UnsupportedVersion => "UnsupportedVersion",
            ErrorCode::ResourceLimit => "ResourceLimit",
            ErrorCode::UndefinedVariable => "UndefinedVariable",
            ErrorCode::UnknownFunction => "UnknownFunction",
            ErrorCode::InvalidQuery => "InvalidQuery",
            ErrorCode::UnknownParameter => "UnknownParameter",
            ErrorCode::InvalidArgument => "InvalidArgument",
            ErrorCode::TypeError => "TypeError",
            ErrorCode::DdlRequiresAutoCommit => "DdlRequiresAutoCommit",
            ErrorCode::RequestTooLarge => "RequestTooLarge",
            ErrorCode::WriteTooLarge => "WriteTooLarge",
            ErrorCode::ArithmeticOverflow => "ArithmeticOverflow",
            ErrorCode::CapacityError => "CapacityError",
            ErrorCode::Cancelled => "Cancelled",
            ErrorCode::DeadlineExceeded => "DeadlineExceeded",
            ErrorCode::Busy => "Busy",
            ErrorCode::DatabaseBusy => "DatabaseBusy",
            ErrorCode::SchedulerAlreadyRunning => "SchedulerAlreadyRunning",
            ErrorCode::SchedulerPanicked => "SchedulerPanicked",
            ErrorCode::AlreadyServing => "AlreadyServing",
            ErrorCode::InvalidConfiguration => "InvalidConfiguration",
            ErrorCode::UnsupportedFile => "UnsupportedFile",
            ErrorCode::MigrationRequired => "MigrationRequired",
            ErrorCode::IoError => "IoError",
            ErrorCode::CodecError => "CodecError",
            ErrorCode::Corruption => "Corruption",
            ErrorCode::NodeNotFound => "NodeNotFound",
            ErrorCode::EdgeNotFound => "EdgeNotFound",
            ErrorCode::MissingEndpoint => "MissingEndpoint",
            ErrorCode::NodeHasEdges => "NodeHasEdges",
            ErrorCode::IndexEncodingError => "IndexEncodingError",
            ErrorCode::IndexAlreadyExists => "IndexAlreadyExists",
            ErrorCode::IndexNotFound => "IndexNotFound",
            ErrorCode::IndexJobNotFound => "IndexJobNotFound",
            ErrorCode::InternalError => "InternalError",
            ErrorCode::ResponseBufferOverflow => "ResponseBufferOverflow",
            ErrorCode::SchedulerStopped => "SchedulerStopped",
            ErrorCode::StorageUnavailable => "StorageUnavailable",
            ErrorCode::NotPermitted => "NotPermitted",
            ErrorCode::OutcomeUnknown => "OutcomeUnknown",
        }
    }

    const ALL_CODES: [ErrorCode; 42] = [
        ErrorCode::SyntaxError,
        ErrorCode::UnsupportedStatement,
        ErrorCode::UnsupportedVersion,
        ErrorCode::ResourceLimit,
        ErrorCode::UndefinedVariable,
        ErrorCode::UnknownFunction,
        ErrorCode::InvalidQuery,
        ErrorCode::UnknownParameter,
        ErrorCode::InvalidArgument,
        ErrorCode::TypeError,
        ErrorCode::DdlRequiresAutoCommit,
        ErrorCode::RequestTooLarge,
        ErrorCode::WriteTooLarge,
        ErrorCode::ArithmeticOverflow,
        ErrorCode::CapacityError,
        ErrorCode::Cancelled,
        ErrorCode::DeadlineExceeded,
        ErrorCode::Busy,
        ErrorCode::DatabaseBusy,
        ErrorCode::SchedulerAlreadyRunning,
        ErrorCode::SchedulerPanicked,
        ErrorCode::AlreadyServing,
        ErrorCode::InvalidConfiguration,
        ErrorCode::UnsupportedFile,
        ErrorCode::MigrationRequired,
        ErrorCode::IoError,
        ErrorCode::CodecError,
        ErrorCode::Corruption,
        ErrorCode::NodeNotFound,
        ErrorCode::EdgeNotFound,
        ErrorCode::MissingEndpoint,
        ErrorCode::NodeHasEdges,
        ErrorCode::IndexEncodingError,
        ErrorCode::IndexAlreadyExists,
        ErrorCode::IndexNotFound,
        ErrorCode::IndexJobNotFound,
        ErrorCode::InternalError,
        ErrorCode::ResponseBufferOverflow,
        ErrorCode::SchedulerStopped,
        ErrorCode::StorageUnavailable,
        ErrorCode::NotPermitted,
        ErrorCode::OutcomeUnknown,
    ];

    #[test]
    fn core_and_storage_error_codes_are_exhaustive_and_sanitized() {
        // ---- 1: every variant constructs and passes through the exhaustive helper with a unique tag --
        let mut seen = std::collections::HashSet::new();
        for &code in ALL_CODES.iter() {
            let t = tag(code);
            assert!(
                seen.insert(t),
                "tag `{t}` is not unique across ErrorCode variants"
            );
        }
        assert_eq!(
            seen.len(),
            42,
            "all 42 ErrorCode variants must be exercised"
        );

        // ---- 2: every public_message is non-empty and stable across repeated calls -------------------
        for &code in ALL_CODES.iter() {
            let m1 = code.public_message();
            let m2 = code.public_message();
            assert!(!m1.is_empty(), "{code:?} has an empty public_message");
            assert_eq!(m1, m2, "{code:?} public_message must be stable");
        }

        // ---- 3: ResourceLimit and all three CoreError variants ----------------------------------------
        let rl = ResourceLimit {
            owner: MemoryOwner::Query,
            requested: 100,
            in_use: 50,
            cap: 120,
        };
        assert_eq!(rl.code(), ErrorCode::ResourceLimit);

        assert_eq!(
            CoreError::Resource(rl.clone()).code(),
            ErrorCode::ResourceLimit
        );
        assert_eq!(
            CoreError::ArithmeticOverflow.code(),
            ErrorCode::ArithmeticOverflow
        );
        assert_eq!(CoreError::AlreadyServing.code(), ErrorCode::AlreadyServing);

        // ---- 4: every current StorageError variant, with nonzero ids/counters and real payloads ------
        let secret_io = "SECRET-io-9f3a";
        let secret_codec = "SECRET-codec-7b1c";
        let secret_corrupt = "SECRET-corrupt-2e88";
        let secret_busy = "SECRET-busy-51dd";
        let secret_mem = "SECRET-memcfg-c04f";
        let secret_write = "SECRET-write-a91e";
        let secret_index_enc = "SECRET-indexenc-6fa2";
        let secret_path = std::path::PathBuf::from("/secret/path/db-773a.graxdb");

        let cases: Vec<(StorageError, ErrorCode)> = vec![
            (StorageError::Io(secret_io.to_string()), ErrorCode::IoError),
            (
                StorageError::Codec(secret_codec.to_string()),
                ErrorCode::CodecError,
            ),
            (
                StorageError::Corrupt(secret_corrupt.to_string()),
                ErrorCode::Corruption,
            ),
            (StorageError::UnsupportedFile, ErrorCode::UnsupportedFile),
            (
                StorageError::migration_required_for_test(3, 7),
                ErrorCode::MigrationRequired,
            ),
            (
                StorageError::target_exists_for_test(),
                ErrorCode::InvalidArgument,
            ),
            (
                StorageError::MissingEndpoint(NodeId(42)),
                ErrorCode::MissingEndpoint,
            ),
            (
                StorageError::MissingNode(NodeId(101)),
                ErrorCode::NodeNotFound,
            ),
            (
                StorageError::MissingEdge(EdgeId(202)),
                ErrorCode::EdgeNotFound,
            ),
            (
                StorageError::NodeHasEdges(NodeId(303)),
                ErrorCode::NodeHasEdges,
            ),
            (
                StorageError::CounterOverflow("next_node_id"),
                ErrorCode::CapacityError,
            ),
            (
                StorageError::DatabaseBusy {
                    path: secret_path.clone(),
                },
                ErrorCode::DatabaseBusy,
            ),
            (
                StorageError::Busy {
                    reason: secret_busy.to_string(),
                },
                ErrorCode::Busy,
            ),
            (StorageError::BulkIngestActive, ErrorCode::Busy),
            (StorageError::Cancelled, ErrorCode::Cancelled),
            (StorageError::DeadlineExceeded, ErrorCode::DeadlineExceeded),
            (
                StorageError::SchedulerAlreadyRunning,
                ErrorCode::SchedulerAlreadyRunning,
            ),
            (
                StorageError::MemoryConfigInvalid {
                    reason: secret_mem.to_string(),
                },
                ErrorCode::InvalidConfiguration,
            ),
            (
                StorageError::WriteTooLarge {
                    reason: secret_write.to_string(),
                },
                ErrorCode::WriteTooLarge,
            ),
            (
                StorageError::InvalidArgument { reason: "size" },
                ErrorCode::InvalidArgument,
            ),
            (
                StorageError::IndexEncodingError {
                    label: LabelId(9),
                    prop: PropKeyId(11),
                    node: NodeId(404),
                    reason: secret_index_enc.to_string(),
                },
                ErrorCode::IndexEncodingError,
            ),
            (
                StorageError::IndexAlreadyExists {
                    label: LabelId(9),
                    prop: PropKeyId(11),
                },
                ErrorCode::IndexAlreadyExists,
            ),
            (
                StorageError::IndexNotFound {
                    label: LabelId(13),
                    prop: PropKeyId(17),
                },
                ErrorCode::IndexNotFound,
            ),
            (
                StorageError::IndexJobNotFound {
                    job_id: IndexJobId(19),
                },
                ErrorCode::IndexJobNotFound,
            ),
            (
                StorageError::Resource(ResourceLimit {
                    owner: MemoryOwner::EagerFrontier,
                    requested: 999,
                    in_use: 500,
                    cap: 1000,
                }),
                ErrorCode::ResourceLimit,
            ),
            (StorageError::NoSpace, ErrorCode::IoError),
            (
                StorageError::BackgroundFailure("compaction"),
                ErrorCode::IoError,
            ),
            (StorageError::WriteStopped, ErrorCode::IoError),
            (
                StorageError::CommitSequenceExhausted,
                ErrorCode::CapacityError,
            ),
            (
                StorageError::CommitUnknown {
                    cause: Box::new(StorageError::Io(secret_io.to_string())),
                },
                ErrorCode::OutcomeUnknown,
            ),
        ];

        // A partial completion carries its cause's code, whatever the cause, and its Display keeps
        // the cause while the client-facing text for that code carries none of it.
        let causes = [
            StorageError::Io(secret_io.to_string()),
            StorageError::Corrupt(secret_corrupt.to_string()),
            StorageError::Busy {
                reason: secret_busy.to_string(),
            },
            StorageError::NoSpace,
            StorageError::Resource(ResourceLimit {
                owner: MemoryOwner::JobStaging,
                requested: 8,
                in_use: 1000,
                cap: 1000,
            }),
        ];
        let codes = [
            ErrorCode::IoError,
            ErrorCode::Corruption,
            ErrorCode::Busy,
            ErrorCode::IoError,
            ErrorCode::ResourceLimit,
        ];
        for (cause, expected) in causes.into_iter().zip(codes) {
            let text = cause.to_string();
            let wrapped = StorageError::PartialCompletion {
                done: MaintenanceProgress::Reclaimed(vec![IndexJobId(1), IndexJobId(2)]),
                outcome: CommitOutcome::Unknown,
                cause: Box::new(cause),
            };
            assert_eq!(wrapped.code(), expected, "{wrapped:?}");
            assert_eq!(
                wrapped.to_string(),
                format!(
                    "partial completion: 2 reclaimed generation(s) confirmed, \
                     outcome of the last commit unknown: {text}"
                )
            );
            assert!(!wrapped.code().public_message().contains("SECRET"));
        }
        let definite = StorageError::PartialCompletion {
            done: MaintenanceProgress::Pruned(7),
            outcome: CommitOutcome::Definite,
            cause: Box::new(StorageError::Cancelled),
        };
        assert_eq!(definite.code(), ErrorCode::Cancelled);
        assert_eq!(
            definite.to_string(),
            format!(
                "partial completion: 7 pruned job record(s) confirmed, nothing further applied: {}",
                StorageError::Cancelled
            )
        );

        for (err, expected) in &cases {
            assert_eq!(
                err.code(),
                *expected,
                "StorageError variant {err:?} must map to {expected:?}"
            );
        }

        // ---- 5: both OrderKeyError variants and SchedulerJoinError ------------------------------------
        assert_eq!(
            OrderKeyError::NotIndexable("List").code(),
            ErrorCode::IndexEncodingError
        );
        assert_eq!(
            OrderKeyError::TooLarge {
                encoded_len: 4096,
                max: 2048
            }
            .code(),
            ErrorCode::IndexEncodingError
        );
        assert_eq!(SchedulerJoinError.code(), ErrorCode::SchedulerPanicked);

        // ---- 6: sentinel/path redaction -- raw Display carries the secret, public_message never does --
        let sentinel_cases: Vec<(StorageError, &str)> = vec![
            (StorageError::Io(secret_io.to_string()), secret_io),
            (StorageError::Codec(secret_codec.to_string()), secret_codec),
            (
                StorageError::Corrupt(secret_corrupt.to_string()),
                secret_corrupt,
            ),
            (
                StorageError::Busy {
                    reason: secret_busy.to_string(),
                },
                secret_busy,
            ),
            (
                StorageError::MemoryConfigInvalid {
                    reason: secret_mem.to_string(),
                },
                secret_mem,
            ),
            (
                StorageError::WriteTooLarge {
                    reason: secret_write.to_string(),
                },
                secret_write,
            ),
            (
                StorageError::IndexEncodingError {
                    label: LabelId(9),
                    prop: PropKeyId(11),
                    node: NodeId(404),
                    reason: secret_index_enc.to_string(),
                },
                secret_index_enc,
            ),
        ];
        for (err, secret) in &sentinel_cases {
            let raw = err.to_string();
            assert!(
            raw.contains(secret),
            "raw Display for {err:?} must contain the sentinel (test would have no teeth otherwise)"
        );
            let public = err.code().public_message();
            assert!(
                !public.contains(secret),
                "public_message for {err:?} must not leak the sentinel, got `{public}`"
            );
        }
        // The store-degraded variants carry fixed Grax text only; the operation name is the single
        // payload and is a static label.
        let degraded = [
            (
                StorageError::NoSpace,
                "the storage device has no space left",
            ),
            (
                StorageError::BackgroundFailure("flush"),
                "a storage background flush failed",
            ),
            (
                StorageError::BackgroundFailure("compaction"),
                "a storage background compaction failed",
            ),
            (
                StorageError::WriteStopped,
                "the storage engine is refusing writes because of a background error",
            ),
            (
                StorageError::CommitSequenceExhausted,
                "the commit sequence counter is exhausted; no further commit can succeed",
            ),
        ];
        for (err, text) in &degraded {
            assert_eq!(err.to_string(), *text);
            assert!(
                !err.code().public_message().contains(text),
                "public_message must not repeat the raw text of {err:?}"
            );
        }
        // The fixed-text outcomes the classifier produces carry no engine wording and no path, and
        // each maps to a literal public message.
        let classified = [
            (
                StorageError::Corrupt("engine-reported corruption at commit".to_string()),
                "The database contains invalid or corrupted data.",
            ),
            (
                StorageError::Busy {
                    reason: "write conflict at commit".to_string(),
                },
                "The database is busy; try again later.",
            ),
            (
                StorageError::Busy {
                    reason: "write conflict at commit: not enough history to validate".to_string(),
                },
                "The database is busy; try again later.",
            ),
            (
                StorageError::Io("storage commit failed".to_string()),
                "The storage operation failed.",
            ),
            (StorageError::NoSpace, "The storage operation failed."),
            (StorageError::WriteStopped, "The storage operation failed."),
            (
                StorageError::BackgroundFailure("compaction"),
                "The storage operation failed.",
            ),
        ];
        for (err, public) in &classified {
            assert_eq!(err.code().public_message(), *public, "{err:?}");
            let shown = format!("{err} {err:?}");
            for engine_marker in ["IO error", "Corruption:", "Resource busy", "Operation", "/"] {
                assert!(
                    !shown.contains(engine_marker),
                    "{err:?} must carry no engine text, found `{engine_marker}`"
                );
            }
        }
        // DatabaseBusy carries a secret path, not a string reason.
        let db_busy = StorageError::DatabaseBusy {
            path: secret_path.clone(),
        };
        let raw_path_display = db_busy.to_string();
        assert!(
            raw_path_display.contains(secret_path.to_str().unwrap()),
            "raw Display for DatabaseBusy must contain the secret path"
        );
        let public_path = db_busy.code().public_message();
        assert!(
            !public_path.contains(secret_path.to_str().unwrap()),
            "public_message for DatabaseBusy must not leak the secret path, got `{public_path}`"
        );

        // ---- 7: semantically distinct pairs remain distinct -------------------------------------------
        assert_ne!(ErrorCode::ResourceLimit, ErrorCode::WriteTooLarge);
        assert_ne!(ErrorCode::Busy, ErrorCode::DatabaseBusy);
        assert_ne!(ErrorCode::IoError, ErrorCode::Corruption);
        assert_ne!(ErrorCode::IndexNotFound, ErrorCode::IndexJobNotFound);
        assert_ne!(ErrorCode::ArithmeticOverflow, ErrorCode::CapacityError);
    }
}
