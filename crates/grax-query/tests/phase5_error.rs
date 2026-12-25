mod phase5_error {
    //! Phase 5 Slice 05e2c2 gate: the combined cross-layer proof that the same five semantically
    //! distinct `StorageError` cases retain their typed payloads, stable codes, standard source
    //! chains, and redaction boundary through every accepted topology/index/traversal wrapper route:
    //!
    //! ```text
    //! StorageError -> TopologyError::Storage
    //! StorageError -> IndexError::Storage
    //! StorageError -> TraverseError::Storage
    //! StorageError -> TopologyError::Storage -> TraverseError::Topology
    //! ```
    //!
    //! `grax-query` hosts this test only because its manifest already directly depends on
    //! `grax-core`/`grax-storage`/`grax-topology`/`grax-index`/`grax-traverse` — this file adds no
    //! query-layer coverage and changes no production code. The three owner-focused proofs
    //! (`grax-topology`/`grax-index`/`grax-traverse`'s own `tests/phase5_error.rs`) remain the
    //! exhaustive per-type gates; this file adds cross-layer coverage, it does not replace them.
    //!
    //! This file also accumulates the small query-owner mapping proofs, one per query-owner error
    //! type, starting with the `LexError` gate below.
    //!
    //! Pure construction and classification only — no database, temp file, thread, timing, callback,
    //! environment switch, or fault hook.

    use std::collections::{HashMap, HashSet};
    use std::error::Error;

    use grax_core::{ErrorCode, LabelId, MemoryOwner, NodeId, PropKeyId, ResourceLimit, Value};
    use grax_index::IndexError;
    use grax_query::{
        lex, parse_statement, BindError, DispatchError, ExecError, LexError, ParseError,
        PrepareError, Span, TokenKind,
    };
    use grax_storage::StorageError;
    use grax_topology::TopologyError;
    use grax_traverse::TraverseError;

    /// The five canonical `StorageError` semantics exercised through every wrapper route. `Copy`, and
    /// every helper below matches all five explicitly with no wildcard.
    #[derive(Clone, Copy, Debug)]
    enum Case {
        Busy,
        Cancelled,
        IndexAlreadyExists,
        Corrupt,
        Resource,
    }

    /// Each case's literal expected `ErrorCode` — **not** derived from `StorageError::code()`, so the
    /// per-route mapping assertions below are not tautological.
    fn expected_code(case: Case) -> ErrorCode {
        match case {
            Case::Busy => ErrorCode::Busy,
            Case::Cancelled => ErrorCode::Cancelled,
            Case::IndexAlreadyExists => ErrorCode::IndexAlreadyExists,
            Case::Corrupt => ErrorCode::Corruption,
            Case::Resource => ErrorCode::ResourceLimit,
        }
    }

    // Nonzero, unequal ids/accounting reused across routes for `IndexAlreadyExists`/`Resource`. Every
    // route still constructs its own fresh `StorageError` value from these (never a cloned/reused
    // error instance) — only the two secret-bearing cases need route-*distinct* payload text.
    const IAE_LABEL: LabelId = LabelId(9);
    const IAE_PROP: PropKeyId = PropKeyId(11);
    const RES_OWNER: MemoryOwner = MemoryOwner::Query;
    const RES_REQUESTED: usize = 4096;
    const RES_IN_USE: usize = 2048;
    const RES_CAP: usize = 8192;

    // Eight distinct sentinels: one Busy + one Corrupt secret per of the four routes, so a route can
    // never be inadvertently checked against another route's payload.
    const BUSY_SECRET_TOPOLOGY: &str = "SECRET-05e2c2-busy-topology-4f1a";
    const CORRUPT_SECRET_TOPOLOGY: &str = "SECRET-05e2c2-corrupt-topology-9b3e";
    const BUSY_SECRET_INDEX: &str = "SECRET-05e2c2-busy-index-2d77";
    const CORRUPT_SECRET_INDEX: &str = "SECRET-05e2c2-corrupt-index-e615";
    const BUSY_SECRET_TRAVERSE: &str = "SECRET-05e2c2-busy-traverse-8a02";
    const CORRUPT_SECRET_TRAVERSE: &str = "SECRET-05e2c2-corrupt-traverse-c94f";
    const BUSY_SECRET_TRAVERSE_VIA_TOPOLOGY: &str = "SECRET-05e2c2-busy-traverse-via-topology-51bd";
    const CORRUPT_SECRET_TRAVERSE_VIA_TOPOLOGY: &str =
        "SECRET-05e2c2-corrupt-traverse-via-topology-7ac3";

    /// Construct one fresh `StorageError` for `case`. `busy_secret`/`corrupt_secret` supply the
    /// route-specific payload text for the two secret-bearing cases; the other three cases ignore
    /// whichever they don't need. Exhaustive, no wildcard.
    fn make_storage_error(case: Case, busy_secret: &str, corrupt_secret: &str) -> StorageError {
        match case {
            Case::Busy => StorageError::Busy {
                reason: busy_secret.to_string(),
            },
            Case::Cancelled => StorageError::Cancelled,
            Case::IndexAlreadyExists => StorageError::IndexAlreadyExists {
                label: IAE_LABEL,
                prop: IAE_PROP,
            },
            Case::Corrupt => StorageError::Corrupt(corrupt_secret.to_string()),
            Case::Resource => StorageError::Resource(ResourceLimit {
                owner: RES_OWNER,
                requested: RES_REQUESTED,
                in_use: RES_IN_USE,
                cap: RES_CAP,
            }),
        }
    }

    /// Verify a recovered `&StorageError` matches `case`'s exact discriminant and payload/accounting
    /// (classifying only by concrete discriminants, never by `Display`). For the `Resource` case, the
    /// concrete `ResourceLimit`'s fields are reached and verified directly through the
    /// `StorageError::Resource(rl)` destructure below, not through a further `Error::source()` hop:
    /// `#[error(transparent)]` makes `StorageError::Resource`'s own `source()` forward straight through
    /// to `ResourceLimit`'s *own* `source()` (empirically confirmed `None`, since `ResourceLimit` is a
    /// leaf error with no `#[source]`/`#[from]` field of its own) rather than exposing `Some(&rl)` as an
    /// additional hop — so `StorageError` is not uniformly terminal in its *fields*, but this specific
    /// transparent-leaf pairing has no further standard-source hop to downcast through.
    fn assert_storage_matches(
        storage: &StorageError,
        case: Case,
        busy_secret: &str,
        corrupt_secret: &str,
        context: &str,
    ) {
        match case {
            Case::Busy => match storage {
                StorageError::Busy { reason } => {
                    assert_eq!(reason, busy_secret, "{context}: Busy reason mismatch");
                }
                other => panic!("{context}: expected StorageError::Busy, got {other:?}"),
            },
            Case::Cancelled => {
                assert!(
                    matches!(storage, StorageError::Cancelled),
                    "{context}: expected StorageError::Cancelled, got {storage:?}"
                );
            }
            Case::IndexAlreadyExists => match storage {
                StorageError::IndexAlreadyExists { label, prop } => {
                    assert_eq!(*label, IAE_LABEL, "{context}: label mismatch");
                    assert_eq!(*prop, IAE_PROP, "{context}: prop mismatch");
                }
                other => {
                    panic!("{context}: expected StorageError::IndexAlreadyExists, got {other:?}")
                }
            },
            Case::Corrupt => match storage {
                StorageError::Corrupt(payload) => {
                    assert_eq!(
                        payload, corrupt_secret,
                        "{context}: Corrupt payload mismatch"
                    );
                }
                other => panic!("{context}: expected StorageError::Corrupt, got {other:?}"),
            },
            Case::Resource => match storage {
                StorageError::Resource(rl) => {
                    assert_eq!(rl.owner, RES_OWNER, "{context}: Resource owner mismatch");
                    assert_eq!(
                        rl.requested, RES_REQUESTED,
                        "{context}: Resource requested mismatch"
                    );
                    assert_eq!(rl.in_use, RES_IN_USE, "{context}: Resource in_use mismatch");
                    assert_eq!(rl.cap, RES_CAP, "{context}: Resource cap mismatch");
                }
                other => panic!("{context}: expected StorageError::Resource, got {other:?}"),
            },
        }
    }

    /// Redaction with positive teeth: `raw` (the outer error's `Display`) must contain `secret`, then
    /// `public` (its code's `public_message()`) must not.
    fn assert_redacted(raw: &str, public: &str, secret: &str, context: &str) {
        assert!(
            raw.contains(secret),
            "{context}: raw Display must contain the secret (else this test has no teeth)"
        );
        assert!(
            !public.contains(secret),
            "{context}: public_message() must not leak the secret, got `{public}`"
        );
    }

    /// One-hop source-chain proof (routes: Topology, Index, direct Traverse): downcast `err`'s standard
    /// source directly to `&StorageError` and verify it against `case`.
    fn verify_one_hop_storage_source(
        err: &impl std::error::Error,
        case: Case,
        busy_secret: &str,
        corrupt_secret: &str,
        context: &str,
    ) {
        let source =
            Error::source(err).unwrap_or_else(|| panic!("{context}: expected a standard source"));
        let storage = source
            .downcast_ref::<StorageError>()
            .unwrap_or_else(|| panic!("{context}: source must downcast to StorageError"));
        assert_storage_matches(storage, case, busy_secret, corrupt_secret, context);
    }

    /// Two-hop source-chain proof (route: Traverse-via-Topology): downcast `err`'s standard source to
    /// `&TopologyError`, then *that* error's own standard source to `&StorageError`. Both downcasts are
    /// asserted explicitly, not merely inferred from `code()`.
    fn verify_two_hop_traverse_topology_storage_source(
        err: &TraverseError,
        case: Case,
        busy_secret: &str,
        corrupt_secret: &str,
        context: &str,
    ) {
        let topo_source = Error::source(err)
            .unwrap_or_else(|| panic!("{context}: expected a TopologyError source"));
        let topo = topo_source
            .downcast_ref::<TopologyError>()
            .unwrap_or_else(|| panic!("{context}: source must downcast to TopologyError"));
        let storage_source = Error::source(topo).unwrap_or_else(|| {
            panic!("{context}: TopologyError::Storage must itself report a StorageError source")
        });
        let storage = storage_source
            .downcast_ref::<StorageError>()
            .unwrap_or_else(|| {
                panic!("{context}: TopologyError's source must downcast to StorageError")
            });
        assert_storage_matches(storage, case, busy_secret, corrupt_secret, context);
    }

    #[test]
    fn structured_causes_survive_topology_index_and_traverse() {
        // ---- Route 1: StorageError -> TopologyError::Storage -----------------------------------------
        {
            let busy: TopologyError =
                make_storage_error(Case::Busy, BUSY_SECRET_TOPOLOGY, CORRUPT_SECRET_TOPOLOGY)
                    .into();
            let cancelled: TopologyError = make_storage_error(
                Case::Cancelled,
                BUSY_SECRET_TOPOLOGY,
                CORRUPT_SECRET_TOPOLOGY,
            )
            .into();
            let index_exists: TopologyError = make_storage_error(
                Case::IndexAlreadyExists,
                BUSY_SECRET_TOPOLOGY,
                CORRUPT_SECRET_TOPOLOGY,
            )
            .into();
            let corrupt: TopologyError =
                make_storage_error(Case::Corrupt, BUSY_SECRET_TOPOLOGY, CORRUPT_SECRET_TOPOLOGY)
                    .into();
            let resource: TopologyError = make_storage_error(
                Case::Resource,
                BUSY_SECRET_TOPOLOGY,
                CORRUPT_SECRET_TOPOLOGY,
            )
            .into();

            let cells: [(Case, &TopologyError); 5] = [
                (Case::Busy, &busy),
                (Case::Cancelled, &cancelled),
                (Case::IndexAlreadyExists, &index_exists),
                (Case::Corrupt, &corrupt),
                (Case::Resource, &resource),
            ];

            for (case, outer) in cells {
                assert_eq!(
                    outer.code(),
                    expected_code(case),
                    "route=Topology case={case:?}: code mismatch"
                );
            }

            let codes: HashSet<ErrorCode> = cells.iter().map(|(_, o)| o.code()).collect();
            assert_eq!(
                codes.len(),
                5,
                "route=Topology: all five canonical codes must be pairwise distinct"
            );

            for (case, outer) in cells {
                let context = format!("route=Topology case={case:?}");
                match case {
                    Case::Busy => assert_redacted(
                        &outer.to_string(),
                        outer.code().public_message(),
                        BUSY_SECRET_TOPOLOGY,
                        &context,
                    ),
                    Case::Corrupt => assert_redacted(
                        &outer.to_string(),
                        outer.code().public_message(),
                        CORRUPT_SECRET_TOPOLOGY,
                        &context,
                    ),
                    Case::Cancelled | Case::IndexAlreadyExists | Case::Resource => {}
                }
                verify_one_hop_storage_source(
                    outer,
                    case,
                    BUSY_SECRET_TOPOLOGY,
                    CORRUPT_SECRET_TOPOLOGY,
                    &context,
                );
            }

            // Structural anti-stringification proof: a real nested pattern through the outer wrapper.
            // Fails to compile if TopologyError::Storage regresses to a plain String.
            match &index_exists {
            TopologyError::Storage(StorageError::IndexAlreadyExists { label, prop }) => {
                assert_eq!(*label, IAE_LABEL);
                assert_eq!(*prop, IAE_PROP);
            }
            other => panic!(
                "route=Topology: expected TopologyError::Storage(StorageError::IndexAlreadyExists), \
                 got {other:?}"
            ),
        }
        }

        // ---- Route 2: StorageError -> IndexError::Storage --------------------------------------------
        {
            let busy: IndexError =
                make_storage_error(Case::Busy, BUSY_SECRET_INDEX, CORRUPT_SECRET_INDEX).into();
            let cancelled: IndexError =
                make_storage_error(Case::Cancelled, BUSY_SECRET_INDEX, CORRUPT_SECRET_INDEX).into();
            let index_exists: IndexError = make_storage_error(
                Case::IndexAlreadyExists,
                BUSY_SECRET_INDEX,
                CORRUPT_SECRET_INDEX,
            )
            .into();
            let corrupt: IndexError =
                make_storage_error(Case::Corrupt, BUSY_SECRET_INDEX, CORRUPT_SECRET_INDEX).into();
            let resource: IndexError =
                make_storage_error(Case::Resource, BUSY_SECRET_INDEX, CORRUPT_SECRET_INDEX).into();

            let cells: [(Case, &IndexError); 5] = [
                (Case::Busy, &busy),
                (Case::Cancelled, &cancelled),
                (Case::IndexAlreadyExists, &index_exists),
                (Case::Corrupt, &corrupt),
                (Case::Resource, &resource),
            ];

            for (case, outer) in cells {
                assert_eq!(
                    outer.code(),
                    expected_code(case),
                    "route=Index case={case:?}: code mismatch"
                );
            }

            let codes: HashSet<ErrorCode> = cells.iter().map(|(_, o)| o.code()).collect();
            assert_eq!(
                codes.len(),
                5,
                "route=Index: all five canonical codes must be pairwise distinct"
            );

            for (case, outer) in cells {
                let context = format!("route=Index case={case:?}");
                match case {
                    Case::Busy => assert_redacted(
                        &outer.to_string(),
                        outer.code().public_message(),
                        BUSY_SECRET_INDEX,
                        &context,
                    ),
                    Case::Corrupt => assert_redacted(
                        &outer.to_string(),
                        outer.code().public_message(),
                        CORRUPT_SECRET_INDEX,
                        &context,
                    ),
                    Case::Cancelled | Case::IndexAlreadyExists | Case::Resource => {}
                }
                verify_one_hop_storage_source(
                    outer,
                    case,
                    BUSY_SECRET_INDEX,
                    CORRUPT_SECRET_INDEX,
                    &context,
                );
            }

            match &index_exists {
                IndexError::Storage(StorageError::IndexAlreadyExists { label, prop }) => {
                    assert_eq!(*label, IAE_LABEL);
                    assert_eq!(*prop, IAE_PROP);
                }
                other => panic!(
                "route=Index: expected IndexError::Storage(StorageError::IndexAlreadyExists), got \
                 {other:?}"
            ),
            }
        }

        // ---- Route 3: StorageError -> TraverseError::Storage ------------------------------------------
        {
            let busy: TraverseError =
                make_storage_error(Case::Busy, BUSY_SECRET_TRAVERSE, CORRUPT_SECRET_TRAVERSE)
                    .into();
            let cancelled: TraverseError = make_storage_error(
                Case::Cancelled,
                BUSY_SECRET_TRAVERSE,
                CORRUPT_SECRET_TRAVERSE,
            )
            .into();
            let index_exists: TraverseError = make_storage_error(
                Case::IndexAlreadyExists,
                BUSY_SECRET_TRAVERSE,
                CORRUPT_SECRET_TRAVERSE,
            )
            .into();
            let corrupt: TraverseError =
                make_storage_error(Case::Corrupt, BUSY_SECRET_TRAVERSE, CORRUPT_SECRET_TRAVERSE)
                    .into();
            let resource: TraverseError = make_storage_error(
                Case::Resource,
                BUSY_SECRET_TRAVERSE,
                CORRUPT_SECRET_TRAVERSE,
            )
            .into();

            let cells: [(Case, &TraverseError); 5] = [
                (Case::Busy, &busy),
                (Case::Cancelled, &cancelled),
                (Case::IndexAlreadyExists, &index_exists),
                (Case::Corrupt, &corrupt),
                (Case::Resource, &resource),
            ];

            for (case, outer) in cells {
                assert_eq!(
                    outer.code(),
                    expected_code(case),
                    "route=TraverseDirect case={case:?}: code mismatch"
                );
            }

            let codes: HashSet<ErrorCode> = cells.iter().map(|(_, o)| o.code()).collect();
            assert_eq!(
                codes.len(),
                5,
                "route=TraverseDirect: all five canonical codes must be pairwise distinct"
            );

            for (case, outer) in cells {
                let context = format!("route=TraverseDirect case={case:?}");
                match case {
                    Case::Busy => assert_redacted(
                        &outer.to_string(),
                        outer.code().public_message(),
                        BUSY_SECRET_TRAVERSE,
                        &context,
                    ),
                    Case::Corrupt => assert_redacted(
                        &outer.to_string(),
                        outer.code().public_message(),
                        CORRUPT_SECRET_TRAVERSE,
                        &context,
                    ),
                    Case::Cancelled | Case::IndexAlreadyExists | Case::Resource => {}
                }
                verify_one_hop_storage_source(
                    outer,
                    case,
                    BUSY_SECRET_TRAVERSE,
                    CORRUPT_SECRET_TRAVERSE,
                    &context,
                );
            }

            match &index_exists {
                TraverseError::Storage(StorageError::IndexAlreadyExists { label, prop }) => {
                    assert_eq!(*label, IAE_LABEL);
                    assert_eq!(*prop, IAE_PROP);
                }
                other => panic!(
                    "route=TraverseDirect: expected TraverseError::Storage(StorageError::\
                 IndexAlreadyExists), got {other:?}"
                ),
            }
        }

        // ---- Route 4: StorageError -> TopologyError::Storage -> TraverseError::Topology ---------------
        {
            let mk = |case: Case| -> TraverseError {
                let topo: TopologyError = make_storage_error(
                    case,
                    BUSY_SECRET_TRAVERSE_VIA_TOPOLOGY,
                    CORRUPT_SECRET_TRAVERSE_VIA_TOPOLOGY,
                )
                .into();
                topo.into()
            };

            let busy = mk(Case::Busy);
            let cancelled = mk(Case::Cancelled);
            let index_exists = mk(Case::IndexAlreadyExists);
            let corrupt = mk(Case::Corrupt);
            let resource = mk(Case::Resource);

            let cells: [(Case, &TraverseError); 5] = [
                (Case::Busy, &busy),
                (Case::Cancelled, &cancelled),
                (Case::IndexAlreadyExists, &index_exists),
                (Case::Corrupt, &corrupt),
                (Case::Resource, &resource),
            ];

            for (case, outer) in cells {
                assert_eq!(
                    outer.code(),
                    expected_code(case),
                    "route=TraverseViaTopology case={case:?}: code mismatch"
                );
            }

            let codes: HashSet<ErrorCode> = cells.iter().map(|(_, o)| o.code()).collect();
            assert_eq!(
                codes.len(),
                5,
                "route=TraverseViaTopology: all five canonical codes must be pairwise distinct"
            );

            for (case, outer) in cells {
                let context = format!("route=TraverseViaTopology case={case:?}");
                match case {
                    Case::Busy => assert_redacted(
                        &outer.to_string(),
                        outer.code().public_message(),
                        BUSY_SECRET_TRAVERSE_VIA_TOPOLOGY,
                        &context,
                    ),
                    Case::Corrupt => assert_redacted(
                        &outer.to_string(),
                        outer.code().public_message(),
                        CORRUPT_SECRET_TRAVERSE_VIA_TOPOLOGY,
                        &context,
                    ),
                    Case::Cancelled | Case::IndexAlreadyExists | Case::Resource => {}
                }
                verify_two_hop_traverse_topology_storage_source(
                    outer,
                    case,
                    BUSY_SECRET_TRAVERSE_VIA_TOPOLOGY,
                    CORRUPT_SECRET_TRAVERSE_VIA_TOPOLOGY,
                    &context,
                );
            }

            // Two-level structural anti-stringification proof: fails to compile if either
            // TraverseError::Topology or the nested TopologyError::Storage regresses to a String.
            match &index_exists {
                TraverseError::Topology(TopologyError::Storage(
                    StorageError::IndexAlreadyExists { label, prop },
                )) => {
                    assert_eq!(*label, IAE_LABEL);
                    assert_eq!(*prop, IAE_PROP);
                }
                other => panic!(
                    "route=TraverseViaTopology: expected TraverseError::Topology(TopologyError::\
                 Storage(StorageError::IndexAlreadyExists)), got {other:?}"
                ),
            }
        }
    }

    /// Independent, no-wildcard classification of every `LexError` variant, used only to cross-check
    /// `LexError::code()` against a second exhaustive match written directly in the test.
    fn lex_code_via_explicit_match(err: &LexError) -> ErrorCode {
        match err {
            LexError::UnexpectedChar { .. } => ErrorCode::SyntaxError,
            LexError::UnterminatedString { .. } => ErrorCode::SyntaxError,
            LexError::InvalidEscape { .. } => ErrorCode::SyntaxError,
            LexError::InvalidNumber { .. } => ErrorCode::SyntaxError,
            LexError::UnterminatedParam { .. } => ErrorCode::SyntaxError,
        }
    }

    const LEX_UC_CHAR: char = 'Ω';
    const LEX_UC_SPAN: Span = Span::new(101, 103);
    const LEX_US_SPAN: Span = Span::new(211, 219);
    const LEX_IE_CHAR: char = 'Ж';
    const LEX_IE_SPAN: Span = Span::new(317, 321);
    const LEX_IN_SPAN: Span = Span::new(423, 429);
    const LEX_IN_SECRET: &str = "SECRET-05e3a-invalid-number-7c1d";
    const LEX_UP_SPAN: Span = Span::new(531, 532);

    /// Phase 5 Slice 05e3a gate: `LexError` is the first query-owned exhaustive stable-code mapping.
    /// All five variants are failures to tokenize a valid statement and deliberately collapse to the
    /// same `ErrorCode::SyntaxError`; raw diagnostics keep their payload while `public_message()`
    /// stays static and sanitized.
    #[test]
    fn lex_error_codes_are_exhaustive_and_sanitized() {
        let unexpected_char = LexError::UnexpectedChar {
            ch: LEX_UC_CHAR,
            span: LEX_UC_SPAN,
        };
        let unterminated_string = LexError::UnterminatedString { span: LEX_US_SPAN };
        let invalid_escape = LexError::InvalidEscape {
            ch: LEX_IE_CHAR,
            span: LEX_IE_SPAN,
        };
        let invalid_number = LexError::InvalidNumber {
            span: LEX_IN_SPAN,
            reason: LEX_IN_SECRET.to_string(),
        };
        let unterminated_param = LexError::UnterminatedParam { span: LEX_UP_SPAN };

        let cases: [(&str, &LexError, String); 5] = [
            ("UnexpectedChar", &unexpected_char, LEX_UC_CHAR.to_string()),
            (
                "UnterminatedString",
                &unterminated_string,
                LEX_US_SPAN.to_string(),
            ),
            ("InvalidEscape", &invalid_escape, LEX_IE_CHAR.to_string()),
            ("InvalidNumber", &invalid_number, LEX_IN_SECRET.to_string()),
            (
                "UnterminatedParam",
                &unterminated_param,
                LEX_UP_SPAN.to_string(),
            ),
        ];

        let mut codes = HashSet::new();
        for (name, err, marker) in &cases {
            let context = format!("case={name}");

            let via_method = err.code();
            let via_match = lex_code_via_explicit_match(err);
            assert_eq!(
                via_method,
                ErrorCode::SyntaxError,
                "{context}: LexError::code() must be SyntaxError"
            );
            assert_eq!(
                via_match,
                ErrorCode::SyntaxError,
                "{context}: independent explicit match must also be SyntaxError"
            );
            codes.insert(via_method);

            let raw = err.to_string();
            let public = via_method.public_message();
            assert!(
                raw.contains(marker.as_str()),
                "{context}: raw Display must contain its payload marker (else this test has no \
             teeth), got `{raw}`"
            );
            assert!(
                !public.contains(marker.as_str()),
                "{context}: public_message() must not leak the payload marker, got `{public}`"
            );

            assert!(
                Error::source(*err).is_none(),
                "{context}: LexError leaf variant must report no standard source"
            );
        }

        assert_eq!(
            codes,
            HashSet::from([ErrorCode::SyntaxError]),
            "all five distinct LexError variants must deliberately collapse to the single literal \
         SyntaxError code"
        );

        // InvalidNumber gets especially strong positive teeth: the raw display must carry the secret
        // reason verbatim, while the static public message excludes it.
        assert!(
        invalid_number.to_string().contains(LEX_IN_SECRET),
        "InvalidNumber: raw Display must contain the secret reason (else this test has no teeth)"
    );
        assert!(
            !invalid_number
                .code()
                .public_message()
                .contains(LEX_IN_SECRET),
            "InvalidNumber: public_message() must not leak the secret reason"
        );

        // A real production lexing failure, not a directly constructed error: '#' is not consumed by
        // any lexer branch (no comment syntax), so it always falls through to `UnexpectedChar`.
        let source = "MATCH (a) RETURN a #";
        let hash_offset = source.find('#').expect("fixture must contain '#'");
        match lex(source) {
            Err(err @ LexError::UnexpectedChar { ch, span }) => {
                assert_eq!(ch, '#', "real lexer failure: unexpected char must be '#'");
                assert_eq!(
                    span,
                    Span::new(hash_offset, hash_offset + 1),
                    "real lexer failure: span must exactly bracket '#'"
                );

                let code = err.code();
                assert_eq!(
                    code,
                    ErrorCode::SyntaxError,
                    "real lexer failure must classify as SyntaxError"
                );

                let raw = err.to_string();
                let public = code.public_message();
                assert!(
                    raw.contains('#'),
                    "real lexer failure: raw Display must contain the offending character, got \
                 `{raw}`"
                );
                assert!(
                !public.contains('#'),
                "real lexer failure: public_message() must not leak the offending character, got \
                 `{public}`"
            );
            }
            other => {
                panic!("expected a real LexError::UnexpectedChar from `{source}`, got {other:?}")
            }
        }
    }

    /// Independent, no-wildcard variant tagging of every `ParseError` variant — a test-only
    /// discriminant, never a duplicate of the production `ErrorCode` mapping.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum ParseVariantTag {
        UnexpectedToken,
        NestingTooDeep,
        UnsupportedClause,
        ReadAfterWrite,
        Lex,
    }

    fn parse_error_variant_tag(err: &ParseError) -> ParseVariantTag {
        match err {
            ParseError::UnexpectedToken { .. } => ParseVariantTag::UnexpectedToken,
            ParseError::NestingTooDeep { .. } => ParseVariantTag::NestingTooDeep,
            ParseError::UnsupportedClause { .. } => ParseVariantTag::UnsupportedClause,
            ParseError::ReadAfterWrite { .. } => ParseVariantTag::ReadAfterWrite,
            ParseError::Lex(_) => ParseVariantTag::Lex,
        }
    }

    const PARSE_UT_EXPECTED: &str = "SECRET-05e3b-unexpected-token-expected-6a1f";
    const PARSE_UT_FOUND: &str = "secret-05e3b-unexpected-token-found-c02e";
    const PARSE_UT_SPAN: Span = Span::new(701, 707);

    const PARSE_NTD_SPAN: Span = Span::new(711, 719);
    const PARSE_NTD_LIMIT: usize = 77;

    const PARSE_UC_KEYWORD: &str = "UNWIND";
    const PARSE_UC_SPAN: Span = Span::new(721, 727);

    const PARSE_RAW_SPAN: Span = Span::new(731, 736);

    const PARSE_LEX_SECRET: &str = "SECRET-05e3b-invalid-number-via-lex-9d3c";
    const PARSE_LEX_SPAN: Span = Span::new(741, 748);

    /// Phase 5 Slice 05e3b gate: `ParseError` is the second query-owned exhaustive stable-code
    /// mapping. `UnexpectedToken`/`ReadAfterWrite` collapse to `SyntaxError` (invalid grammar/grammar
    /// position), `NestingTooDeep` is a statement past a size bound (`RequestTooLarge`), `UnsupportedClause`
    /// names a deliberately unsupported v1 feature (`UnsupportedStatement`), and `Lex` delegates
    /// structurally to the already-accepted `LexError::code()`.
    #[test]
    fn parse_error_codes_are_exhaustive_and_delegate_lex() {
        let unexpected_token = ParseError::UnexpectedToken {
            expected: PARSE_UT_EXPECTED.to_string(),
            found: TokenKind::Ident(PARSE_UT_FOUND.to_string()),
            span: PARSE_UT_SPAN,
        };
        let nesting_too_deep = ParseError::NestingTooDeep {
            span: PARSE_NTD_SPAN,
            limit: PARSE_NTD_LIMIT,
            bound: "query parts",
        };
        let unsupported_clause = ParseError::UnsupportedClause {
            keyword: PARSE_UC_KEYWORD,
            span: PARSE_UC_SPAN,
        };
        let read_after_write = ParseError::ReadAfterWrite {
            span: PARSE_RAW_SPAN,
        };
        let lex_delegate: ParseError = LexError::InvalidNumber {
            span: PARSE_LEX_SPAN,
            reason: PARSE_LEX_SECRET.to_string(),
        }
        .into();

        // Requirement 5/9: structural nested-Lex proof through the real `From<LexError>`
        // conversion — span and secret reason survive unchanged; never identified by parsing
        // `Display`/`Debug`. This also fails to compile if `ParseError::Lex` regresses to a `String`.
        let nested_lex_code = match &lex_delegate {
            ParseError::Lex(inner @ LexError::InvalidNumber { span, reason }) => {
                assert_eq!(
                    *span, PARSE_LEX_SPAN,
                    "Lex: span must survive the From<LexError> conversion"
                );
                assert_eq!(
                    reason, PARSE_LEX_SECRET,
                    "Lex: secret reason must survive the From<LexError> conversion"
                );
                inner.code()
            }
            other => panic!("expected ParseError::Lex(LexError::InvalidNumber), got {other:?}"),
        };

        // Requirement 6: delegation has teeth — the nested lex source's own literal code and the
        // outer parser error's literal code are identical, reached only through `source.code()`.
        assert_eq!(
            nested_lex_code,
            ErrorCode::SyntaxError,
            "nested LexError::code() must be the literal SyntaxError"
        );
        assert_eq!(
            lex_delegate.code(),
            ErrorCode::SyntaxError,
            "ParseError::Lex must delegate to the identical literal SyntaxError"
        );

        let cases: [(&str, &ParseError, ParseVariantTag, ErrorCode, Vec<String>); 5] = [
            (
                "UnexpectedToken",
                &unexpected_token,
                ParseVariantTag::UnexpectedToken,
                ErrorCode::SyntaxError,
                vec![PARSE_UT_EXPECTED.to_string(), PARSE_UT_FOUND.to_string()],
            ),
            (
                "NestingTooDeep",
                &nesting_too_deep,
                ParseVariantTag::NestingTooDeep,
                ErrorCode::RequestTooLarge,
                vec![PARSE_NTD_SPAN.to_string(), PARSE_NTD_LIMIT.to_string()],
            ),
            (
                "UnsupportedClause",
                &unsupported_clause,
                ParseVariantTag::UnsupportedClause,
                ErrorCode::UnsupportedStatement,
                vec![PARSE_UC_KEYWORD.to_string()],
            ),
            (
                "ReadAfterWrite",
                &read_after_write,
                ParseVariantTag::ReadAfterWrite,
                ErrorCode::SyntaxError,
                vec![PARSE_RAW_SPAN.to_string()],
            ),
            (
                "Lex",
                &lex_delegate,
                ParseVariantTag::Lex,
                ErrorCode::SyntaxError,
                vec![PARSE_LEX_SECRET.to_string()],
            ),
        ];

        let mut code_counts: HashMap<ErrorCode, usize> = HashMap::new();
        for (name, err, expected_tag, expected_code, markers) in &cases {
            let context = format!("case={name}");

            assert_eq!(
                parse_error_variant_tag(err),
                *expected_tag,
                "{context}: variant tag mismatch"
            );

            let code = err.code();
            assert_eq!(
                code, *expected_code,
                "{context}: ParseError::code() must be the literal expected code"
            );
            *code_counts.entry(code).or_insert(0) += 1;

            let raw = err.to_string();
            let public = code.public_message();
            for marker in markers {
                assert!(
                    raw.contains(marker.as_str()),
                    "{context}: raw Display must contain marker `{marker}` (else this test has no \
                 teeth), got `{raw}`"
                );
                assert!(
                    !public.contains(marker.as_str()),
                    "{context}: public_message() must not leak marker `{marker}`, got `{public}`"
                );
            }

            // Every direct leaf variant reports no standard source. `Lex` is transparent, so its
            // source() forwards straight through to the leaf LexError's own source() (also None) —
            // this is the same `None` for a different reason, not a downcastable typed-cause hop; the
            // typed cause for `Lex` was already proven above by structural destructuring.
            assert!(
                Error::source(*err).is_none(),
                "{context}: ParseError variant must report no standard source"
            );
        }

        // Requirement 4: the deliberate direct-code distribution is exactly the three expected code
        // kinds — both grammar failures (`UnexpectedToken`, `ReadAfterWrite`) and the delegated `Lex`
        // case collapse to `SyntaxError`, while the cap and feature-specific code remain distinct.
        assert_eq!(
            code_counts.len(),
            3,
            "exactly three distinct code kinds must appear across the five ParseError variants"
        );
        assert_eq!(
            code_counts.get(&ErrorCode::SyntaxError).copied(),
            Some(3),
            "UnexpectedToken, ReadAfterWrite, and Lex must all collapse to SyntaxError"
        );
        assert_eq!(
            code_counts.get(&ErrorCode::RequestTooLarge).copied(),
            Some(1),
            "NestingTooDeep must remain the sole RequestTooLarge case"
        );
        assert_eq!(
            code_counts.get(&ErrorCode::UnsupportedStatement).copied(),
            Some(1),
            "UnsupportedClause must remain the sole UnsupportedStatement case"
        );

        // Requirement 7 (extra-strong teeth): the UnexpectedToken expected-string and the nested
        // InvalidNumber reason must both survive into the raw Display and both stay out of the
        // static public message.
        assert!(
            unexpected_token.to_string().contains(PARSE_UT_EXPECTED),
            "UnexpectedToken: raw Display must contain the secret expected-string"
        );
        assert!(
            !unexpected_token
                .code()
                .public_message()
                .contains(PARSE_UT_EXPECTED),
            "UnexpectedToken: public_message() must not leak the secret expected-string"
        );
        assert!(
            lex_delegate.to_string().contains(PARSE_LEX_SECRET),
            "Lex: raw Display must contain the nested secret reason"
        );
        assert!(
            !lex_delegate
                .code()
                .public_message()
                .contains(PARSE_LEX_SECRET),
            "Lex: public_message() must not leak the nested secret reason"
        );

        // Requirement 8a: a real production UnexpectedToken. `parse_statement` demands a closing
        // ')' for the node pattern; running out of tokens surfaces a genuine UnexpectedToken.
        let real_ut_source = "MATCH (a";
        let real_ut_err = match parse_statement(real_ut_source) {
            Err(err) => err,
            ok => panic!("expected a real parse error from `{real_ut_source}`, got {ok:?}"),
        };
        match &real_ut_err {
            ParseError::UnexpectedToken {
                expected,
                found,
                span,
            } => {
                assert_eq!(
                    expected, "RParen",
                    "real UnexpectedToken: expected token name must be RParen"
                );
                assert_eq!(
                    *found,
                    TokenKind::Eof,
                    "real UnexpectedToken: found token must be Eof"
                );
                assert_eq!(
                    *span,
                    Span::new(8, 8),
                    "real UnexpectedToken: span must be the trailing Eof span"
                );
            }
            other => panic!("expected ParseError::UnexpectedToken, got {other:?}"),
        }
        let real_ut_code = real_ut_err.code();
        assert_eq!(
            real_ut_code,
            ErrorCode::SyntaxError,
            "real UnexpectedToken must classify as SyntaxError"
        );
        let real_ut_raw = real_ut_err.to_string();
        let real_ut_public = real_ut_code.public_message();
        assert!(
            real_ut_raw.contains("RParen"),
            "real UnexpectedToken: raw Display must name the expected token, got `{real_ut_raw}`"
        );
        assert!(
            !real_ut_public.contains("RParen"),
            "real UnexpectedToken: public_message() must not leak the expected token name, got \
         `{real_ut_public}`"
        );

        // Requirement 8b: a real production UnsupportedClause. `MERGE` tokenizes as its own keyword
        // so this parser path can name it. `UNWIND` was this witness's source keyword until
        // Core-P6B sub-slice 4a Story 1 routed its two reserved grammar positions into real syntax;
        // `MERGE` continues to produce this variant.
        let real_uc_source = "MERGE (a) RETURN a";
        let real_uc_err = match parse_statement(real_uc_source) {
            Err(err) => err,
            ok => panic!("expected a real parse error from `{real_uc_source}`, got {ok:?}"),
        };
        match &real_uc_err {
            ParseError::UnsupportedClause { keyword, span } => {
                assert_eq!(
                    *keyword, "MERGE",
                    "real UnsupportedClause: keyword must be MERGE"
                );
                assert_eq!(
                    *span,
                    Span::new(0, 5),
                    "real UnsupportedClause: span must exactly bracket 'MERGE'"
                );
            }
            other => panic!("expected ParseError::UnsupportedClause, got {other:?}"),
        }
        let real_uc_code = real_uc_err.code();
        assert_eq!(
            real_uc_code,
            ErrorCode::UnsupportedStatement,
            "real UnsupportedClause must classify as UnsupportedStatement"
        );
        let real_uc_raw = real_uc_err.to_string();
        let real_uc_public = real_uc_code.public_message();
        assert!(
        real_uc_raw.contains("MERGE"),
        "real UnsupportedClause: raw Display must name the rejected keyword, got `{real_uc_raw}`"
    );
        assert!(
            !real_uc_public.contains("MERGE"),
            "real UnsupportedClause: public_message() must not leak the rejected keyword, got \
         `{real_uc_public}`"
        );
    }

    /// Independent, no-wildcard variant tagging of every `BindError` variant — a test-only
    /// discriminant, never a duplicate of the production `ErrorCode` mapping.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum BindVariantTag {
        UndefinedVariable,
        UnknownFunction,
        WildcardOnlyValidForCount,
        AggregateNotAllowed,
        VariableNotAllowed,
        PatternNotConnected,
        WithItemNeedsAlias,
        VariableAlreadyBound,
        VarLengthNotAllowedInCreate,
        UnsupportedUnwindSource,
        LabelTestOnNonEntity,
        Storage,
    }

    fn bind_error_variant_tag(err: &BindError) -> BindVariantTag {
        match err {
            BindError::UndefinedVariable { .. } => BindVariantTag::UndefinedVariable,
            BindError::UnknownFunction { .. } => BindVariantTag::UnknownFunction,
            BindError::WildcardOnlyValidForCount { .. } => {
                BindVariantTag::WildcardOnlyValidForCount
            }
            BindError::AggregateNotAllowed { .. } => BindVariantTag::AggregateNotAllowed,
            BindError::VariableNotAllowed { .. } => BindVariantTag::VariableNotAllowed,
            BindError::PatternNotConnected { .. } => BindVariantTag::PatternNotConnected,
            BindError::WithItemNeedsAlias { .. } => BindVariantTag::WithItemNeedsAlias,
            BindError::VariableAlreadyBound { .. } => BindVariantTag::VariableAlreadyBound,
            BindError::VarLengthNotAllowedInCreate { .. } => {
                BindVariantTag::VarLengthNotAllowedInCreate
            }
            BindError::UnsupportedUnwindSource { .. } => BindVariantTag::UnsupportedUnwindSource,
            BindError::LabelTestOnNonEntity { .. } => BindVariantTag::LabelTestOnNonEntity,
            BindError::Storage(_) => BindVariantTag::Storage,
        }
    }

    const BIND_UV_NAME: &str = "SECRET-05e3c-undefined-variable-1a2b";
    const BIND_UV_SPAN: Span = Span::new(801, 807);

    const BIND_UF_NAME: &str = "SECRET-05e3c-unknown-function-3c4d";
    const BIND_UF_SPAN: Span = Span::new(811, 819);

    const BIND_WC_SPAN: Span = Span::new(821, 825);

    const BIND_PNC_SPAN: Span = Span::new(831, 838);

    const BIND_WIA_SPAN: Span = Span::new(841, 847);

    const BIND_VAB_NAME: &str = "SECRET-05e3c-variable-already-bound-5e6f";
    const BIND_VAB_SPAN: Span = Span::new(851, 859);

    const BIND_VLC_SPAN: Span = Span::new(861, 868);

    const BIND_UUS_SPAN: Span = Span::new(871, 878);

    const BIND_LTN_SPAN: Span = Span::new(901, 908);

    const BIND_ANA_SPAN: Span = Span::new(881, 889);

    const BIND_VNA_NAME: &str = "SECRET-05e3c-variable-not-allowed-2b3c";
    const BIND_VNA_SPAN: Span = Span::new(891, 897);

    const BIND_STORAGE_BUSY_SECRET: &str = "SECRET-05e3c-storage-busy-7a8b";

    const BIND_DELEGATE_BUSY_SECRET: &str = "SECRET-05e3c-delegate-busy-9c1d";
    const BIND_DELEGATE_CORRUPT_SECRET: &str = "SECRET-05e3c-delegate-corrupt-2e3f";
    const BIND_RES_OWNER: MemoryOwner = MemoryOwner::Query;
    const BIND_RES_REQUESTED: usize = 6144;
    const BIND_RES_IN_USE: usize = 3072;
    const BIND_RES_CAP: usize = 12288;

    /// Phase 5 Slice 05e3c gate: `BindError` is the third query-owned exhaustive stable-code mapping.
    /// `UndefinedVariable`/`UnknownFunction` keep their dedicated public classifications,
    /// `PatternNotConnected` is ADR-066's explicit v1 join/cartesian-product rejection
    /// (`UnsupportedStatement`, not malformed syntax), the remaining structural binder violations
    /// collapse to `InvalidQuery`, and `Storage` delegates structurally to the already-accepted
    /// `StorageError::code()`.
    #[test]
    fn bind_error_codes_are_exhaustive_and_delegate_storage() {
        let undefined_variable = BindError::UndefinedVariable {
            name: BIND_UV_NAME.to_string(),
            span: BIND_UV_SPAN,
        };
        let unknown_function = BindError::UnknownFunction {
            name: BIND_UF_NAME.to_string(),
            span: BIND_UF_SPAN,
        };
        let wildcard_only = BindError::WildcardOnlyValidForCount { span: BIND_WC_SPAN };
        let aggregate_not_allowed = BindError::AggregateNotAllowed {
            place: "WHERE",
            span: BIND_ANA_SPAN,
        };
        let variable_not_allowed = BindError::VariableNotAllowed {
            name: BIND_VNA_NAME.to_string(),
            place: "LIMIT",
            span: BIND_VNA_SPAN,
        };
        let pattern_not_connected = BindError::PatternNotConnected {
            span: BIND_PNC_SPAN,
        };
        let with_item_needs_alias = BindError::WithItemNeedsAlias {
            span: BIND_WIA_SPAN,
        };
        let variable_already_bound = BindError::VariableAlreadyBound {
            name: BIND_VAB_NAME.to_string(),
            span: BIND_VAB_SPAN,
        };
        let var_length_not_allowed = BindError::VarLengthNotAllowedInCreate {
            span: BIND_VLC_SPAN,
        };
        let unsupported_unwind_source = BindError::UnsupportedUnwindSource {
            span: BIND_UUS_SPAN,
        };
        let label_test_on_non_entity = BindError::LabelTestOnNonEntity {
            span: BIND_LTN_SPAN,
        };
        let storage_delegate: BindError = StorageError::Busy {
            reason: BIND_STORAGE_BUSY_SECRET.to_string(),
        }
        .into();

        // Requirement 5/9: structural nested-Storage proof through the real `From<StorageError>`
        // conversion -- the secret reason survives unchanged; this fails to compile if `BindError::
        // Storage`'s payload regresses to a plain String.
        match &storage_delegate {
            BindError::Storage(StorageError::Busy { reason }) => {
                assert_eq!(
                    reason, BIND_STORAGE_BUSY_SECRET,
                    "Storage: Busy reason must survive the From<StorageError> conversion"
                );
            }
            other => panic!("expected BindError::Storage(StorageError::Busy), got {other:?}"),
        }

        let cases: [(&str, &BindError, BindVariantTag, ErrorCode, Vec<String>); 12] = [
            (
                "UndefinedVariable",
                &undefined_variable,
                BindVariantTag::UndefinedVariable,
                ErrorCode::UndefinedVariable,
                vec![BIND_UV_NAME.to_string()],
            ),
            (
                "UnknownFunction",
                &unknown_function,
                BindVariantTag::UnknownFunction,
                ErrorCode::UnknownFunction,
                vec![BIND_UF_NAME.to_string()],
            ),
            (
                "WildcardOnlyValidForCount",
                &wildcard_only,
                BindVariantTag::WildcardOnlyValidForCount,
                ErrorCode::InvalidQuery,
                vec![BIND_WC_SPAN.to_string()],
            ),
            (
                "AggregateNotAllowed",
                &aggregate_not_allowed,
                BindVariantTag::AggregateNotAllowed,
                ErrorCode::InvalidQuery,
                vec![BIND_ANA_SPAN.to_string()],
            ),
            (
                "VariableNotAllowed",
                &variable_not_allowed,
                BindVariantTag::VariableNotAllowed,
                ErrorCode::InvalidQuery,
                vec![BIND_VNA_NAME.to_string()],
            ),
            (
                "PatternNotConnected",
                &pattern_not_connected,
                BindVariantTag::PatternNotConnected,
                ErrorCode::UnsupportedStatement,
                vec![BIND_PNC_SPAN.to_string()],
            ),
            (
                "WithItemNeedsAlias",
                &with_item_needs_alias,
                BindVariantTag::WithItemNeedsAlias,
                ErrorCode::InvalidQuery,
                vec![BIND_WIA_SPAN.to_string()],
            ),
            (
                "VariableAlreadyBound",
                &variable_already_bound,
                BindVariantTag::VariableAlreadyBound,
                ErrorCode::InvalidQuery,
                vec![BIND_VAB_NAME.to_string()],
            ),
            (
                "VarLengthNotAllowedInCreate",
                &var_length_not_allowed,
                BindVariantTag::VarLengthNotAllowedInCreate,
                ErrorCode::InvalidQuery,
                vec![BIND_VLC_SPAN.to_string()],
            ),
            (
                "UnsupportedUnwindSource",
                &unsupported_unwind_source,
                BindVariantTag::UnsupportedUnwindSource,
                ErrorCode::UnsupportedStatement,
                vec![BIND_UUS_SPAN.to_string()],
            ),
            (
                "LabelTestOnNonEntity",
                &label_test_on_non_entity,
                BindVariantTag::LabelTestOnNonEntity,
                ErrorCode::TypeError,
                vec![BIND_LTN_SPAN.to_string()],
            ),
            (
                "Storage",
                &storage_delegate,
                BindVariantTag::Storage,
                ErrorCode::Busy,
                vec![BIND_STORAGE_BUSY_SECRET.to_string()],
            ),
        ];

        let mut code_counts: HashMap<ErrorCode, usize> = HashMap::new();
        for (name, err, expected_tag, expected_code, markers) in &cases {
            let context = format!("case={name}");

            assert_eq!(
                bind_error_variant_tag(err),
                *expected_tag,
                "{context}: variant tag mismatch"
            );

            let code = err.code();
            assert_eq!(
                code, *expected_code,
                "{context}: BindError::code() must be the literal expected code"
            );
            *code_counts.entry(code).or_insert(0) += 1;

            let raw = err.to_string();
            let public = code.public_message();
            for marker in markers {
                assert!(
                    raw.contains(marker.as_str()),
                    "{context}: raw Display must contain marker `{marker}` (else this test has no \
                 teeth), got `{raw}`"
                );
                assert!(
                    !public.contains(marker.as_str()),
                    "{context}: public_message() must not leak marker `{marker}`, got `{public}`"
                );
            }
        }

        // Requirement 9: the eleven direct binder-owned leaf variants report no standard source;
        // the Storage wrapper is excluded from this leaf-only assertion (requirement 8).
        for (name, err) in [
            ("UndefinedVariable", &undefined_variable as &BindError),
            ("UnknownFunction", &unknown_function),
            ("WildcardOnlyValidForCount", &wildcard_only),
            ("AggregateNotAllowed", &aggregate_not_allowed),
            ("VariableNotAllowed", &variable_not_allowed),
            ("PatternNotConnected", &pattern_not_connected),
            ("WithItemNeedsAlias", &with_item_needs_alias),
            ("VariableAlreadyBound", &variable_already_bound),
            ("VarLengthNotAllowedInCreate", &var_length_not_allowed),
            ("UnsupportedUnwindSource", &unsupported_unwind_source),
            ("LabelTestOnNonEntity", &label_test_on_non_entity),
        ] {
            assert!(
                Error::source(err).is_none(),
                "{name}: BindError leaf variant must report no standard source"
            );
        }

        // Requirement 4: the deliberate distribution -- one UndefinedVariable, one UnknownFunction,
        // six InvalidQuery, two UnsupportedStatement, and the chosen delegated storage code once.
        assert_eq!(
            code_counts.len(),
            6,
            "exactly six distinct code kinds must appear across the twelve BindError variants"
        );
        assert_eq!(
            code_counts.get(&ErrorCode::UndefinedVariable).copied(),
            Some(1),
            "UndefinedVariable must remain the sole UndefinedVariable case"
        );
        assert_eq!(
            code_counts.get(&ErrorCode::UnknownFunction).copied(),
            Some(1),
            "UnknownFunction must remain the sole UnknownFunction case"
        );
        assert_eq!(
            code_counts.get(&ErrorCode::InvalidQuery).copied(),
            Some(6),
            "WildcardOnlyValidForCount, AggregateNotAllowed, VariableNotAllowed, WithItemNeedsAlias, \
         VariableAlreadyBound, and VarLengthNotAllowedInCreate must all collapse to InvalidQuery"
        );
        assert_eq!(
            code_counts.get(&ErrorCode::UnsupportedStatement).copied(),
            Some(2),
            "PatternNotConnected and UnsupportedUnwindSource must be the only two \
         UnsupportedStatement cases"
        );
        assert_eq!(
            code_counts.get(&ErrorCode::TypeError).copied(),
            Some(1),
            "LabelTestOnNonEntity must remain the sole TypeError case"
        );
        assert_eq!(
            code_counts.get(&ErrorCode::Busy).copied(),
            Some(1),
            "the delegated Storage case must classify as Busy exactly once"
        );

        // Requirement 6: prove storage delegation with multiple semantically distinct lower cases,
        // using fresh values distinct from the Storage case's own Busy secret above. Each is
        // converted through the real From<StorageError> for BindError path, then structurally
        // recovered -- never inferred from StorageError::code() alone.
        let delegate_busy: BindError = StorageError::Busy {
            reason: BIND_DELEGATE_BUSY_SECRET.to_string(),
        }
        .into();
        match &delegate_busy {
            BindError::Storage(StorageError::Busy { reason }) => {
                assert_eq!(
                    reason, BIND_DELEGATE_BUSY_SECRET,
                    "delegate Busy: reason mismatch"
                );
            }
            other => panic!("expected BindError::Storage(StorageError::Busy), got {other:?}"),
        }
        assert_eq!(
            delegate_busy.code(),
            ErrorCode::Busy,
            "delegate Busy: outer code must be the literal Busy"
        );

        let delegate_corrupt: BindError =
            StorageError::Corrupt(BIND_DELEGATE_CORRUPT_SECRET.to_string()).into();
        match &delegate_corrupt {
            BindError::Storage(StorageError::Corrupt(payload)) => {
                assert_eq!(
                    payload, BIND_DELEGATE_CORRUPT_SECRET,
                    "delegate Corrupt: payload mismatch"
                );
            }
            other => panic!("expected BindError::Storage(StorageError::Corrupt), got {other:?}"),
        }
        assert_eq!(
            delegate_corrupt.code(),
            ErrorCode::Corruption,
            "delegate Corrupt: outer code must be the literal Corruption"
        );

        let delegate_resource: BindError = StorageError::Resource(ResourceLimit {
            owner: BIND_RES_OWNER,
            requested: BIND_RES_REQUESTED,
            in_use: BIND_RES_IN_USE,
            cap: BIND_RES_CAP,
        })
        .into();
        match &delegate_resource {
            BindError::Storage(StorageError::Resource(rl)) => {
                assert_eq!(
                    rl.owner, BIND_RES_OWNER,
                    "delegate Resource: owner mismatch"
                );
                assert_eq!(
                    rl.requested, BIND_RES_REQUESTED,
                    "delegate Resource: requested mismatch"
                );
                assert_eq!(
                    rl.in_use, BIND_RES_IN_USE,
                    "delegate Resource: in_use mismatch"
                );
                assert_eq!(rl.cap, BIND_RES_CAP, "delegate Resource: cap mismatch");
            }
            other => panic!("expected BindError::Storage(StorageError::Resource), got {other:?}"),
        }
        assert_eq!(
            delegate_resource.code(),
            ErrorCode::ResourceLimit,
            "delegate Resource: outer code must be the literal ResourceLimit"
        );

        // Requirement 8: transparent-source pinning. BindError::Storage structurally preserves the
        // typed storage value (proven above via destructuring); std::error::Error::source() delegates
        // through the transparent wrapper to that storage leaf's own source(), which is None for
        // Busy/Corrupt/Resource's ResourceLimit leaf (ResourceLimit has no #[source]/#[from] field of
        // its own) -- so no further downcastable hop is demanded here.
        assert!(
            Error::source(&storage_delegate).is_none(),
            "Storage(Busy): source() must be None -- Busy has no further standard source"
        );
        assert!(
            Error::source(&delegate_corrupt).is_none(),
            "Storage(Corrupt): source() must be None -- Corrupt has no further standard source"
        );
        assert!(
            Error::source(&delegate_resource).is_none(),
            "Storage(Resource): source() must be None -- ResourceLimit is a leaf with no further \
         standard source"
        );
    }

    /// Independent, no-wildcard variant tagging of every `PrepareError` variant — a test-only
    /// discriminant, never a duplicate of the production `ErrorCode` mapping.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum PrepareVariantTag {
        Bind,
        Storage,
    }

    fn prepare_error_variant_tag(err: &PrepareError) -> PrepareVariantTag {
        match err {
            PrepareError::Bind(_) => PrepareVariantTag::Bind,
            PrepareError::Storage(_) => PrepareVariantTag::Storage,
        }
    }

    const PREP_UV_NAME: &str = "SECRET-05e3d-undefined-variable-4b7c";
    const PREP_UV_SPAN: Span = Span::new(901, 907);

    const PREP_PNC_SPAN: Span = Span::new(911, 919);

    const PREP_CORRUPT_SECRET: &str = "SECRET-05e3d-nested-corrupt-2f9a";

    const PREP_BUSY_SECRET: &str = "SECRET-05e3d-direct-busy-8e1d";

    const PREP_RES_OWNER: MemoryOwner = MemoryOwner::CacheBuild;
    const PREP_RES_REQUESTED: usize = 7777;
    const PREP_RES_IN_USE: usize = 3333;
    const PREP_RES_CAP: usize = 99999;

    /// Phase 5 Slice 05e3d gate: `PrepareError` is the fourth query-owned exhaustive stable-code
    /// mapping. Both variants delegate structurally to their typed source's own `code()` — `Bind`
    /// through the already-accepted `BindError::code()` (which may itself further delegate to
    /// `StorageError::code()`), and `Storage` directly through the already-accepted
    /// `StorageError::code()`. Both fields are explicit `#[source]`, not `#[from]`, so no new `From`
    /// conversion is introduced or exercised here.
    #[test]
    fn prepare_error_codes_delegate_to_bind_and_storage() {
        let bind_undefined = PrepareError::Bind(BindError::UndefinedVariable {
            name: PREP_UV_NAME.to_string(),
            span: PREP_UV_SPAN,
        });
        let bind_pattern_not_connected = PrepareError::Bind(BindError::PatternNotConnected {
            span: PREP_PNC_SPAN,
        });
        let bind_storage_corrupt = PrepareError::Bind(BindError::Storage(StorageError::Corrupt(
            PREP_CORRUPT_SECRET.to_string(),
        )));
        let storage_busy = PrepareError::Storage(StorageError::Busy {
            reason: PREP_BUSY_SECRET.to_string(),
        });
        let storage_resource = PrepareError::Storage(StorageError::Resource(ResourceLimit {
            owner: PREP_RES_OWNER,
            requested: PREP_RES_REQUESTED,
            in_use: PREP_RES_IN_USE,
            cap: PREP_RES_CAP,
        }));

        // Requirement 4: structurally destructure every outer route and assert the original typed
        // inner variant/payload survives unchanged.
        match &bind_undefined {
            PrepareError::Bind(BindError::UndefinedVariable { name, span }) => {
                assert_eq!(name, PREP_UV_NAME, "Bind(UndefinedVariable): name mismatch");
                assert_eq!(
                    *span, PREP_UV_SPAN,
                    "Bind(UndefinedVariable): span mismatch"
                );
            }
            other => {
                panic!("expected PrepareError::Bind(BindError::UndefinedVariable), got {other:?}")
            }
        }
        match &bind_pattern_not_connected {
            PrepareError::Bind(BindError::PatternNotConnected { span }) => {
                assert_eq!(
                    *span, PREP_PNC_SPAN,
                    "Bind(PatternNotConnected): span mismatch"
                );
            }
            other => {
                panic!("expected PrepareError::Bind(BindError::PatternNotConnected), got {other:?}")
            }
        }
        match &bind_storage_corrupt {
            PrepareError::Bind(BindError::Storage(StorageError::Corrupt(payload))) => {
                assert_eq!(
                    payload, PREP_CORRUPT_SECRET,
                    "Bind(Storage(Corrupt)): payload mismatch"
                );
            }
            other => panic!(
                "expected PrepareError::Bind(BindError::Storage(StorageError::Corrupt)), got \
             {other:?}"
            ),
        }
        match &storage_busy {
            PrepareError::Storage(StorageError::Busy { reason }) => {
                assert_eq!(reason, PREP_BUSY_SECRET, "Storage(Busy): reason mismatch");
            }
            other => panic!("expected PrepareError::Storage(StorageError::Busy), got {other:?}"),
        }
        match &storage_resource {
            PrepareError::Storage(StorageError::Resource(rl)) => {
                assert_eq!(
                    rl.owner, PREP_RES_OWNER,
                    "Storage(Resource): owner mismatch"
                );
                assert_eq!(
                    rl.requested, PREP_RES_REQUESTED,
                    "Storage(Resource): requested mismatch"
                );
                assert_eq!(
                    rl.in_use, PREP_RES_IN_USE,
                    "Storage(Resource): in_use mismatch"
                );
                assert_eq!(rl.cap, PREP_RES_CAP, "Storage(Resource): cap mismatch");
            }
            other => {
                panic!("expected PrepareError::Storage(StorageError::Resource), got {other:?}")
            }
        }

        let cases: [(
            &str,
            &PrepareError,
            PrepareVariantTag,
            ErrorCode,
            Vec<String>,
        ); 5] = [
            (
                "Bind(UndefinedVariable)",
                &bind_undefined,
                PrepareVariantTag::Bind,
                ErrorCode::UndefinedVariable,
                vec![PREP_UV_NAME.to_string()],
            ),
            (
                "Bind(PatternNotConnected)",
                &bind_pattern_not_connected,
                PrepareVariantTag::Bind,
                ErrorCode::UnsupportedStatement,
                vec![PREP_PNC_SPAN.to_string()],
            ),
            (
                "Bind(Storage(Corrupt))",
                &bind_storage_corrupt,
                PrepareVariantTag::Bind,
                ErrorCode::Corruption,
                vec![PREP_CORRUPT_SECRET.to_string()],
            ),
            (
                "Storage(Busy)",
                &storage_busy,
                PrepareVariantTag::Storage,
                ErrorCode::Busy,
                vec![PREP_BUSY_SECRET.to_string()],
            ),
            (
                "Storage(Resource)",
                &storage_resource,
                PrepareVariantTag::Storage,
                ErrorCode::ResourceLimit,
                vec![PREP_RES_REQUESTED.to_string()],
            ),
        ];

        let mut code_counts: HashMap<ErrorCode, usize> = HashMap::new();
        for (name, err, expected_tag, expected_code, markers) in &cases {
            let context = format!("case={name}");

            assert_eq!(
                prepare_error_variant_tag(err),
                *expected_tag,
                "{context}: variant tag mismatch"
            );

            let code = err.code();
            assert_eq!(
                code, *expected_code,
                "{context}: PrepareError::code() must be the literal expected code"
            );
            *code_counts.entry(code).or_insert(0) += 1;

            let raw = err.to_string();
            let public = code.public_message();
            for marker in markers {
                assert!(
                    raw.contains(marker.as_str()),
                    "{context}: raw Display must contain marker `{marker}` (else this test has no \
                 teeth), got `{raw}`"
                );
                assert!(
                    !public.contains(marker.as_str()),
                    "{context}: public_message() must not leak marker `{marker}`, got `{public}`"
                );
            }
        }

        // Requirement 5: the exact five-case distribution -- one UndefinedVariable, one
        // UnsupportedStatement, one Corruption, one Busy, and one ResourceLimit.
        assert_eq!(
            code_counts.len(),
            5,
            "exactly five distinct code kinds must appear across the five PrepareError cases"
        );
        for expected in [
            ErrorCode::UndefinedVariable,
            ErrorCode::UnsupportedStatement,
            ErrorCode::Corruption,
            ErrorCode::Busy,
            ErrorCode::ResourceLimit,
        ] {
            assert_eq!(
                code_counts.get(&expected).copied(),
                Some(1),
                "{expected:?} must appear exactly once across the five PrepareError cases"
            );
        }

        // Requirement 6 (extra-strong teeth): the undefined-variable name, nested corruption payload,
        // and direct Busy reason each get a dedicated positive raw-display assertion plus exclusion
        // from their code's public message.
        assert!(
            bind_undefined.to_string().contains(PREP_UV_NAME),
            "Bind(UndefinedVariable): raw Display must contain the secret name"
        );
        assert!(
            !bind_undefined
                .code()
                .public_message()
                .contains(PREP_UV_NAME),
            "Bind(UndefinedVariable): public_message() must not leak the secret name"
        );
        assert!(
            bind_storage_corrupt
                .to_string()
                .contains(PREP_CORRUPT_SECRET),
            "Bind(Storage(Corrupt)): raw Display must contain the nested secret payload"
        );
        assert!(
            !bind_storage_corrupt
                .code()
                .public_message()
                .contains(PREP_CORRUPT_SECRET),
            "Bind(Storage(Corrupt)): public_message() must not leak the nested secret payload"
        );
        assert!(
            storage_busy.to_string().contains(PREP_BUSY_SECRET),
            "Storage(Busy): raw Display must contain the secret reason"
        );
        assert!(
            !storage_busy
                .code()
                .public_message()
                .contains(PREP_BUSY_SECRET),
            "Storage(Busy): public_message() must not leak the secret reason"
        );

        // Requirement 7: the standard source chain created by PrepareError's explicit #[source]
        // fields. Both routes report `Some`, and the first-hop downcast agrees with the structural
        // outer match above.
        let bind_source = Error::source(&bind_undefined)
            .unwrap_or_else(|| panic!("Bind(UndefinedVariable): expected a standard source"));
        let bind_downcast = bind_source.downcast_ref::<BindError>().unwrap_or_else(|| {
            panic!("Bind(UndefinedVariable): source must downcast to BindError")
        });
        match bind_downcast {
            BindError::UndefinedVariable { name, span } => {
                assert_eq!(name, PREP_UV_NAME, "first-hop downcast: name mismatch");
                assert_eq!(*span, PREP_UV_SPAN, "first-hop downcast: span mismatch");
            }
            other => panic!("expected BindError::UndefinedVariable, got {other:?}"),
        }
        // Requirement 8: a binder-owned leaf has no further source after this first hop.
        assert!(
            Error::source(bind_downcast).is_none(),
            "Bind(UndefinedVariable): the downcast BindError leaf must report no further source"
        );

        let storage_source = Error::source(&storage_busy)
            .unwrap_or_else(|| panic!("Storage(Busy): expected a standard source"));
        let storage_downcast = storage_source
            .downcast_ref::<StorageError>()
            .unwrap_or_else(|| panic!("Storage(Busy): source must downcast to StorageError"));
        match storage_downcast {
            StorageError::Busy { reason } => {
                assert_eq!(
                    reason, PREP_BUSY_SECRET,
                    "first-hop downcast: reason mismatch"
                );
            }
            other => panic!("expected StorageError::Busy, got {other:?}"),
        }
        // Requirement 8: direct StorageError::Busy has no further downcastable leaf source after this
        // explicit hop.
        assert!(
            Error::source(storage_downcast).is_none(),
            "Storage(Busy): the downcast StorageError leaf must report no further source"
        );

        // Requirements 7/8 for the remaining two routes: PatternNotConnected (binder-owned leaf, no
        // further source) and Resource (direct storage hop, whose own transparent source() forwards
        // to ResourceLimit's leaf source(), also None).
        let pnc_source = Error::source(&bind_pattern_not_connected)
            .unwrap_or_else(|| panic!("Bind(PatternNotConnected): expected a standard source"));
        let pnc_downcast = pnc_source.downcast_ref::<BindError>().unwrap_or_else(|| {
            panic!("Bind(PatternNotConnected): source must downcast to BindError")
        });
        assert!(
            matches!(pnc_downcast, BindError::PatternNotConnected { span } if *span == PREP_PNC_SPAN),
            "Bind(PatternNotConnected): first-hop downcast must match the original span"
        );
        assert!(
            Error::source(pnc_downcast).is_none(),
            "Bind(PatternNotConnected): the downcast BindError leaf must report no further source"
        );

        let resource_source = Error::source(&storage_resource)
            .unwrap_or_else(|| panic!("Storage(Resource): expected a standard source"));
        let resource_downcast = resource_source
            .downcast_ref::<StorageError>()
            .unwrap_or_else(|| panic!("Storage(Resource): source must downcast to StorageError"));
        match resource_downcast {
            StorageError::Resource(rl) => {
                assert_eq!(
                    rl.owner, PREP_RES_OWNER,
                    "first-hop downcast: owner mismatch"
                );
                assert_eq!(
                    rl.requested, PREP_RES_REQUESTED,
                    "first-hop downcast: requested mismatch"
                );
                assert_eq!(
                    rl.in_use, PREP_RES_IN_USE,
                    "first-hop downcast: in_use mismatch"
                );
                assert_eq!(rl.cap, PREP_RES_CAP, "first-hop downcast: cap mismatch");
            }
            other => panic!("expected StorageError::Resource, got {other:?}"),
        }
        assert!(
        Error::source(resource_downcast).is_none(),
        "Storage(Resource): the downcast StorageError leaf's transparent source() must forward \
         to ResourceLimit's own None source"
    );

        // Requirement 8: BindError::Storage is transparent -- for the nested Corrupt leaf, its own
        // source() may be None. The embedded storage cause is proven structurally above (the
        // destructure into PrepareError::Bind(BindError::Storage(StorageError::Corrupt(payload)))),
        // not via an invented extra downcast hop.
        let corrupt_source = Error::source(&bind_storage_corrupt)
            .unwrap_or_else(|| panic!("Bind(Storage(Corrupt)): expected a standard source"));
        let corrupt_downcast = corrupt_source
            .downcast_ref::<BindError>()
            .unwrap_or_else(|| panic!("Bind(Storage(Corrupt)): source must downcast to BindError"));
        assert!(
            matches!(
                corrupt_downcast,
                BindError::Storage(StorageError::Corrupt(payload)) if payload == PREP_CORRUPT_SECRET
            ),
            "Bind(Storage(Corrupt)): first-hop downcast must match the original nested payload"
        );
        assert!(
            Error::source(corrupt_downcast).is_none(),
            "Bind(Storage(Corrupt)): BindError::Storage's transparent source() forwards to \
         StorageError::Corrupt's own None source"
        );
    }

    /// Independent, no-wildcard variant tagging of every `DispatchError` variant — a test-only
    /// discriminant, never a duplicate of the production `ErrorCode` mapping.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum DispatchVariantTag {
        Parse,
        Storage,
        Prepare,
    }

    fn dispatch_error_variant_tag(err: &DispatchError) -> DispatchVariantTag {
        match err {
            DispatchError::Parse(_) => DispatchVariantTag::Parse,
            DispatchError::Storage(_) => DispatchVariantTag::Storage,
            DispatchError::Prepare(_) => DispatchVariantTag::Prepare,
        }
    }

    const DISPATCH_UT_EXPECTED: &str = "SECRET-05e3e-unexpected-token-expected-3d8f";
    const DISPATCH_UT_FOUND: &str = "secret-05e3e-unexpected-token-found-9c2a";
    const DISPATCH_UT_SPAN: Span = Span::new(1001, 1007);

    const DISPATCH_UC_KEYWORD: &str = "MERGE";
    const DISPATCH_UC_SPAN: Span = Span::new(1011, 1017);

    const DISPATCH_BUSY_SECRET: &str = "SECRET-05e3e-storage-busy-6a1e";

    const DISPATCH_RES_OWNER: MemoryOwner = MemoryOwner::EffectSet;
    const DISPATCH_RES_REQUESTED: usize = 55555;
    const DISPATCH_RES_IN_USE: usize = 4321;
    const DISPATCH_RES_CAP: usize = 65536;

    const DISPATCH_UF_NAME: &str = "SECRET-05e3e-unknown-function-7b3c";
    const DISPATCH_UF_SPAN: Span = Span::new(1021, 1029);

    const DISPATCH_CORRUPT_SECRET: &str = "SECRET-05e3e-nested-corrupt-4f9d";

    /// A marker unique to the `PrepareError::Storage` wrapper text -- present in
    /// `DispatchError::Prepare(PrepareError::Storage(StorageError::Cancelled))`'s raw `Display` but
    /// absent from `ErrorCode::Cancelled::public_message()` (which never mentions "planning storage
    /// read failed"). `StorageError::Cancelled` itself carries no payload, so this route's redaction
    /// teeth come from the wrapper text rather than a constructed secret.
    const DISPATCH_CANCELLED_MARKER: &str = "planning storage read failed";

    /// Phase 5 Slice 05e3e gate: `DispatchError` is the fifth query-owned exhaustive stable-code
    /// mapping. All three variants delegate structurally to their typed source's own `code()` --
    /// `Parse` through the already-accepted `ParseError::code()`, `Storage` directly through the
    /// already-accepted `StorageError::code()`, and `Prepare` through the already-accepted
    /// `PrepareError::code()` (which may itself further delegate through `BindError`/`StorageError`).
    #[test]
    fn dispatch_error_codes_delegate_to_typed_sources() {
        let parse_unexpected_token = DispatchError::Parse(ParseError::UnexpectedToken {
            expected: DISPATCH_UT_EXPECTED.to_string(),
            found: TokenKind::Ident(DISPATCH_UT_FOUND.to_string()),
            span: DISPATCH_UT_SPAN,
        });
        let parse_unsupported_clause = DispatchError::Parse(ParseError::UnsupportedClause {
            keyword: DISPATCH_UC_KEYWORD,
            span: DISPATCH_UC_SPAN,
        });
        let storage_busy = DispatchError::Storage(StorageError::Busy {
            reason: DISPATCH_BUSY_SECRET.to_string(),
        });
        let storage_resource = DispatchError::Storage(StorageError::Resource(ResourceLimit {
            owner: DISPATCH_RES_OWNER,
            requested: DISPATCH_RES_REQUESTED,
            in_use: DISPATCH_RES_IN_USE,
            cap: DISPATCH_RES_CAP,
        }));
        let prepare_bind_unknown_function =
            DispatchError::Prepare(PrepareError::Bind(BindError::UnknownFunction {
                name: DISPATCH_UF_NAME.to_string(),
                span: DISPATCH_UF_SPAN,
            }));
        let prepare_bind_storage_corrupt = DispatchError::Prepare(PrepareError::Bind(
            BindError::Storage(StorageError::Corrupt(DISPATCH_CORRUPT_SECRET.to_string())),
        ));
        let prepare_storage_cancelled =
            DispatchError::Prepare(PrepareError::Storage(StorageError::Cancelled));

        // Requirement 4: structurally destructure every outer route and assert its complete typed
        // inner variant/payload survives unchanged.
        match &parse_unexpected_token {
            DispatchError::Parse(ParseError::UnexpectedToken {
                expected,
                found,
                span,
            }) => {
                assert_eq!(
                    expected, DISPATCH_UT_EXPECTED,
                    "Parse(UnexpectedToken): expected mismatch"
                );
                assert_eq!(
                    *found,
                    TokenKind::Ident(DISPATCH_UT_FOUND.to_string()),
                    "Parse(UnexpectedToken): found mismatch"
                );
                assert_eq!(
                    *span, DISPATCH_UT_SPAN,
                    "Parse(UnexpectedToken): span mismatch"
                );
            }
            other => {
                panic!("expected DispatchError::Parse(ParseError::UnexpectedToken), got {other:?}")
            }
        }
        match &parse_unsupported_clause {
            DispatchError::Parse(ParseError::UnsupportedClause { keyword, span }) => {
                assert_eq!(
                    *keyword, DISPATCH_UC_KEYWORD,
                    "Parse(UnsupportedClause): keyword mismatch"
                );
                assert_eq!(
                    *span, DISPATCH_UC_SPAN,
                    "Parse(UnsupportedClause): span mismatch"
                );
            }
            other => {
                panic!(
                    "expected DispatchError::Parse(ParseError::UnsupportedClause), got {other:?}"
                )
            }
        }
        match &storage_busy {
            DispatchError::Storage(StorageError::Busy { reason }) => {
                assert_eq!(
                    reason, DISPATCH_BUSY_SECRET,
                    "Storage(Busy): reason mismatch"
                );
            }
            other => panic!("expected DispatchError::Storage(StorageError::Busy), got {other:?}"),
        }
        match &storage_resource {
            DispatchError::Storage(StorageError::Resource(rl)) => {
                assert_eq!(
                    rl.owner, DISPATCH_RES_OWNER,
                    "Storage(Resource): owner mismatch"
                );
                assert_eq!(
                    rl.requested, DISPATCH_RES_REQUESTED,
                    "Storage(Resource): requested mismatch"
                );
                assert_eq!(
                    rl.in_use, DISPATCH_RES_IN_USE,
                    "Storage(Resource): in_use mismatch"
                );
                assert_eq!(rl.cap, DISPATCH_RES_CAP, "Storage(Resource): cap mismatch");
            }
            other => {
                panic!("expected DispatchError::Storage(StorageError::Resource), got {other:?}")
            }
        }
        match &prepare_bind_unknown_function {
            DispatchError::Prepare(PrepareError::Bind(BindError::UnknownFunction {
                name,
                span,
            })) => {
                assert_eq!(
                    name, DISPATCH_UF_NAME,
                    "Prepare(Bind(UnknownFunction)): name mismatch"
                );
                assert_eq!(
                    *span, DISPATCH_UF_SPAN,
                    "Prepare(Bind(UnknownFunction)): span mismatch"
                );
            }
            other => panic!(
                "expected DispatchError::Prepare(PrepareError::Bind(BindError::UnknownFunction)), \
             got {other:?}"
            ),
        }
        match &prepare_bind_storage_corrupt {
            DispatchError::Prepare(PrepareError::Bind(BindError::Storage(
                StorageError::Corrupt(payload),
            ))) => {
                assert_eq!(
                    payload, DISPATCH_CORRUPT_SECRET,
                    "Prepare(Bind(Storage(Corrupt))): payload mismatch"
                );
            }
            other => panic!(
                "expected DispatchError::Prepare(PrepareError::Bind(BindError::Storage(\
             StorageError::Corrupt))), got {other:?}"
            ),
        }
        match &prepare_storage_cancelled {
            DispatchError::Prepare(PrepareError::Storage(StorageError::Cancelled)) => {}
            other => panic!(
                "expected DispatchError::Prepare(PrepareError::Storage(StorageError::Cancelled)), \
             got {other:?}"
            ),
        }

        let cases: [(
            &str,
            &DispatchError,
            DispatchVariantTag,
            ErrorCode,
            Vec<String>,
        ); 7] = [
            (
                "Parse(UnexpectedToken)",
                &parse_unexpected_token,
                DispatchVariantTag::Parse,
                ErrorCode::SyntaxError,
                vec![
                    DISPATCH_UT_EXPECTED.to_string(),
                    DISPATCH_UT_FOUND.to_string(),
                ],
            ),
            (
                "Parse(UnsupportedClause)",
                &parse_unsupported_clause,
                DispatchVariantTag::Parse,
                ErrorCode::UnsupportedStatement,
                vec![
                    DISPATCH_UC_KEYWORD.to_string(),
                    DISPATCH_UC_SPAN.to_string(),
                ],
            ),
            (
                "Storage(Busy)",
                &storage_busy,
                DispatchVariantTag::Storage,
                ErrorCode::Busy,
                vec![DISPATCH_BUSY_SECRET.to_string()],
            ),
            (
                "Storage(Resource)",
                &storage_resource,
                DispatchVariantTag::Storage,
                ErrorCode::ResourceLimit,
                vec![DISPATCH_RES_REQUESTED.to_string()],
            ),
            (
                "Prepare(Bind(UnknownFunction))",
                &prepare_bind_unknown_function,
                DispatchVariantTag::Prepare,
                ErrorCode::UnknownFunction,
                vec![DISPATCH_UF_NAME.to_string()],
            ),
            (
                "Prepare(Bind(Storage(Corrupt)))",
                &prepare_bind_storage_corrupt,
                DispatchVariantTag::Prepare,
                ErrorCode::Corruption,
                vec![DISPATCH_CORRUPT_SECRET.to_string()],
            ),
            (
                "Prepare(Storage(Cancelled))",
                &prepare_storage_cancelled,
                DispatchVariantTag::Prepare,
                ErrorCode::Cancelled,
                vec![DISPATCH_CANCELLED_MARKER.to_string()],
            ),
        ];

        let mut code_counts: HashMap<ErrorCode, usize> = HashMap::new();
        for (name, err, expected_tag, expected_code, markers) in &cases {
            let context = format!("case={name}");

            assert_eq!(
                dispatch_error_variant_tag(err),
                *expected_tag,
                "{context}: variant tag mismatch"
            );

            let code = err.code();
            assert_eq!(
                code, *expected_code,
                "{context}: DispatchError::code() must be the literal expected code"
            );
            *code_counts.entry(code).or_insert(0) += 1;

            let raw = err.to_string();
            let public = code.public_message();
            for marker in markers {
                assert!(
                    raw.contains(marker.as_str()),
                    "{context}: raw Display must contain marker `{marker}` (else this test has no \
                 teeth), got `{raw}`"
                );
                assert!(
                    !public.contains(marker.as_str()),
                    "{context}: public_message() must not leak marker `{marker}`, got `{public}`"
                );
            }
        }

        // Requirement 5: the exact seven-case distribution.
        assert_eq!(
            code_counts.len(),
            7,
            "exactly seven distinct code kinds must appear across the seven DispatchError cases"
        );
        for expected in [
            ErrorCode::SyntaxError,
            ErrorCode::UnsupportedStatement,
            ErrorCode::Busy,
            ErrorCode::ResourceLimit,
            ErrorCode::UnknownFunction,
            ErrorCode::Corruption,
            ErrorCode::Cancelled,
        ] {
            assert_eq!(
                code_counts.get(&expected).copied(),
                Some(1),
                "{expected:?} must appear exactly once across the seven DispatchError cases"
            );
        }

        // Requirement 6 (extra-strong teeth): the parse payload, Busy reason, unknown-function name,
        // and nested corruption payload each get a dedicated positive raw-display assertion plus
        // exclusion from their code's public message.
        assert!(
            parse_unexpected_token
                .to_string()
                .contains(DISPATCH_UT_EXPECTED),
            "Parse(UnexpectedToken): raw Display must contain the secret expected-string"
        );
        assert!(
            !parse_unexpected_token
                .code()
                .public_message()
                .contains(DISPATCH_UT_EXPECTED),
            "Parse(UnexpectedToken): public_message() must not leak the secret expected-string"
        );
        assert!(
            storage_busy.to_string().contains(DISPATCH_BUSY_SECRET),
            "Storage(Busy): raw Display must contain the secret reason"
        );
        assert!(
            !storage_busy
                .code()
                .public_message()
                .contains(DISPATCH_BUSY_SECRET),
            "Storage(Busy): public_message() must not leak the secret reason"
        );
        assert!(
            prepare_bind_unknown_function
                .to_string()
                .contains(DISPATCH_UF_NAME),
            "Prepare(Bind(UnknownFunction)): raw Display must contain the secret name"
        );
        assert!(
            !prepare_bind_unknown_function
                .code()
                .public_message()
                .contains(DISPATCH_UF_NAME),
            "Prepare(Bind(UnknownFunction)): public_message() must not leak the secret name"
        );
        assert!(
            prepare_bind_storage_corrupt
                .to_string()
                .contains(DISPATCH_CORRUPT_SECRET),
            "Prepare(Bind(Storage(Corrupt))): raw Display must contain the nested secret payload"
        );
        assert!(
            !prepare_bind_storage_corrupt
                .code()
                .public_message()
                .contains(DISPATCH_CORRUPT_SECRET),
            "Prepare(Bind(Storage(Corrupt))): public_message() must not leak the nested secret \
         payload"
        );

        // Requirement 7: the explicit first-hop standard source for all three outer variants, with
        // full-payload agreement against the structural match above (never a partial reassertion).
        let parse_source = Error::source(&parse_unexpected_token)
            .unwrap_or_else(|| panic!("Parse(UnexpectedToken): expected a standard source"));
        let parse_downcast = parse_source
            .downcast_ref::<ParseError>()
            .unwrap_or_else(|| {
                panic!("Parse(UnexpectedToken): source must downcast to ParseError")
            });
        match parse_downcast {
            ParseError::UnexpectedToken {
                expected,
                found,
                span,
            } => {
                assert_eq!(
                    expected, DISPATCH_UT_EXPECTED,
                    "first-hop downcast: expected mismatch"
                );
                assert_eq!(
                    *found,
                    TokenKind::Ident(DISPATCH_UT_FOUND.to_string()),
                    "first-hop downcast: found mismatch"
                );
                assert_eq!(*span, DISPATCH_UT_SPAN, "first-hop downcast: span mismatch");
            }
            other => panic!("expected ParseError::UnexpectedToken, got {other:?}"),
        }
        // Requirement 9: a leaf ParseError variant (no #[source]/#[from]) reports no further source.
        assert!(
            Error::source(parse_downcast).is_none(),
            "Parse(UnexpectedToken): the downcast ParseError leaf must report no further source"
        );

        let storage_source = Error::source(&storage_resource)
            .unwrap_or_else(|| panic!("Storage(Resource): expected a standard source"));
        let storage_downcast = storage_source
            .downcast_ref::<StorageError>()
            .unwrap_or_else(|| panic!("Storage(Resource): source must downcast to StorageError"));
        match storage_downcast {
            StorageError::Resource(rl) => {
                assert_eq!(
                    rl.owner, DISPATCH_RES_OWNER,
                    "first-hop downcast: owner mismatch"
                );
                assert_eq!(
                    rl.requested, DISPATCH_RES_REQUESTED,
                    "first-hop downcast: requested mismatch"
                );
                assert_eq!(
                    rl.in_use, DISPATCH_RES_IN_USE,
                    "first-hop downcast: in_use mismatch"
                );
                assert_eq!(rl.cap, DISPATCH_RES_CAP, "first-hop downcast: cap mismatch");
            }
            other => panic!("expected StorageError::Resource, got {other:?}"),
        }
        // Requirement 9: StorageError::Resource is transparent, forwarding to ResourceLimit's own
        // (None) source -- not an invented extra downcast hop.
        assert!(
        Error::source(storage_downcast).is_none(),
        "Storage(Resource): the downcast StorageError leaf's transparent source() must forward \
         to ResourceLimit's own None source"
    );

        // Requirement 7/8: Dispatch->Prepare(Bind(UnknownFunction)) first-hop downcasts to
        // PrepareError, then its own explicit #[source] exposes the meaningful second-hop BindError.
        let prep_uf_source = Error::source(&prepare_bind_unknown_function).unwrap_or_else(|| {
            panic!("Prepare(Bind(UnknownFunction)): expected a standard source")
        });
        let prep_uf_downcast = prep_uf_source
            .downcast_ref::<PrepareError>()
            .unwrap_or_else(|| {
                panic!("Prepare(Bind(UnknownFunction)): source must downcast to PrepareError")
            });
        assert!(
            matches!(prep_uf_downcast, PrepareError::Bind(_)),
            "Prepare(Bind(UnknownFunction)): first-hop downcast must be PrepareError::Bind"
        );
        let bind_uf_source = Error::source(prep_uf_downcast).unwrap_or_else(|| {
            panic!("Prepare(Bind(UnknownFunction)): expected a second-hop standard source")
        });
        let bind_uf_downcast = bind_uf_source
            .downcast_ref::<BindError>()
            .unwrap_or_else(|| {
                panic!(
                    "Prepare(Bind(UnknownFunction)): second-hop source must downcast to BindError"
                )
            });
        match bind_uf_downcast {
            BindError::UnknownFunction { name, span } => {
                assert_eq!(name, DISPATCH_UF_NAME, "second-hop downcast: name mismatch");
                assert_eq!(
                    *span, DISPATCH_UF_SPAN,
                    "second-hop downcast: span mismatch"
                );
            }
            other => panic!("expected BindError::UnknownFunction, got {other:?}"),
        }
        assert!(
            Error::source(bind_uf_downcast).is_none(),
            "Prepare(Bind(UnknownFunction)): the second-hop BindError leaf must report no further \
         source"
        );

        // Requirement 7/8/9: Dispatch->Prepare(Bind(Storage(Corrupt))) first-hop downcasts to
        // PrepareError, then its explicit #[source] exposes the second-hop BindError::Storage, whose
        // own source() is None (transparent, forwarding to the Corrupt leaf's own None source) even
        // though the nested StorageError::Corrupt payload remains structurally reachable.
        let prep_corrupt_source =
            Error::source(&prepare_bind_storage_corrupt).unwrap_or_else(|| {
                panic!("Prepare(Bind(Storage(Corrupt))): expected a standard source")
            });
        let prep_corrupt_downcast = prep_corrupt_source
            .downcast_ref::<PrepareError>()
            .unwrap_or_else(|| {
                panic!("Prepare(Bind(Storage(Corrupt))): source must downcast to PrepareError")
            });
        assert!(
            matches!(prep_corrupt_downcast, PrepareError::Bind(_)),
            "Prepare(Bind(Storage(Corrupt))): first-hop downcast must be PrepareError::Bind"
        );
        let bind_corrupt_source = Error::source(prep_corrupt_downcast).unwrap_or_else(|| {
            panic!("Prepare(Bind(Storage(Corrupt))): expected a second-hop standard source")
        });
        let bind_corrupt_downcast = bind_corrupt_source
            .downcast_ref::<BindError>()
            .unwrap_or_else(|| {
                panic!(
                    "Prepare(Bind(Storage(Corrupt))): second-hop source must downcast to BindError"
                )
            });
        match bind_corrupt_downcast {
            BindError::Storage(StorageError::Corrupt(payload)) => {
                assert_eq!(
                    payload, DISPATCH_CORRUPT_SECRET,
                    "second-hop downcast: nested payload mismatch"
                );
            }
            other => panic!("expected BindError::Storage(StorageError::Corrupt), got {other:?}"),
        }
        assert!(
        Error::source(bind_corrupt_downcast).is_none(),
        "Prepare(Bind(Storage(Corrupt))): BindError::Storage's transparent source() forwards to \
         StorageError::Corrupt's own None source"
    );

        // Requirement 7/8: Dispatch->Prepare(Storage(Cancelled)) first-hop downcasts to PrepareError,
        // then its own explicit #[source] exposes the meaningful second-hop StorageError.
        let prep_cancelled_source = Error::source(&prepare_storage_cancelled)
            .unwrap_or_else(|| panic!("Prepare(Storage(Cancelled)): expected a standard source"));
        let prep_cancelled_downcast = prep_cancelled_source
            .downcast_ref::<PrepareError>()
            .unwrap_or_else(|| {
                panic!("Prepare(Storage(Cancelled)): source must downcast to PrepareError")
            });
        assert!(
            matches!(prep_cancelled_downcast, PrepareError::Storage(_)),
            "Prepare(Storage(Cancelled)): first-hop downcast must be PrepareError::Storage"
        );
        let storage_cancelled_source =
            Error::source(prep_cancelled_downcast).unwrap_or_else(|| {
                panic!("Prepare(Storage(Cancelled)): expected a second-hop standard source")
            });
        let storage_cancelled_downcast = storage_cancelled_source
            .downcast_ref::<StorageError>()
            .unwrap_or_else(|| {
                panic!(
                    "Prepare(Storage(Cancelled)): second-hop source must downcast to StorageError"
                )
            });
        assert!(
            matches!(storage_cancelled_downcast, StorageError::Cancelled),
            "Prepare(Storage(Cancelled)): second-hop downcast must be StorageError::Cancelled"
        );
        assert!(
            Error::source(storage_cancelled_downcast).is_none(),
            "Prepare(Storage(Cancelled)): the second-hop StorageError leaf must report no further \
         source"
        );
    }

    /// Independent, no-wildcard variant tagging of every `ExecError` variant — a test-only
    /// discriminant, never a duplicate of the production `ErrorCode` mapping.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum ExecVariantTag {
        UnknownParameter,
        InvalidSkipLimit,
        Unsupported,
        DdlRequiresAutoCommit,
        Traverse,
        Storage,
        Index,
    }

    fn exec_error_variant_tag(err: &ExecError) -> ExecVariantTag {
        match err {
            ExecError::UnknownParameter(_) => ExecVariantTag::UnknownParameter,
            ExecError::InvalidSkipLimit(_) => ExecVariantTag::InvalidSkipLimit,
            ExecError::Unsupported(_) | ExecError::HiddenSortName(_) => ExecVariantTag::Unsupported,
            ExecError::DdlRequiresAutoCommit => ExecVariantTag::DdlRequiresAutoCommit,
            ExecError::Traverse(_) => ExecVariantTag::Traverse,
            ExecError::Storage(_) => ExecVariantTag::Storage,
            ExecError::Index(_) => ExecVariantTag::Index,
        }
    }

    const EXEC_UP_NAME: &str = "SECRET-05e3f-unknown-parameter-1a2b";
    const EXEC_ISL_VALUE: &str = "SECRET-05e3f-invalid-skip-limit-3c4d";
    const EXEC_UNSUPPORTED_TEXT: &str = "SECRET-05e3f-unsupported-shape-5e6f";
    /// A raw-only phrase from `DdlRequiresAutoCommit`'s Display text -- deliberately not the shared
    /// "auto-commit" substring, which also legitimately appears in `ErrorCode::DdlRequiresAutoCommit`'s
    /// sanitized `public_message()` ("Index DDL requires auto-commit.").
    const EXEC_DDL_MARKER: &str = "use execute_ddl";
    const EXEC_WTL_SECRET: &str = "SECRET-05e3f-write-too-large-7a8b";
    const EXEC_NHE_NODE_ID: NodeId = NodeId(7654321);
    const EXEC_BUSY_SECRET: &str = "SECRET-05e3f-nested-busy-9c1d";
    const EXEC_CORRUPT_SECRET: &str = "SECRET-05e3f-storage-corrupt-2e3f";
    const EXEC_RES_OWNER: MemoryOwner = MemoryOwner::DetachStaging;
    const EXEC_RES_REQUESTED: usize = 424242;
    const EXEC_RES_IN_USE: usize = 131313;
    const EXEC_RES_CAP: usize = 999999;

    /// Phase 5 Slice 05e3f gate: `ExecError` is the sixth and final query-owned exhaustive stable-code
    /// mapping. `UnknownParameter`/`InvalidSkipLimit`/`Unsupported`/`DdlRequiresAutoCommit` are direct,
    /// payload-independent classifications; `Traverse`/`Storage`/`Index` delegate structurally to their
    /// typed source's own `code()` (which may itself further delegate through `Topology`/`Storage`).
    #[test]
    fn exec_error_codes_are_exhaustive_and_delegate_typed_sources() {
        let unknown_parameter = ExecError::UnknownParameter(EXEC_UP_NAME.to_string());
        let invalid_skip_limit =
            ExecError::InvalidSkipLimit(Value::Str(EXEC_ISL_VALUE.to_string()));
        let unsupported = ExecError::Unsupported(EXEC_UNSUPPORTED_TEXT);
        let ddl_requires_auto_commit = ExecError::DdlRequiresAutoCommit;
        let traverse_write_too_large =
            ExecError::Traverse(TraverseError::WriteTooLarge(EXEC_WTL_SECRET.to_string()));
        let traverse_node_has_edges =
            ExecError::Traverse(TraverseError::NodeHasEdges(EXEC_NHE_NODE_ID));

        // Cases 7-9: construct through the real `From<TraverseError>`, `From<StorageError>`, and
        // `From<IndexError>` conversions into `ExecError`, never by duplicating/inventing a conversion.
        let nested_topology_busy = TopologyError::Storage(StorageError::Busy {
            reason: EXEC_BUSY_SECRET.to_string(),
        });
        let nested_traverse_topology: TraverseError = TraverseError::Topology(nested_topology_busy);
        let traverse_topology_storage_busy: ExecError = nested_traverse_topology.into();

        let nested_storage_corrupt = StorageError::Corrupt(EXEC_CORRUPT_SECRET.to_string());
        let storage_corrupt: ExecError = nested_storage_corrupt.into();

        let nested_index_storage_resource =
            IndexError::Storage(StorageError::Resource(ResourceLimit {
                owner: EXEC_RES_OWNER,
                requested: EXEC_RES_REQUESTED,
                in_use: EXEC_RES_IN_USE,
                cap: EXEC_RES_CAP,
            }));
        let index_storage_resource: ExecError = nested_index_storage_resource.into();

        // Requirement 3: structurally destructure every case and assert its complete typed inner
        // variant/payload survives unchanged.
        match &unknown_parameter {
            ExecError::UnknownParameter(name) => {
                assert_eq!(name, EXEC_UP_NAME, "UnknownParameter: name mismatch");
            }
            other => panic!("expected ExecError::UnknownParameter, got {other:?}"),
        }
        match &invalid_skip_limit {
            ExecError::InvalidSkipLimit(Value::Str(value)) => {
                assert_eq!(value, EXEC_ISL_VALUE, "InvalidSkipLimit: value mismatch");
            }
            other => panic!("expected ExecError::InvalidSkipLimit(Value::Str), got {other:?}"),
        }
        match &unsupported {
            ExecError::Unsupported(text) => {
                assert_eq!(*text, EXEC_UNSUPPORTED_TEXT, "Unsupported: text mismatch");
            }
            other => panic!("expected ExecError::Unsupported, got {other:?}"),
        }
        match &ddl_requires_auto_commit {
            ExecError::DdlRequiresAutoCommit => {}
            other => panic!("expected ExecError::DdlRequiresAutoCommit, got {other:?}"),
        }
        match &traverse_write_too_large {
            ExecError::Traverse(TraverseError::WriteTooLarge(payload)) => {
                assert_eq!(
                    payload, EXEC_WTL_SECRET,
                    "Traverse(WriteTooLarge): payload mismatch"
                );
            }
            other => {
                panic!("expected ExecError::Traverse(TraverseError::WriteTooLarge), got {other:?}")
            }
        }
        match &traverse_node_has_edges {
            ExecError::Traverse(TraverseError::NodeHasEdges(node_id)) => {
                assert_eq!(
                    *node_id, EXEC_NHE_NODE_ID,
                    "Traverse(NodeHasEdges): node id mismatch"
                );
            }
            other => {
                panic!("expected ExecError::Traverse(TraverseError::NodeHasEdges), got {other:?}")
            }
        }
        // The deepest case: the complete four-level structural path.
        match &traverse_topology_storage_busy {
            ExecError::Traverse(TraverseError::Topology(TopologyError::Storage(
                StorageError::Busy { reason },
            ))) => {
                assert_eq!(
                    reason, EXEC_BUSY_SECRET,
                    "Traverse(Topology(Storage(Busy))): reason mismatch"
                );
            }
            other => panic!(
                "expected ExecError::Traverse(TraverseError::Topology(TopologyError::Storage(\
             StorageError::Busy))), got {other:?}"
            ),
        }
        match &storage_corrupt {
            ExecError::Storage(StorageError::Corrupt(payload)) => {
                assert_eq!(
                    payload, EXEC_CORRUPT_SECRET,
                    "Storage(Corrupt): payload mismatch"
                );
            }
            other => panic!("expected ExecError::Storage(StorageError::Corrupt), got {other:?}"),
        }
        match &index_storage_resource {
            ExecError::Index(IndexError::Storage(StorageError::Resource(rl))) => {
                assert_eq!(
                    rl.owner, EXEC_RES_OWNER,
                    "Index(Storage(Resource)): owner mismatch"
                );
                assert_eq!(
                    rl.requested, EXEC_RES_REQUESTED,
                    "Index(Storage(Resource)): requested mismatch"
                );
                assert_eq!(
                    rl.in_use, EXEC_RES_IN_USE,
                    "Index(Storage(Resource)): in_use mismatch"
                );
                assert_eq!(
                    rl.cap, EXEC_RES_CAP,
                    "Index(Storage(Resource)): cap mismatch"
                );
            }
            other => panic!(
            "expected ExecError::Index(IndexError::Storage(StorageError::Resource)), got {other:?}"
        ),
        }

        let cases: [(&str, &ExecError, ExecVariantTag, ErrorCode, Vec<String>); 9] = [
            (
                "UnknownParameter",
                &unknown_parameter,
                ExecVariantTag::UnknownParameter,
                ErrorCode::UnknownParameter,
                vec![EXEC_UP_NAME.to_string()],
            ),
            (
                "InvalidSkipLimit",
                &invalid_skip_limit,
                ExecVariantTag::InvalidSkipLimit,
                ErrorCode::InvalidArgument,
                vec![EXEC_ISL_VALUE.to_string()],
            ),
            (
                "Unsupported",
                &unsupported,
                ExecVariantTag::Unsupported,
                ErrorCode::UnsupportedStatement,
                vec![EXEC_UNSUPPORTED_TEXT.to_string()],
            ),
            (
                "DdlRequiresAutoCommit",
                &ddl_requires_auto_commit,
                ExecVariantTag::DdlRequiresAutoCommit,
                ErrorCode::DdlRequiresAutoCommit,
                vec![EXEC_DDL_MARKER.to_string()],
            ),
            (
                "Traverse(WriteTooLarge)",
                &traverse_write_too_large,
                ExecVariantTag::Traverse,
                ErrorCode::WriteTooLarge,
                vec![EXEC_WTL_SECRET.to_string()],
            ),
            (
                "Traverse(NodeHasEdges)",
                &traverse_node_has_edges,
                ExecVariantTag::Traverse,
                ErrorCode::NodeHasEdges,
                vec![EXEC_NHE_NODE_ID.0.to_string()],
            ),
            (
                "Traverse(Topology(Storage(Busy)))",
                &traverse_topology_storage_busy,
                ExecVariantTag::Traverse,
                ErrorCode::Busy,
                vec![EXEC_BUSY_SECRET.to_string()],
            ),
            (
                "Storage(Corrupt)",
                &storage_corrupt,
                ExecVariantTag::Storage,
                ErrorCode::Corruption,
                vec![EXEC_CORRUPT_SECRET.to_string()],
            ),
            (
                "Index(Storage(Resource))",
                &index_storage_resource,
                ExecVariantTag::Index,
                ErrorCode::ResourceLimit,
                vec![
                    EXEC_RES_REQUESTED.to_string(),
                    EXEC_RES_IN_USE.to_string(),
                    EXEC_RES_CAP.to_string(),
                ],
            ),
        ];

        let mut code_counts: HashMap<ErrorCode, usize> = HashMap::new();
        for (name, err, expected_tag, expected_code, markers) in &cases {
            let context = format!("case={name}");

            assert_eq!(
                exec_error_variant_tag(err),
                *expected_tag,
                "{context}: variant tag mismatch"
            );

            let code = err.code();
            assert_eq!(
                code, *expected_code,
                "{context}: ExecError::code() must be the literal expected code"
            );
            *code_counts.entry(code).or_insert(0) += 1;

            let raw = err.to_string();
            let public = code.public_message();
            for marker in markers {
                assert!(
                    raw.contains(marker.as_str()),
                    "{context}: raw Display must contain marker `{marker}` (else this test has no \
                 teeth), got `{raw}`"
                );
                assert!(
                    !public.contains(marker.as_str()),
                    "{context}: public_message() must not leak marker `{marker}`, got `{public}`"
                );
            }
        }

        // Requirement 4: the exact nine-case distribution.
        assert_eq!(
            code_counts.len(),
            9,
            "exactly nine distinct code kinds must appear across the nine ExecError cases"
        );
        for expected in [
            ErrorCode::UnknownParameter,
            ErrorCode::InvalidArgument,
            ErrorCode::UnsupportedStatement,
            ErrorCode::DdlRequiresAutoCommit,
            ErrorCode::WriteTooLarge,
            ErrorCode::NodeHasEdges,
            ErrorCode::Busy,
            ErrorCode::Corruption,
            ErrorCode::ResourceLimit,
        ] {
            assert_eq!(
                code_counts.get(&expected).copied(),
                Some(1),
                "{expected:?} must appear exactly once across the nine ExecError cases"
            );
        }

        // Requirement 5 (extra-strong teeth): every secret/id/accounting marker gets a dedicated
        // positive raw-display assertion plus exclusion from its code's public message.
        assert!(
            unknown_parameter.to_string().contains(EXEC_UP_NAME),
            "UnknownParameter: raw Display must contain the secret name"
        );
        assert!(
            !unknown_parameter
                .code()
                .public_message()
                .contains(EXEC_UP_NAME),
            "UnknownParameter: public_message() must not leak the secret name"
        );
        assert!(
            invalid_skip_limit.to_string().contains(EXEC_ISL_VALUE),
            "InvalidSkipLimit: raw Display must contain the secret value"
        );
        assert!(
            !invalid_skip_limit
                .code()
                .public_message()
                .contains(EXEC_ISL_VALUE),
            "InvalidSkipLimit: public_message() must not leak the secret value"
        );
        assert!(
            unsupported.to_string().contains(EXEC_UNSUPPORTED_TEXT),
            "Unsupported: raw Display must contain the secret shape text"
        );
        assert!(
            !unsupported
                .code()
                .public_message()
                .contains(EXEC_UNSUPPORTED_TEXT),
            "Unsupported: public_message() must not leak the secret shape text"
        );
        assert!(
            ddl_requires_auto_commit
                .to_string()
                .contains(EXEC_DDL_MARKER),
            "DdlRequiresAutoCommit: raw Display must contain the raw-only marker"
        );
        assert!(
            !ddl_requires_auto_commit
                .code()
                .public_message()
                .contains(EXEC_DDL_MARKER),
            "DdlRequiresAutoCommit: public_message() must not leak the raw-only marker"
        );
        assert!(
            traverse_write_too_large
                .to_string()
                .contains(EXEC_WTL_SECRET),
            "Traverse(WriteTooLarge): raw Display must contain the secret write-limit text"
        );
        assert!(
            !traverse_write_too_large
                .code()
                .public_message()
                .contains(EXEC_WTL_SECRET),
            "Traverse(WriteTooLarge): public_message() must not leak the secret write-limit text"
        );
        let nhe_marker = EXEC_NHE_NODE_ID.0.to_string();
        assert!(
            traverse_node_has_edges.to_string().contains(&nhe_marker),
            "Traverse(NodeHasEdges): raw Display must contain the distinctive node id"
        );
        assert!(
            !traverse_node_has_edges
                .code()
                .public_message()
                .contains(&nhe_marker),
            "Traverse(NodeHasEdges): public_message() must not leak the distinctive node id"
        );
        assert!(
            traverse_topology_storage_busy
                .to_string()
                .contains(EXEC_BUSY_SECRET),
            "Traverse(Topology(Storage(Busy))): raw Display must contain the secret reason"
        );
        assert!(
            !traverse_topology_storage_busy
                .code()
                .public_message()
                .contains(EXEC_BUSY_SECRET),
            "Traverse(Topology(Storage(Busy))): public_message() must not leak the secret reason"
        );
        assert!(
            storage_corrupt.to_string().contains(EXEC_CORRUPT_SECRET),
            "Storage(Corrupt): raw Display must contain the secret payload"
        );
        assert!(
            !storage_corrupt
                .code()
                .public_message()
                .contains(EXEC_CORRUPT_SECRET),
            "Storage(Corrupt): public_message() must not leak the secret payload"
        );
        let resource_raw = index_storage_resource.to_string();
        let resource_public = index_storage_resource.code().public_message();
        for marker in [
            EXEC_RES_REQUESTED.to_string(),
            EXEC_RES_IN_USE.to_string(),
            EXEC_RES_CAP.to_string(),
        ] {
            assert!(
                resource_raw.contains(&marker),
                "Index(Storage(Resource)): raw Display must contain accounting marker `{marker}`"
            );
            assert!(
                !resource_public.contains(&marker),
                "Index(Storage(Resource)): public_message() must not leak accounting marker \
             `{marker}`"
            );
        }

        // Requirement 6: InvalidSkipLimit's policy is payload-independent -- pinned via the
        // non-numeric Value::Str case above (never re-derived from the Value discriminant).
        assert_eq!(
        invalid_skip_limit.code(),
        ErrorCode::InvalidArgument,
        "InvalidSkipLimit must classify as InvalidArgument regardless of its Value discriminant"
    );

        // Requirement 7: direct outer variants (no #[source]/#[from] field) report no standard source.
        for (name, err) in [
            ("UnknownParameter", &unknown_parameter as &ExecError),
            ("InvalidSkipLimit", &invalid_skip_limit),
            ("Unsupported", &unsupported),
            ("DdlRequiresAutoCommit", &ddl_requires_auto_commit),
        ] {
            assert!(
                Error::source(err).is_none(),
                "{name}: direct ExecError variant must report no standard source"
            );
        }

        // Requirement 7: ExecError::Traverse is transparent, forwarding to the wrapped TraverseError's
        // own source() -- WriteTooLarge/NodeHasEdges are leaves with none, so both report None.
        assert!(
        Error::source(&traverse_write_too_large).is_none(),
        "Traverse(WriteTooLarge): the transparent wrapper forwards to the leaf's own None source"
    );
        assert!(
        Error::source(&traverse_node_has_edges).is_none(),
        "Traverse(NodeHasEdges): the transparent wrapper forwards to the leaf's own None source"
    );

        // Requirement 7/8: the nested Traverse->Topology->Storage case. ExecError::Traverse's own
        // transparency adds no hop (forwarding to TraverseError::Topology's own source()), so the
        // first standard source reached is TopologyError; a second .source() call on that downcast
        // reaches StorageError, skipping both transparent ExecError and TraverseError's Topology hop's
        // own transparency (Topology is not transparent, so this is a real, direct hop -- never an
        // invented one). Never attempt to downcast to TraverseError itself; that layer is skipped.
        let topology_source = Error::source(&traverse_topology_storage_busy).unwrap_or_else(|| {
            panic!("Traverse(Topology(Storage(Busy))): expected a standard source")
        });
        let topology_downcast = topology_source
            .downcast_ref::<TopologyError>()
            .unwrap_or_else(|| {
                panic!("Traverse(Topology(Storage(Busy))): source must downcast to TopologyError")
            });
        assert!(
            matches!(topology_downcast, TopologyError::Storage(_)),
            "Traverse(Topology(Storage(Busy))): first-hop downcast must be TopologyError::Storage"
        );
        let storage_source = Error::source(topology_downcast).unwrap_or_else(|| {
            panic!("Traverse(Topology(Storage(Busy))): expected a second-hop standard source")
        });
        let storage_downcast = storage_source.downcast_ref::<StorageError>().unwrap_or_else(|| {
        panic!("Traverse(Topology(Storage(Busy))): second-hop source must downcast to StorageError")
    });
        match storage_downcast {
            StorageError::Busy { reason } => {
                assert_eq!(
                    reason, EXEC_BUSY_SECRET,
                    "second-hop downcast: Busy reason mismatch"
                );
            }
            other => panic!("expected StorageError::Busy, got {other:?}"),
        }
        assert!(
            Error::source(storage_downcast).is_none(),
            "Traverse(Topology(Storage(Busy))): the second-hop StorageError leaf must report no \
         further source"
        );

        // Requirement 7: direct ExecError::Storage(StorageError::Corrupt(_)) -- the transparent outer
        // wrapper forwards to the Corrupt leaf's own None source, so no standard source is exposed.
        assert!(
        Error::source(&storage_corrupt).is_none(),
        "Storage(Corrupt): the transparent wrapper forwards to the Corrupt leaf's own None source"
    );

        // Requirement 7/8: ExecError::Index(IndexError::Storage(StorageError::Resource(_))). Index's
        // own transparency adds no hop (forwarding to IndexError::Storage's own source()), and
        // IndexError::Storage is a real, direct (non-transparent) hop, so the very first standard
        // source reached from the outer value is already StorageError -- skipping transparent
        // ExecError entirely, never inventing a downcast to IndexError itself.
        let resource_source = Error::source(&index_storage_resource)
            .unwrap_or_else(|| panic!("Index(Storage(Resource)): expected a standard source"));
        let resource_downcast = resource_source
            .downcast_ref::<StorageError>()
            .unwrap_or_else(|| {
                panic!("Index(Storage(Resource)): source must downcast to StorageError")
            });
        match resource_downcast {
            StorageError::Resource(rl) => {
                assert_eq!(
                    rl.owner, EXEC_RES_OWNER,
                    "first-hop downcast: owner mismatch"
                );
                assert_eq!(
                    rl.requested, EXEC_RES_REQUESTED,
                    "first-hop downcast: requested mismatch"
                );
                assert_eq!(
                    rl.in_use, EXEC_RES_IN_USE,
                    "first-hop downcast: in_use mismatch"
                );
                assert_eq!(rl.cap, EXEC_RES_CAP, "first-hop downcast: cap mismatch");
            }
            other => panic!("expected StorageError::Resource, got {other:?}"),
        }
        // StorageError::Resource is itself transparent, forwarding to ResourceLimit's own (None)
        // source -- a leaf struct with no #[source]/#[from] field, not an invented extra hop.
        assert!(
        Error::source(resource_downcast).is_none(),
        "Index(Storage(Resource)): the downcast StorageError's transparent source() must forward \
         to ResourceLimit's own None source"
    );
    }
}
