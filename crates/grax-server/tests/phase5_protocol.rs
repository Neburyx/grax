#[path = "../benches/phase5_protocol/mod.rs"]
mod harness;

mod phase5_protocol {
    //! Phase 5 Slice 21c protocol/read-scaling benchmark harness — integration-test crate root.
    //!
    //! This is the auto-discovered Cargo integration-test target ("T") that gives every non-timing helper
    //! in `crates/grax-server/benches/phase5_protocol/*.rs` a real, ordinary `cargo nextest`-runnable
    //! compilation path, alongside the bench target ("B",
    //! `crates/grax-server/benches/phase5_protocol.rs`) that consumes the same modules for real Criterion
    //! measurements. See `crates/grax-server/benches/phase5_protocol/mod.rs` for why both targets include
    //! the identical module tree.
    //!
    //! Every later 21c story adds its own focused `#[test]` here alongside its new harness module.

    #![forbid(unsafe_code)]

    use super::*;

    // Resolved relative to THIS file's own directory (`tests/`), so this reaches
    // `crates/grax-server/benches/phase5_protocol/mod.rs` — the exact same file the bench crate root
    // includes.

    #[test]
    fn current_thread_runtime_is_current_thread_flavor() {
        let rt = harness::runtime::current_thread_runtime();
        assert_eq!(
            rt.handle().runtime_flavor(),
            tokio::runtime::RuntimeFlavor::CurrentThread
        );
    }

    use harness::metadata::{MetadataError, ReproducibilityMetadata};

    /// One fully-populated record every "rejects an incomplete field" case starts from, breaking exactly
    /// one field at a time via struct-update syntax.
    fn complete_metadata() -> ReproducibilityMetadata {
        ReproducibilityMetadata {
            seed: 42,
            dataset_node_count: 100,
            dataset_edge_count: 200,
            store_cache_bytes: 1024,
            cache_state: "hot".to_owned(),
            indexes: vec!["Label0.prop0".to_owned()],
            service_config_fingerprint: 0xDEAD_BEEF,
            runtime_flavor: "CurrentThread".to_owned(),
            batch_size: 10,
            sample_count: 5,
            concurrency: 4,
            commit_id: "abc123".to_owned(),
            platform: "x86_64-linux, 8 logical CPUs".to_owned(),
            storage_medium: "nvme-ssd".to_owned(),
            dedicated_host_acknowledged: true,
        }
    }

    /// The governed one-release legacy spelling of `store_cache_bytes` (Phase R Slice 8k).
    const LEGACY_CACHE_KEY: &str = "redb_cache_bytes";

    /// Phase R Slice 8k: the producer serializes only `store_cache_bytes`, reads the governed legacy
    /// name for one release, and serde's shared field slot rejects both names together -- equal or
    /// not -- instead of silently preferring one.
    #[test]
    fn reproducibility_metadata_reads_the_governed_legacy_cache_key_for_one_release() {
        let serialized = serde_json::to_value(complete_metadata()).unwrap();
        assert_eq!(serialized["store_cache_bytes"], 1024);
        assert!(serialized.get(LEGACY_CACHE_KEY).is_none());
        let with_cache_keys = |entries: &[(&str, u64)]| {
            let mut value = serialized.clone();
            let object = value.as_object_mut().unwrap();
            object.remove("store_cache_bytes");
            for (key, cache_bytes) in entries {
                object.insert((*key).to_owned(), serde_json::json!(cache_bytes));
            }
            serde_json::from_value::<ReproducibilityMetadata>(value)
        };

        assert_eq!(
            with_cache_keys(&[("store_cache_bytes", 1024)]).unwrap(),
            complete_metadata()
        );
        assert_eq!(
            with_cache_keys(&[(LEGACY_CACHE_KEY, 1024)]).unwrap(),
            complete_metadata()
        );
        for (canonical, legacy) in [(1024, 1024), (1024, 2048)] {
            let error =
                with_cache_keys(&[("store_cache_bytes", canonical), (LEGACY_CACHE_KEY, legacy)])
                    .unwrap_err()
                    .to_string();
            assert!(
                error.contains("duplicate field `store_cache_bytes`"),
                "{error}"
            );
        }
        let error = with_cache_keys(&[]).unwrap_err().to_string();
        assert!(
            error.contains("missing field `store_cache_bytes`"),
            "{error}"
        );
        assert!(with_cache_keys(&[("store_cache_bytes", 1024), ("store_cache_mib", 1)]).is_err());
        assert_eq!(
            with_cache_keys(&[(LEGACY_CACHE_KEY, 0)])
                .unwrap()
                .validate(),
            Err(MetadataError::ZeroCacheBytes)
        );
    }

    #[test]
    fn reproducibility_metadata_accepts_a_complete_record() {
        // Also proves `seed`/`service_config_fingerprint` are genuinely stored and readable — neither is
        // checked by `validate()` itself (every `u64` bit pattern is a legitimate value for both), so this
        // round-trip is their only exercise.
        let record = complete_metadata();
        assert_eq!(record.seed, 42);
        assert_eq!(record.service_config_fingerprint, 0xDEAD_BEEF);
        assert_eq!(record.validate(), Ok(()));
    }

    #[test]
    fn reproducibility_metadata_accepts_either_cache_state_spelling() {
        // `"hot"` is covered by `complete_metadata()`'s default in the test above; this proves the OTHER
        // legitimate value (`spec/perf-contract.md` §3's "larger-than-cache") validates equally, so
        // `validate()`'s cache-state check is genuinely a free-text non-empty check, not one that happens
        // to accept only whichever spelling this story's own placeholder record uses.
        let record = ReproducibilityMetadata {
            cache_state: "larger-than-cache".to_owned(),
            ..complete_metadata()
        };
        assert_eq!(record.validate(), Ok(()));
    }

    #[test]
    fn current_commit_id_and_platform_are_non_empty() {
        assert!(!harness::metadata::current_commit_id().trim().is_empty());
        let platform = harness::metadata::current_platform();
        assert!(!platform.trim().is_empty());
        assert!(platform.contains("logical CPUs"));
    }

    #[test]
    fn reproducibility_metadata_rejects_each_incomplete_field() {
        let cases: Vec<(&str, ReproducibilityMetadata, MetadataError)> = vec![
            (
                "zero dataset node count",
                ReproducibilityMetadata {
                    dataset_node_count: 0,
                    ..complete_metadata()
                },
                MetadataError::EmptyDataset,
            ),
            (
                "zero dataset edge count",
                ReproducibilityMetadata {
                    dataset_edge_count: 0,
                    ..complete_metadata()
                },
                MetadataError::EmptyDataset,
            ),
            (
                "empty indexes",
                ReproducibilityMetadata {
                    indexes: vec![],
                    ..complete_metadata()
                },
                MetadataError::NoIndexes,
            ),
            (
                "blank index identifier",
                ReproducibilityMetadata {
                    indexes: vec!["   ".to_owned()],
                    ..complete_metadata()
                },
                MetadataError::BlankIndexIdentifier,
            ),
            (
                "empty cache state",
                ReproducibilityMetadata {
                    cache_state: String::new(),
                    ..complete_metadata()
                },
                MetadataError::MissingCacheState,
            ),
            (
                "zero recorded cache bytes",
                ReproducibilityMetadata {
                    store_cache_bytes: 0,
                    ..complete_metadata()
                },
                MetadataError::ZeroCacheBytes,
            ),
            (
                "empty runtime flavor",
                ReproducibilityMetadata {
                    runtime_flavor: String::new(),
                    ..complete_metadata()
                },
                MetadataError::MissingRuntimeFlavor,
            ),
            (
                "zero batch size",
                ReproducibilityMetadata {
                    batch_size: 0,
                    ..complete_metadata()
                },
                MetadataError::ZeroBatchSize,
            ),
            (
                "zero sample count",
                ReproducibilityMetadata {
                    sample_count: 0,
                    ..complete_metadata()
                },
                MetadataError::ZeroSampleCount,
            ),
            (
                "zero concurrency",
                ReproducibilityMetadata {
                    concurrency: 0,
                    ..complete_metadata()
                },
                MetadataError::ZeroConcurrency,
            ),
            (
                "whitespace-only commit id",
                ReproducibilityMetadata {
                    commit_id: "   ".to_owned(),
                    ..complete_metadata()
                },
                MetadataError::MissingCommitId,
            ),
            (
                "empty platform",
                ReproducibilityMetadata {
                    platform: String::new(),
                    ..complete_metadata()
                },
                MetadataError::MissingPlatform,
            ),
            (
                "empty storage medium",
                ReproducibilityMetadata {
                    storage_medium: String::new(),
                    ..complete_metadata()
                },
                MetadataError::MissingStorageMedium,
            ),
        ];
        for (label, record, expected) in cases {
            assert_eq!(record.validate(), Err(expected), "case: {label}");
        }
    }

    use harness::run_mode::{
        classify_current_run_mode, classify_run_mode, RunMode, OVERRIDE_FLAGS,
    };

    fn args(items: &[&str]) -> Vec<String> {
        items.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn classify_run_mode_is_developer_smoke_with_no_args() {
        assert_eq!(classify_run_mode(&args(&[]), None), RunMode::DeveloperSmoke);
    }

    #[test]
    fn classify_run_mode_is_developer_smoke_for_every_override_flag_alone() {
        // Exhaustive over the real, shared `OVERRIDE_FLAGS` list (not a hand-duplicated copy), so a future
        // addition to that list is automatically covered here too. `--bench` is included so the override
        // flag itself (not a missing `--bench` marker) is the isolated reason for `DeveloperSmoke`.
        for flag in OVERRIDE_FLAGS {
            assert_eq!(
                classify_run_mode(&args(&["--bench", flag]), None),
                RunMode::DeveloperSmoke,
                "flag: {flag}"
            );
        }
    }

    #[test]
    fn classify_run_mode_is_developer_smoke_when_any_override_flag_overrides_baseline() {
        // Every override flag wins even alongside a `p5`-named baseline flag and an explicit
        // acknowledgment — none of `--test`/`--quick`/`--list`/`--profile-time`/`--ignored` conflicts with
        // `--save-baseline` at the Criterion CLI level (verified against the vendored Criterion source), so
        // a real invocation combining any of them with `--save-baseline p5` is possible and must still
        // classify as non-authoritative.
        for flag in OVERRIDE_FLAGS {
            assert_eq!(
                classify_run_mode(
                    &args(&["--bench", flag, "--save-baseline", "p5"]),
                    Some("1")
                ),
                RunMode::DeveloperSmoke,
                "flag: {flag}"
            );
        }
    }

    #[test]
    fn classify_run_mode_recognizes_attached_value_profile_time() {
        // `clap` (Criterion's CLI parser) accepts a value-taking flag as either `--flag value` or the
        // attached `--flag=value` form — `--profile-time` is the one `OVERRIDE_FLAGS` entry that takes a
        // value, so a real `--profile-time=5` invocation must be recognized too, not just `--profile-time
        // 5`.
        assert_eq!(
            classify_run_mode(
                &args(&["--bench", "--profile-time=5", "--save-baseline", "p5"]),
                Some("1")
            ),
            RunMode::DeveloperSmoke
        );
    }

    #[test]
    fn classify_run_mode_is_developer_smoke_without_bench_marker() {
        // Criterion's own mode selection forces `Mode::Test` whenever Cargo's `--bench` marker is absent —
        // confirmed empirically: `cargo test -p grax-server --bench phase5_protocol` invokes the compiled
        // binary with NEITHER `--bench` NOR `--test` in its real argv, yet Criterion still runs in
        // `Mode::Test`. A `--save-baseline p5` invocation missing `--bench` must therefore still classify as
        // `DeveloperSmoke`, even with acknowledgment.
        assert_eq!(
            classify_run_mode(&args(&["--save-baseline", "p5"]), Some("1")),
            RunMode::DeveloperSmoke
        );
    }

    #[test]
    fn classify_run_mode_ignores_bench_marker_after_end_of_options() {
        // `clap` treats a bare `--` as the end-of-options marker; every token after it is Criterion's
        // positional `FILTER` text, never a real flag. A `--bench` placed there is NEVER seen by Criterion
        // as its bench marker (Criterion would still select `Mode::Test`), so this classifier must not be
        // fooled into treating it as present either.
        assert_eq!(
            classify_run_mode(
                &args(&["--save-baseline", "p5", "--", "--bench"]),
                Some("1")
            ),
            RunMode::DeveloperSmoke
        );
    }

    #[test]
    fn classify_run_mode_ignores_override_flags_after_end_of_options() {
        // The complementary positive case: an override-flag-shaped token placed after `--` is never seen
        // by Criterion as that flag — it is only positional `FILTER` text.
        //
        // **21c-S34 deliberately CHANGED this case's verdict.** It previously asserted `NamedBaseline`,
        // because a filter was not yet disqualifying. It now asserts `DeveloperSmoke` — not because
        // `--test` is treated as an override flag (it still is not; that is the property this test
        // guards), but because the token is FILTER text, and a filtered run measures only some benchmarks
        // and so can never be authoritative. The new verdict is strictly more conservative than the old
        // one, and the case below pins the distinction: the same invocation with an EMPTY end-of-options
        // tail still qualifies, proving the disqualification comes from the filter text and not from the
        // `--` marker or from misreading `--test`.
        assert_eq!(
            classify_run_mode(
                &args(&["--bench", "--save-baseline", "p5", "--", "--test"]),
                Some("1")
            ),
            RunMode::DeveloperSmoke
        );

        // A bare `--` with nothing after it supplies no filter, so the run still qualifies. This is what
        // proves the rule above keys on the presence of filter TEXT rather than on the marker itself.
        assert_eq!(
            classify_run_mode(
                &args(&["--bench", "--save-baseline", "p5", "--"]),
                Some("1")
            ),
            RunMode::NamedBaseline {
                baseline: "p5".to_owned(),
                dedicated_host_acknowledged: true,
            }
        );
    }

    #[test]
    fn classify_run_mode_is_developer_smoke_when_a_positional_filter_is_supplied() {
        // 21c-S34's own acceptance criterion. A positional `FILTER` restricts Criterion's official
        // measurement to the benchmarks whose IDs match it, while every producer still runs and would
        // still durably publish — making a PARTIAL run's evidence indistinguishable from a complete run's.
        // The filter must therefore beat `--save-baseline p5` plus a dedicated-host acknowledgment, just
        // as the override flags already do.
        assert_eq!(
            classify_run_mode(
                &args(&[
                    "--bench",
                    "--save-baseline",
                    "p5",
                    "hf1_indexed_point_lookup"
                ]),
                Some("1")
            ),
            RunMode::DeveloperSmoke
        );
        assert!(!classify_run_mode(
            &args(&[
                "--bench",
                "--save-baseline",
                "p5",
                "hf1_indexed_point_lookup"
            ]),
            Some("1")
        )
        .is_p5_dedicated_host_candidate());

        // Position must not matter: a filter placed BEFORE the baseline flag disqualifies identically.
        assert_eq!(
            classify_run_mode(
                &args(&[
                    "--bench",
                    "hf1_indexed_point_lookup",
                    "--save-baseline",
                    "p5"
                ]),
                Some("1")
            ),
            RunMode::DeveloperSmoke
        );

        // A LONE DASH is a positional, not a flag (round-1 review finding): `clap` falls through to
        // positional handling when a short-option parse yields no argument ("Is a single dash `-`, try
        // positional." in `clap_builder`'s own parser), so Criterion really does take this as `FILTER`.
        // Treating it as a flag would have let a genuinely filtered run claim authority.
        assert_eq!(
            classify_run_mode(&args(&["--bench", "--save-baseline", "p5", "-"]), Some("1")),
            RunMode::DeveloperSmoke
        );
    }

    #[test]
    fn classify_run_mode_does_not_mistake_option_values_for_a_positional_filter() {
        // The load-bearing precision requirement (21c-S34). Every one of these tokens is a value-taking
        // Criterion option's VALUE, not a filter, so a legitimately tuned dedicated-host run must still
        // qualify. Getting this wrong would disqualify every real `p5` invocation that sets any knob.
        //
        // Covers the separate form, both long and short spellings, and a value that is itself
        // flag-shaped-adjacent (a bare number, which a naive positional scan would treat as a filter).
        assert_eq!(
            classify_run_mode(
                &args(&[
                    "--bench",
                    "--save-baseline",
                    "p5",
                    "--measurement-time",
                    "30",
                    "--sample-size",
                    "10",
                    "--nresamples",
                    "1000",
                    "--noise-threshold",
                    "0.05",
                    "-c",
                    "never",
                ]),
                Some("1")
            ),
            RunMode::NamedBaseline {
                baseline: "p5".to_owned(),
                dedicated_host_acknowledged: true,
            }
        );

        // The attached `=` form carries its value inside one token and consumes nothing after it, so it
        // must not cause the FOLLOWING legitimate flag to be skipped and misread either.
        assert_eq!(
            classify_run_mode(
                &args(&["--bench", "--measurement-time=30", "--save-baseline=p5"]),
                Some("1")
            ),
            RunMode::NamedBaseline {
                baseline: "p5".to_owned(),
                dedicated_host_acknowledged: true,
            }
        );

        // `--colour` is Criterion's HIDDEN `.alias("colour")` on `--color` (round-1 review finding). It is
        // a real, accepted, value-taking spelling, so omitting it would make `never` look like a filter
        // and wrongly disqualify a legitimate UNFILTERED run.
        assert_eq!(
            classify_run_mode(
                &args(&["--bench", "--save-baseline", "p5", "--colour", "never"]),
                Some("1")
            ),
            RunMode::NamedBaseline {
                baseline: "p5".to_owned(),
                dedicated_host_acknowledged: true,
            }
        );

        // GROUPED short options (round-1 review finding): `clap` accepts `-vc never`, where `-v` is
        // value-less and `-c` still consumes `never`. An exact whole-token lookup would miss the `-c` and
        // mistake `never` for a filter.
        assert_eq!(
            classify_run_mode(
                &args(&["--bench", "--save-baseline", "p5", "-vc", "never"]),
                Some("1")
            ),
            RunMode::NamedBaseline {
                baseline: "p5".to_owned(),
                dedicated_host_acknowledged: true,
            }
        );

        // The complementary grouped form: `-cnever` carries its value INSIDE the token, so nothing after
        // it is consumed — the following `--bench` must still be seen as the marker it is.
        assert_eq!(
            classify_run_mode(
                &args(&["-cnever", "--bench", "--save-baseline", "p5"]),
                Some("1")
            ),
            RunMode::NamedBaseline {
                baseline: "p5".to_owned(),
                dedicated_host_acknowledged: true,
            }
        );

        // A grouped short with NO value-taking member consumes nothing, so a positional after it is still
        // correctly seen as a filter — the precision must not become a blanket skip.
        assert_eq!(
            classify_run_mode(
                &args(&[
                    "--bench",
                    "--save-baseline",
                    "p5",
                    "-v",
                    "hf1_indexed_point_lookup"
                ]),
                Some("1")
            ),
            RunMode::DeveloperSmoke
        );
    }

    #[test]
    fn classify_run_mode_recognizes_attached_save_baseline() {
        // `--save-baseline` is a value-taking `clap` argument (like `--profile-time`), so a real
        // `--save-baseline=p5` invocation must be recognized identically to `--save-baseline p5`.
        assert_eq!(
            classify_run_mode(&args(&["--bench", "--save-baseline=p5"]), Some("1")),
            RunMode::NamedBaseline {
                baseline: "p5".to_owned(),
                dedicated_host_acknowledged: true,
            }
        );
    }

    #[test]
    fn classify_run_mode_is_named_baseline_without_acknowledgment_by_default() {
        assert_eq!(
            classify_run_mode(&args(&["--bench", "--save-baseline", "p5"]), None),
            RunMode::NamedBaseline {
                baseline: "p5".to_owned(),
                dedicated_host_acknowledged: false,
            }
        );
    }

    #[test]
    fn classify_run_mode_recognizes_explicit_dedicated_host_acknowledgment() {
        assert_eq!(
            classify_run_mode(&args(&["--bench", "--save-baseline", "p5"]), Some("1")),
            RunMode::NamedBaseline {
                baseline: "p5".to_owned(),
                dedicated_host_acknowledged: true,
            }
        );
    }

    #[test]
    fn classify_run_mode_rejects_non_exact_acknowledgment_values() {
        for ack in ["true", "yes", "0", "", "TRUE", "1 "] {
            let mode = classify_run_mode(&args(&["--bench", "--save-baseline", "p5"]), Some(ack));
            assert_eq!(
                mode,
                RunMode::NamedBaseline {
                    baseline: "p5".to_owned(),
                    dedicated_host_acknowledged: false,
                },
                "ack value: {ack:?}"
            );
        }
    }

    #[test]
    fn classify_run_mode_handles_a_trailing_baseline_flag_with_no_value() {
        // `--bench` is included so the trailing-flag-with-no-value case is isolated from the separate
        // missing-`--bench` case above.
        assert_eq!(
            classify_run_mode(&args(&["--bench", "--save-baseline"]), Some("1")),
            RunMode::DeveloperSmoke
        );
    }

    #[test]
    fn is_p5_dedicated_host_candidate_requires_exact_name_and_acknowledgment() {
        let cases = [
            (RunMode::DeveloperSmoke, false),
            (
                RunMode::NamedBaseline {
                    baseline: "p5".to_owned(),
                    dedicated_host_acknowledged: true,
                },
                true,
            ),
            (
                RunMode::NamedBaseline {
                    baseline: "p5".to_owned(),
                    dedicated_host_acknowledged: false,
                },
                false,
            ),
            (
                RunMode::NamedBaseline {
                    baseline: "other".to_owned(),
                    dedicated_host_acknowledged: true,
                },
                false,
            ),
        ];
        for (mode, expected) in cases {
            assert_eq!(
                mode.is_p5_dedicated_host_candidate(),
                expected,
                "mode: {mode:?}"
            );
        }
    }

    use harness::run_artifact::RunArtifact;

    /// Proves 21c-S21's own single acceptance criterion: `RunArtifact::for_mode` — the ONLY public
    /// constructor, gated exclusively on `RunMode::is_p5_dedicated_host_candidate` — never labels a
    /// non-candidate run's artifact as the authoritative `p5` claim, while the one genuine candidate always
    /// gets exactly that label. Covers `DeveloperSmoke`, an unacknowledged `p5` baseline, a near-miss
    /// baseline name, a case-mismatched near-miss, and the one genuine candidate.
    #[test]
    fn run_artifact_never_labels_a_non_candidate_run_as_the_authoritative_p5_claim() {
        let non_candidate_modes = [
            RunMode::DeveloperSmoke,
            RunMode::NamedBaseline {
                baseline: "p5".to_owned(),
                dedicated_host_acknowledged: false,
            },
            RunMode::NamedBaseline {
                baseline: "p5-staging".to_owned(),
                dedicated_host_acknowledged: true,
            },
            RunMode::NamedBaseline {
                baseline: "P5".to_owned(),
                dedicated_host_acknowledged: true,
            },
        ];
        for mode in &non_candidate_modes {
            assert!(
                !mode.is_p5_dedicated_host_candidate(),
                "test fixture error: {mode:?} must not itself be a dedicated-host candidate"
            );
            let artifact = RunArtifact::for_mode(mode);
            assert_ne!(
                artifact.baseline(),
                "p5",
                "a non-candidate mode {mode:?} must never be labeled as the authoritative p5 claim"
            );
            assert!(
                !artifact.is_p5_dedicated_host(),
                "a non-candidate mode {mode:?} must never target the durable p5 location"
            );
            // Every non-candidate (smoke) artifact's directory is ephemeral, rooted under the process-wide
            // temp directory — never the fixed, durable, workspace-relative p5 location.
            assert!(
            artifact.base_dir().starts_with(std::env::temp_dir()),
            "a non-candidate mode {mode:?} must use an ephemeral temp-rooted directory, got {:?}",
            artifact.base_dir()
        );
        }

        let candidate_mode = RunMode::NamedBaseline {
            baseline: "p5".to_owned(),
            dedicated_host_acknowledged: true,
        };
        assert!(candidate_mode.is_p5_dedicated_host_candidate());
        let candidate_artifact = RunArtifact::for_mode(&candidate_mode);
        assert_eq!(
            candidate_artifact.baseline(),
            "p5",
            "the one genuine dedicated-host candidate must be labeled exactly \"p5\""
        );
        assert!(candidate_artifact.is_p5_dedicated_host());
        // The durable location is the EXACT fixed, `CARGO_MANIFEST_DIR`-relative path this module documents
        // (round-1 review finding: asserting only "not temp-rooted" is brittle — a real checkout located
        // beneath a system temp directory, as some CI runners use, would make that assertion fail even
        // though the constructor returned exactly the intended workspace path). `env!("CARGO_MANIFEST_DIR")`
        // resolves identically here and in `run_artifact.rs` — both are compiled as part of the SAME
        // `grax-server` package.
        let expected_durable_dir =
            std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/phase5-evidence");
        assert_eq!(candidate_artifact.base_dir(), expected_durable_dir);
    }

    #[test]
    fn classify_current_run_mode_does_not_panic() {
        // Whatever this test binary's own argv/environment happens to be (shaped by `cargo nextest`'s own
        // runner, not this story's concern), classification must complete without panicking. This
        // deliberately asserts no specific `RunMode`.
        let _ = classify_current_run_mode();
    }

    #[test]
    fn without_executable_path_drops_only_the_first_element() {
        // `clap` never treats `argv[0]` (the program name) as an option — a crafted executable path/name
        // (e.g. `--bench` via a symlink) must never itself satisfy an option check. `std::env::args()`
        // cannot be faked in a unit test, so this exclusion rule is verified directly on a synthetic
        // vector rather than only indirectly through `classify_current_run_mode`.
        assert_eq!(
            harness::run_mode::without_executable_path(vec![
                "--bench".to_owned(),
                "--test".to_owned()
            ]),
            vec!["--test".to_owned()]
        );
        assert_eq!(
            harness::run_mode::without_executable_path(Vec::new()),
            Vec::<String>::new()
        );
    }

    use harness::evidence::{
        validate_evidence_bundle, validate_evidence_record, EvidenceKind, EvidenceRecord,
        EvidenceSchemaVersion, EvidenceSubject, EvidenceValidationError, LargerThanCacheEvidence,
        LatencyEvidence, MemoryEvidence, ThroughputEvidence, WorkloadTermination,
    };

    /// Recursively collects every JSON object key in `value`, lowercased, into `keys`. Used to inspect the
    /// evidence schema's ACTUAL serialized field names exhaustively, rather than searching the whole JSON
    /// text (which would also match legitimate value content, e.g. a future free-text field).
    fn collect_object_keys(value: &serde_json::Value, keys: &mut Vec<String>) {
        match value {
            serde_json::Value::Object(map) => {
                for (key, nested) in map {
                    keys.push(key.to_lowercase());
                    collect_object_keys(nested, keys);
                }
            }
            serde_json::Value::Array(items) => {
                for item in items {
                    collect_object_keys(item, keys);
                }
            }
            _ => {}
        }
    }

    #[test]
    fn evidence_schema_round_trips_every_subject() {
        let records = vec![
            EvidenceRecord {
                schema_version: EvidenceSchemaVersion::CURRENT,
                subject: EvidenceSubject::ProtocolOverhead,
                kind: EvidenceKind::Latency(LatencyEvidence {
                    p99_nanos: 123_456,
                    samples_nanos: vec![123_456],
                }),
            },
            EvidenceRecord {
                schema_version: EvidenceSchemaVersion::CURRENT,
                subject: EvidenceSubject::ReadExecutorScaling,
                kind: EvidenceKind::Throughput(ThroughputEvidence {
                    items_completed: 500,
                    elapsed_nanos: 1_000_000_000,
                    unit: "queries".to_owned(),
                }),
            },
            EvidenceRecord {
                schema_version: EvidenceSchemaVersion::CURRENT,
                subject: EvidenceSubject::Hf1IndexedPointLookup,
                kind: EvidenceKind::Latency(LatencyEvidence {
                    p99_nanos: 900_000,
                    samples_nanos: vec![900_000],
                }),
            },
            EvidenceRecord {
                schema_version: EvidenceSchemaVersion::CURRENT,
                subject: EvidenceSubject::Hf2OneHopExpansion,
                kind: EvidenceKind::Latency(LatencyEvidence {
                    p99_nanos: 1_800_000,
                    samples_nanos: vec![1_800_000],
                }),
            },
            EvidenceRecord {
                schema_version: EvidenceSchemaVersion::CURRENT,
                subject: EvidenceSubject::Hf3BatchedIngestThroughput,
                kind: EvidenceKind::Throughput(ThroughputEvidence {
                    items_completed: 60_000,
                    elapsed_nanos: 1_000_000_000,
                    unit: "edges".to_owned(),
                }),
            },
            EvidenceRecord {
                schema_version: EvidenceSchemaVersion::CURRENT,
                subject: EvidenceSubject::Hf4ImmediateCommitLatency,
                kind: EvidenceKind::Latency(LatencyEvidence {
                    p99_nanos: 4_500_000,
                    samples_nanos: vec![4_500_000],
                }),
            },
            EvidenceRecord {
                schema_version: EvidenceSchemaVersion::CURRENT,
                subject: EvidenceSubject::Hf5EngineRssCeiling,
                kind: EvidenceKind::Memory(MemoryEvidence {
                    engine_owned_rss_bytes: 200_000_000,
                    configured_ceiling_bytes: 256_000_000,
                }),
            },
            EvidenceRecord {
                schema_version: EvidenceSchemaVersion::CURRENT,
                subject: EvidenceSubject::Hf6LargerThanCache,
                kind: EvidenceKind::LargerThanCache(LargerThanCacheEvidence {
                    dataset_bytes: 2_000_000_000,
                    configured_cache_bytes: 256_000_000,
                    expected_checksum: 0xDEAD_BEEF,
                    observed_checksum: 0xDEAD_BEEF,
                    termination: WorkloadTermination::Completed,
                    peak_memory_bytes: 300_000_000,
                }),
            },
        ];

        let json = serde_json::to_string(&records).expect("serialize the full evidence fixture");
        let round_tripped: Vec<EvidenceRecord> =
            serde_json::from_str(&json).expect("deserialize the full evidence fixture");
        assert_eq!(records, round_tripped);

        // The version is genuinely carried on the wire, not merely round-tripped in memory: every record's
        // serialized `schema_version` is the bare current version number.
        let value: serde_json::Value =
            serde_json::from_str(&json).expect("parse fixture JSON as a value");
        let schema_versions = value
            .as_array()
            .expect("the fixture serializes as a JSON array")
            .iter()
            .map(|record| record["schema_version"].clone())
            .collect::<Vec<_>>();
        assert_eq!(
            schema_versions,
            vec![serde_json::json!(EvidenceSchemaVersion::CURRENT.0); records.len()]
        );

        // A structural, testable proof of "without a threshold or pass field" — checked against the ACTUAL
        // serialized field NAMES (not the whole JSON text, which could also flag legitimate value content),
        // covering every evaluative-sounding word this schema must never expose.
        let mut keys = Vec::new();
        collect_object_keys(&value, &mut keys);
        assert!(
            !keys.is_empty(),
            "the fixture must serialize at least one object key"
        );
        let forbidden = [
            "threshold",
            "pass",
            "fail",
            "verdict",
            "verified",
            "verify",
            "succeeded",
            "success",
            "valid",
            "ok",
        ];
        for key in &keys {
            for word in forbidden {
                assert!(
                !key.contains(word),
                "evidence JSON field name must never look evaluative: key {key:?} contains {word:?}"
            );
            }
        }
    }

    #[test]
    fn evidence_record_deserialize_rejects_an_embedded_extra_field() {
        // A serialized record carrying an extra field the schema does not declare — including one named
        // after a threshold — must fail to deserialize outright, rather than silently discarding it. This is
        // the sound mechanism behind "rejects any embedded authoritative threshold" (round-2 review finding):
        // `#[serde(deny_unknown_fields)]` on every struct-shaped evidence type, not a numeric-value heuristic.
        let json_with_embedded_threshold = serde_json::json!({
            "schema_version": EvidenceSchemaVersion::CURRENT.0,
            "subject": "Hf1IndexedPointLookup",
            "kind": {
                "Latency": {
                    "p99_nanos": 900_000,
                    "samples_nanos": [900_000],
                    "threshold_nanos": 1_000_000
                }
            }
        });
        let result: Result<EvidenceRecord, _> =
            serde_json::from_value(json_with_embedded_threshold);
        assert!(
            result.is_err(),
            "a record with an undeclared extra field must fail to deserialize, got {result:?}"
        );

        // Sanity check: the SAME record without the extra field deserializes cleanly, proving the failure
        // above is specifically about the unknown field, not some unrelated shape problem.
        let json_without_extra_field = serde_json::json!({
            "schema_version": EvidenceSchemaVersion::CURRENT.0,
            "subject": "Hf1IndexedPointLookup",
            "kind": { "Latency": { "p99_nanos": 900_000, "samples_nanos": [900_000] } }
        });
        let result: Result<EvidenceRecord, _> = serde_json::from_value(json_without_extra_field);
        assert!(
            result.is_ok(),
            "the same shape without the extra field must deserialize: {result:?}"
        );
    }

    #[test]
    fn validate_evidence_record_rejects_a_latency_record_with_no_raw_samples() {
        // `Deserialize` has no way to enforce that `samples_nanos` is non-empty — it constructs the struct
        // directly from whatever JSON was supplied. `validate_evidence_record` is the explicit
        // post-construction gate (mirroring `ReproducibilityMetadata::validate`'s own established contract),
        // checking the ONE mathematically forced requirement: a percentile is undefined over zero samples.
        let no_samples_json = serde_json::json!({
            "schema_version": EvidenceSchemaVersion::CURRENT.0,
            "subject": "Hf1IndexedPointLookup",
            "kind": { "Latency": { "p99_nanos": 900_000, "samples_nanos": [] } }
        });
        let record: EvidenceRecord =
            serde_json::from_value(no_samples_json).expect("Deserialize does not itself validate");
        assert_eq!(
            validate_evidence_record(&record),
            Err(EvidenceValidationError::NoRawSamples)
        );

        // A single sample is accepted — this story asserts no stronger minimum than "at least one".
        let one_sample = EvidenceRecord {
            schema_version: EvidenceSchemaVersion::CURRENT,
            subject: EvidenceSubject::Hf1IndexedPointLookup,
            kind: EvidenceKind::Latency(LatencyEvidence {
                p99_nanos: 900_000,
                samples_nanos: vec![900_000],
            }),
        };
        assert_eq!(validate_evidence_record(&one_sample), Ok(()));
    }

    #[test]
    fn validate_evidence_record_rejects_a_latency_record_whose_p99_nanos_does_not_match_its_raw_samples(
    ) {
        // 98 "fast" samples (100ns) and 2 "slow" outliers (50ms) — 2% of the distribution, enough for the
        // nearest-rank p99 (rank 99 of 100) to land ON an outlier. The arithmetic MEAN of this same set is
        // ~1.0001ms — deceptively close to HF-1's own 1ms contract floor, exactly the kind of value a
        // mean/median-as-p99 bug would substitute. Validation must reject a record claiming the mean as its
        // `p99_nanos` when the genuine nearest-rank percentile of the same samples is very different.
        let mut samples = vec![100u64; 98];
        samples.extend([50_000_000u64, 50_000_000u64]);
        let mean = samples.iter().sum::<u64>() / samples.len() as u64;
        assert!(
            (999_000..=1_001_000).contains(&mean),
            "test fixture sanity check: the mean should be suspiciously close to 1ms, was {mean}"
        );

        let mean_substituted = EvidenceRecord {
            schema_version: EvidenceSchemaVersion::CURRENT,
            subject: EvidenceSubject::Hf1IndexedPointLookup,
            kind: EvidenceKind::Latency(LatencyEvidence {
                p99_nanos: mean,
                samples_nanos: samples.clone(),
            }),
        };
        assert_eq!(
            validate_evidence_record(&mean_substituted),
            Err(
                EvidenceValidationError::LatencyDoesNotMatchRecomputedPercentile {
                    subject: EvidenceSubject::Hf1IndexedPointLookup,
                    claimed_p99_nanos: mean,
                    recomputed_p99_nanos: 50_000_000,
                }
            )
        );

        // The GENUINE nearest-rank p99 (the 50ms outlier, not the mean) passes.
        let genuine_p99 = EvidenceRecord {
            schema_version: EvidenceSchemaVersion::CURRENT,
            subject: EvidenceSubject::Hf1IndexedPointLookup,
            kind: EvidenceKind::Latency(LatencyEvidence {
                p99_nanos: 50_000_000,
                samples_nanos: samples,
            }),
        };
        assert_eq!(validate_evidence_record(&genuine_p99), Ok(()));
    }

    #[test]
    fn validate_evidence_record_matches_a_known_nearest_rank_worked_example() {
        // 1..=100 (ascending, distinct values): nearest-rank p99 of 100 samples is rank `ceil(0.99*100) = 99`
        // (1-based) — the 99th smallest value, i.e. `99`. A hand-verifiable worked case, independent of the
        // outlier-based test above.
        let samples: Vec<u64> = (1..=100).collect();
        let correct = EvidenceRecord {
            schema_version: EvidenceSchemaVersion::CURRENT,
            subject: EvidenceSubject::Hf1IndexedPointLookup,
            kind: EvidenceKind::Latency(LatencyEvidence {
                p99_nanos: 99,
                samples_nanos: samples.clone(),
            }),
        };
        assert_eq!(validate_evidence_record(&correct), Ok(()));

        // A plausible-looking but WRONG value (e.g. the median, 50) is rejected.
        let wrong = EvidenceRecord {
            schema_version: EvidenceSchemaVersion::CURRENT,
            subject: EvidenceSubject::Hf1IndexedPointLookup,
            kind: EvidenceKind::Latency(LatencyEvidence {
                p99_nanos: 50,
                samples_nanos: samples,
            }),
        };
        assert_eq!(
            validate_evidence_record(&wrong),
            Err(
                EvidenceValidationError::LatencyDoesNotMatchRecomputedPercentile {
                    subject: EvidenceSubject::Hf1IndexedPointLookup,
                    claimed_p99_nanos: 50,
                    recomputed_p99_nanos: 99,
                }
            )
        );
    }

    #[test]
    fn evidence_validation_rejects_every_invalid_shape() {
        // A passing `LatencyEvidence`.
        let valid_latency = EvidenceRecord {
            schema_version: EvidenceSchemaVersion::CURRENT,
            subject: EvidenceSubject::Hf1IndexedPointLookup,
            kind: EvidenceKind::Latency(LatencyEvidence {
                p99_nanos: 900_000,
                samples_nanos: vec![900_000],
            }),
        };
        assert_eq!(validate_evidence_record(&valid_latency), Ok(()));

        // A passing `ThroughputEvidence`.
        let valid_throughput = EvidenceRecord {
            schema_version: EvidenceSchemaVersion::CURRENT,
            subject: EvidenceSubject::Hf3BatchedIngestThroughput,
            kind: EvidenceKind::Throughput(ThroughputEvidence {
                items_completed: 60_000,
                elapsed_nanos: 1_000_000_000,
                unit: "edges".to_owned(),
            }),
        };
        assert_eq!(validate_evidence_record(&valid_throughput), Ok(()));

        // Rejects a missing/blank throughput unit.
        let blank_unit = EvidenceRecord {
            schema_version: EvidenceSchemaVersion::CURRENT,
            subject: EvidenceSubject::Hf3BatchedIngestThroughput,
            kind: EvidenceKind::Throughput(ThroughputEvidence {
                items_completed: 60_000,
                elapsed_nanos: 1_000_000_000,
                unit: "   ".to_owned(),
            }),
        };
        assert_eq!(
            validate_evidence_record(&blank_unit),
            Err(EvidenceValidationError::ThroughputUnitMissing {
                subject: EvidenceSubject::Hf3BatchedIngestThroughput,
            })
        );

        // `Memory`/`LargerThanCache` kinds have no per-record rule in this story.
        let memory_record = EvidenceRecord {
            schema_version: EvidenceSchemaVersion::CURRENT,
            subject: EvidenceSubject::Hf5EngineRssCeiling,
            kind: EvidenceKind::Memory(MemoryEvidence {
                engine_owned_rss_bytes: 200_000_000,
                configured_ceiling_bytes: 256_000_000,
            }),
        };
        assert_eq!(validate_evidence_record(&memory_record), Ok(()));

        let larger_than_cache_record = EvidenceRecord {
            schema_version: EvidenceSchemaVersion::CURRENT,
            subject: EvidenceSubject::Hf6LargerThanCache,
            kind: EvidenceKind::LargerThanCache(LargerThanCacheEvidence {
                dataset_bytes: 2_000_000_000,
                configured_cache_bytes: 256_000_000,
                expected_checksum: 42,
                observed_checksum: 42,
                termination: WorkloadTermination::Completed,
                peak_memory_bytes: 300_000_000,
            }),
        };
        assert_eq!(validate_evidence_record(&larger_than_cache_record), Ok(()));
    }

    #[test]
    fn evidence_validation_bundle_rejects_duplicate_hard_floor_subjects() {
        let first = EvidenceRecord {
            schema_version: EvidenceSchemaVersion::CURRENT,
            subject: EvidenceSubject::Hf1IndexedPointLookup,
            kind: EvidenceKind::Latency(LatencyEvidence {
                p99_nanos: 900_000,
                samples_nanos: vec![900_000],
            }),
        };
        let duplicate_subject = EvidenceRecord {
            schema_version: EvidenceSchemaVersion::CURRENT,
            subject: EvidenceSubject::Hf1IndexedPointLookup,
            kind: EvidenceKind::Latency(LatencyEvidence {
                p99_nanos: 950_000,
                samples_nanos: vec![950_000],
            }),
        };
        assert_eq!(
            validate_evidence_bundle(&[first.clone(), duplicate_subject]),
            Err(EvidenceValidationError::DuplicateSubject {
                subject: EvidenceSubject::Hf1IndexedPointLookup,
            })
        );

        let distinct_subject = EvidenceRecord {
            schema_version: EvidenceSchemaVersion::CURRENT,
            subject: EvidenceSubject::Hf2OneHopExpansion,
            kind: EvidenceKind::Latency(LatencyEvidence {
                p99_nanos: 1_800_000,
                samples_nanos: vec![1_800_000],
            }),
        };
        assert_eq!(validate_evidence_bundle(&[first, distinct_subject]), Ok(()));
    }

    #[test]
    fn evidence_validation_bundle_allows_repeated_canonical_measurement_subjects() {
        // A `read_executor_scaling` curve legitimately produces many records under the SAME canonical-
        // measurement subject, one per concurrency point — this must never be rejected as a duplicate
        // "floor identity" the way a repeated hard floor would be.
        let low_concurrency = EvidenceRecord {
            schema_version: EvidenceSchemaVersion::CURRENT,
            subject: EvidenceSubject::ReadExecutorScaling,
            kind: EvidenceKind::Throughput(ThroughputEvidence {
                items_completed: 100,
                elapsed_nanos: 1_000_000_000,
                unit: "queries".to_owned(),
            }),
        };
        let high_concurrency = EvidenceRecord {
            schema_version: EvidenceSchemaVersion::CURRENT,
            subject: EvidenceSubject::ReadExecutorScaling,
            kind: EvidenceKind::Throughput(ThroughputEvidence {
                items_completed: 800,
                elapsed_nanos: 1_000_000_000,
                unit: "queries".to_owned(),
            }),
        };
        assert_eq!(
            validate_evidence_bundle(&[low_concurrency, high_concurrency]),
            Ok(())
        );
    }

    use harness::observation::{Observation, ObservationCoordinate};
    use harness::sink::{read_bundle, reset_subject, write_fragment, SinkError};

    /// A fresh, process-unique scratch directory for one test's sidecar files — never shared across tests,
    /// matching this repository's own established temp-file-test convention (e.g.
    /// `crates/grax-storage/src/lock.rs`, `crates/grax-storage/tests/crash.rs`).
    fn scratch_sidecar_dir(tag: &str) -> std::path::PathBuf {
        std::env::temp_dir().join(format!(
            "grax-server-phase5-sidecar-test-{tag}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("the system clock is after the Unix epoch")
                .as_nanos()
        ))
    }

    /// Pairs `evidence` with `coordinate` and this file's own `complete_metadata()` (already proven valid
    /// by `reproducibility_metadata_accepts_a_complete_record`) into one `Observation` — the sidecar test
    /// suite's own shared fixture-construction helper (21c-S20), since every sink test now needs a full
    /// `Observation`, not a bare `EvidenceRecord`.
    fn observation_with(
        evidence: EvidenceRecord,
        coordinate: ObservationCoordinate,
    ) -> Observation {
        Observation {
            metadata: complete_metadata(),
            coordinate,
            evidence,
        }
    }

    #[test]
    fn sidecar_creates_and_reloads_a_fresh_partial_bundle_without_a_preexisting_artifact() {
        let base_dir = scratch_sidecar_dir("fresh-bundle");

        // No pre-existing artifact: reading before any write returns an empty bundle, not an error.
        let initial = read_bundle(&base_dir, "p5")
            .expect("reading a fresh, never-written baseline never errors");
        assert!(initial.is_empty());

        let fragment = vec![observation_with(
            EvidenceRecord {
                schema_version: EvidenceSchemaVersion::CURRENT,
                subject: EvidenceSubject::Hf1IndexedPointLookup,
                kind: EvidenceKind::Latency(LatencyEvidence {
                    p99_nanos: 900_000,
                    samples_nanos: vec![900_000],
                }),
            },
            ObservationCoordinate::HardFloorWitness,
        )];
        write_fragment(&base_dir, "p5", &fragment).expect("writing the first fragment succeeds");

        let reloaded = read_bundle(&base_dir, "p5").expect("reloading after a write succeeds");
        assert_eq!(reloaded, fragment);

        let _ = std::fs::remove_dir_all(&base_dir);
    }

    #[test]
    fn sidecar_replaces_a_hard_floor_subjects_record_on_re_write() {
        let base_dir = scratch_sidecar_dir("replace-hard-floor");

        let first_witness = observation_with(
            EvidenceRecord {
                schema_version: EvidenceSchemaVersion::CURRENT,
                subject: EvidenceSubject::Hf1IndexedPointLookup,
                kind: EvidenceKind::Latency(LatencyEvidence {
                    p99_nanos: 900_000,
                    samples_nanos: vec![900_000],
                }),
            },
            ObservationCoordinate::HardFloorWitness,
        );
        write_fragment(&base_dir, "p5", &[first_witness])
            .expect("writing the first witness succeeds");

        let second_witness = observation_with(
            EvidenceRecord {
                schema_version: EvidenceSchemaVersion::CURRENT,
                subject: EvidenceSubject::Hf1IndexedPointLookup,
                kind: EvidenceKind::Latency(LatencyEvidence {
                    p99_nanos: 950_000,
                    samples_nanos: vec![950_000],
                }),
            },
            ObservationCoordinate::HardFloorWitness,
        );
        write_fragment(&base_dir, "p5", std::slice::from_ref(&second_witness))
            .expect("writing the second witness succeeds");

        let reloaded = read_bundle(&base_dir, "p5").expect("reloading after both writes succeeds");
        assert_eq!(
            reloaded,
            vec![second_witness],
            "the newest HF-1 witness must REPLACE the first, not accumulate alongside it"
        );

        let _ = std::fs::remove_dir_all(&base_dir);
    }

    #[test]
    fn sidecar_appends_repeated_canonical_measurement_records() {
        let base_dir = scratch_sidecar_dir("append-canonical");

        let low_concurrency = observation_with(
            EvidenceRecord {
                schema_version: EvidenceSchemaVersion::CURRENT,
                subject: EvidenceSubject::ReadExecutorScaling,
                kind: EvidenceKind::Throughput(ThroughputEvidence {
                    items_completed: 100,
                    elapsed_nanos: 1_000_000_000,
                    unit: "queries".to_owned(),
                }),
            },
            ObservationCoordinate::ScalingPoint {
                configured_concurrency: 2,
                offered_concurrency: 1,
            },
        );
        write_fragment(&base_dir, "p5", std::slice::from_ref(&low_concurrency))
            .expect("writing the first curve point succeeds");

        let high_concurrency = observation_with(
            EvidenceRecord {
                schema_version: EvidenceSchemaVersion::CURRENT,
                subject: EvidenceSubject::ReadExecutorScaling,
                kind: EvidenceKind::Throughput(ThroughputEvidence {
                    items_completed: 800,
                    elapsed_nanos: 1_000_000_000,
                    unit: "queries".to_owned(),
                }),
            },
            ObservationCoordinate::ScalingPoint {
                configured_concurrency: 2,
                offered_concurrency: 8,
            },
        );
        write_fragment(&base_dir, "p5", std::slice::from_ref(&high_concurrency))
            .expect("writing the second curve point succeeds");

        let reloaded = read_bundle(&base_dir, "p5").expect("reloading after both writes succeeds");
        assert_eq!(
            reloaded,
            vec![low_concurrency, high_concurrency],
            "repeated canonical-measurement records must ACCUMULATE, never replace each other"
        );

        let _ = std::fs::remove_dir_all(&base_dir);
    }

    #[test]
    fn write_fragment_rejects_an_invalid_fragment_without_writing_anything() {
        let base_dir = scratch_sidecar_dir("reject-invalid");

        // Seed an existing VALID bundle first, so this test genuinely proves prior evidence survives a
        // rejected write untouched — not merely that an empty/never-written baseline stays empty.
        let existing_valid_record = observation_with(
            EvidenceRecord {
                schema_version: EvidenceSchemaVersion::CURRENT,
                subject: EvidenceSubject::Hf1IndexedPointLookup,
                kind: EvidenceKind::Latency(LatencyEvidence {
                    p99_nanos: 900_000,
                    samples_nanos: vec![900_000],
                }),
            },
            ObservationCoordinate::HardFloorWitness,
        );
        write_fragment(
            &base_dir,
            "p5",
            std::slice::from_ref(&existing_valid_record),
        )
        .expect("seeding the existing valid bundle succeeds");

        let invalid_fragment = vec![observation_with(
            EvidenceRecord {
                schema_version: EvidenceSchemaVersion::CURRENT,
                subject: EvidenceSubject::Hf3BatchedIngestThroughput,
                kind: EvidenceKind::Throughput(ThroughputEvidence {
                    items_completed: 60_000,
                    elapsed_nanos: 1_000_000_000,
                    unit: "   ".to_owned(), // blank unit — invalid per 21c-S6
                }),
            },
            ObservationCoordinate::HardFloorWitness,
        )];
        let result = write_fragment(&base_dir, "p5", &invalid_fragment);
        match result {
            Err(SinkError::Validation(err)) => assert_eq!(
                err,
                EvidenceValidationError::ThroughputUnitMissing {
                    subject: EvidenceSubject::Hf3BatchedIngestThroughput,
                }
            ),
            other => panic!("expected a Validation rejection, got {other:?}"),
        }

        // The pre-existing valid bundle survives the rejected write EXACTLY unchanged.
        let reloaded =
            read_bundle(&base_dir, "p5").expect("reading after a rejected write still succeeds");
        assert_eq!(
            reloaded,
            vec![existing_valid_record],
            "a rejected write must never alter the pre-existing valid bundle"
        );

        let _ = std::fs::remove_dir_all(&base_dir);
    }

    #[test]
    fn write_fragment_rejects_a_fragment_with_invalid_metadata_without_writing_anything() {
        let base_dir = scratch_sidecar_dir("reject-invalid-metadata");

        // Seed an existing VALID bundle first, exactly like the evidence-side analogue above, so this test
        // genuinely proves prior evidence survives a rejected write untouched.
        let existing_valid_record = observation_with(
            EvidenceRecord {
                schema_version: EvidenceSchemaVersion::CURRENT,
                subject: EvidenceSubject::Hf1IndexedPointLookup,
                kind: EvidenceKind::Latency(LatencyEvidence {
                    p99_nanos: 900_000,
                    samples_nanos: vec![900_000],
                }),
            },
            ObservationCoordinate::HardFloorWitness,
        );
        write_fragment(
            &base_dir,
            "p5",
            std::slice::from_ref(&existing_valid_record),
        )
        .expect("seeding the existing valid bundle succeeds");

        // A well-typed but semantically INVALID metadata record (21c-S3's own `EmptyDataset` rule) — proves
        // 21c-S20's new `ensure_valid_metadata` check, mirroring the evidence-side rejection test above.
        let invalid_metadata_fragment = vec![Observation {
            metadata: ReproducibilityMetadata {
                dataset_node_count: 0,
                ..complete_metadata()
            },
            coordinate: ObservationCoordinate::HardFloorWitness,
            evidence: EvidenceRecord {
                schema_version: EvidenceSchemaVersion::CURRENT,
                subject: EvidenceSubject::Hf3BatchedIngestThroughput,
                kind: EvidenceKind::Throughput(ThroughputEvidence {
                    items_completed: 60_000,
                    elapsed_nanos: 1_000_000_000,
                    unit: "edges".to_owned(),
                }),
            },
        }];
        let result = write_fragment(&base_dir, "p5", &invalid_metadata_fragment);
        match result {
            Err(SinkError::MetadataValidation(err)) => assert_eq!(err, MetadataError::EmptyDataset),
            other => panic!("expected a MetadataValidation rejection, got {other:?}"),
        }

        // The pre-existing valid bundle survives the rejected write EXACTLY unchanged.
        let reloaded =
            read_bundle(&base_dir, "p5").expect("reading after a rejected write still succeeds");
        assert_eq!(
            reloaded,
            vec![existing_valid_record],
            "a rejected write must never alter the pre-existing valid bundle"
        );

        let _ = std::fs::remove_dir_all(&base_dir);
    }

    /// Wraps a hand-built evidence JSON value in a full `Observation`-shaped JSON object with the given
    /// metadata JSON and a `HardFloorWitness` coordinate — this test suite's own shared helper for
    /// constructing a hand-crafted sidecar file/fragment that bypasses `write_fragment`'s own Rust-level
    /// construction (21c-S20: every hand-built fixture below must now be a full `Observation` shape, not a
    /// bare `EvidenceRecord`, since that is what the sidecar persists).
    fn observation_json_with_metadata(
        metadata_json: serde_json::Value,
        evidence_json: serde_json::Value,
    ) -> serde_json::Value {
        serde_json::json!({
            "metadata": metadata_json,
            "coordinate": "HardFloorWitness",
            "evidence": evidence_json,
        })
    }

    /// [`observation_json_with_metadata`] using this file's own already-valid `complete_metadata()`.
    fn observation_json(evidence_json: serde_json::Value) -> serde_json::Value {
        observation_json_with_metadata(
            serde_json::to_value(complete_metadata()).expect("serializing valid metadata succeeds"),
            evidence_json,
        )
    }

    #[test]
    fn write_fragment_rejects_a_fragment_with_an_unsupported_schema_version() {
        let base_dir = scratch_sidecar_dir("reject-unsupported-version");

        // A schema version that is not `EvidenceSchemaVersion::CURRENT` — constructed via a hand-built JSON
        // value (the public constructor always stamps `CURRENT`), matching this test's own analogue for a
        // deserialize-reached invalid state elsewhere in this file.
        let future_version_json = serde_json::json!([observation_json(serde_json::json!({
            "schema_version": EvidenceSchemaVersion::CURRENT.0 + 1,
            "subject": "Hf1IndexedPointLookup",
            "kind": { "Latency": { "p99_nanos": 900_000, "samples_nanos": [900_000] } }
        }))]);
        let fragment: Vec<Observation> = serde_json::from_value(future_version_json)
            .expect("Deserialize does not itself validate");

        let result = write_fragment(&base_dir, "p5", &fragment);
        match result {
            Err(SinkError::UnsupportedSchemaVersion(version)) => {
                assert_eq!(
                    version,
                    EvidenceSchemaVersion(EvidenceSchemaVersion::CURRENT.0 + 1)
                )
            }
            other => panic!("expected an UnsupportedSchemaVersion rejection, got {other:?}"),
        }

        let reloaded =
            read_bundle(&base_dir, "p5").expect("reading after a rejected write still succeeds");
        assert!(reloaded.is_empty());

        let _ = std::fs::remove_dir_all(&base_dir);
    }

    #[test]
    fn read_bundle_rejects_a_sidecar_file_with_an_unsupported_schema_version() {
        let base_dir = scratch_sidecar_dir("read-rejects-unsupported-version");
        std::fs::create_dir_all(&base_dir).expect("creating the scratch directory succeeds");

        // Hand-write a sidecar file directly (bypassing `write_fragment`'s own version check entirely) to
        // prove `read_bundle` independently rejects an unsupported version reached via a stale/hand-edited
        // file, not merely one supplied through this module's own writer.
        let stale_version_json = serde_json::json!([observation_json(serde_json::json!({
            "schema_version": EvidenceSchemaVersion::CURRENT.0 + 1,
            "subject": "Hf1IndexedPointLookup",
            "kind": { "Latency": { "p99_nanos": 900_000, "samples_nanos": [900_000] } }
        }))]);
        std::fs::write(
            base_dir.join("p5.json"),
            serde_json::to_string(&stale_version_json)
                .expect("serializing the fixture JSON succeeds"),
        )
        .expect("writing the hand-crafted sidecar file succeeds");

        let result = read_bundle(&base_dir, "p5");
        assert!(
            matches!(result, Err(SinkError::UnsupportedSchemaVersion(_))),
            "expected an UnsupportedSchemaVersion rejection, got {result:?}"
        );

        let _ = std::fs::remove_dir_all(&base_dir);
    }

    #[test]
    fn read_bundle_rejects_a_sidecar_file_that_fails_semantic_validation() {
        let base_dir = scratch_sidecar_dir("read-rejects-invalid-semantics");
        std::fs::create_dir_all(&base_dir).expect("creating the scratch directory succeeds");

        // Hand-write a sidecar file with a blank throughput unit directly (bypassing `write_fragment`'s own
        // `validate_evidence_bundle` check entirely), proving `read_bundle` independently re-validates
        // whatever it loads rather than trusting the file's contents.
        let invalid_json = serde_json::json!([observation_json(serde_json::json!({
            "schema_version": EvidenceSchemaVersion::CURRENT.0,
            "subject": "Hf3BatchedIngestThroughput",
            "kind": {
                "Throughput": { "items_completed": 60_000, "elapsed_nanos": 1_000_000_000, "unit": "   " }
            }
        }))]);
        std::fs::write(
            base_dir.join("p5.json"),
            serde_json::to_string(&invalid_json).expect("serializing the fixture JSON succeeds"),
        )
        .expect("writing the hand-crafted sidecar file succeeds");

        let result = read_bundle(&base_dir, "p5");
        assert!(
            matches!(result, Err(SinkError::Validation(_))),
            "expected a Validation rejection, got {result:?}"
        );

        let _ = std::fs::remove_dir_all(&base_dir);
    }

    #[test]
    fn read_bundle_rejects_a_sidecar_file_with_invalid_metadata() {
        let base_dir = scratch_sidecar_dir("read-rejects-invalid-metadata");
        std::fs::create_dir_all(&base_dir).expect("creating the scratch directory succeeds");

        // Hand-write a sidecar file whose metadata has a zero dataset size directly (bypassing
        // `write_fragment`'s own `ensure_valid_metadata` check entirely), proving `read_bundle`
        // independently re-validates metadata too, mirroring the evidence-side semantic-validation test
        // above.
        let mut invalid_metadata_json =
            serde_json::to_value(complete_metadata()).expect("serializing valid metadata succeeds");
        invalid_metadata_json["dataset_node_count"] = serde_json::json!(0);
        let invalid_json = serde_json::json!([observation_json_with_metadata(
            invalid_metadata_json,
            serde_json::json!({
                "schema_version": EvidenceSchemaVersion::CURRENT.0,
                "subject": "Hf1IndexedPointLookup",
                "kind": { "Latency": { "p99_nanos": 900_000, "samples_nanos": [900_000] } }
            }),
        )]);
        std::fs::write(
            base_dir.join("p5.json"),
            serde_json::to_string(&invalid_json).expect("serializing the fixture JSON succeeds"),
        )
        .expect("writing the hand-crafted sidecar file succeeds");

        let result = read_bundle(&base_dir, "p5");
        assert!(
            matches!(result, Err(SinkError::MetadataValidation(_))),
            "expected a MetadataValidation rejection, got {result:?}"
        );

        let _ = std::fs::remove_dir_all(&base_dir);
    }

    #[test]
    fn reset_subject_clears_stale_records_establishing_a_run_boundary() {
        let base_dir = scratch_sidecar_dir("reset-run-boundary");

        // Simulates a first benchmark process's curve: two `ReadExecutorScaling` points.
        let stale_point_one = observation_with(
            EvidenceRecord {
                schema_version: EvidenceSchemaVersion::CURRENT,
                subject: EvidenceSubject::ReadExecutorScaling,
                kind: EvidenceKind::Throughput(ThroughputEvidence {
                    items_completed: 100,
                    elapsed_nanos: 1_000_000_000,
                    unit: "queries".to_owned(),
                }),
            },
            ObservationCoordinate::ScalingPoint {
                configured_concurrency: 2,
                offered_concurrency: 1,
            },
        );
        let stale_point_two = observation_with(
            EvidenceRecord {
                schema_version: EvidenceSchemaVersion::CURRENT,
                subject: EvidenceSubject::ReadExecutorScaling,
                kind: EvidenceKind::Throughput(ThroughputEvidence {
                    items_completed: 800,
                    elapsed_nanos: 1_000_000_000,
                    unit: "queries".to_owned(),
                }),
            },
            ObservationCoordinate::ScalingPoint {
                configured_concurrency: 2,
                offered_concurrency: 8,
            },
        );
        write_fragment(&base_dir, "p5", &[stale_point_one, stale_point_two])
            .expect("writing the first process's curve succeeds");

        // A NEW process/run begins: it resets this subject before accumulating its own curve.
        reset_subject(&base_dir, "p5", EvidenceSubject::ReadExecutorScaling)
            .expect("resetting the subject succeeds");
        let after_reset = read_bundle(&base_dir, "p5").expect("reading after reset succeeds");
        assert!(
            after_reset.is_empty(),
            "reset must clear every prior record for the subject"
        );

        let fresh_point = observation_with(
            EvidenceRecord {
                schema_version: EvidenceSchemaVersion::CURRENT,
                subject: EvidenceSubject::ReadExecutorScaling,
                kind: EvidenceKind::Throughput(ThroughputEvidence {
                    items_completed: 200,
                    elapsed_nanos: 1_000_000_000,
                    unit: "queries".to_owned(),
                }),
            },
            ObservationCoordinate::ScalingPoint {
                configured_concurrency: 2,
                offered_concurrency: 1,
            },
        );
        write_fragment(&base_dir, "p5", std::slice::from_ref(&fresh_point))
            .expect("writing the new process's curve point succeeds");

        let reloaded = read_bundle(&base_dir, "p5").expect("reloading succeeds");
        assert_eq!(
            reloaded,
            vec![fresh_point],
            "only the NEW run's curve point must remain — the stale points must not reappear"
        );

        let _ = std::fs::remove_dir_all(&base_dir);
    }

    #[test]
    fn reset_subject_only_clears_the_named_subject() {
        let base_dir = scratch_sidecar_dir("reset-only-named-subject");

        let hf1_record = observation_with(
            EvidenceRecord {
                schema_version: EvidenceSchemaVersion::CURRENT,
                subject: EvidenceSubject::Hf1IndexedPointLookup,
                kind: EvidenceKind::Latency(LatencyEvidence {
                    p99_nanos: 900_000,
                    samples_nanos: vec![900_000],
                }),
            },
            ObservationCoordinate::HardFloorWitness,
        );
        let scaling_record = observation_with(
            EvidenceRecord {
                schema_version: EvidenceSchemaVersion::CURRENT,
                subject: EvidenceSubject::ReadExecutorScaling,
                kind: EvidenceKind::Throughput(ThroughputEvidence {
                    items_completed: 100,
                    elapsed_nanos: 1_000_000_000,
                    unit: "queries".to_owned(),
                }),
            },
            ObservationCoordinate::ScalingPoint {
                configured_concurrency: 2,
                offered_concurrency: 1,
            },
        );
        write_fragment(
            &base_dir,
            "p5",
            &[hf1_record.clone(), scaling_record.clone()],
        )
        .expect("writing both records succeeds");

        reset_subject(&base_dir, "p5", EvidenceSubject::ReadExecutorScaling)
            .expect("resetting only ReadExecutorScaling succeeds");

        let reloaded = read_bundle(&base_dir, "p5").expect("reloading succeeds");
        assert_eq!(
            reloaded,
            vec![hf1_record],
            "resetting one subject must leave every other subject's record untouched"
        );

        let _ = std::fs::remove_dir_all(&base_dir);
    }

    #[test]
    fn write_fragment_and_read_bundle_reject_unsafe_baseline_identities() {
        let base_dir = scratch_sidecar_dir("reject-unsafe-baseline");
        let harmless_fragment: Vec<Observation> = Vec::new();

        // Platform-native `Path::components()` parsing means "unsafe" is inherently platform-specific — a
        // backslash is a plain, legal Unix filename character (not a separator), so it is deliberately NOT
        // included here; this test suite runs on Unix (this environment), where `/` is the only recognized
        // separator. On Windows, `Path::components()` would instead reject a drive prefix like `C:` via
        // `Component::Prefix`, which this Unix-run test cannot directly exercise.
        for unsafe_baseline in ["", ".", "..", "../escape", "nested/path"] {
            let write_result = write_fragment(&base_dir, unsafe_baseline, &harmless_fragment);
            assert!(
            matches!(write_result, Err(SinkError::InvalidBaselineIdentity(_))),
            "baseline {unsafe_baseline:?} must be rejected by write_fragment, got {write_result:?}"
        );

            let read_result = read_bundle(&base_dir, unsafe_baseline);
            assert!(
                matches!(read_result, Err(SinkError::InvalidBaselineIdentity(_))),
                "baseline {unsafe_baseline:?} must be rejected by read_bundle, got {read_result:?}"
            );
        }

        // A safe baseline (hyphens, alphanumerics, and — on this Unix platform — a literal backslash, a
        // legal filename character here) still works, proving the check is scoped to genuinely unsafe
        // identities (as this platform's own parser defines them), not to any non-trivial string.
        write_fragment(&base_dir, "p5-safe-name", &harmless_fragment)
            .expect("a safe baseline identity must still be accepted");
        write_fragment(&base_dir, "back\\slash", &harmless_fragment)
            .expect("a literal backslash is a safe single Unix path component");

        let _ = std::fs::remove_dir_all(&base_dir);
    }

    /// Proves 21c-S20's own single acceptance criterion: writing one `Observation` (non-default metadata, a
    /// `ScalingPoint` coordinate, and one evidence record) and reloading it preserves its `metadata`,
    /// `coordinate`, and `evidence` EACH INDIVIDUALLY — not merely via the aggregate `Observation`
    /// `PartialEq` every other sink test above already exercises incidentally — proving the sidecar's round
    /// trip preserves an observation's full provenance, not merely its raw evidence.
    #[test]
    fn write_fragment_and_read_bundle_round_trip_preserve_full_observation_provenance() {
        let base_dir = scratch_sidecar_dir("round-trip-full-observation");

        let metadata = ReproducibilityMetadata {
            seed: 0x5CA1_ED00,
            concurrency: 8,
            ..complete_metadata()
        };
        assert_eq!(metadata.validate(), Ok(()));

        let latency = latency_evidence_from_samples(vec![10, 20, 30])
            .expect("a non-empty sample vector satisfies checked_p99_nanos's requirement");
        let evidence = EvidenceRecord {
            schema_version: EvidenceSchemaVersion::CURRENT,
            subject: EvidenceSubject::ReadExecutorScaling,
            kind: EvidenceKind::Latency(latency),
        };
        let coordinate = ObservationCoordinate::ScalingPoint {
            configured_concurrency: 2,
            offered_concurrency: 8,
        };
        let observation = Observation {
            metadata: metadata.clone(),
            coordinate: coordinate.clone(),
            evidence: evidence.clone(),
        };

        write_fragment(&base_dir, "p5", std::slice::from_ref(&observation))
            .expect("writing the observation succeeds");
        let reloaded = read_bundle(&base_dir, "p5").expect("reloading succeeds");

        assert_eq!(reloaded.len(), 1);
        let round_tripped = &reloaded[0];
        // Individually assert metadata, coordinate, and evidence each survive — not merely the aggregate
        // struct equality — directly proving this story's own stated acceptance criterion.
        assert_eq!(round_tripped.metadata, metadata);
        assert_eq!(round_tripped.coordinate, coordinate);
        assert_eq!(round_tripped.evidence, evidence);

        let _ = std::fs::remove_dir_all(&base_dir);
    }

    use harness::protocol_overhead::{
        persist_protocol_overhead_evidence, ProtocolLayerSamples, ProtocolOverheadEvidenceError,
    };

    /// Proves 21c-S22's own single acceptance criterion: persisting four layers' synthetic raw samples
    /// yields exactly four observations, each individually addressable by its own distinct
    /// `ObservationCoordinate::ProtocolLayer` name, each carrying the SAME supplied metadata, and each
    /// carrying a p99 that matches ITS OWN layer's raw samples — never another layer's. Expected p99
    /// values are HAND-COMPUTED literals (round-1 review finding: reusing `latency_evidence_from_samples`
    /// — the SAME function `persist_protocol_overhead_evidence` calls internally — for the "expected" side
    /// would not independently verify anything), matching this file's own established
    /// `latency_evidence_from_samples_matches_a_known_nearest_rank_worked_example`'s worked-example
    /// convention: for 100 ascending samples `1..=100` (optionally scaled/offset), the nearest-rank p99 is
    /// the 99th smallest — genuinely distinct from the max (100th), mean, and median.
    #[test]
    fn persist_protocol_overhead_evidence_emits_separately_identifiable_metadata_bound_p99_observations_for_every_layer(
    ) {
        let base_dir = scratch_sidecar_dir("protocol-overhead-evidence");
        let metadata = complete_metadata();
        assert_eq!(metadata.validate(), Ok(()));

        // Four layers, each with its OWN distinct raw sample vector (a different scale/offset per layer) —
        // proves a later cross-check that a layer's persisted p99 was computed from THAT layer's own
        // samples, not another's (e.g. a copy-paste bug swapping two layers' evidence would still pass an
        // "all four exist" check, but would fail the per-layer p99 cross-check below). Each layer's 100
        // ascending samples `n * scale + offset` for `n in 1..=100` have a nearest-rank p99 of EXACTLY
        // `99 * scale + offset` (the 99th smallest, hand-verified against `nearest_rank_p99`'s own
        // documented `ceil(0.99 * n)`-th-smallest definition) — distinct from that same layer's own max
        // (`100 * scale + offset`), mean, and median.
        let embedded_samples: Vec<u64> = (1..=100).map(|n: u64| n * 1_000).collect();
        let direct_service_samples: Vec<u64> =
            (1..=100).map(|n: u64| n * 1_000 + 500_000).collect();
        let json_adapter_samples: Vec<u64> =
            (1..=100).map(|n: u64| n * 1_000 + 1_000_000).collect();
        let protobuf_adapter_samples: Vec<u64> =
            (1..=100).map(|n: u64| n * 1_000 + 1_500_000).collect();
        let layers = [
            ProtocolLayerSamples {
                layer: "embedded",
                samples_nanos: embedded_samples,
            },
            ProtocolLayerSamples {
                layer: "direct_service",
                samples_nanos: direct_service_samples,
            },
            ProtocolLayerSamples {
                layer: "json_adapter",
                samples_nanos: json_adapter_samples,
            },
            ProtocolLayerSamples {
                layer: "protobuf_adapter",
                samples_nanos: protobuf_adapter_samples,
            },
        ];
        // Hand-computed expected p99 per layer: `99 * scale + offset`, matching the construction above.
        let expected_p99_nanos_by_layer = [
            ("embedded", 99_000u64),
            ("direct_service", 599_000u64),
            ("json_adapter", 1_099_000u64),
            ("protobuf_adapter", 1_599_000u64),
        ];

        persist_protocol_overhead_evidence(&base_dir, "p5", &metadata, &layers)
            .expect("persisting every layer's evidence succeeds");

        let reloaded =
            read_bundle(&base_dir, "p5").expect("reloading the persisted bundle succeeds");
        assert_eq!(
            reloaded.len(),
            4,
            "every registered protocol layer must produce its own observation"
        );

        for (layer_name, expected_p99) in expected_p99_nanos_by_layer {
            let layer = layers
                .iter()
                .find(|layer| layer.layer == layer_name)
                .expect("test fixture error: every expected layer name must exist in `layers`");
            let matching = reloaded
                .iter()
                .find(|observation| {
                    observation.coordinate
                        == ObservationCoordinate::ProtocolLayer(layer_name.to_owned())
                })
                .unwrap_or_else(|| {
                    panic!("no persisted observation found for layer {layer_name:?}")
                });
            assert_eq!(matching.metadata, metadata);
            assert_eq!(matching.evidence.subject, EvidenceSubject::ProtocolOverhead);
            match &matching.evidence.kind {
                EvidenceKind::Latency(latency) => {
                    assert_eq!(
                    latency.p99_nanos, expected_p99,
                    "layer {layer_name:?}'s persisted p99 must match the HAND-COMPUTED expectation \
                     for ITS OWN samples, never another layer's"
                );
                    assert_eq!(latency.samples_nanos, layer.samples_nanos);
                }
                other => {
                    panic!("expected Latency evidence for layer {layer_name:?}, got {other:?}")
                }
            }
        }

        let _ = std::fs::remove_dir_all(&base_dir);
    }

    /// Proves the other half of 21c-S22's own acceptance criterion: a stale `ProtocolOverhead`-subject
    /// observation from an earlier hypothetical run (a different coordinate, simulating a previous
    /// process's own layer) is CLEARED — not merely appended past — before this run's own four fresh
    /// observations are written, establishing a genuine run boundary.
    #[test]
    fn persist_protocol_overhead_evidence_resets_the_subject_before_writing_this_runs_own_four_observations(
    ) {
        let base_dir = scratch_sidecar_dir("protocol-overhead-evidence-reset");
        let metadata = complete_metadata();

        let stale_observation = observation_with(
            EvidenceRecord {
                schema_version: EvidenceSchemaVersion::CURRENT,
                subject: EvidenceSubject::ProtocolOverhead,
                kind: EvidenceKind::Latency(
                    latency_evidence_from_samples(vec![999_999]).expect(
                        "a non-empty sample vector satisfies checked_p99_nanos's requirement",
                    ),
                ),
            },
            ObservationCoordinate::ProtocolLayer("stale_leg_from_a_previous_process".to_owned()),
        );
        write_fragment(&base_dir, "p5", std::slice::from_ref(&stale_observation))
            .expect("seeding the stale prior observation succeeds");

        let layers = [
            ProtocolLayerSamples {
                layer: "embedded",
                samples_nanos: vec![100_000],
            },
            ProtocolLayerSamples {
                layer: "direct_service",
                samples_nanos: vec![200_000],
            },
            ProtocolLayerSamples {
                layer: "json_adapter",
                samples_nanos: vec![300_000],
            },
            ProtocolLayerSamples {
                layer: "protobuf_adapter",
                samples_nanos: vec![400_000],
            },
        ];
        persist_protocol_overhead_evidence(&base_dir, "p5", &metadata, &layers)
            .expect("persisting this run's own four observations succeeds");

        let reloaded = read_bundle(&base_dir, "p5").expect("reloading succeeds");
        assert_eq!(
            reloaded.len(),
            4,
            "the stale observation must be CLEARED, not merely appended past"
        );
        assert!(
            reloaded.iter().all(|observation| observation.coordinate
                != ObservationCoordinate::ProtocolLayer(
                    "stale_leg_from_a_previous_process".to_owned()
                )),
            "the stale prior observation must not survive this run's own reset"
        );

        let _ = std::fs::remove_dir_all(&base_dir);
    }

    /// Proves 21c-S22's own precondition-safety guarantee (round-1 review finding, corrected in round-2 —
    /// see below): a genuinely EMPTY layer's samples is rejected as
    /// `ProtocolOverheadEvidenceError::EmptySamples` BEFORE the subject is ever reset or any file is
    /// written, so a pre-existing valid `ProtocolOverhead` bundle survives the rejected call EXACTLY
    /// unchanged. Seeds an EXISTING `ProtocolOverhead`-subject observation (round-2 review finding: seeding
    /// an UNRELATED `Hf1IndexedPointLookup` subject cannot catch a reset-before-validate regression, since
    /// `reset_subject` only ever clears the `ProtocolOverhead` subject specifically — resetting an ABSENT
    /// subject is a no-op regardless of whether validation ran first) — matching this file's own
    /// established `write_fragment_rejects_an_invalid_fragment_without_writing_anything`'s own convention
    /// for `harness::sink` itself.
    #[test]
    fn persist_protocol_overhead_evidence_rejects_an_empty_layers_samples_without_writing_anything()
    {
        let base_dir = scratch_sidecar_dir("protocol-overhead-evidence-reject-empty-samples");
        let metadata = complete_metadata();

        // Seed an existing VALID `ProtocolOverhead`-subject bundle first — the SAME subject this story's
        // own `reset_subject` call targets — so this test genuinely proves a reset-before-validate
        // regression would be caught (a stale `Hf1IndexedPointLookup` seed would survive even a buggy
        // reset, since `reset_subject` never touches any OTHER subject).
        let existing_valid_observation = observation_with(
            EvidenceRecord {
                schema_version: EvidenceSchemaVersion::CURRENT,
                subject: EvidenceSubject::ProtocolOverhead,
                kind: EvidenceKind::Latency(
                    latency_evidence_from_samples(vec![900_000]).expect(
                        "a non-empty sample vector satisfies checked_p99_nanos's requirement",
                    ),
                ),
            },
            ObservationCoordinate::ProtocolLayer("embedded".to_owned()),
        );
        write_fragment(
            &base_dir,
            "p5",
            std::slice::from_ref(&existing_valid_observation),
        )
        .expect("seeding the existing valid bundle succeeds");

        let layers = [
            ProtocolLayerSamples {
                layer: "embedded",
                samples_nanos: vec![100_000],
            },
            ProtocolLayerSamples {
                layer: "direct_service",
                samples_nanos: Vec::new(), // empty — the precondition failure this test exercises
            },
            ProtocolLayerSamples {
                layer: "json_adapter",
                samples_nanos: vec![300_000],
            },
            ProtocolLayerSamples {
                layer: "protobuf_adapter",
                samples_nanos: vec![400_000],
            },
        ];
        let result = persist_protocol_overhead_evidence(&base_dir, "p5", &metadata, &layers);
        match result {
            Err(ProtocolOverheadEvidenceError::EmptySamples { layer }) => {
                assert_eq!(layer, "direct_service");
            }
            other => panic!("expected an EmptySamples rejection, got {other:?}"),
        }

        // The pre-existing valid bundle survives the rejected call EXACTLY unchanged — proving the subject
        // was never reset and no layer was written.
        let reloaded =
            read_bundle(&base_dir, "p5").expect("reading after a rejected call still succeeds");
        assert_eq!(
            reloaded,
            vec![existing_valid_observation],
            "a rejected call must never alter the pre-existing valid bundle"
        );

        let _ = std::fs::remove_dir_all(&base_dir);
    }

    /// Proves the metadata-validation half of 21c-S22's own precondition-safety guarantee: genuinely
    /// INVALID metadata is rejected as `ProtocolOverheadEvidenceError::MetadataValidation` BEFORE the
    /// subject is ever reset or any file is written. Seeds an EXISTING `ProtocolOverhead`-subject
    /// observation for the SAME round-2 reason as the empty-samples test above.
    #[test]
    fn persist_protocol_overhead_evidence_rejects_invalid_metadata_without_writing_anything() {
        let base_dir = scratch_sidecar_dir("protocol-overhead-evidence-reject-invalid-metadata");

        let existing_valid_observation = observation_with(
            EvidenceRecord {
                schema_version: EvidenceSchemaVersion::CURRENT,
                subject: EvidenceSubject::ProtocolOverhead,
                kind: EvidenceKind::Latency(
                    latency_evidence_from_samples(vec![900_000]).expect(
                        "a non-empty sample vector satisfies checked_p99_nanos's requirement",
                    ),
                ),
            },
            ObservationCoordinate::ProtocolLayer("embedded".to_owned()),
        );
        write_fragment(
            &base_dir,
            "p5",
            std::slice::from_ref(&existing_valid_observation),
        )
        .expect("seeding the existing valid bundle succeeds");

        let invalid_metadata = ReproducibilityMetadata {
            dataset_node_count: 0,
            ..complete_metadata()
        };
        let layers = [
            ProtocolLayerSamples {
                layer: "embedded",
                samples_nanos: vec![100_000],
            },
            ProtocolLayerSamples {
                layer: "direct_service",
                samples_nanos: vec![200_000],
            },
            ProtocolLayerSamples {
                layer: "json_adapter",
                samples_nanos: vec![300_000],
            },
            ProtocolLayerSamples {
                layer: "protobuf_adapter",
                samples_nanos: vec![400_000],
            },
        ];
        let result =
            persist_protocol_overhead_evidence(&base_dir, "p5", &invalid_metadata, &layers);
        match result {
            Err(ProtocolOverheadEvidenceError::MetadataValidation(err)) => {
                assert_eq!(err, MetadataError::EmptyDataset);
            }
            other => panic!("expected a MetadataValidation rejection, got {other:?}"),
        }

        let reloaded =
            read_bundle(&base_dir, "p5").expect("reading after a rejected call still succeeds");
        assert_eq!(
            reloaded,
            vec![existing_valid_observation],
            "a rejected call must never alter the pre-existing valid bundle"
        );

        let _ = std::fs::remove_dir_all(&base_dir);
    }

    /// Proves 21c-S22's own layer-set-completeness guarantee (round-2 review finding): an empty, a
    /// missing-one, a duplicate, and an unrecognized-name layer set are ALL rejected as
    /// `ProtocolOverheadEvidenceError::LayerSet` BEFORE the subject is ever reset or any file is written —
    /// resetting real evidence without replacing it with a genuine four-layer bundle would otherwise be
    /// silently accepted. Seeds an EXISTING `ProtocolOverhead`-subject observation for the SAME reason as
    /// the empty-samples/invalid-metadata tests above.
    #[test]
    fn persist_protocol_overhead_evidence_rejects_an_incomplete_or_unexpected_layer_set_without_writing_anything(
    ) {
        let base_dir = scratch_sidecar_dir("protocol-overhead-evidence-reject-layer-set");
        let metadata = complete_metadata();

        let existing_valid_observation = observation_with(
            EvidenceRecord {
                schema_version: EvidenceSchemaVersion::CURRENT,
                subject: EvidenceSubject::ProtocolOverhead,
                kind: EvidenceKind::Latency(
                    latency_evidence_from_samples(vec![900_000]).expect(
                        "a non-empty sample vector satisfies checked_p99_nanos's requirement",
                    ),
                ),
            },
            ObservationCoordinate::ProtocolLayer("embedded".to_owned()),
        );
        write_fragment(
            &base_dir,
            "p5",
            std::slice::from_ref(&existing_valid_observation),
        )
        .expect("seeding the existing valid bundle succeeds");

        let empty: [ProtocolLayerSamples; 0] = [];
        let missing_one = [
            ProtocolLayerSamples {
                layer: "embedded",
                samples_nanos: vec![100_000],
            },
            ProtocolLayerSamples {
                layer: "direct_service",
                samples_nanos: vec![200_000],
            },
            ProtocolLayerSamples {
                layer: "json_adapter",
                samples_nanos: vec![300_000],
            },
            // "protobuf_adapter" missing
        ];
        let duplicate = [
            ProtocolLayerSamples {
                layer: "embedded",
                samples_nanos: vec![100_000],
            },
            ProtocolLayerSamples {
                layer: "embedded",
                samples_nanos: vec![110_000],
            },
            ProtocolLayerSamples {
                layer: "json_adapter",
                samples_nanos: vec![300_000],
            },
            ProtocolLayerSamples {
                layer: "protobuf_adapter",
                samples_nanos: vec![400_000],
            },
        ];
        let unrecognized_name = [
            ProtocolLayerSamples {
                layer: "embedded",
                samples_nanos: vec![100_000],
            },
            ProtocolLayerSamples {
                layer: "direct_service",
                samples_nanos: vec![200_000],
            },
            ProtocolLayerSamples {
                layer: "json_adapter",
                samples_nanos: vec![300_000],
            },
            ProtocolLayerSamples {
                layer: "not_a_real_layer",
                samples_nanos: vec![400_000],
            },
        ];

        for layers in [
            &empty[..],
            &missing_one[..],
            &duplicate[..],
            &unrecognized_name[..],
        ] {
            let result = persist_protocol_overhead_evidence(&base_dir, "p5", &metadata, layers);
            assert!(
                matches!(result, Err(ProtocolOverheadEvidenceError::LayerSet { .. })),
                "expected a LayerSet rejection for {:?}, got {result:?}",
                layers.iter().map(|l| l.layer).collect::<Vec<_>>()
            );

            // The pre-existing valid bundle survives EVERY rejected call EXACTLY unchanged.
            let reloaded =
                read_bundle(&base_dir, "p5").expect("reading after a rejected call still succeeds");
            assert_eq!(
                reloaded,
                vec![existing_valid_observation.clone()],
                "a rejected call must never alter the pre-existing valid bundle"
            );
        }

        let _ = std::fs::remove_dir_all(&base_dir);
    }

    use harness::stats::{
        checked_items_per_second, checked_p99_nanos, latency_evidence_from_samples,
    };

    #[test]
    fn latency_evidence_from_samples_matches_a_known_nearest_rank_worked_example() {
        // 1..=100 (ascending, distinct values): nearest-rank p99 of 100 samples is rank `ceil(0.99*100) = 99`
        // (1-based) — the 99th smallest value, i.e. `99`. A hand-verifiable worked case.
        let samples: Vec<u64> = (1..=100).collect();
        let latency = latency_evidence_from_samples(samples).expect("100 samples is well-defined");
        assert_eq!(latency.p99_nanos, 99);

        // Chained into 21c-S6's own validator: proves the CONSTRUCTED record is genuinely self-consistent,
        // not merely correct by inspection of `stats.rs`'s own code.
        let record = EvidenceRecord {
            schema_version: EvidenceSchemaVersion::CURRENT,
            subject: EvidenceSubject::Hf1IndexedPointLookup,
            kind: EvidenceKind::Latency(latency),
        };
        assert_eq!(validate_evidence_record(&record), Ok(()));
    }

    #[test]
    fn latency_evidence_from_samples_is_never_the_mean_or_median() {
        // 98 "fast" samples (100ns) and 2 "slow" outliers (50ms) — 2% of the distribution, enough for the
        // nearest-rank p99 (rank 99 of 100) to land ON an outlier. The arithmetic MEAN of this same set is
        // ~1.0001ms — deceptively close to HF-1's own 1ms contract floor, exactly the kind of value a
        // mean/median-as-p99 bug would produce. The CONSTRUCTED record's p99_nanos must be the 50ms outlier,
        // never the mean.
        let mut samples = vec![100u64; 98];
        samples.extend([50_000_000u64, 50_000_000u64]);
        let mean = samples.iter().sum::<u64>() / samples.len() as u64;
        assert!(
            (999_000..=1_001_000).contains(&mean),
            "test fixture sanity check: the mean should be suspiciously close to 1ms, was {mean}"
        );

        let latency = latency_evidence_from_samples(samples).expect("100 samples is well-defined");
        assert_eq!(
            latency.p99_nanos, 50_000_000,
            "p99 must reflect the tail, never the mean/median"
        );

        // Chained into 21c-S6's own validator: an independently-recomputed cross-check also confirms this.
        let record = EvidenceRecord {
            schema_version: EvidenceSchemaVersion::CURRENT,
            subject: EvidenceSubject::Hf1IndexedPointLookup,
            kind: EvidenceKind::Latency(latency),
        };
        assert_eq!(validate_evidence_record(&record), Ok(()));
    }

    #[test]
    fn checked_p99_nanos_returns_none_for_empty_input() {
        assert_eq!(checked_p99_nanos(&[]), None);
        assert_eq!(latency_evidence_from_samples(Vec::new()), None);
    }

    #[test]
    fn checked_items_per_second_returns_none_on_zero_elapsed_time() {
        assert_eq!(checked_items_per_second(1_000, 0), None);
    }

    #[test]
    fn checked_items_per_second_returns_none_on_overflow() {
        // `items_completed * 1_000_000_000` overflows `u64::MAX` for any `items_completed` this large.
        assert_eq!(checked_items_per_second(u64::MAX / 2, 1), None);
    }

    #[test]
    fn checked_items_per_second_computes_a_correct_rate() {
        // 60,000 items over exactly one second (1e9 ns) is 60,000 items/sec, hand-verifiable.
        assert_eq!(
            checked_items_per_second(60_000, 1_000_000_000),
            Some(60_000)
        );
        // 500 items over half a second (5e8 ns) is 1,000 items/sec.
        assert_eq!(checked_items_per_second(500, 500_000_000), Some(1_000));
    }

    use harness::fixture::{Fixture, TeardownError};

    #[test]
    fn fixture_teardown_restores_reservation_baseline_and_removes_the_temporary_database() {
        let fixture = Fixture::new();
        let db_path = fixture.database_path().to_owned();
        assert!(
            db_path.exists(),
            "the fixture's database file must exist before teardown"
        );

        // Real reads of every accessor (not merely construction sites): a fresh database has a positive
        // configured read-concurrency cap, the real started service is observably in a live lifecycle
        // state, and the dedicated runtime is current-thread-flavored, matching 21c-S2's own factory
        // contract.
        assert!(fixture.database().max_open_read_txns() > 0);
        let _ = fixture.service().state();
        assert_eq!(
            format!("{:?}", fixture.runtime().handle().runtime_flavor()),
            "CurrentThread"
        );

        fixture
            .teardown()
            .expect("a fresh, untouched fixture's baselines are trivially restored");

        assert!(
            !db_path.exists(),
            "the temporary database file must be removed after teardown"
        );
    }

    #[test]
    fn fixture_temp_file_raii_cleanup_removes_the_file_even_without_explicit_teardown() {
        let fixture = Fixture::new();
        let db_path = fixture.database_path().to_owned();
        assert!(
            db_path.exists(),
            "the fixture's database file must exist before it is dropped"
        );

        // Deliberately dropped WITHOUT calling `teardown()` — simulating an early return or panic. The
        // file-removal RAII guard must still fire. The service is NOT gracefully, explicitly, observably
        // shut down in this path (no D7 report, no typed error surfacing) — but its own last-owner `Drop`
        // safety nets (`WriterLaneInner::drop`, `IndexScheduler::drop`) still run regardless, so this is not
        // a genuine resource leak; it only forfeits the EXPLICIT teardown's ordered, observable outcome —
        // exactly the distinction this story's own design rationale documents.
        drop(fixture);

        assert!(
            !db_path.exists(),
            "the temporary database file must be removed even when teardown() is never called"
        );
    }

    #[test]
    fn fixture_teardown_detects_an_unreleased_reservation_and_an_open_snapshot() {
        use grax_core::resource::MemoryOwner;

        let fixture = Fixture::new();
        let db_path = fixture.database_path().to_owned();
        let cleanup_authority = fixture.cleanup_authority();

        // Holds a memory reservation AND an open read snapshot across `teardown()` — simulating a caller
        // bug (a leaked reservation guard, an un-dropped read transaction) — proving BOTH baseline checks
        // independently detect their own violation, AND that `teardown()` aggregates every violation found
        // rather than stopping at the first.
        let held_reservation = fixture
            .database()
            .governor()
            .try_reserve(MemoryOwner::Query, 4096)
            .expect("reserving a small amount against a fresh governor succeeds");
        let held_read_txn = fixture
            .database()
            .begin_read()
            .expect("opening a read snapshot on a fresh database succeeds");

        let result = fixture.teardown();
        let errors = result
            .expect_err("both an unreleased reservation and an open snapshot must be detected");
        // Exactly one `ReservationNotRestored` and one `SnapshotNotRestored` — ruling out an unrelated
        // `ServiceShutdownFailed`/`ServiceShutdownTaskFailed`, which would indicate a genuine bug elsewhere
        // (a weaker "contains at least these two" check would silently miss such a regression). A
        // `TempFileRemovalFailed` is explicitly PERMITTED here: `held_read_txn` is still alive at this
        // point, so the backing storage is genuinely still open via the TEST's own handle (closing the
        // fixture's owner inside `teardown` only releases the fixture's own reference, not a caller-held
        // one), and portable checked cleanup may therefore refuse until that handle is released.
        let reservation_violations = errors
            .iter()
            .filter(|error| matches!(error, TeardownError::ReservationNotRestored { .. }))
            .count();
        let snapshot_violations = errors
            .iter()
            .filter(|error| matches!(error, TeardownError::SnapshotNotRestored { .. }))
            .count();
        let unexpected_violations: Vec<_> = errors
            .iter()
            .filter(|error| {
                !matches!(
                    error,
                    TeardownError::ReservationNotRestored { .. }
                        | TeardownError::SnapshotNotRestored { .. }
                        | TeardownError::TempFileRemovalFailed
                )
            })
            .collect();
        assert_eq!(
            reservation_violations, 1,
            "expected exactly one ReservationNotRestored violation, got {errors:?}"
        );
        assert_eq!(
            snapshot_violations, 1,
            "expected exactly one SnapshotNotRestored violation, got {errors:?}"
        );
        assert!(
            unexpected_violations.is_empty(),
            "expected no ServiceShutdownFailed/ServiceShutdownTaskFailed violation, got {errors:?}"
        );

        // Now release both, proving the violations were genuinely caused by the held resources, not by an
        // unrelated bug.
        drop(held_reservation);
        drop(held_read_txn);

        // `teardown()` already ran its own checked cleanup attempt, which may have been refused while
        // `held_read_txn` was alive. Now that nothing still holds storage open, retry through the
        // fixture's retained portable authority and require success, so this test leaves neither the
        // database nor its reserved sandbox behind.
        cleanup_authority
            .checked_cleanup()
            .expect("checked cleanup succeeds after every external database handle is released");
        assert!(
            !db_path.exists(),
            "the temporary database file must be absent once every handle has been released"
        );
    }

    #[test]
    fn fixture_teardown_reports_caller_resources_released_concurrently_after_teardown_begins() {
        use grax_core::resource::MemoryOwner;

        // The standing guard that teardown's baseline comparison stays IMMEDIATE and intolerant. Two
        // rejected 21c-S33 designs would each have broken it: one waited for the aggregate counters to
        // converge back to baseline, and one blocked in a scheduler `join()` before reading them. Either
        // delay hands a caller-owned resource held at teardown entry a window in which another thread can
        // release it and escape detection — `Reservation` is `Send + 'static`, so that is a perfectly
        // legal thing for a caller to do, and exactly the lifecycle violation this harness exists to
        // catch.
        //
        // Here the resources are held as `teardown()` is called and released by ANOTHER thread shortly
        // afterwards, so in the overwhelmingly common scheduling both violations must still be reported.
        //
        // **Probabilistic coverage, not a deterministic proof** (round-6 review finding): the releaser's
        // sleep is not synchronised against actual entry into `teardown`, so a teardown thread descheduled
        // for longer than the sleep would see both resources already released. It reliably catches a design
        // that waits SECONDS — negative-controlled: reintroducing a one-second tolerance window makes it
        // fail — and exists to stop such a design being reintroduced unnoticed, not to prove intolerance.
        // A deterministic version would need a teardown-entry hook.
        let fixture = Fixture::new();

        let held_reservation = fixture
            .database()
            .governor()
            .try_reserve(MemoryOwner::Query, 4096)
            .expect("reserving a small amount against a fresh governor succeeds");
        let held_read_txn = fixture
            .database()
            .begin_read()
            .expect("opening a read snapshot on a fresh database succeeds");

        let releaser = std::thread::spawn(move || {
            // Chosen to be comfortably longer than teardown's own (immediate) comparison takes in
            // practice, yet far shorter than the rejected design's multi-second tolerance window. NOT a
            // synchronisation point — see this test's doc comment for why that makes the coverage
            // probabilistic.
            std::thread::sleep(std::time::Duration::from_millis(300));
            drop(held_read_txn);
            drop(held_reservation);
        });

        let result = fixture.teardown();
        releaser
            .join()
            .expect("the releasing thread does not panic");

        let errors = result.expect_err(
        "a caller resource still held as teardown begins must be reported even though another thread \
         releases it moments later",
    );
        assert!(
            errors
                .iter()
                .any(|error| matches!(error, TeardownError::ReservationNotRestored { .. })),
            "the late-released reservation must still be reported, got {errors:?}"
        );
        assert!(
            errors
                .iter()
                .any(|error| matches!(error, TeardownError::SnapshotNotRestored { .. })),
            "the late-released snapshot must still be reported, got {errors:?}"
        );
    }

    #[test]
    fn fixture_teardown_succeeds_after_a_held_reservation_and_snapshot_are_released_first() {
        use grax_core::resource::MemoryOwner;

        let fixture = Fixture::new();

        // Holds a reservation and a read snapshot, then releases BOTH before calling `teardown()` —
        // exercising a genuine allocate → release → successful-teardown round trip (round-2 review finding:
        // the happy-path test never allocated anything extra, so it never actually proved restoration, only
        // an already-trivial baseline).
        let held_reservation = fixture
            .database()
            .governor()
            .try_reserve(MemoryOwner::Query, 4096)
            .expect("reserving a small amount against a fresh governor succeeds");
        let held_read_txn = fixture
            .database()
            .begin_read()
            .expect("opening a read snapshot on a fresh database succeeds");
        drop(held_reservation);
        drop(held_read_txn);

        fixture
            .teardown()
            .expect("teardown succeeds once the held reservation and snapshot are released first");
    }

    use harness::dataset::{build_dataset, DatasetProfile};

    #[test]
    fn build_dataset_is_deterministic_across_two_separate_databases() {
        let profile = DatasetProfile {
            node_count: 32,
            edges_per_node: 4,
            seed: 0xD474_5E7C,
        };

        // Two INDEPENDENT fixtures (each a freshly-created, separate temporary database) — the real
        // reproducibility proof this story's acceptance requires: repeated construction from the SAME
        // profile against SEPARATE databases must yield the same logical fingerprint and index/degree facts.
        let fixture_a = Fixture::new();
        let fingerprint_a = build_dataset(fixture_a.database(), &profile);
        fixture_a
            .teardown()
            .expect("the first fixture's baseline is restored and its resources release cleanly");

        let fixture_b = Fixture::new();
        let fingerprint_b = build_dataset(fixture_b.database(), &profile);
        fixture_b
            .teardown()
            .expect("the second fixture's baseline is restored and its resources release cleanly");

        // A full `PartialEq` comparison — every field (node/edge counts, the index's own maintained
        // live-entry-count statistic, a real read-back sample out-degree, and the key-based structure
        // checksum) must match.
        assert_eq!(
            fingerprint_a, fingerprint_b,
            "the same profile against two separate databases must yield an identical fingerprint"
        );
    }

    use harness::workload::LogicalWorkload;

    #[test]
    fn logical_workload_derives_equivalent_requests_across_every_surface() {
        // A distinctive, nonzero key (round-1 review finding #4) — using 0 would not catch a constructor
        // that accidentally hard-codes 0 instead of propagating `key_value`.
        const KEY: i64 = 7;
        let workload = LogicalWorkload::point_lookup(0xD474_5E7C, KEY);

        let embedded = workload.to_embedded_request();
        let service = workload.to_service_request();
        let json = workload.to_json_request();
        let protobuf = workload.to_protobuf_request();

        // Same STATEMENT across all four.
        assert_eq!(embedded.statement, LogicalWorkload::POINT_LOOKUP_STATEMENT);
        assert_eq!(service.statement, LogicalWorkload::POINT_LOOKUP_STATEMENT);
        assert_eq!(json.wire.statement, LogicalWorkload::POINT_LOOKUP_STATEMENT);
        assert_eq!(
            protobuf.wire.statement,
            LogicalWorkload::POINT_LOOKUP_STATEMENT
        );

        // Same PARAMETER value ("key" = KEY), decoded back to a canonical `i64` per surface, AND exactly one
        // parameter per surface (round-1 review finding #4 — a weaker "contains key=KEY" check would miss an
        // extra, unexpected parameter appearing on one surface). `grax::Value` deliberately does not derive
        // `PartialEq` (comparison must go through `grax_core::cmp`'s regimes, per its own doc comment), so
        // match on the specific `Int` variant instead of `==`.
        assert_eq!(embedded.parameters.len(), 1);
        assert!(matches!(
            embedded.parameters.get("key"),
            Some(grax::Value::Int(KEY))
        ));
        assert_eq!(service.parameters.len(), 1);
        assert!(matches!(
            service.parameters.get("key"),
            Some(grax::Value::Int(KEY))
        ));
        assert_eq!(json.wire.params.len(), 1);
        assert_eq!(
            json.wire.params.get("key"),
            Some(&grax_wire::WireCell::Int(KEY))
        );
        assert_eq!(protobuf.wire.parameters.len(), 1);
        let protobuf_key = protobuf
            .wire
            .parameters
            .iter()
            .find(|param| param.name == "key")
            .and_then(|param| param.value.as_ref())
            .and_then(|value| value.kind.as_ref());
        assert!(matches!(
            protobuf_key,
            Some(grax_wire::proto::value::Kind::IntValue(KEY))
        ));

        // Same SEED IDENTITY across all four — including the workload's own accessor, proving the derived
        // bundles genuinely propagate it rather than each independently hard-coding a matching value.
        assert_eq!(workload.seed_identity(), 0xD474_5E7C);
        assert_eq!(embedded.seed_identity, workload.seed_identity());
        assert_eq!(service.seed_identity, workload.seed_identity());
        assert_eq!(json.seed_identity, workload.seed_identity());
        assert_eq!(protobuf.seed_identity, workload.seed_identity());

        // Same EXPECTED LOGICAL RESULT across all four — including the workload's own accessor.
        let expected = harness::workload::ExpectedLogicalResult {
            row_count: 1,
            returned_key: KEY,
        };
        assert_eq!(workload.expected(), expected);
        assert_eq!(embedded.expected, expected);
        assert_eq!(service.expected, expected);
        assert_eq!(json.expected, expected);
        assert_eq!(protobuf.expected, expected);

        // The "service" request additionally carries a `QueryMode`, distinguishing it from the embedded one.
        assert_eq!(service.mode, grax_server::QueryMode::Auto);
    }

    use harness::direct::{run_paired, Stage};

    #[test]
    fn direct_execution_legs_agree_on_result_and_retain_distinct_stage_observations() {
        let fixture = Fixture::new();

        let dataset_profile = DatasetProfile {
            node_count: 32,
            edges_per_node: 4,
            seed: 0xD474_5E7C,
        };
        build_dataset(fixture.database(), &dataset_profile);

        // Key 0 is a REAL node in the just-built dataset (every profile always creates a node with key 0).
        let workload = LogicalWorkload::point_lookup(dataset_profile.seed, 0);
        let paired = run_paired(&fixture, &workload);

        // Both legs agree on the SAME logical result, matching the workload's own stated expectation.
        assert_eq!(paired.embedded.row_count, workload.expected().row_count);
        assert_eq!(
            paired.embedded.returned_key,
            workload.expected().returned_key
        );
        assert_eq!(paired.service.row_count, workload.expected().row_count);
        assert_eq!(
            paired.service.returned_key,
            workload.expected().returned_key
        );

        // ...while their STAGE facts remain genuinely distinct — the embedded leg has no lane concept, the
        // service leg reports its own authoritative "read" classification.
        assert_eq!(paired.embedded.stage, Stage::Direct);
        assert_eq!(paired.service.stage, Stage::Lane("read"));
        assert_ne!(paired.embedded.stage, paired.service.stage);

        fixture
            .teardown()
            .expect("the fixture's baseline is restored and its resources release cleanly");
    }

    use harness::direct::run_embedded;
    use harness::json::run_json;

    #[test]
    fn json_adapter_leg_agrees_with_the_direct_runner_and_carries_its_own_encode_decode_facts() {
        let fixture = Fixture::new();

        let dataset_profile = DatasetProfile {
            node_count: 32,
            edges_per_node: 4,
            seed: 0xD474_5E7C,
        };
        build_dataset(fixture.database(), &dataset_profile);

        let workload = LogicalWorkload::point_lookup(dataset_profile.seed, 0);

        // The direct runner's own embedded leg (21c-S12) is this story's own baseline to compare against.
        let direct = run_embedded(fixture.database(), &workload);
        let json = run_json(fixture.service(), fixture.runtime(), &workload);

        // The JSON leg yields the SAME logical result as the direct runner.
        assert_eq!(json.row_count, direct.row_count);
        assert_eq!(json.returned_key, direct.returned_key);
        assert_eq!(json.row_count, workload.expected().row_count);
        assert_eq!(json.returned_key, workload.expected().returned_key);

        // ...while carrying its own separately identifiable encode/decode facts, present ONLY on this leg.
        assert!(
            json.request_bytes > 0,
            "the encoded JSON request must be non-empty"
        );
        assert!(
            json.response_bytes > 0,
            "the raw JSON response must be non-empty"
        );

        fixture
            .teardown()
            .expect("the fixture's baseline is restored and its resources release cleanly");
    }

    use harness::protobuf::run_protobuf;

    #[test]
    fn protobuf_adapter_leg_agrees_with_the_direct_runner_and_carries_its_own_encode_decode_facts()
    {
        let fixture = Fixture::new();

        let dataset_profile = DatasetProfile {
            node_count: 32,
            edges_per_node: 4,
            seed: 0xD474_5E7C,
        };
        build_dataset(fixture.database(), &dataset_profile);

        let workload = LogicalWorkload::point_lookup(dataset_profile.seed, 0);

        // The direct runner's own embedded leg (21c-S12) is this story's own baseline to compare against.
        let direct = run_embedded(fixture.database(), &workload);
        let protobuf = run_protobuf(fixture.service(), fixture.runtime(), &workload);

        // The protobuf leg yields the SAME logical result as the direct runner.
        assert_eq!(protobuf.row_count, direct.row_count);
        assert_eq!(protobuf.returned_key, direct.returned_key);
        assert_eq!(protobuf.row_count, workload.expected().row_count);
        assert_eq!(protobuf.returned_key, workload.expected().returned_key);

        // ...while carrying its own separately identifiable encode/decode facts, present ONLY on this leg.
        assert!(
            protobuf.request_bytes > 0,
            "the encoded protobuf request must be non-empty"
        );
        assert!(
            protobuf.response_bytes > 0,
            "the streamed protobuf response must be non-empty"
        );

        fixture
            .teardown()
            .expect("the fixture's baseline is restored and its resources release cleanly");
    }

    use harness::direct::run_service;

    /// Proves 21c-S15's own single acceptance criterion under ordinary `cargo nextest`, not merely under
    /// Criterion's `--test` mode: all four already-tested runners (`run_embedded`/`run_service`/`run_json`/
    /// `run_protobuf`) agree with the workload's own expected logical result when dispatched against the
    /// SAME seeded fixture/dataset/workload — the same correctness property `protocol_overhead`'s own
    /// pre-flight sanity check asserts before its four timed Criterion sub-benchmarks run.
    #[test]
    fn protocol_overhead_layers_agree_with_the_expected_logical_result() {
        let fixture = Fixture::new();

        let dataset_profile = DatasetProfile {
            node_count: 32,
            edges_per_node: 4,
            seed: 0xD474_5E7C,
        };
        build_dataset(fixture.database(), &dataset_profile);

        let workload = LogicalWorkload::point_lookup(dataset_profile.seed, 0);
        let expected = workload.expected();

        let embedded = run_embedded(fixture.database(), &workload);
        assert_eq!(embedded.row_count, expected.row_count);
        assert_eq!(embedded.returned_key, expected.returned_key);

        let service = run_service(fixture.service(), fixture.runtime(), &workload);
        assert_eq!(service.row_count, expected.row_count);
        assert_eq!(service.returned_key, expected.returned_key);
        // The embedded facade has no lane concept at all; the service always classifies a statement into
        // one — these two `Stage` facts must never agree, even though the logical result does.
        assert_ne!(embedded.stage, service.stage);

        let json = run_json(fixture.service(), fixture.runtime(), &workload);
        assert_eq!(json.row_count, expected.row_count);
        assert_eq!(json.returned_key, expected.returned_key);

        let protobuf = run_protobuf(fixture.service(), fixture.runtime(), &workload);
        assert_eq!(protobuf.row_count, expected.row_count);
        assert_eq!(protobuf.returned_key, expected.returned_key);

        fixture
            .teardown()
            .expect("the fixture's baseline is restored and its resources release cleanly");
    }

    /// Proves 21c-S16's own single acceptance criterion: a `Fixture` built via `with_config` genuinely
    /// starts its `ExecutionService` with the CALLER-SUPPLIED config, not a silently-substituted default.
    #[test]
    fn fixture_with_config_starts_the_service_with_the_caller_supplied_config() {
        let non_default_config = grax_server::ServerConfig {
            max_read_concurrency: 4,
            ..grax_server::ServerConfig::default()
        };
        // Guards the test's own premise: a config that happens to equal the default would make this
        // assertion trivially true regardless of whether `with_config` actually threads its argument
        // through.
        assert_ne!(
            non_default_config.max_read_concurrency,
            grax_server::ServerConfig::default().max_read_concurrency
        );

        let fixture = Fixture::with_config(non_default_config.clone());

        assert_eq!(
            fixture.service().config_fingerprint(),
            non_default_config.fingerprint()
        );
        assert_ne!(
            fixture.service().config_fingerprint(),
            grax_server::ServerConfig::default().fingerprint()
        );

        fixture
            .teardown()
            .expect("the fixture's baseline is restored and its resources release cleanly");
    }

    use harness::read_executor_scaling::{
        config_with_concurrency, run_concurrency_point, CONFIGURED_READ_CONCURRENCY,
    };

    /// Proves 21c-S17's own single acceptance criterion: `read_executor_scaling`'s three curve points
    /// (below/at/over the configured `max_read_concurrency`) all dispatch correctly, with every one of the
    /// 7 total requests (1 + 2 + 4) agreeing with the workload's own expected logical result.
    #[test]
    fn read_executor_scaling_points_agree_with_the_expected_result_below_at_and_over_the_configured_cap(
    ) {
        let fixture = Fixture::with_config(config_with_concurrency(CONFIGURED_READ_CONCURRENCY));

        let dataset_profile = DatasetProfile {
            node_count: 32,
            edges_per_node: 4,
            seed: 0xD474_5E7C,
        };
        build_dataset(fixture.database(), &dataset_profile);

        let workload = LogicalWorkload::point_lookup(dataset_profile.seed, 0);
        let expected = workload.expected();

        // below_cap: offered (1) < configured (2).
        let below = run_concurrency_point(&fixture, &workload, 1);
        assert_eq!(below.len(), 1);

        // at_cap: offered (2) == configured (2).
        let at = run_concurrency_point(&fixture, &workload, CONFIGURED_READ_CONCURRENCY);
        assert_eq!(at.len(), CONFIGURED_READ_CONCURRENCY);

        // over_cap: offered (4) > configured (2) — genuinely queues two of the four requests behind the
        // execution semaphore, rather than being admission-rejected (`max_inflight_reads` defaults to 256).
        let over = run_concurrency_point(&fixture, &workload, 4);
        assert_eq!(over.len(), 4);

        for result in below.iter().chain(at.iter()).chain(over.iter()) {
            assert_eq!(result.row_count, expected.row_count);
            assert_eq!(result.returned_key, expected.returned_key);
        }

        fixture
            .teardown()
            .expect("the fixture's baseline is restored and its resources release cleanly");
    }

    use harness::read_executor_scaling::{
        assert_bound_audit_holds, run_audited_concurrency_point, CURVE_POINTS,
        OVERSUBSCRIBED_QUEUEING_PROBE,
    };

    /// Proves 21c-S18's own single acceptance criterion — "every completed scaling point carries a
    /// successful bound audit" (round-3-response finding 3: previously only ONE separate, synthetic point
    /// was audited, so the curve's own three points carried no audit at all). Drives EVERY point in
    /// `CURVE_POINTS` — the SAME array the bench crate root registers its three TIMED sub-benchmarks
    /// from, so the audited coordinates cannot drift from the measured ones — through
    /// `run_audited_concurrency_point`, asserting all FIVE bounds the criterion names: the execution cap,
    /// the "queued work owns no snapshot" rule, the FIFO admission cap, the storage snapshot cap, and the
    /// governor ceiling. `run_audited_concurrency_point` builds its OWN dedicated, scheduler-isolated
    /// fixture internally (round-1 review correction — see its own doc for why), so this test does not
    /// build one of its own.
    ///
    /// Genuine-queueing observation is deliberately NOT asserted here: a below-cap point (offered `1`)
    /// correctly never queues. That separate obligation is proven by
    /// [`read_executor_scaling_audit_observes_genuine_queueing_when_oversubscribed`] below.
    #[test]
    fn read_executor_scaling_audit_confirms_bounds_at_every_curve_point() {
        let dataset_profile = DatasetProfile {
            node_count: 32,
            edges_per_node: 4,
            seed: 0xD474_5E7C,
        };
        let workload = LogicalWorkload::point_lookup(dataset_profile.seed, 0);

        for &(name, offered) in &CURVE_POINTS {
            let audited = run_audited_concurrency_point(&dataset_profile, &workload, offered);
            assert!(
                !audited.samples.is_empty(),
                "curve point {name} (offered {offered}) produced no audit samples"
            );
            assert_bound_audit_holds(&audited, offered, &workload);
        }
    }

    /// Proves this story's own ADDITIONAL rigor beyond the bound audit itself: that genuine queueing is
    /// actually OBSERVED, not merely theoretically possible. Drives a deliberately oversubscribed probe
    /// (`OVERSUBSCRIBED_QUEUEING_PROBE` = 16, eight times the configured cap — round-1 review correction,
    /// widening the window in which queued work genuinely exists for the sampler to observe) and asserts
    /// at least one sample shows `read_queue_depth > 0`, alongside the same five bounds every curve point
    /// is held to.
    ///
    /// This remains a COVERAGE-based guarantee, not a per-run formal one: the occupier gate confirms
    /// spawn ORDER deterministically (`wait_until_active_reads_at_least`, round-3 finding #1), but Tokio
    /// makes no wall-clock scheduling promise, so an occupier could in principle finish before a queued
    /// task is first polled. See `read_executor_scaling.rs`'s own module doc for the full accounting.
    #[test]
    fn read_executor_scaling_audit_observes_genuine_queueing_when_oversubscribed() {
        let dataset_profile = DatasetProfile {
            node_count: 32,
            edges_per_node: 4,
            seed: 0xD474_5E7C,
        };
        let workload = LogicalWorkload::point_lookup(dataset_profile.seed, 0);

        let audited = run_audited_concurrency_point(
            &dataset_profile,
            &workload,
            OVERSUBSCRIBED_QUEUEING_PROBE,
        );
        assert_bound_audit_holds(&audited, OVERSUBSCRIBED_QUEUEING_PROBE, &workload);

        assert!(
        audited
            .samples
            .iter()
            .any(|sample| sample.read_queue_depth > 0),
        "expected at least one sample to observe genuine queueing (read_queue_depth > 0) for an \
         oversubscribed point; samples: {:?}",
        audited.samples
    );
    }

    /// Witness for the occupier hold: with the hold armed, a cap's worth of reads are admitted and
    /// STAY admitted (they cannot finish) until the hold is dropped, so the audited wait observes them
    /// at one instant by construction rather than by winning a race. Dropping the hold lets them
    /// finish, and a read dispatched after the drop is not held.
    #[test]
    fn the_occupier_hold_keeps_a_cap_of_reads_admitted_until_it_is_dropped() {
        let fixture = Fixture::with_config(config_with_concurrency(CONFIGURED_READ_CONCURRENCY));
        let dataset_profile = DatasetProfile {
            node_count: 32,
            edges_per_node: 4,
            seed: 0xD474_5E7C,
        };
        build_dataset(fixture.database(), &dataset_profile);
        let workload = LogicalWorkload::point_lookup(dataset_profile.seed, 0);
        let service = std::sync::Arc::clone(fixture.service());
        let finished = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));

        let run_one = |service: std::sync::Arc<grax_server::ExecutionService>,
                       finished: std::sync::Arc<std::sync::atomic::AtomicUsize>,
                       request: harness::workload::ServiceRequest| async move {
            let mut lane: Option<&'static str> = None;
            let outcome = service
                .execute_query(
                    request.mode,
                    request.statement,
                    request.parameters,
                    None,
                    &mut lane,
                )
                .await
                .expect("the read is accepted");
            let grax_server::QueryOutcome::Read(mut handle) = outcome else {
                panic!("a read statement must route to a read handle");
            };
            while handle
                .next_batch()
                .await
                .expect("draining the read succeeds")
                .is_some()
            {}
            finished.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
        };

        fixture.runtime().block_on(async {
            service.reset_active_reads_peak();
            let hold = service.hold_reads_until_dropped();
            let mut tasks = Vec::new();
            for _ in 0..CONFIGURED_READ_CONCURRENCY {
                tasks.push(tokio::spawn(run_one(
                    std::sync::Arc::clone(&service),
                    std::sync::Arc::clone(&finished),
                    workload.to_service_request(),
                )));
            }
            tokio::time::timeout(
                std::time::Duration::from_secs(30),
                service.wait_until_active_reads_at_least(CONFIGURED_READ_CONCURRENCY),
            )
            .await
            .expect("the held reads are admitted");

            // Every read is confirmed parked on the closed latch (bounded by the 30 s hang guard), so none
            // can finish while it stays closed; the yields below only give a wrongly-finishing read the
            // chance to show.
            tokio::time::timeout(std::time::Duration::from_secs(30), async {
                while hold.parked() < CONFIGURED_READ_CONCURRENCY {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("every held read parks on the latch");
            for _ in 0..200 {
                tokio::task::yield_now().await;
            }
            assert_eq!(hold.parked(), CONFIGURED_READ_CONCURRENCY);
            assert_eq!(
                service.active_reads(),
                CONFIGURED_READ_CONCURRENCY,
                "the cap's worth of reads is still admitted at one instant"
            );
            assert_eq!(finished.load(std::sync::atomic::Ordering::Acquire), 0);

            drop(hold);
            for task in tasks {
                task.await.expect("a held read completes once released");
            }
            assert_eq!(
                finished.load(std::sync::atomic::Ordering::Acquire),
                CONFIGURED_READ_CONCURRENCY
            );

            // A read dispatched after the drop is not held.
            tokio::time::timeout(
                std::time::Duration::from_secs(30),
                run_one(
                    std::sync::Arc::clone(&service),
                    std::sync::Arc::clone(&finished),
                    workload.to_service_request(),
                ),
            )
            .await
            .expect("a read after the release is not held");
        });

        fixture
            .teardown()
            .expect("the fixture's baseline is restored and its resources release cleanly");
    }

    use harness::read_executor_scaling::{
        persist_read_executor_scaling_evidence, ScalingEvidenceError, ScalingPointSamples,
    };

    /// Proves 21c-S23's "evidence describes the run the audit validated" property directly: the audited
    /// runner returns timing facts for the SAME dispatch it bounded — one latency per dispatched request,
    /// a non-zero wall-clock span, and every individual latency contained within that span (a single
    /// request cannot outlast the dispatch phase that contains it).
    #[test]
    fn audited_concurrency_point_carries_timing_for_the_same_dispatch_it_audited() {
        let dataset_profile = DatasetProfile {
            node_count: 32,
            edges_per_node: 4,
            seed: 0xD474_5E7C,
        };
        let workload = LogicalWorkload::point_lookup(dataset_profile.seed, 0);

        for &(name, offered) in &CURVE_POINTS {
            let audited = run_audited_concurrency_point(&dataset_profile, &workload, offered);
            assert_eq!(
                audited.latencies_nanos.len(),
                audited.results.len(),
                "point {name}: exactly one latency per dispatched request"
            );
            assert_eq!(audited.latencies_nanos.len(), offered);
            assert!(
                audited.elapsed_nanos > 0,
                "point {name}: the dispatch phase must have a non-zero wall-clock span"
            );
            for &latency in &audited.latencies_nanos {
                assert!(
                    latency <= audited.elapsed_nanos,
                    "point {name}: a single request's latency ({latency}) cannot exceed the whole \
                 dispatch phase it happened inside ({})",
                    audited.elapsed_nanos
                );
            }
        }
    }

    /// Builds one point's evidence inputs with the given coordinate/timing facts.
    fn scaling_point(
        offered: usize,
        latencies_nanos: Vec<u64>,
        elapsed_nanos: u64,
    ) -> ScalingPointSamples {
        ScalingPointSamples {
            configured_concurrency: CONFIGURED_READ_CONCURRENCY,
            offered_concurrency: offered,
            latencies_nanos,
            elapsed_nanos,
        }
    }

    /// This story's own curve: one point per `CURVE_POINTS` entry, each with `offered` latency samples.
    fn curve_points_fixture() -> Vec<ScalingPointSamples> {
        CURVE_POINTS
            .iter()
            .map(|&(_name, offered)| {
                scaling_point(
                    offered,
                    (0..offered).map(|i| 1_000 + i as u64).collect(),
                    10_000_000,
                )
            })
            .collect()
    }

    /// Proves 21c-S23's own single acceptance criterion: one `read_executor_scaling` curve emits, for
    /// EVERY executed curve point, a UNIQUELY ADDRESSED latency/throughput PAIR — two `Observation`s
    /// sharing that point's own `ScalingPoint` coordinate, one `Latency` and one `Throughput`, both under
    /// `EvidenceSubject::ReadExecutorScaling`, each bound to metadata whose `concurrency` is that point's
    /// own offered concurrency and whose `sample_count` is that point's own sample count.
    #[test]
    fn persist_read_executor_scaling_evidence_emits_a_uniquely_addressed_latency_throughput_pair_per_point(
    ) {
        let base_dir = scratch_sidecar_dir("scaling-evidence-pair-per-point");
        let points = curve_points_fixture();

        persist_read_executor_scaling_evidence(&base_dir, "p5", &complete_metadata(), &points)
            .expect("persisting a well-formed curve succeeds");

        let reloaded = read_bundle(&base_dir, "p5").expect("reading back the curve succeeds");
        assert_eq!(
            reloaded.len(),
            CURVE_POINTS.len() * 2,
            "every curve point must contribute exactly one latency and one throughput observation"
        );

        for &(name, offered) in &CURVE_POINTS {
            let expected_coordinate = ObservationCoordinate::ScalingPoint {
                configured_concurrency: CONFIGURED_READ_CONCURRENCY,
                offered_concurrency: offered,
            };
            let for_point: Vec<_> = reloaded
                .iter()
                .filter(|observation| observation.coordinate == expected_coordinate)
                .collect();
            assert_eq!(
            for_point.len(),
            2,
            "curve point {name} (offered {offered}) must be uniquely addressed by exactly one pair"
        );

            let mut saw_latency = false;
            let mut saw_throughput = false;
            for observation in &for_point {
                assert_eq!(
                    observation.evidence.subject,
                    EvidenceSubject::ReadExecutorScaling
                );
                // Metadata is bound PER POINT (21c-S3's own documented intent for `concurrency`).
                assert_eq!(observation.metadata.concurrency, offered);
                assert_eq!(observation.metadata.sample_count, offered);
                match &observation.evidence.kind {
                    EvidenceKind::Latency(latency) => {
                        saw_latency = true;
                        assert_eq!(latency.samples_nanos.len(), offered);
                    }
                    EvidenceKind::Throughput(throughput) => {
                        saw_throughput = true;
                        assert_eq!(throughput.items_completed, offered as u64);
                        assert_eq!(throughput.elapsed_nanos, 10_000_000);
                        assert_eq!(throughput.unit, "queries");
                    }
                    other => panic!("unexpected evidence kind for a scaling point: {other:?}"),
                }
            }
            assert!(
                saw_latency && saw_throughput,
                "curve point {name} must carry BOTH a latency and a throughput observation"
            );
        }

        validate_evidence_bundle(
            &reloaded
                .iter()
                .map(|observation| observation.evidence.clone())
                .collect::<Vec<_>>(),
        )
        .expect("the emitted curve is a semantically valid bundle");

        let _ = std::fs::remove_dir_all(&base_dir);
    }

    /// The `ReadExecutorScaling` subject is RESET exactly once before this run's own curve accumulates, so
    /// a previous, separate process's stale curve is replaced rather than silently mixed in (21c-S7/S21).
    #[test]
    fn persist_read_executor_scaling_evidence_resets_the_subject_before_writing_this_runs_own_curve(
    ) {
        let base_dir = scratch_sidecar_dir("scaling-evidence-reset");

        let stale = observation_with(
            EvidenceRecord {
                schema_version: EvidenceSchemaVersion::CURRENT,
                subject: EvidenceSubject::ReadExecutorScaling,
                kind: EvidenceKind::Latency(
                    latency_evidence_from_samples(vec![999_999_999])
                        .expect("a non-empty sample vector is valid"),
                ),
            },
            ObservationCoordinate::ScalingPoint {
                configured_concurrency: 999,
                offered_concurrency: 999,
            },
        );
        // A DIFFERENT subject must survive the reset untouched.
        let other_subject = observation_with(
            EvidenceRecord {
                schema_version: EvidenceSchemaVersion::CURRENT,
                subject: EvidenceSubject::ProtocolOverhead,
                kind: EvidenceKind::Latency(
                    latency_evidence_from_samples(vec![1_234]).expect("non-empty is valid"),
                ),
            },
            ObservationCoordinate::ProtocolLayer("embedded".to_owned()),
        );
        write_fragment(&base_dir, "p5", &[stale.clone(), other_subject.clone()])
            .expect("seeding the stale bundle succeeds");

        persist_read_executor_scaling_evidence(
            &base_dir,
            "p5",
            &complete_metadata(),
            &curve_points_fixture(),
        )
        .expect("persisting the fresh curve succeeds");

        let reloaded = read_bundle(&base_dir, "p5").expect("reading back succeeds");
        assert!(
            !reloaded.contains(&stale),
            "the stale ReadExecutorScaling observation must not survive this run's own reset"
        );
        assert!(
            reloaded.contains(&other_subject),
            "resetting ReadExecutorScaling must not disturb a DIFFERENT subject's observations"
        );
        assert_eq!(
            reloaded
                .iter()
                .filter(|o| o.evidence.subject == EvidenceSubject::ReadExecutorScaling)
                .count(),
            CURVE_POINTS.len() * 2
        );

        let _ = std::fs::remove_dir_all(&base_dir);
    }

    /// An empty curve, or one with a duplicated coordinate, is REFUSED before any sidecar mutation — so a
    /// malformed curve can never reset the subject and then publish nothing (or publish an ambiguously
    /// addressed pair).
    #[test]
    fn persist_read_executor_scaling_evidence_rejects_an_empty_or_duplicated_point_set_without_writing_anything(
    ) {
        let base_dir = scratch_sidecar_dir("scaling-evidence-reject-shape");
        let existing = observation_with(
            EvidenceRecord {
                schema_version: EvidenceSchemaVersion::CURRENT,
                subject: EvidenceSubject::ReadExecutorScaling,
                kind: EvidenceKind::Latency(
                    latency_evidence_from_samples(vec![5_000]).expect("non-empty is valid"),
                ),
            },
            ObservationCoordinate::ScalingPoint {
                configured_concurrency: 7,
                offered_concurrency: 7,
            },
        );
        write_fragment(&base_dir, "p5", std::slice::from_ref(&existing)).expect("seeding succeeds");

        let empty =
            persist_read_executor_scaling_evidence(&base_dir, "p5", &complete_metadata(), &[]);
        assert!(matches!(empty, Err(ScalingEvidenceError::NoPoints)));

        let duplicated = vec![
            scaling_point(4, vec![1_000, 2_000, 3_000, 4_000], 10_000),
            scaling_point(4, vec![5_000, 6_000, 7_000, 8_000], 10_000),
        ];
        let duplicate = persist_read_executor_scaling_evidence(
            &base_dir,
            "p5",
            &complete_metadata(),
            &duplicated,
        );
        assert!(matches!(
            duplicate,
            Err(ScalingEvidenceError::DuplicateCoordinate {
                offered_concurrency: 4,
                ..
            })
        ));

        assert_eq!(
            read_bundle(&base_dir, "p5").expect("reading back succeeds"),
            vec![existing],
            "a refused curve must leave the pre-existing bundle byte-identical"
        );
        let _ = std::fs::remove_dir_all(&base_dir);
    }

    /// A point with no latency samples (no p99 possible) or a zero elapsed span (no meaningful rate) is
    /// REFUSED before any sidecar mutation.
    #[test]
    fn persist_read_executor_scaling_evidence_rejects_empty_samples_or_zero_elapsed_without_writing_anything(
    ) {
        let base_dir = scratch_sidecar_dir("scaling-evidence-reject-samples");

        let empty_samples = persist_read_executor_scaling_evidence(
            &base_dir,
            "p5",
            &complete_metadata(),
            &[scaling_point(2, Vec::new(), 10_000)],
        );
        assert!(matches!(
            empty_samples,
            Err(ScalingEvidenceError::EmptySamples {
                offered_concurrency: 2
            })
        ));

        let zero_elapsed = persist_read_executor_scaling_evidence(
            &base_dir,
            "p5",
            &complete_metadata(),
            &[scaling_point(2, vec![1_000, 2_000], 0)],
        );
        assert!(matches!(
            zero_elapsed,
            Err(ScalingEvidenceError::ZeroElapsed {
                offered_concurrency: 2
            })
        ));

        assert!(
            read_bundle(&base_dir, "p5")
                .map(|bundle| bundle.is_empty())
                .unwrap_or(true),
            "a refused curve must never create or mutate a sidecar bundle"
        );
        let _ = std::fs::remove_dir_all(&base_dir);
    }

    /// A point whose OVERRIDDEN per-point metadata would be invalid (here `offered_concurrency == 0`,
    /// which `ReproducibilityMetadata::validate` rejects as `ZeroConcurrency`) is refused BEFORE the
    /// subject is reset — round-1 review finding: validating only the BASE metadata let such a point pass
    /// the pre-checks, erase the previously persisted curve via `reset_subject`, and only then be rejected
    /// by `write_fragment`, destroying prior durable evidence on its way to failing.
    #[test]
    fn persist_read_executor_scaling_evidence_rejects_invalid_per_point_metadata_before_resetting()
    {
        let base_dir = scratch_sidecar_dir("scaling-evidence-reject-derived-metadata");

        let existing = observation_with(
            EvidenceRecord {
                schema_version: EvidenceSchemaVersion::CURRENT,
                subject: EvidenceSubject::ReadExecutorScaling,
                kind: EvidenceKind::Latency(
                    latency_evidence_from_samples(vec![4_242]).expect("non-empty is valid"),
                ),
            },
            ObservationCoordinate::ScalingPoint {
                configured_concurrency: 2,
                offered_concurrency: 1,
            },
        );
        write_fragment(&base_dir, "p5", std::slice::from_ref(&existing)).expect("seeding succeeds");

        // Non-empty samples and a non-zero span, so every shape pre-check passes — only the DERIVED
        // per-point metadata (`concurrency = 0`) is invalid.
        let result = persist_read_executor_scaling_evidence(
            &base_dir,
            "p5",
            &complete_metadata(),
            &[scaling_point(0, vec![1_000, 2_000], 10_000)],
        );
        assert!(
            matches!(
                result,
                Err(ScalingEvidenceError::PointMetadataValidation {
                    offered_concurrency: 0,
                    ..
                })
            ),
            "expected a per-point metadata rejection, got {result:?}"
        );

        assert_eq!(
            read_bundle(&base_dir, "p5").expect("reading back succeeds"),
            vec![existing],
            "the previously persisted curve must survive a refused run byte-identical"
        );
        let _ = std::fs::remove_dir_all(&base_dir);
    }

    /// Invalid metadata is REFUSED before any sidecar mutation.
    #[test]
    fn persist_read_executor_scaling_evidence_rejects_invalid_metadata_without_writing_anything() {
        let base_dir = scratch_sidecar_dir("scaling-evidence-reject-metadata");

        let mut invalid = complete_metadata();
        invalid.storage_medium = String::new();

        let result = persist_read_executor_scaling_evidence(
            &base_dir,
            "p5",
            &invalid,
            &curve_points_fixture(),
        );
        assert!(matches!(
            result,
            Err(ScalingEvidenceError::MetadataValidation(_))
        ));

        assert!(
            read_bundle(&base_dir, "p5")
                .map(|bundle| bundle.is_empty())
                .unwrap_or(true),
            "a refused curve must never create or mutate a sidecar bundle"
        );
        let _ = std::fs::remove_dir_all(&base_dir);
    }

    /// Proves 21c-S19's own single acceptance criterion: a serialized `Observation` round-trips losslessly
    /// and unambiguously identifies both its raw evidence and the exact protocol layer or scaling curve
    /// point that produced it — two `Observation`s with DIFFERENT coordinates (one `ProtocolLayer`, one
    /// `ScalingPoint`) but otherwise similar evidence round-trip to values equal to their own originals,
    /// while remaining genuinely distinct from EACH OTHER after the round trip.
    #[test]
    fn observation_round_trips_and_distinguishes_protocol_layer_from_scaling_point_coordinates() {
        let metadata = complete_metadata();
        // 21c-S3's construct-then-validate contract: a `ReproducibilityMetadata` is well-typed by
        // construction but not necessarily VALID until `.validate()` confirms it — every real embedding
        // site (`protocol_overhead()`'s own metadata) validates before use, so this proving test does too.
        assert_eq!(metadata.validate(), Ok(()));

        let protocol_layer_latency = latency_evidence_from_samples(vec![1, 2, 3])
            .expect("a non-empty sample vector satisfies checked_p99_nanos's requirement");
        let protocol_layer_evidence = EvidenceRecord {
            schema_version: EvidenceSchemaVersion::CURRENT,
            subject: EvidenceSubject::ProtocolOverhead,
            kind: EvidenceKind::Latency(protocol_layer_latency),
        };

        // Otherwise-similar (same kind and shape of evidence) but genuinely DIFFERENT evidence, tagged with
        // the subject that actually corresponds to a `ScalingPoint` coordinate — `EvidenceSubject::
        // ReadExecutorScaling`, not `ProtocolOverhead`. Pairing `ScalingPoint` with `ProtocolOverhead`-
        // tagged evidence would itself be the exact provenance conflation this story's own acceptance
        // criterion requires an `Observation` to rule out.
        let scaling_point_latency = latency_evidence_from_samples(vec![4, 5, 6])
            .expect("a non-empty sample vector satisfies checked_p99_nanos's requirement");
        let scaling_point_evidence = EvidenceRecord {
            schema_version: EvidenceSchemaVersion::CURRENT,
            subject: EvidenceSubject::ReadExecutorScaling,
            kind: EvidenceKind::Latency(scaling_point_latency),
        };

        let protocol_layer_observation = Observation {
            metadata: metadata.clone(),
            coordinate: ObservationCoordinate::ProtocolLayer("embedded".to_owned()),
            evidence: protocol_layer_evidence,
        };
        let scaling_point_observation = Observation {
            metadata,
            coordinate: ObservationCoordinate::ScalingPoint {
                configured_concurrency: 2,
                offered_concurrency: 4,
            },
            evidence: scaling_point_evidence,
        };

        // Round trip: each observation must decode back to a value equal to its own original.
        let protocol_layer_json = serde_json::to_string(&protocol_layer_observation)
            .expect("serialize the protocol-layer observation");
        let protocol_layer_round_tripped: Observation = serde_json::from_str(&protocol_layer_json)
            .expect("deserialize the protocol-layer observation");
        assert_eq!(protocol_layer_round_tripped, protocol_layer_observation);

        let scaling_point_json = serde_json::to_string(&scaling_point_observation)
            .expect("serialize the scaling-point observation");
        let scaling_point_round_tripped: Observation = serde_json::from_str(&scaling_point_json)
            .expect("deserialize the scaling-point observation");
        assert_eq!(scaling_point_round_tripped, scaling_point_observation);

        // Distinctness: the two round-tripped observations' coordinates must never be conflated with each
        // other, even though their metadata is identical and their evidence is otherwise similarly shaped.
        assert_ne!(
            protocol_layer_round_tripped.coordinate,
            scaling_point_round_tripped.coordinate
        );
    }

    use harness::hf1::{
        assert_index_seek_eligible, collect_hf1_samples, hf1_indexed_statement, run_hf1_query,
        HF1_SAMPLE_SIZE,
    };

    /// Proves 21c-S24's own structural eligibility guarantee: the literal-valued HF-1 statement genuinely
    /// plans through an `IndexSeekScan` once the dataset's index reaches `Online` (`build_dataset`'s own
    /// established wait) — never merely constructing the statement text and trusting its shape by
    /// inspection. A passing (non-panicking) call to `assert_index_seek_eligible` IS the proof; it has no
    /// `Result` return to inspect.
    #[test]
    fn hf1_indexed_statement_is_index_seek_eligible() {
        let fixture = Fixture::new();
        let dataset_profile = DatasetProfile {
            node_count: 32,
            edges_per_node: 4,
            seed: 0xD474_5E7C,
        };
        build_dataset(fixture.database(), &dataset_profile);

        // Key 0 is a REAL node in the just-built dataset (every profile always creates a node with key 0).
        assert_index_seek_eligible(fixture.service(), fixture.runtime(), 0);

        // The literal statement text itself inlines the key directly, never a bound parameter.
        assert_eq!(
            hf1_indexed_statement(0),
            "MATCH (n:BenchNode {key: 0}) RETURN n.key AS key"
        );

        fixture
            .teardown()
            .expect("the fixture's baseline is restored and its resources release cleanly");
    }

    /// Proves 21c-S24's own single acceptance criterion (sample-collection half): `collect_hf1_samples`
    /// returns exactly `HF1_SAMPLE_SIZE` raw samples. Since `collect_hf1_samples`/`run_hf1_query` already
    /// assert every execution's returned key matches the target before accepting its timing, a passing
    /// (non-panicking) call to `collect_hf1_samples` is itself proof every one of those samples came from a
    /// genuinely correct execution — this test additionally cross-checks `run_hf1_query` directly.
    #[test]
    fn collect_hf1_samples_returns_the_configured_sample_count_all_matching_the_expected_key() {
        let fixture = Fixture::new();
        let dataset_profile = DatasetProfile {
            node_count: 32,
            edges_per_node: 4,
            seed: 0xD474_5E7C,
        };
        build_dataset(fixture.database(), &dataset_profile);

        assert_eq!(run_hf1_query(fixture.database(), 0), 0);

        let samples_nanos = collect_hf1_samples(fixture.database(), 0);
        assert_eq!(samples_nanos.len(), HF1_SAMPLE_SIZE);

        fixture
            .teardown()
            .expect("the fixture's baseline is restored and its resources release cleanly");
    }

    use harness::witnesses::{persist_hard_floor_witness, HardFloorWitnessError};

    /// Proves 21c-S24's own single acceptance criterion (persistence half): persisting a synthetic HF-1
    /// sample vector yields exactly one observation, tagged `EvidenceSubject::Hf1IndexedPointLookup` /
    /// `ObservationCoordinate::HardFloorWitness`, carrying the supplied metadata and a p99 that matches a
    /// HAND-COMPUTED expectation for the synthetic samples (matching 21c-S22's own established
    /// hand-computed-expectation convention: reusing `latency_evidence_from_samples` for BOTH the input and
    /// the "expected" side would not independently verify anything).
    #[test]
    fn persist_hard_floor_witness_emits_a_metadata_bound_hf1_observation() {
        let base_dir = scratch_sidecar_dir("hf1-witness");
        let metadata = complete_metadata();
        assert_eq!(metadata.validate(), Ok(()));

        // 100 ascending samples `n * 1_000` for `n in 1..=100` have a nearest-rank p99 of EXACTLY `99_000`
        // (the 99th smallest) — hand-verified against `nearest_rank_p99`'s own documented
        // `ceil(0.99 * n)`-th-smallest definition, matching 21c-S22's own worked-example convention.
        let samples: Vec<u64> = (1..=100).map(|n: u64| n * 1_000).collect();
        let latency =
            latency_evidence_from_samples(samples.clone()).expect("100 samples is well-defined");

        persist_hard_floor_witness(
            &base_dir,
            "p5",
            &metadata,
            EvidenceSubject::Hf1IndexedPointLookup,
            EvidenceKind::Latency(latency),
        )
        .expect("persisting the HF-1 witness succeeds");

        let reloaded =
            read_bundle(&base_dir, "p5").expect("reloading the persisted bundle succeeds");
        assert_eq!(
            reloaded.len(),
            1,
            "exactly one HF-1 witness must be persisted"
        );
        let observation = &reloaded[0];
        assert_eq!(observation.metadata, metadata);
        assert_eq!(
            observation.coordinate,
            ObservationCoordinate::HardFloorWitness
        );
        assert_eq!(
            observation.evidence.subject,
            EvidenceSubject::Hf1IndexedPointLookup
        );
        match &observation.evidence.kind {
            EvidenceKind::Latency(latency) => {
                assert_eq!(latency.p99_nanos, 99_000);
                assert_eq!(latency.samples_nanos, samples);
            }
            other => panic!("expected Latency evidence, got {other:?}"),
        }

        let _ = std::fs::remove_dir_all(&base_dir);
    }

    /// Proves `persist_hard_floor_witness` rejects a CANONICAL-measurement subject
    /// (`ProtocolOverhead`/`ReadExecutorScaling` — never a hard floor) before writing anything, leaving a
    /// pre-existing valid bundle completely unchanged.
    #[test]
    fn persist_hard_floor_witness_rejects_a_canonical_measurement_subject_without_writing_anything()
    {
        let base_dir = scratch_sidecar_dir("hf1-witness-rejects-canonical-subject");

        // Seed an existing valid bundle first, so a rejected call's "leaves it untouched" claim is
        // genuinely exercised, not vacuously true over an empty bundle.
        let existing_latency = latency_evidence_from_samples(vec![1, 2, 3])
            .expect("a non-empty sample vector is valid");
        let existing_observation = observation_with(
            EvidenceRecord {
                schema_version: EvidenceSchemaVersion::CURRENT,
                subject: EvidenceSubject::Hf2OneHopExpansion,
                kind: EvidenceKind::Latency(existing_latency),
            },
            ObservationCoordinate::HardFloorWitness,
        );
        write_fragment(&base_dir, "p5", std::slice::from_ref(&existing_observation))
            .expect("seeding the pre-existing bundle succeeds");

        for subject in [
            EvidenceSubject::ProtocolOverhead,
            EvidenceSubject::ReadExecutorScaling,
        ] {
            let latency = latency_evidence_from_samples(vec![4, 5, 6])
                .expect("a non-empty sample vector is valid");
            let result = persist_hard_floor_witness(
                &base_dir,
                "p5",
                &complete_metadata(),
                subject,
                EvidenceKind::Latency(latency),
            );
            assert!(
                matches!(
                    result,
                    Err(HardFloorWitnessError::NotAHardFloorSubject { subject: got }) if got == subject
                ),
                "expected a NotAHardFloorSubject rejection for {subject:?}, got {result:?}"
            );
        }

        let reloaded =
            read_bundle(&base_dir, "p5").expect("reading after rejected calls still succeeds");
        assert_eq!(
            reloaded,
            vec![existing_observation],
            "a rejected call must never alter the pre-existing valid bundle"
        );

        let _ = std::fs::remove_dir_all(&base_dir);
    }

    /// Proves `persist_hard_floor_witness` rejects invalid metadata before writing anything, mirroring the
    /// subject-rejection test above.
    #[test]
    fn persist_hard_floor_witness_rejects_invalid_metadata_without_writing_anything() {
        let base_dir = scratch_sidecar_dir("hf1-witness-rejects-invalid-metadata");

        let existing_latency = latency_evidence_from_samples(vec![1, 2, 3])
            .expect("a non-empty sample vector is valid");
        let existing_observation = observation_with(
            EvidenceRecord {
                schema_version: EvidenceSchemaVersion::CURRENT,
                subject: EvidenceSubject::Hf1IndexedPointLookup,
                kind: EvidenceKind::Latency(existing_latency),
            },
            ObservationCoordinate::HardFloorWitness,
        );
        write_fragment(&base_dir, "p5", std::slice::from_ref(&existing_observation))
            .expect("seeding the pre-existing bundle succeeds");

        let invalid_metadata = ReproducibilityMetadata {
            storage_medium: String::new(),
            ..complete_metadata()
        };
        let latency = latency_evidence_from_samples(vec![4, 5, 6])
            .expect("a non-empty sample vector is valid");
        let result = persist_hard_floor_witness(
            &base_dir,
            "p5",
            &invalid_metadata,
            EvidenceSubject::Hf1IndexedPointLookup,
            EvidenceKind::Latency(latency),
        );
        assert!(
            matches!(
                result,
                Err(HardFloorWitnessError::MetadataValidation(
                    MetadataError::MissingStorageMedium
                ))
            ),
            "expected a MetadataValidation(MissingStorageMedium) rejection, got {result:?}"
        );

        let reloaded =
            read_bundle(&base_dir, "p5").expect("reading after a rejected call still succeeds");
        assert_eq!(
            reloaded,
            vec![existing_observation],
            "a rejected call must never alter the pre-existing valid bundle"
        );

        let _ = std::fs::remove_dir_all(&base_dir);
    }

    use harness::evidence::nearest_rank_p99;

    /// Proves 21c-S24's own single acceptance criterion END TO END, as ONE CONNECTED chain (round-1 review
    /// finding: the four tests above each cover one PIECE of the pipeline in isolation — index-seek
    /// eligibility, real sample collection, and persistence of SYNTHETIC hand-computed samples — but none of
    /// them, in a SINGLE test, both proves eligibility AND converts the ACTUAL `collect_hf1_samples` output
    /// through `latency_evidence_from_samples` and `persist_hard_floor_witness`, then reloads it — round-2
    /// review finding: the FIRST version of this test collected real samples but never called
    /// `assert_index_seek_eligible` against the SAME fixture/dataset, so a regression degrading the measured
    /// query to a `LabelScan` could still pass this test while the separate eligibility test failed or
    /// passed independently — the two facts were never connected); see
    /// `cap.a3.index_seek.inline_literal_equality`. This test now calls
    /// `assert_index_seek_eligible` against the SAME fixture/dataset BEFORE collecting the samples that get
    /// persisted, closing that gap. Genuine per-iteration wall-clock timings are not hand-predictable
    /// literals (unlike 21c-S22's own synthetic worked examples), so persistence is verified via ROUND-TRIP
    /// FIDELITY instead: the reloaded observation's raw samples are byte-for-byte the SAME real vector
    /// `collect_hf1_samples` produced, and its `p99_nanos` is independently recomputed from THAT SAME vector
    /// via `nearest_rank_p99` (the same formula `latency_evidence_from_samples`/`validate_evidence_record`
    /// themselves use) — never a stale or substituted value.
    #[test]
    fn persist_hard_floor_witness_round_trips_real_hf1_samples_end_to_end() {
        let fixture = Fixture::new();
        let dataset_profile = DatasetProfile {
            node_count: 32,
            edges_per_node: 4,
            seed: 0xD474_5E7C,
        };
        build_dataset(fixture.database(), &dataset_profile);

        // Structural eligibility, against the SAME fixture/dataset the real samples below are collected
        // from (round-2 review finding) — proves this test's own samples genuinely came from an
        // index-seek-accelerated execution, not merely that SOME fixture somewhere is eligible; see `cap.a3.index_seek.inline_literal_equality`.
        assert_index_seek_eligible(fixture.service(), fixture.runtime(), 0);

        // The REAL producer pipeline this story's own acceptance criterion describes: genuine hot embedded
        // executions, collected via this witness's own dedicated sampling loop — never a synthetic vector.
        let real_samples = collect_hf1_samples(fixture.database(), 0);
        assert_eq!(real_samples.len(), HF1_SAMPLE_SIZE);
        let expected_p99 = nearest_rank_p99(&real_samples);

        fixture
            .teardown()
            .expect("the fixture's baseline is restored and its resources release cleanly");

        let base_dir = scratch_sidecar_dir("hf1-witness-end-to-end");
        let metadata = complete_metadata();
        let latency = latency_evidence_from_samples(real_samples.clone())
            .expect("HF1_SAMPLE_SIZE (> 0) real samples is always non-empty");

        persist_hard_floor_witness(
            &base_dir,
            "p5",
            &metadata,
            EvidenceSubject::Hf1IndexedPointLookup,
            EvidenceKind::Latency(latency),
        )
        .expect("persisting the real HF-1 witness succeeds");

        let reloaded =
            read_bundle(&base_dir, "p5").expect("reloading the persisted bundle succeeds");
        assert_eq!(
            reloaded.len(),
            1,
            "exactly one HF-1 witness must be persisted"
        );
        let observation = &reloaded[0];
        assert_eq!(observation.metadata, metadata);
        assert_eq!(
            observation.coordinate,
            ObservationCoordinate::HardFloorWitness
        );
        assert_eq!(
            observation.evidence.subject,
            EvidenceSubject::Hf1IndexedPointLookup
        );
        match &observation.evidence.kind {
            EvidenceKind::Latency(latency) => {
                assert_eq!(
                    latency.samples_nanos, real_samples,
                    "the reloaded observation must carry the EXACT real samples this run collected"
                );
                assert_eq!(
                latency.p99_nanos, expected_p99,
                "the reloaded p99 must match nearest_rank_p99 recomputed from the SAME real samples"
            );
            }
            other => panic!("expected Latency evidence, got {other:?}"),
        }

        let _ = std::fs::remove_dir_all(&base_dir);
    }

    use harness::hf2::{
        collect_hf2_samples, hf2_one_hop_statement, run_hf2_query, HF2_SAMPLE_SIZE,
    };

    /// Proves 21c-S25's own degree/shape verification: `run_hf2_query` returns exactly the dataset's own
    /// configured out-degree, every row a single `Int` cell.
    #[test]
    fn hf2_one_hop_statement_verifies_degree_and_shape() {
        let fixture = Fixture::new();
        let dataset_profile = DatasetProfile {
            node_count: 32,
            edges_per_node: 4,
            seed: 0xD474_5E7C,
        };
        build_dataset(fixture.database(), &dataset_profile);

        let expected_degree = dataset_profile.edges_per_node as usize;
        let row_count = run_hf2_query(fixture.database(), 0, expected_degree);
        assert_eq!(row_count, expected_degree);

        // The literal statement text itself inlines the key directly, never a bound parameter.
        assert_eq!(
            hf2_one_hop_statement(0),
            "MATCH (n:BenchNode {key: 0})-[:BENCH_EDGE]->(m) RETURN m.key AS key"
        );

        fixture
            .teardown()
            .expect("the fixture's baseline is restored and its resources release cleanly");
    }

    /// Proves 21c-S25's own single acceptance criterion (sample-collection half): `collect_hf2_samples`
    /// returns exactly `HF2_SAMPLE_SIZE` raw samples, every one collected at the expected degree (since
    /// `collect_hf2_samples`/`run_hf2_query` already assert the row count before accepting each timing, a
    /// passing call is itself proof every sample came from a correct execution).
    #[test]
    fn collect_hf2_samples_returns_the_configured_sample_count_at_the_expected_degree() {
        let fixture = Fixture::new();
        let dataset_profile = DatasetProfile {
            node_count: 32,
            edges_per_node: 4,
            seed: 0xD474_5E7C,
        };
        build_dataset(fixture.database(), &dataset_profile);

        let expected_degree = dataset_profile.edges_per_node as usize;
        let samples_nanos = collect_hf2_samples(fixture.database(), 0, expected_degree);
        assert_eq!(samples_nanos.len(), HF2_SAMPLE_SIZE);

        fixture
            .teardown()
            .expect("the fixture's baseline is restored and its resources release cleanly");
    }

    /// Proves 21c-S25's own single acceptance criterion (persistence half): persisting a synthetic HF-2
    /// sample vector yields exactly one observation, tagged `EvidenceSubject::Hf2OneHopExpansion` /
    /// `ObservationCoordinate::HardFloorWitness`, carrying the supplied metadata and a p99 matching a
    /// HAND-COMPUTED expectation for the synthetic samples (matching 21c-S22/S24's own established
    /// worked-example convention). Reuses `persist_hard_floor_witness` completely UNMODIFIED (21c-S24).
    #[test]
    fn persist_hard_floor_witness_emits_a_metadata_bound_hf2_observation() {
        let base_dir = scratch_sidecar_dir("hf2-witness");
        let metadata = complete_metadata();
        assert_eq!(metadata.validate(), Ok(()));

        // 100 ascending samples `n * 1_000` for `n in 1..=100` have a nearest-rank p99 of EXACTLY `99_000`
        // (the 99th smallest) — matching 21c-S22/S24's own established worked-example convention.
        let samples: Vec<u64> = (1..=100).map(|n: u64| n * 1_000).collect();
        let latency =
            latency_evidence_from_samples(samples.clone()).expect("100 samples is well-defined");

        persist_hard_floor_witness(
            &base_dir,
            "p5",
            &metadata,
            EvidenceSubject::Hf2OneHopExpansion,
            EvidenceKind::Latency(latency),
        )
        .expect("persisting the HF-2 witness succeeds");

        let reloaded =
            read_bundle(&base_dir, "p5").expect("reloading the persisted bundle succeeds");
        assert_eq!(
            reloaded.len(),
            1,
            "exactly one HF-2 witness must be persisted"
        );
        let observation = &reloaded[0];
        assert_eq!(observation.metadata, metadata);
        assert_eq!(
            observation.coordinate,
            ObservationCoordinate::HardFloorWitness
        );
        assert_eq!(
            observation.evidence.subject,
            EvidenceSubject::Hf2OneHopExpansion
        );
        match &observation.evidence.kind {
            EvidenceKind::Latency(latency) => {
                assert_eq!(latency.p99_nanos, 99_000);
                assert_eq!(latency.samples_nanos, samples);
            }
            other => panic!("expected Latency evidence, got {other:?}"),
        }

        let _ = std::fs::remove_dir_all(&base_dir);
    }

    /// Proves 21c-S25's own single acceptance criterion END TO END, as ONE CONNECTED chain (matching
    /// 21c-S24's own round-2-corrected connected-chain discipline, applied from the start here): against
    /// ONE fixture/dataset, collects REAL samples via `collect_hf2_samples` (which itself verifies the
    /// returned degree on EVERY sample before accepting its timing), converts them via
    /// `latency_evidence_from_samples`, persists via `persist_hard_floor_witness`, reloads via
    /// `read_bundle`, and asserts the reloaded observation's raw samples are byte-for-byte the SAME real
    /// vector collected, and its `p99_nanos` is independently recomputed from THAT SAME vector via
    /// `nearest_rank_p99` — never a stale or substituted value.
    #[test]
    fn persist_hard_floor_witness_round_trips_real_hf2_samples_end_to_end() {
        let fixture = Fixture::new();
        let dataset_profile = DatasetProfile {
            node_count: 32,
            edges_per_node: 4,
            seed: 0xD474_5E7C,
        };
        build_dataset(fixture.database(), &dataset_profile);

        let expected_degree = dataset_profile.edges_per_node as usize;
        let real_samples = collect_hf2_samples(fixture.database(), 0, expected_degree);
        assert_eq!(real_samples.len(), HF2_SAMPLE_SIZE);
        let expected_p99 = nearest_rank_p99(&real_samples);

        fixture
            .teardown()
            .expect("the fixture's baseline is restored and its resources release cleanly");

        let base_dir = scratch_sidecar_dir("hf2-witness-end-to-end");
        let metadata = complete_metadata();
        let latency = latency_evidence_from_samples(real_samples.clone())
            .expect("HF2_SAMPLE_SIZE (> 0) real samples is always non-empty");

        persist_hard_floor_witness(
            &base_dir,
            "p5",
            &metadata,
            EvidenceSubject::Hf2OneHopExpansion,
            EvidenceKind::Latency(latency),
        )
        .expect("persisting the real HF-2 witness succeeds");

        let reloaded =
            read_bundle(&base_dir, "p5").expect("reloading the persisted bundle succeeds");
        assert_eq!(
            reloaded.len(),
            1,
            "exactly one HF-2 witness must be persisted"
        );
        let observation = &reloaded[0];
        assert_eq!(observation.metadata, metadata);
        assert_eq!(
            observation.coordinate,
            ObservationCoordinate::HardFloorWitness
        );
        assert_eq!(
            observation.evidence.subject,
            EvidenceSubject::Hf2OneHopExpansion
        );
        match &observation.evidence.kind {
            EvidenceKind::Latency(latency) => {
                assert_eq!(
                    latency.samples_nanos, real_samples,
                    "the reloaded observation must carry the EXACT real samples this run collected"
                );
                assert_eq!(
                latency.p99_nanos, expected_p99,
                "the reloaded p99 must match nearest_rank_p99 recomputed from the SAME real samples"
            );
            }
            other => panic!("expected Latency evidence, got {other:?}"),
        }

        let _ = std::fs::remove_dir_all(&base_dir);
    }

    use harness::hf3::{
        hf3_workload_shape, run_hf3_ingest_batches, seed_hf3_nodes, HF3_DEDICATED_HOST_BATCH_COUNT,
        HF3_DEDICATED_HOST_BATCH_SIZE, HF3_SMOKE_BATCH_COUNT, HF3_SMOKE_BATCH_SIZE,
    };

    /// Proves 21c-S26's own smoke-vs-dedicated-host workload-shape selection (round-1 review finding): a
    /// non-dedicated-host run gets the small, fast smoke shape; a genuine dedicated-host run gets the much
    /// larger shape matching `spec/perf-contract.md`'s own P1 stress note methodology — never the reverse,
    /// and never conflated.
    #[test]
    fn hf3_workload_shape_selects_smoke_or_dedicated_host_correctly() {
        let smoke = hf3_workload_shape(false);
        assert_eq!(smoke.batch_size, HF3_SMOKE_BATCH_SIZE);
        assert_eq!(smoke.batch_count, HF3_SMOKE_BATCH_COUNT);

        let dedicated_host = hf3_workload_shape(true);
        assert_eq!(dedicated_host.batch_size, HF3_DEDICATED_HOST_BATCH_SIZE);
        assert_eq!(dedicated_host.batch_count, HF3_DEDICATED_HOST_BATCH_COUNT);

        assert!(
            dedicated_host.batch_size * dedicated_host.batch_count
                > smoke.batch_size * smoke.batch_count
        );
    }

    /// RAII guard removing a scratch sidecar directory — used by this story's own new sidecar tests
    /// (round-1 review finding: a `let _ = remove_dir_all(...)` only at a test's own END leaks the directory
    /// if an earlier assertion panics first). Matches this repository's own established `TempPath`-per-test-
    /// file convention (e.g. `crates/grax-server/tests/phase5_service.rs`'s own local `TempPath` struct) —
    /// scoped to this story's own new tests, not a retroactive rewrite of every earlier test in this file.
    /// Mirrors `Fixture::teardown`'s own established two-part pattern (round-2 review finding: a bare
    /// `Drop` alone silently swallows a cleanup failure even on the SUCCESSFUL test path):
    /// [`ScratchDirGuard::finish`] is the EXPLICIT, failure-REPORTING normal-path cleanup a passing test
    /// calls as its own last statement; `Drop` remains a silent BEST-EFFORT fallback solely for an early
    /// return or panic, where the directory's own removal failure is not the interesting signal.
    struct ScratchDirGuard(std::path::PathBuf);

    impl ScratchDirGuard {
        /// Explicit, failure-reporting removal for the NORMAL (non-panicking) test-completion path — call
        /// this as a test's own last statement. Consumes `self`, so `Drop` still runs immediately afterward
        /// on the now-already-removed directory — a harmless, silently-ignored `NotFound`, matching
        /// `Fixture::teardown`'s own established "the RAII guard remains only as an unconditional fallback"
        /// discipline exactly.
        fn finish(self) {
            std::fs::remove_dir_all(&self.0).expect(
                "removing the scratch sidecar directory on the successful test path succeeds",
            );
        }
    }

    impl Drop for ScratchDirGuard {
        fn drop(&mut self) {
            // Best-effort fallback ONLY for an early return or panic — `finish()` above is the explicit,
            // failure-reporting path for a normal test completion. Silently ignored here because this
            // only ever runs during an already-failing/unwinding test, where a removal failure is not the
            // interesting signal, exactly matching the fixture authority's fallback rationale.
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    /// Proves 21c-S26's own single acceptance criterion (ingest-loop half): `run_hf3_ingest_batches` commits
    /// EXACTLY `HF3_SMOKE_BATCH_SIZE * HF3_SMOKE_BATCH_COUNT` edges, independently confirmed against BOTH the
    /// storage layer's own maintained `edge_count()` accessor AND its own durable `commit_seq()` delta
    /// (round-1 review finding: a final edge-count check alone cannot distinguish `HF3_SMOKE_BATCH_COUNT`
    /// separate transactions from one single combined transaction — this test independently re-reads
    /// `commit_seq()` itself, rather than merely trusting `result.commits_performed`).
    #[test]
    fn run_hf3_ingest_batches_commits_exactly_the_configured_edge_count() {
        let fixture = Fixture::new();
        let (node_ids, rel) = seed_hf3_nodes(fixture.database());

        let expected_edges = (HF3_SMOKE_BATCH_SIZE * HF3_SMOKE_BATCH_COUNT) as u64;
        let commit_seq_before = fixture
            .database()
            .storage()
            .commit_seq()
            .expect("reading commit_seq before the run succeeds");

        let result = run_hf3_ingest_batches(
            fixture.database(),
            &node_ids,
            rel,
            HF3_SMOKE_BATCH_SIZE,
            HF3_SMOKE_BATCH_COUNT,
        );
        assert_eq!(result.edges_committed, expected_edges);
        assert_eq!(result.commits_performed, HF3_SMOKE_BATCH_COUNT as u64);

        let commit_seq_after = fixture
            .database()
            .storage()
            .commit_seq()
            .expect("reading commit_seq after the run succeeds");
        assert_eq!(
        commit_seq_after - commit_seq_before,
        HF3_SMOKE_BATCH_COUNT as u64,
        "an independently re-read commit_seq delta must match HF3_SMOKE_BATCH_COUNT exactly — proving \
         genuinely separate transactions, not one collapsed commit"
    );

        let observed_edge_count = fixture
            .database()
            .storage()
            .edge_count()
            .expect("reading the real committed edge count succeeds");
        assert_eq!(
        observed_edge_count, expected_edges,
        "storage's own independently maintained edge_count() must match the loop's own claimed total"
    );

        fixture
            .teardown()
            .expect("the fixture's baseline is restored and its resources release cleanly");
    }

    /// Proves 21c-S26's own single acceptance criterion (persistence half): persisting a synthetic HF-3
    /// throughput observation yields exactly one observation, tagged `EvidenceSubject::
    /// Hf3BatchedIngestThroughput` / `ObservationCoordinate::HardFloorWitness`, carrying the supplied
    /// metadata. Reuses `persist_hard_floor_witness` completely UNMODIFIED (21c-S24).
    #[test]
    fn persist_hard_floor_witness_emits_a_metadata_bound_hf3_observation() {
        let base_dir = scratch_sidecar_dir("hf3-witness");
        let cleanup = ScratchDirGuard(base_dir.clone());
        let metadata = complete_metadata();
        assert_eq!(metadata.validate(), Ok(()));

        let throughput = ThroughputEvidence {
            items_completed: 2_500,
            elapsed_nanos: 50_000_000,
            unit: "edges".to_owned(),
        };

        persist_hard_floor_witness(
            &base_dir,
            "p5",
            &metadata,
            EvidenceSubject::Hf3BatchedIngestThroughput,
            EvidenceKind::Throughput(throughput.clone()),
        )
        .expect("persisting the HF-3 witness succeeds");

        let reloaded =
            read_bundle(&base_dir, "p5").expect("reloading the persisted bundle succeeds");
        assert_eq!(
            reloaded.len(),
            1,
            "exactly one HF-3 witness must be persisted"
        );
        let observation = &reloaded[0];
        assert_eq!(observation.metadata, metadata);
        assert_eq!(
            observation.coordinate,
            ObservationCoordinate::HardFloorWitness
        );
        assert_eq!(
            observation.evidence.subject,
            EvidenceSubject::Hf3BatchedIngestThroughput
        );
        match &observation.evidence.kind {
            EvidenceKind::Throughput(observed) => {
                assert_eq!(*observed, throughput);
            }
            other => panic!("expected Throughput evidence, got {other:?}"),
        }
        cleanup.finish();
    }

    /// Proves 21c-S26's own single acceptance criterion END TO END, as ONE CONNECTED chain: against ONE
    /// fixture, seeds nodes, runs the REAL batched ingest (independently verified against BOTH storage's own
    /// `edge_count()` AND its own `commit_seq()` delta — round-1 review finding), persists its genuine
    /// `ThroughputEvidence`, reloads, and asserts the reloaded observation's `items_completed`/`unit` match
    /// the ACTUAL exercised run and the metadata's own `batch_size` field equals the ACTUAL configured
    /// `HF3_SMOKE_BATCH_SIZE` — closing the "recorded batch size matches the exercised loop" requirement.
    #[test]
    fn persist_hard_floor_witness_round_trips_a_real_hf3_ingest_run_end_to_end() {
        let fixture = Fixture::new();
        let (node_ids, rel) = seed_hf3_nodes(fixture.database());

        let commit_seq_before = fixture
            .database()
            .storage()
            .commit_seq()
            .expect("reading commit_seq before the run succeeds");
        let result = run_hf3_ingest_batches(
            fixture.database(),
            &node_ids,
            rel,
            HF3_SMOKE_BATCH_SIZE,
            HF3_SMOKE_BATCH_COUNT,
        );
        let commit_seq_after = fixture
            .database()
            .storage()
            .commit_seq()
            .expect("reading commit_seq after the run succeeds");
        assert_eq!(
            commit_seq_after - commit_seq_before,
            HF3_SMOKE_BATCH_COUNT as u64,
            "an independently re-read commit_seq delta must match HF3_SMOKE_BATCH_COUNT exactly"
        );
        let observed_edge_count = fixture
            .database()
            .storage()
            .edge_count()
            .expect("reading the real committed edge count succeeds");
        assert_eq!(observed_edge_count, result.edges_committed);

        fixture
            .teardown()
            .expect("the fixture's baseline is restored and its resources release cleanly");

        let base_dir = scratch_sidecar_dir("hf3-witness-end-to-end");
        let cleanup = ScratchDirGuard(base_dir.clone());
        let metadata = ReproducibilityMetadata {
            batch_size: HF3_SMOKE_BATCH_SIZE,
            ..complete_metadata()
        };

        persist_hard_floor_witness(
            &base_dir,
            "p5",
            &metadata,
            EvidenceSubject::Hf3BatchedIngestThroughput,
            EvidenceKind::Throughput(ThroughputEvidence {
                items_completed: result.edges_committed,
                elapsed_nanos: result.elapsed_nanos,
                unit: "edges".to_owned(),
            }),
        )
        .expect("persisting the real HF-3 witness succeeds");

        let reloaded =
            read_bundle(&base_dir, "p5").expect("reloading the persisted bundle succeeds");
        assert_eq!(
            reloaded.len(),
            1,
            "exactly one HF-3 witness must be persisted"
        );
        let observation = &reloaded[0];
        assert_eq!(
            observation.metadata.batch_size, HF3_SMOKE_BATCH_SIZE,
            "the reloaded metadata's batch_size must reflect the ACTUAL exercised loop"
        );
        assert_eq!(
            observation.coordinate,
            ObservationCoordinate::HardFloorWitness
        );
        assert_eq!(
            observation.evidence.subject,
            EvidenceSubject::Hf3BatchedIngestThroughput
        );
        match &observation.evidence.kind {
            EvidenceKind::Throughput(observed) => {
                assert_eq!(
                observed.items_completed, result.edges_committed,
                "the reloaded items_completed must match the REAL exercised run's own committed edges"
            );
                assert_eq!(observed.elapsed_nanos, result.elapsed_nanos);
                assert_eq!(observed.unit, "edges");
            }
            other => panic!("expected Throughput evidence, got {other:?}"),
        }
        cleanup.finish();
    }

    use harness::hf4::{collect_hf4_samples, run_hf4_commit, seed_hf4_endpoints, HF4_SAMPLE_SIZE};
    use harness::hf5::{
        observe_hf5_engine_memory_peak, persist_hf5_witness, HF5_OFFERED_CONCURRENCY,
    };

    /// Proves 21c-S27's own single-commit correctness: `run_hf4_commit` genuinely commits ONE new edge per
    /// call, independently confirmed against storage's own maintained `edge_count()` accessor (matching
    /// 21c-S26's own established discipline).
    #[test]
    fn run_hf4_commit_creates_exactly_one_new_edge() {
        let fixture = Fixture::new();
        let endpoints = seed_hf4_endpoints(fixture.database());

        let edge_count_before = fixture
            .database()
            .storage()
            .edge_count()
            .expect("reading the edge count before the call succeeds");
        run_hf4_commit(fixture.database(), &endpoints);
        let edge_count_after = fixture
            .database()
            .storage()
            .edge_count()
            .expect("reading the edge count after the call succeeds");
        assert_eq!(
            edge_count_after - edge_count_before,
            1,
            "run_hf4_commit must commit exactly one new edge"
        );

        fixture
            .teardown()
            .expect("the fixture's baseline is restored and its resources release cleanly");
    }

    /// Proves 21c-S27's own single acceptance criterion (sample-collection half): `collect_hf4_samples`
    /// returns exactly `HF4_SAMPLE_SIZE` raw samples, each a genuinely INDEPENDENT commit — independently
    /// confirmed via the storage layer's own durable `commit_seq()` delta (matching 21c-S26's own
    /// established "verify independent commits via commit_seq" discipline, applied proactively here): the
    /// delta across the WHOLE call must equal `HF4_SAMPLE_SIZE + 1` (the timed loop's own `HF4_SAMPLE_SIZE`
    /// commits plus the one untimed warm-up commit), never one transaction whose duration is merely
    /// recorded `HF4_SAMPLE_SIZE` times.
    #[test]
    fn collect_hf4_samples_returns_the_configured_sample_count_as_independent_commits() {
        let fixture = Fixture::new();
        let endpoints = seed_hf4_endpoints(fixture.database());

        let commit_seq_before = fixture
            .database()
            .storage()
            .commit_seq()
            .expect("reading commit_seq before the run succeeds");
        let samples_nanos = collect_hf4_samples(fixture.database(), &endpoints);
        let commit_seq_after = fixture
            .database()
            .storage()
            .commit_seq()
            .expect("reading commit_seq after the run succeeds");

        assert_eq!(samples_nanos.len(), HF4_SAMPLE_SIZE);
        assert_eq!(
        commit_seq_after - commit_seq_before,
        HF4_SAMPLE_SIZE as u64 + 1,
        "expected HF4_SAMPLE_SIZE timed commits plus one untimed warm-up commit, got a different \
         commit_seq delta — a regression collapsing samples into fewer transactions must not be \
         silently accepted"
    );

        fixture
            .teardown()
            .expect("the fixture's baseline is restored and its resources release cleanly");
    }

    use harness::metadata::{current_commit_id, UNKNOWN_COMMIT_PLACEHOLDER};
    use harness::provenance::{
        qualify, ProvenanceError, RunProvenance, UNSPECIFIED_STORAGE_MEDIUM_PLACEHOLDER,
    };

    use harness::witnesses::{
        assert_evidence_run_is_complete, check_evidence_run_is_complete, EvidenceRunError,
        REQUIRED_EVIDENCE_SUBJECTS,
    };

    /// Builds a minimal valid observation for `subject`, with a distinguishing coordinate.
    fn observation_for(subject: EvidenceSubject, coordinate: ObservationCoordinate) -> Observation {
        observation_with(
            EvidenceRecord {
                schema_version: EvidenceSchemaVersion::CURRENT,
                subject,
                kind: EvidenceKind::Latency(
                    latency_evidence_from_samples(vec![1_000]).expect("non-empty is valid"),
                ),
            },
            coordinate,
        )
    }

    /// A bundle covering every required subject exactly once, which every case below perturbs.
    fn complete_run_bundle() -> Vec<Observation> {
        REQUIRED_EVIDENCE_SUBJECTS
            .iter()
            .map(|&subject| observation_for(subject, ObservationCoordinate::HardFloorWitness))
            .collect()
    }

    /// 21c-S32: a complete run is accepted, a hard-floor subject with a second witness is rejected (by the
    /// bundle validation that already owns that rule), and a CANONICAL subject carrying many observations
    /// is accepted — `ReadExecutorScaling` emits a pair per curve point and `ProtocolOverhead` one per
    /// protocol layer, so any fixed count would be wrong for both.
    #[test]
    fn hard_floor_subjects_are_limited_to_one_observation_each() {
        assert_eq!(
            check_evidence_run_is_complete(&complete_run_bundle()),
            Ok(())
        );
        // The panicking wrapper the benchmark binary itself uses must accept a complete run too — it is the
        // form that actually guards a real invocation, so it needs coverage in this compilation as well.
        assert_evidence_run_is_complete(&complete_run_bundle());

        let mut duplicated = complete_run_bundle();
        duplicated.push(observation_for(
            EvidenceSubject::Hf1IndexedPointLookup,
            ObservationCoordinate::HardFloorWitness,
        ));
        // Reported as an INVALID RECORD, not a bespoke variant: `validate_evidence_bundle` already owns
        // this rule, and 21c-S32 deliberately does not reimplement it — two copies of one invariant is two
        // places for it to drift.
        assert!(matches!(
            check_evidence_run_is_complete(&duplicated),
            Err(EvidenceRunError::InvalidRecord(
                EvidenceValidationError::DuplicateSubject {
                    subject: EvidenceSubject::Hf1IndexedPointLookup
                }
            ))
        ));

        // A canonical subject carrying MANY observations is accepted — the real curve and layer producers
        // both legitimately emit several.
        let mut many_canonical = complete_run_bundle();
        for offered in [1_usize, 2, 4] {
            many_canonical.push(observation_for(
                EvidenceSubject::ReadExecutorScaling,
                ObservationCoordinate::ScalingPoint {
                    configured_concurrency: 2,
                    offered_concurrency: offered,
                },
            ));
        }
        many_canonical.push(observation_for(
            EvidenceSubject::ProtocolOverhead,
            ObservationCoordinate::ProtocolLayer("json".to_owned()),
        ));
        assert_eq!(check_evidence_run_is_complete(&many_canonical), Ok(()));
    }

    /// 21c-S32's own acceptance criterion, negative half: a run missing ANY required subject is rejected,
    /// so an incomplete invocation can never pass for a complete one.
    #[test]
    fn missing_subject_coverage_is_rejected() {
        for &absent in REQUIRED_EVIDENCE_SUBJECTS.iter() {
            let bundle: Vec<Observation> = complete_run_bundle()
                .into_iter()
                .filter(|observation| observation.evidence.subject != absent)
                .collect();
            assert_eq!(
                check_evidence_run_is_complete(&bundle),
                Err(EvidenceRunError::MissingSubject(absent)),
                "a run missing {absent:?} must be rejected"
            );
        }
    }

    /// 21c-S32: the run artifact is a property of the RUN, so every call within one process yields the
    /// SAME location and baseline. Before this, each producer called `for_mode` itself and a
    /// non-dedicated-host run minted a fresh timestamp-unique directory per call, scattering one run's
    /// evidence across eight bundles.
    #[test]
    fn run_artifact_for_current_run_is_stable_across_calls() {
        let first = harness::run_artifact::RunArtifact::for_current_run();
        let second = harness::run_artifact::RunArtifact::for_current_run();
        assert_eq!(first.base_dir(), second.base_dir());
        assert_eq!(first.baseline(), second.baseline());
        assert_eq!(first.is_p5_dedicated_host(), second.is_p5_dedicated_host());
    }

    /// 21c-S32: the orchestrator must register NO Criterion measurement and evaluate NO threshold. A source
    /// scan is what keeps that true as the function evolves — the acceptance criterion forbids a third
    /// timed group and any pass/fail disposition (every disposition belongs to 21e).
    #[test]
    fn the_orchestrator_registers_no_criterion_measurement_and_evaluates_no_threshold() {
        let bench_root = std::fs::read_to_string(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/benches/phase5_protocol.rs"
        ))
        .expect("the bench crate root is readable");

        let body = bench_root
            .split("fn developer_scale_evidence_orchestration(")
            .nth(1)
            .expect("the orchestrator exists")
            .split("\n}\n")
            .next()
            .expect("the orchestrator is terminated by its closing brace");

        assert!(
            !body.contains("benchmark_group") && !body.contains("bench_function"),
            "the orchestrator must register no Criterion measurement, but its body does:\n{body}"
        );
        for disposition in [
            "threshold",
            "budget",
            "regress",
            "pass_fail",
            "assert_faster",
        ] {
            assert!(
            !body.contains(disposition),
            "the orchestrator must evaluate no pass/fail disposition (21e owns those), but its body \
             mentions {disposition:?}"
        );
        }
    }

    /// 21c-S35: a genuine `p5` dedicated-host run REFUSES an unusable `storage_medium` — absent, blank, or
    /// the reserved placeholder itself. The placeholder case is the subtle one: an operator explicitly
    /// exporting that string must not thereby launder it into an authoritative claim, which a plain
    /// emptiness check would allow.
    #[test]
    fn qualify_refuses_an_unusable_storage_medium_on_a_dedicated_host_run() {
        for unusable in [
            None,
            Some(""),
            Some("   "),
            Some(UNSPECIFIED_STORAGE_MEDIUM_PLACEHOLDER),
            Some("  unspecified-dev-filesystem  "),
        ] {
            assert_eq!(
                qualify(unusable, "abc123", true),
                Err(ProvenanceError::MissingStorageMedium),
                "a p5 run must refuse the storage medium {unusable:?}"
            );
        }
    }

    /// 21c-S35's own reason for existing: a genuine `p5` run REFUSES an unresolved `commit_id`. No
    /// per-witness guard ever covered this — `current_commit_id` silently falls back to
    /// [`UNKNOWN_COMMIT_PLACEHOLDER`] when `git rev-parse HEAD` fails, and every witness fed that straight
    /// into an authoritative record, publishing evidence traceable to no revision.
    #[test]
    fn qualify_refuses_an_unresolved_commit_id_on_a_dedicated_host_run() {
        for unusable in ["", "   ", UNKNOWN_COMMIT_PLACEHOLDER] {
            assert_eq!(
                qualify(Some("nvme-ssd"), unusable, true),
                Err(ProvenanceError::UnresolvedCommitId),
                "a p5 run must refuse the commit id {unusable:?}"
            );
        }

        // BOTH facts are validated before either is returned, so a run missing both is refused outright
        // rather than half-accepted.
        assert!(qualify(None, UNKNOWN_COMMIT_PLACEHOLDER, true).is_err());
    }

    /// An ordinary developer smoke run publishes only to an ephemeral location, so it is never refused —
    /// it receives the reserved placeholders for whichever facts it could not supply.
    #[test]
    fn qualify_supplies_reserved_placeholders_for_a_smoke_run() {
        assert_eq!(
            qualify(None, UNKNOWN_COMMIT_PLACEHOLDER, false),
            Ok(RunProvenance {
                storage_medium: UNSPECIFIED_STORAGE_MEDIUM_PLACEHOLDER.to_owned(),
                commit_id: UNKNOWN_COMMIT_PLACEHOLDER.to_owned(),
                dedicated_host_acknowledged: false,
            })
        );
    }

    /// Usable values are accepted and trimmed, on both run kinds. `dedicated_host_acknowledged` is a
    /// faithful passthrough of the `is_p5_dedicated_host` argument (22f-s1) — the one fact that DOES
    /// differ between the two calls below, unlike `storage_medium`/`commit_id`, which qualify
    /// identically either way.
    #[test]
    fn qualify_accepts_and_trims_usable_values() {
        assert_eq!(
            qualify(Some("  nvme-ssd  "), "  abc123  ", true),
            Ok(RunProvenance {
                storage_medium: "nvme-ssd".to_owned(),
                commit_id: "abc123".to_owned(),
                dedicated_host_acknowledged: true,
            })
        );
        assert_eq!(
            qualify(Some("nvme-ssd"), "abc123", false),
            Ok(RunProvenance {
                storage_medium: "nvme-ssd".to_owned(),
                commit_id: "abc123".to_owned(),
                dedicated_host_acknowledged: false,
            })
        );
    }

    /// The string `current_commit_id` PRODUCES and the string `qualify` REFUSES must be the same by
    /// construction (21c-S35). As two separate literals, changing one would silently disable the guard —
    /// so the fallback is a named constant, and this asserts the gate actually rejects that exact value.
    #[test]
    fn current_commit_id_falls_back_to_the_placeholder_the_gate_refuses() {
        assert_eq!(UNKNOWN_COMMIT_PLACEHOLDER, "unknown-commit");
        assert_eq!(
            qualify(Some("nvme-ssd"), UNKNOWN_COMMIT_PLACEHOLDER, true),
            Err(ProvenanceError::UnresolvedCommitId)
        );
        // Deliberately NOT asserting that `current_commit_id()` resolves to a real revision here (round-1
        // review finding): `current_commit_id`'s own documented contract explicitly supports git being
        // unavailable or the source not being in a work tree, and a smoke run is expressly allowed the
        // placeholder — so such an assertion would fail a supported configuration (a source archive, or a
        // machine without git) for no benefit to this test's actual subject, which is that the produced
        // and refused strings are the same one.
        assert!(!current_commit_id().trim().is_empty());
    }

    /// The real-I/O shell over [`qualify`], exercised on a DEVELOPER-SMOKE artifact so it is deterministic
    /// regardless of whether the ambient environment happens to export `GRAX_BENCH_STORAGE_MEDIUM`: a smoke
    /// run is never refused, so this asserts the shell wires the environment and git through to a complete
    /// record rather than asserting a particular medium.
    ///
    /// `RunArtifact::for_mode` is pure path computation and creates nothing, so this touches no filesystem.
    #[test]
    fn resolve_current_produces_a_complete_record_for_a_smoke_run() {
        let artifact = harness::run_artifact::RunArtifact::for_mode(&RunMode::DeveloperSmoke);
        assert!(!artifact.is_p5_dedicated_host());

        let provenance = harness::provenance::resolve_current(&artifact);
        // Non-blank is the whole contract for a smoke run: it may legitimately receive EITHER a real value
        // or the reserved placeholder for either fact, since `current_commit_id` explicitly supports git
        // being unavailable and a smoke run is expressly allowed the placeholders (round-1 review finding).
        assert!(!provenance.storage_medium.trim().is_empty());
        assert!(!provenance.commit_id.trim().is_empty());
        // `dedicated_host_acknowledged` is a faithful passthrough of `RunArtifact::is_p5_dedicated_host`
        // (22f-s1) — not an independent, potentially-drifting computation. `qualify_accepts_and_trims_
        // usable_values` above already proves the `true` side of this passthrough directly against the
        // pure `qualify` function; mutating process-global environment variables here to exercise the
        // `resolve_current` shell's dedicated-host path would be unsafe under this file's own parallel
        // test execution (this module's own established discipline, per `qualify`'s own module doc).
        assert!(!provenance.dedicated_host_acknowledged);
    }

    /// Structural guard (21c-S35): every metadata-producing site in the bench crate root must obtain its
    /// provenance from the shared gate, and the consolidated per-witness guards must not come back.
    ///
    /// Eight near-identical `storage_medium` guards existed, each with its own placeholder constant, while
    /// `commit_id` had none; a ninth per-witness guard would have made sixteen. The number of guards must
    /// not grow with the number of witnesses, and a NEW witness must not be able to forget one — a property
    /// only a source scan can police, mirroring this repository's own established source-scan gate
    /// convention.
    ///
    /// **This is a source scan, not a type-level guarantee, and the difference is deliberate** (round-1
    /// review finding). Making `ReproducibilityMetadata` structurally require a `RunProvenance` would be
    /// stronger, but that struct is `Serialize`/`Deserialize` with `deny_unknown_fields` and IS the
    /// persisted evidence schema, so nesting the two fields would change a durable on-disk format for an
    /// internal harness invariant; and privatising them would break the legitimate `validate()` negative
    /// tests that construct deliberately-invalid records. The scan below is therefore written to defeat
    /// both concrete ways the guarantee could regress: a producer that stops calling the gate, and a
    /// producer that supplies the fields directly.
    #[test]
    fn every_bench_root_metadata_producer_resolves_provenance_through_the_shared_gate() {
        let bench_root = std::fs::read_to_string(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/benches/phase5_protocol.rs"
        ))
        .expect("the bench crate root is readable");

        // (1) No per-witness guard, placeholder constant, or hard-coded placeholder string may return.
        assert!(
        !bench_root.contains("UNSPECIFIED_STORAGE_MEDIUM_PLACEHOLDER"),
        "the bench root must not declare or use a per-witness storage-medium placeholder constant; \
         the single definition lives in harness::provenance"
    );
        assert!(
            !bench_root.contains(UNSPECIFIED_STORAGE_MEDIUM_PLACEHOLDER),
            "the bench root must not hard-code the reserved placeholder string; it comes from \
         harness::provenance"
        );
        assert!(
            !bench_root.contains("fn hf1_storage_medium")
                && !bench_root.contains("storage_medium(&run_artifact)"),
            "the bench root must not define or call a per-witness storage-medium guard"
        );

        // (2) Inspect each `ReproducibilityMetadata` construction STRUCTURALLY, requiring both provenance
        // fields to appear in the exact gate-derived form inside that construction's own body.
        //
        // A line-prefix scan for `storage_medium:` / `commit_id:` is NOT sufficient (round-2 review
        // finding): Rust's field shorthand is invisible to it, so
        // `let storage_medium = "nvme-ssd".to_owned(); ... ReproducibilityMetadata { .., storage_medium }`
        // would supply the field directly and still pass. Requiring the gate-derived form to be PRESENT in
        // each body rejects shorthand and any other direct supply, because the required text is then simply
        // absent.
        let bodies: Vec<&str> = bench_root
            .split("ReproducibilityMetadata {")
            .skip(1)
            .map(|block| {
                block
                    .split("\n    };")
                    .next()
                    .expect("a metadata construction is terminated by its closing brace")
            })
            .collect();
        assert!(
            !bodies.is_empty(),
            "the scan is only meaningful if it actually found the metadata producers"
        );
        for body in &bodies {
            assert!(
            body.contains("storage_medium: provenance.storage_medium"),
            "every ReproducibilityMetadata construction in the bench root must take storage_medium \
             from the shared gate; found a construction that does not:\n{body}"
        );
            assert!(
            body.contains("commit_id: provenance.commit_id"),
            "every ReproducibilityMetadata construction in the bench root must take commit_id from \
             the shared gate; found a construction that does not:\n{body}"
        );
        }

        // (3) Every metadata producer must have its OWN gate call. Equal counts is what stops a producer
        // from quietly dropping its `resolve_current` while another producer's call keeps a naive
        // "contains at least one" check green.
        let producers = bodies.len();
        // Matched on the CALL, not on how its argument happens to be spelled: 21c-S32 made the run artifact
        // a shared `&'static RunArtifact`, so the argument lost its `&` and an argument-sensitive pattern
        // would have silently stopped counting real gate calls.
        let gate_calls = bench_root
            .matches("harness::provenance::resolve_current(")
            .count();
        assert_eq!(
        producers, gate_calls,
        "every ReproducibilityMetadata producer in the bench root must resolve its own provenance \
         through the shared gate ({producers} producers, {gate_calls} gate calls)"
    );
    }

    /// Proves 21c-S28's own acceptance criterion, observation half: the HF-5 producer reports a GENUINELY
    /// OBSERVED engine-owned peak, taken from an audited real workload, paired with that same database's
    /// own configured ceiling — and the peak never exceeds the ceiling it was observed against.
    ///
    /// The peak is engine-owned (`governor().in_use()`, which IS `ExecutionService::reserved_bytes()`),
    /// never whole-process RSS; `observe_hf5_engine_memory_peak` internally runs the five-bound audit,
    /// including 21c-S18's non-vacuity assertion, so this number cannot come from an idle sample set.
    #[test]
    fn observe_hf5_engine_memory_peak_reports_a_real_engine_owned_peak_within_the_configured_ceiling(
    ) {
        let dataset_profile = DatasetProfile {
            node_count: 32,
            edges_per_node: 4,
            seed: 0xD474_5E7C,
        };
        let workload = LogicalWorkload::point_lookup(dataset_profile.seed, 0);

        let peak = observe_hf5_engine_memory_peak(&dataset_profile, &workload);

        assert!(
            peak.configured_ceiling_bytes > 0,
            "the database's configured governor ceiling must be a real, non-zero capacity"
        );
        assert!(
            peak.engine_owned_peak_bytes > 0,
            "the engine must have reserved a genuinely non-zero number of bytes during a real, \
         bound-audited concurrent read workload"
        );
        assert!(
        peak.engine_owned_peak_bytes <= peak.configured_ceiling_bytes,
        "the observed engine-owned peak ({}) must never exceed the configured ceiling ({}) it was \
         observed against",
        peak.engine_owned_peak_bytes,
        peak.configured_ceiling_bytes
    );
        assert_eq!(peak.offered_concurrency, HF5_OFFERED_CONCURRENCY);
        assert!(
            peak.sample_count > 0,
            "the peak must be taken over at least one real sample"
        );
    }

    /// Proves 21c-S28's own acceptance criterion, persistence half: an `Hf5EngineRssCeiling` observation
    /// carrying `EvidenceKind::Memory` round-trips through the sidecar, metadata-bound — mirroring the
    /// committed HF-1..HF-4 witness tests' own established shape.
    #[test]
    fn persist_hard_floor_witness_emits_a_metadata_bound_hf5_observation() {
        let base_dir = scratch_sidecar_dir("hf5-witness");
        let cleanup = ScratchDirGuard(base_dir.clone());
        let metadata = complete_metadata();
        assert_eq!(metadata.validate(), Ok(()));

        let memory = MemoryEvidence {
            engine_owned_rss_bytes: 12_345_678,
            configured_ceiling_bytes: 1 << 30,
        };

        persist_hard_floor_witness(
            &base_dir,
            "p5",
            &metadata,
            EvidenceSubject::Hf5EngineRssCeiling,
            EvidenceKind::Memory(memory),
        )
        .expect("persisting the HF-5 witness succeeds");

        let reloaded =
            read_bundle(&base_dir, "p5").expect("reloading the persisted bundle succeeds");
        assert_eq!(
            reloaded.len(),
            1,
            "exactly one HF-5 witness must be persisted"
        );
        let observation = &reloaded[0];
        assert_eq!(observation.metadata, metadata);
        assert_eq!(
            observation.coordinate,
            ObservationCoordinate::HardFloorWitness
        );
        assert_eq!(
            observation.evidence.subject,
            EvidenceSubject::Hf5EngineRssCeiling
        );
        assert_eq!(observation.evidence.kind, EvidenceKind::Memory(memory));
        drop(cleanup);
    }

    /// Proves the WHOLE HF-5 producer path end to end: a REAL observed peak (from an audited real
    /// workload) persists and reloads intact, with both numbers preserved exactly.
    #[test]
    fn persist_hard_floor_witness_round_trips_a_real_hf5_observation_end_to_end() {
        let base_dir = scratch_sidecar_dir("hf5-witness-e2e");
        let cleanup = ScratchDirGuard(base_dir.clone());

        let dataset_profile = DatasetProfile {
            node_count: 32,
            edges_per_node: 4,
            seed: 0xD474_5E7C,
        };
        let workload = LogicalWorkload::point_lookup(dataset_profile.seed, 0);
        let peak = observe_hf5_engine_memory_peak(&dataset_profile, &workload);

        let mut metadata = complete_metadata();
        metadata.concurrency = peak.offered_concurrency;
        metadata.sample_count = peak.sample_count;
        assert_eq!(metadata.validate(), Ok(()));

        // Drives the SHARED producer the `hf5_engine_memory_ceiling` benchmark itself calls — never a
        // record rebuilt from independently repeated literals here (round-1 review finding). Because the
        // subject and evidence kind are chosen INSIDE `persist_hf5_witness`, the assertions below are
        // genuine coverage of what the benchmark actually publishes: were the producer to name the wrong
        // subject or wrap the peak in the wrong `EvidenceKind`, this test would fail.
        persist_hf5_witness(&base_dir, "p5", &metadata, &peak)
            .expect("persisting the real HF-5 witness succeeds");

        let reloaded = read_bundle(&base_dir, "p5").expect("reloading succeeds");
        assert_eq!(reloaded.len(), 1);
        // The producer's own subject choice, asserted on the RELOADED record.
        assert_eq!(
            reloaded[0].evidence.subject,
            EvidenceSubject::Hf5EngineRssCeiling
        );
        match &reloaded[0].evidence.kind {
            EvidenceKind::Memory(memory) => {
                assert_eq!(memory.engine_owned_rss_bytes, peak.engine_owned_peak_bytes);
                assert_eq!(
                    memory.configured_ceiling_bytes,
                    peak.configured_ceiling_bytes
                );
                assert!(memory.engine_owned_rss_bytes <= memory.configured_ceiling_bytes);
                // The whole point of HF-5: a REAL, non-zero engine reservation was actually observed, so
                // the ceiling claim is not vacuously satisfied by having measured nothing.
                assert!(
                    memory.engine_owned_rss_bytes > 0,
                    "the observed engine-owned peak must be a real non-zero reservation"
                );
            }
            other => panic!("expected MemoryEvidence for HF-5, got {other:?}"),
        }
        assert_eq!(reloaded[0].metadata.concurrency, peak.offered_concurrency);
        assert_eq!(reloaded[0].metadata.sample_count, peak.sample_count);
        drop(cleanup);
    }

    /// Proves 21c-S27's own single acceptance criterion (persistence half): persisting a synthetic HF-4
    /// sample vector yields exactly one observation, tagged `EvidenceSubject::Hf4ImmediateCommitLatency` /
    /// `ObservationCoordinate::HardFloorWitness`, carrying the supplied metadata and a p99 correctly matching
    /// a hand-computed expectation for the synthetic samples (matching the established worked-example
    /// convention). Reuses `persist_hard_floor_witness` completely UNMODIFIED (21c-S24).
    #[test]
    fn persist_hard_floor_witness_emits_a_metadata_bound_hf4_observation() {
        let base_dir = scratch_sidecar_dir("hf4-witness");
        let cleanup = ScratchDirGuard(base_dir.clone());
        let metadata = complete_metadata();
        assert_eq!(metadata.validate(), Ok(()));

        // 100 ascending samples `n * 1_000` for `n in 1..=100` have a nearest-rank p99 of EXACTLY `99_000`
        // (the 99th smallest) — matching 21c-S22/S24/S25's own established worked-example convention.
        let samples: Vec<u64> = (1..=100).map(|n: u64| n * 1_000).collect();
        let latency =
            latency_evidence_from_samples(samples.clone()).expect("100 samples is well-defined");

        persist_hard_floor_witness(
            &base_dir,
            "p5",
            &metadata,
            EvidenceSubject::Hf4ImmediateCommitLatency,
            EvidenceKind::Latency(latency),
        )
        .expect("persisting the HF-4 witness succeeds");

        let reloaded =
            read_bundle(&base_dir, "p5").expect("reloading the persisted bundle succeeds");
        assert_eq!(
            reloaded.len(),
            1,
            "exactly one HF-4 witness must be persisted"
        );
        let observation = &reloaded[0];
        assert_eq!(observation.metadata, metadata);
        assert_eq!(
            observation.coordinate,
            ObservationCoordinate::HardFloorWitness
        );
        assert_eq!(
            observation.evidence.subject,
            EvidenceSubject::Hf4ImmediateCommitLatency
        );
        match &observation.evidence.kind {
            EvidenceKind::Latency(latency) => {
                assert_eq!(latency.p99_nanos, 99_000);
                assert_eq!(latency.samples_nanos, samples);
            }
            other => panic!("expected Latency evidence, got {other:?}"),
        }
        cleanup.finish();
    }

    /// Proves 21c-S27's own single acceptance criterion END TO END, as ONE CONNECTED chain: against ONE
    /// fixture, seeds endpoints, collects REAL samples via `collect_hf4_samples` (which itself, via
    /// `run_hf4_commit`, produces a genuinely independent commit per sample), converts them via
    /// `latency_evidence_from_samples`, persists via `persist_hard_floor_witness`, reloads via
    /// `read_bundle`, and asserts the reloaded observation's raw samples are byte-for-byte the SAME real
    /// vector collected, and its `p99_nanos` is independently recomputed from THAT SAME vector via
    /// `nearest_rank_p99` — never a stale or substituted value.
    #[test]
    fn persist_hard_floor_witness_round_trips_real_hf4_samples_end_to_end() {
        let fixture = Fixture::new();
        let endpoints = seed_hf4_endpoints(fixture.database());

        let real_samples = collect_hf4_samples(fixture.database(), &endpoints);
        assert_eq!(real_samples.len(), HF4_SAMPLE_SIZE);
        let expected_p99 = nearest_rank_p99(&real_samples);

        fixture
            .teardown()
            .expect("the fixture's baseline is restored and its resources release cleanly");

        let base_dir = scratch_sidecar_dir("hf4-witness-end-to-end");
        let cleanup = ScratchDirGuard(base_dir.clone());
        let metadata = complete_metadata();
        let latency = latency_evidence_from_samples(real_samples.clone())
            .expect("HF4_SAMPLE_SIZE (> 0) real samples is always non-empty");

        persist_hard_floor_witness(
            &base_dir,
            "p5",
            &metadata,
            EvidenceSubject::Hf4ImmediateCommitLatency,
            EvidenceKind::Latency(latency),
        )
        .expect("persisting the real HF-4 witness succeeds");

        let reloaded =
            read_bundle(&base_dir, "p5").expect("reloading the persisted bundle succeeds");
        assert_eq!(
            reloaded.len(),
            1,
            "exactly one HF-4 witness must be persisted"
        );
        let observation = &reloaded[0];
        assert_eq!(observation.metadata, metadata);
        assert_eq!(
            observation.coordinate,
            ObservationCoordinate::HardFloorWitness
        );
        assert_eq!(
            observation.evidence.subject,
            EvidenceSubject::Hf4ImmediateCommitLatency
        );
        match &observation.evidence.kind {
            EvidenceKind::Latency(latency) => {
                assert_eq!(
                    latency.samples_nanos, real_samples,
                    "the reloaded observation must carry the EXACT real samples this run collected"
                );
                assert_eq!(
                latency.p99_nanos, expected_p99,
                "the reloaded p99 must match nearest_rank_p99 recomputed from the SAME real samples"
            );
            }
            other => panic!("expected Latency evidence, got {other:?}"),
        }
        cleanup.finish();
    }

    /// Proves 21c-S29's own single acceptance criterion: `Fixture::with_custom_capacity` builds a
    /// `grax::Database` over the CALLER-SUPPLIED `MemoryConfig`, not the storage layer's own default —
    /// against ONE fixture, both `memory_capacity().store_cache` and `.total_ceiling` are asserted equal to
    /// the exact values supplied, AND strictly smaller than `MemoryConfig::default()`'s own fields, so this
    /// test cannot pass merely because the fixture silently fell back to the default.
    #[test]
    fn custom_capacity_fixture_reports_the_requested_store_cache_and_ceiling() {
        // 384 MiB funds the default eight readers beside a 64 MiB write lane (`store_cache (96 MiB) +
        // fixed_floors (1 MiB) + write lane (64 MiB) + 8 * 16 MiB = 289 MiB <= 384 MiB`) while staying
        // well under `MemoryConfig::DEFAULT_TOTAL_CEILING` (1 GiB) — structurally distinct from
        // `custom_capacity_fixture_smoke`'s own 256 MiB so the two exercises do not test the exact same
        // numbers twice.
        let memory = grax_storage::MemoryConfig::with_ceiling(384 << 20);
        let default_memory = grax_storage::MemoryConfig::default();
        assert!(memory.total_ceiling < default_memory.total_ceiling);
        assert!(memory.store_cache < default_memory.store_cache);

        // The 256 MiB default lane no longer fits 384 MiB beside the cache and 8 readers, so the fixture
        // takes a 64 MiB lane (96 + 1 + 64 + 8 * 16 = 289 MiB).
        let fixture = Fixture::with_custom_capacity(
            grax_server::ServerConfig::default(),
            memory,
            Fixture::lane_limits(64),
        );
        let capacity = fixture.database().memory_capacity();
        assert_eq!(capacity.store_cache, memory.store_cache);
        assert_eq!(capacity.total_ceiling, memory.total_ceiling);

        fixture
            .teardown()
            .expect("the fixture's baseline is restored and its resources release cleanly");
    }

    use harness::larger_than_cache_dataset::{
        build_larger_than_cache_dataset, LargerThanCacheDatasetProfile,
    };

    /// Proves 21c-S30's own single acceptance criterion: `build_larger_than_cache_dataset` returns a
    /// REPRODUCIBLE dataset whose `logical_bytes` (computed from the profile's own inputs, not read back
    /// from storage) exceeds a `Fixture::with_custom_capacity`-configured fixture's own LIVE, authoritative
    /// `memory_capacity().store_cache` — asserted directly against that authoritative accessor, never a
    /// hardcoded duplicate of the `MemoryConfig` literal (matching 21c-S29's own established discipline).
    /// Reproducibility is proven the SAME way `dataset.rs`'s own
    /// `build_dataset_is_deterministic_across_two_separate_databases` proves it: two separate fixtures
    /// (each a freshly-created, separate temporary database), the SAME profile, and an equality assertion
    /// over the full returned fingerprint (`node_count`, `logical_bytes`, AND `structure_checksum`).
    #[test]
    fn larger_than_cache_dataset_exceeds_the_fixtures_configured_store_cache() {
        // 200 MiB funds four readers beside an 80 MiB write lane (`store_cache (50 MiB) + fixed_floors
        // (1 MiB) + write lane (80 MiB) + 4 * 16 MiB = 195 MiB <= 200 MiB`) while staying
        // well under `MemoryConfig::DEFAULT_TOTAL_CEILING` (1 GiB) — structurally distinct from 21c-S29's
        // own 256/384 MiB and `larger_than_cache_dataset_smoke`'s own 8-node profile, so no two exercises
        // across this sub-slice ever share the exact same numbers.
        let memory = grax_storage::MemoryConfig::with_ceiling(200 << 20);
        // node_count * payload_bytes_per_node = 2_000 * 32_768 = 65_536_000 bytes (~62.5 MiB), a comfortable
        // ~25% margin over the fixture's own 50 MiB store_cache — not a brittle near-equality assertion, and
        // well under `WriteLimits::max_write_bytes`'s default 256 MiB single-transaction cap.
        let profile = LargerThanCacheDatasetProfile {
            node_count: 2_000,
            payload_bytes_per_node: 32_768,
            seed: 0xC0FF_EE00_1234_5678,
        };

        // Four readers (not the default eight) and an 80 MiB lane: 50 + 1 + 80 + 4 * 16 = 195 MiB funds
        // the 200 MiB ceiling and the 62.5 MiB dataset fits the lane.
        let config = grax_server::ServerConfig {
            max_read_concurrency: 4,
            ..grax_server::ServerConfig::default()
        };
        let fixture_a =
            Fixture::with_custom_capacity(config.clone(), memory, Fixture::lane_limits(80));
        let capacity_a = fixture_a.database().memory_capacity();
        let fingerprint_a = build_larger_than_cache_dataset(fixture_a.database(), &profile);
        assert!(
        fingerprint_a.logical_bytes > capacity_a.store_cache as u64,
        "the dataset's logical_bytes ({}) must exceed the fixture's own authoritative store_cache ({})",
        fingerprint_a.logical_bytes,
        capacity_a.store_cache
    );
        fixture_a
            .teardown()
            .expect("the fixture's baseline is restored and its resources release cleanly");

        // Reproducibility: a SECOND, INDEPENDENT fixture/database, the SAME profile, must produce an
        // IDENTICAL fingerprint.
        let fixture_b = Fixture::with_custom_capacity(config, memory, Fixture::lane_limits(80));
        let fingerprint_b = build_larger_than_cache_dataset(fixture_b.database(), &profile);
        assert_eq!(fingerprint_a, fingerprint_b);
        fixture_b
            .teardown()
            .expect("the fixture's baseline is restored and its resources release cleanly");
    }

    use harness::hf6::{run_hf6_sweep, seed_hf6_bootstrap_edge};

    /// Proves 21c-S31's own single acceptance criterion: `run_hf6_sweep` reaches `Completed` over a
    /// genuine larger-than-cache fixture/dataset, its `observed_checksum` matches the `expected_checksum`
    /// 21c-S30's own builder computed BEFORE the sweep (an independent, connected chain — not a
    /// separately-hardcoded literal on either side), and `peak_memory_bytes` is a real, non-zero governor
    /// reading.
    #[test]
    fn hf6_sweep_reaches_completed_with_a_matching_checksum_and_real_peak_memory() {
        // 240 MiB funds four readers beside a 96 MiB write lane (`store_cache (60 MiB) + fixed_floors
        // (1 MiB) + write lane (96 MiB) + 4 * 16 MiB = 221 MiB <= 240 MiB`) while staying
        // well under `MemoryConfig::DEFAULT_TOTAL_CEILING` (1 GiB) — structurally distinct from every other
        // ceiling this sub-slice already uses (21c-S29's own 256/384 MiB, 21c-S30's own 200 MiB, this
        // story's own bench-root smoke exercise's 224 MiB), so no two exercises across this sub-slice ever
        // share the exact same numbers.
        let memory = grax_storage::MemoryConfig::with_ceiling(240 << 20);
        // node_count * payload_bytes_per_node = 800 * 100_000 = 80_000_000 bytes (~76.3 MiB), a comfortable
        // ~27% margin over the fixture's own 60 MiB store_cache — not a brittle near-equality assertion.
        let profile = LargerThanCacheDatasetProfile {
            node_count: 800,
            payload_bytes_per_node: 100_000,
            seed: 0xABCD_EF01_2345_6789,
        };

        // Four readers and a 96 MiB lane: 60 + 1 + 96 + 4 * 16 = 221 MiB funds the 240 MiB ceiling and
        // the 76.3 MiB dataset fits the lane.
        let config = grax_server::ServerConfig {
            max_read_concurrency: 4,
            ..grax_server::ServerConfig::default()
        };
        let fixture = Fixture::with_custom_capacity(config, memory, Fixture::lane_limits(96));
        let dataset = build_larger_than_cache_dataset(fixture.database(), &profile);
        let configured_cache_bytes = fixture.database().memory_capacity().store_cache as u64;
        assert!(
        dataset.logical_bytes > configured_cache_bytes,
        "the dataset's logical_bytes ({}) must exceed the fixture's own authoritative store_cache ({})",
        dataset.logical_bytes,
        configured_cache_bytes
    );
        seed_hf6_bootstrap_edge(fixture.database());

        let outcome = run_hf6_sweep(fixture.database(), &dataset, configured_cache_bytes);

        assert_eq!(
            outcome.termination,
            harness::evidence::WorkloadTermination::Completed
        );
        assert_eq!(outcome.expected_checksum, dataset.structure_checksum);
        assert_eq!(outcome.observed_checksum, outcome.expected_checksum);
        assert_eq!(outcome.dataset_bytes, dataset.logical_bytes);
        assert_eq!(outcome.configured_cache_bytes, configured_cache_bytes);
        assert!(
            outcome.peak_memory_bytes > 0,
            "peak_memory_bytes must be a real, non-zero governor reading"
        );

        fixture
            .teardown()
            .expect("the fixture's baseline is restored and its resources release cleanly");
    }
}
