mod phase5_fixture_discovery {
    //! Stage S3a, sub-slice S3a-g, Story 6 — generated-only downstream Rust discovery (AC-g5, solely).
    //!
    //! Proves `grax_testkit::fixtures::discover_fixture_artifacts()` sees exactly the canonical
    //! producer's own generated set (no hand-authored/unmanifested artifact, none missing, and every
    //! discovered case's family/encoding agrees with the canonical producer's own), that every
    //! discovered artifact is Rust-generated (never a TypeScript/frontend suffix), and that the older
    //! P0A `testkit/vectors/` convention stays untouched and out of this loader's own scope.
    //!
    //! The loader itself already enforces physical-directory/manifest consistency (no unmanifested
    //! extra file, none missing, no duplicate/out-of-order id) as a hard load-time invariant — this
    //! test additionally cross-checks identity AND family/encoding against `grax_wire::all_cases()`,
    //! the canonical producer.

    use std::collections::BTreeMap;
    use std::collections::BTreeSet;

    use grax_testkit::fixtures::{discover_fixture_artifacts, GRAX_WIRE_FIXTURE_DIR};
    use grax_testkit::vectors::VECTORS_DIR;
    use grax_wire::fixtures::FixtureCase;

    #[test]
    fn downstream_discovery_contains_only_canonical_rust_generated_artifacts() {
        let discovered = discover_fixture_artifacts();
        assert!(
            !discovered.is_empty(),
            "the discovery loader must see a non-empty corpus"
        );

        // 1. Exact (id, path) set equality against the canonical Rust producer -- generated-only in
        //    both directions: nothing discovered that the producer didn't generate, and nothing the
        //    producer generated is missing from what this loader discovers. Byte content equality is
        //    Story 2's own already-green job (`real_checked_corpus_matches_its_canonical_producer`),
        //    not re-checked here.
        let canonical = grax_wire::all_cases();
        let discovered_ids: BTreeSet<(&str, &str)> = discovered
            .iter()
            .map(|d| (d.id.as_str(), d.path.as_str()))
            .collect();
        let canonical_ids: BTreeSet<(&str, &str)> = canonical
            .iter()
            .map(|c| (c.id.as_str(), c.path.as_str()))
            .collect();
        assert_eq!(
            discovered_ids, canonical_ids,
            "discovery must see exactly the canonical producer's own (id, path) set"
        );

        // 2. Every discovered case's family/encoding agrees with the canonical producer's own --
        //    catches a manifest.json entry whose family/encoding string was hand-edited or drifted
        //    from what the producer actually generated.
        let discovered_by_id: BTreeMap<&str, &FixtureCase> =
            discovered.iter().map(|d| (d.id.as_str(), d)).collect();
        for canonical_case in &canonical {
            let discovered_case = discovered_by_id
                .get(canonical_case.id.as_str())
                .unwrap_or_else(|| panic!("missing discovered case for {}", canonical_case.id));
            assert_eq!(
                discovered_case.family, canonical_case.family,
                "family mismatch for {}",
                canonical_case.id
            );
            assert_eq!(
                discovered_case.encoding, canonical_case.encoding,
                "encoding mismatch for {}",
                canonical_case.id
            );
        }

        // 3. Every discovered artifact is Rust-generated: a closed-set positive check on the three
        //    file extensions the producer emits (`.json` for single JSON records, `.ndjson` for
        //    multi-record NDJSON streams, `.pb` for protobuf) -- this would fail on any
        //    accidentally-introduced `.ts`/`.tsx`/`.js` artifact.
        for entry in &discovered {
            assert!(
                entry.path.ends_with(".json")
                    || entry.path.ends_with(".ndjson")
                    || entry.path.ends_with(".pb"),
                "discovered path {} must be a Rust-generated JSON, NDJSON, or protobuf artifact",
                entry.path
            );
        }

        // 4. The old P0A vector directory stays untouched and excluded from this loader's own scope.
        assert_ne!(
            GRAX_WIRE_FIXTURE_DIR, VECTORS_DIR,
            "the two pinned-path conventions must remain distinct"
        );
        assert!(
            !GRAX_WIRE_FIXTURE_DIR.contains("testkit/vectors"),
            "the grax-wire fixture path must never resolve into the old P0A vector directory"
        );
    }
}
