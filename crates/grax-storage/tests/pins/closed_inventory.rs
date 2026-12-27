//! Pinned source expectations read with `syn` by other checks: `xtask` (feature policy and the
//! evidence seam guard) and the `grax-traverse` and `grax-wire` source inventories.
//! This file is data only. It is never compiled.

const SLICE8K_GOVERNED_COMPAT_CASES: [(&str, &str, &str); 4] = [
    (
        "crates/grax-server/benches/phase5_protocol/metadata.rs",
        "#[serde(alias = \"redb_cache_bytes\")]",
        "redb_cache_bytes",
    ),
    (
        "crates/grax-server/tests/phase5_protocol.rs",
        "const LEGACY_CACHE_KEY: &str = \"redb_cache_bytes\";",
        "redb_cache_bytes",
    ),
    (
        "xtask/src/perf_gate/evidence.rs",
        "#[serde(alias = \"redb_cache_bytes\")]",
        "redb_cache_bytes",
    ),
    (
        "xtask/src/perf_gate/evidence.rs",
        "const LEGACY_CACHE_KEY: &str = \"redb_cache_bytes\";",
        "redb_cache_bytes",
    ),
];

const SLICE8_GOVERNED_COMPAT_MECHANISMS: [&str; 6] = [
    "bench/py/assemble_report_artifact.py: python table L2_FIELD_ALIASES",
    "bench/py/r16_package.py: python table MEMORY_CACHE_ALIAS",
    "bench/py/r16_package.py: python table RESULT_FIELD_ALIASES",
    "bench/py/report_artifact.py: python table LEGACY_SUPPLEMENTAL_FACTS",
    "crates/grax-server/benches/phase5_protocol/metadata.rs: serde alias \"redb_cache_bytes\"",
    "xtask/src/perf_gate/evidence.rs: serde alias \"redb_cache_bytes\"",
];

const SLICE8_REVIEWED_SERDE_DECODERS: [&str; 32] = [
    "bench/graxbench/tests/phase6b_diff.rs: serde flatten",
    "crates/grax-storage/src/record.rs: hand-written Deserialize for BorrowedKey",
    "crates/grax-storage/src/record.rs: hand-written Deserialize for BytesLen",
    "crates/grax-storage/src/record.rs: hand-written Deserialize for ConsumeBool",
    "crates/grax-storage/src/record.rs: hand-written Deserialize for ConsumeF64",
    "crates/grax-storage/src/record.rs: hand-written Deserialize for ConsumeI64",
    "crates/grax-storage/src/record.rs: hand-written Deserialize for EdgeExtra",
    "crates/grax-storage/src/record.rs: hand-written Deserialize for LabelsExtra",
    "crates/grax-storage/src/record.rs: hand-written Deserialize for ListExtra",
    "crates/grax-storage/src/record.rs: hand-written Deserialize for NodeExtra",
    "crates/grax-storage/src/record.rs: hand-written Deserialize for PropsExtra",
    "crates/grax-storage/src/record.rs: hand-written Deserialize for StrLen",
    "crates/grax-storage/src/record.rs: hand-written Deserialize for ValueExtra",
    "crates/grax-storage/src/record.rs: hand-written Deserialize for ValueMapExtra",
    "crates/grax-storage/src/record.rs: hand-written Deserialize for VariantIdx",
    "crates/grax-wire/src/cell.rs: hand-written Deserialize for RawJson",
    "crates/grax-wire/src/cell.rs: hand-written Deserialize for WireCell",
    "crates/grax-wire/src/codec.rs: serde default",
    "crates/grax-wire/src/dto.rs: hand-written Deserialize for WireCapabilityAdvertisement",
    "crates/grax-wire/src/dto.rs: hand-written Deserialize for WireCapabilityId",
    "crates/grax-wire/src/dto.rs: hand-written Deserialize for WireCapabilityMetadata",
    "crates/grax-wire/src/dto.rs: hand-written Deserialize for WireControlMetadata",
    "crates/grax-wire/src/dto.rs: hand-written Deserialize for WireNdjsonRecord",
    "crates/grax-wire/src/dto.rs: hand-written Deserialize for WireQueryHandle",
    "crates/grax-wire/src/dto.rs: hand-written Deserialize for WireResponseBody",
    "crates/grax-wire/src/dto.rs: serde default",
    "crates/grax-wire/src/dto.rs: serde default",
    "crates/grax-wire/src/plan.rs: hand-written Deserialize for WirePlanDocument",
    "crates/grax-wire/src/plan.rs: serde deserialize_with",
    "crates/grax-wire/src/value.rs: hand-written Deserialize for WireValue",
    "xtask/src/coverage_qualifier/artifact.rs: serde default",
    "xtask/src/coverage_qualifier/artifact.rs: serde default",
];

fn assert_slice8h3_preflight() {
    let label = "grax-traverse/src/preflight.rs";
    let source = include_str!("../../grax-traverse/src/preflight.rs");
    assert_engine_free(label, source);
    assert_block(
        label,
        source,
        &[
            "    /// Every `EvalCell` variant (including nested `List`/`Map` mixing refs and values, and",
            "    /// `NodeRef`/`EdgeRef` against a real persisted snapshot) sizes to exactly what the hydrated",
            "    /// `ResultCell` accounts for.",
        ],
    );
}

fn assert_slice8i_terminal_path_classification(tracked: &[(String, String)]) {
    let non_live = slice8_non_live_path;
    let mut graxdb = std::collections::BTreeMap::new();
    for (path, text) in tracked.iter().filter(|(path, _)| !non_live(path)) {
        let count = text
            .match_indices(".graxdb")
            .filter(|(at, _)| {
                !text[at + ".graxdb".len()..]
                    .starts_with(|next: char| next.is_ascii_alphanumeric() || next == '_')
            })
            .count();
        if count > 0 {
            graxdb.insert(path.as_str(), count);
        }
    }
    assert_eq!(
        graxdb,
        std::collections::BTreeMap::from([
            ("crates/grax-cli/src/application.rs", 2),
            ("crates/grax-cli/src/shell_state.rs", 1),
            ("crates/grax-cli/tests/application_entry.rs", 1),
            ("crates/grax-cli/tests/support/database.rs", 1),
            ("crates/grax-cli/tests/terminal_shell.rs", 1),
            ("crates/grax-storage/src/db.rs", 3),
            ("crates/grax-storage/src/kv/lifecycle.rs", 1),
            ("crates/grax-storage/src/lock.rs", 2),
            ("crates/grax-storage/tests/phase5_error.rs", 1),
            ("crates/grax-storage/tests/phase_r_slice7b_lifecycle.rs", 8),
            (
                "crates/grax-storage/tests/phase_r_slice7c_measurements.rs",
                1
            ),
            ("crates/grax-testkit/src/temporary.rs", 2),
            ("crates/grax-topology/tests/support/mod.rs", 2),
            ("crates/grax-traverse/tests/stress_traverse.rs", 1),
        ]),
        "the live `.graxdb` path convention (path -> occurrences)"
    );

    let surviving = derive_slice8_naming_inventory(tracked)
        .into_iter()
        .filter(|((path, spelling, _), _)| spelling == ".redb" && !non_live(path))
        .map(|((path, _, class), count)| (path, class, count))
        .collect::<Vec<_>>();
    assert_eq!(
        surviving,
        [
            (
                "bench/graxbench/src/bin/adjacency-key-ceiling.rs".to_owned(),
                "raw-diagnostic".to_owned(),
                1
            ),
            (
                "crates/grax-storage/tests/phase_r_slice7a_lifecycle.rs".to_owned(),
                "caller-supplied-path".to_owned(),
                1
            ),
        ],
        "the surviving live `.redb` literals are exactly the two exact cases"
    );
    for (path, line, class) in SLICE8I_EXACT_DOT_REDB_CASES {
        let source = tracked_source(tracked, path);
        assert_eq!(
            source
                .lines()
                .filter(|candidate| candidate.trim() == line)
                .count(),
            1,
            "{path}: exact `.redb` case `{line}`"
        );
        assert_eq!(classify_slice8_redb_occurrence(path, line, ".redb"), class);
    }
    for (path, line) in [
        (
            "crates/grax-storage/src/kv/redb/mod.rs",
            "let path = dir.join(\"store.redb\");",
        ),
        (
            "crates/grax-storage/src/kv/lifecycle.rs",
            "let path = dir.join(\"database.redb\");",
        ),
        (
            "bench/graxbench/src/bin/adjacency-key-ceiling.rs",
            "let other = dir.join(\"other.redb\");",
        ),
        (
            "crates/grax-storage/tests/phase_r_slice7a_lifecycle.rs",
            "let path = parent.join(\"another-database.redb\");",
        ),
        (
            "crates/grax-storage/Cargo.toml",
            "path = \"fixtures/store.redb\"",
        ),
        (
            "crates/grax-storage/src/kv/BACKEND_ADDITION.md",
            "open `store.redb` directly",
        ),
    ] {
        assert!(
            std::panic::catch_unwind(|| classify_slice8_redb_occurrence(path, line, ".redb"))
                .is_err(),
            "a new live `.redb` in {path} must fail closed"
        );
    }

    let checker = tracked_source(tracked, SLICE8_NAMING_CHECKER_PATH);
    assert_block(
        SLICE8_NAMING_CHECKER_PATH,
        checker,
        &[
            "const SLICE8I_EXACT_DOT_REDB_CASES: [(&str, &str, &str); 2] = [",
            "    (",
            "        \"bench/graxbench/src/bin/adjacency-key-ceiling.rs\",",
            "        \"\\\"adj-key-ceiling-{}-{name}.redb\\\",\",",
            "        \"raw-diagnostic\",",
            "    ),",
            "    (",
            "        \"crates/grax-storage/tests/phase_r_slice7a_lifecycle.rs\",",
            "        \"let path = parent.join(\\\"existing-database.redb\\\");\",",
            "        \"caller-supplied-path\",",
            "    ),",
            "];",
        ],
    );
    assert_block(
        SLICE8_NAMING_CHECKER_PATH,
        checker,
        &[
            "    if spelling == \".redb\" {",
            "        return SLICE8I_EXACT_DOT_REDB_CASES",
            "            .iter()",
            "            .find(|(case_path, case_line, _)| *case_path == path && *case_line == line.trim())",
            "            .map(|(_, _, class)| *class)",
            "            .unwrap_or_else(|| {",
            "                panic!(",
            "                    \"unclassified live `.redb` path literal in {path}: {}\",",
            "                    line.trim()",
            "                )",
            "            });",
            "    }",
        ],
    );
    let history_rule = checker
        .find("        return \"history\";\n    }\n    if path.starts_with(\".claude/\")")
        .expect("the history rule opens the classifier");
    let dot_redb_rule = checker
        .find("    if spelling == \".redb\" {\n        return SLICE8I_EXACT_DOT_REDB_CASES")
        .unwrap();
    let first_live_rule = checker
        .find("        \"bench/py/slice1_artifact_admission.py\"\n            | \"bench/graxbench/tests/phase0_slice1_artifact_admission.rs\"")
        .unwrap();
    assert!(
        history_rule < dot_redb_rule && dot_redb_rule < first_live_rule,
        "the exact `.redb` rule follows only the non-live classes and precedes every path-wide rule"
    );
}

const SLICE8_SERDE_DECODER_SHAPES: [&str; 11] = [
    "default",
    "skip",
    "skip_deserializing",
    "untagged",
    "flatten",
    "deserialize_with",
    "with",
    "other",
    "from",
    "try_from",
    "remote",
];

fn assert_slice8k_governed_ingress_pins(tracked: &[(String, String)]) {
    assert_block(
        "bench/py/r16_package.py",
        tracked_source(tracked, "bench/py/r16_package.py"),
        &[
            "def resolve_alias(document: dict, canonical: str, legacy: str, context: str) -> object:",
            "    \"\"\"One fact under its canonical name, its legacy name, or both with the identical value.\"\"\"",
            "    present = [document[name] for name in (canonical, legacy) if name in document]",
            "    if not present:",
            "        raise PackageError(f\"{context} lacks {canonical}\")",
            "    # Type identity too: 1 == 1.0 == True in Python.",
            "    if len(present) == 2 and (type(present[0]) is not type(present[1])",
            "                              or present[0] != present[1]):",
            "        raise PackageError(f\"{context} {canonical} and {legacy} disagree\")",
            "    return present[0]",
        ],
    );
    assert_block(
        "bench/py/r16_package.py",
        tracked_source(tracked, "bench/py/r16_package.py"),
        &[
            "def validate_reload(value: object, engine: str) -> None:",
            "    frozen_spec = {\"nodes\": 10_000_000, \"edges\": 40_000_000, \"edges_per_node\": 4}",
            "    if not isinstance(value, dict) or value.get(\"engine\") != engine \\",
            "            or value.get(\"phase\") != \"load\" or value.get(\"phases\") != \"all\" \\",
            "            or value.get(\"batch\") != 10_000 or value.get(\"verified\") != {",
            "                \"nodes\": 10_000_000, \"edges\": 40_000_000}:",
            "        raise PackageError(\"R16 reload identity or verified counts are not frozen\")",
            "    spec = value.get(\"spec\")",
            "    if engine == \"grax\":",
            "        expected = {\"engine\", \"phase\", \"node_mode\", \"phases\", \"edge_mode\", \"spec\",",
            "                    \"batch\", \"edge_batch\", \"write_caps\", \"memory\", \"node_secs\",",
            "                    \"index_secs\", \"edge_secs\", \"id_recovery_secs\", \"total_secs\",",
            "                    \"node_rate_per_sec\", \"edge_rate_per_sec\", \"stored_bytes_per_element\",",
            "                    \"verified\"}",
            "        aliased = {name for pair in RESULT_FIELD_ALIASES for name in pair}",
            "        if not expected <= set(value) <= expected | aliased:",
            "            raise PackageError(\"R16 Grax reload mode, caps, or Spec::FULL shape is not exact\")",
            "        resolved = {canonical: resolve_alias(value, canonical, legacy, \"R16 Grax reload\")",
            "                    for canonical, legacy in RESULT_FIELD_ALIASES}",
            "        memory = value[\"memory\"]",
            "        if not isinstance(memory, dict) or memory.get(\"ceiling_mib\") != 11_264 \\",
            "                or not set(memory) - {\"ceiling_mib\"} \\",
            "                or not set(memory) - {\"ceiling_mib\"} <= set(MEMORY_CACHE_ALIAS) \\",
            "                or resolve_alias(memory, *MEMORY_CACHE_ALIAS, \"R16 Grax reload memory\") != 4_096:",
            "            raise PackageError(\"R16 Grax reload mode, caps, or Spec::FULL shape is not exact\")",
            "        if value[\"node_mode\"] != \"batch\" \\",
            "                or value[\"edge_mode\"] != \"ingest-batch (no query-language path exists)\" \\",
            "                or value[\"edge_batch\"] != 10_000 \\",
            "                or value[\"write_caps\"] != {\"max_mutations\": 16_000_000,",
            "                                           \"max_write_mib\": 2_048} \\",
            "                or spec != {**frozen_spec, \"seed\": \"0x5eed123456789abc\"}:",
            "            raise PackageError(\"R16 Grax reload mode, caps, or Spec::FULL shape is not exact\")",
            "        positive = (\"node_secs\", \"index_secs\", \"edge_secs\", \"total_secs\",",
            "                    \"node_rate_per_sec\", \"edge_rate_per_sec\", \"stored_bytes_per_element\")",
            "        if any(not finite_number(value[name]) for name in positive) \\",
            "                or any(not finite_number(fact) for fact in resolved.values()) \\",
            "                or not finite_number(value[\"id_recovery_secs\"], positive=False):",
            "            raise PackageError(\"R16 Grax reload measurements are invalid\")",
            "    else:",
            "        expected = {\"engine\", \"phase\", \"node_mode\", \"edge_mode\", \"phases\", \"spec\",",
            "                    \"batch\", \"node_secs\", \"index_secs\", \"edge_secs\", \"total_secs\",",
            "                    \"node_rate_per_sec\", \"edge_rate_per_sec\", \"store_bytes\", \"tx_log_bytes\",",
            "                    \"verified\"}",
            "        if set(value) != expected or value[\"node_mode\"] != \"unwind\" \\",
            "                or value[\"edge_mode\"] != \"unwind-key\" or spec != frozen_spec:",
            "            raise PackageError(\"R16 Neo4j reload mode or frozen dataset shape is not exact\")",
            "        positive = (\"node_secs\", \"index_secs\", \"edge_secs\", \"total_secs\",",
            "                    \"node_rate_per_sec\", \"edge_rate_per_sec\", \"store_bytes\")",
            "        if any(not finite_number(value[name]) for name in positive) \\",
            "                or not finite_number(value[\"tx_log_bytes\"], positive=False):",
            "            raise PackageError(\"R16 Neo4j reload measurements are invalid\")",
        ],
    );
    assert_block(
        "bench/py/assemble_report_artifact.py",
        tracked_source(tracked, "bench/py/assemble_report_artifact.py"),
        &[
            "def _result_field(document: object, filename: str, field: str) -> object:",
            "    \"\"\"The field under its canonical name, its legacy name, or both with the identical value.\"\"\"",
            "    names = (field, L2_FIELD_ALIASES[field]) if field in L2_FIELD_ALIASES else (field,)",
            "    if not isinstance(document, dict) or not any(name in document for name in names):",
            "        raise AssemblyError(f\"{filename} lacks registered field {field}\")",
            "    present = [document[name] for name in names if name in document]",
            "    # Type identity too: 1 == 1.0 == True in Python.",
            "    if len(present) == 2 and (type(present[0]) is not type(present[1])",
            "                              or present[0] != present[1]):",
            "        raise AssemblyError(f\"{filename} {field} and {names[1]} disagree\")",
            "    return present[0]",
        ],
    );
    assert_block(
        "bench/py/assemble_report_artifact.py",
        tracked_source(tracked, "bench/py/assemble_report_artifact.py"),
        &[
            "def supplemental_facts(results_dir: Path) -> list[dict[str, object]]:",
            "    \"\"\"Copy the closed supplemental fields; never carry arbitrary source prose into the report.\"\"\"",
            "    documents = {}",
            "    values = {}",
            "    for fact_id, (filename, field) in SUPPLEMENTAL_SOURCES.items():",
            "        path = results_dir / filename",
            "        template = SUPPLEMENTAL_FACTS[fact_id]",
            "        if not path.is_file() and template[\"nullable\"]:",
            "            values[fact_id] = None",
            "            continue",
            "        if filename not in documents:",
            "            documents[filename] = _bounded_document(path, filename)",
            "        values[fact_id] = _result_field(documents[filename], filename, field)",
            "    parity = _bounded_document(results_dir / \"parity.json\", \"parity.json\")",
            "    if not isinstance(parity, dict) or set(parity) != {\"checks\", \"failures\"} \\",
            "            or type(parity[\"checks\"]) is not int or not isinstance(parity[\"failures\"], list):",
            "        raise AssemblyError(\"parity result is malformed\")",
            "    values[\"parity.checks\"] = parity[\"checks\"]",
            "    values[\"parity.failures\"] = len(parity[\"failures\"])",
            "    return [{\"fact_id\": fact_id, \"value\": values[fact_id]}",
            "            for fact_id in sorted(SUPPLEMENTAL_FACTS)]",
        ],
    );
    assert_block(
        "bench/py/report_artifact.py",
        tracked_source(tracked, "bench/py/report_artifact.py"),
        &[
            "def validate_supplemental(entries):",
            "    \"\"\"Validate R22 facts that are intentionally outside R28's measurement tuple.\"\"\"",
            "    if not isinstance(entries, list) or not len(SUPPLEMENTAL_FACTS) <= len(entries) \\",
            "            <= len(SUPPLEMENTAL_FACTS) + len(LEGACY_SUPPLEMENTAL_FACTS):",
            "        raise ArtifactError(\"supplemental inventory is not the complete registered set\")",
            "    supplied = {}",
            "    seen = set()",
            "    for entry in entries:",
            "        if not isinstance(entry, dict):",
            "            raise ArtifactError(\"supplemental fact fields are not exact\")",
            "        raw_fields = {\"fact_id\", \"value\"}",
            "        canonical_fields = raw_fields | {",
            "            \"section\", \"label\", \"unit\", \"note\", \"value_kind\", \"nullable\", \"render_template\",",
            "        }",
            "        if set(entry) not in (raw_fields, canonical_fields):",
            "            raise ArtifactError(\"supplemental fact fields are not exact\")",
            "        fact_id = entry[\"fact_id\"]",
            "        if fact_id in LEGACY_SUPPLEMENTAL_FACTS:",
            "            canonical_id, presentation = LEGACY_SUPPLEMENTAL_FACTS[fact_id]",
            "            template = {**SUPPLEMENTAL_FACTS[canonical_id], **presentation}",
            "        elif fact_id in SUPPLEMENTAL_FACTS:",
            "            canonical_id, template = fact_id, SUPPLEMENTAL_FACTS[fact_id]",
            "        else:",
            "            raise ArtifactError(\"supplemental fact identity is not registered\")",
            "        if fact_id in seen:",
            "            raise ArtifactError(\"duplicate supplemental fact identity\")",
            "        seen.add(fact_id)",
            "        if set(entry) == canonical_fields \\",
            "                and any(entry[field] != expected for field, expected in template.items()):",
            "            raise ArtifactError(\"supplemental presentation metadata differs from its registry\")",
            "        value = entry[\"value\"]",
            "        if value is None:",
            "            if not template[\"nullable\"]:",
            "                raise ArtifactError(\"required supplemental fact value is null\")",
            "        elif template[\"value_kind\"] == \"integer\":",
            "            if type(value) is not int or value < 0:",
            "                raise ArtifactError(\"supplemental fact value is not a non-negative integer\")",
            "        elif type(value) not in (int, float) or not math.isfinite(value) or value < 0:",
            "            raise ArtifactError(\"supplemental fact value is not a non-negative finite number\")",
            "        if canonical_id in supplied:",
            "            # Type identity too: 1 == 1.0 == True in Python.",
            "            if type(supplied[canonical_id]) is not type(value) or supplied[canonical_id] != value:",
            "                raise ArtifactError(\"legacy and canonical supplemental facts disagree\")",
            "            continue",
            "        supplied[canonical_id] = value",
            "    if set(supplied) != set(SUPPLEMENTAL_FACTS):",
            "        raise ArtifactError(\"supplemental fact registry coverage is incomplete\")",
            "    return [",
            "        {\"fact_id\": fact_id, \"value\": supplied[fact_id], **SUPPLEMENTAL_FACTS[fact_id]}",
            "        for fact_id in sorted(SUPPLEMENTAL_FACTS)",
            "    ]",
        ],
    );
    assert_block(
        "crates/grax-server/benches/phase5_protocol/metadata.rs",
        tracked_source(tracked, "crates/grax-server/benches/phase5_protocol/metadata.rs"),
        &[
            "#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]",
            "#[serde(deny_unknown_fields)]",
            "pub(crate) struct ReproducibilityMetadata {",
            "    pub(crate) seed: u64,",
            "    pub(crate) dataset_node_count: usize,",
            "    pub(crate) dataset_edge_count: usize,",
            "    /// Reads the governed one-release legacy key too (Phase R Slice 8k, RD-014); removal is gated by",
            "    /// the naming checker's `SLICE8_COMPAT_FIRST_RELEASE` trigger.",
            "    #[serde(alias = \"redb_cache_bytes\")]",
            "    pub(crate) store_cache_bytes: usize,",
        ],
    );
    assert_block(
        "xtask/src/perf_gate/evidence.rs",
        tracked_source(tracked, "xtask/src/perf_gate/evidence.rs"),
        &[
            "#[serde(deny_unknown_fields)]",
            "pub struct ReproducibilityMetadata {",
            "    pub seed: u64,",
            "    pub dataset_node_count: usize,",
            "    pub dataset_edge_count: usize,",
            "    /// Reads the governed one-release legacy key too (Phase R Slice 8k, RD-014); removal is gated by",
            "    /// the naming checker's `SLICE8_COMPAT_FIRST_RELEASE` trigger.",
            "    #[serde(alias = \"redb_cache_bytes\")]",
            "    pub store_cache_bytes: usize,",
        ],
    );
    assert_block(
        "xtask/src/perf_gate/evidence.rs",
        tracked_source(tracked, "xtask/src/perf_gate/evidence.rs"),
        &[
            "pub fn decode_bundle(json: &str) -> Result<Vec<Observation>, serde_json::Error> {",
            "    serde_json::from_str(json)",
            "}",
        ],
    );
    for (statement, binds) in [
        ("validate_reload = wrap(validate_reload)", true),
        ("helper, validate_reload = pair", true),
        ("from wrappers import (helper, validate_reload)", true),
        ("import wrappers as validate_reload", true),
        ("validate_reload: object = wrap", true),
        ("validate_reload += 1", true),
        ("for validate_reload in handlers: pass", true),
        ("result = validate_reload(value, \"grax\")", false),
        ("if validate_reload == other: pass", false),
        ("check(engine=validate_reload)", false),
        ("def validate_reload(value, engine):", false),
    ] {
        assert_eq!(
            slice8_python_statement_binds(statement, "validate_reload"),
            binds,
            "`{statement}` binding analysis"
        );
    }
    let decorated =
        slice8_python_statements("@wrap\ndef validate_reload(value, engine):\n    pass");
    assert!(decorated[0].0.starts_with('@') && decorated[1].0.starts_with("def validate_reload("));
    // Each pinned Python function is its file's only definition, undecorated and never rebound, so
    // a later definition or a wrapper cannot replace or preprocess the pinned body at call time.

    for (path, function) in [
        ("bench/py/r16_package.py", "resolve_alias"),
        ("bench/py/r16_package.py", "validate_reload"),
        ("bench/py/assemble_report_artifact.py", "_result_field"),
        ("bench/py/assemble_report_artifact.py", "supplemental_facts"),
        ("bench/py/report_artifact.py", "validate_supplemental"),
    ] {
        let statements = slice8_python_statements(tracked_source(tracked, path));
        let definitions = statements
            .iter()
            .filter(|(statement, _)| {
                statement.starts_with(&format!("def {function}("))
                    || statement.starts_with(&format!("async def {function}("))
            })
            .count();
        let decorated = statements.windows(2).any(|pair| {
            pair[0].0.starts_with('@')
                && (pair[1].0.starts_with(&format!("def {function}("))
                    || pair[1].0.starts_with(&format!("async def {function}(")))
        });
        let rebindings = statements
            .iter()
            .filter(|(statement, _)| slice8_python_statement_binds(statement, function))
            .count();
        assert!(!decorated, "{path}: `{function}` must not be decorated");
        assert_eq!(
            (definitions, rebindings),
            (1, 0),
            "{path}: `{function}` must have exactly one definition and no rebinding"
        );
    }
    for path in [
        "crates/grax-server/benches/phase5_protocol/metadata.rs",
        "xtask/src/perf_gate/evidence.rs",
    ] {
        assert!(
            !tracked_source(tracked, path).contains("Deserialize<'de> for ReproducibilityMetadata"),
            "{path} must keep the derived deserializer"
        );
    }
}

fn assert_slice8k_terminal_closure(tracked: &[(String, String)]) {
    // The selected implementation is a crate-private module, so its ordinary items are unreachable
    // from outside the crate. Two item kinds escape that privacy and are still read there: exported
    // macros (hoisted to the crate root) and impls whose self type is not one of the module's own
    // crate-private types. The only exempt impl on an external engine type is the reviewed
    // `PointRead for redb::WriteTransaction`, whose trait is crate-private.
    let kv_source = tracked_source(tracked, "crates/grax-storage/src/kv/mod.rs");
    assert_eq!(kv_source.matches("pub(crate) mod redb;").count(), 1);
    assert!(!kv_source.contains("pub mod redb") && !kv_source.contains("pub use redb"));
    assert_eq!(
        tracked_source(tracked, "crates/grax-storage/src/kv/point.rs")
            .matches("pub(crate) trait PointRead {")
            .count(),
        1,
        "the exempted engine-type impl implements a crate-private trait"
    );
    let kv_redb_dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src/kv/redb");
    let engine_crate = redb_local_key_for("grax-storage");
    let mut kv_redb_types = std::collections::BTreeSet::new();
    for (crate_name, entries) in product_crate_entry_files() {
        if crate_name != "grax-storage" {
            continue;
        }
        for entry in &entries {
            walk_product_module_graph(entry, &mut |file, _cfg_test, item| {
                if file.starts_with(&kv_redb_dir) {
                    if let syn::Item::Struct(syn::ItemStruct { ident, .. })
                    | syn::Item::Enum(syn::ItemEnum { ident, .. })
                    | syn::Item::Union(syn::ItemUnion { ident, .. }) = item
                    {
                        kv_redb_types.insert(ident.to_string());
                    }
                }
            });
        }
    }
    let escapes_kv_redb = |item: &syn::Item| match item {
        syn::Item::Macro(item) => item
            .attrs
            .iter()
            .any(|attr| attr.path().is_ident("macro_export")),
        syn::Item::Impl(item) => match &*item.self_ty {
            syn::Type::Path(path) => {
                let segments = path
                    .path
                    .segments
                    .iter()
                    .map(|segment| segment.ident.to_string())
                    .collect::<Vec<_>>();
                let trait_name = item.trait_.as_ref().and_then(|(_, trait_path, _)| {
                    trait_path
                        .segments
                        .last()
                        .map(|segment| segment.ident.to_string())
                });
                if segments.first() == Some(&engine_crate) {
                    // The one reviewed impl of a crate-private trait on the external engine's type.
                    !(trait_name.as_deref() == Some("PointRead")
                        && segments == [engine_crate.as_str(), "WriteTransaction"])
                } else {
                    segments
                        .last()
                        .is_some_and(|last| !kv_redb_types.contains(last))
                }
            }
            _ => true,
        },
        _ => false,
    };
    // Names a kv/redb file binds to the external engine crate or its items: an impl on such a name
    // targets the engine's type under a neutral spelling, so it is reported directly.
    // One set for the whole module tree: a `pub(super)` alias or import in one file is reachable
    // from its siblings, so an impl in any kv/redb file is checked against every engine name.
    let mut bindings = Vec::new();
    let mut extern_renames = Vec::new();
    let mut aliases = Vec::new();
    for (crate_name, entries) in product_crate_entry_files() {
        if crate_name != "grax-storage" {
            continue;
        }
        for entry in &entries {
            walk_product_module_graph(entry, &mut |file, cfg_test, item| {
                if cfg_test || !file.starts_with(&kv_redb_dir) {
                    return;
                }
                match item {
                    syn::Item::Use(item) => {
                        slice8_flatten_use(&item.tree, &mut Vec::new(), &mut bindings)
                    }
                    syn::Item::ExternCrate(item) => {
                        if let Some((_, rename)) = &item.rename {
                            extern_renames.push((item.ident.to_string(), rename.to_string()));
                        }
                    }
                    syn::Item::Type(alias) => {
                        let mut rhs = Slice8Tokens::default();
                        syn::visit::Visit::visit_type(&mut rhs, &alias.ty);
                        aliases.push((alias.ident.to_string(), rhs.idents));
                    }
                    _ => {}
                }
            });
        }
    }
    let engine_names =
        slice8_resolve_engine_names(&bindings, &extern_renames, &aliases, &engine_crate);
    let mut public_offenders = Vec::new();
    for (_crate_name, entries) in product_crate_entry_files() {
        for entry in &entries {
            walk_product_module_graph(entry, &mut |file, cfg_test, item| {
                if !cfg_test && file.starts_with(&kv_redb_dir) {
                    if let Some(name) = slice8_impl_on_engine_alias(item, &engine_names) {
                        public_offenders.push(format!("{}: impl on {name}", file.display()));
                    }
                }
                if !cfg_test && !file.starts_with(&kv_redb_dir) {
                    for name in slice8_public_surface_engine_names(item) {
                        public_offenders.push(format!("{}: {name}", file.display()));
                    }
                } else if !cfg_test && escapes_kv_redb(item) {
                    for name in slice8_escaping_engine_names(item, &engine_names) {
                        public_offenders.push(format!("{}: {name}", file.display()));
                    }
                }
            });
        }
    }
    public_offenders.extend(slice8_engine_named_features(
        &cargo_metadata_packages(),
        &product_packages(),
    ));
    assert!(
        public_offenders.is_empty(),
        "a public product surface names the engine: {public_offenders:?}"
    );
    for fixture in [
        "pub use crate::store::RedbStore as Store;",
        "pub use crate::redb::*;",
        "pub fn open(handle: RedbHandle) {}",
        "pub struct Snapshot { pub redb_view: u8 }",
        "pub enum Backend { Redb }",
        "pub trait Open { fn open(&self) -> RedbHandle; }",
        "pub struct Db; impl Db { pub fn open_redb(&self) {} }",
        "pub enum Handle { Open { redb_handle: u8 } }",
        "pub union Raw { pub redb_word: u64 }",
        "pub trait Store: RedbBackend {}",
        "pub trait Store { type Backend: RedbBackend; }",
        "pub struct Db; impl Db { pub const REDB_PAGE: usize = 4096; }",
        "#[macro_export] macro_rules! open_redb { () => {}; }",
        "extern \"C\" { pub fn redb_open(); }",
        "pub type Store<B = RedbBackend> = B;",
        "pub extern crate backend as redb_backend;",
        "pub struct Db; impl Db { pub type Backend = RedbBackend; }",
        "impl Store for Database { type Backend = redb::Database; }",
        "#[macro_export] macro_rules! open { () => { $crate::redb::open() }; }",
        "pub struct Store<B>(B); impl Store<redb::Database> { pub fn open() {} }",
    ] {
        let parsed = syn::parse_file(fixture).unwrap();
        assert!(
            parsed
                .items
                .iter()
                .any(|item| !slice8_public_surface_engine_names(item).is_empty()),
            "the public-surface check must fire on `{fixture}`"
        );
    }
    for (engine, source, expected) in [
        (
            "redb",
            "use redb::Database as RawDatabase;\npub trait Open {}\nimpl Open for RawDatabase {}",
            "RawDatabase",
        ),
        (
            "redb",
            "use redb as raw;\nimpl crate::Open for raw::Database {}",
            "raw::Database",
        ),
        (
            "redb",
            "use redb::{self as raw};\nimpl crate::Open for raw::Database {}",
            "raw::Database",
        ),
        (
            "engine_renamed",
            "use engine_renamed::Database as D;\nimpl crate::Open for D {}",
            "D",
        ),
    ] {
        let parsed = syn::parse_file(source).unwrap();
        let mut engine_names = std::collections::BTreeSet::new();
        for item in &parsed.items {
            if let syn::Item::Use(item) = item {
                slice8_engine_use_names(&item.tree, engine, false, &mut engine_names);
            }
        }
        assert_eq!(
            parsed
                .items
                .iter()
                .filter_map(|item| slice8_impl_on_engine_alias(item, &engine_names))
                .collect::<Vec<_>>(),
            [expected],
            "an impl on an engine type under a neutral name must be detected: {source}"
        );
    }
    // The resolver and the escaping-surface check together: an escaping item may not name the
    // engine through an import, a chained neutral re-import, an `extern crate` rename, or a
    // reference self type.
    for (source, escaping, alias_impl) in [
        (
            "use redb::ReadableDatabase;\nimpl crate::Database { pub fn leak<T: ReadableDatabase>(&self, _: T) {} }",
            true,
            false,
        ),
        (
            "use redb::ReadableDatabase as A;\nuse self::A as B;\nimpl crate::Database { pub fn leak<T: B>(&self, _: T) {} }",
            true,
            false,
        ),
        (
            "use redb::Database as R;\nimpl crate::Open for &R {}",
            true,
            true,
        ),
        (
            "extern crate redb as raw;\nimpl crate::Open for raw::Database {}",
            true,
            true,
        ),
        (
            "use crate::kv::point::PointRead;\nimpl crate::Database { pub fn open(&self) -> u8 { 0 } }",
            false,
            false,
        ),
    ] {
        let parsed = syn::parse_file(source).unwrap();
        let mut bindings = Vec::new();
        let mut extern_renames = Vec::new();
        for item in &parsed.items {
            match item {
                syn::Item::Use(item) => slice8_flatten_use(&item.tree, &mut Vec::new(), &mut bindings),
                syn::Item::ExternCrate(item) => {
                    if let Some((_, rename)) = &item.rename {
                        extern_renames.push((item.ident.to_string(), rename.to_string()));
                    }
                }
                _ => {}
            }
        }
        let names = slice8_resolve_engine_names(&bindings, &extern_renames, &[], "redb");
        let found_escaping = parsed
            .items
            .iter()
            .any(|item| !slice8_escaping_engine_names(item, &names).is_empty());
        let found_alias_impl = parsed
            .items
            .iter()
            .any(|item| slice8_impl_on_engine_alias(item, &names).is_some());
        assert_eq!(
            (found_escaping, found_alias_impl),
            (escaping, alias_impl),
            "engine-name resolution over `{source}`"
        );
    }
    // Two modules: a sibling's `pub(super)` engine alias, consumed by a qualified impl elsewhere.
    let definitions = syn::parse_file("pub(super) type RawDatabase = redb::Database;").unwrap();
    let parent = syn::parse_file("impl crate::Open for definitions::RawDatabase {}").unwrap();
    let mut cross_module_names = std::collections::BTreeSet::new();
    let cross_module_aliases = definitions
        .items
        .iter()
        .filter_map(|item| match item {
            syn::Item::Type(alias) => {
                let mut rhs = Slice8Tokens::default();
                syn::visit::Visit::visit_type(&mut rhs, &alias.ty);
                Some((alias.ident.to_string(), rhs.idents))
            }
            _ => None,
        })
        .collect::<Vec<_>>();
    slice8_engine_type_aliases(&cross_module_aliases, "redb", &mut cross_module_names);
    assert_eq!(
        parent
            .items
            .iter()
            .filter_map(|item| slice8_impl_on_engine_alias(item, &cross_module_names))
            .collect::<Vec<_>>(),
        ["definitions::RawDatabase"],
        "a sibling module's engine alias must be detected on a qualified impl"
    );
    for (source, expected) in [
        ("type Raw = redb::Database;", vec!["Raw"]),
        ("type Raw<'a> = &'a redb::Database;", vec!["Raw"]),
        ("type Boxed = Box<redb::Database>;", vec!["Boxed"]),
        ("type Pair = (u8, redb::Database);", vec!["Pair"]),
        (
            "type Inner = redb::Database;\ntype Outer = Vec<Inner>;",
            vec!["Inner", "Outer"],
        ),
        ("type Neutral = Box<u8>;", vec![]),
    ] {
        let parsed = syn::parse_file(source).unwrap();
        let aliases = parsed
            .items
            .iter()
            .filter_map(|item| match item {
                syn::Item::Type(alias) => {
                    let mut rhs = Slice8Tokens::default();
                    syn::visit::Visit::visit_type(&mut rhs, &alias.ty);
                    Some((alias.ident.to_string(), rhs.idents))
                }
                _ => None,
            })
            .collect::<Vec<_>>();
        let mut engine_names = std::collections::BTreeSet::new();
        slice8_engine_type_aliases(&aliases, "redb", &mut engine_names);
        assert_eq!(
            engine_names.into_iter().collect::<Vec<_>>(),
            expected,
            "engine type aliases in `{source}`"
        );
    }
    let private = syn::parse_file(
        "pub(crate) struct RedbStore; struct RedbInner; \
         /// Backed by redb.\npub struct Store { inner: RedbInner }",
    )
    .unwrap();
    assert!(private
        .items
        .iter()
        .all(|item| slice8_public_surface_engine_names(item).is_empty()));
    let literal_only = syn::parse_file(
        "#[macro_export] macro_rules! open { () => { panic!(\"no redb here\", r#\"Redb\"#) }; }",
    )
    .unwrap();
    assert!(
        literal_only
            .items
            .iter()
            .all(|item| slice8_public_surface_engine_names(item).is_empty()),
        "string literals inside an exported macro are not identifiers"
    );
    assert!(slice8_names_engine("redb-backend") && !slice8_names_engine("fault-injection"));

    let identity_hits = slice8_engine_identity_hits(
        tracked
            .iter()
            .map(|(path, text)| (path.as_str(), text.as_str())),
    );
    assert!(
        identity_hits.is_empty(),
        "a live surface names a producing engine: {identity_hits:?}"
    );
    for (path, text) in [
        (
            "crates/grax-server/src/health.rs",
            "let storage_engine = \"x\";",
        ),
        (
            "bench/graxbench/src/bin/grax-load.rs",
            "\"storage.grax.engine\": engine,",
        ),
    ] {
        assert!(
            !slice8_engine_identity_hits([(path, text)]).is_empty(),
            "the engine-identity check must fire on {path}"
        );
    }

    let mut expected_compat = std::collections::BTreeMap::new();
    for (path, _, spelling) in SLICE8J_GOVERNED_COMPAT_CASES
        .iter()
        .chain(SLICE8K_GOVERNED_COMPAT_CASES.iter())
    {
        *expected_compat.entry((*path, *spelling)).or_insert(0) += 1;
    }
    let derived_compat = derive_slice8_naming_inventory(tracked)
        .into_iter()
        .filter(|((_, _, class), _)| class == "governed-schema-compat")
        .map(|((path, spelling, _), count)| ((path, spelling), count))
        .collect::<std::collections::BTreeMap<_, _>>();
    assert_eq!(
        derived_compat
            .iter()
            .map(|((path, spelling), count)| ((path.as_str(), spelling.as_str()), *count))
            .collect::<std::collections::BTreeMap<_, _>>(),
        expected_compat,
        "the governed compatibility rows are exactly the Slice 8j and 8k sets"
    );
    for (path, line, spelling) in SLICE8K_GOVERNED_COMPAT_CASES {
        assert_eq!(
            tracked_source(tracked, path)
                .lines()
                .filter(|candidate| candidate.trim() == line)
                .count(),
            1,
            "{path}: exact compatibility line `{line}`"
        );
        assert_eq!(
            classify_slice8_redb_occurrence(path, line, spelling),
            "governed-schema-compat"
        );
    }
    for (path, line, spelling) in [
        (
            "crates/grax/src/config.rs",
            "pub redb_cache_bytes: usize,",
            "redb_cache_bytes",
        ),
        (
            "crates/grax-server/src/health.rs",
            "\"redb_cache_bytes\": cache,",
            "redb_cache_bytes",
        ),
        (
            "crates/grax-wire/src/lib.rs",
            "pub redb_cache_bytes: u64,",
            "redb_cache_bytes",
        ),
        (
            "xtask/src/perf_gate/evidence.rs",
            "let redb_cache_bytes = 1;",
            "redb_cache_bytes",
        ),
        (
            "xtask/src/perf_gate/new_reader.rs",
            "#[serde(alias = \"redb_cache_bytes\")]",
            "redb_cache_bytes",
        ),
        (
            "crates/grax-storage/src/kv/redb/mod.rs",
            "let redb_cache_bytes = 1;",
            "redb_cache_bytes",
        ),
        (
            "crates/grax-storage/Cargo.toml",
            "redb_cache_bytes = 1",
            "redb_cache_bytes",
        ),
        (
            "xtask/src/perf_gate/witness_metadata.rs",
            "let raw_redb_cache_bytes = 1;",
            "raw_redb_cache_bytes",
        ),
    ] {
        assert!(
            std::panic::catch_unwind(|| classify_slice8_redb_occurrence(path, line, spelling))
                .is_err(),
            "a new live `{spelling}` in {path} must fail closed"
        );
    }

    let mechanisms = slice8_compat_mechanisms(
        tracked
            .iter()
            .map(|(path, text)| (path.as_str(), text.as_str())),
    );
    let mut expected_mechanisms = SLICE8_GOVERNED_COMPAT_MECHANISMS
        .iter()
        .chain(SLICE8_UNRELATED_ALIAS_TABLES.iter())
        .chain(SLICE8_REVIEWED_SERDE_DECODERS.iter())
        .map(|mechanism| (*mechanism).to_owned())
        .collect::<Vec<_>>();
    expected_mechanisms.sort();
    assert_eq!(
        mechanisms, expected_mechanisms,
        "the live compatibility mechanisms are exactly the governed set, the unrelated table, and \
         the reviewed pre-existing decoders"
    );
    for (path, text) in [
        (
            "crates/grax-server/benches/phase5_protocol/metadata.rs",
            "struct M {\n    #[serde(alias = \"cache_bytes\")]\n    store_cache_bytes: usize,\n}",
        ),
        (
            "crates/grax/src/config.rs",
            "struct C {\n    #[serde(rename = \"cache\", alias = \"cache_size\")]\n    cache: usize,\n}",
        ),
        (
            "xtask/src/perf_gate/new_reader.rs",
            "#[derive(Deserialize)]\n#[serde(untagged)]\nenum Cache { Now(u64), Then { size: u64 } }",
        ),
        (
            "xtask/src/perf_gate/new_reader.rs",
            "impl<'de> Deserialize<'de> for Cache { fn deserialize<D>(d: D) -> Result<Self, D::Error> { todo!() } }",
        ),
        (
            "crates/grax/src/config.rs",
            "struct C { #[serde(deserialize_with = \"either_name\")] cache: u64 }",
        ),
        (
            "xtask/src/perf_gate/new_reader.rs",
            "#[cfg_attr(feature = \"compat\", serde(untagged))]\nenum Cache { Now(u64), Then(u64) }",
        ),
        (
            "xtask/src/perf_gate/new_reader.rs",
            "#[cfg_attr(feature = \"serde\", serde(untagged))]\nenum Cache { Now(u64), Then(u64) }",
        ),
        (
            "xtask/src/perf_gate/codec_names.rs",
            "pub(crate) use serde::{Deserialize as Decode, Deserializer as De};",
        ),
        (
            "xtask/src/perf_gate/new_reader.rs",
            "struct C { #[cfg_attr(feature = \"serde\", serde(default))] cache: u64 }",
        ),
        (
            "xtask/src/perf_gate/new_reader.rs",
            "struct C { #[cfg_attr(all(unix, feature = \"serde\"), cfg_attr(test, serde(alias = \"cache_size\")))] cache: u64 }",
        ),

        (
            "xtask/src/perf_gate/new_reader.rs",
            "use serde::Deserialize as Decode;\nimpl<'de> Decode<'de> for Cache { fn deserialize<D>(d: D) -> Result<Self, D::Error> { todo!() } }",
        ),
        (
            "xtask/src/perf_gate/new_reader.rs",
            "use serde::{de::Deserialize as Decode};\nimpl<'de> Decode<'de> for Cache {}",
        ),
        (
            "xtask/src/perf_gate/new_reader.rs",
            "mod inner {\n    use serde::Deserialize as Decode;\n    impl<'de> Decode<'de> for Cache {}\n}",
        ),
        (
            "xtask/src/perf_gate/new_reader.rs",
            "use serde as s;\nuse s::Deserialize as Decode;\nimpl<'de> Decode<'de> for Cache {}",
        ),
        (
            "crates/grax-wire/src/new_dto.rs",
            "struct Old { #[serde(default)] added_later: u64 }",
        ),
        ("bench/py/new_reader.py", "CACHE_ALIASES = {\"a\": \"b\"}"),
        ("bench/py/new_reader.py", "LEGACY_KEYS = (\"a\",)"),
        (
            "bench/py/new_reader.py",
            "L2_FIELD_ALIASES: dict[str, str] = {}",
        ),
        ("bench/py/new_reader.py", "def f():\n    L2_FIELD_ALIASES = {}"),
        ("bench/py/new_reader.py", "L2_FIELD_ALIASES[\"cache\"] = \"size\""),
        ("bench/py/new_reader.py", "L2_FIELD_ALIASES |= {\"cache\": \"size\"}"),
        ("bench/py/new_reader.py", "L2_FIELD_ALIASES.update(cache=\"size\")"),
        ("bench/py/new_reader.py", "x = 1; MEMORY_CACHE_ALIAS += (\"cache\",)"),
        (
            "bench/py/new_reader.py",
            "L2_FIELD_ALIASES[\n    \"store_cache_mib\"\n] = \"cache_size\"",
        ),
        (
            "bench/py/new_reader.py",
            "LEGACY_SUPPLEMENTAL_FACTS[\"a\"][\"b\"] = 1",
        ),
        (
            "crates/grax-server/benches/phase5_protocol/metadata.rs",
            "struct M {\n    #[cfg_attr(feature = \"compat\", serde(alias = \"cache_size\"))]\n    store_cache_bytes: usize,\n}",
        ),
    ] {
        assert!(
            !slice8_compat_mechanisms([(path, text)]).is_empty(),
            "the mechanism inventory must detect `{text}` in {path}"
        );
    }
    for read_only in [
        "if LEGACY_KEYS == 1:",
        "names = (field, L2_FIELD_ALIASES[field]) if field in L2_FIELD_ALIASES else (field,)",
        "for canonical, legacy in RESULT_FIELD_ALIASES:",
    ] {
        assert!(
            slice8_compat_mechanisms([("bench/py/x.py", read_only)]).is_empty(),
            "`{read_only}` only reads a table"
        );
    }
    let duplicate = "L2_FIELD_ALIASES = {}\nL2_FIELD_ALIASES = {}";
    assert_eq!(
        slice8_compat_mechanisms([("bench/py/x.py", duplicate)]).len(),
        2,
        "a redefinition keeps its multiplicity"
    );
    for package in cargo_metadata_packages() {
        for dependency in package["dependencies"].as_array().into_iter().flatten() {
            assert!(
                dependency["name"] != "serde" || dependency["rename"].is_null(),
                "{} renames serde, which the Deserialize-import resolution does not follow",
                package["name"]
            );
        }
    }
    let feature_fixture = serde_json::json!([
        {"name": "grax-storage", "features": {"redb-backend": [], "fault-injection": []}},
        {"name": "graxbench", "features": {"redb": []}},
    ]);
    assert_eq!(
        slice8_engine_named_features(feature_fixture.as_array().unwrap(), &["grax-storage"]),
        ["grax-storage feature redb-backend"]
    );
    assert_block(
        "bench/py/r16_package.py",
        tracked_source(tracked, "bench/py/r16_package.py"),
        &[
            "RESULT_FIELD_ALIASES = ((\"store_logical_bytes\", \"redb_stored_bytes\"),",
            "                        (\"store_physical_bytes\", \"store_file_bytes\"))",
            "MEMORY_CACHE_ALIAS = (\"store_cache_mib\", \"redb_cache_mib\")",
        ],
    );
    assert_block(
        "bench/py/assemble_report_artifact.py",
        tracked_source(tracked, "bench/py/assemble_report_artifact.py"),
        &[
            "L2_FIELD_ALIASES = {",
            "    \"store_logical_bytes\": \"redb_stored_bytes\",",
            "    \"store_physical_bytes\": \"store_file_bytes\",",
            "}",
        ],
    );
    assert_block(
        "bench/py/report_artifact.py",
        tracked_source(tracked, "bench/py/report_artifact.py"),
        &[
            "LEGACY_SUPPLEMENTAL_FACTS = {",
            "    \"storage.grax.file_bytes\": (\"storage.grax.physical_bytes\", {",
            "        \"label\": \"Grax on-disk file bytes\", \"note\": \"allocated file footprint\"}),",
            "    \"storage.grax.live_bytes\": (\"storage.grax.logical_bytes\", {",
            "        \"label\": \"Grax live bytes\", \"note\": \"live-data footprint\"}),",
            "}",
        ],
    );

    let checker = tracked_source(tracked, SLICE8_NAMING_CHECKER_PATH);
    assert_block(
        SLICE8_NAMING_CHECKER_PATH,
        checker,
        &[
            "const SLICE8K_GOVERNED_COMPAT_CASES: [(&str, &str, &str); 4] = [",
            "    (",
            "        \"crates/grax-server/benches/phase5_protocol/metadata.rs\",",
            "        \"#[serde(alias = \\\"redb_cache_bytes\\\")]\",",
            "        \"redb_cache_bytes\",",
            "    ),",
            "    (",
            "        \"crates/grax-server/tests/phase5_protocol.rs\",",
            "        \"const LEGACY_CACHE_KEY: &str = \\\"redb_cache_bytes\\\";\",",
            "        \"redb_cache_bytes\",",
            "    ),",
            "    (",
            "        \"xtask/src/perf_gate/evidence.rs\",",
            "        \"#[serde(alias = \\\"redb_cache_bytes\\\")]\",",
            "        \"redb_cache_bytes\",",
            "    ),",
            "    (",
            "        \"xtask/src/perf_gate/evidence.rs\",",
            "        \"const LEGACY_CACHE_KEY: &str = \\\"redb_cache_bytes\\\";\",",
            "        \"redb_cache_bytes\",",
            "    ),",
            "];",
        ],
    );
    assert_block(
        SLICE8_NAMING_CHECKER_PATH,
        checker,
        &[
            "const SLICE8J_GOVERNED_NON_REDB_ALIASES: [(&str, &str, usize); 4] = [",
            "    (",
            "        \"bench/py/assemble_report_artifact.py\",",
            "        \"store_file_bytes\",",
            "        1,",
            "    ),",
            "    (\"bench/py/r16_package.py\", \"store_file_bytes\", 1),",
            "    (\"bench/py/report_artifact.py\", \"storage.grax.file_bytes\", 1),",
            "    (\"bench/py/report_artifact.py\", \"storage.grax.live_bytes\", 1),",
            "];",
        ],
    );
    assert_block(
        SLICE8_NAMING_CHECKER_PATH,
        checker,
        &[
            "/// The Slice 8 compatibility removal trigger for RD-014's one-release interval. It stays `None` until",
            "/// the first released Grax version that contains the Slice 8 canonical benchmark names, which is",
            "/// then recorded here; before the next release the complete governed compatibility inventory is",
            "/// removed together -- legacy emission, reader aliases, report-ID aliases, compatibility fixtures,",
            "/// and all four governed sets. Stated assumption: the workspace package version, which this",
            "/// crate inherits, is Grax's release identity.",
            "const SLICE8_COMPAT_FIRST_RELEASE: Option<&str> = None;",
        ],
    );
    assert_block(
        SLICE8_NAMING_CHECKER_PATH,
        checker,
        &[
            "fn assert_slice8_compat_removal_trigger() {",
            "    let version = env!(\"CARGO_PKG_VERSION\");",
            "    let governed = [",
            "        SLICE8J_GOVERNED_COMPAT_CASES.len(),",
            "        SLICE8K_GOVERNED_COMPAT_CASES.len(),",
            "        SLICE8J_GOVERNED_NON_REDB_ALIASES.len(),",
            "        SLICE8_GOVERNED_COMPAT_MECHANISMS.len(),",
            "    ]",
            "    .iter()",
            "    .sum::<usize>();",
            "    if let Err(message) =",
            "        slice8_compat_trigger_decision(version, SLICE8_COMPAT_FIRST_RELEASE, governed)",
            "    {",
            "        panic!(\"{message}\");",
            "    }",
            "}",
        ],
    );
    assert_block(
        SLICE8_NAMING_CHECKER_PATH,
        checker,
        &[
            "fn slice8_compat_trigger_decision(",
            "    version: &str,",
            "    first_release: Option<&str>,",
            "    governed: usize,",
            ") -> Result<(), String> {",
            "    match first_release {",
            "        None if version == \"0.1.0\" => Ok(()),",
            "        None => Err(format!(",
            "            \"a released version exists: record it as SLICE8_COMPAT_FIRST_RELEASE (version {version})\"",
            "        )),",
            "        Some(first_release) if version == first_release || governed == 0 => Ok(()),",
            "        Some(first_release) => Err(format!(",
            "            \"version {version} differs from the recorded first release {first_release}: remove the \\",
            "             complete governed compatibility inventory\"",
            "        )),",
            "    }",
            "}",
        ],
    );
    assert_block(
        SLICE8_NAMING_CHECKER_PATH,
        checker,
        &[
            "const SLICE8_GOVERNED_COMPAT_MECHANISMS: [&str; 6] = [",
            "    \"bench/py/assemble_report_artifact.py: python table L2_FIELD_ALIASES\",",
            "    \"bench/py/r16_package.py: python table MEMORY_CACHE_ALIAS\",",
            "    \"bench/py/r16_package.py: python table RESULT_FIELD_ALIASES\",",
            "    \"bench/py/report_artifact.py: python table LEGACY_SUPPLEMENTAL_FACTS\",",
            "    \"crates/grax-server/benches/phase5_protocol/metadata.rs: serde alias \\\"redb_cache_bytes\\\"\",",
            "    \"xtask/src/perf_gate/evidence.rs: serde alias \\\"redb_cache_bytes\\\"\",",
            "];",
        ],
    );
    assert_block(
        SLICE8_NAMING_CHECKER_PATH,
        checker,
        &[
            "const SLICE8_UNRELATED_ALIAS_TABLES: [&str; 1] =",
            "    [\"bench/py/r16_package.py: python table SOURCE_ALIASES\"];",
        ],
    );
    assert_block(
        SLICE8_NAMING_CHECKER_PATH,
        checker,
        &[
            "const SLICE8_REVIEWED_SERDE_DECODERS: [&str; 32] = [",
            "    \"bench/graxbench/tests/phase6b_diff.rs: serde flatten\",",
            "    \"crates/grax-storage/src/record.rs: hand-written Deserialize for BorrowedKey\",",
            "    \"crates/grax-storage/src/record.rs: hand-written Deserialize for BytesLen\",",
            "    \"crates/grax-storage/src/record.rs: hand-written Deserialize for ConsumeBool\",",
            "    \"crates/grax-storage/src/record.rs: hand-written Deserialize for ConsumeF64\",",
            "    \"crates/grax-storage/src/record.rs: hand-written Deserialize for ConsumeI64\",",
            "    \"crates/grax-storage/src/record.rs: hand-written Deserialize for EdgeExtra\",",
            "    \"crates/grax-storage/src/record.rs: hand-written Deserialize for LabelsExtra\",",
            "    \"crates/grax-storage/src/record.rs: hand-written Deserialize for ListExtra\",",
            "    \"crates/grax-storage/src/record.rs: hand-written Deserialize for NodeExtra\",",
            "    \"crates/grax-storage/src/record.rs: hand-written Deserialize for PropsExtra\",",
            "    \"crates/grax-storage/src/record.rs: hand-written Deserialize for StrLen\",",
            "    \"crates/grax-storage/src/record.rs: hand-written Deserialize for ValueExtra\",",
            "    \"crates/grax-storage/src/record.rs: hand-written Deserialize for ValueMapExtra\",",
            "    \"crates/grax-storage/src/record.rs: hand-written Deserialize for VariantIdx\",",
            "    \"crates/grax-wire/src/cell.rs: hand-written Deserialize for RawJson\",",
            "    \"crates/grax-wire/src/cell.rs: hand-written Deserialize for WireCell\",",
            "    \"crates/grax-wire/src/codec.rs: serde default\",",
            "    \"crates/grax-wire/src/dto.rs: hand-written Deserialize for WireCapabilityAdvertisement\",",
            "    \"crates/grax-wire/src/dto.rs: hand-written Deserialize for WireCapabilityId\",",
            "    \"crates/grax-wire/src/dto.rs: hand-written Deserialize for WireCapabilityMetadata\",",
            "    \"crates/grax-wire/src/dto.rs: hand-written Deserialize for WireControlMetadata\",",
            "    \"crates/grax-wire/src/dto.rs: hand-written Deserialize for WireNdjsonRecord\",",
            "    \"crates/grax-wire/src/dto.rs: hand-written Deserialize for WireQueryHandle\",",
            "    \"crates/grax-wire/src/dto.rs: hand-written Deserialize for WireResponseBody\",",
            "    \"crates/grax-wire/src/dto.rs: serde default\",",
            "    \"crates/grax-wire/src/dto.rs: serde default\",",
            "    \"crates/grax-wire/src/plan.rs: hand-written Deserialize for WirePlanDocument\",",
            "    \"crates/grax-wire/src/plan.rs: serde deserialize_with\",",
            "    \"crates/grax-wire/src/value.rs: hand-written Deserialize for WireValue\",",
            "    \"xtask/src/coverage_qualifier/artifact.rs: serde default\",",
            "    \"xtask/src/coverage_qualifier/artifact.rs: serde default\",",
            "];",
        ],
    );
    assert_slice8k_governed_ingress_pins(tracked);
    assert_slice8_compat_removal_trigger();
}

const PRODUCT_LAYER_ORDER: [&[&str]; 7] = [
    &["grax-core"],
    &["grax-wire", "grax-storage"],
    &["grax-topology"],
    &["grax-traverse", "grax-index"],
    &["grax-query"],
    &["grax", "grax-import"],
    &["grax-server", "grax-cli"],
];

const NON_SHIPPING_PACKAGES: [&str; 3] = ["grax-testkit", "xtask", "graxbench"];

const KNOWN_MACRO_INVOCATIONS: &[&str] = &[
    "all_wire_error_codes_exhaustive",
    "apply",
    "assert",
    "assert_eq",
    "assert_ne",
    "assert_not_impl",
    "assert_ranges",
    "borrowed",
    "cfg",
    "concat",
    "debug",
    "debug_assert",
    "debug_assert_eq",
    "env",
    "eprint",
    "eprintln",
    "event",
    "fixed8",
    "format",
    "format_args",
    "id_newtype",
    "include",
    "include_bytes",
    "include_str",
    "info",
    "info_span",
    "insert",
    "insert_fixture",
    "join",
    "json",
    "matches",
    "open",
    "open_extended",
    "panic",
    "params",
    "pin",
    "prior",
    "prop_oneof",
    "proptest",
    "scalar",
    "schema_registry",
    "select",
    "stored_bytes",
    "thread_local",
    "unimplemented",
    "unreachable",
    "utf8",
    "vec",
    "warn",
    "write",
    "writeln",
];

/// `Plan`'s default topology parameter in `grax-traverse`'s `builder.rs`.
const PLAN_DEFAULT_TOPOLOGY_PIN: &str = "T: PlanTopology + ?Sized = StoreProductTopology<SnapshotRead>";
