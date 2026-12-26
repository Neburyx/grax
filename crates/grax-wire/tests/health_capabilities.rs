//! Criterion 4: the health response and its capability advertisement (spec :260-287), their strict
//! decoders, the `MAX_CAPABILITY_*` bounds, the stored advertisement version (round-1 B1) and the
//! health shapes' exclusivity across every strict decoder (W3 holistic N3).

use grax_wire::WIRE_VERSION;
use std::collections::BTreeMap;

use grax_wire::{
    decode_cancel_request, decode_error_response, decode_health_response, decode_index_ddl_request,
    decode_index_job, decode_index_list, decode_readiness_response, decode_request,
    decode_response, decode_schema_response, decode_terminal_envelope, from_json, to_json,
    WireCapabilityAdvertisement, WireCapabilityEntry, WireCapabilityId, WireCapabilityMetadata,
    WireConditionObserved, WireError, WireHealthResponse, WireMemoryPressure, WireReadiness,
    WireReadinessHold, WireReadinessReason, WireServiceState, WireStorageHealth,
    WireStorageHealthState, WireVersion, MAX_CAPABILITY_ENTRIES, MAX_CAPABILITY_ID_BYTES,
    MAX_CAPABILITY_METADATA_ENTRIES, MAX_CAPABILITY_METADATA_KEY_BYTES,
    MAX_CAPABILITY_METADATA_VALUE_BYTES,
};
use serde_json::Value;

/// The live V2 baseline (spec :267-274).
const BASELINE: [(&str, &[(&str, &str)]); 6] = [
    (
        "cap.v2.buffered_terminal",
        &[("grammar", "terminal-envelope")],
    ),
    (
        "cap.v2.deadline_policy",
        &[("policy", "server-default-and-maximum")],
    ),
    (
        "cap.v2.owner_cancel",
        &[("semantics", "owner-effect-idempotent")],
    ),
    (
        "cap.v2.query_handle",
        &[
            ("entropy", "128-bit-csprng"),
            ("producer", "client"),
            ("server_validation", "canonical-form-only"),
        ],
    ),
    (
        "cap.v2.streaming_terminal",
        &[("grammar", "header-rows-terminal")],
    ),
    ("cap.v2.wire_format", &[("version", "3")]),
];

const BASELINE_JSON: &str = concat!(
    r#"{"format_version":3,"entries":["#,
    r#"{"id":"cap.v2.buffered_terminal","metadata":{"reserved":{"grammar":"terminal-envelope"}}},"#,
    r#"{"id":"cap.v2.deadline_policy","metadata":{"reserved":{"policy":"server-default-and-maximum"}}},"#,
    r#"{"id":"cap.v2.owner_cancel","metadata":{"reserved":{"semantics":"owner-effect-idempotent"}}},"#,
    r#"{"id":"cap.v2.query_handle","metadata":{"reserved":{"entropy":"128-bit-csprng","producer":"client","server_validation":"canonical-form-only"}}},"#,
    r#"{"id":"cap.v2.streaming_terminal","metadata":{"reserved":{"grammar":"header-rows-terminal"}}},"#,
    r#"{"id":"cap.v2.wire_format","metadata":{"reserved":{"version":"3"}}}"#,
    "]}"
);

/// Tier-3 fixture `crates/grax-wire/fixtures/v3/health/capability_populated.json`.
const HEALTH_FIXTURE: &str = r#"{"format_version":3,"state":"running","active_reads":1,"active_writes":0,"read_queue_depth":2,"reserved_bytes":4096,"scheduler_id":7,"config_fingerprint":3735928559,"capabilities":{"format_version":3,"entries":[{"id":"cap.fixture.example","metadata":{"reserved":{"example":"fixture"}}}]},"storage_engine":"rocksdb","schema_version":5,"build_version":"0.1.0","storage_health":{"state":"unknown","observed_state":"healthy","observed_age_ms":9007199254740993,"background_errors":9007199254740993},"memory_pressure":"pressured","readiness":"not_ready","reasons":["storage_unknown","maintenance","stalled","memory_pressure"],"generation":9007199254740993,"holds":[{"reason":"stalled","condition_observed":"unknown","remaining_ms":9007199254740993}]}"#;

const EMPTY_ADVERTISEMENT: &str = r#"{"format_version":3,"entries":[]}"#;

const SENTINEL: &str = "ECHOSENTINEL";

fn id(text: &str) -> WireCapabilityId {
    WireCapabilityId::parse(text).expect("valid id")
}

fn metadata(pairs: &[(&str, &str)]) -> WireCapabilityMetadata {
    WireCapabilityMetadata::new(map(pairs)).expect("bounded metadata")
}

fn map(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
    pairs
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect()
}

fn entry(text: &str, pairs: &[(&str, &str)]) -> WireCapabilityEntry {
    WireCapabilityEntry {
        id: id(text),
        metadata: metadata(pairs),
    }
}

/// An entry whose `id` and `reserved` members are the given raw JSON.
fn entry_json(id: &str, reserved: &str) -> String {
    format!(r#"{{"id":{id},"metadata":{{"reserved":{reserved}}}}}"#)
}

fn quoted(text: &str) -> String {
    format!("\"{text}\"")
}

fn advertisement_json(entries: &[String]) -> String {
    format!(
        r#"{{"format_version":3,"entries":[{}]}}"#,
        entries.join(",")
    )
}

/// A health document at `version` with zero counters and the given raw `capabilities` member
/// (`None` omits it).
fn health_json(version: u32, capabilities: Option<&str>) -> String {
    let mut text = format!(
        r#"{{"format_version":{version},"state":"running","active_reads":0,"active_writes":0,"read_queue_depth":0,"reserved_bytes":0,"scheduler_id":0,"config_fingerprint":0,"storage_engine":"e","schema_version":1,"build_version":"v","storage_health":{{"state":"healthy"}},"memory_pressure":"clear","readiness":"ready","reasons":[],"generation":1,"holds":[]"#
    );
    if let Some(capabilities) = capabilities {
        text.push_str(&format!(r#","capabilities":{capabilities}"#));
    }
    text.push('}');
    text
}

fn health(
    state: WireServiceState,
    capabilities: WireCapabilityAdvertisement,
) -> WireHealthResponse {
    WireHealthResponse {
        format_version: WireVersion::CURRENT,
        state,
        active_reads: 0,
        active_writes: 0,
        read_queue_depth: 0,
        reserved_bytes: 0,
        scheduler_id: 0,
        config_fingerprint: 0,
        capabilities,
        storage_engine: "e".to_owned(),
        schema_version: 1,
        build_version: "v".to_owned(),
        storage_health: WireStorageHealth {
            state: WireStorageHealthState::Healthy,
            observed_state: None,
            observed_age_ms: None,
            background_errors: None,
        },
        memory_pressure: WireMemoryPressure::Clear,
        readiness: WireReadiness::Ready,
        reasons: Vec::new(),
        generation: 1,
        holds: Vec::new(),
    }
}

/// Decodes an advertisement through both strict paths (its own `Deserialize` and embedded in
/// `decode_health_response`), asserting they agree.
fn decode_both(advertisement: &str) -> Result<WireCapabilityAdvertisement, WireError> {
    let direct = from_json::<WireCapabilityAdvertisement>(advertisement);
    let embedded =
        decode_health_response(health_json(WIRE_VERSION.0, Some(advertisement)).as_bytes())
            .map(|h| h.capabilities);
    assert_eq!(direct, embedded, "{advertisement}");
    direct
}

fn baseline() -> WireCapabilityAdvertisement {
    WireCapabilityAdvertisement::new(
        BASELINE
            .iter()
            .rev()
            .map(|(text, pairs)| entry(text, pairs))
            .collect(),
    )
    .expect("baseline advertisement")
}

#[test]
fn v2_baseline_round_trips_byte_exact() {
    let spec = std::fs::read_to_string(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../spec/wire-format.md"
    ))
    .expect("read spec/wire-format.md");
    for (text, pairs) in BASELINE {
        let cells: Vec<String> = pairs.iter().map(|(k, v)| format!("`{k}={v}`")).collect();
        let row = format!("| `{text}` | {} |", cells.join(", "));
        assert!(spec.contains(&row), "spec row missing: {row}");
    }

    let advertisement = baseline();
    assert_eq!(to_json(&advertisement).expect("encode"), BASELINE_JSON);
    assert_eq!(decode_both(BASELINE_JSON), Ok(advertisement.clone()));

    let document = health(WireServiceState::Running, advertisement);
    let text = to_json(&document).expect("encode health");
    assert_eq!(decode_health_response(text.as_bytes()), Ok(document));
}

#[test]
fn shape_matches_r15_evidence() {
    let value: Value = serde_json::from_str(&to_json(&baseline()).expect("encode")).expect("json");
    let object = value.as_object().expect("advertisement object");
    let keys: Vec<&str> = object.keys().map(String::as_str).collect();
    assert_eq!(keys.len(), 2);
    assert!(keys.contains(&"format_version") && keys.contains(&"entries"));
    assert_eq!(object["format_version"], Value::from(3));
    let entries = object["entries"].as_array().expect("entries array");
    assert_eq!(entries.len(), BASELINE.len());
    let mut previous = String::new();
    for entry in entries {
        let entry = entry.as_object().expect("entry object");
        let mut entry_keys: Vec<&str> = entry.keys().map(String::as_str).collect();
        entry_keys.sort_unstable();
        assert_eq!(entry_keys, ["id", "metadata"]);
        let entry_id = entry["id"].as_str().expect("string id").to_owned();
        assert!(entry_id > previous, "ids ascend");
        previous = entry_id;
        let metadata = entry["metadata"].as_object().expect("metadata object");
        assert_eq!(metadata.keys().collect::<Vec<_>>(), ["reserved"]);
        let reserved = metadata["reserved"].as_object().expect("reserved object");
        assert!(reserved.values().all(Value::is_string));
    }
}

#[test]
fn bounds_at_limit_and_one_above() {
    let ids = |count: usize| -> Vec<String> { (0..count).map(|i| format!("cap.{i:03}")).collect() };

    // MAX_CAPABILITY_ENTRIES.
    let at_limit: Vec<_> = ids(MAX_CAPABILITY_ENTRIES)
        .iter()
        .map(|text| entry(text, &[]))
        .collect();
    let advertisement = WireCapabilityAdvertisement::new(at_limit).expect("64 entries");
    let text = to_json(&advertisement).expect("encode");
    assert_eq!(decode_both(&text), Ok(advertisement));
    let over: Vec<_> = ids(MAX_CAPABILITY_ENTRIES + 1)
        .iter()
        .map(|text| entry(text, &[]))
        .collect();
    assert_eq!(
        WireCapabilityAdvertisement::new(over),
        Err(WireError::InvalidMetadata)
    );
    let over_json: Vec<_> = ids(MAX_CAPABILITY_ENTRIES + 1)
        .iter()
        .map(|text| entry_json(&quoted(text), "{}"))
        .collect();
    assert_eq!(
        decode_both(&advertisement_json(&over_json)),
        Err(WireError::InvalidMetadata)
    );
    // The count is checked before any entry is decoded: a malformed entry does not win.
    let mut over_malformed = over_json;
    over_malformed[0] = r#"{"id":"cap.000"}"#.to_owned();
    assert_eq!(
        decode_both(&advertisement_json(&over_malformed)),
        Err(WireError::InvalidMetadata)
    );

    // MAX_CAPABILITY_ID_BYTES.
    let longest = "i".repeat(MAX_CAPABILITY_ID_BYTES);
    assert_eq!(id(&longest).as_str(), longest);
    assert!(decode_both(&advertisement_json(&[entry_json(&quoted(&longest), "{}")])).is_ok());
    let too_long = "i".repeat(MAX_CAPABILITY_ID_BYTES + 1);
    assert_eq!(
        WireCapabilityId::parse(&too_long),
        Err(WireError::InvalidMetadata)
    );
    assert_eq!(
        decode_both(&advertisement_json(&[entry_json(&quoted(&too_long), "{}")])),
        Err(WireError::InvalidMetadata)
    );

    // Metadata entries, key bytes and value bytes, on `new` and on decode.
    let pairs = |count: usize| -> BTreeMap<String, String> {
        (0..count)
            .map(|i| (format!("k{i}"), "v".to_owned()))
            .collect()
    };
    let key = |len: usize| BTreeMap::from([("k".repeat(len), String::new())]);
    let value = |len: usize| BTreeMap::from([("k".to_owned(), "v".repeat(len))]);
    let cases = [
        (pairs(MAX_CAPABILITY_METADATA_ENTRIES), true),
        (pairs(MAX_CAPABILITY_METADATA_ENTRIES + 1), false),
        (key(MAX_CAPABILITY_METADATA_KEY_BYTES), true),
        (key(MAX_CAPABILITY_METADATA_KEY_BYTES + 1), false),
        (value(MAX_CAPABILITY_METADATA_VALUE_BYTES), true),
        (value(MAX_CAPABILITY_METADATA_VALUE_BYTES + 1), false),
    ];
    for (reserved, accepted) in cases {
        let reserved_text = serde_json::to_string(&reserved).expect("encode map");
        let decoded = decode_both(&advertisement_json(&[entry_json(
            &quoted("cap.m"),
            &reserved_text,
        )]));
        match WireCapabilityMetadata::new(reserved.clone()) {
            Ok(built) if accepted => {
                assert_eq!(built.reserved(), &reserved);
                assert_eq!(
                    decoded.expect("decoded at the limit").entries()[0].metadata,
                    built
                );
            }
            other => {
                assert!(!accepted, "{reserved_text}");
                assert_eq!(other, Err(WireError::InvalidMetadata));
                assert_eq!(decoded, Err(WireError::InvalidMetadata), "{reserved_text}");
            }
        }
    }

    // Bytes are counted on the decoded string: escapes are one byte each, `é` two.
    for (raw, accepted) in [
        ("\\u0076".repeat(MAX_CAPABILITY_METADATA_VALUE_BYTES), true),
        (
            "\\u0076".repeat(MAX_CAPABILITY_METADATA_VALUE_BYTES + 1),
            false,
        ),
        ("é".repeat(MAX_CAPABILITY_METADATA_VALUE_BYTES / 2), true),
        (
            "é".repeat(MAX_CAPABILITY_METADATA_VALUE_BYTES / 2 + 1),
            false,
        ),
    ] {
        let reserved = format!(r#"{{"k":"{raw}"}}"#);
        let decoded = decode_both(&advertisement_json(&[entry_json(
            &quoted("cap.m"),
            &reserved,
        )]));
        assert_eq!(decoded.is_ok(), accepted, "{raw}");
        if !accepted {
            assert_eq!(decoded, Err(WireError::InvalidMetadata));
        }
    }
}

#[test]
fn id_grammar_follows_core() {
    for bad in ["", "bad/id", "cap a", "cap.é", "cap\n"] {
        assert_eq!(
            WireCapabilityId::parse(bad),
            Err(WireError::InvalidMetadata),
            "{bad}"
        );
        let text = serde_json::to_string(bad).expect("encode id");
        assert_eq!(
            decode_both(&advertisement_json(&[entry_json(&text, "{}")])),
            Err(WireError::InvalidMetadata),
            "{bad}"
        );
    }
    let good = id("cap.v2.x-y_z");
    assert_eq!(good.as_str(), "cap.v2.x-y_z");
    assert_eq!(to_json(&good).expect("encode"), r#""cap.v2.x-y_z""#);
    assert_eq!(from_json::<WireCapabilityId>(r#""cap.v2.x-y_z""#), Ok(good));
    // An escaped id is the decoded string.
    assert_eq!(from_json::<WireCapabilityId>(r#""cap.a""#), Ok(id("cap.a")));

    for not_a_string in ["1", "null", "true", "{}", r#"["cap.a"]"#] {
        assert_eq!(
            from_json::<WireCapabilityId>(not_a_string),
            Err(WireError::InvalidMetadata),
            "{not_a_string}"
        );
        assert_eq!(
            decode_both(&advertisement_json(&[entry_json(not_a_string, "{}")])),
            Err(WireError::InvalidMetadata),
            "{not_a_string}"
        );
    }

    let texts = ["cap.b", "cap.B", "cap.-", "cap.1", "cap._", "cap.a", "cap"];
    let mut by_id: Vec<WireCapabilityId> = texts.iter().map(|t| id(t)).collect();
    by_id.sort();
    let mut by_bytes = texts.to_vec();
    by_bytes.sort_by(|a, b| a.as_bytes().cmp(b.as_bytes()));
    assert_eq!(
        by_id
            .iter()
            .map(WireCapabilityId::as_str)
            .collect::<Vec<_>>(),
        by_bytes
    );
}

#[test]
fn duplicates_conflicts_and_order() {
    let duplicate = vec![entry("cap.a", &[("k", "v")]), entry("cap.a", &[("k", "v")])];
    let conflicting = vec![entry("cap.a", &[("k", "v")]), entry("cap.a", &[("k", "w")])];
    for entries in [duplicate, conflicting] {
        let mut padded = entries;
        padded.push(entry("cap.b", &[]));
        assert_eq!(
            WireCapabilityAdvertisement::new(padded),
            Err(WireError::InvalidMetadata)
        );
    }
    for second in [r#"{"k":"v"}"#, r#"{"k":"w"}"#] {
        let text = advertisement_json(&[
            entry_json(&quoted("cap.a"), r#"{"k":"v"}"#),
            entry_json(&quoted("cap.a"), second),
        ]);
        assert_eq!(
            decode_both(&text),
            Err(WireError::InvalidMetadata),
            "{text}"
        );
    }

    // `new` sorts; the decoder refuses the same entries out of order, naming no id.
    let first = format!("cap.{SENTINEL}.a");
    let second = format!("cap.{SENTINEL}.b");
    let sorted = WireCapabilityAdvertisement::new(vec![entry(&second, &[]), entry(&first, &[])])
        .expect("sorted on construction");
    let ids: Vec<&str> = sorted.entries().iter().map(|e| e.id.as_str()).collect();
    assert_eq!(ids, [first.as_str(), second.as_str()]);
    assert!(decode_both(&to_json(&sorted).expect("encode")).is_ok());

    let reversed = advertisement_json(&[
        entry_json(&quoted(&second), "{}"),
        entry_json(&quoted(&first), "{}"),
    ]);
    let error = decode_both(&reversed).expect_err("unsorted ids");
    assert_eq!(error, WireError::InvalidMetadata);
    let message = from_json::<WireCapabilityAdvertisement>(&reversed)
        .expect_err("unsorted")
        .to_string();
    assert!(!message.contains(SENTINEL), "{message}");
}

#[test]
fn metadata_map_faults() {
    let single = |reserved: &str| advertisement_json(&[entry_json(&quoted("cap.m"), reserved)]);

    assert_eq!(
        decode_both(&single(r#"{"k":"a","k":"b"}"#)),
        Err(WireError::DuplicateKey)
    );
    for value in ["1", "null", "true", "[]", "{}", r#"{"a":1,"a":2}"#] {
        assert_eq!(
            decode_both(&single(&format!(r#"{{"k":{value}}}"#))),
            Err(WireError::InvalidMetadata),
            "{value}"
        );
        assert_eq!(
            from_json::<WireCapabilityMetadata>(&format!(r#"{{"reserved":{{"k":{value}}}}}"#)),
            Err(WireError::InvalidMetadata),
            "{value}"
        );
    }

    // Unknown siblings of `reserved` are accepted (U-19, U-38).
    let sibling = r#"{"reserved":{"k":"v"},"future":[1,{"x":null}]}"#;
    let expected = metadata(&[("k", "v")]);
    assert_eq!(
        from_json::<WireCapabilityMetadata>(sibling),
        Ok(expected.clone())
    );
    let text = advertisement_json(&[format!(r#"{{"id":"cap.m","metadata":{sibling}}}"#)]);
    assert_eq!(
        decode_both(&text).map(|a| a.entries()[0].metadata.clone()),
        Ok(expected)
    );

    // Empty keys are allowed (U-38, unlike grax-core).
    let empty_key = metadata(&[("", "v")]);
    assert_eq!(
        decode_both(&single(r#"{"":"v"}"#)).map(|a| a.entries()[0].metadata.clone()),
        Ok(empty_key)
    );

    for malformed in [
        "{}",
        r#"{"reserved":null}"#,
        r#"{"reserved":[]}"#,
        r#"{"reserved":[["k","v"]]}"#,
        "[{}]",
        "null",
        r#""x""#,
    ] {
        let text = advertisement_json(&[format!(r#"{{"id":"cap.m","metadata":{malformed}}}"#)]);
        assert!(
            matches!(decode_both(&text), Err(WireError::Codec(_))),
            "{malformed}"
        );
        assert!(
            matches!(
                from_json::<WireCapabilityMetadata>(malformed),
                Err(WireError::Codec(_))
            ),
            "{malformed}"
        );
    }
    assert_eq!(
        from_json::<WireCapabilityMetadata>(r#"{"reserved":{},"reserved":{}}"#),
        Err(WireError::DuplicateKey)
    );
}

#[test]
fn strict_levels() {
    let echo_free = |result: Result<WireCapabilityAdvertisement, WireError>, case: &str| {
        let error = result.expect_err(case);
        assert!(matches!(error, WireError::Codec(_)), "{case}: {error:?}");
        assert!(!error.to_string().contains(SENTINEL), "{case}: {error}");
    };
    let good_entry = entry_json(&quoted("cap.a"), "{}");

    echo_free(
        decode_both(&format!(
            r#"{{"format_version":3,"entries":[],"{SENTINEL}":1}}"#
        )),
        "unknown advertisement member",
    );
    echo_free(
        decode_both(&advertisement_json(&[format!(
            r#"{{"id":"cap.a","metadata":{{"reserved":{{}}}},"{SENTINEL}":1}}"#
        )])),
        "unknown entry member",
    );
    echo_free(decode_both(r#"{"format_version":3}"#), "missing entries");
    echo_free(
        decode_both(&advertisement_json(&[r#"{"id":"cap.a"}"#.to_owned()])),
        "missing metadata",
    );
    echo_free(
        decode_both(&advertisement_json(&[
            r#"{"metadata":{"reserved":{}}}"#.to_owned()
        ])),
        "missing id",
    );
    for entries in ["{}", "null", r#""x""#, "1"] {
        echo_free(
            decode_both(&format!(r#"{{"format_version":3,"entries":{entries}}}"#)),
            entries,
        );
    }
    // The array form at each level.
    echo_free(
        decode_both(&format!("[2,[{good_entry}]]")),
        "advertisement array",
    );
    echo_free(
        decode_both(&advertisement_json(&[
            r#"["cap.a",{"reserved":{}}]"#.to_owned()
        ])),
        "entry array",
    );
    echo_free(
        decode_both(&advertisement_json(&[
            r#"{"id":"cap.a","metadata":[{}]}"#.to_owned()
        ])),
        "metadata array",
    );
    // Repeated members at the advertisement and entry levels.
    assert_eq!(
        decode_both(&format!(
            r#"{{"format_version":3,"entries":[],"entries":[{good_entry}]}}"#
        )),
        Err(WireError::DuplicateKey)
    );
    assert_eq!(
        decode_both(&advertisement_json(&[
            r#"{"id":"cap.a","id":"cap.b","metadata":{"reserved":{}}}"#.to_owned()
        ])),
        Err(WireError::DuplicateKey)
    );
}

#[test]
fn health_fixture_and_states() {
    let fixture = WireHealthResponse {
        format_version: WireVersion::CURRENT,
        state: WireServiceState::Running,
        active_reads: 1,
        active_writes: 0,
        read_queue_depth: 2,
        reserved_bytes: 4096,
        scheduler_id: 7,
        config_fingerprint: 3_735_928_559,
        capabilities: WireCapabilityAdvertisement::new(vec![entry(
            "cap.fixture.example",
            &[("example", "fixture")],
        )])
        .expect("fixture advertisement"),
        storage_engine: "rocksdb".to_owned(),
        schema_version: 5,
        build_version: "0.1.0".to_owned(),
        storage_health: WireStorageHealth {
            state: WireStorageHealthState::Unknown,
            observed_state: Some(WireStorageHealthState::Healthy),
            observed_age_ms: Some(9_007_199_254_740_993),
            background_errors: Some(9_007_199_254_740_993),
        },
        memory_pressure: WireMemoryPressure::Pressured,
        readiness: WireReadiness::NotReady,
        reasons: vec![
            WireReadinessReason::StorageUnknown,
            WireReadinessReason::Maintenance,
            WireReadinessReason::Stalled,
            WireReadinessReason::MemoryPressure,
        ],
        generation: 9_007_199_254_740_993,
        holds: vec![WireReadinessHold {
            reason: WireReadinessReason::Stalled,
            condition_observed: WireConditionObserved::Unknown,
            remaining_ms: 9_007_199_254_740_993,
        }],
    };
    assert_eq!(to_json(&fixture).expect("encode"), HEALTH_FIXTURE);
    assert!(HEALTH_FIXTURE.contains(r#""state":"running""#));
    assert_eq!(
        decode_health_response(HEALTH_FIXTURE.as_bytes()),
        Ok(fixture.clone())
    );
    assert_eq!(from_json::<WireHealthResponse>(HEALTH_FIXTURE), Ok(fixture));

    let states = [
        (WireServiceState::Running, "running"),
        (WireServiceState::Draining, "draining"),
        (WireServiceState::Stopping, "stopping"),
        (WireServiceState::Stopped, "stopped"),
        (WireServiceState::Failed, "failed"),
    ];
    for (state, spelling) in states {
        let document = health(state, WireCapabilityAdvertisement::default());
        let text = to_json(&document).expect("encode");
        assert!(text.contains(&format!(r#""state":"{spelling}""#)), "{text}");
        assert_eq!(decode_health_response(text.as_bytes()), Ok(document));
    }
    let running = health_json(WIRE_VERSION.0, None);
    for bad in [
        r#""Running""#,
        r#""unknown""#,
        r#"{"running":null}"#,
        "1",
        "null",
    ] {
        let text = running.replace(r#""running""#, bad);
        assert!(
            matches!(
                decode_health_response(text.as_bytes()),
                Err(WireError::Codec(_))
            ),
            "{bad}"
        );
    }

    let mut stale = health(
        WireServiceState::Running,
        WireCapabilityAdvertisement::default(),
    );
    stale.format_version = WireVersion(1);
    stale.config_fingerprint = u64::MAX;
    let text = to_json(&stale).expect("encode");
    assert!(text.starts_with(r#"{"format_version":3,"#), "{text}");
    assert!(
        text.contains(r#""config_fingerprint":18446744073709551615,"#),
        "{text}"
    );
    let decoded = decode_health_response(text.as_bytes()).expect("decode");
    assert_eq!(decoded.config_fingerprint, u64::MAX);
    assert_eq!(decoded.format_version, WireVersion::CURRENT);
}

#[test]
fn decode_health_response_checks_versions() {
    let decode = |text: &str| decode_health_response(text.as_bytes());

    for version in [1, WIRE_VERSION.0 - 1, u32::MAX] {
        let malformed = format!(r#"{{"format_version":{version},"state":7,"extra":[]}}"#);
        assert_eq!(decode(&malformed), Err(WireError::UnsupportedVersion));
        assert_eq!(
            decode(&health_json(version, Some("null"))),
            Err(WireError::UnsupportedVersion)
        );
    }

    // The embedded advertisement's own version.
    for version in [1, WIRE_VERSION.0 - 1, WIRE_VERSION.0 + 1, u32::MAX] {
        let nested = format!(r#"{{"format_version":{version},"entries":7}}"#);
        assert_eq!(
            decode(&health_json(WIRE_VERSION.0, Some(&nested))),
            Err(WireError::UnsupportedVersion)
        );
        assert_eq!(
            from_json::<WireHealthResponse>(&health_json(WIRE_VERSION.0, Some(&nested))),
            Err(WireError::UnsupportedVersion)
        );
    }
    assert!(matches!(
        decode(&health_json(WIRE_VERSION.0, Some(r#"{"entries":[]}"#))),
        Err(WireError::Codec(_))
    ));

    // Absent → the empty current advertisement; `null` refused on both paths (N8).
    let absent = decode(&health_json(WIRE_VERSION.0, None)).expect("absent capabilities");
    assert_eq!(absent.capabilities, WireCapabilityAdvertisement::default());
    assert_eq!(
        absent.capabilities,
        WireCapabilityAdvertisement::new(vec![]).expect("empty")
    );
    assert_eq!(
        to_json(&absent.capabilities).expect("encode"),
        EMPTY_ADVERTISEMENT
    );
    for result in [
        decode(&health_json(WIRE_VERSION.0, Some("null"))),
        from_json::<WireHealthResponse>(&health_json(WIRE_VERSION.0, Some("null"))),
    ] {
        assert!(matches!(result, Err(WireError::Codec(_))), "{result:?}");
    }

    // Members.
    let full = health_json(WIRE_VERSION.0, Some(EMPTY_ADVERTISEMENT));
    let extra = full.replacen('{', &format!(r#"{{"{SENTINEL}":1,"#), 1);
    let error = decode(&extra).expect_err("unknown member");
    assert!(matches!(&error, WireError::Codec(m) if !m.contains(SENTINEL)));
    for name in [
        "state",
        "active_reads",
        "active_writes",
        "read_queue_depth",
        "reserved_bytes",
        "scheduler_id",
        "config_fingerprint",
        "storage_engine",
        "schema_version",
        "build_version",
        "storage_health",
        "memory_pressure",
        "readiness",
        "reasons",
        "generation",
        "holds",
    ] {
        let value: Value = serde_json::from_str(&full).expect("json");
        let mut object = value.as_object().expect("object").clone();
        object.remove(name);
        let text = serde_json::to_string(&object).expect("encode");
        assert!(matches!(decode(&text), Err(WireError::Codec(_))), "{name}");
    }
    let repeated = full.replacen(
        r#""state":"running""#,
        r#""state":"running","state":"failed""#,
        1,
    );
    assert_eq!(decode(&repeated), Err(WireError::DuplicateKey));
    assert!(matches!(decode("[2]"), Err(WireError::Codec(_))));
    assert!(matches!(decode("{"), Err(WireError::Codec(_))));
    assert!(matches!(
        decode_health_response(b"\xff"),
        Err(WireError::Codec(_))
    ));

    for counter in ["-1", "1.5", r#""1""#, "18446744073709551616", "null"] {
        let text = full.replacen(
            r#""active_reads":0"#,
            &format!(r#""active_reads":{counter}"#),
            1,
        );
        let error = decode(&text).expect_err(counter);
        assert!(
            matches!(&error, WireError::Codec(m) if !m.contains(counter)),
            "{counter}: {error:?}"
        );
    }
    let members_reversed = format!(
        r#"{{"capabilities":{EMPTY_ADVERTISEMENT},"config_fingerprint":0,"scheduler_id":0,"reserved_bytes":0,"read_queue_depth":0,"active_writes":0,"active_reads":0,"state":"running","format_version":3,"build_version":"v","schema_version":1,"storage_engine":"e","storage_health":{{"state":"healthy"}},"memory_pressure":"clear","readiness":"ready","reasons":[],"generation":1,"holds":[]}}"#
    );
    assert_eq!(decode(&members_reversed), Ok(absent));
}

/// Each identity member, one at a time, in a document that is otherwise good.
#[test]
fn health_identity_members_are_bounded() {
    let decode = |name: &str, value: &str| {
        let full = health_json(WIRE_VERSION.0, None);
        let good = if name == "schema_version" {
            format!(r#""{name}":1"#)
        } else if name == "storage_engine" {
            format!(r#""{name}":"e""#)
        } else {
            format!(r#""{name}":"v""#)
        };
        assert!(full.contains(&good), "{good}");
        decode_health_response(
            full.replacen(&good, &format!(r#""{name}":{value}"#), 1)
                .as_bytes(),
        )
    };
    let text = |bytes: usize| format!(r#""{}""#, "a".repeat(bytes));
    for name in ["storage_engine", "build_version"] {
        for good in [text(1), text(64)] {
            assert!(decode(name, &good).is_ok(), "{name}: {good}");
        }
        for bad in [text(0), text(65), format!(r#""{}""#, "é".repeat(33))] {
            assert_eq!(
                decode(name, &bad),
                Err(WireError::InvalidMetadata),
                "{name}: {bad}"
            );
        }
        for bad in ["null", "1", "true", r#"["a"]"#, r#"{"a":1}"#] {
            assert!(
                matches!(decode(name, bad), Err(WireError::Codec(_))),
                "{name}: {bad}"
            );
        }
    }
    for good in ["1", "5", "4294967295"] {
        assert!(decode("schema_version", good).is_ok(), "{good}");
    }
    assert_eq!(
        decode("schema_version", "0"),
        Err(WireError::InvalidMetadata)
    );
    for bad in ["null", "-1", "1.5", r#""5""#, "4294967296"] {
        assert!(
            matches!(decode("schema_version", bad), Err(WireError::Codec(_))),
            "{bad}"
        );
    }
}

/// `storage_health` and `memory_pressure`, one fault at a time.
/// `readiness`, `reasons` and `generation`, one fault at a time.
#[test]
fn health_readiness_members_are_strict() {
    let full = health_json(WIRE_VERSION.0, None);
    let decode = |old: &str, new: String| {
        assert!(full.contains(old), "{old}");
        decode_health_response(full.replacen(old, &new, 1).as_bytes())
    };
    let verdict = r#""readiness":"ready","reasons":[]"#;
    let with = |readiness: &str, reasons: &str| {
        decode(
            verdict,
            format!(r#""readiness":{readiness},"reasons":{reasons}"#),
        )
    };

    for (readiness, reasons) in [
        (r#""ready""#, "[]"),
        (r#""degraded""#, r#"["scheduler_failing"]"#),
        (r#""not_ready""#, r#"["stalled"]"#),
        (r#""not_ready""#, r#"["stalled","scheduler_failing"]"#),
        (
            r#""not_ready""#,
            r#"["lifecycle_failed","stopped","stopping","draining","storage_failed","write_unavailable","write_check_failing","read_check_failing","storage_unknown","maintenance","writer_stopped","scheduler_stopped","stalled","memory_pressure","scheduler_failing"]"#,
        ),
    ] {
        assert!(with(readiness, reasons).is_ok(), "{readiness} {reasons}");
    }
    // Out of order, repeated, or an answer the list does not give.
    for (readiness, reasons) in [
        (r#""not_ready""#, r#"["memory_pressure","stalled"]"#),
        (r#""not_ready""#, r#"["stalled","stalled"]"#),
        (r#""not_ready""#, "[]"),
        (r#""degraded""#, "[]"),
        (r#""ready""#, r#"["scheduler_failing"]"#),
        (r#""not_ready""#, r#"["scheduler_failing"]"#),
        (r#""ready""#, r#"["draining"]"#),
        (r#""degraded""#, r#"["stalled","scheduler_failing"]"#),
    ] {
        assert_eq!(
            with(readiness, reasons),
            Err(WireError::InvalidMetadata),
            "{readiness} {reasons}"
        );
    }
    for (readiness, reasons) in [
        ("null", "[]"),
        (r#""Ready""#, "[]"),
        ("true", "[]"),
        (r#""ready""#, "null"),
        (r#""ready""#, r#""stalled""#),
        (r#""not_ready""#, "[null]"),
        (
            r#""not_ready""#,
            r#"[{"storage_unknown":null},"memory_pressure"]"#,
        ),
        (r#""not_ready""#, r#"["compacting"]"#),
    ] {
        assert!(
            matches!(with(readiness, reasons), Err(WireError::Codec(_))),
            "{readiness} {reasons}"
        );
    }
    for bad in ["null", "-1", r#""1""#, "1.5"] {
        let changed = decode(r#""generation":1"#, format!(r#""generation":{bad}"#));
        assert!(matches!(changed, Err(WireError::Codec(_))), "{bad}");
    }
}

/// `holds`, one fault at a time.
#[test]
fn health_holds_are_strict() {
    let full = health_json(WIRE_VERSION.0, None).replacen(
        r#""readiness":"ready","reasons":[]"#,
        r#""readiness":"not_ready","reasons":["draining","stalled","memory_pressure"]"#,
        1,
    );
    let with = |holds: &str| {
        let body = full.replacen(r#""holds":[]"#, &format!(r#""holds":{holds}"#), 1);
        decode_health_response(body.as_bytes())
    };
    let entry = |reason: &str| {
        format!(r#"{{"reason":"{reason}","condition_observed":"absent","remaining_ms":1}}"#)
    };
    let (stalled, pressured) = (
        entry("stalled"),
        entry("memory_pressure").replace("absent", "unknown"),
    );

    for holds in [
        "[]".to_owned(),
        format!("[{stalled}]"),
        format!("[{pressured}]"),
        format!("[{stalled},{pressured}]"),
    ] {
        assert!(with(&holds).is_ok(), "{holds}");
    }
    // Out of order, repeated, or a reason that cannot be held.
    for holds in [
        format!("[{pressured},{stalled}]"),
        format!("[{stalled},{stalled}]"),
        format!("[{}]", entry("draining")),
        format!(
            "[{}]",
            stalled.replace(r#""remaining_ms":1"#, r#""remaining_ms":0"#)
        ),
    ] {
        assert_eq!(with(&holds), Err(WireError::InvalidMetadata), "{holds}");
    }
    // A reason the answer does not list.
    let unlisted = health_json(WIRE_VERSION.0, None).replacen(
        r#""holds":[]"#,
        &format!(r#""holds":[{stalled}]"#),
        1,
    );
    assert_eq!(
        decode_health_response(unlisted.as_bytes()),
        Err(WireError::InvalidMetadata)
    );
    for holds in [
        "null".to_owned(),
        "[null]".to_owned(),
        r#"[["stalled","absent",1]]"#.to_owned(),
        stalled.replace(r#""absent""#, r#""present""#),
        stalled.replace(r#""stalled""#, r#"{"stalled":null}"#),
        stalled.replace(r#""stalled""#, r#""compacting""#),
        stalled.replace(r#""absent""#, r#"{"absent":null}"#),
        stalled.replace(r#","remaining_ms":1"#, ""),
        stalled.replace(r#""remaining_ms":1"#, r#""remaining_ms":-1"#),
        stalled.replace(r#""remaining_ms":1"#, r#""remaining_ms":1,"since":1"#),
    ] {
        let holds = if holds.starts_with('{') {
            format!("[{holds}]")
        } else {
            holds
        };
        assert!(matches!(with(&holds), Err(WireError::Codec(_))), "{holds}");
    }
}

/// `GET /ready`: every member is required, and it refuses what the health decoder refuses of the
/// same members.
#[test]
fn readiness_documents_are_strict() {
    let full = concat!(
        r#"{"format_version":3,"readiness":"not_ready","reasons":["stalled"],"#,
        r#""holds":[{"reason":"stalled","condition_observed":"absent","remaining_ms":1}],"#,
        r#""generation":18446744073709551615}"#
    );
    let decode = |old: &str, new: &str| {
        assert!(full.contains(old), "{old}");
        decode_readiness_response(full.replacen(old, new, 1).as_bytes())
    };
    let document = decode_readiness_response(full.as_bytes()).unwrap();
    assert_eq!(document.generation, u64::MAX);
    assert_eq!(to_json(&document).unwrap(), full);

    assert!(matches!(
        decode(r#""format_version":3"#, r#""format_version":2"#),
        Err(WireError::UnsupportedVersion)
    ));
    // An answer the reasons do not give, a hold of nothing listed, and a hold with no time left.
    for (old, new) in [
        (r#""not_ready""#, r#""ready""#),
        (r#"["stalled"]"#, r#"["memory_pressure"]"#),
        (r#"["stalled"]"#, r#"["stalled","stalled"]"#),
        (r#""remaining_ms":1"#, r#""remaining_ms":0"#),
    ] {
        assert_eq!(decode(old, new), Err(WireError::InvalidMetadata), "{new}");
    }
    for (old, new) in [
        (r#""readiness":"not_ready","#, ""),
        (r#""reasons":["stalled"],"#, ""),
        (r#""generation":18446744073709551615"#, r#""since":1"#),
        (
            r#""generation":18446744073709551615"#,
            r#""generation":1,"state":"running""#,
        ),
        (
            r#""generation":18446744073709551615"#,
            r#""generation":18446744073709551616"#,
        ),
        (
            r#""holds":[{"reason":"stalled","condition_observed":"absent","remaining_ms":1}],"#,
            "",
        ),
        (r#"["stalled"]"#, r#"["compacting"]"#),
        (r#""remaining_ms":1"#, r#""remaining_ms":1,"since":1"#),
    ] {
        assert!(
            matches!(decode(old, new), Err(WireError::Codec(_))),
            "{new}"
        );
    }
}

#[test]
fn health_storage_members_are_strict() {
    let full = health_json(WIRE_VERSION.0, None);
    let decode = |old: &str, new: &str| {
        assert!(full.contains(old), "{old}");
        decode_health_response(full.replacen(old, new, 1).as_bytes())
    };
    let storage = r#""storage_health":{"state":"healthy"}"#;
    let with = |body: &str| decode(storage, &format!(r#""storage_health":{body}"#));

    for state in [
        "healthy",
        "stalled",
        "unknown",
        "write_unavailable",
        "failed",
    ] {
        for body in [
            format!(r#"{{"state":"{state}"}}"#),
            format!(r#"{{"state":"{state}","observed_state":"{state}","observed_age_ms":0}}"#),
            format!(
                r#"{{"state":"{state}","observed_state":"{state}","observed_age_ms":1,"background_errors":0}}"#
            ),
        ] {
            assert!(with(&body).is_ok(), "{body}");
        }
    }
    // What a poll read comes together.
    for body in [
        r#"{"state":"healthy","observed_state":"healthy"}"#,
        r#"{"state":"healthy","observed_age_ms":1}"#,
        r#"{"state":"healthy","background_errors":1}"#,
    ] {
        assert_eq!(with(body), Err(WireError::InvalidMetadata), "{body}");
    }
    for body in [
        "null",
        "[]",
        r#""healthy""#,
        "{}",
        r#"{"state":null}"#,
        r#"{"state":"Healthy"}"#,
        r#"{"state":"degraded"}"#,
        r#"{"state":"healthy","extra":1}"#,
        r#"{"state":"healthy","observed_state":null,"observed_age_ms":1}"#,
        r#"{"state":"healthy","observed_state":"healthy","observed_age_ms":null}"#,
        r#"{"state":"healthy","observed_state":"healthy","observed_age_ms":-1}"#,
        r#"{"state":"healthy","observed_state":"healthy","observed_age_ms":"1"}"#,
        r#"{"state":"healthy","observed_state":"healthy","observed_age_ms":1,"background_errors":null}"#,
    ] {
        assert!(matches!(with(body), Err(WireError::Codec(_))), "{body}");
    }
    assert_eq!(
        with(r#"{"state":"healthy","state":"failed"}"#),
        Err(WireError::DuplicateKey)
    );

    let pressure = r#""memory_pressure":"clear""#;
    for good in ["clear", "pressured", "unknown"] {
        let text = format!(r#""memory_pressure":"{good}""#);
        assert!(decode(pressure, &text).is_ok(), "{good}");
    }
    for bad in ["null", "1", r#""Clear""#, r#""normal""#] {
        let text = format!(r#""memory_pressure":{bad}"#);
        assert!(
            matches!(decode(pressure, &text), Err(WireError::Codec(_))),
            "{bad}"
        );
    }
}

#[test]
fn lax_paths_keep_the_strict_advertisement() {
    let absent =
        from_json::<WireHealthResponse>(&health_json(WIRE_VERSION.0, None)).expect("lax decode");
    assert_eq!(absent.capabilities, WireCapabilityAdvertisement::default());

    for version in ["1", "2", "4", r#""3""#] {
        let text = format!(r#"{{"format_version":{version},"entries":[]}}"#);
        assert!(
            from_json::<WireCapabilityAdvertisement>(&text).is_err(),
            "{text}"
        );
    }
    assert_eq!(
        from_json::<WireCapabilityAdvertisement>(r#"{"format_version":1,"entries":[]}"#),
        Err(WireError::UnsupportedVersion)
    );
    assert!(matches!(
        from_json::<WireCapabilityAdvertisement>(r#"{"entries":[]}"#),
        Err(WireError::Codec(_))
    ));
}

#[test]
fn stored_version_is_current() {
    let current = WireVersion::CURRENT;
    assert_eq!(
        WireCapabilityAdvertisement::new(vec![])
            .expect("empty")
            .format_version,
        current
    );
    assert_eq!(
        WireCapabilityAdvertisement::default().format_version,
        current
    );
    assert_eq!(
        decode_health_response(HEALTH_FIXTURE.as_bytes())
            .expect("strict")
            .capabilities
            .format_version,
        current
    );
    assert_eq!(
        from_json::<WireHealthResponse>(HEALTH_FIXTURE)
            .expect("lax")
            .capabilities
            .format_version,
        current
    );
    assert_eq!(
        from_json::<WireCapabilityAdvertisement>(BASELINE_JSON)
            .expect("advertisement")
            .format_version,
        current
    );

    let mut reassigned = baseline();
    reassigned.format_version = WireVersion(1);
    assert_eq!(to_json(&reassigned).expect("encode"), BASELINE_JSON);
}

// -------------------------------------------------------------------------------------------------
// Cross-decoder exclusivity (W3 holistic N3; the counterpart of
// `admin_documents.rs::admin_shapes_are_mutually_exclusive`)
// -------------------------------------------------------------------------------------------------

type Probe = fn(&[u8]) -> bool;

/// Every other strict decoder with one canonical document it accepts.
const OTHER_DECODERS: [(&str, Probe, &str); 9] = [
    (
        "request",
        |b| decode_request(b).is_ok(),
        r#"{"query_handle":"AAECAwQFBgcICQoLDA0ODw","requested_deadline":null,"statement":"RETURN $p","params":{},"mode":"read","framing":"json","format_version":3}"#,
    ),
    // terminal_shell.rs:2310.
    (
        "response",
        |b| decode_response(b).is_ok(),
        r#"{"format_version":3,"handle":null,"effective_deadline":null,"body":{"kind":"rows","columns":["expr"],"rows":[[1]],"stats":{"rows_returned":1}}}"#,
    ),
    // spec :537.
    (
        "error",
        |b| decode_error_response(b).is_ok(),
        r#"{"format_version":3,"code":"SYNTAX_ERROR","message":"The statement is not valid."}"#,
    ),
    // embedded_backend.rs:1280-1281.
    (
        "terminal",
        |b| decode_terminal_envelope(b).is_ok(),
        r#"{"format_version":3,"handle":null,"effective_deadline":null,"body":{"kind":"clean","stats":{"rows_returned":1}}}"#,
    ),
    (
        "cancel",
        |b| decode_cancel_request(b).is_ok(),
        r#"{"format_version":3,"handle":"AAAAAAAAAAAAAAAAAAAAAA","control":{"reserved":{}}}"#,
    ),
    // spec :425, :486, :517 (the rest of `tests/admin_documents.rs`'s goldens).
    (
        "index ddl request",
        |b| decode_index_ddl_request(b).is_ok(),
        r#"{"label":"Person","property":"name","format_version":3}"#,
    ),
    (
        "index job",
        |b| decode_index_job(b).is_ok(),
        r#"{"format_version":3,"job_id":0,"kind":"create","index_id":0,"generation":0,"label":"Person","property":"name","state":"online","progress":"3"}"#,
    ),
    (
        "index list",
        |b| decode_index_list(b).is_ok(),
        r#"{"format_version":3,"indexes":[{"label":"Person","property":"name","index_id":0,"generation":0,"state":"online"}]}"#,
    ),
    (
        "schema",
        |b| decode_schema_response(b).is_ok(),
        r#"{"format_version":3,"labels":["Person"],"relationship_types":["KNOWS"],"property_keys":["name","age"]}"#,
    ),
];

#[test]
fn health_shapes_are_exclusive_across_strict_decoders() {
    // The positive controls: each health shape and each foreign document decodes where it belongs.
    assert!(decode_health_response(HEALTH_FIXTURE.as_bytes()).is_ok());
    assert!(from_json::<WireCapabilityAdvertisement>(BASELINE_JSON).is_ok());
    for (name, decode, own) in OTHER_DECODERS {
        assert!(decode(own.as_bytes()), "{name} accepts its own document");
    }

    for health_shape in [HEALTH_FIXTURE, BASELINE_JSON] {
        for (name, decode, _) in OTHER_DECODERS {
            assert!(!decode(health_shape.as_bytes()), "{name} on {health_shape}");
        }
    }
    assert!(decode_health_response(BASELINE_JSON.as_bytes()).is_err());
    for (name, _, own) in OTHER_DECODERS {
        assert!(
            decode_health_response(own.as_bytes()).is_err(),
            "health on the {name} document"
        );
    }
}
