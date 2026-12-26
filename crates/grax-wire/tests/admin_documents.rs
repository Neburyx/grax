//! Criterion 3: the admin and enumeration documents (spec :379-537), their strict decoders, and the
//! U-35 stamping split.

use grax_wire::WIRE_VERSION;
use grax_wire::{
    decode_error_response, decode_index_ddl_request, decode_index_job, decode_index_list,
    decode_response, decode_schema_response, from_json, to_json, WireError, WireIndexDdlRequest,
    WireIndexDescriptor, WireIndexJob, WireIndexJobState, WireIndexList, WireIndexState,
    WireJobKind, WireSchemaResponse, WireVersion,
};

/// spec :384.
const SPEC_REQUEST: &str = r#"{"label":"Person","property":"name","format_version":3}"#;

/// spec :425.
const SPEC_JOB: &str = r#"{"format_version":3,"job_id":0,"kind":"create","index_id":0,"generation":0,"label":"Person","property":"name","state":"online","progress":"3"}"#;

/// spec :486.
const SPEC_LIST: &str = r#"{"format_version":3,"indexes":[{"label":"Person","property":"name","index_id":0,"generation":0,"state":"online"}]}"#;

/// spec :517.
const SPEC_SCHEMA: &str = r#"{"format_version":3,"labels":["Person"],"relationship_types":["KNOWS"],"property_keys":["name","age"]}"#;

/// spec :537 (an ordinary error response).
const SPEC_ERROR: &str =
    r#"{"format_version":3,"code":"SYNTAX_ERROR","message":"The statement is not valid."}"#;

/// spec :409 (the `Ddl` success envelope the DDL wrappers return).
const SPEC_DDL_ENVELOPE: &str = r#"{"format_version":3,"handle":null,"effective_deadline":null,"body":{"kind":"ddl","job_id":0,"index_id":0,"generation":0,"state":"building"}}"#;

fn spec() -> String {
    let path = concat!(env!("CARGO_MANIFEST_DIR"), "/../../spec/wire-format.md");
    std::fs::read_to_string(path).expect("read spec/wire-format.md")
}

fn request() -> WireIndexDdlRequest {
    WireIndexDdlRequest {
        label: "Person".to_owned(),
        property: "name".to_owned(),
        format_version: WireVersion::CURRENT,
    }
}

fn job(error: Option<&str>, progress: Option<&str>) -> WireIndexJob {
    WireIndexJob {
        format_version: WireVersion::CURRENT,
        job_id: 0,
        kind: WireJobKind::Create,
        index_id: 0,
        generation: 0,
        label: "Person".to_owned(),
        property: "name".to_owned(),
        state: WireIndexJobState::Online,
        error: error.map(str::to_owned),
        progress: progress.map(str::to_owned),
    }
}

fn descriptor(state: WireIndexState) -> WireIndexDescriptor {
    WireIndexDescriptor {
        label: "Person".to_owned(),
        property: "name".to_owned(),
        index_id: 0,
        generation: 0,
        state,
    }
}

fn list(indexes: Vec<WireIndexDescriptor>) -> WireIndexList {
    WireIndexList {
        format_version: WireVersion::CURRENT,
        indexes,
    }
}

fn schema() -> WireSchemaResponse {
    WireSchemaResponse {
        format_version: WireVersion::CURRENT,
        labels: vec!["Person".to_owned()],
        relationship_types: vec!["KNOWS".to_owned()],
        property_keys: vec!["name".to_owned(), "age".to_owned()],
    }
}

/// Every strict decoder under test, by name, reduced to `Ok(())`/`Err` so they can share a table.
type Probe = fn(&[u8]) -> Result<(), WireError>;

const DECODERS: [(&str, Probe); 4] = [
    ("request", |b| decode_index_ddl_request(b).map(drop)),
    ("job", |b| decode_index_job(b).map(drop)),
    ("list", |b| decode_index_list(b).map(drop)),
    ("schema", |b| decode_schema_response(b).map(drop)),
];

fn probe(name: &str) -> Probe {
    DECODERS
        .iter()
        .find(|(n, _)| *n == name)
        .map(|(_, p)| *p)
        .expect("known decoder")
}

fn is_codec<T>(result: &Result<T, WireError>) -> bool {
    matches!(result, Err(WireError::Codec(_)))
}

fn codec_text<T: std::fmt::Debug>(result: Result<T, WireError>) -> String {
    match result {
        Err(WireError::Codec(text)) => text,
        other => panic!("expected Codec, got {other:?}"),
    }
}

/// The end of the JSON value starting at `start`: the first `,`, `}` or `]` outside any string or
/// nested level.
fn value_end(text: &str, start: usize) -> usize {
    let (mut depth, mut in_string, mut escaped) = (0usize, false, false);
    for (at, c) in text[start..].char_indices() {
        if in_string {
            match c {
                _ if escaped => escaped = false,
                '\\' => escaped = true,
                '"' => in_string = false,
                _ => {}
            }
            continue;
        }
        match c {
            '"' => in_string = true,
            '[' | '{' => depth += 1,
            ',' | ']' | '}' if depth == 0 => return start + at,
            ']' | '}' => depth -= 1,
            _ => {}
        }
    }
    panic!("unterminated value")
}

/// Replaces the value of the first `"name":` member of `text`.
fn with_member(text: &str, name: &str, value: &str) -> String {
    let key = format!("\"{name}\":");
    let start = text.find(&key).expect("member present") + key.len();
    let end = value_end(text, start);
    format!("{}{value}{}", &text[..start], &text[end..])
}

/// Removes the first `"name":` member of `text`, with one separating comma.
fn without_member(text: &str, name: &str) -> String {
    let key = format!("\"{name}\":");
    let start = text.find(&key).expect("member present");
    let end = value_end(text, start + key.len());
    if text.as_bytes()[end] == b',' {
        format!("{}{}", &text[..start], &text[end + 1..])
    } else {
        format!("{}{}", text[..start].trim_end_matches(','), &text[end..])
    }
}

#[test]
fn spec_goldens_are_byte_exact() {
    let spec = spec();
    for golden in [SPEC_REQUEST, SPEC_JOB, SPEC_LIST, SPEC_SCHEMA] {
        assert!(spec.contains(golden), "{golden} is not in the spec");
    }

    let job = job(None, Some("3"));
    let list = list(vec![descriptor(WireIndexState::Online)]);
    assert_eq!(to_json(&request()).unwrap(), SPEC_REQUEST);
    assert_eq!(to_json(&job).unwrap(), SPEC_JOB);
    assert_eq!(to_json(&list).unwrap(), SPEC_LIST);
    assert_eq!(to_json(&schema()).unwrap(), SPEC_SCHEMA);

    assert_eq!(
        decode_index_ddl_request(SPEC_REQUEST.as_bytes()).unwrap(),
        request()
    );
    assert_eq!(decode_index_job(SPEC_JOB.as_bytes()).unwrap(), job);
    assert_eq!(decode_index_list(SPEC_LIST.as_bytes()).unwrap(), list);
    assert_eq!(
        decode_schema_response(SPEC_SCHEMA.as_bytes()).unwrap(),
        schema()
    );

    assert_eq!(
        from_json::<WireIndexDdlRequest>(SPEC_REQUEST).unwrap(),
        request()
    );
    assert_eq!(from_json::<WireIndexJob>(SPEC_JOB).unwrap(), job);
    assert_eq!(from_json::<WireIndexList>(SPEC_LIST).unwrap(), list);
    assert_eq!(
        from_json::<WireSchemaResponse>(SPEC_SCHEMA).unwrap(),
        schema()
    );
}

#[test]
fn absent_optionals_are_omitted() {
    let mut failed = job(Some("build failed: disk full"), None);
    failed.state = WireIndexJobState::Failed;
    let bare = job(None, None);
    let both = job(Some("e"), Some("123456789012345"));

    let failed_json = to_json(&failed).unwrap();
    assert!(failed_json.ends_with(r#""state":"failed","error":"build failed: disk full"}"#));
    let bare_json = to_json(&bare).unwrap();
    assert!(bare_json.ends_with(r#""state":"online"}"#));
    let both_json = to_json(&both).unwrap();
    assert!(both_json.ends_with(r#""state":"online","error":"e","progress":"123456789012345"}"#));

    for (value, json) in [(failed, failed_json), (bare, bare_json), (both, both_json)] {
        assert!(!json.contains("null"), "{json}");
        assert_eq!(decode_index_job(json.as_bytes()).unwrap(), value);
    }
}

#[test]
fn null_optionals_are_rejected() {
    let base = to_json(&job(Some("e"), Some("1"))).unwrap();
    for name in ["error", "progress"] {
        let text = with_member(&base, name, "null");
        assert!(is_codec(&decode_index_job(text.as_bytes())), "{text}");
    }
}

#[test]
fn progress_is_a_lossless_canonical_decimal() {
    for progress in ["0", "7", "9007199254740993", "18446744073709551615"] {
        let value = job(None, Some(progress));
        let json = to_json(&value).unwrap();
        assert!(json.contains(&format!(r#""progress":"{progress}""#)));
        assert_eq!(decode_index_job(json.as_bytes()).unwrap(), value);
    }
    let base = to_json(&job(None, Some("1"))).unwrap();
    for bad in [
        "03",
        "00",
        "-1",
        "+1",
        "1e3",
        "1.0",
        "",
        " 1",
        "1 ",
        "0x1",
        "١",
        "18446744073709551616",
        "99999999999999999999999",
    ] {
        let text = with_member(&base, "progress", &format!("\"{bad}\""));
        let error = codec_text(decode_index_job(text.as_bytes()));
        if !bad.trim().is_empty() {
            assert!(!error.contains(bad.trim()), "{error} echoes {bad}");
        }
    }
    for bad in ["3", "3.0", "true", "[]", "{}"] {
        let text = with_member(&base, "progress", bad);
        assert!(is_codec(&decode_index_job(text.as_bytes())), "{text}");
    }
}

#[test]
fn enum_spellings_are_lowercase() {
    for (kind, spelling) in [(WireJobKind::Create, "create"), (WireJobKind::Drop, "drop")] {
        let value = WireIndexJob {
            kind,
            ..job(None, None)
        };
        let json = to_json(&value).unwrap();
        assert!(json.contains(&format!(r#""kind":"{spelling}""#)));
        assert_eq!(decode_index_job(json.as_bytes()).unwrap(), value);
    }
    let job_states = [
        (WireIndexJobState::Building, "building"),
        (WireIndexJobState::Online, "online"),
        (WireIndexJobState::Failed, "failed"),
        (WireIndexJobState::Cancelled, "cancelled"),
        (WireIndexJobState::Dropping, "dropping"),
        (WireIndexJobState::Removed, "removed"),
    ];
    for (state, spelling) in job_states {
        let value = WireIndexJob {
            state,
            ..job(None, None)
        };
        let json = to_json(&value).unwrap();
        assert!(json.contains(&format!(r#""state":"{spelling}""#)));
        assert_eq!(decode_index_job(json.as_bytes()).unwrap(), value);
    }
    let index_states = [
        (WireIndexState::Building, "building"),
        (WireIndexState::Online, "online"),
        (WireIndexState::Failed, "failed"),
        (WireIndexState::Dropping, "dropping"),
    ];
    let value = list(index_states.iter().map(|(s, _)| descriptor(*s)).collect());
    let json = to_json(&value).unwrap();
    for (_, spelling) in index_states {
        assert!(json.contains(&format!(r#""state":"{spelling}"}}"#)));
    }
    assert_eq!(decode_index_list(json.as_bytes()).unwrap(), value);

    let job_json = to_json(&job(None, None)).unwrap();
    for bad in [
        r#""Create""#,
        r#""CREATE""#,
        r#""alter""#,
        r#"{"create":null}"#,
        "0",
        "null",
    ] {
        let text = with_member(&job_json, "kind", bad);
        assert!(is_codec(&decode_index_job(text.as_bytes())), "{text}");
    }
    for bad in [r#""Online""#, r#""live""#, r#"{"online":null}"#, "1"] {
        let text = with_member(&job_json, "state", bad);
        assert!(is_codec(&decode_index_job(text.as_bytes())), "{text}");
        let text = with_member(SPEC_LIST, "state", bad);
        assert!(is_codec(&decode_index_list(text.as_bytes())), "{text}");
    }
    // Job-only states are not index-generation states.
    for job_only in ["cancelled", "removed"] {
        let text = with_member(SPEC_LIST, "state", &format!("\"{job_only}\""));
        assert!(is_codec(&decode_index_list(text.as_bytes())), "{text}");
    }
}

#[test]
fn version_is_checked_before_the_payload() {
    let malformed = [
        ("request", without_member(SPEC_REQUEST, "label")),
        ("job", with_member(SPEC_JOB, "kind", r#""alter""#)),
        (
            "list",
            r#"{"format_version":3,"indexes":[["Person","name",0,0,"online"]]}"#.to_owned(),
        ),
        ("schema", with_member(SPEC_SCHEMA, "labels", "7")),
    ];
    for (name, text) in &malformed {
        let decode = probe(name);
        assert!(is_codec(&decode(text.as_bytes())), "{name}: {text}");
        for version in [1, WIRE_VERSION.0 - 1, u32::MAX] {
            let text = with_member(text, "format_version", &version.to_string());
            assert_eq!(
                decode(text.as_bytes()),
                Err(WireError::UnsupportedVersion),
                "{name}: {text}"
            );
        }
    }
    for golden in [SPEC_REQUEST, SPEC_JOB, SPEC_LIST, SPEC_SCHEMA] {
        for (name, decode) in DECODERS {
            let absent = without_member(golden, "format_version");
            assert!(is_codec(&decode(absent.as_bytes())), "{name}: {absent}");
            let stringly = with_member(golden, "format_version", r#""2""#);
            assert!(is_codec(&decode(stringly.as_bytes())), "{name}");
        }
    }
    for (name, decode) in DECODERS {
        for bad in [
            &b"{ not json"[..],
            b"",
            b"[2]",
            br#"[{"format_version":3}]"#,
            b"null",
            b"\xff",
        ] {
            assert!(is_codec(&decode(bad)), "{name}: {bad:?}");
        }
    }
}

#[test]
fn descriptor_is_a_strict_unversioned_level() {
    let wrap = |descriptor: &str| format!(r#"{{"format_version":3,"indexes":[{descriptor}]}}"#);
    let good =
        r#"{"label":"Person","property":"name","index_id":0,"generation":0,"state":"online"}"#;
    assert!(decode_index_list(wrap(good).as_bytes()).is_ok());

    let versioned = r#"{"format_version":3,"label":"Person","property":"name","index_id":0,"generation":0,"state":"online"}"#;
    let error = codec_text(decode_index_list(wrap(versioned).as_bytes()));
    assert!(!error.contains("format_version"), "{error}");

    let duplicate = r#"{"label":"Person","label":"Other","property":"name","index_id":0,"generation":0,"state":"online"}"#;
    assert_eq!(
        decode_index_list(wrap(duplicate).as_bytes()),
        Err(WireError::DuplicateKey)
    );

    for bad in [
        r#"["Person","name",0,0,"online"]"#.to_owned(),
        "null".to_owned(),
        r#""Person""#.to_owned(),
        with_member(good, "label", r#""Person","extra":1"#),
        without_member(good, "state"),
        without_member(good, "label"),
        with_member(good, "index_id", "-1"),
        with_member(good, "generation", "4294967296"),
        with_member(good, "property", "null"),
    ] {
        assert!(is_codec(&decode_index_list(wrap(&bad).as_bytes())), "{bad}");
    }
}

#[test]
fn members_are_strict_at_every_level() {
    let documents = [
        ("request", SPEC_REQUEST),
        ("job", SPEC_JOB),
        ("list", SPEC_LIST),
        ("schema", SPEC_SCHEMA),
    ];
    for (name, golden) in documents {
        let decode = probe(name);
        assert!(decode(golden.as_bytes()).is_ok(), "{name}");

        let unknown = golden.replacen('{', r#"{"zz_unknown_member":1,"#, 1);
        let error = codec_text(decode(unknown.as_bytes()));
        assert!(!error.contains("zz_unknown_member"), "{error}");

        let repeated = match name {
            "request" | "job" => r#""label":"Other","#,
            "list" => r#""indexes":[],"#,
            _ => r#""labels":[],"#,
        };
        let duplicate = golden.replacen('{', &format!("{{{repeated}"), 1);
        assert_eq!(
            decode(duplicate.as_bytes()),
            Err(WireError::DuplicateKey),
            "{name}"
        );
        // The version probe runs first and reports a repeated `format_version` through serde's
        // derived message, so it is `Codec` rather than `DuplicateKey` (as in W2's decoders).
        let twice = golden.replacen('{', r#"{"format_version":3,"#, 1);
        assert!(is_codec(&decode(twice.as_bytes())), "{name}");

        let top_members: Vec<&str> = match name {
            "request" => vec!["label", "property"],
            "job" => vec![
                "job_id",
                "kind",
                "index_id",
                "generation",
                "label",
                "property",
                "state",
            ],
            "list" => vec!["indexes"],
            _ => vec!["labels", "relationship_types", "property_keys"],
        };
        for member in top_members {
            let missing = without_member(golden, member);
            assert!(is_codec(&decode(missing.as_bytes())), "{name}: {missing}");
        }
    }

    // Members in any order.
    let reordered_request = r#"{"format_version":3,"property":"name","label":"Person"}"#;
    assert_eq!(
        decode_index_ddl_request(reordered_request.as_bytes()).unwrap(),
        request()
    );
    let reordered_job = r#"{"progress":"3","state":"online","property":"name","label":"Person","generation":0,"index_id":0,"kind":"create","job_id":0,"format_version":3}"#;
    assert_eq!(
        decode_index_job(reordered_job.as_bytes()).unwrap(),
        job(None, Some("3"))
    );
    let reordered_list = r#"{"indexes":[{"state":"online","generation":0,"index_id":0,"property":"name","label":"Person"}],"format_version":3}"#;
    assert_eq!(
        decode_index_list(reordered_list.as_bytes()).unwrap(),
        list(vec![descriptor(WireIndexState::Online)])
    );
    let reordered_schema = r#"{"property_keys":["name","age"],"relationship_types":["KNOWS"],"labels":["Person"],"format_version":3}"#;
    assert_eq!(
        decode_schema_response(reordered_schema.as_bytes()).unwrap(),
        schema()
    );

    // Member types.
    for (name, golden, member) in [
        ("request", SPEC_REQUEST, "label"),
        ("request", SPEC_REQUEST, "property"),
        ("job", SPEC_JOB, "label"),
        ("job", SPEC_JOB, "property"),
        ("job", SPEC_JOB, "error"),
    ] {
        let golden = if member == "error" {
            golden.replacen(r#""progress""#, r#""error":"e","progress""#, 1)
        } else {
            golden.to_owned()
        };
        for bad in ["1", "null", "true", "[]", "{}"] {
            let text = with_member(&golden, member, bad);
            assert!(is_codec(&probe(name)(text.as_bytes())), "{text}");
        }
    }
    for member in ["job_id", "index_id", "generation"] {
        for bad in ["-1", "4294967296", "1.0", "1e0", r#""1""#, "null"] {
            let text = with_member(SPEC_JOB, member, bad);
            let error = codec_text(decode_index_job(text.as_bytes()));
            assert!(!error.contains("4294967296"), "{error}");
        }
    }
    assert!(decode_index_job(with_member(SPEC_JOB, "job_id", "4294967295").as_bytes()).is_ok());
    for member in ["labels", "relationship_types", "property_keys"] {
        for bad in [
            "null",
            r#""Person""#,
            "[1]",
            "[null]",
            r#"[["Person"]]"#,
            "{}",
        ] {
            let text = with_member(SPEC_SCHEMA, member, bad);
            assert_ne!(text, SPEC_SCHEMA);
            assert!(is_codec(&decode_schema_response(text.as_bytes())), "{text}");
        }
    }
    let empty = r#"{"format_version":3,"labels":[],"relationship_types":[],"property_keys":[]}"#;
    assert!(decode_schema_response(empty.as_bytes()).is_ok());
    let empty = r#"{"format_version":3,"indexes":[]}"#;
    assert_eq!(decode_index_list(empty.as_bytes()).unwrap(), list(vec![]));
    for bad in ["null", "{}", r#""x""#] {
        let text = format!(r#"{{"format_version":3,"indexes":{bad}}}"#);
        assert!(is_codec(&decode_index_list(text.as_bytes())), "{text}");
    }
}

#[test]
fn held_versions_encode_per_document_kind() {
    let old = WireVersion(1);
    let job = WireIndexJob {
        format_version: old,
        ..job(None, Some("3"))
    };
    let list = WireIndexList {
        format_version: old,
        ..list(vec![descriptor(WireIndexState::Online)])
    };
    let schema = WireSchemaResponse {
        format_version: old,
        ..schema()
    };
    assert_eq!(to_json(&job).unwrap(), SPEC_JOB);
    assert_eq!(to_json(&list).unwrap(), SPEC_LIST);
    assert_eq!(to_json(&schema).unwrap(), SPEC_SCHEMA);

    // A request document encodes what it holds, so a client can send an unsupported version
    // (tests/phase5_gate.rs:9672-9679).
    let future = WireIndexDdlRequest {
        format_version: WireVersion(grax_wire::WIRE_VERSION.0 + 1),
        ..request()
    };
    let json = to_json(&future).unwrap();
    assert_eq!(
        json,
        r#"{"label":"Person","property":"name","format_version":4}"#
    );
    assert_eq!(
        decode_index_ddl_request(json.as_bytes()),
        Err(WireError::UnsupportedVersion)
    );
}

#[test]
fn admin_shapes_are_mutually_exclusive() {
    let documents = [
        ("request", SPEC_REQUEST),
        ("job", SPEC_JOB),
        ("list", SPEC_LIST),
        ("schema", SPEC_SCHEMA),
    ];
    for (own, text) in documents {
        for (name, decode) in DECODERS {
            assert_eq!(
                decode(text.as_bytes()).is_ok(),
                name == own,
                "{name} on {own}"
            );
        }
        assert!(decode_error_response(text.as_bytes()).is_err(), "{own}");
        assert!(decode_response(text.as_bytes()).is_err(), "{own}");
    }
    for foreign in [SPEC_ERROR, SPEC_DDL_ENVELOPE] {
        for (name, decode) in DECODERS {
            assert!(is_codec(&decode(foreign.as_bytes())), "{name} on {foreign}");
        }
    }
    assert!(decode_error_response(SPEC_ERROR.as_bytes()).is_ok());
    assert!(decode_response(SPEC_DDL_ENVELOPE.as_bytes()).is_ok());
}

#[test]
fn lax_derived_decode_accepts_what_strict_refuses() {
    let null_progress = with_member(SPEC_JOB, "progress", "null");
    assert_eq!(
        from_json::<WireIndexJob>(&null_progress).unwrap(),
        job(None, None)
    );
    assert!(is_codec(&decode_index_job(null_progress.as_bytes())));

    let padded = with_member(SPEC_JOB, "progress", r#""03""#);
    assert_eq!(
        from_json::<WireIndexJob>(&padded).unwrap(),
        job(None, Some("03"))
    );
    assert!(is_codec(&decode_index_job(padded.as_bytes())));

    // The lax path does not check the version either (U-21).
    let old = with_member(SPEC_SCHEMA, "format_version", "1");
    assert_eq!(
        from_json::<WireSchemaResponse>(&old)
            .unwrap()
            .format_version,
        WireVersion(1)
    );
}
