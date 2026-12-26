//! Criterion 2a: `decode_request` precedence (spec :210-235) and request encoding.

use grax_wire::WIRE_VERSION;
use std::collections::BTreeMap;

use grax_core::ErrorCode;
use grax_wire::{
    decode_request, from_json, to_json, WireCell, WireError, WireExecutionMode,
    WireFramingPreference, WireQueryHandle, WireRequest, WireRequestedDeadline, WireVersion,
    MAX_NESTING_DEPTH, MAX_VALUE_BYTES,
};
use serde_json::{json, Value};

const HANDLE: &str = "AAECAwQFBgcICQoLDA0ODw";

/// A valid request body with `fields` replacing or adding top-level members and the members named
/// in `remove` deleted.
fn body(fields: Value, remove: &[&str]) -> String {
    let mut base = json!({
        "query_handle": HANDLE,
        "requested_deadline": null,
        "statement": "RETURN $p",
        "params": {},
        "mode": "read",
        "framing": "json",
        "format_version": 3,
    });
    let object = base.as_object_mut().expect("object");
    object.extend(fields.as_object().expect("object").clone());
    for name in remove {
        object.remove(*name);
    }
    base.to_string()
}

fn decode(text: &str) -> Result<WireRequest, WireError> {
    decode_request(text.as_bytes())
}

fn is_codec(result: &Result<WireRequest, WireError>) -> bool {
    matches!(result, Err(WireError::Codec(_)))
}

fn nested_list(depth: usize) -> String {
    format!("{}0{}", "[".repeat(depth), "]".repeat(depth))
}

#[test]
fn version_is_checked_before_any_structural_decode() {
    for version in [1, WIRE_VERSION.0 - 1, WIRE_VERSION.0 + 1, u32::MAX] {
        // phase5_gate.rs:614-617: no handle and an unknown tag in params.
        let gate = format!(
            r#"{{"statement":"RETURN 1","params":{{"p":{{"$grax":"unknown","v":0}}}},"mode":"read","framing":"json","format_version":{version}}}"#
        );
        let bodies = [
            gate,
            body(
                json!({"format_version": version, "query_handle": "bad"}),
                &[],
            ),
            body(
                json!({"format_version": version, "requested_deadline": 12345}),
                &[],
            ),
            format!(
                r#"{{"format_version":{version},"query_handle":"{HANDLE}","params":{{"p":1,"p":2}}}}"#
            ),
            body(json!({"format_version": version, "bogus": true}), &[]),
            // Deeper than serde_json's 128-level recursion limit: the probe must not recurse.
            format!(
                r#"{{"format_version":{version},"query_handle":"{HANDLE}","params":{{"p":{}}}}}"#,
                nested_list(200)
            ),
            format!(r#"{{"format_version":{version},"query_handle":"{HANDLE}","query_handle":5}}"#),
        ];
        for text in &bodies {
            assert_eq!(decode(text), Err(WireError::UnsupportedVersion), "{text}");
        }
    }
    assert_eq!(
        WireError::UnsupportedVersion.code(),
        ErrorCode::UnsupportedVersion
    );
}

#[test]
fn syntax_and_probe_failures_are_codec() {
    let big = "x".repeat(2 << 20);
    let texts = [
        "{not valid json".to_owned(),
        // phase5_gate.rs:3808: 3 MiB of `x`.
        "x".repeat(3 << 20),
        // An oversized param in a truncated document: syntax wins over the size preflight.
        format!(r#"{{"format_version":3,"query_handle":"{HANDLE}","params":{{"p":"{big}"}}"#),
        // An unequal version with a syntax error (U-23).
        r#"{"format_version":1,"statement":}"#.to_owned(),
        r#"{"format_version":4} trailing"#.to_owned(),
        body(json!({}), &["format_version"]),
        body(json!({"format_version": null}), &[]),
        body(json!({"format_version": "3"}), &[]),
        body(json!({"format_version": -2}), &[]),
        body(json!({"format_version": 3.0}), &[]),
        body(json!({"format_version": 4_294_967_298_u64}), &[]),
        body(json!({"format_version": [2]}), &[]),
        r#"{"format_version":3,"format_version":3}"#.to_owned(),
        "[2]".to_owned(),
        " \n[2]".to_owned(),
        "2".to_owned(),
        r#""{}""#.to_owned(),
        String::new(),
    ];
    for text in &texts {
        let result = decode(text);
        assert!(
            is_codec(&result),
            "{}: {result:?}",
            &text[..text.len().min(60)]
        );
    }
    let invalid_utf8 = [
        b"{\"format_version\":3,\"statement\":\"".as_slice(),
        &[0xFF, b'"', b'}'],
    ]
    .concat();
    assert!(matches!(
        decode_request(&invalid_utf8),
        Err(WireError::Codec(_))
    ));
    assert_eq!(
        WireError::Codec(String::new()).code(),
        ErrorCode::CodecError
    );
}

#[test]
fn handle_goldens_and_round_trip() {
    // query_registry.rs:967-980.
    let goldens = [
        ([0; 16], "AAAAAAAAAAAAAAAAAAAAAA"),
        ([u8::MAX; 16], "_____________________w"),
        (std::array::from_fn(|i| i as u8), HANDLE),
    ];
    for (bytes, expected) in goldens {
        let handle = WireQueryHandle::from_bytes(bytes);
        assert_eq!(handle.as_str(), expected);
        assert_eq!(handle.as_str().len(), 22);
        let json = to_json(&handle).expect("encode handle");
        assert_eq!(json, format!("\"{expected}\""));
        assert_eq!(from_json::<WireQueryHandle>(&json), Ok(handle.clone()));
        let decoded = decode(&body(json!({"query_handle": expected}), &[])).expect("decode");
        assert_eq!(decoded.query_handle, handle);
    }
}

/// Every rejected handle value, as JSON member text; `None` is a missing member.
fn bad_handles() -> Vec<Option<Value>> {
    let a21 = "A".repeat(21);
    vec![
        None,
        Some(Value::Null),
        Some(json!(5)),
        Some(json!(true)),
        Some(json!([])),
        Some(json!({})),
        Some(json!([[[HANDLE]]])),
        Some(json!(a21.clone())),
        Some(json!(format!("{a21}AA"))),
        // http.rs:3010: the 24-character sentinel.
        Some(json!("S3A_B_ADMISSION_SENTINEL")),
        Some(json!(format!("{}+A", "A".repeat(20)))),
        Some(json!(format!("{}/A", "A".repeat(20)))),
        Some(json!(format!("{}=", "A".repeat(21)))),
        Some(json!(format!("{HANDLE}=="))),
        // phase5_gate.rs:7186: non-zero trailing bits.
        Some(json!(format!("{a21}B"))),
        Some(json!(format!("{}é", "A".repeat(20)))),
        Some(json!("")),
    ]
}

#[test]
fn handle_rejections_are_invalid_query_handle() {
    for handle in bad_handles() {
        let text = match &handle {
            Some(value) => body(json!({"query_handle": value}), &[]),
            None => body(json!({}), &["query_handle"]),
        };
        assert_eq!(decode(&text), Err(WireError::InvalidQueryHandle), "{text}");
        assert_eq!(
            from_json::<WireRequest>(&text),
            Err(WireError::InvalidQueryHandle),
            "lax {text}"
        );
        if let Some(value) = &handle {
            assert_eq!(
                from_json::<WireQueryHandle>(&value.to_string()),
                Err(WireError::InvalidQueryHandle),
                "{value}"
            );
        }
    }
    assert_eq!(
        WireError::InvalidQueryHandle.code(),
        ErrorCode::InvalidArgument
    );
}

#[test]
fn requested_deadline_matrix() {
    let accepted = [
        (None, None),
        (Some(json!(null)), None),
        (Some(json!({"timeout_ms": 0})), Some(0)),
        (Some(json!({"timeout_ms": 5000})), Some(5000)),
        (Some(json!({"timeout_ms": u64::MAX})), Some(u64::MAX)),
    ];
    for (deadline, expected) in accepted {
        let text = match &deadline {
            Some(value) => body(json!({"requested_deadline": value}), &[]),
            None => body(json!({}), &["requested_deadline"]),
        };
        let request = decode(&text).expect("accepted deadline");
        assert_eq!(
            request.requested_deadline,
            expected.map(|timeout_ms| WireRequestedDeadline { timeout_ms }),
            "{text}"
        );
    }
    // http.rs:3644-3646: overflow and a scalar.
    for deadline in [
        r#"{"timeout_ms":18446744073709551616}"#,
        r#"{"timeout_ms":-1}"#,
        r#"{"timeout_ms":1.5}"#,
        r#"{"timeout_ms":"5"}"#,
        r#"{"timeout_ms":null}"#,
        "12345",
        r#""5""#,
        "true",
        "[5]",
        "{}",
        r#"{"timeout_ms":5,"clamped":false}"#,
    ] {
        let text = format!(
            r#"{{"query_handle":"{HANDLE}","requested_deadline":{deadline},"statement":"RETURN 1","params":{{}},"mode":"read","framing":"json","format_version":3}}"#
        );
        let result = decode(&text);
        assert!(is_codec(&result), "{deadline}: {result:?}");
    }
    let duplicate = format!(
        r#"{{"query_handle":"{HANDLE}","requested_deadline":{{"timeout_ms":1,"timeout_ms":2}},"statement":"RETURN 1","params":{{}},"mode":"read","framing":"json","format_version":3}}"#
    );
    assert_eq!(decode(&duplicate), Err(WireError::DuplicateKey));
}

#[test]
fn statement_mode_and_framing() {
    for (spelling, mode) in [
        ("auto", WireExecutionMode::Auto),
        ("read", WireExecutionMode::Read),
        ("write", WireExecutionMode::Write),
    ] {
        let request = decode(&body(json!({"mode": spelling}), &[])).expect("mode");
        assert_eq!(request.mode, mode);
    }
    for (spelling, framing) in [
        ("json", WireFramingPreference::Json),
        ("ndjson", WireFramingPreference::Ndjson),
    ] {
        let request = decode(&body(json!({"framing": spelling}), &[])).expect("framing");
        assert_eq!(request.framing, framing);
    }
    let rejected = [
        body(json!({"mode": "READ"}), &[]),
        body(json!({"mode": {"read": null}}), &[]),
        body(json!({"mode": null}), &[]),
        body(json!({"framing": "NDJSON"}), &[]),
        body(json!({"framing": {"json": null}}), &[]),
        body(json!({"statement": 1}), &[]),
        body(json!({"statement": null}), &[]),
        body(json!({}), &["statement"]),
        body(json!({}), &["mode"]),
        body(json!({}), &["framing"]),
        body(json!({}), &["params"]),
        body(json!({"handle": HANDLE}), &[]),
        body(json!({"params": []}), &[]),
        body(json!({"params": null}), &[]),
    ];
    for text in &rejected {
        let result = decode(text);
        assert!(is_codec(&result), "{text}: {result:?}");
    }
    let duplicate = format!(
        r#"{{"query_handle":"{HANDLE}","statement":"a","statement":"b","params":{{}},"mode":"read","framing":"json","format_version":3}}"#
    );
    assert_eq!(decode(&duplicate), Err(WireError::DuplicateKey));
}

#[test]
fn precedence_pairs() {
    let bad_param = r#"{"p":{"$grax":"unknown","v":0}}"#;
    let duplicate_param = r#"{"p":1,"p":2}"#;
    let raw = |handle: &str, deadline: &str, mode: &str, extra: &str, params: &str| {
        format!(
            r#"{{"query_handle":{handle},"requested_deadline":{deadline},"statement":"RETURN 1","params":{params},"mode":{mode},"framing":"json"{extra},"format_version":3}}"#
        )
    };
    let good = format!("\"{HANDLE}\"");
    // A bad handle wins over a bad deadline (phase5_gate.rs:7194-7199).
    assert_eq!(
        decode(&raw(
            &format!("\"{}B\"", "A".repeat(21)),
            "12345",
            "\"read\"",
            "",
            "{}"
        )),
        Err(WireError::InvalidQueryHandle)
    );
    // A bad deadline wins over a duplicate param.
    assert!(is_codec(&decode(&raw(
        &good,
        "[5]",
        "\"read\"",
        "",
        duplicate_param
    ))));
    // A bad mode wins over a bad param.
    assert!(is_codec(&decode(&raw(
        &good, "null", "\"fast\"", "", bad_param
    ))));
    // An unknown member wins over a duplicate param.
    assert!(is_codec(&decode(&raw(
        &good,
        "null",
        "\"read\"",
        r#","bogus":1"#,
        duplicate_param
    ))));
    // A good envelope reaches the params.
    assert_eq!(
        decode(&raw(&good, "null", "\"read\"", "", duplicate_param)),
        Err(WireError::DuplicateKey)
    );
    assert_eq!(
        decode(&raw(&good, "null", "\"read\"", "", bad_param)),
        Err(WireError::UnknownTag)
    );
}

#[test]
fn params_are_strict_cells() {
    let with_params = |params: &str| {
        format!(
            r#"{{"query_handle":"{HANDLE}","requested_deadline":null,"statement":"RETURN $p","params":{params},"mode":"read","framing":"json","format_version":3}}"#
        )
    };
    assert_eq!(
        decode(&with_params(r#"{"p":1,"q":2,"p":3}"#)),
        Err(WireError::DuplicateKey)
    );
    // phase5_gate.rs:675-680, with a handle.
    assert_eq!(
        decode(&with_params(&format!(
            r#"{{"p":{}}}"#,
            nested_list(MAX_NESTING_DEPTH + 1)
        ))),
        Err(WireError::NestingTooDeep)
    );
    // phase5_gate.rs:690-694, with a handle.
    assert_eq!(
        decode(&with_params(&format!(
            r#"{{"p":"{}"}}"#,
            "x".repeat(MAX_VALUE_BYTES + 1)
        ))),
        Err(WireError::ValueTooLarge)
    );
    let deepest = decode(&with_params(&format!(
        r#"{{"p":{}}}"#,
        nested_list(MAX_NESTING_DEPTH)
    )))
    .expect("64 levels decode");
    let mut expected = WireCell::Int(0);
    for _ in 0..MAX_NESTING_DEPTH {
        expected = WireCell::List(vec![expected]);
    }
    assert_eq!(deepest.params["p"], expected);

    let tagged = decode(&with_params(
        r#"{"big":{"$grax":"int","v":"9007199254740992"},"b":{"$grax":"bytes","v":"AQI="},"s":"x"}"#,
    ))
    .expect("tagged params");
    assert_eq!(
        tagged.params,
        BTreeMap::from([
            ("big".to_owned(), WireCell::Int(1 << 53)),
            ("b".to_owned(), WireCell::Bytes(vec![1, 2])),
            ("s".to_owned(), WireCell::Str("x".to_owned())),
        ])
    );
}

fn sample_request(format_version: WireVersion) -> WireRequest {
    WireRequest {
        query_handle: WireQueryHandle::from_bytes(std::array::from_fn(|i| i as u8)),
        requested_deadline: None,
        statement: "CREATE (n:Person) RETURN n".to_owned(),
        params: BTreeMap::new(),
        mode: WireExecutionMode::Write,
        framing: WireFramingPreference::Json,
        format_version,
    }
}

#[test]
fn request_encodes_held_version_and_consumer_keys() {
    let request = sample_request(WireVersion::CURRENT);
    let encoded = to_json(&request).expect("encode request");
    // remote_backend.rs:6100-6108, value-equal.
    assert_eq!(
        serde_json::from_str::<Value>(&encoded).expect("JSON"),
        json!({
            "query_handle": HANDLE,
            "requested_deadline": null,
            "statement": "CREATE (n:Person) RETURN n",
            "params": {},
            "mode": "write",
            "framing": "json",
            "format_version": WireVersion::CURRENT.0,
        })
    );
    // U-20 member order.
    assert_eq!(
        encoded,
        format!(
            r#"{{"query_handle":"{HANDLE}","requested_deadline":null,"statement":"CREATE (n:Person) RETURN n","params":{{}},"mode":"write","framing":"json","format_version":3}}"#
        )
    );
    assert_eq!(decode_request(encoded.as_bytes()), Ok(request.clone()));
    assert_eq!(from_json::<WireRequest>(&encoded), Ok(request));

    // phase5_fixture_corpus.rs:303-319: the held version is encoded, not stamped.
    let old = to_json(&sample_request(WireVersion(1))).expect("encode old request");
    assert!(old.ends_with(r#""format_version":1}"#), "{old}");
    assert_eq!(
        decode_request(old.as_bytes()),
        Err(WireError::UnsupportedVersion)
    );
    let max = to_json(&sample_request(WireVersion(u32::MAX))).expect("encode max request");
    assert!(max.ends_with(r#""format_version":4294967295}"#), "{max}");

    let full = WireRequest {
        requested_deadline: Some(WireRequestedDeadline { timeout_ms: 0 }),
        params: BTreeMap::from([
            ("n".to_owned(), WireCell::Int(i64::MIN)),
            (
                "$grax-key".to_owned(),
                WireCell::Map(BTreeMap::from([("$grax".to_owned(), WireCell::Null)])),
            ),
        ]),
        mode: WireExecutionMode::Auto,
        framing: WireFramingPreference::Ndjson,
        ..sample_request(WireVersion::CURRENT)
    };
    let encoded = to_json(&full).expect("encode full request");
    assert!(encoded.contains(r#""requested_deadline":{"timeout_ms":0}"#));
    assert!(encoded.contains(r#""mode":"auto","framing":"ndjson""#));
    assert_eq!(decode_request(encoded.as_bytes()), Ok(full.clone()));
    assert_eq!(from_json::<WireRequest>(&encoded), Ok(full));
}

#[test]
fn new_markers_map_to_their_own_variants() {
    // "grax-wire: invalid query handle" shares the "grax-wire: invalid " prefix with the envelope,
    // tagged-int and entity markers.
    for value in ["5", "null", "{}", "\"AAAA\""] {
        let error = from_json::<WireQueryHandle>(value).expect_err(value);
        assert_eq!(error, WireError::InvalidQueryHandle, "{value}");
    }
    assert_eq!(
        from_json::<WireRequest>(&body(json!({"query_handle": [1]}), &[])),
        Err(WireError::InvalidQueryHandle)
    );
}
