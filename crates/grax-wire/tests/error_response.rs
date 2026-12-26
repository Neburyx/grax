//! Criterion 3a: the error response JSON (spec :597-611), its strict decoder, and the checked plan
//! encode (F1).

use grax_core::ErrorCode;
use grax_wire::WIRE_VERSION;
use grax_wire::{
    decode_error_response, from_json, to_json, WireError, WireErrorCode, WireErrorResponse,
    WirePlanDocument, WirePlanNode, WirePlanProfile, WireVersion, MAX_NESTING_DEPTH,
};

/// spec :604.
const SPEC_PARTIAL: &str = r#"{"format_version":3,"code":"RESOURCE_LIMIT","message":"The operation exceeded a configured resource limit.","partial_plan":{"segments":[{"id":0,"name":"Projection","args":[],"children":[],"profile":{"rows":2,"work":3,"time_coarse":"17000"}}]}}"#;

/// spec :610; http.rs:1610-1616.
const LAST_RESORT: &str =
    r#"{"format_version":3,"code":"INTERNAL_ERROR","message":"An internal error occurred."}"#;

fn spec() -> String {
    let path = concat!(env!("CARGO_MANIFEST_DIR"), "/../../spec/wire-format.md");
    std::fs::read_to_string(path).expect("read spec/wire-format.md")
}

fn decode(text: &str) -> Result<WireErrorResponse, WireError> {
    decode_error_response(text.as_bytes())
}

fn is_codec(result: &Result<WireErrorResponse, WireError>) -> bool {
    matches!(result, Err(WireError::Codec(_)))
}

fn failure(version: WireVersion, code: ErrorCode) -> WireErrorResponse {
    WireErrorResponse {
        format_version: version,
        code: WireErrorCode::from(code),
        message: code.public_message().to_owned(),
        partial_plan: None,
    }
}

/// A single-segment plan whose deepest node sits at `depth`.
fn chain(depth: usize) -> WirePlanDocument {
    let mut root = WirePlanNode {
        id: depth as u64,
        name: "Leaf".to_owned(),
        args: vec![],
        children: vec![],
        profile: None,
    };
    for id in (0..depth as u64).rev() {
        root = WirePlanNode {
            id,
            name: "Nested".to_owned(),
            args: vec![],
            children: vec![root],
            profile: None,
        };
    }
    WirePlanDocument {
        segments: vec![root],
    }
}

/// The JSON of `chain(depth)`, written by hand.
fn chain_json(depth: usize) -> String {
    let opening: String = (0..depth)
        .map(|id| format!(r#"{{"id":{id},"name":"Nested","args":[],"children":["#))
        .collect();
    format!(
        r#"{{"segments":[{opening}{{"id":{depth},"name":"Leaf","args":[],"children":[]}}{}]}}"#,
        "]}".repeat(depth)
    )
}

#[test]
fn error_response_goldens_byte_exact() {
    let spec = spec();
    let partial = WireErrorResponse {
        partial_plan: Some(WirePlanDocument {
            segments: vec![WirePlanNode {
                id: 0,
                name: "Projection".to_owned(),
                args: vec![],
                children: vec![],
                profile: Some(WirePlanProfile {
                    rows: 2,
                    work: 3,
                    time_coarse: "17000".to_owned(),
                }),
            }],
        }),
        ..failure(WireVersion::CURRENT, ErrorCode::ResourceLimit)
    };
    let last_resort = failure(WireVersion::CURRENT, ErrorCode::InternalError);
    for (json, value) in [(SPEC_PARTIAL, partial), (LAST_RESORT, last_resort)] {
        assert!(spec.contains(json), "not in the spec: {json}");
        assert_eq!(to_json(&value).as_deref(), Ok(json));
        assert_eq!(decode(json), Ok(value.clone()));
        assert_eq!(from_json::<WireErrorResponse>(json), Ok(value));
    }
}

#[test]
fn golden_failure_is_value_equal_and_omits_partial_plan() {
    // remote_backend.rs:6141-6164
    let golden = failure(WireVersion::CURRENT, ErrorCode::InvalidQuery);
    let encoded = serde_json::to_vec(&golden).expect("encode failure");
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&encoded).expect("valid JSON"),
        serde_json::json!({
            "format_version": WireVersion::CURRENT.0,
            "code": "INVALID_QUERY",
            "message": ErrorCode::InvalidQuery.public_message(),
        })
    );
    let text = String::from_utf8(encoded).expect("UTF-8");
    assert!(
        !text.contains("partial_plan") && !text.contains("null"),
        "{text}"
    );
    assert_eq!(decode(&text), Ok(golden));
}

#[test]
fn held_version_is_serialized_and_rejected_on_decode() {
    for version in [1, WIRE_VERSION.0 - 1, WIRE_VERSION.0 + 1, u32::MAX] {
        let held = failure(WireVersion(version), ErrorCode::InvalidQuery);
        let json = to_json(&held).expect("encode held version");
        assert!(
            json.starts_with(&format!(r#"{{"format_version":{version},"code""#)),
            "{json}"
        );
        assert_eq!(decode(&json), Err(WireError::UnsupportedVersion));
        // The lax path skips the version check (U-21).
        assert_eq!(from_json::<WireErrorResponse>(&json), Ok(held));

        let malformed_bodies = [
            format!(r#"{{"format_version":{version},"code":"BUSY","message":"m","extra":1}}"#),
            format!(r#"{{"format_version":{version},"code":5}}"#),
            format!(r#"{{"format_version":{version},"body":null}}"#),
            format!(
                r#"{{"format_version":{version},"code":"BUSY","message":"m","partial_plan":{}}}"#,
                chain_json(MAX_NESTING_DEPTH + 1)
            ),
        ];
        for body in malformed_bodies {
            assert_eq!(decode(&body), Err(WireError::UnsupportedVersion), "{body}");
        }
    }
}

#[test]
fn decode_rejects_unknown_missing_and_malformed_members() {
    let codec_bodies = [
        r#"{"format_version":3,"message":"m"}"#,
        r#"{"format_version":3,"code":"BUSY"}"#,
        r#"{"format_version":3,"code":"BUSY","message":"m","extra":1}"#,
        r#"{"format_version":3,"code":"BUSY","message":"m","partial_plan":null}"#,
        r#"{"format_version":3,"code":"BUSY","message":"m","partial_plan" : null }"#,
        r#"{"format_version":3,"code":"NOT_A_CODE","message":"m"}"#,
        r#"{"format_version":3,"code":"busy","message":"m"}"#,
        r#"{"format_version":3,"code":{"BUSY":null},"message":"m"}"#,
        r#"{"format_version":3,"code":5,"message":"m"}"#,
        r#"{"format_version":3,"code":"BUSY","message":5}"#,
        r#"{"format_version":3,"code":"BUSY","message":null}"#,
        r#"[3,"BUSY","m"]"#,
        r#"{"format_version":3,"code":"BUSY","message":"m""#,
        r#"{"code":"BUSY","message":"m"}"#,
        // Plan faults inside `partial_plan`: serde's array form and an extra member.
        r#"{"format_version":3,"code":"BUSY","message":"m","partial_plan":[[]]}"#,
        r#"{"format_version":3,"code":"BUSY","message":"m","partial_plan":{"segments":[[0,"N",[],[]]]}}"#,
        r#"{"format_version":3,"code":"BUSY","message":"m","partial_plan":{"segments":[],"extra":1}}"#,
    ];
    for body in codec_bodies {
        assert!(is_codec(&decode(body)), "{body}: {:?}", decode(body));
    }
    let duplicates = [
        r#"{"format_version":3,"code":"BUSY","message":"m","message":"n"}"#,
        r#"{"format_version":3,"code":"BUSY","message":"m","partial_plan":{"segments":[],"segments":[]}}"#,
    ];
    for body in duplicates {
        assert_eq!(decode(body), Err(WireError::DuplicateKey), "{body}");
    }
    // An unknown member's name is never echoed.
    let error = decode(r#"{"format_version":3,"code":"BUSY","message":"m","ECHO_SENTINEL":1}"#)
        .expect_err("unknown member");
    assert!(!error.to_string().contains("ECHO_SENTINEL"), "{error}");
    // Members decode in any order and with whitespace.
    assert_eq!(
        decode(r#" { "message" : "m" , "code" : "BUSY" , "format_version" : 3 } "#),
        Ok(WireErrorResponse {
            format_version: WireVersion::CURRENT,
            code: WireErrorCode::Busy,
            message: "m".to_owned(),
            partial_plan: None,
        })
    );
}

#[test]
fn success_and_terminal_envelopes_never_decode_as_errors() {
    let handle = "AAECAwQFBgcICQoLDA0ODw";
    let deadline = r#"{"timeout_ms":30000,"clamped":false}"#;
    let bodies = [
        // phase5_gate.rs:1048's shape.
        r#"{"kind":"rows","columns":["a"],"rows":[[1]],"stats":{"rows_returned":1}}"#,
        r#"{"kind":"committed"}"#,
        r#"{"kind":"clean","stats":{"rows_returned":1}}"#,
        r#"{"kind":"reason","reason":"deadline","stats":{"rows_returned":0}}"#,
        r#"{"kind":"error","code":"BUSY","message":"m"}"#,
    ];
    for body in bodies {
        let envelope = format!(
            r#"{{"format_version":3,"handle":"{handle}","effective_deadline":{deadline},"body":{body}}}"#
        );
        assert!(is_codec(&decode(&envelope)), "{envelope}");
        let bare = format!(
            r#"{{"format_version":3,"handle":null,"effective_deadline":null,"body":{body}}}"#
        );
        assert!(is_codec(&decode(&bare)), "{bare}");
    }
    // An error body inside a terminal envelope carries `code` and `message`, but the envelope
    // members around it still refuse it.
    let terminal_error = r#"{"format_version":3,"code":"BUSY","message":"m","body":{"kind":"error","code":"BUSY","message":"m"}}"#;
    assert!(is_codec(&decode(terminal_error)));
}

#[test]
fn over_deep_plan_fails_to_encode_alone_and_as_partial_plan() {
    let with_plan = |plan: WirePlanDocument| WireErrorResponse {
        partial_plan: Some(plan),
        ..failure(WireVersion::CURRENT, ErrorCode::ResourceLimit)
    };

    let at_limit = chain(MAX_NESTING_DEPTH);
    assert_eq!(
        to_json(&at_limit).as_deref(),
        Ok(chain_json(MAX_NESTING_DEPTH).as_str())
    );
    let error = with_plan(at_limit);
    let json = to_json(&error).expect("a 64-deep partial plan encodes");
    assert_eq!(decode(&json), Ok(error));

    // http.rs:1882-1927 builds `MAX_NESTING_DEPTH + 1` levels below the root.
    for depth in [MAX_NESTING_DEPTH + 1, MAX_NESTING_DEPTH + 2] {
        let over = chain(depth);
        assert_eq!(to_json(&over), Err(WireError::NestingTooDeep), "{depth}");
        assert_eq!(
            to_json(&with_plan(over)),
            Err(WireError::NestingTooDeep),
            "{depth}"
        );
    }

    // A deep second segment fails even after a valid first one.
    let mut two = chain(MAX_NESTING_DEPTH);
    two.segments
        .push(chain(MAX_NESTING_DEPTH + 1).segments.remove(0));
    assert_eq!(to_json(&with_plan(two)), Err(WireError::NestingTooDeep));

    let over_json = format!(
        r#"{{"format_version":3,"code":"RESOURCE_LIMIT","message":"m","partial_plan":{}}}"#,
        chain_json(MAX_NESTING_DEPTH + 1)
    );
    assert_eq!(decode(&over_json), Err(WireError::NestingTooDeep));
}
