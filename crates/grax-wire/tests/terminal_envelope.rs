//! Criterion 3b: the terminal envelope JSON, its spelling table and
//! `decode_terminal_envelope`.

use grax_wire::WIRE_VERSION;
use grax_wire::{
    decode_error_response, decode_terminal_envelope, from_json, to_json, WireEffectiveDeadline,
    WireError, WireErrorCode, WireQueryHandle, WireTerminalBody, WireTerminalEnvelope,
    WireTerminalReason, WireTerminalStats, WireVersion,
};

const HANDLE: &str = "AAAAAAAAAAAAAAAAAAAAAA";

const DEADLINE: &str = r#"{"timeout_ms":30000,"clamped":false}"#;

/// embedded_backend.rs:1280-1281.
const EMBEDDED_CLEAN: &str = r#"{"format_version":3,"handle":null,"effective_deadline":null,"body":{"kind":"clean","stats":{"rows_returned":1}}}"#;

const REASONS: [(WireTerminalReason, &str); 5] = [
    (WireTerminalReason::Deadline, "deadline"),
    (WireTerminalReason::Cancelled, "cancelled"),
    (WireTerminalReason::Disconnect, "disconnect"),
    (
        WireTerminalReason::AdministrativeTermination,
        "administrative_termination",
    ),
    (WireTerminalReason::CommitCritical, "commit_critical"),
];

fn decode(text: &str) -> Result<WireTerminalEnvelope, WireError> {
    decode_terminal_envelope(text.as_bytes())
}

fn is_codec(result: &Result<WireTerminalEnvelope, WireError>) -> bool {
    matches!(result, Err(WireError::Codec(_)))
}

fn envelope(version: u32, body: &str) -> String {
    format!(
        r#"{{"format_version":{version},"handle":"{HANDLE}","effective_deadline":{DEADLINE},"body":{body}}}"#
    )
}

fn clean(rows_returned: u64) -> WireTerminalBody {
    WireTerminalBody::Clean {
        stats: WireTerminalStats { rows_returned },
    }
}

fn terminal(body: WireTerminalBody) -> WireTerminalEnvelope {
    WireTerminalEnvelope {
        format_version: WireVersion::CURRENT,
        handle: Some(WireQueryHandle::from_bytes([0; 16])),
        effective_deadline: Some(WireEffectiveDeadline {
            timeout_ms: 30_000,
            clamped: false,
        }),
        body,
    }
}

/// Every body of the spelling table, with its exact JSON.
fn bodies() -> Vec<(WireTerminalBody, String)> {
    let mut bodies = vec![
        (
            clean(7),
            r#"{"kind":"clean","stats":{"rows_returned":7}}"#.to_owned(),
        ),
        (
            WireTerminalBody::Error {
                code: WireErrorCode::DeadlineExceeded,
                message: "m".to_owned(),
            },
            r#"{"kind":"error","code":"DEADLINE_EXCEEDED","message":"m"}"#.to_owned(),
        ),
    ];
    bodies.extend(REASONS.iter().map(|(reason, spelling)| {
        (
            WireTerminalBody::Reason {
                reason: *reason,
                stats: WireTerminalStats { rows_returned: 0 },
            },
            format!(r#"{{"kind":"reason","reason":"{spelling}","stats":{{"rows_returned":0}}}}"#),
        )
    }));
    bodies
}

#[test]
fn every_body_and_reason_round_trips_byte_exact() {
    for (body, body_json) in bodies() {
        let full = terminal(body.clone());
        let json = envelope(WIRE_VERSION.0, &body_json);
        assert_eq!(to_json(&full).as_deref(), Ok(json.as_str()));
        assert_eq!(decode(&json), Ok(full.clone()));
        assert_eq!(from_json::<WireTerminalEnvelope>(&json), Ok(full));

        let bare = WireTerminalEnvelope {
            handle: None,
            effective_deadline: None,
            ..terminal(body)
        };
        let json = format!(
            r#"{{"format_version":3,"handle":null,"effective_deadline":null,"body":{body_json}}}"#
        );
        assert_eq!(to_json(&bare).as_deref(), Ok(json.as_str()));
        assert_eq!(decode(&json), Ok(bare));
    }
}

#[test]
fn clean_matches_the_consumer_goldens() {
    let embedded = WireTerminalEnvelope {
        handle: None,
        effective_deadline: None,
        ..terminal(clean(1))
    };
    assert_eq!(to_json(&embedded).as_deref(), Ok(EMBEDDED_CLEAN));
    assert_eq!(decode(EMBEDDED_CLEAN), Ok(embedded));

    // phase5_gate.rs:1067, without the record's leading `kind`.
    let gate = envelope(
        WIRE_VERSION.0,
        r#"{"kind":"clean","stats":{"rows_returned":1}}"#,
    );
    assert_eq!(to_json(&terminal(clean(1))).as_deref(), Ok(gate.as_str()));
    assert_eq!(decode(&gate), Ok(terminal(clean(1))));
}

#[test]
fn held_version_is_stamped() {
    for held in [WireVersion(1), WireVersion(u32::MAX)] {
        let full = WireTerminalEnvelope {
            format_version: held,
            ..terminal(clean(0))
        };
        assert_eq!(
            to_json(&full).as_deref(),
            Ok(envelope(
                WIRE_VERSION.0,
                r#"{"kind":"clean","stats":{"rows_returned":0}}"#
            )
            .as_str())
        );
    }
}

#[test]
fn version_is_checked_before_the_body() {
    for version in [1, WIRE_VERSION.0 - 1, WIRE_VERSION.0 + 1, u32::MAX] {
        for text in [
            envelope(version, r#"{"kind":"nope"}"#),
            envelope(version, r#"["clean",{"rows_returned":1}]"#),
            format!(r#"{{"format_version":{version}}}"#),
            format!(r#"{{"format_version":{version},"code":"INTERNAL_ERROR","message":"m"}}"#),
            format!(r#"{{"format_version":{version},"handle":5,"body":{{"kind":"clean"}}}}"#),
        ] {
            assert_eq!(decode(&text), Err(WireError::UnsupportedVersion), "{text}");
        }
    }
    for text in [
        "{not valid json",
        r#"{"handle":null,"effective_deadline":null,"body":{"kind":"clean","stats":{"rows_returned":1}}}"#,
        r#"{"format_version":"3","body":{"kind":"clean","stats":{"rows_returned":1}}}"#,
        r#"[3,null,null,{"kind":"clean","stats":{"rows_returned":1}}]"#,
    ] {
        assert!(is_codec(&decode(text)), "{text}");
    }
    assert!(matches!(
        decode_terminal_envelope(b"{\"format_version\":3,\xff}"),
        Err(WireError::Codec(_))
    ));
}

#[test]
fn unknown_spellings_and_members_are_rejected() {
    const SENTINEL: &str = "grax-wire: duplicate key";
    let cases = [
        format!(r#"{{"kind":"{SENTINEL}","stats":{{"rows_returned":1}}}}"#),
        r#"{"kind":"rows","stats":{"rows_returned":1}}"#.to_owned(),
        r#"{"kind":5,"stats":{"rows_returned":1}}"#.to_owned(),
        r#"{"stats":{"rows_returned":1}}"#.to_owned(),
        r#"{"kind":"reason","reason":"timeout","stats":{"rows_returned":1}}"#.to_owned(),
        r#"{"kind":"reason","reason":"Deadline","stats":{"rows_returned":1}}"#.to_owned(),
        r#"{"kind":"error","code":"NOPE","message":"m"}"#.to_owned(),
        r#"{"kind":"clean","stats":{"rows_returned":1},"extra":0}"#.to_owned(),
        r#"{"kind":"clean","stats":{"rows_returned":1},"reason":"deadline"}"#.to_owned(),
        r#"{"kind":"clean","stats":{"rows_returned":1,"extra":0}}"#.to_owned(),
        r#"{"kind":"clean","stats":{}}"#.to_owned(),
        r#"{"kind":"clean"}"#.to_owned(),
        r#"{"kind":"error","message":"m"}"#.to_owned(),
        r#"{"kind":"error","code":"INTERNAL_ERROR"}"#.to_owned(),
        r#"{"kind":"reason","stats":{"rows_returned":1}}"#.to_owned(),
        r#"{"kind":"clean","stats":{"rows_returned":-1}}"#.to_owned(),
        r#"{"kind":"error","code":{"INTERNAL_ERROR":null},"message":"m"}"#.to_owned(),
        r#"{"kind":"reason","reason":{"deadline":null},"stats":{"rows_returned":1}}"#.to_owned(),
    ];
    for body in &cases {
        let result = decode(&envelope(WIRE_VERSION.0, body));
        assert!(is_codec(&result), "{body}: {result:?}");
    }
    let Err(WireError::Codec(message)) = decode(&envelope(WIRE_VERSION.0, &cases[0])) else {
        panic!("an unknown kind is Codec");
    };
    assert!(!message.contains(SENTINEL), "{message}");

    let clean_body = r#"{"kind":"clean","stats":{"rows_returned":1}}"#;
    for text in [
        r#"{"format_version":3,"handle":null,"effective_deadline":null}"#.to_owned(),
        format!(r#"{{"kind":"terminal","format_version":3,"body":{clean_body}}}"#),
        format!(r#"{{"format_version":3,"body":{clean_body},"{SENTINEL}":0}}"#),
        format!(
            r#"{{"format_version":3,"body":{clean_body},"effective_deadline":{{"timeout_ms":1,"clamped":false,"x":1}}}}"#
        ),
        format!(
            r#"{{"format_version":3,"body":{clean_body},"effective_deadline":{{"timeout_ms":1}}}}"#
        ),
        format!(r#"{{"format_version":3,"body":{clean_body},"effective_deadline":5}}"#),
        r#"{"format_version":3,"body":null}"#.to_owned(),
    ] {
        let result = decode(&text);
        assert!(is_codec(&result), "{text}: {result:?}");
        if let Err(WireError::Codec(message)) = result {
            assert!(!message.contains(SENTINEL), "{message}");
        }
    }
    for handle in ["5", "[]", "{}", "\"A\"", "\"AAAAAAAAAAAAAAAAAAAAAB\""] {
        let text = format!(r#"{{"format_version":3,"handle":{handle},"body":{clean_body}}}"#);
        assert_eq!(decode(&text), Err(WireError::InvalidQueryHandle), "{text}");
    }
}

#[test]
fn array_form_and_duplicates_are_rejected_at_every_level() {
    let array_forms = [
        r#"{"format_version":3,"body":["clean",{"rows_returned":1}]}"#,
        r#"{"format_version":3,"body":{"kind":"clean","stats":[1]}}"#,
        r#"{"format_version":3,"effective_deadline":[30000,false],"body":{"kind":"clean","stats":{"rows_returned":1}}}"#,
        r#"{"format_version":3,"body":{"kind":"reason","reason":"deadline","stats":[1]}}"#,
    ];
    for text in array_forms {
        assert!(is_codec(&decode(text)), "{text}");
    }
    // U-21: the lax derived path accepts the nested array forms the strict path refuses.
    for text in &array_forms[..2] {
        assert_eq!(
            from_json::<WireTerminalEnvelope>(text).map(|t| t.body),
            Ok(clean(1)),
            "{text}"
        );
    }
    assert_eq!(
        from_json::<WireTerminalEnvelope>(array_forms[2]).map(|t| t.effective_deadline),
        Ok(Some(WireEffectiveDeadline {
            timeout_ms: 30_000,
            clamped: false
        }))
    );
    // The envelope level: `check_version` refuses a top-level array before any structure.
    assert!(is_codec(&decode(r#"[3,null,null,{}]"#)));

    for text in [
        r#"{"format_version":3,"body":{"kind":"clean","stats":{"rows_returned":1}},"handle":null,"handle":null}"#,
        r#"{"format_version":3,"body":{"kind":"clean","kind":"clean","stats":{"rows_returned":1}}}"#,
        r#"{"format_version":3,"body":{"kind":"clean","stats":{"rows_returned":1,"rows_returned":1}}}"#,
        r#"{"format_version":3,"effective_deadline":{"timeout_ms":1,"timeout_ms":1,"clamped":true},"body":{"kind":"clean","stats":{"rows_returned":1}}}"#,
        // The body's `kind` is read level by level too, so a repeated key inside it is caught there.
        r#"{"format_version":3,"body":{"kind":{"a":1,"a":2},"stats":{"rows_returned":1}}}"#,
    ] {
        assert_eq!(decode(text), Err(WireError::DuplicateKey), "{text}");
    }
}

#[test]
fn absent_optional_members_decode_as_none() {
    let bare = WireTerminalEnvelope {
        handle: None,
        effective_deadline: None,
        ..terminal(clean(1))
    };
    let body = r#""body":{"kind":"clean","stats":{"rows_returned":1}}"#;
    for text in [
        format!(r#"{{"format_version":3,{body}}}"#),
        format!(r#"{{"format_version":3,"handle":null,{body}}}"#),
        format!(r#"{{ {body} , "effective_deadline" : null , "format_version" : 3 }}"#),
    ] {
        assert_eq!(decode(&text), Ok(bare.clone()), "{text}");
    }
}

#[test]
fn success_and_error_envelopes_never_decode_as_terminals() {
    let stats = r#""stats":{"rows_returned":1}"#;
    for body in [
        r#"{"kind":"committed"}"#.to_owned(),
        format!(r#"{{"kind":"rows","columns":["n"],"rows":[[1]],{stats}}}"#),
        format!(r#"{{"kind":"write","columns":[],"rows":[],{stats}}}"#),
        r#"{"kind":"ddl","job_id":0,"index_id":0,"generation":0,"state":"building"}"#.to_owned(),
        r#"{"kind":"plan","plan":{"segments":[]}}"#.to_owned(),
    ] {
        let text = envelope(WIRE_VERSION.0, &body);
        assert!(is_codec(&decode(&text)), "{text}");
    }
    for text in [
        r#"{"format_version":3,"code":"INTERNAL_ERROR","message":"An internal error occurred."}"#,
        r#"{"format_version":3,"code":"RESOURCE_LIMIT","message":"m","partial_plan":{"segments":[]}}"#,
    ] {
        assert!(is_codec(&decode(text)), "{text}");
    }
    // The reverse direction for the cross-shape probe (remote_backend.rs:1826-1880).
    for (body, _) in bodies() {
        let json = to_json(&terminal(body)).expect("encode terminal");
        assert!(
            matches!(
                decode_error_response(json.as_bytes()),
                Err(WireError::Codec(_))
            ),
            "{json}"
        );
    }
}
