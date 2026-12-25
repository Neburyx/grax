//! Criterion 3c: NDJSON header, row and terminal records, `kind` first, through the strict
//! `from_json::<WireNdjsonRecord>`.

use grax_wire::WIRE_VERSION;
use grax_wire::{
    from_json, to_json, WireCell, WireEffectiveDeadline, WireError, WireErrorCode,
    WireNdjsonHeader, WireNdjsonRecord, WireNdjsonRow, WireQueryHandle, WireTerminalBody,
    WireTerminalEnvelope, WireTerminalReason, WireTerminalStats, WireVersion, MAX_NESTING_DEPTH,
    MAX_VALUE_BYTES,
};

const HANDLE: &str = "AAAAAAAAAAAAAAAAAAAAAA";

const DB: &str = "00000000000000000000000000001234";

/// embedded_backend.rs:1278-1283, one record per line.
const EMBEDDED: [&str; 3] = [
    r#"{"kind":"header","format_version":3,"columns":[]}"#,
    r#"{"kind":"row","values":[]}"#,
    r#"{"kind":"terminal","format_version":3,"handle":null,"effective_deadline":null,"body":{"kind":"clean","stats":{"rows_returned":1}}}"#,
];

fn decode(text: &str) -> Result<WireNdjsonRecord, WireError> {
    from_json(text)
}

fn is_codec(result: &Result<WireNdjsonRecord, WireError>) -> bool {
    matches!(result, Err(WireError::Codec(_)))
}

fn nested_list(depth: usize) -> String {
    format!("{}0{}", "[".repeat(depth), "]".repeat(depth))
}

fn header(columns: &[&str]) -> WireNdjsonRecord {
    WireNdjsonRecord::Header(WireNdjsonHeader {
        format_version: WireVersion::CURRENT,
        columns: columns.iter().map(|c| (*c).to_owned()).collect(),
    })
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

fn clean(rows_returned: u64) -> WireTerminalBody {
    WireTerminalBody::Clean {
        stats: WireTerminalStats { rows_returned },
    }
}

fn terminal_json(version: u32, body: &str) -> String {
    format!(
        r#"{{"kind":"terminal","format_version":{version},"handle":"{HANDLE}","effective_deadline":{{"timeout_ms":30000,"clamped":false}},"body":{body}}}"#
    )
}

fn assert_round_trip(record: &WireNdjsonRecord, json: &str) {
    assert_eq!(to_json(record).as_deref(), Ok(json));
    assert_eq!(decode(json).as_ref(), Ok(record));
}

#[test]
fn consumer_records_are_byte_exact() {
    let embedded = [
        header(&[]),
        WireNdjsonRecord::Row(WireNdjsonRow { values: vec![] }),
        WireNdjsonRecord::Terminal(WireTerminalEnvelope {
            handle: None,
            effective_deadline: None,
            ..terminal(clean(1))
        }),
    ];
    for (record, json) in embedded.iter().zip(EMBEDDED) {
        assert_round_trip(record, json);
    }

    // phase5_gate.rs:1061-1069: rows hold node and edge envelopes, so the row is proven by
    // re-encoding its decode.
    let gate = [
        r#"{"kind":"header","format_version":3,"columns":["a","r"]}"#.to_owned(),
        format!(
            r#"{{"kind":"row","values":[{{"$grax":"node","v":{{"db":"{DB}","id":"0","labels":["Person"],"props":{{"age":36,"name":"Ada"}}}}}},{{"$grax":"edge","v":{{"db":"{DB}","id":"0","type":"KNOWS","src":"0","dst":"1","props":{{}}}}}}]}}"#
        ),
        terminal_json(
            WIRE_VERSION.0,
            r#"{"kind":"clean","stats":{"rows_returned":1}}"#,
        ),
    ];
    let decoded: Vec<WireNdjsonRecord> = gate
        .iter()
        .map(|line| decode(line).expect("gate record decodes"))
        .collect();
    assert_eq!(decoded[0], header(&["a", "r"]));
    let WireNdjsonRecord::Row(row) = &decoded[1] else {
        panic!("the second record is a row");
    };
    assert!(matches!(
        row.values.as_slice(),
        [WireCell::Node(_), WireCell::Edge(_)]
    ));
    assert_eq!(decoded[2], WireNdjsonRecord::Terminal(terminal(clean(1))));
    for (record, json) in decoded.iter().zip(&gate) {
        assert_eq!(to_json(record).as_ref(), Ok(json));
    }
}

#[test]
fn every_terminal_body_round_trips_as_a_record() {
    let bodies = [
        (clean(3), r#"{"kind":"clean","stats":{"rows_returned":3}}"#),
        (
            WireTerminalBody::Error {
                code: WireErrorCode::InternalError,
                message: "An internal error occurred.".to_owned(),
            },
            r#"{"kind":"error","code":"INTERNAL_ERROR","message":"An internal error occurred."}"#,
        ),
        (
            WireTerminalBody::Reason {
                reason: WireTerminalReason::AdministrativeTermination,
                stats: WireTerminalStats { rows_returned: 0 },
            },
            r#"{"kind":"reason","reason":"administrative_termination","stats":{"rows_returned":0}}"#,
        ),
    ];
    for (body, body_json) in bodies {
        assert_round_trip(
            &WireNdjsonRecord::Terminal(terminal(body)),
            &terminal_json(WIRE_VERSION.0, body_json),
        );
    }
    // The record's `kind` may sit anywhere; the envelope members decode in any order.
    let reordered = r#"{ "body" : {"stats":{"rows_returned":1},"kind":"clean"}, "format_version":3, "kind":"terminal" }"#;
    assert_eq!(
        decode(reordered),
        Ok(WireNdjsonRecord::Terminal(WireTerminalEnvelope {
            handle: None,
            effective_deadline: None,
            ..terminal(clean(1))
        }))
    );
}

#[test]
fn header_is_stamped_and_rows_are_unversioned() {
    let held = WireNdjsonRecord::Header(WireNdjsonHeader {
        format_version: WireVersion(1),
        columns: vec!["n".to_owned()],
    });
    assert_eq!(
        to_json(&held).as_deref(),
        Ok(r#"{"kind":"header","format_version":3,"columns":["n"]}"#)
    );
    let held_terminal = WireNdjsonRecord::Terminal(WireTerminalEnvelope {
        format_version: WireVersion(u32::MAX),
        ..terminal(clean(1))
    });
    assert_eq!(
        to_json(&held_terminal),
        Ok(terminal_json(
            WIRE_VERSION.0,
            r#"{"kind":"clean","stats":{"rows_returned":1}}"#
        ))
    );
    let row = WireNdjsonRecord::Row(WireNdjsonRow {
        values: vec![WireCell::Int(1), WireCell::Null],
    });
    assert_round_trip(&row, r#"{"kind":"row","values":[1,null]}"#);
    assert!(is_codec(&decode(
        r#"{"kind":"row","format_version":3,"values":[1]}"#
    )));
}

#[test]
fn unsupported_header_or_terminal_version_wins_over_the_remainder() {
    for version in [1, WIRE_VERSION.0 - 1, u32::MAX] {
        for text in [
            format!(r#"{{"kind":"header","format_version":{version},"columns":[]}}"#),
            format!(r#"{{"kind":"header","format_version":{version},"columns":[],"x":0}}"#),
            format!(r#"{{"kind":"header","format_version":{version}}}"#),
            format!(r#"{{"kind":"header","format_version":{version},"columns":[5]}}"#),
            terminal_json(version, r#"{"kind":"clean","stats":{"rows_returned":1}}"#),
            terminal_json(version, r#"["clean",{"rows_returned":1}]"#),
            terminal_json(version, r#"{"kind":"nope"}"#),
            format!(r#"{{"kind":"terminal","format_version":{version}}}"#),
        ] {
            assert_eq!(decode(&text), Err(WireError::UnsupportedVersion), "{text}");
        }
    }
    for text in [
        r#"{"kind":"header","columns":[]}"#,
        r#"{"kind":"terminal","body":{"kind":"clean","stats":{"rows_returned":1}}}"#,
        r#"{"kind":"header","format_version":"3","columns":[]}"#,
    ] {
        assert!(is_codec(&decode(text)), "{text}");
    }
}

#[test]
fn rejected_records() {
    const SENTINEL: &str = "grax-wire: duplicate key";
    for text in [
        format!(r#"{{"kind":"{SENTINEL}","values":[]}}"#),
        r#"{"kind":"rows","values":[]}"#.to_owned(),
        r#"{"kind":5,"values":[]}"#.to_owned(),
        r#"{"values":[]}"#.to_owned(),
        r#"{"kind":"row","values":[],"stats":{"rows_returned":0}}"#.to_owned(),
        r#"{"kind":"header","format_version":3,"columns":[],"stats":{"rows_returned":0}}"#
            .to_owned(),
        r#"{"kind":"row","values":[],"columns":[]}"#.to_owned(),
        r#"{"kind":"header","format_version":3,"columns":[],"values":[]}"#.to_owned(),
        terminal_json(
            WIRE_VERSION.0,
            r#"{"kind":"clean","stats":{"rows_returned":1}}"#,
        )
        .replace(r#""body""#, r#""values":[],"body""#),
        terminal_json(
            WIRE_VERSION.0,
            r#"{"kind":"error","code":{"INTERNAL_ERROR":null},"message":"m"}"#,
        ),
        terminal_json(
            WIRE_VERSION.0,
            r#"{"kind":"reason","reason":{"deadline":null},"stats":{"rows_returned":1}}"#,
        ),
        r#"{"kind":"row","values":{}}"#.to_owned(),
        r#"{"kind":"row","values":null}"#.to_owned(),
        r#"{"kind":"row"}"#.to_owned(),
        r#"{"kind":"header","format_version":3,"columns":"a"}"#.to_owned(),
        r#"{"kind":"header","format_version":3,"columns":[["a"]]}"#.to_owned(),
        r#"["row",[1]]"#.to_owned(),
        r#"[{"kind":"row","values":[]}]"#.to_owned(),
        "null".to_owned(),
        r#""row""#.to_owned(),
    ] {
        let result = decode(&text);
        assert!(is_codec(&result), "{text}: {result:?}");
        if let Err(WireError::Codec(message)) = result {
            assert!(!message.contains(SENTINEL), "{message}");
        }
    }
    for text in [
        r#"{"kind":"row","values":[],"values":[]}"#,
        r#"{"kind":"row","kind":"row","values":[]}"#,
        r#"{"kind":"row","values":[{"a":1,"a":2}]}"#,
        r#"{"kind":"header","format_version":3,"columns":[],"columns":[]}"#,
    ] {
        assert_eq!(decode(text), Err(WireError::DuplicateKey), "{text}");
    }
}

#[test]
fn row_cells_keep_the_w1_limits() {
    let row = |values: &str| format!(r#"{{"kind":"row","values":[{values}]}}"#);
    assert_eq!(
        decode(&row(&nested_list(MAX_NESTING_DEPTH + 1))),
        Err(WireError::NestingTooDeep)
    );
    let mut deepest = WireCell::Int(0);
    for _ in 0..MAX_NESTING_DEPTH {
        deepest = WireCell::List(vec![deepest]);
    }
    assert_eq!(
        decode(&row(&nested_list(MAX_NESTING_DEPTH))),
        Ok(WireNdjsonRecord::Row(WireNdjsonRow {
            values: vec![deepest]
        }))
    );
    assert_eq!(
        decode(&row(&format!("\"{}\"", "x".repeat(MAX_VALUE_BYTES + 1)))),
        Err(WireError::ValueTooLarge)
    );
    assert_eq!(
        decode(&row(r#"{"$grax":"nope","v":1}"#)),
        Err(WireError::UnknownTag)
    );
}
