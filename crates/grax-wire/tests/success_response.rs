//! Criterion 3d: the success response JSON, its five bodies and `decode_response`.

use grax_wire::WIRE_VERSION;
use grax_wire::{
    decode_error_response, decode_response, decode_terminal_envelope, from_json, to_json, WireCell,
    WireEffectiveDeadline, WireError, WireIndexJobState, WirePlanArg, WirePlanDocument,
    WirePlanNode, WirePlanProfile, WireQueryHandle, WireResponse, WireResponseBody, WireStats,
    WireVersion, MAX_NESTING_DEPTH, MAX_VALUE_BYTES,
};

const HANDLE: &str = "AAAAAAAAAAAAAAAAAAAAAA";

const DEADLINE: &str = r#"{"timeout_ms":30000,"clamped":false}"#;

const DB: &str = "00000000000000000000000000001234";

/// terminal_shell.rs:2310 (`RETURN 1`).
const SHELL_ROWS: &str = r#"{"format_version":3,"handle":null,"effective_deadline":null,"body":{"kind":"rows","columns":["expr"],"rows":[[1]],"stats":{"rows_returned":1}}}"#;

/// embedded_backend.rs:1318-1319.
const EMBEDDED_DDL: &str = r#"{"format_version":3,"handle":null,"effective_deadline":null,"body":{"kind":"ddl","job_id":1,"index_id":1,"generation":0,"state":"building"}}"#;

/// phase5_gate.rs:8453-8459.
const GATE_PLAN: &str = r#"{"format_version":3,"handle":null,"effective_deadline":null,"body":{"kind":"plan","plan":{"segments":[{"id":7,"name":"Root","args":[{"name":"second","value":"2"},{"name":"first","value":"1"}],"children":[{"id":8,"name":"Child","args":[],"children":[]}],"profile":{"rows":3,"work":5,"time_coarse":"12000000345"}}]}}}"#;

/// spec :321.
const SPEC_PLAN: &str = r#"{"format_version":3,"handle":"AAAAAAAAAAAAAAAAAAAAAA","effective_deadline":null,"body":{"kind":"plan","plan":{"segments":[{"id":0,"name":"Projection","args":[{"name":"distinct","value":"false"}],"children":[{"id":1,"name":"LabelScan","args":[],"children":[]}]}]}}}"#;

/// spec :365.
const SPEC_PROFILE: &str = r#"{"format_version":3,"handle":"AAAAAAAAAAAAAAAAAAAAAA","effective_deadline":null,"body":{"kind":"plan","plan":{"segments":[{"id":0,"name":"Create","args":[],"children":[{"id":1,"name":"Unit","args":[],"children":[],"profile":{"rows":1,"work":0,"time_coarse":"458"}}],"profile":{"rows":1,"work":0,"time_coarse":"294750"}}]}}}"#;

/// spec :370.
const SPEC_COMMITTED: &str = r#"{"format_version":3,"handle":"AAAAAAAAAAAAAAAAAAAAAA","effective_deadline":null,"body":{"kind":"committed"}}"#;

const JOB_STATES: [(WireIndexJobState, &str); 6] = [
    (WireIndexJobState::Building, "building"),
    (WireIndexJobState::Online, "online"),
    (WireIndexJobState::Failed, "failed"),
    (WireIndexJobState::Cancelled, "cancelled"),
    (WireIndexJobState::Dropping, "dropping"),
    (WireIndexJobState::Removed, "removed"),
];

fn decode(text: &str) -> Result<WireResponse, WireError> {
    decode_response(text.as_bytes())
}

fn is_codec(result: &Result<WireResponse, WireError>) -> bool {
    matches!(result, Err(WireError::Codec(_)))
}

fn spec() -> String {
    let path = concat!(env!("CARGO_MANIFEST_DIR"), "/../../spec/wire-format.md");
    std::fs::read_to_string(path).expect("read spec/wire-format.md")
}

fn envelope(version: u32, body: &str) -> String {
    format!(
        r#"{{"format_version":{version},"handle":"{HANDLE}","effective_deadline":{DEADLINE},"body":{body}}}"#
    )
}

fn response(body: WireResponseBody) -> WireResponse {
    WireResponse {
        format_version: WireVersion::CURRENT,
        handle: Some(WireQueryHandle::from_bytes([0; 16])),
        effective_deadline: Some(WireEffectiveDeadline {
            timeout_ms: 30_000,
            clamped: false,
        }),
        body,
    }
}

fn bare(body: WireResponseBody) -> WireResponse {
    WireResponse {
        handle: None,
        effective_deadline: None,
        ..response(body)
    }
}

fn rows(columns: &[&str], rows: Vec<Vec<WireCell>>, rows_returned: u64) -> WireResponseBody {
    WireResponseBody::Rows {
        columns: columns.iter().map(|c| (*c).to_owned()).collect(),
        rows,
        stats: WireStats { rows_returned },
    }
}

fn ddl(state: WireIndexJobState) -> WireResponseBody {
    WireResponseBody::Ddl {
        job_id: 1,
        index_id: 1,
        generation: 0,
        state,
    }
}

fn node(id: u64, name: &str, children: Vec<WirePlanNode>) -> WirePlanNode {
    WirePlanNode {
        id,
        name: name.to_owned(),
        args: vec![],
        children,
        profile: None,
    }
}

/// A single-segment plan whose deepest node sits at `depth`.
fn chain(depth: usize) -> WirePlanDocument {
    let mut root = node(depth as u64, "Leaf", vec![]);
    for id in (0..depth as u64).rev() {
        root = node(id, "Nested", vec![root]);
    }
    WirePlanDocument {
        segments: vec![root],
    }
}

fn chain_json(depth: usize) -> String {
    let opening: String = (0..depth)
        .map(|id| format!(r#"{{"id":{id},"name":"Nested","args":[],"children":["#))
        .collect();
    format!(
        r#"{{"segments":[{opening}{{"id":{depth},"name":"Leaf","args":[],"children":[]}}{}]}}"#,
        "]}".repeat(depth)
    )
}

fn nested_list(depth: usize) -> String {
    format!("{}0{}", "[".repeat(depth), "]".repeat(depth))
}

/// Encodes byte-exact, and decodes back through both the strict and the lax path.
fn assert_round_trip(value: &WireResponse, json: &str) {
    assert_eq!(to_json(value).as_deref(), Ok(json));
    assert_eq!(decode(json).as_ref(), Ok(value), "{json}");
    assert_eq!(
        from_json::<WireResponse>(json).as_ref(),
        Ok(value),
        "{json}"
    );
}

/// The encoder-produced goldens, reused by the exclusivity test.
fn goldens() -> Vec<String> {
    let mut goldens = vec![
        SHELL_ROWS.to_owned(),
        EMBEDDED_DDL.to_owned(),
        GATE_PLAN.to_owned(),
        SPEC_PLAN.to_owned(),
        SPEC_PROFILE.to_owned(),
        SPEC_COMMITTED.to_owned(),
    ];
    goldens.push(envelope(
        WIRE_VERSION.0,
        r#"{"kind":"write","columns":[],"rows":[],"stats":{"rows_returned":0}}"#,
    ));
    goldens
}

#[test]
fn consumer_goldens_are_byte_exact() {
    // phase5_gate.rs:1048 and :1085: node and edge cells, proven by re-encoding their decode.
    let node_cell = format!(
        r#"{{"$grax":"node","v":{{"db":"{DB}","id":"0","labels":["Person"],"props":{{"age":36,"name":"Ada"}}}}}}"#
    );
    let edge_cell = format!(
        r#"{{"$grax":"edge","v":{{"db":"{DB}","id":"0","type":"KNOWS","src":"0","dst":"1","props":{{}}}}}}"#
    );
    let read = envelope(
        WIRE_VERSION.0,
        &format!(
            r#"{{"kind":"rows","columns":["a","r"],"rows":[[{node_cell},{edge_cell}]],"stats":{{"rows_returned":1}}}}"#
        ),
    );
    let decoded = decode(&read).expect("the read golden decodes");
    let WireResponseBody::Rows {
        columns,
        rows: cells,
        stats,
    } = &decoded.body
    else {
        panic!("the read golden is a rows body");
    };
    assert_eq!(columns, &["a", "r"]);
    assert!(matches!(
        cells.as_slice(),
        [row] if matches!(row.as_slice(), [WireCell::Node(_), WireCell::Edge(_)])
    ));
    assert_eq!(stats.rows_returned, 1);
    assert_eq!(to_json(&decoded).as_ref(), Ok(&read));
    assert_eq!(from_json::<WireResponse>(&read), Ok(decoded));

    let write = envelope(
        WIRE_VERSION.0,
        &format!(
            r#"{{"kind":"write","columns":["n"],"rows":[[{node_cell}]],"stats":{{"rows_returned":1}}}}"#
        ),
    );
    let decoded = decode(&write).expect("the write golden decodes");
    assert!(matches!(decoded.body, WireResponseBody::Write { .. }));
    assert_eq!(to_json(&decoded).as_ref(), Ok(&write));

    assert_round_trip(
        &bare(rows(&["expr"], vec![vec![WireCell::Int(1)]], 1)),
        SHELL_ROWS,
    );
    assert_round_trip(&bare(ddl(WireIndexJobState::Building)), EMBEDDED_DDL);
}

#[test]
fn plan_and_committed_goldens_are_byte_exact() {
    let spec = spec();
    for golden in [SPEC_PLAN, SPEC_PROFILE, SPEC_COMMITTED] {
        assert!(spec.contains(golden), "{golden}");
    }

    let gate = WirePlanDocument {
        segments: vec![WirePlanNode {
            id: 7,
            name: "Root".to_owned(),
            args: vec![
                WirePlanArg {
                    name: "second".to_owned(),
                    value: "2".to_owned(),
                },
                WirePlanArg {
                    name: "first".to_owned(),
                    value: "1".to_owned(),
                },
            ],
            children: vec![node(8, "Child", vec![])],
            profile: Some(WirePlanProfile {
                rows: 3,
                work: 5,
                time_coarse: "12000000345".to_owned(),
            }),
        }],
    };
    assert_round_trip(&bare(WireResponseBody::Plan { plan: gate }), GATE_PLAN);

    let with_handle = |body| WireResponse {
        effective_deadline: None,
        ..response(body)
    };
    let mut projection = node(0, "Projection", vec![node(1, "LabelScan", vec![])]);
    projection.args.push(WirePlanArg {
        name: "distinct".to_owned(),
        value: "false".to_owned(),
    });
    assert_round_trip(
        &with_handle(WireResponseBody::Plan {
            plan: WirePlanDocument {
                segments: vec![projection],
            },
        }),
        SPEC_PLAN,
    );

    let profile = |time: &str| {
        Some(WirePlanProfile {
            rows: 1,
            work: 0,
            time_coarse: time.to_owned(),
        })
    };
    let mut unit = node(1, "Unit", vec![]);
    unit.profile = profile("458");
    let mut create = node(0, "Create", vec![unit]);
    create.profile = profile("294750");
    assert_round_trip(
        &with_handle(WireResponseBody::Plan {
            plan: WirePlanDocument {
                segments: vec![create],
            },
        }),
        SPEC_PROFILE,
    );

    assert_round_trip(&with_handle(WireResponseBody::Committed), SPEC_COMMITTED);
}

#[test]
fn every_index_job_state_spelling() {
    for (state, spelling) in JOB_STATES {
        let json = format!(
            r#"{{"format_version":3,"handle":null,"effective_deadline":null,"body":{{"kind":"ddl","job_id":1,"index_id":1,"generation":0,"state":"{spelling}"}}}}"#
        );
        assert_round_trip(&bare(ddl(state)), &json);
    }
    let extremes = WireResponseBody::Ddl {
        job_id: u32::MAX,
        index_id: 0,
        generation: u32::MAX,
        state: WireIndexJobState::Removed,
    };
    assert_round_trip(
        &response(extremes),
        &envelope(
            WIRE_VERSION.0,
            r#"{"kind":"ddl","job_id":4294967295,"index_id":0,"generation":4294967295,"state":"removed"}"#,
        ),
    );
}

#[test]
fn held_version_is_stamped() {
    for held in [WireVersion(1), WireVersion(u32::MAX)] {
        let full = WireResponse {
            format_version: held,
            ..response(WireResponseBody::Committed)
        };
        assert_eq!(
            to_json(&full).as_deref(),
            Ok(envelope(WIRE_VERSION.0, r#"{"kind":"committed"}"#).as_str())
        );
    }
}

#[test]
fn over_deep_plan_fails_to_encode() {
    let plan = |plan| bare(WireResponseBody::Plan { plan });
    let at_limit = plan(chain(MAX_NESTING_DEPTH));
    let json = format!(
        r#"{{"format_version":3,"handle":null,"effective_deadline":null,"body":{{"kind":"plan","plan":{}}}}}"#,
        chain_json(MAX_NESTING_DEPTH)
    );
    assert_round_trip(&at_limit, &json);

    for depth in [MAX_NESTING_DEPTH + 1, MAX_NESTING_DEPTH + 2] {
        assert_eq!(
            to_json(&plan(chain(depth))),
            Err(WireError::NestingTooDeep),
            "{depth}"
        );
        let over = envelope(
            WIRE_VERSION.0,
            &format!(r#"{{"kind":"plan","plan":{}}}"#, chain_json(depth)),
        );
        assert_eq!(decode(&over), Err(WireError::NestingTooDeep), "{depth}");
        assert_eq!(
            from_json::<WireResponse>(&over),
            Err(WireError::NestingTooDeep)
        );
    }
}

#[test]
fn absent_optional_members_and_any_member_order() {
    // remote_backend.rs:6352-6360, verbatim in shape.
    let raw = "{\n  \"format_version\"   :   3,\n  \"body\":   {\n    \"rows\" :  [[1]] ,\n    \
               \"kind\":\"write\",\n\"stats\":{\"rows_returned\":1},\n      \"columns\"  : [\"n\"]\n  }\n}";
    assert_eq!(
        decode(raw),
        Ok(bare(WireResponseBody::Write {
            columns: vec!["n".to_owned()],
            rows: vec![vec![WireCell::Int(1)]],
            stats: WireStats { rows_returned: 1 },
        }))
    );

    let committed = r#""body":{"kind":"committed"}"#;
    for text in [
        format!(r#"{{"format_version":3,{committed}}}"#),
        format!(r#"{{"format_version":3,"handle":null,{committed}}}"#),
        format!(r#"{{ {committed} , "effective_deadline" : null , "format_version" : 3 }}"#),
    ] {
        assert_eq!(
            decode(&text),
            Ok(bare(WireResponseBody::Committed)),
            "{text}"
        );
    }
    let reversed = format!(
        r#"{{"body":{{"stats":{{"rows_returned":1}},"rows":[[1]],"columns":["expr"],"kind":"rows"}},"effective_deadline":{DEADLINE},"handle":"{HANDLE}","format_version":3}}"#
    );
    assert_eq!(
        decode(&reversed),
        Ok(response(rows(&["expr"], vec![vec![WireCell::Int(1)]], 1)))
    );
    let reversed_ddl = envelope(
        WIRE_VERSION.0,
        r#"{"state":"online","generation":0,"index_id":1,"job_id":1,"kind":"ddl"}"#,
    );
    assert_eq!(
        decode(&reversed_ddl),
        Ok(response(ddl(WireIndexJobState::Online)))
    );
    let reversed_plan = envelope(WIRE_VERSION.0, r#"{"plan":{"segments":[]},"kind":"plan"}"#);
    assert_eq!(
        decode(&reversed_plan),
        Ok(response(WireResponseBody::Plan {
            plan: WirePlanDocument { segments: vec![] }
        }))
    );

    // remote_backend.rs:4081-4086: a row-count mismatch and ragged rows are consumer faults, so
    // they still decode structurally.
    let mismatch = envelope(
        WIRE_VERSION.0,
        r#"{"kind":"rows","columns":["n"],"rows":[[1]],"stats":{"rows_returned":5}}"#,
    );
    assert_eq!(
        decode(&mismatch),
        Ok(response(rows(&["n"], vec![vec![WireCell::Int(1)]], 5)))
    );
    let ragged = envelope(
        WIRE_VERSION.0,
        r#"{"kind":"rows","columns":["n"],"rows":[[1,2],[]],"stats":{"rows_returned":2}}"#,
    );
    assert_eq!(
        decode(&ragged),
        Ok(response(rows(
            &["n"],
            vec![vec![WireCell::Int(1), WireCell::Int(2)], vec![]],
            2
        )))
    );
}

#[test]
fn version_is_checked_before_the_body() {
    // remote_backend.rs:4066.
    assert_eq!(
        decode(&format!(r#"{{"format_version":{},"body":null}}"#, u32::MAX)),
        Err(WireError::UnsupportedVersion)
    );
    for version in [1, WIRE_VERSION.0 - 1, WIRE_VERSION.0 + 1, u32::MAX] {
        for text in [
            envelope(version, r#"{"kind":"nope"}"#),
            envelope(version, r#"["committed"]"#),
            format!(r#"{{"format_version":{version}}}"#),
            format!(r#"{{"format_version":{version},"code":"INTERNAL_ERROR","message":"m"}}"#),
            format!(r#"{{"format_version":{version},"handle":5,"body":{{"kind":"committed"}}}}"#),
        ] {
            assert_eq!(decode(&text), Err(WireError::UnsupportedVersion), "{text}");
        }
    }
    for text in [
        "{not valid json",
        r#"{"handle":null,"body":{"kind":"committed"}}"#,
        r#"{"format_version":"3","body":{"kind":"committed"}}"#,
        r#"[3,null,null,{"kind":"committed"}]"#,
    ] {
        assert!(is_codec(&decode(text)), "{text}");
    }
    assert!(matches!(
        decode_response(b"{\"format_version\":3,\xff}"),
        Err(WireError::Codec(_))
    ));
}

#[test]
fn unknown_kinds_and_members_are_rejected() {
    const SENTINEL: &str = "grax-wire: duplicate key";
    let stats = r#""stats":{"rows_returned":1}"#;
    let cases = [
        format!(r#"{{"kind":"{SENTINEL}"}}"#),
        r#"{"kind":"Committed"}"#.to_owned(),
        r#"{"kind":5}"#.to_owned(),
        r#"{"kind":{"committed":null}}"#.to_owned(),
        r#"{}"#.to_owned(),
        // Extra, cross-kind and missing members per kind.
        r#"{"kind":"committed","stats":{"rows_returned":0}}"#.to_owned(),
        format!(r#"{{"kind":"rows","columns":[],"rows":[],{stats},"extra":0}}"#),
        format!(r#"{{"kind":"write","columns":[],"rows":[],{stats},"plan":{{"segments":[]}}}}"#),
        r#"{"kind":"ddl","job_id":1,"index_id":1,"generation":0,"state":"online","stats":{"rows_returned":0}}"#.to_owned(),
        r#"{"kind":"plan","plan":{"segments":[]},"columns":[]}"#.to_owned(),
        format!(r#"{{"kind":"rows","rows":[],{stats}}}"#),
        format!(r#"{{"kind":"rows","columns":[],{stats}}}"#),
        r#"{"kind":"write","columns":[],"rows":[]}"#.to_owned(),
        r#"{"kind":"ddl","index_id":1,"generation":0,"state":"online"}"#.to_owned(),
        r#"{"kind":"ddl","job_id":1,"generation":0,"state":"online"}"#.to_owned(),
        r#"{"kind":"ddl","job_id":1,"index_id":1,"state":"online"}"#.to_owned(),
        r#"{"kind":"ddl","job_id":1,"index_id":1,"generation":0}"#.to_owned(),
        r#"{"kind":"plan"}"#.to_owned(),
        // Member types.
        r#"{"kind":"ddl","job_id":1,"index_id":1,"generation":0,"state":"built"}"#.to_owned(),
        r#"{"kind":"ddl","job_id":1,"index_id":1,"generation":0,"state":"Building"}"#.to_owned(),
        r#"{"kind":"ddl","job_id":1,"index_id":1,"generation":0,"state":{"building":null}}"#
            .to_owned(),
        r#"{"kind":"ddl","job_id":1,"index_id":1,"generation":0,"state":5}"#.to_owned(),
        r#"{"kind":"ddl","job_id":4294967296,"index_id":1,"generation":0,"state":"online"}"#
            .to_owned(),
        r#"{"kind":"ddl","job_id":1,"index_id":-1,"generation":0,"state":"online"}"#.to_owned(),
        r#"{"kind":"ddl","job_id":1,"index_id":1,"generation":"0","state":"online"}"#.to_owned(),
        format!(r#"{{"kind":"rows","columns":[5],"rows":[],{stats}}}"#),
        format!(r#"{{"kind":"rows","columns":"a","rows":[],{stats}}}"#),
        format!(r#"{{"kind":"rows","columns":[],"rows":[1],{stats}}}"#),
        format!(r#"{{"kind":"rows","columns":[],"rows":{{}},{stats}}}"#),
        r#"{"kind":"rows","columns":[],"rows":[],"stats":{"rows_returned":1,"extra":0}}"#
            .to_owned(),
        r#"{"kind":"rows","columns":[],"rows":[],"stats":{}}"#.to_owned(),
        r#"{"kind":"rows","columns":[],"rows":[],"stats":null}"#.to_owned(),
        r#"{"kind":"plan","plan":null}"#.to_owned(),
    ];
    for body in &cases {
        let result = decode(&envelope(WIRE_VERSION.0, body));
        assert!(is_codec(&result), "{body}: {result:?}");
    }
    for (i, body) in cases.iter().enumerate() {
        if let Err(WireError::Codec(message)) = decode(&envelope(WIRE_VERSION.0, body)) {
            assert!(!message.contains(SENTINEL), "{i}: {message}");
        }
    }
    // The ids carry fixed text; serde's own message would name the number.
    let Err(WireError::Codec(message)) = decode(&envelope(WIRE_VERSION.0, &cases[22])) else {
        panic!("an overflowing id is Codec");
    };
    assert!(!message.contains("4294967296"), "{message}");

    let committed = r#"{"kind":"committed"}"#;
    for text in [
        r#"{"format_version":3,"handle":null,"effective_deadline":null}"#.to_owned(),
        r#"{"format_version":3,"body":null}"#.to_owned(),
        format!(r#"{{"kind":"rows","format_version":3,"body":{committed}}}"#),
        format!(r#"{{"format_version":3,"body":{committed},"{SENTINEL}":0}}"#),
        format!(
            r#"{{"format_version":3,"body":{committed},"effective_deadline":{{"timeout_ms":1,"clamped":false,"x":1}}}}"#
        ),
        format!(
            r#"{{"format_version":3,"body":{committed},"effective_deadline":{{"timeout_ms":1}}}}"#
        ),
        format!(r#"{{"format_version":3,"body":{committed},"effective_deadline":5}}"#),
    ] {
        let result = decode(&text);
        assert!(is_codec(&result), "{text}: {result:?}");
        if let Err(WireError::Codec(message)) = result {
            assert!(!message.contains(SENTINEL), "{message}");
        }
    }
    for handle in ["5", "[]", "{}", "\"A\"", "\"AAAAAAAAAAAAAAAAAAAAAB\""] {
        let text = format!(r#"{{"format_version":3,"handle":{handle},"body":{committed}}}"#);
        assert_eq!(decode(&text), Err(WireError::InvalidQueryHandle), "{text}");
    }
}

#[test]
fn array_form_and_duplicates_are_rejected_at_every_level() {
    let array_forms = [
        r#"[3,null,null,{"kind":"committed"}]"#,
        r#"{"format_version":3,"body":["committed"]}"#,
        r#"{"format_version":3,"body":{"kind":"rows","columns":[],"rows":[],"stats":[0]}}"#,
        r#"{"format_version":3,"body":{"kind":"write","columns":[],"rows":[],"stats":[0]}}"#,
        r#"{"format_version":3,"effective_deadline":[30000,false],"body":{"kind":"committed"}}"#,
    ];
    for text in array_forms {
        assert!(is_codec(&decode(text)), "{text}");
    }
    // U-21: the lax derived envelope accepts its own array form and the deadline's; the body impl
    // stays strict.
    assert_eq!(
        from_json::<WireResponse>(array_forms[0]),
        Ok(bare(WireResponseBody::Committed))
    );
    assert_eq!(
        from_json::<WireResponse>(array_forms[4]).map(|r| r.effective_deadline),
        Ok(Some(WireEffectiveDeadline {
            timeout_ms: 30_000,
            clamped: false
        }))
    );
    for text in &array_forms[1..4] {
        assert!(
            matches!(from_json::<WireResponse>(text), Err(WireError::Codec(_))),
            "{text}"
        );
    }

    for text in [
        r#"{"format_version":3,"body":{"kind":"committed"},"handle":null,"handle":null}"#,
        r#"{"format_version":3,"body":{"kind":"committed","kind":"committed"}}"#,
        r#"{"format_version":3,"body":{"kind":"rows","columns":[],"columns":[],"rows":[],"stats":{"rows_returned":0}}}"#,
        r#"{"format_version":3,"body":{"kind":"rows","columns":[],"rows":[],"stats":{"rows_returned":0,"rows_returned":0}}}"#,
        r#"{"format_version":3,"effective_deadline":{"timeout_ms":1,"timeout_ms":1,"clamped":true},"body":{"kind":"committed"}}"#,
        r#"{"format_version":3,"body":{"kind":"rows","columns":["m"],"rows":[[{"a":1,"a":2}]],"stats":{"rows_returned":1}}}"#,
        // The body's `kind` is read level by level too, so a repeated key inside it is caught there.
        r#"{"format_version":3,"body":{"kind":{"a":1,"a":2}}}"#,
    ] {
        assert_eq!(decode(text), Err(WireError::DuplicateKey), "{text}");
    }
}

#[test]
fn cells_keep_the_w1_limits() {
    let body = |cell: &str| {
        envelope(
            WIRE_VERSION.0,
            &format!(
                r#"{{"kind":"rows","columns":["c"],"rows":[[{cell}]],"stats":{{"rows_returned":1}}}}"#
            ),
        )
    };
    let mut deepest = WireCell::Int(0);
    for _ in 0..MAX_NESTING_DEPTH {
        deepest = WireCell::List(vec![deepest]);
    }
    assert_eq!(
        decode(&body(&nested_list(MAX_NESTING_DEPTH))),
        Ok(response(rows(&["c"], vec![vec![deepest]], 1)))
    );
    let rejected = [
        (
            body(&nested_list(MAX_NESTING_DEPTH + 1)),
            WireError::NestingTooDeep,
        ),
        (
            body(&format!("\"{}\"", "x".repeat(MAX_VALUE_BYTES + 1))),
            WireError::ValueTooLarge,
        ),
        (body(r#"{"$grax":"nope","v":1}"#), WireError::UnknownTag),
    ];
    for (text, error) in rejected {
        assert_eq!(decode(&text), Err(error.clone()));
        assert_eq!(from_json::<WireResponse>(&text), Err(error));
    }
}

#[test]
fn error_and_terminal_envelopes_never_decode_as_success() {
    for text in [
        r#"{"format_version":3,"code":"INTERNAL_ERROR","message":"An internal error occurred."}"#,
        r#"{"format_version":3,"code":"RESOURCE_LIMIT","message":"m","partial_plan":{"segments":[]}}"#,
        r#"{"format_version":3,"code":"BUSY","message":"m","body":{"kind":"committed"}}"#,
    ] {
        assert!(is_codec(&decode(text)), "{text}");
    }
    for body in [
        r#"{"kind":"clean","stats":{"rows_returned":1}}"#,
        r#"{"kind":"error","code":"BUSY","message":"m"}"#,
        r#"{"kind":"reason","reason":"deadline","stats":{"rows_returned":0}}"#,
    ] {
        let text = envelope(WIRE_VERSION.0, body);
        assert!(is_codec(&decode(&text)), "{text}");
        let bare = format!(
            r#"{{"format_version":3,"handle":null,"effective_deadline":null,"body":{body}}}"#
        );
        assert!(is_codec(&decode(&bare)), "{bare}");
    }
    // The reverse direction for the cross-shape probe (remote_backend.rs:1826-1880).
    for golden in goldens() {
        assert!(decode(&golden).is_ok(), "{golden}");
        assert!(
            matches!(
                decode_error_response(golden.as_bytes()),
                Err(WireError::Codec(_))
            ),
            "{golden}"
        );
        assert!(
            matches!(
                decode_terminal_envelope(golden.as_bytes()),
                Err(WireError::Codec(_))
            ),
            "{golden}"
        );
    }
}

/// The handle's own `Deserialize` refuses every JSON shape but a canonical string, whatever
/// deserializer drives it, and names what it expected.
#[test]
fn query_handle_refuses_every_non_string_shape() {
    use serde::de::value::{BytesDeserializer, Error as ValueError};
    use serde::de::{Deserialize, Deserializer, Visitor};

    for text in ["-1", "1.5", "true", "[]", "{}", "null"] {
        assert_eq!(
            from_json::<WireQueryHandle>(text),
            Err(WireError::InvalidQueryHandle),
            "{text}"
        );
    }
    assert_eq!(
        from_json::<WireQueryHandle>(&format!("\"{HANDLE}\"")).map(|h| h.as_str().to_owned()),
        Ok(HANDLE.to_owned())
    );

    // A shape serde_json never produces reaches serde's default refusal, which names the
    // expectation.
    let bytes = WireQueryHandle::deserialize(BytesDeserializer::<ValueError>::new(b"handle"))
        .expect_err("bytes are refused");
    assert!(
        bytes.to_string().contains("a canonical query handle"),
        "{bytes}"
    );

    // A present value that is unit: `visit_some` re-enters with `deserialize_any`.
    struct UnitInsideSome;
    impl<'de> Deserializer<'de> for UnitInsideSome {
        type Error = ValueError;
        fn deserialize_any<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, ValueError> {
            visitor.visit_unit()
        }
        fn deserialize_option<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, ValueError> {
            visitor.visit_some(self)
        }
        serde::forward_to_deserialize_any! {
            bool i8 i16 i32 i64 i128 u8 u16 u32 u64 u128 f32 f64 char str string bytes byte_buf
            unit unit_struct newtype_struct seq tuple tuple_struct map struct enum identifier
            ignored_any
        }
    }
    let unit = WireQueryHandle::deserialize(UnitInsideSome).expect_err("unit is refused");
    assert!(unit.to_string().contains("invalid query handle"), "{unit}");
}

/// Only the canonical spelling of 16 bytes is a handle: 22 base64url characters whose last one
/// leaves its 4 trailing bits zero, with no padding and no character from the standard alphabet.
#[test]
fn query_handle_is_canonical_base64url_only() {
    const ALPHABET: &str = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    let stem = &HANDLE[..21];
    for (value, last) in ALPHABET.chars().enumerate() {
        let text = format!("\"{stem}{last}\"");
        let decoded = from_json::<WireQueryHandle>(&text);
        if value % 16 == 0 {
            assert_eq!(
                decoded.map(|h| h.as_str().to_owned()),
                Ok(format!("{stem}{last}")),
                "{text}"
            );
        } else {
            assert_eq!(decoded, Err(WireError::InvalidQueryHandle), "{text}");
        }
    }
    for text in [
        format!("\"{stem}+\""),
        format!("\"{stem}/\""),
        format!("\"{}==\"", &HANDLE[..20]),
        format!("\"{}=A\"", &HANDLE[..20]),
        format!("\"{HANDLE}==\""),
        format!("\"{HANDLE}A\""),
    ] {
        assert_eq!(
            from_json::<WireQueryHandle>(&text),
            Err(WireError::InvalidQueryHandle),
            "{text}"
        );
    }
}
